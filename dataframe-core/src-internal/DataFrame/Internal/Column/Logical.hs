{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ConstraintKinds #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DefaultSignatures #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE PolyKinds #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE RoleAnnotations #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Logical Haskell type descriptors, composable codecs, and open Columnable
module DataFrame.Internal.Column.Logical (
    PrimitiveTag (..),
    CodecOrderLaw (..),
    ArrowLogicalFormat (..),
    LogicalCodec (..),
    LogicalType (..),
    ColumnRep (..),
    Columnable (..),
    Columnable',
    OrderedNewtype (..),
    OrderedEnum (..),

    -- * LogicalType helpers & smart constructors
    logicalType,
    logicalTypeRep,
    mkEncoded,
    composeCodec,
    consumesValidity,
    isNumericLogical,
    isIntegralLogical,
    isFloatingLogical,
    primitiveRep,
    encodedRep,
    orderedEncodedRep,
    boxedRep,

    -- * Typed <-> PhysicalArray conversions
    fromVectorLogical,
    toVectorLogical,
    indexLogical,
    eqLogicalPhysical,
    showLogicalPhysical,
    physicalStorageDescription,
) where

import Control.Applicative ((<|>))
import Control.Monad (when)
import Control.Monad.ST (runST, stToIO)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import qualified Data.ByteString.Short as SBS
import qualified Data.ByteString.Short.Internal as SBSI
import Data.Char (chr, ord)
import Data.Coerce (Coercible, coerce)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Kind (Type)
import Data.Maybe (fromMaybe, isJust, isNothing)
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Text.Internal (Text (..))
import Data.Time.Calendar (Day (ModifiedJulianDay), toModifiedJulianDay)
import Data.Time.Clock (
    DiffTime,
    NominalDiffTime,
    UTCTime (UTCTime),
    diffTimeToPicoseconds,
    nominalDiffTimeToSeconds,
    picosecondsToDiffTime,
    secondsToNominalDiffTime,
 )
import Data.Time.LocalTime (TimeOfDay, timeOfDayToTime, timeToTimeOfDay)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Generics
import GHC.TypeLits (Nat, type (+))
import Type.Reflection (TypeRep, Typeable, typeRep)
import Unsafe.Coerce (unsafeCoerce)

import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    packBoolsToBitSlice,
    testBitSlice,
    validityFromValidBytes,
    validityIsValidAt,
 )
import DataFrame.Internal.Column.Physical (
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    TagVector (..),
    UnionLayout (..),
    indexBoxedAny,
    indexVecAt,
    intVecToPrimI64,
    mkAllNullArray,
    mkEmptyArray,
    mkPackedBytes,
    mkPhysicalArray,
    newBoxedArray,
    nullSlotAny,
    packedBytesSlice,
    sliceEqBytes,
    wordVecToPrimU64,
 )
import DataFrame.Internal.Data.PackedText.Utf8 (
    isValidUtf8Slice,
    lenientDecodeSlice,
 )
import DataFrame.These (These (..))

type Columnable' a = (Typeable a, Show a, Eq a)

-- | First-class analytical primitive tags.
data PrimitiveTag a where
    PInt :: PrimitiveTag Int
    PInt8 :: PrimitiveTag Int8
    PInt16 :: PrimitiveTag Int16
    PInt32 :: PrimitiveTag Int32
    PInt64 :: PrimitiveTag Int64
    PWord :: PrimitiveTag Word
    PWord8 :: PrimitiveTag Word8
    PWord16 :: PrimitiveTag Word16
    PWord32 :: PrimitiveTag Word32
    PWord64 :: PrimitiveTag Word64
    PFloat :: PrimitiveTag Float
    PDouble :: PrimitiveTag Double
    PBool :: PrimitiveTag Bool

data CodecOrderLaw
    = UnorderedCodec
    | OrderPreservingCodec
    deriving (Eq, Show)

data ArrowLogicalFormat
    = ArrowDate32
    | ArrowTime64Nano
    | ArrowTimestampMicrosUTC
    | ArrowDurationNano
    deriving (Eq, Show)

data LogicalCodec a b = LogicalCodec
    { codecEncode :: !(a -> b)
    , codecDecode :: !(b -> a)
    , codecIsLossless :: !Bool
    , codecOrderLaw :: !CodecOrderLaw
    , codecArrowFormat :: !(Maybe ArrowLogicalFormat)
    }

-- | Self-contained logical witness (no dependency on 'Columnable').
data LogicalType a where
    LPrimitive :: !(PrimitiveTag a) -> LogicalType a
    LText :: LogicalType T.Text
    LBytes :: LogicalType BS.ByteString
    LNullable ::
        (Columnable a) => !(LogicalType a) -> LogicalType (Maybe a)
    LEncoded ::
        (Typeable a, Eq a, Show a, Typeable b, Eq b, Show b) =>
        !(LogicalCodec a b) -> !(LogicalType b) -> LogicalType a
    LEither ::
        (Typeable l, Eq l, Show l, Typeable r, Eq r, Show r) =>
        !(LogicalType l) -> !(LogicalType r) -> LogicalType (Either l r)
    LThese ::
        (Typeable l, Eq l, Show l, Typeable r, Eq r, Show r) =>
        !(LogicalType l) -> !(LogicalType r) -> LogicalType (These l r)
    LPair ::
        (Typeable a, Eq a, Show a, Typeable b, Eq b, Show b) =>
        !(LogicalType a) -> !(LogicalType b) -> LogicalType (a, b)
    LBoxed :: (Typeable a, Eq a, Show a) => LogicalType a

-- | Compose two codecs, flattening stacked 'LEncoded' wrappers.
composeCodec :: LogicalCodec a b -> LogicalCodec b c -> LogicalCodec a c
composeCodec outer inner =
    LogicalCodec
        { codecEncode = codecEncode inner . codecEncode outer
        , codecDecode = codecDecode outer . codecDecode inner
        , codecIsLossless = codecIsLossless outer && codecIsLossless inner
        , codecOrderLaw =
            if codecOrderLaw outer == OrderPreservingCodec
                && codecOrderLaw inner == OrderPreservingCodec
                then OrderPreservingCodec
                else UnorderedCodec
        , codecArrowFormat = codecArrowFormat outer <|> codecArrowFormat inner
        }

-- | Smart constructor enforcing the flat-LEncoded invariant.
mkEncoded ::
    (Typeable a, Eq a, Show a, Typeable b, Eq b, Show b) =>
    LogicalCodec a b -> LogicalType b -> LogicalType a
mkEncoded outer (LEncoded inner base) = LEncoded (composeCodec outer inner) base
mkEncoded outer base = LEncoded outer base

-- | Extract 'TypeRep a' from any 'LogicalType a'.
logicalTypeRep :: LogicalType a -> TypeRep a
logicalTypeRep (LPrimitive tag) = case tag of
    PInt -> typeRep
    PInt8 -> typeRep
    PInt16 -> typeRep
    PInt32 -> typeRep
    PInt64 -> typeRep
    PWord -> typeRep
    PWord8 -> typeRep
    PWord16 -> typeRep
    PWord32 -> typeRep
    PWord64 -> typeRep
    PFloat -> typeRep
    PDouble -> typeRep
    PBool -> typeRep
logicalTypeRep LText = typeRep
logicalTypeRep LBytes = typeRep
logicalTypeRep (LNullable _) = typeRep
logicalTypeRep (LEncoded _ _) = typeRep
logicalTypeRep (LEither _ _) = typeRep
logicalTypeRep (LThese _ _) = typeRep
logicalTypeRep (LPair _ _) = typeRep
logicalTypeRep LBoxed = typeRep

-- | Whether a 'LogicalType' consumes top-level 'arrayValidity'. By global
consumesValidity :: LogicalType a -> Bool
consumesValidity (LNullable _) = True
consumesValidity _ = False

isNumericNonNull :: LogicalType a -> Bool
isNumericNonNull (LPrimitive tag) = case tag of
    PBool -> False
    _ -> True
isNumericNonNull (LBoxed :: LogicalType a) =
    case testEquality (typeRep @a) (typeRep @Integer) of
        Just Refl -> True
        Nothing -> False
isNumericNonNull _ = False

isNumericLogical :: LogicalType a -> Bool
isNumericLogical (LNullable inner) = isNumericNonNull inner
isNumericLogical lt = isNumericNonNull lt

isIntegralNonNull :: LogicalType a -> Bool
isIntegralNonNull (LPrimitive tag) = case tag of
    PFloat -> False
    PDouble -> False
    PBool -> False
    _ -> True
isIntegralNonNull (LBoxed :: LogicalType a) =
    case testEquality (typeRep @a) (typeRep @Integer) of
        Just Refl -> True
        Nothing -> False
isIntegralNonNull _ = False

isIntegralLogical :: LogicalType a -> Bool
isIntegralLogical (LNullable inner) = isIntegralNonNull inner
isIntegralLogical lt = isIntegralNonNull lt

isFloatingNonNull :: LogicalType a -> Bool
isFloatingNonNull (LPrimitive PFloat) = True
isFloatingNonNull (LPrimitive PDouble) = True
isFloatingNonNull _ = False

isFloatingLogical :: LogicalType a -> Bool
isFloatingLogical (LNullable inner) = isFloatingNonNull inner
isFloatingLogical lt = isFloatingNonNull lt

-- | Representational wrapper enabling @GeneralizedNewtypeDeriving@ and
type role ColumnRep representational

data ColumnRep a
    = forall b.
        (Typeable b, Eq b, Show b, Coercible a b) =>
      ColumnRep !(LogicalType b)

-- | Open column-representation typeclass with OVERLAPPABLE Boxed fallback and
class (Typeable a, Eq a, Show a) => Columnable a where
    columnRep :: ColumnRep a
    default columnRep ::
        (Generic a, GColumnShape (ClassifyRep a (Rep a)) a) => ColumnRep a
    columnRep = gColumnShape @(ClassifyRep a (Rep a)) @a

-- | Resolve 'ColumnRep a' to a canonical flat 'LogicalType a'.
logicalType :: forall a. (Columnable a) => LogicalType a
logicalType = case columnRep @a of
    ColumnRep (lt :: LogicalType b) ->
        case testEquality (typeRep @a) (typeRep @b) of
            Just Refl -> lt
            Nothing ->
                mkEncoded
                    LogicalCodec
                        { codecEncode = coerce
                        , codecDecode = coerce
                        , codecIsLossless = True
                        , codecOrderLaw = UnorderedCodec
                        , codecArrowFormat = Nothing
                        }
                    lt

primitiveRep :: (Typeable a, Eq a, Show a) => PrimitiveTag a -> ColumnRep a
primitiveRep = ColumnRep . LPrimitive

boxedRep :: forall a. (Typeable a, Eq a, Show a) => ColumnRep a
boxedRep = ColumnRep (LBoxed @a)

encodedRep ::
    forall a b.
    (Typeable a, Eq a, Show a, Columnable b) =>
    (a -> b) -> (b -> a) -> Maybe ArrowLogicalFormat -> ColumnRep a
encodedRep enc dec fmt =
    ColumnRep $
        mkEncoded
            (LogicalCodec enc dec True UnorderedCodec fmt)
            (logicalType @b)

orderedEncodedRep ::
    forall a b.
    (Typeable a, Eq a, Show a, Columnable b) =>
    (a -> b) -> (b -> a) -> Maybe ArrowLogicalFormat -> ColumnRep a
orderedEncodedRep enc dec fmt =
    ColumnRep $
        mkEncoded
            (LogicalCodec enc dec True OrderPreservingCodec fmt)
            (logicalType @b)

-- | DerivingVia wrapper opting a newtype into OrderPreservingCodec pushdown.
newtype OrderedNewtype a b = OrderedNewtype a
    deriving (Eq, Show)

instance
    (Typeable a, Eq a, Show a, Columnable b, Coercible a b) =>
    Columnable (OrderedNewtype a b)
    where
    columnRep =
        ColumnRep $
            mkEncoded
                ( LogicalCodec
                    (coerce :: OrderedNewtype a b -> b)
                    (coerce :: b -> OrderedNewtype a b)
                    True
                    OrderPreservingCodec
                    Nothing
                )
                (logicalType @b)

-- | DerivingVia wrapper opting a Generic nullary enum into
newtype OrderedEnum a = OrderedEnum a
    deriving (Eq, Show)

instance
    (Typeable a, Eq a, Show a, Generic a, GColumnShape (ClassifyRep a (Rep a)) a) =>
    Columnable (OrderedEnum a)
    where
    columnRep = case gColumnShape @(ClassifyRep a (Rep a)) @a of
        ColumnRep (LEncoded c base) ->
            ColumnRep $
                LEncoded
                    c
                        { codecEncode = codecEncode c . (\(OrderedEnum x) -> x)
                        , codecDecode = OrderedEnum . codecDecode c
                        , codecOrderLaw = OrderPreservingCodec
                        }
                    base
        ColumnRep lt ->
            ColumnRep $
                mkEncoded
                    ( LogicalCodec
                        (\(OrderedEnum x) -> x)
                        OrderedEnum
                        True
                        OrderPreservingCodec
                        Nothing
                    )
                    lt

-- * Built-in Columnable Instances

instance {-# OVERLAPPABLE #-} (Typeable a, Eq a, Show a) => Columnable a where
    columnRep = boxedRep

instance Columnable Int where columnRep = primitiveRep PInt
instance Columnable Int8 where columnRep = primitiveRep PInt8
instance Columnable Int16 where columnRep = primitiveRep PInt16
instance Columnable Int32 where columnRep = primitiveRep PInt32
instance Columnable Int64 where columnRep = primitiveRep PInt64
instance Columnable Word where columnRep = primitiveRep PWord
instance Columnable Word8 where columnRep = primitiveRep PWord8
instance Columnable Word16 where columnRep = primitiveRep PWord16
instance Columnable Word32 where columnRep = primitiveRep PWord32
instance Columnable Word64 where columnRep = primitiveRep PWord64
instance Columnable Float where columnRep = primitiveRep PFloat
instance Columnable Double where columnRep = primitiveRep PDouble
instance Columnable Bool where columnRep = primitiveRep PBool

instance Columnable Char where
    columnRep =
        orderedEncodedRep
            (fromIntegral . ord :: Char -> Word32)
            (chr . fromIntegral)
            Nothing

instance Columnable T.Text where
    columnRep = ColumnRep LText

instance Columnable BS.ByteString where
    columnRep = ColumnRep LBytes

instance Columnable Day where
    columnRep =
        orderedEncodedRep
            (\d -> fromIntegral (toModifiedJulianDay d - 40587) :: Int32)
            (\d -> ModifiedJulianDay (fromIntegral d + 40587))
            (Just ArrowDate32)

instance Columnable TimeOfDay where
    columnRep =
        orderedEncodedRep
            (fromIntegral . diffTimeToPicoseconds . timeOfDayToTime :: TimeOfDay -> Int64)
            (timeToTimeOfDay . picosecondsToDiffTime . fromIntegral)
            (Just ArrowTime64Nano)

instance Columnable DiffTime where
    -- Store as Int64 nanoseconds (fits ~292 years, matching
    columnRep =
        ColumnRep $
            mkEncoded
                LogicalCodec
                    { codecEncode = fromIntegral . (`div` 1000) . diffTimeToPicoseconds
                    , codecDecode = picosecondsToDiffTime . (* 1000) . fromIntegral
                    , codecIsLossless = False
                    , codecOrderLaw = OrderPreservingCodec
                    , codecArrowFormat = Just ArrowDurationNano
                    }
                (LPrimitive PInt64)

instance Columnable NominalDiffTime where
    columnRep =
        orderedEncodedRep
            (\d -> round (nominalDiffTimeToSeconds d * 1000000) :: Int64)
            (\us -> secondsToNominalDiffTime (fromIntegral us / 1000000))
            Nothing

instance Columnable UTCTime where
    columnRep =
        ColumnRep $
            mkEncoded
                LogicalCodec
                    { codecEncode = utcToMicros
                    , codecDecode = microsToUtc
                    , codecIsLossless = False
                    , codecOrderLaw = OrderPreservingCodec
                    , codecArrowFormat = Just ArrowTimestampMicrosUTC
                    }
                (LPrimitive PInt64)
      where
        -- Clamp leap seconds (>= 86400s) to 86,399,999,999 us to preserve
        utcToMicros (UTCTime day diff) =
            let !days = toModifiedJulianDay day - 40587
                !rawUs = diffTimeToPicoseconds diff `div` 1000000
                !clampedUs = min 86399999999 (max 0 rawUs)
             in fromIntegral (days * 86400000000 + clampedUs)
        microsToUtc !us =
            let (!d, !remUs) = fromIntegral us `divMod` (86400000000 :: Integer)
             in UTCTime
                    (ModifiedJulianDay (d + 40587))
                    (picosecondsToDiffTime (remUs * 1000000))

instance (Columnable a) => Columnable (Maybe a) where
    columnRep = ColumnRep (LNullable (logicalType @a))

instance (Columnable l, Columnable r) => Columnable (Either l r) where
    columnRep = ColumnRep (LEither (logicalType @l) (logicalType @r))

instance (Columnable l, Columnable r) => Columnable (These l r) where
    columnRep = ColumnRep (LThese (logicalType @l) (logicalType @r))

instance (Columnable a, Columnable b) => Columnable (a, b) where
    columnRep = ColumnRep (LPair (logicalType @a) (logicalType @b))

-- * Compile-Time Generic Shape Classification (Cycle-Safe)

data RepShape = ShapeEnum Nat | ShapeFlatProduct | ShapeBoxed

type family ClassifyRep (root :: Type) (f :: Type -> Type) :: RepShape where
    ClassifyRep root (D1 _ body) = ClassifyBody root body
    ClassifyRep _ _ = 'ShapeBoxed

type family ClassifyBody (root :: Type) (f :: Type -> Type) :: RepShape where
    ClassifyBody _ (C1 _ U1) = 'ShapeEnum 1
    ClassifyBody root (C1 _ fields) =
        IfShape (MentionsType root fields) 'ShapeBoxed 'ShapeFlatProduct
    ClassifyBody _ (a :+: b) = ClassifyEnum (a :+: b)
    ClassifyBody _ _ = 'ShapeBoxed

type family ClassifyEnum (f :: Type -> Type) :: RepShape where
    ClassifyEnum (C1 _ U1) = 'ShapeEnum 1
    ClassifyEnum (a :+: b) = AddEnumShape (ClassifyEnum a) (ClassifyEnum b)
    ClassifyEnum _ = 'ShapeBoxed

type family AddEnumShape (a :: RepShape) (b :: RepShape) :: RepShape where
    AddEnumShape ('ShapeEnum m) ('ShapeEnum n) = 'ShapeEnum (m + n)
    AddEnumShape _ _ = 'ShapeBoxed

type family IfShape (cond :: Bool) (t :: RepShape) (f :: RepShape) :: RepShape where
    IfShape 'True t _ = t
    IfShape 'False _ f = f

type family OrBool (a :: Bool) (b :: Bool) :: Bool where
    OrBool 'True _ = 'True
    OrBool 'False b = b

type family MentionsType (root :: Type) (f :: Type -> Type) :: Bool where
    MentionsType root (M1 _ _ inner) = MentionsType root inner
    MentionsType root (a :*: b) = OrBool (MentionsType root a) (MentionsType root b)
    MentionsType root (K1 _ t) = TypeMentions root t
    MentionsType _ U1 = 'False
    MentionsType _ _ = 'True

type family TypeMentions (root :: Type) (t :: k) :: Bool where
    TypeMentions root root = 'True
    TypeMentions root (f x) = OrBool (TypeMentions root f) (TypeMentions root x)
    TypeMentions _ _ = 'False

class GColumnShape (shape :: RepShape) a where
    gColumnShape :: ColumnRep a

instance (Typeable a, Eq a, Show a) => GColumnShape 'ShapeBoxed a where
    gColumnShape = boxedRep

instance
    (Typeable a, Eq a, Show a, Generic a, GEnum (Rep a)) =>
    GColumnShape ('ShapeEnum n) a
    where
    gColumnShape =
        let !cnt = gEnumCount @(Rep a)
         in if cnt == 2
                then
                    encodedRep
                        (\x -> gEnumToInt (from x) /= 0)
                        (\b -> to (gEnumFromInt (if b then 1 else 0)))
                        Nothing
                else
                    if cnt <= 256
                        then
                            encodedRep
                                (fromIntegral . gEnumToInt . from :: a -> Word8)
                                (to . gEnumFromInt . fromIntegral)
                                Nothing
                        else
                            if cnt <= 65536
                                then
                                    encodedRep
                                        (fromIntegral . gEnumToInt . from :: a -> Word16)
                                        (to . gEnumFromInt . fromIntegral)
                                        Nothing
                                else
                                    encodedRep
                                        (fromIntegral . gEnumToInt . from :: a -> Int32)
                                        (to . gEnumFromInt . fromIntegral)
                                        Nothing

instance
    (Typeable a, Eq a, Show a, Generic a, GProduct (Rep a)) =>
    GColumnShape 'ShapeFlatProduct a
    where
    gColumnShape =
        ColumnRep $
            mkEncoded
                ( LogicalCodec
                    (gProdTo . (from @a))
                    (to @a . gProdFrom)
                    True
                    UnorderedCodec
                    Nothing
                )
                (gProdLogicalType @(Rep a))

class GEnum (f :: Type -> Type) where
    gEnumCount :: Int
    gEnumToInt :: f p -> Int
    gEnumFromInt :: Int -> f p

instance (GEnum f) => GEnum (D1 c f) where
    gEnumCount = gEnumCount @f
    gEnumToInt (M1 x) = gEnumToInt x
    gEnumFromInt = M1 . gEnumFromInt

instance GEnum (C1 c U1) where
    gEnumCount = 1
    gEnumToInt (M1 U1) = 0
    gEnumFromInt _ = M1 U1

instance (GEnum a, GEnum b) => GEnum (a :+: b) where
    gEnumCount = gEnumCount @a + gEnumCount @b
    gEnumToInt (L1 x) = gEnumToInt x
    gEnumToInt (R1 y) = gEnumCount @a + gEnumToInt y
    gEnumFromInt i
        | i < gEnumCount @a = L1 (gEnumFromInt i)
        | otherwise = R1 (gEnumFromInt (i - gEnumCount @a))

class
    (Typeable (GProdT f), Eq (GProdT f), Show (GProdT f)) =>
    GProduct (f :: Type -> Type)
    where
    type GProdT f :: Type
    gProdLogicalType :: LogicalType (GProdT f)
    gProdTo :: f p -> GProdT f
    gProdFrom :: GProdT f -> f p

instance (GProduct f) => GProduct (D1 c f) where
    type GProdT (D1 c f) = GProdT f
    gProdLogicalType = gProdLogicalType @f
    gProdTo (M1 x) = gProdTo x
    gProdFrom = M1 . gProdFrom

instance (GProduct f) => GProduct (C1 c f) where
    type GProdT (C1 c f) = GProdT f
    gProdLogicalType = gProdLogicalType @f
    gProdTo (M1 x) = gProdTo x
    gProdFrom = M1 . gProdFrom

instance (GProduct f) => GProduct (S1 c f) where
    type GProdT (S1 c f) = GProdT f
    gProdLogicalType = gProdLogicalType @f
    gProdTo (M1 x) = gProdTo x
    gProdFrom = M1 . gProdFrom

instance (Columnable c) => GProduct (K1 i c) where
    type GProdT (K1 i c) = c
    gProdLogicalType = logicalType @c
    gProdTo (K1 x) = x
    gProdFrom = K1

instance (GProduct a, GProduct b) => GProduct (a :*: b) where
    type GProdT (a :*: b) = (GProdT a, GProdT b)
    gProdLogicalType = LPair (gProdLogicalType @a) (gProdLogicalType @b)
    gProdTo (x :*: y) = (gProdTo x, gProdTo y)
    gProdFrom (x, y) = gProdFrom x :*: gProdFrom y

-- * Typed <-> PhysicalArray Conversions

fromVectorLogical :: LogicalType a -> V.Vector a -> PhysicalArray
fromVectorLogical lt v
    | V.null v = mkEmptyArray
    | otherwise = case lt of
        LPrimitive tag ->
            mkPhysicalArray (V.length v) AllValid (PrimitiveStorage (packPrimitive tag v))
        LText ->
            mkPhysicalArray (V.length v) AllValid (PackedBytesStorage (packTextVector v))
        LBytes ->
            mkPhysicalArray (V.length v) AllValid (PackedBytesStorage (packBytesVector v))
        LNullable inner ->
            fromMaybeVector inner v
        LEncoded codec base ->
            let !pa = fromVectorLogical base (V.map (codecEncode codec) v)
             in if consumesValidity base
                    then mkPhysicalArray (V.length v) AllValid (StructStorage (V.singleton pa))
                    else pa
        LEither lType rType ->
            fromEitherVector lType rType v
        LThese lType rType ->
            fromTheseVector lType rType v
        LPair aType bType ->
            let !pa = fromVectorLogical aType (V.map fst v)
                !pb = fromVectorLogical bType (V.map snd v)
             in mkPhysicalArray (V.length v) AllValid (StructStorage (V.fromList [pa, pb]))
        LBoxed ->
            mkPhysicalArray
                (V.length v)
                AllValid
                (BoxedStorage (newBoxedArray (V.length v) (unsafeCoerce . V.unsafeIndex v)))

packPrimitive :: PrimitiveTag a -> V.Vector a -> PrimitiveBuffer
packPrimitive PInt v = intVecToPrimI64 (V.convert v)
packPrimitive PInt8 v = PrimI8 (V.convert v)
packPrimitive PInt16 v = PrimI16 (V.convert v)
packPrimitive PInt32 v = PrimI32 (V.convert v)
packPrimitive PInt64 v = PrimI64 (V.convert v)
packPrimitive PWord v = wordVecToPrimU64 (V.convert v)
packPrimitive PWord8 v = PrimU8 (V.convert v)
packPrimitive PWord16 v = PrimU16 (V.convert v)
packPrimitive PWord32 v = PrimU32 (V.convert v)
packPrimitive PWord64 v = PrimU64 (V.convert v)
packPrimitive PFloat v = PrimF32 (V.convert v)
packPrimitive PDouble v = PrimF64 (V.convert v)
packPrimitive PBool v = PrimBit (packBoolsToBitSlice (V.convert v))

packTextVector :: V.Vector T.Text -> PackedBytes
packTextVector v = runST $ do
    let !n = V.length v
        !totalBytes = V.foldl' (\acc (Text _ _ l) -> acc + l) 0 v
    marr <- TA.new (max 1 totalBytes)
    offsM <- VUM.unsafeNew (n + 1)
    VUM.unsafeWrite offsM 0 (0 :: Int)
    let go !i !pos
            | i >= n = pure ()
            | otherwise = do
                let Text src off len = V.unsafeIndex v i
                when (len > 0) $ TA.copyI len marr pos src off
                let !pos' = pos + len
                VUM.unsafeWrite offsM (i + 1) pos'
                go (i + 1) pos'
    go 0 0
    farr <- TA.unsafeFreeze marr
    foffs <- VU.unsafeFreeze offsM
    pure (mkPackedBytes farr foffs)

packBytesVector :: V.Vector BS.ByteString -> PackedBytes
packBytesVector v =
    let !n = V.length v
        !foffs = VU.create $ do
            offsM <- VUM.unsafeNew (n + 1)
            VUM.unsafeWrite offsM 0 (0 :: Int)
            let go !i !pos
                    | i >= n = pure ()
                    | otherwise = do
                        let !pos' = pos + BS.length (V.unsafeIndex v i)
                        VUM.unsafeWrite offsM (i + 1) pos'
                        go (i + 1) pos'
            go 0 0
            pure offsM
        !(SBSI.SBS ba) = SBS.toShort (BS.concat (V.toList v))
     in mkPackedBytes (TA.ByteArray ba) foffs

fromMaybeVector :: LogicalType a -> V.Vector (Maybe a) -> PhysicalArray
fromMaybeVector inner v =
    let !n = V.length v
        !vm =
            validityFromValidBytes
                (VU.generate n (\i -> if isNothing (V.unsafeIndex v i) then 0 else 1))
     in case vm of
            AllNull -> mkAllNullArray n
            AllValid ->
                let !unwrapped = V.map (\case Just x -> x; Nothing -> error "AllValid") v
                    !pa = fromVectorLogical inner unwrapped
                 in if consumesValidity inner
                        then mkPhysicalArray n AllValid (StructStorage (V.singleton pa))
                        else pa
            SomeValid _ _ ->
                if consumesValidity inner
                    then
                        let !firstJust = case V.find isJust v of
                                Just (Just x) -> x
                                _ -> error "SomeValid has at least one Just"
                            !filled = V.map (\case Just x -> x; Nothing -> firstJust) v
                            !innerPa = fromVectorLogical inner filled
                         in mkPhysicalArray n vm (StructStorage (V.singleton innerPa))
                    else
                        let !pa = buildPartialInner inner vm v
                         in mkPhysicalArray n vm (arrayStorage pa)

buildPartialInner ::
    LogicalType a -> ValidityMask -> V.Vector (Maybe a) -> PhysicalArray
buildPartialInner inner vm v =
    let !n = V.length v
     in case inner of
            LPrimitive tag ->
                mkPhysicalArray n vm (PrimitiveStorage (packPartialPrimitive tag v))
            LText ->
                mkPhysicalArray
                    n
                    vm
                    (PackedBytesStorage (packTextVector (V.map (fromMaybe T.empty) v)))
            LBytes ->
                mkPhysicalArray
                    n
                    vm
                    (PackedBytesStorage (packBytesVector (V.map (fromMaybe BS.empty) v)))
            LBoxed ->
                mkPhysicalArray
                    n
                    vm
                    ( BoxedStorage $
                        newBoxedArray n $
                            \i -> maybe nullSlotAny unsafeCoerce (V.unsafeIndex v i)
                    )
            LEncoded codec base
                | not (consumesValidity base) ->
                    buildPartialInner base vm (V.map (fmap (codecEncode codec)) v)
            _ ->
                let !firstJust = case V.find isJust v of
                        Just (Just x) -> x
                        _ -> error "SomeValid has at least one Just"
                 in fromVectorLogical inner (V.map (fromMaybe firstJust) v)

packPartialPrimitive :: PrimitiveTag a -> V.Vector (Maybe a) -> PrimitiveBuffer
packPartialPrimitive tag v =
    let !n = V.length v
     in case tag of
            PInt -> intVecToPrimI64 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PInt8 -> PrimI8 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PInt16 -> PrimI16 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PInt32 -> PrimI32 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PInt64 -> PrimI64 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PWord -> wordVecToPrimU64 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PWord8 -> PrimU8 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PWord16 -> PrimU16 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PWord32 -> PrimU32 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PWord64 -> PrimU64 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PFloat -> PrimF32 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PDouble -> PrimF64 (VU.generate n (fromMaybe 0 . V.unsafeIndex v))
            PBool ->
                PrimBit
                    (packBoolsToBitSlice (VU.generate n (fromMaybe False . V.unsafeIndex v)))

fromEitherVector ::
    LogicalType l -> LogicalType r -> V.Vector (Either l r) -> PhysicalArray
fromEitherVector lType rType v =
    let !n = V.length v
        !tags =
            packBoolsToBitSlice
                (VU.generate n (\i -> case V.unsafeIndex v i of Left _ -> False; Right _ -> True))
        (!offs, !ls, !rs) = runST $ do
            offsM <- VUM.unsafeNew n
            let go !i !lAcc !rAcc !lCnt !rCnt
                    | i >= n = pure (reverse lAcc, reverse rAcc)
                    | otherwise = case V.unsafeIndex v i of
                        Left l -> do
                            VUM.unsafeWrite offsM i (fromIntegral lCnt :: Int32)
                            go (i + 1) (l : lAcc) rAcc (lCnt + 1) rCnt
                        Right r -> do
                            VUM.unsafeWrite offsM i (fromIntegral rCnt :: Int32)
                            go (i + 1) lAcc (r : rAcc) lCnt (rCnt + 1)
            (lList, rList) <- go 0 [] [] (0 :: Int) (0 :: Int)
            o <- VU.unsafeFreeze offsM
            pure (o, V.fromList lList, V.fromList rList)
        !lArr = fromVectorLogical lType ls
        !rArr = fromVectorLogical rType rs
     in mkPhysicalArray
            n
            AllValid
            (UnionStorage (DenseUnion (TwoWayTags tags) offs) (V.fromList [lArr, rArr]))

fromTheseVector ::
    LogicalType l -> LogicalType r -> V.Vector (These l r) -> PhysicalArray
fromTheseVector lType rType v =
    let !lVec = V.map (\case This l -> Just l; These l _ -> Just l; That _ -> Nothing) v
        !rVec = V.map (\case That r -> Just r; These _ r -> Just r; This _ -> Nothing) v
        !lArr = fromMaybeVector lType lVec
        !rArr = fromMaybeVector rType rVec
     in mkPhysicalArray (V.length v) AllValid (StructStorage (V.fromList [lArr, rArr]))

-- | Index a single row @i@ from @(LogicalType a, PhysicalArray)@.
indexLogical :: LogicalType a -> PhysicalArray -> Int -> a
indexLogical lt (PhysicalArray _ vm st) !i = case lt of
    LNullable inner ->
        if not (validityIsValidAt vm i)
            then Nothing
            else
                let (!st', !idx) = unwrapWrapper st i
                 in Just $ case st' of
                        StructStorage cs
                            | consumesValidity inner ->
                                indexLogical inner (cs V.! 0) idx
                        _ -> indexLogical inner (PhysicalArray (idx + 1) AllValid st') idx
    LEncoded codec base ->
        let (!st', !idx) = unwrapWrapper st i
         in case st' of
                StructStorage cs
                    | consumesValidity base ->
                        codecDecode codec (indexLogical base (cs V.! 0) idx)
                _ ->
                    codecDecode codec (indexLogical base (PhysicalArray (idx + 1) AllValid st') idx)
    _ ->
        let (!st', !idx) = unwrapWrapper st i
         in indexDirect lt st' idx
  where
    unwrapWrapper (BroadcastStorage val1) _ = unwrapWrapper (arrayStorage val1) 0
    unwrapWrapper (DictionaryStorage ixs _ vals) !k = unwrapWrapper (arrayStorage vals) (indexVecAt ixs k)
    unwrapWrapper s !k = (s, k)

indexDirect :: LogicalType a -> PhysicalStorage -> Int -> a
indexDirect lt st !i = case (lt, st) of
    (LPrimitive PInt, PrimitiveStorage (PrimI64 v)) -> fromIntegral (VU.unsafeIndex v i)
    (LPrimitive PInt8, PrimitiveStorage (PrimI8 v)) -> VU.unsafeIndex v i
    (LPrimitive PInt16, PrimitiveStorage (PrimI16 v)) -> VU.unsafeIndex v i
    (LPrimitive PInt32, PrimitiveStorage (PrimI32 v)) -> VU.unsafeIndex v i
    (LPrimitive PInt64, PrimitiveStorage (PrimI64 v)) -> VU.unsafeIndex v i
    (LPrimitive PWord, PrimitiveStorage (PrimU64 v)) -> fromIntegral (VU.unsafeIndex v i)
    (LPrimitive PWord8, PrimitiveStorage (PrimU8 v)) -> VU.unsafeIndex v i
    (LPrimitive PWord16, PrimitiveStorage (PrimU16 v)) -> VU.unsafeIndex v i
    (LPrimitive PWord32, PrimitiveStorage (PrimU32 v)) -> VU.unsafeIndex v i
    (LPrimitive PWord64, PrimitiveStorage (PrimU64 v)) -> VU.unsafeIndex v i
    (LPrimitive PFloat, PrimitiveStorage (PrimF32 v)) -> VU.unsafeIndex v i
    (LPrimitive PDouble, PrimitiveStorage (PrimF64 v)) -> VU.unsafeIndex v i
    (LPrimitive PBool, PrimitiveStorage (PrimBit bs)) -> testBitSlice bs i
    (LText, PackedBytesStorage pb) ->
        let (ba, o, l) = packedBytesSlice pb i
         in if l == 0
                then T.empty
                else
                    if isValidUtf8Slice ba o l
                        then Text ba o l
                        else lenientDecodeSlice ba o l
    (LBytes, PackedBytesStorage pb) ->
        let (ba, o, l) = packedBytesSlice pb i
         in if l == 0
                then BS.empty
                else BSI.unsafeCreate l $ \ptr -> stToIO (TA.copyToPointer ba o ptr l)
    (LPair aType bType, StructStorage cs) ->
        (indexLogical aType (cs V.! 0) i, indexLogical bType (cs V.! 1) i)
    (LThese lType rType, StructStorage cs) ->
        let lArr = cs V.! 0
            rArr = cs V.! 1
            lPresent = validityIsValidAt (arrayValidity lArr) i
            rPresent = validityIsValidAt (arrayValidity rArr) i
            readSide :: forall x. LogicalType x -> PhysicalArray -> x
            readSide sideType arr =
                if consumesValidity sideType
                    then case arrayStorage arr of
                        StructStorage innerCs -> indexLogical sideType (innerCs V.! 0) i
                        _ -> indexLogical sideType arr i
                    else indexLogical sideType arr{arrayValidity = AllValid} i
         in case (lPresent, rPresent) of
                (True, True) -> These (readSide lType lArr) (readSide rType rArr)
                (True, False) -> This (readSide lType lArr)
                (False, True) -> That (readSide rType rArr)
                (False, False) -> error "indexLogical(LThese): both sides absent"
    (LEither lType rType, UnionStorage (DenseUnion tags offs) cs) ->
        let !isRight = case tags of
                TwoWayTags bs -> testBitSlice bs i
                MultiWayTags v -> VU.unsafeIndex v i /= 0
            !childIdx = fromIntegral (VU.unsafeIndex offs i)
         in if isRight
                then Right (indexLogical rType (cs V.! 1) childIdx)
                else Left (indexLogical lType (cs V.! 0) childIdx)
    (LEither lType rType, UnionStorage (SparseUnion tags) cs) ->
        let !isRight = case tags of
                TwoWayTags bs -> testBitSlice bs i
                MultiWayTags v -> VU.unsafeIndex v i /= 0
         in if isRight
                then Right (indexLogical rType (cs V.! 1) i)
                else Left (indexLogical lType (cs V.! 0) i)
    (LBoxed, BoxedStorage arr) ->
        unsafeCoerce (indexBoxedAny arr i)
    _ ->
        error $
            "indexLogical: mismatched LogicalType ("
                ++ show (logicalTypeRep lt)
                ++ ") and PhysicalStorage ("
                ++ physicalStorageDescription (PhysicalArray 1 AllValid st)
                ++ ")"

-- | Decode a 'PhysicalArray' into a boxed 'V.Vector a'.
toVectorLogical :: LogicalType a -> PhysicalArray -> V.Vector a
toVectorLogical lt pa =
    V.generate (arrayLength pa) (indexLogical lt pa)

-- | Element-wise equality of two columns with the same Haskell type @a@.
eqLogicalPhysical ::
    (Eq a) =>
    LogicalType a -> PhysicalArray -> LogicalType a -> PhysicalArray -> Bool
eqLogicalPhysical lt1 pa lt2 pb
    | arrayLength pa /= arrayLength pb = False
    | otherwise = case (lt1, lt2, arrayValidity pa, arrayValidity pb, arrayStorage pa, arrayStorage pb) of
        -- Fast vector-level equality for AllValid primitive buffers
        ( LPrimitive _
            , LPrimitive _
            , AllValid
            , AllValid
            , PrimitiveStorage p1
            , PrimitiveStorage p2
            ) ->
                eqPrimBuffer p1 p2
        ( LNullable (LPrimitive _)
            , LNullable (LPrimitive _)
            , AllValid
            , AllValid
            , PrimitiveStorage p1
            , PrimitiveStorage p2
            ) ->
                eqPrimBuffer p1 p2
        ( LBytes
            , LBytes
            , AllValid
            , AllValid
            , PackedBytesStorage pb1
            , PackedBytesStorage pb2
            ) ->
                eqPackedBytes (arrayLength pa) pb1 pb2
        ( LNullable LBytes
            , LNullable LBytes
            , AllValid
            , AllValid
            , PackedBytesStorage pb1
            , PackedBytesStorage pb2
            ) ->
                eqPackedBytes (arrayLength pa) pb1 pb2
        _ ->
            let !n = arrayLength pa
                go !i
                    | i >= n = True
                    | indexLogical lt1 pa i == indexLogical lt2 pb i = go (i + 1)
                    | otherwise = False
             in go 0
  where
    eqPrimBuffer (PrimI8 v1) (PrimI8 v2) = v1 == v2
    eqPrimBuffer (PrimI16 v1) (PrimI16 v2) = v1 == v2
    eqPrimBuffer (PrimI32 v1) (PrimI32 v2) = v1 == v2
    eqPrimBuffer (PrimI64 v1) (PrimI64 v2) = v1 == v2
    eqPrimBuffer (PrimU8 v1) (PrimU8 v2) = v1 == v2
    eqPrimBuffer (PrimU16 v1) (PrimU16 v2) = v1 == v2
    eqPrimBuffer (PrimU32 v1) (PrimU32 v2) = v1 == v2
    eqPrimBuffer (PrimU64 v1) (PrimU64 v2) = v1 == v2
    eqPrimBuffer (PrimF32 v1) (PrimF32 v2) = v1 == v2
    eqPrimBuffer (PrimF64 v1) (PrimF64 v2) = v1 == v2
    eqPrimBuffer (PrimBit bs1) (PrimBit bs2) = bs1 == bs2
    eqPrimBuffer _ _ = False

    eqPackedBytes !n pb1 pb2 =
        let go !i
                | i >= n = True
                | otherwise =
                    let (ba1, o1, l1) = packedBytesSlice pb1 i
                        (ba2, o2, l2) = packedBytesSlice pb2 i
                     in sliceEqBytes ba1 o1 l1 ba2 o2 l2 && go (i + 1)
         in go 0

-- | Show representation matching legacy vector Show format.
showLogicalPhysical :: (Show a) => LogicalType a -> PhysicalArray -> String
showLogicalPhysical (LNullable inner) pa =
    let !n = arrayLength pa
        !vm = arrayValidity pa
        elems =
            [ if validityIsValidAt vm i
                then maybe "null" show (indexLogical (LNullable inner) pa i)
                else "null"
            | i <- [0 .. n - 1]
            ]
     in "[" ++ foldl (\acc e -> if null acc then e else acc ++ "," ++ e) "" elems ++ "]"
showLogicalPhysical lt pa = show (toVectorLogical lt pa)

-- | Human-readable physical layout descriptor for introspection/debugging.
physicalStorageDescription :: PhysicalArray -> String
physicalStorageDescription (PhysicalArray _ vm st) =
    valTag vm ++ ":" ++ stTag st
  where
    valTag AllValid = "AllValid"
    valTag AllNull = "AllNull"
    valTag (SomeValid _ nc) = "SomeValid(nulls=" ++ show nc ++ ")"
    stTag (PrimitiveStorage pb) = case pb of
        PrimI8 _ -> "Prim[Int8]"
        PrimI16 _ -> "Prim[Int16]"
        PrimI32 _ -> "Prim[Int32]"
        PrimI64 _ -> "Prim[Int64]"
        PrimU8 _ -> "Prim[Word8]"
        PrimU16 _ -> "Prim[Word16]"
        PrimU32 _ -> "Prim[Word32]"
        PrimU64 _ -> "Prim[Word64]"
        PrimF32 _ -> "Prim[Float]"
        PrimF64 _ -> "Prim[Double]"
        PrimBit _ -> "Prim[Bit]"
    stTag (PackedBytesStorage _) = "PackedBytes"
    stTag (StructStorage cs) = "Struct[" ++ show (V.length cs) ++ "]"
    stTag (UnionStorage (DenseUnion _ _) cs) = "DenseUnion[" ++ show (V.length cs) ++ "]"
    stTag (UnionStorage (SparseUnion _) cs) = "SparseUnion[" ++ show (V.length cs) ++ "]"
    stTag (DictionaryStorage _ _ vals) = "Dict(" ++ physicalStorageDescription vals ++ ")"
    stTag (BroadcastStorage val1) = "Broadcast(" ++ physicalStorageDescription val1 ++ ")"
    stTag EmptyStorage = "Empty"
    stTag (BoxedStorage _) = "Boxed"
