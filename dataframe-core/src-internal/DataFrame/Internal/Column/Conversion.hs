{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Conversions between two-layer 'Column' and Haskell vectors or lists.
module DataFrame.Internal.Column.Conversion (
    fromVector,
    fromUnboxedVector,
    fromUnboxedWithValidity,
    fromList,
    mkRandom,
    toList,
    toVector,
    toDoubleVector,
    toFloatVector,
    toIntVector,
    toUnboxedVector,
    columnToTextVec,
    throwTypeMismatch,
) where

import qualified Data.Text as T
import qualified Data.Vector as VB
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Exception (throw)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Kind (Type)
import Data.Maybe (fromMaybe)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import Data.Word (Word16, Word32, Word64, Word8)
import System.Random (RandomGen, UniformRange, uniformR)
import Type.Reflection (TypeRep, Typeable, typeRep)

import DataFrame.Errors (
    DataFrameException (ExpectedNonNullableException, TypeMismatchException),
    TypeErrorContext (
        MkTypeErrorContext,
        callingFunctionName,
        errorColumnName,
        expectedType,
        userType
    ),
 )
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    packBoolsToBitSlice,
    unpackBitSliceToBools,
    validityIsValidAt,
 )
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    PrimitiveTag (..),
    consumesValidity,
    fromVectorLogical,
    indexLogical,
    logicalType,
    logicalTypeRep,
    toVectorLogical,
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    expandBroadcast,
    intVecToPrimI64,
    materializeWrappers,
    mkPhysicalArray,
    primI64ToIntVec,
    primU64ToWordVec,
    wordVecToPrimU64,
 )
import DataFrame.Internal.Column.Properties (columnTypeString)

-- | O(n) Convert a boxed vector to a 'Column' using 'Columnable'.
fromVector :: forall a. (Columnable a) => VB.Vector a -> Column
fromVector v =
    let lt = logicalType @a
     in Column lt (fromVectorLogical lt v)
{-# INLINEABLE fromVector #-}

-- | O(n) Convert an unboxed vector directly into a 'Column' (zero-copy for
fromUnboxedVector ::
    forall a. (Columnable a, VU.Unbox a) => VU.Vector a -> Column
fromUnboxedVector v =
    let lt = logicalType @a
        !n = VU.length v
     in case lt of
            LPrimitive tag ->
                Column lt (mkPhysicalArray n AllValid (PrimitiveStorage (unboxedToPrim tag v)))
            _ -> Column lt (fromVectorLogical lt (VG.convert v))
{-# INLINEABLE fromUnboxedVector #-}

unboxedToPrim :: PrimitiveTag a -> VU.Vector a -> PrimitiveBuffer
unboxedToPrim PInt v = intVecToPrimI64 v
unboxedToPrim PInt8 v = PrimI8 v
unboxedToPrim PInt16 v = PrimI16 v
unboxedToPrim PInt32 v = PrimI32 v
unboxedToPrim PInt64 v = PrimI64 v
unboxedToPrim PWord v = wordVecToPrimU64 v
unboxedToPrim PWord8 v = PrimU8 v
unboxedToPrim PWord16 v = PrimU16 v
unboxedToPrim PWord32 v = PrimU32 v
unboxedToPrim PWord64 v = PrimU64 v
unboxedToPrim PFloat v = PrimF32 v
unboxedToPrim PDouble v = PrimF64 v
unboxedToPrim PBool v = PrimBit (packBoolsToBitSlice v)
{-# INLINE unboxedToPrim #-}

-- | O(n) Convert a list to a 'Column'.
fromList :: forall a. (Columnable a) => [a] -> Column
fromList = fromVector . VB.fromList
{-# INLINEABLE fromList #-}

-- | O(n) Create a column of random elements within a range.
mkRandom ::
    (RandomGen g, Columnable a, UniformRange a) => g -> Int -> a -> a -> Column
mkRandom pureGen k lo hi = fromList $ go pureGen k
  where
    go _g 0 = []
    go g n =
        let (!v, !g') = uniformR (lo, hi) g
         in v : go g' (n - 1)

-- | O(n) Convert a column to a list; throws if the type is wrong.
toList :: forall a. (Columnable a) => Column -> [a]
toList xs = case toVector @a xs of
    Left err -> throw err
    Right val -> VB.toList val

-- | Type-safe conversion of a column to a vector of element type @a@. Allows
toVector ::
    forall a v.
    (VG.Vector v a, Columnable a) => Column -> Either DataFrameException (v a)
toVector col@(Column (lt :: LogicalType b) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl -> Right (VG.convert (toVectorLogical lt pa))
        Nothing -> case lt of
            -- Narrowing Maybe c -> c when AllValid
            LNullable (inner :: LogicalType c) ->
                case testEquality (typeRep @a) (logicalTypeRep inner) of
                    Just Refl -> case arrayValidity pa of
                        AllValid -> Right (VG.convert (toVectorLogical inner (unwrapInner inner pa)))
                        _ -> Left ExpectedNonNullableException
                    Nothing -> typeErr
            -- Widening b -> Maybe b
            _ -> case testEquality (typeRep @a) (typeRep @(Maybe b)) of
                Just Refl ->
                    Right (VG.convert (VB.map Just (toVectorLogical lt pa)))
                Nothing -> typeErr
  where
    unwrapInner inner p = case arrayStorage p of
        StructStorage cs | consumesValidity inner && VB.length cs == 1 -> cs VB.! 0
        _ -> p{arrayValidity = AllValid}
    typeErr =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Right (typeRep @a)
                    , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                    , callingFunctionName = Just "toVector"
                    , errorColumnName = Nothing
                    }
{-# INLINEABLE toVector #-}

-- | Convert a non-null numeric column to an unboxed 'Double' vector.
toDoubleVector :: Column -> Either DataFrameException (VU.Vector Double)
toDoubleVector col@(Column lt pa) = case lt of
    LNullable inner
        | arrayValidity pa /= AllValid -> Left ExpectedNonNullableException
        | otherwise -> toDoubleVector (Column inner pa{arrayValidity = AllValid})
    LPrimitive PDouble ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimF64 v) -> Right v
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PFloat ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimF32 v) -> Right (VU.map realToFrac v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PInt -> primIntToDbl pa
    LPrimitive PInt64 -> primIntToDbl pa
    LPrimitive PInt32 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI32 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PInt16 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI16 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PInt8 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI8 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord -> primWordToDbl pa
    LPrimitive PWord64 -> primWordToDbl pa
    LPrimitive PWord32 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU32 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord16 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU16 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord8 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU8 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LBoxed ->
        case testEquality (logicalTypeRep lt) (typeRep @Integer) of
            Just Refl -> Right (VB.convert (VB.map fromIntegral (toVectorLogical lt pa)))
            Nothing -> mismatch
    _ -> mismatch
  where
    primIntToDbl p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimI64 v) -> Right (VU.map fromIntegral v)
        EmptyStorage -> Right VU.empty
        _ -> mismatch
    primWordToDbl p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimU64 v) -> Right (VU.map fromIntegral v)
        EmptyStorage -> Right VU.empty
        _ -> mismatch
    mismatch =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Right (typeRep @Double)
                    , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                    , callingFunctionName = Just "toDoubleVector"
                    , errorColumnName = Nothing
                    }

-- | Convert a numeric column to an unboxed 'Float' vector (nulls become NaN).
toFloatVector :: Column -> Either DataFrameException (VU.Vector Float)
toFloatVector col@(Column lt pa) = case lt of
    LNullable inner -> do
        raw <- toFloatVector (Column inner pa{arrayValidity = AllValid})
        let !vm = arrayValidity pa
        pure $ case vm of
            AllValid -> raw
            AllNull -> VU.replicate (arrayLength pa) (0 / 0)
            SomeValid _ _ ->
                VU.imap (\i x -> if validityIsValidAt vm i then x else 0 / 0) raw
    LPrimitive PFloat ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimF32 v) -> Right v
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    _ -> VU.map realToFrac <$> toDoubleVector col
  where
    mismatch :: Either DataFrameException (VU.Vector Float)
    mismatch =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Right (typeRep @Float)
                    , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                    , callingFunctionName = Just "toFloatVector"
                    , errorColumnName = Nothing
                    }

-- | Convert a numeric column to an unboxed 'Int' vector.
toIntVector :: Column -> Either DataFrameException (VU.Vector Int)
toIntVector col@(Column lt pa) = case lt of
    LNullable inner -> case arrayValidity pa of
        AllValid ->
            let p' = case arrayStorage pa of
                    StructStorage cs | consumesValidity inner && VB.length cs == 1 -> cs VB.! 0
                    _ -> pa{arrayValidity = AllValid}
             in toIntVector (Column inner p')
        _ -> Left ExpectedNonNullableException
    LPrimitive PInt -> primI64Out pa
    LPrimitive PInt64 -> primI64Out pa
    LPrimitive PInt32 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI32 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PInt16 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI16 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PInt8 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimI8 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord -> primU64Out pa
    LPrimitive PWord64 -> primU64Out pa
    LPrimitive PWord32 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU32 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord16 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU16 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PWord8 ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimU8 v) -> Right (VU.map fromIntegral v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PDouble ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimF64 v) -> Right (VU.map round v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LPrimitive PFloat ->
        case arrayStorage (materializeWrappers pa) of
            PrimitiveStorage (PrimF32 v) -> Right (VU.map (round . (realToFrac :: Float -> Double)) v)
            EmptyStorage -> Right VU.empty
            _ -> mismatch
    LBoxed ->
        case testEquality (logicalTypeRep lt) (typeRep @Integer) of
            Just Refl -> Right (VB.convert (VB.map fromIntegral (toVectorLogical lt pa)))
            Nothing -> mismatch
    _ -> mismatch
  where
    primI64Out p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimI64 v) -> Right (primI64ToIntVec v)
        EmptyStorage -> Right VU.empty
        _ -> mismatch
    primU64Out p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimU64 v) -> Right (VU.map fromIntegral v)
        EmptyStorage -> Right VU.empty
        _ -> mismatch
    mismatch =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Right (typeRep @Int)
                    , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                    , callingFunctionName = Just "toIntVector"
                    , errorColumnName = Nothing
                    }

-- | Extract a typed unboxed vector directly from a matching primitive column.
toUnboxedVector ::
    forall a.
    (Columnable a, VU.Unbox a) => Column -> Either DataFrameException (VU.Vector a)
toUnboxedVector col@(Column lt pa) = case lt of
    LPrimitive tag ->
        case testEquality (typeRep @a) (logicalTypeRep lt) of
            Just Refl ->
                let p = materializeWrappers pa
                 in case (tag, arrayStorage p) of
                        (_, EmptyStorage) -> Right VU.empty
                        (PInt, PrimitiveStorage (PrimI64 v)) -> Right (primI64ToIntVec v)
                        (PInt8, PrimitiveStorage (PrimI8 v)) -> Right v
                        (PInt16, PrimitiveStorage (PrimI16 v)) -> Right v
                        (PInt32, PrimitiveStorage (PrimI32 v)) -> Right v
                        (PInt64, PrimitiveStorage (PrimI64 v)) -> Right v
                        (PWord, PrimitiveStorage (PrimU64 v)) -> Right (primU64ToWordVec v)
                        (PWord8, PrimitiveStorage (PrimU8 v)) -> Right v
                        (PWord16, PrimitiveStorage (PrimU16 v)) -> Right v
                        (PWord32, PrimitiveStorage (PrimU32 v)) -> Right v
                        (PWord64, PrimitiveStorage (PrimU64 v)) -> Right v
                        (PFloat, PrimitiveStorage (PrimF32 v)) -> Right v
                        (PDouble, PrimitiveStorage (PrimF64 v)) -> Right v
                        (PBool, PrimitiveStorage (PrimBit bs)) -> Right (unpackBitSliceToBools bs)
                        _ -> mismatch
            Nothing -> mismatch
    LNullable (LPrimitive tag) ->
        case testEquality (typeRep @a) (logicalTypeRep (LPrimitive tag)) of
            Just Refl -> case arrayValidity pa of
                AllValid -> toUnboxedVector @a (Column (LPrimitive tag) pa{arrayValidity = AllValid})
                _ -> Left ExpectedNonNullableException
            Nothing -> mismatch
    _ -> toVector @a @VU.Vector col
  where
    mismatch :: Either DataFrameException (VU.Vector a)
    mismatch =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Right (typeRep @a)
                    , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                    , callingFunctionName = Just "toUnboxedVector"
                    , errorColumnName = Nothing
                    }
{-# INLINE toUnboxedVector #-}

-- | Build a column from an unboxed vector and a 'ValidityMask'. When the mask
fromUnboxedWithValidity ::
    forall a.
    (Columnable a, VU.Unbox a) =>
    ValidityMask -> VU.Vector a -> Column
fromUnboxedWithValidity AllValid vec = fromUnboxedVector vec
fromUnboxedWithValidity vm vec = case fromUnboxedVector vec of
    Column lt pa ->
        Column (LNullable lt) (mkPhysicalArray (VU.length vec) vm (arrayStorage pa))
{-# INLINE fromUnboxedWithValidity #-}

-- | Convert any 'Column' to a vector of display 'T.Text' labels (one per row).
columnToTextVec :: Column -> VB.Vector T.Text
columnToTextVec (Column lt pa) =
    let !n = arrayLength pa
        !vm = arrayValidity pa
     in case lt of
            LText -> toVectorLogical LText pa
            LNullable LText ->
                VB.generate n $ \i ->
                    if validityIsValidAt vm i
                        then fromMaybe "null" (indexLogical (LNullable LText) pa i)
                        else "null"
            LNullable _ ->
                VB.generate n $ \i ->
                    if validityIsValidAt vm i
                        then case indexLogical lt pa i of
                            Just x -> T.pack (show x)
                            Nothing -> "null"
                        else "null"
            _ -> VB.generate n (T.pack . show . indexLogical lt pa)

-- | Internal helper for type mismatch errors.
throwTypeMismatch ::
    forall (a :: Type) (b :: Type).
    (Typeable a, Typeable b) => Either DataFrameException Column
throwTypeMismatch =
    Left $
        TypeMismatchException
            MkTypeErrorContext
                { userType = Right (typeRep @b)
                , expectedType = Right (typeRep @a)
                , callingFunctionName = Nothing
                , errorColumnName = Nothing
                }
