{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module DataFrame.Internal.Interpreter (
    -- * New core API
    Value (..),
    Ctx (..),
    eval,
    materialize,

    -- * Backward-compatible API
    interpret,
    interpretSafe,
    interpretAggregation,
    interpretAggregationLayout,
    AggregationResult (..),
) where

import Control.Monad.ST (runST)
import Data.Bifunctor (first)
import Data.Dynamic (Dynamic, toDyn)
import qualified Data.Map as M
import Data.Maybe (fromMaybe, isJust, isNothing)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Text.Internal (Text (..))
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import DataFrame.Errors
import DataFrame.Internal.Aggregation.Kernel.Distinct (
    countDistinctColumn,
    countDistinctGroups,
 )
import DataFrame.Internal.Column
import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    testBitSlice,
    validityIsValidAt,
 )
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    PrimitiveTag (..),
    isFloatingLogical,
    isIntegralLogical,
    isNumericLogical,
    logicalType,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    DictionaryProperties (..),
    PackedBytes (..),
    PackedTextView (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    byteOffsetsCount,
    indexVecAt,
    materializeWrappers,
    mkDictionaryArray,
    packedBytesSlice,
    packedTextViewLength,
    primI64ToIntVec,
 )
import DataFrame.Internal.Data.PackedText.Regex (packedRegexReplace, regexValid)
import DataFrame.Internal.Data.PackedText.Utf8 (
    isValidUtf8Slice,
    lenientDecodeSlice,
 )
import DataFrame.Internal.DataFrame
import DataFrame.Internal.Expression
import qualified DataFrame.Internal.Grouping as G
import DataFrame.Internal.Grouping.Partition (
    GroupLayout (..),
    GroupedDataFrame (..),
    sizesFromOffsets,
 )
import DataFrame.Internal.Interpreter.Closure
import qualified DataFrame.Internal.Interpreter.Kernels as K
import Type.Reflection (
    SomeTypeRep (..),
    Typeable,
    typeRep,
 )

import Data.Int (Int16, Int32, Int64, Int8)
import Data.Word (Word64)
import GHC.Float (castDoubleToWord64)
import Unsafe.Coerce (unsafeCoerce)

-- Specializations for the primary hot types (Double and Int).
{-# SPECIALIZE foldLinearGroups ::
    ((Double, Int) -> Double -> (Double, Int)) ->
    (Double, Int) ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
    #-}
{-# SPECIALIZE foldLinearGroups ::
    ((Double, Int) -> Int -> (Double, Int)) ->
    (Double, Int) ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
    #-}
{-# SPECIALIZE foldLinearGroups ::
    (Int -> Double -> Int) ->
    Int ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
    #-}
{-# SPECIALIZE foldLinearGroups ::
    (Int -> Int -> Int) ->
    Int ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
    #-}
{-# SPECIALIZE foldLinearGroups ::
    (Double -> Double -> Double) ->
    Double ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
    #-}

-- mapColumn: hot paths (finalize, Double, Int, toDouble, Bool)
{-# SPECIALIZE mapColumn ::
    ((Double, Int) -> Double) -> Column -> Either DataFrameException Column
    #-}
{-# SPECIALIZE mapColumn ::
    (Double -> Double) -> Column -> Either DataFrameException Column
    #-}
{-# SPECIALIZE mapColumn ::
    (Int -> Int) -> Column -> Either DataFrameException Column
    #-}
{-# SPECIALIZE mapColumn ::
    (Int -> Double) -> Column -> Either DataFrameException Column
    #-}
{-# SPECIALIZE mapColumn ::
    (Bool -> Bool) -> Column -> Either DataFrameException Column
    #-}

-- | The result of interpreting an expression; literals stay scalar.
data Value a where
    -- | A single value, not yet broadcast to any length.
    Scalar ::
        (Columnable a) =>
        !a ->
        -- | A flat column, one element per row (or per group once aggregated).
        Value a
    Flat ::
        (Columnable a) =>
        !Column ->
        -- | A grouped column: one 'Column' slice per group.
        Value a
    Group :: (Columnable a) => !(V.Vector Column) -> Value a

instance (Show a) => Show (Value a) where
    show (Scalar v) = show v
    show (Flat v) = show v
    show (Group v) = show v

-- | The interpretation context.
data Ctx
    = FlatCtx DataFrame
    | GroupCtx DataFrame GroupLayout

-- | Force a 'Value' into a flat 'Column' of the given length.
materialize :: forall a. (Columnable a) => Int -> Value a -> Column
materialize n (Scalar v) = broadcastScalar @a n v
materialize _ (Flat c) = c
materialize _ (Group _) =
    error "materialize: cannot flatten a grouped value to a single column"

-- | Replicate a scalar to a column of length @n@ in the cheapest form.
broadcastScalar :: forall a. (Columnable a) => Int -> a -> Column
broadcastScalar n v
    | n <= 1 = fromVector @a (V.replicate n v)
    | otherwise =
        case fromVector @a (V.singleton v) of
            Column _ pa1 -> mkBroadcastColumn @a n pa1

-- | Apply a pure function to a 'Value'.
liftValue ::
    (Columnable b, Columnable a) =>
    (b -> a) -> Value b -> Either DataFrameException (Value a)
liftValue f (Scalar v) = Right (Scalar (f v))
liftValue f (Flat col) = Flat <$> mapColumn f col
liftValue f (Group gs) = Group <$> V.mapM (mapColumn f) gs
{-# INLINEABLE liftValue #-}

-- | Apply a binary function to two 'Value's, degenerating when one is scalar.
liftValue2 ::
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> a) ->
    Value c ->
    Value b ->
    Either DataFrameException (Value a)
liftValue2 f (Scalar l) (Scalar r) = Right (Scalar (f l r))
liftValue2 f (Scalar l) v = liftValue (f l) v
liftValue2 f v (Scalar r) = liftValue (`f` r) v
liftValue2 f (Flat l) (Flat r) = Flat <$> zipWithColumns f l r
liftValue2 f (Group ls) (Group rs)
    | V.length ls == V.length rs =
        Group <$> V.zipWithM (zipWithColumns f) ls rs
liftValue2 _ (Flat _) (Group _) =
    Left $ AggregatedAndNonAggregatedException "aggregated" "non-aggregated"
liftValue2 _ (Group _) (Flat _) =
    Left $ AggregatedAndNonAggregatedException "non-aggregated" "aggregated"
liftValue2 _ (Group _) (Group _) =
    Left $ InternalException "Group count mismatch in binary operation"
{-# INLINEABLE liftValue2 #-}

-- | If-then-else over values already computed for every row.
branchValue ::
    forall a.
    (Columnable a) =>
    Value Bool ->
    Value a ->
    Value a ->
    Either DataFrameException (Value a)
branchValue (Scalar True) l _ = Right l
branchValue (Scalar False) _ r = Right r
branchValue (Flat cc) l r = do
    lc <- alongside cc l
    rc <- alongside cc r
    Flat <$> chooseRows cc lc rc
branchValue (Group cgs) l r =
    Group
        <$> V.imapM
            ( \i cc -> do
                lc <- alongside cc =<< groupAt i l
                rc <- alongside cc =<< groupAt i r
                chooseRows cc lc rc
            )
            cgs

shapeMismatch :: DataFrameException
shapeMismatch =
    AggregatedAndNonAggregatedException "if-then-else branches" "mismatched shapes"

-- | A branch as a column with one value per row of the condition column.
alongside ::
    forall a.
    (Columnable a) => Column -> Value a -> Either DataFrameException Column
alongside cc (Scalar x) = Right (broadcastScalar (columnLength cc) x)
alongside _ (Flat c) = Right c
alongside _ (Group _) = Left shapeMismatch

-- | The part of a branch that belongs to group @i@.
groupAt :: Int -> Value a -> Either DataFrameException (Value a)
groupAt _ v@(Scalar _) = Right v
groupAt i (Group gs) | i < V.length gs = Right (Flat (gs V.! i))
groupAt _ _ = Left shapeMismatch

chooseRows :: Column -> Column -> Column -> Either DataFrameException Column
chooseRows cc lc rc = do
    cs <- conditionVector cc
    let n = VU.length cs
    both <- mappendColumns lc rc
    pure (atIndicesStable (VU.imap (\i c -> if c then i else n + i) cs) both)

-- | A condition with nulls is an error.
conditionVector :: Column -> Either DataFrameException (VU.Vector Bool)
conditionVector col = case viewBitColumn col of
    Just (AllValid, bs) -> Right (VU.generate (bitLength bs) (testBitSlice bs))
    _ -> toVector @Bool @VU.Vector col

-- | Extract a null-free unboxed vector from a primitive column (including
asCleanUnboxed :: forall a. (Columnable a) => Column -> Maybe (VU.Vector a)
asCleanUnboxed (Column lt pa@(PhysicalArray _ AllValid _)) = case lt of
    LPrimitive tag -> matchTag tag (arrayStorage (materializeWrappers pa))
    LNullable (LPrimitive tag) -> matchTag tag (arrayStorage (materializeWrappers pa))
    _ -> Nothing
  where
    matchTag :: forall x. PrimitiveTag x -> PhysicalStorage -> Maybe (VU.Vector a)
    matchTag tag (PrimitiveStorage b)
        | Just Refl <- testEquality (logicalTypeRep (LPrimitive tag)) (typeRep @a) = case (tag, b) of
            (PInt, PrimI64 v) -> Just (primI64ToIntVec v)
            (PInt64, PrimI64 v) -> Just v
            (PInt32, PrimI32 v) -> Just v
            (PInt16, PrimI16 v) -> Just v
            (PInt8, PrimI8 v) -> Just v
            (PWord, PrimU64 v) -> Just (VU.map fromIntegral v)
            (PWord64, PrimU64 v) -> Just v
            (PWord32, PrimU32 v) -> Just v
            (PWord16, PrimU16 v) -> Just v
            (PWord8, PrimU8 v) -> Just v
            (PDouble, PrimF64 v) -> Just v
            (PFloat, PrimF32 v) -> Just v
            (PBool, PrimBit bs) -> Just (VU.generate (bitLength bs) (testBitSlice bs))
            _ -> Nothing
        | otherwise = Nothing
    matchTag _ _ = Nothing
asCleanUnboxed _ = Nothing

asCleanPackedText :: Column -> Maybe PackedTextView
asCleanPackedText (Column lt (PhysicalArray _ AllValid st))
    | isTextLike lt = case st of
        PackedBytesStorage pb ->
            Just (PackedTextView pb Nothing False)
        DictionaryStorage ixs props vals
            | PackedBytesStorage pb <- arrayStorage vals ->
                Just (PackedTextView pb (Just ixs) (dictionaryIsUnique props))
        _ -> Nothing
  where
    isTextLike LText = True
    isTextLike (LNullable LText) = True
    isTextLike _ = False
asCleanPackedText _ = Nothing

packedTextDataToColumn :: PackedTextView -> Column
packedTextDataToColumn p@(PackedTextView pb Nothing _) =
    mkTextColumn (packedTextViewLength p) AllValid pb
packedTextDataToColumn (PackedTextView pb (Just ixs) isUniq) =
    let !dictN = max 0 (byteOffsetsCount (packedOffsets pb) - 1)
        !valsArr = mkPhysicalArray dictN AllValid (PackedBytesStorage pb)
     in Column
            LText
            (mkDictionaryArray AllValid ixs (DictionaryProperties isUniq False) valsArr)

packedTextViewIndex :: PackedTextView -> Int -> T.Text
packedTextViewIndex (PackedTextView pb mIxs _) i =
    let !r = maybe i (`indexVecAt` i) mIxs
        (arr, o, l) = packedBytesSlice pb r
     in if l == 0
            then T.empty
            else
                if isValidUtf8Slice arr o l then Text arr o l else lenientDecodeSlice arr o l
{-# INLINE packedTextViewIndex #-}

withPrimUnbox :: PrimitiveTag a -> ((VU.Unbox a) => r) -> r
withPrimUnbox PInt k = k
withPrimUnbox PInt8 k = k
withPrimUnbox PInt16 k = k
withPrimUnbox PInt32 k = k
withPrimUnbox PInt64 k = k
withPrimUnbox PWord k = k
withPrimUnbox PWord8 k = k
withPrimUnbox PWord16 k = k
withPrimUnbox PWord32 k = k
withPrimUnbox PWord64 k = k
withPrimUnbox PFloat k = k
withPrimUnbox PDouble k = k
withPrimUnbox PBool k = k

-- | A value as a kernel operand: a literal or a null-free unboxed column.
operand :: forall a. (Columnable a) => Value a -> Maybe (K.Operand a)
operand (Scalar s) = Just (K.Literal s)
operand (Flat col) = K.Column <$> asCleanUnboxed @a col
operand _ = Nothing

fromOperand :: (Columnable a, VU.Unbox a) => K.Operand a -> Value a
fromOperand (K.Literal x) = Scalar x
fromOperand (K.Column v) = Flat (fromUnboxedVector v)

-- | A column loop for a built-in binary operator, if it can run.
builtinBinary ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    BinOpId -> Maybe (Value c -> Value b -> Maybe (Value a))
builtinBinary name = do
    Refl <- testEquality (typeRep @c) (typeRep @b)
    case (comparison, arithmetic, integral, textEquality, textContains) of
        (Just run, _, _, _, _) -> Just run
        (_, Just run, _, _, _) -> Just run
        (_, _, Just run, _, _) -> Just run
        (_, _, _, Just run, _) -> Just run
        (_, _, _, _, found) -> found
  where
    -- Int-only integer division and remainder.
    integral :: (c ~ b) => Maybe (Value c -> Value c -> Maybe (Value a))
    integral = do
        Refl <- testEquality (typeRep @a) (typeRep @Int)
        Refl <- testEquality (typeRep @c) (typeRep @Int)
        op <- case name of
            BDiv -> Just div
            BMod -> Just mod
            _ -> Nothing
        -- Non-zero, non-(-1) literals only: avoids zero and minBound/-1.
        Just $ \l r -> case r of
            Scalar k
                | k /= 0 && k /= (-1) ->
                    fromOperand <$> (K.zipOperands op <$> operand l <*> operand r)
            _ -> Nothing
    textContains :: (c ~ b) => Maybe (Value c -> Value c -> Maybe (Value a))
    textContains = do
        Refl <- testEquality (typeRep @c) (typeRep @T.Text)
        Refl <- testEquality (typeRep @a) (typeRep @Bool)
        case name of
            BContains -> Just packedContains
            _ -> Nothing
    comparison :: (c ~ b) => Maybe (Value c -> Value c -> Maybe (Value a))
    comparison = do
        Refl <- testEquality (typeRep @a) (typeRep @Bool)
        op <- K.cmpOpOf name
        run <- K.compareOperands @c
        Just (\l r -> fromOperand <$> (run op <$> operand l <*> operand r))
    arithmetic :: (c ~ b) => Maybe (Value c -> Value c -> Maybe (Value a))
    arithmetic = do
        Refl <- testEquality (typeRep @a) (typeRep @c)
        op <- K.arithOpOf name
        run <- K.arithOperands @c
        case logicalType @c of
            LPrimitive p ->
                withPrimUnbox p $
                    Just (\l r -> fromOperand <$> (run op <$> operand l <*> operand r))
            _ -> Nothing
    textEquality :: (c ~ b) => Maybe (Value c -> Value c -> Maybe (Value a))
    textEquality = do
        Refl <- testEquality (typeRep @c) (typeRep @T.Text)
        Refl <- testEquality (typeRep @a) (typeRep @Bool)
        wantEq <- case name of
            BEq -> Just True
            BNeq -> Just False
            _ -> Nothing
        Just (packedEquals wantEq)

-- | Column on the left, needle on the right; not used if needle has U+FFFD.
packedContains :: Value T.Text -> Value T.Text -> Maybe (Value Bool)
packedContains (Flat col) (Scalar t)
    | Just p <- asCleanPackedText col
    , not (T.any (== '\xFFFD') t) =
        Just (Flat (fromUnboxedVector (K.packedContainsLit p t)))
packedContains _ _ = Nothing

-- | Not used when the literal contains U+FFFD (see 'K.packedEqLit').
packedEquals :: Bool -> Value T.Text -> Value T.Text -> Maybe (Value Bool)
packedEquals wantEq l r = do
    (p, t) <- case (l, r) of
        (Flat col, Scalar t) | Just p <- asCleanPackedText col -> Just (p, t)
        (Scalar t, Flat col) | Just p <- asCleanPackedText col -> Just (p, t)
        _ -> Nothing
    if T.any (== '\xFFFD') t
        then Nothing
        else Just (Flat (fromUnboxedVector (K.packedEqLit wantEq p t)))

-- | As 'builtinBinary', for unary operators.
builtinUnary ::
    forall b a.
    (Columnable b, Columnable a) => UnOpId -> Maybe (Value b -> Maybe (Value a))
builtinUnary UToDouble
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int)
    , Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just $ \v -> case operand v of
            Just (K.Column x) -> Just (Flat (fromUnboxedVector (K.intToDouble x)))
            _ -> Nothing
builtinUnary UTextLength
    | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text)
    , Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        Just $ \case
            Flat col
                | Just p <- asCleanPackedText col ->
                    Just (Flat (fromUnboxedVector (K.packedCharCount p)))
            _ -> Nothing
builtinUnary (URegexReplace pat repl)
    | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text)
    , Just Refl <- testEquality (typeRep @a) (typeRep @T.Text)
    , regexValid pat =
        Just $ \case
            Flat col
                | Just p <- asCleanPackedText col ->
                    Just (Flat (packedTextDataToColumn (packedRegexReplace pat repl p)))
            _ -> Nothing
builtinUnary _ = Nothing

applyUnary ::
    forall op b a.
    (UnaryOp op, Columnable b, Columnable a) =>
    op b a -> Value b -> Either DataFrameException (Value a)
applyUnary op v = case builtinOf (unaryId op) >>= builtinUnary @b @a >>= ($ v) of
    Just out -> Right out
    Nothing -> liftValue (fastUnaryFn @b @a (unaryId op) (unaryFn op)) v

applyBinary ::
    forall op c b a.
    (BinaryOp op, Columnable c, Columnable b, Columnable a) =>
    op c b a -> Value c -> Value b -> Either DataFrameException (Value a)
applyBinary op l r = case builtinOf (binaryId op) >>= builtinBinary @c @b @a >>= (\run -> run l r) of
    Just out -> Right out
    Nothing -> liftValue2 (binaryFn op) l r

emptyColumnOf :: forall a. (Columnable a) => Column
emptyColumnOf = fromVector @a V.empty

partialFailure :: DataFrameException
partialFailure = InternalException "partial operator failed"

generateCleanSafe ::
    forall a.
    (Columnable a) =>
    Int -> (Int -> Maybe a) -> Either DataFrameException Column
generateCleanSafe n g = case logicalType @a of
    LPrimitive p -> withPrimUnbox p $ runST $ do
        mv <- VUM.new n
        let go !i
                | i >= n = Right . fromUnboxedVector <$> VU.unsafeFreeze mv
                | otherwise = case g i of
                    Nothing -> pure (Left partialFailure)
                    Just !y -> VUM.unsafeWrite mv i y >> go (i + 1)
        go 0
    _ -> maybe (Left partialFailure) (Right . fromVector @a) (V.generateM n g)

mapColumnSafe ::
    forall b a.
    (Columnable b, Columnable a) =>
    (b -> Maybe a) -> Column -> Either DataFrameException Column
mapColumnSafe sf col = case asCleanUnboxed @b col of
    Just v ->
        case logicalType @b of
            LPrimitive p -> withPrimUnbox p $ generateCleanSafe @a (VU.length v) (sf . VU.unsafeIndex v)
            _ -> fallback
    Nothing -> fallback
  where
    fallback = case toVector @b @V.Vector col of
        Right vec -> generateCleanSafe @a (V.length vec) (sf . V.unsafeIndex vec)
        Left _ -> mapNullableSafe sf col

mapNullableSafe ::
    forall b a.
    (Columnable b, Columnable a) =>
    (b -> Maybe a) -> Column -> Either DataFrameException Column
mapNullableSafe sf col = case toVector @(Maybe b) @V.Vector col of
    Right vec ->
        if V.all (maybe True (isJust . sf)) vec
            then mapColumn (fromMaybe (error "validated") . sf) col
            else Left partialFailure
    Left _ ->
        mapColumn @b @a (\_ -> error "type mismatch") (sliceColumn 0 0 col)

zipWithColumnsSafe ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> Maybe a) -> Column -> Column -> Either DataFrameException Column
zipWithColumnsSafe sf left right = case (toVector @c @V.Vector left, toVector @b @V.Vector right) of
    (Right vl, Right vr) ->
        let !n = min (V.length vl) (V.length vr)
         in generateCleanSafe @a n (\i -> sf (V.unsafeIndex vl i) (V.unsafeIndex vr i))
    _ -> zipNullableSafe sf left right

zipNullableSafe ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> Maybe a) -> Column -> Column -> Either DataFrameException Column
zipNullableSafe sf left right =
    case (toVector @(Maybe c) @V.Vector left, toVector @(Maybe b) @V.Vector right) of
        (Right vl, Right vr) ->
            let !n = min (V.length vl) (V.length vr)
                check !i
                    | i >= n = True
                    | otherwise = case (V.unsafeIndex vl i, V.unsafeIndex vr i) of
                        (Just x, Just y) -> case sf x y of
                            Nothing -> False
                            Just !_ -> check (i + 1)
                        _ -> check (i + 1)
             in if check 0
                    then zipWithColumns (\u w -> fromMaybe (error "validated") (sf u w)) left right
                    else Left partialFailure
        _ ->
            zipWithColumns @c @b @a
                (\_ _ -> error "type mismatch")
                (sliceColumn 0 0 left)
                (sliceColumn 0 0 right)

liftValueSafe ::
    forall b a.
    (Columnable b, Columnable a) =>
    Int -> (b -> Maybe a) -> Value b -> Either DataFrameException (Value a)
liftValueSafe activeRows sf (Scalar v)
    | activeRows <= 0 = Right (Flat (emptyColumnOf @a))
    | otherwise = maybe (Left partialFailure) (Right . Scalar) (sf v)
liftValueSafe _ sf (Flat col) = Flat <$> mapColumnSafe sf col
liftValueSafe _ sf (Group gs) = Group <$> V.mapM (mapColumnSafe sf) gs

liftValue2Safe ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    Int ->
    (c -> b -> Maybe a) ->
    Value c ->
    Value b ->
    Either DataFrameException (Value a)
liftValue2Safe activeRows sf (Scalar l) (Scalar r)
    | activeRows <= 0 = Right (Flat (emptyColumnOf @a))
    | otherwise = maybe (Left partialFailure) (Right . Scalar) (sf l r)
liftValue2Safe activeRows sf (Scalar l) v = liftValueSafe activeRows (sf l) v
liftValue2Safe activeRows sf v (Scalar r) = liftValueSafe activeRows (`sf` r) v
liftValue2Safe _ sf (Flat l) (Flat r) = Flat <$> zipWithColumnsSafe sf l r
liftValue2Safe _ sf (Group ls) (Group rs)
    | V.length ls == V.length rs =
        Group <$> V.zipWithM (zipWithColumnsSafe sf) ls rs
liftValue2Safe _ _ (Flat _) (Group _) =
    Left $ AggregatedAndNonAggregatedException "aggregated" "non-aggregated"
liftValue2Safe _ _ (Group _) (Flat _) =
    Left $ AggregatedAndNonAggregatedException "non-aggregated" "aggregated"
liftValue2Safe _ _ (Group _) (Group _) =
    Left $ InternalException "Group count mismatch in binary operation"

applyUnaryWith ::
    forall op b a.
    (UnaryOp op, Columnable b, Columnable a) =>
    Bool -> Int -> op b a -> Value b -> Either DataFrameException (Value a)
applyUnaryWith True activeRows op v
    | Just sf <- safeUnaryOf op = liftValueSafe activeRows sf v
applyUnaryWith _ _ op v = applyUnary op v

applyBinaryWith ::
    forall op c b a.
    (BinaryOp op, Columnable c, Columnable b, Columnable a) =>
    Bool ->
    Int ->
    op c b a ->
    Value c ->
    Value b ->
    Either DataFrameException (Value a)
applyBinaryWith True activeRows op l r
    | Just sf <- safeBinaryOf op = liftValue2Safe activeRows sf l r
applyBinaryWith _ _ op l r = applyBinary op l r

-- | The rows of the frame an evaluation covers.
data Rows = AllRows | Rows !(VU.Vector Int)

data Env = Env {envFrame :: DataFrame, envRows :: Rows, envSafe :: !Bool}

frameRows :: Env -> Int
frameRows env = fst (dataframeDimensions (envFrame env))

rowCount :: Env -> Int
rowCount env = case envRows env of
    AllRows -> frameRows env
    Rows sel -> VU.length sel

-- | Keep only the covered rows of a value computed for the whole frame.
restrict :: Rows -> Value a -> Value a
restrict (Rows sel) (Flat col) = Flat (atIndicesStable sel col)
restrict _ v = v

-- | The rows at these positions of the rows already covered.
narrow :: Env -> VU.Vector Int -> Env
narrow env positions = env{envRows = Rows rows}
  where
    rows = case envRows env of
        AllRows -> positions
        Rows sel -> VU.unsafeBackpermute sel positions

-- | Identifies an expression built only from columns, literals and built-ins.
data Key
    = KeyColumn T.Text SomeTypeRep
    | KeyLiteral Literal
    | KeyUnary UnOpId SomeTypeRep Key
    | KeyBinary BinOpId SomeTypeRep Key Key
    deriving (Eq, Ord)

data Literal
    = LitDouble Word64
    | LitInt Int
    | LitBool Bool
    | LitText T.Text
    deriving (Eq, Ord)

-- | Keys are only built for expressions up to this many nodes.
maxKeyNodes :: Int
maxKeyNodes = 32

keyOf :: (Columnable a) => Expr a -> Maybe Key
keyOf expr = fst <$> go maxKeyNodes expr
  where
    -- Returns the key and the node budget left.
    go :: forall x. (Columnable x) => Int -> Expr x -> Maybe (Key, Int)
    go budget _ | budget <= 0 = Nothing
    go budget e = case e of
        Col name -> Just (KeyColumn name (SomeTypeRep (typeRep @x)), budget - 1)
        Lit v -> (\l -> (KeyLiteral l, budget - 1)) <$> literalKey v
        Unary op (inner :: Expr b) -> do
            tag <- builtinOf (unaryId op)
            _ <- builtinUnary @b @x tag
            (k, left) <- go (budget - 1) inner
            Just (KeyUnary tag (SomeTypeRep (typeRep @b)) k, left)
        Binary op (l :: Expr c) (r :: Expr b) -> do
            tag <- builtinOf (binaryId op)
            _ <- builtinBinary @c @b @x tag
            -- A division is shareable only with a safe literal divisor.
            if tag `elem` [BDiv, BMod]
                then case r of
                    Lit (k :: b)
                        | Just Refl <- testEquality (typeRep @b) (typeRep @Int)
                        , k /= 0
                        , k /= (-1) ->
                            Just ()
                    _ -> Nothing
                else Just ()
            (kl, afterLeft) <- go (budget - 1) l
            (kr, left) <- go afterLeft r
            Just (KeyBinary tag (SomeTypeRep (typeRep @c)) kl kr, left)
        _ -> Nothing

literalKey :: forall a. (Columnable a) => a -> Maybe Literal
literalKey v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just (LitDouble (castDoubleToWord64 v))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = Just (LitInt v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) = Just (LitBool v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = Just (LitText v)
    | otherwise = Nothing

-- | The keys of operator nodes that occur more than once in an expression.
repeatedKeys :: (Columnable a) => Expr a -> S.Set Key
repeatedKeys expr = M.keysSet (M.filter (> 1) (countAny expr M.empty))
  where
    countAny :: forall x. Expr x -> M.Map Key Int -> M.Map Key Int
    countAny e seen = case e of
        Unary _ inner -> countAny inner (note e seen)
        Binary _ l r -> countAny r (countAny l (note e seen))
        If c l r -> countAny r (countAny l (countAny c seen))
        Lam body -> countAny body seen
        App f x -> countAny x (countAny f seen)
        _ -> seen
    note :: forall x. (Columnable x) => Expr x -> M.Map Key Int -> M.Map Key Int
    note e seen = maybe seen (\k -> M.insertWith (+) k (1 :: Int) seen) (keyOf e)

data Sharing = Sharing
    { repeated :: !(S.Set Key)
    , rowsAsked :: !(M.Map Key Int)
    -- ^ How many rows each repeated key has been computed for so far.
    , computed :: !(M.Map Key Column)
    -- ^ Results kept for the whole frame.
    , bytesKept :: !Int
    }

-- | Results kept for reuse during one evaluation may total this many bytes.
maxBytesKept :: Int
maxBytesKept = 256 * 1024 * 1024

newtype Eval a = Eval
    {runEval :: Sharing -> Either DataFrameException (a, Sharing)}

instance Functor Eval where
    fmap f (Eval m) = Eval (fmap (first f) . m)

instance Applicative Eval where
    pure x = Eval (\s -> Right (x, s))
    Eval mf <*> Eval mx = Eval $ \s -> do
        (f, s') <- mf s
        (x, s'') <- mx s'
        Right (f x, s'')

instance Monad Eval where
    Eval m >>= k = Eval $ \s -> do
        (x, s') <- m s
        runEval (k x) s'

failing :: Either DataFrameException a -> Eval a
failing r = Eval (\s -> fmap (,s) r)

inContext :: (Show e) => Expr e -> Eval a -> Eval a
inContext expr (Eval m) = Eval (addContext expr . m)

evalFlat ::
    (Columnable a) =>
    Bool -> DataFrame -> Expr a -> Either DataFrameException (Value a)
evalFlat isSafe df expr =
    fst
        <$> runEval
            (evalRows (Env df AllRows isSafe) expr)
            (Sharing (repeatedKeys expr) M.empty M.empty 0)

evalRows :: forall a. (Columnable a) => Env -> Expr a -> Eval (Value a)
evalRows env expr = case expr of
    Lit v -> pure (Scalar v)
    Unary{} -> evalShared env expr
    Binary{} -> evalShared env expr
    CastWith name tag onResult
        | envSafe env -> inContext expr $ failing $ do
            let df = envFrame env
            case getColumn name df of
                Nothing ->
                    Left $ ColumnsNotFoundException [name] "" (M.keys $ columnIndices df)
                Just c ->
                    let sub = case envRows env of
                            AllRows -> c
                            Rows sel -> atIndicesStable sel c
                     in Flat <$> promoteWithMode True tag onResult sub
    CastExprWith tag onResult (inner :: Expr src)
        | envSafe env -> inContext expr $ do
            v <- evalRows @src env inner
            failing $ case v of
                Scalar s
                    | rowCount env <= 0 -> Right (Flat (emptyColumnOf @a))
                    | otherwise ->
                        Flat <$> promoteWithMode True tag onResult (fromList @src [s])
                Flat col -> Flat <$> promoteWithMode True tag onResult col
                Group gs -> Group <$> V.mapM (promoteWithMode True tag onResult) gs
    If cond l r -> inContext expr $ do
        c <- evalRows env cond
        case c of
            Scalar holds -> do
                -- The other branch runs on no rows; it can only report columns.
                let (chosen, other) = if holds then (l, r) else (r, l)
                _ <- evalRows (narrow env VU.empty) other
                evalRows env chosen
            Flat cc -> do
                cs <- failing (conditionVector cc)
                let (yes, no) = K.partitionRows cs
                lv <- evalArm env yes l
                rv <- evalArm env no r
                failing (mergeArms cs yes no lv rv)
            Group _ -> failing (Left (InternalException "grouped condition in a flat frame"))
    App{} ->
        inContext
            expr
            (evalAppliedWith (envSafe env) (rowCount env) failing (evalRows env) expr)
    -- Aggregations and windows need every row; then keep the covered ones.
    _ ->
        failing
            ( restrict (envRows env)
                <$> evalWith (envSafe env) (FlatCtx (envFrame env)) expr
            )

-- | Evaluate an operator node, reusing a result kept for the whole frame.
evalShared :: forall a. (Columnable a) => Env -> Expr a -> Eval (Value a)
evalShared env expr = Eval $ \s -> case keyOf expr of
    Just key
        | S.member key (repeated s) -> case M.lookup key (computed s) of
            Just col -> Right (restrict (envRows env) (Flat col), s)
            Nothing -> runEval (askFor key) s
    _ -> runEval (evalNode env expr) s
  where
    total = frameRows env
    askFor key = Eval $ \s ->
        let asked = M.findWithDefault 0 key (rowsAsked s) + rowCount env
         in if asked >= total && bytesKept s + 8 * total <= maxBytesKept
                then do
                    (full, s') <- runEval (evalNode env{envRows = AllRows} expr) s
                    Right (restrict (envRows env) full, keep key full s')
                else runEval (evalNode env expr) s{rowsAsked = M.insert key asked (rowsAsked s)}
    keep :: Key -> Value a -> Sharing -> Sharing
    keep key (Flat col) s =
        s
            { computed = M.insert key col (computed s)
            , bytesKept = bytesKept s + columnBytes col
            }
    keep _ _ s = s

evalNode :: forall a. (Columnable a) => Env -> Expr a -> Eval (Value a)
evalNode env expr = inContext expr $ case expr of
    Unary op inner ->
        evalRows env inner
            >>= failing . applyUnaryWith (envSafe env) (rowCount env) op
    Binary op l r -> do
        lv <- evalRows env l
        rv <- evalRows env r
        failing (applyBinaryWith (envSafe env) (rowCount env) op lv rv)
    _ -> evalRows env expr

columnBytes :: Column -> Int
columnBytes (Column lt (PhysicalArray len _ (PrimitiveStorage _))) = case lt of
    LPrimitive PBool -> len
    LNullable (LPrimitive PBool) -> len
    _ -> 8 * len
columnBytes c = 16 * columnLength c

-- | A branch computed for every covered row, or only for the rows choosing it.
data Arm a = ForEveryRow (Value a) | ForChosenRows (Value a)

-- | A column or literal is already there for every row; else compute lazily.
evalArm :: (Columnable a) => Env -> VU.Vector Int -> Expr a -> Eval (Arm a)
evalArm env chosen expr = case expr of
    Col _ -> ForEveryRow <$> evalRows env expr
    Lit _ -> ForEveryRow <$> evalRows env expr
    _ -> ForChosenRows <$> evalRows (narrow env chosen) expr

-- | Each row's value from the branch its condition chooses.
mergeArms ::
    forall a.
    (Columnable a) =>
    VU.Vector Bool ->
    VU.Vector Int ->
    VU.Vector Int ->
    Arm a ->
    Arm a ->
    Either DataFrameException (Value a)
mergeArms cs yes no l r = case (K.mergeBranches @a, branch l, branch r, logicalType @a) of
    (Just run, Just lb, Just rb, LPrimitive p) ->
        withPrimUnbox p $ Right (Flat (fromUnboxedVector (run cs lb rb)))
    _
        | VU.null no -> Right (Flat lc)
        | VU.null yes -> Right (Flat rc)
        | otherwise -> do
            both <- mappendColumns lc rc
            -- Row i reads the next unused value of its branch.
            let place (y, f) c = if c then (y + 1, f) else (y, f + 1)
                taken = VU.prescanl' place (0, VU.length yes) cs
                source = VU.zipWith (\c (y, f) -> if c then y else f) cs taken
            Right (Flat (atIndicesStable source both))
  where
    branch :: Arm a -> Maybe (K.Branch a)
    branch arm = case arm of
        ForEveryRow v ->
            (\case K.Literal x -> K.Constant x; K.Column xs -> K.EveryRow xs)
                <$> operand v
        ForChosenRows v ->
            (\case K.Literal x -> K.Constant x; K.Column xs -> K.ChosenRows xs)
                <$> operand v
    -- The generic path wants each branch as one value per row choosing it.
    chosenColumn :: VU.Vector Int -> Arm a -> Column
    chosenColumn rows arm = case arm of
        ForEveryRow v -> materialize @a (VU.length rows) (restrict (Rows rows) v)
        ForChosenRows v -> materialize @a (VU.length rows) v
    lc = chosenColumn yes l
    rc = chosenColumn no r

-- | Annotate any 'TypeMismatchException' with the expression being evaluated.
addContext ::
    (Show a) => Expr a -> Either DataFrameException b -> Either DataFrameException b
addContext expr = first (enrichError (show expr))

enrichError :: String -> DataFrameException -> DataFrameException
enrichError loc (TypeMismatchException ctx) =
    TypeMismatchException
        ctx
            { callingFunctionName =
                callingFunctionName ctx <|+> Just "eval"
            , errorColumnName =
                errorColumnName ctx <|+> Just loc
            }
  where
    Nothing <|+> b = b
    a <|+> _ = a
enrichError _ e = e

-- | Given a flat column and grouping metadata, produce one 'Column' per group.
sliceGroups :: Column -> VU.Vector Int -> VU.Vector Int -> V.Vector Column
sliceGroups col os indices =
    let !sorted = atIndicesStable indices col
        !nGroups = VU.length os - 1
        start i = os `VU.unsafeIndex` i
        len i = os `VU.unsafeIndex` (i + 1) - start i
     in V.generate nGroups $ \i -> sliceColumn (start i) (len i) sorted
{-# INLINE sliceGroups #-}

numGroups :: GroupLayout -> Int
numGroups = glGroupCount

-- | Build the inverse of a permutation vector.
invertPermutation :: VU.Vector Int -> VU.Vector Int
invertPermutation perm = VU.create $ do
    let !n = VU.length perm
    inv <- VUM.new n
    VU.imapM_ (flip (VUM.unsafeWrite inv)) perm
    return inv
{-# INLINE invertPermutation #-}

-- | Coerce a column to type @a@, then apply @onResult@ to each element.
promoteColumnWith ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    (Either String a -> b) -> Column -> Either DataFrameException Column
promoteColumnWith onResult col
    | hasElemType @b col = Right col
    | hasElemType @a col = mapColumn @a (onResult . Right) col
    | Just result <- tryMaybeWrap @a @b onResult col = result
    | otherwise =
        case testEquality (typeRep @a) (typeRep @Double) of
            Just Refl -> promoteToDoubleWith onResult col
            Nothing ->
                case testEquality (typeRep @a) (typeRep @Float) of
                    Just Refl -> promoteToFloatWith onResult col
                    Nothing ->
                        case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl -> promoteToIntWith onResult col
                            Nothing -> tryParseWith @a onResult col

promoteToDoubleWith ::
    forall b.
    (Columnable b) =>
    (Either String Double -> b) -> Column -> Either DataFrameException Column
promoteToDoubleWith onResult col@(Column lt pa)
    | isNumericLogical lt = Right $ fromVector @b (V.generate n elemAt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Double onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemAt i
        | validityIsValidAt vm i = onResult (Right (readNumericDoubleAt lt pa i))
        | otherwise = onResult (Left "null")

promoteToFloatWith ::
    forall b.
    (Columnable b) =>
    (Either String Float -> b) -> Column -> Either DataFrameException Column
promoteToFloatWith onResult col@(Column lt pa)
    | isNumericLogical lt = Right $ fromVector @b (V.generate n elemAt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Float onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemAt i
        | validityIsValidAt vm i =
            onResult (Right (realToFrac (readNumericDoubleAt lt pa i)))
        | otherwise = onResult (Left "null")

promoteToIntWith ::
    forall b.
    (Columnable b) =>
    (Either String Int -> b) -> Column -> Either DataFrameException Column
promoteToIntWith onResult col@(Column lt pa)
    | isFloatingLogical lt = Right $ fromVector @b (V.generate n elemFloat)
    | isIntegralLogical lt = Right $ fromVector @b (V.generate n elemInt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Int onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemFloat i
        | validityIsValidAt vm i =
            onResult (Right (round (readNumericDoubleAt lt pa i)))
        | otherwise = onResult (Left "null")
    elemInt i
        | validityIsValidAt vm i = onResult (Right (readNumericIntAt lt pa i))
        | otherwise = onResult (Left "null")

readNumericDoubleAt :: LogicalType a -> PhysicalArray -> Int -> Double
readNumericDoubleAt lt (PhysicalArray _ _ st) i = case st of
    PrimitiveStorage buf -> case buf of
        PrimI64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimF64 v -> VU.unsafeIndex v i
        PrimF32 v -> realToFrac (VU.unsafeIndex v i)
        PrimBit _ -> 0
    BroadcastStorage sub -> readNumericDoubleAt lt sub 0
    DictionaryStorage ixs _ vals -> readNumericDoubleAt lt vals (indexVecAt ixs i)
    BoxedStorage arr -> case lt of
        (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        LNullable (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        _ -> 0
    _ -> 0

readNumericIntAt :: LogicalType a -> PhysicalArray -> Int -> Int
readNumericIntAt lt (PhysicalArray _ _ st) i = case st of
    PrimitiveStorage buf -> case buf of
        PrimI64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimF64 v -> round (VU.unsafeIndex v i)
        PrimF32 v -> round (VU.unsafeIndex v i)
        PrimBit _ -> 0
    BroadcastStorage sub -> readNumericIntAt lt sub 0
    DictionaryStorage ixs _ vals -> readNumericIntAt lt vals (indexVecAt ixs i)
    BoxedStorage arr -> case lt of
        (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        LNullable (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        _ -> 0
    _ -> 0

-- | Single parse primitive: apply @onResult@ to the result of 'reads'.
parseWith :: (Read a) => (Either String a -> b) -> String -> b
parseWith f s = case reads s of
    [(x, "")] -> f (Right x)
    _ -> case reads (show s) of
        [(x, "")] -> f (Right x)
        _ -> f (Left s)

canParseAs :: forall a. (Read a) => Proxy a -> String -> Bool
canParseAs _ s = case (reads s :: [(a, String)]) of
    [(_, "")] -> True
    _ -> case (reads (show s) :: [(a, String)]) of
        [(_, "")] -> True
        _ -> False
  where
    _ = ()

data Proxy x = Proxy

promoteWithMode ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    Bool ->
    OpRef CastId ->
    (Either String a -> b) ->
    Column ->
    Either DataFrameException Column
promoteWithMode True tag onResult col
    | sameOp tag (Builtin CUnsafeCast) = do
        validateUnsafeCast @a @b col
        promoteColumnWith onResult col
promoteWithMode _ _ onResult col = promoteColumnWith onResult col

validateUnsafeCast ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    Column -> Either DataFrameException ()
validateUnsafeCast col
    | hasElemType @b col = Right ()
    | hasElemType @a col = Right ()
    | Just _ <- tryMaybeWrap @a @b (\_ -> error "unused") col = Right ()
    | hasMissing col = Left (InternalException "unsafeCast: null value in column")
    | needsTextParse @a col = validateColumnParse @a col
    | otherwise = Right ()
  where
    needsTextParse :: forall t. (Typeable t) => Column -> Bool
    needsTextParse (Column lt _)
        | isNumericLogical lt =
            isNothing (testEquality (typeRep @t) (typeRep @Double))
                && isNothing (testEquality (typeRep @t) (typeRep @Float))
                && isNothing (testEquality (typeRep @t) (typeRep @Int))
        | otherwise = True

validateColumnParse ::
    forall a. (Read a) => Column -> Either DataFrameException ()
validateColumnParse col@(Column (lt :: LogicalType c) _)
    | Just p <- asCleanPackedText col =
        let !n = packedTextViewLength p
            go !i
                | i >= n = Right ()
                | canParseAs (Proxy @a) (T.unpack (packedTextViewIndex p i)) = go (i + 1)
                | otherwise = Left (InternalException "unsafeCast: unparseable value")
         in go 0
    | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @String) =
        case toVector @String @V.Vector col of
            Right v ->
                if V.all (canParseAs (Proxy @a)) v
                    then Right ()
                    else Left (InternalException "unsafeCast: unparseable value")
            Left _ -> Right ()
    | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @T.Text) =
        case toVector @T.Text @V.Vector col of
            Right v ->
                if V.all (canParseAs (Proxy @a) . T.unpack) v
                    then Right ()
                    else Left (InternalException "unsafeCast: unparseable value")
            Left _ -> Right ()
    | LPrimitive _ <- lt =
        case toVector @c @V.Vector col of
            Right v ->
                if V.all (canParseAs (Proxy @a) . show) v
                    then Right ()
                    else Left (InternalException "unsafeCast: unparseable value")
            Left _ -> Right ()
    | otherwise = Right ()

tryParseWith ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    (Either String a -> b) -> Column -> Either DataFrameException Column
tryParseWith onResult col@(Column (lt :: LogicalType c) pa) =
    case testEquality (logicalTypeRep lt) (typeRep @String) of
        Just Refl -> case toVector @String @V.Vector col of
            Right v -> Right $ fromVector @b $ V.map (parseWith onResult) v
            Left _ -> castMismatch @c @b
        Nothing -> case testEquality (logicalTypeRep lt) (typeRep @(Maybe String)) of
            Just Refl -> case toVector @(Maybe String) @V.Vector col of
                Right v ->
                    Right $
                        fromVector @b $
                            V.map (maybe (onResult (Left "null")) (parseWith onResult)) v
                Left _ -> castMismatch @c @b
            Nothing -> case testEquality (logicalTypeRep lt) (typeRep @T.Text) of
                Just Refl -> case toVector @T.Text @V.Vector col of
                    Right v -> Right $ fromVector @b $ V.map (parseWith onResult . T.unpack) v
                    Left _ -> castMismatch @c @b
                Nothing -> case testEquality (logicalTypeRep lt) (typeRep @(Maybe T.Text)) of
                    Just Refl -> case toVector @(Maybe T.Text) @V.Vector col of
                        Right v ->
                            Right $
                                fromVector @b $
                                    V.map (maybe (onResult (Left "null")) (parseWith onResult . T.unpack)) v
                        Left _ -> castMismatch @c @b
                    Nothing -> case lt of
                        LPrimitive _ -> case toVector @c @V.Vector col of
                            Right v -> Right $ fromVector @b $ V.map (parseWith onResult . show) v
                            Left _ -> castMismatch @c @b
                        LNullable (LPrimitive _ :: LogicalType inner) -> case toVector @(Maybe inner) @V.Vector col of
                            Right v ->
                                Right $
                                    fromVector @b $
                                        V.map (maybe (onResult (Left "null")) (parseWith onResult . show)) v
                            Left _ -> castMismatch @c @b
                        _ -> let _ = pa in castMismatch @c @b

-- | Wrap each element in 'Just' when the output type is @Maybe c@.
tryMaybeWrap ::
    forall a b.
    (Columnable a, Columnable b) =>
    (Either String a -> b) -> Column -> Maybe (Either DataFrameException Column)
tryMaybeWrap _onResult col@(Column (lt :: LogicalType c) pa)
    | AllValid <- arrayValidity pa =
        case testEquality (typeRep @b) (typeRep @(Maybe c)) of
            Just Refl -> Just $ Right (ensureNullable col)
            Nothing ->
                case testEquality (typeRep @b) (typeRep @(Maybe (Maybe c))) of
                    Just _ -> Just $ Right (ensureNullable col)
                    Nothing -> Nothing
    | otherwise = Nothing

castMismatch ::
    forall src tgt.
    (Typeable src, Typeable tgt) =>
    Either DataFrameException Column
castMismatch =
    Left $
        TypeMismatchException
            MkTypeErrorContext
                { userType = Right (typeRep @tgt)
                , expectedType = Right (typeRep @src)
                , callingFunctionName = Just "cast"
                , errorColumnName = Nothing
                }

-- | Evaluate an expression in a given context, producing a 'Value'.
eval ::
    forall a.
    (Columnable a) =>
    Ctx -> Expr a -> Either DataFrameException (Value a)
eval = evalWith False

ctxActiveRows :: Ctx -> Int
ctxActiveRows (FlatCtx df) = fst (dataframeDimensions df)
ctxActiveRows (GroupCtx df _) = fst (dataframeDimensions df)

evalWith ::
    forall a.
    (Columnable a) =>
    Bool -> Ctx -> Expr a -> Either DataFrameException (Value a)
evalWith _ _ (Lit v) = Right (Scalar v)
evalWith _ (FlatCtx df) (Col name) =
    case getColumn name df of
        Nothing ->
            Left $ ColumnsNotFoundException [name] "" (M.keys $ columnIndices df)
        Just c
            | hasElemType @a c -> Right (Flat c)
            | otherwise ->
                Left $
                    TypeMismatchException
                        ( MkTypeErrorContext
                            { userType = Right (typeRep @a)
                            , expectedType = Left (columnTypeString c)
                            , errorColumnName = Just (T.unpack name)
                            , callingFunctionName = Just "col"
                            } ::
                            TypeErrorContext a ()
                        )
evalWith _ (GroupCtx df layout) (Col name) =
    case getColumn name df of
        Nothing ->
            Left $
                ColumnsNotFoundException
                    [name]
                    ""
                    (M.keys $ columnIndices df)
        Just c
            | hasElemType @a c ->
                Right (Group (sliceGroups c (glGroupOffsets layout) (glGroupedRows layout)))
            | otherwise ->
                Left $
                    TypeMismatchException
                        ( MkTypeErrorContext
                            { userType = Right (typeRep @a)
                            , expectedType = Left (columnTypeString c)
                            , errorColumnName = Just (T.unpack name)
                            , callingFunctionName = Just "col"
                            } ::
                            TypeErrorContext a ()
                        )
evalWith isSafe (FlatCtx df) (CastWith name tag onResult) =
    case getColumn name df of
        Nothing ->
            Left $
                ColumnsNotFoundException [name] "" (M.keys $ columnIndices df)
        Just c -> Flat <$> promoteWithMode isSafe tag onResult c
evalWith isSafe (GroupCtx df layout) (CastWith name tag onResult) =
    case getColumn name df of
        Nothing ->
            Left $
                ColumnsNotFoundException
                    [name]
                    ""
                    (M.keys $ columnIndices df)
        Just c -> do
            promoted <- promoteWithMode isSafe tag onResult c
            Right $
                Group (sliceGroups promoted (glGroupOffsets layout) (glGroupedRows layout))
evalWith isSafe ctx (CastExprWith tag onResult (inner :: Expr src)) = do
    v <- evalWith @src isSafe ctx inner
    case v of
        Scalar s
            | isSafe && ctxActiveRows ctx <= 0 ->
                Right (Flat (emptyColumnOf @a))
            | otherwise ->
                Flat <$> promoteWithMode isSafe tag onResult (fromList @src [s])
        Flat col ->
            Flat <$> promoteWithMode isSafe tag onResult col
        Group gs ->
            Group <$> V.mapM (promoteWithMode isSafe tag onResult) gs
evalWith isSafe (FlatCtx df) expr@(Unary{}) = evalFlat isSafe df expr
evalWith isSafe (FlatCtx df) expr@(Binary{}) = evalFlat isSafe df expr
evalWith isSafe (FlatCtx df) expr@(If{}) = evalFlat isSafe df expr
evalWith isSafe (FlatCtx df) expr@(App{}) = evalFlat isSafe df expr
evalWith isSafe ctx expr@(App{}) =
    addContext
        expr
        (evalAppliedWith isSafe (ctxActiveRows ctx) id (evalWith isSafe ctx) expr)
evalWith isSafe ctx expr@(Unary op (inner :: Expr b)) = addContext expr $ do
    v <- evalWith @b isSafe ctx inner
    applyUnaryWith isSafe (ctxActiveRows ctx) op v
evalWith isSafe ctx expr@(Binary op (left :: Expr c) (right :: Expr b)) =
    addContext expr $ do
        l <- evalWith @c isSafe ctx left
        r <- evalWith @b isSafe ctx right
        applyBinaryWith isSafe (ctxActiveRows ctx) op l r
evalWith isSafe ctx expr@(If cond l r) = addContext expr $ do
    c <- evalWith @Bool isSafe ctx cond
    lv <- evalWith @a isSafe ctx l
    rv <- evalWith @a isSafe ctx r
    branchValue c lv rv
evalWith _ (FlatCtx df) RowNumber =
    Right
        ( Flat
            (fromUnboxedVector (VU.enumFromN (0 :: Int) (fst (dataframeDimensions df))))
        )
evalWith _ (GroupCtx _ layout) RowNumber =
    let nGroups = glGroupCount layout
        offsets = glGroupOffsets layout
     in if nGroups == 0
            then Right (Flat (fromUnboxedVector (VU.empty :: VU.Vector Int)))
            else Right $
                Group $
                    V.generate nGroups $ \g ->
                        let len = offsets VU.! (g + 1) - offsets VU.! g
                         in fromUnboxedVector (VU.enumFromN (0 :: Int) len)
evalWith isSafe (FlatCtx df) expr@(Over keys inner) = addContext expr $ do
    let gdf = G.groupBy keys df
        layout = G.materializeGroupLayout gdf
    v <- evalWith isSafe (GroupCtx df layout) inner
    case v of
        Scalar s ->
            Right (Scalar s)
        Flat groupCol ->
            Right (Flat (atIndicesStable (glRowToGroup layout) groupCol))
        Group groupCols -> do
            sorted <- V.fold1M' mappendColumns groupCols
            let inv = invertPermutation (glGroupedRows layout)
            Right (Flat (atIndicesStable inv sorted))
evalWith _ (GroupCtx _ _) expr@(Over _ _) =
    addContext expr $
        Left
            ( InternalException
                "Over (window function) is not supported inside a grouped context"
            )
-- Fast path: seeded FoldAgg on a bare Col folds over permuted indices.

evalWith _ (GroupCtx df layout) expr@(Agg (FoldAgg _ (Just seed) (f :: a -> b -> a)) (Col name :: Expr b)) =
    addContext expr $
        case getColumn name df of
            Nothing ->
                Left $
                    ColumnsNotFoundException
                        [name]
                        ""
                        (M.keys $ columnIndices df)
            Just col ->
                Flat
                    <$> foldLinearGroups @b @a f seed col (glRowToGroup layout) (glGroupCount layout)
-- Fast path: FoldAgg (seedless) on a bare Col in GroupCtx.

evalWith _ (GroupCtx df layout) expr@(Agg (FoldAgg _ Nothing (f :: a -> b -> a)) (Col name :: Expr b)) =
    addContext expr $
        case testEquality (typeRep @a) (typeRep @b) of
            Nothing ->
                Left $
                    InternalException
                        "Type mismatch in seedless fold: \
                        \accumulator and element types must match"
            Just Refl ->
                case getColumn name df of
                    Nothing ->
                        Left $
                            ColumnsNotFoundException
                                [name]
                                ""
                                (M.keys $ columnIndices df)
                    Just col ->
                        Flat
                            <$> foldl1DirectGroups @b f col (glGroupedRows layout) (glGroupOffsets layout)
-- Fast path: countDistinct on a bare Col goes to the partitioned hash kernel.
evalWith _ ctx (Agg (MergeAgg (Builtin ACountDistinct) _ _ _ _) (Col name))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , Just col <- getColumn name (ctxFrame ctx)
    , Just v <- distinctValue col =
        Right v
  where
    ctxFrame (FlatCtx df) = df
    ctxFrame (GroupCtx df _) = df
    distinctValue col = case ctx of
        FlatCtx _ -> Scalar <$> countDistinctColumn col
        GroupCtx _ layout ->
            Flat . fromUnboxedVector
                <$> countDistinctGroups (glRowToGroup layout) (glGroupCount layout) col
-- Fast path: MergeAgg on a bare Col in GroupCtx.

evalWith
    _
    (GroupCtx df layout)
    expr@( Agg
                (MergeAgg _ seed (step :: acc -> b -> acc) _ (finalize :: acc -> a))
                (Col name :: Expr b)
            ) =
        addContext expr $
            case getColumn name df of
                Nothing ->
                    Left $
                        ColumnsNotFoundException
                            [name]
                            ""
                            (M.keys $ columnIndices df)
                Just col ->
                    Flat
                        <$> ( foldLinearGroups @b step seed col (glRowToGroup layout) (glGroupCount layout)
                                >>= mapColumn finalize
                            )
evalWith isSafe ctx expr@(Agg (CollectAgg _ (f :: v b -> a)) inner) =
    addContext expr $ do
        v <- evalWith @b isSafe ctx inner
        case v of
            Scalar _ ->
                Left $
                    InternalException
                        "Cannot apply a collection aggregation to a scalar"
            Flat col ->
                Scalar <$> applyCollect @v @b @a f col
            Group gs ->
                Flat . fromVector
                    <$> V.mapM (applyCollect @v @b @a f) gs
evalWith isSafe ctx expr@(Agg (FoldAgg _ (Just seed) (f :: a -> b -> a)) inner) =
    addContext expr $ do
        v <- evalWith @b isSafe ctx inner
        case v of
            Scalar x -> Right (broadcastFold ctx seed f x)
            Flat col ->
                Scalar <$> foldlColumn @b @a f seed col
            Group gs ->
                Flat . fromVector
                    <$> V.mapM (foldlColumn @b @a f seed) gs
evalWith _ (FlatCtx df) (Agg (MergeAgg (Builtin AMean) _ _ _ (_ :: acc -> a)) (Col name))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
    , Just v <- fusedMean df name =
        Right (Scalar v)
evalWith
    isSafe
    ctx
    expr@( Agg
                (MergeAgg _ seed (step :: acc -> b -> acc) _ (finalize :: acc -> a))
                (inner :: Expr b)
            ) =
        addContext expr $ do
            v <- evalWith @b isSafe ctx inner
            case v of
                Scalar x -> case broadcastFold ctx seed step x of
                    Scalar acc -> Right (Scalar (finalize acc))
                    Flat col -> Flat <$> mapColumn @acc @a finalize col
                    Group _ ->
                        Left
                            ( InternalException
                                "broadcastFold unexpectedly produced a Group value"
                            )
                Flat col ->
                    Scalar . finalize <$> foldlColumn @b step seed col
                Group gs ->
                    Flat . fromVector
                        <$> V.mapM (fmap finalize . foldlColumn @b step seed) gs
-- Fast path: whole-frame sum of a clean Int/Double column, one parallel loop.
evalWith _ (FlatCtx df) (Agg (FoldAgg (Builtin ASum) Nothing (_ :: a -> b -> a)) inner)
    | Just Refl <- testEquality (typeRep @a) (typeRep @b)
    , Just v <- fusedSum df inner =
        Right (Scalar v)
evalWith isSafe ctx expr@(Agg (FoldAgg _ Nothing (f :: a -> b -> a)) inner) =
    addContext expr $
        case testEquality (typeRep @a) (typeRep @b) of
            Nothing ->
                Left $
                    InternalException
                        "Type mismatch in seedless fold: \
                        \accumulator and element types must match"
            Just Refl -> do
                v <- evalWith @b isSafe ctx inner
                case v of
                    Scalar _ ->
                        Left $
                            InternalException
                                "fold1 requires at least one element"
                    Flat col ->
                        Scalar <$> foldl1Column @a f col
                    Group gs ->
                        Flat . fromVector
                            <$> V.mapM (foldl1Column @a f) gs
evalWith _ _ (Var k) =
    Left (InternalException ("unbound variable " <> T.pack (show k)))
evalWith _ _ expr@Lam{} = Left (notAColumn expr)
evalWith _ _ expr@Prim{} = Left (notAColumn expr)

-- | A function has no column form until it is applied.
notAColumn :: Expr a -> DataFrameException
notAColumn expr =
    InternalException
        ("a function is not a column: " <> T.pack (prettyPrint expr))

-- | An evaluated column leaf of any element type.
data SomeValue where
    SomeValue :: (Columnable x) => Value x -> SomeValue

-- | Evaluate an application: reduce it away, or run it row by row.
evalAppliedWith ::
    forall m a.
    (Monad m, Columnable a) =>
    Bool ->
    Int ->
    (forall r. Either DataFrameException r -> m r) ->
    (forall x. (Columnable x) => Expr x -> m (Value x)) ->
    Expr a ->
    m (Value a)
evalAppliedWith isSafe activeRows failWith evalLeaf expr = case typecheck [] expr of
    Left err -> failWith (Left (InternalException (T.pack err)))
    Right () -> case normalize expr of
        reduced@App{}
            | isSafe -> do
                CompiledSafe leaves runSafe <- failWith (compileClosureSafe reduced)
                values <- mapM (\(SomeExpr e) -> SomeValue <$> evalLeaf e) leaves
                failWith (runCompiledSafe activeRows values runSafe)
            | otherwise -> do
                Compiled leaves run <- failWith (compileClosure reduced)
                values <- mapM (\(SomeExpr e) -> SomeValue <$> evalLeaf e) leaves
                failWith (runCompiled values run)
        -- Beta reduction left a first-order term: the usual path takes it.
        reduced -> evalLeaf reduced

runCompiledSafe ::
    forall a.
    (Columnable a) =>
    Int ->
    [SomeValue] ->
    (Slots -> Int -> Maybe a) ->
    Either DataFrameException (Value a)
runCompiledSafe activeRows values runSafe
    | (_ : _) <- groupCounts
    , (_ : _) <- flatLengths =
        Left $ AggregatedAndNonAggregatedException "aggregated" "non-aggregated"
    | (groups : _) <- groupCounts = do
        if all (== groups) groupCounts
            then Right ()
            else Left (InternalException "Group count mismatch in an application")
        Group <$> V.generateM groups perGroup
    | (n : _) <- flatLengths = do
        slots <- mapM (slotOfSafe Nothing) values
        Flat <$> generateCleanSafe @a n (runSafe (V.fromList slots))
    | activeRows <= 0 = Right (Flat (emptyColumnOf @a))
    | otherwise = do
        slots <- mapM (slotOfSafe Nothing) values
        maybe (Left partialFailure) (Right . Scalar) (runSafe (V.fromList slots) 0)
  where
    flatLengths = [columnLength c | SomeValue (Flat c) <- values]
    groupCounts = [V.length gs | SomeValue (Group gs) <- values]
    perGroup :: Int -> Either DataFrameException Column
    perGroup g = do
        slots <- mapM (slotOfSafe (Just g)) values
        let sizes = [columnLength (gs V.! g) | SomeValue (Group gs) <- values]
        generateCleanSafe @a (minimum sizes) (runSafe (V.fromList slots))
    slotOfSafe :: Maybe Int -> SomeValue -> Either DataFrameException Dynamic
    slotOfSafe group (SomeValue (v :: Value x)) = case (v, group) of
        (Scalar s, _) -> Right (toDyn (const s :: Int -> x))
        (Flat c, _) -> rowReaderSafe @x c
        (Group gs, Just g) -> rowReaderSafe @x (gs V.! g)
        (Group _, Nothing) ->
            Left (InternalException "grouped leaf outside a grouped application")
    rowReaderSafe ::
        forall x. (Columnable x) => Column -> Either DataFrameException Dynamic
    rowReaderSafe col
        | Just v <- asCleanUnboxed @x col
        , LPrimitive p <- logicalType @x =
            withPrimUnbox p $ Right (toDyn (VU.unsafeIndex v :: Int -> x))
        | Just p <- asCleanPackedText col
        , Just Refl <- testEquality (typeRep @T.Text) (typeRep @x) =
            Right (toDyn (packedTextViewIndex p :: Int -> x))
        | otherwise =
            (\vec -> toDyn (V.unsafeIndex vec :: Int -> x)) <$> toVector @x @V.Vector col

-- | Run a row function over its leaves, in the shape the leaves have.
runCompiled ::
    forall a.
    (Columnable a) =>
    [SomeValue] -> (Slots -> Int -> a) -> Either DataFrameException (Value a)
runCompiled values run
    | (_ : _) <- groupCounts
    , (_ : _) <- flatLengths =
        Left $ AggregatedAndNonAggregatedException "aggregated" "non-aggregated"
    | (groups : _) <- groupCounts = do
        if all (== groups) groupCounts
            then Right ()
            else Left (InternalException "Group count mismatch in an application")
        Group <$> V.generateM groups perGroup
    | (n : _) <- flatLengths = do
        slots <- mapM (slotOf Nothing) values
        Right (Flat (rowsOf n (V.fromList slots)))
    | otherwise = do
        slots <- mapM (slotOf Nothing) values
        Right (Scalar (run (V.fromList slots) 0))
  where
    flatLengths = [columnLength c | SomeValue (Flat c) <- values]
    groupCounts = [V.length gs | SomeValue (Group gs) <- values]
    rowsOf :: Int -> Slots -> Column
    rowsOf n slots = case logicalType @a of
        LPrimitive p -> withPrimUnbox p $ fromUnboxedVector (VU.generate n (run slots))
        _ -> fromVector (V.generate n (run slots))
    perGroup :: Int -> Either DataFrameException Column
    perGroup g = do
        slots <- mapM (slotOf (Just g)) values
        let sizes = [columnLength (gs V.! g) | SomeValue (Group gs) <- values]
        Right (rowsOf (minimum sizes) (V.fromList slots))
    -- A row reader for one leaf; grouped leaves read from the given group.
    slotOf :: Maybe Int -> SomeValue -> Either DataFrameException Dynamic
    slotOf group (SomeValue (v :: Value x)) = case (v, group) of
        (Scalar s, _) -> Right (toDyn (const s :: Int -> x))
        (Flat c, _) -> rowReader @x c
        (Group gs, Just g) -> rowReader @x (gs V.! g)
        (Group _, Nothing) ->
            Left (InternalException "grouped leaf outside a grouped application")
    rowReader ::
        forall x. (Columnable x) => Column -> Either DataFrameException Dynamic
    rowReader col
        | Just v <- asCleanUnboxed @x col
        , LPrimitive p <- logicalType @x =
            withPrimUnbox p $ Right (toDyn (VU.unsafeIndex v :: Int -> x))
        | Just p <- asCleanPackedText col
        , Just Refl <- testEquality (typeRep @T.Text) (typeRep @x) =
            Right (toDyn (packedTextViewIndex p :: Int -> x))
        | otherwise =
            (\vec -> toDyn (V.unsafeIndex vec :: Int -> x)) <$> toVector @x @V.Vector col

-- | The op's element function, with a fast path for @toDouble@.
fastUnaryFn ::
    forall b a.
    (Columnable b, Columnable a) =>
    OpRef UnOpId -> (b -> a) -> (b -> a)
fastUnaryFn name f
    | Builtin UToDouble <- name
    , Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        integralToDouble @b f
    | otherwise = f

integralToDouble :: forall b. (Columnable b) => (b -> Double) -> b -> Double
integralToDouble f
    | Just Refl <- testEquality rb (typeRep @Int) = fromIntegral
    | Just Refl <- testEquality rb (typeRep @Int8) = fromIntegral
    | Just Refl <- testEquality rb (typeRep @Int16) = fromIntegral
    | Just Refl <- testEquality rb (typeRep @Int32) = fromIntegral
    | Just Refl <- testEquality rb (typeRep @Int64) = fromIntegral
    | Just Refl <- testEquality rb (typeRep @Word) = fromIntegral
    | otherwise = f
  where
    rb = typeRep @b

broadcastFold ::
    forall acc b.
    (Columnable acc) =>
    Ctx -> acc -> (acc -> b -> acc) -> b -> Value acc
broadcastFold (FlatCtx df) seed step x =
    let n = fst (dataframeDimensions df)
     in Scalar (iterateStep n step seed x)
broadcastFold (GroupCtx _ layout) seed step x =
    let ng = glGroupCount layout
        sizes = sizesFromOffsets ng (glGroupOffsets layout)
        results =
            V.generate ng $ \i ->
                let sz = VU.unsafeIndex sizes i
                 in iterateStep sz step seed x
     in Flat (fromVector results)

iterateStep :: Int -> (acc -> b -> acc) -> acc -> b -> acc
iterateStep n step = go n
  where
    go 0 !acc _ = acc
    go k !acc x = go (k - 1) (step acc x) x

-- | Apply a 'CollectAgg' function to a single column.
applyCollect ::
    forall v b a.
    (VG.Vector v b, Typeable v, Columnable b, Columnable a) =>
    (v b -> a) -> Column -> Either DataFrameException a
applyCollect f col = f <$> toVector @b @v col

-- | Result of interpreting an expression in a grouped context.
data AggregationResult a
    = UnAggregated Column
    | Aggregated (TypedColumn a)

-- | Interpret an expression against a flat 'DataFrame', producing a column.
interpret ::
    forall a.
    (Columnable a) =>
    DataFrame -> Expr a -> Either DataFrameException (TypedColumn a)
interpret df expr = do
    v <- evalWith False (FlatCtx df) expr
    pure $ TColumn $ materialize @a (fst (dataframeDimensions df)) v

-- | Total interpretation returning 'Left' instead of throwing on partial ops.
interpretSafe ::
    forall a.
    (Columnable a) =>
    DataFrame -> Expr a -> Either DataFrameException (TypedColumn a)
interpretSafe df expr = do
    v <- evalWith True (FlatCtx df) expr
    pure $ TColumn $ materialize @a (fst (dataframeDimensions df)) v

-- | Interpret an expression against a 'GroupedDataFrame'.
interpretAggregation ::
    forall a.
    (Columnable a) =>
    GroupedDataFrame ->
    Expr a ->
    Either DataFrameException (AggregationResult a)
interpretAggregation gdf =
    interpretAggregationLayout (groupedFrame gdf) (G.materializeGroupLayout gdf)

-- | Interpret an expression against a pre-materialized 'GroupLayout'.
interpretAggregationLayout ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    GroupLayout ->
    Expr a ->
    Either DataFrameException (AggregationResult a)
interpretAggregationLayout df layout expr = do
    v <- eval (GroupCtx df layout) expr
    case v of
        Scalar a ->
            Right $
                Aggregated $
                    TColumn $
                        broadcastScalar @a (numGroups layout) a
        Flat col ->
            Right $ Aggregated $ TColumn col
        Group _ ->
            Right $ UnAggregated $ fromVector @T.Text V.empty

-- | The mean of a clean Int or Double column. Empty gives NaN, like 'mean'.
fusedMean :: DataFrame -> T.Text -> Maybe Double
fusedMean df name = do
    col <- getColumn name df
    case viewIntColumn col of
        Just (AllValid, v) ->
            let total = K.parSumBy fromIntegral v
             in pure $! if VU.null v then 0 / 0 else total / fromIntegral (VU.length v)
        _ -> case viewDoubleColumn col of
            Just (AllValid, v) ->
                let total = K.parSumBy id v
                 in pure $! if VU.null v then 0 / 0 else total / fromIntegral (VU.length v)
            _ -> Nothing

-- | The sum of a column, or of an arithmetic combination with a literal.
fusedSum :: forall a. (Columnable a) => DataFrame -> Expr a -> Maybe a
fusedSum df expr = case expr of
    Col name -> withClean name Nothing
    Binary op (Col name :: Expr c) (Lit (k :: b))
        | Just Refl <- testEquality (typeRep @c) (typeRep @a)
        , Just Refl <- testEquality (typeRep @b) (typeRep @a) ->
            builtinOf (binaryId op) >>= \tag -> withClean name (Just (tag, k, False))
    Binary op (Lit (k :: c)) (Col name :: Expr b)
        | Just Refl <- testEquality (typeRep @c) (typeRep @a)
        , Just Refl <- testEquality (typeRep @b) (typeRep @a) ->
            builtinOf (binaryId op) >>= \tag -> withClean name (Just (tag, k, True))
    _ -> Nothing
  where
    -- The operator is picked by tag at a concrete element type.
    withClean :: T.Text -> Maybe (BinOpId, a, Bool) -> Maybe a
    withClean name combo = do
        col <- getColumn name df
        case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> case viewIntColumn col of
                Just (AllValid, v) -> sumInt combo v
                _ -> Nothing
            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                Just Refl -> case viewDoubleColumn col of
                    Just (AllValid, v) -> sumDouble combo v
                    _ -> Nothing
                Nothing -> Nothing

sumInt :: Maybe (BinOpId, Int, Bool) -> VU.Vector Int -> Maybe Int
sumInt combo v = case combo of
    Nothing -> Just (K.parSumBy id v)
    Just (BAdd, k, _) -> Just (K.parSumBy id v + VU.length v * k)
    Just (BMult, k, _) -> Just (K.parSumBy id v * k)
    Just (BSub, k, False) -> Just (K.parSumBy id v - VU.length v * k)
    Just (BSub, k, True) -> Just (VU.length v * k - K.parSumBy id v)
    _ -> Nothing

sumDouble :: Maybe (BinOpId, Double, Bool) -> VU.Vector Double -> Maybe Double
sumDouble combo v = case combo of
    Nothing -> Just (K.parSumBy id v)
    Just (BAdd, k, _) -> Just (K.parSumBy (+ k) v)
    Just (BMult, k, _) -> Just (K.parSumBy (* k) v)
    Just (BSub, k, False) -> Just (K.parSumBy (subtract k) v)
    Just (BSub, k, True) -> Just (K.parSumBy (k -) v)
    _ -> Nothing
