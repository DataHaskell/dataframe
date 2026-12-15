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
    AggregationResult (..),
) where

import Control.Monad.ST (runST)
import Data.Bifunctor (first)
import Data.Dynamic (Dynamic, toDyn)
import qualified Data.Map as M
import Data.Maybe (fromMaybe, isNothing)
import qualified Data.Set as S
import qualified Data.Text as T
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
import DataFrame.Internal.Data.PackedText (packedIndexText, packedLength)
import DataFrame.Internal.Data.PackedText.Regex (packedRegexReplace, regexValid)
import DataFrame.Internal.DataFrame
import DataFrame.Internal.Expression
import qualified DataFrame.Internal.Grouping as G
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
    | GroupCtx GroupedDataFrame

-- | Force a 'Value' into a flat 'Column' of the given length.
materialize :: forall a. (Columnable a) => Int -> Value a -> Column
materialize n (Scalar v) = broadcastScalar @a n v
materialize _ (Flat c) = c
materialize _ (Group _) =
    error "materialize: cannot flatten a grouped value to a single column"

-- | Replicate a scalar to a column of length @n@ in the cheapest form.
broadcastScalar :: forall a. (Columnable a) => Int -> a -> Column
broadcastScalar n v = case sUnbox @a of
    STrue -> fromUnboxedVector (VU.replicate n v)
    SFalse -> fromVector (V.replicate n v)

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
conditionVector (UnboxedColumn bm (v :: VU.Vector x))
    | Just Refl <- testEquality (typeRep @x) (typeRep @Bool)
    , maybe True (not . bitmapHasNulls (VU.length v)) bm =
        Right v
conditionVector c = toVector @Bool @VU.Vector c

-- | A value as a kernel operand: a literal or a null-free unboxed column.
operand :: forall a. (Columnable a) => Value a -> Maybe (K.Operand a)
operand (Scalar s) = Just (K.Literal s)
operand (Flat (UnboxedColumn Nothing (v :: VU.Vector x)))
    | Just Refl <- testEquality (typeRep @x) (typeRep @a) = Just (K.Column v)
operand _ = Nothing

fromOperand :: (Columnable a, VU.Unbox a) => K.Operand a -> Value a
fromOperand (K.Literal x) = Scalar x
fromOperand (K.Column v) = Flat (UnboxedColumn Nothing v)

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
        case sUnbox @c of
            STrue -> Just (\l r -> fromOperand <$> (run op <$> operand l <*> operand r))
            SFalse -> Nothing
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
packedContains (Flat (PackedText Nothing p)) (Scalar t)
    | not (T.any (== '\xFFFD') t) =
        Just (Flat (UnboxedColumn Nothing (K.packedContainsLit p t)))
packedContains _ _ = Nothing

-- | Not used when the literal contains U+FFFD (see 'K.packedEqLit').
packedEquals :: Bool -> Value T.Text -> Value T.Text -> Maybe (Value Bool)
packedEquals wantEq l r = do
    (p, t) <- case (l, r) of
        (Flat (PackedText Nothing p), Scalar t) -> Just (p, t)
        (Scalar t, Flat (PackedText Nothing p)) -> Just (p, t)
        _ -> Nothing
    if T.any (== '\xFFFD') t
        then Nothing
        else Just (Flat (UnboxedColumn Nothing (K.packedEqLit wantEq p t)))

-- | As 'builtinBinary', for unary operators.
builtinUnary ::
    forall b a.
    (Columnable b, Columnable a) => UnOpId -> Maybe (Value b -> Maybe (Value a))
builtinUnary UToDouble
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int)
    , Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just $ \v -> case operand v of
            Just (K.Column x) -> Just (Flat (UnboxedColumn Nothing (K.intToDouble x)))
            _ -> Nothing
builtinUnary UTextLength
    | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text)
    , Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        Just $ \case
            Flat (PackedText Nothing p) -> Just (Flat (UnboxedColumn Nothing (K.packedCharCount p)))
            _ -> Nothing
builtinUnary (URegexReplace pat repl)
    | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text)
    , Just Refl <- testEquality (typeRep @a) (typeRep @T.Text)
    , regexValid pat =
        Just $ \case
            Flat (PackedText Nothing p) ->
                Just (Flat (PackedText Nothing (packedRegexReplace pat repl p)))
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
emptyColumnOf = case sUnbox @a of
    STrue -> fromUnboxedVector (VU.empty :: VU.Vector a)
    SFalse -> fromVector (V.empty :: V.Vector a)

partialFailure :: DataFrameException
partialFailure = InternalException "partial operator failed"

generateCleanSafe ::
    forall a.
    (Columnable a) =>
    Int -> (Int -> Maybe a) -> Either DataFrameException Column
generateCleanSafe n g = case sUnbox @a of
    STrue -> runST $ do
        mv <- VUM.new n
        let go !i
                | i >= n = Right . UnboxedColumn Nothing <$> VU.unsafeFreeze mv
                | otherwise = case g i of
                    Nothing -> pure (Left partialFailure)
                    Just !y -> VUM.unsafeWrite mv i y >> go (i + 1)
        go 0
    SFalse ->
        maybe (Left partialFailure) (Right . fromVector @a) (V.generateM n g)

mapColumnSafe ::
    forall b a.
    (Columnable b, Columnable a) =>
    (b -> Maybe a) -> Column -> Either DataFrameException Column
mapColumnSafe sf col = case col of
    UnboxedColumn Nothing (v :: VU.Vector x)
        | Just Refl <- testEquality (typeRep @x) (typeRep @b) ->
            generateCleanSafe @a (VU.length v) (sf . VU.unsafeIndex v)
    _ -> case toVector @b @V.Vector col of
        Right vec -> generateCleanSafe @a (V.length vec) (sf . V.unsafeIndex vec)
        Left _ -> mapNullableSafe sf col

mapNullableSafe ::
    forall b a.
    (Columnable b, Columnable a) =>
    (b -> Maybe a) -> Column -> Either DataFrameException Column
mapNullableSafe sf (UnboxedColumn (Just bm) (v :: VU.Vector x))
    | Just Refl <- testEquality (typeRep @x) (typeRep @b) =
        let !n = VU.length v
            check !i
                | i >= n = True
                | bitmapTestBit bm i = case sf (VU.unsafeIndex v i) of
                    Nothing -> False
                    Just !_ -> check (i + 1)
                | otherwise = check (i + 1)
         in if check 0
                then
                    mapColumn
                        (fromMaybe (error "validated") . sf)
                        (UnboxedColumn (Just bm) v)
                else Left partialFailure
mapNullableSafe sf (BoxedColumn (Just bm) (v :: V.Vector x))
    | Just Refl <- testEquality (typeRep @x) (typeRep @b) =
        let !n = V.length v
            check !i
                | i >= n = True
                | bitmapTestBit bm i = case sf (V.unsafeIndex v i) of
                    Nothing -> False
                    Just !_ -> check (i + 1)
                | otherwise = check (i + 1)
         in if check 0
                then
                    mapColumn (fromMaybe (error "validated") . sf) (BoxedColumn (Just bm) v)
                else Left partialFailure
mapNullableSafe sf c@(PackedText _ _) = mapNullableSafe sf (materializePacked c)
mapNullableSafe sf c@(MergedColumn _ _) = mapNullableSafe sf (materializeMerged c)
mapNullableSafe _ c =
    mapColumn @b @a (\_ -> error "type mismatch") (sliceColumn 0 0 c)

zipWithColumnsSafe ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> Maybe a) -> Column -> Column -> Either DataFrameException Column
zipWithColumnsSafe sf left right = case (left, right) of
    ( UnboxedColumn Nothing (l :: VU.Vector x)
        , UnboxedColumn Nothing (r :: VU.Vector y)
        )
            | Just Refl <- testEquality (typeRep @x) (typeRep @c)
            , Just Refl <- testEquality (typeRep @y) (typeRep @b) ->
                let !n = min (VU.length l) (VU.length r)
                 in generateCleanSafe @a n (\i -> sf (VU.unsafeIndex l i) (VU.unsafeIndex r i))
    _ -> case (toVector @c @V.Vector left, toVector @b @V.Vector right) of
        (Right vl, Right vr) ->
            let !n = min (V.length vl) (V.length vr)
             in generateCleanSafe @a n (\i -> sf (V.unsafeIndex vl i) (V.unsafeIndex vr i))
        _ -> zipNullableSafe sf left right

zipNullableSafe ::
    forall c b a.
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> Maybe a) -> Column -> Column -> Either DataFrameException Column
zipNullableSafe sf l@(PackedText _ _) r = zipNullableSafe sf (materializePacked l) r
zipNullableSafe sf l r@(PackedText _ _) = zipNullableSafe sf l (materializePacked r)
zipNullableSafe sf l@(MergedColumn _ _) r = zipNullableSafe sf (materializeMerged l) r
zipNullableSafe sf l r@(MergedColumn _ _) = zipNullableSafe sf l (materializeMerged r)
zipNullableSafe sf left right =
    let !n = min (columnLength left) (columnLength right)
        validAt i = isValidAt left i && isValidAt right i
     in case (extractRaw @c left, extractRaw @b right) of
            (Just rdL, Just rdR) ->
                let check !i
                        | i >= n = True
                        | validAt i = case sf (rdL i) (rdR i) of
                            Nothing -> False
                            Just !_ -> check (i + 1)
                        | otherwise = check (i + 1)
                 in if check 0
                        then zipWithColumns (\u w -> fromMaybe (error "validated") (sf u w)) left right
                        else Left partialFailure
            _ ->
                zipWithColumns @c @b @a
                    (\_ _ -> error "type mismatch")
                    (sliceColumn 0 0 left)
                    (sliceColumn 0 0 right)
  where
    isValidAt :: Column -> Int -> Bool
    isValidAt (UnboxedColumn (Just bm) _) i = bitmapTestBit bm i
    isValidAt (BoxedColumn (Just bm) _) i = bitmapTestBit bm i
    isValidAt _ _ = True
    extractRaw :: forall t. (Columnable t) => Column -> Maybe (Int -> t)
    extractRaw (UnboxedColumn _ (v :: VU.Vector x))
        | Just Refl <- testEquality (typeRep @x) (typeRep @t) = Just (VU.unsafeIndex v)
    extractRaw (BoxedColumn _ (v :: V.Vector x))
        | Just Refl <- testEquality (typeRep @x) (typeRep @t) = Just (V.unsafeIndex v)
    extractRaw _ = Nothing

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
columnBytes (UnboxedColumn _ (v :: VU.Vector x))
    | Just Refl <- testEquality (typeRep @x) (typeRep @Bool) = VU.length v
    | otherwise = 8 * VU.length v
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
mergeArms cs yes no l r = case (K.mergeBranches @a, branch l, branch r, sUnbox @a) of
    (Just run, Just lb, Just rb, STrue) -> Right (Flat (UnboxedColumn Nothing (run cs lb rb)))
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
sliceGroups col os indices = case col of
    PackedText _ _ -> sliceGroups (materializePacked col) os indices
    MergedColumn _ _ -> sliceGroups (materializeMerged col) os indices
    BoxedColumn bm vec ->
        let !sorted =
                V.generate
                    (VU.length indices)
                    ((vec `V.unsafeIndex`) . (indices `VU.unsafeIndex`))
            !sortedBm = permuteBitmap bm
         in V.generate nGroups $ \i ->
                BoxedColumn
                    (fmap (bitmapSlice (start i) (len i)) sortedBm)
                    (V.unsafeSlice (start i) (len i) sorted)
    UnboxedColumn bm vec ->
        let !sorted = VU.unsafeBackpermute vec indices
            !sortedBm = permuteBitmap bm
         in V.generate nGroups $ \i ->
                UnboxedColumn
                    (fmap (bitmapSlice (start i) (len i)) sortedBm)
                    (VU.unsafeSlice (start i) (len i) sorted)
  where
    !nGroups = VU.length os - 1
    start i = os `VU.unsafeIndex` i
    len i = os `VU.unsafeIndex` (i + 1) - start i
    permuteBitmap = fmap $ \bm ->
        buildBitmapFromValid $
            VU.map
                (\r -> if bitmapTestBit bm r then 1 else 0)
                indices
{-# INLINE sliceGroups #-}

numGroups :: GroupedDataFrame -> Int
numGroups gdf = VU.length (offsets gdf) - 1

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
promoteToDoubleWith onResult col = case col of
    UnboxedColumn Nothing (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        (V.map (onResult . Right . (realToFrac :: c -> Double)) (VG.convert v))
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            (V.map (onResult . Right . (fromIntegral :: c -> Double)) (VG.convert v))
                SFalse -> castMismatch @c @b
    UnboxedColumn (Just bm) (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        ( V.generate (VU.length v) $ \i ->
                            if bitmapTestBit bm i
                                then onResult (Right (realToFrac (VU.unsafeIndex v i) :: Double))
                                else onResult (Left "null")
                        )
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            ( V.generate (VU.length v) $ \i ->
                                if bitmapTestBit bm i
                                    then onResult (Right (fromIntegral (VU.unsafeIndex v i) :: Double))
                                    else onResult (Left "null")
                            )
                SFalse -> castMismatch @c @b
    BoxedColumn _ _ -> tryParseWith @Double onResult col
    PackedText _ _ -> promoteToDoubleWith onResult (materializePacked col)
    MergedColumn _ _ -> promoteToDoubleWith onResult (materializeMerged col)

promoteToFloatWith ::
    forall b.
    (Columnable b) =>
    (Either String Float -> b) -> Column -> Either DataFrameException Column
promoteToFloatWith onResult col = case col of
    UnboxedColumn Nothing (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        (V.map (onResult . Right . (realToFrac :: c -> Float)) (VG.convert v))
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            (V.map (onResult . Right . (fromIntegral :: c -> Float)) (VG.convert v))
                SFalse -> castMismatch @c @b
    UnboxedColumn (Just bm) (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        ( V.generate (VU.length v) $ \i ->
                            if bitmapTestBit bm i
                                then onResult (Right (realToFrac (VU.unsafeIndex v i) :: Float))
                                else onResult (Left "null")
                        )
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            ( V.generate (VU.length v) $ \i ->
                                if bitmapTestBit bm i
                                    then onResult (Right (fromIntegral (VU.unsafeIndex v i) :: Float))
                                    else onResult (Left "null")
                            )
                SFalse -> castMismatch @c @b
    BoxedColumn _ _ -> tryParseWith @Float onResult col
    PackedText _ _ -> promoteToFloatWith onResult (materializePacked col)
    MergedColumn _ _ -> promoteToFloatWith onResult (materializeMerged col)

promoteToIntWith ::
    forall b.
    (Columnable b) =>
    (Either String Int -> b) -> Column -> Either DataFrameException Column
promoteToIntWith onResult col = case col of
    UnboxedColumn Nothing (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        (V.map (onResult . Right . (round . (realToFrac :: c -> Double))) (VG.convert v))
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            (V.map (onResult . Right . (fromIntegral :: c -> Int)) (VG.convert v))
                SFalse -> castMismatch @c @b
    UnboxedColumn (Just bm) (v :: VU.Vector c) ->
        case sFloating @c of
            STrue ->
                Right $
                    fromVector @b
                        ( V.generate (VU.length v) $ \i ->
                            if bitmapTestBit bm i
                                then onResult (Right (round (realToFrac (VU.unsafeIndex v i) :: Double)))
                                else onResult (Left "null")
                        )
            SFalse -> case sIntegral @c of
                STrue ->
                    Right $
                        fromVector @b
                            ( V.generate (VU.length v) $ \i ->
                                if bitmapTestBit bm i
                                    then onResult (Right (fromIntegral (VU.unsafeIndex v i) :: Int))
                                    else onResult (Left "null")
                            )
                SFalse -> castMismatch @c @b
    BoxedColumn _ _ -> tryParseWith @Int onResult col
    PackedText _ _ -> promoteToIntWith onResult (materializePacked col)
    MergedColumn _ _ -> promoteToIntWith onResult (materializeMerged col)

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
    needsTextParse c = case c of
        PackedText _ _ -> True
        MergedColumn _ _ -> True
        BoxedColumn _ _ -> True
        UnboxedColumn _ _ ->
            isNothing (testEquality (typeRep @t) (typeRep @Double))
                && isNothing (testEquality (typeRep @t) (typeRep @Float))
                && isNothing (testEquality (typeRep @t) (typeRep @Int))

validateColumnParse ::
    forall a. (Read a) => Column -> Either DataFrameException ()
validateColumnParse (PackedText _ p) =
    let !n = packedLength p
        go !i
            | i >= n = Right ()
            | canParseAs (Proxy @a) (T.unpack (packedIndexText p i)) = go (i + 1)
            | otherwise = Left (InternalException "unsafeCast: unparseable value")
     in go 0
validateColumnParse c@(MergedColumn _ _) = validateColumnParse @a (materializeMerged c)
validateColumnParse (BoxedColumn _ (v :: V.Vector c))
    | Just Refl <- testEquality (typeRep @c) (typeRep @String) =
        if V.all (canParseAs (Proxy @a)) v
            then Right ()
            else Left (InternalException "unsafeCast: unparseable value")
    | Just Refl <- testEquality (typeRep @c) (typeRep @T.Text) =
        if V.all (canParseAs (Proxy @a) . T.unpack) v
            then Right ()
            else Left (InternalException "unsafeCast: unparseable value")
    | otherwise = Right ()
validateColumnParse (UnboxedColumn _ v) =
    if V.all (canParseAs (Proxy @a) . show) (V.convert v)
        then Right ()
        else Left (InternalException "unsafeCast: unparseable value")

tryParseWith ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    (Either String a -> b) -> Column -> Either DataFrameException Column
tryParseWith onResult col = case col of
    PackedText _ _ -> tryParseWith onResult (materializePacked col)
    MergedColumn _ _ -> tryParseWith onResult (materializeMerged col)
    BoxedColumn bm (v :: V.Vector c) ->
        case testEquality (typeRep @c) (typeRep @String) of
            Just Refl -> case bm of
                Nothing -> Right $ fromVector @b $ V.map (parseWith onResult) v
                Just bitmap ->
                    Right $
                        fromVector @b $
                            V.imap
                                ( \i x ->
                                    if bitmapTestBit bitmap i then parseWith onResult x else onResult (Left "null")
                                )
                                v
            Nothing ->
                case testEquality (typeRep @c) (typeRep @T.Text) of
                    Just Refl -> case bm of
                        Nothing -> Right $ fromVector @b $ V.map (parseWith onResult . T.unpack) v
                        Just bitmap ->
                            Right $
                                fromVector @b $
                                    V.imap
                                        ( \i x ->
                                            if bitmapTestBit bitmap i
                                                then parseWith onResult (T.unpack x)
                                                else onResult (Left "null")
                                        )
                                        v
                    Nothing -> castMismatch @c @b
    UnboxedColumn bm (v :: VU.Vector c) -> case bm of
        Nothing -> Right $ fromVector @b $ V.map (parseWith onResult . show) (V.convert v)
        Just bitmap ->
            Right $
                fromVector @b $
                    V.imap
                        ( \i x ->
                            if bitmapTestBit bitmap i
                                then parseWith onResult (show x)
                                else onResult (Left "null")
                        )
                        (V.convert v)

-- | Wrap each element in 'Just' when the output type is @Maybe c@.
tryMaybeWrap ::
    forall a b.
    (Columnable a, Columnable b) =>
    (Either String a -> b) -> Column -> Maybe (Either DataFrameException Column)
tryMaybeWrap _onResult col = case col of
    UnboxedColumn Nothing (v :: VU.Vector c) ->
        let wrapped = V.map Just (VG.convert v) :: V.Vector (Maybe c)
         in case testEquality (typeRep @b) (typeRep @(Maybe c)) of
                Just Refl -> Just $ Right $ fromVector @b wrapped
                Nothing ->
                    case testEquality (typeRep @b) (typeRep @(Maybe (Maybe c))) of
                        Just _ -> Just $ Right $ fromVector @(Maybe c) wrapped
                        Nothing -> Nothing
    BoxedColumn Nothing (v :: V.Vector c) ->
        let wrapped = V.map Just v :: V.Vector (Maybe c)
         in case testEquality (typeRep @b) (typeRep @(Maybe c)) of
                Just Refl -> Just $ Right $ fromVector @b wrapped
                Nothing ->
                    case testEquality (typeRep @b) (typeRep @(Maybe (Maybe c))) of
                        Just _ -> Just $ Right $ fromVector @(Maybe c) wrapped
                        Nothing -> Nothing
    _ -> Nothing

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
ctxActiveRows (GroupCtx gdf) = VU.length (valueIndices gdf)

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
evalWith _ (GroupCtx gdf) (Col name) =
    case getColumn name (fullDataframe gdf) of
        Nothing ->
            Left $
                ColumnsNotFoundException
                    [name]
                    ""
                    (M.keys $ columnIndices $ fullDataframe gdf)
        Just c
            | hasElemType @a c ->
                Right (Group (sliceGroups c (offsets gdf) (valueIndices gdf)))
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
evalWith isSafe (GroupCtx gdf) (CastWith name tag onResult) =
    case getColumn name (fullDataframe gdf) of
        Nothing ->
            Left $
                ColumnsNotFoundException
                    [name]
                    ""
                    (M.keys $ columnIndices $ fullDataframe gdf)
        Just c -> do
            promoted <- promoteWithMode isSafe tag onResult c
            Right $ Group (sliceGroups promoted (offsets gdf) (valueIndices gdf))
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
evalWith isSafe (FlatCtx df) expr@(Over keys inner) = addContext expr $ do
    let gdf = G.groupBy keys df
    v <- evalWith isSafe (GroupCtx gdf) inner
    case v of
        Scalar s ->
            Right (Scalar s)
        Flat groupCol ->
            Right (Flat (atIndicesStable (rowToGroup gdf) groupCol))
        Group groupCols -> do
            sorted <- V.fold1M' mappendColumns groupCols
            let inv = invertPermutation (valueIndices gdf)
            Right (Flat (atIndicesStable inv sorted))
evalWith _ (GroupCtx _) expr@(Over _ _) =
    addContext expr $
        Left
            ( InternalException
                "Over (window function) is not supported inside a grouped context"
            )
-- Fast path: seeded FoldAgg on a bare Col folds over permuted indices.

evalWith _ (GroupCtx gdf) expr@(Agg (FoldAgg _ (Just seed) (f :: a -> b -> a)) (Col name :: Expr b)) =
    addContext expr $
        case getColumn name (fullDataframe gdf) of
            Nothing ->
                Left $
                    ColumnsNotFoundException
                        [name]
                        ""
                        (M.keys $ columnIndices $ fullDataframe gdf)
            Just col ->
                Flat <$> foldLinearGroups @b @a f seed col (rowToGroup gdf) (numGroups gdf)
-- Fast path: FoldAgg (seedless) on a bare Col in GroupCtx.

evalWith _ (GroupCtx gdf) expr@(Agg (FoldAgg _ Nothing (f :: a -> b -> a)) (Col name :: Expr b)) =
    addContext expr $
        case testEquality (typeRep @a) (typeRep @b) of
            Nothing ->
                Left $
                    InternalException
                        "Type mismatch in seedless fold: \
                        \accumulator and element types must match"
            Just Refl ->
                case getColumn name (fullDataframe gdf) of
                    Nothing ->
                        Left $
                            ColumnsNotFoundException
                                [name]
                                ""
                                (M.keys $ columnIndices $ fullDataframe gdf)
                    Just col ->
                        Flat <$> foldl1DirectGroups @b f col (valueIndices gdf) (offsets gdf)
-- Fast path: countDistinct on a bare Col goes to the partitioned hash kernel.
evalWith _ ctx (Agg (MergeAgg (Builtin ACountDistinct) _ _ _ _) (Col name))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , Just col <- getColumn name (ctxFrame ctx)
    , Just v <- distinctValue col =
        Right v
  where
    ctxFrame (FlatCtx df) = df
    ctxFrame (GroupCtx gdf) = fullDataframe gdf
    distinctValue col = case ctx of
        FlatCtx _ -> Scalar <$> countDistinctColumn col
        GroupCtx gdf ->
            Flat . fromUnboxedVector
                <$> countDistinctGroups (rowToGroup gdf) (numGroups gdf) col
-- Fast path: MergeAgg on a bare Col in GroupCtx.

evalWith
    _
    (GroupCtx gdf)
    expr@( Agg
                (MergeAgg _ seed (step :: acc -> b -> acc) _ (finalize :: acc -> a))
                (Col name :: Expr b)
            ) =
        addContext expr $
            case getColumn name (fullDataframe gdf) of
                Nothing ->
                    Left $
                        ColumnsNotFoundException
                            [name]
                            ""
                            (M.keys $ columnIndices $ fullDataframe gdf)
                Just col ->
                    Flat
                        <$> ( foldLinearGroups @b step seed col (rowToGroup gdf) (numGroups gdf)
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
    rowReaderSafe (UnboxedColumn Nothing (v :: VU.Vector y))
        | Just Refl <- testEquality (typeRep @y) (typeRep @x) =
            Right (toDyn (VU.unsafeIndex v :: Int -> x))
    rowReaderSafe (PackedText Nothing p)
        | Just Refl <- testEquality (typeRep @T.Text) (typeRep @x) =
            Right (toDyn (packedIndexText p :: Int -> x))
    rowReaderSafe c =
        (\vec -> toDyn (V.unsafeIndex vec :: Int -> x)) <$> toVector @x @V.Vector c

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
    rowsOf n slots = case sUnbox @a of
        STrue -> fromUnboxedVector (VU.generate n (run slots))
        SFalse -> fromVector (V.generate n (run slots))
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
    rowReader (UnboxedColumn Nothing (v :: VU.Vector y))
        | Just Refl <- testEquality (typeRep @y) (typeRep @x) =
            Right (toDyn (VU.unsafeIndex v :: Int -> x))
    rowReader (PackedText Nothing p)
        | Just Refl <- testEquality (typeRep @T.Text) (typeRep @x) =
            Right (toDyn (packedIndexText p :: Int -> x))
    rowReader c =
        (\vec -> toDyn (V.unsafeIndex vec :: Int -> x)) <$> toVector @x @V.Vector c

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
broadcastFold (GroupCtx gdf) seed step x =
    let offs = offsets gdf
        ng = VU.length offs - 1
        results =
            V.generate ng $ \i ->
                let sz = offs VU.! (i + 1) - offs VU.! i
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
interpretAggregation gdf expr = do
    v <- eval (GroupCtx gdf) expr
    case v of
        Scalar a ->
            Right $
                Aggregated $
                    TColumn $
                        broadcastScalar @a (numGroups gdf) a
        Flat col ->
            Right $ Aggregated $ TColumn col
        Group _ ->
            Right $ UnAggregated $ BoxedColumn @T.Text Nothing V.empty

-- | The mean of a clean Int or Double column. Empty gives NaN, like 'mean'.
fusedMean :: DataFrame -> T.Text -> Maybe Double
fusedMean df name = do
    UnboxedColumn Nothing (v :: VU.Vector t) <- getColumn name df
    total <- case testEquality (typeRep @t) (typeRep @Int) of
        Just Refl -> Just (K.parSumBy fromIntegral v)
        Nothing -> case testEquality (typeRep @t) (typeRep @Double) of
            Just Refl -> Just (K.parSumBy id v)
            Nothing -> Nothing
    pure $! if VU.null v then 0 / 0 else total / fromIntegral (VU.length v)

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
        UnboxedColumn Nothing (v :: VU.Vector t) <- getColumn name df
        Refl <- testEquality (typeRep @t) (typeRep @a)
        case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> sumInt combo v
            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                Just Refl -> sumDouble combo v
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
