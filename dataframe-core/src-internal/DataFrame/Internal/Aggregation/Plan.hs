{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | General AST aggregate decomposition and atomic 'AggSpec' planner. Walks
module DataFrame.Internal.Aggregation.Plan (
    NumericSource (..),
    AggSpec (..),
    AggAtom (..),
    perWorkerByteBudget,
    streamTopKMax,
    decomposeAggExprs,
    planAggSpec,
    aggStateBytes,
    isTier2Spec,
    isSingletonIdentitySpec,
    evalNumSourceAt,
    evalNumSourceMorsel,
    cleanDoubleVector,
) where

import Control.Monad.ST (ST)
import qualified Data.Map.Strict as MS
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Type.Reflection (SomeTypeRep (..), Typeable, typeRep)

import DataFrame.Internal.Aggregation.Kernel.Distinct (distinctSupported)
import DataFrame.Internal.Column.Base (
    Column (..),
    columnLength,
    columnValidity,
    viewDoubleColumn,
    viewIntColumn,
 )
import DataFrame.Internal.Column.Bits (
    BitSlice,
    ValidityMask (..),
    allZerosBitSlice,
 )
import DataFrame.Internal.Column.Conversion (toDoubleVector)
import DataFrame.Internal.Column.Logical (
    Columnable,
    LogicalType (..),
    PrimitiveTag (..),
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    materializeWrappers,
    primI64ToIntVec,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    getColumn,
 )
import DataFrame.Internal.Expression (
    AggId (..),
    AggStrategy (..),
    BinOpId (..),
    BinaryOp (binaryId),
    Expr (..),
    NamedExpr,
    OpRef (..),
    SomeExpr (..),
    UnOpId (..),
    UnaryOp (unaryId),
 )

-- | Per-worker accumulator byte budget for dense direct aggregation (4 MiB
perWorkerByteBudget :: Int
perWorkerByteBudget = 4 * 1024 * 1024

-- | Maximum @k@ for fixed-state streaming @topK@ / @bottomK@.
streamTopKMax :: Int
streamTopKMax = 8

-- | First-order row-level numeric expression evaluated vectorized per L1 morsel
data NumericSource
    = SrcInt !(VU.Vector Int)
    | SrcDouble !(VU.Vector Double)
    | SrcPrimCast !PrimitiveBuffer
    | SrcMulDouble !NumericSource !NumericSource

-- | Evaluate a 'NumericSource' at a single row index (used by fallback slice
evalNumSourceAt :: NumericSource -> Int -> Double
evalNumSourceAt (SrcInt v) !i = fromIntegral (VU.unsafeIndex v i)
evalNumSourceAt (SrcDouble v) !i = VU.unsafeIndex v i
evalNumSourceAt (SrcPrimCast pb) !i = primToDoubleAt pb i
evalNumSourceAt (SrcMulDouble a b) !i = evalNumSourceAt a i * evalNumSourceAt b i
{-# INLINE evalNumSourceAt #-}

primToDoubleAt :: PrimitiveBuffer -> Int -> Double
primToDoubleAt pb !i = case pb of
    PrimI64 v -> fromIntegral (VU.unsafeIndex v i)
    PrimI32 v -> fromIntegral (VU.unsafeIndex v i)
    PrimI16 v -> fromIntegral (VU.unsafeIndex v i)
    PrimI8 v -> fromIntegral (VU.unsafeIndex v i)
    PrimU64 v -> fromIntegral (VU.unsafeIndex v i)
    PrimU32 v -> fromIntegral (VU.unsafeIndex v i)
    PrimU16 v -> fromIntegral (VU.unsafeIndex v i)
    PrimU8 v -> fromIntegral (VU.unsafeIndex v i)
    PrimF32 v -> realToFrac (VU.unsafeIndex v i)
    PrimF64 v -> VU.unsafeIndex v i
    PrimBit _ -> 0.0
{-# INLINE primToDoubleAt #-}

-- | Vectorized L1 morsel evaluation of a 'NumericSource' into @dst[0..hi-lo)@.
evalNumSourceMorsel ::
    forall s. NumericSource -> VUM.MVector s Double -> Int -> Int -> ST s ()
evalNumSourceMorsel src dst !lo !hi = case src of
    SrcDouble v ->
        VU.unsafeCopy (VUM.unsafeSlice 0 len dst) (VU.unsafeSlice lo len v)
    SrcInt v -> go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite dst j (fromIntegral (VU.unsafeIndex v (lo + j)))
                go (j + 1)
    SrcPrimCast pb -> case pb of
        PrimI64 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimI32 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimI16 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimI8 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimU64 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimU32 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimU16 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimU8 v -> mapLoop (fromIntegral . VU.unsafeIndex v)
        PrimF32 v -> mapLoop (realToFrac . VU.unsafeIndex v)
        PrimF64 v -> VU.unsafeCopy (VUM.unsafeSlice 0 len dst) (VU.unsafeSlice lo len v)
        PrimBit _ -> VUM.set (VUM.unsafeSlice 0 len dst) 0.0
    SrcMulDouble (SrcInt va) (SrcInt vb) -> go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                    !x = fromIntegral (VU.unsafeIndex va i) * fromIntegral (VU.unsafeIndex vb i)
                VUM.unsafeWrite dst j x
                go (j + 1)
    SrcMulDouble (SrcDouble va) (SrcDouble vb) -> go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                VUM.unsafeWrite dst j (VU.unsafeIndex va i * VU.unsafeIndex vb i)
                go (j + 1)
    SrcMulDouble a b -> do
        evalNumSourceMorsel a dst lo hi
        tmp <- VUM.unsafeNew len
        evalNumSourceMorsel b tmp lo hi
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    x <- VUM.unsafeRead dst j
                    y <- VUM.unsafeRead tmp j
                    VUM.unsafeWrite dst j (x * y)
                    go (j + 1)
        go 0
  where
    !len = hi - lo
    mapLoop :: (Int -> Double) -> ST s ()
    mapLoop f = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite dst j (f (lo + j))
                go (j + 1)
    {-# INLINE mapLoop #-}
{-# INLINE evalNumSourceMorsel #-}

-- | Pure atomic aggregation specs (no composite benchmark-overfit specs).
data AggSpec
    = -- Algebraic (streamable / in-place hash-aggregatable)
      SpecCountAll
    | SpecCountValid !BitSlice
    | SpecSumInt !(VU.Vector Int)
    | SpecSumDouble !NumericSource
    | SpecMeanDouble !NumericSource
    | SpecMinInt !(VU.Vector Int)
    | SpecMaxInt !(VU.Vector Int)
    | SpecMinDouble !NumericSource
    | SpecMaxDouble !NumericSource
    | SpecVarDouble !Bool !NumericSource -- True = stddev, False = variance
    | SpecTopKDouble !Bool !Int !(VU.Vector Double) -- True = largest, k <= 8
    | SpecTopKInt !Bool !Int !(VU.Vector Int)
    | -- Holistic (require per-group payload runs or distinct hash sets)
      SpecMedian !Column
    | SpecTopKSliceDouble !Bool !Int !(VU.Vector Double) -- k > 8
    | SpecTopKSliceInt !Bool !Int !(VU.Vector Int)
    | SpecTextExtrema !Bool !PhysicalArray -- True = max, False = min
    | SpecCountDistinct !Column

-- | One hoisted, deduplicated atomic aggregation extracted from a user
data AggAtom = AggAtom
    { atomName :: !T.Text
    , atomExpr :: !SomeExpr
    , atomSpec :: !(Maybe AggSpec)
    }

-- | Walk all 'NamedExpr' ASTs, hoist & deduplicate atomic 'Agg' nodes into
decomposeAggExprs ::
    DataFrame ->
    [NamedExpr] ->
    ([AggAtom], [(T.Text, Either T.Text SomeExpr)])
decomposeAggExprs df namedExprs =
    let (residuals, (_, atomsRev, _)) = goList namedExprs (0 :: Int, [], MS.empty)
     in (reverse atomsRev, residuals)
  where
    goList [] st = ([], st)
    goList ((outName, SomeExpr (expr :: Expr a)) : rest) st =
        let (res, st') = case expr of
                -- Bare atomic Agg: reuse outName directly (zero
                Agg{} ->
                    let (aname, st1) = internAtom (Just outName) (SomeExpr expr) st
                     in (Left aname, st1)
                -- Bare Col or Lit: no atoms needed, leave as residual
                Col{} -> (Right (SomeExpr expr), st)
                Lit{} -> (Right (SomeExpr expr), st)
                -- General composite expression: hoist all nested Agg nodes
                _ ->
                    let (expr', st1) = hoistExpr expr st
                     in (Right (SomeExpr expr'), st1)
            (restRes, stFinal) = goList rest st'
         in ((outName, res) : restRes, stFinal)

    hoistExpr ::
        forall a.
        Expr a ->
        (Int, [AggAtom], MS.Map (String, SomeTypeRep) T.Text) ->
        (Expr a, (Int, [AggAtom], MS.Map (String, SomeTypeRep) T.Text))
    hoistExpr e st = case e of
        Agg{} ->
            let (aname, st') = internAtom Nothing (SomeExpr e) st
             in (Col @a aname, st')
        Unary op inner ->
            let (inner', st') = hoistExpr inner st
             in (Unary op inner', st')
        Binary op l r ->
            let (l', st1) = hoistExpr l st
                (r', st2) = hoistExpr r st1
             in (Binary op l' r', st2)
        If c t f ->
            let (c', st1) = hoistExpr c st
                (t', st2) = hoistExpr t st1
                (f', st3) = hoistExpr f st2
             in (If c' t' f', st3)
        CastExprWith tag onRes inner ->
            let (inner', st') = hoistExpr inner st
             in (CastExprWith tag onRes inner', st')
        App fn arg ->
            let (fn', st1) = hoistExpr fn st
                (arg', st2) = hoistExpr arg st1
             in (App fn' arg', st2)
        _ -> (e, st)

    internAtom ::
        Maybe T.Text ->
        SomeExpr ->
        (Int, [AggAtom], MS.Map (String, SomeTypeRep) T.Text) ->
        (T.Text, (Int, [AggAtom], MS.Map (String, SomeTypeRep) T.Text))
    internAtom mPreferred se@(SomeExpr (_ :: Expr a)) (nextId, atoms, seen) =
        let !key = (show se, SomeTypeRep (typeRep @a))
         in case MS.lookup key seen of
                Just existing -> (existing, (nextId, atoms, seen))
                Nothing ->
                    let !nm = case mPreferred of
                            Just pref -> pref
                            Nothing -> "__agg_atom_" <> T.pack (show nextId)
                        !atom = AggAtom nm se (planAggSpec df se)
                     in (nm, (nextId + 1, atom : atoms, MS.insert key nm seen))

-- | Per-group accumulator byte footprint for dense streaming.
aggStateBytes :: AggSpec -> Int
aggStateBytes = \case
    SpecCountAll -> 8
    SpecCountValid _ -> 8
    SpecSumInt _ -> 8
    SpecSumDouble _ -> 8
    SpecMeanDouble _ -> 16
    SpecMinInt _ -> 8
    SpecMaxInt _ -> 8
    SpecMinDouble _ -> 8
    SpecMaxDouble _ -> 8
    SpecVarDouble _ _ -> 24
    SpecTopKDouble _ k _ -> k * 8 + 8
    SpecTopKInt _ k _ -> k * 8 + 8
    _ -> maxBound

-- | Holistic specs that require per-group payload runs or hash sets.
isTier2Spec :: AggSpec -> Bool
isTier2Spec = \case
    SpecMedian _ -> True
    SpecTopKSliceDouble{} -> True
    SpecTopKSliceInt{} -> True
    SpecTextExtrema{} -> True
    SpecCountDistinct _ -> True
    _ -> False

-- | Whether a spec is the identity on every 1-row group.
isSingletonIdentitySpec :: AggSpec -> Bool
isSingletonIdentitySpec = \case
    SpecSumInt _ -> True
    SpecSumDouble (SrcDouble _) -> True
    SpecMeanDouble (SrcDouble _) -> True
    SpecMinInt _ -> True
    SpecMaxInt _ -> True
    SpecMinDouble (SrcDouble _) -> True
    SpecMaxDouble (SrcDouble _) -> True
    SpecTextExtrema{} -> True
    _ -> False

-- | Classify a single atomic 'Agg' expression into a physical 'AggSpec'.
planAggSpec :: DataFrame -> SomeExpr -> Maybe AggSpec
planAggSpec df (SomeExpr (expr :: Expr a)) = case expr of
    Agg (FoldAgg (Builtin tag) _ _) arg -> planFold tag arg
    Agg (MergeAgg (Builtin tag) _ _ _ _) arg -> planMerge tag arg
    Agg (CollectAgg (Builtin tag) _) arg -> planCollect tag arg
    _ -> Nothing
  where
    outputType :: forall t. (Typeable t) => Maybe ()
    outputType = case testEquality (typeRep @a) (typeRep @t) of
        Just Refl -> Just ()
        Nothing -> Nothing

    planFold :: forall b. (Columnable b) => AggId -> Expr b -> Maybe AggSpec
    planFold tag arg = case tag of
        ASum -> case outputType @Int of
            Just () -> case arg of
                Col name -> do
                    c <- getColumn name df
                    (AllValid, v) <- viewIntColumn c
                    Just (SpecSumInt v)
                _ -> Nothing
            Nothing -> do
                outputType @Double
                src <- resolveDoubleSource df (SomeExpr arg)
                Just (SpecSumDouble src)
        AMinimum -> case outputType @Int of
            Just () -> case arg of
                Col name -> do
                    c <- getColumn name df
                    (AllValid, v) <- viewIntColumn c
                    Just (SpecMinInt v)
                _ -> Nothing
            Nothing -> case outputType @Double of
                Just () -> do
                    src <- resolveDoubleSource df (SomeExpr arg)
                    Just (SpecMinDouble src)
                Nothing -> case arg of
                    Col name -> do
                        outputType @T.Text
                        col <- getColumn name df
                        case col of
                            Column LText pa | arrayValidity pa == AllValid -> Just (SpecTextExtrema False pa)
                            Column (LNullable LText) pa | arrayValidity pa == AllValid -> Just (SpecTextExtrema False pa)
                            _ -> Nothing
                    _ -> Nothing
        AMaximum -> case outputType @Int of
            Just () -> case arg of
                Col name -> do
                    c <- getColumn name df
                    (AllValid, v) <- viewIntColumn c
                    Just (SpecMaxInt v)
                _ -> Nothing
            Nothing -> case outputType @Double of
                Just () -> do
                    src <- resolveDoubleSource df (SomeExpr arg)
                    Just (SpecMaxDouble src)
                Nothing -> case arg of
                    Col name -> do
                        outputType @T.Text
                        col <- getColumn name df
                        case col of
                            Column LText pa | arrayValidity pa == AllValid -> Just (SpecTextExtrema True pa)
                            Column (LNullable LText) pa | arrayValidity pa == AllValid -> Just (SpecTextExtrema True pa)
                            _ -> Nothing
                    _ -> Nothing
        _ -> Nothing

    planMerge :: forall b. (Columnable b) => AggId -> Expr b -> Maybe AggSpec
    planMerge tag arg = case tag of
        AMean -> do
            outputType @Double
            src <- resolveDoubleSource df (SomeExpr arg)
            Just (SpecMeanDouble src)
        ACount -> do
            outputType @Int
            case arg of
                Col name -> countSpecFor name
                Unary op (Col name) | Builtin UToDouble <- unaryId op -> countSpecFor name
                _ -> Nothing
        ACountDistinct -> do
            outputType @Int
            Col name <- Just arg
            c <- getColumn name df
            if distinctSupported c then Just (SpecCountDistinct c) else Nothing
        ATopK k | k >= 1 && k <= 64 -> planTopK True k arg
        ABottomK k | k >= 1 && k <= 64 -> planTopK False k arg
        _ -> Nothing

    countSpecFor name = do
        c <- getColumn name df
        case columnValidity c of
            AllValid -> Just SpecCountAll
            AllNull -> Just (SpecCountValid (allZerosBitSlice (columnLength c)))
            SomeValid bs _ -> Just (SpecCountValid bs)

    planTopK :: forall b. Bool -> Int -> Expr b -> Maybe AggSpec
    planTopK largest k (Col name) = do
        c <- getColumn name df
        case viewDoubleColumn c of
            Just (AllValid, v) -> do
                outputType @[Double]
                Just $
                    if k <= streamTopKMax
                        then SpecTopKDouble largest k v
                        else SpecTopKSliceDouble largest k v
            _ -> do
                (AllValid, v) <- viewIntColumn c
                outputType @[Int]
                Just $
                    if k <= streamTopKMax
                        then SpecTopKInt largest k v
                        else SpecTopKSliceInt largest k v
    planTopK _ _ _ = Nothing

    planCollect :: forall b. (Columnable b) => AggId -> Expr b -> Maybe AggSpec
    planCollect tag arg = case tag of
        AStddev -> do
            outputType @Double
            src <- resolveDoubleSource df (SomeExpr arg)
            Just (SpecVarDouble True src)
        AVariance -> do
            outputType @Double
            src <- resolveDoubleSource df (SomeExpr arg)
            Just (SpecVarDouble False src)
        AMedian -> do
            outputType @Double
            Col name <- Just arg
            c <- getColumn name df
            case (viewDoubleColumn c, viewIntColumn c) of
                (Just (AllValid, _), _) -> Just (SpecMedian c)
                (_, Just (AllValid, _)) -> Just (SpecMedian c)
                _ -> Nothing
        _ -> Nothing

-- | Resolve a row-level Double expression (including inline products and
resolveDoubleSource :: DataFrame -> SomeExpr -> Maybe NumericSource
resolveDoubleSource df = go (6 :: Int)
  where
    go 0 _ = Nothing
    go fuel (SomeExpr e) = case e of
        Col name -> colToDoubleSource =<< getColumn name df
        Unary op inner
            | Builtin UToDouble <- unaryId op -> go (fuel - 1) (SomeExpr inner)
        Binary op l r
            | Builtin BMult <- binaryId op -> do
                sl <- go (fuel - 1) (SomeExpr l)
                sr <- go (fuel - 1) (SomeExpr r)
                Just (SrcMulDouble sl sr)
        _ -> Nothing

colToDoubleSource :: Column -> Maybe NumericSource
colToDoubleSource (Column lt pa)
    | arrayValidity pa == AllValid = case lt of
        LPrimitive tag -> extractPrim tag pa
        LNullable (LPrimitive tag) -> extractPrim tag pa
        _ -> Nothing
  where
    extractPrim :: PrimitiveTag a -> PhysicalArray -> Maybe NumericSource
    extractPrim tag p =
        case arrayStorage (materializeWrappers p) of
            PrimitiveStorage pb -> case (tag, pb) of
                (PDouble, PrimF64 v) -> Just (SrcDouble v)
                (PInt, PrimI64 v) -> Just (SrcInt (primI64ToIntVec v))
                (PInt64, PrimI64 _) -> Just (SrcPrimCast pb)
                (PInt32, PrimI32 _) -> Just (SrcPrimCast pb)
                (PInt16, PrimI16 _) -> Just (SrcPrimCast pb)
                (PInt8, PrimI8 _) -> Just (SrcPrimCast pb)
                (PFloat, PrimF32 _) -> Just (SrcPrimCast pb)
                _ -> Nothing
            _ -> Nothing
colToDoubleSource _ = Nothing

-- | Extract a clean 'Double' vector from an Int or Double column (for median).
cleanDoubleVector :: Column -> Maybe (VU.Vector Double)
cleanDoubleVector col = case toDoubleVector col of
    Right v -> Just v
    Left _ -> Nothing
