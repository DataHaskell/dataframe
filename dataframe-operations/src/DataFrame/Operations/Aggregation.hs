{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

--        * 'DenseKeyDomain': single-pass L1-morsel SoA algebraic aggregation
-- ('runDenseAlgebraic') + direct radix-payload median ('radixDenseMedian') with

--        * 'NormalizedWordKey': two-phase radix-partitioned in-place 'Word64'
--          hash aggregation ('runWordHashAggregate') with O(G)

--        * 'RowHandleKey' (or fallback): 'materializeGroupLayout' +
-- + 'interpretAggregationLayout'. 3. Flat O(G) evaluation of residual

-- | Decoupled physical aggregation and distinct operators. Pipeline for
module DataFrame.Operations.Aggregation (
    groupBy,
    aggregate,
    aggregateAll,
    distinct,
    computeRowHashes,
) where

import Control.Exception (throw)
import qualified Data.List as L
import qualified Data.Map.Strict as MS
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import DataFrame.Errors
import DataFrame.Internal.Aggregation.HashAgg (runWordHashAggregate)
import DataFrame.Internal.Aggregation.Plan (
    AggAtom (..),
    AggSpec (..),
    aggStateBytes,
    cleanDoubleVector,
    decomposeAggExprs,
    isSingletonIdentitySpec,
    isTier2Spec,
    perWorkerByteBudget,
 )
import DataFrame.Internal.Aggregation.ReduceByGroup (runReduceByGroup)
import DataFrame.Internal.Aggregation.StreamByRow (
    radixDenseMedian,
    runDenseAlgebraic,
 )
import DataFrame.Internal.Column (
    Column (..),
    TypedColumn (..),
    atIndicesStableMulti,
    columnLength,
    fromUnboxedVector,
    narrowAllValid,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    empty,
    getColumn,
    insertColumn,
 )
import DataFrame.Internal.Expression
import DataFrame.Internal.Grouping (
    groupBy,
    hashDistinctRows,
    materializeGroupLayout,
 )
import DataFrame.Internal.Grouping.KeyEncoder (
    DenseField,
    KeyEncoder (..),
    buildKeyEncoder,
    decodeDenseKeys,
 )
import DataFrame.Internal.Grouping.Partition (
    GroupLayout (..),
    GroupedDataFrame (..),
    groupRowCount,
    sizesFromOffsets,
 )
import DataFrame.Internal.Interpreter (
    AggregationResult (..),
    Ctx (..),
    Value (..),
    eval,
    interpret,
    interpretAggregationLayout,
    materialize,
 )
import qualified DataFrame.Internal.Row.RowHash as RH
import DataFrame.Operations.Core (dimensions)
import DataFrame.Operations.Subset (rowsAtIndices, select)

-- | Per-row key hash over the selected key columns, computed in parallel.
computeRowHashes :: [Int] -> DataFrame -> VU.Vector Int
computeRowHashes indices df =
    let n = fst (dimensions df)
        selectedCols = map (columns df V.!) indices
     in RH.computeRowHashes n selectedCols
{-# NOINLINE computeRowHashes #-}

-- | Aggregate a logically grouped dataframe via AST decomposition + decoupled
aggregate :: [NamedExpr] -> GroupedDataFrame -> DataFrame
aggregate aggs gdf =
    let df = groupedFrame gdf
        !nRows' = groupRowCount gdf
        keyNames = groupedKeyColumns gdf
        keyCols = [columns df V.! idx | idx <- VU.toList (groupedKeyIndices gdf)]
        (atoms, residuals) = decomposeAggExprs df aggs
        enc = buildKeyEncoder keyCols
        (outKeyCols, atomMap) = case enc of
            DenseKeyDomain dom fields
                | nRows' > 0 ->
                    executeDense nRows' dom fields atoms gdf
            NormalizedWordKey _ wfields
                | nRows' > 0
                , Just specs <- traverse atomSpec atoms
                , Just (kCols, aCols) <- runWordHashAggregate nRows' wfields specs ->
                    (kCols, MS.fromList (zip (map atomName atoms) aCols))
            _ ->
                executeMaterialized nRows' atoms gdf
        -- Build the G-row atom table (key columns + computed atom columns)
        !nOut = case outKeyCols of
            (c0 : _) -> columnLength c0
            [] -> case MS.elems atomMap of
                (c0 : _) -> columnLength c0
                [] -> 0
        atomEntries =
            zip keyNames outKeyCols
                ++ [(atomName a, atomMap MS.! atomName a) | a <- atoms]
        atomDf = buildFrameDirect nOut atomEntries
        -- Assemble final output: key columns + residual post-aggregate
        evalResidual (outNm, Left aNm) = (outNm, atomMap MS.! aNm)
        evalResidual (outNm, Right (SomeExpr (expr :: Expr a))) =
            case interpret @a atomDf expr of
                Left e -> throw e
                Right (TColumn col) -> (outNm, col)
        finalEntries = zip keyNames outKeyCols ++ map evalResidual residuals
     in buildFrameDirect nOut finalEntries

-- | Execute atoms over 'DenseKeyDomain' using decoupled algebraic + holistic

--   * Algebraic specs fitting the byte budget run in ONE fused
--   * Holistic 'SpecMedian' runs via direct radix-payload 'radixDenseMedian'
--   * Any remaining specs (e.g. countDistinct, TextExtrema, custom UDFs)
--     lazy 'materializeGroupLayout' fallback.
executeDense ::
    Int ->
    Int ->
    [DenseField] ->
    [AggAtom] ->
    GroupedDataFrame ->
    ([Column], MS.Map T.Text Column)
executeDense !nRows' !dom fields atoms gdf =
    let (algAtoms, rest1) = L.partition isAlgebraicAtom atoms
        (medAtoms, fallbackAtoms) = L.partition isMedianAtom rest1
        bytesPerGroup = sum [maybe 0 aggStateBytes (atomSpec a) | a <- algAtoms]
        algFits =
            not (null algAtoms)
                && (dom * bytesPerGroup <= perWorkerByteBudget)
     in if not algFits && null medAtoms
            then executeMaterialized nRows' atoms gdf
            else
                let
                    -- 1. Algebraic atoms via one fused L1-morsel SoA pass
                    (mAlgKeys, algMap) =
                        if algFits
                            then
                                let specs = [s | a <- algAtoms, Just s <- [atomSpec a]]
                                    (kCols, _active, aCols) = runDenseAlgebraic nRows' dom fields specs
                                 in (Just kCols, MS.fromList (zip (map atomName algAtoms) aCols))
                            else (Nothing, MS.empty)
                    -- 2. Holistic median atoms via direct radix-payload runs
                    medResults =
                        [ (atomName a, radixDenseMedian nRows' dom fields vals)
                        | a <- medAtoms
                        , Just (SpecMedian col) <- [atomSpec a]
                        , Just vals <- [cleanDoubleVector col]
                        ]
                    medMap = MS.fromList [(nm, col) | (nm, (_, col)) <- medResults]
                    -- 3. Any remaining atoms (e.g. unbudgeted algebraic or
                    remAtoms = (if algFits then [] else algAtoms) ++ fallbackAtoms
                    (mFbKeys, fbMap) =
                        if null remAtoms
                            then (Nothing, MS.empty)
                            else
                                let (kCols, m) = executeMaterialized nRows' remAtoms gdf
                                 in (Just kCols, m)
                    outKeys = case mAlgKeys of
                        Just ks -> ks
                        Nothing -> case medResults of
                            ((_, (activeCodes, _)) : _) -> decodeDenseKeys fields activeCodes
                            [] -> case mFbKeys of
                                Just ks -> ks
                                Nothing ->
                                    let layout = materializeGroupLayout gdf
                                        df = groupedFrame gdf
                                        kCols = [columns df V.! idx | idx <- VU.toList (groupedKeyIndices gdf)]
                                     in atIndicesStableMulti (glFirstRows layout) kCols
                 in
                    (outKeys, MS.unions [algMap, medMap, fbMap])
  where
    isAlgebraicAtom a = case atomSpec a of
        Just s -> not (isTier2Spec s)
        Nothing -> False
    isMedianAtom a = case atomSpec a of
        Just (SpecMedian col) -> case cleanDoubleVector col of
            Just _ -> True
            Nothing -> False
        _ -> False

-- | Execute atoms via materialized 'GroupLayout' (Way B): Tier 0 singleton
executeMaterialized ::
    Int ->
    [AggAtom] ->
    GroupedDataFrame ->
    ([Column], MS.Map T.Text Column)
executeMaterialized !nRows' atoms gdf =
    let df = groupedFrame gdf
        layout = materializeGroupLayout gdf
        !nGroups = glGroupCount layout
        !allSingletons = nGroups > 0 && nGroups == nRows'
        keyNames = groupedKeyColumns gdf
        sub = select keyNames df
        keyColsList = V.toList (columns sub)
        !nKeyCols = length keyColsList
        singletonColNames =
            if not allSingletons
                then []
                else
                    L.nub
                        [ cname
                        | a <- atoms
                        , Just spec <- [atomSpec a]
                        , isSingletonIdentitySpec spec
                        , Just cname <- [bareColName (atomExpr a)]
                        , cname `notElem` keyNames
                        ]
        singletonSrcCols = [c | nm <- singletonColNames, Just c <- [getColumn nm df]]
        allGathered =
            atIndicesStableMulti
                (glFirstRows layout)
                (keyColsList ++ singletonSrcCols)
        (gatheredKeyCols, gatheredExtraCols) = splitAt nKeyCols allGathered
        extraGatheredMap = MS.fromList (zip singletonColNames gatheredExtraCols)
        keyMap = MS.fromList (zip keyNames gatheredKeyCols)

        tryTier0 a = case atomSpec a of
            Just SpecCountAll ->
                Just $
                    if allSingletons
                        then fromUnboxedVector (VU.replicate nGroups (1 :: Int))
                        else fromUnboxedVector (sizesFromOffsets nGroups (glGroupOffsets layout))
            Just spec
                | allSingletons
                , isSingletonIdentitySpec spec
                , Just cname <- bareColName (atomExpr a) ->
                    fmap narrowAllValid $
                        case MS.lookup cname extraGatheredMap of
                            Just gc -> Just gc
                            Nothing -> MS.lookup cname keyMap
            _ -> Nothing

        tier0Map =
            MS.fromList
                [ (atomName a, col)
                | a <- atoms
                , Just col <- [tryTier0 a]
                ]
        remaining = [a | a <- atoms, not (MS.member (atomName a) tier0Map)]
        (plannedRem, fallbackRem) =
            L.partition
                (\a -> case atomSpec a of Just _ -> True; Nothing -> False)
                remaining
        plannedMap =
            if null plannedRem
                then MS.empty
                else
                    let specs = [s | a <- plannedRem, Just s <- [atomSpec a]]
                        cols =
                            runReduceByGroup
                                nRows'
                                nGroups
                                (glGroupedRows layout)
                                (glGroupOffsets layout)
                                specs
                     in MS.fromList (zip (map atomName plannedRem) cols)
        fallbackMap =
            MS.fromList
                [ (atomName a, interpretAtom df layout (atomExpr a))
                | a <- fallbackRem
                ]
     in (gatheredKeyCols, MS.unions [tier0Map, plannedMap, fallbackMap])
  where
    bareColName (SomeExpr (Aggregation _ (Col cname))) = Just cname
    bareColName _ = Nothing

interpretAtom :: DataFrame -> GroupLayout -> SomeExpr -> Column
interpretAtom df layout (SomeExpr (expr :: Expr a)) =
    case interpretAggregationLayout @a df layout expr of
        Left e -> throw e
        Right (UnAggregated _) -> throw (UnaggregatedException (T.pack (show expr)))
        Right (Aggregated (TColumn col)) -> col

buildFrameDirect :: Int -> [(T.Text, Column)] -> DataFrame
buildFrameDirect !nOut entries =
    let names = map fst entries
        cols = map snd entries
        !nCols = length entries
     in if length (L.nub names) == nCols
            then
                DataFrame
                    { columns = V.fromListN nCols cols
                    , columnIndices = MS.fromList (zip names [0 ..])
                    , dataframeDimensions = (nOut, nCols)
                    }
            else L.foldl' (\acc (nm, c) -> insertColumn nm c acc) empty entries

-- | Global (unkeyed) aggregation over an entire 'DataFrame', returning a
aggregateAll :: [NamedExpr] -> DataFrame -> DataFrame
aggregateAll aggs df =
    let evalOne (outName, SomeExpr (expr :: Expr a)) =
            case eval (FlatCtx df) expr of
                Left e -> throw e
                Right (Scalar x) -> (outName, materialize @a 1 (Scalar x))
                Right (Flat c) -> (outName, c)
                Right (Group _) -> throw (UnaggregatedException (T.pack (show expr)))
        entries = map evalOne aggs
        !nOut = case entries of
            ((_, c0) : _) -> columnLength c0
            [] -> 0
     in buildFrameDirect nOut entries

-- | Filter out all duplicate rows using a dedicated radix-partitioned hash
distinct :: DataFrame -> DataFrame
distinct df = rowsAtIndices (hashDistinctRows df) df
