{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE Strict #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Operations.Aggregation (
    module DataFrame.Operations.Aggregation,
    groupBy,
    buildRowToGroup,
    changingPoints,
) where

import qualified Data.List as L
import qualified Data.Map.Strict as MS
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import Control.Exception (throw)
import Data.Maybe (isNothing)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import DataFrame.Errors
import DataFrame.Internal.Aggregation.Kernel.Fused (
    mkFusedAggLookup,
    mkGatherAgg,
    runFusedAggs,
    runGatherAggs,
 )
import DataFrame.Internal.Aggregation.Kernel.Scatter (streamGroupCap)
import DataFrame.Internal.Aggregation.Plan (
    AggPlan (..),
    MomentPlan,
    planAgg,
    planMoments,
 )
import DataFrame.Internal.Aggregation.Reduction (Reduction (..))
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    TypedColumn (..),
    atIndicesStableMulti,
    fromUnboxedVector,
    gatherColumnsPar,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    GroupedDataFrame (..),
    columnNames,
    fromColumns,
    getColumn,
    groupLookupOf,
    insertColumn,
 )
import DataFrame.Internal.Expression
import DataFrame.Internal.Grouping (buildRowToGroup, changingPoints, groupBy)
import DataFrame.Internal.Interpreter
import DataFrame.Internal.Interpreter.Kernels (parSumBy)
import qualified DataFrame.Internal.Row.RowHash as RH
import DataFrame.Operations.Aggregation.Run (
    runMedianVarFused,
    runMomentPlan,
    runPlanLookup,
 )
import DataFrame.Operations.Core
import DataFrame.Operations.Subset
import Type.Reflection (typeRep)

-- | Per-row key hash over the selected key columns, computed in parallel.
computeRowHashes :: [Int] -> DataFrame -> VU.Vector Int
computeRowHashes indices df =
    let n = fst (dimensions df)
        selectedCols = map (columns df V.!) indices
     in RH.computeRowHashes n selectedCols
{-# NOINLINE computeRowHashes #-}

-- | Aggregate a grouped dataframe using the expressions given.
aggregate :: [NamedExpr] -> GroupedDataFrame -> DataFrame
aggregate aggs gdf =
    let
        df = fullDataframe gdf
        offs = offsets gdf

        !nGroups = VU.length offs - 1
        !nRows' = fst (dataframeDimensions df)
        ~gl = groupLookupOf gdf

        -- Fused fast path: the Q9 regression family becomes one scatter.
        fusedMoments = do
            mp <- planMoments gdf aggs :: Maybe MomentPlan
            runMomentPlan gdf nGroups mp

        -- When every group is a singleton, gather agg columns with keys.
        !allSingletons =
            isNothing fusedMoments
                && nGroups > streamGroupCap
                && nGroups == nRows'
                && VU.unsafeIndex offs nGroups == nRows'

        sub = select (groupedColumns gdf) df
        keyColsList = V.toList (columns sub)
        !nKeyCols = length keyColsList
        extraGatherNames
            | not allSingletons = []
            | otherwise =
                L.nub
                    [ cname
                    | (_, ue) <- aggs
                    , Just (PlanScatter red cname) <- [planAgg gdf ue]
                    , red /= RCount
                    , Just c <- [getColumn cname df]
                    , isSingletonIdentityAgg red c
                    , cname `notElem` groupedColumns gdf
                    ]
        extraGatherCols =
            [c | nm <- extraGatherNames, Just c <- [getColumn nm df]]
        allGathered =
            atIndicesStableMulti
                (groupRepRows gdf)
                (keyColsList ++ extraGatherCols)
        (gatheredKeyCols, gatheredExtraCols) = splitAt nKeyCols allGathered
        df' =
            sub
                { columns = V.fromList gatheredKeyCols
                , dataframeDimensions = (nGroups, snd (dataframeDimensions sub))
                }
        extraGatheredMap = MS.fromList (zip extraGatherNames gatheredExtraCols)
        singletonCols
            | not allSingletons = MS.empty
            | otherwise =
                let ~onesCol =
                        fromUnboxedVector (VU.replicate nGroups (1 :: Int))
                 in MS.fromList $
                        [ (name, outCol)
                        | (name, ue) <- aggs
                        , Just (PlanScatter red cname) <- [planAgg gdf ue]
                        , Just outCol <-
                            [ if red == RCount
                                then Just onesCol
                                else case getColumn cname df of
                                    Just c
                                        | isSingletonIdentityAgg red c ->
                                            case MS.lookup cname extraGatheredMap of
                                                Just gc -> Just gc
                                                Nothing -> getColumn cname df'
                                    _ -> Nothing
                            ]
                        ]
                            ++ [ (name, onesCol)
                               | (name, ue) <- aggs
                               , Just (PlanCount _) <- [planAgg gdf ue]
                               ]

        -- Under -XStrict this must stay cheap when the moment path covers it.
        fusedScatterCols :: MS.Map T.Text Column
        fusedScatterCols = case fusedMoments of
            Just _ -> MS.empty
            Nothing
                | nGroups <= streamGroupCap ->
                    let cands =
                            [ (name, fa)
                            | (name, ue) <- aggs
                            , Just (PlanScatter red cname) <- [planAgg gdf ue]
                            , Just c <- [getColumn cname df]
                            , Just fa <- [mkFusedAggLookup nGroups gl red c]
                            ]
                     in if length cands >= 2
                            then
                                MS.fromList
                                    (zip (map fst cands) (runFusedAggs nRows' nGroups (map snd cands)))
                            else MS.empty
                | otherwise ->
                    let cands =
                            [ (name, ga)
                            | (name, ue) <- aggs
                            , not (MS.member name singletonCols)
                            , Just (PlanScatter red cname) <- [planAgg gdf ue]
                            , Just c <- [getColumn cname df]
                            , Just ga <-
                                [mkGatherAgg nGroups (valueIndices gdf) offs red c]
                            ]
                     in -- Even a single candidate uses the gather path.
                        if not (null cands)
                            then
                                MS.fromList
                                    ( zip
                                        (map fst cands)
                                        ( runGatherAggs
                                            (valueIndices gdf)
                                            offs
                                            nGroups
                                            (map snd cands)
                                        )
                                    )
                            else MS.empty

        -- Median and std/var on one column share a single gather.
        medianVarCols :: MS.Map T.Text Column
        medianVarCols = case fusedMoments of
            Just _ -> MS.empty
            Nothing ->
                let plans = [(name, plan) | (name, ue) <- aggs, Just plan <- [planAgg gdf ue]]
                    medCols = L.nub [c | (_, PlanMedian c) <- plans]
                 in MS.fromList
                        [ kv
                        | cname <- medCols
                        , let stds = [nm | (nm, PlanScatter RStd c) <- plans, c == cname]
                        , let vars = [nm | (nm, PlanScatter RVar c) <- plans, c == cname]
                        , not (null stds && null vars)
                        , Just c <- [getColumn cname df]
                        , Just (medC, varC, stdC) <- [runMedianVarFused gdf nGroups c]
                        , kv <-
                            [(nm, medC) | (nm, PlanMedian c') <- plans, c' == cname]
                                ++ [(nm, stdC) | nm <- stds]
                                ++ [(nm, varC) | nm <- vars]
                        ]

        -- Fast path: a recognised reduction scatters in one unboxed pass.
        f ne@(name, uexpr) d =
            let value = case MS.lookup name singletonCols of
                    Just c -> c
                    Nothing -> case MS.lookup name medianVarCols of
                        Just c -> c
                        Nothing -> case MS.lookup name fusedScatterCols of
                            Just c -> c
                            Nothing -> case planAgg gdf uexpr of
                                Just plan -> runPlanLookup gdf nRows' gl nGroups plan
                                Nothing -> interpretNamed gdf ne
             in insertColumn name value d
     in
        case fusedMoments of
            Just cols -> fold (uncurry insertColumn) cols df'
            Nothing -> fold f aggs df'

isSingletonIdentityAgg :: Reduction -> Column -> Bool
isSingletonIdentityAgg red (UnboxedColumn Nothing (_ :: VU.Vector a)) =
    case red of
        RSum -> True
        RMin -> True
        RMax -> True
        RMean
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> True
        _ -> False
isSingletonIdentityAgg _ _ = False

-- | The fall-back path: evaluate one named aggregation via the interpreter.
interpretNamed :: GroupedDataFrame -> NamedExpr -> Column
interpretNamed gdf (_, SomeExpr (expr :: Expr a)) =
    case interpretAggregation @a gdf expr of
        Left e -> throw e
        Right (UnAggregated _) -> throw $ UnaggregatedException (T.pack $ show expr)
        Right (Aggregated (TColumn col)) -> col

selectIndices :: VU.Vector Int -> DataFrame -> DataFrame
selectIndices xs df =
    df
        { columns = gatherColumnsPar xs (columns df)
        , dataframeDimensions = (VU.length xs, V.length (columns df))
        }

-- | Filter out all non-unique values in a dataframe.
distinct :: DataFrame -> DataFrame
distinct df = selectIndices (VU.map (indices VU.!) (VU.init os)) df
  where
    -- Wildcard last field: a named pattern would force the deferred thunk.
    (Grouped _ _ indices os _) = groupBy (columnNames df) df

-- | Compute one row of aggregates, sharing base column sums across expressions.
aggregateAll :: [NamedExpr] -> DataFrame -> DataFrame
aggregateAll aggs df =
    let !n = fst (dataframeDimensions df)
        sumCache :: MS.Map T.Text Int
        sumCache =
            MS.fromList
                [ (cname, parSumBy id v)
                | cname <- L.nub [c | (_, SomeExpr e) <- aggs, Just c <- [baseIntSumCol e]]
                , Just (UnboxedColumn Nothing (v :: VU.Vector t)) <- [getColumn cname df]
                , Just Refl <- [testEquality (typeRep @t) (typeRep @Int)]
                ]
        evalOne :: NamedExpr -> (T.Text, Column)
        evalOne (outName, SomeExpr (expr :: Expr a))
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
            , Just fastVal <- tryMemoIntSum n sumCache expr =
                (outName, fromUnboxedVector (VU.singleton fastVal))
            | otherwise = case eval (FlatCtx df) expr of
                Left e -> throw e
                Right (Scalar x) -> (outName, insertScalar x)
                Right (Flat c) -> (outName, c)
                Right (Group _) -> throw (UnaggregatedException (T.pack (show expr)))
        insertScalar :: forall a. (Columnable a) => a -> Column
        insertScalar x = materialize @a 1 (Scalar x)
     in fromColumns (map evalOne aggs)
  where
    baseIntSumCol :: forall x. Expr x -> Maybe T.Text
    baseIntSumCol (Agg (FoldAgg (Builtin ASum) Nothing _) inner) = case inner of
        Col cname -> Just cname
        Binary _ (Col cname) (Lit _) -> Just cname
        Binary _ (Lit _) (Col cname) -> Just cname
        _ -> Nothing
    baseIntSumCol _ = Nothing
    tryMemoIntSum :: Int -> MS.Map T.Text Int -> Expr Int -> Maybe Int
    tryMemoIntSum !n cache (Agg (FoldAgg (Builtin ASum) Nothing _) inner) = case inner of
        Col cname -> MS.lookup cname cache
        Binary op (Col cname :: Expr c) (Lit (k :: b))
            | Just Refl <- testEquality (typeRep @c) (typeRep @Int)
            , Just Refl <- testEquality (typeRep @b) (typeRep @Int)
            , Just baseS <- MS.lookup cname cache ->
                case builtinOf (binaryId op) of
                    Just BAdd -> Just (baseS + n * k)
                    Just BSub -> Just (baseS - n * k)
                    Just BMult -> Just (baseS * k)
                    _ -> Nothing
        Binary op (Lit (k :: c)) (Col cname :: Expr b)
            | Just Refl <- testEquality (typeRep @c) (typeRep @Int)
            , Just Refl <- testEquality (typeRep @b) (typeRep @Int)
            , Just baseS <- MS.lookup cname cache ->
                case builtinOf (binaryId op) of
                    Just BAdd -> Just (baseS + n * k)
                    Just BSub -> Just (n * k - baseS)
                    Just BMult -> Just (baseS * k)
                    _ -> Nothing
        _ -> Nothing
    tryMemoIntSum _ _ _ = Nothing
