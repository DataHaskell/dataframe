{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.Lazy.Internal.Optimizer (
    optimize,
    optimizeLogical,
    toPhysical,
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Set as S
import qualified Data.Text as T
import DataFrame.Expression.Optimize (optimizeExpr)
import DataFrame.Internal.Column (Columnable)
import qualified DataFrame.Internal.Expression as E
import DataFrame.Lazy.Internal.LogicalPlan
import DataFrame.Lazy.Internal.PhysicalPlan
import DataFrame.Operations.Permutation (sortOrderColumns)
import DataFrame.Schema (Schema (..), elements)

-- | Optimise a logical plan and lower it to a physical plan.
optimize :: Int -> LogicalPlan -> PhysicalPlan
optimize batchSz = toPhysical batchSz . optimizeLogical

-- | Apply logical rewrite passes (fusion, e-graph, pushdown, dead-col pruning).
optimizeLogical :: LogicalPlan -> LogicalPlan
optimizeLogical =
    eliminateDeadColumns
        . pushPredicates
        . optimizeExpressions
        . fuseFilters

-- | Optimize Filter/Derive/Aggregate expressions with hegg at plan time.
optimizeExpressions :: LogicalPlan -> LogicalPlan
optimizeExpressions (Filter p child) =
    case optExpr p of
        E.Lit True -> optimizeExpressions child
        p' -> Filter p' (optimizeExpressions child)
optimizeExpressions (Derive name (E.SomeExpr e) child) =
    Derive name (E.SomeExpr (optExpr e)) (optimizeExpressions child)
optimizeExpressions (Aggregate keys aggs child) =
    Aggregate
        keys
        [(nm, optAggExpr se) | (nm, se) <- aggs]
        (optimizeExpressions child)
optimizeExpressions (Qualify p child) =
    case optExpr p of
        E.Lit True -> optimizeExpressions child
        p' -> Qualify p' (optimizeExpressions child)
optimizeExpressions (Unnest name (SomeListExpr e) child) =
    Unnest name (SomeListExpr (optExpr e)) (optimizeExpressions child)
optimizeExpressions plan = mapChildren optimizeExpressions plan

optExpr :: (Columnable a) => E.Expr a -> E.Expr a
optExpr e
    | E.eSize e <= 3 = e
    | otherwise = optimizeExpr e

optAggExpr :: E.SomeExpr -> E.SomeExpr
optAggExpr (E.SomeExpr (E.Aggregation strat inner)) = E.SomeExpr (E.Aggregation strat (optExpr inner))
optAggExpr (E.SomeExpr e) = E.SomeExpr (optExpr e)

-- | Merge @Filter p1 (Filter p2 child)@ into @Filter (p1 && p2) child@.
fuseFilters :: LogicalPlan -> LogicalPlan
fuseFilters (Filter p1 (Filter p2 child)) =
    fuseFilters (Filter (andExpr p1 p2) (fuseFilters child))
fuseFilters (Filter p child) = Filter p (fuseFilters child)
fuseFilters (Project cols child) = Project cols (fuseFilters child)
fuseFilters (Derive name expr child) = Derive name expr (fuseFilters child)
fuseFilters (Join jt ks left right) =
    Join jt ks (fuseFilters left) (fuseFilters right)
fuseFilters (Aggregate keys aggs child) =
    Aggregate keys aggs (fuseFilters child)
fuseFilters (Sort cols child) = Sort cols (fuseFilters child)
fuseFilters (Limit n child) = Limit n (fuseFilters child)
fuseFilters plan = mapChildren fuseFilters plan

-- | Logical AND of two @Bool@ expressions.
andExpr :: E.Expr Bool -> E.Expr Bool -> E.Expr Bool
andExpr =
    E.Binary
        ( E.MkBinaryOp
            { E.binaryFn = (&&)
            , E.binaryId = E.Builtin E.BAnd
            , E.binarySymbol = Just "&&"
            , E.binaryCommutative = True
            , E.binaryPrecedence = 3
            }
        )

-- | Push Filter nodes as close to the Scan as possible.
pushPredicates :: LogicalPlan -> LogicalPlan
pushPredicates (Filter p (Derive name expr child))
    | name `notElem` E.getColumns p =
        Derive name expr (pushPredicates (Filter p child))
    | otherwise =
        Filter p (Derive name expr (pushPredicates child))
pushPredicates (Filter p (Project cols child))
    | all (`elem` cols) (E.getColumns p) =
        Project cols (pushPredicates (Filter p child))
    | otherwise =
        Filter p (Project cols (pushPredicates child))
pushPredicates (Filter p (Exclude dropped child))
    | all (`notElem` dropped) (E.getColumns p) =
        Exclude dropped (pushPredicates (Filter p child))
    | otherwise =
        Filter p (Exclude dropped (pushPredicates child))
pushPredicates (Filter p (Distinct child)) =
    Distinct (pushPredicates (Filter p child))
pushPredicates (Filter p (StreamApply lbl eff f child))
    | commutes p eff = StreamApply lbl eff f (pushPredicates (Filter p child))
pushPredicates (Filter p child) = Filter p (pushPredicates child)
pushPredicates (Project cols child) = Project cols (pushPredicates child)
pushPredicates (Derive name expr child) = Derive name expr (pushPredicates child)
pushPredicates (Join jt ks left right) =
    Join jt ks (pushPredicates left) (pushPredicates right)
pushPredicates (Aggregate keys aggs child) =
    Aggregate keys aggs (pushPredicates child)
pushPredicates (Sort cols child) = Sort cols (pushPredicates child)
pushPredicates (Limit n child) = Limit n (pushPredicates child)
pushPredicates plan = mapChildren pushPredicates plan

-- | A filter moves below a row-local node it neither reads from nor feeds.
commutes :: E.Expr Bool -> ColumnEffect -> Bool
commutes p eff = case effectReads eff of
    Nothing -> False
    Just _ -> all (`notElem` effectWrites eff) (E.getColumns p)

-- | Rebuild a node with an optimisation applied to each of its children.
mapChildren :: (LogicalPlan -> LogicalPlan) -> LogicalPlan -> LogicalPlan
mapChildren f plan = case plan of
    Project cols c -> Project cols (f c)
    Exclude cols c -> Exclude cols (f c)
    Filter p c -> Filter p (f c)
    Derive name e c -> Derive name e (f c)
    Join jt ks l r -> Join jt ks (f l) (f r)
    Aggregate ks aggs c -> Aggregate ks aggs (f c)
    Window outCol wf spec c -> Window outCol wf spec (f c)
    Qualify p c -> Qualify p (f c)
    Distinct c -> Distinct (f c)
    Unnest outCol e c -> Unnest outCol e (f c)
    SetOp kind l r -> SetOp kind (f l) (f r)
    Sort ords c -> Sort ords (f c)
    Limit n c -> Limit n (f c)
    Rename pairs c -> Rename pairs (f c)
    Offset n c -> Offset n (f c)
    StreamApply lbl eff g c -> StreamApply lbl eff g (f c)
    CollectApply lbl eff g c -> CollectApply lbl eff g (f c)
    CollectCombine lbl g l r -> CollectCombine lbl g (f l) (f r)
    Scan{} -> plan
    SourceDF{} -> plan

-- | Collect every column name referenced anywhere in the plan.
referencedCols :: LogicalPlan -> Maybe (S.Set T.Text)
referencedCols (Scan _ (Just cols) _) = Just (S.fromList cols)
referencedCols (Scan _ Nothing (Just schema)) = Just (S.fromList (M.keys (elements schema)))
referencedCols (Scan _ Nothing Nothing) = Nothing
referencedCols (Project cols _) = Just (S.fromList cols)
referencedCols (Exclude dropped child) =
    fmap (`S.difference` S.fromList dropped) (referencedCols child)
referencedCols (Filter p child) =
    fmap (S.union (S.fromList (E.getColumns p))) (referencedCols child)
referencedCols (Derive _ expr child) =
    fmap (S.union (S.fromList (someExprCols expr))) (referencedCols child)
referencedCols (Join _ ks left right) =
    let keySet = S.fromList (map fst ks <> map snd ks)
        lRef = fmap (S.union keySet) (referencedCols left)
        rRef = fmap (S.union keySet) (referencedCols right)
     in S.union <$> lRef <*> rRef
referencedCols (Aggregate keys aggs child) =
    let aggCols = S.fromList (keys <> concatMap (someExprCols . snd) aggs)
     in fmap (S.union aggCols) (referencedCols child)
referencedCols (Window _ wf spec child) =
    let winCols =
            S.fromList
                ( wsPartitionBy spec
                    <> concatMap sortOrderColumns (wsOrderBy spec)
                    <> windowFuncCols wf
                )
     in fmap (S.union winCols) (referencedCols child)
referencedCols (Qualify p child) =
    fmap (S.union (S.fromList (E.getColumns p))) (referencedCols child)
referencedCols (Distinct child) = referencedCols child
referencedCols (Unnest _ expr child) =
    fmap (S.union (S.fromList (someListExprCols expr))) (referencedCols child)
referencedCols (SetOp _ l r) = S.union <$> referencedCols l <*> referencedCols r
referencedCols (Sort ords child) =
    fmap
        (S.union (S.fromList (concatMap sortOrderColumns ords)))
        (referencedCols child)
referencedCols (Limit _ child) = referencedCols child
referencedCols (Rename pairs child) =
    fmap
        (S.union (S.fromList (concatMap (\(o, n) -> [o, n]) pairs)))
        (referencedCols child)
referencedCols (Offset _ child) = referencedCols child
referencedCols (StreamApply _ eff _ child) = effectCols eff child
referencedCols (CollectApply _ eff _ child) = effectCols eff child
referencedCols (CollectCombine{}) = Nothing
referencedCols (SourceDF _) = Nothing

effectCols :: ColumnEffect -> LogicalPlan -> Maybe (S.Set T.Text)
effectCols eff child = do
    rs <- effectReads eff
    S.union (S.fromList (rs <> effectWrites eff)) <$> referencedCols child

someExprCols :: E.SomeExpr -> [T.Text]
someExprCols (E.SomeExpr expr) = E.getColumns expr

-- | Drop @Derive@ nodes whose output column is never consumed downstream.
eliminateDeadColumns :: LogicalPlan -> LogicalPlan
eliminateDeadColumns = go Nothing
  where
    go needed (Derive name expr child) =
        case needed of
            Nothing -> Derive name expr (go needed child)
            Just cols
                | name `S.notMember` cols -> go needed child
                | otherwise ->
                    Derive
                        name
                        expr
                        (go (Just (S.union (S.delete name cols) (S.fromList (someExprCols expr)))) child)
    go needed (Filter p child) =
        Filter p (go (fmap (S.union (S.fromList (E.getColumns p))) needed) child)
    go _needed (Project cols child) =
        Project cols (go (Just (S.fromList cols)) child)
    go needed (Exclude dropped child) =
        let child' = go (fmap (`S.difference` S.fromList dropped) needed) child
            dropped' = case inferOutputColumns child' of
                Just avail -> filter (`elem` avail) dropped
                Nothing -> case needed of
                    Just _ -> []
                    Nothing -> dropped
         in if null dropped' then child' else Exclude dropped' child'
    go needed (Join jt ks left right) =
        let leftNeeded = case inferOutputColumns left of
                Just _ -> fmap (S.union (S.fromList (map fst ks))) needed
                Nothing -> Nothing
            rightNeeded = case inferOutputColumns right of
                Just _ -> fmap (S.union (S.fromList (map snd ks))) needed
                Nothing -> Nothing
         in Join jt ks (go leftNeeded left) (go rightNeeded right)
    go needed (Aggregate keys aggs child) =
        let aggCols =
                fmap (S.union (S.fromList (keys <> concatMap (someExprCols . snd) aggs))) needed
         in Aggregate keys aggs (go aggCols child)
    go needed (Window outCol wf spec child) =
        case needed of
            Nothing -> Window outCol wf spec (go Nothing child)
            Just cols
                | outCol `S.notMember` cols -> go needed child
                | otherwise ->
                    let extra =
                            S.fromList
                                ( wsPartitionBy spec
                                    <> concatMap sortOrderColumns (wsOrderBy spec)
                                    <> windowFuncCols wf
                                )
                     in Window
                            outCol
                            wf
                            spec
                            (go (Just (S.union (S.delete outCol cols) extra)) child)
    go needed (Qualify p child) =
        Qualify p (go (fmap (S.union (S.fromList (E.getColumns p))) needed) child)
    go needed (Distinct child) = Distinct (go needed child)
    go needed (Unnest outCol expr child) =
        let childNeeded =
                fmap
                    (\cols -> S.union (S.delete outCol cols) (S.fromList (someListExprCols expr)))
                    needed
         in Unnest outCol expr (go childNeeded child)
    go needed (SetOp kind l r) = SetOp kind (go needed l) (go needed r)
    go needed (Sort ords child) =
        Sort
            ords
            (go (fmap (S.union (S.fromList (concatMap sortOrderColumns ords))) needed) child)
    go needed (Limit n child) = Limit n (go needed child)
    go needed (Rename pairs child) =
        let activePairs = case needed of
                Nothing -> pairs
                Just cols -> filter (\(_, new) -> new `S.member` cols) pairs
            back c = maybe c fst (L.find ((== c) . snd) activePairs)
            child' = go (fmap (S.map back) needed) child
            pairs' = case inferOutputColumns child' of
                Just avail -> filter (\(old, _) -> old `elem` avail) activePairs
                Nothing -> activePairs
         in if null pairs' then child' else Rename pairs' child'
    go needed (Offset n child) = Offset n (go needed child)
    go needed (StreamApply lbl eff f child) =
        StreamApply lbl eff f (go (throughEffect eff needed) child)
    go needed (CollectApply lbl eff f child) =
        CollectApply lbl eff f (go (throughEffect eff needed) child)
    go _needed (CollectCombine lbl f l r) = CollectCombine lbl f (go Nothing l) (go Nothing r)
    go needed (Scan ds mProj mSchema) =
        case needed of
            Nothing -> Scan ds mProj mSchema
            Just cols ->
                let pruneList orig =
                        let pruned = filter (`S.member` cols) orig
                         in if null pruned && not (null orig)
                                then take 1 orig
                                else pruned
                    mProj' = case mProj of
                        Just orig -> Just (pruneList orig)
                        Nothing -> case mSchema of
                            Just (Schema orig) -> Just (pruneList (M.keys orig))
                            Nothing ->
                                if S.null cols
                                    then Nothing
                                    else Just (S.toList cols)
                    mSchema' =
                        fmap
                            ( \(Schema orig) ->
                                let pruned = M.filterWithKey (\k _ -> k `S.member` cols) orig
                                    -- Keep >=1 col for valid CTEs / row counts.
                                    finalMap =
                                        if M.null pruned && not (M.null orig)
                                            then M.fromList (take 1 (M.toList orig))
                                            else pruned
                                 in Schema finalMap
                            )
                            mSchema
                 in Scan ds mProj' mSchema'
    go _ (SourceDF df) = SourceDF df

-- | Columns needed below a generic node, given those needed above it.
throughEffect :: ColumnEffect -> Maybe (S.Set T.Text) -> Maybe (S.Set T.Text)
throughEffect eff needed = do
    rs <- effectReads eff
    above <- needed
    pure
        ((above `S.difference` S.fromList (effectWrites eff)) `S.union` S.fromList rs)

-- | Lower the optimised logical plan to a physical plan.
toPhysical :: Int -> LogicalPlan -> PhysicalPlan
-- A Filter directly on a Scan is folded into the scan's pushdown predicate.
toPhysical batchSz (Filter p (Scan (CsvSource path sep reader) mProj mSchema)) =
    PhysicalScan
        (CsvSource path sep reader)
        (ScanConfig batchSz sep mProj mSchema (Just p))
toPhysical batchSz (Scan (CsvSource path sep reader) mProj mSchema) =
    PhysicalScan
        (CsvSource path sep reader)
        (ScanConfig batchSz sep mProj mSchema Nothing)
toPhysical batchSz (Filter p (Scan (CsvSourceStreaming path sep reader) mProj mSchema)) =
    PhysicalScan
        (CsvSourceStreaming path sep reader)
        (ScanConfig batchSz sep mProj mSchema (Just p))
toPhysical batchSz (Scan (CsvSourceStreaming path sep reader) mProj mSchema) =
    PhysicalScan
        (CsvSourceStreaming path sep reader)
        (ScanConfig batchSz sep mProj mSchema Nothing)
toPhysical batchSz (Filter p (Scan (CsvSourceStreamingBytes path sep reader) mProj mSchema)) =
    PhysicalScan
        (CsvSourceStreamingBytes path sep reader)
        (ScanConfig batchSz sep mProj mSchema (Just p))
toPhysical batchSz (Scan (CsvSourceStreamingBytes path sep reader) mProj mSchema) =
    PhysicalScan
        (CsvSourceStreamingBytes path sep reader)
        (ScanConfig batchSz sep mProj mSchema Nothing)
toPhysical batchSz (Filter p (Scan (ParquetSource path) mProj mSchema)) =
    PhysicalScan
        (ParquetSource path)
        (ScanConfig batchSz ',' mProj mSchema (Just p))
toPhysical batchSz (Scan (ParquetSource path) mProj mSchema) =
    PhysicalScan
        (ParquetSource path)
        (ScanConfig batchSz ',' mProj mSchema Nothing)
toPhysical batchSz (Filter p (Scan (ParquetSourceWithMetadata path meta widen) mProj mSchema)) =
    PhysicalScan
        (ParquetSourceWithMetadata path meta widen)
        (ScanConfig batchSz ',' mProj mSchema (Just p))
toPhysical batchSz (Scan (ParquetSourceWithMetadata path meta widen) mProj mSchema) =
    PhysicalScan
        (ParquetSourceWithMetadata path meta widen)
        (ScanConfig batchSz ',' mProj mSchema Nothing)
toPhysical batchSz (Filter p (Scan (ParquetSourceStreaming path mMeta widen) mProj mSchema)) =
    PhysicalScan
        (ParquetSourceStreaming path mMeta widen)
        (ScanConfig batchSz ',' mProj mSchema (Just p))
toPhysical batchSz (Scan (ParquetSourceStreaming path mMeta widen) mProj mSchema) =
    PhysicalScan
        (ParquetSourceStreaming path mMeta widen)
        (ScanConfig batchSz ',' mProj mSchema Nothing)
toPhysical batchSz (Scan (TableSource tag ref) mProj mSchema) =
    PhysicalScan
        (TableSource tag ref)
        (ScanConfig batchSz ',' mProj mSchema Nothing)
toPhysical batchSz (Limit n (Offset off (Sort ords child))) =
    PhysicalTopK off n ords (toPhysical batchSz child)
toPhysical batchSz (Limit n (Sort ords child)) =
    PhysicalTopK 0 n ords (toPhysical batchSz child)
toPhysical batchSz (Project cols child) =
    PhysicalProject cols (toPhysical batchSz child)
toPhysical batchSz (Exclude cols child) =
    PhysicalExclude cols (toPhysical batchSz child)
toPhysical batchSz (Filter p child) =
    PhysicalFilter p (toPhysical batchSz child)
toPhysical batchSz (Derive name expr child) =
    PhysicalDerive name expr (toPhysical batchSz child)
toPhysical batchSz (Join jt ks left right) =
    PhysicalHashJoin jt ks (toPhysical batchSz left) (toPhysical batchSz right)
toPhysical batchSz (Aggregate keys aggs child) =
    PhysicalHashAggregate keys aggs (toPhysical batchSz child)
toPhysical batchSz (Window outCol wf spec child) =
    PhysicalWindow outCol wf spec (toPhysical batchSz child)
toPhysical batchSz (Qualify p child) =
    PhysicalQualify p (toPhysical batchSz child)
toPhysical batchSz (Distinct child) =
    PhysicalDistinct (toPhysical batchSz child)
toPhysical batchSz (Unnest outCol expr child) =
    PhysicalUnnest outCol expr (toPhysical batchSz child)
toPhysical batchSz (SetOp kind l r) =
    PhysicalSetOp kind (toPhysical batchSz l) (toPhysical batchSz r)
toPhysical batchSz (Sort ords child) =
    PhysicalSort ords (toPhysical batchSz child)
toPhysical batchSz (Limit n child) =
    PhysicalLimit n (toPhysical batchSz child)
toPhysical batchSz (Rename pairs child) =
    PhysicalRename pairs (toPhysical batchSz child)
toPhysical batchSz (Offset n child) = PhysicalOffset n (toPhysical batchSz child)
toPhysical batchSz (StreamApply lbl _ f child) =
    PhysicalStreamApply lbl f (toPhysical batchSz child)
toPhysical batchSz (CollectApply lbl _ f child) =
    PhysicalCollectApply lbl f (toPhysical batchSz child)
toPhysical batchSz (CollectCombine lbl f l r) =
    PhysicalCollectCombine lbl f (toPhysical batchSz l) (toPhysical batchSz r)
toPhysical batchSz (SourceDF df) = PhysicalSourceDF batchSz df
