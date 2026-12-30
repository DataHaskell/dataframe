{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Automatic OpRef-driven boundary splitter, explain/policy inspector, and
module DataFrame.Sql.Pushdown (
    -- * Placement, Cut-Set IR & Explanation
    Placement (..),
    remoteOn,
    PlacedPlan (..),
    PushdownPolicy (..),
    CutEdgeInfo (..),
    HybridExplanation (..),
    placementOf,
    annotatePlacement,
    explainHybrid,
    countCutEdges,
    collectFetchQueries,
    collectCutEdges,

    -- * Backend Registry & Hybrid Configuration
    BackendKey (..),
    SomeBackend (..),
    fromSomeBackend,
    BackendRegistry,
    emptyRegistry,
    registerBackend,
    registerDialect,
    lookupBackend,
    lookupDialect,
    lookupBackendEntry,
    HybridConfig (..),
    defaultHybridConfig,

    -- * Single-backend convenience API (no BackendKey / Registry boilerplate)
    table,
    tableWithSchema,
    tableTyped,
    runSql,
    runSqlWith,
    runSqlTyped,
    runSqlTypedWith,

    -- * Hybrid Execution
    executeHybrid,
    executeHybridWith,
    executeHybridTyped,
    executeHybridTypedWith,
    placedToPhysical,
    foldHybridBatches,
) where

import Control.Concurrent (
    forkFinally,
    killThread,
    newEmptyMVar,
    putMVar,
    readMVar,
 )
import Control.Concurrent.STM (
    STM,
    atomically,
    newTVarIO,
    readTVar,
    writeTVar,
 )
import Control.Concurrent.STM.TBQueue (
    TBQueue,
    newTBQueueIO,
    readTBQueue,
    tryReadTBQueue,
    writeTBQueue,
 )
import Control.Exception (SomeException, throwIO)
import Control.Monad (unless, void)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (isNothing)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Typeable (Typeable)

import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import DataFrame.Lazy.Internal.DataFrame (LazyDataFrame (..))
import qualified DataFrame.Lazy.Internal.DataFrame as L
import qualified DataFrame.Lazy.Internal.Executor as Exec
import DataFrame.Lazy.Internal.LogicalPlan (
    BackendKey (..),
    ColumnEffect,
    DataSource (..),
    FrameFn,
    FrameFn2,
    LogicalPlan (..),
    SetOpKind,
    SomeBackend (..),
    SomeListExpr (..),
    SqlTableRef (..),
    WindowFunc (..),
    WindowSpec (..),
    fromSomeBackend,
 )
import qualified DataFrame.Lazy.Internal.Optimizer as Opt
import DataFrame.Lazy.Internal.PhysicalPlan (
    PhysicalPlan (..),
    ScanConfig (..),
    StreamSource (..),
 )
import DataFrame.Operations.Join (JoinType (..))
import DataFrame.Operations.Permutation (SortOrder (..))
import DataFrame.Schema (RuntimeSchema, Schema (..))
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Lazy (TypedLazyDataFrame, unTypedLazy)
import qualified DataFrame.Typed.Lazy as TL
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Sql.Compiler (
    DialectId (..),
    UnpushableReason (..),
    compileExpr,
    compilePlan,
    compileSortOrder,
    compileTypedExpr,
    compileWindowFunc,
    compileWindowSpec,
    dialectRequiresSchemaForExclude,
    dialectRequiresSchemaForNonUsingJoin,
    dialectRequiresSchemaForOverwrite,
    dialectRequiresSchemaForRename,
    dialectSupportsFullOuterJoin,
    dialectSupportsUnnest,
 )
import DataFrame.Sql.Internal.Backend (
    SomeConnection (..),
    SqlBackend (..),
    forQueryBatches,
    queryWith,
 )
import DataFrame.Sql.Query (SqlQuery)

-- * Placement, Cut-Set IR & Explanation

-- | Where a plan node executes.
data Placement
    = Remote !SomeBackend
    | Local
    deriving (Eq, Ord, Show)

-- | Construct a 'Remote' placement from any typed 'BackendKey'.
remoteOn :: (BackendKey b) => b -> Placement
remoteOn = Remote . toSomeBackend

-- | Execution policy controlling whether local fallback across cut edges is.
data PushdownPolicy
    = AllowHybrid
    | RequireFullPushdown
    deriving (Eq, Show)

-- | Diagnostic information for a single 'FetchADBC' cut edge.
data CutEdgeInfo = CutEdgeInfo
    { cutBackend :: !SomeBackend
    , cutDialect :: !DialectId
    , cutReason :: !UnpushableReason
    , cutQuery :: !SqlQuery
    }
    deriving (Eq, Show)

-- | Structured explanation of how a 'LazyDataFrame' will be split and executed.
data HybridExplanation = HybridExplanation
    { hePlacement :: !Placement
    , heCutEdges :: ![CutEdgeInfo]
    , heRemoteQuery :: !(Maybe SqlQuery)
    , hePlacedPlan :: !PlacedPlan
    }
    deriving (Show)

-- | A 'LogicalPlan' annotated with 'Placement' and explicit 'FetchADBC' cut.
data PlacedPlan
    = PScan !Placement !DataSource !(Maybe [Text]) !(Maybe Schema)
    | PSourceDF !D.DataFrame
    | PProject !Placement ![Text] !PlacedPlan
    | PExclude !Placement ![Text] !PlacedPlan
    | PFilter !Placement !(E.Expr Bool) !PlacedPlan
    | PDerive !Placement !Text !E.SomeExpr !PlacedPlan
    | PRename !Placement ![(Text, Text)] !PlacedPlan
    | PAggregate !Placement ![Text] ![(Text, E.SomeExpr)] !PlacedPlan
    | PWindow !Placement !Text !WindowFunc !WindowSpec !PlacedPlan
    | PQualify !Placement !(E.Expr Bool) !PlacedPlan
    | PDistinct !Placement !PlacedPlan
    | PUnnest !Placement !Text !SomeListExpr !PlacedPlan
    | PJoin !Placement !JoinType ![(Text, Text)] !PlacedPlan !PlacedPlan
    | PSetOp !Placement !SetOpKind !PlacedPlan !PlacedPlan
    | PSort !Placement ![SortOrder] !PlacedPlan
    | PLimit !Placement !Int !PlacedPlan
    | POffset !Placement !Int !PlacedPlan
    | PStreamApply !Text !ColumnEffect !FrameFn !PlacedPlan
    | PCollectApply !Text !ColumnEffect !FrameFn !PlacedPlan
    | PCollectCombine !Text !FrameFn2 !PlacedPlan !PlacedPlan
    | -- | Minimal cut edge: run remote SQL and stream Arrow batches locally.
      FetchADBC !SomeBackend !DialectId !LogicalPlan !SqlQuery !UnpushableReason
    deriving (Show)

-- | Extract the 'Placement' of a 'PlacedPlan' root.
placementOf :: PlacedPlan -> Placement
placementOf pp = case pp of
    PScan p _ _ _ -> p
    PSourceDF _ -> Local
    PProject p _ _ -> p
    PExclude p _ _ -> p
    PFilter p _ _ -> p
    PDerive p _ _ _ -> p
    PRename p _ _ -> p
    PAggregate p _ _ _ -> p
    PWindow p _ _ _ _ -> p
    PQualify p _ _ -> p
    PDistinct p _ -> p
    PUnnest p _ _ _ -> p
    PJoin p _ _ _ _ -> p
    PSetOp p _ _ _ -> p
    PSort p _ _ -> p
    PLimit p _ _ -> p
    POffset p _ _ -> p
    PStreamApply{} -> Local
    PCollectApply{} -> Local
    PCollectCombine{} -> Local
    FetchADBC{} -> Local

-- | Linear O(D) bottom-up placement labeling and minimal cut-edge insertion,
annotatePlacement :: BackendRegistry -> LogicalPlan -> PlacedPlan
annotatePlacement reg = fst . go
  where
    go :: LogicalPlan -> (PlacedPlan, Maybe [Text])
    go plan = case plan of
        Scan ds@(TableSource sb _) mProj mSchema ->
            let cols = case mProj of
                    Just cs | not (null cs) -> Just cs
                    _ -> case mSchema of
                        Just s ->
                            let ks = M.keys (elements s)
                             in if null ks then Nothing else Just ks
                        Nothing -> Nothing
             in case lookupDialect sb reg of
                    Just _ -> (PScan (Remote sb) ds mProj mSchema, cols)
                    Nothing -> (PScan Local ds mProj mSchema, cols)
        Scan ds mProj mSchema ->
            let cols = case mProj of
                    Just cs | not (null cs) -> Just cs
                    _ -> case mSchema of
                        Just s ->
                            let ks = M.keys (elements s)
                             in if null ks then Nothing else Just ks
                        Nothing -> Nothing
             in (PScan Local ds mProj mSchema, cols)
        SourceDF df ->
            (PSourceDF df, Just (D.columnNames df))
        Project cols child ->
            let (c', cCols) = go child
                outCols = if null cols then cCols else Just cols
             in case placementOf c' of
                    Remote tag -> (PProject (Remote tag) cols c', outCols)
                    Local -> (PProject Local cols c', outCols)
        Exclude dropped child ->
            let (c', cCols) = go child
                outCols = fmap (filter (`notElem` dropped)) cCols
                check d
                    | null dropped = Right ()
                    | dialectRequiresSchemaForExclude d =
                        case outCols of
                            Just cs | not (null cs) -> Right ()
                            _ ->
                                Left
                                    ( UnpushableNode
                                        ("Exclude requires known non-empty schema on " <> T.pack (show d))
                                    )
                    | otherwise = Right ()
             in (placeUnary child c' check (`PExclude` dropped), outCols)
        Filter predExpr child ->
            let (c', cCols) = go child
             in ( placeUnary
                    child
                    c'
                    (\d -> void (compileTypedExpr d predExpr))
                    (`PFilter` predExpr)
                , cCols
                )
        Derive name expr child ->
            let (c', cCols) = go child
                isOverwrite = maybe False (name `elem`) cCols
                outCols = fmap (\cs -> if name `elem` cs then cs else cs ++ [name]) cCols
                check d = do
                    void (compileExpr d expr)
                    if isOverwrite && dialectRequiresSchemaForOverwrite d && isNothing cCols
                        then
                            Left
                                (UnpushableNode ("Overwrite Derive requires known schema on " <> T.pack (show d)))
                        else Right ()
             in (placeUnary child c' check (\p ch -> PDerive p name expr ch), outCols)
        Rename pairs child ->
            let (c', cCols) = go child
                renameOne c = maybe c snd (L.find ((== c) . fst) pairs)
                outCols = fmap (map renameOne) cCols
                check d
                    | null pairs = Right ()
                    | dialectRequiresSchemaForRename d && isNothing cCols =
                        Left (UnpushableNode ("Rename requires known schema on " <> T.pack (show d)))
                    | otherwise = Right ()
             in (placeUnary child c' check (`PRename` pairs), outCols)
        Aggregate keys aggs child ->
            let (c', _) = go child
                outCols = Just (keys ++ map fst aggs)
             in ( placeUnary
                    child
                    c'
                    (\d -> mapM_ (compileExpr d . snd) aggs)
                    (\p ch -> PAggregate p keys aggs ch)
                , outCols
                )
        Window outCol wf spec child ->
            let (c', cCols) = go child
                isOverwrite = maybe False (outCol `elem`) cCols
                outCols = fmap (\cs -> if outCol `elem` cs then cs else cs ++ [outCol]) cCols
                check d = do
                    void (compileWindowFunc d wf >> compileWindowSpec d spec)
                    if isOverwrite && dialectRequiresSchemaForOverwrite d && isNothing cCols
                        then
                            Left
                                (UnpushableNode ("Overwrite Window requires known schema on " <> T.pack (show d)))
                        else Right ()
             in (placeUnary child c' check (\p ch -> PWindow p outCol wf spec ch), outCols)
        Qualify predExpr child ->
            let (c', cCols) = go child
             in ( placeUnary
                    child
                    c'
                    (\d -> void (compileTypedExpr d predExpr))
                    (`PQualify` predExpr)
                , cCols
                )
        Distinct child ->
            let (c', cCols) = go child
             in case placementOf c' of
                    Remote tag -> (PDistinct (Remote tag) c', cCols)
                    Local -> (PDistinct Local c', cCols)
        Unnest outCol arrExpr@(SomeListExpr e) child ->
            let (c', cCols) = go child
                isOverwrite = maybe False (outCol `elem`) cCols
                outCols = fmap (\cs -> if outCol `elem` cs then cs else cs ++ [outCol]) cCols
                check d = do
                    unless (dialectSupportsUnnest d) (Left (UnpushableOp "unnest" d))
                    void (compileTypedExpr d e)
                    if isOverwrite && dialectRequiresSchemaForExclude d && isNothing cCols
                        then
                            Left
                                (UnpushableNode ("Overwrite Unnest requires known schema on " <> T.pack (show d)))
                        else Right ()
             in (placeUnary child c' check (\p ch -> PUnnest p outCol arrExpr ch), outCols)
        Sort ords child ->
            let (c', cCols) = go child
             in ( placeUnary child c' (\d -> mapM_ (compileSortOrder d) ords) (`PSort` ords)
                , cCols
                )
        Limit n child ->
            let (c', cCols) = go child
             in case placementOf c' of
                    Remote tag -> (PLimit (Remote tag) n c', cCols)
                    Local -> (PLimit Local n c', cCols)
        Offset n child ->
            let (c', cCols) = go child
             in case placementOf c' of
                    Remote tag -> (POffset (Remote tag) n c', cCols)
                    Local -> (POffset Local n c', cCols)
        Join jt ks l r ->
            let (l', lCols) = go l
                (r', rCols) = go r
                rKeys = map snd ks
                outCols = do
                    lc <- lCols
                    rc <- rCols
                    let rNonKeys = filter (`notElem` rKeys) rc
                        renamedR = [if c `elem` lc then c <> "_right" else c | c <- rNonKeys]
                    pure (lc ++ renamedR)
                needsNonUsing = not (all (uncurry (==)) ks && not (null ks))
                isFullOuter = case jt of FULL_OUTER -> True; _ -> False
                checkJoin d
                    | isFullOuter && not (dialectSupportsFullOuterJoin d) =
                        Left
                            (UnpushableNode ("FULL OUTER JOIN is not supported on " <> T.pack (show d)))
                    | dialectRequiresSchemaForNonUsingJoin d
                        && (needsNonUsing || d == DialectTSQL)
                        && isNothing rCols =
                        Left
                            ( UnpushableNode
                                ("Join without USING requires known right schema on " <> T.pack (show d))
                            )
                    | otherwise = Right ()
             in (placeBinary l l' r r' checkJoin (\p lc rc -> PJoin p jt ks lc rc), outCols)
        SetOp kind l r ->
            let (l', lCols) = go l
                (r', _) = go r
             in (placeBinary l l' r r' (const (Right ())) (`PSetOp` kind), lCols)
        StreamApply lbl eff f child ->
            let (c', _) = go child
             in ( PStreamApply
                    lbl
                    eff
                    f
                    (pullIfRemote reg (UnpushableNode ("StreamApply:" <> lbl)) child c')
                , Nothing
                )
        CollectApply lbl eff f child ->
            let (c', _) = go child
             in ( PCollectApply
                    lbl
                    eff
                    f
                    (pullIfRemote reg (UnpushableNode ("CollectApply:" <> lbl)) child c')
                , Nothing
                )
        CollectCombine lbl f l r ->
            let (l', _) = go l
                (r', _) = go r
                reason = UnpushableNode ("CollectCombine:" <> lbl)
             in ( PCollectCombine
                    lbl
                    f
                    (pullIfRemote reg reason l l')
                    (pullIfRemote reg reason r r')
                , Nothing
                )

    placeUnary child c' checkPush mkNode =
        case placementOf c' of
            Remote sb
                | Just d <- lookupDialect sb reg ->
                    case checkPush d of
                        Right () -> mkNode (Remote sb) c'
                        Left reason -> mkNode Local (pullIfRemote reg reason child c')
            _ -> mkNode Local c'

    placeBinary l l' r r' checkBin mkNode =
        case (placementOf l', placementOf r') of
            (Remote b1, Remote b2)
                | b1 == b2
                , Just d <- lookupDialect b1 reg ->
                    case checkBin d of
                        Right () -> mkNode (Remote b1) l' r'
                        Left reason ->
                            mkNode Local (pullIfRemote reg reason l l') (pullIfRemote reg reason r r')
                | otherwise ->
                    let reason = MixedBackends b1 b2
                     in mkNode Local (pullIfRemote reg reason l l') (pullIfRemote reg reason r r')
            (Remote _, Local) ->
                let reason = UnpushableSource "local right input"
                 in mkNode Local (pullIfRemote reg reason l l') r'
            (Local, Remote _) ->
                let reason = UnpushableSource "local left input"
                 in mkNode Local l' (pullIfRemote reg reason r r')
            (Local, Local) ->
                mkNode Local l' r'

pullIfRemote ::
    BackendRegistry -> UnpushableReason -> LogicalPlan -> PlacedPlan -> PlacedPlan
pullIfRemote reg reason origSubplan placed = case placementOf placed of
    Remote sb
        | Just d <- lookupDialect sb reg ->
            case compilePlan d origSubplan of
                Right sqlQ -> FetchADBC sb d origSubplan sqlQ reason
                Left err ->
                    error $
                        "DataFrame.Sql.Pushdown.pullIfRemote: internal error compiling Remote subplan: "
                            ++ show err
    _ -> placed

-- | Optimize a 'LazyDataFrame' logically, annotate placement using.
explainHybrid :: BackendRegistry -> LazyDataFrame -> HybridExplanation
explainHybrid reg ldf =
    let optPlan = Opt.optimizeLogical (plan ldf)
        placed = annotatePlacement reg optPlan
        mRemoteQ = case placementOf placed of
            Remote sb
                | Just d <- lookupDialect sb reg ->
                    either (const Nothing) Just (compilePlan d optPlan)
            _ -> Nothing
     in HybridExplanation
            { hePlacement = placementOf placed
            , heCutEdges = collectCutEdges placed
            , heRemoteQuery = mRemoteQ
            , hePlacedPlan = placed
            }

-- | Count the number of 'FetchADBC' cut edges in a 'PlacedPlan'.
countCutEdges :: PlacedPlan -> Int
countCutEdges = length . collectCutEdges

-- | Collect all @(SomeBackend, SqlQuery)@ cut edges in deterministic order.
collectFetchQueries :: PlacedPlan -> [(SomeBackend, SqlQuery)]
collectFetchQueries pp = [(cutBackend c, cutQuery c) | c <- collectCutEdges pp]

-- | Collect all 'CutEdgeInfo' entries in deterministic order.
collectCutEdges :: PlacedPlan -> [CutEdgeInfo]
collectCutEdges pp = case pp of
    FetchADBC sb d _ q reason -> [CutEdgeInfo sb d reason q]
    PScan{} -> []
    PSourceDF{} -> []
    PProject _ _ c -> collectCutEdges c
    PExclude _ _ c -> collectCutEdges c
    PFilter _ _ c -> collectCutEdges c
    PDerive _ _ _ c -> collectCutEdges c
    PRename _ _ c -> collectCutEdges c
    PAggregate _ _ _ c -> collectCutEdges c
    PWindow _ _ _ _ c -> collectCutEdges c
    PQualify _ _ c -> collectCutEdges c
    PDistinct _ c -> collectCutEdges c
    PUnnest _ _ _ c -> collectCutEdges c
    PSort _ _ c -> collectCutEdges c
    PLimit _ _ c -> collectCutEdges c
    POffset _ _ c -> collectCutEdges c
    PStreamApply _ _ _ c -> collectCutEdges c
    PCollectApply _ _ _ c -> collectCutEdges c
    PJoin _ _ _ l r -> collectCutEdges l ++ collectCutEdges r
    PSetOp _ _ l r -> collectCutEdges l ++ collectCutEdges r
    PCollectCombine _ _ l r -> collectCutEdges l ++ collectCutEdges r

-- * Backend Registry & Hybrid Execution

-- | Registry mapping typed 'BackendKey' identifiers to their SQL 'DialectId'
newtype BackendRegistry = BackendRegistry
    { unBackendRegistry :: M.Map SomeBackend (DialectId, Maybe SomeConnection)
    }

emptyRegistry :: BackendRegistry
emptyRegistry = BackendRegistry M.empty

-- | Register a typed 'BackendKey' with its 'DialectId' and live 'SqlBackend'.
registerBackend ::
    (BackendKey b, SqlBackend conn, Typeable conn) =>
    b -> DialectId -> conn -> BackendRegistry -> BackendRegistry
registerBackend b d conn (BackendRegistry m) =
    BackendRegistry (M.insert (toSomeBackend b) (d, Just (SomeConnection conn)) m)

-- | Register a typed 'BackendKey' with its 'DialectId' for pure offline
registerDialect ::
    (BackendKey b) =>
    b -> DialectId -> BackendRegistry -> BackendRegistry
registerDialect b d (BackendRegistry m) =
    BackendRegistry (M.insert (toSomeBackend b) (d, Nothing) m)

-- | Look up the live connection registered for a typed 'BackendKey'.
lookupBackend :: (BackendKey b) => b -> BackendRegistry -> Maybe SomeConnection
lookupBackend b (BackendRegistry m) = M.lookup (toSomeBackend b) m >>= snd

-- | Look up the 'DialectId' registered for a typed 'BackendKey'.
lookupDialect :: (BackendKey b) => b -> BackendRegistry -> Maybe DialectId
lookupDialect b (BackendRegistry m) = fst <$> M.lookup (toSomeBackend b) m

-- | Look up both 'DialectId' and optional live connection for a typed.
lookupBackendEntry ::
    (BackendKey b) =>
    b -> BackendRegistry -> Maybe (DialectId, Maybe SomeConnection)
lookupBackendEntry b (BackendRegistry m) = M.lookup (toSomeBackend b) m

-- | Configuration for hybrid execution (NFR-1.2: default 64K rows/batch).
data HybridConfig = HybridConfig
    { hcBatchSize :: !Int
    , hcQueueBound :: !Int
    , hcPolicy :: !PushdownPolicy
    }
    deriving (Eq, Show)

defaultHybridConfig :: HybridConfig
defaultHybridConfig =
    HybridConfig
        { hcBatchSize = 65_536
        , hcQueueBound = 2
        , hcPolicy = AllowHybrid
        }

-- * Single-Backend Convenience API

-- | Scan a remote SQL table without defining a 'BackendKey' or 'Schema'.
table :: SqlTableRef -> LazyDataFrame
table = L.scanTable ()

-- | Like 'table', supplying an explicit 'Schema' (needed on dialects without
tableWithSchema :: SqlTableRef -> Schema -> LazyDataFrame
tableWithSchema ref schema = L.withScanSchema schema (L.scanTable () ref)

-- | Typed variant of 'table'; the schema is derived automatically from @cols@.
tableTyped ::
    forall cols. (RuntimeSchema cols) => SqlTableRef -> TypedLazyDataFrame cols
tableTyped = TL.scanTable @cols ()

-- | Execute a single-backend 'LazyDataFrame' directly on a connection,
runSql ::
    (SqlBackend conn, Typeable conn) =>
    DialectId -> conn -> LazyDataFrame -> IO D.DataFrame
runSql = runSqlWith defaultHybridConfig

-- | Like 'runSql', with an explicit 'HybridConfig' (e.g.
runSqlWith ::
    (SqlBackend conn, Typeable conn) =>
    HybridConfig -> DialectId -> conn -> LazyDataFrame -> IO D.DataFrame
runSqlWith cfg dialect conn ldf = do
    reg <- singleBackendRegistry dialect conn (plan ldf)
    executeHybridWith cfg reg ldf

-- | Typed variant of 'runSql'.
runSqlTyped ::
    forall cols conn.
    (KnownSchema cols, SqlBackend conn, Typeable conn) =>
    DialectId -> conn -> TypedLazyDataFrame cols -> IO (TypedDataFrame cols)
runSqlTyped = runSqlTypedWith defaultHybridConfig

-- | Like 'runSqlTyped', with an explicit 'HybridConfig'.
runSqlTypedWith ::
    forall cols conn.
    (KnownSchema cols, SqlBackend conn, Typeable conn) =>
    HybridConfig ->
    DialectId ->
    conn ->
    TypedLazyDataFrame cols ->
    IO (TypedDataFrame cols)
runSqlTypedWith cfg dialect conn tld =
    runSqlWith cfg dialect conn (unTypedLazy tld) >>= DT.freezeOrThrow @cols

singleBackendRegistry ::
    (SqlBackend conn, Typeable conn) =>
    DialectId -> conn -> LogicalPlan -> IO BackendRegistry
singleBackendRegistry dialect conn lp = case L.nub (collectPlanBackends lp) of
    [] -> pure (registerBackend () dialect conn emptyRegistry)
    [sb] -> pure (registerBackend sb dialect conn emptyRegistry)
    sbs ->
        fail $
            "DataFrame.Sql.Pushdown.runSql: plan references multiple distinct backends ("
                ++ show sbs
                ++ "); use executeHybrid with an explicit BackendRegistry."

collectPlanBackends :: LogicalPlan -> [SomeBackend]
collectPlanBackends lp = case lp of
    Scan (TableSource sb _) _ _ -> [sb]
    Scan{} -> []
    SourceDF _ -> []
    Project _ c -> collectPlanBackends c
    Exclude _ c -> collectPlanBackends c
    Filter _ c -> collectPlanBackends c
    Derive _ _ c -> collectPlanBackends c
    Join _ _ l r -> collectPlanBackends l ++ collectPlanBackends r
    Aggregate _ _ c -> collectPlanBackends c
    Window _ _ _ c -> collectPlanBackends c
    Qualify _ c -> collectPlanBackends c
    Distinct c -> collectPlanBackends c
    Unnest _ _ c -> collectPlanBackends c
    SetOp _ l r -> collectPlanBackends l ++ collectPlanBackends r
    Sort _ c -> collectPlanBackends c
    Limit _ c -> collectPlanBackends c
    Rename _ c -> collectPlanBackends c
    Offset _ c -> collectPlanBackends c
    StreamApply _ _ _ c -> collectPlanBackends c
    CollectApply _ _ _ c -> collectPlanBackends c
    CollectCombine _ _ l r -> collectPlanBackends l ++ collectPlanBackends r

-- | Execute a 'LazyDataFrame' with logical optimization, automatic SQL.
executeHybrid :: BackendRegistry -> LazyDataFrame -> IO D.DataFrame
executeHybrid = executeHybridWith defaultHybridConfig

-- | Like 'executeHybrid', with explicit 'HybridConfig'.
executeHybridWith ::
    HybridConfig -> BackendRegistry -> LazyDataFrame -> IO D.DataFrame
executeHybridWith cfg reg ldf = do
    let optPlan = Opt.optimizeLogical (plan ldf)
        placed = annotatePlacement reg optPlan
    enforcePolicy (hcPolicy cfg) placed
    validateLiveBackends reg optPlan
    case placementOf placed of
        Remote sb -> do
            (d, conn) <- requireBackend reg sb
            case compilePlan d optPlan of
                Right sqlQ -> queryWith conn sqlQ
                Left err ->
                    fail $
                        "DataFrame.Sql.Pushdown.executeHybridWith: failed to compile remote plan: "
                            ++ show err
        Local -> do
            let phys = placedToPhysical cfg reg placed
            Exec.execute phys

-- | Stream batches from a hybrid plan in bounded memory.
foldHybridBatches ::
    HybridConfig ->
    BackendRegistry ->
    LazyDataFrame ->
    b ->
    (b -> D.DataFrame -> IO b) ->
    IO b
foldHybridBatches cfg reg ldf seed step = do
    let optPlan = Opt.optimizeLogical (plan ldf)
        placed = annotatePlacement reg optPlan
    enforcePolicy (hcPolicy cfg) placed
    validateLiveBackends reg optPlan
    case placementOf placed of
        Remote sb -> do
            (d, conn) <- requireBackend reg sb
            case compilePlan d optPlan of
                Right sqlQ -> backendFoldBatches conn sqlQ seed step
                Left err ->
                    fail $
                        "DataFrame.Sql.Pushdown.foldHybridBatches: failed to compile remote plan: "
                            ++ show err
        Local -> do
            let phys = placedToPhysical cfg reg placed
            Exec.foldBatches step seed phys

enforcePolicy :: PushdownPolicy -> PlacedPlan -> IO ()
enforcePolicy AllowHybrid _ = pure ()
enforcePolicy RequireFullPushdown placed = case placementOf placed of
    Remote _ -> pure ()
    Local ->
        let cuts = collectCutEdges placed
         in fail $
                "DataFrame.Sql.Pushdown: RequireFullPushdown violated; plan fell back to Local execution with "
                    ++ show (length cuts)
                    ++ " cut edge(s): "
                    ++ show (map cutReason cuts)

-- | Execute a 'TypedLazyDataFrame' with automatic SQL pushdown and validate.
executeHybridTyped ::
    forall cols.
    (KnownSchema cols) =>
    BackendRegistry -> TypedLazyDataFrame cols -> IO (TypedDataFrame cols)
executeHybridTyped = executeHybridTypedWith defaultHybridConfig

-- | Like 'executeHybridTyped', with explicit 'HybridConfig'.
executeHybridTypedWith ::
    forall cols.
    (KnownSchema cols) =>
    HybridConfig ->
    BackendRegistry ->
    TypedLazyDataFrame cols ->
    IO (TypedDataFrame cols)
executeHybridTypedWith cfg reg tld =
    executeHybridWith cfg reg (unTypedLazy tld) >>= DT.freezeOrThrow @cols

validateLiveBackends :: BackendRegistry -> LogicalPlan -> IO ()
validateLiveBackends reg = go
  where
    go lp = case lp of
        Scan (TableSource sb _) _ _ -> void (requireBackend reg sb)
        Scan{} -> pure ()
        SourceDF{} -> pure ()
        Project _ c -> go c
        Exclude _ c -> go c
        Filter _ c -> go c
        Derive _ _ c -> go c
        Rename _ c -> go c
        Aggregate _ _ c -> go c
        Window _ _ _ c -> go c
        Qualify _ c -> go c
        Distinct c -> go c
        Unnest _ _ c -> go c
        Sort _ c -> go c
        Limit _ c -> go c
        Offset _ c -> go c
        StreamApply _ _ _ c -> go c
        CollectApply _ _ _ c -> go c
        Join _ _ l r -> go l >> go r
        SetOp _ l r -> go l >> go r
        CollectCombine _ _ l r -> go l >> go r

requireBackend ::
    BackendRegistry -> SomeBackend -> IO (DialectId, SomeConnection)
requireBackend reg sb = case lookupBackendEntry sb reg of
    Just (d, Just conn) -> pure (d, conn)
    Just (_, Nothing) ->
        fail $
            "DataFrame.Sql.Pushdown: backend "
                ++ show sb
                ++ " was registered with registerDialect only (no live connection)"
    Nothing ->
        fail $
            "DataFrame.Sql.Pushdown: no registered connection for backend "
                ++ show sb

-- | Lower a 'PlacedPlan'.
placedToPhysical ::
    HybridConfig -> BackendRegistry -> PlacedPlan -> PhysicalPlan
placedToPhysical cfg reg = go
  where
    bsz = hcBatchSize cfg
    go pp
        | Just localLP <- extractPureLocal pp = Opt.toPhysical bsz localLP
        | otherwise = case pp of
            FetchADBC sb _ _ sqlQ _ ->
                PhysicalStreamSource
                    (T.pack (show sb))
                    (StreamSource (openAdbcStream cfg reg sb sqlQ))
            PScan _ ds mProj mSchema ->
                PhysicalScan ds (ScanConfig bsz ',' mProj mSchema Nothing)
            PSourceDF df ->
                PhysicalSourceDF bsz df
            PProject _ cols c -> PhysicalProject cols (go c)
            PExclude _ cols c -> PhysicalExclude cols (go c)
            PFilter _ p c -> PhysicalFilter p (go c)
            PDerive _ nm e c -> PhysicalDerive nm e (go c)
            PRename _ pairs c -> PhysicalRename pairs (go c)
            PAggregate _ ks aggs c -> PhysicalHashAggregate ks aggs (go c)
            PWindow _ nm wf spec c -> PhysicalWindow nm wf spec (go c)
            PQualify _ p c -> PhysicalQualify p (go c)
            PDistinct _ c -> PhysicalDistinct (go c)
            PUnnest _ nm e c -> PhysicalUnnest nm e (go c)
            PJoin _ jt ks l r -> PhysicalHashJoin jt ks (go l) (go r)
            PSetOp _ kind l r -> PhysicalSetOp kind (go l) (go r)
            PLimit _ n (POffset _ off (PSort _ ords c)) -> PhysicalTopK off n ords (go c)
            PLimit _ n (PSort _ ords c) -> PhysicalTopK 0 n ords (go c)
            PSort _ ords c -> PhysicalSort ords (go c)
            PLimit _ n c -> PhysicalLimit n (go c)
            POffset _ n c -> PhysicalOffset n (go c)
            PStreamApply lbl _ f c -> PhysicalStreamApply lbl f (go c)
            PCollectApply lbl _ f c -> PhysicalCollectApply lbl f (go c)
            PCollectCombine lbl f l r -> PhysicalCollectCombine lbl f (go l) (go r)

extractPureLocal :: PlacedPlan -> Maybe LogicalPlan
extractPureLocal pp = case pp of
    FetchADBC{} -> Nothing
    PScan Local ds mProj mSchema -> Just (Scan ds mProj mSchema)
    PScan (Remote _) _ _ _ -> Nothing
    PSourceDF df -> Just (SourceDF df)
    PProject _ cols c -> Project cols <$> extractPureLocal c
    PExclude _ cols c -> Exclude cols <$> extractPureLocal c
    PFilter _ p c -> Filter p <$> extractPureLocal c
    PDerive _ nm e c -> Derive nm e <$> extractPureLocal c
    PRename _ pairs c -> Rename pairs <$> extractPureLocal c
    PAggregate _ ks aggs c -> Aggregate ks aggs <$> extractPureLocal c
    PWindow _ nm wf spec c -> Window nm wf spec <$> extractPureLocal c
    PQualify _ p c -> Qualify p <$> extractPureLocal c
    PDistinct _ c -> Distinct <$> extractPureLocal c
    PUnnest _ nm e c -> Unnest nm e <$> extractPureLocal c
    PJoin _ jt ks l r -> Join jt ks <$> extractPureLocal l <*> extractPureLocal r
    PSetOp _ kind l r -> SetOp kind <$> extractPureLocal l <*> extractPureLocal r
    PSort _ ords c -> Sort ords <$> extractPureLocal c
    PLimit _ n c -> Limit n <$> extractPureLocal c
    POffset _ n c -> Offset n <$> extractPureLocal c
    PStreamApply lbl eff f c -> StreamApply lbl eff f <$> extractPureLocal c
    PCollectApply lbl eff f c -> CollectApply lbl eff f <$> extractPureLocal c
    PCollectCombine lbl f l r -> CollectCombine lbl f <$> extractPureLocal l <*> extractPureLocal r

-- | Bounded-memory STM producer-consumer bridge for streaming ADBC batches.
openAdbcStream ::
    HybridConfig ->
    BackendRegistry ->
    SomeBackend ->
    SqlQuery ->
    IO (IO (Maybe D.DataFrame), IO ())
openAdbcStream cfg reg sb sqlQ = do
    (_, conn) <- requireBackend reg sb
    q <- newTBQueueIO (fromIntegral (max 1 (hcQueueBound cfg)))
    closedVar <- newTVarIO False
    errVar <- newTVarIO (Nothing :: Maybe SomeException)
    producerDone <- newEmptyMVar
    tid <-
        forkFinally
            ( forQueryBatches conn sqlQ $ \batch ->
                atomically $ do
                    closed <- readTVar closedVar
                    unless closed (writeTBQueue q (Right (Just batch)))
            )
            ( \res -> do
                atomically $ case res of
                    Left (err :: SomeException) -> do
                        closed <- readTVar closedVar
                        unless closed $ do
                            writeTVar errVar (Just err)
                            writeTVar closedVar True
                    Right () -> do
                        closed <- readTVar closedVar
                        unless closed (writeTBQueue q (Right Nothing))
                putMVar producerDone ()
            )
    let pull = do
            item <- atomically $ do
                mErr <- readTVar errVar
                case mErr of
                    Just err -> pure (Left err)
                    Nothing -> do
                        closed <- readTVar closedVar
                        if closed
                            then do
                                mItem <- tryReadTBQueue q
                                case mItem of
                                    Just (Right (Just df)) -> pure (Right (Just df))
                                    _ -> pure (Right Nothing)
                            else do
                                x <- readTBQueue q
                                case x of
                                    Right Nothing -> do
                                        writeTVar closedVar True
                                        pure (Right Nothing)
                                    Left err -> do
                                        writeTVar errVar (Just err)
                                        writeTVar closedVar True
                                        pure (Left err)
                                    Right (Just df) -> pure (Right (Just df))
            case item of
                Left err -> throwIO err
                Right mDf -> pure mDf
        closeFn = do
            atomically $ do
                writeTVar closedVar True
                drainQueue q
            killThread tid
            readMVar producerDone
    pure (pull, closeFn)

drainQueue :: TBQueue a -> STM ()
drainQueue q = do
    m <- tryReadTBQueue q
    case m of
        Nothing -> pure ()
        Just _ -> drainQueue q
