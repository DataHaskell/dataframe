{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Transactional warehouse materialization modes (views, CTAS, window
module DataFrame.Sql.Sink (
    -- * Materialization Modes, Smart Constructors & Options
    MaterializeMode (..),
    windowReplace,
    QueryComment (..),
    SinkOptions (..),
    defaultSinkOptions,
    MaterializeRequest (..),
    materializeRequest,
    MaterializeResult (..),

    -- * Query Comment Rendering
    renderQueryComment,
    attachQueryComment,

    -- * Pure SQL Generation (deterministic, parameterized)
    renderMaterializeSql,
    renderMaterializeSqlAt,
    renderCreateStageSql,
    renderDropStageSql,
    stageTableRef,

    -- * Live Execution
    materializePlan,
    materialize,
    materializeTyped,
    materializeWithIngest,
) where

import Control.Exception (SomeException, finally, onException, try)
import Control.Monad (void)
import Data.IORef (IORef, atomicModifyIORef', newIORef)
import qualified Data.List as L
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Clock (UTCTime, getCurrentTime)
import Data.Typeable (cast)
import System.IO.Unsafe (unsafePerformIO)

import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Lazy.Internal.DataFrame (LazyDataFrame (..))
import DataFrame.Lazy.Internal.LogicalPlan (
    BackendKey (..),
    SomeBackend,
    SqlTableRef (..),
    inferOutputColumns,
 )
import qualified DataFrame.Lazy.Internal.Optimizer as Opt
import DataFrame.Typed.Lazy (TypedLazyDataFrame, unTypedLazy)
import DataFrame.Typed.Schema (AllKnownSymbol, ColumnNames, symbolVals)

import qualified DataFrame.Sql.ADBC as ADBC
import DataFrame.Sql.Compiler (
    DialectId (..),
    SqlDialect,
    compilePlan,
    dialectQualifyTable,
    dialectQuoteIdent,
    inlineSqlParams,
 )
import qualified DataFrame.Sql.DuckDB as DuckDB
import DataFrame.Sql.Internal.Backend (SomeConnection (..), execWith)
import DataFrame.Sql.Pushdown (
    BackendRegistry,
    CutEdgeInfo (..),
    HybridConfig (..),
    Placement (..),
    annotatePlacement,
    collectCutEdges,
    defaultHybridConfig,
    foldHybridBatches,
    lookupBackendEntry,
    placementOf,
 )
import DataFrame.Sql.Query (
    SqlParam (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlParam (..),
 )

-- * Types

-- | Warehouse materialization strategy (FR-1.6).
data MaterializeMode
    = MaterializeView
    | MaterializeTableReplace
    | -- | Transactional window replace: @col >= start AND col < end@.
      MaterializeWindowReplace !Text !SqlParam !SqlParam
    | -- | Upsert via @MERGE INTO@ keyed on the given columns.
      MaterializeMerge ![Text]
    | -- | Slowly Changing Dimension Type 2: @(keys, validFromCol, validToCol)@.
      MaterializeScd2 ![Text] !Text !Text
    deriving (Eq, Show)

-- | Ergonomic smart constructor for 'MaterializeWindowReplace' accepting any
windowReplace :: (ToSqlParam a) => Text -> a -> a -> MaterializeMode
windowReplace col startVal endVal =
    MaterializeWindowReplace col (toSqlParam startVal) (toSqlParam endVal)

-- | Structured SQL query comment attached to every emitted statement
data QueryComment = QueryComment
    { qcNamespace :: !Text
    , qcMetadata :: ![(Text, Text)]
    }
    deriving (Eq, Show)

-- | Options controlling sink materialization.
data SinkOptions = SinkOptions
    { soQueryComment :: !(Maybe QueryComment)
    , soStageSuffix :: !Text
    , soBatchSize :: !Int
    }
    deriving (Eq, Show)

defaultSinkOptions :: SinkOptions
defaultSinkOptions =
    SinkOptions
        { soQueryComment = Nothing
        , soStageSuffix = "__stage"
        , soBatchSize = 65_536
        }

-- | Record-style materialization request with automatic column inference.
data MaterializeRequest = MaterializeRequest
    { reqBackend :: !SomeBackend
    , reqTarget :: !SqlTableRef
    , reqMode :: !MaterializeMode
    , reqColumns :: !(Maybe [Text])
    , reqOptions :: !SinkOptions
    }
    deriving (Eq, Show)

-- | Construct a 'MaterializeRequest' with inferred columns and.
materializeRequest ::
    (BackendKey b) =>
    b -> SqlTableRef -> MaterializeMode -> MaterializeRequest
materializeRequest b target mode =
    MaterializeRequest
        { reqBackend = toSomeBackend b
        , reqTarget = target
        , reqMode = mode
        , reqColumns = Nothing
        , reqOptions = defaultSinkOptions
        }

-- | Execution telemetry returned by 'materialize'.
data MaterializeResult = MaterializeResult
    { mrStatementsExecuted :: !Int
    , mrRowsTransferred :: !Int
    , mrZeroRowMovement :: !Bool
    }
    deriving (Eq, Show)

-- * Query Comment Helpers

-- | Deterministically render a 'QueryComment' as a SQL block comment,
renderQueryComment :: QueryComment -> Text
renderQueryComment (QueryComment ns kvs) =
    let pairs =
            [ "\"" <> escapeJson k <> "\":\"" <> escapeJson v <> "\""
            | (k, v) <- kvs
            ]
        body = sanitizeComment (ns <> ":{" <> T.intercalate "," pairs <> "}")
     in "/* " <> body <> " */\n"
  where
    escapeJson =
        T.replace "\"" "\\\""
            . T.replace "\\" "\\\\"
            . T.replace "\n" "\\n"
            . T.replace "\r" "\\r"
    sanitizeComment = T.replace "*/" "* /" . T.replace "/*" "/ *"

-- | Prepend the configured 'QueryComment' (if any) to a 'SqlQuery'.
attachQueryComment :: Maybe QueryComment -> SqlQuery -> SqlQuery
attachQueryComment Nothing q = q
attachQueryComment (Just qc) q = SqlQuery [SqlLit (renderQueryComment qc)] <> q

-- * Pure SQL Generation

qLit :: Text -> SqlQuery
qLit t = SqlQuery [SqlLit t]

qIdent :: SqlDialect -> Text -> SqlQuery
qIdent d nm = qLit (dialectQuoteIdent d nm)

{-# ANN stageCounter ("HLint: ignore Avoid restricted function" :: String) #-}
stageCounter :: IORef Int
stageCounter = unsafePerformIO (newIORef 0)
{-# NOINLINE stageCounter #-}

nextStageToken :: IO Text
nextStageToken = do
    n <- atomicModifyIORef' stageCounter (\i -> (i + 1, i + 1))
    pure ("_" <> T.pack (show n))

-- | Derive an unqualified temporary staging table reference for a target table.
stageTableRef :: SinkOptions -> SqlTableRef -> SqlTableRef
stageTableRef opts ref =
    SqlTableRef
        { sqlTableCatalog = Nothing
        , sqlTableSchema = Nothing
        , sqlTableName = sqlTableName ref <> soStageSuffix opts
        }

-- | Emit dialect-appropriate temporary staging table creation DDL.
renderCreateStageSql ::
    SqlDialect -> SinkOptions -> SqlTableRef -> SqlTableRef -> SqlQuery
renderCreateStageSql d opts targetRef stageRef =
    let tgt = dialectQualifyTable d targetRef
        stg = dialectQualifyTable d stageRef
        stmt = case d of
            DialectSnowflake ->
                qLit "CREATE TEMPORARY TABLE " <> stg <> qLit " LIKE " <> tgt
            DialectBigQuery ->
                qLit "CREATE TEMP TABLE " <> stg <> qLit " LIKE " <> tgt
            DialectPostgres ->
                qLit "CREATE TEMPORARY TABLE " <> stg <> qLit " (LIKE " <> tgt <> qLit ")"
            DialectMySQL ->
                qLit "CREATE TEMPORARY TABLE " <> stg <> qLit " LIKE " <> tgt
            DialectMariaDB ->
                qLit "CREATE TEMPORARY TABLE " <> stg <> qLit " LIKE " <> tgt
            DialectSQLite ->
                qLit "CREATE TEMP TABLE "
                    <> stg
                    <> qLit " AS SELECT * FROM "
                    <> tgt
                    <> qLit " WHERE 0"
            DialectTSQL ->
                qLit "SELECT TOP (0) * INTO "
                    <> qIdent d ("#" <> sqlTableName stageRef)
                    <> qLit " FROM "
                    <> tgt
            DialectOracle ->
                qLit "CREATE PRIVATE TEMPORARY TABLE "
                    <> qIdent d ("ora$ptt_" <> sqlTableName stageRef)
                    <> qLit " ON COMMIT PRESERVE DEFINITION AS SELECT * FROM "
                    <> tgt
                    <> qLit " WHERE 1 = 0"
            DialectDb2 ->
                qLit "DECLARE GLOBAL TEMPORARY TABLE SESSION."
                    <> qIdent d (sqlTableName stageRef)
                    <> qLit " LIKE "
                    <> tgt
                    <> qLit " ON COMMIT PRESERVE ROWS NOT LOGGED"
            DialectSparkSQL ->
                qLit "CREATE OR REPLACE TEMPORARY VIEW "
                    <> stg
                    <> qLit " AS SELECT * FROM "
                    <> tgt
                    <> qLit " WHERE FALSE"
            DialectDuckDB ->
                qLit "CREATE TEMPORARY TABLE "
                    <> stg
                    <> qLit " AS SELECT * FROM "
                    <> tgt
                    <> qLit " WHERE FALSE"
     in attachQueryComment (soQueryComment opts) stmt

-- | Emit @DROP TABLE IF EXISTS <stage>@ (dialect-specific).
renderDropStageSql :: SqlDialect -> SinkOptions -> SqlTableRef -> SqlQuery
renderDropStageSql d opts stageRef =
    let stmt = case d of
            DialectTSQL ->
                qLit "DROP TABLE IF EXISTS " <> qIdent d ("#" <> sqlTableName stageRef)
            DialectOracle ->
                qLit "DROP TABLE " <> qIdent d ("ora$ptt_" <> sqlTableName stageRef)
            DialectDb2 ->
                qLit "DROP TABLE SESSION." <> qIdent d (sqlTableName stageRef)
            DialectSparkSQL ->
                qLit "DROP VIEW IF EXISTS " <> dialectQualifyTable d stageRef
            _ ->
                qLit "DROP TABLE IF EXISTS " <> dialectQualifyTable d stageRef
     in attachQueryComment (soQueryComment opts) stmt

-- | Generate the deterministic sequence of parameterized SQL statements
renderMaterializeSql ::
    SqlDialect ->
    SinkOptions ->
    MaterializeMode ->
    SqlTableRef ->
    [Text] ->
    SqlQuery ->
    [SqlQuery]
renderMaterializeSql = renderMaterializeSqlAt Nothing

-- | Like 'renderMaterializeSql', with an optional pinned 'UTCTime' for SCD2
renderMaterializeSqlAt ::
    Maybe UTCTime ->
    SqlDialect ->
    SinkOptions ->
    MaterializeMode ->
    SqlTableRef ->
    [Text] ->
    SqlQuery ->
    [SqlQuery]
renderMaterializeSqlAt mTs d opts mode targetRef allCols selectQ =
    map (attachQueryComment (soQueryComment opts)) rawStmts
  where
    tgt = dialectQualifyTable d targetRef
    tsExpr = case mTs of
        Nothing -> qLit "CURRENT_TIMESTAMP"
        Just ts -> SqlQuery [SqlParamPart (ParamUTCTime ts)]
    wrapTxn body = case d of
        -- BigQuery requires multi-statement script syntax for transactions.
        DialectBigQuery ->
            [ qLit "BEGIN TRANSACTION; "
                <> mconcat (L.intersperse (qLit "; ") body)
                <> qLit "; COMMIT TRANSACTION;"
            ]
        DialectTSQL ->
            [qLit "BEGIN TRANSACTION"] ++ body ++ [qLit "COMMIT TRANSACTION"]
        DialectMySQL ->
            [qLit "START TRANSACTION"] ++ body ++ [qLit "COMMIT"]
        DialectMariaDB ->
            [qLit "START TRANSACTION"] ++ body ++ [qLit "COMMIT"]
        -- Oracle and Db2 open transactions implicitly on first DML.
        DialectOracle ->
            body ++ [qLit "COMMIT"]
        DialectDb2 ->
            body ++ [qLit "COMMIT"]
        _ -> [qLit "BEGIN"] ++ body ++ [qLit "COMMIT"]
    aliasKw = if d == DialectOracle then " " else " AS "
    distinctFrom c = case d of
        DialectMySQL ->
            qLit "NOT (_tgt." <> qIdent d c <> qLit " <=> _src." <> qIdent d c <> qLit ")"
        DialectMariaDB ->
            qLit "NOT (_tgt." <> qIdent d c <> qLit " <=> _src." <> qIdent d c <> qLit ")"
        DialectSQLite ->
            qLit "_tgt." <> qIdent d c <> qLit " IS NOT _src." <> qIdent d c
        DialectOracle ->
            qLit "((_tgt."
                <> qIdent d c
                <> qLit " <> _src."
                <> qIdent d c
                <> qLit ") OR (_tgt."
                <> qIdent d c
                <> qLit " IS NULL AND _src."
                <> qIdent d c
                <> qLit " IS NOT NULL) OR (_tgt."
                <> qIdent d c
                <> qLit " IS NOT NULL AND _src."
                <> qIdent d c
                <> qLit " IS NULL))"
        _ ->
            qLit "_tgt."
                <> qIdent d c
                <> qLit " IS DISTINCT FROM _src."
                <> qIdent d c
    rawStmts = case mode of
        MaterializeView ->
            let inlined = inlineSqlParams d selectQ
             in case d of
                    DialectTSQL ->
                        [qLit "CREATE OR ALTER VIEW " <> tgt <> qLit " AS " <> inlined]
                    DialectSQLite ->
                        [ qLit "DROP VIEW IF EXISTS " <> tgt
                        , qLit "CREATE VIEW " <> tgt <> qLit " AS " <> inlined
                        ]
                    _ ->
                        [qLit "CREATE OR REPLACE VIEW " <> tgt <> qLit " AS " <> inlined]
        MaterializeTableReplace ->
            let inlined = inlineSqlParams d selectQ
             in case d of
                    DialectSnowflake ->
                        [qLit "CREATE OR REPLACE TABLE " <> tgt <> qLit " AS " <> inlined]
                    DialectBigQuery ->
                        [qLit "CREATE OR REPLACE TABLE " <> tgt <> qLit " AS " <> inlined]
                    DialectDuckDB ->
                        [qLit "CREATE OR REPLACE TABLE " <> tgt <> qLit " AS " <> inlined]
                    DialectSparkSQL ->
                        [qLit "CREATE OR REPLACE TABLE " <> tgt <> qLit " AS " <> inlined]
                    DialectTSQL ->
                        wrapTxn
                            [ qLit "DROP TABLE IF EXISTS " <> tgt
                            , qLit "SELECT * INTO " <> tgt <> qLit " FROM (" <> inlined <> qLit ") AS _src"
                            ]
                    DialectOracle ->
                        [ qLit "DROP TABLE " <> tgt
                        , qLit "CREATE TABLE " <> tgt <> qLit " AS " <> inlined
                        ]
                    DialectDb2 ->
                        wrapTxn
                            [ qLit "DROP TABLE IF EXISTS " <> tgt
                            , qLit "CREATE TABLE " <> tgt <> qLit " AS (" <> inlined <> qLit ") WITH DATA"
                            ]
                    _ ->
                        wrapTxn
                            [ qLit "DROP TABLE IF EXISTS " <> tgt
                            , qLit "CREATE TABLE " <> tgt <> qLit " AS " <> inlined
                            ]
        MaterializeWindowReplace col startP endP ->
            let colList =
                    if null allCols
                        then mempty
                        else
                            qLit " ("
                                <> mconcat (L.intersperse (qLit ", ") (map (qIdent d) allCols))
                                <> qLit ")"
             in wrapTxn
                    [ qLit "DELETE FROM "
                        <> tgt
                        <> qLit " WHERE "
                        <> qIdent d col
                        <> qLit " >= "
                        <> SqlQuery [SqlParamPart startP]
                        <> qLit " AND "
                        <> qIdent d col
                        <> qLit " < "
                        <> SqlQuery [SqlParamPart endP]
                    , qLit "INSERT INTO " <> tgt <> colList <> qLit " " <> selectQ
                    ]
        MaterializeMerge keys ->
            let nonKeys = filter (`notElem` keys) allCols
                insertCols = mconcat (L.intersperse (qLit ", ") (map (qIdent d) allCols))
             in case d of
                    DialectSQLite ->
                        let conflictKeys = mconcat (L.intersperse (qLit ", ") (map (qIdent d) keys))
                            conflictAction =
                                if null nonKeys
                                    then qLit "DO NOTHING"
                                    else
                                        qLit "DO UPDATE SET "
                                            <> mconcat
                                                ( L.intersperse
                                                    (qLit ", ")
                                                    [qIdent d c <> qLit " = excluded." <> qIdent d c | c <- nonKeys]
                                                )
                         in [ qLit "INSERT INTO "
                                <> tgt
                                <> qLit " ("
                                <> insertCols
                                <> qLit ") SELECT "
                                <> insertCols
                                <> qLit " FROM ("
                                <> selectQ
                                <> qLit ") AS _src ON CONFLICT ("
                                <> conflictKeys
                                <> qLit ") "
                                <> conflictAction
                            ]
                    _
                        | d `elem` [DialectMySQL, DialectMariaDB] ->
                            let updClause =
                                    if null nonKeys
                                        then case keys of
                                            (k : _) -> qIdent d k <> qLit " = " <> qIdent d k
                                            [] -> mempty
                                        else
                                            mconcat
                                                ( L.intersperse
                                                    (qLit ", ")
                                                    [qIdent d c <> qLit " = VALUES(" <> qIdent d c <> qLit ")" | c <- nonKeys]
                                                )
                             in [ qLit "INSERT INTO "
                                    <> tgt
                                    <> qLit " ("
                                    <> insertCols
                                    <> qLit ") SELECT "
                                    <> insertCols
                                    <> qLit " FROM ("
                                    <> selectQ
                                    <> qLit ") AS _src ON DUPLICATE KEY UPDATE "
                                    <> updClause
                                ]
                        | otherwise ->
                            let onCond =
                                    mconcat $
                                        L.intersperse
                                            (qLit " AND ")
                                            [ qLit "_tgt." <> qIdent d k <> qLit " = _src." <> qIdent d k
                                            | k <- keys
                                            ]
                                updateClause =
                                    if null nonKeys
                                        then mempty
                                        else
                                            qLit " WHEN MATCHED THEN UPDATE SET "
                                                <> mconcat
                                                    ( L.intersperse
                                                        (qLit ", ")
                                                        [ qIdent d c <> qLit " = _src." <> qIdent d c
                                                        | c <- nonKeys
                                                        ]
                                                    )
                                insertVals =
                                    mconcat
                                        ( L.intersperse
                                            (qLit ", ")
                                            [qLit "_src." <> qIdent d c | c <- allCols]
                                        )
                                trailingSemi = if d == DialectTSQL then qLit ";" else mempty
                             in [ qLit "MERGE INTO "
                                    <> tgt
                                    <> qLit aliasKw
                                    <> qLit "_tgt USING ("
                                    <> selectQ
                                    <> qLit ")"
                                    <> qLit aliasKw
                                    <> qLit "_src ON "
                                    <> onCond
                                    <> updateClause
                                    <> qLit " WHEN NOT MATCHED THEN INSERT ("
                                    <> insertCols
                                    <> qLit ") VALUES ("
                                    <> insertVals
                                    <> qLit ")"
                                    <> trailingSemi
                                ]
        MaterializeScd2 keys validFromCol validToCol ->
            let keyMatch =
                    mconcat $
                        L.intersperse
                            (qLit " AND ")
                            [ qLit "_tgt." <> qIdent d k <> qLit " = _src." <> qIdent d k
                            | k <- keys
                            ]
                attrCols =
                    filter
                        (\c -> c `notElem` keys && c /= validFromCol && c /= validToCol)
                        allCols
                diffCond =
                    if null attrCols
                        then qLit "1 = 0"
                        else
                            qLit "("
                                <> mconcat (L.intersperse (qLit " OR ") (map distinctFrom attrCols))
                                <> qLit ")"
                dataCols = filter (\c -> c /= validFromCol && c /= validToCol) allCols
                insColList =
                    mconcat $
                        L.intersperse
                            (qLit ", ")
                            (map (qIdent d) (dataCols ++ [validFromCol, validToCol]))
                insValList =
                    mconcat $
                        L.intersperse
                            (qLit ", ")
                            ( [qLit "_src." <> qIdent d c | c <- dataCols]
                                ++ [tsExpr, qLit "NULL"]
                            )
             in wrapTxn
                    [ qLit "UPDATE "
                        <> tgt
                        <> qLit aliasKw
                        <> qLit "_tgt SET "
                        <> qIdent d validToCol
                        <> qLit " = "
                        <> tsExpr
                        <> qLit " WHERE _tgt."
                        <> qIdent d validToCol
                        <> qLit " IS NULL AND EXISTS (SELECT 1 FROM ("
                        <> selectQ
                        <> qLit ")"
                        <> qLit aliasKw
                        <> qLit "_src WHERE "
                        <> keyMatch
                        <> qLit " AND "
                        <> diffCond
                        <> qLit ")"
                    , qLit "INSERT INTO "
                        <> tgt
                        <> qLit " ("
                        <> insColList
                        <> qLit ") SELECT "
                        <> insValList
                        <> qLit " FROM ("
                        <> selectQ
                        <> qLit ")"
                        <> qLit aliasKw
                        <> qLit "_src WHERE NOT EXISTS (SELECT 1 FROM "
                        <> tgt
                        <> qLit aliasKw
                        <> qLit "_tgt WHERE _tgt."
                        <> qIdent d validToCol
                        <> qLit " IS NULL AND "
                        <> keyMatch
                        <> qLit ")"
                    ]

-- * Live Warehouse Execution

-- | Ergonomic record-based materialization that automatically infers output
materializePlan ::
    BackendRegistry -> MaterializeRequest -> LazyDataFrame -> IO MaterializeResult
materializePlan reg req ldf = do
    let optPlan = Opt.optimizeLogical (plan ldf)
        cols = case reqColumns req of
            Just cs -> cs
            Nothing -> fromMaybe [] (inferOutputColumns optPlan)
    materialize
        reg
        (reqBackend req)
        (reqTarget req)
        cols
        (reqMode req)
        (reqOptions req)
        ldf

-- | Materialize a 'LazyDataFrame' into @targetRef@ on @targetTag@.
materialize ::
    (BackendKey b) =>
    BackendRegistry ->
    b ->
    SqlTableRef ->
    [Text] ->
    MaterializeMode ->
    SinkOptions ->
    LazyDataFrame ->
    IO MaterializeResult
materialize = materializeWithIngest defaultStageIngest

-- | Typed wrapper around 'materialize' deriving the column list from @cols@.
materializeTyped ::
    forall cols b.
    (AllKnownSymbol (ColumnNames cols), BackendKey b) =>
    BackendRegistry ->
    b ->
    SqlTableRef ->
    MaterializeMode ->
    SinkOptions ->
    TypedLazyDataFrame cols ->
    IO MaterializeResult
materializeTyped reg targetBackend targetRef mode opts tld =
    materialize
        reg
        targetBackend
        targetRef
        (symbolVals @(ColumnNames cols))
        mode
        opts
        (unTypedLazy tld)

-- | Like 'materialize', with a custom per-batch staging ingestion callback.
materializeWithIngest ::
    (BackendKey b) =>
    (SomeConnection -> SqlTableRef -> D.DataFrame -> IO ()) ->
    BackendRegistry ->
    b ->
    SqlTableRef ->
    [Text] ->
    MaterializeMode ->
    SinkOptions ->
    LazyDataFrame ->
    IO MaterializeResult
materializeWithIngest stageIngest reg targetBackend targetRef allCols mode opts ldf = do
    let targetSb = toSomeBackend targetBackend
    (dialect, conn) <- case lookupBackendEntry targetSb reg of
        Just (d, Just c) -> pure (d, c)
        Just (_, Nothing) ->
            fail $
                "DataFrame.Sql.Sink.materialize: backend "
                    ++ show targetSb
                    ++ " was registered with registerDialect only (no live connection)"
        Nothing ->
            fail $
                "DataFrame.Sql.Sink.materialize: no registered connection for "
                    ++ show targetSb
    let optPlan = Opt.optimizeLogical (plan ldf)
        placed = annotatePlacement reg optPlan
    mPinnedTs <- case mode of
        MaterializeScd2{} -> Just <$> getCurrentTime
        _ -> pure Nothing
    let isSameWarehouse = case placementOf placed of
            Remote srcSb -> srcSb == targetSb
            _ -> False
    if isSameWarehouse
        then do
            -- NFR-1.1: Zero row movement on pure same-warehouse plans.
            selectQ <- case compilePlan dialect optPlan of
                Right q -> pure q
                Left err ->
                    fail $
                        "DataFrame.Sql.Sink.materialize: failed to compile remote plan: "
                            ++ show err
            let stmts = renderMaterializeSqlAt mPinnedTs dialect opts mode targetRef allCols selectQ
            execStatementsTransactionally conn stmts
            pure
                MaterializeResult
                    { mrStatementsExecuted = length stmts
                    , mrRowsTransferred = 0
                    , mrZeroRowMovement = True
                    }
        else do
            tok <- nextStageToken
            let cfg = defaultHybridConfig{hcBatchSize = soBatchSize opts}
                baseStage = stageTableRef opts targetRef
                stgRef = baseStage{sqlTableName = sqlTableName baseStage <> tok}
                createStg = renderCreateStageSql dialect opts targetRef stgRef
                dropStg = renderDropStageSql dialect opts stgRef
                stageSelect = qLit "SELECT * FROM " <> dialectQualifyTable dialect stgRef
                stmts =
                    renderMaterializeSqlAt mPinnedTs dialect opts mode targetRef allCols stageSelect
                sameConnSourceAndSink =
                    any (\ce -> cutBackend ce == targetSb) (collectCutEdges placed)
            nRows <-
                if sameConnSourceAndSink
                    then do
                        -- Avoid self-deadlock on single-connection backends.
                        (batchesRev, totalRows) <-
                            foldHybridBatches cfg reg ldf ([], 0 :: Int) $ \(bs, acc) batch -> do
                                let r = fst (D.dataframeDimensions batch)
                                if r > 0
                                    then pure (batch : bs, acc + r)
                                    else pure (bs, acc)
                        execWith conn createStg
                        ( do
                                mapM_ (stageIngest conn stgRef) (reverse batchesRev)
                                execStatementsTransactionally conn stmts
                            )
                            `finally` void (try @SomeException (execWith conn dropStg))
                        pure totalRows
                    else do
                        execWith conn createStg
                        ( do
                                -- Stream batches directly into staging in.
                                totalRows <-
                                    foldHybridBatches cfg reg ldf (0 :: Int) $ \acc batch -> do
                                        let r = fst (D.dataframeDimensions batch)
                                        if r > 0
                                            then stageIngest conn stgRef batch >> pure (acc + r)
                                            else pure acc
                                execStatementsTransactionally conn stmts
                                pure totalRows
                            )
                            `finally` void (try @SomeException (execWith conn dropStg))
            pure
                MaterializeResult
                    { mrStatementsExecuted = length stmts + 2
                    , mrRowsTransferred = nRows
                    , mrZeroRowMovement = False
                    }

-- | Execute a statement sequence; if it opens a transaction (@BEGIN@,
execStatementsTransactionally :: SomeConnection -> [SqlQuery] -> IO ()
execStatementsTransactionally conn stmts =
    case stmts of
        (firstStmt : rest)
            | Just rbSql <- beginRollbackSql firstStmt -> do
                execWith conn firstStmt
                mapM_ (execWith conn) rest
                    `onException` void (try @SomeException (execWith conn (qLit rbSql)))
        _ -> mapM_ (execWith conn) stmts
  where
    beginRollbackSql (SqlQuery parts) =
        case [ T.strip t
             | SqlLit t <- parts
             , T.strip t `elem` ["BEGIN", "BEGIN TRANSACTION", "START TRANSACTION"]
             ] of
            ("BEGIN TRANSACTION" : _) -> Just "ROLLBACK TRANSACTION"
            (_ : _) -> Just "ROLLBACK"
            [] -> Nothing

-- | Default staging ingestion: uses @ADBC.ingestWith@ for 'ADBC.Connection'
defaultStageIngest :: SomeConnection -> SqlTableRef -> D.DataFrame -> IO ()
defaultStageIngest (SomeConnection rawConn) stgRef df =
    case cast rawConn of
        Just (adbcConn :: ADBC.Connection) -> do
            let adbcRef = ADBC.fromSqlTableRef stgRef
            _ <- ADBC.ingestWith adbcConn adbcRef ADBC.IngestAppend df
            pure ()
        Nothing -> case cast rawConn of
            Just (duckConn :: DuckDB.Connection) ->
                let dfCols = D.columnNames df
                    colList =
                        if null dfCols
                            then mempty
                            else
                                qLit " ("
                                    <> mconcat (L.intersperse (qLit ", ") (map (qIdent DialectDuckDB) dfCols))
                                    <> qLit ")"
                 in execWith
                        duckConn
                        ( qLit "INSERT INTO "
                            <> dialectQualifyTable DialectDuckDB stgRef
                            <> colList
                            <> qLit " SELECT * FROM "
                            <> SqlQuery [SqlTablePart df]
                        )
            Nothing ->
                fail
                    "DataFrame.Sql.Sink: staging local data into a custom backend requires materializeWithIngest"
