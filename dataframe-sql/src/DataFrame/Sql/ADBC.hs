{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Apache Arrow ADBC execution backend for @dataframe-sql@. Connects to any
module DataFrame.Sql.ADBC (
    -- * Connections & Parameter Styles
    Connection,
    ParamStyle (..),
    defaultParamStyle,
    driverDialect,
    open,
    openWithStyle,
    close,
    withConnection,
    withConnectionStyle,
    openOn,
    withConnectionOn,
    wrapConnection,
    rawConnection,
    setDefaultConnection,
    clearDefaultConnection,
    withDefaultConnection,

    -- * Query & Statement Execution (identical signatures to 'DataFrame.Sql'
    query,
    queryWith,
    queryWithPolicy,
    queryOn,
    queryTyped,
    queryTypedWith,
    tryQueryTyped,
    tryQueryTypedWith,
    forQueryBatches,
    forQueryBatchesWithPolicy,
    foldQueryWith,
    foldQueryWithPolicy,
    exec,
    execWith,
    execOn,

    -- * LazyDataFrame pushdown execution
    runWith,
    runWithConfig,
    runWithTyped,
    runOn,
    runOnTyped,

    -- * Import Policies (re-exported from @dataframe-arrow-bridge@)
    DataFrameArrow.ImportPolicy (..),
    DataFrameArrow.DecimalPolicy (..),
    DataFrameArrow.DuplicateColumnPolicy (..),
    DataFrameArrow.defaultImportPolicy,
    DataFrameArrow.strictSqlImportPolicy,

    -- * Bulk Ingestion
    ingestWith,
    toSqlTableRef,
    fromSqlTableRef,

    -- * Typed ADBC Drivers & Options (re-exported from @adbc-drivers@ and
    Drivers.Driver (..),
    ADBC.DriverSource (..),
    ADBC.DriverSpec (..),
    ADBC.driverSpec,
    ADBC.LoadFlags (..),
    ADBC.defaultLoadFlags,
    Drivers.BigQueryConfig (..),
    Drivers.BigQueryAuth (..),
    Drivers.bigQuery,
    Drivers.DuckDBConfig (..),
    Drivers.DuckDBStorage (..),
    Drivers.DuckDBAccessMode (..),
    Drivers.duckDBMemory,
    Drivers.duckDBFile,
    Drivers.PostgresConfig (..),
    Drivers.postgres,
    Drivers.SQLiteConfig (..),
    Drivers.SQLiteStorage (..),
    Drivers.sqliteMemory,
    Drivers.sqliteFile,
    Drivers.SnowflakeConfig (..),
    Drivers.snowflake,
    Drivers.FlightSQLConfig (..),
    Drivers.FlightAuth (..),
    Drivers.flightSQL,
    ADBC.ConnectionConfig (..),
    ADBC.IsolationLevel (..),
    ADBC.defaultConnectionConfig,
    ADBC.TableRef (..),
    ADBC.tableRef,
    ADBC.RowsAffected (..),
    ADBC.AdbcVersion (..),
    ADBC.SqlState (..),
    ADBC.Database,
    Drivers.withDatabase,
    ADBC.IngestMode (..),
    ADBC.AdbcStatus (..),
    ADBC.AdbcException (..),
    ADBC.ConnectionStateError (..),
    sql,
    sqlFrag,
    SqlQuery (..),
    SqlFragment (..),
    SqlPart (..),
    SqlParam (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    sqlLit,
    unsafeRaw,
) where

import Control.Exception (bracket, finally, onException, throwIO)
import Control.Monad (void)
import qualified Data.ByteString as BS
import qualified Data.List as L
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Clock (diffTimeToPicoseconds)
import Data.Time.Format (defaultTimeLocale, formatTime)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Numeric (showHex)

import qualified Database.ADBC as ADBC
import qualified Database.ADBC.Drivers as Drivers

import qualified DataFrame.IO.Arrow as DataFrameArrow
import qualified DataFrame.Internal.Column as C
import DataFrame.Internal.DataFrame (DataFrame, empty, insertColumn)
import DataFrame.Lazy.Internal.DataFrame (LazyDataFrame)
import DataFrame.Lazy.Internal.LogicalPlan (SqlTableRef (..))
import DataFrame.Typed.Lazy (TypedLazyDataFrame)
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Sql.Compiler (DialectId (..))
import DataFrame.Sql.Internal.Backend (SqlBackend (..), SqlException (..))
import qualified DataFrame.Sql.Internal.Backend as Sql
import DataFrame.Sql.Pushdown (
    HybridConfig,
    defaultHybridConfig,
    runSqlTypedWith,
    runSqlWith,
 )
import DataFrame.Sql.Query (
    SqlFragment (..),
    SqlParam (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    sqlLit,
    unsafeRaw,
 )
import DataFrame.Sql.Quote (sql, sqlFrag)

-- | Placeholder syntax used when binding @#{param}@ splices against an ADBC
data ParamStyle
    = -- | Positional @?@ placeholders (SQLite, Snowflake, BigQuery
      PositionalQuestion
    | -- | Numbered @$1, $2, ...@ placeholders (PostgreSQL, DuckDB).
      PositionalDollar
    | -- | Named @\@p1, \@p2, ...@ placeholders (BigQuery named parameters).
      NamedAt
    | -- | Inline-escaped SQL literals (no @AdbcStatementBind@ support).
      InlineLiterals
    deriving (Eq, Show)

-- | ADBC connection handle implementing 'SqlBackend'.
data Connection = Connection
    { adbcConn :: !ADBC.Connection
    , adbcOwnedDb :: !(Maybe ADBC.Database)
    , adbcParamStyle :: !ParamStyle
    , adbcDialect :: !(Maybe DialectId)
    }

-- | Default SQL parameter placeholder syntax for each typed 'Drivers.Driver'.
defaultParamStyle :: Drivers.Driver -> ParamStyle
defaultParamStyle (Drivers.BigQuery _) = PositionalQuestion
defaultParamStyle (Drivers.DuckDB _) = PositionalDollar
defaultParamStyle (Drivers.PostgreSQL _) = PositionalDollar
defaultParamStyle (Drivers.SQLite _) = PositionalQuestion
defaultParamStyle (Drivers.Snowflake _) = PositionalQuestion
defaultParamStyle (Drivers.FlightSQL _) = PositionalQuestion
defaultParamStyle (Drivers.Custom _) = PositionalQuestion

-- | Infer the SQL compiler 'DialectId' from a typed 'Drivers.Driver'.
driverDialect :: Drivers.Driver -> Maybe DialectId
driverDialect (Drivers.BigQuery _) = Just DialectBigQuery
driverDialect (Drivers.DuckDB _) = Just DialectDuckDB
driverDialect (Drivers.PostgreSQL _) = Just DialectPostgres
driverDialect (Drivers.SQLite _) = Just DialectSQLite
driverDialect (Drivers.Snowflake _) = Just DialectSnowflake
driverDialect (Drivers.FlightSQL _) = Nothing
driverDialect (Drivers.Custom _) = Nothing

-- | Open a standalone ADBC 'Connection' using 'defaultParamStyle' for the
open :: Drivers.Driver -> IO Connection
open drv = openWithStyle drv (defaultParamStyle drv)

-- | Open a standalone ADBC 'Connection' with an explicit 'ParamStyle'.
openWithStyle :: Drivers.Driver -> ParamStyle -> IO Connection
openWithStyle drv style = do
    db <- Drivers.openDatabase drv
    conn <-
        ADBC.openConnection db ADBC.defaultConnectionConfig
            `onException` ADBC.closeDatabase db
    pure (Connection conn (Just db) style (driverDialect drv))

-- | Close an ADBC 'Connection' (and its owned 'ADBC.Database', if any).
close :: Connection -> IO ()
close c =
    ADBC.closeConnection (adbcConn c)
        `finally` maybe (pure ()) ADBC.closeDatabase (adbcOwnedDb c)

-- | Open an ADBC 'Connection', run an action, and close it afterwards.
withConnection :: Drivers.Driver -> (Connection -> IO a) -> IO a
withConnection drv = bracket (open drv) close

-- | Like 'withConnection', with an explicit 'ParamStyle'.
withConnectionStyle ::
    Drivers.Driver -> ParamStyle -> (Connection -> IO a) -> IO a
withConnectionStyle drv style = bracket (openWithStyle drv style) close

-- | Open a 'Connection' on an existing shared 'ADBC.Database'.
openOn :: ADBC.Database -> ADBC.ConnectionConfig -> ParamStyle -> IO Connection
openOn db cfg style = do
    conn <- ADBC.openConnection db cfg
    pure (Connection conn Nothing style Nothing)

-- | Bracketed 'openOn'.
withConnectionOn ::
    ADBC.Database ->
    ADBC.ConnectionConfig ->
    ParamStyle ->
    (Connection -> IO a) ->
    IO a
withConnectionOn db cfg style = bracket (openOn db cfg style) close

-- | Wrap an existing @adbc@ 'ADBC.Connection' without taking ownership of its
wrapConnection :: ADBC.Connection -> ParamStyle -> Connection
wrapConnection conn style = Connection conn Nothing style Nothing

-- | Access the underlying @adbc@ 'ADBC.Connection'.
rawConnection :: Connection -> ADBC.Connection
rawConnection = adbcConn

-- | Set the process-wide default SQL connection to this ADBC 'Connection'.
setDefaultConnection :: Connection -> IO ()
setDefaultConnection = Sql.setDefaultConnection

-- | Clear the process-wide default SQL connection.
clearDefaultConnection :: IO ()
clearDefaultConnection = Sql.clearDefaultConnection

-- | Run an action with this ADBC 'Connection' as the temporary default
withDefaultConnection :: Connection -> IO a -> IO a
withDefaultConnection = Sql.withDefaultConnection

-- * Execution

-- | Execute a 'SqlQuery' on the configured default connection.
query :: SqlQuery -> IO DataFrame
query = Sql.query

-- | One-shot query on a fresh scoped ADBC 'Connection' for the given
queryOn :: Drivers.Driver -> SqlQuery -> IO DataFrame
queryOn drv q = withConnection drv (`queryWith` q)

-- * LazyDataFrame Pushdown Execution

requireConnectionDialect :: Connection -> IO DialectId
requireConnectionDialect conn = case adbcDialect conn of
    Just d -> pure d
    Nothing ->
        fail
            "DataFrame.Sql.ADBC.runWith: unknown SQL dialect for this connection; use DataFrame.Sql.runSql with an explicit DialectId."

-- | Execute a 'LazyDataFrame' on an open ADBC 'Connection' (infers dialect).
runWith :: Connection -> LazyDataFrame -> IO DataFrame
runWith = runWithConfig defaultHybridConfig

-- | Like 'runWith', with an explicit 'HybridConfig'.
runWithConfig :: HybridConfig -> Connection -> LazyDataFrame -> IO DataFrame
runWithConfig cfg conn ldf = do
    d <- requireConnectionDialect conn
    runSqlWith cfg d conn ldf

-- | Typed variant of 'runWith'.
runWithTyped ::
    forall cols.
    (KnownSchema cols) =>
    Connection -> TypedLazyDataFrame cols -> IO (TypedDataFrame cols)
runWithTyped conn tld = do
    d <- requireConnectionDialect conn
    runSqlTypedWith defaultHybridConfig d conn tld

-- | One-shot pushdown execution of a 'LazyDataFrame' on a scoped ADBC conn.
runOn :: Drivers.Driver -> LazyDataFrame -> IO DataFrame
runOn drv ldf = withConnection drv (`runWith` ldf)

-- | Typed variant of 'runOn'.
runOnTyped ::
    forall cols.
    (KnownSchema cols) =>
    Drivers.Driver -> TypedLazyDataFrame cols -> IO (TypedDataFrame cols)
runOnTyped drv tld = withConnection drv (`runWithTyped` tld)

-- | Execute a 'SqlQuery' on the configured default connection and validate
queryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (TypedDataFrame cols)
queryTyped = Sql.queryTyped @cols

-- | Like 'queryTyped', returning @Left err@ on schema mismatch.
tryQueryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTyped = Sql.tryQueryTyped @cols

-- | Execute a DDL/DML statement on the configured default connection.
exec :: SqlQuery -> IO ()
exec = Sql.exec

-- | One-shot DDL/DML statement on a fresh scoped ADBC 'Connection' for the
execOn :: Drivers.Driver -> SqlQuery -> IO ()
execOn drv q = withConnection drv (`execWith` q)

-- | Execute a 'SqlQuery' on an ADBC 'Connection' using 'strictSqlImportPolicy',
queryWith :: Connection -> SqlQuery -> IO DataFrame
queryWith = queryWithPolicy DataFrameArrow.strictSqlImportPolicy

-- | Execute a 'SqlQuery' on an ADBC 'Connection' with an explicit
queryWithPolicy ::
    DataFrameArrow.ImportPolicy -> Connection -> SqlQuery -> IO DataFrame
queryWithPolicy policy conn q =
    withBoundStatement conn q $ \stmt ->
        ADBC.executeQuery stmt $ \streamPtr _ ->
            DataFrameArrow.fromArrowStreamWith policy streamPtr

-- | Stream 'DataFrame' batches in bounded memory from an ADBC 'Connection'
forQueryBatches :: Connection -> SqlQuery -> (DataFrame -> IO ()) -> IO ()
forQueryBatches = forQueryBatchesWithPolicy DataFrameArrow.strictSqlImportPolicy

-- | Stream 'DataFrame' batches with an explicit 'ImportPolicy'.
forQueryBatchesWithPolicy ::
    DataFrameArrow.ImportPolicy ->
    Connection ->
    SqlQuery ->
    (DataFrame -> IO ()) ->
    IO ()
forQueryBatchesWithPolicy policy conn q onBatch =
    withBoundStatement conn q $ \stmt ->
        ADBC.executeQuery stmt $ \streamPtr _ ->
            DataFrameArrow.forArrowStreamWith policy streamPtr onBatch

-- | Strict left fold over 'DataFrame' batches from an ADBC 'Connection' using
foldQueryWith :: Connection -> SqlQuery -> a -> (a -> DataFrame -> IO a) -> IO a
foldQueryWith = foldQueryWithPolicy DataFrameArrow.strictSqlImportPolicy

-- | Strict left fold over 'DataFrame' batches with an explicit 'ImportPolicy'.
foldQueryWithPolicy ::
    DataFrameArrow.ImportPolicy ->
    Connection ->
    SqlQuery ->
    a ->
    (a -> DataFrame -> IO a) ->
    IO a
foldQueryWithPolicy policy conn q z step =
    withBoundStatement conn q $ \stmt ->
        ADBC.executeQuery stmt $ \streamPtr _ ->
            DataFrameArrow.foldArrowStreamWith policy streamPtr z step

-- | Execute a 'SqlQuery' on an ADBC 'Connection' and validate the schema
queryTypedWith ::
    forall cols.
    (KnownSchema cols) =>
    Connection -> SqlQuery -> IO (TypedDataFrame cols)
queryTypedWith = Sql.queryTypedWith @cols

-- | Like 'queryTypedWith', returning @Left err@ on schema mismatch.
tryQueryTypedWith ::
    forall cols.
    (KnownSchema cols) =>
    Connection -> SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTypedWith = Sql.tryQueryTypedWith @cols

-- | Execute a DDL/DML statement on an ADBC 'Connection'.
execWith :: Connection -> SqlQuery -> IO ()
execWith conn q =
    withBoundStatement conn q $ \stmt ->
        void (ADBC.executeUpdate stmt)

-- | Bulk-ingest a 'DataFrame' into a target table over Arrow C Stream
ingestWith ::
    Connection ->
    ADBC.TableRef ->
    ADBC.IngestMode ->
    DataFrame ->
    IO ADBC.RowsAffected
ingestWith conn target mode df =
    DataFrameArrow.withArrowStream [df] $ \streamPtr ->
        ADBC.ingestStream (adbcConn conn) target mode streamPtr

-- | Convert an 'ADBC.TableRef' into a backend-agnostic 'SqlTableRef'.
toSqlTableRef :: ADBC.TableRef -> SqlTableRef
toSqlTableRef r =
    SqlTableRef
        { sqlTableCatalog = ADBC.tableCatalog r
        , sqlTableSchema = ADBC.tableSchema r
        , sqlTableName = ADBC.tableName r
        }

-- | Convert a backend-agnostic 'SqlTableRef' into an 'ADBC.TableRef'.
fromSqlTableRef :: SqlTableRef -> ADBC.TableRef
fromSqlTableRef r =
    ADBC.TableRef
        { ADBC.tableCatalog = sqlTableCatalog r
        , ADBC.tableSchema = sqlTableSchema r
        , ADBC.tableName = sqlTableName r
        }

instance SqlBackend Connection where
    backendQuery = queryWith
    backendForBatches = forQueryBatches
    backendFoldBatches = foldQueryWith
    backendExec = execWith

-- * Query Rendering & Arrow Parameter Binding

withBoundStatement :: Connection -> SqlQuery -> (ADBC.Statement -> IO a) -> IO a
withBoundStatement conn (SqlQuery parts) action = do
    (renderedSql, params) <- renderParts (adbcParamStyle conn) parts
    ADBC.withStatement (adbcConn conn) $ \stmt -> do
        ADBC.setSqlQuery stmt renderedSql
        if null params
            then action stmt
            else do
                let paramDf = paramsToDataFrame params
                ADBC.prepare stmt
                DataFrameArrow.withArrowBatch paramDf $ \schemaPtr arrayPtr -> do
                    ADBC.bindBatch stmt arrayPtr schemaPtr
                    action stmt

renderParts :: ParamStyle -> [SqlPart] -> IO (Text, [(Text, SqlParam)])
renderParts style = go (1 :: Int) [] []
  where
    go _ chunksRev paramsRev [] =
        pure (T.concat (reverse chunksRev), reverse paramsRev)
    go idx chunksRev paramsRev (SqlLit txt : rest) =
        go idx (txt : chunksRev) paramsRev rest
    go _ _ _ (SqlTablePart _ : _) =
        throwIO (UnsupportedTableSplice "ADBC")
    go idx chunksRev paramsRev (SqlParamPart ParamNull : rest) =
        go idx (" NULL " : chunksRev) paramsRev rest
    go idx chunksRev paramsRev (SqlParamPart param : rest) =
        case style of
            InlineLiterals ->
                go (idx + 1) (renderInlineLiteral param : chunksRev) paramsRev rest
            PositionalQuestion ->
                let name = "p" <> T.pack (show idx)
                 in go (idx + 1) ("?" : chunksRev) ((name, param) : paramsRev) rest
            PositionalDollar ->
                let name = "p" <> T.pack (show idx)
                    ph = "$" <> T.pack (show idx)
                 in go (idx + 1) (ph : chunksRev) ((name, param) : paramsRev) rest
            NamedAt ->
                let name = "p" <> T.pack (show idx)
                    ph = "@" <> name
                 in go (idx + 1) (ph : chunksRev) ((name, param) : paramsRev) rest

paramsToDataFrame :: [(Text, SqlParam)] -> DataFrame
paramsToDataFrame =
    L.foldl' (\df (name, p) -> insertColumn name (paramToColumn p) df) empty

paramToColumn :: SqlParam -> C.Column
-- Unreachable via renderParts (which emits inline " NULL "), kept for
paramToColumn ParamNull = C.fromVector (V.singleton (Nothing :: Maybe Text))
paramToColumn (ParamBool b) = C.fromUnboxedVector (VU.singleton b)
paramToColumn (ParamInt64 n) = C.fromUnboxedVector (VU.singleton n)
paramToColumn (ParamWord64 w) = C.fromUnboxedVector (VU.singleton w)
paramToColumn (ParamDouble d) = C.fromUnboxedVector (VU.singleton d)
paramToColumn (ParamText t) = C.fromVector (V.singleton t)
paramToColumn (ParamBytes bs) = C.fromVector (V.singleton bs)
paramToColumn (ParamDay d) = C.fromVector (V.singleton d)
paramToColumn (ParamUTCTime t) = C.fromVector (V.singleton t)
paramToColumn (ParamTimeOfDay tod) = C.fromVector (V.singleton tod)
paramToColumn (ParamDiffTime dt) = C.fromVector (V.singleton dt)

renderInlineLiteral :: SqlParam -> Text
renderInlineLiteral ParamNull = "NULL"
renderInlineLiteral (ParamBool True) = "TRUE"
renderInlineLiteral (ParamBool False) = "FALSE"
renderInlineLiteral (ParamInt64 n) = T.pack (show n)
renderInlineLiteral (ParamWord64 w) = T.pack (show w)
renderInlineLiteral (ParamDouble d)
    | isNaN d || isInfinite d = "NULL"
    | otherwise = T.pack (show d)
renderInlineLiteral (ParamText t) =
    let esc =
            T.replace "\0" ""
                . T.replace "\r" "\\r"
                . T.replace "\n" "\\n"
                . T.replace "'" "''"
                . T.replace "\\" "\\\\"
     in "'" <> esc t <> "'"
renderInlineLiteral (ParamBytes bs) =
    "X'" <> T.concat (map toHexByte (BS.unpack bs)) <> "'"
  where
    toHexByte b =
        let h = showHex b ""
         in T.pack (if length h == 1 then '0' : h else h)
renderInlineLiteral (ParamDay d) =
    "DATE '" <> T.pack (formatTime defaultTimeLocale "%Y-%m-%d" d) <> "'"
renderInlineLiteral (ParamUTCTime t) =
    "TIMESTAMP '"
        <> T.pack (formatTime defaultTimeLocale "%Y-%m-%d %H:%M:%S%Q UTC" t)
        <> "'"
renderInlineLiteral (ParamTimeOfDay tod) =
    "TIME '" <> T.pack (formatTime defaultTimeLocale "%H:%M:%S%Q" tod) <> "'"
renderInlineLiteral (ParamDiffTime dt) =
    let micros = diffTimeToPicoseconds dt `div` 1000000
     in "INTERVAL '" <> T.pack (show micros) <> "' MICROSECOND"
