{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | DuckDB execution backend for @dataframe-sql@, built directly on
module DataFrame.Sql.DuckDB (
    -- * Connections
    Connection,
    open,
    openMemory,
    close,
    withConnection,
    withMemoryConnection,
    wrapConnection,
    withRawConnection,
    interrupt,
    setDefaultConnection,
    clearDefaultConnection,
    getDefaultConnection,
    withDefaultConnection,

    -- * Query execution (dynamic 'DataFrame')
    query,
    queryWith,
    queryWithPolicy,
    forQueryBatches,
    forQueryBatchesWithPolicy,
    foldQueryWith,
    foldQueryWithPolicy,

    -- * Import Policies (re-exported from @dataframe-arrow-bridge@)
    DataFrameArrow.ImportPolicy (..),
    DataFrameArrow.DecimalPolicy (..),
    DataFrameArrow.DuplicateColumnPolicy (..),
    DataFrameArrow.defaultImportPolicy,
    DataFrameArrow.strictSqlImportPolicy,

    -- * Schema-checked query execution ('TypedDataFrame')
    queryTyped,
    queryTypedWith,
    tryQueryTyped,
    tryQueryTypedWith,

    -- * Statement execution (DDL / DML / pragmas)
    exec,
    execWith,

    -- * Re-exports for single-import convenience
    sql,
    ducksql,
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

import Control.Concurrent (ThreadId, myThreadId)
import Control.Concurrent.MVar (MVar, newMVar, putMVar, takeMVar, withMVar)
import Control.Exception (
    SomeException,
    bracket,
    catch,
    displayException,
    evaluate,
    finally,
    mask,
    mask_,
    onException,
    throwIO,
    try,
 )
import Control.Monad (forM_, unless, void, when)
import qualified Data.ByteString as BS
import Data.Char (isAlpha, isAlphaNum, toLower)
import Data.Either (fromRight)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.Int (Int32, Int64)
import qualified Data.IntMap.Strict as IM
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import Data.Time.Calendar (diffDays, fromGregorian)
import Data.Time.Clock (diffTimeToPicoseconds)
import Data.Time.Clock.POSIX (utcTimeToPOSIXSeconds)
import Data.Time.LocalTime (timeOfDayToTime)
import Data.Typeable (cast)
import Data.Unique (hashUnique, newUnique)
import Foreign (
    FunPtr,
    Ptr,
    StablePtr,
    alloca,
    allocaBytes,
    castFunPtr,
    castPtr,
    castPtrToStablePtr,
    castStablePtrToPtr,
    deRefStablePtr,
    fillBytes,
    freeHaskellFunPtr,
    freeStablePtr,
    newStablePtr,
    nullFunPtr,
    nullPtr,
    peek,
    poke,
    with,
    withArray,
 )
import Foreign.C.ConstPtr (ConstPtr (..))
import Foreign.C.Types (CDouble (..))
import GHC.Foreign (withCStringLen)
import GHC.IO.Encoding (getFileSystemEncoding)

import qualified Database.DuckDB.FFI.V2 as FFI

import qualified DataFrame.IO.Arrow as DataFrameArrow
import qualified DataFrame.IO.Arrow.Internal as DataFrameArrowInternal
import DataFrame.Internal.DataFrame (DataFrame, dataframeDimensions)
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Sql.Internal.Backend (SqlBackend (..), SqlException (..))
import qualified DataFrame.Sql.Internal.Backend as Sql
import DataFrame.Sql.Internal.DuckDB (readAndDestroyError)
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
import DataFrame.Sql.Quote (ducksql, sql, sqlFrag)

-- * Connection Management

data OwnedDuckDB = OwnedDuckDB
    { ownedEnv :: !FFI.DuckDBV2EnvironmentHandle
    , ownedInst :: !FFI.DuckDBV2InstanceHandle
    }

data ScanFunPtrs = ScanFunPtrs
    { scanBindPtr :: !(FunPtr BindCbRaw)
    , scanInitPtr :: !(FunPtr InitGlobalCbRaw)
    , scanExecPtr :: !(FunPtr ExecCbRaw)
    }

-- | Thread-safe DuckDB V2 connection handle with per-connection Arrow slot
data Connection = Connection
    { connHandle :: !FFI.DuckDBV2ConnectionHandle
    , connFactory :: !FFI.DuckDBV2FactoryHandle
    , connOwned :: !(Maybe OwnedDuckDB)
    , connScanName :: !Text
    , connLock :: !(MVar ())
    , connInterruptLock :: !(MVar ())
    , connOwner :: !(IORef (Maybe ThreadId))
    , connClosed :: !(IORef Bool)
    , connScanPtrs :: !(IORef (Maybe ScanFunPtrs))
    , connSlots :: !(IORef (Int64, IM.IntMap ArrowSlot))
    }

-- | Open a DuckDB connection (use 'openMemory' for an in-memory database).
open :: FilePath -> IO Connection
open path = mask $ \restore -> do
    env <- createEnvironment
    inst <-
        restore (createInstance env path)
            `onException` destroyEnvironment env
    rawConn <-
        restore (createConnection inst)
            `onException` (destroyInstance inst >> destroyEnvironment env)
    factory <-
        restore (getConnectionFactory rawConn)
            `onException` (destroyConnection rawConn >> destroyInstance inst >> destroyEnvironment env)
    lock <- newMVar ()
    intLock <- newMVar ()
    ownerRef <- newIORef Nothing
    closedRef <- newIORef False
    scanRef <- newIORef Nothing
    slotsRef <- newIORef (1, IM.empty)
    pure
        ( Connection
            { connHandle = rawConn
            , connFactory = factory
            , connOwned = Just (OwnedDuckDB env inst)
            , connScanName = "_df_arrow_scan"
            , connLock = lock
            , connInterruptLock = intLock
            , connOwner = ownerRef
            , connClosed = closedRef
            , connScanPtrs = scanRef
            , connSlots = slotsRef
            }
        )

-- | Open an in-memory DuckDB connection without magic @":memory:"@ strings.
openMemory :: IO Connection
openMemory = open ":memory:"

-- | Wrap an existing @duckdb-ffi@ 'FFI.DuckDBV2ConnectionHandle' (caller
wrapConnection :: FFI.DuckDBV2ConnectionHandle -> IO Connection
wrapConnection rawConn = do
    factory <- getConnectionFactory rawConn
    u <- (fromIntegral . hashUnique <$> newUnique) :: IO Word
    lock <- newMVar ()
    intLock <- newMVar ()
    ownerRef <- newIORef Nothing
    closedRef <- newIORef False
    scanRef <- newIORef Nothing
    slotsRef <- newIORef (1, IM.empty)
    pure
        ( Connection
            { connHandle = rawConn
            , connFactory = factory
            , connOwned = Nothing
            , connScanName = "_df_arrow_scan_w" <> T.pack (show u)
            , connLock = lock
            , connInterruptLock = intLock
            , connOwner = ownerRef
            , connClosed = closedRef
            , connScanPtrs = scanRef
            , connSlots = slotsRef
            }
        )

-- | Run an action while holding the connection lock, rejecting reentrant
withOpenConn :: Connection -> (Connection -> IO a) -> IO a
withOpenConn conn action = do
    me <- myThreadId
    mOwner <- readIORef (connOwner conn)
    when (mOwner == Just me) (throwIO ConnectionBusy)
    mask $ \restore -> do
        takeMVar (connLock conn)
        writeIORef (connOwner conn) (Just me)
        ( do
                closed <- readIORef (connClosed conn)
                when closed (throwIO ConnectionClosed)
                restore (action conn)
            )
            `finally` (writeIORef (connOwner conn) Nothing >> putMVar (connLock conn) ())

-- | Access the underlying @duckdb-ffi@ 'FFI.DuckDBV2ConnectionHandle' under the
withRawConnection ::
    Connection -> (FFI.DuckDBV2ConnectionHandle -> IO a) -> IO a
withRawConnection conn action =
    withOpenConn conn (action . connHandle)

-- | Interrupt an in-flight query on this connection from another thread. Safe
interrupt :: Connection -> IO ()
interrupt conn =
    withMVar (connInterruptLock conn) $ \() -> do
        closed <- readIORef (connClosed conn)
        unless closed $
            checkV2 "connection_interrupt" $
                FFI.c_duckdb_v2_connection_interrupt (connHandle conn)

-- | Close a DuckDB connection. Idempotent.
close :: Connection -> IO ()
close conn = do
    me <- myThreadId
    mOwner <- readIORef (connOwner conn)
    when (mOwner == Just me) (throwIO ConnectionBusy)
    mask_ $ do
        takeMVar (connLock conn)
        writeIORef (connOwner conn) (Just me)
        withMVar
            (connInterruptLock conn)
            ( \() -> do
                already <- readIORef (connClosed conn)
                unless already $ do
                    writeIORef (connClosed conn) True
                    case connOwned conn of
                        Nothing ->
                            -- Caller owns rawConn; do NOT free scan.
                            pure ()
                        Just owned -> do
                            destroyConnection (connHandle conn)
                            destroyInstance (ownedInst owned)
                            destroyEnvironment (ownedEnv owned)
                            mScan <- readIORef (connScanPtrs conn)
                            case mScan of
                                Nothing -> pure ()
                                Just ptrs -> do
                                    writeIORef (connScanPtrs conn) Nothing
                                    freeHaskellFunPtr (scanBindPtr ptrs)
                                    freeHaskellFunPtr (scanInitPtr ptrs)
                                    freeHaskellFunPtr (scanExecPtr ptrs)
            )
            `finally` (writeIORef (connOwner conn) Nothing >> putMVar (connLock conn) ())

-- | Open a DuckDB connection, run an action, and close it afterwards.
withConnection :: FilePath -> (Connection -> IO a) -> IO a
withConnection path = bracket (open path) close

-- | Open an in-memory DuckDB connection, run an action, and close it
withMemoryConnection :: (Connection -> IO a) -> IO a
withMemoryConnection = bracket openMemory close

-- | Set the process-wide default SQL connection to this DuckDB 'Connection'.
setDefaultConnection :: Connection -> IO ()
setDefaultConnection = Sql.setDefaultConnection

-- | Clear the process-wide default SQL connection.
clearDefaultConnection :: IO ()
clearDefaultConnection = Sql.clearDefaultConnection

-- | Inspect the currently configured default DuckDB 'Connection', if any.
getDefaultConnection :: IO (Maybe Connection)
getDefaultConnection = do
    mSome <- Sql.getDefaultConnection
    pure $ case mSome of
        Just (Sql.SomeConnection c) -> cast c
        Nothing -> Nothing

-- | Run an action with a temporary default connection, restoring the previous.
withDefaultConnection :: Connection -> IO a -> IO a
withDefaultConnection = Sql.withDefaultConnection

runOnDefaultConnection :: (Connection -> IO a) -> IO a
runOnDefaultConnection action = do
    mConn <- getDefaultConnection
    case mConn of
        Just conn -> action conn
        Nothing -> withMemoryConnection action

-- * Query Execution

-- | Execute a 'SqlQuery' on the default or fresh @":memory:"@ connection.
query :: SqlQuery -> IO DataFrame
query q = runOnDefaultConnection (`queryWith` q)

-- | Execute a 'SqlQuery' on an explicit 'Connection' using
queryWith :: Connection -> SqlQuery -> IO DataFrame
queryWith = queryWithPolicy DataFrameArrow.strictSqlImportPolicy

-- | Execute a 'SqlQuery' on an explicit 'Connection' with an explicit
queryWithPolicy ::
    DataFrameArrow.ImportPolicy -> Connection -> SqlQuery -> IO DataFrame
queryWithPolicy policy conn q =
    withOpenConn conn $ \c ->
        withPreparedQuery c q $ \renderedSql params ->
            executeArrowStreamWith
                c
                renderedSql
                params
                (DataFrameArrow.fromArrowStreamWith policy)

-- | Stream 'DataFrame' batches in bounded memory from an explicit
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
    withOpenConn conn $ \c ->
        withPreparedQuery c q $ \renderedSql params ->
            executeArrowStreamWith
                c
                renderedSql
                params
                (\s -> DataFrameArrow.forArrowStreamWith policy s onBatch)

-- | Strict left fold over 'DataFrame' batches from an explicit 'Connection'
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
    withOpenConn conn $ \c ->
        withPreparedQuery c q $ \renderedSql params ->
            executeArrowStreamWith
                c
                renderedSql
                params
                (\s -> DataFrameArrow.foldArrowStreamWith policy s z step)

-- | Execute a 'SqlQuery' and validate the resulting schema against @cols@.
queryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (TypedDataFrame cols)
queryTyped q = runOnDefaultConnection (`queryTypedWith` q)

-- | Execute a 'SqlQuery' on an explicit 'Connection' and validate @cols@.
queryTypedWith ::
    forall cols.
    (KnownSchema cols) =>
    Connection -> SqlQuery -> IO (TypedDataFrame cols)
queryTypedWith conn q = queryWith conn q >>= DT.freezeOrThrow @cols

-- | Like 'queryTyped', returning @Left err@ on schema mismatch.
tryQueryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTyped q = runOnDefaultConnection (`tryQueryTypedWith` q)

-- | Like 'queryTypedWith', returning @Left err@ on schema mismatch.
tryQueryTypedWith ::
    forall cols.
    (KnownSchema cols) =>
    Connection -> SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTypedWith conn q = DT.freezeWithError @cols <$> queryWith conn q

-- | Execute a DDL/DML statement on the default or fresh @":memory:"@ conn.
exec :: SqlQuery -> IO ()
exec q = runOnDefaultConnection (`execWith` q)

-- | Execute a DDL/DML statement on an explicit 'Connection'.
execWith :: Connection -> SqlQuery -> IO ()
execWith conn q =
    withOpenConn conn $ \c ->
        withPreparedQuery c q $ \renderedSql params ->
            withParsedStatement (connHandle c) renderedSql $ \stmtHandle ->
                withParamValues (connFactory c) params $ \vals ->
                    withArray vals $ \valsPtr ->
                        alloca $ \resPtr -> do
                            poke resPtr (FFI.DuckDBV2ResultHandle nullPtr)
                            (`finally` void (FFI.c_duckdb_v2_result_destroy resPtr)) $ do
                                checkV2 "statement_execute" $
                                    FFI.c_duckdb_v2_statement_execute
                                        (connHandle c)
                                        stmtHandle
                                        (ConstPtr nullPtr)
                                        (ConstPtr valsPtr)
                                        (fromIntegral (length vals))
                                        resPtr
                                res <- peek resPtr
                                alloca $ \rowsPtr ->
                                    checkV2 "result_drain" $
                                        FFI.c_duckdb_v2_result_drain res rowsPtr

instance SqlBackend Connection where
    backendQuery = queryWith
    backendForBatches = forQueryBatches
    backendFoldBatches = foldQueryWith
    backendExec = execWith

-- * Arrow Stream Execution (Preserves Schema on 0-Row Results)

executeArrowStreamWith ::
    Connection ->
    Text ->
    [SqlParam] ->
    (Ptr DataFrameArrowInternal.ArrowArrayStream -> IO a) ->
    IO a
executeArrowStreamWith conn renderedSql params consumeStream =
    withParsedStatement (connHandle conn) renderedSql $ \stmtHandle ->
        withParamValues (connFactory conn) params $ \vals ->
            withArray vals $ \valsPtr ->
                alloca $ \resPtr ->
                    allocaBytes DataFrameArrowInternal.arrowArrayStreamSize $ \streamPtr -> do
                        poke resPtr (FFI.DuckDBV2ArrowResultHandle nullPtr)
                        fillBytes streamPtr 0 DataFrameArrowInternal.arrowArrayStreamSize
                        mask $ \restore ->
                            ( ( do
                                    checkV2 "statement_execute_arrow" $
                                        FFI.c_duckdb_v2_statement_execute_arrow
                                            (connHandle conn)
                                            stmtHandle
                                            (ConstPtr nullPtr)
                                            (ConstPtr valsPtr)
                                            (fromIntegral (length vals))
                                            0
                                            resPtr
                                    checkV2 "arrow_result_to_arrow_c_stream" $
                                        FFI.c_duckdb_v2_arrow_result_to_arrow_c_stream
                                            resPtr
                                            (castPtr streamPtr)
                                    restore (consumeStream (castPtr streamPtr))
                              )
                                `finally` DataFrameArrowInternal.releaseStreamIfLive
                                    (castPtr streamPtr)
                            )
                                `finally` void (FFI.c_duckdb_v2_arrow_result_destroy resPtr)

withParsedStatement ::
    FFI.DuckDBV2ConnectionHandle ->
    Text ->
    (FFI.DuckDBV2SqlStatementHandle -> IO a) ->
    IO a
withParsedStatement rawConn sqlText action = do
    let utf8 = TE.encodeUtf8 sqlText
    when (BS.elem 0 utf8) $
        throwIO (DuckDBBackendError "parse_sql" "SQL query contains embedded NUL byte")
    BS.useAsCString utf8 $ \cSql ->
        alloca $ \iterPtr -> do
            poke iterPtr (FFI.DuckDBV2StatementIteratorHandle nullPtr)
            (`finally` void (FFI.c_duckdb_v2_statement_iterator_destroy iterPtr)) $ do
                checkV2 "parse_sql" $
                    FFI.c_duckdb_v2_parse_sql rawConn (ConstPtr cSql) 0 iterPtr
                iter <- peek iterPtr
                alloca $ \stmtPtr -> do
                    poke stmtPtr (FFI.DuckDBV2SqlStatementHandle nullPtr)
                    (`finally` void (FFI.c_duckdb_v2_sql_statement_destroy stmtPtr)) $ do
                        checkV2 "statement_iterator_next" $
                            FFI.c_duckdb_v2_statement_iterator_next iter stmtPtr
                        stmt@(FFI.DuckDBV2SqlStatementHandle rawStmt) <- peek stmtPtr
                        when (rawStmt == nullPtr) $
                            throwIO (DuckDBBackendError "parse_sql" "empty SQL query")
                        alloca $ \extraPtr -> do
                            poke extraPtr (FFI.DuckDBV2SqlStatementHandle nullPtr)
                            (`finally` void (FFI.c_duckdb_v2_sql_statement_destroy extraPtr)) $ do
                                checkV2 "statement_iterator_next" $
                                    FFI.c_duckdb_v2_statement_iterator_next iter extraPtr
                                FFI.DuckDBV2SqlStatementHandle rawExtra <- peek extraPtr
                                when (rawExtra /= nullPtr) $
                                    throwIO
                                        ( DuckDBBackendError
                                            "parse_sql"
                                            "multi-statement SQL queries are not supported; execute one statement at a time"
                                        )
                        action stmt

-- * Parameter Encoding (DuckDB V2 Values)

withParamValues ::
    FFI.DuckDBV2FactoryHandle ->
    [SqlParam] ->
    ([FFI.DuckDBV2ValueHandle] -> IO a) ->
    IO a
withParamValues factory = go []
  where
    go acc [] action = action (reverse acc)
    go acc (p : ps) action =
        bracket (encodeParam factory p) destroyValue $ \v ->
            go (v : acc) ps action

destroyValue :: FFI.DuckDBV2ValueHandle -> IO ()
destroyValue v =
    alloca $ \p -> do
        poke p v
        void (FFI.c_duckdb_v2_value_destroy p)

encodeParam ::
    FFI.DuckDBV2FactoryHandle -> SqlParam -> IO FFI.DuckDBV2ValueHandle
encodeParam factory ParamNull =
    -- Unreachable via withPreparedQuery (which emits inline " NULL "), kept for
    bracket
        (createLogicalType factory FFI.DuckDBV2LogicalTypeIdVarchar)
        destroyLogicalType
        $ \t ->
            createValue "value_create_null" $
                FFI.c_duckdb_v2_value_create_null factory t
encodeParam factory (ParamBool b) =
    createValue "value_create_bool" $
        FFI.c_duckdb_v2_value_create_bool factory (if b then 1 else 0)
encodeParam factory (ParamInt64 n) =
    createValue "value_create_bigint" $
        FFI.c_duckdb_v2_value_create_bigint factory n
encodeParam factory (ParamWord64 w) =
    createValue "value_create_ubigint" $
        FFI.c_duckdb_v2_value_create_ubigint factory w
encodeParam factory (ParamDouble d) =
    createValue "value_create_double" $
        FFI.c_duckdb_v2_value_create_double factory (CDouble d)
encodeParam factory (ParamText txt) =
    withDuckStr (TE.encodeUtf8 txt) $ \strPtr ->
        createValue "value_create_varchar" $
            FFI.c_duckdb_v2_value_create_varchar factory (ConstPtr strPtr)
encodeParam factory (ParamBytes bs) =
    withDuckStr bs $ \strPtr ->
        createValue "value_create_blob" $
            FFI.c_duckdb_v2_value_create_blob factory (ConstPtr strPtr)
encodeParam factory (ParamDay d) = do
    let rawDays = diffDays d (fromGregorian 1970 1 1)
    when
        ( rawDays <= fromIntegral (minBound :: Int32)
            || rawDays >= fromIntegral (maxBound :: Int32)
        )
        $ throwIO
            ( DuckDBBackendError
                "value_create_date"
                ("Day out of DuckDB DATE range: " <> T.pack (show d))
            )
    createValue "value_create_date" $
        FFI.c_duckdb_v2_value_create_date factory (fromIntegral rawDays :: Int32)
encodeParam factory (ParamUTCTime t) = do
    let rawMicros :: Integer
        rawMicros = floor (toRational (utcTimeToPOSIXSeconds t) * 1_000_000)
    when
        ( rawMicros <= fromIntegral (minBound :: Int64)
            || rawMicros >= fromIntegral (maxBound :: Int64)
        )
        $ throwIO
            ( DuckDBBackendError
                "value_create_timestamp_tz"
                ("UTCTime out of DuckDB TIMESTAMPTZ range: " <> T.pack (show t))
            )
    createValue "value_create_timestamp_tz" $
        FFI.c_duckdb_v2_value_create_timestamp_tz
            factory
            (fromIntegral rawMicros :: Int64)
encodeParam factory (ParamTimeOfDay tod) = do
    let rawMicros :: Integer
        rawMicros = diffTimeToPicoseconds (timeOfDayToTime tod) `div` 1_000_000
    when (rawMicros < 0 || rawMicros > 86_400_000_000) $
        throwIO
            ( DuckDBBackendError
                "value_create_time"
                ("TimeOfDay out of DuckDB TIME range: " <> T.pack (show tod))
            )
    createValue "value_create_time" $
        FFI.c_duckdb_v2_value_create_time factory (fromIntegral rawMicros :: Int64)
encodeParam factory (ParamDiffTime dt) = do
    let rawMicros :: Integer
        rawMicros = diffTimeToPicoseconds dt `div` 1_000_000
    when
        ( rawMicros < fromIntegral (minBound :: Int64)
            || rawMicros > fromIntegral (maxBound :: Int64)
        )
        $ throwIO
            ( DuckDBBackendError
                "value_create_interval"
                ("DiffTime out of DuckDB INTERVAL microsecond range: " <> T.pack (show dt))
            )
    with (FFI.DuckDBV2IntervalT 0 0 (fromIntegral rawMicros :: Int64)) $ \ivPtr ->
        createValue "value_create_interval" $
            FFI.c_duckdb_v2_value_create_interval factory (ConstPtr ivPtr)

createValue ::
    Text ->
    ( Ptr FFI.DuckDBV2ValueHandle ->
      Ptr FFI.DuckDBV2ErrorInfoHandle ->
      IO FFI.DuckDBV2Error
    ) ->
    IO FFI.DuckDBV2ValueHandle
createValue label call =
    alloca $ \vPtr -> do
        poke vPtr (FFI.DuckDBV2ValueHandle nullPtr)
        checkV2 label (call vPtr)
        peek vPtr

-- * Query Rendering & Scoped In-Memory DataFrame Registration

data ArrowSlot = ArrowSlot
    { slotSchema :: !(Ptr FFI.ArrowSchema)
    , slotArray :: !(Ptr FFI.ArrowArray)
    , slotRows :: !Int64
    , slotImporters :: !(IORef [IORef (Maybe FFI.DuckDBV2ArrowImporterHandle)])
    }

allocArrowSlot ::
    IORef (Int64, IM.IntMap ArrowSlot) ->
    Ptr FFI.ArrowSchema ->
    Ptr FFI.ArrowArray ->
    Int64 ->
    IO (Int64, ArrowSlot)
allocArrowSlot slotsRef sPtr aPtr nRows = do
    impsRef <- newIORef []
    let slot = ArrowSlot sPtr aPtr nRows impsRef
    slotId <- atomicModifyIORef' slotsRef $ \(nextId, m) ->
        ((nextId + 1, IM.insert (fromIntegral nextId) slot m), nextId)
    pure (slotId, slot)

releaseArrowSlot ::
    IORef (Int64, IM.IntMap ArrowSlot) -> Int64 -> ArrowSlot -> IO ()
releaseArrowSlot slotsRef slotId slot = do
    atomicModifyIORef' slotsRef $ \(nextId, m) ->
        ((nextId, IM.delete (fromIntegral slotId) m), ())
    imps <- readIORef (slotImporters slot)
    forM_ imps destroyImporterRef

lookupArrowSlot ::
    IORef (Int64, IM.IntMap ArrowSlot) -> Int64 -> IO ArrowSlot
lookupArrowSlot slotsRef slotId = do
    (_, m) <- readIORef slotsRef
    case IM.lookup (fromIntegral slotId) m of
        Just slot -> pure slot
        Nothing ->
            throwIO
                ( DuckDBBackendError
                    "arrow_scan"
                    ("expired or unknown DataFrame slot " <> T.pack (show slotId))
                )

destroyImporterRef :: IORef (Maybe FFI.DuckDBV2ArrowImporterHandle) -> IO ()
destroyImporterRef ref = do
    mImp <- readIORef ref
    case mImp of
        Nothing -> pure ()
        Just imp -> do
            writeIORef ref Nothing
            alloca $ \p -> do
                poke p imp
                void (FFI.c_duckdb_v2_arrow_importer_destroy p)

withPreparedQuery ::
    Connection ->
    SqlQuery ->
    (Text -> [SqlParam] -> IO a) ->
    IO a
withPreparedQuery conn (SqlQuery parts) action = do
    when (any isTablePart parts) (ensureArrowScanRegistered conn)
    go (1 :: Int) [] [] parts
  where
    isTablePart (SqlTablePart _) = True
    isTablePart _ = False

    go _ chunksRev paramsRev [] =
        action (T.concat (reverse chunksRev)) (reverse paramsRev)
    go pIdx chunksRev paramsRev (SqlLit txt : rest) =
        go pIdx (txt : chunksRev) paramsRev rest
    go pIdx chunksRev paramsRev (SqlParamPart ParamNull : rest) =
        -- Emit space-delimited untyped SQL NULL so DuckDB infers the target
        go pIdx (" NULL " : chunksRev) paramsRev rest
    go pIdx chunksRev paramsRev (SqlParamPart param : rest) =
        let placeholder = "$" <> T.pack (show pIdx)
         in go
                (pIdx + 1)
                (placeholder : chunksRev)
                (param : paramsRev)
                rest
    go pIdx chunksRev paramsRev (SqlTablePart df : rest) =
        withArrowTableExpr conn df $ \tableExpr ->
            go pIdx (tableExpr : chunksRev) paramsRev rest

withArrowTableExpr :: Connection -> DataFrame -> (Text -> IO a) -> IO a
withArrowTableExpr conn df action = do
    let (nRows, nCols) = dataframeDimensions df
    when (nCols == 0) $
        throwIO EmptyTableSplice
    DataFrameArrow.withArrowBatch df $ \schemaPtr arrayPtr ->
        bracket
            ( allocArrowSlot
                (connSlots conn)
                (castPtr schemaPtr)
                (castPtr arrayPtr)
                (fromIntegral nRows)
            )
            (uncurry (releaseArrowSlot (connSlots conn)))
            $ \(slotId, _) ->
                action (connScanName conn <> "(" <> T.pack (show slotId) <> "::BIGINT)")

-- * Direct V2 Table Function Registration (_df_arrow_scan)

type BindCbRaw =
    FFI.DuckDBV2FunctionBindInfoHandle ->
    FFI.DuckDBV2TableFunctionBindInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    Ptr FFI.DuckDBV2ErrorInfoHandle ->
    IO ()

type InitGlobalCbRaw =
    FFI.DuckDBV2TableFunctionInitGlobalInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    Ptr FFI.DuckDBV2ErrorInfoHandle ->
    IO ()

type ExecCbRaw =
    FFI.DuckDBV2TableFunctionExecInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    Ptr FFI.DuckDBV2ErrorInfoHandle ->
    IO ()

foreign import ccall "wrapper"
    mkBindCb :: BindCbRaw -> IO (FunPtr BindCbRaw)

foreign import ccall "wrapper"
    mkInitGlobalCb :: InitGlobalCbRaw -> IO (FunPtr InitGlobalCbRaw)

foreign import ccall "wrapper"
    mkExecCb :: ExecCbRaw -> IO (FunPtr ExecCbRaw)

foreign export ccall "df_duckdb_free_stable_ptr"
    freeOpaqueStablePtr :: Ptr () -> IO ()

foreign import ccall "&df_duckdb_free_stable_ptr"
    pFreeOpaqueStablePtr :: FunPtr (Ptr () -> IO ())

freeOpaqueStablePtr :: Ptr () -> IO ()
freeOpaqueStablePtr p =
    when (p /= nullPtr) $
        freeStablePtr (castPtrToStablePtr p :: StablePtr ())

setOpaqueState ::
    ( Ptr FFI.DuckDBV2Opaque ->
      Ptr FFI.DuckDBV2ErrorInfoHandle ->
      IO FFI.DuckDBV2Error
    ) ->
    a ->
    IO ()
setOpaqueState setter val = do
    sp <- newStablePtr val
    let opaque =
            FFI.DuckDBV2Opaque
                (castPtr (castStablePtrToPtr sp))
                (FFI.DuckDBV2OpaqueDestroyFn (castFunPtr pFreeOpaqueStablePtr))
                (FFI.DuckDBV2OpaqueEqualsFn nullFunPtr)
    with opaque $ \oPtr ->
        checkV2 "set_opaque_state" (setter oPtr) `onException` freeStablePtr sp

getOpaqueState ::
    (Ptr (Ptr a) -> Ptr FFI.DuckDBV2ErrorInfoHandle -> IO FFI.DuckDBV2Error) ->
    IO b
getOpaqueState getter =
    alloca $ \pPtr -> do
        poke pPtr nullPtr
        checkV2 "get_opaque_state" (getter pPtr)
        raw <- peek pPtr
        when (raw == nullPtr) $
            throwIO (DuckDBBackendError "get_opaque_state" "NULL callback state pointer")
        deRefStablePtr (castPtrToStablePtr (castPtr raw))

runCallback :: Ptr FFI.DuckDBV2ErrorInfoHandle -> IO () -> IO ()
runCallback errPtr action =
    action `catch` \(ex :: SomeException) -> do
        mBytes <-
            try @SomeException (evaluate (TE.encodeUtf8 (T.pack (displayException ex))))
        let msgBytes = fromRight "Haskell callback exception" mBytes
        void (try @SomeException (reportCallbackErrorBytes errPtr msgBytes))

reportCallbackErrorBytes ::
    Ptr FFI.DuckDBV2ErrorInfoHandle -> BS.ByteString -> IO ()
reportCallbackErrorBytes errPtr msgBytes =
    when (errPtr /= nullPtr) $ do
        errH@(FFI.DuckDBV2ErrorInfoHandle raw) <- peek errPtr
        when (raw /= nullPtr) $ do
            void (FFI.c_duckdb_v2_error_info_set_code errH FFI.DuckDBV2ErrorInputInvalid)
            withDuckStr msgBytes $ \strPtr ->
                void (FFI.c_duckdb_v2_error_info_set_text errH (ConstPtr strPtr))

ensureArrowScanRegistered :: Connection -> IO ()
ensureArrowScanRegistered conn = do
    mExisting <- readIORef (connScanPtrs conn)
    case mExisting of
        Just _ -> pure ()
        Nothing -> mask $ \restore -> do
            let slotsRef = connSlots conn
                factory = connFactory conn
            bindFp <-
                mkBindCb
                    (\bi tbi ctx err -> runCallback err (arrowScanBind slotsRef bi tbi ctx))
            initFp <-
                mkInitGlobalCb
                    (\ii ctx err -> runCallback err (arrowScanInitGlobal slotsRef ii ctx))
                    `onException` freeHaskellFunPtr bindFp
            execFp <-
                mkExecCb (\ei ctx err -> runCallback err (arrowScanExec ei ctx))
                    `onException` (freeHaskellFunPtr initFp >> freeHaskellFunPtr bindFp)
            let freeFps = do
                    freeHaskellFunPtr bindFp
                    freeHaskellFunPtr initFp
                    freeHaskellFunPtr execFp
            restore
                ( alloca $ \tfPtr -> do
                    poke tfPtr (FFI.DuckDBV2TableFunctionHandle nullPtr)
                    (`finally` void (FFI.c_duckdb_v2_table_function_destroy tfPtr)) $ do
                        checkV2 "table_function_create" $
                            FFI.c_duckdb_v2_table_function_create factory tfPtr
                        tf <- peek tfPtr
                        withDuckIdent (connScanName conn) $ \namePtr ->
                            checkV2 "table_function_set_name" $
                                FFI.c_duckdb_v2_table_function_set_name tf (ConstPtr namePtr)
                        alloca $ \sigPtr -> do
                            poke sigPtr (FFI.DuckDBV2FunctionSignatureHandle nullPtr)
                            checkV2 "table_function_get_signature" $
                                FFI.c_duckdb_v2_table_function_get_signature tf sigPtr
                            sig <- peek sigPtr
                            bracket
                                (createLogicalType factory FFI.DuckDBV2LogicalTypeIdBigInt)
                                destroyLogicalType
                                $ \bigIntType ->
                                    withDuckIdent "slot" $ \slotIdentPtr ->
                                        checkV2 "function_signature_add_parameter" $
                                            FFI.c_duckdb_v2_function_signature_add_parameter
                                                sig
                                                (ConstPtr slotIdentPtr)
                                                bigIntType
                                                (FFI.DuckDBV2ValueHandle nullPtr)
                                                FFI.DuckDBV2FunctionParameterKindStandard
                        checkV2 "table_function_set_bind_callback" $
                            FFI.c_duckdb_v2_table_function_set_bind_callback
                                tf
                                (FFI.DuckDBV2TableFunctionBindCallbackFn (castFunPtr bindFp))
                        checkV2 "table_function_set_init_global_callback" $
                            FFI.c_duckdb_v2_table_function_set_init_global_callback
                                tf
                                (FFI.DuckDBV2TableFunctionInitGlobalCallbackFn (castFunPtr initFp))
                        checkV2 "table_function_set_exec_callback" $
                            FFI.c_duckdb_v2_table_function_set_exec_callback
                                tf
                                (FFI.DuckDBV2TableFunctionExecCallbackFn (castFunPtr execFp))
                        checkV2 "connection_register_table_function" $
                            FFI.c_duckdb_v2_connection_register_table_function (connHandle conn) tf
                )
                `onException` freeFps
            writeIORef (connScanPtrs conn) (Just (ScanFunPtrs bindFp initFp execFp))

arrowScanBind ::
    IORef (Int64, IM.IntMap ArrowSlot) ->
    FFI.DuckDBV2FunctionBindInfoHandle ->
    FFI.DuckDBV2TableFunctionBindInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    IO ()
arrowScanBind slotsRef bindInfo tableBindInfo ctx = do
    slotId <- readBindBigIntArg bindInfo 0
    slot <- lookupArrowSlot slotsRef slotId
    bracket
        (createArrowImporter ctx (slotSchema slot))
        destroyArrowImporter
        $ \imp ->
            bracket
                (getImporterSchema imp)
                destroySchema
                $ \dSchema -> do
                    colCount <- getSchemaCount dSchema
                    forM_ [0 .. colCount - 1] $ \idx ->
                        alloca $ \namePtr ->
                            alloca $ \typePtr -> do
                                poke typePtr (FFI.DuckDBV2LogicalTypeHandle nullPtr)
                                checkV2 "schema_get_field" $
                                    FFI.c_duckdb_v2_schema_get_field
                                        dSchema
                                        idx
                                        namePtr
                                        typePtr
                                (`finally` destroyLogicalTypePtr typePtr) $ do
                                    colType <- peek typePtr
                                    checkV2 "bind_add_result_column" $
                                        FFI.c_duckdb_v2_table_function_bind_add_result_column
                                            tableBindInfo
                                            (ConstPtr namePtr)
                                            colType
    checkV2 "bind_set_cardinality" $
        FFI.c_duckdb_v2_table_function_bind_set_cardinality
            tableBindInfo
            (fromIntegral (max 0 (slotRows slot)))
            1
    setOpaqueState
        (FFI.c_duckdb_v2_function_bind_set_bind_data bindInfo)
        slotId

arrowScanInitGlobal ::
    IORef (Int64, IM.IntMap ArrowSlot) ->
    FFI.DuckDBV2TableFunctionInitGlobalInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    IO ()
arrowScanInitGlobal slotsRef initInfo ctx = do
    slotId <-
        getOpaqueState
            (FFI.c_duckdb_v2_table_function_init_global_get_bind_data initInfo)
    checkV2 "init_global_set_max_threads" $
        FFI.c_duckdb_v2_table_function_init_global_set_max_threads initInfo 1
    slot <- lookupArrowSlot slotsRef slotId
    (imp, impRef) <- mask_ $ do
        imp' <- createArrowImporter ctx (slotSchema slot)
        ref <- newIORef (Just imp')
        atomicModifyIORef' (slotImporters slot) $ \xs -> (ref : xs, ())
        pure (imp', ref)
    checkV2 "arrow_importer_append" $
        FFI.c_duckdb_v2_arrow_importer_append imp (slotArray slot) 0 1
    setOpaqueState
        (FFI.c_duckdb_v2_table_function_init_global_set_global_state initInfo)
        impRef

arrowScanExec ::
    FFI.DuckDBV2TableFunctionExecInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    IO ()
arrowScanExec execInfo _ctx = do
    impRef <-
        getOpaqueState
            (FFI.c_duckdb_v2_table_function_exec_get_global_state execInfo)
    mImp <- readIORef impRef
    case mImp of
        Nothing -> pure ()
        Just imp ->
            alloca $ \chunkPtr -> do
                poke chunkPtr (FFI.DuckDBV2DataChunkHandle nullPtr)
                checkV2 "arrow_importer_next_chunk" $
                    FFI.c_duckdb_v2_arrow_importer_next_chunk imp chunkPtr
                chunk@(FFI.DuckDBV2DataChunkHandle rawChunk) <- peek chunkPtr
                if rawChunk == nullPtr
                    then destroyImporterRef impRef
                    else (`finally` destroyDataChunkPtr chunkPtr) $ do
                        outChunk <- getExecOutputChunk execInfo
                        nCols <- getChunkVectorCount chunk
                        nRows <- getChunkSize chunk
                        forM_ [0 .. nCols - 1] $ \colIdx -> do
                            srcVec <- getChunkVector chunk colIdx
                            dstVec <- getChunkVector outChunk colIdx
                            checkV2 "vector_reference" $
                                FFI.c_duckdb_v2_vector_reference dstVec srcVec
                        when (nCols > 0) $ do
                            firstDstVec <- getChunkVector outChunk 0
                            checkV2 "vector_set_size" $
                                FFI.c_duckdb_v2_vector_set_size firstDstVec nRows

-- * Low-Level DuckDB V2 FFI Helpers

checkV2 ::
    Text -> (Ptr FFI.DuckDBV2ErrorInfoHandle -> IO FFI.DuckDBV2Error) -> IO ()
checkV2 label call =
    alloca $ \errPtr -> do
        poke errPtr (FFI.DuckDBV2ErrorInfoHandle nullPtr)
        (`finally` void (FFI.c_duckdb_v2_error_info_destroy errPtr)) $ do
            rc <- call errPtr
            when (rc /= FFI.DuckDBV2ErrorNone) $ do
                msg <- readAndDestroyError errPtr
                throwIO (DuckDBBackendError label msg)

withDuckStr :: BS.ByteString -> (Ptr FFI.DuckDBV2Str -> IO a) -> IO a
withDuckStr bs action =
    BS.useAsCStringLen bs $ \(ptr, len) ->
        with (FFI.DuckDBV2Str (ConstPtr ptr) (fromIntegral len)) action

withDuckFilePath :: FilePath -> (Ptr FFI.DuckDBV2Str -> IO a) -> IO a
withDuckFilePath path action = do
    when ('\0' `elem` path) $
        throwIO
            (DuckDBBackendError "open" "DuckDB file path contains embedded NUL byte")
    enc <- getFileSystemEncoding
    withCStringLen enc path $ \(ptr, len) ->
        with (FFI.DuckDBV2Str (ConstPtr ptr) (fromIntegral len)) action

catalogAliasFromPath :: FilePath -> Text
catalogAliasFromPath path =
    let fileName = reverse (takeWhile (\c -> c /= '/' && c /= '\\') (reverse path))
        stem =
            case break (== '.') fileName of
                ("", _) -> fileName
                (s, _) -> s
        sanitized = map (\c -> if isAlphaNum c || c == '_' then c else '_') stem
        prefixed = case sanitized of
            [] -> "_df_db"
            (c : _) | isAlpha c || c == '_' -> sanitized
            _ -> '_' : sanitized
        lowered = map toLower prefixed
     in if lowered `elem` ["memory", "temp", "system"]
            then T.pack ("_df_" ++ prefixed)
            else T.pack prefixed

withDuckIdent :: Text -> (Ptr FFI.DuckDBV2IdentifierT -> IO a) -> IO a
withDuckIdent txt action =
    BS.useAsCStringLen (TE.encodeUtf8 txt) $ \(ptr, len) ->
        with
            (FFI.DuckDBV2IdentifierT (FFI.DuckDBV2Str (ConstPtr ptr) (fromIntegral len)))
            action

createEnvironment :: IO FFI.DuckDBV2EnvironmentHandle
createEnvironment =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2EnvironmentHandle nullPtr)
        checkV2 "environment_create" (FFI.c_duckdb_v2_environment_create p)
        peek p

destroyEnvironment :: FFI.DuckDBV2EnvironmentHandle -> IO ()
destroyEnvironment env =
    alloca $ \p -> do
        poke p env
        void (FFI.c_duckdb_v2_environment_destroy p)

createInstance ::
    FFI.DuckDBV2EnvironmentHandle -> FilePath -> IO FFI.DuckDBV2InstanceHandle
createInstance env path = do
    inst <-
        alloca $ \p -> do
            poke p (FFI.DuckDBV2InstanceHandle nullPtr)
            checkV2 "instance_create" (FFI.c_duckdb_v2_instance_create env p)
            peek p
    unless (null path || path == ":memory:") $
        let alias = catalogAliasFromPath path
         in withDuckIdent
                alias
                ( \aliasPtr ->
                    withDuckFilePath path $ \pathPtr -> do
                        checkV2 "instance_attach" $
                            FFI.c_duckdb_v2_instance_attach
                                inst
                                (ConstPtr aliasPtr)
                                (ConstPtr pathPtr)
                                (FFI.DuckDBV2AttachOptionsHandle nullPtr)
                                0
                        checkV2 "instance_set_default" $
                            FFI.c_duckdb_v2_instance_set_default inst (ConstPtr aliasPtr)
                )
                `onException` destroyInstance inst
    pure inst

destroyInstance :: FFI.DuckDBV2InstanceHandle -> IO ()
destroyInstance inst =
    alloca $ \p -> do
        poke p inst
        void (FFI.c_duckdb_v2_instance_destroy p)

createConnection ::
    FFI.DuckDBV2InstanceHandle -> IO FFI.DuckDBV2ConnectionHandle
createConnection inst =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2ConnectionHandle nullPtr)
        checkV2 "connection_create" (FFI.c_duckdb_v2_connection_create inst p)
        peek p

destroyConnection :: FFI.DuckDBV2ConnectionHandle -> IO ()
destroyConnection c =
    alloca $ \p -> do
        poke p c
        void (FFI.c_duckdb_v2_connection_destroy p)

getConnectionFactory ::
    FFI.DuckDBV2ConnectionHandle -> IO FFI.DuckDBV2FactoryHandle
getConnectionFactory c =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2FactoryHandle nullPtr)
        checkV2 "connection_get_factory" (FFI.c_duckdb_v2_connection_get_factory c p)
        peek p

createLogicalType ::
    FFI.DuckDBV2FactoryHandle ->
    FFI.DuckDBV2LogicalTypeId ->
    IO FFI.DuckDBV2LogicalTypeHandle
createLogicalType factory typeId =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2LogicalTypeHandle nullPtr)
        checkV2 "factory_create_type_from_id" $
            FFI.c_duckdb_v2_factory_create_type_from_id
                factory
                typeId
                (ConstPtr nullPtr)
                (ConstPtr nullPtr)
                0
                p
        peek p

destroyLogicalType :: FFI.DuckDBV2LogicalTypeHandle -> IO ()
destroyLogicalType t =
    alloca $ \p -> do
        poke p t
        void (FFI.c_duckdb_v2_logical_type_destroy p)

readBindBigIntArg ::
    FFI.DuckDBV2FunctionBindInfoHandle -> FFI.DuckDBIdx -> IO Int64
readBindBigIntArg bindInfo idx =
    alloca $ \valPtr -> do
        poke valPtr (FFI.DuckDBV2ValueHandle nullPtr)
        checkV2 "function_bind_get_arg_value" $
            FFI.c_duckdb_v2_function_bind_get_arg_value bindInfo idx valPtr
        (`finally` void (FFI.c_duckdb_v2_value_destroy valPtr)) $ do
            val <- peek valPtr
            alloca $ \outPtr -> do
                checkV2 "value_get_bigint" $
                    FFI.c_duckdb_v2_value_get_bigint val outPtr
                peek outPtr

createArrowImporter ::
    FFI.DuckDBV2ContextHandle ->
    Ptr FFI.ArrowSchema ->
    IO FFI.DuckDBV2ArrowImporterHandle
createArrowImporter ctx schemaPtr =
    alloca $ \impPtr -> do
        poke impPtr (FFI.DuckDBV2ArrowImporterHandle nullPtr)
        checkV2 "arrow_importer_create" $
            FFI.c_duckdb_v2_arrow_importer_create ctx schemaPtr 0 impPtr
        peek impPtr

destroyArrowImporter :: FFI.DuckDBV2ArrowImporterHandle -> IO ()
destroyArrowImporter imp =
    alloca $ \p -> do
        poke p imp
        void (FFI.c_duckdb_v2_arrow_importer_destroy p)

getImporterSchema ::
    FFI.DuckDBV2ArrowImporterHandle -> IO FFI.DuckDBV2SchemaHandle
getImporterSchema imp =
    alloca $ \sPtr -> do
        poke sPtr (FFI.DuckDBV2SchemaHandle nullPtr)
        checkV2 "arrow_importer_get_schema" $
            FFI.c_duckdb_v2_arrow_importer_get_schema imp sPtr
        peek sPtr

destroySchema :: FFI.DuckDBV2SchemaHandle -> IO ()
destroySchema s =
    alloca $ \p -> do
        poke p s
        void (FFI.c_duckdb_v2_schema_destroy p)

getSchemaCount :: FFI.DuckDBV2SchemaHandle -> IO FFI.DuckDBIdx
getSchemaCount s =
    alloca $ \cPtr -> do
        checkV2 "schema_get_count" $ FFI.c_duckdb_v2_schema_get_count s cPtr
        peek cPtr

destroyLogicalTypePtr :: Ptr FFI.DuckDBV2LogicalTypeHandle -> IO ()
destroyLogicalTypePtr p = void (FFI.c_duckdb_v2_logical_type_destroy p)

destroyDataChunkPtr :: Ptr FFI.DuckDBV2DataChunkHandle -> IO ()
destroyDataChunkPtr p = void (FFI.c_duckdb_v2_data_chunk_destroy p)

getExecOutputChunk ::
    FFI.DuckDBV2TableFunctionExecInfoHandle -> IO FFI.DuckDBV2DataChunkHandle
getExecOutputChunk execInfo =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2DataChunkHandle nullPtr)
        checkV2 "table_function_exec_get_output_chunk" $
            FFI.c_duckdb_v2_table_function_exec_get_output_chunk execInfo p
        peek p

getChunkVectorCount :: FFI.DuckDBV2DataChunkHandle -> IO FFI.DuckDBIdx
getChunkVectorCount chunk =
    alloca $ \p -> do
        checkV2 "data_chunk_get_vector_count" $
            FFI.c_duckdb_v2_data_chunk_get_vector_count chunk p
        peek p

getChunkSize :: FFI.DuckDBV2DataChunkHandle -> IO FFI.DuckDBIdx
getChunkSize chunk =
    alloca $ \p -> do
        checkV2 "data_chunk_get_size" $ FFI.c_duckdb_v2_data_chunk_get_size chunk p
        peek p

getChunkVector ::
    FFI.DuckDBV2DataChunkHandle -> FFI.DuckDBIdx -> IO FFI.DuckDBV2VectorHandle
getChunkVector chunk idx =
    alloca $ \p -> do
        poke p (FFI.DuckDBV2VectorHandle nullPtr)
        checkV2 "data_chunk_get_vector" $
            FFI.c_duckdb_v2_data_chunk_get_vector chunk idx p
        peek p
