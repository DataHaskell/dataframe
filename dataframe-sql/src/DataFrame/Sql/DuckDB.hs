{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

-- | DuckDB execution backend for @dataframe-sql@.
module DataFrame.Sql.DuckDB (
    -- * Connections
    Connection,
    open,
    close,
    withConnection,
    wrapConnection,
    withRawConnection,
    setDefaultConnection,
    clearDefaultConnection,
    getDefaultConnection,
    withDefaultConnection,

    -- * Query execution (dynamic 'DataFrame')
    query,
    queryWith,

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
    sqlUnchecked,
    sqlFrag,
    SqlQuery (..),
    SqlFragment (..),
    SqlPart (..),
    SqlParam (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    unsafeRaw,
) where

import Control.Concurrent.MVar (MVar, newMVar, withMVar)
import Control.Exception (bracket, finally, mask, mask_)
import Control.Monad (forM_, unless, void, when)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.Int (Int64)
import qualified Data.IntMap.Strict as IM
import Data.Text (Text)
import qualified Data.Text as T
import Foreign (
    Ptr,
    alloca,
    allocaBytes,
    castPtr,
    castPtrToStablePtr,
    castStablePtrToPtr,
    deRefStablePtr,
    fillBytes,
    freeStablePtr,
    newStablePtr,
    nullPtr,
    peek,
    poke,
    withArray,
 )
import Foreign.C.ConstPtr (ConstPtr (..))

import qualified Database.DuckDB.FFI.V2 as FFI
import Database.DuckDB.Simple (Query (..))
import qualified Database.DuckDB.Simple as Duck
import qualified Database.DuckDB.Simple.Internal as DuckInternal
import qualified Database.DuckDB.Simple.LogicalRep as DuckLogical
import Database.DuckDB.Simple.ToField (FieldBinding, toField)
import Database.DuckDB.Simple.ToRow (ToRow (..))
import Database.DuckDB.Simple.Types (Null (..))
import qualified Database.DuckDB.Simple.V2.Registration as DuckReg

import qualified DataFrame.IO.Arrow as DataFrameArrow
import qualified DataFrame.IO.Arrow.Internal as DataFrameArrowInternal
import DataFrame.Internal.DataFrame (DataFrame, dataframeDimensions)
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Sql.Internal.DuckDB (readAndDestroyError)
import DataFrame.Sql.Query (
    SqlFragment (..),
    SqlParam (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    unsafeRaw,
 )
import DataFrame.Sql.Quote (sql, sqlFrag, sqlUnchecked)

-- * Connection Management

-- | Thread-safe DuckDB connection handle with per-connection Arrow slot state.
data Connection = Connection
    { connRaw :: !Duck.Connection
    , connLock :: !(MVar ())
    , connScanRegistered :: !(IORef Bool)
    , connSlots :: !(IORef (Int64, IM.IntMap ArrowSlot))
    }

-- | Open a DuckDB connection (use @":memory:"@ for an in-memory database).
open :: FilePath -> IO Connection
open path = Duck.open path >>= wrapConnection

-- | Wrap an existing @duckdb-simple@ 'Duck.Connection'.
wrapConnection :: Duck.Connection -> IO Connection
wrapConnection raw = do
    lock <- newMVar ()
    regRef <- newIORef False
    slotsRef <- newIORef (1, IM.empty)
    pure (Connection raw lock regRef slotsRef)

-- | Access the underlying @duckdb-simple@ 'Duck.Connection' under the lock.
withRawConnection :: Connection -> (Duck.Connection -> IO a) -> IO a
withRawConnection conn action =
    withMVar (connLock conn) (\() -> action (connRaw conn))

-- | Close a DuckDB connection.
close :: Connection -> IO ()
close conn = withMVar (connLock conn) (\() -> Duck.close (connRaw conn))

-- | Open a DuckDB connection, run an action, and close it afterwards.
withConnection :: FilePath -> (Connection -> IO a) -> IO a
withConnection path = bracket (open path) close

foreign import ccall unsafe "df_sql_get_default_conn_ref"
    c_get_default_conn_ref :: IO (Ptr ())

foreign import ccall unsafe "df_sql_cas_default_conn_ref"
    c_cas_default_conn_ref :: Ptr () -> IO (Ptr ())

getDefaultConnectionRef :: IO (IORef (Maybe Connection))
getDefaultConnectionRef = do
    ptr <- c_get_default_conn_ref
    if ptr /= nullPtr
        then deRefStablePtr (castPtrToStablePtr ptr)
        else mask_ $ do
            ref <- newIORef Nothing
            sp <- newStablePtr ref
            let cand = castStablePtrToPtr sp
            winner <- c_cas_default_conn_ref cand
            if winner == cand
                then pure ref
                else do
                    freeStablePtr sp
                    deRefStablePtr (castPtrToStablePtr winner)

-- | Set the default DuckDB 'Connection' used by 'query' and 'exec'.
setDefaultConnection :: Connection -> IO ()
setDefaultConnection conn = do
    ref <- getDefaultConnectionRef
    atomicModifyIORef' ref (const (Just conn, ()))

-- | Clear the default DuckDB 'Connection', restoring per-call behavior.
clearDefaultConnection :: IO ()
clearDefaultConnection = do
    ref <- getDefaultConnectionRef
    atomicModifyIORef' ref (const (Nothing, ()))

-- | Inspect the currently configured default DuckDB 'Connection', if any.
getDefaultConnection :: IO (Maybe Connection)
getDefaultConnection = getDefaultConnectionRef >>= readIORef

-- | Run an action with a temporary default connection, restoring the previous.
withDefaultConnection :: Connection -> IO a -> IO a
withDefaultConnection conn action = do
    ref <- getDefaultConnectionRef
    bracket
        (atomicModifyIORef' ref (Just conn,))
        (\old -> atomicModifyIORef' ref (const (old, ())))
        (const action)

runOnDefaultConnection :: (Connection -> IO a) -> IO a
runOnDefaultConnection action = do
    mConn <- getDefaultConnection
    case mConn of
        Just conn -> action conn
        Nothing -> withConnection ":memory:" action

-- * Query Execution

-- | Execute a 'SqlQuery' on the default or fresh @":memory:"@ connection.
query :: SqlQuery -> IO DataFrame
query q = runOnDefaultConnection (`queryWith` q)

-- | Execute a 'SqlQuery' on an explicit 'Connection' via Arrow C Stream.
queryWith :: Connection -> SqlQuery -> IO DataFrame
queryWith conn q =
    withMVar (connLock conn) $ \() ->
        withPreparedQuery conn q $ \renderedSql params ->
            executeArrowStream (connRaw conn) renderedSql params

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
    withMVar (connLock conn) $ \() ->
        withPreparedQuery conn q $ \renderedSql params -> do
            _ <- Duck.execute (connRaw conn) (Query renderedSql) (ParamList params)
            pure ()

-- * Arrow Stream Execution (Preserves Schema on 0-Row Results)

executeArrowStream :: Duck.Connection -> Text -> [FieldBinding] -> IO DataFrame
executeArrowStream rawConn renderedSql params =
    bracket (Duck.openStatement rawConn (Query renderedSql)) Duck.closeStatement $ \stmt -> do
        unless (null params) (Duck.bind stmt params)
        st <- readIORef (DuckInternal.statementState stmt)
        case st of
            DuckInternal.StatementClosed ->
                fail "dataframe-sql: statement is unexpectedly closed"
            DuckInternal.StatementOpen{DuckInternal.statementHandle = prepHandle} -> do
                bindings <- readIORef (DuckInternal.statementBindings stmt)
                let vals = map snd (IM.toAscList bindings)
                withArray vals $ \valsPtr ->
                    alloca $ \resPtr ->
                        allocaBytes DataFrameArrowInternal.arrowArrayStreamSize $ \streamPtr -> do
                            poke resPtr (FFI.DuckDBV2ArrowResultHandle nullPtr)
                            fillBytes streamPtr 0 DataFrameArrowInternal.arrowArrayStreamSize
                            mask $ \restore ->
                                ( ( do
                                        checkV2 "prepared_statement_execute_arrow" $
                                            FFI.c_duckdb_v2_prepared_statement_execute_arrow
                                                prepHandle
                                                (ConstPtr nullPtr)
                                                (ConstPtr valsPtr)
                                                (fromIntegral (length vals))
                                                0
                                                resPtr
                                        checkV2 "arrow_result_to_arrow_c_stream" $
                                            FFI.c_duckdb_v2_arrow_result_to_arrow_c_stream
                                                resPtr
                                                (castPtr streamPtr)
                                        restore (DataFrameArrow.fromArrowStream streamPtr)
                                  )
                                    `finally` DataFrameArrowInternal.releaseStreamIfLive
                                        (castPtr streamPtr)
                                )
                                    `finally` void (FFI.c_duckdb_v2_arrow_result_destroy resPtr)

-- * Parameter Encoding

newtype ParamList = ParamList [FieldBinding]

instance ToRow ParamList where
    toRow (ParamList xs) = xs

encodeParam :: SqlParam -> FieldBinding
encodeParam ParamNull = toField Null
encodeParam (ParamBool b) = toField b
encodeParam (ParamInt64 n) = toField n
encodeParam (ParamWord64 w) = toField w
encodeParam (ParamDouble d) = toField d
encodeParam (ParamText t) = toField t
encodeParam (ParamBytes bs) = toField bs
encodeParam (ParamDay d) = toField d
encodeParam (ParamUTCTime t) = toField t

-- * Query Rendering & Scoped In-Memory DataFrame Registration

data ArrowSlot = ArrowSlot
    { slotSchema :: !(Ptr FFI.ArrowSchema)
    , slotArray :: !(Ptr FFI.ArrowArray)
    , slotImporters :: !(IORef [IORef (Maybe FFI.DuckDBV2ArrowImporterHandle)])
    }

allocArrowSlot ::
    IORef (Int64, IM.IntMap ArrowSlot) ->
    Ptr FFI.ArrowSchema ->
    Ptr FFI.ArrowArray ->
    IO (Int64, ArrowSlot)
allocArrowSlot slotsRef sPtr aPtr = do
    impsRef <- newIORef []
    let slot = ArrowSlot sPtr aPtr impsRef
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
            fail ("dataframe-sql: expired or unknown DataFrame slot " ++ show slotId)

destroyImporterRef :: IORef (Maybe FFI.DuckDBV2ArrowImporterHandle) -> IO ()
destroyImporterRef ref = do
    mImp <- readIORef ref
    case mImp of
        Nothing -> pure ()
        Just imp -> do
            writeIORef ref Nothing
            alloca $ \p -> do
                poke p imp
                _ <- FFI.c_duckdb_v2_arrow_importer_destroy p
                pure ()

withPreparedQuery ::
    Connection ->
    SqlQuery ->
    (Text -> [FieldBinding] -> IO a) ->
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
    go pIdx chunksRev paramsRev (SqlParamPart param : rest) =
        let placeholder = "$" <> T.pack (show pIdx)
         in go
                (pIdx + 1)
                (placeholder : chunksRev)
                (encodeParam param : paramsRev)
                rest
    go pIdx chunksRev paramsRev (SqlTablePart df : rest) =
        withArrowTableExpr conn df $ \tableExpr ->
            go pIdx (tableExpr : chunksRev) paramsRev rest

withArrowTableExpr :: Connection -> DataFrame -> (Text -> IO a) -> IO a
withArrowTableExpr conn df action = do
    when (snd (dataframeDimensions df) == 0) $
        fail "dataframe-sql: cannot splice a 0-column DataFrame into a SQL query"
    DataFrameArrow.withArrowBatch df $ \schemaPtr arrayPtr ->
        bracket
            (allocArrowSlot (connSlots conn) (castPtr schemaPtr) (castPtr arrayPtr))
            (uncurry (releaseArrowSlot (connSlots conn)))
            $ \(slotId, _) ->
                action ("_df_arrow_scan(" <> T.pack (show slotId) <> "::BIGINT)")

ensureArrowScanRegistered :: Connection -> IO ()
ensureArrowScanRegistered conn = do
    already <- readIORef (connScanRegistered conn)
    unless already $ do
        let slotsRef = connSlots conn
            paramSpec =
                [ DuckReg.parameter
                    "slot"
                    (DuckLogical.TypeExpression "BIGINT")
                ]
            cbs =
                (DuckReg.tableCallbacks (arrowScanBind slotsRef) arrowScanExec)
                    { DuckReg.tableInitGlobalCallback =
                        Just (arrowScanInitGlobal slotsRef)
                    }
        DuckReg.registerTableFunction (connRaw conn) "_df_arrow_scan" paramSpec cbs
        writeIORef (connScanRegistered conn) True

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
    DuckReg.setCallbackState
        (FFI.c_duckdb_v2_function_bind_set_bind_data bindInfo)
        slotId

arrowScanInitGlobal ::
    IORef (Int64, IM.IntMap ArrowSlot) ->
    FFI.DuckDBV2TableFunctionInitGlobalInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    IO ()
arrowScanInitGlobal slotsRef initInfo ctx = do
    slotId <-
        DuckReg.getCallbackState
            (FFI.c_duckdb_v2_table_function_init_global_get_bind_data initInfo)
    checkV2 "init_global_set_max_threads" $
        FFI.c_duckdb_v2_table_function_init_global_set_max_threads initInfo 1
    slot <- lookupArrowSlot slotsRef slotId
    imp <- createArrowImporter ctx (slotSchema slot)
    impRef <- newIORef (Just imp)
    atomicModifyIORef' (slotImporters slot) $ \xs -> (impRef : xs, ())
    checkV2 "arrow_importer_append" $
        FFI.c_duckdb_v2_arrow_importer_append imp (slotArray slot) 0 1
    DuckReg.setCallbackState
        (FFI.c_duckdb_v2_table_function_init_global_set_global_state initInfo)
        impRef

arrowScanExec ::
    FFI.DuckDBV2TableFunctionExecInfoHandle ->
    FFI.DuckDBV2ContextHandle ->
    IO ()
arrowScanExec execInfo _ctx = do
    impRef <-
        DuckReg.getCallbackState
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
    String -> (Ptr FFI.DuckDBV2ErrorInfoHandle -> IO FFI.DuckDBV2Error) -> IO ()
checkV2 label call =
    alloca $ \errPtr -> do
        poke errPtr (FFI.DuckDBV2ErrorInfoHandle nullPtr)
        rc <- call errPtr
        when (rc /= FFI.DuckDBV2ErrorNone) $ do
            msg <- readAndDestroyError errPtr
            fail ("dataframe-sql (" ++ label ++ "): " ++ T.unpack msg)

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
        _ <- FFI.c_duckdb_v2_arrow_importer_destroy p
        pure ()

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
        _ <- FFI.c_duckdb_v2_schema_destroy p
        pure ()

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
