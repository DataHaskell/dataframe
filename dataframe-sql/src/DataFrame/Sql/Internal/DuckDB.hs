{-# LANGUAGE OverloadedStrings #-}

-- | Internal DuckDB V2 FFI helpers and compile-time SQL syntax validation.
module DataFrame.Sql.Internal.DuckDB (
    readAndDestroyError,
    validateSql,
) where

import Control.Exception (bracket, finally)
import Control.Monad (void)
import qualified Data.ByteString as BS
import Data.Text (Text)
import qualified Data.Text.Encoding as TE
import Foreign (Ptr, alloca, nullPtr, peek, poke)
import Foreign.C.ConstPtr (ConstPtr (..))

import qualified Database.DuckDB.FFI.V2 as FFI

-- | Validate single-statement SQL syntax using DuckDB's native V2 parser.
validateSql :: Text -> IO (Either Text ())
validateSql sqlText =
    let utf8 = TE.encodeUtf8 sqlText
     in if BS.elem 0 utf8
            then pure (Left "SQL query contains an embedded NUL byte")
            else withTempMemoryConnection $ \connHandle ->
                BS.useAsCString utf8 $ \cSql ->
                    alloca $ \iterPtr ->
                        alloca $ \errPtr -> do
                            poke iterPtr (FFI.DuckDBV2StatementIteratorHandle nullPtr)
                            poke errPtr (FFI.DuckDBV2ErrorInfoHandle nullPtr)
                            (`finally` void (FFI.c_duckdb_v2_statement_iterator_destroy iterPtr)) $ do
                                rc <-
                                    FFI.c_duckdb_v2_parse_sql
                                        connHandle
                                        (ConstPtr cSql)
                                        0
                                        iterPtr
                                        errPtr
                                if rc == FFI.DuckDBV2ErrorNone
                                    then do
                                        iter <- peek iterPtr
                                        drainIterator iter errPtr
                                    else Left <$> readAndDestroyError errPtr

withTempMemoryConnection ::
    (FFI.DuckDBV2ConnectionHandle -> IO (Either Text ())) ->
    IO (Either Text ())
withTempMemoryConnection action =
    alloca $ \envPtr ->
        alloca $ \instPtr ->
            alloca $ \connPtr ->
                alloca $ \errPtr -> do
                    poke envPtr (FFI.DuckDBV2EnvironmentHandle nullPtr)
                    poke instPtr (FFI.DuckDBV2InstanceHandle nullPtr)
                    poke connPtr (FFI.DuckDBV2ConnectionHandle nullPtr)
                    poke errPtr (FFI.DuckDBV2ErrorInfoHandle nullPtr)
                    (`finally` void (FFI.c_duckdb_v2_environment_destroy envPtr)) $ do
                        rcE <- FFI.c_duckdb_v2_environment_create envPtr errPtr
                        if rcE /= FFI.DuckDBV2ErrorNone
                            then Left <$> readAndDestroyError errPtr
                            else do
                                env <- peek envPtr
                                (`finally` void (FFI.c_duckdb_v2_instance_destroy instPtr)) $ do
                                    rcI <- FFI.c_duckdb_v2_instance_create env instPtr errPtr
                                    if rcI /= FFI.DuckDBV2ErrorNone
                                        then Left <$> readAndDestroyError errPtr
                                        else do
                                            inst <- peek instPtr
                                            (`finally` void (FFI.c_duckdb_v2_connection_destroy connPtr)) $ do
                                                rcC <- FFI.c_duckdb_v2_connection_create inst connPtr errPtr
                                                if rcC /= FFI.DuckDBV2ErrorNone
                                                    then Left <$> readAndDestroyError errPtr
                                                    else peek connPtr >>= action

drainIterator ::
    FFI.DuckDBV2StatementIteratorHandle ->
    Ptr FFI.DuckDBV2ErrorInfoHandle ->
    IO (Either Text ())
drainIterator iter errPtr =
    alloca $ \stmtPtr -> go stmtPtr (0 :: Int)
  where
    go stmtPtr n = do
        poke stmtPtr (FFI.DuckDBV2SqlStatementHandle nullPtr)
        poke errPtr (FFI.DuckDBV2ErrorInfoHandle nullPtr)
        rc <- FFI.c_duckdb_v2_statement_iterator_next iter stmtPtr errPtr
        if rc /= FFI.DuckDBV2ErrorNone
            then do
                msg <- readAndDestroyError errPtr
                _ <- FFI.c_duckdb_v2_sql_statement_destroy stmtPtr
                pure (Left msg)
            else do
                FFI.DuckDBV2SqlStatementHandle rawStmt <- peek stmtPtr
                if rawStmt == nullPtr
                    then checkStmtCount n
                    else do
                        _ <- FFI.c_duckdb_v2_sql_statement_destroy stmtPtr
                        go stmtPtr (n + 1)

    checkStmtCount 0 = pure (Left "empty SQL query")
    checkStmtCount 1 = pure (Right ())
    checkStmtCount _ =
        pure
            ( Left
                "multiple SQL statements in one [sql| ... |] quote are not supported"
            )

-- | Read and destroy a DuckDB V2 error info handle.
readAndDestroyError :: Ptr FFI.DuckDBV2ErrorInfoHandle -> IO Text
readAndDestroyError errPtr =
    bracket
        (peek errPtr)
        (const (FFI.c_duckdb_v2_error_info_destroy errPtr))
        $ \errHandle@(FFI.DuckDBV2ErrorInfoHandle rawPtr) ->
            if rawPtr == nullPtr
                then pure "unknown DuckDB error"
                else alloca $ \strPtr -> do
                    rc <- FFI.c_duckdb_v2_error_info_get_text errHandle strPtr
                    if rc /= FFI.DuckDBV2ErrorNone
                        then pure "failed to read DuckDB error text"
                        else do
                            FFI.DuckDBV2Str (ConstPtr p) len <- peek strPtr
                            if p == nullPtr || len == 0
                                then pure "unknown DuckDB error"
                                else do
                                    bs <-
                                        BS.packCStringLen
                                            (p, fromIntegral len)
                                    pure
                                        ( TE.decodeUtf8With
                                            (\_ _ -> Just '?')
                                            bs
                                        )
