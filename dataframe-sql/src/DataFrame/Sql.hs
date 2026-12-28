{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

-- | Backend-agnostic SQL execution interface for @dataframe-sql@. Works
module DataFrame.Sql (
    -- * Backend abstraction
    SqlBackend (..),
    SomeConnection (..),
    SqlException (..),

    -- * Polymorphic execution (works on any 'SqlBackend')
    queryWith,
    forQueryBatches,
    foldQueryWith,
    execWith,
    queryTypedWith,
    tryQueryTypedWith,

    -- * Process-wide default backend connection
    setDefaultConnection,
    clearDefaultConnection,
    getDefaultConnection,
    withDefaultConnection,

    -- * Default-connection execution
    query,
    queryTyped,
    tryQueryTyped,
    forQueryBatchesDefault,
    foldQueryDefault,
    exec,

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
    sqlLit,
    unsafeRaw,
) where

import Control.Exception (Exception, bracket, mask_, throwIO)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Typeable (Typeable)
import Foreign (
    Ptr,
    castPtrToStablePtr,
    castStablePtrToPtr,
    deRefStablePtr,
    freeStablePtr,
    newStablePtr,
    nullPtr,
 )

import DataFrame.Internal.DataFrame (DataFrame)
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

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
import DataFrame.Sql.Quote (sql, sqlFrag, sqlUnchecked)

-- | Minimal interface implemented by SQL execution backends (DuckDB, ADBC
class SqlBackend conn where
    -- | Execute a 'SqlQuery' and collect all result batches into a 'DataFrame'.
    backendQuery :: conn -> SqlQuery -> IO DataFrame

    -- | Stream result batches in bounded memory, invoking the callback per
    backendForBatches :: conn -> SqlQuery -> (DataFrame -> IO ()) -> IO ()
    backendForBatches conn q onBatch = backendFoldBatches conn q () (\() df -> onBatch df)

    -- | Strict left fold over result batches in bounded memory.
    backendFoldBatches :: conn -> SqlQuery -> a -> (a -> DataFrame -> IO a) -> IO a
    backendFoldBatches conn q z step = backendQuery conn q >>= step z

    -- | Execute a DDL/DML statement that does not return rows.
    backendExec :: conn -> SqlQuery -> IO ()

-- | Execute a 'SqlQuery' on any 'SqlBackend', collecting all batches into a
queryWith :: (SqlBackend conn) => conn -> SqlQuery -> IO DataFrame
queryWith = backendQuery

-- | Stream 'DataFrame' batches in bounded memory from any 'SqlBackend'.
forQueryBatches ::
    (SqlBackend conn) => conn -> SqlQuery -> (DataFrame -> IO ()) -> IO ()
forQueryBatches = backendForBatches

-- | Strict left fold over 'DataFrame' batches from any 'SqlBackend'.
foldQueryWith ::
    (SqlBackend conn) => conn -> SqlQuery -> a -> (a -> DataFrame -> IO a) -> IO a
foldQueryWith = backendFoldBatches

-- | Execute a DDL/DML statement on any 'SqlBackend'.
execWith :: (SqlBackend conn) => conn -> SqlQuery -> IO ()
execWith = backendExec

-- | Structured exceptions raised by @dataframe-sql@ backends.
data SqlException
    = NoDefaultConnection
    | ConnectionBusy
    | ConnectionClosed
    | UnsupportedTableSplice !Text
    | EmptyTableSplice
    | DuckDBBackendError !Text !Text
    deriving (Eq)

instance Show SqlException where
    show NoDefaultConnection =
        "DataFrame.Sql: no default connection configured; call setDefaultConnection / withDefaultConnection or use queryWith"
    show ConnectionBusy =
        "DataFrame.Sql: connection is busy (concurrent or reentrant operation on the same connection)"
    show ConnectionClosed =
        "DataFrame.Sql: connection is closed"
    show (UnsupportedTableSplice backend) =
        "DataFrame.Sql."
            ++ T.unpack backend
            ++ ": FROM #{df} in-memory DataFrame splices are not supported by remote drivers; load via ADBC and join locally with DataFrame.Sql.DuckDB"
    show EmptyTableSplice =
        "dataframe-sql: cannot splice a 0-column DataFrame into a SQL query"
    show (DuckDBBackendError label msg) =
        "dataframe-sql (" ++ T.unpack label ++ "): " ++ T.unpack msg

instance Exception SqlException

-- | Existential wrapper for storing any 'SqlBackend' connection uniformly.
data SomeConnection
    = forall conn. (SqlBackend conn, Typeable conn) => SomeConnection !conn

instance SqlBackend SomeConnection where
    backendQuery (SomeConnection c) = backendQuery c
    backendForBatches (SomeConnection c) = backendForBatches c
    backendFoldBatches (SomeConnection c) = backendFoldBatches c
    backendExec (SomeConnection c) = backendExec c

-- | Execute a 'SqlQuery' on any 'SqlBackend' and validate the schema against
queryTypedWith ::
    forall cols conn.
    (KnownSchema cols, SqlBackend conn) =>
    conn -> SqlQuery -> IO (TypedDataFrame cols)
queryTypedWith conn q = queryWith conn q >>= DT.freezeOrThrow @cols

-- | Like 'queryTypedWith', returning @Left err@ on schema mismatch.
tryQueryTypedWith ::
    forall cols conn.
    (KnownSchema cols, SqlBackend conn) =>
    conn -> SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTypedWith conn q = DT.freezeWithError @cols <$> queryWith conn q

-- * Process-Wide Default Connection

foreign import ccall unsafe "df_sql_get_default_backend_ref"
    c_get_default_backend_ref :: IO (Ptr ())

foreign import ccall unsafe "df_sql_cas_default_backend_ref"
    c_cas_default_backend_ref :: Ptr () -> IO (Ptr ())

getDefaultBackendRef :: IO (IORef (Maybe SomeConnection))
getDefaultBackendRef = do
    ptr <- c_get_default_backend_ref
    if ptr /= nullPtr
        then deRefStablePtr (castPtrToStablePtr ptr)
        else mask_ $ do
            ref <- newIORef Nothing
            sp <- newStablePtr ref
            let cand = castStablePtrToPtr sp
            winner <- c_cas_default_backend_ref cand
            if winner == cand
                then pure ref
                else do
                    freeStablePtr sp
                    deRefStablePtr (castPtrToStablePtr winner)

-- | Set the default 'SqlBackend' connection used by 'query' and 'exec'.
setDefaultConnection :: (SqlBackend conn, Typeable conn) => conn -> IO ()
setDefaultConnection conn = do
    ref <- getDefaultBackendRef
    atomicModifyIORef' ref (const (Just (SomeConnection conn), ()))

-- | Clear the default 'SqlBackend' connection.
clearDefaultConnection :: IO ()
clearDefaultConnection = do
    ref <- getDefaultBackendRef
    atomicModifyIORef' ref (const (Nothing, ()))

-- | Inspect the currently configured default 'SqlBackend' connection, if any.
getDefaultConnection :: IO (Maybe SomeConnection)
getDefaultConnection = getDefaultBackendRef >>= readIORef

-- | Run an action with a temporary default 'SqlBackend' connection.
withDefaultConnection ::
    (SqlBackend conn, Typeable conn) => conn -> IO a -> IO a
withDefaultConnection conn action = do
    ref <- getDefaultBackendRef
    bracket
        (atomicModifyIORef' ref (Just (SomeConnection conn),))
        (\old -> atomicModifyIORef' ref (const (old, ())))
        (const action)

requireDefaultConnection :: IO SomeConnection
requireDefaultConnection = do
    mConn <- getDefaultConnection
    case mConn of
        Just conn -> pure conn
        Nothing -> throwIO NoDefaultConnection

-- | Execute a 'SqlQuery' on the configured default 'SqlBackend' connection.
query :: SqlQuery -> IO DataFrame
query q = requireDefaultConnection >>= (`queryWith` q)

-- | Execute a 'SqlQuery' on the default connection and validate @cols@.
queryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (TypedDataFrame cols)
queryTyped q = requireDefaultConnection >>= (`queryTypedWith` q)

-- | Like 'queryTyped', returning @Left err@ on schema mismatch.
tryQueryTyped ::
    forall cols.
    (KnownSchema cols) =>
    SqlQuery -> IO (Either Text (TypedDataFrame cols))
tryQueryTyped q = requireDefaultConnection >>= (`tryQueryTypedWith` q)

-- | Stream batches on the default connection.
forQueryBatchesDefault :: SqlQuery -> (DataFrame -> IO ()) -> IO ()
forQueryBatchesDefault q onBatch = do
    conn <- requireDefaultConnection
    forQueryBatches conn q onBatch

-- | Strict left fold over batches on the default connection.
foldQueryDefault :: SqlQuery -> a -> (a -> DataFrame -> IO a) -> IO a
foldQueryDefault q z step = do
    conn <- requireDefaultConnection
    foldQueryWith conn q z step

-- | Execute a DDL/DML statement on the configured default 'SqlBackend'
exec :: SqlQuery -> IO ()
exec q = requireDefaultConnection >>= (`execWith` q)
