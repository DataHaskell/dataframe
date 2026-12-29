{-# LANGUAGE BangPatterns #-}

-- | Arrow C Data & Stream Interface bridge for 'DataFrame'.
module DataFrame.IO.Arrow (
    -- * Phantom C struct tags
    ArrowSchema,
    ArrowArray,
    ArrowArrayStream,

    -- * Importing: Single RecordBatch
    fromArrowBatch,

    -- * Importing: Fold / Callback Producers
    ArrowFold,
    fromArrowFold,
    forArrowBatches,
    foldArrowBatches,

    -- * Importing: Arrow C Stream Interface
    ImportPolicy (..),
    DecimalPolicy (..),
    DuplicateColumnPolicy (..),
    defaultImportPolicy,
    strictSqlImportPolicy,
    fromArrowStream,
    fromArrowStreamWith,
    forArrowStream,
    forArrowStreamWith,
    foldArrowStream,
    foldArrowStreamWith,

    -- * Batch concatenation
    concatBatches,

    -- * Exporting: Bracketed (leak-safe)
    withArrowBatch,
    withArrowStream,

    -- * Errors
    ArrowException (..),

    -- * Low-level / FFI exports
    arrowToDataframe,
    dataframeToArrow,
    columnToArrow,
    releaseSchemaImpl,
    releaseArrayImpl,
    releaseStreamImpl,
) where

import Control.Exception (evaluate)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Foreign (Ptr)

import DataFrame.IO.Arrow.Concat (concatBatches)
import DataFrame.IO.Arrow.Export (
    columnToArrow,
    dataframeToArrow,
    releaseStreamImpl,
    withArrowBatch,
    withArrowStream,
 )
import DataFrame.IO.Arrow.Import (
    DecimalPolicy (..),
    DuplicateColumnPolicy (..),
    ImportPolicy (..),
    defaultImportPolicy,
    foldArrowStream,
    foldArrowStreamWith,
    fromArrowBatch,
    fromArrowStream,
    fromArrowStreamWith,
    strictSqlImportPolicy,
 )
import DataFrame.IO.Arrow.Internal (
    ArrowArray,
    ArrowArrayStream,
    ArrowException (..),
    ArrowSchema,
    releaseArrayImpl,
    releaseSchemaImpl,
 )
import DataFrame.Internal.DataFrame (DataFrame)

-- | A push-based Arrow batch fold (e.g. @duckdb-simple@'s @foldArrow@).
type ArrowFold acc schema array =
    acc -> (acc -> Ptr schema -> Ptr array -> IO acc) -> IO acc

-- | Backwards-compatible alias for 'fromArrowBatch'.
arrowToDataframe :: Ptr schema -> Ptr array -> IO DataFrame
arrowToDataframe = fromArrowBatch

-- | Strict left fold over 'DataFrame' batches from an Arrow fold producer.
foldArrowBatches ::
    ArrowFold acc schema array ->
    acc ->
    (acc -> DataFrame -> IO acc) ->
    IO acc
foldArrowBatches runFold z step =
    runFold z $ \ !acc schemaPtr arrayPtr -> do
        !df <- fromArrowBatch schemaPtr arrayPtr
        step acc df

-- | Stream 'DataFrame' batches in bounded memory from an Arrow fold producer.
forArrowBatches ::
    ArrowFold () schema array ->
    (DataFrame -> IO ()) ->
    IO ()
forArrowBatches runFold onBatch =
    foldArrowBatches runFold () (\() df -> onBatch df)

-- | Collect all batches from an Arrow fold producer into a single 'DataFrame'.
fromArrowFold :: ArrowFold () schema array -> IO DataFrame
fromArrowFold runFold = do
    batchesRef <- newIORef []
    runFold () $ \() schemaPtr arrayPtr -> do
        !df <- fromArrowBatch schemaPtr arrayPtr
        modifyIORef' batchesRef (df :)
    batches <- reverse <$> readIORef batchesRef
    evaluate (concatBatches batches)

-- | Stream 'DataFrame' batches in bounded memory from an @ArrowArrayStream@.
forArrowStream :: Ptr stream -> (DataFrame -> IO ()) -> IO ()
forArrowStream rawStream onBatch =
    foldArrowStream rawStream () (\() df -> onBatch df)

-- | Policy-aware streaming of 'DataFrame' batches from an @ArrowArrayStream@.
forArrowStreamWith ::
    ImportPolicy -> Ptr stream -> (DataFrame -> IO ()) -> IO ()
forArrowStreamWith policy rawStream onBatch =
    foldArrowStreamWith policy rawStream () (\() df -> onBatch df)
