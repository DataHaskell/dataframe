{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader (
    readParquetFile,
    decodeParquet,
) where

import qualified Data.Map as Map
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Metadata (parseFileMetadata)
import DataFrame.IO.Parquet.Reader.Buffer (
    ColumnBuffer,
    allocateColumnBuffers,
    decodeSliceInto,
    freezeIntoColumn,
 )
import DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    applyReadOptions,
 )
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..), runWorkQueue)
import DataFrame.IO.Parquet.Reader.Types (
    ColumnPlan (..),
    PageSlice (..),
    ReadPlan (..),
    WorkerScratch,
 )
import DataFrame.IO.Parquet.Schema (emptyColumnForDescription)
import DataFrame.IO.Parquet.Thrift (FileMetadata)
import DataFrame.IO.Utils.RandomAccess (runReaderIO, withMMappedFile)
import DataFrame.Internal.Column (Column)
import DataFrame.Internal.DataFrame (DataFrame (..))
import Foreign.Ptr (Ptr)

-- | Map a Parquet file read-only, parse its footer, and decode its columns.
readParquetFile :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetFile opts path =
    withMMappedFile path $ \bytes -> do
        metadata <- runReaderIO parseFileMetadata bytes
        decodeParquet opts metadata bytes

-- | Decode a Parquet file from a contiguous byte vector using its metadata.
decodeParquet ::
    ParquetReadOptions -> FileMetadata -> VS.Vector Word8 -> IO DataFrame
decodeParquet opts metadata bytes = do
    let basePlan = buildReadPlan opts metadata
    if basePlan.totalRows == 0
        then pure (applyReadOptions basePlan.postOptions (emptyDataFrame basePlan))
        else do
            plan <-
                if opts.parallel
                    then splitLargeChunksAtPages bytes basePlan
                    else pure basePlan
            buffers <- allocateColumnBuffers plan
            frozenColumns <- runDecodePlan opts.parallel bytes plan buffers
            pure (applyReadOptions plan.postOptions (assembleDataFrame plan frozenColumns))

-- | Build an empty 'DataFrame' whose columns match every planned output type.
emptyDataFrame :: ReadPlan -> DataFrame
emptyDataFrame plan =
    assembleDataFrame plan (VB.map emptyCol plan.columnPlans)
  where
    emptyCol :: ColumnPlan -> Column
    emptyCol colPlan =
        emptyColumnForDescription
            colPlan.widenIntegers
            colPlan.nativeHint
            colPlan.description

-- | Wrap decoded column vectors into a 'DataFrame' without copying.
assembleDataFrame :: ReadPlan -> VB.Vector Column -> DataFrame
assembleDataFrame plan frozenColumns =
    DataFrame
        { columns = frozenColumns
        , columnIndices =
            Map.fromList
                [ (colPlan.columnName, colPlan.columnIndex)
                | colPlan <- VB.toList plan.columnPlans
                ]
        , dataframeDimensions = (plan.totalRows, VB.length frozenColumns)
        , derivingExpressions = Map.empty
        }

-- | Decode all planned slices directly into buffers, then freeze each column.
runDecodePlan ::
    Bool ->
    VS.Vector Word8 ->
    ReadPlan ->
    VB.Vector ColumnBuffer ->
    IO (VB.Vector Column)
runDecodePlan useParallel bytes plan buffers = do
    let paired = VB.toList (VB.zip plan.columnPlans buffers)
        decodeItems =
            [ WorkItem
                { weight = slice.uncompressedBytes
                , run = \scratch -> decodeSliceInto bytes scratch colPlan buffer sliceIdx
                }
            | (colPlan, buffer) <- paired
            , (sliceIdx, slice) <- zip [0 ..] (VB.toList colPlan.slices)
            ]
    runWorkQueue useParallel withWorkerScratch decodeItems
    frozenColumns <- VBM.new (VB.length plan.columnPlans)
    let freezeItems =
            [ WorkItem
                { weight = VB.sum (VB.map (.uncompressedBytes) colPlan.slices)
                , run = \() -> do
                    column <- freezeIntoColumn useParallel plan.totalRows colPlan buffer
                    VBM.write frozenColumns colPlan.columnIndex column
                }
            | (colPlan, buffer) <- paired
            ]
    runWorkQueue useParallel ($ ()) freezeItems
    VB.unsafeFreeze frozenColumns

splitLargeChunksAtPages :: VS.Vector Word8 -> ReadPlan -> IO ReadPlan
splitLargeChunksAtPages = undefined

withWorkerScratch :: (Ptr WorkerScratch -> IO ()) -> IO ()
withWorkerScratch = undefined
