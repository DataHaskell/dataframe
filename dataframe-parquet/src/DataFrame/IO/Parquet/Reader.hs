{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader (
    readParquetFile,
    decodeParquet,
) where

import Control.Exception (evaluate)
import qualified Data.Map as Map
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Metadata (parseFileMetadata)
import DataFrame.IO.Parquet.Reader.Buffer (
    ColumnBuffer,
    decodeSliceInto,
    emptyColumnForLayout,
    freezeIntoColumn,
    withColumnBuffers,
 )
import DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    applyPostDecodePlan,
 )
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..), runWorkQueue)
import DataFrame.IO.Parquet.Reader.Slice (splitLargeChunksAtPages)
import DataFrame.IO.Parquet.Reader.Types (
    ColumnPlan (..),
    PageSlice (..),
    ReadPlan (..),
    WorkerScratch,
 )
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
        frame <- decodeParquet opts metadata bytes
        evaluate frame

-- | Decode a Parquet file from a contiguous byte vector using its metadata.
decodeParquet ::
    ParquetReadOptions -> FileMetadata -> VS.Vector Word8 -> IO DataFrame
decodeParquet opts metadata bytes = do
    let basePlan = buildReadPlan opts metadata
    if basePlan.totalRows == 0
        then pure (applyPostDecodePlan basePlan.postDecode (emptyDataFrame basePlan))
        else do
            plan <-
                if opts.parallel
                    then splitLargeChunksAtPages bytes basePlan
                    else pure basePlan
            withColumnBuffers plan $ \buffers -> do
                frozenColumns <- runDecodePlan opts.parallel bytes plan buffers
                pure
                    (applyPostDecodePlan plan.postDecode (assembleDataFrame plan frozenColumns))

-- | Build an empty 'DataFrame' whose columns match every planned output type.
emptyDataFrame :: ReadPlan -> DataFrame
emptyDataFrame plan =
    assembleDataFrame plan (VB.map emptyCol plan.columnPlans)
  where
    emptyCol :: ColumnPlan -> Column
    emptyCol colPlan = emptyColumnForLayout colPlan.layout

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
    let parFreeze = useParallel && VB.length plan.columnPlans == 1
        freezeItems =
            [ WorkItem
                { weight = VB.sum (VB.map (.uncompressedBytes) colPlan.slices)
                , run = \() -> do
                    column <- freezeIntoColumn parFreeze plan.totalRows colPlan buffer
                    VBM.write frozenColumns colPlan.columnIndex column
                }
            | (colPlan, buffer) <- paired
            ]
    runWorkQueue useParallel ($ ()) freezeItems
    VB.unsafeFreeze frozenColumns

withWorkerScratch :: (Ptr WorkerScratch -> IO ()) -> IO ()
withWorkerScratch = undefined
