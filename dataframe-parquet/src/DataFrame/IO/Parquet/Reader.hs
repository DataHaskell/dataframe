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
import DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    applyReadOptions,
 )
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Types (
    ColumnPlan (..),
    PageSlice (..),
    ReadPlan (..),
 )
import DataFrame.IO.Parquet.Schema (emptyColumnForDescription)
import DataFrame.IO.Parquet.Thrift (FileMetadata)
import DataFrame.IO.Utils.RandomAccess (runReaderIO, withMMappedFile)
import DataFrame.Internal.Column (Column)
import DataFrame.Internal.DataFrame (DataFrame (..))
import Foreign.Ptr (Ptr)

-- | Opaque per-worker reusable C decompression and dictionary scratchpad.
data WorkerScratch

-- | Opaque upfront-allocated mutable buffer for one planned column.
data ColumnBuffer

-- | One unit of parallel decode work scheduled by descending weight.
data WorkItem = WorkItem
    { weight :: !Int
    , columnIndex :: !Int
    , run :: !(Ptr WorkerScratch -> IO ())
    }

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
            buffers <- allocateBuffers plan
            cols <- runDecodePlan opts.parallel bytes plan buffers
            pure (applyReadOptions plan.postOptions (assembleDataFrame plan cols))

-- | Build an empty 'DataFrame' whose columns match every planned output type.
emptyDataFrame :: ReadPlan -> DataFrame
emptyDataFrame plan =
    assembleDataFrame plan (VB.map emptyCol plan.columns)
  where
    emptyCol :: ColumnPlan -> Column
    emptyCol col =
        emptyColumnForDescription col.widenIntegers col.nativeHint col.description

-- | Wrap decoded column vectors into a 'DataFrame' without copying.
assembleDataFrame :: ReadPlan -> VB.Vector Column -> DataFrame
assembleDataFrame plan cols =
    DataFrame
        { columns = cols
        , columnIndices =
            Map.fromList
                [(col.columnName, col.columnIndex) | col <- VB.toList plan.columns]
        , dataframeDimensions = (plan.totalRows, VB.length cols)
        , derivingExpressions = Map.empty
        }

-- | Schedule all planned page slices and freeze each column as it completes.
runDecodePlan ::
    Bool ->
    VS.Vector Word8 ->
    ReadPlan ->
    VB.Vector ColumnBuffer ->
    IO (VB.Vector Column)
runDecodePlan useParallel bytes plan buffers = do
    outCols <- VBM.new (VB.length plan.columns)
    let items =
            [ WorkItem
                { weight = slice.uncompressedBytes
                , columnIndex = col.columnIndex
                , run = \scratch ->
                    decodeColumnSlice
                        bytes
                        scratch
                        col
                        (buffers VB.! col.columnIndex)
                        sliceIdx
                }
            | col <- VB.toList plan.columns
            , (sliceIdx, slice) <- zip [0 ..] (VB.toList col.slices)
            ]
        onColumnDone colIdx = do
            let col = plan.columns VB.! colIdx
                buf = buffers VB.! colIdx
            frozen <- freezeColumnBuffer useParallel plan.totalRows col buf
            VBM.write outCols colIdx frozen
    runWorkQueue useParallel (VB.length plan.columns) items onColumnDone
    VB.unsafeFreeze outCols

splitLargeChunksAtPages :: VS.Vector Word8 -> ReadPlan -> IO ReadPlan
splitLargeChunksAtPages = undefined

allocateBuffers :: ReadPlan -> IO (VB.Vector ColumnBuffer)
allocateBuffers = undefined

decodeColumnSlice ::
    VS.Vector Word8 -> Ptr WorkerScratch -> ColumnPlan -> ColumnBuffer -> Int -> IO ()
decodeColumnSlice = undefined

freezeColumnBuffer :: Bool -> Int -> ColumnPlan -> ColumnBuffer -> IO Column
freezeColumnBuffer = undefined

runWorkQueue :: Bool -> Int -> [WorkItem] -> (Int -> IO ()) -> IO ()
runWorkQueue = undefined
