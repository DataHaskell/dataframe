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
    forceFrameSpine,
    prepareColumnFreeze,
    withColumnBuffers,
 )
import DataFrame.IO.Parquet.Reader.FFI (withWorkerScratch)
import DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    applyPostDecodePlan,
 )
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Scheduler (
    WorkItem (..),
    runWorkQueue,
    runWorkQueueWith,
 )
import DataFrame.IO.Parquet.Reader.Slice (splitLargeChunksAtPages)
import DataFrame.IO.Parquet.Reader.Types (
    ColumnPlan (..),
    PageSlice (..),
    ReadPlan (..),
 )
import DataFrame.IO.Parquet.Thrift (FileMetadata)
import DataFrame.IO.Utils.RandomAccess (runReaderIO, withMMappedFile)
import DataFrame.Internal.Column (Column)
import DataFrame.Internal.DataFrame (DataFrame (..))

-- | Map a Parquet file read-only, parse its footer, and decode its columns.
readParquetFile :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetFile opts path =
    withMMappedFile path $ \bytes ->
        runReaderIO parseFileMetadata bytes >>= \m -> decodeParquet opts m bytes

-- | Decode a Parquet file from a contiguous byte vector using its metadata.
decodeParquet ::
    ParquetReadOptions -> FileMetadata -> VS.Vector Word8 -> IO DataFrame
decodeParquet opts metadata bytes =
    evaluate . forceFrameSpine =<< do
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
    assembleDataFrame
        plan
        (VB.map (emptyColumnForLayout . (.layout)) plan.columnPlans)

-- | Wrap decoded column vectors into a 'DataFrame' without copying.
assembleDataFrame :: ReadPlan -> VB.Vector Column -> DataFrame
assembleDataFrame plan frozenColumns =
    DataFrame
        { columns = frozenColumns
        , columnIndices =
            Map.fromList
                [ (colPlan.columnName, colIdx)
                | (colIdx, colPlan) <- zip [0 ..] (VB.toList plan.columnPlans)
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
    let nCols = VB.length plan.columnPlans
        decodeItems =
            [ WorkItem
                { weight = slice.uncompressedBytes
                , run = \scratch -> decodeSliceInto bytes scratch colPlan buffer sliceIdx
                }
            | colIdx <- [0 .. nCols - 1]
            , let colPlan = plan.columnPlans VB.! colIdx
            , let buffer = buffers VB.! colIdx
            , (sliceIdx, slice) <- zip [0 ..] (VB.toList colPlan.slices)
            ]
    runWorkQueueWith useParallel withWorkerScratch decodeItems
    prepared <-
        VB.zipWithM (prepareColumnFreeze plan.totalRows) plan.columnPlans buffers
    frozenColumns <- VBM.new nCols
    let spliceItems = concatMap fst (VB.toList prepared)
        finalizeItems =
            [ WorkItem
                { weight = VB.sum (VB.map (.uncompressedBytes) colPlan.slices)
                , run = snd (prepared VB.! colIdx) >>= VBM.write frozenColumns colIdx
                }
            | colIdx <- [0 .. nCols - 1]
            , let colPlan = plan.columnPlans VB.! colIdx
            ]
    runWorkQueue useParallel spliceItems
    runWorkQueue useParallel finalizeItems
    VB.unsafeFreeze frozenColumns
