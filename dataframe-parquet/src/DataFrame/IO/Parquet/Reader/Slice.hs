{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Slice (
    splitLargeChunksAtPages,
    sliceTargetBytes,
    maxSlicesPerChunk,
) where

import qualified Data.Vector as VB
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Reader.FFI (ChunkScanResult (..), scanChunk)
import DataFrame.IO.Parquet.Reader.Types
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))

-- | Target uncompressed byte budget per page slice for parallel work-stealing.
sliceTargetBytes :: Int
sliceTargetBytes = 4 * 1024 * 1024

-- | Upper bound on page slices emitted from a single column chunk.
maxSlicesPerChunk :: Int
maxSlicesPerChunk = 64

-- | Split large non-repeated column chunks at Parquet page boundaries.
splitLargeChunksAtPages :: VS.Vector Word8 -> ReadPlan -> IO ReadPlan
splitLargeChunksAtPages fileBytes plan = do
    cols <- VB.mapM splitColumn plan.columnPlans
    pure plan{columnPlans = cols}
  where
    splitColumn col = case (col.layout, col.description.colElementType) of
        (RepeatedColumn _, _) -> pure col
        (_, Nothing) -> pure col
        (_, Just physType)
            | VB.any needsSplit col.slices -> do
                let maxDef = col.description.maxDefinitionLevel
                parts <-
                    VB.mapM
                        (splitSlice (scanChunk fileBytes physType maxDef) (maxDef > 0))
                        col.slices
                pure col{slices = VB.concat (VB.toList parts)}
            | otherwise -> pure col

needsSplit :: PageSlice -> Bool
needsSplit slice = slice.uncompressedBytes >= sliceTargetBytes && slice.rowCount > 0

splitSlice ::
    (PageSlice -> IO ChunkScanResult) ->
    Bool ->
    PageSlice ->
    IO (VB.Vector PageSlice)
splitSlice scan nullable slice = case slice.pages of
    RawSlice _ _ | needsSplit slice -> do
        scanned <- scan slice
        case scanned of
            ScanSplittable dict headers ->
                pure $ case groupPages nullable slice dict headers of
                    Just parts@(_ : _ : _) -> VB.fromList parts
                    _ -> unchanged
            ScanUnsplittable -> pure unchanged
            -- Raw decoding drains the page stream and reports the exact error.
            ScanInvalid -> pure unchanged
    _ -> pure unchanged
  where
    unchanged = VB.singleton slice

data SliceAcc = SliceAcc
    { rows :: !Int
    , bytes :: !Int
    , reversedHeaders :: ![ParsedPageHeader]
    }

-- | Cut at the byte budget, preferring byte-aligned nullable boundaries.
groupPages ::
    Bool ->
    PageSlice ->
    Maybe ParsedPageHeader ->
    [ParsedPageHeader] ->
    Maybe [PageSlice]
groupPages nullable slice dict = go 0 1 empty
  where
    empty = SliceAcc 0 0 []
    go :: Int -> Int -> SliceAcc -> [ParsedPageHeader] -> Maybe [PageSlice]
    go offset _ acc [] = Just [emit offset acc]
    go offset number acc (header : rest)
        | header.uncompressedBytes > maxBound - acc.bytes = Nothing
        | cut = (emit offset next :) <$> go end (number + 1) empty rest
        | otherwise = go offset number next rest
      where
        next =
            SliceAcc
                (acc.rows + header.numValues)
                (acc.bytes + header.uncompressedBytes)
                (header : acc.reversedHeaders)
        end = offset + next.rows
        aligned = isBitmapAligned (slice.destinationRow + end)
        cut =
            next.bytes >= sliceTargetBytes
                && next.rows > 0
                && end < slice.rowCount
                && number < maxSlicesPerChunk
                && (not nullable || aligned || next.bytes >= 2 * sliceTargetBytes)
    emit :: Int -> SliceAcc -> PageSlice
    emit offset acc =
        let headers = reverse acc.reversedHeaders
            -- The first slice validates the dictionary even if it is unused.
            mDict =
                if offset == 0 || any ((== EncDict) . (.encoding)) headers
                    then dict
                    else Nothing
         in slice
                { pages = ParsedSlice mDict (VB.fromList headers)
                , destinationRow = slice.destinationRow + offset
                , rowCount = acc.rows
                , uncompressedBytes = acc.bytes
                }
