{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Slice (
    splitLargeChunksAtPages,
    sliceTargetBytes,
    maxSlicesPerChunk,
) where

import Control.Monad (foldM)
import Data.Maybe (fromMaybe, isJust, isNothing)
import qualified Data.Vector as VB
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Reader.Types (
    ColumnLayout (..),
    ColumnPlan (..),
    PageEncoding (..),
    PageKind (..),
    PageSlice (..),
    ParsedPageHeader (..),
    ReadPlan (..),
 )
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.IO.Utils.RandomAccess (Range (Range))
import Foreign.Ptr (Ptr, plusPtr)

-- | Target uncompressed byte budget per page slice for parallel work-stealing.
sliceTargetBytes :: Int
sliceTargetBytes = 4 * 1024 * 1024

-- | Upper bound on page slices emitted from a single column chunk.
maxSlicesPerChunk :: Int
maxSlicesPerChunk = 64

data PageEntry
    = DictPage !Int !Int !ParsedPageHeader
    | DataPage !Int !Int !Int !ParsedPageHeader
    | OtherPage !Int !Int

data SliceAcc = SliceAcc
    { dictRange :: !(Maybe Range)
    , dictHeader :: !(Maybe ParsedPageHeader)
    , seenData :: !Bool
    , curStart :: !Int
    , curLen :: !Int
    , curUncomp :: !Int
    , curRowOff :: !Int
    , curRows :: !Int
    , totalRows :: !Int
    , curNeedsDict :: !Bool
    , curHeaders :: ![ParsedPageHeader]
    , emittedCount :: !Int
    , emitted :: ![PageSlice]
    }

-- | Split large non-repeated column chunks at Parquet page boundaries.
splitLargeChunksAtPages :: VS.Vector Word8 -> ReadPlan -> IO ReadPlan
splitLargeChunksAtPages bytes plan =
    VS.unsafeWith bytes $ \filePtr -> do
        let fileLen = VS.length bytes
        cols <- VB.mapM (splitColumnSlices filePtr fileLen) plan.columnPlans
        pure plan{columnPlans = cols}

splitColumnSlices :: Ptr Word8 -> Int -> ColumnPlan -> IO ColumnPlan
splitColumnSlices filePtr fileLen colPlan = case colPlan.layout of
    RepeatedColumn _ -> pure colPlan
    _
        | VB.all (not . needsSplit) colPlan.slices -> pure colPlan
        | otherwise -> do
            let maxDef = fromIntegral colPlan.description.maxDefinitionLevel :: Int
            parts <- VB.mapM (splitSlice filePtr fileLen maxDef) colPlan.slices
            pure colPlan{slices = VB.concat (VB.toList parts)}

needsSplit :: PageSlice -> Bool
needsSplit slice =
    slice.uncompressedBytes >= sliceTargetBytes && slice.rowCount > 0

splitSlice :: Ptr Word8 -> Int -> Int -> PageSlice -> IO (VB.Vector PageSlice)
splitSlice filePtr fileLen maxDef slice
    | not (needsSplit slice) = pure (VB.singleton slice)
    | otherwise = do
        mDictPage <- parseDictionaryHeader filePtr fileLen slice.dictionaryRange
        mPages <- scanPages filePtr fileLen maxDef slice.rowCount slice.dataRange
        let sliceWithDict = slice{dictionaryHeader = mDictPage}
        pure (fromMaybe (VB.singleton slice) (mPages >>= groupPages sliceWithDict))

parseDictionaryHeader ::
    Ptr Word8 -> Int -> Maybe Range -> IO (Maybe ParsedPageHeader)
parseDictionaryHeader _ _ Nothing = pure Nothing
parseDictionaryHeader filePtr fileLen (Just (Range startOff dictLen))
    | startOff < 0 || dictLen <= 0 || startOff + toInteger dictLen > toInteger fileLen =
        pure Nothing
    | otherwise = do
        let !startInt = fromInteger startOff :: Int
        mHdr <- parsePageHeader (filePtr `plusPtr` startInt) dictLen
        pure $ do
            hdr <- mHdr
            if hdr.pageKind == PageDictionary
                && hdr.headerBytes > 0
                && hdr.compressedBytes >= 0
                && hdr.uncompressedBytes >= 0
                && hdr.headerBytes <= dictLen
                && hdr.compressedBytes <= dictLen - hdr.headerBytes
                then Just hdr{payloadOffset = fromIntegral (startInt + hdr.headerBytes)}
                else Nothing

-- | Scan Parquet page headers via C Thrift parsing without decompressing pages.
scanPages :: Ptr Word8 -> Int -> Int -> Int -> Range -> IO (Maybe [PageEntry])
scanPages filePtr fileLen maxDef expectedRows (Range startOff dataLen)
    | startOff < 0 || dataLen <= 0 || startOff + toInteger dataLen > toInteger fileLen =
        pure Nothing
    | otherwise = go startInt expectedRows []
  where
    startInt = fromInteger startOff :: Int
    dataEnd = startInt + dataLen

    go :: Int -> Int -> [PageEntry] -> IO (Maybe [PageEntry])
    go !pos !remRows !acc
        | pos >= dataEnd = pure (Just (reverse acc))
        | otherwise = do
            let !remLen = dataEnd - pos
            mHdr <- parsePageHeader (filePtr `plusPtr` pos) remLen
            case mHdr >>= validateAndClassify maxDef pos remLen remRows of
                Nothing -> pure Nothing
                Just (entry, spanBytes, consumedRows) ->
                    go (pos + spanBytes) (remRows - consumedRows) (entry : acc)

validateAndClassify ::
    Int -> Int -> Int -> Int -> ParsedPageHeader -> Maybe (PageEntry, Int, Int)
validateAndClassify maxDef !pos !remLen !remRows rawHdr
    | rawHdr.headerBytes <= 0
        || rawHdr.compressedBytes < 0
        || rawHdr.uncompressedBytes < 0
        || rawHdr.headerBytes > remLen
        || rawHdr.compressedBytes > remLen - rawHdr.headerBytes =
        Nothing
    | otherwise = case hdr.pageKind of
        PageDictionary -> Just (DictPage pos spanBytes hdr, spanBytes, 0)
        PageIndex -> Just (OtherPage pos spanBytes, spanBytes, 0)
        PageData
            | maxDef > 0 && hdr.defEncoding /= EncRle -> Nothing
            | otherwise -> mkDataPage pos spanBytes remRows hdr
        PageDataV2
            | hdr.defByteLen < 0
                || hdr.repByteLen < 0
                || hdr.repByteLen > hdr.compressedBytes
                || hdr.defByteLen > hdr.compressedBytes - hdr.repByteLen
                || hdr.repByteLen > hdr.uncompressedBytes
                || hdr.defByteLen > hdr.uncompressedBytes - hdr.repByteLen ->
                Nothing
            | otherwise -> mkDataPage pos spanBytes remRows hdr
  where
    !spanBytes = rawHdr.headerBytes + rawHdr.compressedBytes
    !hdr = rawHdr{payloadOffset = fromIntegral (pos + rawHdr.headerBytes)}

mkDataPage ::
    Int -> Int -> Int -> ParsedPageHeader -> Maybe (PageEntry, Int, Int)
mkDataPage !pos !spanBytes !remRows hdr
    | hdr.numValues < 0 || hdr.numValues > remRows = Nothing
    | hdr.encoding /= EncPlain && hdr.encoding /= EncDict = Nothing
    | otherwise =
        let !n = hdr.numValues
         in Just (DataPage pos spanBytes n hdr, spanBytes, n)

-- | Fold scanned pages into balanced 'PageSlice's carrying parsed headers.
groupPages :: PageSlice -> [PageEntry] -> Maybe (VB.Vector PageSlice)
groupPages slice pages = do
    acc <- foldM step initAcc pages
    finish acc
  where
    Range startOff _ = slice.dataRange
    startInt = fromInteger startOff :: Int

    initAcc =
        SliceAcc
            { dictRange = slice.dictionaryRange
            , dictHeader = slice.dictionaryHeader
            , seenData = False
            , curStart = startInt
            , curLen = 0
            , curUncomp = 0
            , curRowOff = 0
            , curRows = 0
            , totalRows = 0
            , curNeedsDict = False
            , curHeaders = []
            , emittedCount = 0
            , emitted = []
            }

    emitSlice :: SliceAcc -> PageSlice
    emitSlice acc =
        PageSlice
            { dictionaryRange = if acc.curNeedsDict then acc.dictRange else Nothing
            , dictionaryHeader = if acc.curNeedsDict then acc.dictHeader else Nothing
            , dataRange = Range (toInteger acc.curStart) acc.curLen
            , pageHeaders = Just (VB.fromList (reverse acc.curHeaders))
            , codec = slice.codec
            , destinationRow = slice.destinationRow + acc.curRowOff
            , rowCount = acc.curRows
            , uncompressedBytes = acc.curUncomp
            }

    step :: SliceAcc -> PageEntry -> Maybe SliceAcc
    step !acc (DictPage pos spanBytes hdr)
        | acc.seenData || isJust acc.dictRange = Nothing
        | otherwise =
            Just
                acc
                    { dictRange = Just (Range (toInteger pos) spanBytes)
                    , dictHeader = Just hdr
                    , curStart = pos + spanBytes
                    }
    step !acc (OtherPage pos spanBytes)
        | not acc.seenData = Just acc{curStart = pos + spanBytes}
        | otherwise = Just acc{curLen = acc.curLen + spanBytes}
    step !acc (DataPage pos spanBytes n hdr)
        | usesDict && isNothing acc.dictRange = Nothing
        | otherwise =
            let !curStart' = if acc.seenData then acc.curStart else pos
                !curLen' = acc.curLen + spanBytes
                !curUncomp' = acc.curUncomp + hdr.uncompressedBytes
                !curRows' = acc.curRows + n
                !totalRows' = acc.totalRows + n
                !curNeedsDict' = acc.curNeedsDict || usesDict
                !acc' =
                    acc
                        { seenData = True
                        , curStart = curStart'
                        , curLen = curLen'
                        , curUncomp = curUncomp'
                        , curRows = curRows'
                        , totalRows = totalRows'
                        , curNeedsDict = curNeedsDict'
                        , curHeaders = hdr : acc.curHeaders
                        }
             in if curUncomp' >= sliceTargetBytes
                    && curRows' > 0
                    && acc.emittedCount + 1 < maxSlicesPerChunk
                    && totalRows' < slice.rowCount
                    then
                        Just
                            acc'
                                { curStart = pos + spanBytes
                                , curLen = 0
                                , curUncomp = 0
                                , curRowOff = totalRows'
                                , curRows = 0
                                , curNeedsDict = False
                                , curHeaders = []
                                , emittedCount = acc.emittedCount + 1
                                , emitted = emitSlice acc' : acc.emitted
                                }
                    else Just acc'
      where
        usesDict = hdr.encoding == EncDict

    finish :: SliceAcc -> Maybe (VB.Vector PageSlice)
    finish !acc
        | acc.totalRows /= slice.rowCount = Nothing
        | acc.curRows > 0 = Just (VB.fromList (reverse (emitSlice acc : acc.emitted)))
        | null acc.emitted = Nothing
        | otherwise = Just (VB.fromList (reverse acc.emitted))

parsePageHeader :: Ptr Word8 -> Int -> IO (Maybe ParsedPageHeader)
parsePageHeader = undefined
