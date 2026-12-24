{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Slice (
    splitLargeChunksAtPages,
    sliceTargetBytes,
    maxSlicesPerChunk,
) where

import Control.Monad (guard)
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
    SlicePages (..),
    isBitmapAligned,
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
            let isNullable = colPlan.description.maxDefinitionLevel > 0
            parts <- VB.mapM (splitSlice filePtr fileLen isNullable) colPlan.slices
            pure colPlan{slices = VB.concat (VB.toList parts)}

needsSplit :: PageSlice -> Bool
needsSplit slice =
    slice.uncompressedBytes >= sliceTargetBytes && slice.rowCount > 0

splitSlice :: Ptr Word8 -> Int -> Bool -> PageSlice -> IO (VB.Vector PageSlice)
splitSlice filePtr fileLen isNullable slice =
    fromMaybe (VB.singleton slice)
        <$> trySplitSlice filePtr fileLen isNullable slice

trySplitSlice ::
    Ptr Word8 -> Int -> Bool -> PageSlice -> IO (Maybe (VB.Vector PageSlice))
trySplitSlice filePtr fileLen isNullable slice
    | not (needsSplit slice) = pure Nothing
    | otherwise = case slice.pages of
        ParsedSlice _ _ -> pure Nothing
        RawSlice mDictRange dataRng -> case mDictRange of
            Nothing -> splitWith Nothing dataRng
            Just range -> do
                mHeader <- parseDictRange filePtr fileLen range
                maybe
                    (pure Nothing)
                    (\header -> splitWith (Just header) dataRng)
                    mHeader
  where
    splitWith dictHeader dataRng = do
        mPages <- scanPages filePtr fileLen dataRng
        pure (mPages >>= chunkHeaders isNullable slice dictHeader)

parseDictRange :: Ptr Word8 -> Int -> Range -> IO (Maybe ParsedPageHeader)
parseDictRange filePtr fileLen range@(Range _ len) = case boundedStart fileLen range of
    Nothing -> pure Nothing
    Just start -> do
        mHeader <- readBoundedHeader filePtr start len
        pure
            (mHeader >>= \header -> header <$ guard (isValidDictHeader header))

boundedStart :: Int -> Range -> Maybe Int
boundedStart fileLen (Range start len)
    | len > 0 && len <= fileLen && start >= 0 && start <= toInteger (fileLen - len) =
        Just (fromInteger start)
    | otherwise = Nothing

-- | Parse a header only if its header and payload fit in the remaining range.
readBoundedHeader :: Ptr Word8 -> Int -> Int -> IO (Maybe ParsedPageHeader)
readBoundedHeader filePtr pos remaining = do
    mHeader <- parsePageHeader (filePtr `plusPtr` pos) remaining
    pure $ do
        header <- mHeader
        guard (header.headerBytes > 0 && header.headerBytes <= remaining)
        guard
            ( header.compressedBytes >= 0
                && header.compressedBytes <= remaining - header.headerBytes
            )
        guard (header.uncompressedBytes >= 0)
        guard $
            header.pageKind /= PageDataV2
                || ( header.repByteLen >= 0
                        && header.defByteLen >= 0
                        && header.repByteLen <= header.compressedBytes
                        && header.defByteLen <= header.compressedBytes - header.repByteLen
                        && header.repByteLen <= header.uncompressedBytes
                        && header.defByteLen <= header.uncompressedBytes - header.repByteLen
                   )
        pure header{payloadOffset = fromIntegral (pos + header.headerBytes)}

scanPages :: Ptr Word8 -> Int -> Range -> IO (Maybe [ParsedPageHeader])
scanPages filePtr fileLen range@(Range _ dataLen) =
    case boundedStart fileLen range of
        Just start -> go (start + dataLen) start []
        Nothing -> pure Nothing
  where
    go end !pos !headers
        | pos == end = pure (Just (reverse headers))
        | otherwise = do
            mHeader <- readBoundedHeader filePtr pos (end - pos)
            case mHeader of
                Just header ->
                    go end (nextPagePos pos header) (header : headers)
                Nothing -> pure Nothing
nextPagePos :: Int -> ParsedPageHeader -> Int
nextPagePos pos header = pos + header.headerBytes + header.compressedBytes

-- | Immutable partitioning state while gathering contiguous data pages.
data SliceAcc = SliceAcc
    { rowOffset :: !Int
    , sliceNumber :: !Int
    , rows :: !Int
    , byteCount :: !Int
    , reversedHeaders :: ![ParsedPageHeader]
    }

-- | Partition data headers into contiguous slices near the byte budget.
chunkHeaders ::
    Bool ->
    PageSlice ->
    Maybe ParsedPageHeader ->
    [ParsedPageHeader] ->
    Maybe (VB.Vector PageSlice)
chunkHeaders isNullable slice initDictHeader headers = do
    (dictHeader, pages) <- peelDictHeader initDictHeader headers
    VB.fromList
        <$> gatherHeaders isNullable slice dictHeader (SliceAcc 0 1 0 0 []) pages

peelDictHeader ::
    Maybe ParsedPageHeader ->
    [ParsedPageHeader] ->
    Maybe (Maybe ParsedPageHeader, [ParsedPageHeader])
peelDictHeader initDictHeader headers =
    case filter ((/= PageIndex) . (.pageKind)) headers of
        header : rest | isValidDictHeader header -> do
            guard (isNothing initDictHeader)
            pure (Just header, rest)
        pages -> pure (initDictHeader, pages)

isValidDictHeader :: ParsedPageHeader -> Bool
isValidDictHeader header =
    header.pageKind == PageDictionary && header.numValues >= 0
gatherHeaders ::
    Bool ->
    PageSlice ->
    Maybe ParsedPageHeader ->
    SliceAcc ->
    [ParsedPageHeader] ->
    Maybe [PageSlice]
gatherHeaders isNullable slice dictHeader acc remaining = case remaining of
    []
        | acc.rowOffset + acc.rows == slice.rowCount && acc.rows > 0 ->
            pure [emitSlice slice dictHeader acc]
        | otherwise -> Nothing
    header : rest -> do
        validateDataPage isNullable dictHeader slice acc header
        let newAcc =
                SliceAcc
                    { rowOffset = acc.rowOffset
                    , sliceNumber = acc.sliceNumber
                    , rows = acc.rows + header.numValues
                    , byteCount = acc.byteCount + header.uncompressedBytes
                    , reversedHeaders = header : acc.reversedHeaders
                    }
        if shouldSplitHere isNullable slice newAcc
            then
                (emitSlice slice dictHeader newAcc :)
                    <$> gatherHeaders
                        isNullable
                        slice
                        dictHeader
                        SliceAcc
                            { rowOffset = newAcc.rowOffset + newAcc.rows
                            , sliceNumber = newAcc.sliceNumber + 1
                            , rows = 0
                            , byteCount = 0
                            , reversedHeaders = []
                            }
                        rest
            else gatherHeaders isNullable slice dictHeader newAcc rest

validateDataPage ::
    Bool ->
    Maybe ParsedPageHeader ->
    PageSlice ->
    SliceAcc ->
    ParsedPageHeader ->
    Maybe ()
validateDataPage isNullable dictHeader slice acc header = do
    guard (header.pageKind == PageData || header.pageKind == PageDataV2)
    guard
        (header.pageKind /= PageData || not isNullable || header.defEncoding == EncRle)
    guard
        (header.encoding == EncPlain || (header.encoding == EncDict && isJust dictHeader))
    guard
        ( header.numValues >= 0
            && header.numValues <= slice.rowCount - acc.rowOffset - acc.rows
        )
    guard (header.uncompressedBytes <= maxBound - acc.byteCount)

shouldSplitHere :: Bool -> PageSlice -> SliceAcc -> Bool
shouldSplitHere isNullable slice acc =
    let totalRows = acc.rowOffset + acc.rows
        aligned = isBitmapAligned (slice.destinationRow + totalRows)
        oversized = acc.byteCount >= 2 * sliceTargetBytes
        canSplit = not isNullable || aligned || oversized
     in acc.byteCount >= sliceTargetBytes
            && canSplit
            && acc.rows > 0
            && acc.sliceNumber < maxSlicesPerChunk
            && totalRows < slice.rowCount

emitSlice :: PageSlice -> Maybe ParsedPageHeader -> SliceAcc -> PageSlice
emitSlice slice dictHeader acc =
    let headersInOrder = reverse acc.reversedHeaders
        usesDict = any ((== EncDict) . (.encoding)) headersInOrder
        mDict = if usesDict then dictHeader else Nothing
     in slice
            { pages = ParsedSlice mDict (VB.fromList headersInOrder)
            , destinationRow = slice.destinationRow + acc.rowOffset
            , rowCount = acc.rows
            , uncompressedBytes = acc.byteCount
            }

parsePageHeader :: Ptr Word8 -> Int -> IO (Maybe ParsedPageHeader)
parsePageHeader = undefined
