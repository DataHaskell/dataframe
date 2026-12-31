{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.FFI (
    ChunkScanResult (..),
    ValidityTarget (..),
    withWorkerScratch,
    parsePageHeader,
    scanChunk,
    decodeFixedSlice,
    decodeBytesDirect,
    decodeBytesSlabInto,
    decodeRepeatedSlice,
    byteSlabLength,
    spliceByteSlab,
    freeByteSlab,
) where

#include "pq_types.h"

import Control.Exception (SomeException, bracket, finally, handle, mask_, onException, throwIO)
#if MIN_VERSION_base(4,20,0)
import Control.Exception (annotateIO)
import Control.Exception.Annotation (ExceptionAnnotation (..))
#endif
import Control.Monad (forM, forM_, when)
import Control.Monad.Primitive (RealWorld, touch)
import Data.Bits (shiftL, (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Unsafe as BSU
import Data.IORef (IORef, atomicModifyIORef', newIORef, writeIORef)
import Data.Int (Int32, Int64)
import Data.Primitive.ByteArray (MutableByteArray, mutableByteArrayContents)
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8Lenient)
import Data.Time (UTCTime)
import qualified Data.Vector as VB
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word32, Word64, Word8)
import DataFrame.IO.Parquet.Decompress (decompressData)
import DataFrame.IO.Parquet.Levels (stitchList, stitchList2, stitchList3)
import DataFrame.IO.Parquet.Reader.Types (
    ByteSlab,
    BytesLayout (..),
    FixedDecodeSpec (..),
    FixedOutKind (..),
    PageEncoding (..),
    PageKind (..),
    PageSlice (..),
    ParsedPageHeader (..),
    RepeatedLayout (..),
    SlicePages (..),
    WorkerScratch,
 )
import DataFrame.IO.Parquet.Thrift (CompressionCodec (..), ThriftType (..))
import DataFrame.IO.Parquet.Time (julianDayAndNanosToUTCTime)
import DataFrame.IO.Utils.RandomAccess (Range (Range))
import DataFrame.Internal.Column (Column, Columnable, fromList)
import Foreign.C.Types (CDouble (..), CSize (..))
import Foreign.Marshal.Alloc (alloca, allocaBytes)
import Foreign.Marshal.Utils (copyBytes, fillBytes)
import Foreign.Ptr (FunPtr, Ptr, castPtr, freeHaskellFunPtr, nullPtr, plusPtr)
import Foreign.StablePtr (castPtrToStablePtr, castStablePtrToPtr, deRefStablePtr, freeStablePtr, newStablePtr)
import Foreign.Storable (Storable (..))
import qualified Pinch

-- | Per-slice validity bitmap target passed from Buffer to C decoders.
data ValidityTarget = ValidityTarget
    { bitmap :: !(MutableByteArray RealWorld)
    , rowOffset :: !Int
    , sliceHasNull :: !(MutableByteArray RealWorld)
    , sliceIndex :: !Int
    , maxDef :: !Int
    }

data CPageHeader
data CSliceSource
data CValidityDst
data CFixedDst
data CRepeatedSlab
data CScratch

type ExtDecompressFn =
    Int32 -> Ptr Word8 -> CSize -> Ptr Word8 -> CSize -> IO Int64

foreign import ccall "wrapper"
    mkExtDecompress :: ExtDecompressFn -> IO (FunPtr ExtDecompressFn)

foreign import ccall unsafe "pq_types.h pq_scratch_new"
    c_scratch_new :: FunPtr ExtDecompressFn -> IO (Ptr CScratch)

foreign import ccall unsafe "pq_types.h pq_scratch_free"
    c_scratch_free :: Ptr CScratch -> IO ()

foreign import ccall safe "pq_types.h pq_parse_page_header"
    c_parse_page_header :: Ptr Word8 -> CSize -> Ptr CPageHeader -> IO Int32

foreign import ccall safe "pq_types.h pq_scan_raw_chunk"
    c_scan_raw_chunk :: Ptr CSliceSource -> Int32 -> Int64 -> Ptr CPageHeader ->
        Ptr CPageHeader -> CSize -> Ptr CSize -> IO Int32

foreign import ccall safe "pq_types.h pq_decode_fixed_slice"
    c_decode_fixed_slice :: Ptr CSliceSource -> Ptr CFixedDst -> Ptr CValidityDst -> Ptr CScratch -> IO Int32

foreign import ccall safe "pq_types.h pq_decode_bytes_direct"
    c_decode_bytes_direct :: Ptr CSliceSource -> Int32 -> Int32 -> Int64 ->
        Ptr Word8 -> CSize -> Ptr Int32 -> Ptr CValidityDst -> Ptr CScratch -> IO Int32

foreign import ccall safe "pq_types.h pq_decode_bytes_slab"
    c_decode_bytes_slab :: Ptr CSliceSource -> Int32 -> Int32 -> Int64 ->
        Ptr CValidityDst -> Ptr (Ptr ByteSlab) -> Ptr CScratch -> IO Int32

foreign import ccall unsafe "pq_types.h pq_byte_slab_length"
    c_byte_slab_length :: Ptr ByteSlab -> IO CSize

foreign import ccall safe "pq_types.h pq_byte_slab_splice"
    c_byte_slab_splice :: Ptr ByteSlab -> CSize -> Int64 -> Ptr Word8 ->
        CSize -> Ptr () -> Int64 -> Int32 -> IO Int32

foreign import ccall unsafe "pq_types.h pq_byte_slab_free"
    c_byte_slab_free :: Ptr ByteSlab -> IO ()

foreign import ccall safe "pq_types.h pq_decode_repeated_slice"
    c_decode_repeated_slice :: Ptr CSliceSource -> Int32 -> Int32 -> Int32 ->
        Int32 -> Ptr CRepeatedSlab -> Ptr CScratch -> IO Int32

foreign import ccall unsafe "pq_types.h pq_repeated_slab_free"
    c_repeated_slab_free :: Ptr CRepeatedSlab -> IO ()

-- | Allocate a per-worker C scratchpad with compressed-codec callback.
withWorkerScratch :: (Ptr WorkerScratch -> IO a) -> IO a
withWorkerScratch action = do
    failure <- newIORef Nothing
    -- Exceptions cannot unwind through a C callback. Transport cancellation
    -- too if it reaches this ABI boundary, and rethrow it after C returns.
    let callback codec src len dst cap =
            handle (saveFailure failure) (extDecompress codec src len dst cap)
    bracket (mkExtDecompress callback) freeHaskellFunPtr $ \cb ->
        bracket (allocScratch cb) c_scratch_free $ \scratch ->
            bracket (newStablePtr (scratch, failure)) freeStablePtr (action . castPtr . castStablePtrToPtr)
  where
    allocScratch cb = do
        ptr <- c_scratch_new cb
        when (ptr == nullPtr) $ error "Failed to allocate C Parquet worker scratchpad"
        pure ptr

decodeStatus :: Ptr WorkerScratch -> (Ptr CScratch -> IO Int32) -> IO Int32
decodeStatus worker decode = mask_ $ do
    (scratch, failure) <- deRefStablePtr (castPtrToStablePtr (castPtr worker))
    rc <- decode scratch
    when (rc /= (#const PQ_OK)) $
        atomicModifyIORef' failure (\e -> (Nothing, e)) >>= mapM_ rethrowDecompression
    pure rc

rethrowDecompression :: SomeException -> IO a
#if MIN_VERSION_base(4,20,0)
rethrowDecompression e = annotateIO ParquetDecompression (throwIO e)

data ParquetDecompression = ParquetDecompression
instance ExceptionAnnotation ParquetDecompression where
    displayExceptionAnnotation _ = "While decompressing a Parquet page"
#else
rethrowDecompression = throwIO
#endif

-- | Parse one Parquet Thrift page header starting at @buf@.
parsePageHeader :: Ptr Word8 -> Int -> IO (Maybe ParsedPageHeader)
parsePageHeader buf len
    | len <= 0 = pure Nothing
    | otherwise =
        allocaBytes (#size pq_page_header_t) $ \hdrPtr -> do
            rc <- c_parse_page_header buf (fromIntegral len) hdrPtr
            if rc == (#const PQ_OK)
                then peekPageHeader hdrPtr
                else pure Nothing

-- | Result of pre-scanning a raw column chunk for page-level slicing.
data ChunkScanResult
    = ScanSplittable !(Maybe ParsedPageHeader) ![ParsedPageHeader]
    | ScanUnsplittable
    | ScanInvalid

-- | Pre-scan a raw chunk; raw decoding validates unsplittable/invalid chunks.
scanChunk ::
    VS.Vector Word8 -> ThriftType -> Int32 -> PageSlice -> IO ChunkScanResult
scanChunk bytes physType maxDef slice =
    withSliceSource bytes physType slice $ \src ->
        allocaBytes stride $ \dict ->
            allocaBytes (cap * stride) $ \pages ->
                alloca $ \count -> do
                    rc <- c_scan_raw_chunk src maxDef (fromIntegral slice.rowCount) dict pages (fromIntegral cap) count
                    case rc of
                        (#const PQ_SCAN_SPLITTABLE) -> do
                            kind <- (#peek pq_page_header_t, page_kind) dict :: IO Int32
                            mDict <-
                                if kind == (#const PQ_PAGE_SKIP)
                                    then pure (Just Nothing)
                                    else fmap Just <$> peekPageHeader dict
                            n <- fromIntegral <$> peek count
                            hs <- traverse (peekPageHeader . plusPtr pages . (* stride)) [0 .. n - 1]
                            pure $ maybe ScanInvalid id (ScanSplittable <$> mDict <*> sequence hs)
                        (#const PQ_SCAN_UNSPLITTABLE) -> pure ScanUnsplittable
                        _ -> pure ScanInvalid
  where
    stride = (#size pq_page_header_t)
    cap = 4096

-- | Decode one fixed-width slice directly into pinned values and validity.
decodeFixedSlice ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    PageSlice ->
    FixedDecodeSpec ->
    MutableByteArray RealWorld ->
    Maybe ValidityTarget ->
    IO ()
decodeFixedSlice bytes scratch slice decodeSpec valuesMba mValid =
    withSliceSource bytes decodeSpec.physicalType slice $ \srcPtr ->
        withPinnedMba valuesMba $ \valuesPtr ->
            withValidityTarget mValid $ \validPtr ->
                allocaBytes (#size pq_fixed_dst_t) $ \dstPtr -> do
                    (#poke pq_fixed_dst_t, phys_type) dstPtr (physTypeToCode decodeSpec.physicalType)
                    (#poke pq_fixed_dst_t, out_kind) dstPtr (outKindToCode decodeSpec.outputKind)
                    (#poke pq_fixed_dst_t, decimal_divisor) dstPtr (CDouble decodeSpec.decimalDivisor)
                    (#poke pq_fixed_dst_t, expected_rows) dstPtr (fromIntegral slice.rowCount :: Int64)
                    (#poke pq_fixed_dst_t, dst_row_offset) dstPtr (fromIntegral slice.destinationRow :: Int64)
                    (#poke pq_fixed_dst_t, values) dstPtr valuesPtr
                    rc <- decodeStatus scratch (c_decode_fixed_slice srcPtr dstPtr validPtr)
                    checkStatus "pq_decode_fixed_slice" rc

-- | Decode a single byte-array slice in place; False signals capacity overflow.
decodeBytesDirect ::
    VS.Vector Word8 -> Ptr WorkerScratch -> PageSlice -> BytesLayout ->
    MutableByteArray RealWorld -> Int -> MutableByteArray RealWorld -> Maybe ValidityTarget -> IO Bool
decodeBytesDirect bytes scratch slice layout bytesMba cap offsMba mValid =
    withSliceSource bytes layout.physicalType slice $ \srcPtr ->
        withPinnedMba bytesMba $ \bytesPtr ->
            withPinnedMba offsMba $ \offsPtr ->
                withValidityTarget mValid $ \validPtr -> do
                    rc <- decodeStatus scratch $
                        c_decode_bytes_direct srcPtr (physTypeToCode layout.physicalType)
                            (fromIntegral layout.fixedByteLength) (fromIntegral slice.rowCount)
                            bytesPtr (fromIntegral (max 0 cap)) (castPtr offsPtr) validPtr
                    case rc of
                        (#const PQ_OK) -> pure True
                        (#const PQ_ERR_OVERFLOW) -> pure False
                        _ -> checkStatus "pq_decode_bytes_direct" rc >> pure False

-- | Decode a byte-array slice into a C slab and hand ownership to @storeSlab@.
decodeBytesSlabInto ::
    VS.Vector Word8 -> Ptr WorkerScratch -> PageSlice -> BytesLayout ->
    Maybe ValidityTarget -> (Ptr ByteSlab -> IO ()) -> IO ()
decodeBytesSlabInto bytes scratch slice layout mValid storeSlab =
    withSliceSource bytes layout.physicalType slice $ \srcPtr ->
        withValidityTarget mValid $ \validPtr ->
            alloca $ \outSlabPtr -> mask_ $ do
                -- C transfers slab ownership only when it returns PQ_OK.
                rc <- decodeStatus scratch $
                    c_decode_bytes_slab srcPtr (physTypeToCode layout.physicalType)
                        (fromIntegral layout.fixedByteLength) (fromIntegral slice.rowCount) validPtr outSlabPtr
                checkStatus "pq_decode_bytes_slab" rc
                slab <- peek outSlabPtr
                when (slab == nullPtr) $ error "pq_decode_bytes_slab returned NULL slab"
                storeSlab slab `onException` c_byte_slab_free slab

-- | Decode a repeated column chunk in C and stitch its nested list column.
decodeRepeatedSlice :: VS.Vector Word8 -> Ptr WorkerScratch -> PageSlice -> RepeatedLayout -> IO Column
decodeRepeatedSlice bytes scratch slice layout =
    withSliceSource bytes layout.physicalType slice $ \srcPtr ->
        allocaBytes (#size pq_repeated_slab_t) $ \slabPtr -> do
            fillBytes slabPtr 0 (#size pq_repeated_slab_t)
            ( do
                    rc <- decodeStatus scratch $
                        c_decode_repeated_slice srcPtr (physTypeToCode layout.physicalType)
                            (fromIntegral layout.fixedByteLength) (fromIntegral layout.maxRepetitionLevel)
                            (fromIntegral layout.maxDefinitionLevel) slabPtr
                    checkStatus "pq_decode_repeated_slice" rc
                    stitchRepeatedSlab slice.rowCount layout slabPtr
                )
                `finally` c_repeated_slab_free slabPtr

byteSlabLength :: Ptr ByteSlab -> IO Int
byteSlabLength slab = fromIntegral <$> c_byte_slab_length slab

-- | Splice one slab into the destination byte/offset arrays; the C side validates
-- byte range, row range and 'Int32' representability before writing.
spliceByteSlab ::
    Ptr ByteSlab ->
    Int ->
    Int ->
    MutableByteArray RealWorld ->
    Int ->
    MutableByteArray RealWorld ->
    Int ->
    Bool ->
    IO ()
spliceByteSlab slab byteBase rowBase dstBytesMba dstBytesCap dstOffsMba dstRows useOffs64 =
    withPinnedMba dstBytesMba $ \dstBytesPtr ->
        withPinnedMba dstOffsMba $ \dstOffsPtr ->
            c_byte_slab_splice
                slab
                (fromIntegral byteBase)
                (fromIntegral rowBase)
                dstBytesPtr
                (fromIntegral dstBytesCap)
                (castPtr dstOffsPtr)
                (fromIntegral dstRows)
                (if useOffs64 then (#const PQ_OFFS_64) else (#const PQ_OFFS_32))
                >>= checkStatus "pq_byte_slab_splice"

freeByteSlab :: Ptr ByteSlab -> IO ()
freeByteSlab = c_byte_slab_free

saveFailure :: IORef (Maybe SomeException) -> SomeException -> IO Int64
saveFailure failure e = writeIORef failure (Just e) >> pure (-1)

extDecompress :: ExtDecompressFn
extDecompress codecCode srcPtr srcLen dstPtr dstCap = do
    codec <- maybe (error ("Unsupported external codec: " <> show codecCode)) pure (codecFromCode codecCode)
    -- srcPtr points into the pinned file buffer held live by C.
    srcBs <- BSU.unsafePackCStringLen (castPtr srcPtr, fromIntegral srcLen)
    result <- decompressData (fromIntegral dstCap) codec srcBs
    case result of
        Nothing -> pure (fromIntegral dstCap + 1)
        Just out -> do
            let n = BS.length out
            when (n > 0 && n <= fromIntegral dstCap) $
                BSU.unsafeUseAsCStringLen out $ \(p, _) -> copyBytes dstPtr (castPtr p) n
            pure (fromIntegral n)

withPinnedMba :: MutableByteArray RealWorld -> (Ptr Word8 -> IO a) -> IO a
withPinnedMba mba action =
    action (castPtr (mutableByteArrayContents mba)) `finally` touch mba

withSliceSource ::
    VS.Vector Word8 -> ThriftType -> PageSlice -> (Ptr CSliceSource -> IO a) -> IO a
withSliceSource bytes physType slice action =
    VS.unsafeWith bytes $ \filePtr ->
        allocaBytes (#size pq_slice_source_t) $ \srcPtr -> do
            fillBytes srcPtr 0 (#size pq_slice_source_t)
            (#poke pq_slice_source_t, file_bytes) srcPtr filePtr
            (#poke pq_slice_source_t, file_len) srcPtr (fromIntegral (VS.length bytes) :: CSize)
            (#poke pq_slice_source_t, codec) srcPtr (codecToCode slice.codec)
            (#poke pq_slice_source_t, phys_type) srcPtr (physTypeToCode physType)
            case slice.pages of
                RawSlice mDict (Range dataOff dataLen) -> do
                    let (dictOff, dictLen) = case mDict of
                            Nothing -> (-1 :: Int64, 0 :: Int64)
                            Just (Range o l) -> (fromIntegral o, fromIntegral l)
                    (#poke pq_slice_source_t, raw_dict_offset) srcPtr dictOff
                    (#poke pq_slice_source_t, raw_dict_len) srcPtr dictLen
                    (#poke pq_slice_source_t, raw_data_offset) srcPtr (fromIntegral dataOff :: Int64)
                    (#poke pq_slice_source_t, raw_data_len) srcPtr (fromIntegral dataLen :: Int64)
                    action srcPtr
                ParsedSlice mDict pages ->
                    withMaybeHeader mDict $ \dictPtr ->
                        withHeaderVector pages $ \pagesPtr nPages -> do
                            (#poke pq_slice_source_t, is_parsed) srcPtr (1 :: Int32)
                            (#poke pq_slice_source_t, parsed_dict) srcPtr dictPtr
                            (#poke pq_slice_source_t, parsed_pages) srcPtr pagesPtr
                            (#poke pq_slice_source_t, num_parsed_pages) srcPtr (fromIntegral nPages :: CSize)
                            action srcPtr

withValidityTarget ::
    Maybe ValidityTarget -> (Ptr CValidityDst -> IO a) -> IO a
withValidityTarget Nothing action = action nullPtr
withValidityTarget (Just vt) action =
    withPinnedMba vt.bitmap $ \bmPtr ->
        withPinnedMba vt.sliceHasNull $ \flagBase ->
            allocaBytes (#size pq_validity_dst_t) $ \dstPtr -> do
                (#poke pq_validity_dst_t, bitmap) dstPtr bmPtr
                (#poke pq_validity_dst_t, row_offset) dstPtr (fromIntegral vt.rowOffset :: Int64)
                (#poke pq_validity_dst_t, out_has_null) dstPtr (flagBase `plusPtr` vt.sliceIndex)
                (#poke pq_validity_dst_t, max_def) dstPtr (fromIntegral vt.maxDef :: Int32)
                action dstPtr

withMaybeHeader ::
    Maybe ParsedPageHeader -> (Ptr CPageHeader -> IO a) -> IO a
withMaybeHeader Nothing action = action nullPtr
withMaybeHeader (Just h) action =
    allocaBytes (#size pq_page_header_t) $ \p -> pokePageHeader p h >> action p

withHeaderVector ::
    VB.Vector ParsedPageHeader -> (Ptr CPageHeader -> Int -> IO a) -> IO a
withHeaderVector hs action
    | VB.null hs = action nullPtr 0
    | otherwise = do
        let n = VB.length hs
            stride = (#size pq_page_header_t)
        allocaBytes (n * stride) $ \base -> do
            forM_ [0 .. n - 1] $ \i ->
                pokePageHeader (base `plusPtr` (i * stride)) (hs VB.! i)
            action base n

stitchRepeatedSlab :: Int -> RepeatedLayout -> Ptr CRepeatedSlab -> IO Column
stitchRepeatedSlab expectedRows layout slabPtr = do
    repPtr <- (#peek pq_repeated_slab_t, rep_levels) slabPtr :: IO (Ptr Int32)
    defPtr <- (#peek pq_repeated_slab_t, def_levels) slabPtr :: IO (Ptr Int32)
    nLevelsC <- (#peek pq_repeated_slab_t, n_levels) slabPtr :: IO CSize
    nValuesC <- (#peek pq_repeated_slab_t, n_values) slabPtr :: IO CSize
    valsPtr <- (#peek pq_repeated_slab_t, values) slabPtr :: IO (Ptr Word8)
    offsPtr <- (#peek pq_repeated_slab_t, value_offsets) slabPtr :: IO (Ptr Int64)
    let nLevels = fromIntegral nLevelsC
        nValues = fromIntegral nValuesC
    reps <- readI32AsInts repPtr nLevels
    defs <- readI32AsInts defPtr nLevels
    when (nLevels > 0 && reps VU.! 0 /= 0) $
        error "Repeated Parquet chunk does not start at repetition level 0"
    let topRows = VU.length (VU.filter (== 0) reps)
    when (topRows /= expectedRows) $
        error
            ( "Repeated Parquet chunk row count mismatch: expected "
                <> show expectedRows
                <> ", got "
                <> show topRows
            )
    let maxD = layout.maxDefinitionLevel
        stitch ::
            forall a.
            ( Columnable (Maybe [Maybe a])
            , Columnable (Maybe [Maybe [Maybe a]])
            , Columnable (Maybe [Maybe [Maybe [Maybe a]]])
            ) =>
            VB.Vector a ->
            Column
        stitch vals =
            case layout.repeatedDefLevels of
                [d1] -> fromList (stitchList d1 maxD reps defs vals)
                [d1, d2] -> fromList (stitchList2 d1 d2 maxD reps defs vals)
                [d1, d2, d3] -> fromList (stitchList3 d1 d2 d3 maxD reps defs vals)
                ds -> error ("Unsupported Parquet repetition depth: " <> show (length ds))
    case layout.physicalType of
        BOOLEAN _ -> stitch <$> readElems @Word8 @Bool (/= 0) (castPtr valsPtr) nValues
        INT32 _ -> stitch <$> readElems @Int32 @Int32 id (castPtr valsPtr) nValues
        INT64 _ -> stitch <$> readElems @Int64 @Int64 id (castPtr valsPtr) nValues
        FLOAT _ -> stitch <$> readElems @Float @Float id (castPtr valsPtr) nValues
        DOUBLE _ -> stitch <$> readElems @Double @Double id (castPtr valsPtr) nValues
        INT96 _ -> stitch <$> readInt96Values valsPtr nValues
        BYTE_ARRAY _ -> stitch <$> readTextValues valsPtr offsPtr nValues
        FIXED_LEN_BYTE_ARRAY _ -> stitch <$> readTextValues valsPtr offsPtr nValues

readI32AsInts :: Ptr Int32 -> Int -> IO (VU.Vector Int)
readI32AsInts ptr n = VU.generateM n (fmap fromIntegral . peekElemOff ptr)

readElems :: (Storable a) => (a -> b) -> Ptr a -> Int -> IO (VB.Vector b)
readElems f ptr n = VB.generateM n (fmap f . peekElemOff ptr)

readInt96Values :: Ptr Word8 -> Int -> IO (VB.Vector UTCTime)
readInt96Values ptr n = VB.generateM n (peekInt96At . plusPtr ptr . (* 12))

-- | Alignment-safe little-endian INT96 decoder (8-byte nanos + 4-byte Julian day).
peekInt96At :: Ptr Word8 -> IO UTCTime
peekInt96At p = do
    let b i = peekByteOff p i :: IO Word8
        w64 i = (`shiftL` (8 * i)) . fromIntegral @Word8 @Word64 <$> b i
        w32 i = (`shiftL` (8 * i)) . fromIntegral @Word8 @Word32 <$> b (8 + i)
    nanos <- foldr (.|.) 0 <$> mapM w64 [0 .. 7]
    jday <- foldr (.|.) 0 <$> mapM w32 [0 .. 3]
    pure (julianDayAndNanosToUTCTime (fromIntegral jday) nanos)

readTextValues :: Ptr Word8 -> Ptr Int64 -> Int -> IO (VB.Vector T.Text)
readTextValues valsPtr offsPtr n = VB.generateM n readOne
  where
    readOne i = do
        start <- fromIntegral <$> peekElemOff offsPtr i
        end <- fromIntegral <$> peekElemOff offsPtr (i + 1)
        let len = end - start
        if len <= 0
            then pure T.empty
            else do
                bs <- BS.packCStringLen (castPtr (valsPtr `plusPtr` start), len)
                pure (decodeUtf8Lenient bs)

checkStatus :: String -> Int32 -> IO ()
checkStatus _ (#const PQ_OK) = pure ()
checkStatus label rc = throwIO (userError (label <> " failed with status " <> show rc <> ": " <> reason))
  where
    reason = case rc of
        (#const PQ_ERR_CORRUPT) -> "corrupt Parquet page or size mismatch"
        (#const PQ_ERR_UNSUPPORTED) -> "unsupported Parquet encoding or codec"
        (#const PQ_ERR_OOM) -> "out of memory"
        (#const PQ_ERR_DECOMPRESS) -> "page decompression failed"
        (#const PQ_ERR_OVERFLOW) -> "destination capacity exceeded"
        _ -> "unknown Parquet decoder error"

codecToCode :: CompressionCodec -> Int32
codecToCode (UNCOMPRESSED _) = (#const PQ_CODEC_UNCOMPRESSED)
codecToCode (SNAPPY _) = (#const PQ_CODEC_SNAPPY)
codecToCode (GZIP _) = (#const PQ_CODEC_GZIP)
codecToCode (ZSTD _) = (#const PQ_CODEC_ZSTD)
codecToCode c = error ("Unsupported compression codec: " <> show c)

codecFromCode :: Int32 -> Maybe CompressionCodec
codecFromCode (#const PQ_CODEC_UNCOMPRESSED) = Just (UNCOMPRESSED Pinch.Enumeration)
codecFromCode (#const PQ_CODEC_SNAPPY) = Just (SNAPPY Pinch.Enumeration)
codecFromCode (#const PQ_CODEC_GZIP) = Just (GZIP Pinch.Enumeration)
codecFromCode (#const PQ_CODEC_ZSTD) = Just (ZSTD Pinch.Enumeration)
codecFromCode _ = Nothing

physTypeToCode :: ThriftType -> Int32
physTypeToCode (BOOLEAN _) = (#const PQ_TYPE_BOOLEAN)
physTypeToCode (INT32 _) = (#const PQ_TYPE_INT32)
physTypeToCode (INT64 _) = (#const PQ_TYPE_INT64)
physTypeToCode (INT96 _) = (#const PQ_TYPE_INT96)
physTypeToCode (FLOAT _) = (#const PQ_TYPE_FLOAT)
physTypeToCode (DOUBLE _) = (#const PQ_TYPE_DOUBLE)
physTypeToCode (BYTE_ARRAY _) = (#const PQ_TYPE_BYTE_ARRAY)
physTypeToCode (FIXED_LEN_BYTE_ARRAY _) = (#const PQ_TYPE_FIXED_LEN_BYTE_ARRAY)

outKindToCode :: FixedOutKind -> Int32
outKindToCode OutRaw32 = (#const PQ_OUT_RAW32)
outKindToCode OutRaw64 = (#const PQ_OUT_RAW64)
outKindToCode OutRaw96 = (#const PQ_OUT_RAW96)
outKindToCode OutWidenInt32To64 = (#const PQ_OUT_WIDEN_I32_I64)
outKindToCode OutBoolByte = (#const PQ_OUT_BOOL_U8)
outKindToCode OutDecimal32ToDouble = (#const PQ_OUT_DEC32_F64)
outKindToCode OutDecimal64ToDouble = (#const PQ_OUT_DEC64_F64)

pageKindToCode :: PageKind -> Int32
pageKindToCode PageData = (#const PQ_PAGE_DATA)
pageKindToCode PageDataV2 = (#const PQ_PAGE_DATA_V2)
pageKindToCode PageDictionary = (#const PQ_PAGE_DICTIONARY)
pageKindToCode PageIndex = (#const PQ_PAGE_INDEX)

pageKindFromCode :: Int32 -> Maybe PageKind
pageKindFromCode (#const PQ_PAGE_DATA) = Just PageData
pageKindFromCode (#const PQ_PAGE_DATA_V2) = Just PageDataV2
pageKindFromCode (#const PQ_PAGE_DICTIONARY) = Just PageDictionary
pageKindFromCode (#const PQ_PAGE_INDEX) = Just PageIndex
pageKindFromCode (#const PQ_PAGE_SKIP) = Just PageIndex -- unknown page types are ignored like index pages
pageKindFromCode _ = Nothing

pageEncToCode :: PageEncoding -> Int32
pageEncToCode EncPlain = (#const PQ_ENC_PLAIN)
pageEncToCode EncDict = (#const PQ_ENC_DICT)
pageEncToCode EncRle = (#const PQ_ENC_RLE)
pageEncToCode EncOther = (#const PQ_ENC_OTHER)

pageEncFromCode :: Int32 -> PageEncoding
pageEncFromCode (#const PQ_ENC_PLAIN) = EncPlain
pageEncFromCode (#const PQ_ENC_DICT) = EncDict
pageEncFromCode (#const PQ_ENC_RLE) = EncRle
pageEncFromCode _ = EncOther

peekPageHeader :: Ptr CPageHeader -> IO (Maybe ParsedPageHeader)
peekPageHeader p = do
    kind <- pageKindFromCode <$> (#peek pq_page_header_t, page_kind) p
    forM kind $ \k ->
        ParsedPageHeader
            <$> (#peek pq_page_header_t, payload_offset) p
            <*> pure k
            <*> int (#peek pq_page_header_t, header_bytes)
            <*> int (#peek pq_page_header_t, compressed_bytes)
            <*> int (#peek pq_page_header_t, uncompressed_bytes)
            <*> int (#peek pq_page_header_t, num_values)
            <*> enc (#peek pq_page_header_t, encoding)
            <*> enc (#peek pq_page_header_t, def_encoding)
            <*> enc (#peek pq_page_header_t, rep_encoding)
            <*> int (#peek pq_page_header_t, def_byte_len)
            <*> int (#peek pq_page_header_t, rep_byte_len)
            <*> ((/= (0 :: Int32)) <$> (#peek pq_page_header_t, is_compressed) p)
  where
    int peekField = fromIntegral <$> (peekField p :: IO Int32)
    enc peekField = pageEncFromCode <$> peekField p

pokePageHeader :: Ptr CPageHeader -> ParsedPageHeader -> IO ()
pokePageHeader p h = do
    (#poke pq_page_header_t, payload_offset) p (fromIntegral h.payloadOffset :: Int64)
    (#poke pq_page_header_t, page_kind) p (pageKindToCode h.pageKind)
    (#poke pq_page_header_t, header_bytes) p (fromIntegral h.headerBytes :: Int32)
    (#poke pq_page_header_t, compressed_bytes) p (fromIntegral h.compressedBytes :: Int32)
    (#poke pq_page_header_t, uncompressed_bytes) p (fromIntegral h.uncompressedBytes :: Int32)
    (#poke pq_page_header_t, num_values) p (fromIntegral h.numValues :: Int32)
    (#poke pq_page_header_t, encoding) p (pageEncToCode h.encoding)
    (#poke pq_page_header_t, def_encoding) p (pageEncToCode h.defEncoding)
    (#poke pq_page_header_t, rep_encoding) p (pageEncToCode h.repEncoding)
    (#poke pq_page_header_t, def_byte_len) p (fromIntegral h.defByteLen :: Int32)
    (#poke pq_page_header_t, rep_byte_len) p (fromIntegral h.repByteLen :: Int32)
    (#poke pq_page_header_t, is_compressed) p (if h.isCompressed then (1 :: Int32) else 0)
