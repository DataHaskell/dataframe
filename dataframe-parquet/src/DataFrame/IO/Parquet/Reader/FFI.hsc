{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.FFI (
    ValidityTarget (..),
    withWorkerScratch,
    parsePageHeader,
    decodeFixedSlice,
    decodeBytesDirect,
    decodeBytesSlabInto,
    decodeRepeatedSlice,
    byteSlabLength,
    spliceByteSlab,
    freeByteSlab,
) where

#include "pq_types.h"

import Control.Exception (SomeException, bracket, finally, handle, mask_)
import Control.Monad (when)
import Control.Monad.Primitive (RealWorld, touch)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Unsafe as BSU
import Data.Int (Int32, Int64)
import Data.Primitive.ByteArray (MutableByteArray, mutableByteArrayContents)
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8Lenient)
import Data.Time (UTCTime)
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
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
import DataFrame.IO.Parquet.Thrift (
    CompressionCodec (..),
    ThriftType (..),
 )
import DataFrame.IO.Parquet.Time (julianDayAndNanosToUTCTime)
import DataFrame.IO.Utils.RandomAccess (Range (Range))
import DataFrame.Internal.Column (Column, Columnable, fromList)
import Foreign.C.Types (CDouble (..), CSize (..))
import Foreign.Marshal.Alloc (alloca)
import Foreign.Marshal.Array (withArrayLen)
import Foreign.Marshal.Utils (copyBytes, fillBytes, maybeWith, with)
import Foreign.Ptr (FunPtr, Ptr, castPtr, freeHaskellFunPtr, nullPtr, plusPtr)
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

type ExtDecompressFn =
    Int32 -> Ptr Word8 -> CSize -> Ptr Word8 -> CSize -> IO Int64

foreign import ccall "wrapper"
    mkExtDecompress :: ExtDecompressFn -> IO (FunPtr ExtDecompressFn)

foreign import ccall unsafe "pq_types.h pq_scratch_new"
    c_scratch_new :: FunPtr ExtDecompressFn -> IO (Ptr WorkerScratch)

foreign import ccall unsafe "pq_types.h pq_scratch_free"
    c_scratch_free :: Ptr WorkerScratch -> IO ()

foreign import ccall unsafe "pq_types.h pq_parse_page_header"
    c_parse_page_header ::
        Ptr Word8 -> CSize -> Ptr CPageHeader -> IO Int32

foreign import ccall safe "pq_types.h pq_decode_fixed_slice"
    c_decode_fixed_slice ::
        Ptr CSliceSource ->
        Ptr CFixedDst ->
        Ptr CValidityDst ->
        Ptr WorkerScratch ->
        IO Int32

foreign import ccall unsafe "pq_types.h pq_byte_slab_length"
    c_byte_slab_length :: Ptr ByteSlab -> IO CSize

foreign import ccall unsafe "pq_types.h pq_byte_slab_free"
    c_byte_slab_free :: Ptr ByteSlab -> IO ()

foreign import ccall safe "pq_types.h pq_byte_slab_splice"
    c_byte_slab_splice ::
        Ptr ByteSlab ->
        CSize ->
        Int64 ->
        Ptr Word8 ->
        Ptr () ->
        Int32 ->
        IO ()

foreign import ccall safe "pq_types.h pq_decode_bytes_direct"
    c_decode_bytes_direct ::
        Ptr CSliceSource ->
        Int32 ->
        Int32 ->
        Int64 ->
        Ptr Word8 ->
        CSize ->
        Ptr Int32 ->
        Ptr CValidityDst ->
        Ptr WorkerScratch ->
        IO Int32

foreign import ccall safe "pq_types.h pq_decode_bytes_slab"
    c_decode_bytes_slab ::
        Ptr CSliceSource ->
        Int32 ->
        Int32 ->
        Int64 ->
        Ptr CValidityDst ->
        Ptr (Ptr ByteSlab) ->
        Ptr WorkerScratch ->
        IO Int32

foreign import ccall safe "pq_types.h pq_decode_repeated_slice"
    c_decode_repeated_slice ::
        Ptr CSliceSource ->
        Int32 ->
        Int32 ->
        Int32 ->
        Int32 ->
        Ptr CRepeatedSlab ->
        Ptr WorkerScratch ->
        IO Int32

foreign import ccall unsafe "pq_types.h pq_repeated_slab_free"
    c_repeated_slab_free :: Ptr CRepeatedSlab -> IO ()

-- | Allocate a per-worker C scratchpad with GZIP/ZSTD fallback callback.
withWorkerScratch :: (Ptr WorkerScratch -> IO ()) -> IO ()
withWorkerScratch action =
    bracket (mkExtDecompress extDecompress) freeHaskellFunPtr $ \cb ->
        bracket (allocScratch cb) c_scratch_free action
  where
    allocScratch cb = do
        ptr <- c_scratch_new cb
        when (ptr == nullPtr) $
            error "Failed to allocate C Parquet worker scratchpad"
        pure ptr

-- | Parse one Parquet Thrift page header starting at @buf@.
parsePageHeader :: Ptr Word8 -> Int -> IO (Maybe ParsedPageHeader)
parsePageHeader buf len
    | len <= 0 = pure Nothing
    | otherwise =
        alloca $ \hdrPtr -> do
            rc <- c_parse_page_header buf (fromIntegral len) hdrPtr
            if rc == (#const PQ_OK)
                then fromCPageHeader <$> peek hdrPtr
                else pure Nothing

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
    withSliceSource bytes slice $ \srcPtr ->
        withPinnedMba valuesMba $ \valuesPtr ->
            withValidityTarget mValid $ \validPtr ->
                with
                    CFixedDst
                        { physType = physTypeToCode decodeSpec.physicalType
                        , outKind = outKindToCode decodeSpec.outputKind
                        , decimalDivisor = CDouble decodeSpec.decimalDivisor
                        , expectedRows = fromIntegral slice.rowCount
                        , dstRowOffset = fromIntegral slice.destinationRow
                        , valuesPtr = valuesPtr
                        }
                    $ \dstPtr -> do
                        rc <- c_decode_fixed_slice srcPtr dstPtr validPtr scratch
                        checkStatus "pq_decode_fixed_slice" rc

-- | Decode a single byte-array slice in place; False signals capacity overflow.
decodeBytesDirect ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    PageSlice ->
    BytesLayout ->
    MutableByteArray RealWorld ->
    Int ->
    MutableByteArray RealWorld ->
    Maybe ValidityTarget ->
    IO Bool
decodeBytesDirect bytes scratch slice layout bytesMba cap offsMba mValid =
    withSliceSource bytes slice $ \srcPtr ->
        withPinnedMba bytesMba $ \bytesPtr ->
            withPinnedMba offsMba $ \offsPtr ->
                withValidityTarget mValid $ \validPtr -> do
                    rc <-
                        c_decode_bytes_direct
                            srcPtr
                            (physTypeToCode layout.physicalType)
                            (fromIntegral layout.fixedByteLength)
                            (fromIntegral slice.rowCount)
                            bytesPtr
                            (fromIntegral cap)
                            offsPtr
                            validPtr
                            scratch
                    if rc == (#const PQ_OK)
                        then pure True
                        else
                            if rc == (#const PQ_ERR_OVERFLOW)
                                then pure False
                                else checkStatus "pq_decode_bytes_direct" rc >> pure False

-- | Decode a byte-array slice into a C slab and store it atomically in @slot@.
decodeBytesSlabInto ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    PageSlice ->
    BytesLayout ->
    Maybe ValidityTarget ->
    VBM.IOVector (Ptr ByteSlab) ->
    Int ->
    IO ()
decodeBytesSlabInto bytes scratch slice layout mValid slabVec slot =
    withSliceSource bytes slice $ \srcPtr ->
        withValidityTarget mValid $ \validPtr ->
            alloca $ \outSlabPtr -> do
                poke outSlabPtr nullPtr
                mask_ $ do
                    rc <-
                        c_decode_bytes_slab
                            srcPtr
                            (physTypeToCode layout.physicalType)
                            (fromIntegral layout.fixedByteLength)
                            (fromIntegral slice.rowCount)
                            validPtr
                            outSlabPtr
                            scratch
                    slab <- peek outSlabPtr
                    if rc == (#const PQ_OK) && slab /= nullPtr
                        then VBM.write slabVec slot slab
                        else do
                            when (slab /= nullPtr) (c_byte_slab_free slab)
                            if rc == (#const PQ_OK)
                                then error "pq_decode_bytes_slab returned NULL slab"
                                else checkStatus "pq_decode_bytes_slab" rc

-- | Decode a repeated column chunk in C and stitch its nested list column.
decodeRepeatedSlice ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    PageSlice ->
    RepeatedLayout ->
    IO Column
decodeRepeatedSlice bytes scratch slice layout =
    withSliceSource bytes slice $ \srcPtr ->
        alloca $ \slabPtr -> do
            fillBytes slabPtr 0 (sizeOf (undefined :: CRepeatedSlab))
            ( do
                    rc <-
                        c_decode_repeated_slice
                            srcPtr
                            (physTypeToCode layout.physicalType)
                            (fromIntegral layout.fixedByteLength)
                            (fromIntegral layout.maxRepetitionLevel)
                            (fromIntegral layout.maxDefinitionLevel)
                            slabPtr
                            scratch
                    checkStatus "pq_decode_repeated_slice" rc
                    slab <- peek slabPtr
                    stitchRepeatedSlab layout slab
                )
                `finally` c_repeated_slab_free slabPtr

byteSlabLength :: Ptr ByteSlab -> IO Int
byteSlabLength slab = fromIntegral <$> c_byte_slab_length slab

spliceByteSlab ::
    Ptr ByteSlab ->
    Int ->
    Int ->
    MutableByteArray RealWorld ->
    MutableByteArray RealWorld ->
    Bool ->
    IO ()
spliceByteSlab slab byteBase rowBase dstBytesMba dstOffsMba useOffs64 =
    withPinnedMba dstBytesMba $ \dstBytesPtr ->
        withPinnedMba dstOffsMba $ \dstOffsPtr ->
            c_byte_slab_splice
                slab
                (fromIntegral byteBase)
                (fromIntegral rowBase)
                dstBytesPtr
                dstOffsPtr
                (if useOffs64 then 1 else 0)

freeByteSlab :: Ptr ByteSlab -> IO ()
freeByteSlab = c_byte_slab_free

extDecompress ::
    Int32 -> Ptr Word8 -> CSize -> Ptr Word8 -> CSize -> IO Int64
extDecompress codecCode srcPtr srcLen dstPtr dstCap =
    handle (\(_ :: SomeException) -> pure (-1)) $ do
        codec <- case codecFromCode codecCode of
            Just c -> pure c
            Nothing -> error ("Unsupported external codec: " <> show codecCode)
        -- Safe: srcPtr points into the pinned file buffer held live by C.
        srcBs <- BSU.unsafePackCStringLen (castPtr srcPtr, fromIntegral srcLen)
        outBs <- decompressData (fromIntegral dstCap) codec srcBs
        let outLen = BS.length outBs
        if toInteger outLen > toInteger dstCap
            then pure (-1)
            else do
                BSU.unsafeUseAsCStringLen outBs $ \(outPtr, len) ->
                    copyBytes dstPtr (castPtr outPtr) len
                pure (fromIntegral outLen)

withPinnedMba :: MutableByteArray RealWorld -> (Ptr a -> IO b) -> IO b
withPinnedMba mba action =
    action (castPtr (mutableByteArrayContents mba)) `finally` touch mba

withSliceSource ::
    VS.Vector Word8 -> PageSlice -> (Ptr CSliceSource -> IO a) -> IO a
withSliceSource bytes slice action =
    VS.unsafeWith bytes $ \filePtr ->
        let fileLen = fromIntegral (VS.length bytes)
            codecCode = codecToCode slice.codec
         in case slice.pages of
                RawSlice mDictRange (Range dataStart dataLen) ->
                    let (dictOff, dictLen) = case mDictRange of
                            Nothing -> (-1, 0)
                            Just (Range s l) -> (fromInteger s, fromIntegral l)
                     in with
                            CSliceSource
                                { fileBytes = filePtr
                                , fileLen = fileLen
                                , codec = codecCode
                                , isParsed = 0
                                , rawDictOffset = dictOff
                                , rawDictLen = dictLen
                                , rawDataOffset = fromInteger dataStart
                                , rawDataLen = fromIntegral dataLen
                                , parsedDict = nullPtr
                                , parsedPages = nullPtr
                                , numParsedPages = 0
                                }
                            action
                ParsedSlice mDictHdr pageHdrs ->
                    maybeWith with (fmap toCPageHeader mDictHdr) $ \dictPtr ->
                        withArrayLen (map toCPageHeader (VB.toList pageHdrs)) $ \nPages pagesPtr ->
                            with
                                CSliceSource
                                    { fileBytes = filePtr
                                    , fileLen = fileLen
                                    , codec = codecCode
                                    , isParsed = 1
                                    , rawDictOffset = -1
                                    , rawDictLen = 0
                                    , rawDataOffset = 0
                                    , rawDataLen = 0
                                    , parsedDict = dictPtr
                                    , parsedPages = pagesPtr
                                    , numParsedPages = fromIntegral nPages
                                    }
                                action

withValidityTarget ::
    Maybe ValidityTarget -> (Ptr CValidityDst -> IO a) -> IO a
withValidityTarget Nothing action =
    with
        CValidityDst
            { bitmapPtr = nullPtr
            , rowOffset = 0
            , outHasNullPtr = nullPtr
            , maxDef = 0
            }
        action
withValidityTarget (Just vt) action =
    withPinnedMba vt.bitmap $ \bmPtr ->
        withPinnedMba vt.sliceHasNull $ \flagsPtr ->
            with
                CValidityDst
                    { bitmapPtr = bmPtr
                    , rowOffset = fromIntegral vt.rowOffset
                    , outHasNullPtr = flagsPtr `plusPtr` vt.sliceIndex
                    , maxDef = fromIntegral vt.maxDef
                    }
                action

stitchRepeatedSlab :: RepeatedLayout -> CRepeatedSlab -> IO Column
stitchRepeatedSlab layout slab = do
    let nLevels = fromIntegral slab.nLevels :: Int
        nValues = fromIntegral slab.nValues :: Int
    repVec <- readInt32LevelVec slab.repLevels nLevels
    defVec <- readInt32LevelVec slab.defLevels nLevels
    case layout.physicalType of
        BOOLEAN _ ->
            stitchValues layout repVec defVec
                <$> readBoolValues slab.values nValues
        INT32 _ ->
            stitchValues layout repVec defVec
                <$> readStorableValues @Int32 slab.values nValues
        INT64 _ ->
            stitchValues layout repVec defVec
                <$> readStorableValues @Int64 slab.values nValues
        INT96 _ ->
            stitchValues layout repVec defVec
                <$> readInt96Values slab.values nValues
        FLOAT _ ->
            stitchValues layout repVec defVec
                <$> readStorableValues @Float slab.values nValues
        DOUBLE _ ->
            stitchValues layout repVec defVec
                <$> readStorableValues @Double slab.values nValues
        BYTE_ARRAY _ ->
            stitchValues layout repVec defVec
                <$> readTextValues slab.values slab.valueOffsets nValues
        FIXED_LEN_BYTE_ARRAY _ ->
            stitchValues layout repVec defVec
                <$> readTextValues slab.values slab.valueOffsets nValues

stitchValues ::
    forall a.
    ( Columnable (Maybe [Maybe a])
    , Columnable (Maybe [Maybe [Maybe a]])
    , Columnable (Maybe [Maybe [Maybe [Maybe a]]])
    ) =>
    RepeatedLayout ->
    VU.Vector Int ->
    VU.Vector Int ->
    VB.Vector a ->
    Column
stitchValues layout repVec defVec values = case layout.maxRepetitionLevel of
    2 -> fromList (stitchList2 (maxDef - 2) maxDef repVec defVec values)
    3 -> fromList (stitchList3 (maxDef - 4) (maxDef - 2) maxDef repVec defVec values)
    _ -> fromList (stitchList maxDef repVec defVec values)
  where
    maxDef = layout.maxDefinitionLevel

readInt32LevelVec :: Ptr Int32 -> Int -> IO (VU.Vector Int)
readInt32LevelVec ptr n =
    VU.generateM n (\i -> fromIntegral <$> peekElemOff ptr i)

readStorableValues :: forall a. (Storable a) => Ptr Word8 -> Int -> IO (VB.Vector a)
readStorableValues ptr n =
    VB.generateM n (peekElemOff (castPtr ptr :: Ptr a))

readBoolValues :: Ptr Word8 -> Int -> IO (VB.Vector Bool)
readBoolValues ptr n =
    VB.generateM n (\i -> (/= (0 :: Word8)) <$> peekElemOff ptr i)

readInt96Values :: Ptr Word8 -> Int -> IO (VB.Vector UTCTime)
readInt96Values ptr n =
    VB.generateM n $ \i -> do
        let base = ptr `plusPtr` (i * 12)
        nanos <- peek (castPtr base :: Ptr Word64)
        jdn <- peek (castPtr (base `plusPtr` 8) :: Ptr Word32)
        pure (julianDayAndNanosToUTCTime (fromIntegral jdn) nanos)

readTextValues :: Ptr Word8 -> Ptr Int64 -> Int -> IO (VB.Vector T.Text)
readTextValues bytesPtr offsPtr n =
    VB.generateM n $ \i -> do
        start <- fromIntegral <$> peekElemOff offsPtr i
        end <- fromIntegral <$> peekElemOff offsPtr (i + 1)
        bs <- BS.packCStringLen (castPtr (bytesPtr `plusPtr` start), end - start)
        pure (decodeUtf8Lenient bs)

checkStatus :: String -> Int32 -> IO ()
checkStatus label rc
    | rc == (#const PQ_OK) = pure ()
    | rc == (#const PQ_ERR_CORRUPT) = error (label <> ": corrupt Parquet data")
    | rc == (#const PQ_ERR_UNSUPPORTED) =
        error (label <> ": unsupported Parquet feature or encoding")
    | rc == (#const PQ_ERR_OOM) = error (label <> ": out of memory in C decoder")
    | rc == (#const PQ_ERR_DECOMPRESS) =
        error (label <> ": page decompression failed")
    | otherwise = error (label <> ": C decoder failed with status " <> show rc)

codecToCode :: CompressionCodec -> Int32
codecToCode (UNCOMPRESSED _) = (#const PQ_CODEC_UNCOMPRESSED)
codecToCode (SNAPPY _) = (#const PQ_CODEC_SNAPPY)
codecToCode (GZIP _) = (#const PQ_CODEC_GZIP)
codecToCode (ZSTD _) = (#const PQ_CODEC_ZSTD)
codecToCode other = error ("Unsupported compression type: " <> show other)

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
pageKindFromCode _ = Nothing

pageEncToCode :: PageEncoding -> Int32
pageEncToCode EncPlain = (#const PQ_ENC_PLAIN)
pageEncToCode EncDict = (#const PQ_ENC_DICT)
pageEncToCode EncRle = (#const PQ_ENC_RLE)
pageEncToCode EncOther = (#const PQ_ENC_OTHER)

pageEncFromCode :: Int32 -> Maybe PageEncoding
pageEncFromCode (#const PQ_ENC_PLAIN) = Just EncPlain
pageEncFromCode (#const PQ_ENC_DICT) = Just EncDict
pageEncFromCode (#const PQ_ENC_RLE) = Just EncRle
pageEncFromCode (#const PQ_ENC_OTHER) = Just EncOther
pageEncFromCode _ = Nothing

data CPageHeader = CPageHeader
    { payloadOffset :: !Int64
    , pageKind :: !Int32
    , headerBytes :: !Int32
    , compressedBytes :: !Int32
    , uncompressedBytes :: !Int32
    , numValues :: !Int32
    , encoding :: !Int32
    , defEncoding :: !Int32
    , repEncoding :: !Int32
    , defByteLen :: !Int32
    , repByteLen :: !Int32
    , isCompressed :: !Int32
    }

toCPageHeader :: ParsedPageHeader -> CPageHeader
toCPageHeader h =
    CPageHeader
        { payloadOffset = h.payloadOffset
        , pageKind = pageKindToCode h.pageKind
        , headerBytes = fromIntegral h.headerBytes
        , compressedBytes = fromIntegral h.compressedBytes
        , uncompressedBytes = fromIntegral h.uncompressedBytes
        , numValues = fromIntegral h.numValues
        , encoding = pageEncToCode h.encoding
        , defEncoding = pageEncToCode h.defEncoding
        , repEncoding = pageEncToCode h.repEncoding
        , defByteLen = fromIntegral h.defByteLen
        , repByteLen = fromIntegral h.repByteLen
        , isCompressed = if h.isCompressed then 1 else 0
        }

fromCPageHeader :: CPageHeader -> Maybe ParsedPageHeader
fromCPageHeader h = do
    kind <- pageKindFromCode h.pageKind
    enc <- pageEncFromCode h.encoding
    defEnc <- pageEncFromCode h.defEncoding
    repEnc <- pageEncFromCode h.repEncoding
    pure
        ParsedPageHeader
            { payloadOffset = h.payloadOffset
            , pageKind = kind
            , headerBytes = fromIntegral h.headerBytes
            , compressedBytes = fromIntegral h.compressedBytes
            , uncompressedBytes = fromIntegral h.uncompressedBytes
            , numValues = fromIntegral h.numValues
            , encoding = enc
            , defEncoding = defEnc
            , repEncoding = repEnc
            , defByteLen = fromIntegral h.defByteLen
            , repByteLen = fromIntegral h.repByteLen
            , isCompressed = h.isCompressed /= 0
            }

instance Storable CPageHeader where
    sizeOf _ = (#size pq_page_header_t)
    alignment _ = (#alignment pq_page_header_t)
    peek p =
        CPageHeader
            <$> (#peek pq_page_header_t, payload_offset) p
            <*> (#peek pq_page_header_t, page_kind) p
            <*> (#peek pq_page_header_t, header_bytes) p
            <*> (#peek pq_page_header_t, compressed_bytes) p
            <*> (#peek pq_page_header_t, uncompressed_bytes) p
            <*> (#peek pq_page_header_t, num_values) p
            <*> (#peek pq_page_header_t, encoding) p
            <*> (#peek pq_page_header_t, def_encoding) p
            <*> (#peek pq_page_header_t, rep_encoding) p
            <*> (#peek pq_page_header_t, def_byte_len) p
            <*> (#peek pq_page_header_t, rep_byte_len) p
            <*> (#peek pq_page_header_t, is_compressed) p
    poke p h = do
        (#poke pq_page_header_t, payload_offset) p h.payloadOffset
        (#poke pq_page_header_t, page_kind) p h.pageKind
        (#poke pq_page_header_t, header_bytes) p h.headerBytes
        (#poke pq_page_header_t, compressed_bytes) p h.compressedBytes
        (#poke pq_page_header_t, uncompressed_bytes) p h.uncompressedBytes
        (#poke pq_page_header_t, num_values) p h.numValues
        (#poke pq_page_header_t, encoding) p h.encoding
        (#poke pq_page_header_t, def_encoding) p h.defEncoding
        (#poke pq_page_header_t, rep_encoding) p h.repEncoding
        (#poke pq_page_header_t, def_byte_len) p h.defByteLen
        (#poke pq_page_header_t, rep_byte_len) p h.repByteLen
        (#poke pq_page_header_t, is_compressed) p h.isCompressed

data CSliceSource = CSliceSource
    { fileBytes :: !(Ptr Word8)
    , fileLen :: !CSize
    , codec :: !Int32
    , isParsed :: !Int32
    , rawDictOffset :: !Int64
    , rawDictLen :: !Int64
    , rawDataOffset :: !Int64
    , rawDataLen :: !Int64
    , parsedDict :: !(Ptr CPageHeader)
    , parsedPages :: !(Ptr CPageHeader)
    , numParsedPages :: !CSize
    }

instance Storable CSliceSource where
    sizeOf _ = (#size pq_slice_source_t)
    alignment _ = (#alignment pq_slice_source_t)
    peek p =
        CSliceSource
            <$> (#peek pq_slice_source_t, file_bytes) p
            <*> (#peek pq_slice_source_t, file_len) p
            <*> (#peek pq_slice_source_t, codec) p
            <*> (#peek pq_slice_source_t, is_parsed) p
            <*> (#peek pq_slice_source_t, raw_dict_offset) p
            <*> (#peek pq_slice_source_t, raw_dict_len) p
            <*> (#peek pq_slice_source_t, raw_data_offset) p
            <*> (#peek pq_slice_source_t, raw_data_len) p
            <*> (#peek pq_slice_source_t, parsed_dict) p
            <*> (#peek pq_slice_source_t, parsed_pages) p
            <*> (#peek pq_slice_source_t, num_parsed_pages) p
    poke p s = do
        (#poke pq_slice_source_t, file_bytes) p s.fileBytes
        (#poke pq_slice_source_t, file_len) p s.fileLen
        (#poke pq_slice_source_t, codec) p s.codec
        (#poke pq_slice_source_t, is_parsed) p s.isParsed
        (#poke pq_slice_source_t, raw_dict_offset) p s.rawDictOffset
        (#poke pq_slice_source_t, raw_dict_len) p s.rawDictLen
        (#poke pq_slice_source_t, raw_data_offset) p s.rawDataOffset
        (#poke pq_slice_source_t, raw_data_len) p s.rawDataLen
        (#poke pq_slice_source_t, parsed_dict) p s.parsedDict
        (#poke pq_slice_source_t, parsed_pages) p s.parsedPages
        (#poke pq_slice_source_t, num_parsed_pages) p s.numParsedPages

data CValidityDst = CValidityDst
    { bitmapPtr :: !(Ptr Word8)
    , rowOffset :: !Int64
    , outHasNullPtr :: !(Ptr Word8)
    , maxDef :: !Int32
    }

instance Storable CValidityDst where
    sizeOf _ = (#size pq_validity_dst_t)
    alignment _ = (#alignment pq_validity_dst_t)
    peek p =
        CValidityDst
            <$> (#peek pq_validity_dst_t, bitmap) p
            <*> (#peek pq_validity_dst_t, row_offset) p
            <*> (#peek pq_validity_dst_t, out_has_null) p
            <*> (#peek pq_validity_dst_t, max_def) p
    poke p v = do
        (#poke pq_validity_dst_t, bitmap) p v.bitmapPtr
        (#poke pq_validity_dst_t, row_offset) p v.rowOffset
        (#poke pq_validity_dst_t, out_has_null) p v.outHasNullPtr
        (#poke pq_validity_dst_t, max_def) p v.maxDef

data CFixedDst = CFixedDst
    { physType :: !Int32
    , outKind :: !Int32
    , decimalDivisor :: !CDouble
    , expectedRows :: !Int64
    , dstRowOffset :: !Int64
    , valuesPtr :: !(Ptr Word8)
    }

instance Storable CFixedDst where
    sizeOf _ = (#size pq_fixed_dst_t)
    alignment _ = (#alignment pq_fixed_dst_t)
    peek p =
        CFixedDst
            <$> (#peek pq_fixed_dst_t, phys_type) p
            <*> (#peek pq_fixed_dst_t, out_kind) p
            <*> (#peek pq_fixed_dst_t, decimal_divisor) p
            <*> (#peek pq_fixed_dst_t, expected_rows) p
            <*> (#peek pq_fixed_dst_t, dst_row_offset) p
            <*> (#peek pq_fixed_dst_t, values) p
    poke p d = do
        (#poke pq_fixed_dst_t, phys_type) p d.physType
        (#poke pq_fixed_dst_t, out_kind) p d.outKind
        (#poke pq_fixed_dst_t, decimal_divisor) p d.decimalDivisor
        (#poke pq_fixed_dst_t, expected_rows) p d.expectedRows
        (#poke pq_fixed_dst_t, dst_row_offset) p d.dstRowOffset
        (#poke pq_fixed_dst_t, values) p d.valuesPtr

data CRepeatedSlab = CRepeatedSlab
    { repLevels :: !(Ptr Int32)
    , defLevels :: !(Ptr Int32)
    , nLevels :: !CSize
    , nValues :: !CSize
    , values :: !(Ptr Word8)
    , valueOffsets :: !(Ptr Int64)
    }

instance Storable CRepeatedSlab where
    sizeOf _ = (#size pq_repeated_slab_t)
    alignment _ = (#alignment pq_repeated_slab_t)
    peek p =
        CRepeatedSlab
            <$> (#peek pq_repeated_slab_t, rep_levels) p
            <*> (#peek pq_repeated_slab_t, def_levels) p
            <*> (#peek pq_repeated_slab_t, n_levels) p
            <*> (#peek pq_repeated_slab_t, n_values) p
            <*> (#peek pq_repeated_slab_t, values) p
            <*> (#peek pq_repeated_slab_t, value_offsets) p
    poke p r = do
        (#poke pq_repeated_slab_t, rep_levels) p r.repLevels
        (#poke pq_repeated_slab_t, def_levels) p r.defLevels
        (#poke pq_repeated_slab_t, n_levels) p r.nLevels
        (#poke pq_repeated_slab_t, n_values) p r.nValues
        (#poke pq_repeated_slab_t, values) p r.values
        (#poke pq_repeated_slab_t, value_offsets) p r.valueOffsets
