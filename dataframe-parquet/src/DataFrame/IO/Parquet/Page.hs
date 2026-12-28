{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}

module DataFrame.IO.Parquet.Page (
    -- Types
    PageDecoder,
    UnboxedPageDecoder,
    -- Per-type decoders
    boolDecoder,
    int32Decoder,
    int64Decoder,
    int96Decoder,
    floatDecoder,
    doubleDecoder,
    byteArrayDecoder,
    fixedLenByteArrayDecoder,
    -- Page iteration
    foldColumnPagesM,
    foldColumnDataPagesM,
    RawPage,
    decodeRequiredNumericInto,
    decodeByteArrayChunk,
    decodeChunkAtSortedRows,
    appendStringPageIO,
    appendNullableStringPageIO,
) where

import Control.Monad (when)
import Control.Monad.IO.Class (MonadIO (liftIO))
import Control.Monad.ST (RealWorld, runST, stToIO)
import Data.Bits (shiftR, (.&.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Unsafe as BSU
import Data.Int (Int32, Int64)
import Data.Maybe (fromJust, fromMaybe, isNothing)
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Text.Encoding (decodeUtf8Lenient)
import Data.Time (UTCTime)
import qualified Data.Vector as VB
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word32, Word8)
import DataFrame.IO.Parquet.Decompress (decompressData)
import DataFrame.IO.Parquet.Dictionary (
    DictVals (..),
    dictText,
    readDictVals,
    word32At,
    word64At,
 )
import DataFrame.IO.Parquet.Encoding (
    decodeDictIndices,
    decodeRLEBitPackedHybrid,
    rleHybridFold,
 )
import DataFrame.IO.Parquet.Levels (readLevelsV1, readLevelsV2)
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    CompressionCodec,
    DataPageHeader (..),
    DataPageHeaderV2 (..),
    DictionaryPageHeader (..),
    Encoding (..),
    PageHeader (..),
    PageType (..),
    ThriftType (..),
    unField,
 )
import DataFrame.IO.Parquet.Time (int96ToUTCTime)
import DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    foldNullable,
    foldNullableUnboxed,
 )
import DataFrame.IO.Utils.RandomAccess (RandomAccess (..), Range (Range))
import DataFrame.Internal.Binary (littleEndianInt32)
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.Column.Builder (
    TextBuilder,
    appendDictNullablePageIO,
    appendDictPageIO,
    appendPlainNullablePageIO,
    appendPlainPageIO,
    concatColumns,
    freezeTextChunk,
    mergeTextChunks,
    newTextBuilder,
 )
import Foreign.Ptr (Ptr, castPtr, plusPtr)
import GHC.Float (castWord32ToFloat, castWord64ToDouble)
import Pinch (decodeWithLeftovers)
import qualified Pinch

-- | A type-specific page decoder.
type PageDecoder a =
    Maybe DictVals -> Encoding -> Int -> BS.ByteString -> VB.Vector a

type UnboxedPageDecoder a =
    Maybe DictVals -> Encoding -> Int -> BS.ByteString -> VU.Vector a

boolDecoder :: UnboxedPageDecoder Bool
boolDecoder mDict enc nPresent bs = case enc of
    -- PLAIN bools are bit-packed; index the bits directly, avoiding a list.
    PLAIN _ ->
        VU.generate nPresent $ \i ->
            (BSU.unsafeIndex bs (i `shiftR` 3) `shiftR` (i .&. 7)) .&. 1 == 1
    RLE_DICTIONARY _ -> gatherDict "boolDecoder" getBool mDict nPresent bs
    PLAIN_DICTIONARY _ -> gatherDict "boolDecoder" getBool mDict nPresent bs
    _ -> error ("boolDecoder: unsupported encoding " ++ show enc)
  where
    getBool (DBool ds) = Just ds
    getBool _ = Nothing

int32Decoder :: UnboxedPageDecoder Int32
int32Decoder mDict enc nPresent bs = case enc of
    PLAIN _ -> readNInt32 nPresent bs
    RLE_DICTIONARY _ -> gatherDict "int32Decoder" getInt32 mDict nPresent bs
    PLAIN_DICTIONARY _ -> gatherDict "int32Decoder" getInt32 mDict nPresent bs
    _ -> error ("int32Decoder: unsupported encoding " ++ show enc)
  where
    getInt32 (DInt32 ds) = Just ds
    getInt32 _ = Nothing

int64Decoder :: UnboxedPageDecoder Int64
int64Decoder mDict enc nPresent bs = case enc of
    PLAIN _ -> readNInt64 nPresent bs
    RLE_DICTIONARY _ -> gatherDict "int64Decoder" getInt64 mDict nPresent bs
    PLAIN_DICTIONARY _ -> gatherDict "int64Decoder" getInt64 mDict nPresent bs
    _ -> error ("int64Decoder: unsupported encoding " ++ show enc)
  where
    getInt64 (DInt64 ds) = Just ds
    getInt64 _ = Nothing

int96Decoder :: PageDecoder UTCTime
int96Decoder mDict enc nPresent bs = case enc of
    PLAIN _ -> VB.fromList (readNInt96 nPresent bs)
    RLE_DICTIONARY _ -> lookupDict mDict nPresent bs getInt96
    PLAIN_DICTIONARY _ -> lookupDict mDict nPresent bs getInt96
    _ -> error ("int96Decoder: unsupported encoding " ++ show enc)
  where
    getInt96 (DInt96 ds) i = VB.unsafeIndex ds i
    getInt96 d _ = error ("int96Decoder: wrong dict type, got " ++ show d)

floatDecoder :: UnboxedPageDecoder Float
floatDecoder mDict enc nPresent bs = case enc of
    PLAIN _ -> readNFloat nPresent bs
    RLE_DICTIONARY _ -> gatherDict "floatDecoder" getFloat mDict nPresent bs
    PLAIN_DICTIONARY _ -> gatherDict "floatDecoder" getFloat mDict nPresent bs
    _ -> error ("floatDecoder: unsupported encoding " ++ show enc)
  where
    getFloat (DFloat ds) = Just ds
    getFloat _ = Nothing

doubleDecoder :: UnboxedPageDecoder Double
doubleDecoder mDict enc nPresent bs = case enc of
    PLAIN _ -> readNDouble nPresent bs
    RLE_DICTIONARY _ -> gatherDict "doubleDecoder" getDouble mDict nPresent bs
    PLAIN_DICTIONARY _ -> gatherDict "doubleDecoder" getDouble mDict nPresent bs
    _ -> error ("doubleDecoder: unsupported encoding " ++ show enc)
  where
    getDouble (DDouble ds) = Just ds
    getDouble _ = Nothing

byteArrayDecoder :: PageDecoder T.Text
byteArrayDecoder mDict enc nPresent bs = case enc of
    PLAIN _ -> VB.fromList (readNTexts nPresent bs)
    RLE_DICTIONARY _ -> lookupDict mDict nPresent bs getText
    PLAIN_DICTIONARY _ -> lookupDict mDict nPresent bs getText
    _ -> error ("byteArrayDecoder: unsupported encoding " ++ show enc)
  where
    getText = dictText

fixedLenByteArrayDecoder :: Int -> PageDecoder T.Text
fixedLenByteArrayDecoder len mDict enc nPresent bs = case enc of
    PLAIN _ -> VB.fromList (readNFixedTexts len nPresent bs)
    RLE_DICTIONARY _ -> lookupDict mDict nPresent bs getText
    PLAIN_DICTIONARY _ -> lookupDict mDict nPresent bs getText
    _ -> error ("fixedLenByteArrayDecoder: unsupported encoding " ++ show enc)
  where
    getText = dictText

-- | Decode RLE\/bit-packed indices and look each up in the dictionary.
lookupDict ::
    Maybe DictVals ->
    Int ->
    BS.ByteString ->
    (DictVals -> Int -> a) ->
    VB.Vector a
lookupDict mDict nPresent bs f = case mDict of
    Nothing -> error "Dictionary-encoded page but no dictionary page seen"
    Just dict ->
        let (idxs, _) = decodeDictIndices nPresent bs
         in VB.generate nPresent (f dict . VU.unsafeIndex idxs)

-- | Decode dictionary indices and gather from an unboxed dictionary.
gatherDict ::
    (VU.Unbox a) =>
    String ->
    (DictVals -> Maybe (VU.Vector a)) ->
    Maybe DictVals ->
    Int ->
    BS.ByteString ->
    VU.Vector a
gatherDict who pick mDict nPresent bs = case mDict of
    Nothing -> error (who ++ ": dictionary-encoded page but no dictionary page seen")
    Just dict -> case pick dict of
        Nothing -> error (who ++ ": wrong dict type, got " ++ show dict)
        Just ds -> case BS.uncons bs of
            Nothing -> error (who ++ ": empty index stream")
            Just (w0, rest) ->
                let (idxs, _) = decodeRLEBitPackedHybrid (fromIntegral w0) nPresent rest
                 in VU.map (VU.unsafeIndex ds . fromIntegral) idxs
{-# INLINE gatherDict #-}

-- | Read the raw (compressed) byte range for a column chunk.
readChunkBytes ::
    (RandomAccess m) =>
    ColumnChunk ->
    m (CompressionCodec, ThriftType, BS.ByteString)
readChunkBytes columnChunk = do
    let meta = fromJust . unField $ columnChunk.cc_meta_data
        codec = unField meta.cmd_codec
        pType = unField meta.cmd_type
        dataOffset = fromIntegral . unField $ meta.cmd_data_page_offset
        dictOffset = fromIntegral <$> unField meta.cmd_dictionary_page_offset
        offset = fromMaybe dataOffset dictOffset
        compLen = fromIntegral . unField $ meta.cmd_total_compressed_size
    rawBytes <- readBytes (Range offset compLen)
    return (codec, pType, rawBytes)

-- | A decoded DATA page handed to a fold step.
type RawPage =
    (Maybe DictVals, Encoding, Int, BS.ByteString, VU.Vector Int, VU.Vector Int)

-- | Left-fold a monadic step over every DATA page of every column chunk.
{-# INLINEABLE foldColumnDataPagesM #-}
foldColumnDataPagesM ::
    forall m acc.
    (RandomAccess m, MonadIO m) =>
    ColumnDescription ->
    [ColumnChunk] ->
    (acc -> RawPage -> m acc) ->
    acc ->
    m acc
foldColumnDataPagesM description chunks step = goChunks chunks
  where
    maxDef = fromIntegral description.maxDefinitionLevel :: Int
    maxRep = fromIntegral description.maxRepetitionLevel :: Int

    goChunks [] !acc = return acc
    goChunks (cc : ccs) !acc = do
        (codec, pType, rawBytes) <- readChunkBytes cc
        acc' <- goPages Nothing codec pType rawBytes acc
        goChunks ccs acc'

    goPages dict codec pType bs !acc
        | BS.null bs = return acc
        | otherwise = case parsePageHeader bs of
            Left e -> error ("foldColumnDataPagesM: failed to parse page header: " ++ e)
            Right (rest, hdr) -> do
                let compSz = fromIntegral . unField $ hdr.ph_compressed_page_size
                    uncmpSz = fromIntegral . unField $ hdr.ph_uncompressed_page_size
                    (pageData, rest') = BS.splitAt compSz rest
                case unField hdr.ph_type of
                    DICTIONARY_PAGE _ -> do
                        let dictHdr =
                                fromMaybe
                                    (error "DICTIONARY_PAGE: missing dictionary page header")
                                    (unField hdr.ph_dictionary_page_header)
                            numVals = unField dictHdr.diph_num_values
                        decompressed <- liftIO $ decompressData uncmpSz codec pageData
                        let d = readDictVals pType decompressed numVals description.typeLength
                        goPages (Just d) codec pType rest' acc
                    DATA_PAGE _ -> do
                        let dph =
                                fromMaybe
                                    (error "DATA_PAGE: missing data page header")
                                    (unField hdr.ph_data_page_header)
                            n = fromIntegral . unField $ dph.dph_num_values
                            enc = unField dph.dph_encoding
                        decompressed <- liftIO $ decompressData uncmpSz codec pageData
                        let (defLvls, repLvls, nPresent, valBytes) =
                                readLevelsV1 n maxDef maxRep decompressed
                        acc' <- step acc (dict, enc, nPresent, valBytes, defLvls, repLvls)
                        goPages dict codec pType rest' acc'
                    DATA_PAGE_V2 _ -> do
                        let dph2 =
                                fromMaybe
                                    (error "DATA_PAGE_V2: missing data page header v2")
                                    (unField hdr.ph_data_page_header_v2)
                            n = fromIntegral . unField $ dph2.dph2_num_values
                            enc = unField dph2.dph2_encoding
                            defLen = unField dph2.dph2_definition_levels_byte_length
                            repLen = unField dph2.dph2_repetition_levels_byte_length
                            -- V2 levels are never compressed, only the values.
                            isCompressed = fromMaybe True (unField dph2.dph2_is_compressed)
                            (defLvls, repLvls, nPresent, compValBytes) =
                                readLevelsV2 n maxDef maxRep repLen defLen pageData
                        valBytes <-
                            if isCompressed
                                then liftIO $ decompressData uncmpSz codec compValBytes
                                else pure compValBytes
                        acc' <- step acc (dict, enc, nPresent, valBytes, defLvls, repLvls)
                        goPages dict codec pType rest' acc'
                    INDEX_PAGE _ -> goPages dict codec pType rest' acc

-- | Left-fold over per-page value triples with a given decoder.
{-# INLINEABLE foldColumnPagesM #-}
foldColumnPagesM ::
    forall m v a acc.
    (RandomAccess m, MonadIO m, VG.Vector v a) =>
    ColumnDescription ->
    (Maybe DictVals -> Encoding -> Int -> BS.ByteString -> v a) ->
    [ColumnChunk] ->
    (acc -> (v a, VU.Vector Int, VU.Vector Int) -> m acc) ->
    acc ->
    m acc
foldColumnPagesM description decoder chunks step =
    foldColumnDataPagesM description chunks $
        \acc (dict, enc, nPresent, valBytes, defLvls, repLvls) ->
            step acc (decoder dict enc nPresent valBytes, defLvls, repLvls)

-- | Read Word32 dictionary indices from a bit-width-prefixed DATA_PAGE.
decodeRawDictIndices :: Int -> BS.ByteString -> VU.Vector Word32
decodeRawDictIndices nPresent bs = case BS.uncons bs of
    Nothing
        | nPresent <= 0 -> VU.empty
        | otherwise -> error "decodeRawDictIndices: empty index stream"
    Just (w0, rest0) -> fst (decodeRLEBitPackedHybrid (fromIntegral w0) nPresent rest0)
{-# INLINE decodeRawDictIndices #-}

-- | Append a non-nullable BYTE_ARRAY page's strings into a 'TextBuilder'.
appendStringPageIO ::
    TextBuilder RealWorld ->
    Maybe DictVals ->
    Encoding ->
    Int ->
    BS.ByteString ->
    IO ()
appendStringPageIO builder mDict enc nPresent bs = case enc of
    PLAIN _ -> BSU.unsafeUseAsCStringLen bs $ \(cptr, _len) ->
        appendPlainPageIO builder nPresent (castPtr cptr)
    RLE_DICTIONARY _ -> dictAppend
    PLAIN_DICTIONARY _ -> dictAppend
    _ -> error ("appendStringPageIO: unsupported encoding " ++ show enc)
  where
    dictAppend = case mDict of
        Just (DText starts lens dictBytes) ->
            BSU.unsafeUseAsCStringLen dictBytes $ \(cptr, _) ->
                let !rawIdxs = decodeRawDictIndices nPresent bs
                 in appendDictPageIO builder (castPtr cptr) starts lens rawIdxs
        Just d -> error ("appendStringPageIO: wrong dict type, got " ++ show d)
        Nothing -> error "appendStringPageIO: dictionary-encoded page but no dictionary seen"

-- | Append a nullable BYTE_ARRAY page into a 'TextBuilder'.
appendNullableStringPageIO ::
    TextBuilder RealWorld ->
    Int ->
    Maybe DictVals ->
    Encoding ->
    Int ->
    BS.ByteString ->
    VU.Vector Int ->
    IO ()
appendNullableStringPageIO builder maxDef mDict enc nPresent bs defs
    | VU.null defs = appendStringPageIO builder mDict enc nPresent bs
    | otherwise = case enc of
        PLAIN _ -> BSU.unsafeUseAsCStringLen bs $ \(cptr, _len) ->
            appendPlainNullablePageIO builder maxDef nPresent defs (castPtr cptr)
        RLE_DICTIONARY _ -> dictAppend
        PLAIN_DICTIONARY _ -> dictAppend
        _ -> error ("appendNullableStringPageIO: unsupported encoding " ++ show enc)
  where
    dictAppend = case mDict of
        Just (DText starts lens dictBytes) ->
            BSU.unsafeUseAsCStringLen dictBytes $ \(cptr, _) ->
                let !rawIdxs = decodeRawDictIndices nPresent bs
                 in appendDictNullablePageIO builder maxDef (castPtr cptr) starts lens rawIdxs defs
        Just d -> error ("appendNullableStringPageIO: wrong dict type, got " ++ show d)
        Nothing ->
            error
                "appendNullableStringPageIO: dictionary-encoded page but no dictionary seen"

-- | Decode a BYTE_ARRAY chunk, preserving dictionary encoding when possible.
decodeByteArrayChunk ::
    forall m.
    (RandomAccess m, MonadIO m) =>
    Int ->
    ColumnDescription ->
    ColumnChunk ->
    m DI.Column
decodeByteArrayChunk rgRows description chunk = do
    (codec, pType, rawBytes) <- readChunkBytes chunk
    let !maxDef = fromIntegral description.maxDefinitionLevel :: Int
        !maxRep = fromIntegral description.maxRepetitionLevel :: Int
        !baseHint =
            max (rgRows * 8) $ case unField (cc_meta_data chunk) of
                Just meta -> fromIntegral (unField (cmd_total_uncompressed_size meta))
                Nothing -> rgRows * 16
    liftIO (goDict Nothing Nothing 0 codec pType maxDef maxRep baseHint rawBytes)
  where
    isDictEnc (RLE_DICTIONARY _) = True
    isDictEnc (PLAIN_DICTIONARY _) = True
    isDictEnc _ = False

    -- Pack a DText dictionary into a contiguous UTF-8 Array + PackedOffsets.
    freezeDictBase ::
        VU.Vector Int -> VU.Vector Int -> BS.ByteString -> IO (TA.Array, VU.Vector Int)
    freezeDictBase starts lens dictBytes =
        BSU.unsafeUseAsCStringLen dictBytes $ \(cptr, _) -> stToIO $ do
            let !p = castPtr cptr :: Ptr Word8
                !nDict = VU.length lens
                !totalBytes = VU.sum lens
            arr <- TA.new (max 1 totalBytes)
            offs <- VUM.unsafeNew (nDict + 1)
            VUM.unsafeWrite offs 0 0
            let loop !pos !i
                    | i >= nDict = pure ()
                    | otherwise = do
                        let !l = VU.unsafeIndex lens i
                            !endP = pos + l
                        when (l > 0) $
                            TA.copyFromPointer arr pos (p `plusPtr` VU.unsafeIndex starts i) l
                        VUM.unsafeWrite offs (i + 1) endP
                        loop endP (i + 1)
            loop 0 0
            fArr <- TA.unsafeFreeze arr
            fOffs <- VU.unsafeFreeze offs
            pure (fArr, fOffs)

    -- Switch to a pre-sized TextBuilder for PLAIN or nullable pages.
    spillToBuilder ::
        Maybe DictVals ->
        Maybe (VUM.IOVector Int32) ->
        Int ->
        Int ->
        IO (TextBuilder RealWorld)
    spillToBuilder mDict mSel !rowOff !baseHint = case (mDict, mSel) of
        (Just (DText starts lens dictBytes), Just selVec) | rowOff > 0 -> do
            let sumPrev !i !tot
                    | i >= rowOff = pure tot
                    | otherwise = do
                        !d <- fromIntegral <$> VUM.unsafeRead selVec i
                        sumPrev (i + 1) (tot + VU.unsafeIndex lens d)
            !prevBytes <- sumPrev 0 0
            let !estTotal =
                    max
                        baseHint
                        (((prevBytes * rgRows) `div` max 1 rowOff) + (prevBytes `shiftR` 3) + 65536)
            builder <- stToIO (newTextBuilder rgRows estTotal)
            BSU.unsafeUseAsCStringLen dictBytes $ \(cptr, _) -> do
                let !p = castPtr cptr :: Ptr Word8
                rawPrefix <-
                    VU.generateM
                        rowOff
                        (fmap (fromIntegral :: Int32 -> Word32) . VUM.unsafeRead selVec)
                appendDictPageIO builder p starts lens rawPrefix
            pure builder
        _ -> stToIO (newTextBuilder rgRows baseHint)

    goDict ::
        Maybe DictVals ->
        Maybe (VUM.IOVector Int32) ->
        Int ->
        CompressionCodec ->
        ThriftType ->
        Int ->
        Int ->
        Int ->
        BS.ByteString ->
        IO DI.Column
    goDict mDict mSel !rowOff codec pType !maxDef !maxRep !baseHint bs
        | BS.null bs = case (mDict, mSel) of
            (Just (DText starts lens dictBytes), Just selVec) -> do
                (dArr, dOffs) <- freezeDictBase starts lens dictBytes
                fSel <- VU.unsafeFreeze (VUM.unsafeSlice 0 rowOff selVec)
                let !dictLen = VU.length dOffs - 1
                    !dictVals =
                        DI.mkPhysicalArray
                            dictLen
                            DI.AllValid
                            (DI.PackedBytesStorage (DI.mkPackedBytes dArr dOffs))
                    !pa =
                        DI.mkDictionaryArray
                            DI.AllValid
                            (DI.Indices32 fSel)
                            (DI.DictionaryProperties True False)
                            dictVals
                pure (DI.Column DI.LText pa)
            _ -> do
                let !emptyArr = runST (TA.new 1 >>= TA.unsafeFreeze)
                pure
                    ( DI.mkTextColumn
                        rowOff
                        DI.AllValid
                        (DI.mkPackedBytes emptyArr (VU.replicate (rowOff + 1) 0))
                    )
        | otherwise = case parsePageHeader bs of
            Left e -> error ("decodeByteArrayChunk: failed to parse page header: " ++ e)
            Right (rest, hdr) -> do
                let !compSz = fromIntegral . unField $ hdr.ph_compressed_page_size
                    !uncmpSz = fromIntegral . unField $ hdr.ph_uncompressed_page_size
                    (pageData, rest') = BS.splitAt compSz rest
                case unField hdr.ph_type of
                    DICTIONARY_PAGE _ -> do
                        let dictHdr =
                                fromMaybe
                                    (error "DICTIONARY_PAGE: missing dictionary page header")
                                    (unField hdr.ph_dictionary_page_header)
                            numVals = unField dictHdr.diph_num_values
                        decompressed <- decompressData uncmpSz codec pageData
                        let !d = readDictVals pType decompressed numVals description.typeLength
                        goDict (Just d) mSel rowOff codec pType maxDef maxRep baseHint rest'
                    DATA_PAGE _ -> do
                        let dph =
                                fromMaybe
                                    (error "DATA_PAGE: missing data page header")
                                    (unField hdr.ph_data_page_header)
                            !n = fromIntegral . unField $ dph.dph_num_values
                            enc = unField dph.dph_encoding
                        decompressed <- decompressData uncmpSz codec pageData
                        let (defLvls, _, nPresent, valBytes) =
                                readLevelsV1 n maxDef maxRep decompressed
                        handleDictOrSpill
                            mDict
                            mSel
                            rowOff
                            codec
                            pType
                            maxDef
                            maxRep
                            baseHint
                            enc
                            n
                            nPresent
                            defLvls
                            valBytes
                            rest'
                    DATA_PAGE_V2 _ -> do
                        let dph2 =
                                fromMaybe
                                    (error "DATA_PAGE_V2: missing data page header v2")
                                    (unField hdr.ph_data_page_header_v2)
                            !n = fromIntegral . unField $ dph2.dph2_num_values
                            enc = unField dph2.dph2_encoding
                            defLen = unField dph2.dph2_definition_levels_byte_length
                            repLen = unField dph2.dph2_repetition_levels_byte_length
                            isCompressed = fromMaybe True (unField dph2.dph2_is_compressed)
                            (defLvls, _, nPresent, compValBytes) =
                                readLevelsV2 n maxDef maxRep repLen defLen pageData
                        valBytes <-
                            if isCompressed
                                then
                                    decompressData
                                        (uncmpSz - fromIntegral defLen - fromIntegral repLen)
                                        codec
                                        compValBytes
                                else pure compValBytes
                        handleDictOrSpill
                            mDict
                            mSel
                            rowOff
                            codec
                            pType
                            maxDef
                            maxRep
                            baseHint
                            enc
                            n
                            nPresent
                            defLvls
                            valBytes
                            rest'
                    INDEX_PAGE _ ->
                        goDict mDict mSel rowOff codec pType maxDef maxRep baseHint rest'

    handleDictOrSpill mDict mSel !rowOff codec pType !maxDef !maxRep !baseHint enc !n !nPresent defLvls valBytes rest'
        | isDictEnc enc
        , Just (DText{}) <- mDict
        , VU.null defLvls
        , rowOff + n <= rgRows = do
            selVec <- case mSel of
                Just sv -> pure sv
                Nothing -> VUM.unsafeNew rgRows
            case BS.uncons valBytes of
                Nothing | n > 0 -> error "decodeByteArrayChunk: empty RLE_DICTIONARY stream"
                Nothing -> pure ()
                Just (w0, rleRest) ->
                    stToIO $
                        rleHybridFold (fromIntegral w0) n rleRest $ \j w ->
                            VUM.unsafeWrite selVec (rowOff + j) (fromIntegral w)
            goDict mDict (Just selVec) (rowOff + n) codec pType maxDef maxRep baseHint rest'
        | otherwise = do
            builder <- spillToBuilder mDict mSel rowOff baseHint
            if maxDef == 0 || VU.null defLvls
                then appendStringPageIO builder mDict enc nPresent valBytes
                else
                    appendNullableStringPageIO builder maxDef mDict enc nPresent valBytes defLvls
            goBuilder builder mDict codec pType maxDef maxRep rest'

    goBuilder ::
        TextBuilder RealWorld ->
        Maybe DictVals ->
        CompressionCodec ->
        ThriftType ->
        Int ->
        Int ->
        BS.ByteString ->
        IO DI.Column
    goBuilder builder mDict codec pType !maxDef !maxRep bs
        | BS.null bs = do
            chunkOut <- stToIO (freezeTextChunk builder)
            pure (mergeTextChunks [chunkOut])
        | otherwise = case parsePageHeader bs of
            Left e -> error ("decodeByteArrayChunk: failed to parse page header: " ++ e)
            Right (rest, hdr) -> do
                let !compSz = fromIntegral . unField $ hdr.ph_compressed_page_size
                    !uncmpSz = fromIntegral . unField $ hdr.ph_uncompressed_page_size
                    (pageData, rest') = BS.splitAt compSz rest
                case unField hdr.ph_type of
                    DICTIONARY_PAGE _ -> do
                        let dictHdr =
                                fromMaybe
                                    (error "DICTIONARY_PAGE: missing dictionary page header")
                                    (unField hdr.ph_dictionary_page_header)
                            numVals = unField dictHdr.diph_num_values
                        decompressed <- decompressData uncmpSz codec pageData
                        let !d = readDictVals pType decompressed numVals description.typeLength
                        goBuilder builder (Just d) codec pType maxDef maxRep rest'
                    DATA_PAGE _ -> do
                        let dph =
                                fromMaybe
                                    (error "DATA_PAGE: missing data page header")
                                    (unField hdr.ph_data_page_header)
                            !n = fromIntegral . unField $ dph.dph_num_values
                            enc = unField dph.dph_encoding
                        decompressed <- decompressData uncmpSz codec pageData
                        let (defLvls, _, nPresent, valBytes) =
                                readLevelsV1 n maxDef maxRep decompressed
                        if maxDef == 0 || VU.null defLvls
                            then appendStringPageIO builder mDict enc nPresent valBytes
                            else
                                appendNullableStringPageIO builder maxDef mDict enc nPresent valBytes defLvls
                        goBuilder builder mDict codec pType maxDef maxRep rest'
                    DATA_PAGE_V2 _ -> do
                        let dph2 =
                                fromMaybe
                                    (error "DATA_PAGE_V2: missing data page header v2")
                                    (unField hdr.ph_data_page_header_v2)
                            !n = fromIntegral . unField $ dph2.dph2_num_values
                            enc = unField dph2.dph2_encoding
                            defLen = unField dph2.dph2_definition_levels_byte_length
                            repLen = unField dph2.dph2_repetition_levels_byte_length
                            isCompressed = fromMaybe True (unField dph2.dph2_is_compressed)
                            (defLvls, _, nPresent, compValBytes) =
                                readLevelsV2 n maxDef maxRep repLen defLen pageData
                        valBytes <-
                            if isCompressed
                                then
                                    decompressData
                                        (uncmpSz - fromIntegral defLen - fromIntegral repLen)
                                        codec
                                        compValBytes
                                else pure compValBytes
                        if maxDef == 0 || VU.null defLvls
                            then appendStringPageIO builder mDict enc nPresent valBytes
                            else
                                appendNullableStringPageIO builder maxDef mDict enc nPresent valBytes defLvls
                        goBuilder builder mDict codec pType maxDef maxRep rest'
                    INDEX_PAGE _ ->
                        goBuilder builder mDict codec pType maxDef maxRep rest'

data LazyDictState
    = LNoDict
    | LLazyDict !Int !Int32 !BS.ByteString
    | LReadyDict !DictVals

-- | Decode sorted 0-based @localRows@, returning 'Nothing' for nested lists.
decodeChunkAtSortedRows ::
    forall m.
    (RandomAccess m, MonadIO m) =>
    Int ->
    VU.Vector Int ->
    ColumnDescription ->
    ColumnChunk ->
    m (Maybe DI.Column)
decodeChunkAtSortedRows _rgRows localRows description chunk
    | description.maxRepetitionLevel /= 0 = pure Nothing
    | isNothing description.colElementType = error "Column has no Parquet type"
    | otherwise = do
        (codec, pType, rawBytes) <- readChunkBytes chunk
        let !maxDef = fromIntegral description.maxDefinitionLevel :: Int
            !nWant = VU.length localRows
        if nWant <= 0
            then
                Just
                    <$> liftIO
                        ( decodeSingleFlatPage
                            description
                            maxDef
                            Nothing
                            (PLAIN Pinch.enum)
                            0
                            0
                            VU.empty
                            BS.empty
                        )
            else
                Just <$> liftIO (walkPages LNoDict codec pType maxDef nWant 0 0 [] rawBytes)
  where
    isDictEnc (RLE_DICTIONARY _) = True
    isDictEnc (PLAIN_DICTIONARY _) = True
    isDictEnc _ = False

    findEnd !nWant !p !limit
        | p < nWant && VU.unsafeIndex localRows p < limit = findEnd nWant (p + 1) limit
        | otherwise = p

    ensureDict ::
        LazyDictState ->
        CompressionCodec ->
        ThriftType ->
        Encoding ->
        IO (LazyDictState, Maybe DictVals)
    ensureDict st codec pType enc = case st of
        LLazyDict dUncmp dNum dBytes
            | isDictEnc enc -> do
                dDecomp <- decompressData dUncmp codec dBytes
                let !dv = readDictVals pType dDecomp dNum description.typeLength
                pure (LReadyDict dv, Just dv)
        LReadyDict dv -> pure (st, Just dv)
        other -> pure (other, Nothing)

    walkPages ::
        LazyDictState ->
        CompressionCodec ->
        ThriftType ->
        Int ->
        Int ->
        Int ->
        Int ->
        [DI.Column] ->
        BS.ByteString ->
        IO DI.Column
    walkPages !dState codec pType !maxDef !nWant !pageStart !ptr acc bs
        | ptr >= nWant || BS.null bs =
            case reverse acc of
                [] ->
                    decodeSingleFlatPage
                        description
                        maxDef
                        Nothing
                        (PLAIN Pinch.enum)
                        0
                        0
                        VU.empty
                        BS.empty
                slices -> pure (concatColumns slices)
        | otherwise = case parsePageHeader bs of
            Left e -> error ("decodeChunkAtSortedRows: failed to parse page header: " ++ e)
            Right (rest, hdr) -> do
                let !compSz = fromIntegral . unField $ hdr.ph_compressed_page_size
                    !uncmpSz = fromIntegral . unField $ hdr.ph_uncompressed_page_size
                    (pageData, rest') = BS.splitAt compSz rest
                case unField hdr.ph_type of
                    DICTIONARY_PAGE _ -> do
                        let dictHdr =
                                fromMaybe
                                    (error "DICTIONARY_PAGE: missing dictionary page header")
                                    (unField hdr.ph_dictionary_page_header)
                            !numVals = unField dictHdr.diph_num_values
                        walkPages
                            (LLazyDict uncmpSz numVals pageData)
                            codec
                            pType
                            maxDef
                            nWant
                            pageStart
                            ptr
                            acc
                            rest'
                    DATA_PAGE _ -> do
                        let dph =
                                fromMaybe
                                    (error "DATA_PAGE: missing data page header")
                                    (unField hdr.ph_data_page_header)
                            !n = fromIntegral . unField $ dph.dph_num_values
                            !endPtr = findEnd nWant ptr (pageStart + n)
                        if endPtr == ptr
                            then walkPages dState codec pType maxDef nWant (pageStart + n) ptr acc rest'
                            else do
                                let enc = unField dph.dph_encoding
                                (!dState', mDict) <- ensureDict dState codec pType enc
                                decompressed <- decompressData uncmpSz codec pageData
                                let (defLvls, _, nPresent, valBytes) =
                                        readLevelsV1 n maxDef 0 decompressed
                                !sliceCol <-
                                    extractWantedFromPage
                                        description
                                        maxDef
                                        mDict
                                        enc
                                        n
                                        nPresent
                                        defLvls
                                        valBytes
                                        pageStart
                                        ptr
                                        endPtr
                                walkPages
                                    dState'
                                    codec
                                    pType
                                    maxDef
                                    nWant
                                    (pageStart + n)
                                    endPtr
                                    (sliceCol : acc)
                                    rest'
                    DATA_PAGE_V2 _ -> do
                        let dph2 =
                                fromMaybe
                                    (error "DATA_PAGE_V2: missing data page header v2")
                                    (unField hdr.ph_data_page_header_v2)
                            !n = fromIntegral . unField $ dph2.dph2_num_values
                            !endPtr = findEnd nWant ptr (pageStart + n)
                        if endPtr == ptr
                            then walkPages dState codec pType maxDef nWant (pageStart + n) ptr acc rest'
                            else do
                                let enc = unField dph2.dph2_encoding
                                    defLen = unField dph2.dph2_definition_levels_byte_length
                                    repLen = unField dph2.dph2_repetition_levels_byte_length
                                    isCompressed = fromMaybe True (unField dph2.dph2_is_compressed)
                                    (defLvls, _, nPresent, compValBytes) =
                                        readLevelsV2 n maxDef 0 repLen defLen pageData
                                (!dState', mDict) <- ensureDict dState codec pType enc
                                valBytes <-
                                    if isCompressed
                                        then
                                            decompressData
                                                (uncmpSz - fromIntegral defLen - fromIntegral repLen)
                                                codec
                                                compValBytes
                                        else pure compValBytes
                                !sliceCol <-
                                    extractWantedFromPage
                                        description
                                        maxDef
                                        mDict
                                        enc
                                        n
                                        nPresent
                                        defLvls
                                        valBytes
                                        pageStart
                                        ptr
                                        endPtr
                                walkPages
                                    dState'
                                    codec
                                    pType
                                    maxDef
                                    nWant
                                    (pageStart + n)
                                    endPtr
                                    (sliceCol : acc)
                                    rest'
                    INDEX_PAGE _ ->
                        walkPages dState codec pType maxDef nWant pageStart ptr acc rest'

    extractWantedFromPage ::
        ColumnDescription ->
        Int ->
        Maybe DictVals ->
        Encoding ->
        Int ->
        Int ->
        VU.Vector Int ->
        BS.ByteString ->
        Int ->
        Int ->
        Int ->
        IO DI.Column
    extractWantedFromPage desc !maxDef mDict enc !n !nPresent defLvls valBytes !pageStart !ptr !endPtr
        -- Copy only requested rows from a non-null dictionary page.
        | Just (BYTE_ARRAY _) <- desc.colElementType
        , isDictEnc enc
        , Just (DText starts lens dictBytes) <- mDict
        , maxDef == 0 || VU.null defLvls = do
            let !k = endPtr - ptr
                !allIdxs = decodeRawDictIndices n valBytes
                !wantedDictIdxs =
                    VU.generate k $ \j ->
                        VU.unsafeIndex allIdxs (VU.unsafeIndex localRows (ptr + j) - pageStart)
                !byteHint =
                    VU.foldl'
                        (\tot w -> tot + VU.unsafeIndex lens (fromIntegral w))
                        0
                        wantedDictIdxs
            builder <- stToIO (newTextBuilder k (max 16 byteHint))
            BSU.unsafeUseAsCStringLen dictBytes $ \(cptr, _) ->
                appendDictPageIO builder (castPtr cptr) starts lens wantedDictIdxs
            ch <- stToIO (freezeTextChunk builder)
            pure (mergeTextChunks [ch])
        | otherwise = do
            let !k = endPtr - ptr
                !pageIdxs =
                    VU.generate k (\j -> VU.unsafeIndex localRows (ptr + j) - pageStart)
            !fullPageCol <-
                decodeSingleFlatPage desc maxDef mDict enc n nPresent defLvls valBytes
            pure (DI.atIndicesStable pageIdxs fullPageCol)

    decodeSingleFlatPage ::
        ColumnDescription ->
        Int ->
        Maybe DictVals ->
        Encoding ->
        Int ->
        Int ->
        VU.Vector Int ->
        BS.ByteString ->
        IO DI.Column
    decodeSingleFlatPage desc !maxDef mDict enc !n !nPresent defLvls valBytes =
        case desc.colElementType of
            Just (BOOLEAN _) -> decodeUnb boolDecoder
            Just (INT32 _) -> decodeUnb int32Decoder
            Just (INT64 _) -> decodeUnb int64Decoder
            Just (INT96 _) -> decodeBox int96Decoder
            Just (FLOAT _) -> decodeUnb floatDecoder
            Just (DOUBLE _) -> decodeUnb doubleDecoder
            Just (BYTE_ARRAY _) -> do
                builder <- stToIO (newTextBuilder (max 1 n) (max 64 (BS.length valBytes)))
                when (n > 0) $
                    if maxDef == 0 || VU.null defLvls
                        then appendStringPageIO builder mDict enc nPresent valBytes
                        else
                            appendNullableStringPageIO builder maxDef mDict enc nPresent valBytes defLvls
                ch <- stToIO (freezeTextChunk builder)
                pure (mergeTextChunks [ch])
            Just (FIXED_LEN_BYTE_ARRAY _) -> case desc.typeLength of
                Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
                Just tl -> decodeBox (fixedLenByteArrayDecoder (fromIntegral tl))
            Nothing -> error "Column has no Parquet type"
      where
        decodeUnb ::
            forall a.
            (DI.Columnable a, VU.Unbox a) =>
            UnboxedPageDecoder a ->
            IO DI.Column
        decodeUnb dec
            | n <= 0 = pure (DI.fromUnboxedVector (VU.empty :: VU.Vector a))
            | maxDef == 0 || VU.null defLvls =
                pure (DI.fromUnboxedVector (dec mDict enc n valBytes))
            | otherwise =
                foldNullableUnboxed
                    maxDef
                    n
                    (\step z -> step z (dec mDict enc nPresent valBytes, defLvls, VU.empty))

        decodeBox ::
            forall a.
            (DI.Columnable a) =>
            PageDecoder a ->
            IO DI.Column
        decodeBox dec
            | n <= 0 = pure (DI.fromVector (VB.empty :: VB.Vector a))
            | maxDef == 0 || VU.null defLvls =
                pure (DI.fromVector (dec mDict enc n valBytes))
            | otherwise =
                foldNullable
                    maxDef
                    n
                    (\step z -> step z (dec mDict enc nPresent valBytes, defLvls, VU.empty))

parsePageHeader :: BS.ByteString -> Either String (BS.ByteString, PageHeader)
parsePageHeader = decodeWithLeftovers Pinch.compactProtocol

readNInt32 :: Int -> BS.ByteString -> VU.Vector Int32
readNInt32 n bs = VU.generate n $ \i -> fromIntegral (word32At bs (4 * i))

readNInt64 :: Int -> BS.ByteString -> VU.Vector Int64
readNInt64 n bs = VU.generate n $ \i -> fromIntegral (word64At bs (8 * i))

readNInt96 :: Int -> BS.ByteString -> [UTCTime]
readNInt96 0 _ = []
readNInt96 n bs = int96ToUTCTime (BS.take 12 bs) : readNInt96 (n - 1) (BS.drop 12 bs)

readNFloat :: Int -> BS.ByteString -> VU.Vector Float
readNFloat n bs = VU.generate n $ \i -> castWord32ToFloat (word32At bs (4 * i))

readNDouble :: Int -> BS.ByteString -> VU.Vector Double
readNDouble n bs = VU.generate n $ \i -> castWord64ToDouble (word64At bs (8 * i))

readNTexts :: Int -> BS.ByteString -> [T.Text]
readNTexts 0 _ = []
readNTexts n bs =
    let len = fromIntegral . littleEndianInt32 . BS.take 4 $ bs
        text = decodeUtf8Lenient . BS.take len . BS.drop 4 $ bs
     in text : readNTexts (n - 1) (BS.drop (4 + len) bs)

readNFixedTexts :: Int -> Int -> BS.ByteString -> [T.Text]
readNFixedTexts _ 0 _ = []
readNFixedTexts len n bs =
    decodeUtf8Lenient (BS.take len bs)
        : readNFixedTexts len (n - 1) (BS.drop len bs)

-- | Decode a required numeric column chunk straight into @out[off ..]@.
decodeRequiredNumericInto ::
    forall a m.
    (VU.Unbox a, RandomAccess m, MonadIO m) =>
    (DictVals -> Maybe (VU.Vector a)) ->
    (BS.ByteString -> Int -> a) ->
    Int ->
    ColumnDescription ->
    ColumnChunk ->
    VUM.IOVector a ->
    Int ->
    m Int
decodeRequiredNumericInto pick plainAt width description chunk out off0 = do
    (codec, pType, rawBytes) <- readChunkBytes chunk
    goPages Nothing codec pType rawBytes off0
  where
    goPages ::
        Maybe (VU.Vector a) ->
        CompressionCodec ->
        ThriftType ->
        BS.ByteString ->
        Int ->
        m Int
    goPages dict codec pType bs !off
        | BS.null bs = return off
        | otherwise = case parsePageHeader bs of
            Left e -> error ("decodeRequiredNumericInto: failed to parse page header: " ++ e)
            Right (rest, hdr) -> do
                let compSz = fromIntegral . unField $ hdr.ph_compressed_page_size
                    uncmpSz = fromIntegral . unField $ hdr.ph_uncompressed_page_size
                    (pageData, rest') = BS.splitAt compSz rest
                case unField hdr.ph_type of
                    DICTIONARY_PAGE _ -> do
                        let dictHdr =
                                fromMaybe
                                    (error "DICTIONARY_PAGE: missing dictionary page header")
                                    (unField hdr.ph_dictionary_page_header)
                            numVals = unField dictHdr.diph_num_values
                        decompressed <- liftIO $ decompressData uncmpSz codec pageData
                        let d = readDictVals pType decompressed numVals description.typeLength
                        case pick d of
                            Nothing -> error "decodeRequiredNumericInto: dictionary page mistyped"
                            Just !ds -> goPages (Just ds) codec pType rest' off
                    DATA_PAGE _ -> do
                        let dph =
                                fromMaybe
                                    (error "DATA_PAGE: missing data page header")
                                    (unField hdr.ph_data_page_header)
                            n = fromIntegral . unField $ dph.dph_num_values
                            enc = unField dph.dph_encoding
                        decompressed <- liftIO $ decompressData uncmpSz codec pageData
                        let !valBytes =
                                if description.maxDefinitionLevel == 0 || BS.length decompressed < 4
                                    then decompressed
                                    else
                                        let !defBlockLen = fromIntegral (word32At decompressed 0)
                                         in BS.drop (4 + defBlockLen) decompressed
                        liftIO (writePage dict enc n valBytes off)
                        goPages dict codec pType rest' (off + n)
                    DATA_PAGE_V2 _ -> do
                        let dph2 =
                                fromMaybe
                                    (error "DATA_PAGE_V2: missing data page header v2")
                                    (unField hdr.ph_data_page_header_v2)
                            n = fromIntegral . unField $ dph2.dph2_num_values
                            enc = unField dph2.dph2_encoding
                            levelBytes =
                                fromIntegral (unField dph2.dph2_definition_levels_byte_length)
                                    + fromIntegral (unField dph2.dph2_repetition_levels_byte_length)
                            isCompressed = fromMaybe True (unField dph2.dph2_is_compressed)
                            compValBytes = BS.drop levelBytes pageData
                        valBytes <-
                            if isCompressed
                                then liftIO $ decompressData (uncmpSz - levelBytes) codec compValBytes
                                else pure compValBytes
                        liftIO (writePage dict enc n valBytes off)
                        goPages dict codec pType rest' (off + n)
                    INDEX_PAGE _ -> goPages dict codec pType rest' off

    writePage ::
        Maybe (VU.Vector a) -> Encoding -> Int -> BS.ByteString -> Int -> IO ()
    writePage dict enc n vals off = case enc of
        PLAIN _ ->
            let go !i
                    | i >= n = pure ()
                    | otherwise = do
                        VUM.unsafeWrite out (off + i) (plainAt vals (width * i))
                        go (i + 1)
             in go 0
        RLE_DICTIONARY _ -> gather
        PLAIN_DICTIONARY _ -> gather
        _ -> error ("decodeRequiredNumericInto: unsupported encoding " ++ show enc)
      where
        gather = case dict of
            Nothing -> error "decodeRequiredNumericInto: dictionary page missing"
            Just ds -> case BS.uncons vals of
                Nothing -> error "decodeRequiredNumericInto: empty index stream"
                Just (w0, rest) ->
                    stToIO $
                        rleHybridFold (fromIntegral w0) n rest $ \i w ->
                            VUM.unsafeWrite out (off + i) (VU.unsafeIndex ds (fromIntegral w))
{-# INLINE decodeRequiredNumericInto #-}
