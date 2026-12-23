{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CApiFFI #-}
{-# LANGUAGE Strict #-}

-- | Parallel and single-morsel SIMD delimiter-index construction.
module DataFrame.IO.CSV.Internal.IndexSimd (
    ParIndex (..),
    getDelimiterIndicesPar,
    parTotalRows,
    parHeaderWidth,
    parInitialLayout,
    parUniformLayout,
) where

import qualified Data.Bits as Bits
import qualified Data.ByteString as BS
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Storable.Mutable as VSM

import Control.Concurrent (getNumCapabilities)
import Data.Word (Word32, Word8)
import Foreign (Ptr, castPtr)
import Foreign.C.Types (CInt (..), CSize (..), CUChar (..))
import Foreign.Marshal.Alloc (alloca)
import Foreign.Marshal.Array (advancePtr)
import Foreign.Storable (peek)

import DataFrame.IO.CSV.Internal.Async (pooledSequence)
import DataFrame.IO.CSV.Internal.Index (
    byteStringView,
    fieldsInRow,
    lf,
    quote,
    scalarScan,
 )
import DataFrame.IO.CSV.Internal.Slice (FieldLayout (..), compactRows)

foreign import capi "process_csv.h count_delimiters_chunk"
    count_delimiters_chunk ::
        Ptr CUChar -> CSize -> CSize -> CUChar -> CInt -> Ptr CSize -> IO CSize

foreign import capi "process_csv.h emit_delimiter_indices_chunk"
    emit_delimiter_indices_chunk ::
        Ptr CUChar ->
        CSize ->
        CSize ->
        CUChar ->
        CInt ->
        CSize ->
        Ptr CSize ->
        Ptr CSize ->
        Ptr CSize ->
        IO CSize

foreign import capi "process_csv.h scan_single_chunk_simd"
    scan_single_chunk_simd ::
        Ptr CUChar ->
        CSize ->
        CUChar ->
        Ptr CSize ->
        CSize ->
        Ptr CSize ->
        CSize ->
        Ptr CSize ->
        Ptr CInt ->
        Ptr CInt ->
        Ptr CSize ->
        IO CSize

foreign import capi "process_csv.h scan_single_chunk_simd_u32"
    scan_single_chunk_simd_u32 ::
        Ptr CUChar ->
        CSize ->
        CUChar ->
        Ptr Word32 ->
        CSize ->
        Ptr CSize ->
        Ptr CInt ->
        Ptr CSize ->
        IO CSize

simdUnavailable, simdOverflow, simdNonUniform :: CSize
simdUnavailable = maxBound
simdOverflow = maxBound - 1
simdNonUniform = maxBound - 2

-- | Coproduct of single-chunk SIMD scan outcomes, supporting fallback chaining.
data SingleScanOutcome
    = SimdMissing
    | FallbackNeeded
    | Scanned !ParIndex

-- | Indexed delimiter representation produced by the SIMD scanner.
data ParIndex = ParIndex
    { piDelims :: !(VS.Vector CSize)
    , piRowEnds :: !(VS.Vector Int)
    , piEndsInQuote :: !Bool
    , piUniformStride :: !(Maybe Int)
    , piUniform32 :: !(Maybe (VS.Vector Word32, Int, Int))
    }

parTotalRows :: ParIndex -> Int
parTotalRows par = case piUniform32 par of
    Just (_, rows, _) -> rows
    Nothing -> VS.length (piRowEnds par)

parHeaderWidth :: ParIndex -> Int
parHeaderWidth par = case piUniform32 par of
    Just (_, _, stride) -> stride
    Nothing -> fieldsInRow (piRowEnds par) 0

parInitialLayout :: ParIndex -> FieldLayout
parInitialLayout par = case piUniform32 par of
    Just (d32, _, stride) -> LayoutUniform32 d32 stride
    Nothing -> LayoutFlat (piDelims par) (piRowEnds par)

parUniformLayout :: Int -> Int -> ParIndex -> Maybe FieldLayout
parUniformLayout contentLen numCol par = case piUniform32 par of
    Just (d32, _, stride) -> Just (LayoutUniform32 d32 stride)
    Nothing -> case piUniformStride par of
        Just stride | stride == numCol -> Just (LayoutUniform (piDelims par) numCol)
        _ -> compactRows contentLen (piDelims par) (piRowEnds par) numCol

-- | Pinned input buffer and scan parameters shared across SIMD kernels.
data ScanSource = ScanSource
    { ssSeparator :: !Word8
    , ssContentLen :: !Int
    , ssFileBytes :: !(VS.Vector Word8)
    , ssPtr :: !(Ptr Word8)
    }

-- | Delimiter/row counts from the 32-bit uniform SIMD prefix scan.
data Uniform32Prefix = Uniform32Prefix
    { u32Delims :: !Int
    , u32Rows :: !Int
    , u32Stride :: !Int
    , u32EndsInQuote :: !Bool
    }

-- | Delimiter/row counts from the 64-bit single-chunk SIMD prefix scan.
data Single64Prefix = Single64Prefix
    { s64Delims :: !Int
    , s64Rows :: !Int
    , s64EndsInQuote :: !Bool
    , s64IsUniform :: !Bool
    , s64Stride :: !Int
    }

-- | Mutable output buffers for 64-bit delimiter and row-end indices.
data ScanBuffers = ScanBuffers
    { sbDelims :: !(VSM.IOVector CSize)
    , sbRowEnds :: !(VSM.IOVector Int)
    }

-- | Scan with @nWorkers@ ranges, returning 'Nothing' when SIMD is unavailable.
getDelimiterIndicesPar ::
    Int -> Word8 -> Int -> VS.Vector Word8 -> IO (Maybe ParIndex)
getDelimiterIndicesPar nWorkers separator contentLen file =
    VS.unsafeWith file $ \filePtr ->
        let src = ScanSource separator contentLen file filePtr
         in if nWorkers <= 1 && contentLen >= 64
                then scanSingleWithFallbacks src
                else scanMultiIfAvailable nWorkers src

scanSingleWithFallbacks :: ScanSource -> IO (Maybe ParIndex)
scanSingleWithFallbacks src = do
    u32 <-
        if ssContentLen src < 0x7FFFFFFF
            then tryUniform32Scan src
            else pure FallbackNeeded
    case u32 of
        Scanned idx -> pure (Just idx)
        SimdMissing -> pure Nothing
        FallbackNeeded -> do
            s64 <- trySingle64Scan src
            case s64 of
                Scanned idx -> pure (Just idx)
                SimdMissing -> pure Nothing
                FallbackNeeded -> Just <$> scanParallel 1 src

scanMultiIfAvailable :: Int -> ScanSource -> IO (Maybe ParIndex)
scanMultiIfAvailable nWorkers src = do
    probe <-
        alloca $ \nlPtr ->
            count_delimiters_chunk
                (castPtr (ssPtr src))
                0
                0
                (fromIntegral (ssSeparator src))
                0
                nlPtr
    if probe == simdUnavailable
        then pure Nothing
        else Just <$> scanParallel nWorkers src

tryUniform32Scan :: ScanSource -> IO SingleScanOutcome
tryUniform32Scan src = do
    let contentLen = ssContentLen src
        simdLen = (contentLen `div` 64) * 64
        tailLen = contentLen - simdLen
        dCap = max 1024 (simdLen `div` 5 + tailLen + 128)
    delimsMV <- VSM.unsafeNew dCap :: IO (VSM.IOVector Word32)
    res <- invokeUniform32C src simdLen delimsMV (dCap - tailLen - 1)
    case res of
        Left sentinel
            | sentinel == simdUnavailable -> pure SimdMissing
            | otherwise -> pure FallbackNeeded
        Right prefix -> finalizeUniform32 src simdLen delimsMV prefix

invokeUniform32C ::
    ScanSource ->
    Int ->
    VSM.IOVector Word32 ->
    Int ->
    IO (Either CSize Uniform32Prefix)
invokeUniform32C src simdLen delimsMV maxDelims =
    VSM.unsafeWith delimsMV $ \dPtr ->
        alloca $ \rcPtr ->
            alloca $ \eqPtr ->
                alloca $ \stPtr -> do
                    d <-
                        scan_single_chunk_simd_u32
                            (castPtr (ssPtr src))
                            (fromIntegral simdLen)
                            (fromIntegral (ssSeparator src))
                            dPtr
                            (fromIntegral maxDelims)
                            rcPtr
                            eqPtr
                            stPtr
                    if isSentinel d
                        then pure (Left d)
                        else do
                            rc <- peek rcPtr
                            eq <- peek eqPtr
                            st <- peek stPtr
                            pure . Right $
                                Uniform32Prefix
                                    { u32Delims = fromIntegral d
                                    , u32Rows = fromIntegral rc
                                    , u32Stride = fromIntegral st
                                    , u32EndsInQuote = eq /= 0
                                    }

finalizeUniform32 ::
    ScanSource ->
    Int ->
    VSM.IOVector Word32 ->
    Uniform32Prefix ->
    IO SingleScanOutcome
finalizeUniform32 src simdLen delimsMV prefix
    | u32Stride prefix < 2 = pure FallbackNeeded
    | otherwise = do
        (found, nlFinal, inQuote, tailOk) <-
            scalarScanU32 src simdLen delimsMV prefix
        let stride = u32Stride prefix
        if not tailOk || found /= nlFinal * stride || nlFinal == 0
            then pure FallbackNeeded
            else do
                delims32 <- VS.unsafeFreeze (VSM.slice 0 found delimsMV)
                pure . Scanned $
                    ParIndex
                        { piDelims = VS.empty
                        , piRowEnds = VS.empty
                        , piEndsInQuote = inQuote
                        , piUniformStride = Just stride
                        , piUniform32 = Just (delims32, nlFinal, stride)
                        }

scalarScanU32 ::
    ScanSource ->
    Int ->
    VSM.IOVector Word32 ->
    Uniform32Prefix ->
    IO (Int, Int, Bool, Bool)
scalarScanU32 src simdLen out prefix =
    go dStart nlStart (dStart - nlStart * stride) simdLen (u32EndsInQuote prefix)
  where
    separator = ssSeparator src
    file = ssFileBytes src
    to = ssContentLen src
    dStart = u32Delims prefix
    nlStart = u32Rows prefix
    stride = u32Stride prefix

    go !idx !nl !col !i !inQ
        | i >= to = finishEof idx nl col inQ
        | otherwise =
            let !b = VS.unsafeIndex file i
             in if inQ
                    then go idx nl col (i + 1) (b /= quote)
                    else stepUnquoted idx nl col i b

    finishEof !idx !nl !col !inQ
        | to > 0 && VS.unsafeIndex file (to - 1) /= lf = do
            VSM.unsafeWrite out idx (fromIntegral to)
            pure (idx + 1, nl + 1, inQ, col + 1 == stride)
        | otherwise = pure (idx, nl, inQ, col == 0)

    stepUnquoted !idx !nl !col !i !b
        | b == quote = go idx nl col (i + 1) True
        | b == lf =
            if col + 1 /= stride
                then pure (idx, nl, False, False)
                else do
                    VSM.unsafeWrite out idx (fromIntegral i)
                    go (idx + 1) (nl + 1) 0 (i + 1) False
        | b == separator = do
            VSM.unsafeWrite out idx (fromIntegral i)
            go (idx + 1) nl (col + 1) (i + 1) False
        | otherwise = go idx nl col (i + 1) False

trySingle64Scan :: ScanSource -> IO SingleScanOutcome
trySingle64Scan src = do
    let contentLen = ssContentLen src
        simdLen = (contentLen `div` 64) * 64
        tailLen = contentLen - simdLen
        dCap = max 1024 (simdLen `div` 5 + tailLen + 128)
        reCap = max 512 (simdLen `div` 10 + tailLen + 128)
    delimsMV <- VSM.unsafeNew dCap
    rowEndsMV <- VSM.unsafeNew reCap :: IO (VSM.IOVector Int)
    let bufs = ScanBuffers delimsMV rowEndsMV
    res <-
        invokeSingle64C src simdLen bufs (dCap - tailLen - 1) (reCap - tailLen - 1)
    case res of
        Left sentinel
            | sentinel == simdUnavailable -> pure SimdMissing
            | otherwise -> pure FallbackNeeded
        Right prefix -> do
            let dTot = s64Delims prefix
                nlTot = s64Rows prefix
            (found, inQuote) <-
                scalarScan
                    (ssSeparator src)
                    (ssFileBytes src)
                    delimsMV
                    dTot
                    simdLen
                    contentLen
                    (s64EndsInQuote prefix)
            nlAfterTail <- appendTailRowEnds src bufs nlTot dTot found
            (found', nlFinal) <- appendSyntheticEof src bufs found nlAfterTail
            let !strideInt = s64Stride prefix
                !mUni
                    | not (s64IsUniform prefix) || strideInt <= 0 || found' /= nlFinal * strideInt =
                        Nothing
                    | tailLen == 0 && nlFinal == nlTot = Just strideInt
                    | otherwise = Nothing
            delims <- VS.unsafeFreeze (VSM.slice 0 found' delimsMV)
            rowEnds <- VS.unsafeFreeze (VSM.slice 0 nlFinal rowEndsMV)
            pure (Scanned (ParIndex delims rowEnds inQuote mUni Nothing))

invokeSingle64C ::
    ScanSource ->
    Int ->
    ScanBuffers ->
    Int ->
    Int ->
    IO (Either CSize Single64Prefix)
invokeSingle64C src simdLen bufs maxD maxR =
    VSM.unsafeWith (sbDelims bufs) $ \dPtr ->
        VSM.unsafeWith (sbRowEnds bufs) $ \rePtr ->
            alloca $ \rcPtr ->
                alloca $ \eqPtr ->
                    alloca $ \uniPtr ->
                        alloca $ \stPtr -> do
                            d <-
                                scan_single_chunk_simd
                                    (castPtr (ssPtr src))
                                    (fromIntegral simdLen)
                                    (fromIntegral (ssSeparator src))
                                    dPtr
                                    (fromIntegral maxD)
                                    (castPtr rePtr)
                                    (fromIntegral maxR)
                                    rcPtr
                                    eqPtr
                                    uniPtr
                                    stPtr
                            if isSentinel d
                                then pure (Left d)
                                else do
                                    rc <- peek rcPtr
                                    eq <- peek eqPtr
                                    uni <- peek uniPtr
                                    st <- peek stPtr
                                    pure . Right $
                                        Single64Prefix
                                            { s64Delims = fromIntegral d
                                            , s64Rows = fromIntegral rc
                                            , s64EndsInQuote = eq /= 0
                                            , s64IsUniform = uni /= 0
                                            , s64Stride = fromIntegral st
                                            }

isSentinel :: CSize -> Bool
isSentinel d = d == simdUnavailable || d == simdOverflow || d == simdNonUniform
{-# INLINE isSentinel #-}

scanParallel :: Int -> ScanSource -> IO ParIndex
scanParallel nWorkers src = do
    width <- getNumCapabilities
    let runPool :: [IO a] -> IO [a]
        runPool = if nWorkers <= 1 then sequence else pooledSequence width
        contentLen = ssContentLen src
        file = ssFileBytes src
        filePtr = ssPtr src
        sep = fromIntegral (ssSeparator src) :: CUChar
        simdLen = (contentLen `div` 64) * 64
        tailLen = contentLen - simdLen
        ranges = alignedRanges nWorkers simdLen
        contentBS = byteStringView contentLen file
        cBool b = if b then 1 else 0 :: CInt
    quoteCounts <-
        runPool
            [ pure $! BS.count quote (BS.take len (BS.drop off contentBS))
            | (off, len) <- ranges
            ]
    let parities = scanl Bits.xor False (map odd quoteCounts)
        starts = zip ranges parities
    counts <-
        runPool
            [ alloca $ \nlPtr -> do
                d <-
                    count_delimiters_chunk
                        (castPtr filePtr)
                        (fromIntegral off)
                        (fromIntegral len)
                        sep
                        (cBool p)
                        nlPtr
                nl <- peek nlPtr
                pure (fromIntegral d :: Int, fromIntegral nl :: Int)
            | ((off, len), p) <- starts
            ]
    let dOffs = scanl (+) 0 (map fst counts)
        nlOffs = scanl (+) 0 (map snd counts)
        dTot = last dOffs
        nlTot = last nlOffs
    delimsMV <- VSM.unsafeNew (dTot + tailLen + 1)
    rowEndsMV <- VSM.unsafeNew (nlTot + tailLen + 1) :: IO (VSM.IOVector Int)
    let bufs = ScanBuffers delimsMV rowEndsMV
    VSM.unsafeWith delimsMV $ \dPtr ->
        VSM.unsafeWith rowEndsMV $ \rePtr -> do
            _ <-
                runPool
                    [ alloca $ \rcPtr ->
                        emit_delimiter_indices_chunk
                            (castPtr filePtr)
                            (fromIntegral off)
                            (fromIntegral len)
                            sep
                            (cBool p)
                            (fromIntegral dOff)
                            (dPtr `advancePtr` dOff)
                            (castPtr (rePtr `advancePtr` nlOff))
                            rcPtr
                    | (((off, len), p), dOff, nlOff) <- zip3 starts dOffs nlOffs
                    ]
            pure ()
    (found, inQuote) <-
        scalarScan
            (ssSeparator src)
            file
            delimsMV
            dTot
            simdLen
            contentLen
            (last parities)
    nlAfterTail <- appendTailRowEnds src bufs nlTot dTot found
    (found', nlFinal) <- appendSyntheticEof src bufs found nlAfterTail
    delims <- VS.unsafeFreeze (VSM.slice 0 found' delimsMV)
    rowEnds <- VS.unsafeFreeze (VSM.slice 0 nlFinal rowEndsMV)
    pure (ParIndex delims rowEnds inQuote Nothing Nothing)

appendSyntheticEof ::
    ScanSource -> ScanBuffers -> Int -> Int -> IO (Int, Int)
appendSyntheticEof src bufs found nlCount
    | contentLen > 0 && VS.unsafeIndex (ssFileBytes src) (contentLen - 1) /= lf = do
        VSM.unsafeWrite (sbDelims bufs) found (fromIntegral contentLen)
        VSM.unsafeWrite (sbRowEnds bufs) nlCount found
        pure (found + 1, nlCount + 1)
    | otherwise = pure (found, nlCount)
  where
    contentLen = ssContentLen src

-- | Append the ordinal of every newline entry in the scalar tail.
appendTailRowEnds ::
    ScanSource -> ScanBuffers -> Int -> Int -> Int -> IO Int
appendTailRowEnds src bufs = go
  where
    file = ssFileBytes src
    delimsMV = sbDelims bufs
    rowEndsMV = sbRowEnds bufs
    go !w !i !to
        | i >= to = pure w
        | otherwise = do
            p <- VSM.unsafeRead delimsMV i
            if VS.unsafeIndex file (fromIntegral p) == lf
                then VSM.unsafeWrite rowEndsMV w i >> go (w + 1) (i + 1) to
                else go w (i + 1) to

-- | Split @[0, n)@ (a multiple of 64) into 64-byte-aligned ranges.
alignedRanges :: Int -> Int -> [(Int, Int)]
alignedRanges k n = filter ((> 0) . snd) (zip offs sizes)
  where
    blocks = n `div` 64
    (q, r) = blocks `divMod` max 1 k
    sizes = [64 * (q + if i < r then 1 else 0) | i <- [0 .. max 1 k - 1]]
    offs = scanl (+) 0 sizes
