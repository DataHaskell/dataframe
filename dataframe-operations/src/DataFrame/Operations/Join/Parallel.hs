{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure parallel chunked-probe join kernels over a shared 'CompactIndex'.
module DataFrame.Operations.Join.Parallel (
    ProbeTable (..),
    parInnerProbe,
    parInnerProbeCols,
    parLeftProbe,
    parLeftProbeCols,
    shouldParallelizeJoin,
    shouldParallelizeSmallBuildProbe,
    parJoinThreshold,
    parBuildThreshold,
    parProbeThreshold,
) where

import Control.Monad.ST (runST)
import Data.Bits (popCount, unsafeShiftR, xor, (.&.), (.|.))
import Data.Int (Int32)
import qualified Data.Text.Array as A
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import DataFrame.Internal.Algorithms.Hash (fnvOffset, mixBytes, mixInt)
import DataFrame.Internal.Column (Column)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    concatUnboxed,
    parIndicesWith,
    parPair,
    rwhnfUnit,
 )
import DataFrame.Internal.Row.RowHash (
    FastSingleHash (..),
    fastSingleHash,
    hashPreparedRange,
    prepareHashCols,
 )

-- | Below this many probe rows the spark overhead outweighs parallel probing.
parJoinThreshold :: Int
parJoinThreshold = 200000

-- | Below this many build rows the sequential hash probe beats fan-out.
parBuildThreshold :: Int
parBuildThreshold = 500000

-- | Whether a join should take the parallel probe path.
shouldParallelizeJoin :: Int -> Int -> Bool
shouldParallelizeJoin probeRows buildRows =
    probeRows >= parJoinThreshold
        && buildRows >= parBuildThreshold
        && capabilities > 1
{-# NOINLINE shouldParallelizeJoin #-}

-- | Probe-row count above which parallel probing wins even for small builds.
parProbeThreshold :: Int
parProbeThreshold = 1000000

-- | Whether a small-build join should take the parallel probe path.
shouldParallelizeSmallBuildProbe :: Int -> Bool
shouldParallelizeSmallBuildProbe probeRows =
    probeRows >= parProbeThreshold
        && capabilities > 1
{-# NOINLINE shouldParallelizeSmallBuildProbe #-}

-- | A read-only view of the build-side index fields needed by the probe.
data ProbeTable = ProbeTable
    { ptSorted :: !(VU.Vector Int)
    , ptKeys :: !(VU.Vector Int)
    , ptRuns :: !(VU.Vector Int)
    -- ^ @(start, len)@ packed 32\/32 per slot; @-1@ = empty (see @ciRuns@).
    , ptMask :: {-# UNPACK #-} !Int
    }

-- | Strict per-chunk probe output so WHNF forces both index vectors.
data ProbeChunk = ProbeChunk
    { probeMatchIxs :: !(VU.Vector Int)
    , buildMatchIxs :: !(VU.Vector Int)
    }

-- | Pre-probed dictionary run table eliminating per-row hash probes.
data DictRunTable = DictRunTable
    { dictRowCodes :: !(VU.Vector Int32)
    , dictEntryCount :: {-# UNPACK #-} !Int
    , dictRunByCode :: !(VU.Vector Int)
    , dictNullRun :: {-# UNPACK #-} !Int
    }

-- | First-order key/hash source for a probe chunk.
data ChunkHashSrc
    = PrehashedSlice !(VU.Vector Int) !Int
    | IntKeyColumn !(VU.Vector Int)
    | DictPreprobedRuns {-# UNPACK #-} !DictRunTable
    | ContigUtf8Column !A.Array !(VU.Vector Int32)

findRunPt :: ProbeTable -> Int -> Int
findRunPt pt !h =
    go
        ( fromIntegral
            ((fromIntegral h * (0x9E3779B97F4A7C15 :: Word64)) `unsafeShiftR` shift)
        )
  where
    !keys = ptKeys pt
    !runs = ptRuns pt
    !mask = ptMask pt
    !segMask = if mask >= 65535 then mask `unsafeShiftR` 6 else mask
    !baseMask = mask `xor` segMask
    !shift = 64 - popCount mask
    go !slot =
        let !w = runs `VU.unsafeIndex` slot
         in if w < 0
                then -1
                else
                    if keys `VU.unsafeIndex` slot == h
                        then w
                        else go ((slot .&. baseMask) .|. ((slot + 1) .&. segMask))

-- | Parallel inner-join probe returning (probeIxs, buildIxs).
parInnerProbe ::
    ProbeTable ->
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int)
parInnerProbe pt probeHashes =
    let !src = PrehashedSlice probeHashes 0
     in runProbeWith False pt (VU.length probeHashes) (\_ _ -> src)

-- | Fused per-chunk hashing + inner-join probe without a global hash vector.
parInnerProbeCols ::
    ProbeTable ->
    Int ->
    [Column] ->
    (VU.Vector Int, VU.Vector Int)
parInnerProbeCols = runProbeCols False

-- | Parallel left-join probe; unmatched rows carry a @-1@ build sentinel.
parLeftProbe ::
    ProbeTable ->
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int)
parLeftProbe pt probeHashes =
    let !src = PrehashedSlice probeHashes 0
     in runProbeWith True pt (VU.length probeHashes) (\_ _ -> src)

-- | Fused per-chunk hashing + left-join probe without a global hash vector.
parLeftProbeCols ::
    ProbeTable ->
    Int ->
    [Column] ->
    (VU.Vector Int, VU.Vector Int)
parLeftProbeCols = runProbeCols True

runProbeCols ::
    Bool ->
    ProbeTable ->
    Int ->
    [Column] ->
    (VU.Vector Int, VU.Vector Int)
runProbeCols keepUnmatched pt !probeN cols =
    let !prepped = prepareHashCols False probeN cols
     in case fastSingleHash prepped of
            Just (SingleIntHash v) ->
                let !src = IntKeyColumn v
                 in runProbeWith keepUnmatched pt probeN (\_ _ -> src)
            Just (SingleDict32Hash s dictSize dictHashes) ->
                let !dictRuns = VU.map (findRunPt pt) dictHashes
                    !nullRun = findRunPt pt fnvOffset
                    !src = DictPreprobedRuns (DictRunTable s dictSize dictRuns nullRun)
                 in runProbeWith keepUnmatched pt probeN (\_ _ -> src)
            Just (SingleContig32Hash arr ov) ->
                let !src = ContigUtf8Column arr ov
                 in runProbeWith keepUnmatched pt probeN (\_ _ -> src)
            Nothing ->
                runProbeWith
                    keepUnmatched
                    pt
                    probeN
                    ( \ !lo !hi ->
                        let !v = VU.create $ do
                                mv <- VUM.unsafeNew (hi - lo)
                                hashPreparedRange False mv lo hi prepped
                                pure mv
                         in PrehashedSlice v lo
                    )

-- | First-order per-chunk parallel probe with hoisted fields and zero boxing.
runProbeWith ::
    Bool ->
    ProbeTable ->
    Int ->
    (Int -> Int -> ChunkHashSrc) ->
    (VU.Vector Int, VU.Vector Int)
runProbeWith keepUnmatched pt !probeN mkChunkSrc
    | probeN <= 0 = (VU.empty, VU.empty)
    | otherwise =
        let !nChunks = max 1 (min capabilities probeN)
            chunks =
                parIndicesWith rwhnfUnit nChunks $ \k ->
                    let !lo = (probeN * k) `div` nChunks
                        !hi = (probeN * (k + 1)) `div` nChunks
                     in probeChunk keepUnmatched pt (mkChunkSrc lo hi) lo hi
         in parPair
                (\() -> concatUnboxed (map probeMatchIxs chunks))
                (\() -> concatUnboxed (map buildMatchIxs chunks))

probeChunk ::
    Bool -> ProbeTable -> ChunkHashSrc -> Int -> Int -> ProbeChunk
probeChunk keepUnmatched pt !src !lo !hi = case src of
    IntKeyColumn v ->
        probeRange
            keepUnmatched
            sorted
            (findRun . mixInt fnvOffset . VU.unsafeIndex v)
            lo
            hi
    DictPreprobedRuns (DictRunTable s ds dictRuns nullRun) ->
        probeRange
            keepUnmatched
            sorted
            ( \i ->
                let !r = fromIntegral (VU.unsafeIndex s i) :: Int
                 in if r >= 0 && r < ds then VU.unsafeIndex dictRuns r else nullRun
            )
            lo
            hi
    PrehashedSlice v base ->
        probeRange
            keepUnmatched
            sorted
            (\i -> findRun (VU.unsafeIndex v (i - base)))
            lo
            hi
    ContigUtf8Column arr ov ->
        probeRange
            keepUnmatched
            sorted
            ( \i ->
                let !o = fromIntegral (VU.unsafeIndex ov i) :: Int
                    !l = (fromIntegral (VU.unsafeIndex ov (i + 1)) :: Int) - o
                 in findRun (mixBytes fnvOffset arr o l)
            )
            lo
            hi
  where
    !sorted = ptSorted pt
    !keys = ptKeys pt
    !runs = ptRuns pt
    !mask = ptMask pt
    !segMask = if mask >= 65535 then mask `unsafeShiftR` 6 else mask
    !baseMask = mask `xor` segMask
    !shift = 64 - popCount mask
    findRun !h =
        go
            ( fromIntegral
                ((fromIntegral h * (0x9E3779B97F4A7C15 :: Word64)) `unsafeShiftR` shift)
            )
      where
        go !slot =
            let !w = runs `VU.unsafeIndex` slot
             in if w < 0
                    then -1
                    else
                        if keys `VU.unsafeIndex` slot == h
                            then w
                            else go ((slot .&. baseMask) .|. ((slot + 1) .&. segMask))
    {-# INLINE findRun #-}

-- | Emit matched (and optionally unmatched) row pairs for @[lo, hi)@.
probeRange ::
    Bool -> VU.Vector Int -> (Int -> Int) -> Int -> Int -> ProbeChunk
probeRange keepUnmatched sorted runAt !lo !hi = runST $ do
    let !initCap = max 16 (hi - lo)
    pv0 <- VUM.unsafeNew initCap
    bv0 <- VUM.unsafeNew initCap
    let goWith !cap !pv !bv !i0 !p0 = loop i0 p0
          where
            loop !i !p
                | i >= hi =
                    ProbeChunk
                        <$> VU.unsafeFreeze (VUM.unsafeSlice 0 p pv)
                        <*> VU.unsafeFreeze (VUM.unsafeSlice 0 p bv)
                | otherwise = do
                    let !w = runAt i
                    if w < 0
                        then
                            if keepUnmatched
                                then emitUnmatched cap pv bv i p
                                else loop (i + 1) p
                        else emitRun cap pv bv i p (w `unsafeShiftR` 32) (w .&. 0xFFFFFFFF)
            emitUnmatched !c !pBuf !bBuf !i !p
                | p + 1 <= c = do
                    VUM.unsafeWrite pBuf p i
                    VUM.unsafeWrite bBuf p (-1)
                    loop (i + 1) (p + 1)
                | otherwise = growAndGo (p + 1) c pBuf bBuf i p
            emitRun !c !pBuf !bBuf !i !p !start !len
                | p + len <= c = do
                    writeMatches pBuf bBuf i start len p
                    loop (i + 1) (p + len)
                | otherwise = growAndGo (p + len) c pBuf bBuf i p
        writeMatches !pBuf !bBuf !i !start !len !p0 = go 0 p0
          where
            go !j !q
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite pBuf q i
                    VUM.unsafeWrite bBuf q (VU.unsafeIndex sorted (start + j))
                    go (j + 1) (q + 1)
        growAndGo !need !cap !pv !bv !i !p = do
            let !newCap = max need (cap * 2)
                !delta = newCap - cap
            pv' <- VUM.unsafeGrow pv delta
            bv' <- VUM.unsafeGrow bv delta
            goWith newCap pv' bv' i p
    goWith initCap pv0 bv0 lo 0
{-# INLINE probeRange #-}
