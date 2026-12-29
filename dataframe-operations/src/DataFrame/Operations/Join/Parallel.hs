{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure parallel chunked-probe join kernels over a segmented 'ProbeTable'.
module DataFrame.Operations.Join.Parallel (
    SegTable (..),
    ProbeTable (..),
    segHashProd,
    segIdFor,
    segLookupRun,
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
import Data.Bits (unsafeShiftL, unsafeShiftR, (.&.))
import Data.Int (Int32)
import qualified Data.Text.Array as A
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import DataFrame.Internal.Algorithms.Hash (fnvOffset, mixBytes, mixInt)
import DataFrame.Internal.Column (
    Column (..),
    IndexVector (..),
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    ValidityMask (..),
    byteOffsetAt,
 )
import DataFrame.Internal.Control.Parallel (
    capabilities,
    concatUnboxed,
    parGenerateUnboxedInline,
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

-- | One self-contained open-addressing hash segment with its own sorted 'Int32'
data SegTable = SegTable
    { stKeys :: !(VU.Vector Int)
    , stRuns :: !(VU.Vector Int)
    -- ^ @(start, len)@ packed 32\/32 into 'stRows'; @-1@ = empty.
    , stRows :: !(VU.Vector Int32)
    -- ^ Segment-local sorted build row indices.
    , stMask :: {-# UNPACK #-} !Int
    , stShift :: {-# UNPACK #-} !Int
    }

-- | Read-only segmented hash index shared across parallel probe workers.
data ProbeTable = ProbeTable
    { ptSegs :: !(V.Vector SegTable)
    , ptSegBits :: {-# UNPACK #-} !Int
    -- ^ @0@ for a single-segment table, @8@ for a 256-segment L2-partitioned
    }

-- | Fibonacci 64-bit hash product used for both segment selection (top bits)
segHashProd :: Int -> Word64
segHashProd !h = fromIntegral h * (0x9E3779B97F4A7C15 :: Word64)
{-# INLINE segHashProd #-}

-- | Top @segBits@ bits of the Fibonacci hash product select the segment ID.
segIdFor :: Int -> Word64 -> Int
segIdFor !segBits !u
    | segBits == 0 = 0
    | otherwise = fromIntegral (u `unsafeShiftR` (64 - segBits))
{-# INLINE segIdFor #-}

-- | Look up hash @h@ (with precomputed Fibonacci product @u@) inside a single
segLookupRun :: SegTable -> Int -> Word64 -> Int
segLookupRun (SegTable keys runs _ mask shift) !h !u =
    go (fromIntegral (u `unsafeShiftR` shift) .&. mask)
  where
    go !slot =
        let !w = runs `VU.unsafeIndex` slot
         in if w < 0
                then -1
                else
                    if keys `VU.unsafeIndex` slot == h
                        then w
                        else go ((slot + 1) .&. mask)
{-# INLINE segLookupRun #-}

-- | Strict per-chunk probe output so WHNF forces both index vectors.
data ProbeChunk = ProbeChunk
    { probeMatchIxs :: !(VU.Vector Int)
    , buildMatchIxs :: !(VU.Vector Int)
    }

-- | Pre-probed dictionary run table eliminating per-row hash probes. Each entry
data DictRunTable = DictRunTable
    { dictRowCodes :: !(VU.Vector Int32)
    , dictEntryCount :: {-# UNPACK #-} !Int
    , dictRunByCode :: !(VU.Vector Int)
    , dictSegByCode :: !(VU.Vector Int32)
    , dictNullRun :: {-# UNPACK #-} !Int
    , dictNullSeg :: {-# UNPACK #-} !Int
    }

-- | First-order key/hash source for a probe chunk.
data ChunkHashSrc
    = PrehashedSlice !(VU.Vector Int) !Int
    | IntKeyColumn !(VU.Vector Int)
    | DictPreprobedRuns {-# UNPACK #-} !DictRunTable
    | ContigUtf8Column !A.Array !(VU.Vector Int32)

-- | Look up @(segIdx, packedRun)@ in a 'ProbeTable'.
probeTableLookup :: ProbeTable -> Int -> (Int, Int)
probeTableLookup (ProbeTable segs segBits) !h =
    let !u = segHashProd h
        !s = segIdFor segBits u
        !w = segLookupRun (V.unsafeIndex segs s) h u
     in (s, w)
{-# INLINE probeTableLookup #-}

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
    case cols of
        -- Single-pass fused dictionary pre-probing: hash each dictionary
        [Column _ (PhysicalArray _ AllValid (DictionaryStorage (Indices32 s) _ vals))]
            | PackedBytesStorage (PackedBytes arr offs) <- arrayStorage vals
            , let !dictSize = arrayLength vals
            , dictSize > 0 && dictSize * 2 <= probeN ->
                let probeEntry !r =
                        let !o = byteOffsetAt offs r
                            !l = byteOffsetAt offs (r + 1) - o
                            (!seg, !w) = probeTableLookup pt (mixBytes fnvOffset arr o l)
                         in (fromIntegral seg :: Int32, w)
                    !pairs
                        | dictSize >= 4096 =
                            parGenerateUnboxedInline dictSize probeEntry
                        | otherwise = VU.generate dictSize probeEntry
                    (!dictSegs, !dictRuns) = VU.unzip pairs
                    (!nullSeg, !nullRun) = probeTableLookup pt fnvOffset
                    !src = DictPreprobedRuns (DictRunTable s dictSize dictRuns dictSegs nullRun nullSeg)
                 in runProbeWith keepUnmatched pt probeN (\_ _ -> src)
        _ ->
            let !prepped = prepareHashCols False probeN cols
             in case fastSingleHash prepped of
                    Just (SingleIntHash v) ->
                        let !src = IntKeyColumn v
                         in runProbeWith keepUnmatched pt probeN (\_ _ -> src)
                    Just (SingleDict32Hash s dictSize dictHashes) ->
                        let probeEntry !r =
                                let (!seg, !w) = probeTableLookup pt (VU.unsafeIndex dictHashes r)
                                 in (fromIntegral seg :: Int32, w)
                            !pairs
                                | dictSize >= parJoinThreshold =
                                    parGenerateUnboxedInline dictSize probeEntry
                                | otherwise = VU.generate dictSize probeEntry
                            (!dictSegs, !dictRuns) = VU.unzip pairs
                            (!nullSeg, !nullRun) = probeTableLookup pt fnvOffset
                            !src = DictPreprobedRuns (DictRunTable s dictSize dictRuns dictSegs nullRun nullSeg)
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
probeChunk keepUnmatched pt@(ProbeTable segs segBits) !src !lo !hi = case src of
    DictPreprobedRuns (DictRunTable s ds dictRuns dictSegs nullRun nullSeg) ->
        probeRangeDict keepUnmatched segs s ds dictRuns dictSegs nullRun nullSeg lo hi
    IntKeyColumn v
        | segBits > 0 && hi - lo >= 4096 ->
            probeBucketed keepUnmatched pt (mixInt fnvOffset . VU.unsafeIndex v) lo hi
        | otherwise ->
            probeRangeDirect keepUnmatched pt (mixInt fnvOffset . VU.unsafeIndex v) lo hi
    PrehashedSlice v base
        | segBits > 0 && hi - lo >= 4096 ->
            probeBucketed keepUnmatched pt (\i -> VU.unsafeIndex v (i - base)) lo hi
        | otherwise ->
            probeRangeDirect keepUnmatched pt (\i -> VU.unsafeIndex v (i - base)) lo hi
    ContigUtf8Column arr ov
        | segBits > 0 && hi - lo >= 4096 ->
            probeBucketed
                keepUnmatched
                pt
                ( \i ->
                    let !o = fromIntegral (VU.unsafeIndex ov i) :: Int
                        !l = (fromIntegral (VU.unsafeIndex ov (i + 1)) :: Int) - o
                     in mixBytes fnvOffset arr o l
                )
                lo
                hi
        | otherwise ->
            probeRangeDirect
                keepUnmatched
                pt
                ( \i ->
                    let !o = fromIntegral (VU.unsafeIndex ov i) :: Int
                        !l = (fromIntegral (VU.unsafeIndex ov (i + 1)) :: Int) - o
                     in mixBytes fnvOffset arr o l
                )
                lo
                hi

-- | L2 segment-bucketed probe for large segmented tables (@segBits > 0@): 1.
probeBucketed ::
    Bool -> ProbeTable -> (Int -> Int) -> Int -> Int -> ProbeChunk
probeBucketed keepUnmatched (ProbeTable segs segBits) hashAt !lo !hi = runST $ do
    let !len = hi - lo
        !nSegs = 1 `unsafeShiftL` segBits
    -- Step 1: Histogram probe rows by segment ID
    hist <- VUM.replicate nSegs (0 :: Int)
    let countLoop !j
            | j >= len = pure ()
            | otherwise = do
                let !h = hashAt (lo + j)
                    !s = segIdFor segBits (segHashProd h)
                c <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s (c + 1)
                countLoop (j + 1)
    countLoop 0

    offs <- VUM.unsafeNew (nSegs + 1)
    let prefix !s !acc
            | s >= nSegs = VUM.unsafeWrite offs nSegs acc
            | otherwise = do
                VUM.unsafeWrite offs s acc
                c <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s acc
                prefix (s + 1) (acc + c)
    prefix 0 0

    bHashes <- VUM.unsafeNew len
    bLocal <- VUM.unsafeNew len
    let scatterLoop !j
            | j >= len = pure ()
            | otherwise = do
                let !h = hashAt (lo + j)
                    !s = segIdFor segBits (segHashProd h)
                p <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s (p + 1)
                VUM.unsafeWrite bHashes p h
                VUM.unsafeWrite bLocal p (fromIntegral j :: Int32)
                scatterLoop (j + 1)
    scatterLoop 0

    -- Step 2: Probe segment-by-segment in L2/TLB cache firstMatch[li] >= 0
    firstMatch <- VUM.unsafeNew len
    ovSeg0 <- VUM.unsafeNew 16
    ovRun0 <- VUM.unsafeNew 16

    let probeSegs !s !ovCap !ovN !ovSeg !ovRun !totalMatches
            | s >= nSegs = pure (ovSeg, ovRun, totalMatches)
            | otherwise = do
                !pLo <- VUM.unsafeRead offs s
                !pHi <- VUM.unsafeRead offs (s + 1)
                if pLo >= pHi
                    then probeSegs (s + 1) ovCap ovN ovSeg ovRun totalMatches
                    else do
                        let !segTbl = V.unsafeIndex segs s
                            !sRows = stRows segTbl
                            goP !p !oc !on !os !orv !tot
                                | p >= pHi = probeSegs (s + 1) oc on os orv tot
                                | otherwise = do
                                    h <- VUM.unsafeRead bHashes p
                                    li32 <- VUM.unsafeRead bLocal p
                                    let !li = fromIntegral li32 :: Int
                                        !w = segLookupRun segTbl h (segHashProd h)
                                    if w < 0
                                        then do
                                            VUM.unsafeWrite firstMatch li (-1 :: Int32)
                                            let !tot' = if keepUnmatched then tot + 1 else tot
                                            goP (p + 1) oc on os orv tot'
                                        else do
                                            let !rStart = w `unsafeShiftR` 32
                                                !rLen = w .&. 0xFFFFFFFF
                                            if rLen == 1
                                                then do
                                                    VUM.unsafeWrite firstMatch li (VU.unsafeIndex sRows rStart)
                                                    goP (p + 1) oc on os orv (tot + 1)
                                                else do
                                                    (!oc', !os', !orv') <-
                                                        if on < oc
                                                            then pure (oc, os, orv)
                                                            else do
                                                                os2 <- VUM.unsafeGrow os oc
                                                                orv2 <- VUM.unsafeGrow orv oc
                                                                pure (oc * 2, os2, orv2)
                                                    VUM.unsafeWrite os' on (fromIntegral s :: Int32)
                                                    VUM.unsafeWrite orv' on w
                                                    VUM.unsafeWrite firstMatch li (fromIntegral (negate (on + 2)) :: Int32)
                                                    goP (p + 1) oc' (on + 1) os' orv' (tot + rLen)
                        goP pLo ovCap ovN ovSeg ovRun totalMatches

    (ovSegF, ovRunF, !totalOut) <- probeSegs 0 16 0 ovSeg0 ovRun0 0

    -- Step 3: Exact-size sequential emission (100% monotonic leftIxs, zero
    pv <- VUM.unsafeNew totalOut
    bv <- VUM.unsafeNew totalOut
    let emitLoop !j !q
            | j >= len = pure ()
            | otherwise = do
                fm <- VUM.unsafeRead firstMatch j
                if fm >= 0
                    then do
                        VUM.unsafeWrite pv q (lo + j)
                        VUM.unsafeWrite bv q (fromIntegral fm)
                        emitLoop (j + 1) (q + 1)
                    else
                        if fm == -1
                            then
                                if keepUnmatched
                                    then do
                                        VUM.unsafeWrite pv q (lo + j)
                                        VUM.unsafeWrite bv q (-1)
                                        emitLoop (j + 1) (q + 1)
                                    else emitLoop (j + 1) q
                            else do
                                let !ovIdx = negate (fromIntegral fm :: Int) - 2
                                s32 <- VUM.unsafeRead ovSegF ovIdx
                                w <- VUM.unsafeRead ovRunF ovIdx
                                let !sRows = stRows (V.unsafeIndex segs (fromIntegral s32))
                                    !rStart = w `unsafeShiftR` 32
                                    !rLen = w .&. 0xFFFFFFFF
                                    !probeRow = lo + j
                                    writeOv !k !qq
                                        | k >= rLen = emitLoop (j + 1) qq
                                        | otherwise = do
                                            VUM.unsafeWrite pv qq probeRow
                                            VUM.unsafeWrite bv qq (fromIntegral (VU.unsafeIndex sRows (rStart + k)))
                                            writeOv (k + 1) (qq + 1)
                                writeOv 0 q
    emitLoop 0 0
    ProbeChunk <$> VU.unsafeFreeze pv <*> VU.unsafeFreeze bv
{-# INLINE probeBucketed #-}

-- | Direct per-row probe for single-segment (small build) tables.
probeRangeDirect ::
    Bool -> ProbeTable -> (Int -> Int) -> Int -> Int -> ProbeChunk
probeRangeDirect keepUnmatched pt@(ProbeTable segs _) hashAt !lo !hi =
    probeRangeWith keepUnmatched segs (probeTableLookup pt . hashAt) lo hi
{-# INLINE probeRangeDirect #-}

-- | Direct per-row probe using pre-probed dictionary run/segment arrays.
probeRangeDict ::
    Bool ->
    V.Vector SegTable ->
    VU.Vector Int32 ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int32 ->
    Int ->
    Int ->
    Int ->
    Int ->
    ProbeChunk
probeRangeDict keepUnmatched segs codes ds dictRuns dictSegs nullRun nullSeg !lo !hi =
    probeRangeWith
        keepUnmatched
        segs
        ( \i ->
            let !r = fromIntegral (VU.unsafeIndex codes i) :: Int
             in if r >= 0 && r < ds
                    then (fromIntegral (VU.unsafeIndex dictSegs r), VU.unsafeIndex dictRuns r)
                    else (nullSeg, nullRun)
        )
        lo
        hi
{-# INLINE probeRangeDict #-}

-- | Emit matched (and optionally unmatched) row pairs for @[lo, hi)@.
probeRangeWith ::
    Bool -> V.Vector SegTable -> (Int -> (Int, Int)) -> Int -> Int -> ProbeChunk
probeRangeWith keepUnmatched segs segRunAt !lo !hi = runST $ do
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
                    let (!segIdx, !w) = segRunAt i
                    if w < 0
                        then
                            if keepUnmatched
                                then emitUnmatched cap pv bv i p
                                else loop (i + 1) p
                        else emitRun cap pv bv i p segIdx (w `unsafeShiftR` 32) (w .&. 0xFFFFFFFF)
            emitUnmatched !c !pBuf !bBuf !i !p
                | p + 1 <= c = do
                    VUM.unsafeWrite pBuf p i
                    VUM.unsafeWrite bBuf p (-1)
                    loop (i + 1) (p + 1)
                | otherwise = growAndGo (p + 1) c pBuf bBuf i p
            emitRun !c !pBuf !bBuf !i !p !segIdx !start !len
                | p + len <= c = do
                    let !sRows = stRows (V.unsafeIndex segs segIdx)
                    writeMatches pBuf bBuf sRows i start len p
                    loop (i + 1) (p + len)
                | otherwise = growAndGo (p + len) c pBuf bBuf i p
        writeMatches !pBuf !bBuf !sRows !i !start !len !p0 = go 0 p0
          where
            go !j !q
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite pBuf q i
                    VUM.unsafeWrite bBuf q (fromIntegral (VU.unsafeIndex sRows (start + j)))
                    go (j + 1) (q + 1)
        growAndGo !need !cap !pv !bv !i !p = do
            let !newCap = max need (cap * 2)
                !delta = newCap - cap
            pv' <- VUM.unsafeGrow pv delta
            bv' <- VUM.unsafeGrow bv delta
            goWith newCap pv' bv' i p
    goWith initCap pv0 bv0 lo 0
{-# INLINE probeRangeWith #-}
