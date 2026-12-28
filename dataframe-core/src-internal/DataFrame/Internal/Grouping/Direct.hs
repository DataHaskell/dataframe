{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE RankNTypes #-}

-- | Low-cardinality direct-indexed helpers: parallel 'rangeOf' and vectorized
module DataFrame.Internal.Grouping.Direct (
    directGroupThreshold,
    rangeOf,
    directLayoutMorsel,
    visFromMorsel,
    visFromGroupAt,
    visFromRowToGroup,
) where

import Control.Monad (when)
import Control.Monad.ST (ST, runST)
import Data.Bits (countLeadingZeros, unsafeShiftL, unsafeShiftR, (.&.))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parIndicesWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )

-- | Largest key code domain the direct-indexed path accepts.
directGroupThreshold :: Int
directGroupThreshold = 1048576

-- | L1 morsel size (4,096 Ints = 32 KiB).
morselSize :: Int
morselSize = 4096

-- | Strict pair of Ints so WHNF evaluates both bounds in a spark.
data RangePair = RangePair !Int !Int

-- | Parallel min/max reduce (order-independent).
rangeOf :: VU.Vector Int -> (Int, Int)
rangeOf v
    | not (shouldParallelize parThreshold n) =
        case rangeChunk v 0 n of RangePair a b -> (a, b)
    | otherwise =
        let rs = parChunksWith rwhnfUnit (chunksFor parThreshold n) (rangeChunk v)
         in combineRanges [p | p@(RangePair a _) <- rs, a /= maxBound]
  where
    !n = VU.length v
{-# NOINLINE rangeOf #-}

rangeChunk :: VU.Vector Int -> Int -> Int -> RangePair
rangeChunk v lo hi = go lo maxBound minBound
  where
    go !i !mn !mx
        | i >= hi = RangePair mn mx
        | otherwise =
            let !x = VU.unsafeIndex v i
             in go (i + 1) (min mn x) (max mx x)

combineRanges :: [RangePair] -> (Int, Int)
combineRanges [] = (0, 0)
combineRanges (RangePair mn0 mx0 : rest) = go mn0 mx0 rest
  where
    go !mn !mx [] = (mn, mx)
    go !mn !mx (RangePair a b : ps) = go (min mn a) (max mx b) ps

shouldPar :: Int -> Bool
shouldPar = shouldParallelize parThreshold

rowChunks :: Int -> [(Int, Int)]
rowChunks = chunksFor parThreshold

codeSlices :: Int -> [(Int, Int)]
codeSlices card
    | card <= 0 = []
    | otherwise =
        let !nChunks = max 1 (min capabilities ((card + 1023) `div` 1024))
         in [ ((card * k) `div` nChunks, (card * (k + 1)) `div` nChunks)
            | k <- [0 .. nChunks - 1]
            ]

-- | Strict per-chunk histogram: counts and first-occurrence rows.
data NarrowHist = NarrowHist !(VU.Vector Int) !(VU.Vector Int)

-- | Merged slice over a code subrange: counts and first-occurrence rows.
data CodeSlice = CodeSlice !(VU.Vector Int) !(VU.Vector Int)

-- | Vectorized morsel-based direct layout over @[0, card)@: returns
directLayoutMorsel ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
directLayoutMorsel fillMorsel !n !card
    | n <= 0 || card <= 0 = (VU.singleton 0, VU.empty, VU.empty, 0)
    | not (shouldPar n) =
        let NarrowHist counts firstAll = histMorselChunk fillMorsel card 0 n
         in finishLayout card counts firstAll
    | otherwise =
        let parts =
                parChunksWith rwhnfUnit (rowChunks n) $ \ !lo !hi ->
                    histMorselChunk fillMorsel card lo hi
            slices =
                parChunksWith rwhnfUnit (codeSlices card) $ \ !cLo !cHi ->
                    mergeSlice parts cLo cHi
            !counts = concatUnboxed [c | CodeSlice c _ <- slices]
            !firstAll = concatUnboxed [f | CodeSlice _ f <- slices]
         in finishLayout card counts firstAll
{-# NOINLINE directLayoutMorsel #-}

histMorselChunk ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    Int ->
    NarrowHist
histMorselChunk fillMorsel !card !lo !hi = runST $ do
    acc <- VUM.replicate card (0 :: Int)
    firstV <- VUM.unsafeNew card
    buf <- VUM.unsafeNew morselSize
    let runBlocks !bLo
            | bLo >= hi = pure ()
            | otherwise = do
                let !bHi = min hi (bLo + morselSize)
                    !len = bHi - bLo
                fillMorsel buf bLo bHi
                let go !j
                        | j >= len = pure ()
                        | otherwise = do
                            c <- VUM.unsafeRead buf j
                            x <- VUM.unsafeRead acc c
                            when (x == 0) (VUM.unsafeWrite firstV c (bLo + j))
                            VUM.unsafeWrite acc c (x + 1)
                            go (j + 1)
                go 0
                runBlocks bHi
    runBlocks lo
    NarrowHist <$> VU.unsafeFreeze acc <*> VU.unsafeFreeze firstV

mergeSlice :: [NarrowHist] -> Int -> Int -> CodeSlice
mergeSlice parts !lo !hi = runST $ do
    let !len = hi - lo
    totals <- VUM.unsafeNew len
    firstRow <- VUM.unsafeNew len
    let go !c
            | c >= hi = pure ()
            | otherwise = do
                let !j = c - lo
                    sumP [] !acc !fo = (acc, fo)
                    sumP (NarrowHist cs fs : ps) !acc !fo =
                        let !x = VU.unsafeIndex cs c
                            !fo' = if acc == 0 && x > 0 then VU.unsafeIndex fs c else fo
                         in sumP ps (acc + x) fo'
                    (!s, !fo) = sumP parts 0 (-1)
                VUM.unsafeWrite totals j s
                VUM.unsafeWrite firstRow j fo
                go (c + 1)
    go lo
    CodeSlice <$> VU.unsafeFreeze totals <*> VU.unsafeFreeze firstRow

finishLayout ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
finishLayout !card counts firstAll = runST $ do
    ctgM <- VUM.unsafeNew card
    let assign !c !g
            | c >= card = pure g
            | VU.unsafeIndex counts c == 0 = do
                VUM.unsafeWrite ctgM c (-1)
                assign (c + 1) g
            | otherwise = do
                VUM.unsafeWrite ctgM c g
                assign (c + 1) (g + 1)
    !nGroups <- assign 0 0
    ctg <- VU.unsafeFreeze ctgM
    offsM <- VUM.unsafeNew (nGroups + 1)
    repsM <- VUM.unsafeNew nGroups
    let fill !c !acc
            | c >= card = VUM.unsafeWrite offsM nGroups acc
            | otherwise = do
                let !cnt = VU.unsafeIndex counts c
                if cnt == 0
                    then fill (c + 1) acc
                    else do
                        let !g = VU.unsafeIndex ctg c
                        VUM.unsafeWrite offsM g acc
                        VUM.unsafeWrite repsM g (VU.unsafeIndex firstAll c)
                        fill (c + 1) (acc + cnt)
    fill 0 0
    offs <- VU.unsafeFreeze offsM
    reps <- VU.unsafeFreeze repsM
    pure (offs, reps, ctg, nGroups)

-- | Stable counting-sort permutation from a flat @row -> groupId@ vector.
visFromRowToGroup ::
    Int -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
visFromRowToGroup n nGroups offs rtg =
    visFromMorsel
        ( \buf lo hi ->
            VU.unsafeCopy
                (VUM.unsafeSlice 0 (hi - lo) buf)
                (VU.unsafeSlice lo (hi - lo) rtg)
        )
        n
        nGroups
        offs
{-# NOINLINE visFromRowToGroup #-}

-- | Stable counting-sort permutation from a per-row group function (used by
visFromGroupAt :: Int -> Int -> VU.Vector Int -> (Int -> Int) -> VU.Vector Int
visFromGroupAt n nGroups offs gidAt =
    visFromMorsel
        ( \buf lo hi ->
            let !len = hi - lo
                go !j
                    | j >= len = pure ()
                    | otherwise = do
                        VUM.unsafeWrite buf j (gidAt (lo + j))
                        go (j + 1)
             in go 0
        )
        n
        nGroups
        offs
{-# NOINLINE visFromGroupAt #-}

-- | Vectorized morsel-based stable counting-sort permutation @vis@. Uses
visFromMorsel ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int
visFromMorsel fillMorsel !n !nGroups offs
    | n <= 0 || nGroups <= 0 = VU.empty
    | not (shouldPar n) || nGroups > (1 `unsafeShiftL` 22) =
        visSeqMorsel fillMorsel n nGroups offs
    | nGroups > 1024 && n <= packRowMask =
        visWideMorsel fillMorsel n nGroups offs
    | otherwise =
        visNarrowMorsel fillMorsel n nGroups offs
{-# NOINLINE visFromMorsel #-}

packShift :: Int
packShift = 40

packRowMask :: Int
packRowMask = (1 `unsafeShiftL` packShift) - 1

bucketBits :: Int
bucketBits = 10

ceilLog2 :: Int -> Int
ceilLog2 x
    | x <= 1 = 0
    | otherwise = 64 - countLeadingZeros (x - 1)

visSeqMorsel ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int
visSeqMorsel fillMorsel !n !nGroups offs = VU.create $ do
    cursor <- VUM.unsafeNew nGroups
    VU.unsafeCopy cursor (VU.unsafeSlice 0 nGroups offs)
    visM <- VUM.unsafeNew n
    buf <- VUM.unsafeNew morselSize
    let runBlocks !bLo
            | bLo >= n = pure ()
            | otherwise = do
                let !bHi = min n (bLo + morselSize)
                    !len = bHi - bLo
                fillMorsel buf bLo bHi
                let place !j
                        | j >= len = pure ()
                        | otherwise = do
                            g <- VUM.unsafeRead buf j
                            p <- VUM.unsafeRead cursor g
                            VUM.unsafeWrite visM p (bLo + j)
                            VUM.unsafeWrite cursor g (p + 1)
                            place (j + 1)
                place 0
                runBlocks bHi
    runBlocks 0
    pure visM

data GroupBucket = GroupBucket !(VU.Vector Int) !(VU.Vector Int)

groupBounds :: VU.Vector Int -> Int -> Int -> VU.Vector Int
groupBounds offs !nGroups !caps = VU.create $ do
    b <- VUM.new (caps + 1)
    let !nRows = VU.unsafeIndex offs nGroups
        !per = max 1 ((nRows + caps - 1) `div` caps)
        adv !target !gg
            | gg >= nGroups = nGroups
            | VU.unsafeIndex offs gg >= target = gg
            | otherwise = adv target (gg + 1)
        go !w !prev
            | w >= caps = VUM.unsafeWrite b caps nGroups
            | otherwise = do
                let !target = min nRows (w * per)
                    !g = adv target prev
                VUM.unsafeWrite b w g
                go (w + 1) g
    VUM.unsafeWrite b 0 0
    go 1 0
    pure b

visNarrowMorsel ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int
visNarrowMorsel fillMorsel !n !nGroups offs =
    let buckets =
            parChunksWith rwhnfUnit (rowChunks n) $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    counts <- VUM.replicate nGroups (0 :: Int)
                    buf <- VUM.unsafeNew morselSize
                    let countBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + morselSize)
                                    !bLen = bHi - bLo
                                fillMorsel buf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            g <- VUM.unsafeRead buf j
                                            VUM.unsafeModify counts (+ 1) g
                                            go (j + 1)
                                go 0
                                countBlocks bHi
                    countBlocks lo
                    gOffs <- VUM.unsafeNew (nGroups + 1)
                    let prefix !g !acc
                            | g >= nGroups = VUM.unsafeWrite gOffs nGroups acc
                            | otherwise = do
                                VUM.unsafeWrite gOffs g acc
                                c <- VUM.unsafeRead counts g
                                VUM.unsafeWrite counts g acc
                                prefix (g + 1) (acc + c)
                    prefix 0 0
                    rows <- VUM.unsafeNew len
                    let scatterBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + morselSize)
                                    !bLen = bHi - bLo
                                fillMorsel buf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            g <- VUM.unsafeRead buf j
                                            pos <- VUM.unsafeRead counts g
                                            VUM.unsafeWrite counts g (pos + 1)
                                            VUM.unsafeWrite rows pos (bLo + j)
                                            go (j + 1)
                                go 0
                                scatterBlocks bHi
                    scatterBlocks lo
                    GroupBucket <$> VU.unsafeFreeze gOffs <*> VU.unsafeFreeze rows
        !caps = capabilities
        !bounds = groupBounds offs nGroups caps
     in concatUnboxed $
            parBoundsWith rwhnfUnit caps bounds $ \ !gs !ge ->
                let !visLo = VU.unsafeIndex offs gs
                    !visHi = VU.unsafeIndex offs ge
                    !visLen = visHi - visLo
                 in if visLen <= 0
                        then VU.empty
                        else VU.create $ do
                            dst <- VUM.unsafeNew visLen
                            let copyGrp !g !off
                                    | g >= ge = pure ()
                                    | otherwise = do
                                        let copyChunks !o [] = pure o
                                            copyChunks !o (GroupBucket gOffs rowsV : rest) = do
                                                let !s = VU.unsafeIndex gOffs g
                                                    !len = VU.unsafeIndex gOffs (g + 1) - s
                                                when (len > 0) $
                                                    VU.unsafeCopy
                                                        (VUM.unsafeSlice o len dst)
                                                        (VU.unsafeSlice s len rowsV)
                                                copyChunks (o + len) rest
                                        !off' <- copyChunks off buckets
                                        copyGrp (g + 1) off'
                            copyGrp gs 0
                            pure dst

data ChunkPacked = ChunkPacked !(VU.Vector Int) !(VU.Vector Int)

visWideMorsel ::
    (forall s. VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int
visWideMorsel fillMorsel !n !nGroups offs =
    let !shift = max 0 (ceilLog2 nGroups - bucketBits)
        !nBuckets = ((nGroups - 1) `unsafeShiftR` shift) + 1
        chunks =
            parChunksWith rwhnfUnit (rowChunks n) $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    hist <- VUM.replicate nBuckets (0 :: Int)
                    buf <- VUM.unsafeNew morselSize
                    let countBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + morselSize)
                                    !bLen = bHi - bLo
                                fillMorsel buf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            g <- VUM.unsafeRead buf j
                                            VUM.unsafeModify hist (+ 1) (g `unsafeShiftR` shift)
                                            go (j + 1)
                                go 0
                                countBlocks bHi
                    countBlocks lo
                    bOffs <- VUM.unsafeNew (nBuckets + 1)
                    let prefix !b !acc
                            | b >= nBuckets = VUM.unsafeWrite bOffs nBuckets acc
                            | otherwise = do
                                VUM.unsafeWrite bOffs b acc
                                cnt <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b acc
                                prefix (b + 1) (acc + cnt)
                    prefix 0 0
                    packed <- VUM.unsafeNew len
                    let scatterBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + morselSize)
                                    !bLen = bHi - bLo
                                fillMorsel buf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            g <- VUM.unsafeRead buf j
                                            let !b = g `unsafeShiftR` shift
                                            pos <- VUM.unsafeRead hist b
                                            VUM.unsafeWrite hist b (pos + 1)
                                            VUM.unsafeWrite packed pos ((g `unsafeShiftL` packShift) + (bLo + j))
                                            go (j + 1)
                                go 0
                                scatterBlocks bHi
                    scatterBlocks lo
                    ChunkPacked <$> VU.unsafeFreeze bOffs <*> VU.unsafeFreeze packed
        slices =
            parIndicesWith rwhnfUnit nBuckets $ \b ->
                let !gLo = b `unsafeShiftL` shift
                    !gHi = min nGroups ((b + 1) `unsafeShiftL` shift)
                    !gCnt = gHi - gLo
                    !visBase = VU.unsafeIndex offs gLo
                    !visEnd = VU.unsafeIndex offs gHi
                    !sliceLen = visEnd - visBase
                 in if sliceLen <= 0 || gCnt <= 0
                        then VU.empty
                        else VU.create $ do
                            cursor <- VUM.unsafeNew gCnt
                            let initC !k
                                    | k >= gCnt = pure ()
                                    | otherwise = do
                                        VUM.unsafeWrite cursor k (VU.unsafeIndex offs (gLo + k) - visBase)
                                        initC (k + 1)
                            initC 0
                            dst <- VUM.unsafeNew sliceLen
                            let drain [] = pure ()
                                drain (ChunkPacked bOffs pk : rest) = do
                                    let !s = VU.unsafeIndex bOffs b
                                        !e = VU.unsafeIndex bOffs (b + 1)
                                        go !j
                                            | j >= e = pure ()
                                            | otherwise = do
                                                let !w = VU.unsafeIndex pk j
                                                    !g = (w `unsafeShiftR` packShift) - gLo
                                                    !row = w .&. packRowMask
                                                pos <- VUM.unsafeRead cursor g
                                                VUM.unsafeWrite dst pos row
                                                VUM.unsafeWrite cursor g (pos + 1)
                                                go (j + 1)
                                    go s
                                    drain rest
                            drain chunks
                            pure dst
     in concatUnboxed slices
