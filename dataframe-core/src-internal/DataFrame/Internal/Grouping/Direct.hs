{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Low-cardinality direct-indexed grouping fast path for dense Int key codes.
module DataFrame.Internal.Grouping.Direct (
    directGroupThreshold,
    tryDirectGroupColumn,
    groupCodesMaybe,
    directLayoutLazy,
    directLayoutLazyFast,
    FastCode (..),
    visFromRowToGroup,
    visFromGroupAt,
    ascendingCodeGroups,
    rangeOf,
    useTwoLevel,
    useVisTwoLevel,
    DirectGrouping (..),
) where

import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Type.Reflection (typeRep)

import Control.Monad (forM_, when)
import Control.Monad.ST (ST, runST)
import Data.Bits (countLeadingZeros, unsafeShiftL, unsafeShiftR, (.&.))
import Data.Int (Int32)
import DataFrame.Internal.Column.Base (Column (..))
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parGenerateUnboxedST,
    parIndicesWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )

-- | Largest key code domain the direct grouping path accepts.
directGroupThreshold :: Int
directGroupThreshold = 1048576

-- | The grouping layout the hash path also produces.
data DirectGrouping = DirectGrouping
    { dgRowToGroup :: !(VU.Vector Int)
    , dgValueIndices :: !(VU.Vector Int)
    , dgOffsets :: !(VU.Vector Int)
    , dgNGroups :: !Int
    }

-- | Take the direct path for a clean small-range Int key, else 'Nothing'.
tryDirectGroupColumn :: Column -> Maybe DirectGrouping
tryDirectGroupColumn (UnboxedColumn Nothing (v :: VU.Vector a))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , not (VU.null v) =
        let (!mn, !mx) = rangeOf v
            !range = mx - mn + 1
         in if range >= 1 && range <= directGroupThreshold
                then
                    groupCodesMaybe
                        (\i -> VU.unsafeIndex v i - mn)
                        (VU.length v)
                        range
                        ascendingCodeGroups
                else Nothing
tryDirectGroupColumn _ = Nothing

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
combineRanges (RangePair a0 b0 : rest) =
    foldr (\(RangePair a b) (!ma, !mb) -> (min ma a, max mb b)) (a0, b0) rest

-- | Whether to fan out at this row count.
shouldPar :: Int -> Bool
shouldPar = shouldParallelize parThreshold

-- | Contiguous per-worker row ranges, one chunk per capability when parallel.
rowChunks :: Int -> [(Int, Int)]
rowChunks = chunksFor parThreshold

-- | Like 'rowChunks' but over the code domain.
codeSlices :: Int -> [(Int, Int)]
codeSlices = chunksFor 4096

-- | Build the grouping by counting sort on a per-row code in @[0, card)@.
groupCodesMaybe ::
    (Int -> Int) ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe DirectGrouping
groupCodesMaybe codeAt n card mkGroups = do
    (offs, _reps, codeToGroup, nGroups) <- directLayoutLazy codeAt n card mkGroups
    let !rtg = rtgFromCodeMap codeAt codeToGroup n card
        !vis = visFromRowToGroup n nGroups offs rtg
    Just (DirectGrouping rtg vis offs nGroups)

-- | Unboxed per-row code source eliminating 20M closure calls in 'packChunk'.
data FastCode
    = OffsetIntCode !(VU.Vector Int) !Int
    | DictCode32 !(VU.Vector Int32)
    | ComputedCode (Int -> Int)

-- | The layout every aggregation needs, without the O(n) stable placement.
directLayoutLazy ::
    (Int -> Int) ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
directLayoutLazy codeAt = directLayoutLazyFast (ComputedCode codeAt) codeAt
{-# NOINLINE directLayoutLazy #-}

-- | Like 'directLayoutLazy' with an optional unboxed single-column code source.
directLayoutLazyFast ::
    FastCode ->
    (Int -> Int) ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
directLayoutLazyFast fc codeAt n card mkGroups
    | n <= 0 || card <= 0 = Nothing
    | useTwoLevel n card = layoutWide fc n card mkGroups
    | otherwise = layoutNarrow codeAt n card mkGroups
{-# NOINLINE directLayoutLazyFast #-}

-- | Strict per-chunk narrow histogram: counts, first rows, validity flag.
data NarrowHist = NarrowHist !(VU.Vector Int) !(VU.Vector Int) !Bool

nhOk :: NarrowHist -> Bool
nhOk (NarrowHist _ _ ok) = ok

-- | Strict merged slice over a code subrange: counts and first rows.
data CodeSlice = CodeSlice !(VU.Vector Int) !(VU.Vector Int)

-- | Narrow domains: per-chunk histograms with first-occurrence tracking.
layoutNarrow ::
    (Int -> Int) ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
layoutNarrow codeAt n card mkGroups =
    let parts = parChunksWith rwhnfUnit (rowChunks n) (histFirstChunk codeAt card)
     in if not (all nhOk parts)
            then Nothing
            else
                let slices =
                        parChunksWith rwhnfUnit (codeSlices card) (mergeSlice parts)
                    !counts = concatUnboxed [c | CodeSlice c _ <- slices]
                    !firstRow = concatUnboxed [f | CodeSlice _ f <- slices]
                 in Just (finishLayout card mkGroups counts firstRow)

-- | Histogram one row chunk into a private count, recording first rows.
histFirstChunk :: (Int -> Int) -> Int -> Int -> Int -> NarrowHist
histFirstChunk codeAt card lo hi = runST $ do
    acc <- VUM.replicate card (0 :: Int)
    firstV <- VUM.unsafeNew card
    let go !i
            | i >= hi = pure True
            | otherwise = do
                let !c = codeAt i
                if c < 0 || c >= card
                    then pure False
                    else do
                        x <- VUM.unsafeRead acc c
                        when (x == 0) (VUM.unsafeWrite firstV c i)
                        VUM.unsafeWrite acc c (x + 1)
                        go (i + 1)
    ok <- go lo
    NarrowHist <$> VU.unsafeFreeze acc <*> VU.unsafeFreeze firstV <*> pure ok

-- | Merge per-chunk counts and first rows over one slice of the code domain.
mergeSlice :: [NarrowHist] -> Int -> Int -> CodeSlice
mergeSlice parts lo hi = runST $ do
    let !len = hi - lo
    totals <- VUM.unsafeNew len
    firstRow <- VUM.unsafeNew len
    let go !c
            | c >= hi = pure ()
            | otherwise = do
                let !j = c - lo
                    sumP [] !acc !fo = (acc, fo)
                    sumP (NarrowHist cs fs _ : ps) !acc !fo =
                        let !x = VU.unsafeIndex cs c
                            !fo' = if acc == 0 && x > 0 then VU.unsafeIndex fs c else fo
                         in sumP ps (acc + x) fo'
                    (!s, !fo) = sumP parts 0 (-1)
                VUM.unsafeWrite totals j s
                VUM.unsafeWrite firstRow j fo
                go (c + 1)
    go lo
    CodeSlice <$> VU.unsafeFreeze totals <*> VU.unsafeFreeze firstRow

-- | Wide domains: a two-level radix over packed @(code, row)@ words.
layoutWide ::
    FastCode ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
layoutWide fc n card mkGroups = do
    (shift, nBuckets, chunks) <- packBucketedFast True fc n card
    let slices =
            parIndicesWith rwhnfUnit nBuckets $ \b ->
                countFirstBucket shift card chunks b
        !counts = concatUnboxed [c | CodeSlice c _ <- slices]
        !firstRow = concatUnboxed [f | CodeSlice _ f <- slices]
    Just (finishLayout card mkGroups counts firstRow)

-- | Shared tail of 'directLayoutLazy': mapping, offsets and representatives.
finishLayout ::
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    VU.Vector Int ->
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
finishLayout card mkGroups counts firstRow =
    let (!codeToGroup, !nGroups) = mkGroups counts
        !offs = scanOffsets counts codeToGroup nGroups
        !reps = VU.create $ do
            repsM <- VUM.unsafeNew nGroups
            let repLoop !c
                    | c >= card = pure ()
                    | VU.unsafeIndex counts c == 0 = repLoop (c + 1)
                    | otherwise = do
                        VUM.unsafeWrite
                            repsM
                            (VU.unsafeIndex codeToGroup c)
                            (VU.unsafeIndex firstRow c)
                        repLoop (c + 1)
            repLoop 0
            pure repsM
     in (offs, reps, codeToGroup, nGroups)

-- | Build @rowToGroup@ from per-row codes and @codeToGroup@ when demanded.
rtgFromCodeMap :: (Int -> Int) -> VU.Vector Int -> Int -> Int -> VU.Vector Int
rtgFromCodeMap codeAt codeToGroup n card
    | identity && card <= 4096 =
        VU.create $ do
            rtgM <- VUM.unsafeNew n
            rtgChunkIdentity codeAt rtgM 0 n
            pure rtgM
    | otherwise =
        parGenerateUnboxedST parThreshold n $ \rtgM !lo !hi ->
            if identity
                then rtgChunkIdentity codeAt rtgM lo hi
                else rtgChunk codeAt codeToGroup rtgM lo hi
  where
    !identity = isIdentityMap codeToGroup

-- | Whether @codeToGroup@ maps every code to itself (fully occupied domain).
isIdentityMap :: VU.Vector Int -> Bool
isIdentityMap m = go 0
  where
    !k = VU.length m
    go !i
        | i >= k = True
        | VU.unsafeIndex m i /= i = False
        | otherwise = go (i + 1)

-- | Exclusive prefix scan of per-group counts into the offsets array.
scanOffsets :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int
scanOffsets counts codeToGroup nGroups = VU.create $ do
    let !card = VU.length counts
    grpCount <- VUM.new nGroups
    let gather !c
            | c >= card = pure ()
            | otherwise = do
                let !cnt = VU.unsafeIndex counts c
                if cnt == 0
                    then gather (c + 1)
                    else do
                        VUM.unsafeWrite grpCount (VU.unsafeIndex codeToGroup c) cnt
                        gather (c + 1)
    gather 0
    offsM <- VUM.new (nGroups + 1)
    let scan !g !acc
            | g >= nGroups = VUM.unsafeWrite offsM nGroups acc
            | otherwise = do
                VUM.unsafeWrite offsM g acc
                c <- VUM.unsafeRead grpCount g
                scan (g + 1) (acc + c)
    scan 0 0
    pure offsM

-- | @rowToGroup@ for one row chunk into a 0-based slice.
rtgChunk ::
    (Int -> Int) -> VU.Vector Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
rtgChunk codeAt codeToGroup rtgM !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !c = codeAt (lo + j)
            VUM.unsafeWrite rtgM j (VU.unsafeIndex codeToGroup c)
            go (j + 1)

-- | 'rtgChunk' without the remap lookup (codeToGroup is the identity).
rtgChunkIdentity ::
    (Int -> Int) -> VUM.MVector s Int -> Int -> Int -> ST s ()
rtgChunkIdentity codeAt rtgM !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            VUM.unsafeWrite rtgM j (codeAt (lo + j))
            go (j + 1)

-- | The unique stable counting-sort permutation of @rowToGroup@.
visFromRowToGroup ::
    Int -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
visFromRowToGroup n nGroups offs rtg =
    visFromGroupAt n nGroups offs (VU.unsafeIndex rtg)
{-# NOINLINE visFromRowToGroup #-}

-- | Stable counting-sort permutation from a per-row group lookup function.
visFromGroupAt ::
    Int -> Int -> VU.Vector Int -> (Int -> Int) -> VU.Vector Int
visFromGroupAt n nGroups offs gidAt
    | n <= 0 = VU.empty
    | not (shouldPar n) || nGroups > (1 `unsafeShiftL` 22) =
        visSeq n nGroups offs gidAt
    | useVisTwoLevel n nGroups = visWide n nGroups offs gidAt
    | otherwise = visNarrow n nGroups offs gidAt
{-# NOINLINE visFromGroupAt #-}

visSeq :: Int -> Int -> VU.Vector Int -> (Int -> Int) -> VU.Vector Int
visSeq n nGroups offs gidAt = VU.create $ do
    cursor <- VUM.unsafeNew nGroups
    VU.unsafeCopy cursor (VU.unsafeSlice 0 nGroups offs)
    visM <- VUM.unsafeNew n
    let place !i
            | i >= n = pure ()
            | otherwise = do
                let !g = gidAt i
                p <- VUM.unsafeRead cursor g
                VUM.unsafeWrite visM p i
                VUM.unsafeWrite cursor g (p + 1)
                place (i + 1)
    place 0
    pure visM

-- | One row chunk bucketed locally by group id: group offsets and row indices.
data GroupBucket = GroupBucket !(VU.Vector Int) !(VU.Vector Int)

-- | Split groups into contiguous ranges balanced by row count.
groupBounds :: VU.Vector Int -> Int -> Int -> VU.Vector Int
groupBounds offs nGroups caps = VU.create $ do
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

-- | Narrow group domains: chunk-local group buckets spliced by group range.
visNarrow :: Int -> Int -> VU.Vector Int -> (Int -> Int) -> VU.Vector Int
visNarrow n nGroups offs gidAt
    | nGroups <= 0 = VU.empty
    | otherwise =
        let buckets =
                parChunksWith rwhnfUnit (rowChunks n) $ \ !lo !hi ->
                    runST $ do
                        let !len = hi - lo
                        hist <- VUM.replicate nGroups (0 :: Int)
                        let count !i
                                | i >= hi = pure ()
                                | otherwise = do
                                    VUM.unsafeModify hist (+ 1) (gidAt i)
                                    count (i + 1)
                        count lo
                        gOffs <- VUM.unsafeNew (nGroups + 1)
                        let prefix !g !acc
                                | g >= nGroups = VUM.unsafeWrite gOffs nGroups acc
                                | otherwise = do
                                    VUM.unsafeWrite gOffs g acc
                                    c <- VUM.unsafeRead hist g
                                    VUM.unsafeWrite hist g acc
                                    prefix (g + 1) (acc + c)
                        prefix 0 0
                        rowsM <- VUM.unsafeNew len
                        let scatter !i
                                | i >= hi = pure ()
                                | otherwise = do
                                    let !g = gidAt i
                                    pos <- VUM.unsafeRead hist g
                                    VUM.unsafeWrite hist g (pos + 1)
                                    VUM.unsafeWrite rowsM pos i
                                    scatter (i + 1)
                        scatter lo
                        GroupBucket
                            <$> VU.unsafeFreeze gOffs
                            <*> VU.unsafeFreeze rowsM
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
                                            off' <- copyChunks off buckets
                                            copyGrp (g + 1) off'
                                copyGrp gs 0
                                pure dst

-- | Wide group domains: two-level radix placement into @valueIndices@.
visWide :: Int -> Int -> VU.Vector Int -> (Int -> Int) -> VU.Vector Int
visWide n nGroups offs gidAt =
    case packBucketed False gidAt n nGroups of
        Nothing -> visNarrow n nGroups offs gidAt
        Just (shift, nBuckets, chunks) ->
            concatUnboxed $
                parIndicesWith rwhnfUnit nBuckets $ \b ->
                    placeBucketOffs shift nGroups offs chunks b

-- | Stable placement of one bucket's packed slice into its vis range.
placeBucketOffs ::
    Int ->
    Int ->
    VU.Vector Int ->
    [ChunkPacked] ->
    Int ->
    VU.Vector Int
placeBucketOffs shift card offs chunks !b
    | visLen <= 0 = VU.empty
    | range == 1 =
        -- Single group in bucket: chunk slices are already in stable order.
        VU.create $ do
            visM <- VUM.unsafeNew visLen
            let copyOne !_ [] = pure ()
                copyOne !dst (ChunkPacked bOffs packed _ : rest) = do
                    let !s = VU.unsafeIndex bOffs b
                        !e = VU.unsafeIndex bOffs (b + 1)
                        loop !pos !d
                            | pos >= e = pure d
                            | otherwise = do
                                let !pc = VU.unsafeIndex packed pos
                                VUM.unsafeWrite visM d (pc .&. packRowMask)
                                loop (pos + 1) (d + 1)
                    dst' <- loop s dst
                    copyOne dst' rest
            copyOne 0 chunks
            pure visM
    | otherwise = VU.create $ do
        cursor <- VUM.unsafeNew range
        let initC !j
                | j >= range = pure ()
                | otherwise = do
                    VUM.unsafeWrite cursor j (VU.unsafeIndex offs (base + j) - visBase)
                    initC (j + 1)
        initC 0
        visM <- VUM.unsafeNew visLen
        forM_ chunks $ \(ChunkPacked bOffs packed _) -> do
            let !s = VU.unsafeIndex bOffs b
                !e = VU.unsafeIndex bOffs (b + 1)
                place !pos
                    | pos >= e = pure ()
                    | otherwise = do
                        let !pc = VU.unsafeIndex packed pos
                            !j = (pc `unsafeShiftR` packShift) - base
                        p <- VUM.unsafeRead cursor j
                        VUM.unsafeWrite visM p (pc .&. packRowMask)
                        VUM.unsafeWrite cursor j (p + 1)
                        place (pos + 1)
            place s
        pure visM
  where
    !base = b `unsafeShiftL` shift
    !range = min (1 `unsafeShiftL` shift) (card - base)
    !visBase = VU.unsafeIndex offs base
    !visLen = VU.unsafeIndex offs (base + range) - visBase

-- | Code-domain size above which histogramming uses two-level radix.
twoLevelCardThreshold :: Int
twoLevelCardThreshold = 32768

-- | Group count above which 'visFromGroupAt' uses two-level radix scatter.
visTwoLevelThreshold :: Int
visTwoLevelThreshold = 1024

-- | The two-level engine packs @(code, row)@ into one machine word.
packShift :: Int
packShift = 40

packRowMask :: Int
packRowMask = (1 `unsafeShiftL` packShift) - 1

-- | Bucket-count target of the two-level engine (@2^10@ buckets).
bucketBits :: Int
bucketBits = 10

-- | Use the two-level engine for histogramming?
useTwoLevel :: Int -> Int -> Bool
useTwoLevel n card =
    shouldPar n
        && card > twoLevelCardThreshold
        && card <= (1 `unsafeShiftL` 22)
        && n <= packRowMask

-- | Use the two-level radix scatter for 'valueIndices' placement?
useVisTwoLevel :: Int -> Int -> Bool
useVisTwoLevel n nGroups =
    shouldPar n
        && nGroups > visTwoLevelThreshold
        && nGroups <= (1 `unsafeShiftL` 22)
        && n <= packRowMask

-- | @ceilLog2 x@: smallest @s@ with @2^s >= x@ (for @x >= 1@).
ceilLog2 :: Int -> Int
ceilLog2 x
    | x <= 1 = 0
    | otherwise = 64 - countLeadingZeros (x - 1)

-- | One row chunk bucketed by top code bits: bucket offsets, packed words, ok.
data ChunkPacked = ChunkPacked !(VU.Vector Int) !(VU.Vector Int) !Bool

cpOk :: ChunkPacked -> Bool
cpOk (ChunkPacked _ _ ok) = ok

-- | Partition each row chunk into private buckets by top code bits.
packBucketed ::
    Bool ->
    (Int -> Int) ->
    Int ->
    Int ->
    Maybe (Int, Int, [ChunkPacked])
packBucketed validate codeAt = packBucketedFast validate (ComputedCode codeAt)

packBucketedFast ::
    Bool ->
    FastCode ->
    Int ->
    Int ->
    Maybe (Int, Int, [ChunkPacked])
packBucketedFast validate fc n card =
    let !shift = max 0 (ceilLog2 card - bucketBits)
        !nBuckets = ((card - 1) `unsafeShiftR` shift) + 1
        chunks =
            parChunksWith rwhnfUnit (rowChunks n) $ \ !lo !hi ->
                case fc of
                    OffsetIntCode v mn ->
                        packChunkShift v mn shift nBuckets lo hi
                    DictCode32 s ->
                        packChunkSel32 validate s card shift nBuckets lo hi
                    ComputedCode codeAt ->
                        packChunk validate codeAt card shift nBuckets lo hi
     in if all cpOk chunks
            then Just (shift, nBuckets, chunks)
            else Nothing

packChunkShift ::
    VU.Vector Int -> Int -> Int -> Int -> Int -> Int -> ChunkPacked
packChunkShift v !mn shift nBuckets !lo !hi = runST $ do
    let !len = hi - lo
    hist <- VUM.replicate nBuckets (0 :: Int)
    let count !i
            | i >= hi = pure ()
            | otherwise = do
                let !c = VU.unsafeIndex v i - mn
                VUM.unsafeModify hist (+ 1) (c `unsafeShiftR` shift)
                count (i + 1)
    count lo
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
    let scatter !i
            | i >= hi = pure ()
            | otherwise = do
                let !c = VU.unsafeIndex v i - mn
                    !b = c `unsafeShiftR` shift
                pos <- VUM.unsafeRead hist b
                VUM.unsafeWrite hist b (pos + 1)
                VUM.unsafeWrite packed pos ((c `unsafeShiftL` packShift) + i)
                scatter (i + 1)
    scatter lo
    ChunkPacked
        <$> VU.unsafeFreeze bOffs
        <*> VU.unsafeFreeze packed
        <*> pure True

packChunkSel32 ::
    Bool ->
    VU.Vector Int32 ->
    Int ->
    Int ->
    Int ->
    Int ->
    Int ->
    ChunkPacked
packChunkSel32 validate s card shift nBuckets !lo !hi = runST $ do
    let !len = hi - lo
    hist <- VUM.replicate nBuckets (0 :: Int)
    let count !i
            | i >= hi = pure True
            | otherwise = do
                let !c = fromIntegral (VU.unsafeIndex s i) :: Int
                if validate && (c < 0 || c >= card)
                    then pure False
                    else do
                        VUM.unsafeModify hist (+ 1) (c `unsafeShiftR` shift)
                        count (i + 1)
    ok <- count lo
    if not ok
        then pure (ChunkPacked VU.empty VU.empty False)
        else do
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
            let scatter !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !c = fromIntegral (VU.unsafeIndex s i) :: Int
                            !b = c `unsafeShiftR` shift
                        pos <- VUM.unsafeRead hist b
                        VUM.unsafeWrite hist b (pos + 1)
                        VUM.unsafeWrite packed pos ((c `unsafeShiftL` packShift) + i)
                        scatter (i + 1)
            scatter lo
            ChunkPacked
                <$> VU.unsafeFreeze bOffs
                <*> VU.unsafeFreeze packed
                <*> pure True

packChunk ::
    Bool ->
    (Int -> Int) ->
    Int ->
    Int ->
    Int ->
    Int ->
    Int ->
    ChunkPacked
packChunk validate codeAt card shift nBuckets !lo !hi = runST $ do
    let !len = hi - lo
    hist <- VUM.replicate nBuckets (0 :: Int)
    let count !i
            | i >= hi = pure True
            | otherwise = do
                let !c = codeAt i
                if validate && (c < 0 || c >= card)
                    then pure False
                    else do
                        let !b = c `unsafeShiftR` shift
                        VUM.unsafeModify hist (+ 1) b
                        count (i + 1)
    ok <- count lo
    if not ok
        then pure (ChunkPacked VU.empty VU.empty False)
        else do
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
            let scatter !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !c = codeAt i
                            !b = c `unsafeShiftR` shift
                        pos <- VUM.unsafeRead hist b
                        VUM.unsafeWrite hist b (pos + 1)
                        VUM.unsafeWrite packed pos ((c `unsafeShiftL` packShift) + i)
                        scatter (i + 1)
            scatter lo
            ChunkPacked
                <$> VU.unsafeFreeze bOffs
                <*> VU.unsafeFreeze packed
                <*> pure True

-- | One bucket's exact per-code counts and first rows across chunk slices.
countFirstBucket :: Int -> Int -> [ChunkPacked] -> Int -> CodeSlice
countFirstBucket shift card chunks !b = runST $ do
    let !base = b `unsafeShiftL` shift
        !range = min (1 `unsafeShiftL` shift) (card - base)
    local <- VUM.replicate range (0 :: Int)
    firstM <- VUM.unsafeNew range
    forM_ chunks $ \(ChunkPacked bOffs packed _) -> do
        let !s = VU.unsafeIndex bOffs b
            !e = VU.unsafeIndex bOffs (b + 1)
            hist !pos
                | pos >= e = pure ()
                | otherwise = do
                    let !pc = VU.unsafeIndex packed pos
                        !j = (pc `unsafeShiftR` packShift) - base
                    x <- VUM.unsafeRead local j
                    when (x == 0) $
                        VUM.unsafeWrite firstM j (pc .&. packRowMask)
                    VUM.unsafeWrite local j (x + 1)
                    hist (pos + 1)
        hist s
    CodeSlice <$> VU.unsafeFreeze local <*> VU.unsafeFreeze firstM

-- | The ascending-code group order: dense ids for non-empty codes.
ascendingCodeGroups :: VU.Vector Int -> (VU.Vector Int, Int)
ascendingCodeGroups counts = runST $ do
    let !card = VU.length counts
    m <- VUM.new card
    let go !c !next
            | c >= card = pure next
            | VU.unsafeIndex counts c > 0 = do
                VUM.unsafeWrite m c next
                go (c + 1) (next + 1)
            | otherwise = go (c + 1) next
    nGroups <- go 0 0
    frozen <- VU.unsafeFreeze m
    pure (frozen, nGroups)
