{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE Strict #-}

-- | Pure partitioned group-by: bucket rows by hash bits, group per partition.
module DataFrame.Internal.Grouping.Partitioned (
    parallelAssignGroups,
    parallelAssignGroupsCols,
    rtgFromVisOffs,
    numPartitionsFor,
) where

import Control.Monad (forM_)
import Control.Monad.ST (ST, runST)
import Data.Bits (
    countLeadingZeros,
    finiteBitSize,
    unsafeShiftL,
    unsafeShiftR,
    (.&.),
    (.|.),
 )
import qualified Data.List as L
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import DataFrame.Internal.Algorithms.Rank.Radix (rankByHash)
import DataFrame.Internal.Column.Base (Column)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parMapWith,
    parPair,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Data.HashTable (
    HashTable,
    htInsert,
    newHashTable,
 )
import DataFrame.Internal.Row.RowHash (hashPreparedRange, prepareHashCols)

-- | Sign-preserving unsigned remap of a hash, ordering like signed 'Int'.
key :: Int -> Word64
key h = fromIntegral h + 0x8000000000000000
{-# INLINE key #-}

-- | Partition index of a hash: the top @log2 p@ bits of its unsigned key.
partIx :: Int -> Int -> Int
partIx shift h = fromIntegral (key h `unsafeShiftR` shift)
{-# INLINE partIx #-}

-- | Number of partitions: a power of two scaled by capabilities and rows.
numPartitionsFor :: Int -> Int -> Int
numPartitionsFor caps n = go 1
  where
    base = max 256 (4 * caps)
    go p
        | p < base = go (p * 2)
        | p < maxPartitions && n > p * partRowTarget = go (p * 2)
        | otherwise = p

-- | Cap on partition count (scatter-pass stream count stays manageable).
maxPartitions :: Int
maxPartitions = 4096

-- | Target rows per partition (~48k rows -> 128k-slot table, STLB-friendly).
partRowTarget :: Int
partRowTarget = 49152

-- | @floor (log2 x)@ for a power-of-two @x@.
intLog2 :: Int -> Int
intLog2 x = 63 - countLeadingZeros x
{-# INLINE intLog2 #-}

-- | One row chunk bucketed locally: partition offsets, rows, hashes, links.
data PartBucket = PartBucket
    { pbOffs :: !(VU.Vector Int)
    , pbRows :: !(VU.Vector Int)
    , pbHash :: !(VU.Vector Int)
    , pbLink :: !(VU.Vector Int)
    }

-- | Completed partition output: general counts or all-singleton fast case.
data PartDone
    = PartDone !Int !(VU.Vector Int) !(VU.Vector Int)
    | PartAllOnes !Int !(VU.Vector Int)

pdPartIx :: PartDone -> Int
pdPartIx (PartDone pp _ _) = pp
pdPartIx (PartAllOnes pp _) = pp

pdVis :: PartDone -> VU.Vector Int
pdVis (PartDone _ visP _) = visP
pdVis (PartAllOnes _ visP) = visP

-- | Parallel group assignment, returning @(valueIndices, offsets)@ canonically.
parallelAssignGroups ::
    Int ->
    VU.Vector Int ->
    (Int -> Int -> Bool) ->
    (VU.Vector Int, VU.Vector Int)
parallelAssignGroups n hashes =
    parallelAssignGroupsWith
        n
        (\lo hi -> VU.unsafeSlice lo (hi - lo) hashes)

-- | Fused per-chunk row hashing + partition grouping (no global hash array).
parallelAssignGroupsCols ::
    Int ->
    [Column] ->
    (Int -> Int -> Bool) ->
    (VU.Vector Int, VU.Vector Int)
parallelAssignGroupsCols n cols =
    let !prepped = prepareHashCols True n cols
     in parallelAssignGroupsWith
            n
            ( \ !lo !hi ->
                VU.create $ do
                    mv <- VUM.unsafeNew (hi - lo)
                    hashPreparedRange True mv lo hi prepped
                    pure mv
            )

parallelAssignGroupsWith ::
    Int ->
    (Int -> Int -> VU.Vector Int) ->
    (Int -> Int -> Bool) ->
    (VU.Vector Int, VU.Vector Int)
parallelAssignGroupsWith n mkChunkHashes eqRow
    | n <= 0 = (VU.empty, VU.singleton 0)
    | otherwise =
        let !caps = capabilities
            !p = numPartitionsFor caps n
            !shift = 64 - intLog2 p
            chunks = rowChunks caps n
            buckets =
                parChunksWith rwhnfUnit chunks $ \ !lo !hi ->
                    bucketChunk (mkChunkHashes lo hi) eqRow p shift lo hi
            !order = largestFirst p buckets
            doneUnordered =
                parMapWith rwhnfUnit (groupPartition buckets eqRow) (VU.toList order)
            ordered = V.create $ do
                arr <- VM.unsafeNew p
                forM_ doneUnordered $ \pd ->
                    VM.unsafeWrite arr (pdPartIx pd) pd
                pure arr
            visParts =
                [pdVis (V.unsafeIndex ordered i) | i <- [0 .. p - 1]]
         in parPair (\() -> concatUnboxed visParts) (\() -> scanPartDone n ordered)

-- | Fused prefix scan across partition outputs; skips counts when all-ones.
scanPartDone :: Int -> V.Vector PartDone -> VU.Vector Int
scanPartDone totalRows ordered
    | V.all isAllOnes ordered = VU.enumFromN 0 (totalRows + 1)
    | otherwise = VU.create $ do
        let !p = V.length ordered
            sumGroups !acc !i
                | i >= p = acc
                | otherwise =
                    let !g = case V.unsafeIndex ordered i of
                            PartDone _ _ cntP -> VU.length cntP
                            PartAllOnes _ visP -> VU.length visP
                     in sumGroups (acc + g) (i + 1)
            !total = sumGroups 0 0
        offs <- VUM.unsafeNew (total + 1)
        let outer !pos !acc !i
                | i >= p = VUM.unsafeWrite offs pos acc
                | otherwise = case V.unsafeIndex ordered i of
                    PartDone _ _ v -> do
                        let !m = VU.length v
                            inner !j !q !s
                                | j >= m = pure (q, s)
                                | otherwise = do
                                    VUM.unsafeWrite offs q s
                                    inner (j + 1) (q + 1) (s + VU.unsafeIndex v j)
                        (!pos', !acc') <- inner 0 pos acc
                        outer pos' acc' (i + 1)
                    PartAllOnes _ visP -> do
                        let !m = VU.length visP
                            inner1 !j !q !s
                                | j >= m = pure (q, s)
                                | otherwise = do
                                    VUM.unsafeWrite offs q s
                                    inner1 (j + 1) (q + 1) (s + 1)
                        (!pos', !acc') <- inner1 0 pos acc
                        outer pos' acc' (i + 1)
        outer 0 0 0
        pure offs
  where
    isAllOnes (PartAllOnes _ _) = True
    isAllOnes _ = False

-- | Contiguous near-equal row chunks, one per capability; empties dropped.
rowChunks :: Int -> Int -> [(Int, Int)]
rowChunks caps n =
    [ (lo, hi)
    | w <- [0 .. caps - 1]
    , let lo = min n (w * per)
    , let hi = min n (lo + per)
    , lo < hi
    ]
  where
    !per = (n + max 1 caps - 1) `div` max 1 caps

-- | Bucket one row chunk into private partition slices with adaptive linking.
bucketChunk ::
    VU.Vector Int ->
    (Int -> Int -> Bool) ->
    Int ->
    Int ->
    Int ->
    Int ->
    PartBucket
bucketChunk chunkHashes eqRow p shift !lo !hi = runST $ do
    let !len = hi - lo
        !sampleN = min len 256
    cacheHash <- VUM.unsafeNew (2 * linkCacheSets)
    cacheRow <- VUM.replicate (2 * linkCacheSets) (-1 :: Int)
    let hit !w !h !i = do
            r <- VUM.unsafeRead cacheRow w
            h' <- VUM.unsafeRead cacheHash w
            pure (if r >= 0 && h' == h && eqRow r i then r else -1)
        probeSample !j !hits
            | j >= sampleN = pure hits
            | otherwise = do
                let !i = lo + j
                    !h = VU.unsafeIndex chunkHashes j
                    !w0 = 2 * cacheSet h
                r0 <- hit w0 h i
                r <- if r0 >= 0 then pure r0 else hit (w0 + 1) h i
                if r >= 0
                    then probeSample (j + 1) (hits + 1)
                    else do
                        VUM.unsafeRead cacheHash w0 >>= VUM.unsafeWrite cacheHash (w0 + 1)
                        VUM.unsafeRead cacheRow w0 >>= VUM.unsafeWrite cacheRow (w0 + 1)
                        VUM.unsafeWrite cacheHash w0 h
                        VUM.unsafeWrite cacheRow w0 i
                        probeSample (j + 1) hits
    !sampleHits <- if sampleN >= 64 then probeSample 0 0 else pure sampleN
    if sampleHits * 32 < sampleN
        then bucketChunkUnlinked chunkHashes p shift lo hi
        else bucketChunkLinked chunkHashes eqRow p shift lo hi

bucketChunkUnlinked ::
    VU.Vector Int -> Int -> Int -> Int -> Int -> ST s PartBucket
bucketChunkUnlinked chunkHashes p shift !lo !hi = do
    let !len = hi - lo
    hist <- VUM.replicate p (0 :: Int)
    let pass1 !j
            | j >= len = pure ()
            | otherwise = do
                let !pp = partIx shift (VU.unsafeIndex chunkHashes j)
                VUM.unsafeModify hist (+ 1) pp
                pass1 (j + 1)
    pass1 0
    offsM <- VUM.unsafeNew (p + 1)
    let prefix !pp !acc
            | pp >= p = VUM.unsafeWrite offsM p acc
            | otherwise = do
                VUM.unsafeWrite offsM pp acc
                c <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp acc
                prefix (pp + 1) (acc + c)
    prefix 0 0
    rowsM <- VUM.unsafeNew len
    hashM <- VUM.unsafeNew len
    let pass2 !j
            | j >= len = pure ()
            | otherwise = do
                let !h = VU.unsafeIndex chunkHashes j
                    !pp = partIx shift h
                pos <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp (pos + 1)
                VUM.unsafeWrite rowsM pos (lo + j)
                VUM.unsafeWrite hashM pos h
                pass2 (j + 1)
    pass2 0
    PartBucket
        <$> VU.unsafeFreeze offsM
        <*> VU.unsafeFreeze rowsM
        <*> VU.unsafeFreeze hashM
        <*> pure VU.empty

bucketChunkLinked ::
    VU.Vector Int ->
    (Int -> Int -> Bool) ->
    Int ->
    Int ->
    Int ->
    Int ->
    ST s PartBucket
bucketChunkLinked chunkHashes eqRow p shift !lo !hi = do
    let !len = hi - lo
    hist <- VUM.replicate p (0 :: Int)
    linkLocal <- VUM.unsafeNew len
    cacheHash <- VUM.unsafeNew (2 * linkCacheSets)
    cacheRow <- VUM.replicate (2 * linkCacheSets) (-1 :: Int)
    let hit !w !h !i = do
            r <- VUM.unsafeRead cacheRow w
            h' <- VUM.unsafeRead cacheHash w
            pure (if r >= 0 && h' == h && eqRow r i then r else -1)
        pass1 !i
            | i >= hi = pure ()
            | otherwise = do
                let !j = i - lo
                    !h = VU.unsafeIndex chunkHashes j
                    !pp = partIx shift h
                    !w0 = 2 * cacheSet h
                r0 <- hit w0 h i
                r <- if r0 >= 0 then pure r0 else hit (w0 + 1) h i
                if r >= 0
                    then VUM.unsafeWrite linkLocal j (r - lo)
                    else do
                        VUM.unsafeWrite linkLocal j (-1)
                        VUM.unsafeRead cacheHash w0 >>= VUM.unsafeWrite cacheHash (w0 + 1)
                        VUM.unsafeRead cacheRow w0 >>= VUM.unsafeWrite cacheRow (w0 + 1)
                        VUM.unsafeWrite cacheHash w0 h
                        VUM.unsafeWrite cacheRow w0 i
                c <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp (c + 1)
                pass1 (i + 1)
    pass1 lo
    offsM <- VUM.unsafeNew (p + 1)
    let prefix !pp !acc
            | pp >= p = VUM.unsafeWrite offsM p acc
            | otherwise = do
                VUM.unsafeWrite offsM pp acc
                c <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp acc
                prefix (pp + 1) (acc + c)
    prefix 0 0
    posOfLocal <- VUM.unsafeNew len
    rowsM <- VUM.unsafeNew len
    hashM <- VUM.unsafeNew len
    linkM <- VUM.unsafeNew len
    let pass2 !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                    !h = VU.unsafeIndex chunkHashes j
                    !pp = partIx shift h
                pos <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp (pos + 1)
                basePP <- VUM.unsafeRead offsM pp
                let !within = pos - basePP
                VUM.unsafeWrite rowsM pos i
                VUM.unsafeWrite hashM pos h
                rl <- VUM.unsafeRead linkLocal j
                if rl < 0
                    then do
                        VUM.unsafeWrite posOfLocal j within
                        VUM.unsafeWrite linkM pos (-1)
                    else do
                        targetWithin <- VUM.unsafeRead posOfLocal rl
                        VUM.unsafeWrite linkM pos targetWithin
                pass2 (j + 1)
    pass2 0
    PartBucket
        <$> VU.unsafeFreeze offsM
        <*> VU.unsafeFreeze rowsM
        <*> VU.unsafeFreeze hashM
        <*> VU.unsafeFreeze linkM

-- | Cache set of a hash, mixing the weak low bits first.
cacheSet :: Int -> Int
cacheSet h =
    fromIntegral
        ( (fromIntegral h * 0x9E3779B97F4A7C15 :: Word64)
            `unsafeShiftR` (64 - linkCacheBits)
        )
{-# INLINE cacheSet #-}

linkCacheBits :: Int
linkCacheBits = 12

-- | Sets in each chunk's cache of recent keys (a power of two).
linkCacheSets :: Int
linkCacheSets = 1 `unsafeShiftL` linkCacheBits

-- | Partition indices ordered largest first so skewed partitions start early.
largestFirst :: Int -> [PartBucket] -> VU.Vector Int
largestFirst p buckets =
    let size !pp =
            sum
                [ VU.unsafeIndex (pbOffs b) (pp + 1) - VU.unsafeIndex (pbOffs b) pp | b <- buckets
                ]
     in VU.fromList
            (map snd (L.sortBy (flip compare) [(size i, i) | i <- [0 .. p - 1]]))

-- | Group, canonicalize, and stably place one partition purely in L2 cache.
groupPartition :: [PartBucket] -> (Int -> Int -> Bool) -> Int -> PartDone
groupPartition buckets eqRow !pp
    | sz <= 0 = PartDone pp VU.empty VU.empty
    | otherwise = runST $ do
        let !nUnlinked = countUnlinkedAll 0 buckets
        ht <- newHashTable nUnlinked
        repHashM <- VUM.unsafeNew nUnlinked
        localGid <- VUM.unsafeNew sz
        !ng <- assignPartitionGroups pp eqRow ht repHashM localGid buckets
        canon <- rankByHash (VUM.unsafeRead repHashM) ng
        if ng == sz
            then placeSingletonPartition pp sz canon buckets
            else placeGroupedPartition pp sz ng canon localGid buckets
  where
    !sz = sumSize 0 buckets
    sumSize !acc [] = acc
    sumSize !acc (PartBucket offs _ _ _ : rest) =
        sumSize (acc + (VU.unsafeIndex offs (pp + 1) - VU.unsafeIndex offs pp)) rest
    countUnlinkedAll !acc [] = acc
    countUnlinkedAll !acc (PartBucket offs _ _ lnk : rest)
        | VU.null lnk =
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
             in countUnlinkedAll (acc + (e - s)) rest
        | otherwise =
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
                cnt !k !c
                    | k >= e = c
                    | VU.unsafeIndex lnk k < 0 = cnt (k + 1) (c + 1)
                    | otherwise = cnt (k + 1) c
             in countUnlinkedAll (acc + cnt s 0) rest

assignPartitionGroups ::
    Int ->
    (Int -> Int -> Bool) ->
    HashTable s ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    [PartBucket] ->
    ST s Int
assignPartitionGroups !pp eqRow ht repHashM localGid = walkAssign 0 0
  where
    walkAssign !_ !nextGid [] = pure nextGid
    walkAssign !chunkBase !nextGid (PartBucket offs rowsV hashV linkV : rest)
        | VU.null linkV = do
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
                loopU !k !ng
                    | k >= e = pure ng
                    | otherwise = do
                        let !pos = chunkBase + (k - s)
                            !row = VU.unsafeIndex rowsV k
                            !h = VU.unsafeIndex hashV k
                        (gid, isNew) <- htInsert ht eqRow ng row h
                        VUM.unsafeWrite localGid pos gid
                        if isNew
                            then VUM.unsafeWrite repHashM ng h >> loopU (k + 1) (ng + 1)
                            else loopU (k + 1) ng
            ng' <- loopU s nextGid
            walkAssign (chunkBase + (e - s)) ng' rest
        | otherwise = do
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
                loop !k !ng
                    | k >= e = pure ng
                    | otherwise = do
                        let !pos = chunkBase + (k - s)
                            !row = VU.unsafeIndex rowsV k
                            !h = VU.unsafeIndex hashV k
                            !rWithin = VU.unsafeIndex linkV k
                        if rWithin >= 0
                            then do
                                gid <- VUM.unsafeRead localGid (chunkBase + rWithin)
                                VUM.unsafeWrite localGid pos gid
                                loop (k + 1) ng
                            else do
                                (gid, isNew) <- htInsert ht eqRow ng row h
                                VUM.unsafeWrite localGid pos gid
                                if isNew
                                    then VUM.unsafeWrite repHashM ng h >> loop (k + 1) (ng + 1)
                                    else loop (k + 1) ng
            ng' <- loop s nextGid
            walkAssign (chunkBase + (e - s)) ng' rest

placeSingletonPartition ::
    Int -> Int -> VU.Vector Int -> [PartBucket] -> ST s PartDone
placeSingletonPartition !pp !sz canon buckets = do
    visM <- VUM.unsafeNew sz
    let walkSing !_ [] = pure ()
        walkSing !chunkBase (PartBucket offs rowsV _ _ : rest) = do
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
                placeS !k !pos
                    | k >= e = pure ()
                    | otherwise = do
                        VUM.unsafeWrite
                            visM
                            (VU.unsafeIndex canon pos)
                            (VU.unsafeIndex rowsV k)
                        placeS (k + 1) (pos + 1)
            placeS s chunkBase
            walkSing (chunkBase + (e - s)) rest
    walkSing 0 buckets
    PartAllOnes pp <$> VU.unsafeFreeze visM

placeGroupedPartition ::
    Int ->
    Int ->
    Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    [PartBucket] ->
    ST s PartDone
placeGroupedPartition !pp !sz !ng canon localGid buckets = do
    countsM <- VUM.replicate ng (0 :: Int)
    let remapCount !pos
            | pos >= sz = pure ()
            | otherwise = do
                lg <- VUM.unsafeRead localGid pos
                let !cg = VU.unsafeIndex canon lg
                VUM.unsafeWrite localGid pos cg
                VUM.unsafeModify countsM (+ 1) cg
                remapCount (pos + 1)
    remapCount 0
    cursorM <- VUM.unsafeNew ng
    let initCursor !cg !acc
            | cg >= ng = pure ()
            | otherwise = do
                c <- VUM.unsafeRead countsM cg
                VUM.unsafeWrite cursorM cg acc
                initCursor (cg + 1) (acc + c)
    initCursor 0 0
    visM <- VUM.unsafeNew sz
    let walkPlace !_ [] = pure ()
        walkPlace !chunkBase (PartBucket offs rowsV _ _ : rest) = do
            let !s = VU.unsafeIndex offs pp
                !e = VU.unsafeIndex offs (pp + 1)
                place !k
                    | k >= e = pure ()
                    | otherwise = do
                        let !pos = chunkBase + (k - s)
                            !row = VU.unsafeIndex rowsV k
                        cg <- VUM.unsafeRead localGid pos
                        dst <- VUM.unsafeRead cursorM cg
                        VUM.unsafeWrite visM dst row
                        VUM.unsafeWrite cursorM cg (dst + 1)
                        place (k + 1)
            place s
            walkPlace (chunkBase + (e - s)) rest
    walkPlace 0 buckets
    PartDone pp <$> VU.unsafeFreeze visM <*> VU.unsafeFreeze countsM

-- | Packed destination-bucketed chunk for parallel 'rtgFromVisOffs'.
data RtgBucket = RtgBucket
    { rtgBucketOffs :: !(VU.Vector Int)
    , rtgBucketPacked :: !(VU.Vector Int)
    }

-- | Unpacked fallback bucket for frames exceeding 2^31 rows.
data RtgBucketWide = RtgBucketWide
    { rtgWideOffs :: !(VU.Vector Int)
    , rtgWideRows :: !(VU.Vector Int)
    , rtgWideGroups :: !(VU.Vector Int)
    }

-- | Deferred @rowToGroup@ from @(valueIndices, offsets)@.
rtgFromVisOffs :: Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
rtgFromVisOffs n vis offs
    | n <= 0 = VU.empty
    | not (shouldParallelize parThreshold n) = rtgSeq n nGroups vis offs
    | finiteBitSize (0 :: Int) == 64 && n <= 0x7FFFFFFF =
        rtgParPacked n nGroups vis offs
    | otherwise = rtgParWide n nGroups vis offs
  where
    !nGroups = VU.length offs - 1
{-# NOINLINE rtgFromVisOffs #-}

rtgSeq :: Int -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
rtgSeq n nGroups vis offs = VU.create $ do
    rtgM <- VUM.new (max 1 n)
    let grp !g
            | g >= nGroups = pure ()
            | otherwise = do
                let !e = VU.unsafeIndex offs (g + 1)
                    fill !pos
                        | pos >= e = pure ()
                        | otherwise = do
                            VUM.unsafeWrite rtgM (VU.unsafeIndex vis pos) g
                            fill (pos + 1)
                fill (VU.unsafeIndex offs g)
                grp (g + 1)
    grp 0
    pure rtgM

-- | Largest @g@ with @offs[g] <= i@ (offsets are non-decreasing).
findGroup :: VU.Vector Int -> Int -> Int -> Int
findGroup offs nGroups !i = go2 0 nGroups
  where
    go2 !lo !hi
        | lo >= hi = lo - 1
        | otherwise =
            let !mid = (lo + hi) `div` 2
             in if VU.unsafeIndex offs mid <= i
                    then go2 (mid + 1) hi
                    else go2 lo mid

rtgParPacked :: Int -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
rtgParPacked n nGroups vis offs =
    let !nBlocks = min 256 (max 1 (4 * capabilities))
        !blockSpan = (n + nBlocks - 1) `quot` nBlocks
        chunks = chunksFor parThreshold n
        buckets =
            parChunksWith rwhnfUnit chunks $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    hist <- VUM.replicate nBlocks (0 :: Int)
                    let count !i
                            | i >= hi = pure ()
                            | otherwise = do
                                let !b = VU.unsafeIndex vis i `quot` blockSpan
                                VUM.unsafeModify hist (+ 1) b
                                count (i + 1)
                    count lo
                    bOffs <- VUM.unsafeNew (nBlocks + 1)
                    let prefix !b !acc
                            | b >= nBlocks = VUM.unsafeWrite bOffs nBlocks acc
                            | otherwise = do
                                VUM.unsafeWrite bOffs b acc
                                c <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b acc
                                prefix (b + 1) (acc + c)
                    prefix 0 0
                    packed <- VUM.unsafeNew len
                    let advance !i !gg
                            | VU.unsafeIndex offs (gg + 1) <= i = advance i (gg + 1)
                            | otherwise = gg
                        scatter !i !g
                            | i >= hi = pure ()
                            | otherwise = do
                                let !g' = advance i g
                                    !row = VU.unsafeIndex vis i
                                    !b = row `quot` blockSpan
                                pos <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b (pos + 1)
                                VUM.unsafeWrite packed pos ((row `unsafeShiftL` 32) .|. g')
                                scatter (i + 1) g'
                    scatter lo (findGroup offs nGroups lo)
                    RtgBucket
                        <$> VU.unsafeFreeze bOffs
                        <*> VU.unsafeFreeze packed
     in concatUnboxed $
            parIndicesWith rwhnfUnit nBlocks $ \b ->
                let !bLo = min n (b * blockSpan)
                    !bHi = min n (bLo + blockSpan)
                    !bLen = bHi - bLo
                 in if bLen <= 0
                        then VU.empty
                        else VU.create $ do
                            sliceM <- VUM.unsafeNew bLen
                            forM_ buckets $ \(RtgBucket bOffs packed) -> do
                                let !s = VU.unsafeIndex bOffs b
                                    !e = VU.unsafeIndex bOffs (b + 1)
                                    place !k
                                        | k >= e = pure ()
                                        | otherwise = do
                                            let !w = VU.unsafeIndex packed k
                                                !row = fromIntegral ((fromIntegral w :: Word64) `unsafeShiftR` 32)
                                                !g = w .&. 0x7FFFFFFF
                                            VUM.unsafeWrite sliceM (row - bLo) g
                                            place (k + 1)
                                place s
                            pure sliceM

rtgParWide :: Int -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
rtgParWide n nGroups vis offs =
    let !nBlocks = min 256 (max 1 (4 * capabilities))
        !blockSpan = (n + nBlocks - 1) `quot` nBlocks
        chunks = chunksFor parThreshold n
        buckets =
            parChunksWith rwhnfUnit chunks $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    hist <- VUM.replicate nBlocks (0 :: Int)
                    let count !i
                            | i >= hi = pure ()
                            | otherwise = do
                                let !b = VU.unsafeIndex vis i `quot` blockSpan
                                VUM.unsafeModify hist (+ 1) b
                                count (i + 1)
                    count lo
                    bOffs <- VUM.unsafeNew (nBlocks + 1)
                    let prefix !b !acc
                            | b >= nBlocks = VUM.unsafeWrite bOffs nBlocks acc
                            | otherwise = do
                                VUM.unsafeWrite bOffs b acc
                                c <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b acc
                                prefix (b + 1) (acc + c)
                    prefix 0 0
                    rowsM <- VUM.unsafeNew len
                    grpsM <- VUM.unsafeNew len
                    let advance !i !gg
                            | VU.unsafeIndex offs (gg + 1) <= i = advance i (gg + 1)
                            | otherwise = gg
                        scatter !i !g
                            | i >= hi = pure ()
                            | otherwise = do
                                let !g' = advance i g
                                    !row = VU.unsafeIndex vis i
                                    !b = row `quot` blockSpan
                                pos <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b (pos + 1)
                                VUM.unsafeWrite rowsM pos row
                                VUM.unsafeWrite grpsM pos g'
                                scatter (i + 1) g'
                    scatter lo (findGroup offs nGroups lo)
                    RtgBucketWide
                        <$> VU.unsafeFreeze bOffs
                        <*> VU.unsafeFreeze rowsM
                        <*> VU.unsafeFreeze grpsM
     in concatUnboxed $
            parIndicesWith rwhnfUnit nBlocks $ \b ->
                let !bLo = min n (b * blockSpan)
                    !bHi = min n (bLo + blockSpan)
                    !bLen = bHi - bLo
                 in if bLen <= 0
                        then VU.empty
                        else VU.create $ do
                            sliceM <- VUM.unsafeNew bLen
                            forM_ buckets $ \(RtgBucketWide bOffs rowsV grpsV) -> do
                                let !s = VU.unsafeIndex bOffs b
                                    !e = VU.unsafeIndex bOffs (b + 1)
                                    place !k
                                        | k >= e = pure ()
                                        | otherwise = do
                                            let !row = VU.unsafeIndex rowsV k
                                                !g = VU.unsafeIndex grpsV k
                                            VUM.unsafeWrite sliceM (row - bLo) g
                                            place (k + 1)
                                place s
                            pure sliceM
