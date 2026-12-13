{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Operations.Join (
    -- * Join types
    JoinType (..),

    -- * Joins
    join,
    joinOn,
    innerJoin,
    leftJoin,
    rightJoin,
    fullOuterJoin,

    -- * Low-level join kernels

    -- | Reused by the lazy executor and tests; not a stable public API.
    buildHashColumn,
    buildCompactIndex,
    hashProbeKernel,
    hashInnerKernel,
    hashLeftKernel,
    innerKernel,
    parInnerKernel,
    parLeftKernel,
    assembleInner,
    assembleLeft,
) where

import Control.Applicative ((<|>))
import Control.Exception (throw)
import Control.Monad (forM_, when)
import Control.Monad.ST (ST, runST)
import Data.Bits (popCount, unsafeShiftL, unsafeShiftR, xor, (.&.), (.|.))
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe)
import Data.STRef (newSTRef, readSTRef, writeSTRef)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (..))
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import DataFrame.Errors (
    DataFrameException (ColumnsNotFoundException),
 )
import qualified DataFrame.Internal.Algorithms.Sort as VA
import DataFrame.Internal.Algorithms.Sort.Radix.Parallel (
    parSortByHash,
    parSortThreshold,
 )
import DataFrame.Internal.Column as D (
    Column (BoxedColumn, UnboxedColumn),
    atIndicesStable,
    columnTypeString,
    forceColumnSpine,
    fromUnboxedVector,
    fromVector,
    gatherWithSentinel,
    isPackedText,
    materializePacked,
    mkMergedColumns,
    parBitmapNonNeg,
    seqAtIndicesStable,
    seqGatherWithSentinelWithBm,
 )
import DataFrame.Internal.Column.Bitmap (bitmapTestBit)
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
import DataFrame.Internal.DataFrame as D
import DataFrame.Operations.Aggregation as D
import DataFrame.Operations.Core as D
import DataFrame.Operations.Join.Parallel (
    ProbeTable (..),
    parInnerProbe,
    parInnerProbeCols,
    parLeftProbe,
    parLeftProbeCols,
    shouldParallelizeJoin,
    shouldParallelizeSmallBuildProbe,
 )
import Type.Reflection

-- | Equivalent to SQL join types.
data JoinType
    = INNER
    | LEFT
    | RIGHT
    | FULL_OUTER
    deriving (Show)

-- | Join two dataframes using SQL join semantics.
join ::
    JoinType ->
    [T.Text] ->
    DataFrame ->
    DataFrame ->
    DataFrame
join INNER xs right = innerJoin xs right
join LEFT xs right = leftJoin xs right
join RIGHT xs right = rightJoin xs right
join FULL_OUTER xs right = fullOuterJoin xs right

-- | Join on @(leftKey, rightKey)@ pairs; the result keeps the left names.
joinOn ::
    JoinType ->
    [(T.Text, T.Text)] ->
    DataFrame ->
    DataFrame ->
    DataFrame
joinOn jt keyPairs left right =
    join
        jt
        (map fst keyPairs)
        left
        (renameMany [(r, l) | (l, r) <- keyPairs, l /= r] right)

-- | Build-side row count above which the hash join switches strategy.
joinStrategyThreshold :: Int
joinStrategyThreshold = 500_000

-- | Maps hash values to contiguous slices of original row indices.
data CompactIndex = CompactIndex
    { ciSortedIndices :: {-# UNPACK #-} !(VU.Vector Int)
    , ciKeys :: {-# UNPACK #-} !(VU.Vector Int)
    , ciRuns :: {-# UNPACK #-} !(VU.Vector Int)
    -- ^ @(start, len)@ of each run packed 32/32 into one 'Int'; @-1@ = empty.
    , ciMask :: {-# UNPACK #-} !Int
    }

-- | Pack a run's @(start, len)@ 32\/32 into one non-negative 'Int'.
ciPackRun :: Int -> Int -> Int
ciPackRun !start !len = (start `unsafeShiftL` 32) .|. len
{-# INLINE ciPackRun #-}

-- | Start field of a packed run.
ciRunStart :: Int -> Int
ciRunStart !w = w `unsafeShiftR` 32
{-# INLINE ciRunStart #-}

-- | Length field of a packed run.
ciRunLen :: Int -> Int
ciRunLen !w = w .&. 0xFFFF_FFFF
{-# INLINE ciRunLen #-}

-- | Home slot of a hash: top bits of a Fibonacci multiply, not low bits.
ciSlot :: Int -> Int -> Int
ciSlot !shift !h =
    fromIntegral
        ((fromIntegral h * (0x9E37_79B9_7F4A_7C15 :: Word64)) `unsafeShiftR` shift)
{-# INLINE ciSlot #-}

-- | @64 - log2 cap@ for a table with slot mask @mask@ (@cap@ a power of two).
ciShiftFor :: Int -> Int
ciShiftFor !mask = 64 - popCount mask
{-# INLINE ciShiftFor #-}

-- | Segment wrap mask: 64 disjoint probe segments once @cap >= 65536@.
ciSegMaskFor :: Int -> Int
ciSegMaskFor !mask
    | mask >= 65_535 = mask `unsafeShiftR` 6
    | otherwise = mask
{-# INLINE ciSegMaskFor #-}

-- | Look up a hash, returning the run's (start, len) or (-1, 0) on a miss.
ciLookup :: CompactIndex -> Int -> (Int, Int)
ciLookup ci !h = go (ciSlot shift h)
  where
    !mask = ciMask ci
    !segMask = ciSegMaskFor mask
    !baseMask = mask `xor` segMask
    !shift = ciShiftFor mask
    !keys = ciKeys ci
    !runs = ciRuns ci
    go !slot =
        let !w = runs `VU.unsafeIndex` slot
         in if w < 0
                then (-1, 0)
                else
                    if keys `VU.unsafeIndex` slot == h
                        then (ciRunStart w, ciRunLen w)
                        else go ((slot .&. baseMask) .|. ((slot + 1) .&. segMask))
{-# INLINE ciLookup #-}

-- | Smallest power of two strictly greater than @n@, at least 2.
nextPow2Above :: Int -> Int
nextPow2Above n = go 2
  where
    go !p
        | p > n = p
        | otherwise = go (p * 2)

-- | Build a compact index from row hashes by sorting and scanning for runs.
buildCompactIndex :: VU.Vector Int -> CompactIndex
buildCompactIndex hashes
    | VU.length hashes > 0x7FFF_FFFF =
        error
            "buildCompactIndex: build side exceeds 2^31 rows (packed run fields are 32-bit)"
buildCompactIndex hashes =
    let n = VU.length hashes
        (sortedHashes, sortedIndices) = parSortByHash n hashes
        !cap = nextPow2Above (2 * n)
        !mask = cap - 1
        !shift = ciShiftFor mask
        (keys, runs)
            | n >= parSortThreshold && capabilities > 1 && mask >= 65_535
            , Just kr <- parBuildCompactTable n cap mask shift sortedHashes =
                kr
            | otherwise = seqBuildCompactTable n cap mask shift sortedHashes
     in CompactIndex sortedIndices keys runs mask

-- | Per-chunk hash runs partitioned across the 64 compact-table segments.
data RunBucket = RunBucket
    { rbSegOffs :: !(VU.Vector Int)
    , rbHashes :: !(VU.Vector Int)
    , rbPackedRuns :: !(VU.Vector Int)
    }

-- | One open-addressing hash segment and whether all runs fit without overflow.
data SegTable = SegTable
    { stKeys :: !(VU.Vector Int)
    , stRuns :: !(VU.Vector Int)
    , stValid :: !Bool
    }

seqBuildCompactTable ::
    Int -> Int -> Int -> Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
seqBuildCompactTable n cap mask shift sortedHashes = runST $ do
    let !segMask = ciSegMaskFor mask
        !baseMask = mask `xor` segMask
    mKeys <- VUM.unsafeNew cap
    mRuns <- VUM.replicate cap (-1)
    let insert !i
            | i >= n = return ()
            | otherwise = do
                let !h = sortedHashes `VU.unsafeIndex` i
                    !end = findGroupEnd sortedHashes h (i + 1) n
                probe h (ciSlot shift h) i (end - i)
                insert end
        probe !h !slot !start !len = do
            w <- VUM.unsafeRead mRuns slot
            if w < 0
                then do
                    VUM.unsafeWrite mKeys slot h
                    VUM.unsafeWrite mRuns slot (ciPackRun start len)
                else
                    probe
                        h
                        ((slot .&. baseMask) .|. ((slot + 1) .&. segMask))
                        start
                        len
    insert 0
    (,) <$> VU.unsafeFreeze mKeys <*> VU.unsafeFreeze mRuns

-- | Parallel 64-segment L3-resident hash table construction over sorted runs.
parBuildCompactTable ::
    Int ->
    Int ->
    Int ->
    Int ->
    VU.Vector Int ->
    Maybe (VU.Vector Int, VU.Vector Int)
parBuildCompactTable n cap mask shift sortedHashes =
    let !nSegs = 64
        !segCap = cap `unsafeShiftR` 6
        !segMask = ciSegMaskFor mask
        !localBits = popCount segMask
        buckets =
            parChunksWith
                rwhnfUnit
                (chunksFor parThreshold n)
                (bucketRunsBySegment nSegs shift localBits n sortedHashes)
        segs =
            parIndicesWith
                rwhnfUnit
                nSegs
                (buildSegmentTable segCap segMask shift buckets)
     in if all stValid segs
            then
                Just $
                    parPair
                        (\() -> concatUnboxed (map stKeys segs))
                        (\() -> concatUnboxed (map stRuns segs))
            else Nothing

bucketRunsBySegment ::
    Int -> Int -> Int -> Int -> VU.Vector Int -> Int -> Int -> RunBucket
bucketRunsBySegment !nSegs !shift !localBits !n sortedHashes !lo !hi = runST $ do
    let !start0 =
            if lo <= 0
                then 0
                else findGroupEnd sortedHashes (VU.unsafeIndex sortedHashes (lo - 1)) lo n
    hist <- VUM.replicate nSegs (0 :: Int)
    let countRuns !i !tot
            | i >= hi = pure tot
            | otherwise = do
                let !h = VU.unsafeIndex sortedHashes i
                    !end = findGroupEnd sortedHashes h (i + 1) n
                    !seg = ciSlot shift h `unsafeShiftR` localBits
                VUM.unsafeModify hist (+ 1) seg
                countRuns end (tot + 1)
    nRuns <- countRuns start0 0
    bOffs <- VUM.unsafeNew (nSegs + 1)
    let prefix !s !acc
            | s >= nSegs = VUM.unsafeWrite bOffs nSegs acc
            | otherwise = do
                VUM.unsafeWrite bOffs s acc
                c <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s acc
                prefix (s + 1) (acc + c)
    prefix 0 0
    hsM <- VUM.unsafeNew nRuns
    wsM <- VUM.unsafeNew nRuns
    let scatterRuns !i
            | i >= hi = pure ()
            | otherwise = do
                let !h = VU.unsafeIndex sortedHashes i
                    !end = findGroupEnd sortedHashes h (i + 1) n
                    !seg = ciSlot shift h `unsafeShiftR` localBits
                pos <- VUM.unsafeRead hist seg
                VUM.unsafeWrite hist seg (pos + 1)
                VUM.unsafeWrite hsM pos h
                VUM.unsafeWrite wsM pos (ciPackRun i (end - i))
                scatterRuns end
    scatterRuns start0
    RunBucket
        <$> VU.unsafeFreeze bOffs
        <*> VU.unsafeFreeze hsM
        <*> VU.unsafeFreeze wsM

buildSegmentTable :: Int -> Int -> Int -> [RunBucket] -> Int -> SegTable
buildSegmentTable !segCap !segMask !shift buckets !s = runST $ do
    let !totalSegRuns =
            sum
                [ VU.unsafeIndex (rbSegOffs b) (s + 1) - VU.unsafeIndex (rbSegOffs b) s
                | b <- buckets
                ]
    if totalSegRuns >= segCap
        then pure (SegTable VU.empty VU.empty False)
        else do
            mKeys <- VUM.unsafeNew segCap
            mRuns <- VUM.replicate segCap (-1)
            let probe !h !w !slot = do
                    cur <- VUM.unsafeRead mRuns slot
                    if cur < 0
                        then do
                            VUM.unsafeWrite mKeys slot h
                            VUM.unsafeWrite mRuns slot w
                        else probe h w ((slot + 1) .&. segMask)
            forM_ buckets $ \(RunBucket bo hs ws) -> do
                let !loB = VU.unsafeIndex bo s
                    !hiB = VU.unsafeIndex bo (s + 1)
                    ins !p
                        | p >= hiB = pure ()
                        | otherwise = do
                            let !h = VU.unsafeIndex hs p
                            probe h (VU.unsafeIndex ws p) (ciSlot shift h .&. segMask)
                            ins (p + 1)
                ins loB
            SegTable
                <$> VU.unsafeFreeze mKeys
                <*> VU.unsafeFreeze mRuns
                <*> pure True

-- | Find the end of a contiguous run of equal values starting at @j@.
findGroupEnd :: VU.Vector Int -> Int -> Int -> Int -> Int
findGroupEnd !v !h !j !n
    | j >= n = j
    | v `VU.unsafeIndex` j == h = findGroupEnd v h (j + 1) n
    | otherwise = j
{-# INLINE findGroupEnd #-}

-- | Sort a hash vector, returning sorted hashes and their original indices.
sortWithIndices :: VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
sortWithIndices hashes = runST $ do
    let n = VU.length hashes
    mv <- VU.thaw (VU.enumFromN 0 n)
    VA.sortBy
        (\i j -> compare (hashes `VU.unsafeIndex` i) (hashes `VU.unsafeIndex` j))
        mv
    sortedIdxs <- VU.unsafeFreeze mv
    return (VU.unsafeBackpermute hashes sortedIdxs, sortedIdxs)

-- | Write the cross product of two index ranges into mutable vectors.
fillCrossProduct ::
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    Int ->
    Int ->
    Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    Int ->
    ST s ()
fillCrossProduct !leftSI !rightSI !lStart !lEnd !rStart !rEnd !lv !rv !pos = goL lStart pos
  where
    !rLen = rEnd - rStart
    goL !li !p
        | li >= lEnd = return ()
        | otherwise = do
            let !lOrigIdx = leftSI `VU.unsafeIndex` li
            goR lOrigIdx rStart p
            goL (li + 1) (p + rLen)
    goR !lOrigIdx !ri !q
        | ri >= rEnd = return ()
        | otherwise = do
            VUM.unsafeWrite lv q lOrigIdx
            VUM.unsafeWrite rv q (rightSI `VU.unsafeIndex` ri)
            goR lOrigIdx (ri + 1) (q + 1)
{-# INLINE fillCrossProduct #-}

-- | Compute key-column indices from the column index map.
keyColIndices :: S.Set T.Text -> DataFrame -> [Int]
keyColIndices csSet df = M.elems $ M.restrictKeys (D.columnIndices df) csSet

-- | Validate that all requested join keys exist, then return their indices.
validatedKeyColIndices :: T.Text -> S.Set T.Text -> DataFrame -> [Int]
validatedKeyColIndices callPoint csSet df =
    let columnIdxs = D.columnIndices df
        missingKeys = S.toAscList (csSet `S.difference` M.keysSet columnIdxs)
     in case missingKeys of
            [] -> M.elems $ M.restrictKeys columnIdxs csSet
            _ -> throw (ColumnsNotFoundException missingKeys callPoint (M.keys columnIdxs))

-- | Inner join on two dataframes using the specified key columns.
innerJoin :: [T.Text] -> DataFrame -> DataFrame -> DataFrame
innerJoin cs left right
    | D.null right || D.null left = D.empty
    | otherwise = innerJoinNonEmpty cs left right

-- Build the hash index on the smaller side and probe with the larger one.
innerJoinNonEmpty :: [T.Text] -> DataFrame -> DataFrame -> DataFrame
innerJoinNonEmpty cs left right =
    let
        csSet = S.fromList cs
        leftRows = fst (D.dimensions left)
        rightRows = fst (D.dimensions right)

        leftKeyIdxs = validatedKeyColIndices "innerJoin" csSet left
        rightKeyIdxs = validatedKeyColIndices "innerJoin" csSet right
        leftKeyCols = map (D.columns left `VB.unsafeIndex`) leftKeyIdxs
        rightKeyCols = map (D.columns right `VB.unsafeIndex`) rightKeyIdxs

        buildRows = min leftRows rightRows
        probeRows = max leftRows rightRows
        useParallel =
            shouldParallelizeJoin probeRows buildRows
                || shouldParallelizeSmallBuildProbe probeRows
        (leftIxs, rightIxs)
            | buildRows > joinStrategyThreshold && not useParallel =
                sortMergeInnerKernel
                    (D.computeRowHashes leftKeyIdxs left)
                    (D.computeRowHashes rightKeyIdxs right)
            | rightRows <= leftRows =
                if useParallel
                    then
                        parInnerKernelCols
                            leftRows
                            leftKeyCols
                            (D.computeRowHashes rightKeyIdxs right)
                    else
                        hashInnerKernel
                            (D.computeRowHashes leftKeyIdxs left)
                            (D.computeRowHashes rightKeyIdxs right)
            | otherwise =
                let (!rIxs, !lIxs) =
                        if useParallel
                            then
                                parInnerKernelCols
                                    rightRows
                                    rightKeyCols
                                    (D.computeRowHashes leftKeyIdxs left)
                            else
                                hashInnerKernel
                                    (D.computeRowHashes rightKeyIdxs right)
                                    (D.computeRowHashes leftKeyIdxs left)
                 in (lIxs, rIxs)
     in
        assembleInner csSet left right leftIxs rightIxs

-- | Dispatch between parallel and sequential inner-join hash kernels.
innerKernel ::
    Bool -> VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
innerKernel True = parInnerKernel
innerKernel False = hashInnerKernel
{-# INLINE innerKernel #-}

-- | Parallel inner-join kernel over precomputed probe and build hashes.
parInnerKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parInnerKernel probeHashes buildHashes =
    let !ci = buildCompactIndex buildHashes
     in parInnerProbe (ciProbeTable ci) probeHashes
{-# NOINLINE parInnerKernel #-}

-- | Parallel inner-join kernel fusing probe-side hashing into probe chunks.
parInnerKernelCols ::
    Int -> [Column] -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parInnerKernelCols probeRows probeKeyCols buildHashes =
    let !ci = buildCompactIndex buildHashes
     in parInnerProbeCols (ciProbeTable ci) probeRows probeKeyCols
{-# NOINLINE parInnerKernelCols #-}

-- | The raw table fields of a 'CompactIndex' for the parallel probe kernels.
ciProbeTable :: CompactIndex -> ProbeTable
ciProbeTable ci =
    ProbeTable
        { ptSorted = ciSortedIndices ci
        , ptKeys = ciKeys ci
        , ptRuns = ciRuns ci
        , ptMask = ciMask ci
        }

-- | Compute hashes for the given key column names in a DataFrame.
buildHashColumn :: [T.Text] -> DataFrame -> VU.Vector Int
buildHashColumn keys df =
    let csSet = S.fromList keys
        keyIdxs = validatedKeyColIndices "buildHashColumn" csSet df
     in D.computeRowHashes keyIdxs df

-- | Probe a batch of rows against a pre-built 'CompactIndex'.
hashProbeKernel ::
    -- | Built once from the full right\/build side.
    CompactIndex ->
    -- | Probe hashes (one batch).
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int)
hashProbeKernel ci probeHashes =
    let ciIxs = ciSortedIndices ci
        (pFrozen, bFrozen) = runST $ do
            let !probeN = VU.length probeHashes
                initCap = max 1 (min probeN 1_000_000)

            initPv <- VUM.unsafeNew initCap
            initBv <- VUM.unsafeNew initCap
            pvRef <- newSTRef initPv
            bvRef <- newSTRef initBv
            capRef <- newSTRef initCap
            posRef <- newSTRef (0 :: Int)

            let ensureCapacity needed = do
                    cap <- readSTRef capRef
                    when (needed > cap) $ do
                        let newCap = max needed (cap * 2)
                            delta = newCap - cap
                        pv <- readSTRef pvRef
                        bv <- readSTRef bvRef
                        newPv <- VUM.unsafeGrow pv delta
                        newBv <- VUM.unsafeGrow bv delta
                        writeSTRef pvRef newPv
                        writeSTRef bvRef newBv
                        writeSTRef capRef newCap

                go !i
                    | i >= probeN = return ()
                    | otherwise = do
                        let !h = probeHashes `VU.unsafeIndex` i
                            (!start, !len) = ciLookup ci h
                        if start < 0
                            then go (i + 1)
                            else do
                                !p <- readSTRef posRef
                                ensureCapacity (p + len)
                                pv <- readSTRef pvRef
                                bv <- readSTRef bvRef
                                fillBuild i start len p 0 pv bv
                                writeSTRef posRef (p + len)
                                go (i + 1)
                fillBuild !probeIdx !start !len !p !j !pv !bv
                    | j >= len = return ()
                    | otherwise = do
                        VUM.unsafeWrite pv (p + j) probeIdx
                        VUM.unsafeWrite bv (p + j) (ciIxs `VU.unsafeIndex` (start + j))
                        fillBuild probeIdx start len p (j + 1) pv bv
            go 0

            !total <- readSTRef posRef
            pv <- readSTRef pvRef
            bv <- readSTRef bvRef
            (,)
                <$> VU.unsafeFreeze (VUM.slice 0 total pv)
                <*> VU.unsafeFreeze (VUM.slice 0 total bv)
     in (VU.force pFrozen, VU.force bFrozen)

-- | Output-row ceiling for a join kernel, guarding cross-product explosion.
maxJoinOutputRows :: Int
maxJoinOutputRows = 500_000_000

hashInnerKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
hashInnerKernel probeHashes buildHashes =
    let (pFrozen, bFrozen) = runST $ do
            let ci = buildCompactIndex buildHashes
                ciIxs = ciSortedIndices ci
                !probeN = VU.length probeHashes
                !buildN = VU.length buildHashes
                initCap = max 1 (min (probeN + buildN) 1_000_000)

            initPv <- VUM.unsafeNew initCap
            initBv <- VUM.unsafeNew initCap
            pvRef <- newSTRef initPv
            bvRef <- newSTRef initBv
            capRef <- newSTRef initCap
            posRef <- newSTRef (0 :: Int)

            let ensureCapacity needed = do
                    cap <- readSTRef capRef
                    when (needed > cap) $ do
                        let newCap = max needed (cap * 2)
                            delta = newCap - cap
                        pv <- readSTRef pvRef
                        bv <- readSTRef bvRef
                        newPv <- VUM.unsafeGrow pv delta
                        newBv <- VUM.unsafeGrow bv delta
                        writeSTRef pvRef newPv
                        writeSTRef bvRef newBv
                        writeSTRef capRef newCap

                go !i
                    | i >= probeN = return ()
                    | otherwise = do
                        let !h = probeHashes `VU.unsafeIndex` i
                            (!start, !len) = ciLookup ci h
                        if start < 0
                            then go (i + 1)
                            else do
                                !p <- readSTRef posRef
                                when (p + len > maxJoinOutputRows) $
                                    error $
                                        "Join output would exceed "
                                            ++ show maxJoinOutputRows
                                            ++ " rows (cross-product explosion). "
                                            ++ "Consider filtering or using higher-cardinality join keys or using the lazy API."
                                ensureCapacity (p + len)
                                pv <- readSTRef pvRef
                                bv <- readSTRef bvRef
                                fillBuild i start len p 0 pv bv
                                writeSTRef posRef (p + len)
                                go (i + 1)
                fillBuild !probeIdx !start !len !p !j !pv !bv
                    | j >= len = return ()
                    | otherwise = do
                        VUM.unsafeWrite pv (p + j) probeIdx
                        VUM.unsafeWrite bv (p + j) (ciIxs `VU.unsafeIndex` (start + j))
                        fillBuild probeIdx start len p (j + 1) pv bv
            go 0

            !total <- readSTRef posRef
            pv <- readSTRef pvRef
            bv <- readSTRef bvRef
            (,)
                <$> VU.unsafeFreeze (VUM.slice 0 total pv)
                <*> VU.unsafeFreeze (VUM.slice 0 total bv)
     in (VU.force pFrozen, VU.force bFrozen)

-- | Sort-merge inner join kernel returning left and right expanded indices.
sortMergeInnerKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
sortMergeInnerKernel leftHashes rightHashes =
    let (lFrozen, rFrozen) = runST $ do
            let (leftSH, leftSI) = sortWithIndices leftHashes
                (rightSH, rightSI) = sortWithIndices rightHashes
                !leftN = VU.length leftHashes
                !rightN = VU.length rightHashes
                initCap = max 1 (min (leftN + rightN) 1_000_000)

            initLv <- VUM.unsafeNew initCap
            initRv <- VUM.unsafeNew initCap
            lvRef <- newSTRef initLv
            rvRef <- newSTRef initRv
            capRef <- newSTRef initCap
            posRef <- newSTRef (0 :: Int)

            let ensureCapacity needed = do
                    cap <- readSTRef capRef
                    when (needed > cap) $ do
                        let newCap = max needed (cap * 2)
                            delta = newCap - cap
                        lv <- readSTRef lvRef
                        rv <- readSTRef rvRef
                        newLv <- VUM.unsafeGrow lv delta
                        newRv <- VUM.unsafeGrow rv delta
                        writeSTRef lvRef newLv
                        writeSTRef rvRef newRv
                        writeSTRef capRef newCap

                fillGroup !li !lEnd !ri !rEnd = do
                    let !lLen = lEnd - li
                        !rLen = rEnd - ri
                        !groupSize = lLen * rLen
                    !p <- readSTRef posRef
                    when (p + groupSize > maxJoinOutputRows) $
                        error $
                            "Join output would exceed "
                                ++ show maxJoinOutputRows
                                ++ " rows (cross-product explosion with group sizes "
                                ++ show lLen
                                ++ " × "
                                ++ show rLen
                                ++ "). Consider filtering or using higher-cardinality join keys."
                    ensureCapacity (p + groupSize)
                    lv <- readSTRef lvRef
                    rv <- readSTRef rvRef
                    let goL !lIdx !pos
                            | lIdx >= lEnd = return ()
                            | otherwise = do
                                let !lOrig = leftSI `VU.unsafeIndex` lIdx
                                goR lOrig ri pos
                                goL (lIdx + 1) (pos + rLen)
                        goR !lOrig !rIdx !pos
                            | rIdx >= rEnd = return ()
                            | otherwise = do
                                VUM.unsafeWrite lv pos lOrig
                                VUM.unsafeWrite rv pos (rightSI `VU.unsafeIndex` rIdx)
                                goR lOrig (rIdx + 1) (pos + 1)
                    goL li p
                    writeSTRef posRef (p + groupSize)

                fill !li !ri
                    | li >= leftN || ri >= rightN = return ()
                    | lh < rh = fill (li + 1) ri
                    | lh > rh = fill li (ri + 1)
                    | otherwise = do
                        let !lEnd = findGroupEnd leftSH lh (li + 1) leftN
                            !rEnd = findGroupEnd rightSH rh (ri + 1) rightN
                        fillGroup li lEnd ri rEnd
                        fill lEnd rEnd
                  where
                    !lh = leftSH `VU.unsafeIndex` li
                    !rh = rightSH `VU.unsafeIndex` ri

            fill 0 0

            !total <- readSTRef posRef
            lv <- readSTRef lvRef
            rv <- readSTRef rvRef
            (,)
                <$> VU.unsafeFreeze (VUM.slice 0 total lv)
                <*> VU.unsafeFreeze (VUM.slice 0 total rv)
     in (VU.force lFrozen, VU.force rFrozen)

-- | Assemble the inner join result DataFrame from expanded index vectors.
assembleInner ::
    S.Set T.Text ->
    DataFrame ->
    DataFrame ->
    VU.Vector Int ->
    VU.Vector Int ->
    DataFrame
assembleInner csSet left right leftIxs rightIxs =
    let !resultLen = VU.length leftIxs
        leftColSet = S.fromList (D.columnNames left)
        rightColNames = D.columnNames right
        nonKeyRightNames = filter (\nm -> not (S.member nm csSet)) rightColNames
        leftColsList = VB.toList (D.columns left)
        !nLeft = length leftColsList
        rightSpecs =
            [ (nm, D.columns right `VB.unsafeIndex` idx)
            | nm <- nonKeyRightNames
            , Just idx <- [M.lookup nm (D.columnIndices right)]
            ]
        !nRight = length rightSpecs
        !totalCols = nLeft + nRight
        (expandedLeftCols, rightMap)
            | shouldParallelize parThreshold resultLen && totalCols >= 2 =
                let tasks =
                        map Left leftColsList
                            ++ map (Right . snd) rightSpecs
                    runTask (Left c) = D.seqAtIndicesStable leftIxs c
                    runTask (Right c) = D.seqAtIndicesStable rightIxs c
                    gathered = parMapWith D.forceColumnSpine runTask tasks
                    (gLeft, gRight) = splitAt nLeft gathered
                 in ( VB.fromList gLeft
                    , M.fromList (zip (map fst rightSpecs) gRight)
                    )
            | otherwise =
                ( VB.map (D.atIndicesStable leftIxs) (D.columns left)
                , M.fromList
                    [(nm, D.atIndicesStable rightIxs c) | (nm, c) <- rightSpecs]
                )

        getExpandedLeft name = do
            idx <- M.lookup name (D.columnIndices left)
            return (expandedLeftCols `VB.unsafeIndex` idx)

        getExpandedRight name = M.lookup name rightMap

        baseDf =
            left
                { columns = expandedLeftCols
                , dataframeDimensions = (resultLen, snd (D.dataframeDimensions left))
                , derivingExpressions = M.empty
                }

        insertIfPresent _ Nothing df = df
        insertIfPresent name (Just c) df = D.insertColumn name c df
     in D.fold
            ( \name df ->
                if S.member name csSet
                    then df
                    else
                        if S.member name leftColSet
                            then
                                insertIfPresent
                                    name
                                    (D.mkMergedColumns <$> getExpandedLeft name <*> getExpandedRight name)
                                    df
                            else
                                insertIfPresent name (getExpandedRight name) df
            )
            rightColNames
            baseDf

-- | Left join on two dataframes, keeping every row from the left dataframe.
leftJoin :: [T.Text] -> DataFrame -> DataFrame -> DataFrame
leftJoin = leftJoinWithCallPoint "leftJoin"

leftJoinWithCallPoint ::
    T.Text -> [T.Text] -> DataFrame -> DataFrame -> DataFrame
leftJoinWithCallPoint callPoint cs left right
    | D.null right || D.nRows right == 0 = left
    | D.null left || D.nRows left == 0 = D.empty
    | otherwise = leftJoinNonEmpty callPoint cs left right

-- The right side is the build side; unmatched right rows get a @-1@ sentinel.
leftJoinNonEmpty :: T.Text -> [T.Text] -> DataFrame -> DataFrame -> DataFrame
leftJoinNonEmpty callPoint cs left right =
    let
        csSet = S.fromList cs
        rightRows = fst (D.dimensions right)

        leftKeyIdxs = validatedKeyColIndices callPoint csSet left
        rightKeyIdxs = validatedKeyColIndices callPoint csSet right
        leftKeyCols = map (D.columns left `VB.unsafeIndex`) leftKeyIdxs
        rightHashes = D.computeRowHashes rightKeyIdxs right

        leftRows = fst (D.dimensions left)
        useParallel =
            shouldParallelizeJoin leftRows rightRows
                || shouldParallelizeSmallBuildProbe leftRows
        (leftIxs, rightIxs)
            | rightRows > joinStrategyThreshold && not useParallel =
                sortMergeLeftKernel
                    (D.computeRowHashes leftKeyIdxs left)
                    rightHashes
            | useParallel =
                parLeftKernelCols leftRows leftKeyCols rightHashes
            | otherwise =
                hashLeftKernel
                    (D.computeRowHashes leftKeyIdxs left)
                    rightHashes
     in
        assembleLeft csSet left right leftIxs rightIxs

-- | Parallel left-join kernel over precomputed probe and build hashes.
parLeftKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parLeftKernel leftHashes rightHashes =
    let !ci = buildCompactIndex rightHashes
     in parLeftProbe (ciProbeTable ci) leftHashes
{-# NOINLINE parLeftKernel #-}

-- | Parallel left-join kernel fusing probe-side hashing into probe chunks.
parLeftKernelCols ::
    Int -> [Column] -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parLeftKernelCols leftRows leftKeyCols rightHashes =
    let !ci = buildCompactIndex rightHashes
     in parLeftProbeCols (ciProbeTable ci) leftRows leftKeyCols
{-# NOINLINE parLeftKernelCols #-}

-- | Hash-based left join kernel with @-1@ marking unmatched right rows.
hashLeftKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
hashLeftKernel leftHashes rightHashes = runST $ do
    let ci = buildCompactIndex rightHashes
        ciIxs = ciSortedIndices ci
        !leftN = VU.length leftHashes
        !rightN = VU.length rightHashes
        initCap = max 1 (min (leftN + rightN) 1_000_000)

    initLv <- VUM.unsafeNew initCap
    initRv <- VUM.unsafeNew initCap
    lvRef <- newSTRef initLv
    rvRef <- newSTRef initRv
    capRef <- newSTRef initCap
    posRef <- newSTRef (0 :: Int)

    let ensureCapacity needed = do
            cap <- readSTRef capRef
            when (needed > cap) $ do
                let newCap = max needed (cap * 2)
                    delta = newCap - cap
                lv <- readSTRef lvRef
                rv <- readSTRef rvRef
                newLv <- VUM.unsafeGrow lv delta
                newRv <- VUM.unsafeGrow rv delta
                writeSTRef lvRef newLv
                writeSTRef rvRef newRv
                writeSTRef capRef newCap

        go !i
            | i >= leftN = return ()
            | otherwise = do
                let !h = leftHashes `VU.unsafeIndex` i
                    (!start, !len) = ciLookup ci h
                !p <- readSTRef posRef
                if start < 0
                    then do
                        ensureCapacity (p + 1)
                        lv <- readSTRef lvRef
                        rv <- readSTRef rvRef
                        VUM.unsafeWrite lv p i
                        VUM.unsafeWrite rv p (-1)
                        writeSTRef posRef (p + 1)
                    else do
                        ensureCapacity (p + len)
                        lv <- readSTRef lvRef
                        rv <- readSTRef rvRef
                        fillBuild i start len p 0 lv rv
                        writeSTRef posRef (p + len)
                go (i + 1)
        fillBuild !leftIdx !start !len !p !j !lv !rv
            | j >= len = return ()
            | otherwise = do
                VUM.unsafeWrite lv (p + j) leftIdx
                VUM.unsafeWrite rv (p + j) (ciIxs `VU.unsafeIndex` (start + j))
                fillBuild leftIdx start len p (j + 1) lv rv
    go 0

    !total <- readSTRef posRef
    lv <- readSTRef lvRef
    rv <- readSTRef rvRef
    (,)
        <$> VU.unsafeFreeze (VUM.slice 0 total lv)
        <*> VU.unsafeFreeze (VUM.slice 0 total rv)

-- | Sort-merge left join kernel with a @-1@ sentinel for unmatched rows.
sortMergeLeftKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
sortMergeLeftKernel leftHashes rightHashes = runST $ do
    let (leftSH, leftSI) = sortWithIndices leftHashes
        (rightSH, rightSI) = sortWithIndices rightHashes
        !leftN = VU.length leftHashes
        !rightN = VU.length rightHashes
        initCap = max 1 (min (leftN + rightN) 1_000_000)

    initLv <- VUM.unsafeNew initCap
    initRv <- VUM.unsafeNew initCap
    lvRef <- newSTRef initLv
    rvRef <- newSTRef initRv
    capRef <- newSTRef initCap
    posRef <- newSTRef (0 :: Int)

    let ensureCapacity needed = do
            cap <- readSTRef capRef
            when (needed > cap) $ do
                let newCap = max needed (cap * 2)
                    delta = newCap - cap
                lv <- readSTRef lvRef
                rv <- readSTRef rvRef
                newLv <- VUM.unsafeGrow lv delta
                newRv <- VUM.unsafeGrow rv delta
                writeSTRef lvRef newLv
                writeSTRef rvRef newRv
                writeSTRef capRef newCap

        fillGroup !li !lEnd !ri !rEnd = do
            let !lLen = lEnd - li
                !rLen = rEnd - ri
                !groupSize = lLen * rLen
            !p <- readSTRef posRef
            ensureCapacity (p + groupSize)
            lv <- readSTRef lvRef
            rv <- readSTRef rvRef
            let goL !lIdx !pos
                    | lIdx >= lEnd = return ()
                    | otherwise = do
                        let !lOrig = leftSI `VU.unsafeIndex` lIdx
                        goR lOrig ri pos
                        goL (lIdx + 1) (pos + rLen)
                goR !lOrig !rIdx !pos
                    | rIdx >= rEnd = return ()
                    | otherwise = do
                        VUM.unsafeWrite lv pos lOrig
                        VUM.unsafeWrite rv pos (rightSI `VU.unsafeIndex` rIdx)
                        goR lOrig (rIdx + 1) (pos + 1)
            goL li p
            writeSTRef posRef (p + groupSize)

        fill !li !ri
            | li >= leftN = return ()
            | ri >= rightN = fillRemainingLeft li
            | lh < rh = do
                !p <- readSTRef posRef
                ensureCapacity (p + 1)
                lv <- readSTRef lvRef
                rv <- readSTRef rvRef
                VUM.unsafeWrite lv p (leftSI `VU.unsafeIndex` li)
                VUM.unsafeWrite rv p (-1)
                writeSTRef posRef (p + 1)
                fill (li + 1) ri
            | lh > rh = fill li (ri + 1)
            | otherwise = do
                let !lEnd = findGroupEnd leftSH lh (li + 1) leftN
                    !rEnd = findGroupEnd rightSH rh (ri + 1) rightN
                fillGroup li lEnd ri rEnd
                fill lEnd rEnd
          where
            !lh = leftSH `VU.unsafeIndex` li
            !rh = rightSH `VU.unsafeIndex` ri

        fillRemainingLeft !i = do
            let !remaining = leftN - i
            when (remaining > 0) $ do
                !p <- readSTRef posRef
                ensureCapacity (p + remaining)
                lv <- readSTRef lvRef
                rv <- readSTRef rvRef
                let go !j
                        | j >= remaining = return ()
                        | otherwise = do
                            VUM.unsafeWrite lv (p + j) (leftSI `VU.unsafeIndex` (i + j))
                            VUM.unsafeWrite rv (p + j) (-1)
                            go (j + 1)
                go 0
                writeSTRef posRef (p + remaining)

    fill 0 0

    !total <- readSTRef posRef
    lv <- readSTRef lvRef
    rv <- readSTRef rvRef
    (,)
        <$> VU.unsafeFreeze (VUM.slice 0 total lv)
        <*> VU.unsafeFreeze (VUM.slice 0 total rv)

-- | Assemble the result DataFrame for a left join.
assembleLeft ::
    S.Set T.Text ->
    DataFrame ->
    DataFrame ->
    VU.Vector Int ->
    VU.Vector Int ->
    DataFrame
assembleLeft csSet left right leftIxs rightIxs =
    let !resultLen = VU.length leftIxs
        leftColSet = S.fromList (D.columnNames left)
        rightColNames = D.columnNames right
        nonKeyRightNames = filter (\nm -> not (S.member nm csSet)) rightColNames
        rightSpecs =
            [ (nm, D.columns right `VB.unsafeIndex` idx)
            | nm <- nonKeyRightNames
            , Just idx <- [M.lookup nm (D.columnIndices right)]
            ]
        !leftRows = fst (D.dataframeDimensions left)
        !leftIdentity = isIdentityPerm leftRows leftIxs
        leftColsList = VB.toList (D.columns left)
        !nRight = length rightSpecs
        !totalCols = (if leftIdentity then 0 else length leftColsList) + nRight
        (expandedLeftCols, rightMap)
            | shouldParallelize parThreshold resultLen && totalCols >= 1 =
                let !rightBm = D.parBitmapNonNeg rightIxs
                    tasks =
                        (if leftIdentity then [] else map Left leftColsList)
                            ++ map (Right . snd) rightSpecs
                    runTask (Left c) = D.seqAtIndicesStable leftIxs c
                    runTask (Right c) =
                        D.seqGatherWithSentinelWithBm rightBm rightIxs c
                    gathered = parMapWith D.forceColumnSpine runTask tasks
                    (gLeft, gRight) =
                        if leftIdentity
                            then ([], gathered)
                            else splitAt (length leftColsList) gathered
                    leftVec
                        | leftIdentity = D.columns left
                        | otherwise = VB.fromList gLeft
                 in ( leftVec
                    , M.fromList (zip (map fst rightSpecs) gRight)
                    )
            | otherwise =
                ( if leftIdentity
                    then D.columns left
                    else VB.map (D.atIndicesStable leftIxs) (D.columns left)
                , M.fromList
                    [ (nm, D.gatherWithSentinel rightIxs c)
                    | (nm, c) <- rightSpecs
                    ]
                )

        getExpandedLeft name = do
            idx <- M.lookup name (D.columnIndices left)
            return (expandedLeftCols `VB.unsafeIndex` idx)

        getExpandedRight name = M.lookup name rightMap

        baseDf =
            left
                { columns = expandedLeftCols
                , dataframeDimensions = (resultLen, snd (D.dataframeDimensions left))
                , derivingExpressions = M.empty
                }

        insertIfPresent _ Nothing df = df
        insertIfPresent name (Just c) df = D.insertColumn name c df
     in D.fold
            ( \name df ->
                if S.member name csSet
                    then df
                    else
                        if S.member name leftColSet
                            then
                                insertIfPresent
                                    name
                                    (D.mkMergedColumns <$> getExpandedLeft name <*> getExpandedRight name)
                                    df
                            else insertIfPresent name (getExpandedRight name) df
            )
            rightColNames
            baseDf

-- | Right join on two dataframes, keeping every row from the right dataframe.
rightJoin ::
    [T.Text] -> DataFrame -> DataFrame -> DataFrame
rightJoin cs left right = leftJoinWithCallPoint "rightJoin" cs right left

-- | O(1)-reject, parallel-verified check whether @ixs == [0 .. n - 1]@.
isIdentityPerm :: Int -> VU.Vector Int -> Bool
isIdentityPerm !n ixs
    | VU.length ixs /= n = False
    | n == 0 = True
    | VU.unsafeIndex ixs 0 /= 0 || VU.unsafeIndex ixs (n - 1) /= n - 1 = False
    | not (shouldParallelize parThreshold n) = checkSlice 0 n
    | otherwise =
        and (parChunksWith rwhnfUnit (chunksFor parThreshold n) checkSlice)
  where
    checkSlice !lo !hi = go lo
      where
        go !i
            | i >= hi = True
            | VU.unsafeIndex ixs i == i = go (i + 1)
            | otherwise = False

fullOuterJoin ::
    [T.Text] -> DataFrame -> DataFrame -> DataFrame
fullOuterJoin cs left right
    | D.null right || D.nRows right == 0 = left
    | D.null left || D.nRows left == 0 = right
    | otherwise = fullOuterJoinNonEmpty cs left right

fullOuterJoinNonEmpty :: [T.Text] -> DataFrame -> DataFrame -> DataFrame
fullOuterJoinNonEmpty cs left right =
    let
        csSet = S.fromList cs
        leftRows = fst (D.dimensions left)
        rightRows = fst (D.dimensions right)

        leftKeyIdxs = validatedKeyColIndices "fullOuterJoin" csSet left
        rightKeyIdxs = validatedKeyColIndices "fullOuterJoin" csSet right
        leftHashes = D.computeRowHashes leftKeyIdxs left
        rightHashes = D.computeRowHashes rightKeyIdxs right

        (leftIxs, rightIxs)
            | max leftRows rightRows > joinStrategyThreshold =
                sortMergeFullOuterKernel leftHashes rightHashes
            | otherwise =
                hashFullOuterKernel leftHashes rightHashes
     in
        assembleFullOuter csSet left right leftIxs rightIxs

-- | Hash-based full outer join kernel with @-1@ sentinels.
hashFullOuterKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
hashFullOuterKernel leftHashes rightHashes = runST $ do
    let leftCI = buildCompactIndex leftHashes
        rightCI = buildCompactIndex rightHashes
        leftSI = ciSortedIndices leftCI
        rightSI = ciSortedIndices rightCI
        leftKeys = ciKeys leftCI
        leftRuns = ciRuns leftCI
        rightKeys = ciKeys rightCI
        rightRuns = ciRuns rightCI
        !leftCap = VU.length leftRuns
        !rightCap = VU.length rightRuns

    let countLeft !slot !acc
            | slot >= leftCap = acc
            | otherwise =
                let !lw = leftRuns `VU.unsafeIndex` slot
                 in if lw < 0
                        then countLeft (slot + 1) acc
                        else
                            let !h = leftKeys `VU.unsafeIndex` slot
                                !ll = ciRunLen lw
                                (!rs, !rl) = ciLookup rightCI h
                             in countLeft (slot + 1) (acc + if rs < 0 then ll else ll * rl)
        countRightOnly !slot !acc
            | slot >= rightCap = acc
            | otherwise =
                let !rw = rightRuns `VU.unsafeIndex` slot
                 in if rw < 0
                        then countRightOnly (slot + 1) acc
                        else
                            let !h = rightKeys `VU.unsafeIndex` slot
                                !rl = ciRunLen rw
                                (!ls, _) = ciLookup leftCI h
                             in countRightOnly (slot + 1) (acc + if ls < 0 then rl else 0)
        !leftPlusMatched = countLeft 0 0
        !rightOnlyCount = countRightOnly 0 0
        !totalCount = leftPlusMatched + rightOnlyCount

    lv <- VUM.unsafeNew totalCount
    rv <- VUM.unsafeNew totalCount
    posRef <- newSTRef (0 :: Int)

    let fillLeft !slot
            | slot >= leftCap = return ()
            | otherwise = do
                let !lw = leftRuns `VU.unsafeIndex` slot
                if lw < 0
                    then fillLeft (slot + 1)
                    else do
                        let !h = leftKeys `VU.unsafeIndex` slot
                            !lStart = ciRunStart lw
                            !lLen = ciRunLen lw
                            (!rStart, !rLen) = ciLookup rightCI h
                        !p <- readSTRef posRef
                        if rStart < 0
                            then do
                                let goL !j !q
                                        | j >= lLen = return ()
                                        | otherwise = do
                                            VUM.unsafeWrite lv q (leftSI `VU.unsafeIndex` (lStart + j))
                                            VUM.unsafeWrite rv q (-1)
                                            goL (j + 1) (q + 1)
                                goL 0 p
                                writeSTRef posRef (p + lLen)
                            else do
                                fillCrossProduct
                                    leftSI
                                    rightSI
                                    lStart
                                    (lStart + lLen)
                                    rStart
                                    (rStart + rLen)
                                    lv
                                    rv
                                    p
                                writeSTRef posRef (p + lLen * rLen)
                        fillLeft (slot + 1)
    fillLeft 0

    let fillRightOnly !slot
            | slot >= rightCap = return ()
            | otherwise = do
                let !rw = rightRuns `VU.unsafeIndex` slot
                if rw < 0
                    then fillRightOnly (slot + 1)
                    else do
                        let !h = rightKeys `VU.unsafeIndex` slot
                            !rStart = ciRunStart rw
                            !rLen = ciRunLen rw
                            (!ls, _) = ciLookup leftCI h
                        if ls >= 0
                            then fillRightOnly (slot + 1)
                            else do
                                !p <- readSTRef posRef
                                let goR !j !q
                                        | j >= rLen = return ()
                                        | otherwise = do
                                            VUM.unsafeWrite lv q (-1)
                                            VUM.unsafeWrite rv q (rightSI `VU.unsafeIndex` (rStart + j))
                                            goR (j + 1) (q + 1)
                                goR 0 p
                                writeSTRef posRef (p + rLen)
                                fillRightOnly (slot + 1)
    fillRightOnly 0

    (,) <$> VU.unsafeFreeze lv <*> VU.unsafeFreeze rv

-- | Sort-merge full outer join kernel with @-1@ sentinels.
sortMergeFullOuterKernel ::
    VU.Vector Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
sortMergeFullOuterKernel leftHashes rightHashes = runST $ do
    let (leftSH, leftSI) = sortWithIndices leftHashes
        (rightSH, rightSI) = sortWithIndices rightHashes
        !leftN = VU.length leftHashes
        !rightN = VU.length rightHashes

    let countLoop !li !ri !c
            | li >= leftN && ri >= rightN = c
            | li >= leftN = c + (rightN - ri)
            | ri >= rightN = c + (leftN - li)
            | lh < rh = countLoop (li + 1) ri (c + 1)
            | lh > rh = countLoop li (ri + 1) (c + 1)
            | otherwise =
                let !lEnd = findGroupEnd leftSH lh (li + 1) leftN
                    !rEnd = findGroupEnd rightSH rh (ri + 1) rightN
                 in countLoop lEnd rEnd (c + (lEnd - li) * (rEnd - ri))
          where
            !lh = leftSH `VU.unsafeIndex` li
            !rh = rightSH `VU.unsafeIndex` ri
        !totalRows = countLoop 0 0 0

    lv <- VUM.unsafeNew totalRows
    rv <- VUM.unsafeNew totalRows

    let fill !li !ri !pos
            | li >= leftN && ri >= rightN = return ()
            | li >= leftN = fillRemainingRight ri pos
            | ri >= rightN = fillRemainingLeft li pos
            | lh < rh = do
                VUM.unsafeWrite lv pos (leftSI `VU.unsafeIndex` li)
                VUM.unsafeWrite rv pos (-1)
                fill (li + 1) ri (pos + 1)
            | lh > rh = do
                VUM.unsafeWrite lv pos (-1)
                VUM.unsafeWrite rv pos (rightSI `VU.unsafeIndex` ri)
                fill li (ri + 1) (pos + 1)
            | otherwise = do
                let !lEnd = findGroupEnd leftSH lh (li + 1) leftN
                    !rEnd = findGroupEnd rightSH rh (ri + 1) rightN
                    !groupSize = (lEnd - li) * (rEnd - ri)
                fillCrossProduct leftSI rightSI li lEnd ri rEnd lv rv pos
                fill lEnd rEnd (pos + groupSize)
          where
            !lh = leftSH `VU.unsafeIndex` li
            !rh = rightSH `VU.unsafeIndex` ri

        fillRemainingLeft !i !pos
            | i >= leftN = return ()
            | otherwise = do
                VUM.unsafeWrite lv pos (leftSI `VU.unsafeIndex` i)
                VUM.unsafeWrite rv pos (-1)
                fillRemainingLeft (i + 1) (pos + 1)

        fillRemainingRight !i !pos
            | i >= rightN = return ()
            | otherwise = do
                VUM.unsafeWrite lv pos (-1)
                VUM.unsafeWrite rv pos (rightSI `VU.unsafeIndex` i)
                fillRemainingRight (i + 1) (pos + 1)

    fill 0 0 0
    (,) <$> VU.unsafeFreeze lv <*> VU.unsafeFreeze rv

-- | Assemble the result DataFrame for a full outer join.
assembleFullOuter ::
    S.Set T.Text ->
    DataFrame ->
    DataFrame ->
    VU.Vector Int ->
    VU.Vector Int ->
    DataFrame
assembleFullOuter csSet left right leftIxs rightIxs =
    let !resultLen = VU.length leftIxs
        leftColSet = S.fromList (D.columnNames left)
        rightColNames = D.columnNames right

        expandedLeftCols = VB.map (D.gatherWithSentinel leftIxs) (D.columns left)
        expandedRightCols = VB.map (D.gatherWithSentinel rightIxs) (D.columns right)

        getExpandedLeft name = do
            idx <- M.lookup name (D.columnIndices left)
            return (expandedLeftCols `VB.unsafeIndex` idx)

        getExpandedRight name = do
            idx <- M.lookup name (D.columnIndices right)
            return (expandedRightCols `VB.unsafeIndex` idx)

        baseDf =
            left
                { columns = expandedLeftCols
                , dataframeDimensions = (resultLen, snd (D.dataframeDimensions left))
                , derivingExpressions = M.empty
                }

        insertIfPresent _ Nothing df = df
        insertIfPresent name (Just c) df = D.insertColumn name c df

        coalesceKeyColumn :: Column -> Column -> Column
        coalesceKeyColumn l r
            | D.isPackedText l || D.isPackedText r =
                coalesceKeyColumn (D.materializePacked l) (D.materializePacked r)
        coalesceKeyColumn
            (BoxedColumn lBm (lCol :: VB.Vector a))
            (BoxedColumn rBm (rCol :: VB.Vector b)) =
                case testEquality (typeRep @a) (typeRep @b) of
                    Just Refl ->
                        let asMaybe bm =
                                VB.imap
                                    ( \i v -> case bm of
                                        Just bm' -> if bitmapTestBit bm' i then Just v else Nothing
                                        Nothing -> Just v
                                    )
                            lMaybe = asMaybe lBm lCol
                            rMaybe = asMaybe rBm rCol
                         in D.fromVector $
                                VB.zipWith
                                    ( \l r ->
                                        fromMaybe (error "fullOuterJoin: null on both sides of key column") (l <|> r)
                                    )
                                    lMaybe
                                    rMaybe
                    Nothing -> error "Cannot join columns of different types"
        coalesceKeyColumn
            (UnboxedColumn lBm (lCol :: VU.Vector a))
            (UnboxedColumn rBm (rCol :: VU.Vector b)) =
                case testEquality (typeRep @a) (typeRep @b) of
                    Just Refl ->
                        let validAt bm i = case bm of
                                Just bm' -> bitmapTestBit bm' i
                                Nothing -> True
                            dat = VU.generate resultLen $ \i ->
                                if validAt lBm i
                                    then VU.unsafeIndex lCol i
                                    else VU.unsafeIndex rCol i
                         in D.fromUnboxedVector dat
                    Nothing -> error "Cannot join columns of different types"
        coalesceKeyColumn lc rc =
            error $
                "fullOuterJoin: key columns have mismatched storage representations "
                    <> "(one boxed, one unboxed): "
                    <> columnTypeString lc
                    <> " vs "
                    <> columnTypeString rc
     in D.fold
            ( \name df ->
                if S.member name csSet
                    then case (getExpandedLeft name, getExpandedRight name) of
                        (Just lc, Just rc) -> D.insertColumn name (coalesceKeyColumn lc rc) df
                        _ -> df
                    else
                        if S.member name leftColSet
                            then
                                insertIfPresent
                                    name
                                    (D.mkMergedColumns <$> getExpandedLeft name <*> getExpandedRight name)
                                    df
                            else insertIfPresent name (getExpandedRight name) df
            )
            rightColNames
            baseDf
