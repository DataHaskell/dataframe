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
import Data.Bits (popCount, unsafeShiftL, unsafeShiftR, (.&.), (.|.))
import Data.Int (Int32)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe, isNothing)
import Data.STRef (newSTRef, readSTRef, writeSTRef)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (..))
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import DataFrame.Errors (
    DataFrameException (ColumnsNotFoundException),
 )
import qualified DataFrame.Internal.Algorithms.Sort as VA
import DataFrame.Internal.Algorithms.Sort.Radix.Parallel (
    parSortThreshold,
 )
import DataFrame.Internal.Column as D (
    Column (..),
    atIndicesStable,
    atIndicesStableSeq,
    columnTypeString,
    columnWorkingSetBytes,
    ensureNullable,
    forceColumn,
    fromVector,
    gatherWithSentinel,
    gatherWithSentinelVm,
    isMonotonicSample,
    l3WorkingSetBudget,
    parValidityNonNeg,
    toVector,
    zipTheseColumns,
 )
import DataFrame.Internal.Column.Logical (LogicalType (..), logicalTypeRep)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    parChunksWith,
    parIndicesWith,
    parMapWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.DataFrame as D
import DataFrame.Operations.Aggregation as D
import DataFrame.Operations.Core as D
import DataFrame.Operations.Join.Parallel (
    ProbeTable (..),
    SegTable (..),
    parInnerProbe,
    parInnerProbeCols,
    parLeftProbe,
    parLeftProbeCols,
    segHashProd,
    segIdFor,
    segLookupRun,
    shouldParallelizeJoin,
    shouldParallelizeSmallBuildProbe,
 )
import GHC.Conc (pseq)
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

-- | Maps hash values to contiguous slices of original 'Int32' row indices
data CompactIndex = CompactIndex
    { ciSegs :: !(VB.Vector SegTable)
    , ciSegBits :: {-# UNPACK #-} !Int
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

-- | Look up a hash, returning @(segRows, start, len)@ with @start = -1@ on a
ciLookup :: CompactIndex -> Int -> (VU.Vector Int32, Int, Int)
ciLookup (CompactIndex segs segBits) !h =
    let !u = segHashProd h
        !s = segIdFor segBits u
        !seg = VB.unsafeIndex segs s
        !w = segLookupRun seg h u
     in if w < 0
            then (VU.empty, -1, 0)
            else (stRows seg, ciRunStart w, ciRunLen w)
{-# INLINE ciLookup #-}

-- | Smallest power of two strictly greater than @n@, at least 2.
nextPow2Above :: Int -> Int
nextPow2Above n = go 2
  where
    go !p
        | p > n = p
        | otherwise = go (p * 2)

-- | Force all unboxed backing vectors of a 'SegTable' inside its worker spark.
forceSegTable :: SegTable -> ()
forceSegTable (SegTable k r rows _ _) = k `pseq` r `pseq` rows `pseq` ()

-- | Per-chunk radix-scattered @(hash, rowIdx :: Int32)@ buckets for 256
data BuildBucket = BuildBucket
    { bbOffs :: !(VU.Vector Int)
    , bbHashes :: !(VU.Vector Int)
    , bbRows :: !(VU.Vector Int32)
    }

forceBuildBucket :: BuildBucket -> ()
forceBuildBucket (BuildBucket o h r) = o `pseq` h `pseq` r `pseq` ()

-- | Build a segmented compact index from row hashes:

--   * For large builds (@n >= parSortThreshold@ on multi-core): 1-pass parallel
-- radix scatter into 256 segments + per-segment L2 sort & table build (zero

--   * For small builds: single-segment in-place L2 sort & table build.
buildCompactIndex :: VU.Vector Int -> CompactIndex
buildCompactIndex hashes
    | VU.length hashes > 0x7FFF_FFFF =
        error
            "buildCompactIndex: build side exceeds 2^31 rows (packed run fields are 32-bit)"
buildCompactIndex hashes =
    let !n = VU.length hashes
     in if n >= parSortThreshold && capabilities > 1
            then
                let !segBits = 8
                    !nSegs = 256
                    buckets =
                        parChunksWith
                            forceBuildBucket
                            (chunksFor parThreshold n)
                            (radixScatterBuild segBits hashes)
                    segs =
                        parIndicesWith
                            forceSegTable
                            nSegs
                            (buildSegFromBuckets segBits buckets)
                 in CompactIndex (VB.fromListN nSegs segs) segBits
            else
                let !seg = buildSingleSegTable hashes
                 in CompactIndex (VB.singleton seg) 0

-- | Scatter @[lo, hi)@ of @hashes@ into @2^segBits@ buckets storing @(hash
radixScatterBuild :: Int -> VU.Vector Int -> Int -> Int -> BuildBucket
radixScatterBuild !segBits hashes !lo !hi = runST $ do
    let !nSegs = 1 `unsafeShiftL` segBits
        !len = hi - lo
    hist <- VUM.replicate nSegs (0 :: Int)
    let countLoop !i
            | i >= hi = pure ()
            | otherwise = do
                let !s = segIdFor segBits (segHashProd (VU.unsafeIndex hashes i))
                c <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s (c + 1)
                countLoop (i + 1)
    countLoop lo
    bOffs <- VUM.unsafeNew (nSegs + 1)
    let prefix !s !acc
            | s >= nSegs = VUM.unsafeWrite bOffs nSegs acc
            | otherwise = do
                VUM.unsafeWrite bOffs s acc
                c <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s acc
                prefix (s + 1) (acc + c)
    prefix 0 0
    mH <- VUM.unsafeNew len
    mR <- VUM.unsafeNew len
    let scatterLoop !i
            | i >= hi = pure ()
            | otherwise = do
                let !h = VU.unsafeIndex hashes i
                    !s = segIdFor segBits (segHashProd h)
                p <- VUM.unsafeRead hist s
                VUM.unsafeWrite hist s (p + 1)
                VUM.unsafeWrite mH p h
                VUM.unsafeWrite mR p (fromIntegral i :: Int32)
                scatterLoop (i + 1)
    scatterLoop lo
    BuildBucket
        <$> VU.unsafeFreeze bOffs
        <*> VU.unsafeFreeze mH
        <*> VU.unsafeFreeze mR

-- | Assemble, L2-sort, and index one self-contained segment from all worker
buildSegFromBuckets :: Int -> [BuildBucket] -> Int -> SegTable
buildSegFromBuckets !segBits buckets !s = runST $ do
    let !m =
            sum
                [ VU.unsafeIndex (bbOffs b) (s + 1) - VU.unsafeIndex (bbOffs b) s
                | b <- buckets
                ]
    if m == 0
        then
            pure
                (SegTable (VU.replicate 2 0) (VU.replicate 2 (-1)) VU.empty 1 (63 - segBits))
        else do
            pairs <- VUM.unsafeNew m
            let copyAll [] !_ = pure ()
                copyAll (BuildBucket bo bh br : rest) !dst0 = do
                    let !loB = VU.unsafeIndex bo s
                        !hiB = VU.unsafeIndex bo (s + 1)
                        copyOne !src !dst
                            | src >= hiB = copyAll rest dst
                            | otherwise = do
                                VUM.unsafeWrite
                                    pairs
                                    dst
                                    (VU.unsafeIndex bh src, VU.unsafeIndex br src)
                                copyOne (src + 1) (dst + 1)
                    copyOne loB dst0
            copyAll buckets 0
            buildSegFromMutablePairs segBits m pairs

-- | Single-segment build for small build tables (@n < parSortThreshold@).
buildSingleSegTable :: VU.Vector Int -> SegTable
buildSingleSegTable hashes = runST $ do
    let !n = VU.length hashes
    if n == 0
        then pure (SegTable (VU.replicate 2 0) (VU.replicate 2 (-1)) VU.empty 1 63)
        else do
            pairs <- VUM.unsafeNew n
            let fill !i
                    | i >= n = pure ()
                    | otherwise = do
                        VUM.unsafeWrite pairs i (VU.unsafeIndex hashes i, fromIntegral i :: Int32)
                        fill (i + 1)
            fill 0
            buildSegFromMutablePairs 0 n pairs

-- | Sort @(hash, rowIdx :: Int32)@ pairs in-place in L2 and populate a
buildSegFromMutablePairs ::
    Int -> Int -> VUM.MVector s (Int, Int32) -> ST s SegTable
buildSegFromMutablePairs !segBits !m pairs = do
    VA.sortBy (\(a, _) (b, _) -> compare a b) pairs
    frozenPairs <- VU.unsafeFreeze pairs
    let (!sortedH, !sortedR) = VU.unzip frozenPairs
        !segCap = nextPow2Above (2 * m)
        !segMask = segCap - 1
        !localBits = popCount segMask
        !segShift = max 0 (64 - segBits - localBits)
    mKeys <- VUM.unsafeNew segCap
    mRuns <- VUM.replicate segCap (-1)
    let insertRuns !i
            | i >= m = pure ()
            | otherwise = do
                let !h = VU.unsafeIndex sortedH i
                    !end = findGroupEnd sortedH h (i + 1) m
                    !slot0 = fromIntegral (segHashProd h `unsafeShiftR` segShift) .&. segMask
                probe h (ciPackRun i (end - i)) slot0
                insertRuns end
        probe !h !w !slot = do
            cur <- VUM.unsafeRead mRuns slot
            if cur < 0
                then do
                    VUM.unsafeWrite mKeys slot h
                    VUM.unsafeWrite mRuns slot w
                else probe h w ((slot + 1) .&. segMask)
    insertRuns 0
    SegTable
        <$> VU.unsafeFreeze mKeys
        <*> VU.unsafeFreeze mRuns
        <*> pure sortedR
        <*> pure segMask
        <*> pure segShift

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
        { ptSegs = ciSegs ci
        , ptSegBits = ciSegBits ci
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
    let (pFrozen, bFrozen) = runST $ do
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
                            (!segRows, !start, !len) = ciLookup ci h
                        if start < 0
                            then go (i + 1)
                            else do
                                !p <- readSTRef posRef
                                ensureCapacity (p + len)
                                pv <- readSTRef pvRef
                                bv <- readSTRef bvRef
                                fillBuild segRows i start len p 0 pv bv
                                writeSTRef posRef (p + len)
                                go (i + 1)
                fillBuild !segRows !probeIdx !start !len !p !j !pv !bv
                    | j >= len = return ()
                    | otherwise = do
                        VUM.unsafeWrite pv (p + j) probeIdx
                        VUM.unsafeWrite bv (p + j) (fromIntegral (segRows `VU.unsafeIndex` (start + j)))
                        fillBuild segRows probeIdx start len p (j + 1) pv bv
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
                            (!segRows, !start, !len) = ciLookup ci h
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
                                fillBuild segRows i start len p 0 pv bv
                                writeSTRef posRef (p + len)
                                go (i + 1)
                fillBuild !segRows !probeIdx !start !len !p !j !pv !bv
                    | j >= len = return ()
                    | otherwise = do
                        VUM.unsafeWrite pv (p + j) probeIdx
                        VUM.unsafeWrite bv (p + j) (fromIntegral (segRows `VU.unsafeIndex` (start + j)))
                        fillBuild segRows probeIdx start len p (j + 1) pv bv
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
        !leftRows = fst (D.dataframeDimensions left)
        !rightRows = fst (D.dataframeDimensions right)
        !leftIdentity = isIdentityPerm leftRows leftIxs
        !rightIdentity = isIdentityPerm rightRows rightIxs
        rightSpecs =
            [ (nm, D.columns right `VB.unsafeIndex` idx)
            | nm <- nonKeyRightNames
            , Just idx <- [M.lookup nm (D.columnIndices right)]
            ]
        !parRows = shouldParallelize parThreshold resultLen
        !leftMono = D.isMonotonicSample leftIxs
        !rightMono = D.isMonotonicSample rightIxs
        -- L3 working-set rule: monotonic probe columns and L3-resident build
        isBatchLeft c = leftMono || D.columnWorkingSetBytes c <= D.l3WorkingSetBudget
        isBatchRight c = rightMono || D.columnWorkingSetBytes c <= D.l3WorkingSetBudget
        leftColsList = VB.toList (D.columns left)
        (expandedLeftCols, rightMap)
            | not parRows =
                ( if leftIdentity
                    then D.columns left
                    else VB.map (D.atIndicesStableSeq leftIxs) (D.columns left)
                , M.fromList
                    [ (nm, if rightIdentity then c else D.atIndicesStableSeq rightIxs c)
                    | (nm, c) <- rightSpecs
                    ]
                )
            | otherwise =
                let leftIndexed = if leftIdentity then [] else zip [(0 :: Int) ..] leftColsList
                    rightIndexed = if rightIdentity then [] else zip [(0 :: Int) ..] (map snd rightSpecs)
                    (lBatch, lHeavy) = L.partition (isBatchLeft . snd) leftIndexed
                    (rBatch, rHeavy) = L.partition (isBatchRight . snd) rightIndexed
                    batchTasks =
                        map (\(i, c) -> Left (i, c)) lBatch
                            ++ map (\(i, c) -> Right (i, c)) rBatch
                    runBatchTask (Left (i, c)) = Left (i, D.atIndicesStableSeq leftIxs c)
                    runBatchTask (Right (i, c)) = Right (i, D.atIndicesStableSeq rightIxs c)
                    forceTagged (Left (_, c)) = D.forceColumn c
                    forceTagged (Right (_, c)) = D.forceColumn c
                    batchDone = case batchTasks of
                        [] -> []
                        [Left (i, c)] -> [Left (i, D.atIndicesStable leftIxs c)]
                        [Right (i, c)] -> [Right (i, D.atIndicesStable rightIxs c)]
                        _ -> parMapWith forceTagged runBatchTask batchTasks
                    lBatchDone = [(i, c) | Left (i, c) <- batchDone]
                    rBatchDone = [(i, c) | Right (i, c) <- batchDone]
                    gatherOneByOne _ [] = []
                    gatherOneByOne ixs ((i, c) : rest) =
                        let !c' = D.atIndicesStable ixs c
                         in D.forceColumn c' `pseq`
                                let rest' = gatherOneByOne ixs rest
                                 in rest' `pseq` ((i, c') : rest')
                    lHeavyDone = gatherOneByOne leftIxs lHeavy
                    rHeavyDone = gatherOneByOne rightIxs rHeavy
                    finalLeft =
                        if leftIdentity
                            then D.columns left
                            else VB.fromList (map snd (L.sortOn fst (lBatchDone ++ lHeavyDone)))
                    finalRightList =
                        if rightIdentity
                            then map snd rightSpecs
                            else map snd (L.sortOn fst (rBatchDone ++ rHeavyDone))
                 in (finalLeft, M.fromList (zip (map fst rightSpecs) finalRightList))

        getExpandedLeft name = do
            idx <- M.lookup name (D.columnIndices left)
            return (expandedLeftCols `VB.unsafeIndex` idx)

        getExpandedRight name = M.lookup name rightMap

        baseDf =
            left
                { columns = expandedLeftCols
                , dataframeDimensions = (resultLen, snd (D.dataframeDimensions left))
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
                                    (D.zipTheseColumns <$> getExpandedLeft name <*> getExpandedRight name)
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
                    (!segRows, !start, !len) = ciLookup ci h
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
                        fillBuild segRows i start len p 0 lv rv
                        writeSTRef posRef (p + len)
                go (i + 1)
        fillBuild !segRows !leftIdx !start !len !p !j !lv !rv
            | j >= len = return ()
            | otherwise = do
                VUM.unsafeWrite lv (p + j) leftIdx
                VUM.unsafeWrite rv (p + j) (fromIntegral (segRows `VU.unsafeIndex` (start + j)))
                fillBuild segRows leftIdx start len p (j + 1) lv rv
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

-- | Assemble the result DataFrame for a left join. Computes the sentinel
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
        !nRight = length rightSpecs
        !parRows = shouldParallelize parThreshold resultLen
        !leftMono = D.isMonotonicSample leftIxs
        !rightMono = D.isMonotonicSample rightIxs
        !rightVm =
            if nRight == 0
                then D.parValidityNonNeg VU.empty
                else D.parValidityNonNeg rightIxs
        isBatchLeft c = leftMono || D.columnWorkingSetBytes c <= D.l3WorkingSetBudget
        isBatchRight c = rightMono || D.columnWorkingSetBytes c <= D.l3WorkingSetBudget
        leftColsList = VB.toList (D.columns left)
        (expandedLeftCols, rightMap)
            | not parRows =
                ( if leftIdentity
                    then D.columns left
                    else VB.map (D.atIndicesStableSeq leftIxs) (D.columns left)
                , M.fromList
                    [ (nm, D.gatherWithSentinelVm False rightVm rightIxs c)
                    | (nm, c) <- rightSpecs
                    ]
                )
            | otherwise =
                let leftIndexed = if leftIdentity then [] else zip [(0 :: Int) ..] leftColsList
                    rightIndexed = zip [(0 :: Int) ..] (map snd rightSpecs)
                    (lBatch, lHeavy) = L.partition (isBatchLeft . snd) leftIndexed
                    (rBatch, rHeavy) = L.partition (isBatchRight . snd) rightIndexed
                    batchTasks =
                        map (\(i, c) -> Left (i, c)) lBatch
                            ++ map (\(i, c) -> Right (i, c)) rBatch
                    runBatchTask (Left (i, c)) = Left (i, D.atIndicesStableSeq leftIxs c)
                    runBatchTask (Right (i, c)) = Right (i, D.gatherWithSentinelVm False rightVm rightIxs c)
                    forceTagged (Left (_, c)) = D.forceColumn c
                    forceTagged (Right (_, c)) = D.forceColumn c
                    batchDone = case batchTasks of
                        [] -> []
                        [Left (i, c)] -> [Left (i, D.atIndicesStable leftIxs c)]
                        [Right (i, c)] -> [Right (i, D.gatherWithSentinelVm True rightVm rightIxs c)]
                        _ -> parMapWith forceTagged runBatchTask batchTasks
                    lBatchDone = [(i, c) | Left (i, c) <- batchDone]
                    rBatchDone = [(i, c) | Right (i, c) <- batchDone]
                    gatherLeftOneByOne [] = []
                    gatherLeftOneByOne ((i, c) : rest) =
                        let !c' = D.atIndicesStable leftIxs c
                         in D.forceColumn c' `pseq`
                                let rest' = gatherLeftOneByOne rest
                                 in rest' `pseq` ((i, c') : rest')
                    gatherRightOneByOne [] = []
                    gatherRightOneByOne ((i, c) : rest) =
                        let !c' = D.gatherWithSentinelVm True rightVm rightIxs c
                         in D.forceColumn c' `pseq`
                                let rest' = gatherRightOneByOne rest
                                 in rest' `pseq` ((i, c') : rest')
                    lHeavyDone = gatherLeftOneByOne lHeavy
                    rHeavyDone = gatherRightOneByOne rHeavy
                    finalLeft =
                        if leftIdentity
                            then D.columns left
                            else VB.fromList (map snd (L.sortOn fst (lBatchDone ++ lHeavyDone)))
                    finalRightList = map snd (L.sortOn fst (rBatchDone ++ rHeavyDone))
                 in (finalLeft, M.fromList (zip (map fst rightSpecs) finalRightList))

        getExpandedLeft name = do
            idx <- M.lookup name (D.columnIndices left)
            return (expandedLeftCols `VB.unsafeIndex` idx)

        getExpandedRight name = M.lookup name rightMap

        baseDf =
            left
                { columns = expandedLeftCols
                , dataframeDimensions = (resultLen, snd (D.dataframeDimensions left))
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
                                    (D.zipTheseColumns <$> getExpandedLeft name <*> getExpandedRight name)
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
        leftSegs = VB.toList (ciSegs leftCI)
        rightSegs = VB.toList (ciSegs rightCI)

    let countSegLeft (SegTable lKeys lRuns _ _ _) = go 0 0
          where
            !cap = VU.length lRuns
            go !slot !acc
                | slot >= cap = acc
                | otherwise =
                    let !lw = lRuns `VU.unsafeIndex` slot
                     in if lw < 0
                            then go (slot + 1) acc
                            else
                                let !h = lKeys `VU.unsafeIndex` slot
                                    !ll = ciRunLen lw
                                    (_, !rs, !rl) = ciLookup rightCI h
                                 in go (slot + 1) (acc + if rs < 0 then ll else ll * rl)
        countSegRightOnly (SegTable rKeys rRuns _ _ _) = go 0 0
          where
            !cap = VU.length rRuns
            go !slot !acc
                | slot >= cap = acc
                | otherwise =
                    let !rw = rRuns `VU.unsafeIndex` slot
                     in if rw < 0
                            then go (slot + 1) acc
                            else
                                let !h = rKeys `VU.unsafeIndex` slot
                                    !rl = ciRunLen rw
                                    (_, !ls, _) = ciLookup leftCI h
                                 in go (slot + 1) (acc + if ls < 0 then rl else 0)
        !leftPlusMatched = sum (map countSegLeft leftSegs)
        !rightOnlyCount = sum (map countSegRightOnly rightSegs)
        !totalCount = leftPlusMatched + rightOnlyCount

    lv <- VUM.unsafeNew totalCount
    rv <- VUM.unsafeNew totalCount
    posRef <- newSTRef (0 :: Int)

    forM_ leftSegs $ \(SegTable lKeys lRuns lRows _ _) -> do
        let !cap = VU.length lRuns
            fillLeft !slot
                | slot >= cap = return ()
                | otherwise = do
                    let !lw = lRuns `VU.unsafeIndex` slot
                    if lw < 0
                        then fillLeft (slot + 1)
                        else do
                            let !h = lKeys `VU.unsafeIndex` slot
                                !lStart = ciRunStart lw
                                !lLen = ciRunLen lw
                                (!rRows, !rStart, !rLen) = ciLookup rightCI h
                            !p <- readSTRef posRef
                            if rStart < 0
                                then do
                                    let goL !j !q
                                            | j >= lLen = return ()
                                            | otherwise = do
                                                VUM.unsafeWrite lv q (fromIntegral (lRows `VU.unsafeIndex` (lStart + j)))
                                                VUM.unsafeWrite rv q (-1)
                                                goL (j + 1) (q + 1)
                                    goL 0 p
                                    writeSTRef posRef (p + lLen)
                                else do
                                    let goL !li !q
                                            | li >= lStart + lLen = return ()
                                            | otherwise = do
                                                let !lOrig = fromIntegral (lRows `VU.unsafeIndex` li) :: Int
                                                    goR !ri !qq
                                                        | ri >= rStart + rLen = return ()
                                                        | otherwise = do
                                                            VUM.unsafeWrite lv qq lOrig
                                                            VUM.unsafeWrite rv qq (fromIntegral (rRows `VU.unsafeIndex` ri))
                                                            goR (ri + 1) (qq + 1)
                                                goR rStart q
                                                goL (li + 1) (q + rLen)
                                    goL lStart p
                                    writeSTRef posRef (p + lLen * rLen)
                            fillLeft (slot + 1)
        fillLeft 0

    forM_ rightSegs $ \(SegTable rKeys rRuns rRows _ _) -> do
        let !cap = VU.length rRuns
            fillRightOnly !slot
                | slot >= cap = return ()
                | otherwise = do
                    let !rw = rRuns `VU.unsafeIndex` slot
                    if rw < 0
                        then fillRightOnly (slot + 1)
                        else do
                            let !h = rKeys `VU.unsafeIndex` slot
                                !rStart = ciRunStart rw
                                !rLen = ciRunLen rw
                                (_, !ls, _) = ciLookup leftCI h
                            if ls >= 0
                                then fillRightOnly (slot + 1)
                                else do
                                    !p <- readSTRef posRef
                                    let goR !j !q
                                            | j >= rLen = return ()
                                            | otherwise = do
                                                VUM.unsafeWrite lv q (-1)
                                                VUM.unsafeWrite rv q (fromIntegral (rRows `VU.unsafeIndex` (rStart + j)))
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
                }

        insertIfPresent _ Nothing df = df
        insertIfPresent name (Just c) df = D.insertColumn name c df

        coalesceKeyColumn :: Column -> Column -> Column
        coalesceKeyColumn l r =
            case (D.ensureNullable l, D.ensureNullable r) of
                ( Column (LNullable (ltL :: LogicalType a)) _
                    , Column (LNullable (ltR :: LogicalType b)) _
                    ) ->
                        case testEquality (logicalTypeRep ltL) (logicalTypeRep ltR) of
                            Just Refl ->
                                case (D.toVector @(Maybe a) @VB.Vector l, D.toVector @(Maybe a) @VB.Vector r) of
                                    (Right lVec, Right rVec) ->
                                        let !coalesced = VB.zipWith (<|>) lVec rVec
                                         in if VB.any isNothing coalesced
                                                then D.fromVector @(Maybe a) coalesced
                                                else
                                                    D.fromVector @a $
                                                        VB.map
                                                            (fromMaybe (error "fullOuterJoin: null on both sides of key column"))
                                                            coalesced
                                    _ -> error "fullOuterJoin: failed to materialize key column"
                            Nothing -> error "Cannot join columns of different types"
                _ ->
                    error $
                        "fullOuterJoin: key columns have mismatched representations: "
                            <> columnTypeString l
                            <> " vs "
                            <> columnTypeString r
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
                                    (D.zipTheseColumns <$> getExpandedLeft name <*> getExpandedRight name)
                                    df
                            else insertIfPresent name (getExpandedRight name) df
            )
            rightColNames
            baseDf
