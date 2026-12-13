{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Fused multi-reduction kernels: several reductions in one pass.
module DataFrame.Internal.Aggregation.Kernel.Fused (
    FusedAgg,
    mkFusedAgg,
    mkFusedAggLookup,
    runFusedAggs,
    GatherAgg,
    mkGatherAgg,
    runGatherAggs,
) where

import Control.Monad.ST (ST, runST)
import qualified Data.List as L
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import GHC.Conc (pseq)
import Type.Reflection (typeRep)

import DataFrame.Internal.Aggregation.Kernel.Scatter (
    groupRangeBounds,
    groupSlices,
    overGroupsAcc,
    streamGroupCap,
 )
import DataFrame.Internal.Aggregation.Reduction (Reduction (..))
import DataFrame.Internal.Column (Column (..), fromUnboxedVector)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parMapWith,
    parThreshold,
    rwhnfUnit,
 )
import DataFrame.Internal.DataFrame (GroupLookup (..), fillGroupBlock)

-- | Frozen per-chunk buffer for a fused reduction (all payloads are unboxed).
data FusedVec
    = FVInt !(VU.Vector Int)
    | FVDbl !(VU.Vector Double)

forceFusedVecs :: [FusedVec] -> ()
forceFusedVecs = foldr pseq ()

-- | One fused reduction of a multi-reduction streaming pass.
data FusedAgg = FusedAgg
    { faLookup :: GroupLookup
    , faOpen ::
        forall s.
        VUM.MVector s Int ->
        ST s (Int -> Int -> ST s (), ST s FusedVec)
    , faMerge :: [FusedVec] -> Column
    }

-- | Below this many groups a Double sum/mean skips the fused streaming pass.
fusedSeqFloatGroups :: Int
fusedSeqFloatGroups = 65536

-- | Build the fused-pass reduction for a pair, or 'Nothing' if it can't stream.
mkFusedAgg :: Int -> VU.Vector Int -> Reduction -> Column -> Maybe FusedAgg
mkFusedAgg nGroups rtg = mkFusedAggLookup nGroups (DirectGroupIds rtg)

-- | Like 'mkFusedAgg' over an unboxed 'GroupLookup' descriptor.
mkFusedAggLookup ::
    Int -> GroupLookup -> Reduction -> Column -> Maybe FusedAgg
mkFusedAggLookup nGroups gl red col
    | nGroups <= 0 || nGroups > streamGroupCap = Nothing
    | otherwise = case col of
        UnboxedColumn Nothing (v :: VU.Vector a)
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
                case red of
                    RCount -> Just (countFusedAgg nGroups gl)
                    RSum -> Just (sumIntFusedAgg nGroups gl v)
                    RMean -> Just (meanIntFusedAgg nGroups gl v)
                    RMin -> Just (extremaIntFusedAgg True nGroups gl v)
                    RMax -> Just (extremaIntFusedAgg False nGroups gl v)
                    _ -> Nothing
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
                case red of
                    RCount -> Just (countFusedAgg nGroups gl)
                    RSum
                        | nGroups > fusedSeqFloatGroups ->
                            Just (sumDblFusedAgg nGroups gl v)
                    RMean
                        | nGroups > fusedSeqFloatGroups ->
                            Just (meanDblFusedAgg nGroups gl v)
                    RMin -> Just (extremaDblFusedAgg True nGroups gl v)
                    RMax -> Just (extremaDblFusedAgg False nGroups gl v)
                    _ -> Nothing
        _ -> Nothing

-- | Execute all fused reductions in one pass over an L1 group-index buffer.
runFusedAggs :: Int -> Int -> [FusedAgg] -> [Column]
runFusedAggs _ _ [] = []
runFusedAggs n _nGroups aggs@(a0 : _) =
    let gl = faLookup a0
        rowSlices
            | n <= 0 = [(0, 0)]
            | otherwise = chunksFor parThreshold n
        workerVecs =
            parChunksWith forceFusedVecs rowSlices $ \ !lo !hi ->
                runST $ do
                    gBuf <- VUM.unsafeNew fusedBlock
                    let openAgg (FusedAgg _ open _) = open gBuf
                    opened <- mapM openAgg aggs
                    blockRun gl gBuf (map fst opened) lo hi
                    mapM snd opened
     in zipWith faMerge aggs (L.transpose workerVecs)
{-# NOINLINE runFusedAggs #-}

-- | Rows per fused block: the block's group buffer (32KB) stays in L1.
fusedBlock :: Int
fusedBlock = 4096

blockRun ::
    GroupLookup ->
    VUM.MVector s Int ->
    [Int -> Int -> ST s ()] ->
    Int ->
    Int ->
    ST s ()
blockRun gl gBuf steps lo0 hi = go lo0
  where
    go !lo
        | lo >= hi = pure ()
        | otherwise = do
            let !e = min hi (lo + fusedBlock)
            fillGroupBlock gl gBuf lo e
            mapM_ (\s -> s lo e) steps
            go e

-- | Merge per-worker Int vectors by summing over parallel group slices.
mergeIntVecs :: Int -> [FusedVec] -> VU.Vector Int
mergeIntVecs nGroups fvs = case [v | FVInt v <- fvs] of
    [] -> VU.replicate nGroups 0
    [v0] -> v0
    vs ->
        concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !g
                            | g >= ghi = pure ()
                            | otherwise = do
                                let addAll !acc [] = acc
                                    addAll !acc (v : rest) =
                                        addAll (acc + VU.unsafeIndex v g) rest
                                VUM.unsafeWrite out (g - glo) (addAll 0 vs)
                                go (g + 1)
                    go glo
                    pure out

-- | Merge per-worker Double vectors by summing in ascending worker order.
mergeDblVecs :: Int -> [FusedVec] -> VU.Vector Double
mergeDblVecs nGroups fvs = case [v | FVDbl v <- fvs] of
    [] -> VU.replicate nGroups 0
    [v0] -> v0
    vs ->
        concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !g
                            | g >= ghi = pure ()
                            | otherwise = do
                                let addAll !acc [] = acc
                                    addAll !acc (v : rest) =
                                        addAll (acc + VU.unsafeIndex v g) rest
                                VUM.unsafeWrite out (g - glo) (addAll 0 vs)
                                go (g + 1)
                    go glo
                    pure out

mergeExtremaIntVecs :: Bool -> Int -> [FusedVec] -> VU.Vector Int
mergeExtremaIntVecs isMin nGroups fvs = case [v | FVInt v <- fvs] of
    [] -> VU.replicate nGroups seed
    [v0] -> v0
    vs ->
        concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !g
                            | g >= ghi = pure ()
                            | otherwise = do
                                let foldAll !acc [] = acc
                                    foldAll !acc (v : rest) =
                                        foldAll (combine acc (VU.unsafeIndex v g)) rest
                                VUM.unsafeWrite out (g - glo) (foldAll seed vs)
                                go (g + 1)
                    go glo
                    pure out
  where
    !seed = if isMin then maxBound else minBound
    combine a b = if isMin then min a b else max a b

mergeExtremaDblVecs :: Bool -> Int -> [FusedVec] -> VU.Vector Double
mergeExtremaDblVecs isMin nGroups fvs = case [v | FVDbl v <- fvs] of
    [] -> VU.replicate nGroups seed
    [v0] -> v0
    vs ->
        concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !g
                            | g >= ghi = pure ()
                            | otherwise = do
                                let foldAll !acc [] = acc
                                    foldAll !acc (v : rest) =
                                        foldAll (combine acc (VU.unsafeIndex v g)) rest
                                VUM.unsafeWrite out (g - glo) (foldAll seed vs)
                                go (g + 1)
                    go glo
                    pure out
  where
    !seed = if isMin then 1 / 0 else negate (1 / 0)
    combine a b = if isMin then min a b else max a b

countFusedAgg :: Int -> GroupLookup -> FusedAgg
countFusedAgg nGroups gl =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <- VUM.replicate nGroups (0 :: Int)
            pure (countStepK gBuf acc, FVInt <$> VU.unsafeFreeze acc)
        )
        (fromUnboxedVector . mergeIntVecs nGroups)

countStepK ::
    VUM.MVector s Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
countStepK gBuf acc lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc k
            VUM.unsafeWrite acc k (c + 1)
            go (j + 1)

sumIntFusedAgg :: Int -> GroupLookup -> VU.Vector Int -> FusedAgg
sumIntFusedAgg nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <- VUM.replicate nGroups (0 :: Int)
            pure (sumStepInt gBuf v acc, FVInt <$> VU.unsafeFreeze acc)
        )
        (fromUnboxedVector . mergeIntVecs nGroups)

sumStepInt ::
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
sumStepInt gBuf v acc lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc k
            VUM.unsafeWrite acc k (c + VU.unsafeIndex v (lo + j))
            go (j + 1)

sumDblFusedAgg :: Int -> GroupLookup -> VU.Vector Double -> FusedAgg
sumDblFusedAgg nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <- VUM.replicate nGroups (0 :: Double)
            pure (sumStepDbl gBuf v acc, FVDbl <$> VU.unsafeFreeze acc)
        )
        (fromUnboxedVector . mergeDblVecs nGroups)

sumStepDbl ::
    VUM.MVector s Int ->
    VU.Vector Double ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
sumStepDbl gBuf v acc lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc k
            VUM.unsafeWrite acc k (c + VU.unsafeIndex v (lo + j))
            go (j + 1)

-- | Mean aggs keep their (sum, count) pair interleaved in one array.
meanIntFusedAgg :: Int -> GroupLookup -> VU.Vector Int -> FusedAgg
meanIntFusedAgg nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <- VUM.replicate (2 * nGroups) (0 :: Int)
            pure (meanStepInt gBuf v acc, FVInt <$> VU.unsafeFreeze acc)
        )
        ( \fvs ->
            let sv = mergeIntVecs (2 * nGroups) fvs
             in fromUnboxedVector
                    ( VU.generate nGroups $ \g ->
                        let !sx = VU.unsafeIndex sv (2 * g)
                            !cx = VU.unsafeIndex sv (2 * g + 1)
                         in if cx == 0
                                then 0 / 0
                                else fromIntegral sx / fromIntegral cx :: Double
                    )
        )

meanStepInt ::
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
meanStepInt gBuf v s lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            let !k2 = 2 * k
            sv <- VUM.unsafeRead s k2
            VUM.unsafeWrite s k2 (sv + VU.unsafeIndex v (lo + j))
            cv <- VUM.unsafeRead s (k2 + 1)
            VUM.unsafeWrite s (k2 + 1) (cv + 1)
            go (j + 1)

-- | See 'meanIntFusedAgg' for the interleaved accumulator layout.
meanDblFusedAgg :: Int -> GroupLookup -> VU.Vector Double -> FusedAgg
meanDblFusedAgg nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <- VUM.replicate (2 * nGroups) (0 :: Double)
            pure (meanStepDbl gBuf v acc, FVDbl <$> VU.unsafeFreeze acc)
        )
        ( \fvs ->
            let sv = mergeDblVecs (2 * nGroups) fvs
             in fromUnboxedVector
                    ( VU.generate nGroups $ \g ->
                        let !sx = VU.unsafeIndex sv (2 * g)
                            !cx = VU.unsafeIndex sv (2 * g + 1)
                         in if cx == 0 then 0 / 0 else sx / cx
                    )
        )

meanStepDbl ::
    VUM.MVector s Int ->
    VU.Vector Double ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
meanStepDbl gBuf v s lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            let !k2 = 2 * k
            sv <- VUM.unsafeRead s k2
            VUM.unsafeWrite s k2 (sv + VU.unsafeIndex v (lo + j))
            cv <- VUM.unsafeRead s (k2 + 1)
            VUM.unsafeWrite s (k2 + 1) (cv + 1)
            go (j + 1)

extremaIntFusedAgg :: Bool -> Int -> GroupLookup -> VU.Vector Int -> FusedAgg
extremaIntFusedAgg isMin nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <-
                VUM.replicate
                    nGroups
                    (if isMin then maxBound else minBound :: Int)
            pure (extremaStepInt isMin gBuf v acc, FVInt <$> VU.unsafeFreeze acc)
        )
        (fromUnboxedVector . mergeExtremaIntVecs isMin nGroups)

extremaStepInt ::
    Bool ->
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
extremaStepInt isMin gBuf v acc lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            let !x = VU.unsafeIndex v (lo + j)
            c <- VUM.unsafeRead acc k
            VUM.unsafeWrite acc k (if isMin then min c x else max c x)
            go (j + 1)

extremaDblFusedAgg ::
    Bool -> Int -> GroupLookup -> VU.Vector Double -> FusedAgg
extremaDblFusedAgg isMin nGroups gl v =
    FusedAgg
        gl
        ( \gBuf -> do
            acc <-
                VUM.replicate
                    nGroups
                    (if isMin then 1 / 0 else negate (1 / 0) :: Double)
            pure (extremaStepDbl isMin gBuf v acc, FVDbl <$> VU.unsafeFreeze acc)
        )
        (fromUnboxedVector . mergeExtremaDblVecs isMin nGroups)

extremaStepDbl ::
    Bool ->
    VUM.MVector s Int ->
    VU.Vector Double ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
extremaStepDbl isMin gBuf v acc lo hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            k <- VUM.unsafeRead gBuf j
            let !x = VU.unsafeIndex v (lo + j)
            c <- VUM.unsafeRead acc k
            VUM.unsafeWrite acc k (if isMin then min c x else max c x)
            go (j + 1)

-- | One fused reduction of a multi-reduction gather pass.
data GatherAgg = GatherAgg
    { gaOpen :: forall s. Int -> Int -> ST s (Int -> Int -> ST s (), ST s FusedVec)
    , gaFinish :: [FusedVec] -> Column
    }

-- | Build the fused gather reduction for a pair, or 'Nothing' if it can't fuse.
mkGatherAgg ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Reduction ->
    Column ->
    Maybe GatherAgg
mkGatherAgg _nGroups vis offs red col = case col of
    UnboxedColumn Nothing (v :: VU.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
            case red of
                RCount -> Just countGather
                RSum -> Just (outGather (gatherSumInt vis offs v))
                RMean -> Just (outGatherD (gatherMeanInt vis offs v))
                RMin -> Just (outGather (gatherExtremaInt True vis offs v))
                RMax -> Just (outGather (gatherExtremaInt False vis offs v))
                _ -> Nothing
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
            case red of
                RCount -> Just countGather
                RSum -> Just (outGatherD (gatherSumDbl vis offs v))
                RMean -> Just (outGatherD (gatherMeanDbl vis offs v))
                RMin -> Just (outGatherD (gatherExtremaDbl True vis offs v))
                RMax -> Just (outGatherD (gatherExtremaDbl False vis offs v))
                _ -> Nothing
    _ -> Nothing
  where
    finishInt fvs = fromUnboxedVector (concatUnboxed [u | FVInt u <- fvs])
    finishDbl fvs = fromUnboxedVector (concatUnboxed [u | FVDbl u <- fvs])
    countGather =
        GatherAgg
            ( \gs ge -> do
                out <- VUM.unsafeNew (ge - gs)
                pure (gatherCount offs gs out, FVInt <$> VU.unsafeFreeze out)
            )
            finishInt
    outGather ::
        (forall s. Int -> VUM.MVector s Int -> Int -> Int -> ST s ()) -> GatherAgg
    outGather step =
        GatherAgg
            ( \gs ge -> do
                out <- VUM.unsafeNew (ge - gs)
                pure (step gs out, FVInt <$> VU.unsafeFreeze out)
            )
            finishInt
    outGatherD ::
        (forall s. Int -> VUM.MVector s Double -> Int -> Int -> ST s ()) ->
        GatherAgg
    outGatherD step =
        GatherAgg
            ( \gs ge -> do
                out <- VUM.unsafeNew (ge - gs)
                pure (step gs out, FVDbl <$> VU.unsafeFreeze out)
            )
            finishDbl

-- | Groups each fused-gather block hands to every reduction before moving on.
gatherBlock :: Int
gatherBlock = 32

-- | Execute all fused gather reductions in one traversal over group ranges.
runGatherAggs ::
    VU.Vector Int -> VU.Vector Int -> Int -> [GatherAgg] -> [Column]
runGatherAggs vis offs nGroups aggs
    | nGroups <= 0 = map (`gaFinish` []) aggs
    | otherwise =
        let !_ = VU.length vis
            !caps = capabilities
            !bounds = groupRangeBounds offs nGroups caps
            rangeVecs =
                parBoundsWith forceFusedVecs caps bounds $ \ !gs !ge ->
                    runST $ do
                        opened <- mapM (\ga -> gaOpen ga gs ge) aggs
                        let steps = map fst opened
                            go !g
                                | g >= ge = pure ()
                                | otherwise = do
                                    let !e = min ge (g + gatherBlock)
                                    mapM_ (\st -> st g e) steps
                                    go e
                        go gs
                        mapM snd opened
            forceCol (UnboxedColumn _ !_) = ()
            forceCol !_ = ()
            cols = zip aggs (L.transpose rangeVecs)
         in if nGroups >= parThreshold && length aggs >= 2
                then parMapWith forceCol (uncurry gaFinish) cols
                else map (uncurry gaFinish) cols
{-# NOINLINE runGatherAggs #-}

gatherCount ::
    VU.Vector Int -> Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
gatherCount offs !base out gs ge = go gs
  where
    go !g
        | g >= ge = pure ()
        | otherwise = do
            let !c = VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g
            VUM.unsafeWrite out (g - base) c
            go (g + 1)

gatherSumInt ::
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
gatherSumInt vis offs v !base out gs ge =
    overGroupsAcc vis offs gs ge 0 (\acc row -> acc + VU.unsafeIndex v row) $
        \g acc -> VUM.unsafeWrite out (g - base) acc

gatherSumDbl ::
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Double ->
    Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
gatherSumDbl vis offs v !base out gs ge =
    overGroupsAcc vis offs gs ge 0 (\acc row -> acc + VU.unsafeIndex v row) $
        \g acc -> VUM.unsafeWrite out (g - base) acc

gatherExtremaInt ::
    Bool ->
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
gatherExtremaInt isMin vis offs v !base out gs ge =
    overGroupsAcc
        vis
        offs
        gs
        ge
        (if isMin then maxBound else minBound)
        ( \acc row ->
            let !x = VU.unsafeIndex v row
             in if isMin then min acc x else max acc x
        )
        (\g acc -> VUM.unsafeWrite out (g - base) acc)

gatherExtremaDbl ::
    Bool ->
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Double ->
    Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
gatherExtremaDbl isMin vis offs v !base out gs ge =
    overGroupsAcc
        vis
        offs
        gs
        ge
        (if isMin then 1 / 0 else negate (1 / 0))
        ( \acc row ->
            let !x = VU.unsafeIndex v row
             in if isMin then min acc x else max acc x
        )
        (\g acc -> VUM.unsafeWrite out (g - base) acc)

-- | Exact replica of 'meanPar''s per-group loop (Int element type).
gatherMeanInt ::
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
gatherMeanInt vis offs v !base out gs ge = grp gs
  where
    grp !g
        | g >= ge = pure ()
        | otherwise = do
            let !e = VU.unsafeIndex offs (g + 1)
                inner !pos !acc
                    | pos >= e = acc
                    | otherwise =
                        inner
                            (pos + 1)
                            (acc + fromIntegral (VU.unsafeIndex v (VU.unsafeIndex vis pos)))
                !s0 = VU.unsafeIndex offs g
                !total = inner s0 0
                !c = e - s0
            VUM.unsafeWrite
                out
                (g - base)
                (if c == 0 then 0 / 0 else total / fromIntegral c)
            grp (g + 1)

-- | Exact replica of 'meanPar''s per-group loop (Double element type).
gatherMeanDbl ::
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Double ->
    Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
gatherMeanDbl vis offs v !base out gs ge = grp gs
  where
    grp !g
        | g >= ge = pure ()
        | otherwise = do
            let !e = VU.unsafeIndex offs (g + 1)
                inner !pos !acc
                    | pos >= e = acc
                    | otherwise =
                        inner
                            (pos + 1)
                            (acc + VU.unsafeIndex v (VU.unsafeIndex vis pos))
                !s0 = VU.unsafeIndex offs g
                !total = inner s0 0
                !c = e - s0
            VUM.unsafeWrite
                out
                (g - base)
                (if c == 0 then 0 / 0 else total / fromIntegral c)
            grp (g + 1)
