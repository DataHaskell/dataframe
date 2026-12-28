{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Vendored mutable vector merge sort, 3-way introselect, and LSD radix sort.
module DataFrame.Internal.Algorithms.Sort (
    sort,
    sortBy,
    select,
    radixSortBy,
) where

import Control.Monad (when)
import Control.Monad.Primitive (PrimMonad, PrimState)
import Data.Bits (countLeadingZeros)
import qualified Data.Vector.Generic.Mutable as VGM
import qualified Data.Vector.Unboxed.Mutable as VUM

-- | Stable O(n log n) merge sort on a mutable vector using 'Ord'.
sort ::
    (VGM.MVector v e, Ord e, PrimMonad m) =>
    v (PrimState m) e ->
    m ()
sort = sortBy compare
{-# INLINE sort #-}

-- | Stable O(n log n) merge sort on a mutable vector.
sortBy ::
    forall v e m.
    (VGM.MVector v e, PrimMonad m) =>
    (e -> e -> Ordering) ->
    v (PrimState m) e ->
    m ()
sortBy cmp mv = do
    let !n = VGM.length mv
    when (n > 1) $ do
        buf <- VGM.new n
        mergeSort buf 0 n
  where
    insertionSort :: Int -> Int -> m ()
    insertionSort !lo !hi = go (lo + 1)
      where
        go !i
            | i >= hi = pure ()
            | otherwise = do
                x <- VGM.unsafeRead mv i
                shift x (i - 1)
                go (i + 1)

        shift x !j
            | j < lo = VGM.unsafeWrite mv lo x
            | otherwise = do
                y <- VGM.unsafeRead mv j
                case cmp y x of
                    GT -> do
                        VGM.unsafeWrite mv (j + 1) y
                        shift x (j - 1)
                    _ -> VGM.unsafeWrite mv (j + 1) x

    mergeSort :: v (PrimState m) e -> Int -> Int -> m ()
    mergeSort buf !lo !hi
        | hi - lo <= 16 = insertionSort lo hi
        | otherwise = do
            let !mid = lo + (hi - lo) `div` 2
            mergeSort buf lo mid
            mergeSort buf mid hi
            a <- VGM.unsafeRead mv (mid - 1)
            b <- VGM.unsafeRead mv mid
            case cmp a b of
                GT -> merge buf lo mid hi
                _ -> pure ()

    merge :: v (PrimState m) e -> Int -> Int -> Int -> m ()
    merge buf !lo !mid !hi = do
        let !len = hi - lo
        VGM.unsafeCopy (VGM.unsafeSlice lo len buf) (VGM.unsafeSlice lo len mv)
        go lo mid lo
      where
        go :: Int -> Int -> Int -> m ()
        go !i !j !k
            | i >= mid =
                when (j < hi) $
                    VGM.unsafeCopy (VGM.unsafeSlice k (hi - j) mv) (VGM.unsafeSlice j (hi - j) buf)
            | j >= hi =
                VGM.unsafeCopy
                    (VGM.unsafeSlice k (mid - i) mv)
                    (VGM.unsafeSlice i (mid - i) buf)
            | otherwise = do
                x <- VGM.unsafeRead buf i
                y <- VGM.unsafeRead buf j
                case cmp x y of
                    GT -> do
                        VGM.unsafeWrite mv k y
                        go i (j + 1) (k + 1)
                    _ -> do
                        VGM.unsafeWrite mv k x
                        go (i + 1) j (k + 1)
{-# INLINE sortBy #-}

-- | Partition @mv@ so the smallest @k@ elements are in @mv[0..k-1]@.
select ::
    forall v e m.
    (VGM.MVector v e, Ord e, PrimMonad m) =>
    v (PrimState m) e ->
    Int ->
    m ()
select mv !k = do
    let !n = VGM.length mv
    when (k > 0 && k < n) $ do
        let !maxDepth = 2 * (64 - countLeadingZeros n)
        quickSelect maxDepth 0 (n - 1) (k - 1)
  where
    insertionSort :: Int -> Int -> m ()
    insertionSort !lo !hi = go (lo + 1)
      where
        go !i
            | i >= hi = pure ()
            | otherwise = do
                x <- VGM.unsafeRead mv i
                shift x (i - 1)
                go (i + 1)
        shift x !j
            | j < lo = VGM.unsafeWrite mv lo x
            | otherwise = do
                y <- VGM.unsafeRead mv j
                case compare y x of
                    GT -> do
                        VGM.unsafeWrite mv (j + 1) y
                        shift x (j - 1)
                    _ -> VGM.unsafeWrite mv (j + 1) x

    quickSelect :: Int -> Int -> Int -> Int -> m ()
    quickSelect !depth !lo !hi !target
        | lo >= hi = pure ()
        | hi - lo <= 16 = insertionSort lo (hi + 1)
        | depth <= 0 = sort (VGM.unsafeSlice lo (hi - lo + 1) mv)
        | otherwise = do
            let !mid = lo + (hi - lo) `div` 2
            a <- VGM.unsafeRead mv lo
            b <- VGM.unsafeRead mv mid
            c <- VGM.unsafeRead mv hi
            let !pivotIdx =
                    case (compare a b, compare b c, compare a c) of
                        (GT, GT, _) -> mid
                        (GT, _, GT) -> hi
                        (GT, _, _) -> lo
                        (_, GT, GT) -> lo
                        (_, GT, _) -> hi
                        _ -> mid
            pivot <- VGM.unsafeRead mv pivotIdx
            (lt, gt) <- partition3 lo hi pivot
            if target < lt
                then quickSelect (depth - 1) lo (lt - 1) target
                else when (target > gt) $ quickSelect (depth - 1) (gt + 1) hi target

    partition3 :: Int -> Int -> e -> m (Int, Int)
    partition3 !lo !hi !pivot = go lo lo hi
      where
        go :: Int -> Int -> Int -> m (Int, Int)
        go !lt !i !gt
            | i > gt = pure (lt, gt)
            | otherwise = do
                x <- VGM.unsafeRead mv i
                case compare x pivot of
                    LT -> do
                        VGM.unsafeSwap mv lt i
                        go (lt + 1) (i + 1) gt
                    GT -> do
                        VGM.unsafeSwap mv i gt
                        go lt i (gt - 1)
                    EQ ->
                        go lt (i + 1) gt
{-# INLINE select #-}

-- | Stable LSD radix sort on a mutable vector.
radixSortBy ::
    forall v e m.
    (VGM.MVector v e, PrimMonad m) =>
    Int ->
    Int ->
    (Int -> e -> Int) ->
    v (PrimState m) e ->
    m ()
radixSortBy !passes !radix keyFn mv = do
    let !n = VGM.length mv
    when (n > 1 && passes > 0) $ do
        buf <- VGM.new n
        counts <- VUM.new radix
        let goPass :: Int -> v (PrimState m) e -> v (PrimState m) e -> m ()
            goPass !p !src !dst
                | p >= passes =
                    when (odd passes) $ VGM.unsafeCopy mv src
                | otherwise = do
                    VUM.set counts 0
                    let countLoop !i
                            | i >= n = pure ()
                            | otherwise = do
                                e <- VGM.unsafeRead src i
                                let !b = keyFn p e
                                c <- VUM.unsafeRead counts b
                                VUM.unsafeWrite counts b (c + 1)
                                countLoop (i + 1)
                    countLoop 0
                    let prefixLoop !b !acc
                            | b >= radix = pure ()
                            | otherwise = do
                                c <- VUM.unsafeRead counts b
                                VUM.unsafeWrite counts b acc
                                prefixLoop (b + 1) (acc + c)
                    prefixLoop 0 0
                    let scatterLoop !i
                            | i >= n = pure ()
                            | otherwise = do
                                e <- VGM.unsafeRead src i
                                let !b = keyFn p e
                                pos <- VUM.unsafeRead counts b
                                VGM.unsafeWrite dst pos e
                                VUM.unsafeWrite counts b (pos + 1)
                                scatterLoop (i + 1)
                    scatterLoop 0
                    goPass (p + 1) dst src
        goPass 0 mv buf
{-# INLINE radixSortBy #-}
