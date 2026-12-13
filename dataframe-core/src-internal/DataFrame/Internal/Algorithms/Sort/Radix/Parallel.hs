{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure parallel stable sort of row indices by unsigned per-row hash.
module DataFrame.Internal.Algorithms.Sort.Radix.Parallel (
    parSortByHash,
    parSortThreshold,
) where

import Control.Monad.ST (ST, runST)
import Data.Bits (countLeadingZeros, unsafeShiftR, (.&.))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import DataFrame.Internal.Algorithms.Rank.Radix (sortKey)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parPair,
    rwhnfUnit,
 )

-- | Below this many rows the sequential radix path is used instead.
parSortThreshold :: Int
parSortThreshold = 500000

-- | Top-bits partition index of a hash, in ascending key order.
partIx :: Int -> Int -> Int
partIx shift h =
    fromIntegral ((fromIntegral (sortKey h) :: Word64) `unsafeShiftR` shift)
{-# INLINE partIx #-}

-- | Number of partitions: a power of two, at least @4 * caps@, floored at 256.
numPartitionsFor :: Int -> Int
numPartitionsFor caps = go 1
  where
    target = max 256 (4 * caps)
    go p
        | p >= target = p
        | otherwise = go (p * 2)

-- | @floor (log2 x)@ for a power-of-two @x@.
intLog2 :: Int -> Int
intLog2 x = 63 - countLeadingZeros x
{-# INLINE intLog2 #-}

-- | Parallel stable sort of @[0, n)@ by ascending unsigned hash order.
parSortByHash :: Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parSortByHash n hashes
    | n <= 1 =
        (hashes, VU.enumFromN 0 n)
    | n < parSortThreshold || capabilities <= 1 =
        seqSortByHash n hashes
    | otherwise = parSortByHashPure n hashes
{-# NOINLINE parSortByHash #-}

-- | Stable LSD radix sort of @[0, n)@ by ascending 'sortKey' of their hash.
seqSortByHash :: Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
seqSortByHash n hashes = runST $ do
    keysA <- VUM.unsafeNew n
    orderA <- VUM.unsafeNew n
    let seed !i
            | i >= n = pure ()
            | otherwise = do
                VUM.unsafeWrite keysA i (sortKey (VU.unsafeIndex hashes i))
                VUM.unsafeWrite orderA i i
                seed (i + 1)
    seed 0
    keysB <- VUM.unsafeNew n
    orderB <- VUM.unsafeNew n
    inA <- radixPasses n keysA orderA keysB orderB
    order <- VU.unsafeFreeze (if inA then orderA else orderB)
    pure (VU.unsafeBackpermute hashes order, order)

-- | Run all eight stable 8-bit LSD passes, ping-ponging between buffers.
radixPasses ::
    Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    ST s Bool
radixPasses = radixPassesN 8

-- | Run @np@ stable 8-bit LSD passes, skipping trivial single-bucket passes.
radixPassesN ::
    forall s.
    Int ->
    Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    ST s Bool
radixPassesN np n keysA orderA keysB orderB = do
    counts <- VUM.unsafeNew 256
    let pass ::
            Int ->
            VUM.MVector s Int ->
            VUM.MVector s Int ->
            VUM.MVector s Int ->
            VUM.MVector s Int ->
            ST s Bool
        pass !shiftBits !srcK !srcO !dstK !dstO = do
            VUM.set counts 0
            let count !i
                    | i >= n = pure ()
                    | otherwise = do
                        k <- VUM.unsafeRead srcK i
                        let !b = (k `unsafeShiftR` shiftBits) .&. 0xff
                        VUM.unsafeRead counts b >>= VUM.unsafeWrite counts b . (+ 1)
                        count (i + 1)
            count 0
            let scan !b !acc !trivial
                    | b >= 256 = pure trivial
                    | otherwise = do
                        c <- VUM.unsafeRead counts b
                        VUM.unsafeWrite counts b acc
                        scan (b + 1) (acc + c) (trivial || c == n)
            isTrivial <- scan 0 0 False
            if isTrivial
                then pure False
                else do
                    let place !i
                            | i >= n = pure ()
                            | otherwise = do
                                k <- VUM.unsafeRead srcK i
                                o <- VUM.unsafeRead srcO i
                                let !b = (k `unsafeShiftR` shiftBits) .&. 0xff
                                pos <- VUM.unsafeRead counts b
                                VUM.unsafeWrite counts b (pos + 1)
                                VUM.unsafeWrite dstK pos k
                                VUM.unsafeWrite dstO pos o
                                place (i + 1)
                    place 0
                    pure True
        run !k !inA
            | k >= np = pure inA
            | inA = do
                moved <- pass (8 * k) keysA orderA keysB orderB
                run (k + 1) (not moved)
            | otherwise = do
                moved <- pass (8 * k) keysB orderB keysA orderA
                run (k + 1) moved
    run 0 True

-- | One row chunk bucketed locally by top hash bits: offsets, rows, hashes.
data RadixBucket
    = RadixBucket !(VU.Vector Int) !(VU.Vector Int) !(VU.Vector Int)

-- | Sorted output of one partition: row order and corresponding hashes.
data PartSorted = PartSorted !(VU.Vector Int) !(VU.Vector Int)

parSortByHashPure :: Int -> VU.Vector Int -> (VU.Vector Int, VU.Vector Int)
parSortByHashPure n hashes =
    let !caps = capabilities
        !p = numPartitionsFor caps
        !shift = 64 - intLog2 p
        chunks = rowChunks caps n
        buckets =
            parChunksWith rwhnfUnit chunks (bucketChunk hashes p shift)
        parts =
            parIndicesWith rwhnfUnit p (sortPartition buckets)
     in parPair
            (\() -> concatUnboxed [h | PartSorted _ h <- parts])
            (\() -> concatUnboxed [o | PartSorted o _ <- parts])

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

-- | Bucket one row chunk into thread-private partition slices without sharing.
bucketChunk :: VU.Vector Int -> Int -> Int -> Int -> Int -> RadixBucket
bucketChunk hashes p shift !lo !hi = runST $ do
    let !len = hi - lo
    hist <- VUM.replicate p (0 :: Int)
    let count !i
            | i >= hi = pure ()
            | otherwise = do
                let !pp = partIx shift (VU.unsafeIndex hashes i)
                c <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp (c + 1)
                count (i + 1)
    count lo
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
    let scatter !i
            | i >= hi = pure ()
            | otherwise = do
                let !h = VU.unsafeIndex hashes i
                    !pp = partIx shift h
                pos <- VUM.unsafeRead hist pp
                VUM.unsafeWrite hist pp (pos + 1)
                VUM.unsafeWrite rowsM pos i
                VUM.unsafeWrite hashM pos h
                scatter (i + 1)
    scatter lo
    RadixBucket
        <$> VU.unsafeFreeze offsM
        <*> VU.unsafeFreeze rowsM
        <*> VU.unsafeFreeze hashM

-- | Stable-sort one partition across all chunk buckets via 7 LSD passes.
sortPartition :: [RadixBucket] -> Int -> PartSorted
sortPartition buckets !pp
    | sz <= 0 = PartSorted VU.empty VU.empty
    | sz == 1 = findSingle buckets
    | otherwise = runST $ do
        keysA <- VUM.unsafeNew sz
        orderA <- VUM.unsafeNew sz
        let seedChunks !_ [] = pure ()
            seedChunks !dst (RadixBucket offs rV hV : rest) = do
                let !s = VU.unsafeIndex offs pp
                    !e = VU.unsafeIndex offs (pp + 1)
                    copySlice !k !d
                        | k >= e = pure d
                        | otherwise = do
                            VUM.unsafeWrite keysA d (sortKey (VU.unsafeIndex hV k))
                            VUM.unsafeWrite orderA d (VU.unsafeIndex rV k)
                            copySlice (k + 1) (d + 1)
                dst' <- copySlice s dst
                seedChunks dst' rest
        seedChunks 0 buckets
        keysB <- VUM.unsafeNew sz
        orderB <- VUM.unsafeNew sz
        inA <- radixPassesN 7 sz keysA orderA keysB orderB
        let finalK = if inA then keysA else keysB
            finalO = if inA then orderA else orderB
            untwiddle !i
                | i >= sz = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead finalK i
                    VUM.unsafeWrite finalK i (sortKey k)
                    untwiddle (i + 1)
        untwiddle 0
        PartSorted
            <$> VU.unsafeFreeze finalO
            <*> VU.unsafeFreeze finalK
  where
    !sz = sumLen 0 buckets
    sumLen !acc [] = acc
    sumLen !acc (RadixBucket offs _ _ : rest) =
        sumLen (acc + (VU.unsafeIndex offs (pp + 1) - VU.unsafeIndex offs pp)) rest
    findSingle [] = PartSorted VU.empty VU.empty
    findSingle (RadixBucket offs rV hV : rest) =
        let !s = VU.unsafeIndex offs pp
            !e = VU.unsafeIndex offs (pp + 1)
         in if s < e
                then
                    PartSorted
                        (VU.singleton (VU.unsafeIndex rV s))
                        (VU.singleton (VU.unsafeIndex hV s))
                else findSingle rest
