{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure spark and ST parallelism primitives with bounded spark granularity.
module DataFrame.Internal.Control.Parallel (
    -- * Capabilities and thresholds
    capabilities,
    shouldParallelize,
    parThreshold,

    -- * Chunk planning
    splitChunkRange,
    chunksFor,
    stealChunksFor,
    boundsChunks,

    -- * Pure bounded spark evaluation
    rwhnfUnit,
    parPair,
    parEvalWith,
    parMapWith,
    parIndicesWith,
    parChunksWith,
    parChunks,
    parBoundsWith,

    -- * Pure ST vector assembly
    concatUnboxed,
    concatBoxed,
    parGenerateUnboxedST,
    parGenerateUnboxed,
    parGenerateUnboxedInline,
) where

import Control.Monad (when)
import Control.Monad.ST (ST)
import qualified Data.List as L
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import GHC.Conc (numCapabilities, par, pseq)

-- | Startup RTS capability count (+RTS -N).
capabilities :: Int
capabilities = numCapabilities
{-# INLINE capabilities #-}

-- | Row count below which parallel fan-out does not pay for itself.
parThreshold :: Int
parThreshold = 200000

-- | Whether a problem of size @n@ warrants multi-capability evaluation.
shouldParallelize :: Int -> Int -> Bool
shouldParallelize !threshold !n = n >= threshold && capabilities > 1
{-# INLINE shouldParallelize #-}

-- | Split @[0, n)@ into at most @k@ contiguous non-empty @(lo, hi)@ slices.
splitChunkRange :: Int -> Int -> [(Int, Int)]
splitChunkRange k n
    | n <= 0 = []
    | otherwise =
        [ (lo, lo + len)
        | w <- [0 .. k' - 1]
        , let lo = w * q + min w r
        , let len = q + fromEnum (w < r)
        , len > 0
        ]
  where
    !k' = max 1 k
    (!q, !r) = n `quotRem` k'

-- | One chunk per capability when @n >= threshold@, else one sequential range.
chunksFor :: Int -> Int -> [(Int, Int)]
chunksFor !threshold !n
    | not (shouldParallelize threshold n) = [(0, n) | n > 0]
    | otherwise = splitChunkRange capabilities n
{-# INLINE chunksFor #-}

-- | Over-partitioned chunks (4x capabilities, capped at 256) for skewed loops.
stealChunksFor :: Int -> Int -> [(Int, Int)]
stealChunksFor !threshold !n
    | not (shouldParallelize threshold n) = [(0, n) | n > 0]
    | otherwise = splitChunkRange (min 256 (4 * capabilities)) n
{-# INLINE stealChunksFor #-}

-- | Adjacent pairs of a precomputed bounds vector of length @caps + 1@.
boundsChunks :: Int -> VU.Vector Int -> [(Int, Int)]
boundsChunks caps bs =
    [ (lo, hi)
    | w <- [0 .. caps - 1]
    , let !lo = VU.unsafeIndex bs w
    , let !hi = VU.unsafeIndex bs (w + 1)
    ]
{-# INLINE boundsChunks #-}

-- | Normalizer that forces its argument to WHNF.
rwhnfUnit :: a -> ()
rwhnfUnit !_ = ()
{-# INLINE rwhnfUnit #-}

-- | Single-thunk wrapper so par# and the result spine share one heap closure.
applyForce :: (b -> ()) -> (a -> b) -> a -> b
applyForce force f x =
    let v = f x
     in force v `pseq` v
{-# NOINLINE applyForce #-}

-- | Force elements back-to-front so Cap 0 avoids FIFO thief collisions.
forceReverse :: [a] -> ()
forceReverse = L.foldl' (\() y -> y `pseq` ()) () . reverse

-- | Evaluate two thunks in parallel without worker-wrapper spark GC loss.
parPair :: (() -> a) -> (() -> b) -> (a, b)
parPair mkA mkB
    | capabilities <= 1 =
        let !a = mkA ()
            !b = mkB ()
         in (a, b)
    | otherwise =
        let a = applyForce rwhnfUnit mkA ()
         in a `par`
                let !b = mkB ()
                 in a `pseq` (a, b)
{-# INLINE parPair #-}

-- | Spark k-1 elements and evaluate the last on the calling capability.
parEvalSmall :: (a -> ()) -> (x -> a) -> [x] -> [a]
parEvalSmall _ _ [] = []
parEvalSmall force f [x] =
    let v = f x in force v `pseq` [v]
parEvalSmall force f xs
    | capabilities <= 1 = seqMap force f xs
    | otherwise =
        let ys = spawn xs
         in forceReverse ys `pseq` ys
  where
    spawn [] = []
    spawn [x] =
        let v = f x in force v `pseq` [v]
    spawn (x : rest) =
        let y = applyForce force f x
            ys = spawn rest
         in y `par` (ys `pseq` (y : ys))

-- | Strictly evaluate @map f xs@ sequentially on the current capability.
seqMap :: (a -> ()) -> (x -> a) -> [x] -> [a]
seqMap _ _ [] = []
seqMap force f (x : xs) =
    let v = f x
     in force v `pseq`
            let vs = seqMap force f xs
             in vs `pseq` (v : vs)

-- | Evaluate a list in parallel with a hard cap on total sparks created.
parEvalWith :: (a -> ()) -> [a] -> [a]
parEvalWith force = parMapWith force id
{-# INLINE parEvalWith #-}

-- | Parallel map with spark count bounded to O(capabilities).
parMapWith :: forall a b. (b -> ()) -> (a -> b) -> [a] -> [b]
parMapWith _ _ [] = []
parMapWith force f [x] =
    let v = f x in force v `pseq` [v]
parMapWith force f xs
    | capabilities <= 1 = seqMap force f xs
    | total <= directLimit = parEvalSmall force f xs
    | otherwise =
        let buckets = roundRobin slots xs
            forceBatch [] = ()
            forceBatch (b : bs) = force b `pseq` forceBatch bs
         in concat (L.transpose (parEvalSmall forceBatch (seqMap force f) buckets))
  where
    !total = length xs
    !directLimit = min 128 (max 4 (12 * capabilities))
    !slots = max 2 (4 * capabilities)

roundRobin :: Int -> [a] -> [[a]]
roundRobin !k xs = [takeEvery k (drop w xs) | w <- [0 .. k - 1]]
  where
    takeEvery _ [] = []
    takeEvery !step (y : ys) = y : takeEvery step (drop (step - 1) ys)

-- | Evaluate @body i@ for @i@ in @[0, count)@ with bounded sparks.
parIndicesWith :: (a -> ()) -> Int -> (Int -> a) -> [a]
parIndicesWith force count body
    | count <= 0 = []
    | otherwise = parMapWith force body [0 .. count - 1]
{-# INLINE parIndicesWith #-}

-- | Evaluate @body lo hi@ over explicit @(lo, hi)@ chunks with k-1 sparks.
parChunksWith :: (a -> ()) -> [(Int, Int)] -> (Int -> Int -> a) -> [a]
parChunksWith force chunks body =
    parMapWith force (uncurry body) chunks
{-# INLINE parChunksWith #-}

-- | WHNF-forced parallel chunk evaluation over @[0, n)@ gated by @threshold@.
parChunks :: Int -> Int -> (Int -> Int -> a) -> [a]
parChunks !threshold !n body
    | n == 0 = [body 0 0]
    | otherwise = parChunksWith rwhnfUnit (chunksFor threshold n) body
{-# INLINE parChunks #-}

-- | Evaluate @body gs ge@ over non-empty slices of a group-bounds vector.
parBoundsWith ::
    (a -> ()) -> Int -> VU.Vector Int -> (Int -> Int -> a) -> [a]
parBoundsWith force caps bs =
    parChunksWith
        force
        [(lo, hi) | (lo, hi) <- boundsChunks caps bs, lo < hi]
{-# INLINE parBoundsWith #-}

-- | Single-allocation unboxed splice; zero-copy when given at most one chunk.
concatUnboxed :: (VU.Unbox a) => [VU.Vector a] -> VU.Vector a
concatUnboxed [] = VU.empty
concatUnboxed [v] = v
concatUnboxed vs = VU.create $ do
    let sumLen !acc [] = acc
        sumLen !acc (c : cs) = sumLen (acc + VU.length c) cs
        !total = sumLen 0 vs
    dst <- VUM.unsafeNew total
    let copyAll !_ [] = pure ()
        copyAll !off (c : cs) = do
            let !len = VU.length c
            when (len > 0) $
                VU.unsafeCopy (VUM.unsafeSlice off len dst) c
            copyAll (off + len) cs
    copyAll 0 vs
    pure dst
{-# INLINEABLE concatUnboxed #-}

-- | Single-allocation boxed splice; zero-copy when given at most one chunk.
concatBoxed :: [VB.Vector a] -> VB.Vector a
concatBoxed [] = VB.empty
concatBoxed [v] = v
concatBoxed vs = VB.create $ do
    let sumLen !acc [] = acc
        sumLen !acc (c : cs) = sumLen (acc + VB.length c) cs
        !total = sumLen 0 vs
    dst <- VBM.unsafeNew total
    let copyAll !_ [] = pure ()
        copyAll !off (c : cs) = do
            let !len = VB.length c
            when (len > 0) $
                VB.unsafeCopy (VBM.unsafeSlice off len dst) c
            copyAll (off + len) cs
    copyAll 0 vs
    pure dst
{-# INLINEABLE concatBoxed #-}

-- | Parallel unboxed vector builder running an independent ST slice per chunk.
parGenerateUnboxedST ::
    (VU.Unbox a) =>
    Int ->
    Int ->
    (forall s. VUM.MVector s a -> Int -> Int -> ST s ()) ->
    VU.Vector a
parGenerateUnboxedST !threshold !n fillSlice
    | n <= 0 = VU.empty
    | not (shouldParallelize threshold n) =
        VU.create $ do
            mv <- VUM.unsafeNew n
            fillSlice mv 0 n
            pure mv
    | otherwise =
        concatUnboxed $
            parChunksWith rwhnfUnit (chunksFor threshold n) $ \ !lo !hi ->
                VU.create $ do
                    let !len = hi - lo
                    mv <- VUM.unsafeNew len
                    fillSlice mv lo hi
                    pure mv
{-# INLINE parGenerateUnboxedST #-}

-- | Parallel unboxed 'VU.generate', one contiguous chunk per capability.
parGenerateUnboxed :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenerateUnboxed n f = parGenerateUnboxedST parThreshold n (fillGenerate f)
{-# NOINLINE parGenerateUnboxed #-}

fillGenerate ::
    (VU.Unbox c) => (Int -> c) -> VUM.MVector s c -> Int -> Int -> ST s ()
fillGenerate f mv !lo !hi =
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = VUM.unsafeWrite mv j (f (lo + j)) >> go (j + 1)
     in go 0
{-# INLINE fillGenerate #-}

parGenerateUnboxedInline :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenerateUnboxedInline n f =
    parGenerateUnboxedST parThreshold n (fillGenerate f)
{-# INLINE parGenerateUnboxedInline #-}
