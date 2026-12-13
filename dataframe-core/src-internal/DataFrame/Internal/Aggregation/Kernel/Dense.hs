{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | The low-cardinality dense reduction kernel (direct-indexed by group).
module DataFrame.Internal.Aggregation.Kernel.Dense (
    denseReduce,
    denseReduceLookup,
    denseMaxMinusMin,
    denseMaxMinusMinLookup,
) where

import Control.Monad.ST (ST, runST)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Type.Reflection (typeRep)

import DataFrame.Internal.Aggregation.Reduction (Reduction (..))
import DataFrame.Internal.Column (
    Column (..),
    fromUnboxedVector,
    materializePacked,
 )
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    parChunksWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.DataFrame (
    DictKeyCodes (..),
    GroupLookup (..),
    IntKeyRange (..),
    fillGroupBlock,
 )

-- | Group count at or below which float reductions run one sequential pass.
seqFloatGroups :: Int
seqFloatGroups = 65536

-- | L1-resident block size (32KB) for unboxed group-index decoding.
denseBlock :: Int
denseBlock = 4096

forBlocks ::
    GroupLookup ->
    Int ->
    Int ->
    (VUM.MVector s Int -> Int -> Int -> ST s ()) ->
    ST s ()
forBlocks gl lo0 hi step = do
    gBuf <- VUM.unsafeNew denseBlock
    let go !lo
            | lo >= hi = pure ()
            | otherwise = do
                let !e = min hi (lo + denseBlock)
                fillGroupBlock gl gBuf lo e
                step gBuf lo e
                go e
    go lo0
{-# INLINE forBlocks #-}

-- | Run a recognised reduction through the direct-indexed path, if admitted.
denseReduce :: Reduction -> VU.Vector Int -> Int -> Column -> Maybe Column
denseReduce red g = denseReduceLookup red (VU.length g) (DirectGroupIds g)
{-# INLINEABLE denseReduce #-}

-- | Like 'denseReduce' over a row count and unboxed 'GroupLookup' descriptor.
denseReduceLookup ::
    Reduction -> Int -> GroupLookup -> Int -> Column -> Maybe Column
denseReduceLookup red nRows gl nGroups col = case col of
    UnboxedColumn Nothing (v :: VU.Vector a) ->
        case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> denseInt red nRows gl nGroups v
            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                Just Refl -> denseDouble red nRows gl nGroups v
                Nothing -> Nothing
    p@(PackedText _ _) ->
        denseReduceLookup red nRows gl nGroups (materializePacked p)
    _ -> Nothing
{-# INLINEABLE denseReduceLookup #-}

-- | The reductions admitted over an Int column.
denseInt ::
    Reduction -> Int -> GroupLookup -> Int -> VU.Vector Int -> Maybe Column
denseInt red nRows gl nGroups v = case red of
    RCount -> Just (fromUnboxedVector (countDense gl nGroups nRows))
    RSum -> Just (fromUnboxedVector (sumIntDense gl nGroups v))
    RMin -> Just (fromUnboxedVector (extremaIntDense True gl nGroups v))
    RMax -> Just (fromUnboxedVector (extremaIntDense False gl nGroups v))
    RMean -> Just (fromUnboxedVector (meanIntDense gl nGroups v))
    _ -> Nothing

-- | The reductions admitted over a Double column.
denseDouble ::
    Reduction -> Int -> GroupLookup -> Int -> VU.Vector Double -> Maybe Column
denseDouble red nRows gl nGroups v = case red of
    RCount -> Just (fromUnboxedVector (countDense gl nGroups nRows))
    RSum -> Just (fromUnboxedVector (sumDblDense gl nGroups v))
    RMean -> Just (fromUnboxedVector (meanDblDense gl nGroups v))
    RMin -> Just (fromUnboxedVector (extremaDblDense True gl nGroups v))
    RMax -> Just (fromUnboxedVector (extremaDblDense False gl nGroups v))
    _ -> Nothing

-- | The fused @max a - min b@ direct pass over both extrema at once.
denseMaxMinusMin :: VU.Vector Int -> Int -> Column -> Column -> Maybe Column
denseMaxMinusMin g = denseMaxMinusMinLookup (VU.length g) (DirectGroupIds g)
{-# INLINEABLE denseMaxMinusMin #-}

-- | Like 'denseMaxMinusMin' over an unboxed 'GroupLookup' descriptor.
denseMaxMinusMinLookup ::
    Int -> GroupLookup -> Int -> Column -> Column -> Maybe Column
denseMaxMinusMinLookup _nRows gl nGroups ca cb = case (ca, cb) of
    ( UnboxedColumn Nothing (va :: VU.Vector x)
        , UnboxedColumn Nothing (vb :: VU.Vector y)
        )
            | Just Refl <- testEquality (typeRep @x) (typeRep @Int)
            , Just Refl <- testEquality (typeRep @y) (typeRep @Int) ->
                Just (fromUnboxedVector (maxMinusMinDenseInt gl nGroups va vb))
            | Just Refl <- testEquality (typeRep @x) (typeRep @Double)
            , Just Refl <- testEquality (typeRep @y) (typeRep @Double) ->
                Just (fromUnboxedVector (maxMinusMinDenseDbl gl nGroups va vb))
    _ -> Nothing
{-# INLINEABLE denseMaxMinusMinLookup #-}

-- | Monomorphic entry points for the 'testEquality' dispatch above.
maxMinusMinDenseInt ::
    GroupLookup -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
maxMinusMinDenseInt = maxMinusMinDense minBound maxBound
{-# NOINLINE maxMinusMinDenseInt #-}

maxMinusMinDenseDbl ::
    GroupLookup ->
    Int ->
    VU.Vector Double ->
    VU.Vector Double ->
    VU.Vector Double
maxMinusMinDenseDbl = maxMinusMinDense (negate (1 / 0)) (1 / 0)
{-# NOINLINE maxMinusMinDenseDbl #-}

-- | Whether to fan out at this row count.
shouldPar :: Int -> Bool
shouldPar = shouldParallelize parThreshold

-- | Strict pair of frozen vectors so WHNF forces both accumulators in a spark.
data VecPair a b = VecPair !(VU.Vector a) !(VU.Vector b)

-- | Evaluate per-chunk accumulators across capabilities using bounded sparks.
runPartialsOver :: Int -> (Int -> Int -> acc) -> [acc]
runPartialsOver n body
    | n <= 0 = [body 0 0]
    | otherwise = parChunksWith rwhnfUnit (chunksFor parThreshold n) body

countDense :: GroupLookup -> Int -> Int -> VU.Vector Int
countDense gl nGroups n =
    mergeIntSum nGroups (runPartialsOver n (countChunk gl nGroups))
{-# NOINLINE countDense #-}

countChunk :: GroupLookup -> Int -> Int -> Int -> VU.Vector Int
countChunk gl nGroups lo hi = VU.create $ do
    acc <- VUM.replicate nGroups (0 :: Int)
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    c <- VUM.unsafeRead acc k
                    VUM.unsafeWrite acc k (c + 1)
                    go (j + 1)
         in go 0
    pure acc

sumIntDense :: GroupLookup -> Int -> VU.Vector Int -> VU.Vector Int
sumIntDense gl nGroups v =
    mergeIntSum nGroups (runPartialsOver (VU.length v) (sumIntChunk gl v nGroups))
{-# NOINLINE sumIntDense #-}

sumIntChunk ::
    GroupLookup -> VU.Vector Int -> Int -> Int -> Int -> VU.Vector Int
sumIntChunk gl v nGroups lo hi = VU.create $ do
    acc <- VUM.replicate nGroups (0 :: Int)
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    c <- VUM.unsafeRead acc k
                    VUM.unsafeWrite acc k (c + VU.unsafeIndex v (bLo + j))
                    go (j + 1)
         in go 0
    pure acc

-- | Double group sums, sequential at small group counts.
sumDblDense :: GroupLookup -> Int -> VU.Vector Double -> VU.Vector Double
sumDblDense gl nGroups v
    | nGroups <= seqFloatGroups || not (shouldPar n) =
        sumDblChunk gl v nGroups 0 n
    | otherwise =
        mergeDblSum nGroups (runPartialsOver n (sumDblChunk gl v nGroups))
  where
    !n = VU.length v
{-# NOINLINE sumDblDense #-}

sumDblChunk ::
    GroupLookup ->
    VU.Vector Double ->
    Int ->
    Int ->
    Int ->
    VU.Vector Double
sumDblChunk gl v nGroups lo hi = VU.create $ do
    acc <- VUM.replicate nGroups (0 :: Double)
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    c <- VUM.unsafeRead acc k
                    VUM.unsafeWrite acc k (c + VU.unsafeIndex v (bLo + j))
                    go (j + 1)
         in go 0
    pure acc

-- | Double mean: fused (sum, count) per group, divided once at finalize.
meanDblDense :: GroupLookup -> Int -> VU.Vector Double -> VU.Vector Double
meanDblDense gl nGroups v
    | nGroups <= seqFloatGroups || not (shouldPar n) = runST $ do
        (s, c) <- meanDblChunkST gl v nGroups 0 n
        finalizeMeanDblSingle nGroups s c
    | otherwise =
        finalizeMeanDblParts
            nGroups
            (runPartialsOver n (meanDblChunk gl v nGroups))
  where
    !n = VU.length v
{-# NOINLINE meanDblDense #-}

meanDblChunk ::
    GroupLookup ->
    VU.Vector Double ->
    Int ->
    Int ->
    Int ->
    VecPair Double Int
meanDblChunk gl v nGroups lo hi = runST $ do
    (s, c) <- meanDblChunkST gl v nGroups lo hi
    VecPair <$> VU.unsafeFreeze s <*> VU.unsafeFreeze c

meanDblChunkST ::
    GroupLookup ->
    VU.Vector Double ->
    Int ->
    Int ->
    Int ->
    ST s (VUM.MVector s Double, VUM.MVector s Int)
meanDblChunkST gl v nGroups lo hi = do
    s <- VUM.replicate nGroups (0 :: Double)
    c <- VUM.replicate nGroups (0 :: Int)
    case gl of
        OffsetIntKey (IntKeyRange kv !mn _) Nothing ->
            let go !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !k = VU.unsafeIndex kv i - mn
                        sv <- VUM.unsafeRead s k
                        VUM.unsafeWrite s k (sv + VU.unsafeIndex v i)
                        cv <- VUM.unsafeRead c k
                        VUM.unsafeWrite c k (cv + 1)
                        go (i + 1)
             in go lo
        DictCodeKey (DictKeyCodes ks _) Nothing ->
            let go !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !k = fromIntegral (VU.unsafeIndex ks i) :: Int
                        sv <- VUM.unsafeRead s k
                        VUM.unsafeWrite s k (sv + VU.unsafeIndex v i)
                        cv <- VUM.unsafeRead c k
                        VUM.unsafeWrite c k (cv + 1)
                        go (i + 1)
             in go lo
        DirectGroupIds rtg ->
            let go !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !k = VU.unsafeIndex rtg i
                        sv <- VUM.unsafeRead s k
                        VUM.unsafeWrite s k (sv + VU.unsafeIndex v i)
                        cv <- VUM.unsafeRead c k
                        VUM.unsafeWrite c k (cv + 1)
                        go (i + 1)
             in go lo
        _ ->
            forBlocks gl lo hi $ \gBuf bLo bHi ->
                let !len = bHi - bLo
                    go !j
                        | j >= len = pure ()
                        | otherwise = do
                            k <- VUM.unsafeRead gBuf j
                            sv <- VUM.unsafeRead s k
                            VUM.unsafeWrite s k (sv + VU.unsafeIndex v (bLo + j))
                            cv <- VUM.unsafeRead c k
                            VUM.unsafeWrite c k (cv + 1)
                            go (j + 1)
                 in go 0
    pure (s, c)

finalizeMeanDblSingle ::
    Int -> VUM.MVector s Double -> VUM.MVector s Int -> ST s (VU.Vector Double)
finalizeMeanDblSingle nGroups s c = do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                sv <- VUM.unsafeRead s k
                cv <- VUM.unsafeRead c k
                VUM.unsafeWrite
                    out
                    k
                    (if cv == 0 then 0 / 0 else sv / fromIntegral cv)
                go (k + 1)
    go 0
    VU.unsafeFreeze out

finalizeMeanDblParts :: Int -> [VecPair Double Int] -> VU.Vector Double
finalizeMeanDblParts nGroups parts = VU.create $ do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let sumAt !sv !cv [] = (sv, cv)
                    sumAt !sv !cv (VecPair s c : ps) =
                        sumAt
                            (sv + VU.unsafeIndex s k)
                            (cv + VU.unsafeIndex c k)
                            ps
                    (!sv, !cv) = sumAt 0 0 parts
                VUM.unsafeWrite
                    out
                    k
                    (if cv == 0 then 0 / 0 else sv / fromIntegral cv)
                go (k + 1)
    go 0
    pure out

extremaIntDense ::
    Bool -> GroupLookup -> Int -> VU.Vector Int -> VU.Vector Int
extremaIntDense isMin gl nGroups v =
    mergeExtremaInt
        isMin
        nGroups
        (runPartialsOver (VU.length v) (extremaIntChunk isMin gl v nGroups))
{-# NOINLINE extremaIntDense #-}

extremaIntChunk ::
    Bool ->
    GroupLookup ->
    VU.Vector Int ->
    Int ->
    Int ->
    Int ->
    VU.Vector Int
extremaIntChunk isMin gl v nGroups lo hi = VU.create $ do
    let !seed = if isMin then maxBound else minBound
        combine a b = if isMin then min a b else max a b
    acc <- VUM.replicate nGroups seed
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    c <- VUM.unsafeRead acc k
                    VUM.unsafeWrite acc k (combine c (VU.unsafeIndex v (bLo + j)))
                    go (j + 1)
         in go 0
    pure acc

extremaDblDense ::
    Bool -> GroupLookup -> Int -> VU.Vector Double -> VU.Vector Double
extremaDblDense isMin gl nGroups v
    | not (shouldPar n) = extremaDblChunk isMin gl v nGroups 0 n
    | otherwise =
        mergeExtremaDbl
            isMin
            nGroups
            (runPartialsOver n (extremaDblChunk isMin gl v nGroups))
  where
    !n = VU.length v
{-# NOINLINE extremaDblDense #-}

extremaDblChunk ::
    Bool ->
    GroupLookup ->
    VU.Vector Double ->
    Int ->
    Int ->
    Int ->
    VU.Vector Double
extremaDblChunk isMin gl v nGroups lo hi = VU.create $ do
    let !seed = if isMin then 1 / 0 else negate (1 / 0)
        combine a b = if isMin then min a b else max a b
    acc <- VUM.replicate nGroups seed
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    c <- VUM.unsafeRead acc k
                    VUM.unsafeWrite acc k (combine c (VU.unsafeIndex v (bLo + j)))
                    go (j + 1)
         in go 0
    pure acc

-- | One streaming pass accumulating @max a@ and @min b@ together.
maxMinusMinDense ::
    (VU.Unbox a, Num a, Ord a) =>
    a ->
    a ->
    GroupLookup ->
    Int ->
    VU.Vector a ->
    VU.Vector a ->
    VU.Vector a
{-# SPECIALIZE maxMinusMinDense ::
    Int ->
    Int ->
    GroupLookup ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int
    #-}
{-# SPECIALIZE maxMinusMinDense ::
    Double ->
    Double ->
    GroupLookup ->
    Int ->
    VU.Vector Double ->
    VU.Vector Double ->
    VU.Vector Double
    #-}
maxMinusMinDense maxSeed minSeed gl nGroups va vb
    | not (shouldPar n) = runST $ do
        (mx, mn) <- maxMinusMinChunkST maxSeed minSeed gl va vb nGroups 0 n
        finalizeMaxMinusMinSingle nGroups mx mn
    | otherwise =
        finalizeMaxMinusMinParts
            maxSeed
            minSeed
            nGroups
            (runPartialsOver n (maxMinusMinChunk maxSeed minSeed gl va vb nGroups))
  where
    !n = VU.length va
{-# INLINEABLE maxMinusMinDense #-}

maxMinusMinChunk ::
    (VU.Unbox a, Ord a) =>
    a ->
    a ->
    GroupLookup ->
    VU.Vector a ->
    VU.Vector a ->
    Int ->
    Int ->
    Int ->
    VecPair a a
maxMinusMinChunk maxSeed minSeed gl va vb nGroups lo hi = runST $ do
    (mx, mn) <- maxMinusMinChunkST maxSeed minSeed gl va vb nGroups lo hi
    VecPair <$> VU.unsafeFreeze mx <*> VU.unsafeFreeze mn

maxMinusMinChunkST ::
    (VU.Unbox a, Ord a) =>
    a ->
    a ->
    GroupLookup ->
    VU.Vector a ->
    VU.Vector a ->
    Int ->
    Int ->
    Int ->
    ST s (VUM.MVector s a, VUM.MVector s a)
maxMinusMinChunkST maxSeed minSeed gl va vb nGroups lo hi = do
    mx <- VUM.replicate nGroups maxSeed
    mn <- VUM.replicate nGroups minSeed
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = bLo + j
                    k <- VUM.unsafeRead gBuf j
                    cx <- VUM.unsafeRead mx k
                    VUM.unsafeWrite mx k (max cx (VU.unsafeIndex va i))
                    cn <- VUM.unsafeRead mn k
                    VUM.unsafeWrite mn k (min cn (VU.unsafeIndex vb i))
                    go (j + 1)
         in go 0
    pure (mx, mn)

finalizeMaxMinusMinSingle ::
    (VU.Unbox a, Num a) =>
    Int ->
    VUM.MVector s a ->
    VUM.MVector s a ->
    ST s (VU.Vector a)
finalizeMaxMinusMinSingle nGroups mx mn = do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                a <- VUM.unsafeRead mx k
                b <- VUM.unsafeRead mn k
                VUM.unsafeWrite out k (a - b)
                go (k + 1)
    go 0
    VU.unsafeFreeze out

finalizeMaxMinusMinParts ::
    (VU.Unbox a, Num a, Ord a) =>
    a ->
    a ->
    Int ->
    [VecPair a a] ->
    VU.Vector a
finalizeMaxMinusMinParts maxSeed minSeed nGroups parts = VU.create $ do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let foldAt !xa !na [] = (xa, na)
                    foldAt !xa !na (VecPair mx mn : ps) =
                        foldAt
                            (max xa (VU.unsafeIndex mx k))
                            (min na (VU.unsafeIndex mn k))
                            ps
                    (!xa, !na) = foldAt maxSeed minSeed parts
                VUM.unsafeWrite out k (xa - na)
                go (k + 1)
    go 0
    pure out

-- | Integer mean in one fused pass: running sum and count per group.
meanIntDense :: GroupLookup -> Int -> VU.Vector Int -> VU.Vector Double
meanIntDense gl nGroups v
    | not (shouldPar n) = runST $ do
        (s, c) <- meanIntChunkST gl v nGroups 0 n
        finalizeMeanIntSingle nGroups s c
    | otherwise =
        finalizeMeanIntParts
            nGroups
            (runPartialsOver n (meanIntChunk gl v nGroups))
  where
    !n = VU.length v
{-# NOINLINE meanIntDense #-}

meanIntChunk ::
    GroupLookup ->
    VU.Vector Int ->
    Int ->
    Int ->
    Int ->
    VecPair Int Int
meanIntChunk gl v nGroups lo hi = runST $ do
    (s, c) <- meanIntChunkST gl v nGroups lo hi
    VecPair <$> VU.unsafeFreeze s <*> VU.unsafeFreeze c

meanIntChunkST ::
    GroupLookup ->
    VU.Vector Int ->
    Int ->
    Int ->
    Int ->
    ST s (VUM.MVector s Int, VUM.MVector s Int)
meanIntChunkST gl v nGroups lo hi = do
    s <- VUM.replicate nGroups (0 :: Int)
    c <- VUM.replicate nGroups (0 :: Int)
    forBlocks gl lo hi $ \gBuf bLo bHi ->
        let !len = bHi - bLo
            go !j
                | j >= len = pure ()
                | otherwise = do
                    k <- VUM.unsafeRead gBuf j
                    sv <- VUM.unsafeRead s k
                    VUM.unsafeWrite s k (sv + VU.unsafeIndex v (bLo + j))
                    cv <- VUM.unsafeRead c k
                    VUM.unsafeWrite c k (cv + 1)
                    go (j + 1)
         in go 0
    pure (s, c)

finalizeMeanIntSingle ::
    Int -> VUM.MVector s Int -> VUM.MVector s Int -> ST s (VU.Vector Double)
finalizeMeanIntSingle nGroups s c = do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                sv <- VUM.unsafeRead s k
                cv <- VUM.unsafeRead c k
                VUM.unsafeWrite
                    out
                    k
                    (if cv == 0 then 0 / 0 else fromIntegral sv / fromIntegral cv)
                go (k + 1)
    go 0
    VU.unsafeFreeze out

finalizeMeanIntParts :: Int -> [VecPair Int Int] -> VU.Vector Double
finalizeMeanIntParts nGroups parts = VU.create $ do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let sumAt !sv !cv [] = (sv, cv)
                    sumAt !sv !cv (VecPair s c : ps) =
                        sumAt
                            (sv + VU.unsafeIndex s k)
                            (cv + VU.unsafeIndex c k)
                            ps
                    (!sv, !cv) = sumAt 0 0 parts
                VUM.unsafeWrite
                    out
                    k
                    (if cv == 0 then 0 / 0 else fromIntegral sv / fromIntegral cv)
                go (k + 1)
    go 0
    pure out

mergeIntSum :: Int -> [VU.Vector Int] -> VU.Vector Int
mergeIntSum nGroups [] = VU.replicate nGroups 0
mergeIntSum _ [p0] = p0
mergeIntSum nGroups (p0 : rest) = VU.create $ do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let addAll !acc [] = acc
                    addAll !acc (p : ps) = addAll (acc + VU.unsafeIndex p k) ps
                VUM.unsafeWrite out k (addAll (VU.unsafeIndex p0 k) rest)
                go (k + 1)
    go 0
    pure out

-- | Sum per-worker Double partials in ascending worker order.
mergeDblSum :: Int -> [VU.Vector Double] -> VU.Vector Double
mergeDblSum nGroups [] = VU.replicate nGroups 0
mergeDblSum _ [p0] = p0
mergeDblSum nGroups (p0 : rest) = VU.create $ do
    out <- VUM.new nGroups
    let go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let addAll !acc [] = acc
                    addAll !acc (p : ps) = addAll (acc + VU.unsafeIndex p k) ps
                VUM.unsafeWrite out k (addAll (VU.unsafeIndex p0 k) rest)
                go (k + 1)
    go 0
    pure out

mergeExtremaInt :: Bool -> Int -> [VU.Vector Int] -> VU.Vector Int
mergeExtremaInt isMin nGroups [] =
    VU.replicate nGroups (if isMin then maxBound else minBound)
mergeExtremaInt _ _ [p0] = p0
mergeExtremaInt isMin nGroups (p0 : rest) = VU.create $ do
    out <- VUM.new nGroups
    let combine a b = if isMin then min a b else max a b
        go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let foldAll !acc [] = acc
                    foldAll !acc (p : ps) =
                        foldAll (combine acc (VU.unsafeIndex p k)) ps
                VUM.unsafeWrite out k (foldAll (VU.unsafeIndex p0 k) rest)
                go (k + 1)
    go 0
    pure out

mergeExtremaDbl :: Bool -> Int -> [VU.Vector Double] -> VU.Vector Double
mergeExtremaDbl isMin nGroups [] =
    VU.replicate nGroups (if isMin then 1 / 0 else negate (1 / 0))
mergeExtremaDbl _ _ [p0] = p0
mergeExtremaDbl isMin nGroups (p0 : rest) = VU.create $ do
    out <- VUM.new nGroups
    let combine a b = if isMin then min a b else max a b
        go !k
            | k >= nGroups = pure ()
            | otherwise = do
                let foldAll !acc [] = acc
                    foldAll !acc (p : ps) =
                        foldAll (combine acc (VU.unsafeIndex p k)) ps
                VUM.unsafeWrite out k (foldAll (VU.unsafeIndex p0 k) rest)
                go (k + 1)
    go 0
    pure out
