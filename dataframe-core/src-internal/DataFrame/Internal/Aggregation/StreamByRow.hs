{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Decoupled physical operators for 'DenseKeyDomain': 1.
module DataFrame.Internal.Aggregation.StreamByRow (
    runDenseAlgebraic,
    radixDenseMedian,
) where

import Control.Monad (when)
import Control.Monad.ST (ST, runST)
import Data.Bits (countLeadingZeros, unsafeShiftL, unsafeShiftR)
import Data.Int (Int32)
import qualified Data.List as L
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word8)
import GHC.Conc (pseq)

import DataFrame.Internal.Aggregation.Plan (
    AggSpec (..),
    NumericSource (..),
    evalNumSourceMorsel,
 )
import qualified DataFrame.Internal.Algorithms.Sort as VA
import DataFrame.Internal.Column (
    Column,
    fromUnboxedVector,
    fromVector,
 )
import DataFrame.Internal.Column.Bits (BitSlice, testBitSlice)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Grouping.KeyEncoder (
    DenseField,
    decodeDenseKeys,
    encodeDenseMorsel,
 )

-- | 4,096 Ints = 32 KiB: stays hot in L1 cache across all fused accumulators.
streamBlockSize :: Int
streamBlockSize = 4096

-- | Frozen per-worker accumulator payloads indexed by dense code @[0..domain)@.
data WorkerAcc
    = WAInt !(VU.Vector Int)
    | WADbl !(VU.Vector Double)
    | WAMean !(VU.Vector Double) !(VU.Vector Int)
    | WAMeanInt !(VU.Vector Int) !(VU.Vector Int)
    | WAVar !(VU.Vector Int) !(VU.Vector Double) !(VU.Vector Double)
    | WATopKDbl !Int !(VU.Vector Double) !(VU.Vector Word8)
    | WATopKInt !Int !(VU.Vector Int) !(VU.Vector Word8)

forceWorkerAccs :: (Maybe (VU.Vector Word8), [WorkerAcc]) -> ()
forceWorkerAccs (mSeen, accs) =
    (case mSeen of Just s -> s `pseq` (); Nothing -> ()) `pseq`
        foldr (\a acc -> forceOne a `pseq` acc) () accs
  where
    forceOne (WAInt v) = v `pseq` ()
    forceOne (WADbl v) = v `pseq` ()
    forceOne (WAMean s c) = s `pseq` c `pseq` ()
    forceOne (WAMeanInt s c) = s `pseq` c `pseq` ()
    forceOne (WAVar c m m2) = c `pseq` m `pseq` m2 `pseq` ()
    forceOne (WATopKDbl _ v c) = v `pseq` c `pseq` ()
    forceOne (WATopKInt _ v c) = v `pseq` c `pseq` ()

data DenseOp = DenseOp
    { doOpen ::
        forall s.
        VUM.MVector s Int ->
        VUM.MVector s Double ->
        ST s (Int -> Int -> ST s (), ST s WorkerAcc)
    , doMerge :: VU.Vector Int -> [WorkerAcc] -> Column
    -- ^ Given @activeCodes@ (length G) and per-worker accumulators, emit
    }

-- | Execute all algebraic specs over 'DenseKeyDomain' in ONE fused parallel
runDenseAlgebraic ::
    Int ->
    Int ->
    [DenseField] ->
    [AggSpec] ->
    ([Column], VU.Vector Int, [Column])
runDenseAlgebraic !nRows !domain fields specs
    | nRows <= 0 || domain <= 0 =
        (decodeDenseKeys fields VU.empty, VU.empty, map emptyDenseCol specs)
    | otherwise =
        let ops = map (compileDenseOp domain) specs
            mCountIdx = findCountSpecIdx specs
            rowSlices
                | not (shouldParallelize parThreshold nRows) = [(0, nRows)]
                | otherwise = chunksFor parThreshold nRows
            workerResults =
                parChunksWith forceWorkerAccs rowSlices $ \ !lo !hi ->
                    runST $ do
                        gBuf <- VUM.unsafeNew streamBlockSize
                        vBuf <- VUM.unsafeNew streamBlockSize
                        opened <- mapM (\op -> doOpen op gBuf vBuf) ops
                        let steps = map fst opened
                        case mCountIdx of
                            Just _ -> do
                                let runBlocks !bLo
                                        | bLo >= hi = pure ()
                                        | otherwise = do
                                            let !bHi = min hi (bLo + streamBlockSize)
                                            encodeDenseMorsel fields gBuf bLo bHi
                                            mapM_ (\s -> s bLo bHi) steps
                                            runBlocks bHi
                                runBlocks lo
                                accs <- mapM snd opened
                                pure (Nothing, accs)
                            Nothing -> do
                                seenAcc <- VUM.replicate domain (0 :: Word8)
                                let runBlocks !bLo
                                        | bLo >= hi = pure ()
                                        | otherwise = do
                                            let !bHi = min hi (bLo + streamBlockSize)
                                            encodeDenseMorsel fields gBuf bLo bHi
                                            stepMarkSeen gBuf seenAcc bLo bHi
                                            mapM_ (\s -> s bLo bHi) steps
                                            runBlocks bHi
                                runBlocks lo
                                seen <- VU.unsafeFreeze seenAcc
                                accs <- mapM snd opened
                                pure (Just seen, accs)
            !activeCodes = case mCountIdx of
                Just idx ->
                    extractActiveCodes
                        domain
                        [accCountVec (accs !! idx) | (_, accs) <- workerResults]
                Nothing ->
                    extractActiveCodesWord8 domain [s | (Just s, _) <- workerResults]
            !keyCols = decodeDenseKeys fields activeCodes
            !aggCols = zipWith (`doMerge` activeCodes) ops (L.transpose (map snd workerResults))
         in (keyCols, activeCodes, aggCols)
{-# NOINLINE runDenseAlgebraic #-}

findCountSpecIdx :: [AggSpec] -> Maybe Int
findCountSpecIdx = L.findIndex $ \case
    SpecCountAll -> True
    SpecMeanDouble _ -> True
    SpecVarDouble _ _ -> True
    _ -> False

accCountVec :: WorkerAcc -> VU.Vector Int
accCountVec = \case
    WAInt c -> c
    WAMean _ c -> c
    WAMeanInt _ c -> c
    WAVar c _ _ -> c
    _ -> error "StreamByRow.accCountVec: unexpected WorkerAcc"

stepMarkSeen ::
    VUM.MVector s Int -> VUM.MVector s Word8 -> Int -> Int -> ST s ()
stepMarkSeen gBuf seen !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            VUM.unsafeWrite seen g 1
            go (j + 1)

-- | Extract ascending active dense codes from per-worker 'Word8' seen flags.
extractActiveCodesWord8 :: Int -> [VU.Vector Word8] -> VU.Vector Int
extractActiveCodesWord8 !domain seens =
    concatUnboxed $
        parChunksWith rwhnfUnit (groupSlices domain) $ \ !cLo !cHi ->
            VU.create $ do
                out <- VUM.unsafeNew (cHi - cLo)
                let go !c !k
                        | c >= cHi = pure k
                        | anySeen c seens = do
                            VUM.unsafeWrite out k c
                            go (c + 1) (k + 1)
                        | otherwise = go (c + 1) k
                !nAct <- go cLo 0
                pure (VUM.unsafeSlice 0 nAct out)
  where
    anySeen !_ [] = False
    anySeen !c (v : vs)
        | VU.unsafeIndex v c /= 0 = True
        | otherwise = anySeen c vs

emptyDenseCol :: AggSpec -> Column
emptyDenseCol = \case
    SpecCountAll -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecCountValid _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecSumInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecMinInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecMaxInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecTopKDouble{} -> fromVector (V.empty :: V.Vector [Double])
    SpecTopKInt{} -> fromVector (V.empty :: V.Vector [Int])
    _ -> fromUnboxedVector (VU.empty :: VU.Vector Double)

-- | Extract ascending active dense codes (codes with total count > 0 across
extractActiveCodes :: Int -> [VU.Vector Int] -> VU.Vector Int
extractActiveCodes !domain cnts =
    concatUnboxed $
        parChunksWith rwhnfUnit (groupSlices domain) $ \ !cLo !cHi ->
            VU.create $ do
                out <- VUM.unsafeNew (cHi - cLo)
                let go !c !k
                        | c >= cHi = pure k
                        | anyPositive c cnts = do
                            VUM.unsafeWrite out k c
                            go (c + 1) (k + 1)
                        | otherwise = go (c + 1) k
                !nAct <- go cLo 0
                pure (VUM.unsafeSlice 0 nAct out)
  where
    anyPositive !_ [] = False
    anyPositive !c (v : vs)
        | VU.unsafeIndex v c > 0 = True
        | otherwise = anyPositive c vs

compileDenseOp :: Int -> AggSpec -> DenseOp
compileDenseOp !domain = \case
    SpecCountAll ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (0 :: Int)
                pure (stepCountAll gBuf acc, WAInt <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeSumInt active)
    SpecCountValid bm ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (0 :: Int)
                pure (stepCountValid gBuf bm acc, WAInt <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeSumInt active)
    SpecSumInt v ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (0 :: Int)
                pure (stepSumInt gBuf v acc, WAInt <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeSumInt active)
    SpecSumDouble (SrcInt v) ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (0 :: Int)
                pure (stepSumInt gBuf v acc, WAInt <$> VU.unsafeFreeze acc)
            )
            ( \active ->
                fromUnboxedVector . VU.map (fromIntegral :: Int -> Double) . mergeSumInt active
            )
    SpecSumDouble src ->
        DenseOp
            ( \gBuf vBuf -> do
                acc <- VUM.replicate domain (0.0 :: Double)
                pure (stepSumDbl gBuf vBuf src acc, WADbl <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeSumDbl active)
    SpecMeanDouble (SrcInt v) ->
        DenseOp
            ( \gBuf _ -> do
                sAcc <- VUM.replicate domain (0 :: Int)
                cAcc <- VUM.replicate domain (0 :: Int)
                pure
                    ( stepMeanInt gBuf v sAcc cAcc
                    , WAMeanInt <$> VU.unsafeFreeze sAcc <*> VU.unsafeFreeze cAcc
                    )
            )
            (\active -> fromUnboxedVector . mergeMeanInt active)
    SpecMeanDouble src ->
        DenseOp
            ( \gBuf vBuf -> do
                sAcc <- VUM.replicate domain (0.0 :: Double)
                cAcc <- VUM.replicate domain (0 :: Int)
                pure
                    ( stepMeanDbl gBuf vBuf src sAcc cAcc
                    , WAMean <$> VU.unsafeFreeze sAcc <*> VU.unsafeFreeze cAcc
                    )
            )
            (\active -> fromUnboxedVector . mergeMean active)
    SpecMinInt v ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (maxBound :: Int)
                pure (stepExtremaInt True gBuf v acc, WAInt <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeExtremaInt True active)
    SpecMaxInt v ->
        DenseOp
            ( \gBuf _ -> do
                acc <- VUM.replicate domain (minBound :: Int)
                pure (stepExtremaInt False gBuf v acc, WAInt <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeExtremaInt False active)
    SpecMinDouble src ->
        DenseOp
            ( \gBuf vBuf -> do
                acc <- VUM.replicate domain (1 / 0 :: Double)
                pure (stepExtremaDbl True gBuf vBuf src acc, WADbl <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeExtremaDbl True active)
    SpecMaxDouble src ->
        DenseOp
            ( \gBuf vBuf -> do
                acc <- VUM.replicate domain (negate (1 / 0) :: Double)
                pure (stepExtremaDbl False gBuf vBuf src acc, WADbl <$> VU.unsafeFreeze acc)
            )
            (\active -> fromUnboxedVector . mergeExtremaDbl False active)
    SpecVarDouble takeSqrt src ->
        DenseOp
            ( \gBuf vBuf -> do
                cAcc <- VUM.replicate domain (0 :: Int)
                muAcc <- VUM.replicate domain (0.0 :: Double)
                m2Acc <- VUM.replicate domain (0.0 :: Double)
                pure
                    ( stepWelford gBuf vBuf src cAcc muAcc m2Acc
                    , WAVar
                        <$> VU.unsafeFreeze cAcc
                        <*> VU.unsafeFreeze muAcc
                        <*> VU.unsafeFreeze m2Acc
                    )
            )
            (\active -> fromUnboxedVector . mergeWelford takeSqrt active)
    SpecTopKDouble largest k v ->
        DenseOp
            ( \gBuf _ -> do
                buf <- VUM.unsafeNew (max 1 (domain * k))
                cnt <- VUM.replicate domain (0 :: Word8)
                pure
                    ( stepTopKDbl largest k gBuf v buf cnt
                    , WATopKDbl k <$> VU.unsafeFreeze buf <*> VU.unsafeFreeze cnt
                    )
            )
            (\active -> fromVector . mergeTopKDbl largest k active)
    SpecTopKInt largest k v ->
        DenseOp
            ( \gBuf _ -> do
                buf <- VUM.unsafeNew (max 1 (domain * k))
                cnt <- VUM.replicate domain (0 :: Word8)
                pure
                    ( stepTopKInt largest k gBuf v buf cnt
                    , WATopKInt k <$> VU.unsafeFreeze buf <*> VU.unsafeFreeze cnt
                    )
            )
            (\active -> fromVector . mergeTopKInt largest k active)
    _ -> error "StreamByRow: holistic spec routed to runDenseAlgebraic"

-- * Block Step Kernels

stepCountAll :: VUM.MVector s Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
stepCountAll gBuf acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc g
            VUM.unsafeWrite acc g (c + 1)
            go (j + 1)

stepCountValid ::
    VUM.MVector s Int -> BitSlice -> VUM.MVector s Int -> Int -> Int -> ST s ()
stepCountValid gBuf bs acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            when (testBitSlice bs (lo + j)) $ do
                g <- VUM.unsafeRead gBuf j
                c <- VUM.unsafeRead acc g
                VUM.unsafeWrite acc g (c + 1)
            go (j + 1)

stepSumInt ::
    VUM.MVector s Int -> VU.Vector Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
stepSumInt gBuf v acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc g
            VUM.unsafeWrite acc g (c + VU.unsafeIndex v (lo + j))
            go (j + 1)

stepSumDbl ::
    VUM.MVector s Int ->
    VUM.MVector s Double ->
    NumericSource ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
stepSumDbl gBuf _ (SrcDouble v) acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc g
            VUM.unsafeWrite acc g (c + VU.unsafeIndex v (lo + j))
            go (j + 1)
stepSumDbl gBuf _ (SrcMulDouble (SrcInt va) (SrcInt vb)) acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead acc g
            let !idx = lo + j
                !p = fromIntegral (VU.unsafeIndex va idx) * fromIntegral (VU.unsafeIndex vb idx)
            VUM.unsafeWrite acc g (c + p)
            go (j + 1)
stepSumDbl gBuf vBuf src acc !lo !hi = do
    evalNumSourceMorsel src vBuf lo hi
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = do
                g <- VUM.unsafeRead gBuf j
                x <- VUM.unsafeRead vBuf j
                c <- VUM.unsafeRead acc g
                VUM.unsafeWrite acc g (c + x)
                go (j + 1)
    go 0

stepMeanInt ::
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
stepMeanInt gBuf v sAcc cAcc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            s <- VUM.unsafeRead sAcc g
            c <- VUM.unsafeRead cAcc g
            VUM.unsafeWrite sAcc g (s + VU.unsafeIndex v (lo + j))
            VUM.unsafeWrite cAcc g (c + 1)
            go (j + 1)

stepMeanDbl ::
    VUM.MVector s Int ->
    VUM.MVector s Double ->
    NumericSource ->
    VUM.MVector s Double ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
stepMeanDbl gBuf _ (SrcDouble v) sAcc cAcc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            s <- VUM.unsafeRead sAcc g
            c <- VUM.unsafeRead cAcc g
            VUM.unsafeWrite sAcc g (s + VU.unsafeIndex v (lo + j))
            VUM.unsafeWrite cAcc g (c + 1)
            go (j + 1)
stepMeanDbl gBuf vBuf src sAcc cAcc !lo !hi = do
    evalNumSourceMorsel src vBuf lo hi
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = do
                g <- VUM.unsafeRead gBuf j
                x <- VUM.unsafeRead vBuf j
                s <- VUM.unsafeRead sAcc g
                c <- VUM.unsafeRead cAcc g
                VUM.unsafeWrite sAcc g (s + x)
                VUM.unsafeWrite cAcc g (c + 1)
                go (j + 1)
    go 0

stepExtremaInt ::
    Bool ->
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
stepExtremaInt !isMin gBuf v acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            cur <- VUM.unsafeRead acc g
            let !x = VU.unsafeIndex v (lo + j)
            VUM.unsafeWrite acc g (if isMin then min cur x else max cur x)
            go (j + 1)

minDbl :: Double -> Double -> Double
minDbl !a !b
    | isNaN a || isNaN b = 0 / 0
    | a <= b = a
    | otherwise = b
{-# INLINE minDbl #-}

maxDbl :: Double -> Double -> Double
maxDbl !a !b
    | isNaN a || isNaN b = 0 / 0
    | a >= b = a
    | otherwise = b
{-# INLINE maxDbl #-}

stepExtremaDbl ::
    Bool ->
    VUM.MVector s Int ->
    VUM.MVector s Double ->
    NumericSource ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
stepExtremaDbl !isMin gBuf _ (SrcDouble v) acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            cur <- VUM.unsafeRead acc g
            let !x = VU.unsafeIndex v (lo + j)
            VUM.unsafeWrite acc g (if isMin then minDbl cur x else maxDbl cur x)
            go (j + 1)
stepExtremaDbl !isMin gBuf vBuf src acc !lo !hi = do
    evalNumSourceMorsel src vBuf lo hi
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = do
                g <- VUM.unsafeRead gBuf j
                x <- VUM.unsafeRead vBuf j
                cur <- VUM.unsafeRead acc g
                VUM.unsafeWrite acc g (if isMin then minDbl cur x else maxDbl cur x)
                go (j + 1)
    go 0

stepWelford ::
    VUM.MVector s Int ->
    VUM.MVector s Double ->
    NumericSource ->
    VUM.MVector s Int ->
    VUM.MVector s Double ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
stepWelford gBuf _ (SrcDouble v) cAcc muAcc m2Acc !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            g <- VUM.unsafeRead gBuf j
            c <- VUM.unsafeRead cAcc g
            mu <- VUM.unsafeRead muAcc g
            mm <- VUM.unsafeRead m2Acc g
            let !x = VU.unsafeIndex v (lo + j)
                !c' = c + 1
                !delta = x - mu
                !mu' = mu + delta / fromIntegral c'
                !mm' = mm + delta * (x - mu')
            VUM.unsafeWrite cAcc g c'
            VUM.unsafeWrite muAcc g mu'
            VUM.unsafeWrite m2Acc g mm'
            go (j + 1)
stepWelford gBuf vBuf src cAcc muAcc m2Acc !lo !hi = do
    evalNumSourceMorsel src vBuf lo hi
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = do
                g <- VUM.unsafeRead gBuf j
                x <- VUM.unsafeRead vBuf j
                c <- VUM.unsafeRead cAcc g
                mu <- VUM.unsafeRead muAcc g
                mm <- VUM.unsafeRead m2Acc g
                let !c' = c + 1
                    !delta = x - mu
                    !mu' = mu + delta / fromIntegral c'
                    !mm' = mm + delta * (x - mu')
                VUM.unsafeWrite cAcc g c'
                VUM.unsafeWrite muAcc g mu'
                VUM.unsafeWrite m2Acc g mm'
                go (j + 1)
    go 0

insertTopKSlot ::
    (VU.Unbox a, Ord a) =>
    Bool -> Int -> VUM.MVector s a -> Int -> Int -> a -> ST s Int
insertTopKSlot !largest !k buf !base !cnt !x
    | cnt == k = do
        lastV <- VUM.unsafeRead buf (base + k - 1)
        if not (wins x lastV)
            then pure k
            else shiftInsert (k - 1) >> pure k
    | otherwise = shiftInsert cnt >> pure (cnt + 1)
  where
    wins a b = if largest then a > b else a < b
    shiftInsert !j
        | j <= 0 = VUM.unsafeWrite buf base x
        | otherwise = do
            prev <- VUM.unsafeRead buf (base + j - 1)
            if wins prev x
                then VUM.unsafeWrite buf (base + j) x
                else do
                    VUM.unsafeWrite buf (base + j) prev
                    shiftInsert (j - 1)
{-# INLINE insertTopKSlot #-}

stepTopKDbl ::
    Bool ->
    Int ->
    VUM.MVector s Int ->
    VU.Vector Double ->
    VUM.MVector s Double ->
    VUM.MVector s Word8 ->
    Int ->
    Int ->
    ST s ()
stepTopKDbl !largest !k gBuf v buf cnt !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !x = VU.unsafeIndex v (lo + j)
            if isNaN x
                then go (j + 1)
                else do
                    g <- VUM.unsafeRead gBuf j
                    cW <- VUM.unsafeRead cnt g
                    let !c = fromIntegral cW :: Int
                    c' <- insertTopKSlot largest k buf (g * k) c x
                    when (c' /= c) $ VUM.unsafeWrite cnt g (fromIntegral c')
                    go (j + 1)

stepTopKInt ::
    Bool ->
    Int ->
    VUM.MVector s Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    VUM.MVector s Word8 ->
    Int ->
    Int ->
    ST s ()
stepTopKInt !largest !k gBuf v buf cnt !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !x = VU.unsafeIndex v (lo + j)
            g <- VUM.unsafeRead gBuf j
            cW <- VUM.unsafeRead cnt g
            let !c = fromIntegral cW :: Int
            c' <- insertTopKSlot largest k buf (g * k) c x
            when (c' /= c) $ VUM.unsafeWrite cnt g (fromIntegral c')
            go (j + 1)

-- * Parallel Merge Kernels (compacting over @activeCodes@)

groupSlices :: Int -> [(Int, Int)]
groupSlices = chunksFor 4096

mergeSumInt :: VU.Vector Int -> [WorkerAcc] -> VU.Vector Int
mergeSumInt active was =
    let !nGroups = VU.length active
        vs = [v | WAInt v <- was]
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !c = VU.unsafeIndex active i
                                    addAll !acc [] = acc
                                    addAll !acc (v : rest) = addAll (acc + VU.unsafeIndex v c) rest
                                VUM.unsafeWrite out (i - glo) (addAll 0 vs)
                                go (i + 1)
                    go glo
                    pure out

mergeSumDbl :: VU.Vector Int -> [WorkerAcc] -> VU.Vector Double
mergeSumDbl active was =
    let !nGroups = VU.length active
        vs = [v | WADbl v <- was]
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !c = VU.unsafeIndex active i
                                    addAll !acc [] = acc
                                    addAll !acc (v : rest) = addAll (acc + VU.unsafeIndex v c) rest
                                VUM.unsafeWrite out (i - glo) (addAll 0.0 vs)
                                go (i + 1)
                    go glo
                    pure out

mergeMeanInt :: VU.Vector Int -> [WorkerAcc] -> VU.Vector Double
mergeMeanInt active was =
    let !nGroups = VU.length active
        pairs = [(s, c) | WAMeanInt s c <- was]
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !code = VU.unsafeIndex active i
                                    foldP !ts !tc [] = (ts, tc)
                                    foldP !ts !tc ((sv, cv) : rest) =
                                        foldP (ts + VU.unsafeIndex sv code) (tc + VU.unsafeIndex cv code) rest
                                    (!ts, !tc) = foldP 0 0 pairs
                                VUM.unsafeWrite
                                    out
                                    (i - glo)
                                    (if tc == 0 then 0 / 0 else fromIntegral ts / fromIntegral tc)
                                go (i + 1)
                    go glo
                    pure out

mergeMean :: VU.Vector Int -> [WorkerAcc] -> VU.Vector Double
mergeMean active was =
    let !nGroups = VU.length active
        pairs = [(s, c) | WAMean s c <- was]
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !code = VU.unsafeIndex active i
                                    foldP !ts !tc [] = (ts, tc)
                                    foldP !ts !tc ((sv, cv) : rest) =
                                        foldP (ts + VU.unsafeIndex sv code) (tc + VU.unsafeIndex cv code) rest
                                    (!ts, !tc) = foldP 0.0 0 pairs
                                VUM.unsafeWrite
                                    out
                                    (i - glo)
                                    (if tc == 0 then 0 / 0 else ts / fromIntegral tc)
                                go (i + 1)
                    go glo
                    pure out

mergeExtremaInt :: Bool -> VU.Vector Int -> [WorkerAcc] -> VU.Vector Int
mergeExtremaInt isMin active was =
    let !nGroups = VU.length active
        vs = [v | WAInt v <- was]
        !seed = if isMin then maxBound else minBound
        combine a b = if isMin then min a b else max a b
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !code = VU.unsafeIndex active i
                                    foldAll !acc [] = acc
                                    foldAll !acc (v : rest) = foldAll (combine acc (VU.unsafeIndex v code)) rest
                                VUM.unsafeWrite out (i - glo) (foldAll seed vs)
                                go (i + 1)
                    go glo
                    pure out

mergeExtremaDbl :: Bool -> VU.Vector Int -> [WorkerAcc] -> VU.Vector Double
mergeExtremaDbl isMin active was =
    let !nGroups = VU.length active
        vs = [v | WADbl v <- was]
        !seed = if isMin then 1 / 0 else negate (1 / 0)
        combine a b = if isMin then minDbl a b else maxDbl a b
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !code = VU.unsafeIndex active i
                                    foldAll !acc [] = acc
                                    foldAll !acc (v : rest) = foldAll (combine acc (VU.unsafeIndex v code)) rest
                                VUM.unsafeWrite out (i - glo) (foldAll seed vs)
                                go (i + 1)
                    go glo
                    pure out

mergeWelford :: Bool -> VU.Vector Int -> [WorkerAcc] -> VU.Vector Double
mergeWelford takeSqrt active was =
    let !nGroups = VU.length active
        triples = [(c, mu, mm) | WAVar c mu mm <- was]
     in concatUnboxed $
            parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                VU.create $ do
                    out <- VUM.unsafeNew (ghi - glo)
                    let go !i
                            | i >= ghi = pure ()
                            | otherwise = do
                                let !code = VU.unsafeIndex active i
                                    combine !na !ma !m2a [] = (na, m2a)
                                    combine !na !ma !m2a ((cv, muv, m2v) : rest) =
                                        let !nb = VU.unsafeIndex cv code
                                         in if nb == 0
                                                then combine na ma m2a rest
                                                else
                                                    let !mb = VU.unsafeIndex muv code
                                                        !m2b = VU.unsafeIndex m2v code
                                                     in if na == 0
                                                            then combine nb mb m2b rest
                                                            else
                                                                let !nt = na + nb
                                                                    !delta = mb - ma
                                                                    !mt = ma + delta * (fromIntegral nb / fromIntegral nt)
                                                                    !m2t =
                                                                        m2a
                                                                            + m2b
                                                                            + delta * delta * (fromIntegral na * fromIntegral nb / fromIntegral nt)
                                                                 in combine nt mt m2t rest
                                    (!cnt, !m2) = combine 0 0 0 triples
                                    !var = if cnt < 2 then 0 else m2 / fromIntegral (cnt - 1)
                                VUM.unsafeWrite out (i - glo) (if takeSqrt then sqrt var else var)
                                go (i + 1)
                    go glo
                    pure out

forceListVec :: V.Vector [a] -> ()
forceListVec = V.foldr (flip (foldr pseq)) ()

mergeTopKDbl :: Bool -> Int -> VU.Vector Int -> [WorkerAcc] -> V.Vector [Double]
mergeTopKDbl largest k active was =
    let !nGroups = VU.length active
        workers = [(b, c) | WATopKDbl _ b c <- was]
     in V.concat $
            parChunksWith forceListVec (groupSlices nGroups) $ \ !glo !ghi ->
                V.generate (ghi - glo) $ \off ->
                    let !code = VU.unsafeIndex active (glo + off)
                     in runST $ do
                            buf <- VUM.unsafeNew (max 1 k)
                            let drain !cnt [] = pure cnt
                                drain !cnt ((wb, wc) : rest) = do
                                    let !wcnt = fromIntegral (VU.unsafeIndex wc code) :: Int
                                        !base = code * k
                                        ins !j !c
                                            | j >= wcnt = pure c
                                            | otherwise = do
                                                c' <- insertTopKSlot largest k buf 0 c (VU.unsafeIndex wb (base + j))
                                                ins (j + 1) c'
                                    cnt' <- ins 0 cnt
                                    drain cnt' rest
                            !finalCnt <- drain 0 workers
                            let toList 0 acc = pure acc
                                toList !j acc = do
                                    x <- VUM.unsafeRead buf (j - 1)
                                    toList (j - 1) (x : acc)
                            toList finalCnt []

mergeTopKInt :: Bool -> Int -> VU.Vector Int -> [WorkerAcc] -> V.Vector [Int]
mergeTopKInt largest k active was =
    let !nGroups = VU.length active
        workers = [(b, c) | WATopKInt _ b c <- was]
     in V.concat $
            parChunksWith forceListVec (groupSlices nGroups) $ \ !glo !ghi ->
                V.generate (ghi - glo) $ \off ->
                    let !code = VU.unsafeIndex active (glo + off)
                     in runST $ do
                            buf <- VUM.unsafeNew (max 1 k)
                            let drain !cnt [] = pure cnt
                                drain !cnt ((wb, wc) : rest) = do
                                    let !wcnt = fromIntegral (VU.unsafeIndex wc code) :: Int
                                        !base = code * k
                                        ins !j !c
                                            | j >= wcnt = pure c
                                            | otherwise = do
                                                c' <- insertTopKSlot largest k buf 0 c (VU.unsafeIndex wb (base + j))
                                                ins (j + 1) c'
                                    cnt' <- ins 0 cnt
                                    drain cnt' rest
                            !finalCnt <- drain 0 workers
                            let toList 0 acc = pure acc
                                toList !j acc = do
                                    x <- VUM.unsafeRead buf (j - 1)
                                    toList (j - 1) (x : acc)
                            toList finalCnt []

-- * Direct Radix-Partitioned Payload Median (Zero vis/offs, Zero 80 MB STLB

data MedPart = MedPart
    { mpOffs :: !(VU.Vector Int)
    , mpCodes :: !(VU.Vector Int32)
    , mpVals :: !(VU.Vector Double)
    }

forceMedPart :: MedPart -> ()
forceMedPart (MedPart o c v) = o `pseq` c `pseq` v `pseq` ()

-- | Compute exact group medians over 'DenseKeyDomain' by radix-partitioning
radixDenseMedian ::
    Int ->
    Int ->
    [DenseField] ->
    VU.Vector Double ->
    (VU.Vector Int, Column)
radixDenseMedian !nRows !domain fields vals
    | nRows <= 0 || domain <= 0 =
        (VU.empty, fromUnboxedVector (VU.empty :: VU.Vector Double))
    | otherwise =
        let !nBuckets = min domain (max 1 (min 256 (capabilities * 16)))
            !shift = max 0 (ceilLog2 domain - ceilLog2 nBuckets)
            !actualBuckets = ((domain - 1) `unsafeShiftR` shift) + 1
            rowSlices
                | not (shouldParallelize parThreshold nRows) = [(0, nRows)]
                | otherwise = chunksFor parThreshold nRows
            -- Phase 1: Sequential scan of vals + L1 morsel key encoding ->
            parts = parChunksWith forceMedPart rowSlices $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    gBuf <- VUM.unsafeNew streamBlockSize
                    hist <- VUM.replicate actualBuckets (0 :: Int)
                    let countBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + streamBlockSize)
                                    !bLen = bHi - bLo
                                encodeDenseMorsel fields gBuf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            c <- VUM.unsafeRead gBuf j
                                            VUM.unsafeModify hist (+ 1) (c `unsafeShiftR` shift)
                                            go (j + 1)
                                go 0
                                countBlocks bHi
                    countBlocks lo
                    offs <- VUM.unsafeNew (actualBuckets + 1)
                    let scan !b !acc
                            | b >= actualBuckets = VUM.unsafeWrite offs actualBuckets acc
                            | otherwise = do
                                VUM.unsafeWrite offs b acc
                                cnt <- VUM.unsafeRead hist b
                                VUM.unsafeWrite hist b acc
                                scan (b + 1) (acc + cnt)
                    scan 0 0
                    pCodes <- VUM.unsafeNew len
                    pVals <- VUM.unsafeNew len
                    let scatterBlocks !bLo
                            | bLo >= hi = pure ()
                            | otherwise = do
                                let !bHi = min hi (bLo + streamBlockSize)
                                    !bLen = bHi - bLo
                                encodeDenseMorsel fields gBuf bLo bHi
                                let go !j
                                        | j >= bLen = pure ()
                                        | otherwise = do
                                            c <- VUM.unsafeRead gBuf j
                                            let !b = c `unsafeShiftR` shift
                                            pos <- VUM.unsafeRead hist b
                                            VUM.unsafeWrite hist b (pos + 1)
                                            VUM.unsafeWrite pCodes pos (fromIntegral c :: Int32)
                                            VUM.unsafeWrite pVals pos (VU.unsafeIndex vals (bLo + j))
                                            go (j + 1)
                                go 0
                                scatterBlocks bHi
                    scatterBlocks lo
                    MedPart
                        <$> VU.unsafeFreeze offs
                        <*> VU.unsafeFreeze pCodes
                        <*> VU.unsafeFreeze pVals

            -- Phase 2: Per-bucket contiguous counting-sort of Double payloads +
            bucketResults = parIndicesWith rwhnfUnit actualBuckets $ \ !b ->
                let !cLo = b `unsafeShiftL` shift
                    !cHi = min domain ((b + 1) `unsafeShiftL` shift)
                    !cSpan = cHi - cLo
                    !bTotal =
                        sum
                            [ VU.unsafeIndex (mpOffs p) (b + 1) - VU.unsafeIndex (mpOffs p) b
                            | p <- parts
                            ]
                 in if bTotal <= 0 || cSpan <= 0
                        then (VU.empty, VU.empty)
                        else runST $ do
                            cnts <- VUM.replicate cSpan (0 :: Int)
                            let countP [] = pure ()
                                countP (p : ps) = do
                                    let !s = VU.unsafeIndex (mpOffs p) b
                                        !e = VU.unsafeIndex (mpOffs p) (b + 1)
                                        !cs = mpCodes p
                                        go !i
                                            | i >= e = pure ()
                                            | otherwise = do
                                                let !lc = fromIntegral (VU.unsafeIndex cs i) - cLo
                                                VUM.unsafeModify cnts (+ 1) lc
                                                go (i + 1)
                                    go s
                                    countP ps
                            countP parts
                            -- Prefix scan -> group payload offsets within
                            gOffs <- VUM.unsafeNew (cSpan + 1)
                            let scanG !k !acc
                                    | k >= cSpan = VUM.unsafeWrite gOffs cSpan acc
                                    | otherwise = do
                                        VUM.unsafeWrite gOffs k acc
                                        c <- VUM.unsafeRead cnts k
                                        VUM.unsafeWrite cnts k acc
                                        scanG (k + 1) (acc + c)
                            scanG 0 0
                            -- Scatter Double payloads contiguously into
                            payload <- VUM.unsafeNew bTotal
                            let scatterP [] = pure ()
                                scatterP (p : ps) = do
                                    let !s = VU.unsafeIndex (mpOffs p) b
                                        !e = VU.unsafeIndex (mpOffs p) (b + 1)
                                        !cs = mpCodes p
                                        !vs = mpVals p
                                        go !i
                                            | i >= e = pure ()
                                            | otherwise = do
                                                let !lc = fromIntegral (VU.unsafeIndex cs i) - cLo
                                                pos <- VUM.unsafeRead cnts lc
                                                VUM.unsafeWrite cnts lc (pos + 1)
                                                VUM.unsafeWrite payload pos (VU.unsafeIndex vs i)
                                                go (i + 1)
                                    go s
                                    scatterP ps
                            scatterP parts
                            -- Run VA.select in-place on each active group's
                            outCodes <- VUM.unsafeNew cSpan
                            outMeds <- VUM.unsafeNew cSpan
                            let evalG !k !nAct
                                    | k >= cSpan = pure nAct
                                    | otherwise = do
                                        s <- VUM.unsafeRead gOffs k
                                        e <- VUM.unsafeRead gOffs (k + 1)
                                        let !len = e - s
                                        if len <= 0
                                            then evalG (k + 1) nAct
                                            else do
                                                let sl = VUM.unsafeSlice s len payload
                                                hasNaN <- sliceHasNaN sl len
                                                med <-
                                                    if hasNaN
                                                        then pure (0 / 0)
                                                        else do
                                                            let !mid = len `div` 2
                                                            VA.select sl (mid + 1)
                                                            hiV <- VUM.unsafeRead sl mid
                                                            if odd len
                                                                then pure hiV
                                                                else do
                                                                    loV <- maxInPrefix sl mid
                                                                    pure ((hiV + loV) / 2)
                                                VUM.unsafeWrite outCodes nAct (cLo + k)
                                                VUM.unsafeWrite outMeds nAct med
                                                evalG (k + 1) (nAct + 1)
                            !nAct <- evalG 0 0
                            fc <- VU.unsafeFreeze (VUM.unsafeSlice 0 nAct outCodes)
                            fm <- VU.unsafeFreeze (VUM.unsafeSlice 0 nAct outMeds)
                            pure (fc, fm)

            !allCodes = concatUnboxed (map fst bucketResults)
            !allMeds = concatUnboxed (map snd bucketResults)
         in (allCodes, fromUnboxedVector allMeds)
{-# NOINLINE radixDenseMedian #-}

ceilLog2 :: Int -> Int
ceilLog2 x
    | x <= 1 = 0
    | otherwise = 64 - countLeadingZeros (x - 1)

sliceHasNaN :: VUM.MVector s Double -> Int -> ST s Bool
sliceHasNaN v !len = go 0
  where
    go !i
        | i >= len = pure False
        | otherwise = do
            x <- VUM.unsafeRead v i
            if isNaN x then pure True else go (i + 1)

maxInPrefix :: VUM.MVector s Double -> Int -> ST s Double
maxInPrefix v !end = go 0 (negate (1 / 0))
  where
    go !i !mx
        | i >= end = pure mx
        | otherwise = do
            x <- VUM.unsafeRead v i
            go (i + 1) (max mx x)
