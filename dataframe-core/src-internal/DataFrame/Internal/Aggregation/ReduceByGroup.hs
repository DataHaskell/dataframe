{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Engine 2: Group-blocked parallel slice reducer over 'GroupToRowsPartition'.
module DataFrame.Internal.Aggregation.ReduceByGroup (
    runReduceByGroup,
) where

import Control.Monad.ST (ST, runST)
import qualified Data.List as L
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import GHC.Conc (pseq)

import DataFrame.Internal.Aggregation.Kernel.Distinct (countDistinctGroupsWith)
import DataFrame.Internal.Aggregation.Plan (
    AggSpec (..),
    NumericSource (..),
    cleanDoubleVector,
    evalNumSourceAt,
 )
import qualified DataFrame.Internal.Algorithms.Sort as VA
import DataFrame.Internal.Column (
    Column (..),
    LogicalType (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    fromUnboxedVector,
    fromVector,
    gatherPhysical,
    indexVecAt,
    packedBytesSlice,
    sliceCmpBytes,
 )
import DataFrame.Internal.Column.Bits (BitSlice, testBitSlice)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    concatBoxed,
    concatUnboxed,
    parBoundsWith,
    parGenerateUnboxedInline,
 )
import DataFrame.Internal.Grouping.Partition (
    groupRangeBounds,
 )
import DataFrame.Internal.Grouping.Partitioned (rtgFromVisOffs)

-- | Frozen per-chunk output produced by one 'SliceOp' over @[gs, ge)@.
data ChunkOut
    = COInt !(VU.Vector Int)
    | CODbl !(VU.Vector Double)
    | COListDbl !(V.Vector [Double])
    | COListInt !(V.Vector [Int])
    | COPassthrough

forceListVec :: V.Vector [a] -> ()
forceListVec !v = V.foldl' (\() xs -> forceList xs) () v
  where
    forceList [] = ()
    forceList (!_ : rest) = forceList rest

forceChunkOuts :: [ChunkOut] -> ()
forceChunkOuts = foldr (\c acc -> forceOne c `pseq` acc) ()
  where
    forceOne (COInt v) = v `pseq` ()
    forceOne (CODbl v) = v `pseq` ()
    forceOne (COListDbl v) = forceListVec v
    forceOne (COListInt v) = forceListVec v
    forceOne COPassthrough = ()

-- | Group-block batch size for vectorized 'SliceOp' dispatch (amortizes closure
groupBlockSize :: Int
groupBlockSize = 256

data SliceOp = SliceOp
    { sopOpen ::
        forall s.
        Int ->
        Int ->
        ST s (Int -> Int -> Int -> ST s (), ST s ChunkOut)
    -- ^ @(sliceLen, maxGroupLen) -> (stepGroupBlock gs gLo gHi, freeze)@
    , sopFinish :: [ChunkOut] -> Column
    }

-- | Execute any mix of Tier 1 and Tier 2 specs over Way B @(groupedRows
runReduceByGroup ::
    Int -> Int -> VU.Vector Int -> VU.Vector Int -> [AggSpec] -> [Column]
runReduceByGroup _ _ _ _ [] = []
runReduceByGroup !nRows !nGroups vis offs specs
    | nGroups <= 0 = map emptyResultFor specs
    | [SpecCountAll] <- specs =
        [ fromUnboxedVector $
            parGenerateUnboxedInline
                nGroups
                (\g -> VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g)
        ]
    | all isCountDistinctSpec specs = [sopFinish op [] | op <- ops]
    | otherwise =
        let workerChunks =
                parBoundsWith forceChunkOuts caps bounds $ \ !gs !ge ->
                    runST $ do
                        let !sliceLen = ge - gs
                            !maxLen = if needScratch then maxGroupLen offs gs ge else 1
                        opened <- mapM (\op -> sopOpen op sliceLen maxLen) ops
                        let steps = map fst opened
                            stepBlock !_ !_ [] = pure ()
                            stepBlock !gLo !gHi (fn : rest) =
                                fn gs gLo gHi >> stepBlock gLo gHi rest
                            runBlocks !gLo
                                | gLo >= ge = pure ()
                                | otherwise = do
                                    let !gHi = min ge (gLo + groupBlockSize)
                                    stepBlock gLo gHi steps
                                    runBlocks gHi
                        runBlocks gs
                        mapM snd opened
         in zipWith sopFinish ops (L.transpose workerChunks)
  where
    !caps = capabilities
    !bounds = groupRangeBounds offs nGroups caps
    !needScratch = any needsGroupScratch specs
    sharedRtg = rtgFromVisOffs nRows vis offs
    ops = map (compileSliceOp nRows nGroups vis offs sharedRtg) specs
{-# NOINLINE runReduceByGroup #-}

needsGroupScratch :: AggSpec -> Bool
needsGroupScratch (SpecMedian _) = True
needsGroupScratch (SpecVarDouble _ (SrcDouble _)) = True
needsGroupScratch _ = False

isCountDistinctSpec :: AggSpec -> Bool
isCountDistinctSpec (SpecCountDistinct _) = True
isCountDistinctSpec _ = False

emptyResultFor :: AggSpec -> Column
emptyResultFor = \case
    SpecCountAll -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecCountValid _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecSumInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecMinInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecMaxInt _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecCountDistinct _ -> fromUnboxedVector (VU.empty :: VU.Vector Int)
    SpecTopKDouble{} -> fromVector (V.empty :: V.Vector [Double])
    SpecTopKSliceDouble{} -> fromVector (V.empty :: V.Vector [Double])
    SpecTopKInt{} -> fromVector (V.empty :: V.Vector [Int])
    SpecTopKSliceInt{} -> fromVector (V.empty :: V.Vector [Int])
    SpecTextExtrema _ pa -> Column LText (gatherPhysical VU.empty pa)
    _ -> fromUnboxedVector (VU.empty :: VU.Vector Double)

concatIntChunks :: [ChunkOut] -> VU.Vector Int
concatIntChunks cs = concatUnboxed [v | COInt v <- cs]

concatDblChunks :: [ChunkOut] -> VU.Vector Double
concatDblChunks cs = concatUnboxed [v | CODbl v <- cs]

mkIntBlockOp :: VU.Vector Int -> (Int -> Int -> Int) -> SliceOp
mkIntBlockOp offs reduceGroup =
    SliceOp
        ( \ !sliceLen _ -> do
            out <- VUM.unsafeNew sliceLen
            let step !gs !gLo !gHi = go gLo
                  where
                    go !g
                        | g >= gHi = pure ()
                        | otherwise = do
                            let !s = VU.unsafeIndex offs g
                                !e = VU.unsafeIndex offs (g + 1)
                            VUM.unsafeWrite out (g - gs) (reduceGroup s e)
                            go (g + 1)
            pure (step, COInt <$> VU.unsafeFreeze out)
        )
        (fromUnboxedVector . concatIntChunks)
{-# INLINE mkIntBlockOp #-}

mkDblBlockOp :: VU.Vector Int -> (Int -> Int -> Double) -> SliceOp
mkDblBlockOp offs reduceGroup =
    SliceOp
        ( \ !sliceLen _ -> do
            out <- VUM.unsafeNew sliceLen
            let step !gs !gLo !gHi = go gLo
                  where
                    go !g
                        | g >= gHi = pure ()
                        | otherwise = do
                            let !s = VU.unsafeIndex offs g
                                !e = VU.unsafeIndex offs (g + 1)
                            VUM.unsafeWrite out (g - gs) (reduceGroup s e)
                            go (g + 1)
            pure (step, CODbl <$> VU.unsafeFreeze out)
        )
        (fromUnboxedVector . concatDblChunks)
{-# INLINE mkDblBlockOp #-}

compileSliceOp ::
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    AggSpec ->
    SliceOp
compileSliceOp !nRows !nGroups vis offs sharedRtg = \case
    SpecCountAll ->
        mkIntBlockOp offs (\ !s !e -> e - s)
    SpecCountValid bs ->
        mkIntBlockOp offs (countValidGroup bs vis)
    SpecSumInt v ->
        mkIntBlockOp offs (sumIntGroup v vis)
    SpecSumDouble (SrcDouble v) ->
        mkDblBlockOp offs (sumDblVecGroup v vis)
    SpecSumDouble (SrcInt v) ->
        mkDblBlockOp offs (\ !s !e -> fromIntegral (sumIntGroup v vis s e))
    SpecSumDouble src ->
        mkDblBlockOp offs (sumDblSrcGroup src vis)
    SpecMeanDouble (SrcDouble v) ->
        mkDblBlockOp offs $ \ !s !e ->
            let !cnt = e - s
             in if cnt == 0 then 0 / 0 else sumDblVecGroup v vis s e / fromIntegral cnt
    SpecMeanDouble (SrcInt v) ->
        mkDblBlockOp offs $ \ !s !e ->
            let !cnt = e - s
             in if cnt == 0
                    then 0 / 0
                    else fromIntegral (sumIntGroup v vis s e) / fromIntegral cnt
    SpecMeanDouble src ->
        mkDblBlockOp offs $ \ !s !e ->
            let !cnt = e - s
             in if cnt == 0 then 0 / 0 else sumDblSrcGroup src vis s e / fromIntegral cnt
    SpecMinInt v ->
        mkIntBlockOp offs (extremaIntGroup True v vis)
    SpecMaxInt v ->
        mkIntBlockOp offs (extremaIntGroup False v vis)
    SpecMinDouble (SrcDouble v) ->
        mkDblBlockOp offs (extremaDblVecGroup True v vis)
    SpecMinDouble src ->
        mkDblBlockOp offs (extremaDblSrcGroup True src vis)
    SpecMaxDouble (SrcDouble v) ->
        mkDblBlockOp offs (extremaDblVecGroup False v vis)
    SpecMaxDouble src ->
        mkDblBlockOp offs (extremaDblSrcGroup False src vis)
    SpecVarDouble takeSqrt (SrcDouble v) ->
        SliceOp
            ( \ !sliceLen !maxLen -> do
                scratch <- VUM.unsafeNew maxLen
                out <- VUM.unsafeNew sliceLen
                let step !gs !gLo !gHi = go gLo
                      where
                        go !g
                            | g >= gHi = pure ()
                            | otherwise = do
                                let !s = VU.unsafeIndex offs g
                                    !e = VU.unsafeIndex offs (g + 1)
                                !res <- varDblBufferedGroup takeSqrt v vis scratch s e
                                VUM.unsafeWrite out (g - gs) res
                                go (g + 1)
                pure (step, CODbl <$> VU.unsafeFreeze out)
            )
            (fromUnboxedVector . concatDblChunks)
    SpecVarDouble takeSqrt src ->
        mkDblBlockOp offs (varDblSrcGroup takeSqrt src vis)
    SpecMedian col ->
        case cleanDoubleVector col of
            Just vals ->
                SliceOp
                    ( \ !sliceLen !maxLen -> do
                        scratch <- VUM.unsafeNew maxLen
                        out <- VUM.unsafeNew sliceLen
                        let step !gs !gLo !gHi = go gLo
                              where
                                go !g
                                    | g >= gHi = pure ()
                                    | otherwise = do
                                        let !s = VU.unsafeIndex offs g
                                            !e = VU.unsafeIndex offs (g + 1)
                                        !med <- medianGroup vals vis scratch s e
                                        VUM.unsafeWrite out (g - gs) med
                                        go (g + 1)
                        pure (step, CODbl <$> VU.unsafeFreeze out)
                    )
                    (fromUnboxedVector . concatDblChunks)
            Nothing -> error "ReduceByGroup: SpecMedian expected clean numeric column"
    SpecTopKDouble largest k v ->
        compileTopKDbl largest k v vis offs
    SpecTopKSliceDouble largest k v ->
        compileTopKDbl largest k v vis offs
    SpecTopKInt largest k v ->
        compileTopKInt largest k v vis offs
    SpecTopKSliceInt largest k v ->
        compileTopKInt largest k v vis offs
    SpecTextExtrema isMax pa ->
        let !cmpSlices = mkTextSliceCmp isMax pa
         in SliceOp
                ( \ !sliceLen _ -> do
                    out <- VUM.unsafeNew sliceLen
                    let step !gs !gLo !gHi = go gLo
                          where
                            go !g
                                | g >= gHi = pure ()
                                | otherwise = do
                                    let !s = VU.unsafeIndex offs g
                                        !e = VU.unsafeIndex offs (g + 1)
                                    VUM.unsafeWrite out (g - gs) (textExtremaGroup cmpSlices vis s e)
                                    go (g + 1)
                    pure (step, COInt <$> VU.unsafeFreeze out)
                )
                (\cs -> Column LText (gatherPhysical (concatIntChunks cs) pa))
    SpecCountDistinct col ->
        let distinctCol =
                case countDistinctGroupsWith nRows (VU.unsafeIndex sharedRtg) nGroups col of
                    Just counts -> fromUnboxedVector counts
                    Nothing -> error "ReduceByGroup: countDistinct rejected planned column"
         in SliceOp
                (\_ _ -> pure (\_ _ _ -> pure (), pure COPassthrough))
                (const distinctCol)

-- * Per-Group Slice Kernels

countValidGroup :: BitSlice -> VU.Vector Int -> Int -> Int -> Int
countValidGroup bs vis !s !e = loop s 0
  where
    loop !pos !acc
        | pos >= e = acc
        | testBitSlice bs (VU.unsafeIndex vis pos) = loop (pos + 1) (acc + 1)
        | otherwise = loop (pos + 1) acc
{-# INLINE countValidGroup #-}

sumIntGroup :: VU.Vector Int -> VU.Vector Int -> Int -> Int -> Int
sumIntGroup v vis !s !e = loop s 0
  where
    loop !pos !acc
        | pos >= e = acc
        | otherwise = loop (pos + 1) (acc + VU.unsafeIndex v (VU.unsafeIndex vis pos))
{-# INLINE sumIntGroup #-}

sumDblVecGroup :: VU.Vector Double -> VU.Vector Int -> Int -> Int -> Double
sumDblVecGroup v vis !s !e = loop s 0.0
  where
    loop !pos !acc
        | pos >= e = acc
        | otherwise = loop (pos + 1) (acc + VU.unsafeIndex v (VU.unsafeIndex vis pos))
{-# INLINE sumDblVecGroup #-}

sumDblSrcGroup :: NumericSource -> VU.Vector Int -> Int -> Int -> Double
sumDblSrcGroup src vis !s !e = loop s 0.0
  where
    loop !pos !acc
        | pos >= e = acc
        | otherwise =
            loop (pos + 1) (acc + evalNumSourceAt src (VU.unsafeIndex vis pos))
{-# INLINE sumDblSrcGroup #-}

extremaIntGroup :: Bool -> VU.Vector Int -> VU.Vector Int -> Int -> Int -> Int
extremaIntGroup !isMin v vis !s !e = loop s seed
  where
    !seed = if isMin then maxBound else minBound
    loop !pos !acc
        | pos >= e = acc
        | otherwise =
            let !x = VU.unsafeIndex v (VU.unsafeIndex vis pos)
             in loop (pos + 1) (if isMin then min acc x else max acc x)
{-# INLINE extremaIntGroup #-}

-- | Commutative, NaN-propagating Double min/max (order-independent).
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

extremaDblVecGroup ::
    Bool -> VU.Vector Double -> VU.Vector Int -> Int -> Int -> Double
extremaDblVecGroup !isMin v vis !s !e = loop s seed
  where
    !seed = if isMin then 1 / 0 else negate (1 / 0)
    loop !pos !acc
        | pos >= e = acc
        | otherwise =
            let !x = VU.unsafeIndex v (VU.unsafeIndex vis pos)
             in loop (pos + 1) (if isMin then minDbl acc x else maxDbl acc x)
{-# INLINE extremaDblVecGroup #-}

extremaDblSrcGroup ::
    Bool -> NumericSource -> VU.Vector Int -> Int -> Int -> Double
extremaDblSrcGroup !isMin src vis !s !e = loop s seed
  where
    !seed = if isMin then 1 / 0 else negate (1 / 0)
    loop !pos !acc
        | pos >= e = acc
        | otherwise =
            let !x = evalNumSourceAt src (VU.unsafeIndex vis pos)
             in loop (pos + 1) (if isMin then minDbl acc x else maxDbl acc x)
{-# INLINE extremaDblSrcGroup #-}

-- | Two-pass sample variance/stddev using a single L1-buffered gather of
varDblBufferedGroup ::
    Bool ->
    VU.Vector Double ->
    VU.Vector Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s Double
varDblBufferedGroup !takeSqrt v vis scratch !s !e
    | cnt < 2 = pure 0.0
    | otherwise = do
        let fillSum !pos !j !acc
                | pos >= e = pure acc
                | otherwise = do
                    let !x = VU.unsafeIndex v (VU.unsafeIndex vis pos)
                    VUM.unsafeWrite scratch j x
                    fillSum (pos + 1) (j + 1) (acc + x)
        !total <- fillSum s 0 0.0
        let !mu = total / fromIntegral cnt
            sqLoop !j !acc
                | j >= cnt = pure acc
                | otherwise = do
                    x <- VUM.unsafeRead scratch j
                    let !d = x - mu
                    sqLoop (j + 1) (acc + d * d)
        !ss <- sqLoop 0 0.0
        let !var = ss / fromIntegral (cnt - 1)
        pure (if takeSqrt then sqrt var else var)
  where
    !cnt = e - s
{-# INLINE varDblBufferedGroup #-}

varDblSrcGroup :: Bool -> NumericSource -> VU.Vector Int -> Int -> Int -> Double
varDblSrcGroup !takeSqrt src vis !s !e
    | cnt < 2 = 0.0
    | otherwise =
        let !mu = sumDblSrcGroup src vis s e / fromIntegral cnt
            sqLoop !pos !acc
                | pos >= e = acc
                | otherwise =
                    let !d = evalNumSourceAt src (VU.unsafeIndex vis pos) - mu
                     in sqLoop (pos + 1) (acc + d * d)
            !var = sqLoop s 0.0 / fromIntegral (cnt - 1)
         in if takeSqrt then sqrt var else var
  where
    !cnt = e - s
{-# INLINE varDblSrcGroup #-}

maxGroupLen :: VU.Vector Int -> Int -> Int -> Int
maxGroupLen offs gs ge = go gs 1
  where
    go !g !mx
        | g >= ge = mx
        | otherwise =
            let !len = VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g
             in go (g + 1) (max mx len)

medianGroup ::
    VU.Vector Double ->
    VU.Vector Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s Double
medianGroup vals vis scratch !s !e = do
    let !len = e - s
        fill !pos !j
            | pos >= e = pure False
            | otherwise = do
                let !x = VU.unsafeIndex vals (VU.unsafeIndex vis pos)
                if isNaN x
                    then pure True
                    else do
                        VUM.unsafeWrite scratch j x
                        fill (pos + 1) (j + 1)
    hasNaN <- fill s 0
    if len <= 0 || hasNaN
        then pure (0 / 0)
        else do
            let !mid = len `div` 2
            VA.select (VUM.unsafeSlice 0 len scratch) (mid + 1)
            hi <- VUM.unsafeRead scratch mid
            if odd len
                then pure hi
                else do
                    lo <- maxInPrefix scratch mid
                    pure ((hi + lo) / 2)
{-# INLINE medianGroup #-}

maxInPrefix :: VUM.MVector s Double -> Int -> ST s Double
maxInPrefix v !end = go 0 (negate (1 / 0))
  where
    go !i !mx
        | i >= end = pure mx
        | otherwise = do
            x <- VUM.unsafeRead v i
            go (i + 1) (max mx x)

compileTopKDbl ::
    Bool -> Int -> VU.Vector Double -> VU.Vector Int -> VU.Vector Int -> SliceOp
compileTopKDbl !largest !k vals vis offs =
    SliceOp
        ( \ !sliceLen _ -> do
            buf <- VUM.unsafeNew (max 1 k)
            out <- VBM.unsafeNew sliceLen
            let step !gs !gLo !gHi = go gLo
                  where
                    go !g
                        | g >= gHi = pure ()
                        | otherwise = do
                            let !s = VU.unsafeIndex offs g
                                !e = VU.unsafeIndex offs (g + 1)
                            lst <- topKGroup largest k isNaN vals vis buf s e
                            VBM.unsafeWrite out (g - gs) lst
                            go (g + 1)
            pure (step, COListDbl <$> V.unsafeFreeze out)
        )
        (\cs -> fromVector (concatBoxed [v | COListDbl v <- cs]))

compileTopKInt ::
    Bool -> Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int -> SliceOp
compileTopKInt !largest !k vals vis offs =
    SliceOp
        ( \ !sliceLen _ -> do
            buf <- VUM.unsafeNew (max 1 k)
            out <- VBM.unsafeNew sliceLen
            let step !gs !gLo !gHi = go gLo
                  where
                    go !g
                        | g >= gHi = pure ()
                        | otherwise = do
                            let !s = VU.unsafeIndex offs g
                                !e = VU.unsafeIndex offs (g + 1)
                            lst <- topKGroup largest k (const False) vals vis buf s e
                            VBM.unsafeWrite out (g - gs) lst
                            go (g + 1)
            pure (step, COListInt <$> V.unsafeFreeze out)
        )
        (\cs -> fromVector (concatBoxed [v | COListInt v <- cs]))

topKGroup ::
    forall a s.
    (VU.Unbox a, Ord a) =>
    Bool ->
    Int ->
    (a -> Bool) ->
    VU.Vector a ->
    VU.Vector Int ->
    VUM.MVector s a ->
    Int ->
    Int ->
    ST s [a]
topKGroup !largest !k skipPred vals vis buf !s !e
    | k <= 0 = pure []
    | otherwise = do
        let wins a b = if largest then a > b else a < b
            insertBuf !cnt !x
                | cnt == k = do
                    lastV <- VUM.unsafeRead buf (k - 1)
                    if not (wins x lastV)
                        then pure k
                        else shiftInsert (k - 1) x >> pure k
                | otherwise = shiftInsert cnt x >> pure (cnt + 1)
            shiftInsert !j !x
                | j <= 0 = VUM.unsafeWrite buf 0 x
                | otherwise = do
                    prev <- VUM.unsafeRead buf (j - 1)
                    if wins prev x
                        then VUM.unsafeWrite buf j x
                        else do
                            VUM.unsafeWrite buf j prev
                            shiftInsert (j - 1) x
            toListBuf 0 !acc = pure acc
            toListBuf !j !acc = do
                v <- VUM.unsafeRead buf (j - 1)
                toListBuf (j - 1) (v : acc)
            scan !pos !cnt
                | pos >= e = pure cnt
                | otherwise = do
                    let !x = VU.unsafeIndex vals (VU.unsafeIndex vis pos)
                    if skipPred x
                        then scan (pos + 1) cnt
                        else insertBuf cnt x >>= scan (pos + 1)
        cnt <- scan s 0
        toListBuf cnt []
{-# INLINE topKGroup #-}

mkTextSliceCmp :: Bool -> PhysicalArray -> (Int -> Int -> Bool)
mkTextSliceCmp !isMax pa =
    let sliceAt = case arrayStorage pa of
            PackedBytesStorage pb -> packedBytesSlice pb
            DictionaryStorage ixs _ vals
                | PackedBytesStorage pb <- arrayStorage vals ->
                    packedBytesSlice pb . indexVecAt ixs
            _ -> error "mkTextSliceCmp: expected PackedBytesStorage"
     in \ !i !j ->
            let (ai, !oi, !li) = sliceAt i
                (aj, !oj, !lj) = sliceAt j
                !ord = sliceCmpBytes ai oi li aj oj lj
             in if isMax then ord == GT else ord == LT

textExtremaGroup :: (Int -> Int -> Bool) -> VU.Vector Int -> Int -> Int -> Int
textExtremaGroup cmpSlices vis !s !e = loop (VU.unsafeIndex vis s) (s + 1)
  where
    loop !bestR !pos
        | pos >= e = bestR
        | otherwise =
            let !candR = VU.unsafeIndex vis pos
             in loop (if cmpSlices candR bestR then candR else bestR) (pos + 1)
{-# INLINE textExtremaGroup #-}
