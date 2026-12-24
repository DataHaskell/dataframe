{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Execute a recognised aggregation plan, producing one result column.
module DataFrame.Operations.Aggregation.Run (
    runPlan,
    runPlanLookup,
    runMomentPlan,
    runMedianVarFused,
) where

import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import qualified DataFrame.Internal.Algorithms.Sort as VA

import Control.Monad (when)
import Control.Monad.ST (runST)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import DataFrame.Internal.Aggregation.Kernel.Dense (
    denseMaxMinusMinLookup,
    denseReduceLookup,
 )
import DataFrame.Internal.Aggregation.Kernel.Distinct (countDistinctGroupsWith)
import DataFrame.Internal.Aggregation.Kernel.Moments (
    Moments (..),
    momentScatterPar,
    momentStreamParLookup,
 )
import DataFrame.Internal.Aggregation.Kernel.Scatter (
    maxMinusMinScatterPar,
    scatterReducePar,
    streamGroupCap,
 )
import DataFrame.Internal.Aggregation.Plan (
    AggPlan (..),
    MomentPlan (..),
 )
import DataFrame.Internal.Aggregation.Reduction (
    Reduction (..),
    cleanDoubleVector,
 )
import DataFrame.Internal.Column (Column (..), columnBitmap, fromUnboxedVector)
import DataFrame.Internal.Column.Bitmap (bitmapTestBit)
import DataFrame.Internal.Column.Operations (parGenerateUnboxedInline)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatBoxed,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Data.PackedText (
    PackedSel (..),
    PackedTextData (..),
    packedGather,
    packedSlice,
    sliceCmpBytes,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (dataframeDimensions),
    GroupLookup (..),
    GroupedDataFrame (..),
    fillGroupBlock,
    getColumn,
    groupIndexAt,
    groupLookupOf,
 )
import Type.Reflection (typeRep)

-- | Group-domain size at or below which the dense kernel is chosen.
denseThreshold :: Int
denseThreshold = 262144

runPlan :: GroupedDataFrame -> VU.Vector Int -> Int -> AggPlan -> Column
runPlan gdf rtg = runPlanLookup gdf (VU.length rtg) (DirectGroupIds rtg)

-- | Execute an 'AggPlan' with an unboxed 'GroupLookup' descriptor.
runPlanLookup ::
    GroupedDataFrame -> Int -> GroupLookup -> Int -> AggPlan -> Column
runPlanLookup gdf nRows gl nGroups plan = case plan of
    PlanScatter red name -> scatterColumn red name
    PlanMaxMinusMin a b ->
        -- min/max are order-independent, so the fused kernels are exact.
        let ca = col a
            cb = col b
            direct
                | nGroups <= streamGroupCap =
                    denseMaxMinusMinLookup nRows gl nGroups ca cb
                | otherwise = maxMinusMinScatterPar vis offs nGroups ca cb
         in case direct of
                Just out -> out
                Nothing -> maxMinusMin vis offs nGroups ca cb
    PlanMedian name -> groupedMedian vis offs nGroups (col name)
    PlanCountDistinct name ->
        case countDistinctGroupsWith nRows (groupIndexAt gdf) nGroups (col name) of
            Just counts -> fromUnboxedVector counts
            Nothing -> error "runPlan: countDistinctGroups rejected a planned column"
    PlanTopK largest k name ->
        runTopKPlan gdf nRows gl nGroups largest k (col name)
    PlanCount name ->
        runAnyCount (col name)
    PlanTextExtrema isMax name ->
        runTextExtrema isMax (col name)
    PlanScatterToDouble red name ->
        runScatterToDouble red (col name)
  where
    runScatterToDouble red c = case c of
        UnboxedColumn Nothing (v :: VU.Vector t)
            | Just Refl <- testEquality (typeRep @t) (typeRep @Int32) ->
                reduceVec red (fromIntegral @Int32 @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Int64) ->
                reduceVec red (fromIntegral @Int64 @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Int) ->
                reduceVec red (fromIntegral @Int @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Int16) ->
                reduceVec red (fromIntegral @Int16 @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Int8) ->
                reduceVec red (fromIntegral @Int8 @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Float) ->
                reduceVec red (realToFrac @Float @Double) v
            | Just Refl <- testEquality (typeRep @t) (typeRep @Double) ->
                reduceVec red id v
        _ -> error "runPlan: PlanScatterToDouble expected clean unboxed numeric column"
      where
        reduceVec :: (VU.Unbox t) => Reduction -> (t -> Double) -> VU.Vector t -> Column
        reduceVec r toD v = case r of
            RSum ->
                fromUnboxedVector @Double $
                    parGenerateUnboxedInline nGroups $ \g ->
                        let !s = VU.unsafeIndex offs g
                            !e = VU.unsafeIndex offs (g + 1)
                            loop !k !acc
                                | k >= e = acc
                                | otherwise = loop (k + 1) (acc + toD (VU.unsafeIndex v (VU.unsafeIndex vis k)))
                         in loop s (0.0 :: Double)
            RMean ->
                fromUnboxedVector @Double $
                    parGenerateUnboxedInline nGroups $ \g ->
                        let !s = VU.unsafeIndex offs g
                            !e = VU.unsafeIndex offs (g + 1)
                            !cnt = e - s
                            loop !k !acc
                                | k >= e = if cnt == 0 then 0 / 0 else acc / fromIntegral cnt
                                | otherwise = loop (k + 1) (acc + toD (VU.unsafeIndex v (VU.unsafeIndex vis k)))
                         in loop s (0.0 :: Double)
            RMin ->
                fromUnboxedVector @Double $
                    parGenerateUnboxedInline nGroups $ \g ->
                        let !s = VU.unsafeIndex offs g
                            !e = VU.unsafeIndex offs (g + 1)
                            loop !k !acc
                                | k >= e = acc
                                | otherwise =
                                    loop (k + 1) (min acc (toD (VU.unsafeIndex v (VU.unsafeIndex vis k))))
                         in loop s (1 / 0 :: Double)
            RMax ->
                fromUnboxedVector @Double $
                    parGenerateUnboxedInline nGroups $ \g ->
                        let !s = VU.unsafeIndex offs g
                            !e = VU.unsafeIndex offs (g + 1)
                            loop !k !acc
                                | k >= e = acc
                                | otherwise =
                                    loop (k + 1) (max acc (toD (VU.unsafeIndex v (VU.unsafeIndex vis k))))
                         in loop s (negate (1 / 0) :: Double)
            RVar -> varVec False toD v
            RStd -> varVec True toD v
            RCount ->
                fromUnboxedVector @Int $
                    parGenerateUnboxedInline nGroups $ \g ->
                        VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g
        varVec :: (VU.Unbox t) => Bool -> (t -> Double) -> VU.Vector t -> Column
        varVec !takeSqrt toD v =
            fromUnboxedVector @Double $
                parGenerateUnboxedInline nGroups $ \g ->
                    let !s = VU.unsafeIndex offs g
                        !e = VU.unsafeIndex offs (g + 1)
                        loop !k !c !mu !mm
                            | k >= e =
                                let !var = if c < 2 then 0 else mm / fromIntegral (c - 1)
                                 in if takeSqrt then sqrt var else var
                            | otherwise =
                                let !x = toD (VU.unsafeIndex v (VU.unsafeIndex vis k))
                                    !c' = c + 1
                                    !delta = x - mu
                                    !mu' = mu + delta / fromIntegral c'
                                    !mm' = mm + delta * (x - mu')
                                 in loop (k + 1) c' mu' mm'
                     in loop s (0 :: Int) (0.0 :: Double) (0.0 :: Double)
    vis = valueIndices gdf
    offs = offsets gdf
    runAnyCount c = case columnBitmap c of
        Nothing ->
            fromUnboxedVector $
                parGenerateUnboxedInline nGroups $ \g ->
                    VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g
        Just bm ->
            fromUnboxedVector @Int $
                parGenerateUnboxedInline nGroups $ \g ->
                    let !s = VU.unsafeIndex offs g
                        !e = VU.unsafeIndex offs (g + 1)
                        loop !k !acc
                            | k >= e = acc
                            | bitmapTestBit bm (VU.unsafeIndex vis k) = loop (k + 1) (acc + 1)
                            | otherwise = loop (k + 1) acc
                     in loop s (0 :: Int)
    runTextExtrema !isMax c = case c of
        PackedText Nothing p ->
            let better :: Int -> Int -> Bool
                better = case ptSel p of
                    Just (Sel32 sv) -> \cand best ->
                        let !ca = VU.unsafeIndex sv cand
                            !cb = VU.unsafeIndex sv best
                         in ca /= cb && cmpSlices p isMax cand best
                    _ -> cmpSlices p isMax
                !bestRows =
                    parGenerateUnboxedInline nGroups $ \g ->
                        let !s = VU.unsafeIndex offs g
                            !e = VU.unsafeIndex offs (g + 1)
                            loop !bestR !k
                                | k >= e = bestR
                                | otherwise =
                                    let !candR = VU.unsafeIndex vis k
                                     in loop (if better candR bestR then candR else bestR) (k + 1)
                         in loop (VU.unsafeIndex vis s) (s + 1)
             in PackedText Nothing (packedGather bestRows p)
        _ -> error "runPlan: PlanTextExtrema expected clean PackedText"
    cmpSlices p !isMax !i !j =
        let (ai, !oi, !li) = packedSlice p i
            (aj, !oj, !lj) = packedSlice p j
            !ord = sliceCmpBytes ai oi li aj oj lj
         in if isMax then ord == GT else ord == LT
    scatterColumn red name =
        let c = col name
            dense
                | nGroups <= denseThreshold =
                    denseReduceLookup red nRows gl nGroups c
                | otherwise = Nothing
         in case dense of
                Just out -> out
                Nothing -> case scatterReducePar red vis offs nGroups c of
                    Just out -> out
                    Nothing -> error "runPlan: scatterReducePar rejected a planned column"
    col name = case getColumn name (fullDataframe gdf) of
        Just c -> c
        Nothing -> error ("runPlan: planned column missing: " ++ T.unpack name)

-- | Run a recognised moment plan as one fused scatter over two columns.
runMomentPlan ::
    GroupedDataFrame -> Int -> MomentPlan -> Maybe [(T.Text, Column)]
runMomentPlan gdf nGroups mp = do
    let df = fullDataframe gdf
        !nRows = fst (dataframeDimensions df)
        cx = col (mpColX mp)
        cy = col (mpColY mp)
        streamed = momentStreamParLookup nRows (groupLookupOf gdf) nGroups cx cy
    ms <- case streamed of
        Just m -> Just m
        Nothing -> momentScatterPar vis offs nGroups cx cy
    pure
        [ (mpNName mp, mN ms)
        , (mpSxName mp, mSx ms)
        , (mpSyName mp, mSy ms)
        , (mpSxxName mp, mSxx ms)
        , (mpSyyName mp, mSyy ms)
        , (mpSxyName mp, mSxy ms)
        ]
  where
    vis = valueIndices gdf
    offs = offsets gdf
    col name = case getColumn name (fullDataframe gdf) of
        Just c -> c
        Nothing -> error ("runMomentPlan: planned column missing: " ++ T.unpack name)

-- | @max a - min b@ over the small per-group arrays.
maxMinusMin ::
    VU.Vector Int -> VU.Vector Int -> Int -> Column -> Column -> Column
maxMinusMin vis offs nGroups ca cb =
    case (ca, cb) of
        ( UnboxedColumn Nothing (_ :: VU.Vector x)
            , UnboxedColumn Nothing (_ :: VU.Vector y)
            )
                | Just Refl <- testEquality (typeRep @x) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @y) (typeRep @Int) ->
                    let mx = scatterExtremaInt RMax vis offs nGroups ca
                        mn = scatterExtremaInt RMin vis offs nGroups cb
                     in fromUnboxedVector (VU.zipWith (-) mx mn)
        _ ->
            let mx = scatterExtremaDbl RMax vis offs nGroups ca
                mn = scatterExtremaDbl RMin vis offs nGroups cb
             in fromUnboxedVector (VU.zipWith (-) mx mn)

scatterExtremaInt ::
    Reduction -> VU.Vector Int -> VU.Vector Int -> Int -> Column -> VU.Vector Int
scatterExtremaInt red vis offs nGroups c =
    case scatterReducePar red vis offs nGroups c of
        Just (UnboxedColumn _ (v :: VU.Vector a))
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> v
        _ -> error "scatterExtremaInt"

scatterExtremaDbl ::
    Reduction -> VU.Vector Int -> VU.Vector Int -> Int -> Column -> VU.Vector Double
scatterExtremaDbl red vis offs nGroups c =
    case scatterReducePar red vis offs nGroups c of
        Just (UnboxedColumn _ (v :: VU.Vector a))
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> v
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> VU.map fromIntegral v
        _ -> error "scatterExtremaDbl"

-- | Strict pair of per-slice median and variance vectors for WHNF forcing.
data MedVarSlice = MedVarSlice !(VU.Vector Double) !(VU.Vector Double)

-- | Max group size in @[gs, ge)@ so each worker allocates one small buffer.
maxGroupLen :: VU.Vector Int -> Int -> Int -> Int
maxGroupLen offs gs ge = go gs 1
  where
    go !g !mx
        | g >= ge = mx
        | otherwise =
            let !len = VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g
             in go (g + 1) (max mx len)

-- | Fused grouped median and variance family over the same column.
runMedianVarFused ::
    GroupedDataFrame -> Int -> Column -> Maybe (Column, Column, Column)
runMedianVarFused gdf nGroups c = do
    vals <- cleanDoubleVector c
    let (med, var) =
            medianVarByGroup (valueIndices gdf) (offsets gdf) nGroups vals
    pure
        ( fromUnboxedVector med
        , fromUnboxedVector var
        , fromUnboxedVector (VU.map sqrt var)
        )

medianVarByGroup ::
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VU.Vector Double ->
    (VU.Vector Double, VU.Vector Double)
medianVarByGroup vis offs nGroups vals
    | nGroups <= 0 = (VU.empty, VU.empty)
    | otherwise =
        let !_ = VU.length vis
            !caps = capabilities
            !bounds = groupRangeBounds offs nGroups caps
            slices =
                parBoundsWith rwhnfUnit caps bounds $ \ !gs !ge ->
                    runST $ do
                        let !nSlice = ge - gs
                            !maxLen = maxGroupLen offs gs ge
                        scratch <- VUM.unsafeNew maxLen
                        medOut <- VUM.unsafeNew nSlice
                        varOut <- VUM.unsafeNew nSlice
                        let grp !g
                                | g >= ge = pure ()
                                | otherwise = do
                                    let !s = VU.unsafeIndex offs g
                                        !e = VU.unsafeIndex offs (g + 1)
                                        !len = e - s
                                        fillWelford !pos !j !c !mu !mm
                                            | pos >= e =
                                                pure (if c < 2 then 0 else mm / fromIntegral (c - 1))
                                            | otherwise = do
                                                let !x = VU.unsafeIndex vals (VU.unsafeIndex vis pos)
                                                    !c' = c + 1
                                                    !delta = x - mu
                                                    !mu' = mu + delta / fromIntegral c'
                                                    !mm' = mm + delta * (x - mu')
                                                VUM.unsafeWrite scratch j x
                                                fillWelford (pos + 1) (j + 1) c' mu' mm'
                                    var <- fillWelford s 0 (0 :: Int) 0 0
                                    VUM.unsafeWrite varOut (g - gs) var
                                    med <-
                                        if len <= 0
                                            then pure (0 / 0)
                                            else do
                                                let slice = VUM.unsafeSlice 0 len scratch
                                                    !mid = len `div` 2
                                                VA.select slice (mid + 1)
                                                let scan !i !hi !lo
                                                        | i > mid = pure (hi, lo)
                                                        | otherwise = do
                                                            x <- VUM.unsafeRead slice i
                                                            if x > hi
                                                                then scan (i + 1) x hi
                                                                else scan (i + 1) hi (max lo x)
                                                (hi, lo) <- scan 0 (negate (1 / 0)) (negate (1 / 0))
                                                pure (if odd len then hi else (hi + lo) / 2)
                                    VUM.unsafeWrite medOut (g - gs) med
                                    grp (g + 1)
                        grp gs
                        MedVarSlice
                            <$> VU.unsafeFreeze medOut
                            <*> VU.unsafeFreeze varOut
         in ( concatUnboxed [m | MedVarSlice m _ <- slices]
            , concatUnboxed [v | MedVarSlice _ v <- slices]
            )
{-# NOINLINE medianVarByGroup #-}

-- | Holistic per-group median over a single unboxed Int or Double column.
groupedMedian :: VU.Vector Int -> VU.Vector Int -> Int -> Column -> Column
groupedMedian vis offs nGroups c = case cleanDoubleVector c of
    Nothing -> error "groupedMedian: non-numeric planned column"
    Just vals -> fromUnboxedVector (medianByGroup vis offs nGroups vals)

medianByGroup ::
    VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Double -> VU.Vector Double
medianByGroup vis offs nGroups vals
    | nGroups <= 0 = VU.empty
    | otherwise =
        let !_ = VU.length vis
            !caps = capabilities
            !bounds = groupRangeBounds offs nGroups caps
         in concatUnboxed $
                parBoundsWith rwhnfUnit caps bounds $ \ !gs !ge ->
                    VU.create $ do
                        let !nSlice = ge - gs
                            !maxLen = maxGroupLen offs gs ge
                        scratch <- VUM.unsafeNew maxLen
                        out <- VUM.unsafeNew nSlice
                        let grp !g
                                | g >= ge = pure ()
                                | otherwise = do
                                    let !s = VU.unsafeIndex offs g
                                        !e = VU.unsafeIndex offs (g + 1)
                                        !len = e - s
                                        fill !pos !j
                                            | pos >= e = pure ()
                                            | otherwise = do
                                                VUM.unsafeWrite
                                                    scratch
                                                    j
                                                    (VU.unsafeIndex vals (VU.unsafeIndex vis pos))
                                                fill (pos + 1) (j + 1)
                                    fill s 0
                                    med <-
                                        if len <= 0
                                            then pure (0 / 0)
                                            else do
                                                let slice = VUM.unsafeSlice 0 len scratch
                                                    !mid = len `div` 2
                                                VA.select slice (mid + 1)
                                                let scan !i !hi !lo
                                                        | i > mid = pure (hi, lo)
                                                        | otherwise = do
                                                            x <- VUM.unsafeRead slice i
                                                            if x > hi
                                                                then scan (i + 1) x hi
                                                                else scan (i + 1) hi (max lo x)
                                                (hi, lo) <- scan 0 (negate (1 / 0)) (negate (1 / 0))
                                                pure (if odd len then hi else (hi + lo) / 2)
                                    VUM.unsafeWrite out (g - gs) med
                                    grp (g + 1)
                        grp gs
                        pure out
{-# NOINLINE medianByGroup #-}

-- | Split the groups into contiguous ranges balanced by row count.
groupRangeBounds :: VU.Vector Int -> Int -> Int -> VU.Vector Int
groupRangeBounds offs nGroups caps = VU.create $ do
    b <- VUM.new (caps + 1)
    let !nRows = VU.unsafeIndex offs nGroups
        !per = max 1 ((nRows + caps - 1) `div` caps)
        adv !target !gg
            | gg >= nGroups = nGroups
            | VU.unsafeIndex offs gg >= target = gg
            | otherwise = adv target (gg + 1)
        go !w !prev
            | w >= caps = VUM.unsafeWrite b caps nGroups
            | otherwise = do
                let !target = min nRows (w * per)
                    !g = adv target prev
                VUM.unsafeWrite b w g
                go (w + 1) g
    VUM.unsafeWrite b 0 0
    go 1 0
    pure b

-- | Strict pair of per-chunk best and second-best Double vectors.
data Top2Chunk = Top2Chunk !(VU.Vector Double) !(VU.Vector Double)

forceListVec :: V.Vector [a] -> ()
forceListVec !v = V.foldl' (\() xs -> forceList xs) () v
  where
    forceList [] = ()
    forceList (!_ : rest) = forceList rest

-- | Pure parallel 'topK' / 'bottomK' matching 'Functions.kExtremes' semantics.
runTopKPlan ::
    GroupedDataFrame ->
    Int ->
    GroupLookup ->
    Int ->
    Bool ->
    Int ->
    Column ->
    Column
runTopKPlan gdf nRows gl nGroups largest k col = case col of
    UnboxedColumn Nothing (v :: VU.Vector e)
        | Just Refl <- testEquality (typeRep @e) (typeRep @Double) ->
            if k == 2 && nGroups <= denseThreshold
                then BoxedColumn Nothing (topK2StreamDbl largest nRows gl nGroups v)
                else
                    BoxedColumn
                        Nothing
                        (topKScatter largest k isNaN (valueIndices gdf) (offsets gdf) nGroups v)
        | Just Refl <- testEquality (typeRep @e) (typeRep @Int) ->
            BoxedColumn
                Nothing
                (topKScatter largest k (const False) (valueIndices gdf) (offsets gdf) nGroups v)
    _ -> error "runTopKPlan: unexpected column representation"

-- | Streaming two-slot 'topK 2' / 'bottomK 2' without building 'valueIndices'.
topK2StreamDbl ::
    Bool -> Int -> GroupLookup -> Int -> VU.Vector Double -> V.Vector [Double]
topK2StreamDbl largest nRows gl nGroups v
    | nGroups <= 0 = V.empty
    | not (shouldParallelize parThreshold nRows) =
        case topK2Chunk largest gl v nGroups 0 nRows of
            Top2Chunk b1 b2 -> finalizeTop2Slice b1 b2 0 nGroups
    | otherwise =
        let parts =
                parChunksWith
                    rwhnfUnit
                    (chunksFor parThreshold nRows)
                    (topK2Chunk largest gl v nGroups)
         in concatBoxed $
                parChunksWith
                    forceListVec
                    (chunksFor 4096 nGroups)
                    (mergeTop2Slice largest parts)
{-# NOINLINE topK2StreamDbl #-}

topK2Chunk ::
    Bool -> GroupLookup -> VU.Vector Double -> Int -> Int -> Int -> Top2Chunk
topK2Chunk largest gl v nGroups lo hi = runST $ do
    let !nan = 0 / 0 :: Double
        !blk = 4096
        winsOrTie a b = if largest then a >= b else a <= b
        winsStrict a b = if largest then a > b else a < b
    gBuf <- VUM.unsafeNew blk
    b1 <- VUM.replicate nGroups nan
    b2 <- VUM.replicate nGroups nan
    let runBlocks !bLo
            | bLo >= hi = pure ()
            | otherwise = do
                let !bHi = min hi (bLo + blk)
                    !len = bHi - bLo
                fillGroupBlock gl gBuf bLo bHi
                let go !j
                        | j >= len = pure ()
                        | otherwise = do
                            let !x = VU.unsafeIndex v (bLo + j)
                            if isNaN x
                                then go (j + 1)
                                else do
                                    g <- VUM.unsafeRead gBuf j
                                    v1 <- VUM.unsafeRead b1 g
                                    if isNaN v1
                                        then VUM.unsafeWrite b1 g x
                                        else
                                            if winsOrTie x v1
                                                then do
                                                    VUM.unsafeWrite b1 g x
                                                    VUM.unsafeWrite b2 g v1
                                                else do
                                                    v2 <- VUM.unsafeRead b2 g
                                                    when (isNaN v2 || winsStrict x v2) $
                                                        VUM.unsafeWrite b2 g x
                                    go (j + 1)
                go 0
                runBlocks bHi
    runBlocks lo
    Top2Chunk <$> VU.unsafeFreeze b1 <*> VU.unsafeFreeze b2

finalizeTop2Slice ::
    VU.Vector Double -> VU.Vector Double -> Int -> Int -> V.Vector [Double]
finalizeTop2Slice b1 b2 glo ghi = V.create $ do
    out <- VBM.unsafeNew (ghi - glo)
    let go !g
            | g >= ghi = pure ()
            | otherwise = do
                let !v1 = VU.unsafeIndex b1 g
                    !v2 = VU.unsafeIndex b2 g
                    !lst
                        | isNaN v1 = []
                        | isNaN v2 = [v1]
                        | otherwise = [v1, v2]
                VBM.unsafeWrite out (g - glo) lst
                go (g + 1)
    go glo
    pure out

mergeTop2Slice :: Bool -> [Top2Chunk] -> Int -> Int -> V.Vector [Double]
mergeTop2Slice largest parts glo ghi = V.create $ do
    let !nan = 0 / 0 :: Double
        winsOrTie a b = if largest then a >= b else a <= b
        winsStrict a b = if largest then a > b else a < b
        push !m1 !m2 !x
            | isNaN x = (m1, m2)
            | isNaN m1 = (x, nan)
            | winsOrTie x m1 = (x, m1)
            | isNaN m2 || winsStrict x m2 = (m1, x)
            | otherwise = (m1, m2)
    out <- VBM.unsafeNew (ghi - glo)
    let go !g
            | g >= ghi = pure ()
            | otherwise = do
                let foldParts !m1 !m2 [] = (m1, m2)
                    foldParts !m1 !m2 (Top2Chunk b1 b2 : ps) =
                        let (!m1', !m2') = push m1 m2 (VU.unsafeIndex b1 g)
                            (!m1'', !m2'') = push m1' m2' (VU.unsafeIndex b2 g)
                         in foldParts m1'' m2'' ps
                    (!v1, !v2) = foldParts nan nan parts
                    !lst
                        | isNaN v1 = []
                        | isNaN v2 = [v1]
                        | otherwise = [v1, v2]
                VBM.unsafeWrite out (g - glo) lst
                go (g + 1)
    go glo
    pure out

-- | Parallel scatter 'topK' / 'bottomK' using a @k@-element unboxed buffer.
topKScatter ::
    forall a.
    (VU.Unbox a, Ord a) =>
    Bool ->
    Int ->
    (a -> Bool) ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VU.Vector a ->
    V.Vector [a]
topKScatter largest !k skipPred vis offs nGroups vals
    | nGroups <= 0 = V.empty
    | otherwise =
        let !_ = VU.length vis
            !caps = capabilities
            !bounds = groupRangeBounds offs nGroups caps
            wins a b = if largest then a > b else a < b
         in concatBoxed $
                parBoundsWith forceListVec caps bounds $ \ !gs !ge ->
                    V.create $ do
                        buf <- VUM.unsafeNew k
                        out <- VBM.unsafeNew (ge - gs)
                        let insertBuf !cnt !x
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
                            grp !g
                                | g >= ge = pure ()
                                | otherwise = do
                                    let !s = VU.unsafeIndex offs g
                                        !e = VU.unsafeIndex offs (g + 1)
                                        scan !pos !cnt
                                            | pos >= e = pure cnt
                                            | otherwise = do
                                                let !x = VU.unsafeIndex vals (VU.unsafeIndex vis pos)
                                                if skipPred x
                                                    then scan (pos + 1) cnt
                                                    else do
                                                        cnt' <- insertBuf cnt x
                                                        scan (pos + 1) cnt'
                                    cnt <- scan s 0
                                    lst <- toListBuf cnt []
                                    VBM.unsafeWrite out (g - gs) lst
                                    grp (g + 1)
                        grp gs
                        pure out
{-# NOINLINE topKScatter #-}
