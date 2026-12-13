{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | The fused two-column moment kernel: six sufficient statistics per group.
module DataFrame.Internal.Aggregation.Kernel.Moments (
    Moments (..),
    momentScatter,
    momentScatterPar,
    momentStreamPar,
    momentStreamParWith,
    momentStreamParLookup,
) where

import Control.Monad.ST (runST)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Type.Reflection (typeRep)

import DataFrame.Internal.Aggregation.Kernel.Scatter (
    groupRangeBounds,
    groupSlices,
    rtgFromVis,
    streamGroupCap,
 )
import DataFrame.Internal.Aggregation.Reduction (cleanDoubleVector)
import DataFrame.Internal.Column (Column (..), fromUnboxedVector)
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.DataFrame (GroupLookup (..), fillGroupBlock)

-- | Whether to fan out at this row count.
shouldPar :: Int -> Bool
shouldPar = shouldParallelize parThreshold

-- | The additive moment sums of two columns: @(n, Sx, Sy, Sxx, Syy, Sxy)@.
data Moments = Moments
    { mN :: Column
    , mSx :: Column
    , mSy :: Column
    , mSxx :: Column
    , mSyy :: Column
    , mSxy :: Column
    }

-- | Strict six-vector slice so WHNF forces every vector inside a spark.
data MomentVecs = MomentVecs
    { mvCnt :: !(VU.Vector Int)
    , mvSx :: !(VU.Vector Double)
    , mvSy :: !(VU.Vector Double)
    , mvSxx :: !(VU.Vector Double)
    , mvSyy :: !(VU.Vector Double)
    , mvSxy :: !(VU.Vector Double)
    }

toMoments :: MomentVecs -> Moments
toMoments (MomentVecs cnt sx sy sxx syy sxy) =
    Moments
        { mN = fromUnboxedVector cnt
        , mSx = fromUnboxedVector sx
        , mSy = fromUnboxedVector sy
        , mSxx = fromUnboxedVector sxx
        , mSyy = fromUnboxedVector syy
        , mSxy = fromUnboxedVector sxy
        }

concatMomentSlices :: [MomentVecs] -> Moments
concatMomentSlices [single] = toMoments single
concatMomentSlices slices =
    Moments
        { mN = fromUnboxedVector (concatUnboxed (map mvCnt slices))
        , mSx = fromUnboxedVector (concatUnboxed (map mvSx slices))
        , mSy = fromUnboxedVector (concatUnboxed (map mvSy slices))
        , mSxx = fromUnboxedVector (concatUnboxed (map mvSxx slices))
        , mSyy = fromUnboxedVector (concatUnboxed (map mvSyy slices))
        , mSxy = fromUnboxedVector (concatUnboxed (map mvSxy slices))
        }

-- | One pass over two Double-coercible columns filling the count and sums.
momentScatter :: VU.Vector Int -> Int -> Column -> Column -> Maybe Moments
momentScatter g nGroups colX colY = do
    xs <- cleanDoubleVector colX
    ys <- cleanDoubleVector colY
    pure (toMoments (momentPass g nGroups xs ys))

momentPass ::
    VU.Vector Int ->
    Int ->
    VU.Vector Double ->
    VU.Vector Double ->
    MomentVecs
momentPass g nGroups xs ys = runST $ do
    cnt <- VUM.replicate nGroups (0 :: Int)
    sx <- VUM.replicate nGroups (0 :: Double)
    sy <- VUM.replicate nGroups (0 :: Double)
    sxx <- VUM.replicate nGroups (0 :: Double)
    syy <- VUM.replicate nGroups (0 :: Double)
    sxy <- VUM.replicate nGroups (0 :: Double)
    let n = VU.length xs
        bump arr k d =
            VUM.unsafeRead arr k >>= \c -> VUM.unsafeWrite arr k (c + d)
        go !i
            | i >= n = pure ()
            | otherwise = do
                let !k = VU.unsafeIndex g i
                    !x = VU.unsafeIndex xs i
                    !y = VU.unsafeIndex ys i
                VUM.unsafeRead cnt k >>= \c -> VUM.unsafeWrite cnt k (c + 1)
                bump sx k x
                bump sy k y
                bump sxx k (x * x)
                bump syy k (y * y)
                bump sxy k (x * y)
                go (i + 1)
    go 0
    MomentVecs
        <$> VU.unsafeFreeze cnt
        <*> VU.unsafeFreeze sx
        <*> VU.unsafeFreeze sy
        <*> VU.unsafeFreeze sxx
        <*> VU.unsafeFreeze syy
        <*> VU.unsafeFreeze sxy

-- | Parallel counterpart of 'momentScatter'.
momentScatterPar ::
    VU.Vector Int -> VU.Vector Int -> Int -> Column -> Column -> Maybe Moments
momentScatterPar vis offs nGroups colX colY
    | not (shouldPar (VU.length vis)) || nGroups <= 1 =
        momentScatter (rtgFromVis vis offs nGroups) nGroups colX colY
    | otherwise = do
        xs <- cleanDoubleVector colX
        ys <- cleanDoubleVector colY
        let !caps = capabilities
            !bounds = groupRangeBounds offs nGroups caps
        pure (momentPar vis offs xs ys caps bounds)
{-# NOINLINE momentScatterPar #-}

momentPar ::
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Double ->
    VU.Vector Double ->
    Int ->
    VU.Vector Int ->
    Moments
momentPar vis offs xs ys caps bounds =
    concatMomentSlices $
        parBoundsWith rwhnfUnit caps bounds $ \ !gs !ge ->
            runST $ do
                let !len = ge - gs
                cnt <- VUM.unsafeNew len
                sx <- VUM.unsafeNew len
                sy <- VUM.unsafeNew len
                sxx <- VUM.unsafeNew len
                syy <- VUM.unsafeNew len
                sxy <- VUM.unsafeNew len
                let grp !g
                        | g >= ge = pure ()
                        | otherwise = do
                            let !j = g - gs
                                !e = VU.unsafeIndex offs (g + 1)
                                inner !pos !ax !ay !axx !ayy !axy
                                    | pos >= e = do
                                        VUM.unsafeWrite sx j ax
                                        VUM.unsafeWrite sy j ay
                                        VUM.unsafeWrite sxx j axx
                                        VUM.unsafeWrite syy j ayy
                                        VUM.unsafeWrite sxy j axy
                                    | otherwise =
                                        let !row = VU.unsafeIndex vis pos
                                            !x = VU.unsafeIndex xs row
                                            !y = VU.unsafeIndex ys row
                                         in inner
                                                (pos + 1)
                                                (ax + x)
                                                (ay + y)
                                                (axx + x * x)
                                                (ayy + y * y)
                                                (axy + x * y)
                                !s0 = VU.unsafeIndex offs g
                            VUM.unsafeWrite cnt j (e - s0)
                            inner s0 0 0 0 0 0
                            grp (g + 1)
                grp gs
                MomentVecs
                    <$> VU.unsafeFreeze cnt
                    <*> VU.unsafeFreeze sx
                    <*> VU.unsafeFreeze sy
                    <*> VU.unsafeFreeze sxx
                    <*> VU.unsafeFreeze syy
                    <*> VU.unsafeFreeze sxy

-- | Streaming counterpart of 'momentScatterPar' over typed value columns.
momentStreamPar :: VU.Vector Int -> Int -> Column -> Column -> Maybe Moments
momentStreamPar rtg = momentStreamParLookup (VU.length rtg) (DirectGroupIds rtg)
{-# NOINLINE momentStreamPar #-}

-- | Like 'momentStreamPar' over a direct per-row group-index lookup function.
momentStreamParWith ::
    Int -> (Int -> Int) -> Int -> Column -> Column -> Maybe Moments
momentStreamParWith nRows gidAt = momentStreamParLookup nRows (ComputedGroupId gidAt)
{-# NOINLINE momentStreamParWith #-}

-- | Like 'momentStreamPar' over an unboxed 'GroupLookup' descriptor.
momentStreamParLookup ::
    Int -> GroupLookup -> Int -> Column -> Column -> Maybe Moments
momentStreamParLookup nRows gl nGroups colX colY
    | nGroups <= 0 || nGroups > streamGroupCap = Nothing
    | otherwise = case (colX, colY) of
        ( UnboxedColumn Nothing (vx :: VU.Vector x)
            , UnboxedColumn Nothing (vy :: VU.Vector y)
            )
                | Just Refl <- testEquality (typeRep @x) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @y) (typeRep @Int) ->
                    Just (momentStreamII nRows gl nGroups vx vy)
                | Just Refl <- testEquality (typeRep @x) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @y) (typeRep @Double) ->
                    Just (momentStreamID nRows gl nGroups vx vy)
                | Just Refl <- testEquality (typeRep @x) (typeRep @Double)
                , Just Refl <- testEquality (typeRep @y) (typeRep @Int) ->
                    Just (momentStreamDI nRows gl nGroups vx vy)
                | Just Refl <- testEquality (typeRep @x) (typeRep @Double)
                , Just Refl <- testEquality (typeRep @y) (typeRep @Double) ->
                    Just (momentStreamDD nRows gl nGroups vx vy)
        _ -> Nothing
{-# NOINLINE momentStreamParLookup #-}

-- | Monomorphic entry points for the 'testEquality' dispatch.
momentStreamII ::
    Int -> GroupLookup -> Int -> VU.Vector Int -> VU.Vector Int -> Moments
momentStreamII = momentStreamTyped
{-# NOINLINE momentStreamII #-}

momentStreamID ::
    Int -> GroupLookup -> Int -> VU.Vector Int -> VU.Vector Double -> Moments
momentStreamID = momentStreamTyped
{-# NOINLINE momentStreamID #-}

momentStreamDI ::
    Int -> GroupLookup -> Int -> VU.Vector Double -> VU.Vector Int -> Moments
momentStreamDI = momentStreamTyped
{-# NOINLINE momentStreamDI #-}

momentStreamDD ::
    Int -> GroupLookup -> Int -> VU.Vector Double -> VU.Vector Double -> Moments
momentStreamDD = momentStreamTyped
{-# NOINLINE momentStreamDD #-}

momentStreamTyped ::
    forall a b.
    (VU.Unbox a, VU.Unbox b, Real a, Real b) =>
    Int ->
    GroupLookup ->
    Int ->
    VU.Vector a ->
    VU.Vector b ->
    Moments
{-# SPECIALIZE momentStreamTyped ::
    Int -> GroupLookup -> Int -> VU.Vector Int -> VU.Vector Int -> Moments
    #-}
{-# SPECIALIZE momentStreamTyped ::
    Int -> GroupLookup -> Int -> VU.Vector Int -> VU.Vector Double -> Moments
    #-}
{-# SPECIALIZE momentStreamTyped ::
    Int -> GroupLookup -> Int -> VU.Vector Double -> VU.Vector Int -> Moments
    #-}
{-# SPECIALIZE momentStreamTyped ::
    Int -> GroupLookup -> Int -> VU.Vector Double -> VU.Vector Double -> Moments
    #-}
momentStreamTyped n gl nGroups vx vy =
    let rowSlices
            | n <= 0 = [(0, 0)]
            | otherwise = chunksFor parThreshold n
        parts =
            parChunksWith rwhnfUnit rowSlices (momentStreamChunk gl nGroups vx vy)
     in case parts of
            [] -> toMoments (momentStreamChunk gl nGroups vx vy 0 0)
            [p0] -> toMoments p0
            _ ->
                concatMomentSlices $
                    parChunksWith rwhnfUnit (groupSlices nGroups) $ \ !glo !ghi ->
                        mergeMomentSlice parts glo ghi
{-# INLINEABLE momentStreamTyped #-}

momentStreamChunk ::
    (VU.Unbox a, VU.Unbox b, Real a, Real b) =>
    GroupLookup ->
    Int ->
    VU.Vector a ->
    VU.Vector b ->
    Int ->
    Int ->
    MomentVecs
momentStreamChunk gl nGroups vx vy lo hi = runST $ do
    let !blk = 4096
    gBuf <- VUM.unsafeNew blk
    cnt <- VUM.replicate nGroups (0 :: Int)
    sx <- VUM.replicate nGroups (0 :: Double)
    sy <- VUM.replicate nGroups (0 :: Double)
    sxx <- VUM.replicate nGroups (0 :: Double)
    syy <- VUM.replicate nGroups (0 :: Double)
    sxy <- VUM.replicate nGroups (0 :: Double)
    let runBlocks !bLo
            | bLo >= hi = pure ()
            | otherwise = do
                let !bHi = min hi (bLo + blk)
                    !len = bHi - bLo
                fillGroupBlock gl gBuf bLo bHi
                let go !j
                        | j >= len = pure ()
                        | otherwise = do
                            let !i = bLo + j
                                !x = realToFrac (VU.unsafeIndex vx i) :: Double
                                !y = realToFrac (VU.unsafeIndex vy i) :: Double
                            k <- VUM.unsafeRead gBuf j
                            c <- VUM.unsafeRead cnt k
                            VUM.unsafeWrite cnt k (c + 1)
                            ax <- VUM.unsafeRead sx k
                            VUM.unsafeWrite sx k (ax + x)
                            ay <- VUM.unsafeRead sy k
                            VUM.unsafeWrite sy k (ay + y)
                            axx <- VUM.unsafeRead sxx k
                            VUM.unsafeWrite sxx k (axx + x * x)
                            ayy <- VUM.unsafeRead syy k
                            VUM.unsafeWrite syy k (ayy + y * y)
                            axy <- VUM.unsafeRead sxy k
                            VUM.unsafeWrite sxy k (axy + x * y)
                            go (j + 1)
                go 0
                runBlocks bHi
    runBlocks lo
    MomentVecs
        <$> VU.unsafeFreeze cnt
        <*> VU.unsafeFreeze sx
        <*> VU.unsafeFreeze sy
        <*> VU.unsafeFreeze sxx
        <*> VU.unsafeFreeze syy
        <*> VU.unsafeFreeze sxy
{-# INLINE momentStreamChunk #-}

mergeMomentSlice :: [MomentVecs] -> Int -> Int -> MomentVecs
mergeMomentSlice parts glo ghi = runST $ do
    let !len = ghi - glo
    cnt <- VUM.unsafeNew len
    sx <- VUM.unsafeNew len
    sy <- VUM.unsafeNew len
    sxx <- VUM.unsafeNew len
    syy <- VUM.unsafeNew len
    sxy <- VUM.unsafeNew len
    let go !g
            | g >= ghi = pure ()
            | otherwise = do
                let !j = g - glo
                    sumAt !ac !ax !ay !axx !ayy !axy [] =
                        (ac, ax, ay, axx, ayy, axy)
                    sumAt !ac !ax !ay !axx !ayy !axy (p : ps) =
                        sumAt
                            (ac + VU.unsafeIndex (mvCnt p) g)
                            (ax + VU.unsafeIndex (mvSx p) g)
                            (ay + VU.unsafeIndex (mvSy p) g)
                            (axx + VU.unsafeIndex (mvSxx p) g)
                            (ayy + VU.unsafeIndex (mvSyy p) g)
                            (axy + VU.unsafeIndex (mvSxy p) g)
                            ps
                    (!ac, !ax, !ay, !axx, !ayy, !axy) = sumAt 0 0 0 0 0 0 parts
                VUM.unsafeWrite cnt j ac
                VUM.unsafeWrite sx j ax
                VUM.unsafeWrite sy j ay
                VUM.unsafeWrite sxx j axx
                VUM.unsafeWrite syy j ayy
                VUM.unsafeWrite sxy j axy
                go (g + 1)
    go glo
    MomentVecs
        <$> VU.unsafeFreeze cnt
        <*> VU.unsafeFreeze sx
        <*> VU.unsafeFreeze sy
        <*> VU.unsafeFreeze sxx
        <*> VU.unsafeFreeze syy
        <*> VU.unsafeFreeze sxy
