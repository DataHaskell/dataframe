{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Slicing, indexing, filtering, single-column and multi-column gathers over
module DataFrame.Internal.Column.Operations.Gather (
    takeLastColumn,
    sliceColumn,
    parBackpermute2Int,
    parBitmapNonNeg,
    parValidityNonNeg,
    isMonotonicSample,
    gatherColumnsPar,
    atIndicesStable,
    atIndicesStableSeq,
    atIndicesStableMulti,
    columnWorkingSetBytes,
    l3WorkingSetBudget,
    gatherWithSentinel,
    gatherWithSentinelWithBm,
    gatherWithSentinelVm,
    maskIndices,
    findIndices,
    findIndicesVec,
) where

import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad.ST (runST)
import Data.Bits (popCount, setBit, shiftL, shiftR)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import Data.Word (Word8)
import GHC.Conc (pseq)
import Type.Reflection (typeRep)

import DataFrame.Errors (DataFrameException)
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    gatherValidityWithSentinel,
    mkValidityMask,
 )
import DataFrame.Internal.Column.Conversion (toVector)
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    consumesValidity,
    indexLogical,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    forcePhysical,
    gatherPhysical,
    gatherPhysicalSeq,
    gatherPhysicalWithSentinelVm,
    l3WorkingSetBudget,
    mkPhysicalArray,
    slicePhysical,
    sourceWorkingSetBytes,
 )
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parGenerateUnboxedInline,
    parMapWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )

takeLastColumn :: Int -> Column -> Column
takeLastColumn n col =
    let !len = columnLength col
        !k = max 0 (min n len)
     in sliceColumn (len - k) k col
{-# INLINE takeLastColumn #-}

-- | O(1) zero-copy slice of any column.
sliceColumn :: Int -> Int -> Column -> Column
sliceColumn start n (Column lt pa)
    | start < 0 || n < 0 || start + n > arrayLength pa =
        error $
            "sliceColumn: bounds out of range (start="
                ++ show start
                ++ ", len="
                ++ show n
                ++ ", columnLength="
                ++ show (arrayLength pa)
                ++ ")"
    | otherwise = Column lt (slicePhysical start n pa)
{-# INLINE sliceColumn #-}

parBackpermute2Int :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
parBackpermute2Int vis offs =
    parGenerateUnboxedInline
        (max 0 (VU.length offs - 1))
        (VU.unsafeIndex vis . VU.unsafeIndex offs)
{-# NOINLINE parBackpermute2Int #-}

parBitmapNonNeg :: VU.Vector Int -> VU.Vector Word8
parBitmapNonNeg ix =
    let !n = VU.length ix
        !nBytes = (n + 7) `shiftR` 3
     in parGenerateUnboxedInline nBytes $ \b ->
            let !base = b `shiftL` 3
                go !acc !bit
                    | bit >= 8 = acc
                    | otherwise =
                        let !idx = base + bit
                            !acc' =
                                if idx < n && VU.unsafeIndex ix idx >= 0
                                    then setBit acc bit
                                    else acc
                         in go acc' (bit + 1)
             in go (0 :: Word8) 0
{-# NOINLINE parBitmapNonNeg #-}

data NonNegChunk = NonNegChunk !(VU.Vector Word8) {-# UNPACK #-} !Int

-- | Build a normalized 'ValidityMask' where row @i@ is valid iff @ix ! i >= 0@,
parValidityNonNeg :: VU.Vector Int -> ValidityMask
parValidityNonNeg ix
    | n <= 0 = AllValid
    | otherwise =
        let !nBytes = (n + 7) `shiftR` 3
            !byteThresh = max 1 (parThreshold `shiftR` 3)
            chunks =
                parChunksWith rwhnfUnit (chunksFor byteThresh nBytes) $ \ !bLo !bHi ->
                    let !bLen = bHi - bLo
                     in runST $ do
                            mv <- VUM.unsafeNew bLen
                            let loopB !j !validAcc
                                    | j >= bLen = pure validAcc
                                    | otherwise = do
                                        let !base = (bLo + j) `shiftL` 3
                                            mkByte !acc !bit
                                                | bit >= 8 = acc
                                                | otherwise =
                                                    let !idx = base + bit
                                                        !acc' =
                                                            if idx < n && VU.unsafeIndex ix idx >= 0
                                                                then setBit acc bit
                                                                else acc
                                                     in mkByte acc' (bit + 1)
                                            !w = mkByte (0 :: Word8) 0
                                        VUM.unsafeWrite mv j w
                                        loopB (j + 1) (validAcc + popCount w)
                            !vc <- loopB 0 0
                            frozen <- VU.unsafeFreeze mv
                            pure (NonNegChunk frozen vc)
            !totalValid = sum [vc | NonNegChunk _ vc <- chunks]
         in if totalValid == n
                then AllValid
                else
                    if totalValid == 0
                        then AllNull
                        else
                            let !bm = concatUnboxed [v | NonNegChunk v _ <- chunks]
                             in SomeValid (BitSlice 0 n bm) (n - totalValid)
  where
    !n = VU.length ix
{-# NOINLINE parValidityNonNeg #-}

-- | Sample ~32 local and strided index pairs to detect monotonic index vectors.
isMonotonicSample :: VU.Vector Int -> Bool
isMonotonicSample ixs
    | n <= 2 = True
    | otherwise = go 0
  where
    !n = VU.length ixs
    !step = max 1 ((n - 1) `quot` 32)
    go !k
        | k + 1 >= n = True
        | otherwise =
            let !v0 = VU.unsafeIndex ixs k
                !v1 = VU.unsafeIndex ixs (k + 1)
                !nextK = min (n - 1) (k + step)
                !vStep = VU.unsafeIndex ixs nextK
             in v0 <= v1 && v0 <= vStep && (nextK >= n - 1 || go nextK)
{-# INLINE isMonotonicSample #-}

-- | Approximate byte size of the source buffer randomly indexed during a
columnWorkingSetBytes :: Column -> Int
columnWorkingSetBytes (Column _ pa) = sourceWorkingSetBytes pa
{-# INLINE columnWorkingSetBytes #-}

-- | Gather columns strictly one at a time across all capabilities so each 40-80
gatherColsOneByOne :: VU.Vector Int -> [Column] -> [Column]
gatherColsOneByOne _ [] = []
gatherColsOneByOne ixs (c : cs) =
    let !c' = atIndicesStable ixs c
     in forceColumn c' `pseq`
            let cs' = gatherColsOneByOne ixs cs
             in cs' `pseq` (c' : cs')

gatherColumnsPar :: VU.Vector Int -> VB.Vector Column -> VB.Vector Column
gatherColumnsPar ixs cols
    | numCols <= 0 = VB.empty
    | not (shouldParallelize parThreshold (VU.length ixs)) =
        VB.map (atIndicesStableSeq ixs) cols
    | numCols == 1 = VB.map (atIndicesStable ixs) cols
    | isMonotonicSample ixs
        || all (\c -> columnWorkingSetBytes c <= l3WorkingSetBudget) cols =
        VB.fromList
            ( parMapWith
                (\(Column _ pa) -> forcePhysical pa)
                (atIndicesStableSeq ixs)
                (VB.toList cols)
            )
    | otherwise =
        VB.fromList (gatherColsOneByOne ixs (VB.toList cols))
  where
    !numCols = VB.length cols

atIndicesStable :: VU.Vector Int -> Column -> Column
atIndicesStable ixs (Column lt pa) = Column lt (gatherPhysical ixs pa)
{-# INLINE atIndicesStable #-}

-- | Single-threaded 4-way unrolled gather (no nested sparks or concatUnboxed
atIndicesStableSeq :: VU.Vector Int -> Column -> Column
atIndicesStableSeq ixs (Column lt pa) = Column lt (gatherPhysicalSeq ixs pa)
{-# INLINE atIndicesStableSeq #-}

atIndicesStableMulti :: VU.Vector Int -> [Column] -> [Column]
atIndicesStableMulti _ [] = []
atIndicesStableMulti ixs [c] = [atIndicesStable ixs c]
atIndicesStableMulti ixs cols
    | not (shouldParallelize parThreshold (VU.length ixs)) =
        map (atIndicesStableSeq ixs) cols
    | isMonotonicSample ixs
        || all (\c -> columnWorkingSetBytes c <= l3WorkingSetBudget) cols =
        parMapWith
            (\(Column _ pa) -> forcePhysical pa)
            (atIndicesStableSeq ixs)
            cols
    | otherwise =
        gatherColsOneByOne ixs cols

-- | Gather with @-1@ sentinel indices, automatically promoting non-nullable
gatherWithSentinel :: VU.Vector Int -> Column -> Column
gatherWithSentinel ixs col =
    let !sentinelVm = gatherValidityWithSentinel ixs AllValid
     in gatherWithSentinelVm True sentinelVm ixs col

gatherWithSentinelWithBm :: VU.Vector Word8 -> VU.Vector Int -> Column -> Column
gatherWithSentinelWithBm bm ixs col =
    let !sentinelVm = mkValidityMask (BitSlice 0 (VU.length ixs) bm)
     in gatherWithSentinelVm True sentinelVm ixs col
{-# INLINE gatherWithSentinelWithBm #-}

-- | Gather with @-1@ sentinel indices using a precomputed sentinel
gatherWithSentinelVm ::
    Bool -> ValidityMask -> VU.Vector Int -> Column -> Column
gatherWithSentinelVm !allowPar sentinelVm ixs (Column lt pa) = case lt of
    LNullable _ ->
        Column lt (gatherPhysicalWithSentinelVm allowPar sentinelVm ixs pa)
    _
        | consumesValidity lt ->
            let !n = VU.length ixs
                !innerGathered = gatherPhysicalWithSentinelVm allowPar sentinelVm ixs pa
             in Column
                    (LNullable lt)
                    (mkPhysicalArray n sentinelVm (StructStorage (VB.singleton innerGathered)))
        | otherwise ->
            Column (LNullable lt) (gatherPhysicalWithSentinelVm allowPar sentinelVm ixs pa)
{-# INLINE gatherWithSentinelVm #-}

maskIndices :: VU.Vector Bool -> VU.Vector Int
maskIndices mask
    | not (shouldParallelize parThreshold n) =
        VU.findIndices id mask
    | otherwise =
        concatUnboxed $
            parChunksWith rwhnfUnit (chunksFor parThreshold n) $ \ !lo !hi ->
                VU.map (+ lo) (VU.findIndices id (VU.unsafeSlice lo (hi - lo) mask))
  where
    !n = VU.length mask

findIndices ::
    forall a.
    (Columnable a) =>
    (a -> Bool) -> Column -> Either DataFrameException (VU.Vector Int)
findIndices p col@(Column (lt :: LogicalType b) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl ->
            let !n = arrayLength pa
             in Right $ VU.create $ do
                    mv <- VUM.unsafeNew n
                    let go !i !k
                            | i >= n = pure k
                            | p (indexLogical lt pa i) = VUM.unsafeWrite mv k i >> go (i + 1) (k + 1)
                            | otherwise = go (i + 1) k
                    !cnt <- go 0 0
                    pure (VUM.slice 0 cnt mv)
        Nothing -> case lt of
            LNullable (inner :: LogicalType c) ->
                case testEquality (typeRep @a) (logicalTypeRep inner) of
                    Just Refl ->
                        let !n = arrayLength pa
                         in Right $ VU.create $ do
                                mv <- VUM.unsafeNew n
                                let go !i !k
                                        | i >= n = pure k
                                        | otherwise = case indexLogical lt pa i of
                                            Just x | p x -> VUM.unsafeWrite mv k i >> go (i + 1) (k + 1)
                                            _ -> go (i + 1) k
                                !cnt <- go 0 0
                                pure (VUM.slice 0 cnt mv)
                    Nothing -> do
                        vec <- toVector @a @VB.Vector col
                        pure (findIndicesVec p vec)
            _ -> do
                vec <- toVector @a @VB.Vector col
                pure (findIndicesVec p vec)

findIndicesVec :: (a -> Bool) -> VB.Vector a -> VU.Vector Int
findIndicesVec p vec =
    let !n = VB.length vec
     in VU.create $ do
            mv <- VUM.unsafeNew n
            let go !i !k
                    | i >= n = pure k
                    | p (VB.unsafeIndex vec i) = VUM.unsafeWrite mv k i >> go (i + 1) (k + 1)
                    | otherwise = go (i + 1) k
            !cnt <- go 0 0
            pure (VUM.slice 0 cnt mv)
