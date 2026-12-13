{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Slicing, indexing, filtering, single-column and multi-column gathers.
module DataFrame.Internal.Column.Operations.Gather where

import qualified Data.Vector as VB
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad.ST (ST, runST)
import Data.Bits (setBit, shiftL, shiftR)
import Data.Int (Int32)
import qualified Data.List as L
import Data.Maybe (catMaybes)
import Data.Type.Equality (TestEquality (..))
import Data.Word (Word8)
import DataFrame.Errors (
    DataFrameException (TypeMismatchException),
    TypeErrorContext (
        MkTypeErrorContext,
        callingFunctionName,
        errorColumnName,
        expectedType,
        userType
    ),
 )
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bitmap
import DataFrame.Internal.Column.Operations.Primitives
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatBoxed,
    concatUnboxed,
    parChunksWith,
    parGenerateUnboxedST,
    parMapWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
    splitChunkRange,
 )
import DataFrame.Internal.Data.PackedText (
    PackedSel (..),
    PackedTextData (..),
    offCount,
    packedGather,
    packedGatherSeq,
    packedLength,
 )
import GHC.Conc (pseq)
import Type.Reflection (Typeable, typeRep, type (:~:) (Refl))

-- | O(n) Takes the last n values of a column.
takeLastColumn :: Int -> Column -> Column
takeLastColumn n column = sliceColumn (columnLength column - n) n column
{-# INLINE takeLastColumn #-}

-- | O(n) Takes n values after a given column index.
sliceColumn :: Int -> Int -> Column -> Column
sliceColumn start n (MergedColumn a b) =
    MergedColumn (sliceColumn start n a) (sliceColumn start n b)
sliceColumn start n (BoxedColumn bm xs) =
    BoxedColumn (fmap (bitmapSlice start n) bm) (VG.slice start n xs)
sliceColumn start n (UnboxedColumn bm xs) =
    UnboxedColumn (fmap (bitmapSlice start n) bm) (VG.slice start n xs)
sliceColumn start n (PackedText bm p)
    -- packedGather reads out-of-range as "", so check the slice bounds first.
    | start < 0 || n < 0 || start + n > packedLength p =
        errorWithoutStackTrace
            ( "sliceColumn: invalid slice ("
                ++ show start
                ++ ","
                ++ show n
                ++ ","
                ++ show (packedLength p)
                ++ ")"
            )
    | otherwise =
        PackedText
            (fmap (bitmapSlice start n) bm)
            (packedGather (VU.enumFromN start n) p)
{-# INLINE sliceColumn #-}

-- | Parallel unboxed gather: element @i@ is @v ! (ix ! i)@.
parBackpermuteUnboxed ::
    (VU.Unbox a) => VU.Vector a -> VU.Vector Int -> VU.Vector a
parBackpermuteUnboxed v ix =
    parGenerateUnboxed (VU.length ix) (VU.unsafeIndex v . VU.unsafeIndex ix)
{-# INLINE parBackpermuteUnboxed #-}

-- | Closure-free 4x-unrolled parallel 'Int' gather: @out!i = v ! (ix!i)@.
parBackpermuteInt :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
parBackpermuteInt v ix =
    parGenerateUnboxedST parThreshold (VU.length ix) (fillBackpermuteInt v ix)
{-# NOINLINE parBackpermuteInt #-}

fillBackpermuteInt ::
    VU.Vector Int -> VU.Vector Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
fillBackpermuteInt v ix mv !lo !hi =
    let !len = hi - lo
        !len4 = len - 3
        go4 !j
            | j < len4 = do
                let !k = lo + j
                    !i0 = VU.unsafeIndex ix k
                    !i1 = VU.unsafeIndex ix (k + 1)
                    !i2 = VU.unsafeIndex ix (k + 2)
                    !i3 = VU.unsafeIndex ix (k + 3)
                    !x0 = VU.unsafeIndex v i0
                    !x1 = VU.unsafeIndex v i1
                    !x2 = VU.unsafeIndex v i2
                    !x3 = VU.unsafeIndex v i3
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (VU.unsafeIndex v (VU.unsafeIndex ix (lo + j)))
                go1 (j + 1)
     in go4 0
{-# INLINE fillBackpermuteInt #-}

-- | Closure-free 4x-unrolled parallel 'Double' gather: @out!i = v ! (ix!i)@.
parBackpermuteDouble :: VU.Vector Double -> VU.Vector Int -> VU.Vector Double
parBackpermuteDouble v ix =
    parGenerateUnboxedST
        parThreshold
        (VU.length ix)
        (fillBackpermuteDouble v ix)
{-# NOINLINE parBackpermuteDouble #-}

fillBackpermuteDouble ::
    VU.Vector Double ->
    VU.Vector Int ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
fillBackpermuteDouble v ix mv !lo !hi =
    let !len = hi - lo
        !len4 = len - 3
        go4 !j
            | j < len4 = do
                let !k = lo + j
                    !i0 = VU.unsafeIndex ix k
                    !i1 = VU.unsafeIndex ix (k + 1)
                    !i2 = VU.unsafeIndex ix (k + 2)
                    !i3 = VU.unsafeIndex ix (k + 3)
                    !x0 = VU.unsafeIndex v i0
                    !x1 = VU.unsafeIndex v i1
                    !x2 = VU.unsafeIndex v i2
                    !x3 = VU.unsafeIndex v i3
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (VU.unsafeIndex v (VU.unsafeIndex ix (lo + j)))
                go1 (j + 1)
     in go4 0
{-# INLINE fillBackpermuteDouble #-}

-- | Closure-free double-indirection gather: @out!g = vis ! (offs!g)@.
parBackpermute2Int :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
parBackpermute2Int vis offs =
    parGenerateUnboxedInline
        (max 0 (VU.length offs - 1))
        (VU.unsafeIndex vis . VU.unsafeIndex offs)
{-# NOINLINE parBackpermute2Int #-}

-- | Parallel boxed gather that fetches array slots eagerly.
parBackpermuteBoxed :: VB.Vector a -> VU.Vector Int -> VB.Vector a
parBackpermuteBoxed v ix
    | not (shouldParallelize parThreshold n) =
        VB.generate n ((v `VB.unsafeIndex`) . (ix `VU.unsafeIndex`))
    | otherwise =
        concatBoxed $
            parChunksWith rwhnfUnit (chunksFor parThreshold n) $ \ !lo !hi ->
                VB.create $ do
                    let !len = hi - lo
                    mv <- VBM.unsafeNew len
                    let go !j
                            | j >= len = pure ()
                            | otherwise = do
                                x <- VB.unsafeIndexM v (VU.unsafeIndex ix (lo + j))
                                VBM.unsafeWrite mv j x
                                go (j + 1)
                    go 0
                    pure mv
  where
    !n = VU.length ix
{-# NOINLINE parBackpermuteBoxed #-}

-- | Clamp sentinel (negative) indices to 0 in one parallel pass.
parClampNonNeg :: VU.Vector Int -> VU.Vector Int
parClampNonNeg ix =
    parGenerateUnboxedInline
        (VU.length ix)
        (\i -> let !x = VU.unsafeIndex ix i in max x 0)
{-# NOINLINE parClampNonNeg #-}

-- | Validity bitmap from sentinel indices, built in parallel.
parBitmapNonNeg :: VU.Vector Int -> Bitmap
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

-- | Deeply force a column's backing payload and optional bitmap/selector.
forceColumnSpine :: Column -> ()
forceColumnSpine (UnboxedColumn mb !_) = forceMaybeBm mb
forceColumnSpine (BoxedColumn mb !v) =
    forceMaybeBm mb `pseq` VB.foldl' (\() x -> x `seq` ()) () v
forceColumnSpine (PackedText mb (PackedTextData !arr !offs sel _)) =
    forceMaybeBm mb `pseq` arr `pseq` offs `pseq` forcePackedSel sel
forceColumnSpine (MergedColumn a b) =
    forceColumnSpine a `pseq` forceColumnSpine b

forceMaybeBm :: Maybe Bitmap -> ()
forceMaybeBm Nothing = ()
forceMaybeBm (Just !_) = ()

forcePackedSel :: Maybe PackedSel -> ()
forcePackedSel Nothing = ()
forcePackedSel (Just (Sel32 !_)) = ()
forcePackedSel (Just (Sel64 !_)) = ()

-- | Monomorphic single-allocation Int gather (avoids polymorphic Unbox boxing).
seqBackpermuteInt :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
seqBackpermuteInt = VU.unsafeBackpermute
{-# NOINLINE seqBackpermuteInt #-}

-- | Monomorphic single-allocation Double gather.
seqBackpermuteDouble :: VU.Vector Double -> VU.Vector Int -> VU.Vector Double
seqBackpermuteDouble = VU.unsafeBackpermute
{-# NOINLINE seqBackpermuteDouble #-}

-- | Monomorphic single-allocation sentinel Int gather.
seqSentinelInt :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
seqSentinelInt v ix = VU.create $ do
    let !n = VU.length ix
    mv <- VUM.unsafeNew n
    let go !j
            | j >= n = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (VU.unsafeIndex v (max 0 (VU.unsafeIndex ix j)))
                go (j + 1)
    go 0
    pure mv
{-# NOINLINE seqSentinelInt #-}

-- | Monomorphic single-allocation sentinel Double gather.
seqSentinelDouble :: VU.Vector Double -> VU.Vector Int -> VU.Vector Double
seqSentinelDouble v ix = VU.create $ do
    let !n = VU.length ix
    mv <- VUM.unsafeNew n
    let go !j
            | j >= n = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (VU.unsafeIndex v (max 0 (VU.unsafeIndex ix j)))
                go (j + 1)
    go 0
    pure mv
{-# NOINLINE seqSentinelDouble #-}

-- | Single-allocation sequential gather for column-parallel multi-gathers.
seqAtIndicesStable :: VU.Vector Int -> Column -> Column
seqAtIndicesStable indexes (BoxedColumn bm column) =
    BoxedColumn
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        ( VB.generate
            (VU.length indexes)
            ((column `VB.unsafeIndex`) . (indexes `VU.unsafeIndex`))
        )
seqAtIndicesStable indexes (UnboxedColumn bm (column :: VU.Vector a)) =
    UnboxedColumn
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        ( case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> seqBackpermuteInt column indexes
            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                Just Refl -> seqBackpermuteDouble column indexes
                Nothing -> VU.unsafeBackpermute column indexes
        )
seqAtIndicesStable indexes (MergedColumn a b) =
    MergedColumn (seqAtIndicesStable indexes a) (seqAtIndicesStable indexes b)
seqAtIndicesStable indexes (PackedText bm p) =
    PackedText
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        (packedGatherSeq indexes p)

-- | Single-allocation sequential sentinel gather sharing a precomputed bitmap.
seqGatherWithSentinelWithBm :: Bitmap -> VU.Vector Int -> Column -> Column
seqGatherWithSentinelWithBm newBm indices c@(MergedColumn _ _) =
    seqGatherWithSentinelWithBm newBm indices (materializeMerged c)
seqGatherWithSentinelWithBm newBm indices col =
    let !n = VU.length indices
        withBm srcBm = case srcBm of
            Nothing -> Just newBm
            Just sb -> Just (andBitmaps newBm (gatherSrcBm sb))
        gatherSrcBm sb =
            buildBitmapFromValid $ VU.generate n $ \i ->
                let idx = VU.unsafeIndex indices i
                 in if idx >= 0 && bitmapTestBit sb idx then 1 else 0
     in case col of
            PackedText srcBm p -> PackedText (withBm srcBm) (packedGatherSeq indices p)
            BoxedColumn srcBm v
                | VB.null v -> BoxedColumn (withBm srcBm) (allNullBoxed n v)
                | otherwise ->
                    BoxedColumn
                        (withBm srcBm)
                        ( VB.generate n $ \i ->
                            VB.unsafeIndex v (max 0 (VU.unsafeIndex indices i))
                        )
            UnboxedColumn srcBm (v :: VU.Vector a)
                | VU.null v -> UnboxedColumn (withBm srcBm) (allNullUnboxed n v)
                | otherwise ->
                    UnboxedColumn
                        (withBm srcBm)
                        ( case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl -> seqSentinelInt v indices
                            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                                Just Refl -> seqSentinelDouble v indices
                                Nothing ->
                                    VU.generate n $ \i ->
                                        VU.unsafeIndex v (max 0 (VU.unsafeIndex indices i))
                        )

-- | Cheap O(1) check whether an index vector is monotonically non-decreasing.
isMonotonicSample :: VU.Vector Int -> Bool
isMonotonicSample ixs
    | n <= 1 = True
    | otherwise = checkAdj 0 && checkSample 0 (-1)
  where
    !n = VU.length ixs
    !lim = min (n - 1) 64
    checkAdj !i
        | i >= lim = True
        | VU.unsafeIndex ixs (i + 1) < VU.unsafeIndex ixs i = False
        | otherwise = checkAdj (i + 1)
    checkSample !j !prev
        | j >= 32 = True
        | otherwise =
            let !idx = (j * (n - 1)) `quot` 31
                !cur = VU.unsafeIndex ixs idx
             in cur >= prev && checkSample (j + 1) cur

-- | Gather a vector of columns in parallel, balancing columns across cores.
gatherColumnsPar :: VU.Vector Int -> VB.Vector Column -> VB.Vector Column
gatherColumnsPar ixs cols
    | nCols == 0 = cols
    | not (shouldParallelize parThreshold n) = VB.map (seqAtIndicesStable ixs) cols
    | nCols == 1 = VB.map (atIndicesStable ixs) cols
    | isMonotonicSample ixs =
        VB.fromList
            (parMapWith forceColumnSpine (seqAtIndicesStable ixs) (VB.toList cols))
    | otherwise = VB.fromList (gatherColsOneByOne ixs (VB.toList cols))
  where
    !n = VU.length ixs
    !nCols = VB.length cols

-- | Gather columns one at a time across all cores to keep each column in L3.
gatherColsOneByOne :: VU.Vector Int -> [Column] -> [Column]
gatherColsOneByOne _ [] = []
gatherColsOneByOne ixs (c : cs) =
    let c' = atIndicesStable ixs c
     in forceColumnSpine c' `pseq` (c' : gatherColsOneByOne ixs cs)

-- | Selects the elements at a given set of indices, keeping order.
atIndicesStable :: VU.Vector Int -> Column -> Column
atIndicesStable indexes (BoxedColumn bm column) =
    BoxedColumn
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        (parBackpermuteBoxed column indexes)
atIndicesStable indexes (UnboxedColumn bm (column :: VU.Vector a)) =
    UnboxedColumn
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        -- Int/Double use closure-free kernels; others take the generic path.
        ( case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> parBackpermuteInt column indexes
            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                Just Refl -> parBackpermuteDouble column indexes
                Nothing -> parBackpermuteUnboxed column indexes
        )
atIndicesStable indexes (MergedColumn a b) =
    MergedColumn (atIndicesStable indexes a) (atIndicesStable indexes b)
atIndicesStable indexes (PackedText bm p) =
    PackedText
        ( fmap
            ( \bm0 ->
                buildBitmapFromValid $
                    VU.map (\i -> if bitmapTestBit bm0 i then 1 else 0) indexes
            )
            bm
        )
        (packedGather indexes p)
{-# INLINE atIndicesStable #-}

-- | Like 'atIndicesStable' but treats negative indices as null.
gatherWithSentinel :: VU.Vector Int -> Column -> Column
gatherWithSentinel indices =
    gatherWithSentinelWithBm (parBitmapNonNeg indices) indices
{-# INLINE gatherWithSentinel #-}

-- | Parallel sentinel gather reusing a precomputed validity bitmap.
gatherWithSentinelWithBm :: Bitmap -> VU.Vector Int -> Column -> Column
gatherWithSentinelWithBm newBm indices c@(MergedColumn _ _) =
    gatherWithSentinelWithBm newBm indices (materializeMerged c)
gatherWithSentinelWithBm newBm indices col =
    let !n = VU.length indices
        withBm srcBm = case srcBm of
            Nothing -> Just newBm
            Just sb -> Just (andBitmaps newBm (gatherSrcBm sb))
        -- Sequential fallback: gather a nullable source bitmap by raw indices.
        gatherSrcBm sb =
            buildBitmapFromValid $ VU.generate n $ \i ->
                let idx = VU.unsafeIndex indices i
                 in if idx >= 0 && bitmapTestBit sb idx then 1 else 0
     in case col of
            -- packedGather handles -1 sentinels itself; pass raw indices.
            PackedText srcBm p -> PackedText (withBm srcBm) (packedGather indices p)
            BoxedColumn srcBm v
                -- An empty source means every index is a sentinel.
                | VB.null v -> BoxedColumn (withBm srcBm) (allNullBoxed n v)
                | not (shouldParallelize parThreshold n) ->
                    BoxedColumn
                        (withBm srcBm)
                        (VB.generate n (VB.unsafeIndex v . max 0 . VU.unsafeIndex indices))
                | otherwise ->
                    BoxedColumn
                        (withBm srcBm)
                        (parBackpermuteBoxed v (parClampNonNeg indices))
            UnboxedColumn srcBm (v :: VU.Vector a)
                | VU.null v -> UnboxedColumn (withBm srcBm) (allNullUnboxed n v)
                | otherwise ->
                    UnboxedColumn
                        (withBm srcBm)
                        ( case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl -> parSentinelInt v indices
                            Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                                Just Refl -> parSentinelDouble v indices
                                Nothing ->
                                    parGenerateUnboxed n $ \i ->
                                        VU.unsafeIndex v (max 0 (VU.unsafeIndex indices i))
                        )
{-# INLINE gatherWithSentinelWithBm #-}

parSentinelInt :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
parSentinelInt v indices =
    parGenerateUnboxedInline
        (VU.length indices)
        (VU.unsafeIndex v . max 0 . VU.unsafeIndex indices)
{-# NOINLINE parSentinelInt #-}

parSentinelDouble :: VU.Vector Double -> VU.Vector Int -> VU.Vector Double
parSentinelDouble v indices =
    parGenerateUnboxedInline
        (VU.length indices)
        (VU.unsafeIndex v . max 0 . VU.unsafeIndex indices)
{-# NOINLINE parSentinelDouble #-}

-- | An @n@-row payload for a gather whose source is empty.
allNullBoxed :: Int -> VB.Vector a -> VB.Vector a
allNullBoxed n _ = VB.replicate n (error "gatherWithSentinel: null row forced")

-- | 'allNullBoxed' for unboxed payloads; the buffer is left uninitialised.
allNullUnboxed :: (VU.Unbox a) => Int -> VU.Vector a -> VU.Vector a
allNullUnboxed n _ = runST (VUM.new n >>= VU.unsafeFreeze)

-- | Internal helper to get indices in a boxed vector.
getIndices :: VU.Vector Int -> VB.Vector a -> VB.Vector a
getIndices indices xs = VB.generate (VU.length indices) (\i -> xs VB.! (indices VU.! i))
{-# INLINE getIndices #-}

-- | Internal helper to get indices in an unboxed vector.
getIndicesUnboxed :: (VU.Unbox a) => VU.Vector Int -> VU.Vector a -> VU.Vector a
getIndicesUnboxed indices xs = VU.generate (VU.length indices) (\i -> xs VU.! (indices VU.! i))
{-# INLINE getIndicesUnboxed #-}

-- | Positions of the 'True' entries, in order, computed in parallel.
maskIndices :: VU.Vector Bool -> VU.Vector Int
maskIndices mask
    | not (shouldParallelize parThreshold n) = VU.findIndices id mask
    | otherwise =
        concatUnboxed $
            parChunksWith rwhnfUnit (splitChunkRange capabilities n) $ \ !lo !hi ->
                VU.create $ do
                    let countFrom !i !c
                            | i >= hi = c
                            | otherwise =
                                countFrom (i + 1) (c + fromEnum (VU.unsafeIndex mask i))
                        !cnt = countFrom lo 0
                    out <- VUM.unsafeNew cnt
                    let fill !i !k
                            | i >= hi = pure ()
                            | VU.unsafeIndex mask i =
                                VUM.unsafeWrite out k i >> fill (i + 1) (k + 1)
                            | otherwise = fill (i + 1) k
                    fill lo 0
                    pure out
  where
    !n = VU.length mask

findIndices ::
    forall a.
    (Columnable a) =>
    (a -> Bool) ->
    Column ->
    Either DataFrameException (VU.Vector Int)
findIndices predicate = \case
    BoxedColumn bm (v :: VB.Vector b) -> run bm v
    UnboxedColumn bm (v :: VU.Vector b) -> run bm v
    c@(PackedText _ _) -> findIndices predicate (materializePacked c)
    c@(MergedColumn _ _) -> findIndices predicate (materializeMerged c)
  where
    -- Null rows never match.
    run ::
        forall b v.
        (Typeable b, VG.Vector v b) =>
        Maybe Bitmap ->
        v b ->
        Either DataFrameException (VU.Vector Int)
    run bm column = case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> Right (findIndicesVec bm predicate column)
        Nothing ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @b)
                        , callingFunctionName = Just "findIndices"
                        , errorColumnName = Nothing
                        }

-- | Single-pass per-chunk parallel index finder without double predicate calls.
findIndicesVec ::
    (VG.Vector v b) => Maybe Bitmap -> (b -> Bool) -> v b -> VU.Vector Int
findIndicesVec bm predicate column
    | n <= 0 = VU.empty
    | not (shouldParallelize parThreshold n) = findChunk 0 n
    | otherwise =
        concatUnboxed $
            parChunksWith rwhnfUnit (splitChunkRange capabilities n) findChunk
  where
    !n = VG.length column
    !mNulls = nullsIn n bm
    findChunk !lo !hi = runST $ do
        let !len = hi - lo
        tmp <- VUM.unsafeNew len
        cnt <- case mNulls of
            Nothing ->
                let loop !i !k
                        | i >= hi = pure k
                        | predicate (VG.unsafeIndex column i) =
                            VUM.unsafeWrite tmp k i >> loop (i + 1) (k + 1)
                        | otherwise = loop (i + 1) k
                 in loop lo 0
            Just nulls ->
                let loop !i !k
                        | i >= hi = pure k
                        | bitmapTestBit nulls i && predicate (VG.unsafeIndex column i) =
                            VUM.unsafeWrite tmp k i >> loop (i + 1) (k + 1)
                        | otherwise = loop (i + 1) k
                 in loop lo 0
        if cnt == 0
            then pure VU.empty
            else
                if cnt == len
                    then VU.unsafeFreeze tmp
                    else do
                        out <- VUM.unsafeNew cnt
                        VUM.unsafeCopy out (VUM.unsafeSlice 0 cnt tmp)
                        VU.unsafeFreeze out

-- | Gather one in-bounds index vector through several columns in one pass.
atIndicesStableMulti :: VU.Vector Int -> [Column] -> [Column]
atIndicesStableMulti ixs cols
    | shouldParallelize parThreshold n =
        if length cols >= 4 && isMonotonicSample ixs
            then parMapWith forceColumnSpine (seqAtIndicesStable ixs) cols
            else gatherColsOneByOne ixs cols
    | otherwise =
        let specs = map mgClassify cols
            nFused = length [() | Just _ <- specs]
         in if nFused < 2
                then map (atIndicesStable ixs) cols
                else
                    let fused = multiGatherRun ixs (catMaybes specs)
                        go [] _ = []
                        go (Nothing : ss) !k = atIndicesStable ixs (cols !! k) : go ss (k + 1)
                        go (Just _ : ss) !k =
                            let !r = mgRank k
                             in (fused VB.! r) : go ss (k + 1)
                        -- fused-output rank of column position k.
                        mgRank k = length [() | Just _ <- take k specs]
                     in go specs 0
  where
    !n = VU.length ixs

-- | One fusable source column shape (all bitmap-free).
data MGSpec
    = -- | Clean unboxed 'Int' payload.
      MGInt !(VU.Vector Int)
    | -- | Clean unboxed 'Double' payload.
      MGDouble !(VU.Vector Double)
    | -- | Packed text with an 'Int32' selector and an 'Int32'-sized base.
      MGSel32 !PackedTextData !(VU.Vector Int32)
    | -- | Packed text with an 'Int' selector and an 'Int32'-sized base.
      MGSel64To32 !PackedTextData !(VU.Vector Int)
    | -- | Packed text with an 'Int' selector and a wide base.
      MGSel64To64 !PackedTextData !(VU.Vector Int)

mgClassify :: Column -> Maybe MGSpec
mgClassify (UnboxedColumn Nothing (v :: VU.Vector a)) =
    case testEquality (typeRep @a) (typeRep @Int) of
        Just Refl -> Just (MGInt v)
        Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
            Just Refl -> Just (MGDouble v)
            Nothing -> Nothing
mgClassify (PackedText Nothing p) = case ptSel p of
    Just (Sel32 s) -> Just (MGSel32 p s)
    Just (Sel64 s)
        | offCount (ptOffsets p) - 1 <= mgInt32Max -> Just (MGSel64To32 p s)
        | otherwise -> Just (MGSel64To64 p s)
    Nothing -> Nothing
mgClassify _ = Nothing

mgInt32Max :: Int
mgInt32Max = fromIntegral (maxBound :: Int32)

-- | Frozen per-chunk payload of a single column in a fused multi-gather.
data MGPart
    = MGPInt !(VU.Vector Int)
    | MGPDouble !(VU.Vector Double)
    | MGPSel32 !(VU.Vector Int32)
    | MGPSel64 !(VU.Vector Int)

forceMGParts :: [MGPart] -> ()
forceMGParts = foldr pseq ()

-- | Run the fused pass over the fusable specs in L3-friendly 4-column batches.
multiGatherRun :: VU.Vector Int -> [MGSpec] -> VB.Vector Column
multiGatherRun ixs specs
    | n <= 0 = VB.fromList (map mgEmpty specs)
    | otherwise = VB.fromList (runBatches specs)
  where
    !n = VU.length ixs
    chunks = chunksFor parThreshold n
    runBatches [] = []
    runBatches ss
        | length ss <= 5 = multiGatherBatch chunks ixs ss
        | otherwise =
            let (b1, rest) = splitAt 4 ss
                !g1 = multiGatherBatch chunks ixs b1
                !g2 = runBatches rest
             in g1 ++ g2
{-# NOINLINE multiGatherRun #-}

multiGatherBatch :: [(Int, Int)] -> VU.Vector Int -> [MGSpec] -> [Column]
multiGatherBatch chunks ixs batch =
    let partRows = parChunksWith forceMGParts chunks $ \ !lo !hi ->
            runST $ do
                let !len = hi - lo
                opened <- mapM (mgOpen lo len ixs) batch
                let fills = map fst opened
                    !block = 4096
                    worker !bLo
                        | bLo >= len = pure ()
                        | otherwise = do
                            let !bHi = min len (bLo + block)
                            mapM_ (\fill -> fill bLo bHi) fills
                            worker bHi
                worker 0
                mapM snd opened
     in parMapWith
            forceColumnSpine
            (uncurry mgFinish)
            (zip batch (L.transpose partRows))

mgEmpty :: MGSpec -> Column
mgEmpty spec = case spec of
    MGInt _ -> UnboxedColumn Nothing (VU.empty :: VU.Vector Int)
    MGDouble _ -> UnboxedColumn Nothing (VU.empty :: VU.Vector Double)
    MGSel32 p _ -> PackedText Nothing p{ptSel = Just (Sel32 VU.empty)}
    MGSel64To32 p _ -> PackedText Nothing p{ptSel = Just (Sel32 VU.empty)}
    MGSel64To64 p _ -> PackedText Nothing p{ptSel = Just (Sel64 VU.empty)}

mgFinish :: MGSpec -> [MGPart] -> Column
mgFinish spec parts = case spec of
    MGInt _ ->
        UnboxedColumn Nothing (concatUnboxed [v | MGPInt v <- parts])
    MGDouble _ ->
        UnboxedColumn Nothing (concatUnboxed [v | MGPDouble v <- parts])
    MGSel32 p _ ->
        PackedText
            Nothing
            p{ptSel = Just (Sel32 (concatUnboxed [v | MGPSel32 v <- parts]))}
    MGSel64To32 p _ ->
        PackedText
            Nothing
            p{ptSel = Just (Sel32 (concatUnboxed [v | MGPSel32 v <- parts]))}
    MGSel64To64 p _ ->
        PackedText
            Nothing
            p{ptSel = Just (Sel64 (concatUnboxed [v | MGPSel64 v <- parts]))}

-- | Allocate one chunk's destination; return its block-fill action and freeze.
mgOpen ::
    Int ->
    Int ->
    VU.Vector Int ->
    MGSpec ->
    ST s (Int -> Int -> ST s (), ST s MGPart)
mgOpen !lo !len ixs spec = case spec of
    MGInt v -> do
        mv <- VUM.unsafeNew len
        pure (mgFillInt lo ixs v mv, MGPInt <$> VU.unsafeFreeze mv)
    MGDouble v -> do
        mv <- VUM.unsafeNew len
        pure (mgFillDouble lo ixs v mv, MGPDouble <$> VU.unsafeFreeze mv)
    MGSel32 p s -> do
        mv <- VUM.unsafeNew len
        pure
            ( mgFillSel32 lo ixs s (offCount (ptOffsets p) - 1) mv
            , MGPSel32 <$> VU.unsafeFreeze mv
            )
    MGSel64To32 p s -> do
        mv <- VUM.unsafeNew len
        pure
            ( mgFillSel64To32 lo ixs s (offCount (ptOffsets p) - 1) mv
            , MGPSel32 <$> VU.unsafeFreeze mv
            )
    MGSel64To64 p s -> do
        mv <- VUM.unsafeNew len
        pure
            ( mgFillSel64To64 lo ixs s (offCount (ptOffsets p) - 1) mv
            , MGPSel64 <$> VU.unsafeFreeze mv
            )

mgFillInt ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
mgFillInt !lo ixs v dst bLo bHi = go bLo
  where
    go !j
        | j >= bHi = pure ()
        | otherwise = do
            VUM.unsafeWrite dst j (VU.unsafeIndex v (VU.unsafeIndex ixs (lo + j)))
            go (j + 1)
{-# NOINLINE mgFillInt #-}

mgFillDouble ::
    Int ->
    VU.Vector Int ->
    VU.Vector Double ->
    VUM.MVector s Double ->
    Int ->
    Int ->
    ST s ()
mgFillDouble !lo ixs v dst bLo bHi = go bLo
  where
    go !j
        | j >= bHi = pure ()
        | otherwise = do
            VUM.unsafeWrite dst j (VU.unsafeIndex v (VU.unsafeIndex ixs (lo + j)))
            go (j + 1)
{-# NOINLINE mgFillDouble #-}

mgFillSel32 ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int32 ->
    Int ->
    VUM.MVector s Int32 ->
    Int ->
    Int ->
    ST s ()
mgFillSel32 !lo ixs s !base dst bLo bHi = go bLo
  where
    !sn = VU.length s
    go !j
        | j >= bHi = pure ()
        | otherwise = do
            let !ix = VU.unsafeIndex ixs (lo + j)
                !out =
                    if ix >= 0 && ix < sn
                        then
                            let !r = fromIntegral (VU.unsafeIndex s ix) :: Int
                             in if r >= 0 && r < base then fromIntegral r else -1
                        else -1
            VUM.unsafeWrite dst j out
            go (j + 1)
{-# NOINLINE mgFillSel32 #-}

mgFillSel64To32 ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VUM.MVector s Int32 ->
    Int ->
    Int ->
    ST s ()
mgFillSel64To32 !lo ixs s !base dst bLo bHi = go bLo
  where
    !sn = VU.length s
    go !j
        | j >= bHi = pure ()
        | otherwise = do
            let !ix = VU.unsafeIndex ixs (lo + j)
                !out =
                    if ix >= 0 && ix < sn
                        then
                            let !r = VU.unsafeIndex s ix
                             in if r >= 0 && r < base then fromIntegral r else -1
                        else -1
            VUM.unsafeWrite dst j out
            go (j + 1)
{-# NOINLINE mgFillSel64To32 #-}

mgFillSel64To64 ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ST s ()
mgFillSel64To64 !lo ixs s !base dst bLo bHi = go bLo
  where
    !sn = VU.length s
    go !j
        | j >= bHi = pure ()
        | otherwise = do
            let !ix = VU.unsafeIndex ixs (lo + j)
                !out =
                    if ix >= 0 && ix < sn
                        then
                            let !r = VU.unsafeIndex s ix
                             in if r >= 0 && r < base then r else -1
                        else -1
            VUM.unsafeWrite dst j out
            go (j + 1)
{-# NOINLINE mgFillSel64To64 #-}
