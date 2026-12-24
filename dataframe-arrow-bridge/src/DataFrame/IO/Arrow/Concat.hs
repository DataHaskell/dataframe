{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Linear-time pure ('ST') parallel multi-batch concatenation.
module DataFrame.IO.Arrow.Concat (
    concatBatches,
) where

import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import qualified Data.Vector.Unboxed.Mutable as VUM
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.Column.Merge as DCM

import Control.Monad (foldM_, forM_, when, zipWithM_)
import Control.Monad.ST (ST, runST)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.Int (Int32, Int64)
import Data.Maybe (isJust, isNothing)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word8)
import GHC.Conc (par, pseq)
import Type.Reflection (typeRep)

import DataFrame.IO.Arrow.Internal (int32Max, is64BitInt)
import DataFrame.Internal.Column (Column (..))
import DataFrame.Internal.Control.Parallel (
    parThreshold,
    shouldParallelize,
 )
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (..),
    mkPackedContiguous,
    mkPackedContiguous32,
    offAt,
    offCount,
    packedRowOffsets,
 )
import DataFrame.Internal.DataFrame (DataFrame (..), empty)

-- | Concatenate batch 'DataFrame's in linear time (parallel on large inputs).
concatBatches :: [DataFrame] -> DataFrame
concatBatches [] = empty
concatBatches [df] = df
concatBatches dfs = case filter (\d -> snd (dataframeDimensions d) > 0) dfs of
    [] -> empty
    [single] -> single
    nonEmptyCols@(df0 : rest)
        | not (all (\d -> columnIndices d == idx0) rest)
            || not (all homogeneousCol [0 .. ncols - 1]) ->
            foldr (<>) empty dfs
        | otherwise ->
            let !totalRows = sum [fst (dataframeDimensions d) | d <- nonEmptyCols]
                !allExprs = M.unions (map derivingExpressions dfs)
                mergeCol j =
                    concatColumnChunksPure
                        totalRows
                        [columns d V.! j | d <- nonEmptyCols]
                !mergedCols
                    | ncols > 1 && shouldParallelize parThreshold (totalRows * ncols) =
                        V.fromList (parMapCols mergeCol [0 .. ncols - 1])
                    | otherwise = V.generate ncols mergeCol
             in DataFrame
                    { columns = mergedCols
                    , columnIndices = idx0
                    , dataframeDimensions = (totalRows, ncols)
                    , derivingExpressions = allExprs
                    }
      where
        idx0 = columnIndices df0
        ncols = M.size idx0
        homogeneousCol j =
            let c0 = columns df0 V.! j
             in all (\d -> sameMergeableColumn c0 (columns d V.! j)) rest

parMapCols :: (a -> Column) -> [a] -> [Column]
parMapCols f xs =
    let ys = spawn xs
     in foldr pseq ys ys
  where
    forceMaybe Nothing = ()
    forceMaybe (Just !_) = ()
    forceSpine (UnboxedColumn mb v) = forceMaybe mb `pseq` v `pseq` ()
    forceSpine (BoxedColumn mb v) = forceMaybe mb `pseq` v `pseq` ()
    forceSpine (PackedText mb p) = forceMaybe mb `pseq` p `pseq` ()
    forceSpine (MergedColumn l r) = forceSpine l `pseq` forceSpine r
    forceCol c = forceSpine c `pseq` c
    spawn [] = []
    spawn (x : rest) =
        let y = forceCol (f x)
            ys = spawn rest
         in y `par` (ys `pseq` (y : ys))

sameMergeableColumn :: Column -> Column -> Bool
sameMergeableColumn (UnboxedColumn _ (_ :: VU.Vector a)) (UnboxedColumn _ (_ :: VU.Vector b)) =
    isJust (testEquality (typeRep @a) (typeRep @b))
sameMergeableColumn (BoxedColumn _ (_ :: V.Vector a)) (BoxedColumn _ (_ :: V.Vector b)) =
    isJust (testEquality (typeRep @a) (typeRep @b))
sameMergeableColumn (PackedText _ _) (PackedText _ _) = True
sameMergeableColumn (PackedText _ _) (BoxedColumn _ (_ :: V.Vector b)) =
    isJust (testEquality (typeRep @T.Text) (typeRep @b))
sameMergeableColumn (BoxedColumn _ (_ :: V.Vector a)) (PackedText _ _) =
    isJust (testEquality (typeRep @a) (typeRep @T.Text))
sameMergeableColumn _ _ = False

-- * Pure ST Column Concatenation

concatColumnChunksPure :: Int -> [Column] -> Column
concatColumnChunksPure _ [] = DCM.concatColumns []
concatColumnChunksPure _ [c] = c
concatColumnChunksPure totalRows cols@(c0 : _)
    | Just chunks <- mapM extractPackedSlice cols =
        runST (concatPackedSlicesST totalRows chunks)
    | otherwise = case c0 of
        UnboxedColumn _ (_ :: VU.Vector a)
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
            , Just parts <- mapM extractDoubleSlice cols ->
                runST
                    ( concatPrim8SlicesST
                        totalRows
                        parts
                        (VUB.V_Double . VP.Vector 0 totalRows)
                    )
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int64)
            , Just parts <- mapM extractInt64Slice cols ->
                runST
                    ( concatPrim8SlicesST
                        totalRows
                        parts
                        (VUB.V_Int64 . VP.Vector 0 totalRows)
                    )
            | is64BitInt
            , Just Refl <- testEquality (typeRep @a) (typeRep @Int)
            , Just parts <- mapM extractIntSlice cols ->
                runST
                    ( concatPrim8SlicesST
                        totalRows
                        parts
                        (VUB.V_Int . VP.Vector 0 totalRows)
                    )
        _ -> DCM.concatColumns cols

concatPrim8SlicesST ::
    (DI.Columnable a, VU.Unbox a) =>
    Int ->
    [PrimSlice] ->
    (A.Array -> VU.Vector a) ->
    ST s Column
concatPrim8SlicesST totalRows slices wrapVec = do
    marr <- A.new (max 8 (totalRows * 8))
    let rowBases = scanl (+) 0 (map primLength slices)
        copyChunk !rowBase ps =
            let !len = primLength ps
             in when (len > 0) $
                    A.copyI (len * 8) marr (rowBase * 8) (primBytes ps) (primOffset ps * 8)
    zipWithM_ copyChunk rowBases slices
    farr <- A.unsafeFreeze marr
    let !bm =
            fastConcatValidity
                totalRows
                [(primBitmap ps, primLength ps) | ps <- slices]
    pure (UnboxedColumn bm (wrapVec farr))

concatPackedSlicesST :: Int -> [PackedSlice] -> ST s Column
concatPackedSlicesST totalRows slices = do
    let byteBases = scanl (+) 0 (map psByteLen slices)
        rowBases = scanl (+) 0 (map psRows slices)
        !totalBytes = last byteBases
    marr <- A.new (max 1 totalBytes)
    packed <-
        if totalBytes <= int32Max
            then do
                offsMarr <- A.new ((totalRows + 1) * 4)
                let offsMV = VUB.MV_Int32 (VPM.MVector 0 (totalRows + 1) offsMarr)
                VUM.unsafeWrite offsMV 0 (0 :: Int32)
                sequence_
                    (zipWith3 (splicePacked32ST marr offsMarr offsMV) byteBases rowBases slices)
                farr <- A.unsafeFreeze marr
                foffs <- A.unsafeFreeze offsMarr
                pure
                    ( mkPackedContiguous32
                        farr
                        (VUB.V_Int32 (VP.Vector 0 (totalRows + 1) foffs))
                    )
            else do
                offsMV <- VUM.unsafeNew (totalRows + 1)
                VUM.unsafeWrite offsMV 0 (0 :: Int)
                sequence_ (zipWith3 (splicePacked64ST marr offsMV) byteBases rowBases slices)
                mkPackedContiguous <$> A.unsafeFreeze marr <*> VU.unsafeFreeze offsMV
    let !bm =
            fastConcatValidity
                totalRows
                [(psBitmap ps, psRows ps) | ps <- slices]
    pure (PackedText bm packed)

splicePacked32ST ::
    A.MArray s ->
    A.MArray s ->
    VUM.MVector s Int32 ->
    Int ->
    Int ->
    PackedSlice ->
    ST s ()
splicePacked32ST marr offsMarr offsMV !bBase !rBase ps = do
    let !n = psRows ps
        !bStart = psByteStart ps
        !bLen = psByteLen ps
    when (bLen > 0) $
        A.copyI bLen marr bBase (psBytes ps) bStart
    case psOffsets ps of
        Offs32 (VUB.V_Int32 (VP.Vector vOff _ offBa))
            | bBase == 0 && bStart == 0 && n > 0 ->
                A.copyI
                    (n * 4)
                    offsMarr
                    ((rBase + 1) * 4)
                    offBa
                    ((vOff + 1) * 4)
        offs -> do
            let !delta = bBase - bStart
                fill !i
                    | i > n = pure ()
                    | otherwise = do
                        VUM.unsafeWrite
                            offsMV
                            (rBase + i)
                            (fromIntegral (delta + offAt offs i))
                        fill (i + 1)
            fill 1

splicePacked64ST ::
    A.MArray s ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    PackedSlice ->
    ST s ()
splicePacked64ST marr offsMV !bBase !rBase ps = do
    let !n = psRows ps
        !bStart = psByteStart ps
        !bLen = psByteLen ps
        !offs = psOffsets ps
        !delta = bBase - bStart
        fill !i
            | i > n = pure ()
            | otherwise = do
                VUM.unsafeWrite offsMV (rBase + i) (delta + offAt offs i)
                fill (i + 1)
    when (bLen > 0) $
        A.copyI bLen marr bBase (psBytes ps) bStart
    fill 1

-- * Slice Descriptors & Byte-Aligned Validity Splicing

data PrimSlice = PrimSlice
    { primBitmap :: !(Maybe DI.Bitmap)
    , primBytes :: !A.Array
    , primOffset :: !Int
    , primLength :: !Int
    }

extractDoubleSlice :: Column -> Maybe PrimSlice
extractDoubleSlice (UnboxedColumn mbm (vec :: VU.Vector a))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
    , VUB.V_Double (VP.Vector off len ba) <- vec =
        Just (PrimSlice mbm ba off len)
extractDoubleSlice _ = Nothing

extractInt64Slice :: Column -> Maybe PrimSlice
extractInt64Slice (UnboxedColumn mbm (vec :: VU.Vector a))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64)
    , VUB.V_Int64 (VP.Vector off len ba) <- vec =
        Just (PrimSlice mbm ba off len)
extractInt64Slice _ = Nothing

extractIntSlice :: Column -> Maybe PrimSlice
extractIntSlice (UnboxedColumn mbm (vec :: VU.Vector a))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , VUB.V_Int (VP.Vector off len ba) <- vec =
        Just (PrimSlice mbm ba off len)
extractIntSlice _ = Nothing

data PackedSlice = PackedSlice
    { psBitmap :: !(Maybe DI.Bitmap)
    , psBytes :: !A.Array
    , psByteStart :: !Int
    , psByteLen :: !Int
    , psOffsets :: !PackedOffsets
    , psRows :: !Int
    }

extractPackedSlice :: Column -> Maybe PackedSlice
extractPackedSlice (PackedText mbm p) = case packedRowOffsets p of
    Just (arr, offs) ->
        let !n = offCount offs - 1
            !b0 = if n <= 0 then 0 else offAt offs 0
            !bLen = if n <= 0 then 0 else offAt offs n - b0
         in Just (PackedSlice mbm arr b0 bLen offs n)
    Nothing -> Nothing
extractPackedSlice _ = Nothing

-- | Splice validity bitmaps using memcpy/memset on byte-aligned boundaries.
fastConcatValidity :: Int -> [(Maybe DI.Bitmap, Int)] -> Maybe DI.Bitmap
fastConcatValidity totalRows parts
    | all (isNothing . fst) parts = Nothing
    | totalRows <= 0 = Just VU.empty
    | otherwise = Just $ runST $ do
        let !outBytes = (totalRows + 7) `shiftR` 3
        marr <- A.newFilled outBytes 0
        let mv = VUB.MV_Word8 (VPM.MVector 0 outBytes marr)
            splice !bitPos (mb, !len)
                | len <= 0 = pure bitPos
                | bitPos .&. 7 == 0 = do
                    writeAlignedValidity marr mv outBytes (bitPos `shiftR` 3) mb len
                    pure (bitPos + len)
                | otherwise = do
                    writeUnalignedValidity mv outBytes (bitPos `shiftR` 3) (bitPos .&. 7) mb len
                    pure (bitPos + len)
        foldM_ splice 0 parts
        farr <- A.unsafeFreeze marr
        pure (VUB.V_Word8 (VP.Vector 0 outBytes farr))

-- | Mask keeping the valid low bits in the trailing byte of a @len@-bit bitmap.
tailMask :: Int -> Word8
tailMask !len =
    let !r = len .&. 7
     in if r == 0 then 0xFF else (1 `shiftL` r) - 1

writeAlignedValidity ::
    A.MArray s ->
    VUM.MVector s Word8 ->
    Int ->
    Int ->
    Maybe DI.Bitmap ->
    Int ->
    ST s ()
writeAlignedValidity marr mv !outBytes !byte0 mb !len = do
    let !fullBytes = len `shiftR` 3
        !hasTail = len .&. 7 /= 0
        !mask = tailMask len
    case mb of
        Nothing -> do
            when (fullBytes > 0) $
                VUM.set (VUM.slice byte0 fullBytes mv) 0xFF
            when hasTail $
                VUM.unsafeWrite mv (byte0 + fullBytes) mask
        Just (VUB.V_Word8 (VP.Vector vOff vLen bmBa)) -> do
            let !chunkBytes = min ((len + 7) `shiftR` 3) vLen
            when (chunkBytes > 0) $
                A.copyI chunkBytes marr byte0 bmBa vOff
            when (hasTail && byte0 + fullBytes < outBytes) $ do
                b <- VUM.unsafeRead mv (byte0 + fullBytes)
                VUM.unsafeWrite mv (byte0 + fullBytes) (b .&. mask)

writeUnalignedValidity ::
    VUM.MVector s Word8 ->
    Int ->
    Int ->
    Int ->
    Maybe DI.Bitmap ->
    Int ->
    ST s ()
writeUnalignedValidity mv !outBytes !byte0 !sh mb !len = do
    let !lastIdx = ((len + 7) `shiftR` 3) - 1
        !mask = tailMask len
        byteOf k = case mb of
            Nothing -> 0xFF :: Word8
            Just bm -> if k < VU.length bm then VU.unsafeIndex bm k else 0
        orInto !idx !w =
            when (idx < outBytes && w /= 0) $ do
                old <- VUM.unsafeRead mv idx
                VUM.unsafeWrite mv idx (old .|. w)
    forM_ [0 .. lastIdx] $ \k -> do
        let !raw = byteOf k
            !masked = if k == lastIdx then raw .&. mask else raw
            !w = fromIntegral masked :: Word
        orInto (byte0 + k) (fromIntegral (w `shiftL` sh))
        orInto (byte0 + k + 1) (fromIntegral (w `shiftR` (8 - sh)))
