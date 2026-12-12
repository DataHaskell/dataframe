{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Linear-time pure ('ST') and parallel ('IO') multi-batch concatenation.
module DataFrame.IO.Arrow.Concat (
    concatBatches,
    concatBatchesIO,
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

import Control.Monad (foldM_, forM_, void, when, zipWithM_)
import Control.Monad.ST (ST, runST, stToIO)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.Int (Int32)
import Data.Maybe (isJust, isNothing)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word8)
import GHC.Conc (par, pseq)
import Type.Reflection (typeRep)

import DataFrame.IO.Arrow.Internal (int32Max, is64BitInt)
import DataFrame.Internal.Column (Column (..))
import DataFrame.Internal.Control.Concurrent (
    capabilities,
    parThreshold,
    pooledRun,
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
                    | ncols > 1 && totalRows * ncols >= parThreshold =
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

-- | Concatenate batch 'DataFrame's in linear time (parallel on large inputs).
concatBatchesIO :: [DataFrame] -> IO DataFrame
concatBatchesIO [] = pure empty
concatBatchesIO [df] = pure df
concatBatchesIO dfs = case filter (\d -> snd (dataframeDimensions d) > 0) dfs of
    [] -> pure empty
    [single] -> pure single
    nonEmptyCols@(df0 : rest)
        | not (all (\d -> columnIndices d == idx0) rest)
            || not (all homogeneousCol [0 .. ncols - 1]) ->
            pure (foldr (<>) empty dfs)
        | otherwise -> do
            let !totalRows = sum [fst (dataframeDimensions d) | d <- nonEmptyCols]
                !allExprs = M.unions (map derivingExpressions dfs)
                colGroups =
                    [ [columns d V.! j | d <- nonEmptyCols]
                    | j <- [0 .. ncols - 1]
                    ]
            mergedCols <-
                if ncols > 1 && shouldParallelize parThreshold (totalRows * ncols)
                    then
                        pooledRun
                            capabilities
                            (map (concatColumnChunksIO totalRows) colGroups)
                    else mapM (concatColumnChunksIO totalRows) colGroups
            let !colVec = V.fromList mergedCols
            pure
                DataFrame
                    { columns = colVec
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
    let rowBases = scanl (+) 0 [len | PrimSlice _ _ _ len <- slices]
        copyChunk !rowBase (PrimSlice _ ba off len) =
            when (len > 0) $
                A.copyI (len * 8) marr (rowBase * 8) ba (off * 8)
    zipWithM_ copyChunk rowBases slices
    farr <- A.unsafeFreeze marr
    let !bm =
            fastConcatValidity
                totalRows
                [(mbm, len) | PrimSlice mbm _ _ len <- slices]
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

-- * Parallel IO Column Concatenation

concatColumnChunksIO :: Int -> [Column] -> IO Column
concatColumnChunksIO _ [] = DCM.concatColumnsIO []
concatColumnChunksIO _ [c] = pure c
concatColumnChunksIO totalRows cols@(c0 : _)
    | not (shouldParallelize parThreshold totalRows) =
        pure (concatColumnChunksPure totalRows cols)
    | Just chunks <- mapM extractPackedSlice cols =
        concatPackedSlicesIO totalRows chunks
    | otherwise = case c0 of
        UnboxedColumn _ (_ :: VU.Vector a)
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
            , Just parts <- mapM extractDoubleSlice cols ->
                concatPrim8SlicesIO
                    totalRows
                    parts
                    (VUB.V_Double . VP.Vector 0 totalRows)
            | is64BitInt
            , Just Refl <- testEquality (typeRep @a) (typeRep @Int)
            , Just parts <- mapM extractIntSlice cols ->
                concatPrim8SlicesIO
                    totalRows
                    parts
                    (VUB.V_Int . VP.Vector 0 totalRows)
        _ -> DCM.concatColumnsIO cols

concatPrim8SlicesIO ::
    (DI.Columnable a, VU.Unbox a) =>
    Int ->
    [PrimSlice] ->
    (A.Array -> VU.Vector a) ->
    IO Column
concatPrim8SlicesIO totalRows slices wrapVec = do
    marr <- stToIO (A.new (max 8 (totalRows * 8)))
    let rowBases = scanl (+) 0 [len | PrimSlice _ _ _ len <- slices]
        copyChunk !rowBase (PrimSlice _ ba off len) =
            when (len > 0) $
                stToIO (A.copyI (len * 8) marr (rowBase * 8) ba (off * 8))
    void (pooledRun capabilities (zipWith copyChunk rowBases slices))
    farr <- stToIO (A.unsafeFreeze marr)
    let !bm =
            fastConcatValidity
                totalRows
                [(mbm, len) | PrimSlice mbm _ _ len <- slices]
    pure (UnboxedColumn bm (wrapVec farr))

concatPackedSlicesIO :: Int -> [PackedSlice] -> IO Column
concatPackedSlicesIO totalRows slices = do
    let byteBases = scanl (+) 0 (map psByteLen slices)
        rowBases = scanl (+) 0 (map psRows slices)
        !totalBytes = last byteBases
    marr <- stToIO (A.new (max 1 totalBytes))
    packed <-
        if totalBytes <= int32Max
            then do
                offsMarr <- stToIO (A.new ((totalRows + 1) * 4))
                let offsMV = VUB.MV_Int32 (VPM.MVector 0 (totalRows + 1) offsMarr)
                VUM.unsafeWrite offsMV 0 (0 :: Int32)
                void $
                    pooledRun
                        capabilities
                        ( zipWith3
                            (\b r ps -> stToIO (splicePacked32ST marr offsMarr offsMV b r ps))
                            byteBases
                            rowBases
                            slices
                        )
                farr <- stToIO (A.unsafeFreeze marr)
                foffs <- stToIO (A.unsafeFreeze offsMarr)
                pure
                    ( mkPackedContiguous32
                        farr
                        (VUB.V_Int32 (VP.Vector 0 (totalRows + 1) foffs))
                    )
            else do
                offsMV <- VUM.unsafeNew (totalRows + 1)
                VUM.unsafeWrite offsMV 0 (0 :: Int)
                void $
                    pooledRun
                        capabilities
                        ( zipWith3
                            (\b r ps -> stToIO (splicePacked64ST marr offsMV b r ps))
                            byteBases
                            rowBases
                            slices
                        )
                mkPackedContiguous
                    <$> stToIO (A.unsafeFreeze marr)
                    <*> VU.unsafeFreeze offsMV
    let !bm =
            fastConcatValidity
                totalRows
                [(psBitmap ps, psRows ps) | ps <- slices]
    pure (PackedText bm packed)

-- * Slice Descriptors & Byte-Aligned Validity Splicing

data PrimSlice = PrimSlice !(Maybe DI.Bitmap) !A.Array !Int !Int

extractDoubleSlice :: Column -> Maybe PrimSlice
extractDoubleSlice (UnboxedColumn mbm (vec :: VU.Vector a))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
    , VUB.V_Double (VP.Vector off len ba) <- vec =
        Just (PrimSlice mbm ba off len)
extractDoubleSlice _ = Nothing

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
            orInto !idx !w =
                when (idx < outBytes && w /= 0) $ do
                    old <- VUM.unsafeRead mv idx
                    VUM.unsafeWrite mv idx (old .|. w)
            splice !bitPos (mb, !len)
                | len <= 0 = pure bitPos
                | bitPos .&. 7 == 0 = do
                    let !byte0 = bitPos `shiftR` 3
                        !fullBytes = len `shiftR` 3
                        !tailBits = len .&. 7
                        !lastMask =
                            if tailBits == 0
                                then 0xFF
                                else (1 `shiftL` tailBits) - 1 :: Word8
                    case mb of
                        Nothing -> do
                            when (fullBytes > 0) $
                                VUM.set (VUM.slice byte0 fullBytes mv) 0xFF
                            when (tailBits /= 0) $
                                VUM.unsafeWrite mv (byte0 + fullBytes) lastMask
                        Just (VUB.V_Word8 (VP.Vector vOff vLen bmBa)) -> do
                            let !chunkBytes = min ((len + 7) `shiftR` 3) vLen
                            when (chunkBytes > 0) $
                                A.copyI chunkBytes marr byte0 bmBa vOff
                            when (tailBits /= 0 && byte0 + fullBytes < outBytes) $ do
                                b <- VUM.unsafeRead mv (byte0 + fullBytes)
                                VUM.unsafeWrite
                                    mv
                                    (byte0 + fullBytes)
                                    (b .&. lastMask)
                    pure (bitPos + len)
                | otherwise = do
                    let !byte0 = bitPos `shiftR` 3
                        !sh = bitPos .&. 7
                        !chunkBytes = (len + 7) `shiftR` 3
                        !lastIdx = chunkBytes - 1
                        !tailBits = len .&. 7
                        !lastMask =
                            if tailBits == 0
                                then 0xFF
                                else (1 `shiftL` tailBits) - 1 :: Word8
                        byteOf k = case mb of
                            Nothing -> 0xFF :: Word8
                            Just bm ->
                                if k < VU.length bm
                                    then VU.unsafeIndex bm k
                                    else 0
                    forM_ [0 .. lastIdx] $ \k -> do
                        let !raw = byteOf k
                            !masked =
                                if k == lastIdx then raw .&. lastMask else raw
                            !w = fromIntegral masked :: Word
                        orInto (byte0 + k) (fromIntegral (w `shiftL` sh))
                        orInto
                            (byte0 + k + 1)
                            (fromIntegral (w `shiftR` (8 - sh)))
                    pure (bitPos + len)
        foldM_ splice 0 parts
        farr <- A.unsafeFreeze marr
        pure (VUB.V_Word8 (VP.Vector 0 outBytes farr))
