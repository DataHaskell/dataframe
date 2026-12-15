{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Pure parallel row-hash kernels feeding grouping and joins.
module DataFrame.Internal.Row.RowHash (
    computeRowHashes,
    computeRowHashesWith,
    hashRowRange,
    PreparedHashCol,
    FastSingleHash (..),
    prepareHashCols,
    fastSingleHash,
    hashPreparedRange,
    parRowHashThreshold,
) where

import Control.Monad.ST (ST)
import Data.Int (Int32)
import Data.Maybe (isNothing)
import qualified Data.Text as T
import qualified Data.Text.Array as A
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Type.Reflection (typeRep)

import DataFrame.Internal.Algorithms.Hash (
    fnvOffset,
    mixBytes,
    mixDouble,
    mixInt,
    mixShow,
    mixText,
    nullSalt,
 )
import DataFrame.Internal.Column.Base (
    Column (..),
    materializeMerged,
 )
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    bitmapTestBit,
 )
import DataFrame.Internal.Column.Types (
    SBool (..),
    sFloating,
    sIntegral,
 )
import DataFrame.Internal.Control.Parallel (parGenerateUnboxedST)
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (..),
    PackedSel (..),
    PackedTextData (..),
    offAt,
    offCount,
    packedSlice,
    selAt,
 )

-- | Unboxed single-key hash source for zero-allocation streaming join probes.
data FastSingleHash
    = SingleIntHash !(VU.Vector Int)
    | SingleDict32Hash !(VU.Vector Int32) !Int !(VU.Vector Int)
    | SingleContig32Hash !A.Array !(VU.Vector Int32)

-- | Extract a zero-allocation unboxed hash source when probing on one column.
fastSingleHash :: [PreparedHashCol] -> Maybe FastSingleHash
fastSingleHash [DictHashedCol (Sel32 s) dictSize dictHashes] =
    Just (SingleDict32Hash s dictSize dictHashes)
fastSingleHash [RawHashCol (UnboxedColumn Nothing (v :: VU.Vector a))]
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        Just (SingleIntHash v)
fastSingleHash [RawHashCol (PackedText Nothing p)]
    | Nothing <- ptSel p
    , Offs32 ov <- ptOffsets p =
        Just (SingleContig32Hash (ptBytes p) ov)
fastSingleHash _ = Nothing

-- | Pre-classified column with optional precomputed dictionary UTF-8 hashes.
data PreparedHashCol
    = DictHashedCol !PackedSel !Int !(VU.Vector Int)
    | RawHashCol !Column

-- | Share small and medium dictionary hash tables across parallel chunks.
prepareHashCols :: Bool -> Int -> [Column] -> [PreparedHashCol]
prepareHashCols _ _ [] = []
prepareHashCols useDictCodes totalRows cols =
    map (prepOne . materializeMerged) cols
  where
    prepOne col@(PackedText Nothing p)
        | not (useDictCodes && ptCanonicalSel p)
        , Just sel <- ptSel p
        , let !dictSize = offCount (ptOffsets p) - 1
        , dictSize > 0 && dictSize * 2 <= totalRows =
            let !arr = ptBytes p
                !offs = ptOffsets p
                !dictHashes =
                    parGenerateUnboxedST parRowHashThreshold dictSize $ \mv !lo !hi ->
                        let fill !r
                                | r >= hi = pure ()
                                | otherwise = do
                                    let !o = offAt offs r
                                        !l = offAt offs (r + 1) - o
                                    VUM.unsafeWrite mv (r - lo) (mixBytes fnvOffset arr o l)
                                    fill (r + 1)
                         in fill lo
             in DictHashedCol sel dictSize dictHashes
    prepOne col = RawHashCol col

-- | Hash a row range from pre-prepared columns into a 0-based slice @mv@.
hashPreparedRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> [PreparedHashCol] -> ST s ()
hashPreparedRange _ mv _ _ [] = VUM.set mv fnvOffset
hashPreparedRange useDictCodes mv lo hi (p0 : rest) = do
    case p0 of
        DictHashedCol sel dictSize dictHashes ->
            seedPrecomputedDict mv lo hi sel dictSize dictHashes
        RawHashCol c0 -> seedColumnRange useDictCodes mv lo hi c0
    mapM_ mixRest rest
  where
    mixRest (DictHashedCol sel dictSize dictHashes) =
        mixPrecomputedDict mv lo hi sel dictSize dictHashes
    mixRest (RawHashCol c) =
        mixColumnRange useDictCodes mv lo hi c

mixPrecomputedDict ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    PackedSel ->
    Int ->
    VU.Vector Int ->
    ST s ()
mixPrecomputedDict mv !lo !hi !sel !dictSize !dictHashes = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            !h <- VUM.unsafeRead mv j
            let !r = selAt sel (lo + j)
                !dh =
                    if r >= 0 && r < dictSize
                        then VU.unsafeIndex dictHashes r
                        else fnvOffset
            VUM.unsafeWrite mv j (mixInt h dh)
            go (j + 1)

seedPrecomputedDict ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    PackedSel ->
    Int ->
    VU.Vector Int ->
    ST s ()
seedPrecomputedDict mv !lo !hi !sel !dictSize !dictHashes = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !r = selAt sel (lo + j)
                !h =
                    if r >= 0 && r < dictSize
                        then VU.unsafeIndex dictHashes r
                        else fnvOffset
            VUM.unsafeWrite mv j h
            go (j + 1)

-- | Row count from which the parallel hash beats the sequential single range.
parRowHashThreshold :: Int
parRowHashThreshold = 200000

-- | Compute the per-row key hash over the selected key columns.
computeRowHashes :: Int -> [Column] -> VU.Vector Int
computeRowHashes = computeRowHashesWith False

-- | 'computeRowHashes' with an explicit dictionary-code switch.
computeRowHashesWith :: Bool -> Int -> [Column] -> VU.Vector Int
computeRowHashesWith useDictCodes n selected
    | n <= 0 = VU.empty
    | otherwise =
        let !prepped = prepareHashCols useDictCodes n selected
         in parGenerateUnboxedST parRowHashThreshold n $ \mv !lo !hi ->
                hashPreparedRange useDictCodes mv lo hi prepped

-- | Mix every selected column over @[lo, hi)@ into a 0-based slice @mv@.
hashRowRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> [Column] -> ST s ()
hashRowRange _ mv _ _ [] = VUM.set mv fnvOffset
hashRowRange useDictCodes mv lo hi (c0 : rest) = do
    seedColumnRange useDictCodes mv lo hi c0
    mapM_ (mixColumnRange useDictCodes mv lo hi) rest

-- | Seed @mv@ directly from the first column without a prior 'VUM.set' pass.
seedColumnRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> Column -> ST s ()
seedColumnRange useDictCodes mv lo hi = \case
    c@(MergedColumn _ _) ->
        seedColumnRange useDictCodes mv lo hi (materializeMerged c)
    UnboxedColumn ubm (v :: VU.Vector a) ->
        case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> seedUnboxedRange mv lo hi ubm mixInt v
            Nothing ->
                case testEquality (typeRep @a) (typeRep @Double) of
                    Just Refl -> seedUnboxedRange mv lo hi ubm mixDouble v
                    Nothing ->
                        case sIntegral @a of
                            STrue ->
                                seedUnboxedRange
                                    mv
                                    lo
                                    hi
                                    ubm
                                    (\h d -> mixInt h (fromIntegral @a @Int d))
                                    v
                            SFalse ->
                                case sFloating @a of
                                    STrue ->
                                        seedUnboxedRange
                                            mv
                                            lo
                                            hi
                                            ubm
                                            (\h d -> mixDouble h (realToFrac d :: Double))
                                            v
                                    SFalse ->
                                        seedUnboxedRange mv lo hi ubm mixShow v
    BoxedColumn bm (v :: V.Vector a) ->
        case testEquality (typeRep @a) (typeRep @T.Text) of
            Just Refl -> seedBoxedRange mv lo hi bm mixText v
            Nothing -> seedBoxedRange mv lo hi bm mixShow v
    PackedText bm p -> seedPackedRange useDictCodes mv lo hi bm p

-- | Fold one column's values over @[lo, hi)@ into the running slice hashes.
mixColumnRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> Column -> ST s ()
mixColumnRange useDictCodes mv lo hi = \case
    c@(MergedColumn _ _) ->
        mixColumnRange useDictCodes mv lo hi (materializeMerged c)
    UnboxedColumn ubm (v :: VU.Vector a) ->
        case testEquality (typeRep @a) (typeRep @Int) of
            Just Refl -> unboxedRange mv lo hi ubm mixInt v
            Nothing ->
                case testEquality (typeRep @a) (typeRep @Double) of
                    Just Refl -> unboxedRange mv lo hi ubm mixDouble v
                    Nothing ->
                        case sIntegral @a of
                            STrue ->
                                unboxedRange
                                    mv
                                    lo
                                    hi
                                    ubm
                                    (\h d -> mixInt h (fromIntegral @a @Int d))
                                    v
                            SFalse ->
                                case sFloating @a of
                                    STrue ->
                                        unboxedRange
                                            mv
                                            lo
                                            hi
                                            ubm
                                            (\h d -> mixDouble h (realToFrac d :: Double))
                                            v
                                    SFalse ->
                                        unboxedRange mv lo hi ubm mixShow v
    BoxedColumn bm (v :: V.Vector a) ->
        case testEquality (typeRep @a) (typeRep @T.Text) of
            Just Refl -> boxedRange mv lo hi bm mixText v
            Nothing -> boxedRange mv lo hi bm mixShow v
    PackedText bm p -> packedRange useDictCodes mv lo hi bm p

-- | Mix an unboxed column's range, mixing 'nullSalt' at null slots.
unboxedRange ::
    (VU.Unbox a) =>
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    (Int -> a -> Int) ->
    VU.Vector a ->
    ST s ()
unboxedRange mv !lo !hi ubm mix v = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !i = lo + j
            h <- VUM.unsafeRead mv j
            let !h' = case ubm of
                    Just bm | not (bitmapTestBit bm i) -> mixInt h nullSalt
                    _ -> mix h (VU.unsafeIndex v i)
            VUM.unsafeWrite mv j h'
            go (j + 1)
{-# INLINE unboxedRange #-}

boxedRange ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    (Int -> a -> Int) ->
    V.Vector a ->
    ST s ()
boxedRange mv !lo !hi bm mix v = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !i = lo + j
            h <- VUM.unsafeRead mv j
            let !h' = case bm of
                    Just bm' | not (bitmapTestBit bm' i) -> mixInt h nullSalt
                    _ -> mix h (V.unsafeIndex v i)
            VUM.unsafeWrite mv j h'
            go (j + 1)
{-# INLINE boxedRange #-}

-- | Mix a packed-text column's range over its raw UTF-8 byte slices.
packedRange ::
    Bool ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    PackedTextData ->
    ST s ()
packedRange useDictCodes mv !lo !hi bm p =
    case ptSel p of
        Just sel | useDictCodes && ptCanonicalSel p -> codes sel
        Nothing -> contiguous (ptBytes p) (ptOffsets p)
        Just _ -> selected
  where
    !len = hi - lo
    valid i = case bm of
        Just bm' -> bitmapTestBit bm' i
        Nothing -> True
    contiguous !arr !offs = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                h <- VUM.unsafeRead mv j
                let !o = offAt offs i
                    !l = offAt offs (i + 1) - o
                    !h' = if valid i then mixBytes h arr o l else mixInt h nullSalt
                VUM.unsafeWrite mv j h'
                go (j + 1)
    selected = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                h <- VUM.unsafeRead mv j
                let !h' =
                        if valid i
                            then let (arr, o, l) = packedSlice p i in mixBytes h arr o l
                            else mixInt h nullSalt
                VUM.unsafeWrite mv j h'
                go (j + 1)
    codes !sel = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                h <- VUM.unsafeRead mv j
                let !h' =
                        if valid i
                            then mixInt h (selAt sel i)
                            else mixInt h nullSalt
                VUM.unsafeWrite mv j h'
                go (j + 1)
{-# INLINE packedRange #-}

seedUnboxedRange ::
    (VU.Unbox a) =>
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    (Int -> a -> Int) ->
    VU.Vector a ->
    ST s ()
seedUnboxedRange mv !lo !hi ubm mix v = case ubm of
    Nothing ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (mix fnvOffset (VU.unsafeIndex v (lo + j)))
                    go (j + 1)
         in go 0
    Just bm ->
        let !nullHash = mixInt fnvOffset nullSalt
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                        !h =
                            if bitmapTestBit bm i
                                then mix fnvOffset (VU.unsafeIndex v i)
                                else nullHash
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0
  where
    !len = hi - lo
{-# INLINE seedUnboxedRange #-}

seedBoxedRange ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    (Int -> a -> Int) ->
    V.Vector a ->
    ST s ()
seedBoxedRange mv !lo !hi bm mix v = go 0
  where
    !len = hi - lo
    !nullHash = mixInt fnvOffset nullSalt
    go !j
        | j >= len = pure ()
        | otherwise = do
            let !i = lo + j
                !h = case bm of
                    Just bm' | not (bitmapTestBit bm' i) -> nullHash
                    _ -> mix fnvOffset (V.unsafeIndex v i)
            VUM.unsafeWrite mv j h
            go (j + 1)
{-# INLINE seedBoxedRange #-}

-- | Seed @mv@ from a packed-text column, caching dictionary hashes when small.
seedPackedRange ::
    Bool ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    Maybe Bitmap ->
    PackedTextData ->
    ST s ()
seedPackedRange useDictCodes mv !lo !hi bm p =
    case ptSel p of
        Just sel
            | useDictCodes && ptCanonicalSel p -> seedCodes sel
            | isNothing bm
            , let !dictSize = offCount (ptOffsets p) - 1
            , dictSize > 0 && dictSize * 2 < len ->
                seedDictCached sel dictSize (ptBytes p) (ptOffsets p)
        Nothing -> seedContiguous (ptBytes p) (ptOffsets p)
        Just _ -> seedSelected
  where
    !len = hi - lo
    !nullHash = mixInt fnvOffset nullSalt
    valid i = case bm of
        Just bm' -> bitmapTestBit bm' i
        Nothing -> True
    seedDictCached !sel !dictSize !arr !offs =
        let !dictHashes =
                VU.generate dictSize $ \r ->
                    let !o = offAt offs r
                        !l = offAt offs (r + 1) - o
                     in mixBytes fnvOffset arr o l
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !r = selAt sel (lo + j)
                        !h =
                            if r >= 0 && r < dictSize
                                then VU.unsafeIndex dictHashes r
                                else fnvOffset
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0
    seedContiguous !arr !offs
        | isNothing bm = case offs of
            Offs32 ov
                | len > 0 ->
                    let go !j !prevO
                            | j >= len = pure ()
                            | otherwise = do
                                let !nextO = fromIntegral (VU.unsafeIndex ov (lo + j + 1))
                                VUM.unsafeWrite
                                    mv
                                    j
                                    (mixBytes fnvOffset arr prevO (nextO - prevO))
                                go (j + 1) nextO
                     in go 0 (fromIntegral (VU.unsafeIndex ov lo))
            Offs64 ov
                | len > 0 ->
                    let go !j !prevO
                            | j >= len = pure ()
                            | otherwise = do
                                let !nextO = VU.unsafeIndex ov (lo + j + 1)
                                VUM.unsafeWrite
                                    mv
                                    j
                                    (mixBytes fnvOffset arr prevO (nextO - prevO))
                                go (j + 1) nextO
                     in go 0 (VU.unsafeIndex ov lo)
            _ -> pure ()
        | otherwise = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                    !o = offAt offs i
                    !l = offAt offs (i + 1) - o
                    !h = if valid i then mixBytes fnvOffset arr o l else nullHash
                VUM.unsafeWrite mv j h
                go (j + 1)
    seedSelected = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                    !h =
                        if valid i
                            then let (arr, o, l) = packedSlice p i in mixBytes fnvOffset arr o l
                            else nullHash
                VUM.unsafeWrite mv j h
                go (j + 1)
    seedCodes !sel = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !i = lo + j
                    !h =
                        if valid i
                            then mixInt fnvOffset (selAt sel i)
                            else nullHash
                VUM.unsafeWrite mv j h
                go (j + 1)
{-# INLINE seedPackedRange #-}
