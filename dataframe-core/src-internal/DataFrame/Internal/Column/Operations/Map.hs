{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Column mapping, forcing, mutable column lifecycle, and packed text map.
module DataFrame.Internal.Column.Operations.Map where

import qualified Data.Text as T
import qualified Data.Text.Array as A
import Data.Text.Internal (Text (Text))
import qualified Data.Vector as VB
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad (join)
import Control.Monad.ST (runST)
import Data.Maybe (fromMaybe)
import Data.Type.Equality (TestEquality (..))
import DataFrame.Errors (DataFrameException)
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bitmap (Bitmap, bitmapTestBit)
import DataFrame.Internal.Column.Conversion (
    fromVector,
    throwTypeMismatch,
 )
import DataFrame.Internal.Column.Operations.Primitives
import DataFrame.Internal.Column.Types
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    parChunksWith,
    parThreshold,
 )
import DataFrame.Internal.Data.PackedText (
    PackedSel (..),
    PackedTextData (..),
    mkPackedContiguous,
    offCount,
    packedIndexText,
    packedLength,
    selAt,
 )
import GHC.Conc (pseq)
import Type.Reflection (Typeable, typeRep, type (:~:) (Refl))

-- | Force evaluation of all elements in a column.
forceColumn :: Column -> ()
forceColumn (BoxedColumn Nothing (v :: VB.Vector a)) = VB.foldl' (const (`seq` ())) () v
forceColumn (BoxedColumn (Just bm) (v :: VB.Vector a)) =
    let n = VB.length v
        go !i
            | i >= n = ()
            | bitmapTestBit bm i = VB.unsafeIndex v i `seq` go (i + 1)
            | otherwise = go (i + 1)
     in go 0
forceColumn (UnboxedColumn _ v) = v `seq` ()
forceColumn (PackedText _ (PackedTextData arr offs sel _)) = arr `seq` offs `seq` sel `seq` ()
forceColumn (MergedColumn a b) =
    forceColumn a `seq` forceColumn b `seq` checkMergedNoBothNull a b

-- | Surface the deferred both-sides-null error of a 'MergedColumn'.
checkMergedNoBothNull :: Column -> Column -> ()
checkMergedNoBothNull a b = case (columnBitmap a, columnBitmap b) of
    (Just ba, Just bb) ->
        let !n = min (columnLength a) (columnLength b)
            go !i
                | i >= n = ()
                | bitmapTestBit ba i || bitmapTestBit bb i = go (i + 1)
                | otherwise = error "mkMergedColumns: both null"
         in go 0
    _ -> ()

-- | Allocate a mutable column of size @n@ matching the given column.
newMutableColumn :: Int -> Column -> IO MutableColumn
newMutableColumn n (BoxedColumn _ (_ :: VB.Vector a)) =
    MBoxedColumn <$> (VBM.new n :: IO (VBM.IOVector a))
newMutableColumn n (UnboxedColumn _ (_ :: VU.Vector a)) =
    MUnboxedColumn <$> (VUM.new n :: IO (VUM.IOVector a))
newMutableColumn n c@(PackedText _ _) = newMutableColumn n (materializePacked c)
newMutableColumn n c@(MergedColumn _ _) = newMutableColumn n (materializeMerged c)

-- | Copy a column chunk into a mutable column starting at offset @off@.
copyIntoMutableColumn :: MutableColumn -> Int -> Column -> IO ()
copyIntoMutableColumn mv off c@(MergedColumn _ _) =
    copyIntoMutableColumn mv off (materializeMerged c)
copyIntoMutableColumn (MBoxedColumn (mv :: VBM.IOVector b)) off (BoxedColumn _ (v :: VB.Vector a)) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> VG.imapM_ (\i x -> VBM.unsafeWrite mv (off + i) x) v
        Nothing -> error "copyIntoMutableColumn: Boxed type mismatch"
copyIntoMutableColumn (MUnboxedColumn (mv :: VUM.IOVector b)) off (UnboxedColumn _ (v :: VU.Vector a)) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> VG.imapM_ (\i x -> VUM.unsafeWrite mv (off + i) x) v
        Nothing -> error "copyIntoMutableColumn: Unboxed type mismatch"
copyIntoMutableColumn mc off c@(PackedText _ _) =
    copyIntoMutableColumn mc off (materializePacked c)
copyIntoMutableColumn _ _ _ =
    error "copyIntoMutableColumn: constructor mismatch"

-- | Freeze a mutable column into an immutable column.
freezeMutableColumn :: MutableColumn -> IO Column
freezeMutableColumn (MBoxedColumn mv) = BoxedColumn Nothing <$> VB.unsafeFreeze mv
freezeMutableColumn (MUnboxedColumn mv) = UnboxedColumn Nothing <$> VU.unsafeFreeze mv

-- | Freeze a mutable column into an @Either Text a@ column.
freezeColumnEither :: [(Int, T.Text)] -> MutableColumn -> IO Column
freezeColumnEither nulls (MBoxedColumn col) = do
    frozen <- VB.unsafeFreeze col
    let nullMap = nulls
    pure $
        BoxedColumn Nothing $
            VB.imap
                ( \i v -> case lookup i nullMap of
                    Just t -> Left t
                    Nothing -> Right v
                )
                frozen
freezeColumnEither nulls (MUnboxedColumn col) = do
    c <- VU.unsafeFreeze col
    let nullMap = nulls
    pure $
        BoxedColumn Nothing $
            VB.generate (VU.length c) $ \i ->
                case lookup i nullMap of
                    Just t -> Left t
                    Nothing -> Right (c VU.! i)
{-# INLINE freezeColumnEither #-}

-- | 'Nothing' for element types without a compiled loop.
compiledMap ::
    forall a c.
    (Typeable a, Typeable c) => Maybe ((a -> c) -> VU.Vector a -> VU.Vector c)
compiledMap = join (withKnownElem @a (\Refl -> withKnownElem @c (\Refl -> mapLoop)))

mapLoop :: (VU.Unbox a, VU.Unbox c) => (a -> c) -> VU.Vector a -> VU.Vector c
mapLoop f v = parGenerateUnboxedInline (VU.length v) (f . VU.unsafeIndex v)
{-# INLINE mapLoop #-}

-- | An internal function to map a function over the values of a column.
mapColumn ::
    forall b c.
    (Columnable b, Columnable c) =>
    (b -> c) -> Column -> Either DataFrameException Column
mapColumn f = \case
    BoxedColumn bm (col :: VB.Vector a) -> runBoxed bm col
    UnboxedColumn bm (col :: VU.Vector a) -> runUnboxed bm col
    PackedText Nothing p
        | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text) ->
            Right (mapPacked p)
    c@(PackedText _ _) -> mapColumn f (materializePacked c)
    c@(MergedColumn _ _) -> mapColumn f (materializeMerged c)
  where
    -- Decode packed rows individually and map dictionary entries once each.
    mapPacked :: (b ~ T.Text) => PackedTextData -> Column
    mapPacked p@(PackedTextData arr offs msel _)
        | Just sel <- msel
        , let !dictN = max 0 (offCount offs - 1)
              !n = packedLength p
        , dictN > 0
        , dictN * 2 <= n
        , not (selHasNegative sel) =
            let baseP = PackedTextData arr offs Nothing False
             in case testEquality (typeRep @c) (typeRep @T.Text) of
                    Just Refl -> case packedMapText dictN (f . packedIndexText baseP) of
                        PackedText Nothing (PackedTextData dArr' dOffs' _ _) ->
                            PackedText Nothing (PackedTextData dArr' dOffs' (Just sel) False)
                        other -> other
                    Nothing -> case sUnbox @c of
                        STrue ->
                            let !dictOut = parGenerateUnboxed dictN (f . packedIndexText baseP)
                             in UnboxedColumn
                                    Nothing
                                    (parGenerateUnboxed n (VU.unsafeIndex dictOut . selAt sel))
                        SFalse ->
                            let !dictOut = VB.generate dictN (f . packedIndexText baseP)
                             in fromVector @c (VB.generate n (VB.unsafeIndex dictOut . selAt sel))
    mapPacked p =
        let !n = packedLength p
         in case testEquality (typeRep @c) (typeRep @T.Text) of
                Just Refl -> packedMapText n (f . packedIndexText p)
                Nothing -> case sUnbox @c of
                    STrue -> UnboxedColumn Nothing (parGenerateUnboxed n (f . packedIndexText p))
                    SFalse -> fromVector @c (VB.generate n (f . packedIndexText p))

    selHasNegative :: PackedSel -> Bool
    selHasNegative (Sel32 sv) = VU.any (< 0) sv
    selHasNegative (Sel64 sv) = VU.any (< 0) sv
    runBoxed ::
        forall a.
        (Columnable a) =>
        Maybe Bitmap -> VB.Vector a -> Either DataFrameException Column
    runBoxed bm col = case testEquality (typeRep @b) (typeRep @(Maybe a)) of
        Just Refl ->
            let !n = VB.length col
             in Right $ case sUnbox @c of
                    STrue -> UnboxedColumn Nothing $
                        parGenerateUnboxed n $ \i ->
                            f
                                ( if maybe True (`bitmapTestBit` i) bm
                                    then Just (VB.unsafeIndex col i)
                                    else Nothing
                                )
                    SFalse -> fromVector @c $
                        VB.generate n $ \i ->
                            f
                                ( if maybe True (`bitmapTestBit` i) bm
                                    then Just (VB.unsafeIndex col i)
                                    else Nothing
                                )
        Nothing -> case testEquality (typeRep @a) (typeRep @b) of
            Just Refl ->
                let !n = VB.length col
                 in Right $ case sUnbox @c of
                        STrue -> UnboxedColumn bm $ case nullsIn n bm of
                            Nothing -> parGenerateUnboxed n (f . VB.unsafeIndex col)
                            Just nulls -> generateValidUnboxed nulls n (f . VB.unsafeIndex col)
                        SFalse -> case bm of
                            Nothing -> fromVector @c (VB.map f col)
                            Just b' -> generateValidBoxed b' n (f . VB.unsafeIndex col)
            Nothing -> throwTypeMismatch @a @b

    runUnboxed ::
        forall a.
        (Columnable a, VU.Unbox a) =>
        Maybe Bitmap -> VU.Vector a -> Either DataFrameException Column
    runUnboxed bm col = case testEquality (typeRep @b) (typeRep @(Maybe a)) of
        Just Refl ->
            let !n = VU.length col
             in Right $ case sUnbox @c of
                    STrue -> UnboxedColumn Nothing $
                        parGenerateUnboxed n $ \i ->
                            f
                                ( if maybe True (`bitmapTestBit` i) bm
                                    then Just (VU.unsafeIndex col i)
                                    else Nothing
                                )
                    SFalse -> fromVector @c $
                        VB.generate n $ \i ->
                            f
                                ( if maybe True (`bitmapTestBit` i) bm
                                    then Just (VU.unsafeIndex col i)
                                    else Nothing
                                )
        Nothing -> case testEquality (typeRep @a) (typeRep @b) of
            Just Refl ->
                let !n = VU.length col
                 in Right $ case sUnbox @c of
                        STrue -> UnboxedColumn bm $ case nullsIn n bm of
                            Nothing -> fromMaybe mapLoop compiledMap f col
                            Just nulls -> generateValidUnboxed nulls n (f . VU.unsafeIndex col)
                        SFalse -> case bm of
                            Nothing -> fromVector @c (VB.generate n (f . VU.unsafeIndex col))
                            Just b' -> generateValidBoxed b' n (f . VU.unsafeIndex col)
            Nothing -> throwTypeMismatch @a @b
{-# INLINEABLE mapColumn #-}

-- | Apply a function returning an unboxed result to an unboxed vector.
imapColumn ::
    forall b c.
    (Columnable b, Columnable c) =>
    (Int -> b -> c) -> Column -> Either DataFrameException Column
imapColumn f = \case
    BoxedColumn bm (col :: VB.Vector a) -> runBoxed bm col
    UnboxedColumn bm (col :: VU.Vector a) -> runUnboxed bm col
    c@(PackedText _ _) -> imapColumn f (materializePacked c)
    c@(MergedColumn _ _) -> imapColumn f (materializeMerged c)
  where
    runBoxed ::
        forall a.
        (Columnable a) =>
        Maybe Bitmap -> VB.Vector a -> Either DataFrameException Column
    runBoxed bm col = case testEquality (typeRep @a) (typeRep @b) of
        Just Refl ->
            let !n = VB.length col
             in Right $ case sUnbox @c of
                    STrue -> UnboxedColumn bm $ case nullsIn n bm of
                        Nothing -> VU.generate n (\i -> f i (VB.unsafeIndex col i))
                        Just nulls -> generateValidUnboxed nulls n (\i -> f i (VB.unsafeIndex col i))
                    SFalse -> case bm of
                        Nothing -> fromVector @c (VB.imap f col)
                        Just b' -> generateValidBoxed b' n (\i -> f i (VB.unsafeIndex col i))
        Nothing -> throwTypeMismatch @a @b

    runUnboxed ::
        forall a.
        (Columnable a, VU.Unbox a) =>
        Maybe Bitmap -> VU.Vector a -> Either DataFrameException Column
    runUnboxed bm col = case testEquality (typeRep @a) (typeRep @b) of
        Just Refl ->
            let !n = VU.length col
             in Right $ case sUnbox @c of
                    STrue -> UnboxedColumn bm $ case nullsIn n bm of
                        Nothing -> VU.imap f col
                        Just nulls -> generateValidUnboxed nulls n (\i -> f i (VU.unsafeIndex col i))
                    SFalse -> case bm of
                        Nothing -> fromVector @c (VB.imap f (VG.convert col))
                        Just b' -> generateValidBoxed b' n (\i -> f i (VU.unsafeIndex col i))
        Nothing -> throwTypeMismatch @a @b

-- | A packed text column of @f i@ per row, built chunk by chunk in parallel.
packedMapText :: Int -> (Int -> T.Text) -> Column
packedMapText n f =
    let chunks
            | n <= 0 = []
            | otherwise =
                parChunksWith
                    (\(a, o) -> a `pseq` o `pseq` ())
                    (chunksFor parThreshold n)
                    packRows
        totalBytes = sum [VU.unsafeIndex o (VU.length o - 1) | (_, o) <- chunks]
        totalRows = sum [VU.length o - 1 | (_, o) <- chunks]
     in runST $ do
            arr <- A.new (max 1 totalBytes)
            offs <- VUM.unsafeNew (totalRows + 1)
            VUM.unsafeWrite offs 0 0
            let splice !byteBase !rowBase ((a, o) : rest) = do
                    let !rows = VU.length o - 1
                        !used = VU.unsafeIndex o rows
                        writeOffs !i
                            | i > rows = pure ()
                            | otherwise = do
                                VUM.unsafeWrite offs (rowBase + i) (byteBase + VU.unsafeIndex o i)
                                writeOffs (i + 1)
                    A.copyI used arr byteBase a 0
                    writeOffs 1
                    splice (byteBase + used) (rowBase + rows) rest
                splice _ _ [] = pure ()
            splice 0 0 chunks
            farr <- A.unsafeFreeze arr
            foffs <- VU.unsafeFreeze offs
            pure (PackedText Nothing (mkPackedContiguous farr foffs))
  where
    -- One chunk's rows as (bytes, offsets); offsets are chunk-relative.
    packRows lo hi =
        let texts = VB.generate (hi - lo) (\i -> f (lo + i))
            lens = VU.generate (hi - lo) (textBytes . VB.unsafeIndex texts)
            offs = VU.scanl' (+) 0 lens
            bytes = VU.unsafeIndex offs (hi - lo)
            arr = runST $ do
                m <- A.new (max 1 bytes)
                VB.iforM_ texts $ \i (Text src off len) ->
                    A.copyI len m (VU.unsafeIndex offs i) src off
                A.unsafeFreeze m
         in (arr, offs)
    textBytes (Text _ _ len) = len
