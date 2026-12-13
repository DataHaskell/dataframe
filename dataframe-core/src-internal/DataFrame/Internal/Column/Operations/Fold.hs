{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Column folds, grouped folds, and head extraction.
module DataFrame.Internal.Column.Operations.Fold where

import qualified Data.Vector as VB
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad (join, when)
import Control.Monad.ST (ST, runST)
import Data.Maybe (fromMaybe, isNothing)
import Data.Type.Equality (TestEquality (..))
import DataFrame.Errors (
    DataFrameException (EmptyDataSetException, TypeMismatchException),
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
import DataFrame.Internal.Column.Conversion (fromVector)
import DataFrame.Internal.Column.Operations.Primitives
import DataFrame.Internal.Column.Types
import Type.Reflection (Typeable, typeRep, type (:~:) (Refl))

compiledFoldl ::
    forall a b.
    (Typeable a, Typeable b) => Maybe ((b -> a -> b) -> b -> VU.Vector a -> b)
compiledFoldl = join (withKnownElem @a (\Refl -> withKnownElem @b (\Refl -> VU.foldl')))

compiledFoldl1 ::
    forall a. (Typeable a) => Maybe ((a -> a -> a) -> VU.Vector a -> a)
compiledFoldl1 = withKnownElem @a (\Refl -> VU.foldl1')

-- | Fold (right) column with index, skipping null rows.
ifoldrColumn ::
    forall a b.
    (Columnable a, Columnable b) =>
    (Int -> a -> b -> b) -> b -> Column -> Either DataFrameException b
ifoldrColumn f acc = \case
    BoxedColumn bm column -> foldrWorker bm column
    UnboxedColumn bm column -> foldrWorker bm column
    c@(PackedText _ _) -> ifoldrColumn f acc (materializePacked c)
    c@(MergedColumn _ _) -> ifoldrColumn f acc (materializeMerged c)
  where
    foldrWorker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException b
    foldrWorker bm vec = case testEquality (typeRep @a) (typeRep @c) of
        Just Refl -> pure $ case nullsIn (VG.length vec) bm of
            Nothing -> VG.ifoldr f acc vec
            Just nulls -> VG.ifoldr (\i x r -> if bitmapTestBit nulls i then f i x r else r) acc vec
        Nothing ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "ifoldrColumn"
                        , errorColumnName = Nothing
                        }

-- | Left fold over a column, skipping null rows.
foldlColumn ::
    forall a b.
    (Columnable a, Columnable b) =>
    (b -> a -> b) -> b -> Column -> Either DataFrameException b
foldlColumn f acc = \case
    BoxedColumn bm column -> foldlWorker bm column
    UnboxedColumn bm (column :: VU.Vector c)
        | Just Refl <- testEquality (typeRep @a) (typeRep @c)
        , Nothing <- nullsIn (VU.length column) bm ->
            pure (fromMaybe VU.foldl' compiledFoldl f acc column)
        | otherwise -> foldlWorker bm column
    c@(PackedText _ _) -> foldlColumn f acc (materializePacked c)
    c@(MergedColumn _ _) -> foldlColumn f acc (materializeMerged c)
  where
    foldlWorker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException b
    foldlWorker bm vec = case testEquality (typeRep @a) (typeRep @c) of
        Just Refl -> pure $ case nullsIn (VG.length vec) bm of
            Nothing -> VG.foldl' f acc vec
            Just nulls -> VG.ifoldl' (\r i x -> if bitmapTestBit nulls i then f r x else r) acc vec
        Nothing -> case testEquality (typeRep @a) (typeRep @(Maybe c)) of
            Just Refl -> pure $ case nullsIn (VG.length vec) bm of
                Nothing -> VG.foldl' (\r x -> f r (Just x)) acc vec
                Just nulls ->
                    VG.ifoldl'
                        (\r i x -> f r (if bitmapTestBit nulls i then Just x else Nothing))
                        acc
                        vec
            Nothing -> typeMismatch
      where
        typeMismatch =
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "foldlColumn"
                        , errorColumnName = Nothing
                        }

-- | Left fold seeded with the first valid row, skipping null rows.
foldl1Column ::
    forall a.
    (Columnable a) =>
    (a -> a -> a) -> Column -> Either DataFrameException a
foldl1Column f = \case
    BoxedColumn bm column -> foldl1Worker bm column
    UnboxedColumn bm (column :: VU.Vector c)
        | Just Refl <- testEquality (typeRep @a) (typeRep @c)
        , Nothing <- nullsIn (VU.length column) bm ->
            pure (fromMaybe VU.foldl1' compiledFoldl1 f column)
        | otherwise -> foldl1Worker bm column
    c@(PackedText _ _) -> foldl1Column f (materializePacked c)
    c@(MergedColumn _ _) -> foldl1Column f (materializeMerged c)
  where
    foldl1Worker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException a
    foldl1Worker bm vec = case testEquality (typeRep @a) (typeRep @c) of
        Just Refl -> case nullsIn (VG.length vec) bm of
            Nothing -> pure (VG.foldl1' f vec)
            Just nulls ->
                let step r i x
                        | not (bitmapTestBit nulls i) = r
                        | otherwise = Just $! maybe x (`f` x) r
                 in maybe
                        (Left (EmptyDataSetException "foldl1Column"))
                        Right
                        (VG.ifoldl' step Nothing vec)
        Nothing ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "foldl1Column"
                        , errorColumnName = Nothing
                        }

-- | O(n) Seedless fold over groups using each group's first element as seed.
foldl1DirectGroups ::
    forall a.
    (Columnable a) =>
    (a -> a -> a) ->
    Column ->
    VU.Vector Int ->
    VU.Vector Int ->
    Either DataFrameException Column
foldl1DirectGroups f col valueIndices offsets
    | VU.length offsets <= 1 = pure $ fromVector @a VB.empty
    | otherwise = case col of
        UnboxedColumn bm (vec :: VU.Vector d) -> uncurry UnboxedColumn <$> foldl1Worker bm vec
        BoxedColumn bm (vec :: VB.Vector d) -> uncurry BoxedColumn <$> foldl1Worker bm vec
        PackedText _ _ -> foldl1DirectGroups f (materializePacked col) valueIndices offsets
        MergedColumn _ _ -> foldl1DirectGroups f (materializeMerged col) valueIndices offsets
  where
    nGroups = VU.length offsets - 1
    foldl1Worker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException (Maybe Bitmap, v c)
    foldl1Worker bm vec = case testEquality (typeRep @a) (typeRep @c) of
        Just Refl -> Right $ case nullsIn (VG.length vec) bm of
            Nothing -> (Nothing, VG.generate nGroups foldGroup)
            Just nulls ->
                -- A group of all-null rows has no seed, so it is null.
                let groups = VG.generate nGroups (foldValidGroup nulls) :: VB.Vector (Maybe c)
                    empty = VU.filter (isNothing . VB.unsafeIndex groups) (VU.enumFromN 0 nGroups)
                    placeholder k = VG.unsafeIndex vec (VU.unsafeIndex valueIndices (VU.unsafeIndex offsets k))
                 in ( Just (buildBitmapFromNulls' nGroups empty)
                    , VG.generate nGroups (\k -> fromMaybe (placeholder k) (VB.unsafeIndex groups k))
                    )
          where
            row i = VG.unsafeIndex vec (VU.unsafeIndex valueIndices i)
            foldGroup k =
                let !s = VU.unsafeIndex offsets k
                    !e = VU.unsafeIndex offsets (k + 1)
                 in go (s + 1) e (row s)
            go !i !e !acc
                | i >= e = acc
                | otherwise = go (i + 1) e $! f acc (row i)
            foldValidGroup nulls k = goValid (VU.unsafeIndex offsets k) Nothing
              where
                !e = VU.unsafeIndex offsets (k + 1)
                goValid !i acc
                    | i >= e = acc
                    | not (bitmapTestBit nulls (VU.unsafeIndex valueIndices i)) =
                        goValid (i + 1) acc
                    | otherwise = goValid (i + 1) (Just $! maybe (row i) (`f` row i) acc)
        Nothing ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "foldl1DirectGroups"
                        , errorColumnName = Nothing
                        }
{-# INLINEABLE foldl1DirectGroups #-}

-- | O(n) fold over groups by scanning the column linearly.
foldLinearGroups ::
    forall b acc.
    (Columnable b, Columnable acc) =>
    (acc -> b -> acc) ->
    acc ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
foldLinearGroups f seed col rowToGroup nGroups
    | nGroups == 0 = Right (fromVector @acc VB.empty)
    | otherwise = case col of
        UnboxedColumn bm (vec :: VU.Vector d) -> foldLinearWorker bm vec
        BoxedColumn bm (vec :: VB.Vector d) -> foldLinearWorker bm vec
        PackedText _ _ ->
            foldLinearGroups f seed (materializePacked col) rowToGroup nGroups
        MergedColumn _ _ ->
            foldLinearGroups f seed (materializeMerged col) rowToGroup nGroups
  where
    -- Null rows are skipped; a group with no valid rows keeps the seed.
    foldLinearWorker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException Column
    foldLinearWorker bm vec = case testEquality (typeRep @b) (typeRep @c) of
        Just Refl ->
            let nulls = nullsIn (VG.length vec) bm
             in Right $
                    runST $
                        runWith
                            ( \readAt writeAt ->
                                VG.iforM_ vec $ \row x -> when (validAt nulls row) $ do
                                    let !k = VG.unsafeIndex rowToGroup row
                                    cur <- readAt k
                                    writeAt k $! f cur x
                            )
        Nothing -> case testEquality (typeRep @b) (typeRep @(Maybe c)) of
            Just Refl ->
                let nulls = nullsIn (VG.length vec) bm
                 in Right $
                        runST $
                            runWith
                                ( \readAt writeAt ->
                                    VG.iforM_ vec $ \row x -> do
                                        let !k = VG.unsafeIndex rowToGroup row
                                        cur <- readAt k
                                        writeAt k $!
                                            f cur (if validAt nulls row then Just x else Nothing)
                                )
            Nothing -> typeMismatch
      where
        typeMismatch =
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @b)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "foldLinearGroups"
                        , errorColumnName = Nothing
                        }

    runWith ::
        forall s.
        ((Int -> ST s acc) -> (Int -> acc -> ST s ()) -> ST s ()) ->
        ST s Column
    runWith body = case sUnbox @acc of
        STrue -> do
            accs <- VUM.replicate nGroups seed
            body (VUM.unsafeRead accs) (VUM.unsafeWrite accs)
            UnboxedColumn Nothing <$> VU.unsafeFreeze accs
        SFalse -> do
            accs <- VBM.replicate nGroups seed
            body (VBM.unsafeRead accs) (VBM.unsafeWrite accs)
            fromVector @acc <$> VB.unsafeFreeze accs
    {-# INLINE runWith #-}
{-# INLINEABLE foldLinearGroups #-}

-- | The first valid row.
headColumn :: forall a. (Columnable a) => Column -> Either DataFrameException a
headColumn = \case
    BoxedColumn bm col -> headWorker bm col
    UnboxedColumn bm col -> headWorker bm col
    c@(PackedText _ _) -> headColumn (materializePacked c)
    c@(MergedColumn _ _) -> headColumn (mergedHead c)
  where
    headWorker ::
        forall c v.
        (Typeable c, VG.Vector v c) =>
        Maybe Bitmap ->
        v c ->
        Either DataFrameException a
    headWorker bm vec = case testEquality (typeRep @a) (typeRep @c) of
        Just Refl ->
            case VU.find (validAt bm) (VU.enumFromN 0 (VG.length vec)) of
                Nothing -> Left (EmptyDataSetException "headColumn")
                Just i -> pure (VG.unsafeIndex vec i)
        Nothing ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @a)
                        , expectedType = Right (typeRep @c)
                        , callingFunctionName = Just "headColumn"
                        , errorColumnName = Nothing
                        }
