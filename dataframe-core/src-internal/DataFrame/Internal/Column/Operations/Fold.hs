{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Column folds, grouped folds, and head extraction over two-layer Columns.
module DataFrame.Internal.Column.Operations.Fold (
    ifoldrColumn,
    foldlColumn,
    foldl1Column,
    foldl1DirectGroups,
    foldLinearGroups,
    headColumn,
) where

import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Unboxed as VU

import Control.Monad.ST (runST)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import Type.Reflection (TypeRep, Typeable, typeRep)

import DataFrame.Errors (
    DataFrameException (EmptyDataSetException, TypeMismatchException),
    TypeErrorContext (..),
 )
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    foldlSetBits,
    sliceBits,
    testBitSlice,
 )
import DataFrame.Internal.Column.Conversion (fromVector)
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    PrimitiveTag (..),
    indexLogical,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    IndexVector (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    primI64ToIntVec,
    primU64ToWordVec,
 )
import DataFrame.Internal.Column.Properties (columnTypeString)

ifoldrColumn ::
    forall a b.
    (Columnable a, Columnable b) =>
    (Int -> a -> b -> b) -> b -> Column -> Either DataFrameException b
ifoldrColumn f acc col@(Column (lt :: LogicalType c) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl ->
            let !n = arrayLength pa
                go !i !r
                    | i < 0 = r
                    | otherwise = go (i - 1) (f i (indexLogical lt pa i) r)
             in Right (go (n - 1) acc)
        Nothing -> case lt of
            LNullable (inner :: LogicalType d) ->
                case testEquality (typeRep @a) (logicalTypeRep inner) of
                    Just Refl ->
                        let !n = arrayLength pa
                            go !i !r
                                | i < 0 = r
                                | otherwise = case indexLogical lt pa i of
                                    Just x -> go (i - 1) (f i x r)
                                    Nothing -> go (i - 1) r
                         in Right (go (n - 1) acc)
                    Nothing -> mismatch @a "ifoldrColumn" col
            _ -> mismatch @a "ifoldrColumn" col

foldlColumn ::
    forall a b.
    (Columnable a, Columnable b) =>
    (b -> a -> b) -> b -> Column -> Either DataFrameException b
foldlColumn f acc col@(Column (lt :: LogicalType c) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl ->
            case lt of
                LPrimitive tag
                    | Just res <- foldPrimClean tag pa f acc -> Right res
                LNullable (LPrimitive tag)
                    | Just res <- foldPrimNullable tag pa f acc -> Right res
                _ ->
                    let !n = arrayLength pa
                        go !i !r
                            | i >= n = r
                            | otherwise = go (i + 1) (f r (indexLogical lt pa i))
                     in Right (go 0 acc)
        Nothing -> case lt of
            LNullable (inner :: LogicalType d) ->
                case testEquality (typeRep @a) (logicalTypeRep inner) of
                    Just Refl ->
                        case inner of
                            LPrimitive tag
                                | Just res <- foldPrimValid tag pa f acc -> Right res
                            _ ->
                                let !n = arrayLength pa
                                    go !i !r
                                        | i >= n = r
                                        | otherwise = case indexLogical lt pa i of
                                            Just x -> go (i + 1) (f r x)
                                            Nothing -> go (i + 1) r
                                 in Right (go 0 acc)
                    Nothing -> mismatch @a "foldlColumn" col
            _ -> case testEquality (typeRep @a) (typeRep @(Maybe c)) of
                Just Refl ->
                    case lt of
                        LPrimitive tag
                            | Just res <- foldPrimClean tag pa (\r x -> f r (Just x)) acc -> Right res
                        _ ->
                            let !n = arrayLength pa
                                go !i !r
                                    | i >= n = r
                                    | otherwise = go (i + 1) (f r (Just (indexLogical lt pa i)))
                             in Right (go 0 acc)
                Nothing -> mismatch @a "foldlColumn" col
{-# INLINEABLE foldlColumn #-}

-- | Dispatch a primitive column storage (flat 'PrimitiveStorage' or indirection
withPrimStorage ::
    forall d r.
    PrimitiveTag d ->
    PhysicalStorage ->
    ((Int -> d) -> r) ->
    Maybe r
withPrimStorage tag st k = case st of
    PrimitiveStorage pb -> withPrimBuf pb k
    DictionaryStorage ixs _ vals -> case arrayStorage vals of
        PrimitiveStorage pb -> case ixs of
            Indices32 s ->
                withPrimBuf pb (\atVal -> k (atVal . fromIntegral . VU.unsafeIndex s))
            Indices64 s ->
                withPrimBuf pb (\atVal -> k (atVal . fromIntegral . VU.unsafeIndex s))
        _ -> Nothing
    _ -> Nothing
  where
    withPrimBuf :: PrimitiveBuffer -> ((Int -> d) -> r) -> Maybe r
    withPrimBuf pb cont = case (tag, pb) of
        (PInt, PrimI64 v) -> let !iv = primI64ToIntVec v in Just (cont (VU.unsafeIndex iv))
        (PInt8, PrimI8 v) -> Just (cont (VU.unsafeIndex v))
        (PInt16, PrimI16 v) -> Just (cont (VU.unsafeIndex v))
        (PInt32, PrimI32 v) -> Just (cont (VU.unsafeIndex v))
        (PInt64, PrimI64 v) -> Just (cont (VU.unsafeIndex v))
        (PWord, PrimU64 v) -> let !wv = primU64ToWordVec v in Just (cont (VU.unsafeIndex wv))
        (PWord8, PrimU8 v) -> Just (cont (VU.unsafeIndex v))
        (PWord16, PrimU16 v) -> Just (cont (VU.unsafeIndex v))
        (PWord32, PrimU32 v) -> Just (cont (VU.unsafeIndex v))
        (PWord64, PrimU64 v) -> Just (cont (VU.unsafeIndex v))
        (PFloat, PrimF32 v) -> Just (cont (VU.unsafeIndex v))
        (PDouble, PrimF64 v) -> Just (cont (VU.unsafeIndex v))
        (PBool, PrimBit vbs) -> Just (cont (testBitSlice vbs))
        _ -> Nothing
    {-# INLINE withPrimBuf #-}
{-# INLINE withPrimStorage #-}

readPrimScalar :: forall d. PrimitiveTag d -> PhysicalArray -> Maybe d
readPrimScalar tag val1 = withPrimStorage tag (arrayStorage val1) (\at -> at 0)
{-# INLINE readPrimScalar #-}

foldPrimClean ::
    forall d b.
    PrimitiveTag d -> PhysicalArray -> (b -> d -> b) -> b -> Maybe b
foldPrimClean tag (PhysicalArray !n _ st) step !acc0
    | n <= 0 = Just acc0
    | otherwise = case st of
        EmptyStorage -> Just acc0
        BroadcastStorage val1 -> do
            !x0 <- readPrimScalar tag val1
            let go !i !r
                    | i >= n = r
                    | otherwise = go (i + 1) (step r x0)
            Just (go 0 acc0)
        _ ->
            withPrimStorage tag st $ \at ->
                let go !i !r
                        | i >= n = r
                        | otherwise = go (i + 1) (step r (at i))
                 in go 0 acc0
{-# INLINE foldPrimClean #-}

foldPrimValid ::
    forall d b.
    PrimitiveTag d -> PhysicalArray -> (b -> d -> b) -> b -> Maybe b
foldPrimValid tag pa@(PhysicalArray !n vm st) step !acc0 = case vm of
    AllNull -> Just acc0
    AllValid -> foldPrimClean tag pa step acc0
    SomeValid bs !nullCnt
        | n <= 0 -> Just acc0
        | otherwise -> case st of
            EmptyStorage -> Just acc0
            BroadcastStorage val1 -> do
                !x0 <- readPrimScalar tag val1
                let !validCnt = n - nullCnt
                    go !i !r
                        | i >= validCnt = r
                        | otherwise = go (i + 1) (step r x0)
                Just (go 0 acc0)
            _ ->
                withPrimStorage tag st $ \at ->
                    foldlSetBits (\r i -> step r (at i)) acc0 bs
{-# INLINE foldPrimValid #-}

foldPrimNullable ::
    forall d b.
    PrimitiveTag d -> PhysicalArray -> (b -> Maybe d -> b) -> b -> Maybe b
foldPrimNullable tag pa@(PhysicalArray !n vm st) step !acc0 = case vm of
    AllNull ->
        let go !i !r
                | i >= n = r
                | otherwise = go (i + 1) (step r Nothing)
         in Just (go 0 acc0)
    AllValid -> case st of
        BroadcastStorage val1
            | Just !x0 <- readPrimScalar tag val1 ->
                let jx0 = Just x0
                    go !i !r
                        | i >= n = r
                        | otherwise = go (i + 1) (step r jx0)
                 in Just (go 0 acc0)
        _ -> foldPrimClean tag pa (\r x -> step r (Just x)) acc0
    SomeValid bs _
        | n <= 0 -> Just acc0
        | otherwise -> case st of
            EmptyStorage ->
                let go !i !r
                        | i >= n = r
                        | otherwise = go (i + 1) (step r Nothing)
                 in Just (go 0 acc0)
            BroadcastStorage val1 -> do
                !x0 <- readPrimScalar tag val1
                let jx0 = Just x0
                    go !i !r
                        | i >= n = r
                        | testBitSlice bs i = go (i + 1) (step r jx0)
                        | otherwise = go (i + 1) (step r Nothing)
                Just (go 0 acc0)
            _ ->
                withPrimStorage tag st $ \at ->
                    let go !i !r
                            | i >= n = r
                            | testBitSlice bs i = go (i + 1) (step r (Just (at i)))
                            | otherwise = go (i + 1) (step r Nothing)
                     in go 0 acc0
{-# INLINE foldPrimNullable #-}

fold1PrimClean ::
    forall d.
    PrimitiveTag d ->
    PhysicalArray ->
    (d -> d -> d) ->
    Maybe (Either DataFrameException d)
fold1PrimClean tag (PhysicalArray !n _ st) f
    | n <= 0 = Just (Left (EmptyDataSetException "foldl1Column"))
    | otherwise = case st of
        EmptyStorage -> Just (Left (EmptyDataSetException "foldl1Column"))
        BroadcastStorage val1 -> do
            !x0 <- readPrimScalar tag val1
            let go !i !acc
                    | i >= n = acc
                    | otherwise = go (i + 1) (f acc x0)
            Just (Right (go 1 x0))
        _ ->
            withPrimStorage tag st $ \at ->
                let go !i !acc
                        | i >= n = acc
                        | otherwise = go (i + 1) (f acc (at i))
                 in Right (go 1 (at 0))
{-# INLINE fold1PrimClean #-}

fold1PrimValid ::
    forall d.
    PrimitiveTag d ->
    PhysicalArray ->
    (d -> d -> d) ->
    Maybe (Either DataFrameException d)
fold1PrimValid tag pa@(PhysicalArray !n vm st) f = case vm of
    AllNull -> Just (Left (EmptyDataSetException "foldl1Column"))
    AllValid -> fold1PrimClean tag pa f
    SomeValid bs !nullCnt
        | n <= nullCnt -> Just (Left (EmptyDataSetException "foldl1Column"))
        | otherwise -> case st of
            EmptyStorage -> Just (Left (EmptyDataSetException "foldl1Column"))
            BroadcastStorage val1 -> do
                !x0 <- readPrimScalar tag val1
                let !validCnt = n - nullCnt
                    go !i !acc
                        | i >= validCnt = acc
                        | otherwise = go (i + 1) (f acc x0)
                Just (Right (go 1 x0))
            _ ->
                withPrimStorage tag st $ \at ->
                    let findFirst !i
                            | i >= n = Left (EmptyDataSetException "foldl1Column")
                            | testBitSlice bs i =
                                let !restBs = sliceBits (i + 1) (n - i - 1) bs
                                 in Right (foldlSetBits (\acc rel -> f acc (at (i + 1 + rel))) (at i) restBs)
                            | otherwise = findFirst (i + 1)
                     in findFirst 0
{-# INLINE fold1PrimValid #-}

foldl1Column ::
    forall a.
    (Columnable a) =>
    (a -> a -> a) -> Column -> Either DataFrameException a
foldl1Column f col@(Column (lt :: LogicalType c) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl ->
            case lt of
                LPrimitive tag
                    | Just res <- fold1PrimClean tag pa f -> res
                _ ->
                    let !n = arrayLength pa
                     in if n <= 0
                            then Left (EmptyDataSetException "foldl1Column")
                            else
                                let go !i !acc
                                        | i >= n = acc
                                        | otherwise = go (i + 1) (f acc (indexLogical lt pa i))
                                 in Right (go 1 (indexLogical lt pa 0))
        Nothing -> case lt of
            LNullable (inner :: LogicalType d) ->
                case testEquality (typeRep @a) (logicalTypeRep inner) of
                    Just Refl ->
                        case inner of
                            LPrimitive tag
                                | Just res <- fold1PrimValid tag pa f -> res
                            _ ->
                                let !n = arrayLength pa
                                    findFirst !i
                                        | i >= n = Left (EmptyDataSetException "foldl1Column")
                                        | otherwise = case indexLogical lt pa i of
                                            Just x -> Right (go (i + 1) x)
                                            Nothing -> findFirst (i + 1)
                                    go !i !acc
                                        | i >= n = acc
                                        | otherwise = case indexLogical lt pa i of
                                            Just x -> go (i + 1) (f acc x)
                                            Nothing -> go (i + 1) acc
                                 in findFirst 0
                    Nothing -> mismatch @a "foldl1Column" col
            _ -> mismatch @a "foldl1Column" col
{-# INLINEABLE foldl1Column #-}

foldl1DirectGroups ::
    forall a.
    (Columnable a) =>
    (a -> a -> a) ->
    Column ->
    VU.Vector Int ->
    VU.Vector Int ->
    Either DataFrameException Column
foldl1DirectGroups f col@(Column (lt :: LogicalType c) pa) vis offs =
    let !nGroups = VU.length offs - 1
     in case testEquality (typeRep @a) (logicalTypeRep lt) of
            Just Refl ->
                Right $ fromVector @a $ VB.generate nGroups $ \g ->
                    let !s = VU.unsafeIndex offs g
                        !e = VU.unsafeIndex offs (g + 1)
                        go !k !acc
                            | k >= e = acc
                            | otherwise =
                                go (k + 1) (f acc (indexLogical lt pa (VU.unsafeIndex vis k)))
                     in go (s + 1) (indexLogical lt pa (VU.unsafeIndex vis s))
            Nothing -> case lt of
                LNullable (inner :: LogicalType d) ->
                    case testEquality (typeRep @a) (logicalTypeRep inner) of
                        Just Refl ->
                            Right $ fromVector @(Maybe a) $ VB.generate nGroups $ \g ->
                                let !s = VU.unsafeIndex offs g
                                    !e = VU.unsafeIndex offs (g + 1)
                                    findFirst !k
                                        | k >= e = Nothing
                                        | otherwise = case indexLogical lt pa (VU.unsafeIndex vis k) of
                                            Just x -> Just (go (k + 1) x)
                                            Nothing -> findFirst (k + 1)
                                    go !k !acc
                                        | k >= e = acc
                                        | otherwise = case indexLogical lt pa (VU.unsafeIndex vis k) of
                                            Just x -> go (k + 1) (f acc x)
                                            Nothing -> go (k + 1) acc
                                 in findFirst s
                        Nothing -> mismatch @a "foldl1DirectGroups" col
                _ -> mismatch @a "foldl1DirectGroups" col

foldLinearGroups ::
    forall a b.
    (Columnable a, Columnable b) =>
    (b -> a -> b) ->
    b ->
    Column ->
    VU.Vector Int ->
    Int ->
    Either DataFrameException Column
foldLinearGroups f seed col@(Column (lt :: LogicalType c) pa) rtg nGroups =
    let !n = arrayLength pa
     in case testEquality (typeRep @a) (logicalTypeRep lt) of
            Just Refl ->
                Right $ fromVector @b $ runST $ do
                    accs <- VBM.replicate nGroups seed
                    let go !i
                            | i >= n = pure ()
                            | otherwise = do
                                let !g = VU.unsafeIndex rtg i
                                cur <- VBM.unsafeRead accs g
                                let !nxt = f cur (indexLogical lt pa i)
                                VBM.unsafeWrite accs g nxt
                                go (i + 1)
                    go 0
                    VB.unsafeFreeze accs
            Nothing -> case lt of
                LNullable (inner :: LogicalType d) ->
                    case testEquality (typeRep @a) (logicalTypeRep inner) of
                        Just Refl ->
                            Right $ fromVector @b $ runST $ do
                                accs <- VBM.replicate nGroups seed
                                let go !i
                                        | i >= n = pure ()
                                        | otherwise = do
                                            case indexLogical lt pa i of
                                                Just x -> do
                                                    let !g = VU.unsafeIndex rtg i
                                                    cur <- VBM.unsafeRead accs g
                                                    let !nxt = f cur x
                                                    VBM.unsafeWrite accs g nxt
                                                Nothing -> pure ()
                                            go (i + 1)
                                go 0
                                VB.unsafeFreeze accs
                        Nothing -> mismatch @a "foldLinearGroups" col
                _ -> case testEquality (typeRep @a) (typeRep @(Maybe c)) of
                    Just Refl ->
                        Right $ fromVector @b $ runST $ do
                            accs <- VBM.replicate nGroups seed
                            let go !i
                                    | i >= n = pure ()
                                    | otherwise = do
                                        let !g = VU.unsafeIndex rtg i
                                        cur <- VBM.unsafeRead accs g
                                        let !nxt = f cur (Just (indexLogical lt pa i))
                                        VBM.unsafeWrite accs g nxt
                                        go (i + 1)
                            go 0
                            VB.unsafeFreeze accs
                    Nothing -> mismatch @a "foldLinearGroups" col
{-# INLINEABLE foldLinearGroups #-}

headColumn :: forall a. (Columnable a) => Column -> Either DataFrameException a
headColumn col@(Column (lt :: LogicalType c) pa)
    | arrayLength pa <= 0 = Left (EmptyDataSetException "headColumn")
    | Just Refl <- testEquality (typeRep @a) (logicalTypeRep lt) =
        Right (indexLogical lt pa 0)
    | LNullable (inner :: LogicalType d) <- lt
    , Just Refl <- testEquality (typeRep @a) (logicalTypeRep inner) =
        let !n = arrayLength pa
            go !i
                | i >= n = Left (EmptyDataSetException "headColumn")
                | otherwise = case indexLogical lt pa i of
                    Just x -> Right x
                    Nothing -> go (i + 1)
         in go 0
    | otherwise = mismatch @a "headColumn" col

mismatch ::
    forall a r.
    (Typeable a) => String -> Column -> Either DataFrameException r
mismatch fn col =
    Left $
        TypeMismatchException
            MkTypeErrorContext
                { userType = Right (typeRep @a)
                , expectedType = Left (columnTypeString col) :: Either String (TypeRep ())
                , callingFunctionName = Just fn
                , errorColumnName = Nothing
                }
