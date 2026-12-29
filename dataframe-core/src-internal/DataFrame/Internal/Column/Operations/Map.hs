{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Column mapping operations over two-layer 'Column's.
module DataFrame.Internal.Column.Operations.Map (
    mapColumn,
    imapColumn,
) where

import Control.Monad ((<=<))
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU

import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import Type.Reflection (typeRep)

import DataFrame.Errors (DataFrameException)
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (ValidityMask (..), validityIsValidAt)
import DataFrame.Internal.Column.Conversion (
    fromUnboxedVector,
    fromUnboxedWithValidity,
    fromVector,
    throwTypeMismatch,
    toVector,
 )
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    PrimitiveTag (..),
    consumesValidity,
    indexLogical,
    logicalType,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    DictionaryProperties (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    mkBroadcastArray,
    mkDictionaryArray,
    primI64ToIntVec,
 )
import DataFrame.Internal.Control.Parallel (parGenerateUnboxedInline)

-- | Map a function @b -> c@ over a column (preserving nullability when input is
mapColumn ::
    forall b c.
    (Columnable b, Columnable c) =>
    (b -> c) -> Column -> Either DataFrameException Column
mapColumn f col@(Column (lt :: LogicalType a) pa) =
    case testEquality (typeRep @b) (logicalTypeRep lt) of
        Just Refl ->
            -- Exact type match: fast parallel unboxed path for common primitive
            Right (mapExactFast f lt (logicalType @c) pa)
        Nothing -> case lt of
            -- Mapping b -> c over a Maybe b column produces Maybe c (preserving
            LNullable (inner :: LogicalType d) ->
                case testEquality (typeRep @b) (logicalTypeRep inner) of
                    Just Refl ->
                        let !n = arrayLength pa
                            !vm = arrayValidity pa
                         in case logicalType @c of
                                LNullable _ ->
                                    -- c is already Maybe x; map valid rows
                                    Right $
                                        fromVector @c $
                                            VB.generate n (f <=< indexLogical lt pa)
                                _ ->
                                    Right (mapNullableFast f inner (logicalType @c) lt pa)
                    Nothing -> throwTypeMismatch @b @a
            _ ->
                case toVector @b @VB.Vector col of
                    Right v -> Right (fromVector @c (VB.map f v))
                    Left err -> Left err

imapColumn ::
    forall b c.
    (Columnable b, Columnable c) =>
    (Int -> b -> c) -> Column -> Either DataFrameException Column
imapColumn f col@(Column (lt :: LogicalType a) pa) =
    case testEquality (typeRep @b) (logicalTypeRep lt) of
        Just Refl ->
            Right
                (fromVector @c (VB.generate (arrayLength pa) (\i -> f i (indexLogical lt pa i))))
        Nothing -> case lt of
            LNullable (inner :: LogicalType d) ->
                case testEquality (typeRep @b) (logicalTypeRep inner) of
                    Just Refl ->
                        let !n = arrayLength pa
                            !vm = arrayValidity pa
                         in case logicalType @c of
                                LNullable _ ->
                                    Right $
                                        fromVector @c $
                                            VB.generate n $ \i ->
                                                case indexLogical lt pa i of
                                                    Just x -> f i x
                                                    Nothing -> Nothing
                                _ ->
                                    Right $
                                        fromVector @(Maybe c) $
                                            VB.generate n $ \i ->
                                                if validityIsValidAt vm i
                                                    then fmap (f i) (indexLogical lt pa i)
                                                    else Nothing
                    Nothing -> throwTypeMismatch @b @a
            _ ->
                case toVector @b @VB.Vector col of
                    Right v -> Right (fromVector @c (VB.imap f v))
                    Left err -> Left err

mapExactFast ::
    forall b c.
    (Columnable c) =>
    (b -> c) -> LogicalType b -> LogicalType c -> PhysicalArray -> Column
mapExactFast f ltIn ltOut pa = case (arrayValidity pa, arrayStorage pa) of
    -- O(1) map over BroadcastStorage
    (AllValid, BroadcastStorage val1) ->
        case mapExactFast f ltIn ltOut val1 of
            Column _ out1 ->
                Column ltOut (mkBroadcastArray (arrayLength pa) (arrayValidity out1) out1)
    -- O(card) map over DictionaryStorage when output does not consume top-level
    (AllValid, DictionaryStorage ixs _ vals)
        | not (consumesValidity ltOut) ->
            case mapExactFast f ltIn ltOut vals of
                Column _ outVals ->
                    Column
                        ltOut
                        (mkDictionaryArray AllValid ixs (DictionaryProperties False False) outVals)
    (AllValid, PrimitiveStorage pb) ->
        mapPrimFast f ltIn ltOut AllValid pb fallback
    _ -> fallback
  where
    fallback = fromVector @c (VB.generate (arrayLength pa) (f . indexLogical ltIn pa))
{-# INLINE mapExactFast #-}

-- | Fast path for mapping @b -> c@ (non-nullable @c@) over @Maybe b@
mapNullableFast ::
    forall b c.
    (Columnable c) =>
    (b -> c) ->
    LogicalType b ->
    LogicalType c ->
    LogicalType (Maybe b) ->
    PhysicalArray ->
    Column
mapNullableFast f ltIn ltOut ltMaybe pa = case (arrayValidity pa, arrayStorage pa) of
    (AllNull, _) -> mkAllNullColumn @c (arrayLength pa)
    (vm, PrimitiveStorage pb) ->
        case mapPrimFast f ltIn ltOut vm pb fallback of
            Column (LNullable _) pa' -> Column (LNullable ltOut) pa'
            Column _ pa' -> Column (LNullable ltOut) pa'
    _ -> fallback
  where
    !n = arrayLength pa
    !vm0 = arrayValidity pa
    fallback =
        fromVector @(Maybe c) $
            VB.generate n $ \i ->
                if validityIsValidAt vm0 i
                    then fmap f (indexLogical ltMaybe pa i)
                    else Nothing
{-# INLINE mapNullableFast #-}

mapPrimFast ::
    forall b c.
    (Columnable c) =>
    (b -> c) ->
    LogicalType b ->
    LogicalType c ->
    ValidityMask ->
    PrimitiveBuffer ->
    Column ->
    Column
mapPrimFast f ltIn ltOut vm pb fallback = case (ltIn, ltOut, pb) of
    (LPrimitive PInt, LPrimitive PInt, PrimI64 v) ->
        let !iv = primI64ToIntVec v
         in fromUnboxedWithValidity
                vm
                ( parGenerateUnboxedInline
                    (VU.length iv)
                    (\i -> if validityIsValidAt vm i then f (VU.unsafeIndex iv i) else 0)
                )
    (LPrimitive PInt, LPrimitive PDouble, PrimI64 v) ->
        let !iv = primI64ToIntVec v
         in fromUnboxedWithValidity
                vm
                ( parGenerateUnboxedInline
                    (VU.length iv)
                    (\i -> if validityIsValidAt vm i then f (VU.unsafeIndex iv i) else 0)
                )
    (LPrimitive PDouble, LPrimitive PDouble, PrimF64 v) ->
        fromUnboxedWithValidity
            vm
            ( parGenerateUnboxedInline
                (VU.length v)
                (\i -> if validityIsValidAt vm i then f (VU.unsafeIndex v i) else 0)
            )
    (LPrimitive PDouble, LPrimitive PInt, PrimF64 v) ->
        fromUnboxedWithValidity
            vm
            ( parGenerateUnboxedInline
                (VU.length v)
                (\i -> if validityIsValidAt vm i then f (VU.unsafeIndex v i) else 0)
            )
    (LPrimitive PInt, LPrimitive PBool, PrimI64 v) ->
        let !iv = primI64ToIntVec v
         in fromUnboxedWithValidity
                vm
                ( parGenerateUnboxedInline
                    (VU.length iv)
                    (\i -> validityIsValidAt vm i && f (VU.unsafeIndex iv i))
                )
    (LPrimitive PDouble, LPrimitive PBool, PrimF64 v) ->
        fromUnboxedWithValidity
            vm
            ( parGenerateUnboxedInline
                (VU.length v)
                (\i -> validityIsValidAt vm i && f (VU.unsafeIndex v i))
            )
    _ -> fallback
{-# INLINE mapPrimFast #-}
