{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Dispatch decision-tree splits by element type rather than storage.
module DataFrame.DecisionTree.ColumnKind (
    ColumnKind (..),
    AsDouble (..),
    columnKind,
    withColumnType,
    withColumnVector,
    withColumnAccessor,
) where

import Data.Maybe (fromMaybe)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (..))
import qualified Data.Vector as V
import Type.Reflection (typeRep)

import DataFrame.DecisionTree.Types (ColumnOrdering, withOrdFrom)
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column
import DataFrame.Internal.Expression (Expr (..))

-- | What a column of element type @a@ offers a split.
data ColumnKind a where
    -- | Floating or integral: threshold splits on its 'Double' value.
    Ordered :: AsDouble a -> ColumnKind a
    -- | Registered non-numeric 'Ord' type: equality splits on levels.
    Discrete :: (Ord a) => ColumnKind a
    -- | Neither a number nor a registered category: no splits.
    Unsplittable :: ColumnKind a

-- | Classify @a@ as 'Ordered', 'Discrete' (if in @ords@), or 'Unsplittable'.
columnKind :: forall a. (Columnable a) => ColumnOrdering -> ColumnKind a
columnKind ords = case logicalType @a of
    LPrimitive PDouble -> Ordered asDouble
    LPrimitive PFloat -> Ordered asDouble
    LPrimitive PInt -> Ordered asDouble
    LPrimitive PInt8 -> Ordered asDouble
    LPrimitive PInt16 -> Ordered asDouble
    LPrimitive PInt32 -> Ordered asDouble
    LPrimitive PInt64 -> Ordered asDouble
    LPrimitive PWord -> Ordered asDouble
    LPrimitive PWord8 -> Ordered asDouble
    LPrimitive PWord16 -> Ordered asDouble
    LPrimitive PWord32 -> Ordered asDouble
    LPrimitive PWord64 -> Ordered asDouble
    LBoxed
        | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) -> Ordered asDouble
    _ -> fromMaybe Unsplittable (withOrdFrom @a ords Discrete)

-- | How to read a number column as a 'Double' in values and split expressions.
data AsDouble a = AsDouble
    { valueAsDouble :: a -> Double
    , columnAsDouble :: T.Text -> Expr Double
    -- ^ Plain 'Col' for 'Double', or lifted via 'F.toDouble'.
    , nullableAsDouble :: T.Text -> Expr (Maybe Double)
    -- ^ Nullable numeric column lifted to @Maybe Double@.
    }

asDouble :: forall a. (Columnable a, Real a) => AsDouble a
asDouble = case testEquality (typeRep @a) (typeRep @Double) of
    Just Refl -> AsDouble id Col Col
    Nothing ->
        AsDouble
            realToFrac
            (F.toDouble . Col @a)
            (F.whenPresent (realToFrac @a @Double) . Col @(Maybe a))

-- | A column's nullability mask and element type, without materializing
withColumnType ::
    Column -> (forall a. (Columnable a) => Maybe ValidityMask -> Proxy a -> r) -> r
withColumnType (Column (lt :: LogicalType a) pa) k = case lt of
    LNullable (_ :: LogicalType b) ->
        k (Just (arrayValidity pa)) (Proxy @b)
    _ -> case arrayValidity pa of
        AllValid -> k Nothing (Proxy @a)
        vm -> k (Just vm) (Proxy @a)

-- | A column's nullability mask, logical row count @n@, and per-row accessor.
withColumnAccessor ::
    Column ->
    (forall a. (Columnable a) => Maybe ValidityMask -> Int -> (Int -> a) -> r) ->
    r
withColumnAccessor (Column (lt :: LogicalType a) pa) k =
    let !n = arrayLength pa
     in case lt of
            LNullable (_ :: LogicalType b) ->
                let !vm = arrayValidity pa
                 in case vm of
                        AllNull ->
                            k
                                (Just AllNull)
                                n
                                ((\_ -> error "withColumnAccessor: read AllNull row") :: Int -> b)
                        _ ->
                            k (Just vm) n $ \i -> case indexLogical lt pa i of
                                Just x -> x
                                Nothing -> error "withColumnAccessor: read null row"
            _ ->
                k Nothing n (indexLogical lt pa)

-- | A column's nullability mask and boxed elements. When valid rows exist, null
withColumnVector ::
    Column ->
    (forall a. (Columnable a) => Maybe ValidityMask -> V.Vector a -> r) ->
    r
withColumnVector (Column (lt :: LogicalType a) pa) k = case lt of
    LNullable (_ :: LogicalType b) ->
        let !vm = arrayValidity pa
            !n = arrayLength pa
         in case vm of
                AllNull ->
                    k (Just AllNull) (V.empty :: V.Vector b)
                AllValid ->
                    let !v = V.generate n $ \i ->
                            case indexLogical lt pa i of
                                Just x -> x
                                Nothing -> error "withColumnVector: AllValid contained Nothing"
                     in k (Just AllValid) v
                SomeValid _ _ ->
                    let !firstValid = findFirstValid n lt pa 0
                        !v = V.generate n $ \i ->
                            fromMaybe firstValid (indexLogical lt pa i)
                     in k (Just vm) v
    _ -> case arrayValidity pa of
        AllValid -> k Nothing (toVectorLogical lt pa)
        AllNull -> k (Just AllNull) (V.empty :: V.Vector a)
        vm ->
            let !n = arrayLength pa
                !firstValid = findFirstValidNonNull n vm lt pa 0
                !v = V.generate n $ \i ->
                    if validityIsValidAt vm i
                        then indexLogical lt pa i
                        else firstValid
             in k (Just vm) v
  where
    findFirstValid :: Int -> LogicalType (Maybe b) -> PhysicalArray -> Int -> b
    findFirstValid !n !lt' !pa' !i
        | i >= n = error "withColumnVector: SomeValid had no valid rows"
        | otherwise = case indexLogical lt' pa' i of
            Just x -> x
            Nothing -> findFirstValid n lt' pa' (i + 1)

    findFirstValidNonNull ::
        Int -> ValidityMask -> LogicalType a -> PhysicalArray -> Int -> a
    findFirstValidNonNull !n !vm' !lt' !pa' !i
        | i >= n = error "withColumnVector: SomeValid had no valid rows"
        | validityIsValidAt vm' i = indexLogical lt' pa' i
        | otherwise = findFirstValidNonNull n vm' lt' pa' (i + 1)
