{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Predicates and introspection over two-layer 'Column's.
module DataFrame.Internal.Column.Properties (
    hasMissing,
    allMissing,
    isNumeric,
    hasElemType,
    columnTypeString,
    columnElemIsNull,
    numElements,
    columnStorageDescription,
) where

import Data.Maybe (isJust)
import Data.Type.Equality (
    TestEquality (..),
    type (:~:) (Refl),
    type (:~~:) (HRefl),
 )
import Type.Reflection (
    eqTypeRep,
    typeRep,
    pattern App,
 )

import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    validityIsValidAt,
    validityNullCount,
 )
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    isNumericLogical,
    logicalTypeRep,
    physicalStorageDescription,
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
 )

-- | Whether a column has nullable logical type OR contains actual null values.
hasMissing :: Column -> Bool
hasMissing (Column lt pa) = case lt of
    LNullable _ -> True
    _ -> arrayValidity pa /= AllValid
{-# INLINE hasMissing #-}

-- | Whether a non-empty column contains only missing values.
allMissing :: Column -> Bool
allMissing (Column _ pa) = arrayLength pa > 0 && arrayValidity pa == AllNull
{-# INLINE allMissing #-}

-- | Whether a column contains numeric values.
isNumeric :: Column -> Bool
isNumeric (Column lt _) = isNumericLogical lt
{-# INLINE isNumeric #-}

-- | Whether the column matches element type @a@ (allowing O(1) narrowing of
hasElemType :: forall a. (Columnable a) => Column -> Bool
hasElemType (Column (lt :: LogicalType b) pa) =
    case testEquality (typeRep @a) (logicalTypeRep lt) of
        Just Refl -> True
        Nothing -> case lt of
            -- Allow untyped Col @T on AllValid Maybe T (fails if nulls exist).
            LNullable inner ->
                isJust (testEquality (typeRep @a) (logicalTypeRep inner))
                    && arrayValidity pa == AllValid
            -- Allow untyped Col @(Maybe T) on non-null T.
            _ -> case typeRep @a of
                App tMaybe tInner -> case eqTypeRep tMaybe (typeRep @Maybe) of
                    Just HRefl -> isJust (testEquality tInner (logicalTypeRep lt))
                    Nothing -> False
                _ -> False

-- | Debugging summary of the column's physical storage layout.
columnStorageDescription :: Column -> String
columnStorageDescription (Column _ pa) = physicalStorageDescription pa

-- | Human-readable Haskell type name of the column.
columnTypeString :: Column -> String
columnTypeString (Column lt _) = show (logicalTypeRep lt)

-- | Whether row @i@ is null.
columnElemIsNull :: Column -> Int -> Bool
columnElemIsNull (Column _ pa) i = not (validityIsValidAt (arrayValidity pa) i)
{-# INLINE columnElemIsNull #-}

-- | O(1) number of non-null elements in the column.
numElements :: Column -> Int
numElements (Column _ pa) =
    arrayLength pa - validityNullCount (arrayLength pa) (arrayValidity pa)
{-# INLINE numElements #-}
