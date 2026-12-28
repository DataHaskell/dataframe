{-# LANGUAGE BangPatterns #-}

-- | Set operations on dataframes: 'union', 'intersect', 'difference', and
module DataFrame.Operations.SetOps (
    union,
    intersect,
    difference,
    symmetricDifference,
) where

import DataFrame.Internal.DataFrame (
    DataFrame (..),
 )
import DataFrame.Internal.Grouping (hashSetOpRows)
import DataFrame.Operations.Aggregation (distinct)
import DataFrame.Operations.Subset (rowsAtIndices)

-- | Distinct rows appearing in either dataframe.
union :: DataFrame -> DataFrame -> DataFrame
union a b = distinct (a <> b)

-- | Distinct rows appearing in both dataframes.
intersect :: DataFrame -> DataFrame -> DataFrame
intersect = setOp (&&)

-- | Distinct rows appearing in the first dataframe but not the second.
difference :: DataFrame -> DataFrame -> DataFrame
difference = setOp (\inLeft inRight -> inLeft && not inRight)

-- | Distinct rows appearing in exactly one of the two dataframes.
symmetricDifference :: DataFrame -> DataFrame -> DataFrame
symmetricDifference a b = difference a b `union` difference b a

-- | Core engine for 'intersect' and 'difference' via dedicated 2-bit presence
setOp :: (Bool -> Bool -> Bool) -> DataFrame -> DataFrame -> DataFrame
setOp keep a b =
    let !leftRows = fst (dataframeDimensions a)
        combined = a <> b
     in rowsAtIndices (hashSetOpRows keep leftRows combined) combined
