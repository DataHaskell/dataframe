{-# LANGUAGE BangPatterns #-}

-- | Pure logical 'GroupedDataFrame' and internal materialized 'GroupLayout'.
module DataFrame.Internal.Grouping.Partition (
    GroupedDataFrame (..),
    GroupLayout (..),
    groupRowCount,
    groupRangeBounds,
    sizesFromOffsets,
) where

import Data.List ((\\))
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Text.Printf (printf)

import DataFrame.Internal.DataFrame (
    DataFrame (..),
 )

-- | Pure logical row grouping of a 'DataFrame'. Constructed in O(k) by
data GroupedDataFrame = GroupedDataFrame
    { groupedFrame :: !DataFrame
    , groupedKeyColumns :: ![T.Text]
    , groupedKeyIndices :: !(VU.Vector Int)
    }

instance Show GroupedDataFrame where
    show gdf =
        printf
            "{ keyColumns: %s groupedColumns: %s }"
            (show (groupedKeyColumns gdf))
            (show (M.keys (columnIndices (groupedFrame gdf)) \\ groupedKeyColumns gdf))

instance Eq GroupedDataFrame where
    a == b =
        groupedFrame a == groupedFrame b
            && groupedKeyColumns a == groupedKeyColumns b

-- | Total number of rows in the underlying dataframe.
groupRowCount :: GroupedDataFrame -> Int
groupRowCount = fst . dataframeDimensions . groupedFrame
{-# INLINE groupRowCount #-}

-- | Internal materialized physical group layout (Way B + lazy Way A). Never
data GroupLayout = GroupLayout
    { glGroupCount :: !Int
    , glFirstRows :: !(VU.Vector Int)
    -- ^ Length @glGroupCount@: first original row index of each group.
    , glGroupedRows :: !(VU.Vector Int)
    -- ^ Length @nRows@: row indices grouped contiguously by group ID (@vis@).
    , glGroupOffsets :: !(VU.Vector Int)
    -- ^ Length @glGroupCount + 1@: start/end offsets into 'glGroupedRows'
    , glRowToGroup :: VU.Vector Int
    -- ^ Lazy @row -> groupId@ inverse map, materialized only if demanded.
    }

-- | Per-group row counts from a group offset array of length @nGroups + 1@.
sizesFromOffsets :: Int -> VU.Vector Int -> VU.Vector Int
sizesFromOffsets !ng offs =
    VU.generate ng (\g -> VU.unsafeIndex offs (g + 1) - VU.unsafeIndex offs g)
{-# INLINE sizesFromOffsets #-}

-- | Split @[0, nGroups)@ into @caps@ contiguous ranges balanced by row count.
groupRangeBounds :: VU.Vector Int -> Int -> Int -> VU.Vector Int
groupRangeBounds offs !nGroups !caps = VU.create $ do
    b <- VUM.new (caps + 1)
    let !nRows = if nGroups <= 0 then 0 else VU.unsafeIndex offs nGroups
        !per = max 1 ((nRows + caps - 1) `div` caps)
        adv !target !gg
            | gg >= nGroups = nGroups
            | VU.unsafeIndex offs gg >= target = gg
            | otherwise = adv target (gg + 1)
        go !w !prev
            | w >= caps = VUM.unsafeWrite b caps nGroups
            | otherwise = do
                let !target = min nRows (w * per)
                    !g = adv target prev
                VUM.unsafeWrite b w g
                go (w + 1) g
    VUM.unsafeWrite b 0 0
    go 1 0
    pure b
{-# NOINLINE groupRangeBounds #-}
