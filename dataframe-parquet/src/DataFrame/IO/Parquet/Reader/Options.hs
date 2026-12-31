{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    defaultParquetReadOptions,
    applyReadOptions,
    applyPostDecodePlan,
    applyPredicate,
    applySelectedColumns,
    applyRowRange,
    applySelectedRows,
    applySafeRead,
) where

import qualified Data.Text as T
import qualified Data.Vector as Vector
import qualified Data.Vector.Unboxed as VU
import DataFrame.IO.Parquet.Reader.Types
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (DataFrame (..))
import DataFrame.Internal.Expression (Expr)
import qualified DataFrame.Operations.Subset as DS

-- | Options for reading Parquet data.
data ParquetReadOptions = ParquetReadOptions
    { selectedColumns :: Maybe [T.Text]
    -- ^ Columns to keep in the final dataframe.
    , predicate :: Maybe (Expr Bool)
    -- ^ Optional row filter expression applied before projection.
    , rowRange :: Maybe (Int, Int)
    -- ^ Optional row slice @(start, end)@, start-inclusive, end-exclusive.
    , selectedRows :: Maybe (VU.Vector Int)
    -- ^ Optional global row indices (0-based) for late materialization.
    , safeColumns :: Bool
    -- ^ Promote every column to OptionalColumn after read.
    , widenIntegers :: Bool
    -- ^ Widen INT32 and INT64 columns without nulls to 'Int'.
    , parallel :: Bool
    -- ^ Decode row groups concurrently using every RTS capability.
    }
    deriving (Show)

-- | Default Parquet read options.
defaultParquetReadOptions :: ParquetReadOptions
defaultParquetReadOptions =
    ParquetReadOptions
        { selectedColumns = Nothing
        , predicate = Nothing
        , rowRange = Nothing
        , selectedRows = Nothing
        , safeColumns = False
        , widenIntegers = False
        , parallel = True
        }

-- | Slice a decoded 'DataFrame' to the configured row range.
applyRowRange :: ParquetReadOptions -> DataFrame -> DataFrame
applyRowRange opts df =
    maybe df (`DS.range` df) opts.rowRange

-- | Gather the configured row indices from a decoded 'DataFrame'.
applySelectedRows :: ParquetReadOptions -> DataFrame -> DataFrame
applySelectedRows opts df =
    maybe df (`gatherRows` df) opts.selectedRows

-- | Bounds-checked row gather (DS.selectRows is unchecked).
gatherRows :: VU.Vector Int -> DataFrame -> DataFrame
gatherRows ix df = case VU.find (\i -> i < 0 || i >= n) ix of
    Just bad ->
        error
            ("selectedRows index out of bounds: " <> show bad <> " for " <> show n <> " rows")
    Nothing -> DS.selectRows (VU.toList ix) df
  where
    n = fst (dataframeDimensions df)

-- | Project a decoded 'DataFrame' to the configured column list.
applySelectedColumns :: ParquetReadOptions -> DataFrame -> DataFrame
applySelectedColumns opts df =
    maybe df (`DS.select` df) opts.selectedColumns

-- | Filter a decoded 'DataFrame' using the configured predicate.
applyPredicate :: ParquetReadOptions -> DataFrame -> DataFrame
applyPredicate opts df =
    maybe df (`DS.filter` df) opts.predicate

-- | Promote every column to 'OptionalColumn' when @safeColumns@ is set.
applySafeRead :: ParquetReadOptions -> DataFrame -> DataFrame
applySafeRead opts = promoteSafeColumns opts.safeColumns

promoteSafeColumns :: Bool -> DataFrame -> DataFrame
promoteSafeColumns enabled df
    | enabled = df{columns = Vector.map DI.ensureNullable (columns df)}
    | otherwise = df

-- | Apply predicate, projection, row slicing, and safe-column promotion.
applyReadOptions :: ParquetReadOptions -> DataFrame -> DataFrame
applyReadOptions opts =
    applyPostDecodePlan
        PostDecodePlan
            { selectedColumns = opts.selectedColumns
            , residual = maybe OnDecodedRows OnFilteredRows opts.predicate sel
            , safeRead = opts.safeColumns
            }
  where
    sel = mkRowSelection opts.rowRange opts.selectedRows

-- | Filter (if any), project, then apply the residual row selection.
applyPostDecodePlan :: PostDecodePlan -> DataFrame -> DataFrame
applyPostDecodePlan plan =
    promoteSafeColumns plan.safeRead
        . projectAndSelect
        . maybe id DS.filter predicate
  where
    projectAndSelect = case plan.selectedColumns of
        Just [] -> DS.select [] . applySelection sel
        cols -> applySelection sel . maybe id DS.select cols
    (predicate, sel) = case plan.residual of
        OnDecodedRows s -> (Nothing, s)
        OnFilteredRows e s -> (Just e, s)

applySelection :: RowSelection -> DataFrame -> DataFrame
applySelection = \case
    SelectAll -> id
    SelectRange r -> DS.range r
    SelectIndices ix -> gather ix
    SelectRangeThenIndices r ix -> gather ix . DS.range r
  where
    gather = gatherRows
