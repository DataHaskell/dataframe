{-# LANGUAGE DuplicateRecordFields #-}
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
import DataFrame.IO.Parquet.Reader.Types (PostDecodePlan (..))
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
    maybe df (\rs -> DS.selectRows (VU.toList rs) df) opts.selectedRows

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
    | enabled = df{columns = Vector.map DI.ensureOptional (columns df)}
    | otherwise = df

-- | Apply predicate, projection, row slicing, and safe-column promotion.
applyReadOptions :: ParquetReadOptions -> DataFrame -> DataFrame
applyReadOptions opts =
    applyPostDecodePlan
        PostDecodePlan
            { predicate = opts.predicate
            , selectedColumns = opts.selectedColumns
            , rowRange = opts.rowRange
            , selectedRows = opts.selectedRows
            , safeRead = opts.safeColumns
            }

applyPostDecodePlan :: PostDecodePlan -> DataFrame -> DataFrame
applyPostDecodePlan plan =
    promoteSafeColumns plan.safeRead
        . maybe id (DS.selectRows . VU.toList) plan.selectedRows
        . maybe id DS.range plan.rowRange
        . maybe id DS.select plan.selectedColumns
        . maybe id DS.filter plan.predicate
