module DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    defaultParquetReadOptions,
) where

import qualified Data.Text as T
import DataFrame.Internal.Expression (Expr)

-- | Options for reading Parquet data.
data ParquetReadOptions = ParquetReadOptions
    { selectedColumns :: Maybe [T.Text]
    -- ^ Columns to keep in the final dataframe.
    , predicate :: Maybe (Expr Bool)
    -- ^ Optional row filter expression applied before projection.
    , rowRange :: Maybe (Int, Int)
    -- ^ Optional row slice @(start, end)@, start-inclusive, end-exclusive.
    , safeColumns :: Bool
    -- ^ Promote every column to OptionalColumn after read.
    , widenIntegers :: Bool
    -- ^ Decode INT32 and INT64 columns as 'Int'.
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
        , safeColumns = False
        , widenIntegers = False
        , parallel = True
        }
