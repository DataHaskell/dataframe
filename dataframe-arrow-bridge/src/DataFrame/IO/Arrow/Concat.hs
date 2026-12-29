-- | Multi-batch DataFrame concatenation (delegates to 'DataFrame'\'s
module DataFrame.IO.Arrow.Concat (
    concatBatches,
) where

import DataFrame.Internal.DataFrame (DataFrame)

-- | Concatenate batch 'DataFrame's in linear time (parallel on large inputs).
concatBatches :: [DataFrame] -> DataFrame
concatBatches = mconcat
