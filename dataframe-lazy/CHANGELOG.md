# Revision history for dataframe-lazy

## 2.8.0.0
* Update streaming aggregation, DFBN binary spill, and batch execution for the
  two-layer `Column` representation in `dataframe-core` 2.10 and
  `dataframe-operations` 2.10 (including `AllValid` nullable fast paths and
  `mconcat` batch concatenation).
* Update dependency bounds for `dataframe-core` 2.10, `dataframe-operations`
  2.10, `dataframe-csv` 2.5, and `dataframe-parquet` 1.8.

## 2.7.0.0
* Add streaming CSV aggregations (`DataFrame.Lazy.Internal.StreamingAgg`)
  built on the consolidated SIMD CSV reader in `dataframe-csv` 2.4.
* Improve lazy scan performance (#252): run `optimizeExpr` in the lazy
  optimizer, respect Parquet row ranges, and materialize text into
  `PackedText`.

## 2.6.0.3
* Update bounds and executor for `dataframe-core` `merge` and GHC 9.14.1
  support.

## 2.6.0.0
* Re-export typed operations for ergonomic imports when depending on
  `dataframe-lazy` directly.
* Return `Maybe Double` from nullable statistics (`meanMaybe`, `medianMaybe`,
  `stddevMaybe`).
