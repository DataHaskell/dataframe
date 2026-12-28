# Revision history for dataframe-sql

## 0.2.0.0
* Update dependency bounds for `dataframe-core` 2.10, `dataframe-operations`
  2.10, and `dataframe-arrow-bridge` 1.4.

## 0.1.0.0
* Initial release: `[sql| ... |]` and `[sqlFrag| ... |]` quasiquoters with
  type-directed `#{expr}` interpolation for scalar parameters, in-memory
  `DataFrame` / `TypedDataFrame` tables, and composable SQL fragments.
* DuckDB execution backend streaming results directly into columnar
  `DataFrame`s via the Arrow C Data Interface (`dataframe-arrow-bridge`).
