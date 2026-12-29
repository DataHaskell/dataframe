# Revision history for dataframe-sql

## 0.1.0.0
* Initial release: `[sql| ... |]`, `[ducksql| ... |]`, and `[sqlFrag| ... |]`
  quasiquoters with type-directed `#{expr}` interpolation for scalar
  parameters, in-memory `DataFrame` / `TypedDataFrame` tables, and composable
  SQL fragments.
* DuckDB and Apache Arrow ADBC execution backends streaming results directly
  into columnar `DataFrame`s via the Arrow C Data Interface
  (`dataframe-arrow-bridge`).
