# Revision history for dataframe-arrow-bridge

## 1.4.0.0
* Update Arrow import/export and batch concatenation for the two-layer
  `Column` (`LogicalType` / `PhysicalArray` / `ValidityMask`) representation
  in `dataframe-core` 2.10.
* Update dependency bounds for `dataframe-core` 2.10 and
  `dataframe-operations` 2.10.

## 1.3.0.0
* Re-export `DataFrame.IR.ExprJson` from `dataframe-operations` 2.9
  following the consolidation of `dataframe-expr-serializer`.
* Update dependency bounds for `dataframe-core` 2.9 and `dataframe-operations`
  2.9.
* Support Arrow C Data Interface streaming for `dataframe-sql` / DuckDB.

## 1.2.1.2
* Expand supported Arrow column types.
* Adopt safe parallelism helpers and add explicit type signatures for
  GHC 9.12.1.

## 1.2.0.0
* Improve compile times and add GHC 9.14.1 support.
