# Revision history for dataframe-parquet

## 1.8.0.0
* Update Parquet decoding/encoding for the two-layer `Column` (`PhysicalArray`
  / `ValidityMask`) representation in `dataframe-core` 2.10.
* Update dependency bounds for `dataframe-core` 2.10 and
  `dataframe-operations` 2.10.

## 1.7.0.0
* Respect `rowRange` during parallel row-group decoding and clear redundant
  row-range slicing on exact group boundaries for faster lazy/sharded Parquet
  scans.
* Support `Int32` and `Int64` literals in row-group statistics predicate
  pushdown (`rowGroupMayMatch`).
* Update dependency bounds for `dataframe-core` 2.9, `dataframe-operations`
  2.9, and `dataframe-parsing` 2.4.
* Remove stale `dataframe-huggingface` reference from package description.

## 1.6.2.3
* Switch Thrift dependency from `pinch` to `pinch-core`.
* Adopt safe parallelism helpers from `dataframe-core` and fix `foldl'` /
  `isNothing` imports.

## 1.6.2.1
* Improve compile times, update bounds for `dataframe-core` `merge`, and add
  GHC 9.14.1 support.
