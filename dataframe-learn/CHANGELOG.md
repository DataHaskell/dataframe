# Revision history for dataframe-learn

## 2.9.0.0
* Update decision tree `ColumnKind` and `Cart` column accessors for the
  two-layer `Column` (`LogicalType` / `PhysicalArray` / `ValidityMask`)
  representation, fixing `AllNull` handling and eliminating bottom thunks in
  boxed vectors.
* Update dependency bounds for `dataframe-core` 2.10 and
  `dataframe-operations` 2.10.

## 2.8.0.0
* Drop `dataframe-expr-serializer` dependency (now provided by
  `dataframe-operations` 2.9).
* Update dependency bounds for `dataframe-core` 2.9, `dataframe-operations`
  2.9, and `dataframe-csv` 2.4.

## 2.7.0.2
* Adopt safe parallelism helpers and update bounds for `hegg` 0.7.

## 2.7.0.0
* Improve synthesis ergonomics, update `fromColumns` usage, improve compile
  times, and add GHC 9.14.1 support.

## 2.6.0.0
* Overhaul program synthesis engine (`synthesizeRules`, `synthesizeKey`,
  `synthesizeFront`, `DataFrame.Synthesis.TopDown`,
  `DataFrame.Synthesis.Components`) and symbolic regression e-graph
  simplification.
* Enforce `ColumnKind` invariant across all decision tree splitters.
