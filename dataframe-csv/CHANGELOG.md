# Revision history for dataframe-csv

## 2.5.0.0
* Migrate CSV column construction to `ColumnBuilder` and the two-layer
  `Column` (`PhysicalArray` / `ValidityMask`) representation, removing
  `MutableColumn` usage.
* Update dependency bounds for `dataframe-core` 2.10, `dataframe-operations`
  2.10, and `dataframe-parsing` 2.5.

## 2.4.0.0
* Consolidate `dataframe-fastcsv` into `dataframe-csv`: SIMD-accelerated
  (AVX2 / ARM NEON with pure Haskell fallback), chunk-parallel, memory-mapped
  CSV/TSV reader is now the default implementation in `DataFrame.IO.CSV`.
* Add optional `asan` Cabal flag for AddressSanitizer/UBSan testing of the C
  scanner.
* Fix Windows/Linux C compiler portability in `cbits/process_csv.c`.

## 2.3.2.2
* Improve compile times and add GHC 9.14.1 support.

## 2.3.2.1
* Dependency bound and formatting updates.
