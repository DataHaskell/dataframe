# Revision history for dataframe-core

## 2.10.0.0
* Two-layer column redesign: split `Column` into `LogicalType a` +
  `Columnable` (with cycle-safe `Generic` unboxing for enums/flat products and
  `LEncoded` codecs) over a closed `PhysicalArray` (`PrimitiveStorage`,
  `PackedBytesStorage`, `StructStorage`, `UnionStorage`, `DictionaryStorage`,
  `BroadcastStorage`, `BoxedStorage`, `EmptyStorage`), `BitSlice`, and
  normalized `ValidityMask` (`AllValid | AllNull | SomeValid`).
* Null-slot safety via a private `NullSlot` sentinel and full physical
  compaction (`compactPhysical`) for slices, bitmaps, structs, and unions.
* Pure logical `GroupedDataFrame` with unified L1-morsel `KeyEncoder`
  (`DenseKeyDomain`, `NormalizedWordKey`, `RowHandleKey`) and `O(G)` direct
  key decoding.
* General AST aggregate decomposition (`decomposeAggExprs`) and decoupled
  physical engines: fused `runDenseAlgebraic`, radix-payload
  `radixDenseMedian`, two-phase radix-partitioned `runWordHashAggregate`, and
  256-group-block `ReduceByGroup`.
* Dedicated `hashDistinctRows` and `hashSetOpRows` for distinct and set
  operations without materializing group partitions.
* L3 working-set-aware parallel column gathering (`atIndicesStableSeq`,
  `columnWorkingSetBytes`).
* Remove legacy `MutableColumn`, `Column.Bitmap`, `Column.Types`,
  `Data.PackedText`, `CompressedKey`, and strict `derivingExpressions`
  provenance fields.

## 2.9.0.0
* Add `PlanScatterToDouble` to `DataFrame.Internal.Aggregation.Plan` for fused
  scatter reductions over `toDouble col` on unboxed numeric columns.
* Quote and escape delimiters, quotes, and newlines in `toSeparated` CSV/TSV
  output (`DataFrame.Internal.DataFrame`).
* Format JSON objects (`Map Text Any`) and arrays (`Vector Any`) as RFC 8259
  JSON rather than Haskell `Show` internals (e.g. `fromList`) in `Show Any`,
  CSV/TSV serialization (`toSeparated`), and table/Markdown display.

## 2.8.2.1
* Reduce time complexity of `merge` from `O(k * n)` to `O(n)` across `k`
  batches.
* Add pure parallelism for dataframe concatenation and safe parallelism
  helpers (`DataFrame.Internal.Control.Parallel`).
* Fix `foldl'` compatibility with older GHCs, explicit `Control.Monad`
  imports, and explicit type signatures for GHC 9.12.1.

## 2.8.2.0
* Move `merge` into `dataframe-core` so downstream satellites can combine
  batches without depending on `dataframe-operations`.
* Improve compile times and add GHC 9.14.1 support.

## 2.8.1.0
* Add expression lambdas, closures, and new bitwise, text, and list
  primitives.
* Add column name suggestions when a column is not found in typed dataframes.
* Fix sorting by `Maybe` columns.
