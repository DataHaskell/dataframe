# Revision history for dataframe

## 3.12.0.0

### Architecture & breaking changes
* Two-layer column redesign (`dataframe-core` 2.10): split `Column` into an
  open Haskell type witness (`LogicalType a` + `Columnable` with cycle-safe
  `Generic` unboxing for flat records/enums and flattened `LEncoded` codecs)
  over a closed, `TypeRep`-free 8-constructor `PhysicalArray` (`Primitive`,
  `PackedBytes`, `Struct`, `DenseUnion`, `SparseUnion`, `Dictionary`,
  `Broadcast`, `Boxed`, `Empty`), `BitSlice`, and normalized 3-state
  `ValidityMask` (`AllValid | AllNull | SomeValid`).
* Null-slot safety: replaced bottom thunks in boxed null slots with a private
  `NullSlot` sentinel, making `forcePhysical` / `forceColumn` unconditionally
  safe, and removed legacy `MutableColumn`, `Column.Bitmap`, `Column.Types`,
  and `Data.PackedText` shadow modules.
* Pure logical `GroupedDataFrame` (`dataframe-core` 2.10,
  `dataframe-operations` 2.10): `groupBy` now validates keys in `O(k)`
  without eagerly materializing row-group partitions, deferring physical
  execution to `aggregate` and window operators.
* Removed `derivingExpressions`, `showDerivedExpressions`, and
  `retainRowWiseExprs` from strict `DataFrame` (use `dataframe-lazy` for query
  plan provenance).

### Performance & execution engine
* Unified vectorized `KeyEncoder` (`DenseKeyDomain`, `NormalizedWordKey`,
  `RowHandleKey`) with L1-morsel column-by-column encoding and `O(G)` direct
  key decoding (eliminating per-row closures and random key gathers).
* General AST aggregate decomposition (`decomposeAggExprs`): hoists and
  deduplicates atomic `Agg` nodes with decoupled physical execution
  (`runDenseAlgebraic`, `radixDenseMedian`, two-phase radix-partitioned
  `runWordHashAggregate`, and vectorized 256-group-block `ReduceByGroup`) plus
  flat `O(G)` post-aggregate residual evaluation.
* Dedicated radix-partitioned `hashDistinctRows` and `hashSetOpRows` for
  `distinct`, `union`, `intersect`, and `difference` (no longer routing
  through `groupBy`).
* Join L3 working-set gathering and fused dictionary pre-probing in
  `dataframe-operations` 2.10, cutting 10M-row `db-benchmark` GroupBy wall
  time by ~30% (-27.8% heap allocated) and Join Run 1 time by ~16.5%.

### Ecosystem updates
* Updated all satellite packages for `dataframe-core` 2.10 and
  `dataframe-operations` 2.10: `dataframe-arrow-bridge` 1.4, `dataframe-arrow`
  1.2, `dataframe-csv` 2.5, `dataframe-csv-th` 1.6, `dataframe-json` 1.4,
  `dataframe-lazy` 2.8, `dataframe-learn` 2.9, `dataframe-parquet` 1.8,
  `dataframe-parquet-th` 1.6, `dataframe-parsing` 2.5, `dataframe-sql` 0.2,
  `dataframe-th` 2.5, and `dataframe-viz` 1.8.

## 3.11.0.0

### Breaking changes & package consolidation
* Consolidated `dataframe-fastcsv` into `dataframe-csv` 2.4: the
  SIMD-accelerated (AVX2 / ARM NEON with pure Haskell fallback),
  chunk-parallel, memory-mapped CSV/TSV reader is now the default
  `DataFrame.IO.CSV` implementation.
* Consolidated `dataframe-expr-serializer` into `dataframe-operations` 2.9
  (`DataFrame.Expr.Serialize` and `DataFrame.IR.ExprJson`).
* Removed unmaintained/experimental packages (`dataframe-persistent`,
  `dataframe-fusion`, `dataframe-hasktorch`, `dataframe-huggingface`).

### New features & performance
* New `dataframe-sql` 0.1.0.0 satellite providing `[sql| ... |]` and
  `[sqlFrag| ... |]` quasiquoters with a DuckDB backend streaming results via
  the Arrow C Data Interface (`dataframe-arrow-bridge` 1.3).
* Streaming CSV aggregations in `dataframe-lazy` 2.7 and faster lazy scans
  (#252): e-graph `optimizeExpr` in the lazy optimizer, Parquet `rowRange` and
  `Int32`/`Int64` statistics pushdown, fused `PlanScatterToDouble`
  aggregations, and `PackedText` materialization.
* Reduced `merge` time complexity from `O(k * n)` to `O(n)` across `k`
  batches, added pure parallel dataframe concatenation, and refactored
  parallelism in `dataframe-core`, `dataframe-operations`, and
  `dataframe-arrow-bridge`.
* Support reading line-delimited JSON (JSONL / NDJSON) in `dataframe-json`,
  and render nested JSON objects and arrays as RFC 8259 JSON instead of
  Haskell `Show` internals (e.g. `fromList`) in CSV/TSV output and table
  display.
* Quote and escape delimiters, quotes, and newlines in `toSeparated` CSV/TSV
  output.
* Expanded Arrow type support in `dataframe-arrow-bridge`.
* Switched `dataframe-parquet` to `pinch-core`, updated `dataframe-operations`
  and `dataframe-learn` for `hegg` 0.7, and added GHC 9.14.1 support.

## 3.10.0.0
* Moved `merge` into `dataframe-core` so downstream satellites can combine
  batches without depending on `dataframe-operations`.
* Improved floating-point (`Double`) parsing in `dataframe-parsing` 2.3.
* Improved compile times across the workspace.
* Improved synthesis ergonomics in `dataframe-learn` 2.7 and updated
  `fromColumns` to use `=.`.
* `dataframe-viz` 1.6 bug fixes:
  * Count each value in its proper bin in `Plot.histogram` (#243).
  * Load Vega scripts in order so charts draw reliably in notebooks (#244).
  * Give each `Chart.toHtml` chart its own unique element ID (#245).

## 3.9.0.0
* `DataFrame.Expression.Optimize`: equality-saturation rewriting of
  expressions (`optimizeExpr`, `optimizeExprWith`, `equivExpr`) built on
  `hegg`, a new dependency of `dataframe-operations`.
* Reshape operations in `dataframe-operations`: `transpose`, `flatten`,
  `explode`, and `unnest`.
* Expressions can hold lambdas over lists (`listMap`, `listFilter`,
  `listFold`, `listCount`) and new bitwise, text and list builtins,
  including `letters`, `charShape` and `removeChars`.
* `dataframe-viz` 1.5: composable `DisplayOptions` and value formatting for
  table rendering.
* `dataframe-th`: polymorphic record support for Template Haskell derivations.
* `asc` and `desc` helpers for untyped dataframe sorting; column name
  suggestions when a column is not found in typed dataframes; typed
  operations re-exported from subpackages for ergonomic imports.
* `synthesizeRules` takes any `Expr Bool` target, reads nullable columns
  where they have a value, and keeps a clause only if it holds on held-out
  rows; `rcGroupBy` holds out whole groups so rules carry over to unseen
  ones. `RuleSet` reports the validation used, held-out counts, unused
  inputs and unverified clauses. The `shapes` grammar is the general part
  of `emails`.
* `synthesizeRules` learns a short disjunction of tests separating labelled
  rows under a false-positive budget, and `synthesizeKey` finds text keys
  that collapse positive rows into large groups; the `emails` grammar
  supplies address parts, shapes and lengths.
* The `strings` grammar gains text equality and `charShape`, so it can say
  that one column is derived from another.
* `dataframe-learn` → 2.6.0.0; enforce `ColumnKind` invariant across all
  decision tree splitters.
* `synthesizeFront` returns the accuracy/size trade-off for a numeric
  target, smallest program first; `srPareto` no longer lists dominated
  expressions.
* `DataFrame.Synthesis.TopDown`: `expandHole` fills a sketch hole with a
  grammar production over fresh holes, and `iterativeDeepening` searches
  top-down for a program passing a check; `evalClosed` evaluates a
  column-free expression directly. `Sketch` gains an n-ary `SNode`.
* `DataFrame.Synthesis.Components`: `findComponent` abstracts the
  sub-program a corpus repeats most into a lambda and rewrites the corpus
  to apply it.
* `lift3Named` builds a named three-argument operator node.
* `SynthesisConfig` gains `scObjective` (what `fit` maximises) and
  `scFrontMargin` (gain a larger program needs to join a front).
* `srBestMSE` and `srPareto` report the error of the returned expression,
  not of the search's protected operators.
* Fixed sorting by `Maybe` columns.

## 3.8.0.0

### Breaking changes
* `filter` takes a boolean expression (`Expr Bool -> DataFrame -> DataFrame`),
  matching the lazy APIs. `filterWhere` is removed; use `filter`.
* The old `filter :: Expr a -> (a -> Bool) -> …` is removed; use `filterBy`,
  which takes the predicate first. The same applies to the typed API.
* `DataFrame.Monad.filterWhereM` is renamed to `filterM`.
* `DataFrame.Typed` mirrors `DataFrame`: expression combinators (`sum`,
  `mean`, `count`, `lift`, `not`, casts, `asc`/`desc`, …) move to the new
  `DataFrame.Typed.Functions`, imported like `DataFrame.Functions`.
  `DataFrame.Typed` keeps `col`, `lit`, conditionals and operators, and now
  exports the frame statistics (`mean`, `summarize`, `correlation`, …).
* `DataFrame.Lazy` takes the eager shapes: `groupBy keys` then
  `aggregate aggs`; `join jt [keys]` (multi-key) plus `innerJoin`,
  `leftJoin`, `rightJoin`, `fullOuterJoin`; `sortBy` takes the eager
  `SortOrder` (`Asc`/`Desc` expressions). `runDataFrame` is renamed `run`.
  The lazy `SortOrder (Ascending | Descending)` type is removed.
  `DataFrame.Lazy` re-exports the expression operators like `DataFrame`.
* `DataFrame.Typed.Lazy` mirrors `DataFrame.Typed`: `sortBy` takes
  `TSortOrder`, joins take a key list, `aggregate` takes an `as` builder, and
  scans read their schema from the type (`scanCsv @Schema path`).
  `fromTypedDataFrame` is removed (use `fromDataFrame`); expression
  combinators come from `DataFrame.Typed.Functions`.
* Typed eager `innerJoin` and `fullOuterJoin` and lazy INNER/FULL_OUTER joins
  put left columns before right ones, matching eager joins and the typed
  join schemas.
* Typed `applyColumn` is renamed `apply`; typed `fromRecordsTyped` /
  `toRecordsTyped` are exported from `DataFrame.Typed` as `fromRecords` /
  `toRecords`.
* Operators are identified by tag, not name. `UnaryOp`/`BinaryOp` expose
  `unaryId`/`binaryId :: OpRef …` (`Builtin` tag, `Named` text or
  `Anonymous` label); `unaryName`/`binaryName` are now plain functions.
  `MkUnaryOp`/`MkBinaryOp` take an `OpRef` instead of a name, and
  `AggStrategy` constructors take an `OpRef AggId`.
* `liftDecorated`/`lift2Decorated` build `Named` ops, which never use a
  builtin kernel; library code uses the new `liftBuiltin`/`lift2Builtin`.
* `CastWith`/`CastExprWith` take an `OpRef CastId` instead of a text tag.
* `kExtremes` takes a `Bool` (largest/smallest) instead of a tag and a
  comparator, so the two can no longer disagree.
* Every `DataFrame.Functions` combinator that does not take a Haskell
  function is a builtin; `lift`, `lift2`, `nullLift`, `nullLift2`,
  `reduce`, `whenPresent`, `whenBothPresent` and `bind` stay anonymous.
* Typed `not` prints as `~`, like the untyped `not`.
* `DataFrame.Functions` holds only expression combinators: `sanitize`,
  `isHaskellIdentifier`, `isReservedId` and `isVarId` move to
  `DataFrame.TH.Identifier` (dataframe-th); `optionalToDoubleVector` is
  removed.
* `meanMaybe`, `medianMaybe` and `stddevMaybe` return `Maybe Double`: nulls
  are excluded from the statistic and an all-null column gives `Nothing`.
* `DataFrame.Synthesis` is replaced. `SynthesisConfig` has new `sc*` fields;
  `fit` returns a `SynthesizedModel` (`smBest`, `smScore`, `smCandidates`)
  instead of `SynthesizedFeature`. `synthesize` takes a `Grammar` and a
  `Spec` (`examples`, `partialExamples`, `satisfying`, `tracking`) and
  returns an `Outcome`; `complete`, `repair`, `superoptimize`, `verify`,
  `synthesizeSortKey` and `discoverInvariants` are new.
* `dataframe-viz`: typed charts reject nullable columns at compile time;
  `enc`, `facet`, `histogram`, `box`, etc. require `a ~ BaseType a`.
* Column shorthands in `DataFrame.Functions`: `int`, `double`,
  `text`, `bool`, their `maybe*` forms, and `int32`, `int64`, `float32`,
  `float64` (e.g. `F.double "x"` for `F.col @Double "x"`).
* `dataframe-viz`: `displayRows n` prints a frame showing at most `n` rows.
* `DataFrame.Lazy` and `DataFrame.Typed.Lazy` cover the eager API: row ops
  (`filterBy`, `filterJust`, `drop`, `takeLast`, `range`, `topBy`,
  `distinct`, `sample`, `shuffle`, splits and folds), column ops (`exclude`,
  `rename`, `deriveMany`, `impute`, `apply*`, `insert*`, `cloneColumn`, …),
  merges and set operations (`<>`/`append`, `|||`, `union`, `intersect`,
  `difference`, `symmetricDifference`), summaries, and value-returning ops
  (`mean`, `nRows`, `columnAs*`, `toCsv`, `writeCsv`, `writeParquet`,
  `display`, …) that run the query and return `IO`. Row-local ops stream
  batch by batch; ops that need the whole input collect it first.
* `joinOn jt [(leftKey, rightKey)]` in all four APIs (typed:
  `joinOn @'INNER @'[ '("id", "uid")]`); the result keeps the left names.
* Typed parity with the untyped API: `topBy`, `deriveMany` (built with
  `as`), `join @'INNER @'["key"]`, `applyInt`, `applyDouble`, `fold`,
  `empty`, `null`, `(|>)`, display/rendering (`display`, `toCsv`,
  `toMarkdown`, …), and IO re-exports from `DataFrame.Typed`.
* Typed `writeParquet`, `writeParquetWithOptions`,
  `readParquetFilesWithOpts`, `readSeparated`, `writeSeparated`, and the new
  `DataFrame.Typed.IO.JSON` (`readJSON`, `readJSONEither`).
* `DataFrame.Typed.Functions` gains `cast`, `castWithDefault`, `castEither`,
  `unsafeCast` (schema-checked column), `eq`, `lt`, `gt`, `leq`, `geq`,
  `and`, `or`, `countDistinct`, `topK`, `bottomK`, `isNull`, `isNotNull`,
  `contains` and `length`, completing parity with `DataFrame.Functions`.
* Lazy CSV and Parquet scans return columns in file order, like eager
  reads, instead of alphabetical order.
* A user function named like a builtin (e.g. `"add"`) no longer runs the
  builtin's kernel instead of the user's function.
* `eqExpr` no longer equates different `lift`/`lift2` functions, `fromMaybe`
  with different defaults, or `(^)` with `(^^)`.
* The predicate simplifier no longer merges conditions on different
  user functions, and no longer treats `fromMaybe True` as false on nulls.
* The grouped moments fast path no longer drops a user function inside `sum`.
* `medianMaybe` prints as `medianMaybe`, not `meanMaybe`.
* Parquet row-group pruning recognises `F.and`/`.&&` conjunctions.
* The expression wire format decodes `logBase`, `stddev` and
  `countDistinct`; `(^^)` encodes as `powFrac`.

## 3.7.0.0

* `dataframe-viz`: column names are escaped in Vega-Lite field references
  (`sepal.length` → `sepal\.length`), so a chart of a dotted column no longer
  renders empty. Data keys are unchanged.
* `dataframe-parquet`: a requested column is matched by its full name first,
  so a top-level column named with a dot (`sepal.length`) is read and projected
  as written; the last segment is only an alias for nested leaves. Fixes typed
  reads of such files, which failed with "Columns not found".
* `fromNamedColumns` is now `fromColumns`.
* `HasSchema`'s methods `toColumns`/`fromColumns` are now
  `recordsToColumns`/`recordsFromFrame`.
* `UExpr` is now `SomeExpr` (`toUExpr`/`fromUExpr` →
  `toSomeExpr`/`fromSomeExpr`).
* `dataframe-learn`: `GBConfig` gained fields (`gbMaxBins`, `gbL2`,
  `gbSubsample`, ...) and lost its `Eq` instance.
* `dataframe-parquet`: writer internals now run in `ST s` instead of `IO`.
* More ergonomic conditionals with `caseWhen`/`orElse`.
* `countDistinct`, `topBy`, and `(=:)` for building columns by hand.
* Tree learners handle nullable columns.
* Parallel parquet reader with streaming numeric decode.
* Faster parquet writer.
* Fused parallel kernels for whole-frame `sum`/`mean`, `countDistinct` and
  packed-text kernels.
* `pow` and `daysBetween` no longer treat their arguments as commutative.
* Nullable int32/int64 decimal parquet columns keep their nulls.
* The parquet reader selects and filters columns whose names contain dots.
* `countRows` reads files as UTF-8.

## 3.6.1.0

* splices for deriving schema
* writeParquet and friends added.
* skewness computed as g1
* throw on empty dataset for statistical functions
* streaming reads for lazy CSV
* shuffling now uses fischer yates

## 3.6.0.0

### Breaking changes
* `DataFrame.Operators` has been renamed to `DataFrame.Expression.Operators`.
  The module's contents are unchanged; update the import if you were using it
  directly (`import DataFrame` is unaffected).
* `dataframe-core`'s exposed `DataFrame.Internal.*` modules were reorganised
  into namespaced groups, e.g. `DataFrame.Internal.Hash` →
  `DataFrame.Internal.Algorithms.Hash`, `DataFrame.Internal.ColumnBuilder` →
  `DataFrame.Internal.Column.Builder`, `DataFrame.Internal.GroupingPar` →
  `DataFrame.Internal.Grouping.Partitioned`. Likewise in
  `dataframe-operations`: `DataFrame.Operations.AggregateScatter` →
  `DataFrame.Operations.Aggregation.Run` and
  `DataFrame.Operations.JoinPar` → `DataFrame.Operations.Join.Parallel`.
* The `arrow-bridge` public sublibrary of this package is gone; it now ships
  as the standalone package `dataframe-arrow-bridge` (`1.0.0.0`), with the
  same modules (`DataFrame.IO.Arrow`, `DataFrame.IR`, and the re-exported
  `DataFrame.IR.ExprJson`). A sublibrary of a separately uploaded package
  cannot be resolved by dependents on Hackage — `dataframe-arrow` failed to
  configure with "missing or private dependencies: dataframe:arrow-bridge" —
  so consumers should now depend on `dataframe-arrow-bridge` directly. The
  meta-package no longer ships `cbits/arrow_abi.h`, which only the sublibrary
  referenced (`dataframe-arrow` carries its own copy).
* Coordinated bumps: `dataframe-core` and `dataframe-operations` →
  `2.5.0.0`, `dataframe-learn` → `2.4.2.0`, `dataframe-lazy` → `2.4.1.0`,
  `dataframe-th` → `2.2.1.0`, `dataframe-viz` → `1.3.2.0`,
  `dataframe-expr-serializer` → `1.2.1.0`, `dataframe-arrow` → `1.0.3.0`,
  with inter-package bounds raised to match.

### Improvements
* Faster `groupBy` and joins through better parallelism.

### Bug fixes
* Validity bits are now counted only up to the column's length, so statistics
  on a nullable column no longer include trailing bits from the bitmap's
  padding.
* `range` clamps both endpoints before subtracting, fixing an underflow when
  the range starts past the end of the frame.
* `sliceGroups` permutes the group bitmap alongside the data, so nulls stay
  attached to their rows.
* `shuffledIndices` uses Fisher-Yates, making the shuffle uniform.
* Packed text columns are sliced through their selection layer.

## 3.5.0.0

* Reduced memory pressure in CSV reads, `groupBy`, and joins.

## 3.4.0.0

* `impute` on a non-nullable expression is now fails and throws when given a column with the wrong type.
* `fromRows` throws on a cell whose type differs from its column's, and on a row too short to reach a column.
* `F.add`, `F.sub`, `F.mult`, `F.divide`, `F.prettyPrint` are now visible.
* `F.isNull` / `F.isNotNull` as aliases for `isNothing` / `isJust`.
* `DataFrame.Monad` now implements `selectM`, `excludeM` and `sortByM`.

## 3.3.0.0

### Breaking changes
* Typed schemas are now type-level lists of promoted pairs instead of the
  `Column` phantom: `'[ '("name", Text), '("age", Int)]` replaces
  `'[Column "name" Text, Column "age" Int]`. `Column` is no longer exported
  from `DataFrame.Typed`; the schema kind is `[(Symbol, Type)]`.
* Coordinated major bumps: `dataframe-core` → `2.2.0.0`,
  `dataframe-operations`/`dataframe-parsing`/`dataframe-learn`/`dataframe-th`
  → `2.2.0.0`, `dataframe-csv`/`dataframe-lazy` → `2.3.0.0`,
  `dataframe-parquet` → `1.5.0.0`, `dataframe-csv-th`/`dataframe-parquet-th`
  → `1.3.0.0`, `dataframe-viz` → `1.3.0.0`, `dataframe-fusion` → `0.2.0.0`,
  `dataframe-persistent` → `0.5.0.0`, with inter-package bounds raised to
  match.

## 3.2.0.0

* Restrict CSV reads to selected columns for untyped and typed readers.

## 3.1.0.0
* Fix toSeparated's handling of nulls
* Fix build failing.

## 3.0.0.0

A breaking release that removes internal functions from the public API.

### Highlights
* Internalish modules now have public APIs/contracts. `DataFrame.Core`, `DataFrame.Schema`, and `DataFrame.Learn`.
* `import DataFrame` now surfaces `Columnable`, `Columnable'`, `eSize`, `NamedExpr`,
  `SchemaType(..)`, and the `Semigroup`/`Monoid DataFrame` instances directly.

### Breaking changes
* Internal modules are no longer on the public surface.
* Subpackage major bumps.

## 2.3.0.0

### Breaking changes
* HuggingFace (`hf://`) Parquet reading moved out of `dataframe-parquet` and
  `dataframe-lazy` into a new dedicated `dataframe-huggingface` package, so the
  heavy `aeson` and `http-conduit` dependencies are no longer pulled in by the
  Parquet/lazy stack (or by this meta-package). `D.readParquet "hf://..."` no
  longer fetches; depend on `dataframe-huggingface` and use
  `DataFrame.IO.HuggingFace.readParquet` (eager) or `scanParquet` (lazy,
  download-then-scan) instead.
* Coordinated major bumps: `dataframe-parquet` and `dataframe-lazy` →
  `1.1.0.0`, with inter-package lower bounds raised to `^>= 1.1`; umbrella
  `dataframe` → `2.3.0.0`.

## 2.2.0.0

A large performance and ML release.

### Highlights
* **Much faster I/O and analytics.** CSV reading, group-by, joins and sorting were rebuilt on compact unboxed / `PackedText` columns, parallel open-addressing hash tables, and vectorized aggregation; the default reader drops `cassava` for a single-pass scanner and `dataframe-fastcsv` adds multicore chunking. The end-to-end join + group-by pipeline runs several times faster with much lower memory and scales with `-threaded` / `+RTS -N`.
* **Lazy engine on par with eager** — bounded-source queries route through the same fast paths (streaming preserved for unbounded); lazy `sortBy` now also orders non-`Text` columns correctly.
* **New ML library (`dataframe-learn`).** scikit-learn-style estimators behind a uniform `fit` / `predict`: linear / ridge / lasso / logistic regression, SVM, trees, boosting, k-means, GMM, DBSCAN, PCA and kernel PCA, symbolic regression and feature synthesis, with metrics and cross-validation. Pure and deterministic; every model also compiles to a dataframe `Expr`.
* **Typed joins are checked at compile time** — keys must exist in both schemas with matching types (previously a runtime failure or silent empty result).

### Breaking changes
* The `Column` GADT gains a `PackedText` constructor — exhaustive matches need a new arm (`materializePacked` decodes it back to boxed `Text`). CSV reads are now strict / fully forced; schema columns parse as their declared type; ragged rows pad with null instead of silently misaligning columns; overflowing integers parse as `Double`. `dataframe-learn`'s old beam-search synthesis and per-model `fit*` helpers are replaced by `fit` / `predict`.
* Coordinated major bumps (`dataframe-core`, `dataframe-learn` → `1.1.0.0`; umbrella `dataframe` → `2.2.0.0`) with inter-package lower bounds tightened so a newer package cannot resolve against an incompatible sibling. Drops `cassava` and `unordered-containers`; requires `text >= 2.1`.

## 2.1.0.3
### Packaging
* Fix dependency resolution for the `dataframe` meta-package and its satellites
  so a clean `cabal install dataframe` resolves and builds. `dataframe-core
  1.0.2.0` introduced the `UnaryOp`/`BinaryOp` typeclasses whose method names
  overlap the `UnUDF`/`BinUDF` record fields; only `dataframe-operations >= 1.1`
  enables the disambiguation. The bounds now keep the two in lockstep:
  `dataframe-operations 1.1.0.2` requires `dataframe-core >= 1.0.2 && < 1.1`,
  and `dataframe-parquet 1.0.1.1` / `dataframe-th 1.0.1.1` publish their
  `dataframe-operations ^>= 1.1` bound. The meta re-pins its lower bounds to the
  fixed satellite versions.

## 0.1.3.0.0
### New features
* New `DataFrame.Typed.TH.deriveSchemaFromType` Template Haskell splice generates a typed schema synonym and a `HasSchema` instance from a Haskell record ADT. Pair with `DataFrame.fromRecords` / `DataFrame.toRecords` (or `DataFrame.Typed.fromRecordsTyped` / `toRecordsTyped`) to convert between `[Order]` and `DataFrame`/`TypedDataFrame OrderSchema`. Field names are translated `camelCase → snake_case` by default; the transform is configurable via `SchemaOptions`.
* New `DataFrame.Typed.Generic` exposes `SchemaOf`/`SchemaOfRaw` plus `genericToColumns` / `genericFromColumns`, so users who prefer `GHC.Generics` over a TH splice can derive the same schema and row bridge.
* New `DataFrame.Internal.Schema.deriveSchema` Template Haskell splice generates, from a record ADT, both a runtime `Schema` value (`orderSchema :: Schema`, suitable for `readCsvWithSchema` / `readCsvWithOpts`) and one `Expr` accessor per field (`orderCustomerId :: Expr Int`, etc.), so expression-DSL code can refer to columns by typed name without writing `col @T "snake_case_name"` at each call site. Re-exported from `DataFrame`.

### Refactor
* The untyped Template Haskell splices (`declareColumns`, `declareColumnsFromCsvFile`, `declareColumnsFromCsvWithOpts`, `declareColumnsFromParquetFile`, `declareColumnsWithPrefix`, `declareColumnsWithPrefix'`) have moved from `DataFrame.Functions` to a new `DataFrame.TH` module (re-exported from `DataFrame`). Update imports accordingly; the bundled `dataframe.ghci` already points to the new module.

## 1.2.0.0
### Breaking changes
* Remove `Eq` and `Ord` instances for `Expr` — they were buggy under cross-type comparison. Use `eqExpr` / `compareExpr` from `DataFrame.Internal.Expression` directly.
* Lazy executor: `ExecutorConfig` removed; `execute` now takes only a `PhysicalPlan`. `CsvSource` carries the `CsvReader` per scan, so the executor no longer has to know about the CSV implementation.

### New features
* New `dataframe-fusion` package: typed Apache DataFusion-backed query API (`DataFrame.Fusion.Typed`).
* Can now use any CSV reader for the lazy pipeline.
* New `readCsvWithSchema :: Schema -> FilePath -> IO DataFrame` for schema-driven CSV reads, plus a `CsvReader` type alias exported from `DataFrame.IO.CSV`.
* Numeric comparison operators (`.==`, `./=`, `.<`, `.>`, `.<=`, `.>=`) now widen their operands to a common numeric type, so e.g. `Expr Double .== Expr Int` typechecks. Mirrors the existing arithmetic widening.

### Internal
* Bump `cabal-version` to 3.0; add `dataframe-fastcsv` to the lint targets; nix flake and `cabal.project` improvements.
* `dataframe-persistent` license corrected to MIT in cabal (#201).

## 1.1.2.1
* Add `over` and `median` functions to typed API
* Fix bug opening web plots in MacOS

## 1.1.2.0
* Safe read can now choose between Either and Maybe for error handling.
* Add countAll and over (window) functions.
* Add mkRandom to make random columns.
* Faster CSV parsing.

## 1.1.1.0
### New features
* Add `DataFrame.Typed.Lazy` module — a type-safe lazy query pipeline combining compile-time schema tracking with deferred execution.
* Add `fromCsv` function for parsing a CSV string directly into a DataFrame.
* Add `DataKinds` extension and `DataFrame.Typed` import to the GHCi file for easier interactive typed dataframe workflows.

### Performance
* Specialize and inline aggregation functions (`sum`, `mean`, `variance`, `median`, `stddev`, etc.) to avoid expensive numeric conversions at runtime.
* Remove `Ord` constraint from `Columnable'` and move it to call sites, reducing unnecessary constraint propagation.
* Replace exponential type-level `If` nesting in typed schema families with linear helper type families, fixing slow compilation times.

### Bug fixes
* Fix Functions module compilation under GHC 9.10 (#194).
* Document and test `safeColumns` option in `ParquetReadOptions` (#190).

## 1.1.0.0
### Breaking changes
* Remove `OptionalColumn` constructor; fold nullability into `BoxedColumn`/`UnboxedColumn` via bit-packed bitmap.
* Remove `NFData` instance from `Columnable` constraint.

### New features
* Add `toCsv` and `toSeparated` for converting a DataFrame to CSV/delimited text without writing to a file.
* `safeRead` now defaults reading columns to `Maybe a`.
* Split SIMD CSV reader into a separate `dataframe-fastcsv` package.

### Bug fixes
* Fix joins for missing key columns (#187).
* Fix single column not found error when using typed dataframe.
* Fix Synthesis to use `SafeLookup` constraint.
* Fix `writeSeparated` ignoring separator parameter (was hardcoded to comma).

### Internal
* Slice groups now use custom backpermute instead of converting unboxed vectors.
* Reuse comparison operators in Subset.
* Refactor `getRowAsText` for readability using pattern guards.

## 1.0.0.1
* toMarkdownTable is now toMarkdown (mostly used internally)
* Provide toMarkdown' that outputs string
* Add associativity to nullable operators
* Better null dataframe handling/error messages for core operations.
* Fix some function display names.
* Examples now build with CI

## 1.0.0.0
* Fix mappend to respect schema of empty columns.
* Add cast operators that force column schema
* Add null aware operators so some operations are easier.
* Add arrow shim with python example.
* Add numeric promotion for numeric operations.
* Add column provenance tracking
* Add stratified sampling
* Read files from hugging face

## 0.7.0.0
* This release adds A LOT of AI code to the repo (which we'll now pause in favour of refactoring, testing, and completeness for 1.0)
* The lazy reader now has a custom binary format that it spills to. This almost halved the time it takes to run the 1 billion row challenge. The lazy evaluation now also supports Parquet.
* You can now explicitly set the schema of a subset of columns (named) as opposed to setting a list.
* Join order is changed from pipelining style to function call style.
* Bug in division being marked as commutative.
* Columnable now requires nfdata.
* Parquet reads are now faster across the board.
* Better test coverage.

## 0.6.0.0
* New typed API see https://dataframe.readthedocs.io/en/latest/using_dataframe_in_a_standalone_script.html
* Faster joins
* Fine grained parquet reads using `readParquetFilesWithOpts`.

## 0.5.0.0
* SortOrder now takes an expression rather than a string.
* selectBy now respects the original column order.
* Some changes to the internal representation of the expression GADT.
* Added fixity to binary operations for column comparisons.
* Fixed ZSTD decompression for Parquet files.
* Added logical type handling for timestamps and decimals.
* aggregation now handles null dataframes gracefully.
* Drop random dep to 1.2 and use random-shuffle for shuffling instead.
* Join now merges columns to a `These`.
* Added writeTsv function.
* Move expression operators to `Operators` namespace.

## 0.4.1.0
* Improve signal handling of dataframe repl.
* `writeCsv` not correctly writes `Maybe` values (thanks to @mcoady).
* Create a boilerplate package in cache that will be used to start repl.
* Tree implementation is now a TAO tree instead of greedy cart trees.
* Add `sampleM` and `takeM` functions.

## 0.4.0.10
* License in cabal was wrong.
* Remove ollama-haskell dependencies.
* readParquetFiles for reading globs.
* Fixed printing of `neq` function. 

## 0.4.0.9
* Update license to MIT.

## 0.4.0.8
* LLM guided decision tree
* Parquet fixes: floats read properly and bit width now properly interpreted.
* renameM added to monadic functions.
* No need to explicitly import text for declareColumns

## 0.4.0.7
* Pretty printer for expression
* Fix issue with how `pow` was getting displayed.
* `exposeColumns` has been renamed to `declareColumns`

## 0.4.0.6
* Even faster groupby: uses radix sort rather than mergesort.
* Created `rowValue` function - `df |> D.toRowList |> map (D.rowValue some_column)`.
* SIMD reads for TSV files (thanks to @jhingon).
* Fix string representation of recodeWithDefault.
* Fix gain function for decision tree.
* Add disallowed pairs for decision tree analyst.
* Decision tree percentiles are now a tree-level configuration.

## 0.4.0.5
* Faster groupby: does less allocations by keeping everything in a mutable vector.
* declareColumnsFromCsvFile now infers types from a sample rather than reading the whole dataframe.
* Decision trees API is now more configurable.
* Add annotation to show what expressions were used to derive a column.

## 0.4.0.4
* More robust synthesis based decision tree
* Improved performance on sum and mean.
* recodeWithCondition - to change a value given a condition
* medianMaybe, genericPercentile, percentile - self explanatory
* all the maybe functions as dataframe functions
* Fix concatColumnsEither when types are the same.
* Decision tree implementation is more robust now.

## 0.4.0.3
* Improved performance for folds and reductions.
* Improve standalone mean and correlation functions.
* Remove buggy boxedness check in aggregations.
* CSV files shouldn't have spaces in headers.
* Small decision tree implementation (experimental).

## 0.4.0.1
* Fuse literals in binary expressions and conditionals: we can now express computations like: `df |> D.groupBy [F.name ocean_proximity] |> D.aggregate ["rand" .= F.sum (F.ifThenElse (ocean_proximity .== "ISLAND") 1 0)]`.
* Unary aggregations do not mistakenly boxed unboxed instances.

## 0.4.0.0
* `readSeparated` no longer takes the separator as an argument. This is not placed into readOptions.
* Some improvements to the synthesis demo
* Add a `declareColumnsParquetFile` function. 
* Column conversion functions now take expressions instead of strings.
* Add more monadic functions to make previously tricky transformations easier to write:
    ```haskell
    {-# LANGUAGE OverloadedStrings #-}
    {-# LANGUAGE TemplateHaskell #-}

    module Main where

    import qualified DataFrame as D
    import qualified DataFrame.Functions as F

    import DataFrame.Monad

    import Data.Text (Text)
    import DataFrame.Functions ((.&&), (.>=))

    $(F.declareColumnsFromCsvFile "./data/housing.csv")

    main :: IO ()
    main = do
        df <- D.readCsv "./data/housing.csv"
        print $ execFrameM df $ do
            is_expensive <- deriveM "is_expensive" (median_house_value .>= 500000)
            meanBedrooms <- inspectM (D.meanMaybe total_bedrooms)
            totalBedrooms <- imputeM total_bedrooms meanBedrooms
            filterWhereM (totalBedrooms .>= 200 .&& is_expensive)
    ```

## 0.3.5.0
* Add a `deriveWithExpr` that returns an expression that you can use in a subsequent expressions.
* Add `declareColumnsFromCsvFile` which can create the expressions up front for use in scripts.
    ```haskell
    import qualified DataFrame as D
    import qualified DataFrame.Functions as F

    import Data.Text (Text)
    import DataFrame.Functions ((.==), (.>=))

    $(F.declareColumnsFromCsvFile "./data/housing.csv")

    main :: IO ()
    main = do
        df <- D.readCsv "./data/housing.csv"
        let (df', test) = D.deriveWithExpr "test" (median_house_value .>= 500000) df
        print (D.filterWhere test df')
    ```
* Fix bounds on random.
* Parquet Column chunks weren't reading properly because we didn't correctly calculate the list size.
* Sum function had a bug where the first number was summed twice.
* Add monadic interface for building dataframe expressions that makes schema evolution nice.
    ```haskell
    {-# LANGUAGE OverloadedStrings #-}
    {-# LANGUAGE TemplateHaskell #-}

    module Main where

    import qualified DataFrame as D
    import qualified DataFrame.Functions as F

    import DataFrame.Monad

    import Data.Text (Text)
    import DataFrame.Functions ((.&&), (.>=))

    $(F.declareColumnsFromCsvFile "./data/housing.csv")

    main :: IO ()
    main = do
        df <- D.readCsv "./data/housing.csv"
        print $ runFrameM df $ do
            is_expensive <- deriveM "is_expensive" (median_house_value .>= 500000)
            filterWhereM is_expensive
            luxury <- deriveM "luxury" (is_expensive .&& median_income .>= 8)
            filterWhereM luxury
    ```
* Change order of exponentiation to putting the exponent second. It was initially first cause of some internal efficiency detail but that's silly.
* Fix bug where we didn't concat columns from row groups.

## 0.3.4.1
* Faster sum operation (now does a reduction instead of collecting the vector and aggregating)
* Update the fixity of comparison operations. Before `(x + y) .<= 10`. Now: `x + y ,<= 10`.
* Revert sort for groupby back to mergesort.

## 0.3.4.0
* Fix right join - previously erased some values in the key.
* Change sort API so we can sort on different rows.
* Add meanMaybe and stddevMaybe that work on `Maybe` values.
* More efficient numeric groupby - use radix sort for indices and pre-sort when collecting.

## 0.3.3.9
* Fix compilation issue for ghc 9.12.*

## 0.3.3.8
* More efficient inner joins using hashmaps.
* Initial JSON lines implementation
* More robust logic when specifying CSV types.
* Strip spaces from titles and rows in CSV reading.
* Auto parsing bools in CSV.
* Add `imputeWith`, `bind`, `nRows`, `nColumns`, `recodeWitDefault` function that takes 
* Better support for proper markdown
* Fix bug with full outer join.
* Unify `insertVector` and `insertList` functions into insert.

## 0.3.3.7
* Many functions how rely on expressions (not strings).
* full, left, and right join now implemented.
* fastCsv now strips quotations from text.
* Add "NA" as a nullish pattern.
* Add bin parameter to terminal plotting.
* Implement filterAllNothing for null handling.
* Remove behaviour where we parse mixed types as `Either`
* Add `whenPresent`, `whenBothPresent` and `recode` functions.
* Web charts now show on first load.
* Add deriveMay function for multiple column derivations.

## 0.3.3.6
* Fix bug where doubles were parsing as ints
* Fix bugs where optionals were left in boxed column (instead of optionals)
* Change syntax for conditional operations so it doesn't clash with regular operations.

## 0.3.3.5
* Fix parsing logic for doubles. Entire parsing logic is still a work in progress.
* Speed up index selection by using backPermute.
* Add `mode` function to `Functions`.
* Rewrite some expressions to evaluation more efficient.
* Show correct number of rows in message after truncating for display.
* Add experimental fast CSV parsers (thanks @jhingon)
* Add support to read dataframes from SQL databases.

## 0.3.3.4
* Add linting CI step + fix existing lint errors.
* Show now only prints 10 row. To print more you should use the new `display` function that takes the number of rows as a parameter in its configuration.
* Add `toDouble`, `div`, and, `mod` functions.
* Define an `IsString` instance for columns so you can use string literals without `F.lit`.
* Include variance expression.
* Improved filter performance.
* Make beam search loss function configurable for synthesizing features.

## 0.3.3.3
* Split `toMatrix` into more specific `to<Type>Matrix` functions.

## 0.3.3.2
* Update documentation on both readthedocs and hackage.

## 0.3.3.1
* Fix bug in `randomSplit` causing two splits to overlap.

## 0.3.3.0
* Better error messaging for expression failures.
* Fix bug where exponentials were not being properly during CSV parsing.
* `toMatrix` now returns either an exception or the a vector of vector doubles.
* Add `sample`, `kFolds`, and `randomSplit` to sample dataframes.

## 0.3.2.0
* Fix dataframe semigroup instance. Appending two rows of the same name but different types now gives a row of `Either a b` (work by @jhrcek).
* Fix left expansion of semigroup instance (work by @jhrcek). 
* Added `hasElemType` function that can be used with `selectBy` to filter columns by type. E.g. `selectBy [byProperty (hasElemType @Int)] df.`
* Added basic support for program synthesis for feature generation (`synthesizeFeatureExpr`) and symbolic regression (`fitRegression`).
* Web plotting doesn't embed entire script anymore.
* Added `relu`, `min`, and `max` functions for expressions.
* Add `fromRows` function to build a dataframe from rows. Also add `toAny` function that converts a value to a dynamic-like Columnable value.
* `isNumeric` function now recognises `Integer` types.
* Added `readCsvWithOpts` function that allows read specification.
* Expose option to specify data formats when parsing CSV.
* Added setup script for Hasktorch example.


## 0.3.1.2
* Update granite version, again, for stackage.

## 0.3.1.1
* Aggregation now works on expressions rather than just column references.
* Export writeCsv
* Loosen bounds for dependencies to keep library on stackage.
* Add `filterNothing` function that returns all empty rows of a column.
* Add `IfThenElse` function for conditional expressions.
* Add `synthesizeFeatureExpr` function that does a search for a predictive variable in a `Double` dataframe.

## 0.3.1.0
* Add new `selectBy` function which subsumes all the other select functions. Specifically we can:
    * `selectBy [byName "x"] df`: normal select.
    * `selectBy [byProperty isNumeric] df`: all columns with a given property.
    * `selectBy [byNameProperty (T.isPrefixOf "weight")] df`: select by column name predicate.
    * `selectBy [byIndexRange (0, 5)] df`: picks the first size columns.
    * `selectBy [byNameRange ("a", "c")] df`: select names within a range.
* Cut down dependencies to reduce binary/installation size.
* Add module for web plots that uses chartjs.
* Web plots can open in the browser.

## 0.3.0.4
* Fix bug with parquet reader.

## 0.3.0.3
* Improved parquet reader. The reader now supports most parquet files downloaded from internet sources
  * Supports all primitive parquet types plain and uncompressed.
  * Can decode both v1 and v2 data pages.
  * Supports Snappy and ZSTD compression.
  * Supports RLE/bitpacking encoding for primitive types
  * Backward compatible with INT96 type.
  * From the parquet-testing repo we can successfully read the following:
    * alltypes_dictionary.parquet
    * alltypes_plain.parquet
    * alltypes_plain.snappy.parquet
    * alltypes_tiny_pages_plain.parquet
    * binary_truncated_min_max.parquet
    * datapage_v1-corrupt-checksum.parquet
    * datapage_v1-snappy-compressed-checksum.parquet
    * datapage_v1-uncompressed-checksum.parquet
* Improve CSV parsing: Parse bytestring and convert to text only at the end. Remove some redundancies in parsing with suggestions from @Jhingon.
* Faster correlation computation.
* Update version of granite that ships with dataframe and add new scatterBy plot.

## 0.3.0.2
* Re-enable Parquet.
* Change columnInfo to describeColumns
* We can now convert columns to lists.
* Fast reductions and groupings. GroupBys are now a dataframe construct not a column construct (thanks to @stites).
* Filter is now faster because we do mutation on the index vector.
* Frequencies table nnow correctly display percentages (thanks @kayvank)
* Show table implementations have been unified (thanks @metapho-re)
* We now compute statistics on null columns
* Drastic improvement in plotting since we now use granite.

## 0.3.0.1
* Temporarily remove Parquet support. I think it'll be worth creating a spin off of snappy that doesn't rely on C bindings. Also I'll probably spin Parquet off into a separate library.

## 0.3.0.0
* Now supports inner joins
```haskell
ghci> df |> D.innerJoin ["key_1", "key_2"] other
```
* Aggregations are now expressions allowing for more expressive aggregation logic. Previously: `D.aggregate [("quantity", D.Mean), ("price", D.Sum)] df` now ``D.aggregate [(F.sum (F.col @Double "label") / (F.count (F.col @Double "label")) `F.as` "positive_rate")]``
* In GHCI, you can now create type-safe bindings for each column and use those in expressions.

```haskell
ghci> :exposeColumns df
ghci> D.aggregate  [(F.sum label / F.count label) `F.as` "positive_rate"]
```
* Added pandas and polars benchmarks.
* Performance improvements to `groupBy`.
* Various bug fixes.

## 0.2.0.2
* Experimental Apache Parquet support.
* Rename conversion columns (changed from toColumn and toColumn' to fromVector and fromList).
* Rename constructor for dataframe to fromNamedColumns
* Create an error context for error messages so we can change the exceptions as they are thrown.
* Provide safe versions of building block functions that allow us to build good traces.
* Add readthedocs support.

## 0.2.0.1
* Fix bug with new comparison expressions. gt and geq were actually implemented as lt and leq.
* Changes to make library work with ghc 9.10.1 and 9.12.2

## 0.2.0.0
### Replace `Function` adt with a column expression syntax.

Previously, we tried to stay as close to Haskell as possible. We used the explicit
ordering of the column names in the first part of the tuple to determine the function
arguments and the a regular Haskell function that we evaluated piece-wise on each row.

```haskell
let multiply (a :: Int) (b :: Double) = fromIntegral a * b
let withTotalPrice = D.deriveFrom (["quantity", "item_price"], D.func multiply) "total_price" df
```

Now, we have a column expression syntax that mirrors Pyspark and Polars.

```haskell
let withTotalPrice = D.derive "total_price" (D.lift fromIntegral (D.col @Int "quantity") * (D.col @Double"item_price")) df
```

### Adds a coverage report to the repository (thanks to @oforero)
We don't have good test coverage right now. This will help us determine where to invest.
@oforero provided a script to make an HPC HTML report for coverage.

### Convenience functions for comparisons
Instead of lifting all bool operations we provide `eq`, `leq` etc.

## 0.1.0.3
* Use older version of correlation for ihaskell itegration

## 0.1.0.2
* Change namespace from `Data.DataFrame` to `DataFrame`
* Add `toVector` function for converting columns to vectors.
* Add `impute` function for replacing `Nothing` values in optional columns.
* Add `filterAllJust` to filter out all rows with missing data.
* Add `distinct` function that returns a dataframe with distict rows.

## 0.1.0.1
* Fixed parse failure on nested, escaped quotation.
* Fixed column info when field name isn't found.

## 0.1.0.0
* Initial release
