# Revision history for dataframe-operations

## 2.10.0.0
* Rewrite `DataFrame.Operations.Aggregation` around AST aggregate
  decomposition (`decomposeAggExprs`), unified `KeyEncoder`, and decoupled
  dense / word-hash / materialized engines.
* Rewrite `distinct` and `DataFrame.Operations.SetOps` (`union`, `intersect`,
  `difference`, `symmetricDifference`) on dedicated `hashDistinctRows` /
  `hashSetOpRows` without routing through `groupBy`.
* Optimize `DataFrame.Operations.Join` with L3 working-set batched gathering
  (`<= 8 MiB` + monotonic probe columns) and fused dictionary pre-probing in
  `Join.Parallel`.
* Update all operations for the two-layer `Column` (`LogicalType` /
  `PhysicalArray`) representation and remove `derivingExpressions` /
  `showDerivedExpressions` / `retainRowWiseExprs`.
* Update dependency bounds for `dataframe-core` 2.10.

## 2.9.0.0
* Consolidate `dataframe-expr-serializer` into `dataframe-operations`,
  exposing `DataFrame.Expr.Serialize` and `DataFrame.IR.ExprJson`.
* Support fused `PlanScatterToDouble` execution in
  `DataFrame.Operations.Aggregation.Run` for faster lazy/grouped numeric
  aggregations.
* Qualify `System.Random` imports to avoid ambiguity.

## 2.8.2.3
* Update bounds and compatibility for `hegg` 0.7 and safe parallelism helpers.

## 2.8.2.0
* Add `DataFrame.Expression.Optimize` (`optimizeExpr`, `optimizeExprWith`,
  `equivExpr`) using `hegg` equality saturation.
* Add reshape operations (`transpose`, `flatten`, `explode`, `unnest`).
* Add `asc` and `desc` helpers for untyped dataframe sorting.
* Re-export typed operations from `dataframe-operations` for ergonomic
  satellite imports.
* Improve compile times and add GHC 9.14.1 support.
