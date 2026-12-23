# dataframe-verify (prototype)

Compile-time refinement verification for `TypedDataFrame` via a lightweight GHC
Core plugin + Z3—preserving ordinary `TypedDataFrame` code, unboxed columnar
storage, and full query planning.

## How it works

1. **Declare constraints once** with `[schema| ... |]` (or write a
   `HasRefinements` instance directly with ordinary `TExpr cols Bool` rules):
   generates the ordinary GHC schema type synonym and a `[Rule MySchema]` list
   of `TExpr`s. Columns may have any Haskell type in scope (open type universe).
2. **Validate once at ingestion** with `freeze @MySchema raw`: runs
   `dataframe-core`'s own vectorized `interpret` on every rule (plus `NaN`/`Inf`
   finiteness checks on `Double` columns)—no duplicate expression evaluator.
3. **Verify every downstream pipeline at compile time** with
   `-fplugin=DataFrame.Verify`: reads the `TExpr` rules directly from GHC Core
   (no custom AST or `ANN` serialization), symbolically executes `filter`,
   `derive`, `replaceColumn`, `ifThenElse`, `select`, `exclude`, `rename`,
   `sortBy`, etc., and discharges invariants + division-by-zero checks via Z3.
4. **Hybrid Liquid Haskell UDF contracts + Z3 fast path (Option 1)**: domain
   UDFs using custom Haskell ADTs, pattern matching, or structural recursion
   live in standard Liquid Haskell modules (`-fplugin=LiquidHaskell`, e.g.
   [udfs/VerifiedUDFs.hs](udfs/VerifiedUDFs.hs)). `DataFrame.Verify` checks that
   the UDF's `.hi` interface carries a Liquid Haskell verification proof,
   rejects unchecked `{-@ assume ... @-}` specs fail-closed, lowers the UDF to
   an uninterpreted Z3 function, checks its LH preconditions at the point of
   call, and asserts its guarded postcondition—keeping 100% of pipeline queries
   on the fast direct-Z3 path.

## Running

Requires `z3` on `PATH` and GHC 9.12.2 with `liquidhaskell` (configured in
`cabal.project.verify`).

```bash
# Build (UDFs verified by Liquid Haskell, pipelines verified by Z3) and run all 5 examples:
cabal run --project-file=cabal.project.verify verify-examples

# Run conformance, property, replay, hybrid LH+Z3, and fuzz tests:
cabal test --project-file=cabal.project.verify --test-show-details=direct verify-tests

# Confirm Z3 rejects all 22 deliberate bugs (including LH precondition violations,
# weak LH postconditions, unverified UDF modules, unchecked LH assumptions,
# Int8/Int64 overflow, unsafeFreeze/modular/local/forget/unverified-lazy bypasses,
# filter-after-division, target predicate overflow, negative impute, and
# broken groupBy/aggregate ratios):
cabal build --project-file=cabal.project.verify -f broken dataframe-verify:lib:broken-examples

# Opt-in exact IEEE-754 binary64 floating-point mode (QF_FP):
# add -fplugin-opt=DataFrame.Verify:fp-exact

# Typecheck the self-contained Agda soundness proof (requires agda):
cd dataframe-verify/formal && agda --safe --without-K Verify/Soundness.agda
```

## Soundness guarantees

- **Fail-closed**: untrackable pipelines (e.g. `unsafeFreeze`) and
  untranslatable target predicates are rejected at compile time. Use
  `validate` at runtime or `assumeVerified` as an explicit escape hatch.
- **Point-in-time obligations**: division-by-zero and integer-overflow checks
  snapshot the path assertions in scope where the operation executes (so a
  later `filter` cannot unsoundly justify an earlier division).
- **Fixed-width integer overflow**: `Int`, `Int8`–`Int64`, and `Word`–`Word64`
  emit `[minBound, maxBound]` overflow obligations; `Integer` is unbounded.
- **Floating-point**: default mode uses fast real-arithmetic (`Real`) over
  finite `Double`s; pass `-fplugin-opt=DataFrame.Verify:fp-exact` for exact
  IEEE-754 binary64 (`(_ FloatingPoint 11 53)`).
- **Formalization**: see [formal/README.md](formal/README.md) for the
  `--safe --without-K` Agda proof of `verifier-soundness`.

## Examples included

- **Clinical Trial Dosing** ([examples/Main.hs](examples/Main.hs)):
  `Text` length bounds, adult `age` range, `Double` weight/creatinine bounds,
  division-by-zero safety, `ifThenElse` dose cap (`dose_mg <= max_dose_mg`),
  `filter` strengthening, and derived-column propagation (`years_adult >= 3`).
- **B2B SaaS Tiered Pricing** ([examples/Main.hs](examples/Main.hs)):
  cross-column list margin (`list_price >= unit_cost * 1.2`), `Bool` enterprise
  flag, senior age tier (`customer_age >= 65`), nested `ifThenElse` + `min`,
  and compile-time proof that `net_price >= unit_cost` and `margin_pct >= 0.0`.
- **Mortgage Underwriting (QM 43% DTI)** ([examples/Main.hs](examples/Main.hs)):
  cross-column tenure sanity (`years_employed <= age - 14`), `filter`
  establishing the 43% Qualified Mortgage DTI cap, derived `monthly_income >= 3000.0`,
  and division-by-zero safety.
- **Hybrid Liquid Haskell UDFs + Z3 Fast Path** ([udfs/VerifiedUDFs.hs](udfs/VerifiedUDFs.hs),
  [examples/Main.hs](examples/Main.hs)):
  custom `RenalStage` ADT + geriatric dose adjustment (`renalDoseFactor`),
  boolean `<=>` filter strengthening (`isRenalCohortEligible`), curried
  dependent clamping (`clampBetween 0.0 0.12`), and structurally recursive
  credit-score tenure steps (`loyaltyBonusSteps` / `underwritingScore`).
- **Broken Pipelines** ([negative/BrokenPipelines.hs](negative/BrokenPipelines.hs)):
  22 deliberate bugs covering domain violations (uncapped clinical dose, 20%
  promo violating cost margin, missing DTI filter, division by zero, `Int8`
  arithmetic & literal overflow, filter-after-division, target predicate
  overflow, negative `impute` after `leftJoin`, semantic newtype `Int64`
  overflow, double-counted aggregate share, aggregate div-by-zero, violated
  Liquid Haskell UDF preconditions, and weak LH postconditions breaking margin)
  and fail-closed rejections (`unsafeFreeze`, unverified `scanParquetStreaming`,
  modular call bypass, local unverified helper, `forget` bypass, opaque partial
  ops, unverified UDF modules missing `-fplugin=LiquidHaskell`, and unchecked
  `{-@ assume ... @-}` UDFs).
