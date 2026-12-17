# dataframe-verify (prototype)

Compile-time refinement verification for `TypedDataFrame` via a lightweight GHC
Core plugin + Z3—preserving ordinary `TypedDataFrame` code, unboxed columnar
storage, and full query planning.

## How it works

1. **Declare constraints once** with `[schema| ... |]`: generates the ordinary
   GHC schema type synonym, a `HasRefinements` runtime validator for `freeze`,
   and a GHC `ANN` pragma for the plugin.
2. **Validate once at ingestion** with `freeze @MySchema raw`: checks column
   types, `NaN`/`Inf` finiteness on `Double` columns, and every per-column and
   cross-column predicate.
3. **Verify every downstream pipeline at compile time** with
   `-fplugin=DataFrame.Verify`: symbolically executes `filter`, `derive`,
   `replaceColumn`, `ifThenElse`, `select`, `exclude`, `rename`, `sortBy`, etc.
   in GHC Core and discharges invariants + division-by-zero checks via Z3.

## Running

Requires `z3` on `PATH` (tested with GHC 9.10.3 and Z3 4.8.12).

```bash
# Build (verified by Z3 at compile time) and run the 3 domain examples:
cabal run --project-file=cabal.project.verify verify-examples

# Confirm Z3 rejects all 4 deliberate domain bugs with concrete counterexamples:
cabal build --project-file=cabal.project.verify -f broken dataframe-verify:lib:broken-examples
```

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
- **Broken Pipelines** ([negative/BrokenPipelines.hs](negative/BrokenPipelines.hs)):
  4 realistic bugs (uncapped clinical dose, 20% promo violating cost margin,
  missing DTI filter, unguarded division by zero) that fail to compile with
  concrete Z3 counterexamples.
