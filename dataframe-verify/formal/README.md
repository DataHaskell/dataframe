# Formal Soundness Proof (`dataframe-verify/formal`)

Self-contained Agda formalization (`--safe --without-K`, zero external
dependencies, zero postulates, zero holes) of the SSA symbolic verifier in
`DataFrame.Verify.Plugin`.

## Modules

- [Verify/Core.agda](Verify/Core.agda) — minimal logic (`⊥`, `⊤`, `≡`, `Σ`,
  `All`, `ℕ`, `<`) with no external stdlib dependency.
- [Verify/Semantics.agda](Verify/Semantics.agda) — concrete operational
  semantics of `Expr`, `Pred`, `Schema`, and `Pipeline` (`pId`, `pFilter`,
  `pDerive`, `pReplace`, `pRename`, `pExclude`, `pSort`, `pOpaque`, `pUnknown`,
  `pSeq`). Partial operations (`binSafe`: division-by-zero, fixed-width integer
  overflow) return `nothing` on runtime failure.
- [Verify/Relational.agda](Verify/Relational.agda) — table-level & relational
  soundness proofs (`derive-injective-unique` for 2-row self-composition,
  `append-disjoint-unique`, `leftJoin-no-fanout`, `leftJoin-preserves-unique`,
  `leftJoin-compound-unique`, `groupKeys-unique`, and `groupAgg-envelope-sound`).
- [Verify/Soundness.agda](Verify/Soundness.agda) — formal SSA symbolic executor
  (`symExec`) and machine-checkable proofs of:
  1. `evalExpr-sound` / `evalPred-sound` — expression translation soundness
     (including branch-guarded obligations in `ifThenElse`).
  2. `symExec-wf` & `symExec-sound` — SSA freshness preservation and step-by-step
     simulation over all pipeline combinators.
  3. `verifier-soundness` — end-to-end soundness theorem: if `Verify S_in p S_out`
     holds, then for **every** table `T` whose rows satisfy `S_in`,
     `evalPipeTable p T ≡ just T'` (no runtime errors) and every row in `T'`
     satisfies `S_out`.

## Real bug caught by formalizing

While proving `symExec-sound` for `pSeq p₁ p₂`, Agda rejected checking side
obligations against the *final* state's assertions: a later `pFilter` could
unsoundly justify an earlier division or overflow that executes before the
filter! Fixing the formalization to snapshot `preAsserts` at the point of use
immediately led to the matching fix in `DataFrame.Verify.Plugin` and the
regression test `brokenFilterAfterDiv` in `negative/BrokenPipelines.hs`.

## Typechecking with Agda

```bash
cd dataframe-verify/formal
agda --safe --without-K Verify/Soundness.agda
```
