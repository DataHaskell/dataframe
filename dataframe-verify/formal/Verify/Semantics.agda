{-# OPTIONS --safe --without-K #-}

-- | Formal syntax and concrete operational semantics for TypedDataFrame
--   expressions, schemas, and pipelines.
--
--   Runtime errors (division by zero, fixed-width integer overflow, missing
--   column) are modeled explicitly as @nothing@ in @Maybe@, so proving
--   @evalPipe p T ≡ just T'@ proves BOTH safety (absence of runtime errors)
--   and invariant preservation.
module Verify.Semantics where

open import Verify.Core

-- Column names and SSA variable identifiers are modeled as natural numbers.
ColName : Set
ColName = ℕ

SsaVar : Set
SsaVar = ℕ

-- | Abstract value domain parameterized by arithmetic/comparison semantics.
--   Parameterizing over the primitive operations keeps the soundness proof
--   modular and valid for any sound SMT theory (unbounded Int, bounded IntW,
--   exact Rational/Real, IEEE-754 Float64, Strings, etc.).
record PrimTheory : Set₁ where
  field
    Val         : Set
    -- Safe total unary/binary ops (e.g. abs on unbounded Int, string length)
    UnOp        : Set
    evalUn      : UnOp → Val → Val
    -- Potentially partial binary ops (e.g. division, fixed-width int +, -, *)
    -- together with their exact safety precondition!
    BinOp       : Set
    binSafe     : BinOp → Val → Val → Bool
    evalBin     : BinOp → Val → Val → Val
    -- Comparison operators
    CmpOp       : Set
    evalCmp     : CmpOp → Val → Val → Bool

module Lang (T : PrimTheory) where
  open PrimTheory T

  -- | Concrete row: partial map from column names to values.
  Row : Set
  Row = ColName → Maybe Val

  updateRow : ColName → Val → Row → Row
  updateRow c v r c' with c ==ℕ c'
  ... | true  = just v
  ... | false = r c'

  deleteCol : ColName → Row → Row
  deleteCol c r c' with c ==ℕ c'
  ... | true  = nothing
  ... | false = r c'

  renameCol : ColName → ColName → Row → Row
  renameCol old new r c' with new ==ℕ c'
  ... | true  = r old
  ... | false = deleteCol old r c'

  -- | TypedDataFrame expressions (mirroring TExpr).
  mutual
    data Expr : Set where
      eCol : ColName → Expr
      eLit : Val → Expr
      eUn  : UnOp → Expr → Expr
      eBin : BinOp → Expr → Expr → Expr
      eIte : Pred → Expr → Expr → Expr

    data Pred : Set where
      pLit : Bool → Pred
      pNot : Pred → Pred
      pAnd : Pred → Pred → Pred
      pOr  : Pred → Pred → Pred
      pCmp : CmpOp → Expr → Expr → Pred

  -- | Concrete row-level expression evaluator.
  --   Returns @nothing@ on missing column or violated @binSafe@ (e.g. div-by-zero
  --   or fixed-width integer overflow).
  mutual
    evalExpr : Row → Expr → Maybe Val
    evalExpr r (eCol c) = r c
    evalExpr _ (eLit v) = just v
    evalExpr r (eUn op e) with evalExpr r e
    ... | nothing = nothing
    ... | just v  = just (evalUn op v)
    evalExpr r (eBin op e₁ e₂) with evalExpr r e₁ | evalExpr r e₂
    ... | just v₁ | just v₂ with binSafe op v₁ v₂
    ...   | true  = just (evalBin op v₁ v₂)
    ...   | false = nothing
    evalExpr r (eBin _ _ _) | _ | _ = nothing
    evalExpr r (eIte c t f) with evalPred r c
    ... | nothing    = nothing
    ... | just true  = evalExpr r t
    ... | just false = evalExpr r f

    evalPred : Row → Pred → Maybe Bool
    evalPred _ (pLit b) = just b
    evalPred r (pNot p) with evalPred r p
    ... | nothing = nothing
    ... | just b  = just (not b)
    evalPred r (pAnd p₁ p₂) with evalPred r p₁ | evalPred r p₂
    ... | just b₁ | just b₂ = just (b₁ ∧b b₂)
    ... | _       | _       = nothing
    evalPred r (pOr p₁ p₂) with evalPred r p₁ | evalPred r p₂
    ... | just b₁ | just b₂ = just (b₁ ∨b b₂)
    ... | _       | _       = nothing
    evalPred r (pCmp op e₁ e₂) with evalExpr r e₁ | evalExpr r e₂
    ... | just v₁ | just v₂ = just (evalCmp op v₁ v₂)
    ... | _       | _       = nothing

  -- | A refined schema is a list of declared columns plus a list of row invariants.
  record Schema : Set where
    constructor mkSchema
    field
      sCols  : List ColName
      sPreds : List Pred

  -- | A concrete row satisfies a schema iff every declared column is present
  --   and every schema invariant evaluates to @just true@.
  ColPresent : Row → ColName → Set
  ColPresent r c = Σ Val (λ v → r c ≡ just v)

  PredHolds : Row → Pred → Set
  PredHolds r p = evalPred r p ≡ just true

  Satisfies : Row → Schema → Set
  Satisfies r S = All (ColPresent r) (Schema.sCols S) × All (PredHolds r) (Schema.sPreds S)

  -- | Relational dataframe pipelines (mirroring TypedDataFrame combinators).
  data Pipeline : Set where
    pId      : Pipeline
    pFilter  : Pred → Pipeline
    pDerive  : ColName → Expr → Pipeline
    pReplace : ColName → Expr → Pipeline
    pRename  : ColName → ColName → Pipeline
    pExclude : ColName → Pipeline
    pSort    : Pipeline              -- row-preserving permutation
    pOpaque  : ColName → Pipeline    -- opaque UDF write (arbitrary value)
    pUnknown : Pipeline              -- unsupported combinator (must fail-closed!)
    pSeq     : Pipeline → Pipeline → Pipeline

  -- | Concrete row-level semantics of a pipeline.
  --   * @nothing@         = runtime failure (div-by-zero, overflow, or unsupported op)
  --   * @just nothing@    = row filtered out
  --   * @just (just r')@  = row transformed safely to @r'@
  evalPipeRow : Pipeline → Row → Maybe (Maybe Row)
  evalPipeRow pId r = just (just r)
  evalPipeRow (pFilter p) r with evalPred r p
  ... | nothing    = nothing
  ... | just true  = just (just r)
  ... | just false = just nothing
  evalPipeRow (pDerive c e) r with evalExpr r e
  ... | nothing = nothing
  ... | just v  = just (just (updateRow c v r))
  evalPipeRow (pReplace c e) r with evalExpr r e
  ... | nothing = nothing
  ... | just v  = just (just (updateRow c v r))
  evalPipeRow (pRename old new) r = just (just (renameCol old new r))
  evalPipeRow (pExclude c) r = just (just (deleteCol c r))
  evalPipeRow pSort r = just (just r)
  evalPipeRow (pOpaque _) _ = nothing  -- modeled via nondeterministic oracle in table semantics
  evalPipeRow pUnknown _ = nothing
  evalPipeRow (pSeq p₁ p₂) r with evalPipeRow p₁ r
  ... | nothing         = nothing
  ... | just nothing    = just nothing
  ... | just (just r')  = evalPipeRow p₂ r'

  -- | Table-level operational semantics: apply pipeline to every row.
  Table : Set
  Table = List Row

  evalPipeTable : Pipeline → Table → Maybe Table
  evalPipeTable _ [] = just []
  evalPipeTable p (r ∷ rs) with evalPipeRow p r | evalPipeTable p rs
  ... | just nothing   | just rs' = just rs'
  ... | just (just r') | just rs' = just (r' ∷ rs')
  ... | _              | _        = nothing
