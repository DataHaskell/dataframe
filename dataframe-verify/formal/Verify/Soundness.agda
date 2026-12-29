{-# OPTIONS --safe --without-K #-}

-- | Formal SSA symbolic executor and machine-checked soundness proof
--   for @dataframe-verify@.
--
--   Zero postulates, zero holes, checked under @--safe --without-K@.
--
--   Each side obligation (division-by-zero, fixed-width integer overflow)
--   snapshots the path assertions in scope AT THE POINT OF USE, preventing a
--   later @pFilter@ from unsoundly justifying an earlier partial operation.
--   (This bug was discovered while proving @symExec-sound@ for @pSeq@ and
--   immediately fixed in @DataFrame.Verify.Plugin@!)
--
--   Main theorem (@verifier-soundness@):
--     If @Verify S-in p S-out@ holds, then for EVERY table @T@ whose rows
--     satisfy @S-in@:
--       1. @evalPipeTable p T ≡ just T'@ (zero runtime errors), AND
--       2. Every row in @T'@ satisfies @S-out@.
module Verify.Soundness where

open import Verify.Core
open import Verify.Semantics
open import Verify.Relational public

module Proof (T : PrimTheory) where
  open PrimTheory T
  open Lang T

  ----------------------------------------------------------------------
  -- 1. Symbolic SSA terms, boolean formulas, assertions, and denotation

  Env : Set
  Env = SsaVar → Val

  updateEnv : SsaVar → Val → Env → Env
  updateEnv x v ρ y with x ==ℕ y
  ... | true  = v
  ... | false = ρ y

  updateEnv-hit : ∀ (x : SsaVar) (v : Val) (ρ : Env) → updateEnv x v ρ x ≡ v
  updateEnv-hit x v ρ with x ==ℕ x | ==ℕ-refl x
  ... | true  | refl = refl

  updateEnv-miss : ∀ {x y : SsaVar} (v : Val) (ρ : Env) → y < x → updateEnv x v ρ y ≡ ρ y
  updateEnv-miss {x} {y} v ρ y<x with x ==ℕ y | <-neq y<x
  ... | false | refl = refl

  mutual
    data SymTerm : Set where
      sVar : SsaVar → SymTerm
      sLit : Val → SymTerm
      sUn  : UnOp → SymTerm → SymTerm
      sBin : BinOp → SymTerm → SymTerm → SymTerm
      sIte : BoolForm → SymTerm → SymTerm → SymTerm

    data BoolForm : Set where
      fLit  : Bool → BoolForm
      fNot  : BoolForm → BoolForm
      fAnd  : BoolForm → BoolForm → BoolForm
      fOr   : BoolForm → BoolForm → BoolForm
      fImp  : BoolForm → BoolForm → BoolForm
      fCmp  : CmpOp → SymTerm → SymTerm → BoolForm
      fSafe : BinOp → SymTerm → SymTerm → BoolForm

  data Assert : Set where
    aBool : BoolForm → Assert
    aEq   : SsaVar → SymTerm → Assert

  -- | A point-in-time proof obligation: @(preAsserts, obligation)@.
  Oblig : Set
  Oblig = List Assert × BoolForm

  mutual
    denoteTerm : Env → SymTerm → Val
    denoteTerm ρ (sVar x)        = ρ x
    denoteTerm _ (sLit v)        = v
    denoteTerm ρ (sUn op t)      = evalUn op (denoteTerm ρ t)
    denoteTerm ρ (sBin op t₁ t₂) = evalBin op (denoteTerm ρ t₁) (denoteTerm ρ t₂)
    denoteTerm ρ (sIte c t f) with denoteForm ρ c
    ... | true  = denoteTerm ρ t
    ... | false = denoteTerm ρ f

    denoteForm : Env → BoolForm → Bool
    denoteForm _ (fLit b)         = b
    denoteForm ρ (fNot f)         = not (denoteForm ρ f)
    denoteForm ρ (fAnd f₁ f₂)     = denoteForm ρ f₁ ∧b denoteForm ρ f₂
    denoteForm ρ (fOr f₁ f₂)      = denoteForm ρ f₁ ∨b denoteForm ρ f₂
    denoteForm ρ (fImp f₁ f₂)     = not (denoteForm ρ f₁) ∨b denoteForm ρ f₂
    denoteForm ρ (fCmp op t₁ t₂)  = evalCmp op (denoteTerm ρ t₁) (denoteTerm ρ t₂)
    denoteForm ρ (fSafe op t₁ t₂) = binSafe op (denoteTerm ρ t₁) (denoteTerm ρ t₂)

  FormHolds : Env → BoolForm → Set
  FormHolds ρ f = denoteForm ρ f ≡ true

  AssertHolds : Env → Assert → Set
  AssertHolds ρ (aBool f) = FormHolds ρ f
  AssertHolds ρ (aEq x t) = ρ x ≡ denoteTerm ρ t

  -- | Semantic entailment (sound SMT oracle specification).
  Entails : List Assert → BoolForm → Set
  Entails asserts ob = ∀ (ρ : Env) → All (AssertHolds ρ) asserts → FormHolds ρ ob

  ObValid : Oblig → Set
  ObValid (pre , ob) = Entails pre ob

  ----------------------------------------------------------------------
  -- 2. SSA freshness invariants & frame lemmas

  mutual
    data TermFresh (n : SsaVar) : SymTerm → Set where
      tfVar : ∀ {x} → x < n → TermFresh n (sVar x)
      tfLit : ∀ {v} → TermFresh n (sLit v)
      tfUn  : ∀ {op t} → TermFresh n t → TermFresh n (sUn op t)
      tfBin : ∀ {op t₁ t₂} → TermFresh n t₁ → TermFresh n t₂ → TermFresh n (sBin op t₁ t₂)
      tfIte : ∀ {c t f} → FormFresh n c → TermFresh n t → TermFresh n f → TermFresh n (sIte c t f)

    data FormFresh (n : SsaVar) : BoolForm → Set where
      ffLit  : ∀ {b} → FormFresh n (fLit b)
      ffNot  : ∀ {f} → FormFresh n f → FormFresh n (fNot f)
      ffAnd  : ∀ {f₁ f₂} → FormFresh n f₁ → FormFresh n f₂ → FormFresh n (fAnd f₁ f₂)
      ffOr   : ∀ {f₁ f₂} → FormFresh n f₁ → FormFresh n f₂ → FormFresh n (fOr f₁ f₂)
      ffImp  : ∀ {f₁ f₂} → FormFresh n f₁ → FormFresh n f₂ → FormFresh n (fImp f₁ f₂)
      ffCmp  : ∀ {op t₁ t₂} → TermFresh n t₁ → TermFresh n t₂ → FormFresh n (fCmp op t₁ t₂)
      ffSafe : ∀ {op t₁ t₂} → TermFresh n t₁ → TermFresh n t₂ → FormFresh n (fSafe op t₁ t₂)

  data AssertFresh (n : SsaVar) : Assert → Set where
    afBool : ∀ {f} → FormFresh n f → AssertFresh n (aBool f)
    afEq   : ∀ {x t} → x < n → TermFresh n t → AssertFresh n (aEq x t)

  mutual
    termFresh-step : ∀ {n t} → TermFresh n t → TermFresh (suc n) t
    termFresh-step (tfVar p)     = tfVar (<-step p)
    termFresh-step tfLit         = tfLit
    termFresh-step (tfUn p)      = tfUn (termFresh-step p)
    termFresh-step (tfBin p q)   = tfBin (termFresh-step p) (termFresh-step q)
    termFresh-step (tfIte c t f) = tfIte (formFresh-step c) (termFresh-step t) (termFresh-step f)

    formFresh-step : ∀ {n f} → FormFresh n f → FormFresh (suc n) f
    formFresh-step ffLit        = ffLit
    formFresh-step (ffNot p)    = ffNot (formFresh-step p)
    formFresh-step (ffAnd p q)  = ffAnd (formFresh-step p) (formFresh-step q)
    formFresh-step (ffOr p q)   = ffOr (formFresh-step p) (formFresh-step q)
    formFresh-step (ffImp p q)  = ffImp (formFresh-step p) (formFresh-step q)
    formFresh-step (ffCmp p q)  = ffCmp (termFresh-step p) (termFresh-step q)
    formFresh-step (ffSafe p q) = ffSafe (termFresh-step p) (termFresh-step q)

  assertFresh-step : ∀ {n a} → AssertFresh n a → AssertFresh (suc n) a
  assertFresh-step (afBool f) = afBool (formFresh-step f)
  assertFresh-step (afEq x t) = afEq (<-step x) (termFresh-step t)

  mutual
    denoteTerm-frame : ∀ {n} (v : Val) (ρ : Env) {t : SymTerm}
                     → TermFresh n t
                     → denoteTerm (updateEnv n v ρ) t ≡ denoteTerm ρ t
    denoteTerm-frame v ρ (tfVar x<n) = updateEnv-miss v ρ x<n
    denoteTerm-frame _ _ tfLit       = refl
    denoteTerm-frame v ρ (tfUn p)    = cong (evalUn _) (denoteTerm-frame v ρ p)
    denoteTerm-frame v ρ (tfBin p q) rewrite denoteTerm-frame v ρ p | denoteTerm-frame v ρ q = refl
    denoteTerm-frame v ρ (tfIte {c} fc ft ff)
      rewrite denoteForm-frame v ρ fc with denoteForm ρ c
    ... | true  = denoteTerm-frame v ρ ft
    ... | false = denoteTerm-frame v ρ ff

    denoteForm-frame : ∀ {n} (v : Val) (ρ : Env) {f : BoolForm}
                     → FormFresh n f
                     → denoteForm (updateEnv n v ρ) f ≡ denoteForm ρ f
    denoteForm-frame _ _ ffLit = refl
    denoteForm-frame v ρ (ffNot p) rewrite denoteForm-frame v ρ p = refl
    denoteForm-frame v ρ (ffAnd p q) rewrite denoteForm-frame v ρ p | denoteForm-frame v ρ q = refl
    denoteForm-frame v ρ (ffOr p q) rewrite denoteForm-frame v ρ p | denoteForm-frame v ρ q = refl
    denoteForm-frame v ρ (ffImp p q) rewrite denoteForm-frame v ρ p | denoteForm-frame v ρ q = refl
    denoteForm-frame v ρ (ffCmp p q) rewrite denoteTerm-frame v ρ p | denoteTerm-frame v ρ q = refl
    denoteForm-frame v ρ (ffSafe p q) rewrite denoteTerm-frame v ρ p | denoteTerm-frame v ρ q = refl

  assertHolds-frame : ∀ {n} (v : Val) (ρ : Env) {a : Assert}
                    → AssertFresh n a → AssertHolds ρ a → AssertHolds (updateEnv n v ρ) a
  assertHolds-frame v ρ (afBool ff) h rewrite denoteForm-frame v ρ ff = h
  assertHolds-frame v ρ (afEq x<n tf) h rewrite updateEnv-miss v ρ x<n | denoteTerm-frame v ρ tf = h

  frameAll : ∀ {n} (v : Val) (ρ : Env) {xs : List Assert}
           → All (AssertFresh n) xs → All (AssertHolds ρ) xs → All (AssertHolds (updateEnv n v ρ)) xs
  frameAll _ _ []        []       = []
  frameAll v ρ (fa ∷ fs) (h ∷ hs) = assertHolds-frame v ρ fa h ∷ frameAll v ρ fs hs

  ----------------------------------------------------------------------
  -- 3. SSA symbolic execution (mirrors DataFrame.Verify.Plugin 1-to-1)

  ColMap : Set
  ColMap = ColName → Maybe SsaVar

  MapFresh : SsaVar → ColMap → Set
  MapFresh n m = ∀ (c : ColName) (x : SsaVar) → m c ≡ just x → x < n

  updateColMap : ColName → SsaVar → ColMap → ColMap
  updateColMap c x m c' with c ==ℕ c'
  ... | true  = just x
  ... | false = m c'

  deleteColMap : ColName → ColMap → ColMap
  deleteColMap c m c' with c ==ℕ c'
  ... | true  = nothing
  ... | false = m c'

  renameColMap : ColName → ColName → ColMap → ColMap
  renameColMap old new m c' with new ==ℕ c'
  ... | true  = m old
  ... | false = deleteColMap old m c'

  record SymState : Set where
    constructor mkSymState
    field
      stColMap  : ColMap
      stAsserts : List Assert
      stObligs  : List Oblig
      stFresh   : SsaVar

  StateWF : SymState → Set
  StateWF st =
      MapFresh (SymState.stFresh st) (SymState.stColMap st)
    × All (AssertFresh (SymState.stFresh st)) (SymState.stAsserts st)

  mapGuard : BoolForm → List BoolForm → List BoolForm
  mapGuard _ []       = []
  mapGuard g (x ∷ xs) = fImp g x ∷ mapGuard g xs

  snapObligs : List Assert → List BoolForm → List Oblig
  snapObligs _   []       = []
  snapObligs pre (o ∷ os) = (pre , o) ∷ snapObligs pre os

  mutual
    transExpr : ColMap → Expr → Maybe (SymTerm × List BoolForm)
    transExpr m (eCol c) with m c
    ... | nothing = nothing
    ... | just x  = just (sVar x , [])
    transExpr _ (eLit v) = just (sLit v , [])
    transExpr m (eUn op e) with transExpr m e
    ... | nothing       = nothing
    ... | just (t , os) = just (sUn op t , os)
    transExpr m (eBin op e₁ e₂) with transExpr m e₁ | transExpr m e₂
    ... | just (t₁ , o₁) | just (t₂ , o₂) =
          just (sBin op t₁ t₂ , o₁ ++ o₂ ++ (fSafe op t₁ t₂ ∷ []))
    ... | _ | _ = nothing
    transExpr m (eIte c t f) with transPred m c | transExpr m t | transExpr m f
    ... | just (fc , oc) | just (tt' , ot) | just (tf , of') =
          just (sIte fc tt' tf , oc ++ mapGuard fc ot ++ mapGuard (fNot fc) of')
    ... | _ | _ | _ = nothing

    transPred : ColMap → Pred → Maybe (BoolForm × List BoolForm)
    transPred _ (pLit b) = just (fLit b , [])
    transPred m (pNot p) with transPred m p
    ... | nothing       = nothing
    ... | just (f , os) = just (fNot f , os)
    transPred m (pAnd p₁ p₂) with transPred m p₁ | transPred m p₂
    ... | just (f₁ , o₁) | just (f₂ , o₂) = just (fAnd f₁ f₂ , o₁ ++ o₂)
    ... | _              | _              = nothing
    transPred m (pOr p₁ p₂) with transPred m p₁ | transPred m p₂
    ... | just (f₁ , o₁) | just (f₂ , o₂) = just (fOr f₁ f₂ , o₁ ++ o₂)
    ... | _              | _              = nothing
    transPred m (pCmp op e₁ e₂) with transExpr m e₁ | transExpr m e₂
    ... | just (t₁ , o₁) | just (t₂ , o₂) = just (fCmp op t₁ t₂ , o₁ ++ o₂)
    ... | _              | _              = nothing

  -- | Fail-closed symbolic execution of pipelines.
  symExec : SymState → Pipeline → Maybe SymState
  symExec st pId = just st
  symExec st (pFilter p) with transPred (SymState.stColMap st) p
  ... | nothing       = nothing
  ... | just (f , os) =
        just (mkSymState (SymState.stColMap st)
                         (SymState.stAsserts st ++ (aBool f ∷ []))
                         (SymState.stObligs st ++ snapObligs (SymState.stAsserts st) os)
                         (SymState.stFresh st))
  symExec st (pDerive c e) with transExpr (SymState.stColMap st) e
  ... | nothing       = nothing
  ... | just (t , os) =
        let x = SymState.stFresh st
        in just (mkSymState (updateColMap c x (SymState.stColMap st))
                            (SymState.stAsserts st ++ (aEq x t ∷ []))
                            (SymState.stObligs st ++ snapObligs (SymState.stAsserts st) os)
                            (suc x))
  symExec st (pReplace c e) with transExpr (SymState.stColMap st) e
  ... | nothing       = nothing
  ... | just (t , os) =
        let x = SymState.stFresh st
        in just (mkSymState (updateColMap c x (SymState.stColMap st))
                            (SymState.stAsserts st ++ (aEq x t ∷ []))
                            (SymState.stObligs st ++ snapObligs (SymState.stAsserts st) os)
                            (suc x))
  symExec st (pRename old new) =
        just (mkSymState (renameColMap old new (SymState.stColMap st))
                         (SymState.stAsserts st)
                         (SymState.stObligs st)
                         (SymState.stFresh st))
  symExec st (pExclude c) =
        just (mkSymState (deleteColMap c (SymState.stColMap st))
                         (SymState.stAsserts st)
                         (SymState.stObligs st)
                         (SymState.stFresh st))
  symExec st pSort       = just st
  symExec _  (pOpaque _) = nothing
  symExec _  pUnknown    = nothing
  symExec st (pSeq p₁ p₂) with symExec st p₁
  ... | nothing  = nothing
  ... | just st' = symExec st' p₂

  ----------------------------------------------------------------------
  -- 4. Agreement & Expression Soundness (Theorem 1)

  Agrees : ColMap → Row → Env → Set
  Agrees m r ρ = ∀ (c : ColName) (x : SsaVar) → m c ≡ just x → r c ≡ just (ρ x)

  guard-sound : ∀ {ρ : Env} {g : BoolForm} {os : List BoolForm}
              → FormHolds ρ g
              → All (FormHolds ρ) (mapGuard g os)
              → All (FormHolds ρ) os
  guard-sound {os = []}    _  []       = []
  guard-sound {os = _ ∷ _} hg (p ∷ ps) = ∨b-imp p hg ∷ guard-sound hg ps

  snap-eval : ∀ {ρ pre os} → All (AssertHolds ρ) pre → All ObValid (snapObligs pre os) → All (FormHolds ρ) os
  snap-eval {os = []}    _  []       = []
  snap-eval {os = _ ∷ _} ha (e ∷ es) = e _ ha ∷ snap-eval ha es

  mutual
    evalExpr-sound : ∀ {m r ρ e t os}
                   → Agrees m r ρ
                   → transExpr m e ≡ just (t , os)
                   → All (FormHolds ρ) os
                   → evalExpr r e ≡ just (denoteTerm ρ t)
    evalExpr-sound {m} {r} {ρ} {eCol c} ag eq _ with m c | ag c
    ... | just x | agc with eq
    ...   | refl = agc x refl
    evalExpr-sound {e = eLit v} _ refl _ = refl
    evalExpr-sound {m} {r} {ρ} {eUn op e} ag eq obs with transExpr m e in eqE
    ... | just (t , os) with eq
    ...   | refl rewrite evalExpr-sound {e = e} ag eqE obs = refl
    evalExpr-sound {m} {r} {ρ} {eBin op e₁ e₂} ag eq obs
      with transExpr m e₁ in eq₁ | transExpr m e₂ in eq₂
    ... | just (t₁ , o₁) | just (t₂ , o₂) with eq
    ...   | refl with all-++⁻ {xs = o₁} obs
    ...     | ho₁ , rest with all-++⁻ {xs = o₂} rest
    ...       | ho₂ , (hsafe ∷ [])
              rewrite evalExpr-sound {e = e₁} ag eq₁ ho₁
                    | evalExpr-sound {e = e₂} ag eq₂ ho₂
                    | hsafe = refl
    evalExpr-sound {m} {r} {ρ} {eIte c t f} ag eq obs
      with transPred m c in eqC | transExpr m t in eqT | transExpr m f in eqF
    ... | just (fc , oc) | just (tt' , ot) | just (tf , of') with eq
    ...   | refl with all-++⁻ {xs = oc} obs
    ...     | hoc , rest with all-++⁻ {xs = mapGuard fc ot} rest
    ...       | hot , hof rewrite evalPred-sound {p = c} ag eqC hoc with denoteForm ρ fc in eqD
    ...         | true  = evalExpr-sound {e = t} ag eqT (guard-sound eqD hot)
    ...         | false = evalExpr-sound {e = f} ag eqF (guard-sound (cong not eqD) hof)

    evalPred-sound : ∀ {m r ρ p f os}
                   → Agrees m r ρ
                   → transPred m p ≡ just (f , os)
                   → All (FormHolds ρ) os
                   → evalPred r p ≡ just (denoteForm ρ f)
    evalPred-sound {p = pLit b} _ refl _ = refl
    evalPred-sound {m} {r} {ρ} {pNot p} ag eq obs with transPred m p in eqP
    ... | just (f , os) with eq
    ...   | refl rewrite evalPred-sound {p = p} ag eqP obs = refl
    evalPred-sound {m} {r} {ρ} {pAnd p₁ p₂} ag eq obs
      with transPred m p₁ in eq₁ | transPred m p₂ in eq₂
    ... | just (f₁ , o₁) | just (f₂ , o₂) with eq
    ...   | refl with all-++⁻ {xs = o₁} obs
    ...     | ho₁ , ho₂ rewrite evalPred-sound {p = p₁} ag eq₁ ho₁ | evalPred-sound {p = p₂} ag eq₂ ho₂ = refl
    evalPred-sound {m} {r} {ρ} {pOr p₁ p₂} ag eq obs
      with transPred m p₁ in eq₁ | transPred m p₂ in eq₂
    ... | just (f₁ , o₁) | just (f₂ , o₂) with eq
    ...   | refl with all-++⁻ {xs = o₁} obs
    ...     | ho₁ , ho₂ rewrite evalPred-sound {p = p₁} ag eq₁ ho₁ | evalPred-sound {p = p₂} ag eq₂ ho₂ = refl
    evalPred-sound {m} {r} {ρ} {pCmp op e₁ e₂} ag eq obs
      with transExpr m e₁ in eq₁ | transExpr m e₂ in eq₂
    ... | just (t₁ , o₁) | just (t₂ , o₂) with eq
    ...   | refl with all-++⁻ {xs = o₁} obs
    ...     | ho₁ , ho₂ rewrite evalExpr-sound {e = e₁} ag eq₁ ho₁ | evalExpr-sound {e = e₂} ag eq₂ ho₂ = refl

  ----------------------------------------------------------------------
  -- 5. Freshness preservation lemmas

  mutual
    transExpr-fresh : ∀ {n m e t os} → MapFresh n m → transExpr m e ≡ just (t , os) → TermFresh n t
    transExpr-fresh {m = m} {e = eCol c} mf eq with m c in eqM
    ... | just x with eq
    ...   | refl = tfVar (mf c x eqM)
    transExpr-fresh {e = eLit _} _ refl = tfLit
    transExpr-fresh {m = m} {e = eUn _ e} mf eq with transExpr m e in eqE
    ... | just _ with eq
    ...   | refl = tfUn (transExpr-fresh {e = e} mf eqE)
    transExpr-fresh {m = m} {e = eBin _ e₁ e₂} mf eq with transExpr m e₁ in eq₁ | transExpr m e₂ in eq₂
    ... | just _ | just _ with eq
    ...   | refl = tfBin (transExpr-fresh {e = e₁} mf eq₁) (transExpr-fresh {e = e₂} mf eq₂)
    transExpr-fresh {m = m} {e = eIte c t f} mf eq
      with transPred m c in eqC | transExpr m t in eqT | transExpr m f in eqF
    ... | just _ | just _ | just _ with eq
    ...   | refl = tfIte (transPred-fresh {p = c} mf eqC) (transExpr-fresh {e = t} mf eqT) (transExpr-fresh {e = f} mf eqF)

    transPred-fresh : ∀ {n m p f os} → MapFresh n m → transPred m p ≡ just (f , os) → FormFresh n f
    transPred-fresh {p = pLit _} _ refl = ffLit
    transPred-fresh {m = m} {p = pNot p} mf eq with transPred m p in eqP
    ... | just _ with eq
    ...   | refl = ffNot (transPred-fresh {p = p} mf eqP)
    transPred-fresh {m = m} {p = pAnd p₁ p₂} mf eq with transPred m p₁ in eq₁ | transPred m p₂ in eq₂
    ... | just _ | just _ with eq
    ...   | refl = ffAnd (transPred-fresh {p = p₁} mf eq₁) (transPred-fresh {p = p₂} mf eq₂)
    transPred-fresh {m = m} {p = pOr p₁ p₂} mf eq with transPred m p₁ in eq₁ | transPred m p₂ in eq₂
    ... | just _ | just _ with eq
    ...   | refl = ffOr (transPred-fresh {p = p₁} mf eq₁) (transPred-fresh {p = p₂} mf eq₂)
    transPred-fresh {m = m} {p = pCmp _ e₁ e₂} mf eq with transExpr m e₁ in eq₁ | transExpr m e₂ in eq₂
    ... | just _ | just _ with eq
    ...   | refl = ffCmp (transExpr-fresh {e = e₁} mf eq₁) (transExpr-fresh {e = e₂} mf eq₂)

  <-self-suc : ∀ (n : ℕ) → n < suc n
  <-self-suc zero    = z<s
  <-self-suc (suc n) = s<s (<-self-suc n)

  updateColMap-fresh : ∀ {n m} (c : ColName) → MapFresh n m → MapFresh (suc n) (updateColMap c n m)
  updateColMap-fresh {n} c mf c' x eq with c ==ℕ c'
  ... | true  with eq
  ...   | refl = <-self-suc n
  updateColMap-fresh c mf c' x eq | false = <-step (mf c' x eq)

  deleteColMap-fresh : ∀ {n m} (c : ColName) → MapFresh n m → MapFresh n (deleteColMap c m)
  deleteColMap-fresh c mf c' x eq with c ==ℕ c'
  ... | false = mf c' x eq

  renameColMap-fresh : ∀ {n m} (old new : ColName) → MapFresh n m → MapFresh n (renameColMap old new m)
  renameColMap-fresh old new mf c' x eq with new ==ℕ c'
  ... | true  = mf old x eq
  ... | false = deleteColMap-fresh old mf c' x eq

  symExec-wf : ∀ {st p st'} → StateWF st → symExec st p ≡ just st' → StateWF st'
  symExec-wf {p = pId} wf refl = wf
  symExec-wf {st} {p = pFilter p} (mf , af) eq with transPred (SymState.stColMap st) p in eqP
  ... | just _ with eq
  ...   | refl = mf , all-++ af (afBool (transPred-fresh {p = p} mf eqP) ∷ [])
  symExec-wf {st} {p = pDerive c e} (mf , af) eq with transExpr (SymState.stColMap st) e in eqE
  ... | just _ with eq
  ...   | refl =
          updateColMap-fresh c mf
        , all-++ (all-map assertFresh-step af) (afEq (<-self-suc _) (termFresh-step (transExpr-fresh {e = e} mf eqE)) ∷ [])
  symExec-wf {st} {p = pReplace c e} (mf , af) eq with transExpr (SymState.stColMap st) e in eqE
  ... | just _ with eq
  ...   | refl =
          updateColMap-fresh c mf
        , all-++ (all-map assertFresh-step af) (afEq (<-self-suc _) (termFresh-step (transExpr-fresh {e = e} mf eqE)) ∷ [])
  symExec-wf {p = pRename old new} (mf , af) refl = renameColMap-fresh old new mf , af
  symExec-wf {p = pExclude c} (mf , af) refl = deleteColMap-fresh c mf , af
  symExec-wf {p = pSort} wf refl = wf
  symExec-wf {st} {p = pSeq p₁ p₂} wf eq with symExec st p₁ in eq₁
  ... | just st₁ = symExec-wf {st = st₁} {p = p₂} (symExec-wf {st = st} {p = p₁} wf eq₁) eq

  ----------------------------------------------------------------------
  -- 6. Pipeline Symbolic Execution Soundness (Theorem 2)

  agrees-update : ∀ {n m r ρ} (c : ColName) (v : Val)
                → MapFresh n m → Agrees m r ρ
                → Agrees (updateColMap c n m) (updateRow c v r) (updateEnv n v ρ)
  agrees-update {n} {m} {r} {ρ} c v mf ag c' x eq with c ==ℕ c'
  ... | true  with eq
  ...   | refl rewrite updateEnv-hit n v ρ = refl
  agrees-update {n} {m} {r} {ρ} c v mf ag c' x eq | false
    rewrite updateEnv-miss v ρ (mf c' x eq) = ag c' x eq

  agrees-delete : ∀ {m r ρ} (c : ColName) → Agrees m r ρ
                → Agrees (deleteColMap c m) (deleteCol c r) ρ
  agrees-delete c ag c' x eq with c ==ℕ c'
  ... | false = ag c' x eq

  agrees-rename : ∀ {m r ρ} (old new : ColName) → Agrees m r ρ
                → Agrees (renameColMap old new m) (renameCol old new r) ρ
  agrees-rename old new ag c' x eq with new ==ℕ c'
  ... | true  = ag old x eq
  ... | false = agrees-delete old ag c' x eq

  RowResult : SymState → Pipeline → Row → Set
  RowResult st' p r =
      (evalPipeRow p r ≡ just nothing)
    ⊎ Σ Row (λ r' →
        (evalPipeRow p r ≡ just (just r'))
      × Σ Env (λ ρ' → Agrees (SymState.stColMap st') r' ρ' × All (AssertHolds ρ') (SymState.stAsserts st')))

  symExec-obligs-mono : ∀ {a p b} → symExec a p ≡ just b
                      → All ObValid (SymState.stObligs b)
                      → All ObValid (SymState.stObligs a)
  symExec-obligs-mono {p = pId} refl h = h
  symExec-obligs-mono {a} {pFilter p} eq h with transPred (SymState.stColMap a) p
  ... | just _ with eq
  ...   | refl = Σ.fst (all-++⁻ h)
  symExec-obligs-mono {a} {pDerive _ e} eq h with transExpr (SymState.stColMap a) e
  ... | just _ with eq
  ...   | refl = Σ.fst (all-++⁻ h)
  symExec-obligs-mono {a} {pReplace _ e} eq h with transExpr (SymState.stColMap a) e
  ... | just _ with eq
  ...   | refl = Σ.fst (all-++⁻ h)
  symExec-obligs-mono {p = pRename _ _} refl h = h
  symExec-obligs-mono {p = pExclude _} refl h = h
  symExec-obligs-mono {p = pSort} refl h = h
  symExec-obligs-mono {a} {pSeq q₁ q₂} eq h with symExec a q₁ in eq₁
  ... | just mid = symExec-obligs-mono {a = a} {p = q₁} eq₁ (symExec-obligs-mono {a = mid} {p = q₂} eq h)

  -- | Core simulation theorem: every step of @symExec@ soundly over-approximates
  --   @evalPipeRow@ and guarantees absence of runtime errors when all point-in-time
  --   obligations are valid!
  symExec-sound : ∀ {st p st' r ρ}
                → StateWF st
                → symExec st p ≡ just st'
                → Agrees (SymState.stColMap st) r ρ
                → All (AssertHolds ρ) (SymState.stAsserts st)
                → All ObValid (SymState.stObligs st')
                → RowResult st' p r
  symExec-sound {p = pId} {r = r} {ρ = ρ} _ refl ag ha _ =
    inj₂ (r , refl , ρ , ag , ha)
  symExec-sound {st} {pFilter p} {r = r} {ρ = ρ} _ eq ag ha obsValid
    with transPred (SymState.stColMap st) p in eqP
  ... | just (f , os) with eq
  ...   | refl =
        let hos : All (FormHolds ρ) os
            hos = snap-eval ha (Σ.snd (all-++⁻ {xs = SymState.stObligs st} obsValid))
        in helper (evalPred-sound {p = p} ag eqP hos)
    where
      helper : evalPred r p ≡ just (denoteForm ρ f)
             → RowResult (mkSymState (SymState.stColMap st)
                                     (SymState.stAsserts st ++ (aBool f ∷ []))
                                     (SymState.stObligs st ++ snapObligs (SymState.stAsserts st) os)
                                     (SymState.stFresh st))
                         (pFilter p) r
      helper ev with denoteForm ρ f in eqD
      ... | true  rewrite ev = inj₂ (r , refl , ρ , ag , all-++ ha (eqD ∷ []))
      ... | false rewrite ev = inj₁ refl
  symExec-sound {st} {pDerive c e} {r = r} {ρ = ρ} (mf , af) eq ag ha obsValid
    with transExpr (SymState.stColMap st) e in eqE
  ... | just (t , os) with eq
  ...   | refl rewrite evalExpr-sound {e = e} ag eqE (snap-eval ha (Σ.snd (all-++⁻ {xs = SymState.stObligs st} obsValid))) =
        let v   = denoteTerm ρ t
            n   = SymState.stFresh st
            ρ'  = updateEnv n v ρ
            ft  = transExpr-fresh {e = e} mf eqE
            heq : ρ' n ≡ denoteTerm ρ' t
            heq = trans (updateEnv-hit n v ρ) (sym (denoteTerm-frame v ρ ft))
        in inj₂ (updateRow c v r
               , refl
               , ρ' , agrees-update c v mf ag , all-++ (frameAll v ρ af ha) (heq ∷ []))
  symExec-sound {st} {pReplace c e} {r = r} {ρ = ρ} (mf , af) eq ag ha obsValid
    with transExpr (SymState.stColMap st) e in eqE
  ... | just (t , os) with eq
  ...   | refl rewrite evalExpr-sound {e = e} ag eqE (snap-eval ha (Σ.snd (all-++⁻ {xs = SymState.stObligs st} obsValid))) =
        let v   = denoteTerm ρ t
            n   = SymState.stFresh st
            ρ'  = updateEnv n v ρ
            ft  = transExpr-fresh {e = e} mf eqE
            heq : ρ' n ≡ denoteTerm ρ' t
            heq = trans (updateEnv-hit n v ρ) (sym (denoteTerm-frame v ρ ft))
        in inj₂ (updateRow c v r
               , refl
               , ρ' , agrees-update c v mf ag , all-++ (frameAll v ρ af ha) (heq ∷ []))
  symExec-sound {p = pRename old new} {r = r} {ρ = ρ} _ refl ag ha _ =
    inj₂ (renameCol old new r , refl , ρ , agrees-rename old new ag , ha)
  symExec-sound {p = pExclude c} {r = r} {ρ = ρ} _ refl ag ha _ =
    inj₂ (deleteCol c r , refl , ρ , agrees-delete c ag , ha)
  symExec-sound {p = pSort} {r = r} {ρ = ρ} _ refl ag ha _ =
    inj₂ (r , refl , ρ , ag , ha)
  symExec-sound {st} {pSeq p₁ p₂} {r = r} {ρ = ρ} wf eq ag ha obsValid
    with symExec st p₁ in eq₁
  ... | just st₁ with symExec-sound {p = p₁} wf eq₁ ag ha (symExec-obligs-mono {a = st₁} {p = p₂} eq obsValid)
  ...   | inj₁ filtered rewrite filtered = inj₁ refl
  ...   | inj₂ (r₁ , ev₁ , ρ₁ , ag₁ , ha₁) rewrite ev₁ =
          symExec-sound {p = p₂} (symExec-wf {st = st} {p = p₁} wf eq₁) eq ag₁ ha₁ obsValid

  ----------------------------------------------------------------------
  -- 7. Main End-to-End Soundness Theorem (Theorem 3)

  -- | Target schema check: every required column is mapped in @st'@, and
  --   every target predicate translates cleanly and is entailed by @st'@!
  record TargetChecked (st' : SymState) (S-out : Schema) : Set where
    field
      colsMapped  : All (λ c → Σ SsaVar (λ x → SymState.stColMap st' c ≡ just x)) (Schema.sCols S-out)
      predsProven : All (λ p → Σ BoolForm (λ f → Σ (List BoolForm) (λ os →
                          (transPred (SymState.stColMap st') p ≡ just (f , os))
                        × All (Entails (SymState.stAsserts st')) os
                        × Entails (SymState.stAsserts st') f)))
                        (Schema.sPreds S-out)

  -- | Initial state witness for an input schema (what @freeze @S-in@ establishes).
  record InitWitness (S-in : Schema) (st₀ : SymState) : Set where
    field
      initWF    : StateWF st₀
      initSound : ∀ (r : Row) → Satisfies r S-in
                → Σ Env (λ ρ → Agrees (SymState.stColMap st₀) r ρ × All (AssertHolds ρ) (SymState.stAsserts st₀))

  -- | Complete fail-closed verification judgment @Verify S-in p S-out@.
  record Verify (S-in : Schema) (p : Pipeline) (S-out : Schema) : Set where
    field
      st₀     : SymState
      initW   : InitWitness S-in st₀
      st'     : SymState
      execOk  : symExec st₀ p ≡ just st'
      sideOk  : All ObValid (SymState.stObligs st')
      outOk   : TargetChecked st' S-out

  -- | Helper: if row @r'@ agrees with @ρ'@ satisfying @st'@ and @TargetChecked st' S-out@,
  --   then @Satisfies r' S-out@.
  target-sound : ∀ {st' S-out r' ρ'}
               → Agrees (SymState.stColMap st') r' ρ'
               → All (AssertHolds ρ') (SymState.stAsserts st')
               → TargetChecked st' S-out
               → Satisfies r' S-out
  target-sound {r' = r'} {ρ' = ρ'} ag ha tc =
      all-map (λ { (x , eqM) → ρ' x , ag _ x eqM }) (TargetChecked.colsMapped tc)
    , all-map (λ {p} → λ { (f , os , eqP , entOs , entF) →
                   trans (evalPred-sound {p = p} ag eqP (all-map (λ e → e ρ' ha) entOs))
                         (cong just (entF ρ' ha)) })
              (TargetChecked.predsProven tc)

  -- | MAIN THEOREM: Soundness of @dataframe-verify@.
  --
  --   If @Verify S-in p S-out@ holds, then for EVERY table @T@ whose rows
  --   satisfy @S-in@, executing @p@ on @T@ succeeds without any runtime error
  --   (@evalPipeTable p T ≡ just T'@) AND every output row satisfies @S-out@!
  verifier-soundness : ∀ {S-in p S-out}
                     → Verify S-in p S-out
                     → ∀ (tbl : Table)
                     → All (λ r → Satisfies r S-in) tbl
                     → Σ Table (λ tbl' → (evalPipeTable p tbl ≡ just tbl') × All (λ r' → Satisfies r' S-out) tbl')
  verifier-soundness _ [] [] = [] , refl , []
  verifier-soundness {p = p} v (r ∷ rs) (satR ∷ satRs)
    with InitWitness.initSound (Verify.initW v) r satR
  ... | ρ , ag , ha
    with symExec-sound {p = p} (InitWitness.initWF (Verify.initW v)) (Verify.execOk v) ag ha (Verify.sideOk v)
       | verifier-soundness v rs satRs
  ...   | inj₁ filt | (rs' , eqTail , satTail)
          rewrite filt | eqTail = rs' , refl , satTail
  ...   | inj₂ (r' , evR , ρ' , ag' , ha') | (rs' , eqTail , satTail)
          rewrite evR | eqTail = r' ∷ rs' , refl , target-sound ag' ha' (Verify.outOk v) ∷ satTail
