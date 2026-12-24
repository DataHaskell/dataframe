{-# OPTIONS --safe --without-K #-}

-- | Formal relational table-level soundness proofs for @dataframe-verify@:
--   1. 2-Row Self-Composition Injectivity for Uniqueness (@derive-injective-unique@)
--   2. Cross-Partition Disjointness for Append Uniqueness (@append-disjoint-unique@)
--   3. Left Join No-Fan-Out & Uniqueness Preservation (@leftJoin-no-fanout@,
--      @leftJoin-preserves-unique@, @leftJoin-compound-unique@)
--   4. GroupBy Key Uniqueness & Witness/Convex-Envelope Bounds (@groupKeys-unique@,
--      @groupAgg-envelope-sound@)
--
--   Zero external dependencies, zero postulates, zero holes, @--safe --without-K@.
module Verify.Relational where

open import Verify.Core

------------------------------------------------------------------------
-- 1. Pairwise uniqueness (2-safety hyperproperty)

-- | Every pair of distinct positions in @xs@ satisfies @eq x y ≡ false@.
data UniqueBy {A : Set} (eq : A → A → Bool) : List A → Set where
  uNil  : UniqueBy eq []
  uCons : ∀ {x xs} → All (λ y → eq x y ≡ false) xs → UniqueBy eq xs → UniqueBy eq (x ∷ xs)

uniqueBy-filter : ∀ {A : Set} {eq : A → A → Bool} (p : A → Bool) {xs : List A}
                → UniqueBy eq xs → UniqueBy eq (filterList p xs)
uniqueBy-filter _ uNil = uNil
uniqueBy-filter p (uCons {x} h u) with p x
... | true  = uCons (all-filter p h) (uniqueBy-filter p u)
... | false = uniqueBy-filter p u

------------------------------------------------------------------------
-- 2. Theorem: 2-Row Self-Composition Injectivity (@derive-injective-unique@)

derive-injective-unique
  : ∀ {A B : Set} {P : A → Set} {eqA : A → A → Bool} {eqB : B → B → Bool}
      (f : A → B)
  → (∀ {x y} → P x → P y → eqA x y ≡ false → eqB (f x) (f y) ≡ false)
  → ∀ {xs : List A}
  → All P xs
  → UniqueBy eqA xs
  → UniqueBy eqB (mapList f xs)
derive-injective-unique _ _ [] uNil = uNil
derive-injective-unique {P = P} {eqA = eqA} {eqB = eqB} f inj (px ∷ pxs) (uCons neq uxs) =
  uCons (go px pxs neq) (derive-injective-unique f inj pxs uxs)
  where
    go : ∀ {x ys} → P x → All P ys → All (λ y → eqA x y ≡ false) ys
       → All (λ b → eqB (f x) b ≡ false) (mapList f ys)
    go _ []        []        = []
    go p (py ∷ ps) (n ∷ ns)  = inj p py n ∷ go p ps ns

------------------------------------------------------------------------
-- 3. Theorem: Shard-Disjoint Append Uniqueness (@append-disjoint-unique@)

append-disjoint-unique
  : ∀ {A : Set} {P₁ P₂ : A → Set} {eq : A → A → Bool}
  → (∀ {x y} → P₁ x → P₂ y → eq x y ≡ false)
  → ∀ {xs ys : List A}
  → All P₁ xs → All P₂ ys
  → UniqueBy eq xs → UniqueBy eq ys
  → UniqueBy eq (xs ++ ys)
append-disjoint-unique _    []         _   uNil          uy = uy
append-disjoint-unique disj (px ∷ pxs) pys (uCons hx ux) uy =
  uCons (all-++ hx (all-map (λ py → disj px py) pys))
        (append-disjoint-unique disj pxs pys ux uy)

------------------------------------------------------------------------
-- 4. Left Join: No-Fan-Out, Key Preservation, and Compound Uniqueness

leftJoinRow : ∀ {L R : Set} → (L → R → Bool) → L → List R → List (L × Maybe R)
leftJoinRow matchK l ys with filterList (matchK l) ys
... | []     = (l , nothing) ∷ []
... | r ∷ rs = mapList (λ y → (l , just y)) (r ∷ rs)

leftJoinTable : ∀ {L R : Set} → (L → R → Bool) → List L → List R → List (L × Maybe R)
leftJoinTable _      []       _  = []
leftJoinTable matchK (l ∷ ls) ys = leftJoinRow matchK l ys ++ leftJoinTable matchK ls ys

-- | If @ys@ is unique on @eqR@ and matching the same left row @l@ implies @eqR r₁ r₂ ≡ true@,
--   then @filterList (matchK l) ys@ has at most one element (empty or singleton).
filter-atMostOne
  : ∀ {L R : Set} {matchK : L → R → Bool} {eqR : R → R → Bool}
  → (∀ l r₁ r₂ → matchK l r₁ ≡ true → matchK l r₂ ≡ true → eqR r₁ r₂ ≡ true)
  → ∀ (l : L) {ys : List R}
  → UniqueBy eqR ys
  → (filterList (matchK l) ys ≡ []) ⊎ Σ R (λ r → filterList (matchK l) ys ≡ r ∷ [])
filter-atMostOne _   _ uNil = inj₁ refl
filter-atMostOne {matchK = matchK} {eqR = eqR} imp l {y ∷ ys} (uCons hy uy) with matchK l y in eqy
... | false = filter-atMostOne imp l uy
... | true  = inj₂ (y , cong (y ∷_) (emptyRest hy))
  where
    emptyRest : ∀ {zs} → All (λ z → eqR y z ≡ false) zs → filterList (matchK l) zs ≡ []
    emptyRest [] = refl
    emptyRest {z ∷ zs} (hz ∷ hzs) with matchK l z in eqz
    ... | false = emptyRest hzs
    ... | true  with trans (sym (imp l y z eqy eqz)) hz
    ...   | ()

-- | NO-FAN-OUT THEOREM: when the right join key is strictly unique, every left row
--   produces exactly one output row, so @length (leftJoinTable matchK ls ys) ≡ length ls@.
leftJoin-no-fanout
  : ∀ {L R : Set} {matchK : L → R → Bool} {eqR : R → R → Bool}
  → (∀ l r₁ r₂ → matchK l r₁ ≡ true → matchK l r₂ ≡ true → eqR r₁ r₂ ≡ true)
  → ∀ (ls : List L) {ys : List R}
  → UniqueBy eqR ys
  → length (leftJoinTable matchK ls ys) ≡ length ls
leftJoin-no-fanout _   []       _  = refl
leftJoin-no-fanout imp (l ∷ ls) {ys} uy with filter-atMostOne imp l uy
... | inj₁ eqEmpty rewrite eqEmpty = cong suc (leftJoin-no-fanout imp ls uy)
... | inj₂ (r , eqOne) rewrite eqOne = cong suc (leftJoin-no-fanout imp ls uy)

-- | Left-side uniqueness preservation under no-fan-out leftJoin.
leftJoin-preserves-unique
  : ∀ {L R : Set} {matchK : L → R → Bool} {eqL : L → L → Bool} {eqR : R → R → Bool}
  → (∀ l r₁ r₂ → matchK l r₁ ≡ true → matchK l r₂ ≡ true → eqR r₁ r₂ ≡ true)
  → ∀ {ls : List L} {ys : List R}
  → UniqueBy eqL ls → UniqueBy eqR ys
  → UniqueBy (λ a b → eqL (Σ.fst a) (Σ.fst b)) (leftJoinTable matchK ls ys)
leftJoin-preserves-unique _   uNil          _  = uNil
leftJoin-preserves-unique {L = L} {matchK = matchK} {eqL = eqL} imp {l ∷ ls} {ys} (uCons hl ul) uy
  with filter-atMostOne imp l uy
... | inj₁ eqEmpty rewrite eqEmpty =
      uCons (all-leftJoin hl) (leftJoin-preserves-unique imp ul uy)
  where
    all-row : ∀ {l' : L} → eqL l l' ≡ false
            → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinRow matchK l' ys)
    all-row {l'} eq with filterList (matchK l') ys
    ... | []     = eq ∷ []
    ... | r ∷ rs = eq ∷ all-mapList (λ y → (l' , just y)) (constAll eq rs)
      where
        constAll : ∀ {A : Set} {P : Set} → P → (xs : List A) → All (λ _ → P) xs
        constAll _ []       = []
        constAll p (_ ∷ xs) = p ∷ constAll p xs
    all-leftJoin : ∀ {zs} → All (λ l' → eqL l l' ≡ false) zs
                 → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinTable matchK zs ys)
    all-leftJoin []       = []
    all-leftJoin (h ∷ hs) = all-++ (all-row h) (all-leftJoin hs)
... | inj₂ (r , eqOne) rewrite eqOne =
      uCons (all-leftJoin hl) (leftJoin-preserves-unique imp ul uy)
  where
    all-row : ∀ {l' : L} → eqL l l' ≡ false
            → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinRow matchK l' ys)
    all-row {l'} eq with filterList (matchK l') ys
    ... | []     = eq ∷ []
    ... | r' ∷ rs = eq ∷ all-mapList (λ y → (l' , just y)) (constAll eq rs)
      where
        constAll : ∀ {A : Set} {P : Set} → P → (xs : List A) → All (λ _ → P) xs
        constAll _ []       = []
        constAll p (_ ∷ xs) = p ∷ constAll p xs
    all-leftJoin : ∀ {zs} → All (λ l' → eqL l l' ≡ false) zs
                 → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinTable matchK zs ys)
    all-leftJoin []       = []
    all-leftJoin (h ∷ hs) = all-++ (all-row h) (all-leftJoin hs)

-- | Compound key equality on @L × Maybe R@.
maybeEq : ∀ {A : Set} → (A → A → Bool) → Maybe A → Maybe A → Bool
maybeEq _  nothing  nothing  = true
maybeEq eq (just a) (just b) = eq a b
maybeEq _  _        _        = false

pairEq : ∀ {L R : Set} → (L → L → Bool) → (R → R → Bool)
       → (L × Maybe R) → (L × Maybe R) → Bool
pairEq eqL eqR (l₁ , mr₁) (l₂ , mr₂) = eqL l₁ l₂ ∧b maybeEq eqR mr₁ mr₂

-- | COMPOUND UNIQUENESS THEOREM (holds even under 1:N fan-out without right-key uniqueness!):
--   if @ls@ is unique on @eqL@ and @ys@ is unique on @eqR@, then @leftJoinTable@ is unique
--   on @(eqL, eqR)@.
leftJoin-compound-unique
  : ∀ {L R : Set} {matchK : L → R → Bool} {eqL : L → L → Bool} {eqR : R → R → Bool}
  → ∀ {ls : List L} {ys : List R}
  → UniqueBy eqL ls → UniqueBy eqR ys
  → UniqueBy (pairEq eqL eqR) (leftJoinTable matchK ls ys)
leftJoin-compound-unique uNil _ = uNil
leftJoin-compound-unique {L = L} {R = R} {matchK = matchK} {eqL = eqL} {eqR = eqR} {l ∷ ls} {ys} (uCons hl ul) uy =
  append-disjoint-unique
    {P₁ = λ a → Σ.fst a ≡ l}
    {P₂ = λ b → eqL l (Σ.fst b) ≡ false}
    {eq = pairEq eqL eqR}
    (λ {a} {b} → disjLR {a} {b})
    (rowAllL l ys)
    (restAllNotL hl)
    (rowUnique l uy)
    (leftJoin-compound-unique ul uy)
  where
    constAll : ∀ {A : Set} {P : Set} → P → (xs : List A) → All (λ _ → P) xs
    constAll _ []       = []
    constAll p (_ ∷ xs) = p ∷ constAll p xs

    disjLR : ∀ {a b} → Σ.fst a ≡ l → eqL l (Σ.fst b) ≡ false → pairEq eqL eqR a b ≡ false
    disjLR {l' , mr₁} {l₂ , mr₂} refl eq rewrite eq = refl

    rowAllL : ∀ (x : L) (zs : List R) → All (λ a → Σ.fst a ≡ x) (leftJoinRow matchK x zs)
    rowAllL x zs with filterList (matchK x) zs
    ... | []     = refl ∷ []
    ... | r ∷ rs = refl ∷ all-mapList (λ y → (x , just y)) (constAll refl rs)

    allRowNotL : ∀ {l' : L} → eqL l l' ≡ false
               → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinRow matchK l' ys)
    allRowNotL {l'} eq with filterList (matchK l') ys
    ... | []     = eq ∷ []
    ... | r ∷ rs = eq ∷ all-mapList (λ y → (l' , just y)) (constAll eq rs)

    restAllNotL : ∀ {zs} → All (λ l' → eqL l l' ≡ false) zs
                → All (λ b → eqL l (Σ.fst b) ≡ false) (leftJoinTable matchK zs ys)
    restAllNotL []       = []
    restAllNotL (h ∷ hs) = all-++ (allRowNotL h) (restAllNotL hs)

    pairRightFalse : ∀ (x : L) {r₁ r₂ : R} → eqR r₁ r₂ ≡ false
                   → pairEq eqL eqR (x , just r₁) (x , just r₂) ≡ false
    pairRightFalse x eq with eqL x x
    ... | false = refl
    ... | true  = eq

    uniqueMapJust : ∀ (x : L) {zs : List R} → UniqueBy eqR zs
                  → UniqueBy (pairEq eqL eqR) (mapList (λ y → (x , just y)) zs)
    uniqueMapJust _ uNil = uNil
    uniqueMapJust x (uCons h u) =
      uCons (all-mapList (λ y → (x , just y)) (all-map (pairRightFalse x) h))
            (uniqueMapJust x u)

    rowUnique : ∀ (x : L) {zs} → UniqueBy eqR zs → UniqueBy (pairEq eqL eqR) (leftJoinRow matchK x zs)
    rowUnique x {zs} uz with filterList (matchK x) zs | uniqueBy-filter (matchK x) uz
    ... | []     | _  = uCons [] uNil
    ... | r ∷ rs | ur = uniqueMapJust x ur

------------------------------------------------------------------------
-- 5. GroupBy Key Uniqueness & Witness / Convex-Envelope Bounds

-- | Deduplicate keys (models the output key list of @groupBy@).
nubBy : ∀ {A : Set} → (A → A → Bool) → List A → List A
nubBy _  []       = []
nubBy eq (x ∷ xs) = x ∷ filterList (λ y → not (eq x y)) (nubBy eq xs)

-- | Every output key of @groupBy@ is pairwise distinct (@UniqueBy eq@).
groupKeys-unique : ∀ {A : Set} (eq : A → A → Bool) (xs : List A) → UniqueBy eq (nubBy eq xs)
groupKeys-unique _  []       = uNil
groupKeys-unique eq (x ∷ xs) =
  uCons (all-map not-true (all-filter-pred (λ y → not (eq x y)) (nubBy eq xs)))
        (uniqueBy-filter (λ y → not (eq x y)) (groupKeys-unique eq xs))

-- | Non-empty group min, max, and sum over ℕ.
_≤b_ : ℕ → ℕ → Bool
zero  ≤b _     = true
suc _ ≤b zero  = false
suc m ≤b suc n = m ≤b n

≤b-sound : ∀ {m n} → (m ≤b n) ≡ true → m ≤ n
≤b-sound {zero}  {_}     refl = z≤n
≤b-sound {suc _} {suc _} p    = s≤s (≤b-sound p)

≤b-false : ∀ {m n} → (m ≤b n) ≡ false → n ≤ m
≤b-false {suc _} {zero}  refl = z≤n
≤b-false {suc _} {suc _} p    = s≤s (≤b-false p)

minℕ : ℕ → ℕ → ℕ
minℕ a b with a ≤b b
... | true  = a
... | false = b

maxℕ : ℕ → ℕ → ℕ
maxℕ a b with a ≤b b
... | true  = b
... | false = a

minℕ-≤-l : ∀ a b → minℕ a b ≤ a
minℕ-≤-l a b with a ≤b b in eq
... | true  = ≤-refl a
... | false = ≤b-false eq

minℕ-≤-r : ∀ a b → minℕ a b ≤ b
minℕ-≤-r a b with a ≤b b in eq
... | true  = ≤b-sound eq
... | false = ≤-refl b

≤-maxℕ-l : ∀ a b → a ≤ maxℕ a b
≤-maxℕ-l a b with a ≤b b in eq
... | true  = ≤b-sound eq
... | false = ≤-refl a

≤-maxℕ-r : ∀ a b → b ≤ maxℕ a b
≤-maxℕ-r a b with a ≤b b in eq
... | true  = ≤-refl b
... | false = ≤b-false eq

minList : ℕ → List ℕ → ℕ
minList x []       = x
minList x (y ∷ ys) = minℕ x (minList y ys)

maxList : ℕ → List ℕ → ℕ
maxList x []       = x
maxList x (y ∷ ys) = maxℕ x (maxList y ys)

sumList : List ℕ → ℕ
sumList []       = zero
sumList (x ∷ xs) = x + sumList xs

*-mono-r : ∀ (k : ℕ) {a b : ℕ} → a ≤ b → (k * a) ≤ (k * b)
*-mono-r zero    _ = z≤n
*-mono-r (suc k) p = +-mono-≤ p (*-mono-r k p)

-- | WITNESS & CONVEX-ENVELOPE THEOREM for non-empty groups:
--   1. @minList x xs@ and @maxList x xs@ both satisfy every row invariant @P@!
--   2. @minList x xs ≤ maxList x xs@
--   3. @length (x ∷ xs) * minList x xs ≤ sumList (x ∷ xs) ≤ length (x ∷ xs) * maxList x xs@.
groupAgg-envelope-sound
  : ∀ {P : ℕ → Set} (x : ℕ) (xs : List ℕ)
  → All P (x ∷ xs)
  →   P (minList x xs)
    × P (maxList x xs)
    × (minList x xs ≤ maxList x xs)
    × (length (x ∷ xs) * minList x xs ≤ sumList (x ∷ xs))
    × (sumList (x ∷ xs) ≤ length (x ∷ xs) * maxList x xs)
groupAgg-envelope-sound x [] (px ∷ []) =
  px , px , ≤-refl x , +-zero-l x , +-zero-r x
  where
    +-zero-l : ∀ n → (n + zero) ≤ (n + zero)
    +-zero-l n = ≤-refl (n + zero)
    +-zero-r : ∀ n → (n + zero) ≤ (n + zero)
    +-zero-r n = ≤-refl (n + zero)
groupAgg-envelope-sound {P} x (y ∷ ys) (px ∷ pys)
  with groupAgg-envelope-sound {P} y ys pys
... | pMin , pMax , min≤max , loSum , hiSum =
      minP , maxP , ≤-trans (minℕ-≤-r x _) (≤-trans min≤max (≤-maxℕ-r x _)) , loTotal , hiTotal
  where
    m = minList y ys
    M = maxList y ys
    minP : P (minℕ x m)
    minP with x ≤b m
    ... | true  = px
    ... | false = pMin
    maxP : P (maxℕ x M)
    maxP with x ≤b M
    ... | true  = pMax
    ... | false = px
    loTotal : (minℕ x m + length (y ∷ ys) * minℕ x m) ≤ (x + sumList (y ∷ ys))
    loTotal = +-mono-≤ (minℕ-≤-l x m) (≤-trans (*-mono-r (length (y ∷ ys)) (minℕ-≤-r x m)) loSum)
    hiTotal : (x + sumList (y ∷ ys)) ≤ (maxℕ x M + length (y ∷ ys) * maxℕ x M)
    hiTotal = +-mono-≤ (≤-maxℕ-l x M) (≤-trans hiSum (*-mono-r (length (y ∷ ys)) (≤-maxℕ-r x M)))
