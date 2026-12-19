{-# OPTIONS --safe --without-K #-}

-- | Minimal, zero-dependency core logic and data structures for the
--   dataframe-verify soundness formalization.
module Verify.Core where

data ⊥ : Set where

⊥-elim : ∀ {A : Set} → ⊥ → A
⊥-elim ()

record ⊤ : Set where
  constructor tt

data Bool : Set where
  true  : Bool
  false : Bool

not : Bool → Bool
not true  = false
not false = true

_∧b_ : Bool → Bool → Bool
true  ∧b b = b
false ∧b _ = false

_∨b_ : Bool → Bool → Bool
true  ∨b _ = true
false ∨b b = b

data ℕ : Set where
  zero : ℕ
  suc  : ℕ → ℕ

{-# BUILTIN NATURAL ℕ #-}

_==ℕ_ : ℕ → ℕ → Bool
zero  ==ℕ zero  = true
suc m ==ℕ suc n = m ==ℕ n
_     ==ℕ _     = false

data Maybe (A : Set) : Set where
  nothing : Maybe A
  just    : A → Maybe A

data List (A : Set) : Set where
  []  : List A
  _∷_ : A → List A → List A

infixr 5 _∷_

_++_ : ∀ {A : Set} → List A → List A → List A
[]       ++ ys = ys
(x ∷ xs) ++ ys = x ∷ (xs ++ ys)

infixr 5 _++_

data _≡_ {A : Set} (x : A) : A → Set where
  refl : x ≡ x

infix 4 _≡_

sym : ∀ {A : Set} {x y : A} → x ≡ y → y ≡ x
sym refl = refl

trans : ∀ {A : Set} {x y z : A} → x ≡ y → y ≡ z → x ≡ z
trans refl q = q

cong : ∀ {A B : Set} (f : A → B) {x y : A} → x ≡ y → f x ≡ f y
cong f refl = refl

subst : ∀ {A : Set} (P : A → Set) {x y : A} → x ≡ y → P x → P y
subst P refl px = px

record Σ (A : Set) (B : A → Set) : Set where
  constructor _,_
  field
    fst : A
    snd : B fst

infixr 4 _,_

_×_ : Set → Set → Set
A × B = Σ A (λ _ → B)

infixr 2 _×_

data _⊎_ (A B : Set) : Set where
  inj₁ : A → A ⊎ B
  inj₂ : B → A ⊎ B

infixr 1 _⊎_

-- | Universal quantifier over a list.
data All {A : Set} (P : A → Set) : List A → Set where
  []  : All P []
  _∷_ : ∀ {x xs} → P x → All P xs → All P (x ∷ xs)

all-++ : ∀ {A : Set} {P : A → Set} {xs ys : List A}
       → All P xs → All P ys → All P (xs ++ ys)
all-++ []       pys = pys
all-++ (px ∷ pxs) pys = px ∷ all-++ pxs pys

all-++⁻ : ∀ {A : Set} {P : A → Set} {xs ys : List A}
        → All P (xs ++ ys) → All P xs × All P ys
all-++⁻ {xs = []}     p         = [] , p
all-++⁻ {xs = _ ∷ _}  (px ∷ p)  with all-++⁻ p
... | pxs , pys = (px ∷ pxs) , pys

-- | Lift a predicate on ℕ equality from Bool to propositional equality.
==ℕ-refl : ∀ (n : ℕ) → (n ==ℕ n) ≡ true
==ℕ-refl zero    = refl
==ℕ-refl (suc n) = ==ℕ-refl n

==ℕ-sound : ∀ {m n : ℕ} → (m ==ℕ n) ≡ true → m ≡ n
==ℕ-sound {zero}  {zero}  refl = refl
==ℕ-sound {suc m} {suc n} eq   = cong suc (==ℕ-sound eq)

==ℕ-complete : ∀ {m n : ℕ} → m ≡ n → (m ==ℕ n) ≡ true
==ℕ-complete {m} refl = ==ℕ-refl m

-- | Case split on Bool with equality witness.
inspectBool : ∀ (b : Bool) → (b ≡ true) ⊎ (b ≡ false)
inspectBool true  = inj₁ refl
inspectBool false = inj₂ refl

-- | Strict ordering on ℕ (for SSA variable freshness).
data _<_ : ℕ → ℕ → Set where
  z<s : ∀ {n} → zero < suc n
  s<s : ∀ {m n} → m < n → suc m < suc n

infix 4 _<_

<-step : ∀ {m n} → m < n → m < suc n
<-step z<s     = z<s
<-step (s<s p) = s<s (<-step p)

<-neq : ∀ {m n} → m < n → (n ==ℕ m) ≡ false
<-neq z<s     = refl
<-neq (s<s p) = <-neq p

<-trans : ∀ {a b c} → a < b → b < c → a < c
<-trans z<s     (s<s _) = z<s
<-trans (s<s p) (s<s q) = s<s (<-trans p q)

-- | Bool lemmas for propositional reasoning.
∧b-true : ∀ {a b} → (a ∧b b) ≡ true → (a ≡ true) × (b ≡ true)
∧b-true {true}  {true}  refl = refl , refl
∧b-true {true}  {false} ()
∧b-true {false} {_}     ()

∨b-imp : ∀ {a b} → (not a ∨b b) ≡ true → a ≡ true → b ≡ true
∨b-imp {true}  {true}  refl refl = refl
∨b-imp {true}  {false} ()   refl
∨b-imp {false} {_}     _    ()

not-true : ∀ {a} → not a ≡ true → a ≡ false
not-true {false} refl = refl
not-true {true}  ()

all-map : ∀ {A : Set} {P Q : A → Set} {xs : List A}
        → (∀ {x} → P x → Q x) → All P xs → All Q xs
all-map _ []       = []
all-map f (p ∷ ps) = f p ∷ all-map f ps

