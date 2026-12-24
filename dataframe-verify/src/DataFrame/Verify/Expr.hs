{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}

-- | SQL/DataFrame 'TExpr' combinators verified by @DataFrame.Verify.Plugin@.
module DataFrame.Verify.Expr (
    -- * Ranges & set membership
    between,
    strictBetween,
    inSet,
    notInSet,
    pairInSet,
    allDistinct,

    -- * Regex, SQL LIKE & text predicates
    (=~),
    (!~),
    like,
    notLike,
    startsWith,
    endsWith,
    isLower,
    isUpper,
    isAlphaText,

    -- * Logical & probabilistic helpers
    (.=>.),
    mostly,
) where

import qualified Data.Text as T

import DataFrame.Internal.Column (Columnable)
import DataFrame.Typed.Expr (
    (.&&.),
    (./=.),
    (.<.),
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
    (.||.),
 )
import qualified DataFrame.Typed.Expr as TE
import qualified DataFrame.Typed.Expr.Extra as TEX
import DataFrame.Typed.Types (TExpr)
import DataFrame.Verify.Regex (escapeRegexLit, likeToRegex)

infix 4 `between`
        , `strictBetween`
        , `inSet`
        , `notInSet`
        , `like`
        , `notLike`
        , =~
        , !~
infixr 1 .=>.

-- | SQL @x BETWEEN lo AND hi@ (inclusive) for row columns and aggregates.
between ::
    (Columnable a, Ord a) =>
    TExpr cols a -> (TExpr cols a, TExpr cols a) -> TExpr cols Bool
between x (lo, hi) = (x .>=. lo) .&&. (x .<=. hi)
{-# INLINEABLE between #-}

-- | Exclusive range check: @lo < x && x < hi@.
strictBetween ::
    (Columnable a, Ord a) =>
    TExpr cols a -> (TExpr cols a, TExpr cols a) -> TExpr cols Bool
strictBetween x (lo, hi) = (x .>. lo) .&&. (x .<. hi)
{-# INLINEABLE strictBetween #-}

-- | SQL @x IN (v1, v2, ...)@ for row columns and aggregates.
inSet :: (Columnable a, Eq a) => TExpr cols a -> [a] -> TExpr cols Bool
inSet _ [] = TE.lit False
inSet x (v : vs) = foldl (\acc u -> acc .||. (x .==. TE.lit u)) (x .==. TE.lit v) vs
{-# INLINEABLE inSet #-}

-- | SQL @x NOT IN (v1, v2, ...)@.
notInSet :: (Columnable a, Eq a) => TExpr cols a -> [a] -> TExpr cols Bool
notInSet x vs = TE.not (inSet x vs)
{-# INLINEABLE notInSet #-}

-- | Pairwise set membership: @(a, b) IN ((x1, y1), ...)@.
pairInSet ::
    (Columnable a, Eq a, Columnable b, Eq b) =>
    (TExpr cols a, TExpr cols b) -> [(a, b)] -> TExpr cols Bool
pairInSet _ [] = TE.lit False
pairInSet (a, b) ((x, y) : rest) =
    foldl
        (\acc (u, v) -> acc .||. ((a .==. TE.lit u) .&&. (b .==. TE.lit v)))
        ((a .==. TE.lit x) .&&. (b .==. TE.lit y))
        rest
{-# INLINEABLE pairInSet #-}

-- | All given expressions are pairwise distinct within the same row.
allDistinct :: (Columnable a, Eq a) => [TExpr cols a] -> TExpr cols Bool
allDistinct xs = case pairs xs of
    [] -> TE.lit True
    (p : ps) -> foldl (.&&.) p ps
  where
    pairs [] = []
    pairs (y : ys) = map (y ./=.) ys ++ pairs ys
{-# INLINEABLE allDistinct #-}

-- | Regex match operator (Postgres/POSIX style): @#sku =~ "^SKU-[0-9]{4}$"@.
(=~) :: TExpr cols T.Text -> T.Text -> TExpr cols Bool
e =~ pat = TEX.isJust (TEX.match pat e)
{-# INLINEABLE (=~) #-}

-- | Negated regex match operator.
(!~) :: TExpr cols T.Text -> T.Text -> TExpr cols Bool
e !~ pat = TE.not (e =~ pat)
{-# INLINEABLE (!~) #-}

-- | SQL @LIKE@ match (@%@ = any chars, @_@ = one char, @\\@ = escape).
like :: TExpr cols T.Text -> T.Text -> TExpr cols Bool
e `like` pat = e =~ likeToRegex pat
{-# INLINEABLE like #-}

-- | SQL @NOT LIKE@ pattern match.
notLike :: TExpr cols T.Text -> T.Text -> TExpr cols Bool
e `notLike` pat = TE.not (e `like` pat)
{-# INLINEABLE notLike #-}

-- | Prefix check on text columns.
startsWith :: T.Text -> TExpr cols T.Text -> TExpr cols Bool
startsWith pfx e = e =~ ("^" <> escapeRegexLit pfx)
{-# INLINEABLE startsWith #-}

-- | Suffix check on text columns.
endsWith :: T.Text -> TExpr cols T.Text -> TExpr cols Bool
endsWith sfx e = e =~ (escapeRegexLit sfx <> "$")
{-# INLINEABLE endsWith #-}

-- | Consistent lowercase check (no ASCII uppercase letters).
isLower :: TExpr cols T.Text -> TExpr cols Bool
isLower e = e =~ "^[^A-Z]*$"
{-# INLINEABLE isLower #-}

-- | Consistent uppercase check (no ASCII lowercase letters).
isUpper :: TExpr cols T.Text -> TExpr cols Bool
isUpper e = e =~ "^[^a-z]*$"
{-# INLINEABLE isUpper #-}

-- | Non-empty ASCII alphabetic text check.
isAlphaText :: TExpr cols T.Text -> TExpr cols Bool
isAlphaText e = e =~ "^[A-Za-z]+$"
{-# INLINEABLE isAlphaText #-}

-- | Logical implication (conditional row check): @cond .=>. pred@.
(.=>.) :: TExpr cols Bool -> TExpr cols Bool -> TExpr cols Bool
p .=>. q = TE.not p .||. q
{-# INLINEABLE (.=>.) #-}

-- | At least @ratio@ (in @(0, 1]@) of rows satisfy @cond@.
mostly :: Double -> TExpr cols Bool -> TExpr cols Bool
mostly ratio cond =
    TE.mean (TE.ifThenElse cond (TE.lit (1.0 :: Double)) (TE.lit 0.0))
        .>=. TE.lit ratio
{-# INLINEABLE mostly #-}
