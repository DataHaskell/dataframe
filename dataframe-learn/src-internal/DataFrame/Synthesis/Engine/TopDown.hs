{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Top-down enumeration: grow a program from one hole by grammar rules.
module DataFrame.Synthesis.Engine.TopDown (
    -- * Expanding holes in a sketch
    expandHole,
    rulesFor,
    ruleNamed,

    -- * Search
    TopDownConfig (..),
    defaultTopDownConfig,
    SearchStats (..),
    TopDownResult (..),
    topDownSearch,
    iterativeDeepening,

    -- * Closed programs
    evalClosed,
) where

import Control.Monad ((>=>))
import Data.Dynamic (Dynamic, fromDyn, toDyn)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe, isJust, mapMaybe)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import Type.Reflection (SomeTypeRep (..), typeRep)

import DataFrame.Expression.Operators (ifThenElse)
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (
    BinaryOp (binaryFn),
    Expr (..),
    SomeExpr (..),
    UnaryOp (unaryFn),
 )
import DataFrame.Synthesis.Internal.Grammar (
    Grammar (..),
    GrammarRule (..),
    OpName (..),
    Weight (..),
    grammarRuleName,
 )
import DataFrame.Synthesis.Internal.Sketch (Sketch (..), SomeSketch (..))

-- A production seen from the top: what it makes, what it needs, how to build.
data Rule = Rule
    { ruleName :: !T.Text
    , ruleWeight :: !Int
    , ruleResult :: !SomeTypeRep
    , ruleArgs :: ![SomeTypeRep]
    , ruleBuild :: [SomeExpr] -> Maybe SomeExpr
    , ruleHoles :: T.Text -> [SomeSketch]
    }

cast :: forall a. (Columnable a) => SomeExpr -> Maybe (Expr a)
cast (SomeExpr (e :: Expr b)) = case testEquality (typeRep @a) (typeRep @b) of
    Just Refl -> Just e
    Nothing -> Nothing

rep :: forall a. (Columnable a) => Proxy a -> SomeTypeRep
rep _ = SomeTypeRep (typeRep @a)

freshHole :: forall a. (Columnable a) => Proxy a -> T.Text -> SomeSketch
freshHole _ name = SomeSketch (SHole name :: Sketch a)

-- | Compiled rule for a grammar rule; seeded and higher-order rules have none.
ruleOf :: GrammarRule -> Maybe Rule
ruleOf p = case p of
    LeafRule (OpName name) (Weight w) (e :: Expr a) ->
        Just (Rule name w (rep (Proxy @a)) [] (const (Just (SomeExpr e))) (const []))
    UnaryRule (OpName name) (Weight w) (f :: Expr a -> Expr b) ->
        Just $
            Rule name w (rep (Proxy @b)) [rep (Proxy @a)] (build1 f) $
                \h -> [freshHole (Proxy @a) (h <> ".1")]
    BinaryRule (OpName name) (Weight w) _ (f :: Expr a -> Expr b -> Expr c) ->
        Just $
            Rule name w (rep (Proxy @c)) [rep (Proxy @a), rep (Proxy @b)] (build2 f) $
                \h -> [freshHole (Proxy @a) (h <> ".1"), freshHole (Proxy @b) (h <> ".2")]
    TernaryRule (OpName name) (Weight w) (f :: Expr a -> Expr b -> Expr c -> Expr d) ->
        Just $
            Rule
                name
                w
                (rep (Proxy @d))
                [rep (Proxy @a), rep (Proxy @b), rep (Proxy @c)]
                (build3 f)
                ( \h ->
                    [ freshHole (Proxy @a) (h <> ".1")
                    , freshHole (Proxy @b) (h <> ".2")
                    , freshHole (Proxy @c) (h <> ".3")
                    ]
                )
    ConditionalRule (Weight w) (proxy :: Proxy a) ->
        Just $
            Rule
                "if"
                w
                (rep proxy)
                [rep (Proxy @Bool), rep proxy, rep proxy]
                (build3 (ifThenElse @a))
                ( \h ->
                    [ freshHole (Proxy @Bool) (h <> ".1")
                    , freshHole proxy (h <> ".2")
                    , freshHole proxy (h <> ".3")
                    ]
                )
    ListCombinatorRule{} -> Nothing
    DataSeededRule{} -> Nothing
  where
    build1 ::
        forall a b.
        (Columnable a, Columnable b) =>
        (Expr a -> Expr b) -> [SomeExpr] -> Maybe SomeExpr
    build1 f [x] = SomeExpr . f <$> cast x
    build1 _ _ = Nothing
    build2 ::
        forall a b c.
        (Columnable a, Columnable b, Columnable c) =>
        (Expr a -> Expr b -> Expr c) -> [SomeExpr] -> Maybe SomeExpr
    build2 f [x, y] = fmap SomeExpr (f <$> cast x <*> cast y)
    build2 _ _ = Nothing
    build3 ::
        forall a b c d.
        (Columnable a, Columnable b, Columnable c, Columnable d) =>
        (Expr a -> Expr b -> Expr c -> Expr d) -> [SomeExpr] -> Maybe SomeExpr
    build3 f [x, y, z] = fmap SomeExpr (f <$> cast x <*> cast y <*> cast z)
    build3 _ _ = Nothing

-- Grammar constants are leaves of weight one.
rulesOf :: Grammar -> [Rule]
rulesOf g =
    map progress (mapMaybe ruleOf (gRules g))
        ++ [ Rule "const" 1 (SomeTypeRep (typeRep @a)) [] (const (Just c)) (const [])
           | c@(SomeExpr (_ :: Expr a)) <- gConstants g
           ]

-- A rule with arguments must add weight, or a chain of it never ends.
progress :: Rule -> Rule
progress r
    | null (ruleArgs r) = r{ruleWeight = max 0 (ruleWeight r)}
    | otherwise = r{ruleWeight = max 1 (ruleWeight r)}

-- | Grammar rules that can fill a hole of type @a@.
rulesFor :: forall a. (Columnable a) => Proxy a -> Grammar -> [GrammarRule]
rulesFor proxy g =
    [r | r <- gRules g, Just cr <- [ruleOf r], ruleResult cr == rep proxy]

-- | The first grammar rule with this name that can fill a hole of type @a@.
ruleNamed ::
    forall a. (Columnable a) => Proxy a -> OpName -> Grammar -> Maybe GrammarRule
ruleNamed proxy name g =
    L.find ((== name) . grammarRuleName) (rulesFor proxy g)

-- | Fill hole @name@ with a grammar rule over fresh holes @name.1@, @name.2@...
expandHole :: GrammarRule -> T.Text -> Sketch a -> Maybe (Sketch a)
expandHole grammarRule name sketch = do
    rule <- ruleOf grammarRule
    -- Every occurrence of the name is one shared hole, so all are filled.
    let go :: forall x. Sketch x -> Maybe (Sketch x)
        go s = case s of
            SHole n
                | n == name ->
                    if ruleResult rule == SomeTypeRep (typeRep @x)
                        then
                            Just $
                                SNode
                                    (ruleName rule)
                                    (ruleWeight rule)
                                    (ruleHoles rule name)
                                    (ruleBuild rule >=> cast)
                        else Nothing
            SUnary op e -> SUnary op <$> go e
            SBinary op l r -> both (SBinary op) l r
            SIf c l r -> case (go c, go l, go r) of
                (Nothing, Nothing, Nothing) -> Nothing
                (c', l', r') -> Just (SIf (fromMaybe c c') (fromMaybe l l') (fromMaybe r r'))
            SNode nm w kids build ->
                if any found kids
                    then Just (SNode nm w (map kid kids) build)
                    else Nothing
            _ -> Nothing
        kid k@(SomeSketch inner) = maybe k SomeSketch (go inner)
        found (SomeSketch inner) = isJust (go inner)
        both ::
            forall p q x.
            (Sketch p -> Sketch q -> Sketch x) -> Sketch p -> Sketch q -> Maybe (Sketch x)
        both f l r = case (go l, go r) of
            (Nothing, Nothing) -> Nothing
            (l', r') -> Just (f (fromMaybe l l') (fromMaybe r r'))
    go sketch

-- | Limits and the correctness test of a top-down search.
data TopDownConfig a = TopDownConfig
    { tdGrammar :: Grammar
    , tdCheck :: Expr a -> Bool
    -- ^ Does this complete program solve the task?
    , tdMaxWeight :: !Int
    -- ^ Largest total production weight to try.
    , tdMaxExpansions :: !Int
    -- ^ Stop after this many hole expansions.
    }

defaultTopDownConfig :: Grammar -> (Expr a -> Bool) -> TopDownConfig a
defaultTopDownConfig grammar check = TopDownConfig grammar check 10 maxBound

data SearchStats = SearchStats
    { ssExpansions :: !Int
    , ssCompletions :: !Int
    }
    deriving (Eq, Show)

data TopDownResult a = TopDownResult
    { tdSolution :: !(Maybe (Expr a))
    , tdWeight :: !Int
    , tdStats :: !SearchStats
    }

-- Work still to do: fill a hole, or assemble a node from finished children.
data Item = Open !SomeTypeRep | Close !Rule

-- | Depth-first search that checks only programs of exactly @weight@.
topDownSearch ::
    forall a.
    (Columnable a) => TopDownConfig a -> Int -> SearchStats -> TopDownResult a
topDownSearch cfg weight stats0 = case go [Open root] [] 0 (need root) stats0 of
    (stats, found) -> TopDownResult (found >>= cast) weight stats
  where
    root = SomeTypeRep (typeRep @a)
    rules =
        M.fromListWith (flip (++)) [(ruleResult r, [r]) | r <- rulesOf (tdGrammar cfg)]
    -- The least weight any complete program of each type can have.
    floors = settle (M.size rules + 1) (M.map (const (maxBound `div` 4)) rules)
    settle 0 m = m
    settle k m =
        let m' = M.map (minimum . map (cost m)) rules
         in if m' == m then m else settle (k - 1) m'
    cost m r =
        max 0 (ruleWeight r)
            + sum [M.findWithDefault (maxBound `div` 4) t m | t <- ruleArgs r]
    need t = M.findWithDefault (maxBound `div` 4) t floors
    -- @owed@ is the least weight the holes still open must add.
    go ::
        [Item] ->
        [SomeExpr] ->
        Int ->
        Int ->
        SearchStats ->
        (SearchStats, Maybe SomeExpr)
    go [] [done] !w _ !st
        | w /= weight = (st, Nothing)
        | otherwise =
            let st' = st{ssCompletions = ssCompletions st + 1}
             in (st', if maybe False (tdCheck cfg) (cast done) then Just done else Nothing)
    go [] _ _ _ st = (st, Nothing)
    go (Close r : rest) vals w owed st =
        let (args, vals') = splitAt (length (ruleArgs r)) vals
         in case ruleBuild r args of
                Just v -> go rest (v : vals') w owed st
                Nothing -> (st, Nothing)
    go (Open t : rest) vals w owed st = try (M.findWithDefault [] t rules) st
      where
        owedElsewhere = owed - need t
        try [] s = (s, Nothing)
        try (r : more) s
            | ssExpansions s >= tdMaxExpansions cfg = (s, Nothing)
            | w + ruleWeight r + owedElsewhere + sum (map need (ruleArgs r)) > weight =
                try more s
            | otherwise =
                let s' = s{ssExpansions = ssExpansions s + 1}
                    -- The rightmost argument is filled first, as in the course.
                    items = map Open (reverse (ruleArgs r)) ++ Close r : rest
                    owed' = owedElsewhere + sum (map need (ruleArgs r))
                 in case go items vals (w + ruleWeight r) owed' s' of
                        (s'', Nothing) -> try more s''
                        hit -> hit

-- | Search weight 0, 1, 2, ... until a program passes or the limit is hit.
iterativeDeepening :: (Columnable a) => TopDownConfig a -> TopDownResult a
iterativeDeepening cfg = loop 0 (SearchStats 0 0)
  where
    loop w stats
        | w > tdMaxWeight cfg = TopDownResult Nothing (tdMaxWeight cfg) stats
        | otherwise = case topDownSearch cfg w stats of
            r@(TopDownResult (Just _) _ _) -> r
            TopDownResult _ _ stats'
                | ssExpansions stats' >= tdMaxExpansions cfg ->
                    TopDownResult Nothing w stats'
                | otherwise -> loop (w + 1) stats'

-- | The value of a program with no columns; 'Nothing' if it has any.
evalClosed :: Expr a -> Maybe a
evalClosed e
    | supported 0 e = Just (run [] e)
    | otherwise = Nothing
  where
    -- One pass: known node kinds only, and every variable under its binder.
    supported :: Int -> Expr x -> Bool
    supported depth x = case x of
        Lit{} -> True
        Unary _ y -> supported depth y
        Binary _ l r -> supported depth l && supported depth r
        If c t f -> supported depth c && supported depth t && supported depth f
        App g y -> supported depth g && supported depth y
        Lam b -> supported (depth + 1) b
        Var k -> k >= 0 && k < depth
        Prim{} -> True
        _ -> False
    -- The environment holds the values of enclosing binders, innermost first.
    run :: [Dynamic] -> Expr x -> x
    run env x = case x of
        Lit v -> v
        Unary op y -> unaryFn op (run env y)
        Binary op l r -> binaryFn op (run env l) (run env r)
        If c t f -> if run env c then run env t else run env f
        App g y -> run env g (run env y)
        Lam b -> \v -> run (toDyn v : env) b
        Var k -> fromDyn (env !! k) (error "evalClosed: ill-typed variable")
        Prim _ f -> f
        _ -> error "evalClosed: unsupported node"
