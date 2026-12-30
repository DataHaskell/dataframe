{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Component discovery: find the sub-program whose reuse shrinks a corpus.
module DataFrame.Synthesis.Engine.Components (
    PruningMode (..),
    ComponentConfig (..),
    defaultComponentConfig,
    Corpus,
    corpusOf,
    corpusWeight,
    corpusSources,
    corpusPrograms,
    Component (..),
    findComponent,
    matchUpperBound,
) where

import Control.Monad ((>=>))
import Data.Kind (Type)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import Type.Reflection (
    SomeTypeRep (..),
    TypeRep,
    Typeable,
    eqTypeRep,
    typeRep,
    typeRepKind,
    withTypeable,
    (:~~:) (HRefl),
    pattern Fun,
 )

import DataFrame.Internal.Expression (
    BinaryOp (binaryId),
    Expr (..),
    OpRef (..),
    UnaryOp (unaryId),
    binaryName,
    eqExpr,
    opRefName,
    prettyPrint,
    primName,
    unaryName,
 )
import DataFrame.Synthesis.Engine.TopDown (SearchStats (..))

-- | Whether branch-and-bound cuts are applied during component search.
data PruningMode
    = WithBranchAndBound
    | NoPruning
    deriving (Eq, Ord, Show)

-- | How components are searched for and how program size is measured.
data ComponentConfig = ComponentConfig
    { ccMaxArity :: !Int
    -- ^ Most distinct arguments a component may take.
    , ccWeight :: T.Text -> Int
    -- ^ Weight of an operator or literal, by its printed name.
    , ccPruning :: !PruningMode
    -- ^ Use branch-and-bound cuts; 'NoPruning' only to measure their effect.
    }

-- | Up to three arguments, every node weighing one.
defaultComponentConfig :: ComponentConfig
defaultComponentConfig = ComponentConfig 3 (const 1) WithBranchAndBound

-- An expression of some type.
data AnyExpr where
    AnyExpr :: (Typeable x) => Expr x -> AnyExpr

castAny :: forall x. (Typeable x) => AnyExpr -> Maybe (Expr x)
castAny (AnyExpr (e :: Expr y)) = case testEquality (typeRep @x) (typeRep @y) of
    Just Refl -> Just e
    Nothing -> Nothing

-- Every constructor carries the evidence that its result type is typeable.
typeableOf :: Expr a -> ((Typeable a) => r) -> r
typeableOf e k = case e of
    Col{} -> k
    CastWith{} -> k
    CastExprWith{} -> k
    Lit{} -> k
    Unary{} -> k
    Binary{} -> k
    If{} -> k
    Agg{} -> k
    Over{} -> k
    RowNumber -> k
    Var{} -> k
    Lam{} -> k
    App{} -> k
    Prim{} -> k

anyOf :: Expr a -> AnyExpr
anyOf e = typeableOf e (AnyExpr e)

-- | One program node: an operator head, its children, and how to rebuild it.
data Node = Node
    { nKey :: !T.Text
    , nType :: !SomeTypeRep
    , nWeight :: !Int
    , nTotal :: !Int
    -- ^ Weight of the whole subtree.
    , nSig :: !T.Text
    -- ^ The subtree as an s-expression; equal text means equal subtree.
    , nKids :: [Node]
    , nBuild :: [AnyExpr] -> Maybe AnyExpr
    , nBinder :: Binder
    , nIsLam :: !Bool
    , nOpen :: !Int
    -- ^ How many enclosing binders the subtree's free variables need.
    }

-- How to make a variable of a node's type, and a lambda binding one.
data Binder = Binder (Int -> AnyExpr) (AnyExpr -> AnyExpr)

binderOf :: forall a. (Typeable a) => TypeRep a -> Binder
binderOf _ =
    Binder
        (\i -> AnyExpr (Var i :: Expr a))
        (\(AnyExpr (body :: Expr b)) -> AnyExpr (Lam body :: Expr (a -> b)))

-- The head, children and rebuild function of one expression node.
view ::
    (Typeable a) => Expr a -> (T.Text, [AnyExpr], [AnyExpr] -> Maybe (Expr a))
view e = case e of
    Lit v -> (T.pack (show v), [], leaf)
    Col n -> (n, [], leaf)
    Unary op x ->
        ( unaryName op
        , [anyOf x]
        , \case
            [y] -> Unary op <$> castKid x y
            _ -> Nothing
        )
    Binary op l r ->
        ( binaryName op
        , [anyOf l, anyOf r]
        , \case
            [a, b] -> Binary op <$> castKid l a <*> castKid r b
            _ -> Nothing
        )
    If c t f ->
        ( "if"
        , [anyOf c, anyOf t, anyOf f]
        , \case
            [a, b, d] -> If <$> castKid c a <*> castKid t b <*> castKid f d
            _ -> Nothing
        )
    App g x -> fromMaybe ("app", [anyOf g, anyOf x], rebuildApp g x) (spine e)
    Prim ref _ -> (opRefName primName ref, [], leaf)
    Lam b ->
        ( "lam"
        , [anyOf b]
        , \case
            [y] -> Lam <$> castKid b y
            _ -> Nothing
        )
    Var k -> (T.pack ('%' : show k), [], leaf)
    _ -> (T.pack (prettyPrint e), [], leaf)
  where
    leaf ys = if null ys then Just e else Nothing
    rebuildApp g x ys = case ys of
        [a, b] -> App <$> castKid g a <*> castKid x b
        _ -> Nothing

castKid :: Expr x -> AnyExpr -> Maybe (Expr x)
castKid template y = typeableOf template (castAny y)

-- A named primitive applied to its arguments reads as one node.
spine :: Expr f -> Maybe (T.Text, [AnyExpr], [AnyExpr] -> Maybe (Expr f))
spine e = case e of
    Prim ref _ ->
        Just (opRefName primName ref, [], \ys -> if null ys then Just e else Nothing)
    App g x -> do
        (name, args, rebuild) <- spine g
        let n = length args
        Just
            ( name
            , args ++ [anyOf x]
            , \ys ->
                if length ys == n + 1
                    then App <$> rebuild (take n ys) <*> castKid x (ys !! n)
                    else Nothing
            )
    _ -> Nothing

sigOf :: T.Text -> [Node] -> T.Text
sigOf key [] = key
sigOf key kids = "(" <> T.unwords (key : map nSig kids) <> ")"

-- Leaves seen so far, by printed name and type, to tell look-alikes apart.
type Leaves = M.Map (T.Text, SomeTypeRep) [AnyExpr]

sameExpr :: AnyExpr -> AnyExpr -> Bool
sameExpr (AnyExpr (a :: Expr x)) other = maybe False (eqExpr a) (castAny @x other)

-- Operators with no stable identity are never the same node twice.
anonymous :: Expr a -> Bool
anonymous e = case e of
    Unary op _ -> isAnonymous (unaryId op)
    Binary op _ _ -> isAnonymous (binaryId op)
    _ -> False
  where
    isAnonymous ref = case ref of
        Anonymous _ -> True
        _ -> False

nodeOf :: ComponentConfig -> Leaves -> AnyExpr -> (Leaves, Node)
nodeOf cfg leaves0 whole@(AnyExpr (e :: Expr a)) = (leaves2, node)
  where
    ty = SomeTypeRep (typeRep @a)
    (shown, viewKids, viewBuild) = view e
    opaque = anonymous e
    kidExprs = if opaque then [] else viewKids
    rebuild = if opaque then (\ys -> if null ys then Just e else Nothing) else viewBuild
    -- Two leaves that print alike but differ get distinct names.
    (leaves1, key)
        | null kidExprs =
            let known = M.findWithDefault [] (shown, ty) leaves0
             in case L.findIndex (sameExpr whole) known of
                    Just 0 -> (leaves0, shown)
                    Just j -> (leaves0, shown <> "~" <> T.pack (show j))
                    Nothing ->
                        ( M.insert (shown, ty) (known ++ [whole]) leaves0
                        , if null known then shown else shown <> "~" <> T.pack (show (length known))
                        )
        | otherwise = (leaves0, shown)
    (leaves2, kids) = L.mapAccumL (nodeOf cfg) leaves1 kidExprs
    w = ccWeight cfg shown
    isLam = case e of
        Lam{} -> True
        _ -> False
    open = case e of
        Var k -> k + 1
        Lam{} -> max 0 (maximum (0 : map nOpen kids) - 1)
        _ -> maximum (0 : map nOpen kids)
    node =
        Node
            { nKey = key
            , nType = ty
            , nWeight = w
            , nTotal = w + sum (map nTotal kids)
            , nSig = sigOf key kids
            , nKids = kids
            , nBuild = fmap AnyExpr . rebuild
            , nBinder = binderOf (typeRep @a)
            , nIsLam = isLam
            , nOpen = open
            }

-- | Named programs, kept as trees so components can be matched and applied.
data Corpus = Corpus
    { cpConfig :: ComponentConfig
    , cpNames :: [T.Text]
    , cpRoots :: [Node]
    }

-- | A corpus of programs of one type.
corpusOf :: (Typeable a) => ComponentConfig -> [(T.Text, Expr a)] -> Corpus
corpusOf cfg programs =
    Corpus
        cfg
        (map fst programs)
        (snd (L.mapAccumL (nodeOf cfg) M.empty (map (AnyExpr . snd) programs)))

-- | Total weight of every program.
corpusWeight :: Corpus -> Int
corpusWeight = sum . map nTotal . cpRoots

-- | Each program as an s-expression; components appear as @#name@.
corpusSources :: Corpus -> [(T.Text, T.Text)]
corpusSources c = zip (cpNames c) (map nSig (cpRoots c))

-- | Each program as an expression, with components applied as lambdas.
corpusPrograms :: forall a. (Typeable a) => Corpus -> [(T.Text, Maybe (Expr a))]
corpusPrograms c = zip (cpNames c) (map (toExpr >=> castAny) (cpRoots c))

toExpr :: Node -> Maybe AnyExpr
toExpr n = traverse toExpr (nKids n) >>= nBuild n

descend :: [Int] -> Node -> Node
descend path n = L.foldl' (\m i -> nKids m !! i) n path

-- | A discovered component and what abstracting it bought.
data Component = Component
    { cmName :: !T.Text
    , cmPattern :: !T.Text
    -- ^ The body as an s-expression with arguments @$1@, @$2@, ...
    , cmArity :: !Int
    , cmWeight :: !Int
    , cmMatches :: !Int
    -- ^ Places in the corpus the body occurs.
    , cmUtility :: !Double
    -- ^ Estimated saving net of the definition; overlapping matches overcount.
    , cmSource :: !T.Text
    -- ^ The component as a lambda expression.
    , cmStats :: !SearchStats
    }
    deriving (Show)

-- | Path of child indices from a root node to a subtree.
type TreePath = [Int]

-- | A matched subtree site within a specific program of the corpus.
data MatchSite = MatchSite
    { msProgramIndex :: !Int
    , msPath :: !TreePath
    , msSubtree :: !Node
    }

-- | A subsequent occurrence of an already-bound variable at @rvPath@.
data ReusedVar = ReusedVar
    { rvVarIndex :: !Int
    , rvPath :: !TreePath
    }

-- The pattern being grown: each position is a head, a variable, or open.
data Choice
    = Head {chHeadKey :: !T.Text, chArity :: !Int}
    | Variable {chVarIndex :: !Int}

data Search = Search
    { sChoices :: !(M.Map TreePath Choice)
    , sHoles :: [(TreePath, SomeTypeRep)]
    , sMatches :: [MatchSite]
    , sWeight :: !Int
    , sFresh :: [TreePath]
    -- ^ Path of the first use of each variable, in variable order.
    , sReused :: [ReusedVar]
    }

data Best = Best
    { bUtility :: !Double
    , bSearch :: Maybe Search
    , bStats :: !SearchStats
    }

-- | No rewrite can save more than the weight of everything it matches.
matchUpperBound :: [Int] -> Int
matchUpperBound = sum

utility :: Search -> Double
utility s = sum (map perMatch (sMatches s)) - fromIntegral (sWeight s)
  where
    perMatch site =
        fromIntegral (sWeight s)
            - 1
            - 0.01 * fromIntegral (length (sFresh s))
            + fromIntegral
                (sum [nTotal (descend (rvPath rv) (msSubtree site)) | rv <- sReused s])

prune :: ComponentConfig -> Double -> Search -> Bool
prune cfg best s
    | null (sMatches s) = True
    | ccPruning cfg == NoPruning = False
    | otherwise =
        fromIntegral (matchUpperBound [nTotal (msSubtree site) | site <- sMatches s])
            <= best

-- An argument used once and equal everywhere is better left in the body.
pointlessArg :: Search -> Bool
pointlessArg s = any constant [p | (i, p) <- zip [1 ..] (sFresh s), i `notElem` reusedVars]
  where
    reusedVars = map rvVarIndex (sReused s)
    constant path = case [nSig (descend path (msSubtree site)) | site <- sMatches s] of
        (first : rest) -> all (== first) rest
        [] -> False

branchAndBound :: ComponentConfig -> Search -> Best -> Best
branchAndBound cfg s best
    | prune cfg (bUtility best) s = best
    | otherwise = case sHoles s of
        [] ->
            let stats = (bStats best){ssCompletions = ssCompletions (bStats best) + 1}
                u = utility s
                prunePointless = ccPruning cfg == WithBranchAndBound && pointlessArg s
             in if u > bUtility best && not prunePointless
                    then Best u (Just s) stats
                    else best{bStats = stats}
        ((path, ty) : holes) ->
            L.foldl'
                (\b branch -> branchAndBound cfg branch (count b))
                best
                (heads path ty holes ++ vars path holes)
  where
    count b = b{bStats = (bStats b){ssExpansions = ssExpansions (bStats b) + 1}}
    -- One branch per operator found at this position among the matches.
    heads path ty holes =
        [ s
            { sChoices = M.insert path (Head key arity) (sChoices s)
            , sHoles = reverse [(path ++ [i], t) | (i, t) <- zip [0 ..] kidTypes] ++ holes
            , sMatches = ms
            , sWeight = sWeight s + w
            }
        | ((key, at_ty, kidTypes), ms@(m0 : _)) <- M.toList (groupHeads path)
        , at_ty == ty
        , let arity = length kidTypes
        , let w = nWeight (descend path (msSubtree m0))
        ]
    groupHeads path =
        M.fromListWith
            (flip (++))
            [ ((nKey at, nType at, map nType (nKids at)), [site])
            | site <- sMatches s
            , let at = descend path (msSubtree site)
            ]
    vars path holes =
        [ s
            { sChoices = M.insert path (Variable i) (sChoices s)
            , sHoles = holes
            , sMatches =
                [ site
                | site <- sMatches s
                , let node = msSubtree site
                , nSig (descend path node) == nSig (descend first node)
                ]
            , sReused = sReused s ++ [ReusedVar i path]
            }
        | ccMaxArity cfg > 0
        , (i, first) <- zip [1 ..] (sFresh s)
        ]
            ++ [ s
                    { sChoices = M.insert path (Variable (length (sFresh s) + 1)) (sChoices s)
                    , sHoles = holes
                    , sFresh = sFresh s ++ [path]
                    , -- An argument may not mention a binder inside the body.
                      sMatches =
                        [site | site <- sMatches s, nOpen (descend path (msSubtree site)) == 0]
                    }
               | length (sFresh s) < ccMaxArity cfg
               ]

-- Every subtree of every program, with where it sits.
subtrees :: Corpus -> [MatchSite]
subtrees c = concat [walk i [] root | (i, root) <- zip [0 ..] (cpRoots c)]
  where
    walk i path n =
        MatchSite i path n
            : concat [walk i (path ++ [k]) kid | (k, kid) <- zip [0 ..] (nKids n)]

-- | The best component and the corpus rewritten to use it, if one pays.
findComponent :: T.Text -> Corpus -> Maybe (Component, Corpus)
findComponent name corpus = do
    s <- bSearch best
    (m0 : _) <- Just (map msSubtree (sMatches s))
    lambda <- lambdaOf s m0
    let arity = length (sFresh s)
        component =
            Component
                { cmName = name
                , cmPattern = patternText s []
                , cmArity = arity
                , cmWeight = sWeight s
                , cmMatches = length (sMatches s)
                , cmUtility = bUtility best
                , cmSource = case lambda of AnyExpr e -> T.pack (prettyPrint e)
                , cmStats = bStats best
                }
    if bUtility best <= 0
        then Nothing
        else Just (component, rewrite name s lambda corpus)
  where
    cfg = cpConfig corpus
    everywhere = subtrees corpus
    -- One search per result type, in a fixed order.
    types =
        L.sortOn
            show
            (S.toList (S.fromList [nType (msSubtree site) | site <- everywhere]))
    start ty =
        -- A body with variables bound outside it cannot be lifted out.
        Search
            M.empty
            [([], ty)]
            [site | site <- everywhere, let n = msSubtree site, nType n == ty, nOpen n == 0]
            0
            []
            []
    best =
        L.foldl'
            (\b ty -> branchAndBound cfg (start ty) b)
            (Best (-(1 / 0)) Nothing (SearchStats 0 0))
            types

-- The pattern as text, read off the chosen operators and variables.
patternText :: Search -> [Int] -> T.Text
patternText s path = case M.lookup path (sChoices s) of
    Just (Variable i) -> T.pack ('$' : show i)
    Just (Head key arity)
        | arity == 0 -> key
        | otherwise ->
            "("
                <> T.unwords (key : [patternText s (path ++ [k]) | k <- [0 .. arity - 1]])
                <> ")"
    Nothing -> "?"

-- The component as nested lambdas; argument @i@ is bound outermost-first.
lambdaOf :: Search -> Node -> Maybe AnyExpr
lambdaOf s m = do
    body <- build 0 []
    pure (L.foldr wrap body (sFresh s))
  where
    arity = length (sFresh s)
    wrap path acc = case nBinder (descend path m) of Binder _ lam -> lam acc
    build depth path = case M.lookup path (sChoices s) of
        Just (Variable i) -> case nBinder (descend path m) of
            Binder var _ -> Just (var (depth + arity - i))
        Just (Head _ n) ->
            let depth' = if nIsLam (descend path m) then depth + 1 else depth
             in traverse (\k -> build depth' (path ++ [k])) [0 .. n - 1]
                    >>= nBuild (descend path m)
        Nothing -> Nothing

applyAny :: AnyExpr -> AnyExpr -> Maybe AnyExpr
applyAny (AnyExpr (f :: Expr f)) (AnyExpr (x :: Expr x)) = case typeRep @f of
    Fun ta tb
        | Just HRefl <- eqTypeRep (typeRepKind ta) (typeRep @Type)
        , Just HRefl <- eqTypeRep (typeRepKind tb) (typeRep @Type)
        , Just Refl <- testEquality ta (typeRep @x) ->
            withTypeable tb (Just (AnyExpr (App f x)))
    _ -> Nothing

-- | Replace each match by a call to the component where that is no larger.
rewrite :: T.Text -> Search -> AnyExpr -> Corpus -> Corpus
rewrite name s lambda corpus =
    corpus{cpRoots = [go i [] root | (i, root) <- zip [0 ..] (cpRoots corpus)]}
  where
    matched = S.fromList [(msProgramIndex site, msPath site) | site <- sMatches s]
    go :: Int -> [Int] -> Node -> Node
    go i path n =
        let kids = [go i (path ++ [k]) kid | (k, kid) <- zip [0 ..] (nKids n)]
            kept =
                n
                    { nKids = kids
                    , nTotal = nWeight n + sum (map nTotal kids)
                    , nSig = sigOf (nKey n) kids
                    }
            args = [go i (path ++ p) (descend p n) | p <- sFresh s]
            call =
                Node
                    { nKey = "#" <> name
                    , nType = nType n
                    , nWeight = 1
                    , nTotal = 1 + sum (map nTotal args)
                    , nSig = sigOf ("#" <> name) args
                    , nKids = args
                    , nBuild = L.foldl' (\f x -> f >>= (`applyAny` x)) (Just lambda)
                    , nBinder = nBinder n
                    , nIsLam = False
                    , nOpen = maximum (0 : map nOpen args)
                    }
         in if S.member (i, path) matched && nTotal call <= nTotal kept then call else kept
