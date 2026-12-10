{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Applications of functions, compiled to one typed Haskell function per row.
module DataFrame.Internal.Interpreter.Closure (
    Compiled (..),
    Slots,
    compileClosure,
) where

import Data.Dynamic (Dynamic, fromDynamic)
import Data.Maybe (fromMaybe)
import Data.Monoid (All (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import DataFrame.Errors
import DataFrame.Internal.Column.Base (Columnable)
import DataFrame.Internal.Expression
import Type.Reflection (TypeRep, Typeable, typeRep)

-- | One row reader per column leaf, each a @Dynamic@ holding an @Int -> x@.
type Slots = V.Vector Dynamic

-- | The column leaves to evaluate first, and the row function over them.
data Compiled a = Compiled [SomeExpr] (Slots -> Int -> a)

-- | Statically typed binder stack: @()@ at root, @(arg, env)@ under @Lam@.
data EnvLayout env where
    EnvNil :: EnvLayout ()
    EnvCons :: TypeRep a -> EnvLayout env -> EnvLayout (a, env)

-- | Inside an 'If' arm, operators run lazily per row instead of hoisting.
data Mode = Eager | Guarded
    deriving (Eq)

-- | Whether compiled code reads per-row slots or is constant across rows.
data RowDependence = RowIndependent | RowDependent
    deriving (Eq)

-- | Code for a term: given the leaves, a function of the row and typed env.
data Code env t = Code
    { rowDep :: !RowDependence
    , freeVars :: !Int
    , build :: Slots -> Int -> env -> t
    }

-- | Split an expression into column leaves and a row function over them.
compileClosure :: Expr a -> Either DataFrameException (Compiled a)
compileClosure expr = do
    (code, leaves) <- compile Eager EnvNil [] expr
    Right
        (Compiled (reverse leaves) (\slots -> let f = build code slots in (`f` ())))

-- | Compile under @env@, accumulating whole-column leaves in reverse order.
compile ::
    forall env t.
    Mode ->
    EnvLayout env ->
    [SomeExpr] ->
    Expr t ->
    Either DataFrameException (Code env t, [SomeExpr])
compile mode env leaves expr = case expr of
    Lit v -> Right (Code RowIndependent 0 (\_ _ _ -> v), leaves)
    Col{} -> leaf
    CastWith{} -> leaf
    CastExprWith{} -> columnOnly
    Agg{} -> columnOnly
    Over{} -> columnOnly
    Unary op x
        | canHoist -> leaf
        | otherwise -> do
            (cx, ls) <- compile mode env leaves x
            Right (apply (constant (unaryFn op)) cx, ls)
    Binary op l r
        | canHoist -> leaf
        | otherwise -> do
            (cl, ls) <- compile mode env leaves l
            (cr, ls') <- compile mode env ls r
            Right (apply (apply (constant (binaryFn op)) cl) cr, ls')
    If c l r
        | canHoist -> leaf
        | otherwise -> do
            (cc, ls) <- compile mode env leaves c
            (cl, ls') <- compile Guarded env ls l
            (cr, ls'') <- compile Guarded env ls' r
            let choose p a b = if p then a else b
            Right (apply (apply (apply (constant choose) cc) cl) cr, ls'')
    Var k -> case lookupVar @t k env of
        Just proj ->
            Right (Code RowIndependent (k + 1) (\_ _ stack -> proj stack), leaves)
        Nothing ->
            Left
                ( InternalException
                    ("unbound or ill-typed variable " <> T.pack (show expr))
                )
    Lam body ->
        let compileLam ::
                forall arg res.
                (Typeable arg) =>
                Expr (arg -> res) ->
                Expr res ->
                Either DataFrameException (Code env (arg -> res), [SomeExpr])
            compileLam _ b' = do
                (cb, ls) <- compile mode (EnvCons (typeRep @arg) env) leaves b'
                let run slots =
                        let b = build cb slots
                         in \i stack !x -> b i (x, stack)
                Right (share env (Code (rowDep cb) (max 0 (freeVars cb - 1)) run), ls)
         in compileLam expr body
    App f x -> do
        (cf, ls) <- compile mode env leaves f
        (cx, ls') <- compile mode env ls x
        Right (share env (apply cf cx), ls')
    Prim _ v -> Right (constant v, leaves)
  where
    closedHere = noFreeVars expr
    canHoist = mode == Eager && closedHere
    leaf :: (Columnable t) => Either DataFrameException (Code env t, [SomeExpr])
    leaf =
        let slot = length leaves
            run slots = let read' = reader @t slot slots in \i _ -> read' i
         in Right (Code RowDependent 0 run, SomeExpr expr : leaves)
    -- A cast, aggregation or window works on whole columns, not on a row.
    columnOnly ::
        (Columnable t) => Either DataFrameException (Code env t, [SomeExpr])
    columnOnly
        | closedHere = leaf
        | otherwise =
            Left
                ( InternalException
                    ( "a column operation cannot use a bound variable: "
                        <> T.pack (prettyPrint expr)
                    )
                )

-- | Resolve de Bruijn index @k@ once at compile time to a tuple projection.
lookupVar ::
    forall t env. (Typeable t) => Int -> EnvLayout env -> Maybe (env -> t)
lookupVar _ EnvNil = Nothing
lookupVar 0 (EnvCons tr _) = do
    Refl <- testEquality tr (typeRep @t)
    Just fst
lookupVar k (EnvCons _ rest)
    | k > 0 = (. snd) <$> lookupVar @t (k - 1) rest
    | otherwise = Nothing

constant :: t -> Code env t
constant v = Code RowIndependent 0 (\_ _ _ -> v)

combineRowDep :: RowDependence -> RowDependence -> RowDependence
combineRowDep RowIndependent RowIndependent = RowIndependent
combineRowDep _ _ = RowDependent

apply :: Code env (a -> b) -> Code env a -> Code env b
apply cf cx =
    Code
        (combineRowDep (rowDep cf) (rowDep cx))
        (max (freeVars cf) (freeVars cx))
        ( \slots ->
            let f = build cf slots
                x = build cx slots
             in \i stack -> f i stack (x i stack)
        )

-- | Dummy environment spine whose leaf values are never forced.
dummyEnv :: EnvLayout env -> env
dummyEnv EnvNil = ()
dummyEnv (EnvCons _ rest) = (error "Closure.dummyEnv: unused binder", dummyEnv rest)

-- | A term that depends on neither row nor stack is computed once.
share :: EnvLayout env -> Code env t -> Code env t
share env code
    | rowDep code == RowIndependent && freeVars code == 0 =
        code
            { build = \slots ->
                let v = build code slots 0 (dummyEnv env)
                 in \_ _ -> v
            }
    | otherwise = code

-- | The row reader in a slot; its type was fixed when the leaf was recorded.
reader :: forall x. (Typeable x) => Int -> Slots -> Int -> x
reader slot slots =
    fromMaybe
        (error "Closure.reader: leaf has an unexpected type")
        (fromDynamic (slots V.! slot))

-- | Every variable is bound inside the expression.
noFreeVars :: Expr a -> Bool
noFreeVars = go 0
  where
    go :: Int -> Expr x -> Bool
    go d e = case e of
        Var k -> k >= 0 && k < d
        Lam body -> go (d + 1) body
        _ -> getAll (foldChildren (All . go d) e)
