{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Applications of functions, compiled to one typed Haskell function per row.
module DataFrame.Internal.Interpreter.Closure (
    Compiled (..),
    CompiledSafe (..),
    Slots,
    compileClosure,
    compileClosureSafe,
    safeUnaryOf,
    safeBinaryOf,
) where

import Control.Applicative ((<|>))
import Control.Monad (filterM, zipWithM)
import Data.Dynamic (Dynamic, fromDynamic)
import Data.Foldable (foldlM, foldrM)
import qualified Data.List as L
import Data.Maybe (fromMaybe)
import Data.Monoid (All (..))
import Data.Ord (comparing)
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl), (:~~:) (HRefl))
import qualified Data.Vector as V
import DataFrame.Errors
import DataFrame.Internal.Column.Base (Columnable)
import DataFrame.Internal.Expression
import DataFrame.Internal.Expression.Reflect (
    Dict (..),
    boundedDict,
    integralDict,
    ordDict,
 )
import Type.Reflection (
    TypeRep,
    Typeable,
    typeRep,
    withTypeable,
 )
import qualified Type.Reflection as TR

-- | One row reader per column leaf, each a @Dynamic@ holding an @Int -> x@.
type Slots = V.Vector Dynamic

-- | The column leaves to evaluate first, and the row function over them.
data Compiled a = Compiled [SomeExpr] (Slots -> Int -> a)

-- | Safe variant whose row function returns 'Nothing' on partial-op failure.
data CompiledSafe a = CompiledSafe [SomeExpr] (Slots -> Int -> Maybe a)

-- | Total guard for partial unary operators, or 'Nothing' when already total.
safeUnaryOf ::
    forall op b a.
    (UnaryOp op, Typeable b, Typeable a) =>
    op b a -> Maybe (b -> Maybe a)
safeUnaryOf op = unarySafeFn op <|> builtinSafe
  where
    builtinSafe :: Maybe (b -> Maybe a)
    builtinSafe = case builtinOf (unaryId op) of
        Just UFromJust
            | Just HRefl <- TR.eqTypeRep (typeRep @b) (typeRep @(Maybe a)) ->
                Just id
        Just (USplitOn delim)
            | T.null delim -> Just (const Nothing)
        _ -> Nothing

-- | Total guard for partial binary operators, or 'Nothing' when already total.
safeBinaryOf ::
    forall op c b a.
    (BinaryOp op, Typeable c, Typeable b, Typeable a) =>
    op c b a -> Maybe (c -> b -> Maybe a)
safeBinaryOf op = binarySafeFn op <|> builtinSafe
  where
    fn = binaryFn op
    builtinSafe :: Maybe (c -> b -> Maybe a)
    builtinSafe = case builtinOf (binaryId op) of
        Just tag
            | tag == BDiv || tag == BMod -> do
                Refl <- testEquality (typeRep @c) (typeRep @a)
                Refl <- testEquality (typeRep @b) (typeRep @a)
                Dict <- integralDict @a
                let ovf = signedDivOverflow @a
                Just $ \x y ->
                    if y == 0 || ovf x y
                        then Nothing
                        else Just $! fn x y
        Just tag
            | tag == BShiftL || tag == BShiftR -> do
                Refl <- testEquality (typeRep @b) (typeRep @Int)
                Just $ \x k ->
                    if k < 0 then Nothing else Just $! fn x k
        Just BPow -> powSafe
        _ -> Nothing

    powSafe :: Maybe (c -> b -> Maybe a)
    powSafe
        | Just Dict <- integralDict @b =
            Just $ \x k -> if k < 0 then Nothing else Just $! fn x k
        | TR.App con (arg :: TypeRep e) <- typeRep @b
        , Just HRefl <- TR.eqTypeRep con (typeRep @Maybe) =
            withTypeable arg (powMaybeArg @e)
        | otherwise = Nothing

    powMaybeArg :: forall e. (Typeable e, b ~ Maybe e) => Maybe (c -> b -> Maybe a)
    powMaybeArg = do
        Dict <- integralDict @e
        Just $ \x mk -> case mk of
            Just k | k < 0 -> Nothing
            _ -> Just $! fn x mk

signedDivOverflow :: forall a. (Typeable a, Integral a) => a -> a -> Bool
signedDivOverflow = case boundedDict @a of
    Just Dict | (minBound :: a) < 0 -> \x y -> x == minBound && y == (-1)
    _ -> \_ _ -> False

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
    RowNumber -> columnOnly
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

-- | Call-by-value monadic value translation witness for safe evaluation.
data ValShape t s where
    VBase :: !(TypeRep t) -> ValShape t t
    VFun :: ValShape a sa -> ValShape b sb -> ValShape (a -> b) (sa -> Maybe sb)

data SomeValShape t where
    SomeValShape :: ValShape t s -> SomeValShape t

valShapeOf :: TypeRep t -> SomeValShape t
valShapeOf (TR.App (TR.App arrow arg) res)
    | Just HRefl <- TR.eqTypeRep arrow (typeRep @(->))
    , SomeValShape sArg <- valShapeOf arg
    , SomeValShape sRes <- valShapeOf res =
        SomeValShape (VFun sArg sRes)
valShapeOf tr = SomeValShape (VBase tr)

asBase :: ValShape t s -> Maybe (s :~: t)
asBase (VBase _) = Just Refl
asBase (VFun _ _) = Nothing

shapeEq :: ValShape t s1 -> ValShape t s2 -> Maybe (s1 :~: s2)
shapeEq (VBase _) (VBase _) = Just Refl
shapeEq (VFun a1 b1) (VFun a2 b2) = do
    Refl <- shapeEq a1 a2
    Refl <- shapeEq b1 b2
    Just Refl
shapeEq _ _ = Nothing

data EnvLayoutSafe env where
    EnvSafeNil :: EnvLayoutSafe ()
    EnvSafeCons ::
        TypeRep a -> ValShape a sa -> EnvLayoutSafe env -> EnvLayoutSafe (sa, env)

type SafeFn env s = Slots -> Int -> env -> Maybe s

-- | Compile an expression to a total row closure returning 'Maybe a'.
compileClosureSafe ::
    forall a. (Typeable a) => Expr a -> Either DataFrameException (CompiledSafe a)
compileClosureSafe expr = case valShapeOf (typeRep @a) of
    SomeValShape shape -> case asBase shape of
        Nothing -> Left (InternalException "Closure.compileClosureSafe: arrow root")
        Just Refl -> do
            (fn, leaves) <- compileSafe Eager EnvSafeNil [] expr (VBase (typeRep @a))
            Right (CompiledSafe (reverse leaves) (\slots i -> fn slots i ()))

compileSafe ::
    forall env t s.
    Mode ->
    EnvLayoutSafe env ->
    [SomeExpr] ->
    Expr t ->
    ValShape t s ->
    Either DataFrameException (SafeFn env s, [SomeExpr])
compileSafe mode env leaves expr shape = case expr of
    Lit v -> baseOnly (\_ _ _ -> Just v) leaves
    Col{} -> leafSafe
    CastWith{} -> leafSafe
    CastExprWith{} -> columnOnlySafe
    Agg{} -> columnOnlySafe
    Over{} -> columnOnlySafe
    RowNumber -> columnOnlySafe
    Unary op (x :: Expr b)
        | canHoist -> leafSafe
        | otherwise -> case asBase shape of
            Nothing -> badBase
            Just Refl -> do
                (cx, ls) <- compileSafe mode env leaves x (VBase (typeRep @b))
                let step = case safeUnaryOf op of
                        Just sf -> \slots i st -> cx slots i st >>= sf
                        Nothing ->
                            let fn = unaryFn op
                             in \slots i st -> fn <$> cx slots i st
                Right (step, ls)
    Binary op (l :: Expr c) (r :: Expr b)
        | canHoist -> leafSafe
        | Just tag <- builtinOf (binaryId op)
        , tag == BAnd || tag == BOr
        , Just Refl <- testEquality (typeRep @c) (typeRep @Bool)
        , Just Refl <- testEquality (typeRep @b) (typeRep @Bool)
        , Just Refl <- testEquality (typeRep @t) (typeRep @Bool) ->
            case asBase shape of
                Nothing -> badBase
                Just Refl -> do
                    let boolBase = VBase (typeRep @Bool)
                    (cl, ls) <- compileSafe mode env leaves l boolBase
                    (cr, ls') <- compileSafe Guarded env ls r boolBase
                    let step slots i st = do
                            b1 <- cl slots i st
                            if tag == BAnd
                                then if b1 then cr slots i st else Just False
                                else if b1 then Just True else cr slots i st
                    Right (step, ls')
        | otherwise -> case asBase shape of
            Nothing -> badBase
            Just Refl -> do
                (cl, ls) <- compileSafe mode env leaves l (VBase (typeRep @c))
                (cr, ls') <- compileSafe mode env ls r (VBase (typeRep @b))
                let step = case safeBinaryOf op of
                        Just sf -> \slots i st -> do
                            xl <- cl slots i st
                            xr <- cr slots i st
                            sf xl xr
                        Nothing ->
                            let fn = binaryFn op
                             in \slots i st ->
                                    fn <$> cl slots i st <*> cr slots i st
                Right (step, ls')
    If c l r
        | canHoist -> leafSafe
        | otherwise -> do
            (cc, ls) <- compileSafe mode env leaves c (VBase (typeRep @Bool))
            (cl, ls') <- compileSafe Guarded env ls l shape
            (cr, ls'') <- compileSafe Guarded env ls' r shape
            let step slots i st = do
                    cond <- cc slots i st
                    if cond then cl slots i st else cr slots i st
            Right (step, ls'')
    Var k -> case lookupVarSafe @t k env shape of
        Just proj -> Right (\_ _ st -> Just (proj st), leaves)
        Nothing ->
            Left
                ( InternalException
                    ("unbound or ill-typed variable " <> T.pack (show expr))
                )
    Lam body -> compileLamSafe expr body shape
    App (f :: Expr (arg -> t)) x -> case valShapeOf (typeRep @arg) of
        SomeValShape sArg -> do
            (cf, ls) <- compileSafe mode env leaves f (VFun sArg shape)
            (cx, ls') <- compileSafe mode env ls x sArg
            let step slots i st = do
                    fn <- cf slots i st
                    arg <- cx slots i st
                    fn arg
            Right (step, ls')
    Prim ref v -> case compilePrimSafe ref v shape of
        Just sv -> Right (\_ _ _ -> Just sv, leaves)
        Nothing ->
            Left
                ( InternalException
                    ("unsupported higher-order primitive " <> T.pack (show ref))
                )
  where
    closedHere = noFreeVars expr
    canHoist = mode == Eager && closedHere
    badBase = Left (InternalException "Closure.compileSafe: unexpected arrow shape")
    baseOnly ::
        SafeFn env t ->
        [SomeExpr] ->
        Either DataFrameException (SafeFn env s, [SomeExpr])
    baseOnly fn ls = case asBase shape of
        Just Refl -> Right (fn, ls)
        Nothing -> badBase
    leafSafe ::
        (Columnable t) => Either DataFrameException (SafeFn env s, [SomeExpr])
    leafSafe = case asBase shape of
        Nothing -> badBase
        Just Refl ->
            let slot = length leaves
                run slots = let read' = reader @t slot slots in \i _ -> Just (read' i)
             in Right (run, SomeExpr expr : leaves)
    columnOnlySafe ::
        (Columnable t) => Either DataFrameException (SafeFn env s, [SomeExpr])
    columnOnlySafe
        | closedHere = leafSafe
        | otherwise =
            Left
                ( InternalException
                    ( "a column operation cannot use a bound variable: "
                        <> T.pack (prettyPrint expr)
                    )
                )
    compileLamSafe ::
        forall arg res.
        (Typeable arg) =>
        Expr (arg -> res) ->
        Expr res ->
        ValShape (arg -> res) s ->
        Either DataFrameException (SafeFn env s, [SomeExpr])
    compileLamSafe _ b' sh = case sh of
        VBase _ -> badBase
        VFun sArg sRes -> do
            (cb, ls) <-
                compileSafe
                    mode
                    (EnvSafeCons (typeRep @arg) sArg env)
                    leaves
                    b'
                    sRes
            Right (\slots i st -> Just (\ !x -> cb slots i (x, st)), ls)

liftTotal :: ValShape t s -> t -> Maybe s
liftTotal (VBase _) v = Just v
liftTotal (VFun (VBase _) sRes) f = Just (liftTotal sRes . f)
liftTotal (VFun (VFun _ _) _) _ = Nothing

compilePrimSafe ::
    forall t s. OpRef PrimId -> t -> ValShape t s -> Maybe s
compilePrimSafe ref v shape =
    liftTotal shape v <|> (builtinOf ref >>= higherOrder)
  where
    higherOrder :: PrimId -> Maybe s
    higherOrder PMap
        | VFun (VFun (VBase trA) (VBase trB)) (VFun (VBase trLA) (VBase trLB)) <- shape
        , TR.App conLA trEA <- trLA
        , Just HRefl <- TR.eqTypeRep conLA (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trEA trA
        , TR.App conLB trEB <- trLB
        , Just HRefl <- TR.eqTypeRep conLB (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trEB trB =
            Just (Just . traverse)
    higherOrder PFilter
        | VFun (VFun (VBase trA) (VBase trBool)) (VFun (VBase trLA1) (VBase trLA2)) <-
            shape
        , Just Refl <- testEquality trBool (typeRep @Bool)
        , TR.App conL trE <- trLA1
        , Just HRefl <- TR.eqTypeRep conL (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trE trA
        , Just Refl <- testEquality trLA1 trLA2 =
            Just (Just . filterM)
    higherOrder PFoldr
        | VFun
            (VFun (VBase trA) (VFun (VBase trB1) (VBase trB2)))
            (VFun (VBase trB3) (VFun (VBase trLA) (VBase trB4))) <-
            shape
        , Just Refl <- testEquality trB1 trB2
        , Just Refl <- testEquality trB1 trB3
        , Just Refl <- testEquality trB1 trB4
        , TR.App conL trE <- trLA
        , Just HRefl <- TR.eqTypeRep conL (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trE trA =
            Just (\step -> Just (Just . foldrM (\x acc -> step x >>= ($ acc))))
    higherOrder PFoldl
        | VFun
            (VFun (VBase trB1) (VFun (VBase trA) (VBase trB2)))
            (VFun (VBase trB3) (VFun (VBase trLA) (VBase trB4))) <-
            shape
        , Just Refl <- testEquality trB1 trB2
        , Just Refl <- testEquality trB1 trB3
        , Just Refl <- testEquality trB1 trB4
        , TR.App conL trE <- trLA
        , Just HRefl <- TR.eqTypeRep conL (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trE trA =
            Just (\step -> Just (Just . foldlM (\acc x -> step acc >>= ($ x))))
    higherOrder PZipWith
        | VFun
            (VFun (VBase trA) (VFun (VBase trB) (VBase trC)))
            (VFun (VBase trLA) (VFun (VBase trLB) (VBase trLC))) <-
            shape
        , TR.App conLA trEA <- trLA
        , Just HRefl <- TR.eqTypeRep conLA (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trEA trA
        , TR.App conLB trEB <- trLB
        , Just HRefl <- TR.eqTypeRep conLB (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trEB trB
        , TR.App conLC trEC <- trLC
        , Just HRefl <- TR.eqTypeRep conLC (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trEC trC =
            Just (\f -> Just (Just . zipWithM (\x y -> f x >>= ($ y))))
    higherOrder PSortOn
        | VFun
            (VFun (VBase (trA :: TypeRep a)) (VBase (trK :: TypeRep k)))
            (VFun (VBase trLA1) (VBase trLA2)) <-
            shape
        , TR.App conL trE <- trLA1
        , Just HRefl <- TR.eqTypeRep conL (typeRep @[])
        , Just HRefl <- TR.eqTypeRep trE trA
        , Just Refl <- testEquality trLA1 trLA2 =
            withTypeable trK (sortOnWith @a @k)
    higherOrder _ = Nothing

    sortOnWith ::
        forall a k.
        (Typeable k) =>
        Maybe ((a -> Maybe k) -> Maybe ([a] -> Maybe [a]))
    sortOnWith = case ordDict @k of
        Just Dict ->
            Just
                ( \f ->
                    Just
                        ( fmap (map snd . L.sortBy (comparing fst))
                            . traverse (\x -> (,x) <$> f x)
                        )
                )
        Nothing -> Nothing

lookupVarSafe ::
    forall t s env.
    (Typeable t) =>
    Int -> EnvLayoutSafe env -> ValShape t s -> Maybe (env -> s)
lookupVarSafe _ EnvSafeNil _ = Nothing
lookupVarSafe 0 (EnvSafeCons tr sArg _) shape = do
    Refl <- testEquality tr (typeRep @t)
    Refl <- shapeEq sArg shape
    Just fst
lookupVarSafe k (EnvSafeCons _ _ rest) shape
    | k > 0 = (. snd) <$> lookupVarSafe @t (k - 1) rest shape
    | otherwise = Nothing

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
