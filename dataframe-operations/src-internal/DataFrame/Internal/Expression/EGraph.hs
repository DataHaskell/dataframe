{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveTraversable #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

-- | Internal e-graph lowering, analysis, rewrite rules, and extraction.
module DataFrame.Internal.Expression.EGraph (
    Ruleset (..),
    ExprCost (..),
    OptimizeParams (..),
    optimizeTypedExpr,
    optimizeOpenExpr,
    equivTypedExpr,
) where

import Control.Applicative ((<|>))
import Control.Monad (forM_, guard, unless, when)
import Data.Bits (Bits (..), FiniteBits (..))
import qualified Data.Char as Char
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.IntMap.Strict as IM
import Data.Kind (Type)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe, isJust)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Time (Day, UTCTime)
import Data.Type.Equality (testEquality, (:~:) (Refl), (:~~:) (HRefl))
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Float (
    castDoubleToWord64,
    castFloatToWord32,
    castWord32ToFloat,
    castWord64ToDouble,
 )
import Text.Read (readMaybe)
import Type.Reflection (
    SomeTypeRep (..),
    TypeRep,
    Typeable,
    eqTypeRep,
    typeRep,
    typeRepKind,
    withTypeable,
 )

import Data.Equality.Analysis (Analysis (..))
import Data.Equality.Extraction (CostFunction, costOnly, extractBest)
import Data.Equality.Graph (
    ClassId,
    EClass (..),
    ENode (..),
    find,
 )
import qualified Data.Equality.Graph as EG
import Data.Equality.Graph.Internal (EGraph (classes))
import Data.Equality.Graph.Lens ((^.), _class, _data, _memo)
import Data.Equality.Graph.Monad (
    EGraphM,
    add,
    egraph,
    get,
    gets,
    merge,
    rebuild,
    represent,
 )
import Data.Equality.Graph.Nodes (sizeNM)
import Data.Equality.Matching (
    Match (..),
    Pattern (..),
    VarsState,
    compileToQuery,
    eGraphToDatabase,
    ematch,
    findVarName,
    pat,
 )
import Data.Equality.Matching.Database (
    Database,
    Query,
    Subst,
    Var,
    lookupSubst,
 )
import Data.Equality.Saturation (Fix (..), Rewrite (..), RewriteCondition, cata)
import Data.Equality.Saturation.Scheduler (
    BackoffScheduler (..),
    Scheduler (..),
 )

import DataFrame.Expression.Operators (
    ifThenElse,
    (.&&.),
    (./=.),
    (.<.),
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
    (.||.),
 )
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (..),
    ColRead (..),
    Expr (..),
    OpRef (..),
    PrimId (..),
    UnOpId (..),
    UnaryOp (..),
    binOpName,
    builtinOf,
    normalize,
    primName,
    unOpName,
 )
import DataFrame.Internal.Expression.Intervals (
    Interval (..),
    IntervalSet (..),
    IntervalVal (..),
    flipCmpOp,
    fromIntervalVal,
    intervalValComplement,
    intervalValFromCmp,
    intervalValIntersect,
    intervalValIsEmpty,
    intervalValIsFull,
    intervalValIsTotalOrd,
    intervalValMember,
    intervalValSingleCmp,
    intervalValUnion,
 )
import DataFrame.Internal.Expression.OpId (binOpOfCmp, cmpOpOf)
import DataFrame.Internal.Expression.Reflect (
    Dict (..),
    bitsDict,
    floatingDict,
    fracDict,
    integralDict,
    numDict,
    ordDict,
    readDict,
 )

-- | Choice of rewrite axioms used during equality saturation.
data Ruleset
    = -- | Semantics-preserving laws valid across all inputs (incl. NaN/Inf).
      SoundRules
    | -- | Adds real-field associativity, distributivity, and cancellation.
      FastMathRules
    deriving (Eq, Ord, Show)

-- | Objective minimized when extracting the best equivalent expression.
data ExprCost
    = -- | Minimize total AST node count (with higher cost on list passes).
      AstSize
    | -- | Minimize expression tree height.
      DepthCost
    | -- | Custom operator weights by display name; unlisted ops cost 1.
      WeightedOps ![(T.Text, Int)]
    deriving (Eq, Ord, Show)

-- | Internal saturation hyperparameters.
data OptimizeParams = OptimizeParams
    { opRuleset :: !Ruleset
    , opCost :: !ExprCost
    , opMaxIters :: !Int
    , opNodeLimit :: !Int
    , opMatchLimit :: !Int
    , opBanLength :: !Int
    }
    deriving (Eq, Ord, Show)

-- | Total Ord wrapper for scalar and list literals in the e-graph.
data LitVal
    = LInt !Int
    | LInt8 !Int8
    | LInt16 !Int16
    | LInt32 !Int32
    | LInt64 !Int64
    | LInteger !Integer
    | LWord !Word
    | LWord8 !Word8
    | LWord16 !Word16
    | LWord32 !Word32
    | LWord64 !Word64
    | LDouble !Word64
    | LFloat !Word32
    | LBool !Bool
    | LText !T.Text
    | LChar !Char
    | LList ![LitVal]
    deriving (Eq, Ord, Show)

-- | Base functor of DataFrame expressions for hegg.
data ExprF child
    = ECol !SomeTypeRep !T.Text
    | ELit !SomeTypeRep !LitVal
    | EUnary !SomeTypeRep !SomeTypeRep !UnOpId child
    | EBinary !SomeTypeRep !SomeTypeRep !SomeTypeRep !BinOpId child child
    | EIf !SomeTypeRep child child child
    | EVar !SomeTypeRep !Int
    | ELam !SomeTypeRep !SomeTypeRep child
    | EApp !SomeTypeRep !SomeTypeRep child child
    | EPrim !SomeTypeRep !PrimId
    | EOpaque !SomeTypeRep !Int [child]
    deriving (Eq, Ord, Show, Functor, Foldable, Traversable)

-- | Existential expression wrapper without Columnable restriction (for Lam).
data AnyExpr where
    AnyExpr :: (Typeable a) => Expr a -> AnyExpr

-- | Captured Columnable witness for a concrete runtime TypeRep.
data ColDict where
    ColDict :: (Typeable a, Columnable a) => TypeRep a -> ColDict

-- | Rebuilder for opaque nodes (UDFs, aggregations, windows, custom literals).
newtype OpaqueBuilder = OpaqueBuilder ([AnyExpr] -> Maybe AnyExpr)

-- | Side-table preserving opaque closures and Columnable witnesses.
data SideTable = SideTable
    { stNextId :: !Int
    , stOpaque :: !(IM.IntMap OpaqueBuilder)
    , stColDicts :: !(M.Map SomeTypeRep ColDict)
    }

emptySideTable :: SideTable
emptySideTable = SideTable 0 IM.empty baseColDicts

-- | Pre-populated Columnable witnesses for built-in scalar and list types.
baseColDicts :: M.Map SomeTypeRep ColDict
baseColDicts =
    M.fromList
        [ entry @Int
        , entry @Int8
        , entry @Int16
        , entry @Int32
        , entry @Int64
        , entry @Integer
        , entry @Word
        , entry @Word8
        , entry @Word16
        , entry @Word32
        , entry @Word64
        , entry @Double
        , entry @Float
        , entry @Bool
        , entry @Char
        , entry @T.Text
        , entry @String
        , entry @Day
        , entry @[Int]
        , entry @[Double]
        , entry @[Bool]
        , entry @[T.Text]
        , entry @(Maybe Int)
        , entry @(Maybe Double)
        , entry @(Maybe Bool)
        , entry @(Maybe T.Text)
        ]
  where
    entry :: forall a. (Typeable a, Columnable a) => (SomeTypeRep, ColDict)
    entry = (SomeTypeRep (typeRep @a), ColDict (typeRep @a))

-- | Pure state carrier for expression lowering without extra package deps.
newtype Lower a = Lower {runLower :: SideTable -> (a, SideTable)}

instance Functor Lower where
    fmap f (Lower g) = Lower $ \s -> let (!a, !s') = g s in (f a, s')

instance Applicative Lower where
    pure a = Lower (a,)
    Lower gf <*> Lower gx = Lower $ \s ->
        let (!f, !s1) = gf s
            (!x, !s2) = gx s1
         in (f x, s2)

instance Monad Lower where
    Lower gx >>= k = Lower $ \s ->
        let (!x, !s1) = gx s
         in runLower (k x) s1

recordCol :: forall a. (Typeable a, Columnable a) => Lower ()
recordCol = Lower $ \st ->
    let tr = SomeTypeRep (typeRep @a)
        !st' = st{stColDicts = M.insert tr (ColDict (typeRep @a)) (stColDicts st)}
     in ((), st')

allocOpaque :: OpaqueBuilder -> Lower Int
allocOpaque b = Lower $ \st ->
    let oid = stNextId st
        !st' = st{stNextId = oid + 1, stOpaque = IM.insert oid b (stOpaque st)}
     in (oid, st')

-- | E-class analysis tracking constant values, nonzero status, binders, and
data ExprInfo = ExprInfo
    { eiConst :: !(Maybe (SomeTypeRep, LitVal))
    , eiNonZero :: !Bool
    , eiNonNegative :: !Bool
    , eiFreeVars :: !Int
    , eiCol :: !(Maybe (SomeTypeRep, T.Text))
    , eiDomain :: !(Maybe (SomeTypeRep, T.Text, [Interval IntervalVal]))
    }
    deriving (Eq, Show)

instance Analysis ExprInfo ExprF where
    makeA = evalExprInfo
    joinA a b =
        ExprInfo
            { eiConst = eiConst a <|> eiConst b
            , eiNonZero = eiNonZero a || eiNonZero b
            , eiNonNegative = eiNonNegative a || eiNonNegative b
            , eiFreeVars = min (eiFreeVars a) (eiFreeVars b)
            , eiCol = eiCol a <|> eiCol b
            , eiDomain = eiDomain a <|> eiDomain b
            }
    modifyA cl eg0 =
        let cid = find cl eg0
            info = eg0 ^. _class cid . _data
            clsNodes = eClassNodes (eg0 ^. _class cid)
         in case eiConst info of
                Just (tr, lv) ->
                    injectFix
                        (Fix (ELit tr lv))
                        (== Node (ELit tr lv))
                        cid
                        clsNodes
                        eg0
                Nothing -> maybe eg0 (injectDomain cid clsNodes eg0) (eiDomain info)

injectDomain ::
    ClassId ->
    S.Set (ENode ExprF) ->
    EGraph ExprInfo ExprF ->
    (SomeTypeRep, T.Text, [Interval IntervalVal]) ->
    EGraph ExprInfo ExprF
injectDomain cid clsNodes eg0 (ctr, cname, ivs)
    | intervalValIsEmpty ivs =
        injectFix
            (Fix (ELit boolTR (LBool False)))
            (== Node (ELit boolTR (LBool False)))
            cid
            clsNodes
            eg0
    | intervalValIsTotalOrd ctr && intervalValIsFull ivs =
        injectFix
            (Fix (ELit boolTR (LBool True)))
            (== Node (ELit boolTR (LBool True)))
            cid
            clsNodes
            eg0
    | Just (cmp, iv) <- intervalValSingleCmp (intervalValIsTotalOrd ctr) ivs
    , Just lv <- intervalValToLitVal iv =
        let binOp = binOpOfCmp cmp
            hasOp (Node (EBinary _ _ _ op _ _)) = op == binOp
            hasOp _ = False
         in injectFix
                ( Fix
                    ( EBinary
                        boolTR
                        ctr
                        ctr
                        binOp
                        (Fix (ECol ctr cname))
                        (Fix (ELit ctr lv))
                    )
                )
                hasOp
                cid
                clsNodes
                eg0
    | otherwise =
        let hasIntervals (Node (EUnary _ _ (UInIntervals rs) _)) = rs == ivs
            hasIntervals _ = False
         in injectFix
                (Fix (EUnary boolTR ctr (UInIntervals ivs) (Fix (ECol ctr cname))))
                hasIntervals
                cid
                clsNodes
                eg0

injectFix ::
    Fix ExprF ->
    (ENode ExprF -> Bool) ->
    ClassId ->
    S.Set (ENode ExprF) ->
    EGraph ExprInfo ExprF ->
    EGraph ExprInfo ExprF
injectFix fixExpr already cid clsNodes eg
    | any already (S.toList clsNodes) = eg
    | otherwise =
        let (newC, eg1) = EG.represent fixExpr eg
            (_, eg2) = EG.merge cid newC eg1
         in eg2

litValToIntervalVal :: LitVal -> Maybe IntervalVal
litValToIntervalVal lv = case lv of
    LInt x -> Just (IVInt x)
    LInt8 x -> Just (IVInt8 x)
    LInt16 x -> Just (IVInt16 x)
    LInt32 x -> Just (IVInt32 x)
    LInt64 x -> Just (IVInt64 x)
    LInteger x -> Just (IVInteger x)
    LWord x -> Just (IVWord x)
    LWord8 x -> Just (IVWord8 x)
    LWord16 x -> Just (IVWord16 x)
    LWord32 x -> Just (IVWord32 x)
    LWord64 x -> Just (IVWord64 x)
    LDouble w ->
        let d = castWord64ToDouble w
         in if isNaN d
                then Nothing
                else Just (IVDouble (castDoubleToWord64 (if d == 0 then 0 else d)))
    LFloat w ->
        let f = castWord32ToFloat w
         in if isNaN f
                then Nothing
                else Just (IVFloat (castFloatToWord32 (if f == 0 then 0 else f)))
    LChar x -> Just (IVChar x)
    LText x -> Just (IVText x)
    LBool _ -> Nothing
    LList _ -> Nothing

intervalValToLitVal :: IntervalVal -> Maybe LitVal
intervalValToLitVal iv = case iv of
    IVInt x -> Just (LInt x)
    IVInt8 x -> Just (LInt8 x)
    IVInt16 x -> Just (LInt16 x)
    IVInt32 x -> Just (LInt32 x)
    IVInt64 x -> Just (LInt64 x)
    IVInteger x -> Just (LInteger x)
    IVWord x -> Just (LWord x)
    IVWord8 x -> Just (LWord8 x)
    IVWord16 x -> Just (LWord16 x)
    IVWord32 x -> Just (LWord32 x)
    IVWord64 x -> Just (LWord64 x)
    IVDouble w -> Just (LDouble w)
    IVFloat w -> Just (LFloat w)
    IVChar x -> Just (LChar x)
    IVText x -> Just (LText x)

intervalValTypeRep :: IntervalVal -> SomeTypeRep
intervalValTypeRep iv = case iv of
    IVInt{} -> intTR
    IVInt8{} -> SomeTypeRep (typeRep @Int8)
    IVInt16{} -> SomeTypeRep (typeRep @Int16)
    IVInt32{} -> SomeTypeRep (typeRep @Int32)
    IVInt64{} -> SomeTypeRep (typeRep @Int64)
    IVInteger{} -> SomeTypeRep (typeRep @Integer)
    IVWord{} -> SomeTypeRep (typeRep @Word)
    IVWord8{} -> SomeTypeRep (typeRep @Word8)
    IVWord16{} -> SomeTypeRep (typeRep @Word16)
    IVWord32{} -> SomeTypeRep (typeRep @Word32)
    IVWord64{} -> SomeTypeRep (typeRep @Word64)
    IVDouble{} -> doubleTR
    IVFloat{} -> SomeTypeRep (typeRep @Float)
    IVChar{} -> SomeTypeRep (typeRep @Char)
    IVText{} -> textTR

evalDomainUnary ::
    SomeTypeRep ->
    SomeTypeRep ->
    UnOpId ->
    ExprInfo ->
    Maybe (SomeTypeRep, T.Text, [Interval IntervalVal])
evalDomainUnary trOut trIn op x = case op of
    UNot | trOut == boolTR && trIn == boolTR -> do
        (ctr, cname, ivs) <- eiDomain x
        ivs' <- intervalValComplement ctr ivs
        pure (ctr, cname, ivs')
    UInIntervals rs | trOut == boolTR -> do
        (ctr, cname) <- eiCol x
        guard (ctr == trIn)
        pure (ctr, cname, rs)
    _ -> Nothing

evalDomainBinary ::
    SomeTypeRep ->
    SomeTypeRep ->
    SomeTypeRep ->
    BinOpId ->
    ExprInfo ->
    ExprInfo ->
    Maybe (SomeTypeRep, T.Text, [Interval IntervalVal])
evalDomainBinary trOut trL trR op l r
    | trOut == boolTR && trL == trR
    , Just cmp <- cmpOpOf op =
        fromLR cmp <|> fromRL cmp
    | trOut == boolTR && trL == boolTR && trR == boolTR && op == BAnd =
        case (eiDomain l, eiDomain r) of
            (Just (ctr1, n1, d1), Just (ctr2, n2, d2))
                | ctr1 == ctr2 && n1 == n2 ->
                    (ctr1,n1,) <$> intervalValIntersect ctr1 d1 d2
            _ -> case (eiConst l, eiConst r) of
                (Just (_, LBool True), _) -> eiDomain r
                (_, Just (_, LBool True)) -> eiDomain l
                _ -> Nothing
    | trOut == boolTR && trL == boolTR && trR == boolTR && op == BOr =
        case (eiDomain l, eiDomain r) of
            (Just (ctr1, n1, d1), Just (ctr2, n2, d2))
                | ctr1 == ctr2 && n1 == n2 ->
                    (ctr1,n1,) <$> intervalValUnion ctr1 d1 d2
            _ -> case (eiConst l, eiConst r) of
                (Just (_, LBool False), _) -> eiDomain r
                (_, Just (_, LBool False)) -> eiDomain l
                _ -> Nothing
    | otherwise = Nothing
  where
    fromLR cmp = do
        (ctr, cname) <- eiCol l
        guard (ctr == trL)
        (_, rl) <- eiConst r
        iv <- litValToIntervalVal rl
        ivs <- intervalValFromCmp ctr cmp iv
        pure (ctr, cname, ivs)
    fromRL cmp = do
        (_, ll) <- eiConst l
        (ctr, cname) <- eiCol r
        guard (ctr == trR)
        iv <- litValToIntervalVal ll
        ivs <- intervalValFromCmp ctr (flipCmpOp cmp) iv
        pure (ctr, cname, ivs)

evalExprInfo :: ExprF ExprInfo -> ExprInfo
evalExprInfo node = case node of
    ECol tr name -> ExprInfo Nothing False False 0 (Just (tr, name)) Nothing
    ELit tr lv ->
        ExprInfo
            (Just (tr, lv))
            (litIsNonZero lv)
            (litIsNonNegative lv)
            0
            Nothing
            Nothing
    EVar _ k -> ExprInfo Nothing False False (max 0 k + 1) Nothing Nothing
    ELam _ _ b -> ExprInfo Nothing False False (max 0 (eiFreeVars b - 1)) Nothing Nothing
    EApp _ _ f x ->
        ExprInfo Nothing False False (max (eiFreeVars f) (eiFreeVars x)) Nothing Nothing
    EPrim{} -> ExprInfo Nothing False False 0 Nothing Nothing
    EOpaque _ _ xs ->
        ExprInfo
            Nothing
            False
            False
            (L.foldl' max 0 (map eiFreeVars xs))
            Nothing
            Nothing
    EUnary trOut trIn op x ->
        let fv = eiFreeVars x
            folded = do
                (_, lv) <- eiConst x
                lv' <- foldUnOp trOut op lv
                pure (trOut, lv')
            nonNeg =
                op `elem` [UAbs, URelu, UTextLength, UListLength]
                    || maybe False (litIsNonNegative . snd) folded
            nonZero = maybe False (litIsNonZero . snd) folded
         in ExprInfo folded nonZero nonNeg fv Nothing (evalDomainUnary trOut trIn op x)
    EBinary trOut trL trR op l r ->
        let fv = max (eiFreeVars l) (eiFreeVars r)
            folded = do
                (_, ll) <- eiConst l
                (_, rl) <- eiConst r
                lv' <- foldBinOp trOut op ll rl
                pure (trOut, lv')
            nonZero = maybe False (litIsNonZero . snd) folded
            nonNeg = maybe False (litIsNonNegative . snd) folded
         in ExprInfo
                folded
                nonZero
                nonNeg
                fv
                Nothing
                (evalDomainBinary trOut trL trR op l r)
    EIf _ c t e ->
        let fv = max (eiFreeVars c) (max (eiFreeVars t) (eiFreeVars e))
         in case eiConst c of
                Just (_, LBool True) -> t{eiFreeVars = fv}
                Just (_, LBool False) -> e{eiFreeVars = fv}
                _ ->
                    ExprInfo
                        Nothing
                        (eiNonZero t && eiNonZero e)
                        (eiNonNegative t && eiNonNegative e)
                        fv
                        Nothing
                        Nothing

litIsNonZero :: LitVal -> Bool
litIsNonZero lv = case lv of
    LInt x -> x /= 0
    LInt8 x -> x /= 0
    LInt16 x -> x /= 0
    LInt32 x -> x /= 0
    LInt64 x -> x /= 0
    LInteger x -> x /= 0
    LWord x -> x /= 0
    LWord8 x -> x /= 0
    LWord16 x -> x /= 0
    LWord32 x -> x /= 0
    LWord64 x -> x /= 0
    LDouble w ->
        let d = castWord64ToDouble w
         in not (isNaN d) && not (isInfinite d) && d /= 0
    LFloat w ->
        let f = castWord32ToFloat w
         in not (isNaN f) && not (isInfinite f) && f /= 0
    _ -> False

litIsNonNegative :: LitVal -> Bool
litIsNonNegative lv = case lv of
    LInt x -> x >= 0
    LInt8 x -> x >= 0
    LInt16 x -> x >= 0
    LInt32 x -> x >= 0
    LInt64 x -> x >= 0
    LInteger x -> x >= 0
    LWord{} -> True
    LWord8{} -> True
    LWord16{} -> True
    LWord32{} -> True
    LWord64{} -> True
    LDouble w ->
        let d = castWord64ToDouble w
         in not (isNaN d) && d >= 0
    LFloat w ->
        let f = castWord32ToFloat w
         in not (isNaN f) && f >= 0
    _ -> False

-- | Optimize a Columnable DataFrame expression via equality saturation.
optimizeTypedExpr :: (Columnable a) => OptimizeParams -> Expr a -> Expr a
optimizeTypedExpr params expr0 =
    let normed = normalize expr0
     in maybe normed normalize (optimizeOpenExpr params normed)

-- | Optimize any Typeable expression (including open Lam bodies).
optimizeOpenExpr ::
    forall a. (Typeable a) => OptimizeParams -> Expr a -> Maybe (Expr a)
optimizeOpenExpr params expr0 = do
    let (lowered, st) = runLower (lowerExpr expr0) emptySideTable
        activeTypes = collectTypes [lowered]
        rules = rulesFor (opRuleset params) st activeTypes
        sched = BackoffScheduler (opMatchLimit params) (opBanLength params)
        costFn = buildCostFn (opCost params)
        (bestFix, _) = egraph $ do
            root <- represent lowered
            saturateBounded (opMaxIters params) (opNodeLimit params) sched rules
            gets (\g -> extractBest g costFn root)
    AnyExpr (reified :: Expr b) <- reifyAny st bestFix
    Refl <- testEquality (typeRep @a) (typeRep @b)
    pure reified

-- | Check whether two expressions prove equivalent under equality saturation.
equivTypedExpr ::
    forall a. (Typeable a) => OptimizeParams -> Expr a -> Expr a -> Bool
equivTypedExpr params lhs0 rhs0 =
    let lhsN = normalize lhs0
        rhsN = normalize rhs0
        ((lFix, rFix), st) =
            runLower ((,) <$> lowerExpr lhsN <*> lowerExpr rhsN) emptySideTable
        activeTypes = collectTypes [lFix, rFix]
        rules = rulesFor (opRuleset params) st activeTypes
        sched = BackoffScheduler (opMatchLimit params) (opBanLength params)
        ((c1, c2), eg) = egraph $ do
            i1 <- represent lFix
            i2 <- represent rFix
            when (i1 /= i2) $
                saturateBounded
                    (opMaxIters params)
                    (opNodeLimit params)
                    sched
                    rules
            pure (i1, i2)
     in find c1 eg == find c2 eg

-- | Bounded saturation loop stopping on fixpoint, max iterations, or node cap.
saturateBounded ::
    Int ->
    Int ->
    BackoffScheduler ->
    [Rewrite ExprInfo ExprF] ->
    EGraphM ExprInfo ExprF ()
saturateBounded maxIters nodeCap sched rewrites = go 0 IM.empty
  where
    compiled =
        [ (rwId, rw, extractQuery rw)
        | (rwId, rw) <- zip [1 ..] rewrites
        ]
    extractQuery (rw :| _) = extractQuery rw
    extractQuery (lhs := _) = compileToQuery lhs
    extractQuery (lhs :=> _) = compileToQuery lhs
    go !iter !stats
        | iter >= maxIters = pure ()
        | otherwise = do
            egr <- get
            let beforeNodes = sizeNM (egr ^. _memo)
                beforeClasses = IM.size (classes egr)
            unless (beforeNodes >= nodeCap) $ do
                let db = eGraphToDatabase egr
                    (!matches, !newStats) =
                        L.foldl'
                            (stepRule db iter)
                            ([], stats)
                            compiled
                forM_ matches applyMatch
                rebuild
                afterEgr <- get
                let afterNodes = sizeNM (afterEgr ^. _memo)
                    afterClasses = IM.size (classes afterEgr)
                    unchanged =
                        afterNodes == beforeNodes
                            && afterClasses == beforeClasses
                unless (unchanged || afterNodes >= nodeCap) $
                    go (iter + 1) newStats
    stepRule ::
        Database ExprF ->
        Int ->
        ( [(Rewrite ExprInfo ExprF, Match, VarsState)]
        , IM.IntMap (Stat ExprF BackoffScheduler)
        ) ->
        (Int, Rewrite ExprInfo ExprF, ((Query ExprF, Var), VarsState)) ->
        ( [(Rewrite ExprInfo ExprF, Match, VarsState)]
        , IM.IntMap (Stat ExprF BackoffScheduler)
        )
    stepRule db iter (!acc, !stMap) (rwId, rw, (q, vss)) =
        case IM.lookup rwId stMap of
            Just s | isBanned @ExprF @BackoffScheduler iter s -> (acc, stMap)
            cur ->
                let ms = ematch db q
                    stMap' = updateStats sched iter rwId rw cur stMap ms
                    tagged = [(rw, m, vss) | m <- ms]
                 in (tagged ++ acc, stMap')
    applyMatch ::
        (Rewrite ExprInfo ExprF, Match, VarsState) -> EGraphM ExprInfo ExprF ()
    applyMatch (rw :| cond, m@(Match subst _), vss) = do
        egr <- get
        when (cond vss subst egr) $ applyMatch (rw, m, vss)
    applyMatch (_ := VariablePattern v, Match subst eclass, vss) =
        case lookupSubst (findVarName vss v) subst of
            Nothing -> pure ()
            Just n -> do
                _ <- merge n eclass
                pure ()
    applyMatch (_ := NonVariablePattern rhs, Match subst eclass, vss) = do
        eclass' <- reprPat vss subst rhs
        _ <- merge eclass eclass'
        pure ()
    applyMatch (_ :=> _, _, _) = pure ()
    reprPat ::
        VarsState -> Subst -> ExprF (Pattern ExprF) -> EGraphM ExprInfo ExprF ClassId
    reprPat vss subst node = do
        nodeIds <- traverse resolveChild node
        add (Node nodeIds)
      where
        resolveChild (VariablePattern v) =
            case lookupSubst (findVarName vss v) subst of
                Nothing -> error "EGraph.reprPat: unbound pattern variable"
                Just cid -> pure cid
        resolveChild (NonVariablePattern p) = reprPat vss subst p

-- | Build an extraction cost function from 'ExprCost'.
buildCostFn :: ExprCost -> CostFunction anl ExprF Int
buildCostFn mode = costOnly $ case mode of
    AstSize -> \node -> nodeWeight AstSize node + sum node
    DepthCost -> \node -> 1 + foldr max 0 node
    WeightedOps ws ->
        let wMap = M.fromList ws
         in \node -> lookupWeight wMap node + sum node

nodeWeight :: ExprCost -> ExprF a -> Int
nodeWeight _ node = case node of
    EPrim _ PMap -> 6
    EPrim _ PFilter -> 6
    EPrim _ PFoldl -> 4
    EPrim _ PFoldr -> 4
    EUnary _ _ (UInIntervals _) _ -> 3
    _ -> 1

lookupWeight :: M.Map T.Text Int -> ExprF a -> Int
lookupWeight wMap node = case node of
    EUnary _ _ op _ -> fromMaybe 1 (M.lookup (unOpName op) wMap)
    EBinary _ _ _ op _ _ ->
        fromMaybe 1 (M.lookup (binOpName op) wMap <|> symLookup op wMap)
    EPrim _ p -> fromMaybe 6 (M.lookup (primName p) wMap)
    EIf{} -> fromMaybe 1 (M.lookup "if" wMap)
    _ -> 1
  where
    symLookup op m = do
        sym <- binOpSymbol op
        M.lookup sym m

binOpSymbol :: BinOpId -> Maybe T.Text
binOpSymbol op = case op of
    BAdd -> Just "+"
    BSub -> Just "-"
    BMult -> Just "*"
    BDivide -> Just "/"
    BPow -> Just "^"
    BEq -> Just "=="
    BNeq -> Just "/="
    BLt -> Just "<"
    BLeq -> Just "<="
    BGt -> Just ">"
    BGeq -> Just ">="
    BAnd -> Just "&&"
    BOr -> Just "||"
    BBitAnd -> Just "&"
    BBitOr -> Just "|"
    BBitXor -> Just "xor"
    BShiftL -> Just "<<"
    BShiftR -> Just ">>"
    BConcat -> Just "++"
    _ -> Nothing

-- | Lower any Typeable Expr into Fix ExprF, recording opaque nodes.
lowerExpr :: forall a. (Typeable a) => Expr a -> Lower (Fix ExprF)
lowerExpr expr = case expr of
    ColWith ExactCol name -> do
        recordCol @a
        pure (Fix (ECol (SomeTypeRep (typeRep @a)) name))
    ColWith (DecodeCol _ _) _ -> do
        recordCol @a
        lowerOpaque0 expr
    Lit v -> do
        recordCol @a
        let tr = SomeTypeRep (typeRep @a)
        case toLitVal v of
            Just lv -> pure (Fix (ELit tr lv))
            Nothing -> lowerOpaque0 expr
    Unary (op :: op b a) (x :: Expr b) -> do
        recordCol @a
        recordCol @b
        cx <- lowerExpr x
        let trOut = SomeTypeRep (typeRep @a)
            trIn = SomeTypeRep (typeRep @b)
        case builtinOf (unaryId op) of
            Just uid
                | canReifyUnOp uid trIn trOut ->
                    pure (Fix (EUnary trOut trIn uid cx))
            _ -> do
                oid <- allocOpaque $ OpaqueBuilder $ \case
                    [AnyExpr (x' :: Expr b')] -> do
                        Refl <- testEquality (typeRep @b) (typeRep @b')
                        pure (AnyExpr (Unary op x'))
                    _ -> Nothing
                pure (Fix (EOpaque trOut oid [cx]))
    Binary (op :: op c b a) (l :: Expr c) (r :: Expr b) -> do
        recordCol @a
        recordCol @b
        recordCol @c
        cl <- lowerExpr l
        cr <- lowerExpr r
        let trOut = SomeTypeRep (typeRep @a)
            trL = SomeTypeRep (typeRep @c)
            trR = SomeTypeRep (typeRep @b)
        case builtinOf (binaryId op) of
            Just bid
                | canReifyBinOp bid trL trR trOut ->
                    pure (Fix (EBinary trOut trL trR bid cl cr))
            _ -> do
                oid <- allocOpaque $ OpaqueBuilder $ \case
                    [AnyExpr (l' :: Expr c'), AnyExpr (r' :: Expr b')] -> do
                        Refl <- testEquality (typeRep @c) (typeRep @c')
                        Refl <- testEquality (typeRep @b) (typeRep @b')
                        pure (AnyExpr (Binary op l' r'))
                    _ -> Nothing
                pure (Fix (EOpaque trOut oid [cl, cr]))
    If c t e -> do
        recordCol @a
        recordCol @Bool
        cc <- lowerExpr c
        ct <- lowerExpr t
        ce <- lowerExpr e
        pure (Fix (EIf (SomeTypeRep (typeRep @a)) cc ct ce))
    Var k -> pure (Fix (EVar (SomeTypeRep (typeRep @a)) k))
    Lam body ->
        let lowerLam ::
                forall arg res.
                (Typeable arg, Typeable res) =>
                Expr (arg -> res) ->
                Expr res ->
                Lower (Fix ExprF)
            lowerLam _ b' = do
                cb <- lowerExpr b'
                pure
                    ( Fix
                        ( ELam
                            (SomeTypeRep (typeRep @a))
                            (SomeTypeRep (typeRep @arg))
                            cb
                        )
                    )
         in lowerLam expr body
    App (f :: Expr (arg -> a)) (x :: Expr arg) -> do
        cf <- lowerExpr f
        cx <- lowerExpr x
        pure
            ( Fix
                ( EApp
                    (SomeTypeRep (typeRep @a))
                    (SomeTypeRep (typeRep @arg))
                    cf
                    cx
                )
            )
    Prim ref _ ->
        let tr = SomeTypeRep (typeRep @a)
         in case builtinOf ref of
                Just pid
                    | isJust (reifyPrim emptySideTable tr pid) ->
                        pure (Fix (EPrim tr pid))
                _ -> lowerOpaque0 expr
    Aggregation strat (x :: Expr b) -> do
        recordCol @a
        recordCol @b
        cx <- lowerExpr x
        oid <- allocOpaque $ OpaqueBuilder $ \case
            [AnyExpr (x' :: Expr b')] -> do
                Refl <- testEquality (typeRep @b) (typeRep @b')
                pure (AnyExpr (Aggregation strat x'))
            _ -> Nothing
        pure (Fix (EOpaque (SomeTypeRep (typeRep @a)) oid [cx]))
    Scan strat (x :: Expr b) -> do
        recordCol @a
        recordCol @b
        cx <- lowerExpr x
        oid <- allocOpaque $ OpaqueBuilder $ \case
            [AnyExpr (x' :: Expr b')] -> do
                Refl <- testEquality (typeRep @b) (typeRep @b')
                pure (AnyExpr (Scan strat x'))
            _ -> Nothing
        pure (Fix (EOpaque (SomeTypeRep (typeRep @a)) oid [cx]))
    Over keys (x :: Expr a) -> do
        recordCol @a
        cx <- lowerExpr x
        oid <- allocOpaque $ OpaqueBuilder $ \case
            [AnyExpr (x' :: Expr a')] -> do
                Refl <- testEquality (typeRep @a) (typeRep @a')
                pure (AnyExpr (Over keys x'))
            _ -> Nothing
        pure (Fix (EOpaque (SomeTypeRep (typeRep @a)) oid [cx]))

lowerOpaque0 :: forall a. (Typeable a) => Expr a -> Lower (Fix ExprF)
lowerOpaque0 expr = do
    oid <- allocOpaque $ OpaqueBuilder $ \case
        [] -> Just (AnyExpr expr)
        _ -> Nothing
    pure (Fix (EOpaque (SomeTypeRep (typeRep @a)) oid []))

toLitVal :: forall a. (Typeable a) => a -> Maybe LitVal
toLitVal v
    | Just Refl <- testEquality tr (typeRep @Int) = Just (LInt v)
    | Just Refl <- testEquality tr (typeRep @Int8) = Just (LInt8 v)
    | Just Refl <- testEquality tr (typeRep @Int16) = Just (LInt16 v)
    | Just Refl <- testEquality tr (typeRep @Int32) = Just (LInt32 v)
    | Just Refl <- testEquality tr (typeRep @Int64) = Just (LInt64 v)
    | Just Refl <- testEquality tr (typeRep @Integer) = Just (LInteger v)
    | Just Refl <- testEquality tr (typeRep @Word) = Just (LWord v)
    | Just Refl <- testEquality tr (typeRep @Word8) = Just (LWord8 v)
    | Just Refl <- testEquality tr (typeRep @Word16) = Just (LWord16 v)
    | Just Refl <- testEquality tr (typeRep @Word32) = Just (LWord32 v)
    | Just Refl <- testEquality tr (typeRep @Word64) = Just (LWord64 v)
    | Just Refl <- testEquality tr (typeRep @Double) =
        Just (LDouble (castDoubleToWord64 v))
    | Just Refl <- testEquality tr (typeRep @Float) =
        Just (LFloat (castFloatToWord32 v))
    | Just Refl <- testEquality tr (typeRep @Bool) = Just (LBool v)
    | Just Refl <- testEquality tr (typeRep @T.Text) = Just (LText v)
    | Just Refl <- testEquality tr (typeRep @Char) = Just (LChar v)
    | Just Refl <- testEquality tr (typeRep @[Int]) =
        Just (LList (map LInt v))
    | Just Refl <- testEquality tr (typeRep @[Double]) =
        Just (LList (map (LDouble . castDoubleToWord64) v))
    | Just Refl <- testEquality tr (typeRep @[Bool]) =
        Just (LList (map LBool v))
    | Just Refl <- testEquality tr (typeRep @[T.Text]) =
        Just (LList (map LText v))
    | otherwise = Nothing
  where
    tr = typeRep @a

fromLitVal :: SomeTypeRep -> LitVal -> Maybe AnyExpr
fromLitVal tr lv = case lv of
    LInt x -> check (Lit x)
    LInt8 x -> check (Lit x)
    LInt16 x -> check (Lit x)
    LInt32 x -> check (Lit x)
    LInt64 x -> check (Lit x)
    LInteger x -> check (Lit x)
    LWord x -> check (Lit x)
    LWord8 x -> check (Lit x)
    LWord16 x -> check (Lit x)
    LWord32 x -> check (Lit x)
    LWord64 x -> check (Lit x)
    LDouble w -> check (Lit (castWord64ToDouble w))
    LFloat w -> check (Lit (castWord32ToFloat w))
    LBool x -> check (Lit x)
    LText x -> check (Lit x)
    LChar x -> check (Lit x)
    LList xs
        | tr == SomeTypeRep (typeRep @[Int]) ->
            traverse (\case LInt n -> Just n; _ -> Nothing) xs >>= check . Lit
        | tr == SomeTypeRep (typeRep @[Double]) ->
            traverse
                (\case LDouble w -> Just (castWord64ToDouble w); _ -> Nothing)
                xs
                >>= check . Lit
        | tr == SomeTypeRep (typeRep @[Bool]) ->
            traverse (\case LBool b -> Just b; _ -> Nothing) xs >>= check . Lit
        | tr == SomeTypeRep (typeRep @[T.Text]) ->
            traverse (\case LText t -> Just t; _ -> Nothing) xs >>= check . Lit
        | otherwise -> Nothing
  where
    check :: forall a. (Typeable a) => Expr a -> Maybe AnyExpr
    check e = do
        guard (SomeTypeRep (typeRep @a) == tr)
        pure (AnyExpr e)

lookupCol :: SideTable -> SomeTypeRep -> Maybe ColDict
lookupCol st tr = M.lookup tr (stColDicts st) <|> M.lookup tr baseColDicts

withStar ::
    SomeTypeRep ->
    (forall (a :: Type). (Typeable a) => TypeRep a -> Maybe r) ->
    Maybe r
withStar (SomeTypeRep tr) k = do
    HRefl <- eqTypeRep (typeRepKind tr) (typeRep @Type)
    withTypeable tr (k tr)

-- | Reify an extracted Fix ExprF back to a typed Expr.
reifyAny :: SideTable -> Fix ExprF -> Maybe AnyExpr
reifyAny st = cata $ \case
    ECol tr name -> do
        ColDict (_ :: TypeRep a) <- lookupCol st tr
        pure (AnyExpr (Col @a name))
    ELit tr lv -> fromLitVal tr lv
    EVar tr k ->
        withStar tr $ \(_ :: TypeRep a) ->
            pure (AnyExpr (Var @a k))
    ELam _ trArg mBody ->
        withStar trArg $ \(_ :: TypeRep arg) -> do
            AnyExpr (body :: Expr res) <- mBody
            pure (AnyExpr (Lam @arg body))
    EApp trOut _ mFn mArg ->
        withStar trOut $ \(_ :: TypeRep resT) -> do
            AnyExpr (fn :: Expr fnT) <- mFn
            AnyExpr (arg :: Expr argT) <- mArg
            Refl <- testEquality (typeRep @fnT) (typeRep @(argT -> resT))
            pure (AnyExpr (App fn arg))
    EPrim tr pid -> reifyPrim st tr pid
    EOpaque _ oid mKids -> do
        kids <- sequence mKids
        OpaqueBuilder build <- IM.lookup oid (stOpaque st)
        build kids
    EIf tr mC mT mE -> do
        ColDict (_ :: TypeRep a) <- lookupCol st tr
        AnyExpr (c :: Expr cT) <- mC
        AnyExpr (t :: Expr tT) <- mT
        AnyExpr (e :: Expr eT) <- mE
        Refl <- testEquality (typeRep @cT) (typeRep @Bool)
        Refl <- testEquality (typeRep @a) (typeRep @tT)
        Refl <- testEquality (typeRep @a) (typeRep @eT)
        pure (AnyExpr (ifThenElse c t e))
    EUnary trOut trIn uid mX -> do
        AnyExpr x <- mX
        reifyUnOp st trOut trIn uid x
    EBinary trOut trL trR bid mL mR -> do
        AnyExpr l <- mL
        AnyExpr r <- mR
        reifyBinOp st trOut trL trR bid l r

canReifyUnOp :: UnOpId -> SomeTypeRep -> SomeTypeRep -> Bool
canReifyUnOp uid trIn trOut = case uid of
    UNegate -> trIn == trOut && hasNum trOut
    UAbs -> trIn == trOut && hasNum trOut
    USignum -> trIn == trOut && hasNum trOut
    URelu -> trIn == trOut && hasNumOrd trOut
    UExp -> trIn == trOut && hasFloating trOut
    USqrt -> trIn == trOut && hasFloating trOut
    ULog -> trIn == trOut && hasFloating trOut
    USin -> trIn == trOut && hasFloating trOut
    UCos -> trIn == trOut && hasFloating trOut
    UTan -> trIn == trOut && hasFloating trOut
    UAsin -> trIn == trOut && hasFloating trOut
    UAcos -> trIn == trOut && hasFloating trOut
    UAtan -> trIn == trOut && hasFloating trOut
    USinh -> trIn == trOut && hasFloating trOut
    UCosh -> trIn == trOut && hasFloating trOut
    UAsinh -> trIn == trOut && hasFloating trOut
    UAcosh -> trIn == trOut && hasFloating trOut
    UAtanh -> trIn == trOut && hasFloating trOut
    UNot -> trIn == boolTR && trOut == boolTR
    UToDouble -> trOut == doubleTR && hasIntegral trIn
    UComplement -> trIn == trOut && hasBits trOut
    UTextLength -> trIn == textTR && trOut == intTR
    UToLower -> trIn == textTR && trOut == textTR
    UToUpper -> trIn == textTR && trOut == textTR
    UToTitle -> trIn == textTR && trOut == textTR
    UStrip -> trIn == textTR && trOut == textTR
    UCollapseSpaces -> trIn == textTR && trOut == textTR
    UDigits -> trIn == textTR && trOut == textTR
    ULetters -> trIn == textTR && trOut == textTR
    UCharShape -> trIn == textTR && trOut == textTR
    URemoveChars _ -> trIn == textTR && trOut == textTR
    USplitOn _ -> trIn == textTR && trOut == listTextTR
    USplitIndex _ _ -> trIn == textTR && trOut == textTR
    UReadIntMaybe -> trIn == textTR && trOut == maybeIntTR
    UReadIntOr _ -> trIn == textTR && trOut == intTR
    UReformatDate _ _ -> trIn == textTR && trOut == textTR
    UParseNumber -> trIn == textTR && trOut == doubleTR
    URoundNumber{} -> trIn == doubleTR && trOut == doubleTR
    UFormatNumber _ -> trIn == doubleTR && trOut == textTR
    UParseDateTime -> trIn == textTR && trOut == utcTimeTR
    URoundDateTime{} -> trIn == utcTimeTR && trOut == utcTimeTR
    UFormatDateTime _ -> trIn == utcTimeTR && trOut == textTR
    UPositionOf{} -> trIn == textTR && trOut == intTR
    URegexReplace{} -> trIn == textTR && trOut == textTR
    UInIntervals{} -> trOut == boolTR && hasOrd trIn
    UListSum -> isJust (listElemTR trIn >>= \e -> guard (e == trOut && hasNum e))
    UListMaximumMaybe ->
        isJust
            ( do
                e <- listElemTR trIn
                m <- maybeElemTR trOut
                guard (e == m && hasOrd e)
            )
    UListMaximumOr txt ->
        isJust
            ( do
                e <- listElemTR trIn
                guard (e == trOut && hasOrd e && canReadElem e txt)
            )
    UListReverse -> isJust (listElemTR trIn) && trIn == trOut
    UListNub -> isJust (listElemTR trIn) && trIn == trOut
    UListLength -> isJust (listElemTR trIn) && trOut == intTR
    UFirstOrNothing ->
        isJust
            ( do
                e <- listElemTR trIn
                m <- maybeElemTR trOut
                guard (e == m)
            )
    ULastOrNothing ->
        isJust
            ( do
                e <- listElemTR trIn
                m <- maybeElemTR trOut
                guard (e == m)
            )
    _ -> False

canReadElem :: SomeTypeRep -> T.Text -> Bool
canReadElem tr txt =
    fromMaybe False $
        withStar tr $ \(_ :: TypeRep a) ->
            case readDict @a of
                Just Dict -> Just (isJust (readMaybe @a (T.unpack txt)))
                Nothing -> Just False

reifyUnOp ::
    forall x.
    (Typeable x) =>
    SideTable ->
    SomeTypeRep ->
    SomeTypeRep ->
    UnOpId ->
    Expr x ->
    Maybe AnyExpr
reifyUnOp st trOut trIn uid x = do
    guard (SomeTypeRep (typeRep @x) == trIn)
    ColDict (_ :: TypeRep xCol) <- lookupCol st trIn
    Refl <- testEquality (typeRep @x) (typeRep @xCol)
    case uid of
        UNegate -> do Dict <- numDict @x; pure (AnyExpr (negate x))
        UAbs -> do Dict <- numDict @x; pure (AnyExpr (abs x))
        USignum -> do Dict <- numDict @x; pure (AnyExpr (signum x))
        URelu -> do
            Dict <- numDict @x
            Dict <- ordDict @x
            pure (AnyExpr (F.relu x))
        UExp -> do Dict <- floatingDict @x; pure (AnyExpr (exp x))
        USqrt -> do Dict <- floatingDict @x; pure (AnyExpr (sqrt x))
        ULog -> do Dict <- floatingDict @x; pure (AnyExpr (log x))
        USin -> do Dict <- floatingDict @x; pure (AnyExpr (sin x))
        UCos -> do Dict <- floatingDict @x; pure (AnyExpr (cos x))
        UTan -> do Dict <- floatingDict @x; pure (AnyExpr (tan x))
        UAsin -> do Dict <- floatingDict @x; pure (AnyExpr (asin x))
        UAcos -> do Dict <- floatingDict @x; pure (AnyExpr (acos x))
        UAtan -> do Dict <- floatingDict @x; pure (AnyExpr (atan x))
        USinh -> do Dict <- floatingDict @x; pure (AnyExpr (sinh x))
        UCosh -> do Dict <- floatingDict @x; pure (AnyExpr (cosh x))
        UAsinh -> do Dict <- floatingDict @x; pure (AnyExpr (asinh x))
        UAcosh -> do Dict <- floatingDict @x; pure (AnyExpr (acosh x))
        UAtanh -> do Dict <- floatingDict @x; pure (AnyExpr (atanh x))
        UNot -> do
            Refl <- testEquality (typeRep @x) (typeRep @Bool)
            pure (AnyExpr (F.not x))
        UToDouble -> do
            Dict <- integralDict @x
            pure (AnyExpr (F.toDouble x))
        UComplement -> do
            Dict <- bitsDict @x
            pure (AnyExpr (F.complement x))
        UTextLength -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.textLength x))
        UToLower -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.toLower x))
        UToUpper -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.toUpper x))
        UToTitle -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.toTitle x))
        UStrip -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.strip x))
        UCollapseSpaces -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.collapseSpaces x))
        UDigits -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.digits x))
        ULetters -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.letters x))
        UCharShape -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.charShape x))
        URemoveChars cs -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.removeChars cs x))
        USplitOn sep -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.splitOn sep x))
        USplitIndex sep idx -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.splitIndex sep idx x))
        UReadIntMaybe -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.readIntMaybe x))
        UReadIntOr def -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.readIntOr def x))
        UReformatDate f1 f2 -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.reformatDate f1 f2 x))
        UParseNumber -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.parseNumber x))
        URoundNumber off step mode -> do
            Refl <- testEquality (typeRep @x) (typeRep @Double)
            pure (AnyExpr (F.roundNumber off step mode x))
        UFormatNumber desc -> do
            Refl <- testEquality (typeRep @x) (typeRep @Double)
            pure (AnyExpr (F.formatNumber desc x))
        UParseDateTime -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.parseDateTime x))
        URoundDateTime off step mode -> do
            Refl <- testEquality (typeRep @x) (typeRep @UTCTime)
            pure (AnyExpr (F.roundDateTime off step mode x))
        UFormatDateTime fmt -> do
            Refl <- testEquality (typeRep @x) (typeRep @UTCTime)
            pure (AnyExpr (F.formatDateTime fmt x))
        UPositionOf occ rx aft -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.positionOf occ rx aft x))
        URegexReplace pat repl -> do
            Refl <- testEquality (typeRep @x) (typeRep @T.Text)
            pure (AnyExpr (F.regexReplace pat repl x))
        UInIntervals rs -> do
            Dict <- ordDict @x
            typedRs <- traverse (traverse (fromIntervalVal @x)) rs
            pure (AnyExpr (F.inIntervals (IntervalSet typedRs) x))
        UListSum -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            Dict <- numDict @e
            pure (AnyExpr (F.listSum x))
        UListMaximumMaybe -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            ColDict (_ :: TypeRep mOut) <- lookupCol st trOut
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            Refl <- testEquality (typeRep @mOut) (typeRep @(Maybe e))
            Dict <- ordDict @e
            pure (AnyExpr (F.listMaximumMaybe x))
        UListMaximumOr txt -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            Dict <- ordDict @e
            Dict <- readDict @e
            def <- readMaybe @e (T.unpack txt)
            pure (AnyExpr (F.listMaximumOr def x))
        UListReverse -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            pure (AnyExpr (F.listReverse x))
        UListNub -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            pure (AnyExpr (F.listNub x))
        UListLength -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            pure (AnyExpr (F.listLength x))
        UFirstOrNothing -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            ColDict (_ :: TypeRep mOut) <- lookupCol st trOut
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            Refl <- testEquality (typeRep @mOut) (typeRep @(Maybe e))
            pure (AnyExpr (F.firstOrNothing x))
        ULastOrNothing -> do
            elemTR <- listElemTR trIn
            ColDict (_ :: TypeRep e) <- lookupCol st elemTR
            ColDict (_ :: TypeRep mOut) <- lookupCol st trOut
            Refl <- testEquality (typeRep @x) (typeRep @[e])
            Refl <- testEquality (typeRep @mOut) (typeRep @(Maybe e))
            pure (AnyExpr (F.lastOrNothing x))
        _ -> Nothing

canReifyBinOp :: BinOpId -> SomeTypeRep -> SomeTypeRep -> SomeTypeRep -> Bool
canReifyBinOp bid trL trR trOut = case bid of
    BAdd -> trL == trR && trL == trOut && hasNum trOut
    BSub -> trL == trR && trL == trOut && hasNum trOut
    BMult -> trL == trR && trL == trOut && hasNum trOut
    BDivide -> trL == trR && trL == trOut && hasFrac trOut
    BExponentiate -> trL == trR && trL == trOut && hasFloating trOut
    BLogBase -> trL == trR && trL == trOut && hasFloating trOut
    BDiv -> trL == trR && trL == trOut && hasIntegral trOut
    BMod -> trL == trR && trL == trOut && hasIntegral trOut
    BPow -> trL == trOut && trR == intTR && hasNum trOut
    BPowFrac -> trL == trOut && trR == intTR && hasFrac trOut
    BEq -> trL == trR && trOut == boolTR
    BNeq -> trL == trR && trOut == boolTR
    BLt -> trL == trR && trOut == boolTR && hasOrd trL
    BLeq -> trL == trR && trOut == boolTR && hasOrd trL
    BGt -> trL == trR && trOut == boolTR && hasOrd trL
    BGeq -> trL == trR && trOut == boolTR && hasOrd trL
    BAnd -> trL == boolTR && trR == boolTR && trOut == boolTR
    BOr -> trL == boolTR && trR == boolTR && trOut == boolTR
    BMin -> trL == trR && trL == trOut && hasOrd trOut
    BMax -> trL == trR && trL == trOut && hasOrd trOut
    BContains -> trL == textTR && trR == textTR && trOut == boolTR
    BDaysBetween -> trL == dayTR && trR == dayTR && trOut == intTR
    BBitAnd -> trL == trR && trL == trOut && hasBits trOut
    BBitOr -> trL == trR && trL == trOut && hasBits trOut
    BBitXor -> trL == trR && trL == trOut && hasBits trOut
    BShiftL -> trL == trOut && trR == intTR && hasBits trOut
    BShiftR -> trL == trOut && trR == intTR && hasBits trOut
    BConcat -> trL == textTR && trR == textTR && trOut == textTR
    _ -> False

reifyBinOp ::
    forall l r.
    (Typeable l, Typeable r) =>
    SideTable ->
    SomeTypeRep ->
    SomeTypeRep ->
    SomeTypeRep ->
    BinOpId ->
    Expr l ->
    Expr r ->
    Maybe AnyExpr
reifyBinOp st _ trL trR bid l r = do
    guard (SomeTypeRep (typeRep @l) == trL)
    guard (SomeTypeRep (typeRep @r) == trR)
    ColDict (_ :: TypeRep lCol) <- lookupCol st trL
    ColDict (_ :: TypeRep rCol) <- lookupCol st trR
    Refl <- testEquality (typeRep @l) (typeRep @lCol)
    Refl <- testEquality (typeRep @r) (typeRep @rCol)
    case bid of
        BAdd -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- numDict @l
            pure (AnyExpr (l + r))
        BSub -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- numDict @l
            pure (AnyExpr (l - r))
        BMult -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- numDict @l
            pure (AnyExpr (l * r))
        BDivide -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- fracDict @l
            pure (AnyExpr (l / r))
        BExponentiate -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- floatingDict @l
            pure (AnyExpr (l ** r))
        BLogBase -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- floatingDict @l
            pure (AnyExpr (logBase l r))
        BDiv -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- integralDict @l
            pure (AnyExpr (F.div l r))
        BMod -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- integralDict @l
            pure (AnyExpr (F.mod l r))
        BPow -> do
            Refl <- testEquality (typeRep @r) (typeRep @Int)
            Dict <- numDict @l
            pure (AnyExpr (F.lift2Builtin BPow (^) (Just "^") False 8 l r))
        BPowFrac -> do
            Refl <- testEquality (typeRep @r) (typeRep @Int)
            Dict <- fracDict @l
            pure (AnyExpr (F.lift2Builtin BPowFrac (^^) (Just "^^") False 8 l r))
        BEq -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            pure (AnyExpr (l .==. r))
        BNeq -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            pure (AnyExpr (l ./=. r))
        BLt -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (l .<. r))
        BLeq -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (l .<=. r))
        BGt -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (l .>. r))
        BGeq -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (l .>=. r))
        BAnd -> do
            Refl <- testEquality (typeRep @l) (typeRep @Bool)
            Refl <- testEquality (typeRep @r) (typeRep @Bool)
            pure (AnyExpr (l .&&. r))
        BOr -> do
            Refl <- testEquality (typeRep @l) (typeRep @Bool)
            Refl <- testEquality (typeRep @r) (typeRep @Bool)
            pure (AnyExpr (l .||. r))
        BMin -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (F.min l r))
        BMax -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- ordDict @l
            pure (AnyExpr (F.max l r))
        BContains -> do
            Refl <- testEquality (typeRep @l) (typeRep @T.Text)
            Refl <- testEquality (typeRep @r) (typeRep @T.Text)
            pure
                ( AnyExpr
                    (F.lift2Builtin BContains (flip T.isInfixOf) Nothing False 4 l r)
                )
        BDaysBetween -> do
            Refl <- testEquality (typeRep @l) (typeRep @Day)
            Refl <- testEquality (typeRep @r) (typeRep @Day)
            pure (AnyExpr (F.daysBetween l r))
        BBitAnd -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- bitsDict @l
            pure (AnyExpr (F.bitAnd l r))
        BBitOr -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- bitsDict @l
            pure (AnyExpr (F.bitOr l r))
        BBitXor -> do
            Refl <- testEquality (typeRep @l) (typeRep @r)
            Dict <- bitsDict @l
            pure (AnyExpr (F.bitXor l r))
        BShiftL -> do
            Refl <- testEquality (typeRep @r) (typeRep @Int)
            Dict <- bitsDict @l
            pure (AnyExpr (F.shiftL l r))
        BShiftR -> do
            Refl <- testEquality (typeRep @r) (typeRep @Int)
            Dict <- bitsDict @l
            pure (AnyExpr (F.shiftR l r))
        BConcat -> do
            Refl <- testEquality (typeRep @l) (typeRep @T.Text)
            Refl <- testEquality (typeRep @r) (typeRep @T.Text)
            pure (AnyExpr (F.appendText l r))
        _ -> Nothing

reifyPrim :: SideTable -> SomeTypeRep -> PrimId -> Maybe AnyExpr
reifyPrim _ tr pid = case pid of
    PSubstring -> do
        guard (tr == SomeTypeRep (typeRep @(Int -> Int -> T.Text -> T.Text)))
        pure (AnyExpr (Prim (Builtin PSubstring) cutSub))
    PFilter -> matchFilter tr
    PMap -> matchMap tr
    PFoldl -> matchFoldl tr
    PFoldr -> matchFoldr tr
    _ -> Nothing
  where
    cutSub :: Int -> Int -> T.Text -> T.Text
    cutSub s e t =
        let n = T.length t
            s' = max 0 (min n s)
            e' = max s' (min n e)
         in T.take (e' - s') (T.drop s' t)
    elemReps :: [ColDict]
    elemReps = M.elems baseColDicts
    matchFilter :: SomeTypeRep -> Maybe AnyExpr
    matchFilter target =
        L.foldr
            ( \(ColDict (_ :: TypeRep a)) acc ->
                let cand = SomeTypeRep (typeRep @((a -> Bool) -> [a] -> [a]))
                 in if cand == target
                        then Just (AnyExpr (Prim (Builtin PFilter) (filter @a)))
                        else acc
            )
            Nothing
            elemReps
    matchMap :: SomeTypeRep -> Maybe AnyExpr
    matchMap target =
        L.foldr
            ( \(ColDict (_ :: TypeRep a), ColDict (_ :: TypeRep b)) acc ->
                let cand = SomeTypeRep (typeRep @((a -> b) -> [a] -> [b]))
                 in if cand == target
                        then Just (AnyExpr (Prim (Builtin PMap) (map @a @b)))
                        else acc
            )
            Nothing
            [(a, b) | a <- elemReps, b <- elemReps]
    matchFoldl :: SomeTypeRep -> Maybe AnyExpr
    matchFoldl target =
        L.foldr
            ( \(ColDict (_ :: TypeRep a), ColDict (_ :: TypeRep b)) acc ->
                let cand = SomeTypeRep (typeRep @((b -> a -> b) -> b -> [a] -> b))
                 in if cand == target
                        then Just (AnyExpr (Prim (Builtin PFoldl) (L.foldl' @[] @b @a)))
                        else acc
            )
            Nothing
            [(a, b) | a <- elemReps, b <- elemReps]
    matchFoldr :: SomeTypeRep -> Maybe AnyExpr
    matchFoldr target =
        L.foldr
            ( \(ColDict (_ :: TypeRep a), ColDict (_ :: TypeRep b)) acc ->
                let cand = SomeTypeRep (typeRep @((a -> b -> b) -> b -> [a] -> b))
                 in if cand == target
                        then Just (AnyExpr (Prim (Builtin PFoldr) (foldr @[] @a @b)))
                        else acc
            )
            Nothing
            [(a, b) | a <- elemReps, b <- elemReps]

-- | Constant folding for unary built-in operators.
foldUnOp :: SomeTypeRep -> UnOpId -> LitVal -> Maybe LitVal
foldUnOp _ op lv = case (op, lv) of
    (UNegate, LInt x) -> Just (LInt (negate x))
    (UNegate, LInt8 x) -> Just (LInt8 (negate x))
    (UNegate, LInt16 x) -> Just (LInt16 (negate x))
    (UNegate, LInt32 x) -> Just (LInt32 (negate x))
    (UNegate, LInt64 x) -> Just (LInt64 (negate x))
    (UNegate, LInteger x) -> Just (LInteger (negate x))
    (UNegate, LWord x) -> Just (LWord (negate x))
    (UNegate, LWord8 x) -> Just (LWord8 (negate x))
    (UNegate, LWord16 x) -> Just (LWord16 (negate x))
    (UNegate, LWord32 x) -> Just (LWord32 (negate x))
    (UNegate, LWord64 x) -> Just (LWord64 (negate x))
    (UNegate, LDouble w) ->
        Just (LDouble (castDoubleToWord64 (negate (castWord64ToDouble w))))
    (UNegate, LFloat w) ->
        Just (LFloat (castFloatToWord32 (negate (castWord32ToFloat w))))
    (UAbs, LInt x)
        | x /= minBound -> Just (LInt (abs x))
    (UAbs, LDouble w) ->
        Just (LDouble (castDoubleToWord64 (abs (castWord64ToDouble w))))
    (UAbs, LFloat w) ->
        Just (LFloat (castFloatToWord32 (abs (castWord32ToFloat w))))
    (UNot, LBool b) -> Just (LBool (not b))
    (UComplement, LInt x) -> Just (LInt (complement x))
    (UComplement, LInt8 x) -> Just (LInt8 (complement x))
    (UComplement, LInt16 x) -> Just (LInt16 (complement x))
    (UComplement, LInt32 x) -> Just (LInt32 (complement x))
    (UComplement, LInt64 x) -> Just (LInt64 (complement x))
    (UComplement, LWord x) -> Just (LWord (complement x))
    (UComplement, LWord8 x) -> Just (LWord8 (complement x))
    (UComplement, LWord16 x) -> Just (LWord16 (complement x))
    (UComplement, LWord32 x) -> Just (LWord32 (complement x))
    (UComplement, LWord64 x) -> Just (LWord64 (complement x))
    (UTextLength, LText t) -> Just (LInt (T.length t))
    (UToLower, LText t) -> Just (LText (T.toLower t))
    (UToUpper, LText t) -> Just (LText (T.toUpper t))
    (UToTitle, LText t) -> Just (LText (T.toTitle t))
    (UStrip, LText t) -> Just (LText (T.strip t))
    (UCollapseSpaces, LText t) -> Just (LText (collapseSpacesText t))
    (UDigits, LText t) -> Just (LText (T.filter Char.isDigit t))
    (ULetters, LText t) -> Just (LText (T.filter Char.isAlpha t))
    (UCharShape, LText t) -> Just (LText (charShapeText t))
    (URemoveChars cs, LText t) ->
        Just (LText (T.filter (\c -> not (T.any (== c) cs)) t))
    (UListLength, LList xs) -> Just (LInt (length xs))
    (UListReverse, LList xs) -> Just (LList (reverse xs))
    (UExp, LDouble w) -> foldFloat1 exp w
    (USqrt, LDouble w) -> foldFloat1 sqrt w
    (ULog, LDouble w) -> foldFloat1 log w
    (USin, LDouble w) -> foldFloat1 sin w
    (UCos, LDouble w) -> foldFloat1 cos w
    (UInIntervals rs, lv) -> do
        iv <- litValToIntervalVal lv
        b <- intervalValMember (intervalValTypeRep iv) rs iv
        pure (LBool b)
    _ -> Nothing
  where
    collapseSpacesText =
        T.concat
            . map (\r -> if T.any Char.isSpace r then " " else r)
            . T.groupBy (\x y -> Char.isSpace x == Char.isSpace y)
    charShapeText = T.pack . foldr addClass [] . T.unpack
    addClass c rest =
        let cl = classOf c
         in if take 1 rest == [cl] then rest else cl : rest
    classOf c
        | Char.isAlpha c = 'a'
        | Char.isDigit c = '9'
        | otherwise = c
    foldFloat1 f w =
        let y = f (castWord64ToDouble w)
         in if isNaN y || isInfinite y
                then Nothing
                else Just (LDouble (castDoubleToWord64 y))

-- | Constant folding for binary built-in operators.
foldBinOp :: SomeTypeRep -> BinOpId -> LitVal -> LitVal -> Maybe LitVal
foldBinOp _ op l r = case (op, l, r) of
    (BAdd, LInt a, LInt b) -> Just (LInt (a + b))
    (BSub, LInt a, LInt b) -> Just (LInt (a - b))
    (BMult, LInt a, LInt b) -> Just (LInt (a * b))
    (BAdd, LWord8 a, LWord8 b) -> Just (LWord8 (a + b))
    (BSub, LWord8 a, LWord8 b) -> Just (LWord8 (a - b))
    (BMult, LWord8 a, LWord8 b) -> Just (LWord8 (a * b))
    (BAdd, LWord16 a, LWord16 b) -> Just (LWord16 (a + b))
    (BSub, LWord16 a, LWord16 b) -> Just (LWord16 (a - b))
    (BMult, LWord16 a, LWord16 b) -> Just (LWord16 (a * b))
    (BAdd, LWord32 a, LWord32 b) -> Just (LWord32 (a + b))
    (BSub, LWord32 a, LWord32 b) -> Just (LWord32 (a - b))
    (BMult, LWord32 a, LWord32 b) -> Just (LWord32 (a * b))
    (BAdd, LWord64 a, LWord64 b) -> Just (LWord64 (a + b))
    (BSub, LWord64 a, LWord64 b) -> Just (LWord64 (a - b))
    (BMult, LWord64 a, LWord64 b) -> Just (LWord64 (a * b))
    (BAdd, LInt8 a, LInt8 b) -> Just (LInt8 (a + b))
    (BSub, LInt8 a, LInt8 b) -> Just (LInt8 (a - b))
    (BMult, LInt8 a, LInt8 b) -> Just (LInt8 (a * b))
    (BAdd, LInt16 a, LInt16 b) -> Just (LInt16 (a + b))
    (BSub, LInt16 a, LInt16 b) -> Just (LInt16 (a - b))
    (BMult, LInt16 a, LInt16 b) -> Just (LInt16 (a * b))
    (BAdd, LInt32 a, LInt32 b) -> Just (LInt32 (a + b))
    (BSub, LInt32 a, LInt32 b) -> Just (LInt32 (a - b))
    (BMult, LInt32 a, LInt32 b) -> Just (LInt32 (a * b))
    (BAdd, LInt64 a, LInt64 b) -> Just (LInt64 (a + b))
    (BSub, LInt64 a, LInt64 b) -> Just (LInt64 (a - b))
    (BMult, LInt64 a, LInt64 b) -> Just (LInt64 (a * b))
    (BAdd, LDouble wa, LDouble wb) -> foldDouble2 (+) wa wb
    (BSub, LDouble wa, LDouble wb) -> foldDouble2 (-) wa wb
    (BMult, LDouble wa, LDouble wb) -> foldDouble2 (*) wa wb
    (BDivide, LDouble wa, LDouble wb)
        | castWord64ToDouble wb /= 0 -> foldDouble2 (/) wa wb
    (BAdd, LFloat wa, LFloat wb) -> foldFloat2 (+) wa wb
    (BSub, LFloat wa, LFloat wb) -> foldFloat2 (-) wa wb
    (BMult, LFloat wa, LFloat wb) -> foldFloat2 (*) wa wb
    (BDivide, LFloat wa, LFloat wb)
        | castWord32ToFloat wb /= 0 -> foldFloat2 (/) wa wb
    (BAnd, LBool a, LBool b) -> Just (LBool (a && b))
    (BOr, LBool a, LBool b) -> Just (LBool (a || b))
    (BConcat, LText a, LText b) -> Just (LText (a <> b))
    (BEq, LInt a, LInt b) -> Just (LBool (a == b))
    (BNeq, LInt a, LInt b) -> Just (LBool (a /= b))
    (BLt, LInt a, LInt b) -> Just (LBool (a < b))
    (BLeq, LInt a, LInt b) -> Just (LBool (a <= b))
    (BGt, LInt a, LInt b) -> Just (LBool (a > b))
    (BGeq, LInt a, LInt b) -> Just (LBool (a >= b))
    (BEq, LBool a, LBool b) -> Just (LBool (a == b))
    (BNeq, LBool a, LBool b) -> Just (LBool (a /= b))
    (BEq, LText a, LText b) -> Just (LBool (a == b))
    (BNeq, LText a, LText b) -> Just (LBool (a /= b))
    (BBitAnd, LInt a, LInt b) -> Just (LInt (a .&. b))
    (BBitOr, LInt a, LInt b) -> Just (LInt (a .|. b))
    (BBitXor, LInt a, LInt b) -> Just (LInt (xor a b))
    (BShiftL, LInt a, LInt k) | k >= 0 && k < 63 -> Just (LInt (shiftL a k))
    (BShiftR, LInt a, LInt k) | k >= 0 && k < 63 -> Just (LInt (shiftR a k))
    (BBitAnd, LWord8 a, LWord8 b) -> Just (LWord8 (a .&. b))
    (BBitOr, LWord8 a, LWord8 b) -> Just (LWord8 (a .|. b))
    (BBitXor, LWord8 a, LWord8 b) -> Just (LWord8 (xor a b))
    (BShiftL, LWord8 a, LInt k) | k >= 0 && k < 8 -> Just (LWord8 (shiftL a k))
    (BShiftR, LWord8 a, LInt k) | k >= 0 && k < 8 -> Just (LWord8 (shiftR a k))
    (BBitAnd, LWord32 a, LWord32 b) -> Just (LWord32 (a .&. b))
    (BBitOr, LWord32 a, LWord32 b) -> Just (LWord32 (a .|. b))
    (BBitXor, LWord32 a, LWord32 b) -> Just (LWord32 (xor a b))
    (BShiftL, LWord32 a, LInt k)
        | k >= 0 && k < 32 -> Just (LWord32 (shiftL a k))
    (BShiftR, LWord32 a, LInt k)
        | k >= 0 && k < 32 -> Just (LWord32 (shiftR a k))
    _ -> Nothing
  where
    foldDouble2 f wa wb =
        let a = castWord64ToDouble wa
            b = castWord64ToDouble wb
            y = f a b
         in if isNaN a || isNaN b || isNaN y || isInfinite y
                then Nothing
                else Just (LDouble (castDoubleToWord64 y))
    foldFloat2 f wa wb =
        let a = castWord32ToFloat wa
            b = castWord32ToFloat wb
            y = f a b
         in if isNaN a || isNaN b || isNaN y || isInfinite y
                then Nothing
                else Just (LFloat (castFloatToWord32 y))

-- | Collect all SomeTypeReps appearing anywhere in the lowered expression(s).
collectTypes :: [Fix ExprF] -> [SomeTypeRep]
collectTypes roots =
    S.toList $
        S.fromList
            ( [boolTR, intTR]
                ++ concatMap (cata step) roots
            )
  where
    step :: ExprF [SomeTypeRep] -> [SomeTypeRep]
    step node =
        let rest = concat node
         in case node of
                ECol tr _ -> tr : rest
                ELit tr _ -> tr : rest
                EUnary trO trI _ _ -> trO : trI : rest
                EBinary trO trL trR _ _ _ -> trO : trL : trR : rest
                EIf tr _ _ _ -> tr : rest
                EVar tr _ -> tr : rest
                ELam trF trA _ -> trF : trA : rest
                EApp trO trA _ _ -> trO : trA : rest
                EPrim tr _ -> tr : rest
                EOpaque tr _ _ -> tr : rest

-- | Instantiate SoundRules or FastMathRules for the active types.
rulesFor ::
    Ruleset -> SideTable -> [SomeTypeRep] -> [Rewrite ExprInfo ExprF]
rulesFor ruleset st active =
    boolRules
        ++ concatMap ifRules colTypes
        ++ concatMap (cmpRules ruleset) colTypes
        ++ concatMap exactRingRules exactNumTypes
        ++ concatMap (floatRules ruleset) floatTypes
        ++ concatMap bitsRules bitsTypes
        ++ (if textTR `elem` active then textRules else [])
        ++ listFusionRules elemTypes
  where
    colTypes = [tr | tr <- active, isJust (lookupCol st tr)]
    exactNumTypes = [tr | tr <- colTypes, hasNum tr, not (isFloatTR tr)]
    floatTypes = [tr | tr <- colTypes, isFloatTR tr]
    bitsTypes = [tr | tr <- colTypes, hasBits tr, tr /= boolTR]
    elemTypes =
        S.toList $
            S.fromList
                [ e
                | tr <- active
                , Just e <- [listElemTR tr]
                , isJust (lookupCol st e)
                ]

-- | Pattern helpers.
pLit :: SomeTypeRep -> LitVal -> Pattern ExprF
pLit tr lv = pat (ELit tr lv)

pUn :: SomeTypeRep -> SomeTypeRep -> UnOpId -> Pattern ExprF -> Pattern ExprF
pUn trO trI uid x = pat (EUnary trO trI uid x)

pBin ::
    SomeTypeRep ->
    SomeTypeRep ->
    SomeTypeRep ->
    BinOpId ->
    Pattern ExprF ->
    Pattern ExprF ->
    Pattern ExprF
pBin trO trL trR bid l r = pat (EBinary trO trL trR bid l r)

pBinSame ::
    SomeTypeRep -> BinOpId -> Pattern ExprF -> Pattern ExprF -> Pattern ExprF
pBinSame tr = pBin tr tr tr

pIf ::
    SomeTypeRep ->
    Pattern ExprF ->
    Pattern ExprF ->
    Pattern ExprF ->
    Pattern ExprF
pIf tr c t e = pat (EIf tr c t e)

isNonZeroVar :: String -> RewriteCondition ExprInfo ExprF
isNonZeroVar var vss subst egr =
    case lookupSubst (findVarName vss var) subst of
        Nothing -> False
        Just cid -> eiNonZero (egr ^. _class cid . _data)

isNonNegVar :: String -> RewriteCondition ExprInfo ExprF
isNonNegVar var vss subst egr =
    case lookupSubst (findVarName vss var) subst of
        Nothing -> False
        Just cid -> eiNonNegative (egr ^. _class cid . _data)

isClosedPair :: String -> String -> RewriteCondition ExprInfo ExprF
isClosedPair v1 v2 vss subst egr =
    closedOne v1 && closedOne v2
  where
    closedOne v = case lookupSubst (findVarName vss v) subst of
        Nothing -> False
        Just cid -> eiFreeVars (egr ^. _class cid . _data) == 0

boolRules :: [Rewrite ExprInfo ExprF]
boolRules =
    [ pUn boolTR boolTR UNot (pUn boolTR boolTR UNot "x") := "x"
    , bAnd "x" pTrue := "x"
    , bAnd pTrue "x" := "x"
    , bAnd "x" pFalse := pFalse
    , bAnd pFalse "x" := pFalse
    , bAnd "x" "x" := "x"
    , bAnd "x" (bNot "x") := pFalse
    , bAnd (bNot "x") "x" := pFalse
    , bOr "x" pTrue := pTrue
    , bOr pTrue "x" := pTrue
    , bOr "x" pFalse := "x"
    , bOr pFalse "x" := "x"
    , bOr "x" "x" := "x"
    , bOr "x" (bNot "x") := pTrue
    , bOr (bNot "x") "x" := pTrue
    , bAnd "x" "y" := bAnd "y" "x"
    , bOr "x" "y" := bOr "y" "x"
    , bAnd (bAnd "x" "y") "z" := bAnd "x" (bAnd "y" "z")
    , bOr (bOr "x" "y") "z" := bOr "x" (bOr "y" "z")
    , bAnd "x" (bOr "x" "y") := "x"
    , bOr "x" (bAnd "x" "y") := "x"
    , bNot (bAnd "x" "y") := bOr (bNot "x") (bNot "y")
    , bOr (bNot "x") (bNot "y") := bNot (bAnd "x" "y")
    , bNot (bOr "x" "y") := bAnd (bNot "x") (bNot "y")
    , bAnd (bNot "x") (bNot "y") := bNot (bOr "x" "y")
    , pIf boolTR "c" pTrue pFalse := "c"
    , pIf boolTR "c" pFalse pTrue := bNot "c"
    ]
  where
    pTrue = pLit boolTR (LBool True)
    pFalse = pLit boolTR (LBool False)
    bNot = pUn boolTR boolTR UNot
    bAnd = pBinSame boolTR BAnd
    bOr = pBinSame boolTR BOr

ifRules :: SomeTypeRep -> [Rewrite ExprInfo ExprF]
ifRules tr =
    [ pIf tr pTrue "t" "e" := "t"
    , pIf tr pFalse "t" "e" := "e"
    , pIf tr "c" "x" "x" := "x"
    , pIf tr (pUn boolTR boolTR UNot "c") "t" "e" := pIf tr "c" "e" "t"
    ]
  where
    pTrue = pLit boolTR (LBool True)
    pFalse = pLit boolTR (LBool False)

cmpRules :: Ruleset -> SomeTypeRep -> [Rewrite ExprInfo ExprF]
cmpRules ruleset tr
    | isFloatTR tr && ruleset == SoundRules = []
    | otherwise =
        eqPart ++ (if hasOrd tr then ordPart else [])
  where
    pTrue = pLit boolTR (LBool True)
    pFalse = pLit boolTR (LBool False)
    bNot = pUn boolTR boolTR UNot
    cmp = pBin boolTR tr tr
    eqPart =
        [ cmp BEq "x" "x" := pTrue
        , cmp BNeq "x" "x" := pFalse
        , cmp BEq "x" "y" := cmp BEq "y" "x"
        , cmp BNeq "x" "y" := cmp BNeq "y" "x"
        , bNot (cmp BEq "x" "y") := cmp BNeq "x" "y"
        , bNot (cmp BNeq "x" "y") := cmp BEq "x" "y"
        ]
    ordPart =
        [ cmp BLeq "x" "x" := pTrue
        , cmp BGeq "x" "x" := pTrue
        , cmp BLt "x" "x" := pFalse
        , cmp BGt "x" "x" := pFalse
        , bNot (cmp BLt "x" "y") := cmp BGeq "x" "y"
        , bNot (cmp BLeq "x" "y") := cmp BGt "x" "y"
        , bNot (cmp BGt "x" "y") := cmp BLeq "x" "y"
        , bNot (cmp BGeq "x" "y") := cmp BLt "x" "y"
        , cmp BGt "x" "y" := cmp BLt "y" "x"
        , cmp BGeq "x" "y" := cmp BLeq "y" "x"
        , pBinSame tr BMin "x" "x" := "x"
        , pBinSame tr BMax "x" "x" := "x"
        , pBinSame tr BMin "x" "y" := pBinSame tr BMin "y" "x"
        , pBinSame tr BMax "x" "y" := pBinSame tr BMax "y" "x"
        ]

-- | Exact commutative ring laws for fixed-width and arbitrary-precision ints.
exactRingRules :: SomeTypeRep -> [Rewrite ExprInfo ExprF]
exactRingRules tr = case numLits tr of
    Nothing -> []
    Just (zeroL, oneL, twoL, mNegOne) ->
        let z = pLit tr zeroL
            one = pLit tr oneL
            two = pLit tr twoL
            addP = pBinSame tr BAdd
            subP = pBinSame tr BSub
            mulP = pBinSame tr BMult
            negP = pUn tr tr UNegate
            absP = pUn tr tr UAbs
            signedPart = case mNegOne of
                Nothing -> []
                Just negOneL ->
                    [ mulP "x" (pLit tr negOneL) := negP "x"
                    , mulP (pLit tr negOneL) "x" := negP "x"
                    ]
            absPart =
                [ absP (absP "x") := absP "x"
                , absP "x" := "x" :| isNonNegVar "x"
                ]
            divPart
                | hasIntegral tr =
                    [ pBinSame tr BDiv "x" one := "x"
                    , pBinSame tr BMod "x" one := z
                    ]
                | otherwise = []
         in [ addP "x" z := "x"
            , addP z "x" := "x"
            , subP "x" z := "x"
            , subP z "x" := negP "x"
            , subP "x" "x" := z
            , mulP "x" z := z
            , mulP z "x" := z
            , mulP "x" one := "x"
            , mulP one "x" := "x"
            , negP (negP "x") := "x"
            , addP "x" (negP "x") := z
            , addP (negP "x") "x" := z
            , subP "x" "y" := addP "x" (negP "y")
            , addP "x" (negP "y") := subP "x" "y"
            , addP "x" "y" := addP "y" "x"
            , mulP "x" "y" := mulP "y" "x"
            , addP (addP "x" "y") "z" := addP "x" (addP "y" "z")
            , addP "x" (addP "y" "z") := addP (addP "x" "y") "z"
            , mulP (mulP "x" "y") "z" := mulP "x" (mulP "y" "z")
            , mulP "x" (mulP "y" "z") := mulP (mulP "x" "y") "z"
            , addP "x" "x" := mulP two "x"
            , addP (mulP "a" "x") (mulP "b" "x") := mulP (addP "a" "b") "x"
            ]
                ++ signedPart
                ++ absPart
                ++ divPart

-- | IEEE-safe float laws vs FastMath real-field laws.
floatRules :: Ruleset -> SomeTypeRep -> [Rewrite ExprInfo ExprF]
floatRules ruleset tr = case numLits tr of
    Nothing -> []
    Just (zeroL, oneL, twoL, mNegOne) ->
        let z = pLit tr zeroL
            one = pLit tr oneL
            two = pLit tr twoL
            addP = pBinSame tr BAdd
            subP = pBinSame tr BSub
            mulP = pBinSame tr BMult
            divP = pBinSame tr BDivide
            negP = pUn tr tr UNegate
            absP = pUn tr tr UAbs
            safe =
                [ addP "x" "y" := addP "y" "x"
                , mulP "x" "y" := mulP "y" "x"
                , mulP "x" one := "x"
                , mulP one "x" := "x"
                , divP "x" one := "x"
                , negP (negP "x") := "x"
                , absP (absP "x") := absP "x"
                , absP (negP "x") := absP "x"
                ]
                    ++ [ mulP "x" (pLit tr negOneL) := negP "x"
                       | Just negOneL <- [mNegOne]
                       ]
            fast =
                [ addP "x" z := "x"
                , addP z "x" := "x"
                , subP "x" z := "x"
                , subP z "x" := negP "x"
                , subP "x" "x" := z
                , mulP "x" z := z
                , mulP z "x" := z
                , addP "x" (negP "x") := z
                , subP "x" "y" := addP "x" (negP "y")
                , addP "x" (negP "y") := subP "x" "y"
                , negP (addP "x" "y") := addP (negP "x") (negP "y")
                , negP (mulP "a" "x") := mulP (negP "a") "x"
                , addP (addP "x" "y") "z" := addP "x" (addP "y" "z")
                , addP "x" (addP "y" "z") := addP (addP "x" "y") "z"
                , mulP (mulP "x" "y") "z" := mulP "x" (mulP "y" "z")
                , mulP "x" (mulP "y" "z") := mulP (mulP "x" "y") "z"
                , addP "x" "x" := mulP two "x"
                , mulP "a" (addP "b" "c") := addP (mulP "a" "b") (mulP "a" "c")
                , addP (mulP "a" "x") (mulP "b" "x") := mulP (addP "a" "b") "x"
                , mulP "a" (subP "b" "c") := subP (mulP "a" "b") (mulP "a" "c")
                , divP (addP "a" "b") "c" := addP (divP "a" "c") (divP "b" "c")
                , divP (subP "a" "b") "c" := subP (divP "a" "c") (divP "b" "c")
                , mulP "a" (divP "b" "c") := divP (mulP "a" "b") "c"
                , divP (mulP "a" "b") "c" := mulP "a" (divP "b" "c")
                , divP "x" "x" := one :| isNonZeroVar "x"
                , pUn tr tr ULog (pUn tr tr UExp "x") := "x"
                ]
         in case ruleset of
                SoundRules -> safe
                FastMathRules -> safe ++ fast

-- | Bitwise Boolean algebra and shift-multiply strength reduction.
bitsRules :: SomeTypeRep -> [Rewrite ExprInfo ExprF]
bitsRules tr = case bitsMeta tr of
    Nothing -> []
    Just (zeroL, allOnesL, width, mkPow2) ->
        let z = pLit tr zeroL
            ones = pLit tr allOnesL
            zeroShift = pLit intTR (LInt 0)
            bAnd = pBinSame tr BBitAnd
            bOr = pBinSame tr BBitOr
            bXor = pBinSame tr BBitXor
            bNot = pUn tr tr UComplement
            shl = pBin tr tr intTR BShiftL
            shr = pBin tr tr intTR BShiftR
            mulP = pBinSame tr BMult
            shiftPairs =
                concat
                    [ [ mulP "x" (pLit tr p2) := shl "x" (pLit intTR (LInt k))
                      , mulP (pLit tr p2) "x" := shl "x" (pLit intTR (LInt k))
                      , shl "x" (pLit intTR (LInt k)) := mulP "x" (pLit tr p2)
                      ]
                    | k <- [1 .. min 30 (width - 2)]
                    , Just p2 <- [mkPow2 k]
                    ]
         in [ bAnd "x" "x" := "x"
            , bOr "x" "x" := "x"
            , bXor "x" "x" := z
            , bAnd "x" z := z
            , bAnd z "x" := z
            , bOr "x" z := "x"
            , bOr z "x" := "x"
            , bXor "x" z := "x"
            , bXor z "x" := "x"
            , bAnd "x" ones := "x"
            , bAnd ones "x" := "x"
            , bOr "x" ones := ones
            , bOr ones "x" := ones
            , bXor "x" ones := bNot "x"
            , bXor ones "x" := bNot "x"
            , bAnd "x" (bNot "x") := z
            , bAnd (bNot "x") "x" := z
            , bOr "x" (bNot "x") := ones
            , bOr (bNot "x") "x" := ones
            , bXor "x" (bNot "x") := ones
            , bNot (bNot "x") := "x"
            , bAnd "x" "y" := bAnd "y" "x"
            , bOr "x" "y" := bOr "y" "x"
            , bXor "x" "y" := bXor "y" "x"
            , bAnd (bAnd "x" "y") "z" := bAnd "x" (bAnd "y" "z")
            , bOr (bOr "x" "y") "z" := bOr "x" (bOr "y" "z")
            , bXor (bXor "x" "y") "z" := bXor "x" (bXor "y" "z")
            , bAnd "x" (bOr "x" "y") := "x"
            , bOr "x" (bAnd "x" "y") := "x"
            , bNot (bAnd "x" "y") := bOr (bNot "x") (bNot "y")
            , bOr (bNot "x") (bNot "y") := bNot (bAnd "x" "y")
            , bNot (bOr "x" "y") := bAnd (bNot "x") (bNot "y")
            , bAnd (bNot "x") (bNot "y") := bNot (bOr "x" "y")
            , shl "x" zeroShift := "x"
            , shr "x" zeroShift := "x"
            ]
                ++ shiftPairs

textRules :: [Rewrite ExprInfo ExprF]
textRules =
    [ cat "s" emptyTxt := "s"
    , cat emptyTxt "s" := "s"
    , cat (cat "a" "b") "c" := cat "a" (cat "b" "c")
    , u UToLower (u UToLower "s") := u UToLower "s"
    , u UToUpper (u UToUpper "s") := u UToUpper "s"
    , u UStrip (u UStrip "s") := u UStrip "s"
    , u UCollapseSpaces (u UCollapseSpaces "s") := u UCollapseSpaces "s"
    , u UDigits (u UDigits "s") := u UDigits "s"
    , u ULetters (u ULetters "s") := u ULetters "s"
    , u UCharShape (u UCharShape "s") := u UCharShape "s"
    ]
  where
    emptyTxt = pLit textTR (LText "")
    cat = pBinSame textTR BConcat
    u = pUn textTR textTR

-- | Higher-order list fusion and algebraic list laws.
listFusionRules :: [SomeTypeRep] -> [Rewrite ExprInfo ExprF]
listFusionRules elemTypes =
    concatMap singleListRules elemTypes
        ++ concat
            [ mapFuseRule a b c
            | a <- elemTypes
            , b <- elemTypes
            , c <- elemTypes
            ]
  where
    singleListRules trElem =
        fromMaybe [] $
            withStar trElem $ \(trA :: TypeRep a) ->
                let listA = SomeTypeRep (typeRep @[a])
                    predTR = SomeTypeRep (typeRep @(a -> Bool))
                    filtPartial = SomeTypeRep (typeRep @([a] -> [a]))
                    filtPrimTR = SomeTypeRep (typeRep @((a -> Bool) -> [a] -> [a]))
                    revP = pUn listA listA UListReverse
                    lenP = pUn intTR listA UListLength
                    nubP = pUn listA listA UListNub
                    sumRules =
                        [ pUn (SomeTypeRep trA) listA UListSum (revP "xs")
                            := pUn (SomeTypeRep trA) listA UListSum "xs"
                        | hasNum (SomeTypeRep trA)
                        ]
                    mkFilter p xs =
                        pat
                            ( EApp
                                listA
                                listA
                                (pat (EApp filtPartial predTR (pat (EPrim filtPrimTR PFilter)) p))
                                xs
                            )
                    var0 = pat (EVar (SomeTypeRep trA) 0)
                    appPred p = pat (EApp boolTR (SomeTypeRep trA) p var0)
                    conjPred =
                        pat
                            ( ELam
                                predTR
                                (SomeTypeRep trA)
                                (pBinSame boolTR BAnd (appPred "p") (appPred "q"))
                            )
                    mapLenRules =
                        concat
                            [ fromMaybe [] $
                                withStar trElemB $ \(trB :: TypeRep b) ->
                                    Just
                                        [ pUn
                                            intTR
                                            (SomeTypeRep (typeRep @[b]))
                                            UListLength
                                            (mkMap trA trB "f" "xs")
                                            := lenP "xs"
                                        ]
                            | trElemB <- elemTypes
                            ]
                 in Just
                        ( [ revP (revP "xs") := "xs"
                          , lenP (revP "xs") := lenP "xs"
                          , nubP (nubP "xs") := nubP "xs"
                          , mkFilter "p" (mkFilter "q" "xs")
                                := mkFilter conjPred "xs"
                                :| isClosedPair "p" "q"
                          ]
                            ++ sumRules
                            ++ mapLenRules
                        )
    mkMap ::
        forall a b.
        (Typeable a, Typeable b) =>
        TypeRep a ->
        TypeRep b ->
        Pattern ExprF ->
        Pattern ExprF ->
        Pattern ExprF
    mkMap trA trB fn xs =
        let listA = SomeTypeRep (typeRep @[a])
            listB = SomeTypeRep (typeRep @[b])
            fnTR = SomeTypeRep (typeRep @(a -> b))
            partTR = SomeTypeRep (typeRep @([a] -> [b]))
            primTR = SomeTypeRep (typeRep @((a -> b) -> [a] -> [b]))
         in pat
                ( EApp
                    listB
                    listA
                    (pat (EApp partTR fnTR (pat (EPrim primTR PMap)) fn))
                    xs
                )
      where
        _ = (trA, trB)
    mapFuseRule trElemA trElemB trElemC =
        fromMaybe [] $
            withStar trElemA $ \(trA :: TypeRep a) ->
                withStar trElemB $ \(trB :: TypeRep b) ->
                    withStar trElemC $ \(trC :: TypeRep c) ->
                        let fnAC = SomeTypeRep (typeRep @(a -> c))
                            var0 = pat (EVar (SomeTypeRep trA) 0)
                            gApplied = pat (EApp (SomeTypeRep trB) (SomeTypeRep trA) "g" var0)
                            fgApplied = pat (EApp (SomeTypeRep trC) (SomeTypeRep trB) "f" gApplied)
                            composed = pat (ELam fnAC (SomeTypeRep trA) fgApplied)
                         in Just
                                [ mkMap trB trC "f" (mkMap trA trB "g" "xs")
                                    := mkMap trA trC composed "xs"
                                    :| isClosedPair "f" "g"
                                ]

-- | Literal metadata for numeric types.
numLits :: SomeTypeRep -> Maybe (LitVal, LitVal, LitVal, Maybe LitVal)
numLits tr
    | tr == intTR = Just (LInt 0, LInt 1, LInt 2, Just (LInt (-1)))
    | tr == SomeTypeRep (typeRep @Int8) =
        Just (LInt8 0, LInt8 1, LInt8 2, Just (LInt8 (-1)))
    | tr == SomeTypeRep (typeRep @Int16) =
        Just (LInt16 0, LInt16 1, LInt16 2, Just (LInt16 (-1)))
    | tr == SomeTypeRep (typeRep @Int32) =
        Just (LInt32 0, LInt32 1, LInt32 2, Just (LInt32 (-1)))
    | tr == SomeTypeRep (typeRep @Int64) =
        Just (LInt64 0, LInt64 1, LInt64 2, Just (LInt64 (-1)))
    | tr == SomeTypeRep (typeRep @Integer) =
        Just (LInteger 0, LInteger 1, LInteger 2, Just (LInteger (-1)))
    | tr == SomeTypeRep (typeRep @Word) =
        Just (LWord 0, LWord 1, LWord 2, Nothing)
    | tr == SomeTypeRep (typeRep @Word8) =
        Just (LWord8 0, LWord8 1, LWord8 2, Nothing)
    | tr == SomeTypeRep (typeRep @Word16) =
        Just (LWord16 0, LWord16 1, LWord16 2, Nothing)
    | tr == SomeTypeRep (typeRep @Word32) =
        Just (LWord32 0, LWord32 1, LWord32 2, Nothing)
    | tr == SomeTypeRep (typeRep @Word64) =
        Just (LWord64 0, LWord64 1, LWord64 2, Nothing)
    | tr == doubleTR =
        Just
            ( LDouble (castDoubleToWord64 0)
            , LDouble (castDoubleToWord64 1)
            , LDouble (castDoubleToWord64 2)
            , Just (LDouble (castDoubleToWord64 (-1)))
            )
    | tr == floatTR =
        Just
            ( LFloat (castFloatToWord32 0)
            , LFloat (castFloatToWord32 1)
            , LFloat (castFloatToWord32 2)
            , Just (LFloat (castFloatToWord32 (-1)))
            )
    | otherwise = Nothing

bitsMeta :: SomeTypeRep -> Maybe (LitVal, LitVal, Int, Int -> Maybe LitVal)
bitsMeta tr
    | tr == intTR =
        Just
            ( LInt 0
            , LInt (complement 0)
            , finiteBitSize (0 :: Int)
            , Just . LInt . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Int8) =
        Just
            ( LInt8 0
            , LInt8 (complement 0)
            , 8
            , Just . LInt8 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Int16) =
        Just
            ( LInt16 0
            , LInt16 (complement 0)
            , 16
            , Just . LInt16 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Int32) =
        Just
            ( LInt32 0
            , LInt32 (complement 0)
            , 32
            , Just . LInt32 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Int64) =
        Just
            ( LInt64 0
            , LInt64 (complement 0)
            , 64
            , Just . LInt64 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Word) =
        Just
            ( LWord 0
            , LWord (complement 0)
            , finiteBitSize (0 :: Word)
            , Just . LWord . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Word8) =
        Just
            ( LWord8 0
            , LWord8 (complement 0)
            , 8
            , Just . LWord8 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Word16) =
        Just
            ( LWord16 0
            , LWord16 (complement 0)
            , 16
            , Just . LWord16 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Word32) =
        Just
            ( LWord32 0
            , LWord32 (complement 0)
            , 32
            , Just . LWord32 . shiftL 1
            )
    | tr == SomeTypeRep (typeRep @Word64) =
        Just
            ( LWord64 0
            , LWord64 (complement 0)
            , 64
            , Just . LWord64 . shiftL 1
            )
    | otherwise = Nothing

-- | TypeRep predicates via Reflect dictionaries.
boolTR
    , intTR
    , doubleTR
    , floatTR
    , textTR
    , dayTR
    , listTextTR
    , maybeIntTR
    , utcTimeTR ::
        SomeTypeRep
boolTR = SomeTypeRep (typeRep @Bool)
intTR = SomeTypeRep (typeRep @Int)
doubleTR = SomeTypeRep (typeRep @Double)
floatTR = SomeTypeRep (typeRep @Float)
textTR = SomeTypeRep (typeRep @T.Text)
dayTR = SomeTypeRep (typeRep @Day)
listTextTR = SomeTypeRep (typeRep @[T.Text])
maybeIntTR = SomeTypeRep (typeRep @(Maybe Int))
utcTimeTR = SomeTypeRep (typeRep @UTCTime)

isFloatTR :: SomeTypeRep -> Bool
isFloatTR tr = tr == doubleTR || tr == floatTR

hasNum :: SomeTypeRep -> Bool
hasNum tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (numDict @a))

hasOrd :: SomeTypeRep -> Bool
hasOrd tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (ordDict @a))

hasNumOrd :: SomeTypeRep -> Bool
hasNumOrd tr = hasNum tr && hasOrd tr

hasFrac :: SomeTypeRep -> Bool
hasFrac tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (fracDict @a))

hasFloating :: SomeTypeRep -> Bool
hasFloating tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (floatingDict @a))

hasIntegral :: SomeTypeRep -> Bool
hasIntegral tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (integralDict @a))

hasBits :: SomeTypeRep -> Bool
hasBits tr = fromMaybe False $ withStar tr $ \(_ :: TypeRep a) -> Just (isJust (bitsDict @a))

listElemTR :: SomeTypeRep -> Maybe SomeTypeRep
listElemTR tr
    | tr == SomeTypeRep (typeRep @[Int]) = Just intTR
    | tr == SomeTypeRep (typeRep @[Double]) = Just doubleTR
    | tr == SomeTypeRep (typeRep @[Bool]) = Just boolTR
    | tr == listTextTR = Just textTR
    | otherwise = Nothing

maybeElemTR :: SomeTypeRep -> Maybe SomeTypeRep
maybeElemTR tr
    | tr == maybeIntTR = Just intTR
    | tr == SomeTypeRep (typeRep @(Maybe Double)) = Just doubleTR
    | tr == SomeTypeRep (typeRep @(Maybe Bool)) = Just boolTR
    | tr == SomeTypeRep (typeRep @(Maybe T.Text)) = Just textTR
    | otherwise = Nothing
