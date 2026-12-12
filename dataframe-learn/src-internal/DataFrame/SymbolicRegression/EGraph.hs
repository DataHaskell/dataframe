{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveTraversable #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Persistent hegg e-graph over parameterized symbolic-regression skeletons.
module DataFrame.SymbolicRegression.EGraph (
    SRF (..),
    SkelInfo (..),
    SREGraph,
    emptySREGraph,
    egraphNodeCount,
    insertSkeleton,
    lookupCanonical,
    saturateSREGraph,
    compactSREGraph,
    toSkeleton,
    fromSkeleton,
) where

import Control.Monad (forM_, unless, when)
import qualified Data.IntMap.Strict as IM
import qualified Data.List as L
import qualified Data.Set as S

import Data.Equality.Analysis (Analysis (..))
import Data.Equality.Graph (
    ClassId,
    EClass (..),
    ENode (..),
    emptyEGraph,
    find,
 )
import qualified Data.Equality.Graph as EG
import Data.Equality.Graph.Internal (EGraph (classes))
import Data.Equality.Graph.Lens ((^.), _class, _data, _memo)
import Data.Equality.Graph.Monad (
    EGraphM,
    add,
    get,
    merge,
    rebuild,
    represent,
    runEGraphM,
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
import Data.Equality.Saturation (Fix (..), Rewrite (..), RewriteCondition)
import Data.Equality.Saturation.Scheduler (
    BackoffScheduler (..),
    Scheduler (..),
 )

import DataFrame.SymbolicRegression.Expr (BinOp (..), SRExpr (..), UnOp (..))

-- | Base functor for parameterized SR expression skeletons.
data SRF child
    = FVar !Int
    | FParam
    | FZero
    | FOne
    | FUn !UnOp child
    | FBin !BinOp child child
    deriving (Eq, Ord, Show, Functor, Foldable, Traversable)

-- | Bottom-up e-class analysis tracking minimum-size skeleton and constantness.
data SkelInfo = SkelInfo
    { siCost :: !Int
    , siParams :: !Int
    , siTree :: !(Fix SRF)
    , siHasVar :: !Bool
    , siExactZero :: !Bool
    , siExactOne :: !Bool
    }
    deriving (Eq, Show)

newtype WrapFix = WrapFix (Fix SRF)

instance Eq WrapFix where
    WrapFix a == WrapFix b = a == b

instance Ord WrapFix where
    compare (WrapFix a) (WrapFix b) = cmpFix a b

cmpFix :: Fix SRF -> Fix SRF -> Ordering
cmpFix (Fix a) (Fix b) = compare (fmap WrapFix a) (fmap WrapFix b)

skelKey :: SkelInfo -> (Int, Int, WrapFix)
skelKey s = (siCost s, siParams s, WrapFix (siTree s))

instance Analysis SkelInfo SRF where
    makeA = evalSkelInfo
    joinA a b =
        let best = if skelKey a <= skelKey b then a else b
         in SkelInfo
                { siCost = siCost best
                , siParams = siParams best
                , siTree = siTree best
                , siHasVar = siHasVar a && siHasVar b
                , siExactZero = siExactZero a || siExactZero b
                , siExactOne = siExactOne a || siExactOne b
                }
    modifyA cl eg0 =
        let cid = find cl eg0
            info = eg0 ^. _class cid . _data
            clsNodes = eClassNodes (eg0 ^. _class cid)
            mergeAtom atomNode atomFix
                | S.member atomNode clsNodes = eg0
                | otherwise =
                    let (newC, eg1) = runEGraphM eg0 (represent atomFix)
                        (_, eg2) = runEGraphM eg1 (merge cid newC)
                     in eg2
         in if siExactZero info && not (siExactOne info)
                then mergeAtom (Node FZero) (Fix FZero)
                else
                    if siExactOne info && not (siExactZero info)
                        then mergeAtom (Node FOne) (Fix FOne)
                        else
                            if not (siHasVar info) && not (siExactZero info) && not (siExactOne info)
                                then mergeAtom (Node FParam) (Fix FParam)
                                else eg0

evalSkelInfo :: SRF SkelInfo -> SkelInfo
evalSkelInfo node = case node of
    FVar j ->
        SkelInfo
            { siCost = 1
            , siParams = 0
            , siTree = Fix (FVar j)
            , siHasVar = True
            , siExactZero = False
            , siExactOne = False
            }
    FParam ->
        SkelInfo
            { siCost = 1
            , siParams = 1
            , siTree = Fix FParam
            , siHasVar = False
            , siExactZero = False
            , siExactOne = False
            }
    FZero ->
        SkelInfo
            { siCost = 1
            , siParams = 0
            , siTree = Fix FZero
            , siHasVar = False
            , siExactZero = True
            , siExactOne = False
            }
    FOne ->
        SkelInfo
            { siCost = 1
            , siParams = 0
            , siTree = Fix FOne
            , siHasVar = False
            , siExactZero = False
            , siExactOne = True
            }
    FUn op c ->
        let isZero =
                (op == SNeg || op == SSquare || op == SCube || op == SSin || op == SSqrt)
                    && siExactZero c
            isOne =
                ((op == SSquare || op == SCube || op == SRecip || op == SSqrt) && siExactOne c)
                    || ((op == SCos || op == SExp) && siExactZero c)
         in SkelInfo
                { siCost = 1 + siCost c
                , siParams = siParams c
                , siTree = Fix (FUn op (siTree c))
                , siHasVar = siHasVar c
                , siExactZero = isZero
                , siExactOne = isOne
                }
    FBin op a b ->
        let isZero = case op of
                SAdd -> siExactZero a && siExactZero b
                SSub -> siExactZero a && siExactZero b
                SMul -> siExactZero a || siExactZero b
                SDiv -> siExactZero a && not (siExactZero b)
            isOne = case op of
                SAdd -> (siExactOne a && siExactZero b) || (siExactZero a && siExactOne b)
                SSub -> siExactOne a && siExactZero b
                SMul -> siExactOne a && siExactOne b
                SDiv -> siExactOne a && siExactOne b
         in SkelInfo
                { siCost = 1 + siCost a + siCost b
                , siParams = siParams a + siParams b
                , siTree = Fix (FBin op (siTree a) (siTree b))
                , siHasVar = siHasVar a || siHasVar b
                , siExactZero = isZero
                , siExactOne = isOne
                }

type CompiledRule = (Int, Rewrite SkelInfo SRF, ((Query SRF, Var), VarsState))

-- | Persistent e-graph state bundled with pre-compiled rewrite queries.
data SREGraph = SREGraph
    { sregGraph :: !(EG.EGraph SkelInfo SRF)
    , sregUnOps :: ![UnOp]
    , sregRules :: ![CompiledRule]
    , sregMaxId :: !ClassId
    }

emptySREGraph :: [UnOp] -> SREGraph
emptySREGraph unOps =
    SREGraph
        { sregGraph = emptyEGraph
        , sregUnOps = unOps
        , sregRules = compileRules (srRules unOps)
        , sregMaxId = -1
        }

egraphNodeCount :: SREGraph -> Int
egraphNodeCount sreg = sizeNM (sregGraph sreg ^. _memo)

-- | Extract parameterized skeleton and constant vector from an 'SRExpr'.
toSkeleton :: SRExpr -> (Fix SRF, [Double])
toSkeleton = go
  where
    go (SVar j) = (Fix (FVar j), [])
    go (SConst 0) = (Fix FZero, [])
    go (SConst 1) = (Fix FOne, [])
    go (SConst c) = (Fix FParam, [c])
    go (SUn op a) =
        let (fa, va) = go a
         in (Fix (FUn op fa), va)
    go (SBin op a b) =
        let (fa, va) = go a
            (fb, vb) = go b
         in (Fix (FBin op fa fb), va ++ vb)

-- | Reify a skeleton to 'SRExpr', filling 'FParam' slots left-to-right.
fromSkeleton :: [Double] -> Fix SRF -> SRExpr
fromSkeleton vals root = fst (go vals root)
  where
    go vs (Fix (FVar j)) = (SVar j, vs)
    go vs (Fix FZero) = (SConst 0, vs)
    go vs (Fix FOne) = (SConst 1, vs)
    go vs (Fix FParam) = case vs of
        (v : rest) -> (SConst v, rest)
        [] -> (SConst 1, [])
    go vs (Fix (FUn op a)) =
        let (ea, vs') = go vs a
         in (SUn op ea, vs')
    go vs (Fix (FBin op a b)) =
        let (ea, vs1) = go vs a
            (eb, vs2) = go vs1 b
         in (SBin op ea eb, vs2)

maxLiveClassId :: EG.EGraph SkelInfo SRF -> ClassId
maxLiveClassId eg = maybe (-1) fst (IM.lookupMax (classes eg))

-- | Insert a skeleton, rebuild congruence, and return its class & min form.
insertSkeleton :: SRExpr -> SREGraph -> (ClassId, SRExpr, Int, SREGraph)
insertSkeleton expr sreg =
    let (skel, vals) = toSkeleton expr
        (cid0, eg1) =
            runEGraphM (sregGraph sreg) $ do
                c <- represent skel
                rebuild
                pure c
        cid = find cid0 eg1
        info = eg1 ^. _class cid . _data
        nP = siParams info
        fillVals = if length vals == nP then vals else replicate nP 1.0
        minExpr = fromSkeleton fillVals (siTree info)
        !newMax = max (sregMaxId sreg) (max cid0 (max cid (maxLiveClassId eg1)))
     in (cid, minExpr, nP, sreg{sregGraph = eg1, sregMaxId = newMax})

-- | Look up the canonical e-class and minimal skeleton if present.
lookupCanonical :: ClassId -> SREGraph -> Maybe (ClassId, Fix SRF, Int)
lookupCanonical cid0 sreg
    | cid0 < 0 || cid0 > sregMaxId sreg = Nothing
    | otherwise =
        let eg = sregGraph sreg
            cid = find cid0 eg
         in case IM.lookup cid (classes eg) of
                Nothing -> Nothing
                Just cls ->
                    let info = eClassData cls
                     in Just (cid, siTree info, siParams info)

-- | Run bounded equality saturation to merge equivalent skeletons.
saturateSREGraph :: Int -> Int -> SREGraph -> SREGraph
saturateSREGraph maxIters nodeCap sreg =
    let (_, eg') = runEGraphM (sregGraph sreg) (go 0 IM.empty)
        !newMax = max (sregMaxId sreg) (maxLiveClassId eg')
     in sreg{sregGraph = eg', sregMaxId = newMax}
  where
    sched = BackoffScheduler 600 4
    compiled = sregRules sreg
    go !iter !stats
        | iter >= maxIters = pure ()
        | otherwise = do
            egr <- get
            let beforeNodes = sizeNM (egr ^. _memo)
                beforeClasses = IM.size (classes egr)
            unless (beforeNodes >= nodeCap) $ do
                let db = eGraphToDatabase egr
                    (!matches, !newStats) =
                        L.foldl' (stepRule db iter) ([], stats) compiled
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
        Database SRF ->
        Int ->
        ( [(Rewrite SkelInfo SRF, Match, VarsState)]
        , IM.IntMap (Stat SRF BackoffScheduler)
        ) ->
        CompiledRule ->
        ( [(Rewrite SkelInfo SRF, Match, VarsState)]
        , IM.IntMap (Stat SRF BackoffScheduler)
        )
    stepRule db iter (!acc, !stMap) (rwId, rw, (q, vss)) =
        case IM.lookup rwId stMap of
            Just s | isBanned @SRF @BackoffScheduler iter s -> (acc, stMap)
            cur ->
                let ms = take 400 (ematch db q)
                    stMap' = updateStats sched iter rwId rw cur stMap ms
                    tagged = [(rw, m, vss) | m <- ms]
                 in (tagged ++ acc, stMap')
    applyMatch ::
        (Rewrite SkelInfo SRF, Match, VarsState) -> EGraphM SkelInfo SRF ()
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
        VarsState -> Subst -> SRF (Pattern SRF) -> EGraphM SkelInfo SRF ClassId
    reprPat vss subst node = do
        nodeIds <- traverse resolveChild node
        add (Node nodeIds)
      where
        resolveChild (VariablePattern v) =
            case lookupSubst (findVarName vss v) subst of
                Nothing -> error "SREGraph.reprPat: unbound pattern variable"
                Just cid -> pure cid
        resolveChild (NonVariablePattern p) = reprPat vss subst p

-- | Rebuild a fresh e-graph seeded only with the surviving elite expressions.
compactSREGraph :: [SRExpr] -> SREGraph -> ([ClassId], SREGraph)
compactSREGraph elites sreg =
    let fresh = emptySREGraph (sregUnOps sreg)
        skels = map (fst . toSkeleton) elites
        (cids, eg1) =
            runEGraphM (sregGraph fresh) $ do
                cs <- mapM represent skels
                rebuild
                pure cs
        max1 = L.foldl' max (maxLiveClassId eg1) cids
        sat = saturateSREGraph 1 6000 fresh{sregGraph = eg1, sregMaxId = max1}
        eg2 = sregGraph sat
        cids' = map (`find` eg2) cids
     in (cids', sat)

compileRules :: [Rewrite SkelInfo SRF] -> [CompiledRule]
compileRules rws =
    [(rwId, rw, extractQuery rw) | (rwId, rw) <- zip [1 ..] rws]
  where
    extractQuery (r :| _) = extractQuery r
    extractQuery (lhs := _) = compileToQuery lhs
    extractQuery (lhs :=> _) = compileToQuery lhs

notZero :: String -> RewriteCondition SkelInfo SRF
notZero var vss subst egr =
    case lookupSubst (findVarName vss var) subst of
        Nothing -> False
        Just cid -> not (siExactZero (egr ^. _class cid . _data))

srRules :: [UnOp] -> [Rewrite SkelInfo SRF]
srRules unOps =
    baseRules
        ++ [pSub pZero "x" := pNeg "x" | hasNeg]
        ++ [pMul "x" "x" := pSq "x" | hasSq]
        ++ [pMul "x" (pSq "x") := pCube "x" | hasCube && hasSq]
        ++ [pDiv pOne "x" := pRecip "x" | hasRecip]
        ++ [pMul "x" (pRecip "y") := pDiv "x" "y" | hasRecip]
  where
    hasNeg = SNeg `elem` unOps
    hasSq = SSquare `elem` unOps
    hasCube = SCube `elem` unOps
    hasRecip = SRecip `elem` unOps

    pZero = pat FZero
    pOne = pat FOne
    pParam = pat FParam
    pAdd a b = pat (FBin SAdd a b)
    pSub a b = pat (FBin SSub a b)
    pMul a b = pat (FBin SMul a b)
    pDiv a b = pat (FBin SDiv a b)
    pNeg a = pat (FUn SNeg a)
    pSq a = pat (FUn SSquare a)
    pCube a = pat (FUn SCube a)
    pRecip a = pat (FUn SRecip a)
    pExp a = pat (FUn SExp a)
    pLog a = pat (FUn SLog a)

    baseRules =
        [ -- Commutativity & bounded associativity
          pAdd "x" "y" := pAdd "y" "x"
        , pMul "x" "y" := pMul "y" "x"
        , pAdd (pAdd "x" "y") "z" := pAdd "x" (pAdd "y" "z")
        , pMul (pMul "x" "y") "z" := pMul "x" (pMul "y" "z")
        , -- Identity & cancellation
          pAdd "x" pZero := "x"
        , pSub "x" pZero := "x"
        , pSub "x" "x" := pZero
        , pMul "x" pZero := pZero
        , pMul "x" pOne := "x"
        , pDiv "x" pOne := "x"
        , pDiv pZero "x" := pZero :| notZero "x"
        , pDiv "x" "x" := pOne :| notZero "x"
        , pAdd (pSub "x" "y") "y" := "x"
        , pSub (pAdd "x" "y") "y" := "x"
        , pMul (pDiv "x" "y") "y" := "x" :| notZero "y"
        , pDiv (pMul "x" "y") "y" := "x" :| notZero "y"
        , -- Parametric constant absorption across products/quotients/sums
          pMul (pMul pParam "x") pParam := pMul pParam "x"
        , pMul (pMul pParam "x") (pMul pParam "y") := pMul pParam (pMul "x" "y")
        , pDiv (pMul pParam "x") pParam := pMul pParam "x"
        , pDiv pParam (pMul pParam "x") := pDiv pParam "x"
        , pDiv (pMul pParam "x") (pMul pParam "y") := pMul pParam (pDiv "x" "y")
        , pAdd (pAdd pParam "x") pParam := pAdd pParam "x"
        , pSub (pAdd pParam "x") pParam := pAdd pParam "x"
        , pAdd (pSub "x" pParam) pParam := pSub "x" pParam
        , pSub (pSub "x" pParam) pParam := pSub "x" pParam
        , -- Fraction normalization
          pDiv (pDiv "x" "y") "z" := pDiv "x" (pMul "y" "z")
        , pDiv "x" (pDiv "y" "z") := pDiv (pMul "x" "z") "y"
        , pMul (pDiv "x" "y") (pDiv "z" "w") := pDiv (pMul "x" "z") (pMul "y" "w")
        , -- Unary identities
          pNeg (pNeg "x") := "x"
        , pAdd "x" (pNeg "y") := pSub "x" "y"
        , pSub "x" (pNeg "y") := pAdd "x" "y"
        , pMul (pNeg "x") (pNeg "y") := pMul "x" "y"
        , pSq (pNeg "x") := pSq "x"
        , pRecip (pRecip "x") := "x" :| notZero "x"
        , pLog (pExp "x") := "x"
        ]
