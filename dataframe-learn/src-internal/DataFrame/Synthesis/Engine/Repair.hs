{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Sketch hole completion (bank + Dual-AD LM) and minimal-edit repair.
module DataFrame.Synthesis.Engine.Repair (
    completeSketch,
    repairExpr,
) where

import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Type.Reflection (typeRep)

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
import DataFrame.Expression.Optimize (optimizeExpr)
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable, toDoubleVector)
import DataFrame.Internal.DataFrame (DataFrame, dataframeDimensions, getColumn)
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (..),
    Expr (..),
    SomeExpr (..),
    UnOpId (..),
    UnaryOp (..),
    builtinOf,
    prettyPrint,
 )
import DataFrame.Internal.Expression.Reflect (
    Dict (..),
    floatingDict,
    integralDict,
    numDict,
    ordDict,
 )
import DataFrame.Synthesis.Engine.Cegis (
    MaterializedDomain (..),
    materializeDomain,
    verifyCandidate,
 )
import DataFrame.Synthesis.Engine.Constants (fitDoubleSketchHoles)
import DataFrame.Synthesis.Engine.Enumerate (
    EnumResult (..),
    EnumStatus (..),
    MultiBank,
    buildSeedContext,
    enumerateBank,
    lookupEntriesUpTo,
 )
import DataFrame.Synthesis.Engine.Statistical (rankStatisticalCandidates)
import DataFrame.Synthesis.Engine.Types (
    BankEntry (..),
    Candidate (..),
    Outcome (..),
    SynthesisConfig (..),
    Verdict (..),
    costOfExpr,
    evalRowSafe,
 )
import DataFrame.Synthesis.Internal.Grammar (
    ConstantConfig (..),
    Grammar (..),
 )
import DataFrame.Synthesis.Internal.Sketch (
    HoleSpec (..),
    Sketch (..),
    fillSketch,
    sketchHoleSpecs,
    sketchSize,
 )
import DataFrame.Synthesis.Internal.Spec (
    Requirement (..),
    Spec (..),
    specInputNames,
 )

-- | Complete typed holes in a Sketch to satisfy an exact or statistical Spec.
completeSketch ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Sketch a ->
    Outcome (Expr a)
completeSketch cfg grammar spec sketch
    | null holeSpecs =
        case fillSketch M.empty sketch of
            Left _ -> NoProgram
            Right expr -> finalizeCandidates cfg spec [optimizeExpr expr]
    | otherwise =
        let lmCands = tryLmSketchFit
            holeBudget = max 4 (min 7 (scMaxSize cfg - sketchSize sketch + length holeSpecs + 2))
            evalDf = activeFrameOf cfg spec
            seedCtx = buildSeedContext evalDf (specInputNames spec) [] (statTargetOf spec)
            bankCfg = cfg{scMaxSize = holeBudget, scBankCap = min 200 (scBankCap cfg)}
         in case enumerateBank bankCfg grammar seedCtx evalDf of
                EnumResult mb status ->
                    let assignments = enumerateHoleFills holeBudget mb holeSpecs
                        filled =
                            L.take (scMaxEvaluations cfg) $
                                [ optimizeExpr e
                                | fillMap <- assignments
                                , Right e <- [fillSketch fillMap sketch]
                                ]
                     in case finalizeCandidates cfg spec (lmCands ++ filled) of
                            NoProgram | status == SearchBudgetHit -> BudgetExceeded
                            out -> out
  where
    holeSpecs = sketchHoleSpecs sketch
    tryLmSketchFit :: [Expr a]
    tryLmSketchFit
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
            let df = spFrame spec
                colMap =
                    M.fromList
                        [ (nm, vec)
                        | nm <- specInputNames spec
                        , Just col <- [getColumn nm df]
                        , Right vec <- [toDoubleVector col]
                        ]
                mTarget = case spRequirement spec of
                    StatisticalReq tgt _ -> Just tgt
                    ExactReq (Just wantVec) _
                        | V.all (/= Nothing) wantVec ->
                            Just (VU.fromList (catMaybes (V.toList wantVec)))
                    _ -> Nothing
                snapTol = cdSnapTolerance (gConstantConfig grammar)
             in case mTarget >>= \t -> fitDoubleSketchHoles snapTol colMap t sketch of
                    Just (fitted, _) -> [optimizeExpr fitted]
                    Nothing -> []
        | otherwise = []

enumerateHoleFills ::
    Int -> MultiBank -> [HoleSpec] -> [M.Map T.Text SomeExpr]
enumerateHoleFills maxHoleCost mb specs =
    map snd $
        L.sortOn fst $
            L.take 4000 (go specs)
  where
    go :: [HoleSpec] -> [(Int, M.Map T.Text SomeExpr)]
    go [] = [(0, M.empty)]
    go [HoleSpec nm (_ :: Proxy h)] =
        [ (beCost b, M.singleton nm (SomeExpr (beExpr b)))
        | b <- L.take 80 (lookupEntriesUpTo @h maxHoleCost mb)
        ]
    go (HoleSpec nm (_ :: Proxy h) : rest) =
        let here = L.take 32 (lookupEntriesUpTo @h maxHoleCost mb)
            tails = L.take 120 (go rest)
         in [ (beCost b + cRest, M.insert nm (SomeExpr (beExpr b)) mRest)
            | b <- here
            , (cRest, mRest) <- tails
            ]

-- | Repair a faulty expression via minimal 1-node and 2-node AST mutations.
repairExpr ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Expr a ->
    Outcome (Expr a)
repairExpr cfg grammar spec faulty =
    let evalDf = activeFrameOf cfg spec
        seedCtx = buildSeedContext evalDf (specInputNames spec) [] (statTargetOf spec)
        bankCfg = cfg{scMaxSize = 4, scBankCap = 80}
        mBank = Just (enumBank (enumerateBank bankCfg grammar seedCtx evalDf))
        edits1 = dedupExprs (oneStepEdits mBank faulty ++ sketchRefitEdits faulty)
     in case finalizeCandidates cfg spec edits1 of
            s@Solved{} -> s
            _ ->
                let edits2 =
                        dedupExprs $
                            concatMap (oneStepEdits Nothing) (L.take 48 edits1)
                 in finalizeCandidates cfg spec edits2
  where
    sketchRefitEdits :: Expr a -> [Expr a]
    sketchRefitEdits e
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
            [ cand
            | sk <- singleLiteralHoleSketches 0 e
            , Solved best _ <- [completeSketch cfg grammar spec sk]
            , let cand = candProgram best
            ]
        | otherwise = []

singleLiteralHoleSketches :: Int -> Expr Double -> [Sketch Double]
singleLiteralHoleSketches idx expr = case expr of
    Lit _ -> [SHole ("__p" <> T.pack (show idx))]
    Unary (op :: op b Double) (x :: Expr b)
        | Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
            [SUnary op sx | sx <- singleLiteralHoleSketches (idx + 1) x]
    Binary (op :: op c b Double) (l :: Expr c) (r :: Expr b)
        | Just Refl <- testEquality (typeRep @c) (typeRep @Double)
        , Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
            [SBinary op sl (SExpr r) | sl <- singleLiteralHoleSketches (idx + 1) l]
                ++ [SBinary op (SExpr l) sr | sr <- singleLiteralHoleSketches (idx + 17) r]
    If c t e ->
        [SIf sc (SExpr t) (SExpr e) | sc <- singleBoolHoleSketches (idx + 1) c]
            ++ [SIf (SExpr c) st (SExpr e) | st <- singleLiteralHoleSketches (idx + 31) t]
            ++ [SIf (SExpr c) (SExpr t) se | se <- singleLiteralHoleSketches (idx + 47) e]
    _ -> []

singleBoolHoleSketches :: Int -> Expr Bool -> [Sketch Bool]
singleBoolHoleSketches idx expr = case expr of
    Binary (op :: op c b Bool) (l :: Expr c) (r :: Expr b)
        | Just Refl <- testEquality (typeRep @c) (typeRep @Double)
        , Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
            [SBinary op sl (SExpr r) | sl <- singleLiteralHoleSketches (idx + 1) l]
                ++ [SBinary op (SExpr l) sr | sr <- singleLiteralHoleSketches (idx + 13) r]
    _ -> []

-- | Generate 1-edit neighbors (operator swaps, literal nudges, subtree swaps).
oneStepEdits ::
    forall x. (Columnable x) => Maybe MultiBank -> Expr x -> [Expr x]
oneStepEdits mBank expr =
    localNodeMutations expr ++ childMutations expr ++ bankReplacements
  where
    bankReplacements = case mBank of
        Nothing -> []
        Just mb -> [beExpr b | b <- L.take 16 (lookupEntriesUpTo @x 3 mb)]
    childMutations :: Expr x -> [Expr x]
    childMutations node = case node of
        Unary op sub -> [Unary op sub' | sub' <- oneStepEdits mBank sub]
        Binary op l r ->
            [Binary op l' r | l' <- oneStepEdits mBank l]
                ++ [Binary op l r' | r' <- oneStepEdits mBank r]
        If c t e ->
            [ifThenElse c' t e | c' <- oneStepEdits mBank c]
                ++ [ifThenElse c t' e | t' <- oneStepEdits mBank t]
                ++ [ifThenElse c t e' | e' <- oneStepEdits mBank e]
        _ -> []
    localNodeMutations :: Expr x -> [Expr x]
    localNodeMutations node = case node of
        Lit v
            | Just Refl <- testEquality (typeRep @x) (typeRep @Int) ->
                [Lit (v + 1), Lit (v - 1), Lit 0, Lit 1, Lit (negate v)]
            | Just Refl <- testEquality (typeRep @x) (typeRep @Double) ->
                [Lit (v + 1.0), Lit (v - 1.0), Lit 0.0, Lit 1.0, Lit (negate v)]
            | Just Refl <- testEquality (typeRep @x) (typeRep @Bool) ->
                [Lit (not v)]
            | otherwise -> []
        Unary (op :: op b x) (sub :: Expr b) ->
            let dropUnary = case testEquality (typeRep @b) (typeRep @x) of
                    Just Refl -> [sub]
                    Nothing -> []
                swaps = case builtinOf (unaryId op) of
                    Just UNegate | Just Refl <- testEquality (typeRep @b) (typeRep @x) ->
                        case numDict @x of
                            Just Dict -> [abs sub]
                            Nothing -> []
                    Just UAbs | Just Refl <- testEquality (typeRep @b) (typeRep @x) ->
                        case numDict @x of
                            Just Dict -> [negate sub]
                            Nothing -> []
                    _ -> []
             in dropUnary ++ swaps
        Binary (op :: op c b x) (l :: Expr c) (r :: Expr b) ->
            binarySwaps (builtinOf (binaryId op)) l r
        If c t e -> [ifThenElse (F.not c) t e, ifThenElse c e t, t, e]
        _ -> []

binarySwaps ::
    forall c b x.
    (Columnable c, Columnable b, Columnable x) =>
    Maybe BinOpId ->
    Expr c ->
    Expr b ->
    [Expr x]
binarySwaps mBid l r = case mBid of
    Just bid
        | bid `elem` [BLt, BLeq, BGt, BGeq, BEq, BNeq]
        , Just Refl <- testEquality (typeRep @c) (typeRep @b)
        , Just Refl <- testEquality (typeRep @x) (typeRep @Bool) ->
            let eqOps = [l .==. r, l ./=. r]
                ordOps = case ordDict @c of
                    Just Dict -> [l .<. r, l .<=. r, l .>. r, l .>=. r, r .<. l, r .<=. l]
                    Nothing -> []
             in ordOps ++ eqOps
        | bid `elem` [BAnd, BOr]
        , Just Refl <- testEquality (typeRep @c) (typeRep @Bool)
        , Just Refl <- testEquality (typeRep @b) (typeRep @Bool)
        , Just Refl <- testEquality (typeRep @x) (typeRep @Bool) ->
            [ l .||. r
            , l .&&. r
            , F.not l .&&. r
            , l .&&. F.not r
            , F.not l .||. r
            , l .||. F.not r
            , l
            , r
            ]
        | bid `elem` [BAdd, BSub, BMult, BDivide, BDiv, BMod, BMin, BMax]
        , Just Refl <- testEquality (typeRep @c) (typeRep @x)
        , Just Refl <- testEquality (typeRep @b) (typeRep @x) ->
            let numOps = case numDict @x of
                    Just Dict -> [l + r, l - r, r - l, l * r]
                    Nothing -> []
                fracOps = case floatingDict @x of
                    Just Dict -> [l / r, r / l]
                    Nothing -> []
                intOps = case integralDict @x of
                    Just Dict -> [F.div l r, F.mod l r]
                    Nothing -> []
                mmOps = case ordDict @x of
                    Just Dict -> [F.min l r, F.max l r]
                    Nothing -> []
             in numOps ++ fracOps ++ intOps ++ mmOps ++ [l, r]
    _ -> []

finalizeCandidates ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Spec a ->
    [Expr a] ->
    Outcome (Expr a)
finalizeCandidates cfg spec exprs = case spRequirement spec of
    StatisticalReq target obj ->
        let df = spFrame spec
            pairs =
                catMaybes
                    [ case evalRowSafe @Double df e of
                        Just v -> Just (e, VU.convert v)
                        Nothing -> Nothing
                    | e <- exprs
                    ]
            ranked = rankStatisticalCandidates (scCost cfg) obj target pairs
         in case ranked of
                (best : rest) -> Solved best (L.take (scAlternatives cfg) rest)
                [] -> NoProgram
    ExactReq{} ->
        let checked =
                [ Candidate
                    { candProgram = e
                    , candCost = costOfExpr (scCost cfg) e
                    , candVerdict = v
                    }
                | e <- exprs
                , let v = verifyCandidate cfg spec e
                , not (isRefuted v)
                ]
            sorted = L.sortOn candCost (dedupCands checked)
         in case sorted of
                (best : rest) -> Solved best (L.take (scAlternatives cfg) rest)
                [] -> NoProgram
  where
    isRefuted (Refuted _) = True
    isRefuted _ = False

activeFrameOf :: SynthesisConfig -> Spec a -> DataFrame
activeFrameOf cfg spec =
    let df = spFrame spec
        (n, _) = dataframeDimensions df
     in if n > 0
            then df
            else mdFrame (materializeDomain (scSeed cfg) (spDomain spec) df)

statTargetOf :: Spec a -> Maybe (VU.Vector Double)
statTargetOf spec = case spRequirement spec of
    StatisticalReq tgt _ -> Just tgt
    _ -> Nothing

dedupExprs :: [Expr a] -> [Expr a]
dedupExprs = go []
  where
    go acc [] = reverse acc
    go acc (e : es)
        | prettyPrint e `elem` map prettyPrint acc = go acc es
        | otherwise = go (e : acc) es

dedupCands :: [Candidate (Expr a)] -> [Candidate (Expr a)]
dedupCands = go []
  where
    go acc [] = reverse acc
    go acc (c : cs)
        | prettyPrint (candProgram c) `elem` map (prettyPrint . candProgram) acc =
            go acc cs
        | otherwise = go (c : acc) cs
