{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | STUN conditional unification and piecewise affine threshold synthesis.
module DataFrame.Synthesis.Engine.Piecewise (
    CoveredCandidate (..),
    unifyPiecewise,
    unifyPiecewiseMasks,
    synthesizePiecewiseDouble,
    piecewiseArms,
) where

import Control.Monad.ST (runST)
import qualified Data.IntSet as IS
import qualified Data.List as L
import Data.Maybe (catMaybes, mapMaybe)
import Data.Ord (Down (..))
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import DataFrame.Expression.Operators (ifThenElse, (.>=.))
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (Expr (..), eSize)
import DataFrame.Synthesis.Engine.Constants (fitAffineDouble, mineThresholds)
import DataFrame.Synthesis.Engine.Types (BankEntry (..))

-- | A candidate expression paired with its cost and the row indices it covers.
data CoveredCandidate a = CoveredCandidate
    { ccExpr :: !(Expr a)
    , ccCost :: !Int
    , ccCoveredRows :: !IS.IntSet
    }

-- | Synthesize nested If trees from precomputed per-candidate row masks.
unifyPiecewiseMasks ::
    forall a.
    (Columnable a) =>
    Int ->
    IS.IntSet ->
    [CoveredCandidate a] ->
    [BankEntry Bool] ->
    [Expr a]
unifyPiecewiseMasks maxDepth requiredIndices annotatedVals predBank
    | IS.null requiredIndices || null annotatedVals = []
    | otherwise =
        let sortedVals = L.sortOn ccCost annotatedVals
            annotatedPreds =
                [ CoveredCandidate (beExpr p) (beCost p) (trueSetOf (beOut p))
                | p <- L.sortOn beCost predBank
                ]
         in solveMasks maxDepth requiredIndices sortedVals annotatedPreds
  where
    trueSetOf boolVec =
        IS.fromAscList
            [ i
            | i <- IS.toAscList requiredIndices
            , i < V.length boolVec && (boolVec V.! i)
            ]
    solveMasks ::
        Int ->
        IS.IntSet ->
        [CoveredCandidate a] ->
        [CoveredCandidate Bool] ->
        [Expr a]
    solveMasks depth remaining vals preds
        | IS.null remaining = []
        | Just cand <- L.find ((remaining `IS.isSubsetOf`) . ccCoveredRows) vals =
            [ccExpr cand]
        | depth <= 0 || null preds = []
        | otherwise =
            let bestCover sub =
                    maximum (0 : [IS.size (IS.intersection sub (ccCoveredRows v)) | v <- vals])
                scoredPreds =
                    L.sortOn
                        (\(_, _, _, gain, pCost) -> (Down gain, pCost))
                        [ ( ccExpr pCand
                          , thenReq
                          , elseReq
                          , bestCover thenReq + bestCover elseReq
                          , ccCost pCand
                          )
                        | pCand <- take 120 preds
                        , let thenReq = IS.intersection remaining (ccCoveredRows pCand)
                              elseReq = IS.difference remaining (ccCoveredRows pCand)
                        , not (IS.null thenReq) && not (IS.null elseReq)
                        ]
                trees =
                    [ ifThenElse pExpr tExpr fExpr
                    | (pExpr, thenReq, elseReq, _, _) <- take 16 scoredPreds
                    , tExpr <- take 2 (solveMasks (depth - 1) thenReq vals preds)
                    , fExpr <- take 2 (solveMasks (depth - 1) elseReq vals preds)
                    ]
             in L.sortOn eSize (take 8 trees)

-- | Synthesize nested If trees covering all target row indices using bank arms.
unifyPiecewise ::
    forall a.
    (Columnable a) =>
    Int ->
    IS.IntSet ->
    (V.Vector a -> Int -> Bool) ->
    [BankEntry a] ->
    [BankEntry Bool] ->
    [Expr a]
unifyPiecewise maxDepth requiredIndices rowOk valBank =
    unifyPiecewiseMasks
        maxDepth
        requiredIndices
        [ CoveredCandidate (beExpr b) (beCost b) (coverOf (beOut b))
        | b <- valBank
        ]
  where
    coverOf outVec =
        IS.fromAscList
            [ i
            | i <- IS.toAscList requiredIndices
            , i < V.length outVec && rowOk outVec i
            ]

-- | Discover 2-regime piecewise affine formulas (e.g. tiered bulk pricing).
synthesizePiecewiseDouble ::
    Double ->
    [(T.Text, VU.Vector Double)] ->
    VU.Vector Double ->
    [(Expr Double, VU.Vector Double, Double)]
synthesizePiecewiseDouble snapTol cols target
    | n < 4 || null cols = []
    | otherwise =
        L.sortOn (\(_, _, mse) -> mse) $
            concatMap fitColSplits cols
  where
    n = VU.length target
    fitColSplits (colName, xVec) =
        let thresholds = mineThresholds xVec target
         in catMaybes [tryThreshold colName xVec t | t <- thresholds]
    tryThreshold colName xVec thresh = do
        let hiIdx = [i | i <- [0 .. n - 1], (xVec VU.! i) >= thresh]
            loIdx = [i | i <- [0 .. n - 1], (xVec VU.! i) < thresh]
        if length hiIdx < 2 || length loIdx < 2
            then Nothing
            else do
                let subVec v idxs = VU.fromList [v VU.! i | i <- idxs]
                    xExpr = Col colName :: Expr Double
                (hiExpr, hiPred, hiMse) <-
                    fitAffineDouble snapTol xExpr (subVec xVec hiIdx) (subVec target hiIdx)
                (loExpr, loPred, loMse) <-
                    fitAffineDouble snapTol xExpr (subVec xVec loIdx) (subVec target loIdx)
                let cond = xExpr .>=. Lit thresh
                    fullExpr = ifThenElse cond hiExpr loExpr
                    predV = runST $ do
                        mv <- VUM.new n
                        sequence_
                            [ VUM.write mv rowIdx (hiPred VU.! k)
                            | (k, rowIdx) <- zip [0 ..] hiIdx
                            ]
                        sequence_
                            [ VUM.write mv rowIdx (loPred VU.! k)
                            | (k, rowIdx) <- zip [0 ..] loIdx
                            ]
                        VU.freeze mv
                    nHi = fromIntegral (length hiIdx)
                    nLo = fromIntegral (length loIdx)
                    mse = (nHi * hiMse + nLo * loMse) / fromIntegral n
                if show hiExpr == show loExpr
                    then Nothing
                    else Just (fullExpr, predV, mse)

-- | Two-regime fits: each bank predicate with its best affine arm per side.
piecewiseArms ::
    Double ->
    [BankEntry Bool] ->
    [(Expr Double, VU.Vector Double, Int)] ->
    VU.Vector Double ->
    [(Expr Double, VU.Vector Double, Double)]
piecewiseArms snapTol preds pool target =
    take 4 (L.sortOn (\(_, _, mse) -> mse) (mapMaybe split (take 40 preds)))
  where
    n = VU.length target
    arms = take 200 (L.sortOn (\(_, _, c) -> c) pool)
    split p
        | V.length (beOut p) /= n || length yes < 3 || length no < 3 = Nothing
        | otherwise = do
            (yesExpr, yesPred, yesMse) <- bestArm yes
            (noExpr, noPred, noMse) <- bestArm no
            let predV =
                    VU.replicate n 0
                        VU.// (zip yes (VU.toList yesPred) ++ zip no (VU.toList noPred))
                mse =
                    (fromIntegral (length yes) * yesMse + fromIntegral (length no) * noMse)
                        / fromIntegral n
            pure (ifThenElse (beExpr p) yesExpr noExpr, predV, mse)
      where
        yes = [i | i <- [0 .. n - 1], beOut p V.! i]
        no = [i | i <- [0 .. n - 1], not (beOut p V.! i)]
    bestArm rows =
        let sub v = VU.fromList [v VU.! i | i <- rows]
            fits = mapMaybe (\(e, v, _) -> fitAffineDouble snapTol e (sub v) (sub target)) arms
         in case L.sortOn (\(_, _, mse) -> mse) fits of
                (best : _) -> Just best
                [] -> Nothing
