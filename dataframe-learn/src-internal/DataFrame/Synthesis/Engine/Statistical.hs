{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}

-- | Statistical feature and formula scoring (Pearson R^2, MI, NegMSE).
module DataFrame.Synthesis.Engine.Statistical (
    scoreVector,
    rankStatisticalCandidates,
) where

import qualified Data.List as L
import Data.Ord (Down (..), comparing)
import qualified Data.Vector.Unboxed as VU

import DataFrame.Internal.Expression (Expr, prettyPrint)
import DataFrame.Internal.Statistics (
    meanSquaredError,
    mutualInformationBinned,
    variance',
 )
import DataFrame.Synthesis.Engine.Types (
    Candidate (..),
    CostModel,
    Verdict (..),
    costOfExpr,
 )
import DataFrame.Synthesis.Internal.Spec (LossObjective (..))

-- | Score a finite candidate vector against a target vector (higher is better).
scoreVector ::
    LossObjective -> VU.Vector Double -> VU.Vector Double -> Maybe Double
scoreVector obj target cand
    | n == 0 || VU.length cand /= n = Nothing
    | not (VU.all isFinite cand) || not (VU.all isFinite target) = Nothing
    | otherwise = case obj of
        PearsonR2 ->
            let varC = variance' cand
                varT = variance' target
             in if varC < 1e-18 || varT < 1e-18
                    then Nothing
                    else Just (pearsonR2 target cand)
        MutualInfo ->
            let varC = variance' cand
             in if varC < 1e-18
                    then Nothing
                    else mutualInformationBinned 10 target cand
        NegMSE ->
            negate <$> meanSquaredError target cand
  where
    n = VU.length target
    isFinite x = not (isNaN x) && not (isInfinite x)

pearsonR2 :: VU.Vector Double -> VU.Vector Double -> Double
pearsonR2 xs ys =
    let n = fromIntegral (VU.length xs)
        mx = VU.sum xs / n
        my = VU.sum ys / n
        (!sxy, !sxx, !syy) =
            VU.foldl'
                ( \(!xy, !xx, !yy) (x, y) ->
                    let dx = x - mx
                        dy = y - my
                     in (xy + dx * dy, xx + dx * dx, yy + dy * dy)
                )
                (0, 0, 0)
                (VU.zip xs ys)
        denom = sxx * syy
     in if denom <= 1e-24 then 0 else min 1.0 (max 0.0 ((sxy * sxy) / denom))

-- | Score, deduplicate, and rank statistical candidates (best first).
rankStatisticalCandidates ::
    CostModel ->
    LossObjective ->
    VU.Vector Double ->
    [(Expr Double, VU.Vector Double)] ->
    [Candidate (Expr Double)]
rankStatisticalCandidates costModel obj target raw =
    let scored =
            [ Candidate
                { candProgram = expr
                , candCost = costOfExpr costModel expr
                , candVerdict = Score s
                }
            | (expr, vec) <- raw
            , Just s <- [scoreVector obj target vec]
            ]
        -- Round scores to 1e-9 buckets when breaking ties by lower AST cost.
        key c =
            let s = scoreOf c
                bucket = round (s * 1e9) :: Integer
             in (Down bucket, candCost c, Down s)
        sorted = case obj of
            NegMSE -> L.sortBy (comparing (\c -> (parsimony c, candCost c))) scored
            _ -> L.sortBy (comparing key) scored
     in dedupByPrint sorted
  where
    scoreOf c = case candVerdict c of
        Score v -> v
        _ -> -(1 / 0)
    -- Bayesian information criterion: an extra node must pay for itself.
    parsimony c =
        let nD = fromIntegral (max 1 n) :: Double
            mse = max (1e-20 * (1 + targetVar)) (negate (scoreOf c))
         in fromIntegral
                (round (10 * (nD * log mse + fromIntegral (candCost c) * log nD)) :: Integer)
                / (10 :: Double)
    n = VU.length target
    targetVar =
        let mu = VU.sum target / fromIntegral (max 1 n)
         in VU.sum (VU.map (\y -> (y - mu) * (y - mu)) target) / fromIntegral (max 1 n)
    dedupByPrint = go []
      where
        go acc [] = reverse acc
        go acc (c : cs) =
            let pp = prettyPrint (candProgram c)
             in if pp `elem` map (prettyPrint . candProgram) acc
                    then go acc cs
                    else go (c : acc) cs
