{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeFamilies #-}

-- | Symbolic regression by genetic programming with hegg e-graph canonicalization.
module DataFrame.SymbolicRegression (
    module DataFrame.Model,
    UnOp (..),
    SRConfig (..),
    defaultSRConfig,
    SRModel (..),
) where

import Control.Exception (SomeException, evaluate, throw, try)
import qualified Data.List as L
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import System.IO.Unsafe (unsafePerformIO)

import DataFrame.Expression.Optimize (
    fastMathOptimizeConfig,
    optimizeExprWith,
 )
import DataFrame.Featurize.Internal (featureNames, targetDoubles)
import DataFrame.Internal.DataFrame (DataFrame)
import DataFrame.Internal.Expression (Expr (..), eSize)
import DataFrame.Model
import DataFrame.Operations.Core (columnAsDoubleVector)
import DataFrame.Random (mkGen)
import DataFrame.SymbolicRegression.Expr (
    UnOp (..),
    allUnOps,
    toDataFrameExpr,
 )
import DataFrame.SymbolicRegression.GP (GPParams (..), runGP)
import DataFrame.SymbolicRegression.Optimize (meanSquaredError, snapExpression)
import DataFrame.SymbolicRegression.Simplify (simplify)

data SRConfig = SRConfig
    { srSeed :: !Int
    , srPopSize :: !Int
    , srGenerations :: !Int
    , srMaxSize :: !Int
    , srTournament :: !Int
    , srCrossoverP :: !Double
    , srMutationP :: !Double
    , srOptimizeP :: !Double
    , srParsimony :: !Double
    , srUnaryOps :: ![UnOp]
    }
    deriving (Eq, Show)

defaultSRConfig :: SRConfig
defaultSRConfig =
    SRConfig
        { srSeed = 42
        , srPopSize = 200
        , srGenerations = 50
        , srMaxSize = 25
        , srTournament = 5
        , srCrossoverP = 0.9
        , srMutationP = 0.35
        , srOptimizeP = 0.35
        , srParsimony = 1.0e-3
        , srUnaryOps = allUnOps
        }

-- | A fitted symbolic regressor: best expression plus Pareto frontier.
data SRModel = SRModel
    { srBest :: !(Expr Double)
    , srBestMSE :: !Double
    , srPareto :: ![(Int, Double, Expr Double)]
    , srGenerationsRun :: !Int
    }

instance Fit SRConfig (Expr Double) where
    type ModelOf SRConfig (Expr Double) = SRModel
    fit = fitSymbolicRegression

instance Predict SRModel where
    type Prediction SRModel = Expr Double
    predict = srBest

-- | Search for an expression predicting @target@ from the other columns.
fitSymbolicRegression :: SRConfig -> Expr Double -> DataFrame -> SRModel
fitSymbolicRegression cfg target df =
    SRModel
        { srBest = bestExpr
        , srBestMSE = bestMse
        , srPareto = honest
        , srGenerationsRun = gens
        }
  where
    names = featureNames target df
    nameVec = V.fromList names
    cols = V.fromList (map (materialize df . Col) names)
    target' = targetDoubles target df
    n = VU.length target'
    nD = fromIntegral (max 1 n)
    muY = VU.sum target' / nD
    varY =
        max
            1e-12
            (VU.foldl' (\s y -> let d = y - muY in s + d * d) 0 target' / nD)
    params =
        GPParams
            { gpFeats = cols
            , gpN = n
            , gpTarget = target'
            , gpNVars = length names
            , gpUnOps = srUnaryOps cfg
            , gpPopSize = srPopSize cfg
            , gpGenerations = srGenerations cfg
            , gpMaxSize = srMaxSize cfg
            , gpTournament = srTournament cfg
            , gpCrossoverP = srCrossoverP cfg
            , gpMutationP = srMutationP cfg
            , gpOptimizeP = srOptimizeP cfg
            , gpParsimony = srParsimony cfg
            }
    (best, front, gens) = runGP params (mkGen (srSeed cfg))
    candidates = best : [e | (_, _, e) <- front]
    -- Search scores protected operators; report the real expression's error.
    scored =
        L.sortOn
            (\(sz, mse, _) -> (sz, mse))
            [ (eSize e', mse, e')
            | e <- candidates
            , let rawMse = meanSquaredError cols n target' e
            , let (eClean, _) = snapExpression cols n target' varY e rawMse
            , let e' = translate eClean
            , Just mse <- [safeActualMse e']
            , not (isNaN mse || isInfinite mse)
            ]
    honest = nonDominated scored
    eps = 1e-15 * varY
    nonDominated = go (1 / 0)
      where
        go _ [] = []
        go lowest (c@(_, mse, _) : rest)
            | mse < lowest - eps = c : go mse rest
            | otherwise = go lowest rest
    meanLit = Lit muY
    meanMse = VU.foldl' (\s y -> let d = muY - y in s + d * d) 0 target' / nD
    (bestMse, bestExpr) = case honest of
        [] ->
            let eBest = translate best
             in case safeActualMse eBest of
                    Just mBest | not (isNaN mBest || isInfinite mBest) -> (mBest, eBest)
                    _ -> (meanMse, meanLit)
        _ -> pickBest honest
    -- Select the cleanest accurate model: once relative error is negligible,
    -- require meaningful relative reduction per extra AST node to avoid bloat.
    pickBest [] = (meanMse, meanLit)
    pickBest (firstC : rest) =
        let (_, m0, e0) = L.foldl' step firstC rest
         in (m0, e0)
      where
        step cur@(curSz, curMse, _) cand@(candSz, candMse, _)
            | curMse <= 1e-13 * varY =
                -- Already exact to ~13 digits; only step up for 100x+ gain
                if candMse < 0.01 * curMse then cand else cur
            | candMse <= 1e-13 * varY = cand
            | otherwise =
                let dSz = fromIntegral (max 1 (candSz - curSz))
                    relGain = (curMse - candMse) / max 1e-30 curMse
                 in if relGain >= 0.002 * dSz then cand else cur
    safeActualMse e =
        unsafePerformIO $ do
            res <- try (evaluate (actualMse e)) :: IO (Either SomeException Double)
            pure $ case res of
                Right m -> Just m
                Left _ -> Nothing
    actualMse e =
        let predicted = materialize df e
         in VU.sum (VU.zipWith (\p y -> (p - y) * (p - y)) predicted target')
                / nD
    translate =
        optimizeExprWith fastMathOptimizeConfig . toDataFrameExpr nameVec . simplify

materialize :: DataFrame -> Expr Double -> VU.Vector Double
materialize df e = case columnAsDoubleVector e df of
    Right v -> v
    Left err -> throw err
