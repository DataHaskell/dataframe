{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Learn.Symbolic (tests) where

import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (TypedColumn (..), toVector)
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.Expression (Expr, eSize)
import DataFrame.Internal.Interpreter (interpret)
import qualified DataFrameApi as D

import DataFrame.PCA.Kernel
import DataFrame.SVM.RFF
import DataFrame.SymbolicRegression
import DataFrame.SymbolicRegression.EGraph (
    emptySREGraph,
    insertSkeleton,
    lookupCanonical,
    saturateSREGraph,
 )
import DataFrame.SymbolicRegression.Expr
import DataFrame.SymbolicRegression.Optimize (meanSquaredError)
import DataFrame.SymbolicRegression.Simplify (simplify)

import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Test.HUnit

interpD :: D.DataFrame -> Expr Double -> [Double]
interpD df e = case interpret @Double df e of
    Right (TColumn c) -> either (const []) VU.toList (toVector @Double @VU.Vector c)
    Left err -> error (show err)

interpI :: D.DataFrame -> Expr Int -> [Int]
interpI df e = case interpret @Int df e of
    Right (TColumn c) -> either (const []) VU.toList (toVector @Int @VU.Vector c)
    Left err -> error (show err)

testSRRecovers :: Test
testSRRecovers = TestCase $ do
    let xs = [-3, -2, -1, 0, 1, 2, 3, 4, 5, 6] :: [Double]
        df =
            D.fromColumns
                [ ("x", DI.fromList xs)
                , ("y", DI.fromList [x * x + x | x <- xs])
                ]
        m =
            fit
                defaultSRConfig
                    { srSeed = 3
                    , srGenerations = 60
                    , srPopSize = 300
                    , srUnaryOps = []
                    }
                (F.double "y")
                df
        preds = interpD df (srBest m)
        truth = interpD df (F.double "y")
        err = sum (zipWith (\p t -> (p - t) ^ (2 :: Int)) preds truth) / 10
    assertBool "SR recovers x*x+x to low error" (err < 1e-6)
    assertBool "Pareto front non-empty" (not (null (srPareto m)))

testSRDeterminism :: Test
testSRDeterminism = TestCase $ do
    let xs = [1 .. 8] :: [Double]
        df =
            D.fromColumns
                [ ("x", DI.fromList xs)
                , ("y", DI.fromList (map (\x -> 2 * x + 1) xs))
                ]
        run =
            fit
                defaultSRConfig{srSeed = 9, srGenerations = 20}
                (F.double "y")
                df
    assertEqual "SR deterministic best MSE" (srBestMSE run) (srBestMSE (rerun df))
  where
    rerun =
        fit
            defaultSRConfig{srSeed = 9, srGenerations = 20}
            (F.double "y")

testSimplifyPreservesEval :: Test
testSimplifyPreservesEval = TestCase $ do
    let feats = V.singleton (VU.fromList [1, 2, 3, 4 :: Double])
        n = 4
        e = SBin SAdd (SBin SMul (SVar 0) (SConst 1)) (SConst 0)
        target = VU.fromList [1, 2, 3, 4]
    assertBool
        "simplify preserves evaluation"
        ( abs
            (meanSquaredError feats n target e - meanSquaredError feats n target (simplify e))
            < 1e-12
        )
    assertBool "simplify is size non-increasing" (srSize (simplify e) <= srSize e)
    assertEqual "simplify idempotent" (simplify e) (simplify (simplify e))

testKernelPCA :: Test
testKernelPCA = TestCase $ do
    let df =
            D.fromColumns
                [ ("a", DI.fromList ([0, 0.2, -0.1, 0.1, 8, 8.1, 7.9, 8.2] :: [Double]))
                , ("b", DI.fromList ([0, -0.1, 0.2, 0.0, 5, 5.2, 4.9, 5.1] :: [Double]))
                ]
        m =
            fit
                defaultKernelPCAConfig{kpcaNComponents = 2, kpcaNLandmarks = 8, kpcaSeed = 1}
                [F.double "a", F.double "b"]
                df
        pc1 = case kernelPCAExprs m of
            ((_, e) : _) -> interpD df e
            [] -> error "testKernelPCA: no kPCA components"
    assertBool "kPCA finite" (not (any isNaN pc1))
    pc1First <- case pc1 of
        (p : _) -> pure p
        [] -> assertFailure "kPCA produced no projection"
    assertBool
        "kPCA first component separates blobs"
        (signum pc1First /= signum (last pc1))

testRFFSVM :: Test
testRFFSVM = TestCase $ do
    let df =
            D.fromColumns
                [ ("x", DI.fromList ([-3, -2, -1, -0.5, 0.5, 1, 2, 3] :: [Double]))
                , ("label", DI.fromList ([0, 0, 0, 0, 1, 1, 1, 1] :: [Int]))
                ]
        m =
            fit
                defaultRFFConfig{rffD = 80, rffGamma = 0.2, rffSeed = 2}
                (F.int "label")
                df
        preds = interpI df (predict m)
    assertEqual "RFF SVM separates" [0, 0, 0, 0, 1, 1, 1, 1] preds

testSREGraphCanonicalizes :: Test
testSREGraphCanonicalizes = TestCase $ do
    let e1 = SBin SMul (SBin SMul (SConst 3.0) (SVar 0)) (SBin SMul (SConst 5.0) (SVar 1))
        e2 = SBin SMul (SConst 15.0) (SBin SMul (SVar 1) (SVar 0))
        sreg0 = emptySREGraph allUnOps
        (c1, _, _, sreg1) = insertSkeleton e1 sreg0
        (c2, _, _, sreg2) = insertSkeleton e2 sreg1
        sreg3 = saturateSREGraph 2 2000 sreg2
    case (lookupCanonical c1 sreg3, lookupCanonical c2 sreg3) of
        (Just (c1', _, np1), Just (c2', _, _)) -> do
            assertEqual "hegg merges (c1*x)*(c2*y) and c*(y*x)" c1' c2'
            assertEqual "merged skeleton uses 1 parameter" 1 np1
        _ -> assertFailure "expected canonical classes in SREGraph"

testSRSmallVariance :: Test
testSRSmallVariance = TestCase $ do
    let x1s = [1.0, 2.0, 3.0, 4.0, 1.5, 2.5, 3.5, 4.5, 1.2, 2.8, 3.2, 4.2] :: [Double]
        x2s = [2.0, 1.0, 4.0, 3.0, 3.5, 1.5, 2.5, 1.2, 4.1, 2.2, 1.8, 3.7] :: [Double]
        x3s = [1.5, 2.5, 2.0, 3.5, 4.0, 3.0, 1.8, 2.2, 2.7, 3.3, 4.2, 1.9] :: [Double]
        ys = [1e-4 * a * b / (c * c) | (a, b, c) <- zip3 x1s x2s x3s]
        df =
            D.fromColumns
                [ ("x1", DI.fromList x1s)
                , ("x2", DI.fromList x2s)
                , ("x3", DI.fromList x3s)
                , ("y", DI.fromList ys)
                ]
        m = fit defaultSRConfig{srSeed = 7, srGenerations = 30} (F.double "y") df
    assertBool
        ("small-variance MSE too high: " ++ show (srBestMSE m))
        (srBestMSE m < 1e-18)
    assertBool
        ("expected compact expression, got size " ++ show (eSize (srBest m)))
        (eSize (srBest m) <= 12)

testSRCleanPareto :: Test
testSRCleanPareto = TestCase $ do
    let qs = [1.0, 2.0, 3.0, 4.0, 5.0, 2.5, 3.5, 4.5, 1.5, 3.2] :: [Double]
        cs = [2.0, 1.5, 4.0, 2.5, 1.2, 3.0, 2.2, 1.8, 3.7, 2.8] :: [Double]
        df =
            D.fromColumns
                [ ("q", DI.fromList qs)
                , ("c", DI.fromList cs)
                , ("y", DI.fromList (zipWith (/) qs cs))
                ]
        m = fit defaultSRConfig{srSeed = 11, srGenerations = 30} (F.double "y") df
    assertBool "q/c exact MSE" (srBestMSE m < 1e-20)
    assertBool
        ("q/c should not bloat, size=" ++ show (eSize (srBest m)))
        (eSize (srBest m) <= 5)

tests :: [Test]
tests =
    [ testSRRecovers
    , testSRDeterminism
    , testSimplifyPreservesEval
    , testSREGraphCanonicalizes
    , testSRSmallVariance
    , testSRCleanPareto
    , testKernelPCA
    , testRFFSVM
    ]
