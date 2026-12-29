{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | 4-tier constant-discovery & symbolic-regression synthesis benchmarks.
module Synthesis.Constants (tests) where

import Data.List (isInfixOf)
import Test.HUnit

import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..), prettyPrint)
import DataFrame.Synthesis

import Synthesis.Support

-- | Tier 3: Recover large exact integer constants (171 * x + 33) from 3 rows.
largeIntAffine :: Test
largeIntAffine = TestLabel "large integer affine 171x + 33" . TestCase $ do
    let xs = [1, 4, 10 :: Int]
        f v = 171 * v + 33
        df = fromColumns [("x", DI.fromList xs), ("y", DI.fromList (map f xs))]
        held = [-5, 0, 7, 25 :: Int]
        cfg = defaultSynthesisConfig{scMaxSize = 6}
    solvesOn
        "171x + 33"
        (synthesize cfg (arithmetic @Int) (examples (Col "y") df))
        (fromColumns [("x", DI.fromList held)])
        (map f held)

-- | Tier 3: recover a quadratic with non-trivial ints (3x^2 - 17x + 42).
largeIntQuadratic :: Test
largeIntQuadratic = TestLabel "large integer quadratic 3x^2 - 17x + 42" . TestCase $ do
    let xs = [0, 1, 2, 5 :: Int]
        f v = 3 * v * v - 17 * v + 42
        df = fromColumns [("x", DI.fromList xs), ("y", DI.fromList (map f xs))]
        held = [-3, 4, 10 :: Int]
        cfg = defaultSynthesisConfig{scMaxSize = 7}
    solvesOn
        "3x^2 - 17x + 42"
        (synthesize cfg (arithmetic @Int) (examples (Col "y") df))
        (fromColumns [("x", DI.fromList held)])
        (map f held)

-- | Tier 1: Closed-form affine unit conversion (1.8 * c + 32.0).
celsiusToFahrenheit :: Test
celsiusToFahrenheit = TestLabel "Celsius to Fahrenheit 1.8c + 32" . TestCase $ do
    let cs = [-10.0, 0.0, 20.0, 37.0, 100.0 :: Double]
        f c = 1.8 * c + 32.0
        df = fromColumns [("c", DI.fromList cs), ("f", DI.fromList (map f cs))]
        held = [-40.0, 15.0, 50.0, 200.0 :: Double]
    solvesApproxOn
        "fahrenheit"
        1e-6
        ( synthesize
            defaultSynthesisConfig
            symbolicRegression
            (fittingFormula (Col "f") df)
        )
        (fromColumns [("c", DI.fromList held)])
        (map f held)

-- | Tier 1: OMP + QR recovers projectile motion (-4.905 t^2 + 15 t + 2.5).
projectileMotion :: Test
projectileMotion = TestLabel "projectile motion -4.905 t^2 + 15 t + 2.5" . TestCase $ do
    let ts = [0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0 :: Double]
        f t = -(4.905 * (t * t)) + 15.0 * t + 2.5
        df = fromColumns [("t", DI.fromList ts), ("h", DI.fromList (map f ts))]
        held = [0.25, 1.25, 3.5 :: Double]
        cfg = defaultSynthesisConfig{scMaxSize = 6}
    solvesApproxOn
        "projectile"
        1e-5
        (synthesize cfg symbolicRegression (fittingFormula (Col "h") df))
        (fromColumns [("t", DI.fromList held)])
        (map f held)

-- | Tier 3: Rational snapping recovers clean 0.5 and 0.25 constants.
rationalSnapping :: Test
rationalSnapping = TestLabel "rational constant snapping" . TestCase $ do
    let xs = [-2.0, -1.0, 0.0, 1.0, 2.0, 4.0 :: Double]
        f x = 0.5 * (x * x) + 0.25 * x
        df = fromColumns [("x", DI.fromList xs), ("y", DI.fromList (map f xs))]
    expr <-
        expectSolved
            "snap"
            ( synthesize
                defaultSynthesisConfig{scMaxSize = 6}
                symbolicRegression
                (fittingFormula (Col "y") df)
            )
    let shown = prettyPrint expr
    assertBool
        ("snapped 0.5 or 0.25 in " ++ shown)
        ("0.5" `isInfixOf` shown || "0.25" `isInfixOf` shown)
    agreesApproxOn
        1e-7
        (fromColumns [("x", DI.fromList [3.0, -4.0 :: Double])])
        [f 3.0, f (-4.0)]
        expr

-- | Tier 2: Dual-AD Levenberg-Marquardt recovers 3.5 * exp(-0.4 * t) + 1.2.
exponentialDecay :: Test
exponentialDecay = TestLabel "exponential decay 3.5 * exp(-0.4 t) + 1.2" . TestCase $ do
    let ts = [0.0, 0.5, 1.0, 2.0, 3.0, 5.0, 8.0 :: Double]
        f t = 3.5 * exp (-(0.4 * t)) + 1.2
        df = fromColumns [("t", DI.fromList ts), ("y", DI.fromList (map f ts))]
        held = [0.25, 1.5, 4.0, 10.0 :: Double]
        cfg = defaultSynthesisConfig{scMaxSize = 6}
    solvesApproxOn
        "exp decay"
        1e-4
        (synthesize cfg symbolicRegression (fittingFormula (Col "y") df))
        (fromColumns [("t", DI.fromList held)])
        (map f held)

-- | Tier 2: Michaelis-Menten (12.5 * s) / (2.5 + s), from scratch and sketch.
michaelisMenten :: Test
michaelisMenten = TestLabel "Michaelis-Menten saturation" . TestCase $ do
    let ss = [0.5, 1.0, 2.5, 5.0, 10.0, 25.0 :: Double]
        f s = (12.5 * s) / (2.5 + s)
        df = fromColumns [("s", DI.fromList ss), ("rate", DI.fromList (map f ss))]
        held = [0.25, 3.0, 15.0, 50.0 :: Double]
        heldDf = fromColumns [("s", DI.fromList held)]
        cfg = defaultSynthesisConfig{scMaxSize = 6}
    solvesApproxOn
        "MM from scratch"
        1e-4
        (synthesize cfg symbolicRegression (fittingFormula (Col "rate") df))
        heldDf
        (map f held)
    let mmSketch = (hole "vmax" * sCol "s") / (hole "km" + sCol "s")
    solvesApproxOn
        "MM from 2-hole Sketch"
        1e-4
        (complete cfg symbolicRegression (examples (Col "rate") df) mmSketch)
        heldDf
        (map f held)

-- | Tier 2: Interior shift constant in (x - 3.25)^2.
shiftedParabola :: Test
shiftedParabola = TestLabel "shifted parabola (x - 3.25)^2" . TestCase $ do
    let xs = [0.0, 1.0, 2.0, 3.25, 4.0, 6.0 :: Double]
        f x = (x - 3.25) * (x - 3.25)
        df = fromColumns [("x", DI.fromList xs), ("y", DI.fromList (map f xs))]
        held = [-1.0, 2.5, 5.0 :: Double]
    solvesApproxOn
        "shifted parabola"
        1e-5
        ( synthesize
            defaultSynthesisConfig{scMaxSize = 6}
            symbolicRegression
            (fittingFormula (Col "y") df)
        )
        (fromColumns [("x", DI.fromList held)])
        (map f held)

-- | Tier 4: Piecewise threshold + affine slope discovery (bulk pricing).
tieredBulkPricing :: Test
tieredBulkPricing = TestLabel "piecewise tiered bulk pricing" . TestCase $ do
    let qtys = [5.0, 10.0, 25.0, 40.0, 50.0, 60.0, 80.0, 100.0 :: Double]
        f q = if q >= 50.0 then 8.5 * q else 10.0 * q
        df = fromColumns [("qty", DI.fromList qtys), ("total", DI.fromList (map f qtys))]
        held = [15.0, 35.0, 50.0, 75.0, 120.0 :: Double]
    solvesApproxOn
        "bulk pricing"
        1e-4
        ( synthesize
            defaultSynthesisConfig{scMaxSize = 6}
            symbolicRegression
            (examples (Col "total") df)
        )
        (fromColumns [("qty", DI.fromList held)])
        (map f held)

-- | Regression: OMP must terminate when a 1-term fit has tiny residual in
ompTerminatesNearExact :: Test
ompTerminatesNearExact = TestLabel "OMP terminates on near-exact large-scale fit" . TestCase $ do
    let xs =
            [ -1917367.28
            , -1589205.83
            , 249329.29
            , -944765.95
            , -1392745.94
            , 1289301.64
            , -211884.41
            , -72687.15
            , -1958901.82
            , -39724.47 :: Double
            ]
        noise =
            [ 100.0
            , 200.0
            , 300.0
            , 400.0
            , 500.0
            , 600.0
            , 700.0
            , 800.0
            , 900.0
            , 1000.0 :: Double
            ]
        ys =
            [ if i == 3 then min x 0.0 - 0.001 else min x 0.0
            | (i, x) <- zip [0 :: Int ..] xs
            ]
        df =
            fromColumns
                [ ("x", DI.fromList xs)
                , ("z", DI.fromList noise)
                , ("y", DI.fromList ys)
                ]
        grammar =
            arithmetic @Double
                <> comparisons @Double
                <> conditionals @Double
                <> minMax @Double
        cfg = defaultSynthesisConfig{scMaxSize = 6, scBankCap = 200}
    res <- synthesizeTimeout 2000000 cfg grammar (fittingFormula (Col "y") df)
    expr <- expectSolved "omp near-exact" res
    agreesApproxOn
        1e-2
        ( fromColumns
            [ ("x", DI.fromList [-500000.0, 100000.0 :: Double])
            , ("z", DI.fromList [50.0, 75.0 :: Double])
            ]
        )
        [-500000.0, 0.0]
        expr

tests :: [Test]
tests =
    [ largeIntAffine
    , largeIntQuadratic
    , celsiusToFahrenheit
    , projectileMotion
    , rationalSnapping
    , exponentialDecay
    , michaelisMenten
    , shiftedParabola
    , tieredBulkPricing
    , ompTerminatesNearExact
    ]
