{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Reference synthesis problems, written against the public API only.
module Learn.SynthesisProblems (tests) where

import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import DataFrame.SymbolicRegression
import DataFrame.Synthesis

import Test.HUnit

-- | The best program of a solved outcome.
solved :: String -> Outcome p -> IO p
solved name out = case out of
    Solved best _ -> pure (candProgram best)
    Ambiguous (best : _) _ -> pure (candProgram best)
    _ -> assertFailure (name ++ ": no program found")

-- | A program's value on every row of a frame.
valuesOn :: forall a. (D.Columnable a) => D.DataFrame -> D.Expr a -> [a]
valuesOn df e = D.columnAsList (D.col @a "__out") (D.derive "__out" e df)

meanSquaredError :: [Double] -> [Double] -> Double
meanSquaredError want got =
    sum (zipWith (\a b -> (a - b) ^ (2 :: Int)) want got)
        / fromIntegral (length want)

-- | Uniform values in [lo, hi] from a seed, without a random-number package.
uniform :: Int -> Double -> Double -> [Double]
uniform seed lo hi = map scale (drop 1 (iterate step (seed * 7919 + 1)))
  where
    step s = (s * 1103515245 + 12345) `mod` 2147483648
    scale s = lo + (hi - lo) * fromIntegral (s :: Int) / 2147483648

-- * Text programs from examples (the string problems in the design notes)

-- | Learn from two examples of @s -> out@, then check two unseen inputs.
textProblem ::
    forall a.
    (D.Columnable a, Show a, Eq a) =>
    String -> [(T.Text, a)] -> [(T.Text, a)] -> Test
textProblem name shown unseen = TestLabel name . TestCase $ do
    let labelled =
            D.fromColumns
                [ ("s", D.fromList (map fst shown))
                , ("out", D.fromList (map snd shown))
                ]
        spec = examples (D.col @a "out") labelled
    program <- solved name (synthesize defaultSynthesisConfig strings spec)
    assertEqual
        (D.prettyPrint program)
        (map snd unseen)
        (valuesOn (D.fromColumns [("s", D.fromList (map fst unseen))]) program)

textProblems :: [Test]
textProblems =
    [ textProblem
        "extract first name"
        [("Ada Lovelace", "Ada" :: T.Text), ("Alan Turing", "Alan")]
        [("Grace Hopper", "Grace"), ("Edsger Dijkstra", "Edsger")]
    , textProblem
        "extract domain"
        [("alice@example.com", "example.com" :: T.Text), ("bob@uni.ac.uk", "uni.ac.uk")]
        [("carol@test.org", "test.org"), ("d.e@mail.co", "mail.co")]
    , textProblem
        "reformat dates"
        [("2026-11-15", "11/15/2026" :: T.Text), ("1999-01-02", "01/02/1999")]
        [("2024-02-29", "02/29/2024"), ("2000-12-31", "12/31/2000")]
    , textProblem
        "construct username"
        [("Jane Smith", "jsmith" :: T.Text), ("Alan Turing", "aturing")]
        [("Grace Hopper", "ghopper"), ("Ada Lovelace", "alovelace")]
    , textProblem
        "normalize whitespace"
        [("a   b", "a b" :: T.Text), ("x  y   z", "x y z")]
        [("p    q", "p q"), ("one two", "one two")]
    , textProblem
        "extract digits"
        [("Order #123", "123" :: T.Text), ("Order #98765", "98765")]
        [("Order #4", "4"), ("Order #2026", "2026")]
    , textProblem
        "parse structured fields"
        [("age=27", 27 :: Int), ("age=3", 3)]
        [("age=101", 101), ("age=0", 0)]
    , textProblem
        "add prefix and suffix"
        [("report", "file_report.csv" :: T.Text), ("data", "file_data.csv")]
        [("x", "file_x.csv"), ("summary_2026", "file_summary_2026.csv")]
    ]

-- * MIT synthesis course, assignment 1, problem 3a: symbolic regression

-- | The assigned language: arithmetic, trig, powers, if-less-than, 0..5.
regressionLanguage :: Grammar
regressionLanguage =
    withConstants
        [0, 1, 2, 3, 4, 5 :: Double]
        Grammar
            { gRules =
                [ BinaryRule "+" (Weight 1) Commutative ((+) @(D.Expr Double))
                , BinaryRule "-" (Weight 1) NonCommutative ((-) @(D.Expr Double))
                , BinaryRule "*" (Weight 1) Commutative ((*) @(D.Expr Double))
                , BinaryRule "/" (Weight 1) NonCommutative ((/) @(D.Expr Double))
                , UnaryRule "pow2" (Weight 1) (\e -> F.pow (e :: D.Expr Double) 2)
                , UnaryRule "pow3" (Weight 1) (\e -> F.pow (e :: D.Expr Double) 3)
                , UnaryRule "sin" (Weight 1) (sin @(D.Expr Double))
                , UnaryRule "cos" (Weight 1) (cos @(D.Expr Double))
                , BinaryRule "<" (Weight 1) NonCommutative ((D..<.) @Double)
                , ConditionalRule (Weight 1) (Proxy :: Proxy Double)
                ]
            , gConstants = []
            , gConstantConfig = defaultConstantConfig
            }

-- | Thirty inputs in [-10, 10] whose outputs lie in [-50, 50], as assigned.
regressionSamples :: Int -> (Double -> Double) -> [(Double, Double)]
regressionSamples seed f =
    take
        30
        [(x, y) | x <- uniform seed (-10) 10, let y = f x, not (isNaN y), abs y <= 50]

-- | The assignment's loss: MSE over naive MSE, squashed into [0, 1].
regressionLoss :: [Double] -> [Double] -> Double
regressionLoss want got
    | isNaN ratio = 1
    | otherwise = ratio / (1 + ratio)
  where
    mean = sum want / fromIntegral (length want)
    ratio = meanSquaredError want got / meanSquaredError want (map (const mean) want)

-- | Fit thirty samples, then require a small loss on thirty fresh ones.
regressionProblem :: String -> Double -> (Double -> Double) -> Test
regressionProblem name allowed f = TestLabel name . TestCase $ do
    let (xs, ys) = unzip (regressionSamples 1 f)
        (freshXs, freshYs) = unzip (regressionSamples 1001 f)
        train = D.fromColumns [("x", D.fromList xs), ("y", D.fromList ys)]
        config = defaultSynthesisConfig{scMaxSize = 9, scBankCap = 300}
        spec = fittingFormula (D.col @Double "y") train
    program <- solved name (synthesize config regressionLanguage spec)
    let loss =
            regressionLoss
                freshYs
                (valuesOn (D.fromColumns [("x", D.fromList freshXs)]) program)
    assertBool
        (D.prettyPrint program ++ " has loss " ++ show loss)
        (loss <= allowed)

regressionProblems :: [Test]
regressionProblems =
    [ regressionProblem "x" exact id
    , regressionProblem "5 * x + 10" exact (\x -> 5 * x + 10)
    , regressionProblem "5 / x^2" exact (\x -> 5 / (x * x))
    , regressionProblem "(sin x)^3" exact (\x -> sin x ^ (3 :: Int))
    , regressionProblem "if x < 0 then 0 else x" exact (max 0)
    , regressionProblem
        "if x < 0 then 3 * x^2 else x * sin x"
        exact
        (\x -> if x < 0 then 3 * x * x else x * sin x)
    , regressionProblem
        "2 * sin x + sin (2 * x) + x"
        exact
        (\x -> 2 * sin x + sin (2 * x) + x)
    , regressionProblem "4 * x^2 - 5 * x + 4" exact (\x -> 4 * x * x - 5 * x + 4)
    , regressionProblem
        "sin (2 * x^2) / cos (x^2)"
        exact
        (\x -> sin (2 * x * x) / cos (x * x))
    , -- No training input lies in [0, 1), so the threshold is not determined.
      regressionProblem
        "if x < 1 then 2 - x else sin x"
        0.1
        (\x -> if x < 1 then 2 - x else sin x)
    , regressionProblem "4 * (sin x)^3 + x" exact (\x -> 4 * sin x ^ (3 :: Int) + x)
    ]
  where
    exact = 1e-9

-- * MIT synthesis course, assignment 2, problem 1: integer programs

-- | 1a: Int := n | var | Plus | Times | ITE; Bool := Lt | Not | And.
integerLanguage :: [Int] -> Grammar
integerLanguage constants =
    withConstants
        constants
        Grammar
            { gRules =
                [ BinaryRule "+" (Weight 1) Commutative ((+) @(D.Expr Int))
                , BinaryRule "*" (Weight 1) Commutative ((*) @(D.Expr Int))
                , ConditionalRule (Weight 1) (Proxy :: Proxy Int)
                , BinaryRule "<" (Weight 1) NonCommutative ((D..<.) @Int)
                , UnaryRule "not" (Weight 1) F.not
                , BinaryRule "&&" (Weight 1) Commutative (D..&&.)
                ]
            , gConstants = []
            , gConstantConfig = noConstantDiscovery
            }

-- | 1b: products of a variable with a variable or constant; atomic compares.
restrictedLanguage :: [Int] -> Grammar
restrictedLanguage constants =
    withConstants
        constants
        Grammar
            { gRules =
                [ BinaryRule "+" (Weight 1) Commutative ((+) @(D.Expr Int))
                , ConditionalRule (Weight 1) (Proxy :: Proxy Int)
                , UnaryRule "not" (Weight 1) F.not
                , BinaryRule "&&" (Weight 1) Commutative (D..&&.)
                ]
                    ++ [LeafRule "product" (Weight 1) (v * w) | v <- [x, y], w <- [x, y] ++ literals]
                    ++ [LeafRule "compare" (Weight 1) (v D..<. c) | v <- [x, y], c <- literals]
                    ++ [LeafRule "compare" (Weight 1) (c D..<. v) | v <- [x, y], c <- literals]
                    ++ [ LeafRule "compare" (Weight 1) (x D..<. y)
                       , LeafRule "compare" (Weight 1) (y D..<. x)
                       ]
            , gConstants = []
            , gConstantConfig = noConstantDiscovery
            }
  where
    x, y :: D.Expr Int
    x = D.col "x"
    y = D.col "y"
    literals = map D.lit constants

points :: [((Int, Int), Int)] -> D.DataFrame
points rows =
    D.fromColumns
        [ ("x", D.fromList (map (fst . fst) rows))
        , ("y", D.fromList (map (snd . fst) rows))
        , ("out", D.fromList (map snd rows))
        ]

-- | Fit the starter sketch's assertions, then check points it did not give.
integerProblem ::
    String -> Grammar -> [((Int, Int), Int)] -> [((Int, Int), Int)] -> Test
integerProblem name grammar given unseen = TestLabel name . TestCase $ do
    let spec = examples (D.col @Int "out") (points given)
    program <- solved name (synthesize defaultSynthesisConfig grammar spec)
    assertEqual
        (D.prettyPrint program)
        (map snd unseen)
        (valuesOn (points unseen) program)

integerProblems :: [Test]
integerProblems =
    [ integerProblem "1a experiment 1" (integerLanguage []) first firstUnseen
    , integerProblem "1a experiment 2" (integerLanguage [-1]) second secondUnseen
    , integerProblem "1b experiment 1" (restrictedLanguage []) first firstUnseen
    , integerProblem "1b experiment 2" (restrictedLanguage [-1]) second secondUnseen
    ]
  where
    first = [((5, 5), 15), ((8, 3), 14), ((1234, 227), 1688)]
    firstUnseen = [((2, 9), 20), ((0, 0), 0), ((-4, 3), 2)]
    second =
        [((10, 7), 17), ((4, 7), -7), ((10, 3), 13), ((1, -7), -6), ((1, 8), -8)]
    secondUnseen = [((2, 9), -9), ((9, 2), 11), ((-3, -5), -8)]

-- * The symbolic-regression package's integration cases

-- | One hundred (x, y) pairs in [1, 100] with target z.
surface :: (Double -> Double -> Double) -> D.DataFrame
surface f =
    D.fromColumns
        [ ("x", D.fromList xs)
        , ("y", D.fromList ys)
        , ("z", D.fromList (zipWith f xs ys))
        ]
  where
    xs = take 100 (uniform 53 1 100)
    ys = take 100 (uniform 54 1 100)

-- | Both regressors must reproduce the surface almost exactly.
surfaceProblem :: String -> (Double -> Double -> Double) -> [Test]
surfaceProblem name f =
    [ TestLabel (name ++ " (genetic programming)") . TestCase $ do
        let model = fit defaultSRConfig{srUnaryOps = []} (D.col @Double "z") df
        assertBool
            (D.prettyPrint (srBest model) ++ " has mse " ++ show (srBestMSE model))
            (srBestMSE model <= tolerance)
    , TestLabel (name ++ " (synthesis)") . TestCase $ do
        let config = defaultSynthesisConfig{scMaxSize = 7}
            spec = fittingFormula (D.col @Double "z") df
        program <- solved name (synthesize config symbolicRegression spec)
        let mse = meanSquaredError (valuesOn df (D.col @Double "z")) (valuesOn df program)
        assertBool (D.prettyPrint program ++ " has mse " ++ show mse) (mse <= tolerance)
    ]
  where
    df = surface f
    tolerance = 1e-6

-- | Fronts on mtcars run from simple to accurate, each step an improvement.
mtcarsFronts :: Test
mtcarsFronts = TestLabel "mtcars accuracy/size fronts" . TestCase $ do
    raw <- D.readParquet "./data/mtcars.parquet"
    let cars = D.select ["mpg", "qsec", "wt", "drat", "disp"] raw
        mpg = D.col @Double "mpg"
        evolved = srPareto (fit defaultSRConfig{srUnaryOps = []} mpg cars)
        ratios = arithmetic @Double <> onlyOps ["/"] (floating @Double)
        searched =
            synthesizeFront
                defaultSynthesisConfig{scMaxSize = 5}
                ratios
                (fittingFormula mpg cars)
        mses = [e | (_, e, _) <- evolved]
        scores = [s | Score s <- map candVerdict searched]
    -- Errors are on the 32 training rows; a front falls by construction.
    assertBool "evolved front has several levels" (length evolved >= 3)
    assertBool ("evolved training mse " ++ show (last mses)) (last mses < 6)
    assertBool "searched front has several levels" (length searched >= 2)
    assertBool
        ("searched training mse " ++ show (negate (last scores)))
        (last scores > -6)

-- | A law that divides by the candidate's output must not crash the search.
throwingLaw :: Test
throwingLaw = TestLabel "a law that throws rejects the candidate" . TestCase $ do
    let x = D.col @Int "x"
        law o = F.div x o D..==. D.lit 2
        spec = checkedOn (Grid [("x", D.fromList [2, 4, 6 :: Int])]) (satisfying law)
        config = defaultSynthesisConfig{scMaxSize = 3}
    case synthesize config (integerLanguage [0, 1]) spec of
        Solved best _ ->
            assertEqual
                (D.prettyPrint (candProgram best))
                [2, 2, 2]
                ( valuesOn
                    (D.fromColumns [("x", D.fromList [2, 4, 6 :: Int])])
                    (F.div x (candProgram best))
                )
        _ -> pure ()

tests :: [Test]
tests =
    throwingLaw
        : textProblems
        ++ regressionProblems
        ++ integerProblems
        ++ surfaceProblem "x^2 + y" (\a b -> a * a + b)
        ++ surfaceProblem "x * y + 45" (\a b -> a * b + 45)
        ++ surfaceProblem "3x + 2y + 45" (\a b -> 3 * a + 2 * b + 45)
        ++ surfaceProblem "3x^2 + 2y^2 + 45" (\a b -> 3 * a * a + 2 * b * b + 45)
        ++ [mtcarsFronts]
