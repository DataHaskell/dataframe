{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Superoptimization, CEGIS, boundary falsification, SortKey, and invariants.
module Synthesis.Capabilities (tests) where

import Data.Int (Int8)
import Data.List (isInfixOf)
import qualified Data.Text as T
import Data.Word (Word32, Word8)
import Test.HUnit

import DataFrame.Expression.Operators
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..), prettyPrint)
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Operations.Subset (selectRows)
import DataFrame.Synthesis

import Synthesis.Support

x, y :: Expr Int
x = Col "x"
y = Col "y"

ints :: Grammar
ints = arithmetic @Int <> comparisons @Int <> conditionals @Int <> boolean

linearSpec :: Spec Int
linearSpec =
    examples
        (Col "out")
        ( fromColumns
            [("x", DI.fromList [1, 3 :: Int]), ("out", DI.fromList [5, 9 :: Int])]
        )

grid2 :: Domain
grid2 =
    Grid [("x", DI.fromList [-8 .. 8 :: Int]), ("y", DI.fromList [-8 .. 8 :: Int])]

maxSpec :: Spec Int
maxSpec =
    checkedOn
        grid2
        (satisfying (\o -> ((o .==. x) .||. (o .==. y)) .&&. (o .>=. x) .&&. (o .>=. y)))

absSpec :: Spec Int
absSpec =
    checkedOn
        (Grid [("x", DI.fromList [-20 .. 20 :: Int])])
        (satisfying (\o -> (o .>=. (0 :: Expr Int)) .&&. ((o * o) .==. (x * x))))

booleanXor :: Test
booleanXor = TestLabel "boolean xor" . TestCase $ do
    let as = [False, False, True, True]
        bs = [False, True, False, True]
        table =
            fromColumns
                [ ("a", DI.fromList as)
                , ("b", DI.fromList bs)
                , ("out", DI.fromList (zipWith (/=) as bs))
                ]
    solvesOn
        "xor"
        (synthesize defaultSynthesisConfig boolean (examples (Col "out") table))
        (fromColumns [("a", DI.fromList as), ("b", DI.fromList bs)])
        (zipWith (/=) as bs)

shiftOptimization :: Test
shiftOptimization = TestLabel "hegg superoptimize x * 8 to x << 3" . TestCase $ do
    let v8 = Col "x" :: Expr Word8
        v32 = Col "x" :: Expr Word32
        cfg = defaultSynthesisConfig{scCost = WeightedCost [("*", 4), ("<<", 1)]}
        dom8 = Grid [("x", DI.fromList [minBound .. maxBound :: Word8])]
        dom32 = Sampled 64 [("x", DI.fromList [0, 1, 3, 200 :: Word32])]
    c8 <-
        expectCandidate "shift8" (superoptimize cfg (bitvector @Word8) dom8 (v8 * 8))
    assertBool "cheaper than multiplication" (candCost c8 < 6)
    assertBool "proven on Word8" (isProven (candVerdict c8))
    agreesOn
        (fromColumns [("x", DI.fromList [1, 3, 200 :: Word8])])
        [8, 24, 64]
        (candProgram c8)
    c32 <-
        expectCandidate
            "shift32"
            (superoptimize cfg (bitvector @Word32) dom32 (v32 * 8))
    assertBool
        "algebraically proven on 32-bit Word32 via hegg"
        (isProven (candVerdict c32))
    agreesOn
        (fromColumns [("x", DI.fromList [1, 3, 1000 :: Word32])])
        [8, 24, 8000]
        (candProgram c32)

superoptimization :: Test
superoptimization = TestLabel "superoptimize (x+x)+(x+x)" . TestCase $ do
    let reference = (x + x) + (x + x)
        domain = Grid [("x", DI.fromList [-100 .. 100 :: Int])]
    c <-
        expectCandidate
            "superoptimize"
            (superoptimize defaultSynthesisConfig (arithmetic @Int) domain reference)
    assertBool "cheaper than 7-node reference" (candCost c < 7)
    assertBool "proven equivalent" (isProven (candVerdict c))
    agreesOn
        (fromColumns [("x", DI.fromList [-9, 0, 13 :: Int])])
        [-36, 0, 52]
        (candProgram c)

comparator :: Test
comparator = TestLabel "multi-column SortKey inference" . TestCase $ do
    let people =
            fromColumns
                [ ("name", DI.fromList ["ann", "bob", "cat", "dan" :: T.Text])
                , ("age", DI.fromList [30, 40, 30, 20 :: Int])
                ]
        before = [(1, 0), (0, 2), (2, 3), (1, 3)]
        held =
            fromColumns
                [ ("name", DI.fromList ["zed", "amy", "kim", "bea" :: T.Text])
                , ("age", DI.fromList [50, 50, 10, 33 :: Int])
                ]
        g = arithmetic @Int <> strings
    key <-
        expectSolved
            "sort key"
            (synthesizeSortKey defaultSynthesisConfig g people before)
    assertEqual
        "held-out order"
        ["amy", "zed", "bea", "kim"]
        (columnAsList (Col "name" :: Expr T.Text) (sortByKey key held))

invariantDiscovery :: Test
invariantDiscovery = TestLabel "discoverInvariants deduplicated via hegg" . TestCase $ do
    let df =
            fromColumns
                [ ("lo", DI.fromList [1, 2, 3, 5, 8 :: Int])
                , ("hi", DI.fromList [2, 5, 3, 10, 12 :: Int])
                ]
        g = comparisons @Int <> boolean
        cands = discoverInvariants defaultSynthesisConfig g df
        laws = map (prettyPrint . candProgram) cands
    assertBool "discovers non-empty laws" (not (null cands))
    assertBool
        "all laws hold on held-out valid rows"
        (all (and . evalOn df . candProgram) cands)
    assertBool "no literal True tautology" ("True" `notElem` laws)

sampledBoundaryRefutation :: Test
sampledBoundaryRefutation = TestLabel "boundary-seeded Sampled catches Int8 minBound overflow" . TestCase $ do
    let xi = Col "x" :: Expr Int8
        pool = DI.fromList [1, 2, 3, 4, 5 :: Int8]
        spec =
            checkedOn
                (Sampled 32 [("x", pool)])
                (satisfying (\o -> o .>=. (0 :: Expr Int8)))
    case verify defaultSynthesisConfig spec (abs xi) of
        Refuted cex ->
            assertBool
                "counterexample includes minBound (-128)"
                ((-128 :: Int8) `elem` columnAsList xi cex)
        other ->
            assertFailure ("expected Refuted on abs(minBound :: Int8), got " ++ show other)

alternativesReturned :: Test
alternativesReturned = TestLabel "multiple ranked candidates" . TestCase $ do
    case synthesize defaultSynthesisConfig{scAlternatives = 3} ints linearSpec of
        Solved best rest -> do
            assertBool "at least one alternative" (not (null rest))
            let costs = map candCost (best : rest)
            assertEqual "ranked by cost" costs (scanl1 max costs)
            mapM_
                (agreesOn (fromColumns [("x", DI.fromList [1, 3 :: Int])]) [5, 9] . candProgram)
                (best : rest)
        _ -> assertFailure "expected Solved with alternatives"

unsatisfiable :: Test
unsatisfiable = TestLabel "no program in search space" . TestCase $ do
    let spec =
            examples
                (Col "out" :: Expr Int)
                ( fromColumns
                    [ ("x", DI.fromList [1, 2, 3, 4 :: Int])
                    , ("out", DI.fromList [1, 4, 9, 16 :: Int])
                    ]
                )
        g = withoutConstants (onlyOps ["+"] (arithmetic @Int))
    case synthesize defaultSynthesisConfig{scMaxSize = 5} g spec of
        NoProgram -> pure ()
        other -> assertFailure ("expected NoProgram, got " ++ show other)

budgetExceeded :: Test
budgetExceeded = TestLabel "evaluation budget cap" . TestCase $ do
    let cfg = defaultSynthesisConfig{scMaxEvaluations = 2, scMaxSize = 8}
    case synthesize cfg ints maxSpec of
        BudgetExceeded -> pure ()
        other -> assertFailure ("expected BudgetExceeded, got " ++ show other)

timeoutTest :: Test
timeoutTest = TestLabel "timeout" . TestCase $ do
    out <- synthesizeTimeout 1 defaultSynthesisConfig{scMaxSize = 30} ints maxSpec
    case out of
        TimedOut -> pure ()
        Solved{} -> pure ()
        other -> assertFailure ("expected TimedOut, got " ++ show other)

refuted :: Test
refuted = TestLabel "verify refutes" . TestCase $
    case verify defaultSynthesisConfig absSpec x of
        Refuted cex ->
            assertBool
                "counterexample has negative x"
                (any (< 0) (columnAsList x cex))
        _ -> assertFailure "expected Refuted"

proven :: Test
proven =
    TestLabel "verify proves" . TestCase $
        assertBool
            "max via If is proven"
            (isProven (verify defaultSynthesisConfig maxSpec (ifThenElse (x .>=. y) x y)))

deterministic :: Test
deterministic = TestLabel "seeded determinism" . TestCase $ do
    let cfg = defaultSynthesisConfig{scSeed = 42}
    a <- expectSolved "first run" (synthesize cfg ints linearSpec)
    b <- expectSolved "second run" (synthesize cfg ints linearSpec)
    assertEqual "same program" (prettyPrint a) (prettyPrint b)

cegis :: Test
cegis = TestLabel "CEGIS" . TestCase $ do
    c <-
        expectCandidate
            "cegis"
            (synthesize defaultSynthesisConfig{scStrategy = Cegis} ints absSpec)
    assertBool "proven" (isProven (candVerdict c))

cegisCustomOracle :: Test
cegisCustomOracle = TestLabel "cegisWith custom IO oracle" . TestCase $ do
    let fullDf = fromColumns [("x", DI.fromList [-10 .. 10 :: Int])]
        seedDf = selectRows [12, 14] fullDf
        spec =
            checkedOn
                (Rows seedDf)
                (satisfying (\o -> (o .>=. (0 :: Expr Int)) .&&. ((o * o) .==. (x * x))))
        oracle expr = do
            let vals = evalOn fullDf expr
                bad = [i | (i, (inp, outV)) <- zip [0 ..] (zip [-10 .. 10] vals), outV /= abs inp]
            pure $ case bad of
                (b : _) -> Just (selectRows [b] fullDf)
                [] -> Nothing
    out <- cegisWith defaultSynthesisConfig ints oracle spec
    p <- expectSolved "cegisWith" out
    agreesOn fullDf (map abs [-10 .. 10]) p

maxWithoutMax :: Test
maxWithoutMax = TestLabel "max2 without max" . TestCase $ do
    c <- expectCandidate "max2" (synthesize defaultSynthesisConfig ints maxSpec)
    assertBool "proven on the grid" (isProven (candVerdict c))
    let shown = prettyPrint (candProgram c)
        reference = prettyPrint (F.max x y)
    assertBool ("does not use max: " ++ shown) (shown /= reference)
    assertBool ("uses a conditional: " ++ shown) ("if" `isInfixOf` shown)

mixedPiecewiseConstraint :: Test
mixedPiecewiseConstraint = TestLabel "mixed partialExamples and satisfying STUN" . TestCase $ do
    let df =
            fromColumns
                [ ("x", DI.fromList [-4, -1, 0, 2, 5 :: Int])
                , ("out", DI.fromList [Nothing, Nothing, Just 0, Just 2, Just 5 :: Maybe Int])
                ]
        spec =
            partialExamples (Col "out") df
                <> satisfying (\o -> (o .>=. (0 :: Expr Int)) .&&. ((o * o) .==. (x * x)))
        noAbs = onlyOps ["+", "-", "*", "negate", "<", "<=", "if"] ints
    p <- expectSolved "mixed STUN" (synthesize defaultSynthesisConfig noAbs spec)
    agreesOn df [4, 1, 0, 2, 5] p

doubleRepairHonorsDomain :: Test
doubleRepairHonorsDomain = TestLabel "Double repair verifies constraints and Grid" . TestCase $ do
    let d = Col "d" :: Expr Double
        df =
            fromColumns
                [ ("d", DI.fromList [2.0, 4.0 :: Double])
                , ("out", DI.fromList [2.0, 4.0 :: Double])
                ]
        gridDom = Grid [("d", DI.fromList [-3.0, -1.0, 0.0, 2.0, 4.0 :: Double])]
        spec =
            checkedOn
                gridDom
                (examples (Col "out") df <> satisfying (\o -> o .>=. (0.0 :: Expr Double)))
    c <-
        expectCandidate
            "double repair"
            (repair defaultSynthesisConfig (arithmetic @Double) spec (d + 0.0))
    assertBool "proven on Grid" (isProven (candVerdict c))
    let held = fromColumns [("d", DI.fromList [-3.0, 2.0 :: Double])]
        got = evalOn held (candProgram c)
    assertBool "non-negative on negative Grid inputs" (all (>= 0.0) got)

tests :: [Test]
tests =
    [ booleanXor
    , shiftOptimization
    , superoptimization
    , comparator
    , invariantDiscovery
    , sampledBoundaryRefutation
    , alternativesReturned
    , unsatisfiable
    , budgetExceeded
    , timeoutTest
    , refuted
    , proven
    , deterministic
    , cegis
    , cegisCustomOracle
    , maxWithoutMax
    , mixedPiecewiseConstraint
    , doubleRepairHonorsDomain
    ]
