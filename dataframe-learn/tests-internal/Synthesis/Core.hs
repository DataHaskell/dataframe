{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Core arithmetic, Boolean, conditional, and relational synthesis benchmarks.
module Synthesis.Core (tests) where

import Test.HUnit

import DataFrame.Expression.Operators
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Synthesis

import Synthesis.Support

x, y :: Expr Int
x = Col "x"
y = Col "y"

out :: Expr Int
out = Col "out"

ints :: Grammar
ints = arithmetic @Int <> comparisons @Int <> conditionals @Int

run :: Spec Int -> Outcome (Expr Int)
run = synthesize defaultSynthesisConfig ints

xs :: [Int]
xs = [-7, -1, 0, 4, 42]

oneVar :: [(Int, Int)] -> Spec Int
oneVar ex =
    examples
        out
        (fromColumns [("x", DI.fromList (map fst ex)), ("out", DI.fromList (map snd ex))])

checkOneVar :: String -> [(Int, Int)] -> (Int -> Int) -> Test
checkOneVar name ex f = TestLabel name . TestCase $ do
    solvesOn name (run (oneVar ex)) (fromColumns [("x", DI.fromList xs)]) (map f xs)

identity :: Test
identity = checkOneVar "identity" [(3, 3), (7, 7)] id

constant :: Test
constant = TestLabel "constant" . TestCase $ do
    let spec =
            checkedOn
                (Grid [("x", DI.fromList [-20 .. 20 :: Int])])
                (satisfying (\o -> o .==. (5 :: Expr Int)))
    solvesOn
        "constant"
        (withConstants [5 :: Int] ints `runWith` spec)
        (fromColumns [("x", DI.fromList xs)])
        (map (const 5) xs)
  where
    runWith = synthesize defaultSynthesisConfig

increment :: Test
increment = checkOneVar "increment" [(2, 3), (8, 9)] (+ 1)

linear :: Test
linear = checkOneVar "linear 2x+3" [(1, 5), (3, 9)] (\v -> 2 * v + 3)

twoVariable :: Test
twoVariable = TestLabel "x + 2y" . TestCase $ do
    let ex = [(1, 1), (2, 0), (0, 3), (-1, 4)] :: [(Int, Int)]
        spec =
            examples
                out
                ( fromColumns
                    [ ("x", DI.fromList (map fst ex))
                    , ("y", DI.fromList (map snd ex))
                    , ("out", DI.fromList [a + 2 * b | (a, b) <- ex])
                    ]
                )
        hx = [5, -3, 10] :: [Int]
        hy = [-2, 7, 10] :: [Int]
    solvesOn
        "x + 2y"
        (run spec)
        (fromColumns [("x", DI.fromList hx), ("y", DI.fromList hy)])
        (zipWith (\a b -> a + 2 * b) hx hy)

grid1 :: Domain
grid1 = Grid [("x", DI.fromList [-20 .. 20 :: Int])]

grid2 :: Domain
grid2 =
    Grid [("x", DI.fromList [-8 .. 8 :: Int]), ("y", DI.fromList [-8 .. 8 :: Int])]

-- | Relational synthesis with zero examples: f(x) >= 0 and f(x)^2 == x^2.
absoluteValue :: Test
absoluteValue = TestLabel "abs from constraints" . TestCase $ do
    let spec =
            checkedOn
                grid1
                (satisfying (\o -> (o .>=. (0 :: Expr Int)) .&&. ((o * o) .==. (x * x))))
    solvesOn "abs" (run spec) (fromColumns [("x", DI.fromList xs)]) (map abs xs)

-- | Relational synthesis of max(x, y) without minMax in the grammar.
maximum2 :: Test
maximum2 = TestLabel "max from constraints" . TestCase $ do
    let spec =
            checkedOn
                grid2
                (satisfying (\o -> ((o .==. x) .||. (o .==. y)) .&&. (o .>=. x) .&&. (o .>=. y)))
        hx = [3, -4, 9, 0] :: [Int]
        hy = [5, -9, 9, 1] :: [Int]
    solvesOn
        "max"
        (run spec)
        (fromColumns [("x", DI.fromList hx), ("y", DI.fromList hy)])
        (zipWith max hx hy)

-- | Underdetermined relational clamp(x, 0, 10).
clamp :: Test
clamp = TestLabel "clamp from constraints" . TestCase $ do
    let inRange = (x .>=. (0 :: Expr Int)) .&&. (x .<=. (10 :: Expr Int))
        g = withConstants [10 :: Int] ints
        spec =
            checkedOn
                grid1
                ( satisfying (\o -> (o .>=. (0 :: Expr Int)) .&&. (o .<=. (10 :: Expr Int)))
                    <> satisfying (\o -> ifThenElse inRange (o .==. x) (Lit True))
                )
        hx = [-30 .. 30] :: [Int]
    p <- expectSolved "clamp" (synthesize defaultSynthesisConfig g spec)
    let got = evalOn (fromColumns [("x", DI.fromList hx)]) p
    assertBool "clamp: result within [0,10]" (all (\v -> v >= 0 && v <= 10) got)
    assertEqual
        "clamp: preserves in-range values"
        [v | v <- hx, v >= 0, v <= 10]
        [gVal | (v, gVal) <- zip hx got, v >= 0, v <= 10]

booleanFunction :: Test
booleanFunction = TestLabel "a && not b" . TestCase $ do
    let as = [False, False, True, True]
        bs = [False, True, False, True]
        table =
            fromColumns
                [ ("a", DI.fromList as)
                , ("b", DI.fromList bs)
                , ("out", DI.fromList (zipWith (\a b -> a && not b) as bs))
                ]
    solvesOn
        "a && not b"
        (synthesize defaultSynthesisConfig boolean (examples (Col "out") table))
        (fromColumns [("a", DI.fromList as), ("b", DI.fromList bs)])
        (zipWith (\a b -> a && not b) as bs)

conditional :: Test
conditional =
    checkOneVar
        "1 if x > 0 else 0"
        [(-3, 0), (0, 0), (2, 1), (9, 1)]
        (\v -> if v > 0 then 1 else 0)

tests :: [Test]
tests =
    [ identity
    , constant
    , increment
    , linear
    , twoVariable
    , absoluteValue
    , maximum2
    , clamp
    , booleanFunction
    , conditional
    ]
