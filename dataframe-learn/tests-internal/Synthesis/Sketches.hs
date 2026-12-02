{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Typed Sketch completion and minimal-edit program repair benchmarks.
module Synthesis.Sketches (tests) where

import Test.HUnit

import DataFrame.Expression.Operators
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Synthesis

import Synthesis.Support

x :: Expr Int
x = Col "x"

ints :: Grammar
ints = arithmetic @Int <> comparisons @Int <> conditionals @Int <> boolean

clampSpec :: Spec Int
clampSpec =
    examples
        (Col "out")
        ( fromColumns
            [ ("x", DI.fromList xs)
            , ("lo", DI.fromList los)
            , ("hi", DI.fromList his)
            , ("out", DI.fromList (zipWith3 clampRef xs los his))
            ]
        )
  where
    xs = [-5, 3, 12, 0, 7]
    los = [0, 0, 0, 1, 8]
    his = [10, 10, 10, 4, 9]

clampRef :: Int -> Int -> Int -> Int
clampRef v l u = max l (min v u)

clampSketch :: Sketch Int
clampSketch = sMax (hole "a") (sMin (sCol "x") (hole "b"))

holesCheck :: Test
holesCheck =
    TestLabel "holes of a sketch" . TestCase $
        assertEqual "holes" ["a", "b"] (sketchHoles clampSketch)

completeClamp :: Test
completeClamp = TestLabel "complete clamp sketch" . TestCase $ do
    let hx = [-9, 2, 50, 6]
        hl = [-3, 4, 0, 6]
        hh = [5, 9, 40, 6]
    p <-
        expectSolved
            "clamp"
            (complete defaultSynthesisConfig ints clampSpec clampSketch)
    agreesOn
        ( fromColumns
            [("x", DI.fromList hx), ("lo", DI.fromList hl), ("hi", DI.fromList hh)]
        )
        (zipWith3 clampRef hx hl hh)
        p

repairCase ::
    String -> Expr Int -> [Int] -> (Int -> Int) -> [Int] -> Test
repairCase name faulty ex f held = TestLabel name . TestCase $ do
    let spec =
            examples
                (Col "out")
                (fromColumns [("x", DI.fromList ex), ("out", DI.fromList (map f ex))])
    solvesOn
        name
        (repair defaultSynthesisConfig ints spec faulty)
        (fromColumns [("x", DI.fromList held)])
        (map f held)

offByOne :: Test
offByOne =
    repairCase
        "off-by-one boundary"
        (ifThenElse (x .>. (10 :: Expr Int)) 1 0)
        [8, 9, 10, 11, 12]
        (\v -> if v >= 10 then 1 else 0)
        [-1, 10, 100]

faultyPredicate :: Test
faultyPredicate =
    repairCase
        "faulty boolean predicate"
        (ifThenElse ((x .<. (0 :: Expr Int)) .&&. (x .>. (10 :: Expr Int))) 1 0)
        [-3, 0, 5, 10, 11]
        (\v -> if v < 0 || v > 10 then 1 else 0)
        [-100, 4, 99]

missingArithmetic :: Test
missingArithmetic = TestLabel "fill missing arithmetic" . TestCase $ do
    let ws = [1, 2, 5] :: [Int]
        hs = [1, 3, 2] :: [Int]
        spec =
            examples
                (Col "out")
                ( fromColumns
                    [ ("w", DI.fromList ws)
                    , ("h", DI.fromList hs)
                    , ("out", DI.fromList (zipWith (\a b -> 2 * (a + b)) ws hs))
                    ]
                )
        sketch = 2 * (sCol "w" + hole "e")
    solvesOn
        "perimeter"
        (complete defaultSynthesisConfig ints spec sketch)
        ( fromColumns
            [("w", DI.fromList [10, 0 :: Int]), ("h", DI.fromList [7, 4 :: Int])]
        )
        [34, 8 :: Int]

branchCondition :: Test
branchCondition = TestLabel "select branch condition" . TestCase $ do
    let ex = [-4, -1, 0, 2, 6] :: [Int]
        spec =
            examples
                (Col "out")
                (fromColumns [("x", DI.fromList ex), ("out", DI.fromList (map abs ex))])
        sketch = sIf (hole "c") (sCol "x") (negate (sCol "x"))
    solvesOn
        "branch condition"
        (complete defaultSynthesisConfig ints spec sketch)
        (fromColumns [("x", DI.fromList [-30, 30, -7 :: Int])])
        [30, 30, 7 :: Int]

tests :: [Test]
tests =
    [ holesCheck
    , completeClamp
    , offByOne
    , faultyPredicate
    , missingArithmetic
    , branchCondition
    ]
