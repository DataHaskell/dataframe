{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | First-order and higher-order list synthesis benchmarks.
module Synthesis.Lists (tests) where

import Data.List (nub)
import Test.HUnit

import DataFrame.Internal.Column (Columnable)
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Synthesis

import Synthesis.Support

listGrammar :: Grammar
listGrammar =
    lists @Int
        <> arithmetic @Int
        <> integerDivision @Int
        <> comparisons @Int
        <> conditionals @Int

heldOut :: [[Int]]
heldOut = [[], [0], [5, -5, 5], [-1, -2, -3], [10, 3, 10, 8, -4]]

listCaseWith ::
    (Columnable b, Show b, Eq b) =>
    SynthesisConfig -> String -> [([Int], b)] -> ([Int] -> b) -> Test
listCaseWith config name ex f = TestLabel name . TestCase $ do
    let spec =
            examples
                (Col "out")
                ( fromColumns
                    [("xs", DI.fromList (map fst ex)), ("out", DI.fromList (map snd ex))]
                )
    solvesOn
        name
        (synthesize config listGrammar spec)
        (fromColumns [("xs", DI.fromList heldOut)])
        (map f heldOut)

listCase ::
    (Columnable b, Show b, Eq b) =>
    String -> [([Int], b)] -> ([Int] -> b) -> Test
listCase = listCaseWith defaultSynthesisConfig

sumList :: Test
sumList = listCase "sum a list" [([1, 2, 3], 6 :: Int), ([4, -4], 0), ([7], 7)] sum

filterPositives :: Test
filterPositives =
    listCase
        "filter positives"
        [([1, -2, 3], [1, 3]), ([-4, 5, 0], [5]), ([2, 7], [2, 7])]
        (filter (> 0))

squareEach :: Test
squareEach =
    listCase
        "square every element"
        [([1, 2, 3], [1, 4, 9]), ([-3, 0], [9, 0])]
        (map (^ (2 :: Int)))

findMaximum :: Test
findMaximum =
    listCase
        "find maximum"
        [([1, 9, 3], 9 :: Int), ([-4, -2], -2), ([7], 7)]
        (\l -> if null l then 0 else maximum l)

removeDuplicates :: Test
removeDuplicates =
    listCase "remove duplicates" [([1, 2, 1, 3, 2], [1, 2, 3]), ([4, 4], [4])] nub

reverseList :: Test
reverseList = listCase "reverse a list" [([1, 2, 3], [3, 2, 1]), ([5, 4], [4, 5])] reverse

countMatching :: Test
countMatching =
    listCase
        "count positives"
        [([1, -2, 3], 2 :: Int), ([-1, -1], 0), ([4, 5, 6], 3)]
        (length . filter (> 0))

sumEvens :: Test
sumEvens =
    listCaseWith
        defaultSynthesisConfig{scMaxEvaluations = 400000}
        "sum even numbers"
        [ ([1, 2, 3, 4], 6 :: Int)
        , ([5, 7], 0)
        , ([10, -2, 3], 8)
        , ([2, 2], 4)
        , ([1, 6, 6, 3], 12)
        , ([-4, 1], -4)
        ]
        (sum . filter even)

tests :: [Test]
tests =
    [ sumList
    , filterPositives
    , squareEach
    , findMaximum
    , removeDuplicates
    , reverseList
    , countMatching
    , sumEvens
    ]
