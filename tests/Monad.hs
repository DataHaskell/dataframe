{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Monad where

import qualified Data.Text as T
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame
import DataFrame.Monad
import GenDataFrame ()
import System.Random
import qualified Test.HUnit as H
import Test.QuickCheck
import Test.QuickCheck.Monadic

roundToTwoPlaces :: Double -> Double
roundToTwoPlaces x = fromIntegral (round (x * 100) :: Int) / 100.0

prop_sampleM :: DataFrame -> Gen (Gen Property)
prop_sampleM df = monadic' $ do
    p <- run $ choose (0.0 :: Double, 1.0 :: Double)
    let expectedRate = roundToTwoPlaces p
    seed <- run $ choose (0, 1000)
    let rowCount = D.nRows df
    let colCount = D.nColumns df
    pre (colCount > 1 && rowCount > 100)
    let finalDf = execFrameM df (sampleM (mkStdGen seed) expectedRate)
    let finalRowCount = D.nRows finalDf
    let realRate = fromIntegral finalRowCount / fromIntegral rowCount
    let diff = abs (expectedRate - realRate)
    -- 6-sigma binomial bound with continuity term (exact at p = 0 or 1).
    let continuity =
            if expectedRate == 0 || expectedRate == 1
                then 0
                else 2 / fromIntegral rowCount
    let tolerance' =
            6.0 * sqrt (expectedRate * (1 - expectedRate) / fromIntegral rowCount)
                + continuity
    assert (diff <= tolerance')

tests :: [DataFrame -> Gen (Gen Property)]
tests = [prop_sampleM]

-- Column-shaped verbs: 'dropM' drops rows, so these had no monadic spelling.

verbFixture :: DataFrame
verbFixture =
    D.fromColumns
        [ ("A", DI.fromList ([3, 1, 2] :: [Int]))
        , ("B", DI.fromList (["x", "y", "z"] :: [T.Text]))
        , ("C", DI.fromList ([1.0, 2.0, 3.0] :: [Double]))
        ]

selectMKeepsColumns :: H.Test
selectMKeepsColumns =
    H.TestCase
        ( H.assertEqual
            "selectM keeps only the named columns"
            ["A", "B"]
            (D.columnNames (execFrameM verbFixture (selectM ["A", "B"])))
        )

excludeMDropsColumns :: H.Test
excludeMDropsColumns =
    H.TestCase
        ( H.assertEqual
            "excludeM drops the named columns"
            ["A", "C"]
            (D.columnNames (execFrameM verbFixture (excludeM ["B"])))
        )

sortByMOrdersRows :: H.Test
sortByMOrdersRows =
    H.TestCase
        ( H.assertEqual
            "sortByM sorts ascending on A"
            [1, 2, 3]
            ( D.columnAsList @Int
                (F.int "A")
                (execFrameM verbFixture (sortByM [Asc (F.int "A")]))
            )
        )

hunitTests :: [H.Test]
hunitTests =
    [ H.TestLabel "selectMKeepsColumns" selectMKeepsColumns
    , H.TestLabel "excludeMDropsColumns" excludeMDropsColumns
    , H.TestLabel "sortByMOrdersRows" sortByMOrdersRows
    ]
