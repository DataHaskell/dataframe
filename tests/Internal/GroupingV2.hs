{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Thorough unit and QuickCheck tests for the clean-slate GroupedDataFrame
module Internal.GroupingV2 (tests, props) where

import Control.Monad.ST (runST)
import qualified Data.Text as T
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Test.HUnit
import Test.QuickCheck

import qualified DataFrame as D
import DataFrame.Functions (as)
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (fromList, toList)
import DataFrame.Internal.DataFrame (unsafeGetColumn)
import DataFrame.Internal.Grouping (groupBy, materializeGroupLayout)
import DataFrame.Internal.Grouping.KeyEncoder (
    KeyEncoder (..),
    buildKeyEncoder,
    decodeDenseKeys,
    encodeDenseMorsel,
 )
import DataFrame.Internal.Grouping.Partition (
    GroupLayout (..),
    groupRowCount,
    sizesFromOffsets,
 )
import DataFrame.Internal.Grouping.Partitioned (rtgFromVisOffs)
import DataFrame.Operations.Aggregation (aggregate)

-- * GroupLayout & KeyEncoder invariants

testGroupLayoutAndKeyEncoder :: Test
testGroupLayoutAndKeyEncoder = TestLabel "v2_grouping_layout_and_key_encoder" $ TestCase $ do
    let n = 200
        keys = [i `mod` 13 | i <- [0 .. n - 1 :: Int]]
        vals = [fromIntegral i * 0.5 :: Double | i <- [0 .. n - 1 :: Int]]
        df = D.fromColumns [("k", fromList keys), ("v", fromList vals)]
        gdf = groupBy ["k"] df
        layout = materializeGroupLayout gdf
        vis = glGroupedRows layout
        offs = glGroupOffsets layout
        rtg = glRowToGroup layout
        counts = sizesFromOffsets (glGroupCount layout) offs
    assertEqual "group count matches" 13 (glGroupCount layout)
    assertEqual "total row count matches" n (groupRowCount gdf)
    assertEqual "offsets length == nGroups + 1" 14 (VU.length offs)
    assertEqual "vis length == nRows" n (VU.length vis)
    assertEqual "sum of group counts == nRows" n (VU.sum counts)
    -- Verify DenseKeyDomain morsel encoding & decoding round-trip
    case buildKeyEncoder [unsafeGetColumn "k" df] of
        DenseKeyDomain dom fields -> do
            assertEqual "dense domain == 13" 13 dom
            let encoded = runST $ do
                    buf <- VUM.unsafeNew n
                    encodeDenseMorsel fields buf 0 n
                    VU.unsafeFreeze buf
            case decodeDenseKeys fields encoded of
                [decoded] ->
                    assertEqual "KeyEncoder encode/decode round-trip" keys (toList @Int decoded)
                other ->
                    assertFailure ("expected 1 decoded column, got " ++ show (length other))
        _ -> assertFailure "expected DenseKeyDomain for small-range Int key"
    -- Verify GroupLayout slices match rowToGroup for every group
    mapM_
        ( \g -> do
            let lo = offs VU.! g
                hi = offs VU.! (g + 1)
            assertEqual ("group count ! " ++ show g) (hi - lo) (counts VU.! g)
            mapM_
                ( \pos -> do
                    let r = vis VU.! pos
                    assertEqual "vis row maps back to group" g (rtg VU.! r)
                )
                [lo .. hi - 1]
        )
        [0 .. glGroupCount layout - 1]

testEdgeCaseGroupings :: Test
testEdgeCaseGroupings = TestLabel "v2_grouping_edge_cases" $ TestCase $ do
    -- Empty DataFrame
    let emptyDf =
            D.fromColumns [("k", fromList ([] :: [Int])), ("v", fromList ([] :: [Double]))]
        gEmpty = groupBy ["k"] emptyDf
    assertEqual
        "empty glGroupCount"
        0
        (glGroupCount (materializeGroupLayout gEmpty))
    assertEqual
        "empty aggregate rows"
        0
        (D.nRows (aggregate [F.sum (F.double "v") `as` "s"] gEmpty))
    -- Single row
    let oneDf = D.fromColumns [("k", fromList [7 :: Int]), ("v", fromList [3.5 :: Double])]
        gOne = groupBy ["k"] oneDf
    assertEqual
        "single row glGroupCount"
        1
        (glGroupCount (materializeGroupLayout gOne))
    assertEqual
        "single row sum"
        [3.5]
        ( toList @Double
            (unsafeGetColumn "s" (aggregate [F.sum (F.double "v") `as` "s"] gOne))
        )
    -- All identical keys
    let sameDf =
            D.fromColumns
                [ ("k", fromList (replicate 50 ("same" :: T.Text)))
                , ("v", fromList [1 .. 50 :: Int])
                ]
        gSame = groupBy ["k"] sameDf
    assertEqual
        "all identical keys -> 1 group"
        1
        (glGroupCount (materializeGroupLayout gSame))
    assertEqual
        "all identical keys sum"
        [1275]
        (toList @Int (unsafeGetColumn "s" (aggregate [F.sum (F.int "v") `as` "s"] gSame)))
    -- All unique keys
    let uniqDf =
            D.fromColumns
                [("k", fromList [0 .. 99 :: Int]), ("v", fromList [0 .. 99 :: Int])]
        gUniq = groupBy ["k"] uniqDf
    assertEqual
        "all unique keys -> 100 groups"
        100
        (glGroupCount (materializeGroupLayout gUniq))
    -- Nullable keys (Nothing forms its own group)
    let nullKeyDf =
            D.fromColumns
                [ ("k", fromList [Just (1 :: Int), Nothing, Just 1, Nothing, Just 2])
                , ("v", fromList [10 :: Int, 20, 30, 40, 50])
                ]
        gNullKey = groupBy ["k"] nullKeyDf
        aggNull =
            D.sortBy [D.Asc (F.int "s")] (aggregate [F.sum (F.int "v") `as` "s"] gNullKey)
    assertEqual
        "nullable key glGroupCount"
        3
        (glGroupCount (materializeGroupLayout gNullKey))
    assertEqual
        "nullable key sums"
        [40, 50, 60]
        (toList @Int (unsafeGetColumn "s" aggNull))

testStreamAndReduceAggParity :: Test
testStreamAndReduceAggParity = TestLabel "v2_stream_and_reduce_agg_parity" $ TestCase $ do
    -- Mix algebraic aggs (sum, mean, min, max, count) with holistic median +
    let ks = ["a" :: T.Text, "b", "a", "c", "b", "a", "c", "c", "b", "a"]
        vs = [1.0 :: Double, 10.0, 3.0, 100.0, 20.0, 5.0, 200.0, 300.0, 30.0, 7.0]
        is = [1 :: Int, 2, 1, 3, 2, 4, 3, 3, 5, 1]
        df = D.fromColumns [("k", fromList ks), ("v", fromList vs), ("i", fromList is)]
        gdf = groupBy ["k"] df
        res =
            D.sortBy [D.Asc (F.text "k")] $
                aggregate
                    [ F.sum (F.double "v") `as` "sum_v"
                    , F.mean (F.double "v") `as` "mean_v"
                    , F.minimum (F.double "v") `as` "min_v"
                    , F.maximum (F.double "v") `as` "max_v"
                    , F.median (F.double "v") `as` "med_v"
                    , F.count (F.int "i") `as` "cnt_i"
                    , (F.maximum (F.double "v") - F.minimum (F.double "v")) `as` "range_v"
                    ]
                    gdf
    assertEqual "keys" ["a", "b", "c"] (toList @T.Text (unsafeGetColumn "k" res))
    assertEqual
        "sum_v"
        [16.0, 60.0, 600.0]
        (toList @Double (unsafeGetColumn "sum_v" res))
    assertEqual
        "mean_v"
        [4.0, 20.0, 200.0]
        (toList @Double (unsafeGetColumn "mean_v" res))
    assertEqual
        "min_v"
        [1.0, 10.0, 100.0]
        (toList @Double (unsafeGetColumn "min_v" res))
    assertEqual
        "max_v"
        [7.0, 30.0, 300.0]
        (toList @Double (unsafeGetColumn "max_v" res))
    assertEqual
        "med_v"
        [4.0, 20.0, 200.0]
        (toList @Double (unsafeGetColumn "med_v" res))
    assertEqual "cnt_i" [4, 3, 3] (toList @Int (unsafeGetColumn "cnt_i" res))
    assertEqual
        "range_v (AST decomposed)"
        [6.0, 20.0, 200.0]
        (toList @Double (unsafeGetColumn "range_v" res))

testTier0SingletonNarrowing :: Test
testTier0SingletonNarrowing = TestLabel "v2_agg_tier0_singleton_narrowing" $ TestCase $ do
    let df =
            D.fromColumns
                [ ("k", fromList ["a" :: T.Text, "b", "c"])
                , ("i", fromList [Just (10 :: Int), Just 20, Just 30])
                , ("d", fromList [Just (1.5 :: Double), Just 2.5, Just 3.5])
                ]
        res =
            D.sortBy [D.Asc (F.col @T.Text "k")] $
                aggregate
                    [ F.sum (F.col @Int "i") `as` "sum_i"
                    , F.mean (F.col @Double "d") `as` "mean_d"
                    , F.minimum (F.col @Double "d") `as` "min_d"
                    , F.maximum (F.col @Int "i") `as` "max_i"
                    ]
                    (groupBy ["k"] df)
    assertEqual
        "Tier-0 sum_i narrowed to Int"
        [10, 20, 30]
        (toList @Int (unsafeGetColumn "sum_i" res))
    assertEqual
        "Tier-0 mean_d narrowed to Double"
        [1.5, 2.5, 3.5]
        (toList @Double (unsafeGetColumn "mean_d" res))
    assertEqual
        "Tier-0 min_d narrowed to Double"
        [1.5, 2.5, 3.5]
        (toList @Double (unsafeGetColumn "min_d" res))
    assertEqual
        "Tier-0 max_i narrowed to Int"
        [10, 20, 30]
        (toList @Int (unsafeGetColumn "max_i" res))

testNaNOrderIndependence :: Test
testNaNOrderIndependence = TestLabel "v2_agg_nan_order_independence" $ TestCase $ do
    let nan = 0 / 0 :: Double
        df =
            D.fromColumns
                [ ("k", fromList ["first" :: T.Text, "first", "second", "second"])
                , ("v", fromList [nan, 1.0, 1.0, nan])
                ]
        res =
            aggregate
                [ F.minimum (F.col @Double "v") `as` "min_v"
                , F.maximum (F.col @Double "v") `as` "max_v"
                , F.median (F.col @Double "v") `as` "med_v"
                ]
                (groupBy ["k"] df)
    assertBool
        "min_v propagates NaN regardless of order"
        (all isNaN (toList @Double (unsafeGetColumn "min_v" res)))
    assertBool
        "max_v propagates NaN regardless of order"
        (all isNaN (toList @Double (unsafeGetColumn "max_v" res)))
    assertBool
        "med_v returns NaN safely"
        (all isNaN (toList @Double (unsafeGetColumn "med_v" res)))

prop_partitionConsistency :: [(Int, Int)] -> Property
prop_partitionConsistency rawPairs =
    let pairs = take 300 rawPairs
        ks = [k `mod` 17 | (k, _) <- pairs]
        vs = [v | (_, v) <- pairs]
        n = length pairs
        df = D.fromColumns [("k", fromList ks), ("v", fromList vs)]
        gdf = groupBy ["k"] df
        layout = materializeGroupLayout gdf
        vis = glGroupedRows layout
        offs = glGroupOffsets layout
        rtg = glRowToGroup layout
        rtgFromB = rtgFromVisOffs n vis offs
        validGroups =
            VU.all (\g -> g >= 0 && g < glGroupCount layout) rtg
        reconstructedOk =
            all
                ( \g ->
                    let lo = offs VU.! g
                        hi = offs VU.! (g + 1)
                     in all (\p -> rtg VU.! (vis VU.! p) == g) [lo .. hi - 1]
                )
                [0 .. glGroupCount layout - 1]
     in conjoin
            [ VU.length rtg === n
            , VU.length vis === n
            , rtgFromB === rtg
            , validGroups === True
            , reconstructedOk === True
            ]

tests :: [Test]
tests =
    [ testGroupLayoutAndKeyEncoder
    , testEdgeCaseGroupings
    , testStreamAndReduceAggParity
    , testTier0SingletonNarrowing
    , testNaNOrderIndependence
    ]

props :: [Property]
props =
    [ property prop_partitionConsistency
    ]
