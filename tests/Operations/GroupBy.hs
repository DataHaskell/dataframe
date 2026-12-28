{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Operations.GroupBy where

import qualified Data.List as L
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector.Unboxed as VU
import DataFrame ((=:))
import qualified DataFrame as D
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Grouping as G
import qualified DataFrame.Internal.Grouping.Partition as GP

import Assertions
import Test.HUnit

values :: [(T.Text, DI.Column)]
values =
    [ "test1" =: concatMap (replicate 10) [1 :: Int, 2, 3, 4]
    , "test2" =: take 40 (cycle [1 :: Int, 2])
    , "test3" =: [(1 :: Int) .. 40]
    , "test4" =: reverse [(1 :: Int) .. 40]
    ]

testData :: D.DataFrame
testData = D.fromColumns values

groupBySingleRowWAI :: Test
groupBySingleRowWAI =
    TestCase
        ( assertEqual
            "Groups by single column"
            (GP.GroupedDataFrame testData ["test1"] (VU.fromList [0]))
            (D.groupBy ["test1"] testData)
        )

groupByMultipleRowsWAI :: Test
groupByMultipleRowsWAI =
    TestCase
        ( assertEqual
            "Groups by single column"
            (GP.GroupedDataFrame testData ["test1", "test2"] (VU.fromList [0, 1]))
            (D.groupBy ["test1", "test2"] testData)
        )

groupByColumnDoesNotExist :: Test
groupByColumnDoesNotExist =
    TestCase
        ( assertExpectException
            "[Error Case]"
            (D.columnsNotFound ["test0"] "groupBy" (D.columnNames testData))
            (print $ D.groupBy ["test0"] testData)
        )

-- | Every backend must partition rows into groups by key tuple.
groupingInvariantHolds :: Test
groupingInvariantHolds =
    TestCase
        (assertBool "grouping partitions rows by exact key tuple" (checkGrouping df))
  where
    -- Repeated, interleaved keys across two columns stress hash collisions.
    df =
        D.fromColumns
            [ "k1" =: map (`mod` 5) [0 .. 199 :: Int]
            , "k2" =: map (\i -> (i * 7) `mod` 3) [0 .. 199 :: Int]
            , "v" =: [0 .. 199 :: Int]
            ]

-- | Recompute the reference grouping by key tuple and compare the partitions.
checkGrouping :: D.DataFrame -> Bool
checkGrouping df =
    let g = D.groupBy ["k1", "k2"] df
        layout = G.materializeGroupLayout g
        vis = VU.toList (GP.glGroupedRows layout)
        os = VU.toList (GP.glGroupOffsets layout)
        rtg = VU.toList (GP.glRowToGroup layout)
        n = fst (D.dimensions df)
        k1 = colInts "k1"
        k2 = colInts "k2"
        colInts name = case D.getColumn name df of
            Just c -> DI.toList @Int c
            Nothing -> error "missing column"
        key i = (k1 !! i, k2 !! i)
        -- The group slices read out of vis/os.
        slices = [take (e - s) (drop s vis) | (s, e) <- zip os (drop 1 os)]
        -- valueIndices must be a permutation of all rows.
        permutationOk = L.sort vis == [0 .. n - 1]
        -- Every slice is non-empty and internally key-constant.
        constKeys = all (\sl -> not (L.null sl) && allSame (map key sl)) slices
        -- Distinct groups have distinct keys.
        groupKeys = [key s | (s : _) <- slices]
        distinctKeys = L.length (L.nub groupKeys) == L.length groupKeys
        -- The number of groups equals the number of distinct key tuples.
        nGroupsOk = L.length slices == M.size (M.fromList [(key i, ()) | i <- [0 .. n - 1]])
        -- rowToGroup agrees with the slice each row lands in.
        rtgOk =
            and
                [ (rtg !! r) == gIdx
                | (gIdx, sl) <- zip [0 ..] slices
                , r <- sl
                ]
     in permutationOk && constKeys && distinctKeys && nGroupsOk && rtgOk

allSame :: (Eq a) => [a] -> Bool
allSame [] = True
allSame (x : xs) = all (== x) xs

tests :: [Test]
tests =
    [ TestLabel "groupBySingleRowWAI" groupBySingleRowWAI
    , TestLabel "groupByMultipleRowsWAI" groupByMultipleRowsWAI
    , TestLabel "groupByColumnDoesNotExist" groupByColumnDoesNotExist
    , TestLabel "groupingInvariantHolds" groupingInvariantHolds
    ]
