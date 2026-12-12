{-# LANGUAGE OverloadedStrings #-}

module Operations.Merge where

import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Core (These (..), (|||))
import Test.HUnit

df1 :: D.DataFrame
df1 =
    D.fromColumns
        [ "A" =: [1 :: Int, 2]
        , "B" =: ['a', 'b']
        ]

df2 :: D.DataFrame
df2 =
    D.fromColumns
        [ "A" =: [3 :: Int]
        , "B" =: ['c']
        ]

dfOnlyA :: D.DataFrame
dfOnlyA = D.fromColumns ["A" =: [1 :: Int, 2]]

dfOnlyB :: D.DataFrame
dfOnlyB = D.fromColumns ["B" =: ['c', 'd']]

dfSide1 :: D.DataFrame
dfSide1 =
    D.fromColumns
        ["L" =: [10 :: Int, 20]]

dfSide2 :: D.DataFrame
dfSide2 =
    D.fromColumns
        ["R" =: ["x" :: String, "y"]]

mergeVerticalWAI :: Test
mergeVerticalWAI =
    TestCase
        ( assertEqual
            "Vertical merge concatenates matching columns"
            ( D.fromColumns
                [ "A" =: [1 :: Int, 2, 3]
                , "B" =: ['a', 'b', 'c']
                ]
            )
            (df1 <> df2)
        )

mergeVerticalDisjointSchemas :: Test
mergeVerticalDisjointSchemas =
    TestCase
        ( assertEqual
            "Disjoint schemas produce optional padding"
            ( D.fromColumns
                [ "A"
                    =: [ Just (1 :: Int)
                       , Just 2
                       , Nothing
                       , Nothing
                       ]
                , "B"
                    =: [ Nothing
                       , Nothing
                       , Just 'c'
                       , Just 'd'
                       ]
                ]
            )
            (dfOnlyA <> dfOnlyB)
        )

mergeVerticalWithEmptyLeft :: Test
mergeVerticalWithEmptyLeft =
    TestCase
        ( assertEqual
            "Empty <> df = df"
            df1
            (D.empty <> df1)
        )

mergeVerticalWithEmptyRight :: Test
mergeVerticalWithEmptyRight =
    TestCase
        ( assertEqual
            "df <> Empty = df"
            df1
            (df1 <> D.empty)
        )

mergeHorizontalWAI :: Test
mergeHorizontalWAI =
    TestCase
        ( assertEqual
            "Horizontal merge combines columns side by side"
            ( D.fromColumns
                [ "L" =: [10 :: Int, 20]
                , "R" =: ["x" :: String, "y"]
                ]
            )
            (dfSide1 ||| dfSide2)
        )

mergeHorizontalWithEmptyRight :: Test
mergeHorizontalWithEmptyRight =
    TestCase
        ( assertEqual
            "df ||| empty = df"
            dfSide1
            (dfSide1 ||| D.empty)
        )

mergeHorizontalWithEmptyLeft :: Test
mergeHorizontalWithEmptyLeft =
    TestCase
        ( assertEqual
            "empty ||| df = df"
            dfSide2
            (D.empty ||| dfSide2)
        )

mergeVerticalDifferentTypesSameColumnName :: Test
mergeVerticalDifferentTypesSameColumnName =
    let
        dfIntA = D.fromColumns ["A" =: [1 :: Int, 2]]

        dfTextA = D.fromColumns ["A" =: ["x" :: String, "y"]]
     in
        TestCase
            ( assertEqual
                "Merging columns with same name but different types wraps the values in Either"
                ( D.fromColumns
                    [ "A" =: [Left (1 :: Int), Left 2, Right ("x" :: String), Right "y"]
                    ]
                )
                (dfIntA <> dfTextA)
            )

mergeHorizontalCollidingColumns :: Test
mergeHorizontalCollidingColumns =
    let dfOther = D.fromColumns ["L" =: ["x" :: String, "y"]]
     in TestCase
            ( assertEqual
                "Horizontal merge combines colliding columns using These"
                ( D.fromColumns
                    [ "L" =: [These (10 :: Int) ("x" :: String), These 20 "y"]
                    ]
                )
                (dfSide1 ||| dfOther)
            )

mergeMconcatHomogeneous :: Test
mergeMconcatHomogeneous =
    TestCase
        ( assertEqual
            "mconcat merges homogeneous frames with interspersed empty"
            ( D.fromColumns
                [ "A" =: [1 :: Int, 2, 3, 1, 2]
                , "B" =: ['a', 'b', 'c', 'a', 'b']
                ]
            )
            (mconcat [D.empty, df1, D.empty, df2, df1, D.empty])
        )

mergeMconcatHeterogeneous :: Test
mergeMconcatHeterogeneous =
    TestCase $ do
        let dfIntA = D.fromColumns ["A" =: [1 :: Int, 2]]
            dfTextA = D.fromColumns ["A" =: ["x" :: String, "y"]]
        assertEqual
            "mconcat falls back for disjoint schemas"
            (dfOnlyA <> dfOnlyB)
            (mconcat [dfOnlyA, dfOnlyB])
        assertEqual
            "mconcat falls back for different column types"
            (dfIntA <> dfTextA)
            (mconcat [dfIntA, dfTextA])

mergeMconcatOptional :: Test
mergeMconcatOptional =
    TestCase $ do
        let nonNull = D.fromColumns ["A" =: ([1, 2] :: [Int])]
            allJust = D.fromColumns ["A" =: ([Just 3, Just 4] :: [Maybe Int])]
            allNull = D.fromColumns ["A" =: ([Nothing, Nothing] :: [Maybe Int])]
            zeroOpt = D.fromColumns ["A" =: ([] :: [Maybe Int])]
            check label dfs =
                assertEqual label (foldr (<>) D.empty dfs) (mconcat dfs)
        check "nonNull + allJust" [nonNull, allJust]
        check "allJust + nonNull" [allJust, nonNull]
        check "allNull + nonNull" [allNull, nonNull]
        check "0-row optional + nonNull" [zeroOpt, nonNull]
        check "nonNull + 0-row optional" [nonNull, zeroOpt]

tests :: [Test]
tests =
    [ TestLabel "mergeVerticalWAI" mergeVerticalWAI
    , TestLabel "mergeVerticalDisjointSchemas" mergeVerticalDisjointSchemas
    , TestLabel "mergeVerticalWithEmptyLeft" mergeVerticalWithEmptyLeft
    , TestLabel "mergeVerticalWithEmptyRight" mergeVerticalWithEmptyRight
    , TestLabel "mergeHorizontalWAI" mergeHorizontalWAI
    , TestLabel "mergeHorizontalWithEmptyRight" mergeHorizontalWithEmptyRight
    , TestLabel "mergeHorizontalWithEmptyLeft" mergeHorizontalWithEmptyLeft
    , TestLabel "mergeHorizontalCollidingColumns" mergeHorizontalCollidingColumns
    , TestLabel
        "mergeVerticalDifferentTypesSameColumnName"
        mergeVerticalDifferentTypesSameColumnName
    , TestLabel "mergeMconcatHomogeneous" mergeMconcatHomogeneous
    , TestLabel "mergeMconcatHeterogeneous" mergeMconcatHeterogeneous
    , TestLabel "mergeMconcatOptional" mergeMconcatOptional
    ]
