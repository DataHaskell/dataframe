{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Operations.Reshape (tests, properties) where

import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.DataFrame as DI
import Test.HUnit
import Test.QuickCheck

-- Explode tests

explodeBasic :: Test
explodeBasic =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2, 3] :: [Int]))
                    , ("tags", D.fromList ([["a", "b"], [], ["c"]] :: [[T.Text]]))
                    ]
            res = D.explode (D.col @[T.Text] "tags") df
        assertEqual "row count" 4 (D.nRows res)
        assertEqual
            "ids repeated"
            ([1, 1, 2, 3] :: [Int])
            (D.columnAsList (D.int "id") res)
        assertEqual
            "tags exploded with Nothing for empty"
            ([Just "a", Just "b", Nothing, Just "c"] :: [Maybe T.Text])
            (D.columnAsList (D.maybeText "tags") res)

explodeMaybeList :: Test
explodeMaybeList =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2, 3] :: [Int]))
                    ,
                        ( "nums"
                        , D.fromList ([Just [10, 20], Nothing, Just []] :: [Maybe [Int]])
                        )
                    ]
            res = D.explode (D.col @(Maybe [Int]) "nums") df
        assertEqual "row count" 4 (D.nRows res)
        assertEqual
            "ids repeated"
            ([1, 1, 2, 3] :: [Int])
            (D.columnAsList (D.int "id") res)
        assertEqual
            "nums exploded"
            ([Just 10, Just 20, Nothing, Nothing] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "nums") res)

explodeEmptyFrame :: Test
explodeEmptyFrame =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([] :: [Int]))
                    , ("tags", D.fromList ([] :: [[T.Text]]))
                    ]
            res = D.explode (D.col @[T.Text] "tags") df
        assertEqual "0 rows" 0 (D.nRows res)

explodeUnboxedStorage :: Test
explodeUnboxedStorage =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2] :: [Int]))
                    , ("nums", D.fromList ([[10, 20], []] :: [[Int]]))
                    ]
            res = D.explode (D.col @[Int] "nums") df
        case DI.getColumn "nums" res of
            Just (DI.UnboxedColumn (Just _) _) -> pure ()
            other -> assertFailure ("expected nullable UnboxedColumn, got: " ++ show other)

explodeDerivingExpressions :: Test
explodeDerivingExpressions =
    TestCase $ do
        let df =
                D.derive "tagCount" (F.lift length (D.col @[T.Text] "tags"))
                    . D.derive "doubled" (D.int "id" + D.int "id")
                    $ D.fromColumns
                        [ ("id", D.fromList ([1, 2] :: [Int]))
                        , ("tags", D.fromList ([["a", "b"], []] :: [[T.Text]]))
                        ]
            res = D.explode (D.col @[T.Text] "tags") df
            exprs = DI.derivingExpressions res
        assertBool "unrelated derived column preserved" (M.member "doubled" exprs)
        assertBool "dependent derived column dropped" (not (M.member "tagCount" exprs))
        assertBool
            "exploded column not in derivingExpressions"
            (not (M.member "tags" exprs))

-- Flatten tests

flattenExpr :: Test
flattenExpr =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("nested", D.fromList ([[[1, 2], [3]], [[]], [[4]]] :: [[[Int]]]))
                    ]
            res = D.derive "flat" (F.flatten (D.col @[[Int]] "nested")) df
        assertEqual
            "expression flatten"
            ([[1, 2, 3], [], [4]] :: [[Int]])
            (D.columnAsList (D.col @[Int] "flat") res)

flattenColumn :: Test
flattenColumn =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2] :: [Int]))
                    , ("nested", D.fromList ([[["a"], ["b", "c"]], []] :: [[[T.Text]]]))
                    ]
            res = D.flatten (D.col @[[T.Text]] "nested") df
        assertEqual
            "in-place column flatten"
            ([["a", "b", "c"], []] :: [[T.Text]])
            (D.columnAsList (D.col @[T.Text] "nested") res)

-- Unnest tests

unnestMapBasic :: Test
unnestMapBasic =
    TestCase $ do
        let m1 = M.fromList [("a" :: T.Text, 1 :: Int), ("b", 2)]
            m2 = M.fromList [("b" :: T.Text, 3 :: Int), ("c", 4)]
            df =
                D.fromColumns
                    [ ("id", D.fromList ([10, 20] :: [Int]))
                    , ("meta", D.fromList [m1, m2])
                    ]
            res = D.unnest (D.col @(M.Map T.Text Int) "meta") df
        assertEqual "columns" ["id", "a", "b", "c"] (D.columnNames res)
        assertEqual
            "a"
            ([Just 1, Nothing] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "a") res)
        assertEqual
            "b"
            ([Just 2, Just 3] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "b") res)
        assertEqual
            "c"
            ([Nothing, Just 4] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "c") res)

unnestMapCollision :: Test
unnestMapCollision =
    TestCase $ do
        let m1 = M.fromList [("id" :: T.Text, 99 :: Int), ("x", 1)]
            df =
                D.fromColumns
                    [ ("id", D.fromList ([1] :: [Int]))
                    , ("meta", D.fromList [m1])
                    ]
            res = D.unnest (D.col @(M.Map T.Text Int) "meta") df
        assertEqual "disambiguated collision" ["id", "meta.id", "x"] (D.columnNames res)
        assertEqual "parent id" ([1] :: [Int]) (D.columnAsList (D.int "id") res)
        assertEqual
            "meta.id"
            ([Just 99] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "meta.id") res)

unnestDataFrameBasic :: Test
unnestDataFrameBasic =
    TestCase $ do
        let sub1 =
                D.fromColumns
                    [ ("k", D.fromList (["x", "y"] :: [T.Text]))
                    , ("v", D.fromList ([1, 2] :: [Int]))
                    ]
            sub2 = D.empty
            sub3 =
                D.fromColumns
                    [ ("k", D.fromList (["z"] :: [T.Text]))
                    , ("v", D.fromList ([3] :: [Int]))
                    ]
            df =
                D.fromColumns
                    [ ("group", D.fromList ([10, 20, 30] :: [Int]))
                    , ("nested", D.fromList [sub1, sub2, sub3])
                    ]
            res = D.unnest (D.col @D.DataFrame "nested") df
        assertEqual "columns" ["group", "k", "v"] (D.columnNames res)
        assertEqual
            "group"
            ([10, 10, 20, 30] :: [Int])
            (D.columnAsList (D.int "group") res)
        assertEqual
            "k"
            ([Just "x", Just "y", Nothing, Just "z"] :: [Maybe T.Text])
            (D.columnAsList (D.maybeText "k") res)
        assertEqual
            "v"
            ([Just 1, Just 2, Nothing, Just 3] :: [Maybe Int])
            (D.columnAsList (D.maybeInt "v") res)

unnestListMatchesExplode :: Test
unnestListMatchesExplode =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2] :: [Int]))
                    , ("xs", D.fromList ([[1, 2], []] :: [[Int]]))
                    ]
        assertEqual
            "unnest [a] == explode [a]"
            (D.explode (D.col @[Int] "xs") df)
            (D.unnest (D.col @[Int] "xs") df)

-- Transpose tests

transposeHomogeneousInvolution :: Test
transposeHomogeneousInvolution =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("a", D.fromList ([1, 2, 3] :: [Int]))
                    , ("b", D.fromList ([4, 5, 6] :: [Int]))
                    ]
            t = D.transpose df
        assertEqual "transposed columns" ["column", "0", "1", "2"] (D.columnNames t)
        assertEqual
            "transposed column labels"
            (["a", "b"] :: [T.Text])
            (D.columnAsList (D.text "column") t)
        assertEqual "transposed col 0" ([1, 4] :: [Int]) (D.columnAsList (D.int "0") t)
        assertEqual "transpose . transpose == id" df (D.transpose t)

transposeHeterogeneousInvolution :: Test
transposeHeterogeneousInvolution =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("id", D.fromList ([1, 2] :: [Int]))
                    , ("name", D.fromList (["alice", "bob"] :: [T.Text]))
                    , ("score", D.fromList ([Just 9.5, Nothing] :: [Maybe Double]))
                    ]
        assertEqual
            "heterogeneous transpose . transpose == id"
            df
            (D.transpose (D.transpose df))

transposeLabelledRowsInvolution :: Test
transposeLabelledRowsInvolution =
    TestCase $ do
        let df =
                D.fromColumns
                    [ ("column", D.fromList (["r0", "r1"] :: [T.Text]))
                    , ("x", D.fromList ([1, 2] :: [Int]))
                    , ("y", D.fromList ([3, 4] :: [Int]))
                    ]
            t = D.transpose df
        assertEqual
            "labelled transposed columns"
            ["column", "r0", "r1"]
            (D.columnNames t)
        assertEqual
            "labelled row transpose . transpose == id"
            df
            (D.transpose t)

transposeEmpty :: Test
transposeEmpty =
    TestCase $
        assertEqual "transpose empty == empty" D.empty (D.transpose D.empty)

-- QuickCheck property: transpose (transpose df) == df

prop_transposeInvolution :: Property
prop_transposeInvolution =
    forAll genNonEmptyFrame $ \df ->
        D.transpose (D.transpose df) == df
  where
    genNonEmptyFrame :: Gen D.DataFrame
    genNonEmptyFrame = do
        nRows <- chooseInt (1, 8)
        ints <- vectorOf nRows (arbitrary :: Gen Int)
        dbls <- vectorOf nRows (arbitrary :: Gen Double)
        txts <- vectorOf nRows (T.pack <$> listOf (elements ['a' .. 'z']))
        bools <- vectorOf nRows (arbitrary :: Gen Bool)
        pure $
            D.fromColumns
                [ ("i", D.fromList ints)
                , ("d", D.fromList dbls)
                , ("t", D.fromList txts)
                , ("b", D.fromList bools)
                ]

tests :: [Test]
tests =
    [ TestLabel "explodeBasic" explodeBasic
    , TestLabel "explodeMaybeList" explodeMaybeList
    , TestLabel "explodeEmptyFrame" explodeEmptyFrame
    , TestLabel "explodeUnboxedStorage" explodeUnboxedStorage
    , TestLabel "explodeDerivingExpressions" explodeDerivingExpressions
    , TestLabel "flattenExpr" flattenExpr
    , TestLabel "flattenColumn" flattenColumn
    , TestLabel "unnestMapBasic" unnestMapBasic
    , TestLabel "unnestMapCollision" unnestMapCollision
    , TestLabel "unnestDataFrameBasic" unnestDataFrameBasic
    , TestLabel "unnestListMatchesExplode" unnestListMatchesExplode
    , TestLabel "transposeHomogeneousInvolution" transposeHomogeneousInvolution
    , TestLabel "transposeHeterogeneousInvolution" transposeHeterogeneousInvolution
    , TestLabel "transposeLabelledRowsInvolution" transposeLabelledRowsInvolution
    , TestLabel "transposeEmpty" transposeEmpty
    ]

properties :: [Property]
properties = [prop_transposeInvolution]
