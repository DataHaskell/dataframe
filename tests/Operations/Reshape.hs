{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Operations.Reshape (tests, properties) where

import qualified Data.Map.Strict as M
import qualified Data.Text as T
import DataFrame ((=:))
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
                    [ "id" =: ([1, 2, 3] :: [Int])
                    , "tags" =: ([["a", "b"], [], ["c"]] :: [[T.Text]])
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
                    [ "id" =: ([1, 2, 3] :: [Int])
                    , "nums" =: ([Just [10, 20], Nothing, Just []] :: [Maybe [Int]])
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
                    [ "id" =: ([] :: [Int])
                    , "tags" =: ([] :: [[T.Text]])
                    ]
            res = D.explode (D.col @[T.Text] "tags") df
        assertEqual "0 rows" 0 (D.nRows res)

explodeUnboxedStorage :: Test
explodeUnboxedStorage =
    TestCase $ do
        let df =
                D.fromColumns
                    [ "id" =: ([1, 2] :: [Int])
                    , "nums" =: ([[10, 20], []] :: [[Int]])
                    ]
            res = D.explode (D.col @[Int] "nums") df
        case DI.getColumn "nums" res of
            Just
                ( DI.Column
                        (DI.LNullable (DI.LPrimitive DI.PInt))
                        (DI.PhysicalArray _ (DI.SomeValid _ _) (DI.PrimitiveStorage _))
                    ) -> pure ()
            other ->
                assertFailure ("expected nullable primitive Int column, got: " ++ show other)

explodeCleanDoubleFastPath :: Test
explodeCleanDoubleFastPath =
    TestCase $ do
        let df =
                D.fromColumns
                    [ "id" =: ([1, 2, 3] :: [Int])
                    , "top2" =: ([[9.5, 8.0], [7.25], [6.0, 5.5]] :: [[Double]])
                    ]
            res = D.explode (D.col @[Double] "top2") df
        assertEqual "row count" 5 (D.nRows res)
        assertEqual "ids" ([1, 1, 2, 3, 3] :: [Int]) (D.columnAsList (D.int "id") res)
        assertEqual
            "exploded doubles"
            ([Just 9.5, Just 8.0, Just 7.25, Just 6.0, Just 5.5] :: [Maybe Double])
            (D.columnAsList (D.maybeDouble "top2") res)
        () <- case DI.getColumn "top2" res of
            Just
                ( DI.Column
                        (DI.LNullable (DI.LPrimitive DI.PDouble))
                        (DI.PhysicalArray 5 DI.AllValid (DI.PrimitiveStorage _))
                    ) -> pure ()
            other ->
                assertFailure
                    ("expected AllValid nullable primitive Double column, got: " ++ show other)
        -- Also verify direct PackedBytesStorage & PrimBit & LEncoded (Char)
        let df2 =
                D.fromColumns
                    [ "id" =: ([1, 2] :: [Int])
                    , "bs" =: ([[True, False], []] :: [[Bool]])
                    , "cs" =: ([['a', 'z'], ['m']] :: [[Char]])
                    ]
            res2 = D.explode (D.col @[Char] "cs") (D.explode (D.col @[Bool] "bs") df2)
        assertEqual
            "exploded bools"
            ([Just True, Just False, Nothing] :: [Maybe Bool])
            (D.columnAsList (D.col @(Maybe Bool) "bs") (D.explode (D.col @[Bool] "bs") df2))
        assertEqual
            "exploded chars (LEncoded -> PrimitiveStorage)"
            ([Just 'a', Just 'z', Just 'a', Just 'z', Just 'm'] :: [Maybe Char])
            (D.columnAsList (D.col @(Maybe Char) "cs") res2)

-- Flatten tests

flattenExpr :: Test
flattenExpr =
    TestCase $ do
        let df =
                D.fromColumns
                    [ "nested" =: ([[[1, 2], [3]], [[]], [[4]]] :: [[[Int]]])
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
                    [ "id" =: ([1, 2] :: [Int])
                    , "nested" =: ([[["a"], ["b", "c"]], []] :: [[[T.Text]]])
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
                    [ "id" =: ([10, 20] :: [Int])
                    , "meta" =: [m1, m2]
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
                    [ "id" =: ([1] :: [Int])
                    , "meta" =: [m1]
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
                    [ "k" =: (["x", "y"] :: [T.Text])
                    , "v" =: ([1, 2] :: [Int])
                    ]
            sub2 = D.empty
            sub3 =
                D.fromColumns
                    [ "k" =: (["z"] :: [T.Text])
                    , "v" =: ([3] :: [Int])
                    ]
            df =
                D.fromColumns
                    [ "group" =: ([10, 20, 30] :: [Int])
                    , "nested" =: [sub1, sub2, sub3]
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
                    [ "id" =: ([1, 2] :: [Int])
                    , "xs" =: ([[1, 2], []] :: [[Int]])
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
                    [ "a" =: ([1, 2, 3] :: [Int])
                    , "b" =: ([4, 5, 6] :: [Int])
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
                    [ "id" =: ([1, 2] :: [Int])
                    , "name" =: (["alice", "bob"] :: [T.Text])
                    , "score" =: ([Just 9.5, Nothing] :: [Maybe Double])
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
                    [ "column" =: (["r0", "r1"] :: [T.Text])
                    , "x" =: ([1, 2] :: [Int])
                    , "y" =: ([3, 4] :: [Int])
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
                [ "i" =: ints
                , "d" =: dbls
                , "t" =: txts
                , "b" =: bools
                ]

tests :: [Test]
tests =
    [ TestLabel "explodeBasic" explodeBasic
    , TestLabel "explodeMaybeList" explodeMaybeList
    , TestLabel "explodeEmptyFrame" explodeEmptyFrame
    , TestLabel "explodeUnboxedStorage" explodeUnboxedStorage
    , TestLabel "explodeCleanDoubleFastPath" explodeCleanDoubleFastPath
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
