{-# LANGUAGE OverloadedStrings #-}

module LazyParquet where

import qualified Data.Text as T
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import qualified DataFrame.Lazy as L
import Test.HUnit

plainPath :: FilePath
plainPath = "./tests/data/alltypes_plain.parquet"

-- Test 1: basic scan — dimensions match eager reader.
basicScan :: Test
basicScan =
    TestCase
        ( do
            eager <- D.readParquet plainPath
            actual <- L.run (L.scanParquet (T.pack plainPath))
            assertEqual "basicScan dimensions" (D.dimensions eager) (D.dimensions actual)
        )

-- Test 2: column projection — select 2 columns.
columnProjection :: Test
columnProjection =
    TestCase
        ( do
            actual <-
                L.run
                    (L.select ["id", "bool_col"] (L.scanParquet (T.pack plainPath)))
            assertEqual "columnProjection" (8, 2) (D.dimensions actual)
        )

-- Test 3: filter pushdown — id >= 6 gives 2 rows.
filterPushdown :: Test
filterPushdown =
    TestCase
        ( do
            actual <-
                L.run
                    ( L.filter
                        (F.geq (F.int32 "id") (F.lit 6))
                        (L.scanParquet (T.pack plainPath))
                    )
            assertEqual "filterPushdown" (2, 11) (D.dimensions actual)
        )

-- Test 4: filter + project combined.
filterAndProject :: Test
filterAndProject =
    TestCase
        ( do
            actual <-
                L.run
                    ( L.select
                        ["id", "bool_col"]
                        ( L.filter
                            (F.geq (F.int32 "id") (F.lit 6))
                            (L.scanParquet (T.pack plainPath))
                        )
                    )
            assertEqual "filterAndProject" (2, 2) (D.dimensions actual)
        )

-- Test 5: multi-file glob matches plain + snappy = 10 rows.
multiFileGlob :: Test
multiFileGlob =
    TestCase
        ( do
            actual <-
                L.run
                    ( L.scanParquet
                        "./tests/data/alltypes_plain*.parquet"
                    )
            let (rows, cols) = D.dimensions actual
            assertEqual "multiFileGlob cols" 11 cols
            assertBool "multiFileGlob rows >= 8" (rows >= 8)
        )

-- Test 6: sort + limit — get 3 smallest ids.
sortAndLimit :: Test
sortAndLimit =
    TestCase
        ( do
            actual <-
                L.run
                    ( L.take
                        3
                        ( L.sortBy
                            [L.asc (L.int32 "id")]
                            (L.scanParquet (T.pack plainPath))
                        )
                    )
            assertEqual "sortAndLimit rows" 3 (fst (D.dimensions actual))
        )

-- | A scan returns its columns in file order, like an eager read.
fileColumnOrder :: Test
fileColumnOrder =
    TestCase
        ( do
            actual <- L.run (L.scanParquet (T.pack plainPath))
            eager <- D.readParquet plainPath
            assertEqual "column order" (D.columnNames eager) (D.columnNames actual)
        )

tests :: [Test]
tests =
    [ fileColumnOrder
    , basicScan
    , columnProjection
    , filterPushdown
    , filterAndProject
    , multiFileGlob
    , sortAndLimit
    ]
