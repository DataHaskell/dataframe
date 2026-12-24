{-# LANGUAGE DataKinds #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module Main (main) where

import Control.Exception (SomeException, bracket, try)
import Control.Monad (void, when)
import qualified Data.ByteString as BS
import Data.Int (Int64)
import qualified Data.List as L
import Data.Maybe (isNothing)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Calendar (fromGregorian)
import Data.Time.Clock (UTCTime (..), secondsToDiffTime)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word64)
import System.Directory (getTemporaryDirectory, removeFile)
import System.Exit (exitFailure)
import System.IO (hClose, openBinaryTempFile)
import Test.HUnit

import DataFrame.IO.Arrow.Internal (liveArrowAllocations)
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Sql.DuckDB (sql, sqlFrag, sqlUnchecked)
import qualified DataFrame.Sql.DuckDB as DuckDB
import DataFrame.Sql.Internal.DuckDB (validateSql)
import DataFrame.Sql.Internal.Interpolate (
    Pos (..),
    Segment (..),
    splitInterpolations,
 )
import DataFrame.Sql.Query (SqlFragment (..), SqlPart (..), ident)

type SummaryCols =
    '[ '("variety", Text)
     , '("n", Int64)
     ]

type WrongCols =
    '[ '("variety", Int64)
     ]

main :: IO ()
main = do
    counts <-
        runTestTT $
            TestList
                [ TestLabel "Interpolate" interpolateTests
                , TestLabel "Validate" validateTests
                , TestLabel "QueryShowEq" queryShowEqTests
                , TestLabel "InjectionAndIdent" injectionTests
                , TestLabel "DuckDBScalar" scalarQueryTests
                , TestLabel "DuckDBZeroRow" zeroRowTests
                , TestLabel "DuckDBFragments" fragmentTests
                , TestLabel "DuckDBConnection" connectionTests
                , TestLabel "DuckDBDataFrameSplice" dataFrameSpliceTests
                , TestLabel "DuckDBTyped" typedTests
                ]
    when (errors counts + failures counts > 0) exitFailure

-- * Test Helpers

withTempParquet :: (FilePath -> IO a) -> IO a
withTempParquet action = do
    tmpDir <- getTemporaryDirectory
    bracket
        ( do
            (path, h) <- openBinaryTempFile tmpDir "dataframe-sql-test.parquet"
            hClose h
            let pathTxt = T.pack path
            DuckDB.exec
                [sql|
                    COPY (
                        SELECT * FROM (VALUES
                            (5.1::DOUBLE, 3.5::DOUBLE, 1.4::DOUBLE, 'Setosa'),
                            (4.9::DOUBLE, 3.0::DOUBLE, 1.4::DOUBLE, 'Setosa'),
                            (6.3::DOUBLE, 3.3::DOUBLE, 6.0::DOUBLE, 'Virginica'),
                            (5.8::DOUBLE, 2.7::DOUBLE, 5.1::DOUBLE, 'Virginica'),
                            (7.0::DOUBLE, 3.2::DOUBLE, 4.7::DOUBLE, 'Versicolor')
                        ) AS t("sepal.length", "sepal.width", "petal.length", variety)
                    ) TO #{pathTxt} (FORMAT PARQUET)
                |]
            pure path
        )
        (void . try @SomeException . removeFile)
        action

assertRowTexts :: String -> [[Text]] -> D.DataFrame -> Assertion
assertRowTexts label expected df = do
    let (nRows, _) = D.dataframeDimensions df
        actual = [D.getRowAsText df i | i <- [0 .. nRows - 1]]
    assertEqual label expected actual

-- * Interpolation Parser Tests

interpolateTests :: Test
interpolateTests =
    TestList
        [ TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT * FROM t WHERE x > #{minX} AND y = #{maxY}"
            assertEqual
                "basic splices"
                ( Right
                    [ LitSeg (Pos 1 1) "SELECT * FROM t WHERE x > "
                    , SpliceSeg (Pos 1 27) "minX"
                    , LitSeg (Pos 1 34) " AND y = "
                    , SpliceSeg (Pos 1 43) "maxY"
                    ]
                )
                res
        , TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT #{let a = {1} in a} FROM t"
            assertEqual
                "nested braces in splice"
                ( Right
                    [ LitSeg (Pos 1 1) "SELECT "
                    , SpliceSeg (Pos 1 8) "let a = {1} in a"
                    , LitSeg (Pos 1 27) " FROM t"
                    ]
                )
                res
        , TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT #{\"a}b\"} FROM t"
            assertEqual
                "string literal with closing brace inside splice"
                ( Right
                    [ LitSeg (Pos 1 1) "SELECT "
                    , SpliceSeg (Pos 1 8) "\"a}b\""
                    , LitSeg (Pos 1 16) " FROM t"
                    ]
                )
                res
        , TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT #{f' '}'} FROM t"
            assertEqual
                "primed identifier followed by char literal with closing brace"
                ( Right
                    [ LitSeg (Pos 1 1) "SELECT "
                    , SpliceSeg (Pos 1 8) "f' '}'"
                    , LitSeg (Pos 1 17) " FROM t"
                    ]
                )
                res
        , TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT '\\#{lit}' || \\#{raw}"
            assertEqual
                "escaped \\#{ and single-quoted SQL string"
                (Right [LitSeg (Pos 1 1) "SELECT '\\#{lit}' || #{raw}"])
                res
        , TestCase $ do
            let src =
                    unlines
                        [ "SELECT '#{not_a_splice}', 'it''s #{still_not}'"
                        , "-- #{comment_splice}"
                        , "/* outer /* #{nested_comment} */ still comment */"
                        , "FROM \"#{quoted_ident}\" WHERE x = #{realSplice}"
                        ]
            case splitInterpolations (Pos 1 1) src of
                Left err -> assertFailure ("unexpected error: " ++ err)
                Right segs -> do
                    let splices = [e | SpliceSeg _ e <- segs]
                    assertEqual "only real splice extracted" ["realSplice"] splices
        , TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 5 1)
                        "SELECT\n#{unclosed\nline3\nline4"
            case res of
                Left err ->
                    assertBool
                        ("expected opening line 6, got: " ++ err)
                        ("line 6, col 1" `T.isInfixOf` T.pack err)
                Right _ -> assertFailure "expected Left for unclosed splice"
        ]

-- * Compile-Time SQL Validator Tests

validateTests :: Test
validateTests =
    TestList
        [ TestCase $ do
            r <-
                validateSql
                    "SELECT * FROM __df_splice_0__ WHERE x > __df_splice_1__ QUALIFY row_number() OVER () = 1"
            assertEqual "valid DuckDB SQL with QUALIFY" (Right ()) r
        , TestCase $ do
            r <- validateSql "SELECT 1;"
            assertEqual "single statement with trailing semicolon" (Right ()) r
        , TestCase $ do
            r <- validateSql "SELECT 'caf\233' AS drink, '\955' AS lam"
            assertEqual "UTF-8 Unicode SQL validates cleanly" (Right ()) r
        , TestCase $ do
            r <- validateSql "SELEC * FORM broken"
            case r of
                Left msg ->
                    assertBool
                        ("expected non-empty error, got: " ++ T.unpack msg)
                        (not (T.null msg))
                Right () -> assertFailure "expected syntax error for invalid SQL"
        , TestCase $ do
            r <- validateSql "CREATE TABLE t (x INT); INSERT INTO t VALUES (1)"
            case r of
                Left msg ->
                    assertBool
                        ("expected multi-statement error, got: " ++ T.unpack msg)
                        ("multiple SQL statements" `T.isInfixOf` msg)
                Right () ->
                    assertFailure "expected error for multiple SQL statements"
        , TestCase $ do
            r <- validateSql "SELECT 1\0; DROP TABLE x"
            case r of
                Left msg ->
                    assertBool
                        ("expected NUL error, got: " ++ T.unpack msg)
                        ("NUL" `T.isInfixOf` msg)
                Right () -> assertFailure "expected error for embedded NUL"
        ]

-- * Show, Eq, and Caller LANGUAGE Extension Tests

queryShowEqTests :: Test
queryShowEqTests =
    TestList
        [ TestCase $ do
            let q1 = [sql| SELECT #{1_000_000 :: Int} AS n |]
                q2 = [sql| SELECT #{id @Int 1_000_000} AS n |]
            assertEqual "SqlQuery Eq matches" q1 q2
            assertBool "SqlQuery Show is non-empty" (not (null (show q1)))
            df <- DuckDB.query q1
            assertRowTexts "NumericUnderscores + TypeApplications" [["1000000"]] df
        , TestCase $ do
            -- Char literal '"' must not confuse string scanning for "1_000"
            let q = [sql| SELECT #{const ("1_000" :: Text) '"'} AS s |]
            df <- DuckDB.query q
            assertRowTexts "string after char '\"' keeps underscores" [["1_000"]] df
        ]

-- * SQL Injection & Identifier Escaping Tests

injectionTests :: Test
injectionTests =
    TestList
        [ TestCase $ do
            let malicious = "Setosa'; DROP TABLE flowers; --" :: Text
            df <-
                DuckDB.withConnection ":memory:" $ \conn -> do
                    DuckDB.execWith
                        conn
                        [sql| CREATE TEMP TABLE flowers (name VARCHAR) |]
                    DuckDB.execWith
                        conn
                        [sql| INSERT INTO flowers VALUES ('Setosa'), ('Virginica') |]
                    emptyRes <-
                        DuckDB.queryWith
                            conn
                            [sql| SELECT * FROM flowers WHERE name = #{malicious} |]
                    assertEqual "0 matching rows, 1 col" (0, 1) (D.dataframeDimensions emptyRes)
                    DuckDB.queryWith conn [sql| SELECT count(*) AS n FROM flowers |]
            assertRowTexts "table still has 2 rows" [["2"]] df
        , TestCase $ do
            let SqlFragment ps = ident "weird\"col"
            assertEqual
                "ident escapes embedded double quotes"
                ["\"weird\"\"col\""]
                [t | SqlLit t <- ps]
        ]

-- * Scalar Parameter Query Tests (Exact Value Assertions)

scalarQueryTests :: Test
scalarQueryTests =
    TestList
        [ TestCase $
            withTempParquet $ \pqPath -> do
                let minWidth = 3.1 :: Double
                    pqTxt = T.pack pqPath
                df <-
                    DuckDB.query
                        [sql|
                            SELECT variety, "sepal.width"
                            FROM read_parquet(#{pqTxt})
                            WHERE "sepal.width" > #{minWidth}
                            ORDER BY "sepal.width" DESC
                        |]
                assertEqual "column names" ["variety", "sepal.width"] (D.columnNames df)
                assertRowTexts
                    "filtered parquet rows"
                    [ ["Setosa", "3.5"]
                    , ["Virginica", "3.3"]
                    , ["Versicolor", "3.2"]
                    ]
                    df
        , TestCase $ do
            let iVal = 42 :: Int
                w64Val = (maxBound :: Word64) - 5
                wVal = fromIntegral w64Val :: Word
                bVal = True
                tVal = "caf\233" :: Text
                mJust = Just (3.25 :: Double)
                mNothing = Nothing :: Maybe Double
                dVal = fromGregorian 2026 12 22
                uVal = UTCTime dVal (secondsToDiffTime 3600)
                bsVal = BS.pack [1, 2, 3]
            df <-
                DuckDB.query
                    [sql|
                        SELECT #{iVal}     AS i,
                               #{w64Val}   AS w64,
                               #{wVal}     AS w,
                               #{bVal}     AS b,
                               #{tVal}     AS t,
                               #{mJust}    AS mj,
                               #{mNothing} AS mn,
                               #{dVal}     AS d,
                               #{uVal}     AS u,
                               #{bsVal}    AS bs
                    |]
            assertEqual "1 row, 10 cols" (1, 10) (D.dataframeDimensions df)
            assertRowTexts
                "exact scalar values including Word64 >= 2^63 and NULL"
                [
                    [ "42"
                    , T.pack (show w64Val)
                    , T.pack (show wVal)
                    , "True"
                    , "caf\233"
                    , "3.25"
                    , "null"
                    , "2026-12-22"
                    , "2026-12-22 01:00:00 UTC"
                    , T.pack (show bsVal)
                    ]
                ]
                df
        ]

-- * Zero-Row Query Schema Preservation Tests

zeroRowTests :: Test
zeroRowTests =
    TestList
        [ TestCase $ do
            let df0 = sampleDF
            emptyRes <-
                DuckDB.query
                    [sql|
                        SELECT variety, count(*) AS n
                        FROM #{df0}
                        WHERE FALSE
                        GROUP BY variety
                    |]
            assertEqual "0 rows, 2 cols preserved" (0, 2) (D.dataframeDimensions emptyRes)
            assertEqual "column names preserved" ["variety", "n"] (D.columnNames emptyRes)

            tdf <-
                DuckDB.queryTyped @SummaryCols
                    [sql|
                        SELECT variety, count(*) AS n
                        FROM #{df0}
                        WHERE FALSE
                        GROUP BY variety
                    |]
            assertEqual
                "0-row TypedDataFrame succeeds"
                (0, 2)
                (D.dataframeDimensions (DT.thaw tdf))
        ]

-- * Composable Fragment Tests

filterByVariety :: Maybe Text -> SqlFragment
filterByVariety Nothing = [sqlFrag| TRUE |]
filterByVariety (Just v) = [sqlFrag| variety = #{v} |]

fragmentTests :: Test
fragmentTests =
    TestList
        [ TestCase $
            withTempParquet $ \pqPath -> do
                let col = ident "petal.length"
                    flt = filterByVariety (Just "Setosa")
                    pqTxt = T.pack pqPath
                df <-
                    DuckDB.query
                        [sql|
                            SELECT variety, avg(#{col}) AS avg_len, count(*) AS n
                            FROM read_parquet(#{pqTxt})
                            WHERE #{flt}
                            GROUP BY variety
                        |]
                assertRowTexts "Setosa aggregation" [["Setosa", "1.4", "2"]] df
        , TestCase $
            withTempParquet $ \pqPath -> do
                let tailClause = [sqlFrag| ORDER BY variety DESC LIMIT 2 |]
                    pqTxt = T.pack pqPath
                df <-
                    DuckDB.query
                        [sqlUnchecked|
                            SELECT DISTINCT variety
                            FROM read_parquet(#{pqTxt})
                            #{tailClause}
                        |]
                assertRowTexts "sqlUnchecked tail" [["Virginica"], ["Versicolor"]] df
        ]

-- * Explicit Connection, Session Default, and Transaction Tests

connectionTests :: Test
connectionTests =
    TestList
        [ TestCase $ do
            df <-
                DuckDB.withConnection ":memory:" $ \conn -> do
                    DuckDB.execWith conn [sql| CREATE TEMP TABLE nums (k VARCHAR, v BIGINT) |]
                    let k1 = "a" :: Text
                        v1 = 10 :: Int64
                        k2 = "b" :: Text
                        v2 = 20 :: Int64
                    DuckDB.execWith
                        conn
                        [sql| INSERT INTO nums VALUES (#{k1}, #{v1}), (#{k2}, #{v2}) |]
                    DuckDB.queryWith
                        conn
                        [sql| SELECT CAST(sum(v) AS BIGINT) AS total FROM nums |]
            assertRowTexts "sum is 30" [["30"]] df
        , TestCase $ do
            DuckDB.withConnection ":memory:" $ \conn -> do
                _ <-
                    try @SomeException $
                        DuckDB.withDefaultConnection conn $ do
                            DuckDB.exec [sql| CREATE TEMP TABLE session_tbl (x BIGINT) |]
                            DuckDB.exec [sql| INSERT INTO session_tbl VALUES (100), (200) |]
                            df <-
                                DuckDB.query
                                    [sql| SELECT CAST(sum(x) AS BIGINT) AS s FROM session_tbl |]
                            assertRowTexts "session table persisted" [["300"]] df
                            fail "intentional boom"
                mAfter <- DuckDB.getDefaultConnection
                assertBool
                    "default connection restored to Nothing"
                    (isNothing mAfter)
        , TestCase $ do
            -- Failing query in a transaction must not mask the original error
            let df0 = sampleDF
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith conn [sql| BEGIN TRANSACTION |]
                res <-
                    try @SomeException $
                        DuckDB.queryWith
                            conn
                            [sql| SELECT nonexistent_col FROM #{df0} |]
                DuckDB.execWith conn [sql| ROLLBACK |]
                case res of
                    Right _ -> assertFailure "expected nonexistent_col binder error"
                    Left err ->
                        assertBool
                            ("expected original column error, got: " ++ show err)
                            ("nonexistent_col" `T.isInfixOf` T.pack (show err))
        ]

-- * In-Memory DataFrame Splice Tests (FROM #{df})

sampleDF :: D.DataFrame
sampleDF =
    L.foldl'
        (\df (name, col) -> D.insertColumn name col df)
        D.empty
        [ ("id", C.fromUnboxedVector (VU.fromList [1 :: Int64, 2, 3, 4]))
        ,
            ( "variety"
            , C.fromVector
                (V.fromList ["Setosa" :: Text, "Setosa", "Virginica", "Versicolor"])
            )
        , ("score", C.fromUnboxedVector (VU.fromList [1.5 :: Double, 2.5, 3.5, 4.5]))
        ]

dataFrameSpliceTests :: Test
dataFrameSpliceTests =
    TestList
        [ TestCase $ do
            let df0 = sampleDF
                minScore = 2.0 :: Double
            res <-
                DuckDB.query
                    [sql|
                        SELECT variety, count(*) AS n
                        FROM #{df0}
                        WHERE score >= #{minScore}
                        GROUP BY variety
                        ORDER BY variety
                    |]
            assertRowTexts
                "filtered aggregation over FROM #{df}"
                [["Setosa", "1"], ["Versicolor", "1"], ["Virginica", "1"]]
                res
        , TestCase $ do
            -- Self-join, LIMIT, and repeated queries on the same connection
            let df0 = sampleDF
            DuckDB.withConnection ":memory:" $ \conn -> do
                r1 <-
                    DuckDB.queryWith
                        conn
                        [sql|
                            SELECT a.id, b.score
                            FROM #{df0} a
                            JOIN #{df0} b ON a.id = b.id
                            ORDER BY a.id
                            LIMIT 2
                        |]
                assertRowTexts "self-join with LIMIT 2" [["1", "1.5"], ["2", "2.5"]] r1

                r2 <- DuckDB.queryWith conn [sql| SELECT count(*) AS n FROM #{df0} |]
                assertRowTexts "second query on same connection" [["4"]] r2
            leaks <- liveArrowAllocations
            assertEqual "no leaked Arrow allocations" (0, 0) leaks
        , TestCase $ do
            -- Multi-chunk scan (> 2048 rows)
            let n = 5000 :: Int
                bigDF =
                    D.insertColumn
                        "x"
                        (C.fromUnboxedVector (VU.generate n (\i -> fromIntegral (i + 1) :: Int64)))
                        D.empty
            res <-
                DuckDB.query
                    [sql|
                        SELECT count(*) AS cnt, CAST(sum(x) AS BIGINT) AS total
                        FROM #{bigDF}
                    |]
            assertRowTexts "5000-row multi-chunk scan" [["5000", "12502500"]] res
            leaks <- liveArrowAllocations
            assertEqual "no leaked Arrow allocations after multi-chunk scan" (0, 0) leaks
        , TestCase $ do
            -- 0-column DataFrame.empty gives a clear error
            let emptyDF = D.empty
            res <- try @SomeException (DuckDB.query [sql| SELECT * FROM #{emptyDF} |])
            case res of
                Right _ -> assertFailure "expected error for 0-column DataFrame"
                Left err ->
                    assertBool
                        ("expected 0-column message, got: " ++ show err)
                        ("0-column" `T.isInfixOf` T.pack (show err))
        ]

-- * TypedDataFrame Tests (queryTyped / tryQueryTyped / FROM #{tdf})

typedTests :: Test
typedTests =
    TestList
        [ TestCase $ do
            let df0 = sampleDF
            tdf <-
                DuckDB.queryTyped @SummaryCols
                    [sql|
                        SELECT variety, count(*) AS n
                        FROM #{df0}
                        GROUP BY variety
                        ORDER BY variety
                    |]
            assertRowTexts
                "typed summary"
                [["Setosa", "2"], ["Versicolor", "1"], ["Virginica", "1"]]
                (DT.thaw tdf)

            back <-
                DuckDB.query
                    [sql|
                        SELECT CAST(sum(n) AS BIGINT) AS total_n FROM #{tdf}
                    |]
            assertRowTexts "sum over TypedDataFrame" [["4"]] back
        , TestCase $ do
            let df0 = sampleDF
            res <-
                DuckDB.tryQueryTyped @WrongCols
                    [sql|
                        SELECT variety FROM #{df0}
                    |]
            case res of
                Left err ->
                    assertBool
                        ("expected type mismatch, got: " ++ T.unpack err)
                        ("Type mismatch" `T.isInfixOf` err)
                Right (_ :: TypedDataFrame WrongCols) ->
                    assertFailure "expected schema mismatch Left"
        , TestCase $ do
            let df0 = sampleDF
            res <-
                try @SomeException $
                    DuckDB.queryTyped @WrongCols
                        [sql|
                            SELECT variety FROM #{df0}
                        |]
            case res of
                Left _ -> pure ()
                Right _ -> assertFailure "expected queryTyped to throw on schema mismatch"
        ]
