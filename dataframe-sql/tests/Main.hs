{-# LANGUAGE DataKinds #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module Main (main) where

import Control.Concurrent (forkIO, newEmptyMVar, putMVar, takeMVar, threadDelay)
import Control.Exception (Exception, SomeException, bracket, throwIO, try)
import Control.Monad (forM_, replicateM, void, when)
import qualified Data.ByteString as BS
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import qualified Data.List as L
import Data.Maybe (isNothing)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Calendar (fromGregorian)
import Data.Time.Clock (UTCTime (..), picosecondsToDiffTime, secondsToDiffTime)
import Data.Time.LocalTime (TimeOfDay (..))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word64)
import System.Directory (doesFileExist, getTemporaryDirectory, removeFile)
import System.Exit (exitFailure)
import System.FilePath ((</>))
import System.IO (hClose, openBinaryTempFile)
import System.Process (callProcess)
import Test.HUnit

import DataFrame.IO.Arrow (ArrowException (..))
import DataFrame.IO.Arrow.Internal (liveArrowAllocations)
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Types (TypedDataFrame)

import qualified DataFrame.Sql as Sql
import qualified DataFrame.Sql.ADBC as ADBC
import DataFrame.Sql.DuckDB (sql, sqlFrag, sqlUnchecked)
import qualified DataFrame.Sql.DuckDB as DuckDB
import DataFrame.Sql.Internal.DuckDB (validateSql)
import DataFrame.Sql.Internal.Interpolate (
    Pos (..),
    Segment (..),
    splitInterpolations,
 )
import DataFrame.Sql.Query (SqlFragment (..), SqlPart (..), ident, sqlLit)

type MockAdbcCols =
    '[ '("id", Int64)
     , '("name", Text)
     ]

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
                , TestLabel "GenericSqlAndADBC" adbcAndBackendTests
                , TestLabel "ADBCStreamingPolicyAndFailures" adbcDesignTests
                , TestLabel "DuckDBHardening" duckdbHardeningTests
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

-- * Generalized SqlBackend & ADBC Backend Tests

withMockAdbcDriver :: (FilePath -> IO a) -> IO a
withMockAdbcDriver action = do
    tmp <- getTemporaryDirectory
    let soPath = tmp </> "libadbc_driver_mock_driver_dfsql.so"
    eLocal <- doesFileExist "tests/cbits/mock_driver.c"
    let cbitsDir = if eLocal then "tests/cbits" else "dataframe-sql/tests/cbits"
    bracket
        ( do
            callProcess
                "cc"
                [ "-shared"
                , "-fPIC"
                , "-I" ++ cbitsDir
                , cbitsDir </> "mock_driver.c"
                , "-o"
                , soPath
                ]
            pure soPath
        )
        (\p -> doesFileExist p >>= \e -> when e (removeFile p))
        action

runGenericBackendQuery ::
    (Sql.SqlBackend conn) => conn -> Sql.SqlQuery -> IO D.DataFrame
runGenericBackendQuery = Sql.queryWith

adbcAndBackendTests :: Test
adbcAndBackendTests =
    TestList
        [ TestCase $ do
            let res =
                    splitInterpolations
                        (Pos 1 1)
                        "SELECT * FROM `bigquery-public-data.#{not_a_splice}` WHERE x = #{real}"
            case res of
                Left err -> assertFailure ("unexpected error: " ++ err)
                Right segs ->
                    assertEqual
                        "backtick identifier ignores #{...}"
                        ["real"]
                        [e | SpliceSeg _ e <- segs]
            let SqlFragment ps = sqlLit "it's ok"
            assertEqual "sqlLit escapes single quotes" ["'it''s ok'"] [t | SqlLit t <- ps]
        , TestCase $
            withMockAdbcDriver $ \soPath -> do
                let drv =
                        ADBC.Custom
                            (ADBC.driverSpec (ADBC.DriverSharedLibrary soPath) [])
                                { ADBC.driverEntrypoint = Just "AdbcDriverMockDriverInit"
                                }
                ADBC.withConnection drv $ \conn -> do
                    -- Polymorphic SqlBackend query (GoogleSQL backticks with
                    df <-
                        runGenericBackendQuery
                            conn
                            [sqlUnchecked|
                                SELECT id, name
                                FROM `bigquery-public-data.utility_us.us_cities_area`
                            |]
                    assertEqual "column names" ["id", "name"] (D.columnNames df)
                    assertRowTexts "ADBC rows" [["1", "alpha"], ["2", "beta"]] df

                    -- Schema-checked TypedDataFrame via SqlBackend
                    tdf <-
                        ADBC.queryTypedWith @MockAdbcCols
                            conn
                            [sqlUnchecked| SELECT id, name FROM mock |]
                    assertRowTexts
                        "typed ADBC rows"
                        [["1", "alpha"], ["2", "beta"]]
                        (DT.thaw tdf)

                    -- Parameter binding via 1-row Arrow batch
                    let offset = 100 :: Int64
                    dfParam <-
                        ADBC.queryWith
                            conn
                            [sqlUnchecked| SELECT id, name FROM mock WHERE offset = #{offset} |]
                    assertRowTexts
                        "parameterized ADBC query"
                        [["101", "alpha"], ["102", "beta"]]
                        dfParam

                    -- 0-row schema preservation
                    emptyDf <- ADBC.queryWith conn [sqlUnchecked| EMPTY |]
                    assertEqual "0 rows, 2 cols" (0, 2) (D.dataframeDimensions emptyDf)
                    assertEqual "column names preserved" ["id", "name"] (D.columnNames emptyDf)

                    -- Process-wide generic default connection via DataFrame.Sql
                    Sql.withDefaultConnection conn $ do
                        dfDef <- Sql.query [sqlUnchecked| SELECT id, name FROM mock |]
                        assertRowTexts "default ADBC query" [["1", "alpha"], ["2", "beta"]] dfDef

                    -- Bulk ingestion via ArrowArrayStream
                    ingested <-
                        ADBC.ingestWith conn (ADBC.tableRef "target_tbl") ADBC.IngestCreate sampleDF
                    assertEqual "ingested 4 rows" (ADBC.RowsAffected 4) ingested

                    -- Typed SqlException on FROM #{df} against ADBC
                    let df0 = sampleDF
                    spliceRes <-
                        try @Sql.SqlException $
                            ADBC.queryWith conn [sqlUnchecked| SELECT * FROM #{df0} |]
                    assertEqual
                        "typed UnsupportedTableSplice error"
                        (Left (Sql.UnsupportedTableSplice "ADBC"))
                        spliceRes

                    -- Same polymorphic function works on DuckDB too
                    DuckDB.withMemoryConnection $ \dConn -> do
                        dDf <- runGenericBackendQuery dConn [sql| SELECT 42::BIGINT AS x |]
                        assertRowTexts "polymorphic DuckDB query" [["42"]] dDf

                leaks <- liveArrowAllocations
                assertEqual "no leaked Arrow allocations after ADBC tests" (0, 0) leaks
        ]

data TestCallbackBoom = TestCallbackBoom
    deriving (Eq, Show)

instance Exception TestCallbackBoom

adbcDesignTests :: Test
adbcDesignTests =
    TestList
        [ TestCase $
            withMockAdbcDriver $ \soPath -> do
                let drv =
                        ADBC.Custom
                            (ADBC.driverSpec (ADBC.DriverSharedLibrary soPath) [])
                                { ADBC.driverEntrypoint = Just "AdbcDriverMockDriverInit"
                                }

                -- FR-03: One-shot ADBC.queryOn & DataFrame remains readable
                oneShotDf <- ADBC.queryOn drv [sqlUnchecked| SELECT id, name FROM mock |]
                assertRowTexts
                    "one-shot DataFrame readable post-close"
                    [["1", "alpha"], ["2", "beta"]]
                    oneShotDf

                ADBC.withConnection drv $ \conn -> do
                    -- FR-06: Multi-batch forQueryBatches & strict foldQueryWith
                    eagerDf <- ADBC.queryWith conn [sqlUnchecked| MULTI_BATCH |]
                    assertEqual "eager 6 rows" (6, 2) (D.dataframeDimensions eagerDf)

                    batchCountRef <- newIORef (0 :: Int)
                    ADBC.forQueryBatches conn [sqlUnchecked| MULTI_BATCH |] $ \batch -> do
                        assertEqual "2 rows per batch" (2, 2) (D.dataframeDimensions batch)
                        modifyIORef' batchCountRef (+ 1)
                    batchCount <- readIORef batchCountRef
                    assertEqual "3 batches streamed" 3 batchCount

                    totalRows <-
                        ADBC.foldQueryWith conn [sqlUnchecked| MULTI_BATCH |] (0 :: Int) $ \acc batch ->
                            pure (acc + fst (D.dataframeDimensions batch))
                    assertEqual "fold total matches eager" 6 totalRows

                    -- Empty stream returns seed without invoking step
                    emptySeed <-
                        ADBC.foldQueryWith conn [sqlUnchecked| EMPTY |] (99 :: Int) $ \_ _ ->
                            fail "step must not run on empty stream"
                    assertEqual "empty fold returns seed" 99 emptySeed

                    -- FR-07: Duplicate columns rejected BEFORE first callback
                    dupCbRef <- newIORef (0 :: Int)
                    dupRes <-
                        try @ArrowException $
                            ADBC.forQueryBatches conn [sqlUnchecked| DUP_COLS EMPTY |] $ \_ ->
                                modifyIORef' dupCbRef (+ 1)
                    assertEqual
                        "duplicate column rejected"
                        (Left (DuplicateArrowColumn "id"))
                        dupRes
                    dupCb <- readIORef dupCbRef
                    assertEqual "no callback on duplicate column" 0 dupCb

                    -- Section 8 / NF-03: Decimal128 rejected BEFORE first
                    decCbRef <- newIORef (0 :: Int)
                    decRes <-
                        try @ArrowException $
                            ADBC.forQueryBatches conn [sqlUnchecked| DECIMAL_COL EMPTY |] $ \_ ->
                                modifyIORef' decCbRef (+ 1)
                    case decRes of
                        Left (UnsupportedArrowFormat col fmt) -> do
                            assertEqual "decimal column name" "amount" col
                            assertBool "mentions decimal" ("d:38,10" `T.isInfixOf` T.pack fmt)
                        other ->
                            assertFailure
                                ("expected UnsupportedArrowFormat for decimal, got: " ++ show other)
                    decCb <- readIORef decCbRef
                    assertEqual "no callback on rejected decimal" 0 decCb

                    -- FR-07: Unsupported Arrow format rejected BEFORE first
                    badRes <- try @ArrowException (ADBC.queryWith conn [sqlUnchecked| BAD_FORMAT |])
                    assertEqual
                        "unsupported format rejected"
                        (Left (UnsupportedArrowFormat "mystery" "xyz_unsupported"))
                        badRes

                    -- Section 10 / 11: Mid-stream failure after prefix batch
                    midRef <- newIORef (0 :: Int)
                    midRes <-
                        try @ArrowException $
                            ADBC.forQueryBatches conn [sqlUnchecked| MID_STREAM_ERROR |] $ \_ ->
                                modifyIORef' midRef (+ 1)
                    case midRes of
                        Left (ArrowStreamError _ msg) ->
                            assertBool
                                ("expected mid-stream message, got: " ++ T.unpack msg)
                                ("mid-stream" `T.isInfixOf` msg)
                        other -> assertFailure ("expected ArrowStreamError, got: " ++ show other)
                    midSeen <- readIORef midRef
                    assertEqual "prefix batch observed before mid-stream failure" 1 midSeen

                    -- Section 10: Early callback exception propagates unwrapped
                    cbRes <-
                        try @TestCallbackBoom $
                            ADBC.forQueryBatches conn [sqlUnchecked| MULTI_BATCH |] $ \_ ->
                                throwIO TestCallbackBoom
                    assertEqual "user callback exception preserved" (Left TestCallbackBoom) cbRes

                    -- Section 6 / NF-06: Reentrant query on same connection
                    busyRes <-
                        try @ADBC.ConnectionStateError $
                            ADBC.forQueryBatches conn [sqlUnchecked| MULTI_BATCH |] $ \_ ->
                                void (ADBC.queryWith conn [sqlUnchecked| SELECT 1 |])
                    assertEqual
                        "reentrant query returns ConnectionBusy"
                        (Left ADBC.ConnectionBusy)
                        busyRes

                    -- NF-02: Deterministic cleanup across 100 success & failure
                    forM_ [1 :: Int .. 100] $ \i ->
                        case i `mod` 3 of
                            0 -> void (ADBC.queryWith conn [sqlUnchecked| MULTI_BATCH |])
                            1 ->
                                void
                                    (try @ArrowException (ADBC.queryWith conn [sqlUnchecked| MID_STREAM_ERROR |]))
                            _ ->
                                void
                                    (try @ArrowException (ADBC.queryWith conn [sqlUnchecked| DECIMAL_COL EMPTY |]))

                -- Section 6: Escaped connection throws ConnectionClosed
                escaped <- ADBC.withConnection drv pure
                closedRes <-
                    try @ADBC.ConnectionStateError
                        (ADBC.queryWith escaped [sqlUnchecked| SELECT 1 |])
                assertEqual
                    "escaped connection returns ConnectionClosed"
                    (Left ADBC.ConnectionClosed)
                    closedRes

                leaks <- liveArrowAllocations
                assertEqual "zero leaked Arrow allocations after 100+ cycles" (0, 0) leaks
        ]

-- * DuckDB Hardening, Safety, Streaming, File-Backed & Concurrency Tests

duckdbHardeningTests :: Test
duckdbHardeningTests =
    TestList
        [ TestCase $ do
            -- Dollar-quoted strings must not be treated as #{...} splices
            assertEqual
                "plain dollar-quoted string ignores #{x}"
                (Right [LitSeg (Pos 1 1) "SELECT $$#{x}$$"])
                (splitInterpolations (Pos 1 1) "SELECT $$#{x}$$")
            assertEqual
                "tagged dollar-quoted string ignores #{x}"
                (Right [LitSeg (Pos 1 1) "SELECT $tag$#{x}$tag$"])
                (splitInterpolations (Pos 1 1) "SELECT $tag$#{x}$tag$")
            assertEqual
                "mid-identifier $ does not start dollar-quote"
                (Right [LitSeg (Pos 1 1) "SELECT foo$bar$baz, ", SpliceSeg (Pos 1 21) "x"])
                (splitInterpolations (Pos 1 1) "SELECT foo$bar$baz, #{x}")
            assertEqual
                "E'...' escaped quote ignores #{not_a_splice}"
                (Right [LitSeg (Pos 1 1) "SELECT E'it\\'s #{not_a_splice}'"])
                (splitInterpolations (Pos 1 1) "SELECT E'it\\'s #{not_a_splice}'")
            let y = 7 :: Int64
            df <-
                DuckDB.query
                    [sql| SELECT $$#{not_a_splice}$$ AS s, #{y} AS n |]
            assertRowTexts "dollar-quoted literal preserved" [["#{not_a_splice}", "7"]] df
        , TestCase $ do
            -- File-backed open / withConnection persistence & catalog alias
            tmpDir <- getTemporaryDirectory
            (path, h) <- openBinaryTempFile tmpDir "dfsql_persist.duckdb"
            hClose h
            removeFile path
            let cleanup =
                    void (try @SomeException (removeFile path))
                        >> void (try @SomeException (removeFile (path ++ ".wal")))
            (`bracket` const cleanup) (pure ()) $ \_ -> do
                DuckDB.withConnection path $ \conn -> do
                    catDf <- DuckDB.queryWith conn [sql| SELECT current_catalog() AS c |]
                    assertEqual
                        "catalog alias derived from file stem (not _df_db)"
                        True
                        (D.getRowAsText catDf 0 /= ["_df_db"])
                    DuckDB.execWith conn [sql| CREATE TABLE items (id BIGINT, label VARCHAR) |]
                    DuckDB.execWith conn [sql| INSERT INTO items VALUES (1, 'alpha'), (2, 'beta') |]
                DuckDB.withConnection path $ \conn -> do
                    df <- DuckDB.queryWith conn [sql| SELECT id, label FROM items ORDER BY id |]
                    assertRowTexts "persisted rows across reopen" [["1", "alpha"], ["2", "beta"]] df
            -- Bad path & embedded-NUL path fail cleanly
            badRes <-
                try @Sql.SqlException
                    (DuckDB.withConnection "/nonexistent_dfsql_dir/sub/db.duckdb" (\_ -> pure ()))
            case badRes of
                Left (Sql.DuckDBBackendError _ _) -> pure ()
                other ->
                    assertFailure ("expected DuckDBBackendError on bad path, got: " ++ show other)
            nulPathRes <-
                try @Sql.SqlException
                    (DuckDB.withConnection "/tmp/bad\0path.duckdb" (\_ -> pure ()))
            case nulPathRes of
                Left (Sql.DuckDBBackendError _ msg) ->
                    assertBool
                        ("expected NUL error, got: " ++ T.unpack msg)
                        ("NUL" `T.isInfixOf` msg)
                other ->
                    assertFailure ("expected DuckDBBackendError on NUL path, got: " ++ show other)
        , TestCase $ do
            -- DuckDB.forQueryBatches & foldQueryWith: multi-batch, 0-row, early
            DuckDB.withMemoryConnection $ \conn -> do
                batchRef <- newIORef (0 :: Int)
                rowRef <- newIORef (0 :: Int)
                DuckDB.forQueryBatches conn [sql| SELECT range AS x FROM range(250000) |] $ \batch -> do
                    modifyIORef' batchRef (+ 1)
                    modifyIORef' rowRef (+ fst (D.dataframeDimensions batch))
                nBatches <- readIORef batchRef
                nRows <- readIORef rowRef
                assertBool
                    ("expected multiple batches for 250000 rows, got " ++ show nBatches)
                    (nBatches >= 2)
                assertEqual "total streamed rows" 250_000 nRows

                folded <-
                    DuckDB.foldQueryWith
                        conn
                        [sql| SELECT range AS x FROM range(250000) |]
                        (0 :: Int)
                        $ \acc batch ->
                            pure (acc + fst (D.dataframeDimensions batch))
                assertEqual "folded rows" 250_000 folded

                emptySeed <-
                    DuckDB.foldQueryWith conn [sql| SELECT 1 AS x WHERE 1 = 0 |] (77 :: Int) $ \_ _ ->
                        fail "step must not run on 0-row stream"
                assertEqual "0-row fold returns seed" 77 emptySeed

                cbRes <-
                    try @TestCallbackBoom $
                        DuckDB.forQueryBatches conn [sql| SELECT range AS x FROM range(5000) |] $ \_ ->
                            throwIO TestCallbackBoom
                assertEqual "callback exception preserved" (Left TestCallbackBoom) cbRes
            leaks <- liveArrowAllocations
            assertEqual "zero Arrow leaks after streaming & early abort" (0, 0) leaks
        , TestCase $ do
            -- Double close, post-close ConnectionClosed, reentrancy
            conn <- DuckDB.openMemory
            DuckDB.close conn
            DuckDB.close conn
            qClosed <- try @Sql.SqlException (DuckDB.queryWith conn [sql| SELECT 1 |])
            assertEqual
                "post-close queryWith throws ConnectionClosed"
                (Left Sql.ConnectionClosed)
                qClosed
            eClosed <- try @Sql.SqlException (DuckDB.execWith conn [sql| SELECT 1 |])
            assertEqual
                "post-close execWith throws ConnectionClosed"
                (Left Sql.ConnectionClosed)
                eClosed
            rClosed <- try @Sql.SqlException (DuckDB.withRawConnection conn (\_ -> pure ()))
            assertEqual
                "post-close withRawConnection throws ConnectionClosed"
                (Left Sql.ConnectionClosed)
                rClosed

            DuckDB.withMemoryConnection $ \c -> do
                busyQ <-
                    try @Sql.SqlException $
                        DuckDB.forQueryBatches c [sql| SELECT range AS x FROM range(5000) |] $ \_ ->
                            void (DuckDB.queryWith c [sql| SELECT 1 |])
                assertEqual
                    "reentrant queryWith throws ConnectionBusy"
                    (Left Sql.ConnectionBusy)
                    busyQ

                busyClose <-
                    try @Sql.SqlException $
                        DuckDB.withRawConnection c (\_ -> DuckDB.close c)
                assertEqual
                    "reentrant close throws ConnectionBusy"
                    (Left Sql.ConnectionBusy)
                    busyClose

                -- wrapConnection: closing wrapper must NOT invalidate outer raw
                raw <- DuckDB.withRawConnection c pure
                wrapped <- DuckDB.wrapConnection raw
                let df0 = sampleDF
                rWrap <- DuckDB.queryWith wrapped [sql| SELECT count(*) AS n FROM #{df0} |]
                assertRowTexts "wrapped scan works" [["4"]] rWrap
                DuckDB.close wrapped
                rOuter <- DuckDB.queryWith c [sql| SELECT count(*) AS n FROM #{df0} |]
                assertRowTexts
                    "outer connection still works after closing wrapper"
                    [["4"]]
                    rOuter
        , TestCase $ do
            -- _df_arrow_scan error paths must return DuckDBBackendError, NOT
            let df0 = sampleDF
            DuckDB.withMemoryConnection $ \conn -> do
                _ <- DuckDB.queryWith conn [sql| SELECT count(*) FROM #{df0} |]
                res999 <-
                    try @Sql.SqlException
                        (DuckDB.queryWith conn [sqlUnchecked| SELECT * FROM _df_arrow_scan(999) |])
                case res999 of
                    Left (Sql.DuckDBBackendError _ msg) ->
                        assertBool
                            ("expected slot error, got: " ++ T.unpack msg)
                            ("slot" `T.isInfixOf` T.toLower msg)
                    other ->
                        assertFailure ("expected DuckDBBackendError for slot 999, got: " ++ show other)

                resNull <-
                    try @Sql.SqlException
                        (DuckDB.queryWith conn [sqlUnchecked| SELECT * FROM _df_arrow_scan(NULL) |])
                case resNull of
                    Left (Sql.DuckDBBackendError _ _) -> pure ()
                    other ->
                        assertFailure ("expected DuckDBBackendError for NULL slot, got: " ++ show other)
        , TestCase $ do
            -- CTE multi-scan, 0-row N-column splice, and rich types round-trip
            let df0 = sampleDF
            cteRes <-
                DuckDB.query
                    [sql|
                        WITH t AS (SELECT * FROM #{df0})
                        SELECT count(*) AS n FROM t a JOIN t b ON a.id = b.id
                    |]
            assertRowTexts "CTE scanning single #{df} twice" [["4"]] cteRes

            let emptyWithSchema =
                    D.insertColumn "a" (C.fromUnboxedVector (VU.empty :: VU.Vector Int64)) $
                        D.insertColumn "b" (C.fromVector (V.empty :: V.Vector Text)) D.empty
            emptyRes <- DuckDB.query [sql| SELECT a, b FROM #{emptyWithSchema} |]
            assertEqual
                "0-row N-col splice preserves 2 cols"
                (0, 2)
                (D.dataframeDimensions emptyRes)

            let richDF =
                    L.foldl'
                        (\df (name, col) -> D.insertColumn name col df)
                        D.empty
                        [ ("m_int", C.fromVector (V.fromList [Just (10 :: Int64), Nothing]))
                        , ("flag", C.fromUnboxedVector (VU.fromList [True, False]))
                        , ("w64", C.fromUnboxedVector (VU.fromList [42 :: Word64, 99]))
                        , ("flt", C.fromUnboxedVector (VU.fromList [1.5 :: Float, 2.5]))
                        , ("blob", C.fromVector (V.fromList [BS.pack [0xde, 0xad], BS.pack [0xbe, 0xef]]))
                        ,
                            ( "d"
                            , C.fromVector (V.fromList [fromGregorian 2025 1 2, fromGregorian 2025 3 4])
                            )
                        ,
                            ( "ts"
                            , C.fromVector
                                ( V.fromList
                                    [ UTCTime (fromGregorian 2025 1 2) (secondsToDiffTime 60)
                                    , UTCTime (fromGregorian 2025 3 4) (secondsToDiffTime 120)
                                    ]
                                )
                            )
                        , ("tod", C.fromVector (V.fromList [TimeOfDay 8 30 0, TimeOfDay 14 45 30]))
                        , ("txt", C.fromVector (V.fromList ["hello" :: Text, "world"]))
                        ]
            richRes <- DuckDB.query [sql| SELECT * FROM #{richDF} |]
            assertEqual
                "richDF round-trip dimensions"
                (2, 9)
                (D.dataframeDimensions richRes)
            let expectedRichRows =
                    [
                        [ "10"
                        , "True"
                        , "42"
                        , "1.5"
                        , "\"\\222\\173\""
                        , "2025-01-02"
                        , "2025-01-02 00:01:00 UTC"
                        , "08:30:00"
                        , "hello"
                        ]
                    ,
                        [ "null"
                        , "False"
                        , "99"
                        , "2.5"
                        , "\"\\190\\239\""
                        , "2025-03-04"
                        , "2025-03-04 00:02:00 UTC"
                        , "14:45:30"
                        , "world"
                        ]
                    ]
            assertRowTexts "richDF projected values round-trip" expectedRichRows richRes

            -- Second hop: richRes contains PackedBytes produced by Arrow
            richRes2 <- DuckDB.query [sql| SELECT * FROM #{richRes} |]
            assertRowTexts
                "richRes (with PackedBytes) second round-trip"
                expectedRichRows
                richRes2

            -- DiffTime column ("tDn" Arrow Duration[ns]) round-trip check
            let diffDF =
                    D.insertColumn
                        "dur"
                        ( C.fromVector
                            ( V.fromList
                                [ picosecondsToDiffTime (2 * 1_000_000_000_000)
                                , picosecondsToDiffTime (5 * 1_000_000_000_000)
                                ]
                            )
                        )
                        D.empty
            diffRes <- try @Sql.SqlException (DuckDB.query [sql| SELECT * FROM #{diffDF} |])
            case diffRes of
                Right dfDur ->
                    assertEqual "DiffTime column dimensions" (2, 1) (D.dataframeDimensions dfDur)
                Left (Sql.DuckDBBackendError _ _) ->
                    -- DuckDB Arrow importer rejects Arrow Duration ("tDn") on
                    pure ()
                Left other ->
                    assertFailure ("unexpected SqlException for DiffTime column: " ++ show other)
        , TestCase $ do
            -- DuckDB.interrupt: cancel in-flight query & race interrupt against
            DuckDB.withMemoryConnection $ \conn -> do
                done <- newEmptyMVar
                void $ forkIO $ do
                    r <-
                        try @SomeException $
                            DuckDB.queryWith
                                conn
                                [sql| SELECT count(*) FROM range(20000000) a, range(20) b |]
                    putMVar done r
                threadDelay 15_000
                DuckDB.interrupt conn
                res <- takeMVar done
                case res of
                    Left err ->
                        assertBool
                            ("expected interrupt message, got: " ++ show err)
                            ("interrupt" `T.isInfixOf` T.toLower (T.pack (show err)))
                    Right _ ->
                        -- On very fast hardware the query might finish before
                        pure ()

            -- Race interrupt against close 50 times (must never UAF/crash)
            forM_ [1 :: Int .. 50] $ \_ -> do
                c <- DuckDB.openMemory
                mv <- newEmptyMVar
                void $ forkIO (DuckDB.interrupt c >> putMVar mv ())
                DuckDB.close c
                takeMVar mv
        , TestCase $ do
            -- Concurrent threads sharing a single DuckDB.Connection serialize
            DuckDB.withMemoryConnection $ \conn -> do
                dones <- replicateM 4 newEmptyMVar
                forM_ (zip [1 :: Int64 .. 4] dones) $ \(i, mv) ->
                    void $ forkIO $ do
                        res <- try @SomeException (DuckDB.queryWith conn [sql| SELECT #{i} * 10 AS v |])
                        putMVar mv res
                forM_ (zip [1 :: Int64 .. 4] dones) $ \(i, mv) -> do
                    r <- takeMVar mv
                    case r of
                        Left err -> assertFailure ("concurrent thread " ++ show i ++ " failed: " ++ show err)
                        Right df -> assertRowTexts ("thread " ++ show i) [[T.pack (show (i * 10))]] df
        , TestCase $ do
            -- Typed NULL, Float NaN/Infinity, TimeOfDay/DiffTime, NUL &
            let mInt = Nothing :: Maybe Int64
                mBytes = Nothing :: Maybe BS.ByteString
                fNan = (0 / 0) :: Float
                fInf = (1 / 0) :: Float
                tod = TimeOfDay 12 34 56
                dt = picosecondsToDiffTime (5 * 1_000_000_000_000) -- 5 seconds
            DuckDB.withMemoryConnection $ \conn -> do
                c1 <- DuckDB.queryWith conn [sql| SELECT COALESCE(#{mInt}, 42::BIGINT) AS v |]
                assertRowTexts "COALESCE(Nothing :: Maybe Int64, 42)" [["42"]] c1

                c2 <- DuckDB.queryWith conn [sql| SELECT (#{mInt} + 1) IS NULL AS is_null |]
                assertRowTexts "Nothing + 1 is NULL" [["True"]] c2

                -- Token-gluing regression: x=#{mInt}AND y=1 must not glue
                c3 <-
                    DuckDB.queryWith conn [sqlUnchecked| SELECT (1=#{mInt}AND TRUE) IS NULL AS ok |]
                assertRowTexts "inline NULL does not glue adjacent tokens" [["True"]] c3

                DuckDB.execWith conn [sql| CREATE TEMP TABLE blobs (id BIGINT, payload BLOB) |]
                DuckDB.execWith conn [sql| INSERT INTO blobs VALUES (1, #{mBytes}) |]
                bRes <-
                    DuckDB.queryWith conn [sql| SELECT payload IS NULL AS is_null FROM blobs |]
                assertRowTexts "INSERT Nothing :: Maybe ByteString into BLOB" [["True"]] bRes

                fltRes <-
                    DuckDB.queryWith
                        conn
                        [sql| SELECT isnan(#{fNan}) AS is_nan, isinf(#{fInf}) AS is_inf |]
                assertRowTexts "Float NaN and Infinity preserved" [["True", "True"]] fltRes

                timeRes <-
                    DuckDB.queryWith
                        conn
                        [sql| SELECT CAST(#{tod} AS VARCHAR) AS t, EXTRACT(SECOND FROM #{dt}) AS s |]
                assertRowTexts "TimeOfDay and DiffTime bound" [["12:34:56", "5"]] timeRes

                -- Runtime embedded NUL rejected
                let nulQuery = Sql.SqlQuery [SqlLit "SELECT 1\0; DROP TABLE x"]
                nulRes <- try @Sql.SqlException (DuckDB.queryWith conn nulQuery)
                case nulRes of
                    Left (Sql.DuckDBBackendError _ msg) ->
                        assertBool
                            ("expected NUL error, got: " ++ T.unpack msg)
                            ("NUL" `T.isInfixOf` msg)
                    other -> assertFailure ("expected NUL error, got: " ++ show other)

                -- Runtime multi-statement rejected
                multiRes <-
                    try @Sql.SqlException
                        (DuckDB.execWith conn [sqlUnchecked| SELECT 1; SELECT 2 |])
                case multiRes of
                    Left (Sql.DuckDBBackendError _ msg) ->
                        assertBool
                            ("expected multi-statement error, got: " ++ T.unpack msg)
                            ("multi-statement" `T.isInfixOf` msg)
                    other -> assertFailure ("expected multi-statement error, got: " ++ show other)

                -- Import policy parity: strict rejects duplicate cols &
                dupRes <-
                    try @ArrowException (DuckDB.queryWith conn [sql| SELECT 1 AS x, 2 AS x |])
                assertEqual
                    "strict DuckDB rejects duplicate columns"
                    (Left (DuplicateArrowColumn "x"))
                    dupRes

                decRes <-
                    try @ArrowException
                        (DuckDB.queryWith conn [sql| SELECT 1.25::DECIMAL(10, 2) AS amt |])
                case decRes of
                    Left (UnsupportedArrowFormat "amt" _) -> pure ()
                    other ->
                        assertFailure
                            ("expected UnsupportedArrowFormat for DECIMAL, got: " ++ show other)

                decAllowed <-
                    DuckDB.queryWithPolicy
                        DuckDB.defaultImportPolicy
                        conn
                        [sql| SELECT 1.25::DECIMAL(10, 2) AS amt |]
                assertRowTexts "defaultImportPolicy coerces DECIMAL" [["1.25"]] decAllowed
        , TestCase $ do
            -- Unified default connection interop between DataFrame.Sql and
            DuckDB.withMemoryConnection $ \conn -> do
                DuckDB.execWith conn [sql| CREATE TEMP TABLE shared_tbl (x BIGINT) |]
                DuckDB.execWith conn [sql| INSERT INTO shared_tbl VALUES (123) |]

                -- DuckDB.withDefaultConnection -> Sql.query
                r1 <-
                    DuckDB.withDefaultConnection conn (Sql.query [sql| SELECT x FROM shared_tbl |])
                assertRowTexts "DuckDB.withDefaultConnection visible to Sql.query" [["123"]] r1

                -- Sql.withDefaultConnection -> DuckDB.query
                r2 <-
                    Sql.withDefaultConnection conn (DuckDB.query [sql| SELECT x FROM shared_tbl |])
                assertRowTexts "Sql.withDefaultConnection visible to DuckDB.query" [["123"]] r2

            leaks <- liveArrowAllocations
            assertEqual "zero Arrow leaks after all DuckDB hardening tests" (0, 0) leaks
        ]
