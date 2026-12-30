{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module PushdownTests (pushdownTests) where

import Control.Exception (SomeException, try)
import Control.Monad (forM_)
import Data.Int (Int64)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Calendar (Day, fromGregorian)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Test.HUnit

import qualified DataFrame.Functions as F
import qualified DataFrame.IR.ExprJson as ExprJson
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import qualified DataFrame.Lazy as Lz
import DataFrame.Lazy.Internal.DataFrame (LazyDataFrame (..))
import DataFrame.Lazy.Internal.LogicalPlan (
    BackendKey (..),
    FrameBound (..),
    SqlTableRef (..),
    WindowFrame (..),
    WindowFunc (..),
    WindowSpec (..),
    fromSomeBackend,
    sqlTableRef,
 )
import DataFrame.Operations.Permutation (SortOrder (..))
import DataFrame.Schema (Schema (..), schemaType)
import qualified DataFrame.Typed.Expr as TE
import qualified DataFrame.Typed.Freeze as DT
import qualified DataFrame.Typed.Lazy as TLz

import DataFrame.Sql (
    DialectId (..),
    MaterializeMode (..),
    MaterializeResult (..),
    Placement (..),
    PushdownPolicy (..),
    QueryComment (..),
    SinkOptions (..),
    UnpushableReason (..),
    annotatePlacement,
    compilePlan,
    countCutEdges,
    cutReason,
    defaultHybridConfig,
    defaultSinkOptions,
    dialectQuoteIdent,
    emptyRegistry,
    executeHybrid,
    executeHybridTyped,
    executeHybridWith,
    explainHybrid,
    hcPolicy,
    heCutEdges,
    hePlacement,
    heRemoteQuery,
    materialize,
    materializePlan,
    materializeRequest,
    placementOf,
    registerBackend,
    registerDialect,
    remoteOn,
    renderCreateStageSql,
    renderInlineParam,
    renderMaterializeSql,
    renderQueryComment,
    renderSqlPreview,
    runSql,
    stageTableRef,
    table,
    tableTyped,
    toSql,
    toSqlText,
    toSqlTextTyped,
    toSqlTyped,
    windowReplace,
 )
import qualified DataFrame.Sql.DuckDB as DuckDB
import DataFrame.Sql.Query (SqlParam (..), SqlPart (..), SqlQuery (..))
import DataFrame.Sql.Quote (sql)

pushdownTests :: Test
pushdownTests =
    TestList
        [ TestLabel "NativeKernelsFR13" nativeKernelTests
        , TestLabel "LocalWindowUnnestSetOpFR12" localWindowUnnestSetOpTests
        , TestLabel "DialectCompilerFR14NFR13NFR14" dialectCompilerTests
        , TestLabel "BoundarySplitterFR15" boundarySplitterTests
        , TestLabel "LiveHybridDuckDBExecution" liveHybridDuckDBTests
        , TestLabel "WarehouseSinksFR16NFR11" warehouseSinkTests
        , TestLabel "ReviewP0P1P2Regressions" reviewRegressionTests
        , TestLabel "DeepAuditP0P1P2Regressions" deepAuditRegressionTests
        , TestLabel "AllElevenDialectsMatrix" allElevenDialectsTests
        ]

assertRowTexts :: String -> [[Text]] -> D.DataFrame -> Assertion
assertRowTexts label expected df = do
    let (nRows, _) = D.dataframeDimensions df
        actual = [D.getRowAsText df i | i <- [0 .. nRows - 1]]
    assertEqual label expected actual

-- * FR-1.3: Native Vector Kernels

nativeKernelTests :: Test
nativeKernelTests =
    TestList
        [ TestCase $ do
            let df =
                    D.insertColumn
                        "s"
                        (C.fromVector (V.fromList ["" :: Text, "abc"]))
                        D.empty
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.derive "m" (F.md5Hex (F.col @Text "s"))
                        Lz.|> Lz.derive "h" (F.sha256Hex (F.col @Text "s"))
            res <- Lz.run ldf
            assertRowTexts
                "MD5 and SHA-256 RFC/FIPS vectors"
                [
                    [ ""
                    , "d41d8cd98f00b204e9800998ecf8427e"
                    , "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                    ]
                ,
                    [ "abc"
                    , "900150983cd24fb0d6963f7d28e17f72"
                    , "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
                    ]
                ]
                res
        , TestCase $ do
            let df =
                    D.insertColumn
                        "u"
                        (C.fromVector (V.fromList ["hello%20world%21%2F%C3%A9" :: Text]))
                        D.empty
                ldf = Lz.fromDataFrame df Lz.|> Lz.derive "dec" (F.urlDecode (F.col @Text "u"))
            res <- Lz.run ldf
            assertRowTexts
                "urlDecode decodes UTF-8 percent sequences"
                [["hello%20world%21%2F%C3%A9", "hello world!/\233"]]
                res
        , TestCase $ do
            let payload1 =
                    "{\"user\":{\"name\":\"alice\"},\"n\":42,\"items\":[{\"id\":\"x\"},{\"id\":\"y\"}]}" ::
                        Text
                payload2 = "{\"user\":{\"name\":null},\"n\":7,\"items\":[]}" :: Text
                df =
                    D.insertColumn
                        "j"
                        (C.fromVector (V.fromList [payload1, payload2]))
                        D.empty
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.derive "uname" (F.jsonExtractText "$.user.name" (F.col @Text "j"))
                        Lz.|> Lz.derive "item1" (F.jsonExtractText "$.items[1].id" (F.col @Text "j"))
                        Lz.|> Lz.derive "num" (F.jsonExtractTyped @Int "$.n" (F.col @Text "j"))
                        Lz.|> Lz.select ["uname", "item1", "num"]
            res <- Lz.run ldf
            assertRowTexts
                "jsonExtractText and jsonExtractTyped"
                [ ["alice", "y", "42"]
                , ["null", "null", "7"]
                ]
                res
        , TestCase $ do
            let df =
                    D.insertColumn
                        "s"
                        (C.fromVector (V.fromList ["order-123-us" :: Text, "nomatch"]))
                        D.empty
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.derive "num" (F.regexCapture "order-([0-9]+)-([a-z]+)" 1 (F.col @Text "s"))
                        Lz.|> Lz.derive "reg" (F.regexCapture "order-([0-9]+)-([a-z]+)" 2 (F.col @Text "s"))
                        Lz.|> Lz.select ["num", "reg"]
            res <- Lz.run ldf
            assertRowTexts
                "regexCapture groups 1 and 2"
                [ ["123", "us"]
                , ["null", "null"]
                ]
                res
        , TestCase $ do
            let df =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [ ("g", C.fromVector (V.fromList ["a" :: Text, "a", "a", "b"]))
                        , ("v", C.fromUnboxedVector (VU.fromList [2 :: Int, 1, 2, 5]))
                        ]
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.groupBy ["g"]
                        Lz.|> Lz.aggregate [("vals", E.SomeExpr (F.arrayAggDistinct (F.col @Int "v")))]
                        Lz.|> Lz.sortBy [Asc (F.col @Text "g")]
            res <- Lz.run ldf
            assertRowTexts
                "arrayAggDistinct deduplicates per group"
                [["a", "[1,2]"], ["b", "[5]"]]
                res
        ]

-- * FR-1.2: Local Window, Qualify, Unnest, SetOp Execution

localWindowUnnestSetOpTests :: Test
localWindowUnnestSetOpTests =
    TestList
        [ TestCase $ do
            let df =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [
                            ( "dept"
                            , C.fromVector (V.fromList ["eng" :: Text, "eng", "eng", "sales", "sales"])
                            )
                        , ("sal", C.fromUnboxedVector (VU.fromList [100 :: Int, 200, 200, 50, 150]))
                        ]
                spec =
                    WindowSpec
                        { wsPartitionBy = ["dept"]
                        , wsOrderBy = [Desc (F.col @Int "sal")]
                        , wsFrame = Nothing
                        }
                runningSpec =
                    WindowSpec
                        { wsPartitionBy = ["dept"]
                        , wsOrderBy = [Asc (F.col @Int "sal")]
                        , wsFrame = Just (RowsFrame UnboundedPreceding CurrentRow)
                        }
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.window "rn" WRowNumber spec
                        Lz.|> Lz.window "rk" WRank spec
                        Lz.|> Lz.window "drk" WDenseRank spec
                        Lz.|> Lz.window "prev_sal" (WLag 1 (E.SomeExpr (F.col @Int "sal")) Nothing) spec
                        Lz.|> Lz.window "run_sum" (WAgg (E.SomeExpr (F.sum (F.col @Int "sal")))) runningSpec
                        Lz.|> Lz.qualify (F.col @Int "rn" F..<=. F.lit 2)
                        Lz.|> Lz.sortBy [Asc (F.col @Text "dept"), Asc (F.col @Int "rn")]
            res <- Lz.run ldf
            assertEqual "qualify keeps top 2 per dept" 4 (fst (D.dataframeDimensions res))
            assertRowTexts
                "window functions + qualify"
                [ ["eng", "200", "1", "1", "1", "null", "300"]
                , ["eng", "200", "2", "1", "1", "200", "500"]
                , ["sales", "150", "1", "1", "1", "null", "200"]
                , ["sales", "50", "2", "2", "2", "150", "50"]
                ]
                res
        , TestCase $ do
            let df =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [ ("id", C.fromUnboxedVector (VU.fromList [1 :: Int, 2]))
                        , ("tags", C.fromVector (V.fromList [["a" :: Text, "b"], ["c"]]))
                        ]
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.unnestAs "tag" (F.col @[Text] "tags")
                        Lz.|> Lz.select ["id", "tag"]
            res <- Lz.run ldf
            assertRowTexts
                "unnestAs explodes list column into rows"
                [["1", "a"], ["1", "b"], ["2", "c"]]
                res
        , TestCase $ do
            let df1 = D.insertColumn "x" (C.fromUnboxedVector (VU.fromList [1 :: Int, 2])) D.empty
                df2 = D.insertColumn "x" (C.fromUnboxedVector (VU.fromList [2 :: Int, 3])) D.empty
            uAll <-
                Lz.run
                    ( (Lz.fromDataFrame df1 <> Lz.fromDataFrame df2)
                        Lz.|> Lz.sortBy [Asc (F.col @Int "x")]
                    )
            uDist <-
                Lz.run
                    ( Lz.union (Lz.fromDataFrame df1) (Lz.fromDataFrame df2)
                        Lz.|> Lz.sortBy [Asc (F.col @Int "x")]
                    )
            inter <- Lz.run (Lz.intersect (Lz.fromDataFrame df1) (Lz.fromDataFrame df2))
            exc <- Lz.run (Lz.difference (Lz.fromDataFrame df1) (Lz.fromDataFrame df2))
            assertRowTexts "(<>)" [["1"], ["2"], ["2"], ["3"]] uAll
            assertRowTexts "union" [["1"], ["2"], ["3"]] uDist
            assertRowTexts "intersect" [["2"]] inter
            assertRowTexts "difference" [["1"]] exc
        ]

-- * FR-1.4, NFR-1.3, NFR-1.4: Multi-Dialect SQL Compiler

-- | Consumer-defined strongly-typed backend ADT (Option 1: @dataframe-lazy@
data TestBackend
    = SfProd
    | PgProd
    | BqProd
    | DuckWh
    | WarehouseA
    | WarehouseB
    deriving (Eq, Ord, Show)

instance BackendKey TestBackend

sampleSchema :: Schema
sampleSchema =
    Schema $
        M.fromList
            [ ("id", schemaType @Int64)
            , ("dept", schemaType @Text)
            , ("sal", schemaType @Double)
            , ("payload", schemaType @Text)
            ]

scanTableWithSchema ::
    (BackendKey b) => b -> SqlTableRef -> Schema -> Lz.LazyDataFrame
scanTableWithSchema b ref s = Lz.withScanSchema s (Lz.scanTable b ref)

dialectCompilerTests :: Test
dialectCompilerTests =
    TestList
        [ TestCase $ do
            -- NFR-1.3: Deterministic SQL Generation across repeated.
            let p =
                    plan $
                        Lz.scanTable SfProd (SqlTableRef (Just "ANALYTICS") (Just "PUBLIC") "ORDERS")
                            Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 100.0)
                            Lz.|> Lz.derive "h" (F.sha256Hex (F.col @Text "dept"))
                            Lz.|> Lz.window
                                "rn"
                                WRowNumber
                                (WindowSpec ["dept"] [Desc (F.col @Double "sal")] Nothing)
                            Lz.|> Lz.qualify (F.col @Int "rn" F..==. F.lit 1)
                r1 = compilePlan DialectSnowflake p
                r2 = compilePlan DialectSnowflake p
            assertEqual "deterministic compilation produces identical SqlQuery" r1 r2
            case r1 of
                Left err -> assertFailure ("expected Right, got: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool "contains canonical cte_0" ("\"cte_0\"" `T.isInfixOf` txt)
                    assertBool "contains Snowflake SHA2" ("SHA2(" `T.isInfixOf` txt)
                    assertBool "contains Snowflake QUALIFY" ("QUALIFY " `T.isInfixOf` txt)
                    assertBool
                        "contains qualified table"
                        ("\"ANALYTICS\".\"PUBLIC\".\"ORDERS\"" `T.isInfixOf` txt)
        , TestCase $ do
            -- Dialect-specific syntax across Snowflake, BigQuery, Postgres.
            let unnestPlan =
                    plan $
                        Lz.scanTable WarehouseA (sqlTableRef "events")
                            Lz.|> Lz.derive "uname" (F.jsonExtractText "$.user.name" (F.col @Text "payload"))
                            Lz.|> Lz.derive "sig" (F.md5Hex (F.col @Text "dept"))
                            Lz.|> Lz.unnestAs "tok" (F.splitOn "," (F.col @Text "dept"))
                            Lz.|> Lz.window
                                "rn"
                                WRowNumber
                                (WindowSpec ["id"] [Asc (F.col @Double "sal")] Nothing)
                            Lz.|> Lz.qualify (F.col @Int "rn" F..==. F.lit 1)
            forM_
                [
                    ( DialectSnowflake
                    , ["LATERAL FLATTEN(INPUT =>", "JSON_EXTRACT_PATH_TEXT(", "MD5(", "QUALIFY "]
                    )
                ,
                    ( DialectBigQuery
                    , ["`events`", "UNNEST(", "JSON_VALUE(", "TO_HEX(MD5(", "QUALIFY "]
                    )
                ,
                    ( DialectPostgres
                    , ["CROSS JOIN LATERAL UNNEST(", "jsonb_path_query_first(", "MD5(", "WHERE "]
                    )
                ,
                    ( DialectDuckDB
                    , ["CROSS JOIN LATERAL UNNEST(", "json_extract_string(", "md5(", "QUALIFY "]
                    )
                ]
                $ \(d, needles) ->
                    case compilePlan d unnestPlan of
                        Left err -> assertFailure ("dialect " ++ show d ++ " failed: " ++ show err)
                        Right q -> do
                            let txt = renderSqlPreview q
                            forM_ needles $ \needle ->
                                assertBool
                                    ( "dialect "
                                        ++ show d
                                        ++ " missing "
                                        ++ T.unpack needle
                                        ++ " in: "
                                        ++ T.unpack txt
                                    )
                                    (needle `T.isInfixOf` txt)
        , TestCase $ do
            -- NFR-1.4: SQL Injection Immunity.
            let malicious = "admin'; DROP TABLE users; --" :: Text
                p =
                    plan $
                        Lz.scanTable PgProd (sqlTableRef "users")
                            Lz.|> Lz.filter (F.col @Text "dept" F..==. F.lit malicious)
            case compilePlan DialectPostgres p of
                Left err -> assertFailure ("unexpected error: " ++ show err)
                Right (SqlQuery parts) -> do
                    let lits = T.concat [t | SqlLit t <- parts]
                        params = [pm | SqlParamPart pm <- parts]
                    assertBool
                        "malicious text not in SqlLit"
                        (not ("DROP TABLE" `T.isInfixOf` lits))
                    assertEqual "malicious text bound as SqlParamPart" [ParamText malicious] params
            assertEqual
                "BigQuery backtick escape"
                "`a\\`b`"
                (dialectQuoteIdent DialectBigQuery "a`b")
            assertEqual
                "ANSI double-quote escape"
                "\"a\"\"b\""
                (dialectQuoteIdent DialectSnowflake "a\"b")
        , TestCase $ do
            -- Anonymous Haskell UDF is rejected by pure compiler
            let p =
                    plan $
                        Lz.scanTable PgProd (sqlTableRef "t")
                            Lz.|> Lz.derive "custom" (F.lift T.reverse (F.col @Text "dept"))
            case compilePlan DialectPostgres p of
                Left (UnpushableOp msg _) ->
                    assertBool "mentions Anonymous" ("Anonymous" `T.isInfixOf` msg)
                other -> assertFailure ("expected UnpushableOp, got: " ++ show other)
        ]

-- * FR-1.5: Automatic Boundary Splitter

boundarySplitterTests :: Test
boundarySplitterTests =
    TestList
        [ TestCase $ do
            let reg =
                    registerDialect PgProd DialectPostgres $
                        registerDialect SfProd DialectSnowflake emptyRegistry
                sfScan = Lz.scanTable SfProd (sqlTableRef "orders")
                pgScan = Lz.scanTable PgProd (sqlTableRef "users")
            assertEqual
                "SomeBackend round-trips via fromSomeBackend"
                (Just SfProd)
                (fromSomeBackend (toSomeBackend SfProd))
            assertEqual
                "toSomeBackend is idempotent"
                (toSomeBackend (toSomeBackend SfProd))
                (toSomeBackend SfProd)

            -- Pure same-backend plan -> Remote, 0 cut edges
            let purePlaced =
                    annotatePlacement reg $
                        plan (sfScan Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 10.0))
            assertEqual "pure remote placement" (remoteOn SfProd) (placementOf purePlaced)
            assertEqual "0 cut edges" 0 (countCutEdges purePlaced)

            -- Remote + Haskell UDF -> Local root, 1 FetchADBC cut edge
            let udfPlaced =
                    annotatePlacement reg $
                        plan
                            ( sfScan
                                Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 10.0)
                                Lz.|> Lz.derive "rev" (F.lift T.reverse (F.col @Text "dept"))
                            )
            assertEqual "UDF forces Local root" Local (placementOf udfPlaced)
            assertEqual "1 cut edge below UDF" 1 (countCutEdges udfPlaced)

            -- Cross-backend join.
            let crossPlaced =
                    annotatePlacement reg $
                        plan (Lz.innerJoin ["id"] pgScan sfScan)
            assertEqual "cross-backend join is Local" Local (placementOf crossPlaced)
            assertEqual "2 cut edges for 2 remote backends" 2 (countCutEdges crossPlaced)

            -- Same-backend join -> Remote, 0 cut edges
            let samePlaced =
                    annotatePlacement reg $
                        plan (Lz.innerJoin ["id"] sfScan sfScan)
            assertEqual
                "same-backend join stays Remote"
                (remoteOn SfProd)
                (placementOf samePlaced)
            assertEqual "0 cut edges" 0 (countCutEdges samePlaced)
        ]

-- * End-to-End Live Hybrid Execution on DuckDB

type DeptSummaryCols =
    '[ '("dept", Text)
     , '("total", Double)
     ]

liveHybridDuckDBTests :: Test
liveHybridDuckDBTests =
    TestList
        [ TestCase $
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith
                    conn
                    [sql|
                        CREATE TEMP TABLE emp (
                            id BIGINT,
                            dept VARCHAR,
                            sal DOUBLE,
                            payload VARCHAR
                        )
                    |]
                DuckDB.execWith
                    conn
                    [sql|
                        INSERT INTO emp VALUES
                            (1, 'eng',   100.0, '{"tier":"senior"}'),
                            (2, 'eng',   200.0, '{"tier":"staff"}'),
                            (3, 'sales',  80.0, '{"tier":"mid"}'),
                            (4, 'sales', 150.0, '{"tier":"lead"}')
                    |]
                let reg = registerBackend DuckWh DialectDuckDB conn emptyRegistry
                    empSchema =
                        Schema $
                            M.fromList
                                [ ("id", schemaType @Int64)
                                , ("dept", schemaType @Text)
                                , ("sal", schemaType @Double)
                                , ("payload", schemaType @Text)
                                ]
                    base = Lz.scanTable DuckWh (sqlTableRef "emp")

                -- 1. Pure remote DuckDB plan with window + qualify +.
                let pureRemote =
                        base
                            Lz.|> Lz.derive "tier" (F.jsonExtractText "$.tier" (F.col @Text "payload"))
                            Lz.|> Lz.window
                                "rn"
                                WRowNumber
                                (WindowSpec ["dept"] [Desc (F.col @Double "sal")] Nothing)
                            Lz.|> Lz.qualify (F.col @Int "rn" F..==. F.lit 1)
                            Lz.|> Lz.select ["dept", "sal", "tier"]
                            Lz.|> Lz.sortBy [Asc (F.col @Text "dept")]
                res1 <- executeHybrid reg pureRemote
                assertRowTexts
                    "pure remote DuckDB pushdown (window + qualify + json)"
                    [ ["eng", "200.0", "staff"]
                    , ["sales", "150.0", "lead"]
                    ]
                    res1

                -- 2. Hybrid plan: remote DuckDB filter + local Haskell UDF.
                let hybridPlan =
                        base
                            Lz.|> Lz.filter (F.col @Double "sal" F..>=. F.lit 150.0)
                            Lz.|> Lz.derive "rev_dept" (F.lift T.reverse (F.col @Text "dept"))
                            Lz.|> Lz.select ["id", "rev_dept"]
                            Lz.|> Lz.sortBy [Asc (F.col @Int64 "id")]
                assertEqual
                    "1 cut edge for hybrid UDF plan"
                    1
                    (countCutEdges (annotatePlacement reg (plan hybridPlan)))
                res2 <- executeHybrid reg hybridPlan
                assertRowTexts
                    "hybrid remote filter + local Haskell UDF"
                    [["2", "gne"], ["4", "selas"]]
                    res2

                -- 3. Typed hybrid execution (TypedLazyDataFrame)
                let typedPlan :: TLz.TypedLazyDataFrame DeptSummaryCols
                    typedPlan =
                        TLz.scanTable
                            @'[ '("id", Int64), '("dept", Text), '("sal", Double), '("payload", Text)]
                            DuckWh
                            (sqlTableRef "emp")
                            Lz.|> TLz.groupBy @'["dept"]
                            Lz.|> TLz.aggregate (TLz.as @"total" (TE.sum (TLz.col @"sal")))
                            Lz.|> TLz.sortBy [TLz.Asc (TLz.col @"dept")]
                tdf <- executeHybridTyped @DeptSummaryCols reg typedPlan
                assertRowTexts
                    "executeHybridTyped on TypedLazyDataFrame"
                    [["eng", "300.0"], ["sales", "230.0"]]
                    (DT.thaw tdf)
        , TestCase $
            -- Cross-backend join: two distinct DuckDB connections joined.
            DuckDB.withConnection ":memory:" $ \connA ->
                DuckDB.withConnection ":memory:" $ \connB -> do
                    DuckDB.execWith
                        connA
                        [sql| CREATE TEMP TABLE left_t (id BIGINT, name VARCHAR) |]
                    DuckDB.execWith
                        connA
                        [sql| INSERT INTO left_t VALUES (1, 'alice'), (2, 'bob') |]
                    DuckDB.execWith
                        connB
                        [sql| CREATE TEMP TABLE right_t (id BIGINT, score DOUBLE) |]
                    DuckDB.execWith connB [sql| INSERT INTO right_t VALUES (1, 9.5), (2, 8.0) |]
                    let reg =
                            registerBackend WarehouseB DialectDuckDB connB $
                                registerBackend WarehouseA DialectDuckDB connA emptyRegistry
                        schA = Schema $ M.fromList [("id", schemaType @Int64), ("name", schemaType @Text)]
                        schB =
                            Schema $ M.fromList [("id", schemaType @Int64), ("score", schemaType @Double)]
                        joined =
                            Lz.innerJoin
                                ["id"]
                                (Lz.scanTable WarehouseA (sqlTableRef "left_t"))
                                (Lz.scanTable WarehouseB (sqlTableRef "right_t"))
                                Lz.|> Lz.select ["id", "name", "score"]
                                Lz.|> Lz.sortBy [Asc (F.col @Int64 "id")]
                    assertEqual
                        "2 cut edges for cross-backend join"
                        2
                        (countCutEdges (annotatePlacement reg (plan joined)))
                    res <- executeHybrid reg joined
                    assertRowTexts
                        "cross-backend join via FetchADBC cut edges"
                        [["1", "alice", "9.5"], ["2", "bob", "8.0"]]
                        res
        ]

-- * FR-1.6 & NFR-1.1: Warehouse Materialization Modes & Zero Row Movement

warehouseSinkTests :: Test
warehouseSinkTests =
    TestList
        [ TestCase $ do
            -- Query comment formatting and comment-injection sanitization
            let qc =
                    QueryComment
                        { qcNamespace = "dataframe_flow"
                        , qcMetadata = [("asset", "daily_orders"), ("partition", "2026-01-01 */ evil")]
                        }
                rendered = renderQueryComment qc
            assertBool
                "starts with /* dataframe_flow:{"
                ("/* dataframe_flow:{" `T.isPrefixOf` rendered)
            assertBool "sanitizes embedded */" (not ("evil */" `T.isInfixOf` rendered))
            assertBool "replaces */ with * /" ("* / evil" `T.isInfixOf` rendered)

            -- Pure SQL generation for Merge and SCD2 with QueryComment
            let opts = defaultSinkOptions{soQueryComment = Just qc}
                selQ = SqlQuery [SqlLit "SELECT \"id\", \"val\" FROM \"src\""]
                mergeStmts =
                    renderMaterializeSql
                        DialectSnowflake
                        opts
                        (MaterializeMerge ["id"])
                        (sqlTableRef "target")
                        ["id", "val"]
                        selQ
                scd2Stmts =
                    renderMaterializeSql
                        DialectSnowflake
                        opts
                        (MaterializeScd2 ["id"] "valid_from" "valid_to")
                        (sqlTableRef "dim_target")
                        ["id", "val"]
                        selQ
            case mergeStmts of
                [mStmt] ->
                    assertBool "MERGE has comment and MERGE INTO" $
                        let t = renderSqlPreview mStmt
                         in "/* dataframe_flow:" `T.isPrefixOf` t && "MERGE INTO \"target\"" `T.isInfixOf` t
                _ ->
                    assertFailure ("MERGE expected 1 statement, got " ++ show (length mergeStmts))
            assertEqual "SCD2 emits 4 transactional statements" 4 (length scd2Stmts)
        , TestCase $
            -- Live DuckDB materialization: View, TableReplace, WindowReplace.
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith conn [sql| ATTACH ':memory:' AS wh |]
                DuckDB.execWith conn [sql| USE wh |]
                DuckDB.execWith
                    conn
                    [sql| CREATE TABLE src_tbl (id BIGINT, dt VARCHAR, val BIGINT) |]
                DuckDB.execWith
                    conn
                    [sql|
                        INSERT INTO src_tbl VALUES
                            (1, '2026-01-01', 10),
                            (2, '2026-01-02', 20)
                    |]
                let tag = DuckWh
                    reg = registerBackend tag DialectDuckDB conn emptyRegistry
                    sch =
                        Schema $
                            M.fromList
                                [ ("id", schemaType @Int64)
                                , ("dt", schemaType @Text)
                                , ("val", schemaType @Int64)
                                ]
                    srcLdf = Lz.scanTable tag (sqlTableRef "src_tbl")
                    opts =
                        defaultSinkOptions
                            { soQueryComment =
                                Just (QueryComment "dataframe_flow" [("asset", "test_sink")])
                            }

                -- 1. MaterializeView (NFR-1.1: zero row movement)
                rView <-
                    materialize
                        reg
                        tag
                        (sqlTableRef "v_out")
                        ["id", "dt", "val"]
                        MaterializeView
                        opts
                        srcLdf
                assertBool "View has zero row movement" (mrZeroRowMovement rView)
                assertEqual "View transfers 0 rows" 0 (mrRowsTransferred rView)
                vDf <- DuckDB.queryWith conn [sql| SELECT id, val FROM v_out ORDER BY id |]
                assertRowTexts "view rows" [["1", "10"], ["2", "20"]] vDf

                -- 2. MaterializeTableReplace (NFR-1.1: zero row movement)
                rTbl <-
                    materialize
                        reg
                        tag
                        (sqlTableRef "t_out")
                        ["id", "dt", "val"]
                        MaterializeTableReplace
                        opts
                        srcLdf
                assertBool "CTAS has zero row movement" (mrZeroRowMovement rTbl)
                assertEqual "CTAS transfers 0 rows" 0 (mrRowsTransferred rTbl)

                -- 3. MaterializeWindowReplace.
                let replLdf =
                        srcLdf
                            Lz.|> Lz.filter (F.col @Text "dt" F..==. F.lit "2026-01-02")
                            Lz.|> Lz.derive "val2" (F.col @Int64 "val" F..+. F.lit 100)
                            Lz.|> Lz.select ["id", "dt", "val2"]
                rWin <-
                    materialize
                        reg
                        tag
                        (sqlTableRef "t_out")
                        ["id", "dt", "val"]
                        (MaterializeWindowReplace "dt" (ParamText "2026-01-02") (ParamText "2026-01-03"))
                        opts
                        replLdf
                assertBool
                    "WindowReplace on same warehouse has zero row movement"
                    (mrZeroRowMovement rWin)
                wDf <- DuckDB.queryWith conn [sql| SELECT id, val FROM t_out ORDER BY id |]
                assertRowTexts
                    "window replace updated only 2026-01-02"
                    [["1", "10"], ["2", "120"]]
                    wDf

                -- 4. MaterializeMerge from LOCAL DataFrame.
                let localUpsert =
                        L.foldl'
                            (\d (k, c) -> D.insertColumn k c d)
                            D.empty
                            [ ("id", C.fromUnboxedVector (VU.fromList [2 :: Int64, 3]))
                            , ("dt", C.fromVector (V.fromList ["2026-01-02" :: Text, "2026-01-03"]))
                            , ("val", C.fromUnboxedVector (VU.fromList [999 :: Int64, 30]))
                            ]
                rMerge <-
                    materialize
                        reg
                        tag
                        (sqlTableRef "t_out")
                        ["id", "dt", "val"]
                        (MaterializeMerge ["id"])
                        opts
                        (Lz.fromDataFrame localUpsert)
                assertBool
                    "Local merge transfers rows via staging"
                    (not (mrZeroRowMovement rMerge))
                assertEqual "Local merge transferred 2 rows" 2 (mrRowsTransferred rMerge)
                mDf <- DuckDB.queryWith conn [sql| SELECT id, val FROM t_out ORDER BY id |]
                assertRowTexts
                    "merge updated id=2 and inserted id=3"
                    [["1", "10"], ["2", "999"], ["3", "30"]]
                    mDf
        ]

-- * Regression Tests for All P0 / P1 / P2 Review Findings

reviewRegressionTests :: Test
reviewRegressionTests =
    TestList
        [ TestCase $ do
            -- P0: Compiler fixes.
            let bqTag = BqProd
                pgTag = PgProd
                sfTag = SfProd

            -- Rename preserves unrenamed columns on BigQuery and Postgres
            case compilePlan
                DialectBigQuery
                (plan (Lz.scanTable bqTag (sqlTableRef "t") Lz.|> Lz.rename "dept" "department")) of
                Left err -> assertFailure ("BQ rename failed: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool
                        "BQ rename uses EXCEPT"
                        ("* EXCEPT (`dept`), `dept` AS `department`" `T.isInfixOf` txt)
            case compilePlan
                DialectPostgres
                ( plan
                    ( scanTableWithSchema pgTag (sqlTableRef "t") sampleSchema
                        Lz.|> Lz.rename "dept" "department"
                    )
                ) of
                Left err -> assertFailure ("PG rename failed: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool "PG rename preserves id" ("\"id\"" `T.isInfixOf` txt)
                    assertBool "PG rename preserves sal" ("\"sal\"" `T.isInfixOf` txt)
                    assertBool
                        "PG rename renames dept"
                        ("\"dept\" AS \"department\"" `T.isInfixOf` txt)

            -- Sort + Limit + Offset collapses into a single ORDER BY .
            case compilePlan
                DialectPostgres
                ( plan
                    ( Lz.scanTable pgTag (sqlTableRef "t")
                        Lz.|> Lz.sortBy [Desc (F.col @Double "sal")]
                        Lz.|> Lz.drop 5
                        Lz.|> Lz.take 10
                    )
                ) of
                Left err -> assertFailure ("Sort+Limit+Offset failed: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool
                        "single clause has ORDER BY ... LIMIT 10 OFFSET 5"
                        ("ORDER BY \"sal\" DESC LIMIT 10 OFFSET 5" `T.isInfixOf` txt)

            -- BigQuery Offset without Limit emits LIMIT 9223372036854775807.
            case compilePlan
                DialectBigQuery
                (plan (Lz.scanTable bqTag (sqlTableRef "t") Lz.|> Lz.drop 3)) of
                Left err -> assertFailure ("BQ offset failed: " ++ show err)
                Right q ->
                    assertBool
                        "BQ offset includes max LIMIT"
                        ("LIMIT 9223372036854775807 OFFSET 3" `T.isInfixOf` renderSqlPreview q)

            -- E.RowNumber inside E.Over is 0-based.
            case compilePlan
                DialectSnowflake
                ( plan
                    ( Lz.scanTable sfTag (sqlTableRef "t")
                        Lz.|> Lz.derive "rn0" (F.over ["dept"] F.rowNumber)
                    )
                ) of
                Left err -> assertFailure ("Over RowNumber failed: " ++ show err)
                Right q ->
                    assertBool
                        "0-based ROW_NUMBER() - 1"
                        ( "(ROW_NUMBER() OVER (PARTITION BY \"dept\") - 1)"
                            `T.isInfixOf` renderSqlPreview q
                        )

            -- Lit Nothing equality compiles to IS NULL (not = NULL)
            case compilePlan
                DialectPostgres
                ( plan
                    ( Lz.scanTable pgTag (sqlTableRef "t")
                        Lz.|> Lz.filter (F.col @(Maybe Text) "dept" F..==. F.lit Nothing)
                    )
                ) of
                Left err -> assertFailure ("Lit Nothing eq failed: " ++ show err)
                Right q ->
                    assertBool
                        "uses IS NULL"
                        ("(\"dept\" IS NULL)" `T.isInfixOf` renderSqlPreview q)

            -- UUrlDecode is unpushable.
            case compilePlan
                DialectDuckDB
                ( plan
                    ( Lz.scanTable DuckWh (sqlTableRef "t")
                        Lz.|> Lz.derive "u" (F.urlDecode (F.col @Text "dept"))
                    )
                ) of
                Left (UnpushableOp "urlDecode" DialectDuckDB) -> pure ()
                other -> assertFailure ("expected UnpushableOp urlDecode, got: " ++ show other)

            -- BigQuery regexCapture group > 1 is unpushable
            case compilePlan
                DialectBigQuery
                ( plan
                    ( Lz.scanTable bqTag (sqlTableRef "t")
                        Lz.|> Lz.derive "g2" (F.regexCapture "(a)(b)" 2 (F.col @Text "dept"))
                    )
                ) of
                Left (UnpushableOp _ DialectBigQuery) -> pure ()
                other -> assertFailure ("expected UnpushableOp for BQ group 2, got: " ++ show other)

            -- Snowflake bitwise operators use BITAND / BITOR / BITXOR
            case compilePlan
                DialectSnowflake
                ( plan
                    ( Lz.scanTable sfTag (sqlTableRef "t")
                        Lz.|> Lz.derive "ba" (F.bitAnd (F.col @Int64 "id") (F.lit (7 :: Int64)))
                    )
                ) of
                Left err -> assertFailure ("SF bitAnd failed: " ++ show err)
                Right q ->
                    assertBool "Snowflake BITAND" ("BITAND(" `T.isInfixOf` renderSqlPreview q)

            -- Unqualified temp stage table even when target is.
            let stg =
                    stageTableRef
                        defaultSinkOptions
                        (SqlTableRef (Just "db") (Just "public") "orders")
            assertEqual
                "temp stage table has no catalog/schema"
                (SqlTableRef Nothing Nothing "orders__stage")
                stg
        , TestCase $ do
            -- P1 & P2: Optimizer runs before pushdown.
            let sfReg = registerDialect SfProd DialectSnowflake emptyRegistry
                base = Lz.scanTable SfProd (sqlTableRef "t")
                deadUdfPlan =
                    base
                        Lz.|> Lz.derive "dead_udf" (F.lift T.reverse (F.col @Text "dept"))
                        Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 10.0)
                        Lz.|> Lz.select ["id", "sal"]
                explDead = explainHybrid sfReg deadUdfPlan
            assertEqual
                "dead UDF pruned -> Remote placement"
                (remoteOn SfProd)
                (hePlacement explDead)
            assertEqual "dead UDF pruned -> 0 cut edges" 0 (length (heCutEdges explDead))

            -- Unified union / distinct / exclude / deriveMany push down with.
            let unifiedPlan =
                    Lz.union base base
                        Lz.|> Lz.distinct
                        Lz.|> Lz.exclude ["payload"]
                        Lz.|> Lz.deriveMany [("s2", E.SomeExpr (F.col @Double "sal" F..*. F.lit 2.0))]
            assertEqual
                "unified APIs push down 100%"
                (remoteOn SfProd)
                (hePlacement (explainHybrid sfReg unifiedPlan))

            -- Live UDF produces CutEdgeInfo with UnpushableOp and fails.
            let liveUdfPlan = base Lz.|> Lz.derive "rev" (F.lift T.reverse (F.col @Text "dept"))
                explLive = explainHybrid sfReg liveUdfPlan
            assertEqual "1 cut edge" 1 (length (heCutEdges explLive))
            case heCutEdges explLive of
                [ce] -> case cutReason ce of
                    UnpushableOp _ DialectSnowflake -> pure ()
                    r -> assertFailure ("expected UnpushableOp, got: " ++ show r)
                _ -> assertFailure "expected 1 cut edge"
            resPolicy <-
                try @SomeException $
                    executeHybridWith
                        defaultHybridConfig{hcPolicy = RequireFullPushdown}
                        sfReg
                        liveUdfPlan
            case resPolicy of
                Left _ -> pure ()
                Right _ -> assertFailure "expected RequireFullPushdown to fail"
        , TestCase $ do
            -- P0: Local executeWindow with Nothing vs Just "null" in.
            let dfNull =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [ ("k", C.fromVector (V.fromList [Nothing :: Maybe Text, Nothing, Just "null"]))
                        , ("v", C.fromUnboxedVector (VU.fromList [10 :: Int, 20, 99]))
                        ]
                winResLdf =
                    Lz.fromDataFrame dfNull
                        Lz.|> Lz.window
                            "rn"
                            Lz.wRowNumber
                            (Lz.partitionBy ["k"] (Lz.orderBy [Asc (F.col @Int "v")] Lz.windowSpec))
                        Lz.|> Lz.sortBy [Asc (F.col @Int "v")]
            winRes <- Lz.run winResLdf
            -- Nothing has rows (10->rn=1, 20->rn=2).
            assertRowTexts
                "Nothing and Just \"null\" do not collide in PARTITION BY"
                [["null", "10", "1"], ["null", "20", "2"], ["null", "99", "1"]]
                winRes

            let d1 = fromGregorian 2026 1 1
                d2 = fromGregorian 2026 1 2
                dfDays =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [ ("id", C.fromUnboxedVector (VU.fromList [1 :: Int]))
                        , ("days", C.fromVector (V.fromList [[d1, d2] :: [Day]]))
                        ]
            dayRes <-
                Lz.run
                    ( Lz.fromDataFrame dfDays
                        Lz.|> Lz.unnestAs "d" (F.col @[Day] "days")
                        Lz.|> Lz.select ["id", "d"]
                    )
            assertRowTexts
                "polymorphic unnest on [Day]"
                [["1", "2026-01-01"], ["1", "2026-01-02"]]
                dayRes
        , TestCase $ do
            -- P0: Multi-core TBQueue deadlock test.
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith conn [sql| ATTACH ':memory:' AS wh |]
                DuckDB.execWith conn [sql| USE wh |]
                DuckDB.execWith conn [sql| CREATE TABLE nums (g VARCHAR, x BIGINT) |]
                DuckDB.execWith
                    conn
                    [sql|
                        INSERT INTO nums
                        SELECT CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END, i
                        FROM range(1, 5001) t(i)
                    |]
                let tag = DuckWh
                    reg = registerBackend tag DialectDuckDB conn emptyRegistry
                    sch = Schema $ M.fromList [("g", schemaType @Text), ("x", schemaType @Int64)]
                    base = Lz.scanTable tag (sqlTableRef "nums")

                -- 1. Force a FetchADBC cut edge via local UDF, then run.
                let aggAboveCut =
                        base
                            Lz.|> Lz.derive "g2" (F.lift T.toUpper (F.col @Text "g"))
                            Lz.|> Lz.groupBy ["g2"]
                            Lz.|> Lz.aggregate [("cnt", E.SomeExpr (F.count (F.col @Int64 "x")))]
                            Lz.|> Lz.sortBy [Asc (F.col @Text "g2")]
                aggRes <- executeHybrid reg aggAboveCut
                assertRowTexts
                    "parallel PhysicalHashAggregate over FetchADBC does not deadlock"
                    [["EVEN", "2500"], ["ODD", "2500"]]
                    aggRes

                -- 2. Early termination.
                let earlyStop =
                        base
                            Lz.|> Lz.derive "g2" (F.lift T.toUpper (F.col @Text "g"))
                            Lz.|> Lz.take 1
                _ <- executeHybrid reg earlyStop
                -- Subsequent query on the exact same connection must NOT fail.
                checkDf <- DuckDB.queryWith conn [sql| SELECT count(*) AS n FROM nums |]
                assertRowTexts
                    "connection reusable immediately after early-terminated stream"
                    [["5000"]]
                    checkDf

                -- 3. MaterializeView with F.lit predicates succeeds.
                let filteredView =
                        base
                            Lz.|> Lz.filter (F.col @Int64 "x" F..<=. F.lit (3 :: Int64))
                            Lz.|> Lz.select ["g", "x"]
                rView <-
                    materializePlan
                        reg
                        (materializeRequest tag (sqlTableRef "v_lit") MaterializeView)
                        filteredView
                assertBool "View with literals has zero row movement" (mrZeroRowMovement rView)
                vDf <- DuckDB.queryWith conn [sql| SELECT count(*) AS n FROM v_lit |]
                assertRowTexts "view with literal filter has 3 rows" [["3"]] vDf

                -- 4. Live MaterializeScd2 on DuckDB with consistent pinned.
                DuckDB.execWith
                    conn
                    [sql| CREATE TABLE dim_cust (id BIGINT, city VARCHAR, valid_from TIMESTAMP, valid_to TIMESTAMP) |]
                let snap1 =
                        L.foldl'
                            (\d (k, c) -> D.insertColumn k c d)
                            D.empty
                            [ ("id", C.fromUnboxedVector (VU.fromList [1 :: Int64, 2]))
                            , ("city", C.fromVector (V.fromList ["NYC" :: Text, "LA"]))
                            ]
                    snap2 =
                        L.foldl'
                            (\d (k, c) -> D.insertColumn k c d)
                            D.empty
                            [ ("id", C.fromUnboxedVector (VU.fromList [1 :: Int64, 2, 3]))
                            , ("city", C.fromVector (V.fromList ["Boston" :: Text, "LA", "Austin"]))
                            ]
                _ <-
                    materializePlan
                        reg
                        ( materializeRequest
                            tag
                            (sqlTableRef "dim_cust")
                            (MaterializeScd2 ["id"] "valid_from" "valid_to")
                        )
                        (Lz.fromDataFrame snap1)
                _ <-
                    materializePlan
                        reg
                        ( materializeRequest
                            tag
                            (sqlTableRef "dim_cust")
                            (MaterializeScd2 ["id"] "valid_from" "valid_to")
                        )
                        (Lz.fromDataFrame snap2)
                activeDf <-
                    DuckDB.queryWith
                        conn
                        [sql| SELECT id, city FROM dim_cust WHERE valid_to IS NULL ORDER BY id |]
                assertRowTexts
                    "SCD2 active rows after update + insert"
                    [["1", "Boston"], ["2", "LA"], ["3", "Austin"]]
                    activeDf
                gapDf <-
                    DuckDB.queryWith
                        conn
                        [sql| SELECT count(*) AS gaps FROM dim_cust a JOIN dim_cust b ON a.id = b.id AND a.valid_to IS NOT NULL AND b.valid_to IS NULL WHERE a.valid_to <> b.valid_from |]
                assertRowTexts
                    "SCD2 has zero timestamp gap between closed and new version"
                    [["0"]]
                    gapDf

                -- 5. Failed transactional sink triggers ROLLBACK and leaves.
                badRes <-
                    try @SomeException $
                        materialize
                            reg
                            tag
                            (sqlTableRef "nums")
                            ["g", "x"]
                            (windowReplace "nonexistent_col" (0 :: Int64) (10 :: Int64))
                            defaultSinkOptions
                            base
                case badRes of
                    Left _ -> pure ()
                    Right _ -> assertFailure "expected error for nonexistent_col"
                afterRollback <- DuckDB.queryWith conn [sql| SELECT 1 AS ok |]
                assertRowTexts "connection healthy after ROLLBACK" [["1"]] afterRollback
        , TestCase $ do
            -- P1: ExprJson round-trip for new OpIds
            let exprs :: [E.SomeExpr]
                exprs =
                    [ E.SomeExpr (F.md5Hex (F.col @Text "s"))
                    , E.SomeExpr (F.sha256Hex (F.col @Text "s"))
                    , E.SomeExpr (F.urlDecode (F.col @Text "s"))
                    , E.SomeExpr (F.jsonExtractText "$.a" (F.col @Text "s"))
                    , E.SomeExpr (F.regexCapture "([0-9]+)" 1 (F.col @Text "s"))
                    , E.SomeExpr (F.arrayAggDistinct (F.col @Int "x"))
                    ]
            mapM_
                ( \(E.SomeExpr e) -> case ExprJson.encodeExpr e of
                    Left err -> assertFailure ("ExprJson.encodeExpr failed: " ++ err)
                    Right jv -> case ExprJson.decodeExprAny jv of
                        Left err -> assertFailure ("ExprJson.decodeExprAny failed: " ++ err)
                        Right _ -> pure ()
                )
                exprs
        ]

-- * Deep Audit P0 / P1 / P2 Regression Tests

deepAuditRegressionTests :: Test
deepAuditRegressionTests =
    TestList
        [ TestCase $ do
            -- P0 #1: Backslash-quote SQL injection in inlineSqlParams.
            let payload = "\\'; DROP TABLE orders; --" :: Text
                bqLit = renderInlineParam DialectBigQuery (ParamText payload)
                sfLit = renderInlineParam DialectSnowflake (ParamText payload)
                pgLit = renderInlineParam DialectPostgres (ParamText ("a\0'b" :: Text))
            assertEqual "BigQuery escapes \\ and '" "'\\\\\\'; DROP TABLE orders; --'" bqLit
            assertEqual
                "Snowflake escapes \\ and ''"
                "'\\\\''; DROP TABLE orders; --'"
                sfLit
            assertEqual "Postgres strips NUL and doubles '" "'a''b'" pgLit
        , TestCase $ do
            -- P0 #4: peelOrderLimitOffset does NOT reorder Sort(Limit) or.
            let base = Lz.scanTable PgProd (sqlTableRef "t")
            case compilePlan
                DialectPostgres
                (plan (base Lz.|> Lz.take 10 Lz.|> Lz.sortBy [Asc (F.col @Double "sal")])) of
                Left err -> assertFailure ("take|>sortBy failed: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool "take|>sortBy uses separate CTEs (not ORDER BY ... LIMIT 10)" $
                        not ("ORDER BY \"sal\" ASC LIMIT 10" `T.isInfixOf` txt)
            case compilePlan DialectPostgres (plan (base Lz.|> Lz.take 10 Lz.|> Lz.drop 3)) of
                Left err -> assertFailure ("take|>drop failed: " ++ show err)
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool "take|>drop uses separate CTEs (not LIMIT 10 OFFSET 3)" $
                        not ("LIMIT 10 OFFSET 3" `T.isInfixOf` txt)
        , TestCase $ do
            -- P0 #5: Derive overwrite emits SELECT * REPLACE.
            let base = scanTableWithSchema SfProd (sqlTableRef "t") sampleSchema
                overwritePlan = base Lz.|> Lz.derive "sal" (F.col @Double "sal" F..*. F.lit 2.0)
            case compilePlan DialectSnowflake (plan overwritePlan) of
                Left err -> assertFailure ("overwrite derive failed: " ++ show err)
                Right q ->
                    assertBool
                        "uses SELECT * REPLACE"
                        ("SELECT * REPLACE (" `T.isInfixOf` renderSqlPreview q)
            let coalescePlan =
                    base
                        Lz.|> Lz.derive "d2" (F.fromMaybe ("n/a" :: Text) (F.col @(Maybe Text) "dept"))
            case compilePlan DialectSnowflake (plan coalescePlan) of
                Left err -> assertFailure ("fromMaybe failed: " ++ show err)
                Right q ->
                    assertBool
                        "UFromMaybe lowers to COALESCE"
                        ("COALESCE(" `T.isInfixOf` renderSqlPreview q)
            -- P1 #4: Snowflake rejects numeric RANGE frame offsets.
            let rangeSpec =
                    WindowSpec
                        { wsPartitionBy = ["dept"]
                        , wsOrderBy = [Asc (F.col @Double "sal")]
                        , wsFrame = Just (RangeFrame (Preceding 10) CurrentRow)
                        }
                rangePlan = base Lz.|> Lz.window "rsum" (Lz.wSum (F.col @Double "sal")) rangeSpec
            case compilePlan DialectSnowflake (plan rangePlan) of
                Left (UnpushableOp _ DialectSnowflake) -> pure ()
                other ->
                    assertFailure
                        ("expected Snowflake to reject numeric RANGE offset, got: " ++ show other)
        , TestCase $ do
            -- P0 #6: Local WAgg on empty window frame.
            let df =
                    L.foldl'
                        (\d (k, c) -> D.insertColumn k c d)
                        D.empty
                        [ ("x", C.fromUnboxedVector (VU.fromList [10 :: Int, 20, 30]))
                        ]
                futureSpec =
                    WindowSpec
                        { wsPartitionBy = []
                        , wsOrderBy = [Asc (F.col @Int "x")]
                        , wsFrame = Just (RowsFrame (Following 1) (Following 2))
                        }
                ldf =
                    Lz.fromDataFrame df
                        Lz.|> Lz.window "fsum" (Lz.wSum (F.col @Int "x")) futureSpec
                        Lz.|> Lz.window "fcnt" (Lz.wCount (F.col @Int "x")) futureSpec
                        Lz.|> Lz.sortBy [Asc (F.col @Int "x")]
            res <- Lz.run ldf
            assertRowTexts
                "empty future window frame yields 0 for sum and count without crashing"
                [["10", "50", "2"], ["20", "30", "1"], ["30", "0", "0"]]
                res
        , TestCase $ do
            -- P1 #2: ExprJson RowNumber uses lowercase "int" wire tag and.
            case ExprJson.encodeExpr F.rowNumber of
                Left err -> assertFailure ("encodeExpr RowNumber failed: " ++ err)
                Right jv -> case ExprJson.decodeExprAny jv of
                    Left err -> assertFailure ("decodeExprAny RowNumber failed: " ++ err)
                    Right _ -> pure ()
        , TestCase $
            -- P0 #2 (same-connection hybrid self-deadlock on > 6,500 rows),
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith conn [sql| ATTACH ':memory:' AS wh |]
                DuckDB.execWith conn [sql| USE wh |]
                DuckDB.execWith
                    conn
                    [sql| CREATE TABLE big_src (id BIGINT, raw_url VARCHAR, payload VARCHAR) |]
                DuckDB.execWith
                    conn
                    [sql|
                        INSERT INTO big_src
                        SELECT i, 'a%20' || CAST(i AS VARCHAR), 'unused'
                        FROM range(1, 7001) t(i)
                    |]
                DuckDB.execWith conn [sql| CREATE TABLE big_tgt (id BIGINT, decoded VARCHAR) |]
                let tag = WarehouseA
                    reg = registerBackend tag DialectDuckDB conn emptyRegistry
                    bqOfflineReg = registerDialect tag DialectBigQuery emptyRegistry
                    sch =
                        Schema $
                            M.fromList
                                [ ("id", schemaType @Int64)
                                , ("raw_url", schemaType @Text)
                                , ("payload", schemaType @Text)
                                ]
                    base = Lz.scanTable tag (sqlTableRef "big_src")

                -- 1. P0 #3 + Option 1 portability: SAME LazyDataFrame.
                let prunedPlan =
                        base
                            Lz.|> Lz.exclude ["payload"]
                            Lz.|> Lz.rename "raw_url" "u"
                            Lz.|> Lz.select ["id"]
                            Lz.|> Lz.filter (F.col @Int64 "id" F..<=. F.lit (2 :: Int64))
                            Lz.|> Lz.sortBy [Asc (F.col @Int64 "id")]
                let bqExpl = explainHybrid bqOfflineReg prunedPlan
                assertEqual
                    "Option 1 backend resolves to Remote via BigQuery registry"
                    (remoteOn WarehouseA)
                    (hePlacement bqExpl)
                case heRemoteQuery bqExpl of
                    Nothing -> assertFailure "expected BigQuery remote query"
                    Just bqQ ->
                        assertBool
                            "BigQuery explain uses backticks"
                            ("`big_src`" `T.isInfixOf` renderSqlPreview bqQ)
                assertEqual
                    "Option 1 backend resolves to Remote via DuckDB registry"
                    (remoteOn WarehouseA)
                    (hePlacement (explainHybrid reg prunedPlan))
                prunedRes <- executeHybrid reg prunedPlan
                assertRowTexts
                    "pruned exclude+rename executes cleanly on DuckDB"
                    [["1"], ["2"]]
                    prunedRes

                -- 2. P1 #1: MaterializeTableReplace with F.lit executes.
                let ctasLitPlan =
                        base
                            Lz.|> Lz.filter (F.col @Int64 "id" F..<=. F.lit (5 :: Int64))
                            Lz.|> Lz.select ["id", "raw_url"]
                rCtas <-
                    materializePlan
                        reg
                        (materializeRequest tag (sqlTableRef "ctas_lit") MaterializeTableReplace)
                        ctasLitPlan
                assertBool "CTAS with literals has zero row movement" (mrZeroRowMovement rCtas)
                ctasDf <- DuckDB.queryWith conn [sql| SELECT count(*) AS n FROM ctas_lit |]
                assertRowTexts "CTAS with literal filter has 5 rows" [["5"]] ctasDf

                -- 3. P0 #2: Same-connection hybrid sink over 7,000 rows.
                let sameConnHybrid =
                        base
                            Lz.|> Lz.derive "decoded" (F.urlDecode (F.col @Text "raw_url"))
                            Lz.|> Lz.select ["id", "decoded"]
                rSame <-
                    materializePlan
                        reg
                        (materializeRequest tag (sqlTableRef "big_tgt") (MaterializeMerge ["id"]))
                        sameConnHybrid
                assertEqual
                    "same-connection hybrid sink transferred all 7000 rows without deadlocking"
                    7000
                    (mrRowsTransferred rSame)
                chkDf <-
                    DuckDB.queryWith
                        conn
                        [sql| SELECT count(*) AS n, min(decoded) AS mn FROM big_tgt WHERE id = 1 |]
                assertRowTexts
                    "same-connection hybrid sink wrote decoded rows"
                    [["1", "a 1"]]
                    chkDf
        ]

-- * Comprehensive 11-Dialect SQL Matrix Tests

allElevenDialectsTests :: Test
allElevenDialectsTests =
    TestList
        [ TestCase $ do
            -- Verify all 11 DialectId constructors compile core Filter +.
            let allDialects = [minBound .. maxBound :: DialectId]
                corePlan =
                    plan $
                        Lz.scanTable WarehouseA (sqlTableRef "orders")
                            Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 50.0)
                            Lz.|> Lz.derive "jname" (F.jsonExtractText "$.user.name" (F.col @Text "payload"))
                            Lz.|> Lz.window
                                "rn"
                                Lz.wRowNumber
                                (WindowSpec ["dept"] [Desc (F.col @Double "sal")] Nothing)
                            Lz.|> Lz.sortBy [Asc (F.col @Int64 "id")]
                            Lz.|> Lz.drop 5
                            Lz.|> Lz.take 10
            assertEqual "11 supported SQL dialects" 11 (length allDialects)
            mapM_
                ( \d -> do
                    case compilePlan d corePlan of
                        Left err -> assertFailure ("core query failed on " ++ show d ++ ": " ++ show err)
                        Right q -> do
                            let txt = renderSqlPreview q
                            case d of
                                DialectTSQL -> do
                                    assertBool "T-SQL bracket quoting" ("[orders]" `T.isInfixOf` txt)
                                    assertBool
                                        "T-SQL OFFSET..FETCH"
                                        ("OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY" `T.isInfixOf` txt)
                                    assertBool "T-SQL JSON_VALUE" ("JSON_VALUE(" `T.isInfixOf` txt)
                                DialectOracle -> do
                                    assertBool
                                        "Oracle OFFSET..FETCH"
                                        ("OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY" `T.isInfixOf` txt)
                                    assertBool "Oracle JSON_VALUE" ("JSON_VALUE(" `T.isInfixOf` txt)
                                DialectDb2 -> do
                                    assertBool
                                        "Db2 OFFSET..FETCH"
                                        ("OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY" `T.isInfixOf` txt)
                                    assertBool "Db2 JSON_VALUE" ("JSON_VALUE(" `T.isInfixOf` txt)
                                DialectMySQL -> do
                                    assertBool "MySQL backtick quoting" ("`orders`" `T.isInfixOf` txt)
                                    assertBool "MySQL JSON_UNQUOTE" ("JSON_UNQUOTE(JSON_EXTRACT(" `T.isInfixOf` txt)
                                DialectMariaDB -> do
                                    assertBool "MariaDB backtick quoting" ("`orders`" `T.isInfixOf` txt)
                                    assertBool
                                        "MariaDB JSON_UNQUOTE"
                                        ("JSON_UNQUOTE(JSON_EXTRACT(" `T.isInfixOf` txt)
                                DialectSQLite -> do
                                    assertBool "SQLite json_extract" ("json_extract(" `T.isInfixOf` txt)
                                    assertBool "SQLite LIMIT 10 OFFSET 5" ("LIMIT 10 OFFSET 5" `T.isInfixOf` txt)
                                DialectSparkSQL -> do
                                    assertBool "SparkSQL backtick quoting" ("`orders`" `T.isInfixOf` txt)
                                    assertBool "SparkSQL get_json_object" ("get_json_object(" `T.isInfixOf` txt)
                                _ ->
                                    assertBool
                                        ("LIMIT 10 OFFSET 5 on " ++ show d)
                                        ("LIMIT 10 OFFSET 5" `T.isInfixOf` txt)
                )
                allDialects
        , TestCase $ do
            -- Identifier quoting & escaping across dialect families
            assertEqual
                "T-SQL bracket escape"
                "[a]]b]"
                (dialectQuoteIdent DialectTSQL "a]b")
            assertEqual
                "MySQL backtick escape"
                "`a``b`"
                (dialectQuoteIdent DialectMySQL "a`b")
            assertEqual
                "MariaDB backtick escape"
                "`a``b`"
                (dialectQuoteIdent DialectMariaDB "a`b")
            assertEqual
                "SparkSQL backtick escape"
                "`a``b`"
                (dialectQuoteIdent DialectSparkSQL "a`b")
            assertEqual
                "BigQuery backtick escape"
                "`a\\`b`"
                (dialectQuoteIdent DialectBigQuery "a`b")
            assertEqual
                "Oracle double-quote escape"
                "\"a\"\"b\""
                (dialectQuoteIdent DialectOracle "a\"b")
            assertEqual
                "Db2 double-quote escape"
                "\"a\"\"b\""
                (dialectQuoteIdent DialectDb2 "a\"b")

            -- Inline literal escaping across dialects
            assertEqual
                "T-SQL unicode text"
                "N'a''b'"
                (renderInlineParam DialectTSQL (ParamText "a'b"))
            assertEqual
                "T-SQL bool"
                "CAST(1 AS BIT)"
                (renderInlineParam DialectTSQL (ParamBool True))
            assertEqual
                "MySQL backslash escape"
                "'\\\\'''"
                (renderInlineParam DialectMySQL (ParamText "\\'"))
            assertEqual
                "SparkSQL backslash escape"
                "'\\\\'''"
                (renderInlineParam DialectSparkSQL (ParamText "\\'"))
        , TestCase $ do
            -- Dialect-specific operators: Oracle MINUS, T-SQL HASHBYTES.
            let base = scanTableWithSchema WarehouseA (sqlTableRef "t") sampleSchema

            -- Oracle EXCEPT -> MINUS
            case compilePlan DialectOracle (plan (Lz.difference base base)) of
                Right q -> assertBool "Oracle uses MINUS" (" MINUS " `T.isInfixOf` renderSqlPreview q)
                Left err -> assertFailure ("Oracle EXCEPT failed: " ++ show err)

            -- T-SQL / Oracle / Db2 SHA-256 & SQLite fallback
            let shaPlan = plan (base Lz.|> Lz.derive "h" (F.sha256Hex (F.col @Text "dept")))
            case compilePlan DialectTSQL shaPlan of
                Right q ->
                    assertBool
                        "T-SQL HASHBYTES SHA2_256"
                        ("HASHBYTES('SHA2_256'" `T.isInfixOf` renderSqlPreview q)
                Left err -> assertFailure ("T-SQL sha256 failed: " ++ show err)
            case compilePlan DialectOracle shaPlan of
                Right q ->
                    assertBool
                        "Oracle STANDARD_HASH"
                        ("STANDARD_HASH(" `T.isInfixOf` renderSqlPreview q)
                Left err -> assertFailure ("Oracle sha256 failed: " ++ show err)
            case compilePlan DialectDb2 shaPlan of
                Right q -> assertBool "Db2 HASH(..., 2)" ("HASH(" `T.isInfixOf` renderSqlPreview q)
                Left err -> assertFailure ("Db2 sha256 failed: " ++ show err)
            case compilePlan DialectSQLite shaPlan of
                Left (UnpushableOp "sha256Hex" DialectSQLite) -> pure ()
                other -> assertFailure ("expected SQLite sha256Hex unpushable, got: " ++ show other)

            -- SparkSQL arrayAggDistinct -> COLLECT_SET
            case compilePlan
                DialectSparkSQL
                ( plan
                    ( base
                        Lz.|> Lz.groupBy ["dept"]
                        Lz.|> Lz.aggregate [("xs", E.SomeExpr (F.arrayAggDistinct (F.col @Int64 "id")))]
                    )
                ) of
                Right q ->
                    assertBool
                        "SparkSQL COLLECT_SET"
                        ("COLLECT_SET(" `T.isInfixOf` renderSqlPreview q)
                Left err -> assertFailure ("SparkSQL arrayAggDistinct failed: " ++ show err)

            -- MySQL / MariaDB FULL OUTER JOIN -> UnpushableNode.
            case compilePlan DialectMySQL (plan (Lz.fullOuterJoin ["id"] base base)) of
                Left (UnpushableNode _) -> pure ()
                other ->
                    assertFailure ("expected MySQL FULL OUTER JOIN unpushable, got: " ++ show other)

            -- T-SQL JOIN never uses USING (...)
            case compilePlan DialectTSQL (plan (Lz.innerJoin ["id"] base base)) of
                Right q -> do
                    let txt = renderSqlPreview q
                    assertBool
                        "T-SQL uses ON instead of USING"
                        (" ON _l.[id] = _r.[id]" `T.isInfixOf` txt)
                    assertBool "T-SQL omits USING" (not (" USING (" `T.isInfixOf` txt))
                Left err -> assertFailure ("T-SQL join failed: " ++ show err)
        , TestCase $ do
            -- All 5 Sink modes + stage table DDL across all 11 dialects
            let allDialects = [minBound .. maxBound :: DialectId]
                selQ = SqlQuery [SqlLit "SELECT 1 AS id, 2 AS val"]
            mapM_
                ( \d -> do
                    let stgSql =
                            renderSqlPreview
                                ( renderCreateStageSql
                                    d
                                    defaultSinkOptions
                                    (sqlTableRef "tgt")
                                    (sqlTableRef "tgt__stage")
                                )
                        viewStmts =
                            renderMaterializeSql
                                d
                                defaultSinkOptions
                                MaterializeView
                                (sqlTableRef "v")
                                ["id", "val"]
                                selQ
                        tblStmts =
                            renderMaterializeSql
                                d
                                defaultSinkOptions
                                MaterializeTableReplace
                                (sqlTableRef "t")
                                ["id", "val"]
                                selQ
                        mergeStmts =
                            renderMaterializeSql
                                d
                                defaultSinkOptions
                                (MaterializeMerge ["id"])
                                (sqlTableRef "t")
                                ["id", "val"]
                                selQ
                        scd2Stmts =
                            renderMaterializeSql
                                d
                                defaultSinkOptions
                                (MaterializeScd2 ["id"] "vf" "vt")
                                (sqlTableRef "t")
                                ["id", "val"]
                                selQ
                    assertBool ("stage SQL non-empty for " ++ show d) (not (T.null stgSql))
                    assertBool ("view stmts non-empty for " ++ show d) (not (null viewStmts))
                    assertBool ("table stmts non-empty for " ++ show d) (not (null tblStmts))
                    assertBool ("merge stmts non-empty for " ++ show d) (not (null mergeStmts))
                    assertBool ("scd2 stmts non-empty for " ++ show d) (not (null scd2Stmts))
                    case d of
                        DialectTSQL -> do
                            assertBool "T-SQL #temp table" ("[#tgt__stage]" `T.isInfixOf` stgSql)
                            assertBool
                                "T-SQL CREATE OR ALTER VIEW"
                                (any (\q -> "CREATE OR ALTER VIEW" `T.isInfixOf` renderSqlPreview q) viewStmts)
                            assertBool
                                "T-SQL MERGE ends with ;"
                                (any (\q -> ";" `T.isSuffixOf` renderSqlPreview q) mergeStmts)
                        DialectSQLite -> do
                            assertBool
                                "SQLite ON CONFLICT"
                                (any (\q -> "ON CONFLICT" `T.isInfixOf` renderSqlPreview q) mergeStmts)
                            assertBool
                                "SQLite IS NOT in SCD2"
                                (any (\q -> " IS NOT " `T.isInfixOf` renderSqlPreview q) scd2Stmts)
                        DialectMySQL -> do
                            assertBool
                                "MySQL ON DUPLICATE KEY UPDATE"
                                ( any
                                    (\q -> "ON DUPLICATE KEY UPDATE" `T.isInfixOf` renderSqlPreview q)
                                    mergeStmts
                                )
                            assertBool
                                "MySQL <=> in SCD2"
                                (any (\q -> "<=>" `T.isInfixOf` renderSqlPreview q) scd2Stmts)
                        DialectMariaDB ->
                            assertBool
                                "MariaDB ON DUPLICATE KEY UPDATE"
                                ( any
                                    (\q -> "ON DUPLICATE KEY UPDATE" `T.isInfixOf` renderSqlPreview q)
                                    mergeStmts
                                )
                        DialectOracle -> do
                            assertBool
                                "Oracle PRIVATE TEMPORARY TABLE"
                                ("CREATE PRIVATE TEMPORARY TABLE" `T.isInfixOf` stgSql)
                            assertBool
                                "Oracle MERGE omits AS before _tgt"
                                (any (\q -> "MERGE INTO \"t\" _tgt" `T.isInfixOf` renderSqlPreview q) mergeStmts)
                        DialectDb2 -> do
                            assertBool
                                "Db2 DECLARE GLOBAL TEMPORARY TABLE"
                                ("DECLARE GLOBAL TEMPORARY TABLE SESSION." `T.isInfixOf` stgSql)
                            assertBool
                                "Db2 WITH DATA"
                                (any (\q -> "WITH DATA" `T.isInfixOf` renderSqlPreview q) tblStmts)
                        _ -> pure ()
                )
                allDialects
        , TestCase $ do
            -- Ergonomic toSql / toSqlText / toSqlTyped / toSqlTextTyped helpers
            let ldf =
                    Lz.scanTable PgProd (sqlTableRef "orders")
                        Lz.|> Lz.filter (F.col @Double "sal" F..>. F.lit 50.0)
                        Lz.|> Lz.select ["id", "dept"]
                tldf ::
                    TLz.TypedLazyDataFrame '[ '("id", Int64), '("dept", Text), '("sal", Double)]
                tldf =
                    TLz.scanTable PgProd (sqlTableRef "orders")
                        TLz.|> TLz.filter (TLz.col @"sal" TLz..>. TLz.lit 50.0)
            case (toSql DialectPostgres ldf, toSqlText DialectPostgres ldf) of
                (Right q, Right txt) -> do
                    assertEqual
                        "toSqlText matches renderSqlPreview . toSql"
                        (renderSqlPreview q)
                        txt
                    assertBool "contains WHERE" ("WHERE" `T.isInfixOf` txt)
                    assertBool "contains orders" ("\"orders\"" `T.isInfixOf` txt)
                other -> assertFailure ("toSql / toSqlText failed: " ++ show other)
            case (toSqlTyped DialectDuckDB tldf, toSqlTextTyped DialectDuckDB tldf) of
                (Right q, Right txt) -> do
                    assertEqual
                        "toSqlTextTyped matches renderSqlPreview . toSqlTyped"
                        (renderSqlPreview q)
                        txt
                    assertBool "contains WHERE" ("WHERE" `T.isInfixOf` txt)
                other -> assertFailure ("toSqlTyped / toSqlTextTyped failed: " ++ show other)
        , TestCase $ do
            -- Low-ceremony table / tableTyped / IsString SqlTableRef / runSql.
            let bqPlan =
                    table "my-gcp-project.analytics.orders"
                        Lz.|> Lz.filter (F.col @Double "amount" F..>. F.lit 50.0)
                        Lz.|> Lz.select ["order_id", "region"]
            case toSqlText DialectBigQuery bqPlan of
                Right txt -> do
                    assertBool
                        "BigQuery qualified table parsed from IsString"
                        ("`my-gcp-project`.`analytics`.`orders`" `T.isInfixOf` txt)
                    assertBool "contains WHERE" ("WHERE" `T.isInfixOf` txt)
                Left err -> assertFailure ("table BigQuery compile failed: " ++ show err)

            let typedBq :: TLz.TypedLazyDataFrame '[ '("order_id", Int64), '("amount", Double)]
                typedBq =
                    tableTyped "my-gcp-project.analytics.orders"
                        TLz.|> TLz.filter (TLz.col @"amount" TLz..>. TLz.lit 50.0)
            case toSqlTextTyped DialectBigQuery typedBq of
                Right txt ->
                    assertBool
                        "tableTyped compiles with BigQuery qualified ref"
                        ("`my-gcp-project`.`analytics`.`orders`" `T.isInfixOf` txt)
                Left err -> assertFailure ("tableTyped compile failed: " ++ show err)

            -- End-to-end execution via runSql on DuckDB with zero BackendKey.
            DuckDB.withConnection ":memory:" $ \conn -> do
                DuckDB.execWith conn [sql| ATTACH ':memory:' AS wh |]
                DuckDB.execWith conn [sql| USE wh |]
                DuckDB.execWith conn [sql| CREATE TABLE items (id BIGINT, val DOUBLE) |]
                DuckDB.execWith
                    conn
                    [sql| INSERT INTO items VALUES (1, 10.0), (2, 75.0), (3, 120.0) |]
                let q =
                        table "items"
                            Lz.|> Lz.filter (F.col @Double "val" F..>. F.lit 50.0)
                            Lz.|> Lz.sortBy [Asc (F.col @Int64 "id")]
                res <- runSql DialectDuckDB conn q
                assertRowTexts "runSql with table" [["2", "75.0"], ["3", "120.0"]] res
        ]
