{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module Main (main) where

import Data.Function ((&))
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.IO as TIO
import qualified Data.Vector as V
import System.Environment (setEnv, unsetEnv)
import System.Exit (exitFailure)
import System.FilePath ((</>))
import System.IO.Temp (withSystemTempDirectory)
import Test.HUnit

import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Typed.Expr ((.*.), (.>.))
import qualified DataFrame.Typed.Expr as DT
import DataFrame.Typed.Freeze (freezeOrThrow)
import qualified DataFrame.Typed.Operations as DT
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Flow

type RawSchema =
    '[ '("id", Int)
     , '("city", Text)
     , '("val", Double)
     ]

type CleanSchema =
    '[ '("id", Int)
     , '("city", Text)
     , '("val", Double)
     , '("scaled", Double)
     ]

mkSampleRaw :: IO (TypedDataFrame RawSchema)
mkSampleRaw =
    freezeOrThrow @RawSchema $
        D.fromColumns
            [ ("id", C.fromVector (V.fromList ([1, 2, 3] :: [Int])))
            ,
                ( "city"
                , C.fromVector (V.fromList (["CDMX", "Monterrey", "Guadalajara"] :: [Text]))
                )
            , ("val", C.fromVector (V.fromList ([10.0, 25.0, -5.0] :: [Double])))
            ]

cleanTransform :: TypedDataFrame RawSchema -> TypedDataFrame CleanSchema
cleanTransform df =
    df
        & DT.filter (DT.col @"val" .>. DT.lit (0.0 :: Double))
        & DT.derive @"scaled" (DT.col @"val" .*. DT.lit (2.0 :: Double))

testDiamondAndParquetCas :: Test
testDiamondAndParquetCas = TestCase $
    withSystemTempDirectory "df-flow-test" $ \tmpDir -> do
        srcCalls <- newIORef (0 :: Int)
        let rawAsset =
                sourceAsset
                    (assetKey "raw" "readings")
                    "v1"
                    (parquetCodec @RawSchema)
                    ( \_ -> do
                        atomicModifyIORef' srcCalls (\n -> (n + 1, ()))
                        mkSampleRaw
                    )
                    & withDescription "Raw readings"
            cleanAsset =
                mapAsset
                    (assetKey "staging" "clean")
                    "v1"
                    (parquetCodec @CleanSchema)
                    rawAsset
                    cleanTransform
                    & withChecks
                        [ checkNonEmpty
                        , checkUnique @"id"
                        , checkBetween @"scaled" (0.0 :: Double) 100.0
                        , checkAcceptedValues @"city" ["CDMX", "Monterrey", "Guadalajara"]
                        ]
            -- Diamond: summary depends on both raw and clean
            joinedAsset =
                zipAsset
                    (assetKey "marts" "summary")
                    "v1"
                    (parquetCodec @CleanSchema)
                    rawAsset
                    cleanAsset
                    (\_ c -> c)
            p = pipeline "test_pipeline" [someAsset joinedAsset]

        store <- parquetCasStore (tmpDir </> "cas")
        let cfg = (defaultRunConfig store){rcObserver = silentObserver}

        -- First run: rawAsset should execute ONCE despite diamond DAG
        res1 <- runPipeline cfg p
        case res1 of
            Left err -> assertFailure ("First run failed: " <> T.unpack (renderFlowError err))
            Right summary1 -> do
                nCalls <- readIORef srcCalls
                assertEqual "diamond upstream executes once" 1 nCalls
                assertEqual
                    "3 assets materialized"
                    3
                    (M.size (summaryMaterializations summary1))
                assertBool "clean not cache hit on run 1" $
                    not
                        (matCacheHit (summaryMaterializations summary1 M.! assetKey "staging" "clean"))

        -- Second run: all 3 assets should be Parquet CAS hits; srcCalls stays 1
        res2 <- runPipeline cfg p
        case res2 of
            Left err -> assertFailure ("Second run failed: " <> T.unpack (renderFlowError err))
            Right summary2 -> do
                nCalls <- readIORef srcCalls
                assertEqual "source not re-run on cache hit" 1 nCalls
                assertBool "summary is cache hit on run 2" $
                    matCacheHit (summaryMaterializations summary2 M.! assetKey "marts" "summary")

        -- Bumping cleanAsset version invalidates clean + summary, but raw stays
        let cleanV2 = cleanAsset & withVersion "v2"
            joinedV2 =
                zipAsset
                    (assetKey "marts" "summary")
                    "v1"
                    (parquetCodec @CleanSchema)
                    rawAsset
                    cleanV2
                    (\_ c -> c)
            p2 = pipeline "test_pipeline" [someAsset joinedV2]
        res3 <- runPipeline cfg p2
        case res3 of
            Left err -> assertFailure ("Third run failed: " <> T.unpack (renderFlowError err))
            Right summary3 -> do
                nCalls <- readIORef srcCalls
                assertEqual "raw still cached when clean bumps version" 1 nCalls
                assertBool "raw is cache hit" $
                    matCacheHit (summaryMaterializations summary3 M.! assetKey "raw" "readings")
                assertBool "clean recomputed on v2" $
                    not
                        (matCacheHit (summaryMaterializations summary3 M.! assetKey "staging" "clean"))
                assertBool "downstream summary invalidated by upstream v2" $
                    not
                        (matCacheHit (summaryMaterializations summary3 M.! assetKey "marts" "summary"))

testCheckFailure :: Test
testCheckFailure = TestCase $ do
    store <- memoryStore
    let badAsset =
            sourceAsset
                (assetKey "raw" "bad")
                "v1"
                (parquetCodec @RawSchema)
                (const mkSampleRaw)
                & withCheck (checkBetween @"val" (0.0 :: Double) 100.0) -- -5.0
        cfg = (defaultRunConfig store){rcObserver = silentObserver}
    res <- materialize cfg badAsset
    case res of
        Left (CheckFailed k _) -> assertEqual "failed asset key" (assetKey "raw" "bad") k
        other -> assertFailure ("Expected CheckFailed, got: " <> show (fmap snd other))

testStaticExportsAndDagsterPipes :: Test
testStaticExportsAndDagsterPipes = TestCase $
    withSystemTempDirectory "df-flow-pipes" $ \tmpDir -> do
        let rawAsset =
                sourceAsset
                    (assetKey "raw" "readings")
                    "v1"
                    (parquetCodec @RawSchema)
                    (const mkSampleRaw)
                    & withPartitioned True
            cleanAsset =
                mapAsset
                    (assetKey "staging" "clean")
                    "v1"
                    (parquetCodec @CleanSchema)
                    rawAsset
                    cleanTransform
                    & withCheck checkNonEmpty
            p = pipeline "air_test" [someAsset cleanAsset]

        -- Static exports (pure, zero IO)
        let mermaid = toMermaid p
            manifest = toManifestJson p
        assertBool "mermaid has flowchart LR" ("flowchart LR" `T.isInfixOf` mermaid)
        assertBool
            "mermaid has edge"
            ("raw_readings --> staging_clean" `T.isInfixOf` mermaid)
        assertBool
            "manifest has pipeline name"
            ("\"pipeline\":\"air_test\"" `T.isInfixOf` manifest)
        assertBool
            "manifest has schema_hash"
            ("\"schema_hash\":" `T.isInfixOf` manifest)

        -- Dagster Pipes observer writes JSONL messages
        let msgFile = tmpDir </> "pipes_messages.jsonl"
        setEnv "DAGSTER_PIPES_MESSAGES_PATH" msgFile
        pipesObs <- dagsterPipesObserver
        unsetEnv "DAGSTER_PIPES_MESSAGES_PATH"

        store <- memoryStore
        let cfg =
                (defaultRunConfig store)
                    { rcObserver = pipesObs
                    , rcPartition = monthlyPartition 2024 1
                    }
        res <- runPipeline cfg p
        case res of
            Left err -> assertFailure ("Pipes run failed: " <> T.unpack (renderFlowError err))
            Right _ -> do
                txt <- TIO.readFile msgFile
                assertBool
                    "pipes emitted materialization"
                    ("report_asset_materialization" `T.isInfixOf` txt)
                assertBool "pipes emitted asset check" ("report_asset_check" `T.isInfixOf` txt)

main :: IO ()
main = do
    testCounts <-
        runTestTT $
            TestList
                [ TestLabel "diamond_and_parquet_cas" testDiamondAndParquetCas
                , TestLabel "check_failure" testCheckFailure
                , TestLabel "static_exports_and_dagster_pipes" testStaticExportsAndDagsterPipes
                ]
    Control.Monad.when (errors testCounts + failures testCounts > 0) exitFailure
