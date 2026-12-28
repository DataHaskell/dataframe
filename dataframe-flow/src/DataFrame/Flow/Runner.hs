{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Execution engine with diamond-DAG memoization, optional parallel
module DataFrame.Flow.Runner (
    RunConfig (..),
    defaultRunConfig,
    RunSummary (..),
    materialize,
    runPipeline,
    runCli,
) where

import Control.Concurrent.Async (concurrently)
import Control.Concurrent.MVar (
    MVar,
    newEmptyMVar,
    newMVar,
    putMVar,
    readMVar,
    takeMVar,
 )
import Control.Exception (SomeException, try)
import Control.Monad (void)
import Data.Dynamic (Dynamic, fromDynamic, toDyn)
import Data.IORef (IORef, modifyIORef', newIORef, readIORef)
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.IO as TIO
import Data.Time.Clock (diffUTCTime, getCurrentTime)
import Data.Typeable (Typeable)
import System.Directory (createDirectoryIfMissing, renameFile)
import System.Environment (getArgs, lookupEnv)
import System.Exit (exitFailure)
import System.FilePath (takeDirectory, (</>))

import DataFrame.Flow.DAG (
    Asset (..),
    AssetSpec (..),
    Pipeline (..),
    SomeAsset (..),
    assetGraph,
    assetKeyOf,
    toManifestJson,
    toMermaid,
 )
import DataFrame.Flow.Observer (
    Observer (..),
    combineObservers,
    consoleObserver,
    dagsterPipesObserver,
    filterObserverAssets,
    readDagsterPartition,
 )
import DataFrame.Flow.Store (Codec (..), Store (..), parquetCasStore)
import DataFrame.Flow.Types (
    AssetCheck (..),
    AssetKey (..),
    AssetMeta (..),
    CheckResult (..),
    FlowError (..),
    MaterializationMeta (..),
    PartitionKey (..),
    combineHashes,
    parseAssetKey,
    renderAssetKey,
    renderPartitionKey,
 )

-- | Execution options for 'materialize' and 'runPipeline'.
data RunConfig = RunConfig
    { rcStore :: !Store
    , rcObserver :: !Observer
    , rcPartition :: !PartitionKey
    , rcForce :: !Bool
    , rcParallel :: !Bool
    , rcFailOnCheck :: !Bool
    , rcTargetAssets :: !(Maybe [AssetKey])
    , rcOutputDir :: !(Maybe FilePath)
    }

-- | Sensible defaults: parallel execution, fail on failed checks
defaultRunConfig :: Store -> RunConfig
defaultRunConfig store =
    RunConfig
        { rcStore = store
        , rcObserver = consoleObserver
        , rcPartition = Unpartitioned
        , rcForce = False
        , rcParallel = True
        , rcFailOnCheck = True
        , rcTargetAssets = Nothing
        , rcOutputDir = Nothing
        }

-- | Aggregated results from a pipeline run.
data RunSummary = RunSummary
    { summaryMaterializations :: !(M.Map AssetKey MaterializationMeta)
    , summaryChecks :: !(M.Map AssetKey [CheckResult])
    , summaryDurationMs :: !Double
    }
    deriving (Eq, Show)

data MemoEntry = MemoEntry !Dynamic !Text

data ExecState = ExecState
    { esMemo :: !(MVar (M.Map AssetKey (MVar (Either FlowError MemoEntry))))
    , esMats :: !(IORef (M.Map AssetKey MaterializationMeta))
    , esChecks :: !(IORef (M.Map AssetKey [CheckResult]))
    }

newExecState :: IO ExecState
newExecState =
    ExecState
        <$> newMVar M.empty
        <*> newIORef M.empty
        <*> newIORef M.empty

-- | Materialize a single typed 'Asset' (and all its upstream dependencies)
materialize ::
    (Typeable a) =>
    RunConfig ->
    Asset a ->
    IO (Either FlowError (a, RunSummary))
materialize cfg asset = do
    t0 <- getCurrentTime
    st <- newExecState
    res <- evalAsset cfg st asset
    t1 <- getCurrentTime
    mats <- readIORef (esMats st)
    chks <- readIORef (esChecks st)
    let dur = realToFrac (diffUTCTime t1 t0) * 1000.0
        summary = RunSummary mats chks dur
    case res of
        Left err -> do
            obsOnError (rcObserver cfg) err
            pure (Left err)
        Right (val, _) -> pure (Right (val, summary))

-- | Materialize all assets in a 'Pipeline' (or only @rcTargetAssets@ if set).
runPipeline :: RunConfig -> Pipeline -> IO (Either FlowError RunSummary)
runPipeline cfg (Pipeline _ roots) = do
    t0 <- getCurrentTime
    st <- newExecState
    let targets = case rcTargetAssets cfg of
            Nothing -> roots
            Just ks -> filter (\(SomeAsset a) -> assetKeyOf a `elem` ks) (allReachable roots)
    res <- case rcTargetAssets cfg of
        Just (k : _) | null targets -> pure (Left (AssetNotFound k))
        _ -> runList cfg st targets
    t1 <- getCurrentTime
    mats <- readIORef (esMats st)
    chks <- readIORef (esChecks st)
    let dur = realToFrac (diffUTCTime t1 t0) * 1000.0
    case res of
        Left err -> do
            obsOnError (rcObserver cfg) err
            pure (Left err)
        Right () -> pure (Right (RunSummary mats chks dur))
  where
    runList :: RunConfig -> ExecState -> [SomeAsset] -> IO (Either FlowError ())
    runList _ _ [] = pure (Right ())
    runList c st [SomeAsset a] = void <$> evalAsset c st a
    runList c st (SomeAsset a : rest)
        | rcParallel c = do
            (r1, r2) <- concurrently (evalAsset c st a) (runList c st rest)
            case (r1, r2) of
                (Left e, _) -> pure (Left e)
                (_, Left e) -> pure (Left e)
                (Right _, Right ()) -> pure (Right ())
        | otherwise = do
            r1 <- evalAsset c st a
            case r1 of
                Left e -> pure (Left e)
                Right _ -> runList c st rest

    allReachable :: [SomeAsset] -> [SomeAsset]
    allReachable = snd . foldl collect (M.empty, [])
      where
        collect acc (SomeAsset a) = collectA acc a
        collectA ::
            (Typeable a) =>
            (M.Map AssetKey (), [SomeAsset]) -> Asset a -> (M.Map AssetKey (), [SomeAsset])
        collectA (seen, out) a
            | M.member k seen = (seen, out)
            | otherwise =
                let (seen', out') = case a of
                        SourceAsset _ _ -> (seen, out)
                        MapAsset _ u _ -> collectA (seen, out) u
                        MapIOAsset _ u _ -> collectA (seen, out) u
                        ZipAsset _ u1 u2 _ -> collectA (collectA (seen, out) u1) u2
                        ZipIOAsset _ u1 u2 _ -> collectA (collectA (seen, out) u1) u2
                 in (M.insert k () seen', out' ++ [SomeAsset a])
          where
            k = assetKeyOf a

-- | Evaluate an asset with diamond-DAG memoization (each 'AssetKey' executes at
evalAsset ::
    forall a.
    (Typeable a) =>
    RunConfig ->
    ExecState ->
    Asset a ->
    IO (Either FlowError (a, Text))
evalAsset cfg st asset = do
    let key = assetKeyOf asset
    mMap <- takeMVar (esMemo st)
    case M.lookup key mMap of
        Just slot -> do
            putMVar (esMemo st) mMap
            res <- readMVar slot
            pure (res >>= decodeMemo key)
        Nothing -> do
            slot <- newEmptyMVar
            putMVar (esMemo st) (M.insert key slot mMap)
            res <- computeAsset cfg st asset
            let encoded = fmap (\(v, ck) -> MemoEntry (toDyn v) ck) res
            putMVar slot encoded
            pure res
  where
    decodeMemo :: AssetKey -> MemoEntry -> Either FlowError (a, Text)
    decodeMemo k (MemoEntry dyn ck) =
        case fromDynamic dyn of
            Just v -> Right (v, ck)
            Nothing -> Left (ExecutionError k "internal type mismatch in memo cache")

computeAsset ::
    forall a.
    (Typeable a) =>
    RunConfig ->
    ExecState ->
    Asset a ->
    IO (Either FlowError (a, Text))
computeAsset cfg st asset = case asset of
    SourceAsset spec ioFn ->
        runNode cfg st spec [] (ioFn (rcPartition cfg))
    MapAsset spec up fn -> do
        uRes <- evalAsset cfg st up
        case uRes of
            Left err -> pure (Left err)
            Right (uVal, uKey) ->
                runNode cfg st spec [uKey] (pure (fn uVal))
    MapIOAsset spec up ioFn -> do
        uRes <- evalAsset cfg st up
        case uRes of
            Left err -> pure (Left err)
            Right (uVal, uKey) ->
                runNode cfg st spec [uKey] (ioFn (rcPartition cfg) uVal)
    ZipAsset spec up1 up2 fn -> do
        (r1, r2) <- evalPair cfg st up1 up2
        case (r1, r2) of
            (Left e, _) -> pure (Left e)
            (_, Left e) -> pure (Left e)
            (Right (v1, k1), Right (v2, k2)) ->
                runNode cfg st spec [k1, k2] (pure (fn v1 v2))
    ZipIOAsset spec up1 up2 ioFn -> do
        (r1, r2) <- evalPair cfg st up1 up2
        case (r1, r2) of
            (Left e, _) -> pure (Left e)
            (_, Left e) -> pure (Left e)
            (Right (v1, k1), Right (v2, k2)) ->
                runNode cfg st spec [k1, k2] (ioFn (rcPartition cfg) v1 v2)

evalPair ::
    (Typeable a, Typeable b) =>
    RunConfig ->
    ExecState ->
    Asset a ->
    Asset b ->
    IO (Either FlowError (a, Text), Either FlowError (b, Text))
evalPair cfg st a b
    | rcParallel cfg = concurrently (evalAsset cfg st a) (evalAsset cfg st b)
    | otherwise = do
        r1 <- evalAsset cfg st a
        case r1 of
            Left e -> pure (Left e, Left e)
            Right ok1 -> do
                r2 <- evalAsset cfg st b
                pure (Right ok1, r2)

runNode ::
    (Typeable a) =>
    RunConfig ->
    ExecState ->
    AssetSpec a ->
    [Text] ->
    IO a ->
    IO (Either FlowError (a, Text))
runNode cfg st spec upstreamKeys compute = do
    let key = specKey spec
        codec = specCodec spec
        part = if specPartitioned spec then rcPartition cfg else Unpartitioned
        cacheKey =
            combineHashes $
                [ renderAssetKey key
                , specVersion spec
                , codecSchemaHash codec
                , renderPartitionKey part
                ]
                    ++ upstreamKeys
        obs = rcObserver cfg

    obsOnStart obs key part
    t0 <- getCurrentTime

    -- 1. Check CAS unless --force
    cached <-
        if rcForce cfg
            then pure Nothing
            else storeLookup (rcStore cfg) key cacheKey codec

    case cached of
        Just val -> do
            let checkResults = map (`acRun` val) (specChecks spec)
            modifyIORef' (esChecks st) (M.insert key checkResults)
            mapM_ (obsOnCheck obs key) checkResults
            mOutPath <- writeConfiguredOutput cfg key part codec val
            t1 <- getCurrentTime
            let (mRows, mCols) = codecDimensions codec val
                extra = maybe M.empty (M.singleton "output_path" . T.pack) mOutPath
                meta =
                    MaterializationMeta
                        { matKey = key
                        , matPartition = part
                        , matRows = mRows
                        , matCols = mCols
                        , matCacheHit = True
                        , matCacheKey = cacheKey
                        , matDurationMs = realToFrac (diffUTCTime t1 t0) * 1000.0
                        , matPreview = codecPreview codec val
                        , matExtra = extra
                        }
            modifyIORef' (esMats st) (M.insert key meta)
            obsOnCacheHit obs meta
            pure (Right (val, cacheKey))
        Nothing -> do
            -- 2. Compute value
            eVal <- try compute
            case eVal of
                Left (ex :: SomeException) ->
                    pure (Left (ExecutionError key (T.pack (show ex))))
                Right val -> do
                    -- 3. Run checks
                    let checkResults = map (`acRun` val) (specChecks spec)
                        failed = filter (not . checkPassed) checkResults
                    modifyIORef' (esChecks st) (M.insert key checkResults)
                    mapM_ (obsOnCheck obs key) checkResults

                    if rcFailOnCheck cfg && not (null failed)
                        then pure (Left (CheckFailed key failed))
                        else do
                            -- 4. Persist to CAS and configured output dir
                            mPath <- storeWrite (rcStore cfg) key cacheKey codec val
                            mOutPath <- writeConfiguredOutput cfg key part codec val
                            -- 5. Run attached sinks
                            mapM_ (\sink -> sink part val) (specSinks spec)
                            t1 <- getCurrentTime
                            let (mRows, mCols) = codecDimensions codec val
                                extra =
                                    M.fromList $
                                        maybe [] (\p -> [("cache_path", T.pack p)]) mPath
                                            ++ maybe [] (\p -> [("output_path", T.pack p)]) mOutPath
                                meta =
                                    MaterializationMeta
                                        { matKey = key
                                        , matPartition = part
                                        , matRows = mRows
                                        , matCols = mCols
                                        , matCacheHit = False
                                        , matCacheKey = cacheKey
                                        , matDurationMs = realToFrac (diffUTCTime t1 t0) * 1000.0
                                        , matPreview = codecPreview codec val
                                        , matExtra = extra
                                        }
                            modifyIORef' (esMats st) (M.insert key meta)
                            obsOnMaterialized obs meta
                            pure (Right (val, cacheKey))

-- | Write a human-readable output file to @rcOutputDir@ if configured:

--   * Unpartitioned: @<outDir>/<namespace>/<name><ext>@
--   * Partitioned:   @<outDir>/<namespace>/<name>/<partition><ext>@
writeConfiguredOutput ::
    RunConfig ->
    AssetKey ->
    PartitionKey ->
    Codec a ->
    a ->
    IO (Maybe FilePath)
writeConfiguredOutput cfg key part codec val =
    case rcOutputDir cfg of
        Nothing -> pure Nothing
        Just outDir -> do
            let baseDir =
                    if T.null (assetNamespace key)
                        then outDir
                        else outDir </> T.unpack (assetNamespace key)
                outPath = case part of
                    Unpartitioned -> baseDir </> (T.unpack (assetName key) <> codecExt codec)
                    PartitionKey p -> baseDir </> T.unpack (assetName key) </> (T.unpack p <> codecExt codec)
                tmpPath = outPath <> ".tmp"
            createDirectoryIfMissing True (takeDirectory outPath)
            codecWrite codec tmpPath val
            renameFile tmpPath outPath
            pure (Just outPath)

-- * Ready-to-use CLI

data CliOpts = CliOpts
    { optPartition :: !(Maybe PartitionKey)
    , optAssets :: ![AssetKey]
    , optCacheDir :: !FilePath
    , optOutputDir :: !(Maybe FilePath)
    , optForce :: !Bool
    , optParallel :: !Bool
    }

-- | Zero-boilerplate CLI for any 'Pipeline'. Supports:

--   * @run [--partition KEY] [--asset NS/NAME] [--cache-dir DIR] [--force]
--   * @manifest@ — emits @manifest.json@ for Dagster / Airflow / docs
--   * @mermaid@ — emits a Mermaid lineage diagram
--   * @list@ — prints all assets, dependencies, and checks
runCli :: Pipeline -> IO ()
runCli p = do
    args <- getArgs
    case args of
        ("manifest" : _) -> TIO.putStrLn (toManifestJson p)
        ("mermaid" : _) -> TIO.putStrLn (toMermaid p)
        ("list" : _) ->
            mapM_ printMeta (assetGraph p)
        ("run" : rest) -> do
            let opts =
                    parseOpts rest (CliOpts Nothing [] ".dataframe-flow-cache" Nothing False True)
            envPart <- readDagsterPartition
            envOutDir <- lookupEnv "DATAFRAME_FLOW_OUTPUT_DIR"
            let part = case (optPartition opts, envPart) of
                    (Just x, _) -> x
                    (Nothing, Just x) -> x
                    (Nothing, Nothing) -> Unpartitioned
                outDir = case (optOutputDir opts, envOutDir) of
                    (Just d, _) -> Just d
                    (Nothing, Just d) | not (null d) -> Just d
                    _ -> Nothing
            store <- parquetCasStore (optCacheDir opts)
            rawPipesObs <- dagsterPipesObserver
            let pipesObs =
                    if null (optAssets opts)
                        then rawPipesObs
                        else filterObserverAssets (optAssets opts) rawPipesObs
            let cfg =
                    (defaultRunConfig store)
                        { rcObserver = combineObservers consoleObserver pipesObs
                        , rcPartition = part
                        , rcForce = optForce opts
                        , rcParallel = optParallel opts
                        , rcOutputDir = outDir
                        , rcTargetAssets =
                            if null (optAssets opts) then Nothing else Just (optAssets opts)
                        }
            res <- runPipeline cfg p
            obsOnClose (rcObserver cfg)
            case res of
                Left _ -> exitFailure
                Right summary ->
                    TIO.putStrLn $
                        "Done: "
                            <> T.pack (show (M.size (summaryMaterializations summary)))
                            <> " assets ("
                            <> T.pack (show (round (summaryDurationMs summary) :: Int))
                            <> " ms)"
        _ -> do
            TIO.putStrLn ("Pipeline: " <> pipelineName p)
            TIO.putStrLn "Usage:"
            TIO.putStrLn
                "  run [--partition KEY] [--asset NS/NAME] [--cache-dir DIR] [--force] [--sequential]"
            TIO.putStrLn "  manifest"
            TIO.putStrLn "  mermaid"
            TIO.putStrLn "  list"
  where
    printMeta m =
        TIO.putStrLn $
            renderAssetKey (metaKey m)
                <> " [v="
                <> metaVersion m
                <> ", cols="
                <> T.pack (show (length (metaSchema m)))
                <> ", checks="
                <> T.pack (show (length (metaChecks m)))
                <> ", deps="
                <> T.intercalate "," (map renderAssetKey (metaDeps m))
                <> "]"

    parseOpts [] acc = acc
    parseOpts ("--partition" : v : xs) acc =
        parseOpts xs acc{optPartition = Just (PartitionKey (T.pack v))}
    parseOpts ("--asset" : v : xs) acc =
        parseOpts xs acc{optAssets = optAssets acc ++ [parseAssetKey (T.pack v)]}
    parseOpts ("--cache-dir" : v : xs) acc =
        parseOpts xs acc{optCacheDir = v}
    parseOpts ("--output-dir" : v : xs) acc =
        parseOpts xs acc{optOutputDir = Just v}
    parseOpts ("--force" : xs) acc =
        parseOpts xs acc{optForce = True}
    parseOpts ("--sequential" : xs) acc =
        parseOpts xs acc{optParallel = False}
    parseOpts (_ : xs) acc = parseOpts xs acc
