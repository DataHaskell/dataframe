{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Observers for console logging and Dagster Pipes integration.
module DataFrame.Flow.Observer (
    Observer (..),
    silentObserver,
    consoleObserver,
    combineObservers,
    filterObserverAssets,

    -- * Dagster Pipes protocol
    dagsterPipesObserver,
    readDagsterPartition,
) where

import qualified Codec.Compression.Zlib as Zlib
import Control.Exception (SomeException, try)
import Control.Monad (when)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BL
import Data.Char (isAsciiLower, isAsciiUpper, isDigit, ord)
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Text.IO as TIO
import System.Environment (lookupEnv)
import System.IO (IOMode (AppendMode), hFlush, stdout, withFile)

import DataFrame.Flow.Types (
    AssetKey (..),
    CheckResult (..),
    FlowError,
    MaterializationMeta (..),
    PartitionKey (..),
    jsonBool,
    jsonDouble,
    jsonInt,
    jsonObject,
    jsonString,
    renderAssetKey,
    renderFlowError,
    renderPartitionKey,
 )

-- | Lifecycle hooks invoked during pipeline execution.
data Observer = Observer
    { obsOnStart :: AssetKey -> PartitionKey -> IO ()
    , obsOnCacheHit :: MaterializationMeta -> IO ()
    , obsOnMaterialized :: MaterializationMeta -> IO ()
    , obsOnCheck :: AssetKey -> CheckResult -> IO ()
    , obsOnError :: FlowError -> IO ()
    , obsOnClose :: IO ()
    }

-- | No-op observer.
silentObserver :: Observer
silentObserver =
    Observer
        { obsOnStart = \_ _ -> pure ()
        , obsOnCacheHit = \_ -> pure ()
        , obsOnMaterialized = \_ -> pure ()
        , obsOnCheck = \_ _ -> pure ()
        , obsOnError = \_ -> pure ()
        , obsOnClose = pure ()
        }

-- | Human-readable stdout observer.
consoleObserver :: Observer
consoleObserver =
    Observer
        { obsOnStart = \k p ->
            putLine
                ("[start] " <> renderAssetKey k <> " (partition=" <> renderPartitionKey p <> ")")
        , obsOnCacheHit = \m ->
            putLine
                ( "[cache-hit] "
                    <> renderAssetKey (matKey m)
                    <> formatDims m
                    <> " key="
                    <> matCacheKey m
                )
        , obsOnMaterialized = \m ->
            putLine
                ( "[materialized] "
                    <> renderAssetKey (matKey m)
                    <> formatDims m
                    <> " ("
                    <> T.pack (show (round (matDurationMs m) :: Int))
                    <> " ms)"
                )
        , obsOnCheck = \k r ->
            let tag = if checkPassed r then "[check PASS] " else "[check FAIL] "
             in putLine
                    (tag <> renderAssetKey k <> " :: " <> checkName r <> " — " <> checkMessage r)
        , obsOnError = \err ->
            putLine ("[error] " <> renderFlowError err)
        , obsOnClose = pure ()
        }
  where
    putLine t = TIO.putStrLn t >> hFlush stdout
    formatDims m = case (matRows m, matCols m) of
        (Just r, Just c) -> " [" <> T.pack (show r) <> "x" <> T.pack (show c) <> "]"
        _ -> ""

-- | Fan out events to two observers.
combineObservers :: Observer -> Observer -> Observer
combineObservers a b =
    Observer
        { obsOnStart = \k p -> obsOnStart a k p >> obsOnStart b k p
        , obsOnCacheHit = \m -> obsOnCacheHit a m >> obsOnCacheHit b m
        , obsOnMaterialized = \m -> obsOnMaterialized a m >> obsOnMaterialized b m
        , obsOnCheck = \k r -> obsOnCheck a k r >> obsOnCheck b k r
        , obsOnError = \e -> obsOnError a e >> obsOnError b e
        , obsOnClose = obsOnClose a >> obsOnClose b
        }

-- | Restrict an 'Observer' so materialization and check events are only
filterObserverAssets :: [AssetKey] -> Observer -> Observer
filterObserverAssets allowed obs =
    obs
        { obsOnCacheHit = \m -> when (matKey m `elem` allowed) $ obsOnCacheHit obs m
        , obsOnMaterialized = \m -> when (matKey m `elem` allowed) $ obsOnMaterialized obs m
        , obsOnCheck = \k r -> when (k `elem` allowed) $ obsOnCheck obs k r
        }

-- | Read partition key from @DAGSTER_PIPES_PARTITION_KEY@ (or
readDagsterPartition :: IO (Maybe PartitionKey)
readDagsterPartition = do
    m1 <- lookupEnv "DAGSTER_PIPES_PARTITION_KEY"
    case m1 of
        Just s | not (null s) -> pure (Just (PartitionKey (T.pack s)))
        _ -> do
            m2 <- lookupEnv "PARTITION_KEY"
            pure $ case m2 of
                Just s | not (null s) -> Just (PartitionKey (T.pack s))
                _ -> Nothing

-- | Dagster Pipes observer. Supports both direct
dagsterPipesObserver :: IO Observer
dagsterPipesObserver = do
    mPath <- resolvePipesMessagePath
    case mPath of
        Nothing -> pure silentObserver
        Just msgPath -> do
            emit msgPath "opened" [("extras", jsonObject [])]
            pure
                Observer
                    { obsOnStart = \k p ->
                        emit
                            msgPath
                            "log"
                            [ ("level", jsonString "INFO")
                            ,
                                ( "message"
                                , jsonString
                                    ("Starting " <> renderAssetKey k <> " (" <> renderPartitionKey p <> ")")
                                )
                            ]
                    , obsOnCacheHit = emitMaterialization msgPath
                    , obsOnMaterialized = emitMaterialization msgPath
                    , obsOnCheck = \k r ->
                        emit
                            msgPath
                            "report_asset_check"
                            [ ("asset_key", jsonString (renderAssetKey k))
                            , ("check_name", jsonString (checkName r))
                            , ("passed", jsonBool (checkPassed r))
                            , ("severity", jsonString "ERROR")
                            ,
                                ( "metadata"
                                , jsonObject $
                                    ("message", typedMeta "text" (jsonString (checkMessage r)))
                                        : [ (mk, typedMeta "text" (jsonString mv))
                                          | (mk, mv) <- M.toList (checkMetadata r)
                                          ]
                                )
                            ]
                    , obsOnError = \err ->
                        emit
                            msgPath
                            "log"
                            [ ("level", jsonString "ERROR")
                            , ("message", jsonString (renderFlowError err))
                            ]
                    , obsOnClose =
                        emit msgPath "closed" []
                    }
  where
    emit :: FilePath -> Text -> [(Text, Text)] -> IO ()
    emit path method params =
        let line =
                jsonObject
                    [ ("__dagster_pipes_version", jsonString "0.1")
                    , ("method", jsonString method)
                    , ("params", jsonObject params)
                    ]
         in withFile path AppendMode $ \h -> do
                TIO.hPutStrLn h line
                hFlush h

    emitMaterialization path m =
        let baseMeta =
                [ ("cache_hit", typedMeta "bool" (jsonBool (matCacheHit m)))
                , ("cache_key", typedMeta "text" (jsonString (matCacheKey m)))
                , ("duration_ms", typedMeta "float" (jsonDouble (matDurationMs m)))
                ]
                    ++ maybe [] (\r -> [("row_count", typedMeta "int" (jsonInt r))]) (matRows m)
                    ++ maybe [] (\c -> [("column_count", typedMeta "int" (jsonInt c))]) (matCols m)
                    ++ maybe [] (\md -> [("preview", typedMeta "md" (jsonString md))]) (matPreview m)
                    ++ [(k, typedMeta "text" (jsonString v)) | (k, v) <- M.toList (matExtra m)]
         in emit
                path
                "report_asset_materialization"
                [ ("asset_key", jsonString (renderAssetKey (matKey m)))
                , ("metadata", jsonObject baseMeta)
                , ("data_version", jsonString (matCacheKey m))
                ]

    typedMeta :: Text -> Text -> Text
    typedMeta ty raw =
        jsonObject [("raw_value", raw), ("type", jsonString ty)]

-- | Resolve the Dagster Pipes messages file path from environment variables.
resolvePipesMessagePath :: IO (Maybe FilePath)
resolvePipesMessagePath = do
    direct <- lookupEnv "DAGSTER_PIPES_MESSAGES_PATH"
    case direct of
        Just p | not (null p) -> pure (Just p)
        _ -> do
            raw <- lookupEnv "DAGSTER_PIPES_MESSAGES"
            case raw of
                Nothing -> pure Nothing
                Just s ->
                    case extractPathFromJson (T.pack s) of
                        Just p -> pure (Just p)
                        Nothing -> decodeZlibB64Path s
  where
    decodeZlibB64Path :: String -> IO (Maybe FilePath)
    decodeZlibB64Path s = do
        res <- try $ do
            let rawBytes = base64Decode s
                inflated = BL.toStrict (Zlib.decompress (BL.fromStrict rawBytes))
            pure (extractPathFromJson (TE.decodeUtf8 inflated))
        case res of
            Left (_ :: SomeException) -> pure Nothing
            Right mp -> pure mp

    extractPathFromJson :: Text -> Maybe FilePath
    extractPathFromJson t =
        case T.breakOn "\"path\"" t of
            (_, rest)
                | T.null rest -> Nothing
                | otherwise ->
                    let afterColon = T.dropWhile (\c -> c == ':' || c == ' ') (T.drop 6 rest)
                     in case T.uncons afterColon of
                            Just ('"', body) -> Just (T.unpack (T.takeWhile (/= '"') body))
                            _ -> Nothing

-- | Minimal RFC 4648 base64 decoder (zero external dependencies).
base64Decode :: String -> BS.ByteString
base64Decode = BS.pack . go . filter (`notElem` ("\r\n \t" :: String))
  where
    go [] = []
    go [a, b, '=', '='] =
        let x = val a
            y = val b
         in [fromIntegral ((x `shiftL` 2) .|. (y `shiftR` 4))]
    go [a, b, c, '='] =
        let x = val a
            y = val b
            z = val c
         in [ fromIntegral ((x `shiftL` 2) .|. (y `shiftR` 4))
            , fromIntegral (((y .&. 0x0f) `shiftL` 4) .|. (z `shiftR` 2))
            ]
    go (a : b : c : d : rest) =
        let x = val a
            y = val b
            z = val c
            w = val d
         in fromIntegral ((x `shiftL` 2) .|. (y `shiftR` 4))
                : fromIntegral (((y .&. 0x0f) `shiftL` 4) .|. (z `shiftR` 2))
                : fromIntegral (((z .&. 0x03) `shiftL` 6) .|. w)
                : go rest
    go _ = []

    val :: Char -> Int
    val c
        | isAsciiUpper c = ord c - ord 'A'
        | isAsciiLower c = ord c - ord 'a' + 26
        | isDigit c = ord c - ord '0' + 52
        | c == '+' = 62
        | c == '/' = 63
        | otherwise = 0
