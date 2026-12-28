{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Pluggable Content-Addressed Storage (CAS) backends and artifact codecs.
module DataFrame.Flow.Store (
    -- * Artifact codecs
    Codec (..),
    parquetCodec,
    untypedParquetCodec,
    inMemoryOnlyCodec,

    -- * Storage backends
    Store (..),
    parquetCasStore,
    memoryStore,
    noCacheStore,
) where

import Data.Dynamic (Dynamic, fromDynamic, toDyn)
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import Data.Typeable (Typeable)
import System.Directory (createDirectoryIfMissing, doesFileExist, renameFile)
import System.FilePath ((</>))

import qualified DataFrame.IO.Parquet as UParquet
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Typed.Core as TCore
import qualified DataFrame.Typed.IO.Parquet as TParquet
import DataFrame.Typed.Operations (nColumns, nRows)
import qualified DataFrame.Typed.Operations as TOps
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Flow.Types (
    AssetKey (..),
    schemaColumnPairs,
    schemaFingerprint,
 )

-- | Describes how an asset artifact @a@ is serialized to\/from disk and
data Codec a = Codec
    { codecWrite :: FilePath -> a -> IO ()
    , codecRead :: FilePath -> IO a
    , codecExt :: !String
    , codecSchema :: ![(Text, Text)]
    , codecSchemaHash :: !Text
    , codecDimensions :: a -> (Maybe Int, Maybe Int)
    , codecPreview :: a -> Maybe Text
    }

-- | Parquet codec for a schema-typed 'TypedDataFrame'. Automatically embeds the
parquetCodec :: forall cols. (KnownSchema cols) => Codec (TypedDataFrame cols)
parquetCodec =
    Codec
        { codecWrite = TParquet.writeParquet
        , codecRead = TParquet.readParquet @cols
        , codecExt = ".parquet"
        , codecSchema = schemaColumnPairs @cols
        , codecSchemaHash = schemaFingerprint @cols
        , codecDimensions = \df -> (Just (nRows df), Just (nColumns df))
        , codecPreview = Just . TCore.toMarkdown . TOps.take 10
        }

-- | Parquet codec for an untyped 'D.DataFrame'.
untypedParquetCodec :: Codec D.DataFrame
untypedParquetCodec =
    Codec
        { codecWrite = UParquet.writeParquet
        , codecRead = UParquet.readParquet
        , codecExt = ".parquet"
        , codecSchema = []
        , codecSchemaHash = "untyped"
        , codecDimensions = \df ->
            let (r, c) = D.dataframeDimensions df
             in (Just r, Just c)
        , codecPreview = Just . D.toMarkdown
        }

-- | Non-persistent codec for assets that only live in memory (e.g.
inMemoryOnlyCodec :: Text -> Codec a
inMemoryOnlyCodec tag =
    Codec
        { codecWrite = \_ _ -> pure ()
        , codecRead = \_ -> fail ("inMemoryOnlyCodec cannot read from disk: " <> T.unpack tag)
        , codecExt = ".mem"
        , codecSchema = []
        , codecSchemaHash = tag
        , codecDimensions = const (Nothing, Nothing)
        , codecPreview = const Nothing
        }

-- | Pluggable Content-Addressed Storage backend.
data Store = Store
    { storeLookup ::
        forall a.
        (Typeable a) => AssetKey -> Text -> Codec a -> IO (Maybe a)
    , storeWrite ::
        forall a.
        (Typeable a) => AssetKey -> Text -> Codec a -> a -> IO (Maybe FilePath)
    }

-- | Content-addressed Parquet store rooted at @rootDir@. Writes atomically
parquetCasStore :: FilePath -> IO Store
parquetCasStore rootDir = do
    createDirectoryIfMissing True rootDir
    pure
        Store
            { storeLookup = \key cacheKey codec -> do
                let path = artifactPath rootDir key cacheKey (codecExt codec)
                exists <- doesFileExist path
                if exists
                    then Just <$> codecRead codec path
                    else pure Nothing
            , storeWrite = \key cacheKey codec val -> do
                let dir = assetDir rootDir key
                    path = artifactPath rootDir key cacheKey (codecExt codec)
                    tmpPath = path <> ".tmp"
                createDirectoryIfMissing True dir
                codecWrite codec tmpPath val
                renameFile tmpPath path
                pure (Just path)
            }
  where
    assetDir root (AssetKey ns nm)
        | T.null ns = root </> sanitize nm
        | otherwise = root </> sanitize ns </> sanitize nm
    artifactPath root key cacheKey ext =
        assetDir root key </> (T.unpack cacheKey <> ext)
    sanitize = T.unpack . T.map (\c -> if c == '/' || c == ' ' then '_' else c)

-- | Pure in-memory CAS store backed by an 'IORef' — ideal for cloud-free tests.
memoryStore :: IO Store
memoryStore = do
    ref <- newIORef (M.empty :: M.Map (AssetKey, Text) Dynamic)
    pure
        Store
            { storeLookup = \key cacheKey _ -> do
                m <- readIORef ref
                pure (M.lookup (key, cacheKey) m >>= fromDynamic)
            , storeWrite = \key cacheKey _ val -> do
                modifyIORef' ref (M.insert (key, cacheKey) (toDyn val))
                pure Nothing
            }

-- | No-op store that never caches (every run recomputes all stages).
noCacheStore :: Store
noCacheStore =
    Store
        { storeLookup = \_ _ _ -> pure Nothing
        , storeWrite = \_ _ _ _ -> pure Nothing
        }
