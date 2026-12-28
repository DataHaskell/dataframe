{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Typed asset DAG construction, static inspection, Mermaid export, and
module DataFrame.Flow.DAG (
    -- * Typed Asset DAG
    Asset (..),
    AssetSpec (..),
    SomeAsset (..),
    Pipeline (..),

    -- * Smart constructors
    sourceAsset,
    mapAsset,
    mapAssetIO,
    zipAsset,
    zipAssetIO,

    -- * Modifiers
    withDescription,
    withGroup,
    withVersion,
    withPartitioned,
    withCheck,
    withChecks,
    withSink,

    -- * Pipeline assembly
    pipeline,
    someAsset,
    assetKeyOf,
    assetMetaOf,

    -- * Static inspection (pure, zero IO)
    assetGraph,
    toMermaid,
    toManifestJson,
) where

import qualified Data.Map.Strict as M
import qualified Data.Set as S
import Data.Text (Text)
import qualified Data.Text as T
import Data.Typeable (Typeable)

import DataFrame.Flow.Store (Codec (..))
import DataFrame.Flow.Types (
    AssetCheck (..),
    AssetKey (..),
    AssetMeta (..),
    PartitionKey,
    jsonArray,
    jsonBool,
    jsonObject,
    jsonString,
    renderAssetKey,
 )

-- | Common metadata and hooks attached to every 'Asset'.
data AssetSpec a = AssetSpec
    { specKey :: !AssetKey
    , specDescription :: !Text
    , specGroup :: !Text
    , specVersion :: !Text
    , specPartitioned :: !Bool
    , specCodec :: !(Codec a)
    , specChecks :: ![AssetCheck a]
    , specSinks :: ![PartitionKey -> a -> IO ()]
    }

-- | A statically typed asset node in a data pipeline DAG. Upstream dependencies
data Asset a where
    SourceAsset ::
        (Typeable a) =>
        AssetSpec a ->
        (PartitionKey -> IO a) ->
        Asset a
    MapAsset ::
        (Typeable a, Typeable b) =>
        AssetSpec b ->
        Asset a ->
        (a -> b) ->
        Asset b
    MapIOAsset ::
        (Typeable a, Typeable b) =>
        AssetSpec b ->
        Asset a ->
        (PartitionKey -> a -> IO b) ->
        Asset b
    ZipAsset ::
        (Typeable a, Typeable b, Typeable c) =>
        AssetSpec c ->
        Asset a ->
        Asset b ->
        (a -> b -> c) ->
        Asset c
    ZipIOAsset ::
        (Typeable a, Typeable b, Typeable c) =>
        AssetSpec c ->
        Asset a ->
        Asset b ->
        (PartitionKey -> a -> b -> IO c) ->
        Asset c

-- | Existentially wrapped asset for heterogenous pipelines.
data SomeAsset = forall a. (Typeable a) => SomeAsset (Asset a)

-- | A named collection of terminal (or all) assets forming a pipeline.
data Pipeline = Pipeline
    { pipelineName :: !Text
    , pipelineAssets :: ![SomeAsset]
    }

-- | Wrap an 'Asset' into 'SomeAsset'.
someAsset :: (Typeable a) => Asset a -> SomeAsset
someAsset = SomeAsset

-- | Build a 'Pipeline' from a name and list of 'SomeAsset's.
pipeline :: Text -> [SomeAsset] -> Pipeline
pipeline = Pipeline

defaultSpec :: AssetKey -> Text -> Codec a -> AssetSpec a
defaultSpec k ver codec =
    AssetSpec
        { specKey = k
        , specDescription = ""
        , specGroup = assetNamespace k
        , specVersion = ver
        , specPartitioned = False
        , specCodec = codec
        , specChecks = []
        , specSinks = []
        }

-- | Define a root ingestion asset (reads from an API, S3, CSV, Parquet, etc.).
sourceAsset ::
    (Typeable a) =>
    AssetKey ->
    Text ->
    Codec a ->
    (PartitionKey -> IO a) ->
    Asset a
sourceAsset k ver codec = SourceAsset (defaultSpec k ver codec)

-- | Define a pure transformation asset with one upstream dependency. Ideal
mapAsset ::
    (Typeable a, Typeable b) =>
    AssetKey ->
    Text ->
    Codec b ->
    Asset a ->
    (a -> b) ->
    Asset b
mapAsset k ver codec = MapAsset (defaultSpec k ver codec)

-- | Define an effectful transformation asset with one upstream dependency.
mapAssetIO ::
    (Typeable a, Typeable b) =>
    AssetKey ->
    Text ->
    Codec b ->
    Asset a ->
    (PartitionKey -> a -> IO b) ->
    Asset b
mapAssetIO k ver codec = MapIOAsset (defaultSpec k ver codec)

-- | Define a pure transformation asset joining two upstream dependencies.
zipAsset ::
    (Typeable a, Typeable b, Typeable c) =>
    AssetKey ->
    Text ->
    Codec c ->
    Asset a ->
    Asset b ->
    (a -> b -> c) ->
    Asset c
zipAsset k ver codec = ZipAsset (defaultSpec k ver codec)

-- | Define an effectful transformation asset joining two upstream dependencies.
zipAssetIO ::
    (Typeable a, Typeable b, Typeable c) =>
    AssetKey ->
    Text ->
    Codec c ->
    Asset a ->
    Asset b ->
    (PartitionKey -> a -> b -> IO c) ->
    Asset c
zipAssetIO k ver codec = ZipIOAsset (defaultSpec k ver codec)

modifySpec :: (AssetSpec a -> AssetSpec a) -> Asset a -> Asset a
modifySpec f (SourceAsset s g) = SourceAsset (f s) g
modifySpec f (MapAsset s a g) = MapAsset (f s) a g
modifySpec f (MapIOAsset s a g) = MapIOAsset (f s) a g
modifySpec f (ZipAsset s a b g) = ZipAsset (f s) a b g
modifySpec f (ZipIOAsset s a b g) = ZipIOAsset (f s) a b g

specOf :: Asset a -> AssetSpec a
specOf (SourceAsset s _) = s
specOf (MapAsset s _ _) = s
specOf (MapIOAsset s _ _) = s
specOf (ZipAsset s _ _ _) = s
specOf (ZipIOAsset s _ _ _) = s

-- | Attach a human-readable description.
withDescription :: Text -> Asset a -> Asset a
withDescription d = modifySpec (\s -> s{specDescription = d})

-- | Override the logical asset group (shown in Dagster and Mermaid).
withGroup :: Text -> Asset a -> Asset a
withGroup g = modifySpec (\s -> s{specGroup = g})

-- | Override the asset version (invalidates CAS on change).
withVersion :: Text -> Asset a -> Asset a
withVersion v = modifySpec (\s -> s{specVersion = v})

-- | Mark an asset as partitioned (emitted in @manifest.json@ for Dagster).
withPartitioned :: Bool -> Asset a -> Asset a
withPartitioned p = modifySpec (\s -> s{specPartitioned = p})

-- | Attach a single runtime data-quality check.
withCheck :: AssetCheck a -> Asset a -> Asset a
withCheck c = modifySpec (\s -> s{specChecks = specChecks s ++ [c]})

-- | Attach multiple runtime data-quality checks.
withChecks :: [AssetCheck a] -> Asset a -> Asset a
withChecks cs = modifySpec (\s -> s{specChecks = specChecks s ++ cs})

-- | Attach a side-effecting sink (e.g., GCS archive, BigQuery load, Parquet
withSink :: (PartitionKey -> a -> IO ()) -> Asset a -> Asset a
withSink sink = modifySpec (\s -> s{specSinks = specSinks s ++ [sink]})

-- | Extract the 'AssetKey' of an 'Asset'.
assetKeyOf :: Asset a -> AssetKey
assetKeyOf = specKey . specOf

-- | Extract static 'AssetMeta' for a single 'Asset'.
assetMetaOf :: Asset a -> AssetMeta
assetMetaOf asset =
    let s = specOf asset
        c = specCodec s
        deps = case asset of
            SourceAsset _ _ -> []
            MapAsset _ a _ -> [assetKeyOf a]
            MapIOAsset _ a _ -> [assetKeyOf a]
            ZipAsset _ a b _ -> [assetKeyOf a, assetKeyOf b]
            ZipIOAsset _ a b _ -> [assetKeyOf a, assetKeyOf b]
     in AssetMeta
            { metaKey = specKey s
            , metaDescription = specDescription s
            , metaGroup = specGroup s
            , metaVersion = specVersion s
            , metaSchema = codecSchema c
            , metaSchemaHash = codecSchemaHash c
            , metaDeps = deps
            , metaChecks = map acName (specChecks s)
            , metaPartitioned = specPartitioned s
            }

-- | Collect all assets reachable from a 'Pipeline' in topological order
assetGraph :: Pipeline -> [AssetMeta]
assetGraph (Pipeline _ roots) =
    reverse (fst (foldl visitSome ([], S.empty) roots))
  where
    visitSome acc (SomeAsset a) = visit acc a

    visit ::
        ([AssetMeta], S.Set AssetKey) -> Asset a -> ([AssetMeta], S.Set AssetKey)
    visit (metas, seen) a
        | S.member k seen = (metas, seen)
        | otherwise =
            let (metas', seen') = case a of
                    SourceAsset _ _ -> (metas, seen)
                    MapAsset _ u _ -> visit (metas, seen) u
                    MapIOAsset _ u _ -> visit (metas, seen) u
                    ZipAsset _ u1 u2 _ -> visit (visit (metas, seen) u1) u2
                    ZipIOAsset _ u1 u2 _ -> visit (visit (metas, seen) u1) u2
             in (assetMetaOf a : metas', S.insert k seen')
      where
        k = assetKeyOf a

-- | Export a Mermaid flowchart visualizing the pipeline's lineage, groups
toMermaid :: Pipeline -> Text
toMermaid p =
    let metas = assetGraph p
        byGroup =
            M.toList $
                M.fromListWith (++) [(metaGroup m, [m]) | m <- metas]
        subgraphs = concatMap renderGroup byGroup
        edges =
            [ "    " <> nodeId dep <> " --> " <> nodeId (metaKey m)
            | m <- metas
            , dep <- metaDeps m
            ]
     in T.unlines (["flowchart LR"] ++ subgraphs ++ edges)
  where
    nodeId k =
        T.map
            (\c -> if c == '/' || c == '-' || c == ' ' then '_' else c)
            (renderAssetKey k)
    renderGroup (grp, ms) =
        let gLabel = if T.null grp then "default" else grp
            nodes =
                [ "        "
                    <> nodeId (metaKey m)
                    <> "[\""
                    <> assetName (metaKey m)
                    <> " ("
                    <> T.pack (show (length (metaSchema m)))
                    <> " cols, "
                    <> T.pack (show (length (metaChecks m)))
                    <> " checks)\"]"
                | m <- ms
                ]
         in ["    subgraph " <> gLabel] ++ nodes ++ ["    end"]

-- | Export a @manifest.json@ describing the entire typed pipeline. Designed
toManifestJson :: Pipeline -> Text
toManifestJson p =
    jsonObject
        [ ("pipeline", jsonString (pipelineName p))
        , ("format_version", jsonString "1.0")
        , ("assets", jsonArray (map metaToJson (assetGraph p)))
        ]
  where
    metaToJson m =
        jsonObject
            [
                ( "key"
                , jsonArray
                    [jsonString (assetNamespace (metaKey m)), jsonString (assetName (metaKey m))]
                )
            , ("key_string", jsonString (renderAssetKey (metaKey m)))
            , ("description", jsonString (metaDescription m))
            , ("group", jsonString (metaGroup m))
            , ("version", jsonString (metaVersion m))
            , ("partitioned", jsonBool (metaPartitioned m))
            , ("schema_hash", jsonString (metaSchemaHash m))
            ,
                ( "schema"
                , jsonArray
                    [ jsonObject [("name", jsonString n), ("type", jsonString ty)]
                    | (n, ty) <- metaSchema m
                    ]
                )
            , ("deps", jsonArray (map (jsonString . renderAssetKey) (metaDeps m)))
            , ("checks", jsonArray (map jsonString (metaChecks m)))
            ]
