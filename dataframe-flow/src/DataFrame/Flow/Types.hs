{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}

-- | Core types, hashing, schema fingerprinting, and asset check combinators for
module DataFrame.Flow.Types (
    -- * Asset identity & partitioning
    AssetKey (..),
    assetKey,
    renderAssetKey,
    parseAssetKey,
    PartitionKey (..),
    monthlyPartition,
    dailyPartition,
    renderPartitionKey,

    -- * Metadata & results
    AssetMeta (..),
    CheckResult (..),
    AssetCheck (..),
    MaterializationMeta (..),
    FlowError (..),
    renderFlowError,

    -- * Schema fingerprinting & hashing
    schemaFingerprint,
    schemaColumnPairs,
    fnv1a64Hex,
    combineHashes,

    -- * TypedDataFrame data-quality checks
    checkNonEmpty,
    checkUnique,
    checkBetween,
    checkAcceptedValues,
    checkAllRows,
    checkRowCountAtLeast,

    -- * Minimal RFC 8259 JSON encoding helpers
    jsonString,
    jsonObject,
    jsonArray,
    jsonBool,
    jsonInt,
    jsonDouble,
    jsonNull,
) where

import Data.Bits (xor)
import qualified Data.ByteString as BS
import Data.List (intercalate)
import qualified Data.Map.Strict as M
import Data.Proxy (Proxy (..))
import qualified Data.Set as S
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import Data.Word (Word64, Word8)
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import Numeric (showHex)

import DataFrame.Internal.Column (Columnable)
import DataFrame.Typed.Access (columnAsList)
import DataFrame.Typed.Operations (nRows)
import DataFrame.Typed.Schema (AssertPresent, KnownSchema (..), SafeLookup)
import DataFrame.Typed.Types (TypedDataFrame)

-- | Structured asset key (namespace + name), matching Dagster's @AssetKey@.
data AssetKey = AssetKey
    { assetNamespace :: !Text
    , assetName :: !Text
    }
    deriving (Eq, Ord, Show)

-- | Smart constructor for 'AssetKey'.
assetKey :: Text -> Text -> AssetKey
assetKey = AssetKey

-- | Render an 'AssetKey' as @namespace/name@ (or @name@ if namespace is empty).
renderAssetKey :: AssetKey -> Text
renderAssetKey (AssetKey ns n)
    | T.null ns = n
    | otherwise = ns <> "/" <> n

-- | Parse @namespace/name@ (or bare @name@) into an 'AssetKey'.
parseAssetKey :: Text -> AssetKey
parseAssetKey raw = case T.breakOn "/" raw of
    (a, b)
        | T.null b -> AssetKey "" a
        | otherwise -> AssetKey a (T.drop 1 b)

-- | Partition identifier for partitioned assets.
data PartitionKey
    = Unpartitioned
    | PartitionKey !Text
    deriving (Eq, Ord, Show)

-- | Build a Dagster-compatible monthly partition key (@YYYY-MM-01@).
monthlyPartition :: Int -> Int -> PartitionKey
monthlyPartition y m =
    PartitionKey (pad4 y <> "-" <> pad2 m <> "-01")
  where
    pad2 n = let s = T.pack (show n) in if T.length s < 2 then "0" <> s else s
    pad4 n = let s = T.pack (show n) in T.replicate (max 0 (4 - T.length s)) "0" <> s

-- | Build a Dagster-compatible daily partition key (@YYYY-MM-DD@).
dailyPartition :: Int -> Int -> Int -> PartitionKey
dailyPartition y m d =
    PartitionKey (pad4 y <> "-" <> pad2 m <> "-" <> pad2 d)
  where
    pad2 n = let s = T.pack (show n) in if T.length s < 2 then "0" <> s else s
    pad4 n = let s = T.pack (show n) in T.replicate (max 0 (4 - T.length s)) "0" <> s

-- | Render a 'PartitionKey' for cache keys and logging.
renderPartitionKey :: PartitionKey -> Text
renderPartitionKey Unpartitioned = "unpartitioned"
renderPartitionKey (PartitionKey p) = p

-- | Static metadata describing an asset node in a 'Pipeline'.
data AssetMeta = AssetMeta
    { metaKey :: !AssetKey
    , metaDescription :: !Text
    , metaGroup :: !Text
    , metaVersion :: !Text
    , metaSchema :: ![(Text, Text)]
    , metaSchemaHash :: !Text
    , metaDeps :: ![AssetKey]
    , metaChecks :: ![Text]
    , metaPartitioned :: !Bool
    }
    deriving (Eq, Show)

-- | Outcome of a single runtime data-quality check.
data CheckResult = CheckResult
    { checkName :: !Text
    , checkPassed :: !Bool
    , checkMessage :: !Text
    , checkMetadata :: !(M.Map Text Text)
    }
    deriving (Eq, Show)

-- | A named data-quality check over an asset's value @a@.
data AssetCheck a = AssetCheck
    { acName :: !Text
    , acRun :: a -> CheckResult
    }

-- | Execution metadata emitted when an asset is materialized (or loaded from
data MaterializationMeta = MaterializationMeta
    { matKey :: !AssetKey
    , matPartition :: !PartitionKey
    , matRows :: !(Maybe Int)
    , matCols :: !(Maybe Int)
    , matCacheHit :: !Bool
    , matCacheKey :: !Text
    , matDurationMs :: !Double
    , matPreview :: !(Maybe Text)
    , matExtra :: !(M.Map Text Text)
    }
    deriving (Eq, Show)

-- | Errors returned by pipeline execution.
data FlowError
    = CheckFailed !AssetKey ![CheckResult]
    | AssetNotFound !AssetKey
    | ExecutionError !AssetKey !Text
    | StoreError !Text
    deriving (Eq, Show)

-- | Human-readable error rendering.
renderFlowError :: FlowError -> Text
renderFlowError (CheckFailed k rs) =
    "Asset checks failed for "
        <> renderAssetKey k
        <> ": "
        <> T.intercalate
            "; "
            [checkName r <> " (" <> checkMessage r <> ")" | r <- rs, not (checkPassed r)]
renderFlowError (AssetNotFound k) =
    "Asset not found in pipeline: " <> renderAssetKey k
renderFlowError (ExecutionError k msg) =
    "Execution failed for " <> renderAssetKey k <> ": " <> msg
renderFlowError (StoreError msg) =
    "Store error: " <> msg

-- | Deterministic 64-bit FNV-1a hash rendered as 16 lowercase hex chars.
fnv1a64Hex :: Text -> Text
fnv1a64Hex t =
    let bs = TE.encodeUtf8 t
        h = BS.foldl' step 0xcbf29ce484222325 bs
        hex = T.pack (showHex h "")
     in T.replicate (max 0 (16 - T.length hex)) "0" <> hex
  where
    step :: Word64 -> Word8 -> Word64
    step acc b = (acc `xor` fromIntegral b) * 0x100000001b3

-- | Combine a list of text parts into a single deterministic hash.
combineHashes :: [Text] -> Text
combineHashes = fnv1a64Hex . T.intercalate "|"

-- | Column @(name, type)@ pairs for a 'KnownSchema'.
schemaColumnPairs :: forall cols. (KnownSchema cols) => [(Text, Text)]
schemaColumnPairs = [(n, T.pack (show ty)) | (n, ty) <- schemaEvidence @cols]

-- | Deterministic fingerprint of a 'KnownSchema' (invalidates CAS on any
schemaFingerprint :: forall cols. (KnownSchema cols) => Text
schemaFingerprint =
    combineHashes [n <> ":" <> ty | (n, ty) <- schemaColumnPairs @cols]

-- * TypedDataFrame data-quality checks

-- | Check that the DataFrame has at least one row.
checkNonEmpty :: AssetCheck (TypedDataFrame cols)
checkNonEmpty = checkRowCountAtLeast 1

-- | Check that the DataFrame has at least @minRows@ rows.
checkRowCountAtLeast :: Int -> AssetCheck (TypedDataFrame cols)
checkRowCountAtLeast minRows =
    AssetCheck
        { acName = "row_count_at_least_" <> T.pack (show minRows)
        , acRun = \df ->
            let n = nRows df
                ok = n >= minRows
             in CheckResult
                    { checkName = "row_count_at_least_" <> T.pack (show minRows)
                    , checkPassed = ok
                    , checkMessage =
                        if ok
                            then "row_count=" <> T.pack (show n)
                            else "expected >= " <> T.pack (show minRows) <> " rows, got " <> T.pack (show n)
                    , checkMetadata = M.singleton "row_count" (T.pack (show n))
                    }
        }

-- | Check that all values in column @name@ are unique (equivalent to dbt
checkUnique ::
    forall (name :: Symbol) cols a.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , Columnable a
    , Ord a
    ) =>
    AssetCheck (TypedDataFrame cols)
checkUnique =
    let colName = T.pack (symbolVal (Proxy @name))
        nm = "unique_" <> colName
     in AssetCheck
            { acName = nm
            , acRun = \df ->
                let vals = columnAsList @name df
                    total = length vals
                    uniq = S.size (S.fromList vals)
                    dups = total - uniq
                    ok = dups == 0
                 in CheckResult
                        { checkName = nm
                        , checkPassed = ok
                        , checkMessage =
                            if ok
                                then "all " <> T.pack (show total) <> " values unique"
                                else T.pack (show dups) <> " duplicate values in " <> colName
                        , checkMetadata =
                            M.fromList
                                [ ("total_rows", T.pack (show total))
                                , ("distinct_values", T.pack (show uniq))
                                , ("duplicates", T.pack (show dups))
                                ]
                        }
            }

-- | Check that every value in numeric column @name@ lies within @[lo, hi]@
checkBetween ::
    forall (name :: Symbol) cols a.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , Columnable a
    , Ord a
    , Show a
    ) =>
    a -> a -> AssetCheck (TypedDataFrame cols)
checkBetween lo hi =
    let colName = T.pack (symbolVal (Proxy @name))
        nm = "between_" <> colName
     in AssetCheck
            { acName = nm
            , acRun = \df ->
                let vals = columnAsList @name df
                    bad = [v | v <- vals, v < lo || v > hi]
                    nBad = length bad
                    ok = nBad == 0
                 in CheckResult
                        { checkName = nm
                        , checkPassed = ok
                        , checkMessage =
                            if ok
                                then "all values in [" <> T.pack (show lo) <> ", " <> T.pack (show hi) <> "]"
                                else
                                    T.pack (show nBad)
                                        <> " out-of-range values in "
                                        <> colName
                                        <> " (sample: "
                                        <> T.pack (intercalate ", " (map show (take 3 bad)))
                                        <> ")"
                        , checkMetadata =
                            M.fromList
                                [ ("min_bound", T.pack (show lo))
                                , ("max_bound", T.pack (show hi))
                                , ("violations", T.pack (show nBad))
                                ]
                        }
            }

-- | Check that every value in column @name@ belongs to @allowed@ (equivalent to
checkAcceptedValues ::
    forall (name :: Symbol) cols a.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , Columnable a
    , Ord a
    , Show a
    ) =>
    [a] -> AssetCheck (TypedDataFrame cols)
checkAcceptedValues allowed =
    let colName = T.pack (symbolVal (Proxy @name))
        nm = "accepted_values_" <> colName
        allowedSet = S.fromList allowed
     in AssetCheck
            { acName = nm
            , acRun = \df ->
                let vals = columnAsList @name df
                    unexpected = S.toList (S.fromList [v | v <- vals, not (S.member v allowedSet)])
                    ok = null unexpected
                 in CheckResult
                        { checkName = nm
                        , checkPassed = ok
                        , checkMessage =
                            if ok
                                then "all values in accepted set"
                                else
                                    "unexpected values in "
                                        <> colName
                                        <> ": "
                                        <> T.pack (intercalate ", " (map show (take 5 unexpected)))
                        , checkMetadata =
                            M.singleton "unexpected_count" (T.pack (show (length unexpected)))
                        }
            }

-- | Check a custom predicate over every value in column @name@.
checkAllRows ::
    forall (name :: Symbol) cols a.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , Columnable a
    ) =>
    Text -> (a -> Bool) -> AssetCheck (TypedDataFrame cols)
checkAllRows nm p =
    AssetCheck
        { acName = nm
        , acRun = \df ->
            let vals = V.fromList (columnAsList @name df)
                nBad = V.length (V.filter (not . p) vals)
                ok = nBad == 0
             in CheckResult
                    { checkName = nm
                    , checkPassed = ok
                    , checkMessage =
                        if ok
                            then "all " <> T.pack (show (V.length vals)) <> " rows satisfied predicate"
                            else T.pack (show nBad) <> " rows failed predicate " <> nm
                    , checkMetadata = M.singleton "violations" (T.pack (show nBad))
                    }
        }

-- * Minimal RFC 8259 JSON encoding helpers (zero external dependencies)

jsonString :: Text -> Text
jsonString t = "\"" <> T.concatMap escapeChar t <> "\""
  where
    escapeChar '"' = "\\\""
    escapeChar '\\' = "\\\\"
    escapeChar '\n' = "\\n"
    escapeChar '\r' = "\\r"
    escapeChar '\t' = "\\t"
    escapeChar c = T.singleton c

jsonObject :: [(Text, Text)] -> Text
jsonObject kvs =
    "{" <> T.intercalate "," [jsonString k <> ":" <> v | (k, v) <- kvs] <> "}"

jsonArray :: [Text] -> Text
jsonArray xs = "[" <> T.intercalate "," xs <> "]"

jsonBool :: Bool -> Text
jsonBool True = "true"
jsonBool False = "false"

jsonInt :: Int -> Text
jsonInt = T.pack . show

jsonDouble :: Double -> Text
jsonDouble = T.pack . show

jsonNull :: Text
jsonNull = "null"
