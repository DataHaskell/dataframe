{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Metadata (
    magic,
    parseFileMetadata,
    nativeTypeKeyPrefix,
    NativeTypeHint (..),
    CatalogColumn (..),
    ColumnCatalog (..),
    buildColumnCatalog,
    leafOf,
    nativeTypeKeyValues,
    nativeTypeHints,
    lookupNativeHint,
) where

import Control.Monad (when)
import Data.Bits (shiftL, (.|.))
import qualified Data.ByteString as BS
import Data.Int (Int32, Int64)
import qualified Data.List as L
import qualified Data.Map.Strict as Map
import qualified Data.Text as T
import Data.Time.Clock (UTCTime)
import qualified Data.Vector as VB
import DataFrame.IO.Parquet.Thrift (
    FileMetadata (..),
    KeyValue (..),
    unField,
 )
import DataFrame.IO.Parquet.Utils (
    ColumnDescription,
    generateColumnDescriptions,
    getColumnNames,
 )
import DataFrame.IO.Utils.RandomAccess (RandomAccess (readSuffix))
import DataFrame.Internal.Column (Columnable, columnTypeString)
import DataFrame.Internal.DataFrame (DataFrame, getColumn)
import DataFrame.Schema (Schema (..), SchemaType, makeSchema, schemaType)
import qualified Pinch

-- | Four-byte Parquet header and footer magic marker.
magic :: BS.ByteString
magic = "PAR1"

-- | Footer key prefix used to round-trip native Haskell column types.
nativeTypeKeyPrefix :: T.Text
nativeTypeKeyPrefix = "dataframe.type."

-- | Narrowed native Haskell integer hint recovered from Parquet footer stamps.
data NativeTypeHint
    = NativeDefault
    | NativeInt
    | NativeInteger
    deriving (Eq, Show)

-- | The last dot-separated segment of a column path.
leafOf :: T.Text -> T.Text
leafOf = snd . T.breakOnEnd "."

-- | Schema metadata and type hint for one leaf column.
data CatalogColumn = CatalogColumn
    { name :: !T.Text
    , description :: !ColumnDescription
    , hint :: !NativeTypeHint
    }

-- | Pre-indexed leaf columns, type hints, and unambiguous name lookups.
data ColumnCatalog = ColumnCatalog
    { columns :: !(VB.Vector CatalogColumn)
    , nameToIndex :: !(Map.Map T.Text Int)
    , knownNames :: ![T.Text]
    }

-- | Index a Parquet file's schema, hints, and unambiguous leaf aliases once.
buildColumnCatalog :: FileMetadata -> ColumnCatalog
buildColumnCatalog metadata
    | Map.size fullMap /= length allNames =
        error "Duplicate column paths in Parquet schema"
    | length allNames /= length descs =
        error
            ( "Column schema metadata mismatch: "
                <> show (length allNames)
                <> " names but "
                <> show (length descs)
                <> " descriptions"
            )
    | otherwise =
        ColumnCatalog
            { columns =
                VB.fromList
                    [ CatalogColumn name desc (lookupNativeHint hintSchema name)
                    | (name, desc) <- zip allNames descs
                    ]
            , nameToIndex = Map.union fullMap leafMap
            , knownNames = L.nub (allNames ++ map fst uniqueLeafAliases)
            }
  where
    schemaElems = unField metadata.schema
    allNames = getColumnNames (drop 1 schemaElems)
    descs = generateColumnDescriptions schemaElems
    hintSchema = nativeTypeHints metadata
    fullMap = Map.fromList (reverse (zip allNames [0 ..]))
    leafCounts = Map.fromListWith (+) [(leafOf name, 1 :: Int) | name <- allNames]
    uniqueLeafAliases =
        [ (leaf, idx)
        | (idx, name) <- zip [0 ..] allNames
        , let leaf = leafOf name
        , leaf /= name
        , Map.findWithDefault 0 leaf leafCounts == 1
        , Map.notMember leaf fullMap
        ]
    leafMap = Map.fromList uniqueLeafAliases

-- | The type stamp for every column of @df@, as footer key-value pairs.
nativeTypeKeyValues :: [T.Text] -> DataFrame -> [(T.Text, T.Text)]
nativeTypeKeyValues names df =
    [ (nativeTypeKeyPrefix <> name, T.pack (columnTypeString col))
    | name <- names
    , Just col <- [getColumn name df]
    ]

-- | Recover stamped Haskell column types from Parquet key-value metadata.
nativeTypeHints :: FileMetadata -> Schema
nativeTypeHints metadata =
    makeSchema
        [ (name, ty)
        | kv <- concat (unField metadata.key_value_metadata)
        , Just name <- [T.stripPrefix nativeTypeKeyPrefix (unField kv.kv_key)]
        , Just value <- [unField kv.kv_value]
        , Just ty <- [Map.lookup value stampedSchemaTypes]
        ]

stampedSchemaTypes :: Map.Map T.Text SchemaType
stampedSchemaTypes =
    Map.fromList $
        concat
            [ entry @Int "Int"
            , entry @Int32 "Int32"
            , entry @Int64 "Int64"
            , entry @Integer "Integer"
            , entry @Float "Float"
            , entry @Double "Double"
            , entry @Bool "Bool"
            , entry @T.Text "Text"
            , entry @UTCTime "UTCTime"
            ]
  where
    entry ::
        forall a.
        (Columnable a, Read a, Columnable (Maybe a)) =>
        T.Text ->
        [(T.Text, SchemaType)]
    entry name =
        [ (name, schemaType @a)
        , ("Maybe " <> name, schemaType @(Maybe a))
        ]

-- | Look up the native integer hint for a column path (with leaf fallback).
lookupNativeHint :: Schema -> T.Text -> NativeTypeHint
lookupNativeHint hints name = case lookupHint of
    Just ty
        | stampedAs @Int ty -> NativeInt
        | stampedAs @Integer ty -> NativeInteger
    _ -> NativeDefault
  where
    lookupHint =
        case Map.lookup name (elements hints) of
            Just ty -> Just ty
            Nothing -> Map.lookup (leafOf name) (elements hints)
    stampedAs ::
        forall a. (Columnable a, Read a, Columnable (Maybe a)) => SchemaType -> Bool
    stampedAs ty = ty == schemaType @a || ty == schemaType @(Maybe a)

-- | Parse the file-level Thrift metadata from the Parquet footer.
parseFileMetadata :: (RandomAccess m) => m FileMetadata
parseFileMetadata = do
    footerBytes <- readSuffix 8
    when (BS.length footerBytes /= 8) $
        error "Not a valid Parquet file: truncated footer"
    let fileMagic = BS.drop 4 footerBytes
    when (fileMagic /= magic) $
        error
            ( "Not a valid Parquet file: expected magic bytes \"PAR1\", got "
                ++ show fileMagic
            )
    let sizeI = getMetadataSize footerBytes
    when (sizeI < 0 || sizeI > toInteger (maxBound :: Int) - 8) $
        error ("Invalid Parquet metadata length: " ++ show sizeI)
    let size = fromInteger sizeI :: Int
    rawWithFooter <- readSuffix (size + 8)
    when (BS.length rawWithFooter /= size + 8) $
        error "Not a valid Parquet file: metadata length exceeds file size"
    let rawMetadata = BS.take size rawWithFooter
    case Pinch.decode Pinch.compactProtocol rawMetadata of
        Left e -> error $ "Failed to parse Parquet metadata: " ++ show e
        Right metadata -> return metadata
  where
    getMetadataSize footer =
        let sizes :: [Integer]
            sizes = map (fromIntegral . BS.index footer) [0 .. 3]
         in L.foldl' (.|.) 0 $ zipWith shiftL sizes [0, 8 .. 24]
