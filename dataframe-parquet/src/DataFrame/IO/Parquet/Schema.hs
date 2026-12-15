{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Converts a parquet schema into an empty 'DataFrame'.
module DataFrame.IO.Parquet.Schema (
    schemaToEmptyDataFrame,
    schemaElemToColumn,
    emptyColumnForType,
    emptyNullableColumnForType,
    emptyColumnForDescription,
) where

import Data.Int (Int32, Int64)
import qualified Data.Maybe as Maybe
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Time.Clock (UTCTime)
import DataFrame.IO.Parquet.Metadata (NativeTypeHint (..))
import DataFrame.IO.Parquet.Thrift (
    DecimalType (..),
    LogicalType (..),
    SchemaElement,
    ThriftType (..),
    name,
    num_children,
    schematype,
    unField,
 )
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Column (Column, Columnable, fromList)
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)

-- | Build an empty 'DataFrame' from a flat list of 'SchemaElement's.
schemaToEmptyDataFrame :: S.Set T.Text -> [SchemaElement] -> DataFrame
schemaToEmptyDataFrame nullableCols elems =
    let leafElems =
            filter (\e -> Maybe.fromMaybe 0 (unField e.num_children) == 0) elems
     in fromColumns (map (schemaElemToColumn nullableCols) leafElems)

-- | Convert a single 'SchemaElement' into a named empty 'Column'.
schemaElemToColumn :: S.Set T.Text -> SchemaElement -> (T.Text, Column)
schemaElemToColumn nullableCols element =
    let colName = unField element.name
        isNull = colName `S.member` nullableCols
        column =
            if isNull
                then emptyNullableColumnForType (unField element.schematype)
                else emptyColumnForType (unField element.schematype)
     in (colName, column)

-- | An empty 'Column' of the given parquet physical type.
emptyColumnForType :: Maybe ThriftType -> Column
emptyColumnForType = \case
    Just (BOOLEAN _) -> fromList @Bool []
    Just (INT32 _) -> fromList @Int32 []
    Just (INT64 _) -> fromList @Int64 []
    Just (INT96 _) -> fromList @Int64 []
    Just (FLOAT _) -> fromList @Float []
    Just (DOUBLE _) -> fromList @Double []
    Just (BYTE_ARRAY _) -> fromList @T.Text []
    Just (FIXED_LEN_BYTE_ARRAY _) -> fromList @T.Text []
    other -> error $ "Unsupported parquet type for column: " <> show other

-- | Like 'emptyColumnForType' but produces a nullable @Maybe a@ column.
emptyNullableColumnForType :: Maybe ThriftType -> Column
emptyNullableColumnForType = \case
    Just (BOOLEAN _) -> fromList @(Maybe Bool) []
    Just (INT32 _) -> fromList @(Maybe Int32) []
    Just (INT64 _) -> fromList @(Maybe Int64) []
    Just (INT96 _) -> fromList @(Maybe Int64) []
    Just (FLOAT _) -> fromList @(Maybe Float) []
    Just (DOUBLE _) -> fromList @(Maybe Double) []
    Just (BYTE_ARRAY _) -> fromList @(Maybe T.Text) []
    Just (FIXED_LEN_BYTE_ARRAY _) -> fromList @(Maybe T.Text) []
    other -> error $ "Unsupported parquet type for column: " <> show other

-- | Build an empty 'Column' matching a decoded column's full resolved type.
emptyColumnForDescription ::
    Bool -> NativeTypeHint -> ColumnDescription -> Column
emptyColumnForDescription widen hint desc
    | maxRep > 0 = emptyRepeatedColumn maxRep (colElementType desc)
    | otherwise = case (colElementType desc, colLogicalType desc) of
        (Just (INT64 _), Just (LT_TIMESTAMP _)) -> emptyCol @UTCTime nullable
        (Just (INT96 _), _) -> emptyCol @UTCTime nullable
        (Just (INT32 _), Just (LT_DECIMAL f))
            | unField (unField f).decimal_precision <= 9 -> emptyCol @Double nullable
        (Just (INT64 _), Just (LT_DECIMAL f))
            | unField (unField f).decimal_precision <= 18 -> emptyCol @Double nullable
        (Just (INT32 _), _)
            | widen && not nullable -> fromList @Int []
            | otherwise -> emptyCol @Int32 nullable
        (Just (INT64 _), _) -> case hint of
            NativeInt -> emptyCol @Int nullable
            NativeInteger -> emptyCol @Integer nullable
            NativeDefault
                | widen && not nullable -> fromList @Int []
                | otherwise -> emptyCol @Int64 nullable
        (Just (BOOLEAN _), _) -> emptyCol @Bool nullable
        (Just (FLOAT _), _) -> emptyCol @Float nullable
        (Just (DOUBLE _), _) -> emptyCol @Double nullable
        (Just (BYTE_ARRAY _), _) -> emptyCol @T.Text nullable
        (Just (FIXED_LEN_BYTE_ARRAY _), _) -> emptyCol @T.Text nullable
        (other, _) -> error $ "Unsupported parquet type for column: " <> show other
  where
    maxRep = fromIntegral (maxRepetitionLevel desc) :: Int
    nullable = maxDefinitionLevel desc > 0
    emptyCol :: forall a. (Columnable a, Columnable (Maybe a)) => Bool -> Column
    emptyCol True = fromList @(Maybe a) []
    emptyCol False = fromList @a []

emptyRepeatedColumn :: Int -> Maybe ThriftType -> Column
emptyRepeatedColumn maxRep ty = case ty of
    Just (BOOLEAN _) -> go @Bool
    Just (INT32 _) -> go @Int32
    Just (INT64 _) -> go @Int64
    Just (INT96 _) -> go @UTCTime
    Just (FLOAT _) -> go @Float
    Just (DOUBLE _) -> go @Double
    Just (BYTE_ARRAY _) -> go @T.Text
    Just (FIXED_LEN_BYTE_ARRAY _) -> go @T.Text
    other -> error $ "Unsupported parquet type for column: " <> show other
  where
    go ::
        forall a.
        ( Columnable (Maybe [Maybe a])
        , Columnable (Maybe [Maybe [Maybe a]])
        , Columnable (Maybe [Maybe [Maybe [Maybe a]]])
        ) =>
        Column
    go = case maxRep of
        1 -> fromList @(Maybe [Maybe a]) []
        2 -> fromList @(Maybe [Maybe [Maybe a]]) []
        3 -> fromList @(Maybe [Maybe [Maybe [Maybe a]]]) []
        n -> error $ "Unsupported nesting depth: " <> show n
