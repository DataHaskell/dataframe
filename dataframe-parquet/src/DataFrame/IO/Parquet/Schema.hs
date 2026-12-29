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
    emptyRepeatedColumn,
) where

import Data.Int (Int32, Int64)
import qualified Data.Maybe as Maybe
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Time.Clock (UTCTime)
import DataFrame.IO.Parquet.Thrift (
    DecimalType (..),
    LogicalType (..),
    SchemaElement (..),
    ThriftType (..),
    unField,
 )
import DataFrame.IO.Parquet.Utils (semanticType)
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
schemaElemToColumn nullableCols el = (colName, column)
  where
    colName = unField el.name
    isNull = colName `S.member` nullableCols
    phys = unField el.schematype
    decOk maxP f =
        let dt = unField f
            p = unField dt.decimal_precision
            s = unField dt.decimal_scale
         in p >= 1 && p <= maxP && s >= 0 && s <= p
    column = case (phys, semanticType el) of
        (Just (INT64 _), Just (LT_TIMESTAMP _)) -> emptyCol @UTCTime isNull
        (Just (INT32 _), Just (LT_DECIMAL f))
            | decOk 9 f -> emptyCol @Double isNull
        (Just (INT64 _), Just (LT_DECIMAL f))
            | decOk 18 f -> emptyCol @Double isNull
        _ -> emptyForType isNull phys

emptyCol :: forall a. (Columnable a, Columnable (Maybe a)) => Bool -> Column
emptyCol True = fromList @(Maybe a) []
emptyCol False = fromList @a []

-- | An empty 'Column' of the given parquet physical type.
emptyColumnForType :: Maybe ThriftType -> Column
emptyColumnForType = emptyForType False

-- | Like 'emptyColumnForType' but produces a nullable @Maybe a@ column.
emptyNullableColumnForType :: Maybe ThriftType -> Column
emptyNullableColumnForType = emptyForType True

emptyForType :: Bool -> Maybe ThriftType -> Column
emptyForType isNull = \case
    Just (BOOLEAN _) -> emptyCol @Bool isNull
    Just (INT32 _) -> emptyCol @Int32 isNull
    Just (INT64 _) -> emptyCol @Int64 isNull
    Just (INT96 _) -> emptyCol @UTCTime isNull
    Just (FLOAT _) -> emptyCol @Float isNull
    Just (DOUBLE _) -> emptyCol @Double isNull
    Just (BYTE_ARRAY _) -> emptyCol @T.Text isNull
    Just (FIXED_LEN_BYTE_ARRAY _) -> emptyCol @T.Text isNull
    other -> error $ "Unsupported parquet type for column: " <> show other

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
