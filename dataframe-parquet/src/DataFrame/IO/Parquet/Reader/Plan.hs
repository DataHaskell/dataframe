{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.IO.Parquet.Reader.Plan (
    buildReadPlan,
) where

import Control.Exception (throw)
import qualified Data.List as L
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe)
import qualified Data.Set as Set
import qualified Data.Text as T
import qualified Data.Vector as VB
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.IO.Parquet.Metadata (
    CatalogColumn (..),
    ColumnCatalog (..),
    NativeTypeHint (..),
    buildColumnCatalog,
 )
import DataFrame.IO.Parquet.Reader.Options (ParquetReadOptions (..))
import DataFrame.IO.Parquet.Reader.Pruning (pruneRowGroups)
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout (..),
    ColumnLayout (..),
    ColumnPlan (..),
    FixedColumnSpec (..),
    NullIntPolicy (..),
    PageSlice (..),
    PostDecodePlan (..),
    ReadPlan (..),
    RepeatedLayout (..),
    SlicePages (..),
    ValidatedRowGroup (..),
    checkedNonNegInt,
    checkedNonNegInteger,
 )
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    DecimalType (..),
    Encoding (..),
    FileMetadata (..),
    LogicalType (..),
    RowGroup (..),
    ThriftType (..),
    TimestampType (..),
    unField,
 )
import DataFrame.IO.Parquet.Time (timestampUnitScale)
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.IO.Utils.RandomAccess (Range (Range))
import DataFrame.Internal.Expression (Expr (..), getColumns)

-- | Column names after resolving aliases in selection and predicate.
data ResolvedSelection = ResolvedSelection
    { selectedColumns :: !(Maybe [T.Text])
    , predicate :: !(Maybe (Expr Bool))
    , decodeNames :: !(Set.Set T.Text)
    }

-- | A kept row group paired with its validated destination row offset.
data KeptRowGroup = KeptRowGroup
    { destinationRow :: !Int
    , rowCount :: !Int
    , chunks :: !(VB.Vector ColumnChunk)
    }

-- | Build a pure 'ReadPlan' from read options and parsed Parquet metadata.
buildReadPlan :: ParquetReadOptions -> FileMetadata -> ReadPlan
buildReadPlan opts metadata =
    case resolveSelection opts catalog of
        Left missing ->
            throw
                (ColumnsNotFoundException missing "readParquetWithOpts" catalog.knownNames)
        Right selection ->
            let rowGroups = validateRowGroups nDescs (unField metadata.row_groups)
                (keptGroups, residualRange, residualRows) =
                    pruneRowGroups opts catalog rowGroups
                (totalRows, keptRowGroups) = accumulateKeptRows keptGroups
                postPlan =
                    PostDecodePlan
                        { predicate = selection.predicate
                        , selectedColumns = selection.selectedColumns
                        , rowRange = residualRange
                        , selectedRows = residualRows
                        , safeRead = opts.safeColumns
                        }
             in ReadPlan
                    { totalRows = totalRows
                    , postDecode = postPlan
                    , columnPlans = planColumns opts selection catalog keptRowGroups
                    }
  where
    catalog = buildColumnCatalog metadata
    nDescs = VB.length catalog.columns

resolveSelection ::
    ParquetReadOptions -> ColumnCatalog -> Either [T.Text] ResolvedSelection
resolveSelection opts catalog
    | null missing =
        let resolved = Map.fromList (zip requested resolvedNames)
            rename name = Map.findWithDefault name name resolved
         in Right
                ResolvedSelection
                    { selectedColumns = fmap (L.nub . map rename) opts.selectedColumns
                    , predicate = fmap (renameExprColumns rename) opts.predicate
                    , decodeNames = Set.fromList resolvedNames
                    }
    | otherwise = Left missing
  where
    predicateCols = maybe [] getColumns opts.predicate
    requested = L.nub (fromMaybe [] opts.selectedColumns ++ predicateCols)
    resolutions = [(name, Map.lookup name catalog.nameToIndex) | name <- requested]
    missing = [name | (name, Nothing) <- resolutions]
    resolvedNames =
        [(catalog.columns VB.! idx).name | (_, Just idx) <- resolutions]

validateRowGroups :: Int -> [RowGroup] -> VB.Vector ValidatedRowGroup
validateRowGroups nDescs = VB.fromList . map validate
  where
    validate rg
        | nCols /= nDescs =
            error $
                "Column count mismatch: got "
                    <> show nCols
                    <> " columns but schema implied "
                    <> show nDescs
                    <> " columns"
        | nRows < 0 = error ("Negative row group row count: " <> show nRows)
        | otherwise =
            ValidatedRowGroup
                { rowCount = nRows
                , chunks = VB.fromList (unField rg.rg_columns)
                }
      where
        nCols = length (unField rg.rg_columns)
        nRows = toInteger (unField rg.rg_num_rows)

accumulateKeptRows :: VB.Vector ValidatedRowGroup -> (Int, [KeptRowGroup])
accumulateKeptRows groups =
    let totalRows =
            checkedNonNegInt "total row count" (sum (map (.rowCount) groupList))
        (_, keptGroups) = totalRows `seq` L.mapAccumL accumulate 0 groupList
     in (totalRows, keptGroups)
  where
    groupList = VB.toList groups

    accumulate :: Int -> ValidatedRowGroup -> (Int, KeptRowGroup)
    accumulate offset group =
        let nRows = fromInteger group.rowCount
            nextOffset = offset + nRows
         in ( nextOffset
            , KeptRowGroup
                { destinationRow = offset
                , rowCount = nRows
                , chunks = group.chunks
                }
            )

planColumns ::
    ParquetReadOptions ->
    ResolvedSelection ->
    ColumnCatalog ->
    [KeptRowGroup] ->
    VB.Vector ColumnPlan
planColumns opts selection catalog keptGroups = VB.fromList plannedCols
  where
    nDescs = VB.length catalog.columns
    keepColumn name = case opts.selectedColumns of
        Nothing -> True
        Just _ -> Set.member name selection.decodeNames
    keptSchemaCols =
        [ (origIdx, column)
        | origIdx <- [0 .. nDescs - 1]
        , let column = catalog.columns VB.! origIdx
        , keepColumn column.name
        ]
    plannedCols =
        [ buildColumnPlan
            newIdx
            column.name
            column.description
            opts.widenIntegers
            column.hint
            [ chunkToSlice
                group.destinationRow
                group.rowCount
                (group.chunks VB.! origIdx)
            | group <- keptGroups
            ]
        | (newIdx, (origIdx, column)) <- zip [0 ..] keptSchemaCols
        ]

buildColumnPlan ::
    Int ->
    T.Text ->
    ColumnDescription ->
    Bool ->
    NativeTypeHint ->
    [PageSlice] ->
    ColumnPlan
buildColumnPlan colIdx name desc widen hint rgSlices =
    ColumnPlan
        { columnIndex = colIdx
        , columnName = name
        , description = desc
        , layout = resolveLayout widen hint desc
        , slices = VB.fromList rgSlices
        }

-- | Turn one RowGroup 'ColumnChunk' into an initial whole-chunk 'PageSlice'.
chunkToSlice :: Int -> Int -> ColumnChunk -> PageSlice
chunkToSlice dstRow nRows cc =
    validateChunkEncodings (unField meta.cmd_encodings) `seq`
        PageSlice
            { pages = RawSlice mDictRange dataRng
            , codec = unField meta.cmd_codec
            , destinationRow = dstRow
            , rowCount = nRows
            , uncompressedBytes = uncompBytes
            }
  where
    meta = case unField cc.cc_meta_data of
        Just m -> m
        Nothing -> error "Column chunk missing required metadata"
    dataOff =
        checkedNonNegInteger
            "data page offset"
            (fromIntegral (unField meta.cmd_data_page_offset))
    totalComp =
        checkedNonNegInt
            "chunk compressed size"
            (fromIntegral (unField meta.cmd_total_compressed_size))
    uncompBytes =
        checkedNonNegInt
            "chunk uncompressed size"
            (fromIntegral (unField meta.cmd_total_uncompressed_size))
    (mDictRange, dataRng) = case unField meta.cmd_dictionary_page_offset of
        Just rawOffset
            | let dictOff = toInteger rawOffset
            , dictOff >= 4
            , dictOff < dataOff
            , let dictLenI = dataOff - dictOff
            , dictLenI <= toInteger totalComp ->
                let dictLen = fromInteger dictLenI :: Int
                 in ( Just (Range dictOff dictLen)
                    , Range dataOff (totalComp - dictLen)
                    )
        _ -> (Nothing, Range dataOff totalComp)

-- | Reject unsupported chunk value encodings with their Parquet name.
validateChunkEncodings :: [Encoding] -> ()
validateChunkEncodings = foldr check ()
  where
    check (PLAIN _) acc = acc
    check (PLAIN_DICTIONARY _) acc = acc
    check (RLE_DICTIONARY _) acc = acc
    check (RLE _) acc = acc
    check (BIT_PACKED _) acc = acc
    check enc _ = error ("unsupported encoding " <> show enc)

-- | Resolve the target C/Haskell decoding layout for one leaf column.
resolveLayout :: Bool -> NativeTypeHint -> ColumnDescription -> ColumnLayout
resolveLayout widen hint desc
    | maxRep > 0 = resolveRepeatedLayout maxRep maxDef desc
    | otherwise = case (desc.colElementType, desc.colLogicalType) of
        (Just (INT64 _), Just (LT_TIMESTAMP f)) ->
            let (tps, ps) = timestampUnitScale (unField (unField f).timestamp_unit)
             in FixedColumn (FixedTimestamp tps ps)
        (Just (INT96 _), _) ->
            FixedColumn FixedInt96Timestamp
        (Just (INT32 _), Just (LT_DECIMAL f))
            | let dt = unField f
            , unField dt.decimal_precision <= 9 ->
                let divisor = 10 ** fromIntegral (unField dt.decimal_scale)
                 in FixedColumn (FixedDecimal32 divisor)
        (Just (INT64 _), Just (LT_DECIMAL f))
            | let dt = unField f
            , unField dt.decimal_precision <= 18 ->
                let divisor = 10 ** fromIntegral (unField dt.decimal_scale)
                 in FixedColumn (FixedDecimal64 divisor)
        (Just (INT32 _), _)
            | widen && not nullable -> FixedColumn FixedIntFrom32
            | otherwise ->
                let policy = if widen then WidenIfNoNulls else KeepNarrow
                 in FixedColumn (FixedInt32 policy)
        (Just (INT64 _), _) -> case hint of
            NativeInt ->
                FixedColumn FixedIntFrom64
            NativeInteger ->
                FixedColumn FixedInteger
            NativeDefault
                | widen && not nullable ->
                    FixedColumn FixedIntFrom64
                | otherwise ->
                    let policy = if widen then WidenIfNoNulls else KeepNarrow
                     in FixedColumn (FixedInt64 policy)
        (Just (BOOLEAN _), _) ->
            FixedColumn FixedBool
        (Just (FLOAT _), _) ->
            FixedColumn FixedFloat
        (Just (DOUBLE _), _) ->
            FixedColumn FixedDouble
        (Just phys@(BYTE_ARRAY _), _) ->
            BytesColumn (BytesLayout phys 0)
        (Just phys@(FIXED_LEN_BYTE_ARRAY _), _) ->
            BytesColumn (BytesLayout phys (requireFixedByteLength desc))
        (Nothing, _) -> error "Column has no Parquet type"
  where
    maxRep = fromIntegral desc.maxRepetitionLevel :: Int
    maxDef = fromIntegral desc.maxDefinitionLevel :: Int
    nullable = maxDef > 0

resolveRepeatedLayout :: Int -> Int -> ColumnDescription -> ColumnLayout
resolveRepeatedLayout maxRep maxDef desc
    | maxRep > 3 = error $ "Unsupported nesting depth: " <> show maxRep
    | otherwise = case desc.colElementType of
        Nothing -> error "Column has no Parquet type"
        Just phys@(FIXED_LEN_BYTE_ARRAY _) ->
            RepeatedColumn
                (RepeatedLayout phys (requireFixedByteLength desc) maxRep maxDef)
        Just phys ->
            RepeatedColumn (RepeatedLayout phys 0 maxRep maxDef)

requireFixedByteLength :: ColumnDescription -> Int
requireFixedByteLength desc = case desc.typeLength of
    Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
    Just tl
        | tl <= 0 -> error "FIXED_LEN_BYTE_ARRAY requires positive type_length"
        | otherwise -> fromIntegral tl

renameExprColumns :: (T.Text -> T.Text) -> Expr a -> Expr a
renameExprColumns f = go
  where
    go :: Expr b -> Expr b
    go (Col name) = Col (f name)
    go (CastWith name op g) = CastWith (f name) op g
    go (CastExprWith op g e) = CastExprWith op g (go e)
    go e@(Lit _) = e
    go (Unary op e) = Unary op (go e)
    go (Binary op l r) = Binary op (go l) (go r)
    go (If c l r) = If (go c) (go l) (go r)
    go (Agg s e) = Agg s (go e)
    go (Over keys e) = Over (map f keys) (go e)
    go e@(Var _) = e
    go (Lam body) = Lam (go body)
    go (App fn arg) = App (go fn) (go arg)
    go e@(Prim _ _) = e
