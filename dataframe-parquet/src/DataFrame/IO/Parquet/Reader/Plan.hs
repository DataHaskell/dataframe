{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.IO.Parquet.Reader.Plan (
    buildReadPlan,
) where

import Control.Exception (throw)
import qualified Data.List as L
import qualified Data.Text as T
import qualified Data.Vector as VB
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.IO.Parquet.Metadata (
    NativeTypeHint (..),
    columnMatches,
    leafOf,
    lookupNativeHint,
    nativeTypeHints,
 )
import DataFrame.IO.Parquet.Reader.Options (ParquetReadOptions (..))
import DataFrame.IO.Parquet.Reader.Pruning (pruneRowGroups)
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout (..),
    ColumnLayout (..),
    ColumnPlan (..),
    FixedFreeze (..),
    FixedLayout (..),
    FixedOutKind (..),
    PageSlice (..),
    ReadPlan (..),
    RepeatedLayout (..),
 )
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    DecimalType (..),
    FileMetadata (..),
    LogicalType (..),
    RowGroup (..),
    ThriftType (..),
    TimestampType (..),
    unField,
 )
import DataFrame.IO.Parquet.Time (timestampUnitScale)
import DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,
 )
import DataFrame.IO.Utils.RandomAccess (Range (Range))
import DataFrame.Internal.Expression (getColumns)
import Foreign.Storable (sizeOf)

is64BitInt :: Bool
is64BitInt = sizeOf (0 :: Int) == 8

-- | Build a pure 'ReadPlan' from read options and parsed Parquet metadata.
buildReadPlan :: ParquetReadOptions -> FileMetadata -> ReadPlan
buildReadPlan opts metadata =
    if
        | Just req <- requestedCols
        , let missing = [r | r <- req, not (any (columnMatches allNames r) allNames)]
        , not (null missing) ->
            throw (ColumnsNotFoundException missing "readParquetWithOpts" knownNames)
        | Just nCols <- badRowGroupCols ->
            error $
                "Column count mismatch: got "
                    <> show nCols
                    <> " columns but schema implied "
                    <> show (length descriptions)
                    <> " columns"
        | otherwise ->
            ReadPlan
                { totalRows = keptTotalRows
                , postOptions = postOpts
                , columnPlans = VB.fromList plannedCols
                }
  where
    schemaElems = unField metadata.schema
    allNames = getColumnNames (drop 1 schemaElems)
    knownNames = L.nub (allNames ++ map leafOf allNames)
    descriptions = generateColumnDescriptions schemaElems
    rowGroups = unField metadata.row_groups
    hints = nativeTypeHints metadata

    predicateCols = maybe [] (L.nub . getColumns) opts.predicate
    requestedCols = fmap (\sel -> L.nub (sel ++ predicateCols)) opts.selectedColumns

    badRowGroupCols =
        L.find (/= length descriptions) (map (length . unField . rg_columns) rowGroups)

    (keptGroups, postOpts) = pruneRowGroups opts metadata rowGroups
    keptRgRows =
        [ checkedNonNegInt
            "row group row count"
            (fromIntegral (unField (rowGroups !! g).rg_num_rows))
        | g <- keptGroups
        ]
    keptRgOffsets = scanl (+) 0 keptRgRows
    keptTotalRows = checkedNonNegInt "total row count" (sum (map toInteger keptRgRows))

    keepColumn name = case requestedCols of
        Nothing -> True
        Just req -> any (\r -> columnMatches allNames r name) req

    keptSchemaCols =
        filter (\(_, name, _) -> keepColumn name) (zip3 [0 ..] allNames descriptions)

    plannedCols =
        [ buildColumnPlan
            newIdx
            name
            desc
            opts.widenIntegers
            (lookupNativeHint hints name)
            [ (off, nRows, unField (rowGroups !! g).rg_columns !! origIdx)
            | (g, off, nRows) <- zip3 keptGroups keptRgOffsets keptRgRows
            ]
        | (newIdx, (origIdx, name, desc)) <- zip [0 ..] keptSchemaCols
        ]

buildColumnPlan ::
    Int ->
    T.Text ->
    ColumnDescription ->
    Bool ->
    NativeTypeHint ->
    [(Int, Int, ColumnChunk)] ->
    ColumnPlan
buildColumnPlan colIdx name desc widen hint rgChunks =
    ColumnPlan
        { columnIndex = colIdx
        , columnName = name
        , description = desc
        , nativeHint = hint
        , widenIntegers = widen
        , layout = resolveLayout widen hint desc
        , slices = VB.fromList [chunkToSlice off nRows cc | (off, nRows, cc) <- rgChunks]
        }

-- | Turn one RowGroup 'ColumnChunk' into an initial whole-chunk 'PageSlice'.
chunkToSlice :: Int -> Int -> ColumnChunk -> PageSlice
chunkToSlice dstRow nRows cc =
    PageSlice
        { dictionaryRange = mDictRange
        , dictionaryHeader = Nothing
        , dataRange = dataRng
        , pageHeaders = Nothing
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
    mDictOff =
        checkedNonNegInteger "dictionary page offset" . fromIntegral
            <$> unField meta.cmd_dictionary_page_offset
    (mDictRange, dataRng) = case mDictOff of
        Just dictOff
            | dictOff < dataOff
            , let dictLenI = dataOff - dictOff
            , dictLenI <= toInteger totalComp ->
                let dictLen = fromInteger dictLenI :: Int
                 in ( Just (Range dictOff dictLen)
                    , Range dataOff (totalComp - dictLen)
                    )
        Just dictOff ->
            (Nothing, Range (min dictOff dataOff) totalComp)
        Nothing ->
            (Nothing, Range dataOff totalComp)

checkedNonNegInteger :: String -> Integer -> Integer
checkedNonNegInteger label n
    | n < 0 = error ("Negative " <> label <> ": " <> show n)
    | otherwise = n

checkedNonNegInt :: String -> Integer -> Int
checkedNonNegInt label n
    | n < 0 || n > toInteger (maxBound :: Int) =
        error ("Out-of-range " <> label <> ": " <> show n)
    | otherwise = fromInteger n

-- | Resolve the target C/Haskell decoding layout for one leaf column.
resolveLayout :: Bool -> NativeTypeHint -> ColumnDescription -> ColumnLayout
resolveLayout widen hint desc
    | maxRep > 0 = resolveRepeatedLayout maxRep maxDef desc
    | otherwise = case (desc.colElementType, desc.colLogicalType) of
        (Just phys@(INT64 _), Just (LT_TIMESTAMP f)) ->
            let (tps, ps) = timestampUnitScale (unField (unField f).timestamp_unit)
             in FixedColumn (FixedLayout phys OutRaw64 1.0) (FreezeTimestamp tps ps)
        (Just phys@(INT96 _), _) ->
            FixedColumn (FixedLayout phys OutRaw96 1.0) FreezeInt96Timestamp
        (Just phys@(INT32 _), Just (LT_DECIMAL f))
            | let dt = unField f
            , unField dt.decimal_precision <= 9 ->
                let divisor = 10 ** fromIntegral (unField dt.decimal_scale)
                 in FixedColumn (FixedLayout phys OutDecimal32ToDouble divisor) FreezeDouble
        (Just phys@(INT64 _), Just (LT_DECIMAL f))
            | let dt = unField f
            , unField dt.decimal_precision <= 18 ->
                let divisor = 10 ** fromIntegral (unField dt.decimal_scale)
                 in FixedColumn (FixedLayout phys OutDecimal64ToDouble divisor) FreezeDouble
        (Just phys@(INT32 _), _)
            | widen && not nullable ->
                let outKind = if is64BitInt then OutWidenInt32To64 else OutRaw32
                 in FixedColumn (FixedLayout phys outKind 1.0) FreezeInt
            | otherwise ->
                FixedColumn (FixedLayout phys OutRaw32 1.0) FreezeInt32
        (Just phys@(INT64 _), _) -> case hint of
            NativeInt ->
                FixedColumn (FixedLayout phys OutRaw64 1.0) FreezeInt
            NativeInteger ->
                FixedColumn (FixedLayout phys OutRaw64 1.0) FreezeInteger
            NativeDefault
                | widen && not nullable ->
                    FixedColumn (FixedLayout phys OutRaw64 1.0) FreezeInt
                | otherwise ->
                    FixedColumn (FixedLayout phys OutRaw64 1.0) FreezeInt64
        (Just phys@(BOOLEAN _), _) ->
            FixedColumn (FixedLayout phys OutBoolByte 1.0) FreezeBool
        (Just phys@(FLOAT _), _) ->
            FixedColumn (FixedLayout phys OutRaw32 1.0) FreezeFloat
        (Just phys@(DOUBLE _), _) ->
            FixedColumn (FixedLayout phys OutRaw64 1.0) FreezeDouble
        (Just phys@(BYTE_ARRAY _), _) ->
            BytesColumn (BytesLayout phys 0)
        (Just phys@(FIXED_LEN_BYTE_ARRAY _), _) -> case desc.typeLength of
            Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
            Just tl -> BytesColumn (BytesLayout phys (fromIntegral tl))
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
        Just phys@(FIXED_LEN_BYTE_ARRAY _) -> case desc.typeLength of
            Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
            Just tl -> RepeatedColumn (RepeatedLayout phys (fromIntegral tl) maxRep maxDef)
        Just phys ->
            RepeatedColumn (RepeatedLayout phys 0 maxRep maxDef)
