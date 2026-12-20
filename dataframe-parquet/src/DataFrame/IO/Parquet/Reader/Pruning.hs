{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.Pruning (
    pruneRowGroups,
    rowGroupMayMatch,
) where

import qualified Data.ByteString as BS
import Data.Int (Int32, Int64)
import qualified Data.List as L
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import DataFrame.IO.Parquet.Dictionary (word32At, word64At)
import DataFrame.IO.Parquet.Metadata (
    NativeTypeHint (..),
    columnMatches,
    lookupNativeHint,
    nativeTypeHints,
 )
import DataFrame.IO.Parquet.Reader.Options (ParquetReadOptions (..))
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    FileMetadata (..),
    IntType (..),
    LogicalType (..),
    RowGroup (..),
    Statistics (..),
    ThriftType (..),
    unField,
 )
import DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,
 )
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (binaryId),
    Expr (..),
    builtinOf,
 )
import Type.Reflection (typeRep)

-- | Prune row groups by predicate statistics and (without predicate) rowRange.
pruneRowGroups ::
    ParquetReadOptions -> FileMetadata -> [RowGroup] -> ([Int], ParquetReadOptions)
pruneRowGroups opts metadata rowGroups =
    case (opts.predicate, opts.rowRange) of
        (Nothing, Nothing) ->
            ([0 .. length rowGroups - 1], opts)
        (Nothing, Just (startRow, endRow)) ->
            let allRows = map (fromIntegral . unField . rg_num_rows) rowGroups
                allOffsets = scanl (+) 0 allRows
                groups =
                    [ g
                    | (g, off, n) <- zip3 [0 ..] allOffsets allRows
                    , off < endRow
                    , off + n > startRow
                    ]
                base = case groups of
                    [] -> 0
                    (g : _) -> allOffsets !! g
             in (groups, opts{rowRange = Just (startRow - base, endRow - base)})
        -- With a predicate, rowRange indexes filtered rows so only stats prune.
        (Just expr, _) ->
            let groups =
                    [ g
                    | (g, rg) <- zip [0 ..] rowGroups
                    , rowGroupMayMatch metadata rg expr
                    ]
             in (groups, opts)

-- | Conservative check: False only when row-group stats rule out the predicate.
rowGroupMayMatch :: FileMetadata -> RowGroup -> Expr Bool -> Bool
rowGroupMayMatch metadata rg = go
  where
    allNames = getColumnNames (drop 1 (unField metadata.schema))
    chunks = unField rg.rg_columns

    go :: Expr Bool -> Bool
    go (Binary op l r)
        | Just tag <- builtinOf (binaryId op)
        , tag `elem` [BAnd, BNullAnd] = case (l, r) of
            (l' :: Expr lt, r' :: Expr rt)
                | Just Refl <- testEquality (typeRep @lt) (typeRep @Bool)
                , Just Refl <- testEquality (typeRep @rt) (typeRep @Bool) ->
                    go l' && go r'
            _ -> True
        | otherwise = case (l, r) of
            (Col name :: Expr lt, Lit (v :: rt))
                | Just Refl <- testEquality (typeRep @lt) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @rt) (typeRep @Int) ->
                    maybe True (\t -> decide name t v) (builtinOf (binaryId op))
            (Lit (v :: lt), Col name :: Expr rt)
                | Just Refl <- testEquality (typeRep @lt) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @rt) (typeRep @Int) ->
                    maybe True (\t -> decide name (flipped t) v) (builtinOf (binaryId op))
            _ -> True
    go _ = True

    flipped :: BinOpId -> BinOpId
    flipped BLt = BGt
    flipped BGt = BLt
    flipped BLeq = BGeq
    flipped BGeq = BLeq
    flipped other = other

    decide :: T.Text -> BinOpId -> Int -> Bool
    decide name cmp v = case columnRange name of
        Nothing -> True
        Just (lo, hi) -> case cmp of
            BEq -> lo <= v && v <= hi
            BNeq -> not (lo == v && hi == v)
            BLt -> lo < v
            BLeq -> lo <= v
            BGt -> hi > v
            BGeq -> hi >= v
            _ -> True

    descriptions = generateColumnDescriptions (unField metadata.schema)
    hints = nativeTypeHints metadata

    columnRange :: T.Text -> Maybe (Int, Int)
    columnRange name = do
        i <- L.findIndex (columnMatches allNames name) allNames
        desc <- atMay descriptions i
        if desc.maxRepetitionLevel /= 0
            || lookupNativeHint hints name == NativeInteger
            || not (isSignedPlainInt desc.colLogicalType)
            then Nothing
            else do
                cc <- atMay chunks i
                meta <- unField cc.cc_meta_data
                stats <- unField meta.cmd_statistics
                (loBs, hiBs) <- statsBounds stats
                lo <- decodeInt (unField meta.cmd_type) loBs
                hi <- decodeInt (unField meta.cmd_type) hiBs
                pure (lo, hi)

    isSignedPlainInt :: Maybe LogicalType -> Bool
    isSignedPlainInt Nothing = True
    isSignedPlainInt (Just (LT_INTEGER f)) = unField (unField f).int_isSigned
    isSignedPlainInt _ = False

    statsBounds :: Statistics -> Maybe (BS.ByteString, BS.ByteString)
    statsBounds stats =
        case (unField stats.stats_min_value, unField stats.stats_max_value) of
            (Just loB, Just hiB) -> Just (loB, hiB)
            _ -> (,) <$> unField stats.stats_min <*> unField stats.stats_max

    decodeInt :: ThriftType -> BS.ByteString -> Maybe Int
    decodeInt (INT32 _) bs
        | BS.length bs == 4 =
            Just (fromIntegral (fromIntegral (word32At bs 0) :: Int32))
    decodeInt (INT64 _) bs
        | BS.length bs == 8 =
            let v64 = fromIntegral (word64At bs 0) :: Int64
                vI = toInteger v64
             in if vI >= toInteger (minBound :: Int) && vI <= toInteger (maxBound :: Int)
                    then Just (fromIntegral v64)
                    else Nothing
    decodeInt _ _ = Nothing

    atMay xs i = if i >= 0 && i < length xs then Just (xs !! i) else Nothing
