{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.Pruning (
    PruningResult (..),
    pruneRowGroups,
    rowGroupMayMatch,
) where

import qualified Data.ByteString as BS
import Data.Int (Int32, Int64)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe)
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import DataFrame.IO.Parquet.Metadata (
    CatalogColumn (..),
    ColumnCatalog (..),
    NativeTypeHint (..),
    buildColumnCatalog,
 )
import DataFrame.IO.Parquet.Reader.Options (ParquetReadOptions (..))
import DataFrame.IO.Parquet.Reader.Types
import DataFrame.IO.Parquet.Thrift
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Binary (littleEndianWord32, littleEndianWord64)
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (binaryId),
    Expr (..),
    builtinOf,
 )
import Type.Reflection (TypeRep, typeRep)

-- | Row groups left to decode and the selection still to apply afterwards.
data PruningResult = PruningResult
    { keptGroups :: !(VB.Vector ValidatedRowGroup)
    , residualSelection :: !ResidualSelection
    }

-- | Prune by predicate statistics when a predicate is set, else by file rows.
pruneRowGroups ::
    ParquetReadOptions ->
    Maybe (Expr Bool) ->
    ColumnCatalog ->
    VB.Vector ValidatedRowGroup ->
    PruningResult
pruneRowGroups opts predicate catalog rowGroups = case predicate of
    -- With a predicate, rowRange/selectedRows index filtered rows.
    Just expr ->
        PruningResult
            (pruneByPredicate catalog expr rowGroups)
            (OnFilteredRows expr selection)
    Nothing -> pruneByFileRows selection rowGroups
  where
    selection = mkRowSelection opts.rowRange opts.selectedRows

-- | Drop empty groups and groups whose statistics rule out the predicate.
pruneByPredicate ::
    ColumnCatalog ->
    Expr Bool ->
    VB.Vector ValidatedRowGroup ->
    VB.Vector ValidatedRowGroup
pruneByPredicate catalog expr =
    VB.filter $ \g -> g.rowCount > 0 && rowGroupMayMatchWithCatalog catalog g.chunks expr

-- | Keep only groups touched by a file-row selection and rebase it onto them.
pruneByFileRows :: RowSelection -> VB.Vector ValidatedRowGroup -> PruningResult
pruneByFileRows selection rowGroups = case selection of
    SelectAll -> kept nonEmptyGroups SelectAll
    SelectIndices ix
        | VU.null ix -> none
        | VU.any (\i -> i < 0 || toInteger i >= totalFileRows) ix ->
            kept nonEmptyGroups selection
        | otherwise -> pruneByIndices ix
    SelectRange r -> pruneByRange r SelectRange
    SelectRangeThenIndices r ix
        | VU.null ix -> none
        | otherwise ->
            let res = pruneByRange r (`SelectRangeThenIndices` ix)
             in if VB.null res.keptGroups then kept [] (SelectIndices ix) else res
  where
    indices = [0 .. VB.length rowGroups - 1]
    allRows = VB.map (.rowCount) rowGroups
    allOffsets = VB.prescanl' (+) 0 allRows
    totalFileRows = VB.sum allRows
    nonEmptyGroups = [g | g <- indices, allRows VB.! g > 0]
    kept gs = PruningResult (VB.map (rowGroups VB.!) (VB.fromList gs)) . OnDecodedRows
    none = kept [] SelectAll

    pruneByRange (startRow, endRow) rebuild
        | startRow >= endRow || endRow <= 0 = none
        | otherwise =
            let s = max 0 startRow
                groups =
                    [ g
                    | g <- nonEmptyGroups
                    , let off = allOffsets VB.! g
                    , off < toInteger endRow
                    , off + allRows VB.! g > toInteger s
                    ]
                base = case groups of
                    [] -> 0
                    (g : _) -> allOffsets VB.! g
             in kept groups . rebuild $
                    (fromInteger (toInteger s - base), fromInteger (toInteger endRow - base))

    pruneByIndices ix =
        let needed =
                [ g
                | g <- nonEmptyGroups
                , let off = allOffsets VB.! g
                , VU.any (\i -> let r = toInteger i in r >= off && r < off + allRows VB.! g) ix
                ]
            keptSpans =
                VB.fromList $
                    zipWith
                        ( \g localBase -> (allOffsets VB.! g, allOffsets VB.! g + allRows VB.! g, localBase)
                        )
                        needed
                        (scanl (+) 0 [allRows VB.! g | g <- needed])
            remap idx = go 0 (VB.length keptSpans - 1)
              where
                r = toInteger idx
                go lo hi =
                    let mid = (lo + hi) `div` 2
                        (off, end, localBase) = keptSpans VB.! mid
                     in if r < off
                            then go lo (mid - 1)
                            else
                                if r >= end
                                    then go (mid + 1) hi
                                    else fromInteger (localBase + (r - off))
         in kept needed (SelectIndices (VU.map remap ix))

-- | Conservative check: False only when row-group stats rule out the predicate.
rowGroupMayMatch :: FileMetadata -> RowGroup -> Expr Bool -> Bool
rowGroupMayMatch metadata rg =
    rowGroupMayMatchWithCatalog
        (buildColumnCatalog metadata)
        (VB.fromList (unField rg.rg_columns))

rowGroupMayMatchWithCatalog ::
    ColumnCatalog -> VB.Vector ColumnChunk -> Expr Bool -> Bool
rowGroupMayMatchWithCatalog catalog chunks = go
  where
    go :: Expr Bool -> Bool
    go (Binary op l r)
        | Just tag <- builtinOf (binaryId op) =
            case (l, r) of
                (l' :: Expr lt, r' :: Expr rt)
                    | Just Refl <- testEquality (typeRep @lt) (typeRep @Bool)
                    , Just Refl <- testEquality (typeRep @rt) (typeRep @Bool) ->
                        case tag of
                            BAnd -> go l' && go r'
                            BNullAnd -> go l' && go r'
                            BOr -> go l' || go r'
                            BNullOr -> go l' || go r'
                            _ -> True
                (Col name :: Expr lt, Lit (v :: rt))
                    | Just Refl <- testEquality (typeRep @lt) (typeRep @rt) ->
                        compareLiteral (typeRep @rt) name tag v
                (Lit (v :: lt), Col name :: Expr rt)
                    | Just Refl <- testEquality (typeRep @lt) (typeRep @rt) ->
                        compareLiteral (typeRep @lt) name (flipped tag) v
                _ -> True
    go _ = True

    flipped :: BinOpId -> BinOpId
    flipped BLt = BGt
    flipped BGt = BLt
    flipped BLeq = BGeq
    flipped BGeq = BLeq
    flipped other = other

    compareLiteral :: TypeRep a -> T.Text -> BinOpId -> a -> Bool
    compareLiteral ty name cmp value = fromMaybe True $ do
        (phys, lo, hi) <- columnRange name
        v <- case phys of
            INT32 _
                | Just Refl <- testEquality ty (typeRep @Int32) ->
                    Just (fromIntegral value)
            INT64 _
                | Just Refl <- testEquality ty (typeRep @Int64) ->
                    Just value
            _
                | Just Refl <- testEquality ty (typeRep @Int)
                , lo >= fromIntegral (minBound :: Int)
                , hi <= fromIntegral (maxBound :: Int) ->
                    Just (fromIntegral value)
            _ -> Nothing
        pure $ case cmp of
            BEq -> lo <= v && v <= hi
            BNeq -> not (lo == v && hi == v)
            BLt -> lo < v
            BLeq -> lo <= v
            BGt -> hi > v
            BGeq -> hi >= v
            _ -> True

    columnRange :: T.Text -> Maybe (ThriftType, Int64, Int64)
    columnRange name = do
        i <- Map.lookup name catalog.nameToIndex
        column <- catalog.columns VB.!? i
        let desc = column.description
            hint = column.hint
        if desc.maxRepetitionLevel /= 0
            || hint == NativeInteger
            || not (isSignedPlainInt desc.colLogicalType)
            || not (isSignedConvertedType desc.colConvertedType)
            then Nothing
            else do
                cc <- chunks VB.!? i
                meta <- unField cc.cc_meta_data
                stats <- unField meta.cmd_statistics
                (loBs, hiBs) <- statsBounds stats
                let phys = unField meta.cmd_type
                lo <- decodeInt phys loBs
                hi <- decodeInt phys hiBs
                if lo <= hi && desc.colElementType == Just phys
                    then Just (phys, lo, hi)
                    else Nothing

    isSignedPlainInt :: Maybe LogicalType -> Bool
    isSignedPlainInt Nothing = True
    isSignedPlainInt (Just (LT_INTEGER f)) = unField (unField f).int_isSigned
    isSignedPlainInt _ = False

    isSignedConvertedType :: Maybe ConvertedType -> Bool
    isSignedConvertedType Nothing = True
    isSignedConvertedType (Just (INT_8 _)) = True
    isSignedConvertedType (Just (INT_16 _)) = True
    isSignedConvertedType (Just (INT_32 _)) = True
    isSignedConvertedType (Just (INT_64 _)) = True
    isSignedConvertedType _ = False

    statsBounds :: Statistics -> Maybe (BS.ByteString, BS.ByteString)
    statsBounds stats =
        case (unField stats.stats_min_value, unField stats.stats_max_value) of
            (Just loB, Just hiB) -> Just (loB, hiB)
            _ -> (,) <$> unField stats.stats_min <*> unField stats.stats_max

    decodeInt :: ThriftType -> BS.ByteString -> Maybe Int64
    decodeInt (INT32 _) bs
        | BS.length bs == 4 =
            Just (fromIntegral (fromIntegral (littleEndianWord32 bs) :: Int32))
    decodeInt (INT64 _) bs
        | BS.length bs == 8 = Just (fromIntegral (littleEndianWord64 bs))
    decodeInt _ _ = Nothing
