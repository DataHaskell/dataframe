{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure logical 'groupBy', on-demand 'GroupLayout' materialization, and
module DataFrame.Internal.Grouping (
    GroupedDataFrame (..),
    GroupLayout (..),
    groupBy,
    materializeGroupLayout,
    materializeGroupLayoutSeq,
    materializeGroupLayoutPar,
    hashDistinctRows,
    hashSetOpRows,
    eqKeyRow,
) where

import Control.Exception (throw)
import Control.Monad (unless, when)
import Control.Monad.ST (ST, runST)
import Data.Bits (unsafeShiftL, unsafeShiftR, (.&.), (.|.))
import qualified Data.List as L
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word8)

import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.Internal.Algorithms.Rank.Radix (rankByHash)
import DataFrame.Internal.Column (
    Column (..),
    DictionaryProperties (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    ValidityMask (..),
    indexLogical,
    indexVecAt,
    packedBytesSlice,
    parBackpermute2Int,
    sliceEqBytes,
    testBitSlice,
    validityIsValidAt,
 )
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Data.HashTable (htInsert, newHashTable)
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
 )
import DataFrame.Internal.Grouping.Direct (
    directLayoutMorsel,
    visFromMorsel,
    visFromRowToGroup,
 )
import DataFrame.Internal.Grouping.KeyEncoder (
    KeyEncoder (..),
    buildKeyEncoder,
    encodeDenseMorsel,
 )
import DataFrame.Internal.Grouping.Partition (
    GroupLayout (..),
    GroupedDataFrame (..),
 )
import DataFrame.Internal.Grouping.Partitioned (
    parallelAssignGroupsCols,
    rtgFromVisOffs,
 )
import DataFrame.Internal.Row.RowHash (
    computeRowHashesWith,
    hashRowRange,
 )

-- | O(k) pure logical grouping: validates key column names and resolves
groupBy :: [T.Text] -> DataFrame -> GroupedDataFrame
groupBy names df
    | any (`notElem` allCols) names =
        throw $
            ColumnsNotFoundException
                (names L.\\ allCols)
                "groupBy"
                allCols
    | otherwise =
        let !keyIdxs = VU.fromList [columnIndices df M.! nm | nm <- names]
         in GroupedDataFrame
                { groupedFrame = df
                , groupedKeyColumns = names
                , groupedKeyIndices = keyIdxs
                }
  where
    allCols = columnNames df

-- | Materialize a complete physical 'GroupLayout' (Way B + lazy Way A) on
materializeGroupLayout :: GroupedDataFrame -> GroupLayout
materializeGroupLayout gdf
    | n == 0 =
        GroupLayout
            { glGroupCount = 0
            , glFirstRows = VU.empty
            , glGroupedRows = VU.empty
            , glGroupOffsets = VU.singleton 0
            , glRowToGroup = VU.empty
            }
    | DenseKeyDomain dom fields <- buildKeyEncoder keyCols =
        let (offs, reps, ctg, !nGroups) =
                directLayoutMorsel (encodeDenseMorsel fields) n dom
            !identity = isIdentityMap ctg
            fillGid buf lo hi = do
                encodeDenseMorsel fields buf lo hi
                unless identity $ do
                    let !len = hi - lo
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                c <- VUM.unsafeRead buf j
                                VUM.unsafeWrite buf j (VU.unsafeIndex ctg c)
                                go (j + 1)
                    go 0
            !vis = visFromMorsel fillGid n nGroups offs
            rtg = rtgFromVisOffs n vis offs
         in GroupLayout
                { glGroupCount = nGroups
                , glFirstRows = reps
                , glGroupedRows = vis
                , glGroupOffsets = offs
                , glRowToGroup = rtg
                }
    | shouldParallelize parThreshold n = materializeGroupLayoutPar gdf
    | otherwise = materializeGroupLayoutSeq gdf
  where
    df = groupedFrame gdf
    !n = nRows df
    keyCols = [columns df V.! idx | idx <- VU.toList (groupedKeyIndices gdf)]

-- | Sequential hash-based layout materialization (canonical hash order).
materializeGroupLayoutSeq :: GroupedDataFrame -> GroupLayout
materializeGroupLayoutSeq gdf
    | n == 0 = GroupLayout 0 VU.empty VU.empty (VU.singleton 0) VU.empty
    | otherwise =
        let indicesToGroup = keyColIndices (groupedKeyColumns gdf) df
            (rtg0, repHash, repRow) = assignGroups df indicesToGroup n
            !nGroups = VU.length repHash
            !remap = canonicalRemap repHash repRow
            !rtg = VU.map (VU.unsafeIndex remap) rtg0
            !firstRows = VU.create $ do
                mv <- VUM.unsafeNew nGroups
                let go !g
                        | g >= nGroups = pure ()
                        | otherwise = do
                            VUM.unsafeWrite mv (VU.unsafeIndex remap g) (VU.unsafeIndex repRow g)
                            go (g + 1)
                go 0
                pure mv
            !offs = VU.create $ do
                counts <- VUM.replicate nGroups (0 :: Int)
                let cnt !i
                        | i >= n = pure ()
                        | otherwise = do
                            VUM.unsafeModify counts (+ 1) (VU.unsafeIndex rtg i)
                            cnt (i + 1)
                cnt 0
                o <- VUM.unsafeNew (nGroups + 1)
                let scan !g !acc
                        | g >= nGroups = VUM.unsafeWrite o nGroups acc
                        | otherwise = do
                            VUM.unsafeWrite o g acc
                            c <- VUM.unsafeRead counts g
                            scan (g + 1) (acc + c)
                scan 0 0
                pure o
            !vis = visFromRowToGroup n nGroups offs rtg
         in GroupLayout
                { glGroupCount = nGroups
                , glFirstRows = firstRows
                , glGroupedRows = vis
                , glGroupOffsets = offs
                , glRowToGroup = rtg
                }
  where
    df = groupedFrame gdf
    !n = nRows df

-- | Parallel partitioned hash-based layout materialization (canonical hash
materializeGroupLayoutPar :: GroupedDataFrame -> GroupLayout
materializeGroupLayoutPar gdf
    | n == 0 = GroupLayout 0 VU.empty VU.empty (VU.singleton 0) VU.empty
    | otherwise =
        let indicesToGroup = keyColIndices (groupedKeyColumns gdf) df
            selectedCols = map (columns df V.!) indicesToGroup
            !eqRow = eqKeyRow df indicesToGroup
            (vis, os) = parallelAssignGroupsCols n selectedCols eqRow
            !nGroups = VU.length os - 1
            !firstRows =
                if nGroups == n
                    then vis
                    else parBackpermute2Int vis os
            rtg = rtgFromVisOffs n vis os
         in GroupLayout
                { glGroupCount = nGroups
                , glFirstRows = firstRows
                , glGroupedRows = vis
                , glGroupOffsets = os
                , glRowToGroup = rtg
                }
  where
    df = groupedFrame gdf
    !n = nRows df
{-# NOINLINE materializeGroupLayoutPar #-}

-- * Dedicated HashDistinct & HashSetOp (never route through groupBy)

-- | Dedicated hash distinct returning first-occurrence row indices.
hashDistinctRows :: DataFrame -> VU.Vector Int
hashDistinctRows df
    | n <= 0 = VU.empty
    | otherwise =
        let allIdxs = [0 .. V.length (columns df) - 1]
            selectedCols = V.toList (columns df)
            !eqRow = eqKeyRow df allIdxs
         in if not (shouldParallelize parThreshold n)
                then distinctSeq eqRow (computeRowHashesWith True n selectedCols) n
                else distinctPar eqRow (computeRowHashesWith True n selectedCols) n
  where
    !n = nRows df

distinctSeq :: (Int -> Int -> Bool) -> VU.Vector Int -> Int -> VU.Vector Int
distinctSeq eqRow hashes !n = runST $ do
    ht <- newHashTable n
    reps <- VUM.unsafeNew n
    let go !i !next
            | i >= n = pure next
            | otherwise = do
                let !h = VU.unsafeIndex hashes i
                (_, isNew) <- htInsert ht eqRow next i h
                if isNew
                    then do
                        VUM.unsafeWrite reps next i
                        go (i + 1) (next + 1)
                    else go (i + 1) next
    !nUniq <- go 0 0
    VU.unsafeFreeze (VUM.unsafeSlice 0 nUniq reps)

data DistinctBucket
    = DistinctBucket !(VU.Vector Int) !(VU.Vector Int) !(VU.Vector Int)

distinctPar :: (Int -> Int -> Bool) -> VU.Vector Int -> Int -> VU.Vector Int
distinctPar eqRow hashes !n =
    let !pBits = 8 :: Int
        !nParts = 1 `unsafeShiftL` pBits
        !pShift = 64 - pBits
        chunks =
            parChunksWith rwhnfUnit (chunksFor parThreshold n) $ \ !lo !hi ->
                runST $ do
                    let !len = hi - lo
                    hist <- VUM.replicate nParts (0 :: Int)
                    let cnt !i
                            | i >= hi = pure ()
                            | otherwise = do
                                let !p = VU.unsafeIndex hashes i `unsafeShiftR` pShift
                                VUM.unsafeModify hist (+ 1) p
                                cnt (i + 1)
                    cnt lo
                    offs <- VUM.unsafeNew (nParts + 1)
                    let scan !p !acc
                            | p >= nParts = VUM.unsafeWrite offs nParts acc
                            | otherwise = do
                                VUM.unsafeWrite offs p acc
                                c <- VUM.unsafeRead hist p
                                VUM.unsafeWrite hist p acc
                                scan (p + 1) (acc + c)
                    scan 0 0
                    bHashes <- VUM.unsafeNew len
                    bRows <- VUM.unsafeNew len
                    let scatter !i
                            | i >= hi = pure ()
                            | otherwise = do
                                let !h = VU.unsafeIndex hashes i
                                    !p = h `unsafeShiftR` pShift
                                pos <- VUM.unsafeRead hist p
                                VUM.unsafeWrite hist p (pos + 1)
                                VUM.unsafeWrite bHashes pos h
                                VUM.unsafeWrite bRows pos i
                                scatter (i + 1)
                    scatter lo
                    DistinctBucket
                        <$> VU.unsafeFreeze offs
                        <*> VU.unsafeFreeze bHashes
                        <*> VU.unsafeFreeze bRows
        partReps = parIndicesWith rwhnfUnit nParts $ \ !p ->
            let !pTotal =
                    sum
                        [ VU.unsafeIndex o (p + 1) - VU.unsafeIndex o p
                        | DistinctBucket o _ _ <- chunks
                        ]
             in if pTotal == 0
                    then VU.empty
                    else runST $ do
                        ht <- newHashTable pTotal
                        reps <- VUM.unsafeNew pTotal
                        let drain !next [] = pure next
                            drain !next (DistinctBucket o bh br : rest) = do
                                let !s = VU.unsafeIndex o p
                                    !e = VU.unsafeIndex o (p + 1)
                                    go !i !u
                                        | i >= e = pure u
                                        | otherwise = do
                                            let !h = VU.unsafeIndex bh i
                                                !r = VU.unsafeIndex br i
                                            (_, isNew) <- htInsert ht eqRow u r h
                                            if isNew
                                                then do
                                                    VUM.unsafeWrite reps u r
                                                    go (i + 1) (u + 1)
                                                else go (i + 1) u
                                !u' <- go s next
                                drain u' rest
                        !nUniq <- drain 0 chunks
                        VU.unsafeFreeze (VUM.unsafeSlice 0 nUniq reps)
     in concatUnboxed partReps

-- | Dedicated hash set operation ('intersect' / 'difference') over @combined
hashSetOpRows :: (Bool -> Bool -> Bool) -> Int -> DataFrame -> VU.Vector Int
hashSetOpRows keep !leftRows combined
    | totalRows <= 0 = VU.empty
    | otherwise = runST $ do
        let allIdxs = [0 .. V.length (columns combined) - 1]
            selectedCols = V.toList (columns combined)
            !hashes = computeRowHashesWith True totalRows selectedCols
            !eqRow = eqKeyRow combined allIdxs
        ht <- newHashTable totalRows
        reps <- VUM.unsafeNew totalRows
        flags <- VUM.replicate totalRows (0 :: Word8)
        let go !i !next
                | i >= totalRows = pure next
                | otherwise = do
                    let !h = VU.unsafeIndex hashes i
                        !bit = if i < leftRows then (1 :: Word8) else (2 :: Word8)
                    (gid, isNew) <- htInsert ht eqRow next i h
                    when isNew (VUM.unsafeWrite reps next i)
                    cur <- VUM.unsafeRead flags gid
                    VUM.unsafeWrite flags gid (cur .|. bit)
                    go (i + 1) (if isNew then next + 1 else next)
        !nUniq <- go 0 0
        out <- VUM.unsafeNew nUniq
        let emit !g !k
                | g >= nUniq = pure k
                | otherwise = do
                    f <- VUM.unsafeRead flags g
                    if keep ((f .&. 1) /= 0) ((f .&. 2) /= 0)
                        then do
                            r <- VUM.unsafeRead reps g
                            VUM.unsafeWrite out k r
                            emit (g + 1) (k + 1)
                        else emit (g + 1) k
        !nOut <- emit 0 0
        VU.unsafeFreeze (VUM.unsafeSlice 0 nOut out)
  where
    !totalRows = nRows combined

-- * Internal hash helpers

keyColIndices :: [T.Text] -> DataFrame -> [Int]
keyColIndices names df =
    M.elems $ M.filterWithKey (\k _ -> k `elem` names) (columnIndices df)

assignGroups ::
    DataFrame -> [Int] -> Int -> (VU.Vector Int, VU.Vector Int, VU.Vector Int)
assignGroups df indicesToGroup n = runST $ do
    hashes <- computeHashes df indicesToGroup n
    let !eqRow = eqKeyRow df indicesToGroup
    ht <- newHashTable n
    rtg <- VUM.new n
    repHashM <- VUM.new n
    repRowM <- VUM.new n
    let go !i !next
            | i >= n = pure next
            | otherwise = do
                let !h = VU.unsafeIndex hashes i
                (gid, isNew) <- htInsert ht eqRow next i h
                VUM.unsafeWrite rtg i gid
                when isNew $ do
                    VUM.unsafeWrite repHashM next h
                    VUM.unsafeWrite repRowM next i
                go (i + 1) (if isNew then next + 1 else next)
    !nGroups <- go 0 0
    frozen <- VU.unsafeFreeze rtg
    repHash <- VU.unsafeFreeze (VUM.slice 0 nGroups repHashM)
    repRow <- VU.unsafeFreeze (VUM.slice 0 nGroups repRowM)
    pure (frozen, repHash, repRow)

canonicalRemap :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
canonicalRemap repHash _repRow =
    runST (rankByHash (pure . VU.unsafeIndex repHash) (VU.length repHash))

computeHashes :: DataFrame -> [Int] -> Int -> ST s (VU.Vector Int)
computeHashes df indicesToGroup n = do
    mh <- VUM.unsafeNew n
    let selectedCols = map (columns df V.!) indicesToGroup
    hashRowRange True mh 0 n selectedCols
    VU.unsafeFreeze mh

-- | Compare unboxed keys first and unroll comparisons for one to three keys.
eqKeyRow :: DataFrame -> [Int] -> Int -> Int -> Bool
eqKeyRow df indicesToGroup =
    let rawCols = map (columns df V.!) indicesToGroup
        orderedCols = L.sortOn colEqCost rawCols
     in case map colEqRow orderedCols of
            [p1] -> p1
            [p1, p2] -> \a b -> p1 a b && p2 a b
            [p1, p2, p3] -> \a b -> p1 a b && p2 a b && p3 a b
            preds ->
                let go [] _ _ = True
                    go (p : ps) a b = p a b && go ps a b
                 in go preds
  where
    colEqCost :: Column -> Int
    colEqCost (Column _ (PhysicalArray _ AllValid (PrimitiveStorage _))) = 0
    colEqCost (Column _ (PhysicalArray _ AllValid (DictionaryStorage _ p _)))
        | dictionaryIsUnique p = 0
    colEqCost (Column _ (PhysicalArray _ _ (PrimitiveStorage _))) = 1
    colEqCost (Column _ (PhysicalArray _ _ (PackedBytesStorage _))) = 2
    colEqCost _ = 3

colEqRow :: Column -> (Int -> Int -> Bool)
colEqRow (Column lt pa@(PhysicalArray _ vm st)) =
    let eqV = case st of
            PrimitiveStorage pb -> eqPrim pb
            PackedBytesStorage pb -> \a b ->
                a == b
                    || let (arrA, oA, lA) = packedBytesSlice pb a
                           (arrB, oB, lB) = packedBytesSlice pb b
                        in sliceEqBytes arrA oA lA arrB oB lB
            DictionaryStorage ixs props vals
                | dictionaryIsUnique props -> \a b -> indexVecAt ixs a == indexVecAt ixs b
                | PackedBytesStorage pb <- arrayStorage vals -> \a b ->
                    let !ra = indexVecAt ixs a
                        !rb = indexVecAt ixs b
                     in ra == rb
                            || let (arrA, oA, lA) = packedBytesSlice pb ra
                                   (arrB, oB, lB) = packedBytesSlice pb rb
                                in sliceEqBytes arrA oA lA arrB oB lB
            EmptyStorage -> \_ _ -> True
            _ -> \a b -> indexLogical lt pa a == indexLogical lt pa b
     in withNulls vm eqV
  where
    eqPrim = \case
        PrimI64 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimI32 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimI16 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimI8 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimU64 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimU32 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimU16 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimU8 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimF64 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimF32 v -> \a b -> VU.unsafeIndex v a == VU.unsafeIndex v b
        PrimBit bs -> \a b -> testBitSlice bs a == testBitSlice bs b

withNulls :: ValidityMask -> (Int -> Int -> Bool) -> (Int -> Int -> Bool)
withNulls AllValid eqV = eqV
withNulls AllNull _ = \_ _ -> True
withNulls vm eqV = \a b ->
    case (validityIsValidAt vm a, validityIsValidAt vm b) of
        (True, True) -> eqV a b
        (False, False) -> True
        _ -> False
{-# INLINE withNulls #-}

isIdentityMap :: VU.Vector Int -> Bool
isIdentityMap m = go 0
  where
    !k = VU.length m
    go !i
        | i >= k = True
        | VU.unsafeIndex m i /= i = False
        | otherwise = go (i + 1)

nRows :: DataFrame -> Int
nRows = fst . dataframeDimensions
