{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE Strict #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Internal.Grouping (
    groupBy,
    groupBySeq,
    groupByPar,
    buildRowToGroup,
    changingPoints,
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Exception (throw)
import Control.Monad
import Control.Monad.ST (ST, runST)
import Data.Bits (unsafeShiftR, (.&.))
import Data.Int (Int32)
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import DataFrame.Errors
import DataFrame.Internal.Algorithms.Hash
import DataFrame.Internal.Algorithms.Rank.Radix (rankByHash)
import DataFrame.Internal.Column.Base (
    Column (..),
    materializeMerged,
 )
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    bitmapTestBit,
 )
import DataFrame.Internal.Column.Conversion (widenToInt)
import DataFrame.Internal.Column.Encode (dictEncodeColumnUpTo)
import DataFrame.Internal.Column.Types
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parBoundsWith,
    parChunksWith,
    parGenerateUnboxedST,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Data.HashTable (htInsert, newHashTable)
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (..),
    PackedSel (..),
    PackedTextData (..),
    offCount,
    packedLength,
    packedSlice,
    selAt,
    sliceEqBytes,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    DictKeyCodes (..),
    GroupLookup (..),
    GroupedDataFrame (..),
    IntKeyRange (..),
 )
import DataFrame.Internal.Grouping.Direct (
    ascendingCodeGroups,
    directGroupThreshold,
    rangeOf,
 )
import qualified DataFrame.Internal.Grouping.Direct as GD
import DataFrame.Internal.Grouping.Partitioned (
    parallelAssignGroupsCols,
    rtgFromVisOffs,
 )
import Type.Reflection (typeRep)

-- | O(k * n) group the dataframe by the given key columns via a hash table.
groupBy ::
    [T.Text] ->
    DataFrame ->
    GroupedDataFrame
groupBy names df
    | any (`notElem` columnNames df) names =
        throw $
            ColumnsNotFoundException
                (names L.\\ columnNames df)
                "groupBy"
                (columnNames df)
    | nRows df == 0 =
        Grouped
            df
            names
            VU.empty
            (VU.fromList [0])
            VU.empty
    | Just dg <- tryDirectGroup names df = dg
    | shouldParallelize parThreshold n = groupByPar names df
    | otherwise = groupBySeq names df
  where
    !n = nRows df

-- | Low-cardinality direct-indexed grouping fast path for multi-key lists.
tryDirectGroup :: [T.Text] -> DataFrame -> Maybe GroupedDataFrame
tryDirectGroup [] _ = Nothing
tryDirectGroup names df = do
    cols <-
        traverse (\nm -> M.lookup nm (columnIndices df) >>= (columns df V.!?)) names
    case traverse fusedKey cols of
        Just keys -> fusedDirectGroup names df keys
        Nothing -> case (names, cols) of
            ([name], [col]) -> tryDictGroup (nRows df) df [name] col
            _ -> Nothing

-- | Specialized unboxed payload of a single direct key, when available.
data FusedKeyRepr
    = FKRShift !(VU.Vector Int) !Int
    | FKRSel32 !(VU.Vector Int32)
    | FKRGeneric

-- | One key column of a fused multi-key direct grouping.
data FusedKey = FusedKey
    { fkCode :: Int -> Int
    , fkDomain :: !Int
    , fkRepr :: !FusedKeyRepr
    }

-- | Classify a key column for the fused multi-key direct path.
fusedKey :: Column -> Maybe FusedKey
fusedKey col@(UnboxedColumn Nothing (_ :: VU.Vector a))
    | Just v <- asIntKeys col
    , not (VU.null v) =
        let (!mn, !mx) = rangeOf v
            !range = mx - mn + 1
         in if range >= 1 && range <= directGroupThreshold
                then
                    Just
                        ( FusedKey
                            (\i -> VU.unsafeIndex v i - mn)
                            range
                            (FKRShift v mn)
                        )
                else Nothing
fusedKey (PackedText Nothing p)
    | Just sel <- ptSel p
    , ptCanonicalSel p =
        let offs = ptOffsets p
            !card = offCount offs - 1
            repr = case sel of
                Sel32 s -> FKRSel32 s
                Sel64 _ -> FKRGeneric
         in if card >= 1 && card <= directGroupThreshold
                then
                    Just
                        ( FusedKey
                            (\i -> let c = selAt sel i in if c >= card then -1 else c)
                            card
                            repr
                        )
                else Nothing
fusedKey _ = Nothing

-- | An integral key column as 'Int's; floats are refused.
asIntKeys :: Column -> Maybe (VU.Vector Int)
asIntKeys (UnboxedColumn Nothing (v :: VU.Vector a)) = case sFloating @a of
    STrue -> Nothing
    SFalse -> widenToInt v
asIntKeys _ = Nothing

-- | Fuse per-key codes into one mixed-radix code per row and group directly.
fusedDirectGroup ::
    [T.Text] -> DataFrame -> [FusedKey] -> Maybe GroupedDataFrame
fusedDirectGroup names df keys = do
    domain <- fusedDomain (map fkDomain keys)
    let n = nRows df
        codeAt' = fusedCodeAt keys
        fastCode = case keys of
            [FusedKey _ _ (FKRShift v mn)] -> GD.OffsetIntCode v mn
            [FusedKey _ _ (FKRSel32 s)] -> GD.DictCode32 s
            _ -> GD.ComputedCode codeAt'
    (offs, reps, ctg, nGroups) <-
        if GD.useTwoLevel n domain
            then GD.directLayoutLazyFast fastCode codeAt' n domain ascendingCodeGroups
            else directLayoutLazy codeAt' n domain ascendingCodeGroups
    let !identity = isIdentityMap ctg
        mCtg = if identity then Nothing else Just ctg
        gidFn =
            if identity
                then codeAt'
                else VU.unsafeIndex ctg . codeAt'
        gl = case keys of
            [FusedKey _ d (FKRShift v mn)] ->
                OffsetIntKey (IntKeyRange v mn d) mCtg
            [FusedKey _ d (FKRSel32 s)] ->
                DictCodeKey (DictKeyCodes s d) mCtg
            [FusedKey _ d1 (FKRSel32 s1), FusedKey _ d2 (FKRSel32 s2)] ->
                DictPairKey (DictKeyCodes s1 d1) (DictKeyCodes s2 d2) mCtg
            [FusedKey _ d1 (FKRSel32 s1), FusedKey _ d2 (FKRShift v2 mn2)] ->
                DictAndOffsetIntKey (DictKeyCodes s1 d1) (IntKeyRange v2 mn2 d2) mCtg
            [FusedKey _ d1 (FKRShift v1 mn1), FusedKey _ d2 (FKRShift v2 mn2)] ->
                OffsetIntPairKey (IntKeyRange v1 mn1 d1) (IntKeyRange v2 mn2 d2) mCtg
            _ -> ComputedGroupId gidFn
        ~vis
            | GD.useVisTwoLevel n nGroups =
                GD.visFromGroupAt n nGroups offs gidFn
            | otherwise =
                visFromCodes codeAt' ctg offs n nGroups
        ~rtg = rtgFromCodes codeAt' ctg n
    Just
        ( GroupedInternal
            df
            names
            vis
            offs
            rtg
            reps
            (Just gl)
        )

-- | Product of the per-key domains, or 'Nothing' past the direct threshold.
fusedDomain :: [Int] -> Maybe Int
fusedDomain = go 1
  where
    go !acc [] = Just acc
    go !acc (d : ds)
        | d < 1 || d > directGroupThreshold = Nothing
        | acc * d > directGroupThreshold = Nothing
        | otherwise = go (acc * d) ds

-- | Per-row fused mixed-radix code; @-1@ when any component code is invalid.
fusedCodeAt :: [FusedKey] -> (Int -> Int)
fusedCodeAt [] = const (-1)
fusedCodeAt (k0 : ks0) = go (fkCode k0) ks0
  where
    go f [] = f
    go f (k : ks) =
        let !d = fkDomain k
            g = fkCode k
         in go
                ( \i ->
                    let a = f i
                     in if a < 0
                            then -1
                            else let b = g i in if b < 0 then -1 else a * d + b
                )
                ks

-- | Dictionary-encode a single text key, then group by counting sort.
tryDictGroup ::
    Int -> DataFrame -> [T.Text] -> Column -> Maybe GroupedDataFrame
tryDictGroup n df names col
    | dictGroupEnabled && not (shouldParallelize parThreshold n) = do
        (codes, card) <- dictEncodeColumnUpTo dictSingleThreshold col
        let (vis, os) = indicesFromGroups codes card
        Just (Grouped df names vis os codes)
    | otherwise = Nothing

-- | Master switch for the single-key dict-encode grouping path.
dictGroupEnabled :: Bool
dictGroupEnabled = False

-- | Cardinality ceiling for the single-key dict-encode probe.
dictSingleThreshold :: Int
dictSingleThreshold = 4096

-- | The sequential grouping path: one open-addressing table over all rows.
groupBySeq :: [T.Text] -> DataFrame -> GroupedDataFrame
groupBySeq names df =
    let !n = nRows df
        indicesToGroup = keyColIndices names df
        (rtg0, repHash, repRow) = assignGroups df indicesToGroup n
        !nGroups = VU.length repHash
        !remap = canonicalRemap repHash repRow
        !rtg = VU.map (VU.unsafeIndex remap) rtg0
        (vis, os) = indicesFromGroups rtg nGroups
     in Grouped df names vis os rtg

-- | The parallel partitioned grouping path, identical in output to sequential.
groupByPar :: [T.Text] -> DataFrame -> GroupedDataFrame
groupByPar names df =
    let !n = nRows df
        indicesToGroup = keyColIndices names df
        selectedCols = map (materializeMerged . (columns df V.!)) indicesToGroup
        !eqRow = eqKeyRow df indicesToGroup
        (vis, os) = parallelAssignGroupsCols n selectedCols eqRow
     in -- rowToGroup stays an unforced argument (the module is -XStrict).
        Grouped df names vis os (rtgFromVisOffs n vis os)
{-# NOINLINE groupByPar #-}

-- | Column indices of the requested key columns, in column order.
keyColIndices :: [T.Text] -> DataFrame -> [Int]
keyColIndices names df =
    M.elems $ M.filterWithKey (\k _ -> k `elem` names) (columnIndices df)

-- | Assign every row a dense group id in first-appearance order.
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

-- | Map each first-appearance group id to its canonical id (by hash).
canonicalRemap :: VU.Vector Int -> VU.Vector Int -> VU.Vector Int
canonicalRemap repHash _repRow =
    runST (rankByHash (pure . VU.unsafeIndex repHash) (VU.length repHash))

-- | Compute the FNV row-hash of the key columns into an unboxed vector.
computeHashes :: DataFrame -> [Int] -> Int -> ST s (VU.Vector Int)
computeHashes df indicesToGroup n = do
    mh <- VUM.replicate n fnvOffset
    -- Merged key columns are exotic; hash their eager form.
    let selectedCols = map (materializeMerged . (columns df V.!)) indicesToGroup
    forM_ selectedCols $ \case
        UnboxedColumn ubm (v :: VU.Vector a) ->
            case testEquality (typeRep @a) (typeRep @Int) of
                Just Refl -> hashUnboxed mh ubm mixInt v
                Nothing ->
                    case testEquality (typeRep @a) (typeRep @Double) of
                        Just Refl -> hashUnboxed mh ubm mixDouble v
                        Nothing ->
                            case sIntegral @a of
                                STrue ->
                                    hashUnboxed mh ubm (\h d -> mixInt h (fromIntegral @a @Int d)) v
                                SFalse ->
                                    case sFloating @a of
                                        STrue ->
                                            hashUnboxed mh ubm (\h d -> mixDouble h (realToFrac d :: Double)) v
                                        SFalse ->
                                            hashUnboxed mh ubm mixShow v
        BoxedColumn bm (v :: V.Vector a) ->
            case testEquality (typeRep @a) (typeRep @T.Text) of
                Just Refl ->
                    V.imapM_
                        ( \i t -> do
                            !h <- VUM.unsafeRead mh i
                            let h' = case bm of
                                    Just bm' | not (bitmapTestBit bm' i) -> mixInt h nullSalt
                                    _ -> mixText h t
                            VUM.unsafeWrite mh i h'
                        )
                        v
                Nothing ->
                    V.imapM_
                        ( \i d -> do
                            !h <- VUM.unsafeRead mh i
                            let h' = case bm of
                                    Just bm' | not (bitmapTestBit bm' i) -> mixInt h nullSalt
                                    _ -> mixShow h d
                            VUM.unsafeWrite mh i h'
                        )
                        v
        PackedText bm p -> hashPacked mh bm p
        MergedColumn _ _ ->
            error "computeHashes: MergedColumn is normalized before hashing"
    VU.unsafeFreeze mh

-- | Compare unboxed keys first and unroll comparisons for one to three keys.
eqKeyRow :: DataFrame -> [Int] -> Int -> Int -> Bool
eqKeyRow df indicesToGroup =
    let rawCols = map (columns df V.!) indicesToGroup
        orderedCols = L.sortOn colEqCost rawCols
     in case orderedCols of
            [ UnboxedColumn Nothing (v1 :: VU.Vector t1)
                , UnboxedColumn Nothing (v2 :: VU.Vector t2)
                ]
                    | Just Refl <- testEquality (typeRep @t1) (typeRep @Int)
                    , Just Refl <- testEquality (typeRep @t2) (typeRep @Int) ->
                        \a b ->
                            VU.unsafeIndex v1 a == VU.unsafeIndex v1 b
                                && VU.unsafeIndex v2 a == VU.unsafeIndex v2 b
            _ -> case map colEqRow orderedCols of
                [p1] -> p1
                [p1, p2] -> \a b -> p1 a b && p2 a b
                [p1, p2, p3] -> \a b -> p1 a b && p2 a b && p3 a b
                preds ->
                    let go [] _ _ = True
                        go (p : ps) a b = p a b && go ps a b
                     in go preds
  where
    colEqCost :: Column -> Int
    colEqCost (UnboxedColumn Nothing _) = 0
    colEqCost (UnboxedColumn (Just _) _) = 1
    colEqCost (PackedText Nothing p)
        | Just _ <- ptSel p, ptCanonicalSel p = 0
    colEqCost (PackedText _ _) = 2
    colEqCost (BoxedColumn _ _) = 3
    colEqCost (MergedColumn c _) = colEqCost c

-- | Per-column row equality respecting nulls.
colEqRow :: Column -> (Int -> Int -> Bool)
colEqRow c@(MergedColumn _ _) = colEqRow (materializeMerged c)
colEqRow (UnboxedColumn bm v) =
    let eqV a b = VU.unsafeIndex v a == VU.unsafeIndex v b
     in withNulls bm eqV
colEqRow (BoxedColumn bm v) =
    let eqV a b = V.unsafeIndex v a == V.unsafeIndex v b
     in withNulls bm eqV
colEqRow (PackedText bm p) =
    -- A canonical dictionary selection gives equal strings equal codes.
    let eqV = case ptSel p of
            Just sel
                | ptCanonicalSel p ->
                    \a b -> selAt sel a == selAt sel b
            _ -> packedEqRow p
     in withNulls bm eqV
{-# INLINE colEqRow #-}

-- | Byte equality of two packed-text rows, with the layout matched once.
packedEqRow :: PackedTextData -> (Int -> Int -> Bool)
packedEqRow (PackedTextData arr offs sel _) = case (sel, offs) of
    (Nothing, Offs32 o) -> \a b -> a == b || eqBase (off32 o) a b
    (Nothing, Offs64 o) -> \a b -> a == b || eqBase (VU.unsafeIndex o) a b
    (Just s, Offs32 o) -> eqSel s (off32 o)
    (Just s, Offs64 o) -> eqSel s (VU.unsafeIndex o)
  where
    off32 o i = fromIntegral (VU.unsafeIndex o i)
    -- Base rows; equal ones share bytes, and -1 is the empty string.
    eqSel s off a b =
        let !ra = selAt s a
            !rb = selAt s b
         in ra == rb || eqBase off ra rb
    eqBase off ra rb =
        let span r = if r < 0 then (0, 0) else let o = off r in (o, off (r + 1) - o)
            (!oa, !la) = span ra
            (!ob, !lb) = span rb
         in sliceEqBytes arr oa la arr ob lb
    {-# INLINE eqSel #-}
    {-# INLINE eqBase #-}

-- | Wrap a value-equality with null handling (both null counts as equal).
withNulls :: Maybe Bitmap -> (Int -> Int -> Bool) -> (Int -> Int -> Bool)
withNulls Nothing eqV = eqV
withNulls (Just bm) eqV = \a b ->
    case (bitmapTestBit bm a, bitmapTestBit bm b) of
        (True, True) -> eqV a b
        (False, False) -> True
        _ -> False
{-# INLINE withNulls #-}

-- | Derive @(valueIndices, offsets)@ from @rowToGroup@ by stable counting sort.
indicesFromGroups :: VU.Vector Int -> Int -> (VU.Vector Int, VU.Vector Int)
indicesFromGroups rtg nGroups = runST $ do
    let !n = VU.length rtg
    counts <- VUM.replicate (nGroups + 1) 0
    let countLoop !i
            | i >= n = pure ()
            | otherwise = do
                let !g = VU.unsafeIndex rtg i
                c <- VUM.unsafeRead counts g
                VUM.unsafeWrite counts g (c + 1)
                countLoop (i + 1)
    countLoop 0
    offsM <- VUM.new (nGroups + 1)
    let scan !k !acc
            | k > nGroups = pure ()
            | otherwise = do
                VUM.unsafeWrite offsM k acc
                c <- VUM.unsafeRead counts k
                scan (k + 1) (acc + c)
    scan 0 0
    let seed !k
            | k > nGroups = pure ()
            | otherwise = do
                s <- VUM.unsafeRead offsM k
                VUM.unsafeWrite counts k s
                seed (k + 1)
    seed 0
    vis <- VUM.new n
    let place !i
            | i >= n = pure ()
            | otherwise = do
                let !g = VU.unsafeIndex rtg i
                pos <- VUM.unsafeRead counts g
                VUM.unsafeWrite vis pos i
                VUM.unsafeWrite counts g (pos + 1)
                place (i + 1)
    place 0
    offs <- VU.unsafeFreeze offsM
    frozenVis <- VU.unsafeFreeze vis
    pure (frozenVis, offs)

-- | Contiguous per-worker row ranges, one chunk per capability when parallel.
directRowChunks :: Int -> [(Int, Int)]
directRowChunks = chunksFor parThreshold

-- | Like 'directRowChunks' but over a code/group domain.
directCodeSlices :: Int -> [(Int, Int)]
directCodeSlices = chunksFor 4096

-- | Packed per-chunk histogram: packed counts/first-rows and validity flag.
data PackedHist = PackedHist !(VU.Vector Int) !Bool

phOk :: PackedHist -> Bool
phOk (PackedHist _ ok) = ok

-- | Unpacked per-chunk histogram for frames with >= 2^31 rows.
data WideHist = WideHist !(VU.Vector Int) !(VU.Vector Int) !Bool

whOk :: WideHist -> Bool
whOk (WideHist _ _ ok) = ok

-- | Merged counts and first-occurrence rows over one code slice.
data CodeTotals = CodeTotals !(VU.Vector Int) !(VU.Vector Int)

-- | One row chunk bucketed by group id: group offsets and row indices.
data GroupBucket = GroupBucket !(VU.Vector Int) !(VU.Vector Int)

-- | The eager phases of the direct counting-sort grouping.
directLayoutLazy ::
    (Int -> Int) ->
    Int ->
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    Maybe (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
directLayoutLazy codeAt n card mkGroups
    | n <= 0 || card <= 0 = Nothing
    | n < packedRowLimit =
        let parts =
                parChunksWith
                    rwhnfUnit
                    (directRowChunks n)
                    (histFirstChunkPacked codeAt card)
         in if not (all phOk parts)
                then Nothing
                else
                    let slices =
                            parChunksWith
                                rwhnfUnit
                                (directCodeSlices card)
                                (sumFirstSlicePacked [h | PackedHist h _ <- parts])
                        !counts = concatUnboxed [c | CodeTotals c _ <- slices]
                        !firstAll = concatUnboxed [f | CodeTotals _ f <- slices]
                     in Just (finishLayout card mkGroups counts firstAll)
    | otherwise =
        let parts =
                parChunksWith
                    rwhnfUnit
                    (directRowChunks n)
                    (histFirstChunk codeAt card)
         in if not (all whOk parts)
                then Nothing
                else
                    let slices =
                            parChunksWith
                                rwhnfUnit
                                (directCodeSlices card)
                                ( sumFirstSlice
                                    [h | WideHist h _ _ <- parts]
                                    [f | WideHist _ f _ <- parts]
                                )
                        !counts = concatUnboxed [c | CodeTotals c _ <- slices]
                        !firstAll = concatUnboxed [f | CodeTotals _ f <- slices]
                     in Just (finishLayout card mkGroups counts firstAll)
{-# NOINLINE directLayoutLazy #-}

-- | Shared tail of 'directLayoutLazy': normalise and build offsets and reps.
finishLayout ::
    Int ->
    (VU.Vector Int -> (VU.Vector Int, Int)) ->
    VU.Vector Int ->
    VU.Vector Int ->
    (VU.Vector Int, VU.Vector Int, VU.Vector Int, Int)
finishLayout card mkGroups counts firstAll =
    let (codeToGroup, nGroups) = mkGroups counts
        !offs = scanGroupOffsets counts codeToGroup nGroups
        !reps = VU.create $ do
            repsM <- VUM.new nGroups
            let go !c
                    | c >= card = pure ()
                    | VU.unsafeIndex counts c == 0 = go (c + 1)
                    | otherwise = do
                        VUM.unsafeWrite
                            repsM
                            (VU.unsafeIndex codeToGroup c)
                            (VU.unsafeIndex firstAll c)
                        go (c + 1)
            go 0
            pure repsM
     in (offs, reps, codeToGroup, nGroups)

-- | Row limit for the packed count/first-row encoding (@row + 1 < 2^31@).
packedRowLimit :: Int
packedRowLimit = 0x7FFFFFFF

-- | One unit of count in the packed encoding; also the low-bits mask + 1.
packedCountOne :: Int
packedCountOne = 0x80000000

-- | Whether @codeToGroup@ maps every code to itself.
isIdentityMap :: VU.Vector Int -> Bool
isIdentityMap m = go 0
  where
    !k = VU.length m
    go !i
        | i >= k = True
        | VU.unsafeIndex m i /= i = False
        | otherwise = go (i + 1)

-- | Histogram one row chunk with the packed count and first-row encoding.
histFirstChunkPacked :: (Int -> Int) -> Int -> Int -> Int -> PackedHist
histFirstChunkPacked codeAt card lo hi = runST $ do
    acc <- VUM.replicate card (0 :: Int)
    let go !i
            | i >= hi = pure True
            | otherwise = do
                let !c = codeAt i
                if c < 0 || c >= card
                    then pure False
                    else do
                        x <- VUM.unsafeRead acc c
                        VUM.unsafeWrite
                            acc
                            c
                            (if x == 0 then packedCountOne + (i + 1) else x + packedCountOne)
                        go (i + 1)
    ok <- go lo
    PackedHist <$> VU.unsafeFreeze acc <*> pure ok

-- | Per-code totals and first occurrences from the packed chunk histograms.
sumFirstSlicePacked :: [VU.Vector Int] -> Int -> Int -> CodeTotals
sumFirstSlicePacked hists lo hi = runST $ do
    let !len = hi - lo
    totals <- VUM.unsafeNew len
    firstAll <- VUM.unsafeNew len
    let go !c
            | c >= hi = pure ()
            | otherwise = do
                let !j = c - lo
                    sumP [] !acc !firstRow = (acc, firstRow)
                    sumP (h : hs) !acc !firstRow =
                        let !x = VU.unsafeIndex h c
                            !cnt = x `unsafeShiftR` 31
                            !fo =
                                if firstRow < 0 && x /= 0
                                    then (x .&. (packedCountOne - 1)) - 1
                                    else firstRow
                         in sumP hs (acc + cnt) fo
                    (!s, !fo) = sumP hists 0 (-1)
                VUM.unsafeWrite totals j s
                VUM.unsafeWrite firstAll j fo
                go (c + 1)
    go lo
    CodeTotals <$> VU.unsafeFreeze totals <*> VU.unsafeFreeze firstAll

-- | Histogram one row chunk into a private count plus first occurrences.
histFirstChunk :: (Int -> Int) -> Int -> Int -> Int -> WideHist
histFirstChunk codeAt card lo hi = runST $ do
    acc <- VUM.replicate card (0 :: Int)
    firstOcc <- VUM.replicate card (-1 :: Int)
    let go !i
            | i >= hi = pure True
            | otherwise = do
                let !c = codeAt i
                if c < 0 || c >= card
                    then pure False
                    else do
                        x <- VUM.unsafeRead acc c
                        VUM.unsafeWrite acc c (x + 1)
                        when (x == 0) (VUM.unsafeWrite firstOcc c i)
                        go (i + 1)
    ok <- go lo
    WideHist
        <$> VU.unsafeFreeze acc
        <*> VU.unsafeFreeze firstOcc
        <*> pure ok

-- | Per-code totals over one code slice, plus each code's first occurrence.
sumFirstSlice :: [VU.Vector Int] -> [VU.Vector Int] -> Int -> Int -> CodeTotals
sumFirstSlice hists firsts lo hi = runST $ do
    let !len = hi - lo
    totals <- VUM.unsafeNew len
    firstAll <- VUM.unsafeNew len
    let go !c
            | c >= hi = pure ()
            | otherwise = do
                let !j = c - lo
                    sumP [] [] !acc !firstRow = (acc, firstRow)
                    sumP (h : hs) (f : fs) !acc !firstRow =
                        let !x = VU.unsafeIndex h c
                            !fo =
                                if firstRow < 0 && x > 0
                                    then VU.unsafeIndex f c
                                    else firstRow
                         in sumP hs fs (acc + x) fo
                    sumP _ _ _ _ = error "sumFirstSlice: mismatched partials"
                    (!s, !fo) = sumP hists firsts 0 (-1)
                VUM.unsafeWrite totals j s
                VUM.unsafeWrite firstAll j fo
                go (c + 1)
    go lo
    CodeTotals <$> VU.unsafeFreeze totals <*> VU.unsafeFreeze firstAll

-- | Exclusive prefix scan of per-group counts into the offsets array.
scanGroupOffsets :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int
scanGroupOffsets counts codeToGroup nGroups = VU.create $ do
    let !card = VU.length counts
    grpCount <- VUM.new nGroups
    let gather !c
            | c >= card = pure ()
            | otherwise = do
                let !cnt = VU.unsafeIndex counts c
                if cnt == 0
                    then gather (c + 1)
                    else do
                        VUM.unsafeWrite grpCount (VU.unsafeIndex codeToGroup c) cnt
                        gather (c + 1)
    gather 0
    offsM <- VUM.new (nGroups + 1)
    let scan !g !acc
            | g >= nGroups = VUM.unsafeWrite offsM nGroups acc
            | otherwise = do
                VUM.unsafeWrite offsM g acc
                c <- VUM.unsafeRead grpCount g
                scan (g + 1) (acc + c)
    scan 0 0
    pure offsM

-- | Deferred @rowToGroup@: one parallel per-row pass through @codeToGroup@.
rtgFromCodes :: (Int -> Int) -> VU.Vector Int -> Int -> VU.Vector Int
rtgFromCodes codeAt codeToGroup n =
    let identity = isIdentityMap codeToGroup
     in parGenerateUnboxedST parThreshold n $ \rtgM !lo !hi ->
            if identity
                then rtgChunkIdentity codeAt rtgM lo hi
                else rtgChunk codeAt codeToGroup rtgM lo hi
{-# NOINLINE rtgFromCodes #-}

-- | @rtg[j] = codeToGroup (codeAt (lo + j))@ over one 0-based row slice.
rtgChunk ::
    (Int -> Int) -> VU.Vector Int -> VUM.MVector s Int -> Int -> Int -> ST s ()
rtgChunk codeAt codeToGroup rtgM !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            VUM.unsafeWrite rtgM j (VU.unsafeIndex codeToGroup (codeAt (lo + j)))
            go (j + 1)

-- | 'rtgChunk' without the remap lookup (codeToGroup is the identity).
rtgChunkIdentity ::
    (Int -> Int) -> VUM.MVector s Int -> Int -> Int -> ST s ()
rtgChunkIdentity codeAt rtgM !lo !hi = go 0
  where
    !len = hi - lo
    go !j
        | j >= len = pure ()
        | otherwise = do
            VUM.unsafeWrite rtgM j (codeAt (lo + j))
            go (j + 1)

-- | Split groups into contiguous ranges balanced by row count.
groupBounds :: VU.Vector Int -> Int -> Int -> VU.Vector Int
groupBounds offs nGroups caps = VU.create $ do
    b <- VUM.new (caps + 1)
    let !nRows = VU.unsafeIndex offs nGroups
        !per = max 1 ((nRows + caps - 1) `div` caps)
        adv !target !gg
            | gg >= nGroups = nGroups
            | VU.unsafeIndex offs gg >= target = gg
            | otherwise = adv target (gg + 1)
        go !w !prev
            | w >= caps = VUM.unsafeWrite b caps nGroups
            | otherwise = do
                let !target = min nRows (w * per)
                    !g = adv target prev
                VUM.unsafeWrite b w g
                go (w + 1) g
    VUM.unsafeWrite b 0 0
    go 1 0
    pure b

-- | Deferred stable placement building @valueIndices@ from per-row codes.
visFromCodes ::
    (Int -> Int) ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    Int ->
    VU.Vector Int
visFromCodes codeAt codeToGroup offs n nGroups
    | n <= 0 || nGroups <= 0 = VU.empty
    | not (shouldParallelize parThreshold n) =
        visFromCodesSeq codeAt codeToGroup offs n nGroups
    | otherwise =
        let buckets =
                parChunksWith
                    rwhnfUnit
                    (directRowChunks n)
                    (bucketChunkByGroup codeAt codeToGroup nGroups)
            !caps = capabilities
            !bounds = groupBounds offs nGroups caps
         in concatUnboxed $
                parBoundsWith rwhnfUnit caps bounds (gatherGroupRange offs buckets)
{-# NOINLINE visFromCodes #-}

visFromCodesSeq ::
    (Int -> Int) ->
    VU.Vector Int ->
    VU.Vector Int ->
    Int ->
    Int ->
    VU.Vector Int
visFromCodesSeq codeAt codeToGroup offs n nGroups = VU.create $ do
    cursor <- VUM.unsafeNew nGroups
    VU.unsafeCopy cursor (VU.unsafeSlice 0 nGroups offs)
    visM <- VUM.unsafeNew n
    let place !i
            | i >= n = pure ()
            | otherwise = do
                let !g = VU.unsafeIndex codeToGroup (codeAt i)
                p <- VUM.unsafeRead cursor g
                VUM.unsafeWrite visM p i
                VUM.unsafeWrite cursor g (p + 1)
                place (i + 1)
    place 0
    pure visM

bucketChunkByGroup ::
    (Int -> Int) -> VU.Vector Int -> Int -> Int -> Int -> GroupBucket
bucketChunkByGroup codeAt codeToGroup nGroups !lo !hi = runST $ do
    hist <- VUM.replicate nGroups (0 :: Int)
    let count !i
            | i >= hi = pure ()
            | otherwise = do
                VUM.unsafeModify hist (+ 1) (VU.unsafeIndex codeToGroup (codeAt i))
                count (i + 1)
    count lo
    gOffs <- VUM.unsafeNew (nGroups + 1)
    let prefix !g !acc
            | g >= nGroups = VUM.unsafeWrite gOffs nGroups acc
            | otherwise = do
                VUM.unsafeWrite gOffs g acc
                c <- VUM.unsafeRead hist g
                VUM.unsafeWrite hist g acc
                prefix (g + 1) (acc + c)
    prefix 0 0
    rowsM <- VUM.unsafeNew (hi - lo)
    let scatter !i
            | i >= hi = pure ()
            | otherwise = do
                let !g = VU.unsafeIndex codeToGroup (codeAt i)
                pos <- VUM.unsafeRead hist g
                VUM.unsafeWrite hist g (pos + 1)
                VUM.unsafeWrite rowsM pos i
                scatter (i + 1)
    scatter lo
    GroupBucket <$> VU.unsafeFreeze gOffs <*> VU.unsafeFreeze rowsM

gatherGroupRange ::
    VU.Vector Int -> [GroupBucket] -> Int -> Int -> VU.Vector Int
gatherGroupRange offs buckets !gs !ge =
    let !visLen = VU.unsafeIndex offs ge - VU.unsafeIndex offs gs
     in if visLen <= 0
            then VU.empty
            else VU.create $ do
                dst <- VUM.unsafeNew visLen
                let copyChunks !g !o [] = pure o
                    copyChunks !g !o (GroupBucket gOffs rowsV : rest) = do
                        let !s = VU.unsafeIndex gOffs g
                            !len = VU.unsafeIndex gOffs (g + 1) - s
                        when (len > 0) $
                            VU.unsafeCopy
                                (VUM.unsafeSlice o len dst)
                                (VU.unsafeSlice s len rowsV)
                        copyChunks g (o + len) rest
                    copyGrp !g !off
                        | g >= ge = pure ()
                        | otherwise = copyChunks g off buckets >>= copyGrp (g + 1)
                copyGrp gs 0
                pure dst

-- | Fold a value-mix over an unboxed column into the running hash vector.
hashUnboxed ::
    (VU.Unbox a) =>
    VUM.MVector s Int ->
    Maybe Bitmap ->
    (Int -> a -> Int) ->
    VU.Vector a ->
    ST s ()
hashUnboxed mh ubm mix v = case ubm of
    Nothing ->
        VU.imapM_
            ( \i x -> do
                !h <- VUM.unsafeRead mh i
                VUM.unsafeWrite mh i (mix h x)
            )
            v
    Just bm ->
        VU.imapM_
            ( \i x -> do
                !h <- VUM.unsafeRead mh i
                VUM.unsafeWrite
                    mh
                    i
                    (if bitmapTestBit bm i then mix h x else mixInt h nullSalt)
            )
            v
{-# INLINE hashUnboxed #-}

-- | Hash a packed-text column over its raw UTF-8 byte slices.
hashPacked ::
    VUM.MVector s Int -> Maybe Bitmap -> PackedTextData -> ST s ()
hashPacked mh bm p = case ptSel p of
    Just sel | ptCanonicalSel p -> goCodes sel 0
    _ -> go 0
  where
    !n = packedLength p
    go !i
        | i >= n = pure ()
        | otherwise = do
            !h <- VUM.unsafeRead mh i
            let h' = case bm of
                    Just bm' | not (bitmapTestBit bm' i) -> mixInt h nullSalt
                    _ -> let (arr, o, l) = packedSlice p i in mixBytes h arr o l
            VUM.unsafeWrite mh i h'
            go (i + 1)
    goCodes !sel !i
        | i >= n = pure ()
        | otherwise = do
            !h <- VUM.unsafeRead mh i
            let h' = case bm of
                    Just bm' | not (bitmapTestBit bm' i) -> mixInt h nullSalt
                    _ -> mixInt h (selAt sel i)
            VUM.unsafeWrite mh i h'
            goCodes sel (i + 1)
{-# INLINE hashPacked #-}

-- Inline accessors to avoid depending on Operations.Core

columnNames :: DataFrame -> [T.Text]
columnNames = M.keys . columnIndices

nRows :: DataFrame -> Int
nRows = fst . dataframeDimensions

-- | Build the rowToGroup lookup vector from valueIndices and offsets.
buildRowToGroup :: Int -> VU.Vector Int -> VU.Vector Int -> VU.Vector Int
buildRowToGroup n vis os = runST $ do
    rtg <- VUM.new n
    let nGroups = VU.length os - 1
    forM_ [0 .. nGroups - 1] $ \k ->
        let s = VU.unsafeIndex os k
            e = VU.unsafeIndex os (k + 1)
         in forM_ [s .. e - 1] $ \i ->
                VUM.unsafeWrite rtg (VU.unsafeIndex vis i) k
    VU.unsafeFreeze rtg
{-# NOINLINE buildRowToGroup #-}

changingPoints :: VU.Vector (Int, Int) -> VU.Vector Int
changingPoints vs =
    VU.reverse
        (VU.fromList (VU.length vs : fst (VU.ifoldl' findChangePoints initialState vs)))
  where
    initialState = ([0], snd (VU.head vs))
    findChangePoints (!offs, !currentVal) index (_, !newVal)
        | currentVal == newVal = (offs, currentVal)
        | otherwise = (index : offs, newVal)
