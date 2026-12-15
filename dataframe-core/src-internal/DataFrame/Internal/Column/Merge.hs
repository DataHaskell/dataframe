{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Concatenation of per-chunk 'Column's, merging text at the byte level.
module DataFrame.Internal.Column.Merge (
    TextChunk (..),
    concatColumns,
    mergeTextChunks,
    packedFromTextChunk,
    concatValidity,
    tcRows,
) where

import qualified Data.Text.Array as A
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad (foldM_)
import Control.Monad.ST (runST)
import Data.Int (Int32)
import Data.Type.Equality (testEquality, (:~:) (Refl))
import DataFrame.Internal.Column.Base (
    Column (..),
    Columnable,
    materializeMerged,
    materializePacked,
 )
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    Validity (Validity),
    concatValidity,
 )
import DataFrame.Internal.Column.Properties (
    isMergedColumn,
    isPackedText,
 )
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (..),
    PackedSel (..),
    PackedTextData (..),
    mkOffsets,
    mkPackedContiguous,
    offAt,
    offCount,
    packedLength,
    packedRowOffsets,
    packedSlice,
 )
import Type.Reflection (typeRep)

-- | A frozen text-builder chunk: UTF-8 bytes, row offsets and validity.
data TextChunk = TextChunk
    { tcBytes :: !A.Array
    , tcUsed :: !Int
    , tcOffsets :: !(VU.Vector Int)
    , tcBitmap :: !(Maybe Bitmap)
    }

tcRows :: TextChunk -> Int
tcRows c = VU.length (tcOffsets c) - 1

-- | Freeze a builder chunk directly into a packed-text column.
packedFromTextChunk :: TextChunk -> Column
packedFromTextChunk (TextChunk arr _used offs bm) =
    PackedText bm (mkPackedContiguous arr offs)

-- | Merge text chunks into one packed-text 'Column' with one copy per chunk.
mergeTextChunks :: [TextChunk] -> Column
mergeTextChunks [] = error "DataFrame.Internal.ColumnMerge.mergeTextChunks: empty list"
mergeTextChunks [c] = packedFromTextChunk c
mergeTextChunks cs = runST $ do
    let totalBytes = sum (map tcUsed cs)
        totalRows = sum (map tcRows cs)
    arr <- A.new (max 1 totalBytes)
    offs <- VUM.unsafeNew (totalRows + 1)
    VUM.unsafeWrite offs 0 0
    let splice !byteBase !rowBase c = do
            let !n = tcRows c
                co = tcOffsets c
                writeOffs !i
                    | i > n = pure ()
                    | otherwise = do
                        VUM.unsafeWrite offs (rowBase + i) (byteBase + VU.unsafeIndex co i)
                        writeOffs (i + 1)
            A.copyI (tcUsed c) arr byteBase (tcBytes c) 0
            writeOffs 1
            pure (byteBase + tcUsed c, rowBase + n)
    foldM_ (\(b, r) c -> splice b r c) (0, 0) cs
    farr <- A.unsafeFreeze arr
    foffs <- VU.unsafeFreeze offs
    let !bm = concatValidity [Validity (tcBitmap c) (tcRows c) | c <- cs]
    pure (PackedText bm (mkPackedContiguous farr foffs))

-- | Merge per-chunk columns into one column.
concatColumns :: [Column] -> Column
concatColumns [] = error "DataFrame.Internal.Column.Builder.concatColumns: empty list"
concatColumns [c] = c
-- Keep dictionary encoding when the combined dictionary stays compact.
concatColumns cols
    | Just dChunks <- mapM dictChunk cols
    , let !totalRows = sum [VU.length s | (_, _, s) <- dChunks]
          !totalDictEntries = sum [max 0 (offCount o - 1) | (_, o, _) <- dChunks]
    , totalDictEntries <= fromIntegral (maxBound :: Int32)
    , totalDictEntries * 2 <= totalRows =
        mergeDictChunks totalRows totalDictEntries dChunks
-- Normalize contiguous and selected PackedText chunks as bytes.
concatColumns cols
    | Just chunks <- mapM packedChunk cols = mergeTextChunks chunks
concatColumns cols@(c0 : _)
    | any isMergedColumn cols = concatColumns (map materializeMerged cols)
    | any isPackedText cols = concatColumns (map materializePacked cols)
concatColumns cols@(c0 : _) = case c0 of
    PackedText _ _ -> concatColumns (map materializePacked cols)
    MergedColumn _ _ -> concatColumns (map materializeMerged cols)
    UnboxedColumn _ (_ :: VU.Vector a) ->
        let parts = map (unboxedPart @a) cols
            !merged = VU.concat (map snd parts)
            !bm = concatValidity [Validity mb (VU.length v) | (mb, v) <- parts]
         in UnboxedColumn bm merged
    BoxedColumn _ (_ :: VB.Vector a) ->
        let parts = map (boxedPart @a) cols
            !merged = VB.concat (map snd parts)
            !bm = concatValidity [Validity mb (VB.length v) | (mb, v) <- parts]
         in BoxedColumn bm merged

unboxedPart ::
    forall a. (Columnable a, VU.Unbox a) => Column -> (Maybe Bitmap, VU.Vector a)
unboxedPart (UnboxedColumn mb (v :: VU.Vector b)) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> (mb, v)
        Nothing -> mergeMismatch
unboxedPart _ = mergeMismatch

boxedPart ::
    forall a. (Columnable a) => Column -> (Maybe Bitmap, VB.Vector a)
boxedPart (BoxedColumn mb (v :: VB.Vector b)) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> (mb, v)
        Nothing -> mergeMismatch
boxedPart _ = mergeMismatch

mergeMismatch :: a
mergeMismatch =
    error
        "DataFrame.Internal.Column.Builder.concatColumns: chunk column types differ"

-- | Extract a non-null dictionary-backed 'PackedText' chunk.
dictChunk :: Column -> Maybe (A.Array, PackedOffsets, VU.Vector Int32)
dictChunk (PackedText Nothing (PackedTextData arr offs (Just (Sel32 s)) _)) =
    Just (arr, offs, s)
dictChunk _ = Nothing

-- | Concatenate chunk dictionaries and shift their indices.
mergeDictChunks ::
    Int -> Int -> [(A.Array, PackedOffsets, VU.Vector Int32)] -> Column
mergeDictChunks !totalRows !totalDictEntries chunks = runST $ do
    let !totalDictBytes =
            sum [offAt o (max 0 (offCount o - 1)) | (_, o, _) <- chunks]
    dArr <- A.new (max 1 totalDictBytes)
    dOffs <- VUM.unsafeNew (totalDictEntries + 1)
    VUM.unsafeWrite dOffs 0 0
    mSel <- VUM.unsafeNew totalRows
    let splice !bBase !dBase !rBase (arr, offs, s) = do
            let !dEntries = max 0 (offCount offs - 1)
                !dUsed = offAt offs dEntries
                !nRows = VU.length s
                !dBase32 = fromIntegral dBase :: Int32
                writeDictOffs !i
                    | i > dEntries = pure ()
                    | otherwise = do
                        VUM.unsafeWrite dOffs (dBase + i) (bBase + offAt offs i)
                        writeDictOffs (i + 1)
                writeSel !i
                    | i >= nRows = pure ()
                    | otherwise = do
                        let !v = VU.unsafeIndex s i
                        VUM.unsafeWrite mSel (rBase + i) (if v < 0 then -1 else v + dBase32)
                        writeSel (i + 1)
            whenCopy dUsed arr dArr bBase
            writeDictOffs 1
            writeSel 0
            pure (bBase + dUsed, dBase + dEntries, rBase + nRows)
        whenCopy !len src dst !dstOff
            | len <= 0 = pure ()
            | otherwise = A.copyI len dst dstOff src 0
    foldM_ (\(b, d, r) c -> splice b d r c) (0, 0, 0) chunks
    fDictArr <- A.unsafeFreeze dArr
    fDictOffs <- VU.unsafeFreeze dOffs
    fSel <- VU.unsafeFreeze mSel
    pure
        ( PackedText
            Nothing
            (PackedTextData fDictArr (mkOffsets fDictOffs) (Just (Sel32 fSel)) False)
        )

-- | View any 'PackedText' column (contiguous or selected) as a 'TextChunk'.
packedChunk :: Column -> Maybe TextChunk
packedChunk (PackedText bm p) = case packedRowOffsets p of
    Just (arr, offs) ->
        let n = offCount offs - 1
            offsV = case offs of
                Offs64 v -> v
                Offs32 v -> VU.map fromIntegral v
         in Just (TextChunk arr (offAt offs n) offsV bm)
    Nothing -> Just (expandSelectedPacked bm p)
packedChunk _ = Nothing

-- | Expand a selected 'PackedTextData' into a contiguous 'TextChunk' in ST.
expandSelectedPacked :: Maybe Bitmap -> PackedTextData -> TextChunk
expandSelectedPacked bm p = runST $ do
    let !n = packedLength p
        sumBytes !i !tot
            | i >= n = tot
            | otherwise =
                let (_, _, !l) = packedSlice p i
                 in sumBytes (i + 1) (tot + l)
        !totalBytes = sumBytes 0 0
    arr <- A.new (max 1 totalBytes)
    offs <- VUM.unsafeNew (n + 1)
    VUM.unsafeWrite offs 0 0
    let fill !pos !i
            | i >= n = pure ()
            | otherwise = do
                let (src, !o, !l) = packedSlice p i
                    !endP = pos + l
                Control.Monad.when (l > 0) $ A.copyI l arr pos src o
                VUM.unsafeWrite offs (i + 1) endP
                fill endP (i + 1)
    fill 0 0
    fArr <- A.unsafeFreeze arr
    fOffs <- VU.unsafeFreeze offs
    pure (TextChunk fArr totalBytes fOffs bm)
