{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}

-- | Packed-text payload and byte-slice primitives over one shared buffer.
module DataFrame.Internal.Data.PackedText (
    PackedTextData (..),
    PackedOffsets (..),
    PackedSel (..),
    offAt,
    offCount,
    selAt,
    selLength,
    mkPackedContiguous,
    mkPackedContiguous32,
    mkOffsets,
    mkSel,
    packedGather,
    packedGatherSeq,
    packedTake,
    packedRowOffsets,
    packedLength,
    packedSlice,
    packedIndexText,
    sliceEqBytes,
    sliceCmpBytes,
) where

import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad.ST (ST)
import Data.Array.Byte (ByteArray (..))
import Data.Int (Int32)
import Data.Text.Internal (Text (Text))
import DataFrame.Internal.Control.Parallel (
    parGenerateUnboxedST,
    parThreshold,
 )
import DataFrame.Internal.Data.PackedText.Utf8 (
    isValidUtf8Slice,
    lenientDecodeSlice,
 )
import GHC.Exts (Int (I#), compareByteArrays#, isTrue#, (<#), (==#), (>#))

-- | Row byte-offsets, 'Int32' when every value fits and 'Int' otherwise.
data PackedOffsets
    = Offs32 {-# UNPACK #-} !(VU.Vector Int32)
    | Offs64 {-# UNPACK #-} !(VU.Vector Int)

-- | Offset at index @i@, widened to 'Int'.
offAt :: PackedOffsets -> Int -> Int
offAt (Offs32 v) i = fromIntegral (VU.unsafeIndex v i)
offAt (Offs64 v) i = VU.unsafeIndex v i
{-# INLINE offAt #-}

-- | Number of offset entries (row count + 1).
offCount :: PackedOffsets -> Int
offCount (Offs32 v) = VU.length v
offCount (Offs64 v) = VU.length v
{-# INLINE offCount #-}

-- | A selection layer mapping logical rows to base rows; @-1@ marks null.
data PackedSel
    = Sel32 {-# UNPACK #-} !(VU.Vector Int32)
    | Sel64 {-# UNPACK #-} !(VU.Vector Int)

-- | Base row for logical row @i@ (may be @-1@).
selAt :: PackedSel -> Int -> Int
selAt (Sel32 v) i = fromIntegral (VU.unsafeIndex v i)
selAt (Sel64 v) i = VU.unsafeIndex v i
{-# INLINE selAt #-}

selLength :: PackedSel -> Int
selLength (Sel32 v) = VU.length v
selLength (Sel64 v) = VU.length v
{-# INLINE selLength #-}

-- | A shared UTF-8 byte buffer plus @n+1@ row offsets and optional selection.
data PackedTextData = PackedTextData
    { ptBytes :: {-# UNPACK #-} !A.Array
    , ptOffsets :: !PackedOffsets
    , ptSel :: !(Maybe PackedSel)
    , ptCanonicalSel :: !Bool
    }

int32Max :: Int
int32Max = fromIntegral (maxBound :: Int32)

-- | Narrow an 'Int' offset vector when the final offset (total bytes) fits.
mkOffsets :: VU.Vector Int -> PackedOffsets
mkOffsets offs
    | not (VU.null offs) && VU.last offs <= int32Max =
        Offs32 (VU.map fromIntegral offs)
    | otherwise = Offs64 offs
{-# INLINE mkOffsets #-}

-- | Narrow an 'Int' base-row vector to 'Int32' when the row count fits.
mkSel :: Int -> VU.Vector Int -> PackedSel
mkSel base rows
    | base <= int32Max = Sel32 (VU.map fromIntegral rows)
    | otherwise = Sel64 rows
{-# INLINE mkSel #-}

-- | Build a contiguous packed payload (no selection): the freeze-path shape.
mkPackedContiguous :: A.Array -> VU.Vector Int -> PackedTextData
mkPackedContiguous arr offs = PackedTextData arr (mkOffsets offs) Nothing False
{-# INLINE mkPackedContiguous #-}

-- | 'mkPackedContiguous' from offsets already produced at 'Int32' width.
mkPackedContiguous32 :: A.Array -> VU.Vector Int32 -> PackedTextData
mkPackedContiguous32 arr offs = PackedTextData arr (Offs32 offs) Nothing False
{-# INLINE mkPackedContiguous32 #-}

-- | Reindex a packed payload by a selection vector, sharing the byte buffer.
packedGather :: VU.Vector Int -> PackedTextData -> PackedTextData
packedGather indices (PackedTextData arr offs msel canon) =
    let !base = offCount offs - 1
        canon' = case msel of
            Nothing -> False
            Just _ -> canon
        -- Only the selector is rebuilt; bytes and offsets stay shared.
        sel' = case msel of
            Nothing
                | base <= int32Max -> Sel32 (gatherBaseTo32 indices base)
                | otherwise -> Sel64 (gatherBaseTo64 indices base)
            Just (Sel32 s)
                | base <= int32Max ->
                    Sel32
                        ( if canon
                            then gatherSel32Canon indices s
                            else gatherSel32To32 indices s base
                        )
                | otherwise -> Sel64 (gatherSel32To64 indices s base)
            Just (Sel64 s)
                | base <= int32Max -> Sel32 (gatherSel64To32 indices s base)
                | otherwise -> Sel64 (gatherSel64To64 indices s base)
     in PackedTextData arr offs (Just sel') canon'

-- Monomorphic 'packedGather' selector kernels; out-of-range picks give -1.

gatherBaseTo32 :: VU.Vector Int -> Int -> VU.Vector Int32
gatherBaseTo32 indices !base =
    parGenerateUnboxedST parThreshold (VU.length indices) $
        fillBase32Slice indices base
{-# NOINLINE gatherBaseTo32 #-}

fillBase32Slice ::
    VU.Vector Int -> Int -> VUM.MVector s Int32 -> Int -> Int -> ST s ()
fillBase32Slice indices !base mv !lo !hi =
    let !len = hi - lo
        !len4 = len - 3
        pick !r = if r >= 0 && r < base then fromIntegral r else -1
        go4 !j
            | j < len4 = do
                let !k = lo + j
                    !x0 = pick (VU.unsafeIndex indices k)
                    !x1 = pick (VU.unsafeIndex indices (k + 1))
                    !x2 = pick (VU.unsafeIndex indices (k + 2))
                    !x3 = pick (VU.unsafeIndex indices (k + 3))
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (pick (VU.unsafeIndex indices (lo + j)))
                go1 (j + 1)
     in go4 0
{-# INLINE fillBase32Slice #-}

gatherSel32Canon :: VU.Vector Int -> VU.Vector Int32 -> VU.Vector Int32
gatherSel32Canon indices s =
    parGenerateUnboxedST parThreshold (VU.length indices) $
        fillSel32CanonSlice indices s
{-# NOINLINE gatherSel32Canon #-}

fillSel32CanonSlice ::
    VU.Vector Int ->
    VU.Vector Int32 ->
    VUM.MVector s Int32 ->
    Int ->
    Int ->
    ST s ()
fillSel32CanonSlice indices s mv !lo !hi =
    let !sn = VU.length s
        !len = hi - lo
        !len4 = len - 3
        pick !j = if j >= 0 && j < sn then VU.unsafeIndex s j else -1
        go4 !j
            | j < len4 = do
                let !k = lo + j
                    !i0 = VU.unsafeIndex indices k
                    !i1 = VU.unsafeIndex indices (k + 1)
                    !i2 = VU.unsafeIndex indices (k + 2)
                    !i3 = VU.unsafeIndex indices (k + 3)
                    !x0 = pick i0
                    !x1 = pick i1
                    !x2 = pick i2
                    !x3 = pick i3
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (pick (VU.unsafeIndex indices (lo + j)))
                go1 (j + 1)
     in go4 0
{-# INLINE fillSel32CanonSlice #-}

gatherBaseTo64 :: VU.Vector Int -> Int -> VU.Vector Int
gatherBaseTo64 indices !base =
    parGenSelInline (VU.length indices) $ \i ->
        let !r = VU.unsafeIndex indices i
         in if r >= 0 && r < base then r else -1
{-# NOINLINE gatherBaseTo64 #-}

gatherSel32To32 :: VU.Vector Int -> VU.Vector Int32 -> Int -> VU.Vector Int32
gatherSel32To32 indices s !base =
    let !sn = VU.length s
     in parGenSelInline (VU.length indices) $ \i ->
            let !j = VU.unsafeIndex indices i
             in if j >= 0 && j < sn
                    then
                        let !r = fromIntegral (VU.unsafeIndex s j) :: Int
                         in if r >= 0 && r < base then fromIntegral r else -1
                    else -1
{-# NOINLINE gatherSel32To32 #-}

gatherSel32To64 :: VU.Vector Int -> VU.Vector Int32 -> Int -> VU.Vector Int
gatherSel32To64 indices s !base =
    let !sn = VU.length s
     in parGenSelInline (VU.length indices) $ \i ->
            let !j = VU.unsafeIndex indices i
             in if j >= 0 && j < sn
                    then
                        let !r = fromIntegral (VU.unsafeIndex s j) :: Int
                         in if r >= 0 && r < base then r else -1
                    else -1
{-# NOINLINE gatherSel32To64 #-}

gatherSel64To32 :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int32
gatherSel64To32 indices s !base =
    let !sn = VU.length s
     in parGenSelInline (VU.length indices) $ \i ->
            let !j = VU.unsafeIndex indices i
             in if j >= 0 && j < sn
                    then
                        let !r = VU.unsafeIndex s j
                         in if r >= 0 && r < base then fromIntegral r else -1
                    else -1
{-# NOINLINE gatherSel64To32 #-}

gatherSel64To64 :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int
gatherSel64To64 indices s !base =
    let !sn = VU.length s
     in parGenSelInline (VU.length indices) $ \i ->
            let !j = VU.unsafeIndex indices i
             in if j >= 0 && j < sn
                    then
                        let !r = VU.unsafeIndex s j
                         in if r >= 0 && r < base then r else -1
                    else -1
{-# NOINLINE gatherSel64To64 #-}

-- | Single-allocation sequential gather for column-parallel multi-gathers.
packedGatherSeq :: VU.Vector Int -> PackedTextData -> PackedTextData
packedGatherSeq indices (PackedTextData arr offs msel canon) =
    let !base = offCount offs - 1
        canon' = case msel of
            Nothing -> False
            Just _ -> canon
        sel' = case msel of
            Nothing
                | base <= int32Max -> Sel32 (seqGatherBase32 indices base)
                | otherwise -> Sel64 (seqGatherBase64 indices base)
            Just (Sel32 s)
                | base <= int32Max ->
                    Sel32
                        ( if canon
                            then seqGatherSel32Canon indices s
                            else seqGatherSel32To32 indices s base
                        )
                | otherwise -> Sel64 (seqGatherSel32To64 indices s base)
            Just (Sel64 s)
                | base <= int32Max -> Sel32 (seqGatherSel64To32 indices s base)
                | otherwise -> Sel64 (seqGatherSel64To64 indices s base)
     in PackedTextData arr offs (Just sel') canon'

seqGatherBase32 :: VU.Vector Int -> Int -> VU.Vector Int32
seqGatherBase32 indices !base = VU.create $ do
    let !n = VU.length indices
    mv <- VUM.unsafeNew n
    fillBase32Slice indices base mv 0 n
    pure mv
{-# NOINLINE seqGatherBase32 #-}

seqGatherBase64 :: VU.Vector Int -> Int -> VU.Vector Int
seqGatherBase64 indices !base = VU.create $ do
    let !n = VU.length indices
    mv <- VUM.unsafeNew n
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !r = VU.unsafeIndex indices i
                VUM.unsafeWrite mv i (if r >= 0 && r < base then r else -1)
                go (i + 1)
    go 0
    pure mv
{-# NOINLINE seqGatherBase64 #-}

seqGatherSel32Canon :: VU.Vector Int -> VU.Vector Int32 -> VU.Vector Int32
seqGatherSel32Canon indices s = VU.create $ do
    let !n = VU.length indices
    mv <- VUM.unsafeNew n
    fillSel32CanonSlice indices s mv 0 n
    pure mv
{-# NOINLINE seqGatherSel32Canon #-}

seqGatherSel32To32 ::
    VU.Vector Int -> VU.Vector Int32 -> Int -> VU.Vector Int32
seqGatherSel32To32 indices s !base = VU.create $ do
    let !n = VU.length indices
        !sn = VU.length s
    mv <- VUM.unsafeNew n
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !j = VU.unsafeIndex indices i
                    !out =
                        if j >= 0 && j < sn
                            then
                                let !r = fromIntegral (VU.unsafeIndex s j) :: Int
                                 in if r >= 0 && r < base then fromIntegral r else -1
                            else -1
                VUM.unsafeWrite mv i out
                go (i + 1)
    go 0
    pure mv
{-# NOINLINE seqGatherSel32To32 #-}

seqGatherSel32To64 :: VU.Vector Int -> VU.Vector Int32 -> Int -> VU.Vector Int
seqGatherSel32To64 indices s !base = VU.create $ do
    let !n = VU.length indices
        !sn = VU.length s
    mv <- VUM.unsafeNew n
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !j = VU.unsafeIndex indices i
                    !out =
                        if j >= 0 && j < sn
                            then
                                let !r = fromIntegral (VU.unsafeIndex s j) :: Int
                                 in if r >= 0 && r < base then r else -1
                            else -1
                VUM.unsafeWrite mv i out
                go (i + 1)
    go 0
    pure mv
{-# NOINLINE seqGatherSel32To64 #-}

seqGatherSel64To32 :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int32
seqGatherSel64To32 indices s !base = VU.create $ do
    let !n = VU.length indices
        !sn = VU.length s
    mv <- VUM.unsafeNew n
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !j = VU.unsafeIndex indices i
                    !out =
                        if j >= 0 && j < sn
                            then
                                let !r = VU.unsafeIndex s j
                                 in if r >= 0 && r < base then fromIntegral r else -1
                            else -1
                VUM.unsafeWrite mv i out
                go (i + 1)
    go 0
    pure mv
{-# NOINLINE seqGatherSel64To32 #-}

seqGatherSel64To64 :: VU.Vector Int -> VU.Vector Int -> Int -> VU.Vector Int
seqGatherSel64To64 indices s !base = VU.create $ do
    let !n = VU.length indices
        !sn = VU.length s
    mv <- VUM.unsafeNew n
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !j = VU.unsafeIndex indices i
                    !out =
                        if j >= 0 && j < sn
                            then
                                let !r = VU.unsafeIndex s j
                                 in if r >= 0 && r < base then r else -1
                            else -1
                VUM.unsafeWrite mv i out
                go (i + 1)
    go 0
    pure mv
{-# NOINLINE seqGatherSel64To64 #-}

-- elector generate over 'parallelChunks_', one chunk per capability.

-- | 'parGenSel' with an INLINE body so each kernel inlines its pick function.
parGenSelInline :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenSelInline n f = parGenerateUnboxedST parThreshold n (fillSelSlice f)
{-# INLINE parGenSelInline #-}

parGenSel :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenSel n f = parGenerateUnboxedST parThreshold n (fillSelSlice f)
{-# NOINLINE parGenSel #-}

fillSelSlice ::
    (VU.Unbox c) => (Int -> c) -> VUM.MVector s c -> Int -> Int -> ST s ()
fillSelSlice f mv !lo !hi =
    let !len = hi - lo
        fill !j
            | j >= len = pure ()
            | otherwise = VUM.unsafeWrite mv j (f (lo + j)) >> fill (j + 1)
     in fill 0
{-# INLINE fillSelSlice #-}

-- | Take the first @k@ logical rows, sharing the byte buffer, in O(k).
packedTake :: Int -> PackedTextData -> PackedTextData
packedTake k (PackedTextData arr offs msel canon) =
    let !base = offCount offs - 1
        !k' = max 0 k
        (sel', canon') = case msel of
            Just (Sel32 s) -> (Sel32 (VU.take k' s), canon)
            Just (Sel64 s) -> (Sel64 (VU.take k' s), canon)
            Nothing -> (mkSel base (VU.enumFromN 0 (min k' base)), False)
     in PackedTextData arr offs (Just sel') canon'
{-# INLINE packedTake #-}

-- | Map a logical row index to its base row, honoring any selection layer.
baseRow :: PackedTextData -> Int -> Int
baseRow (PackedTextData _ _ Nothing _) i = i
baseRow (PackedTextData _ _ (Just sel) _) i = selAt sel i
{-# INLINE baseRow #-}

-- | Row count: @length sel@ when selected, else @length offsets - 1@.
packedLength :: PackedTextData -> Int
packedLength (PackedTextData _ offs Nothing _) = offCount offs - 1
packedLength (PackedTextData _ _ (Just sel) _) = selLength sel
{-# INLINE packedLength #-}

-- | Raw byte slice for logical row @i@: @(buffer, offset, length)@.
packedSlice :: PackedTextData -> Int -> (A.Array, Int, Int)
packedSlice p@(PackedTextData arr offs _ _) i =
    let !r = baseRow p i
     in if r < 0
            then (arr, 0, 0)
            else
                let o = offAt offs r in (arr, o, offAt offs (r + 1) - o)
{-# INLINE packedSlice #-}

-- | The shared buffer and contiguous offsets when the payload is unselected.
packedRowOffsets :: PackedTextData -> Maybe (A.Array, PackedOffsets)
packedRowOffsets (PackedTextData arr offs Nothing _) = Just (arr, offs)
packedRowOffsets _ = Nothing
{-# INLINE packedRowOffsets #-}

-- | On-demand single 'Data.Text.Text' for row @i@, similar to freeze.
packedIndexText :: PackedTextData -> Int -> T.Text
packedIndexText p i =
    let (arr, o, l) = packedSlice p i
     in decodeField arr o l
{-# INLINE packedIndexText #-}

-- Decode one field exactly as the boxed freeze path does per row.
decodeField :: A.Array -> Int -> Int -> T.Text
decodeField arr o l
    | l == 0 = T.empty
    | isValidUtf8Slice arr o l = Text arr o l
    | otherwise = lenientDecodeSlice arr o l
{-# INLINE decodeField #-}

-- | Byte-wise equality of two slices, agreeing with 'Text' equality.
sliceEqBytes :: A.Array -> Int -> Int -> A.Array -> Int -> Int -> Bool
sliceEqBytes (ByteArray a#) (I# ao#) al (ByteArray b#) (I# bo#) bl
    | al /= bl = False
    | al <= 0 = True
    | otherwise =
        let !(I# n#) = al
         in isTrue# (compareByteArrays# a# ao# b# bo# n# ==# 0#)
{-# INLINE sliceEqBytes #-}

-- | Unsigned byte-lexicographic comparison of two slices (memcmp semantics).
sliceCmpBytes :: A.Array -> Int -> Int -> A.Array -> Int -> Int -> Ordering
sliceCmpBytes (ByteArray a#) (I# ao#) al (ByteArray b#) (I# bo#) bl
    | m <= 0 = compare al bl
    | otherwise =
        let !(I# m#) = m
            c# = compareByteArrays# a# ao# b# bo# m#
         in if isTrue# (c# <# 0#)
                then LT
                else
                    if isTrue# (c# ># 0#)
                        then GT
                        else compare al bl
  where
    !m = min al bl
{-# INLINE sliceCmpBytes #-}
