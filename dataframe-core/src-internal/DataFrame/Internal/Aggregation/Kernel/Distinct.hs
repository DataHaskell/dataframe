{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Internal.Aggregation.Kernel.Distinct (
    distinctSupported,
    countDistinctColumn,
    countDistinctGroups,
    countDistinctGroupsWith,
) where

import Control.Monad (forM_, unless, void, when)
import Control.Monad.ST (ST, runST)
import Data.Bits (
    countLeadingZeros,
    finiteBitSize,
    popCount,
    unsafeShiftL,
    unsafeShiftR,
    xor,
    (.&.),
    (.|.),
 )
import Data.Char (ord)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.STRef (modifySTRef', newSTRef, readSTRef, writeSTRef)
import qualified Data.Text.Array as A
import Data.Text.Internal (Text (Text))
import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Unboxed as VU
import Data.Vector.Unboxed.Base (
    Vector (V_Int, V_Int64, V_Word64),
 )
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Float (castDoubleToWord64)
import Type.Reflection (typeRep)

import DataFrame.Internal.Algorithms.Hash (fnvOffset, mixBytes)
import DataFrame.Internal.Column (Column (..))
import DataFrame.Internal.Control.Parallel (
    capabilities,
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parThreshold,
    rwhnfUnit,
    shouldParallelize,
 )
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (..),
    PackedTextData (..),
    offCount,
    packedLength,
    packedRowOffsets,
    packedSlice,
    selAt,
    selLength,
 )
import DataFrame.Internal.Grouping.Direct (rangeOf)

-- | How a column's rows become set keys.
data Keys
    = -- | One 64-bit word per row; equal words iff equal values.
      WordKeys !(VU.Vector Int)
    | -- | Canonical dictionary codes in @[0, card)@.
      CodeKeys !Int !Int !(Int -> Int)
    | -- | A UTF-8 byte slice per row.
      ByteKeys !Int !TextRows

-- | Where a text row's bytes live, with kernel instances for each layout.
data TextRows
    = Contig32 !A.Array !(VU.Vector Int32)
    | Contig64 !A.Array !(VU.Vector Int)
    | AnyRows (Int -> (A.Array, Int, Int))

-- | Whether 'countDistinctColumn' / 'countDistinctGroups' accept this column.
distinctSupported :: Column -> Bool
distinctSupported c = case columnKeys c of
    Just _ -> True
    Nothing -> False

columnKeys :: Column -> Maybe Keys
columnKeys col = case col of
    UnboxedColumn Nothing (v :: VU.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> Just (WordKeys v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) ->
            Just (WordKeys (int64Words v))
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) ->
            Just (WordKeys (word64Words v))
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) -> widen v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
            Just (WordKeys (VU.map doubleWord v))
        | Just Refl <- testEquality (typeRep @a) (typeRep @Char) ->
            Just (WordKeys (VU.map ord v))
        | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) ->
            Just (WordKeys (VU.map fromEnum v))
    BoxedColumn Nothing (v :: V.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Text) ->
            Just
                ( ByteKeys
                    (V.length v)
                    (AnyRows (\i -> case V.unsafeIndex v i of Text arr o l -> (arr, o, l)))
                )
    PackedText Nothing p
        | Just sel <- ptSel p
        , ptCanonicalSel p ->
            Just (CodeKeys (selLength sel) (offCount (ptOffsets p) - 1) (selAt sel))
        | otherwise ->
            Just (ByteKeys (packedLength p) (packedRows p))
    _ -> Nothing
  where
    widen :: (Integral b, VU.Unbox b) => VU.Vector b -> Maybe Keys
    widen = Just . WordKeys . VU.map fromIntegral

packedRows :: PackedTextData -> TextRows
packedRows p = case packedRowOffsets p of
    Just (arr, Offs32 offs) -> Contig32 arr offs
    Just (arr, Offs64 offs) -> Contig64 arr offs
    Nothing -> AnyRows (packedSlice p)

-- | Reinterpret 64-bit words as 'Int' without copying (same width and layout).
int64Words :: VU.Vector Int64 -> VU.Vector Int
int64Words v@(V_Int64 (VP.Vector o l ba))
    | finiteBitSize (0 :: Int) == 64 = V_Int (VP.Vector o l ba)
    | otherwise = VU.map fromIntegral v

word64Words :: VU.Vector Word64 -> VU.Vector Int
word64Words v@(V_Word64 (VP.Vector o l ba))
    | finiteBitSize (0 :: Int) == 64 = V_Int (VP.Vector o l ba)
    | otherwise = VU.map fromIntegral v

-- | Equal doubles share a word: @-0.0@ joins @0.0@ and every NaN is one value.
doubleWord :: Double -> Int
doubleWord d
    | isNaN d = 0x7ff8000000000000
    | d == 0 = 0
    | otherwise = fromIntegral (castDoubleToWord64 d)

-- | Maximum dense domain span (@4M@ bits = 512KB) for the bitset fast path.
bitsetMaxSpan :: Int
bitsetMaxSpan = 4194304

-- | Maximum Word64 words per worker (@2M@ bytes) for grouped bitset counting.
groupedBitsetMaxWords :: Int
groupedBitsetMaxWords = 262144

-- | Unsigned span check @0 <= mx - mn < lim@ immune to signed Int overflow.
withinSpan :: Int -> Int -> Int -> Bool
withinSpan mn mx lim =
    mx >= mn
        && (fromIntegral mx - fromIntegral mn :: Word64) < fromIntegral lim
{-# INLINE withinSpan #-}

-- | Cheap 16-point sample range check before paying a full min/max scan.
sampleWithinSpan :: VU.Vector Int -> Int -> Bool
sampleWithinSpan v lim
    | n <= 0 = True
    | otherwise = go 1 v0 v0
  where
    !n = VU.length v
    !v0 = VU.unsafeIndex v 0
    go !j !mn !mx
        | j >= 16 = withinSpan mn mx lim
        | otherwise =
            let !idx = (j * (n - 1)) `quot` 15
                !x = VU.unsafeIndex v idx
                !mn' = min mn x
                !mx' = max mx x
             in withinSpan mn' mx' lim && go (j + 1) mn' mx'

-- | Number of distinct values in a column, or 'Nothing' if not admitted.
countDistinctColumn :: Column -> Maybe Int
countDistinctColumn col = case columnKeys col of
    Nothing -> Nothing
    Just (WordKeys v) ->
        Just $! case tryBitsetWordGlobal v of
            Just c -> c
            Nothing -> wordGlobal v
    Just (CodeKeys n card codeAt)
        | n <= 0 || card <= 0 -> Just 0
        | card <= bitsetMaxSpan
        , Just c <- bitsetDistinctChecked n card codeAt ->
            Just $! c
        | otherwise -> Just $! wordGlobalAt n codeAt
    Just (ByteKeys n rows) ->
        Just $! case rows of
            Contig32 arr offs -> bytesGlobal n (contigSlice arr offs)
            Contig64 arr offs -> bytesGlobal n (contigSlice arr offs)
            AnyRows slice -> bytesGlobal n slice
{-# NOINLINE countDistinctColumn #-}

-- | Distinct values per group, or 'Nothing' if the column is not admitted.
countDistinctGroups :: VU.Vector Int -> Int -> Column -> Maybe (VU.Vector Int)
countDistinctGroups rtg =
    countDistinctGroupsWith (VU.length rtg) (VU.unsafeIndex rtg)
{-# NOINLINE countDistinctGroups #-}

-- | Like 'countDistinctGroups' over a direct per-row group lookup function.
countDistinctGroupsWith ::
    Int -> (Int -> Int) -> Int -> Column -> Maybe (VU.Vector Int)
countDistinctGroupsWith nRows gidAt nGroups col = case columnKeys col of
    Nothing -> Nothing
    Just (WordKeys v) ->
        Just $! case tryFastWordGrouped gidAt nGroups v of
            Just out -> out
            Nothing -> wordGroupedAt (VU.length v) gidAt nGroups (VU.unsafeIndex v)
    Just (CodeKeys n card codeAt)
        | n <= 0 || nGroups <= 0 || card <= 0 ->
            Just $! VU.replicate (max 0 nGroups) 0
        | Just out <- tryBitsetGrouped True n gidAt nGroups card codeAt ->
            Just $! out
        | finiteBitSize (0 :: Int) == 64
        , nGroups <= (1 `unsafeShiftL` 30)
        , card <= (1 `unsafeShiftL` 31) ->
            Just $! wordGroupedPacked n gidAt nGroups (max 0 . codeAt)
        | otherwise ->
            Just $! wordGroupedAt n gidAt nGroups codeAt
    Just (ByteKeys _ rows) ->
        Just $! case rows of
            Contig32 arr offs -> bytesGrouped nRows gidAt nGroups (contigSlice arr offs)
            Contig64 arr offs -> bytesGrouped nRows gidAt nGroups (contigSlice arr offs)
            AnyRows slice -> bytesGrouped nRows gidAt nGroups slice
{-# NOINLINE countDistinctGroupsWith #-}

tryBitsetWordGlobal :: VU.Vector Int -> Maybe Int
tryBitsetWordGlobal v
    | n <= 0 = Just 0
    | n < 256 = Nothing
    | not (sampleWithinSpan v bitsetMaxSpan) = Nothing
    | otherwise =
        let (!mn, !mx) = rangeOf v
         in if withinSpan mn mx bitsetMaxSpan
                then
                    let !card = mx - mn + 1
                     in Just (bitsetDistinctUnchecked n card (\i -> VU.unsafeIndex v i - mn))
                else Nothing
  where
    !n = VU.length v

tryFastWordGrouped ::
    (Int -> Int) -> Int -> VU.Vector Int -> Maybe (VU.Vector Int)
tryFastWordGrouped gidAt nGroups v
    | n <= 0 || nGroups <= 0 = Just (VU.replicate (max 0 nGroups) 0)
    | finiteBitSize (0 :: Int) /= 64 = Nothing
    | nGroups > (1 `unsafeShiftL` 30) = Nothing
    | not (sampleWithinSpan v (1 `unsafeShiftL` 31)) = Nothing
    | otherwise =
        let (!mn, !mx) = rangeOf v
         in if not (withinSpan mn mx (1 `unsafeShiftL` 31))
                then Nothing
                else
                    let !card = mx - mn + 1
                        codeAt i = VU.unsafeIndex v i - mn
                     in case tryBitsetGrouped False n gidAt nGroups card codeAt of
                            Just out -> Just out
                            Nothing -> Just (wordGroupedPacked n gidAt nGroups codeAt)
  where
    !n = VU.length v

data BitChunk = BitChunk !(VU.Vector Word64) !Bool

bitsetDistinctUnchecked :: Int -> Int -> (Int -> Int) -> Int
bitsetDistinctUnchecked n card codeAt =
    let !nWords = (card + 63) `unsafeShiftR` 6
        parts
            | not (shouldParallelize parThreshold n) = [fill 0 n]
            | otherwise = parChunksWith rwhnfUnit (chunksFor parThreshold n) fill
        fill !lo !hi = VU.create $ do
            bits <- VUM.replicate nWords (0 :: Word64)
            let go !i
                    | i >= hi = pure ()
                    | otherwise = do
                        let !c = codeAt i
                            !w = c `unsafeShiftR` 6
                            !b = (1 :: Word64) `unsafeShiftL` (c .&. 63)
                        old <- VUM.unsafeRead bits w
                        when (old .&. b == 0) (VUM.unsafeWrite bits w (old .|. b))
                        go (i + 1)
            go lo
            pure bits
     in popCountOr nWords parts

bitsetDistinctChecked :: Int -> Int -> (Int -> Int) -> Maybe Int
bitsetDistinctChecked n card codeAt =
    let !nWords = (card + 63) `unsafeShiftR` 6
        parts
            | not (shouldParallelize parThreshold n) = [fill 0 n]
            | otherwise = parChunksWith rwhnfUnit (chunksFor parThreshold n) fill
        fill !lo !hi = runST $ do
            bits <- VUM.replicate nWords (0 :: Word64)
            let go !i
                    | i >= hi = pure True
                    | otherwise = do
                        let !c = codeAt i
                        if c < 0 || c >= card
                            then pure False
                            else do
                                let !w = c `unsafeShiftR` 6
                                    !b = (1 :: Word64) `unsafeShiftL` (c .&. 63)
                                old <- VUM.unsafeRead bits w
                                when (old .&. b == 0) (VUM.unsafeWrite bits w (old .|. b))
                                go (i + 1)
            ok <- go lo
            if ok
                then BitChunk <$> VU.unsafeFreeze bits <*> pure True
                else pure (BitChunk VU.empty False)
     in if all (\(BitChunk _ ok) -> ok) parts
            then Just (popCountOr nWords [b | BitChunk b _ <- parts])
            else Nothing

popCountOr :: Int -> [VU.Vector Word64] -> Int
popCountOr _ [] = 0
popCountOr nWords (b0 : rest) = go 0 0
  where
    go !w !acc
        | w >= nWords = acc
        | otherwise =
            let orAll !u [] = u
                orAll !u (b : bs) = orAll (u .|. VU.unsafeIndex b w) bs
                !merged = orAll (VU.unsafeIndex b0 w) rest
             in go (w + 1) (acc + popCount merged)

-- | Grouped bitset distinct count when @(nGroups * wordsPerGroup)@ fits in L3.
tryBitsetGrouped ::
    Bool ->
    Int ->
    (Int -> Int) ->
    Int ->
    Int ->
    (Int -> Int) ->
    Maybe (VU.Vector Int)
tryBitsetGrouped checkBounds n gidAt nGroups card codeAt
    | wpg <= 0 || wpg > 4096 = Nothing
    | nGroups > (groupedBitsetMaxWords `quot` wpg) = Nothing
    | otherwise =
        let !totalWords = nGroups * wpg
            parts
                | not (shouldParallelize parThreshold n) = [fill totalWords 0 n]
                | otherwise =
                    parChunksWith rwhnfUnit (chunksFor parThreshold n) (fill totalWords)
            fill !tw !lo !hi = runST $ do
                bits <- VUM.replicate tw (0 :: Word64)
                let go !i
                        | i >= hi = pure True
                        | otherwise = do
                            let !c = codeAt i
                            if checkBounds && (c < 0 || c >= card)
                                then pure False
                                else do
                                    let !g = gidAt i
                                        !w = g * wpg + (c `unsafeShiftR` 6)
                                        !b = (1 :: Word64) `unsafeShiftL` (c .&. 63)
                                    old <- VUM.unsafeRead bits w
                                    when (old .&. b == 0) (VUM.unsafeWrite bits w (old .|. b))
                                    go (i + 1)
                ok <- go lo
                if ok
                    then BitChunk <$> VU.unsafeFreeze bits <*> pure True
                    else pure (BitChunk VU.empty False)
         in if not (all (\(BitChunk _ ok) -> ok) parts)
                then Nothing
                else
                    let bitVecs = [b | BitChunk b _ <- parts]
                     in Just (mergeGroupedBitsets nGroups wpg bitVecs)
  where
    !wpg = (card + 63) `unsafeShiftR` 6

mergeGroupedBitsets :: Int -> Int -> [VU.Vector Word64] -> VU.Vector Int
mergeGroupedBitsets nGroups _ [] = VU.replicate nGroups 0
mergeGroupedBitsets nGroups wpg (b0 : rest) =
    concatUnboxed $
        parChunksWith rwhnfUnit (chunksFor 4096 nGroups) $ \ !glo !ghi ->
            VU.create $ do
                out <- VUM.unsafeNew (ghi - glo)
                let grp !g
                        | g >= ghi = pure ()
                        | otherwise = do
                            let !base = g * wpg
                                sumW !u !acc
                                    | u >= wpg = acc
                                    | otherwise =
                                        let !idx = base + u
                                            orAll !m [] = m
                                            orAll !m (b : bs) =
                                                orAll (m .|. VU.unsafeIndex b idx) bs
                                            !merged = orAll (VU.unsafeIndex b0 idx) rest
                                         in sumW (u + 1) (acc + popCount merged)
                            VUM.unsafeWrite out (g - glo) (sumW 0 0)
                            grp (g + 1)
                grp glo
                pure out

contigSlice ::
    (Integral o, VU.Unbox o) => A.Array -> VU.Vector o -> Int -> (A.Array, Int, Int)
contigSlice arr offs i =
    let !o = fromIntegral (VU.unsafeIndex offs i)
     in (arr, o, fromIntegral (VU.unsafeIndex offs (i + 1)) - o)
{-# INLINE contigSlice #-}

wordGlobal :: VU.Vector Int -> Int
wordGlobal v = wordGlobalAt (VU.length v) (VU.unsafeIndex v)

wordGlobalAt :: Int -> (Int -> Int) -> Int
wordGlobalAt n key
    | n <= 0 = 0
    | otherwise =
        let !pb = partitionBits n
            !np = 1 `unsafeShiftL` pb
            chunks =
                scatterRows
                    n
                    pb
                    False
                    False
                    (fmix . key)
                    (\_ h -> partOf pb h)
                    (\r r' -> key r == key r')
                    (\i _ -> key i)
                    (const 0)
            counts =
                parIndicesWith rwhnfUnit np $ \p ->
                    runST (dedupWords pb chunks p)
         in sum counts

-- | Single-word @(gid << 32) | code@ grouped distinct count.
wordGroupedPacked ::
    Int -> (Int -> Int) -> Int -> (Int -> Int) -> VU.Vector Int
wordGroupedPacked n gid nGroups code
    | n <= 0 || nGroups <= 0 = VU.replicate (max 0 nGroups) 0
    | otherwise =
        let !pb = partitionBits n
            !np = 1 `unsafeShiftL` pb
            packAt !i = (gid i `unsafeShiftL` 32) .|. (code i .&. 0xFFFFFFFF)
         in if nGroups >= np
                then
                    let !blk = (nGroups + np - 1) `quot` np
                        chunks =
                            scatterRows
                                n
                                pb
                                False
                                False
                                (fmix . packAt)
                                (\i _ -> gid i `quot` blk)
                                (\r r' -> packAt r == packAt r')
                                (\i _ -> packAt i)
                                (const 0)
                     in groupCountsDisjoint nGroups np blk chunks $ \emit p ->
                            void $
                                dedupWordsEmit
                                    0
                                    chunks
                                    p
                                    (\k -> emit (k `unsafeShiftR` 32))
                else
                    let chunks =
                            scatterRows
                                n
                                pb
                                False
                                False
                                (fmix . packAt)
                                (\_ h -> partOf pb h)
                                (\r r' -> packAt r == packAt r')
                                (\i _ -> packAt i)
                                (const 0)
                     in groupCounts nGroups np chunks $ \emit p ->
                            void $
                                dedupWordsEmit
                                    pb
                                    chunks
                                    p
                                    (\k -> emit (k `unsafeShiftR` 32))

wordGroupedAt ::
    Int -> (Int -> Int) -> Int -> (Int -> Int) -> VU.Vector Int
wordGroupedAt n gid nGroups key
    | n <= 0 || nGroups <= 0 = VU.replicate (max 0 nGroups) 0
    | otherwise =
        let !pb = partitionBits n
            !np = 1 `unsafeShiftL` pb
            pairHash' k g = pairHash g k
         in if nGroups >= np
                then
                    let !blk = (nGroups + np - 1) `quot` np
                        chunks =
                            scatterRows
                                n
                                pb
                                False
                                True
                                (\i -> pairHash (gid i) (key i))
                                (\i _ -> gid i `quot` blk)
                                (\r r' -> key r == key r' && gid r == gid r')
                                (\i _ -> key i)
                                gid
                     in groupCountsDisjoint nGroups np blk chunks $ \emit p ->
                            void $
                                dedupPairs
                                    0
                                    chunks
                                    p
                                    pairHash'
                                    (\a0 a1 b0 b1 -> a0 == b0 && a1 == b1)
                                    (\_ g -> emit g)
                else
                    let chunks =
                            scatterRows
                                n
                                pb
                                False
                                True
                                (\i -> pairHash (gid i) (key i))
                                (\_ h -> partOf pb h)
                                (\r r' -> key r == key r' && gid r == gid r')
                                (\i _ -> key i)
                                gid
                     in groupCounts nGroups np chunks $ \emit p ->
                            void $
                                dedupPairs
                                    pb
                                    chunks
                                    p
                                    pairHash'
                                    (\a0 a1 b0 b1 -> a0 == b0 && a1 == b1)
                                    (\_ g -> emit g)

bytesGlobal :: Int -> (Int -> (A.Array, Int, Int)) -> Int
bytesGlobal n slice
    | n <= 0 = 0
    | otherwise =
        let !pb = partitionBits n
            !np = 1 `unsafeShiftL` pb
            hashRow i =
                case slice i of (arr, o, l) -> fmix (mixBytes fnvOffset arr o l)
            chunks =
                scatterRows
                    n
                    pb
                    True
                    True
                    hashRow
                    (\_ h -> partOf pb h)
                    (rowsEq slice)
                    (\_ h -> h)
                    id
            counts =
                parIndicesWith rwhnfUnit np $ \p ->
                    runST $
                        dedupPairs
                            pb
                            chunks
                            p
                            const
                            (\h r h' r' -> h == h' && rowsEq slice r r')
                            (\_ _ -> pure ())
         in sum counts

bytesGrouped ::
    Int ->
    (Int -> Int) ->
    Int ->
    (Int -> (A.Array, Int, Int)) ->
    VU.Vector Int
bytesGrouped n gid nGroups slice
    | n <= 0 || nGroups <= 0 = VU.replicate (max 0 nGroups) 0
    | otherwise =
        let !pb = partitionBits n
            !np = 1 `unsafeShiftL` pb
            hashRow i = case slice i of
                (arr, o, l) -> pairHash (gid i) (mixBytes fnvOffset arr o l)
         in if nGroups >= np
                then
                    let !blk = (nGroups + np - 1) `quot` np
                        chunks =
                            scatterRows
                                n
                                pb
                                True
                                True
                                hashRow
                                (\i _ -> gid i `quot` blk)
                                (\r r' -> gid r == gid r' && rowsEq slice r r')
                                (\_ h -> h)
                                id
                     in groupCountsDisjoint nGroups np blk chunks $ \emit p ->
                            void $
                                dedupPairs
                                    0
                                    chunks
                                    p
                                    const
                                    (\h r h' r' -> h == h' && gid r == gid r' && rowsEq slice r r')
                                    (\_ r -> emit (gid r))
                else
                    let chunks =
                            scatterRows
                                n
                                pb
                                True
                                True
                                hashRow
                                (\_ h -> partOf pb h)
                                (\r r' -> gid r == gid r' && rowsEq slice r r')
                                (\_ h -> h)
                                id
                     in groupCounts nGroups np chunks $ \emit p ->
                            void $
                                dedupPairs
                                    pb
                                    chunks
                                    p
                                    const
                                    (\h r h' r' -> h == h' && gid r == gid r' && rowsEq slice r r')
                                    (\_ r -> emit (gid r))

rowsEq :: (Int -> (A.Array, Int, Int)) -> Int -> Int -> Bool
rowsEq slice r r' = case slice r of
    (a, o, l) -> case slice r' of
        (a', o', l') -> l == l' && A.compare a o a' o' l == EQ
{-# INLINE rowsEq #-}

{-# INLINE bytesGlobal #-}
{-# INLINE bytesGrouped #-}

-- | Murmur3's 64-bit finaliser: every input bit reaches every output bit.
fmix :: Int -> Int
fmix k =
    let !h0 = fromIntegral k :: Word64
        !h1 = (h0 `xor` (h0 `unsafeShiftR` 33)) * 0xff51afd7ed558ccd
        !h2 = (h1 `xor` (h1 `unsafeShiftR` 33)) * 0xc4ceb9fe1a85ec53
     in fromIntegral (h2 `xor` (h2 `unsafeShiftR` 33))
{-# INLINE fmix #-}

pairHash :: Int -> Int -> Int
pairHash g k = fmix (k `xor` (g * 0x9E3779B97F4A7C1))
{-# INLINE pairHash #-}

-- | Partition of a hash: its top @pb@ bits (@pb >= 1@).
partOf :: Int -> Int -> Int
partOf pb h =
    fromIntegral ((fromIntegral h :: Word64) `unsafeShiftR` (64 - pb))
{-# INLINE partOf #-}

-- | Slot of a hash in a @2^bits@ table: the bits just below the partition bits.
slotOf :: Int -> Int -> Int -> Int
slotOf pb bits h =
    fromIntegral
        (((fromIntegral h :: Word64) `unsafeShiftL` pb) `unsafeShiftR` (64 - bits))
{-# INLINE slotOf #-}

-- | Partition count as a bit width, sized for cache-resident sets.
partitionBits :: Int -> Int
partitionBits n
    | not (shouldParallelize parThreshold n) = 1
    | otherwise =
        max
            1
            ( min
                maxPartitionBits
                ( max
                    (ceilLog2 (n `div` rowsPerPartition))
                    (ceilLog2 (4 * capabilities))
                )
            )

maxPartitionBits :: Int
maxPartitionBits = 8

rowsPerPartition :: Int
rowsPerPartition = 65536

ceilLog2 :: Int -> Int
ceilLog2 x
    | x <= 1 = 0
    | otherwise = finiteBitSize x - countLeadingZeros (x - 1)

-- | Entries in each chunk's cache of recently emitted keys.
cacheSize :: Int
cacheSize = 4096

-- | Partition mark of a row dropped as a cached duplicate.
droppedRow :: Word16
droppedRow = maxBound

-- | One chunk's rows scattered by partition: key words, second words, starts.
data ChunkScattered
    = ChunkScattered !(VU.Vector Int) !(VU.Vector Int) !(VU.Vector Int)

-- | Hash and bucket each row chunk independently into partition-major slices.
scatterRows ::
    Int ->
    Int ->
    Bool ->
    Bool ->
    (Int -> Int) ->
    (Int -> Int -> Int) ->
    (Int -> Int -> Bool) ->
    (Int -> Int -> Int) ->
    (Int -> Int) ->
    [ChunkScattered]
scatterRows n pb keepHash twoWords rowHash partFor rowEq rowW0 rowW1 =
    let !np = 1 `unsafeShiftL` pb
        chunks = chunksFor parThreshold n
     in parChunksWith rwhnfUnit chunks $ \ !lo !hi ->
            runST $ do
                let !len = hi - lo
                hashes <- if keepHash then VUM.unsafeNew len else VUM.unsafeNew 0
                parts <- VUM.unsafeNew len :: ST s (VUM.MVector s Word16)
                hist <- VUM.replicate np (0 :: Int)
                cacheHash <- VUM.unsafeNew cacheSize
                cacheRow <- VUM.replicate cacheSize (-1 :: Int)
                let pass1 !i
                        | i >= hi = pure ()
                        | otherwise = do
                            let !j = i - lo
                                !h = rowHash i
                                !c = h .&. (cacheSize - 1)
                            when keepHash (VUM.unsafeWrite hashes j h)
                            r <- VUM.unsafeRead cacheRow c
                            dup <-
                                if r < 0
                                    then pure False
                                    else do
                                        h' <- VUM.unsafeRead cacheHash c
                                        pure (h' == h && rowEq r i)
                            if dup
                                then VUM.unsafeWrite parts j droppedRow
                                else do
                                    VUM.unsafeWrite cacheHash c h
                                    VUM.unsafeWrite cacheRow c i
                                    let !p = partFor i h
                                    VUM.unsafeWrite parts j (fromIntegral p)
                                    VUM.unsafeModify hist (+ 1) p
                            pass1 (i + 1)
                pass1 lo
                startsM <- VUM.unsafeNew (np + 1)
                let prefix !p !run
                        | p >= np = VUM.unsafeWrite startsM np run >> pure run
                        | otherwise = do
                            VUM.unsafeWrite startsM p run
                            c <- VUM.unsafeRead hist p
                            VUM.unsafeWrite hist p run
                            prefix (p + 1) (run + c)
                kept <- prefix 0 0
                w0 <- VUM.unsafeNew kept
                w1 <- if twoWords then VUM.unsafeNew kept else VUM.unsafeNew 0
                let pass2 !i
                        | i >= hi = pure ()
                        | otherwise = do
                            let !j = i - lo
                            p <- VUM.unsafeRead parts j
                            when (p /= droppedRow) $ do
                                h <- if keepHash then VUM.unsafeRead hashes j else pure 0
                                let !pi' = fromIntegral p
                                pos <- VUM.unsafeRead hist pi'
                                VUM.unsafeWrite hist pi' (pos + 1)
                                VUM.unsafeWrite w0 pos (rowW0 i h)
                                when twoWords (VUM.unsafeWrite w1 pos (rowW1 i))
                            pass2 (i + 1)
                pass2 lo
                ChunkScattered
                    <$> VU.unsafeFreeze w0
                    <*> VU.unsafeFreeze w1
                    <*> VU.unsafeFreeze startsM
{-# INLINE scatterRows #-}

-- | Count rows landing in partition @p@ across all scattered chunks.
partitionRowCount :: [ChunkScattered] -> Int -> Int
partitionRowCount chunks !p = go 0 chunks
  where
    go !acc [] = acc
    go !acc (ChunkScattered _ _ st : rest) =
        go (acc + (VU.unsafeIndex st (p + 1) - VU.unsafeIndex st p)) rest

-- | Per-group counts when partitions own disjoint contiguous group slices.
groupCountsDisjoint ::
    Int ->
    Int ->
    Int ->
    [ChunkScattered] ->
    (forall s. (Int -> ST s ()) -> Int -> ST s ()) ->
    VU.Vector Int
groupCountsDisjoint nGroups np blk _chunks runPart =
    concatUnboxed $
        parIndicesWith rwhnfUnit np $ \p ->
            let !gLo = min nGroups (p * blk)
                !gHi = min nGroups ((p + 1) * blk)
                !len = gHi - gLo
             in if len <= 0
                    then VU.empty
                    else VU.create $ do
                        arr <- VUM.replicate len (0 :: Int)
                        runPart (\g -> VUM.unsafeModify arr (+ 1) (g - gLo)) p
                        pure arr
{-# INLINE groupCountsDisjoint #-}

-- | Per-group counts accumulated purely from per-partition deduplication.
groupCounts ::
    Int ->
    Int ->
    [ChunkScattered] ->
    (forall s. (Int -> ST s ()) -> Int -> ST s ()) ->
    VU.Vector Int
groupCounts nGroups np chunks runPart
    | nGroups * width <= 1 `unsafeShiftL` 22 =
        let arrs =
                parIndicesWith rwhnfUnit width $ \w ->
                    VU.create $ do
                        arr <- VUM.replicate nGroups (0 :: Int)
                        let loop !p
                                | p >= np = pure ()
                                | otherwise = do
                                    runPart (VUM.unsafeModify arr (+ 1)) p
                                    loop (p + width)
                        loop w
                        pure arr
         in case arrs of
                [] -> VU.replicate nGroups 0
                [a0] -> a0
                (a0 : rest) -> VU.create $ do
                    total <- VUM.new nGroups
                    let go !g
                            | g >= nGroups = pure ()
                            | otherwise = do
                                let sumAt !acc [] = acc
                                    sumAt !acc (a : as) =
                                        sumAt (acc + VU.unsafeIndex a g) as
                                VUM.unsafeWrite total g (sumAt (VU.unsafeIndex a0 g) rest)
                                go (g + 1)
                    go 0
                    pure total
    | otherwise =
        let emitted =
                parIndicesWith rwhnfUnit np $ \p ->
                    runST $ do
                        let !initCap = max 16 (min 1024 (partitionRowCount chunks p))
                        buf0 <- VUM.unsafeNew initCap
                        bufRef <- newSTRef buf0
                        capRef <- newSTRef initCap
                        lenRef <- newSTRef (0 :: Int)
                        let emit !g = do
                                k <- readSTRef lenRef
                                cap <- readSTRef capRef
                                buf <-
                                    if k < cap
                                        then readSTRef bufRef
                                        else do
                                            old <- readSTRef bufRef
                                            grown <- VUM.unsafeGrow old cap
                                            writeSTRef bufRef grown
                                            writeSTRef capRef (cap * 2)
                                            pure grown
                                VUM.unsafeWrite buf k g
                                modifySTRef' lenRef (+ 1)
                        runPart emit p
                        finalLen <- readSTRef lenRef
                        finalBuf <- readSTRef bufRef
                        VU.unsafeFreeze (VUM.unsafeSlice 0 finalLen finalBuf)
         in VU.create $ do
                total <- VUM.replicate nGroups (0 :: Int)
                forM_ emitted $ \gs ->
                    let !m = VU.length gs
                        bump !i
                            | i >= m = pure ()
                            | otherwise = do
                                VUM.unsafeModify total (+ 1) (VU.unsafeIndex gs i)
                                bump (i + 1)
                     in bump 0
                pure total
  where
    !width = if np > 1 && capabilities > 1 then min capabilities np else 1
{-# INLINE groupCounts #-}

-- | Starting table width for a partition of @rows@ entries.
initialBits :: Int -> Int
initialBits rows = max 4 (min 12 (ceilLog2 (2 * max 1 rows)))

-- | Distinct words in partition @p@ across all scattered chunks.
dedupWords :: Int -> [ChunkScattered] -> Int -> ST s Int
dedupWords pb chunks p = dedupWordsEmit pb chunks p (\_ -> pure ())

-- | Like 'dedupWords', invoking a callback whenever a new word is seen.
dedupWordsEmit ::
    Int -> [ChunkScattered] -> Int -> (Int -> ST s ()) -> ST s Int
dedupWordsEmit pb chunks p onNew = do
    let !bits0 = initialBits (partitionRowCount chunks p)
    t0 <- VUM.replicate (1 `unsafeShiftL` bits0) emptyWord
    let walkChunks !_ !_ !cnt !sawEmpty [] =
            pure (if sawEmpty then cnt + 1 else cnt)
        walkChunks !t !bits !cnt !sawEmpty (ChunkScattered w0 _ st : rest) = do
            let !s = VU.unsafeIndex st p
                !e = VU.unsafeIndex st (p + 1)
                go !tc !bc !cc !se !i
                    | i >= e = walkChunks tc bc cc se rest
                    | otherwise = do
                        let !k = VU.unsafeIndex w0 i
                        if k == emptyWord
                            then do
                                unless se (onNew k)
                                go tc bc cc True (i + 1)
                            else do
                                let !mask = (1 `unsafeShiftL` bc) - 1
                                    probe !sl = do
                                        x <- VUM.unsafeRead tc sl
                                        if x == emptyWord
                                            then VUM.unsafeWrite tc sl k >> pure True
                                            else
                                                if x == k
                                                    then pure False
                                                    else probe ((sl + 1) .&. mask)
                                new <- probe (slotOf pb bc (fmix k))
                                if not new
                                    then go tc bc cc se (i + 1)
                                    else do
                                        onNew k
                                        if 2 * (cc + 1) > mask + 1
                                            then do
                                                tc' <- growWords pb tc bc
                                                go tc' (bc + 1) (cc + 1) se (i + 1)
                                            else go tc bc (cc + 1) se (i + 1)
            go t bits cnt sawEmpty s
    walkChunks t0 bits0 0 False chunks
{-# INLINE dedupWordsEmit #-}

emptyWord :: Int
emptyWord = minBound

growWords :: Int -> VUM.MVector s Int -> Int -> ST s (VUM.MVector s Int)
growWords pb t bits = do
    let !bits' = bits + 1
        !mask' = (1 `unsafeShiftL` bits') - 1
    t' <- VUM.replicate (mask' + 1) emptyWord
    forM_ [0 .. VUM.length t - 1] $ \j -> do
        k <- VUM.unsafeRead t j
        when (k /= emptyWord) $ do
            let place !sl = do
                    x <- VUM.unsafeRead t' sl
                    if x == emptyWord
                        then VUM.unsafeWrite t' sl k
                        else place ((sl + 1) .&. mask')
            place (slotOf pb bits' (fmix k))
    pure t'

-- | Distinct @(w0, w1)@ entries in partition @p@ across all scattered chunks.
dedupPairs ::
    Int ->
    [ChunkScattered] ->
    Int ->
    (Int -> Int -> Int) ->
    (Int -> Int -> Int -> Int -> Bool) ->
    (Int -> Int -> ST s ()) ->
    ST s Int
dedupPairs pb chunks p hashOf eq onNew = do
    let !bits0 = initialBits (partitionRowCount chunks p)
    a0 <- VUM.unsafeNew (1 `unsafeShiftL` bits0)
    a1 <- VUM.replicate (1 `unsafeShiftL` bits0) (-1)
    let walkChunks !_ !_ !_ !cnt [] = pure cnt
        walkChunks !t0 !t1 !bits !cnt (ChunkScattered w0 w1 st : rest) = do
            let !s = VU.unsafeIndex st p
                !e = VU.unsafeIndex st (p + 1)
                go !c0 !c1 !bc !cc !i
                    | i >= e = walkChunks c0 c1 bc cc rest
                    | otherwise = do
                        let !k0 = VU.unsafeIndex w0 i
                            !k1 = VU.unsafeIndex w1 i
                            !mask = (1 `unsafeShiftL` bc) - 1
                            probe !sl = do
                                y <- VUM.unsafeRead c1 sl
                                if y < 0
                                    then do
                                        VUM.unsafeWrite c0 sl k0
                                        VUM.unsafeWrite c1 sl k1
                                        pure True
                                    else do
                                        x <- VUM.unsafeRead c0 sl
                                        if eq x y k0 k1
                                            then pure False
                                            else probe ((sl + 1) .&. mask)
                        new <- probe (slotOf pb bc (hashOf k0 k1))
                        if not new
                            then go c0 c1 bc cc (i + 1)
                            else do
                                onNew k0 k1
                                if 2 * (cc + 1) > mask + 1
                                    then do
                                        (c0', c1') <- growPairs pb hashOf c0 c1 bc
                                        go c0' c1' (bc + 1) (cc + 1) (i + 1)
                                    else go c0 c1 bc (cc + 1) (i + 1)
            go t0 t1 bits cnt s
    walkChunks a0 a1 bits0 0 chunks
{-# INLINE dedupPairs #-}

growPairs ::
    Int ->
    (Int -> Int -> Int) ->
    VUM.MVector s Int ->
    VUM.MVector s Int ->
    Int ->
    ST s (VUM.MVector s Int, VUM.MVector s Int)
growPairs pb hashOf t0 t1 bits = do
    let !bits' = bits + 1
        !mask' = (1 `unsafeShiftL` bits') - 1
    n0 <- VUM.unsafeNew (mask' + 1)
    n1 <- VUM.replicate (mask' + 1) (-1)
    forM_ [0 .. VUM.length t1 - 1] $ \j -> do
        y <- VUM.unsafeRead t1 j
        when (y >= 0) $ do
            x <- VUM.unsafeRead t0 j
            let place !sl = do
                    y' <- VUM.unsafeRead n1 sl
                    if y' < 0
                        then VUM.unsafeWrite n0 sl x >> VUM.unsafeWrite n1 sl y
                        else place ((sl + 1) .&. mask')
            place (slotOf pb bits' (hashOf x y))
    pure (n0, n1)
{-# INLINE growPairs #-}
