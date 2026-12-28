{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Closed, TypeRep-free physical columnar storage algebra and structural
module DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    PackedBytes (..),
    PackedTextView (..),
    packedTextViewLength,
    sliceEqBytes,
    sliceCmpBytes,
    ByteOffsets (..),
    IndexVector (..),
    DictionaryProperties (..),
    TagVector (..),
    UnionLayout (..),

    -- * Safe card-tabled BoxedArray
    nullSlotAny,
    isNullSlotAny,
    newBoxedArray,
    indexBoxedAny,

    -- * Smart constructors
    mkPhysicalArray,
    mkAllNullArray,
    mkEmptyArray,
    mkBroadcastArray,
    mkDictionaryArray,
    mkPackedBytes,
    mkPackedBytes32,
    mkByteOffsets,
    mkIndexVec,
    byteOffsetAt,
    byteOffsetsCount,
    packedBytesSlice,
    indexVecAt,
    indexVecLength,
    primitiveBufferLength,
    intVecToPrimI64,
    primI64ToIntVec,
    wordVecToPrimU64,
    primU64ToWordVec,

    -- * Type-blind structural kernels
    slicePhysical,
    gatherPhysical,
    gatherPhysicalSeq,
    gatherPhysicalWithSentinel,
    gatherPhysicalWithSentinelBm,
    gatherPhysicalWithSentinelVm,
    concatPhysical,
    forcePhysical,
    compactPhysical,
    expandBroadcast,
    materializeWrappers,
    sourceWorkingSetBytes,
    l3WorkingSetBudget,
) where

import Control.Monad (forM_, when)
import Control.Monad.ST (runST)
import Data.Array.Byte (ByteArray (..))
import Data.Bits (finiteBitSize, setBit, unsafeShiftL, unsafeShiftR)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Primitive.Array (
    Array,
    indexArray,
    newArray,
    sizeofArray,
    unsafeFreezeArray,
    writeArray,
 )
import qualified Data.Text.Array as TA
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Conc (pseq)
import GHC.Exts (
    Any,
    Int (..),
    compareByteArrays#,
    isTrue#,
    reallyUnsafePtrEquality#,
    sizeofByteArray#,
    (<#),
    (==#),
    (>#),
 )
import Unsafe.Coerce (unsafeCoerce)

import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    compactBits,
    concatBits,
    concatValidityMasks,
    gatherBits,
    gatherValidity,
    gatherValidityWithSentinel,
    mkValidityMask,
    sliceBits,
    sliceValidity,
    testBitSlice,
    validityIsValidAt,
 )
import DataFrame.Internal.Control.Parallel (
    parGenerateUnboxedST,
    parThreshold,
 )

-- | Private WHNF sentinel stored in null slots of 'BoxedStorage'.
data NullSlot = NullSlot

nullSlotAny :: Any
nullSlotAny = unsafeCoerce NullSlot
{-# NOINLINE nullSlotAny #-}

isNullSlotAny :: Any -> Bool
isNullSlotAny x = isTrue# (reallyUnsafePtrEquality# x nullSlotAny)
{-# INLINE isNullSlotAny #-}

newBoxedArray :: Int -> (Int -> Any) -> Array Any
newBoxedArray !n f = runST $ do
    marr <- newArray n nullSlotAny
    let go !i
            | i >= n = pure ()
            | otherwise = do
                let !x = f i
                writeArray marr i x
                go (i + 1)
    go 0
    unsafeFreezeArray marr

indexBoxedAny :: Array Any -> Int -> Any
indexBoxedAny = indexArray
{-# INLINE indexBoxedAny #-}

-- | 11 canonical fixed-width machine-layout buffers (zero TypeRep).
data PrimitiveBuffer
    = PrimI8 !(VU.Vector Int8)
    | PrimI16 !(VU.Vector Int16)
    | PrimI32 !(VU.Vector Int32)
    | PrimI64 !(VU.Vector Int64)
    | PrimU8 !(VU.Vector Word8)
    | PrimU16 !(VU.Vector Word16)
    | PrimU32 !(VU.Vector Word32)
    | PrimU64 !(VU.Vector Word64)
    | PrimF32 !(VU.Vector Float)
    | PrimF64 !(VU.Vector Double)
    | PrimBit {-# UNPACK #-} !BitSlice

primitiveBufferLength :: PrimitiveBuffer -> Int
primitiveBufferLength (PrimI8 v) = VU.length v
primitiveBufferLength (PrimI16 v) = VU.length v
primitiveBufferLength (PrimI32 v) = VU.length v
primitiveBufferLength (PrimI64 v) = VU.length v
primitiveBufferLength (PrimU8 v) = VU.length v
primitiveBufferLength (PrimU16 v) = VU.length v
primitiveBufferLength (PrimU32 v) = VU.length v
primitiveBufferLength (PrimU64 v) = VU.length v
primitiveBufferLength (PrimF32 v) = VU.length v
primitiveBufferLength (PrimF64 v) = VU.length v
primitiveBufferLength (PrimBit bs) = bitLength bs
{-# INLINE primitiveBufferLength #-}

-- | Zero-copy Int <-> Int64 reinterpretation on 64-bit platforms.
intVecToPrimI64 :: VU.Vector Int -> PrimitiveBuffer
intVecToPrimI64 v@(VUB.V_Int (VP.Vector o l ba))
    | finiteBitSize (0 :: Int) == 64 = PrimI64 (VUB.V_Int64 (VP.Vector o l ba))
    | otherwise = PrimI64 (VU.map fromIntegral v)
{-# INLINE intVecToPrimI64 #-}

primI64ToIntVec :: VU.Vector Int64 -> VU.Vector Int
primI64ToIntVec v@(VUB.V_Int64 (VP.Vector o l ba))
    | finiteBitSize (0 :: Int) == 64 = VUB.V_Int (VP.Vector o l ba)
    | otherwise = VU.map fromIntegral v
{-# INLINE primI64ToIntVec #-}

wordVecToPrimU64 :: VU.Vector Word -> PrimitiveBuffer
wordVecToPrimU64 v@(VUB.V_Word (VP.Vector o l ba))
    | finiteBitSize (0 :: Word) == 64 = PrimU64 (VUB.V_Word64 (VP.Vector o l ba))
    | otherwise = PrimU64 (VU.map fromIntegral v)
{-# INLINE wordVecToPrimU64 #-}

primU64ToWordVec :: VU.Vector Word64 -> VU.Vector Word
primU64ToWordVec v@(VUB.V_Word64 (VP.Vector o l ba))
    | finiteBitSize (0 :: Word) == 64 = VUB.V_Word (VP.Vector o l ba)
    | otherwise = VU.map fromIntegral v
{-# INLINE primU64ToWordVec #-}

-- | Variable-length byte offsets: narrowed to Int32 when total bytes <= 2^31
data ByteOffsets
    = Offsets32 {-# UNPACK #-} !(VU.Vector Int32)
    | Offsets64 {-# UNPACK #-} !(VU.Vector Int64)

int32Max :: Int
int32Max = fromIntegral (maxBound :: Int32)

mkByteOffsets :: VU.Vector Int -> ByteOffsets
mkByteOffsets offs
    | not (VU.null offs) && VU.last offs <= int32Max =
        Offsets32 (VU.map fromIntegral offs)
    | otherwise = Offsets64 (VU.map fromIntegral offs)
{-# INLINE mkByteOffsets #-}

byteOffsetAt :: ByteOffsets -> Int -> Int
byteOffsetAt (Offsets32 v) i = fromIntegral (VU.unsafeIndex v i)
byteOffsetAt (Offsets64 v) i = fromIntegral (VU.unsafeIndex v i)
{-# INLINE byteOffsetAt #-}

byteOffsetsCount :: ByteOffsets -> Int
byteOffsetsCount (Offsets32 v) = VU.length v
byteOffsetsCount (Offsets64 v) = VU.length v
{-# INLINE byteOffsetsCount #-}

-- | Contiguous UTF-8 or raw binary buffer + row offsets (length = n + 1).
data PackedBytes = PackedBytes
    { packedBytes :: {-# UNPACK #-} !ByteArray
    , packedOffsets :: !ByteOffsets
    }

mkPackedBytes :: ByteArray -> VU.Vector Int -> PackedBytes
mkPackedBytes ba offs = PackedBytes ba (mkByteOffsets offs)
{-# INLINE mkPackedBytes #-}

mkPackedBytes32 :: ByteArray -> VU.Vector Int32 -> PackedBytes
mkPackedBytes32 ba offs = PackedBytes ba (Offsets32 offs)
{-# INLINE mkPackedBytes32 #-}

packedBytesSlice :: PackedBytes -> Int -> (ByteArray, Int, Int)
packedBytesSlice (PackedBytes ba offs) !i =
    let !o = byteOffsetAt offs i
     in (ba, o, byteOffsetAt offs (i + 1) - o)
{-# INLINE packedBytesSlice #-}

-- | Dictionary / selection indices (null rows hold 0; nulls live in
data IndexVector
    = Indices32 {-# UNPACK #-} !(VU.Vector Int32)
    | Indices64 {-# UNPACK #-} !(VU.Vector Int64)

mkIndexVec :: Int -> VU.Vector Int -> IndexVector
mkIndexVec = mkIndexVecWith False
{-# INLINE mkIndexVec #-}

mkIndexVecWith :: Bool -> Int -> VU.Vector Int -> IndexVector
mkIndexVecWith !allowPar baseLen ixs
    | baseLen <= int32Max =
        Indices32 (convertIndexVec allowPar ixs)
    | otherwise =
        Indices64 (convertIndexVec allowPar ixs)
{-# INLINE mkIndexVecWith #-}

convertIndexVec ::
    (Integral a, VU.Unbox a) => Bool -> VU.Vector Int -> VU.Vector a
convertIndexVec !allowPar ixs
    | allowPar && len >= parThreshold =
        parGenerateUnboxedST parThreshold len $ \mv !lo !hi ->
            let !cLen = hi - lo
                !cLen4 = cLen - 3
                go4 !j
                    | j < cLen4 = do
                        let !k = lo + j
                            !x0 = fromIntegral (VU.unsafeIndex ixs k)
                            !x1 = fromIntegral (VU.unsafeIndex ixs (k + 1))
                            !x2 = fromIntegral (VU.unsafeIndex ixs (k + 2))
                            !x3 = fromIntegral (VU.unsafeIndex ixs (k + 3))
                        VUM.unsafeWrite mv j x0
                        VUM.unsafeWrite mv (j + 1) x1
                        VUM.unsafeWrite mv (j + 2) x2
                        VUM.unsafeWrite mv (j + 3) x3
                        go4 (j + 4)
                    | otherwise = go1 j
                go1 !j
                    | j >= cLen = pure ()
                    | otherwise = do
                        VUM.unsafeWrite mv j (fromIntegral (VU.unsafeIndex ixs (lo + j)))
                        go1 (j + 1)
             in go4 0
    | otherwise = VU.create $ do
        mv <- VUM.unsafeNew len
        let !len4 = len - 3
            go4 !j
                | j < len4 = do
                    let !x0 = fromIntegral (VU.unsafeIndex ixs j)
                        !x1 = fromIntegral (VU.unsafeIndex ixs (j + 1))
                        !x2 = fromIntegral (VU.unsafeIndex ixs (j + 2))
                        !x3 = fromIntegral (VU.unsafeIndex ixs (j + 3))
                    VUM.unsafeWrite mv j x0
                    VUM.unsafeWrite mv (j + 1) x1
                    VUM.unsafeWrite mv (j + 2) x2
                    VUM.unsafeWrite mv (j + 3) x3
                    go4 (j + 4)
                | otherwise = go1 j
            go1 !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (fromIntegral (VU.unsafeIndex ixs j))
                    go1 (j + 1)
        go4 0
        pure mv
  where
    !len = VU.length ixs
{-# INLINE convertIndexVec #-}

mkIndexVecSentinelWith :: Bool -> Int -> VU.Vector Int -> IndexVector
mkIndexVecSentinelWith !allowPar baseLen ixs
    | baseLen <= int32Max =
        Indices32 (convertIndexVecSentinel allowPar ixs)
    | otherwise =
        Indices64 (convertIndexVecSentinel allowPar ixs)
{-# INLINE mkIndexVecSentinelWith #-}

convertIndexVecSentinel ::
    (Integral a, Num a, VU.Unbox a) => Bool -> VU.Vector Int -> VU.Vector a
convertIndexVecSentinel !allowPar ixs
    | allowPar && len >= parThreshold =
        parGenerateUnboxedST parThreshold len $ \mv !lo !hi ->
            let !cLen = hi - lo
                !cLen4 = cLen - 3
                clamp !r = if r < 0 then 0 else fromIntegral r
                {-# INLINE clamp #-}
                go4 !j
                    | j < cLen4 = do
                        let !k = lo + j
                            !x0 = clamp (VU.unsafeIndex ixs k)
                            !x1 = clamp (VU.unsafeIndex ixs (k + 1))
                            !x2 = clamp (VU.unsafeIndex ixs (k + 2))
                            !x3 = clamp (VU.unsafeIndex ixs (k + 3))
                        VUM.unsafeWrite mv j x0
                        VUM.unsafeWrite mv (j + 1) x1
                        VUM.unsafeWrite mv (j + 2) x2
                        VUM.unsafeWrite mv (j + 3) x3
                        go4 (j + 4)
                    | otherwise = go1 j
                go1 !j
                    | j >= cLen = pure ()
                    | otherwise = do
                        VUM.unsafeWrite mv j (clamp (VU.unsafeIndex ixs (lo + j)))
                        go1 (j + 1)
             in go4 0
    | otherwise = VU.create $ do
        mv <- VUM.unsafeNew len
        let !len4 = len - 3
            clamp !r = if r < 0 then 0 else fromIntegral r
            {-# INLINE clamp #-}
            go4 !j
                | j < len4 = do
                    let !x0 = clamp (VU.unsafeIndex ixs j)
                        !x1 = clamp (VU.unsafeIndex ixs (j + 1))
                        !x2 = clamp (VU.unsafeIndex ixs (j + 2))
                        !x3 = clamp (VU.unsafeIndex ixs (j + 3))
                    VUM.unsafeWrite mv j x0
                    VUM.unsafeWrite mv (j + 1) x1
                    VUM.unsafeWrite mv (j + 2) x2
                    VUM.unsafeWrite mv (j + 3) x3
                    go4 (j + 4)
                | otherwise = go1 j
            go1 !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (clamp (VU.unsafeIndex ixs j))
                    go1 (j + 1)
        go4 0
        pure mv
  where
    !len = VU.length ixs
{-# INLINE convertIndexVecSentinel #-}

indexVecAt :: IndexVector -> Int -> Int
indexVecAt (Indices32 v) i = fromIntegral (VU.unsafeIndex v i)
indexVecAt (Indices64 v) i = fromIntegral (VU.unsafeIndex v i)
{-# INLINE indexVecAt #-}

indexVecLength :: IndexVector -> Int
indexVecLength (Indices32 v) = VU.length v
indexVecLength (Indices64 v) = VU.length v
{-# INLINE indexVecLength #-}

-- | Zero-copy view of a clean (AllValid) text column, flat or
data PackedTextView = PackedTextView
    { ptvBytes :: !PackedBytes
    , ptvIndices :: !(Maybe IndexVector)
    , ptvUniqueDict :: !Bool
    }

packedTextViewLength :: PackedTextView -> Int
packedTextViewLength (PackedTextView pb Nothing _) = byteOffsetsCount (packedOffsets pb) - 1
packedTextViewLength (PackedTextView _ (Just ixs) _) = indexVecLength ixs
{-# INLINE packedTextViewLength #-}

-- | Byte-wise equality of two slices, agreeing with 'Text' equality.
sliceEqBytes :: TA.Array -> Int -> Int -> TA.Array -> Int -> Int -> Bool
sliceEqBytes (TA.ByteArray a#) (I# ao#) al (TA.ByteArray b#) (I# bo#) bl
    | al /= bl = False
    | al <= 0 = True
    | otherwise =
        let !(I# n#) = al
         in isTrue# (compareByteArrays# a# ao# b# bo# n# ==# 0#)
{-# INLINE sliceEqBytes #-}

-- | Unsigned byte-lexicographic comparison of two slices (memcmp semantics).
sliceCmpBytes :: TA.Array -> Int -> Int -> TA.Array -> Int -> Int -> Ordering
sliceCmpBytes (TA.ByteArray a#) (I# ao#) al (TA.ByteArray b#) (I# bo#) bl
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

data DictionaryProperties = DictionaryProperties
    { dictionaryIsUnique :: !Bool
    , dictionaryIsSorted :: !Bool
    }
    deriving (Eq, Show)

data TagVector
    = TwoWayTags {-# UNPACK #-} !BitSlice
    | MultiWayTags !(VU.Vector Word8)

data UnionLayout
    = DenseUnion !TagVector !(VU.Vector Int32)
    | SparseUnion !TagVector

-- | Uniform physical array node envelope.
data PhysicalArray = PhysicalArray
    { arrayLength :: {-# UNPACK #-} !Int
    , arrayValidity :: !ValidityMask
    , arrayStorage :: !PhysicalStorage
    }

-- | Closed 8-constructor physical storage algebra (zero TypeRep).
data PhysicalStorage
    = PrimitiveStorage !PrimitiveBuffer
    | PackedBytesStorage {-# UNPACK #-} !PackedBytes
    | StructStorage !(V.Vector PhysicalArray)
    | UnionStorage !UnionLayout !(V.Vector PhysicalArray)
    | DictionaryStorage
        { dictionaryIndices :: !IndexVector
        , dictionaryProperties :: !DictionaryProperties
        , dictionaryValues :: !PhysicalArray
        }
    | BroadcastStorage !PhysicalArray
    | EmptyStorage
    | BoxedStorage !(Array Any)

-- | Smart constructor enforcing EmptyStorage normalization for len == 0 or
mkPhysicalArray :: Int -> ValidityMask -> PhysicalStorage -> PhysicalArray
mkPhysicalArray !n vm st
    | n <= 0 = PhysicalArray 0 AllValid EmptyStorage
    | otherwise = case vm of
        AllNull -> PhysicalArray n AllNull EmptyStorage
        _ -> PhysicalArray n vm st
{-# INLINE mkPhysicalArray #-}

mkEmptyArray :: PhysicalArray
mkEmptyArray = PhysicalArray 0 AllValid EmptyStorage

mkAllNullArray :: Int -> PhysicalArray
mkAllNullArray !n
    | n <= 0 = mkEmptyArray
    | otherwise = PhysicalArray n AllNull EmptyStorage

-- | Smart constructor for O(1) scalar broadcast (never nested).
mkBroadcastArray :: Int -> ValidityMask -> PhysicalArray -> PhysicalArray
mkBroadcastArray !n vm val1
    | n <= 0 = mkEmptyArray
    | vm == AllNull = mkAllNullArray n
    | otherwise = case arrayStorage val1 of
        BroadcastStorage inner -> mkBroadcastArray n vm inner
        _ ->
            PhysicalArray
                n
                vm
                (BroadcastStorage val1{arrayLength = 1, arrayValidity = AllValid})

-- | Smart constructor for dictionary / selection indirection (never nested).
mkDictionaryArray ::
    ValidityMask ->
    IndexVector ->
    DictionaryProperties ->
    PhysicalArray ->
    PhysicalArray
mkDictionaryArray vm ixs props vals
    | n <= 0 = mkEmptyArray
    | vm == AllNull = mkAllNullArray n
    | arrayLength vals <= 0 = mkAllNullArray n
    | otherwise = case arrayStorage vals of
        DictionaryStorage baseIxs _ baseVals ->
            let composed = composeIndexVectors ixs baseIxs
             in PhysicalArray
                    n
                    vm
                    (DictionaryStorage composed (DictionaryProperties False False) baseVals)
        BroadcastStorage inner ->
            mkBroadcastArray n vm inner
        EmptyStorage ->
            mkAllNullArray n
        _ ->
            PhysicalArray n vm (DictionaryStorage ixs props vals{arrayValidity = AllValid})
  where
    !n = indexVecLength ixs

composeIndexVectors :: IndexVector -> IndexVector -> IndexVector
composeIndexVectors outer inner =
    let !n = indexVecLength outer
     in case inner of
            Indices32 iv ->
                Indices32 (VU.generate n (VU.unsafeIndex iv . indexVecAt outer))
            Indices64 iv ->
                Indices64 (VU.generate n (VU.unsafeIndex iv . indexVecAt outer))

-- | O(1) zero-copy slice across all 8 storage constructors (never compacts).
slicePhysical :: Int -> Int -> PhysicalArray -> PhysicalArray
slicePhysical !start !len (PhysicalArray !n vm st) =
    let !s = max 0 (min start n)
        !l = max 0 (min len (n - s))
        !vm' = sliceValidity s l vm
     in if l <= 0
            then mkEmptyArray
            else case vm' of
                AllNull -> mkAllNullArray l
                _ -> PhysicalArray l vm' (sliceStorage s l st)

sliceStorage :: Int -> Int -> PhysicalStorage -> PhysicalStorage
sliceStorage !s !l = \case
    PrimitiveStorage pb -> PrimitiveStorage (slicePrimBuffer s l pb)
    PackedBytesStorage (PackedBytes ba offs) ->
        PackedBytesStorage (PackedBytes ba (sliceByteOffsets s l offs))
    StructStorage children ->
        StructStorage (V.map (slicePhysical s l) children)
    UnionStorage (DenseUnion tags offs) children ->
        UnionStorage (DenseUnion (sliceTagVector s l tags) (VU.slice s l offs)) children
    UnionStorage (SparseUnion tags) children ->
        UnionStorage
            (SparseUnion (sliceTagVector s l tags))
            (V.map (slicePhysical s l) children)
    DictionaryStorage ixs props vals ->
        DictionaryStorage (sliceIndexVector s l ixs) props vals
    BroadcastStorage val1 ->
        BroadcastStorage val1
    EmptyStorage ->
        EmptyStorage
    BoxedStorage arr ->
        BoxedStorage (newBoxedArray l (\i -> indexArray arr (s + i)))

slicePrimBuffer :: Int -> Int -> PrimitiveBuffer -> PrimitiveBuffer
slicePrimBuffer !s !l = \case
    PrimI8 v -> PrimI8 (VU.slice s l v)
    PrimI16 v -> PrimI16 (VU.slice s l v)
    PrimI32 v -> PrimI32 (VU.slice s l v)
    PrimI64 v -> PrimI64 (VU.slice s l v)
    PrimU8 v -> PrimU8 (VU.slice s l v)
    PrimU16 v -> PrimU16 (VU.slice s l v)
    PrimU32 v -> PrimU32 (VU.slice s l v)
    PrimU64 v -> PrimU64 (VU.slice s l v)
    PrimF32 v -> PrimF32 (VU.slice s l v)
    PrimF64 v -> PrimF64 (VU.slice s l v)
    PrimBit bs -> PrimBit (sliceBits s l bs)

sliceByteOffsets :: Int -> Int -> ByteOffsets -> ByteOffsets
sliceByteOffsets !s !l (Offsets32 v) = Offsets32 (VU.slice s (l + 1) v)
sliceByteOffsets !s !l (Offsets64 v) = Offsets64 (VU.slice s (l + 1) v)

sliceIndexVector :: Int -> Int -> IndexVector -> IndexVector
sliceIndexVector !s !l (Indices32 v) = Indices32 (VU.slice s l v)
sliceIndexVector !s !l (Indices64 v) = Indices64 (VU.slice s l v)

sliceTagVector :: Int -> Int -> TagVector -> TagVector
sliceTagVector !s !l (TwoWayTags bs) = TwoWayTags (sliceBits s l bs)
sliceTagVector !s !l (MultiWayTags v) = MultiWayTags (VU.slice s l v)

-- | Gather rows by non-negative indices @ixs@ (parallel primitive gathers on
gatherPhysical :: VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysical = gatherPhysicalWith True

-- | Gather rows sequentially (4-way unrolled ST gather, no nested sparks). Used
gatherPhysicalSeq :: VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysicalSeq = gatherPhysicalWith False

gatherPhysicalWith :: Bool -> VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysicalWith !allowPar ixs pa@(PhysicalArray !n vm st)
    | VU.null ixs = mkEmptyArray
    | vm == AllNull = mkAllNullArray (VU.length ixs)
    | otherwise =
        let !outLen = VU.length ixs
            !vm' = gatherValidity ixs vm
         in case vm' of
                AllNull -> mkAllNullArray outLen
                _ -> case st of
                    PrimitiveStorage pb ->
                        PhysicalArray
                            outLen
                            vm'
                            (PrimitiveStorage (gatherPrimBufferWith allowPar ixs pb))
                    PackedBytesStorage _ ->
                        mkDictionaryArray
                            vm'
                            (mkIndexVecWith allowPar n ixs)
                            (DictionaryProperties False False)
                            pa{arrayValidity = AllValid}
                    StructStorage children ->
                        PhysicalArray
                            outLen
                            vm'
                            (StructStorage (V.map (gatherPhysicalWith allowPar ixs) children))
                    UnionStorage (DenseUnion tags offs) children ->
                        PhysicalArray
                            outLen
                            vm'
                            ( UnionStorage
                                (DenseUnion (gatherTagVector ixs tags) (VU.unsafeBackpermute offs ixs))
                                children
                            )
                    UnionStorage (SparseUnion tags) children ->
                        PhysicalArray
                            outLen
                            vm'
                            ( UnionStorage
                                (SparseUnion (gatherTagVector ixs tags))
                                (V.map (gatherPhysicalWith allowPar ixs) children)
                            )
                    DictionaryStorage baseIxs props vals ->
                        let !newIxs = gatherIndexVectorWith allowPar ixs baseIxs
                         in PhysicalArray outLen vm' (DictionaryStorage newIxs props vals)
                    BroadcastStorage val1 ->
                        PhysicalArray outLen vm' (BroadcastStorage val1)
                    EmptyStorage ->
                        mkAllNullArray outLen
                    BoxedStorage arr ->
                        PhysicalArray
                            outLen
                            vm'
                            (BoxedStorage (newBoxedArray outLen (indexArray arr . VU.unsafeIndex ixs)))

-- | Gather rows where negative indices (@-1@) become nulls (0-filled /
gatherPhysicalWithSentinel :: VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysicalWithSentinel ixs pa
    | VU.null ixs = mkEmptyArray
    | otherwise =
        let !sentinelVm = gatherValidityWithSentinel ixs AllValid
         in gatherPhysicalWithSentinelVm True sentinelVm ixs pa

-- | Gather with sentinel indices, reusing a precomputed non-negative 'Bitmap'
gatherPhysicalWithSentinelBm ::
    VU.Vector Word8 -> VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysicalWithSentinelBm nonNegBm ixs pa
    | VU.null ixs = mkEmptyArray
    | otherwise =
        let !sentinelVm = mkValidityMask (BitSlice 0 (VU.length ixs) nonNegBm)
         in gatherPhysicalWithSentinelVm True sentinelVm ixs pa

-- | Gather with sentinel indices, reusing a precomputed sentinel 'ValidityMask'
gatherPhysicalWithSentinelVm ::
    Bool -> ValidityMask -> VU.Vector Int -> PhysicalArray -> PhysicalArray
gatherPhysicalWithSentinelVm !allowPar sentinelVm ixs pa@(PhysicalArray !_ vm _)
    | VU.null ixs = mkEmptyArray
    | otherwise =
        let !vm' = case vm of
                AllValid -> sentinelVm
                AllNull -> AllNull
                SomeValid _ _ -> case sentinelVm of
                    AllNull -> AllNull
                    _ -> gatherValidityWithSentinel ixs vm
         in gatherPhysicalWithSentinelMaskWith allowPar sentinelVm vm' ixs pa

gatherPhysicalWithSentinelMaskWith ::
    Bool ->
    ValidityMask ->
    ValidityMask ->
    VU.Vector Int ->
    PhysicalArray ->
    PhysicalArray
gatherPhysicalWithSentinelMaskWith !allowPar sentinelVm vm' ixs pa@(PhysicalArray !n _ st) =
    let !outLen = VU.length ixs
     in case vm' of
            AllNull -> mkAllNullArray outLen
            _ -> case st of
                PrimitiveStorage pb ->
                    PhysicalArray
                        outLen
                        vm'
                        (PrimitiveStorage (gatherPrimBufferSentinelWith allowPar ixs pb))
                PackedBytesStorage _ ->
                    mkDictionaryArray
                        vm'
                        (mkIndexVecSentinelWith allowPar n ixs)
                        (DictionaryProperties False False)
                        pa{arrayValidity = AllValid}
                StructStorage children ->
                    PhysicalArray
                        outLen
                        vm'
                        ( StructStorage
                            (V.map (gatherPhysicalWithSentinelVm allowPar sentinelVm ixs) children)
                        )
                UnionStorage (DenseUnion tags offs) children ->
                    let !o0 = if VU.null offs then 0 else VU.unsafeIndex offs 0
                        !offs' =
                            if allowPar
                                then parGatherSentinelUnboxed o0 offs ixs
                                else seqGatherSentinelUnboxed o0 offs ixs
                     in PhysicalArray
                            outLen
                            vm'
                            ( UnionStorage
                                (DenseUnion (gatherTagVectorSentinelWith allowPar ixs tags) offs')
                                children
                            )
                UnionStorage (SparseUnion tags) children ->
                    PhysicalArray
                        outLen
                        vm'
                        ( UnionStorage
                            (SparseUnion (gatherTagVectorSentinelWith allowPar ixs tags))
                            (V.map (gatherPhysicalWithSentinelVm allowPar sentinelVm ixs) children)
                        )
                DictionaryStorage baseIxs props vals ->
                    let !newIxs = gatherIndexVectorSentinelWith allowPar ixs baseIxs
                     in PhysicalArray outLen vm' (DictionaryStorage newIxs props vals)
                BroadcastStorage val1 ->
                    PhysicalArray outLen vm' (BroadcastStorage val1)
                EmptyStorage ->
                    mkAllNullArray outLen
                BoxedStorage arr ->
                    PhysicalArray
                        outLen
                        vm'
                        ( BoxedStorage $
                            newBoxedArray outLen $ \i ->
                                let !r = VU.unsafeIndex ixs i
                                 in if r < 0 then nullSlotAny else indexArray arr r
                        )

parGatherUnboxed :: (VU.Unbox a) => VU.Vector a -> VU.Vector Int -> VU.Vector a
parGatherUnboxed v ixs =
    parGenerateUnboxedST parThreshold (VU.length ixs) $ \mv !lo !hi ->
        let !len = hi - lo
            !len4 = len - 3
            go4 !j
                | j < len4 = do
                    let !k = lo + j
                        !x0 = VU.unsafeIndex v (VU.unsafeIndex ixs k)
                        !x1 = VU.unsafeIndex v (VU.unsafeIndex ixs (k + 1))
                        !x2 = VU.unsafeIndex v (VU.unsafeIndex ixs (k + 2))
                        !x3 = VU.unsafeIndex v (VU.unsafeIndex ixs (k + 3))
                    VUM.unsafeWrite mv j x0
                    VUM.unsafeWrite mv (j + 1) x1
                    VUM.unsafeWrite mv (j + 2) x2
                    VUM.unsafeWrite mv (j + 3) x3
                    go4 (j + 4)
                | otherwise = go1 j
            go1 !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (VU.unsafeIndex v (VU.unsafeIndex ixs (lo + j)))
                    go1 (j + 1)
         in go4 0
{-# INLINE parGatherUnboxed #-}

seqGatherUnboxed :: (VU.Unbox a) => VU.Vector a -> VU.Vector Int -> VU.Vector a
seqGatherUnboxed v ixs = VU.create $ do
    let !len = VU.length ixs
        !len4 = len - 3
    mv <- VUM.unsafeNew len
    let go4 !j
            | j < len4 = do
                let !x0 = VU.unsafeIndex v (VU.unsafeIndex ixs j)
                    !x1 = VU.unsafeIndex v (VU.unsafeIndex ixs (j + 1))
                    !x2 = VU.unsafeIndex v (VU.unsafeIndex ixs (j + 2))
                    !x3 = VU.unsafeIndex v (VU.unsafeIndex ixs (j + 3))
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (VU.unsafeIndex v (VU.unsafeIndex ixs j))
                go1 (j + 1)
    go4 0
    pure mv
{-# INLINE seqGatherUnboxed #-}

gatherPrimBufferWith ::
    Bool -> VU.Vector Int -> PrimitiveBuffer -> PrimitiveBuffer
gatherPrimBufferWith !allowPar ixs =
    let g :: (VU.Unbox a) => VU.Vector a -> VU.Vector a
        g v = if allowPar then parGatherUnboxed v ixs else seqGatherUnboxed v ixs
        {-# INLINE g #-}
     in \case
            PrimI8 v -> PrimI8 (g v)
            PrimI16 v -> PrimI16 (g v)
            PrimI32 v -> PrimI32 (g v)
            PrimI64 v -> PrimI64 (g v)
            PrimU8 v -> PrimU8 (g v)
            PrimU16 v -> PrimU16 (g v)
            PrimU32 v -> PrimU32 (g v)
            PrimU64 v -> PrimU64 (g v)
            PrimF32 v -> PrimF32 (g v)
            PrimF64 v -> PrimF64 (g v)
            PrimBit bs -> PrimBit (gatherBits ixs bs)

parGatherSentinelUnboxed ::
    (VU.Unbox a) => a -> VU.Vector a -> VU.Vector Int -> VU.Vector a
parGatherSentinelUnboxed !z v ixs =
    parGenerateUnboxedST parThreshold (VU.length ixs) $ \mv !lo !hi ->
        let !len = hi - lo
            !len4 = len - 3
            atSent !r = if r < 0 then z else VU.unsafeIndex v r
            {-# INLINE atSent #-}
            go4 !j
                | j < len4 = do
                    let !k = lo + j
                        !x0 = atSent (VU.unsafeIndex ixs k)
                        !x1 = atSent (VU.unsafeIndex ixs (k + 1))
                        !x2 = atSent (VU.unsafeIndex ixs (k + 2))
                        !x3 = atSent (VU.unsafeIndex ixs (k + 3))
                    VUM.unsafeWrite mv j x0
                    VUM.unsafeWrite mv (j + 1) x1
                    VUM.unsafeWrite mv (j + 2) x2
                    VUM.unsafeWrite mv (j + 3) x3
                    go4 (j + 4)
                | otherwise = go1 j
            go1 !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (atSent (VU.unsafeIndex ixs (lo + j)))
                    go1 (j + 1)
         in go4 0
{-# INLINE parGatherSentinelUnboxed #-}

seqGatherSentinelUnboxed ::
    (VU.Unbox a) => a -> VU.Vector a -> VU.Vector Int -> VU.Vector a
seqGatherSentinelUnboxed !z v ixs = VU.create $ do
    let !len = VU.length ixs
        !len4 = len - 3
        atSent !r = if r < 0 then z else VU.unsafeIndex v r
        {-# INLINE atSent #-}
    mv <- VUM.unsafeNew len
    let go4 !j
            | j < len4 = do
                let !x0 = atSent (VU.unsafeIndex ixs j)
                    !x1 = atSent (VU.unsafeIndex ixs (j + 1))
                    !x2 = atSent (VU.unsafeIndex ixs (j + 2))
                    !x3 = atSent (VU.unsafeIndex ixs (j + 3))
                VUM.unsafeWrite mv j x0
                VUM.unsafeWrite mv (j + 1) x1
                VUM.unsafeWrite mv (j + 2) x2
                VUM.unsafeWrite mv (j + 3) x3
                go4 (j + 4)
            | otherwise = go1 j
        go1 !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite mv j (atSent (VU.unsafeIndex ixs j))
                go1 (j + 1)
    go4 0
    pure mv
{-# INLINE seqGatherSentinelUnboxed #-}

gatherPrimBufferSentinelWith ::
    Bool -> VU.Vector Int -> PrimitiveBuffer -> PrimitiveBuffer
gatherPrimBufferSentinelWith !allowPar ixs =
    let gatherSent :: (VU.Unbox a) => a -> VU.Vector a -> VU.Vector a
        gatherSent !z v =
            if allowPar
                then parGatherSentinelUnboxed z v ixs
                else seqGatherSentinelUnboxed z v ixs
        {-# INLINE gatherSent #-}
     in \case
            PrimI8 v -> PrimI8 (gatherSent 0 v)
            PrimI16 v -> PrimI16 (gatherSent 0 v)
            PrimI32 v -> PrimI32 (gatherSent 0 v)
            PrimI64 v -> PrimI64 (gatherSent 0 v)
            PrimU8 v -> PrimU8 (gatherSent 0 v)
            PrimU16 v -> PrimU16 (gatherSent 0 v)
            PrimU32 v -> PrimU32 (gatherSent 0 v)
            PrimU64 v -> PrimU64 (gatherSent 0 v)
            PrimF32 v -> PrimF32 (gatherSent 0 v)
            PrimF64 v -> PrimF64 (gatherSent 0 v)
            PrimBit bs -> PrimBit (gatherBits ixs bs)

gatherIndexVectorWith :: Bool -> VU.Vector Int -> IndexVector -> IndexVector
gatherIndexVectorWith !allowPar ixs (Indices32 v) =
    Indices32 (if allowPar then parGatherUnboxed v ixs else seqGatherUnboxed v ixs)
gatherIndexVectorWith !allowPar ixs (Indices64 v) =
    Indices64 (if allowPar then parGatherUnboxed v ixs else seqGatherUnboxed v ixs)

gatherIndexVectorSentinelWith ::
    Bool -> VU.Vector Int -> IndexVector -> IndexVector
gatherIndexVectorSentinelWith !allowPar ixs (Indices32 v) =
    Indices32
        ( if allowPar
            then parGatherSentinelUnboxed 0 v ixs
            else seqGatherSentinelUnboxed 0 v ixs
        )
gatherIndexVectorSentinelWith !allowPar ixs (Indices64 v) =
    Indices64
        ( if allowPar
            then parGatherSentinelUnboxed 0 v ixs
            else seqGatherSentinelUnboxed 0 v ixs
        )

gatherTagVector :: VU.Vector Int -> TagVector -> TagVector
gatherTagVector ixs (TwoWayTags bs) = TwoWayTags (gatherBits ixs bs)
gatherTagVector ixs (MultiWayTags v) = MultiWayTags (VU.unsafeBackpermute v ixs)

gatherTagVectorSentinelWith :: Bool -> VU.Vector Int -> TagVector -> TagVector
gatherTagVectorSentinelWith !allowPar ixs (TwoWayTags bs) =
    TwoWayTags (gatherBitsMaxZeroWith allowPar ixs bs)
gatherTagVectorSentinelWith !allowPar ixs (MultiWayTags v) =
    let !t0 = if VU.null v then 0 else VU.unsafeIndex v 0
     in MultiWayTags
            ( if allowPar
                then parGatherSentinelUnboxed t0 v ixs
                else seqGatherSentinelUnboxed t0 v ixs
            )

gatherBitsMaxZeroWith :: Bool -> VU.Vector Int -> BitSlice -> BitSlice
gatherBitsMaxZeroWith !allowPar ixs bs
    | n <= 0 = BitSlice 0 0 VU.empty
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
            !bsLen = bitLength bs
            mkByte !b =
                let !base = b `unsafeShiftL` 3
                    !lim = min 8 (n - base)
                    go !k !acc
                        | k >= lim = acc
                        | otherwise =
                            let !r = max 0 (VU.unsafeIndex ixs (base + k))
                                !acc' =
                                    if r < bsLen && testBitSlice bs r
                                        then setBit acc k
                                        else acc
                             in go (k + 1) acc'
                 in go 0 (0 :: Word8)
            !bytes
                | allowPar && n >= parThreshold =
                    parGenerateUnboxedST (max 1 (parThreshold `unsafeShiftR` 3)) nBytes $ \mv !lo !hi ->
                        let fill !b
                                | b >= hi = pure ()
                                | otherwise = VUM.unsafeWrite mv (b - lo) (mkByte b) >> fill (b + 1)
                         in fill lo
                | otherwise = VU.generate nBytes mkByte
         in BitSlice 0 n bytes
  where
    !n = VU.length ixs

-- | L3 cache working-set budget (8 MiB): random gathers from sources at or
l3WorkingSetBudget :: Int
l3WorkingSetBudget = 8 * 1024 * 1024

-- | Approximate byte size of the source buffer randomly indexed during a
sourceWorkingSetBytes :: PhysicalArray -> Int
sourceWorkingSetBytes (PhysicalArray !n _ st) = case st of
    PrimitiveStorage pb -> case pb of
        PrimI8 _ -> n
        PrimU8 _ -> n
        PrimI16 _ -> n * 2
        PrimU16 _ -> n * 2
        PrimI32 _ -> n * 4
        PrimU32 _ -> n * 4
        PrimF32 _ -> n * 4
        PrimI64 _ -> n * 8
        PrimU64 _ -> n * 8
        PrimF64 _ -> n * 8
        PrimBit _ -> (n + 7) `div` 8
    DictionaryStorage ixs _ _ -> case ixs of
        Indices32 _ -> n * 4
        Indices64 _ -> n * 8
    PackedBytesStorage _ -> 0
    BroadcastStorage _ -> 0
    EmptyStorage -> 0
    StructStorage cs -> V.sum (V.map sourceWorkingSetBytes cs)
    UnionStorage _ cs -> n + V.sum (V.map sourceWorkingSetBytes cs)
    BoxedStorage _ -> n * 8

-- | Expand a 'BroadcastStorage' to flat storage of the same length.
expandBroadcast :: PhysicalArray -> PhysicalArray
expandBroadcast (PhysicalArray !n vm (BroadcastStorage val1)) =
    let !gathered = gatherPhysical (VU.replicate n 0) val1{arrayValidity = AllValid}
        !flat = materializeWrappers (mkPhysicalArray n vm (arrayStorage gathered))
     in flat
expandBroadcast pa = pa

-- | Unwrap 'BroadcastStorage' and 'DictionaryStorage' into flat storage. O(1)
materializeWrappers :: PhysicalArray -> PhysicalArray
materializeWrappers pa@(PhysicalArray !n vm st) = case st of
    BroadcastStorage{} -> expandBroadcast pa
    DictionaryStorage ixs _ vals ->
        let !flatIxs = case ixs of
                Indices32 v -> VU.map fromIntegral v
                Indices64 v -> VU.map fromIntegral v
         in case arrayStorage vals of
                PackedBytesStorage pb ->
                    mkPhysicalArray n vm (PackedBytesStorage (compactPackedBytes n vm flatIxs pb))
                _ ->
                    let !gathered = gatherPhysical flatIxs vals
                     in mkPhysicalArray n vm (arrayStorage (materializeWrappers gathered))
    _ -> pa
{-# INLINE materializeWrappers #-}

-- | Materialize wrapper storages and deeply compact sliced buffers (primitives,
compactPhysical :: PhysicalArray -> PhysicalArray
compactPhysical (PhysicalArray !n vm (DictionaryStorage ixs _ vals)) =
    let !vm' = compactValidity vm
        !flatIxs = case ixs of
            Indices32 v -> VU.map fromIntegral v
            Indices64 v -> VU.map fromIntegral v
     in case arrayStorage vals of
            PackedBytesStorage pb ->
                let !compacted = compactPackedBytes n vm' flatIxs pb
                 in mkPhysicalArray n vm' (PackedBytesStorage compacted)
            _ ->
                let !gathered = gatherPhysical flatIxs vals
                 in mkPhysicalArray n vm' (arrayStorage (compactPhysical gathered))
compactPhysical (PhysicalArray !n vm (BroadcastStorage val1)) =
    expandBroadcast (PhysicalArray n (compactValidity vm) (BroadcastStorage val1))
compactPhysical (PhysicalArray !n vm (PrimitiveStorage pb)) =
    mkPhysicalArray n (compactValidity vm) (PrimitiveStorage (compactPrimBuffer pb))
compactPhysical
    pa@( PhysicalArray
            !n
            vm
            (PackedBytesStorage (PackedBytes src@(TA.ByteArray ba#) offs))
        )
        | n <= 0 = pa
        | otherwise =
            let !vm' = compactValidity vm
                !base0 = byteOffsetAt offs 0
                !spanLen = byteOffsetAt offs n - base0
                !bufSize = I# (sizeofByteArray# ba#)
             in if base0 == 0 && spanLen >= (bufSize * 3) `div` 4
                    then
                        mkPhysicalArray
                            n
                            vm'
                            (PackedBytesStorage (PackedBytes src (compactByteOffsets offs)))
                    else
                        let !compacted = runST $ do
                                marr <- TA.new (max 1 spanLen)
                                offsM <- VUM.unsafeNew (n + 1)
                                VUM.unsafeWrite offsM 0 (0 :: Int)
                                when (spanLen > 0) $ TA.copyI spanLen marr 0 src base0
                                forM_ [1 .. n] $ \i ->
                                    VUM.unsafeWrite offsM i (byteOffsetAt offs i - base0)
                                farr <- TA.unsafeFreeze marr
                                foffs <- VU.unsafeFreeze offsM
                                pure (mkPackedBytes farr foffs)
                         in mkPhysicalArray n vm' (PackedBytesStorage compacted)
compactPhysical (PhysicalArray !n vm (StructStorage children)) =
    mkPhysicalArray
        n
        (compactValidity vm)
        (StructStorage (V.map compactPhysical children))
compactPhysical (PhysicalArray !n vm (UnionStorage (DenseUnion tags offs) children)) =
    let !vm' = compactValidity vm
     in mkPhysicalArray
            n
            vm'
            (compactDenseUnion n vm' (compactTagVector tags) offs children)
compactPhysical (PhysicalArray !n vm (UnionStorage (SparseUnion tags) children)) =
    mkPhysicalArray
        n
        (compactValidity vm)
        ( UnionStorage
            (SparseUnion (compactTagVector tags))
            (V.map compactPhysical children)
        )
compactPhysical (PhysicalArray !n vm st) =
    mkPhysicalArray n (compactValidity vm) st

compactValidity :: ValidityMask -> ValidityMask
compactValidity AllValid = AllValid
compactValidity AllNull = AllNull
compactValidity (SomeValid bs nc) = SomeValid (compactBits bs) nc

compactPrimBuffer :: PrimitiveBuffer -> PrimitiveBuffer
compactPrimBuffer = \case
    PrimI8 v -> PrimI8 (VU.force v)
    PrimI16 v -> PrimI16 (VU.force v)
    PrimI32 v -> PrimI32 (VU.force v)
    PrimI64 v -> PrimI64 (VU.force v)
    PrimU8 v -> PrimU8 (VU.force v)
    PrimU16 v -> PrimU16 (VU.force v)
    PrimU32 v -> PrimU32 (VU.force v)
    PrimU64 v -> PrimU64 (VU.force v)
    PrimF32 v -> PrimF32 (VU.force v)
    PrimF64 v -> PrimF64 (VU.force v)
    PrimBit bs -> PrimBit (compactBits bs)

compactByteOffsets :: ByteOffsets -> ByteOffsets
compactByteOffsets (Offsets32 v) = Offsets32 (VU.force v)
compactByteOffsets (Offsets64 v) = Offsets64 (VU.force v)

compactTagVector :: TagVector -> TagVector
compactTagVector (TwoWayTags bs) = TwoWayTags (compactBits bs)
compactTagVector (MultiWayTags v) = MultiWayTags (VU.force v)

compactDenseUnion ::
    Int ->
    ValidityMask ->
    TagVector ->
    VU.Vector Int32 ->
    V.Vector PhysicalArray ->
    PhysicalStorage
compactDenseUnion !n vm tags offs children =
    let !nBranches = V.length children
        (!newOffs, !branchIxs) = runST $ do
            counts <- VUM.replicate nBranches (0 :: Int)
            -- Count referenced elements per branch
            let countLoop !i
                    | i >= n = pure ()
                    | otherwise = do
                        when (validityIsValidAt vm i) $ do
                            let !b = tagAt tags i
                            c <- VUM.unsafeRead counts b
                            VUM.unsafeWrite counts b (c + 1)
                        countLoop (i + 1)
            countLoop 0
            -- Allocate per-branch gather index vectors and write positions
            ixVecs <- V.generateM nBranches $ \b -> do
                c <- VUM.unsafeRead counts b
                VUM.unsafeNew c
            writePos <- VUM.replicate nBranches (0 :: Int)
            offsM <- VUM.unsafeNew n
            let fillLoop !i
                    | i >= n = pure ()
                    | not (validityIsValidAt vm i) = do
                        VUM.unsafeWrite offsM i (0 :: Int32)
                        fillLoop (i + 1)
                    | otherwise = do
                        let !b = tagAt tags i
                            !oldChildIdx = fromIntegral (VU.unsafeIndex offs i)
                        pos <- VUM.unsafeRead writePos b
                        VUM.unsafeWrite (ixVecs V.! b) pos oldChildIdx
                        VUM.unsafeWrite offsM i (fromIntegral pos :: Int32)
                        VUM.unsafeWrite writePos b (pos + 1)
                        fillLoop (i + 1)
            fillLoop 0
            foffs <- VU.unsafeFreeze offsM
            fIxs <- V.mapM VU.unsafeFreeze ixVecs
            pure (foffs, fIxs)
        !newChildren =
            V.generate nBranches $ \b ->
                gatherPhysical (branchIxs V.! b) (children V.! b)
     in UnionStorage (DenseUnion tags newOffs) newChildren

compactPackedBytes ::
    Int -> ValidityMask -> VU.Vector Int -> PackedBytes -> PackedBytes
compactPackedBytes !n vm ixs pb = runST $ do
    let !totalBytes =
            let go !i !acc
                    | i >= n = acc
                    | not (validityIsValidAt vm i) = go (i + 1) acc
                    | otherwise =
                        let (_, _, l) = packedBytesSlice pb (VU.unsafeIndex ixs i)
                         in go (i + 1) (acc + l)
             in go 0 0
    marr <- TA.new (max 1 totalBytes)
    offsM <- VUM.unsafeNew (n + 1)
    VUM.unsafeWrite offsM 0 (0 :: Int)
    let go !i !pos
            | i >= n = pure ()
            | not (validityIsValidAt vm i) = do
                VUM.unsafeWrite offsM (i + 1) pos
                go (i + 1) pos
            | otherwise = do
                let (!src, !o, !l) = packedBytesSlice pb (VU.unsafeIndex ixs i)
                when (l > 0) $ TA.copyI l marr pos src o
                let !pos' = pos + l
                VUM.unsafeWrite offsM (i + 1) pos'
                go (i + 1) pos'
    go 0 0
    farr <- TA.unsafeFreeze marr
    foffs <- VU.unsafeFreeze offsM
    pure (mkPackedBytes farr foffs)

-- | Concatenate compatible 'PhysicalArray' chunks into one contiguous array.
concatPhysical :: [PhysicalArray] -> PhysicalArray
concatPhysical [] = mkEmptyArray
concatPhysical [a] = a
concatPhysical arrays =
    let !nonEmpty = filter (\a -> arrayLength a > 0) arrays
        !total = sum (map arrayLength nonEmpty)
        !vm = concatValidityMasks [(arrayLength a, arrayValidity a) | a <- nonEmpty]
     in if total <= 0
            then mkEmptyArray
            else case vm of
                AllNull -> mkAllNullArray total
                _ ->
                    let !normalized = map normalizeChunk nonEmpty
                     in case findPrototype normalized of
                            Nothing -> mkAllNullArray total
                            Just proto ->
                                mkPhysicalArray total vm (concatByProto proto normalized)
  where
    normalizeChunk a = case arrayStorage a of
        BroadcastStorage _ -> expandBroadcast a
        DictionaryStorage{} -> compactPhysical a
        _ -> a
    findPrototype [] = Nothing
    findPrototype (a : rest) = case arrayStorage a of
        EmptyStorage -> findPrototype rest
        st -> Just st

concatByProto :: PhysicalStorage -> [PhysicalArray] -> PhysicalStorage
concatByProto proto chunks = case proto of
    PrimitiveStorage pb -> PrimitiveStorage (concatPrimBuffers pb chunks)
    PackedBytesStorage _ -> PackedBytesStorage (concatPackedBytes chunks)
    StructStorage cs ->
        let !nFields = V.length cs
         in StructStorage $ V.generate nFields $ \f ->
                concatPhysical
                    [ case arrayStorage a of
                        StructStorage fs -> fs V.! f
                        EmptyStorage -> mkAllNullArray (arrayLength a)
                        _ -> error "concatPhysical: mismatched StructStorage chunk"
                    | a <- chunks
                    ]
    BoxedStorage _ ->
        let !total = sum (map arrayLength chunks)
         in BoxedStorage $ runST $ do
                marr <- newArray total nullSlotAny
                let copyChunks !_ [] = pure ()
                    copyChunks !pos (a : rest) = do
                        let !len = arrayLength a
                        case arrayStorage a of
                            BoxedStorage arr ->
                                forM_ [0 .. len - 1] $ \i ->
                                    writeArray marr (pos + i) (indexArray arr i)
                            EmptyStorage -> pure ()
                            _ -> error "concatPhysical: mismatched BoxedStorage chunk"
                        copyChunks (pos + len) rest
                copyChunks 0 chunks
                unsafeFreezeArray marr
    UnionStorage (DenseUnion _ _) cs ->
        concatDenseUnions (V.length cs) chunks
    UnionStorage (SparseUnion _) cs ->
        concatSparseUnions (V.length cs) chunks
    EmptyStorage -> EmptyStorage
    _ -> error "concatPhysical: unnormalized wrapper storage"

concatPrimBuffers :: PrimitiveBuffer -> [PhysicalArray] -> PrimitiveBuffer
concatPrimBuffers proto chunks = case proto of
    PrimI8 _ ->
        PrimI8
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimI8 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimI16 _ ->
        PrimI16
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimI16 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimI32 _ ->
        PrimI32
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimI32 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimI64 _ ->
        PrimI64
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimI64 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimU8 _ ->
        PrimU8
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimU8 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimU16 _ ->
        PrimU16
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimU16 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimU32 _ ->
        PrimU32
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimU32 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimU64 _ ->
        PrimU64
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimU64 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimF32 _ ->
        PrimF32
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimF32 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimF64 _ ->
        PrimF64
            ( VU.concat
                [ case arrayStorage a of
                    PrimitiveStorage (PrimF64 v) -> v
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> err
                | a <- chunks
                ]
            )
    PrimBit _ ->
        PrimBit $
            concatBits
                [ case arrayStorage a of
                    PrimitiveStorage (PrimBit bs) -> bs
                    EmptyStorage -> BitSlice 0 (arrayLength a) (VU.replicate ((arrayLength a + 7) `div` 8) 0)
                    _ -> err
                | a <- chunks
                ]
  where
    err = error "concatPhysical: mismatched PrimitiveStorage chunk"

concatPackedBytes :: [PhysicalArray] -> PackedBytes
concatPackedBytes chunks = runST $ do
    let !totalRows = sum (map arrayLength chunks)
        chunkSpan a = case arrayStorage a of
            PackedBytesStorage (PackedBytes _ offs) ->
                let !n = arrayLength a
                 in if n <= 0 then 0 else byteOffsetAt offs n - byteOffsetAt offs 0
            EmptyStorage -> 0
            _ -> error "concatPhysical: mismatched PackedBytesStorage chunk"
        !totalBytes = sum (map chunkSpan chunks)
    marr <- TA.new (max 1 totalBytes)
    offsM <- VUM.unsafeNew (totalRows + 1)
    VUM.unsafeWrite offsM 0 (0 :: Int)
    let go !_ !_ [] = pure ()
        go !bBase !rBase (a : rest) = do
            let !n = arrayLength a
            case arrayStorage a of
                PackedBytesStorage (PackedBytes src offs) | n > 0 -> do
                    let !base0 = byteOffsetAt offs 0
                        !spanLen = byteOffsetAt offs n - base0
                    when (spanLen > 0) $ TA.copyI spanLen marr bBase src base0
                    forM_ [1 .. n] $ \i ->
                        VUM.unsafeWrite offsM (rBase + i) (bBase + (byteOffsetAt offs i - base0))
                    go (bBase + spanLen) (rBase + n) rest
                PackedBytesStorage _ ->
                    go bBase rBase rest
                EmptyStorage -> do
                    forM_ [1 .. n] $ \i -> VUM.unsafeWrite offsM (rBase + i) bBase
                    go bBase (rBase + n) rest
                _ -> error "concatPhysical: mismatched PackedBytesStorage chunk"
    go 0 0 chunks
    farr <- TA.unsafeFreeze marr
    foffs <- VU.unsafeFreeze offsM
    pure (mkPackedBytes farr foffs)

concatDenseUnions :: Int -> [PhysicalArray] -> PhysicalStorage
concatDenseUnions !nBranches rawChunks =
    let
        -- Compact any sliced DenseUnion chunk whose child arrays exceed its row
        chunks = map maybeCompactChunk rawChunks
        maybeCompactChunk a@(PhysicalArray !len vm (UnionStorage (DenseUnion tags offs) cs))
            | V.sum (V.map arrayLength cs) > len =
                mkPhysicalArray len vm (compactDenseUnion len vm tags offs cs)
            | otherwise = a
        maybeCompactChunk a = a
        mergedChildren =
            V.generate nBranches $ \b ->
                concatPhysical
                    [ case arrayStorage a of
                        UnionStorage (DenseUnion _ _) cs -> cs V.! b
                        EmptyStorage -> mkEmptyArray
                        _ -> error "concatPhysical: mismatched DenseUnion chunk"
                    | a <- chunks
                    ]
        -- Rebase dense offsets per chunk per branch
        childBases =
            scanl
                (V.zipWith (+))
                (V.replicate nBranches (0 :: Int32))
                [ case arrayStorage a of
                    UnionStorage (DenseUnion _ _) cs -> V.map (fromIntegral . arrayLength) cs
                    EmptyStorage -> V.replicate nBranches 0
                    _ -> error "concatPhysical: mismatched DenseUnion chunk"
                | a <- chunks
                ]
        allTags =
            concatTagVectors
                [ case arrayStorage a of
                    UnionStorage (DenseUnion t _) _ -> t
                    EmptyStorage -> MultiWayTags (VU.replicate (arrayLength a) 0)
                    _ -> error "concatPhysical: mismatched DenseUnion chunk"
                | a <- chunks
                ]
        allOffs =
            VU.concat
                [ case arrayStorage a of
                    UnionStorage (DenseUnion t o) _ ->
                        VU.imap (\i offVal -> offVal + (bases V.! tagAt t i)) o
                    EmptyStorage -> VU.replicate (arrayLength a) 0
                    _ -> error "concatPhysical: mismatched DenseUnion chunk"
                | (a, bases) <- zip chunks childBases
                ]
     in
        UnionStorage (DenseUnion allTags allOffs) mergedChildren

concatSparseUnions :: Int -> [PhysicalArray] -> PhysicalStorage
concatSparseUnions !nBranches chunks =
    let mergedChildren =
            V.generate nBranches $ \b ->
                concatPhysical
                    [ case arrayStorage a of
                        UnionStorage (SparseUnion _) cs -> cs V.! b
                        EmptyStorage -> mkAllNullArray (arrayLength a)
                        _ -> error "concatPhysical: mismatched SparseUnion chunk"
                    | a <- chunks
                    ]
        allTags =
            concatTagVectors
                [ case arrayStorage a of
                    UnionStorage (SparseUnion t) _ -> t
                    EmptyStorage -> MultiWayTags (VU.replicate (arrayLength a) 0)
                    _ -> error "concatPhysical: mismatched SparseUnion chunk"
                | a <- chunks
                ]
     in UnionStorage (SparseUnion allTags) mergedChildren

tagAt :: TagVector -> Int -> Int
tagAt (TwoWayTags bs) i = if testBitSlice bs i then 1 else 0
tagAt (MultiWayTags v) i = fromIntegral (VU.unsafeIndex v i)

concatTagVectors :: [TagVector] -> TagVector
concatTagVectors ts
    | all isTwoWay ts = TwoWayTags (concatBits [bs | TwoWayTags bs <- ts])
    | otherwise = MultiWayTags (VU.concat [toW8 t | t <- ts])
  where
    isTwoWay (TwoWayTags _) = True
    isTwoWay _ = False
    toW8 (MultiWayTags v) = v
    toW8 (TwoWayTags bs) = VU.generate (bitLength bs) (\i -> if testBitSlice bs i then 1 else 0)

-- | Deeply force physical buffers and BoxedStorage WHNF spines (unconditionally
forcePhysical :: PhysicalArray -> ()
forcePhysical (PhysicalArray !_ vm st) = forceValidity vm `pseq` forceStorage st

forceValidity :: ValidityMask -> ()
forceValidity AllValid = ()
forceValidity AllNull = ()
forceValidity (SomeValid (BitSlice !_ !_ !bs) !_) = bs `pseq` ()

forceStorage :: PhysicalStorage -> ()
forceStorage = \case
    PrimitiveStorage pb -> case pb of
        PrimI8 !v -> v `pseq` ()
        PrimI16 !v -> v `pseq` ()
        PrimI32 !v -> v `pseq` ()
        PrimI64 !v -> v `pseq` ()
        PrimU8 !v -> v `pseq` ()
        PrimU16 !v -> v `pseq` ()
        PrimU32 !v -> v `pseq` ()
        PrimU64 !v -> v `pseq` ()
        PrimF32 !v -> v `pseq` ()
        PrimF64 !v -> v `pseq` ()
        PrimBit (BitSlice !_ !_ !bs) -> bs `pseq` ()
    PackedBytesStorage (PackedBytes !_ offs) -> offs `pseq` ()
    StructStorage cs -> V.foldl' (\() c -> forcePhysical c) () cs
    UnionStorage _ cs -> V.foldl' (\() c -> forcePhysical c) () cs
    DictionaryStorage ixs _ vals -> ixs `pseq` forcePhysical vals
    BroadcastStorage val1 -> forcePhysical val1
    EmptyStorage -> ()
    BoxedStorage arr ->
        let !n = sizeofArray arr
            go !i
                | i >= n = ()
                | otherwise = indexArray arr i `pseq` go (i + 1)
         in go 0
