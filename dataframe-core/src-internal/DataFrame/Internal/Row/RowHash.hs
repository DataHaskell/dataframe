{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure parallel row-hash kernels feeding grouping and joins over
module DataFrame.Internal.Row.RowHash (
    computeRowHashes,
    computeRowHashesWith,
    hashRowRange,
    PreparedHashCol,
    FastSingleHash (..),
    prepareHashCols,
    fastSingleHash,
    hashPreparedRange,
    parRowHashThreshold,
) where

import Control.Monad (when)
import Control.Monad.ST (ST)
import Data.Int (Int32)
import qualified Data.Text.Array as A
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import DataFrame.Internal.Algorithms.Hash (
    fnvOffset,
    mixBytes,
    mixDouble,
    mixInt,
    mixShow,
    nullSalt,
 )
import DataFrame.Internal.Column.Base (Column (..))
import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    testBitSlice,
    validityIsValidAt,
 )
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    indexLogical,
 )
import DataFrame.Internal.Column.Physical (
    ByteOffsets (..),
    DictionaryProperties (..),
    IndexVector (..),
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    byteOffsetAt,
    indexVecAt,
    packedBytesSlice,
    primI64ToIntVec,
 )
import DataFrame.Internal.Control.Parallel (parGenerateUnboxedST)

-- | Unboxed single-key hash source for zero-allocation streaming join probes.
data FastSingleHash
    = SingleIntHash !(VU.Vector Int)
    | SingleDict32Hash !(VU.Vector Int32) !Int !(VU.Vector Int)
    | SingleContig32Hash !A.Array !(VU.Vector Int32)

-- | Extract a zero-allocation unboxed hash source when probing on one column.
fastSingleHash :: [PreparedHashCol] -> Maybe FastSingleHash
fastSingleHash [DictHashedCol (Indices32 s) dictSize dictHashes] =
    Just (SingleDict32Hash s dictSize dictHashes)
fastSingleHash
    [ RawHashCol (Column lt (PhysicalArray _ AllValid (PrimitiveStorage (PrimI64 v))))
        ]
        | isPrimIntOrNullable lt = Just (SingleIntHash (primI64ToIntVec v))
fastSingleHash
    [ RawHashCol
            ( Column
                    lt
                    (PhysicalArray _ AllValid (PackedBytesStorage (PackedBytes arr (Offsets32 ov))))
                )
        ]
        | isTextOrNullable lt = Just (SingleContig32Hash arr ov)
fastSingleHash _ = Nothing

isPrimIntOrNullable :: LogicalType a -> Bool
isPrimIntOrNullable (LPrimitive _) = True
isPrimIntOrNullable (LNullable (LPrimitive _)) = True
isPrimIntOrNullable _ = False

isTextOrNullable :: LogicalType a -> Bool
isTextOrNullable LText = True
isTextOrNullable (LNullable LText) = True
isTextOrNullable _ = False

-- | Pre-classified column with optional precomputed dictionary UTF-8 hashes.
data PreparedHashCol
    = DictHashedCol !IndexVector !Int !(VU.Vector Int)
    | RawHashCol !Column

-- | Share small and medium dictionary hash tables across parallel chunks.
prepareHashCols :: Bool -> Int -> [Column] -> [PreparedHashCol]
prepareHashCols _ _ [] = []
prepareHashCols useDictCodes totalRows cols = map prepOne cols
  where
    prepOne col@(Column _ (PhysicalArray _ AllValid (DictionaryStorage ixs props vals)))
        | not (useDictCodes && dictionaryIsUnique props)
        , PackedBytesStorage (PackedBytes arr offs) <- arrayStorage vals
        , let !dictSize = arrayLength vals
        , dictSize > 0 && dictSize * 2 <= totalRows =
            let !dictHashes =
                    parGenerateUnboxedST parRowHashThreshold dictSize $ \mv !lo !hi ->
                        let fill !r
                                | r >= hi = pure ()
                                | otherwise = do
                                    let !o = byteOffsetAt offs r
                                        !l = byteOffsetAt offs (r + 1) - o
                                    VUM.unsafeWrite mv (r - lo) (mixBytes fnvOffset arr o l)
                                    fill (r + 1)
                         in fill lo
             in DictHashedCol ixs dictSize dictHashes
    prepOne col = RawHashCol col

hashPreparedRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> [PreparedHashCol] -> ST s ()
hashPreparedRange _ mv _ _ [] = VUM.set mv fnvOffset
hashPreparedRange useDictCodes mv lo hi (p0 : rest) = do
    case p0 of
        DictHashedCol ixs dictSize dictHashes ->
            seedPrecomputedDict mv lo hi ixs dictSize dictHashes
        RawHashCol c0 -> seedColumnRange useDictCodes mv lo hi c0
    mapM_ mixRest rest
  where
    mixRest (DictHashedCol ixs dictSize dictHashes) =
        mixPrecomputedDict mv lo hi ixs dictSize dictHashes
    mixRest (RawHashCol c) =
        mixColumnRange useDictCodes mv lo hi c

mixPrecomputedDict ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    IndexVector ->
    Int ->
    VU.Vector Int ->
    ST s ()
mixPrecomputedDict mv !lo !hi !ixs !dictSize !dictHashes = case ixs of
    Indices32 s ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !r = fromIntegral (VU.unsafeIndex s (lo + j)) :: Int
                        !dh = if r >= 0 && r < dictSize then VU.unsafeIndex dictHashes r else fnvOffset
                    VUM.unsafeWrite mv j (mixInt h dh)
                    go (j + 1)
         in go 0
    Indices64 s ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !r = fromIntegral (VU.unsafeIndex s (lo + j)) :: Int
                        !dh = if r >= 0 && r < dictSize then VU.unsafeIndex dictHashes r else fnvOffset
                    VUM.unsafeWrite mv j (mixInt h dh)
                    go (j + 1)
         in go 0
  where
    !len = hi - lo

seedPrecomputedDict ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    IndexVector ->
    Int ->
    VU.Vector Int ->
    ST s ()
seedPrecomputedDict mv !lo !hi !ixs !dictSize !dictHashes = case ixs of
    Indices32 s ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    let !r = fromIntegral (VU.unsafeIndex s (lo + j)) :: Int
                        !h = if r >= 0 && r < dictSize then VU.unsafeIndex dictHashes r else fnvOffset
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0
    Indices64 s ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    let !r = fromIntegral (VU.unsafeIndex s (lo + j)) :: Int
                        !h = if r >= 0 && r < dictSize then VU.unsafeIndex dictHashes r else fnvOffset
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0
  where
    !len = hi - lo

parRowHashThreshold :: Int
parRowHashThreshold = 200000

computeRowHashes :: Int -> [Column] -> VU.Vector Int
computeRowHashes = computeRowHashesWith False

computeRowHashesWith :: Bool -> Int -> [Column] -> VU.Vector Int
computeRowHashesWith useDictCodes n selected
    | n <= 0 = VU.empty
    | otherwise =
        let !prepped = prepareHashCols useDictCodes n selected
         in parGenerateUnboxedST parRowHashThreshold n $ \mv !lo !hi ->
                hashPreparedRange useDictCodes mv lo hi prepped

hashRowRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> [Column] -> ST s ()
hashRowRange _ mv _ _ [] = VUM.set mv fnvOffset
hashRowRange useDictCodes mv lo hi (c0 : rest) = do
    seedColumnRange useDictCodes mv lo hi c0
    mapM_ (mixColumnRange useDictCodes mv lo hi) rest

seedColumnRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> Column -> ST s ()
seedColumnRange useDictCodes mv !lo !hi (Column lt0 pa@(PhysicalArray _ vm st)) =
    let !len = hi - lo
        !hNull = mixInt fnvOffset nullSalt
     in case st of
            PrimitiveStorage pb -> seedPrimBuffer mv lo len vm pb
            PackedBytesStorage pb -> seedPackedBytes mv lo len vm pb
            BroadcastStorage val1 -> case vm of
                AllValid ->
                    let !hValid = mixSingleValue lt0 val1 0 fnvOffset
                     in VUM.set (VUM.unsafeSlice 0 len mv) hValid
                AllNull ->
                    VUM.set (VUM.unsafeSlice 0 len mv) hNull
                SomeValid bs _ ->
                    let !hValid = mixSingleValue lt0 val1 0 fnvOffset
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                VUM.unsafeWrite mv j (if testBitSlice bs (lo + j) then hValid else hNull)
                                go (j + 1)
                     in go 0
            DictionaryStorage ixs props vals
                | useDictCodes && dictionaryIsUnique props ->
                    seedUniqueDictCodes mv lo len vm ixs
                | otherwise ->
                    seedDictValues lt0 mv lo len vm ixs vals
            EmptyStorage ->
                VUM.set (VUM.unsafeSlice 0 len mv) hNull
            _ ->
                seedBy mv lo len vm (\i -> mixSingleValue lt0 pa i fnvOffset)

mixColumnRange ::
    Bool -> VUM.MVector s Int -> Int -> Int -> Column -> ST s ()
mixColumnRange useDictCodes mv !lo !hi (Column lt0 pa@(PhysicalArray _ vm st)) =
    let !len = hi - lo
     in case st of
            PrimitiveStorage pb -> mixPrimBuffer mv lo len vm pb
            PackedBytesStorage pb -> mixPackedBytes mv lo len vm pb
            BroadcastStorage val1 ->
                let mixVal1 = mixSingleValue lt0 val1 0
                 in mixBy mv lo len vm (\h _ -> mixVal1 h)
            DictionaryStorage ixs props vals
                | useDictCodes && dictionaryIsUnique props ->
                    mixUniqueDictCodes mv lo len vm ixs
                | otherwise ->
                    mixDictValues lt0 mv lo len vm ixs vals
            EmptyStorage ->
                let go !j
                        | j >= len = pure ()
                        | otherwise = do
                            !h <- VUM.unsafeRead mv j
                            VUM.unsafeWrite mv j (mixInt h nullSalt)
                            go (j + 1)
                 in go 0
            _ ->
                mixBy mv lo len vm (flip (mixSingleValue lt0 pa))

seedUniqueDictCodes ::
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> IndexVector -> ST s ()
seedUniqueDictCodes mv !lo !len vm ixs = case (vm, ixs) of
    (AllValid, Indices32 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite
                        mv
                        j
                        (mixInt fnvOffset (fromIntegral (VU.unsafeIndex s (lo + j))))
                    go (j + 1)
         in go 0
    (AllValid, Indices64 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite
                        mv
                        j
                        (mixInt fnvOffset (fromIntegral (VU.unsafeIndex s (lo + j))))
                    go (j + 1)
         in go 0
    (AllNull, _) ->
        VUM.set (VUM.unsafeSlice 0 len mv) (mixInt fnvOffset nullSalt)
    (SomeValid bs _, Indices32 s) ->
        let !hNull = mixInt fnvOffset nullSalt
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                        !h =
                            if testBitSlice bs i
                                then mixInt fnvOffset (fromIntegral (VU.unsafeIndex s i))
                                else hNull
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0
    (SomeValid bs _, Indices64 s) ->
        let !hNull = mixInt fnvOffset nullSalt
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                        !h =
                            if testBitSlice bs i
                                then mixInt fnvOffset (fromIntegral (VU.unsafeIndex s i))
                                else hNull
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0

mixUniqueDictCodes ::
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> IndexVector -> ST s ()
mixUniqueDictCodes mv !lo !len vm ixs = case (vm, ixs) of
    (AllValid, Indices32 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixInt h (fromIntegral (VU.unsafeIndex s (lo + j))))
                    go (j + 1)
         in go 0
    (AllValid, Indices64 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixInt h (fromIntegral (VU.unsafeIndex s (lo + j))))
                    go (j + 1)
         in go 0
    (AllNull, _) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixInt h nullSalt)
                    go (j + 1)
         in go 0
    (SomeValid bs _, Indices32 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !i = lo + j
                        !h' =
                            if testBitSlice bs i
                                then mixInt h (fromIntegral (VU.unsafeIndex s i))
                                else mixInt h nullSalt
                    VUM.unsafeWrite mv j h'
                    go (j + 1)
         in go 0
    (SomeValid bs _, Indices64 s) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !i = lo + j
                        !h' =
                            if testBitSlice bs i
                                then mixInt h (fromIntegral (VU.unsafeIndex s i))
                                else mixInt h nullSalt
                    VUM.unsafeWrite mv j h'
                    go (j + 1)
         in go 0

seedDictValues ::
    (Show a) =>
    LogicalType a ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ValidityMask ->
    IndexVector ->
    PhysicalArray ->
    ST s ()
seedDictValues lt0 mv !lo !len vm ixs vals = case ixs of
    Indices32 s ->
        seedBy
            mv
            lo
            len
            vm
            (\i -> mixSingleValue lt0 vals (fromIntegral (VU.unsafeIndex s i)) fnvOffset)
    Indices64 s ->
        seedBy
            mv
            lo
            len
            vm
            (\i -> mixSingleValue lt0 vals (fromIntegral (VU.unsafeIndex s i)) fnvOffset)

mixDictValues ::
    (Show a) =>
    LogicalType a ->
    VUM.MVector s Int ->
    Int ->
    Int ->
    ValidityMask ->
    IndexVector ->
    PhysicalArray ->
    ST s ()
mixDictValues lt0 mv !lo !len vm ixs vals = case ixs of
    Indices32 s ->
        mixBy
            mv
            lo
            len
            vm
            (\h i -> mixSingleValue lt0 vals (fromIntegral (VU.unsafeIndex s i)) h)
    Indices64 s ->
        mixBy
            mv
            lo
            len
            vm
            (\h i -> mixSingleValue lt0 vals (fromIntegral (VU.unsafeIndex s i)) h)

-- | Storage-invariant single-row hash mixing for any (LogicalType
mixSingleValue ::
    (Show a) => LogicalType a -> PhysicalArray -> Int -> Int -> Int
mixSingleValue lt pa@(PhysicalArray _ vm st) !idx !h = case st of
    BroadcastStorage val1 -> mixSingleValue lt val1 0 h
    DictionaryStorage ixs _ vals -> mixSingleValue lt vals (indexVecAt ixs idx) h
    PrimitiveStorage pb -> mixPrimAt pb idx h
    PackedBytesStorage pb ->
        let (a, o, l) = packedBytesSlice pb idx
         in mixBytes h a o l
    EmptyStorage -> mixInt h nullSalt
    _ -> case lt of
        LNullable _ ->
            if not (validityIsValidAt vm idx)
                then mixInt h nullSalt
                else case indexLogical lt pa idx of
                    Just x -> mixShow h x
                    Nothing -> mixInt h nullSalt
        _ -> mixShow h (indexLogical lt pa idx)
{-# INLINE mixSingleValue #-}

mixPrimAt :: PrimitiveBuffer -> Int -> Int -> Int
mixPrimAt pb !i !h = case pb of
    PrimI64 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimI32 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimI16 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimI8 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimU64 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimU32 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimU16 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimU8 v -> mixInt h (fromIntegral (VU.unsafeIndex v i))
    PrimF64 v -> mixDouble h (VU.unsafeIndex v i)
    PrimF32 v -> mixDouble h (realToFrac (VU.unsafeIndex v i))
    PrimBit bs -> mixInt h (if testBitSlice bs i then 1 else 0)
{-# INLINE mixPrimAt #-}

seedBy ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    ValidityMask ->
    (Int -> Int) ->
    ST s ()
seedBy mv !lo !len vm seedFn = case vm of
    AllValid ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (seedFn (lo + j))
                    go (j + 1)
         in go 0
    AllNull ->
        VUM.set (VUM.unsafeSlice 0 len mv) (mixInt fnvOffset nullSalt)
    SomeValid bs _ ->
        let !hNull = mixInt fnvOffset nullSalt
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                    VUM.unsafeWrite mv j (if testBitSlice bs i then seedFn i else hNull)
                    go (j + 1)
         in go 0
{-# INLINE seedBy #-}

mixBy ::
    VUM.MVector s Int ->
    Int ->
    Int ->
    ValidityMask ->
    (Int -> Int -> Int) ->
    ST s ()
mixBy mv !lo !len vm mixFn = case vm of
    AllValid ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixFn h (lo + j))
                    go (j + 1)
         in go 0
    AllNull ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixInt h nullSalt)
                    go (j + 1)
         in go 0
    SomeValid bs _ ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !i = lo + j
                        !h' = if testBitSlice bs i then mixFn h i else mixInt h nullSalt
                    VUM.unsafeWrite mv j h'
                    go (j + 1)
         in go 0
{-# INLINE mixBy #-}

seedPrimBuffer ::
    forall s.
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> PrimitiveBuffer -> ST s ()
seedPrimBuffer mv !lo !len vm = \case
    PrimI64 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimI32 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimI16 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimI8 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimU64 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimU32 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimU16 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimU8 v -> seedVec (mixInt fnvOffset . fromIntegral) v
    PrimF64 v -> seedVec (mixDouble fnvOffset) v
    PrimF32 v -> seedVec (mixDouble fnvOffset . realToFrac) v
    PrimBit bs -> case vm of
        AllValid ->
            let !hT = mixInt fnvOffset 1
                !hF = mixInt fnvOffset 0
                go !j
                    | j >= len = pure ()
                    | otherwise = do
                        VUM.unsafeWrite mv j (if testBitSlice bs (lo + j) then hT else hF)
                        go (j + 1)
             in go 0
        AllNull ->
            VUM.set (VUM.unsafeSlice 0 len mv) (mixInt fnvOffset nullSalt)
        SomeValid vbs _ ->
            let !hT = mixInt fnvOffset 1
                !hF = mixInt fnvOffset 0
                !hNull = mixInt fnvOffset nullSalt
                go !j
                    | j >= len = pure ()
                    | otherwise = do
                        let !i = lo + j
                            !h = if testBitSlice vbs i then (if testBitSlice bs i then hT else hF) else hNull
                        VUM.unsafeWrite mv j h
                        go (j + 1)
             in go 0
  where
    seedVec :: (VU.Unbox a) => (a -> Int) -> VU.Vector a -> ST s ()
    seedVec f v = case vm of
        AllValid -> goClean 0
          where
            goClean !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite mv j (f (VU.unsafeIndex v (lo + j)))
                    goClean (j + 1)
        AllNull ->
            VUM.set (VUM.unsafeSlice 0 len mv) (mixInt fnvOffset nullSalt)
        SomeValid bs _ -> goMasked 0
          where
            !hNull = mixInt fnvOffset nullSalt
            goMasked !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                        !h = if testBitSlice bs i then f (VU.unsafeIndex v i) else hNull
                    VUM.unsafeWrite mv j h
                    goMasked (j + 1)
    {-# INLINE seedVec #-}

mixPrimBuffer ::
    forall s.
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> PrimitiveBuffer -> ST s ()
mixPrimBuffer mv !lo !len vm = \case
    PrimI64 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimI32 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimI16 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimI8 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimU64 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimU32 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimU16 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimU8 v -> mixVec (\h x -> mixInt h (fromIntegral x)) v
    PrimF64 v -> mixVec mixDouble v
    PrimF32 v -> mixVec (\h x -> mixDouble h (realToFrac x)) v
    PrimBit bs -> case vm of
        AllValid ->
            let go !j
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        VUM.unsafeWrite mv j (mixInt h (if testBitSlice bs (lo + j) then 1 else 0))
                        go (j + 1)
             in go 0
        AllNull ->
            let go !j
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        VUM.unsafeWrite mv j (mixInt h nullSalt)
                        go (j + 1)
             in go 0
        SomeValid vbs _ ->
            let go !j
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        let !i = lo + j
                            !h' =
                                if testBitSlice vbs i
                                    then mixInt h (if testBitSlice bs i then 1 else 0)
                                    else mixInt h nullSalt
                        VUM.unsafeWrite mv j h'
                        go (j + 1)
             in go 0
  where
    mixVec :: (VU.Unbox a) => (Int -> a -> Int) -> VU.Vector a -> ST s ()
    mixVec f v = case vm of
        AllValid -> goClean 0
          where
            goClean !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (f h (VU.unsafeIndex v (lo + j)))
                    goClean (j + 1)
        AllNull ->
            let goNull !j
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        VUM.unsafeWrite mv j (mixInt h nullSalt)
                        goNull (j + 1)
             in goNull 0
        SomeValid bs _ -> goMasked 0
          where
            goMasked !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !i = lo + j
                        !h' = if testBitSlice bs i then f h (VU.unsafeIndex v i) else mixInt h nullSalt
                    VUM.unsafeWrite mv j h'
                    goMasked (j + 1)
    {-# INLINE mixVec #-}

seedPackedBytes ::
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> PackedBytes -> ST s ()
seedPackedBytes mv !lo !len vm pb@(PackedBytes arr offs) = case (vm, offs) of
    (AllValid, Offsets32 ov) ->
        when (len > 0) $ do
            let !o0 = fromIntegral (VU.unsafeIndex ov lo) :: Int
                go !j !prevO
                    | j >= len = pure ()
                    | otherwise = do
                        let !nextO = fromIntegral (VU.unsafeIndex ov (lo + j + 1)) :: Int
                        VUM.unsafeWrite mv j (mixBytes fnvOffset arr prevO (nextO - prevO))
                        go (j + 1) nextO
            go 0 o0
    (AllValid, Offsets64 ov) ->
        when (len > 0) $ do
            let !o0 = fromIntegral (VU.unsafeIndex ov lo) :: Int
                go !j !prevO
                    | j >= len = pure ()
                    | otherwise = do
                        let !nextO = fromIntegral (VU.unsafeIndex ov (lo + j + 1)) :: Int
                        VUM.unsafeWrite mv j (mixBytes fnvOffset arr prevO (nextO - prevO))
                        go (j + 1) nextO
            go 0 o0
    (AllNull, _) ->
        VUM.set (VUM.unsafeSlice 0 len mv) (mixInt fnvOffset nullSalt)
    (SomeValid bs _, _) ->
        let !hNull = mixInt fnvOffset nullSalt
            go !j
                | j >= len = pure ()
                | otherwise = do
                    let !i = lo + j
                        !h =
                            if testBitSlice bs i
                                then let (a, o, l) = packedBytesSlice pb i in mixBytes fnvOffset a o l
                                else hNull
                    VUM.unsafeWrite mv j h
                    go (j + 1)
         in go 0

mixPackedBytes ::
    VUM.MVector s Int -> Int -> Int -> ValidityMask -> PackedBytes -> ST s ()
mixPackedBytes mv !lo !len vm pb@(PackedBytes arr offs) = case (vm, offs) of
    (AllValid, Offsets32 ov) ->
        when (len > 0) $ do
            let !o0 = fromIntegral (VU.unsafeIndex ov lo) :: Int
                go !j !prevO
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        let !nextO = fromIntegral (VU.unsafeIndex ov (lo + j + 1)) :: Int
                        VUM.unsafeWrite mv j (mixBytes h arr prevO (nextO - prevO))
                        go (j + 1) nextO
            go 0 o0
    (AllValid, Offsets64 ov) ->
        when (len > 0) $ do
            let !o0 = fromIntegral (VU.unsafeIndex ov lo) :: Int
                go !j !prevO
                    | j >= len = pure ()
                    | otherwise = do
                        !h <- VUM.unsafeRead mv j
                        let !nextO = fromIntegral (VU.unsafeIndex ov (lo + j + 1)) :: Int
                        VUM.unsafeWrite mv j (mixBytes h arr prevO (nextO - prevO))
                        go (j + 1) nextO
            go 0 o0
    (AllNull, _) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    VUM.unsafeWrite mv j (mixInt h nullSalt)
                    go (j + 1)
         in go 0
    (SomeValid bs _, _) ->
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !h <- VUM.unsafeRead mv j
                    let !i = lo + j
                        !h' =
                            if testBitSlice bs i
                                then let (a, o, l) = packedBytesSlice pb i in mixBytes h a o l
                                else mixInt h nullSalt
                    VUM.unsafeWrite mv j h'
                    go (j + 1)
         in go 0
