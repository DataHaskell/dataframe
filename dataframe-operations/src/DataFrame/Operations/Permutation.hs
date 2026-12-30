{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE InstanceSigs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Operations.Permutation (
    -- * Sorting
    SortOrder (..),
    asc,
    desc,
    sortOrderColumns,
    sortBy,
    topBy,

    -- * Shuffling
    shuffle,
    shuffledIndices,
) where

import qualified Data.List as L
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import qualified DataFrame.Internal.Algorithms.Sort as VA

import Control.Exception (throw)
import Control.Monad (forM_, when)
import Control.Monad.ST (runST)
import Data.Bits (
    complement,
    countLeadingZeros,
    finiteBitSize,
    testBit,
    unsafeShiftL,
    unsafeShiftR,
    xor,
    (.&.),
    (.|.),
 )
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Type.Equality (testEquality, (:~:) (Refl))
import Data.Typeable (Typeable)
import Data.Vector.Internal.Check (HasCallStack)
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.Errors (DataFrameException (..), TypeErrorContext (..))
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    gatherColumnsPar,
    sliceColumn,
    toVector,
    viewTextBytes,
 )
import DataFrame.Internal.Column.Bits (ValidityMask (..))
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    PrimitiveTag (..),
    indexLogical,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    expandBroadcast,
    indexVecAt,
    materializeWrappers,
    packedBytesSlice,
    primI64ToIntVec,
    sliceCmpBytes,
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
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
    unsafeGetColumn,
 )
import DataFrame.Internal.Expression (Expr (Col), getColumns)
import DataFrame.Internal.Grouping.Direct (
    rangeOf,
    visFromGroupAt,
 )
import DataFrame.Operations.Core (dimensions)
import DataFrame.Operations.Transformations (derive)
import GHC.Float (castDoubleToWord64)
import System.Random (Random (randomR), RandomGen)
import Type.Reflection (typeRep)

-- | Sort order taken as a parameter by the 'sortBy' function.
data SortOrder where
    Asc :: (Columnable a, Ord a) => Expr a -> SortOrder
    Desc :: (Columnable a, Ord a) => Expr a -> SortOrder

desc, asc :: (Columnable a, Ord a) => Expr a -> SortOrder
desc = Desc
asc = Asc

instance Eq SortOrder where
    (==) :: SortOrder -> SortOrder -> Bool
    (==) (Asc _) (Asc _) = True
    (==) (Desc _) (Desc _) = True
    (==) _ _ = False

instance Show SortOrder where
    showsPrec d (Asc e) = showParen (d > 10) (showString "Asc " . showsPrec 11 e)
    showsPrec d (Desc e) =
        showParen (d > 10) (showString "Desc " . showsPrec 11 e)

-- | Columns a sort order reads.
sortOrderColumns :: SortOrder -> [T.Text]
sortOrderColumns (Asc e) = getColumns e
sortOrderColumns (Desc e) = getColumns e

mustFlipCompare :: SortOrder -> Bool
mustFlipCompare (Asc _) = True
mustFlipCompare (Desc _) = False

-- | Materialize compound sort expressions into synthetic columns.
prepareSortColumns :: [SortOrder] -> DataFrame -> ([SortOrder], DataFrame)
prepareSortColumns = go 0
  where
    go _ [] acc = ([], acc)
    go i (ord : rest) acc =
        let (ord', acc') = materializeSortOrder i ord acc
            (rest', acc'') = go (i + 1) rest acc'
         in (ord' : rest', acc'')

materializeSortOrder :: Int -> SortOrder -> DataFrame -> (SortOrder, DataFrame)
materializeSortOrder _ ord@(Asc (Col _)) df = (ord, df)
materializeSortOrder _ ord@(Desc (Col _)) df = (ord, df)
materializeSortOrder i (Asc (e :: Expr a)) df =
    let name = syntheticName i
     in (Asc (Col name :: Expr a), derive name e df)
materializeSortOrder i (Desc (e :: Expr a)) df =
    let name = syntheticName i
     in (Desc (Col name :: Expr a), derive name e df)

syntheticName :: Int -> T.Text
syntheticName i = "__sortBy_synthetic_" <> T.pack (show i) <> "__"

-- | O(k log n) Sort the dataframe by the given sort orders.
sortBy ::
    [SortOrder] ->
    DataFrame ->
    DataFrame
sortBy sortOrds df
    | not (null missing) =
        throw $
            ColumnsNotFoundException
                missing
                "sortBy"
                (columnNames df)
    | otherwise =
        let
            (sortOrds', df') = prepareSortColumns sortOrds df
            comparators = map (`sortOrderComparator` df') sortOrds'
            compositeCompare i j = mconcat [c i j | c <- comparators]
            nRows = fst (dataframeDimensions df')
            indexes = case sortOrds' of
                [ord] | Just ixs <- radixSortIndices ord df' -> ixs
                _ -> sortIndices compositeCompare nRows
         in
            df{columns = gatherColumnsPar indexes (columns df)}
  where
    referenced = L.nub (concatMap sortOrderColumns sortOrds)
    missing = referenced L.\\ columnNames df

-- | The rows a 'sortBy' would place at positions @[offset, offset + count)@.
topBy :: Int -> Int -> [SortOrder] -> DataFrame -> DataFrame
topBy offset count sortOrds df
    | not (null missing) =
        throw $
            ColumnsNotFoundException
                missing
                "topBy"
                (columnNames df)
    | k >= nRows || k <= 0 =
        let sorted = sortBy sortOrds df
         in sorted
                { columns = V.map (sliceColumn offset' (k - offset')) (columns sorted)
                , dataframeDimensions = (k - offset', snd (dataframeDimensions df))
                }
    | otherwise =
        let
            (sortOrds', df') = prepareSortColumns sortOrds df
            window = case sortOrds' of
                [ord] | Just w <- tryUnboxedTopBy offset' k nRows ord df' -> w
                _ ->
                    let comparators = map (`sortOrderComparator` df') sortOrds'
                        -- Preserve input order for ties.
                        cmp i j = mconcat [c i j | c <- comparators] <> compare i j
                        leading = smallestIndices cmp k nRows
                     in VU.slice offset' (k - offset') (sortIndicesOf cmp leading)
         in
            df
                { columns = gatherColumnsPar window (columns df)
                , dataframeDimensions = (VU.length window, snd (dataframeDimensions df))
                }
  where
    nRows = fst (dataframeDimensions df)
    k = min nRows (max 0 offset + max 0 count)
    offset' = min k (max 0 offset)
    referenced = L.nub (concatMap sortOrderColumns sortOrds)
    missing = referenced L.\\ columnNames df

-- | Zero-allocation parallel top-K over a single clean unboxed numeric column.
tryUnboxedTopBy ::
    Int -> Int -> Int -> SortOrder -> DataFrame -> Maybe (VU.Vector Int)
tryUnboxedTopBy !offset' !k !nRows ord df
    | k <= 0 || k > 4096 = Nothing
    | otherwise = case ord of
        Asc (Col name :: Expr a) -> dispatch @a False name
        Desc (Col name :: Expr a) -> dispatch @a True name
        _ -> Nothing
  where
    dispatch :: forall a. (Typeable a) => Bool -> T.Text -> Maybe (VU.Vector Int)
    dispatch isDesc name = case unsafeGetColumn name df of
        Column lt pa@(PhysicalArray _ AllValid _) -> case lt of
            LPrimitive tag -> dispatchTag tag (arrayStorage (materializeWrappers pa))
            LNullable (LPrimitive tag) -> dispatchTag tag (arrayStorage (materializeWrappers pa))
            _ -> Nothing
        _ -> Nothing
      where
        dispatchTag ::
            forall x. PrimitiveTag x -> PhysicalStorage -> Maybe (VU.Vector Int)
        dispatchTag tag (PrimitiveStorage buf) = case (tag, buf) of
            (PInt, PrimI64 v)
                | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
                    Just (unboxedTopK isDesc offset' k nRows (primI64ToIntVec v))
            (PDouble, PrimF64 v)
                | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
                    Just (unboxedTopK isDesc offset' k nRows v)
            (PInt64, PrimI64 v)
                | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) ->
                    Just (unboxedTopK isDesc offset' k nRows v)
            (PInt32, PrimI32 v)
                | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) ->
                    Just (unboxedTopK isDesc offset' k nRows v)
            _ -> Nothing
        dispatchTag _ _ = Nothing

unboxedTopK ::
    forall a.
    (VU.Unbox a, Ord a) =>
    Bool -> Int -> Int -> Int -> VU.Vector a -> VU.Vector Int
unboxedTopK !isDesc !offset' !k !nRows v =
    let better !va !ia !vb !ib
            | isDesc = va > vb || (va == vb && ia < ib)
            | otherwise = va < vb || (va == vb && ia < ib)
        {-# INLINE better #-}
        strictBeatsRoot !va !rootVal
            | isDesc = va > rootVal
            | otherwise = va < rootVal
        {-# INLINE strictBeatsRoot #-}

        -- Bounded worst-at-root heap over [lo .. hi).
        chunkTopK !lo !hi
            | hi - lo <= k = VU.enumFromN lo (hi - lo)
            | otherwise = runST $ do
                hVals <- VUM.unsafeNew k
                hIdxs <- VUM.unsafeNew k
                let initHeap !j
                        | j >= k = pure ()
                        | otherwise = do
                            let !idx = lo + j
                            VUM.unsafeWrite hVals j (VU.unsafeIndex v idx)
                            VUM.unsafeWrite hIdxs j idx
                            initHeap (j + 1)
                    siftDown !i = do
                        let !l = 2 * i + 1
                            !r = l + 1
                        if l >= k
                            then pure ()
                            else do
                                !vi <- VUM.unsafeRead hVals i
                                !ii <- VUM.unsafeRead hIdxs i
                                !vl <- VUM.unsafeRead hVals l
                                !il <- VUM.unsafeRead hIdxs l
                                (!c, !vc, !ic) <-
                                    if r < k
                                        then do
                                            !vr <- VUM.unsafeRead hVals r
                                            !ir <- VUM.unsafeRead hIdxs r
                                            if better vl il vr ir
                                                then pure (r, vr, ir)
                                                else pure (l, vl, il)
                                        else pure (l, vl, il)
                                when (better vi ii vc ic) $ do
                                    VUM.unsafeWrite hVals i vc
                                    VUM.unsafeWrite hIdxs i ic
                                    VUM.unsafeWrite hVals c vi
                                    VUM.unsafeWrite hIdxs c ii
                                    siftDown c
                    heapify !j
                        | j < 0 = pure ()
                        | otherwise = siftDown j >> heapify (j - 1)
                initHeap 0
                heapify (k `div` 2 - 1)
                !r0 <- VUM.unsafeRead hVals 0
                let scan !rootV !i
                        | i >= hi = pure ()
                        | otherwise = do
                            let !x = VU.unsafeIndex v i
                            if strictBeatsRoot x rootV
                                then do
                                    VUM.unsafeWrite hVals 0 x
                                    VUM.unsafeWrite hIdxs 0 i
                                    siftDown 0
                                    !newRoot <- VUM.unsafeRead hVals 0
                                    scan newRoot (i + 1)
                                else scan rootV (i + 1)
                scan r0 (lo + k)
                VU.unsafeFreeze hIdxs

        candidates
            | shouldParallelize parThreshold nRows && nRows > 4 * k =
                concatUnboxed
                    ( parChunksWith
                        (`seq` ())
                        (chunksFor parThreshold nRows)
                        chunkTopK
                    )
            | otherwise = chunkTopK 0 nRows

        cmpIdx !i !j =
            let !vi = VU.unsafeIndex v i
                !vj = VU.unsafeIndex v j
             in if better vi i vj j
                    then LT
                    else if better vj j vi i then GT else EQ
        sortedCands = sortIndicesOf cmpIdx candidates
     in VU.slice offset' (k - offset') sortedCands
{-# SPECIALIZE unboxedTopK ::
    Bool -> Int -> Int -> Int -> VU.Vector Int -> VU.Vector Int
    #-}
{-# SPECIALIZE unboxedTopK ::
    Bool -> Int -> Int -> Int -> VU.Vector Double -> VU.Vector Int
    #-}
{-# SPECIALIZE unboxedTopK ::
    Bool -> Int -> Int -> Int -> VU.Vector Int64 -> VU.Vector Int
    #-}
{-# SPECIALIZE unboxedTopK ::
    Bool -> Int -> Int -> Int -> VU.Vector Int32 -> VU.Vector Int
    #-}

-- | The @k@ smallest of @[0, n)@ under @cmp@, unordered (a bounded max-heap).
smallestIndices :: (Int -> Int -> Ordering) -> Int -> Int -> VU.Vector Int
smallestIndices cmp k n = runST $ do
    heap <- VUM.generate k id
    let siftDown !i = do
            let l = 2 * i + 1
                r = l + 1
            if l >= k
                then pure ()
                else do
                    vi <- VUM.unsafeRead heap i
                    vl <- VUM.unsafeRead heap l
                    (c, vc) <-
                        if r < k
                            then do
                                vr <- VUM.unsafeRead heap r
                                pure (if cmp vr vl == GT then (r, vr) else (l, vl))
                            else pure (l, vl)
                    when (cmp vc vi == GT) $ do
                        VUM.unsafeWrite heap i vc
                        VUM.unsafeWrite heap c vi
                        siftDown c
    forM_ [k `div` 2 - 1, k `div` 2 - 2 .. 0] siftDown
    forM_ [k .. n - 1] $ \i -> do
        top <- VUM.unsafeRead heap 0
        when (cmp i top == LT) $ do
            VUM.unsafeWrite heap 0 i
            siftDown 0
    VU.unsafeFreeze heap

-- | 'sortIndices' over an explicit index set.
sortIndicesOf :: (Int -> Int -> Ordering) -> VU.Vector Int -> VU.Vector Int
sortIndicesOf cmp ixs = runST $ do
    mv <- VG.thaw (VU.convert ixs :: V.Vector Int)
    VA.sortBy cmp mv
    VU.convert <$> VG.unsafeFreeze mv

-- | Build a row-index comparator from a SortOrder and a DataFrame.
sortOrderComparator :: SortOrder -> DataFrame -> Int -> Int -> Ordering
sortOrderComparator (Asc (Col name :: Expr a)) df =
    columnComparator @a name (unsafeGetColumn name df)
sortOrderComparator (Desc (Col name :: Expr a)) df =
    flip (columnComparator @a name (unsafeGetColumn name df))
sortOrderComparator _ _ = error "Sorting on compound column"

columnComparator ::
    forall a. (Columnable a, Ord a) => T.Text -> Column -> Int -> Int -> Ordering
columnComparator name col
    | Just (AllValid, pb) <- viewTextBytes col
    , Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        \i j ->
            let (ai, oi, li) = packedBytesSlice pb i
                (aj, oj, lj) = packedBytesSlice pb j
             in sliceCmpBytes ai oi li aj oj lj
    | Column lt (PhysicalArray _ AllValid (DictionaryStorage ixs _ vals)) <- col
    , isTextLike lt
    , PackedBytesStorage pb <- arrayStorage vals
    , Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        \i j ->
            let (ai, oi, li) = packedBytesSlice pb (indexVecAt ixs i)
                (aj, oj, lj) = packedBytesSlice pb (indexVecAt ixs j)
             in sliceCmpBytes ai oi li aj oj lj
    | Column lt pa <- col
    , Just Refl <- testEquality (typeRep @a) (logicalTypeRep lt) =
        \i j -> compare (indexLogical lt pa i) (indexLogical lt pa j)
    | otherwise = compareConverted
  where
    isTextLike :: LogicalType x -> Bool
    isTextLike LText = True
    isTextLike (LNullable LText) = True
    isTextLike _ = False
    compareConverted = case toVector @a col of
        Right (v :: V.Vector a) ->
            \i j -> compare (v `V.unsafeIndex` i) (v `V.unsafeIndex` j)
        Left (TypeMismatchException ctx) ->
            throw $
                TypeMismatchException
                    ctx
                        { errorColumnName = Just (T.unpack name)
                        , callingFunctionName = Just "sortBy"
                        }
        Left err -> throw err

-- | Sort row indices using a comparator function.

-- | Stable LSD radix sort by one clean numeric column, else 'Nothing'.
radixSortIndices :: SortOrder -> DataFrame -> Maybe (VU.Vector Int)
radixSortIndices ord df = case ord of
    Asc (Col name :: Expr a) -> keysOf @a name False
    Desc (Col name :: Expr a) -> keysOf @a name True
    _ -> Nothing
  where
    keysOf :: forall a. (Typeable a) => T.Text -> Bool -> Maybe (VU.Vector Int)
    keysOf name desc = case unsafeGetColumn name df of
        Column lt pa@(PhysicalArray _ AllValid _) -> case lt of
            LPrimitive tag -> radixTag tag (arrayStorage (materializeWrappers pa))
            LNullable (LPrimitive tag) -> radixTag tag (arrayStorage (materializeWrappers pa))
            _ -> Nothing
        _ -> Nothing
      where
        radixTag :: forall x. PrimitiveTag x -> PhysicalStorage -> Maybe (VU.Vector Int)
        radixTag tag (PrimitiveStorage buf) = case (tag, buf) of
            (PInt, PrimI64 v) -> runRadix @Int (primI64ToIntVec v)
            (PInt64, PrimI64 v) -> runRadix @Int64 v
            (PInt32, PrimI32 v) -> runRadix @Int32 v
            (PInt16, PrimI16 v) -> runRadix @Int16 v
            (PInt8, PrimI8 v) -> runRadix @Int8 v
            (PWord, PrimU64 v) -> runRadix @Word (VU.map fromIntegral v)
            (PWord64, PrimU64 v) -> runRadix @Word64 v
            (PWord32, PrimU32 v) -> runRadix @Word32 v
            (PWord16, PrimU16 v) -> runRadix @Word16 v
            (PWord8, PrimU8 v) -> runRadix @Word8 v
            (PDouble, PrimF64 v) -> runRadix @Double v
            (PFloat, PrimF32 v) -> runRadix @Float v
            _ -> Nothing
        radixTag _ _ = Nothing
        runRadix ::
            forall b. (Typeable b, VU.Unbox b) => VU.Vector b -> Maybe (VU.Vector Int)
        runRadix v = do
            Refl <- testEquality (typeRep @a) (typeRep @b)
            key <- orderKey @b
            case testEquality (typeRep @b) (typeRep @Double) of
                Just Refl | VU.any isNaN v -> Nothing
                _ -> Just ()
            let !n = VU.length v
                flipIf k = if desc then complement k else k
            if n <= 1
                then Just (VU.enumFromN 0 n)
                else case tryCountingSortInt desc n v of
                    Just ixs -> Just ixs
                    Nothing
                        | shouldParallelize parThreshold n ->
                            Just (parRadixByKey n (flipIf . key . VU.unsafeIndex v))
                        | otherwise ->
                            Just (radixByKey (VU.map (flipIf . key) v))

-- | Maximum Int domain span (@16M@) for the 2-pass L1 counting-radix sort.
countingSortMaxSpan :: Int
countingSortMaxSpan = 16777216

-- | Parallel stable counting sort for bounded-domain 'Int' columns.
tryCountingSortInt ::
    forall b. (Typeable b) => Bool -> Int -> VU.Vector b -> Maybe (VU.Vector Int)
tryCountingSortInt desc n v
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int)
    , shouldParallelize parThreshold n
    , finiteBitSize (0 :: Int) == 64
    , n <= 0x7FFFFFFF =
        let (!mn, !mx) = rangeOf v
         in if mx == mn
                then Just (VU.enumFromN 0 n)
                else
                    if mx > mn
                        && (fromIntegral mx - fromIntegral mn :: Word64)
                            < fromIntegral countingSortMaxSpan
                        then
                            let !card = mx - mn + 1
                                codeAt =
                                    if desc
                                        then \i -> mx - VU.unsafeIndex v i
                                        else \i -> VU.unsafeIndex v i - mn
                             in Just $
                                    if card <= 1024
                                        then countingSortByCode n card codeAt
                                        else twoPassCountingSortInt desc n card mn mx v
                        else Nothing
    | otherwise = Nothing

-- | Per-chunk packed @(code << 32) | row@ entries partitioned by high bits.
data PackedBucket = PackedBucket
    { pbOffs :: !(VU.Vector Int)
    , pbPacked :: !(VU.Vector Int)
    }

-- | Unboxed 2-pass L1 counting sort over packed @(code << 32) | row@ words.
twoPassCountingSortInt ::
    Bool -> Int -> Int -> Int -> Int -> VU.Vector Int -> VU.Vector Int
twoPassCountingSortInt desc n card !mn !mx v =
    let !cBits = if card <= 1 then 0 else 64 - countLeadingZeros (card - 1)
        !shift = max 8 (cBits - 10)
        !nBuckets = ((card - 1) `unsafeShiftR` shift) + 1
        !bSpan = 1 `unsafeShiftL` shift
        chunks =
            parChunksWith
                rwhnfUnit
                (chunksFor parThreshold n)
                (packCountingChunk desc mn mx shift nBuckets v)
     in concatUnboxed $
            parIndicesWith
                rwhnfUnit
                nBuckets
                (sortCountingBucket shift bSpan card chunks)

packCountingChunk ::
    Bool -> Int -> Int -> Int -> Int -> VU.Vector Int -> Int -> Int -> PackedBucket
packCountingChunk desc !mn !mx !shift !nBuckets v !lo !hi = runST $ do
    hist <- VUM.replicate nBuckets (0 :: Int)
    let codeOf !i =
            let !x = VU.unsafeIndex v i
             in if desc then mx - x else x - mn
        count !i
            | i >= hi = pure ()
            | otherwise = do
                VUM.unsafeModify hist (+ 1) (codeOf i `unsafeShiftR` shift)
                count (i + 1)
    count lo
    bOffs <- VUM.unsafeNew (nBuckets + 1)
    let prefix !b !acc
            | b >= nBuckets = VUM.unsafeWrite bOffs nBuckets acc
            | otherwise = do
                VUM.unsafeWrite bOffs b acc
                c <- VUM.unsafeRead hist b
                VUM.unsafeWrite hist b acc
                prefix (b + 1) (acc + c)
    prefix 0 0
    packed <- VUM.unsafeNew (hi - lo)
    let scatter !i
            | i >= hi = pure ()
            | otherwise = do
                let !c = codeOf i
                    !b = c `unsafeShiftR` shift
                pos <- VUM.unsafeRead hist b
                VUM.unsafeWrite hist b (pos + 1)
                VUM.unsafeWrite packed pos ((c `unsafeShiftL` 32) .|. i)
                scatter (i + 1)
    scatter lo
    PackedBucket <$> VU.unsafeFreeze bOffs <*> VU.unsafeFreeze packed

sortCountingBucket ::
    Int -> Int -> Int -> [PackedBucket] -> Int -> VU.Vector Int
sortCountingBucket !shift !bSpan !card chunks !b =
    let !base = b `unsafeShiftL` shift
        !range = min bSpan (card - base)
        !total =
            L.foldl'
                ( \acc pb ->
                    acc + VU.unsafeIndex (pbOffs pb) (b + 1) - VU.unsafeIndex (pbOffs pb) b
                )
                0
                chunks
     in if total <= 0
            then VU.empty
            else
                if range <= 1
                    then copySingletonBucket total b chunks
                    else countingSortBucket total base range b chunks

copySingletonBucket :: Int -> Int -> [PackedBucket] -> VU.Vector Int
copySingletonBucket !total !b chunks = VU.create $ do
    out <- VUM.unsafeNew total
    let copyOne !_ [] = pure ()
        copyOne !d (PackedBucket bo pk : rest) = do
            let !s = VU.unsafeIndex bo b
                !e = VU.unsafeIndex bo (b + 1)
                go !p !k
                    | p >= e = pure k
                    | otherwise = do
                        VUM.unsafeWrite out k (VU.unsafeIndex pk p .&. 0xFFFFFFFF)
                        go (p + 1) (k + 1)
            go s d >>= (`copyOne` rest)
    copyOne 0 chunks
    pure out

countingSortBucket ::
    Int -> Int -> Int -> Int -> [PackedBucket] -> VU.Vector Int
countingSortBucket !total !base !range !b chunks = VU.create $ do
    hist <- VUM.replicate range (0 :: Int)
    forM_ chunks $ \(PackedBucket bo pk) -> do
        let !s = VU.unsafeIndex bo b
            !e = VU.unsafeIndex bo (b + 1)
            cnt !p
                | p >= e = pure ()
                | otherwise = do
                    let !j = (VU.unsafeIndex pk p `unsafeShiftR` 32) - base
                    VUM.unsafeModify hist (+ 1) j
                    cnt (p + 1)
        cnt s
    let prefix !j !acc
            | j >= range = pure ()
            | otherwise = do
                c <- VUM.unsafeRead hist j
                VUM.unsafeWrite hist j acc
                prefix (j + 1) (acc + c)
    prefix 0 0
    out <- VUM.unsafeNew total
    forM_ chunks $ \(PackedBucket bo pk) -> do
        let !s = VU.unsafeIndex bo b
            !e = VU.unsafeIndex bo (b + 1)
            place !p
                | p >= e = pure ()
                | otherwise = do
                    let !w = VU.unsafeIndex pk p
                        !j = (w `unsafeShiftR` 32) - base
                    pos <- VUM.unsafeRead hist j
                    VUM.unsafeWrite hist j (pos + 1)
                    VUM.unsafeWrite out pos (w .&. 0xFFFFFFFF)
                    place (p + 1)
        place s
    pure out

countingSortByCode :: Int -> Int -> (Int -> Int) -> VU.Vector Int
countingSortByCode n card codeAt =
    let hists =
            parChunksWith rwhnfUnit (chunksFor parThreshold n) $ \ !lo !hi ->
                VU.create $ do
                    acc <- VUM.replicate card (0 :: Int)
                    let go !i
                            | i >= hi = pure ()
                            | otherwise = do
                                VUM.unsafeModify acc (+ 1) (codeAt i)
                                go (i + 1)
                    go lo
                    pure acc
        counts =
            concatUnboxed $
                parChunksWith rwhnfUnit (chunksFor 4096 card) $ \ !clo !chi ->
                    VU.create $ do
                        out <- VUM.unsafeNew (chi - clo)
                        let sumC !c
                                | c >= chi = pure ()
                                | otherwise = do
                                    let addH !acc [] = acc
                                        addH !acc (h : hs) =
                                            addH (acc + VU.unsafeIndex h c) hs
                                    VUM.unsafeWrite out (c - clo) (addH 0 hists)
                                    sumC (c + 1)
                        sumC clo
                        pure out
        !offs = VU.create $ do
            offsM <- VUM.unsafeNew (card + 1)
            let scan !c !acc
                    | c >= card = VUM.unsafeWrite offsM card acc
                    | otherwise = do
                        VUM.unsafeWrite offsM c acc
                        scan (c + 1) (acc + VU.unsafeIndex counts c)
            scan 0 0
            pure offsM
     in visFromGroupAt n card offs codeAt

data MSBChunk
    = MSBChunk !(VU.Vector Int) !(VU.Vector Word64) !(VU.Vector Int)

-- | Parallel stable MSB-bucketed radix sort skipping constant top bytes.
parRadixByKey :: Int -> (Int -> Word64) -> VU.Vector Int
parRadixByKey n keyAt
    | passes <= 0 = VU.enumFromN 0 n
    | passes == 1 = countingSortByCode n 256 (\i -> fromIntegral (keyAt i .&. 255))
    | otherwise =
        let !topShift = 8 * (passes - 1)
            !remPasses = passes - 1
            chunks =
                parChunksWith rwhnfUnit rowSlices $ \ !lo !hi ->
                    runST $ do
                        let !len = hi - lo
                        hist <- VUM.replicate 256 (0 :: Int)
                        let count !i
                                | i >= hi = pure ()
                                | otherwise = do
                                    let !b = fromIntegral ((keyAt i `unsafeShiftR` topShift) .&. 255)
                                    VUM.unsafeModify hist (+ 1) b
                                    count (i + 1)
                        count lo
                        bOffs <- VUM.unsafeNew 257
                        let prefix !b !acc
                                | b >= 256 = VUM.unsafeWrite bOffs 256 acc
                                | otherwise = do
                                    VUM.unsafeWrite bOffs b acc
                                    c <- VUM.unsafeRead hist b
                                    VUM.unsafeWrite hist b acc
                                    prefix (b + 1) (acc + c)
                        prefix 0 0
                        ksM <- VUM.unsafeNew len
                        rsM <- VUM.unsafeNew len
                        let scatter !i
                                | i >= hi = pure ()
                                | otherwise = do
                                    let !k = keyAt i
                                        !b = fromIntegral ((k `unsafeShiftR` topShift) .&. 255)
                                    pos <- VUM.unsafeRead hist b
                                    VUM.unsafeWrite hist b (pos + 1)
                                    VUM.unsafeWrite ksM pos k
                                    VUM.unsafeWrite rsM pos i
                                    scatter (i + 1)
                        scatter lo
                        MSBChunk
                            <$> VU.unsafeFreeze bOffs
                            <*> VU.unsafeFreeze ksM
                            <*> VU.unsafeFreeze rsM
         in concatUnboxed $
                parIndicesWith rwhnfUnit 256 $ \b ->
                    sortMSBBucket remPasses chunks b
  where
    rowSlices = chunksFor parThreshold n
    !k0 = keyAt 0
    partVary =
        parChunksWith rwhnfUnit rowSlices $ \ !lo !hi ->
            let go !i !acc
                    | i >= hi = acc
                    | otherwise = go (i + 1) (acc .|. (keyAt i `xor` k0))
             in go lo 0
    !varying = L.foldl' (.|.) 0 partVary
    !passes = (64 - countLeadingZeros varying + 7) `quot` 8

sortMSBBucket :: Int -> [MSBChunk] -> Int -> VU.Vector Int
sortMSBBucket remPasses chunks !b
    | total <= 0 = VU.empty
    | otherwise = VU.create $ do
        pairs <- VUM.unsafeNew total
        let copyChunks !dst [] = pure ()
            copyChunks !dst (MSBChunk bOffs ks rs : rest) = do
                let !s = VU.unsafeIndex bOffs b
                    !e = VU.unsafeIndex bOffs (b + 1)
                    fill !p !d
                        | p >= e = pure d
                        | otherwise = do
                            VUM.unsafeWrite
                                pairs
                                d
                                (VU.unsafeIndex ks p, VU.unsafeIndex rs p)
                            fill (p + 1) (d + 1)
                dst' <- fill s dst
                copyChunks dst' rest
        copyChunks 0 chunks
        when (total > 1) $
            VA.radixSortBy
                remPasses
                256
                (\p (k, _) -> fromIntegral ((k `unsafeShiftR` (8 * p)) .&. 255))
                pairs
        out <- VUM.unsafeNew total
        let extract !j
                | j >= total = pure ()
                | otherwise = do
                    (_, r) <- VUM.unsafeRead pairs j
                    VUM.unsafeWrite out j r
                    extract (j + 1)
        extract 0
        pure out
  where
    !total =
        L.foldl'
            ( \acc (MSBChunk bOffs _ _) -> acc + VU.unsafeIndex bOffs (b + 1) - VU.unsafeIndex bOffs b
            )
            0
            chunks

-- | An unsigned key whose order matches the type's 'compare' order.
orderKey :: forall b. (Typeable b) => Maybe (b -> Word64)
orderKey
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int) = Just signed
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int64) = Just signed
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int32) = Just signed
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int16) = Just signed
    | Just Refl <- testEquality (typeRep @b) (typeRep @Int8) = Just signed
    | Just Refl <- testEquality (typeRep @b) (typeRep @Word64) = Just fromIntegral
    | Just Refl <- testEquality (typeRep @b) (typeRep @Word32) = Just fromIntegral
    | Just Refl <- testEquality (typeRep @b) (typeRep @Word16) = Just fromIntegral
    | Just Refl <- testEquality (typeRep @b) (typeRep @Word8) = Just fromIntegral
    | Just Refl <- testEquality (typeRep @b) (typeRep @Double) = Just double
    | otherwise = Nothing
  where
    signed :: (Integral a) => a -> Word64
    signed x = fromIntegral (fromIntegral x :: Int64) `xor` 0x8000000000000000
    -- -0.0 maps to 0.0's key, as 'compare' treats them equal.
    double d =
        let w = castDoubleToWord64 (if d == 0 then 0 else d)
         in if testBit w 63 then complement w else w `xor` 0x8000000000000000

-- | Row indices ordered by key, ties in row order; skips constant bytes.
radixByKey :: VU.Vector Word64 -> VU.Vector Int
radixByKey keys
    | VU.null keys = VU.empty
    | otherwise = runST $ do
        let !k0 = VU.unsafeHead keys
            !varying = VU.foldl' (\acc k -> acc .|. (k `xor` k0)) 0 keys
            !passes = (64 - countLeadingZeros varying + 7) `div` 8
        pairs <- VU.thaw (VU.imap (\i k -> (k, i)) keys)
        VA.radixSortBy
            passes
            256
            (\p (k, _) -> fromIntegral ((k `unsafeShiftR` (8 * p)) .&. 255))
            pairs
        VU.map snd <$> VU.unsafeFreeze pairs

sortIndices :: (Int -> Int -> Ordering) -> Int -> VU.Vector Int
sortIndices cmp nRows = runST $ do
    withIndexes <- VG.thaw (V.generate nRows id :: V.Vector Int)
    VA.sortBy cmp withIndexes
    sorted <- VG.unsafeFreeze withIndexes
    return (VU.convert sorted)

shuffle ::
    (RandomGen g) =>
    g ->
    DataFrame ->
    DataFrame
shuffle pureGen df =
    let
        indexes = shuffledIndices pureGen (fst (dimensions df))
     in
        df{columns = gatherColumnsPar indexes (columns df)}

shuffledIndices :: (HasCallStack, RandomGen g) => g -> Int -> VU.Vector Int
shuffledIndices pureGen k
    | k < 0 = error $ "Vector index may not be a neative number: " <> show k
    | k == 0 = VU.empty
    | otherwise = shuffleVec pureGen
  where
    shuffleVec :: (RandomGen g) => g -> VU.Vector Int
    shuffleVec g = runST $ do
        vm <- VUM.generate k id
        go vm (k - 1) g
        VU.unsafeFreeze vm

    go _v i _ | i <= 0 = pure ()
    go v i gen =
        let
            (j, nextGen) = randomR (0, i) gen
         in
            VUM.swap v i j *> go v (i - 1) nextGen
