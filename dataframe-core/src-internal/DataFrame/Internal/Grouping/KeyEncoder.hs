{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Unified vectorized KeyEncoder (DuckDB CompressedMaterialization /
module DataFrame.Internal.Grouping.KeyEncoder (
    DenseField (..),
    WordField (..),
    KeyEncoder (..),
    denseKeyDomainLimit,
    buildKeyEncoder,
    encodeDenseMorsel,
    decodeDenseKeys,
    encodeWordMorsel,
    decodeWordKeys,
    hashWord64,
) where

import Control.Monad.ST (ST)
import Data.Bits (
    countLeadingZeros,
    unsafeShiftL,
    unsafeShiftR,
    xor,
    (.&.),
    (.|.),
 )
import Data.Int (Int32, Int64)
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import GHC.Conc (pseq)

import DataFrame.Internal.Column.Base (
    Column (..),
    columnLength,
 )
import DataFrame.Internal.Column.Bits (
    BitSlice,
    ValidityMask (..),
    packBoolsToBitSlice,
    testBitSlice,
 )
import DataFrame.Internal.Column.Conversion (fromUnboxedVector)
import DataFrame.Internal.Column.Logical (
    Columnable,
    LogicalType (..),
    PrimitiveTag (..),
 )
import DataFrame.Internal.Column.Physical (
    DictionaryProperties (..),
    IndexVector (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    mkDictionaryArray,
    primI64ToIntVec,
 )
import DataFrame.Internal.Control.Parallel (
    parGenerateUnboxedST,
    parMapWith,
    parThreshold,
 )
import DataFrame.Internal.Grouping.Direct (directGroupThreshold, rangeOf)

-- | Maximum product of key domains for 'DenseKeyDomain'.
denseKeyDomainLimit :: Int
denseKeyDomainLimit = directGroupThreshold

-- | One key column inside a 'DenseKeyDomain' (mixed-radix Int code).
data DenseField where
    DFInt ::
        !Int -> -- domain (mx - mn + 1)
        !Int -> -- minVal
        !(VU.Vector Int) ->
        !(LogicalType a) ->
        DenseField
    DFBool ::
        !BitSlice ->
        !(LogicalType a) ->
        DenseField
    DFDict32 ::
        (Columnable a) =>
        !Int -> -- cardinality
        !(VU.Vector Int32) ->
        !PhysicalArray -> -- dictionaryValues
        !DictionaryProperties ->
        !(LogicalType a) ->
        DenseField

-- | One key column inside a 'NormalizedWordKey' (bit-packed Word64).
data WordField where
    WFInt ::
        !Int -> -- bit shift
        !Int -> -- bit width
        !Int -> -- minVal
        !(VU.Vector Int) ->
        !(LogicalType a) ->
        WordField
    WFBool ::
        !Int -> -- bit shift
        !BitSlice ->
        !(LogicalType a) ->
        WordField
    WFDict32 ::
        (Columnable a) =>
        !Int -> -- bit shift
        !Int -> -- bit width
        !(VU.Vector Int32) ->
        !PhysicalArray -> -- dictionaryValues
        !DictionaryProperties ->
        !(LogicalType a) ->
        WordField

-- | Physical key representation chosen by 'buildKeyEncoder'.
data KeyEncoder
    = DenseKeyDomain
        { dkDomain :: !Int
        , dkFields :: ![DenseField]
        }
    | NormalizedWordKey
        { wkTotalBits :: !Int
        , wkFields :: ![WordField]
        }
    | RowHandleKey
        { rhCols :: ![Column]
        }

ceilLog2 :: Int -> Int
ceilLog2 x
    | x <= 1 = 1
    | otherwise = 64 - countLeadingZeros (x - 1)
{-# INLINE ceilLog2 #-}

-- | Classify a list of key columns into the tightest vectorized 'KeyEncoder'.
buildKeyEncoder :: [Column] -> KeyEncoder
buildKeyEncoder [] = RowHandleKey []
buildKeyEncoder cols@(c0 : _)
    | columnLength c0 <= 0 = RowHandleKey cols
    | Just enc <- tryNormalized cols = enc
    | otherwise = RowHandleKey cols

-- | Intermediate classified key before choosing Dense vs Word64.
data RawKey where
    RKInt :: !Int -> !Int -> !(VU.Vector Int) -> !(LogicalType a) -> RawKey
    RKBool :: !BitSlice -> !(LogicalType a) -> RawKey
    RKDict32 ::
        (Columnable a) =>
        !Int ->
        !(VU.Vector Int32) ->
        !PhysicalArray ->
        !DictionaryProperties ->
        !(LogicalType a) ->
        RawKey

rawDomain :: RawKey -> Int
rawDomain (RKInt d _ _ _) = d
rawDomain (RKBool _ _) = 2
rawDomain (RKDict32 c _ _ _ _) = c
{-# INLINE rawDomain #-}

rawBits :: RawKey -> Int
rawBits (RKInt d _ _ _) = ceilLog2 d
rawBits (RKBool _ _) = 1
rawBits (RKDict32 c _ _ _ _) = ceilLog2 c
{-# INLINE rawBits #-}

tryNormalized :: [Column] -> Maybe KeyEncoder
tryNormalized cols = do
    -- O(k) structural precheck before any parallel rangeOf scan
    if not (all isEligible cols)
        then Nothing
        else do
            rks <- traverse classifyOne cols
            case tryDenseDomain 1 rks of
                Just dom -> Just (DenseKeyDomain dom (map toDenseField rks))
                Nothing -> do
                    (totalBits, wfsRev) <- packWordFields 0 [] rks
                    if totalBits > 0 && totalBits <= 64
                        then Just (NormalizedWordKey totalBits (reverse wfsRev))
                        else Nothing
  where
    isEligible (Column lt (PhysicalArray !n AllValid st)) | n > 0 = case st of
        PrimitiveStorage (PrimI64 _) -> isIntLt lt
        PrimitiveStorage (PrimBit _) -> isBoolLt lt
        DictionaryStorage (Indices32 _) props vals ->
            dictionaryIsUnique props
                && let !card = arrayLength vals in card >= 1 && card <= (1 `unsafeShiftL` 30)
        _ -> False
    isEligible _ = False

    isIntLt (LPrimitive PInt) = True
    isIntLt (LNullable (LPrimitive PInt)) = True
    isIntLt _ = False

    isBoolLt (LPrimitive PBool) = True
    isBoolLt (LNullable (LPrimitive PBool)) = True
    isBoolLt _ = False

    classifyOne (Column lt (PhysicalArray _ AllValid st)) = case st of
        PrimitiveStorage (PrimI64 v) ->
            let !iv = primI64ToIntVec v
                (!mn, !mx) = rangeOf iv
                !spanW = fromIntegral mx - fromIntegral mn :: Word64
             in if mx >= mn && spanW < (1 `unsafeShiftL` 62)
                    then Just (RKInt (fromIntegral spanW + 1) mn iv lt)
                    else Nothing
        PrimitiveStorage (PrimBit bs) -> Just (RKBool bs lt)
        DictionaryStorage (Indices32 s) props vals ->
            Just (RKDict32 (arrayLength vals) s vals props lt)
        _ -> Nothing
    classifyOne _ = Nothing

    tryDenseDomain !acc [] = Just acc
    tryDenseDomain !acc (rk : rest) =
        let !d = rawDomain rk
         in if d < 1 || d > denseKeyDomainLimit || acc > denseKeyDomainLimit `div` d
                then Nothing
                else tryDenseDomain (acc * d) rest

    toDenseField (RKInt d mn v lt) = DFInt d mn v lt
    toDenseField (RKBool bs lt) = DFBool bs lt
    toDenseField (RKDict32 c s vals props lt) = DFDict32 c s vals props lt

    packWordFields !sh acc [] = Just (sh, acc)
    packWordFields !sh acc (rk : rest) =
        let !b = rawBits rk
            !sh' = sh + b
         in if sh' > 64
                then Nothing
                else
                    let !wf = case rk of
                            RKInt _ mn v lt -> WFInt sh b mn v lt
                            RKBool bs lt -> WFBool sh bs lt
                            RKDict32 _ s vals props lt -> WFDict32 sh b s vals props lt
                     in packWordFields sh' (wf : acc) rest

-- | Column-by-column L1 morsel encoding of 'DenseField's into
encodeDenseMorsel :: [DenseField] -> VUM.MVector s Int -> Int -> Int -> ST s ()
encodeDenseMorsel [] dst !lo !hi = VUM.set (VUM.unsafeSlice 0 (hi - lo) dst) 0
encodeDenseMorsel (f0 : rest) dst !lo !hi = do
    writeFirst f0
    mapM_ foldNext rest
  where
    !len = hi - lo
    writeFirst (DFInt _ !mn v _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite dst j (VU.unsafeIndex v (lo + j) - mn)
                go (j + 1)
    writeFirst (DFBool bs _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite dst j (if testBitSlice bs (lo + j) then 1 else 0)
                go (j + 1)
    writeFirst (DFDict32 _ s _ _ _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                VUM.unsafeWrite dst j (fromIntegral (VU.unsafeIndex s (lo + j)))
                go (j + 1)
    foldNext (DFInt !d !mn v _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                VUM.unsafeWrite dst j (acc * d + (VU.unsafeIndex v (lo + j) - mn))
                go (j + 1)
    foldNext (DFBool bs _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                let !b = if testBitSlice bs (lo + j) then 1 else 0
                VUM.unsafeWrite dst j (acc * 2 + b)
                go (j + 1)
    foldNext (DFDict32 !d s _ _ _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                VUM.unsafeWrite dst j (acc * d + fromIntegral (VU.unsafeIndex s (lo + j)))
                go (j + 1)
{-# INLINE encodeDenseMorsel #-}

-- | Decode all output key columns in O(G) directly from active dense
decodeDenseKeys :: [DenseField] -> VU.Vector Int -> [Column]
decodeDenseKeys fields codes =
    let !nKeys = VU.length codes
        -- Compute right-to-left suffix strides so field i extracts (code
        doms = map denseFieldDom fields
        strides = drop 1 (scanr (*) 1 doms)
        specs = zip3 fields doms strides
     in if nKeys >= parThreshold && length specs >= 2
            then parMapWith forceDecoded (decodeOne nKeys) specs
            else map (decodeOne nKeys) specs
  where
    denseFieldDom (DFInt d _ _ _) = d
    denseFieldDom (DFBool _ _) = 2
    denseFieldDom (DFDict32 d _ _ _ _) = d

    forceDecoded (Column _ (PhysicalArray !_ _ st)) = case st of
        PrimitiveStorage (PrimI64 !v) -> v `pseq` ()
        PrimitiveStorage (PrimBit !_) -> ()
        DictionaryStorage (Indices32 !v) _ _ -> v `pseq` ()
        _ -> ()

    extract !stride !dom !c
        | stride == 1 = c `rem` dom
        | otherwise = (c `quot` stride) `rem` dom
    {-# INLINE extract #-}

    decodeOne !nKeys (DFInt _ !mn _ lt, !dom, !stride) =
        let !v =
                parGenerateUnboxedST parThreshold nKeys $ \mv !lo !hi ->
                    let !len = hi - lo
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                let !c = VU.unsafeIndex codes (lo + j)
                                    !val = extract stride dom c + mn
                                VUM.unsafeWrite mv j (fromIntegral val :: Int64)
                                go (j + 1)
                     in go 0
         in case lt of
                LPrimitive PInt ->
                    Column
                        (LPrimitive PInt)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimI64 v)))
                LNullable (LPrimitive PInt) ->
                    Column
                        (LNullable (LPrimitive PInt))
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimI64 v)))
                _ -> fromUnboxedVector (primI64ToIntVec v)
    decodeOne !nKeys (DFBool _ lt, !dom, !stride) =
        let !bs =
                packBoolsToBitSlice $
                    VU.generate nKeys (\i -> extract stride dom (VU.unsafeIndex codes i) /= 0)
         in case lt of
                LPrimitive PBool ->
                    Column
                        (LPrimitive PBool)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
                LNullable (LPrimitive PBool) ->
                    Column
                        (LNullable (LPrimitive PBool))
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
                _ ->
                    Column
                        (LPrimitive PBool)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
    decodeOne !nKeys (DFDict32 _ _ vals props lt, !dom, !stride) =
        let !outCodes =
                parGenerateUnboxedST parThreshold nKeys $ \mv !lo !hi ->
                    let !len = hi - lo
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                let !c = VU.unsafeIndex codes (lo + j)
                                VUM.unsafeWrite mv j (fromIntegral (extract stride dom c) :: Int32)
                                go (j + 1)
                     in go 0
         in Column
                lt
                ( mkDictionaryArray
                    AllValid
                    (Indices32 outCodes)
                    props{dictionaryIsUnique = False}
                    vals
                )

-- | Column-by-column L1 morsel bit-packing of 'WordField's into
encodeWordMorsel :: [WordField] -> VUM.MVector s Word64 -> Int -> Int -> ST s ()
encodeWordMorsel [] dst !lo !hi = VUM.set (VUM.unsafeSlice 0 (hi - lo) dst) 0
encodeWordMorsel (f0 : rest) dst !lo !hi = do
    writeFirst f0
    mapM_ orField rest
  where
    !len = hi - lo
    writeFirst (WFInt !sh _ !mn v _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !w = fromIntegral (VU.unsafeIndex v (lo + j) - mn) `unsafeShiftL` sh
                VUM.unsafeWrite dst j w
                go (j + 1)
    writeFirst (WFBool !sh bs _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !w = (if testBitSlice bs (lo + j) then 1 else 0 :: Word64) `unsafeShiftL` sh
                VUM.unsafeWrite dst j w
                go (j + 1)
    writeFirst (WFDict32 !sh _ s _ _ _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                let !w = fromIntegral (VU.unsafeIndex s (lo + j)) `unsafeShiftL` sh
                VUM.unsafeWrite dst j w
                go (j + 1)
    orField (WFInt !sh _ !mn v _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                let !w = fromIntegral (VU.unsafeIndex v (lo + j) - mn) `unsafeShiftL` sh
                VUM.unsafeWrite dst j (acc .|. w)
                go (j + 1)
    orField (WFBool !sh bs _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                let !w = (if testBitSlice bs (lo + j) then 1 else 0 :: Word64) `unsafeShiftL` sh
                VUM.unsafeWrite dst j (acc .|. w)
                go (j + 1)
    orField (WFDict32 !sh _ s _ _ _) = go 0
      where
        go !j
            | j >= len = pure ()
            | otherwise = do
                acc <- VUM.unsafeRead dst j
                let !w = fromIntegral (VU.unsafeIndex s (lo + j)) `unsafeShiftL` sh
                VUM.unsafeWrite dst j (acc .|. w)
                go (j + 1)
{-# INLINE encodeWordMorsel #-}

-- | Decode all output key columns in O(G) directly from packed 'Word64' keys.
decodeWordKeys :: [WordField] -> VU.Vector Word64 -> [Column]
decodeWordKeys fields keys =
    let !nKeys = VU.length keys
     in if nKeys >= parThreshold && length fields >= 2
            then parMapWith forceDecoded (decodeOne nKeys) fields
            else map (decodeOne nKeys) fields
  where
    forceDecoded (Column _ (PhysicalArray !_ _ st)) = case st of
        PrimitiveStorage (PrimI64 !v) -> v `pseq` ()
        PrimitiveStorage (PrimBit !_) -> ()
        DictionaryStorage (Indices32 !v) _ _ -> v `pseq` ()
        _ -> ()
    decodeOne !nKeys (WFInt !sh !bits !mn _ lt) =
        let !mask = if bits == 64 then maxBound else (1 `unsafeShiftL` bits) - 1 :: Word64
            !v =
                parGenerateUnboxedST parThreshold nKeys $ \mv !lo !hi ->
                    let !len = hi - lo
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                let !k = VU.unsafeIndex keys (lo + j)
                                    !val = fromIntegral ((k `unsafeShiftR` sh) .&. mask) + mn
                                VUM.unsafeWrite mv j (fromIntegral val :: Int64)
                                go (j + 1)
                     in go 0
         in case lt of
                LPrimitive PInt ->
                    Column
                        (LPrimitive PInt)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimI64 v)))
                LNullable (LPrimitive PInt) ->
                    Column
                        (LNullable (LPrimitive PInt))
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimI64 v)))
                _ -> fromUnboxedVector (primI64ToIntVec v)
    decodeOne !nKeys (WFBool !sh _ lt) =
        let !bs =
                packBoolsToBitSlice $
                    VU.generate nKeys (\i -> ((VU.unsafeIndex keys i `unsafeShiftR` sh) .&. 1) /= 0)
         in case lt of
                LPrimitive PBool ->
                    Column
                        (LPrimitive PBool)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
                LNullable (LPrimitive PBool) ->
                    Column
                        (LNullable (LPrimitive PBool))
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
                _ ->
                    Column
                        (LPrimitive PBool)
                        (PhysicalArray nKeys AllValid (PrimitiveStorage (PrimBit bs)))
    decodeOne !nKeys (WFDict32 !sh !bits _ vals props lt) =
        let !mask = (1 `unsafeShiftL` bits) - 1 :: Word64
            !codes =
                parGenerateUnboxedST parThreshold nKeys $ \mv !lo !hi ->
                    let !len = hi - lo
                        go !j
                            | j >= len = pure ()
                            | otherwise = do
                                let !k = VU.unsafeIndex keys (lo + j)
                                    !c = fromIntegral ((k `unsafeShiftR` sh) .&. mask) :: Int32
                                VUM.unsafeWrite mv j c
                                go (j + 1)
                     in go 0
         in Column
                lt
                ( mkDictionaryArray
                    AllValid
                    (Indices32 codes)
                    props{dictionaryIsUnique = False}
                    vals
                )

-- | Mix a 64-bit packed key for uniform radix partitioning & open-addressing
hashWord64 :: Word64 -> Word64
hashWord64 !k =
    let !x = k * 0x9E3779B97F4A7C15
     in x `xor` (x `unsafeShiftR` 32)
{-# INLINE hashWord64 #-}
