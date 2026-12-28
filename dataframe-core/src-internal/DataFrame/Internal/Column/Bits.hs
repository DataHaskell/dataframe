{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Shared bit-vector slice and normalized 3-state 'ValidityMask'.
module DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    emptyBitSlice,
    allOnesBitSlice,
    allZerosBitSlice,
    sliceBits,
    testBitSlice,
    popCountBits,
    andBits,
    orBits,
    xorBits,
    notBits,
    concatBits,
    gatherBits,
    realignBitsToZero,
    compactBits,
    packBoolsToBitSlice,
    unpackBitSliceToBools,
    buildBitSliceFromValid,
    buildBitSliceFromNulls,
    forSetBits,
    foldlSetBits,

    -- * Normalized 3-state ValidityMask
    mkValidityMask,
    validityNullCount,
    validityIsValidAt,
    sliceValidity,
    andValidity,
    orValidity,
    invertValidity,
    gatherValidity,
    gatherValidityWithSentinel,
    concatValidityMasks,
    validityFromNulls,
    validityFromValidBytes,
    packValidityMask,
    validityToBitmapBytes,
) where

import Control.Monad (forM_, when)
import Control.Monad.ST (ST)
import Data.Bits (
    complement,
    countTrailingZeros,
    popCount,
    setBit,
    testBit,
    unsafeShiftL,
    unsafeShiftR,
    xor,
    (.&.),
    (.|.),
 )
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64, Word8)

-- | O(1)-sliceable bit-packed vector shared by validity masks, Bool columns
data BitSlice = BitSlice
    { bitOffset :: {-# UNPACK #-} !Int
    , bitLength :: {-# UNPACK #-} !Int
    , bitBytes :: {-# UNPACK #-} !(VU.Vector Word8)
    }
    deriving (Show)

instance Eq BitSlice where
    a == b
        | bitLength a /= bitLength b = False
        | bitLength a == 0 = True
        | bitOffset a .&. 7 == 0 && bitOffset b .&. 7 == 0 =
            eqAligned
                (bitLength a)
                (bitOffset a `unsafeShiftR` 3)
                (bitBytes a)
                (bitOffset b `unsafeShiftR` 3)
                (bitBytes b)
        | otherwise =
            let !n = bitLength a
                go !i
                    | i >= n = True
                    | testBitSlice a i == testBitSlice b i = go (i + 1)
                    | otherwise = False
             in go 0

eqAligned :: Int -> Int -> VU.Vector Word8 -> Int -> VU.Vector Word8 -> Bool
eqAligned !n !offA !bsA !offB !bsB =
    let !full = n `unsafeShiftR` 3
        !remBits = n .&. 7
        go !k
            | k >= full =
                remBits == 0
                    || let !mask = (1 `unsafeShiftL` remBits) - 1
                        in (VU.unsafeIndex bsA (offA + full) .&. mask)
                            == (VU.unsafeIndex bsB (offB + full) .&. mask)
            | VU.unsafeIndex bsA (offA + k) == VU.unsafeIndex bsB (offB + k) = go (k + 1)
            | otherwise = False
     in go 0

emptyBitSlice :: BitSlice
emptyBitSlice = BitSlice 0 0 VU.empty

allOnesBitSlice :: Int -> BitSlice
allOnesBitSlice !n
    | n <= 0 = emptyBitSlice
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
            !remBits = n .&. 7
            !lastByte = if remBits == 0 then 0xFF else (1 `unsafeShiftL` remBits) - 1
         in BitSlice 0 n $ VU.create $ do
                mv <- VUM.replicate nBytes (0xFF :: Word8)
                when (remBits /= 0) $ VUM.unsafeWrite mv (nBytes - 1) lastByte
                pure mv

allZerosBitSlice :: Int -> BitSlice
allZerosBitSlice !n
    | n <= 0 = emptyBitSlice
    | otherwise = BitSlice 0 n (VU.replicate ((n + 7) `unsafeShiftR` 3) 0)

-- | O(1) bit-offset slice.
sliceBits :: Int -> Int -> BitSlice -> BitSlice
sliceBits !start !len (BitSlice !off !n !bs) =
    let !s = max 0 (min start n)
        !l = max 0 (min len (n - s))
     in if l == 0 then emptyBitSlice else BitSlice (off + s) l bs
{-# INLINE sliceBits #-}

-- | Test bit @i@ (0-based within the slice).
testBitSlice :: BitSlice -> Int -> Bool
testBitSlice (BitSlice !off _ !bs) !i =
    let !pos = off + i
     in testBit (VU.unsafeIndex bs (pos `unsafeShiftR` 3)) (pos .&. 7)
{-# INLINE testBitSlice #-}

-- | Read byte @k@ (0-based) of a 'BitSlice', shifted to bit offset 0.
readAlignedByte :: BitSlice -> Int -> Word8
readAlignedByte (BitSlice !off !n !bs) !k =
    let !byteOff = (off `unsafeShiftR` 3) + k
        !sh = off .&. 7
        !b0 = VU.unsafeIndex bs byteOff
        !raw
            | sh == 0 = b0
            | otherwise =
                let !b1 =
                        if byteOff + 1 < VU.length bs
                            then VU.unsafeIndex bs (byteOff + 1)
                            else 0
                 in (b0 `unsafeShiftR` sh) .|. (b1 `unsafeShiftL` (8 - sh))
        !validBits = min 8 (n - (k `unsafeShiftL` 3))
        !mask = if validBits >= 8 then 0xFF else (1 `unsafeShiftL` validBits) - 1
     in raw .&. mask
{-# INLINE readAlignedByte #-}

-- | Count set bits in a 'BitSlice'.
popCountBits :: BitSlice -> Int
popCountBits bs@(BitSlice !off !n !bytes)
    | n <= 0 = 0
    | off .&. 7 == 0 =
        let !startByte = off `unsafeShiftR` 3
            !fullBytes = n `unsafeShiftR` 3
            !remBits = n .&. 7
            go !k !acc
                | k >= fullBytes =
                    if remBits == 0
                        then acc
                        else
                            let !mask = (1 `unsafeShiftL` remBits) - 1
                             in acc + popCount (VU.unsafeIndex bytes (startByte + fullBytes) .&. mask)
                | otherwise = go (k + 1) (acc + popCount (VU.unsafeIndex bytes (startByte + k)))
         in go 0 0
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
            go !k !acc
                | k >= nBytes = acc
                | otherwise = go (k + 1) (acc + popCount (readAlignedByte bs k))
         in go 0 0
{-# INLINE popCountBits #-}

zipBitsWith :: (Word8 -> Word8 -> Word8) -> BitSlice -> BitSlice -> BitSlice
zipBitsWith f a b =
    let !n = min (bitLength a) (bitLength b)
        !nBytes = (n + 7) `unsafeShiftR` 3
        !remBits = n .&. 7
        !lastMask = if remBits == 0 then 0xFF else (1 `unsafeShiftL` remBits) - 1
     in if n <= 0
            then emptyBitSlice
            else BitSlice 0 n $ VU.generate nBytes $ \k ->
                let !w = f (readAlignedByte a k) (readAlignedByte b k)
                 in if k == nBytes - 1 then w .&. lastMask else w
{-# INLINE zipBitsWith #-}

andBits, orBits, xorBits :: BitSlice -> BitSlice -> BitSlice
andBits = zipBitsWith (.&.)
orBits = zipBitsWith (.|.)
xorBits = zipBitsWith xor
{-# INLINE andBits #-}
{-# INLINE orBits #-}
{-# INLINE xorBits #-}

notBits :: BitSlice -> BitSlice
notBits a@(BitSlice _ !n _)
    | n <= 0 = emptyBitSlice
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
            !remBits = n .&. 7
            !lastMask = if remBits == 0 then 0xFF else (1 `unsafeShiftL` remBits) - 1
         in BitSlice 0 n $ VU.generate nBytes $ \k ->
                let !w = complement (readAlignedByte a k)
                 in if k == nBytes - 1 then w .&. lastMask else w

-- | Ensure 'bitOffset' is 0, byte length is trimmed to @ceil(n/8)@, and any
realignBitsToZero :: BitSlice -> BitSlice
realignBitsToZero bs@(BitSlice !off !n !bytes)
    | n <= 0 = emptyBitSlice
    | off .&. 7 == 0 =
        let !sByte = off `unsafeShiftR` 3
            !nBytes = (n + 7) `unsafeShiftR` 3
            !remBits = n .&. 7
            !sliced = VU.slice sByte nBytes bytes
            !lastMask = if remBits == 0 then 0xFF else (1 `unsafeShiftL` remBits) - 1
            !lastByte = VU.unsafeIndex sliced (nBytes - 1)
         in if remBits == 0 || (lastByte .&. complement lastMask) == 0
                then BitSlice 0 n sliced
                else BitSlice 0 n $
                    VU.generate nBytes $ \k ->
                        if k == nBytes - 1
                            then lastByte .&. lastMask
                            else VU.unsafeIndex sliced k
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
         in BitSlice 0 n (VU.generate nBytes (readAlignedByte bs))

-- | Realign to offset 0, mask tail bits, and copy to a freshly sized buffer
compactBits :: BitSlice -> BitSlice
compactBits bs@(BitSlice !_ !n _)
    | n <= 0 = emptyBitSlice
    | otherwise =
        let BitSlice _ _ aligned = realignBitsToZero bs
         in BitSlice 0 n (VU.force aligned)

-- | Concatenate bit slices end-to-end at bit granularity.
concatBits :: [BitSlice] -> BitSlice
concatBits slices =
    let !total = sum (map bitLength slices)
        !outBytes = (total + 7) `unsafeShiftR` 3
     in if total <= 0
            then emptyBitSlice
            else BitSlice 0 total $ VU.create $ do
                mv <- VUM.replicate outBytes (0 :: Word8)
                let orInto !idx !w =
                        when (idx < outBytes && w /= 0) $ do
                            old <- VUM.unsafeRead mv idx
                            VUM.unsafeWrite mv idx (old .|. w)
                    splice !bitPos [] = pure ()
                    splice !bitPos (s : rest) = do
                        let !len = bitLength s
                        when (len > 0) $ do
                            let !sh = bitPos .&. 7
                                !byte0 = bitPos `unsafeShiftR` 3
                                !nSrcBytes = (len + 7) `unsafeShiftR` 3
                            forM_ [0 .. nSrcBytes - 1] $ \k -> do
                                let !w = fromIntegral (readAlignedByte s k) :: Word
                                orInto (byte0 + k) (fromIntegral (w `unsafeShiftL` sh))
                                when (sh /= 0) $
                                    orInto (byte0 + k + 1) (fromIntegral (w `unsafeShiftR` (8 - sh)))
                        splice (bitPos + len) rest
                splice 0 slices
                pure mv

-- | Gather bits at row indices @ixs@ (negative indices yield 0).
gatherBits :: VU.Vector Int -> BitSlice -> BitSlice
gatherBits ixs bs =
    let !n = VU.length ixs
        !nBytes = (n + 7) `unsafeShiftR` 3
     in if n <= 0
            then emptyBitSlice
            else BitSlice 0 n $ VU.generate nBytes $ \b ->
                let !base = b `unsafeShiftL` 3
                    !lim = min 8 (n - base)
                    go !k !acc
                        | k >= lim = acc
                        | otherwise =
                            let !r = VU.unsafeIndex ixs (base + k)
                                !acc' =
                                    if r >= 0 && r < bitLength bs && testBitSlice bs r
                                        then setBit acc k
                                        else acc
                             in go (k + 1) acc'
                 in go 0 (0 :: Word8)

packBoolsToBitSlice :: VU.Vector Bool -> BitSlice
packBoolsToBitSlice v =
    let !n = VU.length v
        !nBytes = (n + 7) `unsafeShiftR` 3
     in if n <= 0
            then emptyBitSlice
            else BitSlice 0 n $ VU.generate nBytes $ \b ->
                let !base = b `unsafeShiftL` 3
                    !lim = min 8 (n - base)
                    go !k !acc
                        | k >= lim = acc
                        | VU.unsafeIndex v (base + k) = go (k + 1) (setBit acc k)
                        | otherwise = go (k + 1) acc
                 in go 0 (0 :: Word8)

unpackBitSliceToBools :: BitSlice -> VU.Vector Bool
unpackBitSliceToBools bs =
    VU.generate (bitLength bs) (testBitSlice bs)

buildBitSliceFromValid :: VU.Vector Word8 -> BitSlice
buildBitSliceFromValid v =
    let !n = VU.length v
        !nBytes = (n + 7) `unsafeShiftR` 3
     in if n <= 0
            then emptyBitSlice
            else BitSlice 0 n $ VU.generate nBytes $ \b ->
                let !base = b `unsafeShiftL` 3
                    !lim = min 8 (n - base)
                    go !k !acc
                        | k >= lim = acc
                        | VU.unsafeIndex v (base + k) /= 0 = go (k + 1) (setBit acc k)
                        | otherwise = go (k + 1) acc
                 in go 0 (0 :: Word8)

buildBitSliceFromNulls :: Int -> VU.Vector Int -> BitSlice
buildBitSliceFromNulls !n nullIdxs
    | n <= 0 = emptyBitSlice
    | otherwise =
        let !nBytes = (n + 7) `unsafeShiftR` 3
            !remBits = n .&. 7
            !lastByte = if remBits == 0 then 0xFF else (1 `unsafeShiftL` remBits) - 1
         in BitSlice 0 n $ VU.create $ do
                mv <- VUM.replicate nBytes (0xFF :: Word8)
                when (remBits /= 0) $ VUM.unsafeWrite mv (nBytes - 1) lastByte
                VU.forM_ nullIdxs $ \i ->
                    when (i >= 0 && i < n) $ do
                        let !bIdx = i `unsafeShiftR` 3
                            !bitIdx = i .&. 7
                        cur <- VUM.unsafeRead mv bIdx
                        VUM.unsafeWrite mv bIdx (cur .&. complement (1 `unsafeShiftL` bitIdx))
                pure mv

-- | Iterate set bit positions in ascending order using @countTrailingZeros@.
forSetBits :: (Monad m) => BitSlice -> (Int -> m ()) -> m ()
forSetBits bs action = goByte 0
  where
    !n = bitLength bs
    !nBytes = (n + 7) `unsafeShiftR` 3
    goByte !k
        | k >= nBytes = pure ()
        | otherwise = do
            let !w = fromIntegral (readAlignedByte bs k) :: Word64
            if w == 0
                then goByte (k + 1)
                else goBits (k `unsafeShiftL` 3) w >> goByte (k + 1)
    goBits !base !w
        | w == 0 = pure ()
        | otherwise = do
            let !tz = countTrailingZeros w
            action (base + tz)
            goBits base (w .&. (w - 1))
{-# INLINE forSetBits #-}

-- | Strict left fold over all set bit positions in ascending order using CTZ.
foldlSetBits :: (a -> Int -> a) -> a -> BitSlice -> a
foldlSetBits step !acc0 bs = goByte 0 acc0
  where
    !n = bitLength bs
    !nBytes = (n + 7) `unsafeShiftR` 3
    goByte !k !acc
        | k >= nBytes = acc
        | otherwise =
            let !w = fromIntegral (readAlignedByte bs k) :: Word64
             in if w == 0
                    then goByte (k + 1) acc
                    else goByte (k + 1) (goBits (k `unsafeShiftL` 3) w acc)
    goBits !base !w !acc
        | w == 0 = acc
        | otherwise =
            let !tz = countTrailingZeros w
             in goBits base (w .&. (w - 1)) (step acc (base + tz))
{-# INLINE foldlSetBits #-}

-- * Normalized 3-state ValidityMask

-- | Normalized validity state:

--   * 'AllValid': 0 nulls (including length 0), 0 bytes allocated.
--   * 'AllNull': every row is null (length > 0), 0 bytes allocated.
--   * 'SomeValid': strictly partial (0 < maskNullCount < bitLength maskBits).
data ValidityMask
    = AllValid
    | AllNull
    | SomeValid
        { maskBits :: {-# UNPACK #-} !BitSlice
        , maskNullCount :: {-# UNPACK #-} !Int
        }
    deriving (Eq, Show)

-- | Smart constructor enforcing the 3-state normalization invariant.
mkValidityMask :: BitSlice -> ValidityMask
mkValidityMask bs
    | n <= 0 = AllValid
    | nullCnt == 0 = AllValid
    | nullCnt == n = AllNull
    | otherwise = SomeValid bs nullCnt
  where
    !n = bitLength bs
    !validCnt = popCountBits bs
    !nullCnt = n - validCnt
{-# INLINE mkValidityMask #-}

validityNullCount :: Int -> ValidityMask -> Int
validityNullCount _ AllValid = 0
validityNullCount !n AllNull = n
validityNullCount _ (SomeValid _ !nc) = nc
{-# INLINE validityNullCount #-}

validityIsValidAt :: ValidityMask -> Int -> Bool
validityIsValidAt AllValid _ = True
validityIsValidAt AllNull _ = False
validityIsValidAt (SomeValid bs _) !i = testBitSlice bs i
{-# INLINE validityIsValidAt #-}

sliceValidity :: Int -> Int -> ValidityMask -> ValidityMask
sliceValidity _ !len _ | len <= 0 = AllValid
sliceValidity _ _ AllValid = AllValid
sliceValidity _ _ AllNull = AllNull
sliceValidity !start !len (SomeValid bs _) =
    mkValidityMask (sliceBits start len bs)
{-# INLINE sliceValidity #-}

andValidity :: ValidityMask -> ValidityMask -> ValidityMask
andValidity AllValid m = m
andValidity m AllValid = m
andValidity AllNull _ = AllNull
andValidity _ AllNull = AllNull
andValidity (SomeValid a _) (SomeValid b _) = mkValidityMask (andBits a b)
{-# INLINE andValidity #-}

orValidity :: ValidityMask -> ValidityMask -> ValidityMask
orValidity AllValid _ = AllValid
orValidity _ AllValid = AllValid
orValidity AllNull m = m
orValidity m AllNull = m
orValidity (SomeValid a _) (SomeValid b _) = mkValidityMask (orBits a b)
{-# INLINE orValidity #-}

invertValidity :: Int -> ValidityMask -> ValidityMask
invertValidity !n _ | n <= 0 = AllValid
invertValidity _ AllValid = AllNull
invertValidity _ AllNull = AllValid
invertValidity _ (SomeValid bs _) = mkValidityMask (notBits bs)
{-# INLINE invertValidity #-}

gatherValidity :: VU.Vector Int -> ValidityMask -> ValidityMask
gatherValidity ixs _ | VU.null ixs = AllValid
gatherValidity _ AllValid = AllValid
gatherValidity _ AllNull = AllNull
gatherValidity ixs (SomeValid bs _) = mkValidityMask (gatherBits ixs bs)

gatherValidityWithSentinel :: VU.Vector Int -> ValidityMask -> ValidityMask
gatherValidityWithSentinel ixs vm
    | VU.null ixs = AllValid
    | otherwise =
        let !n = VU.length ixs
            !nBytes = (n + 7) `unsafeShiftR` 3
            bs = BitSlice 0 n $ VU.generate nBytes $ \b ->
                let !base = b `unsafeShiftL` 3
                    !lim = min 8 (n - base)
                    go !k !acc
                        | k >= lim = acc
                        | otherwise =
                            let !r = VU.unsafeIndex ixs (base + k)
                                !ok = r >= 0 && validityIsValidAt vm r
                             in go (k + 1) (if ok then setBit acc k else acc)
                 in go 0 (0 :: Word8)
         in mkValidityMask bs

concatValidityMasks :: [(Int, ValidityMask)] -> ValidityMask
concatValidityMasks parts
    | total <= 0 = AllValid
    | all (\(_, m) -> m == AllValid) parts = AllValid
    | all (\(l, m) -> l == 0 || m == AllNull) parts = AllNull
    | otherwise =
        mkValidityMask $
            concatBits
                [ case m of
                    AllValid -> allOnesBitSlice l
                    AllNull -> allZerosBitSlice l
                    SomeValid bs _ -> bs
                | (l, m) <- parts
                , l > 0
                ]
  where
    !total = sum (map fst parts)

validityFromNulls :: Int -> VU.Vector Int -> ValidityMask
validityFromNulls !n nulls
    | n <= 0 || VU.null nulls = AllValid
    | otherwise = mkValidityMask (buildBitSliceFromNulls n nulls)

validityFromValidBytes :: VU.Vector Word8 -> ValidityMask
validityFromValidBytes v
    | VU.null v = AllValid
    | otherwise = mkValidityMask (buildBitSliceFromValid v)

packValidityMask :: Int -> VUM.MVector s Word8 -> ST s ValidityMask
packValidityMask !n mv = do
    v <- VU.unsafeFreeze (VUM.slice 0 n mv)
    pure (validityFromValidBytes v)

-- | Extract 0-aligned bitmap bytes for FFI/Arrow export when 'SomeValid'.
validityToBitmapBytes :: ValidityMask -> Maybe (VU.Vector Word8)
validityToBitmapBytes (SomeValid bs _) = Just (bitBytes (realignBitsToZero bs))
validityToBitmapBytes _ = Nothing
