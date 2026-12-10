{-# LANGUAGE BangPatterns #-}

-- | Stage 4 exact arbitrary-precision fallback for decimal-to-IEEE-754
-- 'Double' conversion. Invoked only when an input has more than 19 significant
-- digits and sits on a rounding boundary that the 128-bit fast path cannot
-- disambiguate.
--
-- Uses direct 'Integer' bit-shifts and a single 'quotRem' (avoiding
-- 'Data.Ratio' and its 'gcd' overhead).
module DataFrame.Internal.Parsing.Fast.Double.Exact (
    exactDoubleBits,
    doubleMaxExactDigits,
) where

import Data.Bits (Bits (..), countLeadingZeros)
import Data.Word (Word64)

-- | Maximum significant decimal digits needed for exact IEEE 754 binary64 rounding.
doubleMaxExactDigits :: Int
doubleMaxExactDigits = 768

-- IEEE 754 binary64 format parameters.
fmtPrecision :: Int
fmtPrecision = 53

fmtBias :: Int
fmtBias = 1023

fmtMaxBiasedExp :: Int
fmtMaxBiasedExp = 2047

fmtMinSubnormalExp :: Int
fmtMinSubnormalExp = -1074

-- | Exact IEEE 754 binary64 bit pattern for @m * 10^q@ (@m >= 0@).
exactDoubleBits :: Integer -> Int -> Word64
exactDoubleBits !m !q
    | m <= 0 = 0
    | otherwise = packIEEEBits kOut sigOut
  where
    !(num, den) = toUnreducedFraction m q
    !k0 = initialShift num den q
    !(kAligned, sig0, r0, d0) = alignSignificand num den q k0
    !sig1 = roundHalfToEven sig0 r0 d0
    !(kOut, sigOut) = carrySignificand kAligned sig1

-- | Express @m * 10^q@ as @(num / den) * 2^q@ without computing @gcd@.
toUnreducedFraction :: Integer -> Int -> (Integer, Integer)
toUnreducedFraction !m !q
    | q >= 0 = (m * (5 ^ q), 1)
    | otherwise = (m, 5 ^ negate q)

-- | Initial binary shift estimate @k0 = max (floor(log2(value)) - 52) (-1074)@.
initialShift :: Integer -> Integer -> Int -> Int
initialShift !num !den !q =
    let !e0 = q + integerBitLength num - integerBitLength den
     in max (e0 - (fmtPrecision - 1)) fmtMinSubnormalExp

-- | Compute @(sig, rem, den')@ such that @(num / den) * 2^(q - k) = sig + rem / den'@.
divideAtShift :: Integer -> Integer -> Int -> Int -> (Integer, Integer, Integer)
divideAtShift !num !den !q !k
    | s >= 0 = let !(sig, r) = (num `unsafeShiftL` s) `quotRem` den in (sig, r, den)
    | otherwise =
        let !den' = den `unsafeShiftL` negate s
            !(sig, r) = num `quotRem` den'
         in (sig, r, den')
  where
    !s = q - k

-- | Adjust shift @k@ by at most 1 so @sig@ has the exact target significand width.
alignSignificand ::
    Integer -> Integer -> Int -> Int -> (Int, Integer, Integer, Integer)
alignSignificand !num !den !q !k
    | sig >= maxSig = alignSignificand num den q (k + 1)
    | sig < minNormalSig && k > fmtMinSubnormalExp =
        alignSignificand num den q (k - 1)
    | otherwise = (k, sig, r, d)
  where
    !(sig, r, d) = divideAtShift num den q k
    !minNormalSig = (1 :: Integer) `unsafeShiftL` (fmtPrecision - 1)
    !maxSig = (1 :: Integer) `unsafeShiftL` fmtPrecision

-- | Round-to-nearest-even using the exact remainder @r / d@.
roundHalfToEven :: Integer -> Integer -> Integer -> Integer
roundHalfToEven !sig !r !d = case compare (r `unsafeShiftL` 1) d of
    LT -> sig
    GT -> sig + 1
    EQ -> if odd sig then sig + 1 else sig

-- | Normalize a rounding carry out of the significand.
carrySignificand :: Int -> Integer -> (Int, Integer)
carrySignificand !k !sig
    | sig >= maxSig = (k + 1, sig `unsafeShiftR` 1)
    | otherwise = (k, sig)
  where
    !maxSig = (1 :: Integer) `unsafeShiftL` fmtPrecision

-- | Pack binary shift @k@ and rounded significand @sig@ into IEEE 754 bits.
packIEEEBits :: Int -> Integer -> Word64
packIEEEBits !k !sig
    | sig < minNormalSig = fromInteger sig
    | biasedExp >= fmtMaxBiasedExp = fromIntegral fmtMaxBiasedExp `unsafeShiftL` fracBits
    | otherwise =
        (fromIntegral biasedExp `unsafeShiftL` fracBits)
            .|. (fromInteger sig .&. mantMask)
  where
    !fracBits = fmtPrecision - 1
    !minNormalSig = (1 :: Integer) `unsafeShiftL` fracBits
    !mantMask = (1 `unsafeShiftL` fracBits) - 1
    !biasedExp = k + fracBits + fmtBias

-- | Bit length of a positive 'Integer' (@floor(log2 n) + 1@).
integerBitLength :: Integer -> Int
integerBitLength = go 0
  where
    go !acc !n
        | n == 0 = acc
        | n >= 0x10000000000000000 = go (acc + 64) (n `unsafeShiftR` 64)
        | otherwise = acc + (64 - countLeadingZeros (fromInteger n :: Word64))
