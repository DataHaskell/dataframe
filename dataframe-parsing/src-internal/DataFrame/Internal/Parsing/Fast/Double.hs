{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE UnboxedTuples #-}

-- | Fast, bit-exact IEEE 754 round-to-nearest-even @Double@ slice parser.
--
-- Combines four stages:
--
--   1. Single-pass unboxed pointer scanning into @(Word64#, Int#)@.
--   2. Clinger (1990) hardware FP fast path for short exact inputs.
--   3. Eisel-Lemire (2020) + Mushtak-Lemire (2022) 128-bit fast path
--      ("DataFrame.Internal.Parsing.Fast.Double.Pow5").
--   4. Exact 'Integer' fallback ("DataFrame.Internal.Parsing.Fast.Double.Exact")
--      for >19-digit truncated boundary inputs.
module DataFrame.Internal.Parsing.Fast.Double (parseDoubleField#) where

#include "MachDeps.h"

import Data.Bits (Bits (..), countLeadingZeros)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import Data.Word (Word64, Word8)
#ifdef WORDS_BIGENDIAN
import Data.Word (byteSwap64)
#endif
import GHC.Exts
import GHC.Float (castWord64ToDouble)
import GHC.ForeignPtr (ForeignPtr (..))
import GHC.Word (Word64 (..), Word8 (..))

import DataFrame.Internal.Parsing.Fast.Common (isDigitByte, isStripByte)
import DataFrame.Internal.Parsing.Fast.Double.Exact (
    doubleMaxExactDigits,
    exactDoubleBits,
 )
import DataFrame.Internal.Parsing.Fast.Double.Pow5 (
    lookupPow5LE,
    pow5MaxExp,
    pow5MinExp,
 )

----------------------------------------------------------------
-- ASCII byte constants & pointer helpers

asciiZero, asciiDot, asciiPlus, asciiMinus, asciiLowerE, asciiUpperE :: Word8
asciiZero = 0x30 -- '0'
asciiDot = 0x2E -- '.'
asciiPlus = 0x2B -- '+'
asciiMinus = 0x2D -- '-'
asciiLowerE = 0x65 -- 'e'
asciiUpperE = 0x45 -- 'E'

expClampBound :: Int
expClampBound = 10000000

peekByte :: Addr# -> Int# -> Word8
peekByte addr# i# = W8# (indexWord8OffAddr# addr# i#)
{-# INLINE peekByte #-}

isExpMarker :: Word8 -> Bool
isExpMarker c = c == asciiLowerE || c == asciiUpperE
{-# INLINE isExpMarker #-}

hasFractionalPart :: Addr# -> Int# -> Int# -> Bool
hasFractionalPart addr# len# i# =
    isTrue# ((i# +# 1#) <# len#)
        && peekByte addr# i# == asciiDot
        && isDigitByte (peekByte addr# (i# +# 1#))
{-# INLINE hasFractionalPart #-}

word8ToInt# :: Word8 -> Int#
word8ToInt# w = case fromIntegral w :: Int of I# i# -> i#
{-# INLINE word8ToInt# #-}

word8ToWord64# :: Word8 -> Word64#
word8ToWord64# w = case fromIntegral w :: Word64 of W64# w64# -> w64#
{-# INLINE word8ToWord64# #-}

clampInc# :: Int# -> Int#
clampInc# e# = if isTrue# (e# <# 10000000#) then e# +# 1# else e#
{-# INLINE clampInc# #-}

clampDec# :: Int# -> Int#
clampDec# e# = if isTrue# (e# ># -10000000#) then e# -# 1# else e#
{-# INLINE clampDec# #-}

skipStripAddr# :: Addr# -> Int# -> Int# -> Int#
skipStripAddr# addr# = go
  where
    go i# end#
        | isTrue# (i# <# end#) && isStripByte (peekByte addr# i#) = go (i# +# 1#) end#
        | otherwise = i#
{-# INLINE skipStripAddr# #-}

skipStripEndAddr# :: Addr# -> Int# -> Int# -> Int#
skipStripEndAddr# addr# = go
  where
    go i# end#
        | isTrue# (end# ># i#) && isStripByte (peekByte addr# (end# -# 1#)) =
            go i# (end# -# 1#)
        | otherwise = end#
{-# INLINE skipStripEndAddr# #-}

----------------------------------------------------------------
-- Public entry point

-- | Parse a whole strip-tolerant @Double@ field from @[start, end0)@.
-- Result is @(# ok, value #)@ with @ok@ 0 or 1.
parseDoubleField# :: BS.ByteString -> Int -> Int -> (# Int#, Double# #)
parseDoubleField# (BSI.BS (ForeignPtr baseAddr# fpc) _) (I# start#) (I# end0#) =
    runRW# $ \s0 ->
        case parseSlice# baseAddr# start# end0# of
            (# ok#, d# #) -> case touch# fpc s0 of
                _ -> (# ok#, d# #)
{-# INLINE parseDoubleField# #-}

parseSlice# :: Addr# -> Int# -> Int# -> (# Int#, Double# #)
parseSlice# baseAddr# start# end0#
    | isTrue# (i0# >=# end#) = (# 0#, 0.0## #)
    | otherwise =
        let !c0 = peekByte baseAddr# i0#
            !neg = c0 == asciiMinus
            !i1# = if neg || c0 == asciiPlus then i0# +# 1# else i0#
            !sliceLen# = end# -# i1#
         in if isTrue# (sliceLen# <=# 0#)
                then (# 0#, 0.0## #)
                else
                    let !sliceAddr# = plusAddr# baseAddr# i1#
                     in case scanNumber# sliceAddr# sliceLen# of
                            (# n#, mant#, exp10#, tr# #)
                                | isTrue# (n# /=# sliceLen#) -> (# 0#, 0.0## #)
                                | otherwise ->
                                    let !val =
                                            convertDouble
                                                sliceAddr#
                                                n#
                                                (W64# mant#)
                                                (I# exp10#)
                                                (isTrue# (tr# /=# 0#))
                                     in case if neg then negate val else val of
                                            D# d# -> (# 1#, d# #)
  where
    !i0# = skipStripAddr# baseAddr# start# end0#
    !end# = skipStripEndAddr# baseAddr# i0# end0#
{-# NOINLINE parseSlice# #-}

----------------------------------------------------------------
-- IEEE 754 binary64 constants

doubleMaxExactMantissa :: Word64
doubleMaxExactMantissa = 9007199254740991 -- 2^53 - 1

doubleInfBits, doubleImplicitBit, doubleCarryBit, doubleMantissaMask :: Word64
doubleInfBits = 0x7FF0000000000000 -- +Infinity
doubleImplicitBit = 0x0010000000000000 -- 2^52
doubleCarryBit = 0x0020000000000000 -- 2^53
doubleMantissaMask = 0x000FFFFFFFFFFFFF -- 2^52 - 1

-- | Fixed-point @log2(10) * 2^16@; exact for all @q in [-342, 308]@.
log2TenScaled :: Int
log2TenScaled = 152170 + 65536

----------------------------------------------------------------
-- Stage 1: Fast unboxed scanner into (# consumed, mantissa, exp10, truncated #)

-- | Scan an unsigned decimal or exponential number starting at @addr#@
-- of length @len#@. All internal loops are local join points operating on
-- unboxed @Word64#@ and @Int#@ registers.
scanNumber# :: Addr# -> Int# -> (# Int#, Word64#, Int#, Int# #)
scanNumber# addr# len#
    | isTrue# (len# <=# 0#) || not (isDigitByte (peekByte addr# 0#)) =
        (# 0#, wordToWord64# 0##, 0#, 0# #)
    | otherwise = skipLeadZeros 0#
  where
    skipLeadZeros :: Int# -> (# Int#, Word64#, Int#, Int# #)
    skipLeadZeros i#
        | isTrue# (i# <# len#) && peekByte addr# i# == asciiZero =
            skipLeadZeros (i# +# 1#)
        | otherwise =
            scanIntDigits i# (wordToWord64# 0##) 0# 0# 0#

    scanIntDigits ::
        Int# -> Word64# -> Int# -> Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    scanIntDigits i# mant# ndig# exp10# trunc#
        | isTrue# (i# <# len#) && d <= 9 =
            if isTrue# (ndig# <# 19#)
                then
                    scanIntDigits
                        (i# +# 1#)
                        ((mant# `timesWord64#` wordToWord64# 10##) `plusWord64#` word8ToWord64# d)
                        (ndig# +# 1#)
                        exp10#
                        trunc#
                else
                    scanIntDigits
                        (i# +# 1#)
                        mant#
                        ndig#
                        (clampInc# exp10#)
                        (if d /= 0 then 1# else trunc#)
        | otherwise =
            scanDot i# mant# ndig# exp10# trunc#
      where
        d = peekByte addr# i# - asciiZero

    scanDot ::
        Int# -> Word64# -> Int# -> Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    scanDot i# mant# ndig# exp10# trunc#
        | not (hasFractionalPart addr# len# i#) =
            scanExponent i# mant# exp10# trunc#
        | isTrue# (ndig# ==# 0#) =
            skipFracZeros (i# +# 1#) exp10#
        | otherwise =
            scanFracDigits (i# +# 1#) mant# ndig# exp10# trunc#

    skipFracZeros :: Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    skipFracZeros i# exp10#
        | isTrue# (i# <# len#) && peekByte addr# i# == asciiZero =
            skipFracZeros (i# +# 1#) (clampDec# exp10#)
        | otherwise =
            scanFracDigits i# (wordToWord64# 0##) 0# exp10# 0#

    scanFracDigits ::
        Int# -> Word64# -> Int# -> Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    scanFracDigits i# mant# ndig# exp10# trunc#
        | isTrue# (i# <# len#) && d <= 9 =
            if isTrue# (ndig# <# 19#)
                then
                    scanFracDigits
                        (i# +# 1#)
                        ((mant# `timesWord64#` wordToWord64# 10##) `plusWord64#` word8ToWord64# d)
                        (ndig# +# 1#)
                        (exp10# -# 1#)
                        trunc#
                else
                    scanFracDigits
                        (i# +# 1#)
                        mant#
                        ndig#
                        exp10#
                        (if d /= 0 then 1# else trunc#)
        | otherwise =
            scanExponent i# mant# exp10# trunc#
      where
        d = peekByte addr# i# - asciiZero

    scanExponent ::
        Int# -> Word64# -> Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    scanExponent i# mant# exp10# trunc#
        | isTrue# (i# <# len#) && isExpMarker (peekByte addr# i#) =
            scanExpSign i# (i# +# 1#) mant# exp10# trunc#
        | otherwise =
            (# i#, mant#, exp10#, trunc# #)

    scanExpSign ::
        Int# -> Int# -> Word64# -> Int# -> Int# -> (# Int#, Word64#, Int#, Int# #)
    scanExpSign eStart# j# mant# exp10# trunc#
        | isTrue# (j# >=# len#) = (# eStart#, mant#, exp10#, trunc# #)
        | c == asciiMinus = scanExpFirst eStart# (j# +# 1#) 1# mant# exp10# trunc#
        | c == asciiPlus = scanExpFirst eStart# (j# +# 1#) 0# mant# exp10# trunc#
        | otherwise = scanExpFirst eStart# j# 0# mant# exp10# trunc#
      where
        c = peekByte addr# j#

    scanExpFirst ::
        Int# ->
        Int# ->
        Int# ->
        Word64# ->
        Int# ->
        Int# ->
        (# Int#, Word64#, Int#, Int# #)
    scanExpFirst eStart# j# neg# mant# exp10# trunc#
        | isTrue# (j# <# len#) && d <= 9 =
            scanExpDigits (j# +# 1#) (word8ToInt# d) neg# mant# exp10# trunc#
        | otherwise =
            (# eStart#, mant#, exp10#, trunc# #)
      where
        d = peekByte addr# j# - asciiZero

    scanExpDigits ::
        Int# ->
        Int# ->
        Int# ->
        Word64# ->
        Int# ->
        Int# ->
        (# Int#, Word64#, Int#, Int# #)
    scanExpDigits j# acc# neg# mant# exp10# trunc#
        | isTrue# (j# <# len#) && d <= 9 =
            let !acc'# =
                    if isTrue# (acc# <# 10000000#)
                        then (acc# *# 10#) +# word8ToInt# d
                        else acc#
             in scanExpDigits (j# +# 1#) acc'# neg# mant# exp10# trunc#
        | otherwise =
            (# j#, mant#, if isTrue# (neg# /=# 0#) then exp10# -# acc# else exp10# +# acc#, trunc# #)
      where
        d = peekByte addr# j# - asciiZero
{-# INLINE scanNumber# #-}

----------------------------------------------------------------
-- Multi-stage conversion dispatch

convertDouble :: Addr# -> Int# -> Word64 -> Int -> Bool -> Double
convertDouble addr# n# !mant !exp10 !truncated
    | mant == 0 = 0.0
    | isClingerDouble = clingerDouble mant exp10
    | not truncated = castWord64ToDouble (eiselLemireDoubleBits mant exp10)
    | otherwise = bracketDouble addr# n# mant exp10
  where
    !isClingerDouble =
        not truncated
            && mant <= doubleMaxExactMantissa
            && exp10 >= -22
            && exp10 <= 22
{-# INLINE convertDouble #-}

bracketDouble :: Addr# -> Int# -> Word64 -> Int -> Double
bracketDouble addr# n# !mant !exp10
    | loBits == hiBits = castWord64ToDouble loBits
    | otherwise =
        let !(exactM, exactQ) = scanExactInteger doubleMaxExactDigits addr# n#
         in castWord64ToDouble (exactDoubleBits exactM exactQ)
  where
    !loBits = eiselLemireDoubleBits mant exp10
    !hiBits = eiselLemireDoubleBits (mant + 1) exp10
{-# NOINLINE bracketDouble #-}

----------------------------------------------------------------
-- Stage 2: Clinger (1990) hardware FP fast path

clingerDouble :: Word64 -> Int -> Double
clingerDouble !mant !exp10
    | exp10 == 0 = fromIntegral mant
    | exp10 > 0 = fromIntegral mant * pow10Double exp10
    | otherwise = fromIntegral mant / pow10Double (negate exp10)
{-# INLINE clingerDouble #-}

pow10Double :: Int -> Double
pow10Double e = case e of
    0 -> 1e0
    1 -> 1e1
    2 -> 1e2
    3 -> 1e3
    4 -> 1e4
    5 -> 1e5
    6 -> 1e6
    7 -> 1e7
    8 -> 1e8
    9 -> 1e9
    10 -> 1e10
    11 -> 1e11
    12 -> 1e12
    13 -> 1e13
    14 -> 1e14
    15 -> 1e15
    16 -> 1e16
    17 -> 1e17
    18 -> 1e18
    19 -> 1e19
    20 -> 1e20
    21 -> 1e21
    _ -> 1e22
{-# INLINE pow10Double #-}

----------------------------------------------------------------
-- Stage 3: Eisel-Lemire (2020) + Mushtak-Lemire (2022)

lookupPow5Host :: Int -> (# Word64, Word64 #)
lookupPow5Host !q =
    let !(# hi0, lo0 #) = lookupPow5LE q
#ifdef WORDS_BIGENDIAN
     in (# byteSwap64 hi0, byteSwap64 lo0 #)
#else
     in (# hi0, lo0 #)
#endif
{-# INLINE lookupPow5Host #-}

-- | Compute 128-bit @wNorm * pow5(q)@ with lazy 192-bit refinement.
computeProduct :: Word64 -> Int -> (# Word64, Word64 #)
computeProduct !wNorm !q =
    let !(# hi, lo #) = lookupPow5Host q
        !(# upper0, lower0 #) = mul64x64 wNorm hi
     in if (upper0 .&. 0x1FF) == 0x1FF || (lower0 <= 1 && q >= -4 && q < 0)
            then
                let !(# upper2, _ #) = mul64x64 wNorm lo
                    !lowerSum = lower0 + upper2
                    !upper1 = if lowerSum < lower0 then upper0 + 1 else upper0
                 in (# upper1, lowerSum #)
            else (# upper0, lower0 #)
{-# INLINE computeProduct #-}

-- | Apply round-to-nearest-even to a shifted significand with round bit in bit 0.
roundEvenMantissa :: Word64 -> Word64 -> Int -> Int -> Word64
roundEvenMantissa !upper !lower !shiftAmt !q =
    let !mant0 = upper `unsafeShiftR` shiftAmt
        !remMask = (1 `unsafeShiftL` shiftAmt) - 1
        !exactEvenTie =
            (mant0 .&. 3) == 1
                && (upper .&. remMask) == 0
                && lower <= 1
                && q >= -4
                && q <= 23
     in if exactEvenTie
            then mant0 `unsafeShiftR` 1
            else (mant0 + (mant0 .&. 1)) `unsafeShiftR` 1
{-# INLINE roundEvenMantissa #-}

-- | Convert @w * 10^q@ (@w > 0@) to IEEE 754 binary64 bits.
eiselLemireDoubleBits :: Word64 -> Int -> Word64
eiselLemireDoubleBits !w !q
    | q < pow5MinExp = 0
    | q > pow5MaxExp = doubleInfBits
    | otherwise =
        let !lz = countLeadingZeros w
            !wNorm = w `unsafeShiftL` lz
            !(# upper, lower #) = computeProduct wNorm q
            !upperBit = fromIntegral (upper `unsafeShiftR` 63) :: Int
            !p2 = ((log2TenScaled * q) `unsafeShiftR` 16) + 63 - lz + upperBit + 1023
         in roundDouble upper lower p2 upperBit q
{-# INLINE eiselLemireDoubleBits #-}

roundDouble :: Word64 -> Word64 -> Int -> Int -> Int -> Word64
roundDouble !upper !lower !p2 !upperBit !q
    | p2 < -53 = 0
    | p2 <= 0 = roundSubnormalDouble upper (upperBit + 9 + (1 - p2))
    | otherwise = roundNormalDouble upper lower p2 (upperBit + 9) q
{-# INLINE roundDouble #-}

roundSubnormalDouble :: Word64 -> Int -> Word64
roundSubnormalDouble !upper !subShift
    | subShift >= 64 = 0
    | sub1 >= doubleImplicitBit = doubleImplicitBit
    | otherwise = sub1
  where
    sub0 = upper `unsafeShiftR` subShift
    sub1 = (sub0 + (sub0 .&. 1)) `unsafeShiftR` 1
{-# INLINE roundSubnormalDouble #-}

roundNormalDouble :: Word64 -> Word64 -> Int -> Int -> Int -> Word64
roundNormalDouble !upper !lower !p2 !shiftAmt !q
    | p2' >= 2047 = doubleInfBits
    | otherwise = (fromIntegral p2' `unsafeShiftL` 52) .|. (mant' .&. doubleMantissaMask)
  where
    !mant1 = roundEvenMantissa upper lower shiftAmt q
    !(# p2', mant' #)
        | mant1 >= doubleCarryBit = (# p2 + 1, mant1 `unsafeShiftR` 1 #)
        | otherwise = (# p2, mant1 #)
{-# INLINE roundNormalDouble #-}

-- | Full 64x64 -> 128-bit unsigned multiplication returning @(# hi, lo #)@.
mul64x64 :: Word64 -> Word64 -> (# Word64, Word64 #)
#if WORD_SIZE_IN_BITS == 64
#if MIN_VERSION_base(4,16,0)
mul64x64 (W64# a#) (W64# b#) =
    case timesWord2# (word64ToWord# a#) (word64ToWord# b#) of
        (# hi#, lo# #) -> (# W64# (wordToWord64# hi#), W64# (wordToWord64# lo#) #)
#else
mul64x64 (W64# a#) (W64# b#) =
    case timesWord2# a# b# of
        (# hi#, lo# #) -> (# W64# hi#, W64# lo# #)
#endif
#else
mul64x64 a b =
    let !aLo = a .&. 0xFFFFFFFF; !aHi = a `unsafeShiftR` 32
        !bLo = b .&. 0xFFFFFFFF; !bHi = b `unsafeShiftR` 32
        !p0 = aLo * bLo; !p1 = aLo * bHi; !p2 = aHi * bLo; !p3 = aHi * bHi
        !mid = (p0 `unsafeShiftR` 32) + (p1 .&. 0xFFFFFFFF) + (p2 .&. 0xFFFFFFFF)
        !lo  = (p0 .&. 0xFFFFFFFF) .|. (mid `unsafeShiftL` 32)
        !hi  = p3 + (p1 `unsafeShiftR` 32) + (p2 `unsafeShiftR` 32) + (mid `unsafeShiftR` 32)
    in (# hi, lo #)
#endif
{-# INLINE mul64x64 #-}

----------------------------------------------------------------
-- Stage 4 exact scanner (>19-digit boundary inputs)

-- | Re-scan an already-validated @[addr#, addr# + len#)@ slice into an exact
-- @(mantissa :: Integer, exp10 :: Int)@ pair, capping significant digits at
-- @maxDig@ and collapsing any non-zero trailing digits into a sticky @1@.
scanExactInteger :: Int -> Addr# -> Int# -> (Integer, Int)
scanExactInteger !maxDig addr# len# =
    exactSkipLead maxDig addr# len# 0#

exactSkipLead :: Int -> Addr# -> Int# -> Int# -> (Integer, Int)
exactSkipLead !maxDig addr# len# i#
    | isTrue# (i# <# len#) && peekByte addr# i# == asciiZero =
        exactSkipLead maxDig addr# len# (i# +# 1#)
    | otherwise =
        exactIntDigits maxDig addr# len# i# 0 0 0 False

exactIntDigits ::
    Int -> Addr# -> Int# -> Int# -> Integer -> Int -> Int -> Bool -> (Integer, Int)
exactIntDigits !maxDig addr# len# i# !acc !ndig !exp10 !sticky
    | isTrue# (i# <# len#) && d <= 9 =
        if ndig < maxDig
            then
                exactIntDigits
                    maxDig
                    addr#
                    len#
                    (i# +# 1#)
                    (acc * 10 + fromIntegral d)
                    (ndig + 1)
                    exp10
                    sticky
            else
                exactIntDigits
                    maxDig
                    addr#
                    len#
                    (i# +# 1#)
                    acc
                    ndig
                    (exp10 + 1)
                    (sticky || d /= 0)
    | otherwise =
        exactDot maxDig addr# len# i# acc ndig exp10 sticky
  where
    d = peekByte addr# i# - asciiZero

exactDot ::
    Int -> Addr# -> Int# -> Int# -> Integer -> Int -> Int -> Bool -> (Integer, Int)
exactDot !maxDig addr# len# i# !acc !ndig !exp10 !sticky
    | not (hasFractionalPart addr# len# i#) = exactFinish addr# len# i# acc exp10 sticky
    | ndig == 0 = exactSkipFracZeros maxDig addr# len# (i# +# 1#) exp10
    | otherwise = exactFracDigits maxDig addr# len# (i# +# 1#) acc ndig exp10 sticky

exactSkipFracZeros :: Int -> Addr# -> Int# -> Int# -> Int -> (Integer, Int)
exactSkipFracZeros !maxDig addr# len# i# !exp10
    | isTrue# (i# <# len#) && peekByte addr# i# == asciiZero =
        exactSkipFracZeros maxDig addr# len# (i# +# 1#) (exp10 - 1)
    | otherwise =
        exactFracDigits maxDig addr# len# i# 0 0 exp10 False

exactFracDigits ::
    Int -> Addr# -> Int# -> Int# -> Integer -> Int -> Int -> Bool -> (Integer, Int)
exactFracDigits !maxDig addr# len# i# !acc !ndig !exp10 !sticky
    | isTrue# (i# <# len#) && d <= 9 =
        if ndig < maxDig
            then
                exactFracDigits
                    maxDig
                    addr#
                    len#
                    (i# +# 1#)
                    (acc * 10 + fromIntegral d)
                    (ndig + 1)
                    (exp10 - 1)
                    sticky
            else
                exactFracDigits
                    maxDig
                    addr#
                    len#
                    (i# +# 1#)
                    acc
                    ndig
                    exp10
                    (sticky || d /= 0)
    | otherwise =
        exactFinish addr# len# i# acc exp10 sticky
  where
    d = peekByte addr# i# - asciiZero

exactFinish :: Addr# -> Int# -> Int# -> Integer -> Int -> Bool -> (Integer, Int)
exactFinish addr# len# i# !acc !exp10 !sticky =
    let !expFinal
            | isTrue# (i# <# len#) && isExpMarker (peekByte addr# i#) =
                exp10 + exactSignedExp addr# len# (i# +# 1#)
            | otherwise = exp10
     in if sticky then (acc * 10 + 1, expFinal - 1) else (acc, expFinal)

exactSignedExp :: Addr# -> Int# -> Int# -> Int
exactSignedExp addr# len# j#
    | isTrue# (j# >=# len#) = 0
    | c == asciiMinus = negate (exactExpDigits addr# len# (j# +# 1#) 0)
    | c == asciiPlus = exactExpDigits addr# len# (j# +# 1#) 0
    | otherwise = exactExpDigits addr# len# j# 0
  where
    c = peekByte addr# j#

exactExpDigits :: Addr# -> Int# -> Int# -> Int -> Int
exactExpDigits addr# len# j# !acc
    | isTrue# (j# <# len#) && d <= 9 =
        let !acc' = if acc < expClampBound then acc * 10 + fromIntegral d else acc
         in exactExpDigits addr# len# (j# +# 1#) acc'
    | otherwise = acc
  where
    d = peekByte addr# j# - asciiZero
