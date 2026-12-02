{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Fixed-width unsigned 8-bit and 32-bit bitvector synthesis benchmarks.
module Synthesis.Bits (tests) where

import Data.Bits ((.&.), (.|.))
import qualified Data.Bits as B
import Data.Word (Word32, Word8)
import Test.HUnit

import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Synthesis

import Synthesis.Support

bytes :: [Word8]
bytes = [minBound .. maxBound]

byteFunction ::
    String -> Grammar -> [(Word8, Word8)] -> (Word8 -> Word8) -> Test
byteFunction name g ex f = TestLabel name . TestCase $ do
    let spec =
            examples
                (Col "out")
                (fromColumns [("x", DI.fromList (map fst ex)), ("out", DI.fromList (map snd ex))])
    solvesOn
        name
        (synthesize defaultSynthesisConfig g spec)
        (fromColumns [("x", DI.fromList bytes)])
        (map f bytes)

clearLowestSetBit :: Test
clearLowestSetBit =
    byteFunction
        "clear lowest set bit"
        (onlyOps ["&", "-"] (bitvector @Word8))
        [(0x2C, 0x28), (0x0C, 0x08), (0x20, 0x00)]
        (\v -> v .&. (v - 1))

isolateLowestSetBit :: Test
isolateLowestSetBit =
    byteFunction
        "isolate lowest set bit"
        (bitvector @Word8)
        [(0x2C, 0x04), (0x0C, 0x04), (0x20, 0x20), (0x07, 0x01)]
        (\v -> v .&. negate v)

powerOfTwo :: Test
powerOfTwo = TestLabel "power of two" . TestCase $ do
    let isPow v = v > 0 && v .&. (v - 1) == 0
        sample = [0, 1, 2, 3, 4, 6, 8, 12, 16, 64, 96, 128, 255] :: [Word8]
        spec =
            examples
                (Col "out")
                (fromColumns [("x", DI.fromList sample), ("out", DI.fromList (map isPow sample))])
        g = bitvector @Word8 <> comparisons @Word8 <> boolean
    solvesOn
        "power of two"
        (synthesize defaultSynthesisConfig g spec)
        (fromColumns [("x", DI.fromList bytes)])
        (map isPow bytes)

multiplyBy8 :: Test
multiplyBy8 =
    byteFunction
        "multiply by 8"
        (onlyOps ["<<"] (bitvector @Word8))
        [(1, 8), (3, 24), (5, 40)]
        (* 8)

lowByte :: Test
lowByte = TestLabel "extract low byte" . TestCase $ do
    let ex = [(0x1234, 0x34), (0xABCDEF, 0xEF), (0xFF00, 0x00)] :: [(Word32, Word32)]
        spec =
            examples
                (Col "out")
                (fromColumns [("x", DI.fromList (map fst ex)), ("out", DI.fromList (map snd ex))])
        hx = [0, 0x100, 0xDEADBEEF, 0x7F7F] :: [Word32]
    solvesOn
        "extract low byte"
        (synthesize defaultSynthesisConfig (bitvector @Word32) spec)
        (fromColumns [("x", DI.fromList hx)])
        (map (.&. 0xFF) hx)

bitSelect :: Test
bitSelect = TestLabel "conditional bit selection" . TestCase $ do
    let sel a b m = (a .&. m) .|. (b .&. B.complement m)
        as = [0xFF, 0x00, 0xA3, 0x0F, 0x3C] :: [Word8]
        bs = [0x0F, 0xF1, 0x55, 0xF0, 0x66] :: [Word8]
        ms = [0xF0, 0x0F, 0xFF, 0x3C, 0x81] :: [Word8]
        inputs = [("a", DI.fromList as), ("b", DI.fromList bs), ("mask", DI.fromList ms)]
        spec =
            examples
                (Col "out")
                (fromColumns (inputs ++ [("out", DI.fromList (zipWith3 sel as bs ms))]))
        ha = [0x12, 0xF0, 0x99] :: [Word8]
        hb = [0x34, 0x0F, 0x66] :: [Word8]
        hm = [0x0F, 0xCC, 0xA5] :: [Word8]
        logicOnly = onlyOps ["&", "|", "xor", "complement"] (bitvector @Word8)
    solvesOn
        "conditional bit selection"
        (synthesize defaultSynthesisConfig logicOnly spec)
        ( fromColumns
            [("a", DI.fromList ha), ("b", DI.fromList hb), ("mask", DI.fromList hm)]
        )
        (zipWith3 sel ha hb hm)

swapNibbles :: Test
swapNibbles =
    byteFunction
        "swap bit fields"
        (bitvector @Word8)
        [(0x12, 0x21), (0xAB, 0xBA), (0xF0, 0x0F), (0x5C, 0xC5)]
        (\v -> B.shiftL v 4 .|. B.shiftR v 4)

tests :: [Test]
tests =
    [ clearLowestSetBit
    , isolateLowestSetBit
    , powerOfTwo
    , multiplyBy8
    , lowByte
    , bitSelect
    , swapNibbles
    ]
