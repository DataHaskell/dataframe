{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE Strict #-}

-- | Maps @(row, col)@ to a byte range of the input without copying.
module DataFrame.IO.CSV.Internal.Slice (
    FieldCtx (..),
    FieldLayout (..),
    compactRows,
    withFieldSlice,
    withParseSlice,
    sliceBS,
    decodeSlice,
    extractField,
    unescapeDoubledQuotes,
    stripBom,
) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Unsafe as BSU
import qualified Data.Text as Text
import qualified Data.Text.Encoding as TextEncoding
import qualified Data.Vector.Storable as VS

import Data.Text (Text)
import Data.Word (Word16, Word32, Word8)
import Foreign.C.Types (CSize)

import DataFrame.IO.CSV.Internal.Index (cr, quote)

-- | Maps @(row, col)@ to a byte span (pullback from raw bytes to cell slices).
data FieldLayout
    = LayoutFlat !(VS.Vector CSize) !(VS.Vector Int)
    | LayoutRows !(VS.Vector Int) !(VS.Vector Word16) !Int
    | LayoutUniform !(VS.Vector CSize) !Int
    | LayoutUniform32 !(VS.Vector Word32) !Int

-- | Everything needed to resolve a field slice, shared by all columns.
data FieldCtx = FieldCtx
    { fcFile :: !(VS.Vector Word8)
    -- ^ File content (BOM already stripped), no padding.
    , fcBS :: !BS.ByteString
    -- ^ Zero-copy 'BS.ByteString' view of 'fcFile'.
    , fcLayout :: !FieldLayout
    -- ^ Delimiter index (flat, or row-compacted by 'compactRows').
    , fcContentLen :: !Int
    , fcTrim :: !Bool
    -- ^ 'DataFrame.IO.CSV.trimUnquoted'.
    }

compactRows ::
    Int -> VS.Vector CSize -> VS.Vector Int -> Int -> Maybe FieldLayout
compactRows _contentLen delims rowEnds stride
    | totalRows == 0 || stride <= 0 = Nothing
    | VS.length delims /= totalRows * stride = Nothing
    | otherwise =
        let check !r !base
                | r >= totalRows = True
                | VS.unsafeIndex rowEnds r /= base + stride - 1 = False
                | otherwise = check (r + 1) (base + stride)
         in if check 0 0
                then Just (LayoutUniform delims stride)
                else Nothing
  where
    totalRows = VS.length rowEnds

-- | Resolve field @col@ of row @r@ and continue with its byte range.
{-# INLINE withFieldSlice #-}
withFieldSlice :: FieldCtx -> Int -> Int -> (Int -> Int -> Bool -> r) -> r
withFieldSlice ctx r col k = case fcLayout ctx of
    LayoutUniform32 delims stride ->
        if col >= stride
            then k 0 0 False
            else
                let !boundaryIdx = r * stride + col
                    !fieldEndRaw =
                        fromIntegral (VS.unsafeIndex delims boundaryIdx) :: Int
                    !fieldEndClamped = min fieldEndRaw (fcContentLen ctx)
                    !fieldStart =
                        if boundaryIdx == 0
                            then 0
                            else
                                fromIntegral
                                    (VS.unsafeIndex delims (boundaryIdx - 1))
                                    + 1
                 in finish fieldStart fieldEndClamped
    LayoutUniform delims stride ->
        if col >= stride
            then k 0 0 False
            else
                let !boundaryIdx = r * stride + col
                    !fieldEndRaw =
                        fromIntegral (VS.unsafeIndex delims boundaryIdx) :: Int
                    !fieldEndClamped = min fieldEndRaw (fcContentLen ctx)
                    !fieldStart =
                        if boundaryIdx == 0
                            then 0
                            else
                                fromIntegral
                                    (VS.unsafeIndex delims (boundaryIdx - 1))
                                    + 1
                 in finish fieldStart fieldEndClamped
    LayoutRows starts deltas stride ->
        if col >= stride
            then k 0 0 False
            else
                let !rowStart = VS.unsafeIndex starts r
                    !fieldEndClamped =
                        rowStart
                            + fromIntegral (VS.unsafeIndex deltas (r * stride + col))
                    !fieldStart =
                        if col == 0
                            then rowStart
                            else
                                rowStart
                                    + fromIntegral
                                        (VS.unsafeIndex deltas (r * stride + col - 1))
                                    + 1
                 in finish fieldStart fieldEndClamped
    LayoutFlat delims rowEnds ->
        let endIdx = VS.unsafeIndex rowEnds r
            startIdx = if r == 0 then 0 else VS.unsafeIndex rowEnds (r - 1) + 1
            numFields = endIdx - startIdx + 1
         in if col >= numFields
                then k 0 0 False
                else
                    let boundaryIdx = startIdx + col
                        fieldEndRaw =
                            fromIntegral (VS.unsafeIndex delims boundaryIdx) :: Int
                        fieldEndClamped = min fieldEndRaw (fcContentLen ctx)
                        fieldStart =
                            if boundaryIdx == 0
                                then 0
                                else
                                    fromIntegral
                                        (VS.unsafeIndex delims (boundaryIdx - 1))
                                        + 1
                     in finish fieldStart fieldEndClamped
  where
    finish !fieldStart !fieldEndClamped =
        let file = fcFile ctx
            fieldEnd =
                if fieldEndClamped > fieldStart
                    && VS.unsafeIndex file (fieldEndClamped - 1) == cr
                    then fieldEndClamped - 1
                    else fieldEndClamped
         in if fieldEnd - fieldStart >= 2
                && VS.unsafeIndex file fieldStart == quote
                && VS.unsafeIndex file (fieldEnd - 1) == quote
                then k (fieldStart + 1) (fieldEnd - 1) True
                else k fieldStart fieldEnd False

-- | 'withFieldSlice' with the trim knob applied.
{-# INLINE withParseSlice #-}
withParseSlice :: FieldCtx -> Int -> Int -> (Int -> Int -> r) -> r
withParseSlice ctx r col k =
    withFieldSlice ctx r col $ \s e q ->
        if fcTrim ctx && not q
            then
                let file = fcFile ctx
                    s' = skipWsForward file s e
                    e' = skipWsBackward file s' e
                 in k s' e'
            else k s e

{-# INLINE isAsciiWs #-}
isAsciiWs :: Word8 -> Bool
isAsciiWs w = w == 0x20 || (w - 0x09) <= 4

{-# INLINE skipWsForward #-}
skipWsForward :: VS.Vector Word8 -> Int -> Int -> Int
skipWsForward file = go
  where
    go !i !e
        | i < e && isAsciiWs (VS.unsafeIndex file i) = go (i + 1) e
        | otherwise = i

{-# INLINE skipWsBackward #-}
skipWsBackward :: VS.Vector Word8 -> Int -> Int -> Int
skipWsBackward file = go
  where
    go !s !e
        | e > s && isAsciiWs (VS.unsafeIndex file (e - 1)) = go s (e - 1)
        | otherwise = e

-- | O(1) sub-'BS.ByteString' of the file view (no copy).
{-# INLINE sliceBS #-}
sliceBS :: BS.ByteString -> Int -> Int -> BS.ByteString
sliceBS bs s e = BSU.unsafeTake (e - s) (BSU.unsafeDrop s bs)

-- | Lenient UTF-8 decode of a slice (allocates; cold paths only).
{-# INLINE decodeSlice #-}
decodeSlice :: BS.ByteString -> Int -> Int -> Text
decodeSlice bs s e = TextEncoding.decodeUtf8Lenient (sliceBS bs s e)

-- | Extract field @col@ of row @r@ as a 'Text'.
{-# INLINE extractField #-}
extractField :: FieldCtx -> Int -> Int -> Text
extractField ctx r col =
    withFieldSlice ctx r col $ \s e q ->
        if q
            then unescapeDoubledQuotes (decodeSlice (fcBS ctx) s e)
            else
                (if fcTrim ctx then Text.strip else id)
                    (decodeSlice (fcBS ctx) s e)

-- | RFC 4180 inner-quote unescape.
{-# INLINE unescapeDoubledQuotes #-}
unescapeDoubledQuotes :: Text -> Text
unescapeDoubledQuotes t
    | Text.isInfixOf doubledQuote t = Text.replace doubledQuote singleQuote t
    | otherwise = t
  where
    doubledQuote = Text.pack "\"\""
    singleQuote = Text.singleton '"'

-- | Strip a leading UTF-8 BOM, returning the vector and bytes removed.
{-# INLINE stripBom #-}
stripBom :: VS.Vector Word8 -> (VS.Vector Word8, Int)
stripBom v
    | VS.length v >= 3
    , VS.unsafeIndex v 0 == 0xEF
    , VS.unsafeIndex v 1 == 0xBB
    , VS.unsafeIndex v 2 == 0xBF =
        (VS.drop 3 v, 3)
    | otherwise = (v, 0)
