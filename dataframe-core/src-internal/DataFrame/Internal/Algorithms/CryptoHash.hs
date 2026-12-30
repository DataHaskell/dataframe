{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Pure-Haskell kernels for MD5, SHA-256, URL decoding, and JSONPath.
module DataFrame.Internal.Algorithms.CryptoHash (
    md5HexText,
    sha256HexText,
    urlDecodeText,
    jsonExtractValue,
    jsonExtractTextVal,
    jsonExtractTypedVal,
) where

import Data.Bits (
    complement,
    rotateL,
    rotateR,
    shiftL,
    shiftR,
    xor,
    (.&.),
    (.|.),
 )
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import Data.Char (digitToInt, isDigit, isHexDigit)
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Text.Encoding.Error as TEE
import qualified Data.Text.Lazy as TL
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word32, Word64, Word8)
import qualified DataFrame.JSON as JSON

-- * Hex Encoding

toHexLower :: [Word8] -> Text
toHexLower = TE.decodeUtf8 . LBS.toStrict . BB.toLazyByteString . foldMap byteHex
  where
    hexDigit :: Word8 -> Word8
    hexDigit n = if n < 10 then 48 + n else 87 + n
    byteHex b = BB.word8 (hexDigit (b `shiftR` 4)) <> BB.word8 (hexDigit (b .&. 0x0f))

word32LEBytes :: Word32 -> [Word8]
word32LEBytes w =
    [ fromIntegral w
    , fromIntegral (w `shiftR` 8)
    , fromIntegral (w `shiftR` 16)
    , fromIntegral (w `shiftR` 24)
    ]

word32BEBytes :: Word32 -> [Word8]
word32BEBytes w =
    [ fromIntegral (w `shiftR` 24)
    , fromIntegral (w `shiftR` 16)
    , fromIntegral (w `shiftR` 8)
    , fromIntegral w
    ]

getWord32LE :: BS.ByteString -> Int -> Word32
getWord32LE bs i =
    fromIntegral (BS.index bs i)
        .|. (fromIntegral (BS.index bs (i + 1)) `shiftL` 8)
        .|. (fromIntegral (BS.index bs (i + 2)) `shiftL` 16)
        .|. (fromIntegral (BS.index bs (i + 3)) `shiftL` 24)

getWord32BE :: BS.ByteString -> Int -> Word32
getWord32BE bs i =
    (fromIntegral (BS.index bs i) `shiftL` 24)
        .|. (fromIntegral (BS.index bs (i + 1)) `shiftL` 16)
        .|. (fromIntegral (BS.index bs (i + 2)) `shiftL` 8)
        .|. fromIntegral (BS.index bs (i + 3))

-- * MD5 (RFC 1321)

md5Shifts :: VU.Vector Int
md5Shifts =
    VU.fromList
        [ 7
        , 12
        , 17
        , 22
        , 7
        , 12
        , 17
        , 22
        , 7
        , 12
        , 17
        , 22
        , 7
        , 12
        , 17
        , 22
        , 5
        , 9
        , 14
        , 20
        , 5
        , 9
        , 14
        , 20
        , 5
        , 9
        , 14
        , 20
        , 5
        , 9
        , 14
        , 20
        , 4
        , 11
        , 16
        , 23
        , 4
        , 11
        , 16
        , 23
        , 4
        , 11
        , 16
        , 23
        , 4
        , 11
        , 16
        , 23
        , 6
        , 10
        , 15
        , 21
        , 6
        , 10
        , 15
        , 21
        , 6
        , 10
        , 15
        , 21
        , 6
        , 10
        , 15
        , 21
        ]

md5Table :: VU.Vector Word32
md5Table =
    VU.generate 64 $ \i ->
        let x :: Double
            x = abs (sin (fromIntegral (i + 1))) * (4294967296.0 :: Double)
         in floor x

-- | Compute the lowercase 32-character hexadecimal MD5 digest of UTF-8 text.
md5HexText :: Text -> Text
md5HexText txt =
    let msg = TE.encodeUtf8 txt
        bitLen :: Word64
        bitLen = fromIntegral (BS.length msg) * 8
        padLen = (56 - ((BS.length msg + 1) `mod` 64)) `mod` 64
        lenBytes =
            BS.pack
                [ fromIntegral (bitLen `shiftR` s)
                | s <- [0, 8, 16, 24, 32, 40, 48, 56]
                ]
        padded = BS.concat [msg, BS.singleton 0x80, BS.replicate padLen 0, lenBytes]
        nBlocks = BS.length padded `div` 64
        (aF, bF, cF, dF) = goBlocks 0 (0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476)
        goBlocks !blk st@(a0, b0, c0, d0)
            | blk >= nBlocks = st
            | otherwise =
                let !base = blk * 64
                    m = VU.generate 16 (\j -> getWord32LE padded (base + j * 4))
                    (a1, b1, c1, d1) = goRound 0 a0 b0 c0 d0 m
                 in goBlocks (blk + 1) (a0 + a1, b0 + b1, c0 + c1, d0 + d1)
        goRound !i !a !b !c !d !m
            | i >= 64 = (a, b, c, d)
            | otherwise =
                let (f, g)
                        | i < 16 = ((b .&. c) .|. (complement b .&. d), i)
                        | i < 32 = ((d .&. b) .|. (complement d .&. c), (5 * i + 1) `mod` 16)
                        | i < 48 = (b `xor` c `xor` d, (3 * i + 5) `mod` 16)
                        | otherwise = (c `xor` (b .|. complement d), (7 * i) `mod` 16)
                    !tmp = a + f + (md5Table VU.! i) + (m VU.! g)
                    !b' = b + rotateL tmp (md5Shifts VU.! i)
                 in goRound (i + 1) d b' b c m
     in toHexLower (concatMap word32LEBytes [aF, bF, cF, dF])

-- * SHA-256 (FIPS 180-4)

firstPrimes :: [Integer]
firstPrimes = filter isPrime [2 ..]
  where
    isPrime n = n >= 2 && all (\d -> n `mod` d /= 0) (takeWhile (\d -> d * d <= n) [2 ..])

intSqrt :: Integer -> Integer
intSqrt n
    | n <= 0 = 0
    | otherwise = go n
  where
    go x =
        let x' = (x + n `div` x) `div` 2
         in if x' >= x then x else go x'

intCbrt :: Integer -> Integer
intCbrt n
    | n <= 0 = 0
    | otherwise = go n
  where
    go x =
        let x' = (2 * x + n `div` (x * x)) `div` 3
         in if x' >= x then x else go x'

fracRoot32 :: (Integer -> Integer) -> Int -> Integer -> Word32
fracRoot32 rootFn scaleBits p =
    let scaled = rootFn (p `shiftL` scaleBits)
        mask32 = (1 `shiftL` 32) - 1
     in fromIntegral (scaled .&. mask32)

sha256Init :: (Word32, Word32, Word32, Word32, Word32, Word32, Word32, Word32)
sha256Init =
    case map (fracRoot32 intSqrt 64) (take 8 firstPrimes) of
        [h0, h1, h2, h3, h4, h5, h6, h7] -> (h0, h1, h2, h3, h4, h5, h6, h7)
        _ -> error "sha256Init: impossible"

sha256K :: VU.Vector Word32
sha256K = VU.fromList (map (fracRoot32 intCbrt 96) (take 64 firstPrimes))

-- | Compute the lowercase 64-char hex SHA-256 digest of UTF-8 text.
sha256HexText :: Text -> Text
sha256HexText txt =
    let msg = TE.encodeUtf8 txt
        bitLen :: Word64
        bitLen = fromIntegral (BS.length msg) * 8
        padLen = (56 - ((BS.length msg + 1) `mod` 64)) `mod` 64
        lenBytes =
            BS.pack
                [ fromIntegral (bitLen `shiftR` s)
                | s <- [56, 48, 40, 32, 24, 16, 8, 0]
                ]
        padded = BS.concat [msg, BS.singleton 0x80, BS.replicate padLen 0, lenBytes]
        nBlocks = BS.length padded `div` 64
        (h0, h1, h2, h3, h4, h5, h6, h7) = goBlocks 0 sha256Init
        goBlocks !blk st@(a0, b0, c0, d0, e0, f0, g0, h0')
            | blk >= nBlocks = st
            | otherwise =
                let !base = blk * 64
                    w = buildSchedule padded base
                    (a1, b1, c1, d1, e1, f1, g1, h1') =
                        goRound 0 a0 b0 c0 d0 e0 f0 g0 h0' w
                 in goBlocks
                        (blk + 1)
                        ( a0 + a1
                        , b0 + b1
                        , c0 + c1
                        , d0 + d1
                        , e0 + e1
                        , f0 + f1
                        , g0 + g1
                        , h0' + h1'
                        )
        buildSchedule bs base = VU.constructN 64 $ \v ->
            let i = VU.length v
             in if i < 16
                    then getWord32BE bs (base + i * 4)
                    else
                        let w15 = v VU.! (i - 15)
                            w2 = v VU.! (i - 2)
                            s0 = rotateR w15 7 `xor` rotateR w15 18 `xor` (w15 `shiftR` 3)
                            s1 = rotateR w2 17 `xor` rotateR w2 19 `xor` (w2 `shiftR` 10)
                         in (v VU.! (i - 16)) + s0 + (v VU.! (i - 7)) + s1
        goRound !i !a !b !c !d !e !f !g !h !w
            | i >= 64 = (a, b, c, d, e, f, g, h)
            | otherwise =
                let !s1 = rotateR e 6 `xor` rotateR e 11 `xor` rotateR e 25
                    !ch = (e .&. f) `xor` (complement e .&. g)
                    !t1 = h + s1 + ch + (sha256K VU.! i) + (w VU.! i)
                    !s0 = rotateR a 2 `xor` rotateR a 13 `xor` rotateR a 22
                    !maj = (a .&. b) `xor` (a .&. c) `xor` (b .&. c)
                    !t2 = s0 + maj
                 in goRound (i + 1) (t1 + t2) a b c (d + t1) e f g w
     in toHexLower (concatMap word32BEBytes [h0, h1, h2, h3, h4, h5, h6, h7])

-- * URL Percent-Decoding (RFC 3986)

-- | Decode percent-encoded UTF-8 sequences (@%XX@) in a URL string.
urlDecodeText :: Text -> Text
urlDecodeText txt =
    let bs = TE.encodeUtf8 txt
        !n = BS.length bs
        go !i !acc
            | i >= n = acc
            | BS.index bs i == 0x25 && i + 2 < n
            , let c1 = toEnum (fromIntegral (BS.index bs (i + 1)))
                  c2 = toEnum (fromIntegral (BS.index bs (i + 2)))
            , isHexDigit c1 && isHexDigit c2 =
                let !b = fromIntegral (digitToInt c1 * 16 + digitToInt c2) :: Word8
                 in go (i + 3) (acc <> BB.word8 b)
            | otherwise =
                go (i + 1) (acc <> BB.word8 (BS.index bs i))
     in TE.decodeUtf8With
            TEE.lenientDecode
            (LBS.toStrict (BB.toLazyByteString (go 0 mempty)))

-- * JSONPath Extraction

data JsonStep
    = JField !Text
    | JIndex !Int

parseJsonPath :: Text -> [JsonStep]
parseJsonPath raw =
    let stripped = fromMaybe raw (T.stripPrefix "$" raw)
     in go stripped
  where
    go t
        | T.null t = []
        | Just rest <- T.stripPrefix "." t = go rest
        | Just rest <- T.stripPrefix "[" t = parseBracket rest
        | otherwise =
            let (seg, rest) = T.break (\c -> c == '.' || c == '[') t
             in if T.null seg then go rest else JField seg : go rest

    parseBracket t
        | Just rest <- T.stripPrefix "'" t =
            let (k, r1) = T.break (== '\'') rest
                r2 = T.dropWhile (/= ']') r1
             in JField k : go (T.drop 1 r2)
        | Just rest <- T.stripPrefix "\"" t =
            let (k, r1) = T.break (== '"') rest
                r2 = T.dropWhile (/= ']') r1
             in JField k : go (T.drop 1 r2)
        | otherwise =
            let (idxTxt, r1) = T.break (== ']') t
                rest = T.drop 1 r1
             in if not (T.null idxTxt) && T.all isDigit idxTxt
                    then JIndex (read (T.unpack idxTxt)) : go rest
                    else JField idxTxt : go rest

-- | Extract a JSON value at a JSONPath (e.g. @$.a.b[0]@) from JSON text.
jsonExtractValue :: Text -> Text -> Maybe JSON.Value
jsonExtractValue path =
    let !steps = parseJsonPath path
     in \rawJson ->
            case JSON.eitherDecodeStrict (TE.encodeUtf8 rawJson) of
                Left _ -> Nothing
                Right val -> stepAll steps val
  where
    stepAll [] v = Just v
    stepAll (JField k : ks) (JSON.Object obj) =
        M.lookup k obj >>= stepAll ks
    stepAll (JIndex i : ks) (JSON.Array arr)
        | i >= 0 && i < V.length arr = stepAll ks (arr V.! i)
    stepAll _ _ = Nothing

-- | Extract a JSONPath value as 'Text' (@Nothing@ on missing or @null@).
jsonExtractTextVal :: Text -> Text -> Maybe Text
jsonExtractTextVal path =
    let !extract = jsonExtractValue path
     in \rawJson ->
            case extract rawJson of
                Nothing -> Nothing
                Just JSON.Null -> Nothing
                Just (JSON.String s) -> Just s
                Just (JSON.Bool True) -> Just "true"
                Just (JSON.Bool False) -> Just "false"
                Just v -> Just (TL.toStrict (JSON.encodeToLazyText v))

-- | Extract and decode a typed JSON value at a JSONPath.
jsonExtractTypedVal :: (JSON.FromJSON a) => Text -> Text -> Maybe a
jsonExtractTypedVal path =
    let !extract = jsonExtractValue path
     in \rawJson ->
            case extract rawJson of
                Nothing -> Nothing
                Just JSON.Null -> Nothing
                Just v -> either (const Nothing) Just (JSON.parseEither JSON.parseJSON v)
