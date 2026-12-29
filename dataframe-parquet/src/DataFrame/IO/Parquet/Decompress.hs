module DataFrame.IO.Parquet.Decompress where

import qualified Codec.Compression.GZip as GZip
import qualified Codec.Compression.Zstd.Lazy as Zstd
import Control.Exception (evaluate, throwIO)
import Data.Bits (shiftL, shiftR, (.&.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LB
import Data.Word (Word64)
import DataFrame.IO.Parquet.Thrift (CompressionCodec (..))
import qualified Snappy

-- | Nothing reports oversized Snappy output without allocating it.
decompressData ::
    Int -> CompressionCodec -> BS.ByteString -> IO (Maybe BS.ByteString)
decompressData cap codec compressed = case codec of
    ZSTD _ -> bounded Zstd.decompress
    GZIP _ -> bounded GZip.decompress
    SNAPPY _ -> case snappySize compressed of
        Nothing -> throwIO (userError "Invalid Snappy uncompressed length")
        Just (n, payload)
            | n > fromIntegral cap -> pure Nothing
            | not (snappyBodyFits n payload) ->
                throwIO (userError "Snappy output does not match the declared length")
            | otherwise ->
                either
                    (throwIO . userError . ("Snappy: " <>) . show)
                    (pure . Just)
                    (Snappy.decompress compressed)
    UNCOMPRESSED _ -> pure (Just compressed)
    other -> throwIO (userError ("Unsupported compression type: " <> show other))
  where
    -- Force up to cap + 1 bytes so oversized or corrupt streams fail here.
    bounded decode =
        Just
            <$> evaluate
                (LB.toStrict (LB.take (fromIntegral cap + 1) (decode (LB.fromStrict compressed))))

-- Snappy starts with a uint32 varint; validate it before the codec allocates.
snappySize :: BS.ByteString -> Maybe (Word64, BS.ByteString)
snappySize = go 0 0
  where
    go shift acc input = do
        (b, rest) <- BS.uncons input
        let n = acc + (fromIntegral (b .&. 127) `shiftL` shift)
        if shift == 28 && b > 15
            then Nothing
            else if b < 128 then Just (n, rest) else go (shift + 7) n rest

-- Verify literal and copy tag lengths match the declared Snappy output size.
snappyBodyFits :: Word64 -> BS.ByteString -> Bool
snappyBodyFits expected payload = go 0 expected
  where
    end = BS.length payload
    go pos remaining
        | pos == end = remaining == 0
        | otherwise = case tag .&. 3 of
            0
                | code < 60 -> advance (code + 1) (code + 1)
                | width <= end - next ->
                    let n = 1 + readLength width 0
                     in advance (fromIntegral width + n) n
                | otherwise -> False
            1 -> advance 1 (4 + (code .&. 7))
            2 -> advance 2 (code + 1)
            _ -> advance 4 (code + 1)
      where
        tag = BS.index payload pos
        code = fromIntegral (tag `shiftR` 2) :: Word64
        next = pos + 1
        width = fromIntegral code - 59
        readLength i acc
            | i == 0 = acc
            | otherwise =
                readLength
                    (i - 1)
                    ((acc `shiftL` 8) + fromIntegral (BS.index payload (next + i - 1)))
        advance used emitted =
            used <= fromIntegral (end - next)
                && emitted <= remaining
                && go (next + fromIntegral used) (remaining - emitted)
