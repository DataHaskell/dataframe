module DataFrame.IO.Parquet.Decompress where

import qualified Codec.Compression.GZip as GZip
import qualified Codec.Compression.Zstd.Lazy as Zstd
import Control.Exception (evaluate, throwIO)
import Data.Bits (shiftL, (.&.))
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
        Just n
            | n > fromIntegral cap -> pure Nothing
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
snappySize :: BS.ByteString -> Maybe Word64
snappySize = go 0 0
  where
    go shift acc input = do
        (b, rest) <- BS.uncons input
        let n = acc + (fromIntegral (b .&. 127) `shiftL` shift)
        if shift == 28 && b > 15
            then Nothing
            else if b < 128 then Just n else go (shift + 7) n rest
