module DataFrame.IO.Parquet.Decompress where

import qualified Codec.Compression.GZip as GZip
import qualified Codec.Compression.Zstd as Zstd
import qualified Data.ByteString as BS
import qualified Data.ByteString as LB
import DataFrame.IO.Parquet.Thrift (CompressionCodec (..))
import qualified Snappy

decompressData :: Int -> CompressionCodec -> BS.ByteString -> IO BS.ByteString
decompressData _uncompressedSize codec compressed = case codec of
    (ZSTD _) -> case Zstd.decompress compressed of
        Left e -> error ("ZSTD error: " <> show e)
        Right res -> pure res
    (SNAPPY _) -> case Snappy.decompress compressed of
        Left e -> error (show e)
        Right res -> pure res
    (UNCOMPRESSED _) -> pure compressed
    (GZIP _) -> pure (LB.toStrict (GZip.decompress (BS.fromStrict compressed)))
    other -> error ("Unsupported compression type: " <> show other)
