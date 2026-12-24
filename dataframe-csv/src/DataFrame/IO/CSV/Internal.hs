{-# LANGUAGE Strict #-}

-- | Low-level and test-only entry points for @dataframe-csv@.
module DataFrame.IO.CSV.Internal (
    decodeCsvWithChunks,
    getDelimiterIndices,
) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import qualified Data.Vector.Storable as VS

import DataFrame.IO.CSV.Internal.Core (readSeparatedCore)
import DataFrame.IO.CSV.Internal.Index (getDelimiterIndices)
import DataFrame.IO.CSV.Internal.Options (ReadOptions)
import DataFrame.Internal.DataFrame (DataFrame)

-- | Decode a strict CSV buffer with an explicit chunk count (for testing).
decodeCsvWithChunks :: Int -> ReadOptions -> BS.ByteString -> IO DataFrame
decodeCsvWithChunks nChunks opts bs = do
    let (fp, off, len) = BSI.toForeignPtr bs
    readSeparatedCore (Just nChunks) opts (VS.unsafeFromForeignPtr fp off len)
