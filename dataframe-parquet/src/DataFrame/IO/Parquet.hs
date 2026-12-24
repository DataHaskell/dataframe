{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.IO.Parquet (
    -- * Reading
    readParquet,
    readParquetWithOpts,
    readParquetFiles,
    readParquetFilesWithOpts,

    -- * Writing
    writeParquet,
    writeParquetWithOptions,

    -- * Options
    ParquetReadOptions (..),
    defaultParquetReadOptions,
    ParquetWriteOptions (..),
    WriterStrategy (..),
    defaultParquetWriteOptions,

    -- * File metadata
    parseFileMetadata,
    readMetadataFromPath,
    readMetadataFromHandle,
    columnChunksForAll,

    -- * Schema description
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,

    -- * Decoding
    parseParquetWithOpts,
    nativeTypeHints,
    restoreNativeType,

    -- * Applying read options to a decoded frame
    applyReadOptions,
    applyPredicate,
    applySelectedColumns,
    applyRowRange,
    applySafeRead,

    -- * Data sources
    RandomAccess (..),
    ReaderIO (runReaderIO),
    FileBufferedOrSeekable,
    ForceNonSeekable,
    withFileBufferedOrSeekable,
    _readParquetWithOpts,
    readParquetWithMetadata,
    FileMetadata,
) where

import Control.Exception (evaluate)
import Control.Monad (filterM, (>=>))
import Control.Monad.IO.Class (MonadIO (..))
import qualified Data.ByteString as BS
import Data.ByteString.Internal (toForeignPtr)
import qualified Data.List as L
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Metadata (
    nativeTypeHints,
    parseFileMetadata,
    restoreNativeType,
 )
import DataFrame.IO.Parquet.Reader (decodeParquet, readParquetFile)
import DataFrame.IO.Parquet.Reader.Options (
    ParquetReadOptions (..),
    applyPredicate,
    applyReadOptions,
    applyRowRange,
    applySafeRead,
    applySelectedColumns,
    defaultParquetReadOptions,
 )
import DataFrame.IO.Parquet.Seeking (
    FileBufferedOrSeekable,
    ForceNonSeekable,
    withFileBufferedOrSeekable,
 )
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    FileMetadata (..),
    RowGroup (..),
    unField,
 )
import DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,
 )
import DataFrame.IO.Parquet.Writer (
    ParquetWriteOptions (..),
    WriterStrategy (..),
    defaultParquetWriteOptions,
    writeParquet,
    writeParquetWithOptions,
 )
import DataFrame.IO.Utils.RandomAccess (
    RandomAccess (..),
    Range (Range),
    ReaderIO (runReaderIO),
    withMMappedFile,
 )
import DataFrame.Internal.DataFrame (DataFrame)
import System.Directory (doesDirectoryExist)
import System.FilePath ((</>))
import System.FilePath.Glob (glob)
import System.IO (IOMode (ReadMode))

-- | Read a parquet file from path and load it into a dataframe.
readParquet :: FilePath -> IO DataFrame
readParquet = readParquetWithOpts defaultParquetReadOptions

-- | Read a Parquet file using explicit read options.
readParquetWithOpts :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetWithOpts = readParquetFile

-- | Internal entry point used by tests to force non-mmap buffered reading.
_readParquetWithOpts ::
    ForceNonSeekable -> ParquetReadOptions -> FilePath -> IO DataFrame
_readParquetWithOpts (Just True) opts path = do
    bytes <- bsToVector <$> BS.readFile path
    metadata <- runReaderIO parseFileMetadata bytes
    decodeParquet opts metadata bytes >>= evaluate
_readParquetWithOpts _ opts path = readParquetFile opts path

-- | Read a Parquet file whose footer has already been parsed.
readParquetWithMetadata ::
    ForceNonSeekable ->
    FileMetadata ->
    ParquetReadOptions ->
    FilePath ->
    IO DataFrame
readParquetWithMetadata (Just True) metadata opts path = do
    bytes <- bsToVector <$> BS.readFile path
    decodeParquet opts metadata bytes >>= evaluate
readParquetWithMetadata _ metadata opts path =
    withMMappedFile path (decodeParquet opts metadata >=> evaluate)

-- | Read Parquet files from a directory or glob path.
readParquetFiles :: FilePath -> IO DataFrame
readParquetFiles = readParquetFilesWithOpts defaultParquetReadOptions

-- | Read multiple Parquet files (directory or glob) using options.
readParquetFilesWithOpts :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetFilesWithOpts opts path = do
    isDir <- doesDirectoryExist path
    let pat = if isDir then path </> "*.parquet" else path
    matches <- glob pat
    files <- L.sort <$> filterM (fmap not . doesDirectoryExist) matches
    case files of
        [] -> error ("readParquetFiles: no parquet files found for " <> path)
        _ -> do
            let optsWithoutRowRange = opts{rowRange = Nothing}
            dfs <- mapM (readParquetWithOpts optsWithoutRowRange) files
            pure (applyRowRange opts (mconcat dfs))

-- | Parse a Parquet file via the 'RandomAccess' handle.
parseParquetWithOpts ::
    (RandomAccess m, MonadIO m) =>
    ParquetReadOptions ->
    m DataFrame
parseParquetWithOpts opts = do
    metadata <- parseFileMetadata
    let maxEnd =
            foldl
                max
                0
                [ chunkEnd chunk
                | rg <- unField metadata.row_groups
                , chunk <- unField rg.rg_columns
                ]
    bytes <-
        if maxEnd <= 0
            then pure VS.empty
            else bsToVector <$> readBytes (Range 0 maxEnd)
    liftIO (decodeParquet opts metadata bytes >>= evaluate)
  where
    chunkEnd :: ColumnChunk -> Int
    chunkEnd chunk = case unField chunk.cc_meta_data of
        Nothing -> 0
        Just meta ->
            let dataOff = fromIntegral (unField meta.cmd_data_page_offset)
                dictOff = maybe dataOff fromIntegral (unField meta.cmd_dictionary_page_offset)
                startOff = if dictOff > 0 && dictOff < dataOff then dictOff else dataOff
                compSize = fromIntegral (unField meta.cmd_total_compressed_size)
             in max 0 (startOff + compSize)

-- | Read the file metadata from a Parquet file at the given path.
readMetadataFromPath :: FilePath -> IO FileMetadata
readMetadataFromPath path =
    withFileBufferedOrSeekable Nothing path ReadMode $
        runReaderIO parseFileMetadata

-- | Read only the file metadata from an open 'FileBufferedOrSeekable' handle.
readMetadataFromHandle :: FileBufferedOrSeekable -> IO FileMetadata
readMetadataFromHandle = runReaderIO parseFileMetadata

-- | Collect column chunks per column (transposed across all row groups).
columnChunksForAll :: FileMetadata -> [[ColumnChunk]]
columnChunksForAll =
    L.transpose . map (unField . rg_columns) . unField . row_groups

bsToVector :: BS.ByteString -> VS.Vector Word8
bsToVector bs = VS.unsafeFromForeignPtr fptr off len
  where
    (fptr, off, len) = toForeignPtr bs
