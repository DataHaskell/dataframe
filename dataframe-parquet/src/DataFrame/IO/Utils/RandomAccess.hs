{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}

module DataFrame.IO.Utils.RandomAccess (
    uncurry3,
    Range (..),
    RandomAccess (..),
    ReaderIO (runReaderIO),
    LocalFile,
    MMappedFile,
    withMMappedFile,
    ChunkBuffer (..),
    unsafeToByteString,
    WritableBinaryHandle,
    openWritableBinaryFile,
    withWritableBinaryFile,
    atomicallyWriteFile,
    module DataFrame.IO.Utils.MemoryBuffer,
    flushBufferToFile,
    writeByteStringToFile,
) where

import Control.Exception (
    IOException,
    bracket,
    bracketOnError,
    catch,
    finally,
    mask,
    throwIO,
 )
import Control.Monad (when)
import Control.Monad.IO.Class (MonadIO (..))
import Control.Monad.ST (RealWorld, stToIO)
import qualified Data.ByteString as BS
import Data.ByteString.Internal (ByteString (PS), toForeignPtr)
import qualified Data.ByteString.Unsafe as BU
import Data.Primitive.ByteArray (withMutableByteArrayContents)
import Data.STRef (readSTRef)
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Seeking (
    FileBufferedOrSeekable,
    fGet,
    fSeek,
    readLastBytes,
 )
import DataFrame.IO.Utils.MemoryBuffer
import Foreign (Ptr, castForeignPtr, finalizeForeignPtr, plusPtr)
import System.Directory (copyPermissions, doesFileExist, removeFile, renameFile)
import System.FilePath (takeDirectory)
import System.IO (
    BufferMode (NoBuffering),
    Handle,
    IOMode (WriteMode),
    SeekMode (AbsoluteSeek),
    hClose,
    hPutBuf,
    hSetBinaryMode,
    hSetBuffering,
    openBinaryFile,
    openBinaryTempFileWithDefaultPermissions,
 )
import System.IO.Error (isDoesNotExistError, isPermissionError)
import System.IO.MMap (Mode (ReadOnly), mmapFileForeignPtr)

uncurry3 :: (a -> b -> c -> d) -> (a, b, c) -> d
uncurry3 f (a, b, c) = f a b c

data Range = Range {offset :: !Integer, length :: !Int} deriving (Eq, Show)

class (Monad m) => RandomAccess m where
    readBytes :: Range -> m ByteString
    readRanges :: [Range] -> m [ByteString]
    readRanges = mapM readBytes
    readSuffix :: Int -> m ByteString

newtype ReaderIO r a = ReaderIO {runReaderIO :: r -> IO a}

instance Functor (ReaderIO r) where
    fmap f (ReaderIO run) = ReaderIO $ fmap f . run

instance Applicative (ReaderIO r) where
    pure a = ReaderIO $ \_ -> pure a
    (ReaderIO fg) <*> (ReaderIO fa) = ReaderIO $ \r -> do
        g <- fg r
        a <- fa r
        pure (g a)

instance Monad (ReaderIO r) where
    return = pure
    (ReaderIO ma) >>= f = ReaderIO $ \r -> do
        a <- ma r
        runReaderIO (f a) r

instance MonadIO (ReaderIO r) where
    liftIO io = ReaderIO $ const io

type LocalFile = ReaderIO FileBufferedOrSeekable

instance RandomAccess LocalFile where
    readBytes (Range offset' length') = ReaderIO $ \handle -> do
        fSeek handle AbsoluteSeek offset'
        fGet handle length'
    readSuffix n = ReaderIO (readLastBytes $ fromIntegral n)

-- | Bytes of one column chunk, already read; @base@ is their file offset.
data ChunkBuffer = ChunkBuffer !Integer !ByteString

instance RandomAccess (ReaderIO ChunkBuffer) where
    readBytes (Range offset' length') = ReaderIO $ \(ChunkBuffer base bs) ->
        let valid =
                offset' >= base
                    && length' >= 0
                    && (offset' - base) + toInteger length'
                        <= toInteger (BS.length bs)
         in if valid
                then
                    pure
                        ( BU.unsafeTake
                            length'
                            (BU.unsafeDrop (fromInteger (offset' - base)) bs)
                        )
                else error "ChunkBuffer: read range is out of bounds"
    readSuffix _ = ReaderIO $ \_ -> error "ChunkBuffer: no file footer"

type MMappedFile = ReaderIO (VS.Vector Word8)

-- | Read ranges directly from a read-only memory-mapped file vector.
instance RandomAccess MMappedFile where
    readBytes (Range offset' length') = ReaderIO $ \v -> do
        let valid =
                offset' >= 0
                    && length' >= 0
                    && offset' + toInteger length' <= toInteger (VS.length v)
        if valid
            then
                pure . BS.copy . unsafeToByteString $
                    VS.slice (fromInteger offset') length' v
            else error "MMappedFile: read range is out of bounds"
    readSuffix n
        | n < 0 = ReaderIO $ \_ -> error "Can't read a negative number of bytes"
        | otherwise = ReaderIO $ \v ->
            let len = VS.length v
                n' = min n len
                start = len - n'
             in pure . BS.copy . unsafeToByteString $ VS.slice start n' v

-- | Map a file read-only as a byte vector, falling back to 'BS.readFile'.
withMMappedFile :: FilePath -> (VS.Vector Word8 -> IO a) -> IO a
withMMappedFile path action = mask $ \restore -> do
    mMapped <-
        (Right <$> mmapFileForeignPtr path ReadOnly Nothing)
            `catch` ( \(e :: IOException) ->
                        if isDoesNotExistError e || isPermissionError e
                            then throwIO e
                            else pure (Left ())
                    )
    case mMapped of
        Right (fptr, off, len) ->
            restore (action (VS.unsafeFromForeignPtr fptr off len))
                `finally` finalizeForeignPtr fptr
        Left () -> restore $ do
            bs <- BS.readFile path
            let (fptr, off, len) = toForeignPtr bs
            action (VS.unsafeFromForeignPtr fptr off len)

unsafeToByteString :: VS.Vector Word8 -> ByteString
unsafeToByteString v = PS (castForeignPtr ptr) offset' len
  where
    (ptr, offset', len) = VS.unsafeToForeignPtr v

newtype WritableBinaryHandle = WritableBinaryHandle {unHandle :: Handle}

openWritableBinaryFile :: FilePath -> IO WritableBinaryHandle
openWritableBinaryFile filepath = do
    h <- openBinaryFile filepath WriteMode
    hSetBinaryMode h True
    hSetBuffering h NoBuffering
    pure . WritableBinaryHandle $ h

atomicallyWriteFile ::
    FilePath ->
    (FilePath -> IO a) ->
    IO a
atomicallyWriteFile path action =
    bracketOnError
        openAction
        removeFile
        ( \tmpFile -> do
            result <- action tmpFile
            renameFile tmpFile path
            pure result
        )
  where
    openAction =
        bracketOnError
            ( openBinaryTempFileWithDefaultPermissions
                (takeDirectory path)
                "dataframe-parquet.incomplete"
            )
            (\(tmpFile, h) -> hClose h `finally` removeFile tmpFile)
            ( \(tmpFile, h) -> do
                hClose h
                destinationExists <- doesFileExist path
                when destinationExists (copyPermissions path tmpFile)
                pure tmpFile
            )

withWritableBinaryFile ::
    FilePath ->
    (WritableBinaryHandle -> IO a) ->
    IO a
withWritableBinaryFile filepath =
    bracket
        (openWritableBinaryFile filepath)
        (hClose . unHandle)

-- Flush in 256 KiB chunks; larger blocks gave no write speed in dd tests.
flushBufferToFile :: WritableBinaryHandle -> MemoryBuffer RealWorld -> IO ()
flushBufferToFile (WritableBinaryHandle h) buffer = do
    array <- stToIO (readSTRef buffer.arrayRef)
    position <- stToIO (bufferResidency buffer)
    withMutableByteArrayContents array $ \ptr ->
        writePtrChunked h ptr position
    stToIO (resetPosition buffer)

writeByteStringToFile :: WritableBinaryHandle -> ByteString -> IO ()
writeByteStringToFile (WritableBinaryHandle h) bs =
    BU.unsafeUseAsCStringLen bs (uncurry (writePtrChunked h))

writePtrChunked :: Handle -> Ptr a -> Int -> IO ()
writePtrChunked h source len = go 0
  where
    chunkSize = 262144
    go offset
        | offset >= len = pure ()
        | otherwise = do
            let n = min chunkSize (len - offset)
            hPutBuf h (source `plusPtr` offset) n
            go (offset + n)
