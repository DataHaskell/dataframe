{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Utils.MemoryBuffer (
    MemoryBuffer (..),
    ensureCapacity,
    mallocBuffer,
    writeByteString,
    appendTextArraySlice,
    writeWord8,
    writeWord32LE,
    writeWord64LE,
    writeInteger64,
    writeWord32At,
    writeWord64At,
    writeInteger64At,
    writeFloatLE,
    writeDoubleLE,
    bufferResidency,
    bufferToByteString,
    unsafeBufferView,
    flushBufferToBuffer,
    resetPosition,
) where

import Control.Exception (throw)
import Control.Monad.ST (RealWorld, ST, stToIO)
import Data.Array.Byte (ByteArray (ByteArray))
import Data.Bits (shiftR)
import Data.ByteString.Internal (ByteString (BS), create)
import qualified Data.ByteString.Unsafe as BU
import Data.Int (Int64)
import Data.Primitive.ByteArray (
    MutableByteArray (..),
    copyMutableByteArray,
    getSizeofMutableByteArray,
    mutableByteArrayContents,
    newPinnedByteArray,
    withMutableByteArrayContents,
    writeByteArray,
 )
import Data.STRef (STRef, newSTRef, readSTRef, writeSTRef)
import qualified Data.Text.Array as TA
import Data.Word (Word32, Word64, Word8)
import Foreign (castPtr, copyBytes, plusPtr)
import GHC.Exts (Int (I#), sizeofByteArray#)
import GHC.Float (castDoubleToWord64, castFloatToWord32)
import GHC.ForeignPtr (ForeignPtr (..), ForeignPtrContents (PlainPtr))
import GHC.Ptr (Ptr (..))

-- | Pinned writer buffer with a cursor tracking the bytes written.
data MemoryBuffer s = MemoryBuffer
    { arrayRef :: !(STRef s (MutableByteArray s))
    , positionRef :: !(STRef s Int)
    }

mallocBuffer :: Int -> ST s (MemoryBuffer s)
mallocBuffer capacity
    | capacity < 0 = throw (userError "mallocBuffer: negative capacity")
    | otherwise = do
        array <- newPinnedByteArray capacity
        MemoryBuffer <$> newSTRef array <*> newSTRef 0

-- Pinned arrays cannot grow in place, so allocate a new one and copy.
ensureCapacity :: MemoryBuffer s -> Int -> ST s (MutableByteArray s)
ensureCapacity buffer needed
    | needed < 0 = throw (userError "ensureCapacity: negative capacity")
    | otherwise = do
        array <- readSTRef buffer.arrayRef
        maxSize <- getSizeofMutableByteArray array
        if needed <= maxSize
            then pure array
            else do
                position <- readSTRef buffer.positionRef
                let growth = needed `div` 2
                    grownSize =
                        if needed > maxBound - growth
                            then maxBound
                            else needed + growth
                grown <- newPinnedByteArray grownSize
                copyMutableByteArray grown 0 array 0 position
                writeSTRef buffer.arrayRef grown
                pure grown
{-# INLINE ensureCapacity #-}

requireAppendEnd :: String -> Int -> Int -> Int
requireAppendEnd context pos len
    | len < 0 = throw (userError (context <> ": negative length"))
    | pos < 0 = throw (userError (context <> ": negative position"))
    | pos > maxBound - len = throw (userError (context <> ": append overflow"))
    | otherwise = pos + len

writeWord8 :: MemoryBuffer s -> Word8 -> ST s ()
writeWord8 buffer b = do
    position <- readSTRef buffer.positionRef
    let end = requireAppendEnd "writeWord8" position 1
    array <- ensureCapacity buffer end
    writeByteArray array position b
    writeSTRef buffer.positionRef end
{-# INLINE writeWord8 #-}

-- Reading the ByteString's pointer needs IO, so this stays out of ST.
writeByteString :: MemoryBuffer RealWorld -> ByteString -> IO ()
writeByteString buffer bs =
    BU.unsafeUseAsCStringLen bs $ \(source, len) -> do
        position <- stToIO (readSTRef buffer.positionRef)
        let end = requireAppendEnd "writeByteString" position len
        array <- stToIO (ensureCapacity buffer end)
        withMutableByteArrayContents array $ \dst ->
            copyBytes (dst `plusPtr` position) (castPtr source) len
        stToIO (writeSTRef buffer.positionRef end)
{-# INLINE writeByteString #-}

writeWord32LE :: MemoryBuffer s -> Word32 -> ST s ()
writeWord32LE buffer w = do
    position <- readSTRef buffer.positionRef
    writeWord32At buffer position w
    writeSTRef buffer.positionRef (position + 4)
{-# INLINE writeWord32LE #-}

writeWord64LE :: MemoryBuffer s -> Word64 -> ST s ()
writeWord64LE buffer w = do
    position <- readSTRef buffer.positionRef
    writeWord64At buffer position w
    writeSTRef buffer.positionRef (position + 8)
{-# INLINE writeWord64LE #-}

writeWord32At :: MemoryBuffer s -> Int -> Word32 -> ST s ()
writeWord32At buffer position w = do
    array <- ensureCapacity buffer (requireAppendEnd "writeWord32At" position 4)
    writeByteArray array position (fromIntegral w :: Word8)
    writeByteArray array (position + 1) (fromIntegral (w `shiftR` 8) :: Word8)
    writeByteArray array (position + 2) (fromIntegral (w `shiftR` 16) :: Word8)
    writeByteArray array (position + 3) (fromIntegral (w `shiftR` 24) :: Word8)
{-# INLINE writeWord32At #-}

writeWord64At :: MemoryBuffer s -> Int -> Word64 -> ST s ()
writeWord64At buffer position w = do
    array <- ensureCapacity buffer (requireAppendEnd "writeWord64At" position 8)
    writeByteArray array position (fromIntegral w :: Word8)
    writeByteArray array (position + 1) (fromIntegral (w `shiftR` 8) :: Word8)
    writeByteArray array (position + 2) (fromIntegral (w `shiftR` 16) :: Word8)
    writeByteArray array (position + 3) (fromIntegral (w `shiftR` 24) :: Word8)
    writeByteArray array (position + 4) (fromIntegral (w `shiftR` 32) :: Word8)
    writeByteArray array (position + 5) (fromIntegral (w `shiftR` 40) :: Word8)
    writeByteArray array (position + 6) (fromIntegral (w `shiftR` 48) :: Word8)
    writeByteArray array (position + 7) (fromIntegral (w `shiftR` 56) :: Word8)
{-# INLINE writeWord64At #-}

writeInteger64 :: MemoryBuffer s -> Integer -> ST s ()
writeInteger64 buffer value = do
    position <- readSTRef buffer.positionRef
    newPosition <- writeInteger64At buffer position value
    writeSTRef buffer.positionRef newPosition
{-# INLINE writeInteger64 #-}

writeInteger64At :: MemoryBuffer s -> Int -> Integer -> ST s Int
writeInteger64At buffer position value
    | value < toInteger (minBound :: Int64) = outOfRange
    | value > toInteger (maxBound :: Int64) = outOfRange
    | otherwise = do
        writeWord64At buffer position (fromIntegral value)
        pure (position + 8)
  where
    outOfRange =
        throw (userError "writeInteger64At: Integer value is outside the INT64 range")
{-# INLINE writeInteger64At #-}

writeFloatLE :: MemoryBuffer s -> Float -> ST s ()
writeFloatLE buffer = writeWord32LE buffer . castFloatToWord32
{-# INLINE writeFloatLE #-}

writeDoubleLE :: MemoryBuffer s -> Double -> ST s ()
writeDoubleLE buffer = writeWord64LE buffer . castDoubleToWord64
{-# INLINE writeDoubleLE #-}

flushBufferToBuffer :: MemoryBuffer s -> MemoryBuffer s -> ST s ()
flushBufferToBuffer source destination
    | source.arrayRef == destination.arrayRef = pure ()
    | otherwise = do
        sourceArray <- readSTRef source.arrayRef
        sourcePosition <- readSTRef source.positionRef
        destinationPosition <- readSTRef destination.positionRef
        let end = requireAppendEnd "flushBufferToBuffer" destinationPosition sourcePosition
        destinationArray <- ensureCapacity destination end
        copyMutableByteArray
            destinationArray
            destinationPosition
            sourceArray
            0
            sourcePosition
        writeSTRef destination.positionRef end
        writeSTRef source.positionRef 0
{-# INLINE flushBufferToBuffer #-}

bufferToByteString :: MemoryBuffer RealWorld -> IO ByteString
bufferToByteString buffer = do
    array <- stToIO (readSTRef buffer.arrayRef)
    position <- stToIO (readSTRef buffer.positionRef)
    create position $ \dst ->
        withMutableByteArrayContents array $ \src ->
            copyBytes dst (castPtr src) position

-- | The buffer's contents as a ByteString, without copying.
unsafeBufferView :: MemoryBuffer RealWorld -> IO ByteString
unsafeBufferView buffer = do
    array@(MutableByteArray array#) <- stToIO (readSTRef buffer.arrayRef)
    position <- stToIO (readSTRef buffer.positionRef)
    let Ptr address# = mutableByteArrayContents array
    pure (BS (ForeignPtr address# (PlainPtr array#)) position)

bufferResidency :: MemoryBuffer s -> ST s Int
bufferResidency buffer = readSTRef buffer.positionRef
{-# INLINE bufferResidency #-}

resetPosition :: MemoryBuffer s -> ST s ()
resetPosition buffer = writeSTRef buffer.positionRef 0
{-# INLINE resetPosition #-}

appendTextArraySlice :: MemoryBuffer s -> TA.Array -> Int -> Int -> ST s ()
appendTextArraySlice buffer source@(ByteArray ba#) offset count
    | offset < 0 || count < 0 || offset > srcLen || count > srcLen - offset =
        throw (userError "appendTextArraySlice: slice out of bounds")
    | otherwise = do
        position <- readSTRef buffer.positionRef
        let end = requireAppendEnd "appendTextArraySlice" position count
        array <- ensureCapacity buffer end
        withMutableByteArrayContents array $ \destination ->
            TA.copyToPointer source offset (destination `plusPtr` position) count
        writeSTRef buffer.positionRef end
  where
    srcLen = I# (sizeofByteArray# ba#)
{-# INLINE appendTextArraySlice #-}
