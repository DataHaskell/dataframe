{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Buffer (
    ColumnBuffer,
    allocateColumnBuffers,
    decodeSliceInto,
    freezeIntoColumn,
) where

import Control.Monad (when)
import Control.Monad.ST (RealWorld)
import Data.Bits (shiftL, shiftR, (.&.))
import Data.IORef (IORef, newIORef)
import Data.Int (Int32)
import Data.Primitive.ByteArray (
    MutableByteArray,
    fillByteArray,
    newPinnedByteArray,
    writeByteArray,
 )
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout (..),
    ColumnLayout (..),
    ColumnPlan (..),
    FixedLayout (..),
    FixedOutKind (..),
    PageSlice (..),
    ReadPlan (..),
    WorkerScratch,
 )
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Column (Column)
import Foreign.Ptr (Ptr, nullPtr)

-- | Opaque C slab holding decoded UTF-8 bytes and row offsets for one slice.
data ByteSlab

-- | Opaque C slab holding decoded values and levels for one repeated slice.
data RepeatedSlab

-- | Bit-packed validity bitmap and monotonic null flag for a nullable column.
data ValidityBuffer = ValidityBuffer
    { bitmap :: !(MutableByteArray RealWorld)
    , hasNull :: !(IORef Bool)
    }

-- | Zero-copy pinned buffers for a single small byte-array slice.
data DirectBytesBuffer = DirectBytesBuffer
    { bytes :: !(MutableByteArray RealWorld)
    , capacity :: !Int
    , offsets :: !(MutableByteArray RealWorld)
    , overflowSlab :: !(IORef (Ptr ByteSlab))
    }

-- | Backing storage for byte-array columns, isolated inside this module.
data BytesStorage
    = DirectBytes !DirectBytesBuffer -- fast path
    -- Multiple row groups or large text columns.
    | SlicedBytes !(VBM.IOVector (Ptr ByteSlab))

-- | Pre-allocated mutable buffer for one column, matching its 'ColumnLayout'.
data ColumnBuffer
    = FixedBuffer
        { values :: !(MutableByteArray RealWorld) -- pinned
        , elementBytes :: !Int
        , validity :: !(Maybe ValidityBuffer)
        }
    | BytesBuffer
        { validity :: !(Maybe ValidityBuffer)
        , storage :: !BytesStorage
        }
    | RepeatedBuffer
        { slabs :: !(VBM.IOVector (Ptr RepeatedSlab))
        }

-- | Pre-allocate mutable column buffers upfront for every column in the plan.
allocateColumnBuffers :: ReadPlan -> IO (VB.Vector ColumnBuffer)
allocateColumnBuffers plan =
    VB.mapM (allocateColumnBuffer plan.totalRows) plan.columnPlans

allocateColumnBuffer :: Int -> ColumnPlan -> IO ColumnBuffer
allocateColumnBuffer totalRows colPlan = case colPlan.layout of
    FixedColumn fixedLayout _ -> do
        let elemBytes = elementByteWidth fixedLayout.outputKind
        valuesMba <- newPinnedByteArray (max 8 (totalRows * elemBytes))
        validityBuf <- allocateValidityIfNullable totalRows colPlan
        pure
            FixedBuffer
                { values = valuesMba
                , elementBytes = elemBytes
                , validity = validityBuf
                }
    BytesColumn bytesLayout -> do
        validityBuf <- allocateValidityIfNullable totalRows colPlan
        let nSlices = VB.length colPlan.slices
        bytesStorage <-
            if nSlices == 1
                then
                    allocateSingleSliceBytes
                        totalRows
                        bytesLayout
                        (VB.unsafeIndex colPlan.slices 0)
                else SlicedBytes <$> VBM.replicate nSlices nullPtr
        pure
            BytesBuffer
                { validity = validityBuf
                , storage = bytesStorage
                }
    RepeatedColumn _ ->
        RepeatedBuffer <$> VBM.replicate (VB.length colPlan.slices) nullPtr

allocateValidityIfNullable :: Int -> ColumnPlan -> IO (Maybe ValidityBuffer)
allocateValidityIfNullable totalRows colPlan
    | colPlan.description.maxDefinitionLevel > 0 =
        Just <$> allocateValidity totalRows
    | otherwise = pure Nothing

allocateValidity :: Int -> IO ValidityBuffer
allocateValidity totalRows = do
    let nBytes = (totalRows + 7) `shiftR` 3
        lastBits = totalRows .&. 7
        lastByte = if lastBits == 0 then 0xFF else (1 `shiftL` lastBits) - 1 :: Word8
    mba <- newPinnedByteArray (max 1 nBytes)
    when (nBytes > 0) $ do
        fillByteArray mba 0 nBytes 0xFF
        when (lastBits /= 0) $ writeByteArray mba (nBytes - 1) lastByte
    ValidityBuffer mba <$> newIORef False

allocateSingleSliceBytes :: Int -> BytesLayout -> PageSlice -> IO BytesStorage
allocateSingleSliceBytes totalRows bytesLayout slice =
    case directCapacity totalRows bytesLayout slice of
        Just cap -> do
            bytesMba <- newPinnedByteArray (cap + 32)
            offsMba <- newPinnedByteArray ((totalRows + 1) * 4)
            writeByteArray offsMba 0 (0 :: Int32)
            overflowRef <- newIORef nullPtr
            pure $
                DirectBytes
                    DirectBytesBuffer
                        { bytes = bytesMba
                        , capacity = cap
                        , offsets = offsMba
                        , overflowSlab = overflowRef
                        }
        Nothing -> SlicedBytes <$> VBM.replicate 1 nullPtr

-- | Reserve pinned byte capacity when one slice fits in Int32 offsets.
directCapacity :: Int -> BytesLayout -> PageSlice -> Maybe Int
directCapacity totalRows bytesLayout slice
    | fixedLen > 0 =
        if totalRows <= maxDirectBytes `div` fixedLen
            then Just (max 64 (totalRows * fixedLen))
            else Nothing
    | slice.uncompressedBytes <= maxDirectBytes =
        Just (max 64 slice.uncompressedBytes)
    | otherwise = Nothing
  where
    fixedLen = bytesLayout.fixedByteLength

maxDirectBytes :: Int
maxDirectBytes = fromIntegral (maxBound :: Int32) - 32

elementByteWidth :: FixedOutKind -> Int
elementByteWidth OutRaw32 = 4
elementByteWidth OutRaw64 = 8
elementByteWidth OutRaw96 = 12
elementByteWidth OutWidenInt32To64 = 8
elementByteWidth OutBoolByte = 1
elementByteWidth OutDecimal32ToDouble = 8
elementByteWidth OutDecimal64ToDouble = 8

decodeSliceInto ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    ColumnPlan ->
    ColumnBuffer ->
    Int ->
    IO ()
decodeSliceInto = undefined

freezeIntoColumn :: Bool -> Int -> ColumnPlan -> ColumnBuffer -> IO Column
freezeIntoColumn = undefined
