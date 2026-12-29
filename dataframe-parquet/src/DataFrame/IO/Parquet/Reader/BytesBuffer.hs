{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE TupleSections #-}

module DataFrame.IO.Parquet.Reader.BytesBuffer (
    ByteSlab,
    SlabSlots,
    newSlabSlots,
    writeSlabSlot,
    takeSlabSlot,
    releaseSlabSlots,
    DirectOutcome (..),
    DirectBytesBuffer (..),
    BytesStorage (..),
    recordDirectOverflow,
    allocateBytesStorage,
    releaseBytesStorage,
    prepareBytesFreeze,
) where

import Control.Exception (bracket, finally, mask_, onException)
import Control.Monad (forM_, when, (>=>))
import Control.Monad.ST (RealWorld)
import Data.IORef (IORef, atomicModifyIORef', newIORef)
import Data.Int (Int32)
import Data.Primitive.ByteArray (
    ByteArray,
    MutableByteArray,
    copyMutableByteArray,
    newByteArray,
    newPinnedByteArray,
    readByteArray,
    shrinkMutableByteArray,
    unsafeFreezeByteArray,
    writeByteArray,
 )
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import DataFrame.IO.Parquet.Reader.FFI (
    byteSlabLength,
    freeByteSlab,
    spliceByteSlab,
 )
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..))
import DataFrame.IO.Parquet.Reader.Types
import DataFrame.Internal.Column (Column (PackedText))
import DataFrame.Internal.Column.Bitmap (Bitmap)
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (Offs64),
    PackedTextData (PackedTextData),
    mkPackedContiguous32,
 )
import Foreign.Ptr (Ptr, nullPtr)

-- | Width of the row offsets in a packed text column.
data OffsetWidth = Offsets32 | Offsets64 deriving (Eq)

-- | Masked single-ownership array of C 'ByteSlab' pointers.
newtype SlabSlots = SlabSlots (VBM.IOVector (Ptr ByteSlab))

newSlabSlots :: Int -> IO SlabSlots
newSlabSlots n = SlabSlots <$> VBM.replicate n nullPtr

writeSlabSlot :: SlabSlots -> Int -> Ptr ByteSlab -> IO ()
writeSlabSlot (SlabSlots v) i slab
    | i < 0 || i >= VBM.length v =
        error ("writeSlabSlot: slot out of bounds: " <> show i)
    | slab == nullPtr = error "writeSlabSlot: null slab"
    | otherwise = mask_ $ do
        prev <- VBM.read v i
        when (prev /= nullPtr) $
            error ("writeSlabSlot: slot already populated: " <> show i)
        VBM.write v i slab

takeSlabSlot :: SlabSlots -> Int -> IO (Ptr ByteSlab)
takeSlabSlot (SlabSlots v) i
    | i < 0 || i >= VBM.length v =
        error ("takeSlabSlot: slot out of bounds: " <> show i)
    | otherwise = mask_ $ do
        slab <- VBM.read v i
        VBM.write v i nullPtr
        pure slab

releaseSlabSlots :: SlabSlots -> IO ()
releaseSlabSlots slots@(SlabSlots v) =
    mask_ $ forM_ [0 .. VBM.length v - 1] (takeSlabSlot slots >=> freeNonNullSlab)

freeNonNullSlab :: Ptr ByteSlab -> IO ()
freeNonNullSlab slab = when (slab /= nullPtr) (freeByteSlab slab)

-- | Decode outcome for the single-slice pinned fast path.
data DirectOutcome
    = DirectOk
    | DirectOverflowed !(Ptr ByteSlab)

-- | Zero-copy pinned buffers for a single small byte-array slice.
data DirectBytesBuffer = DirectBytesBuffer
    { bytes :: !(MutableByteArray RealWorld)
    , capacity :: !Int
    , offsets :: !(MutableByteArray RealWorld)
    , outcome :: !(IORef DirectOutcome)
    }

-- | Backing storage for byte-array columns, shared with 'Reader.Buffer'.
data BytesStorage
    = DirectBytes !DirectBytesBuffer
    | SlicedBytes !SlabSlots

recordDirectOverflow :: DirectBytesBuffer -> Ptr ByteSlab -> IO ()
recordDirectOverflow directBuf slab
    | slab == nullPtr = error "recordDirectOverflow: null slab"
    | otherwise = mask_ $ do
        dup <- atomicModifyIORef' directBuf.outcome $ \case
            DirectOk -> (DirectOverflowed slab, False)
            other -> (other, True)
        when dup $ error "recordDirectOverflow: overflow slab already set"

-- | Allocate pinned direct storage for one small slice, else per-slice slabs.
allocateBytesStorage ::
    Int -> BytesLayout -> VB.Vector PageSlice -> IO BytesStorage
allocateBytesStorage totalRows bytesLayout slices
    | VB.length slices == 1 =
        allocateSingleSlice totalRows bytesLayout (VB.unsafeIndex slices 0)
    | otherwise = SlicedBytes <$> newSlabSlots (VB.length slices)

allocateSingleSlice :: Int -> BytesLayout -> PageSlice -> IO BytesStorage
allocateSingleSlice totalRows bytesLayout slice =
    case directCapacity totalRows bytesLayout slice of
        Just cap -> do
            bytesMba <- newPinnedByteArray cap
            offsMba <- allocateOffsets Offsets32 totalRows
            outRef <- newIORef DirectOk
            pure (DirectBytes (DirectBytesBuffer bytesMba cap offsMba outRef))
        Nothing -> SlicedBytes <$> newSlabSlots 1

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

-- | Free any remaining C slabs owned by a 'BytesStorage'.
releaseBytesStorage :: BytesStorage -> IO ()
releaseBytesStorage (DirectBytes directBuf) =
    mask_ $
        atomicModifyIORef' directBuf.outcome (DirectOk,) >>= \case
            DirectOverflowed slab -> freeByteSlab slab
            DirectOk -> pure ()
releaseBytesStorage (SlicedBytes slots) = releaseSlabSlots slots

-- | Prepare slice-level splice tasks and finalizer for byte-array storage.
prepareBytesFreeze ::
    Int ->
    VB.Vector PageSlice ->
    Maybe Bitmap ->
    BytesStorage ->
    IO ([WorkItem (IO ())], IO Column)
prepareBytesFreeze totalRows slices maybeBm bytesStorage =
    case bytesStorage of
        DirectBytes directBuf -> do
            colRef <- newIORef (error "unfrozen DirectBytes column")
            let w = VB.sum (VB.map (.uncompressedBytes) slices)
                runDirect =
                    bracket (claimOverflow directBuf) (mapM_ releaseSlabSlots) $ \case
                        Just slots -> do
                            (items, finish) <- prepareSplice totalRows slices maybeBm slots
                            sequence_ [item.run | item <- items]
                            finish >>= atomicWriteCol colRef
                        Nothing -> freezeDirect totalRows maybeBm directBuf >>= atomicWriteCol colRef
            pure ([WorkItem w runDirect], readCol colRef)
        SlicedBytes slots -> prepareSplice totalRows slices maybeBm slots
  where
    atomicWriteCol ref !col = atomicModifyIORef' ref (const (col, ()))
    readCol ref = atomicModifyIORef' ref (\c -> (c, c))

freezeDirect :: Int -> Maybe Bitmap -> DirectBytesBuffer -> IO Column
freezeDirect totalRows maybeBm directBuf = do
    writtenBytes <-
        fromIntegral <$> (readByteArray directBuf.offsets totalRows :: IO Int32)
    when (writtenBytes < 0 || writtenBytes > directBuf.capacity) $
        error ("DirectBytes terminal offset out of bounds: " <> show writtenBytes)
    bytesBa <-
        if directBuf.capacity >= 4096 && writtenBytes * 2 < directBuf.capacity
            then do
                dst <- newByteArray (max 1 writtenBytes)
                copyMutableByteArray dst 0 directBuf.bytes 0 writtenBytes
                unsafeFreezeByteArray dst
            else do
                shrinkMutableByteArray directBuf.bytes (max 1 writtenBytes)
                unsafeFreezeByteArray directBuf.bytes
    offsBa <- unsafeFreezeByteArray directBuf.offsets
    pure (freezePackedText Offsets32 totalRows maybeBm bytesBa offsBa)

-- | Claim an overflow slab into a 1-slot 'SlabSlots'; call masked.
claimOverflow :: DirectBytesBuffer -> IO (Maybe SlabSlots)
claimOverflow directBuf =
    atomicModifyIORef' directBuf.outcome (DirectOk,) >>= \case
        DirectOk -> pure Nothing
        DirectOverflowed slab ->
            (newSlabSlots 1 >>= \s -> Just s <$ writeSlabSlot s 0 slab)
                `onException` freeNonNullSlab slab

prepareSplice ::
    Int ->
    VB.Vector PageSlice ->
    Maybe Bitmap ->
    SlabSlots ->
    IO ([WorkItem (IO ())], IO Column)
prepareSplice totalRows slices maybeBm slots@(SlabSlots slabVec) = do
    let nSlices = VBM.length slabVec
    when (nSlices /= VB.length slices) $
        error
            ( "ByteSlab count mismatch: expected "
                <> show (VB.length slices)
                <> ", got "
                <> show nSlices
            )
    (sliceByteLens, totalBytes) <- measureSlabs slabVec
    let !width = chooseOffsetWidth totalBytes
        !byteOffsets = VU.prescanl' (+) 0 sliceByteLens
    dstBytesMba <- newPinnedByteArray (max 1 totalBytes)
    dstOffsMba <- allocateOffsets width totalRows
    let spliceItems =
            [ WorkItem
                { weight = VU.unsafeIndex sliceByteLens s
                , run =
                    bracket (takeSlabSlot slots s) freeNonNullSlab $ \slab -> do
                        when (slab == nullPtr) $ error ("Missing ByteSlab for slice " <> show s)
                        spliceByteSlab
                            slab
                            (VU.unsafeIndex byteOffsets s)
                            (VB.unsafeIndex slices s).destinationRow
                            dstBytesMba
                            totalBytes
                            dstOffsMba
                            totalRows
                            (width == Offsets64)
                }
            | s <- [0 .. nSlices - 1]
            ]
        finish =
            ( do
                bytesBa <- unsafeFreezeByteArray dstBytesMba
                offsBa <- unsafeFreezeByteArray dstOffsMba
                pure (freezePackedText width totalRows maybeBm bytesBa offsBa)
            )
                `finally` releaseSlabSlots slots
    pure (spliceItems, finish)
measureSlabs :: VBM.IOVector (Ptr ByteSlab) -> IO (VU.Vector Int, Int)
measureSlabs slabVec = go 0 [] 0
  where
    nSlices = VBM.length slabVec

    go s lens totalBytesI
        | s == nSlices =
            if totalBytesI > toInteger (maxBound :: Int)
                then error ("Invalid total ByteSlab byte length: " <> show totalBytesI)
                else pure (VU.fromList (reverse lens), fromInteger totalBytesI)
        | otherwise = do
            slab <- VBM.read slabVec s
            when (slab == nullPtr) $
                error ("Missing ByteSlab for slice " <> show s)
            len <- byteSlabLength slab
            when (len < 0) $
                error ("Negative ByteSlab byte length for slice " <> show s)
            go (s + 1) (len : lens) (totalBytesI + toInteger len)

chooseOffsetWidth :: Int -> OffsetWidth
chooseOffsetWidth totalBytes
    | totalBytes <= int32MaxVal = Offsets32
    | is64BitInt = Offsets64
    | otherwise = error "Byte-array column exceeds 32-bit offset capacity"

allocateOffsets :: OffsetWidth -> Int -> IO (MutableByteArray RealWorld)
allocateOffsets width totalRows = do
    let !offsBytes =
            checkedMul
                "spliced offsets bytes"
                (checkedAdd "offset count" totalRows 1)
                elemSize
    offsMba <- newPinnedByteArray offsBytes
    case width of
        Offsets32 -> writeByteArray offsMba 0 (0 :: Int32)
        Offsets64 -> writeByteArray offsMba 0 (0 :: Int)
    pure offsMba
  where
    elemSize = case width of
        Offsets32 -> 4
        Offsets64 -> 8

freezePackedText ::
    OffsetWidth -> Int -> Maybe Bitmap -> ByteArray -> ByteArray -> Column
freezePackedText width totalRows maybeBm bytesBa offsBa = case width of
    Offsets32 ->
        let offs32 = VUB.V_Int32 (VP.Vector 0 (totalRows + 1) offsBa)
         in PackedText maybeBm (mkPackedContiguous32 bytesBa offs32)
    Offsets64 ->
        let offs64 = VUB.V_Int (VP.Vector 0 (totalRows + 1) offsBa)
         in PackedText
                maybeBm
                (PackedTextData bytesBa (Offs64 offs64) Nothing False)
maxDirectBytes :: Int
maxDirectBytes = 16 * 1024 * 1024

int32MaxVal :: Int
int32MaxVal = fromIntegral (maxBound :: Int32)
