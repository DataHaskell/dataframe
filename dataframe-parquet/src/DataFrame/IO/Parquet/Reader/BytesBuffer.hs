{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.BytesBuffer (
    ByteSlab,
    DirectBytesBuffer (..),
    BytesStorage (..),
    allocateBytesStorage,
    releaseBytesStorage,
    freezeBytesStorage,
) where

import Control.Exception (finally, mask_)
import Control.Monad (forM_, when)
import Control.Monad.ST (RealWorld)
import Data.Int (Int32)
import Data.Primitive.ByteArray (
    ByteArray,
    MutableByteArray,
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
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..), runWorkQueue)
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout (..),
    PageSlice (..),
    checkedAdd,
    checkedMul,
    is64BitInt,
 )
import DataFrame.Internal.Column (Column (PackedText))
import DataFrame.Internal.Column.Bitmap (Bitmap)
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (Offs64),
    PackedTextData (PackedTextData),
    mkPackedContiguous32,
 )
import Foreign.Ptr (Ptr, nullPtr)

-- | Opaque C slab holding decoded UTF-8 bytes and row offsets for one slice.
data ByteSlab

-- | Width of the row offsets in a packed text column.
data OffsetWidth = Offsets32 | Offsets64 deriving (Eq)

-- | Zero-copy pinned buffers for a single small byte-array slice.
data DirectBytesBuffer = DirectBytesBuffer
    { bytes :: !(MutableByteArray RealWorld)
    , capacity :: !Int
    , offsets :: !(MutableByteArray RealWorld)
    , overflowSlab :: !(VBM.IOVector (Ptr ByteSlab))
    }

-- | Backing storage for byte-array columns, shared with 'Reader.Buffer'.
data BytesStorage
    = DirectBytes !DirectBytesBuffer -- fast path
    -- Multiple row groups or large text columns.
    | SlicedBytes !(VBM.IOVector (Ptr ByteSlab))


-- | Allocate pinned direct storage for one small slice, else per-slice slabs.
allocateBytesStorage ::
    Int -> BytesLayout -> VB.Vector PageSlice -> IO BytesStorage
allocateBytesStorage totalRows bytesLayout slices
    | VB.length slices == 1 =
        allocateSingleSlice totalRows bytesLayout (VB.unsafeIndex slices 0)
    | otherwise =
        SlicedBytes <$> VBM.replicate (VB.length slices) nullPtr

allocateSingleSlice :: Int -> BytesLayout -> PageSlice -> IO BytesStorage
allocateSingleSlice totalRows bytesLayout slice =
    case directCapacity totalRows bytesLayout slice of
        Just cap -> do
            bytesMba <- newPinnedByteArray (checkedAdd "direct bytes capacity" cap 32)
            offsMba <- allocateOffsets Offsets32 totalRows
            overflowVec <- VBM.replicate 1 nullPtr
            pure $
                DirectBytes
                    DirectBytesBuffer
                        { bytes = bytesMba
                        , capacity = cap
                        , offsets = offsMba
                        , overflowSlab = overflowVec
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

-- | Free any remaining C slabs owned by a 'BytesStorage'.
releaseBytesStorage :: BytesStorage -> IO ()
releaseBytesStorage (DirectBytes directBuf) =
    releaseSlabVector directBuf.overflowSlab
releaseBytesStorage (SlicedBytes slabVec) = releaseSlabVector slabVec

releaseSlabVector :: VBM.IOVector (Ptr ByteSlab) -> IO ()
releaseSlabVector slabVec =
    forM_ [0 .. VBM.length slabVec - 1] (releaseSlabSlot slabVec)

releaseSlabSlot :: VBM.IOVector (Ptr ByteSlab) -> Int -> IO ()
releaseSlabSlot slabVec s = mask_ $ do
    slab <- VBM.read slabVec s
    when (slab /= nullPtr) $ do
        VBM.write slabVec s nullPtr
        freeByteSlab slab

-- | Freeze decoded byte-array storage into a 'PackedText' column.
freezeBytesStorage ::
    Bool ->
    Int ->
    VB.Vector PageSlice ->
    Maybe Bitmap ->
    BytesStorage ->
    IO Column
freezeBytesStorage useParallel totalRows slices maybeBm bytesStorage =
    case bytesStorage of
        DirectBytes directBuf -> do
            overflowPtr <- VBM.read directBuf.overflowSlab 0
            if overflowPtr == nullPtr
                then do
                    writtenBytes <-
                        fromIntegral <$> (readByteArray directBuf.offsets totalRows :: IO Int32)
                    when (writtenBytes < 0 || writtenBytes > directBuf.capacity) $
                        error ("DirectBytes terminal offset out of bounds: " <> show writtenBytes)
                    shrinkMutableByteArray directBuf.bytes (max 1 writtenBytes)
                    bytesBa <- unsafeFreezeByteArray directBuf.bytes
                    offsBa <- unsafeFreezeByteArray directBuf.offsets
                    pure
                        ( freezePackedText
                            Offsets32
                            totalRows
                            maybeBm
                            bytesBa
                            offsBa
                        )
                else
                    spliceByteSlabs
                        False
                        totalRows
                        slices
                        maybeBm
                        directBuf.overflowSlab
        SlicedBytes slabVec ->
            spliceByteSlabs useParallel totalRows slices maybeBm slabVec

spliceByteSlabs ::
    Bool ->
    Int ->
    VB.Vector PageSlice ->
    Maybe Bitmap ->
    VBM.IOVector (Ptr ByteSlab) ->
    IO Column
spliceByteSlabs useParallel totalRows slices maybeBm slabVec
    | nSlices /= VB.length slices =
        error
            ( "ByteSlab count mismatch: expected "
                <> show (VB.length slices)
                <> ", got "
                <> show nSlices
            )
    | otherwise = doSplice `finally` cleanup
  where
    nSlices = VBM.length slabVec

    cleanup = releaseSlabVector slabVec

    doSplice = do
        (sliceByteLens, totalBytes) <- measureSlabs slabVec
        let !width = chooseOffsetWidth totalBytes
            !byteOffsets = VU.prescanl' (+) 0 sliceByteLens
        dstBytesMba <- newPinnedByteArray (max 1 totalBytes)
        dstOffsMba <- allocateOffsets width totalRows
        let spliceItems =
                [ WorkItem
                    { weight = VU.unsafeIndex sliceByteLens s
                    , run = \() -> do
                        slab <- VBM.read slabVec s
                        spliceByteSlab
                            slab
                            (VU.unsafeIndex byteOffsets s)
                            (VB.unsafeIndex slices s).destinationRow
                            dstBytesMba
                            dstOffsMba
                            (width == Offsets64)
                        releaseSlabSlot slabVec s
                    }
                | s <- [0 .. nSlices - 1]
                ]
            useParSplice =
                useParallel && totalBytes >= parallelSpliceThreshold && nSlices >= 4
        runWorkQueue useParSplice ($ ()) spliceItems
        bytesBa <- unsafeFreezeByteArray dstBytesMba
        offsBa <- unsafeFreezeByteArray dstOffsMba
        pure (freezePackedText width totalRows maybeBm bytesBa offsBa)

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
maxDirectBytes = fromIntegral (maxBound :: Int32) - 32

int32MaxVal :: Int
int32MaxVal = fromIntegral (maxBound :: Int32)

parallelSpliceThreshold :: Int
parallelSpliceThreshold = 16 * 1024 * 1024

byteSlabLength :: Ptr ByteSlab -> IO Int
byteSlabLength = undefined

spliceByteSlab ::
    Ptr ByteSlab ->
    Int ->
    Int ->
    MutableByteArray RealWorld ->
    MutableByteArray RealWorld ->
    Bool ->
    IO ()
spliceByteSlab = undefined

freeByteSlab :: Ptr ByteSlab -> IO ()
freeByteSlab = undefined
