{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.Buffer (
    ColumnBuffer,
    withColumnBuffers,
    allocateColumnBuffers,
    decodeSliceInto,
    freezeIntoColumn,
) where

import Control.Exception (bracket, finally, mask_)
import Control.Monad (forM, forM_, when)
import Control.Monad.ST (RealWorld)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.IORef (IORef, newIORef, readIORef, writeIORef)
import Data.Int (Int32, Int64)
import Data.Primitive.ByteArray (
    ByteArray,
    MutableByteArray,
    fillByteArray,
    indexByteArray,
    newPinnedByteArray,
    readByteArray,
    shrinkMutableByteArray,
    unsafeFreezeByteArray,
    writeByteArray,
 )
import Data.Time.Calendar (Day (ModifiedJulianDay))
import Data.Time.Clock (UTCTime (UTCTime))
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import Data.Word (Word64, Word8)
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..), runWorkQueue)
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout (..),
    ColumnLayout (..),
    ColumnPlan (..),
    FixedFreeze (..),
    FixedLayout (..),
    FixedOutKind (..),
    PageSlice (..),
    ReadPlan (..),
    WorkerScratch,
 )
import DataFrame.IO.Parquet.Time (epochToUTCTime, julianDayAndNanosToUTCTime)
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Column (Column (..), Columnable, columnLength)
import DataFrame.Internal.Column.Bitmap (Bitmap, bitmapTestBit)
import DataFrame.Internal.Column.Builder (concatColumns)
import DataFrame.Internal.Data.PackedText (
    PackedOffsets (Offs64),
    PackedTextData (PackedTextData),
    mkPackedContiguous32,
 )
import Foreign.Ptr (Ptr, nullPtr)
import Foreign.Storable (sizeOf)

-- | Opaque C slab holding decoded UTF-8 bytes and row offsets for one slice.
data ByteSlab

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
        { sliceColumns :: !(VBM.IOVector Column)
        }

-- | Allocate column buffers and guarantee release of any C slabs on exit.
withColumnBuffers :: ReadPlan -> (VB.Vector ColumnBuffer -> IO a) -> IO a
withColumnBuffers plan =
    bracket (allocateColumnBuffers plan) releaseColumnBuffers

-- | Pre-allocate mutable column buffers upfront for every column in the plan.
allocateColumnBuffers :: ReadPlan -> IO (VB.Vector ColumnBuffer)
allocateColumnBuffers plan =
    VB.mapM (allocateColumnBuffer plan.totalRows) plan.columnPlans

releaseColumnBuffers :: VB.Vector ColumnBuffer -> IO ()
releaseColumnBuffers = VB.mapM_ releaseColumnBuffer

releaseColumnBuffer :: ColumnBuffer -> IO ()
releaseColumnBuffer (BytesBuffer _ (DirectBytes directBuf)) =
    mask_ $ do
        slab <- readIORef directBuf.overflowSlab
        when (slab /= nullPtr) $ do
            writeIORef directBuf.overflowSlab nullPtr
            freeByteSlab slab
releaseColumnBuffer (BytesBuffer _ (SlicedBytes slabVec)) =
    forM_ [0 .. VBM.length slabVec - 1] (releaseSlabSlot slabVec)
releaseColumnBuffer _ = pure ()

releaseSlabSlot :: VBM.IOVector (Ptr ByteSlab) -> Int -> IO ()
releaseSlabSlot slabVec s =
    mask_ $ do
        slab <- VBM.read slabVec s
        when (slab /= nullPtr) $ do
            VBM.write slabVec s nullPtr
            freeByteSlab slab

allocateColumnBuffer :: Int -> ColumnPlan -> IO ColumnBuffer
allocateColumnBuffer totalRows colPlan = case colPlan.layout of
    FixedColumn fixedLayout _ -> do
        let elemBytes = elementByteWidth fixedLayout.outputKind
            !allocBytes = max 8 (checkedMul "fixed buffer bytes" totalRows elemBytes)
        valuesMba <- newPinnedByteArray allocBytes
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
        RepeatedBuffer <$> VBM.new (VB.length colPlan.slices)

allocateValidityIfNullable :: Int -> ColumnPlan -> IO (Maybe ValidityBuffer)
allocateValidityIfNullable totalRows colPlan
    | colPlan.description.maxDefinitionLevel > 0 =
        Just <$> allocateValidity totalRows
    | otherwise = pure Nothing

allocateValidity :: Int -> IO ValidityBuffer
allocateValidity totalRows = do
    let nBytes = checkedAdd "validity bitmap rows" totalRows 7 `shiftR` 3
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
            let !offsBytes =
                    checkedMul "direct offsets bytes" (checkedAdd "offset count" totalRows 1) 4
            bytesMba <- newPinnedByteArray (checkedAdd "direct bytes capacity" cap 32)
            offsMba <- newPinnedByteArray offsBytes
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

-- | Freeze a decoded 'ColumnBuffer' into its final immutable 'Column'.
freezeIntoColumn :: Bool -> Int -> ColumnPlan -> ColumnBuffer -> IO Column
freezeIntoColumn useParallel totalRows colPlan buffer =
    case (colPlan.layout, buffer) of
        (FixedColumn fixedLayout freezeKind, FixedBuffer valuesMba _ validityBuf) ->
            freezeFixedColumn
                totalRows
                colPlan.widenIntegers
                fixedLayout
                freezeKind
                valuesMba
                validityBuf
        (BytesColumn _, BytesBuffer validityBuf bytesStorage) ->
            freezeBytesColumn
                useParallel
                totalRows
                colPlan.slices
                validityBuf
                bytesStorage
        (RepeatedColumn _, RepeatedBuffer sliceCols) ->
            freezeRepeatedColumn totalRows sliceCols
        _ -> error "freezeIntoColumn: column buffer does not match column layout"

freezeValidity :: Int -> Maybe ValidityBuffer -> IO (Maybe Bitmap)
freezeValidity _ Nothing = pure Nothing
freezeValidity totalRows (Just validityBuf) = do
    anyNull <- readIORef validityBuf.hasNull
    if not anyNull
        then pure Nothing
        else do
            ba <- unsafeFreezeByteArray validityBuf.bitmap
            let nBytes = (totalRows + 7) `shiftR` 3
            pure (Just (VUB.V_Word8 (VP.Vector 0 nBytes ba)))

freezeFixedColumn ::
    Int ->
    Bool ->
    FixedLayout ->
    FixedFreeze ->
    MutableByteArray RealWorld ->
    Maybe ValidityBuffer ->
    IO Column
freezeFixedColumn totalRows widen fixedLayout freezeKind valuesMba validityBuf = do
    maybeBm <- freezeValidity totalRows validityBuf
    ba <- unsafeFreezeByteArray valuesMba
    case freezeKind of
        FreezeInt32 -> do
            let v32 = VUB.V_Int32 (VP.Vector 0 totalRows ba)
            pure $ case maybeBm of
                Nothing
                    | widen ->
                        UnboxedColumn Nothing (VU.map (fromIntegral @Int32 @Int) v32)
                _ -> UnboxedColumn maybeBm v32
        FreezeInt64 -> do
            let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
            pure $ case maybeBm of
                Nothing
                    | widen ->
                        if is64BitInt
                            then UnboxedColumn Nothing (VUB.V_Int (VP.Vector 0 totalRows ba))
                            else UnboxedColumn Nothing (VU.map (fromIntegral @Int64 @Int) v64)
                _ -> UnboxedColumn maybeBm v64
        FreezeInt
            | not is64BitInt && fixedLayout.outputKind == OutRaw64 ->
                let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
                 in pure (UnboxedColumn maybeBm (VU.map (fromIntegral @Int64 @Int) v64))
            | otherwise ->
                pure (UnboxedColumn maybeBm (VUB.V_Int (VP.Vector 0 totalRows ba)))
        FreezeFloat ->
            pure (UnboxedColumn maybeBm (VUB.V_Float (VP.Vector 0 totalRows ba)))
        FreezeDouble ->
            pure (UnboxedColumn maybeBm (VUB.V_Double (VP.Vector 0 totalRows ba)))
        FreezeBool ->
            pure (UnboxedColumn maybeBm (VUB.V_Bool (VP.Vector 0 totalRows ba)))
        FreezeInteger -> do
            let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
            buildBoxedStrict totalRows maybeBm (0 :: Integer) $ \i ->
                fromIntegral (VU.unsafeIndex v64 i)
        FreezeInt96Timestamp ->
            buildBoxedStrict totalRows maybeBm epochDefault (int96At ba)
        FreezeTimestamp ticksPerSec psPerTick -> do
            let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
            buildBoxedStrict totalRows maybeBm epochDefault $ \i ->
                epochToUTCTime ticksPerSec psPerTick (VU.unsafeIndex v64 i)

freezeBytesColumn ::
    Bool ->
    Int ->
    VB.Vector PageSlice ->
    Maybe ValidityBuffer ->
    BytesStorage ->
    IO Column
freezeBytesColumn useParallel totalRows slices validityBuf bytesStorage =
    case bytesStorage of
        DirectBytes directBuf -> do
            overflowPtr <- readIORef directBuf.overflowSlab
            if overflowPtr == nullPtr
                then do
                    maybeBm <- freezeValidity totalRows validityBuf
                    writtenBytes <-
                        fromIntegral <$> (readByteArray directBuf.offsets totalRows :: IO Int32)
                    when (writtenBytes < 0 || writtenBytes > directBuf.capacity) $
                        error ("DirectBytes terminal offset out of bounds: " <> show writtenBytes)
                    when (writtenBytes < directBuf.capacity) $
                        shrinkMutableByteArray directBuf.bytes (max 1 writtenBytes)
                    bytesBa <- unsafeFreezeByteArray directBuf.bytes
                    offsBa <- unsafeFreezeByteArray directBuf.offsets
                    let offs32 = VUB.V_Int32 (VP.Vector 0 (totalRows + 1) offsBa)
                    pure (PackedText maybeBm (mkPackedContiguous32 bytesBa offs32))
                else do
                    slabVec <-
                        mask_ $ do
                            v <- VBM.replicate 1 overflowPtr
                            writeIORef directBuf.overflowSlab nullPtr
                            pure v
                    spliceByteSlabs False totalRows slices validityBuf slabVec
        SlicedBytes slabVec ->
            spliceByteSlabs useParallel totalRows slices validityBuf slabVec

spliceByteSlabs ::
    Bool ->
    Int ->
    VB.Vector PageSlice ->
    Maybe ValidityBuffer ->
    VBM.IOVector (Ptr ByteSlab) ->
    IO Column
spliceByteSlabs useParallel totalRows slices validityBuf slabVec =
    doSplice `finally` cleanup
  where
    nSlices = VBM.length slabVec

    cleanup = forM_ [0 .. nSlices - 1] (releaseSlabSlot slabVec)

    readSlabLen s = do
        slab <- VBM.read slabVec s
        if slab == nullPtr
            then error ("Missing ByteSlab for slice " <> show s)
            else byteSlabLength slab

    doSplice = do
        maybeBm <- freezeValidity totalRows validityBuf
        lens <- forM [0 .. nSlices - 1] readSlabLen
        let !sliceByteLens = VU.fromList lens
            !totalBytesI = sum (map toInteger lens)
            !totalBytes =
                if any (< 0) lens || totalBytesI > toInteger (maxBound :: Int)
                    then error ("Invalid total ByteSlab byte length: " <> show totalBytesI)
                    else fromInteger totalBytesI :: Int
            !byteOffsets = VU.prescanl' (+) 0 sliceByteLens
            !use64 = totalBytes > int32MaxVal && is64BitInt
            !offsElemSize = if use64 then 8 else 4
            !offsBytes =
                checkedMul
                    "spliced offsets bytes"
                    (checkedAdd "offset count" totalRows 1)
                    offsElemSize
        when (totalBytes > int32MaxVal && not is64BitInt) $
            error "Byte-array column exceeds 32-bit offset capacity"
        dstBytesMba <- newPinnedByteArray (max 1 totalBytes)
        dstOffsMba <- newPinnedByteArray offsBytes
        if use64
            then writeByteArray dstOffsMba 0 (0 :: Int)
            else writeByteArray dstOffsMba 0 (0 :: Int32)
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
                            use64
                        releaseSlabSlot slabVec s
                    }
                | s <- [0 .. nSlices - 1]
                ]
            useParSplice =
                useParallel && totalBytes >= parallelSpliceThreshold && nSlices >= 4
        runWorkQueue useParSplice ($ ()) spliceItems
        bytesBa <- unsafeFreezeByteArray dstBytesMba
        offsBa <- unsafeFreezeByteArray dstOffsMba
        if not use64
            then do
                let offs32 = VUB.V_Int32 (VP.Vector 0 (totalRows + 1) offsBa)
                pure (PackedText maybeBm (mkPackedContiguous32 bytesBa offs32))
            else do
                let offs64 = VUB.V_Int (VP.Vector 0 (totalRows + 1) offsBa)
                pure (PackedText maybeBm (PackedTextData bytesBa (Offs64 offs64) Nothing False))

freezeRepeatedColumn :: Int -> VBM.IOVector Column -> IO Column
freezeRepeatedColumn totalRows sliceCols = do
    let nSlices = VBM.length sliceCols
    col <-
        if nSlices == 1
            then VBM.read sliceCols 0
            else concatColumns <$> forM [0 .. nSlices - 1] (VBM.read sliceCols)
    when (columnLength col /= totalRows) $
        error $
            "Repeated column row count mismatch: expected "
                <> show totalRows
                <> ", got "
                <> show (columnLength col)
    pure col

buildBoxedStrict ::
    (Columnable a) =>
    Int ->
    Maybe Bitmap ->
    a ->
    (Int -> a) ->
    IO Column
buildBoxedStrict totalRows maybeBm defVal atRow = do
    mv <- VBM.unsafeNew totalRows
    let go !i
            | i >= totalRows = pure ()
            | maybe True (`bitmapTestBit` i) maybeBm = do
                let !v = atRow i
                VBM.unsafeWrite mv i v
                go (i + 1)
            | otherwise = do
                VBM.unsafeWrite mv i defVal
                go (i + 1)
    go 0
    BoxedColumn maybeBm <$> VB.unsafeFreeze mv

int96At :: ByteArray -> Int -> UTCTime
int96At ba i =
    let !base = i * 12
        byte k = fromIntegral (indexByteArray ba (base + k) :: Word8) :: Word64
        !nanos =
            byte 0
                .|. (byte 1 `shiftL` 8)
                .|. (byte 2 `shiftL` 16)
                .|. (byte 3 `shiftL` 24)
                .|. (byte 4 `shiftL` 32)
                .|. (byte 5 `shiftL` 40)
                .|. (byte 6 `shiftL` 48)
                .|. (byte 7 `shiftL` 56)
        !jday =
            byte 8
                .|. (byte 9 `shiftL` 8)
                .|. (byte 10 `shiftL` 16)
                .|. (byte 11 `shiftL` 24)
     in julianDayAndNanosToUTCTime (fromIntegral jday) nanos

checkedAdd :: String -> Int -> Int -> Int
checkedAdd label a b =
    let r = toInteger a + toInteger b
     in if r < 0 || r > toInteger (maxBound :: Int)
            then error ("Integer overflow in " <> label)
            else fromInteger r

checkedMul :: String -> Int -> Int -> Int
checkedMul label a b =
    let r = toInteger a * toInteger b
     in if r < 0 || r > toInteger (maxBound :: Int)
            then error ("Integer overflow in " <> label)
            else fromInteger r

epochDefault :: UTCTime
epochDefault = UTCTime (ModifiedJulianDay 40587) 0

int32MaxVal :: Int
int32MaxVal = fromIntegral (maxBound :: Int32)

parallelSpliceThreshold :: Int
parallelSpliceThreshold = 16 * 1024 * 1024

is64BitInt :: Bool
is64BitInt = sizeOf (0 :: Int) == 8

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
