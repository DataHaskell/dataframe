{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE MonoLocalBinds #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Reader.Buffer (
    ColumnBuffer,
    withColumnBuffers,
    decodeSliceInto,
    prepareColumnFreeze,
    emptyColumnForLayout,
    forceFrameSpine,
) where

import Control.Exception (bracket, evaluate)
import Control.Monad (forM, unless, when)
import Control.Monad.ST (RealWorld, ST, runST)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.Int (Int32, Int64)
import qualified Data.Map.Strict as M
import Data.Primitive.ByteArray (
    ByteArray,
    MutableByteArray,
    fillByteArray,
    newByteArray,
    newPinnedByteArray,
    readByteArray,
    unsafeFreezeByteArray,
    writeByteArray,
 )
import qualified Data.Vector as VB
import qualified Data.Vector.Mutable as VBM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import Data.Word (Word8)
import DataFrame.IO.Parquet.Reader.BytesBuffer (
    BytesStorage (..),
    DirectBytesBuffer (..),
    allocateBytesStorage,
    prepareBytesFreeze,
    recordDirectOverflow,
    releaseBytesStorage,
    writeSlabSlot,
 )
import DataFrame.IO.Parquet.Reader.FFI (
    ValidityTarget (..),
    decodeBytesDirect,
    decodeBytesSlabInto,
    decodeFixedSlice,
    decodeRepeatedSlice,
 )
import DataFrame.IO.Parquet.Reader.Scheduler (WorkItem (..))
import DataFrame.IO.Parquet.Reader.Types
import DataFrame.IO.Parquet.Schema (emptyRepeatedColumn)
import DataFrame.IO.Parquet.Time (epochToUTCTime, int96At, unixEpoch)
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Column (Column (..), Columnable, columnLength)
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    Validity (..),
    bitmapTestBit,
    concatValidity,
 )
import DataFrame.Internal.Column.Builder (concatColumns)
import DataFrame.Internal.Data.PackedText (
    PackedTextData (..),
    mkPackedContiguous32,
 )
import DataFrame.Internal.DataFrame (DataFrame (..))
import Foreign.Ptr (Ptr)

-- | Validity bits are either shared by aligned slices or private per slice.
data ValidityStorage
    = DirectValidity !(MutableByteArray RealWorld)
    | SlicedValidity !(VB.Vector (MutableByteArray RealWorld)) !(VU.Vector Int)

-- | Per-slice null flags avoid races while decoding in parallel.
data ValidityBuffer = ValidityBuffer
    { storage :: !ValidityStorage
    , sliceHasNull :: !(MutableByteArray RealWorld)
    , sliceCount :: !Int
    }

-- | Pre-allocated mutable buffer for a planned column.
data ColumnBuffer
    = FixedBuffer
        !(Maybe ValidityBuffer)
        !FixedColumnSpec
        !(MutableByteArray RealWorld)
    | BytesBuffer !(Maybe ValidityBuffer) !BytesStorage
    | RepeatedBuffer !(VBM.IOVector Column)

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
releaseColumnBuffer (BytesBuffer _ bytesStorage) =
    releaseBytesStorage bytesStorage
releaseColumnBuffer _ = pure ()

allocateColumnBuffer :: Int -> ColumnPlan -> IO ColumnBuffer
allocateColumnBuffer totalRows colPlan = case colPlan.layout of
    FixedColumn spec -> do
        let decodeSpec = fixedDecodeSpec spec
            elemBytes = elementByteWidth decodeSpec.outputKind
            !allocBytes = max 8 (checkedMul "fixed buffer bytes" totalRows elemBytes)
        valuesMba <- newPinnedByteArray allocBytes
        validityBuf <- allocateValidityIfNullable totalRows colPlan
        pure (FixedBuffer validityBuf spec valuesMba)
    BytesColumn layout -> do
        validityBuf <- allocateValidityIfNullable totalRows colPlan
        bytesStorage <- allocateBytesStorage totalRows layout colPlan.slices
        pure (BytesBuffer validityBuf bytesStorage)
    RepeatedColumn _ ->
        RepeatedBuffer <$> VBM.new (VB.length colPlan.slices)

allocateValidityIfNullable :: Int -> ColumnPlan -> IO (Maybe ValidityBuffer)
allocateValidityIfNullable totalRows colPlan
    | colPlan.description.maxDefinitionLevel > 0 =
        Just <$> allocateValidity totalRows colPlan.slices
    | otherwise = pure Nothing

allocateValidity :: Int -> VB.Vector PageSlice -> IO ValidityBuffer
allocateValidity totalRows slices = do
    let nSlices = VB.length slices
        aligned = VB.all (isBitmapAligned . (.destinationRow)) slices
    nullFlags <- newPinnedByteArray (max 1 nSlices)
    fillByteArray nullFlags 0 (max 1 nSlices) 0
    storage <-
        if aligned
            then DirectValidity <$> allocateBitmap totalRows
            else do
                mbas <- VB.mapM (allocateBitmap . (.rowCount)) slices
                pure (SlicedValidity mbas (VU.convert (VB.map (.rowCount) slices)))
    pure (ValidityBuffer storage nullFlags nSlices)

allocateBitmap :: Int -> IO (MutableByteArray RealWorld)
allocateBitmap rowCount = do
    let nBytes = checkedAdd "validity bitmap rows" rowCount 7 `shiftR` 3
        allocBytes = max 1 nBytes
    mba <- newPinnedByteArray allocBytes
    writeByteArray mba (allocBytes - 1) (0 :: Word8)
    setBitmapOnes mba 0 rowCount
    pure mba

setBitmapOnes :: MutableByteArray RealWorld -> Int -> Int -> IO ()
setBitmapOnes mba bitStart count
    | count <= 0 = pure ()
    | otherwise = do
        let shift = bitStart .&. 7
        (bitPos, remBits) <-
            if shift == 0
                then pure (bitStart, count)
                else do
                    let takeBits = min count (8 - shift)
                        mask = (((1 :: Word8) `shiftL` takeBits) - 1) `shiftL` shift
                    orByte (bitStart `shiftR` 3) mask
                    pure (bitStart + takeBits, count - takeBits)
        let fullBytes = remBits `shiftR` 3
        when (fullBytes > 0) $
            fillByteArray mba (bitPos `shiftR` 3) fullBytes 0xFF
        let tailBits = remBits .&. 7
        when (tailBits > 0) $
            orByte ((bitPos `shiftR` 3) + fullBytes) (((1 :: Word8) `shiftL` tailBits) - 1)
  where
    orByte idx mask = do
        b <- readByteArray mba idx :: IO Word8
        writeByteArray mba idx (b .|. mask)

decodeSliceInto ::
    VS.Vector Word8 ->
    Ptr WorkerScratch ->
    ColumnPlan ->
    ColumnBuffer ->
    Int ->
    IO ()
decodeSliceInto bytes scratch colPlan buffer sliceIdx =
    let slice = colPlan.slices VB.! sliceIdx
        maxDef = fromIntegral colPlan.description.maxDefinitionLevel
        target = validityTargetFor maxDef slice sliceIdx
     in case (colPlan.layout, buffer) of
            (FixedColumn _, FixedBuffer validityBuf spec valuesMba) ->
                decodeFixedSlice
                    bytes
                    scratch
                    slice
                    (fixedDecodeSpec spec)
                    valuesMba
                    (target validityBuf)
            (BytesColumn layout, BytesBuffer validityBuf storage) -> do
                let mValid = target validityBuf
                case storage of
                    DirectBytes directBuf -> do
                        ok <-
                            decodeBytesDirect
                                bytes
                                scratch
                                slice
                                layout
                                directBuf.bytes
                                directBuf.capacity
                                directBuf.offsets
                                mValid
                        unless ok $ do
                            resetValidityForSlice slice.rowCount mValid
                            decodeBytesSlabInto
                                bytes
                                scratch
                                slice
                                layout
                                mValid
                                (recordDirectOverflow directBuf)
                    SlicedBytes slots ->
                        decodeBytesSlabInto
                            bytes
                            scratch
                            slice
                            layout
                            mValid
                            (writeSlabSlot slots sliceIdx)
            (RepeatedColumn layout, RepeatedBuffer sliceCols) -> do
                col <- decodeRepeatedSlice bytes scratch slice layout
                VBM.write sliceCols sliceIdx col
            _ -> error "decodeSliceInto: column buffer does not match plan layout"

validityTargetFor ::
    Int -> PageSlice -> Int -> Maybe ValidityBuffer -> Maybe ValidityTarget
validityTargetFor _ _ _ Nothing = Nothing
validityTargetFor maxDef slice sliceIdx (Just vb) =
    let (bmMba, rowOff) = case vb.storage of
            DirectValidity mba -> (mba, slice.destinationRow)
            SlicedValidity mbas _ -> (mbas VB.! sliceIdx, 0)
     in Just (ValidityTarget bmMba rowOff vb.sliceHasNull sliceIdx maxDef)

resetValidityForSlice :: Int -> Maybe ValidityTarget -> IO ()
resetValidityForSlice _ Nothing = pure ()
resetValidityForSlice rowCount (Just vt) = do
    writeByteArray vt.sliceHasNull vt.sliceIndex (0 :: Word8)
    setBitmapOnes vt.bitmap vt.rowOffset rowCount

-- | Prepare parallelizable freeze work items and column finalizer.
prepareColumnFreeze ::
    Int -> ColumnPlan -> ColumnBuffer -> IO ([WorkItem (IO ())], IO Column)
prepareColumnFreeze totalRows colPlan buffer = case buffer of
    BytesBuffer validityBuf bytesStorage -> do
        maybeBm <- freezeValidity totalRows validityBuf
        (items, finish) <-
            prepareBytesFreeze totalRows colPlan.slices maybeBm bytesStorage
        pure (items, finish >>= forceCol)
    FixedBuffer validityBuf spec valuesMba ->
        pure ([], freezeFixedColumn totalRows spec valuesMba validityBuf >>= forceCol)
    RepeatedBuffer sliceCols ->
        pure ([], freezeRepeatedColumn totalRows sliceCols >>= forceCol)
  where
    forceCol col = evaluate (forceColumnSpine col) >> pure col

forceMaybe :: Maybe a -> ()
forceMaybe (Just !_) = ()
forceMaybe Nothing = ()

-- | Force every spine so no pinned buffer hides in a thunk.
forceColumnSpine :: Column -> ()
forceColumnSpine col = case col of
    BoxedColumn Nothing !v -> VB.foldl' (\() !_ -> ()) () v
    BoxedColumn (Just !bm) !v ->
        let !n = VB.length v
            go !i
                | i >= n = ()
                | bitmapTestBit bm i = VB.unsafeIndex v i `seq` go (i + 1)
                | otherwise = go (i + 1)
         in go 0
    UnboxedColumn bm !v -> forceMaybe bm `seq` v `seq` ()
    PackedText bm (PackedTextData !arr !offs sel _) ->
        forceMaybe bm `seq` forceMaybe sel `seq` arr `seq` offs `seq` ()
    MergedColumn a b -> forceColumnSpine a `seq` forceColumnSpine b

-- | Force dimensions, column spines and both maps; return the frame.
forceFrameSpine :: DataFrame -> DataFrame
forceFrameSpine df =
    let !(!_, !_) = dataframeDimensions df
     in VB.foldl' (\() c -> forceColumnSpine c) () (columns df) `seq`
            M.foldl' (\() !_ -> ()) () (columnIndices df) `seq`
                M.foldl' (\() !_ -> ()) () (derivingExpressions df) `seq`
                    df

-- | Build a 0-row 'Column' matching a resolved 'ColumnLayout'.
emptyColumnForLayout :: ColumnLayout -> Column
emptyColumnForLayout layout = case layout of
    FixedColumn spec -> freezeFixedBytes 0 spec emptyByteArray Nothing
    BytesColumn _ ->
        PackedText Nothing (mkPackedContiguous32 emptyByteArray (VU.singleton 0))
    RepeatedColumn rl ->
        emptyRepeatedColumn rl.maxRepetitionLevel (Just rl.physicalType)

emptyByteArray :: ByteArray
emptyByteArray = runST (newByteArray 0 >>= unsafeFreezeByteArray)

freezeValidity :: Int -> Maybe ValidityBuffer -> IO (Maybe Bitmap)
freezeValidity _ Nothing = pure Nothing
freezeValidity totalRows (Just vb) = do
    nullFlags <- forM [0 .. vb.sliceCount - 1] $ readByteArray vb.sliceHasNull
    if all (== (0 :: Word8)) nullFlags
        then pure Nothing
        else case vb.storage of
            DirectValidity mba -> do
                ba <- unsafeFreezeByteArray mba
                let nBytes = (totalRows + 7) `shiftR` 3
                let !bm = VUB.V_Word8 (VP.Vector 0 nBytes ba)
                pure (Just bm)
            SlicedValidity mbas rowCounts -> do
                parts <- forM [0 .. VB.length mbas - 1] $ \i -> do
                    ba <- unsafeFreezeByteArray (mbas VB.! i)
                    let rowCount = rowCounts VU.! i
                        nBytes = (rowCount + 7) `shiftR` 3
                        bitmap = VUB.V_Word8 (VP.Vector 0 nBytes ba)
                    pure (Validity (Just bitmap) rowCount)
                case concatValidity parts of
                    Nothing -> pure Nothing
                    Just !bm -> pure (Just bm)

freezeFixedColumn ::
    Int ->
    FixedColumnSpec ->
    MutableByteArray RealWorld ->
    Maybe ValidityBuffer ->
    IO Column
freezeFixedColumn totalRows spec valuesMba validityBuf = do
    maybeBm <- freezeValidity totalRows validityBuf
    ba <- unsafeFreezeByteArray valuesMba
    pure (freezeFixedBytes totalRows spec ba maybeBm)

freezeFixedBytes ::
    Int -> FixedColumnSpec -> ByteArray -> Maybe Bitmap -> Column
freezeFixedBytes totalRows spec ba maybeBm = case spec of
    FixedInt32 policy ->
        let v32 = VUB.V_Int32 (VP.Vector 0 totalRows ba)
         in case (maybeBm, policy) of
                (Nothing, WidenIfNoNulls) ->
                    UnboxedColumn Nothing (VU.map (fromIntegral @Int32 @Int) v32)
                _ -> UnboxedColumn maybeBm v32
    FixedInt64 policy -> case (maybeBm, policy) of
        (Nothing, WidenIfNoNulls) -> freezeInt64AsInt totalRows ba Nothing
        _ -> UnboxedColumn maybeBm (VUB.V_Int64 (VP.Vector 0 totalRows ba))
    FixedIntFrom32 ->
        UnboxedColumn maybeBm (VUB.V_Int (VP.Vector 0 totalRows ba))
    FixedIntFrom64 -> freezeInt64AsInt totalRows ba maybeBm
    FixedFloat ->
        UnboxedColumn maybeBm (VUB.V_Float (VP.Vector 0 totalRows ba))
    FixedDouble ->
        UnboxedColumn maybeBm (VUB.V_Double (VP.Vector 0 totalRows ba))
    FixedDecimal32 _ ->
        UnboxedColumn maybeBm (VUB.V_Double (VP.Vector 0 totalRows ba))
    FixedDecimal64 _ ->
        UnboxedColumn maybeBm (VUB.V_Double (VP.Vector 0 totalRows ba))
    FixedBool ->
        UnboxedColumn maybeBm (VUB.V_Bool (VP.Vector 0 totalRows ba))
    FixedInteger ->
        let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
         in runST $ buildBoxedStrict totalRows maybeBm (0 :: Integer) $ \i ->
                fromIntegral (VU.unsafeIndex v64 i)
    FixedInt96Timestamp ->
        runST (buildBoxedStrict totalRows maybeBm unixEpoch (int96At ba))
    FixedTimestamp ticksPerSec psPerTick ->
        let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
         in runST $ buildBoxedStrict totalRows maybeBm unixEpoch $ \i ->
                epochToUTCTime ticksPerSec psPerTick (VU.unsafeIndex v64 i)

freezeInt64AsInt :: Int -> ByteArray -> Maybe Bitmap -> Column
freezeInt64AsInt totalRows ba maybeBm
    | is64BitInt = UnboxedColumn maybeBm (VUB.V_Int (VP.Vector 0 totalRows ba))
    | otherwise =
        let v64 = VUB.V_Int64 (VP.Vector 0 totalRows ba)
         in UnboxedColumn maybeBm (VU.map (fromIntegral @Int64 @Int) v64)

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
    (Columnable a) => Int -> Maybe Bitmap -> a -> (Int -> a) -> ST s Column
buildBoxedStrict totalRows maybeBm defVal atRow = do
    mv <- VBM.unsafeNew totalRows
    let go !i = when (i < totalRows) $ do
            if maybe True (`bitmapTestBit` i) maybeBm
                then let !v = atRow i in VBM.unsafeWrite mv i v
                else VBM.unsafeWrite mv i defVal
            go (i + 1)
    go 0
    BoxedColumn maybeBm <$> VB.unsafeFreeze mv
