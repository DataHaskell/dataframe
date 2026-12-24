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
    freezeIntoColumn,
    emptyColumnForLayout,
) where

import Control.Exception (bracket)
import Control.Monad (forM, unless, when)
import Control.Monad.ST (RealWorld, ST, runST)
import Data.Bits (shiftL, shiftR, (.&.))
import Data.Int (Int32, Int64)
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
    freezeBytesStorage,
    releaseBytesStorage,
 )
import DataFrame.IO.Parquet.Reader.FFI (
    ValidityTarget (..),
    decodeBytesDirect,
    decodeBytesSlabInto,
    decodeFixedSlice,
    decodeRepeatedSlice,
 )
import DataFrame.IO.Parquet.Reader.Types (
    BytesLayout,
    ColumnLayout (..),
    ColumnPlan (..),
    FixedColumnSpec (..),
    FixedDecodeSpec (..),
    NullIntPolicy (..),
    PageSlice (..),
    ReadPlan (..),
    RepeatedLayout (..),
    WorkerScratch,
    checkedAdd,
    checkedMul,
    elementByteWidth,
    fixedDecodeSpec,
    is64BitInt,
    isBitmapAligned,
 )
import DataFrame.IO.Parquet.Schema (emptyRepeatedColumn)
import DataFrame.IO.Parquet.Time (
    epochToUTCTime,
    int96At,
    unixEpoch,
 )
import DataFrame.IO.Parquet.Utils (ColumnDescription (..))
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    columnLength,
 )
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    Validity (..),
    bitmapTestBit,
    concatValidity,
 )
import DataFrame.Internal.Column.Builder (concatColumns)
import DataFrame.Internal.Data.PackedText (mkPackedContiguous32)
import Foreign.Ptr (Ptr)

-- | Validity bits are either shared by aligned slices or private per slice.
data ValidityStorage
    = DirectValidity !(MutableByteArray RealWorld)
    | SlicedValidity !(VB.Vector (MutableByteArray RealWorld))

-- | Per-slice null flags avoid races while decoding in parallel.
data ValidityBuffer = ValidityBuffer
    { storage :: !ValidityStorage
    , sliceHasNull :: !(MutableByteArray RealWorld)
    , sliceRowCounts :: !(VU.Vector Int)
    }

-- | Pre-allocated mutable buffer paired with its resolved 'ColumnLayout'.
data ColumnBuffer
    = FixedBuffer
        { spec :: !FixedColumnSpec
        , values :: !(MutableByteArray RealWorld) -- pinned
        , validity :: !(Maybe ValidityBuffer)
        }
    | BytesBuffer
        { bytesLayout :: !BytesLayout
        , validity :: !(Maybe ValidityBuffer)
        , storage :: !BytesStorage
        }
    | RepeatedBuffer
        { repeatedLayout :: !RepeatedLayout
        , sliceColumns :: !(VBM.IOVector Column)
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
releaseColumnBuffer (BytesBuffer _ _ bytesStorage) =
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
        pure
            FixedBuffer
                { spec = spec
                , values = valuesMba
                , validity = validityBuf
                }
    BytesColumn layout -> do
        validityBuf <- allocateValidityIfNullable totalRows colPlan
        bytesStorage <- allocateBytesStorage totalRows layout colPlan.slices
        pure
            BytesBuffer
                { bytesLayout = layout
                , validity = validityBuf
                , storage = bytesStorage
                }
    RepeatedColumn layout ->
        RepeatedBuffer layout <$> VBM.new (VB.length colPlan.slices)

allocateValidityIfNullable :: Int -> ColumnPlan -> IO (Maybe ValidityBuffer)
allocateValidityIfNullable totalRows colPlan
    | colPlan.description.maxDefinitionLevel > 0 =
        Just <$> allocateValidity totalRows colPlan.slices
    | otherwise = pure Nothing

allocateValidity :: Int -> VB.Vector PageSlice -> IO ValidityBuffer
allocateValidity totalRows slices = do
    let nSlices = VB.length slices
        rowCounts = VU.convert (VB.map (.rowCount) slices)
        aligned = VB.all (isBitmapAligned . (.destinationRow)) slices
    nullFlags <- newPinnedByteArray (max 1 nSlices)
    fillByteArray nullFlags 0 (max 1 nSlices) 0
    storage <-
        if aligned
            then DirectValidity <$> allocateBitmap totalRows
            else SlicedValidity <$> VB.mapM (allocateBitmap . (.rowCount)) slices
    pure
        ValidityBuffer
            { storage = storage
            , sliceHasNull = nullFlags
            , sliceRowCounts = rowCounts
            }

allocateBitmap :: Int -> IO (MutableByteArray RealWorld)
allocateBitmap rowCount = do
    let nBytes = checkedAdd "validity bitmap rows" rowCount 7 `shiftR` 3
    mba <- newPinnedByteArray (max 1 nBytes)
    initBitmapBytes mba rowCount
    pure mba

initBitmapBytes :: MutableByteArray RealWorld -> Int -> IO ()
initBitmapBytes mba rowCount = do
    let nBytes = checkedAdd "validity bitmap rows" rowCount 7 `shiftR` 3
        lastBits = rowCount .&. 7
        lastByte = if lastBits == 0 then 0xFF else (1 `shiftL` lastBits) - 1 :: Word8
    when (nBytes > 0) $ do
        fillByteArray mba 0 nBytes 0xFF
        when (lastBits /= 0) $ writeByteArray mba (nBytes - 1) lastByte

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
     in case buffer of
            FixedBuffer spec valuesMba validityBuf ->
                decodeFixedSlice
                    bytes
                    scratch
                    slice
                    (fixedDecodeSpec spec)
                    valuesMba
                    (validityTargetFor maxDef slice sliceIdx validityBuf)
            BytesBuffer layout validityBuf storage -> do
                let mValid = validityTargetFor maxDef slice sliceIdx validityBuf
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
                            resetValidityForSlice slice.rowCount sliceIdx validityBuf
                            decodeBytesSlabInto
                                bytes
                                scratch
                                slice
                                layout
                                mValid
                                directBuf.overflowSlab
                                0
                    SlicedBytes slabVec ->
                        decodeBytesSlabInto
                            bytes
                            scratch
                            slice
                            layout
                            mValid
                            slabVec
                            sliceIdx
            RepeatedBuffer layout sliceCols -> do
                col <- decodeRepeatedSlice bytes scratch slice layout
                VBM.write sliceCols sliceIdx col

validityTargetFor ::
    Int -> PageSlice -> Int -> Maybe ValidityBuffer -> Maybe ValidityTarget
validityTargetFor _ _ _ Nothing = Nothing
validityTargetFor maxDef slice sliceIdx (Just vb) =
    let (bmMba, rowOff) = case vb.storage of
            DirectValidity mba -> (mba, slice.destinationRow)
            SlicedValidity mbas -> (mbas VB.! sliceIdx, 0)
     in Just
            ValidityTarget
                { bitmap = bmMba
                , rowOffset = rowOff
                , sliceHasNull = vb.sliceHasNull
                , sliceIndex = sliceIdx
                , maxDef = maxDef
                }

resetValidityForSlice :: Int -> Int -> Maybe ValidityBuffer -> IO ()
resetValidityForSlice _ _ Nothing = pure ()
resetValidityForSlice rowCount sliceIdx (Just vb) = do
    writeByteArray vb.sliceHasNull sliceIdx (0 :: Word8)
    let bmMba = case vb.storage of
            DirectValidity mba -> mba
            SlicedValidity mbas -> mbas VB.! sliceIdx
    initBitmapBytes bmMba rowCount

-- | Freeze a decoded 'ColumnBuffer' into its final immutable 'Column'.
freezeIntoColumn :: Bool -> Int -> ColumnPlan -> ColumnBuffer -> IO Column
freezeIntoColumn useParallel totalRows colPlan buffer = case buffer of
    FixedBuffer spec valuesMba validityBuf ->
        freezeFixedColumn
            totalRows
            spec
            valuesMba
            validityBuf
    BytesBuffer _ validityBuf bytesStorage -> do
        maybeBm <- freezeValidity totalRows validityBuf
        freezeBytesStorage useParallel totalRows colPlan.slices maybeBm bytesStorage
    RepeatedBuffer _ sliceCols ->
        freezeRepeatedColumn totalRows sliceCols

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
freezeValidity totalRows (Just validityBuf) = do
    let nSlices = VU.length validityBuf.sliceRowCounts
    nullFlags <- forM [0 .. nSlices - 1] $ readByteArray validityBuf.sliceHasNull
    if all (== (0 :: Word8)) nullFlags
        then pure Nothing
        else case validityBuf.storage of
            DirectValidity mba -> do
                ba <- unsafeFreezeByteArray mba
                let nBytes = (totalRows + 7) `shiftR` 3
                pure (Just (VUB.V_Word8 (VP.Vector 0 nBytes ba)))
            SlicedValidity mbas -> do
                parts <- forM [0 .. nSlices - 1] $ \i -> do
                    ba <- unsafeFreezeByteArray (mbas VB.! i)
                    let rowCount = validityBuf.sliceRowCounts VU.! i
                        nBytes = (rowCount + 7) `shiftR` 3
                        bitmap = VUB.V_Word8 (VP.Vector 0 nBytes ba)
                    pure (Validity (Just bitmap) rowCount)
                pure (concatValidity parts)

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
    (Columnable a) =>
    Int ->
    Maybe Bitmap ->
    a ->
    (Int -> a) ->
    ST s Column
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
