{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet.Writer.Encoder (
    Encoder (..),
    buildEncoder,
) where

import Control.Monad.ST (ST)
import Data.Bits (shiftL, (.|.))
import Data.Int (Int32, Int64)
import Data.Primitive.ByteArray (withMutableByteArrayContents, writeByteArray)
import Data.STRef (newSTRef, readSTRef, writeSTRef)
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Text.Internal (Text (Text))
import Data.Time.Calendar (toModifiedJulianDay)
import Data.Time.Clock (UTCTime (UTCTime), diffTimeToPicoseconds)
import Data.Type.Equality (TestEquality (..), (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word8)
import DataFrame.IO.Parquet.Thrift
import DataFrame.IO.Utils.RandomAccess (
    MemoryBuffer (..),
    ensureCapacity,
    writeInteger64At,
    writeWord32At,
    writeWord64At,
 )
import DataFrame.Internal.Column (
    Column (..),
    columnTypeString,
 )
import qualified DataFrame.Internal.Column as DI
import Foreign (plusPtr)
import GHC.Float (castDoubleToWord64, castFloatToWord32)
import Pinch (enum, putField)
import Type.Reflection (typeRep)

data Encoder s = Encoder
    { encType :: !ThriftType
    , convertedType :: !(Maybe ConvertedType)
    , logicalType :: !(Maybe LogicalType)
    , encodeValue :: !(MemoryBuffer s -> Int -> Int -> ST s (Int, Bool))
    , finishValues :: !(MemoryBuffer s -> Int -> ST s Int)
    }

buildEncoder :: forall s. Column -> ST s (Encoder s)
buildEncoder col@(Column lt0 pa) = case lt0 of
    DI.LNullable inner -> dispatch inner pa
    _ -> dispatch lt0 pa
  where
    dispatch :: forall a. DI.LogicalType a -> DI.PhysicalArray -> ST s (Encoder s)
    dispatch (DI.LPrimitive DI.PInt32) p =
        pure $
            scalarEncoder
                (INT32 enum)
                Nothing
                Nothing
                ( primWriter p $ \case
                    DI.PrimI32 v -> \buffer pos row -> write32 buffer pos (fromIntegral (VU.unsafeIndex v row))
                    _ -> mismatch
                )
    dispatch (DI.LPrimitive DI.PInt64) p =
        pure $
            scalarEncoder
                (INT64 enum)
                Nothing
                Nothing
                ( primWriter p $ \case
                    DI.PrimI64 v -> \buffer pos row -> write64 buffer pos (fromIntegral (VU.unsafeIndex v row))
                    _ -> mismatch
                )
    -- Int is 32 or 64 bit by platform, so always write 64-bit integers.
    dispatch (DI.LPrimitive DI.PInt) p =
        pure $
            scalarEncoder
                (INT64 enum)
                Nothing
                Nothing
                ( primWriter p $ \case
                    DI.PrimI64 v -> \buffer pos row -> write64 buffer pos (fromIntegral (VU.unsafeIndex v row))
                    _ -> mismatch
                )
    dispatch (DI.LPrimitive DI.PFloat) p =
        pure $
            scalarEncoder
                (FLOAT enum)
                Nothing
                Nothing
                ( primWriter p $ \case
                    DI.PrimF32 v -> \buffer pos row -> write32 buffer pos (castFloatToWord32 (VU.unsafeIndex v row))
                    _ -> mismatch
                )
    dispatch (DI.LPrimitive DI.PDouble) p =
        pure $
            scalarEncoder
                (DOUBLE enum)
                Nothing
                Nothing
                ( primWriter p $ \case
                    DI.PrimF64 v -> \buffer pos row -> write64 buffer pos (castDoubleToWord64 (VU.unsafeIndex v row))
                    _ -> mismatch
                )
    dispatch (DI.LPrimitive DI.PBool) p = boolEncoder col p
    dispatch DI.LText p = pure (textEncoder col p)
    dispatch lt p
        | Just Refl <- testEquality (DI.logicalTypeRep lt) (typeRep @Integer) =
            pure $
                scalarEncoder
                    (INT64 enum)
                    Nothing
                    Nothing
                    (logicalWriter lt p writeInteger64At)
        | Just Refl <- testEquality (DI.logicalTypeRep lt) (typeRep @UTCTime) =
            pure (timestampEncoder lt p)
        | otherwise =
            error ("writeParquet: unsupported column type " <> columnTypeString col)

    write32 buffer pos value = do
        writeWord32At buffer pos value
        pure (pos + 4)
    write64 buffer pos value = do
        writeWord64At buffer pos value
        pure (pos + 8)
    mismatch :: MemoryBuffer s -> Int -> Int -> ST s Int
    mismatch =
        error
            ("writeParquet: incompatible column representation for " <> columnTypeString col)

type ColumnWriter s = MemoryBuffer s -> Int -> Int -> ST s (Int, Bool)

scalarEncoder ::
    ThriftType ->
    Maybe ConvertedType ->
    Maybe LogicalType ->
    ColumnWriter s ->
    Encoder s
scalarEncoder tt conv logical encode =
    Encoder tt conv logical encode (\_ pos -> pure pos)

primWriter ::
    DI.PhysicalArray ->
    (DI.PrimitiveBuffer -> MemoryBuffer s -> Int -> Int -> ST s Int) ->
    ColumnWriter s
primWriter pa mkWrite =
    let vm = DI.arrayValidity pa
     in case DI.arrayStorage (DI.materializeWrappers pa) of
            DI.EmptyStorage -> \_ pos _ -> pure (pos, False)
            DI.PrimitiveStorage pb ->
                let writeRow = mkWrite pb
                 in \buffer pos row ->
                        if DI.validityIsValidAt vm row
                            then do
                                pos' <- writeRow buffer pos row
                                pure (pos', True)
                            else pure (pos, False)
            _ -> error "writeParquet: expected PrimitiveStorage"
{-# INLINE primWriter #-}

logicalWriter ::
    DI.LogicalType a ->
    DI.PhysicalArray ->
    (MemoryBuffer s -> Int -> a -> ST s Int) ->
    ColumnWriter s
logicalWriter lt pa writeVal =
    let vm = DI.arrayValidity pa
        paValid = pa{DI.arrayValidity = DI.AllValid}
     in \buffer pos row ->
            if DI.validityIsValidAt vm row
                then do
                    pos' <- writeVal buffer pos (DI.indexLogical lt paValid row)
                    pure (pos', True)
                else pure (pos, False)
{-# INLINE logicalWriter #-}

boolEncoder :: Column -> DI.PhysicalArray -> ST s (Encoder s)
boolEncoder col pa = do
    bitsRef <- newSTRef (0 :: Word8)
    countRef <- newSTRef (0 :: Int)
    let addBit buffer pos value = do
            bits <- readSTRef bitsRef
            count <- readSTRef countRef
            let bits' = if value then bits .|. ((1 :: Word8) `shiftL` count) else bits
                count' = count + 1
            if count' == 8
                then do
                    arr <- readSTRef buffer.arrayRef
                    writeByteArray arr pos bits'
                    writeSTRef bitsRef 0
                    writeSTRef countRef 0
                    pure (pos + 1)
                else do
                    writeSTRef bitsRef bits'
                    writeSTRef countRef count'
                    pure pos
        finish buffer pos = do
            count <- readSTRef countRef
            pos' <-
                if count > 0
                    then do
                        bits <- readSTRef bitsRef
                        arr <- readSTRef buffer.arrayRef
                        writeByteArray arr pos bits
                        pure (pos + 1)
                    else pure pos
            writeSTRef bitsRef 0
            writeSTRef countRef 0
            pure pos'
        writeBool = primWriter pa $ \case
            DI.PrimBit bs -> \buffer pos row -> addBit buffer pos (DI.testBitSlice bs row)
            _ ->
                error
                    ("writeParquet: incompatible bool representation for " <> columnTypeString col)
    pure
        ( Encoder
            (BOOLEAN enum)
            Nothing
            Nothing
            writeBool
            finish
        )

textEncoder :: Column -> DI.PhysicalArray -> Encoder s
textEncoder _col pa =
    Encoder
        (BYTE_ARRAY enum)
        (Just (UTF8 enum))
        (Just (LT_STRING (putField StringType)))
        writePresent
        (\_ pos -> pure pos)
  where
    vm = DI.arrayValidity pa
    writePresent = case DI.arrayStorage pa of
        DI.EmptyStorage -> \_ pos _ -> pure (pos, False)
        DI.PackedBytesStorage pb -> \buffer pos row ->
            if DI.validityIsValidAt vm row
                then do
                    let (bytes, start, count) = DI.packedBytesSlice pb row
                    pos' <- writeTextSlice buffer pos bytes start count
                    pure (pos', True)
                else pure (pos, False)
        DI.DictionaryStorage ixs _ vals
            | DI.PackedBytesStorage pb <- DI.arrayStorage vals -> \buffer pos row ->
                if DI.validityIsValidAt vm row
                    then do
                        let (bytes, start, count) = DI.packedBytesSlice pb (DI.indexVecAt ixs row)
                        pos' <- writeTextSlice buffer pos bytes start count
                        pure (pos', True)
                    else pure (pos, False)
        _ ->
            let paValid = pa{DI.arrayValidity = DI.AllValid}
             in \buffer pos row ->
                    if DI.validityIsValidAt vm row
                        then do
                            let Text bytes offset count = DI.indexLogical DI.LText paValid row
                            pos' <- writeTextSlice buffer pos bytes offset count
                            pure (pos', True)
                        else pure (pos, False)
    writeTextSlice buffer pos bytes offset count = do
        writeSTRef buffer.positionRef pos
        _ <- ensureCapacity buffer (pos + 4 + count)
        writeWord32At buffer pos (fromIntegral count)
        arr <- readSTRef buffer.arrayRef
        withMutableByteArrayContents arr $ \ptr ->
            TA.copyToPointer bytes offset (ptr `plusPtr` (pos + 4)) count
        pure (pos + 4 + count)

timestampEncoder :: DI.LogicalType UTCTime -> DI.PhysicalArray -> Encoder s
timestampEncoder lt pa =
    Encoder
        (INT64 enum)
        (Just (TIMESTAMP_MICROS enum))
        (Just timestampLogical)
        writeTimestamp
        (\_ pos -> pure pos)
  where
    writeTimestamp = case DI.arrayStorage (DI.materializeWrappers pa) of
        DI.PrimitiveStorage (DI.PrimI64 v) ->
            let vm = DI.arrayValidity pa
             in \buffer pos row ->
                    if DI.validityIsValidAt vm row
                        then do
                            writeWord64At buffer pos (fromIntegral (VU.unsafeIndex v row))
                            pure (pos + 8, True)
                        else pure (pos, False)
        _ -> logicalWriter lt pa writeMicros
    writeMicros buffer pos t = do
        writeWord64At buffer pos (fromIntegral (utcToMicros t))
        pure (pos + 8)

timestampLogical :: LogicalType
timestampLogical =
    LT_TIMESTAMP
        ( putField
            TimestampType
                { timestamp_isAdjustedToUTC = putField True
                , timestamp_unit = putField (MICROS (putField MicroSeconds))
                }
        )

utcToMicros :: UTCTime -> Int64
utcToMicros (UTCTime day dt) =
    fromIntegral
        ( (toModifiedJulianDay day - 40587) * 86400 * 1000000
            + diffTimeToPicoseconds dt `div` 1000000
        )
{-# INLINE utcToMicros #-}
