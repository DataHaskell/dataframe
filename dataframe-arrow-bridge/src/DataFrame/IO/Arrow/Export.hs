{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Scoped and heap-allocated export from 'DataFrame' to Arrow C structs.
module DataFrame.IO.Arrow.Export (
    withArrowBatch,
    withArrowStream,
    dataframeToArrow,
    columnToArrow,
    releaseStreamImpl,
) where

import qualified Data.ByteString as BS
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB

import Control.Exception (
    SomeException,
    finally,
    mask,
    mask_,
    onException,
    throwIO,
    try,
 )
import Control.Monad (foldM_, forM, forM_, when, zipWithM_)
import Control.Monad.ST (stToIO)
import Data.Bits (shiftL, shiftR, (.|.))
import Data.IORef (IORef, modifyIORef', newIORef, readIORef)
import Data.Int (Int16, Int8)
import Data.Time.Calendar (Day, toModifiedJulianDay)
import Data.Time.Clock (DiffTime, UTCTime (UTCTime), diffTimeToPicoseconds)
import Data.Time.LocalTime (TimeOfDay, timeOfDayToTime)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word16, Word32, Word64)
import Foreign (
    FunPtr,
    Int32,
    Int64,
    Ptr,
    StablePtr,
    Storable (pokeElemOff),
    Word8,
    allocaBytes,
    castPtr,
    castPtrToStablePtr,
    castStablePtrToPtr,
    copyBytes,
    deRefStablePtr,
    fillBytes,
    nullFunPtr,
    nullPtr,
    plusPtr,
 )
import Foreign.C.String (CString)
import Foreign.C.Types (CInt (..))
import Type.Reflection (typeRep)
import Unsafe.Coerce (unsafeCoerce)

import DataFrame.IO.Arrow.Internal
import DataFrame.Internal.Column (
    ArrowLogicalFormat (..),
    BitSlice (..),
    ByteOffsets (..),
    Column (..),
    LogicalCodec (..),
    LogicalType (..),
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    PrimitiveTag (..),
    ValidityMask (..),
    byteOffsetAt,
    compactPhysical,
    consumesValidity,
    indexBoxedAny,
    indexVecAt,
    packedBytesSlice,
    realignBitsToZero,
    validityIsValidAt,
 )
import DataFrame.Internal.DataFrame (DataFrame (..), empty)

foreign export ccall "df_stream_get_schema"
    streamGetSchemaImpl :: Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt

foreign import ccall "&df_stream_get_schema"
    pStreamGetSchema :: FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt)

foreign export ccall "df_stream_get_next"
    streamGetNextImpl :: Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt

foreign import ccall "&df_stream_get_next"
    pStreamGetNext :: FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt)

foreign export ccall "df_stream_get_last_error"
    streamGetLastErrorImpl :: Ptr ArrowArrayStream -> IO CString

foreign import ccall "&df_stream_get_last_error"
    pStreamGetLastError :: FunPtr (Ptr ArrowArrayStream -> IO CString)

foreign export ccall "df_release_stream"
    releaseStreamImpl :: Ptr ArrowArrayStream -> IO ()

foreign import ccall "&df_release_stream"
    pReleaseStream :: FunPtr (Ptr ArrowArrayStream -> IO ())

-- * Column & Batch Export

populateLeafSchema ::
    String -> T.Text -> Ptr ArrowSchema -> IO () -> IO ()
populateLeafSchema fmt colName p =
    populateWithScope
        build
        p
        _schemaRelease
        _schemaPrivateData
        pReleaseSchema
  where
    build scope = do
        fmtStr <- scopeCString scope fmt
        nameStr <- scopeCString scope (T.unpack colName)
        p `at` _schemaFormat $ fmtStr
        p `at` _schemaName $ nameStr
        p `at` _schemaMetadata $ (nullPtr :: Ptr ())
        p `at` _schemaFlags $ (0 :: Int64)
        p `at` _schemaNChildren $ (0 :: Int64)
        p `at` _schemaChildren $ (nullPtr :: Ptr ())
        p `at` _schemaDictionary $ (nullPtr :: Ptr ())

writeLeafArrayFields ::
    AllocScope -> Int -> Int64 -> [Ptr ()] -> Ptr ArrowArray -> IO ()
writeLeafArrayFields scope nRows nullCnt bufPtrs p = do
    let nb = length bufPtrs
    bufArr <- scopeMallocArray scope nb :: IO (Ptr (Ptr ()))
    zipWithM_ (pokeElemOff bufArr) [0 ..] bufPtrs
    p `at` _arrayLength $ (fromIntegral nRows :: Int64)
    p `at` _arrayNullCount $ nullCnt
    p `at` _arrayOffset $ (0 :: Int64)
    p `at` _arrayNBuffers $ (fromIntegral nb :: Int64)
    p `at` _arrayNChildren $ (0 :: Int64)
    p `at` _arrayBuffers $ bufArr
    p `at` _arrayChildren $ (nullPtr :: Ptr ())
    p `at` _arrayDictionary $ (nullPtr :: Ptr ())

scopeValidityMask :: AllocScope -> Int -> ValidityMask -> IO (Ptr (), Int64)
scopeValidityMask _ _ AllValid = pure (nullPtr, 0)
scopeValidityMask scope n AllNull
    | n <= 0 = pure (nullPtr, 0)
    | otherwise = do
        let !numBytes = max 1 ((n + 7) `shiftR` 3)
        bitmapPtr <- scopeMallocBytes scope numBytes :: IO (Ptr Word8)
        fillBytes bitmapPtr 0 numBytes
        pure (castPtr bitmapPtr, fromIntegral n)
scopeValidityMask scope n (SomeValid bs nullCnt) = do
    let !aligned = realignBitsToZero bs
        VUB.V_Word8 (VP.Vector vOff vLen ba) = bitBytes aligned
        !numBytes = max 1 ((n + 7) `shiftR` 3)
        !copyLen = min numBytes vLen
    bitmapPtr <- scopeMallocBytes scope numBytes :: IO (Ptr Word8)
    when (copyLen > 0) $
        stToIO (A.copyToPointer ba vOff bitmapPtr copyLen)
    when (copyLen < numBytes) $
        fillBytes (bitmapPtr `plusPtr` copyLen) 0 (numBytes - copyLen)
    pure (castPtr bitmapPtr, fromIntegral nullCnt)

scopeBitSlicePtr :: AllocScope -> Int -> BitSlice -> IO (Ptr Word8)
scopeBitSlicePtr scope n bs = do
    let !aligned = realignBitsToZero bs
        VUB.V_Word8 (VP.Vector vOff vLen ba) = bitBytes aligned
        !numBytes = max 1 ((n + 7) `shiftR` 3)
        !copyLen = min numBytes vLen
    dataPtr <- scopeMallocBytes scope numBytes :: IO (Ptr Word8)
    when (copyLen > 0) $
        stToIO (A.copyToPointer ba vOff dataPtr copyLen)
    when (copyLen < numBytes) $
        fillBytes (dataPtr `plusPtr` copyLen) 0 (numBytes - copyLen)
    pure dataPtr

scopeCopyByteArray :: AllocScope -> Int -> Int -> A.Array -> Int -> IO (Ptr ())
scopeCopyByteArray scope !elemSize !n !ba !vOff = do
    let !byteLen = n * elemSize
    dataPtr <- scopeMallocBytes scope (max elemSize byteLen) :: IO (Ptr Word8)
    when (byteLen > 0) $
        stToIO (A.copyToPointer ba (vOff * elemSize) dataPtr byteLen)
    pure (castPtr dataPtr)

scopeZeroBytes :: AllocScope -> Int -> Int -> IO (Ptr ())
scopeZeroBytes scope !elemSize !n = do
    let !allocLen = max elemSize (n * elemSize)
    dataPtr <- scopeMallocBytes scope allocLen :: IO (Ptr Word8)
    fillBytes dataPtr 0 allocLen
    pure (castPtr dataPtr)

packedTotalBytes :: PhysicalArray -> Int
packedTotalBytes pa = case arrayStorage pa of
    PackedBytesStorage (PackedBytes _ offs) ->
        let !n = arrayLength pa
         in if n <= 0 then 0 else byteOffsetAt offs n - byteOffsetAt offs 0
    DictionaryStorage ixs _ vals ->
        case arrayStorage vals of
            PackedBytesStorage pb ->
                let !n = arrayLength pa
                    !vm = arrayValidity pa
                    go !i !acc
                        | i >= n = acc
                        | validityIsValidAt vm i =
                            let (_, _, l) = packedBytesSlice pb (indexVecAt ixs i)
                             in go (i + 1) (acc + l)
                        | otherwise = go (i + 1) acc
                 in go 0 0
            _ -> packedTotalBytes (compactPhysical pa)
    BroadcastStorage val1 ->
        arrayLength pa * packedTotalBytes val1
    EmptyStorage -> 0
    _ -> 0

columnFormat :: T.Text -> Column -> IO String
columnFormat colName (Column lt pa) = case lt of
    LNullable inner
        | consumesValidity inner -> throwIO (UnsupportedArrowColumn colName)
        | otherwise -> formatNonNull colName inner pa
    _ -> formatNonNull colName lt pa

formatNonNull :: T.Text -> LogicalType a -> PhysicalArray -> IO String
formatNonNull colName lt pa = case lt of
    LPrimitive tag -> case tag of
        PBool -> pure "b"
        PInt8 -> pure "c"
        PInt16 -> pure "s"
        PInt32 -> pure "i"
        PInt64 -> pure "l"
        PInt -> pure "l"
        PWord8 -> pure "C"
        PWord16 -> pure "S"
        PWord32 -> pure "I"
        PWord64 -> pure "L"
        PWord -> pure "L"
        PFloat -> pure "f"
        PDouble -> pure "g"
    LText ->
        let !total = packedTotalBytes pa
         in pure (if total <= int32Max then "u" else "U")
    LBytes ->
        let !total = packedTotalBytes pa
         in pure (if total <= int32Max then "z" else "Z")
    LEncoded codec _ -> case codecArrowFormat codec of
        Just ArrowDate32 -> pure "tdD"
        Just ArrowTime64Nano -> pure "ttn"
        Just ArrowTimestampMicrosUTC -> pure "tsu:UTC"
        Just ArrowDurationNano -> pure "tDn"
        Nothing -> throwIO (UnsupportedArrowColumn colName)
    (LBoxed :: LogicalType a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) ->
            let !total = boxedTotalBytes (BS.length . TE.encodeUtf8) (compactPhysical pa)
             in pure (if total <= int32Max then "u" else "U")
        | Just Refl <- testEquality (typeRep @a) (typeRep @BS.ByteString) ->
            let !total = boxedTotalBytes BS.length (compactPhysical pa)
             in pure (if total <= int32Max then "z" else "Z")
        | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) -> pure "b"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) -> pure "c"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) -> pure "s"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) -> pure "i"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) -> pure "l"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> pure "l"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) -> pure "C"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) -> pure "S"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) -> pure "I"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) -> pure "L"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) -> pure "L"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) -> pure "f"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> pure "g"
        | Just Refl <- testEquality (typeRep @a) (typeRep @Day) -> pure "tdD"
        | Just Refl <- testEquality (typeRep @a) (typeRep @TimeOfDay) -> pure "ttn"
        | Just Refl <- testEquality (typeRep @a) (typeRep @UTCTime) -> pure "tsu:UTC"
        | Just Refl <- testEquality (typeRep @a) (typeRep @DiffTime) -> pure "tDn"
    _ -> throwIO (UnsupportedArrowColumn colName)

boxedTotalBytes :: forall a. (a -> Int) -> PhysicalArray -> Int
boxedTotalBytes measure (PhysicalArray n vm st) = case st of
    BoxedStorage arr ->
        let go !i !acc
                | i >= n = acc
                | validityIsValidAt vm i =
                    go (i + 1) (acc + measure (unsafeCoerce (indexBoxedAny arr i) :: a))
                | otherwise = go (i + 1) acc
         in go 0 0
    _ -> 0

populateColumnSchemaInPlace ::
    T.Text -> Column -> Ptr ArrowSchema -> IO () -> IO ()
populateColumnSchemaInPlace colName col sPtr outerFree = do
    fmt <- columnFormat colName col
    populateLeafSchema fmt colName sPtr outerFree

populateColumnArrayInPlace ::
    T.Text -> Column -> Ptr ArrowArray -> IO () -> IO ()
populateColumnArrayInPlace colName col aPtr =
    populateWithScope
        (\scope -> buildColumnArray scope colName col aPtr)
        aPtr
        _arrayRelease
        _arrayPrivateData
        pReleaseArray

scopeStorableVecPtr ::
    forall a.
    (Storable a) =>
    AllocScope ->
    Int ->
    (Int -> a) ->
    IO (Ptr a)
scopeStorableVecPtr scope n atIdx = do
    dataPtr <- scopeMallocArray scope (max 1 n) :: IO (Ptr a)
    forM_ [0 .. n - 1] $ \i -> pokeElemOff dataPtr i (atIdx i)
    pure dataPtr

scopeBitPackedBoolPtr :: AllocScope -> Int -> (Int -> Bool) -> IO (Ptr Word8)
scopeBitPackedBoolPtr scope n atIdx = do
    let !nBytes = max 1 ((n + 7) `shiftR` 3)
    dataPtr <- scopeMallocBytes scope nBytes :: IO (Ptr Word8)
    forM_ [0 .. nBytes - 1] $ \b -> do
        let !base = b * 8
            !limit = min 8 (n - base)
            pack !k !acc
                | k >= limit = acc
                | atIdx (base + k) = pack (k + 1) (acc .|. (1 `shiftL` k))
                | otherwise = pack (k + 1) acc
        pokeElemOff dataPtr b (pack 0 (0 :: Word8))
    pure dataPtr

utcTimeToEpochMicros :: UTCTime -> Int64
utcTimeToEpochMicros (UTCTime day diff) =
    let !days = toModifiedJulianDay day - 40_587
        !us = diffTimeToPicoseconds diff `div` 1_000_000
     in fromIntegral (days * 86_400_000_000 + us)

dayToEpochDays :: Day -> Int32
dayToEpochDays d = fromIntegral (toModifiedJulianDay d - 40_587)

timeOfDayToNanos :: TimeOfDay -> Int64
timeOfDayToNanos tod =
    fromIntegral (diffTimeToPicoseconds (timeOfDayToTime tod) `div` 1_000)

diffTimeToNanos :: DiffTime -> Int64
diffTimeToNanos dt = fromIntegral (diffTimeToPicoseconds dt `div` 1_000)

buildStorableBoxed ::
    forall a b.
    (Storable b) =>
    AllocScope ->
    Int ->
    ValidityMask ->
    PhysicalStorage ->
    b ->
    (a -> b) ->
    Ptr ArrowArray ->
    IO ()
buildStorableBoxed scope n vm st defVal conv aPtr = do
    (bmVoid, nullCnt) <- scopeValidityMask scope n vm
    dataPtr <- case st of
        BoxedStorage arr ->
            scopeStorableVecPtr scope n $ \i ->
                if validityIsValidAt vm i
                    then conv (unsafeCoerce (indexBoxedAny arr i) :: a)
                    else defVal
        _ -> scopeStorableVecPtr scope n (const defVal)
    writeLeafArrayFields scope n nullCnt [bmVoid, castPtr dataPtr] aPtr

buildBoxedBytes ::
    forall a.
    AllocScope ->
    Int ->
    ValidityMask ->
    PhysicalStorage ->
    (a -> BS.ByteString) ->
    Ptr ArrowArray ->
    IO ()
buildBoxedBytes scope n vm st toBS aPtr = do
    let bss = case st of
            BoxedStorage arr ->
                [ if validityIsValidAt vm i
                    then toBS (unsafeCoerce (indexBoxedAny arr i) :: a)
                    else BS.empty
                | i <- [0 .. n - 1]
                ]
            _ -> replicate n BS.empty
        cumOff = scanl (+) 0 (map BS.length bss)
        total = last cumOff
    (bmVoid, nullCnt) <- scopeValidityMask scope n vm
    charsPtr <- scopeMallocBytes scope (max 1 total) :: IO (Ptr Word8)
    foldM_
        ( \pos bs -> do
            BS.useAsCStringLen bs $ \(src, len) ->
                copyBytes (charsPtr `plusPtr` pos) (castPtr src) len
            pure (pos + BS.length bs)
        )
        0
        bss
    if total <= int32Max
        then do
            offPtr <- scopeMallocArray scope (n + 1) :: IO (Ptr Int32)
            zipWithM_
                (\i o -> pokeElemOff offPtr i (fromIntegral o :: Int32))
                [0 ..]
                cumOff
            writeLeafArrayFields
                scope
                n
                nullCnt
                [bmVoid, castPtr offPtr, castPtr charsPtr]
                aPtr
        else do
            offPtr <- scopeMallocArray scope (n + 1) :: IO (Ptr Int64)
            zipWithM_
                (\i o -> pokeElemOff offPtr i (fromIntegral o :: Int64))
                [0 ..]
                cumOff
            writeLeafArrayFields
                scope
                n
                nullCnt
                [bmVoid, castPtr offPtr, castPtr charsPtr]
                aPtr

buildColumnArray ::
    AllocScope -> T.Text -> Column -> Ptr ArrowArray -> IO ()
buildColumnArray scope colName (Column lt pa) aPtr = case lt of
    LNullable inner
        | consumesValidity inner -> throwIO (UnsupportedArrowColumn colName)
        | otherwise ->
            let !flat = compactPhysical pa
             in buildNonNull
                    scope
                    colName
                    inner
                    (arrayLength flat)
                    (arrayValidity flat)
                    (arrayStorage flat)
                    aPtr
    _ ->
        let !flat = compactPhysical pa
         in buildNonNull
                scope
                colName
                lt
                (arrayLength flat)
                (arrayValidity flat)
                (arrayStorage flat)
                aPtr

buildNonNull ::
    AllocScope ->
    T.Text ->
    LogicalType a ->
    Int ->
    ValidityMask ->
    PhysicalStorage ->
    Ptr ArrowArray ->
    IO ()
buildNonNull scope colName lt !n vm st aPtr = case lt of
    LPrimitive tag -> do
        (bmVoid, nullCnt) <- scopeValidityMask scope n vm
        dataPtr <- case (tag, st) of
            (PBool, PrimitiveStorage (PrimBit bs)) ->
                castPtr <$> scopeBitSlicePtr scope n bs
            (PBool, EmptyStorage) ->
                scopeZeroBytes scope 1 (max 1 ((n + 7) `shiftR` 3))
            (PInt8, PrimitiveStorage (PrimI8 (VUB.V_Int8 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 1 n ba vOff
            (PInt8, EmptyStorage) -> scopeZeroBytes scope 1 n
            (PInt16, PrimitiveStorage (PrimI16 (VUB.V_Int16 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 2 n ba vOff
            (PInt16, EmptyStorage) -> scopeZeroBytes scope 2 n
            (PInt32, PrimitiveStorage (PrimI32 (VUB.V_Int32 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 4 n ba vOff
            (PInt32, EmptyStorage) -> scopeZeroBytes scope 4 n
            (PInt64, PrimitiveStorage (PrimI64 (VUB.V_Int64 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 8 n ba vOff
            (PInt64, EmptyStorage) -> scopeZeroBytes scope 8 n
            (PInt, PrimitiveStorage (PrimI64 (VUB.V_Int64 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 8 n ba vOff
            (PInt, EmptyStorage) -> scopeZeroBytes scope 8 n
            (PWord8, PrimitiveStorage (PrimU8 (VUB.V_Word8 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 1 n ba vOff
            (PWord8, EmptyStorage) -> scopeZeroBytes scope 1 n
            (PWord16, PrimitiveStorage (PrimU16 (VUB.V_Word16 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 2 n ba vOff
            (PWord16, EmptyStorage) -> scopeZeroBytes scope 2 n
            (PWord32, PrimitiveStorage (PrimU32 (VUB.V_Word32 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 4 n ba vOff
            (PWord32, EmptyStorage) -> scopeZeroBytes scope 4 n
            (PWord64, PrimitiveStorage (PrimU64 (VUB.V_Word64 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 8 n ba vOff
            (PWord64, EmptyStorage) -> scopeZeroBytes scope 8 n
            (PWord, PrimitiveStorage (PrimU64 (VUB.V_Word64 (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 8 n ba vOff
            (PWord, EmptyStorage) -> scopeZeroBytes scope 8 n
            (PFloat, PrimitiveStorage (PrimF32 (VUB.V_Float (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 4 n ba vOff
            (PFloat, EmptyStorage) -> scopeZeroBytes scope 4 n
            (PDouble, PrimitiveStorage (PrimF64 (VUB.V_Double (VP.Vector vOff _ ba)))) ->
                scopeCopyByteArray scope 8 n ba vOff
            (PDouble, EmptyStorage) -> scopeZeroBytes scope 8 n
            _ -> throwIO (UnsupportedArrowColumn colName)
        writeLeafArrayFields scope n nullCnt [bmVoid, dataPtr] aPtr
    LText -> buildPackedOrEmpty scope n vm st aPtr
    LBytes -> buildPackedOrEmpty scope n vm st aPtr
    LEncoded codec _ -> case codecArrowFormat codec of
        Just ArrowDate32 -> do
            (bmVoid, nullCnt) <- scopeValidityMask scope n vm
            dataPtr <- case st of
                PrimitiveStorage (PrimI32 (VUB.V_Int32 (VP.Vector vOff _ ba))) ->
                    scopeCopyByteArray scope 4 n ba vOff
                EmptyStorage -> scopeZeroBytes scope 4 n
                _ -> throwIO (UnsupportedArrowColumn colName)
            writeLeafArrayFields scope n nullCnt [bmVoid, dataPtr] aPtr
        Just ArrowTimestampMicrosUTC -> do
            (bmVoid, nullCnt) <- scopeValidityMask scope n vm
            dataPtr <- case st of
                PrimitiveStorage (PrimI64 (VUB.V_Int64 (VP.Vector vOff _ ba))) ->
                    scopeCopyByteArray scope 8 n ba vOff
                EmptyStorage -> scopeZeroBytes scope 8 n
                _ -> throwIO (UnsupportedArrowColumn colName)
            writeLeafArrayFields scope n nullCnt [bmVoid, dataPtr] aPtr
        Just ArrowTime64Nano -> do
            (bmVoid, nullCnt) <- scopeValidityMask scope n vm
            dataPtr <- case st of
                PrimitiveStorage (PrimI64 v) ->
                    castPtr <$> scopeStorableVecPtr scope n (\i -> VU.unsafeIndex v i `div` 1_000)
                EmptyStorage -> scopeZeroBytes scope 8 n
                _ -> throwIO (UnsupportedArrowColumn colName)
            writeLeafArrayFields scope n nullCnt [bmVoid, dataPtr] aPtr
        Just ArrowDurationNano -> do
            (bmVoid, nullCnt) <- scopeValidityMask scope n vm
            dataPtr <- case st of
                PrimitiveStorage (PrimI64 (VUB.V_Int64 (VP.Vector vOff _ ba))) ->
                    scopeCopyByteArray scope 8 n ba vOff
                EmptyStorage -> scopeZeroBytes scope 8 n
                _ -> throwIO (UnsupportedArrowColumn colName)
            writeLeafArrayFields scope n nullCnt [bmVoid, dataPtr] aPtr
        Nothing -> throwIO (UnsupportedArrowColumn colName)
    (LBoxed :: LogicalType a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) ->
            buildBoxedBytes scope n vm st TE.encodeUtf8 aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @BS.ByteString) ->
            buildBoxedBytes scope n vm st id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) -> do
            (bmVoid, nullCnt) <- scopeValidityMask scope n vm
            dataPtr <- case st of
                BoxedStorage arr ->
                    scopeBitPackedBoolPtr scope n $ \i ->
                        validityIsValidAt vm i && (unsafeCoerce (indexBoxedAny arr i) :: Bool)
                _ ->
                    castPtr <$> scopeZeroBytes scope 1 (max 1 ((n + 7) `shiftR` 3))
            writeLeafArrayFields scope n nullCnt [bmVoid, castPtr dataPtr] aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) ->
            buildStorableBoxed @Int8 scope n vm st (0 :: Int8) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) ->
            buildStorableBoxed @Int16 scope n vm st (0 :: Int16) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) ->
            buildStorableBoxed @Int32 scope n vm st (0 :: Int32) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) ->
            buildStorableBoxed @Int64 scope n vm st (0 :: Int64) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
            buildStorableBoxed @Int scope n vm st (0 :: Int64) fromIntegral aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) ->
            buildStorableBoxed @Word8 scope n vm st (0 :: Word8) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) ->
            buildStorableBoxed @Word16 scope n vm st (0 :: Word16) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) ->
            buildStorableBoxed @Word32 scope n vm st (0 :: Word32) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) ->
            buildStorableBoxed @Word64 scope n vm st (0 :: Word64) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) ->
            buildStorableBoxed @Word scope n vm st (0 :: Word64) fromIntegral aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) ->
            buildStorableBoxed @Float scope n vm st (0 :: Float) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
            buildStorableBoxed @Double scope n vm st (0 :: Double) id aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @Day) ->
            buildStorableBoxed @Day scope n vm st (0 :: Int32) dayToEpochDays aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @TimeOfDay) ->
            buildStorableBoxed @TimeOfDay scope n vm st (0 :: Int64) timeOfDayToNanos aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @UTCTime) ->
            buildStorableBoxed @UTCTime scope n vm st (0 :: Int64) utcTimeToEpochMicros aPtr
        | Just Refl <- testEquality (typeRep @a) (typeRep @DiffTime) ->
            buildStorableBoxed @DiffTime scope n vm st (0 :: Int64) diffTimeToNanos aPtr
    _ -> throwIO (UnsupportedArrowColumn colName)

buildPackedOrEmpty ::
    AllocScope ->
    Int ->
    ValidityMask ->
    PhysicalStorage ->
    Ptr ArrowArray ->
    IO ()
buildPackedOrEmpty scope !n vm st aPtr = case st of
    PackedBytesStorage (PackedBytes arr offs) ->
        buildPackedBytes scope n vm arr offs aPtr
    EmptyStorage -> do
        (bmVoid, nullCnt) <- scopeValidityMask scope n vm
        offPtr <- scopeMallocArray scope (n + 1) :: IO (Ptr Int32)
        fillBytes offPtr 0 ((n + 1) * 4)
        charsPtr <- scopeMallocBytes scope 1 :: IO (Ptr Word8)
        fillBytes charsPtr 0 1
        writeLeafArrayFields
            scope
            n
            nullCnt
            [bmVoid, castPtr offPtr, castPtr charsPtr]
            aPtr
    _ -> throwIO (UnsupportedArrowColumn (T.pack "<packed>"))

buildPackedBytes ::
    AllocScope ->
    Int ->
    ValidityMask ->
    A.Array ->
    ByteOffsets ->
    Ptr ArrowArray ->
    IO ()
buildPackedBytes scope !n vm arr offs aPtr = do
    let !base = if n <= 0 then 0 else byteOffsetAt offs 0
        !total = if n <= 0 then 0 else byteOffsetAt offs n - base
    (bmVoid, nullCnt) <- scopeValidityMask scope n vm
    charsPtr <- scopeMallocBytes scope (max 1 total) :: IO (Ptr Word8)
    when (total > 0) $
        stToIO (A.copyToPointer arr base charsPtr total)
    if total <= int32Max
        then do
            offPtr <- scopeMallocArray scope (n + 1) :: IO (Ptr Int32)
            case offs of
                Offsets32 (VUB.V_Int32 (VP.Vector vOff _ offBa))
                    | base == 0 ->
                        stToIO
                            ( A.copyToPointer
                                offBa
                                (vOff * 4)
                                (castPtr offPtr)
                                ((n + 1) * 4)
                            )
                _ ->
                    forM_ [0 .. n] $ \i ->
                        pokeElemOff
                            offPtr
                            i
                            (fromIntegral (byteOffsetAt offs i - base) :: Int32)
            writeLeafArrayFields
                scope
                n
                nullCnt
                [bmVoid, castPtr offPtr, castPtr charsPtr]
                aPtr
        else do
            offPtr <- scopeMallocArray scope (n + 1) :: IO (Ptr Int64)
            forM_ [0 .. n] $ \i ->
                pokeElemOff
                    offPtr
                    i
                    (fromIntegral (byteOffsetAt offs i - base) :: Int64)
            writeLeafArrayFields
                scope
                n
                nullCnt
                [bmVoid, castPtr offPtr, castPtr charsPtr]
                aPtr

-- | Export a single named 'Column' as heap-allocated Arrow C structs.
columnToArrow :: T.Text -> Column -> IO (Ptr ArrowSchema, Ptr ArrowArray)
columnToArrow colName col = mask $ \restore -> do
    sPtr <- trackedMallocBytes arrowSchemaSize
    fillBytes sPtr 0 arrowSchemaSize
    restore (populateColumnSchemaInPlace colName col sPtr (trackedFree sPtr))
        `onException` trackedFree sPtr
    ( do
            aPtr <- trackedMallocBytes arrowArraySize
            fillBytes aPtr 0 arrowArraySize
            restore
                ( populateColumnArrayInPlace
                    colName
                    col
                    aPtr
                    (trackedFree aPtr)
                )
                `onException` trackedFree aPtr
            pure (sPtr, aPtr)
        )
        `onException` releaseSchemaIfLive sPtr

orderedColumns :: DataFrame -> [(T.Text, Column)]
orderedColumns df =
    let idxToName = M.fromList [(v, k) | (k, v) <- M.toList (columnIndices df)]
        ncols = M.size (columnIndices df)
     in [(idxToName M.! i, columns df V.! i) | i <- [0 .. ncols - 1]]

populateSchemaInPlace :: DataFrame -> Ptr ArrowSchema -> IO () -> IO ()
populateSchemaInPlace df topSchema =
    populateWithScope
        build
        topSchema
        _schemaRelease
        _schemaPrivateData
        pReleaseSchema
  where
    build scope = do
        let colsInOrder = orderedColumns df
            ncols = length colsInOrder
        fmts <- mapM (uncurry columnFormat) colsInOrder
        childSPtrs <- forM (zip colsInOrder fmts) $ \((name, _), fmt) ->
            mask_ $ do
                cs <- scopeMallocBytes scope arrowSchemaSize
                fillBytes cs 0 arrowSchemaSize
                populateLeafSchema fmt name cs (pure ())
                scopeAddCleanup scope (releaseSchemaIfLive cs)
                pure cs
        fmtStr <- scopeCString scope "+s"
        nameStr <- scopeCString scope ""
        childSArr <- scopeMallocArray scope ncols :: IO (Ptr (Ptr ArrowSchema))
        zipWithM_ (pokeElemOff childSArr) [0 ..] childSPtrs
        topSchema `at` _schemaFormat $ fmtStr
        topSchema `at` _schemaName $ nameStr
        topSchema `at` _schemaMetadata $ (nullPtr :: Ptr ())
        topSchema `at` _schemaFlags $ (0 :: Int64)
        topSchema `at` _schemaNChildren $ (fromIntegral ncols :: Int64)
        topSchema `at` _schemaChildren $ childSArr
        topSchema `at` _schemaDictionary $ (nullPtr :: Ptr ())

populateArrayInPlace :: DataFrame -> Ptr ArrowArray -> IO () -> IO ()
populateArrayInPlace df topArray =
    populateWithScope
        build
        topArray
        _arrayRelease
        _arrayPrivateData
        pReleaseArray
  where
    build scope = do
        let colsInOrder = orderedColumns df
            ncols = length colsInOrder
            nRows = fst (dataframeDimensions df)
        mapM_ (uncurry columnFormat) colsInOrder
        childAPtrs <- forM colsInOrder $ \(name, col) ->
            mask_ $ do
                ca <- scopeMallocBytes scope arrowArraySize
                fillBytes ca 0 arrowArraySize
                populateColumnArrayInPlace name col ca (pure ())
                scopeAddCleanup scope (releaseArrayIfLive ca)
                pure ca
        childAArr <- scopeMallocArray scope ncols :: IO (Ptr (Ptr ArrowArray))
        zipWithM_ (pokeElemOff childAArr) [0 ..] childAPtrs
        topBufArr <- scopeMallocArray scope 1 :: IO (Ptr (Ptr ()))
        pokeElemOff topBufArr 0 nullPtr
        topArray `at` _arrayLength $ (fromIntegral nRows :: Int64)
        topArray `at` _arrayNullCount $ (0 :: Int64)
        topArray `at` _arrayOffset $ (0 :: Int64)
        topArray `at` _arrayNBuffers $ (1 :: Int64)
        topArray `at` _arrayNChildren $ (fromIntegral ncols :: Int64)
        topArray `at` _arrayBuffers $ topBufArr
        topArray `at` _arrayChildren $ childAArr
        topArray `at` _arrayDictionary $ (nullPtr :: Ptr ())

-- | Export a 'DataFrame' as heap-allocated Arrow C structs.
dataframeToArrow :: DataFrame -> IO (Ptr ArrowSchema, Ptr ArrowArray)
dataframeToArrow df = mask $ \restore -> do
    topSchema <- trackedMallocBytes arrowSchemaSize
    fillBytes topSchema 0 arrowSchemaSize
    restore (populateSchemaInPlace df topSchema (trackedFree topSchema))
        `onException` trackedFree topSchema
    ( do
            topArray <- trackedMallocBytes arrowArraySize
            fillBytes topArray 0 arrowArraySize
            restore (populateArrayInPlace df topArray (trackedFree topArray))
                `onException` trackedFree topArray
            pure (topSchema, topArray)
        )
        `onException` releaseSchemaIfLive topSchema

-- | Export a 'DataFrame' as a scoped Arrow RecordBatch, releasing on exit.
withArrowBatch ::
    DataFrame -> (Ptr ArrowSchema -> Ptr ArrowArray -> IO r) -> IO r
withArrowBatch df action =
    allocaBytes arrowSchemaSize $ \sPtr ->
        allocaBytes arrowArraySize $ \aPtr ->
            mask $ \restore -> do
                fillBytes sPtr 0 arrowSchemaSize
                fillBytes aPtr 0 arrowArraySize
                ( do
                        restore (populateSchemaInPlace df sPtr (pure ()))
                        restore (populateArrayInPlace df aPtr (pure ()))
                        restore (action sPtr aPtr)
                    )
                    `finally` ( releaseArrayIfLive aPtr
                                    `finally` releaseSchemaIfLive sPtr
                              )

-- * ArrowArrayStream Export

data StreamState = StreamState
    { ssSchemaDf :: !DataFrame
    , ssRemaining :: ![DataFrame]
    , ssLastError :: !CString
    }

readStreamStateRef :: Ptr ArrowArrayStream -> IO (IORef StreamState)
readStreamStateRef streamPtr = do
    rawPriv <- readAt streamPtr _streamPrivateData :: IO (Ptr ())
    deRefStablePtr (castPtrToStablePtr rawPriv)

recordStreamError :: IORef StreamState -> SomeException -> IO CInt
recordStreamError ref ex = mask_ $ do
    cmsg <- trackedNewCString (show ex)
    st <- readIORef ref
    when (ssLastError st /= nullPtr) $ trackedFree (ssLastError st)
    modifyIORef' ref (\s -> s{ssLastError = cmsg})
    pure einval

streamGetSchemaImpl :: Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt
streamGetSchemaImpl streamPtr outSchema
    | streamPtr == nullPtr || outSchema == nullPtr = pure einval
    | otherwise = do
        fillBytes outSchema 0 arrowSchemaSize
        ref <- readStreamStateRef streamPtr
        res <- try @SomeException $ do
            st <- readIORef ref
            populateSchemaInPlace (ssSchemaDf st) outSchema (pure ())
        case res of
            Left ex -> recordStreamError ref ex
            Right () -> pure (CInt 0)

streamGetNextImpl :: Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt
streamGetNextImpl streamPtr outArray
    | streamPtr == nullPtr || outArray == nullPtr = pure einval
    | otherwise = do
        fillBytes outArray 0 arrowArraySize
        ref <- readStreamStateRef streamPtr
        res <- try @SomeException $ do
            st <- readIORef ref
            case ssRemaining st of
                [] -> pure ()
                b : bs -> do
                    modifyIORef' ref (\s -> s{ssRemaining = bs})
                    populateArrayInPlace b outArray (pure ())
        case res of
            Left ex -> recordStreamError ref ex
            Right () -> pure (CInt 0)

streamGetLastErrorImpl :: Ptr ArrowArrayStream -> IO CString
streamGetLastErrorImpl streamPtr
    | streamPtr == nullPtr = pure nullPtr
    | otherwise = do
        ref <- readStreamStateRef streamPtr
        ssLastError <$> readIORef ref

-- | Idempotent release callback for exported 'ArrowArrayStream' structs.
releaseStreamImpl :: Ptr ArrowArrayStream -> IO ()
releaseStreamImpl streamPtr =
    when (streamPtr /= nullPtr) $ mask_ $ do
        rel <-
            readAt streamPtr _streamRelease ::
                IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
        when (rel == pReleaseStream) $ do
            rawPriv <- readAt streamPtr _streamPrivateData :: IO (Ptr ())
            streamPtr
                `at` _streamRelease
                $ (nullFunPtr :: FunPtr (Ptr ArrowArrayStream -> IO ()))
            streamPtr `at` _streamPrivateData $ (nullPtr :: Ptr ())
            let sp = castPtrToStablePtr rawPriv :: StablePtr (IORef StreamState)
            ref <- deRefStablePtr sp
            st <- readIORef ref
            when (ssLastError st /= nullPtr) $ trackedFree (ssLastError st)
            trackedFreeStablePtr sp

-- | Expose a list of batch 'DataFrame's as a scoped @ArrowArrayStream@.
withArrowStream :: [DataFrame] -> (Ptr ArrowArrayStream -> IO r) -> IO r
withArrowStream batches action =
    allocaBytes arrowArrayStreamSize $ \streamPtr ->
        mask $ \restore -> do
            fillBytes streamPtr 0 arrowArrayStreamSize
            let schemaDf = case batches of
                    [] -> empty
                    b : _ -> b
            ref <- newIORef (StreamState schemaDf batches nullPtr)
            sp <- trackedNewStablePtr ref
            streamPtr `at` _streamGetSchema $ pStreamGetSchema
            streamPtr `at` _streamGetNext $ pStreamGetNext
            streamPtr `at` _streamGetLastError $ pStreamGetLastError
            streamPtr `at` _streamRelease $ pReleaseStream
            streamPtr `at` _streamPrivateData $ castStablePtrToPtr sp
            restore (action streamPtr) `finally` releaseStreamIfLive streamPtr
