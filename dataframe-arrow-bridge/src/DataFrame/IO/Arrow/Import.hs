{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Validated import from Arrow C Data & Stream Interface structs.
module DataFrame.IO.Arrow.Import (
    fromArrowBatch,
    foldArrowStream,
    fromArrowStream,
) where

import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import qualified Data.Vector.Unboxed.Mutable as VUM
import qualified DataFrame.Internal.Column as DI

import Control.Exception (finally, mask, throwIO)
import Control.Monad (forM, unless, when)
import Control.Monad.ST (stToIO)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.IORef (modifyIORef', newIORef, readIORef)
import Foreign (
    FunPtr,
    Int32,
    Int64,
    Ptr,
    Storable (peekElemOff),
    Word8,
    advancePtr,
    allocaBytes,
    castPtr,
    fillBytes,
    nullFunPtr,
    nullPtr,
    plusPtr,
 )
import Foreign.C.String (CString, peekCString)
import Foreign.C.Types (CInt (..))

import DataFrame.IO.Arrow.Concat (concatBatchesIO)
import DataFrame.IO.Arrow.Internal
import DataFrame.Internal.Column (Column (..))
import DataFrame.Internal.Data.PackedText (
    mkPackedContiguous,
    mkPackedContiguous32,
 )
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)

foreign import ccall "dynamic"
    callStreamGetSchema ::
        FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt) ->
        Ptr ArrowArrayStream ->
        Ptr ArrowSchema ->
        IO CInt

foreign import ccall "dynamic"
    callStreamGetNext ::
        FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt) ->
        Ptr ArrowArrayStream ->
        Ptr ArrowArray ->
        IO CInt

foreign import ccall "dynamic"
    callStreamGetLastError ::
        FunPtr (Ptr ArrowArrayStream -> IO CString) ->
        Ptr ArrowArrayStream ->
        IO CString

-- | Import an Arrow RecordBatch from C Data Interface pointers and release it.
fromArrowBatch :: Ptr schema -> Ptr array -> IO DataFrame
fromArrowBatch rawSchema rawArray = do
    when (rawSchema == nullPtr) $ invalidArrow "NULL ArrowSchema pointer"
    when (rawArray == nullPtr) $ invalidArrow "NULL ArrowArray pointer"
    let schemaPtr = castPtr rawSchema :: Ptr ArrowSchema
        arrayPtr = castPtr rawArray :: Ptr ArrowArray
    mask $ \restore ->
        ( do
            relS <-
                readAt schemaPtr _schemaRelease ::
                    IO (FunPtr (Ptr ArrowSchema -> IO ()))
            when (relS == nullFunPtr) $
                invalidArrow "ArrowSchema is already released"
            relA <-
                readAt arrayPtr _arrayRelease ::
                    IO (FunPtr (Ptr ArrowArray -> IO ()))
            when (relA == nullFunPtr) $
                invalidArrow "ArrowArray is already released"
            restore (readBatchWithSchema schemaPtr arrayPtr)
        )
            `finally` ( releaseArrayIfLive arrayPtr
                            `finally` releaseSchemaIfLive schemaPtr
                      )

-- | Strict left fold over 'DataFrame' batches from an @ArrowArrayStream@.
foldArrowStream ::
    Ptr stream ->
    acc ->
    (acc -> DataFrame -> IO acc) ->
    IO acc
foldArrowStream rawStream z step = do
    when (rawStream == nullPtr) $ invalidArrow "NULL ArrowArrayStream pointer"
    let streamPtr = castPtr rawStream :: Ptr ArrowArrayStream
    mask $ \restore ->
        ( do
            relSt <-
                readAt streamPtr _streamRelease ::
                    IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
            when (relSt == nullFunPtr) $
                invalidArrow "ArrowArrayStream is already released"
            allocaBytes arrowSchemaSize $ \schemaBuf -> do
                fillBytes schemaBuf 0 arrowSchemaSize
                ( do
                        (getSchemaFn, getNextFn) <- readStreamCallbacks streamPtr
                        rcS <- callStreamGetSchema getSchemaFn streamPtr schemaBuf
                        when (rcS /= 0) $ throwStreamError streamPtr rcS
                        _ <- restore (parseTopSchema schemaBuf)
                        let loop !acc = do
                                mDf <- pullNextBatch restore streamPtr getNextFn schemaBuf
                                case mDf of
                                    Nothing -> pure acc
                                    Just df -> do
                                        !acc' <- restore (step acc df)
                                        loop acc'
                        loop z
                    )
                    `finally` releaseSchemaIfLive schemaBuf
        )
            `finally` releaseStreamIfLive streamPtr

-- | Import an @ArrowArrayStream@ into one 'DataFrame', preserving schema.
fromArrowStream :: Ptr stream -> IO DataFrame
fromArrowStream rawStream = do
    when (rawStream == nullPtr) $ invalidArrow "NULL ArrowArrayStream pointer"
    let streamPtr = castPtr rawStream :: Ptr ArrowArrayStream
    mask $ \restore ->
        ( do
            relSt <-
                readAt streamPtr _streamRelease ::
                    IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
            when (relSt == nullFunPtr) $
                invalidArrow "ArrowArrayStream is already released"
            allocaBytes arrowSchemaSize $ \schemaBuf -> do
                fillBytes schemaBuf 0 arrowSchemaSize
                ( do
                        (getSchemaFn, getNextFn) <- readStreamCallbacks streamPtr
                        rcS <- callStreamGetSchema getSchemaFn streamPtr schemaBuf
                        when (rcS /= 0) $ throwStreamError streamPtr rcS
                        emptyDf <- restore (emptyDataFrameFromSchema schemaBuf)
                        batchesRef <- newIORef []
                        let loop = do
                                mDf <- pullNextBatch restore streamPtr getNextFn schemaBuf
                                case mDf of
                                    Nothing -> pure ()
                                    Just df -> do
                                        modifyIORef' batchesRef (df :)
                                        loop
                        loop
                        batches <- reverse <$> readIORef batchesRef
                        case batches of
                            [] -> pure emptyDf
                            _ -> restore (concatBatchesIO batches)
                    )
                    `finally` releaseSchemaIfLive schemaBuf
        )
            `finally` releaseStreamIfLive streamPtr

readStreamCallbacks ::
    Ptr ArrowArrayStream ->
    IO
        ( FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt)
        , FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt)
        )
readStreamCallbacks streamPtr = do
    getSchemaFn <- readAt streamPtr _streamGetSchema
    when (getSchemaFn == nullFunPtr) $
        invalidArrow "NULL ArrowArrayStream.get_schema callback"
    getNextFn <- readAt streamPtr _streamGetNext
    when (getNextFn == nullFunPtr) $
        invalidArrow "NULL ArrowArrayStream.get_next callback"
    pure (getSchemaFn, getNextFn)

-- | Pull and decode one batch under 'mask' so arrayBuf cannot leak on cancel.
pullNextBatch ::
    (IO DataFrame -> IO DataFrame) ->
    Ptr ArrowArrayStream ->
    FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt) ->
    Ptr ArrowSchema ->
    IO (Maybe DataFrame)
pullNextBatch restore streamPtr getNextFn schemaBuf =
    allocaBytes arrowArraySize $ \arrayBuf -> do
        fillBytes arrayBuf 0 arrowArraySize
        ( do
                rcN <- callStreamGetNext getNextFn streamPtr arrayBuf
                when (rcN /= 0) $ throwStreamError streamPtr rcN
                relA <-
                    readAt arrayBuf _arrayRelease ::
                        IO (FunPtr (Ptr ArrowArray -> IO ()))
                if relA == nullFunPtr
                    then pure Nothing
                    else Just <$> restore (readBatchWithSchema schemaBuf arrayBuf)
            )
            `finally` releaseArrayIfLive arrayBuf

throwStreamError :: Ptr ArrowArrayStream -> CInt -> IO a
throwStreamError streamPtr code = do
    getErrFn <-
        readAt streamPtr _streamGetLastError ::
            IO (FunPtr (Ptr ArrowArrayStream -> IO CString))
    msg <-
        if getErrFn == nullFunPtr
            then pure (T.pack "unknown Arrow stream error")
            else do
                cs <- callStreamGetLastError getErrFn streamPtr
                if cs == nullPtr
                    then pure (T.pack "unknown Arrow stream error")
                    else T.pack <$> peekCString cs
    throwIO (ArrowStreamError code msg)

peekCStringOrEmpty :: CString -> IO String
peekCStringOrEmpty cs
    | cs == nullPtr = pure ""
    | otherwise = peekCString cs

parseTopSchema :: Ptr ArrowSchema -> IO [(T.Text, String, Ptr ArrowSchema)]
parseTopSchema schemaPtr = do
    rootFmtCS <- readAt schemaPtr _schemaFormat :: IO CString
    when (rootFmtCS == nullPtr) $
        throwIO (UnsupportedArrowFormat (T.pack "<root>") "<null>")
    rootFmt <- peekCString rootFmtCS
    rootDict <- readAt schemaPtr _schemaDictionary :: IO (Ptr ArrowSchema)
    when (rootDict /= nullPtr) $
        throwIO
            ( UnsupportedArrowFormat
                (T.pack "<root>")
                ("dictionary(" ++ rootFmt ++ ")")
            )
    when (rootFmt /= "+s") $
        throwIO (UnsupportedArrowFormat (T.pack "<root>") rootFmt)
    nCols <- readAt schemaPtr _schemaNChildren :: IO Int64
    when (nCols < 0) $ invalidArrow "negative ArrowSchema.n_children"
    childSArr <- readAt schemaPtr _schemaChildren :: IO (Ptr (Ptr ArrowSchema))
    when (nCols > 0 && childSArr == nullPtr) $
        invalidArrow "NULL ArrowSchema.children with n_children > 0"
    forM [0 .. fromIntegral nCols - 1] $ \i -> do
        cs <- peekElemOff childSArr i
        when (cs == nullPtr) $ invalidArrow "NULL child ArrowSchema pointer"
        nameStr <- (readAt cs _schemaName :: IO CString) >>= peekCStringOrEmpty
        let !name = T.pack nameStr
        fmtCS <- readAt cs _schemaFormat :: IO CString
        when (fmtCS == nullPtr) $
            throwIO (UnsupportedArrowFormat name "<null>")
        fmtStr <- peekCString fmtCS
        dictPtr <- readAt cs _schemaDictionary :: IO (Ptr ArrowSchema)
        when (dictPtr /= nullPtr) $
            throwIO
                (UnsupportedArrowFormat name ("dictionary(" ++ fmtStr ++ ")"))
        pure (name, fmtStr, cs)

emptyDataFrameFromSchema :: Ptr ArrowSchema -> IO DataFrame
emptyDataFrameFromSchema schemaPtr = do
    fields <- parseTopSchema schemaPtr
    cols <- forM fields $ \(name, fmtStr, _) -> do
        col <- case fmtStr of
            "l" -> pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Int))
            "i" -> pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Int))
            "g" -> pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Double))
            "f" -> pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Double))
            "u" ->
                pure
                    ( PackedText
                        Nothing
                        (mkPackedContiguous32 A.empty (VU.singleton 0))
                    )
            "U" ->
                pure
                    ( PackedText
                        Nothing
                        (mkPackedContiguous32 A.empty (VU.singleton 0))
                    )
            _ -> throwIO (UnsupportedArrowFormat name fmtStr)
        pure (name, col)
    pure (fromColumns cols)

readBatchWithSchema :: Ptr ArrowSchema -> Ptr ArrowArray -> IO DataFrame
readBatchWithSchema schemaPtr arrayPtr = do
    fields <- parseTopSchema schemaPtr
    let !nCols = length fields
    topLen <- readAt arrayPtr _arrayLength :: IO Int64
    topOff <- readAt arrayPtr _arrayOffset :: IO Int64
    when (topLen < 0 || topOff < 0) $
        invalidArrow "negative ArrowArray length or offset"
    arrNCols <- readAt arrayPtr _arrayNChildren :: IO Int64
    when (arrNCols < fromIntegral nCols) $
        invalidArrow "ArrowArray.n_children < ArrowSchema.n_children"
    childAArr <- readAt arrayPtr _arrayChildren :: IO (Ptr (Ptr ArrowArray))
    when (nCols > 0 && childAArr == nullPtr) $
        invalidArrow "NULL ArrowArray.children with n_children > 0"
    let !nRows = fromIntegral topLen :: Int
    cols <- forM (zip [0 ..] fields) $ \(i, (name, fmtStr, _)) -> do
        ca <- peekElemOff childAArr i
        when (ca == nullPtr) $ invalidArrow "NULL child ArrowArray pointer"
        col <- readArrowColumn name fmtStr nRows topLen topOff ca
        pure (name, col)
    pure (fromColumns cols)

readArrowColumn ::
    T.Text -> String -> Int -> Int64 -> Int64 -> Ptr ArrowArray -> IO Column
readArrowColumn name fmtStr nRows topLen topOff arrayPtr = do
    childLen <- readAt arrayPtr _arrayLength :: IO Int64
    childOff <- readAt arrayPtr _arrayOffset :: IO Int64
    when (childLen < 0 || childOff < 0) $
        invalidArrow "negative child ArrowArray length or offset"
    when (nRows > 0 && topOff > childLen - topLen) $
        invalidArrow "child ArrowArray shorter than parent slice"
    nullCnt <- readAt arrayPtr _arrayNullCount :: IO Int64
    nBufs <- readAt arrayPtr _arrayNBuffers :: IO Int64
    bufArr <- readAt arrayPtr _arrayBuffers :: IO (Ptr (Ptr ()))
    let !off = fromIntegral (topOff + childOff) :: Int
        requireBufs req =
            when (nRows > 0) $ do
                when (bufArr == nullPtr) $
                    invalidArrow "NULL ArrowArray.buffers on non-empty column"
                when (nBufs < req) $
                    invalidArrow "insufficient ArrowArray.n_buffers"
    case fmtStr of
        "l" -> requireBufs 2 >> readInt64Col off nRows nullCnt bufArr
        "i" -> requireBufs 2 >> readInt32Col off nRows nullCnt bufArr
        "g" -> requireBufs 2 >> readFloat64Col off nRows nullCnt bufArr
        "f" -> requireBufs 2 >> readFloat32Col off nRows nullCnt bufArr
        "U" -> requireBufs 3 >> readLargeUtf8Col off nRows nullCnt bufArr
        "u" -> requireBufs 3 >> readUtf8Col off nRows nullCnt bufArr
        _ -> throwIO (UnsupportedArrowFormat name fmtStr)

readValidity :: Int -> Int -> Int64 -> Ptr () -> IO (Maybe DI.Bitmap)
readValidity !off !n !nullCnt !bitmapVoid
    | n <= 0 || nullCnt == 0 || bitmapVoid == nullPtr = pure Nothing
    | otherwise = do
        let bitmapPtr = castPtr bitmapVoid :: Ptr Word8
            !outBytes = (n + 7) `shiftR` 3
            !tailBits = n .&. 7
            !lastMask =
                if tailBits == 0
                    then 0xFF
                    else (1 `shiftL` tailBits) - 1 :: Word8
        bm <-
            if off .&. 7 == 0
                then stToIO $ do
                    let !byteOff = off `shiftR` 3
                    marr <- A.new outBytes
                    A.copyFromPointer
                        marr
                        0
                        (bitmapPtr `plusPtr` byteOff)
                        outBytes
                    when (tailBits /= 0) $ do
                        let mv = VUB.MV_Word8 (VPM.MVector 0 outBytes marr)
                        b <- VUM.unsafeRead mv (outBytes - 1)
                        VUM.unsafeWrite mv (outBytes - 1) (b .&. lastMask)
                    farr <- A.unsafeFreeze marr
                    pure (VUB.V_Word8 (VP.Vector 0 outBytes farr))
                else do
                    let !byteOff = off `shiftR` 3
                        !sh = off .&. 7
                        !srcEnd = (off + n + 7) `shiftR` 3
                        !srcBytes = srcEnd - byteOff
                    VU.generateM outBytes $ \k -> do
                        b0 <- peekElemOff bitmapPtr (byteOff + k)
                        b1 <-
                            if k + 1 < srcBytes
                                then peekElemOff bitmapPtr (byteOff + k + 1)
                                else pure 0
                        let !w = (b0 `shiftR` sh) .|. (b1 `shiftL` (8 - sh))
                        pure (if k == outBytes - 1 then w .&. lastMask else w)
        if nullCnt > 0 || DI.bitmapHasNulls n bm
            then pure (Just bm)
            else pure Nothing

copyPtrToByteArray :: Ptr a -> Int -> IO A.Array
copyPtrToByteArray !ptr !byteLen
    | byteLen <= 0 = pure A.empty
    | otherwise = stToIO $ do
        marr <- A.new byteLen
        A.copyFromPointer marr 0 (castPtr ptr) byteLen
        A.unsafeFreeze marr

requireNonNullData :: Ptr () -> String -> IO ()
requireNonNullData p label =
    when (p == nullPtr) $
        invalidArrow ("NULL " ++ label ++ " buffer on non-empty column")

readInt64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt64Col !off !n !nullCnt bufArr
    | n == 0 = pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Int))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        mbm <- readValidity off n nullCnt bitmapVoid
        vec <-
            if is64BitInt
                then do
                    arr <- copyPtrToByteArray dataPtr (n * 8)
                    pure (VUB.V_Int (VP.Vector 0 n arr))
                else VU.generateM n (fmap fromIntegral . peekElemOff dataPtr)
        pure (UnboxedColumn mbm vec)

readInt32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt32Col !off !n !nullCnt bufArr
    | n == 0 = pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Int))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
        mbm <- readValidity off n nullCnt bitmapVoid
        vec <-
            VU.generateM
                n
                (fmap (fromIntegral :: Int32 -> Int) . peekElemOff dataPtr)
        pure (UnboxedColumn mbm vec)

readFloat64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFloat64Col !off !n !nullCnt bufArr
    | n == 0 = pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Double))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Float64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Double) `advancePtr` off
        mbm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 8)
        pure (UnboxedColumn mbm (VUB.V_Double (VP.Vector 0 n arr)))

readFloat32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFloat32Col !off !n !nullCnt bufArr
    | n == 0 = pure (UnboxedColumn Nothing (VU.empty :: VU.Vector Double))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Float32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Float) `advancePtr` off
        mbm <- readValidity off n nullCnt bitmapVoid
        vec <-
            VU.generateM
                n
                (fmap (realToFrac :: Float -> Double) . peekElemOff dataPtr)
        pure (UnboxedColumn mbm vec)

validateMonotonic32 :: VU.Vector Int32 -> IO ()
validateMonotonic32 offs = do
    let !len = VU.length offs
        check !i
            | i >= len = True
            | otherwise =
                let !prev = VU.unsafeIndex offs (i - 1)
                    !cur = VU.unsafeIndex offs i
                 in prev <= cur && check (i + 1)
    unless (len == 0 || (VU.unsafeIndex offs 0 >= 0 && check 1)) $
        invalidArrow "non-monotonic or negative Utf8 offsets"

validateMonotonicInt :: VU.Vector Int -> IO ()
validateMonotonicInt offs = do
    let !len = VU.length offs
        check !i
            | i >= len = True
            | otherwise =
                let !prev = VU.unsafeIndex offs (i - 1)
                    !cur = VU.unsafeIndex offs i
                 in prev <= cur && check (i + 1)
    unless (len == 0 || (VU.unsafeIndex offs 0 >= 0 && check 1)) $
        invalidArrow "non-monotonic or negative LargeUtf8 offsets"

readUtf8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readUtf8Col !off !n !nullCnt bufArr
    | n == 0 =
        pure
            (PackedText Nothing (mkPackedContiguous32 A.empty (VU.singleton 0)))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        charVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "Utf8 offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
            charPtr = castPtr charVoid :: Ptr Word8
        baseOff32 <- peekElemOff offsetPtr 0
        endOff32 <- peekElemOff offsetPtr n
        when (baseOff32 < 0 || endOff32 < baseOff32) $
            invalidArrow "non-monotonic or negative Utf8 offsets"
        let !baseByte = fromIntegral baseOff32 :: Int
            !totalBytes = fromIntegral endOff32 - baseByte :: Int
        when (totalBytes > 0) $ requireNonNullData charVoid "Utf8 data"
        foffs <-
            if baseOff32 == 0
                then do
                    offArr <- copyPtrToByteArray offsetPtr ((n + 1) * 4)
                    pure (VUB.V_Int32 (VP.Vector 0 (n + 1) offArr))
                else
                    VU.generateM
                        (n + 1)
                        (fmap (subtract baseOff32) . peekElemOff offsetPtr)
        validateMonotonic32 foffs
        mbm <- readValidity off n nullCnt bitmapVoid
        farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
        pure (PackedText mbm (mkPackedContiguous32 farr foffs))

readLargeUtf8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readLargeUtf8Col !off !n !nullCnt bufArr
    | n == 0 =
        pure
            (PackedText Nothing (mkPackedContiguous32 A.empty (VU.singleton 0)))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        charVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "LargeUtf8 offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int64) `advancePtr` off
            charPtr = castPtr charVoid :: Ptr Word8
        baseOff64 <- peekElemOff offsetPtr 0
        endOff64 <- peekElemOff offsetPtr n
        when (baseOff64 < 0 || endOff64 < baseOff64) $
            invalidArrow "non-monotonic or negative LargeUtf8 offsets"
        let !baseByte = fromIntegral baseOff64 :: Int
            !totalBytes = fromIntegral (endOff64 - baseOff64) :: Int
        when (totalBytes > 0) $ requireNonNullData charVoid "LargeUtf8 data"
        mbm <- readValidity off n nullCnt bitmapVoid
        if totalBytes <= int32Max
            then do
                foffs <-
                    VU.generateM (n + 1) $ \i -> do
                        o <- peekElemOff offsetPtr i
                        pure (fromIntegral (o - baseOff64) :: Int32)
                validateMonotonic32 foffs
                farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
                pure (PackedText mbm (mkPackedContiguous32 farr foffs))
            else do
                foffs <-
                    VU.generateM (n + 1) $ \i -> do
                        o <- peekElemOff offsetPtr i
                        pure (fromIntegral (o - baseOff64) :: Int)
                validateMonotonicInt foffs
                farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
                pure (PackedText mbm (mkPackedContiguous farr foffs))
