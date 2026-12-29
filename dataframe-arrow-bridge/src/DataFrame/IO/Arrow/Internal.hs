{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Internal ABI constants, exceptions, release FFI, and tracked allocator.
module DataFrame.IO.Arrow.Internal (
    -- * Phantom C struct tags and errors
    ArrowSchema,
    ArrowArray,
    ArrowArrayStream,
    ArrowException (..),
    einval,
    invalidArrow,
    is64BitInt,
    int32Max,

    -- * Struct sizes and byte offsets
    ptrSize,
    arrowSchemaSize,
    arrowArraySize,
    arrowArrayStreamSize,
    _schemaFormat,
    _schemaName,
    _schemaMetadata,
    _schemaFlags,
    _schemaNChildren,
    _schemaChildren,
    _schemaDictionary,
    _schemaRelease,
    _schemaPrivateData,
    _arrayLength,
    _arrayNullCount,
    _arrayOffset,
    _arrayNBuffers,
    _arrayNChildren,
    _arrayBuffers,
    _arrayChildren,
    _arrayDictionary,
    _arrayRelease,
    _arrayPrivateData,
    _streamGetSchema,
    _streamGetNext,
    _streamGetLastError,
    _streamRelease,
    _streamPrivateData,
    at,
    readAt,

    -- * Release FFI callbacks and dynamic callers
    releaseSchemaImpl,
    releaseArrayImpl,
    pReleaseSchema,
    pReleaseArray,
    callRelSchema,
    callRelArray,
    callRelStream,
    releaseSchemaIfLive,
    releaseArrayIfLive,
    releaseStreamIfLive,

    -- * Tracked C heap and StablePtr ledger
    AllocScope,
    liveArrowAllocations,
    trackedMallocBytes,
    trackedFree,
    trackedNewCString,
    trackedNewStablePtr,
    trackedFreeStablePtr,
    scopeMallocBytes,
    scopeMallocArray,
    scopeCString,
    scopeAddCleanup,
    populateWithScope,
) where

import Control.Exception (
    ErrorCall (..),
    Exception,
    mask,
    mask_,
    onException,
    throwIO,
 )
import Control.Monad (unless, when)
import Data.IORef (
    IORef,
    modifyIORef',
    newIORef,
    readIORef,
 )
import qualified Data.Text as T
import Foreign (
    FunPtr,
    Int32,
    Ptr,
    StablePtr,
    Storable (peek, poke, sizeOf),
    castPtr,
    castPtrToStablePtr,
    castStablePtrToPtr,
    deRefStablePtr,
    free,
    freeStablePtr,
    mallocBytes,
    newStablePtr,
    nullFunPtr,
    nullPtr,
    plusPtr,
    ptrToIntPtr,
 )
import Foreign.C.String (CString, newCString)
import Foreign.C.Types (CInt (..), CSize (..))

-- | Phantom tag for @struct ArrowSchema@ in the Arrow C Data Interface.
data ArrowSchema

-- | Phantom tag for @struct ArrowArray@ in the Arrow C Data Interface.
data ArrowArray

-- | Phantom tag for @struct ArrowArrayStream@ in the Arrow C Stream Interface.
data ArrowArrayStream

-- | Exceptions thrown when importing or exporting Arrow C structs.
data ArrowException
    = UnsupportedArrowFormat
        { arrowColumnName :: !T.Text
        , arrowFormat :: !String
        }
    | UnsupportedArrowColumn
        { arrowColumnName :: !T.Text
        }
    | DuplicateArrowColumn
        { arrowColumnName :: !T.Text
        }
    | ArrowStreamError
        { arrowErrorCode :: !CInt
        , arrowErrorMessage :: !T.Text
        }
    deriving (Eq)

instance Show ArrowException where
    show (UnsupportedArrowFormat col fmt) =
        "DataFrame.IO.Arrow: unsupported format '"
            ++ fmt
            ++ "' for column '"
            ++ T.unpack col
            ++ "'"
    show (UnsupportedArrowColumn col) =
        "DataFrame.IO.Arrow: unsupported column type for '"
            ++ T.unpack col
            ++ "'"
    show (DuplicateArrowColumn col) =
        "DataFrame.IO.Arrow: duplicate column name '"
            ++ T.unpack col
            ++ "'"
    show (ArrowStreamError code msg) =
        "DataFrame.IO.Arrow: ArrowArrayStream error ("
            ++ show code
            ++ "): "
            ++ T.unpack msg

instance Exception ArrowException

einval :: CInt
einval = CInt 22

invalidArrow :: String -> IO a
invalidArrow msg = throwIO (ArrowStreamError einval (T.pack msg))

is64BitInt :: Bool
is64BitInt = sizeOf (0 :: Int) == 8

int32Max :: Int
int32Max = fromIntegral (maxBound :: Int32)

ptrSize :: Int
ptrSize = sizeOf (nullPtr :: Ptr ())

arrowSchemaSize :: Int
arrowSchemaSize = 72

arrowArraySize :: Int
arrowArraySize = 80

arrowArrayStreamSize :: Int
arrowArrayStreamSize = 5 * ptrSize

_schemaFormat
    , _schemaName
    , _schemaMetadata
    , _schemaFlags
    , _schemaNChildren
    , _schemaChildren
    , _schemaDictionary
    , _schemaRelease
    , _schemaPrivateData ::
        Int
_schemaFormat = 0
_schemaName = 8
_schemaMetadata = 16
_schemaFlags = 24
_schemaNChildren = 32
_schemaChildren = 40
_schemaDictionary = 48
_schemaRelease = 56
_schemaPrivateData = 64

_arrayLength
    , _arrayNullCount
    , _arrayOffset
    , _arrayNBuffers
    , _arrayNChildren
    , _arrayBuffers
    , _arrayChildren
    , _arrayDictionary
    , _arrayRelease
    , _arrayPrivateData ::
        Int
_arrayLength = 0
_arrayNullCount = 8
_arrayOffset = 16
_arrayNBuffers = 24
_arrayNChildren = 32
_arrayBuffers = 40
_arrayChildren = 48
_arrayDictionary = 56
_arrayRelease = 64
_arrayPrivateData = 72

_streamGetSchema
    , _streamGetNext
    , _streamGetLastError
    , _streamRelease
    , _streamPrivateData ::
        Int
_streamGetSchema = 0
_streamGetNext = ptrSize
_streamGetLastError = 2 * ptrSize
_streamRelease = 3 * ptrSize
_streamPrivateData = 4 * ptrSize

at :: (Storable a) => Ptr b -> Int -> a -> IO ()
at p off = poke (castPtr (p `plusPtr` off))

readAt :: (Storable a) => Ptr b -> Int -> IO a
readAt p off = peek (castPtr (p `plusPtr` off))

-- * Release Callbacks

foreign export ccall "df_release_schema"
    releaseSchemaImpl :: Ptr ArrowSchema -> IO ()

foreign import ccall "&df_release_schema"
    pReleaseSchema :: FunPtr (Ptr ArrowSchema -> IO ())

foreign export ccall "df_release_array"
    releaseArrayImpl :: Ptr ArrowArray -> IO ()

foreign import ccall "&df_release_array"
    pReleaseArray :: FunPtr (Ptr ArrowArray -> IO ())

foreign import ccall "dynamic"
    callRelSchema :: FunPtr (Ptr ArrowSchema -> IO ()) -> Ptr ArrowSchema -> IO ()

foreign import ccall "dynamic"
    callRelArray :: FunPtr (Ptr ArrowArray -> IO ()) -> Ptr ArrowArray -> IO ()

foreign import ccall "dynamic"
    callRelStream ::
        FunPtr (Ptr ArrowArrayStream -> IO ()) -> Ptr ArrowArrayStream -> IO ()

-- | Idempotent release callback for exported 'ArrowSchema' structs.
releaseSchemaImpl :: Ptr ArrowSchema -> IO ()
releaseSchemaImpl p =
    when (p /= nullPtr) $ mask_ $ do
        rel <- readAt p _schemaRelease :: IO (FunPtr (Ptr ArrowSchema -> IO ()))
        when (rel == pReleaseSchema) $ do
            rawPriv <- readAt p _schemaPrivateData :: IO (Ptr ())
            p `at` _schemaRelease $ (nullFunPtr :: FunPtr (Ptr ArrowSchema -> IO ()))
            p `at` _schemaPrivateData $ (nullPtr :: Ptr ())
            let sp = castPtrToStablePtr rawPriv :: StablePtr (IO ())
            action <- deRefStablePtr sp
            trackedFreeStablePtr sp
            action

-- | Idempotent release callback for exported 'ArrowArray' structs.
releaseArrayImpl :: Ptr ArrowArray -> IO ()
releaseArrayImpl p =
    when (p /= nullPtr) $ mask_ $ do
        rel <- readAt p _arrayRelease :: IO (FunPtr (Ptr ArrowArray -> IO ()))
        when (rel == pReleaseArray) $ do
            rawPriv <- readAt p _arrayPrivateData :: IO (Ptr ())
            p `at` _arrayRelease $ (nullFunPtr :: FunPtr (Ptr ArrowArray -> IO ()))
            p `at` _arrayPrivateData $ (nullPtr :: Ptr ())
            let sp = castPtrToStablePtr rawPriv :: StablePtr (IO ())
            action <- deRefStablePtr sp
            trackedFreeStablePtr sp
            action

releaseSchemaIfLive :: Ptr ArrowSchema -> IO ()
releaseSchemaIfLive p =
    when (p /= nullPtr) $ mask_ $ do
        rel <- readAt p _schemaRelease :: IO (FunPtr (Ptr ArrowSchema -> IO ()))
        when (rel /= nullFunPtr) $ callRelSchema rel p

releaseArrayIfLive :: Ptr ArrowArray -> IO ()
releaseArrayIfLive p =
    when (p /= nullPtr) $ mask_ $ do
        rel <- readAt p _arrayRelease :: IO (FunPtr (Ptr ArrowArray -> IO ()))
        when (rel /= nullFunPtr) $ callRelArray rel p

releaseStreamIfLive :: Ptr ArrowArrayStream -> IO ()
releaseStreamIfLive p =
    when (p /= nullPtr) $ mask_ $ do
        rel <-
            readAt p _streamRelease :: IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
        when (rel /= nullFunPtr) $ callRelStream rel p

-- * Tracked Native Resource Ledger

foreign import ccall unsafe "df_arrow_register_ptr"
    c_arrow_register_ptr :: CSize -> IO ()

foreign import ccall unsafe "df_arrow_unregister_ptr"
    c_arrow_unregister_ptr :: CSize -> IO CInt

foreign import ccall unsafe "df_arrow_register_stable"
    c_arrow_register_stable :: CSize -> IO ()

foreign import ccall unsafe "df_arrow_unregister_stable"
    c_arrow_unregister_stable :: CSize -> IO CInt

foreign import ccall unsafe "df_arrow_live_ptrs"
    c_arrow_live_ptrs :: IO CSize

foreign import ccall unsafe "df_arrow_live_stables"
    c_arrow_live_stables :: IO CSize

ptrKey :: Ptr a -> CSize
ptrKey p = fromIntegral (ptrToIntPtr p)

-- | Return @(liveMallocBlocks, liveStablePtrs)@ currently unfreed.
liveArrowAllocations :: IO (Int, Int)
liveArrowAllocations = do
    ptrs <- c_arrow_live_ptrs
    sps <- c_arrow_live_stables
    pure (fromIntegral ptrs, fromIntegral sps)

registerPtr :: Ptr a -> IO ()
registerPtr p = c_arrow_register_ptr (ptrKey p)

unregisterPtr :: Ptr a -> IO ()
unregisterPtr p = do
    ok <- c_arrow_unregister_ptr (ptrKey p)
    unless (ok /= 0) $
        throwIO
            ( ErrorCall
                "DataFrame.IO.Arrow: double-free or untracked C pointer free"
            )

registerStable :: StablePtr a -> IO ()
registerStable sp = c_arrow_register_stable (ptrKey (castStablePtrToPtr sp))

unregisterStable :: StablePtr a -> IO ()
unregisterStable sp = do
    ok <- c_arrow_unregister_stable (ptrKey (castStablePtrToPtr sp))
    unless (ok /= 0) $
        throwIO
            ( ErrorCall
                "DataFrame.IO.Arrow: double-free or untracked StablePtr free"
            )

-- | Allocate at least 1 byte on the C heap and record it in the ledger.
trackedMallocBytes :: Int -> IO (Ptr a)
trackedMallocBytes n = mask_ $ do
    p <- mallocBytes (max 1 n)
    registerPtr p
    pure p

-- | Free a C heap block allocated by 'trackedMallocBytes' or CString helpers.
trackedFree :: Ptr a -> IO ()
trackedFree p =
    when (p /= nullPtr) $ mask_ $ do
        unregisterPtr p
        free p

-- | Allocate a NUL-terminated C string and record it in the ledger.
trackedNewCString :: String -> IO CString
trackedNewCString s = mask_ $ do
    cs <- newCString s
    registerPtr cs
    pure cs

-- | Allocate a 'StablePtr' and record it in the ledger.
trackedNewStablePtr :: a -> IO (StablePtr a)
trackedNewStablePtr x = mask_ $ do
    sp <- newStablePtr x
    registerStable sp
    pure sp

-- | Free a 'StablePtr' allocated by 'trackedNewStablePtr'.
trackedFreeStablePtr :: StablePtr a -> IO ()
trackedFreeStablePtr sp = mask_ $ do
    unregisterStable sp
    freeStablePtr sp

-- * Exception-Safe Scoped Builder

-- | LIFO cleanup stack for multi-step C struct construction.
newtype AllocScope = AllocScope (IORef [IO ()])

scopeAddCleanup :: AllocScope -> IO () -> IO ()
scopeAddCleanup (AllocScope ref) cleanup =
    modifyIORef' ref (cleanup :)

scopeMallocBytes :: AllocScope -> Int -> IO (Ptr a)
scopeMallocBytes scope n = mask_ $ do
    p <- trackedMallocBytes n
    scopeAddCleanup scope (trackedFree p)
    pure p

scopeMallocArray :: forall a. (Storable a) => AllocScope -> Int -> IO (Ptr a)
scopeMallocArray scope count
    | count <= 0 = pure nullPtr
    | otherwise = scopeMallocBytes scope (count * sizeOf (undefined :: a))

scopeCString :: AllocScope -> String -> IO CString
scopeCString scope s = mask_ $ do
    cs <- trackedNewCString s
    scopeAddCleanup scope (trackedFree cs)
    pure cs

-- | Populate a C struct inside 'mask'; unwinds all allocations on any failure.
populateWithScope ::
    (AllocScope -> IO ()) ->
    Ptr s ->
    Int ->
    Int ->
    FunPtr (Ptr s -> IO ()) ->
    IO () ->
    IO ()
populateWithScope build targetPtr relOff privOff releaseFn outerFree =
    mask $ \restore -> do
        cleanupsRef <- newIORef []
        let scope = AllocScope cleanupsRef
        restore (build scope)
            `onException` (readIORef cleanupsRef >>= sequence_)
        cleanups <- readIORef cleanupsRef
        sp <- trackedNewStablePtr (sequence_ cleanups >> outerFree)
        targetPtr `at` privOff $ castStablePtrToPtr sp
        targetPtr `at` relOff $ releaseFn
