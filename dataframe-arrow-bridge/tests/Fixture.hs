{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Declarative Arrow C struct builders and zero-leak test harness.
module Fixture (
    NullMode (..),
    MockCol (..),
    MockBatch (..),
    ReleaseCounts (..),
    mockBatch,
    malformedCol,
    leakFreeTest,
    assertZeroLeaks,
    withMockBatch,
    assertReleasedOnce,
    expectArrowError,
    MockStreamSpec (..),
    defaultStreamSpec,
    withMockStream,
) where

import Control.Exception (bracket, try)
import Control.Monad (when, zipWithM_)
import Data.Bits (setBit, shiftR)
import Data.IORef (IORef, modifyIORef', newIORef, readIORef)
import Data.Maybe (fromMaybe)
import DataFrame.IO.Arrow
import DataFrame.IO.Arrow.Internal
import Foreign (
    FunPtr,
    Int32,
    Int64,
    Ptr,
    Storable,
    Word8,
    allocaBytes,
    castPtr,
    fillBytes,
    free,
    freeHaskellFunPtr,
    mallocArray,
    mallocBytes,
    nullFunPtr,
    nullPtr,
    pokeElemOff,
 )
import Foreign.C.String (CString, newCString)
import Foreign.C.Types (CInt (..))
import System.Mem (performGC)
import Test.HUnit

data NullMode = ExactNullCount | UnknownNullCount

data MockCol
    = ColInt32 String [Int32] (Maybe [Bool])
    | ColInt64 String [Int64] (Maybe [Bool])
    | ColFloat String [Float] (Maybe [Bool])
    | ColDouble String [Double] (Maybe [Bool])
    | ColUtf8 String [String] (Maybe [Bool])
    | ColLUtf8 String [String] (Maybe [Bool])
    | ColMalformed
        { cmName :: !(Maybe String)
        , cmFormat :: !(Maybe String)
        , cmHasDict :: !Bool
        , cmLength :: !Int64
        , cmOffset :: !Int64
        , cmNBuffers :: !Int64
        , cmNullBufs :: !Bool
        , cmNullData :: !Bool
        , cmBadOffs32 :: !(Maybe [Int32])
        , cmBadOffs64 :: !(Maybe [Int64])
        }

data MockBatch = MockBatch
    { mbRootFormat :: !(Maybe String)
    , mbRootDict :: !Bool
    , mbLength :: !Int64
    , mbParentOff :: !Int64
    , mbChildOff :: !Int64
    , mbArrayNCols :: !(Maybe Int64)
    , mbNullChilds :: !Bool
    , mbNullSchemaChilds :: !Bool
    , mbNullChildEntry :: !Bool
    , mbNullMode :: !NullMode
    , mbCols :: ![MockCol]
    }

data ReleaseCounts = ReleaseCounts
    { rcSchema :: !(IORef Int)
    , rcArray :: !(IORef Int)
    }

mockBatch :: Int -> [MockCol] -> MockBatch
mockBatch len cols =
    MockBatch
        { mbRootFormat = Just "+s"
        , mbRootDict = False
        , mbLength = fromIntegral len
        , mbParentOff = 0
        , mbChildOff = 0
        , mbArrayNCols = Nothing
        , mbNullChilds = False
        , mbNullSchemaChilds = False
        , mbNullChildEntry = False
        , mbNullMode = ExactNullCount
        , mbCols = cols
        }

malformedCol :: String -> String -> MockCol
malformedCol name fmt =
    ColMalformed
        { cmName = Just name
        , cmFormat = Just fmt
        , cmHasDict = False
        , cmLength = 4
        , cmOffset = 0
        , cmNBuffers = 2
        , cmNullBufs = False
        , cmNullData = False
        , cmBadOffs32 = Nothing
        , cmBadOffs64 = Nothing
        }

-- | Assert that no tracked C blocks or StablePtrs leaked during the action.
assertZeroLeaks :: String -> IO a -> IO a
assertZeroLeaks label action = do
    performGC
    before <- liveArrowAllocations
    res <- action
    performGC
    after <- liveArrowAllocations
    assertEqual (label ++ ": leaked (C blocks, StablePtrs)") before after
    pure res

-- | Wrap an HUnit assertion in a labeled test that enforces 0 native leaks.
leakFreeTest :: String -> Assertion -> Test
leakFreeTest label body = TestLabel label (TestCase (assertZeroLeaks label body))

assertReleasedOnce :: ReleaseCounts -> Assertion
assertReleasedOnce rc = do
    s <- readIORef (rcSchema rc)
    a <- readIORef (rcArray rc)
    assertEqual "ArrowSchema released exactly once" 1 s
    assertEqual "ArrowArray released exactly once" 1 a

-- | Assert 'fromArrowBatch' rejects a malformed batch AND releases both roots.
expectArrowError :: String -> MockBatch -> Assertion
expectArrowError label spec =
    withMockBatch spec $ \rc sPtr aPtr -> do
        res <- try @ArrowException (fromArrowBatch sPtr aPtr)
        case res of
            Left _ -> assertReleasedOnce rc
            Right df ->
                assertFailure
                    (label ++ ": expected ArrowException, got " ++ show df)

foreign import ccall "wrapper"
    mkRelSchema ::
        (Ptr ArrowSchema -> IO ()) -> IO (FunPtr (Ptr ArrowSchema -> IO ()))

foreign import ccall "wrapper"
    mkRelArray ::
        (Ptr ArrowArray -> IO ()) -> IO (FunPtr (Ptr ArrowArray -> IO ()))

foreign import ccall "wrapper"
    mkRelStream ::
        (Ptr ArrowArrayStream -> IO ()) ->
        IO (FunPtr (Ptr ArrowArrayStream -> IO ()))

foreign import ccall "wrapper"
    mkGetSchema ::
        (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt) ->
        IO (FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt))

foreign import ccall "wrapper"
    mkGetNext ::
        (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt) ->
        IO (FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt))

foreign import ccall "wrapper"
    mkGetLastError ::
        (Ptr ArrowArrayStream -> IO CString) ->
        IO (FunPtr (Ptr ArrowArrayStream -> IO CString))

packValidityBits :: [Bool] -> [Word8]
packValidityBits bs =
    let n = length bs
        nBytes = max 1 ((n + 7) `shiftR` 3)
        byteAt b =
            foldl
                ( \acc k ->
                    let idx = b * 8 + k
                     in if idx < n && (bs !! idx) then setBit acc k else acc
                )
                (0 :: Word8)
                [0 .. 7]
     in map byteAt [0 .. nBytes - 1]

cStr :: IORef [IO ()] -> Maybe String -> IO CString
cStr _ Nothing = pure nullPtr
cStr cleanups (Just s) = do
    p <- newCString s
    modifyIORef' cleanups (free p :)
    pure p

cArr :: (Storable a) => IORef [IO ()] -> [a] -> IO (Ptr a)
cArr cleanups xs = do
    p <- mallocArray (max 1 (length xs))
    modifyIORef' cleanups (free p :)
    zipWithM_ (pokeElemOff p) [0 ..] xs
    pure p

cBytes :: IORef [IO ()] -> Int -> IO (Ptr a)
cBytes cleanups n = do
    let sz = max 1 n
    p <- mallocBytes sz
    modifyIORef' cleanups ((fillBytes p 0xDD sz >> free p) :)
    fillBytes p 0 sz
    pure p

-- | Build a scoped C 'ArrowSchema' + 'ArrowArray' pair from a 'MockBatch'.
withMockBatch ::
    MockBatch ->
    (ReleaseCounts -> Ptr ArrowSchema -> Ptr ArrowArray -> IO a) ->
    IO a
withMockBatch spec action = do
    sRef <- newIORef 0
    aRef <- newIORef 0
    cleanups <- newIORef ([] :: [IO ()])
    bracket
        ( do
            relS <- mkRelSchema $ \p -> do
                modifyIORef' sRef (+ 1)
                p `at` _schemaRelease $ (nullFunPtr :: FunPtr ())
            relA <- mkRelArray $ \p -> do
                modifyIORef' aRef (+ 1)
                p `at` _arrayRelease $ (nullFunPtr :: FunPtr ())
            pure (relS, relA)
        )
        ( \(relS, relA) -> do
            readIORef cleanups >>= sequence_
            freeHaskellFunPtr relS
            freeHaskellFunPtr relA
        )
        $ \(relS, relA) -> do
            let nCols = length (mbCols spec)
            topS <- cBytes cleanups arrowSchemaSize :: IO (Ptr ArrowSchema)
            topA <- cBytes cleanups arrowArraySize :: IO (Ptr ArrowArray)
            dummyDict <- cBytes cleanups arrowSchemaSize :: IO (Ptr ArrowSchema)
            rFmt <- cStr cleanups (mbRootFormat spec)
            topS `at` _schemaFormat $ rFmt
            topS `at` _schemaNChildren $ (fromIntegral nCols :: Int64)
            topS `at` _schemaDictionary $
                if mbRootDict spec then dummyDict else nullPtr
            topS `at` _schemaRelease $ relS

            childPairs <- mapM (allocCol cleanups dummyDict) (mbCols spec)
            let cSPtrs = map fst childPairs
                cAPtrs = map snd childPairs
            cSArr <-
                if mbNullSchemaChilds spec
                    then pure nullPtr
                    else cArr cleanups [if mbNullChildEntry spec then nullPtr else p | p <- cSPtrs]
            cAArr <-
                if mbNullChilds spec
                    then pure nullPtr
                    else cArr cleanups [if mbNullChildEntry spec then nullPtr else p | p <- cAPtrs]
            topS `at` _schemaChildren $ cSArr

            rBufs <- cArr cleanups [nullPtr :: Ptr ()]
            let arrNCols = fromMaybe (fromIntegral nCols) (mbArrayNCols spec)
            topA `at` _arrayLength $ mbLength spec
            topA `at` _arrayOffset $ mbParentOff spec
            topA `at` _arrayNBuffers $ (1 :: Int64)
            topA `at` _arrayNChildren $ arrNCols
            topA `at` _arrayBuffers $ rBufs
            topA `at` _arrayChildren $ cAArr
            topA `at` _arrayRelease $ relA

            action (ReleaseCounts sRef aRef) topS topA
  where
    childOff = mbChildOff spec
    sliceStart = max 0 (fromIntegral (mbParentOff spec + childOff))
    sliceEnd = sliceStart + max 0 (fromIntegral (mbLength spec))

    mkValidBuf _ Nothing = pure (nullPtr, 0 :: Int64)
    mkValidBuf cleanups (Just flags) = do
        let sliced = take (sliceEnd - sliceStart) (drop sliceStart flags)
            exact = fromIntegral (length (filter not sliced)) :: Int64
            nc = case mbNullMode spec of
                ExactNullCount -> exact
                UnknownNullCount -> -1
        bp <- cArr cleanups (packValidityBits flags)
        pure (castPtr bp, nc)

    allocCol cleanups dummyDict col = do
        cs <- cBytes cleanups arrowSchemaSize :: IO (Ptr ArrowSchema)
        ca <- cBytes cleanups arrowArraySize :: IO (Ptr ArrowArray)
        let setPrim nm fmt vals mValid = do
                fP <- cStr cleanups (Just fmt)
                nP <- cStr cleanups (Just nm)
                cs `at` _schemaFormat $ fP
                cs `at` _schemaName $ nP
                (bmP, nc) <- mkValidBuf cleanups mValid
                dP <- cArr cleanups vals
                bArr <- cArr cleanups [bmP, castPtr dP]
                let physLen = fromIntegral (length vals) - childOff
                ca `at` _arrayLength $ physLen
                ca `at` _arrayNullCount $ nc
                ca `at` _arrayOffset $ childOff
                ca `at` _arrayNBuffers $ (2 :: Int64)
                ca `at` _arrayBuffers $ bArr
                pure (cs, ca)
        case col of
            ColInt32 nm vs mv -> setPrim nm "i" vs mv
            ColInt64 nm vs mv -> setPrim nm "l" vs mv
            ColFloat nm vs mv -> setPrim nm "f" vs mv
            ColDouble nm vs mv -> setPrim nm "g" vs mv
            ColUtf8 nm strs mv -> do
                fP <- cStr cleanups (Just "u")
                nP <- cStr cleanups (Just nm)
                cs `at` _schemaFormat $ fP
                cs `at` _schemaName $ nP
                (bmP, nc) <- mkValidBuf cleanups mv
                let bytes =
                        concatMap (map (fromIntegral . fromEnum)) strs ::
                            [Word8]
                    offs =
                        map fromIntegral (scanl (+) 0 (map length strs)) ::
                            [Int32]
                oP <- cArr cleanups offs
                chP <- cArr cleanups bytes
                bArr <- cArr cleanups [bmP, castPtr oP, castPtr chP]
                ca `at` _arrayLength $ (fromIntegral (length strs) - childOff)
                ca `at` _arrayNullCount $ nc
                ca `at` _arrayOffset $ childOff
                ca `at` _arrayNBuffers $ (3 :: Int64)
                ca `at` _arrayBuffers $ bArr
                pure (cs, ca)
            ColLUtf8 nm strs mv -> do
                fP <- cStr cleanups (Just "U")
                nP <- cStr cleanups (Just nm)
                cs `at` _schemaFormat $ fP
                cs `at` _schemaName $ nP
                (bmP, nc) <- mkValidBuf cleanups mv
                let bytes =
                        concatMap (map (fromIntegral . fromEnum)) strs ::
                            [Word8]
                    offs =
                        map fromIntegral (scanl (+) 0 (map length strs)) ::
                            [Int64]
                oP <- cArr cleanups offs
                chP <- cArr cleanups bytes
                bArr <- cArr cleanups [bmP, castPtr oP, castPtr chP]
                ca `at` _arrayLength $ (fromIntegral (length strs) - childOff)
                ca `at` _arrayNullCount $ nc
                ca `at` _arrayOffset $ childOff
                ca `at` _arrayNBuffers $ (3 :: Int64)
                ca `at` _arrayBuffers $ bArr
                pure (cs, ca)
            cm@ColMalformed{} -> do
                fP <- cStr cleanups (cmFormat cm)
                nP <- cStr cleanups (cmName cm)
                cs `at` _schemaFormat $ fP
                cs `at` _schemaName $ nP
                cs `at` _schemaDictionary $
                    if cmHasDict cm then dummyDict else nullPtr
                dummyData <- cBytes cleanups 64
                o32P <- case cmBadOffs32 cm of
                    Nothing -> pure (castPtr dummyData)
                    Just os -> castPtr <$> cArr cleanups os
                o64P <- case cmBadOffs64 cm of
                    Nothing -> pure (castPtr dummyData)
                    Just os -> castPtr <$> cArr cleanups os
                let dPtr = if cmNullData cm then nullPtr else dummyData
                    offBuf
                        | Just _ <- cmBadOffs64 cm = o64P
                        | otherwise = o32P
                bArr <-
                    if cmNullBufs cm
                        then pure nullPtr
                        else cArr cleanups [nullPtr, if cmNBuffers cm >= 3 then offBuf else dPtr, dPtr]
                ca `at` _arrayLength $ cmLength cm
                ca `at` _arrayOffset $ cmOffset cm
                ca `at` _arrayNBuffers $ cmNBuffers cm
                ca `at` _arrayBuffers $ bArr
                pure (cs, ca)

-- * Custom ArrowArrayStream Builder

data MockStreamSpec = MockStreamSpec
    { msNullGetSchema :: !Bool
    , msNullGetNext :: !Bool
    , msSchemaErrno :: !CInt
    , msNextErrno :: !CInt
    , msErrorMessage :: !(Maybe String)
    }

defaultStreamSpec :: MockStreamSpec
defaultStreamSpec =
    MockStreamSpec
        { msNullGetSchema = False
        , msNullGetNext = False
        , msSchemaErrno = CInt 0
        , msNextErrno = CInt 0
        , msErrorMessage = Nothing
        }

withMockStream ::
    MockStreamSpec ->
    (IORef Int -> IORef Int -> Ptr ArrowArrayStream -> IO a) ->
    IO a
withMockStream spec action = do
    stRelRef <- newIORef 0
    sRelRef <- newIORef 0
    errCStr <- case msErrorMessage spec of
        Nothing -> pure nullPtr
        Just s -> newCString s
    fmtCStr <- newCString "+s"
    bracket
        ( do
            relS <- mkRelSchema $ \p -> do
                modifyIORef' sRelRef (+ 1)
                p `at` _schemaRelease $ (nullFunPtr :: FunPtr ())
            getS <- mkGetSchema $ \_ outS ->
                if msSchemaErrno spec /= 0
                    then pure (msSchemaErrno spec)
                    else do
                        fillBytes outS 0 arrowSchemaSize
                        outS `at` _schemaFormat $ fmtCStr
                        outS `at` _schemaRelease $ relS
                        pure (CInt 0)
            getN <- mkGetNext $ \_ outA -> do
                fillBytes outA 0 arrowArraySize
                pure (msNextErrno spec)
            getE <- mkGetLastError (\_ -> pure errCStr)
            relSt <- mkRelStream $ \p -> do
                modifyIORef' stRelRef (+ 1)
                p `at` _streamRelease $ (nullFunPtr :: FunPtr ())
            pure (relS, getS, getN, getE, relSt)
        )
        ( \(relS, getS, getN, getE, relSt) -> do
            when (errCStr /= nullPtr) $ free errCStr
            free fmtCStr
            freeHaskellFunPtr relS
            freeHaskellFunPtr getS
            freeHaskellFunPtr getN
            freeHaskellFunPtr getE
            freeHaskellFunPtr relSt
        )
        $ \(_, getS, getN, getE, relSt) ->
            allocaBytes arrowArrayStreamSize $ \stPtr -> do
                fillBytes stPtr 0 arrowArrayStreamSize
                stPtr `at` _streamGetSchema $
                    if msNullGetSchema spec then nullFunPtr else getS
                stPtr `at` _streamGetNext $
                    if msNullGetNext spec then nullFunPtr else getN
                stPtr `at` _streamGetLastError $
                    if errCStr == nullPtr then nullFunPtr else getE
                stPtr `at` _streamRelease $ relSt
                action stRelRef sRelRef stPtr
