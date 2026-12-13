{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Contract-oriented Arrange-Act-Assert tests for DataFrame.IO.Arrow.
module Main (main) where

import Control.Concurrent (
    forkFinally,
    killThread,
    newEmptyMVar,
    putMVar,
    takeMVar,
    threadDelay,
 )
import Control.Exception (ErrorCall (..), throwIO, try)
import Control.Monad (forM_, replicateM, when)
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import DataFrame.Core ((=:))
import qualified DataFrame.Core as DF
import DataFrame.IO.Arrow
import DataFrame.IO.Arrow.Internal
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.Data.PackedText as PT
import qualified DataFrame.Internal.DataFrame as DFI
import Fixture
import Foreign (
    FunPtr,
    Int32,
    Ptr,
    allocaBytes,
    castPtr,
    copyBytes,
    fillBytes,
    nullFunPtr,
    nullPtr,
    peekElemOff,
    plusPtr,
 )
import Foreign.C.Types (CInt (..))
import System.Exit (exitFailure)
import System.Mem (performGC)
import Test.HUnit
import Test.QuickCheck

data ForeignSchema

data ForeignArray

-- * Shared Test Data

sampleBatch :: [Int] -> DF.DataFrame
sampleBatch rows =
    DF.fromColumns
        [ "id" =: rows
        , "nullable_int"
            =: [if i `rem` 3 == 0 then Nothing else Just (i - 2500) | i <- rows]
        , "score" =: [fromIntegral i / 4 :: Double | i <- rows]
        , "nullable_score"
            =: [ if i `rem` 5 == 0 then Nothing else Just (fromIntegral i / 4 :: Double)
               | i <- rows
               ]
        , "label" =: [mkLabel i | i <- rows]
        , "missing" =: [Nothing :: Maybe Int | _ <- rows]
        ]
  where
    mkLabel i
        | i `rem` 7 == 0 = Nothing
        | i `rem` 7 == 1 = Just ""
        | otherwise = Just ("λ\0雪🚀_" <> T.pack (show i))

feedBatches :: [DF.DataFrame] -> ArrowFold acc ForeignSchema ForeignArray
feedBatches batches z step = go z batches
  where
    go !acc [] = pure acc
    go !acc (b : bs) = do
        acc' <- withArrowBatch b $ \sPtr aPtr ->
            step acc (castPtr sPtr) (castPtr aPtr)
        go acc' bs

isLeft :: Either a b -> Bool
isLeft (Left _) = True
isLeft (Right _) = False

-- * 1. Single-Batch Import & Export Contracts

singleBatchContracts :: [Test]
singleBatchContracts =
    [ leakFreeTest "fromArrowBatch imports foreign pointer tags without castPtr" $ do
        -- Arrange
        let expected = sampleBatch [0 .. 99]
        -- Act
        actual <- withArrowBatch expected $ \s a ->
            fromArrowBatch (castPtr s :: Ptr ForeignSchema) (castPtr a :: Ptr ForeignArray)
        -- Assert
        assertEqual "round-trip data" expected actual
    , leakFreeTest
        "fromArrowBatch preserves NaN, Infinity, -0.0, Int bounds, and Unicode"
        $ do
            -- Arrange
            let bigStr = T.replicate 2048 "λ🚀"
                df =
                    DF.fromColumns
                        [ "ints" =: ([minBound :: Int, 0, maxBound, -42] :: [Int])
                        , "dbls" =: ([1 / 0, -(1 / 0), -0.0, 1.0e-308] :: [Double])
                        , "txt" =: ([bigStr, "", "\0abc", "雪"] :: [T.Text])
                        ]
                nanDf = DF.fromColumns ["nan" =: ([0 / 0, 1.0, 0 / 0] :: [Double])]
            -- Act
            actual <- withArrowBatch df fromArrowBatch
            nanActual <- withArrowBatch nanDf fromArrowBatch
            -- Assert
            assertEqual "extreme values preserved" df actual
            case DI.toDoubleVector (DFI.unsafeGetColumn "nan" nanActual) of
                Right v -> case VU.toList v of
                    [a, b, c] -> do
                        assertBool "NaN[0]" (isNaN a)
                        assertEqual "1.0[1]" 1.0 b
                        assertBool "NaN[2]" (isNaN c)
                    xs -> assertFailure ("unexpected length: " ++ show (length xs))
                Left err -> assertFailure ("unexpected NaN col: " ++ show err)
    , leakFreeTest
        "fromArrowBatch handles all-empty strings, 0-row, and 0-column frames"
        $ do
            -- Arrange
            let allEmpty =
                    DF.fromColumns
                        [ "s" =: (["", "", ""] :: [T.Text])
                        , "ns" =: ([Just "", Nothing, Just ""] :: [Maybe T.Text])
                        ]
                zeroRows = sampleBatch []
            -- Act
            rtEmpty <- withArrowBatch allEmpty fromArrowBatch
            rtZero <- withArrowBatch zeroRows fromArrowBatch
            rtEmptyDf <- withArrowBatch DF.empty fromArrowBatch
            -- Assert
            assertEqual "all-empty strings" allEmpty rtEmpty
            assertEqual "0-row dimensions" (0, 6) (DFI.dataframeDimensions rtZero)
            assertEqual "0-column empty DataFrame" DF.empty rtEmptyDf
    , leakFreeTest
        "withArrowBatch exports BoxedColumn primitives and PackedText selections"
        $ do
            -- Arrange
            let bm = DI.buildBitmapFromNulls 4 [1, 3]
            seedDf <-
                withArrowBatch
                    (DF.fromColumns ["t" =: (["a", "", "\0b", "雪"] :: [T.Text])])
                    fromArrowBatch
            let packedSel = case DFI.unsafeGetColumn "t" seedDf of
                    DI.PackedText _ p -> DI.PackedText Nothing (PT.packedGather (VU.fromList [3, 1, 2, 0]) p)
                    other -> error ("expected PackedText, got " ++ show other)
                inputDf =
                    DFI.fromColumns
                        [ ("bi", DI.BoxedColumn Nothing (V.fromList [1 :: Int, 2, 3, 4]))
                        , ("bni", DI.BoxedColumn (Just bm) (V.fromList [10 :: Int, 0, 30, 0]))
                        , ("bd", DI.BoxedColumn Nothing (V.fromList [1.5 :: Double, 2.5, 3.5, 4.5]))
                        , ("bnd", DI.BoxedColumn (Just bm) (V.fromList [3.25 :: Double, 0, -7.5, 0]))
                        , ("ps", packedSel)
                        ]
                expected =
                    DF.fromColumns
                        [ "bi" =: ([1, 2, 3, 4] :: [Int])
                        , "bni" =: ([Just 10, Nothing, Just 30, Nothing] :: [Maybe Int])
                        , "bd" =: ([1.5, 2.5, 3.5, 4.5] :: [Double])
                        , "bnd" =: ([Just 3.25, Nothing, Just (-7.5), Nothing] :: [Maybe Double])
                        , "ps" =: (["雪", "", "\0b", "a"] :: [T.Text])
                        ]
            -- Act
            actual <- withArrowBatch inputDf fromArrowBatch
            -- Assert
            assertEqual "canonical round-trip" expected actual
    ]

-- * 2. Ownership, Move Semantics & Concurrency Contracts

lifecycleContracts :: [Test]
lifecycleContracts =
    [ leakFreeTest
        "withArrowBatch releases buffers when consumer leaves them untouched"
        $ do
            -- Arrange
            let df = sampleBatch [0 .. 15]
            -- Act
            n <- withArrowBatch df (\_ a -> readAt a _arrayLength :: IO Int)
            -- Assert (leakFreeTest also asserts 0 leaked C blocks / StablePtrs)
            assertEqual "array length" 16 n
    , leakFreeTest "withArrowBatch releases buffers when consumer throws an exception" $ do
        -- Arrange
        let df = sampleBatch [0 .. 15]
        -- Act
        res <- try @ErrorCall (withArrowBatch df (\_ _ -> throwIO (ErrorCall "boom")))
        -- Assert
        assertBool "exception propagated" (isLeft res)
    , leakFreeTest
        "moving root structs out of withArrowBatch survives scope exit and GC"
        $ do
            -- Arrange
            let expected = sampleBatch [0 .. 63]
            allocaBytes arrowSchemaSize $ \destS ->
                allocaBytes arrowArraySize $ \destA -> do
                    fillBytes destS 0 arrowSchemaSize
                    fillBytes destA 0 arrowArraySize
                    -- Act: move structs out, zero release, exit, run GC.
                    withArrowBatch expected $ \srcS srcA -> do
                        copyBytes destS srcS arrowSchemaSize
                        copyBytes destA srcA arrowArraySize
                        srcS `at` _schemaRelease $ (nullFunPtr :: FunPtr ())
                        srcA `at` _arrayRelease $ (nullFunPtr :: FunPtr ())
                    performGC
                    actual <- fromArrowBatch destS destA
                    -- Assert
                    assertEqual "moved batch data intact" expected actual
    , leakFreeTest
        "Arrow C++ child-move releases parent and moved children without UAF"
        $ do
            -- Arrange
            let df = sampleBatch [0 .. 31]
            allocaBytes (arrowSchemaSize * 6) $ \movedS ->
                allocaBytes (arrowArraySize * 6) $ \movedA -> do
                    -- Act: move 6 children out before parent releases.
                    withArrowBatch df $ \topS topA -> do
                        cSArr <- readAt topS _schemaChildren :: IO (Ptr (Ptr ArrowSchema))
                        cAArr <- readAt topA _arrayChildren :: IO (Ptr (Ptr ArrowArray))
                        forM_ [0 .. 5] $ \i -> do
                            cs <- peekElemOff cSArr i
                            ca <- peekElemOff cAArr i
                            copyBytes (movedS `plusPtr` (i * arrowSchemaSize)) cs arrowSchemaSize
                            copyBytes (movedA `plusPtr` (i * arrowArraySize)) ca arrowArraySize
                            cs `at` _schemaRelease $ (nullFunPtr :: FunPtr ())
                            ca `at` _arrayRelease $ (nullFunPtr :: FunPtr ())
                    performGC
                    -- Assert: each moved child stays live and releases.
                    forM_ [0 .. 5] $ \i -> do
                        let ms = movedS `plusPtr` (i * arrowSchemaSize) :: Ptr ArrowSchema
                            ma = movedA `plusPtr` (i * arrowArraySize) :: Ptr ArrowArray
                        rs <- readAt ms _schemaRelease
                        ra <- readAt ma _arrayRelease
                        assertBool "moved child schema live" (rs /= nullFunPtr)
                        assertBool "moved child array live" (ra /= nullFunPtr)
                        callRelSchema rs ms
                        callRelArray ra ma
    , leakFreeTest "dataframeToArrow and columnToArrow round-trip and release cleanly" $ do
        -- Arrange
        let expected = sampleBatch [10 .. 45]
            col = DI.UnboxedColumn Nothing (VU.fromList [1 :: Int, 2, 3])
        -- Act
        (sPtr, aPtr) <- dataframeToArrow expected
        actual <- arrowToDataframe sPtr aPtr
        (cs, ca) <- columnToArrow "i" col
        releaseArrayImpl ca
        releaseSchemaImpl cs
        -- Assert
        assertEqual "legacy heap round-trip" expected actual
    , leakFreeTest "release callbacks are idempotent on double-call and safe on NULL" $ do
        -- Arrange
        let df = sampleBatch [0 .. 7]
        -- Act & Assert: NULL and double-release must not crash or double-free.
        releaseSchemaImpl nullPtr
        releaseArrayImpl nullPtr
        releaseStreamImpl nullPtr
        withArrowBatch df $ \s a -> do
            releaseArrayImpl a
            releaseArrayImpl a
            releaseSchemaImpl s
            releaseSchemaImpl s
        withArrowStream [df] $ \st -> do
            releaseStreamImpl st
            releaseStreamImpl st
    , leakFreeTest "partial export failure on a later column leaks zero C allocations" $ do
        -- Arrange: 3 valid columns followed by an unsupported tuple column.
        let badCol = DI.BoxedColumn Nothing (V.fromList [(1 :: Int, 2 :: Int)])
            badDf =
                DFI.fromColumns
                    [ ("c1", DI.UnboxedColumn Nothing (VU.fromList [1 :: Int, 2]))
                    , ("c2", DI.UnboxedColumn Nothing (VU.fromList [3.0 :: Double, 4.0]))
                    , ("c3", DI.BoxedColumn Nothing (V.fromList ["a" :: T.Text, "b"]))
                    , ("bad_tuple", badCol)
                    ]
        -- Act
        rBatch <- try @ArrowException (withArrowBatch badDf (\_ _ -> pure ()))
        rHeap <- try @ArrowException (dataframeToArrow badDf)
        rCol <- try @ArrowException (columnToArrow "bad_tuple" badCol)
        -- Assert
        assertEqual
            "withArrowBatch error"
            (Left (UnsupportedArrowColumn "bad_tuple"))
            rBatch
        assertEqual
            "dataframeToArrow error"
            (Left (UnsupportedArrowColumn "bad_tuple"))
            rHeap
        assertEqual
            "columnToArrow error"
            (Left (UnsupportedArrowColumn "bad_tuple"))
            rCol
    , leakFreeTest
        "concurrent async cancellation (killThread) leaks zero C allocations"
        $ do
            -- Arrange
            let batches = [sampleBatch [0 .. 31], sampleBatch [32 .. 63], sampleBatch [64 .. 95]]
                worker = do
                    _ <- withArrowStream batches fromArrowStream
                    _ <- fromArrowFold (feedBatches batches)
                    worker
            -- Act: kill 8 workers mid-flight across 5 rounds and await exit.
            forM_ [1 .. 5 :: Int] $ \_ -> do
                workers <- replicateM 8 $ do
                    done <- newEmptyMVar
                    tid <- forkFinally worker (\_ -> putMVar done ())
                    pure (tid, done)
                threadDelay 5000
                mapM_ (killThread . fst) workers
                mapM_ (takeMVar . snd) workers
    ]

-- * 3. Untrusted / Malformed C Input Contracts

malformedInputContracts :: [Test]
malformedInputContracts =
    [ leakFreeTest
        "rejects NULL ArrowSchema, ArrowArray, and ArrowArrayStream pointers"
        $ do
            -- Act
            rSchema <-
                try @ArrowException (fromArrowBatch (nullPtr :: Ptr ()) (nullPtr :: Ptr ()))
            rStream <- try @ArrowException (fromArrowStream (nullPtr :: Ptr ()))
            -- Assert
            assertBool "NULL schema rejected" (isLeft rSchema)
            assertBool "NULL stream rejected" (isLeft rStream)
    , leakFreeTest "rejects already-released structs (release == NULL)" $ do
        -- Arrange: zero-initialized structs have release == NULL.
        allocaBytes arrowSchemaSize $ \s ->
            allocaBytes arrowArraySize $ \a ->
                allocaBytes arrowArrayStreamSize $ \st -> do
                    fillBytes s 0 arrowSchemaSize
                    fillBytes a 0 arrowArraySize
                    fillBytes st 0 arrowArrayStreamSize
                    -- Act
                    rBatch <- try @ArrowException (fromArrowBatch s a)
                    rStream <- try @ArrowException (fromArrowStream st)
                    -- Assert
                    assertBool "dead batch rejected" (isLeft rBatch)
                    assertBool "dead stream rejected" (isLeft rStream)
    , leakFreeTest "decodes NULL column name as empty Text" $ do
        -- Arrange
        let spec = mockBatch 2 [ColInt64 "" [7, 8] Nothing]
        withMockBatch spec $ \rc s a -> do
            cSArr <- readAt s _schemaChildren :: IO (Ptr (Ptr ArrowSchema))
            cs0 <- peekElemOff cSArr 0
            cs0 `at` _schemaName $ (nullPtr :: Ptr ())
            -- Act
            df <- fromArrowBatch s a
            -- Assert
            assertReleasedOnce rc
            assertEqual
                "empty Text column name"
                (DF.fromColumns ["" =: ([7, 8] :: [Int])])
                df
    ]
        ++ [ leakFreeTest
                ("rejects malformed C batch: " ++ label)
                (expectArrowError label spec)
           | (label, spec) <- malformedBatchTable
           ]
  where
    okCol = ColInt64 "ok" [10, 20, 30, 40] Nothing
    malformedBatchTable =
        [ ("null root format", (mockBatch 2 [okCol]){mbRootFormat = Nothing})
        , ("non-struct root format", (mockBatch 2 [okCol]){mbRootFormat = Just "l"})
        , ("dictionary root", (mockBatch 2 [okCol]){mbRootDict = True})
        , ("null schema.children", (mockBatch 2 [okCol]){mbNullSchemaChilds = True})
        , ("null array.children", (mockBatch 2 [okCol]){mbNullChilds = True})
        , ("null child pointer", (mockBatch 2 [okCol]){mbNullChildEntry = True})
        , ("negative batch length", (mockBatch 2 [okCol]){mbLength = -1})
        , ("negative parent offset", (mockBatch 2 [okCol]){mbParentOff = -1})
        , ("array.n_children too small", (mockBatch 2 [okCol]){mbArrayNCols = Just 0})
        , ("null child format", mockBatch 2 [(malformedCol "c" "l"){cmFormat = Nothing}])
        , ("dictionary child", mockBatch 2 [(malformedCol "c" "i"){cmHasDict = True}])
        ,
            ( "unsupported bool format on col 2"
            , mockBatch 2 [okCol, malformedCol "flag" "b"]
            )
        , ("negative child length", mockBatch 2 [(malformedCol "c" "l"){cmLength = -1}])
        , ("negative child offset", mockBatch 2 [(malformedCol "c" "l"){cmOffset = -2}])
        ,
            ( "child shorter than parent slice"
            , mockBatch 4 [(malformedCol "c" "l"){cmLength = 3}]
            )
        ,
            ( "null buffers on non-empty col"
            , mockBatch 2 [(malformedCol "c" "l"){cmNullBufs = True}]
            )
        ,
            ( "n_buffers < 2 on primitive"
            , mockBatch 2 [(malformedCol "c" "l"){cmNBuffers = 1}]
            )
        , ("n_buffers < 3 on Utf8", mockBatch 2 [(malformedCol "c" "u"){cmNBuffers = 2}])
        ,
            ( "null primitive data buffer"
            , mockBatch 2 [(malformedCol "c" "l"){cmNullData = True}]
            )
        ,
            ( "negative Utf8 start offset"
            , mockBatch
                2
                [(malformedCol "c" "u"){cmNBuffers = 3, cmBadOffs32 = Just [-1, 2, 4]}]
            )
        ,
            ( "non-monotonic Utf8 offsets"
            , mockBatch
                3
                [(malformedCol "c" "u"){cmNBuffers = 3, cmBadOffs32 = Just [0, 5, 3, 6]}]
            )
        ,
            ( "non-monotonic LargeUtf8 offsets"
            , mockBatch
                3
                [(malformedCol "c" "U"){cmNBuffers = 3, cmBadOffs64 = Just [0, 5, 2, 7]}]
            )
        ,
            ( "null Utf8 char buffer with non-zero bytes"
            , mockBatch
                2
                [ (malformedCol "c" "u")
                    { cmNBuffers = 3
                    , cmBadOffs32 = Just [0, 2, 5]
                    , cmNullData = True
                    }
                ]
            )
        ]

-- * 4. Slicing & Unknown null_count Contracts

slicingContracts :: [Test]
slicingContracts =
    [ leakFreeTest
        "applies parent + child offset across bit offsets 0..15 and null_count = -1"
        $ do
            -- Arrange
            let total = 33
                validFlags = [i `rem` 3 /= 0 && i `rem` 7 /= 2 | i <- [0 .. total - 1]]
                allValid = replicate total True
                i32s = [fromIntegral (i * 17 - 100) :: Int32 | i <- [0 .. total - 1]]
                f32s = [fromIntegral i / 4 :: Float | i <- [0 .. total - 1]]
                strs =
                    [ if validFlags !! i
                        then (if i `rem` 4 == 0 then "" else "s" ++ show i)
                        else "GARBAGE"
                    | i <- [0 .. total - 1]
                    ]
            -- Act & Assert across (nullMode, offset 0..15, length 0..17).
            forM_ [ExactNullCount, UnknownNullCount] $ \nullMode ->
                forM_ [0 .. 15] $ \off ->
                    forM_ [0 .. 17] $ \len -> do
                        let topOff = fromIntegral (off `div` 2)
                            childOff = fromIntegral (off - fromIntegral topOff)
                            spec =
                                (mockBatch len [])
                                    { mbParentOff = topOff
                                    , mbChildOff = childOff
                                    , mbNullMode = nullMode
                                    , mbCols =
                                        [ ColInt32 "i32" i32s (Just validFlags)
                                        , ColFloat "f32" f32s (Just allValid)
                                        , ColUtf8 "u8" strs (Just validFlags)
                                        , ColLUtf8 "lu8" strs Nothing
                                        ]
                                    }
                            idxs = [off .. off + len - 1]
                            hasNull = any (\i -> not (validFlags !! i)) idxs
                            expected =
                                DF.fromColumns
                                    [ if hasNull
                                        then
                                            "i32"
                                                =: [ if validFlags !! i then Just (fromIntegral (i32s !! i) :: Int) else Nothing
                                                   | i <- idxs
                                                   ]
                                        else "i32" =: [fromIntegral (i32s !! i) :: Int | i <- idxs]
                                    , "f32" =: [realToFrac (f32s !! i) :: Double | i <- idxs]
                                    , if hasNull
                                        then
                                            "u8"
                                                =: [if validFlags !! i then Just (T.pack (strs !! i)) else Nothing | i <- idxs]
                                        else "u8" =: [T.pack (strs !! i) | i <- idxs]
                                    , "lu8" =: [T.pack (strs !! i) | i <- idxs]
                                    ]
                        withMockBatch spec $ \rc s a -> do
                            df <- fromArrowBatch s a
                            assertReleasedOnce rc
                            assertEqual ("off=" ++ show off ++ " len=" ++ show len) expected df
    ]

-- * 5. ArrowFold & ArrowArrayStream Contracts

streamAndFoldContracts :: [Test]
streamAndFoldContracts =
    [ leakFreeTest "fromArrowFold collects unaligned batches into one DataFrame" $ do
        -- Arrange
        let batches =
                map
                    sampleBatch
                    [[], [0 .. 2], [3 .. 10], [11 .. 15], [16 .. 31], [32], [33 .. 39]]
        -- Act
        actual <- fromArrowFold (feedBatches batches)
        -- Assert
        assertEqual "merged batches" (sampleBatch [0 .. 39]) actual
    , leakFreeTest
        "fromArrowFold returns empty DataFrame when producer yields 0 batches"
        $ do
            -- Act
            actual <- fromArrowFold (feedBatches [])
            -- Assert
            assertEqual "empty DataFrame" DF.empty actual
    , leakFreeTest "forArrowBatches and foldArrowBatches visit every batch in order" $ do
        -- Arrange
        let batches = map sampleBatch [[0 .. 9], [10 .. 24], [25 .. 39]]
        seen <- newIORef (0 :: Int)
        -- Act
        forArrowBatches
            (feedBatches batches)
            (\b -> modifyIORef' seen (+ fst (DFI.dataframeDimensions b)))
        folded <-
            foldArrowBatches
                (feedBatches batches)
                (0 :: Int)
                (\n b -> pure (n + fst (DFI.dataframeDimensions b)))
        -- Assert
        readIORef seen >>= assertEqual "forArrowBatches row total" 40
        assertEqual "foldArrowBatches row total" 40 folded
    , leakFreeTest
        "fromArrowStream collects multi-batch streams and preserves 0-row schema"
        $ do
            -- Arrange
            let batches =
                    [ sampleBatch [0 .. 6]
                    , sampleBatch [7 .. 22]
                    , sampleBatch []
                    , sampleBatch [23 .. 35]
                    ]
                expected = sampleBatch [0 .. 35]
            -- Act
            actual <- withArrowStream batches fromArrowStream
            zeroPreserved <- withArrowStream [sampleBatch []] fromArrowStream
            emptyList <- withArrowStream [] fromArrowStream
            -- Assert
            assertEqual "multi-batch stream" expected actual
            assertEqual
                "0-row schema columns"
                (DF.columnNames expected)
                (DF.columnNames zeroPreserved)
            assertEqual "0-row schema dims" (0, 6) (DFI.dataframeDimensions zeroPreserved)
            assertEqual "empty batch list" DF.empty emptyList
    , leakFreeTest "forArrowStream releases stream and schema on early callback abort" $ do
        -- Arrange
        let batches = [sampleBatch [0 .. 9], sampleBatch [10 .. 19]]
        -- Act
        res <- try @ErrorCall $
            withArrowStream batches $ \st ->
                forArrowStream st (\_ -> throwIO (ErrorCall "stop early"))
        -- Assert (leakFreeTest also verifies 0 leaked native resources)
        assertBool "abort exception propagated" (isLeft res)
    , leakFreeTest "fromArrowStream surfaces C error messages and releases stream" $ do
        -- Arrange
        let cases =
                [
                    ( "null get_schema"
                    , defaultStreamSpec{msNullGetSchema = True}
                    , ArrowStreamError 22 "NULL ArrowArrayStream.get_schema callback"
                    , False
                    )
                ,
                    ( "null get_next"
                    , defaultStreamSpec{msNullGetNext = True}
                    , ArrowStreamError 22 "NULL ArrowArrayStream.get_next callback"
                    , False
                    )
                ,
                    ( "get_schema EIO without get_last_error"
                    , defaultStreamSpec{msSchemaErrno = CInt 5}
                    , ArrowStreamError 5 "unknown Arrow stream error"
                    , False
                    )
                ,
                    ( "get_next EIO with get_last_error"
                    , defaultStreamSpec{msNextErrno = CInt 5, msErrorMessage = Just "disk I/O failed"}
                    , ArrowStreamError 5 "disk I/O failed"
                    , True
                    )
                ]
        -- Act & Assert
        forM_ cases $ \(label, spec, expectedErr, expectSchemaRel) ->
            withMockStream spec $ \stRel sRel stPtr -> do
                res <- try @ArrowException (fromArrowStream stPtr)
                assertEqual label (Left expectedErr) res
                readIORef stRel >>= assertEqual (label ++ ": stream released") 1
                when expectSchemaRel $
                    readIORef sRel >>= assertEqual (label ++ ": schema released") 1
    ]

-- * 6. Optional-Column & Parallel Batch Concatenation Contracts

concatContracts :: [Test]
concatContracts =
    [ leakFreeTest "concatBatches promotes non-null + optional columns to Maybe" $ do
        -- Arrange
        let nonNull =
                DF.fromColumns
                    [ "i" =: ([1, 2] :: [Int])
                    , "d" =: ([1.5, 2.5] :: [Double])
                    , "s" =: (["a", "bb"] :: [T.Text])
                    ]
            nullable =
                DF.fromColumns
                    [ "i" =: ([Nothing, Just 4] :: [Maybe Int])
                    , "d" =: ([Nothing, Just 4.5] :: [Maybe Double])
                    , "s" =: ([Nothing, Just "d"] :: [Maybe T.Text])
                    ]
            expected = foldr (<>) DF.empty [nonNull, nullable]
        -- Act & Assert
        assertEqual "concatBatches" expected (concatBatches [nonNull, nullable])
        assertEqual "mconcat" expected (mconcat [nonNull, nullable])
    , leakFreeTest
        "concatBatches preserves optionality for all-Just and 0-row Maybe batches"
        $ do
            -- Arrange
            let nonNull = DF.fromColumns ["i" =: ([1, 2] :: [Int]), "s" =: (["a", "b"] :: [T.Text])]
                allJust =
                    DF.fromColumns
                        [ "i" =: ([Just 3, Just 4] :: [Maybe Int])
                        , "s" =: ([Just "c", Just ""] :: [Maybe T.Text])
                        ]
                zeroOpt = DF.fromColumns ["i" =: ([] :: [Maybe Int]), "s" =: ([] :: [Maybe T.Text])]
                zeroNonNull = DF.fromColumns ["i" =: ([] :: [Int]), "s" =: ([] :: [T.Text])]
                cases =
                    [ ("nonNull + allJust", [nonNull, allJust])
                    , ("allJust + nonNull", [allJust, nonNull])
                    , ("0-row optional + nonNull", [zeroOpt, nonNull])
                    , ("nonNull + 0-row optional", [nonNull, zeroOpt])
                    , ("0-row optional + 0-row nonNull", [zeroOpt, zeroNonNull])
                    , ("interleaved with empty", [DF.empty, zeroOpt, nonNull, allJust])
                    ]
            -- Act & Assert
            forM_ cases $ \(label, dfs) -> do
                let ref = foldr (<>) DF.empty dfs
                assertEqual (label ++ " (concatBatches)") ref (concatBatches dfs)
                assertEqual (label ++ " (mconcat)") ref (mconcat dfs)
    , leakFreeTest "concatBatches merges PackedText and BoxedColumn Text seamlessly" $ do
        -- Arrange
        let boxedNonNull = DF.fromColumns ["s" =: (["a", "bb"] :: [T.Text])]
            boxedOpt = DF.fromColumns ["s" =: ([Just "cc", Nothing] :: [Maybe T.Text])]
        packedNonNull <- withArrowBatch boxedNonNull fromArrowBatch
        packedOpt <- withArrowBatch boxedOpt fromArrowBatch
        -- Act & Assert
        forM_
            [ ("PackedText Nothing + BoxedColumn Just", [packedNonNull, boxedOpt])
            , ("BoxedColumn Nothing + PackedText Just", [boxedNonNull, packedOpt])
            , ("PackedText Just + PackedText Nothing", [packedOpt, packedNonNull])
            ]
            $ \(label, dfs) -> do
                let ref = foldr (<>) DF.empty dfs
                assertEqual (label ++ " (concatBatches)") ref (concatBatches dfs)
                assertEqual (label ++ " (mconcat)") ref (mconcat dfs)
    , leakFreeTest
        "concatBatches falls back to Either / padded columns on schema mismatch"
        $ do
            -- Arrange
            let dfInt = DF.fromColumns ["x" =: ([1, 2] :: [Int])]
                dfText = DF.fromColumns ["x" =: (["a", "b"] :: [T.Text])]
                dfOther = DF.fromColumns ["y" =: ([3.0, 4.0] :: [Double])]
            -- Act & Assert
            assertEqual "different types" (dfInt <> dfText) (concatBatches [dfInt, dfText])
            assertEqual
                "disjoint columns"
                (dfInt <> dfOther)
                (concatBatches [dfInt, dfOther])
    , leakFreeTest
        "concatBatches merges >200k rows in parallel across seams"
        $ do
            -- Arrange
            let mkChunk start len =
                    DF.fromColumns
                        [ ("i", DI.UnboxedColumn Nothing (VU.generate len (+ start) :: VU.Vector Int))
                        ,
                            ( "d"
                            , DI.UnboxedColumn
                                Nothing
                                (VU.generate len (\k -> fromIntegral (start + k) * 0.5) :: VU.Vector Double)
                            )
                        , "s"
                            =: [ if (start + k) `rem` 11 == 0
                                    then Nothing
                                    else Just ("row_" <> T.pack (show ((start + k) `rem` 97)))
                               | k <- [0 .. len - 1]
                               ]
                        ]
                sizes = [50000, 60003, 45005, 55001, 40007]
                starts = init (scanl (+) 0 sizes)
                total = sum sizes
                chunks = zipWith mkChunk starts sizes
            -- Act
            let merged = concatBatches chunks
            -- Assert
            assertEqual "dimensions" (total, 3) (DFI.dataframeDimensions merged)
            assertEqual "head" (mkChunk 0 25) (sliceRows 0 25 merged)
            assertEqual
                "tail"
                (mkChunk (total - 25) 25)
                (sliceRows (total - 25) 25 merged)
            forM_ (drop 1 starts) $ \seam ->
                assertEqual
                    ("seam " ++ show seam)
                    (mkChunk (seam - 10) 20)
                    (sliceRows (seam - 10) 20 merged)
    ]
  where
    sliceRows :: Int -> Int -> DF.DataFrame -> DF.DataFrame
    sliceRows off len df =
        DFI.fromColumns
            [ ("i", sliceCol off len (DFI.unsafeGetColumn "i" df))
            , ("d", sliceCol off len (DFI.unsafeGetColumn "d" df))
            , ("s", sliceCol off len (DFI.unsafeGetColumn "s" df))
            ]
    sliceCol :: Int -> Int -> DI.Column -> DI.Column
    sliceCol off len c = case DI.materializePacked c of
        DI.UnboxedColumn mbm v -> DI.UnboxedColumn (fixBm off len mbm) (VU.slice off len v)
        DI.BoxedColumn mbm v -> DI.BoxedColumn (fixBm off len mbm) (V.slice off len v)
        other -> other
    fixBm :: Int -> Int -> Maybe DI.Bitmap -> Maybe DI.Bitmap
    fixBm _ _ Nothing = Nothing
    fixBm off len (Just bm) =
        let s = DI.bitmapSlice off len bm
         in if DI.bitmapHasNulls len s then Just s else Nothing

-- * 7. QuickCheck Properties

propBatchConcatEquivalence :: Property
propBatchConcatEquivalence =
    forAll (chooseInt (0, 10)) $ \nBatches ->
        forAll (vectorOf nBatches (chooseInt (0, 25))) $ \sizes ->
            ioProperty $ assertZeroLeaks "propBatchConcat" $ do
                let starts = init (scanl (+) 0 sizes)
                    total = sum sizes
                    batches = zipWith (\s n -> sampleBatch [s .. s + n - 1]) starts sizes
                    expected = if total == 0 then DF.empty else sampleBatch [0 .. total - 1]
                    streamExpected
                        | null batches = DF.empty
                        | total == 0 = sampleBatch []
                        | otherwise = expected
                viaFold <- fromArrowFold (feedBatches batches)
                viaStream <- withArrowStream batches fromArrowStream
                pure $
                    ((null batches || total == 0) || (viaFold == expected))
                        && (viaStream == streamExpected)
                        && ((total == 0) || (concatBatches batches == expected))
                        && ((total == 0) || (mconcat batches == expected))

propMixedNullabilityEquivalence :: Property
propMixedNullabilityEquivalence =
    forAll (chooseInt (1, 8)) $ \nBatches ->
        forAll (vectorOf nBatches (chooseInt (0, 17))) $ \sizes ->
            forAll (vectorOf nBatches arbitrary) $ \nullableFlags ->
                ioProperty $ assertZeroLeaks "propMixedNull" $ do
                    let mkB len isNull =
                            if isNull
                                then
                                    DF.fromColumns
                                        [ "k" =: [if even i then Nothing else Just (i :: Int) | i <- [0 .. len - 1]]
                                        , "v"
                                            =: [ if i `rem` 3 == 0 then Nothing else Just ("v" <> T.pack (show i))
                                               | i <- [0 .. len - 1]
                                               ]
                                        ]
                                else
                                    DF.fromColumns
                                        [ "k" =: ([0 .. len - 1] :: [Int])
                                        , "v" =: ["v" <> T.pack (show i) | i <- [0 .. len - 1]]
                                        ]
                        batches = zipWith mkB sizes nullableFlags
                        ref = foldr (<>) DF.empty batches
                    viaFold <- fromArrowFold (feedBatches batches)
                    viaStream <- withArrowStream batches fromArrowStream
                    pure $
                        (viaFold == ref)
                            && (viaStream == ref)
                            && (concatBatches batches == ref)
                            && (mconcat batches == ref)

main :: IO ()
main = do
    let allTests =
            TestList $
                singleBatchContracts
                    ++ lifecycleContracts
                    ++ malformedInputContracts
                    ++ slicingContracts
                    ++ streamAndFoldContracts
                    ++ concatContracts
    counts <- runTestTT allTests
    when (errors counts > 0 || failures counts > 0) exitFailure
    r1 <- quickCheckWithResult stdArgs{maxSuccess = 150} propBatchConcatEquivalence
    case r1 of
        Success{} -> pure ()
        _ -> exitFailure
    r2 <-
        quickCheckWithResult stdArgs{maxSuccess = 150} propMixedNullabilityEquivalence
    case r2 of
        Success{} -> pure ()
        _ -> exitFailure
