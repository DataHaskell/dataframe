{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Tests for the writer-buffer logic in "DataFrame.IO.Utils.RandomAccess".
module Main where

import Control.Exception (SomeException, catch, evaluate, try)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Unsafe as BSU
import Data.List (sortOn)
import qualified System.Exit as Exit
import System.FilePath ((</>))
import System.IO.Temp (withSystemTempDirectory)
import Test.HUnit

import Control.Monad (unless)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.ST (stToIO)
import Data.Foldable (toList)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Int (Int32, Int64)
import Data.Maybe (fromJust, listToMaybe)
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Time.Calendar (fromGregorian)
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.IO.Parquet (
    ParquetReadOptions (..),
    defaultParquetReadOptions,
    readMetadataFromPath,
    readParquet,
    readParquetFiles,
    readParquetWithOpts,
    _readParquetWithOpts,
 )
import DataFrame.IO.Parquet.Metadata (leafOf)
import DataFrame.IO.Parquet.Reader (readParquetFile)
import DataFrame.IO.Parquet.Reader.Buffer (emptyColumnForLayout)
import DataFrame.IO.Parquet.Reader.FFI (parsePageHeader)
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Pruning (rowGroupMayMatch)
import qualified DataFrame.IO.Parquet.Reader.Types as Reader
import DataFrame.IO.Parquet.Thrift (unField)
import qualified DataFrame.IO.Parquet.Thrift as Thrift
import DataFrame.IO.Parquet.Time (dayToJulianDay, julianDayToDay)
import DataFrame.IO.Parquet.Writer (
    ParquetWriteOptions (..),
    defaultParquetWriteOptions,
    writeParquet,
    writeParquetWithOptions,
 )
import DataFrame.IO.Utils.RandomAccess
import DataFrame.Internal.Column (Column (..), columnTypeString, fromList)
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (getColumns)
import DataFrame.Internal.Expression.Operators (col, lit, (.==.), (.||.))
import DataFrame.Operations.Subset (range, select)
import qualified DataFrame.Typed.IO.Parquet as Typed
import qualified DataFrame.Typed.Operations as DT
import Foreign.Ptr (castPtr)
import Pinch (Enumeration (..), putField)
import qualified Pinch
import System.Directory (listDirectory)

directWrites :: Test
directWrites = TestCase $ do
    buffer <- stToIO (mallocBuffer 1)
    stToIO (writeWord8 buffer 0xaa)
    stToIO (writeWord32LE buffer 0x78563412)
    stToIO (writeWord64LE buffer 0x0807060504030201)
    stToIO (writeFloatLE buffer 1)
    stToIO (writeDoubleLE buffer 1)
    writeByteString buffer (BS.pack [0xfe, 0xff])
    residency <- stToIO (bufferResidency buffer)
    bytes <- bufferToByteString buffer
    assertEqual "direct write residency" 27 residency
    assertEqual
        "direct write bytes"
        ( BS.pack
            [ 0xaa
            , 0x12
            , 0x34
            , 0x56
            , 0x78
            , 0x01
            , 0x02
            , 0x03
            , 0x04
            , 0x05
            , 0x06
            , 0x07
            , 0x08
            , 0x00
            , 0x00
            , 0x80
            , 0x3f
            , 0x00
            , 0x00
            , 0x00
            , 0x00
            , 0x00
            , 0x00
            , 0xf0
            , 0x3f
            , 0xfe
            , 0xff
            ]
        )
        bytes

directBufferFlush :: Test
directBufferFlush = TestCase $ do
    source <- stToIO (mallocBuffer 0)
    destination <- stToIO (mallocBuffer 0)
    writeByteString destination (BS.pack [1, 2])
    writeByteString source (BS.pack [3, 4, 5])
    stToIO (flushBufferToBuffer source destination)
    sourceResidency <- stToIO (bufferResidency source)
    destinationBytes <- bufferToByteString destination
    assertEqual "source cleared" 0 sourceResidency
    assertEqual "destination appended" (BS.pack [1, 2, 3, 4, 5]) destinationBytes
    stToIO (flushBufferToBuffer destination destination)
    selfFlushedBytes <- bufferToByteString destination
    assertEqual "self flush is a no-op" destinationBytes selfFlushedBytes
    stToIO (resetPosition destination)
    destinationResidency <- stToIO (bufferResidency destination)
    assertEqual "reset position" 0 destinationResidency

directFileFlush :: Test
directFileFlush = TestCase $
    withSystemTempDirectory "dfpq-buffer" $ \dir -> do
        let outPath = dir </> "out.bin"
            payload = BS.pack (take 300000 (cycle [0 .. 255]))
        buffer <- stToIO (mallocBuffer 1)
        writeByteString buffer payload
        withWritableBinaryFile outPath $ \output ->
            flushBufferToFile output buffer
        residency <- stToIO (bufferResidency buffer)
        contents <- BS.readFile outPath
        assertEqual "source cleared after file flush" 0 residency
        assertEqual "large payload round-trips" payload contents

writerRoundTrip :: String -> FilePath -> Test
writerRoundTrip label path = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        df <- readParquet path
        let out = dir </> "out.parquet"
        writeParquet out df
        df' <- readParquet out
        assertEqual label df df'

writerRoundTripTiny :: String -> FilePath -> Test
writerRoundTripTiny label path = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        df <- readParquet path
        let out = dir </> "out.parquet"
        writeParquetWithOptions tinyWriteOpts out df
        df' <- readParquet out
        assertEqual label df df'

-- Row groups of 512 rows give the parallel reader several tasks per column.
parallelMatchesSequential :: String -> FilePath -> Test
parallelMatchesSequential label path = TestCase $
    withSystemTempDirectory "dfpq-parallel" $ \dir -> do
        df <- readParquet path
        let out = dir </> "out.parquet"
        writeParquetWithOptions tinyWriteOpts out df
        sequential <-
            readParquetWithOpts defaultParquetReadOptions{parallel = False} out
        parallelRead <-
            readParquetWithOpts defaultParquetReadOptions{parallel = True} out
        assertEqual (label ++ ": sequential") df sequential
        assertEqual (label ++ ": parallel") df parallelRead

writerRoundTripLargeText :: Test
writerRoundTripLargeText = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        let payload = T.replicate 4096 "abcdefgh"
            df = fromColumns [("text", fromList [payload, "short"])]
            firstOut = dir </> "large-text-1.parquet"
            secondOut = dir </> "large-text-2.parquet"
        writeParquetWithOptions tinyWriteOpts firstOut df
        firstRoundTrip <- readParquet firstOut
        writeParquetWithOptions tinyWriteOpts secondOut firstRoundTrip
        secondRoundTrip <- readParquet secondOut
        assertEqual "large text first round-trip" df firstRoundTrip
        assertEqual "large text second round-trip" df secondRoundTrip

-- | Sharded writes split the frame and reading them back matches.
writerRoundTripSharded :: String -> FilePath -> Int -> Int -> Test
writerRoundTripSharded label path rowsPerFile expectedShards = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        df <- readParquet path
        let pattern_ = dir </> "shards" </> "part-*.parquet"
        writeParquetWithOptions
            defaultParquetWriteOptions{maxRowsPerFile = Just rowsPerFile}
            pattern_
            df
        shards <- listDirectory (dir </> "shards")
        assertEqual (label <> ": shard count") expectedShards (Prelude.length shards)
        assertEqual
            (label <> ": shard names")
            ["part-" <> pad i <> ".parquet" | i <- [0 .. expectedShards - 1]]
            (sortOn id shards)
        df' <- readParquetFiles pattern_
        assertEqual (label <> ": shards round-trip") df df'
  where
    pad i = let s = show i in replicate (5 - Prelude.length s) '0' <> s

-- | A path without a @*@ placeholder is rejected when sharding is requested.
shardedWriteRequiresPattern :: Test
shardedWriteRequiresPattern = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        df <- readParquet "tests/data/mtcars.parquet"
        threw <-
            ( False
                <$ writeParquetWithOptions
                    defaultParquetWriteOptions{maxRowsPerFile = Just 4}
                    (dir </> "out.parquet")
                    df
            )
                `catch` (\e -> True <$ evaluate (Prelude.length (show (e :: SomeException))))
        unless threw (assertFailure "expected an error for a path without '*'")

-- | Int, Int64 and Integer columns round-trip with their Haskell type.
writerRoundTripNativeIntTypes :: Test
writerRoundTripNativeIntTypes = TestCase $
    withSystemTempDirectory "dfpq-writer" $ \dir -> do
        let df =
                fromColumns
                    [ ("int", fromList [1 :: Int, 2, 3])
                    , ("int64", fromList [1 :: Int64, 2, 3])
                    , ("int32", fromList [1 :: Int32, 2, 3])
                    , ("integer", fromList [1 :: Integer, 2, 3])
                    , ("nullableInt", fromList [Just (1 :: Int), Nothing, Just 3])
                    , ("nullableInt64", fromList [Just (1 :: Int64), Nothing, Just 3])
                    ]
            out = dir </> "int-types.parquet"
        writeParquet out df
        df' <- readParquet out
        assertEqual
            "native int types: column types"
            (columnTypes df)
            (columnTypes df')
        assertEqual "native int types: frame" df df'

columnTypes :: DataFrame -> [(String, String)]
columnTypes df =
    [ (T.unpack name, columnTypeString (fromJust (getColumn name df)))
    | name <- columnNames df
    ]

tinyWriteOpts :: ParquetWriteOptions
tinyWriteOpts =
    defaultParquetWriteOptions
        { pageSize = 64
        , rowGroupSize = 512
        , batchRows = 4
        , subBatchRows = 3
        }

dottedColumnNames :: Test
dottedColumnNames = TestCase $
    withSystemTempDirectory "dfpq-dotted" $ \dir -> do
        let df =
                fromColumns
                    [ ("sepal.length", fromList [5.1, 4.9, 4.7 :: Double])
                    , ("length", fromList [1, 2, 3 :: Int])
                    , ("variety", fromList ["a", "b", "c" :: T.Text])
                    ]
            out = dir </> "dotted.parquet"
        writeParquet out df
        whole <- readParquet out
        assertEqual "names survive the round trip" (columnNames df) (columnNames whole)
        projected <-
            readParquetWithOpts
                defaultParquetReadOptions{selectedColumns = Just ["sepal.length", "variety"]}
                out
        assertEqual
            "projection keeps the dotted column"
            ["sepal.length", "variety"]
            (columnNames projected)
        assertEqual
            "projected rows match"
            (select ["sepal.length", "variety"] df)
            projected
        leaf <-
            readParquetWithOpts
                defaultParquetReadOptions{selectedColumns = Just ["length"]}
                out
        assertEqual "a full name wins over a leaf alias" ["length"] (columnNames leaf)
        typed <-
            Typed.readParquet @'[ '("sepal.length", Double), '("variety", T.Text)] out
        assertEqual "the typed reader projects a dotted schema" 3 (DT.nRows typed)

modularReaderProjection :: Test
modularReaderProjection = TestCase $ withSystemTempDirectory "dfpq-projection" $ \dir -> do
    let out = dir </> "projection.parquet"
        df =
            fromColumns
                [ ("left.unique", fromList [1 :: Int32])
                , ("left.shared", fromList [2 :: Int32])
                , ("right.shared", fromList [3 :: Int32])
                , ("right.exact", fromList [4 :: Int32])
                , ("exact", fromList [5 :: Int32])
                ]
        opts names =
            defaultParquetReadOptions{selectedColumns = Just names, rowRange = Just (0, 0)}
    writeParquet out df
    projected <- readParquetFile (opts ["unique", "exact"]) out
    assertEqual
        "leaf aliases resolve to canonical names"
        ["left.unique", "exact"]
        (columnNames projected)
    deduped <- readParquetFile (opts ["unique", "left.unique"]) out
    assertEqual
        "alias plus full name deduplicates to one canonical column"
        ["left.unique"]
        (columnNames deduped)
    metadata <- readMetadataFromPath out
    let predPlan =
            buildReadPlan
                defaultParquetReadOptions{predicate = Just (col @Int32 "unique" .==. lit 1)}
                metadata
    assertEqual
        "predicate leaf alias rewrites to canonical column name"
        (Just ["left.unique"])
        (fmap getColumns predPlan.postDecode.predicate)
    badPred <-
        try @DataFrameException $
            evaluate $
                buildReadPlan
                    defaultParquetReadOptions{predicate = Just (col @Int32 "shared" .==. lit 1)}
                    metadata
    case badPred of
        Left (ColumnsNotFoundException missing _ known) -> do
            assertEqual "ambiguous predicate leaf rejected" ["shared"] missing
            assertBool "ambiguous leaf not listed as known" ("shared" `notElem` known)
        Left err -> assertFailure ("expected ambiguous predicate error, got " <> show err)
        Right _ -> assertFailure "expected ambiguous predicate error, got ReadPlan"
    result <- try @DataFrameException (readParquetFile (opts ["shared"]) out)
    case result of
        Left (ColumnsNotFoundException missing _ known) -> do
            assertEqual "ambiguous leaf" ["shared"] missing
            assertBool "ambiguous leaf excluded from known names" ("shared" `notElem` known)
        other -> assertFailure ("expected an ambiguous leaf error, got " <> show other)

modularReaderDictionaryOffset :: Test
modularReaderDictionaryOffset = TestCase $ withSystemTempDirectory "dfpq-dictionary-offset" $ \dir -> do
    let out = dir </> "dict.parquet"
    writeParquet out (fromColumns [("x", fromList [1 :: Int32])])
    metadata <- readMetadataFromPath out
    let ranges offset =
            let patched = mapChunkMetadata (patchOffset offset) metadata
                plan = buildReadPlan defaultParquetReadOptions patched
             in [ slice.pages
                | column <- toList plan.columnPlans
                , slice <- toList column.slices
                ]
        patchOffset offset chunk =
            chunk
                { Thrift.cmd_dictionary_page_offset = putField (Just offset)
                , Thrift.cmd_data_page_offset = putField 24
                , Thrift.cmd_total_compressed_size = putField 100
                }
    assertEqual
        "zero offset is not a dictionary"
        [Reader.RawSlice Nothing (Range 24 100)]
        (ranges 0)
    assertEqual
        "offset inside magic is not a dictionary"
        [Reader.RawSlice Nothing (Range 24 100)]
        (ranges 3)
    assertEqual
        "offset after magic is a dictionary"
        [Reader.RawSlice (Just (Range 4 20)) (Range 24 80)]
        (ranges 4)

modularReaderDisjunction :: Test
modularReaderDisjunction = TestCase $ withSystemTempDirectory "dfpq-disjunction" $ \dir -> do
    let out = dir </> "stats.parquet"
    writeParquet out $
        fromColumns [("i32", fromList [1 :: Int32]), ("i64", fromList [-1 :: Int64])]
    metadata <- mapChunkMetadata setBounds <$> readMetadataFromPath out
    let i32 = col @Int32 "i32"
        i64 = col @Int64 "i64"
        mayMatch expr =
            any
                (\group -> rowGroupMayMatch metadata group expr)
                (unField metadata.row_groups)
    assertBool
        "both branches rule out the group"
        (not (mayMatch ((i32 .==. lit 2) .||. (lit 2 .==. i64))))
    assertBool
        "signed Int64 bounds retain the group"
        (mayMatch ((i32 .==. lit 2) .||. (lit (-1) .==. i64)))
    assertBool
        "Int32 bounds retain the group"
        (mayMatch ((i32 .==. lit 1) .||. (lit 2 .==. i64)))
  where
    setBounds chunk = case unField chunk.cmd_type of
        Thrift.INT32 _ -> withBounds (BS.pack [1, 0, 0, 0])
        Thrift.INT64 _ -> withBounds (BS.replicate 8 255)
        _ -> chunk
      where
        withBounds bytes =
            let stats =
                    Thrift.Statistics
                        { Thrift.stats_max = putField Nothing
                        , Thrift.stats_min = putField Nothing
                        , Thrift.stats_null_count = putField Nothing
                        , Thrift.stats_distinct_count = putField Nothing
                        , Thrift.stats_max_value = putField (Just bytes)
                        , Thrift.stats_min_value = putField (Just bytes)
                        , Thrift.stats_is_max_value_exact = putField Nothing
                        , Thrift.stats_is_min_value_exact = putField Nothing
                        }
             in chunk{Thrift.cmd_statistics = putField (Just stats)}

mapChunkMetadata ::
    (Thrift.ColumnMetaData -> Thrift.ColumnMetaData) ->
    Thrift.FileMetadata ->
    Thrift.FileMetadata
mapChunkMetadata f metadata =
    metadata
        { Thrift.row_groups = putField (map updateGroup (unField metadata.row_groups))
        }
  where
    updateGroup group =
        group{Thrift.rg_columns = putField (map updateChunk (unField group.rg_columns))}
    updateChunk chunk =
        chunk{Thrift.cc_meta_data = putField (fmap f (unField chunk.cc_meta_data))}

readerIOApplicativeOrder :: Test
readerIOApplicativeOrder = TestCase $ do
    events <- newIORef []
    let record event = liftIO $ modifyIORef' events (<> [event])
    _ <- runReaderIO ((,) <$> record "function" <*> record "argument") ()
    assertEqual "applicative effects run left to right" ["function", "argument"]
        =<< readIORef events

readerValidation :: Test
readerValidation = TestCase $ withSystemTempDirectory "dfpq-validation" $ \dir -> do
    let out = dir </> "validation.parquet"
    writeParquet out (fromColumns [("x", fromList [1 :: Int32])])
    metadata <- readMetadataFromPath out
    let group = fromJust (listToMaybe (unField metadata.row_groups))
        totalRows opts = Reader.totalRows (buildReadPlan opts metadata)
    mapM_
        ( \rowRange ->
            assertEqual
                ("empty range " <> show rowRange)
                0
                (totalRows defaultParquetReadOptions{rowRange = Just rowRange})
        )
        [(-5, -1), (2, 1), (0, 0)]
    let withZero =
            metadata
                { Thrift.row_groups =
                    putField [group{Thrift.rg_num_rows = putField 0}, group]
                }
        zeroPlan = buildReadPlan defaultParquetReadOptions withZero
    assertEqual "zero-row groups do not add rows" 1 zeroPlan.totalRows
    assertEqual
        "zero-row groups do not add slices"
        [1]
        [Prelude.length column.slices | column <- toList zeroPlan.columnPlans]
    let negative =
            metadata
                { Thrift.row_groups =
                    putField [group{Thrift.rg_num_rows = putField (-1)}]
                }
    negativeResult <-
        try @SomeException $
            evaluate (Reader.totalRows (buildReadPlan defaultParquetReadOptions negative))
    assertBool "negative row counts are rejected" $
        case negativeResult of
            Left _ -> True
            Right _ -> False
    let fixedLenMetadata repeated typeLength =
            metadata
                { Thrift.schema = putField (map patch (unField metadata.schema))
                }
          where
            patch element = case unField element.schematype of
                Just (Thrift.INT32 _) ->
                    element
                        { Thrift.schematype =
                            putField (Just (Thrift.FIXED_LEN_BYTE_ARRAY Enumeration))
                        , Thrift.type_length = putField (Just typeLength)
                        , Thrift.repetition_type =
                            if repeated
                                then putField (Just (Thrift.REPEATED Enumeration))
                                else element.repetition_type
                        }
                _ -> element
        forceLayouts patched =
            evaluate $
                foldr
                    (seq . Reader.layout)
                    ()
                    (buildReadPlan defaultParquetReadOptions patched).columnPlans
    mapM_
        ( \(repeated, typeLength) -> do
            result <-
                try @SomeException $
                    forceLayouts (fixedLenMetadata repeated typeLength)
            assertBool
                ("fixed byte length rejected: " <> show (repeated, typeLength))
                (case result of Left _ -> True; Right _ -> False)
        )
        [(False, 0), (False, -1), (True, 0), (True, -1)]

chunkBufferRejectsOutOfBounds :: Test
chunkBufferRejectsOutOfBounds = TestCase $ do
    let buffer = ChunkBuffer 10 (BS.pack [1, 2, 3, 4])
        readRange range = runReaderIO (readBytes range) buffer >>= evaluate
    valid <- readRange (Range 10 4)
    assertEqual "valid chunk read" (BS.pack [1, 2, 3, 4]) valid
    mapM_
        ( \range -> do
            result <- try @SomeException (readRange range)
            assertBool ("out-of-bounds range rejected: " <> show range) $
                case result of
                    Left _ -> True
                    Right _ -> False
        )
        [Range 9 0, Range 10 (-1), Range 14 1, Range 15 0]

emptyColumnsUseObservedNullability :: Test
emptyColumnsUseObservedNullability = TestCase $ do
    let bytesLayout =
            Reader.BytesColumn
                (Reader.BytesLayout (Thrift.BYTE_ARRAY Enumeration) 0)
        textColumn = emptyColumnForLayout bytesLayout
    case textColumn of
        PackedText Nothing _ -> pure ()
        _ -> assertFailure "empty byte-array column is not non-null PackedText"
    assertEqual "empty text type" "Text" (columnTypeString textColumn)
    assertEqual
        "empty narrow integer type"
        "Int32"
        ( columnTypeString $
            emptyColumnForLayout $
                Reader.FixedColumn (Reader.FixedInt32 Reader.KeepNarrow)
        )
    assertEqual
        "empty widened integer type"
        "Int"
        ( columnTypeString $
            emptyColumnForLayout $
                Reader.FixedColumn (Reader.FixedInt32 Reader.WidenIfNoNulls)
        )

memoryBufferRejectsNegativePositions :: Test
memoryBufferRejectsNegativePositions = TestCase $ do
    buffer <- stToIO (mallocBuffer 0)
    negativeCapacity <- try @SomeException (stToIO (ensureCapacity buffer (-1)))
    assertBool "negative capacity rejected" $
        case negativeCapacity of
            Left _ -> True
            Right _ -> False
    mapM_
        ( \writeAt -> do
            result <- try @SomeException writeAt
            assertBool "negative write position rejected" $
                case result of
                    Left _ -> True
                    Right _ -> False
        )
        [stToIO (writeWord32At buffer (-1) 0), stToIO (writeWord64At buffer (-1) 0)]
    let source = TA.run (TA.new 1)
    negativeOffset <-
        try @SomeException (stToIO (appendTextArraySlice buffer source (-1) 0))
    assertBool "negative text array offset rejected" $
        case negativeOffset of
            Left _ -> True
            Right _ -> False

julianDayRoundTrip :: Test
julianDayRoundTrip = TestCase $ do
    let days =
            [ fromGregorian 1850 1 1
            , fromGregorian 1899 12 31
            , fromGregorian 1970 1 1
            , fromGregorian 2000 2 29
            , fromGregorian 2024 6 15
            ]
    mapM_
        (\day -> assertEqual (show day) day (julianDayToDay (dayToJulianDay day)))
        days

leafOfEdgeCases :: Test
leafOfEdgeCases = TestCase $ do
    assertEqual "nested path" "c" (leafOf "a.b.c")
    assertEqual "plain name" "plain" (leafOf "plain")
    assertEqual "empty name" "" (leafOf "")
    assertEqual "trailing separator" "" (leafOf "a.")

tests :: Test
tests =
    TestList
        [ TestLabel "dotted column names project by full name" dottedColumnNames
        , TestLabel "leaf names handle separator edge cases" leafOfEdgeCases
        , TestLabel "modular reader resolves projection aliases" modularReaderProjection
        , TestLabel
            "modular reader ignores dictionary sentinels"
            modularReaderDictionaryOffset
        , TestLabel
            "modular reader prunes signed integer disjunctions"
            modularReaderDisjunction
        , TestLabel "ReaderIO applicative sequencing" readerIOApplicativeOrder
        , TestLabel "reader validates plans and ranges" readerValidation
        , TestLabel "ChunkBuffer rejects invalid ranges" chunkBufferRejectsOutOfBounds
        , TestLabel
            "empty columns use observed nullability"
            emptyColumnsUseObservedNullability
        , TestLabel
            "MemoryBuffer rejects negative positions"
            memoryBufferRejectsNegativePositions
        , TestLabel "Julian day conversion round-trips" julianDayRoundTrip
        , TestLabel "direct buffer writes" directWrites
        , TestLabel "direct buffer-to-buffer flush" directBufferFlush
        , TestLabel "direct buffer-to-file flush" directFileFlush
        , TestLabel
            "writer roundtrip: alltypes_plain"
            (writerRoundTrip "alltypes_plain" "tests/data/alltypes_plain.parquet")
        , TestLabel
            "writer roundtrip: alltypes_plain.snappy"
            ( writerRoundTrip
                "alltypes_plain.snappy"
                "tests/data/alltypes_plain.snappy.parquet"
            )
        , TestLabel
            "writer roundtrip: alltypes_dictionary"
            (writerRoundTrip "alltypes_dictionary" "tests/data/alltypes_dictionary.parquet")
        , TestLabel
            "writer roundtrip: alltypes_tiny_pages"
            (writerRoundTrip "alltypes_tiny_pages" "tests/data/alltypes_tiny_pages.parquet")
        , TestLabel
            "parallel read matches sequential: transactions"
            (parallelMatchesSequential "transactions" "tests/data/transactions.parquet")
        , TestLabel
            "parallel read matches sequential: mtcars"
            (parallelMatchesSequential "mtcars" "tests/data/mtcars.parquet")
        , TestLabel
            "writer roundtrip: transactions"
            (writerRoundTrip "transactions" "tests/data/transactions.parquet")
        , TestLabel
            "writer roundtrip: mtcars"
            (writerRoundTrip "mtcars" "tests/data/mtcars.parquet")
        , TestLabel
            "writer roundtrip: int32_decimal"
            (writerRoundTrip "int32_decimal" "tests/data/int32_decimal.parquet")
        , TestLabel
            "writer roundtrip: int64_decimal"
            (writerRoundTrip "int64_decimal" "tests/data/int64_decimal.parquet")
        , TestLabel
            "writer roundtrip: sharded mtcars"
            (writerRoundTripSharded "sharded mtcars" "tests/data/mtcars.parquet" 10 4)
        , TestLabel
            "writer roundtrip: sharded exact multiple"
            (writerRoundTripSharded "sharded exact" "tests/data/mtcars.parquet" 32 1)
        , TestLabel
            "sharded write requires a '*' pattern"
            shardedWriteRequiresPattern
        , TestLabel
            "writer roundtrip: Int/Integer keep their Haskell type"
            writerRoundTripNativeIntTypes
        , TestLabel
            "writer roundtrip: alltypes_plain multi-page"
            ( writerRoundTripTiny
                "alltypes_plain multi-page"
                "tests/data/alltypes_plain.parquet"
            )
        , TestLabel "writer roundtrip: large text" writerRoundTripLargeText
        , TestLabel "parallel read: many row groups" parallelReadRowGroups
        , TestLabel "parallel read: row range skips row groups" parallelReadRowRange
        , TestLabel "parallel read: widened integers" parallelReadWidenIntegers
        , TestLabel "C thrift: parsePageHeader matches Pinch" testParsePageHeader
        , TestLabel "modular reader: fixed columns end-to-end" testModularReaderFixed
        , TestLabel "modular reader: bytes columns end-to-end" testModularReaderBytes
        , TestLabel
            "modular reader: full parity on tests/data/*.parquet"
            testModularReaderAllDataFiles
        ]

-- | A frame big enough for 'tinyWriteOpts' to split into many row groups.
manyRowGroupsFrame :: DataFrame
manyRowGroupsFrame =
    fromColumns
        [ ("n", fromList [i * 7 - 3000 | i <- [0 .. 2999 :: Int]])
        , ("d", fromList [fromIntegral i / 8 :: Double | i <- [0 .. 2999 :: Int]])
        ,
            ( "t"
            , fromList
                [T.pack (show i) <> T.replicate (i `mod` 5) "é" | i <- [0 .. 2999 :: Int]]
            )
        ]

withManyRowGroups :: (FilePath -> IO ()) -> IO ()
withManyRowGroups body = withSystemTempDirectory "dfpq-rg" $ \dir -> do
    let out = dir </> "rg.parquet"
    writeParquetWithOptions tinyWriteOpts out manyRowGroupsFrame
    body out

-- | The parallel reader matches the sequential one and the source frame.
parallelReadRowGroups :: Test
parallelReadRowGroups = TestCase $ withManyRowGroups $ \out -> do
    parallel <- readParquet out
    sequential <- _readParquetWithOpts (Just True) defaultParquetReadOptions out
    assertEqual "parallel vs source" manyRowGroupsFrame parallel
    assertEqual "parallel vs sequential" sequential parallel
    projected <-
        readParquetWithOpts
            defaultParquetReadOptions{selectedColumns = Just ["t", "n"]}
            out
    assertEqual "projection" (select ["t", "n"] manyRowGroupsFrame) projected

-- | A row range only decodes the row groups it overlaps, and slices exactly.
parallelReadRowRange :: Test
parallelReadRowRange = TestCase $ withManyRowGroups $ \out -> do
    let ranges = [(0, 5), (7, 1300), (1299, 1301), (2990, 3000), (2995, 4000), (100, 100)]
    mapM_
        ( \r -> do
            got <- readParquetWithOpts defaultParquetReadOptions{rowRange = Just r} out
            assertEqual ("range " ++ show r) (range r manyRowGroupsFrame) got
        )
        ranges

-- | 'widenIntegers' turns Int32 and Int64 columns into Int on both read paths.
parallelReadWidenIntegers :: Test
parallelReadWidenIntegers = TestCase $ withSystemTempDirectory "dfpq-widen" $ \dir -> do
    let n = 3000 :: Int
        df =
            fromColumns
                [ ("i32", fromList [fromIntegral (i - 1500) :: Int32 | i <- [0 .. n - 1]])
                , ("i64", fromList [fromIntegral i * 4000000000 :: Int64 | i <- [0 .. n - 1]])
                ]
        expected =
            fromColumns
                [ ("i32", fromList [i - 1500 | i <- [0 .. n - 1]])
                , ("i64", fromList [i * 4000000000 | i <- [0 .. n - 1]])
                ]
        out = dir </> "ints.parquet"
        opts = defaultParquetReadOptions{widenIntegers = True}
    writeParquetWithOptions tinyWriteOpts out df
    parallel <- readParquetWithOpts opts out
    sequential <- _readParquetWithOpts (Just True) opts out
    assertEqual "parallel" expected parallel
    assertEqual "sequential" expected sequential

-- | C Thrift Compact parser matches Pinch for V1, V2, dict, and index headers.
testParsePageHeader :: Test
testParsePageHeader = TestCase $ do
    let parseBs bs =
            BSU.unsafeUseAsCStringLen bs $ \(p, n) ->
                parsePageHeader (castPtr p) n
        v1Hdr =
            Thrift.PageHeader
                { Thrift.ph_type = putField (Thrift.DATA_PAGE Enumeration)
                , Thrift.ph_uncompressed_page_size = putField 4096
                , Thrift.ph_compressed_page_size = putField 1234
                , Thrift.ph_crc = putField (Just 42)
                , Thrift.ph_data_page_header =
                    putField $
                        Just
                            Thrift.DataPageHeader
                                { Thrift.dph_num_values = putField 512
                                , Thrift.dph_encoding = putField (Thrift.RLE_DICTIONARY Enumeration)
                                , Thrift.dph_definition_level_encoding = putField (Thrift.RLE Enumeration)
                                , Thrift.dph_repetition_level_encoding = putField (Thrift.RLE Enumeration)
                                , Thrift.dph_statistics = putField Nothing
                                }
                , Thrift.ph_index_page_header = putField Nothing
                , Thrift.ph_dictionary_page_header = putField Nothing
                , Thrift.ph_data_page_header_v2 = putField Nothing
                }
        v1Bytes = Pinch.encode Pinch.compactProtocol v1Hdr
    v1Got <- parseBs (v1Bytes <> BS.pack [0xde, 0xad])
    assertEqual
        "V1 data page header"
        ( Just
            Reader.ParsedPageHeader
                { Reader.payloadOffset = 0
                , Reader.pageKind = Reader.PageData
                , Reader.headerBytes = BS.length v1Bytes
                , Reader.compressedBytes = 1234
                , Reader.uncompressedBytes = 4096
                , Reader.numValues = 512
                , Reader.encoding = Reader.EncDict
                , Reader.defEncoding = Reader.EncRle
                , Reader.repEncoding = Reader.EncRle
                , Reader.defByteLen = 0
                , Reader.repByteLen = 0
                , Reader.isCompressed = True
                }
        )
        v1Got

    let dictHdr =
            Thrift.PageHeader
                { Thrift.ph_type = putField (Thrift.DICTIONARY_PAGE Enumeration)
                , Thrift.ph_uncompressed_page_size = putField 800
                , Thrift.ph_compressed_page_size = putField 800
                , Thrift.ph_crc = putField Nothing
                , Thrift.ph_data_page_header = putField Nothing
                , Thrift.ph_index_page_header = putField Nothing
                , Thrift.ph_dictionary_page_header =
                    putField $
                        Just
                            Thrift.DictionaryPageHeader
                                { Thrift.diph_num_values = putField 100
                                , Thrift.diph_encoding = putField (Thrift.PLAIN Enumeration)
                                , Thrift.diph_is_sorted = putField (Just False)
                                }
                , Thrift.ph_data_page_header_v2 = putField Nothing
                }
        dictBytes = Pinch.encode Pinch.compactProtocol dictHdr
    dictGot <- parseBs dictBytes
    assertEqual
        "dictionary page header"
        ( Just
            Reader.ParsedPageHeader
                { Reader.payloadOffset = 0
                , Reader.pageKind = Reader.PageDictionary
                , Reader.headerBytes = BS.length dictBytes
                , Reader.compressedBytes = 800
                , Reader.uncompressedBytes = 800
                , Reader.numValues = 100
                , Reader.encoding = Reader.EncPlain
                , Reader.defEncoding = Reader.EncOther
                , Reader.repEncoding = Reader.EncOther
                , Reader.defByteLen = 0
                , Reader.repByteLen = 0
                , Reader.isCompressed = True
                }
        )
        dictGot

    let mkV2 isComp =
            Thrift.PageHeader
                { Thrift.ph_type = putField (Thrift.DATA_PAGE_V2 Enumeration)
                , Thrift.ph_uncompressed_page_size = putField 2048
                , Thrift.ph_compressed_page_size = putField 1000
                , Thrift.ph_crc = putField Nothing
                , Thrift.ph_data_page_header = putField Nothing
                , Thrift.ph_index_page_header = putField Nothing
                , Thrift.ph_dictionary_page_header = putField Nothing
                , Thrift.ph_data_page_header_v2 =
                    putField $
                        Just
                            Thrift.DataPageHeaderV2
                                { Thrift.dph2_num_values = putField 256
                                , Thrift.dph2_num_nulls = putField 12
                                , Thrift.dph2_num_rows = putField 256
                                , Thrift.dph2_encoding = putField (Thrift.PLAIN Enumeration)
                                , Thrift.dph2_definition_levels_byte_length = putField 16
                                , Thrift.dph2_repetition_levels_byte_length = putField 8
                                , Thrift.dph2_is_compressed = putField isComp
                                , Thrift.dph2_statistics = putField Nothing
                                }
                }
        v2DefaultBytes = Pinch.encode Pinch.compactProtocol (mkV2 Nothing)
        v2UncompBytes = Pinch.encode Pinch.compactProtocol (mkV2 (Just False))
    v2DefaultGot <- parseBs v2DefaultBytes
    v2UncompGot <- parseBs v2UncompBytes
    assertEqual
        "V2 omitted is_compressed defaults True"
        (Just True)
        (fmap (.isCompressed) v2DefaultGot)
    assertEqual
        "V2 explicit is_compressed=False"
        ( Just
            Reader.ParsedPageHeader
                { Reader.payloadOffset = 0
                , Reader.pageKind = Reader.PageDataV2
                , Reader.headerBytes = BS.length v2UncompBytes
                , Reader.compressedBytes = 1000
                , Reader.uncompressedBytes = 2048
                , Reader.numValues = 256
                , Reader.encoding = Reader.EncPlain
                , Reader.defEncoding = Reader.EncRle
                , Reader.repEncoding = Reader.EncRle
                , Reader.defByteLen = 16
                , Reader.repByteLen = 8
                , Reader.isCompressed = False
                }
        )
        v2UncompGot

    truncGot <- parseBs (BS.take (BS.length v1Bytes - 1) v1Bytes)
    assertEqual "truncated header returns Nothing" Nothing truncGot

-- | End-to-end fixed-width decode across unaligned row groups and nullability.
testModularReaderFixed :: Test
testModularReaderFixed = TestCase $ withSystemTempDirectory "dfpq-fixed" $ \dir -> do
    let n = 113 :: Int
        df =
            fromColumns
                [ ("i32", fromList [fromIntegral (i - 50) :: Int32 | i <- [0 .. n - 1]])
                ,
                    ( "mi32"
                    , fromList
                        [ if i `mod` 5 == 0 then Nothing else Just (fromIntegral i :: Int32)
                        | i <- [0 .. n - 1]
                        ]
                    )
                , ("i64", fromList [fromIntegral i * 1000000000 :: Int64 | i <- [0 .. n - 1]])
                , ("f32", fromList [fromIntegral i * 0.25 :: Float | i <- [0 .. n - 1]])
                , ("f64", fromList [fromIntegral i * 1.5 :: Double | i <- [0 .. n - 1]])
                , ("b", fromList [even i | i <- [0 .. n - 1]])
                ,
                    ( "mb"
                    , fromList
                        [ if i `mod` 7 == 0 then Nothing else Just (odd i)
                        | i <- [0 .. n - 1]
                        ]
                    )
                ]
        out = dir </> "fixed.parquet"
    writeParquetWithOptions tinyWriteOpts out df
    gotPar <- readParquetFile defaultParquetReadOptions{parallel = True} out
    gotSeq <- readParquetFile defaultParquetReadOptions{parallel = False} out
    assertEqual "modular fixed parallel" df gotPar
    assertEqual "modular fixed sequential" df gotSeq

-- | End-to-end byte-array decode covering DirectBytes and multi-RG SlicedBytes.
testModularReaderBytes :: Test
testModularReaderBytes = TestCase $ withSystemTempDirectory "dfpq-bytes" $ \dir -> do
    let n = 150 :: Int
        df =
            fromColumns
                [
                    ( "s"
                    , fromList
                        [ if i `mod` 11 == 0
                            then ""
                            else T.pack ("val-" <> show (i `mod` 7)) <> T.replicate (i `mod` 4) "é"
                        | i <- [0 .. n - 1]
                        ]
                    )
                ,
                    ( "ms"
                    , fromList
                        [ if i `mod` 4 == 0
                            then Nothing
                            else Just (T.pack ("row-" <> show i))
                        | i <- [0 .. n - 1]
                        ]
                    )
                ]
        singleOut = dir </> "single.parquet"
        multiOut = dir </> "multi.parquet"
    writeParquet singleOut df
    writeParquetWithOptions tinyWriteOpts multiOut df
    gotSingle <- readParquetFile defaultParquetReadOptions singleOut
    gotMultiPar <-
        readParquetFile defaultParquetReadOptions{parallel = True} multiOut
    gotMultiSeq <-
        readParquetFile defaultParquetReadOptions{parallel = False} multiOut
    assertEqual "direct bytes" df gotSingle
    assertEqual "sliced bytes parallel" df gotMultiPar
    assertEqual "sliced bytes sequential" df gotMultiSeq

-- | Full parity between modular and legacy readers on all fixture files.
testModularReaderAllDataFiles :: Test
testModularReaderAllDataFiles = TestCase $ do
    let files =
            [ "alltypes_dictionary.parquet"
            , "alltypes_plain.parquet"
            , "alltypes_plain.snappy.parquet"
            , "alltypes_tiny_pages.parquet"
            , "int32_decimal.parquet"
            , "int64_decimal.parquet"
            , "mtcars.parquet"
            , "transactions.parquet"
            ]
    mapM_
        ( \name -> do
            let path = "tests/data" </> name
            expected <- readParquet path
            gotPar <- readParquetFile defaultParquetReadOptions{parallel = True} path
            gotSeq <- readParquetFile defaultParquetReadOptions{parallel = False} path
            assertEqual (name <> " (parallel)") expected gotPar
            assertEqual (name <> " (sequential)") expected gotSeq
        )
        files

main :: IO ()
main = do
    result <- runTestTT tests
    if failures result > 0 || errors result > 0
        then Exit.exitFailure
        else Exit.exitSuccess
