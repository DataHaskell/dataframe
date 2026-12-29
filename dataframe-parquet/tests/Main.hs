{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Tests for the writer-buffer logic in "DataFrame.IO.Utils.RandomAccess".
module Main where

import Control.Exception (IOException, SomeException, catch, evaluate, try)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as BL
import qualified Data.ByteString.Unsafe as BSU
import Data.List (isInfixOf, mapAccumL, sortOn)
import qualified System.Exit as Exit
import System.FilePath ((</>))
import System.IO.Temp (withSystemTempDirectory)
import Test.HUnit

import Control.Monad (forM_, unless, when)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.ST (stToIO)
import Data.Foldable (toList)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Int (Int32, Int64)
import Data.Maybe (fromJust, listToMaybe)
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Time.Calendar (fromGregorian)
import Data.Time.Clock (UTCTime (..), picosecondsToDiffTime)
import qualified Data.Vector as VB
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Storable.Mutable as VSM
import qualified Data.Vector.Unboxed as VU
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.IO.Parquet (
    ParquetReadOptions (..),
    defaultParquetReadOptions,
    readMetadataFromPath,
    readParquet,
    readParquetFiles,
    readParquetFilesWithOpts,
    readParquetWithOpts,
    _readParquetWithOpts,
 )
import qualified DataFrame.IO.Parquet.Decompress as Decompress
import qualified DataFrame.IO.Parquet.Levels as Levels
import DataFrame.IO.Parquet.Metadata (leafOf)
import DataFrame.IO.Parquet.Reader (readParquetFile)
import DataFrame.IO.Parquet.Reader.Buffer (emptyColumnForLayout)
import DataFrame.IO.Parquet.Reader.FFI (parsePageHeader)
import DataFrame.IO.Parquet.Reader.Plan (buildReadPlan)
import DataFrame.IO.Parquet.Reader.Pruning (rowGroupMayMatch)
import DataFrame.IO.Parquet.Reader.Slice (
    sliceTargetBytes,
    splitLargeChunksAtPages,
 )
import qualified DataFrame.IO.Parquet.Reader.Types as Reader
import qualified DataFrame.IO.Parquet.Schema as Schema
import DataFrame.IO.Parquet.Thrift (unField)
import qualified DataFrame.IO.Parquet.Thrift as Thrift
import DataFrame.IO.Parquet.Time (
    dayToJulianDay,
    int96ToUTCTime,
    julianDayToDay,
    timestampLogical,
    utcTimeToInt96,
 )
import DataFrame.IO.Parquet.Writer (
    ParquetWriteOptions (..),
    defaultParquetWriteOptions,
    writeParquet,
    writeParquetWithOptions,
 )
import qualified DataFrame.IO.Parquet.Writer.Metadata as WM
import DataFrame.IO.Utils.RandomAccess
import DataFrame.Internal.Column (
    ValidityMask (AllValid),
    columnTypeString,
    columnValidity,
    fromList,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (Expr, getColumns)
import DataFrame.Internal.Expression.Operators (
    col,
    lit,
    (.&&.),
    (./=.),
    (.<.),
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
    (.||.),
 )
import DataFrame.Operations.Subset (range, select)
import qualified DataFrame.Operations.Subset as DS
import qualified DataFrame.Typed.IO.Parquet as Typed
import qualified DataFrame.Typed.Operations as DT
import Foreign.Ptr (castPtr)
import qualified GHC.Exts as Exts
import Pinch (Enumeration (..), putField)
import qualified Pinch
import System.Directory (listDirectory)
import System.IO.Error (ioeGetErrorString, isUserError)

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
        ( case predPlan.postDecode.residual of
            Reader.OnFilteredRows e _ -> Just (getColumns e)
            Reader.OnDecodedRows _ -> Nothing
        )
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

intComparisons ::
    [ ( String
      , Expr Int32 -> Expr Int32 -> Expr Bool
      , Expr Int32 -> Expr Int32 -> Expr Bool
      , Int32 -> Int32 -> Bool
      )
    ]
intComparisons =
    [ ("<", (.<.), (.>.), (<))
    , ("<=", (.<=.), (.>=.), (<=))
    , (">", (.>.), (.<.), (>))
    , (">=", (.>=.), (.<=.), (>=))
    , ("==", (.==.), (.==.), (==))
    , ("/=", (./=.), (./=.), (/=))
    ]

strictBytes :: BB.Builder -> BS.ByteString
strictBytes = BL.toStrict . BB.toLazyByteString

setInt32Bounds ::
    Int32 -> Int32 -> Thrift.ColumnMetaData -> Thrift.ColumnMetaData
setInt32Bounds lo hi chunk = chunk{Thrift.cmd_statistics = putField (Just stats)}
  where
    stats =
        Thrift.Statistics
            { Thrift.stats_max = putField Nothing
            , Thrift.stats_min = putField Nothing
            , Thrift.stats_null_count = putField Nothing
            , Thrift.stats_distinct_count = putField Nothing
            , Thrift.stats_max_value = putField (Just (strictBytes (BB.int32LE hi)))
            , Thrift.stats_min_value = putField (Just (strictBytes (BB.int32LE lo)))
            , Thrift.stats_is_max_value_exact = putField (Just True)
            , Thrift.stats_is_min_value_exact = putField (Just True)
            }

pruningBoundaries :: Test
pruningBoundaries = TestCase $ withSystemTempDirectory "dfpq-bounds" $ \dir -> do
    let out = dir </> "bounds.parquet"
        x = col @Int32 "x"
    writeParquet out (fromColumns [("x", fromList [0 :: Int32])])
    original <- readMetadataFromPath out
    forM_ [(-2, 2), (0, 0)] $ \(lo, hi) -> do
        let metadata = mapChunkMetadata (setInt32Bounds lo hi) original
            mayMatch expr = all (\rg -> rowGroupMayMatch metadata rg expr) (unField metadata.row_groups)
        forM_ [lo - 1, lo, hi, hi + 1] $ \value ->
            forM_ intComparisons $ \(op, forward, backward, cmp) -> do
                let label = show ((lo, hi), op, value)
                    expected = any (`cmp` value) [lo .. hi]
                assertEqual
                    (label <> " column first")
                    expected
                    (mayMatch (forward x (lit value)))
                assertEqual
                    (label <> " literal first")
                    expected
                    (mayMatch (backward (lit value) x))
        let yes = x .==. lit lo
            no = x .>. lit hi
        forM_ [(yes, True), (no, False)] $ \(lhs, l) ->
            forM_ [(yes, True), (no, False)] $ \(rhs, r) -> do
                let label = show ((lo, hi), l, r)
                assertEqual (label <> " AND") (l && r) (mayMatch (lhs .&&. rhs))
                assertEqual (label <> " OR") (l || r) (mayMatch (lhs .||. rhs))

pruningOracle :: Test
pruningOracle = TestCase $ withSystemTempDirectory "dfpq-pruning" $ \dir -> do
    let out = dir </> "stats.parquet"
        values = concatMap (replicate 4) [-2, 0, 2 :: Int32]
        x = col @Int32 "x"
        comparisons = [(op, forward x (lit 0)) | (op, forward, _, _) <- intComparisons]
        predicates =
            comparisons
                <> [ ("AND", (x .>=. lit 0) .&&. (lit 2 .>. x))
                   , ("OR", (x .<. lit 0) .||. (x .>. lit 0))
                   ]
        addBounds remaining rg =
            let (rows, rest) = splitAt (fromIntegral (unField rg.rg_num_rows)) remaining
                patch cc =
                    cc
                        { Thrift.cc_meta_data =
                            putField
                                (setInt32Bounds (minimum rows) (maximum rows) <$> unField cc.cc_meta_data)
                        }
             in (rest, rg{Thrift.rg_columns = putField (map patch (unField rg.rg_columns))})
    writeParquetWithOptions
        tinyWriteOpts{rowGroupSize = 1}
        out
        (fromColumns [("x", fromList values)])
    original <- readMetadataFromPath out
    let (_, groups) = mapAccumL addBounds values (unField original.row_groups)
        metadata = original{Thrift.row_groups = putField groups}
        footer = Pinch.encode Pinch.compactProtocol metadata
    assertEqual "three row groups" 3 (Prelude.length groups)
    contents <- BS.readFile out
    let trailerOffset = BS.length contents - 8
        footerOffset =
            trailerOffset
                - BS.foldr
                    (\byte rest -> fromIntegral byte + 256 * rest)
                    0
                    (BS.take 4 (BS.drop trailerOffset contents))
    BS.writeFile
        out
        ( BS.take footerOffset contents
            <> footer
            <> strictBytes (BB.int32LE (fromIntegral (BS.length footer)))
            <> WM.magic
        )
    full <- readParquet out
    forM_ predicates $ \(label, predicate) -> do
        let matching = map (\rg -> rowGroupMayMatch metadata rg predicate) groups
        assertBool
            (label <> " prunes some but not all groups")
            (or matching && not (and matching))
        got <-
            readParquetWithOpts defaultParquetReadOptions{predicate = Just predicate} out
        assertEqual label (DS.filter predicate full) got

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

emptyColumnsUseObservedNullability :: Test
emptyColumnsUseObservedNullability = TestCase $ do
    let bytesLayout =
            Reader.BytesColumn
                (Reader.BytesLayout (Thrift.BYTE_ARRAY Enumeration) 0)
        textColumn = emptyColumnForLayout bytesLayout
    assertEqual
        "empty byte-array column is non-null"
        AllValid
        (columnValidity textColumn)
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
    forM_ [(-1, 0), (0, -1), (1, 1)] $ \(offset, count) -> do
        result <-
            try @IOException (stToIO (appendTextArraySlice buffer source offset count))
        case result of
            Left err -> assertBool "expected userError" (isUserError err)
            Right _ -> assertFailure ("accepted text array slice " <> show (offset, count))

emptySchemaTypes :: Test
emptySchemaTypes = TestCase $ do
    let i96 = Thrift.INT96 Pinch.enum
        i32 = Thrift.INT32 Pinch.enum
        i64 = Thrift.INT64 Pinch.enum
        leaf name physical = WM.mkSchemaElem name physical False Nothing
        decimal name physical scale =
            leaf
                name
                physical
                ( Just
                    (Thrift.LT_DECIMAL (putField (Thrift.DecimalType (putField scale) (putField 4))))
                )
        leaves =
            [ leaf "i96" i96 Nothing
            , leaf "nullable" i96 Nothing
            , leaf "timestamp" i64 (Just timestampLogical)
            , decimal "decimal32" i32 2
            , decimal "decimal64" i64 4
            , decimal "invalid32" i32 5
            , decimal "invalid64" i64 5
            ]
        df =
            Schema.schemaToEmptyDataFrame
                (Exts.fromList ["nullable"])
                (WM.rootSchemaElement 7 : leaves)
    assertEqual
        "physical INT96"
        (fromList @UTCTime [])
        (Schema.emptyColumnForType (Just i96))
    assertEqual
        "nullable INT96"
        (fromList @(Maybe UTCTime) [])
        (Schema.emptyNullableColumnForType (Just i96))
    assertEqual
        "empty leaf column types"
        ( fromColumns
            [ ("i96", fromList @UTCTime [])
            , ("nullable", fromList @(Maybe UTCTime) [])
            , ("timestamp", fromList @UTCTime [])
            , ("decimal32", fromList @Double [])
            , ("decimal64", fromList @Double [])
            , ("invalid32", fromList @Int32 [])
            , ("invalid64", fromList @Int64 [])
            ]
        )
        df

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

snappySizeValidation :: Test
snappySizeValidation = TestCase $ do
    let run cap bytes = Decompress.decompressData cap (Thrift.SNAPPY Pinch.enum) (BS.pack bytes)
    r <-
        try (run 1024 [0x80, 0x80, 0x80, 0x80, 0x10]) ::
            IO (Either IOException (Maybe BS.ByteString))
    case r of
        Left e -> assertBool "invalid length" ("uncompressed length" `isInfixOf` show e)
        Right _ -> assertFailure "expected IOException"
    run 10 [200, 16] >>= assertEqual "oversized" Nothing
    run 1024 [1, 0, 65] >>= assertEqual "valid" (Just "A")

tests :: Test
tests =
    TestList
        [ TestLabel "Snappy size validation" snappySizeValidation
        , TestLabel "dotted column names project by full name" dottedColumnNames
        , TestLabel "leaf names handle separator edge cases" leafOfEdgeCases
        , TestLabel "modular reader resolves projection aliases" modularReaderProjection
        , TestLabel
            "modular reader ignores dictionary sentinels"
            modularReaderDictionaryOffset
        , TestLabel
            "modular reader prunes signed integer disjunctions"
            modularReaderDisjunction
        , TestLabel "statistics comparison boundaries" pruningBoundaries
        , TestLabel "predicate pruning agrees with eager filtering" pruningOracle
        , TestLabel "ReaderIO applicative sequencing" readerIOApplicativeOrder
        , TestLabel "reader validates plans and ranges" readerValidation
        , TestLabel
            "empty columns use observed nullability"
            emptyColumnsUseObservedNullability
        , TestLabel "empty schema uses physical and logical types" emptySchemaTypes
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
            "parallel and sequential reads agree on fixture files"
            testParallelSequentialAllDataFiles
        , TestLabel "selectedRows agrees with eager selection" selectedRowsOracle
        , TestLabel "large single row group splits at pages" largeRowGroupSplits
        , TestLabel "dictionary-encoded V2 chunk splits and decodes" dictionaryV2Splits
        , TestLabel "INT96 preserves fractional seconds" int96FractionalSeconds
        , TestLabel "legacy converted types resolve reader layouts" legacyConvertedLayouts
        , TestLabel "list levels distinguish nulls and empty lists" listDefinitionLevels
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

-- | Compare parallel and sequential reads of the checked-in fixtures.
testParallelSequentialAllDataFiles :: Test
testParallelSequentialAllDataFiles = TestCase $ do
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
            gotPar <- readParquetFile defaultParquetReadOptions{parallel = True} path
            gotSeq <- readParquetFile defaultParquetReadOptions{parallel = False} path
            assertEqual name gotSeq gotPar
        )
        files

selectedRowsOracle :: Test
selectedRowsOracle = TestCase $ withManyRowGroups $ \out -> do
    let shards = out <> "-part-*.parquet"
    writeParquetWithOptions
        tinyWriteOpts{maxRowsPerFile = Just 1000}
        shards
        manyRowGroupsFrame
    metadata <- readMetadataFromPath out
    assertBool
        "fixture has multiple row groups"
        (Prelude.length (unField metadata.row_groups) > 1)
    let predicate = (col @Int "n" .==. lit (-3000)) .||. (col @Int "n" .==. lit 11000)
        sources =
            [ ("file", readParquetWithOpts, out)
            , ("shards", readParquetFilesWithOpts, shards)
            ]
    forM_ sources $ \(source, readWith, path) -> do
        full <- readWith defaultParquetReadOptions path
        forM_ [True, False] $ \parallel -> do
            let opts = defaultParquetReadOptions{parallel = parallel}
                label = source <> " parallel=" <> show parallel <> ": "
                check name options indices eager = do
                    got <- readWith options{selectedRows = Just indices} path
                    assertEqual (label <> name) (DS.selectRows (VU.toList indices) eager) got
                ranged = opts{rowRange = Just (700, 2300)}
                emptyRange = (100, 100)
            check "unsorted duplicates" opts (VU.fromList [2501, 0, 1002, 2501]) full
            check "empty selection" opts VU.empty full
            check "empty range and selection" opts{rowRange = Just emptyRange} VU.empty full
            check
                "range then indices"
                ranged
                (VU.fromList [1450, 0, 1450])
                (range (700, 2300) full)
            check
                "predicate then indices"
                opts{predicate = Just predicate}
                (VU.fromList [1, 0, 1])
                (DS.filter predicate full)
            when (source == "file") $ do
                emptyProj <-
                    readWith
                        opts{selectedColumns = Just [], selectedRows = Just (VU.singleton 0)}
                        path
                assertEqual
                    (label <> "0-col projection with selectedRows")
                    (DS.select [] full)
                    emptyProj
            forM_ [(Nothing, 3000), (Just emptyRange, 0)] $ \(rowRange, nRows) ->
                forM_ [-1, nRows] $ \i -> do
                    let invalid = opts{rowRange = rowRange, selectedRows = Just (VU.singleton i)}
                    result <- try @SomeException (readWith invalid path)
                    case result of
                        Left _ -> pure ()
                        Right _ ->
                            assertFailure (label <> "accepted index " <> show i <> " in " <> show rowRange)

largeRowGroupSplits :: Test
largeRowGroupSplits = TestCase $ withSystemTempDirectory "dfpq-split" $ \dir -> do
    let out = dir </> "pages.parquet"
        rows = [0 .. 559999 :: Int64]
        df =
            fromColumns
                [ ("n", fromList rows)
                , ("nullable", fromList [if i `mod` 32 == 0 then Nothing else Just i | i <- rows])
                , ("flag", fromList (map even rows))
                ]
        opts = defaultParquetReadOptions
    writeParquetWithOptions
        defaultParquetWriteOptions
            { pageSize = 256 * 1024
            , compressionCodec = Thrift.UNCOMPRESSED Pinch.enum
            }
        out
        df
    metadata <- readMetadataFromPath out
    assertEqual "one row group" 1 (Prelude.length (unField metadata.row_groups))
    let plan = buildReadPlan opts metadata
        isParsed slice = case Reader.pages slice of
            Reader.ParsedSlice _ headers -> not (VB.null headers)
            Reader.RawSlice _ _ -> False
    withMMappedFile out $ \bytes -> do
        split <- splitLargeChunksAtPages bytes plan
        forM_ ["n", "nullable"] $ \name -> do
            let parts = [col.slices | col <- VB.toList split.columnPlans, col.columnName == name]
            assertBool
                (T.unpack name <> " splits into parsed pages")
                ( case parts of
                    [slices] -> VB.length slices > 1 && VB.all isParsed slices
                    _ -> False
                )
        case VB.toList (VB.head plan.columnPlans).slices of
            [original] -> case original.pages of
                Reader.RawSlice Nothing dataRange -> do
                    let corrupt = VS.modify (\v -> VSM.write v (fromInteger dataRange.offset) 0) bytes
                    fallback <- splitLargeChunksAtPages corrupt plan
                    assertEqual
                        "bad page header preserves the raw slice"
                        [original.pages]
                        (map Reader.pages (VB.toList (VB.head fallback.columnPlans).slices))
                _ -> assertFailure "expected a raw chunk without a dictionary"
            _ -> assertFailure "expected one unsplit chunk"
    parallel <- readParquetFile opts{parallel = True} out
    sequential <- readParquetFile opts{parallel = False} out
    assertEqual "sequential vs original" df sequential
    assertEqual "parallel vs sequential" sequential parallel

dictionaryV2Splits :: Test
dictionaryV2Splits = TestCase $ withSystemTempDirectory "dfpq-dict-v2" $ \dir -> do
    let out = dir </> "pages.parquet"
        corrupt = dir </> "trailing.parquet"
        opts = defaultParquetReadOptions
        slices :: Reader.ReadPlan -> VB.Vector Reader.PageSlice
        slices plan = (VB.head plan.columnPlans).slices
    expected <-
        writeDictionaryV2Fixture out (BS.singleton 2) (BS.singleton 2) BS.empty
    metadata <- readMetadataFromPath out
    let plan = buildReadPlan opts metadata
    withMMappedFile out $ \bytes -> do
        split <- splitLargeChunksAtPages bytes plan
        case VB.toList (slices split) of
            [first, second] -> case (first.pages, second.pages) of
                (Reader.ParsedSlice (Just dict) before, Reader.ParsedSlice later after) -> do
                    assertEqual
                        "first slice validates its unused dictionary"
                        Reader.PageDictionary
                        dict.pageKind
                    assertEqual
                        "first slice has two V2 pages"
                        [Reader.PageDataV2, Reader.PageDataV2]
                        (map Reader.pageKind (VB.toList before))
                    assertEqual
                        "second slice has a dictionary index page and a V2 page"
                        [Reader.PageData, Reader.PageDataV2]
                        (map Reader.pageKind (VB.toList after))
                    assertEqual
                        "second slice uses dictionary indices"
                        Reader.EncDict
                        (VB.head after).encoding
                    assertEqual "dictionary carried into second slice" (Just dict) later
                _ -> assertFailure "expected two parsed slices with a dictionary"
            _ -> assertFailure "expected two page-aligned slices"
    _ <- writeDictionaryV2Fixture corrupt BS.empty BS.empty (BS.singleton 0)
    forM_ [True, False] $ \parallel -> do
        let mode = "parallel=" <> show parallel
        assertEqual mode expected =<< readParquetFile opts{parallel = parallel} out
        result <- try @IOException (readParquetFile opts{parallel = parallel} corrupt)
        case result of
            Left err -> assertBool mode ("corrupt Parquet page" `isInfixOf` ioeGetErrorString err)
            Right _ -> assertFailure (mode <> " accepted a malformed trailing page")
    -- Bad width-0 V2 repetition/definition runs must be rejected.
    let badLvl = dir </> "bad-v2-lvl.parquet"
    forM_
        [ (BS.pack [2, 0], BS.empty)
        , (BS.singleton 4, BS.empty)
        , (BS.empty, BS.pack [2, 0])
        ]
        $ \(repB, defB) -> do
            _ <- writeDictionaryV2Fixture badLvl repB defB BS.empty
            res <- try @IOException (readParquetFile opts badLvl)
            case res of
                Left err ->
                    assertBool
                        "bad v2 level"
                        ("corrupt Parquet page" `isInfixOf` ioeGetErrorString err)
                Right _ -> assertFailure "accepted malformed width-0 V2 level run"

-- Four rows suffice to cross the byte threshold without a large row count.
writeDictionaryV2Fixture ::
    FilePath -> BS.ByteString -> BS.ByteString -> BS.ByteString -> IO DataFrame
writeDictionaryV2Fixture out repLvl defLvl trailing = do
    let half = sliceTargetBytes `div` 2
        plain val = strictBytes (BB.int32LE (fromIntegral (BS.length val)) <> BB.byteString val)
        page header payload = Pinch.encode Pinch.compactProtocol header <> payload
        base rows payload = WM.mkDataPageHeader rows (BS.length payload) (BS.length payload)
        v2With repB defB payload =
            let full = repB <> defB <> payload
             in page
                    (base 1 full)
                        { Thrift.ph_type = putField (Thrift.DATA_PAGE_V2 Pinch.enum)
                        , Thrift.ph_data_page_header = putField Nothing
                        , Thrift.ph_data_page_header_v2 =
                            putField (Just (v2Header (BS.length defB) (BS.length repB)))
                        }
                    full
        v2 = v2With BS.empty BS.empty
        v2Header defLen repLen =
            Thrift.DataPageHeaderV2
                (putField 1)
                (putField 0)
                (putField 1)
                (putField (Thrift.PLAIN Pinch.enum))
                (putField (fromIntegral defLen))
                (putField (fromIntegral repLen))
                (putField (Just False))
                (putField Nothing)
        dictPayload = plain "unused" <> plain "chosen"
        dict =
            page
                (base 2 dictPayload)
                    { Thrift.ph_type = putField (Thrift.DICTIONARY_PAGE Pinch.enum)
                    , Thrift.ph_data_page_header = putField Nothing
                    , Thrift.ph_dictionary_page_header = putField (Just dictHeader)
                    }
                dictPayload
        dictHeader =
            Thrift.DictionaryPageHeader
                (putField 2)
                (putField (Thrift.PLAIN Pinch.enum))
                (putField Nothing)
        -- Bit width 1, one RLE index, dictionary entry 1.
        indices = BS.pack [1, 2, 1]
        dictEncoding = Thrift.RLE_DICTIONARY Pinch.enum
        dictBase = base 1 indices
        dictPage =
            page
                dictBase
                    { Thrift.ph_data_page_header =
                        putField (setEncoding <$> unField dictBase.ph_data_page_header)
                    }
                indices
        setEncoding hdr = hdr{Thrift.dph_encoding = putField dictEncoding}
        pages =
            [ dict
            , v2 (plain (BS.replicate half 97))
            , v2 (plain (BS.replicate half 98))
            , dictPage
            , v2With repLvl defLvl (plain "end")
            , trailing
            ]
        size = sum (map BS.length pages)
        phys = Thrift.BYTE_ARRAY Pinch.enum
        chunk =
            WM.mkColumnChunk
                (Thrift.UNCOMPRESSED Pinch.enum)
                phys
                "text"
                4
                size
                (fromIntegral size)
                4
        patch cmd =
            cmd
                { Thrift.cmd_dictionary_page_offset = putField (Just 4)
                , Thrift.cmd_data_page_offset = putField (4 + fromIntegral (BS.length dict))
                , Thrift.cmd_encodings = putField (dictEncoding : unField cmd.cmd_encodings)
                }
        rowGroup =
            WM.mkRowGroup
                [chunk{Thrift.cc_meta_data = putField (patch <$> unField chunk.cc_meta_data)}]
                (fromIntegral size)
                (fromIntegral size)
                4
        schema =
            [ WM.rootSchemaElement 1
            , WM.mkSchemaElem "text" phys False (Just (Thrift.UTF8 Pinch.enum)) Nothing
            ]
    withWritableBinaryFile out $ \output -> do
        buffer <- stToIO (mallocBuffer (4 + size))
        mapM_ (writeByteString buffer) (WM.magic : pages)
        flushBufferToFile output buffer
        WM.writeFooter output schema 4 [rowGroup] []
    pure
        ( fromColumns
            [ ("text", fromList [T.replicate half "a", T.replicate half "b", "chosen", "end"])
            ]
        )

int96FractionalSeconds :: Test
int96FractionalSeconds = TestCase $ do
    let time = UTCTime (fromGregorian 2024 2 29) (picosecondsToDiffTime 86399123456789000)
    assertEqual "123456789 ns" time (int96ToUTCTime (utcTimeToInt96 time))

legacyConvertedLayouts :: Test
legacyConvertedLayouts = TestCase $ do
    let schemaElement name =
            Thrift.SchemaElement
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField name)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
        leaf name physical converted scale precision =
            (schemaElement name)
                { Thrift.schematype = putField (Just physical)
                , Thrift.repetition_type = putField (Just (Thrift.REQUIRED Pinch.enum))
                , Thrift.converted_type = putField (Just converted)
                , Thrift.scale = putField scale
                , Thrift.precision = putField precision
                }
        i32 = Thrift.INT32 Pinch.enum
        i64 = Thrift.INT64 Pinch.enum
        decimal = Thrift.DECIMAL Pinch.enum
        schema =
            [ (schemaElement "schema"){Thrift.num_children = putField (Just 4)}
            , leaf "decimal32" i32 decimal (Just 2) (Just 9)
            , leaf "decimal64" i64 decimal Nothing (Just 18)
            , leaf "millis" i64 (Thrift.TIMESTAMP_MILLIS Pinch.enum) Nothing Nothing
            , leaf "micros" i64 (Thrift.TIMESTAMP_MICROS Pinch.enum) Nothing Nothing
            ]
        metadata =
            Thrift.FileMetadata
                (putField 1)
                (putField schema)
                (putField 0)
                (putField [])
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
                (putField Nothing)
        plan = buildReadPlan defaultParquetReadOptions metadata
    case map Reader.layout (VB.toList plan.columnPlans) of
        [ Reader.FixedColumn (Reader.FixedDecimal32 scale32)
            , Reader.FixedColumn (Reader.FixedDecimal64 scale64)
            , Reader.FixedColumn (Reader.FixedTimestamp millis millisPs)
            , Reader.FixedColumn (Reader.FixedTimestamp micros microsPs)
            ] -> do
                assertEqual "explicit decimal divisor" 100 scale32
                assertEqual "omitted decimal scale defaults to zero" 1 scale64
                assertEqual "millisecond units" (1000, 1000000000) (millis, millisPs)
                assertEqual "microsecond units" (1000000, 1000000) (micros, microsPs)
        _ -> assertFailure "expected decimal32, decimal64, and two timestamp layouts"

listDefinitionLevels :: Test
listDefinitionLevels = TestCase $ do
    let single def1 maxDef defs = Levels.stitchList def1 maxDef (reps defs) (VU.fromList defs) values
        nested def1 def2 maxDef defs = Levels.stitchList2 def1 def2 maxDef (reps defs) (VU.fromList defs) values
        reps defs = VU.replicate (Prelude.length defs) 0
        values = VB.singleton (42 :: Int)
        required = [Just [], Just [Nothing], Just [Just 42]]
        requiredNested =
            [ Just []
            , Just [Nothing]
            , Just [Just []]
            , Just [Just [Nothing]]
            , Just [Just [Just 42]]
            ]
    assertEqual "optional list" (Nothing : required) (single 2 3 [0 .. 3])
    assertEqual "required list cannot be null" required (single 1 2 [0 .. 2])
    assertEqual
        "optional outer list"
        (Nothing : requiredNested)
        (nested 2 4 5 [0 .. 5])
    assertEqual
        "required outer list cannot be null"
        requiredNested
        (nested 1 3 4 [0 .. 4])

main :: IO ()
main = do
    result <- runTestTT tests
    if failures result > 0 || errors result > 0
        then Exit.exitFailure
        else Exit.exitSuccess
