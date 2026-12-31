{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.Parquet (
    -- * Reading
    readParquet,
    readParquetWithOpts,
    readParquetFiles,
    readParquetFilesWithOpts,

    -- * Writing
    writeParquet,
    writeParquetWithOptions,

    -- * Options
    ParquetReadOptions (..),
    defaultParquetReadOptions,
    ParquetWriteOptions (..),
    WriterStrategy (..),
    defaultParquetWriteOptions,

    -- * File metadata
    parseFileMetadata,
    readMetadataFromPath,
    readMetadataFromHandle,
    columnChunksForAll,

    -- * Schema description
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,

    -- * Decoding
    parseParquetWithOpts,
    parseColumnChunks,
    getNonNullableColumn,
    getNullableColumn,
    getRepeatedColumn,
    applyDescLogicalType,
    applyLogicalType,
    nativeTypeHints,
    restoreNativeType,

    -- * Applying read options to a decoded frame
    applyReadOptions,
    applyPredicate,
    applySelectedColumns,
    applyRowRange,
    applySelectedRows,
    applySafeRead,

    -- * Data sources
    RandomAccess (..),
    ReaderIO (runReaderIO),
    FileBufferedOrSeekable,
    ForceNonSeekable,
    withFileBufferedOrSeekable,
    _readParquetWithOpts,
    readParquetWithMetadata,
    FileMetadata,
) where

import Control.Concurrent (getNumCapabilities)
import Control.Concurrent.Async (replicateConcurrently_)
import Control.Exception (throw)
import Control.Monad
import Control.Monad.IO.Class (MonadIO (..))
import Control.Monad.ST (stToIO)
import Data.Bits (Bits (shiftL), (.|.))
import qualified Data.ByteString as BS
import Data.Either (fromRight)
import Data.Functor ((<&>))
import Data.IORef (atomicModifyIORef', newIORef)
import Data.Int (Int32, Int64)
import qualified Data.IntMap.Strict as IM
import qualified Data.IntSet as IS
import qualified Data.List as L
import qualified Data.Map as Map
import Data.Maybe (fromJust, fromMaybe, isJust, isNothing)
import qualified Data.Text as T
import Data.Time.Calendar (Day (ModifiedJulianDay))
import Data.Time.Clock (UTCTime (UTCTime), picosecondsToDiffTime)
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as Vector
import qualified Data.Vector.Mutable as MVector
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.Expression.Operators ((.&&.))
import DataFrame.IO.Parquet.Dictionary (
    DictVals,
    dictDouble,
    dictFloat,
    dictInt32,
    dictInt64,
    word32At,
    word64At,
 )
import DataFrame.IO.Parquet.Page (
    PageDecoder,
    UnboxedPageDecoder,
    appendNullableStringPageIO,
    appendStringPageIO,
    boolDecoder,
    byteArrayDecoder,
    decodeByteArrayChunk,
    decodeChunkAtSortedRows,
    decodeRequiredNumericInto,
    doubleDecoder,
    fixedLenByteArrayDecoder,
    floatDecoder,
    foldColumnDataPagesM,
    foldColumnPagesM,
    int32Decoder,
    int64Decoder,
    int96Decoder,
 )
import DataFrame.IO.Parquet.Seeking (
    FileBufferedOrSeekable (..),
    ForceNonSeekable,
    withFileBufferedOrSeekable,
 )
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk (..),
    ColumnMetaData (..),
    DecimalType (..),
    FileMetadata (..),
    KeyValue (..),
    LogicalType (..),
    RowGroup (..),
    Statistics (..),
    ThriftType (..),
    TimeUnit (..),
    TimestampType (..),
    unField,
 )
import DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    foldNonNullable,
    foldNonNullableUnboxed,
    foldNullable,
    foldNullableUnboxed,
    foldRepeated,
    foldRepeatedUnboxed,
    generateColumnDescriptions,
    getColumnNames,
 )
import DataFrame.IO.Parquet.Writer (
    ParquetWriteOptions (..),
    WriterStrategy (..),
    defaultParquetWriteOptions,
    nativeTypeKeyPrefix,
    writeParquet,
    writeParquetWithOptions,
 )
import DataFrame.IO.Utils.RandomAccess (
    ChunkBuffer (..),
    RandomAccess (..),
    Range (Range),
    ReaderIO (runReaderIO),
 )
import DataFrame.Internal.Column (Column, Columnable, TypedColumn (TColumn))
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.Column.Builder (
    concatColumns,
    freezeTextChunk,
    mergeTextChunks,
    newTextBuilder,
 )
import DataFrame.Internal.DataFrame (DataFrame (..))
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (binaryId),
    Expr (..),
    UnOpId (..),
    UnaryOp (unaryId),
    builtinOf,
    getColumns,
    normalize,
 )
import DataFrame.Internal.Expression.Intervals (
    IntervalSet (..),
    fromRange,
    intersectIntervals,
    intervalValToInt,
    isEmptyIntervals,
 )
import DataFrame.Internal.Interpreter (interpret)
import qualified DataFrame.Operations.Subset as DS
import DataFrame.Schema (
    Schema (..),
    SchemaType,
    makeSchema,
    schemaType,
 )
import GHC.Float (castWord32ToFloat, castWord64ToDouble)
import qualified Pinch
import System.Directory (doesDirectoryExist)
import System.FilePath ((</>))
import System.FilePath.Glob (glob)
import System.IO (IOMode (ReadMode))
import Type.Reflection (Typeable, typeRep)

-- | Options for reading Parquet data.
data ParquetReadOptions = ParquetReadOptions
    { selectedColumns :: Maybe [T.Text]
    -- ^ Columns to keep in the final dataframe.
    , predicate :: Maybe (Expr Bool)
    -- ^ Optional row filter expression applied before projection.
    , rowRange :: Maybe (Int, Int)
    -- ^ Optional row slice @(start, end)@, start-inclusive, end-exclusive.
    , selectedRows :: Maybe (VU.Vector Int)
    -- ^ Optional global row indices (0-based) for page skipping.
    , safeColumns :: Bool
    -- ^ Promote every column to OptionalColumn after read.
    , widenIntegers :: Bool
    -- ^ Decode INT32 and INT64 columns as 'Int'.
    , parallel :: Bool
    -- ^ Decode row groups concurrently using every RTS capability.
    }
    deriving (Show)

-- | Default Parquet read options.
defaultParquetReadOptions :: ParquetReadOptions
defaultParquetReadOptions =
    ParquetReadOptions
        { selectedColumns = Nothing
        , predicate = Nothing
        , rowRange = Nothing
        , selectedRows = Nothing
        , safeColumns = False
        , widenIntegers = False
        , parallel = True
        }

-- | Read a parquet file from path and load it into a dataframe.
readParquet :: FilePath -> IO DataFrame
readParquet = readParquetWithOpts defaultParquetReadOptions

-- | Read a Parquet file using explicit read options.
readParquetWithOpts :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetWithOpts = _readParquetWithOpts Nothing

-- | Internal entry point used by tests to force non-seekable mode.
_readParquetWithOpts ::
    ForceNonSeekable -> ParquetReadOptions -> FilePath -> IO DataFrame
_readParquetWithOpts extraConfig opts path = do
    metadata <-
        withFileBufferedOrSeekable
            extraConfig
            path
            ReadMode
            (runReaderIO parseFileMetadata)
    readParquetWithMetadata extraConfig metadata opts path

-- | Read a Parquet file whose footer has already been parsed.
readParquetWithMetadata ::
    ForceNonSeekable ->
    FileMetadata ->
    ParquetReadOptions ->
    FilePath ->
    IO DataFrame
readParquetWithMetadata extraConfig metadata opts path = do
    caps <- getNumCapabilities
    let nRowGroups = length (unField metadata.row_groups)
    case selectedRows opts of
        Just selRows
            | extraConfig /= Just True ->
                decodeColumnsAtGlobalRows
                    (if parallel opts then max 1 caps else 1)
                    opts{selectedRows = Nothing}
                    path
                    metadata
                    (planColumns opts metadata)
                    selRows
        _ ->
            if extraConfig /= Just True
                && ( (parallel opts && nRowGroups > 1)
                        || (nRowGroups >= 1 && (isJust (rowRange opts) || isJust (predicate opts)))
                   )
                then
                    decodeRowGroupsParallel
                        (if parallel opts then max 1 caps else 1)
                        opts
                        path
                        metadata
                else withFileBufferedOrSeekable extraConfig path ReadMode $ \file ->
                    runReaderIO (parseParquetWithOpts opts) file

-- | Decode groups in parallel, filtering on cheap columns before projection.
decodeRowGroupsParallel ::
    Int -> ParquetReadOptions -> FilePath -> FileMetadata -> IO DataFrame
decodeRowGroupsParallel caps opts0 path metadata = do
    let plan = planColumns opts0 metadata
        allRowGroupRows =
            map (fromIntegral . unField . rg_num_rows) (unField metadata.row_groups)
        allOffsets = scanl (+) 0 allRowGroupRows
        -- Row groups whose statistics rule out the predicate are skipped.
        statsGroupsRaw =
            [ g
            | (g, rg) <- zip [0 ..] (unField metadata.row_groups)
            , maybe True (rowGroupMayMatch metadata rg) (predicate opts0)
            ]
        -- Narrow to overlapping groups; clear rowRange on exact boundaries.
        (statsGroups, optsEff) = case rowRange opts0 of
            Nothing -> (statsGroupsRaw, opts0)
            Just (s, e) ->
                let overlapping =
                        [ g
                        | g <- statsGroupsRaw
                        , let off = allOffsets !! g
                              n = allRowGroupRows !! g
                        , off < e && off + n > s
                        ]
                    exactMatch = case overlapping of
                        [] -> False
                        (g0 : _) ->
                            let gLast = last overlapping
                             in s == allOffsets !! g0
                                    && e == allOffsets !! gLast + allRowGroupRows !! gLast
                 in (overlapping, if exactMatch then opts0{rowRange = Nothing} else opts0)
    if null statsGroups
        then
            decodeBulkGroups
                caps
                opts0{rowRange = Just (0, 0), predicate = Nothing, selectedRows = Nothing}
                path
                metadata
                plan
                (take 1 [0 .. length allRowGroupRows - 1])
        else case tryPlanTwoPhase optsEff metadata plan statsGroups of
            Just (phase1Cols, phase1Conjs, deferredCols, deferredConjs) -> do
                phase1Df <-
                    decodeBulkGroups
                        caps
                        optsEff{selectedColumns = Just phase1Cols, predicate = Nothing}
                        path
                        metadata
                        ( planColumns
                            optsEff{selectedColumns = Just phase1Cols, predicate = Nothing}
                            metadata
                        )
                        statsGroups
                let phase1Pred = L.foldl1' (.&&.) phase1Conjs
                    keptLocalIdxs = evalMaskIndices phase1Pred phase1Df
                    totalKeptRows = fst (dataframeDimensions phase1Df)
                if VU.null keptLocalIdxs
                    then do
                        emptyDeferred <-
                            decodeColumnsAtGlobalRows
                                caps
                                optsEff
                                    { selectedColumns = Just deferredCols
                                    , predicate = Nothing
                                    , selectedRows = Nothing
                                    }
                                path
                                metadata
                                ( planColumns
                                    optsEff{selectedColumns = Just deferredCols, predicate = Nothing}
                                    metadata
                                )
                                VU.empty
                        let phase1Empty =
                                phase1Df
                                    { columns = DI.gatherColumnsPar VU.empty (columns phase1Df)
                                    , dataframeDimensions = (0, snd (dataframeDimensions phase1Df))
                                    }
                        pure
                            ( applySafeRead optsEff
                                . applySelectedColumns optsEff
                                $ combineSubFrames (planNames plan) 0 phase1Empty emptyDeferred
                            )
                    else
                        if VU.length keptLocalIdxs * 20 <= totalKeptRows
                            then do
                                let phase1Filtered =
                                        phase1Df
                                            { columns = DI.gatherColumnsPar keptLocalIdxs (columns phase1Df)
                                            , dataframeDimensions =
                                                (VU.length keptLocalIdxs, snd (dataframeDimensions phase1Df))
                                            }
                                    globalIdxs =
                                        mapKeptToGlobal statsGroups allRowGroupRows allOffsets keptLocalIdxs
                                deferredDf <-
                                    decodeColumnsAtGlobalRows
                                        caps
                                        optsEff
                                            { selectedColumns = Just deferredCols
                                            , predicate = Nothing
                                            , selectedRows = Nothing
                                            }
                                        path
                                        metadata
                                        ( planColumns
                                            optsEff{selectedColumns = Just deferredCols, predicate = Nothing}
                                            metadata
                                        )
                                        globalIdxs
                                let combined =
                                        combineSubFrames
                                            (planNames plan)
                                            (VU.length keptLocalIdxs)
                                            phase1Filtered
                                            deferredDf
                                    afterDeferred =
                                        if null deferredConjs
                                            then combined
                                            else DS.filter (L.foldl1' (.&&.) deferredConjs) combined
                                pure (applySafeRead optsEff (applySelectedColumns optsEff afterDeferred))
                            else do
                                -- Bulk-decode when over half the rows survive.
                                deferredBulk <-
                                    decodeBulkGroups
                                        caps
                                        optsEff{selectedColumns = Just deferredCols, predicate = Nothing}
                                        path
                                        metadata
                                        ( planColumns
                                            optsEff{selectedColumns = Just deferredCols, predicate = Nothing}
                                            metadata
                                        )
                                        statsGroups
                                let combinedFull =
                                        combineSubFrames (planNames plan) totalKeptRows phase1Df deferredBulk
                                    gatheredPhase1 =
                                        combinedFull
                                            { columns = DI.gatherColumnsPar keptLocalIdxs (columns combinedFull)
                                            , dataframeDimensions =
                                                (VU.length keptLocalIdxs, snd (dataframeDimensions combinedFull))
                                            }
                                    afterDeferred =
                                        if null deferredConjs
                                            then gatheredPhase1
                                            else DS.filter (L.foldl1' (.&&.) deferredConjs) gatheredPhase1
                                pure (applySafeRead optsEff (applySelectedColumns optsEff afterDeferred))
            Nothing ->
                decodeBulkGroups caps optsEff path metadata plan statsGroups

-- | Split cheap first-phase conjuncts from expensive deferred columns.
tryPlanTwoPhase ::
    ParquetReadOptions ->
    FileMetadata ->
    ColumnPlan ->
    [Int] ->
    Maybe ([T.Text], [Expr Bool], [T.Text], [Expr Bool])
tryPlanTwoPhase opts metadata plan statsGroups
    | not (isNothing (rowRange opts) && isNothing (selectedRows opts)) = Nothing
    | null statsGroups = Nothing
    | otherwise = do
        predExpr <- predicate opts
        let allSchemaNames = getColumnNames (drop 1 (unField metadata.schema))
            conjs = splitConjuncts predExpr
            chunkBytes cc = case unField (cc_meta_data cc) of
                Just m -> fromIntegral (unField (cmd_total_compressed_size m)) :: Int
                Nothing -> 0
            colCostMap =
                Map.fromList
                    [ (nm, sum [chunkBytes (cs !! g) | g <- statsGroups])
                    | (nm, cs) <- zip (planNames plan) (planChunks plan)
                    ]
            resolveName req =
                fromMaybe req (L.find (columnMatches allSchemaNames req) (planNames plan))
            conjCols c = L.nub (map resolveName (getColumns c))
            conjCost c = sum [Map.findWithDefault 0 nm colCostMap | nm <- conjCols c]
            sortedConjs = L.sortOn conjCost conjs
        case sortedConjs of
            [] -> Nothing
            (firstC : restC) ->
                let !c0Cost = conjCost firstC
                    !budget = max (2 * 1024 * 1024) (c0Cost * 2)
                    pickCheap !accCols !accConjs [] = (L.nub accCols, reverse accConjs, [])
                    pickCheap !accCols !accConjs (c : cs) =
                        let newCols = L.nub (accCols ++ conjCols c)
                            newCost = sum [Map.findWithDefault 0 nm colCostMap | nm <- newCols]
                         in if newCost <= budget
                                then pickCheap newCols (c : accConjs) cs
                                else (L.nub accCols, reverse accConjs, c : cs)
                    (p1ColsRaw, p1Conjs, defConjs) =
                        pickCheap (conjCols firstC) [firstC] restC
                    -- Preserve schema order for both column subsets.
                    p1Cols = [nm | nm <- planNames plan, nm `elem` p1ColsRaw]
                    defCols = [nm | nm <- planNames plan, nm `notElem` p1Cols]
                    !p1Bytes = sum [Map.findWithDefault 0 nm colCostMap | nm <- p1Cols]
                    !defBytes = sum [Map.findWithDefault 0 nm colCostMap | nm <- defCols]
                 in if not (null p1Cols)
                        && not (null defCols)
                        && defBytes > max (1024 * 1024) p1Bytes
                        then Just (p1Cols, p1Conjs, defCols, defConjs)
                        else Nothing

splitConjuncts :: Expr Bool -> [Expr Bool]
splitConjuncts (Binary op (l :: Expr lt) (r :: Expr rt))
    | Just BAnd <- builtinOf (binaryId op)
    , Just Refl <- testEquality (typeRep @lt) (typeRep @Bool)
    , Just Refl <- testEquality (typeRep @rt) (typeRep @Bool) =
        splitConjuncts l ++ splitConjuncts r
splitConjuncts e = [e]

evalMaskIndices :: Expr Bool -> DataFrame -> VU.Vector Int
evalMaskIndices expr df =
    let (TColumn col') = case interpret @Bool df (normalize expr) of
            Left e -> throw e
            Right c -> c
     in case DI.viewBitColumn col' of
            Just (DI.AllValid, bs) ->
                DI.maskIndices (DI.unpackBitSliceToBools bs)
            _ -> case DI.findIndices id col' of
                Right ixs -> ixs
                Left e -> throw e

-- | Map offsets in concatenated @statsGroups@ to global file row indices.
mapKeptToGlobal :: [Int] -> [Int] -> [Int] -> VU.Vector Int -> VU.Vector Int
mapKeptToGlobal statsGroups allRgRows allOffsets localIdxs =
    let rgLens = VU.fromList [allRgRows !! g | g <- statsGroups]
        rgGlobalStarts = VU.fromList [allOffsets !! g | g <- statsGroups]
        rgLocalStarts = VU.prescanl' (+) 0 rgLens
        !nKept = VU.length rgLens
        !n = VU.length localIdxs
     in VU.create $ do
            out <- VUM.unsafeNew n
            let go !_ !i | i >= n = pure ()
                go !rgCursor !i = do
                    let !loc = VU.unsafeIndex localIdxs i
                        advanceRg !r
                            | r + 1 < nKept
                                && loc >= VU.unsafeIndex rgLocalStarts r + VU.unsafeIndex rgLens r =
                                advanceRg (r + 1)
                            | otherwise = r
                        !r' = advanceRg rgCursor
                        !withinRg = loc - VU.unsafeIndex rgLocalStarts r'
                    VUM.unsafeWrite out i (VU.unsafeIndex rgGlobalStarts r' + withinRg)
                    go r' (i + 1)
            go 0 0
            pure out

combineSubFrames :: [T.Text] -> Int -> DataFrame -> DataFrame -> DataFrame
combineSubFrames orderedNames nRowsOut dfA dfB =
    let lookupCol nm = case Map.lookup nm (columnIndices dfA) of
            Just idx -> columns dfA Vector.! idx
            Nothing -> case Map.lookup nm (columnIndices dfB) of
                Just idx -> columns dfB Vector.! idx
                Nothing -> error ("combineSubFrames: missing column " ++ T.unpack nm)
        cols = map lookupCol orderedNames
        idxs = Map.fromList (zip orderedNames [0 ..])
     in DataFrame
            (Vector.fromListN (length cols) cols)
            idxs
            (nRowsOut, length cols)

-- | Decode global 0-based rows in parallel, skipping unneeded pages.
decodeColumnsAtGlobalRows ::
    Int ->
    ParquetReadOptions ->
    FilePath ->
    FileMetadata ->
    ColumnPlan ->
    VU.Vector Int ->
    IO DataFrame
decodeColumnsAtGlobalRows caps opts path metadata plan wantedRows = do
    let allRowGroupRows =
            map (fromIntegral . unField . rg_num_rows) (unField metadata.row_groups)
        allOffsets = scanl (+) 0 allRowGroupRows
        !totalFileRows = sum allRowGroupRows
        validWanted = VU.filter (\r -> r >= 0 && r < totalFileRows) wantedRows
        isAsc =
            VU.length validWanted <= 1
                || VU.and (VU.zipWith (<) validWanted (VU.tail validWanted))
        (sortedUnique, restorePerm)
            | isAsc = (validWanted, Nothing)
            | otherwise =
                let uniqList = IS.toAscList (IS.fromList (VU.toList validWanted))
                    uniqVec = VU.fromList uniqList
                    posMap = IM.fromList (zip uniqList [0 ..])
                    perm = VU.map (posMap IM.!) validWanted
                 in (uniqVec, Just perm)
        -- Partition sortedUnique into per-row-group local sorted slices.
        rgSlices =
            [ (g, rgLen, localSlice)
            | (g, rgStart, rgLen) <- zip3 [0 ..] allOffsets allRowGroupRows
            , let localSlice =
                    VU.map (subtract rgStart)
                        . VU.takeWhile (< rgStart + rgLen)
                        . VU.dropWhile (< rgStart)
                        $ sortedUnique
            , not (VU.null localSlice)
            ]
        descs = Vector.fromList (planDescs plan)
        nCols = Vector.length descs
    if null rgSlices
        then do
            -- Produce an empty 0-row DataFrame with exact column types.
            decodeBulkGroups
                caps
                opts{rowRange = Just (0, 0), predicate = Nothing, selectedRows = Nothing}
                path
                metadata
                plan
                (take 1 [0 .. length allRowGroupRows - 1])
        else do
            let keptGroups = [g | (g, _, _) <- rgSlices]
                rgRowCounts = Vector.fromList [len | (_, len, _) <- rgSlices]
                rgLocalVecs = Vector.fromList [sl | (_, _, sl) <- rgSlices]
                chunks =
                    Vector.fromList
                        [Vector.fromList [cs !! g | g <- keptGroups] | cs <- planChunks plan]
                nRg = Vector.length rgRowCounts
                nTasks = nCols * nRg
            results <- MVector.new nTasks
            counter <- newIORef (0 :: Int)
            let worker = withFileBufferedOrSeekable Nothing path ReadMode $ \file ->
                    let loop = do
                            t <- atomicModifyIORef' counter (\n -> (n + 1, n))
                            when (t < nTasks) $ do
                                let (r, c) = t `divMod` nCols
                                    desc = descs Vector.! c
                                    chunk = chunks Vector.! c Vector.! r
                                    rgN = rgRowCounts Vector.! r
                                    locRows = rgLocalVecs Vector.! r
                                    (base, len) = chunkRange chunk
                                bytes <- runReaderIO (readBytes (Range base len)) file
                                let buffer = ChunkBuffer base bytes
                                mCol <- runReaderIO (decodeChunkAtSortedRows rgN locRows desc chunk) buffer
                                col <- case mCol of
                                    Just sc -> pure sc
                                    Nothing ->
                                        DI.atIndicesStable locRows
                                            <$> runReaderIO (parseColumnChunks rgN [chunk] desc) buffer
                                MVector.write results (c * nRg + r) col
                                loop
                     in loop
            replicateConcurrently_ (max 1 (min caps nTasks)) worker
            rawCols <-
                forM [0 .. nCols - 1] $ \c ->
                    concatColumns <$> forM [0 .. nRg - 1] (\r -> MVector.read results (c * nRg + r))
            let assembled =
                    assembleDataFrame
                        opts{rowRange = Nothing, predicate = Nothing, selectedRows = Nothing}
                        (VU.length sortedUnique)
                        metadata
                        plan
                        rawCols
                reordered = case restorePerm of
                    Nothing -> assembled
                    Just perm ->
                        assembled
                            { columns = DI.gatherColumnsPar perm (columns assembled)
                            , dataframeDimensions =
                                (VU.length perm, snd (dataframeDimensions assembled))
                            }
            pure (applyReadOptions opts{selectedRows = Nothing} reordered)

-- | Bulk parallel decode of a pre-selected list of row group indices.
decodeBulkGroups ::
    Int ->
    ParquetReadOptions ->
    FilePath ->
    FileMetadata ->
    ColumnPlan ->
    [Int] ->
    IO DataFrame
decodeBulkGroups caps opts0 path metadata plan statsGroups = do
    let descs = Vector.fromList (planDescs plan)
        allRowGroupRows =
            map (fromIntegral . unField . rg_num_rows) (unField metadata.row_groups)
        allOffsets = scanl (+) 0 allRowGroupRows
        -- A row range only touches overlapping groups, then is rebased.
        (keptGroups, opts) = case rowRange opts0 of
            Nothing -> (statsGroups, opts0)
            Just (s, e) ->
                let groups =
                        [ g
                        | (g, off, n) <- zip3 [0 ..] allOffsets allRowGroupRows
                        , off < e
                        , off + n > s
                        ]
                    base = case groups of
                        [] -> 0
                        (g : _) -> allOffsets !! g
                 in (groups, opts0{rowRange = Just (s - base, e - base)})
        chunks =
            Vector.fromList
                [Vector.fromList [cs !! g | g <- keptGroups] | cs <- planChunks plan]
        rowGroupRows = Vector.fromList [allRowGroupRows !! g | g <- keptGroups]
        rowOffsets = Vector.prescanl' (+) 0 rowGroupRows
        totalRows = Vector.sum rowGroupRows
        nCols = Vector.length descs
        nRg = Vector.length rowGroupRows
        nTasks = nCols * nRg
        taskChunk t = let (r, c) = t `divMod` nCols in chunks Vector.! c Vector.! r
    sinks <-
        Vector.imapM
            (\c desc -> newSink (widenIntegers opts) totalRows (chunks Vector.! c) desc)
            descs
    results <- MVector.new nTasks
    counter <- newIORef (0 :: Int)
    -- Each worker owns a handle, so chunk reads run in parallel too.
    let worker = withFileBufferedOrSeekable Nothing path ReadMode $ \file ->
            let loop = do
                    t <- atomicModifyIORef' counter (\n -> (n + 1, n))
                    when (t < nTasks) $ do
                        let (r, c) = t `divMod` nCols
                            desc = descs Vector.! c
                            chunk = taskChunk t
                            (base, len) = chunkRange chunk
                        bytes <- runReaderIO (readBytes (Range base len)) file
                        let buffer = ChunkBuffer base bytes
                            into ::
                                forall a.
                                (VU.Unbox a) =>
                                (DictVals -> Maybe (VU.Vector a)) ->
                                (BS.ByteString -> Int -> a) ->
                                Int ->
                                VUM.IOVector a ->
                                IO ()
                            into pick plainAt width out =
                                void $
                                    runReaderIO
                                        ( decodeRequiredNumericInto
                                            pick
                                            plainAt
                                            width
                                            desc
                                            chunk
                                            out
                                            (rowOffsets Vector.! r)
                                        )
                                        buffer
                        case sinks Vector.! c of
                            SinkInt out width ->
                                if width == 4
                                    then into (fmap (VU.map fromIntegral) . dictInt32) plainIntFrom32 4 out
                                    else into (fmap (VU.map fromIntegral) . dictInt64) plainIntFrom64 8 out
                            SinkInt32 out -> into dictInt32 plainInt32 4 out
                            SinkInt64 out -> into dictInt64 plainInt64 8 out
                            SinkFloat out -> into dictFloat plainFloat 4 out
                            SinkDouble out -> into dictDouble plainDouble 8 out
                            SinkRows -> do
                                let rgN = rowGroupRows Vector.! r
                                col <-
                                    case (desc.maxRepetitionLevel, desc.colElementType) of
                                        (0, Just (BYTE_ARRAY _)) ->
                                            runReaderIO (decodeByteArrayChunk rgN desc chunk) buffer
                                        _ ->
                                            runReaderIO (parseColumnChunks rgN [chunk] desc) buffer
                                MVector.write results (c * nRg + r) col
                        loop
             in loop
    replicateConcurrently_ (max 1 (min caps nTasks)) worker
    cols <- forM [0 .. nCols - 1] $ \c -> case sinks Vector.! c of
        SinkInt out _ -> DI.fromUnboxedVector <$> VU.unsafeFreeze out
        SinkInt32 out -> DI.fromUnboxedVector <$> VU.unsafeFreeze out
        SinkInt64 out -> DI.fromUnboxedVector <$> VU.unsafeFreeze out
        SinkFloat out -> DI.fromUnboxedVector <$> VU.unsafeFreeze out
        SinkDouble out -> DI.fromUnboxedVector <$> VU.unsafeFreeze out
        SinkRows ->
            concatColumns
                <$> forM [0 .. nRg - 1] (\r -> MVector.read results (c * nRg + r))
    pure (assembleDataFrame opts totalRows metadata plan cols)

-- | Where a column's decoded values go.
data ColumnSink
    = -- | Widened integers; the width is the source's bytes per value.
      SinkInt !(VUM.IOVector Int) !Int
    | SinkInt32 !(VUM.IOVector Int32)
    | SinkInt64 !(VUM.IOVector Int64)
    | SinkFloat !(VUM.IOVector Float)
    | SinkDouble !(VUM.IOVector Double)
    | SinkRows

-- | True when every chunk reports @null_count == 0@.
chunksHaveZeroNulls :: Vector.Vector ColumnChunk -> Bool
chunksHaveZeroNulls ccs =
    not (Vector.null ccs) && Vector.all chunkZeroNulls ccs
  where
    chunkZeroNulls cc =
        case unField (cc_meta_data cc)
            >>= unField . cmd_statistics
            >>= unField . stats_null_count of
            Just 0 -> True
            _ -> False

newSink ::
    Bool -> Int -> Vector.Vector ColumnChunk -> ColumnDescription -> IO ColumnSink
newSink widen totalRows colChunks description
    | description.maxRepetitionLevel /= 0 = pure SinkRows
    | description.maxDefinitionLevel /= 0
        && not (description.maxDefinitionLevel == 1 && chunksHaveZeroNulls colChunks) =
        pure SinkRows
    | otherwise = case description.colElementType of
        Just (INT32 _)
            | widen -> (`SinkInt` 4) <$> VUM.unsafeNew totalRows
            | otherwise -> SinkInt32 <$> VUM.unsafeNew totalRows
        Just (INT64 _)
            | widen -> (`SinkInt` 8) <$> VUM.unsafeNew totalRows
            | otherwise -> SinkInt64 <$> VUM.unsafeNew totalRows
        Just (FLOAT _) -> SinkFloat <$> VUM.unsafeNew totalRows
        Just (DOUBLE _) -> SinkDouble <$> VUM.unsafeNew totalRows
        _ -> pure SinkRows

plainIntFrom32 :: BS.ByteString -> Int -> Int
plainIntFrom32 bs o = fromIntegral (fromIntegral (word32At bs o) :: Int32)
{-# INLINE plainIntFrom32 #-}

plainIntFrom64 :: BS.ByteString -> Int -> Int
plainIntFrom64 bs o = fromIntegral (word64At bs o)
{-# INLINE plainIntFrom64 #-}

plainInt32 :: BS.ByteString -> Int -> Int32
plainInt32 bs o = fromIntegral (word32At bs o)
{-# INLINE plainInt32 #-}

plainInt64 :: BS.ByteString -> Int -> Int64
plainInt64 bs o = fromIntegral (word64At bs o)
{-# INLINE plainInt64 #-}

plainFloat :: BS.ByteString -> Int -> Float
plainFloat bs o = castWord32ToFloat (word32At bs o)
{-# INLINE plainFloat #-}

plainDouble :: BS.ByteString -> Int -> Double
plainDouble bs o = castWord64ToDouble (word64At bs o)
{-# INLINE plainDouble #-}

-- | Whether a row group can hold a row satisfying the predicate.
rowGroupMayMatch :: FileMetadata -> RowGroup -> Expr Bool -> Bool
rowGroupMayMatch metadata rg = go
  where
    allNames = getColumnNames (drop 1 (unField metadata.schema))
    chunks = unField (rg_columns rg)
    go :: Expr Bool -> Bool
    go (Binary op l r)
        | Just tag <- builtinOf (binaryId op)
        , tag `elem` [BAnd, BNullAnd] = case (l, r) of
            (l' :: Expr lt, r' :: Expr rt)
                | Just Refl <- testEquality (typeRep @lt) (typeRep @Bool)
                , Just Refl <- testEquality (typeRep @rt) (typeRep @Bool) ->
                    go l' && go r'
            _ -> True
        | otherwise = case (l, r) of
            (Col name :: Expr lt, Lit (v :: rt))
                | Just vInt <- asIntLit @lt @rt v ->
                    maybe True (\t -> decide name t vInt) (builtinOf (binaryId op))
            (Lit (v :: lt), Col name :: Expr rt)
                | Just vInt <- asIntLit @rt @lt v ->
                    maybe True (\t -> decide name (flipped t) vInt) (builtinOf (binaryId op))
            _ -> True
    go (Unary op (Col name))
        | Just (UInIntervals rs) <- builtinOf (unaryId op)
        , Just (lo, hi) <- columnRange name
        , Just intRs <- traverse (traverse intervalValToInt) rs =
            not
                (isEmptyIntervals (intersectIntervals (fromRange lo hi) (IntervalSet intRs)))
    go _ = True
    asIntLit ::
        forall colT litT. (Typeable colT, Typeable litT) => litT -> Maybe Int
    asIntLit v
        | Just Refl <- testEquality (typeRep @colT) (typeRep @Int)
        , Just Refl <- testEquality (typeRep @litT) (typeRep @Int) =
            Just v
        | Just Refl <- testEquality (typeRep @colT) (typeRep @Int32)
        , Just Refl <- testEquality (typeRep @litT) (typeRep @Int32) =
            Just (fromIntegral v)
        | Just Refl <- testEquality (typeRep @colT) (typeRep @Int64)
        , Just Refl <- testEquality (typeRep @litT) (typeRep @Int64) =
            Just (fromIntegral v)
        | otherwise = Nothing
    flipped :: BinOpId -> BinOpId
    flipped n = case n of
        BLt -> BGt
        BGt -> BLt
        BLeq -> BGeq
        BGeq -> BLeq
        other -> other
    -- @column <cmp> v@ can hold for some row in [lo, hi].
    decide :: T.Text -> BinOpId -> Int -> Bool
    decide name cmp v = case columnRange name of
        Nothing -> True
        Just (lo, hi) -> case cmp of
            BEq -> lo <= v && v <= hi
            BNeq -> not (lo == v && hi == v)
            BLt -> lo < v
            BLeq -> lo <= v
            BGt -> hi > v
            BGeq -> hi >= v
            _ -> True
    columnRange :: T.Text -> Maybe (Int, Int)
    columnRange name = do
        i <- L.findIndex (columnMatches allNames name) allNames
        cc <- chunks `atMay` i
        meta <- unField (cc_meta_data cc)
        stats <- unField (cmd_statistics meta)
        let decodeInt bs = case unField (cmd_type meta) of
                INT32 _
                    | BS.length bs == 4 ->
                        Just (fromIntegral (fromIntegral (word32At bs 0) :: Int32))
                INT64 _ | BS.length bs == 8 -> Just (fromIntegral (word64At bs 0))
                _ -> Nothing
        lo <-
            decodeInt
                =<< (unField (stats_min_value stats) `orElse` unField (stats_min stats))
        hi <-
            decodeInt
                =<< (unField (stats_max_value stats) `orElse` unField (stats_max stats))
        pure (lo, hi)
    orElse (Just x) _ = Just x
    orElse Nothing y = y
    atMay xs i = if i >= 0 && i < length xs then Just (xs !! i) else Nothing

-- | File offset and byte length of a column chunk (dictionary page included).
chunkRange :: ColumnChunk -> (Integer, Int)
chunkRange columnChunk =
    let meta = fromJust . unField $ columnChunk.cc_meta_data
        dataOffset = fromIntegral . unField $ meta.cmd_data_page_offset
        dictOffset = fromIntegral <$> unField meta.cmd_dictionary_page_offset
     in ( fromMaybe dataOffset dictOffset
        , fromIntegral . unField $ meta.cmd_total_compressed_size
        )

-- | The columns a read decodes, after projection, in schema order.
data ColumnPlan = ColumnPlan
    { planNames :: [T.Text]
    , planDescs :: [ColumnDescription]
    , planChunks :: [[ColumnChunk]]
    -- ^ Per column, one chunk per row group.
    }

-- | Read Parquet files from a directory or glob path.
readParquetFiles :: FilePath -> IO DataFrame
readParquetFiles = readParquetFilesWithOpts defaultParquetReadOptions

-- | Read multiple Parquet files (directory or glob) using options.
readParquetFilesWithOpts :: ParquetReadOptions -> FilePath -> IO DataFrame
readParquetFilesWithOpts opts path = do
    isDir <- doesDirectoryExist path

    let pat = if isDir then path </> "*.parquet" else path

    matches <- glob pat

    files <- L.sort <$> filterM (fmap not . doesDirectoryExist) matches

    case files of
        [] ->
            error $
                "readParquetFiles: no parquet files found for " ++ path
        _ -> do
            let optsWithoutRowRange = opts{rowRange = Nothing}
            dfs <- mapM (readParquetWithOpts optsWithoutRowRange) files
            pure (applyRowRange opts (mconcat dfs))

-- | Parse a Parquet file via the 'RandomAccess' handle.
parseParquetWithOpts ::
    (RandomAccess m, MonadIO m) =>
    ParquetReadOptions ->
    m DataFrame
{-# SPECIALIZE parseParquetWithOpts ::
    ParquetReadOptions -> ReaderIO FileBufferedOrSeekable DataFrame
    #-}
{-# INLINEABLE parseParquetWithOpts #-}
parseParquetWithOpts opts = do
    metadata <- parseFileMetadata
    let plan = planColumns opts metadata
        vectorLength = fileRowCount metadata
    rawCols <-
        zipWithM (parseColumnChunks vectorLength) (planChunks plan) (planDescs plan)
    return (assembleDataFrame opts vectorLength metadata plan rawCols)

-- | Row count from the footer, falling back to the sum of row-group counts.
fileRowCount :: FileMetadata -> Int
fileRowCount metadata =
    let topLevelRows = fromIntegral . unField $ metadata.num_rows :: Int
        rgRows =
            sum $ map (fromIntegral . unField . rg_num_rows) (unField metadata.row_groups) ::
                Int
     in if topLevelRows > 0 then topLevelRows else rgRows

columnMatches :: [T.Text] -> T.Text -> T.Text -> Bool
columnMatches allNames requested name =
    name == requested
        || (leafOf name == requested && requested `notElem` allNames)

-- | The last dot-separated segment of a column path.
leafOf :: T.Text -> T.Text
leafOf = last . T.splitOn "."

-- | Validate the requested columns against the schema and pick what to decode.
planColumns :: ParquetReadOptions -> FileMetadata -> ColumnPlan
planColumns opts metadata =
    let schemaElems = unField metadata.schema
        allNames = getColumnNames (drop 1 schemaElems)
        knownNames = L.nub (allNames ++ map leafOf allNames)
        predicateColumns = maybe [] (L.nub . getColumns) (predicate opts)
        selectedColumnsForRead = case selectedColumns opts of
            Nothing -> Nothing
            Just selected -> Just (L.nub (selected ++ predicateColumns))

        -- TODO: With rowRange set, skip row groups the range does not overlap.

        -- TODO: Skip row groups whose statistics rule out the predicate.

        -- Validate selected columns
        validated = case selectedColumnsForRead of
            Nothing -> ()
            Just requested ->
                let missing = [r | r <- requested, not (any (columnMatches allNames r) allNames)]
                 in if L.null missing
                        then ()
                        else
                            throw
                                ( ColumnsNotFoundException
                                    missing
                                    "readParquetWithOpts"
                                    knownNames
                                )

        descriptions = generateColumnDescriptions schemaElems
        chunks = columnChunksForAll metadata
        nCols = length chunks
        nDescs = length descriptions

        counted =
            if nCols == nDescs
                then ()
                else
                    error $
                        "Column count mismatch: got "
                            <> show nCols
                            <> " columns but schema implied "
                            <> show nDescs
                            <> " columns"

        -- Decode only the columns needed for the output plus any predicate.
        keep name = case selectedColumnsForRead of
            Nothing -> True
            Just req -> any (\r -> columnMatches allNames r name) req
        kept = filter (\(n, _, _) -> keep n) (zip3 allNames chunks descriptions)
     in validated `seq`
            counted `seq`
                ColumnPlan
                    { planNames = [n | (n, _, _) <- kept]
                    , planDescs = [d | (_, _, d) <- kept]
                    , planChunks = [c | (_, c, _) <- kept]
                    }

-- | Apply logical types and read options to the decoded columns.
assembleDataFrame ::
    ParquetReadOptions -> Int -> FileMetadata -> ColumnPlan -> [Column] -> DataFrame
assembleDataFrame opts totalRows metadata plan rawCols =
    let hints = nativeTypeHints metadata
        keptNames = planNames plan
        widen col
            | not (widenIntegers opts) = col
            | otherwise = case col of
                DI.Column (DI.LPrimitive DI.PInt32) pa
                    | DI.arrayValidity pa == DI.AllValid ->
                        case DI.arrayStorage (DI.materializeWrappers pa) of
                            DI.PrimitiveStorage (DI.PrimI32 v) ->
                                DI.fromUnboxedVector (VU.map (fromIntegral @Int32 @Int) v)
                            DI.EmptyStorage ->
                                DI.fromUnboxedVector (VU.empty :: VU.Vector Int)
                            _ -> col
                DI.Column (DI.LPrimitive DI.PInt64) pa
                    | DI.arrayValidity pa == DI.AllValid ->
                        case DI.arrayStorage (DI.materializeWrappers pa) of
                            DI.PrimitiveStorage (DI.PrimI64 v) ->
                                DI.fromUnboxedVector (DI.primI64ToIntVec v)
                            DI.EmptyStorage ->
                                DI.fromUnboxedVector (VU.empty :: VU.Vector Int)
                            _ -> col
                _ -> col
        finalCols =
            zipWith
                (restoreNativeType hints)
                keptNames
                (map widen (zipWith applyDescLogicalType (planDescs plan) rawCols))
        indices = Map.fromList $ zip keptNames [0 ..]
        dimensions = (totalRows, length finalCols)
        df =
            DataFrame
                (Vector.fromListN (length finalCols) finalCols)
                indices
                dimensions
     in applyReadOptions opts df

-- | Parse the file-level Thrift metadata from the Parquet footer.
parseFileMetadata :: (RandomAccess m) => m FileMetadata
parseFileMetadata = do
    footerBytes <- readSuffix 8
    let magic = BS.drop 4 footerBytes
    when (magic /= "PAR1") $
        error
            ( "Not a valid Parquet file: expected magic bytes \"PAR1\", got "
                ++ show magic
            )
    let size = getMetadataSize footerBytes
    rawMetadata <- readSuffix (size + 8) <&> BS.take size
    case Pinch.decode Pinch.compactProtocol rawMetadata of
        Left e -> error $ "Failed to parse Parquet metadata: " ++ show e
        Right metadata -> return metadata
  where
    getMetadataSize footer =
        let sizes :: [Int]
            sizes = map (fromIntegral . BS.index footer) [0 .. 3]
         in L.foldl' (.|.) 0 $ zipWith shiftL sizes [0, 8 .. 24]

-- | Read the file metadata from a Parquet file at the given path.
readMetadataFromPath :: FilePath -> IO FileMetadata
readMetadataFromPath path =
    withFileBufferedOrSeekable Nothing path ReadMode $
        runReaderIO parseFileMetadata

-- | Read only the file metadata from an open 'FileBufferedOrSeekable' handle.
readMetadataFromHandle :: FileBufferedOrSeekable -> IO FileMetadata
readMetadataFromHandle = runReaderIO parseFileMetadata

-- | Collect column chunks per column (transposed across all row groups).
columnChunksForAll :: FileMetadata -> [[ColumnChunk]]
columnChunksForAll =
    L.transpose . map (unField . rg_columns) . unField . row_groups

-- | Dispatch a column's chunks to the correct decoder path.
parseColumnChunks ::
    (RandomAccess m, MonadIO m) =>
    Int ->
    [ColumnChunk] ->
    ColumnDescription ->
    m Column
{-# SPECIALIZE parseColumnChunks ::
    Int ->
    [ColumnChunk] ->
    ColumnDescription ->
    ReaderIO FileBufferedOrSeekable Column
    #-}
{-# SPECIALIZE parseColumnChunks ::
    Int ->
    [ColumnChunk] ->
    ColumnDescription ->
    ReaderIO ChunkBuffer Column
    #-}
{-# INLINEABLE parseColumnChunks #-}
parseColumnChunks totalRows chunks description
    | description.maxRepetitionLevel == 0
    , Just (BYTE_ARRAY _) <- description.colElementType
    , [singleChunk] <- chunks =
        decodeByteArrayChunk totalRows description singleChunk
    | description.maxRepetitionLevel == 0 && description.maxDefinitionLevel == 0 =
        getNonNullableColumn totalRows description chunks
    | description.maxRepetitionLevel == 0 =
        getNullableColumn totalRows description chunks
    | otherwise =
        getRepeatedColumn description chunks

-- | Decode a required (non-nullable, non-repeated) column.
{-# INLINEABLE getNonNullableColumn #-}
getNonNullableColumn ::
    forall m.
    (RandomAccess m, MonadIO m) =>
    Int ->
    ColumnDescription ->
    [ColumnChunk] ->
    m Column
getNonNullableColumn totalRows description chunks =
    case description.colElementType of
        Just (BOOLEAN _) -> unboxedGo boolDecoder
        Just (INT32 _) -> unboxedGo int32Decoder
        Just (INT64 _) -> unboxedGo int64Decoder
        Just (INT96 _) -> go int96Decoder
        Just (FLOAT _) -> unboxedGo floatDecoder
        Just (DOUBLE _) -> unboxedGo doubleDecoder
        Just (BYTE_ARRAY _) -> goPackedBytes
        Just (FIXED_LEN_BYTE_ARRAY _) -> case description.typeLength of
            Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
            Just tl -> go (fixedLenByteArrayDecoder (fromIntegral tl))
        Nothing -> error "Column has no Parquet type"
  where
    go ::
        forall a.
        (Columnable a) =>
        PageDecoder a ->
        m Column
    go decoder =
        foldNonNullable totalRows (foldColumnPagesM description decoder chunks)

    -- Decode non-nullable UTF-8 BYTE_ARRAY straight into packed text.
    goPackedBytes :: m Column
    goPackedBytes = do
        builder <-
            liftIO $ stToIO (newTextBuilder totalRows (textByteHint totalRows chunks))
        _ <-
            foldColumnDataPagesM
                description
                chunks
                ( \() (dict, enc, nPresent, valBytes, _, _) ->
                    liftIO (appendStringPageIO builder dict enc nPresent valBytes)
                )
                ()
        chunk <- liftIO $ stToIO (freezeTextChunk builder)
        pure (mergeTextChunks [chunk])

    unboxedGo ::
        forall a.
        (Columnable a, VU.Unbox a) =>
        UnboxedPageDecoder a ->
        m Column
    unboxedGo decoder =
        foldNonNullableUnboxed totalRows (foldColumnPagesM description decoder chunks)

-- | Initial byte capacity for a text column.
textByteHint :: Int -> [ColumnChunk] -> Int
textByteHint totalRows chunks =
    max (totalRows * 8) $
        sum
            [ fromIntegral (unField (cmd_total_uncompressed_size meta))
            | cc <- chunks
            , Just meta <- [unField (cc_meta_data cc)]
            ]

-- | Decode an optional (nullable) column.
{-# INLINEABLE getNullableColumn #-}
getNullableColumn ::
    forall m.
    (RandomAccess m, MonadIO m) =>
    Int ->
    ColumnDescription ->
    [ColumnChunk] ->
    m Column
getNullableColumn totalRows description chunks =
    case description.colElementType of
        Just (BOOLEAN _) -> unboxedGo boolDecoder
        Just (INT32 _) -> unboxedGo int32Decoder
        Just (INT64 _) -> unboxedGo int64Decoder
        Just (INT96 _) -> go int96Decoder
        Just (FLOAT _) -> unboxedGo floatDecoder
        Just (DOUBLE _) -> unboxedGo doubleDecoder
        Just (BYTE_ARRAY _) -> goPackedBytesNullable
        Just (FIXED_LEN_BYTE_ARRAY _) -> case description.typeLength of
            Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
            Just tl -> go (fixedLenByteArrayDecoder (fromIntegral tl))
        Nothing -> error "Column has no Parquet type"
  where
    maxDef :: Int
    maxDef = fromIntegral description.maxDefinitionLevel

    go ::
        forall a.
        (Columnable a) =>
        PageDecoder a ->
        m Column
    go decoder =
        foldNullable maxDef totalRows (foldColumnPagesM description decoder chunks)

    -- Nullable UTF-8 BYTE_ARRAY: decode straight into packed text.
    goPackedBytesNullable :: m Column
    goPackedBytesNullable = do
        builder <-
            liftIO $ stToIO (newTextBuilder totalRows (textByteHint totalRows chunks))
        _ <-
            foldColumnDataPagesM
                description
                chunks
                ( \() (dict, enc, nPresent, valBytes, defs, _) ->
                    liftIO
                        (appendNullableStringPageIO builder maxDef dict enc nPresent valBytes defs)
                )
                ()
        chunk <- liftIO $ stToIO (freezeTextChunk builder)
        pure (mergeTextChunks [chunk])
    unboxedGo ::
        forall a.
        (Columnable a, VU.Unbox a) =>
        UnboxedPageDecoder a ->
        m Column
    unboxedGo decoder =
        foldNullableUnboxed
            maxDef
            totalRows
            (foldColumnPagesM description decoder chunks)

-- | Decode a repeated (list/nested) column.
{-# INLINEABLE getRepeatedColumn #-}
getRepeatedColumn ::
    forall m.
    (RandomAccess m, MonadIO m) =>
    ColumnDescription ->
    [ColumnChunk] ->
    m Column
getRepeatedColumn description chunks =
    case description.colElementType of
        Just (BOOLEAN _) -> unboxedGo boolDecoder
        Just (INT32 _) -> unboxedGo int32Decoder
        Just (INT64 _) -> unboxedGo int64Decoder
        Just (INT96 _) -> go int96Decoder
        Just (FLOAT _) -> unboxedGo floatDecoder
        Just (DOUBLE _) -> unboxedGo doubleDecoder
        Just (BYTE_ARRAY _) -> go byteArrayDecoder
        Just (FIXED_LEN_BYTE_ARRAY _) -> case description.typeLength of
            Nothing -> error "FIXED_LEN_BYTE_ARRAY requires type_length to be set"
            Just tl -> go (fixedLenByteArrayDecoder (fromIntegral tl))
        Nothing -> error "Column has no Parquet type"
  where
    maxRep :: Int
    maxRep = fromIntegral description.maxRepetitionLevel
    maxDef :: Int
    maxDef = fromIntegral description.maxDefinitionLevel

    go ::
        forall a.
        ( Columnable a
        , Columnable (Maybe [Maybe a])
        , Columnable (Maybe [Maybe [Maybe a]])
        , Columnable (Maybe [Maybe [Maybe [Maybe a]]])
        ) =>
        PageDecoder a ->
        m Column
    go decoder =
        foldRepeated maxRep maxDef (foldColumnPagesM description decoder chunks)

    unboxedGo ::
        forall a.
        ( VU.Unbox a
        , Columnable a
        , Columnable (Maybe [Maybe a])
        , Columnable (Maybe [Maybe [Maybe a]])
        , Columnable (Maybe [Maybe [Maybe [Maybe a]]])
        ) =>
        UnboxedPageDecoder a ->
        m Column
    unboxedGo decoder =
        foldRepeatedUnboxed maxRep maxDef (foldColumnPagesM description decoder chunks)

applyRowRange :: ParquetReadOptions -> DataFrame -> DataFrame
applyRowRange opts df =
    maybe df (`DS.range` df) (rowRange opts)

applySelectedRows :: ParquetReadOptions -> DataFrame -> DataFrame
applySelectedRows opts df =
    maybe df (\rs -> DS.selectRows (VU.toList rs) df) (selectedRows opts)

applySelectedColumns :: ParquetReadOptions -> DataFrame -> DataFrame
applySelectedColumns opts df =
    maybe df (`DS.select` df) (selectedColumns opts)

applyPredicate :: ParquetReadOptions -> DataFrame -> DataFrame
applyPredicate opts df =
    maybe df (`DS.filter` df) (predicate opts)

applySafeRead :: ParquetReadOptions -> DataFrame -> DataFrame
applySafeRead opts df
    | safeColumns opts = df{columns = Vector.map DI.ensureNullable (columns df)}
    | otherwise = df

applyReadOptions :: ParquetReadOptions -> DataFrame -> DataFrame
applyReadOptions opts =
    applySafeRead opts
        . applySelectedRows opts
        . applyRowRange opts
        . applySelectedColumns opts
        . applyPredicate opts

-- | Apply a column's logical type annotation to its decoded values.
applyDescLogicalType :: ColumnDescription -> DI.Column -> DI.Column
applyDescLogicalType desc = applyLogicalType (colLogicalType desc)

applyLogicalType :: Maybe LogicalType -> DI.Column -> DI.Column
applyLogicalType (Just (LT_TIMESTAMP f)) col =
    let ts = unField f
        unit = unField ts.timestamp_unit
        -- Convert at native precision (ticks per second, ps per tick).
        conv = case unit of
            MILLIS _ -> epochToUTCTime 1_000 1_000_000_000
            MICROS _ -> epochToUTCTime 1_000_000 1_000_000
            NANOS _ -> epochToUTCTime 1_000_000_000 1_000
     in fromRight col $ DI.mapColumn conv col
applyLogicalType (Just (LT_DECIMAL f)) col =
    let dt = unField f
        scale = unField dt.decimal_scale
        precision = unField dt.decimal_precision
     in if precision <= 9
            then
                fromRight col $
                    DI.mapColumn (\raw -> fromIntegral @Int32 @Double raw / 10 ^ scale) col
            else
                if precision <= 18
                    then
                        fromRight col $
                            DI.mapColumn (\raw -> fromIntegral @Int64 @Double raw / 10 ^ scale) col
                    else col
applyLogicalType _ col = col

nativeTypeHints :: FileMetadata -> Schema
nativeTypeHints metadata =
    makeSchema
        [ (name, ty)
        | kv <- concat (unField metadata.key_value_metadata)
        , Just name <- [T.stripPrefix nativeTypeKeyPrefix (unField kv.kv_key)]
        , Just value <- [unField kv.kv_value]
        , Just ty <- [Map.lookup value stampedSchemaTypes]
        ]

stampedSchemaTypes :: Map.Map T.Text SchemaType
stampedSchemaTypes =
    Map.fromList $
        concat
            [ entry @Int "Int"
            , entry @Int32 "Int32"
            , entry @Int64 "Int64"
            , entry @Integer "Integer"
            , entry @Float "Float"
            , entry @Double "Double"
            , entry @Bool "Bool"
            , entry @T.Text "Text"
            , entry @UTCTime "UTCTime"
            ]
  where
    entry ::
        forall a.
        (Columnable a, Read a, Columnable (Maybe a)) =>
        T.Text ->
        [(T.Text, SchemaType)]
    entry name =
        [ (name, schemaType @a)
        , ("Maybe " <> name, schemaType @(Maybe a))
        ]

restoreNativeType :: Schema -> T.Text -> DI.Column -> DI.Column
restoreNativeType hints name col = case lookupHint of
    Just ty
        | stampedAs @Int ty -> narrow (fromIntegral @Int64 @Int)
        | stampedAs @Integer ty -> narrow (fromIntegral @Int64 @Integer)
    _ -> col
  where
    lookupHint =
        case Map.lookup name (elements hints) of
            Just ty -> Just ty
            Nothing -> Map.lookup (leafOf name) (elements hints)
    stampedAs ::
        forall a. (Columnable a, Read a, Columnable (Maybe a)) => SchemaType -> Bool
    stampedAs ty = ty == schemaType @a || ty == schemaType @(Maybe a)
    narrow :: (Columnable a) => (Int64 -> a) -> DI.Column
    narrow f = fromRight col (DI.mapColumn f col)

-- | Convert an epoch timestamp with the given tick rate to 'UTCTime'.
epochToUTCTime :: Int64 -> Integer -> Int64 -> UTCTime
epochToUTCTime ticksPerSecond psPerTick v =
    let (s, subTicks) = v `divMod` ticksPerSecond
        (days, sInDay) = s `divMod` 86_400
        ps = fromIntegral sInDay * 1_000_000_000_000 + fromIntegral subTicks * psPerTick
     in UTCTime
            (ModifiedJulianDay (40_587 + fromIntegral days))
            (picosecondsToDiffTime ps)
