{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

-- | Pull-based execution engine where each operator returns a 'Stream'.
module DataFrame.Lazy.Internal.Executor (
    CsvReader,
    execute,
    foldBatches,
) where

import Control.Concurrent (forkFinally, forkIO, getNumCapabilities)
import Control.Concurrent.Async (mapConcurrently)
import Control.Concurrent.STM (atomically)
import Control.Concurrent.STM.TBQueue (newTBQueueIO, readTBQueue, writeTBQueue)
import Control.Exception (
    IOException,
    SomeException,
    bracketOnError,
    evaluate,
    finally,
    throw,
    throwIO,
    try,
 )
import Control.Monad (filterM, forM, forM_, unless, void, when)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as C8
import qualified Data.ByteString.Internal as BSI
import qualified Data.ByteString.Unsafe as BSU
import Data.IORef
import Data.Int (Int32, Int64)
import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Maybe
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word8)
import DataFrame.IO.CSV (
    CsvBytesReader,
    CsvReader,
    ReadOptions (..),
    TypeSpec (..),
    decodeSeparatedStrict,
    defaultReadOptions,
    mkColumnSelection,
    mkSeparator,
    schemaReadOptions,
    sortColumnSelectionOn,
    withHeaderNames,
    withSeparator,
 )
import qualified DataFrame.IO.Parquet as Parquet
import DataFrame.IO.Parquet.Thrift (unField)
import qualified DataFrame.IO.Parquet.Thrift as Thrift
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import DataFrame.Internal.Expression.Reflect (Dict (..), numDict)
import qualified DataFrame.Internal.Grouping as G
import qualified DataFrame.Internal.Interpreter as Interp
import qualified DataFrame.Internal.Row as Row
import qualified DataFrame.Lazy.IO.Binary as Bin
import DataFrame.Lazy.Internal.LogicalPlan (
    DataSource (..),
    FrameBound (..),
    FrameFn (..),
    FrameFn2 (..),
    SetOpKind (..),
    SomeListExpr (..),
    WindowFrame (..),
    WindowFunc (..),
    WindowSpec (..),
 )
import DataFrame.Lazy.Internal.PhysicalPlan
import qualified DataFrame.Lazy.Internal.StreamingAgg as StreamingAgg
import qualified DataFrame.Operations.Aggregation as Agg
import qualified DataFrame.Operations.Core as Core
import qualified DataFrame.Operations.Join as Join
import qualified DataFrame.Operations.Permutation as Perm
import qualified DataFrame.Operations.SetOps as SetOps
import qualified DataFrame.Operations.Subset as Sub
import qualified DataFrame.Operations.Transformations as Trans
import DataFrame.Schema (SchemaType, elements, schemaType)
import System.Directory (doesDirectoryExist, removeFile)
import System.FilePath ((</>))
import System.FilePath.Glob (glob)
import System.IO (
    BufferMode (BlockBuffering),
    IOMode (ReadMode),
    hFileSize,
    hSetBuffering,
    withFile,
 )
import System.IO.Temp (emptySystemTempFile)
import Type.Reflection (typeRep)
#if !defined(mingw32_HOST_OS)
import Foreign.C.String (CString, withCString)
import Foreign.C.Types (CInt (..), CSize (..))
import Foreign.Concurrent (newForeignPtr)
import Foreign.ForeignPtr (ForeignPtr, mallocForeignPtrBytes, withForeignPtr)
import Foreign.Ptr (Ptr, nullPtr, plusPtr)
import System.Posix.Types (COff (..), CSsize (..))

foreign import ccall safe "fcntl.h open"
    c_open :: CString -> CInt -> IO CInt

foreign import ccall safe "unistd.h close"
    c_close :: CInt -> IO CInt

foreign import ccall safe "unistd.h pread"
    c_pread :: CInt -> Ptr Word8 -> CSize -> COff -> IO CSsize
#endif

-- | Coalgebraic pull stream yielding batches in @IO@ with a close finalizer.
data StreamF a = Stream
    { pullBatch :: IO (Maybe a)
    , closeStream :: IO ()
    }

type Stream = StreamF D.DataFrame

mkStream :: IO (Maybe a) -> StreamF a
mkStream pull = Stream pull (pure ())

instance Functor StreamF where
    fmap f (Stream pull cl) = Stream (fmap (fmap f) pull) cl

-- | Wrap a computed 'DataFrame' as a single-batch stream.
materialized :: D.DataFrame -> IO Stream
materialized df = singleBatchStream (Just df)

singleBatchStream :: Maybe D.DataFrame -> IO Stream
singleBatchStream initial = do
    ref <- newIORef initial
    return . mkStream $ do
        mb <- readIORef ref
        writeIORef ref Nothing
        return mb

-- | Apply a morphism to every batch of a stream.
mapStream :: (D.DataFrame -> D.DataFrame) -> Stream -> Stream
mapStream = fmap

-- | Drain a stream into one DataFrame, always closing it on exit.
collectStream :: Stream -> IO D.DataFrame
collectStream stream = go [] `finally` closeStream stream
  where
    go acc = do
        mb <- pullBatch stream
        case mb of
            Nothing -> return (concatBatches (reverse acc))
            Just df -> go (df : acc)

-- | Concatenate a list of same-schema batches column-by-column in one pass.
concatBatches :: [D.DataFrame] -> D.DataFrame
concatBatches = mconcat

-- | True when every scan leaf is a finite local source.
isBounded :: PhysicalPlan -> Bool
isBounded (PhysicalScan (CsvSource{}) _) = True
isBounded (PhysicalScan (CsvSourceStreaming{}) _) = False
isBounded (PhysicalScan (CsvSourceStreamingBytes{}) _) = False
isBounded (PhysicalScan (ParquetSource _) _) = True
isBounded (PhysicalScan (ParquetSourceWithMetadata{}) _) = True
isBounded (PhysicalScan (ParquetSourceStreaming{}) _) = False
isBounded (PhysicalScan (TableSource{}) _) = False
isBounded (PhysicalProject _ c) = isBounded c
isBounded (PhysicalExclude _ c) = isBounded c
isBounded (PhysicalFilter _ c) = isBounded c
isBounded (PhysicalDerive _ _ c) = isBounded c
isBounded (PhysicalLimit _ c) = isBounded c
isBounded (PhysicalSort _ c) = isBounded c
isBounded (PhysicalTopK _ _ _ c) = isBounded c
isBounded (PhysicalHashAggregate _ _ c) = isBounded c
isBounded (PhysicalWindow _ _ _ c) = isBounded c
isBounded (PhysicalQualify _ c) = isBounded c
isBounded (PhysicalDistinct c) = isBounded c
isBounded (PhysicalUnnest _ _ c) = isBounded c
isBounded (PhysicalSetOp _ l r) = isBounded l && isBounded r
isBounded (PhysicalSpill c _) = isBounded c
isBounded (PhysicalSourceDF _ _) = True
isBounded (PhysicalStreamSource _ _) = False
isBounded (PhysicalRename _ c) = isBounded c
isBounded (PhysicalOffset _ c) = isBounded c
isBounded (PhysicalStreamApply _ _ c) = isBounded c
isBounded (PhysicalCollectApply _ _ c) = isBounded c
isBounded (PhysicalCollectCombine _ _ l r) = isBounded l && isBounded r
isBounded (PhysicalHashJoin _ _ l r) = isBounded l && isBounded r
isBounded (PhysicalSortMergeJoin _ _ l r) = isBounded l && isBounded r

-- | True when a plan streams Parquet row groups.
hasStreamingParquet :: PhysicalPlan -> Bool
hasStreamingParquet (PhysicalScan (ParquetSourceStreaming{}) _) = True
hasStreamingParquet (PhysicalScan _ _) = False
hasStreamingParquet (PhysicalProject _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalExclude _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalFilter _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalDerive _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalLimit _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalSort _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalTopK _ _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalHashAggregate _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalWindow _ _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalQualify _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalDistinct c) = hasStreamingParquet c
hasStreamingParquet (PhysicalUnnest _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalSetOp _ l r) = hasStreamingParquet l || hasStreamingParquet r
hasStreamingParquet (PhysicalSpill c _) = hasStreamingParquet c
hasStreamingParquet (PhysicalSourceDF _ _) = False
hasStreamingParquet (PhysicalStreamSource _ _) = False
hasStreamingParquet (PhysicalRename _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalOffset _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalStreamApply _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalCollectApply _ _ c) = hasStreamingParquet c
hasStreamingParquet (PhysicalCollectCombine _ _ l r) = hasStreamingParquet l || hasStreamingParquet r
hasStreamingParquet (PhysicalHashJoin _ _ l r) = hasStreamingParquet l || hasStreamingParquet r
hasStreamingParquet (PhysicalSortMergeJoin _ _ l r) = hasStreamingParquet l || hasStreamingParquet r

-- | Execute a physical plan into a single complete 'DataFrame'.
execute :: PhysicalPlan -> IO D.DataFrame
execute plan = buildStream plan >>= collectStream

-- | Strictly fold a function over every batch a physical plan produces.
foldBatches ::
    (b -> D.DataFrame -> IO b) -> b -> PhysicalPlan -> IO b
foldBatches f seed plan = do
    stream <- buildStream plan
    let loop !acc = do
            mb <- pullBatch stream
            case mb of
                Nothing -> return acc
                Just batch -> do
                    !acc' <- f acc batch
                    loop acc'
    loop seed `finally` closeStream stream

buildStream :: PhysicalPlan -> IO Stream
buildStream (PhysicalScan (CsvSource path sep reader) cfg) =
    executeCsvScan path sep reader cfg
buildStream (PhysicalScan (CsvSourceStreaming path sep reader) cfg) =
    executeCsvScanStreaming path sep reader cfg
buildStream (PhysicalScan (CsvSourceStreamingBytes path sep reader) cfg) =
    executeCsvScanStreamingBytes path sep reader cfg
buildStream (PhysicalScan (ParquetSource path) cfg) =
    executeParquetScan path cfg
buildStream (PhysicalScan (ParquetSourceWithMetadata path meta widen) cfg) =
    executeParquetScanWithMeta path meta widen cfg
buildStream (PhysicalScan (ParquetSourceStreaming path mMeta widen) cfg) =
    executeParquetScanStreaming path mMeta widen cfg
buildStream (PhysicalScan (TableSource tag ref) _) =
    fail $
        "DataFrame.Lazy.Internal.Executor: remote TableSource ("
            ++ show tag
            ++ ", "
            ++ show ref
            ++ ") requires a SQL backend; execute via DataFrame.Sql.Pushdown.executeHybrid"
buildStream (PhysicalStreamSource _ (StreamSource openSrc)) = do
    (pull, cl) <- openSrc
    pure (Stream pull cl)
buildStream (PhysicalSpill child path) = do
    df <- execute child
    Bin.spillToDisk path df
    df' <- Bin.readSpilled path
    materialized df'
buildStream (PhysicalFilter p child) =
    fmap (Sub.filter p) <$> buildStream child
buildStream (PhysicalQualify p child) =
    fmap (Sub.filter p) <$> buildStream child
buildStream (PhysicalDistinct child) =
    execute child >>= materialized . Agg.distinct
buildStream (PhysicalProject cols child) =
    fmap (Sub.select cols) <$> buildStream child
buildStream (PhysicalExclude cols child) =
    fmap (Sub.exclude cols) <$> buildStream child
buildStream (PhysicalDerive name uexpr child) =
    fmap (Trans.deriveMany [(name, uexpr)]) <$> buildStream child
buildStream (PhysicalWindow outCol wf spec child) = do
    df <- execute child
    materialized (executeWindow outCol wf spec df)
buildStream (PhysicalUnnest outCol arrExpr child) =
    fmap (executeUnnest outCol arrExpr) <$> buildStream child
buildStream (PhysicalSetOp UnionAll l r) = do
    lStream <- buildStream l
    rStreamRef <- newIORef (Nothing :: Maybe Stream)
    let next = do
            mr <- readIORef rStreamRef
            case mr of
                Just rStream -> pullBatch rStream
                Nothing -> do
                    mb <- pullBatch lStream
                    case mb of
                        Just df -> pure (Just df)
                        Nothing -> do
                            closeStream lStream
                            rStream <- buildStream r
                            writeIORef rStreamRef (Just rStream)
                            pullBatch rStream
        cl = do
            closeStream lStream
            mr <- readIORef rStreamRef
            maybe (pure ()) closeStream mr
    pure (Stream next cl)
buildStream (PhysicalSetOp UnionDistinct l r) = do
    leftDf <- execute l
    rightDf <- execute r
    materialized (SetOps.union leftDf rightDf)
buildStream (PhysicalSetOp Intersect l r) = do
    leftDf <- execute l
    rightDf <- execute r
    materialized (SetOps.intersect leftDf rightDf)
buildStream (PhysicalSetOp Except l r) = do
    leftDf <- execute l
    rightDf <- execute r
    materialized (SetOps.difference leftDf rightDf)
buildStream (PhysicalRename pairs child) =
    fmap (Core.renameMany pairs) <$> buildStream child
buildStream (PhysicalStreamApply _ (FrameFn f) child) =
    fmap f <$> buildStream child
buildStream (PhysicalCollectApply _ (FrameFn f) child) =
    execute child >>= materialized . f
buildStream (PhysicalCollectCombine _ (FrameFn2 f) l r) = do
    leftDf <- execute l
    rightDf <- execute r
    materialized (f leftDf rightDf)
buildStream (PhysicalOffset n child) = do
    childStream <- buildStream child
    skippedRef <- newIORef (0 :: Int)
    let next = do
            mb <- pullBatch childStream
            case mb of
                Nothing -> return Nothing
                Just df -> do
                    skipped <- readIORef skippedRef
                    let rows = Core.nRows df
                        toSkip = min rows (n - skipped)
                    writeIORef skippedRef (skipped + toSkip)
                    if toSkip == rows && rows > 0
                        then next
                        else return (Just (Sub.drop toSkip df))
    return (Stream next (closeStream childStream))
buildStream (PhysicalLimit n child) = do
    childStream <- buildStream child
    countRef <- newIORef (0 :: Int)
    let next = do
            remaining <- readIORef countRef
            if remaining >= n
                then closeStream childStream >> return Nothing
                else do
                    mb <- pullBatch childStream
                    case mb of
                        Nothing -> closeStream childStream >> return Nothing
                        Just df -> do
                            let toTake = min (Core.nRows df) (n - remaining)
                                newCount = remaining + toTake
                            writeIORef countRef newCount
                            when (newCount >= n) (closeStream childStream)
                            return $ Just (Sub.take toTake df)
    return (Stream next (closeStream childStream))
buildStream (PhysicalSort ords child) = do
    df <- execute child
    materialized (Perm.sortBy ords df)
buildStream (PhysicalTopK off n ords (PhysicalScan (ParquetSource path) cfg))
    | shouldLateMaterialize ords cfg = do
        isDir <- doesDirectoryExist path
        if isDir
            then
                execute (PhysicalScan (ParquetSource path) cfg)
                    >>= materialized . Perm.topBy off n ords
            else do
                meta <- Parquet.readMetadataFromPath path
                executeLateMaterializeTopK path meta False cfg off n ords >>= materialized
buildStream
    ( PhysicalTopK
            off
            n
            ords
            (PhysicalScan (ParquetSourceWithMetadata path meta widen) cfg)
        )
        | shouldLateMaterialize ords cfg =
            executeLateMaterializeTopK path meta widen cfg off n ords >>= materialized
buildStream (PhysicalTopK off n ords child)
    | isBounded child = do
        df <- execute child
        materialized (Perm.topBy off n ords df)
    | otherwise = do
        childStream <- buildStream child
        let !keepK = max 0 off + max 0 n
            drain !acc = do
                mb <- pullBatch childStream
                case mb of
                    Nothing -> pure (reverse acc)
                    Just df
                        | Core.nRows df <= 0 -> drain acc
                        | otherwise -> do
                            !topBatch <- evaluate (Perm.topBy 0 keepK ords df)
                            drain (topBatch : acc)
        winners <- drain [] `finally` closeStream childStream
        case winners of
            [] -> return (mkStream (return Nothing))
            _ -> materialized (Perm.topBy off n ords (concatBatches winners))
buildStream (PhysicalHashAggregate [] aggs child) = do
    df <- execute child
    materialized (Agg.aggregateAll aggs df)
buildStream (PhysicalHashAggregate keys aggs child)
    | isBounded child = do
        df <- execute child
        let result = Agg.aggregate aggs (Agg.groupBy keys df)
        materialized result
buildStream (PhysicalHashAggregate keys aggs child) = do
    childStream <- buildStream child
    nCaps <- getNumCapabilities
    let workers =
            if hasStreamingParquet child
                then 1
                else max 1 nCaps
    case StreamingAgg.planStreamingAgg keys aggs of
        Just splan -> do
            mFinal <-
                StreamingAgg.runStreamingAgg workers (pullBatch childStream) splan
                    `finally` closeStream childStream
            singleBatchStream mFinal
        Nothing ->
            if all (isStreamableAgg . snd) aggs
                then do
                    let (partialAggs, mergeAggs, finalizer) = buildAggPlan aggs
                    partials <-
                        mapConcurrently
                            (\_ -> workerLoop childStream keys partialAggs mergeAggs)
                            [1 .. workers]
                            `finally` closeStream childStream
                    mFinal <-
                        case Data.Maybe.catMaybes partials of
                            [] -> return Nothing
                            [single] -> return (Just (finalizer single))
                            (a : rest) -> Just . finalizer <$> mergePartials keys mergeAggs a rest
                    singleBatchStream mFinal
                else do
                    df <- collectStream childStream
                    materialized (Agg.aggregate aggs (Agg.groupBy keys df))
buildStream (PhysicalSourceDF bs df) = do
    let total = Core.nRows df
    posRef <- newIORef (0 :: Int)
    return . mkStream $ do
        i <- readIORef posRef
        if i >= total
            then return Nothing
            else do
                let n = min bs (total - i)
                    batch = Sub.range (i, i + n) df
                writeIORef posRef (i + n)
                return (Just batch)
buildStream (PhysicalHashJoin jt keyPairs leftPlan rightPlan)
    | isBounded leftPlan = do
        leftDf <- execute leftPlan
        rightDf <- execute rightPlan
        materialized (performJoin jt keyPairs leftDf rightDf)
buildStream (PhysicalHashJoin jt keyPairs leftPlan rightPlan) =
    case jt of
        Join.INNER -> streamingHashJoin assembleInnerBatch
        Join.LEFT -> streamingHashJoin assembleLeftBatch
        _ -> do
            leftDf <- execute leftPlan
            rightDf <- execute rightPlan
            materialized (performJoin jt keyPairs leftDf rightDf)
  where
    streamingHashJoin assembleFn = do
        rightDf <- execute rightPlan
        let rightDf' = renameRightKeys keyPairs rightDf
            joinKeys = map fst keyPairs
            csSet = S.fromList joinKeys
            rightHashes = Join.buildHashColumn joinKeys rightDf'
            ci = Join.buildCompactIndex rightHashes
        leftStream <- buildStream leftPlan
        let next = do
                mBatch <- pullBatch leftStream
                case mBatch of
                    Nothing -> return Nothing
                    Just probeBatch -> do
                        let probeHashes = Join.buildHashColumn joinKeys probeBatch
                            (probeIxs, buildIxs) = Join.hashProbeKernel ci probeHashes
                        return . Just $ assembleFn csSet probeBatch rightDf' probeIxs buildIxs
        return (Stream next (closeStream leftStream))

    assembleLeftBatch csSet probeBatch rightDf' probeIxs buildIxs =
        let batchN = Core.nRows probeBatch
            matched =
                VU.accumulate
                    (\_ b -> b)
                    (VU.replicate batchN False)
                    (VU.map (,True) probeIxs)
            unmatchedIxs = VU.findIndices not matched
            allProbeIxs = probeIxs VU.++ unmatchedIxs
            allBuildIxs = buildIxs VU.++ VU.replicate (VU.length unmatchedIxs) (-1)
         in Join.assembleLeft csSet probeBatch rightDf' allProbeIxs allBuildIxs

    assembleInnerBatch = Join.assembleInner
buildStream (PhysicalSortMergeJoin jt keyPairs leftPlan rightPlan) = do
    leftDf <- execute leftPlan
    rightDf <- execute rightPlan
    materialized (performJoin jt keyPairs leftDf rightDf)

-- | Compact any dictionary- or broadcast-backed columns.
compactAggregateDF :: D.DataFrame -> D.DataFrame
compactAggregateDF df =
    D.fromColumns
        [ (name, compactCol (D.unsafeGetColumn name df))
        | name <- D.columnNames df
        ]
  where
    compactCol (C.Column lt pa) = C.Column lt (C.compactPhysical pa)

-- | One worker's loop: pull shared batches into a per-worker accumulator.
workerLoop ::
    Stream ->
    [T.Text] ->
    [E.NamedExpr] ->
    [E.NamedExpr] ->
    IO (Maybe D.DataFrame)
workerLoop childStream keys partialAggs mergeAggs = loop Nothing
  where
    loop !acc = do
        mb <- pullBatch childStream
        case mb of
            Nothing -> return acc
            Just batch -> do
                !partial <-
                    evaluate . D.forceDataFrame . compactAggregateDF $
                        Agg.aggregate partialAggs (Agg.groupBy keys batch)
                !next <- case acc of
                    Nothing -> return (Just partial)
                    Just a -> do
                        !merged <-
                            evaluate . D.forceDataFrame . compactAggregateDF $
                                Agg.aggregate mergeAggs (Agg.groupBy keys (a <> partial))
                        return (Just merged)
                loop next

-- | Merge a head accumulator with the rest of the workers' partials.
mergePartials ::
    [T.Text] ->
    [E.NamedExpr] ->
    D.DataFrame ->
    [D.DataFrame] ->
    IO D.DataFrame
mergePartials keys mergeAggs = go
  where
    go !acc [] = return acc
    go !acc (p : ps) = do
        !merged <-
            evaluate . D.forceDataFrame $
                Agg.aggregate mergeAggs (Agg.groupBy keys (acc <> p))
        go merged ps

isStreamableAgg :: E.SomeExpr -> Bool
isStreamableAgg (E.SomeExpr (E.Aggregation (E.CollectAgg _ _) _)) = False
isStreamableAgg (E.SomeExpr (E.Aggregation (E.FoldAgg _ Nothing (_ :: a -> b -> a)) _)) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> True
        Nothing -> False
isStreamableAgg (E.SomeExpr (E.Aggregation (E.FoldAgg _ (Just _) (_ :: a -> b -> a)) _)) =
    case testEquality (typeRep @a) (typeRep @Int) of
        Just Refl -> True
        Nothing ->
            case testEquality (typeRep @a) (typeRep @b) of
                Just Refl -> True
                Nothing -> False
isStreamableAgg (E.SomeExpr (E.Aggregation (E.MergeAgg op _ _ _ _) _)) =
    case E.builtinOf op of
        Just E.ACountDistinct -> False
        Just (E.ATopK _) -> False
        Just (E.ABottomK _) -> False
        _ -> True
isStreamableAgg _ = False

-- | Build the (partial, merge, finalizer) plan for streamable aggregates.
buildAggPlan ::
    [(T.Text, E.SomeExpr)] ->
    ( [(T.Text, E.SomeExpr)]
    , [(T.Text, E.SomeExpr)]
    , D.DataFrame -> D.DataFrame
    )
buildAggPlan aggs = foldl combine ([], [], id) (map processAgg aggs)
  where
    combine (p1, m1, f1) (p2, m2, f2) = (p1 ++ p2, m1 ++ m2, f1 . f2)

    -- Partial and merge steps are new operators, never the builtin itself.
    phase :: T.Text -> E.OpRef E.AggId -> E.OpRef E.AggId
    phase p ident = case ident of
        E.Builtin a -> E.Named (p <> E.aggName a)
        E.Named n -> E.Named (p <> n)
        E.Anonymous l -> E.Anonymous (p <> l)

    processAgg ::
        (T.Text, E.SomeExpr) ->
        ([(T.Text, E.SomeExpr)], [(T.Text, E.SomeExpr)], D.DataFrame -> D.DataFrame)
    processAgg (name, ue) = case ue of
        E.SomeExpr
            (E.Aggregation (E.FoldAgg n Nothing (f :: a -> b -> a)) (_ :: E.Expr b)) ->
                case testEquality (typeRep @a) (typeRep @b) of
                    Just Refl ->
                        ( [(name, ue)]
                        , [(name, E.SomeExpr (E.Aggregation (E.FoldAgg n Nothing f) (E.Col @a name)))]
                        , id
                        )
                    Nothing ->
                        case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl ->
                                ( [(name, ue)]
                                ,
                                    [
                                        ( name
                                        , E.SomeExpr
                                            ( E.Aggregation
                                                (E.FoldAgg (E.Builtin E.ASum) Nothing ((+) :: Int -> Int -> Int))
                                                (E.Col @Int name)
                                            )
                                        )
                                    ]
                                , id
                                )
                            Nothing -> ([(name, ue)], [(name, ue)], id)
        E.SomeExpr
            (E.Aggregation (E.FoldAgg n (Just _) (f :: a -> b -> a)) (_ :: E.Expr b)) ->
                case testEquality (typeRep @a) (typeRep @Int) of
                    Just Refl ->
                        ( [(name, ue)]
                        ,
                            [
                                ( name
                                , E.SomeExpr
                                    ( E.Aggregation
                                        (E.FoldAgg (E.Builtin E.ASum) Nothing ((+) :: Int -> Int -> Int))
                                        (E.Col @Int name)
                                    )
                                )
                            ]
                        , id
                        )
                    Nothing ->
                        case testEquality (typeRep @a) (typeRep @b) of
                            Just Refl ->
                                ( [(name, ue)]
                                , [(name, E.SomeExpr (E.Aggregation (E.FoldAgg n Nothing f) (E.Col @a name)))]
                                , id
                                )
                            Nothing -> ([(name, ue)], [(name, ue)], id)
        E.SomeExpr
            ( E.Aggregation
                    ( E.MergeAgg
                            n
                            seed
                            (step :: acc -> b -> acc)
                            (merge :: acc -> acc -> acc)
                            (fin :: acc -> a)
                        )
                    (inner :: E.Expr b)
                )
                | Just E.ACount <- E.builtinOf n
                , Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
                    ( [(name, ue)]
                    ,
                        [
                            ( name
                            , E.SomeExpr
                                ( E.Aggregation
                                    (E.FoldAgg (E.Builtin E.ASum) Nothing ((+) :: Int -> Int -> Int))
                                    (E.Col @Int name)
                                )
                            )
                        ]
                    , id
                    )
                | Just E.AMean <- E.builtinOf n
                , Just Refl <- testEquality (typeRep @a) (typeRep @Double)
                , Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
                    decomposeMeanAgg name inner
                | otherwise ->
                    let partialExpr =
                            E.SomeExpr
                                ( E.Aggregation
                                    (E.FoldAgg (phase "partial_" n) (Just seed) step)
                                    inner
                                )
                        mergeExpr =
                            E.SomeExpr
                                ( E.Aggregation
                                    (E.FoldAgg (phase "merge_" n) Nothing merge)
                                    (E.Col @acc name)
                                )
                        finalize df =
                            let accCol = D.unsafeGetColumn name df
                                finalCol =
                                    either
                                        (error "buildAggPlan: MergeAgg finalize failed")
                                        id
                                        (C.mapColumn @acc @a fin accCol)
                             in D.insertColumn name finalCol df
                     in ( [(name, partialExpr)]
                        , [(name, mergeExpr)]
                        , finalize
                        )
        _ -> ([(name, ue)], [(name, ue)], id)

-- | Factor @AMean@ into colimit-preserving @(ASum, ACount)@ + quotient readout.
decomposeMeanAgg ::
    T.Text ->
    E.Expr Double ->
    ([(T.Text, E.SomeExpr)], [(T.Text, E.SomeExpr)], D.DataFrame -> D.DataFrame)
decomposeMeanAgg name inner =
    ( [(sumName, partialSum), (cntName, partialCnt)]
    , [(sumName, mergeSum), (cntName, mergeCnt)]
    , finalize
    )
  where
    sumName = "__mean_sum_" <> name
    cntName = "__mean_cnt_" <> name
    partialSum =
        E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.ASum) Nothing (+)) inner)
    partialCnt =
        E.SomeExpr
            ( E.Aggregation
                (E.MergeAgg (E.Builtin E.ACount) (0 :: Int) (\c _ -> c + 1) (+) id)
                inner
            )
    mergeSum =
        E.SomeExpr
            (E.Aggregation (E.FoldAgg (E.Builtin E.ASum) Nothing (+)) (E.Col @Double sumName))
    mergeCnt =
        E.SomeExpr
            (E.Aggregation (E.FoldAgg (E.Builtin E.ASum) Nothing (+)) (E.Col @Int cntName))
    finalize df =
        case ( C.viewDoubleColumn (D.unsafeGetColumn sumName df)
             , C.viewIntColumn (D.unsafeGetColumn cntName df)
             ) of
            (Just (C.AllValid, sv), Just (C.AllValid, cv)) ->
                let mv = VU.zipWith (\s c -> if c == 0 then 0 / 0 else s / fromIntegral c) sv cv
                 in Sub.exclude [sumName, cntName] (D.insertColumn name (C.fromUnboxedVector mv) df)
            _ -> error "decomposeMeanAgg: unexpected accumulator column type"

-- | Columns requested by projection pushdown or an explicit scan schema.
selectedScanColumns :: ScanConfig -> Maybe [T.Text]
selectedScanColumns cfg = case scanProjectedCols cfg of
    Just cols -> Just cols
    Nothing -> case scanSchema cfg of
        Just s ->
            let ks = M.keys (elements s)
             in if null ks then Nothing else Just ks
        Nothing -> Nothing

-- | Scan a Parquet file, directory or glob; each file becomes one batch.
executeParquetScan :: FilePath -> ScanConfig -> IO Stream
executeParquetScan path cfg = do
    isDir <- doesDirectoryExist path
    let pat = if isDir then path </> "*" else path
    matches <- glob pat
    files <- filterM (fmap not . doesDirectoryExist) matches
    when (null files) $
        error ("executeParquetScan: no parquet files found for " ++ path)
    let opts =
            Parquet.defaultParquetReadOptions
                { Parquet.selectedColumns = selectedScanColumns cfg
                , Parquet.predicate = scanPushdownPredicate cfg
                }
    ref <- newIORef files
    return . mkStream $ do
        fs <- readIORef ref
        case fs of
            [] -> return Nothing
            (f : rest) -> do
                writeIORef ref rest
                -- One footer parse orders the selection and feeds the read.
                metadata <- Parquet.readMetadataFromPath f
                let names = Parquet.getColumnNames (drop 1 (unField (Thrift.schema metadata)))
                    opts' =
                        opts{Parquet.selectedColumns = fileOrder names <$> Parquet.selectedColumns opts}
                Just <$> Parquet.readParquetWithMetadata Nothing metadata opts' f

-- | Test for over eight projected columns unused by Top-K filter or sort keys.
shouldLateMaterialize :: [Perm.SortOrder] -> ScanConfig -> Bool
shouldLateMaterialize ords cfg =
    case selectedScanColumns cfg of
        Nothing -> False
        Just projCols ->
            let predCols = maybe [] E.getColumns (scanPushdownPredicate cfg)
                sortCols = concatMap Perm.sortOrderColumns ords
                narrowCols = L.nub (predCols ++ sortCols)
             in not (null narrowCols) && length projCols - length narrowCols > 8

-- | Defer decoding wide Parquet columns until the Top-K rows are known.
executeLateMaterializeTopK ::
    FilePath ->
    Parquet.FileMetadata ->
    Bool ->
    ScanConfig ->
    Int ->
    Int ->
    [Perm.SortOrder] ->
    IO D.DataFrame
executeLateMaterializeTopK path metadata widen cfg off n ords = do
    let names = Parquet.getColumnNames (drop 1 (unField (Thrift.schema metadata)))
        projCols = maybe names (fileOrder names) (selectedScanColumns cfg)
        predCols = maybe [] E.getColumns (scanPushdownPredicate cfg)
        sortCols = concatMap Perm.sortOrderColumns ords
        narrowCols = fileOrder names (L.nub (predCols ++ sortCols))
        narrowOpts =
            Parquet.defaultParquetReadOptions
                { Parquet.selectedColumns = Just narrowCols
                , Parquet.widenIntegers = widen
                }
    narrowDf <- Parquet.readParquetWithMetadata Nothing metadata narrowOpts path
    let !totalN = Core.nRows narrowDf
        withRowId =
            D.insertColumn
                "__lazy_row_id"
                (C.fromUnboxedVector (VU.enumFromN (0 :: Int) totalN))
                narrowDf
        filtered = case scanPushdownPredicate cfg of
            Nothing -> withRowId
            Just p -> Sub.filter p withRowId
        winners = Perm.topBy off n ords filtered
        winIds = case C.viewIntColumn (D.unsafeGetColumn "__lazy_row_id" winners) of
            Just (C.AllValid, v) -> v
            _ -> VU.empty
        fullOpts =
            Parquet.defaultParquetReadOptions
                { Parquet.selectedColumns = Just projCols
                , Parquet.selectedRows = Just winIds
                , Parquet.widenIntegers = widen
                }
    Parquet.readParquetWithMetadata Nothing metadata fullOpts path

-- | Scan a single Parquet file using pre-parsed footer metadata.
executeParquetScanWithMeta ::
    FilePath -> Parquet.FileMetadata -> Bool -> ScanConfig -> IO Stream
executeParquetScanWithMeta path metadata widen cfg = do
    let names = Parquet.getColumnNames (drop 1 (unField (Thrift.schema metadata)))
        opts =
            Parquet.defaultParquetReadOptions
                { Parquet.selectedColumns = fileOrder names <$> selectedScanColumns cfg
                , Parquet.predicate = scanPushdownPredicate cfg
                , Parquet.widenIntegers = widen
                }
    doneRef <- newIORef False
    return . mkStream $ do
        alreadyDone <- atomicModifyIORef' doneRef (True,)
        if alreadyDone
            then return Nothing
            else Just <$> Parquet.readParquetWithMetadata Nothing metadata opts path

-- | Thread-safe row-group-by-row-group streaming Parquet scan.
executeParquetScanStreaming ::
    FilePath -> Maybe Parquet.FileMetadata -> Bool -> ScanConfig -> IO Stream
executeParquetScanStreaming path mMeta widen cfg = do
    files <- case mMeta of
        Just _ -> pure [path]
        Nothing -> do
            isDir <- doesDirectoryExist path
            let pat = if isDir then path </> "*.parquet" else path
            matches <- glob pat
            fs <- filterM (fmap not . doesDirectoryExist) matches
            when (null fs) $
                error ("executeParquetScanStreaming: no parquet files found for " ++ path)
            pure (L.sort fs)
    workItems <- fmap concat $ forM files $ \f -> do
        metadata <- maybe (Parquet.readMetadataFromPath f) pure mMeta
        let names = Parquet.getColumnNames (drop 1 (unField (Thrift.schema metadata)))
            rgRows =
                map
                    (fromIntegral . unField . Thrift.rg_num_rows)
                    (unField (Thrift.row_groups metadata))
            rgStarts = scanl (+) 0 rgRows
            ranges = zip rgStarts (zipWith (+) rgStarts rgRows)
            baseOpts =
                Parquet.defaultParquetReadOptions
                    { Parquet.selectedColumns = fileOrder names <$> selectedScanColumns cfg
                    , Parquet.predicate = scanPushdownPredicate cfg
                    , Parquet.widenIntegers = widen
                    , Parquet.parallel = True
                    }
        pure [(f, metadata, baseOpts, rng) | rng <- ranges]
    rangesRef <- newIORef workItems
    return . mkStream $
        let nextBatch = do
                mItem <- atomicModifyIORef' rangesRef $ \case
                    [] -> ([], Nothing)
                    (r : rs) -> (rs, Just r)
                case mItem of
                    Nothing -> return Nothing
                    Just (f, metadata, baseOpts, rng) -> do
                        df <-
                            Parquet.readParquetWithMetadata
                                Nothing
                                metadata
                                baseOpts{Parquet.rowRange = Just rng}
                                f
                        if Core.nRows df == 0
                            then nextBatch
                            else return (Just df)
         in nextBatch

-- | Read options for a CSV scan: optional schema/projection plus separator.
scanReadOptions :: Char -> ScanConfig -> ReadOptions
scanReadOptions sep cfg =
    case mkSeparator sep of
        Left err -> throw err
        Right validSep ->
            let base = maybe defaultReadOptions schemaReadOptions (scanSchema cfg)
                withProj = case selectedScanColumns cfg of
                    Just cols ->
                        case mkColumnSelection cols of
                            Left err -> throw err
                            Right sel -> base{readColumns = Just sel}
                    Nothing -> base
             in withSeparator validSep withProj

-- | Sample the CSV header/prefix once to freeze inferred types across chunks.
resolveCsvReadOptions :: FilePath -> Char -> ScanConfig -> IO ReadOptions
resolveCsvReadOptions path sep cfg = do
    let baseOpts = scanReadOptions sep cfg
    case scanSchema cfg of
        Just _ -> pure baseOpts
        Nothing -> do
            sampleRes <- try @SomeException $ withFile path ReadMode $ \h -> do
                bs <- BS.hGet h (64 * 1024)
                case BS.elemIndexEnd 0x0A bs of
                    Nothing -> pure Nothing
                    Just lastNl ->
                        let prefix = BS.take (lastNl + 1) bs
                         in case BS.elemIndex 0x0A prefix of
                                Just firstNl | firstNl < lastNl -> do
                                    df <- decodeSeparatedStrict baseOpts prefix
                                    pure (Just (extractInferredTypes df))
                                _ -> pure Nothing
            case sampleRes of
                Right (Just types)
                    | not (null types) ->
                        pure baseOpts{typeSpec = SpecifyTypes types (typeSpec baseOpts)}
                _ -> pure baseOpts

extractInferredTypes :: D.DataFrame -> [(T.Text, SchemaType)]
extractInferredTypes df =
    Data.Maybe.mapMaybe
        (\name -> (name,) <$> (D.getColumn name df >>= columnToSchemaType))
        (D.columnNames df)

columnToSchemaType :: C.Column -> Maybe SchemaType
columnToSchemaType (C.Column lt _) = logicalToSchemaType lt
  where
    logicalToSchemaType :: C.LogicalType a -> Maybe SchemaType
    logicalToSchemaType (C.LNullable inner) = logicalToSchemaType inner
    logicalToSchemaType t
        | Data.Maybe.isJust (testEquality (C.logicalTypeRep t) (typeRep @Int)) =
            Just (schemaType @Int)
        | Data.Maybe.isJust (testEquality (C.logicalTypeRep t) (typeRep @Double)) =
            Just (schemaType @Double)
        | Data.Maybe.isJust (testEquality (C.logicalTypeRep t) (typeRep @T.Text)) =
            Just (schemaType @T.Text)
        | Data.Maybe.isJust (testEquality (C.logicalTypeRep t) (typeRep @Bool)) =
            Just (schemaType @Bool)
        | otherwise = Nothing

-- | Parallel CSV scan splitting the file at newlines into slices.
executeCsvScan :: FilePath -> Char -> CsvReader -> ScanConfig -> IO Stream
executeCsvScan path sep reader cfg = do
    nCaps <- getNumCapabilities
    header <- withFile path ReadMode C8.hGetLine
    baseOpts <- resolveCsvReadOptions path sep cfg
    chunkPaths <- splitCsvAtNewlines (max 1 nCaps) path

    let opts = inFileOrder (headerNames sep header) baseOpts
        batchSz = scanBatchSize cfg
    chunkDfs <- mapConcurrently (reader opts) chunkPaths
    mapM_ removeFile chunkPaths

    queue <- newTBQueueIO (fromIntegral (max 4 (2 * nCaps)))
    _ <- forkIO $ do
        forM_ chunkDfs $ \df ->
            forM_ (sliceIntoBatches batchSz df) $ \b ->
                atomically (writeTBQueue queue (Just b))
        atomically (writeTBQueue queue Nothing)
    return . mkStream $
        ( do
            mb <- atomically (readTBQueue queue)
            case mb of
                Nothing -> atomically (writeTBQueue queue Nothing) >> return Nothing
                Just df ->
                    let df' = case scanPushdownPredicate cfg of
                            Nothing -> df
                            Just p -> Sub.filter p df
                     in return (Just df')
        )

-- | Column names in a CSV header line.
headerNames :: Char -> BS.ByteString -> [T.Text]
headerNames sep =
    map (T.dropAround (\c -> c == '"' || c == '\r') . T.pack . C8.unpack)
        . C8.split sep
        . stripBom
  where
    stripBom b = Data.Maybe.fromMaybe b (BS.stripPrefix "\xEF\xBB\xBF" b)

-- | Read the selected columns in file order, like eager reads do.
inFileOrder :: [T.Text] -> ReadOptions -> ReadOptions
inFileOrder names opts =
    opts
        { readColumns =
            sortColumnSelectionOn (fileOrderPosition names) <$> readColumns opts
        }

-- | Order requested names as they appear in a file (matching by leaf name).
fileOrder :: [T.Text] -> [T.Text] -> [T.Text]
fileOrder names = L.sortOn (fileOrderPosition names)

-- | Position of a requested name in the file header (matching by leaf name).
fileOrderPosition :: [T.Text] -> T.Text -> Int
fileOrderPosition names r =
    Data.Maybe.fromMaybe
        (length names)
        (L.findIndex (\n -> n == r || leaf n == r) names)
  where
    leaf = T.takeWhileEnd (/= '.')

applyScanPredicate :: ScanConfig -> D.DataFrame -> D.DataFrame
applyScanPredicate cfg df = maybe df (`Sub.filter` df) (scanPushdownPredicate cfg)

stripUtf8Bom :: BS.ByteString -> BS.ByteString
stripUtf8Bom bytes = Data.Maybe.fromMaybe bytes (BS.stripPrefix "\xEF\xBB\xBF" bytes)

executeCsvScanStreaming ::
    FilePath -> Char -> CsvReader -> ScanConfig -> IO Stream
executeCsvScanStreaming path sep reader =
    executeCsvScanStreamingWith path sep (Left reader)

executeCsvScanStreamingBytes ::
    FilePath -> Char -> CsvBytesReader -> ScanConfig -> IO Stream
executeCsvScanStreamingBytes path sep reader cfg = do
    useFast <- canStreamWithPread path
    if useFast
        then executeCsvScanStreamingBytesFast path sep reader cfg
        else executeCsvScanStreamingBytesQueued path sep reader cfg

canStreamWithPread :: FilePath -> IO Bool
canStreamWithPread path = do
    eSize <- try @IOException (withFile path ReadMode hFileSize)
    case eSize of
        Right totalLen | totalLen > 68 * 1024 * 1024 -> do
            withFile path ReadMode $ \h -> do
                _ <- C8.hGetLine h
                not . hasQuotedNewline <$> BS.hGet h (64 * 1024)
        _ -> return False

hasQuotedNewline :: BS.ByteString -> Bool
hasQuotedNewline bs = go 0 False
  where
    !len = BS.length bs
    go !i !inQ
        | i >= len = False
        | otherwise =
            let !c = BSU.unsafeIndex bs i
             in if c == 0x22
                    then go (i + 1) (not inQ)
                    else (c == 0x0A && inQ) || go (i + 1) inQ

#if defined(mingw32_HOST_OS)
executeCsvScanStreamingBytesFast ::
    FilePath -> Char -> CsvBytesReader -> ScanConfig -> IO Stream
executeCsvScanStreamingBytesFast = executeCsvScanStreamingBytesQueued
#else
-- | Lock-free pool of reusable pinned buffers to avoid per-morsel page faults.
data BufferPool = BufferPool
    { bpCap :: !Int
    , bpFree :: !(IORef [ForeignPtr Word8])
    }

newBufferPool :: Int -> IO BufferPool
newBufferPool cap = BufferPool cap <$> newIORef []

withPooledBuffer :: BufferPool -> (ForeignPtr Word8 -> IO a) -> IO a
withPooledBuffer pool action = do
    buf <- acquire
    r <- bracketOnError (return buf) release (\_ -> action buf)
    release buf
    return r
  where
    acquire = do
        mb <- atomicModifyIORef' (bpFree pool) $ \case
            [] -> ([], Nothing)
            (b : bs) -> (bs, Just b)
        maybe (mallocForeignPtrBytes (bpCap pool)) return mb
    release b = atomicModifyIORef' (bpFree pool) (\bs -> (b : bs, ()))

-- | Open file descriptor guarded by a GC finalizer for concurrent @pread@s.
data PreadFile = PreadFile
    { pfFd :: !CInt
    , pfKeeper :: !(ForeignPtr Word8)
    , pfTotalLen :: !Int
    , pfBodyStart :: !Int
    }

openPreadFile :: FilePath -> IO (Maybe (BS.ByteString, PreadFile))
openPreadFile path = do
    (rawHeader, bodyStart, totalLen) <- withFile path ReadMode $ \h -> do
        sz <- fromIntegral <$> hFileSize h
        hdr <- C8.hGetLine h
        return (hdr, BS.length hdr + 1, sz)
    fd <- withCString path $ \cpath -> c_open cpath 0
    if fd < 0
        then return Nothing
        else do
            keeper <- newForeignPtr nullPtr (void (c_close fd))
            return (Just (rawHeader, PreadFile fd keeper totalLen bodyStart))

preadInto :: PreadFile -> ForeignPtr Word8 -> Int -> Int -> IO BS.ByteString
preadInto pf bufFP want off = do
    !nRead <-
        withForeignPtr (pfKeeper pf) $ \_ ->
            withForeignPtr bufFP $ \ptr ->
                go ptr 0
    return (BSI.fromForeignPtr bufFP 0 nRead)
  where
    go !ptr !got
        | got >= want = return got
        | otherwise = do
            r <-
                c_pread
                    (pfFd pf)
                    (ptr `plusPtr` got)
                    (fromIntegral (want - got))
                    (fromIntegral (off + got))
            let !n = fromIntegral r :: Int
            if n <= 0 then return got else go ptr (got + n)

-- | Parallel @pread@ morsel stream reusing pooled 512 KiB worker buffers.
executeCsvScanStreamingBytesFast ::
    FilePath -> Char -> CsvBytesReader -> ScanConfig -> IO Stream
executeCsvScanStreamingBytesFast path sep reader cfg = do
    mOpened <- openPreadFile path
    case mOpened of
        Nothing -> executeCsvScanStreamingBytesQueued path sep reader cfg
        Just (rawHeader, pf) -> do
            baseOpts <- resolveCsvReadOptions path sep cfg
            let hdrNames = headerNames sep (stripUtf8Bom rawHeader)
                opts =
                    (withHeaderNames hdrNames (inFileOrder hdrNames baseOpts))
                        { compactText = False
                        }
                morselBytes = 512 * 1024 :: Int
                bufCap = morselBytes + 4 * 1024
                bodyLen = max 0 (pfTotalLen pf - pfBodyStart pf)
                nSlices =
                    if bodyLen <= 0
                        then 0
                        else (bodyLen + morselBytes - 1) `div` morselBytes
            idxRef <- newIORef (0 :: Int)
            pool <- newBufferPool bufCap
            let decodeSlice slice
                    | BS.null slice = return Nothing
                    | otherwise = do
                        df <- applyScanPredicate cfg <$> reader opts slice
                        return (if Core.nRows df == 0 then Nothing else Just df)
                nextBatch = do
                    !k <- atomicModifyIORef' idxRef (\i -> (i + 1, i))
                    if k >= nSlices
                        then return Nothing
                        else do
                            mDf <- readPreadMorsel pf pool morselBytes k decodeSlice
                            maybe nextBatch (return . Just) mDf
            return (mkStream nextBatch)

readPreadMorsel ::
    PreadFile ->
    BufferPool ->
    Int ->
    Int ->
    (BS.ByteString -> IO (Maybe D.DataFrame)) ->
    IO (Maybe D.DataFrame)
readPreadMorsel pf pool morselBytes k decode =
    withPooledBuffer pool $ \bufFP -> do
        let !rawLo = pfBodyStart pf + k * morselBytes
            !want = min (bpCap pool) (pfTotalLen pf - rawLo)
        bufBS <- preadInto pf bufFP want rawLo
        let !nRead = BS.length bufBS
            !loOff = sliceStartOffset k bufBS nRead
        case sliceEndOffset pf morselBytes rawLo bufBS nRead of
            Just hiOff
                | hiOff > loOff -> decode (BS.take (hiOff - loOff) (BS.drop loOff bufBS))
                | otherwise -> return Nothing
            Nothing -> readOversizedMorsel pf morselBytes rawLo loOff (bpCap pool * 4) decode

sliceStartOffset :: Int -> BS.ByteString -> Int -> Int
sliceStartOffset 0 _ _ = 0
sliceStartOffset _ bufBS nRead = maybe nRead (+ 1) (BS.elemIndex 0x0A bufBS)

sliceEndOffset :: PreadFile -> Int -> Int -> BS.ByteString -> Int -> Maybe Int
sliceEndOffset pf morselBytes rawLo bufBS nRead
    | rawLo + morselBytes >= pfTotalLen pf = Just nRead
    | otherwise = (\i -> morselBytes + i + 1) <$> BS.elemIndex 0x0A (BS.drop morselBytes bufBS)

readOversizedMorsel ::
    PreadFile ->
    Int ->
    Int ->
    Int ->
    Int ->
    (BS.ByteString -> IO (Maybe D.DataFrame)) ->
    IO (Maybe D.DataFrame)
readOversizedMorsel pf morselBytes rawLo loOff cap decode = do
    let !want = min cap (pfTotalLen pf - rawLo)
    bigFP <- mallocForeignPtrBytes want
    bigBS <- preadInto pf bigFP want rawLo
    let !nR = BS.length bigBS
    if rawLo + nR >= pfTotalLen pf
        then decode (BS.drop loOff bigBS)
        else case BS.elemIndex 0x0A (BS.drop morselBytes bigBS) of
            Just i ->
                let !hi = morselBytes + i + 1
                 in decode (BS.take (hi - loOff) (BS.drop loOff bigBS))
            Nothing -> readOversizedMorsel pf morselBytes rawLo loOff (cap * 2) decode
#endif

-- | Sequential producer queue for small or multi-line quoted CSV streams.
executeCsvScanStreamingBytesQueued ::
    FilePath -> Char -> CsvBytesReader -> ScanConfig -> IO Stream
executeCsvScanStreamingBytesQueued path sep reader cfg = do
    nCaps <- getNumCapabilities
    schemaOpts <- resolveCsvReadOptions path sep cfg
    let morselBytes = 4 * 1024 * 1024 :: Int
        queueDepth = fromIntegral (max 16 (3 * nCaps))
    queue <- newTBQueueIO queueDepth
    optsRef <- newIORef schemaOpts
    _ <-
        forkFinally
            ( withFile path ReadMode $ \h -> do
                hSetBuffering h (BlockBuffering (Just (8 * 1024 * 1024)))
                rawHeader <- C8.hGetLine h
                let header = stripUtf8Bom rawHeader
                    headerPrefix = header <> BS.singleton nl
                    hdrNames = headerNames sep header
                    opts = (inFileOrder hdrNames schemaOpts){compactText = False}
                writeIORef optsRef opts
                let emit slice =
                        unless (BS.null slice) $ do
                            let !morsel = headerPrefix <> slice
                            atomically (writeTBQueue queue (Right (Just morsel)))
                    stripTrailingNl b
                        | not (BS.null b) && BSU.unsafeLast b == nl = BS.init b
                        | otherwise = b
                    loop !leftover = do
                        chunk <- BS.hGet h morselBytes
                        if BS.null chunk
                            then emit (stripTrailingNl leftover)
                            else do
                                let buf = if BS.null leftover then chunk else leftover <> chunk
                                case lastCompleteRecordNewline buf of
                                    Nothing -> loop buf
                                    Just i -> emit (BS.take i buf) >> loop (BS.drop (i + 1) buf)
                loop BS.empty
            )
            ( atomically
                . writeTBQueue queue
                . either (\(err :: SomeException) -> Left err) (const (Right Nothing))
            )
    let nextBatch = do
            item <- atomically (readTBQueue queue)
            case item of
                Left err -> throwIO err
                Right Nothing ->
                    atomically (writeTBQueue queue (Right Nothing)) >> return Nothing
                Right (Just morsel) -> do
                    opts <- readIORef optsRef
                    df <- applyScanPredicate cfg <$> reader opts morsel
                    if Core.nRows df == 0 then nextBatch else return (Just df)
    return (mkStream nextBatch)
  where
    nl :: Word8
    nl = 0x0A

executeCsvScanStreamingWith ::
    FilePath ->
    Char ->
    Either CsvReader CsvBytesReader ->
    ScanConfig ->
    IO Stream
executeCsvScanStreamingWith path sep reader cfg = do
    schemaOpts <- resolveCsvReadOptions path sep cfg
    let batchSz = scanBatchSize cfg
        windowBytes = 64 * 1024 * 1024 :: Int
    queue <- newTBQueueIO 8
    _ <-
        forkFinally
            ( withFile path ReadMode $ \h -> do
                rawHeader <- C8.hGetLine h
                let header = stripUtf8Bom rawHeader
                    hdrNames = headerNames sep header
                    opts = inFileOrder hdrNames schemaOpts
                    bytesOpts = (withHeaderNames hdrNames opts){compactText = False}
                let feed bytes =
                        unless (BS.null bytes) $ do
                            parsed <- case reader of
                                Right bytesReader -> bytesReader bytesOpts bytes
                                Left pathReader -> do
                                    let window = header <> BS.singleton nl <> bytes
                                    p <- emptySystemTempFile "lazy_csv_win_.csv"
                                    (BS.writeFile p window >> pathReader opts p)
                                        `finally` removeFile p
                            forM_ (sliceIntoBatches batchSz parsed) $ \b ->
                                atomically (writeTBQueue queue (Right (Just b)))
                    loop leftover = do
                        chunk <- BS.hGet h windowBytes
                        if BS.null chunk
                            then feed leftover
                            else do
                                let buf = leftover <> chunk
                                case lastCompleteRecordNewline buf of
                                    Nothing -> loop buf
                                    Just i -> feed (BS.take i buf) >> loop (BS.drop (i + 1) buf)
                loop BS.empty
            )
            ( \result ->
                atomically $
                    writeTBQueue queue $
                        case result of
                            Left err -> Left err
                            Right () -> Right Nothing
            )
    return . mkStream $ do
        item <- atomically (readTBQueue queue)
        case item of
            Left err -> throwIO err
            Right Nothing ->
                atomically (writeTBQueue queue (Right Nothing)) >> return Nothing
            Right (Just df) ->
                let df' = case scanPushdownPredicate cfg of
                        Nothing -> df
                        Just p -> Sub.filter p df
                 in return (Just df')
  where
    nl :: Word8
    nl = 0x0A

    stripUtf8Bom bytes =
        Data.Maybe.fromMaybe bytes (BS.stripPrefix "\xEF\xBB\xBF" bytes)

-- | Find the last record-ending LF in a CSV buffer.
lastCompleteRecordNewline :: BS.ByteString -> Maybe Int
lastCompleteRecordNewline bytes
    | not (BS.elem quote bytes) = BS.elemIndexEnd nl bytes
    | otherwise = go 0 False Nothing
  where
    !len = BS.length bytes

    -- Each read stays inside its bounds-checked branch (no shared guard).
    go !i !inside !lastNewline
        | i >= len = lastNewline
        | otherwise = case BSU.unsafeIndex bytes i of
            current
                | current == quote ->
                    if inside && quoteAt (i + 1)
                        then go (i + 2) True lastNewline
                        else go (i + 1) (not inside) lastNewline
                | current == nl && not inside -> go (i + 1) inside (Just i)
                | otherwise -> go (i + 1) inside lastNewline

    quoteAt !i
        | i >= len = False
        | otherwise = BSU.unsafeIndex bytes i == quote

    quote :: Word8
    quote = 0x22

    nl :: Word8
    nl = 0x0A

-- | Slice a 'DataFrame' into row-bounded batches of at most @n@ rows.
sliceIntoBatches :: Int -> D.DataFrame -> [D.DataFrame]
sliceIntoBatches n df =
    let total = Core.nRows df
        starts = [0, n .. total - 1]
     in [Sub.range (s, min (s + n) total) df | s <- starts]

-- | Split a CSV at newline boundaries into temp files, each with the header.
splitCsvAtNewlines :: Int -> FilePath -> IO [FilePath]
splitCsvAtNewlines n path = do
    bs <- BS.readFile path
    let (header, rest) = BS.break (== nl) bs
        body = BS.drop 1 rest
        bodyLen = BS.length body
        rawOffsets = [(bodyLen * i) `div` n | i <- [0 .. n]]
        snapped = 0 : map (snap body) (init (drop 1 rawOffsets)) ++ [bodyLen]
        ranges = zip snapped (drop 1 snapped)
        slices =
            [ BS.take (hi - lo) (BS.drop lo body)
            | (lo, hi) <- ranges
            , hi > lo
            ]
    forM slices $ \chunk -> do
        p <- emptySystemTempFile "lazy_csv_chunk_.csv"
        BS.writeFile p (header <> BS.singleton nl <> chunk)
        return p
  where
    nl :: Word8
    nl = 0x0A
    snap body off =
        case BS.elemIndex nl (BS.drop off body) of
            Just i -> off + i + 1
            Nothing -> BS.length body

-- | Join as the eager API does, after renaming right keys to left names.
performJoin ::
    Join.JoinType ->
    [(T.Text, T.Text)] ->
    D.DataFrame ->
    D.DataFrame ->
    D.DataFrame
performJoin jt keyPairs leftDf rightDf =
    Join.join jt (map fst keyPairs) leftDf (renameRightKeys keyPairs rightDf)

-- | Give each right key its left counterpart's name.
renameRightKeys :: [(T.Text, T.Text)] -> D.DataFrame -> D.DataFrame
renameRightKeys keyPairs =
    Core.renameMany [(r, l) | (l, r) <- keyPairs, l /= r]

-- * Local Window & Unnest Execution

-- | Explode an array expression into rows for any 'C.Columnable' element type.
executeUnnest :: T.Text -> SomeListExpr -> D.DataFrame -> D.DataFrame
executeUnnest outCol (SomeListExpr (expr :: E.Expr [e])) df
    | Core.nRows df == 0 = D.insertColumn outCol (C.fromList ([] :: [e])) df
    | otherwise =
        case Interp.interpret df expr of
            Left err -> throw err
            Right tcol ->
                case C.toVector @[e] (C.unwrapTypedColumn tcol) of
                    Left err -> throw err
                    Right vec ->
                        let pairs =
                                [ (i, el)
                                | (i, xs) <- zip [0 ..] (V.toList vec)
                                , el <- xs
                                ]
                            rowIxs = map fst pairs
                            elems = map snd pairs
                            expanded = Sub.selectRows rowIxs df
                         in D.insertColumn outCol (C.fromList elems) expanded

-- | Execute an ordered window function locally over a collected 'D.DataFrame'.
executeWindow ::
    T.Text -> WindowFunc -> WindowSpec -> D.DataFrame -> D.DataFrame
executeWindow outCol wf spec df
    | n == 0 = D.insertColumn outCol (emptyWindowCol wf) df
    | otherwise =
        let origIdxCol = "__df_win_orig_idx__"
            indexedDf =
                D.insertColumn
                    origIdxCol
                    (C.fromUnboxedVector (VU.enumFromN (0 :: Int) n))
                    df
            partGroups :: [[Int]]
            partGroups =
                if null (wsPartitionBy spec)
                    then [[0 .. n - 1]]
                    else
                        let gdf = G.groupBy (wsPartitionBy spec) df
                            layout = G.materializeGroupLayout gdf
                            nGroups = G.glGroupCount layout
                            offs = G.glGroupOffsets layout
                            rowIxs = G.glGroupedRows layout
                         in [ [rowIxs VU.! j | j <- [offs VU.! g .. offs VU.! (g + 1) - 1]]
                            | g <- [0 .. nGroups - 1]
                            ]
            sortedParts :: [(VU.Vector Int, D.DataFrame)]
            sortedParts =
                map
                    ( \ixs ->
                        let sub = Sub.selectRows ixs indexedDf
                            ordered =
                                if null (wsOrderBy spec)
                                    then sub
                                    else Perm.sortBy (wsOrderBy spec) sub
                            origIxs = case Core.columnAsIntVector (E.Col @Int origIdxCol) ordered of
                                Left err -> throw err
                                Right v -> v
                         in (origIxs, Sub.exclude [origIdxCol] ordered)
                    )
                    partGroups
            outColVal = evalWindowParts n wf spec sortedParts
         in D.insertColumn outCol outColVal df
  where
    n = Core.nRows df

emptyWindowCol :: WindowFunc -> C.Column
emptyWindowCol WRowNumber = C.fromList ([] :: [Int])
emptyWindowCol WRank = C.fromList ([] :: [Int])
emptyWindowCol WDenseRank = C.fromList ([] :: [Int])
emptyWindowCol (WLag _ (E.SomeExpr (_ :: E.Expr a)) _) = C.fromList ([] :: [Maybe a])
emptyWindowCol (WLead _ (E.SomeExpr (_ :: E.Expr a)) _) = C.fromList ([] :: [Maybe a])
emptyWindowCol (WFirstValue (E.SomeExpr (_ :: E.Expr a))) = C.fromList ([] :: [Maybe a])
emptyWindowCol (WLastValue (E.SomeExpr (_ :: E.Expr a))) = C.fromList ([] :: [Maybe a])
emptyWindowCol (WAgg (E.SomeExpr (_ :: E.Expr a))) = C.fromList ([] :: [a])

evalWindowParts ::
    Int -> WindowFunc -> WindowSpec -> [(VU.Vector Int, D.DataFrame)] -> C.Column
evalWindowParts totalN WRowNumber _ parts =
    scatterUnboxed totalN $
        concatMap
            (\(origIxs, pDf) -> zip (VU.toList origIxs) [1 .. Core.nRows pDf])
            parts
evalWindowParts totalN WRank spec parts =
    scatterUnboxed totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let keys = orderKeyRows spec pDf
                    ranks = computeRanks False keys
                 in zip (VU.toList origIxs) ranks
            )
            parts
evalWindowParts totalN WDenseRank spec parts =
    scatterUnboxed totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let keys = orderKeyRows spec pDf
                    ranks = computeRanks True keys
                 in zip (VU.toList origIxs) ranks
            )
            parts
evalWindowParts totalN (WLag off (E.SomeExpr (valExpr :: E.Expr a)) mDef) _ parts =
    scatterBoxed @(Maybe a) totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = evalExprVec pDf valExpr
                    defs = evalDefaultVec @a pDf mDef
                    len = V.length vals
                    res =
                        [ let j = i - off
                           in if j >= 0 && j < len
                                then Just (vals V.! j)
                                else fmap (V.! i) defs
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts
evalWindowParts totalN (WLead off (E.SomeExpr (valExpr :: E.Expr a)) mDef) _ parts =
    scatterBoxed @(Maybe a) totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = evalExprVec pDf valExpr
                    defs = evalDefaultVec @a pDf mDef
                    len = V.length vals
                    res =
                        [ let j = i + off
                           in if j >= 0 && j < len
                                then Just (vals V.! j)
                                else fmap (V.! i) defs
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts
evalWindowParts totalN (WFirstValue (E.SomeExpr (valExpr :: E.Expr a))) spec parts =
    scatterBoxed @(Maybe a) totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = evalExprVec pDf valExpr
                    len = V.length vals
                    keys = orderKeyRows spec pDf
                    numKeys = firstOrderNumericKeys spec pDf
                    res =
                        [ case frameBounds spec keys numKeys len i of
                            Just (lo, _) -> Just (vals V.! lo)
                            Nothing -> Nothing
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts
evalWindowParts totalN (WLastValue (E.SomeExpr (valExpr :: E.Expr a))) spec parts =
    scatterBoxed @(Maybe a) totalN $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = evalExprVec pDf valExpr
                    len = V.length vals
                    keys = orderKeyRows spec pDf
                    numKeys = firstOrderNumericKeys spec pDf
                    res =
                        [ case frameBounds spec keys numKeys len i of
                            Just (_, hi) -> Just (vals V.! hi)
                            Nothing -> Nothing
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts
evalWindowParts totalN (WAgg (E.SomeExpr (aggExpr :: E.Expr a))) spec parts =
    case tryFastPrefixAgg totalN aggExpr spec parts of
        Just col -> col
        Nothing ->
            scatterBoxed @a totalN $
                concatMap
                    ( \(origIxs, pDf) ->
                        let len = Core.nRows pDf
                            keys = orderKeyRows spec pDf
                            numKeys = firstOrderNumericKeys spec pDf
                            res =
                                [ case frameBounds spec keys numKeys len i of
                                    Nothing -> emptyFrameAggDefault aggExpr
                                    Just (lo, hi) ->
                                        let frameDf = Sub.selectRows [lo .. hi] pDf
                                            vals = evalExprVec frameDf aggExpr
                                         in vals V.! 0
                                | i <- [0 .. len - 1]
                                ]
                         in zip (VU.toList origIxs) res
                    )
                    parts

-- | Safe default value for a windowed aggregate over an empty window frame.
emptyFrameAggDefault :: forall a. (C.Columnable a) => E.Expr a -> a
emptyFrameAggDefault (E.Aggregation strat _) =
    case E.builtinOf (E.aggStrategyId strat) of
        Just E.ACount
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> 0
        Just E.ACountDistinct
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> 0
        Just E.ASum ->
            case numDict @a of
                Just Dict -> 0
                Nothing -> fallbackDefault
        Just E.AMean
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> 0 / 0
        _ -> fallbackDefault
  where
    fallbackDefault :: a
    fallbackDefault
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) = Nothing
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int64)) = Nothing
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) = Nothing
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) = Nothing
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Bool)) = Nothing
        | Just Dict <- numDict @a = 0
        | otherwise =
            error $
                "DataFrame.Lazy.Internal.Executor: empty window frame has no default for type "
                    ++ show (typeRep @a)
emptyFrameAggDefault _ =
    case numDict @a of
        Just Dict -> 0
        Nothing ->
            error $
                "DataFrame.Lazy.Internal.Executor: empty window frame has no default for type "
                    ++ show (typeRep @a)

-- | O(N) prefix-sum fast path for windowed @COUNT@, @SUM@, and @MEAN@.
tryFastPrefixAgg ::
    forall a.
    (C.Columnable a) =>
    Int ->
    E.Expr a ->
    WindowSpec ->
    [(VU.Vector Int, D.DataFrame)] ->
    Maybe C.Column
tryFastPrefixAgg totalN (E.Aggregation strat (inner :: E.Expr b)) spec parts =
    case E.builtinOf (E.aggStrategyId strat) of
        Just E.ACount
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
                Just . scatterUnboxed totalN $
                    concatMap
                        ( \(origIxs, pDf) ->
                            let len = Core.nRows pDf
                                keys = orderKeyRows spec pDf
                                numKeys = firstOrderNumericKeys spec pDf
                                res =
                                    [ maybe 0 (\(lo, hi) -> hi - lo + 1) (frameBounds spec keys numKeys len i)
                                    | i <- [0 .. len - 1]
                                    ]
                             in zip (VU.toList origIxs) res
                        )
                        parts
        Just E.ASum
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
            , Just Refl <- testEquality (typeRep @b) (typeRep @Int) ->
                Just $ fastSumCol @Int totalN inner spec parts
            | Just Refl <- testEquality (typeRep @a) (typeRep @Int64)
            , Just Refl <- testEquality (typeRep @b) (typeRep @Int64) ->
                Just $ fastSumCol @Int64 totalN inner spec parts
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
            , Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
                Just $ fastSumCol @Double totalN inner spec parts
        Just E.AMean
            | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
                case () of
                    _
                        | Just Refl <- testEquality (typeRep @b) (typeRep @Double) ->
                            Just $ fastMeanCol id totalN inner spec parts
                        | Just Refl <- testEquality (typeRep @b) (typeRep @Int) ->
                            Just $ fastMeanCol fromIntegral totalN inner spec parts
                        | Just Refl <- testEquality (typeRep @b) (typeRep @Int64) ->
                            Just $ fastMeanCol fromIntegral totalN inner spec parts
                        | otherwise -> Nothing
        _ -> Nothing
tryFastPrefixAgg _ _ _ _ = Nothing

fastSumCol ::
    forall t.
    (C.Columnable t, Num t, VU.Unbox t) =>
    Int -> E.Expr t -> WindowSpec -> [(VU.Vector Int, D.DataFrame)] -> C.Column
fastSumCol totalN inner spec parts =
    C.fromUnboxedVector . (VU.replicate totalN 0 VU.//) $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = VU.convert (evalExprVec pDf inner) :: VU.Vector t
                    prefix = VU.scanl' (+) 0 vals
                    len = VU.length vals
                    keys = orderKeyRows spec pDf
                    numKeys = firstOrderNumericKeys spec pDf
                    res =
                        [ case frameBounds spec keys numKeys len i of
                            Nothing -> 0
                            Just (lo, hi) -> (prefix VU.! (hi + 1)) - (prefix VU.! lo)
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts

fastMeanCol ::
    forall b.
    (C.Columnable b) =>
    (b -> Double) ->
    Int ->
    E.Expr b ->
    WindowSpec ->
    [(VU.Vector Int, D.DataFrame)] ->
    C.Column
fastMeanCol toDbl totalN inner spec parts =
    C.fromUnboxedVector . (VU.replicate totalN 0 VU.//) $
        concatMap
            ( \(origIxs, pDf) ->
                let vals = VU.fromList (map toDbl (V.toList (evalExprVec pDf inner)))
                    prefix = VU.scanl' (+) 0 vals
                    len = VU.length vals
                    keys = orderKeyRows spec pDf
                    numKeys = firstOrderNumericKeys spec pDf
                    res =
                        [ case frameBounds spec keys numKeys len i of
                            Nothing -> 0 / 0
                            Just (lo, hi) ->
                                ((prefix VU.! (hi + 1)) - (prefix VU.! lo))
                                    / fromIntegral (hi - lo + 1)
                        | i <- [0 .. len - 1]
                        ]
                 in zip (VU.toList origIxs) res
            )
            parts

evalExprVec :: (C.Columnable a) => D.DataFrame -> E.Expr a -> V.Vector a
evalExprVec df expr =
    case Interp.interpret df expr of
        Left err -> throw err
        Right tcol ->
            case C.toVector (C.unwrapTypedColumn tcol) of
                Left err -> throw err
                Right v -> v

evalDefaultVec ::
    forall a.
    (C.Columnable a) => D.DataFrame -> Maybe E.SomeExpr -> Maybe (V.Vector a)
evalDefaultVec _ Nothing = Nothing
evalDefaultVec df (Just (E.SomeExpr (defExpr :: E.Expr b))) =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> Just (evalExprVec df defExpr)
        Nothing -> Nothing

-- | Evaluate each 'SortOrder' expression into a structured 'Row.Row' per row.
orderKeyRows :: WindowSpec -> D.DataFrame -> V.Vector Row.Row
orderKeyRows spec pDf =
    let len = Core.nRows pDf
     in if null (wsOrderBy spec)
            then V.replicate len V.empty
            else
                let (keyNames, keyDf) =
                        L.foldl'
                            ( \(nms, accDf) (idx, ord) ->
                                let nm = "__df_win_ord_" <> T.pack (show (idx :: Int))
                                    se = case ord of
                                        Perm.Asc e -> E.SomeExpr e
                                        Perm.Desc e -> E.SomeExpr e
                                 in (nms ++ [nm], Trans.deriveMany [(nm, se)] accDf)
                            )
                            ([], pDf)
                            (zip [0 ..] (wsOrderBy spec))
                 in Row.toRowVector keyNames keyDf

-- | Extract numeric values of the first ORDER BY key for RANGE frames.
firstOrderNumericKeys ::
    WindowSpec -> D.DataFrame -> Maybe (Bool, VU.Vector Double)
firstOrderNumericKeys spec pDf = case wsOrderBy spec of
    [] -> Nothing
    (Perm.Asc e : _) -> extractNum False e
    (Perm.Desc e : _) -> extractNum True e
  where
    extractNum ::
        forall a. (C.Columnable a) => Bool -> E.Expr a -> Maybe (Bool, VU.Vector Double)
    extractNum isDesc e =
        let tr = typeRep @a
         in case () of
                _
                    | Just Refl <- testEquality tr (typeRep @Double) ->
                        Just (isDesc, VU.convert (evalExprVec pDf e))
                    | Just Refl <- testEquality tr (typeRep @Int) ->
                        Just (isDesc, VU.fromList (map fromIntegral (V.toList (evalExprVec pDf e))))
                    | Just Refl <- testEquality tr (typeRep @Int64) ->
                        Just (isDesc, VU.fromList (map fromIntegral (V.toList (evalExprVec pDf e))))
                    | Just Refl <- testEquality tr (typeRep @Int32) ->
                        Just (isDesc, VU.fromList (map fromIntegral (V.toList (evalExprVec pDf e))))
                    | Just Refl <- testEquality tr (typeRep @Float) ->
                        Just (isDesc, VU.fromList (map realToFrac (V.toList (evalExprVec pDf e))))
                    | otherwise -> Nothing

computeRanks :: Bool -> V.Vector Row.Row -> [Int]
computeRanks dense keys = go 0 1 1 Nothing
  where
    len = V.length keys
    go !i !rank !nextDense !prevKey
        | i >= len = []
        | otherwise =
            let k = keys V.! i
             in case prevKey of
                    Nothing -> 1 : go (i + 1) 1 2 (Just k)
                    Just pk
                        | pk == k -> rank : go (i + 1) rank nextDense (Just k)
                        | dense -> nextDense : go (i + 1) nextDense (nextDense + 1) (Just k)
                        | otherwise -> (i + 1) : go (i + 1) (i + 1) (nextDense + 1) (Just k)

frameBounds ::
    WindowSpec ->
    V.Vector Row.Row ->
    Maybe (Bool, VU.Vector Double) ->
    Int ->
    Int ->
    Maybe (Int, Int)
frameBounds spec keys mNumKeys len i =
    let frame = case wsFrame spec of
            Just f -> f
            Nothing
                | null (wsOrderBy spec) -> RowsFrame UnboundedPreceding UnboundedFollowing
                | otherwise -> RangeFrame UnboundedPreceding CurrentRow
        (lo, hi) = case frame of
            RowsFrame s e ->
                (rowBound i len s, rowBound i len e)
            RangeFrame s e ->
                let (pLo, pHi) = peerRange keys len i
                 in (rangeStartBound i pLo len s, rangeEndBound i pHi len e)
        lo' = max 0 lo
        hi' = min (len - 1) hi
     in if lo' <= hi' && len > 0 then Just (lo', hi') else Nothing
  where
    rowBound idx n b = case b of
        UnboundedPreceding -> 0
        Preceding k -> idx - k
        CurrentRow -> idx
        Following k -> idx + k
        UnboundedFollowing -> n - 1

    rangeStartBound idx pLo n b = case b of
        UnboundedPreceding -> 0
        CurrentRow -> pLo
        UnboundedFollowing -> n - 1
        Preceding k -> case mNumKeys of
            Just (False, vs) ->
                let target = (vs VU.! idx) - fromIntegral k
                 in firstMatching 0 (n - 1) (\j -> vs VU.! j >= target)
            Just (True, vs) ->
                let target = (vs VU.! idx) + fromIntegral k
                 in firstMatching 0 (n - 1) (\j -> vs VU.! j <= target)
            Nothing -> pLo
        Following k -> case mNumKeys of
            Just (False, vs) ->
                let target = (vs VU.! idx) + fromIntegral k
                 in firstMatching 0 (n - 1) (\j -> vs VU.! j >= target)
            Just (True, vs) ->
                let target = (vs VU.! idx) - fromIntegral k
                 in firstMatching 0 (n - 1) (\j -> vs VU.! j <= target)
            Nothing -> idx

    rangeEndBound idx pHi n b = case b of
        UnboundedPreceding -> 0
        CurrentRow -> pHi
        UnboundedFollowing -> n - 1
        Preceding k -> case mNumKeys of
            Just (False, vs) ->
                let target = (vs VU.! idx) - fromIntegral k
                 in lastMatching 0 (n - 1) (\j -> vs VU.! j <= target)
            Just (True, vs) ->
                let target = (vs VU.! idx) + fromIntegral k
                 in lastMatching 0 (n - 1) (\j -> vs VU.! j >= target)
            Nothing -> idx
        Following k -> case mNumKeys of
            Just (False, vs) ->
                let target = (vs VU.! idx) + fromIntegral k
                 in lastMatching 0 (n - 1) (\j -> vs VU.! j <= target)
            Just (True, vs) ->
                let target = (vs VU.! idx) - fromIntegral k
                 in lastMatching 0 (n - 1) (\j -> vs VU.! j >= target)
            Nothing -> pHi

    -- Binary search for smallest index in [loIdx, hiIdx] where p holds.
    firstMatching loIdx hiIdx p = go loIdx (hiIdx + 1)
      where
        go !l !r
            | l >= r = l
            | otherwise =
                let !mid = l + (r - l) `div` 2
                 in if p mid then go l mid else go (mid + 1) r

    -- Binary search for largest index in [loIdx, hiIdx] where p holds.
    lastMatching loIdx hiIdx p = go (loIdx - 1) hiIdx
      where
        go !l !r
            | l >= r = l
            | otherwise =
                let !mid = l + (r - l + 1) `div` 2
                 in if p mid then go mid r else go l (mid - 1)

peerRange :: V.Vector Row.Row -> Int -> Int -> (Int, Int)
peerRange keys len i =
    let k = keys V.! i
        goLo j
            | j > 0 && keys V.! (j - 1) == k = goLo (j - 1)
            | otherwise = j
        goHi j
            | j + 1 < len && keys V.! (j + 1) == k = goHi (j + 1)
            | otherwise = j
     in (goLo i, goHi i)

scatterUnboxed :: Int -> [(Int, Int)] -> C.Column
scatterUnboxed n pairs =
    C.fromUnboxedVector (VU.replicate n 0 VU.// pairs)

scatterBoxed :: forall a. (C.Columnable a) => Int -> [(Int, a)] -> C.Column
scatterBoxed n pairs =
    let sorted = map snd (L.sortOn fst pairs)
     in C.fromList (take n sorted)
