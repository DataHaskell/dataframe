{-# LANGUAGE Strict #-}

-- | Chunk-parallel column extraction over newline-aligned row ranges.
module DataFrame.IO.CSV.Internal.Parallel (
    BuiltColumn (..),
    SelectedColumn (..),
    buildAllColumns,
    autoChunkCount,
) where

import qualified Data.Text as T
import qualified Data.Vector as Vector
import qualified Data.Vector.Storable as VS

import Control.Concurrent (getNumCapabilities)
import Control.Exception (evaluate, throwIO)
import Data.Either (partitionEithers)
import qualified Data.List as L
import Debug.Trace (traceMarkerIO)

import DataFrame.IO.CSV.Internal.Async (pooledSequence)
import DataFrame.IO.CSV.Internal.Columns
import DataFrame.IO.CSV.Internal.Options (ReadOptions (compactText))
import DataFrame.IO.CSV.Internal.Passes (NullSpec, PassCol (..))
import DataFrame.IO.CSV.Internal.TextMerge (mergeTextChunksPar)
import DataFrame.Internal.Column (Column, forceColumn)
import DataFrame.Internal.Column.Builder (concatColumns)
import DataFrame.Internal.Column.Encode (dictCompactColumn)
import DataFrame.Operations.Typing (SafeReadMode)

-- | Below this input size the fan-out overhead outweighs the parallelism.
parallelThresholdBytes :: Int
parallelThresholdBytes = 4 * 1024 * 1024

-- | Chunk count for an automatic read, 1 when sequential.
autoChunkCount :: Int -> IO Int
autoChunkCount contentLen = do
    caps <- getNumCapabilities
    pure $
        if caps <= 1 || contentLen < parallelThresholdBytes
            then 1
            else caps * 4

-- | A projected output column paired with its 0-based field index in the CSV.
data SelectedColumn = SelectedColumn
    { selName :: !T.Text
    , selFieldIx :: !Int
    }

-- | Half-open slice of logical data rows owned by one worker chunk.
data RowRange = RowRange
    { rrOffset :: !Int
    , rrLength :: !Int
    }

-- | One output column together with its resolved build plan.
data ColumnTarget = ColumnTarget
    { ctCol :: !SelectedColumn
    , ctPlan :: !ColumnPlan
    }

-- | One chunk's row range paired with the column output produced for it.
data ChunkPart = ChunkPart
    { cpRange :: !RowRange
    , cpCol :: !ChunkCol
    }

-- | Shared merge configuration (worker pool width and text-compaction flag).
data MergeCtx = MergeCtx
    { mcWidth :: !Int
    , mcCompactText :: !Bool
    }

-- | What one worker produced for one column over its chunk.
data ChunkCol
    = CCChain !ChunkOutcome
    | -- | @Left@ carries the global data-row index of the first failure.
      CCSchema !(Either Int PassCol)
    | -- | Fallback (cold-path) columns are built sequentially by the merger.
      CCSkip

-- | Splice homogeneous chunk passes (text chunks merge at the byte level).
mergePassCols :: Int -> [PassCol] -> IO Column
mergePassCols width ps@(PassText{} : _) =
    mergeTextChunksPar width [tc | PassText tc <- ps]
mergePassCols _ ps = pure $! concatColumns [c | PassFull c <- ps]

-- | Build every column, fanning the row range out over @nChunks@.
buildAllColumns ::
    Int -> ColumnEnv -> Vector.Vector SelectedColumn -> IO [BuiltColumn]
buildAllColumns nChunks env selected
    | chunks <= 1 =
        mapM
            (\sc -> buildColumn env (selName sc) (selFieldIx sc))
            (Vector.toList selected)
    | otherwise = do
        width <- getNumCapabilities
        targets <-
            mapM
                ( \sc ->
                    ColumnTarget sc
                        <$> evaluate (planColumn env (selName sc) (selFieldIx sc))
                )
                (Vector.toList selected)
        let ranges = chunkRanges chunks (ceNumRow env)
            mctx = MergeCtx width (compactText (ceOpts env))
        traceMarkerIO "fastcsv:fanout"
        perChunk <-
            pooledSequence width [runChunk env targets r | r <- ranges]
        traceMarkerIO "fastcsv:join-done"
        let byCol = L.transpose perChunk
        mapM_ (mapM_ (\cc -> cc `seq` pure ())) byCol
        -- Merge in parallel too, forcing each spliced column here.
        tasks <-
            mapM
                ( \(target, cols) -> evaluate (mergeTask mctx env target (zipWith ChunkPart ranges cols))
                )
                (zip targets byCol)
        merged <- pooledSequence width tasks
        traceMarkerIO "fastcsv:merge-done"
        pure merged
  where
    chunks = min nChunks (ceNumRow env)

mergeTask ::
    MergeCtx ->
    ColumnEnv ->
    ColumnTarget ->
    [ChunkPart] ->
    IO BuiltColumn
mergeTask mctx env target parts =
    case ctPlan target of
        PlanSchema mode _ t -> mergeSchema mctx (selName (ctCol target)) mode t parts
        _ -> forced (mergeColumn mctx env target parts)

-- | Splice a schema column's chunks; no 'ColumnEnv' capture by design.
mergeSchema ::
    MergeCtx ->
    T.Text ->
    SafeReadMode ->
    TargetType ->
    [ChunkPart] ->
    IO BuiltColumn
mergeSchema mctx name mode t parts =
    case partitionEithers [r | ChunkPart _ (CCSchema r) <- parts] of
        ([], cs) -> forced $ do
            c <- mergePassCols (mcWidth mctx) cs
            let c' = if mcCompactText mctx then dictCompactColumn c else c
            pure (BuiltColumn (finishMode mode c') False)
        (failed, _) -> throwIO (schemaError name t (minimum failed))

-- | Force the merged payload inside the task, not on the result walk.
forced :: IO BuiltColumn -> IO BuiltColumn
forced act = do
    built <- act
    forceColumn (bcColumn built) `seq` pure built

-- | Even split of @n@ rows into @k@ 'RowRange' slices.
chunkRanges :: Int -> Int -> [RowRange]
chunkRanges k n =
    [ RowRange (q * i + min i r) (q + if i < r then 1 else 0)
    | i <- [0 .. k - 1]
    ]
  where
    (q, r) = n `divMod` k

-- | Restrict an env to a row sub-range (builder hints scaled to match).
chunkEnv :: ColumnEnv -> RowRange -> ColumnEnv
chunkEnv env (RowRange off len) =
    env
        { ceRows =
            if VS.null (ceRows env)
                then VS.empty
                else VS.slice off len (ceRows env)
        , ceRowOffset = ceRowOffset env + off
        , ceNumRow = len
        , ceTextHint =
            max 64 ((ceTextHint env * len) `div` max 1 (ceNumRow env))
        }

-- | One worker: run every column's plan over one chunk of rows.
runChunk :: ColumnEnv -> [ColumnTarget] -> RowRange -> IO [ChunkCol]
runChunk env targets range = mapM build targets
  where
    cenv = chunkEnv env range
    build target =
        let col = selFieldIx (ctCol target)
         in case ctPlan target of
                PlanFallback{} -> pure CCSkip
                PlanSchema mode nspec t ->
                    CCSchema <$> runSchemaChunk cenv nspec mode t col (rrOffset range)
                PlanChain _ nspec steps checkAllNull ->
                    CCChain <$> runChainChunk cenv nspec steps checkAllNull col

-- | Splice one column's chunk results back together.
mergeColumn ::
    MergeCtx ->
    ColumnEnv ->
    ColumnTarget ->
    [ChunkPart] ->
    IO BuiltColumn
mergeColumn mctx env target parts = case ctPlan target of
    PlanFallback mode needsTypePass ->
        (`BuiltColumn` needsTypePass) <$> fallbackColumn env mode needsTypePass col
    PlanSchema mode _ t -> mergeSchema mctx (selName (ctCol target)) mode t parts
    PlanChain mode nspec steps _ -> do
        c <-
            mergeChain
                (mcWidth mctx)
                env
                nspec
                steps
                col
                [(r, oc) | ChunkPart r (CCChain oc) <- parts]
        let c' = if mcCompactText mctx then dictCompactColumn c else c
        pure (BuiltColumn (finishMode mode c') False)
  where
    col = selFieldIx (ctCol target)

-- | Merge chain-plan chunks, re-parsing narrower chunks as needed.
mergeChain ::
    Int ->
    ColumnEnv ->
    NullSpec ->
    [TargetType] ->
    Int ->
    [(RowRange, ChunkOutcome)] ->
    IO Column
mergeChain width env nspec targets col parts
    | null resolved = pure (allNullColumn (ceNumRow env))
    | otherwise = settle (maximum resolved)
  where
    resolved = [i | (_, Resolved i _) <- parts]
    settle cand = do
        results <- mapM (reparse cand) parts
        case sequence results of
            Just cs -> mergePassCols width cs
            Nothing -> settle (cand + 1)
    reparse cand (range, oc) = case oc of
        Resolved i c | i == cand -> pure (Just c)
        _ -> do
            r <- runTargetPass (chunkEnv env range) nspec col False (targets !! cand)
            pure (either (const Nothing) Just r)
