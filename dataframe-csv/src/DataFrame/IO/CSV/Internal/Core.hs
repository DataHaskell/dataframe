{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE Strict #-}

-- | The shared read pipeline behind every fast CSV entry point.
module DataFrame.IO.CSV.Internal.Core (
    readSeparatedCore,
) where

import qualified Data.List.NonEmpty as NE
import qualified Data.Map as M
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Vector as Vector
import qualified Data.Vector.Storable as VS

import Control.Exception (evaluate, throwIO)
import Control.Monad (when)
import Data.Char (ord)
import Data.Maybe (isJust)
import Data.Word (Word8)
import Debug.Trace (traceMarkerIO)

import DataFrame.IO.CSV.Internal.Index (
    CsvParseError (..),
    byteStringView,
    checkNoRaggedRows,
    classifyRowEnds,
    collectDataRows,
    getDelimiterIndicesPolicy,
 )
import DataFrame.IO.CSV.Internal.IndexSimd (
    ParIndex (..),
    getDelimiterIndicesPar,
    parHeaderWidth,
    parInitialLayout,
    parTotalRows,
    parUniformLayout,
 )
import DataFrame.IO.CSV.Internal.Options (
    HeaderSpec (..),
    RaggedRowPolicy (..),
    ReadOptions (..),
    UnclosedQuotePolicy (..),
    resolveSelection,
    schemaTypeMap,
    separatorChar,
 )
import DataFrame.IO.CSV.Internal.Parallel (
    BuiltColumn (..),
    SelectedColumn (..),
    autoChunkCount,
    buildAllColumns,
 )
import DataFrame.IO.CSV.Internal.Passes (ColumnEnv (..))
import DataFrame.IO.CSV.Internal.Slice (
    FieldCtx (..),
    extractField,
    stripBom,
 )
import DataFrame.Internal.DataFrame (DataFrame (..), forceDataFrame)
import DataFrame.Operations.Typing (effectiveSafeRead, parseWithTypes)

-- | A BOM-stripped CSV buffer together with its scanned delimiter index.
data ScannedCsv = ScannedCsv
    { scChunks :: !Int
    , scOpts :: !ReadOptions
    , scFileBytes :: !(VS.Vector Word8)
    , scContentLen :: !Int
    , scIndex :: !ParIndex
    , scTotalRows :: !Int
    }

-- | Resolved header schema and selected output columns.
data HeaderInfo = HeaderInfo
    { hiHeaderWidth :: !Int
    , hiDataStartRow :: !Int
    , hiColCount :: !Int
    , hiSelected :: !(Vector.Vector SelectedColumn)
    }

-- | Validated data rows and (possibly compacted) field-slicing context.
data RowLayout = RowLayout
    { rlCtx :: !FieldCtx
    , rlDataRows :: !(VS.Vector Int)
    , rlNumRow :: !Int
    }

-- | Run the read pipeline; @chunkSpec@ pins the chunk count if given.
readSeparatedCore ::
    Maybe Int ->
    ReadOptions ->
    VS.Vector Word8 ->
    IO DataFrame
readSeparatedCore chunkSpec opts fileRaw = do
    let separator = fromIntegral (ord (separatorChar (columnSeparator opts))) :: Word8
        (file, _) = stripBom fileRaw
        contentLen = VS.length file
    nChunks <- maybe (autoChunkCount contentLen) pure chunkSpec
    par <- scanDelimiters nChunks separator opts contentLen file
    traceMarkerIO "fastcsv:scan-done"
    let totalRows = parTotalRows par
    if totalRows == 0
        then return emptyDataFrame
        else
            buildDataFrame
                ScannedCsv
                    { scChunks = nChunks
                    , scOpts = opts
                    , scFileBytes = file
                    , scContentLen = contentLen
                    , scIndex = par
                    , scTotalRows = totalRows
                    }

scanDelimiters ::
    Int -> Word8 -> ReadOptions -> Int -> VS.Vector Word8 -> IO ParIndex
scanDelimiters nChunks separator opts contentLen file = do
    mPar <- getDelimiterIndicesPar (max 1 nChunks) separator contentLen file
    case mPar of
        Just par -> do
            when
                ( piEndsInQuote par
                    && onUnclosedQuote opts == RaiseOnUnclosedQuote
                )
                (throwIO CsvUnclosedQuote)
            pure par
        Nothing -> do
            is <-
                getDelimiterIndicesPolicy
                    (onUnclosedQuote opts)
                    separator
                    contentLen
                    file
            pure (ParIndex is (classifyRowEnds file contentLen is) False Nothing Nothing)

buildDataFrame :: ScannedCsv -> IO DataFrame
buildDataFrame csv = do
    let ctx = mkInitialFieldCtx csv
        header = resolveHeader (scOpts csv) ctx (parHeaderWidth (scIndex csv))
    if hiColCount header == 0
        then return emptyDataFrame
        else do
            -- Force selected columns before compacting so thunks drop index.
            Vector.mapM_ evaluate (hiSelected header)
            layout <- prepareRowLayout csv header ctx
            results <- buildColumns csv header layout
            pure $! assembleDataFrame csv header layout results

mkInitialFieldCtx :: ScannedCsv -> FieldCtx
mkInitialFieldCtx csv =
    FieldCtx
        { fcFile = scFileBytes csv
        , fcBS = byteStringView (scContentLen csv) (scFileBytes csv)
        , fcLayout = parInitialLayout (scIndex csv)
        , fcContentLen = scContentLen csv
        , fcTrim = trimUnquoted (scOpts csv)
        }

resolveHeader :: ReadOptions -> FieldCtx -> Int -> HeaderInfo
resolveHeader opts ctx headerWidth =
    let (names, dataStartRow, colCount) = case headerSpec opts of
            NoHeader ->
                (map (T.pack . show) [0 .. headerWidth - 1], 0, headerWidth)
            UseFirstRow ->
                (map (extractField ctx 0) [0 .. headerWidth - 1], 1, headerWidth)
            ProvideNames ns ->
                let nsList = NE.toList ns
                    positional = map (T.pack . show) [0 .. headerWidth - 1]
                    fullNames = nsList ++ drop (length nsList) positional
                 in (fullNames, 0, length fullNames)
     in HeaderInfo
            { hiHeaderWidth = headerWidth
            , hiDataStartRow = dataStartRow
            , hiColCount = colCount
            , hiSelected =
                Vector.fromList
                    [SelectedColumn nm ix | (nm, ix) <- resolveSelection opts names]
            }

prepareRowLayout :: ScannedCsv -> HeaderInfo -> FieldCtx -> IO RowLayout
prepareRowLayout csv header ctx = do
    let mUniform =
            parUniformLayout (scContentLen csv) (hiColCount header) (scIndex csv)
        uniformNoBlanks = isJust mUniform && hiHeaderWidth header >= 2
        (dataRows, numRow) = selectDataRows uniformNoBlanks csv header
    validateRowWidths csv header uniformNoBlanks dataRows
    traceMarkerIO "fastcsv:rows-done"
    ctx' <- evaluate (maybe ctx (\lay -> ctx{fcLayout = lay}) mUniform)
    traceMarkerIO "fastcsv:index-compacted"
    pure
        RowLayout
            { rlCtx = ctx'
            , rlDataRows = dataRows
            , rlNumRow = numRow
            }

selectDataRows ::
    Bool -> ScannedCsv -> HeaderInfo -> (VS.Vector Int, Int)
selectDataRows True csv header =
    let avail = max 0 (scTotalRows csv - hiDataStartRow header)
        capped =
            maybe avail (min avail . fromIntegral) (numRowsToRead (scOpts csv))
     in (VS.empty, capped)
selectDataRows False csv header =
    let par = scIndex csv
        dr0 =
            collectDataRows
                (scFileBytes csv)
                (piDelims par)
                (piRowEnds par)
                (scContentLen csv)
                (hiDataStartRow header)
                (scTotalRows csv)
        dr =
            maybe
                dr0
                (\cap -> VS.take (fromIntegral cap) dr0)
                (numRowsToRead (scOpts csv))
     in (dr, VS.length dr)

validateRowWidths ::
    ScannedCsv -> HeaderInfo -> Bool -> VS.Vector Int -> IO ()
validateRowWidths csv header uniformNoBlanks dataRows
    | onRaggedRow (scOpts csv) /= RaiseOnRagged = pure ()
    | uniformNoBlanks && hiHeaderWidth header /= hiColCount header =
        throwIO
            (CsvRaggedRow (hiDataStartRow header) (hiColCount header) (hiHeaderWidth header))
    | not uniformNoBlanks =
        checkNoRaggedRows (piRowEnds (scIndex csv)) dataRows (hiColCount header)
    | otherwise = pure ()

buildColumns ::
    ScannedCsv -> HeaderInfo -> RowLayout -> IO [BuiltColumn]
buildColumns csv header layout =
    VS.unsafeWith (scFileBytes csv) $ \filePtr -> do
        let env =
                ColumnEnv
                    { ceCtx = rlCtx layout
                    , ceRows = rlDataRows layout
                    , ceRowOffset = hiDataStartRow header
                    , ceNumRow = rlNumRow layout
                    , cePtr = filePtr
                    , ceTextHint = max 64 (scContentLen csv `div` hiColCount header)
                    , ceOpts = scOpts csv
                    }
        results <- buildAllColumns (scChunks csv) env (hiSelected header)
        traceMarkerIO "fastcsv:build-done"
        pure results

assembleDataFrame ::
    ScannedCsv ->
    HeaderInfo ->
    RowLayout ->
    [BuiltColumn] ->
    DataFrame
assembleDataFrame csv header layout results =
    let opts = scOpts csv
        columnNames = Vector.map selName (hiSelected header)
        numKept = Vector.length columnNames
        cols = Vector.fromListN numKept (map bcColumn results)
        deferredSchemaCols =
            S.fromList
                [ columnNames Vector.! c
                | (c, built) <- zip [0 ..] results
                , bcNeedsTypePass built
                ]
        colIndices = M.fromList (zip (Vector.toList columnNames) [0 ..])
        df = DataFrame cols colIndices (rlNumRow layout, numKept) M.empty
        resolveMode = effectiveSafeRead (safeRead opts) (safeReadOverrides opts)
        df' =
            if S.null deferredSchemaCols
                then df
                else
                    parseWithTypes
                        resolveMode
                        (M.restrictKeys (schemaTypeMap (typeSpec opts)) deferredSchemaCols)
                        df
     in if scChunks csv > 1 && S.null deferredSchemaCols
            then Vector.foldl' (\() c -> c `seq` ()) () cols `seq` df
            else forceDataFrame df'

-- | An empty 'DataFrame', for input with no delimiters.
emptyDataFrame :: DataFrame
emptyDataFrame = DataFrame Vector.empty M.empty (0, 0) M.empty
