{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE Strict #-}
{-# LANGUAGE TypeApplications #-}

-- | Resolves each column's target type up front into a 'ColumnPlan'.
module DataFrame.IO.CSV.Internal.Columns (
    ColumnEnv (..),
    ColumnPlan (..),
    BuiltColumn (..),
    TargetType,
    ChunkOutcome (..),
    buildColumn,
    planColumn,
    runChainChunk,
    runSchemaChunk,
    runTargetPass,
    fallbackColumn,
    allNullColumn,
    finishMode,
    schemaError,
) where

import qualified Data.Map as M
import qualified Data.Proxy as P
import qualified Data.Text as T
import qualified Data.Vector as V

import Control.Exception (ErrorCall (..), throwIO)
import Data.Bits (shiftR)
import Data.Maybe (isJust)
import Data.Time (Day)
import Data.Type.Equality (testEquality)
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word8)
import Type.Reflection (typeRep)

import DataFrame.IO.CSV.Internal.Options (
    ReadOptions (..),
    schemaTypeMap,
    shouldInferFromSample,
    typeInferenceSampleSize,
 )
import DataFrame.IO.CSV.Internal.Passes
import DataFrame.IO.CSV.Internal.Slice (extractField)
import DataFrame.Internal.Column (Column (BoxedColumn), ensureOptional)
import DataFrame.Internal.Column.Encode (dictCompactColumn)
import DataFrame.Operations.Typing (
    ParseOptions (..),
    ParsingAssumption (..),
    SafeReadMode (..),
    effectiveSafeRead,
    makeParsingAssumption,
    parseFromExamples,
 )
import DataFrame.Schema (SchemaType (..))

-- | Column types served by the direct byte-level passes (used for both
data TargetType = TBool | TInt | TDouble | TDate | TText

targetName :: TargetType -> String
targetName TBool = "Bool"
targetName TInt = "Int"
targetName TDouble = "Double"
targetName TDate = "Day"
targetName TText = "Text"

-- | Run one direct typed pass over the env's row range.
runTargetPass ::
    ColumnEnv -> NullSpec -> Int -> Bool -> TargetType -> IO PassResult
runTargetPass env nspec col nullOnFail target = case target of
    TBool -> boolPass env nspec col nullOnFail
    TInt -> intPass env nspec col nullOnFail
    TDouble -> doublePass env nspec col nullOnFail
    TDate -> datePass env nspec col nullOnFail
    TText -> Right . PassText <$> textPass env nspec col

-- | The documented fallback chain for each inference assumption (always ends in
chainFor :: ParsingAssumption -> [TargetType]
chainFor BoolAssumption = [TBool, TText]
chainFor IntAssumption = [TInt, TDouble, TText]
chainFor DoubleAssumption = [TDouble, TText]
chainFor DateAssumption = [TDate, TText]
chainFor TextAssumption = [TText]
chainFor NoAssumption = [TBool, TInt, TDouble, TDate, TText]

supportedType :: SchemaType -> Maybe TargetType
supportedType (SType (_ :: P.Proxy a))
    | isJust (testEquality (typeRep @a) (typeRep @Int)) = Just TInt
    | isJust (testEquality (typeRep @a) (typeRep @Double)) = Just TDouble
    | isJust (testEquality (typeRep @a) (typeRep @T.Text)) = Just TText
    | isJust (testEquality (typeRep @a) (typeRep @Bool)) = Just TBool
    | isJust (testEquality (typeRep @a) (typeRep @Day)) = Just TDate
    | otherwise = Nothing

-- | A built column and whether it still needs a deferred 'parseWithTypes' pass.
data BuiltColumn = BuiltColumn
    { bcColumn :: !Column
    , bcNeedsTypePass :: !Bool
    }

-- | How to build one column, resolved once per read.
data ColumnPlan
    = -- | Inference: fallback chain, optionally with an all-null pre-check.
      PlanChain !SafeReadMode !NullSpec ![TargetType] !Bool
    | PlanSchema !SafeReadMode !NullSpec !TargetType
    | -- | Text fallback for unsupported schema types or 'EitherRead'.
      PlanFallback !SafeReadMode !Bool

-- | Resolve a column's plan against the global (full-range) env.
planColumn :: ColumnEnv -> T.Text -> Int -> ColumnPlan
planColumn env name col = case mode of
    EitherRead -> PlanFallback mode (isJust schemaEntry)
    _ -> case schemaEntry of
        Nothing
            | shouldInferFromSample (typeSpec opts) -> chainPlan env mode col
            | otherwise -> PlanSchema mode (nullSpecFor opts mode) TText
        Just st -> case supportedType st of
            Just t -> PlanSchema mode (nullSpecFor opts mode) t
            Nothing -> PlanFallback mode True
  where
    opts = ceOpts env
    mode = effectiveSafeRead (safeRead opts) (safeReadOverrides opts) name
    schemaEntry = M.lookup name (schemaTypeMap (typeSpec opts))

-- | Classify a row sample with the existing assumption logic.
chainPlan :: ColumnEnv -> SafeReadMode -> Int -> ColumnPlan
chainPlan env mode col =
    PlanChain mode (nullSpecFor opts mode) (chainFor assumption) noAssumption
  where
    opts = ceOpts env
    ts = typeSpec opts
    sampleN =
        if shouldInferFromSample ts then typeInferenceSampleSize ts else 0
    nspec = nullSpecFor opts mode
    isNullT = isNullText nspec
    sample =
        V.generate
            (min sampleN (ceNumRow env))
            (\i -> extractField (ceCtx env) (rowAt env i) col)
    classified =
        V.map (\t -> if isNullT t then Nothing else Just t) sample
    assumption = makeParsingAssumption (dateFormat opts) classified
    noAssumption = case assumption of
        NoAssumption -> True
        _ -> False

-- | What a chain plan produced for one row range.
data ChunkOutcome = AllNullChunk | Resolved !Int !PassCol

-- | Run a fallback chain over the env's row range.
runChainChunk ::
    ColumnEnv -> NullSpec -> [TargetType] -> Bool -> Int -> IO ChunkOutcome
runChainChunk env nspec targets checkAllNull col = do
    allNull <- if checkAllNull then allNullPass env nspec col else pure False
    if allNull then pure AllNullChunk else go 0 targets
  where
    go i (t : rest) = do
        r <- runTargetPass env nspec col False t
        case r of
            Right c -> pure (Resolved i c)
            Left _ -> go (i + 1) rest
    go _ [] = error "fastcsv: type-fallback chain exhausted (TText must succeed)"

-- | Run a schema-typed pass over the env's row range.
runSchemaChunk ::
    ColumnEnv ->
    NullSpec ->
    SafeReadMode ->
    TargetType ->
    Int ->
    Int ->
    IO (Either Int PassCol)
runSchemaChunk env nspec mode t col rowOff = do
    r <- runTargetPass env nspec col (mode == MaybeRead) t
    pure (either (Left . (+ rowOff)) Right r)

-- | The error a schema column raises when a cell fails under 'NoSafeRead'.
schemaError :: T.Text -> TargetType -> Int -> ErrorCall
schemaError name t i =
    ErrorCall $
        "fastcsv: schema column "
            <> show name
            <> ": row "
            <> show i
            <> " does not parse as "
            <> targetName t

-- | The all-null column an all-null range resolves to (Maybe Text).
allNullColumn :: Int -> Column
allNullColumn n =
    BoxedColumn
        (Just (VU.replicate ((n + 7) `shiftR` 3) (0 :: Word8)))
        (V.replicate n (errorWithoutStackTrace "allNullColumn: null slot" :: T.Text))

-- | 'MaybeRead' columns keep their Maybe-ness even when fully valid.
finishMode :: SafeReadMode -> Column -> Column
finishMode MaybeRead = ensureOptional
finishMode _ = id

-- | Build one column sequentially over the full row range.
buildColumn :: ColumnEnv -> T.Text -> Int -> IO BuiltColumn
buildColumn env name col = case planColumn env name col of
    PlanFallback mode needsTypePass ->
        (`BuiltColumn` needsTypePass) <$> fallbackColumn env mode needsTypePass col
    PlanSchema mode nspec TText -> do
        c <- textPassCol env nspec col
        pure (BuiltColumn (finishMode mode (maybeCompact c)) False)
    PlanSchema mode nspec t -> do
        r <- runSchemaChunk env nspec mode t col 0
        c <- either (throwIO . schemaError name t) (pure . passColumn) r
        pure (BuiltColumn (finishMode mode (maybeCompact c)) False)
    PlanChain mode nspec steps checkAllNull -> do
        oc <- runChainChunk env nspec steps checkAllNull col
        let c = case oc of
                AllNullChunk -> allNullColumn (ceNumRow env)
                Resolved _ c' -> passColumn c'
        pure (BuiltColumn (finishMode mode (maybeCompact c)) False)
  where
    maybeCompact =
        if compactText (ceOpts env) then dictCompactColumn else id

-- | Text-materializing fallback for cold paths ('EitherRead' and custom types).
fallbackColumn :: ColumnEnv -> SafeReadMode -> Bool -> Int -> IO Column
fallbackColumn env mode needsTypePass col
    | needsTypePass = textPassCol env (nullSpecFor (ceOpts env) mode) col
    | otherwise = do
        let opts = ceOpts env
            ts = typeSpec opts
            parseOpts =
                ParseOptions
                    { missingValues = missingIndicators opts
                    , sampleSize =
                        if shouldInferFromSample ts
                            then typeInferenceSampleSize ts
                            else 0
                    , parseSafe = mode
                    , parseSafeOverrides = []
                    , parseDateFormat = dateFormat opts
                    }
            cells =
                V.generate
                    (ceNumRow env)
                    (\i -> extractField (ceCtx env) (rowAt env i) col)
        pure (parseFromExamples parseOpts cells)
