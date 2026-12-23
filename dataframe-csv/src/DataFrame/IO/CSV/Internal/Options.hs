{-# LANGUAGE OverloadedStrings #-}

-- | Configuration types for the CSV readers.
module DataFrame.IO.CSV.Internal.Options (
    Separator,
    separatorChar,
    mkSeparator,
    commaSeparator,
    tabSeparator,
    pipeSeparator,
    semicolonSeparator,
    spaceSeparator,
    ColumnSelection,
    selectedColumnNames,
    mkColumnSelection,
    columnSelectionFromMap,
    sortColumnSelectionOn,
    HeaderSpec (..),
    TypeSpec (..),
    RaggedRowPolicy (..),
    UnclosedQuotePolicy (..),
    ReadOptions (..),
    defaultReadOptions,
    withSchema,
    withColumns,
    withColumnNames,
    withSeparator,
    withSeparatorChar,
    withRowLimit,
    withHeaderNames,
    shouldInferFromSample,
    schemaTypeMap,
    typeInferenceSampleSize,
    resolveSelection,
    InvalidReadOptions (..),
) where

import qualified Data.List as L
import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.List.NonEmpty as NE
import qualified Data.Map.Strict as M
import qualified Data.Text as T

import Control.Exception (Exception, throw)
import DataFrame.Errors (DataFrameException (ColumnsNotFoundException))
import DataFrame.Operations.Typing (SafeReadMode (..))
import DataFrame.Schema (Schema (..), SchemaType)
import Numeric.Natural (Natural)

-- | A valid single-character field delimiter (cannot be '\"', '\\n', or '\\r').
newtype Separator = Separator {separatorChar :: Char}
    deriving (Eq, Show)

commaSeparator
    , tabSeparator
    , pipeSeparator
    , semicolonSeparator
    , spaceSeparator ::
        Separator
commaSeparator = Separator ','
tabSeparator = Separator '\t'
pipeSeparator = Separator '|'
semicolonSeparator = Separator ';'
spaceSeparator = Separator ' '

-- | Construct a 'Separator', rejecting characters that cannot delimit fields.
mkSeparator :: Char -> Either InvalidReadOptions Separator
mkSeparator c
    | c `elem` ['"', '\n', '\r'] =
        Left $
            InvalidReadOptions
                ["columnSeparator is " <> T.pack (show c) <> ", which cannot delimit fields"]
    | otherwise = Right (Separator c)

-- | A non-empty, duplicate-free ordered list of column names to read.
newtype ColumnSelection = ColumnSelection
    { selectedColumnNames :: NonEmpty T.Text
    }
    deriving (Eq, Show)

-- | Construct a 'ColumnSelection', rejecting empty or duplicate lists.
mkColumnSelection :: [T.Text] -> Either InvalidReadOptions ColumnSelection
mkColumnSelection [] =
    Left $
        InvalidReadOptions
            ["readColumns is an empty selection; omit it to read every column"]
mkColumnSelection cs@(x : xs)
    | not (null dups) =
        Left $
            InvalidReadOptions
                ["readColumns names " <> T.intercalate ", " dups <> " more than once"]
    | otherwise = Right (ColumnSelection (x :| xs))
  where
    dups = L.nub (cs L.\\ L.nub cs)

-- | Build a 'ColumnSelection' from a 'M.Map's keys, or 'Nothing' if empty.
columnSelectionFromMap :: M.Map T.Text a -> Maybe ColumnSelection
columnSelectionFromMap m = ColumnSelection <$> NE.nonEmpty (M.keys m)

-- | Reorder a 'ColumnSelection' by a key function, preserving uniqueness.
sortColumnSelectionOn ::
    (Ord b) => (T.Text -> b) -> ColumnSelection -> ColumnSelection
sortColumnSelectionOn f (ColumnSelection ne) =
    ColumnSelection (NE.sortWith f ne)

-- | Where a reader's column names come from.
data HeaderSpec
    = NoHeader
    | -- | Take names from the first row (the default).
      UseFirstRow
    | -- | Name the leading columns; any beyond the given list are numbered.
      ProvideNames (NonEmpty T.Text)
    deriving (Eq, Show)

-- | How a reader decides each column's type.
data TypeSpec
    = -- | Infer each column's type from the first @n@ rows.
      InferFromSample Int
    | -- | Pin the listed columns to their given types, with a fallback.
      SpecifyTypes [(T.Text, SchemaType)] TypeSpec
    | -- | Every column is read as 'Data.Text.Text', no inference at all.
      NoInference

-- | How the reader treats a row with the wrong field count.
data RaggedRowPolicy
    = -- | Fill missing cells with nulls and silently drop extras.
      PadWithNull
    | -- | Alias of 'PadWithNull' for callers who only care about extras.
      Truncate
    | -- | Raise a 'CsvParseError' on any row whose field count differs.
      RaiseOnRagged
    deriving (Eq, Show)

-- | How the reader treats an unclosed quoted field at EOF.
data UnclosedQuotePolicy
    = -- | Raise a 'CsvParseError'.  Default.
      RaiseOnUnclosedQuote
    | -- | Return the rows parsed before the stray quote; drop the rest.
      BestEffort
    deriving (Eq, Show)

-- | CSV read parameters (valid by construction).
data ReadOptions = ReadOptions
    { headerSpec :: HeaderSpec
    -- ^ Where to get the headers from. (default: UseFirstRow)
    , typeSpec :: TypeSpec
    -- ^ Whether/how to infer types. (default: InferFromSample 100)
    , safeRead :: SafeReadMode
    -- ^ Default 'SafeReadMode' for columns without an override.
    , safeReadOverrides :: [(T.Text, SafeReadMode)]
    -- ^ Per-column 'SafeReadMode' overrides; takes precedence over 'safeRead'.
    , dateFormat :: String
    -- ^ Format of date fields, as recognized by Data.Time.Format.
    , columnSeparator :: Separator
    -- ^ Character that separates column values.
    , numRowsToRead :: Maybe Natural
    -- ^ Maximum number of data rows to read ('Nothing' = all).
    , readColumns :: Maybe ColumnSelection
    -- ^ Columns to read ('Nothing' = all); unselected ones are never decoded.
    , missingIndicators :: [T.Text]
    -- ^ Values that should be read as `Nothing`.
    , onRaggedRow :: RaggedRowPolicy
    -- ^ How to treat rows with a non-header field count.
    , onUnclosedQuote :: UnclosedQuotePolicy
    -- ^ How to treat an unclosed quoted field at EOF.
    , trimUnquoted :: Bool
    -- ^ Strip whitespace from unquoted fields if True.
    , compactText :: Bool
    -- ^ Dictionary-compact low-cardinality text columns.
    }

-- | Pin column types from a 'Schema' while preserving the existing fallback.
withSchema :: Schema -> ReadOptions -> ReadOptions
withSchema schema opts =
    opts{typeSpec = SpecifyTypes (M.toList (elements schema)) (typeSpec opts)}

-- | Restrict reading to the selected columns, in the given order.
withColumns :: ColumnSelection -> ReadOptions -> ReadOptions
withColumns cols opts = opts{readColumns = Just cols}

-- | Fallible convenience builder for 'withColumns' from a plain list of names.
withColumnNames ::
    [T.Text] -> ReadOptions -> Either InvalidReadOptions ReadOptions
withColumnNames cols opts = (`withColumns` opts) <$> mkColumnSelection cols

-- | Override the field separator.
withSeparator :: Separator -> ReadOptions -> ReadOptions
withSeparator sep opts = opts{columnSeparator = sep}

-- | Fallible convenience builder for 'withSeparator' from a raw 'Char'.
withSeparatorChar ::
    Char -> ReadOptions -> Either InvalidReadOptions ReadOptions
withSeparatorChar sep opts = (`withSeparator` opts) <$> mkSeparator sep

-- | Cap the number of data rows read.
withRowLimit :: Natural -> ReadOptions -> ReadOptions
withRowLimit n opts = opts{numRowsToRead = Just n}

-- | Supply header names for a headerless file (empty list selects 'NoHeader').
withHeaderNames :: [T.Text] -> ReadOptions -> ReadOptions
withHeaderNames [] opts = opts{headerSpec = NoHeader}
withHeaderNames (n : ns) opts = opts{headerSpec = ProvideNames (n :| ns)}

-- | Whether a 'TypeSpec' still infers types from a sample.
shouldInferFromSample :: TypeSpec -> Bool
shouldInferFromSample (InferFromSample _) = True
shouldInferFromSample (SpecifyTypes _ fallback) = shouldInferFromSample fallback
shouldInferFromSample _ = False

-- | The explicit column/type pairs a 'TypeSpec' declares, if any.
schemaTypeMap :: TypeSpec -> M.Map T.Text SchemaType
schemaTypeMap (SpecifyTypes xs _) = M.fromList xs
schemaTypeMap _ = M.empty

-- | Reported when constructing an invalid 'Separator' or 'ColumnSelection'.
newtype InvalidReadOptions = InvalidReadOptions [T.Text]
    deriving (Eq)

instance Show InvalidReadOptions where
    show (InvalidReadOptions problems) =
        T.unpack
            (T.intercalate "\n" ("Invalid ReadOptions:" : map ("  - " <>) problems))

instance Exception InvalidReadOptions

-- | Resolve 'readColumns' against header names to (name, field index) pairs.
resolveSelection :: ReadOptions -> [T.Text] -> [(T.Text, Int)]
resolveSelection opts names = case readColumns opts of
    Nothing -> indexed
    Just sel ->
        let requested = NE.toList (selectedColumnNames sel)
         in case filter (`M.notMember` fieldIndex) requested of
                [] -> [(n, fieldIndex M.! n) | n <- requested]
                missing -> throw (ColumnsNotFoundException missing "readCsvWithOpts" names)
  where
    indexed = zip names [0 ..]
    fieldIndex = M.fromList indexed

-- | The sample size a 'TypeSpec' infers from; 0 if it never infers.
typeInferenceSampleSize :: TypeSpec -> Int
typeInferenceSampleSize (InferFromSample n) = n
typeInferenceSampleSize (SpecifyTypes _ fallback) = typeInferenceSampleSize fallback
typeInferenceSampleSize _ = 0

-- | The default 'ReadOptions': infer from 100 rows, header row, all data.
defaultReadOptions :: ReadOptions
defaultReadOptions =
    ReadOptions
        { headerSpec = UseFirstRow
        , typeSpec = InferFromSample 100
        , safeRead = NoSafeRead
        , safeReadOverrides = []
        , dateFormat = "%Y-%m-%d"
        , columnSeparator = commaSeparator
        , numRowsToRead = Nothing
        , readColumns = Nothing
        , missingIndicators =
            ["Nothing", "NULL", "", " ", "nan", "null", "N/A", "NaN", "NAN", "NA"]
        , onRaggedRow = PadWithNull
        , onUnclosedQuote = RaiseOnUnclosedQuote
        , trimUnquoted = False
        , compactText = True
        }
