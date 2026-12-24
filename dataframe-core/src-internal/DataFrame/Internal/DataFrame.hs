{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE InstanceSigs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Internal.DataFrame (
    DataFrame (..),
    forceDataFrame,
    GroupedDataFrame (.., Grouped),
    CodeToGroup,
    IntKeyRange (..),
    DictKeyCodes (..),
    GroupLookup (..),
    groupLookupOf,
    groupIndexAt,
    fillGroupBlock,
    TruncateConfig (..),
    defaultTruncateConfig,
    DisplayOptions (..),
    defaultDisplayOptions,
    DisplayOption (..),
    applyDisplayOptions,
    NestedFormat (..),
    FloatFormat (..),
    IntFormat (..),
    CellFormatter (..),
    ColumnFormatter (..),
    rows,
    allRows,
    cols,
    allCols,
    cellWidth,
    allWidth,
    noTruncate,
    withFloatFormat,
    fixed,
    scientific,
    significant,
    percent,
    fraction,
    mixedFraction,
    thousands,
    withIntFormat,
    withNestedFormat,
    nestedSchema,
    withNullText,
    withFooter,
    noFooter,
    formatType,
    formatCol,
    formatColFloat,
    formatColInt,
    ellipsisText,
    toMarkdown,
    toMarkdown',
    toMarkdownWith,
    toTextWith,
    renderWith,
    asText,
    asTextWith,
    pickColumns,
    insertAt,
    truncateCell,
    empty,
    columnNames,
    insertColumn,
    fromColumns,
    getColumn,
    unsafeGetColumn,
    null,
    toCsv,
    toCsv',
    toSeparated,
    getRowAsText,
    showElement,
    stripJust,
    (=:),
    (|||),
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Exception (throw)
import Control.Monad.ST (ST)
import Data.Function (on)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.List (sortBy, (\\))
import Data.Maybe (fromMaybe, isJust)
import Data.Type.Equality (
    TestEquality (testEquality),
    type (:~:) (Refl),
    type (:~~:) (HRefl),
 )
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.Display.Format (
    CellFormatter (..),
    ColumnFormatter (..),
    FloatFormat (..),
    IntFormat (..),
    formatDouble,
    formatInteger,
    tryApplyCellFormatter,
    tryApplyColumnFormatter,
 )
import DataFrame.Display.Terminal.PrettyPrint (
    RenderFormat (..),
    showTable,
 )
import DataFrame.Errors (
    DataFrameException (ColumnsNotFoundException),
 )
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    columnLength,
    columnTypeString,
    expandColumn,
    forceColumn,
    fromList,
    leftExpandColumn,
    mappendColumnsEither,
    materializeMerged,
    parBackpermute2Int,
    sliceColumn,
    takeColumn,
 )
import DataFrame.Internal.Column.Bitmap (bitmapTestBit)
import DataFrame.Internal.Column.Merge (concatColumns)
import DataFrame.Internal.Control.Parallel (parThreshold)
import DataFrame.Internal.Data.PackedText (packedIndexText)
import DataFrame.Internal.Expression hiding (App)
import GHC.Conc (par, pseq)
import Text.Printf (printf)
import Type.Reflection (
    SomeTypeRep (..),
    TypeRep,
    Typeable,
    eqTypeRep,
    typeRep,
    withTypeable,
    pattern App,
 )
import Prelude hiding (null)

data DataFrame = DataFrame
    { columns :: V.Vector Column
    -- ^ Column-oriented storage: the frame is a vector of columns.
    , columnIndices :: M.Map T.Text Int
    -- ^ Keeps the column names in the order they were inserted in.
    , dataframeDimensions :: (Int, Int)
    -- ^ (rows, columns)
    , derivingExpressions :: M.Map T.Text SomeExpr
    }

-- | Force evaluation of all columns in a DataFrame.
forceDataFrame :: DataFrame -> DataFrame
forceDataFrame df@(DataFrame cols idx dims _exprs) =
    V.foldl' (\() c -> forceColumn c) () cols `seq` idx `seq` dims `seq` df

-- | Dense code-to-group-id remapping table, absent when codes equal group ids.
type CodeToGroup = VU.Vector Int

-- | Integer key column shifted by its minimum value into @[0, intKeyDomain)@.
data IntKeyRange = IntKeyRange
    { intKeyValues :: !(VU.Vector Int)
    , intKeyMin :: {-# UNPACK #-} !Int
    , intKeyDomain :: {-# UNPACK #-} !Int
    }
    deriving (Show)

-- | Dictionary-encoded 32-bit key column with codes in @[0, dictKeyDomain)@.
data DictKeyCodes = DictKeyCodes
    { dictKeyCodes :: !(VU.Vector Int32)
    , dictKeyDomain :: {-# UNPACK #-} !Int
    }
    deriving (Show)

-- | Unboxed first-order representations of row-to-group lookup.
data GroupLookup
    = DirectGroupIds !(VU.Vector Int)
    | OffsetIntKey {-# UNPACK #-} !IntKeyRange !(Maybe CodeToGroup)
    | DictCodeKey {-# UNPACK #-} !DictKeyCodes !(Maybe CodeToGroup)
    | DictPairKey
        {-# UNPACK #-} !DictKeyCodes
        {-# UNPACK #-} !DictKeyCodes
        !(Maybe CodeToGroup)
    | DictAndOffsetIntKey
        {-# UNPACK #-} !DictKeyCodes
        {-# UNPACK #-} !IntKeyRange
        !(Maybe CodeToGroup)
    | OffsetIntPairKey
        {-# UNPACK #-} !IntKeyRange
        {-# UNPACK #-} !IntKeyRange
        !(Maybe CodeToGroup)
    | ComputedGroupId (Int -> Int)

-- | Row grouping of a dataframe; can only be used with 'aggregate'.
data GroupedDataFrame = GroupedInternal
    { fullDataframe :: DataFrame
    , groupedColumns :: [T.Text]
    , valueIndices :: VU.Vector Int
    -- ^ Rows sorted by group id (stable); possibly an unevaluated thunk.
    , offsets :: VU.Vector Int
    , rowToGroup :: VU.Vector Int
    -- ^ rowToGroup[i] is the group index for row i, built on demand.
    , groupRepRows :: VU.Vector Int
    -- ^ First original row of each group, length nGroups. See laziness note.
    , rowGroupLookup :: Maybe GroupLookup
    -- ^ Direct row-to-group descriptor avoiding materializing rowToGroup.
    }

-- | Obtain the 'GroupLookup' descriptor without forcing 'rowToGroup' if direct.
groupLookupOf :: GroupedDataFrame -> GroupLookup
groupLookupOf gdf = case rowGroupLookup gdf of
    Just gl -> gl
    Nothing ->
        let rtg = rowToGroup gdf
         in rtg `seq` DirectGroupIds rtg

-- | Look up the group index of row @i@ without forcing 'rowToGroup' if direct.
groupIndexAt :: GroupedDataFrame -> (Int -> Int)
groupIndexAt gdf = case groupLookupOf gdf of
    DirectGroupIds rtg -> VU.unsafeIndex rtg
    OffsetIntKey (IntKeyRange v mn _) Nothing -> \i -> VU.unsafeIndex v i - mn
    OffsetIntKey (IntKeyRange v mn _) (Just ctg) ->
        \i -> VU.unsafeIndex ctg (VU.unsafeIndex v i - mn)
    DictCodeKey (DictKeyCodes s _) Nothing -> fromIntegral . VU.unsafeIndex s
    DictCodeKey (DictKeyCodes s _) (Just ctg) ->
        VU.unsafeIndex ctg . fromIntegral . VU.unsafeIndex s
    DictPairKey (DictKeyCodes s1 _) (DictKeyCodes s2 d2) mCtg ->
        let code i =
                fromIntegral (VU.unsafeIndex s1 i) * d2
                    + fromIntegral (VU.unsafeIndex s2 i)
         in maybe code (\ctg i -> VU.unsafeIndex ctg (code i)) mCtg
    DictAndOffsetIntKey (DictKeyCodes s1 _) (IntKeyRange v2 mn2 d2) mCtg ->
        let code i =
                fromIntegral (VU.unsafeIndex s1 i) * d2
                    + (VU.unsafeIndex v2 i - mn2)
         in maybe code (\ctg i -> VU.unsafeIndex ctg (code i)) mCtg
    OffsetIntPairKey (IntKeyRange v1 mn1 _) (IntKeyRange v2 mn2 d2) mCtg ->
        let code i =
                (VU.unsafeIndex v1 i - mn1) * d2 + (VU.unsafeIndex v2 i - mn2)
         in maybe code (\ctg i -> VU.unsafeIndex ctg (code i)) mCtg
    ComputedGroupId fn -> fn

-- | Decode group indices for rows @[lo, hi)@ into a 0-based L1 scratch buffer.
fillGroupBlock ::
    forall s. GroupLookup -> VUM.MVector s Int -> Int -> Int -> ST s ()
fillGroupBlock gl dst !lo !hi =
    let !len = hi - lo
        fillBy :: (Int -> Int) -> ST s ()
        fillBy f = go 0
          where
            go !j
                | j >= len = pure ()
                | otherwise = do
                    VUM.unsafeWrite dst j (f (lo + j))
                    go (j + 1)
        {-# INLINE fillBy #-}
        fillMapped :: Maybe CodeToGroup -> (Int -> Int) -> ST s ()
        fillMapped Nothing f = fillBy f
        fillMapped (Just ctg) f = fillBy (VU.unsafeIndex ctg . f)
        {-# INLINE fillMapped #-}
     in case gl of
            DirectGroupIds rtg ->
                VU.unsafeCopy (VUM.unsafeSlice 0 len dst) (VU.unsafeSlice lo len rtg)
            OffsetIntKey (IntKeyRange v !mn _) mCtg ->
                fillMapped mCtg (\i -> VU.unsafeIndex v i - mn)
            DictCodeKey (DictKeyCodes s _) mCtg ->
                fillMapped mCtg (fromIntegral . VU.unsafeIndex s)
            DictPairKey (DictKeyCodes s1 _) (DictKeyCodes s2 !d2) mCtg ->
                fillMapped mCtg $ \i ->
                    fromIntegral (VU.unsafeIndex s1 i) * d2
                        + fromIntegral (VU.unsafeIndex s2 i)
            DictAndOffsetIntKey (DictKeyCodes s1 _) (IntKeyRange v2 !mn2 !d2) mCtg ->
                fillMapped mCtg $ \i ->
                    fromIntegral (VU.unsafeIndex s1 i) * d2
                        + (VU.unsafeIndex v2 i - mn2)
            OffsetIntPairKey (IntKeyRange v1 !mn1 _) (IntKeyRange v2 !mn2 !d2) mCtg ->
                fillMapped mCtg $ \i ->
                    (VU.unsafeIndex v1 i - mn1) * d2
                        + (VU.unsafeIndex v2 i - mn2)
            ComputedGroupId fn -> fillBy fn
{-# INLINE fillGroupBlock #-}

-- | The historical five-field view of 'GroupedDataFrame'.
pattern Grouped ::
    DataFrame ->
    [T.Text] ->
    VU.Vector Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    GroupedDataFrame
pattern Grouped df cols vis offs rtg <- GroupedInternal df cols vis offs rtg _ _
    where
        Grouped df cols vis offs rtg =
            GroupedInternal
                df
                cols
                vis
                offs
                rtg
                -- Identity when all groups are singletons; else parallel.
                ( if VU.length offs - 1 == VU.length vis
                    then vis
                    else parBackpermute2Int vis offs
                )
                Nothing

{-# COMPLETE Grouped #-}

instance Show GroupedDataFrame where
    show (Grouped df cols _indices _os _rtg) =
        printf
            "{ keyColumns: %s groupedColumns: %s }"
            (show cols)
            (show (M.keys (columnIndices df) \\ cols))

instance Eq GroupedDataFrame where
    (==) (Grouped df cols _indices _os _rtg) (Grouped df' cols' _indices' _os' _rtg') = (df == df') && (cols == cols')

instance Eq DataFrame where
    (==) :: DataFrame -> DataFrame -> Bool
    a == b =
        M.keys (columnIndices a) == M.keys (columnIndices b)
            && foldr
                ( \(name, index) acc -> acc && (columns a V.!? index == (columns b V.!? (columnIndices b M.! name)))
                )
                True
                (M.toList $ columnIndices a)

instance Show DataFrame where
    show :: DataFrame -> String
    show = T.unpack . renderWith Plain defaultDisplayOptions

-- | Vertically merge two dataframes, padding unshared columns with Nothing.
instance Semigroup DataFrame where
    (<>) :: DataFrame -> DataFrame -> DataFrame
    (<>) a b =
        let
            addColumns a' b' df name
                | snd (dataframeDimensions a') == 0 && snd (dataframeDimensions b') == 0 = df
                | snd (dataframeDimensions a') == 0 = fromMaybe df $ do
                    col <- getColumn name b'
                    pure $ insertColumn name col df
                | snd (dataframeDimensions b') == 0 = fromMaybe df $ do
                    col <- getColumn name a'
                    pure $ insertColumn name col df
                | otherwise =
                    let
                        numRowsA = fst $ dataframeDimensions a'
                        numRowsB = fst $ dataframeDimensions b'
                        sumRows = numRowsA + numRowsB

                        optA = getColumn name a'
                        optB = getColumn name b'
                     in
                        case optB of
                            Nothing -> case optA of
                                Nothing ->
                                    insertColumn name (fromList ([] :: [T.Text])) df
                                Just a'' ->
                                    insertColumn name (expandColumn sumRows a'') df
                            Just b'' -> case optA of
                                Nothing ->
                                    insertColumn name (leftExpandColumn sumRows b'') df
                                Just a'' ->
                                    let concatedColumns = mappendColumnsEither a'' b''
                                     in insertColumn name concatedColumns df
            result = L.foldl' (addColumns a b) empty (columnNames a `L.union` columnNames b)
         in
            result
                { derivingExpressions = derivingExpressions a <> derivingExpressions b
                }

instance Monoid DataFrame where
    mempty = empty
    mconcat [] = empty
    mconcat [df] = df
    mconcat dfs = case filter (\d -> snd (dataframeDimensions d) > 0) dfs of
        [] -> allExprs `seq` empty{derivingExpressions = allExprs}
        [single] -> allExprs `seq` single{derivingExpressions = allExprs}
        nonEmpty@(df0 : rest) ->
            let idx0 = columnIndices df0
                ncols = M.size idx0
                homogeneousCol j =
                    let c0 = columns df0 V.! j
                     in all (\d -> sameMergeableColumn c0 (columns d V.! j)) rest
             in if all (\d -> columnIndices d == idx0) rest
                    && all homogeneousCol [0 .. ncols - 1]
                    then
                        let totalRows = sum [fst (dataframeDimensions d) | d <- nonEmpty]
                            mergeCol j = concatColumns [columns d V.! j | d <- nonEmpty]
                            mergedCols
                                | ncols > 1 && totalRows * ncols >= parThreshold =
                                    V.fromList (parMapCols mergeCol [0 .. ncols - 1])
                                | otherwise = V.generate ncols mergeCol
                         in totalRows `seq`
                                mergedCols `seq`
                                    allExprs `seq`
                                        DataFrame
                                            { columns = mergedCols
                                            , columnIndices = idx0
                                            , dataframeDimensions = (totalRows, ncols)
                                            , derivingExpressions = allExprs
                                            }
                    else foldr (<>) empty dfs
      where
        allExprs = M.unions (map derivingExpressions dfs)

parMapCols :: (a -> Column) -> [a] -> [Column]
parMapCols f xs =
    let ys = spawn xs
     in foldr pseq ys ys
  where
    forceMaybe Nothing = ()
    forceMaybe (Just bm) = bm `pseq` ()
    forceSpine (UnboxedColumn mb v) = forceMaybe mb `pseq` v `pseq` ()
    forceSpine (BoxedColumn mb v) = forceMaybe mb `pseq` v `pseq` ()
    forceSpine (PackedText mb p) = forceMaybe mb `pseq` p `pseq` ()
    forceSpine (MergedColumn l r) = forceSpine l `pseq` forceSpine r
    forceCol c = forceSpine c `pseq` c
    spawn [] = []
    spawn (x : rest) =
        let y = forceCol (f x)
            ys = spawn rest
         in y `par` (ys `pseq` (y : ys))

sameMergeableColumn :: Column -> Column -> Bool
sameMergeableColumn (UnboxedColumn _ (_ :: VU.Vector a)) (UnboxedColumn _ (_ :: VU.Vector b)) =
    isJust (testEquality (typeRep @a) (typeRep @b))
sameMergeableColumn (BoxedColumn _ (_ :: V.Vector a)) (BoxedColumn _ (_ :: V.Vector b)) =
    isJust (testEquality (typeRep @a) (typeRep @b))
sameMergeableColumn (PackedText _ _) (PackedText _ _) = True
sameMergeableColumn (PackedText _ _) (BoxedColumn _ (_ :: V.Vector b)) =
    isJust (testEquality (typeRep @T.Text) (typeRep @b))
sameMergeableColumn (BoxedColumn _ (_ :: V.Vector a)) (PackedText _ _) =
    isJust (testEquality (typeRep @a) (typeRep @T.Text))
sameMergeableColumn _ _ = False

-- | Merge dataframes horizontally, combining colliding columns with 'These'.
(|||) :: DataFrame -> DataFrame -> DataFrame
(|||) a b =
    let result =
            L.foldl'
                ( \acc name ->
                    let colB = unsafeGetColumn name b
                        col = maybe colB (`MergedColumn` colB) (getColumn name acc)
                     in insertColumn name col acc
                )
                a
                (columnNames b)
        nonCollidingB = M.withoutKeys (derivingExpressions b) (M.keysSet (columnIndices a))
     in result
            { derivingExpressions =
                derivingExpressions result <> nonCollidingB
            }

-- | Configures how a 'DataFrame' is rendered as truncated text.
data TruncateConfig = TruncateConfig
    { maxRows :: Int
    , maxColumns :: Int
    , maxCellWidth :: Int
    }
    deriving (Show, Eq)

-- | Sensible defaults for GHCi: 20 rows, 10 columns, 30 characters per cell.
defaultTruncateConfig :: TruncateConfig
defaultTruncateConfig =
    TruncateConfig{maxRows = 20, maxColumns = 10, maxCellWidth = 30}

-- | How nested 'DataFrame' values are summarized inside table cells.
data NestedFormat
    = -- | Dimensions only: @DataFrame (10 x 2)@.
      NestedDimensions
    | -- | Dimensions plus column names: @DataFrame (10 x 2) [a, b]@.
      NestedSchema
    | -- | Arbitrary custom formatter.
      NestedCustom (DataFrame -> T.Text)

-- | Full configuration for rendering a 'DataFrame' as text or Markdown.
data DisplayOptions = DisplayOptions
    { displayMaxRows :: Maybe Int
    -- ^ Row cap ('Nothing' = all rows). Default: @Just 20@.
    , displayMaxColumns :: Maybe Int
    -- ^ Column cap ('Nothing' = all columns). Default: @Just 10@.
    , displayMaxCellWidth :: Maybe Int
    -- ^ Cell width cap ('Nothing' = no clipping). Default: @Just 30@.
    , displayFloatFormat :: FloatFormat
    -- ^ Formatter for 'Double' / 'Float' columns. Default: 'DefaultFloat'.
    , displayIntFormat :: IntFormat
    -- ^ Formatter for integral columns. Default: 'DefaultInt'.
    , displayNestedFormat :: NestedFormat
    -- ^ Formatter for nested 'DataFrame' cells. Default: 'NestedDimensions'.
    , displayNullText :: T.Text
    -- ^ Representation of null values. Default: @"null"@.
    , displayShowFooter :: Bool
    -- ^ Append a truncation summary line in 'Plain' mode. Default: @True@.
    , displayTypeFormatters :: M.Map SomeTypeRep CellFormatter
    -- ^ Per-type custom formatters.
    , displayColumnFormatters :: M.Map T.Text ColumnFormatter
    -- ^ Per-column custom formatters (highest precedence).
    }

-- | Default terminal display options: 20 rows, 10 columns, 30-char cells.
defaultDisplayOptions :: DisplayOptions
defaultDisplayOptions =
    DisplayOptions
        { displayMaxRows = Just 20
        , displayMaxColumns = Just 10
        , displayMaxCellWidth = Just 30
        , displayFloatFormat = DefaultFloat
        , displayIntFormat = DefaultInt
        , displayNestedFormat = NestedDimensions
        , displayNullText = "null"
        , displayShowFooter = True
        , displayTypeFormatters = M.empty
        , displayColumnFormatters = M.empty
        }

-- | Composable modifier for 'DisplayOptions' (later options override earlier).
newtype DisplayOption = DisplayOption
    { runDisplayOption :: DisplayOptions -> DisplayOptions
    }

instance Semigroup DisplayOption where
    DisplayOption f <> DisplayOption g = DisplayOption (g . f)

instance Monoid DisplayOption where
    mempty = DisplayOption id

-- | Apply 'DisplayOption's left-to-right onto a base 'DisplayOptions'.
applyDisplayOptions :: [DisplayOption] -> DisplayOptions -> DisplayOptions
applyDisplayOptions opts base =
    L.foldl' (\acc (DisplayOption f) -> f acc) base opts

-- | Cap the number of displayed rows (non-positive values disable the cap).
rows :: Int -> DisplayOption
rows n = DisplayOption $ \o ->
    o{displayMaxRows = if n > 0 then Just n else Nothing}

-- | Display all rows without vertical truncation.
allRows :: DisplayOption
allRows = DisplayOption $ \o -> o{displayMaxRows = Nothing}

-- | Cap the number of displayed columns (non-positive values disable the cap).
cols :: Int -> DisplayOption
cols n = DisplayOption $ \o ->
    o{displayMaxColumns = if n > 0 then Just n else Nothing}

-- | Display all columns without horizontal collapsing.
allCols :: DisplayOption
allCols = DisplayOption $ \o -> o{displayMaxColumns = Nothing}

-- | Cap the width of individual cells (non-positive values disable clipping).
cellWidth :: Int -> DisplayOption
cellWidth n = DisplayOption $ \o ->
    o{displayMaxCellWidth = if n > 0 then Just n else Nothing}

-- | Display full cell contents without width clipping.
allWidth :: DisplayOption
allWidth = DisplayOption $ \o -> o{displayMaxCellWidth = Nothing}

-- | Disable all row, column, and cell-width truncation.
noTruncate :: DisplayOption
noTruncate = allRows <> allCols <> allWidth

-- | Set the 'FloatFormat' for floating-point columns.
withFloatFormat :: FloatFormat -> DisplayOption
withFloatFormat fmt = DisplayOption $ \o -> o{displayFloatFormat = fmt}

-- | Format floats with @n@ fixed decimal places, e.g. @fixed 2@ -> @3.14@.
fixed :: Int -> DisplayOption
fixed = withFloatFormat . Fixed

-- | Format floats in scientific notation with @n@ decimals, e.g. @3.14e0@.
scientific :: Int -> DisplayOption
scientific = withFloatFormat . Scientific

-- | Format floats to @n@ significant figures, e.g. @3.142@.
significant :: Int -> DisplayOption
significant = withFloatFormat . Significant

-- | Format floats as percentages with @n@ decimal places, e.g. @12.5%@.
percent :: Int -> DisplayOption
percent = withFloatFormat . Percent

-- | Format floats as improper fractions with den @<= maxDen@, e.g. @7/4@.
fraction :: Int -> DisplayOption
fraction = withFloatFormat . Fraction

-- | Format floats as mixed fractions with den @<= maxDen@, e.g. @1 3/4@.
mixedFraction :: Int -> DisplayOption
mixedFraction = withFloatFormat . MixedFraction

-- | Add a thousands separator to both floating-point and integral columns.
thousands :: Char -> DisplayOption
thousands sep = DisplayOption $ \o ->
    o
        { displayFloatFormat = WithThousands sep (displayFloatFormat o)
        , displayIntFormat = IntThousands sep
        }

-- | Set the 'IntFormat' for integral columns.
withIntFormat :: IntFormat -> DisplayOption
withIntFormat fmt = DisplayOption $ \o -> o{displayIntFormat = fmt}

-- | Set how nested 'DataFrame' cells are summarized.
withNestedFormat :: NestedFormat -> DisplayOption
withNestedFormat fmt = DisplayOption $ \o -> o{displayNestedFormat = fmt}

-- | Include column names in nested 'DataFrame' summaries.
nestedSchema :: DisplayOption
nestedSchema = withNestedFormat NestedSchema

-- | Customize the string used to render null cells (default @"null"@).
withNullText :: T.Text -> DisplayOption
withNullText t = DisplayOption $ \o -> o{displayNullText = t}

-- | Toggle the truncation footer in plain-text output.
withFooter :: Bool -> DisplayOption
withFooter b = DisplayOption $ \o -> o{displayShowFooter = b}

-- | Hide the truncation footer.
noFooter :: DisplayOption
noFooter = withFooter False

-- | Register a custom formatter for all columns of type @a@.
formatType :: forall a. (Typeable a) => (a -> T.Text) -> DisplayOption
formatType f = DisplayOption $ \o ->
    o
        { displayTypeFormatters =
            M.insert (SomeTypeRep (typeRep @a)) (CellFormatter f) (displayTypeFormatters o)
        }

-- | Register a custom typed formatter for a single column by name.
formatCol :: forall a. (Typeable a) => T.Text -> (a -> T.Text) -> DisplayOption
formatCol name f = DisplayOption $ \o ->
    o
        { displayColumnFormatters =
            M.insert name (TypedFormatter (CellFormatter f)) (displayColumnFormatters o)
        }

-- | Format a 'Double' or 'Float' column by name with a 'FloatFormat'.
formatColFloat :: T.Text -> FloatFormat -> DisplayOption
formatColFloat name fmt = DisplayOption $ \o ->
    o
        { displayColumnFormatters =
            M.insert name (ColFloatFormatter fmt) (displayColumnFormatters o)
        }

-- | Format a specific integral column with an 'IntFormat'.
formatColInt :: T.Text -> IntFormat -> DisplayOption
formatColInt name fmt = DisplayOption $ \o ->
    o
        { displayColumnFormatters =
            M.insert name (ColIntFormatter fmt) (displayColumnFormatters o)
        }

-- | Ellipsis character used to mark elided columns and clipped cells.
ellipsisText :: T.Text
ellipsisText = "\x2026"

-- | For showing the dataframe as markdown in notebooks.
toMarkdown :: DataFrame -> T.Text
toMarkdown = asText Markdown

-- | For showing the dataframe as a string markdown in notebooks.
toMarkdown' :: DataFrame -> String
toMarkdown' = T.unpack . toMarkdown

-- | Render a 'DataFrame' as Markdown with options (untruncated by default).
toMarkdownWith :: [DisplayOption] -> DataFrame -> T.Text
toMarkdownWith opts =
    renderWith
        Markdown
        ( applyDisplayOptions
            opts
            defaultDisplayOptions
                { displayMaxRows = Nothing
                , displayMaxColumns = Nothing
                , displayMaxCellWidth = Nothing
                , displayShowFooter = False
                }
        )

-- | Render a 'DataFrame' as plain text with formatting/truncation options.
toTextWith :: [DisplayOption] -> DataFrame -> T.Text
toTextWith opts = renderWith Plain (applyDisplayOptions opts defaultDisplayOptions)

asText :: RenderFormat -> DataFrame -> T.Text
asText fmt = asTextWith fmt Nothing

asTextWith :: RenderFormat -> Maybe TruncateConfig -> DataFrame -> T.Text
asTextWith fmt mTrunc =
    renderWith
        fmt
        (truncateConfigToDisplayOptions mTrunc){displayShowFooter = False}

truncateConfigToDisplayOptions :: Maybe TruncateConfig -> DisplayOptions
truncateConfigToDisplayOptions Nothing =
    defaultDisplayOptions
        { displayMaxRows = Nothing
        , displayMaxColumns = Nothing
        , displayMaxCellWidth = Nothing
        }
truncateConfigToDisplayOptions (Just cfg) =
    defaultDisplayOptions
        { displayMaxRows = if maxRows cfg > 0 then Just (maxRows cfg) else Nothing
        , displayMaxColumns =
            if maxColumns cfg > 0 then Just (maxColumns cfg) else Nothing
        , displayMaxCellWidth =
            if maxCellWidth cfg > 0 then Just (maxCellWidth cfg) else Nothing
        }

-- | Render a 'DataFrame' according to 'RenderFormat' and 'DisplayOptions'.
renderWith :: RenderFormat -> DisplayOptions -> DataFrame -> T.Text
renderWith fmt opts d =
    let allHeaders =
            map fst (sortBy (compare `on` snd) (M.toList (columnIndices d)))
        nCols = length allHeaders
        (totalRows, _) = dataframeDimensions d

        rowCap = case displayMaxRows opts of
            Just r | r > 0 -> min totalRows r
            _ -> totalRows

        mTrunc =
            Just
                TruncateConfig
                    { maxRows = fromMaybe 0 (displayMaxRows opts)
                    , maxColumns = fromMaybe 0 (displayMaxColumns opts)
                    , maxCellWidth = fromMaybe 0 (displayMaxCellWidth opts)
                    }

        (visibleHeaders, ellipsisAt) = pickColumns mTrunc nCols allHeaders

        lookupCol name =
            fmap
                (takeColumn rowCap)
                ((V.!?) (columns d) ((M.!) (columnIndices d) name))
        survivingCols = map lookupCol visibleHeaders
        survivingTypes = map (maybe "" (T.pack . columnTypeString)) survivingCols
        survivingData =
            zipWith
                (maybe V.empty . columnToFormattedTextVec opts)
                visibleHeaders
                survivingCols

        clipCell = case displayMaxCellWidth opts of
            Just w | w > 0 -> truncateCell w
            _ -> id

        (finalHeaders, finalTypes, finalCols) = case ellipsisAt of
            Nothing -> (visibleHeaders, survivingTypes, survivingData)
            Just i ->
                let ellipsisCol = V.replicate rowCap ellipsisText
                 in ( insertAt i ellipsisText visibleHeaders
                    , insertAt i ellipsisText survivingTypes
                    , insertAt i ellipsisCol survivingData
                    )

        body =
            showTable
                fmt
                (map clipCell finalHeaders)
                (map clipCell finalTypes)
                (map (V.map clipCell) finalCols)

        shownCols = length visibleHeaders
        footer
            | fmt == Plain && displayShowFooter opts =
                case (rowCap < totalRows, shownCols < nCols) of
                    (True, True) ->
                        "\nShowing "
                            <> T.pack (show rowCap)
                            <> " of "
                            <> T.pack (show totalRows)
                            <> " rows, "
                            <> T.pack (show shownCols)
                            <> " of "
                            <> T.pack (show nCols)
                            <> " columns"
                    (True, False) ->
                        "\nShowing "
                            <> T.pack (show rowCap)
                            <> " rows out of "
                            <> T.pack (show totalRows)
                    (False, True) ->
                        "\nShowing "
                            <> T.pack (show shownCols)
                            <> " of "
                            <> T.pack (show nCols)
                            <> " columns"
                    (False, False) -> T.empty
            | otherwise = T.empty
     in body <> footer

-- | Decide which columns survive horizontal truncation.
pickColumns ::
    Maybe TruncateConfig ->
    Int ->
    [a] ->
    ([a], Maybe Int)
pickColumns mTrunc nCols xs = case mTrunc of
    Just cfg
        | let c = maxColumns cfg
        , c > 0
        , nCols > c + 1 ->
            let leftN = (c + 1) `div` 2
                rightN = c - leftN
             in ( Prelude.take leftN xs ++ Prelude.drop (nCols - rightN) xs
                , Just leftN
                )
    _ -> (xs, Nothing)

-- | Splice @x@ into @xs@ at index @i@ (0-based), shifting later elements right.
insertAt :: Int -> a -> [a] -> [a]
insertAt i x xs = let (l, r) = splitAt i xs in l ++ x : r

-- | Cap a single cell's rendered length, appending an ellipsis when shortened.
truncateCell :: Int -> T.Text -> T.Text
truncateCell n t
    | n <= 0 = t
    | T.compareLength t n /= GT = t
    | n == 1 = ellipsisText
    | otherwise = T.take (n - 1) t <> ellipsisText

-- | O(1) Creates an empty dataframe
empty :: DataFrame
empty =
    DataFrame
        { columns = V.empty
        , columnIndices = M.empty
        , dataframeDimensions = (0, 0)
        , derivingExpressions = M.empty
        }

-- | O(k) Get column names of the DataFrame in order of insertion.
columnNames :: DataFrame -> [T.Text]
columnNames = map fst . sortBy (compare `on` snd) . M.toList . columnIndices
{-# INLINE columnNames #-}

-- | Insert a column into a DataFrame, replacing any column of the same name.
insertColumn :: T.Text -> Column -> DataFrame -> DataFrame
insertColumn name column d =
    let
        (r, c) = dataframeDimensions d
        n = max (columnLength column) r
        exprs = M.delete name (derivingExpressions d)
     in
        case M.lookup name (columnIndices d) of
            Just i ->
                DataFrame
                    (V.map (expandColumn n) (columns d V.// [(i, column)]))
                    (columnIndices d)
                    (n, c)
                    exprs
            Nothing ->
                DataFrame
                    (V.map (expandColumn n) (columns d `V.snoc` column))
                    (M.insert name c (columnIndices d))
                    (n, c + 1)
                    exprs

-- | Build a DataFrame from @(name, column)@ pairs using 'insertColumn'.
fromColumns :: [(T.Text, Column)] -> DataFrame
fromColumns = L.foldl' (\df (name, column) -> insertColumn name column df) empty

mkColumn :: (Columnable a) => T.Text -> [a] -> (T.Text, Column)
mkColumn name column = (name, fromList column)

infix 1 =:
(=:) :: (Columnable a) => T.Text -> [a] -> (T.Text, Column)
(=:) = mkColumn

-- | Safely retrieve a column by name, or 'Nothing' if it does not exist.
getColumn :: T.Text -> DataFrame -> Maybe Column
getColumn name df
    | null df = Nothing
    | otherwise = do
        i <- columnIndices df M.!? name
        columns df V.!? i

-- | Retrieve a column by name, throwing 'ColumnsNotFoundException' if absent.
unsafeGetColumn :: T.Text -> DataFrame -> Column
unsafeGetColumn name df = case getColumn name df of
    Nothing -> throw $ ColumnsNotFoundException [name] "" (M.keys $ columnIndices df)
    Just col -> col

-- | Checks if the dataframe is empty (has no columns).
null :: DataFrame -> Bool
null df = V.null (columns df)

-- | Convert a DataFrame to a CSV (comma-separated) text.
toCsv :: DataFrame -> T.Text
toCsv = toSeparated ','

-- | Convert a DataFrame to a CSV (comma-separated) string.
toCsv' :: DataFrame -> String
toCsv' = T.unpack . toSeparated ','

-- | Convert a DataFrame to a text representation with a custom separator.
toSeparated :: Char -> DataFrame -> T.Text
toSeparated sep df
    | null df = T.empty
    | otherwise =
        let (rows, _) = dataframeDimensions df
            headers = map fst (sortBy (compare `on` snd) (M.toList (columnIndices df)))
            sepText = T.singleton sep
            escapeField = escapeSeparatedField sep
            headerLine = T.intercalate sepText (map escapeField headers)
            dataLines =
                map (T.intercalate sepText . map escapeField . getRowAsText df) [0 .. rows - 1]
         in T.unlines (headerLine : dataLines)

escapeSeparatedField :: Char -> T.Text -> T.Text
escapeSeparatedField sep field
    | T.any needsQuote field = T.concat ["\"", T.replace "\"" "\"\"" field, "\""]
    | otherwise = field
  where
    needsQuote c = c == sep || c == '"' || c == '\n' || c == '\r'

getRowAsText :: DataFrame -> Int -> [T.Text]
getRowAsText df i = map (`showElement` i) (V.toList (columns df))

-- | Compact single-line summary for a nested 'DataFrame' cell.
summarizeDataFrame :: DataFrame -> T.Text
summarizeDataFrame = formatNestedDataFrame NestedDimensions

formatNestedDataFrame :: NestedFormat -> DataFrame -> T.Text
formatNestedDataFrame NestedDimensions df =
    let (r, c) = dataframeDimensions df
     in "DataFrame (" <> T.pack (show r) <> " x " <> T.pack (show c) <> ")"
formatNestedDataFrame NestedSchema df =
    let (r, c) = dataframeDimensions df
        names = columnNames df
        colsPart
            | L.null names = ""
            | otherwise = " [" <> T.intercalate ", " names <> "]"
     in "DataFrame (" <> T.pack (show r) <> " x " <> T.pack (show c) <> ")" <> colsPart
formatNestedDataFrame (NestedCustom f) df = f df

-- | Resolve the per-element formatter for a column of type @a@ once per column.
resolveElementFormatter ::
    forall a.
    (Typeable a) =>
    DisplayOptions ->
    T.Text ->
    (a -> T.Text) ->
    (a -> T.Text)
resolveElementFormatter opts colName fallback =
    case M.lookup colName (displayColumnFormatters opts) of
        Just cf -> \x -> fromMaybe (resolveAfterCol x) (tryApplyColumnFormatter cf x)
        Nothing -> resolveAfterCol
  where
    resolveAfterCol :: a -> T.Text
    resolveAfterCol =
        case M.lookup (SomeTypeRep (typeRep @a)) (displayTypeFormatters opts) of
            Just cf -> \x -> fromMaybe (resolveBuiltin x) (tryApplyCellFormatter cf x)
            Nothing -> resolveBuiltin

    resolveBuiltin :: a -> T.Text
    resolveBuiltin
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = id
        | Just Refl <- testEquality (typeRep @a) (typeRep @DataFrame) =
            formatNestedDataFrame (displayNestedFormat opts)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
            formatDouble (displayFloatFormat opts)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) =
            formatDouble (displayFloatFormat opts) . realToFrac
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) =
            formatInteger (displayIntFormat opts)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) =
            formatInteger (displayIntFormat opts) . toInteger
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) =
            formatInteger (displayIntFormat opts) . toInteger
        | App t1 (t2 :: TypeRep b) <- typeRep @a
        , Just HRefl <- eqTypeRep t1 (typeRep @Maybe) =
            withTypeable t2 $ \m ->
                case m of
                    Nothing -> displayNullText opts
                    Just v ->
                        resolveElementFormatter @b
                            opts
                            colName
                            (\_ -> stripJust (fallback m))
                            v
        | otherwise = fallback

-- | Convert a column to display labels according to 'DisplayOptions'.
columnToFormattedTextVec ::
    DisplayOptions -> T.Text -> Column -> V.Vector T.Text
columnToFormattedTextVec opts colName c@(MergedColumn _ _) =
    columnToFormattedTextVec opts colName (materializeMerged c)
columnToFormattedTextVec opts colName (BoxedColumn bm (col' :: V.Vector a)) =
    let fmt = resolveElementFormatter @a opts colName (T.pack . show)
        nullLbl = displayNullText opts
     in case bm of
            Nothing -> V.map fmt col'
            Just bitmap ->
                V.imap
                    (\i x -> if bitmapTestBit bitmap i then fmt x else nullLbl)
                    col'
columnToFormattedTextVec opts colName (UnboxedColumn bm (col' :: VU.Vector a)) =
    let fmt = resolveElementFormatter @a opts colName (T.pack . show)
        nullLbl = displayNullText opts
     in case bm of
            Nothing -> V.generate (VU.length col') (fmt . (col' VU.!))
            Just bitmap ->
                V.generate (VU.length col') $ \i ->
                    if bitmapTestBit bitmap i then fmt (col' VU.! i) else nullLbl
columnToFormattedTextVec opts colName (PackedText bm p) =
    let fmt = resolveElementFormatter @T.Text opts colName id
        nullLbl = displayNullText opts
     in V.generate (columnLength (PackedText bm p)) $ \i ->
            case bm of
                Just bitmap | not (bitmapTestBit bitmap i) -> nullLbl
                _ -> fmt (packedIndexText p i)

showElement :: Column -> Int -> T.Text
showElement (MergedColumn a b) i =
    showElement
        (materializeMerged (MergedColumn (sliceColumn i 1 a) (sliceColumn i 1 b)))
        0
showElement (BoxedColumn bm (c :: V.Vector a)) i = case bm of
    Just b | not (bitmapTestBit b i) -> "null"
    _ -> case c V.!? i of
        Nothing -> error $ "Column index out of bounds at row " ++ show i
        Just e
            | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) -> e
            | Just Refl <- testEquality (typeRep @a) (typeRep @DataFrame) ->
                summarizeDataFrame e
            | App t1 t2 <- typeRep @a
            , Just HRefl <- eqTypeRep t1 (typeRep @Maybe) ->
                case testEquality t2 (typeRep @T.Text) of
                    Just Refl -> fromMaybe "null" e
                    Nothing -> case testEquality t2 (typeRep @DataFrame) of
                        Just Refl -> maybe "null" summarizeDataFrame e
                        Nothing -> stripJust (T.pack (show e))
            | otherwise -> T.pack (show e)
showElement (UnboxedColumn bm c) i = case bm of
    Just b | not (bitmapTestBit b i) -> "null"
    _ -> case c VU.!? i of
        Nothing -> error $ "Column index out of bounds at row " ++ show i
        Just e -> T.pack (show e)
showElement (PackedText bm p) i = case bm of
    Just b | not (bitmapTestBit b i) -> "null"
    _ -> packedIndexText p i

stripJust :: T.Text -> T.Text
stripJust = fromMaybe "null" . T.stripPrefix "Just "
