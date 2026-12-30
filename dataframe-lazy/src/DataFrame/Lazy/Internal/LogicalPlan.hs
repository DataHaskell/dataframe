{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.Lazy.Internal.LogicalPlan where

import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.String (IsString (..))
import qualified Data.Text as T
import Data.Typeable (Typeable, cast, typeOf)
import DataFrame.IO.CSV (CsvBytesReader, CsvReader)
import qualified DataFrame.IO.Parquet as Parquet
import qualified DataFrame.Internal.Column.Base as CB
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import DataFrame.Operations.Join (JoinType)
import DataFrame.Operations.Permutation (SortOrder)
import DataFrame.Schema (Schema (..))

-- | Open typeclass for strongly-typed external backend / catalog identifiers.
class (Typeable b, Ord b, Show b) => BackendKey b where
    toSomeBackend :: b -> SomeBackend
    toSomeBackend = SomeBackend

-- | Existentially wrapped 'BackendKey' with type-indexed 'Eq' and 'Ord'.
data SomeBackend where
    SomeBackend :: (BackendKey b) => !b -> SomeBackend

instance BackendKey SomeBackend where
    toSomeBackend = id

-- | Default single-backend key for single-warehouse queries.
instance BackendKey ()

-- | Lightweight text backend key (e.g. @"prod"@ vs @"staging"@).
instance BackendKey T.Text

instance Show SomeBackend where
    showsPrec p (SomeBackend b) = showsPrec p b

instance Eq SomeBackend where
    SomeBackend a == SomeBackend b =
        case cast b of
            Just a' -> a == a'
            Nothing -> False

instance Ord SomeBackend where
    compare (SomeBackend a) (SomeBackend b) =
        case cast b of
            Just a' -> compare a a'
            Nothing -> compare (typeOf a) (typeOf b)

-- | Attempt to project a concrete 'BackendKey' out of a 'SomeBackend'.
fromSomeBackend :: (BackendKey b) => SomeBackend -> Maybe b
fromSomeBackend (SomeBackend b) = cast b

-- | Qualified reference to a remote SQL table (matches @ADBC.TableRef@).
data SqlTableRef = SqlTableRef
    { sqlTableCatalog :: !(Maybe T.Text)
    , sqlTableSchema :: !(Maybe T.Text)
    , sqlTableName :: !T.Text
    }
    deriving (Eq, Ord, Show)

-- | Unqualified table reference.
sqlTableRef :: T.Text -> SqlTableRef
sqlTableRef = SqlTableRef Nothing Nothing

-- | Parse a dot-qualified table ref (@tbl@, @schema.tbl@, @cat.schema.tbl@).
parseTableRef :: T.Text -> SqlTableRef
parseTableRef raw = case T.splitOn "." raw of
    [tbl] -> SqlTableRef Nothing Nothing tbl
    [sch, tbl] -> SqlTableRef Nothing (Just sch) tbl
    (cat : sch : rest) -> SqlTableRef (Just cat) (Just sch) (T.intercalate "." rest)
    [] -> SqlTableRef Nothing Nothing raw

-- | Write @"project.dataset.table"@ directly with @OverloadedStrings@.
instance IsString SqlTableRef where
    fromString = parseTableRef . T.pack

-- | Window frame boundary.
data FrameBound
    = UnboundedPreceding
    | Preceding !Int
    | CurrentRow
    | Following !Int
    | UnboundedFollowing
    deriving (Eq, Ord, Show)

-- | Window frame mode and bounds.
data WindowFrame
    = RowsFrame !FrameBound !FrameBound
    | RangeFrame !FrameBound !FrameBound
    deriving (Eq, Ord, Show)

-- | Window function applied over each partition/order/frame.
data WindowFunc
    = WRowNumber
    | WRank
    | WDenseRank
    | -- | Offset, value expression, optional default expression.
      WLag !Int !E.SomeExpr !(Maybe E.SomeExpr)
    | -- | Offset, value expression, optional default expression.
      WLead !Int !E.SomeExpr !(Maybe E.SomeExpr)
    | WFirstValue !E.SomeExpr
    | WLastValue !E.SomeExpr
    | -- | Builtin aggregate expression (@sum@, @count@, @min@, @max@, @mean@).
      WAgg !E.SomeExpr
    deriving (Show)

-- | Specification of a window (@PARTITION BY@, @ORDER BY@, optional frame).
data WindowSpec = WindowSpec
    { wsPartitionBy :: ![T.Text]
    , wsOrderBy :: ![SortOrder]
    , wsFrame :: !(Maybe WindowFrame)
    }
    deriving (Show)

-- | Empty window specification (single partition, original order).
emptyWindowSpec :: WindowSpec
emptyWindowSpec = WindowSpec [] [] Nothing

-- | SQL set operation kind.
data SetOpKind
    = UnionAll
    | UnionDistinct
    | Intersect
    | Except
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | Columns referenced by a 'WindowFunc'.
windowFuncCols :: WindowFunc -> [T.Text]
windowFuncCols WRowNumber = []
windowFuncCols WRank = []
windowFuncCols WDenseRank = []
windowFuncCols (WLag _ (E.SomeExpr e) mDef) =
    E.getColumns e <> maybe [] (\(E.SomeExpr d) -> E.getColumns d) mDef
windowFuncCols (WLead _ (E.SomeExpr e) mDef) =
    E.getColumns e <> maybe [] (\(E.SomeExpr d) -> E.getColumns d) mDef
windowFuncCols (WFirstValue (E.SomeExpr e)) = E.getColumns e
windowFuncCols (WLastValue (E.SomeExpr e)) = E.getColumns e
windowFuncCols (WAgg (E.SomeExpr e)) = E.getColumns e

-- | Data source for a scan node.
data DataSource
    = -- | path, separator, CSV reader (e.g. attoparsec or SIMD)
      CsvSource FilePath Char CsvReader
    | CsvSourceStreaming FilePath Char CsvReader
    | CsvSourceStreamingBytes FilePath Char CsvBytesReader
    | ParquetSource FilePath
    | -- | Path, pre-parsed footer metadata, and @widenIntegers@ flag.
      ParquetSourceWithMetadata FilePath Parquet.FileMetadata !Bool
    | -- | Stream Parquet row groups with optional cached metadata and widening.
      ParquetSourceStreaming FilePath (Maybe Parquet.FileMetadata) !Bool
    | -- | Remote table on a typed external backend.
      TableSource !SomeBackend !SqlTableRef

instance Show DataSource where
    show (CsvSource path sep _) =
        "CsvSource " ++ show path ++ " " ++ show sep ++ " <reader>"
    show (CsvSourceStreaming path sep _) =
        "CsvSourceStreaming " ++ show path ++ " " ++ show sep ++ " <reader>"
    show (CsvSourceStreamingBytes path sep _) =
        "CsvSourceStreamingBytes " ++ show path ++ " " ++ show sep ++ " <reader>"
    show (ParquetSource path) = "ParquetSource " ++ show path
    show (ParquetSourceWithMetadata path _ widen) =
        "ParquetSourceWithMetadata " ++ show path ++ " <metadata> " ++ show widen
    show (ParquetSourceStreaming path _ widen) =
        "ParquetSourceStreaming " ++ show path ++ " <metadata> " ++ show widen
    show (TableSource tag ref) =
        "TableSource " ++ show tag ++ " " ++ show ref

-- | Columns a generic node reads and defines; 'Nothing' reads means all.
data ColumnEffect = ColumnEffect
    { effectReads :: Maybe [T.Text]
    , effectWrites :: [T.Text]
    }
    deriving (Show)

-- | An effect the optimizer cannot see through.
opaque :: ColumnEffect
opaque = ColumnEffect Nothing []

-- | An eager frame function carried by a generic node.
newtype FrameFn = FrameFn (D.DataFrame -> D.DataFrame)

instance Show FrameFn where
    show _ = "<fn>"

-- | An eager two-frame function carried by a 'CollectCombine' node.
newtype FrameFn2 = FrameFn2 (D.DataFrame -> D.DataFrame -> D.DataFrame)

instance Show FrameFn2 where
    show _ = "<fn>"

-- | Existential list expression carrying 'CB.Columnable' for 'Unnest'.
data SomeListExpr where
    SomeListExpr :: (CB.Columnable a) => E.Expr [a] -> SomeListExpr

instance Show SomeListExpr where
    show (SomeListExpr e) = show e

someListExprAsSomeExpr :: SomeListExpr -> E.SomeExpr
someListExprAsSomeExpr (SomeListExpr e) = E.SomeExpr e

someListExprCols :: SomeListExpr -> [T.Text]
someListExprCols (SomeListExpr e) = E.getColumns e

-- | Relational-algebra tree describing what the query computes.
data LogicalPlan
    = -- | Read from a source with optional projected columns and schema hint.
      Scan DataSource (Maybe [T.Text]) (Maybe Schema)
    | -- | Retain only the listed columns.
      Project [T.Text] LogicalPlan
    | -- | Drop the listed columns.
      Exclude [T.Text] LogicalPlan
    | -- | Keep rows matching the predicate.
      Filter (E.Expr Bool) LogicalPlan
    | -- | Add or overwrite a column via an expression.
      Derive T.Text E.SomeExpr LogicalPlan
    | -- | Join two sub-plans on @(leftKey, rightKey)@ pairs.
      Join JoinType [(T.Text, T.Text)] LogicalPlan LogicalPlan
    | -- | Group then aggregate.
      Aggregate [T.Text] [(T.Text, E.SomeExpr)] LogicalPlan
    | -- | Ordered window function adding @outCol@ to the input frame.
      Window !T.Text !WindowFunc !WindowSpec !LogicalPlan
    | -- | Post-window filter (lowers to @QUALIFY@ where supported).
      Qualify !(E.Expr Bool) !LogicalPlan
    | -- | Deduplicate rows (@SELECT DISTINCT@).
      Distinct !LogicalPlan
    | -- | Explode an array expression into rows bound to @outCol@.
      Unnest !T.Text !SomeListExpr !LogicalPlan
    | -- | Relational set op (@UNION ALL@, @UNION@, @INTERSECT@, @EXCEPT@).
      SetOp !SetOpKind !LogicalPlan !LogicalPlan
    | -- | Sort by the given orders, as the eager @sortBy@ does.
      Sort [SortOrder] LogicalPlan
    | -- | Retain at most N rows.
      Limit Int LogicalPlan
    | -- | Rename columns by @(old, new)@ pairs.
      Rename [(T.Text, T.Text)] LogicalPlan
    | -- | Skip the first N rows.
      Offset Int LogicalPlan
    | -- | A row-local eager op applied to each batch as it streams.
      StreamApply T.Text ColumnEffect FrameFn LogicalPlan
    | -- | An eager op applied once to the whole collected input.
      CollectApply T.Text ColumnEffect FrameFn LogicalPlan
    | -- | An eager op over two whole collected inputs.
      CollectCombine T.Text FrameFn2 LogicalPlan LogicalPlan
    | -- | Lift an already-loaded DataFrame into the lazy plan.
      SourceDF D.DataFrame
    deriving (Show)

-- | Infer output column names of a 'LogicalPlan' when statically known.
inferOutputColumns :: LogicalPlan -> Maybe [T.Text]
inferOutputColumns plan = case plan of
    Scan _ (Just cols) _
        | null cols -> Nothing
        | otherwise -> Just cols
    Scan _ Nothing (Just (Schema m))
        | M.null m -> Nothing
        | otherwise -> Just (M.keys m)
    Scan _ Nothing Nothing -> Nothing
    SourceDF df -> Just (D.columnNames df)
    Project cols _ -> Just cols
    Exclude dropped child ->
        filter (`notElem` dropped) <$> inferOutputColumns child
    Filter _ child -> inferOutputColumns child
    Qualify _ child -> inferOutputColumns child
    Distinct child -> inferOutputColumns child
    Sort _ child -> inferOutputColumns child
    Limit _ child -> inferOutputColumns child
    Offset _ child -> inferOutputColumns child
    Derive name _ child -> do
        cols <- inferOutputColumns child
        pure (if name `elem` cols then cols else cols ++ [name])
    Window outCol _ _ child -> do
        cols <- inferOutputColumns child
        pure (if outCol `elem` cols then cols else cols ++ [outCol])
    Unnest outCol _ child -> do
        cols <- inferOutputColumns child
        pure (if outCol `elem` cols then cols else cols ++ [outCol])
    Rename pairs child -> do
        cols <- inferOutputColumns child
        let renameOne c = maybe c snd (L.find ((== c) . fst) pairs)
        pure (map renameOne cols)
    Aggregate keys aggs _ ->
        Just (keys ++ map fst aggs)
    Join _ keyPairs l r -> do
        lCols <- inferOutputColumns l
        rCols <- inferOutputColumns r
        let rKeys = map snd keyPairs
            rNonKeys = filter (`notElem` rKeys) rCols
        pure (lCols ++ rNonKeys)
    SetOp _ l _ -> inferOutputColumns l
    StreamApply{} -> Nothing
    CollectApply{} -> Nothing
    CollectCombine{} -> Nothing
