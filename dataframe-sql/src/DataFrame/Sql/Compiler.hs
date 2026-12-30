{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Pure, deterministic, SQL-injection-immune multi-dialect SQL compiler
module DataFrame.Sql.Compiler (
    -- * Dialect & error types
    SqlDialect,
    DialectId (..),
    UnpushableReason (..),

    -- * Dialect capability predicates
    dialectRequiresSchemaForExclude,
    dialectRequiresSchemaForOverwrite,
    dialectRequiresSchemaForRename,
    dialectRequiresSchemaForNonUsingJoin,
    dialectSupportsFullOuterJoin,
    dialectSupportsQualify,
    dialectSupportsUnnest,

    -- * Plan & expression compilation
    toSql,
    toSqlTyped,
    toSqlText,
    toSqlTextTyped,
    compilePlan,
    compileExpr,
    compileTypedExpr,
    compileWindowFunc,
    compileWindowSpec,
    compileSortOrder,

    -- * Pushability predicates (OpRef-driven)
    isPlanPushable,
    isExprPushable,
    isUnOpPushable,
    isBinOpPushable,
    isAggPushable,

    -- * Dialect identifier, table, and DDL literal helpers
    dialectQuoteIdent,
    dialectQualifyTable,
    dialectSqlType,
    inlineSqlParams,
    renderInlineParam,
    renderSqlPreview,
) where

import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Calendar (Day)
import Data.Time.Clock (DiffTime, UTCTime, diffTimeToPicoseconds)
import Data.Time.Format (defaultTimeLocale, formatTime)
import Data.Time.LocalTime (TimeOfDay)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word16, Word32, Word64, Word8)
import Numeric (showHex)
import Text.Read (readMaybe)
import Type.Reflection (TypeRep, typeRep)

import qualified DataFrame.Internal.Expression as E
import DataFrame.Internal.Expression.OpId (
    AggId (..),
    BinOpId (..),
    OpRef (..),
    UnOpId (..),
    aggName,
    unOpName,
 )
import DataFrame.Lazy.Internal.DataFrame (LazyDataFrame (..))
import DataFrame.Lazy.Internal.LogicalPlan (
    BackendKey,
    DataSource (..),
    FrameBound (..),
    LogicalPlan (..),
    SetOpKind (..),
    SomeBackend,
    SomeListExpr (..),
    SqlTableRef (..),
    WindowFrame (..),
    WindowFunc (..),
    WindowSpec (..),
 )
import qualified DataFrame.Lazy.Internal.Optimizer as Opt
import DataFrame.Operations.Join (JoinType (..))
import DataFrame.Operations.Permutation (SortOrder (..))
import DataFrame.Schema (Schema (..))
import DataFrame.Sql.Query (
    SqlParam (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlParam (..),
 )
import DataFrame.Typed.Lazy (TypedLazyDataFrame, unTypedLazy)

-- | Target SQL dialect for remote warehouse and database pushdown.
data DialectId
    = -- | PostgreSQL (PL/pgSQL)
      DialectPostgres
    | -- | MySQL
      DialectMySQL
    | -- | Transact-SQL (T-SQL) — Microsoft SQL Server / Azure SQL
      DialectTSQL
    | -- | Oracle SQL (PL/SQL)
      DialectOracle
    | -- | SQLite
      DialectSQLite
    | -- | Snowflake SQL
      DialectSnowflake
    | -- | Spark SQL / Databricks SQL
      DialectSparkSQL
    | -- | MariaDB SQL
      DialectMariaDB
    | -- | GoogleSQL — Google BigQuery / Cloud Spanner
      DialectBigQuery
    | -- | SQL PL — IBM Db2
      DialectDb2
    | -- | DuckDB
      DialectDuckDB
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | Target SQL dialect (alias of 'DialectId').
type SqlDialect = DialectId

-- | Allow using a 'DialectId' directly as a 'BackendKey' without defining a.
instance BackendKey DialectId

-- | Structured reason why a 'LogicalPlan' or 'E.Expr' cannot be pushed down.
data UnpushableReason
    = UnpushableSource !Text
    | UnpushableNode !Text
    | UnpushableOp !Text !SqlDialect
    | UnpushableExpr !Text
    | MixedBackends !SomeBackend !SomeBackend
    deriving (Eq, Show)

-- * Dialect Capability Predicates (shared with Pushdown)

-- | True when the dialect lacks @SELECT * EXCLUDE / EXCEPT@ and needs known.
dialectRequiresSchemaForExclude :: SqlDialect -> Bool
dialectRequiresSchemaForExclude d =
    d `notElem` [DialectSnowflake, DialectDuckDB, DialectBigQuery, DialectSparkSQL]

-- | True when the dialect lacks @SELECT * REPLACE@ and needs known schema for.
dialectRequiresSchemaForOverwrite :: SqlDialect -> Bool
dialectRequiresSchemaForOverwrite d =
    d `notElem` [DialectSnowflake, DialectDuckDB, DialectBigQuery]

-- | True when the dialect lacks @SELECT * RENAME / EXCLUDE / EXCEPT@ and.
dialectRequiresSchemaForRename :: SqlDialect -> Bool
dialectRequiresSchemaForRename = dialectRequiresSchemaForExclude

-- | True when a join with distinct key names.
dialectRequiresSchemaForNonUsingJoin :: SqlDialect -> Bool
dialectRequiresSchemaForNonUsingJoin = dialectRequiresSchemaForExclude

-- | True when the dialect supports @FULL OUTER JOIN@.
dialectSupportsFullOuterJoin :: SqlDialect -> Bool
dialectSupportsFullOuterJoin DialectMySQL = False
dialectSupportsFullOuterJoin DialectMariaDB = False
dialectSupportsFullOuterJoin _ = True

-- | True when the dialect supports native @QUALIFY@ filtering on window.
dialectSupportsQualify :: SqlDialect -> Bool
dialectSupportsQualify d =
    d `elem` [DialectSnowflake, DialectBigQuery, DialectDuckDB, DialectSparkSQL]

-- | True when the dialect supports @JOIN ... USING (...)@ syntax.
dialectSupportsUsingJoin :: SqlDialect -> Bool
dialectSupportsUsingJoin DialectTSQL = False
dialectSupportsUsingJoin _ = True

-- | True when the dialect supports pushing down 'Unnest'.
dialectSupportsUnnest :: SqlDialect -> Bool
dialectSupportsUnnest DialectDb2 = False
dialectSupportsUnnest _ = True

-- * Dialect Quoting & Helpers

-- | Dialect-appropriate identifier quoting.
dialectQuoteIdent :: SqlDialect -> Text -> Text
dialectQuoteIdent DialectBigQuery name =
    "`" <> T.replace "`" "\\`" name <> "`"
dialectQuoteIdent DialectMySQL name =
    "`" <> T.replace "`" "``" name <> "`"
dialectQuoteIdent DialectMariaDB name =
    "`" <> T.replace "`" "``" name <> "`"
dialectQuoteIdent DialectSparkSQL name =
    "`" <> T.replace "`" "``" name <> "`"
dialectQuoteIdent DialectTSQL name =
    "[" <> T.replace "]" "]]" name <> "]"
dialectQuoteIdent _ name =
    "\"" <> T.replace "\"" "\"\"" name <> "\""

qIdent :: SqlDialect -> Text -> SqlQuery
qIdent d name = SqlQuery [SqlLit (dialectQuoteIdent d name)]

qLit :: Text -> SqlQuery
qLit t = SqlQuery [SqlLit t]

qParam :: (ToSqlParam a) => a -> SqlQuery
qParam x = SqlQuery [SqlParamPart (toSqlParam x)]

-- | Qualify a 'SqlTableRef' using dialect-appropriate identifier quoting.
dialectQualifyTable :: SqlDialect -> SqlTableRef -> SqlQuery
dialectQualifyTable d (SqlTableRef mCat mSch tbl) =
    let parts =
            maybe [] (\c -> [dialectQuoteIdent d c]) mCat
                ++ maybe [] (\s -> [dialectQuoteIdent d s]) mSch
                ++ [dialectQuoteIdent d tbl]
     in qLit (T.intercalate "." parts)

-- | Map a Haskell type tag to the dialect's SQL type name.
dialectSqlType :: SqlDialect -> Text -> Text
dialectSqlType d ty = case T.strip ty of
    t
        | t `elem` ["Int", "Int64", "Integer"] -> case d of
            DialectBigQuery -> "INT64"
            DialectOracle -> "NUMBER(19)"
            DialectSQLite -> "INTEGER"
            DialectMySQL -> "SIGNED"
            DialectMariaDB -> "SIGNED"
            _ -> "BIGINT"
        | t == "Int32" -> case d of
            DialectBigQuery -> "INT64"
            DialectOracle -> "NUMBER(10)"
            DialectTSQL -> "INT"
            DialectSparkSQL -> "INT"
            DialectMySQL -> "SIGNED"
            DialectMariaDB -> "SIGNED"
            _ -> "INTEGER"
        | t `elem` ["Double", "Float"] -> case d of
            DialectBigQuery -> "FLOAT64"
            DialectPostgres -> "DOUBLE PRECISION"
            DialectDb2 -> "DOUBLE PRECISION"
            DialectTSQL -> "FLOAT"
            DialectOracle -> "BINARY_DOUBLE"
            DialectSQLite -> "REAL"
            _ -> "DOUBLE"
        | t == "Bool" -> case d of
            DialectBigQuery -> "BOOL"
            DialectTSQL -> "BIT"
            DialectOracle -> "NUMBER(1)"
            DialectSQLite -> "INTEGER"
            DialectMySQL -> "UNSIGNED"
            DialectMariaDB -> "UNSIGNED"
            _ -> "BOOLEAN"
        | t `elem` ["Text", "T.Text", "String", "[Char]"] -> case d of
            DialectBigQuery -> "STRING"
            DialectSparkSQL -> "STRING"
            DialectPostgres -> "TEXT"
            DialectSQLite -> "TEXT"
            DialectTSQL -> "NVARCHAR(MAX)"
            DialectOracle -> "VARCHAR2(4000)"
            DialectMySQL -> "CHAR"
            DialectMariaDB -> "CHAR"
            DialectDb2 -> "VARCHAR(32672)"
            _ -> "VARCHAR"
        | t == "Day" -> "DATE"
        | t == "UTCTime" -> case d of
            DialectTSQL -> "DATETIME2"
            DialectMySQL -> "DATETIME"
            DialectMariaDB -> "DATETIME"
            _ -> "TIMESTAMP"
        | otherwise -> case d of
            DialectBigQuery -> "STRING"
            DialectSparkSQL -> "STRING"
            DialectPostgres -> "TEXT"
            DialectSQLite -> "TEXT"
            DialectTSQL -> "NVARCHAR(MAX)"
            DialectOracle -> "VARCHAR2(4000)"
            DialectMySQL -> "CHAR"
            DialectMariaDB -> "CHAR"
            DialectDb2 -> "VARCHAR(32672)"
            _ -> "VARCHAR"

-- | Safely inline bound 'SqlParamPart' values as dialect-escaped SQL literals.
inlineSqlParams :: SqlDialect -> SqlQuery -> SqlQuery
inlineSqlParams d (SqlQuery parts) =
    SqlQuery (map inlinePart parts)
  where
    inlinePart (SqlParamPart p) = SqlLit (renderInlineParam d p)
    inlinePart other = other

-- | Render a single 'SqlParam' as a safely escaped SQL literal for DDL.
renderInlineParam :: SqlDialect -> SqlParam -> Text
renderInlineParam _ ParamNull = "NULL"
renderInlineParam d (ParamBool True) = case d of
    DialectTSQL -> "CAST(1 AS BIT)"
    _ -> "TRUE"
renderInlineParam d (ParamBool False) = case d of
    DialectTSQL -> "CAST(0 AS BIT)"
    _ -> "FALSE"
renderInlineParam _ (ParamInt64 n) = T.pack (show n)
renderInlineParam _ (ParamWord64 w) = T.pack (show w)
renderInlineParam _ (ParamDouble x)
    | isNaN x || isInfinite x = "NULL"
    | otherwise = T.pack (show x)
renderInlineParam d (ParamText t) = case d of
    DialectBigQuery ->
        let esc =
                T.replace "\0" "\\0"
                    . T.replace "\r" "\\r"
                    . T.replace "\n" "\\n"
                    . T.replace "'" "\\'"
                    . T.replace "\\" "\\\\"
         in "'" <> esc t <> "'"
    _
        | d `elem` [DialectSnowflake, DialectMySQL, DialectMariaDB, DialectSparkSQL] ->
            let esc =
                    T.replace "\0" "\\0"
                        . T.replace "\r" "\\r"
                        . T.replace "\n" "\\n"
                        . T.replace "'" "''"
                        . T.replace "\\" "\\\\"
             in "'" <> esc t <> "'"
        | d == DialectTSQL ->
            let esc = T.replace "'" "''" . T.replace "\0" ""
             in "N'" <> esc t <> "'"
        | otherwise ->
            -- PostgreSQL (standard_conforming_strings=on), DuckDB, SQLite.
            let esc = T.replace "'" "''" . T.replace "\0" ""
             in "'" <> esc t <> "'"
renderInlineParam d (ParamBytes bs) =
    let hex = T.concat (map toHexByte (BS.unpack bs))
     in case d of
            DialectPostgres -> "'\\x" <> hex <> "'::bytea"
            DialectTSQL -> "0x" <> hex
            DialectOracle -> "HEXTORAW('" <> hex <> "')"
            DialectDb2 -> "BLOB(X'" <> hex <> "')"
            _ -> "X'" <> hex <> "'"
  where
    toHexByte b =
        let h = showHex b ""
         in T.pack (if length h == 1 then '0' : h else h)
renderInlineParam d (ParamDay day) =
    let iso = T.pack (formatTime defaultTimeLocale "%Y-%m-%d" day)
     in case d of
            DialectTSQL -> "CAST('" <> iso <> "' AS DATE)"
            DialectSQLite -> "'" <> iso <> "'"
            _ -> "DATE '" <> iso <> "'"
renderInlineParam d (ParamUTCTime ts) =
    let iso = T.pack (formatTime defaultTimeLocale "%Y-%m-%d %H:%M:%S%Q" ts)
     in case d of
            DialectTSQL -> "CAST('" <> iso <> "' AS DATETIME2)"
            DialectSQLite -> "'" <> iso <> "'"
            _ -> "TIMESTAMP '" <> iso <> "'"
renderInlineParam d (ParamTimeOfDay tod) =
    let iso = T.pack (formatTime defaultTimeLocale "%H:%M:%S%Q" tod)
     in case d of
            DialectTSQL -> "CAST('" <> iso <> "' AS TIME)"
            DialectSQLite -> "'" <> iso <> "'"
            _ -> "TIME '" <> iso <> "'"
renderInlineParam _ (ParamDiffTime dt) =
    let micros = diffTimeToPicoseconds dt `div` 1000000
     in "INTERVAL '" <> T.pack (show micros) <> "' MICROSECOND"

-- | Deterministic human-readable rendering of a 'SqlQuery' (for tests/hashing).
renderSqlPreview :: SqlQuery -> Text
renderSqlPreview (SqlQuery parts) = T.concat (map renderPart parts)
  where
    renderPart (SqlLit t) = t
    renderPart (SqlParamPart p) = "?" <> renderParamTag p
    renderPart (SqlTablePart _) = "<TABLE>"
    renderParamTag ParamNull = ":null"
    renderParamTag (ParamBool b) = ":bool(" <> T.pack (show b) <> ")"
    renderParamTag (ParamInt64 n) = ":i64(" <> T.pack (show n) <> ")"
    renderParamTag (ParamWord64 w) = ":u64(" <> T.pack (show w) <> ")"
    renderParamTag (ParamDouble d) = ":f64(" <> T.pack (show d) <> ")"
    renderParamTag (ParamText t) = ":txt(" <> T.pack (show t) <> ")"
    renderParamTag (ParamBytes _) = ":bytes"
    renderParamTag (ParamDay d) = ":day(" <> T.pack (show d) <> ")"
    renderParamTag (ParamUTCTime t) = ":ts(" <> T.pack (show t) <> ")"
    renderParamTag (ParamTimeOfDay t) = ":tod(" <> T.pack (show t) <> ")"
    renderParamTag (ParamDiffTime dt) = ":dt(" <> T.pack (show dt) <> ")"

-- * Deterministic CTE Compiler Monad

newtype CompileM a = CompileM
    { runCompileM ::
        Int ->
        [(Text, SqlQuery)] ->
        Either UnpushableReason (a, Int, [(Text, SqlQuery)])
    }

instance Functor CompileM where
    fmap f (CompileM g) = CompileM $ \i ctes -> do
        (a, i', ctes') <- g i ctes
        Right (f a, i', ctes')

instance Applicative CompileM where
    pure a = CompileM $ \i ctes -> Right (a, i, ctes)
    CompileM gf <*> CompileM ga = CompileM $ \i ctes -> do
        (f, i1, ctes1) <- gf i ctes
        (a, i2, ctes2) <- ga i1 ctes1
        Right (f a, i2, ctes2)

instance Monad CompileM where
    CompileM ga >>= f = CompileM $ \i ctes -> do
        (a, i1, ctes1) <- ga i ctes
        runCompileM (f a) i1 ctes1

failCompile :: UnpushableReason -> CompileM a
failCompile err = CompileM $ \_ _ -> Left err

liftEither :: Either UnpushableReason a -> CompileM a
liftEither (Left err) = failCompile err
liftEither (Right a) = pure a

-- | Compiled CTE handle carrying its canonical name and tracked active columns.
data CompiledCte = CompiledCte
    { cteName :: !Text
    , cteCols :: !(Maybe [Text])
    }

emitCte :: Maybe [Text] -> SqlQuery -> CompileM CompiledCte
emitCte mCols q = CompileM $ \i ctes ->
    let name = "cte_" <> T.pack (show i)
     in Right (CompiledCte name mCols, i + 1, ctes ++ [(name, q)])

-- * Top-Level Plan Compiler

-- | Logically optimize a 'LazyDataFrame' and compile it to a parameterized
toSql :: SqlDialect -> LazyDataFrame -> Either UnpushableReason SqlQuery
toSql dialect = compilePlan dialect . Opt.optimizeLogical . plan

-- | Logically optimize a 'TypedLazyDataFrame' and compile it to a parameterized
toSqlTyped ::
    SqlDialect -> TypedLazyDataFrame cols -> Either UnpushableReason SqlQuery
toSqlTyped dialect = toSql dialect . unTypedLazy

-- | Like 'toSql', rendering the resulting SQL query preview as 'Text'.
toSqlText :: SqlDialect -> LazyDataFrame -> Either UnpushableReason Text
toSqlText dialect = fmap renderSqlPreview . toSql dialect

-- | Like 'toSqlTyped', rendering the resulting SQL query preview as 'Text'.
toSqlTextTyped ::
    SqlDialect -> TypedLazyDataFrame cols -> Either UnpushableReason Text
toSqlTextTyped dialect = fmap renderSqlPreview . toSqlTyped dialect

-- | Purely compile a pushable 'LogicalPlan' into a deterministic,
compilePlan :: SqlDialect -> LogicalPlan -> Either UnpushableReason SqlQuery
compilePlan dialect plan = do
    _ <- checkSingleBackend plan
    (_, _, ctes) <- runCompileM (compileNode dialect plan) 0 []
    case reverse ctes of
        [] -> Left (UnpushableNode "empty plan")
        [(_, finalQ)] -> Right finalQ
        ((_, finalQ) : revInit) ->
            let initCtes = reverse revInit
                cteDefs =
                    mconcat $
                        L.intersperse
                            (qLit ", ")
                            [ qIdent dialect nm <> qLit " AS (" <> q <> qLit ")"
                            | (nm, q) <- initCtes
                            ]
             in Right (qLit "WITH " <> cteDefs <> qLit " " <> finalQ)

-- | Verify all 'TableSource' leaves share the same typed backend key.
checkSingleBackend :: LogicalPlan -> Either UnpushableReason (Maybe SomeBackend)
checkSingleBackend plan = case plan of
    Scan (TableSource sb _) _ _ -> Right (Just sb)
    Scan ds _ _ -> Left (UnpushableSource (T.pack (show ds)))
    SourceDF _ -> Left (UnpushableSource "SourceDF")
    StreamApply lbl _ _ _ -> Left (UnpushableNode ("StreamApply:" <> lbl))
    CollectApply lbl _ _ _ -> Left (UnpushableNode ("CollectApply:" <> lbl))
    CollectCombine lbl _ _ _ -> Left (UnpushableNode ("CollectCombine:" <> lbl))
    Project _ c -> checkSingleBackend c
    Exclude _ c -> checkSingleBackend c
    Filter _ c -> checkSingleBackend c
    Derive _ _ c -> checkSingleBackend c
    Aggregate _ _ c -> checkSingleBackend c
    Window _ _ _ c -> checkSingleBackend c
    Qualify _ c -> checkSingleBackend c
    Distinct c -> checkSingleBackend c
    Unnest _ _ c -> checkSingleBackend c
    Sort _ c -> checkSingleBackend c
    Limit _ c -> checkSingleBackend c
    Rename _ c -> checkSingleBackend c
    Offset _ c -> checkSingleBackend c
    Join _ _ l r -> mergeBackends l r
    SetOp _ l r -> mergeBackends l r
  where
    mergeBackends l r = do
        bl <- checkSingleBackend l
        br <- checkSingleBackend r
        case (bl, br) of
            (Just t1, Just t2)
                | t1 == t2 -> Right (Just t1)
                | otherwise -> Left (MixedBackends t1 t2)
            (Just t1, Nothing) -> Right (Just t1)
            (Nothing, Just t2) -> Right (Just t2)
            (Nothing, Nothing) -> Right Nothing

-- | True if the entire plan can be compiled to SQL for the dialect.
isPlanPushable :: SqlDialect -> LogicalPlan -> Bool
isPlanPushable d p = case compilePlan d p of
    Right _ -> True
    Left _ -> False

-- | Peel ONLY valid SQL evaluation order: outer Limit -> optional Offset ->.
peelOrderLimitOffset ::
    LogicalPlan -> (Maybe [SortOrder], Maybe Int, Maybe Int, LogicalPlan)
peelOrderLimitOffset plan = case plan of
    Limit n (Offset m (Sort ords c)) -> (Just ords, Just (max 0 n), Just (max 0 m), c)
    Limit n (Offset m c) -> (Nothing, Just (max 0 n), Just (max 0 m), c)
    Limit n (Sort ords c) -> (Just ords, Just (max 0 n), Nothing, c)
    Limit n c -> (Nothing, Just (max 0 n), Nothing, c)
    Offset m (Sort ords c) -> (Just ords, Nothing, Just (max 0 m), c)
    Offset m c -> (Nothing, Nothing, Just (max 0 m), c)
    Sort ords c -> (Just ords, Nothing, Nothing, c)
    _ -> (Nothing, Nothing, Nothing, plan)

-- | Emit @SELECT * FROM <src>@ with table alias @AS _src@ when needed.
compileNode :: SqlDialect -> LogicalPlan -> CompileM CompiledCte
compileNode d (Scan (TableSource _ ref) mProj mSchema) = do
    let cols = case mProj of
            Just cs -> cs
            Nothing -> maybe [] (M.keys . elements) mSchema
        (mCols, selectList) =
            if null cols
                then (Nothing, qLit "*")
                else (Just cols, mconcat (L.intersperse (qLit ", ") (map (qIdent d) cols)))
    emitCte
        mCols
        (qLit "SELECT " <> selectList <> qLit " FROM " <> dialectQualifyTable d ref)
compileNode _ (Scan ds _ _) =
    failCompile (UnpushableSource (T.pack (show ds)))
compileNode _ (SourceDF _) =
    failCompile (UnpushableSource "SourceDF")
compileNode _ (StreamApply lbl _ _ _) =
    failCompile (UnpushableNode ("StreamApply:" <> lbl))
compileNode _ (CollectApply lbl _ _ _) =
    failCompile (UnpushableNode ("CollectApply:" <> lbl))
compileNode _ (CollectCombine lbl _ _ _) =
    failCompile (UnpushableNode ("CollectCombine:" <> lbl))
compileNode d (Project cols child) = do
    src <- compileNode d child
    let (mCols, sel) =
            if null cols
                then (cteCols src, qLit "*")
                else (Just cols, mconcat (L.intersperse (qLit ", ") (map (qIdent d) cols)))
    emitCte mCols (qLit "SELECT " <> sel <> qLit " FROM " <> qIdent d (cteName src))
compileNode d (Exclude dropped child) = do
    src <- compileNode d child
    let srcQ = qIdent d (cteName src)
        outCols = fmap (filter (`notElem` dropped)) (cteCols src)
    if null dropped
        then emitCte outCols (qLit "SELECT * FROM " <> srcQ)
        else case d of
            DialectSnowflake ->
                let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) dropped))
                 in emitCte outCols (qLit "SELECT * EXCLUDE (" <> excl <> qLit ") FROM " <> srcQ)
            DialectDuckDB ->
                let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) dropped))
                 in emitCte outCols (qLit "SELECT * EXCLUDE (" <> excl <> qLit ") FROM " <> srcQ)
            DialectBigQuery ->
                let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) dropped))
                 in emitCte outCols (qLit "SELECT * EXCEPT (" <> excl <> qLit ") FROM " <> srcQ)
            DialectSparkSQL ->
                let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) dropped))
                 in emitCte outCols (qLit "SELECT * EXCEPT (" <> excl <> qLit ") FROM " <> srcQ)
            _ ->
                case outCols of
                    Just remCols
                        | not (null remCols) ->
                            let sel = mconcat (L.intersperse (qLit ", ") (map (qIdent d) remCols))
                             in emitCte (Just remCols) (qLit "SELECT " <> sel <> qLit " FROM " <> srcQ)
                    _ ->
                        failCompile
                            ( UnpushableNode
                                ("Exclude requires known non-empty schema on " <> T.pack (show d))
                            )
compileNode d (Filter predExpr child) = do
    src <- compileNode d child
    condSql <- liftEither (compileTypedExpr d predExpr)
    emitCte
        (cteCols src)
        (qLit "SELECT * FROM " <> qIdent d (cteName src) <> qLit " WHERE " <> condSql)
compileNode d (Distinct child) = do
    src <- compileNode d child
    emitCte (cteCols src) (qLit "SELECT DISTINCT * FROM " <> qIdent d (cteName src))
compileNode d (Derive name expr child) = do
    src <- compileNode d child
    exprSql <- liftEither (compileExpr d expr)
    let srcQ = qIdent d (cteName src)
        isOverwrite = maybe False (name `elem`) (cteCols src)
        outCols = fmap (\cs -> if name `elem` cs then cs else cs ++ [name]) (cteCols src)
    proj <- buildDeriveProjection d src isOverwrite name exprSql
    emitCte outCols (qLit "SELECT " <> proj <> qLit " FROM " <> srcQ)
compileNode d (Rename pairs child) = do
    src <- compileNode d child
    let srcQ = qIdent d (cteName src)
        renameOne c = maybe c snd (L.find ((== c) . fst) pairs)
        outCols = fmap (map renameOne) (cteCols src)
    if null pairs
        then emitCte outCols (qLit "SELECT * FROM " <> srcQ)
        else case d of
            DialectSnowflake ->
                let renames =
                        mconcat $
                            L.intersperse
                                (qLit ", ")
                                [qIdent d old <> qLit " AS " <> qIdent d new | (old, new) <- pairs]
                 in emitCte outCols (qLit "SELECT * RENAME (" <> renames <> qLit ") FROM " <> srcQ)
            DialectDuckDB ->
                let excl = mconcat (L.intersperse (qLit ", ") [qIdent d old | (old, _) <- pairs])
                    aliases =
                        mconcat $
                            L.intersperse
                                (qLit ", ")
                                [qIdent d old <> qLit " AS " <> qIdent d new | (old, new) <- pairs]
                 in emitCte
                        outCols
                        ( qLit "SELECT * EXCLUDE ("
                            <> excl
                            <> qLit "), "
                            <> aliases
                            <> qLit " FROM "
                            <> srcQ
                        )
            DialectBigQuery ->
                let excl = mconcat (L.intersperse (qLit ", ") [qIdent d old | (old, _) <- pairs])
                    aliases =
                        mconcat $
                            L.intersperse
                                (qLit ", ")
                                [qIdent d old <> qLit " AS " <> qIdent d new | (old, new) <- pairs]
                 in emitCte
                        outCols
                        ( qLit "SELECT * EXCEPT ("
                            <> excl
                            <> qLit "), "
                            <> aliases
                            <> qLit " FROM "
                            <> srcQ
                        )
            DialectSparkSQL ->
                let excl = mconcat (L.intersperse (qLit ", ") [qIdent d old | (old, _) <- pairs])
                    aliases =
                        mconcat $
                            L.intersperse
                                (qLit ", ")
                                [qIdent d old <> qLit " AS " <> qIdent d new | (old, new) <- pairs]
                 in emitCte
                        outCols
                        ( qLit "SELECT * EXCEPT ("
                            <> excl
                            <> qLit "), "
                            <> aliases
                            <> qLit " FROM "
                            <> srcQ
                        )
            _ ->
                case cteCols src of
                    Just cs ->
                        let items =
                                [ case L.find ((== c) . fst) pairs of
                                    Just (_, newNm) -> qIdent d c <> qLit " AS " <> qIdent d newNm
                                    Nothing -> qIdent d c
                                | c <- cs
                                ]
                         in emitCte
                                outCols
                                ( qLit "SELECT "
                                    <> mconcat (L.intersperse (qLit ", ") items)
                                    <> qLit " FROM "
                                    <> srcQ
                                )
                    Nothing ->
                        failCompile
                            (UnpushableNode ("Rename requires known schema on " <> T.pack (show d)))
compileNode d (Aggregate keys aggs child) = do
    src <- compileNode d child
    aggSqls <-
        mapM
            ( \(nm, se) -> do
                eSql <- liftEither (compileExpr d se)
                pure (eSql <> qLit " AS " <> qIdent d nm)
            )
            aggs
    let keySqls = map (qIdent d) keys
        selectItems = mconcat (L.intersperse (qLit ", ") (keySqls ++ aggSqls))
        groupByClause =
            if null keys
                then mempty
                else qLit " GROUP BY " <> mconcat (L.intersperse (qLit ", ") keySqls)
    emitCte
        (Just (keys ++ map fst aggs))
        ( qLit "SELECT "
            <> selectItems
            <> qLit " FROM "
            <> qIdent d (cteName src)
            <> groupByClause
        )
compileNode d (Window outCol wf spec child) = do
    src <- compileNode d child
    winSql <- liftEither (compileWindowFunc d wf)
    specSql <- liftEither (compileWindowSpec d spec)
    let srcQ = qIdent d (cteName src)
        winExpr = winSql <> qLit " OVER (" <> specSql <> qLit ")"
        isOverwrite = maybe False (outCol `elem`) (cteCols src)
        outCols = fmap (\cs -> if outCol `elem` cs then cs else cs ++ [outCol]) (cteCols src)
    proj <- buildDeriveProjection d src isOverwrite outCol winExpr
    emitCte outCols (qLit "SELECT " <> proj <> qLit " FROM " <> srcQ)
compileNode d (Qualify predExpr (Window outCol wf spec grandChild))
    | dialectSupportsQualify d = do
        src <- compileNode d grandChild
        winSql <- liftEither (compileWindowFunc d wf)
        specSql <- liftEither (compileWindowSpec d spec)
        condSql <- liftEither (compileTypedExpr d predExpr)
        let srcQ = qIdent d (cteName src)
            winExpr = winSql <> qLit " OVER (" <> specSql <> qLit ")"
            isOverwrite = maybe False (outCol `elem`) (cteCols src)
            outCols = fmap (\cs -> if outCol `elem` cs then cs else cs ++ [outCol]) (cteCols src)
        proj <- buildDeriveProjection d src isOverwrite outCol winExpr
        emitCte
            outCols
            (qLit "SELECT " <> proj <> qLit " FROM " <> srcQ <> qLit " QUALIFY " <> condSql)
compileNode d (Qualify predExpr child) = do
    src <- compileNode d child
    condSql <- liftEither (compileTypedExpr d predExpr)
    emitCte
        (cteCols src)
        (qLit "SELECT * FROM " <> qIdent d (cteName src) <> qLit " WHERE " <> condSql)
compileNode d (Unnest outCol (SomeListExpr arrExpr) child) = do
    if not (dialectSupportsUnnest d)
        then failCompile (UnpushableOp "unnest" d)
        else do
            src <- compileNode d child
            arrSql <- liftEither (compileTypedExpr d arrExpr)
            let srcQ = qIdent d (cteName src)
                outQ = qIdent d outCol
                isOverwrite = maybe False (outCol `elem`) (cteCols src)
                outCols = fmap (\cs -> if outCol `elem` cs then cs else cs ++ [outCol]) (cteCols src)
                srcStar =
                    if not isOverwrite
                        then Right (srcQ <> qLit ".*")
                        else case d of
                            DialectSnowflake -> Right (srcQ <> qLit ".* EXCLUDE (" <> outQ <> qLit ")")
                            DialectDuckDB -> Right (srcQ <> qLit ".* EXCLUDE (" <> outQ <> qLit ")")
                            DialectBigQuery -> Right (srcQ <> qLit ".* EXCEPT (" <> outQ <> qLit ")")
                            DialectSparkSQL -> Right (srcQ <> qLit ".* EXCEPT (" <> outQ <> qLit ")")
                            _ ->
                                case cteCols src of
                                    Just cs ->
                                        let kept = filter (/= outCol) cs
                                         in Right
                                                (mconcat (L.intersperse (qLit ", ") [srcQ <> qLit "." <> qIdent d c | c <- kept]))
                                    Nothing ->
                                        Left
                                            (UnpushableNode ("Overwrite Unnest requires known schema on " <> T.pack (show d)))
            starSql <- liftEither srcStar
            let prefix =
                    if isOverwrite && dialectRequiresSchemaForExclude d && cteCols src == Just [outCol]
                        then mempty
                        else starSql <> qLit ", "
            case d of
                DialectSnowflake ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_f.VALUE AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit ", LATERAL FLATTEN(INPUT => "
                            <> arrSql
                            <> qLit ") AS _f"
                        )
                DialectBigQuery ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit ", UNNEST("
                            <> arrSql
                            <> qLit ") AS "
                            <> outQ
                        )
                DialectPostgres ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " CROSS JOIN LATERAL UNNEST("
                            <> arrSql
                            <> qLit ") AS "
                            <> outQ
                        )
                DialectDuckDB ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u."
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " CROSS JOIN LATERAL UNNEST("
                            <> arrSql
                            <> qLit ") AS _u("
                            <> outQ
                            <> qLit ")"
                        )
                DialectSparkSQL ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " LATERAL VIEW EXPLODE("
                            <> arrSql
                            <> qLit ") _u AS "
                            <> outQ
                        )
                DialectTSQL ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u.[value] AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " CROSS APPLY OPENJSON("
                            <> arrSql
                            <> qLit ") AS _u"
                        )
                DialectSQLite ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u.\"value\" AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " JOIN json_each("
                            <> arrSql
                            <> qLit ") AS _u"
                        )
                DialectMySQL ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u.`val` AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " JOIN JSON_TABLE("
                            <> arrSql
                            <> qLit ", '$[*]' COLUMNS (`val` TEXT PATH '$')) AS _u"
                        )
                DialectMariaDB ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u.`val` AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " JOIN JSON_TABLE("
                            <> arrSql
                            <> qLit ", '$[*]' COLUMNS (`val` TEXT PATH '$')) AS _u"
                        )
                DialectOracle ->
                    emitCte
                        outCols
                        ( qLit "SELECT "
                            <> prefix
                            <> qLit "_u.\"val\" AS "
                            <> outQ
                            <> qLit " FROM "
                            <> srcQ
                            <> qLit " CROSS JOIN JSON_TABLE("
                            <> arrSql
                            <> qLit ", '$[*]' COLUMNS (\"val\" VARCHAR2(4000) PATH '$')) _u"
                        )
                DialectDb2 ->
                    failCompile (UnpushableOp "unnest" DialectDb2)
compileNode d (Join FULL_OUTER _ _ _)
    | not (dialectSupportsFullOuterJoin d) =
        failCompile
            (UnpushableNode ("FULL OUTER JOIN is not supported on " <> T.pack (show d)))
compileNode d (Join jt keyPairs left right) = do
    lSrc <- compileNode d left
    rSrc <- compileNode d right
    let joinKw = case jt of
            INNER -> " INNER JOIN "
            LEFT -> " LEFT JOIN "
            RIGHT -> " RIGHT JOIN "
            FULL_OUTER -> " FULL OUTER JOIN "
        rKeys = map snd keyPairs
        collidingNonKeys = case (cteCols lSrc, cteCols rSrc) of
            (Just lc, Just rc) -> filter (\c -> c `notElem` rKeys && c `elem` lc) rc
            _ -> []
        outCols = do
            lc <- cteCols lSrc
            rc <- cteCols rSrc
            let rNonKeys = filter (`notElem` rKeys) rc
                renamedR = [if c `elem` lc then c <> "_right" else c | c <- rNonKeys]
            pure (lc ++ renamedR)
        aliasKw = if d == DialectOracle then " " else " AS "
    if dialectSupportsUsingJoin d
        && all (uncurry (==)) keyPairs
        && not (null keyPairs)
        && null collidingNonKeys
        then
            let usingCols =
                    mconcat $
                        L.intersperse (qLit ", ") [qIdent d k | (k, _) <- keyPairs]
             in emitCte
                    outCols
                    ( qLit "SELECT * FROM "
                        <> qIdent d (cteName lSrc)
                        <> qLit joinKw
                        <> qIdent d (cteName rSrc)
                        <> qLit " USING ("
                        <> usingCols
                        <> qLit ")"
                    )
        else do
            let onCond =
                    mconcat $
                        L.intersperse
                            (qLit " AND ")
                            [ qLit "_l." <> qIdent d lk <> qLit " = _r." <> qIdent d rk
                            | (lk, rk) <- keyPairs
                            ]
            projClause <- case (cteCols lSrc, cteCols rSrc) of
                (Just lc, Just rc) ->
                    let rNonKeys = filter (`notElem` rKeys) rc
                        rItems =
                            [ if c `elem` lc
                                then qLit "_r." <> qIdent d c <> qLit " AS " <> qIdent d (c <> "_right")
                                else qLit "_r." <> qIdent d c
                            | c <- rNonKeys
                            ]
                     in pure $
                            if null rItems
                                then qLit "_l.*"
                                else qLit "_l.*, " <> mconcat (L.intersperse (qLit ", ") rItems)
                _ -> case d of
                    DialectSnowflake ->
                        let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) rKeys))
                         in pure (qLit "_l.*, _r.* EXCLUDE (" <> excl <> qLit ")")
                    DialectDuckDB ->
                        let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) rKeys))
                         in pure (qLit "_l.*, _r.* EXCLUDE (" <> excl <> qLit ")")
                    DialectBigQuery ->
                        let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) rKeys))
                         in pure (qLit "_l.*, _r.* EXCEPT (" <> excl <> qLit ")")
                    DialectSparkSQL ->
                        let excl = mconcat (L.intersperse (qLit ", ") (map (qIdent d) rKeys))
                         in pure (qLit "_l.*, _r.* EXCEPT (" <> excl <> qLit ")")
                    _ ->
                        failCompile
                            ( UnpushableNode
                                ("Join without USING requires known right schema on " <> T.pack (show d))
                            )
            emitCte
                outCols
                ( qLit "SELECT "
                    <> projClause
                    <> qLit " FROM "
                    <> qIdent d (cteName lSrc)
                    <> qLit aliasKw
                    <> qLit "_l"
                    <> qLit joinKw
                    <> qIdent d (cteName rSrc)
                    <> qLit aliasKw
                    <> qLit "_r ON "
                    <> onCond
                )
compileNode d (SetOp kind left right) = do
    lSrc <- compileNode d left
    rSrc <- compileNode d right
    let opKw = case kind of
            UnionAll -> " UNION ALL "
            UnionDistinct -> case d of
                DialectBigQuery -> " UNION DISTINCT "
                _ -> " UNION "
            Intersect -> case d of
                DialectBigQuery -> " INTERSECT DISTINCT "
                _ -> " INTERSECT "
            Except -> case d of
                DialectBigQuery -> " EXCEPT DISTINCT "
                DialectOracle -> " MINUS "
                _ -> " EXCEPT "
    emitCte
        (cteCols lSrc)
        ( qLit "SELECT * FROM "
            <> qIdent d (cteName lSrc)
            <> qLit opKw
            <> qLit "SELECT * FROM "
            <> qIdent d (cteName rSrc)
        )
compileNode d plan@(Sort _ _) = compileOrderLimitOffset d plan
compileNode d plan@(Limit _ _) = compileOrderLimitOffset d plan
compileNode d plan@(Offset _ _) = compileOrderLimitOffset d plan

-- | Compile contiguous Sort / Limit / Offset (in strict SQL evaluation order)
compileOrderLimitOffset :: SqlDialect -> LogicalPlan -> CompileM CompiledCte
compileOrderLimitOffset d plan = do
    let (mOrds, mLim, mOff, base) = peelOrderLimitOffset plan
    src <- compileNode d base
    ordSqls <- case mOrds of
        Nothing -> pure []
        Just ords -> mapM (liftEither . compileSortOrder d) ords
    let ordClause =
            if null ordSqls
                then mempty
                else qLit " ORDER BY " <> mconcat (L.intersperse (qLit ", ") ordSqls)
        srcQ = qIdent d (cteName src)
    case d of
        DialectTSQL ->
            case (mLim, mOff) of
                (Just n, Nothing) ->
                    emitCte
                        (cteCols src)
                        (qLit ("SELECT TOP (" <> T.pack (show n) <> ") * FROM ") <> srcQ <> ordClause)
                (Just n, Just off) ->
                    let reqOrd = if null ordSqls then qLit " ORDER BY (SELECT NULL)" else ordClause
                     in emitCte
                            (cteCols src)
                            ( qLit "SELECT * FROM "
                                <> srcQ
                                <> reqOrd
                                <> qLit
                                    ( " OFFSET "
                                        <> T.pack (show off)
                                        <> " ROWS FETCH NEXT "
                                        <> T.pack (show n)
                                        <> " ROWS ONLY"
                                    )
                            )
                (Nothing, Just off) ->
                    let reqOrd = if null ordSqls then qLit " ORDER BY (SELECT NULL)" else ordClause
                     in emitCte
                            (cteCols src)
                            ( qLit "SELECT * FROM "
                                <> srcQ
                                <> reqOrd
                                <> qLit (" OFFSET " <> T.pack (show off) <> " ROWS")
                            )
                (Nothing, Nothing) ->
                    emitCte (cteCols src) (qLit "SELECT * FROM " <> srcQ <> ordClause)
        _
            | d `elem` [DialectOracle, DialectDb2] ->
                let offPart = case mOff of
                        Nothing -> mempty
                        Just off -> qLit (" OFFSET " <> T.pack (show off) <> " ROWS")
                    limPart = case (mOff, mLim) of
                        (Nothing, Just n) -> qLit (" FETCH FIRST " <> T.pack (show n) <> " ROWS ONLY")
                        (Just _, Just n) -> qLit (" FETCH NEXT " <> T.pack (show n) <> " ROWS ONLY")
                        (_, Nothing) -> mempty
                 in emitCte
                        (cteCols src)
                        (qLit "SELECT * FROM " <> srcQ <> ordClause <> offPart <> limPart)
            | otherwise ->
                let limClause = case (d, mLim, mOff) of
                        (_, Just n, _) -> qLit (" LIMIT " <> T.pack (show n))
                        (DialectBigQuery, Nothing, Just _) -> qLit " LIMIT 9223372036854775807"
                        (DialectMySQL, Nothing, Just _) -> qLit " LIMIT 18446744073709551615"
                        (DialectMariaDB, Nothing, Just _) -> qLit " LIMIT 18446744073709551615"
                        (DialectSQLite, Nothing, Just _) -> qLit " LIMIT -1"
                        _ -> mempty
                    offClause = case mOff of
                        Nothing -> mempty
                        Just n -> qLit (" OFFSET " <> T.pack (show n))
                 in emitCte
                        (cteCols src)
                        (qLit "SELECT * FROM " <> srcQ <> ordClause <> limClause <> offClause)

-- | Build a SELECT projection list for adding or in-place overwriting a column.
buildDeriveProjection ::
    SqlDialect -> CompiledCte -> Bool -> Text -> SqlQuery -> CompileM SqlQuery
buildDeriveProjection d src isOverwrite outCol exprSql
    | not isOverwrite =
        pure
            ( qIdent d (cteName src)
                <> qLit ".*, "
                <> exprSql
                <> qLit " AS "
                <> qIdent d outCol
            )
    | not (dialectRequiresSchemaForOverwrite d) =
        pure
            (qLit "* REPLACE (" <> exprSql <> qLit " AS " <> qIdent d outCol <> qLit ")")
    | otherwise =
        case cteCols src of
            Just cs ->
                let items =
                        [ if c == outCol
                            then exprSql <> qLit " AS " <> qIdent d outCol
                            else qIdent d c
                        | c <- cs
                        ]
                 in pure (mconcat (L.intersperse (qLit ", ") items))
            Nothing ->
                failCompile
                    (UnpushableNode ("Overwrite requires known schema on " <> T.pack (show d)))

-- * Window Compilation

compileSortOrder :: SqlDialect -> SortOrder -> Either UnpushableReason SqlQuery
compileSortOrder d (Asc e) = do
    eSql <- compileTypedExpr d e
    Right (eSql <> qLit " ASC")
compileSortOrder d (Desc e) = do
    eSql <- compileTypedExpr d e
    Right (eSql <> qLit " DESC")

compileWindowFunc ::
    SqlDialect -> WindowFunc -> Either UnpushableReason SqlQuery
compileWindowFunc _ WRowNumber = Right (qLit "ROW_NUMBER()")
compileWindowFunc _ WRank = Right (qLit "RANK()")
compileWindowFunc _ WDenseRank = Right (qLit "DENSE_RANK()")
compileWindowFunc d (WLag off expr mDef) = do
    eSql <- compileExpr d expr
    defPart <- case mDef of
        Nothing -> Right mempty
        Just defE -> (qLit ", " <>) <$> compileExpr d defE
    Right
        ( qLit "LAG("
            <> eSql
            <> qLit ", "
            <> qLit (T.pack (show off))
            <> defPart
            <> qLit ")"
        )
compileWindowFunc d (WLead off expr mDef) = do
    eSql <- compileExpr d expr
    defPart <- case mDef of
        Nothing -> Right mempty
        Just defE -> (qLit ", " <>) <$> compileExpr d defE
    Right
        ( qLit "LEAD("
            <> eSql
            <> qLit ", "
            <> qLit (T.pack (show off))
            <> defPart
            <> qLit ")"
        )
compileWindowFunc d (WFirstValue expr) = do
    eSql <- compileExpr d expr
    Right (qLit "FIRST_VALUE(" <> eSql <> qLit ")")
compileWindowFunc d (WLastValue expr) = do
    eSql <- compileExpr d expr
    Right (qLit "LAST_VALUE(" <> eSql <> qLit ")")
compileWindowFunc d (WAgg expr) = compileExpr d expr

compileWindowSpec ::
    SqlDialect -> WindowSpec -> Either UnpushableReason SqlQuery
compileWindowSpec d spec = do
    let partClause =
            [ qLit "PARTITION BY "
                <> mconcat (L.intersperse (qLit ", ") (map (qIdent d) (wsPartitionBy spec)))
            | not (null (wsPartitionBy spec))
            ]
    ordClause <-
        if null (wsOrderBy spec)
            then Right []
            else do
                ords <- mapM (compileSortOrder d) (wsOrderBy spec)
                Right [qLit "ORDER BY " <> mconcat (L.intersperse (qLit ", ") ords)]
    frameClause <- case wsFrame spec of
        Nothing -> Right []
        Just (RowsFrame s e) ->
            Right [qLit "ROWS BETWEEN " <> compileBound s <> qLit " AND " <> compileBound e]
        Just (RangeFrame s e) -> do
            let hasNumericOffset = isOffsetBound s || isOffsetBound e
            if hasNumericOffset && d `elem` [DialectSnowflake, DialectTSQL]
                then Left (UnpushableOp "RANGE frame numeric offset" d)
                else
                    if hasNumericOffset && length (wsOrderBy spec) /= 1
                        then
                            Left (UnpushableOp "RANGE frame numeric offset requires single ORDER BY key" d)
                        else
                            Right
                                [qLit "RANGE BETWEEN " <> compileBound s <> qLit " AND " <> compileBound e]
    Right
        (mconcat (L.intersperse (qLit " ") (partClause ++ ordClause ++ frameClause)))
  where
    isOffsetBound (Preceding _) = True
    isOffsetBound (Following _) = True
    isOffsetBound _ = False
    compileBound UnboundedPreceding = qLit "UNBOUNDED PRECEDING"
    compileBound (Preceding k) = qLit (T.pack (show (max 0 k)) <> " PRECEDING")
    compileBound CurrentRow = qLit "CURRENT ROW"
    compileBound (Following k) = qLit (T.pack (show (max 0 k)) <> " FOLLOWING")
    compileBound UnboundedFollowing = qLit "UNBOUNDED FOLLOWING"

-- * OpRef-Driven Expression Compilation

-- | True if the expression can be compiled to SQL for the given dialect.
isExprPushable :: SqlDialect -> E.SomeExpr -> Bool
isExprPushable d se = case compileExpr d se of
    Right _ -> True
    Left _ -> False

-- | Compile an existentially wrapped expression to a parameterized 'SqlQuery'.
compileExpr :: SqlDialect -> E.SomeExpr -> Either UnpushableReason SqlQuery
compileExpr d (E.SomeExpr e) = compileTypedExpr d e

-- | Detect whether an expression is a literal SQL @NULL@ (@Lit Nothing@).
isNullLiteral :: forall a. E.Expr a -> Bool
isNullLiteral (E.Lit v) = case compileLit (typeRep @a) v of
    Right (SqlQuery [SqlParamPart ParamNull]) -> True
    _ -> False
isNullLiteral _ = False

-- | Compile a typed 'E.Expr' to a parameterized 'SqlQuery'.
compileTypedExpr ::
    forall a. SqlDialect -> E.Expr a -> Either UnpushableReason SqlQuery
compileTypedExpr d expr = case expr of
    E.Col name -> Right (qIdent d name)
    E.Lit (v :: a) -> compileLit (typeRep @a) v
    E.Unary op inner -> case E.unaryId op of
        Builtin uid -> do
            innerSql <- compileTypedExpr d inner
            compileUnOp d uid innerSql
        Named n -> Left (UnpushableOp ("Named:" <> n) d)
        Anonymous l -> Left (UnpushableOp ("Anonymous:" <> l) d)
    E.Binary op l r -> case E.binaryId op of
        Builtin BEq
            | isNullLiteral r -> do
                lSql <- compileTypedExpr d l
                Right (qLit "(" <> lSql <> qLit " IS NULL)")
            | isNullLiteral l -> do
                rSql <- compileTypedExpr d r
                Right (qLit "(" <> rSql <> qLit " IS NULL)")
        Builtin BNeq
            | isNullLiteral r -> do
                lSql <- compileTypedExpr d l
                Right (qLit "(" <> lSql <> qLit " IS NOT NULL)")
            | isNullLiteral l -> do
                rSql <- compileTypedExpr d r
                Right (qLit "(" <> rSql <> qLit " IS NOT NULL)")
        Builtin bid -> do
            lSql <- compileTypedExpr d l
            rSql <- compileTypedExpr d r
            compileBinOp d bid lSql rSql
        Named n -> Left (UnpushableOp ("Named:" <> n) d)
        Anonymous l' -> Left (UnpushableOp ("Anonymous:" <> l') d)
    E.If c t f -> do
        cSql <- compileTypedExpr d c
        tSql <- compileTypedExpr d t
        fSql <- compileTypedExpr d f
        Right
            ( qLit "(CASE WHEN "
                <> cSql
                <> qLit " THEN "
                <> tSql
                <> qLit " ELSE "
                <> fSql
                <> qLit " END)"
            )
    E.Agg strat inner -> case E.aggStrategyId strat of
        Builtin aid -> do
            innerSql <- compileTypedExpr d inner
            compileAgg d aid innerSql
        Named n -> Left (UnpushableOp ("Named:" <> n) d)
        Anonymous l -> Left (UnpushableOp ("Anonymous:" <> l) d)
    E.Over keys E.RowNumber ->
        let partPart =
                if null keys
                    then mempty
                    else
                        qLit "PARTITION BY "
                            <> mconcat (L.intersperse (qLit ", ") (map (qIdent d) keys))
            ordPart =
                if d == DialectTSQL
                    then (if null keys then mempty else qLit " ") <> qLit "ORDER BY (SELECT NULL)"
                    else mempty
         in Right (qLit "(ROW_NUMBER() OVER (" <> partPart <> ordPart <> qLit ") - 1)")
    E.Over keys inner -> do
        innerSql <- compileTypedExpr d inner
        let partPart =
                if null keys
                    then mempty
                    else
                        qLit "PARTITION BY "
                            <> mconcat (L.intersperse (qLit ", ") (map (qIdent d) keys))
        Right (innerSql <> qLit " OVER (" <> partPart <> qLit ")")
    E.RowNumber ->
        Left
            (UnpushableExpr "RowNumber requires Over(...) or plan-level Window WRowNumber")
    E.CastWith colName (Builtin _) _ ->
        Right
            ( qLit "CAST("
                <> qIdent d colName
                <> qLit " AS "
                <> qLit (dialectSqlType d (T.pack (show (typeRep @a))))
                <> qLit ")"
            )
    E.CastExprWith (Builtin _) _ inner -> do
        innerSql <- compileTypedExpr d inner
        Right
            ( qLit "CAST("
                <> innerSql
                <> qLit " AS "
                <> qLit (dialectSqlType d (T.pack (show (typeRep @a))))
                <> qLit ")"
            )
    E.CastWith{} -> Left (UnpushableExpr "custom CastWith")
    E.CastExprWith{} -> Left (UnpushableExpr "custom CastExprWith")
    E.Var _ -> Left (UnpushableExpr "Var")
    E.Lam _ -> Left (UnpushableExpr "Lam")
    E.App _ _ -> Left (UnpushableExpr "App")
    E.Prim _ _ -> Left (UnpushableExpr "Prim")

-- | Lower any supported Haskell literal into a bound 'SqlParamPart' (NFR-1.4).
compileLit :: TypeRep a -> a -> Either UnpushableReason SqlQuery
compileLit tr v
    | Just Refl <- testEquality tr (typeRep @Bool) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Int) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Int8) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Int16) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Int32) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Int64) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Word) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Word8) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Word16) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Word32) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Word64) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Double) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Float) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Text) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @String) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @ByteString) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @Day) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @UTCTime) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @TimeOfDay) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @DiffTime) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Bool)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Int)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Int64)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Double)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Text)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe Day)) = Right (qParam v)
    | Just Refl <- testEquality tr (typeRep @(Maybe UTCTime)) = Right (qParam v)
    | otherwise =
        Left (UnpushableExpr ("unsupported literal type: " <> T.pack (show tr)))

-- | Whether a unary builtin is supported by the target SQL dialect.
isUnOpPushable :: SqlDialect -> UnOpId -> Bool
isUnOpPushable d uid = case compileUnOp d uid (qLit "x") of
    Right _ -> True
    Left _ -> False

compileUnOp ::
    SqlDialect -> UnOpId -> SqlQuery -> Either UnpushableReason SqlQuery
compileUnOp d uid x = case uid of
    UNegate -> Right (qLit "(-(" <> x <> qLit "))")
    UAbs -> Right (qLit "ABS(" <> x <> qLit ")")
    USignum -> Right (qLit "SIGN(" <> x <> qLit ")")
    UExp -> Right (qLit "EXP(" <> x <> qLit ")")
    USqrt -> Right (qLit "SQRT(" <> x <> qLit ")")
    ULog -> case d of
        DialectTSQL -> Right (qLit "LOG(" <> x <> qLit ")")
        _ -> Right (qLit "LN(" <> x <> qLit ")")
    USin -> Right (qLit "SIN(" <> x <> qLit ")")
    UCos -> Right (qLit "COS(" <> x <> qLit ")")
    UTan -> Right (qLit "TAN(" <> x <> qLit ")")
    UAsin -> Right (qLit "ASIN(" <> x <> qLit ")")
    UAcos -> Right (qLit "ACOS(" <> x <> qLit ")")
    UAtan -> Right (qLit "ATAN(" <> x <> qLit ")")
    USinh -> Right (qLit "SINH(" <> x <> qLit ")")
    UCosh -> Right (qLit "COSH(" <> x <> qLit ")")
    UAsinh -> Right (qLit "ASINH(" <> x <> qLit ")")
    UAcosh -> Right (qLit "ACOSH(" <> x <> qLit ")")
    UAtanh -> Right (qLit "ATANH(" <> x <> qLit ")")
    UNot -> Right (qLit "(NOT (" <> x <> qLit "))")
    UToDouble ->
        Right
            (qLit "CAST(" <> x <> qLit " AS " <> qLit (dialectSqlType d "Double") <> qLit ")")
    URelu -> case d of
        DialectTSQL ->
            Right (qLit "(CASE WHEN " <> x <> qLit " > 0 THEN " <> x <> qLit " ELSE 0 END)")
        DialectSQLite ->
            Right (qLit "(CASE WHEN " <> x <> qLit " > 0 THEN " <> x <> qLit " ELSE 0 END)")
        _ -> Right (qLit "GREATEST(" <> x <> qLit ", 0)")
    UToMaybe -> Right x
    UFromMaybe defTxt ->
        case parseDefaultParam defTxt of
            Just p ->
                Right
                    (qLit "COALESCE(" <> x <> qLit ", " <> SqlQuery [SqlParamPart p] <> qLit ")")
            Nothing -> Left (UnpushableOp (unOpName uid) d)
    UIsJust -> Right (qLit "(" <> x <> qLit " IS NOT NULL)")
    UIsNothing -> Right (qLit "(" <> x <> qLit " IS NULL)")
    UFromJust -> Right x
    UTextLength -> case d of
        DialectTSQL -> Right (qLit "LEN(" <> x <> qLit ")")
        DialectMySQL -> Right (qLit "CHAR_LENGTH(" <> x <> qLit ")")
        DialectMariaDB -> Right (qLit "CHAR_LENGTH(" <> x <> qLit ")")
        _ -> Right (qLit "LENGTH(" <> x <> qLit ")")
    UToLower -> Right (qLit "LOWER(" <> x <> qLit ")")
    UToUpper -> Right (qLit "UPPER(" <> x <> qLit ")")
    UStrip -> Right (qLit "TRIM(" <> x <> qLit ")")
    USplitOn sep -> case d of
        DialectPostgres -> Right (qLit "STRING_TO_ARRAY(" <> x <> qLit ", " <> qParam sep <> qLit ")")
        DialectDuckDB -> Right (qLit "STRING_SPLIT(" <> x <> qLit ", " <> qParam sep <> qLit ")")
        DialectSnowflake -> Right (qLit "SPLIT(" <> x <> qLit ", " <> qParam sep <> qLit ")")
        DialectBigQuery -> Right (qLit "SPLIT(" <> x <> qLit ", " <> qParam sep <> qLit ")")
        DialectSparkSQL -> Right (qLit "SPLIT(" <> x <> qLit ", " <> qParam sep <> qLit ")")
        _ -> Left (UnpushableOp "splitOn" d)
    URegexReplace pat repl -> case d of
        DialectTSQL -> Left (UnpushableOp "regexReplace" d)
        DialectSQLite -> Left (UnpushableOp "regexReplace" d)
        DialectPostgres ->
            Right
                ( qLit "REGEXP_REPLACE("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", "
                    <> qParam repl
                    <> qLit ", 'g')"
                )
        _ ->
            Right
                ( qLit "REGEXP_REPLACE("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", "
                    <> qParam repl
                    <> qLit ")"
                )
    URegexCapture pat grp -> case d of
        DialectSnowflake ->
            Right
                ( qLit "REGEXP_SUBSTR("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", 1, 1, 'e', "
                    <> qParam grp
                    <> qLit ")"
                )
        DialectOracle ->
            Right
                ( qLit "REGEXP_SUBSTR("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", 1, 1, NULL, "
                    <> qParam grp
                    <> qLit ")"
                )
        DialectDb2 ->
            Right
                ( qLit "REGEXP_SUBSTR("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", 1, 1, '', "
                    <> qParam grp
                    <> qLit ")"
                )
        DialectBigQuery
            | grp == 0 || grp == 1 ->
                Right (qLit "REGEXP_EXTRACT(" <> x <> qLit ", " <> qParam pat <> qLit ")")
            | otherwise ->
                Left (UnpushableOp ("regexCapture(group=" <> T.pack (show grp) <> ")") d)
        DialectSparkSQL ->
            Right
                ( qLit "REGEXP_EXTRACT("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", "
                    <> qParam grp
                    <> qLit ")"
                )
        DialectPostgres ->
            if grp <= 0
                then Right (qLit "SUBSTRING(" <> x <> qLit " FROM " <> qParam pat <> qLit ")")
                else
                    Right
                        ( qLit "(REGEXP_MATCH("
                            <> x
                            <> qLit ", "
                            <> qParam pat
                            <> qLit "))["
                            <> qLit (T.pack (show grp))
                            <> qLit "]"
                        )
        DialectDuckDB ->
            Right
                ( qLit "regexp_extract("
                    <> x
                    <> qLit ", "
                    <> qParam pat
                    <> qLit ", "
                    <> qParam grp
                    <> qLit ")"
                )
        DialectMySQL
            | grp == 0 ->
                Right (qLit "REGEXP_SUBSTR(" <> x <> qLit ", " <> qParam pat <> qLit ")")
            | otherwise ->
                Left (UnpushableOp ("regexCapture(group=" <> T.pack (show grp) <> ")") d)
        DialectMariaDB
            | grp == 0 ->
                Right (qLit "REGEXP_SUBSTR(" <> x <> qLit ", " <> qParam pat <> qLit ")")
            | otherwise ->
                Left (UnpushableOp ("regexCapture(group=" <> T.pack (show grp) <> ")") d)
        DialectTSQL -> Left (UnpushableOp "regexCapture" d)
        DialectSQLite -> Left (UnpushableOp "regexCapture" d)
    UJsonExtractText path -> compileJsonExtractText d path x
    UJsonExtractTyped path tyTag -> do
        extracted <- compileJsonExtractText d path x
        Right
            ( qLit "CAST("
                <> extracted
                <> qLit " AS "
                <> qLit (dialectSqlType d tyTag)
                <> qLit ")"
            )
    UMd5Hex -> case d of
        DialectBigQuery -> Right (qLit "TO_HEX(MD5(" <> x <> qLit "))")
        DialectDuckDB -> Right (qLit "md5(" <> x <> qLit ")")
        DialectTSQL ->
            Right
                ( qLit "LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', CAST("
                    <> x
                    <> qLit " AS VARCHAR(MAX))), 2))"
                )
        DialectOracle -> Right (qLit "LOWER(RAWTOHEX(STANDARD_HASH(" <> x <> qLit ", 'MD5')))")
        DialectDb2 -> Right (qLit "LOWER(HEX(HASH(" <> x <> qLit ", 0)))")
        DialectSQLite -> Left (UnpushableOp "md5Hex" d)
        _ -> Right (qLit "MD5(" <> x <> qLit ")")
    USha256Hex -> case d of
        DialectSnowflake -> Right (qLit "SHA2(" <> x <> qLit ", 256)")
        DialectMySQL -> Right (qLit "SHA2(" <> x <> qLit ", 256)")
        DialectMariaDB -> Right (qLit "SHA2(" <> x <> qLit ", 256)")
        DialectSparkSQL -> Right (qLit "SHA2(" <> x <> qLit ", 256)")
        DialectBigQuery -> Right (qLit "TO_HEX(SHA256(" <> x <> qLit "))")
        DialectPostgres -> Right (qLit "ENCODE(SHA256(CONVERT_TO(" <> x <> qLit ", 'UTF8')), 'hex')")
        DialectDuckDB -> Right (qLit "sha256(" <> x <> qLit ")")
        DialectTSQL ->
            Right
                ( qLit "LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', CAST("
                    <> x
                    <> qLit " AS VARCHAR(MAX))), 2))"
                )
        DialectOracle -> Right (qLit "LOWER(RAWTOHEX(STANDARD_HASH(" <> x <> qLit ", 'SHA256')))")
        DialectDb2 -> Right (qLit "LOWER(HEX(HASH(" <> x <> qLit ", 2)))")
        DialectSQLite -> Left (UnpushableOp "sha256Hex" d)
    -- No standard built-in SQL URL_DECODE scalar across engines.
    UUrlDecode -> Left (UnpushableOp "urlDecode" d)
    UListLength -> case d of
        DialectSnowflake -> Right (qLit "ARRAY_SIZE(" <> x <> qLit ")")
        DialectBigQuery -> Right (qLit "ARRAY_LENGTH(" <> x <> qLit ")")
        DialectPostgres -> Right (qLit "CARDINALITY(" <> x <> qLit ")")
        DialectDuckDB -> Right (qLit "LEN(" <> x <> qLit ")")
        DialectSparkSQL -> Right (qLit "SIZE(" <> x <> qLit ")")
        DialectMySQL -> Right (qLit "JSON_LENGTH(" <> x <> qLit ")")
        DialectMariaDB -> Right (qLit "JSON_LENGTH(" <> x <> qLit ")")
        DialectSQLite -> Right (qLit "json_array_length(" <> x <> qLit ")")
        _ -> Left (UnpushableOp "listLength" d)
    _ -> Left (UnpushableOp (unOpName uid) d)

compileJsonExtractText ::
    SqlDialect -> Text -> SqlQuery -> Either UnpushableReason SqlQuery
compileJsonExtractText d path x = case d of
    DialectSnowflake ->
        let sfPath = case T.stripPrefix "$." path of
                Just p -> p
                Nothing -> fromMaybePath path
         in Right
                (qLit "JSON_EXTRACT_PATH_TEXT(" <> x <> qLit ", " <> qParam sfPath <> qLit ")")
    DialectBigQuery ->
        Right (qLit "JSON_VALUE(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectTSQL ->
        Right (qLit "JSON_VALUE(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectOracle ->
        Right (qLit "JSON_VALUE(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectDb2 ->
        Right (qLit "JSON_VALUE(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectPostgres ->
        Right
            ( qLit "(jsonb_path_query_first(("
                <> x
                <> qLit ")::jsonb, ("
                <> qParam path
                <> qLit ")::jsonpath) #>> '{}')"
            )
    DialectDuckDB ->
        Right (qLit "json_extract_string(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectMySQL ->
        Right
            (qLit "JSON_UNQUOTE(JSON_EXTRACT(" <> x <> qLit ", " <> qParam path <> qLit "))")
    DialectMariaDB ->
        Right
            (qLit "JSON_UNQUOTE(JSON_EXTRACT(" <> x <> qLit ", " <> qParam path <> qLit "))")
    DialectSQLite ->
        Right (qLit "json_extract(" <> x <> qLit ", " <> qParam path <> qLit ")")
    DialectSparkSQL ->
        Right (qLit "get_json_object(" <> x <> qLit ", " <> qParam path <> qLit ")")
  where
    fromMaybePath p = fromMaybe p (T.stripPrefix "$" p)

-- | Parse the 'show'-encoded default literal stored in 'UFromMaybe' into a.
parseDefaultParam :: Text -> Maybe SqlParam
parseDefaultParam raw =
    let s = T.unpack (T.strip raw)
     in case readMaybe @Int64 s of
            Just i -> Just (ParamInt64 i)
            Nothing -> case readMaybe @Double s of
                Just x -> Just (ParamDouble x)
                Nothing -> case readMaybe @Bool s of
                    Just b -> Just (ParamBool b)
                    Nothing -> case readMaybe @String s of
                        Just str -> Just (ParamText (T.pack str))
                        Nothing -> Nothing

-- | Whether a binary builtin is supported by the target SQL dialect.
isBinOpPushable :: SqlDialect -> BinOpId -> Bool
isBinOpPushable d bid = case compileBinOp d bid (qLit "a") (qLit "b") of
    Right _ -> True
    Left _ -> False

compileBinOp ::
    SqlDialect ->
    BinOpId ->
    SqlQuery ->
    SqlQuery ->
    Either UnpushableReason SqlQuery
compileBinOp d bid l r = case bid of
    BAdd -> infixOp "+"
    BSub -> infixOp "-"
    BMult -> infixOp "*"
    BDivide -> infixOp "/"
    BNullAdd -> infixOp "+"
    BNullSub -> infixOp "-"
    BNullMul -> infixOp "*"
    BNullDiv -> infixOp "/"
    BExponentiate -> Right (qLit "POWER(" <> l <> qLit ", " <> r <> qLit ")")
    BPow -> Right (qLit "POWER(" <> l <> qLit ", " <> r <> qLit ")")
    BPowFrac -> Right (qLit "POWER(" <> l <> qLit ", " <> r <> qLit ")")
    BLogBase -> case d of
        DialectTSQL -> Right (qLit "LOG(" <> r <> qLit ", " <> l <> qLit ")")
        _ -> Right (qLit "LOG(" <> l <> qLit ", " <> r <> qLit ")")
    BDiv -> Right (qLit "FLOOR(" <> l <> qLit " / " <> r <> qLit ")")
    BMod -> case d of
        DialectTSQL -> infixOp "%"
        DialectSQLite -> infixOp "%"
        _ -> Right (qLit "MOD(" <> l <> qLit ", " <> r <> qLit ")")
    BEq -> infixOp "="
    BNeq -> infixOp "<>"
    BLt -> infixOp "<"
    BLeq -> infixOp "<="
    BGt -> infixOp ">"
    BGeq -> infixOp ">="
    BAnd -> infixOp "AND"
    BOr -> infixOp "OR"
    BNullAnd -> infixOp "AND"
    BNullOr -> infixOp "OR"
    BMin -> case d of
        DialectSQLite -> Right (qLit "MIN(" <> l <> qLit ", " <> r <> qLit ")")
        DialectTSQL ->
            Right
                ( qLit "(CASE WHEN "
                    <> l
                    <> qLit " <= "
                    <> r
                    <> qLit " THEN "
                    <> l
                    <> qLit " ELSE "
                    <> r
                    <> qLit " END)"
                )
        _ -> Right (qLit "LEAST(" <> l <> qLit ", " <> r <> qLit ")")
    BMax -> case d of
        DialectSQLite -> Right (qLit "MAX(" <> l <> qLit ", " <> r <> qLit ")")
        DialectTSQL ->
            Right
                ( qLit "(CASE WHEN "
                    <> l
                    <> qLit " >= "
                    <> r
                    <> qLit " THEN "
                    <> l
                    <> qLit " ELSE "
                    <> r
                    <> qLit " END)"
                )
        _ -> Right (qLit "GREATEST(" <> l <> qLit ", " <> r <> qLit ")")
    BConcat -> case d of
        DialectSQLite -> infixOp "||"
        DialectOracle -> infixOp "||"
        DialectDb2 -> infixOp "||"
        _ -> Right (qLit "CONCAT(" <> l <> qLit ", " <> r <> qLit ")")
    BContains -> case d of
        DialectBigQuery -> Right (qLit "(STRPOS(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectPostgres -> Right (qLit "(STRPOS(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectTSQL -> Right (qLit "(CHARINDEX(" <> r <> qLit ", " <> l <> qLit ") > 0)")
        DialectOracle -> Right (qLit "(INSTR(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectSQLite -> Right (qLit "(INSTR(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectMySQL -> Right (qLit "(INSTR(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectMariaDB -> Right (qLit "(INSTR(" <> l <> qLit ", " <> r <> qLit ") > 0)")
        DialectDb2 -> Right (qLit "(LOCATE(" <> r <> qLit ", " <> l <> qLit ") > 0)")
        _ -> Right (qLit "CONTAINS(" <> l <> qLit ", " <> r <> qLit ")")
    BDaysBetween -> case d of
        DialectSnowflake -> Right (qLit "DATEDIFF('day', " <> r <> qLit ", " <> l <> qLit ")")
        DialectTSQL -> Right (qLit "DATEDIFF(day, " <> r <> qLit ", " <> l <> qLit ")")
        DialectBigQuery -> Right (qLit "DATE_DIFF(" <> l <> qLit ", " <> r <> qLit ", DAY)")
        DialectDuckDB -> Right (qLit "DATE_DIFF('day', " <> r <> qLit ", " <> l <> qLit ")")
        DialectMySQL -> Right (qLit "DATEDIFF(" <> l <> qLit ", " <> r <> qLit ")")
        DialectMariaDB -> Right (qLit "DATEDIFF(" <> l <> qLit ", " <> r <> qLit ")")
        DialectSparkSQL -> Right (qLit "DATEDIFF(" <> l <> qLit ", " <> r <> qLit ")")
        DialectPostgres -> Right (qLit "((" <> l <> qLit ")::date - (" <> r <> qLit ")::date)")
        DialectOracle -> Right (qLit "(TRUNC(" <> l <> qLit ") - TRUNC(" <> r <> qLit "))")
        DialectSQLite ->
            Right
                ( qLit "CAST(julianday("
                    <> l
                    <> qLit ") - julianday("
                    <> r
                    <> qLit ") AS INTEGER)"
                )
        DialectDb2 -> Right (qLit "(DAYS(" <> l <> qLit ") - DAYS(" <> r <> qLit "))")
    BBitAnd -> case d of
        DialectSnowflake -> Right (qLit "BITAND(" <> l <> qLit ", " <> r <> qLit ")")
        DialectOracle -> Right (qLit "BITAND(" <> l <> qLit ", " <> r <> qLit ")")
        DialectDb2 -> Right (qLit "BITAND(" <> l <> qLit ", " <> r <> qLit ")")
        _ -> infixOp "&"
    BBitOr -> case d of
        DialectSnowflake -> Right (qLit "BITOR(" <> l <> qLit ", " <> r <> qLit ")")
        DialectDb2 -> Right (qLit "BITOR(" <> l <> qLit ", " <> r <> qLit ")")
        DialectOracle -> Left (UnpushableOp "bitOr" d)
        _ -> infixOp "|"
    BBitXor -> case d of
        DialectSnowflake -> Right (qLit "BITXOR(" <> l <> qLit ", " <> r <> qLit ")")
        DialectDb2 -> Right (qLit "BITXOR(" <> l <> qLit ", " <> r <> qLit ")")
        DialectPostgres -> infixOp "#"
        DialectOracle -> Left (UnpushableOp "bitXor" d)
        DialectSQLite -> Left (UnpushableOp "bitXor" d)
        _ -> infixOp "^"
    BShiftL -> case d of
        DialectSnowflake -> Right (qLit "BITSHIFTLEFT(" <> l <> qLit ", " <> r <> qLit ")")
        DialectOracle -> Left (UnpushableOp "shiftL" d)
        DialectDb2 -> Left (UnpushableOp "shiftL" d)
        DialectTSQL -> Right (qLit "LEFT_SHIFT(" <> l <> qLit ", " <> r <> qLit ")")
        _ -> infixOp "<<"
    BShiftR -> case d of
        DialectSnowflake -> Right (qLit "BITSHIFTRIGHT(" <> l <> qLit ", " <> r <> qLit ")")
        DialectOracle -> Left (UnpushableOp "shiftR" d)
        DialectDb2 -> Left (UnpushableOp "shiftR" d)
        DialectTSQL -> Right (qLit "RIGHT_SHIFT(" <> l <> qLit ", " <> r <> qLit ")")
        _ -> infixOp ">>"
  where
    infixOp sym = Right (qLit "(" <> l <> qLit (" " <> sym <> " ") <> r <> qLit ")")

-- | Whether an aggregate builtin is supported by the target SQL dialect.
isAggPushable :: SqlDialect -> AggId -> Bool
isAggPushable d aid = case compileAgg d aid (qLit "x") of
    Right _ -> True
    Left _ -> False

compileAgg ::
    SqlDialect -> AggId -> SqlQuery -> Either UnpushableReason SqlQuery
compileAgg d aid x = case aid of
    ASum -> Right (qLit "SUM(" <> x <> qLit ")")
    ASumMaybe -> Right (qLit "SUM(" <> x <> qLit ")")
    AMinimum -> Right (qLit "MIN(" <> x <> qLit ")")
    AMaximum -> Right (qLit "MAX(" <> x <> qLit ")")
    AMean -> Right (qLit "AVG(" <> x <> qLit ")")
    AMeanMaybe -> Right (qLit "AVG(" <> x <> qLit ")")
    ACount -> Right (qLit "COUNT(" <> x <> qLit ")")
    ACountDistinct -> Right (qLit "COUNT(DISTINCT " <> x <> qLit ")")
    AVariance -> case d of
        DialectTSQL -> Right (qLit "VAR(" <> x <> qLit ")")
        DialectSQLite -> Left (UnpushableOp "variance" d)
        _ -> Right (qLit "VAR_SAMP(" <> x <> qLit ")")
    AStddev -> case d of
        DialectTSQL -> Right (qLit "STDEV(" <> x <> qLit ")")
        DialectSQLite -> Left (UnpushableOp "stddev" d)
        _ -> Right (qLit "STDDEV_SAMP(" <> x <> qLit ")")
    AStddevMaybe -> compileAgg d AStddev x
    AMedian -> case d of
        DialectPostgres -> Right (qLit "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY " <> x <> qLit ")")
        DialectOracle -> Right (qLit "MEDIAN(" <> x <> qLit ")")
        DialectDb2 -> Right (qLit "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY " <> x <> qLit ")")
        DialectBigQuery -> Right (qLit "APPROX_QUANTILES(" <> x <> qLit ", 2)[OFFSET(1)]")
        DialectSnowflake -> Right (qLit "MEDIAN(" <> x <> qLit ")")
        DialectDuckDB -> Right (qLit "MEDIAN(" <> x <> qLit ")")
        DialectSparkSQL -> Right (qLit "MEDIAN(" <> x <> qLit ")")
        _ -> Left (UnpushableOp "median" d)
    AMedianMaybe -> compileAgg d AMedian x
    APercentile p ->
        let frac = T.pack (show (fromIntegral p / (100.0 :: Double)))
         in case d of
                DialectBigQuery ->
                    Right
                        ( qLit "APPROX_QUANTILES("
                            <> x
                            <> qLit ", 100)[OFFSET("
                            <> qLit (T.pack (show p))
                            <> qLit ")]"
                        )
                DialectSparkSQL ->
                    Right (qLit "PERCENTILE(" <> x <> qLit ", " <> qLit frac <> qLit ")")
                _
                    | d
                        `elem` [DialectPostgres, DialectOracle, DialectDb2, DialectSnowflake, DialectDuckDB] ->
                        Right
                            ( qLit "PERCENTILE_CONT("
                                <> qLit frac
                                <> qLit ") WITHIN GROUP (ORDER BY "
                                <> x
                                <> qLit ")"
                            )
                    | otherwise -> Left (UnpushableOp (aggName aid) d)
    ACollect -> case d of
        DialectSparkSQL -> Right (qLit "COLLECT_LIST(" <> x <> qLit ")")
        _
            | d `elem` [DialectSnowflake, DialectBigQuery, DialectPostgres, DialectDuckDB] ->
                Right (qLit "ARRAY_AGG(" <> x <> qLit ")")
            | otherwise -> Left (UnpushableOp "collect" d)
    AArrayAggDistinct -> case d of
        DialectSparkSQL -> Right (qLit "COLLECT_SET(" <> x <> qLit ")")
        _
            | d `elem` [DialectSnowflake, DialectBigQuery, DialectPostgres, DialectDuckDB] ->
                Right (qLit "ARRAY_AGG(DISTINCT " <> x <> qLit ")")
            | otherwise -> Left (UnpushableOp "arrayAggDistinct" d)
    _ -> Left (UnpushableOp (aggName aid) d)
