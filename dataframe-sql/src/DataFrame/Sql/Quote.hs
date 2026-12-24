{-# LANGUAGE TemplateHaskell #-}

-- | Quasiquoters for 'SqlQuery' and 'SqlFragment' with @#{expr}@ splices.
module DataFrame.Sql.Quote (
    sql,
    sqlUnchecked,
    sqlFrag,
) where

import Control.Monad (when)
import Data.Char (isAlphaNum, isDigit, isHexDigit, isSpace)
import qualified Data.Text as T
import qualified Language.Haskell.Exts.Extension as HSEExt
import qualified Language.Haskell.Exts.Parser as HSE
import qualified Language.Haskell.Meta.Syntax.Translate as MetaTranslate
import Language.Haskell.TH (
    Exp,
    Extension (NumericUnderscores),
    Q,
    appE,
    extsEnabled,
    listE,
    loc_filename,
    loc_start,
    location,
    runIO,
    stringE,
 )
import Language.Haskell.TH.Quote (QuasiQuoter (..))

import DataFrame.Sql.Internal.DuckDB (validateSql)
import DataFrame.Sql.Internal.Interpolate (
    Pos (..),
    Segment (..),
    fmtPos,
    splitInterpolations,
 )
import DataFrame.Sql.Query (
    SqlFragment (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlSplice (..),
 )

-- | SQL quasiquoter producing a 'SqlQuery' with compile-time syntax checking.
sql :: QuasiQuoter
sql =
    QuasiQuoter
        { quoteExp = compileSql True
        , quotePat = const (fail "sql quasiquoter cannot be used in patterns")
        , quoteType = const (fail "sql quasiquoter cannot be used in types")
        , quoteDec =
            const (fail "sql quasiquoter cannot be used in declarations")
        }

-- | Like 'sql', skipping compile-time SQL syntax validation.
sqlUnchecked :: QuasiQuoter
sqlUnchecked =
    QuasiQuoter
        { quoteExp = compileSql False
        , quotePat =
            const (fail "sqlUnchecked quasiquoter cannot be used in patterns")
        , quoteType =
            const (fail "sqlUnchecked quasiquoter cannot be used in types")
        , quoteDec =
            const
                (fail "sqlUnchecked quasiquoter cannot be used in declarations")
        }

-- | SQL fragment quasiquoter producing a composable 'SqlFragment'.
sqlFrag :: QuasiQuoter
sqlFrag =
    QuasiQuoter
        { quoteExp = compileSqlFrag
        , quotePat =
            const (fail "sqlFrag quasiquoter cannot be used in patterns")
        , quoteType = const (fail "sqlFrag quasiquoter cannot be used in types")
        , quoteDec =
            const (fail "sqlFrag quasiquoter cannot be used in declarations")
        }

compileSql :: Bool -> String -> Q Exp
compileSql checkSyntax raw = do
    loc <- location
    let (startLine, startCol) = loc_start loc
        startPos = Pos startLine startCol
    segs <- case splitInterpolations startPos raw of
        Left err ->
            fail $
                loc_filename loc
                    ++ ":"
                    ++ show startLine
                    ++ ":"
                    ++ show startCol
                    ++ ": sql quasiquoter error: "
                    ++ err
        Right ss -> pure ss
    when checkSyntax $ do
        let placeholderSql = buildValidationSql segs
        res <- runIO (validateSql placeholderSql)
        case res of
            Right () -> pure ()
            Left errMsg ->
                fail $
                    loc_filename loc
                        ++ ":"
                        ++ show startLine
                        ++ ":"
                        ++ show startCol
                        ++ ": SQL syntax error:\n"
                        ++ T.unpack errMsg
    partsExp <- buildPartsExp (loc_filename loc) segs
    [|SqlQuery (concat $(pure partsExp))|]

compileSqlFrag :: String -> Q Exp
compileSqlFrag raw = do
    loc <- location
    let (startLine, startCol) = loc_start loc
        startPos = Pos startLine startCol
    segs <- case splitInterpolations startPos raw of
        Left err ->
            fail $
                loc_filename loc
                    ++ ":"
                    ++ show startLine
                    ++ ":"
                    ++ show startCol
                    ++ ": sqlFrag quasiquoter error: "
                    ++ err
        Right ss -> pure ss
    partsExp <- buildPartsExp (loc_filename loc) segs
    [|SqlFragment (concat $(pure partsExp))|]

buildValidationSql :: [Segment] -> T.Text
buildValidationSql segs = T.pack (concat (zipWith renderSeg [0 :: Int ..] segs))
  where
    renderSeg _ (LitSeg _ s) = s
    renderSeg i (SpliceSeg _ expr) =
        let nls = replicate (length (filter (== '\n') expr)) '\n'
         in "__df_splice_" ++ show i ++ "__" ++ nls

buildParseMode :: Q (HSE.ParseMode, Bool)
buildParseMode = do
    ghcExts <- extsEnabled
    let hasNumUnderscores = NumericUnderscores `elem` ghcExts
        mapped =
            [ e
            | ext <- ghcExts
            , let e = HSEExt.classifyExtension (show ext)
            , not (isUnknownExt e)
            ]
        mode =
            HSE.defaultParseMode
                { HSE.extensions = mapped
                , HSE.fixities = Nothing
                }
    pure (mode, hasNumUnderscores)
  where
    isUnknownExt (HSEExt.UnknownExtension _) = True
    isUnknownExt _ = False

-- | Strip underscores inside numeric literals for haskell-src-exts.
stripNumericUnderscores :: String -> String
stripNumericUnderscores = go Nothing
  where
    go _ [] = []
    go _ ('"' : rest) =
        let (lit, rest') = copyStr "\"" rest
         in lit ++ go (Just '"') rest'
    go prev ('\'' : '\\' : c : '\'' : rest)
        | not (isIdentStart prev) =
            '\'' : '\\' : c : '\'' : go (Just '\'') rest
    go prev ('\'' : c : '\'' : rest)
        | not (isIdentStart prev) && c /= '\'' =
            '\'' : c : '\'' : go (Just '\'') rest
    go prev (c : rest)
        | isDigit c && not (isIdentStart prev) =
            let (num, rest') = takeNum [c] rest
             in num ++ go (Just '0') rest'
        | otherwise = c : go (Just c) rest

    isIdentStart (Just c) = isAlphaNum c || c == '_' || c == '\''
    isIdentStart Nothing = False

    copyStr acc [] = (reverse acc, [])
    copyStr acc ('\\' : c : rest) = copyStr (c : '\\' : acc) rest
    copyStr acc ('"' : rest) = (reverse ('"' : acc), rest)
    copyStr acc (c : rest) = copyStr (c : acc) rest

    takeNum acc ('_' : c : rest)
        | isHexDigit c || c == '_' = takeNum acc (c : rest)
    takeNum acc (c : rest)
        | isHexDigit c || c `elem` ("xXoObBeE." :: String) =
            takeNum (c : acc) rest
    takeNum acc rest = (reverse acc, rest)

buildPartsExp :: FilePath -> [Segment] -> Q Exp
buildPartsExp file segs = do
    (mode, hasNumUnderscores) <- buildParseMode
    listE (map (render mode hasNumUnderscores) segs)
  where
    render _ _ (LitSeg _ s) =
        [|[SqlLit (T.pack $(stringE s))]|]
    render mode hasNumUnderscores (SpliceSeg pos rawExpr)
        | all isSpace rawExpr =
            fail $
                file
                    ++ " ("
                    ++ fmtPos pos
                    ++ "): empty #{} interpolation in SQL quasiquote"
        | otherwise =
            let exprSrc =
                    if hasNumUnderscores
                        then stripNumericUnderscores rawExpr
                        else rawExpr
             in case HSE.parseExpWithMode mode exprSrc of
                    HSE.ParseFailed _ err ->
                        fail $
                            file
                                ++ " ("
                                ++ fmtPos pos
                                ++ "): failed to parse Haskell expression in #{"
                                ++ rawExpr
                                ++ "}: "
                                ++ err
                    HSE.ParseOk hseExp ->
                        appE [|toSqlSplice|] (pure (MetaTranslate.toExp hseExp))
