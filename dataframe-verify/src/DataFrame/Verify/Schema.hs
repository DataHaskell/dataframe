{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskellQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | @[schema| ... |]@ quasiquoter, runtime validation, and checkpoints.
module DataFrame.Verify.Schema (
    -- * Quasiquoter
    schema,

    -- * Runtime boundary validation
    Rule,
    HasRefinements (..),
    VerifyError (..),
    Violation (..),
    freeze,
    freezeOrThrow,
    freezeWith,
    freezeWithConstraints,
    validate,
    validateWith,
    validateWithConstraints,
    checkConstraints,
    enforce,
    enforceOrThrow,
    enforceChecked,
    verify,
    forget,
    assumeVerified,
    renderVerifyError,

    -- * Exposed for testing
    parseSchemaBlock,
    compilePredToTH,
    compileTableClauseToTH,
) where

import Control.Exception (throw, throwIO)
import Data.Char (isAlpha, isAlphaNum, isDigit, isSpace, toLower)
import Data.Kind (Type)
import Data.List (dropWhileEnd)
import Data.Ratio ((%))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import GHC.TypeLits (Symbol)
import qualified Language.Haskell.TH as TH
import Language.Haskell.TH.Quote (QuasiQuoter (..))
import Type.Reflection (typeRep)

import qualified DataFrame.Internal.Column as C
import DataFrame.Internal.Column.Bitmap (bitmapTestBit)
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Typed.Expr as TE
import qualified DataFrame.Typed.Expr.Extra as TEX
import DataFrame.Typed.Freeze (freezeWithError, thaw)
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TExpr (..), TypedDataFrame)
import DataFrame.Verify.Constraint (
    Constraint (..),
    DateStep (..),
    TableLit (..),
    UniqueNullPolicy (..),
    VerifyError (..),
    Violation (..),
    evalConstraints,
    evalExprRule,
    renderVerifyError,
 )
import qualified DataFrame.Verify.Expr as VE

-- * Runtime boundary validation

-- | A named invariant over schema @cols@: @(originColumnOrWhere, expr)@.
type Rule cols = (T.Text, TExpr cols Bool)

class (KnownSchema cols) => HasRefinements (cols :: [(Symbol, Type)]) where
    refinementRules :: [Rule cols]
    refinementRules = []

    tableConstraints :: [Constraint cols]
    tableConstraints = []

-- | Validate an untyped dataframe against @cols@ rules and constraints.
freeze ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freeze = freezeWithConstraints @cols (refinementRules @cols) (tableConstraints @cols)

-- | Like 'freeze', throwing 'VerifyError' on failure.
freezeOrThrow ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    IO (TypedDataFrame cols)
freezeOrThrow = either throwIO pure . freeze @cols

-- | Validate using an explicit list of 'Rule's.
freezeWith ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freezeWith rules = freezeWithConstraints @cols rules []

-- | Validate using explicit row 'Rule's and DataFrame-level 'Constraint's.
freezeWithConstraints ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    [Constraint cols] ->
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freezeWithConstraints rules cs raw = do
    typed <- either (Left . SchemaMismatch) Right (freezeWithError @cols raw)
    validateWithConstraints rules cs typed

-- | Re-validate a typed dataframe against @cols@ rules and constraints.
validate ::
    forall cols.
    (HasRefinements cols) =>
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validate = validateWithConstraints (refinementRules @cols) (tableConstraints @cols)

-- | Validate a typed dataframe using explicit row 'Rule's.
validateWith ::
    [Rule cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validateWith rules = validateWithConstraints rules []

-- | Validate a typed dataframe against rules, constraints, and finiteness.
validateWithConstraints ::
    [Rule cols] ->
    [Constraint cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validateWithConstraints rules cs typed =
    let df = thaw typed
        finiteViols :: [Violation]
        finiteViols = concatMap checkFinite (D.columnNames df)
        checkFinite name = case D.getColumn name df of
            Just (C.UnboxedColumn mBm (vec :: VU.Vector c))
                | Just Refl <- testEquality (typeRep @c) (typeRep @Double) ->
                    mkFiniteViol name (badNonFinite mBm vec)
                | Just Refl <- testEquality (typeRep @c) (typeRep @Float) ->
                    mkFiniteViol name (badNonFinite mBm vec)
            _ -> []
        badNonFinite mBm =
            VU.imapMaybe
                ( \i x ->
                    let isValid = maybe True (`bitmapTestBit` i) mBm
                     in if isValid && (isNaN x || isInfinite x) then Just i else Nothing
                )
        mkFiniteViol name bad =
            [ Violation
                { violOrigin = name
                , violRule = name <> " is finite (not NaN/Inf)"
                , violCount = VU.length bad
                , violRows = VU.toList (VU.take 5 bad)
                }
            | not (VU.null bad)
            ]
        ruleViols = concatMap (uncurry (evalExprRule df)) rules
        tableViols = evalConstraints df cs
     in case finiteViols ++ ruleViols ++ tableViols of
            [] -> Right typed
            vs -> Left (RefinementViolations vs)

-- | Validate a list of 'Constraint's on a typed dataframe at runtime.
checkConstraints ::
    [Constraint cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
checkConstraints cs typed =
    case evalConstraints (thaw typed) cs of
        [] -> Right typed
        vs -> Left (RefinementViolations vs)

-- | Runtime checkpoint: validates @cs@ and adds them as Z3 axioms.
enforce ::
    [Constraint cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
enforce = checkConstraints
{-# NOINLINE enforce #-}

-- | Like 'enforce', throwing 'VerifyError' on failure.
enforceOrThrow ::
    [Constraint cols] ->
    TypedDataFrame cols ->
    IO (TypedDataFrame cols)
enforceOrThrow cs = either throwIO pure . enforce cs
{-# NOINLINE enforceOrThrow #-}

-- | Fail-fast checkpoint: throws 'VerifyError' and adds @cs@ to Z3.
enforceChecked ::
    [Constraint cols] ->
    TypedDataFrame cols ->
    TypedDataFrame cols
enforceChecked cs df = either throw id (enforce cs df)
{-# NOINLINE enforceChecked #-}

-- | Compile-time assertion checkpoint discharged by the verify plugin.
verify :: [Constraint cols] -> TypedDataFrame cols -> TypedDataFrame cols
verify _ df = df
{-# NOINLINE verify #-}

-- | Identity at runtime; tells the plugin to drop accumulated path conditions.
forget :: TypedDataFrame cols -> TypedDataFrame cols
forget = id
{-# NOINLINE forget #-}

-- | Escape hatch: identity at runtime; tells the plugin to trust @cols@.
assumeVerified :: TypedDataFrame cols -> TypedDataFrame cols
assumeVerified = id
{-# NOINLINE assumeVerified #-}

-- * [schema| ... |] QuasiQuoter

schema :: QuasiQuoter
schema =
    QuasiQuoter
        { quoteExp = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quotePat = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quoteType = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quoteDec = quoteSchemaDec
        }

quoteSchemaDec :: String -> TH.Q [TH.Dec]
quoteSchemaDec raw = case parseSchemaBlock raw of
    Left err -> fail ("Invalid [schema| ... |] block: " ++ err)
    Right (sName, cols, whereStrs, tableStrs) -> do
        let name = TH.mkName sName
            rulesName = TH.mkName (lowerFirst sName ++ "Rules")
            constraintsName = TH.mkName (lowerFirst sName ++ "Constraints")
        colPairs <- mapM (\(cName, tyStr, _) -> (,) cName <$> parseTHType tyStr) cols
        let schemaListTy = foldr consCol TH.PromotedNilT colPairs
            typeDec = TH.TySynD name [] schemaListTy
            rawRules =
                [(cName, pStr) | (cName, _, Just pStr) <- cols]
                    ++ [("where", wStr) | wStr <- whereStrs]
        ruleExps <- mapM compileRule rawRules
        tableExps <- mapM compileTable tableStrs
        let rulesListExp = TH.ListE ruleExps
            rulesSig =
                TH.SigD rulesName (TH.AppT TH.ListT (TH.AppT (TH.ConT ''Rule) (TH.ConT name)))
            rulesVal = TH.ValD (TH.VarP rulesName) (TH.NormalB rulesListExp) []
            rulesInl = TH.PragmaD (TH.InlineP rulesName TH.Inlinable TH.FunLike TH.AllPhases)
            constraintsListExp = TH.ListE tableExps
            constraintsSig =
                TH.SigD
                    constraintsName
                    (TH.AppT TH.ListT (TH.AppT (TH.ConT ''Constraint) (TH.ConT name)))
            constraintsVal =
                TH.ValD (TH.VarP constraintsName) (TH.NormalB constraintsListExp) []
            constraintsInl =
                TH.PragmaD (TH.InlineP constraintsName TH.Inlinable TH.FunLike TH.AllPhases)
            instDec =
                TH.InstanceD
                    Nothing
                    []
                    (TH.AppT (TH.ConT ''HasRefinements) (TH.ConT name))
                    [ TH.ValD (TH.VarP 'refinementRules) (TH.NormalB (TH.VarE rulesName)) []
                    , TH.ValD (TH.VarP 'tableConstraints) (TH.NormalB (TH.VarE constraintsName)) []
                    ]
        pure
            [ typeDec
            , rulesSig
            , rulesVal
            , rulesInl
            , constraintsSig
            , constraintsVal
            , constraintsInl
            , instDec
            ]
  where
    consCol (cName, ty) rest =
        let pairTy =
                TH.AppT
                    (TH.AppT (TH.PromotedTupleT 2) (TH.LitT (TH.StrTyLit cName)))
                    ty
         in TH.AppT (TH.AppT TH.PromotedConsT pairTy) rest

    compileRule (origin, pStr) = case compilePredToTH pStr of
        Left err -> fail ("Invalid predicate '" ++ pStr ++ "': " ++ err)
        Right pExp ->
            pure $
                TH.TupE
                    [ Just (TH.AppE (TH.VarE 'T.pack) (TH.LitE (TH.StringL origin)))
                    , Just pExp
                    ]

    compileTable tStr = case compileTableClauseToTH tStr of
        Left err -> fail ("Invalid table constraint '" ++ tStr ++ "': " ++ err)
        Right cExp -> pure cExp

    lowerFirst [] = "schema"
    lowerFirst (c : cs) = toLower c : cs

-- | Parse an open Haskell type expression (e.g. @Double@, @Maybe Int@, @Day@).
parseTHType :: String -> TH.Q TH.Type
parseTHType s = case words s of
    [] -> fail "empty column type"
    [t] -> resolveTypeCon t
    (t : args) -> do
        hd <- resolveTypeCon t
        argTys <- mapM (resolveTypeCon . stripParens) args
        pure (foldl TH.AppT hd argTys)
  where
    stripParens = dropWhileEnd (== ')') . dropWhile (== '(')
    resolveTypeCon "Text" = pure (TH.ConT ''T.Text)
    resolveTypeCon name = pure (TH.ConT (TH.mkName name))

-- * Schema block & predicate-to-TH-TExpr parser

parseSchemaBlock ::
    String ->
    Either String (String, [(String, String, Maybe String)], [String], [String])
parseSchemaBlock input = do
    let ls = filter (not . null) (map stripComment (lines input))
    case ls of
        [] -> Left "empty schema block"
        (hdr : rest) -> do
            name <- case words hdr of
                [n, "where"] -> Right n
                [n] -> Right n
                _ -> Left ("expected '<SchemaName> where', got: " ++ hdr)
            (cols, wheres, tables) <- goCols [] rest
            if null cols
                then Left "schema must declare at least one column"
                else Right (name, cols, wheres, tables)
  where
    stripComment = trim . takeWhileNotComment
    takeWhileNotComment [] = []
    takeWhileNotComment ('-' : '-' : _) = []
    takeWhileNotComment (c : cs) = c : takeWhileNotComment cs

    goCols acc [] = Right (reverse acc, [], [])
    goCols acc (l : ls)
        | l == "where" = goWheres (reverse acc) [] ls
        | l == "table" = Right (reverse acc, [], ls)
        | otherwise = do
            c <- parseColLine l
            goCols (c : acc) ls

    goWheres cols acc [] = Right (cols, reverse acc, [])
    goWheres cols acc (l : ls)
        | l == "table" = Right (cols, reverse acc, ls)
        | otherwise = goWheres cols (l : acc) ls

    parseColLine l = case break (== ':') l of
        (lhs, ':' : rhs) ->
            let cName = trim lhs
                ws = words (trim rhs)
                (tyWords, rest) = break (== "where") ws
             in case (tyWords, rest) of
                    ([], _) -> Left ("missing type for column '" ++ cName ++ "'")
                    (_, []) -> Right (cName, unwords tyWords, Nothing)
                    (_, "where" : pWords) -> Right (cName, unwords tyWords, Just (unwords pWords))
                    _ -> Left ("unexpected syntax in column line: " ++ l)
        _ -> Left ("expected 'col : Type [where pred]', got: " ++ l)

trim :: String -> String
trim = dropWhileEnd isSpace . dropWhile isSpace

data Tok
    = TIdent String
    | TIntLit Integer
    | TRealLit Rational
    | TStrLit String
    | TOp String
    | TLParen
    | TRParen
    | TLBrack
    | TRBrack
    | TComma
    deriving (Eq, Show)

tokenize :: String -> Either String [Tok]
tokenize [] = Right []
tokenize (c : cs)
    | isSpace c = tokenize cs
    | c == '(' = (TLParen :) <$> tokenize cs
    | c == ')' = (TRParen :) <$> tokenize cs
    | c == '[' = (TLBrack :) <$> tokenize cs
    | c == ']' = (TRBrack :) <$> tokenize cs
    | c == ',' = (TComma :) <$> tokenize cs
    | c == '"' = lexString cs
    | isDigit c = lexNum (c : cs)
    | isAlpha c || c == '_' =
        let (ident, rest) = span (\x -> isAlphaNum x || x == '_') (c : cs)
         in (TIdent ident :) <$> tokenize rest
    | otherwise = lexOp (c : cs)

lexString :: String -> Either String [Tok]
lexString = go []
  where
    go _ [] = Left "unterminated string literal"
    go acc ('\\' : 'n' : rest) = go ('\n' : acc) rest
    go acc ('\\' : 't' : rest) = go ('\t' : acc) rest
    go acc ('\\' : 'r' : rest) = go ('\r' : acc) rest
    go acc ('\\' : '"' : rest) = go ('"' : acc) rest
    go acc ('\\' : '\\' : rest) = go ('\\' : acc) rest
    go acc ('\\' : c : rest) = go (c : '\\' : acc) rest
    go acc ('"' : rest) = (TStrLit (reverse acc) :) <$> tokenize rest
    go acc (c : rest) = go (c : acc) rest

lexNum :: String -> Either String [Tok]
lexNum s =
    let (intPart, rest) = span isDigit s
     in case rest of
            ('.' : d : rest')
                | isDigit d ->
                    let (fracPart, rest'') = span isDigit (d : rest')
                        num = read (intPart ++ fracPart) :: Integer
                        den = 10 ^ length fracPart :: Integer
                     in (TRealLit (num % den) :) <$> tokenize rest''
            _ -> (TIntLit (read intPart) :) <$> tokenize rest

lexOp :: String -> Either String [Tok]
lexOp ('=' : '=' : '>' : rest) = (TOp "==>" :) <$> tokenize rest
lexOp ('=' : '=' : rest) = (TOp "==" :) <$> tokenize rest
lexOp ('=' : '~' : rest) = (TOp "=~" :) <$> tokenize rest
lexOp ('!' : '~' : rest) = (TOp "!~" :) <$> tokenize rest
lexOp ('/' : '=' : rest) = (TOp "/=" :) <$> tokenize rest
lexOp ('<' : '=' : rest) = (TOp "<=" :) <$> tokenize rest
lexOp ('>' : '=' : rest) = (TOp ">=" :) <$> tokenize rest
lexOp ('&' : '&' : rest) = (TOp "&&" :) <$> tokenize rest
lexOp ('|' : '|' : rest) = (TOp "||" :) <$> tokenize rest
lexOp (c : rest)
    | c `elem` ("<>+-*/" :: String) = (TOp [c] :) <$> tokenize rest
    | otherwise = Left ("unexpected character: " ++ [c])
lexOp [] = Right []

-- | Compile a @table@ section clause into a TH @Constraint cols@ expression.
compileTableClauseToTH :: String -> Either String TH.Exp
compileTableClauseToTH s = do
    toks <- tokenize s
    (e, rest) <- pTableClause toks
    case rest of
        [] -> Right e
        _ ->
            Left
                ("unexpected trailing tokens in table constraint: " ++ unwords (map show rest))

pTableClause :: [Tok] -> Either String (TH.Exp, [Tok])
pTableClause (TIdent "unique" : rest) = parseUniqueClause 'UniqueStrict rest
pTableClause (TIdent "uniqueNotNull" : rest) = parseUniqueClause 'UniqueIgnoreAllNulls rest
pTableClause (TIdent "uniqueIgnoreAnyNull" : rest) = parseUniqueClause 'UniqueIgnoreAnyNull rest
pTableClause (TIdent "increasing" : rest) = parseOrderClause True False rest
pTableClause (TIdent "strictlyIncreasing" : rest) = parseOrderClause True True rest
pTableClause (TIdent "decreasing" : rest) = parseOrderClause False False rest
pTableClause (TIdent "strictlyDecreasing" : rest) = parseOrderClause False True rest
pTableClause (TIdent "covers" : TIdent colName : rest) = do
    (lits, rest') <- parseTableLitList rest
    Right
        ( TH.AppE
            (TH.AppE (TH.ConE 'Covers) (packStrE colName))
            (TH.ListE lits)
        , rest'
        )
pTableClause (TIdent "noDateGaps" : TIntLit n : TIdent unit : TIdent colName : rest) = do
    stepCon <- case unit of
        "day" -> Right 'EveryDays
        "days" -> Right 'EveryDays
        "week" -> Right 'EveryWeeks
        "weeks" -> Right 'EveryWeeks
        "month" -> Right 'EveryMonths
        "months" -> Right 'EveryMonths
        "year" -> Right 'EveryYears
        "years" -> Right 'EveryYears
        _ -> Left ("expected days|weeks|months|years, got: " ++ unit)
    let stepExp = TH.AppE (TH.ConE stepCon) (TH.LitE (TH.IntegerL n))
    Right (TH.AppE (TH.AppE (TH.ConE 'NoDateGaps) (packStrE colName)) stepExp, rest)
pTableClause (TIdent "rollingZScore" : TIntLit win : sigTok : TIdent colName : rest) = do
    sigExp <- case sigTok of
        TRealLit r -> Right (TH.LitE (TH.RationalL r))
        TIntLit n -> Right (TH.LitE (TH.RationalL (fromIntegral n)))
        _ -> Left "expected numeric sigma threshold in rollingZScore"
    Right
        ( TH.AppE
            ( TH.AppE
                (TH.AppE (TH.ConE 'RollingZScore) (packStrE colName))
                (TH.LitE (TH.IntegerL win))
            )
            sigExp
        , rest
        )
pTableClause (TIdent "whereRows" : TLParen : rest) = do
    (predExp, rest1) <- pImp rest
    case rest1 of
        (TRParen : TLParen : rest2) -> do
            (innerExp, rest3) <- pTableClause rest2
            case rest3 of
                (TRParen : rest4) ->
                    Right
                        ( TH.AppE
                            (TH.AppE (TH.AppE (TH.ConE 'Where) (packStrE "whereRows")) predExp)
                            innerExp
                        , rest4
                        )
                _ -> Left "expected closing ')' after whereRows inner constraint"
        _ -> Left "expected 'whereRows (cond) (constraint)'"
pTableClause (TIdent "perGroup" : rest) = do
    (keys, rest1) <- parseIdentList rest
    case rest1 of
        (TLParen : rest2) -> do
            (innerExp, rest3) <- pTableClause rest2
            case rest3 of
                (TRParen : rest4) ->
                    Right
                        ( TH.AppE (TH.AppE (TH.ConE 'PerGroup) (TH.ListE (map packStrE keys))) innerExp
                        , rest4
                        )
                _ -> Left "expected closing ')' after perGroup inner constraint"
        _ -> Left "expected 'perGroup [k1, ...] (constraint)'"
pTableClause toks = do
    (predExp, rest) <- pImp toks
    Right (TH.AppE (TH.AppE (TH.ConE 'Check) (packStrE "table")) predExp, rest)

parseUniqueClause :: TH.Name -> [Tok] -> Either String (TH.Exp, [Tok])
parseUniqueClause polCon toks = do
    (cols, rest) <- parseIdentList toks
    if null cols
        then Left "unique requires at least one column"
        else
            Right
                ( TH.AppE
                    (TH.AppE (TH.ConE 'Unique) (TH.ConE polCon))
                    (TH.ListE (map packStrE cols))
                , rest
                )

parseOrderClause :: Bool -> Bool -> [Tok] -> Either String (TH.Exp, [Tok])
parseOrderClause isAsc isStrict (TLBrack : TIdent colName : TRBrack : rest) =
    Right (mkOrderExp colName isAsc isStrict, rest)
parseOrderClause isAsc isStrict (TIdent colName : rest) =
    Right (mkOrderExp colName isAsc isStrict, rest)
parseOrderClause _ _ _ = Left "expected column name after increasing/decreasing"

mkOrderExp :: String -> Bool -> Bool -> TH.Exp
mkOrderExp colName isAsc isStrict =
    TH.AppE
        (TH.AppE (TH.AppE (TH.ConE 'OrderedBy) (packStrE colName)) (boolCon isAsc))
        (boolCon isStrict)
  where
    boolCon True = TH.ConE 'True
    boolCon False = TH.ConE 'False

parseIdentList :: [Tok] -> Either String ([String], [Tok])
parseIdentList (TLBrack : TRBrack : rest) = Right ([], rest)
parseIdentList (TLBrack : TIdent x : rest) = go [x] rest
  where
    go acc (TComma : TIdent y : rs) = go (y : acc) rs
    go acc (TRBrack : rs) = Right (reverse acc, rs)
    go _ _ = Left "expected ',' or ']' in column list"
parseIdentList _ = Left "expected '[col1, col2, ...]'"

parseTableLitList :: [Tok] -> Either String ([TH.Exp], [Tok])
parseTableLitList (TLBrack : TRBrack : rest) = Right ([], rest)
parseTableLitList (TLBrack : rest) = do
    (x, r1) <- parseTableLit rest
    go [x] r1
  where
    go acc (TComma : rs) = do
        (y, r2) <- parseTableLit rs
        go (y : acc) r2
    go acc (TRBrack : rs) = Right (reverse acc, rs)
    go _ _ = Left "expected ',' or ']' in literal list"
parseTableLitList _ = Left "expected '[v1, v2, ...]'"

parseTableLit :: [Tok] -> Either String (TH.Exp, [Tok])
parseTableLit (TOp "-" : TIntLit n : rest) =
    Right (TH.AppE (TH.ConE 'TLInt) (TH.LitE (TH.IntegerL (negate n))), rest)
parseTableLit (TIntLit n : rest) =
    Right (TH.AppE (TH.ConE 'TLInt) (TH.LitE (TH.IntegerL n)), rest)
parseTableLit (TOp "-" : TRealLit r : rest) =
    Right (TH.AppE (TH.ConE 'TLDouble) (TH.LitE (TH.RationalL (negate r))), rest)
parseTableLit (TRealLit r : rest) =
    Right (TH.AppE (TH.ConE 'TLDouble) (TH.LitE (TH.RationalL r)), rest)
parseTableLit (TStrLit s : rest) =
    Right (TH.AppE (TH.ConE 'TLText) (packStrE s), rest)
parseTableLit (TIdent "True" : rest) =
    Right (TH.AppE (TH.ConE 'TLBool) (TH.ConE 'True), rest)
parseTableLit (TIdent "False" : rest) =
    Right (TH.AppE (TH.ConE 'TLBool) (TH.ConE 'False), rest)
parseTableLit toks = Left ("expected literal in covers list, got: " ++ show (take 2 toks))

-- | Compile a predicate string directly into a TH @TExpr cols Bool@ expression.
compilePredToTH :: String -> Either String TH.Exp
compilePredToTH s = do
    toks <- tokenize s
    (e, rest) <- pImp toks
    case rest of
        [] -> Right e
        _ -> Left ("unexpected trailing tokens: " ++ unwords (map show rest))

pImp :: [Tok] -> Either String (TH.Exp, [Tok])
pImp toks = do
    (lhs, rest) <- pOr toks
    case rest of
        (TOp "==>" : rest') -> do
            (rhs, rest'') <- pImp rest'
            Right (app2 '(TE..||.) (TH.AppE (TH.VarE 'TE.not) lhs) rhs, rest'')
        _ -> Right (lhs, rest)

pOr :: [Tok] -> Either String (TH.Exp, [Tok])
pOr toks = do
    (lhs, rest) <- pAnd toks
    case rest of
        (TOp "||" : rest') -> do
            (rhs, rest'') <- pOr rest'
            Right (app2 '(TE..||.) lhs rhs, rest'')
        _ -> Right (lhs, rest)

pAnd :: [Tok] -> Either String (TH.Exp, [Tok])
pAnd toks = do
    (lhs, rest) <- pNot toks
    case rest of
        (TOp "&&" : rest') -> do
            (rhs, rest'') <- pAnd rest'
            Right (app2 '(TE..&&.) lhs rhs, rest'')
        _ -> Right (lhs, rest)

pNot :: [Tok] -> Either String (TH.Exp, [Tok])
pNot (TIdent "not" : rest) = do
    (p, rest') <- pNot rest
    Right (TH.AppE (TH.VarE 'TE.not) p, rest')
pNot (TIdent "True" : rest) = Right (TH.AppE (TH.VarE 'TE.lit) (TH.ConE 'True), rest)
pNot (TIdent "False" : rest) = Right (TH.AppE (TH.VarE 'TE.lit) (TH.ConE 'False), rest)
pNot (TLParen : rest) =
    case pImp rest of
        Right (p, TRParen : rest')
            | not (startsWithArithOrCmp rest') -> Right (p, rest')
        _ -> pCmp (TLParen : rest)
pNot toks = pCmp toks

startsWithArithOrCmp :: [Tok] -> Bool
startsWithArithOrCmp (TOp op : _) =
    op `elem` ["+", "-", "*", "/", "==", "/=", "<", "<=", ">", ">=", "=~", "!~"]
startsWithArithOrCmp (TIdent kw : _) =
    kw `elem` ["in", "notIn", "like", "notLike", "between"]
startsWithArithOrCmp _ = False

pCmp :: [Tok] -> Either String (TH.Exp, [Tok])
pCmp toks = do
    (lhs, rest) <- pAdd toks
    case rest of
        (TOp op : rest') | Just cmpName <- toCmp op -> do
            (rhs, rest'') <- pAdd rest'
            Right (app2 cmpName lhs rhs, rest'')
        (TOp "=~" : TStrLit pat : rest') ->
            Right (app2 '(VE.=~) lhs (packStrE pat), rest')
        (TOp "!~" : TStrLit pat : rest') ->
            Right (app2 '(VE.!~) lhs (packStrE pat), rest')
        (TIdent "like" : TStrLit pat : rest') ->
            Right (app2 'VE.like lhs (packStrE pat), rest')
        (TIdent "notLike" : TStrLit pat : rest') ->
            Right (app2 'VE.notLike lhs (packStrE pat), rest')
        (TIdent "in" : rest') -> do
            (elems, rest'') <- parseExprList rest'
            Right (app2 'VE.inSet lhs (TH.ListE elems), rest'')
        (TIdent "notIn" : rest') -> do
            (elems, rest'') <- parseExprList rest'
            Right (app2 'VE.notInSet lhs (TH.ListE elems), rest'')
        (TIdent "between" : TLParen : rest') -> do
            (lo, r1) <- pAdd rest'
            case r1 of
                (TComma : r2) -> do
                    (hi, r3) <- pAdd r2
                    case r3 of
                        (TRParen : r4) ->
                            Right (app2 'VE.between lhs (TH.TupE [Just lo, Just hi]), r4)
                        _ -> Left "expected ')' in between (lo, hi)"
                _ -> Left "expected ',' in between (lo, hi)"
        _ -> Right (lhs, rest)
  where
    toCmp "==" = Just '(TE..==.)
    toCmp "/=" = Just '(TE../=.)
    toCmp "<" = Just '(TE..<.)
    toCmp "<=" = Just '(TE..<=.)
    toCmp ">" = Just '(TE..>.)
    toCmp ">=" = Just '(TE..>=.)
    toCmp _ = Nothing

parseExprList :: [Tok] -> Either String ([TH.Exp], [Tok])
parseExprList (TLBrack : TRBrack : rest) = Right ([], rest)
parseExprList (TLBrack : rest) = do
    (x, r1) <- parseScalarLit rest
    go [x] r1
  where
    go acc (TComma : rs) = do
        (y, r2) <- parseScalarLit rs
        go (y : acc) r2
    go acc (TRBrack : rs) = Right (reverse acc, rs)
    go _ _ = Left "expected ',' or ']' in set literal"
parseExprList _ = Left "expected '[v1, v2, ...]'"

parseScalarLit :: [Tok] -> Either String (TH.Exp, [Tok])
parseScalarLit (TOp "-" : TIntLit n : rest) = Right (TH.LitE (TH.IntegerL (negate n)), rest)
parseScalarLit (TIntLit n : rest) = Right (TH.LitE (TH.IntegerL n), rest)
parseScalarLit (TOp "-" : TRealLit r : rest) = Right (TH.LitE (TH.RationalL (negate r)), rest)
parseScalarLit (TRealLit r : rest) = Right (TH.LitE (TH.RationalL r), rest)
parseScalarLit (TStrLit s : rest) = Right (packStrE s, rest)
parseScalarLit (TIdent "True" : rest) = Right (TH.ConE 'True, rest)
parseScalarLit (TIdent "False" : rest) = Right (TH.ConE 'False, rest)
parseScalarLit toks = Left ("expected scalar literal in list, got: " ++ show (take 2 toks))

pAdd :: [Tok] -> Either String (TH.Exp, [Tok])
pAdd toks = pMul toks >>= go
  where
    go (lhs, TOp "+" : rest) = do
        (rhs, rest') <- pMul rest
        go (app2 '(+) lhs rhs, rest')
    go (lhs, TOp "-" : rest) = do
        (rhs, rest') <- pMul rest
        go (app2 '(-) lhs rhs, rest')
    go x = Right x

pMul :: [Tok] -> Either String (TH.Exp, [Tok])
pMul toks = pUnary toks >>= go
  where
    go (lhs, TOp "*" : rest) = do
        (rhs, rest') <- pUnary rest
        go (app2 '(*) lhs rhs, rest')
    go (lhs, TOp "/" : rest) = do
        (rhs, rest') <- pUnary rest
        go (app2 '(/) lhs rhs, rest')
    go x = Right x

startsAtom :: [Tok] -> Bool
startsAtom (TLParen : _) = True
startsAtom (TIdent kw : _) = kw `notElem` ["in", "notIn", "like", "notLike", "between", "then", "else"]
startsAtom (TIntLit _ : _) = True
startsAtom (TRealLit _ : _) = True
startsAtom (TStrLit _ : _) = True
startsAtom _ = False

pUnary :: [Tok] -> Either String (TH.Exp, [Tok])
pUnary (TOp "-" : rest) = do
    (e, rest') <- pUnary rest
    Right (TH.AppE (TH.VarE 'negate) e, rest')
pUnary (TIdent "length" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.length) e, rest')
pUnary (TIdent "abs" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'abs) e, rest')
pUnary (TIdent "toDouble" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.toDouble) e, rest')
pUnary (TIdent "relu" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.relu) e, rest')
pUnary (TIdent "isNull" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.isNull) e, rest')
pUnary (TIdent "isNotNull" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.isNotNull) e, rest')
pUnary (TIdent "isJust" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.isJust) e, rest')
pUnary (TIdent "isNothing" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.isNothing) e, rest')
pUnary (TIdent "isLower" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'VE.isLower) e, rest')
pUnary (TIdent "isUpper" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'VE.isUpper) e, rest')
pUnary (TIdent "isAlphaText" : rest) | startsAtom rest = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'VE.isAlphaText) e, rest')
pUnary (TIdent "startsWith" : TStrLit p : rest) = do
    (e, rest') <- pAtom rest
    Right (app2 'VE.startsWith (packStrE p) e, rest')
pUnary (TIdent "endsWith" : TStrLit p : rest) = do
    (e, rest') <- pAtom rest
    Right (app2 'VE.endsWith (packStrE p) e, rest')
pUnary (TIdent "contains" : TStrLit p : rest) = do
    (e, rest') <- pAtom rest
    Right (app2 'TEX.contains (packStrE p) e, rest')
pUnary (TIdent "fromMaybe" : rest) | startsAtom rest = do
    (defE, r1) <- parseScalarLit rest
    (e, r2) <- pAtom r1
    Right (app2 'TEX.fromMaybe defE e, r2)
pUnary (TIdent "div" : rest) | startsAtom rest = do
    (a, r1) <- pAtom rest
    (b, r2) <- pAtom r1
    Right (app2 'TEX.div a b, r2)
pUnary (TIdent "mod" : rest) | startsAtom rest = do
    (a, r1) <- pAtom rest
    (b, r2) <- pAtom r1
    Right (app2 'TEX.mod a b, r2)
pUnary (TIdent "between" : rest) | startsAtom rest = do
    (lo, r1) <- pAtom rest
    (hi, r2) <- pAtom r1
    (x, r3) <- pAtom r2
    Right (app2 'VE.between x (TH.TupE [Just lo, Just hi]), r3)
pUnary (TIdent "allDistinct" : rest) = do
    (cols, r1) <- parseIdentList rest
    let colExps = [TH.AppTypeE (TH.VarE 'TE.col) (TH.LitT (TH.StrTyLit c)) | c <- cols]
    Right (TH.AppE (TH.VarE 'VE.allDistinct) (TH.ListE colExps), r1)
-- Whole-table & windowed aggregates (for `table` and `where`)
pUnary (TIdent "countAll" : rest) = Right (TH.VarE 'TE.countAll, rest)
pUnary (TIdent "count" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.count) e, r1)
pUnary (TIdent "countDistinct" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.countDistinct) e, r1)
pUnary (TIdent "sum" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.sum) e, r1)
pUnary (TIdent "mean" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.mean) e, r1)
pUnary (TIdent "median" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.median) e, r1)
pUnary (TIdent "minimum" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.minimum) e, r1)
pUnary (TIdent "maximum" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TE.maximum) e, r1)
pUnary (TIdent "stddev" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.stddev) e, r1)
pUnary (TIdent "variance" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.variance) e, r1)
pUnary (TIdent "mode" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.mode) e, r1)
pUnary (TIdent "zScore" : rest) | startsAtom rest = do
    (e, r1) <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.zScore) e, r1)
pUnary (TIdent "percentile" : TIntLit p : rest) = do
    (e, r1) <- pAtom rest
    Right (app2 'TEX.percentile (TH.LitE (TH.IntegerL p)) e, r1)
pUnary (TIdent "mostly" : rTok : rest) = do
    ratioExp <- case rTok of
        TRealLit r -> Right (TH.LitE (TH.RationalL r))
        TIntLit n -> Right (TH.LitE (TH.RationalL (fromIntegral n)))
        _ -> Left "expected numeric ratio after 'mostly'"
    (cond, r1) <- pNot rest
    Right (app2 'VE.mostly ratioExp cond, r1)
pUnary (TIdent "if" : rest) = do
    (c, rest1) <- pImp rest
    case rest1 of
        (TIdent "then" : rest2) -> do
            (t, rest3) <- pAdd rest2
            case rest3 of
                (TIdent "else" : rest4) -> do
                    (e, rest5) <- pAdd rest4
                    Right (TH.AppE (TH.AppE (TH.AppE (TH.VarE 'TE.ifThenElse) c) t) e, rest5)
                _ -> Left "expected 'else'"
        _ -> Left "expected 'then'"
pUnary toks = pAtom toks

pAtom :: [Tok] -> Either String (TH.Exp, [Tok])
pAtom (TIntLit n : rest) = Right (TH.LitE (TH.IntegerL n), rest)
pAtom (TRealLit r : rest) = Right (TH.LitE (TH.RationalL r), rest)
pAtom (TStrLit s : rest) =
    Right (TH.AppE (TH.VarE 'TE.lit) (packStrE s), rest)
pAtom (TIdent s : rest) =
    Right (TH.AppTypeE (TH.VarE 'TE.col) (TH.LitT (TH.StrTyLit s)), rest)
pAtom (TLParen : rest) = do
    (e, rest') <- pAdd rest
    case rest' of
        (TRParen : rest'') -> Right (e, rest'')
        _ -> Left "missing closing ')'"
pAtom toks = Left ("unexpected token: " ++ show (take 3 toks))

packStrE :: String -> TH.Exp
packStrE s = TH.AppE (TH.VarE 'T.pack) (TH.LitE (TH.StringL s))

app2 :: TH.Name -> TH.Exp -> TH.Exp -> TH.Exp
app2 op a = TH.AppE (TH.AppE (TH.VarE op) a)
