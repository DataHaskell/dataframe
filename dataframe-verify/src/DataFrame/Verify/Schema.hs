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

-- | @[schema| ... |]@ quasiquoter and vectorized runtime boundary validation.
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
    validate,
    validateWith,
    forget,
    assumeVerified,
    renderVerifyError,

    -- * Exposed for testing
    parseSchemaBlock,
    compilePredToTH,
) where

import Control.Exception (Exception, throwIO)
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
import DataFrame.Internal.Interpreter (interpret)
import qualified DataFrame.Typed.Core as TC
import qualified DataFrame.Typed.Expr as TE
import qualified DataFrame.Typed.Expr.Extra as TEX
import DataFrame.Typed.Freeze (freezeWithError, thaw)
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TExpr (..), TypedDataFrame)

-- Runtime boundary validation (reusing dataframe-core's interpret)

-- | A named invariant over schema @cols@: @(originColumnOrWhere, expr)@.
type Rule cols = (T.Text, TExpr cols Bool)

class (KnownSchema cols) => HasRefinements (cols :: [(Symbol, Type)]) where
    refinementRules :: [Rule cols]

data Violation = Violation
    { violOrigin :: T.Text
    , violRule :: T.Text
    , violCount :: Int
    , violRows :: [Int]
    }
    deriving (Eq, Show)

data VerifyError
    = SchemaMismatch T.Text
    | RefinementViolations [Violation]
    deriving (Eq, Show)

instance Exception VerifyError

-- | Validate an untyped dataframe against @cols@ and all its refinements.
freeze ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freeze = freezeWith @cols (refinementRules @cols)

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
freezeWith rules raw = do
    typed <- either (Left . SchemaMismatch) Right (freezeWithError @cols raw)
    validateWith rules typed

-- | Re-validate an already-typed dataframe against @cols@'s refinements.
validate ::
    forall cols.
    (HasRefinements cols) =>
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validate = validateWith (refinementRules @cols)

-- | Validate a typed dataframe using @dataframe-core@'s vectorized 'interpret'.
validateWith ::
    [Rule cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validateWith rules typed =
    let df = thaw typed
        -- Ensure Double columns are finite so the SMT Real model is sound.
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
        ruleViols = concatMap (checkRule df) rules
     in case finiteViols ++ ruleViols of
            [] -> Right typed
            vs -> Left (RefinementViolations vs)

checkRule :: D.DataFrame -> Rule cols -> [Violation]
checkRule df (origin, expr@(TExpr rawExpr)) =
    case interpret df rawExpr of
        Left err ->
            [Violation origin (T.pack (show err)) 0 []]
        Right (C.TColumn col) ->
            case C.toVector @Bool @VU.Vector col of
                Left err ->
                    [Violation origin (T.pack (show err)) 0 []]
                Right flags ->
                    let bad = VU.findIndices not flags
                     in [ Violation
                            { violOrigin = origin
                            , violRule = T.pack (TC.prettyPrint expr)
                            , violCount = VU.length bad
                            , violRows = VU.toList (VU.take 5 bad)
                            }
                        | not (VU.null bad)
                        ]

-- | Identity at runtime; tells the plugin to drop accumulated path conditions.
forget :: TypedDataFrame cols -> TypedDataFrame cols
forget = id
{-# NOINLINE forget #-}

-- | Escape hatch: identity at runtime; tells the plugin to trust @cols@.
assumeVerified :: TypedDataFrame cols -> TypedDataFrame cols
assumeVerified = id
{-# NOINLINE assumeVerified #-}

renderVerifyError :: VerifyError -> T.Text
renderVerifyError (SchemaMismatch msg) = "Schema mismatch: " <> msg
renderVerifyError (RefinementViolations vs) =
    T.unlines $
        ("Refinement check failed (" <> tshow (length vs) <> " rule(s)):")
            : map renderOne vs
  where
    renderOne v =
        "  "
            <> violOrigin v
            <> "  ["
            <> violRule v
            <> "]  "
            <> tshow (violCount v)
            <> " row(s), e.g. rows "
            <> tshow (violRows v)

tshow :: (Show a) => a -> T.Text
tshow = T.pack . show

-- [schema| ... |] QuasiQuoter (compiles directly to type + TExpr rules)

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
    Right (sName, cols, whereStrs) -> do
        let name = TH.mkName sName
            rulesName = TH.mkName (lowerFirst sName ++ "Rules")
        colPairs <- mapM (\(cName, tyStr, _) -> (,) cName <$> parseTHType tyStr) cols
        let schemaListTy = foldr consCol TH.PromotedNilT colPairs
            typeDec = TH.TySynD name [] schemaListTy
            rawRules =
                [(cName, pStr) | (cName, _, Just pStr) <- cols]
                    ++ [("where", wStr) | wStr <- whereStrs]
        ruleExps <- mapM compileRule rawRules
        let rulesListExp = TH.ListE ruleExps
            rulesSig =
                TH.SigD rulesName (TH.AppT TH.ListT (TH.AppT (TH.ConT ''Rule) (TH.ConT name)))
            rulesVal = TH.ValD (TH.VarP rulesName) (TH.NormalB rulesListExp) []
            rulesInl = TH.PragmaD (TH.InlineP rulesName TH.Inlinable TH.FunLike TH.AllPhases)
            instDec =
                TH.InstanceD
                    Nothing
                    []
                    (TH.AppT (TH.ConT ''HasRefinements) (TH.ConT name))
                    [TH.ValD (TH.VarP 'refinementRules) (TH.NormalB (TH.VarE rulesName)) []]
        pure [typeDec, rulesSig, rulesVal, rulesInl, instDec]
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

-- Schema block & predicate-to-TH-TExpr parser

parseSchemaBlock ::
    String -> Either String (String, [(String, String, Maybe String)], [String])
parseSchemaBlock input = do
    let ls = filter (not . null) (map stripComment (lines input))
    case ls of
        [] -> Left "empty schema block"
        (hdr : rest) -> do
            name <- case words hdr of
                [n, "where"] -> Right n
                [n] -> Right n
                _ -> Left ("expected '<SchemaName> where', got: " ++ hdr)
            (cols, wheres) <- goCols [] rest
            if null cols
                then Left "schema must declare at least one column"
                else Right (name, cols, wheres)
  where
    stripComment = trim . takeWhileNotComment
    takeWhileNotComment [] = []
    takeWhileNotComment ('-' : '-' : _) = []
    takeWhileNotComment (c : cs) = c : takeWhileNotComment cs

    goCols acc [] = Right (reverse acc, [])
    goCols acc (l : ls)
        | l == "where" = Right (reverse acc, ls)
        | otherwise = do
            c <- parseColLine l
            goCols (c : acc) ls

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
    deriving (Eq, Show)

tokenize :: String -> Either String [Tok]
tokenize [] = Right []
tokenize (c : cs)
    | isSpace c = tokenize cs
    | c == '(' = (TLParen :) <$> tokenize cs
    | c == ')' = (TRParen :) <$> tokenize cs
    | c == '"' =
        let (str, rest) = span (/= '"') cs
         in case rest of
                ('"' : rest') -> (TStrLit str :) <$> tokenize rest'
                _ -> Left "unterminated string literal"
    | isDigit c = lexNum (c : cs)
    | isAlpha c || c == '_' =
        let (ident, rest) = span (\x -> isAlphaNum x || x == '_') (c : cs)
         in (TIdent ident :) <$> tokenize rest
    | otherwise = lexOp (c : cs)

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
lexOp ('/' : '=' : rest) = (TOp "/=" :) <$> tokenize rest
lexOp ('<' : '=' : rest) = (TOp "<=" :) <$> tokenize rest
lexOp ('>' : '=' : rest) = (TOp ">=" :) <$> tokenize rest
lexOp ('&' : '&' : rest) = (TOp "&&" :) <$> tokenize rest
lexOp ('|' : '|' : rest) = (TOp "||" :) <$> tokenize rest
lexOp (c : rest)
    | c `elem` ("<>+-*/" :: String) = (TOp [c] :) <$> tokenize rest
    | otherwise = Left ("unexpected character: " ++ [c])
lexOp [] = Right []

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
startsWithArithOrCmp (TOp op : _) = op `elem` ["+", "-", "*", "/", "==", "/=", "<", "<=", ">", ">="]
startsWithArithOrCmp _ = False

pCmp :: [Tok] -> Either String (TH.Exp, [Tok])
pCmp toks = do
    (lhs, rest) <- pAdd toks
    case rest of
        (TOp op : rest') | Just cmpName <- toCmp op -> do
            (rhs, rest'') <- pAdd rest'
            Right (app2 cmpName lhs rhs, rest'')
        _ -> Right (lhs, rest)
  where
    toCmp "==" = Just '(TE..==.)
    toCmp "/=" = Just '(TE../=.)
    toCmp "<" = Just '(TE..<.)
    toCmp "<=" = Just '(TE..<=.)
    toCmp ">" = Just '(TE..>.)
    toCmp ">=" = Just '(TE..>=.)
    toCmp _ = Nothing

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

pUnary :: [Tok] -> Either String (TH.Exp, [Tok])
pUnary (TOp "-" : rest) = do
    (e, rest') <- pUnary rest
    Right (TH.AppE (TH.VarE 'negate) e, rest')
pUnary (TIdent "length" : rest) = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'TEX.length) e, rest')
pUnary (TIdent "abs" : rest) = do
    (e, rest') <- pAtom rest
    Right (TH.AppE (TH.VarE 'abs) e, rest')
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
    Right
        ( TH.AppE (TH.VarE 'TE.lit) (TH.AppE (TH.VarE 'T.pack) (TH.LitE (TH.StringL s)))
        , rest
        )
pAtom (TIdent s : rest) =
    Right (TH.AppTypeE (TH.VarE 'TE.col) (TH.LitT (TH.StrTyLit s)), rest)
pAtom (TLParen : rest) = do
    (e, rest') <- pAdd rest
    case rest' of
        (TRParen : rest'') -> Right (e, rest'')
        _ -> Left "missing closing ')'"
pAtom toks = Left ("unexpected token: " ++ show (take 3 toks))

app2 :: TH.Name -> TH.Exp -> TH.Exp -> TH.Exp
app2 op a = TH.AppE (TH.AppE (TH.VarE op) a)
