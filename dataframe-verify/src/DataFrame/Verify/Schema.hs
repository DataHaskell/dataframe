{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskellQuotes #-}
{-# LANGUAGE TypeApplications #-}

-- | @[schema| ... |]@ quasiquoter and runtime boundary validation.
module DataFrame.Verify.Schema (
    -- * Quasiquoter
    schema,

    -- * Runtime boundary validation
    HasRefinements (..),
    VerifyError (..),
    Violation (..),
    freeze,
    freezeOrThrow,
    freezeWith,
    validate,
    validateWith,
    forget,
    renderVerifyError,

    -- * Parser (exposed for testing)
    parseSchemaBlock,
) where

import Control.Exception (Exception, throwIO)
import Data.Char (isAlpha, isAlphaNum, isDigit, isSpace, toLower)
import Data.Kind (Type)
import Data.List (dropWhileEnd)
import qualified Data.Map.Strict as M
import Data.Ratio ((%))
import qualified Data.Text as T
import qualified Data.Vector as V
import GHC.TypeLits (Symbol)
import qualified Language.Haskell.TH as TH
import Language.Haskell.TH.Quote (QuasiQuoter (..))
import Language.Haskell.TH.Syntax (lift)

import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Typed.Freeze (freezeWithError, thaw)
import DataFrame.Typed.Record (requireColumn)
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)

import DataFrame.Verify.AST

-- * Runtime boundary validation

class (KnownSchema cols) => HasRefinements (cols :: [(Symbol, Type)]) where
    schemaSpec :: SchemaSpec

data Violation = Violation
    { violRule :: T.Text
    , violCount :: Int
    , violRows :: [Int]
    , violSamples :: [T.Text]
    }
    deriving (Eq, Show)

data VerifyError
    = SchemaMismatch T.Text
    | RefinementViolations [Violation]
    deriving (Eq, Show)

instance Exception VerifyError

-- | Validate an untyped dataframe against schema @cols@ and its refinements.
freeze ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freeze = freezeWith @cols (schemaSpec @cols)

-- | Like 'freeze', throwing 'VerifyError' on failure.
freezeOrThrow ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    IO (TypedDataFrame cols)
freezeOrThrow = either throwIO pure . freeze @cols

-- | Validate using an explicit 'SchemaSpec'.
freezeWith ::
    forall cols.
    (KnownSchema cols) =>
    SchemaSpec ->
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freezeWith spec raw = do
    typed <- either (Left . SchemaMismatch) Right (freezeWithError @cols raw)
    validateWith spec typed

-- | Re-validate an already-typed dataframe against @cols@'s refinements.
validate ::
    forall cols.
    (HasRefinements cols) =>
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validate = validateWith (schemaSpec @cols)

-- | Validate a typed dataframe against an explicit 'SchemaSpec'.
validateWith ::
    SchemaSpec ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validateWith spec typed =
    case checkSchemaRuntime spec (thaw typed) of
        Left err -> Left (SchemaMismatch err)
        Right [] -> Right typed
        Right vs -> Left (RefinementViolations vs)

-- | Runtime identity; signals the plugin to drop accumulated path conditions.
forget :: TypedDataFrame cols -> TypedDataFrame cols
forget = id
{-# NOINLINE forget #-}

renderVerifyError :: VerifyError -> T.Text
renderVerifyError (SchemaMismatch msg) = "Schema mismatch: " <> msg
renderVerifyError (RefinementViolations vs) =
    T.unlines $
        ("Refinement check failed (" <> tshow (length vs) <> " rule(s)):")
            : map renderOne vs
  where
    renderOne v =
        "  ["
            <> violRule v
            <> "]  "
            <> tshow (violCount v)
            <> " row(s), e.g. "
            <> T.intercalate
                ", "
                [ "row " <> tshow i <> " (" <> s <> ")"
                | (i, s) <- zip (violRows v) (violSamples v)
                ]

tshow :: (Show a) => a -> T.Text
tshow = T.pack . show

-- * Runtime predicate evaluator

data ColVec
    = VInt (V.Vector Int)
    | VInteger (V.Vector Integer)
    | VDouble (V.Vector Double)
    | VText (V.Vector T.Text)
    | VBool (V.Vector Bool)

data Val
    = ValInt Integer
    | ValReal Double
    | ValStr T.Text
    | ValBool Bool

checkSchemaRuntime :: SchemaSpec -> D.DataFrame -> Either T.Text [Violation]
checkSchemaRuntime spec df = do
    cols <- M.fromList <$> mapM loadCol (ssCols spec)
    let nRows = case M.elems cols of
            [] -> 0
            (v : _) -> vecLen v
        -- Always check Double columns for NaN / Inf so SMT Real model is sound
        finiteChecks =
            [ Violation
                { violRule = T.pack (csName c ++ " is finite (not NaN/Inf)")
                , violCount = length bad
                , violRows = take 5 bad
                , violSamples = map (sampleRow cols [csName c]) (take 5 bad)
                }
            | c <- ssCols spec
            , csType c == TyDouble
            , Just (VDouble vec) <- [M.lookup (csName c) cols]
            , let bad = [i | i <- [0 .. nRows - 1], let x = vec V.! i, isNaN x || isInfinite x]
            , not (null bad)
            ]
        predChecks =
            [ Violation
                { violRule = T.pack (prettyPred p)
                , violCount = length bad
                , violRows = take 5 bad
                , violSamples = map (sampleRow cols (predCols p)) (take 5 bad)
                }
            | (_origin, p) <- allSchemaPreds spec
            , let bad = [i | i <- [0 .. nRows - 1], not (evalPred cols i p)]
            , not (null bad)
            ]
    Right (finiteChecks ++ predChecks)
  where
    loadCol c = do
        let name = T.pack (csName c)
        vec <- case csType c of
            TyInt -> VInt <$> requireColumn @Int name df
            TyInteger -> VInteger <$> requireColumn @Integer name df
            TyDouble -> VDouble <$> requireColumn @Double name df
            TyText -> VText <$> requireColumn @T.Text name df
            TyBool -> VBool <$> requireColumn @Bool name df
        pure (csName c, vec)

    vecLen (VInt v) = V.length v
    vecLen (VInteger v) = V.length v
    vecLen (VDouble v) = V.length v
    vecLen (VText v) = V.length v
    vecLen (VBool v) = V.length v

sampleRow :: M.Map String ColVec -> [String] -> Int -> T.Text
sampleRow cols names idx =
    T.intercalate
        ", "
        [T.pack n <> "=" <> showAt (cols M.! n) idx | n <- names, M.member n cols]
  where
    showAt (VInt v) i = tshow (v V.! i)
    showAt (VInteger v) i = tshow (v V.! i)
    showAt (VDouble v) i = tshow (v V.! i)
    showAt (VText v) i = tshow (v V.! i)
    showAt (VBool v) i = tshow (v V.! i)

predCols :: Pred -> [String]
predCols = go []
  where
    add x xs = if x `elem` xs then xs else xs ++ [x]
    go acc (PBool _) = acc
    go acc (PCol s) = add s acc
    go acc (PNot p) = go acc p
    go acc (PAnd a b) = go (go acc a) b
    go acc (POr a b) = go (go acc a) b
    go acc (PImp a b) = go (go acc a) b
    go acc (PCmp _ a b) = goA (goA acc a) b
    goA acc (ACol s) = add s acc
    goA acc (AInt _) = acc
    goA acc (AReal _) = acc
    goA acc (AStr _) = acc
    goA acc (ALen e) = goA acc e
    goA acc (AAbs e) = goA acc e
    goA acc (ANeg e) = goA acc e
    goA acc (ABin _ a b) = goA (goA acc a) b
    goA acc (AIte c t e) = goA (goA (go acc c) t) e

evalPred :: M.Map String ColVec -> Int -> Pred -> Bool
evalPred cols i = go
  where
    go (PBool b) = b
    go (PCol s) = case cols M.! s of
        VBool v -> v V.! i
        _ -> False
    go (PNot p) = not (go p)
    go (PAnd a b) = go a && go b
    go (POr a b) = go a || go b
    go (PImp a b) = not (go a) || go b
    go (PCmp op a b) = cmpVal op (evalAExpr cols i a) (evalAExpr cols i b)

evalAExpr :: M.Map String ColVec -> Int -> AExpr -> Val
evalAExpr cols i = go
  where
    go (ACol s) = case cols M.! s of
        VInt v -> ValInt (fromIntegral (v V.! i))
        VInteger v -> ValInt (v V.! i)
        VDouble v -> ValReal (v V.! i)
        VText v -> ValStr (v V.! i)
        VBool v -> ValBool (v V.! i)
    go (AInt n) = ValInt n
    go (AReal r) = ValReal (fromRational r)
    go (AStr s) = ValStr (T.pack s)
    go (ALen e) = case go e of
        ValStr t -> ValInt (fromIntegral (T.length t))
        _ -> ValInt 0
    go (AAbs e) = case go e of
        ValInt n -> ValInt (abs n)
        ValReal x -> ValReal (abs x)
        v -> v
    go (ANeg e) = case go e of
        ValInt n -> ValInt (negate n)
        ValReal x -> ValReal (negate x)
        v -> v
    go (ABin op a b) = binVal op (go a) (go b)
    go (AIte c t e) = if evalPred cols i c then go t else go e

toDouble :: Val -> Double
toDouble (ValReal x) = x
toDouble (ValInt n) = fromIntegral n
toDouble _ = 0

binVal :: BinOp -> Val -> Val -> Val
binVal BAdd (ValInt a) (ValInt b) = ValInt (a + b)
binVal BSub (ValInt a) (ValInt b) = ValInt (a - b)
binVal BMul (ValInt a) (ValInt b) = ValInt (a * b)
binVal BDiv a b = ValReal (toDouble a / toDouble b)
binVal BAdd a b = ValReal (toDouble a + toDouble b)
binVal BSub a b = ValReal (toDouble a - toDouble b)
binVal BMul a b = ValReal (toDouble a * toDouble b)

cmpVal :: CmpOp -> Val -> Val -> Bool
cmpVal op (ValInt a) (ValInt b) = applyCmp op a b
cmpVal op (ValStr a) (ValStr b) = applyCmp op a b
cmpVal op (ValBool a) (ValBool b) = applyCmp op a b
cmpVal op a b = applyCmp op (toDouble a) (toDouble b)

applyCmp :: (Ord a) => CmpOp -> a -> a -> Bool
applyCmp CEq = (==)
applyCmp CNe = (/=)
applyCmp CLt = (<)
applyCmp CLe = (<=)
applyCmp CGt = (>)
applyCmp CGe = (>=)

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
    Right spec -> do
        let name = TH.mkName (ssName spec)
            specValName = TH.mkName (lowerFirst (ssName spec) ++ "Spec")
            schemaListTy = foldr consCol TH.PromotedNilT (ssCols spec)
            typeDec = TH.TySynD name [] schemaListTy
        specExp <- lift spec
        let annDec = TH.PragmaD (TH.AnnP TH.ModuleAnnotation specExp)
            specSig = TH.SigD specValName (TH.ConT ''SchemaSpec)
            specVal = TH.ValD (TH.VarP specValName) (TH.NormalB specExp) []
            instDec =
                TH.InstanceD
                    Nothing
                    []
                    (TH.AppT (TH.ConT ''HasRefinements) (TH.ConT name))
                    [TH.ValD (TH.VarP 'schemaSpec) (TH.NormalB (TH.VarE specValName)) []]
        pure [typeDec, annDec, specSig, specVal, instDec]
  where
    consCol c rest =
        let pairTy =
                TH.AppT
                    (TH.AppT (TH.PromotedTupleT 2) (TH.LitT (TH.StrTyLit (csName c))))
                    (colTypeToTH (csType c))
         in TH.AppT (TH.AppT TH.PromotedConsT pairTy) rest

    colTypeToTH TyInt = TH.ConT ''Int
    colTypeToTH TyInteger = TH.ConT ''Integer
    colTypeToTH TyDouble = TH.ConT ''Double
    colTypeToTH TyText = TH.ConT ''T.Text
    colTypeToTH TyBool = TH.ConT ''Bool

    lowerFirst [] = "schema"
    lowerFirst (c : cs) = toLower c : cs

-- * Simple, dependency-free parser for [schema| ... |]

parseSchemaBlock :: String -> Either String SchemaSpec
parseSchemaBlock input = do
    let ls = filter (not . null) (map stripComment (lines input))
    case ls of
        [] -> Left "empty schema block"
        (hdr : rest) -> do
            name <- parseHeader hdr
            (cols, wheres) <- parseBody rest
            if null cols
                then Left "schema must declare at least one column"
                else Right (SchemaSpec name cols wheres)
  where
    stripComment = trim . takeWhileNotComment
    takeWhileNotComment [] = []
    takeWhileNotComment ('-' : '-' : _) = []
    takeWhileNotComment (c : cs) = c : takeWhileNotComment cs

    parseHeader s = case words s of
        [n, "where"] -> Right n
        [n] -> Right n
        _ -> Left ("expected '<SchemaName> where', got: " ++ s)

    parseBody = goCols []
      where
        goCols acc [] = Right (reverse acc, [])
        goCols acc (l : ls)
            | l == "where" = do
                ws <- mapM parsePredLine ls
                Right (reverse acc, ws)
            | otherwise = do
                c <- parseColLine l
                goCols (c : acc) ls

    parseColLine l =
        case break (== ':') l of
            (lhs, ':' : rhs) -> do
                let cName = trim lhs
                    rhs' = trim rhs
                (tyTok, maybeWhere) <- splitTypeAndWhere rhs'
                ty <- parseColType tyTok
                preds <- case maybeWhere of
                    Nothing -> Right []
                    Just pStr -> (: []) <$> parsePredLine pStr
                Right (ColSpec cName ty preds)
            _ -> Left ("expected 'col : Type [where pred]', got: " ++ l)

    splitTypeAndWhere s = case words s of
        [] -> Left "missing column type"
        (t : rest) -> case rest of
            [] -> Right (t, Nothing)
            ("where" : pWords) -> Right (t, Just (unwords pWords))
            _ -> Left ("unexpected tokens after type '" ++ t ++ "': " ++ unwords rest)

    parseColType "Int" = Right TyInt
    parseColType "Integer" = Right TyInteger
    parseColType "Double" = Right TyDouble
    parseColType "Text" = Right TyText
    parseColType "Bool" = Right TyBool
    parseColType other = Left ("unsupported column type: " ++ other)

trim :: String -> String
trim = dropWhileEnd isSpace . dropWhile isSpace

-- * Expression / Predicate lexer & recursive-descent parser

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

parsePredLine :: String -> Either String Pred
parsePredLine s = do
    toks <- tokenize s
    (p, rest) <- pImp toks
    case rest of
        [] -> Right p
        _ ->
            Left
                ("unexpected trailing tokens in '" ++ s ++ "': " ++ unwords (map show rest))

pImp :: [Tok] -> Either String (Pred, [Tok])
pImp toks = do
    (lhs, rest) <- pOr toks
    case rest of
        (TOp "==>" : rest') -> do
            (rhs, rest'') <- pImp rest'
            Right (PImp lhs rhs, rest'')
        _ -> Right (lhs, rest)

pOr :: [Tok] -> Either String (Pred, [Tok])
pOr toks = do
    (lhs, rest) <- pAnd toks
    case rest of
        (TOp "||" : rest') -> do
            (rhs, rest'') <- pOr rest'
            Right (POr lhs rhs, rest'')
        _ -> Right (lhs, rest)

pAnd :: [Tok] -> Either String (Pred, [Tok])
pAnd toks = do
    (lhs, rest) <- pNot toks
    case rest of
        (TOp "&&" : rest') -> do
            (rhs, rest'') <- pAnd rest'
            Right (PAnd lhs rhs, rest'')
        _ -> Right (lhs, rest)

pNot :: [Tok] -> Either String (Pred, [Tok])
pNot (TIdent "not" : rest) = do
    (p, rest') <- pNot rest
    Right (PNot p, rest')
pNot (TIdent "True" : rest) = Right (PBool True, rest)
pNot (TIdent "False" : rest) = Right (PBool False, rest)
pNot (TLParen : rest) =
    -- Parentheses wrap either a predicate (a || b) or an expr (a + b) > 0
    case pImp rest of
        Right (p, TRParen : rest')
            | not (startsWithArithOrCmp rest') -> Right (p, rest')
        _ -> pCmp (TLParen : rest)
pNot toks = pCmp toks

startsWithArithOrCmp :: [Tok] -> Bool
startsWithArithOrCmp (TOp op : _) = op `elem` ["+", "-", "*", "/", "==", "/=", "<", "<=", ">", ">="]
startsWithArithOrCmp _ = False

pCmp :: [Tok] -> Either String (Pred, [Tok])
pCmp toks = do
    (lhs, rest) <- pAdd toks
    case rest of
        (TOp op : rest') | Just cmp <- toCmp op -> do
            (rhs, rest'') <- pAdd rest'
            Right (PCmp cmp lhs rhs, rest'')
        _ -> case lhs of
            ACol name -> Right (PCol name, rest)
            _ -> Left ("expected comparison operator after " ++ prettyAExpr lhs)
  where
    toCmp "==" = Just CEq
    toCmp "/=" = Just CNe
    toCmp "<" = Just CLt
    toCmp "<=" = Just CLe
    toCmp ">" = Just CGt
    toCmp ">=" = Just CGe
    toCmp _ = Nothing

pAdd :: [Tok] -> Either String (AExpr, [Tok])
pAdd toks = pMul toks >>= go
  where
    go (lhs, TOp "+" : rest) = do
        (rhs, rest') <- pMul rest
        go (ABin BAdd lhs rhs, rest')
    go (lhs, TOp "-" : rest) = do
        (rhs, rest') <- pMul rest
        go (ABin BSub lhs rhs, rest')
    go x = Right x

pMul :: [Tok] -> Either String (AExpr, [Tok])
pMul toks = pUnary toks >>= go
  where
    go (lhs, TOp "*" : rest) = do
        (rhs, rest') <- pUnary rest
        go (ABin BMul lhs rhs, rest')
    go (lhs, TOp "/" : rest) = do
        (rhs, rest') <- pUnary rest
        go (ABin BDiv lhs rhs, rest')
    go x = Right x

pUnary :: [Tok] -> Either String (AExpr, [Tok])
pUnary (TOp "-" : rest) = do
    (e, rest') <- pUnary rest
    Right (ANeg e, rest')
pUnary (TIdent "length" : rest) = do
    (e, rest') <- pAtom rest
    Right (ALen e, rest')
pUnary (TIdent "abs" : rest) = do
    (e, rest') <- pAtom rest
    Right (AAbs e, rest')
pUnary (TIdent "if" : rest) = do
    (c, rest1) <- pImp rest
    case rest1 of
        (TIdent "then" : rest2) -> do
            (t, rest3) <- pAdd rest2
            case rest3 of
                (TIdent "else" : rest4) -> do
                    (e, rest5) <- pAdd rest4
                    Right (AIte c t e, rest5)
                _ -> Left "expected 'else' in if-then-else"
        _ -> Left "expected 'then' in if-then-else"
pUnary toks = pAtom toks

pAtom :: [Tok] -> Either String (AExpr, [Tok])
pAtom (TIntLit n : rest) = Right (AInt n, rest)
pAtom (TRealLit r : rest) = Right (AReal r, rest)
pAtom (TStrLit s : rest) = Right (AStr s, rest)
pAtom (TIdent s : rest) = Right (ACol s, rest)
pAtom (TLParen : rest) = do
    (e, rest') <- pAdd rest
    case rest' of
        (TRParen : rest'') -> Right (e, rest'')
        _ -> Left "missing closing ')'"
pAtom toks = Left ("unexpected token in expression: " ++ show (take 3 toks))
