{-# LANGUAGE DeriveDataTypeable #-}

-- | Hybrid bridge importing Liquid Haskell refinement contracts into Z3.
module DataFrame.Verify.Liquid (
    -- * Optional precompiled interface annotation
    TrustedLhSpec (..),

    -- * Parsed Liquid Haskell contracts
    LhExpr (..),
    LhArgSpec (..),
    LhRetSpec (..),
    LhContract (..),
    LhEnv,

    -- * Discovering & authenticating contracts from GHC interfaces
    collectLhContracts,

    -- * Parsing & lowering (also exposed for unit testing)
    extractLhBlocks,
    parseLhModuleSpecs,
    lhExprToSmt,
    prettyLhExpr,
) where

import Control.Exception (IOException)
import qualified Control.Exception as Exc
import Data.Char (isAlpha, isAlphaNum, isDigit, isSpace)
import Data.Data (Data)
import Data.List (dropWhileEnd, isInfixOf, isPrefixOf, nub)
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, mapMaybe)
import Data.Ratio ((%))
import qualified Data.Set as S
import System.Directory (doesFileExist)
import System.FilePath ((</>))

import GHC.Plugins
import GHC.Unit.External (ExternalPackageState, eps_PIT, eps_ann_env)
import GHC.Unit.Home.ModInfo (HomeModInfo (..), eltsHpt)
import GHC.Unit.Module.Deps (dep_plugin_pkgs)
import GHC.Unit.Module.Graph (mgModSummaries)
import GHC.Unit.Module.ModDetails (md_anns)
import GHC.Utils.Fingerprint (Fingerprint, getFileHash)

import DataFrame.Verify.SMT

-- | Explicit spec annotation for precompiled libraries without @.hs@ on disk.
newtype TrustedLhSpec = TrustedLhSpec String
    deriving (Eq, Show, Data)

-- | Refinement predicate AST for the scalar fragment shared by LH and Z3.
data LhExpr
    = LhVar String
    | LhInt Integer
    | LhReal Rational
    | LhStr String
    | LhBool Bool
    | LhNot LhExpr
    | LhNeg LhExpr
    | LhAbs LhExpr
    | LhLen LhExpr
    | LhMin LhExpr LhExpr
    | LhMax LhExpr LhExpr
    | LhIf LhExpr LhExpr LhExpr
    | LhBin String LhExpr LhExpr
    deriving (Eq, Show)

data LhArgSpec = LhArgSpec
    { lasName :: String
    , lasBaseType :: String
    , lasPred :: Maybe LhExpr
    }
    deriving (Eq, Show)

data LhRetSpec = LhRetSpec
    { lrsName :: String
    , lrsBaseType :: String
    , lrsPred :: Maybe LhExpr
    }
    deriving (Eq, Show)

data LhContract = LhContract
    { lhcFunc :: String
    , lhcModule :: String
    , lhcAssumed :: Bool
    , lhcArgs :: [LhArgSpec]
    , lhcRet :: LhRetSpec
    }
    deriving (Eq, Show)

-- | Map from GHC 'Var' to either a rejection reason or verified 'LhContract'.
type LhEnv = M.Map Var (Either String LhContract)

-- * GHC Interface Discovery & Authentication

-- | Resolve and authenticate Liquid Haskell contracts for referenced 'Var's.
collectLhContracts :: Bool -> [Var] -> CoreM LhEnv
collectLhContracts allowAssume candidateVars = do
    hscEnv <- getHscEnv
    eps <- liftIO (hscEPS hscEnv)
    let hptList = eltsHpt (hsc_HPT hscEnv)
        modSummaries = mgModSummaries (hsc_mod_graph hscEnv)
        distinctMods =
            nub
                [ m
                | v <- candidateVars
                , Just m <- [nameModule_maybe (varName v)]
                , moduleHasLiquidProof eps hptList m || allowAssume
                ]
    modSpecsList <-
        liftIO $ mapM (loadModuleContracts hscEnv eps hptList modSummaries) distinctMods
    let modMap = M.fromList (zip distinctMods modSpecsList)
    pure $
        M.fromList
            [ (v, resolveVar eps hptList modMap v)
            | v <- candidateVars
            , Just _ <- [nameModule_maybe (varName v)]
            ]
  where
    resolveVar eps hptList modMap v =
        case nameModule_maybe (varName v) of
            Nothing -> Left "Local binding is not a LiquidHaskell-verified top-level function."
            Just m ->
                let modStr = moduleNameString (moduleName m)
                    fnStr = occNameString (getOccName v)
                    qName = modStr ++ "." ++ fnStr
                    hasProof = moduleHasLiquidProof eps hptList m
                 in if not hasProof && not allowAssume
                        then
                            Left
                                ( "UDF '"
                                    ++ qName
                                    ++ "' comes from module '"
                                    ++ modStr
                                    ++ "' which was not verified by -fplugin=LiquidHaskell (missing LiquidHaskell plugin proof in .hi; fail-closed)."
                                )
                        else case lookupAnnSpec eps hptList m v of
                            Just contract -> checkAssumed qName contract
                            Nothing -> case M.lookup m modMap of
                                Just (Right specs) ->
                                    case M.lookup fnStr specs of
                                        Just contract -> checkAssumed qName contract
                                        Nothing ->
                                            Left
                                                ( "UDF '"
                                                    ++ qName
                                                    ++ "' has no LiquidHaskell refinement specification '{-@ "
                                                    ++ fnStr
                                                    ++ " :: ... @-}' in '"
                                                    ++ modStr
                                                    ++ "' (fail-closed)."
                                                )
                                Just (Left errMsg) -> Left errMsg
                                Nothing ->
                                    Left ("Could not load LiquidHaskell interface for '" ++ qName ++ "'.")

    checkAssumed qName contract
        | lhcAssumed contract && not allowAssume =
            Left
                ( "UDF '"
                    ++ qName
                    ++ "' uses an unchecked '{-@ assume ... @-}' specification in LiquidHaskell (fail-closed)."
                )
        | otherwise = Right contract

lookupModIface ::
    ExternalPackageState -> [HomeModInfo] -> Module -> Maybe ModIface
lookupModIface eps hptList m =
    case [hm_iface hmi | hmi <- hptList, mi_module (hm_iface hmi) == m] of
        (iface : _) -> Just iface
        [] -> lookupModuleEnv (eps_PIT eps) m

-- | Check whether @-fplugin=LiquidHaskell@ verified module @m@.
moduleHasLiquidProof :: ExternalPackageState -> [HomeModInfo] -> Module -> Bool
moduleHasLiquidProof eps hptList m =
    let pluginDepOk =
            case lookupModIface eps hptList m of
                Nothing -> False
                Just iface ->
                    any
                        (\uid -> "liquidhaskell" `isPrefixOf` unitIdString uid)
                        (S.toList (dep_plugin_pkgs (mi_deps iface)))
        homePayloads =
            [ ann_value ann
            | hmi <- hptList
            , mi_module (hm_iface hmi) == m
            , ann <- md_anns (hm_details hmi)
            , case ann_target ann of
                ModuleTarget tm -> tm == m
                NamedTarget _ -> False
            ]
     in pluginDepOk || any isLiquidPayload homePayloads
  where
    isLiquidPayload :: AnnPayload -> Bool
    isLiquidPayload (Serialized tyRep _) = "LiquidLibBytes" `isInfixOf` show tyRep

lookupAnnSpec ::
    ExternalPackageState -> [HomeModInfo] -> Module -> Var -> Maybe LhContract
lookupAnnSpec eps hptList m v =
    let nm = varName v
        modStr = moduleNameString (moduleName m)
        fnStr = occNameString (getOccName v)
        epsDecoded =
            findAnns deserializeWithData (eps_ann_env eps) (NamedTarget nm) ::
                [TrustedLhSpec]
        homeDecoded =
            catMaybes
                [ fromSerialized deserializeWithData (ann_value ann) :: Maybe TrustedLhSpec
                | hmi <- hptList
                , ann <- md_anns (hm_details hmi)
                , case ann_target ann of
                    NamedTarget tn -> tn == nm
                    ModuleTarget _ -> False
                ]
     in case epsDecoded ++ homeDecoded of
            (TrustedLhSpec rawSpec : _) ->
                let specs = parseLhModuleSpecs modStr ("{-@ " ++ rawSpec ++ " @-}")
                 in M.lookup fnStr specs
            [] -> Nothing

loadModuleContracts ::
    HscEnv ->
    ExternalPackageState ->
    [HomeModInfo] ->
    [ModSummary] ->
    Module ->
    IO (Either String (M.Map String LhContract))
loadModuleContracts _ eps hptList modSummaries m = do
    let modStr = moduleNameString (moduleName m)
        mIface =
            case [hm_iface hmi | hmi <- hptList, mi_module (hm_iface hmi) == m] of
                (iface : _) -> Just iface
                [] -> lookupModuleEnv (eps_PIT eps) m
    case mIface of
        Nothing ->
            pure
                (Left ("No compiled GHC interface (.hi) found for module '" ++ modStr ++ "'."))
        Just iface -> do
            let expectedHash = mi_src_hash iface
                summaryPaths =
                    [ path
                    | ms <- modSummaries
                    , ms_mod ms == m
                    , Just path <- [ml_hs_file (ms_location ms)]
                    ]
                relModFile = map (\c -> if c == '.' then '/' else c) modStr ++ ".hs"
                searchRoots =
                    [ "."
                    , "udfs"
                    , "src"
                    , "examples"
                    , "tests"
                    , "negative"
                    , "dataframe-verify"
                    , "dataframe-verify/udfs"
                    , "dataframe-verify/src"
                    , "dataframe-verify/examples"
                    , "dataframe-verify/tests"
                    , "dataframe-verify/negative"
                    , ".."
                    , "../udfs"
                    ]
                candidates = nub (summaryPaths ++ [r </> relModFile | r <- searchRoots])
            mVerifiedSrc <- findHashVerifiedSource expectedHash candidates
            case mVerifiedSrc of
                Nothing ->
                    pure
                        ( Left
                            ( "Could not locate hash-matching source file for LiquidHaskell module '"
                                ++ modStr
                                ++ "' (mi_src_hash mismatch or missing source; fail-closed)."
                            )
                        )
                Just srcText ->
                    pure (Right (parseLhModuleSpecs modStr srcText))

findHashVerifiedSource :: Fingerprint -> [FilePath] -> IO (Maybe String)
findHashVerifiedSource _ [] = pure Nothing
findHashVerifiedSource expectedHash (p : ps) = do
    exists <- doesFileExist p
    if not exists
        then findHashVerifiedSource expectedHash ps
        else do
            eHash <- Exc.try (getFileHash p) :: IO (Either IOException Fingerprint)
            case eHash of
                Right actualHash
                    | actualHash == expectedHash -> do
                        eTxt <- Exc.try (readFile p) :: IO (Either IOException String)
                        case eTxt of
                            Right txt -> pure (Just txt)
                            Left _ -> findHashVerifiedSource expectedHash ps
                _ -> findHashVerifiedSource expectedHash ps

-- * Extracting & Parsing Liquid Haskell @{\-@ ... @-\}@ Specifications

-- | Extract all Liquid Haskell annotation blocks from a Haskell source file.
extractLhBlocks :: String -> [String]
extractLhBlocks = goOutside
  where
    goOutside [] = []
    goOutside ('-' : '-' : rest) =
        goOutside (dropWhile (/= '\n') rest)
    goOutside ('"' : rest) =
        goOutside (skipString rest)
    goOutside ('{' : '-' : '@' : rest) =
        let (blk, after) = grabLhBlock "" rest
         in trim blk : goOutside after
    goOutside ('{' : '-' : rest) =
        goOutside (skipNormalComment 1 rest)
    goOutside (_ : rest) = goOutside rest

    skipString [] = []
    skipString ('\\' : _ : xs) = skipString xs
    skipString ('"' : xs) = xs
    skipString (_ : xs) = skipString xs

    skipNormalComment :: Int -> String -> String
    skipNormalComment _ [] = []
    skipNormalComment 1 ('-' : '}' : xs) = xs
    skipNormalComment d ('-' : '}' : xs) = skipNormalComment (d - 1) xs
    skipNormalComment d ('{' : '-' : xs) = skipNormalComment (d + 1) xs
    skipNormalComment d (_ : xs) = skipNormalComment d xs

    grabLhBlock acc [] = (reverse acc, [])
    grabLhBlock acc ('@' : '-' : '}' : xs) = (reverse acc, xs)
    grabLhBlock acc (x : xs) = grabLhBlock (x : acc) xs

-- | A Liquid Haskell @type@ alias (params, binder, base type, optional pred).
data LhTypeAlias = LhTypeAlias
    { ltaParams :: [String]
    , ltaBinder :: String
    , ltaBase :: String
    , ltaPred :: Maybe LhExpr
    }
    deriving (Eq, Show)

type AliasEnv = M.Map String LhTypeAlias

-- | Parse all @type@ aliases and function refinement contracts in a module.
parseLhModuleSpecs :: String -> String -> M.Map String LhContract
parseLhModuleSpecs modName src =
    let blocks = extractLhBlocks src
        aliases = foldl collectAlias M.empty blocks
     in M.fromList (mapMaybe (parseFuncBlock modName aliases) blocks)
  where
    collectAlias env blk =
        case parseTypeAlias env blk of
            Just (name, al) -> M.insert name al env
            Nothing -> env

parseTypeAlias :: AliasEnv -> String -> Maybe (String, LhTypeAlias)
parseTypeAlias env blk =
    let s = collapseSpaces blk
     in if not ("type " `isPrefixOf` s)
            then Nothing
            else case break (== '=') (drop 5 s) of
                (lhs, '=' : rhs) ->
                    case words (trim lhs) of
                        (name : params) -> do
                            (bndr, baseTy, mPred) <- parseRefinedComponent env "_alias_v" (trim rhs)
                            Just
                                ( name
                                , LhTypeAlias
                                    { ltaParams = params
                                    , ltaBinder = bndr
                                    , ltaBase = baseTy
                                    , ltaPred = mPred
                                    }
                                )
                        [] -> Nothing
                _ -> Nothing

parseFuncBlock :: String -> AliasEnv -> String -> Maybe (String, LhContract)
parseFuncBlock modName aliases blk =
    let s0 = collapseSpaces blk
        ignoredPrefixes =
            [ "type "
            , "LIQUID "
            , "OPTIONS_GHC "
            , "measure "
            , "data "
            , "newtype "
            , "class "
            , "instance "
            , "inline "
            , "reflect "
            , "ple "
            , "infix"
            , "lazy "
            , "qualif "
            , "predicate "
            , "embed "
            , "bound "
            ]
     in if any (`isPrefixOf` s0) ignoredPrefixes
            then Nothing
            else
                let (isAssumed, s1) =
                        if "assume " `isPrefixOf` s0
                            then (True, trim (drop 7 s0))
                            else (False, s0)
                 in case findDoubleColon s1 of
                        Nothing -> Nothing
                        Just (lhs, rhs0) ->
                            let fnName = trim lhs
                                rhs = stripForallAndConstraints (trim rhs0)
                                parts = splitTopArrows rhs
                             in if not (isValidFuncName fnName) || null parts
                                    then Nothing
                                    else do
                                        let argStrings = init parts
                                            retString = last parts
                                        parsedArgs <-
                                            sequence
                                                [ parseArgSpec aliases i aStr
                                                | (i, aStr) <- zip [0 :: Int ..] argStrings
                                                ]
                                        parsedRet <- parseRetSpec aliases retString
                                        Just
                                            ( fnName
                                            , LhContract
                                                { lhcFunc = fnName
                                                , lhcModule = modName
                                                , lhcAssumed = isAssumed
                                                , lhcArgs = parsedArgs
                                                , lhcRet = parsedRet
                                                }
                                            )
  where
    isValidFuncName [] = False
    isValidFuncName (c : cs) =
        (isAlpha c || c == '_') && all (\x -> isAlphaNum x || x == '_' || x == '\'') cs

findDoubleColon :: String -> Maybe (String, String)
findDoubleColon = go ""
  where
    go _ [] = Nothing
    go acc (':' : ':' : rest) = Just (reverse acc, rest)
    go acc (c : cs) = go (c : acc) cs

-- | Strip leading @forall a b. ...@ and @(Ord a) => ...@ from a signature.
stripForallAndConstraints :: String -> String
stripForallAndConstraints s0 =
    let s1 =
            if "forall " `isPrefixOf` s0
                then case dropWhile (/= '.') s0 of
                    ('.' : rest) -> trim rest
                    _ -> s0
                else s0
     in stripTopContextArrow s1

stripTopContextArrow :: String -> String
stripTopContextArrow s = go (0 :: Int) (0 :: Int) "" s
  where
    go _ _ _ [] = s
    go 0 0 _ ('=' : '>' : rest) = trim rest
    go dp db acc (c : cs) =
        let dp' = case c of '(' -> dp + 1; ')' -> max 0 (dp - 1); _ -> dp
            db' = case c of '{' -> db + 1; '}' -> max 0 (db - 1); _ -> db
         in go dp' db' (c : acc) cs

-- | Split a type signature on top-level @->@ (outside @{...}@ and @(...)@).
splitTopArrows :: String -> [String]
splitTopArrows = go (0 :: Int) (0 :: Int) ""
  where
    go _ _ cur [] =
        let piece = trim (reverse cur)
         in [piece | not (null piece)]
    go 0 0 cur ('-' : '>' : rest) =
        trim (reverse cur) : go 0 0 "" rest
    go dp db cur (c : cs) =
        let dp' = case c of '(' -> dp + 1; ')' -> max 0 (dp - 1); _ -> dp
            db' = case c of '{' -> db + 1; '}' -> max 0 (db - 1); _ -> db
         in go dp' db' (c : cur) cs

parseArgSpec :: AliasEnv -> Int -> String -> Maybe LhArgSpec
parseArgSpec aliases idx raw = do
    let defName = "_arg" ++ show idx
    (bndr, baseTy, mPred) <-
        parseRefinedComponent aliases defName (stripOuterParens (trim raw))
    Just
        LhArgSpec
            { lasName = bndr
            , lasBaseType = baseTy
            , lasPred = mPred
            }

parseRetSpec :: AliasEnv -> String -> Maybe LhRetSpec
parseRetSpec aliases raw = do
    (bndr, baseTy, mPred) <-
        parseRefinedComponent aliases "_res" (stripOuterParens (trim raw))
    Just
        LhRetSpec
            { lrsName = bndr
            , lrsBaseType = baseTy
            , lrsPred = mPred
            }

-- | Parse one LH type component (@{v:T | P}@, @x:Alias a@, or @x:T@).
parseRefinedComponent ::
    AliasEnv -> String -> String -> Maybe (String, String, Maybe LhExpr)
parseRefinedComponent aliases defName s0 =
    let s = stripOuterParens (trim s0)
     in case s of
            ('{' : _) -> parseBraceRefinement aliases Nothing defName s
            _ -> case splitOuterBinder s of
                Just (outerBndr, rhs) ->
                    let rhs' = stripOuterParens (trim rhs)
                     in case rhs' of
                            ('{' : _) -> parseBraceRefinement aliases (Just outerBndr) outerBndr rhs'
                            _ -> expandAliasOrPlain aliases outerBndr rhs'
                Nothing -> expandAliasOrPlain aliases defName s

splitOuterBinder :: String -> Maybe (String, String)
splitOuterBinder s =
    case break (== ':') s of
        (lhs, ':' : rhs@(r0 : _))
            | let b = trim lhs
            , isValidIdent b
            , not (null (trim rhs))
            , r0 /= ':' ->
                Just (b, trim rhs)
        _ -> Nothing

parseBraceRefinement ::
    AliasEnv ->
    Maybe String ->
    String ->
    String ->
    Maybe (String, String, Maybe LhExpr)
parseBraceRefinement aliases mOuter defName s = do
    inner <- stripOuterBraces (trim s)
    (lhs, predStr) <- splitTopPipe inner
    (innerBndr, baseRaw) <- case splitOuterBinder (trim lhs) of
        Just (b, ty) -> Just (b, trim ty)
        Nothing -> Just (defName, trim lhs)
    let finalBndr = fromMaybe innerBndr mOuter
    (_, baseTy, mAliasPred) <- expandAliasOrPlain aliases finalBndr baseRaw
    parsedPred <- case parseLhPred (trim predStr) of
        Right p -> Just p
        Left _ -> Nothing
    let renamedPred =
            if innerBndr == finalBndr
                then parsedPred
                else substLhVar innerBndr (LhVar finalBndr) parsedPred
        combinedPred = case mAliasPred of
            Nothing -> Just renamedPred
            Just ap -> Just (LhBin "&&" ap renamedPred)
    Just (finalBndr, baseTy, combinedPred)

expandAliasOrPlain ::
    AliasEnv -> String -> String -> Maybe (String, String, Maybe LhExpr)
expandAliasOrPlain aliases bndr tyStr =
    let toks = words (trim tyStr)
     in case toks of
            [] -> Nothing
            (hd : argStrs)
                | Just al <- M.lookup hd aliases
                , length argStrs == length (ltaParams al) -> do
                    argExprs <- mapM parseAliasArg argStrs
                    let substMap =
                            M.insert (ltaBinder al) (LhVar bndr) $
                                M.fromList (zip (ltaParams al) argExprs)
                        mPred' = fmap (substLhMap substMap) (ltaPred al)
                    Just (bndr, ltaBase al, mPred')
            _ ->
                let cleanTy = normalizeBaseType (trim tyStr)
                 in if null cleanTy then Nothing else Just (bndr, cleanTy, Nothing)
  where
    parseAliasArg a =
        case parseLhExpr a of
            Right e -> Just e
            Left _ -> Nothing

normalizeBaseType :: String -> String
normalizeBaseType s =
    case reverse (words s) of
        (lastWord : _)
            | "." `isInfixOf` lastWord ->
                reverse (takeWhile (/= '.') (reverse lastWord))
        _ -> s

stripOuterParens :: String -> String
stripOuterParens s@('(' : inner)
    | not (null inner) && last inner == ')' && wrapsEntire '(' ')' s =
        stripOuterParens (trim (init inner))
stripOuterParens s = s

stripOuterBraces :: String -> Maybe String
stripOuterBraces s@('{' : inner)
    | not (null inner) && last inner == '}' && wrapsEntire '{' '}' s =
        Just (init inner)
stripOuterBraces _ = Nothing

wrapsEntire :: Char -> Char -> String -> Bool
wrapsEntire openC closeC = go (0 :: Int)
  where
    go _ [] = False
    go d [c] = d == 1 && c == closeC
    go d (c : cs) =
        let d'
                | c == openC = d + 1
                | c == closeC = d - 1
                | otherwise = d
         in d' > 0 && go d' cs

splitTopPipe :: String -> Maybe (String, String)
splitTopPipe = go (0 :: Int) (0 :: Int) ""
  where
    go _ _ _ [] = Nothing
    go 0 0 acc ('|' : rest) | headOr ' ' rest /= '|' = Just (reverse acc, rest)
    go dp db acc (c : cs) =
        let dp' = case c of '(' -> dp + 1; ')' -> max 0 (dp - 1); _ -> dp
            db' = case c of '{' -> db + 1; '}' -> max 0 (db - 1); _ -> db
         in go dp' db' (c : acc) cs
    headOr d [] = d
    headOr _ (x : _) = x

isValidIdent :: String -> Bool
isValidIdent [] = False
isValidIdent (c : cs) =
    (isAlpha c || c == '_') && all (\x -> isAlphaNum x || x == '_' || x == '\'') cs

substLhVar :: String -> LhExpr -> LhExpr -> LhExpr
substLhVar k rep = substLhMap (M.singleton k rep)

substLhMap :: M.Map String LhExpr -> LhExpr -> LhExpr
substLhMap env = go
  where
    go (LhVar x) = M.findWithDefault (LhVar x) x env
    go (LhNot e) = LhNot (go e)
    go (LhNeg e) = LhNeg (go e)
    go (LhAbs e) = LhAbs (go e)
    go (LhLen e) = LhLen (go e)
    go (LhMin a b) = LhMin (go a) (go b)
    go (LhMax a b) = LhMax (go a) (go b)
    go (LhIf c t e) = LhIf (go c) (go t) (go e)
    go (LhBin op a b) = LhBin op (go a) (go b)
    go lit = lit

-- * Tokenizer & Recursive-Descent Parser for Liquid Haskell Predicates

data LTok
    = LTIdent String
    | LTInt Integer
    | LTReal Rational
    | LTStr String
    | LTOp String
    | LTLParen
    | LTRParen
    deriving (Eq, Show)

lexLh :: String -> Either String [LTok]
lexLh [] = Right []
lexLh (c : cs)
    | isSpace c = lexLh cs
    | c == '(' = (LTLParen :) <$> lexLh cs
    | c == ')' = (LTRParen :) <$> lexLh cs
    | c == '"' =
        let (s, rest) = span (/= '"') cs
         in case rest of
                ('"' : rest') -> (LTStr s :) <$> lexLh rest'
                _ -> Left "unterminated string literal"
    | isDigit c = lexNumber (c : cs)
    | isAlpha c || c == '_' =
        let (ident, rest) = span (\x -> isAlphaNum x || x == '_' || x == '\'') (c : cs)
         in (LTIdent ident :) <$> lexLh rest
    | otherwise = lexOperator (c : cs)

lexNumber :: String -> Either String [LTok]
lexNumber s =
    let (intPart, rest) = span isDigit s
     in case rest of
            ('.' : d : rest')
                | isDigit d ->
                    let (fracPart, rest'') = span isDigit (d : rest')
                        num = read (intPart ++ fracPart) :: Integer
                        den = 10 ^ length fracPart :: Integer
                     in (LTReal (num % den) :) <$> lexLh rest''
            _ -> (LTInt (read intPart) :) <$> lexLh rest

lexOperator :: String -> Either String [LTok]
lexOperator ('<' : '=' : '>' : rest) = (LTOp "<=>" :) <$> lexLh rest
lexOperator ('=' : '=' : '>' : rest) = (LTOp "=>" :) <$> lexLh rest
lexOperator ('=' : '>' : rest) = (LTOp "=>" :) <$> lexLh rest
lexOperator ('=' : '=' : rest) = (LTOp "==" :) <$> lexLh rest
lexOperator ('/' : '=' : rest) = (LTOp "/=" :) <$> lexLh rest
lexOperator ('!' : '=' : rest) = (LTOp "/=" :) <$> lexLh rest
lexOperator ('<' : '=' : rest) = (LTOp "<=" :) <$> lexLh rest
lexOperator ('>' : '=' : rest) = (LTOp ">=" :) <$> lexLh rest
lexOperator ('&' : '&' : rest) = (LTOp "&&" :) <$> lexLh rest
lexOperator ('|' : '|' : rest) = (LTOp "||" :) <$> lexLh rest
lexOperator ('=' : rest) = (LTOp "==" :) <$> lexLh rest
lexOperator (c : rest)
    | c `elem` ("<>+-*/" :: String) = (LTOp [c] :) <$> lexLh rest
    | otherwise = Left ("unexpected character in LH refinement: " ++ [c])
lexOperator [] = Right []

parseLhPred :: String -> Either String LhExpr
parseLhPred = parseLhExpr

parseLhExpr :: String -> Either String LhExpr
parseLhExpr raw = do
    toks <- lexLh raw
    (e, rest) <- pIff toks
    case rest of
        [] -> Right e
        _ -> Left ("unexpected trailing tokens in LH expr: " ++ show rest)

pIff :: [LTok] -> Either String (LhExpr, [LTok])
pIff toks = do
    (lhs, rest) <- pImp toks
    case rest of
        (LTOp "<=>" : rest') -> do
            (rhs, rest'') <- pIff rest'
            Right (LhBin "<=>" lhs rhs, rest'')
        _ -> Right (lhs, rest)

pImp :: [LTok] -> Either String (LhExpr, [LTok])
pImp toks = do
    (lhs, rest) <- pOr toks
    case rest of
        (LTOp "=>" : rest') -> do
            (rhs, rest'') <- pImp rest'
            Right (LhBin "=>" lhs rhs, rest'')
        _ -> Right (lhs, rest)

pOr :: [LTok] -> Either String (LhExpr, [LTok])
pOr toks = do
    (lhs, rest) <- pAnd toks
    case rest of
        (LTOp "||" : rest') -> do
            (rhs, rest'') <- pOr rest'
            Right (LhBin "||" lhs rhs, rest'')
        _ -> Right (lhs, rest)

pAnd :: [LTok] -> Either String (LhExpr, [LTok])
pAnd toks = do
    (lhs, rest) <- pNot toks
    case rest of
        (LTOp "&&" : rest') -> do
            (rhs, rest'') <- pAnd rest'
            Right (LhBin "&&" lhs rhs, rest'')
        _ -> Right (lhs, rest)

pNot :: [LTok] -> Either String (LhExpr, [LTok])
pNot (LTIdent "not" : rest) = do
    (e, rest') <- pNot rest
    Right (LhNot e, rest')
pNot toks = pCmp toks

pCmp :: [LTok] -> Either String (LhExpr, [LTok])
pCmp toks = do
    (firstE, rest0) <- pAdd toks
    collectChain firstE [] rest0
  where
    isCmpOp op = op `elem` ["==", "/=", "<", "<=", ">", ">="]
    collectChain prev acc (LTOp op : rest)
        | isCmpOp op = do
            (nextE, rest') <- pAdd rest
            collectChain nextE (acc ++ [(op, prev, nextE)]) rest'
    collectChain prev [] rest = Right (prev, rest)
    collectChain _ cmps rest =
        let terms = [LhBin op a b | (op, a, b) <- cmps]
         in Right (foldl1 (LhBin "&&") terms, rest)

pAdd :: [LTok] -> Either String (LhExpr, [LTok])
pAdd toks = pMul toks >>= go
  where
    go (lhs, LTOp "+" : rest) = do
        (rhs, rest') <- pMul rest
        go (LhBin "+" lhs rhs, rest')
    go (lhs, LTOp "-" : rest) = do
        (rhs, rest') <- pMul rest
        go (LhBin "-" lhs rhs, rest')
    go x = Right x

pMul :: [LTok] -> Either String (LhExpr, [LTok])
pMul toks = pUnary toks >>= go
  where
    go (lhs, LTOp "*" : rest) = do
        (rhs, rest') <- pUnary rest
        go (LhBin "*" lhs rhs, rest')
    go (lhs, LTOp "/" : rest) = do
        (rhs, rest') <- pUnary rest
        go (LhBin "/" lhs rhs, rest')
    go x = Right x

pUnary :: [LTok] -> Either String (LhExpr, [LTok])
pUnary (LTOp "-" : rest) = do
    (e, rest') <- pUnary rest
    Right (LhNeg e, rest')
pUnary (LTIdent "if" : rest) = do
    (c, r1) <- pIff rest
    case r1 of
        (LTIdent "then" : r2) -> do
            (t, r3) <- pIff r2
            case r3 of
                (LTIdent "else" : r4) -> do
                    (e, r5) <- pIff r4
                    Right (LhIf c t e, r5)
                _ -> Left "expected 'else' in LH refinement"
        _ -> Left "expected 'then' in LH refinement"
pUnary (LTIdent fn : rest)
    | fn `elem` ["len", "tlen", "length", "strLen"] = do
        (a, rest') <- pAtom rest
        Right (LhLen a, rest')
    | fn == "abs" = do
        (a, rest') <- pAtom rest
        Right (LhAbs a, rest')
    | fn == "min" = do
        (a, r1) <- pAtom rest
        (b, r2) <- pAtom r1
        Right (LhMin a b, r2)
    | fn == "max" = do
        (a, r1) <- pAtom rest
        (b, r2) <- pAtom r1
        Right (LhMax a b, r2)
pUnary toks = pAtom toks

pAtom :: [LTok] -> Either String (LhExpr, [LTok])
pAtom (LTInt n : rest) = Right (LhInt n, rest)
pAtom (LTReal r : rest) = Right (LhReal r, rest)
pAtom (LTStr s : rest) = Right (LhStr s, rest)
pAtom (LTIdent "True" : rest) = Right (LhBool True, rest)
pAtom (LTIdent "true" : rest) = Right (LhBool True, rest)
pAtom (LTIdent "False" : rest) = Right (LhBool False, rest)
pAtom (LTIdent "false" : rest) = Right (LhBool False, rest)
pAtom (LTIdent x : rest) = Right (LhVar x, rest)
pAtom (LTLParen : rest) = do
    (e, rest') <- pIff rest
    case rest' of
        (LTRParen : rest'') -> Right (e, rest'')
        _ -> Left "missing closing ')' in LH refinement"
pAtom toks = Left ("unexpected token in LH refinement: " ++ show (take 3 toks))

-- * Pretty-Printing & SMT-LIB2 Lowering

prettyLhExpr :: M.Map String String -> LhExpr -> String
prettyLhExpr env = go
  where
    go (LhVar x) = M.findWithDefault x x env
    go (LhInt n) = show n
    go (LhReal r) = show (fromRational r :: Double)
    go (LhStr s) = show s
    go (LhBool b) = if b then "True" else "False"
    go (LhNot e) = "not (" ++ go e ++ ")"
    go (LhNeg e) = "-" ++ go e
    go (LhAbs e) = "abs(" ++ go e ++ ")"
    go (LhLen e) = "length(" ++ go e ++ ")"
    go (LhMin a b) = "min(" ++ go a ++ ", " ++ go b ++ ")"
    go (LhMax a b) = "max(" ++ go a ++ ", " ++ go b ++ ")"
    go (LhIf c t e) = "if " ++ go c ++ " then " ++ go t ++ " else " ++ go e
    go (LhBin op a b)
        | op `elem` ["&&", "||", "=>", "<=>"] = go a ++ " " ++ op ++ " " ++ go b
        | op `elem` ["==", "/=", "<", "<=", ">", ">="] =
            go a ++ " " ++ op ++ " " ++ go b
        | otherwise = "(" ++ go a ++ " " ++ op ++ " " ++ go b ++ ")"

-- | Lower an 'LhExpr' to SMT-LIB2 under a binder environment.
lhExprToSmt ::
    M.Map String (SmtSort, String) -> LhExpr -> Maybe (SmtSort, String)
lhExprToSmt env = go
  where
    go (LhVar x) = M.lookup x env
    go (LhInt n) = Just (SInt Nothing, renderIntLit n)
    go (LhReal r) = Just (SReal, renderRational r)
    go (LhStr s) = Just (SString, "\"" ++ escapeStr s ++ "\"")
    go (LhBool b) = Just (SBool, if b then "true" else "false")
    go (LhNot e) = do
        (_, te) <- go e
        Just (SBool, "(not " ++ te ++ ")")
    go (LhNeg e) = do
        (se, te) <- go e
        Just (se, "(- " ++ te ++ ")")
    go (LhAbs e) = do
        (se, te) <- go e
        let smt = case se of
                SReal -> "(ite (< " ++ te ++ " 0.0) (- " ++ te ++ ") " ++ te ++ ")"
                _ -> "(abs " ++ te ++ ")"
        Just (se, smt)
    go (LhLen e) = do
        (_, te) <- go e
        Just (SInt Nothing, "(str.len " ++ te ++ ")")
    go (LhMin a b) = do
        (sa, ta) <- go a
        (sb, tb) <- go b
        let (s, ta', tb') = unifyArith (sa, ta) (sb, tb)
        Just (s, "(ite (<= " ++ ta' ++ " " ++ tb' ++ ") " ++ ta' ++ " " ++ tb' ++ ")")
    go (LhMax a b) = do
        (sa, ta) <- go a
        (sb, tb) <- go b
        let (s, ta', tb') = unifyArith (sa, ta) (sb, tb)
        Just (s, "(ite (>= " ++ ta' ++ " " ++ tb' ++ ") " ++ ta' ++ " " ++ tb' ++ ")")
    go (LhIf c t e) = do
        (_, tc) <- go c
        (st, tt) <- go t
        (se, te) <- go e
        let (s, tt', te') = unifyArith (st, tt) (se, te)
        Just (s, "(ite " ++ tc ++ " " ++ tt' ++ " " ++ te' ++ ")")
    go (LhBin op a b)
        | op == "&&" = do
            (_, ta) <- go a
            (_, tb) <- go b
            Just (SBool, "(and " ++ ta ++ " " ++ tb ++ ")")
        | op == "||" = do
            (_, ta) <- go a
            (_, tb) <- go b
            Just (SBool, "(or " ++ ta ++ " " ++ tb ++ ")")
        | op == "=>" = do
            (_, ta) <- go a
            (_, tb) <- go b
            Just (SBool, "(=> " ++ ta ++ " " ++ tb ++ ")")
        | op == "<=>" = do
            (_, ta) <- go a
            (_, tb) <- go b
            Just (SBool, "(= " ++ ta ++ " " ++ tb ++ ")")
        | op `elem` ["==", "/=", "<", "<=", ">", ">="] = do
            (sa, ta) <- go a
            (sb, tb) <- go b
            let (_, ta', tb') = unifyArith (sa, ta) (sb, tb)
                smt = case op of
                    "==" -> "(= " ++ ta' ++ " " ++ tb' ++ ")"
                    "/=" -> "(not (= " ++ ta' ++ " " ++ tb' ++ "))"
                    _ -> "(" ++ op ++ " " ++ ta' ++ " " ++ tb' ++ ")"
            Just (SBool, smt)
        | op `elem` ["+", "-", "*"] = do
            (sa, ta) <- go a
            (sb, tb) <- go b
            let (s, ta', tb') = unifyArith (sa, ta) (sb, tb)
            Just (s, "(" ++ op ++ " " ++ ta' ++ " " ++ tb' ++ ")")
        | op == "/" = do
            (sa, ta) <- go a
            (sb, tb) <- go b
            Just (SReal, "(/ " ++ toRealTerm sa ta ++ " " ++ toRealTerm sb tb ++ ")")
        | otherwise = Nothing

trim :: String -> String
trim = dropWhileEnd isSpace . dropWhile isSpace

collapseSpaces :: String -> String
collapseSpaces = unwords . words
