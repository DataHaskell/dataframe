{-# LANGUAGE OverloadedStrings #-}

-- | GHC Core-to-Core plugin that verifies 'TypedDataFrame' pipelines with Z3.
module DataFrame.Verify.Plugin (
    plugin,
) where

import Control.Monad (forM, unless, when)
import qualified Data.Bifunctor as Bifunctor
import qualified Data.ByteString.Char8 as BS
import Data.Char (isAlphaNum)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.List (intercalate, nub)
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, listToMaybe, mapMaybe, maybeToList)
import Data.Ratio ((%))
import qualified Data.Set as S
import Data.Word (Word16, Word32, Word64, Word8)

import GHC.Core.TyCo.Rep (Type (..), scaledThing)
import GHC.Plugins
import GHC.Types.Tickish (GenTickish (SourceNote))
import GHC.Types.TypeEnv (typeEnvIds)
import GHC.Unit.External (eps_PTE)
import GHC.Unit.Home.ModInfo (eltsHpt, hm_details)
import GHC.Unit.Module.ModDetails (md_types)

import DataFrame.Verify.Liquid
import DataFrame.Verify.SMT

-- Plugin configuration & registration

data VerifyConfig = VerifyConfig
    { vcDebug :: Bool
    , vcFpExact :: Bool
    , vcJson :: Bool
    , vcAllowLhAssume :: Bool
    }
    deriving (Eq, Show)

plugin :: Plugin
plugin =
    defaultPlugin
        { installCoreToDos = install
        , pluginRecompile = purePlugin
        }

install :: [CommandLineOption] -> [CoreToDo] -> CoreM [CoreToDo]
install opts todos =
    let cfg =
            VerifyConfig
                { vcDebug = "debug" `elem` opts
                , vcFpExact = "fp-exact" `elem` opts
                , vcJson = "json" `elem` opts
                , vcAllowLhAssume = "allow-lh-assume" `elem` opts
                }
     in pure (CoreDoPluginPass "DataFrame.Verify" (verifyModule cfg) : todos)

-- Schema representation extracted directly from GHC Core

data LoadedSchema = LoadedSchema
    { lsName :: String
    , lsCols :: [(String, SmtSort)]
    , lsRules :: [(String, CoreExpr)]
    }

-- Symbolic execution state (SSA)

data SymState = SymState
    { stVars :: [SmtVar]
    , stFuns :: [SmtFunDecl]
    , stColMap :: M.Map String (String, SmtSort)
    , stNullFlag :: M.Map String String
    -- ^ Nullable columns (e.g. 'leftJoin'): colName -> isJust SSA var.
    , stAsserts :: [String]
    , stObligs :: [(String, String, [String], String)]
    -- ^ (category, description, asserts snapshot, SMT-LIB2 obligation).
    , stFresh :: Int
    , stDerived :: M.Map String String
    , stVarLabels :: M.Map String String
    -- ^ Internal SSA var -> human-readable label for counterexamples
    }
    deriving (Show)

initStateFromSchema ::
    VerifyConfig -> LhEnv -> M.Map Var CoreExpr -> LoadedSchema -> SymState
initStateFromSchema cfg lhEnv topExprs spec =
    let vars = [SmtVar (c ++ "_0") s | (c, s) <- lsCols spec]
        colMap = M.fromList [(c, (c ++ "_0", s)) | (c, s) <- lsCols spec]
        labels = M.fromList [(c ++ "_0", c) | (c, _) <- lsCols spec]
        typeAxioms =
            concat
                [ case s of
                    SInt (Just (lo, hi)) ->
                        [ "(and (<= "
                            ++ renderIntLit lo
                            ++ " "
                            ++ v
                            ++ ") (<= "
                            ++ v
                            ++ " "
                            ++ renderIntLit hi
                            ++ "))"
                        ]
                    SFloat32 ->
                        ["(and (not (fp.isNaN " ++ v ++ ")) (not (fp.isInfinite " ++ v ++ ")))"]
                    SFloat64 ->
                        ["(and (not (fp.isNaN " ++ v ++ ")) (not (fp.isInfinite " ++ v ++ ")))"]
                    _ -> []
                | SmtVar v s <- vars
                ]
        st0 =
            SymState
                { stVars = vars
                , stFuns = []
                , stColMap = colMap
                , stNullFlag = M.empty
                , stAsserts = typeAxioms
                , stObligs = []
                , stFresh = 1
                , stDerived = M.empty
                , stVarLabels = labels
                }
     in foldl addInputRule st0 (lsRules spec)
  where
    addInputRule st (_, ruleExpr) =
        case coreToSmt cfg lhEnv M.empty topExprs (stColMap st) ruleExpr of
            Just te -> addFilter (teSmt te) (addExprSideEffects te st)
            Nothing -> st

addColDef ::
    String -> String -> SmtSort -> String -> String -> SymState -> SymState
addColDef tag colName sort smtExpr prettyExpr st =
    let idx = stFresh st
        vName = colName ++ "_" ++ show idx
        eqAssert = "(= " ++ vName ++ " " ++ smtExpr ++ ")"
        lbl = colName ++ " (" ++ tag ++ ")"
     in st
            { stVars = stVars st ++ [SmtVar vName sort]
            , stColMap = M.insert colName (vName, sort) (stColMap st)
            , stNullFlag = M.delete colName (stNullFlag st)
            , stAsserts = stAsserts st ++ [eqAssert]
            , stFresh = idx + 1
            , stDerived = M.insert colName prettyExpr (stDerived st)
            , stVarLabels = M.insert vName lbl (stVarLabels st)
            }

addFilter :: String -> SymState -> SymState
addFilter smtPred st = st{stAsserts = stAsserts st ++ [smtPred]}

addObligs :: [(String, String, String)] -> SymState -> SymState
addObligs obs st =
    let snap = stAsserts st
     in st{stObligs = stObligs st ++ [(c, d, snap, ob) | (c, d, ob) <- obs]}

addExprSideEffects :: TranslatedExpr -> SymState -> SymState
addExprSideEffects te st =
    let stWithUdfs =
            st
                { stFuns = nub (stFuns st ++ teFuns te)
                , stAsserts = stAsserts st ++ teAxioms te
                }
     in addObligs (teObligs te) stWithUdfs

-- | Prefix SSA vars in a SymState so two states join without collisions.
prefixSymState :: String -> SymState -> SymState
prefixSymState pfx st =
    let renameVar v = pfx ++ v
        varSet = S.fromList (map svName (stVars st))
        renSmt = renameSmtTokens varSet pfx
     in st
            { stVars = [SmtVar (renameVar (svName v)) (svSort v) | v <- stVars st]
            , stColMap = M.map (Bifunctor.first renameVar) (stColMap st)
            , stNullFlag = M.map renameVar (stNullFlag st)
            , stAsserts = map renSmt (stAsserts st)
            , stObligs = [(c, d, map renSmt pre, renSmt ob) | (c, d, pre, ob) <- stObligs st]
            , stVarLabels = M.mapKeys renameVar (M.map ("right." ++) (stVarLabels st))
            }

-- | Token-safe identifier renaming inside SMT-LIB2 S-expressions.
renameSmtTokens :: S.Set String -> String -> String -> String
renameSmtTokens varSet pfx = go
  where
    go [] = []
    go ('"' : rest) =
        let (str, after) = span (/= '"') rest
         in case after of
                ('"' : after') -> '"' : str ++ "\"" ++ go after'
                _ -> '"' : str
    go (c : cs)
        | isIdentStart c =
            let (tok, rest) = span isIdentChar (c : cs)
                tok' = if S.member tok varSet then pfx ++ tok else tok
             in tok' ++ go rest
        | otherwise = c : go cs

    isIdentStart ch = isAlphaNum ch || ch == '_'
    isIdentChar ch = isAlphaNum ch || ch == '_'

-- Verification failure representation

data VerifyFailure = VerifyFailure
    { vfFunc :: String
    , vfSpan :: Maybe String
    , vfSchema :: String
    , vfColumn :: String
    , vfRequired :: String
    , vfDerived :: Maybe String
    , vfModel :: [(String, String)]
    , vfNote :: Maybe String
    }

formatRealSrcSpan :: RealSrcSpan -> String
formatRealSrcSpan r =
    unpackFS (srcSpanFile r)
        ++ ":"
        ++ show (srcSpanStartLine r)
        ++ ":"
        ++ show (srcSpanStartCol r)

formatSrcSpan :: SrcSpan -> Maybe String
formatSrcSpan (RealSrcSpan r _) = Just (formatRealSrcSpan r)
formatSrcSpan _ = Nothing

-- Module-level pass

verifyModule :: VerifyConfig -> ModGuts -> CoreM ModGuts
verifyModule cfg guts = do
    let allBinds = flattenBinds (mg_binds guts)
        topExprs = M.fromList allBinds
    importedSchemas <- collectImportedSchemas cfg
    let localSchemas = collectSchemas cfg allBinds
        schemas = M.union localSchemas importedSchemas
    when (vcDebug cfg) $
        putMsg
            ( text
                ( "DataFrame.Verify: loaded schemas = "
                    ++ show (M.keys schemas)
                    ++ " cfg="
                    ++ show cfg
                )
            )
    if M.null schemas
        then pure guts
        else do
            let schemaExprs = [e | s <- M.elems schemas, (_, e) <- lsRules s]
                referencedVars =
                    S.toList $
                        S.unions (map collectExprVars (map snd allBinds ++ schemaExprs))
            lhEnv <- collectLhContracts (vcAllowLhAssume cfg) referencedVars
            results <- mapM (verifyBind cfg lhEnv schemas topExprs) allBinds
            let verifiedFns = [fn | (Just fn, []) <- results]
                failures = concatMap snd results
            unless (null failures) $ do
                let doc = if vcJson cfg then renderFailuresJson failures else renderFailures failures
                liftIO $ throwGhcExceptionIO (PprProgramError "DataFrame.Verify" doc)
            when (vcJson cfg && not (null verifiedFns)) $
                putMsg (renderVerifiedJson verifiedFns)
            pure guts

collectExprVars :: CoreExpr -> S.Set Var
collectExprVars = go
  where
    go (Var v) = S.singleton v
    go (Lit _) = S.empty
    go (App f a) = S.union (go f) (go a)
    go (Lam _ e) = go e
    go (Let (NonRec _ r) b) = S.union (go r) (go b)
    go (Let (Rec ps) b) = foldr (\(_, r) acc -> S.union (go r) acc) (go b) ps
    go (Case s _ _ alts) = foldr (\(Alt _ _ r) acc -> S.union (go r) acc) (go s) alts
    go (Cast e _) = go e
    go (Tick _ e) = go e
    go (Type _) = S.empty
    go (Coercion _) = S.empty

-- | Discover refined schemas from imported modules via @.hi@ unfoldings.
collectImportedSchemas :: VerifyConfig -> CoreM (M.Map String LoadedSchema)
collectImportedSchemas cfg = do
    hscEnv <- getHscEnv
    eps <- liftIO (hscEPS hscEnv)
    let homeIds = concatMap (typeEnvIds . md_types . hm_details) (eltsHpt (hsc_HPT hscEnv))
        extIds = typeEnvIds (eps_PTE eps)
        allIds = homeIds ++ extIds
    pure $
        M.fromList
            [ (sName, LoadedSchema sName cols (extractRuleList rhs))
            | v <- allIds
            , Just (sName, cols) <- [matchRulesListType cfg (idType v)]
            , Just rhs <- [maybeUnfoldingTemplate (realIdUnfolding v)]
            ]

collectSchemas :: VerifyConfig -> [(Var, CoreExpr)] -> M.Map String LoadedSchema
collectSchemas cfg binds =
    M.fromList
        [ (lsName s, s)
        | (bndr, rhs) <- binds
        , Just (sName, cols) <- [matchRulesListType cfg (idType bndr)]
        , let rules = extractRuleList rhs
              s = LoadedSchema sName cols rules
        ]

matchRulesListType ::
    VerifyConfig -> Type -> Maybe (String, [(String, SmtSort)])
matchRulesListType cfg ty = case splitTyConApp_maybe (dropForAlls ty) of
    Just (listTc, [elemTy])
        | listTc == listTyCon -> matchRuleElemType cfg elemTy
    _ -> Nothing

matchRuleElemType :: VerifyConfig -> Type -> Maybe (String, [(String, SmtSort)])
matchRuleElemType cfg ty = case ty of
    TyConApp synTc [schemaArg]
        | occNameString (getOccName synTc) == "Rule" -> extractSchemaSyn cfg schemaArg
    _ -> case splitTyConApp_maybe ty of
        Just (_, [_, texprTy]) -> case splitTyConApp_maybe texprTy of
            Just (tc, [schemaArg, _])
                | occNameString (getOccName tc) == "TExpr" -> extractSchemaSyn cfg schemaArg
            _ -> Nothing
        _ -> Nothing

extractSchemaSyn :: VerifyConfig -> Type -> Maybe (String, [(String, SmtSort)])
extractSchemaSyn cfg ty = case ty of
    TyConApp synTc []
        | isTypeSynonymTyCon synTc ->
            let sName = occNameString (getOccName synTc)
                cols = extractSchemaCols cfg (expandTypeSynonyms ty)
             in Just (sName, cols)
    _ -> Nothing

extractSchemaCols :: VerifyConfig -> Type -> [(String, SmtSort)]
extractSchemaCols cfg ty = case splitTyConApp_maybe ty of
    Just (tc, [_, pairTy, restTy])
        | occNameString (getOccName tc) == ":" ->
            case extractColPair cfg pairTy of
                Just p -> p : extractSchemaCols cfg restTy
                Nothing -> extractSchemaCols cfg restTy
    _ -> []

extractColPair :: VerifyConfig -> Type -> Maybe (String, SmtSort)
extractColPair cfg ty = case splitTyConApp_maybe ty of
    Just (_, [_, _, symTy, colTy]) -> do
        fs <- isStrLitTy symTy
        Just (unpackFS fs, ghcTypeToSort cfg colTy)
    _ -> Nothing

-- | Extract a promoted list of type-level Symbols @'["k1", "k2"]@.
extractSymbolList :: Type -> [String]
extractSymbolList ty = case splitTyConApp_maybe (expandTypeSynonyms ty) of
    Just (tc, [_, symTy, restTy])
        | occNameString (getOccName tc) == ":" ->
            case isStrLitTy symTy of
                Just fs -> unpackFS fs : extractSymbolList restTy
                Nothing -> extractSymbolList restTy
    _ -> []

extractRuleList :: CoreExpr -> [(String, CoreExpr)]
extractRuleList = go (16 :: Int) M.empty
  where
    go 0 _ _ = []
    go fuel env expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        Let (Rec pairs) body -> go fuel (foldr (uncurry M.insert) env pairs) body
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env rhs
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    let valArgs =
                            [ a
                            | a <- allArgs
                            , not (isTypeArg a)
                            , not (isCoArg a)
                            , not (isPredTy (exprType a))
                            ]
                     in case valArgs of
                            [pairExpr, restExpr] ->
                                maybe id (:) (extractRulePair env pairExpr) (go fuel env restExpr)
                            _ -> []
                | occNameString (getOccName con) == "build" ->
                    let valArgs =
                            [ a
                            | a <- allArgs
                            , not (isTypeArg a)
                            , not (isCoArg a)
                            , not (isPredTy (exprType a))
                            ]
                     in case valArgs of
                            [builderLam] ->
                                let (bs, body) = collectBinders (peel builderLam)
                                    valBs = [b | b <- bs, not (isTyVar b)]
                                 in case valBs of
                                        (cVar : _) -> goBuild env cVar body
                                        _ -> []
                            _ -> []
            _ -> []

    goBuild env cVar expr = case peel expr of
        Let (NonRec v rhs) body -> goBuild (M.insert v rhs env) cVar body
        Let (Rec pairs) body -> goBuild (foldr (uncurry M.insert) env pairs) cVar body
        e -> case collectArgsPeeling e of
            (Var f, allArgs)
                | f == cVar ->
                    let valArgs =
                            [ a
                            | a <- allArgs
                            , not (isTypeArg a)
                            , not (isCoArg a)
                            , not (isPredTy (exprType a))
                            ]
                     in case valArgs of
                            [pairExpr, restExpr] ->
                                maybe id (:) (extractRulePair env pairExpr) (goBuild env cVar restExpr)
                            _ -> []
            _ -> []

extractRulePair :: M.Map Var CoreExpr -> CoreExpr -> Maybe (String, CoreExpr)
extractRulePair = go (12 :: Int)
  where
    go 0 _ _ = Nothing
    go fuel env expr = case peel expr of
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env rhs
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == "(,)" ->
                    let valArgs =
                            [ a
                            | a <- allArgs
                            , not (isTypeArg a)
                            , not (isCoArg a)
                            , not (isPredTy (exprType a))
                            ]
                     in case valArgs of
                            [originExpr, predExpr] ->
                                Just (fromMaybe "rule" (extractStringLit env originExpr), wrapEnv env predExpr)
                            _ -> Nothing
            _ -> Nothing

wrapEnv :: M.Map Var CoreExpr -> CoreExpr -> CoreExpr
wrapEnv env body = foldr (\(v, r) acc -> Let (NonRec v r) acc) body (M.toList env)

extractStringLit :: M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractStringLit = go (16 :: Int)
  where
    go 0 _ _ = Nothing
    go fuel env e = case peel e of
        Lit (LitString bs) -> Just (BS.unpack bs)
        Lam _ body -> go (fuel - 1) env body
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env rhs
        app -> case collectArgsPeeling app of
            (Var f, allArgs)
                | occNameString (getOccName f)
                    `elem` [ "pack"
                           , "build"
                           , "unpackCString#"
                           , "unpackCStringAscii#"
                           , "unpackCStringUtf8#"
                           , "unpackFoldrCString#"
                           , "unpackFoldrCStringUtf8#"
                           , "fromString"
                           ] ->
                    let valArgs =
                            [ a
                            | a <- allArgs
                            , not (isTypeArg a)
                            , not (isCoArg a)
                            , not (isPredTy (exprType a))
                            ]
                     in case valArgs of
                            (a : _) -> go (fuel - 1) env a
                            _ -> Nothing
            _ -> Nothing

-- Verifying a single top-level binding (FAIL-CLOSED)

verifyBind ::
    VerifyConfig ->
    LhEnv ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    (Var, CoreExpr) ->
    CoreM (Maybe String, [VerifyFailure])
verifyBind cfg lhEnv schemas topExprs (bndr, rhs) = do
    let fnName = occNameString (getOccName bndr)
        fnSpan = formatSrcSpan (getSrcSpan bndr)
        fnTy = idType bndr
        (_, retTy) = splitFunTys (dropForAlls fnTy)
        mRetSchema = lookupSchemaType schemas retTy
    when (vcDebug cfg) $
        putMsg
            (text ("  bind " ++ fnName ++ " -> retSchema=" ++ show (fmap lsName mRetSchema)))
    case mRetSchema of
        Nothing -> pure (Nothing, [])
        Just retSpec -> do
            let (lams, body) = collectBinders rhs
                valLams = [v | v <- lams, not (isTyVar v)]
                localVars = S.fromList valLams
                initDfEnv =
                    M.fromList
                        [ (v, initStateFromSchema cfg lhEnv topExprs sp)
                        | v <- valLams
                        , Just sp <- [lookupSchemaType schemas (idType v)]
                        ]
            (mSt, callFailures) <-
                execDF cfg lhEnv schemas topExprs localVars initDfEnv M.empty fnName fnSpan body
            when (vcDebug cfg) $
                putMsg
                    ( text
                        ( "    initDfEnv="
                            ++ show (M.size initDfEnv)
                            ++ " mSt="
                            ++ show (fmap stColMap mSt)
                        )
                    )
            case mSt of
                Nothing ->
                    pure
                        ( Just fnName
                        , if not (null callFailures)
                            then callFailures
                            else
                                [ VerifyFailure
                                    { vfFunc = fnName
                                    , vfSpan = fnSpan
                                    , vfSchema = lsName retSpec
                                    , vfColumn = "<pipeline>"
                                    , vfRequired = "statically verifiable pipeline producing " ++ lsName retSpec
                                    , vfDerived = Nothing
                                    , vfModel = []
                                    , vfNote =
                                        Just
                                            "Pipeline uses an unsupported operation or unverified producer (e.g. unsafeFreeze). Validate at runtime with 'validate' or mark explicitly with 'assumeVerified'."
                                    }
                                ]
                        )
                Just finalSt -> do
                    retFailures <-
                        checkStateAgainstSchema cfg lhEnv topExprs fnName fnSpan retSpec finalSt
                    pure (Just fnName, callFailures ++ retFailures)

-- Recognizing TypedDataFrame <Schema> and column types

lookupSchemaType :: M.Map String LoadedSchema -> Type -> Maybe LoadedSchema
lookupSchemaType schemas ty = case snd (splitForAllTyCoVars ty) of
    TyConApp tc [arg]
        | occNameString (getOccName tc) `elem` ["TypedDataFrame", "TypedLazyDataFrame"] ->
            case arg of
                TyConApp synTc []
                    | isTypeSynonymTyCon synTc ->
                        M.lookup (occNameString (getOccName synTc)) schemas
                _ -> Nothing
    _ -> Nothing

exprResultSort :: VerifyConfig -> CoreExpr -> SmtSort
exprResultSort cfg e = case splitTyConApp_maybe (exprType e) of
    Just (tc, [_, aTy]) | occNameString (getOccName tc) == "TExpr" -> ghcTypeToSort cfg aTy
    Just (tc, [aTy]) | occNameString (getOccName tc) == "Expr" -> ghcTypeToSort cfg aTy
    _ -> ghcTypeToSort cfg (exprType e)

ghcTypeToSort :: VerifyConfig -> Type -> SmtSort
ghcTypeToSort = ghcTypeToSortFuel 8

ghcTypeToSortFuel :: Int -> VerifyConfig -> Type -> SmtSort
ghcTypeToSortFuel 0 _ _ = SOpaque "Sort_Opaque"
ghcTypeToSortFuel fuel cfg ty = case splitTyConApp_maybe ty of
    Just (tc, [inner])
        | occNameString (getOccName tc) == "Maybe" ->
            ghcTypeToSortFuel (fuel - 1) cfg inner
    Just (tc, args) -> case occNameString (getOccName tc) of
        "Double" -> if vcFpExact cfg then SFloat64 else SReal
        "Float" -> if vcFpExact cfg then SFloat32 else SReal
        "Integer" -> SInt Nothing
        "Int" -> SInt (Just (fromIntegral (minBound :: Int), fromIntegral (maxBound :: Int)))
        "Int8" ->
            SInt (Just (fromIntegral (minBound :: Int8), fromIntegral (maxBound :: Int8)))
        "Int16" ->
            SInt (Just (fromIntegral (minBound :: Int16), fromIntegral (maxBound :: Int16)))
        "Int32" ->
            SInt (Just (fromIntegral (minBound :: Int32), fromIntegral (maxBound :: Int32)))
        "Int64" ->
            SInt (Just (fromIntegral (minBound :: Int64), fromIntegral (maxBound :: Int64)))
        "Word" -> SInt (Just (0, fromIntegral (maxBound :: Word)))
        "Word8" -> SInt (Just (0, fromIntegral (maxBound :: Word8)))
        "Word16" -> SInt (Just (0, fromIntegral (maxBound :: Word16)))
        "Word32" -> SInt (Just (0, fromIntegral (maxBound :: Word32)))
        "Word64" -> SInt (Just (0, fromIntegral (maxBound :: Word64)))
        "Day" -> SInt Nothing
        "Text" -> SString
        "Bool" -> SBool
        other
            | isNewTyCon tc -> ghcTypeToSortFuel (fuel - 1) cfg (newTyConInstRhs tc args)
            | otherwise -> SOpaque ("Sort_" ++ filter isAlphaNum other)
    Nothing -> SOpaque "Sort_Opaque"

-- Symbolic execution of TypedDataFrame pipelines in Core

execDF ::
    VerifyConfig ->
    LhEnv ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan expr = case expr of
    Tick (SourceNote r _) inner ->
        execDF
            cfg
            lhEnv
            schemas
            topExprs
            localVars
            dfEnv
            exprEnv
            fnName
            (Just (formatRealSrcSpan r))
            inner
    Tick _ inner ->
        execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan inner
    Cast inner _ ->
        execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan inner
    Var v -> pure (M.lookup v dfEnv, [])
    Let (NonRec v rhs) body -> do
        (mSt, fs1) <-
            execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan rhs
        let dfEnv' = maybe dfEnv (\st -> M.insert v st dfEnv) mSt
            exprEnv' = M.insert v rhs exprEnv
            localVars' = S.insert v localVars
        (res, fs2) <-
            execDF cfg lhEnv schemas topExprs localVars' dfEnv' exprEnv' fnName mSpan body
        pure (res, fs1 ++ fs2)
    Let (Rec pairs) body -> do
        let exprEnv' = foldr (\(v, r) m -> M.insert v r m) exprEnv pairs
            localVars' = foldr (\(v, _) s -> S.insert v s) localVars pairs
        execDF cfg lhEnv schemas topExprs localVars' dfEnv exprEnv' fnName mSpan body
    Case scrut caseBndr _ alts -> do
        (mScrutSt, fs1) <-
            execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan scrut
        let dfEnv0 = maybe dfEnv (\st -> M.insert caseBndr st dfEnv) mScrutSt
            localVars0 = S.insert caseBndr localVars
        case alts of
            [Alt DEFAULT [] rhs] -> do
                (res, fs2) <-
                    execDF cfg lhEnv schemas topExprs localVars0 dfEnv0 exprEnv fnName mSpan rhs
                pure (res, fs1 ++ fs2)
            [Alt _ [v] rhs] -> do
                let dfEnv' = maybe dfEnv0 (\st -> M.insert v st dfEnv0) mScrutSt
                    localVars' = S.insert v localVars0
                (res, fs2) <-
                    execDF cfg lhEnv schemas topExprs localVars' dfEnv' exprEnv fnName mSpan rhs
                pure (res, fs1 ++ fs2)
            _ -> pure (Nothing, fs1)
    appExpr -> do
        let (hd, allArgs) = collectArgsPeeling appExpr
            tyArgs = [t | Type t <- allArgs]
            valArgs =
                [ a
                | a <- allArgs
                , not (isTypeArg a)
                , not (isCoArg a)
                , not (isPredTy (exprType a))
                ]
        case peel hd of
            Var f ->
                let fName = occNameString (getOccName f)
                 in case (fName, valArgs) of
                        (op, [x, g])
                            | op `elem` ["&", "|>"] ->
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan (App g x)
                        ("$", [g, x]) ->
                            execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan (App g x)
                        ("filter", [predExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case mSt of
                                Nothing -> pure (Nothing, fs)
                                Just st ->
                                    case coreToSmt cfg lhEnv exprEnv topExprs (stColMap st) predExpr of
                                        Just te -> do
                                            let st' = addFilter (teSmt te) (addExprSideEffects te st)
                                            -- Warn on dead filters.
                                            satRes <- liftIO (checkSatWithFuns (stFuns st') (stVars st') (stAsserts st'))
                                            when (satRes == Proven) $
                                                putMsg $
                                                    if vcJson cfg
                                                        then
                                                            renderWarningJson
                                                                fnName
                                                                mSpan
                                                                (tePretty te)
                                                                "filter is unsatisfiable (always returns 0 rows)"
                                                        else
                                                            text $
                                                                maybe "" (++ ": ") mSpan
                                                                    ++ "Warning [DataFrame.Verify]: filter ("
                                                                    ++ tePretty te
                                                                    ++ ") in '"
                                                                    ++ fnName
                                                                    ++ "' is unsatisfiable (always returns 0 rows)."
                                            pure (Just st', fs)
                                        Nothing ->
                                            let udfReason = diagnoseUdfFailure cfg lhEnv exprEnv topExprs predExpr
                                                defReason = "Filter predicate contains an unsupported expression (fail-closed)."
                                             in pure
                                                    ( Nothing
                                                    , fs
                                                        ++ [ VerifyFailure
                                                                { vfFunc = fnName
                                                                , vfSpan = mSpan
                                                                , vfSchema = "<filter>"
                                                                , vfColumn = "<filter>"
                                                                , vfRequired = "translatable filter predicate"
                                                                , vfDerived = Nothing
                                                                , vfModel = []
                                                                , vfNote = Just (fromMaybe defReason udfReason)
                                                                }
                                                           ]
                                                    )
                        ("replaceColumn", [valExpr, dfExpr]) ->
                            execColWrite
                                cfg
                                lhEnv
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "updated"
                                tyArgs
                                valExpr
                                dfExpr
                        ("derive", [valExpr, dfExpr]) ->
                            execColWrite
                                cfg
                                lhEnv
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "derived"
                                tyArgs
                                valExpr
                                dfExpr
                        -- innerJoin @keys leftDf rightDf
                        ("innerJoin", [leftExpr, rightExpr]) -> do
                            (mL, fsL) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
                            (mR, fsR) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
                            let keys = case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> []
                            case (mL, mR) of
                                (Just stL, Just stR) -> do
                                    let pfx = "r" ++ show (stFresh stL) ++ "_"
                                        stR' = prefixSymState pfx stR
                                        keyEqs =
                                            [ "(= " ++ vL ++ " " ++ vR ++ ")"
                                            | k <- keys
                                            , Just (vL, _) <- [M.lookup k (stColMap stL)]
                                            , Just (vR, _) <- [M.lookup k (stColMap stR')]
                                            ]
                                        -- Prefix colliding right cols.
                                        rightExtra =
                                            M.fromList
                                                [ (if M.member c (stColMap stL) then "right_" ++ c else c, val)
                                                | (c, val) <- M.toList (stColMap stR')
                                                , c `notElem` keys
                                                ]
                                        joined =
                                            SymState
                                                { stVars = stVars stL ++ stVars stR'
                                                , stFuns = nub (stFuns stL ++ stFuns stR')
                                                , stColMap = M.union (stColMap stL) rightExtra
                                                , stNullFlag = M.union (stNullFlag stL) (stNullFlag stR')
                                                , stAsserts = stAsserts stL ++ stAsserts stR' ++ keyEqs
                                                , stObligs = stObligs stL ++ stObligs stR'
                                                , stFresh = stFresh stL + stFresh stR + 1
                                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                                , stVarLabels = M.union (stVarLabels stL) (stVarLabels stR')
                                                }
                                    pure (Just joined, fsL ++ fsR)
                                _ -> pure (Nothing, fsL ++ fsR)
                        -- leftJoin @keys leftDf rightDf
                        ("leftJoin", [leftExpr, rightExpr]) -> do
                            (mL, fsL) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
                            (mR, fsR) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
                            let keys = case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> []
                            case (mL, mR) of
                                (Just stL, Just stR) -> do
                                    let idx = stFresh stL
                                        pfx = "r" ++ show idx ++ "_"
                                        matchVar = "matched_" ++ show idx
                                        stR' = prefixSymState pfx stR
                                        qualify a = "(=> " ++ matchVar ++ " " ++ a ++ ")"
                                        keyEqs =
                                            [ qualify ("(= " ++ vL ++ " " ++ vR ++ ")")
                                            | k <- keys
                                            , Just (vL, _) <- [M.lookup k (stColMap stL)]
                                            , Just (vR, _) <- [M.lookup k (stColMap stR')]
                                            ]
                                        rightNonKeys =
                                            [ (if M.member c (stColMap stL) then "right_" ++ c else c, val)
                                            | (c, val) <- M.toList (stColMap stR')
                                            , c `notElem` keys
                                            ]
                                        newNullFlags = M.fromList [(c, matchVar) | (c, _) <- rightNonKeys]
                                        joined =
                                            SymState
                                                { stVars = stVars stL ++ [SmtVar matchVar SBool] ++ stVars stR'
                                                , stFuns = nub (stFuns stL ++ stFuns stR')
                                                , stColMap = M.union (stColMap stL) (M.fromList rightNonKeys)
                                                , stNullFlag = M.union (stNullFlag stL) newNullFlags
                                                , stAsserts = stAsserts stL ++ map qualify (stAsserts stR') ++ keyEqs
                                                , stObligs = stObligs stL ++ stObligs stR'
                                                , stFresh = idx + stFresh stR + 1
                                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                                , stVarLabels =
                                                    M.insert matchVar "leftJoin matched" $
                                                        M.union (stVarLabels stL) (stVarLabels stR')
                                                }
                                    pure (Just joined, fsL ++ fsR)
                                _ -> pure (Nothing, fsL ++ fsR)
                        -- filterJust @"col": asserts Just (unlocks right).
                        ("filterJust", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let mCol = case mapMaybe isStrLitTy tyArgs of (s : _) -> Just (unpackFS s); [] -> Nothing
                            case (mSt, mCol) of
                                (Just st, Just colName) ->
                                    case M.lookup colName (stNullFlag st) of
                                        Just flagVar ->
                                            pure
                                                (Just (addFilter flagVar st{stNullFlag = M.delete colName (stNullFlag st)}), fs)
                                        Nothing -> pure (Just st, fs)
                                _ -> pure (mSt, fs)
                        -- impute @"col" def df: ite isJust col_old def.
                        ("impute", [defExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let mCol = case mapMaybe isStrLitTy tyArgs of (s : _) -> Just (unpackFS s); [] -> Nothing
                            case (mSt, mCol) of
                                (Just st, Just colName) ->
                                    case ( M.lookup colName (stColMap st)
                                         , coreToSmt cfg lhEnv exprEnv topExprs (stColMap st) defExpr
                                         ) of
                                        (Just (oldVar, oldSort), Just dTe) ->
                                            let (finalSort, dSmt') = coerceResultSort oldSort (teSort dTe) (teSmt dTe)
                                                (st0, flagVar) = case M.lookup colName (stNullFlag st) of
                                                    Just fv -> (st, fv)
                                                    Nothing ->
                                                        let fv = colName ++ "_isJust_" ++ show (stFresh st)
                                                         in ( st
                                                                { stVars = stVars st ++ [SmtVar fv SBool]
                                                                , stFresh = stFresh st + 1
                                                                , stVarLabels = M.insert fv (colName ++ " isJust") (stVarLabels st)
                                                                }
                                                            , fv
                                                            )
                                                iteSmt = "(ite " ++ flagVar ++ " " ++ oldVar ++ " " ++ dSmt' ++ ")"
                                                prettyStr = "impute(" ++ colName ++ ", " ++ tePretty dTe ++ ")"
                                                st' =
                                                    addColDef
                                                        "imputed"
                                                        colName
                                                        finalSort
                                                        iteSmt
                                                        prettyStr
                                                        (addExprSideEffects dTe st0)
                                             in pure (Just st', fs)
                                        _ ->
                                            pure
                                                ( Nothing
                                                , fs
                                                    ++ [ VerifyFailure
                                                            { vfFunc = fnName
                                                            , vfSpan = mSpan
                                                            , vfSchema = "<impute>"
                                                            , vfColumn = colName
                                                            , vfRequired = "translatable default value for impute @" ++ show colName
                                                            , vfDerived = Nothing
                                                            , vfModel = []
                                                            , vfNote =
                                                                Just
                                                                    ( fromMaybe
                                                                        "Could not translate impute default expression (fail-closed)."
                                                                        (diagnoseUdfFailure cfg lhEnv exprEnv topExprs defExpr)
                                                                    )
                                                            }
                                                       ]
                                                )
                                _ -> pure (mSt, fs)
                        -- Row-preserving operations
                        (op, [_, dfExpr])
                            | op `elem` ["sortBy", "take", "takeLast", "drop", "dropLast", "range"] ->
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        ("topBy", [_, _, _, dfExpr]) ->
                            execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        (op, [dfExpr])
                            | op `elem` ["distinct", "select", "exclude", "fromDataFrame"] ->
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        ("apply", [fnExpr, dfExpr])
                            | isNewtypeCoercionExpr exprEnv topExprs fnExpr ->
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        ("aggregate", [buildExpr, groupedExpr]) ->
                            execAggregate
                                cfg
                                lhEnv
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                buildExpr
                                groupedExpr
                        ("rename", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let symNames = mapMaybe isStrLitTy tyArgs
                            case (mSt, symNames) of
                                (Just st, oldFs : newFs : _) ->
                                    let oldName = unpackFS oldFs
                                        newName = unpackFS newFs
                                        colMap' = case M.lookup oldName (stColMap st) of
                                            Just entry -> M.insert newName entry (M.delete oldName (stColMap st))
                                            Nothing -> stColMap st
                                        null' = case M.lookup oldName (stNullFlag st) of
                                            Just fv -> M.insert newName fv (M.delete oldName (stNullFlag st))
                                            Nothing -> stNullFlag st
                                     in pure (Just st{stColMap = colMap', stNullFlag = null'}, fs)
                                _ -> pure (mSt, fs)
                        (op, _)
                            | op
                                `elem` [ "freeze"
                                       , "validate"
                                       , "freezeWith"
                                       , "validateWith"
                                       , "assumeVerified"
                                       , "validateLazy"
                                       , "validateLazyWith"
                                       , "scanParquetVerified"
                                       , "scanParquetBatchVerified"
                                       , "scanCsvVerified"
                                       , "assumeVerifiedLazy"
                                       ] ->
                                case lookupSchemaType schemas (exprType appExpr) of
                                    Just sp -> pure (Just (initStateFromSchema cfg lhEnv topExprs sp), [])
                                    Nothing -> pure (Nothing, [])
                        ("unsafeFreeze", _) -> pure (Nothing, [])
                        (op, [dfExpr])
                            | op `elem` ["forget", "forgetLazy"] -> do
                                (mSt, fs) <-
                                    execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                pure (fmap (\st -> st{stAsserts = []}) mSt, fs)
                        (_, dfArgs@(_ : _)) -> do
                            if S.member f localVars
                                then
                                    pure
                                        ( Nothing
                                        ,
                                            [ VerifyFailure
                                                { vfFunc = fnName
                                                , vfSpan = mSpan
                                                , vfSchema =
                                                    maybe "<unknown>" lsName (lookupSchemaType schemas (exprType appExpr))
                                                , vfColumn = "<call>"
                                                , vfRequired =
                                                    "verified top-level callee (not local helper/callback '" ++ fName ++ "')"
                                                , vfDerived = Nothing
                                                , vfModel = []
                                                , vfNote =
                                                    Just
                                                        "Local let/where helpers and callback arguments are not modularly verified. Hoist to top level or validate at runtime."
                                                }
                                            ]
                                        )
                                else do
                                    let (fArgTys, fRetTy) = splitFunTys (dropForAlls (idType f))
                                        valArgTys = [scaledThing a | a <- fArgTys, not (isPredTy (scaledThing a))]
                                        mOut = lookupSchemaType schemas fRetTy
                                    argResults <- forM (zip dfArgs valArgTys) $ \(argExpr, expectedTy) -> do
                                        let mExpectedIn = lookupSchemaType schemas expectedTy
                                        (mArgSt, fs1) <-
                                            execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan argExpr
                                        case mExpectedIn of
                                            Just inSpec -> case mArgSt of
                                                Just argSt -> do
                                                    callFs <-
                                                        checkStateAgainstSchema
                                                            cfg
                                                            lhEnv
                                                            topExprs
                                                            (fnName ++ " -> " ++ fName)
                                                            mSpan
                                                            inSpec
                                                            argSt
                                                    pure (True, fs1 ++ callFs)
                                                Nothing ->
                                                    pure
                                                        ( False
                                                        , fs1
                                                            ++ [ VerifyFailure
                                                                    { vfFunc = fnName ++ " -> " ++ fName
                                                                    , vfSpan = mSpan
                                                                    , vfSchema = lsName inSpec
                                                                    , vfColumn = "<call>"
                                                                    , vfRequired = "statically verified argument of schema " ++ lsName inSpec
                                                                    , vfDerived = Nothing
                                                                    , vfModel = []
                                                                    , vfNote =
                                                                        Just
                                                                            ( "Argument to '"
                                                                                ++ fName
                                                                                ++ "' could not be statically verified (e.g. unsafeFreeze)."
                                                                            )
                                                                    }
                                                               ]
                                                        )
                                            Nothing -> case mArgSt of
                                                Just argSt -> do
                                                    sideFs <-
                                                        checkSideObligs
                                                            (fnName ++ " -> " ++ fName)
                                                            mSpan
                                                            (maybe "<unrefined>" lsName mOut)
                                                            argSt
                                                    pure (True, fs1 ++ sideFs)
                                                Nothing ->
                                                    pure (True, fs1)
                                    let allArgsOk = all fst argResults
                                        allCallFs = concatMap snd argResults
                                        outSt =
                                            if allArgsOk
                                                then fmap (initStateFromSchema cfg lhEnv topExprs) mOut
                                                else Nothing
                                    pure (outSt, allCallFs)
                        _ -> pure (Nothing, [])
            _ -> pure (Nothing, [])

execColWrite ::
    VerifyConfig ->
    LhEnv ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    [Type] ->
    CoreExpr ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execColWrite cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan tag tyArgs valExpr dfExpr = do
    (mSt, fs) <-
        execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
    let mColName = case mapMaybe isStrLitTy tyArgs of
            (fsName : _) -> Just (unpackFS fsName)
            [] -> Nothing
    case (mSt, mColName) of
        (Just st, Just colName) ->
            let targetSort = exprResultSort cfg valExpr
             in case coreToSmt cfg lhEnv exprEnv topExprs (stColMap st) valExpr of
                    Just te ->
                        let eSort = teSort te
                            smtTerm = teSmt te
                            prettyStr = tePretty te
                            (finalSort, smtFinal) = coerceResultSort targetSort eSort smtTerm
                            writeOvf = case (finalSort, eSort) of
                                (SInt (Just (lo, hi)), SInt Nothing) ->
                                    intOverflowOb (SInt (Just (lo, hi))) smtFinal prettyStr
                                _ -> []
                            fpObs =
                                [ ( "<fp-finite>"
                                  , "result is finite (not NaN/Inf): " ++ prettyStr
                                  , "(and (not (fp.isNaN "
                                        ++ smtFinal
                                        ++ ")) (not (fp.isInfinite "
                                        ++ smtFinal
                                        ++ ")))"
                                  )
                                | isFloatSort finalSort
                                ]
                            st1 = addExprSideEffects te st
                            st' =
                                addColDef tag colName finalSort smtFinal prettyStr $
                                    addObligs (writeOvf ++ fpObs) st1
                         in pure (Just st', fs)
                    Nothing ->
                        let udfReason = diagnoseUdfFailure cfg lhEnv exprEnv topExprs valExpr
                            defReason =
                                "Expression contains an unsupported or partial operation (e.g. opaque UDF, TE.div, sqrt). Validate at runtime with 'validate' or mark explicitly with 'assumeVerified'."
                         in pure
                                ( Nothing
                                , fs
                                    ++ [ VerifyFailure
                                            { vfFunc = fnName
                                            , vfSpan = mSpan
                                            , vfSchema = "<column-write>"
                                            , vfColumn = colName
                                            , vfRequired = "translatable expression for column '" ++ colName ++ "'"
                                            , vfDerived = Just "<opaque>"
                                            , vfModel = []
                                            , vfNote = Just (fromMaybe defReason udfReason)
                                            }
                                       ]
                                )
        _ -> pure (mSt, fs)

coerceResultSort :: SmtSort -> SmtSort -> String -> (SmtSort, String)
coerceResultSort SFloat32 s t = (SFloat32, toFloatTerm SFloat32 s t)
coerceResultSort SFloat64 s t = (SFloat64, toFloatTerm SFloat64 s t)
coerceResultSort SReal (SInt _) t = (SReal, "(to_real " ++ t ++ ")")
coerceResultSort _ SFloat32 t = (SFloat32, t)
coerceResultSort _ SFloat64 t = (SFloat64, t)
coerceResultSort _ SReal t = (SReal, t)
coerceResultSort target _ t = (target, t)

peel :: CoreExpr -> CoreExpr
peel (Tick _ e) = peel e
peel (Cast e _) = peel e
peel e = e

collectArgsPeeling :: CoreExpr -> (CoreExpr, [CoreExpr])
collectArgsPeeling = go []
  where
    go args (Tick _ e) = go args e
    go args (Cast e _) = go args e
    go args (App f a) = go (a : args) f
    go args e = (e, args)

-- | True for a zero-cost newtype coercion or identity Core expression.
isNewtypeCoercionExpr ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Bool
isNewtypeCoercionExpr exprEnv topExprs = go (6 :: Int)
  where
    go 0 _ = False
    go n ex = case peel ex of
        Lam b body
            | isTyVar b -> go (n - 1) body
            | otherwise -> case peel body of
                Var x -> x == b
                _ -> False
        Var v
            | Just dc <- isDataConWorkId_maybe v -> isNewTyCon (dataConTyCon dc)
            | Just dc <- isDataConId_maybe v -> isNewTyCon (dataConTyCon dc)
            | Just rhs <- M.lookup v exprEnv -> go (n - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (n - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (n - 1) rhs
        _ -> False

-- GroupBy + Aggregate symbolic summary axioms

execAggregate ::
    VerifyConfig ->
    LhEnv ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    CoreExpr ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execAggregate cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan buildExpr groupedExpr =
    case extractGroupBy exprEnv topExprs groupedExpr of
        Nothing ->
            pure
                ( Nothing
                ,
                    [ VerifyFailure
                        { vfFunc = fnName
                        , vfSpan = mSpan
                        , vfSchema = "<aggregate>"
                        , vfColumn = "<groupBy>"
                        , vfRequired = "direct groupBy input for aggregate"
                        , vfDerived = Nothing
                        , vfModel = []
                        , vfNote = Just "Could not trace grouped dataframe back to groupBy (fail-closed)."
                        }
                    ]
                )
        Just (keys, dfExpr) -> do
            (mInSt, fs) <-
                execDF cfg lhEnv schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
            case mInSt of
                Nothing -> pure (Nothing, fs)
                Just inSt ->
                    case extractAggBindings exprEnv topExprs buildExpr of
                        Nothing ->
                            pure
                                ( Nothing
                                , fs
                                    ++ [ VerifyFailure
                                            { vfFunc = fnName
                                            , vfSpan = mSpan
                                            , vfSchema = "<aggregate>"
                                            , vfColumn = "<aggregate>"
                                            , vfRequired = "translatable aggregate specification"
                                            , vfDerived = Nothing
                                            , vfModel = []
                                            , vfNote =
                                                Just
                                                    "Could not extract column aggregations from aggregate builder (fail-closed)."
                                            }
                                       ]
                                )
                        Just aggSpecs -> do
                            let idx0 = stFresh inSt
                                groupN = "group_n_" ++ show idx0
                                maxInt = fromIntegral (maxBound :: Int) :: Integer
                                groupSort = SInt (Just (0, maxInt))
                                groupAxiom =
                                    "(and (>= "
                                        ++ groupN
                                        ++ " 1) (<= "
                                        ++ groupN
                                        ++ " "
                                        ++ renderIntLit maxInt
                                        ++ "))"
                                keyColMap = M.filterWithKey (\k _ -> k `elem` keys) (stColMap inSt)
                                keyNulls = M.filterWithKey (\k _ -> k `elem` keys) (stNullFlag inSt)
                                st0 =
                                    inSt
                                        { stVars = stVars inSt ++ [SmtVar groupN groupSort]
                                        , stColMap = keyColMap
                                        , stNullFlag = keyNulls
                                        , stAsserts = stAsserts inSt ++ [groupAxiom]
                                        , stFresh = idx0 + 1
                                        , stDerived = M.filterWithKey (\k _ -> k `elem` keys) (stDerived inSt)
                                        , stVarLabels = M.insert groupN "group_size" (stVarLabels inSt)
                                        }
                            stepAggs cfg lhEnv exprEnv topExprs fnName mSpan inSt groupN st0 aggSpecs fs

stepAggs ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    SymState ->
    String ->
    SymState ->
    [(String, CoreExpr)] ->
    [VerifyFailure] ->
    CoreM (Maybe SymState, [VerifyFailure])
stepAggs _ _ _ _ _ _ _ _ curSt [] fs = pure (Just curSt, fs)
stepAggs cfg lhEnv exprEnv topExprs fnName mSpan inSt groupN curSt ((outName, aggExpr) : rest) fs = do
    res <-
        applyAggSpec
            cfg
            lhEnv
            exprEnv
            topExprs
            fnName
            mSpan
            inSt
            groupN
            curSt
            outName
            aggExpr
    case res of
        Left failItem -> pure (Nothing, fs ++ [failItem])
        Right nextSt -> stepAggs cfg lhEnv exprEnv topExprs fnName mSpan inSt groupN nextSt rest fs

applyAggSpec ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    SymState ->
    String ->
    SymState ->
    String ->
    CoreExpr ->
    CoreM (Either VerifyFailure SymState)
applyAggSpec cfg lhEnv exprEnv topExprs fnName mSpan inSt groupN curSt outName aggExpr = do
    let outSort = exprResultSort cfg aggExpr
        idx = stFresh curSt
        vName = outName ++ "_" ++ show idx
        baseAxioms = sortAxioms outSort vName
        addAggState extraFuns extraAsserts snapAsserts extraObs prettyDesc =
            Right
                curSt
                    { stVars = stVars curSt ++ [SmtVar vName outSort]
                    , stFuns = nub (stFuns curSt ++ extraFuns)
                    , stColMap = M.insert outName (vName, outSort) (stColMap curSt)
                    , stNullFlag = M.delete outName (stNullFlag curSt)
                    , stAsserts = stAsserts curSt ++ baseAxioms ++ extraAsserts
                    , stObligs =
                        stObligs curSt
                            ++ [(c, d, snapAsserts, ob) | (c, d, ob) <- extraObs]
                    , stFresh = idx + 1
                    , stDerived = M.insert outName prettyDesc (stDerived curSt)
                    , stVarLabels = M.insert vName (outName ++ " (agg)") (stVarLabels curSt)
                    }
        unfoldAgg e = case peel e of
            Var v
                | Just rhs <- M.lookup v exprEnv -> unfoldAgg rhs
                | Just rhs <- M.lookup v topExprs -> unfoldAgg rhs
            Let (NonRec v rhs) body -> unfoldAgg (substSimple v rhs body)
            other -> other
        (hd, allArgs) = collectArgsPeeling (unfoldAgg aggExpr)
        valArgs =
            [ a
            | a <- allArgs
            , not (isTypeArg a)
            , not (isCoArg a)
            , not (isPredTy (exprType a))
            ]
    case peel hd of
        Var f ->
            let fName = occNameString (getOccName f)
             in case (fName, valArgs) of
                    ("countAll", []) ->
                        pure
                            ( addAggState
                                []
                                ["(= " ++ vName ++ " " ++ groupN ++ ")"]
                                (stAsserts inSt)
                                []
                                "countAll"
                            )
                    ("count", [e]) ->
                        let nullable = isMaybeExpr e || isNullableColExpr e inSt
                            ax =
                                if nullable
                                    then ["(and (<= 0 " ++ vName ++ ") (<= " ++ vName ++ " " ++ groupN ++ "))"]
                                    else ["(= " ++ vName ++ " " ++ groupN ++ ")"]
                         in pure (addAggState [] ax (stAsserts inSt) [] "count(...)")
                    ("sum", [e]) ->
                        case coreToSmt cfg lhEnv exprEnv topExprs (stColMap inSt) e of
                            Nothing ->
                                pure
                                    ( Left
                                        ( aggFail
                                            "sum"
                                            ( fromMaybe
                                                "untranslatable argument to sum"
                                                (diagnoseUdfFailure cfg lhEnv exprEnv topExprs e)
                                            )
                                        )
                                    )
                            Just eTe -> do
                                let inSt' =
                                        inSt
                                            { stFuns = nub (stFuns inSt ++ teFuns eTe)
                                            , stAsserts = stAsserts inSt ++ teAxioms eTe
                                            }
                                (geZero, gtZero, leOne, leZero) <-
                                    inferExprBounds inSt' (teSort eTe) (teSmt eTe)
                                let ax
                                        | geZero && leOne =
                                            [ cmpZero ">=" outSort vName
                                            , cmpGroupN "<=" outSort vName groupN
                                            ]
                                        | gtZero = [cmpZero ">" outSort vName]
                                        | geZero = [cmpZero ">=" outSort vName]
                                        | leZero = [cmpZero "<=" outSort vName]
                                        | otherwise = []
                                pure
                                    ( addAggState
                                        (teFuns eTe)
                                        (teAxioms eTe ++ ax)
                                        (stAsserts inSt')
                                        (teObligs eTe)
                                        ("sum(" ++ tePretty eTe ++ ")")
                                    )
                    (op, [e])
                        | op `elem` ["minimum", "maximum", "mean", "median"] ->
                            case coreToSmt cfg lhEnv exprEnv topExprs (stColMap inSt) e of
                                Nothing ->
                                    pure
                                        ( Left
                                            ( aggFail
                                                op
                                                ( fromMaybe
                                                    ("untranslatable argument to " ++ op)
                                                    (diagnoseUdfFailure cfg lhEnv exprEnv topExprs e)
                                                )
                                            )
                                        )
                                Just eTe -> do
                                    let inSt' =
                                            inSt
                                                { stFuns = nub (stFuns inSt ++ teFuns eTe)
                                                , stAsserts = stAsserts inSt ++ teAxioms eTe
                                                }
                                    (geZero, gtZero, leOne, leZero) <-
                                        inferExprBounds inSt' (teSort eTe) (teSmt eTe)
                                    let ax =
                                            [cmpZero ">" outSort vName | gtZero]
                                                ++ [cmpZero ">=" outSort vName | geZero && not gtZero]
                                                ++ [cmpOne "<=" outSort vName | leOne]
                                                ++ [cmpZero "<=" outSort vName | leZero]
                                    pure
                                        ( addAggState
                                            (teFuns eTe)
                                            (teAxioms eTe ++ ax)
                                            (stAsserts inSt')
                                            (teObligs eTe)
                                            (op ++ "(" ++ tePretty eTe ++ ")")
                                        )
                    _ ->
                        pure
                            (Left (aggFail fName ("unsupported aggregation '" ++ fName ++ "' (fail-closed)")))
        _ ->
            pure (Left (aggFail "<agg>" "unsupported aggregation expression (fail-closed)"))
  where
    aggFail tag noteStr =
        VerifyFailure
            { vfFunc = fnName
            , vfSpan = mSpan
            , vfSchema = "<aggregate>"
            , vfColumn = outName
            , vfRequired = "translatable aggregation (" ++ tag ++ ") for '" ++ outName ++ "'"
            , vfDerived = Just "<opaque>"
            , vfModel = []
            , vfNote = Just noteStr
            }

sortAxioms :: SmtSort -> String -> [String]
sortAxioms (SInt (Just (lo, hi))) v =
    [ "(and (<= "
        ++ renderIntLit lo
        ++ " "
        ++ v
        ++ ") (<= "
        ++ v
        ++ " "
        ++ renderIntLit hi
        ++ "))"
    ]
sortAxioms SFloat32 v =
    ["(and (not (fp.isNaN " ++ v ++ ")) (not (fp.isInfinite " ++ v ++ ")))"]
sortAxioms SFloat64 v =
    ["(and (not (fp.isNaN " ++ v ++ ")) (not (fp.isInfinite " ++ v ++ ")))"]
sortAxioms _ _ = []

inferExprBounds ::
    SymState -> SmtSort -> String -> CoreM (Bool, Bool, Bool, Bool)
inferExprBounds inSt eSort eSmt = do
    geZero <- entailsIn inSt (cmpZero ">=" eSort eSmt)
    gtZero <- if geZero then entailsIn inSt (cmpZero ">" eSort eSmt) else pure False
    leOne <- if geZero then entailsIn inSt (cmpOne "<=" eSort eSmt) else pure False
    leZero <-
        if not geZero then entailsIn inSt (cmpZero "<=" eSort eSmt) else pure False
    pure (geZero, gtZero, leOne, leZero)

entailsIn :: SymState -> String -> CoreM Bool
entailsIn st formula = do
    res <-
        liftIO
            ( checkObligationWithFuns
                (stFuns st)
                (SmtQuery (stVars st) (stAsserts st) formula)
            )
    pure (res == Proven)

cmpZero :: String -> SmtSort -> String -> String
cmpZero op SFloat32 t = "(" ++ fpCmpOp op ++ " " ++ t ++ " " ++ renderFloatLit SFloat32 0 ++ ")"
cmpZero op SFloat64 t = "(" ++ fpCmpOp op ++ " " ++ t ++ " " ++ renderFloatLit SFloat64 0 ++ ")"
cmpZero op SReal t = "(" ++ op ++ " " ++ t ++ " 0.0)"
cmpZero op _ t = "(" ++ op ++ " " ++ t ++ " 0)"

cmpOne :: String -> SmtSort -> String -> String
cmpOne op SFloat32 t = "(" ++ fpCmpOp op ++ " " ++ t ++ " " ++ renderFloatLit SFloat32 1 ++ ")"
cmpOne op SFloat64 t = "(" ++ fpCmpOp op ++ " " ++ t ++ " " ++ renderFloatLit SFloat64 1 ++ ")"
cmpOne op SReal t = "(" ++ op ++ " " ++ t ++ " 1.0)"
cmpOne op _ t = "(" ++ op ++ " " ++ t ++ " 1)"

cmpGroupN :: String -> SmtSort -> String -> String -> String
cmpGroupN op SFloat32 t gn =
    "("
        ++ fpCmpOp op
        ++ " "
        ++ t
        ++ " "
        ++ toFloatTerm SFloat32 (SInt Nothing) gn
        ++ ")"
cmpGroupN op SFloat64 t gn =
    "("
        ++ fpCmpOp op
        ++ " "
        ++ t
        ++ " "
        ++ toFloatTerm SFloat64 (SInt Nothing) gn
        ++ ")"
cmpGroupN op SReal t gn = "(" ++ op ++ " " ++ t ++ " (to_real " ++ gn ++ "))"
cmpGroupN op _ t gn = "(" ++ op ++ " " ++ t ++ " " ++ gn ++ ")"

fpCmpOp :: String -> String
fpCmpOp ">=" = "fp.geq"
fpCmpOp ">" = "fp.gt"
fpCmpOp "<=" = "fp.leq"
fpCmpOp "<" = "fp.lt"
fpCmpOp _ = "fp.eq"

isMaybeExpr :: CoreExpr -> Bool
isMaybeExpr e = case splitTyConApp_maybe (exprType e) of
    Just (tc, [_, aTy]) | occNameString (getOccName tc) == "TExpr" -> isMaybeType aTy
    _ -> isMaybeType (exprType e)

isMaybeType :: Type -> Bool
isMaybeType ty = case splitTyConApp_maybe ty of
    Just (tc, [_]) -> occNameString (getOccName tc) == "Maybe"
    _ -> False

isNullableColExpr :: CoreExpr -> SymState -> Bool
isNullableColExpr e st =
    let (hd, allArgs) = collectArgsPeeling e
        tyArgs = [t | Type t <- allArgs]
     in case peel hd of
            Var f | occNameString (getOccName f) == "col" ->
                case mapMaybe isStrLitTy tyArgs of
                    (s : _) -> M.member (unpackFS s) (stNullFlag st)
                    _ -> False
            _ -> False

substSimple :: Var -> CoreExpr -> CoreExpr -> CoreExpr
substSimple v rhs = go
  where
    go (Var x) | x == v = rhs
    go (App f a) = App (go f) (go a)
    go (Tick t e) = Tick t (go e)
    go (Cast e co) = Cast (go e) co
    go (Lam b e) | b == v = Lam b e
    go (Lam b e) = Lam b (go e)
    go e = e

extractGroupBy ::
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    CoreExpr ->
    Maybe ([String], CoreExpr)
extractGroupBy exprEnv topExprs = go exprEnv
  where
    go env ex = case peel ex of
        Let (NonRec v rhs) body -> go (M.insert v rhs env) body
        Let (Rec pairs) body -> go (foldr (uncurry M.insert) env pairs) body
        Var v
            | Just rhs <- M.lookup v env -> go env rhs
            | Just rhs <- M.lookup v topExprs -> go env rhs
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                tyArgs = [t | Type t <- allArgs]
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
             in case peel hd of
                    Var f -> case (occNameString (getOccName f), valArgs) of
                        (op, [x, g]) | op `elem` ["&", "|>"] -> go env (App g x)
                        ("$", [g, x]) -> go env (App g x)
                        ("groupBy", [dfExpr]) ->
                            let keys = case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> []
                             in Just (keys, dfExpr)
                        _ -> Nothing
                    _ -> Nothing

extractAggBindings ::
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    CoreExpr ->
    Maybe [(String, CoreExpr)]
extractAggBindings exprEnv topExprs = go exprEnv S.empty
  where
    go env accVars ex = case peel ex of
        Lam b body
            | isTyVar b -> go env accVars body
            | otherwise -> go env (S.insert b accVars) body
        Let (NonRec v rhs) body -> go (M.insert v rhs env) accVars body
        Let (Rec pairs) body -> go (foldr (uncurry M.insert) env pairs) accVars body
        Var v
            | S.member v accVars -> Just []
            | occNameString (getOccName v) `elem` ["id", "TAggNil"] -> Just []
            | Just rhs <- M.lookup v env -> go env accVars rhs
            | Just rhs <- M.lookup v topExprs -> go env accVars rhs
            | otherwise -> Nothing
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                tyArgs = [t | Type t <- allArgs]
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
             in case peel hd of
                    Var f -> case (occNameString (getOccName f), valArgs) of
                        (".", [g, h]) -> (++) <$> go env accVars g <*> go env accVars h
                        (".", [g, h, x]) -> do
                            a <- go env accVars g
                            b <- go env accVars h
                            c <- go env accVars x
                            Just (a ++ b ++ c)
                        ("$", [g, x]) -> (++) <$> go env accVars g <*> go env accVars x
                        (op, [x, g]) | op `elem` ["&", "|>"] -> (++) <$> go env accVars g <*> go env accVars x
                        ("as", [aggExpr]) -> case mapMaybe isStrLitTy tyArgs of
                            (s : _) -> Just [(unpackFS s, aggExpr)]
                            _ -> Nothing
                        ("as", [aggExpr, rest]) -> case mapMaybe isStrLitTy tyArgs of
                            (s : _) -> ((unpackFS s, aggExpr) :) <$> go env accVars rest
                            _ -> Nothing
                        ("TAggCons", [nameExpr, aggExpr, rest]) -> do
                            cName <- extractStringLit env nameExpr
                            ((cName, aggExpr) :) <$> go env accVars rest
                        _ -> Nothing
                    _ -> Nothing

-- Single unified Core TExpr -> SMT-LIB2 translator

intOverflowOb :: SmtSort -> String -> String -> [(String, String, String)]
intOverflowOb (SInt (Just (lo, hi))) smtTerm pStr =
    [
        ( "<overflow>"
        , "integer overflow: " ++ show lo ++ " <= " ++ pStr ++ " <= " ++ show hi
        , "(and (<= "
            ++ renderIntLit lo
            ++ " "
            ++ smtTerm
            ++ ") (<= "
            ++ smtTerm
            ++ " "
            ++ renderIntLit hi
            ++ "))"
        )
    ]
intOverflowOb _ _ _ = []

data TranslatedExpr = TranslatedExpr
    { teSort :: SmtSort
    , teSmt :: String
    , tePretty :: String
    , teObligs :: [(String, String, String)]
    , teFuns :: [SmtFunDecl]
    , teAxioms :: [String]
    }

pureTe ::
    SmtSort -> String -> String -> [(String, String, String)] -> TranslatedExpr
pureTe s t p o = TranslatedExpr s t p o [] []

coreToSmt ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    M.Map String (String, SmtSort) ->
    CoreExpr ->
    Maybe TranslatedExpr
coreToSmt cfg lhEnv exprEnv topExprs colMap = go (32 :: Int)
  where
    go 0 _ = Nothing
    go fuel e = case peel e of
        Lit l -> literalToSmt cfg l
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) (snd (collectBinders rhs))
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) (snd (collectBinders rhs))
            | occNameString (getOccName v) == "True" -> Just (pureTe SBool "true" "True" [])
            | occNameString (getOccName v) == "False" ->
                Just (pureTe SBool "false" "False" [])
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) (snd (collectBinders rhs))
        Let (NonRec v rhs) body ->
            coreToSmt cfg lhEnv (M.insert v rhs exprEnv) topExprs colMap body
        Let (Rec pairs) body ->
            coreToSmt
                cfg
                lhEnv
                (foldr (uncurry M.insert) exprEnv pairs)
                topExprs
                colMap
                body
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                tyArgs = [t | Type t <- allArgs]
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
                resSort = exprResultSort cfg app
             in case peel hd of
                    Var f ->
                        let fn = occNameString (getOccName f)
                         in case (fn, valArgs) of
                                (_, [])
                                    | Just rhs <- M.lookup f exprEnv -> go (fuel - 1) (snd (collectBinders rhs))
                                    | Just rhs <- M.lookup f topExprs -> go (fuel - 1) (snd (collectBinders rhs))
                                ("col", []) -> case mapMaybe isStrLitTy tyArgs of
                                    (s : _) ->
                                        let cName = unpackFS s
                                         in case M.lookup cName colMap of
                                                Just (vName, sort) -> Just (pureTe sort vName cName [])
                                                Nothing -> Just (pureTe resSort cName cName [])
                                    _ -> Nothing
                                (_, [])
                                    | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding f) ->
                                        go (fuel - 1) (snd (collectBinders rhs))
                                ("Col", args) | (nameExpr : _) <- reverse args -> do
                                    cName <- extractStringLit exprEnv nameExpr
                                    case M.lookup cName colMap of
                                        Just (vName, sort) -> Just (pureTe sort vName cName [])
                                        Nothing -> Just (pureTe resSort cName cName [])
                                ("Lit", args) | (a : _) <- reverse args ->
                                    case (resSort, extractStringLit exprEnv a) of
                                        (SString, Just s) ->
                                            Just (pureTe SString ("\"" ++ escapeStr s ++ "\"") (show s) [])
                                        _ -> do
                                            ra <- go (fuel - 1) a
                                            let (sa, ta, pa, oa, fa, xa) = unpackTe ra
                                            case resSort of
                                                SInt (Just (lo, hi)) ->
                                                    let ovf = intOverflowOb (SInt (Just (lo, hi))) ta pa
                                                     in Just (TranslatedExpr (SInt (Just (lo, hi))) ta pa (oa ++ ovf) fa xa)
                                                SFloat32 -> Just (TranslatedExpr SFloat32 (toFloatTerm SFloat32 sa ta) pa oa fa xa)
                                                SFloat64 -> Just (TranslatedExpr SFloat64 (toFloatTerm SFloat64 sa ta) pa oa fa xa)
                                                SReal -> Just (TranslatedExpr SReal (toRealTerm sa ta) pa oa fa xa)
                                                _ -> Just ra
                                ("If", args)
                                    | (eExpr : tExpr : cExpr : _) <- reverse args ->
                                        translateIte fuel cExpr tExpr eExpr
                                ("Unary", args) | (a : opExpr : _) <- reverse args ->
                                    case extractBuiltinTag exprEnv topExprs opExpr of
                                        Just unTag -> case unTag of
                                            "UNot" -> do
                                                ra <- go (fuel - 1) a
                                                Just
                                                    ( ra
                                                        { teSort = SBool
                                                        , teSmt = "(not " ++ teSmt ra ++ ")"
                                                        , tePretty = "not (" ++ tePretty ra ++ ")"
                                                        }
                                                    )
                                            "UNegate" -> do
                                                ra <- go (fuel - 1) a
                                                let sort = refineSort (teSort ra) resSort
                                                    smt =
                                                        if isFloatSort sort
                                                            then "(fp.neg " ++ teSmt ra ++ ")"
                                                            else "(- " ++ teSmt ra ++ ")"
                                                    ovf = intOverflowOb sort smt ("-" ++ tePretty ra)
                                                Just
                                                    ( ra
                                                        { teSort = sort
                                                        , teSmt = smt
                                                        , tePretty = "-" ++ tePretty ra
                                                        , teObligs = teObligs ra ++ ovf
                                                        }
                                                    )
                                            "UAbs" -> do
                                                ra <- go (fuel - 1) a
                                                let sort = refineSort (teSort ra) resSort
                                                    ta = teSmt ra
                                                    smt = case sort of
                                                        SFloat32 -> "(fp.abs " ++ ta ++ ")"
                                                        SFloat64 -> "(fp.abs " ++ ta ++ ")"
                                                        SReal -> "(ite (< " ++ ta ++ " 0.0) (- " ++ ta ++ ") " ++ ta ++ ")"
                                                        _ -> "(abs " ++ ta ++ ")"
                                                    ovf = intOverflowOb sort smt ("abs(" ++ tePretty ra ++ ")")
                                                Just
                                                    ( ra
                                                        { teSort = sort
                                                        , teSmt = smt
                                                        , tePretty = "abs(" ++ tePretty ra ++ ")"
                                                        , teObligs = teObligs ra ++ ovf
                                                        }
                                                    )
                                            "UTextLength" -> do
                                                ra <- go (fuel - 1) a
                                                Just
                                                    ( ra
                                                        { teSort = SInt Nothing
                                                        , teSmt = "(str.len " ++ teSmt ra ++ ")"
                                                        , tePretty = "length(" ++ tePretty ra ++ ")"
                                                        }
                                                    )
                                            "UToDouble" -> do
                                                ra <- go (fuel - 1) a
                                                let sa = teSort ra
                                                    ta = teSmt ra
                                                case resSort of
                                                    SFloat32 -> Just (ra{teSort = SFloat32, teSmt = toFloatTerm SFloat32 sa ta})
                                                    SFloat64 -> Just (ra{teSort = SFloat64, teSmt = toFloatTerm SFloat64 sa ta})
                                                    _ -> Just (ra{teSort = SReal, teSmt = toRealTerm sa ta})
                                            "URelu" -> translateRelu fuel a
                                            _ -> Nothing
                                        Nothing -> do
                                            fnExpr <- extractUdfOpFn exprEnv topExprs opExpr
                                            translateUdfCall fuel resSort fnExpr [a]
                                ("Binary", args) | (b : a : opExpr : _) <- reverse args ->
                                    case extractBuiltinTag exprEnv topExprs opExpr of
                                        Just binTag -> case binTag of
                                            "BAnd" -> translateLogic fuel "and" " && " False a b
                                            "BOr" -> translateLogic fuel "or" " || " True a b
                                            "BAdd" -> binArith fuel resSort "+" "fp.add RNE" a b
                                            "BSub" -> binArith fuel resSort "-" "fp.sub RNE" a b
                                            "BMult" -> binArith fuel resSort "*" "fp.mul RNE" a b
                                            "BDivide" -> translateDiv fuel resSort a b
                                            "BMin" -> translateMinMax fuel "<=" "fp.leq" "min" a b
                                            "BMax" -> translateMinMax fuel ">=" "fp.geq" "max" a b
                                            _
                                                | Just (smtOp, fpOp, sym) <- matchBuiltinCmp binTag ->
                                                    translateCmp fuel smtOp fpOp sym a b
                                            _ -> Nothing
                                        Nothing -> do
                                            fnExpr <- extractUdfOpFn exprEnv topExprs opExpr
                                            translateUdfCall fuel resSort fnExpr [a, b]
                                (conv, [a])
                                    | conv `elem` ["lit", "fromInteger", "fromIntegral", "toDouble"] -> do
                                        ra <- go (fuel - 1) a
                                        let (sa, ta, pa, oa, fa, xa) = unpackTe ra
                                        case resSort of
                                            SInt (Just (lo, hi)) ->
                                                let ovf = intOverflowOb (SInt (Just (lo, hi))) ta pa
                                                 in Just (TranslatedExpr (SInt (Just (lo, hi))) ta pa (oa ++ ovf) fa xa)
                                            SFloat32 -> Just (TranslatedExpr SFloat32 (toFloatTerm SFloat32 sa ta) pa oa fa xa)
                                            SFloat64 -> Just (TranslatedExpr SFloat64 (toFloatTerm SFloat64 sa ta) pa oa fa xa)
                                            SReal -> Just (TranslatedExpr SReal (toRealTerm sa ta) pa oa fa xa)
                                            _ -> Just ra
                                ("lift", [fnExpr, a])
                                    | isNewtypeCoercionExpr exprEnv topExprs fnExpr -> do
                                        ra <- go (fuel - 1) a
                                        let (finalSort, ta') = coerceResultSort resSort (teSort ra) (teSmt ra)
                                        Just (ra{teSort = finalSort, teSmt = ta'})
                                    | otherwise ->
                                        translateUdfCall fuel resSort fnExpr [a]
                                ("lift2", [fnExpr, a, b]) ->
                                    translateUdfCall fuel resSort fnExpr [a, b]
                                (wrap, [a])
                                    | wrap
                                        `elem` [ "I#"
                                               , "I8#"
                                               , "I16#"
                                               , "I32#"
                                               , "I64#"
                                               , "W#"
                                               , "W8#"
                                               , "W16#"
                                               , "W32#"
                                               , "W64#"
                                               , "D#"
                                               , "F#"
                                               , "IS"
                                               , "fromRational"
                                               , "integerFromInt#"
                                               , "unpackCString#"
                                               , "unpackCStringAscii#"
                                               , "unpackCStringUtf8#"
                                               , "pack"
                                               , "fromString"
                                               ] -> do
                                        ra <- go (fuel - 1) a
                                        case (wrap, resSort) of
                                            ("fromRational", SFloat32) ->
                                                Just
                                                    (ra{teSort = SFloat32, teSmt = toFloatTerm SFloat32 (teSort ra) (teSmt ra)})
                                            ("fromRational", SFloat64) ->
                                                Just
                                                    (ra{teSort = SFloat64, teSmt = toFloatTerm SFloat64 (teSort ra) (teSmt ra)})
                                            _ -> Just ra
                                (op, [nExpr, dExpr])
                                    | op `elem` ["%", ":%"] -> do
                                        n <- extractInt nExpr
                                        d <- extractInt dExpr
                                        if d /= 0
                                            then
                                                let r = n % d
                                                    pStr = show (fromRational r :: Double)
                                                 in if vcFpExact cfg
                                                        then
                                                            let fpS = if resSort == SFloat32 then SFloat32 else SFloat64
                                                             in Just (pureTe fpS (renderFloatLit fpS r) pStr [])
                                                        else Just (pureTe SReal (renderRational r) pStr [])
                                            else Nothing
                                ("not", [a]) -> do
                                    ra <- go (fuel - 1) a
                                    Just
                                        ( ra
                                            { teSort = SBool
                                            , teSmt = "(not " ++ teSmt ra ++ ")"
                                            , tePretty = "not (" ++ tePretty ra ++ ")"
                                            }
                                        )
                                ("negate", [a]) -> do
                                    ra <- go (fuel - 1) a
                                    let sort = refineSort (teSort ra) resSort
                                        smt =
                                            if isFloatSort sort
                                                then "(fp.neg " ++ teSmt ra ++ ")"
                                                else "(- " ++ teSmt ra ++ ")"
                                        ovf = intOverflowOb sort smt ("-" ++ tePretty ra)
                                    Just
                                        ( ra
                                            { teSort = sort
                                            , teSmt = smt
                                            , tePretty = "-" ++ tePretty ra
                                            , teObligs = teObligs ra ++ ovf
                                            }
                                        )
                                ("abs", [a]) -> do
                                    ra <- go (fuel - 1) a
                                    let sort = refineSort (teSort ra) resSort
                                        ta = teSmt ra
                                        smt = case sort of
                                            SFloat32 -> "(fp.abs " ++ ta ++ ")"
                                            SFloat64 -> "(fp.abs " ++ ta ++ ")"
                                            SReal -> "(ite (< " ++ ta ++ " 0.0) (- " ++ ta ++ ") " ++ ta ++ ")"
                                            _ -> "(abs " ++ ta ++ ")"
                                        ovf = intOverflowOb sort smt ("abs(" ++ tePretty ra ++ ")")
                                    Just
                                        ( ra
                                            { teSort = sort
                                            , teSmt = smt
                                            , tePretty = "abs(" ++ tePretty ra ++ ")"
                                            , teObligs = teObligs ra ++ ovf
                                            }
                                        )
                                ("length", [a]) -> do
                                    ra <- go (fuel - 1) a
                                    Just
                                        ( ra
                                            { teSort = SInt Nothing
                                            , teSmt = "(str.len " ++ teSmt ra ++ ")"
                                            , tePretty = "length(" ++ tePretty ra ++ ")"
                                            }
                                        )
                                ("relu", [a]) -> translateRelu fuel a
                                ("ifThenElse", [cExpr, tExpr, eExpr]) ->
                                    translateIte fuel cExpr tExpr eExpr
                                ("min", [a, b]) -> translateMinMax fuel "<=" "fp.leq" "min" a b
                                ("max", [a, b]) -> translateMinMax fuel ">=" "fp.geq" "max" a b
                                (op, [a, b])
                                    | op `elem` [".&&.", ".&&", "and", "&&"] ->
                                        translateLogic fuel "and" " && " False a b
                                    | op `elem` [".||.", ".||", "or", "||"] ->
                                        translateLogic fuel "or" " || " True a b
                                    | Just (smtOp, fpOp, sym) <- matchCmp op ->
                                        translateCmp fuel smtOp fpOp sym a b
                                    | op `elem` ["+", ".+.", ".+"] -> binArith fuel resSort "+" "fp.add RNE" a b
                                    | op `elem` ["-", ".-.", ".-"] -> binArith fuel resSort "-" "fp.sub RNE" a b
                                    | op `elem` ["*", ".*.", ".*"] -> binArith fuel resSort "*" "fp.mul RNE" a b
                                    | op `elem` ["/", "./.", "./"] -> translateDiv fuel resSort a b
                                ("$", [g, x]) -> go (fuel - 1) (App g x)
                                (op, [x, g]) | op `elem` ["&", "|>"] -> go (fuel - 1) (App g x)
                                _ -> Nothing
                    _ -> Nothing

    unpackTe (TranslatedExpr s t p o f x) = (s, t, p, o, f, x)

    refineSort (SInt Nothing) (SInt (Just b)) = SInt (Just b)
    refineSort s _ = s

    translateRelu fuel a = do
        ra <- go (fuel - 1) a
        let sa = teSort ra
            ta = teSmt ra
            smt = case sa of
                SFloat32 ->
                    "(ite (fp.gt "
                        ++ ta
                        ++ " "
                        ++ renderFloatLit SFloat32 0
                        ++ ") "
                        ++ ta
                        ++ " "
                        ++ renderFloatLit SFloat32 0
                        ++ ")"
                SFloat64 ->
                    "(ite (fp.gt "
                        ++ ta
                        ++ " "
                        ++ renderFloatLit SFloat64 0
                        ++ ") "
                        ++ ta
                        ++ " "
                        ++ renderFloatLit SFloat64 0
                        ++ ")"
                SReal -> "(ite (> " ++ ta ++ " 0.0) " ++ ta ++ " 0.0)"
                _ -> "(ite (> " ++ ta ++ " 0) " ++ ta ++ " 0)"
        Just (ra{teSmt = smt, tePretty = "relu(" ++ tePretty ra ++ ")"})

    translateIte fuel cExpr tExpr eExpr = do
        rc <- go (fuel - 1) cExpr
        rt <- go (fuel - 1) tExpr
        re <- go (fuel - 1) eExpr
        let tc = teSmt rc
            (sort, tt', te') = unifyArith (teSort rt, teSmt rt) (teSort re, teSmt re)
            ot' =
                [ (obCat, desc, "(=> " ++ tc ++ " " ++ ob ++ ")")
                | (obCat, desc, ob) <- teObligs rt
                ]
            oe' =
                [ (obCat, desc, "(=> (not " ++ tc ++ ") " ++ ob ++ ")")
                | (obCat, desc, ob) <- teObligs re
                ]
            xt' = ["(=> " ++ tc ++ " " ++ ax ++ ")" | ax <- teAxioms rt]
            xe' = ["(=> (not " ++ tc ++ ") " ++ ax ++ ")" | ax <- teAxioms re]
        Just
            TranslatedExpr
                { teSort = sort
                , teSmt = "(ite " ++ tc ++ " " ++ tt' ++ " " ++ te' ++ ")"
                , tePretty =
                    "if " ++ tePretty rc ++ " then " ++ tePretty rt ++ " else " ++ tePretty re
                , teObligs = teObligs rc ++ ot' ++ oe'
                , teFuns = teFuns rc ++ teFuns rt ++ teFuns re
                , teAxioms = teAxioms rc ++ xt' ++ xe'
                }

    translateLogic fuel smtOp prettySym wrapParens a b = do
        ra <- go (fuel - 1) a
        rb <- go (fuel - 1) b
        let pRaw = tePretty ra ++ prettySym ++ tePretty rb
            pStr = if wrapParens then "(" ++ pRaw ++ ")" else pRaw
        Just
            TranslatedExpr
                { teSort = SBool
                , teSmt = "(" ++ smtOp ++ " " ++ teSmt ra ++ " " ++ teSmt rb ++ ")"
                , tePretty = pStr
                , teObligs = teObligs ra ++ teObligs rb
                , teFuns = teFuns ra ++ teFuns rb
                , teAxioms = teAxioms ra ++ teAxioms rb
                }

    translateMinMax fuel smtCmp fpCmp fnLabel a b = do
        ra <- go (fuel - 1) a
        rb <- go (fuel - 1) b
        let (sort, ta', tb') = unifyArith (teSort ra, teSmt ra) (teSort rb, teSmt rb)
            cmp = if isFloatSort sort then fpCmp else smtCmp
        Just
            TranslatedExpr
                { teSort = sort
                , teSmt =
                    "(ite (" ++ cmp ++ " " ++ ta' ++ " " ++ tb' ++ ") " ++ ta' ++ " " ++ tb' ++ ")"
                , tePretty = fnLabel ++ "(" ++ tePretty ra ++ ", " ++ tePretty rb ++ ")"
                , teObligs = teObligs ra ++ teObligs rb
                , teFuns = teFuns ra ++ teFuns rb
                , teAxioms = teAxioms ra ++ teAxioms rb
                }

    translateCmp fuel smtOp fpOp sym a b = do
        ra <- go (fuel - 1) a
        rb <- go (fuel - 1) b
        let (sort, ta', tb') = unifyArith (teSort ra, teSmt ra) (teSort rb, teSmt rb)
            smt = case (isFloatSort sort, smtOp) of
                (True, "/=") -> "(not (fp.eq " ++ ta' ++ " " ++ tb' ++ "))"
                (True, _) -> "(" ++ fpOp ++ " " ++ ta' ++ " " ++ tb' ++ ")"
                (False, "/=") -> "(not (= " ++ ta' ++ " " ++ tb' ++ "))"
                _ -> "(" ++ smtOp ++ " " ++ ta' ++ " " ++ tb' ++ ")"
        Just
            TranslatedExpr
                { teSort = SBool
                , teSmt = smt
                , tePretty = tePretty ra ++ " " ++ sym ++ " " ++ tePretty rb
                , teObligs = teObligs ra ++ teObligs rb
                , teFuns = teFuns ra ++ teFuns rb
                , teAxioms = teAxioms ra ++ teAxioms rb
                }

    translateDiv fuel resSort a b = do
        ra <- go (fuel - 1) a
        rb <- go (fuel - 1) b
        let (sa, ta, pa, oa, fa, xa) = unpackTe ra
            (sb, tb, pb, ob, fb, xb) = unpackTe rb
        if vcFpExact cfg || isFloatSort sa || isFloatSort sb || isFloatSort resSort
            then
                let fpS =
                        if resSort == SFloat32 || sa == SFloat32 || sb == SFloat32
                            then SFloat32
                            else SFloat64
                    ta' = toFloatTerm fpS sa ta
                    tb' = toFloatTerm fpS sb tb
                    divOb =
                        ( "<division>"
                        , "division by zero: " ++ pb ++ " /= 0"
                        , "(not (fp.isZero " ++ tb' ++ "))"
                        )
                 in Just
                        ( TranslatedExpr
                            fpS
                            ("(fp.div RNE " ++ ta' ++ " " ++ tb' ++ ")")
                            ("(" ++ pa ++ " / " ++ pb ++ ")")
                            (oa ++ ob ++ [divOb])
                            (fa ++ fb)
                            (xa ++ xb)
                        )
            else
                let ta' = toRealTerm sa ta
                    tb' = toRealTerm sb tb
                    zero = if sb == SReal then "0.0" else "0"
                    divOb =
                        ( "<division>"
                        , "division by zero: " ++ pb ++ " /= 0"
                        , "(not (= " ++ tb ++ " " ++ zero ++ "))"
                        )
                 in Just
                        ( TranslatedExpr
                            SReal
                            ("(/ " ++ ta' ++ " " ++ tb' ++ ")")
                            ("(" ++ pa ++ " / " ++ pb ++ ")")
                            (oa ++ ob ++ [divOb])
                            (fa ++ fb)
                            (xa ++ xb)
                        )

    binArith fuel resSort op fpOp a b = do
        ra <- go (fuel - 1) a
        rb <- go (fuel - 1) b
        let (uSort, ta', tb') = unifyArith (teSort ra, teSmt ra) (teSort rb, teSmt rb)
            sort = refineSort uSort resSort
            pStr = "(" ++ tePretty ra ++ " " ++ op ++ " " ++ tePretty rb ++ ")"
            smt =
                if isFloatSort sort
                    then
                        "("
                            ++ fpOp
                            ++ " "
                            ++ toFloatTerm sort uSort ta'
                            ++ " "
                            ++ toFloatTerm sort uSort tb'
                            ++ ")"
                    else "(" ++ op ++ " " ++ ta' ++ " " ++ tb' ++ ")"
            ovf = intOverflowOb sort smt pStr
        Just
            TranslatedExpr
                { teSort = sort
                , teSmt = smt
                , tePretty = pStr
                , teObligs = teObligs ra ++ teObligs rb ++ ovf
                , teFuns = teFuns ra ++ teFuns rb
                , teAxioms = teAxioms ra ++ teAxioms rb
                }

    -- Lower a LiquidHaskell-verified UDF contract into Z3 preconditions/post.
    translateUdfCall fuel resSort fnExpr colArgExprs = do
        (fVar, preArgExprs) <- extractUdfTarget exprEnv fnExpr
        contract <- case M.lookup fVar lhEnv of
            Just (Right c) -> Just c
            _ -> Nothing
        let allArgExprs = preArgExprs ++ colArgExprs
            nArgs = length allArgExprs
        if length (lhcArgs contract) /= nArgs
            then Nothing
            else do
                let (fArgTys, _) = splitFunTys (dropForAlls (expandTypeSynonyms (idType fVar)))
                    valParamTys = [scaledThing t | t <- fArgTys, not (isPredTy (scaledThing t))]
                if length valParamTys < nArgs
                    then Nothing
                    else do
                        let paramSorts = map (ghcTypeToSort cfg) (take nArgs valParamTys)
                            retSort = resSort
                            usesFloat = any (\s -> isFloatSort s || s == SReal) (retSort : paramSorts)
                        if vcFpExact cfg && usesFloat
                            then Nothing
                            else do
                                argTes <- mapM (go (fuel - 1)) allArgExprs
                                let coercedPairs =
                                        [ coerceResultSort pSort (teSort aTe) (teSmt aTe)
                                        | (pSort, aTe) <- zip paramSorts argTes
                                        ]
                                    coercedSorts = map fst coercedPairs
                                    coercedTerms = map snd coercedPairs
                                    argNames = map lasName (lhcArgs contract)
                                    smtEnv = M.fromList (zip argNames coercedPairs)
                                    prettyEnv = M.fromList (zip argNames (map tePretty argTes))
                                prePairs <-
                                    sequence
                                        [ do
                                            (_, preSmt) <- lhExprToSmt smtEnv preLh
                                            let prePretty = prettyLhExpr prettyEnv preLh
                                                ob =
                                                    ( "<udf-precondition>"
                                                    , "LiquidHaskell precondition for '"
                                                        ++ lhcFunc contract
                                                        ++ "': "
                                                        ++ prePretty
                                                    , preSmt
                                                    )
                                            Just (ob, preSmt)
                                        | argSpec <- lhcArgs contract
                                        , Just preLh <- [lasPred argSpec]
                                        ]
                                let preObligs = map fst prePairs
                                    preSmts = map snd prePairs
                                    sanitize = map (\c -> if isAlphaNum c || c == '_' then c else '_')
                                    funSym =
                                        "udf_"
                                            ++ sanitize (lhcModule contract)
                                            ++ "_"
                                            ++ sanitize (lhcFunc contract)
                                    funDecl = SmtFunDecl funSym coercedSorts retSort
                                    callSmt =
                                        if null coercedTerms
                                            then funSym
                                            else "(" ++ unwords (funSym : coercedTerms) ++ ")"
                                    callPretty =
                                        lhcFunc contract
                                            ++ "("
                                            ++ intercalate ", " (map tePretty argTes)
                                            ++ ")"
                                    retEnv = M.insert (lrsName (lhcRet contract)) (retSort, callSmt) smtEnv
                                postAxioms <- case lrsPred (lhcRet contract) of
                                    Nothing -> Just []
                                    Just postLh -> do
                                        (_, postSmt) <- lhExprToSmt retEnv postLh
                                        let guarded = case preSmts of
                                                [] -> postSmt
                                                [p] -> "(=> " ++ p ++ " " ++ postSmt ++ ")"
                                                ps -> "(=> (and " ++ unwords ps ++ ") " ++ postSmt ++ ")"
                                        Just [guarded]
                                let retOvf = intOverflowOb retSort callSmt callPretty
                                Just
                                    TranslatedExpr
                                        { teSort = retSort
                                        , teSmt = callSmt
                                        , tePretty = callPretty
                                        , teObligs = concatMap teObligs argTes ++ preObligs ++ retOvf
                                        , teFuns = concatMap teFuns argTes ++ [funDecl]
                                        , teAxioms = concatMap teAxioms argTes ++ postAxioms
                                        }

    matchCmp op
        | op `elem` [".==.", ".==", "eq", "=="] = Just ("=", "fp.eq", "==")
        | op `elem` ["./=.", "./=", "/="] = Just ("/=", "fp.eq", "/=")
        | op `elem` [".<.", ".<", "lt", "<"] = Just ("<", "fp.lt", "<")
        | op `elem` [".<=.", ".<=", "leq", "<="] = Just ("<=", "fp.leq", "<=")
        | op `elem` [".>.", ".>", "gt", ">"] = Just (">", "fp.gt", ">")
        | op `elem` [".>=.", ".>=", "geq", ">="] = Just (">=", "fp.geq", ">=")
        | otherwise = Nothing

    matchBuiltinCmp "BEq" = Just ("=", "fp.eq", "==")
    matchBuiltinCmp "BNeq" = Just ("/=", "fp.eq", "/=")
    matchBuiltinCmp "BLt" = Just ("<", "fp.lt", "<")
    matchBuiltinCmp "BLeq" = Just ("<=", "fp.leq", "<=")
    matchBuiltinCmp "BGt" = Just (">", "fp.gt", ">")
    matchBuiltinCmp "BGeq" = Just (">=", "fp.geq", ">=")
    matchBuiltinCmp _ = Nothing

    extractInt ex = case peel ex of
        Lit (LitNumber _ n) -> Just n
        app -> case collectArgsPeeling app of
            (Var f, allArgs)
                | occNameString (getOccName f)
                    `elem` ["I#", "IS", "fromInteger", "integerFromInt#"] ->
                    case [ a
                         | a <- allArgs
                         , not (isTypeArg a)
                         , not (isCoArg a)
                         , not (isPredTy (exprType a))
                         ] of
                        [a] -> extractInt a
                        _ -> Nothing
            _ -> Nothing

-- | Extract @BinOpId@ / @UnOpId@ tag from an inlined op dict or CAF.
extractBuiltinTag ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractBuiltinTag exprEnv topExprs = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
            | Just tag <- inferTagFromOccName (occNameString (getOccName v)) -> Just tag
            | otherwise -> Nothing
        Let (NonRec v rhs) body -> extractBuiltinTag (M.insert v rhs exprEnv) topExprs body
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
             in case peel hd of
                    Var f -> case (occNameString (getOccName f), valArgs) of
                        ("Builtin", [tagExpr]) -> case peel tagExpr of
                            Var tagV -> Just (occNameString (getOccName tagV))
                            _ -> Nothing
                        (ctor, args)
                            | ctor `elem` ["MkBinaryOp", "MkUnaryOp"] ->
                                case mapMaybe (go (fuel - 1)) args of
                                    (t : _) -> Just t
                                    [] -> Nothing
                        _ -> Nothing
                    _ -> Nothing

    inferTagFromOccName s
        | ".==" `isPrefixOfStr` s = Just "BEq"
        | "./=" `isPrefixOfStr` s = Just "BNeq"
        | ".<=" `isPrefixOfStr` s = Just "BLeq"
        | ".>=" `isPrefixOfStr` s = Just "BGeq"
        | ".<" `isPrefixOfStr` s = Just "BLt"
        | ".>" `isPrefixOfStr` s = Just "BGt"
        | ".&&" `isPrefixOfStr` s = Just "BAnd"
        | ".||" `isPrefixOfStr` s = Just "BOr"
        | ".+" `isPrefixOfStr` s = Just "BAdd"
        | ".-" `isPrefixOfStr` s = Just "BSub"
        | ".*" `isPrefixOfStr` s = Just "BMult"
        | "./" `isPrefixOfStr` s = Just "BDivide"
        | "length" `isPrefixOfStr` s = Just "UTextLength"
        | "toDouble" `isPrefixOfStr` s = Just "UToDouble"
        | "relu" `isPrefixOfStr` s = Just "URelu"
        | "not" `isPrefixOfStr` s = Just "UNot"
        | "negate" `isPrefixOfStr` s = Just "UNegate"
        | "abs" `isPrefixOfStr` s = Just "UAbs"
        | "min" `isPrefixOfStr` s = Just "BMin"
        | "max" `isPrefixOfStr` s = Just "BMax"
        | otherwise = Nothing

    isPrefixOfStr [] _ = True
    isPrefixOfStr _ [] = False
    isPrefixOfStr (x : xs) (y : ys) = x == y && isPrefixOfStr xs ys

-- | Extract the function expression from @MkUnaryOp@ / @MkBinaryOp@.
extractUdfOpFn ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Maybe CoreExpr
extractUdfOpFn exprEnv topExprs = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
            | otherwise -> Nothing
        Let (NonRec v rhs) body -> extractUdfOpFn (M.insert v rhs exprEnv) topExprs body
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
             in case peel hd of
                    Var f
                        | occNameString (getOccName f)
                            `elem` ["MkUnaryOp", "MkBinaryOp", "MkPartialUnaryOp"]
                        , (fnExpr : _) <- valArgs ->
                            Just fnExpr
                    _ -> Nothing

-- | Extract @(targetVar, preAppliedArgs)@ from a UDF function expression.
extractUdfTarget :: M.Map Var CoreExpr -> CoreExpr -> Maybe (Var, [CoreExpr])
extractUdfTarget exprEnv = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Lam b body
            | isTyVar b || isCoVar b || isPredTy (varType b) -> go (fuel - 1) body
            | Just stripped <- stripEtaArg b body -> go (fuel - 1) stripped
            | otherwise -> Nothing
        Let (NonRec v rhs) body ->
            extractUdfTarget (M.insert v rhs exprEnv) body
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | isDataConId v -> Nothing
            | otherwise -> Just (v, [])
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
             in case peel hd of
                    Var v
                        | Just rhs <- M.lookup v exprEnv, null valArgs -> go (fuel - 1) rhs
                        | isDataConId v -> Nothing
                        | otherwise -> Just (v, valArgs)
                    _ -> Nothing

    stripEtaArg b body = case peel body of
        App f a ->
            let a' = peel a
             in if isTypeArg a' || isCoArg a' || isPredTy (exprType a')
                    then stripEtaArg b f
                    else case a' of
                        Var x | x == b && not (S.member b (collectExprVars f)) -> Just f
                        _ -> Nothing
        _ -> Nothing

-- | Produce a diagnostic note when an expression fails due to a UDF call.
diagnoseUdfFailure ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    CoreExpr ->
    Maybe String
diagnoseUdfFailure cfg lhEnv exprEnv topExprs = listToMaybe . go (24 :: Int)
  where
    go 0 _ = []
    go fuel ex = case peel ex of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) rhs
            | otherwise -> []
        Let (NonRec v rhs) body ->
            diagnoseUdfFailureList
                cfg
                lhEnv
                (M.insert v rhs exprEnv)
                topExprs
                (fuel - 1)
                body
        Let (Rec ps) body ->
            diagnoseUdfFailureList
                cfg
                lhEnv
                (foldr (uncurry M.insert) exprEnv ps)
                topExprs
                (fuel - 1)
                body
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                valArgs =
                    [ a
                    | a <- allArgs
                    , not (isTypeArg a)
                    , not (isCoArg a)
                    , not (isPredTy (exprType a))
                    ]
                here = case peel hd of
                    Var f ->
                        let fn = occNameString (getOccName f)
                         in case (fn, valArgs) of
                                ("lift", [fnExpr, _])
                                    | not (isNewtypeCoercionExpr exprEnv topExprs fnExpr) ->
                                        checkFnExpr fnExpr
                                ("lift2", [fnExpr, _, _]) ->
                                    checkFnExpr fnExpr
                                ("Unary", args)
                                    | (_ : opExpr : _) <- reverse args
                                    , Nothing <- extractBuiltinTag exprEnv topExprs opExpr
                                    , Just fnExpr <- extractUdfOpFn exprEnv topExprs opExpr ->
                                        checkFnExpr fnExpr
                                ("Binary", args)
                                    | (_ : _ : opExpr : _) <- reverse args
                                    , Nothing <- extractBuiltinTag exprEnv topExprs opExpr
                                    , Just fnExpr <- extractUdfOpFn exprEnv topExprs opExpr ->
                                        checkFnExpr fnExpr
                                _ -> []
                    _ -> []
             in here ++ concatMap (go (fuel - 1)) valArgs

    checkFnExpr fnExpr = case extractUdfTarget exprEnv fnExpr of
        Nothing ->
            [ "Lifted closure or lambda is not a top-level LiquidHaskell-verified function (fail-closed)."
            ]
        Just (fVar, _) -> case M.lookup fVar lhEnv of
            Just (Left err) -> [err]
            Just (Right c)
                | vcFpExact cfg ->
                    [ "LiquidHaskell UDF '"
                        ++ lhcModule c
                        ++ "."
                        ++ lhcFunc c
                        ++ "' models Double/Float over mathematical Real and cannot be used in fp-exact IEEE-754 mode (fail-closed)."
                    ]
            _ -> []

diagnoseUdfFailureList ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    Int ->
    CoreExpr ->
    [String]
diagnoseUdfFailureList cfg lhEnv env topExprs fuel e =
    if fuel <= 0
        then []
        else maybeToList (diagnoseUdfFailure cfg lhEnv env topExprs e)

literalToSmt ::
    VerifyConfig ->
    Literal ->
    Maybe TranslatedExpr
literalToSmt _ (LitNumber _ n) =
    Just (pureTe (SInt Nothing) (renderIntLit n) (show n) [])
literalToSmt cfg (LitFloat r) =
    if vcFpExact cfg
        then
            Just
                (pureTe SFloat32 (renderFloatLit SFloat32 r) (show (fromRational r :: Float)) [])
        else Just (pureTe SReal (renderRational r) (show (fromRational r :: Float)) [])
literalToSmt cfg (LitDouble r) =
    if vcFpExact cfg
        then
            Just
                (pureTe SFloat64 (renderFloatLit SFloat64 r) (show (fromRational r :: Double)) [])
        else Just (pureTe SReal (renderRational r) (show (fromRational r :: Double)) [])
literalToSmt _ (LitString bs) =
    let s = BS.unpack bs
     in Just (pureTe SString ("\"" ++ escapeStr s ++ "\"") (show s) [])
literalToSmt _ _ = Nothing

-- Discharging proof obligations with Z3 (FAIL-CLOSED)

checkSideObligs ::
    String -> Maybe String -> String -> SymState -> CoreM [VerifyFailure]
checkSideObligs fnName mSpan schemaName st = do
    sideFailures <- forM (stObligs st) $ \(obCat, desc, preAsserts, obSmt) -> do
        res <-
            liftIO
                (checkObligationWithFuns (stFuns st) (SmtQuery (stVars st) preAsserts obSmt))
        pure $ toFailure fnName mSpan schemaName obCat desc Nothing Nothing st res
    pure (catMaybes sideFailures)

checkStateAgainstSchema ::
    VerifyConfig ->
    LhEnv ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    LoadedSchema ->
    SymState ->
    CoreM [VerifyFailure]
checkStateAgainstSchema cfg lhEnv topExprs fnName mSpan targetSpec st = do
    sideFailures <- checkSideObligs fnName mSpan (lsName targetSpec) st

    invFailures <-
        concat
            <$> forM
                (lsRules targetSpec)
                ( \(origin, ruleExpr) ->
                    case coreToSmt cfg lhEnv M.empty topExprs (stColMap st) ruleExpr of
                        Nothing ->
                            let udfReason = diagnoseUdfFailure cfg lhEnv M.empty topExprs ruleExpr
                                defReason = "Target schema predicate could not be translated to SMT (fail-closed)."
                             in pure
                                    [ VerifyFailure
                                        { vfFunc = fnName
                                        , vfSpan = mSpan
                                        , vfSchema = lsName targetSpec
                                        , vfColumn = origin
                                        , vfRequired = "<untranslatable predicate>"
                                        , vfDerived = M.lookup origin (stDerived st)
                                        , vfModel = []
                                        , vfNote = Just (fromMaybe defReason udfReason)
                                        }
                                    ]
                        Just rTe -> do
                            let allFuns = nub (stFuns st ++ teFuns rTe)
                                allAsserts = stAsserts st ++ teAxioms rTe
                            ruleSideFs <- forM (teObligs rTe) $ \(obCat, desc, rObSmt) -> do
                                res <-
                                    liftIO
                                        (checkObligationWithFuns allFuns (SmtQuery (stVars st) allAsserts rObSmt))
                                pure $
                                    toFailure fnName mSpan (lsName targetSpec) obCat desc Nothing Nothing st res
                            res <-
                                liftIO
                                    (checkObligationWithFuns allFuns (SmtQuery (stVars st) allAsserts (teSmt rTe)))
                            let mainF =
                                    toFailure
                                        fnName
                                        mSpan
                                        (lsName targetSpec)
                                        origin
                                        (tePretty rTe)
                                        (M.lookup origin (stDerived st))
                                        Nothing
                                        st
                                        res
                            pure (catMaybes (ruleSideFs ++ [mainF]))
                )

    pure (sideFailures ++ invFailures)

toFailure ::
    String ->
    Maybe String ->
    String ->
    String ->
    String ->
    Maybe String ->
    Maybe String ->
    SymState ->
    SmtResult ->
    Maybe VerifyFailure
toFailure _ _ _ _ _ _ _ _ Proven = Nothing
toFailure fn sp sch col req drv note st (Counterexample model) =
    Just (VerifyFailure fn sp sch col req drv (relevantModel st model) note)
toFailure fn sp sch col req drv _ _ (SolverUnknown errMsg) =
    Just
        ( VerifyFailure
            fn
            sp
            sch
            col
            req
            drv
            []
            (Just ("Z3 returned unknown: " ++ errMsg))
        )
toFailure fn sp sch col req drv _ _ (SolverError errMsg) =
    Just (VerifyFailure fn sp sch col req drv [] (Just ("Z3 error: " ++ errMsg)))

-- | Map internal SSA names to clean human-readable labels for counterexamples.
relevantModel :: SymState -> [(String, String)] -> [(String, String)]
relevantModel st model =
    let m = M.fromList model
     in [ (M.findWithDefault (svName v) (svName v) (stVarLabels st), val)
        | v <- stVars st
        , Just val <- [M.lookup (svName v) m]
        ]

-- Human-readable & JSON diagnostics (for GHC CLI & Sabela UI)

renderFailures :: [VerifyFailure] -> SDoc
renderFailures fs =
    vcat $
        [ text ""
        , text
            ("Refinement verification failed (" ++ show (length fs) ++ " violation(s)):")
        , text ""
        ]
            ++ concatMap renderOne fs
  where
    renderOne f =
        [ text
            ("  Function: " ++ vfFunc f ++ maybe "" (\s -> " (" ++ s ++ ")") (vfSpan f))
        , text ("  Schema:   " ++ vfSchema f ++ " (column: " ++ vfColumn f ++ ")")
        , text ("  Required: " ++ vfRequired f)
        ]
            ++ maybe
                []
                (\d -> [text ("  Derived:  " ++ vfColumn f ++ " = " ++ d)])
                (vfDerived f)
            ++ maybe [] (\n -> [text ("  Note:     " ++ n)]) (vfNote f)
            ++ ( if null (vfModel f)
                    then []
                    else
                        text "  Counterexample:"
                            : [ text ("    " ++ pad 24 k ++ " = " ++ v)
                              | (k, v) <- vfModel f
                              ]
               )
            ++ [text ""]

    pad n s = s ++ replicate (max 1 (n - length s)) ' '

renderFailuresJson :: [VerifyFailure] -> SDoc
renderFailuresJson fs =
    text
        ( "DATAFRAME_VERIFY_JSON:{\"kind\":\"violations\",\"violations\":["
            ++ intercalate "," (map one fs)
            ++ "]}"
        )
  where
    one f =
        "{"
            ++ intercalate
                ","
                [ "\"function\":" ++ jStr (vfFunc f)
                , "\"span\":" ++ maybe "null" jStr (vfSpan f)
                , "\"schema\":" ++ jStr (vfSchema f)
                , "\"column\":" ++ jStr (vfColumn f)
                , "\"required\":" ++ jStr (vfRequired f)
                , "\"derived\":" ++ maybe "null" jStr (vfDerived f)
                , "\"note\":" ++ maybe "null" jStr (vfNote f)
                , "\"counterexample\":{"
                    ++ intercalate "," [jStr k ++ ":" ++ jStr v | (k, v) <- vfModel f]
                    ++ "}"
                ]
            ++ "}"

renderWarningJson :: String -> Maybe String -> String -> String -> SDoc
renderWarningJson fn sp flt msgStr =
    text $
        "DATAFRAME_VERIFY_JSON:{\"kind\":\"warning\",\"function\":"
            ++ jStr fn
            ++ ",\"span\":"
            ++ maybe "null" jStr sp
            ++ ",\"filter\":"
            ++ jStr flt
            ++ ",\"message\":"
            ++ jStr msgStr
            ++ "}"

renderVerifiedJson :: [String] -> SDoc
renderVerifiedJson fns =
    text $
        "DATAFRAME_VERIFY_JSON:{\"kind\":\"verified\",\"functions\":["
            ++ intercalate "," (map jStr fns)
            ++ "]}"

jStr :: String -> String
jStr s = "\"" ++ concatMap esc s ++ "\""
  where
    esc '"' = "\\\""
    esc '\\' = "\\\\"
    esc '\n' = "\\n"
    esc c = [c]
