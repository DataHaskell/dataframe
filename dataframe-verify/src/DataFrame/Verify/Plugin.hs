{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TupleSections #-}

-- | GHC Core-to-Core plugin verifying typed dataframe pipelines with Z3.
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
import Data.Maybe (catMaybes, fromMaybe, isJust, mapMaybe)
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

import DataFrame.Verify.Regex (likeToSmtRe, regexToSmtRe)
import DataFrame.Verify.SMT

-- * Plugin configuration & registration

data VerifyConfig = VerifyConfig
    { vcDebug :: Bool
    , vcFpExact :: Bool
    , vcJson :: Bool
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
                }
     in pure (CoreDoPluginPass "DataFrame.Verify" (verifyModule cfg) : todos)

-- * Core-extracted Schema & Constraint representations

data UniquePolicy
    = UPStrict
    | UPIgnoreAllNulls
    | UPIgnoreAnyNull
    deriving (Eq, Ord, Show)

policyEntails :: UniquePolicy -> UniquePolicy -> Bool
policyEntails UPStrict _ = True
policyEntails UPIgnoreAllNulls UPIgnoreAllNulls = True
policyEntails UPIgnoreAllNulls UPIgnoreAnyNull = True
policyEntails UPIgnoreAnyNull UPIgnoreAnyNull = True
policyEntails _ _ = False

data CoreConstraint
    = CCCheck !String !CoreExpr
    | CCUnique !UniquePolicy ![String]
    | CCOrderedBy !String !Bool !Bool
    | CCCovers !String ![String]
    | CCNoDateGaps !String !String
    | CCRollingZScore !String !Int !Double
    | CCWhere !String !CoreExpr !CoreConstraint
    | CCPerGroup ![String] !CoreConstraint
    | CCOpaque !String

data LoadedSchema = LoadedSchema
    { lsName :: String
    , lsCols :: [(String, SmtSort, Bool)]
    -- ^ @(colName, smtSort, isNullable)@.
    , lsRules :: [(String, CoreExpr)]
    , lsConstraints :: [CoreConstraint]
    }

-- * Relational + Row Symbolic State (SSA)

data UniqueKeyVar = UniqueKeyVar
    { ukValVar :: !String
    , ukJustVar :: !(Maybe String)
    , ukSort :: !SmtSort
    }
    deriving (Eq, Ord, Show)

data UniqueWitness = UniqueWitness
    { uwPolicy :: !UniquePolicy
    , uwVars :: ![UniqueKeyVar]
    }
    deriving (Eq, Ord, Show)

data Monotonicity
    = MonoAsc !Bool
    | MonoDesc !Bool
    deriving (Eq, Show)

data TheseSym = TheseSym
    { tsLeftVal :: !String
    , tsLeftSort :: !SmtSort
    , tsHasLeft :: !String
    , tsRightVal :: !String
    , tsRightSort :: !SmtSort
    , tsHasRight :: !String
    }
    deriving (Show)

data SymState = SymState
    { stVars :: [SmtVar]
    , stColMap :: M.Map String (String, SmtSort)
    , stNullFlag :: M.Map String String
    -- ^ Nullable columns ('Maybe a'): colName -> isJust boolean SSA var.
    , stTheseCols :: M.Map String TheseSym
    -- ^ Colliding non-key join columns ('These a b').
    , stAsserts :: [String]
    , stObligs :: [(String, String, [String], String)]
    -- ^ Point-in-time obligations: @(category, desc, asserts, SMT)@.
    , stRowCount :: String
    -- ^ Symbolic non-negative table cardinality (@nrows >= 0@).
    , stUniqueWitnesses :: [UniqueWitness]
    -- ^ SSA-anchored 2-row uniqueness witnesses.
    , stMonotonic :: M.Map String Monotonicity
    -- ^ Proven column ordering.
    , stCovers :: M.Map String (S.Set String)
    -- ^ Proven existentially present SMT literals per column.
    , stTableSums :: M.Map String String
    -- ^ Column -> SMT var for whole-table sum (cross-table conservation).
    , stEmpirical :: S.Set String
    -- ^ Canonical tags of empirically validated constraints.
    , stForeignKeys :: S.Set ([String], String)
    -- ^ @(localKeys, parentRowCountVar)@ established via 'foreignKey'.
    , stFresh :: Int
    , stDerived :: M.Map String String
    , stVarLabels :: M.Map String String
    }
    deriving (Show)

initStateFromSchema ::
    VerifyConfig -> M.Map Var CoreExpr -> LoadedSchema -> SymState
initStateFromSchema cfg topExprs spec =
    let valVars = [SmtVar (c ++ "_0") s | (c, s, _) <- lsCols spec]
        nullVars = [SmtVar (c ++ "_just_0") SBool | (c, _, True) <- lsCols spec]
        nrVar = "nrows_0"
        colMap = M.fromList [(c, (c ++ "_0", s)) | (c, s, _) <- lsCols spec]
        nullMap = M.fromList [(c, c ++ "_just_0") | (c, _, True) <- lsCols spec]
        labels =
            M.fromList $
                [(c ++ "_0", c) | (c, _, _) <- lsCols spec]
                    ++ [(c ++ "_just_0", c ++ " isJust") | (c, _, True) <- lsCols spec]
                    ++ [(nrVar, "nrows")]
        typeAxioms =
            ("(>= " ++ nrVar ++ " 0)")
                : concat
                    [ sortAxioms s v
                    | SmtVar v s <- valVars
                    ]
        st0 =
            SymState
                { stVars = SmtVar nrVar (SInt Nothing) : valVars ++ nullVars
                , stColMap = colMap
                , stNullFlag = nullMap
                , stTheseCols = M.empty
                , stAsserts = typeAxioms
                , stObligs = []
                , stRowCount = nrVar
                , stUniqueWitnesses = []
                , stMonotonic = M.empty
                , stCovers = M.empty
                , stTableSums = M.empty
                , stEmpirical = S.empty
                , stForeignKeys = S.empty
                , stFresh = 1
                , stDerived = M.empty
                , stVarLabels = labels
                }
        st1 = foldl (addInputRule cfg topExprs) st0 (lsRules spec)
     in foldl (assumeConstraint cfg M.empty topExprs) st1 (lsConstraints spec)

addInputRule ::
    VerifyConfig -> M.Map Var CoreExpr -> SymState -> (String, CoreExpr) -> SymState
addInputRule cfg topExprs st (_, ruleExpr) =
    case coreToSmtEx cfg M.empty topExprs st ruleExpr of
        Just r ->
            let st1 = mergeExprAux r st
             in addFilter (trSmt r) (addObligs (trObligs r) st1)
        Nothing -> st

assumeConstraint ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    SymState ->
    CoreConstraint ->
    SymState
assumeConstraint cfg exprEnv topExprs st cc = case cc of
    CCCheck _ e ->
        case coreToSmtEx cfg exprEnv topExprs st e of
            Just r -> addFilter (trSmt r) (addObligs (trObligs r) (mergeExprAux r st))
            Nothing -> st
    CCUnique pol cols ->
        let kvs =
                [ UniqueKeyVar v (M.lookup c (stNullFlag st)) s
                | c <- cols
                , Just (v, s) <- [M.lookup c (stColMap st)]
                ]
         in if length kvs == length cols && not (null kvs)
                then st{stUniqueWitnesses = nub (UniqueWitness pol kvs : stUniqueWitnesses st)}
                else st
    CCOrderedBy c isAsc isStrict ->
        let m = if isAsc then MonoAsc isStrict else MonoDesc isStrict
         in st{stMonotonic = M.insert c m (stMonotonic st)}
    CCCovers c lits ->
        let s' = M.insertWith S.union c (S.fromList lits) (stCovers st)
            st1 = st{stCovers = s'}
         in if null lits then st1 else addFilter ("(>= " ++ stRowCount st1 ++ " 1)") st1
    CCNoDateGaps c stepStr ->
        st
            { stEmpirical = S.insert ("NoDateGaps:" ++ c ++ ":" ++ stepStr) (stEmpirical st)
            }
    CCRollingZScore c w sig ->
        st
            { stEmpirical =
                S.insert
                    ("RollingZScore:" ++ c ++ ":" ++ show w ++ ":" ++ show sig)
                    (stEmpirical st)
            }
    CCWhere{} -> st
    CCPerGroup _ _ -> st
    CCOpaque _ -> st

addColDef ::
    String ->
    String ->
    SmtSort ->
    String ->
    Maybe String ->
    String ->
    SymState ->
    SymState
addColDef tag colName sort smtExpr mJust prettyExpr st =
    let idx = stFresh st
        vName = colName ++ "_" ++ show idx
        eqAssert = "(= " ++ vName ++ " " ++ smtExpr ++ ")"
        lbl = colName ++ " (" ++ tag ++ ")"
        (extraVars, extraAsserts, nullMap', lbls') = case mJust of
            Nothing ->
                ([], [], M.delete colName (stNullFlag st), M.insert vName lbl (stVarLabels st))
            Just jTerm ->
                let jv = colName ++ "_just_" ++ show idx
                 in ( [SmtVar jv SBool]
                    , ["(= " ++ jv ++ " " ++ jTerm ++ ")"]
                    , M.insert colName jv (stNullFlag st)
                    , M.insert jv (colName ++ " isJust") (M.insert vName lbl (stVarLabels st))
                    )
     in st
            { stVars = stVars st ++ [SmtVar vName sort] ++ extraVars
            , stColMap = M.insert colName (vName, sort) (stColMap st)
            , stNullFlag = nullMap'
            , stTheseCols = M.delete colName (stTheseCols st)
            , stAsserts = stAsserts st ++ [eqAssert] ++ extraAsserts
            , stMonotonic = M.delete colName (stMonotonic st)
            , stCovers = M.delete colName (stCovers st)
            , stTableSums = M.delete colName (stTableSums st)
            , stFresh = idx + 1
            , stDerived = M.insert colName prettyExpr (stDerived st)
            , stVarLabels = lbls'
            }

addFilter :: String -> SymState -> SymState
addFilter smtPred st = st{stAsserts = stAsserts st ++ [smtPred]}

addObligs :: [(String, String, String)] -> SymState -> SymState
addObligs obs st =
    let snap = stAsserts st
     in st{stObligs = stObligs st ++ [(c, d, snap, ob) | (c, d, ob) <- obs]}

-- | Prefix SSA vars in a SymState so two states compose without collisions.
prefixSymState :: String -> String -> SymState -> SymState
prefixSymState pfx labelPfx st =
    let renameVar v = pfx ++ v
        varSet = S.fromList (map svName (stVars st))
        renSmt = renameSmtTokens varSet pfx
        renUK (UniqueKeyVar v mj s) = UniqueKeyVar (renameVar v) (fmap renameVar mj) s
        renUW (UniqueWitness p vs) = UniqueWitness p (map renUK vs)
        renThese (TheseSym lv ls hl rv rs hr) =
            TheseSym (renameVar lv) ls (renameVar hl) (renameVar rv) rs (renameVar hr)
     in st
            { stVars = [SmtVar (renameVar (svName v)) (svSort v) | v <- stVars st]
            , stColMap = M.map (Bifunctor.first renameVar) (stColMap st)
            , stNullFlag = M.map renameVar (stNullFlag st)
            , stTheseCols = M.map renThese (stTheseCols st)
            , stAsserts = map renSmt (stAsserts st)
            , stObligs = [(c, d, map renSmt pre, renSmt ob) | (c, d, pre, ob) <- stObligs st]
            , stRowCount = renameVar (stRowCount st)
            , stUniqueWitnesses = map renUW (stUniqueWitnesses st)
            , stTableSums = M.map renameVar (stTableSums st)
            , stVarLabels = M.mapKeys renameVar (M.map (labelPfx ++) (stVarLabels st))
            }

-- | Clone all vars NOT in @fixedVars@ for witness rows sharing group keys.
cloneWitnessState :: S.Set String -> String -> SymState -> SymState
cloneWitnessState fixedVars pfx st =
    let varSet = S.fromList [svName v | v <- stVars st, not (S.member (svName v) fixedVars)]
        renameVar v = if S.member v varSet then pfx ++ v else v
        renSmt = renameSmtTokens varSet pfx
     in st
            { stVars =
                [ SmtVar (renameVar (svName v)) (svSort v)
                | v <- stVars st
                , S.member (svName v) varSet
                ]
            , stColMap = M.map (Bifunctor.first renameVar) (stColMap st)
            , stNullFlag = M.map renameVar (stNullFlag st)
            , stAsserts = map renSmt (stAsserts st)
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

-- * Verification failure representation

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

-- * Module-level pass

verifyModule :: VerifyConfig -> ModGuts -> CoreM ModGuts
verifyModule cfg guts = do
    let allBinds = flattenBinds (mg_binds guts)
        topExprs = M.fromList allBinds
    importedSchemas <- collectImportedSchemas cfg
    let localSchemas = collectSchemas cfg allBinds
        schemas = M.unionWith mergeSchemas localSchemas importedSchemas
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
            schemaFailures <- checkSchemasConsistent cfg topExprs (M.elems localSchemas)
            results <- mapM (verifyBind cfg schemas topExprs) allBinds
            let verifiedFns = [fn | (Just fn, []) <- results]
                failures = schemaFailures ++ concatMap snd results
            unless (null failures) $ do
                let doc = if vcJson cfg then renderFailuresJson failures else renderFailures failures
                liftIO $ throwGhcExceptionIO (PprProgramError "DataFrame.Verify" doc)
            when (vcJson cfg && not (null verifiedFns)) $
                putMsg (renderVerifiedJson verifiedFns)
            pure guts

-- | Reject locally-defined schemas whose combined row refinements are UNSAT
checkSchemasConsistent ::
    VerifyConfig -> M.Map Var CoreExpr -> [LoadedSchema] -> CoreM [VerifyFailure]
checkSchemasConsistent cfg topExprs = fmap concat . mapM checkOne
  where
    checkOne spec
        | null (lsRules spec) = pure []
        | otherwise = do
            let st = initStateFromSchema cfg topExprs spec
            res <- liftIO (checkSat (stVars st) (stAsserts st))
            case res of
                Proven ->
                    pure
                        [ VerifyFailure
                            { vfFunc = "<schema>"
                            , vfSpan = Nothing
                            , vfSchema = lsName spec
                            , vfColumn = "<schema>"
                            , vfRequired = "satisfiable schema refinements (at least one valid row can exist)"
                            , vfDerived = Nothing
                            , vfModel = []
                            , vfNote =
                                Just
                                    ( "Combined refinements in schema `"
                                        ++ lsName spec
                                        ++ "` are contradictory (UNSAT), which would make all downstream proofs vacuous."
                                    )
                            }
                        ]
                _ -> pure []

mergeSchemas :: LoadedSchema -> LoadedSchema -> LoadedSchema
mergeSchemas a b =
    LoadedSchema
        { lsName = lsName a
        , lsCols = if null (lsCols a) then lsCols b else lsCols a
        , lsRules = if null (lsRules a) then lsRules b else lsRules a
        , lsConstraints =
            if null (lsConstraints a) then lsConstraints b else lsConstraints a
        }

-- | Discover refined schemas from imported modules via @.hi@ unfoldings.
collectImportedSchemas :: VerifyConfig -> CoreM (M.Map String LoadedSchema)
collectImportedSchemas cfg = do
    hscEnv <- getHscEnv
    eps <- liftIO (hscEPS hscEnv)
    let homeIds = concatMap (typeEnvIds . md_types . hm_details) (eltsHpt (hsc_HPT hscEnv))
        extIds = typeEnvIds (eps_PTE eps)
        allIds = homeIds ++ extIds
        ruleMap =
            M.fromListWith
                mergeSchemas
                [ (sName, LoadedSchema sName cols (extractRuleList rhs) [])
                | v <- allIds
                , Just (sName, cols) <- [matchRulesListType cfg (idType v)]
                , Just rhs <- [maybeUnfoldingTemplate (realIdUnfolding v)]
                ]
        constraintMap =
            M.fromListWith
                mergeSchemas
                [ (sName, LoadedSchema sName cols [] (extractConstraintList M.empty M.empty rhs))
                | v <- allIds
                , Just (sName, cols) <- [matchConstraintsListType cfg (idType v)]
                , Just rhs <- [maybeUnfoldingTemplate (realIdUnfolding v)]
                ]
    pure (M.unionWith mergeSchemas ruleMap constraintMap)

collectSchemas :: VerifyConfig -> [(Var, CoreExpr)] -> M.Map String LoadedSchema
collectSchemas cfg binds =
    let topExprs = M.fromList binds
        ruleMap =
            M.fromListWith
                mergeSchemas
                [ (sName, LoadedSchema sName cols (extractRuleList rhs) [])
                | (bndr, rhs) <- binds
                , Just (sName, cols) <- [matchRulesListType cfg (idType bndr)]
                ]
        constraintMap =
            M.fromListWith
                mergeSchemas
                [ (sName, LoadedSchema sName cols [] (extractConstraintList M.empty topExprs rhs))
                | (bndr, rhs) <- binds
                , Just (sName, cols) <- [matchConstraintsListType cfg (idType bndr)]
                ]
     in M.unionWith mergeSchemas ruleMap constraintMap

matchRulesListType ::
    VerifyConfig -> Type -> Maybe (String, [(String, SmtSort, Bool)])
matchRulesListType cfg ty = case splitTyConApp_maybe (dropForAlls ty) of
    Just (listTc, [elemTy])
        | listTc == listTyCon -> matchRuleElemType cfg elemTy
    _ -> Nothing

matchRuleElemType ::
    VerifyConfig -> Type -> Maybe (String, [(String, SmtSort, Bool)])
matchRuleElemType cfg ty = case ty of
    TyConApp synTc [schemaArg]
        | occNameString (getOccName synTc) == "Rule" -> extractSchemaSyn cfg schemaArg
    _ -> case splitTyConApp_maybe ty of
        Just (_, [_, texprTy]) -> case splitTyConApp_maybe texprTy of
            Just (tc, [schemaArg, _])
                | occNameString (getOccName tc) == "TExpr" -> extractSchemaSyn cfg schemaArg
            _ -> Nothing
        _ -> Nothing

matchConstraintsListType ::
    VerifyConfig -> Type -> Maybe (String, [(String, SmtSort, Bool)])
matchConstraintsListType cfg ty = case splitTyConApp_maybe (dropForAlls ty) of
    Just (listTc, [elemTy])
        | listTc == listTyCon -> case splitTyConApp_maybe elemTy of
            Just (tc, [schemaArg])
                | occNameString (getOccName tc) == "Constraint" ->
                    extractSchemaSyn cfg schemaArg
            _ -> Nothing
    _ -> Nothing

extractSchemaSyn ::
    VerifyConfig -> Type -> Maybe (String, [(String, SmtSort, Bool)])
extractSchemaSyn cfg ty = case ty of
    TyConApp synTc []
        | isTypeSynonymTyCon synTc ->
            let sName = occNameString (getOccName synTc)
                cols = extractSchemaCols cfg (expandTypeSynonyms ty)
             in Just (sName, cols)
    _ -> Nothing

extractSchemaCols :: VerifyConfig -> Type -> [(String, SmtSort, Bool)]
extractSchemaCols cfg ty = case splitTyConApp_maybe ty of
    Just (tc, [_, pairTy, restTy])
        | occNameString (getOccName tc) == ":" ->
            case extractColPair cfg pairTy of
                Just p -> p : extractSchemaCols cfg restTy
                Nothing -> extractSchemaCols cfg restTy
    _ -> []

extractColPair :: VerifyConfig -> Type -> Maybe (String, SmtSort, Bool)
extractColPair cfg ty = case splitTyConApp_maybe ty of
    Just (_, [_, _, symTy, colTy]) -> do
        fs <- isStrLitTy symTy
        Just (unpackFS fs, ghcTypeToSort cfg colTy, isMaybeType colTy)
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

-- | Extract a promoted list of @(Symbol, Symbol)@ pairs.
extractSymbolPairs :: Type -> [(String, String)]
extractSymbolPairs ty = case splitTyConApp_maybe (expandTypeSynonyms ty) of
    Just (tc, [_, pairTy, restTy])
        | occNameString (getOccName tc) == ":" ->
            let rest = extractSymbolPairs restTy
             in case splitTyConApp_maybe pairTy of
                    Just (_, [_, _, s1, s2]) -> case (isStrLitTy s1, isStrLitTy s2) of
                        (Just f1, Just f2) -> (unpackFS f1, unpackFS f2) : rest
                        _ -> rest
                    _ -> rest
    _ -> []

-- | Extract promoted 'JoinType' from @join \@'INNER@ / @joinOn \@'LEFT@.
extractJoinType :: Type -> Maybe String
extractJoinType ty = case splitTyConApp_maybe (expandTypeSynonyms ty) of
    Just (tc, []) ->
        let n = occNameString (getOccName tc)
         in if n `elem` ["INNER", "LEFT", "RIGHT", "FULL_OUTER"] then Just n else Nothing
    _ -> Nothing

-- * Core list extractors for Rule & Constraint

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
                    case filterValArgs allArgs of
                        [pairExpr, restExpr] ->
                            maybe id (:) (extractRulePair env pairExpr) (go fuel env restExpr)
                        _ -> []
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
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
                    case filterValArgs allArgs of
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
                    case filterValArgs allArgs of
                        [originExpr, predExpr] ->
                            Just (fromMaybe "rule" (extractStringLit env originExpr), wrapEnv env predExpr)
                        _ -> Nothing
            _ -> Nothing

extractConstraintList ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> [CoreConstraint]
extractConstraintList exprEnv topExprs = go (16 :: Int) exprEnv
  where
    go 0 _ _ = []
    go fuel env expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        Let (Rec pairs) body -> go fuel (foldr (uncurry M.insert) env pairs) body
        Var v
            | occNameString (getOccName v) == "[]" -> []
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env rhs
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    case filterValArgs allArgs of
                        [hdExpr, restExpr] ->
                            extractOneConstraint env topExprs hdExpr : go fuel env restExpr
                        _ -> []
                | occNameString (getOccName con) == "++" ->
                    case filterValArgs allArgs of
                        [xs, ys] -> go (fuel - 1) env xs ++ go (fuel - 1) env ys
                        _ -> []
                | occNameString (getOccName con) == "distinctEquals" ->
                    let tyArgs = [t | Type t <- allArgs]
                        mCol = case mapMaybe isStrLitTy tyArgs of (s : _) -> Just (unpackFS s); [] -> Nothing
                     in case (mCol, filterValArgs allArgs) of
                            (Just colName, [valsExpr]) ->
                                let lits = extractScalarLitList env topExprs valsExpr
                                 in [CCCovers colName lits]
                            _ -> [CCOpaque "distinctEquals"]
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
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
                    case filterValArgs allArgs of
                        [hdExpr, restExpr] ->
                            extractOneConstraint env topExprs hdExpr : goBuild env cVar restExpr
                        _ -> []
            _ -> []

extractOneConstraint ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> CoreConstraint
extractOneConstraint exprEnv topExprs = go (12 :: Int) exprEnv
  where
    go 0 _ _ = CCOpaque "fuel-exhausted"
    go fuel env expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        Let (Rec pairs) body -> go fuel (foldr (uncurry M.insert) env pairs) body
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env rhs
        e ->
            let (hd, allArgs) = collectArgsPeeling e
                tyArgs = [t | Type t <- allArgs]
                valArgs = filterValArgs allArgs
             in case peel hd of
                    Var f ->
                        let fn = stripWorkerPrefix (occNameString (getOccName f))
                         in case (fn, valArgs) of
                                ("Check", [origE, predE]) ->
                                    CCCheck (fromMaybe "table" (extractStringLit env origE)) (wrapEnv env predE)
                                ("check", [predE]) ->
                                    CCCheck "check" (wrapEnv env predE)
                                ("checkNamed", [origE, predE]) ->
                                    CCCheck (fromMaybe "check" (extractStringLit env origE)) (wrapEnv env predE)
                                ("Unique", [polE, colsE]) ->
                                    CCUnique
                                        (extractUniquePolicy env polE)
                                        (extractStringList env topExprs colsE)
                                ("unique", []) ->
                                    CCUnique UPStrict (case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> [])
                                ("uniqueNotNull", []) ->
                                    CCUnique
                                        UPIgnoreAllNulls
                                        (case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> [])
                                ("uniqueWith", [polE]) ->
                                    CCUnique
                                        (extractUniquePolicy env polE)
                                        (case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> [])
                                ("OrderedBy", [colE, ascE, strictE]) ->
                                    CCOrderedBy
                                        (fromMaybe "" (extractStringLit env colE))
                                        (extractBoolLit env ascE)
                                        (extractBoolLit env strictE)
                                ("increasing", []) ->
                                    CCOrderedBy (firstSym tyArgs) True False
                                ("strictlyIncreasing", []) ->
                                    CCOrderedBy (firstSym tyArgs) True True
                                ("decreasing", []) ->
                                    CCOrderedBy (firstSym tyArgs) False False
                                ("strictlyDecreasing", []) ->
                                    CCOrderedBy (firstSym tyArgs) False True
                                ("Covers", [colE, litsE]) ->
                                    CCCovers
                                        (fromMaybe "" (extractStringLit env colE))
                                        (extractTableLitList env topExprs litsE)
                                ("covers", [valsE]) ->
                                    CCCovers (firstSym tyArgs) (extractScalarLitList env topExprs valsE)
                                ("NoDateGaps", [colE, stepE]) ->
                                    CCNoDateGaps
                                        (fromMaybe "" (extractStringLit env colE))
                                        (extractDateStepStr env stepE)
                                ("noDateGaps", [stepE]) ->
                                    CCNoDateGaps (firstSym tyArgs) (extractDateStepStr env stepE)
                                ("RollingZScore", [colE, winE, sigE]) ->
                                    CCRollingZScore
                                        (fromMaybe "" (extractStringLit env colE))
                                        (maybe 0 fromIntegral (extractIntLit env winE))
                                        (fromMaybe 0.0 (extractDoubleLit env sigE))
                                ("rollingZScore", [winE, sigE]) ->
                                    CCRollingZScore
                                        (firstSym tyArgs)
                                        (maybe 0 fromIntegral (extractIntLit env winE))
                                        (fromMaybe 0.0 (extractDoubleLit env sigE))
                                ("Where", [lblE, condE, innerE]) ->
                                    CCWhere
                                        (fromMaybe "where" (extractStringLit env lblE))
                                        (wrapEnv env condE)
                                        (go (fuel - 1) env innerE)
                                ("whereRows", [condE, innerE]) ->
                                    CCWhere "whereRows" (wrapEnv env condE) (go (fuel - 1) env innerE)
                                ("PerGroup", [keysE, innerE]) ->
                                    CCPerGroup
                                        (extractStringList env topExprs keysE)
                                        (go (fuel - 1) env innerE)
                                ("perGroup", [innerE]) ->
                                    CCPerGroup
                                        (case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> [])
                                        (go (fuel - 1) env innerE)
                                _ -> CCOpaque fn
                    _ -> CCOpaque "<constraint>"

    firstSym tyArgs = case mapMaybe isStrLitTy tyArgs of
        (s : _) -> unpackFS s
        [] -> ""

extractUniquePolicy :: M.Map Var CoreExpr -> CoreExpr -> UniquePolicy
extractUniquePolicy env e = case peel e of
    Var v
        | Just rhs <- M.lookup v env -> extractUniquePolicy env rhs
        | occNameString (getOccName v) == "UniqueStrict" -> UPStrict
        | occNameString (getOccName v) == "UniqueIgnoreAllNulls" -> UPIgnoreAllNulls
        | occNameString (getOccName v) == "UniqueIgnoreAnyNull" -> UPIgnoreAnyNull
    _ -> UPStrict

extractBoolLit :: M.Map Var CoreExpr -> CoreExpr -> Bool
extractBoolLit env e = case peel e of
    Var v
        | Just rhs <- M.lookup v env -> extractBoolLit env rhs
        | occNameString (getOccName v) == "True" -> True
    _ -> False

extractDateStepStr :: M.Map Var CoreExpr -> CoreExpr -> String
extractDateStepStr env e = case collectArgsPeeling (peel e) of
    (Var f, allArgs) ->
        let fn = stripWorkerPrefix (occNameString (getOccName f))
            n = case filterValArgs allArgs of
                [a] -> fromMaybe 1 (extractIntLit env a)
                _ -> 1
         in fn ++ ":" ++ show n
    _ -> "DateStep"

stripWorkerPrefix :: String -> String
stripWorkerPrefix ('$' : 'W' : rest) = rest
stripWorkerPrefix s = s

extractStringList ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> [String]
extractStringList = go (16 :: Int)
  where
    go 0 _ _ _ = []
    go fuel env topExprs expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) topExprs body
        Var v
            | occNameString (getOccName v) == "[]" -> []
            | Just rhs <- M.lookup v env -> go (fuel - 1) env topExprs rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env topExprs rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env topExprs rhs
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractStringLit env hdE) (go fuel env topExprs tlE)
                        _ -> []
                | occNameString (getOccName con) == "symbolVals" ->
                    let tyArgs = [t | Type t <- allArgs]
                     in case tyArgs of (kTy : _) -> extractSymbolList kTy; [] -> []
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
                        [lamE] ->
                            let (bs, body) = collectBinders (peel lamE)
                                valBs = [b | b <- bs, not (isTyVar b)]
                             in case valBs of
                                    (cVar : _) -> goBuild env cVar body
                                    _ -> []
                        _ -> []
            _ -> []
    goBuild env cVar expr = case peel expr of
        Let (NonRec v rhs) body -> goBuild (M.insert v rhs env) cVar body
        e -> case collectArgsPeeling e of
            (Var f, allArgs)
                | f == cVar ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractStringLit env hdE) (goBuild env cVar tlE)
                        _ -> []
            _ -> []

extractTableLitList ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> [String]
extractTableLitList env topExprs = go (16 :: Int) env
  where
    go 0 _ _ = []
    go fuel env' expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env') body
        Var v
            | occNameString (getOccName v) == "[]" -> []
            | Just rhs <- M.lookup v env' -> go (fuel - 1) env' rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env' rhs
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractTableLitSmt env' hdE) (go fuel env' tlE)
                        _ -> []
                | occNameString (getOccName con) == "map" ->
                    case filterValArgs allArgs of
                        [_, xs] -> extractScalarLitList env' topExprs xs
                        _ -> []
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
                        [lamE] ->
                            let (bs, body) = collectBinders (peel lamE)
                                valBs = [b | b <- bs, not (isTyVar b)]
                             in case valBs of
                                    (cVar : _) -> goBuild env' cVar body
                                    _ -> []
                        _ -> []
            _ -> []
    goBuild env' cVar expr = case peel expr of
        Let (NonRec v rhs) body -> goBuild (M.insert v rhs env') cVar body
        e -> case collectArgsPeeling e of
            (Var f, allArgs)
                | f == cVar ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractTableLitSmt env' hdE) (goBuild env' cVar tlE)
                        _ -> []
            _ -> []

extractTableLitSmt :: M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractTableLitSmt env e = case collectArgsPeeling (peel e) of
    (Var f, allArgs) -> case (stripWorkerPrefix (occNameString (getOccName f)), filterValArgs allArgs) of
        ("TLInt", [a]) -> renderIntLit <$> extractIntLit env a
        ("TLDay", [a]) -> renderIntLit <$> extractIntLit env a
        ("TLDouble", [a]) -> renderRational . toRational <$> extractDoubleLit env a
        ("TLText", [a]) -> (\s -> "\"" ++ escapeStr s ++ "\"") <$> extractStringLit env a
        ("TLBool", [a]) -> Just (if extractBoolLit env a then "true" else "false")
        _ -> extractScalarLitSmt env e
    _ -> extractScalarLitSmt env e

extractScalarLitList ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> [String]
extractScalarLitList env topExprs = go (16 :: Int) env
  where
    go 0 _ _ = []
    go fuel env' expr = case peel expr of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env') body
        Var v
            | occNameString (getOccName v) == "[]" -> []
            | Just rhs <- M.lookup v env' -> go (fuel - 1) env' rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env' rhs
        e -> case collectArgsPeeling e of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractScalarLitSmt env' hdE) (go fuel env' tlE)
                        _ -> []
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
                        [lamE] ->
                            let (bs, body) = collectBinders (peel lamE)
                                valBs = [b | b <- bs, not (isTyVar b)]
                             in case valBs of
                                    (cVar : _) -> goBuild env' cVar body
                                    _ -> []
                        _ -> []
            _ -> []
    goBuild env' cVar expr = case peel expr of
        Let (NonRec v rhs) body -> goBuild (M.insert v rhs env') cVar body
        e -> case collectArgsPeeling e of
            (Var f, allArgs)
                | f == cVar ->
                    case filterValArgs allArgs of
                        [hdE, tlE] ->
                            maybe id (:) (extractScalarLitSmt env' hdE) (goBuild env' cVar tlE)
                        _ -> []
            _ -> []

extractScalarLitSmt :: M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractScalarLitSmt env e =
    case extractStringLit env e of
        Just s -> Just ("\"" ++ escapeStr s ++ "\"")
        Nothing -> case extractIntLit env e of
            Just n -> Just (renderIntLit n)
            Nothing -> case extractDoubleLit env e of
                Just d -> Just (renderRational (toRational d))
                Nothing -> case peel e of
                    Var v
                        | occNameString (getOccName v) == "True" -> Just "true"
                        | occNameString (getOccName v) == "False" -> Just "false"
                    _ -> Nothing

extractIntLit :: M.Map Var CoreExpr -> CoreExpr -> Maybe Integer
extractIntLit env = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Lit (LitNumber _ n) -> Just n
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
        app -> case collectArgsPeeling app of
            (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
                (op, [a])
                    | op
                        `elem` [ "I#"
                               , "I8#"
                               , "I16#"
                               , "I32#"
                               , "I64#"
                               , "W#"
                               , "IS"
                               , "fromInteger"
                               , "fromIntegral"
                               , "integerFromInt#"
                               ] ->
                        go (fuel - 1) a
                ("negate", [a]) -> negate <$> go (fuel - 1) a
                _ -> Nothing
            _ -> Nothing

extractDoubleLit :: M.Map Var CoreExpr -> CoreExpr -> Maybe Double
extractDoubleLit env = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Lit (LitDouble r) -> Just (fromRational r)
        Lit (LitFloat r) -> Just (fromRational r)
        Lit (LitNumber _ n) -> Just (fromInteger n)
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
        app -> case collectArgsPeeling app of
            (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
                (op, [a])
                    | op `elem` ["D#", "F#", "fromRational", "fromInteger"] -> go (fuel - 1) a
                ("negate", [a]) -> negate <$> go (fuel - 1) a
                (op, [nE, dE]) | op `elem` ["%", ":%"] -> do
                    n <- extractIntLit env nE
                    d <- extractIntLit env dE
                    if d /= 0 then Just (fromRational (n % d)) else Nothing
                _ -> Nothing
            _ -> Nothing

wrapEnv :: M.Map Var CoreExpr -> CoreExpr -> CoreExpr
wrapEnv env body = foldr (\(v, r) acc -> Let (NonRec v r) acc) body (M.toList env)

filterValArgs :: [CoreExpr] -> [CoreExpr]
filterValArgs =
    filter
        (\a -> not (isTypeArg a) && not (isCoArg a) && not (isPredTy (exprType a)))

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
                    case filterValArgs allArgs of
                        (a : _) -> go (fuel - 1) env a
                        _ -> Nothing
            _ -> Nothing

-- * Verifying a single top-level binding (FAIL-CLOSED)

verifyBind ::
    VerifyConfig ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    (Var, CoreExpr) ->
    CoreM (Maybe String, [VerifyFailure])
verifyBind cfg schemas topExprs (bndr, rhs) = do
    let fnName = occNameString (getOccName bndr)
        fnSpan = formatSrcSpan (getSrcSpan bndr)
        fnTy = idType bndr
        (_, retTy) = splitFunTys (dropForAlls fnTy)
        mRetSchema = lookupSchemaType schemas retTy
        (lams, body) = collectBinders rhs
        valLams = [v | v <- lams, not (isTyVar v)]
        localVars = S.fromList valLams
        initDfEnv =
            M.fromList
                [ ( v
                  , prefixSymState ("p" ++ show i ++ "_") "" (initStateFromSchema cfg topExprs sp)
                  )
                | (i, v) <- zip [(0 :: Int) ..] valLams
                , Just sp <- [lookupSchemaType schemas (idType v)]
                ]
    when (vcDebug cfg) $
        putMsg
            (text ("  bind " ++ fnName ++ " -> retSchema=" ++ show (fmap lsName mRetSchema)))
    case mRetSchema of
        Nothing
            | not (M.null initDfEnv) && isTypedDfType retTy -> do
                (mSt, callFailures) <-
                    execDF cfg schemas topExprs localVars initDfEnv M.empty fnName fnSpan body
                case mSt of
                    Nothing -> pure (Just fnName, callFailures)
                    Just finalSt -> do
                        sideFailures <- checkSideObligs fnName fnSpan "<inferred>" finalSt
                        pure (Just fnName, callFailures ++ sideFailures)
            | otherwise -> pure (Nothing, [])
        Just retSpec -> do
            (mSt, callFailures) <-
                execDF cfg schemas topExprs localVars initDfEnv M.empty fnName fnSpan body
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
                        checkStateAgainstSchema cfg topExprs fnName fnSpan retSpec finalSt
                    pure (Just fnName, callFailures ++ retFailures)

isTypedDfType :: Type -> Bool
isTypedDfType ty = case snd (splitForAllTyCoVars ty) of
    TyConApp tc [_] ->
        occNameString (getOccName tc) `elem` ["TypedDataFrame", "TypedLazyDataFrame"]
    _ -> False

-- * Recognizing TypedDataFrame <Schema> and column types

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

-- * Symbolic execution of TypedDataFrame / TypedLazyDataFrame pipelines

execDF ::
    VerifyConfig ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan expr = case expr of
    Tick (SourceNote r _) inner ->
        execDF
            cfg
            schemas
            topExprs
            localVars
            dfEnv
            exprEnv
            fnName
            (Just (formatRealSrcSpan r))
            inner
    Tick _ inner ->
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan inner
    Cast inner _ ->
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan inner
    Var v -> pure (M.lookup v dfEnv, [])
    Let (NonRec v rhs) body -> do
        (mSt, fs1) <-
            execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rhs
        let dfEnv' = maybe dfEnv (\st -> M.insert v st dfEnv) mSt
            exprEnv' = M.insert v rhs exprEnv
            localVars' = S.insert v localVars
        (res, fs2) <-
            execDF cfg schemas topExprs localVars' dfEnv' exprEnv' fnName mSpan body
        pure (res, fs1 ++ fs2)
    Let (Rec pairs) body -> do
        let exprEnv' = foldr (\(v, r) m -> M.insert v r m) exprEnv pairs
            localVars' = foldr (\(v, _) s -> S.insert v s) localVars pairs
        execDF cfg schemas topExprs localVars' dfEnv exprEnv' fnName mSpan body
    Case scrut caseBndr _ alts -> do
        (mScrutSt, fs1) <-
            execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan scrut
        let dfEnv0 = maybe dfEnv (\st -> M.insert caseBndr st dfEnv) mScrutSt
            localVars0 = S.insert caseBndr localVars
        case alts of
            [Alt DEFAULT [] rhs] -> do
                (res, fs2) <-
                    execDF cfg schemas topExprs localVars0 dfEnv0 exprEnv fnName mSpan rhs
                pure (res, fs1 ++ fs2)
            [Alt _ [v] rhs] -> do
                let dfEnv' = maybe dfEnv0 (\st -> M.insert v st dfEnv0) mScrutSt
                    localVars' = S.insert v localVars0
                (res, fs2) <-
                    execDF cfg schemas topExprs localVars' dfEnv' exprEnv fnName mSpan rhs
                pure (res, fs1 ++ fs2)
            _ -> pure (Nothing, fs1)
    appExpr -> do
        let (hd, allArgs) = collectArgsPeeling appExpr
            tyArgs = [t | Type t <- allArgs]
            valArgs = filterValArgs allArgs
        case peel hd of
            Var f ->
                let fName = occNameString (getOccName f)
                 in case (fName, valArgs) of
                        (op, [x, g])
                            | op `elem` ["&", "|>"] ->
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan (App g x)
                        ("$", [g, x]) ->
                            execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan (App g x)
                        ("filter", [predExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case mSt of
                                Nothing -> pure (Nothing, fs)
                                Just st ->
                                    case coreToSmtEx cfg exprEnv topExprs st predExpr of
                                        Just r -> do
                                            let st0 = mergeExprAux r st
                                                idx = stFresh st0
                                                nrNew = "nrows_" ++ show idx
                                                nrOld = stRowCount st0
                                                st1 =
                                                    addFilter (trSmt r) (addObligs (trObligs r) st0)
                                            satRes <- liftIO (checkSat (stVars st1) (stAsserts st1))
                                            tautRes <- entailsIn st0 (trSmt r)
                                            when (satRes == Proven) $
                                                putMsg $
                                                    if vcJson cfg
                                                        then
                                                            renderWarningJson
                                                                fnName
                                                                mSpan
                                                                (trPretty r)
                                                                "filter is unsatisfiable (always returns 0 rows)"
                                                        else
                                                            text $
                                                                maybe "" (++ ": ") mSpan
                                                                    ++ "Warning [DataFrame.Verify]: filter ("
                                                                    ++ trPretty r
                                                                    ++ ") in '"
                                                                    ++ fnName
                                                                    ++ "' is unsatisfiable (always returns 0 rows)."
                                            let nrAx
                                                    | satRes == Proven = "(= " ++ nrNew ++ " 0)"
                                                    | tautRes = "(= " ++ nrNew ++ " " ++ nrOld ++ ")"
                                                    | otherwise =
                                                        "(and (<= 0 " ++ nrNew ++ ") (<= " ++ nrNew ++ " " ++ nrOld ++ "))"
                                                st2 =
                                                    st1
                                                        { stVars = stVars st1 ++ [SmtVar nrNew (SInt Nothing)]
                                                        , stAsserts = stAsserts st1 ++ [nrAx]
                                                        , stRowCount = nrNew
                                                        , stCovers = if tautRes then stCovers st1 else M.empty
                                                        , stTableSums = if tautRes then stTableSums st1 else M.empty
                                                        , stEmpirical = if tautRes then stEmpirical st1 else S.empty
                                                        , stFresh = idx + 1
                                                        , stVarLabels = M.insert nrNew "nrows" (stVarLabels st1)
                                                        }
                                            pure (Just st2, fs)
                                        Nothing ->
                                            pure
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
                                                            , vfNote =
                                                                Just "Filter predicate contains an unsupported expression (fail-closed)."
                                                            }
                                                       ]
                                                )
                        ("replaceColumn", [valExpr, dfExpr]) ->
                            execColWrite
                                cfg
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
                        ("deriveMany", [buildExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case (mSt, extractAggBindings exprEnv topExprs buildExpr) of
                                (Just st, Just bindings) ->
                                    foldDerives cfg exprEnv topExprs fnName mSpan st (reverse bindings) fs
                                (Nothing, _) -> pure (Nothing, fs)
                                (Just _, Nothing) ->
                                    pure
                                        ( Nothing
                                        , fs
                                            ++ [ VerifyFailure
                                                    fnName
                                                    mSpan
                                                    "<deriveMany>"
                                                    "<deriveMany>"
                                                    "translatable deriveMany bindings"
                                                    Nothing
                                                    []
                                                    (Just "Could not extract column derivations (fail-closed).")
                                               ]
                                        )
                        -- Joins: inner, left, right, fullOuter, join, joinOn
                        ("innerJoin", [leftExpr, rightExpr]) ->
                            execJoin
                                cfg
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "INNER"
                                (firstSymList tyArgs)
                                []
                                leftExpr
                                rightExpr
                        ("leftJoin", [leftExpr, rightExpr]) ->
                            execJoin
                                cfg
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "LEFT"
                                (firstSymList tyArgs)
                                []
                                leftExpr
                                rightExpr
                        ("rightJoin", [leftExpr, rightExpr]) ->
                            execJoin
                                cfg
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "RIGHT"
                                (firstSymList tyArgs)
                                []
                                leftExpr
                                rightExpr
                        ("fullOuterJoin", [leftExpr, rightExpr]) ->
                            execJoin
                                cfg
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                "FULL_OUTER"
                                (firstSymList tyArgs)
                                []
                                leftExpr
                                rightExpr
                        ("join", [leftExpr, rightExpr]) ->
                            case tyArgs of
                                (jtTy : kTy : _)
                                    | Just jt <- extractJoinType jtTy ->
                                        execJoin
                                            cfg
                                            schemas
                                            topExprs
                                            localVars
                                            dfEnv
                                            exprEnv
                                            fnName
                                            mSpan
                                            jt
                                            (extractSymbolList kTy)
                                            []
                                            leftExpr
                                            rightExpr
                                _ -> pure (Nothing, [])
                        ("joinOn", [leftExpr, rightExpr]) ->
                            case tyArgs of
                                (jtTy : pairsTy : _)
                                    | Just jt <- extractJoinType jtTy ->
                                        let ps = extractSymbolPairs pairsTy
                                            ks = map fst ps
                                            renRight = [(r, l) | (l, r) <- ps, l /= r]
                                         in execJoin
                                                cfg
                                                schemas
                                                topExprs
                                                localVars
                                                dfEnv
                                                exprEnv
                                                fnName
                                                mSpan
                                                jt
                                                ks
                                                renRight
                                                leftExpr
                                                rightExpr
                                _ -> pure (Nothing, [])
                        -- Horizontal merge (|||)
                        ("|||", [leftExpr, rightExpr]) -> do
                            (mL, fsL) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
                            (mR, fsR) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
                            case (mL, mR) of
                                (Just stL, Just stR) ->
                                    let pfx = "r" ++ show (stFresh stL) ++ "_"
                                        stR' = prefixSymState pfx "right." stR
                                        merged =
                                            stL
                                                { stVars = stVars stL ++ stVars stR'
                                                , stColMap = M.union (stColMap stL) (stColMap stR')
                                                , stNullFlag = M.union (stNullFlag stL) (stNullFlag stR')
                                                , stTheseCols = M.union (stTheseCols stL) (stTheseCols stR')
                                                , stAsserts =
                                                    stAsserts stL
                                                        ++ stAsserts stR'
                                                        ++ ["(= " ++ stRowCount stL ++ " " ++ stRowCount stR' ++ ")"]
                                                , stObligs = stObligs stL ++ stObligs stR'
                                                , stUniqueWitnesses = nub (stUniqueWitnesses stL ++ stUniqueWitnesses stR')
                                                , stMonotonic = M.union (stMonotonic stL) (stMonotonic stR')
                                                , stCovers = M.union (stCovers stL) (stCovers stR')
                                                , stTableSums = M.union (stTableSums stL) (stTableSums stR')
                                                , stFresh = stFresh stL + stFresh stR + 1
                                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                                , stVarLabels = M.union (stVarLabels stL) (stVarLabels stR')
                                                }
                                     in pure (Just merged, fsL ++ fsR)
                                _ -> pure (Nothing, fsL ++ fsR)
                        -- Vertical append / <>
                        (op, [leftExpr, rightExpr])
                            | op `elem` ["append", "<>"] ->
                                execAppend
                                    cfg
                                    schemas
                                    topExprs
                                    localVars
                                    dfEnv
                                    exprEnv
                                    fnName
                                    mSpan
                                    leftExpr
                                    rightExpr
                        -- Set ops: union, intersect, diff, symmetricDiff
                        (op, [leftExpr, rightExpr])
                            | op `elem` ["union", "intersect", "difference", "symmetricDifference"] ->
                                execSetOp
                                    cfg
                                    schemas
                                    topExprs
                                    localVars
                                    dfEnv
                                    exprEnv
                                    fnName
                                    mSpan
                                    op
                                    leftExpr
                                    rightExpr
                        -- Null filters
                        ("filterJust", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let mCol = firstSymMaybe tyArgs
                            case (mSt, mCol) of
                                (Just st, Just colName) ->
                                    case M.lookup colName (stNullFlag st) of
                                        Just flagVar ->
                                            pure
                                                ( Just
                                                    ( shrinkRowCount
                                                        (addFilter flagVar st{stNullFlag = M.delete colName (stNullFlag st)})
                                                    )
                                                , fs
                                                )
                                        Nothing -> pure (Just st, fs)
                                _ -> pure (mSt, fs)
                        ("filterAllJust", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case mSt of
                                Just st ->
                                    let flags = M.elems (stNullFlag st)
                                        st' = foldl (flip addFilter) st{stNullFlag = M.empty} flags
                                     in pure (Just (if null flags then st' else shrinkRowCount st'), fs)
                                Nothing -> pure (Nothing, fs)
                        ("filterNothing", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let mCol = firstSymMaybe tyArgs
                            case (mSt, mCol) of
                                (Just st, Just colName) ->
                                    case M.lookup colName (stNullFlag st) of
                                        Just flagVar ->
                                            pure (Just (shrinkRowCount (addFilter ("(not " ++ flagVar ++ ")") st)), fs)
                                        Nothing ->
                                            pure (Just (setZeroRows (addFilter "false" st)), fs)
                                _ -> pure (mSt, fs)
                        ("filterAllNothing", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case mSt of
                                Just st ->
                                    let flags = M.elems (stNullFlag st)
                                        st' = foldl (\s fv -> addFilter ("(not " ++ fv ++ ")") s) st flags
                                     in pure (Just (shrinkRowCount st'), fs)
                                Nothing -> pure (Nothing, fs)
                        -- impute @"col" def df
                        ("impute", [defExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let mCol = firstSymMaybe tyArgs
                            case (mSt, mCol) of
                                (Just st, Just colName) ->
                                    case ( M.lookup colName (stColMap st)
                                         , coreToSmtEx cfg exprEnv topExprs st defExpr
                                         ) of
                                        (Just (oldVar, oldSort), Just dRes) ->
                                            let stA = mergeExprAux dRes st
                                                (finalSort, dSmt') = coerceResultSort oldSort (trSort dRes) (trSmt dRes)
                                                (st0, flagVar) = case M.lookup colName (stNullFlag stA) of
                                                    Just fv -> (stA, fv)
                                                    Nothing ->
                                                        let fv = colName ++ "_isJust_" ++ show (stFresh stA)
                                                         in ( stA
                                                                { stVars = stVars stA ++ [SmtVar fv SBool]
                                                                , stFresh = stFresh stA + 1
                                                                , stVarLabels = M.insert fv (colName ++ " isJust") (stVarLabels stA)
                                                                }
                                                            , fv
                                                            )
                                                iteSmt = "(ite " ++ flagVar ++ " " ++ oldVar ++ " " ++ dSmt' ++ ")"
                                                prettyStr = "impute(" ++ colName ++ ", " ++ trPretty dRes ++ ")"
                                                st' =
                                                    addColDef
                                                        "imputed"
                                                        colName
                                                        finalSort
                                                        iteSmt
                                                        Nothing
                                                        prettyStr
                                                        (addObligs (trObligs dRes) st0)
                                             in pure (Just st', fs)
                                        _ ->
                                            pure
                                                ( Nothing
                                                , fs
                                                    ++ [ VerifyFailure
                                                            fnName
                                                            mSpan
                                                            "<impute>"
                                                            colName
                                                            ("translatable default value for impute @" ++ show colName)
                                                            Nothing
                                                            []
                                                            (Just "Could not translate impute default expression (fail-closed).")
                                                       ]
                                                )
                                _ -> pure (mSt, fs)
                        -- Sorting & ordering
                        ("sortBy", [ordsExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure (fmap (applySortOrders exprEnv topExprs ordsExpr) mSt, fs)
                        ("topBy", [offExpr, cntExpr, ordsExpr, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure
                                ( fmap
                                    ( applySliceTopBy exprEnv offExpr cntExpr
                                        . applySortOrders exprEnv topExprs ordsExpr
                                    )
                                    mSt
                                , fs
                                )
                        -- Row slicing (take, takeLast, drop, dropLast, range)
                        (op, [nExpr, dfExpr])
                            | op `elem` ["take", "takeLast"] -> do
                                (mSt, fs) <-
                                    execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                pure (fmap (applyTake exprEnv nExpr) mSt, fs)
                            | op `elem` ["drop", "dropLast"] -> do
                                (mSt, fs) <-
                                    execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                pure (fmap (applyDrop exprEnv nExpr) mSt, fs)
                        ("range", [_, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure (fmap shrinkRowCount mSt, fs)
                        ("shuffle", [_, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure (fmap (\st -> st{stMonotonic = M.empty}) mSt, fs)
                        ("sample", [_, _, dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure (fmap (\st -> shrinkRowCount st{stMonotonic = M.empty}) mSt, fs)
                        -- Distinct: establishes UniqueStrict over all columns!
                        ("distinct", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            pure (fmap applyDistinct mSt, fs)
                        -- Column projection & renaming
                        (op, [dfExpr])
                            | op `elem` ["select", "exclude", "dropColumn", "fromDataFrame"] ->
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        ("cloneColumn", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let syms = mapMaybe isStrLitTy tyArgs
                            case (mSt, syms) of
                                (Just st, oldFs : newFs : _) ->
                                    let oldN = unpackFS oldFs
                                        newN = unpackFS newFs
                                     in pure
                                            ( Just
                                                st
                                                    { stColMap =
                                                        maybe
                                                            (stColMap st)
                                                            (\e -> M.insert newN e (stColMap st))
                                                            (M.lookup oldN (stColMap st))
                                                    , stNullFlag =
                                                        maybe
                                                            (stNullFlag st)
                                                            (\fv -> M.insert newN fv (stNullFlag st))
                                                            (M.lookup oldN (stNullFlag st))
                                                    , stMonotonic =
                                                        maybe
                                                            (stMonotonic st)
                                                            (\m -> M.insert newN m (stMonotonic st))
                                                            (M.lookup oldN (stMonotonic st))
                                                    , stCovers =
                                                        maybe
                                                            (stCovers st)
                                                            (\cv -> M.insert newN cv (stCovers st))
                                                            (M.lookup oldN (stCovers st))
                                                    }
                                            , fs
                                            )
                                _ -> pure (mSt, fs)
                        ("rename", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let symNames = mapMaybe isStrLitTy tyArgs
                            case (mSt, symNames) of
                                (Just st, oldFs : newFs : _) ->
                                    pure (Just (renameColInState (unpackFS oldFs) (unpackFS newFs) st), fs)
                                _ -> pure (mSt, fs)
                        ("renameMany", [dfExpr]) -> do
                            (mSt, fs) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            let ps = case tyArgs of (pTy : _) -> extractSymbolPairs pTy; [] -> []
                            pure (fmap (\st -> foldl (\s (o, n) -> renameColInState o n s) st ps) mSt, fs)
                        ("apply", [fnExpr, dfExpr])
                            | isNewtypeCoercionExpr exprEnv topExprs fnExpr ->
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                        -- GroupBy + Aggregate
                        ("aggregate", [buildExpr, groupedExpr]) ->
                            execAggregate
                                cfg
                                schemas
                                topExprs
                                localVars
                                dfEnv
                                exprEnv
                                fnName
                                mSpan
                                buildExpr
                                groupedExpr
                        -- Checkpoints: verify / enforceChecked (eager & lazy)
                        (op, [csExpr, dfExpr])
                            | op `elem` ["verify", "verifyLazy"] -> do
                                (mSt, fs) <-
                                    execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                case mSt of
                                    Nothing -> pure (Nothing, fs)
                                    Just st -> do
                                        let cs = extractConstraintList exprEnv topExprs csExpr
                                        cFs <-
                                            checkConstraintsAgainstState cfg exprEnv topExprs fnName mSpan "<verify>" st cs
                                        pure (Just st, fs ++ cFs)
                            | op `elem` ["enforceChecked", "enforceLazyChecked"] -> do
                                (mSt, fs) <-
                                    execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                case mSt of
                                    Nothing -> pure (Nothing, fs)
                                    Just st -> do
                                        let cs = extractConstraintList exprEnv topExprs csExpr
                                            st' = foldl (assumeConstraint cfg exprEnv topExprs) st cs
                                        pure (Just st', fs)
                        -- Cross-frame: sameRowCount, rowCountRatio, sameAgg
                        ("sameRowCount", [refExpr, dfExpr]) -> do
                            (mRef, fs1) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan refExpr
                            (mDf, fs2) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case (mRef, mDf) of
                                (Just stRef, Just stDf) -> do
                                    let allVars = nubByName (stVars stRef ++ stVars stDf)
                                        allAsserts = nub (stAsserts stRef ++ stAsserts stDf)
                                        ob = "(= " ++ stRowCount stDf ++ " " ++ stRowCount stRef ++ ")"
                                    res <- liftIO (checkObligation (SmtQuery allVars allAsserts ob))
                                    let mf =
                                            toFailure
                                                fnName
                                                mSpan
                                                "<sameRowCount>"
                                                "nrows"
                                                "nrows(df) == nrows(ref)"
                                                Nothing
                                                Nothing
                                                stDf
                                                res
                                    pure (Just stDf, fs1 ++ fs2 ++ catMaybes [mf])
                                _ -> pure (mDf, fs1 ++ fs2)
                        ("rowCountRatio", [facExpr, refExpr, dfExpr]) -> do
                            (mRef, fs1) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan refExpr
                            (mDf, fs2) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case (mRef, mDf, extractDoubleLit exprEnv facExpr) of
                                (Just stRef, Just stDf, Just fac) -> do
                                    let allVars = nubByName (stVars stRef ++ stVars stDf)
                                        allAsserts = nub (stAsserts stRef ++ stAsserts stDf)
                                        ob =
                                            "(= (to_real "
                                                ++ stRowCount stDf
                                                ++ ") (* "
                                                ++ renderRational (toRational fac)
                                                ++ " (to_real "
                                                ++ stRowCount stRef
                                                ++ ")))"
                                    res <- liftIO (checkObligation (SmtQuery allVars allAsserts ob))
                                    let mf =
                                            toFailure
                                                fnName
                                                mSpan
                                                "<rowCountRatio>"
                                                "nrows"
                                                ("nrows(df) == " ++ show fac ++ " * nrows(ref)")
                                                Nothing
                                                Nothing
                                                stDf
                                                res
                                    pure (Just stDf, fs1 ++ fs2 ++ catMaybes [mf])
                                _ -> pure (mDf, fs1 ++ fs2)
                        ("sameAgg", [refExpr, eRef, eTgt, dfExpr]) -> do
                            (mRef, fs1) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan refExpr
                            (mDf, fs2) <-
                                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                            case (mRef, mDf) of
                                (Just stRef, Just stDf) -> do
                                    case ( coreToSmtEx cfg exprEnv topExprs stRef eRef
                                         , coreToSmtEx cfg exprEnv topExprs stDf eTgt
                                         ) of
                                        (Just r1, Just r2) -> do
                                            let stRef' = mergeExprAux r1 stRef
                                                stDf' = mergeExprAux r2 stDf
                                                allVars = nubByName (stVars stRef' ++ stVars stDf')
                                                allAsserts = nub (stAsserts stRef' ++ stAsserts stDf')
                                                (s, t1, t2) = unifyArith (trSort r1, trSmt r1) (trSort r2, trSmt r2)
                                                ob =
                                                    if isFloatSort s
                                                        then "(fp.eq " ++ t1 ++ " " ++ t2 ++ ")"
                                                        else "(= " ++ t1 ++ " " ++ t2 ++ ")"
                                            res <- liftIO (checkObligation (SmtQuery allVars allAsserts ob))
                                            let mf =
                                                    toFailure
                                                        fnName
                                                        mSpan
                                                        "<sameAgg>"
                                                        "agg"
                                                        (trPretty r2 ++ " == " ++ trPretty r1)
                                                        Nothing
                                                        Nothing
                                                        stDf'
                                                        res
                                            pure (Just stDf, fs1 ++ fs2 ++ catMaybes [mf])
                                        _ ->
                                            pure
                                                ( Just stDf
                                                , fs1
                                                    ++ fs2
                                                    ++ [ VerifyFailure
                                                            fnName
                                                            mSpan
                                                            "<sameAgg>"
                                                            "agg"
                                                            "translatable aggregate expressions"
                                                            Nothing
                                                            []
                                                            (Just "Could not translate sameAgg expressions (fail-closed).")
                                                       ]
                                                )
                                _ -> pure (mDf, fs1 ++ fs2)
                        -- Boundary validation & escape hatches
                        (op, _)
                            | op
                                `elem` [ "freeze"
                                       , "validate"
                                       , "freezeWith"
                                       , "freezeWithConstraints"
                                       , "validateWith"
                                       , "validateWithConstraints"
                                       , "assumeVerified"
                                       , "validateLazy"
                                       , "validateLazyWith"
                                       , "validateLazyWithConstraints"
                                       , "validateLazyRowsOnly"
                                       , "scanParquetVerified"
                                       , "scanParquetBatchVerified"
                                       , "scanCsvVerified"
                                       , "assumeVerifiedLazy"
                                       ] ->
                                case lookupSchemaType schemas (exprType appExpr) of
                                    Just sp -> pure (Just (initStateFromSchema cfg topExprs sp), [])
                                    Nothing -> pure (Nothing, [])
                        ("unsafeFreeze", _) -> pure (Nothing, [])
                        (op, [dfExpr])
                            | op `elem` ["forget", "forgetLazy"] -> do
                                (mSt, fs) <-
                                    execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
                                pure
                                    ( fmap
                                        ( \st ->
                                            st
                                                { stAsserts = []
                                                , stUniqueWitnesses = []
                                                , stMonotonic = M.empty
                                                , stCovers = M.empty
                                                , stTableSums = M.empty
                                                , stEmpirical = S.empty
                                                }
                                        )
                                        mSt
                                    , fs
                                    )
                        -- Modular top-level function call verification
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
                                            execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan argExpr
                                        case (mArgSt, mExpectedIn) of
                                            (Just argSt, Just inSpec) -> do
                                                callFs <-
                                                    checkStateAgainstSchema
                                                        cfg
                                                        topExprs
                                                        (fnName ++ " -> " ++ fName)
                                                        mSpan
                                                        inSpec
                                                        argSt
                                                pure (True, fs1 ++ callFs)
                                            (Nothing, Just inSpec) ->
                                                pure
                                                    ( False
                                                    , fs1
                                                        ++ [ VerifyFailure
                                                                (fnName ++ " -> " ++ fName)
                                                                mSpan
                                                                (lsName inSpec)
                                                                "<call>"
                                                                ("statically verified argument of schema " ++ lsName inSpec)
                                                                Nothing
                                                                []
                                                                ( Just
                                                                    ( "Argument to '"
                                                                        ++ fName
                                                                        ++ "' could not be statically verified (e.g. unsafeFreeze)."
                                                                    )
                                                                )
                                                           ]
                                                    )
                                            (Just argSt, Nothing) -> do
                                                sideFs <-
                                                    checkSideObligs
                                                        (fnName ++ " -> " ++ fName)
                                                        mSpan
                                                        (maybe "<unrefined>" lsName mOut)
                                                        argSt
                                                pure (True, fs1 ++ sideFs)
                                            (Nothing, Nothing) ->
                                                pure (True, fs1)
                                    let allArgsOk = all fst argResults
                                        allCallFs = concatMap snd argResults
                                        outSt = if allArgsOk then fmap (initStateFromSchema cfg topExprs) mOut else Nothing
                                    pure (outSt, allCallFs)
                        _ -> pure (Nothing, [])
            _ -> pure (Nothing, [])

firstSymList :: [Type] -> [String]
firstSymList (kTy : _) = extractSymbolList kTy
firstSymList [] = []

firstSymMaybe :: [Type] -> Maybe String
firstSymMaybe tyArgs = case mapMaybe isStrLitTy tyArgs of
    (s : _) -> Just (unpackFS s)
    [] -> Nothing

nubByName :: [SmtVar] -> [SmtVar]
nubByName = go S.empty
  where
    go _ [] = []
    go seen (v : vs)
        | S.member (svName v) seen = go seen vs
        | otherwise = v : go (S.insert (svName v) seen) vs

renameColInState :: String -> String -> SymState -> SymState
renameColInState oldName newName st =
    st
        { stColMap = case M.lookup oldName (stColMap st) of
            Just entry -> M.insert newName entry (M.delete oldName (stColMap st))
            Nothing -> stColMap st
        , stNullFlag = case M.lookup oldName (stNullFlag st) of
            Just fv -> M.insert newName fv (M.delete oldName (stNullFlag st))
            Nothing -> stNullFlag st
        , stTheseCols = case M.lookup oldName (stTheseCols st) of
            Just ts -> M.insert newName ts (M.delete oldName (stTheseCols st))
            Nothing -> stTheseCols st
        , stMonotonic = case M.lookup oldName (stMonotonic st) of
            Just m -> M.insert newName m (M.delete oldName (stMonotonic st))
            Nothing -> stMonotonic st
        , stCovers = case M.lookup oldName (stCovers st) of
            Just cv -> M.insert newName cv (M.delete oldName (stCovers st))
            Nothing -> stCovers st
        , stTableSums = case M.lookup oldName (stTableSums st) of
            Just sv -> M.insert newName sv (M.delete oldName (stTableSums st))
            Nothing -> stTableSums st
        }

shrinkRowCount :: SymState -> SymState
shrinkRowCount st =
    let idx = stFresh st
        nrNew = "nrows_" ++ show idx
        nrOld = stRowCount st
     in st
            { stVars = stVars st ++ [SmtVar nrNew (SInt Nothing)]
            , stAsserts =
                stAsserts st
                    ++ ["(and (<= 0 " ++ nrNew ++ ") (<= " ++ nrNew ++ " " ++ nrOld ++ "))"]
            , stRowCount = nrNew
            , stCovers = M.empty
            , stTableSums = M.empty
            , stEmpirical = S.empty
            , stFresh = idx + 1
            , stVarLabels = M.insert nrNew "nrows" (stVarLabels st)
            }

setZeroRows :: SymState -> SymState
setZeroRows st =
    let idx = stFresh st
        nrNew = "nrows_" ++ show idx
     in st
            { stVars = stVars st ++ [SmtVar nrNew (SInt Nothing)]
            , stAsserts = stAsserts st ++ ["(= " ++ nrNew ++ " 0)"]
            , stRowCount = nrNew
            , stCovers = M.empty
            , stTableSums = M.empty
            , stFresh = idx + 1
            , stVarLabels = M.insert nrNew "nrows" (stVarLabels st)
            }

applyTake :: M.Map Var CoreExpr -> CoreExpr -> SymState -> SymState
applyTake exprEnv nExpr st =
    let idx = stFresh st
        nrNew = "nrows_" ++ show idx
        nrOld = stRowCount st
        ax = case extractIntLit exprEnv nExpr of
            Just k
                | k <= 0 -> "(= " ++ nrNew ++ " 0)"
                | otherwise ->
                    "(= "
                        ++ nrNew
                        ++ " (ite (<= "
                        ++ nrOld
                        ++ " "
                        ++ renderIntLit k
                        ++ ") "
                        ++ nrOld
                        ++ " "
                        ++ renderIntLit k
                        ++ "))"
            Nothing -> "(and (<= 0 " ++ nrNew ++ ") (<= " ++ nrNew ++ " " ++ nrOld ++ "))"
     in st
            { stVars = stVars st ++ [SmtVar nrNew (SInt Nothing)]
            , stAsserts = stAsserts st ++ [ax]
            , stRowCount = nrNew
            , stCovers = M.empty
            , stTableSums = M.empty
            , stFresh = idx + 1
            , stVarLabels = M.insert nrNew "nrows" (stVarLabels st)
            }

applyDrop :: M.Map Var CoreExpr -> CoreExpr -> SymState -> SymState
applyDrop exprEnv nExpr st =
    let idx = stFresh st
        nrNew = "nrows_" ++ show idx
        nrOld = stRowCount st
        ax = case extractIntLit exprEnv nExpr of
            Just k
                | k <= 0 -> "(= " ++ nrNew ++ " " ++ nrOld ++ ")"
                | otherwise ->
                    "(= "
                        ++ nrNew
                        ++ " (ite (>= "
                        ++ nrOld
                        ++ " "
                        ++ renderIntLit k
                        ++ ") (- "
                        ++ nrOld
                        ++ " "
                        ++ renderIntLit k
                        ++ ") 0))"
            Nothing -> "(and (<= 0 " ++ nrNew ++ ") (<= " ++ nrNew ++ " " ++ nrOld ++ "))"
     in st
            { stVars = stVars st ++ [SmtVar nrNew (SInt Nothing)]
            , stAsserts = stAsserts st ++ [ax]
            , stRowCount = nrNew
            , stCovers = M.empty
            , stTableSums = M.empty
            , stFresh = idx + 1
            , stVarLabels = M.insert nrNew "nrows" (stVarLabels st)
            }

applySliceTopBy ::
    M.Map Var CoreExpr -> CoreExpr -> CoreExpr -> SymState -> SymState
applySliceTopBy exprEnv offExpr cntExpr st =
    applyTake exprEnv cntExpr (applyDrop exprEnv offExpr st)

applySortOrders ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> SymState -> SymState
applySortOrders exprEnv topExprs ordsExpr st =
    case extractFirstSortOrder exprEnv topExprs ordsExpr of
        Just (colName, isAsc) ->
            let isStrict = hasStrictUniqueFast [colName] st
                m = if isAsc then MonoAsc isStrict else MonoDesc isStrict
             in st{stMonotonic = M.singleton colName m}
        Nothing -> st{stMonotonic = M.empty}

extractFirstSortOrder ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Maybe (String, Bool)
extractFirstSortOrder exprEnv topExprs = go (12 :: Int) exprEnv
  where
    go 0 _ _ = Nothing
    go fuel env e = case peel e of
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) env rhs
        app -> case collectArgsPeeling app of
            (Var con, allArgs)
                | occNameString (getOccName con) == ":" ->
                    case filterValArgs allArgs of
                        (hdE : _) -> extractOrderItem env hdE
                        _ -> Nothing
                | occNameString (getOccName con) == "build" ->
                    case filterValArgs allArgs of
                        [lamE] ->
                            let (bs, body) = collectBinders (peel lamE)
                                valBs = [b | b <- bs, not (isTyVar b)]
                             in case valBs of
                                    (cVar : _) -> goBuild env cVar body
                                    _ -> Nothing
                        _ -> Nothing
            _ -> Nothing
    goBuild env cVar expr = case peel expr of
        Let (NonRec v rhs) body -> goBuild (M.insert v rhs env) cVar body
        e -> case collectArgsPeeling e of
            (Var f, allArgs)
                | f == cVar ->
                    case filterValArgs allArgs of
                        (hdE : _) -> extractOrderItem env hdE
                        _ -> Nothing
            _ -> Nothing
    extractOrderItem env ex = case collectArgsPeeling (peel ex) of
        (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
            (op, [colExpr])
                | op `elem` ["Asc", "asc"] ->
                    (,True) <$> extractBareColName env colExpr
                | op `elem` ["Desc", "desc"] ->
                    (,False) <$> extractBareColName env colExpr
            _ -> Nothing
        _ -> Nothing

extractBareColName :: M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractBareColName env = go (8 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Var v | Just rhs <- M.lookup v env -> go (fuel - 1) rhs
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                tyArgs = [t | Type t <- allArgs]
                valArgs = filterValArgs allArgs
             in case peel hd of
                    Var f -> case (occNameString (getOccName f), valArgs) of
                        ("col", []) -> firstSymMaybe tyArgs
                        ("fromLabel", []) -> firstSymMaybe tyArgs
                        ("Col", [nameE]) -> extractStringLit env nameE
                        ("TExpr", [inner]) -> go (fuel - 1) inner
                        _ -> Nothing
                    _ -> Nothing

applyDistinct :: SymState -> SymState
applyDistinct st =
    let idx = stFresh st
        nrNew = "nrows_" ++ show idx
        nrOld = stRowCount st
        allKVs =
            [ UniqueKeyVar v (M.lookup c (stNullFlag st)) s
            | (c, (v, s)) <- M.toList (stColMap st)
            ]
        alreadyUnique = any (\uw -> uwPolicy uw == UPStrict) (stUniqueWitnesses st)
        nrAx =
            if alreadyUnique
                then "(= " ++ nrNew ++ " " ++ nrOld ++ ")"
                else
                    "(and (<= 0 "
                        ++ nrNew
                        ++ ") (<= "
                        ++ nrNew
                        ++ " "
                        ++ nrOld
                        ++ ") (=> (>= "
                        ++ nrOld
                        ++ " 1) (>= "
                        ++ nrNew
                        ++ " 1)))"
        uw' =
            if null allKVs
                then stUniqueWitnesses st
                else nub (UniqueWitness UPStrict allKVs : stUniqueWitnesses st)
     in st
            { stVars = stVars st ++ [SmtVar nrNew (SInt Nothing)]
            , stAsserts = stAsserts st ++ [nrAx]
            , stRowCount = nrNew
            , stUniqueWitnesses = uw'
            , stTableSums = if alreadyUnique then stTableSums st else M.empty
            , stFresh = idx + 1
            , stVarLabels = M.insert nrNew "nrows" (stVarLabels st)
            }

-- * Column write & deriveMany

execColWrite ::
    VerifyConfig ->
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
execColWrite cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan tag tyArgs valExpr dfExpr = do
    (mSt, fs) <-
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
    let mColName = firstSymMaybe tyArgs
    case (mSt, mColName) of
        (Just st, Just colName) ->
            case stepColWrite cfg exprEnv topExprs fnName mSpan tag colName valExpr st of
                Left failItem -> pure (Nothing, fs ++ [failItem])
                Right st' -> pure (Just st', fs)
        _ -> pure (mSt, fs)

stepColWrite ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    String ->
    CoreExpr ->
    SymState ->
    Either VerifyFailure SymState
stepColWrite cfg exprEnv topExprs fnName mSpan tag colName valExpr st =
    let targetSort = exprResultSort cfg valExpr
     in case coreToSmtEx cfg exprEnv topExprs st valExpr of
            Just r ->
                let st0 = mergeExprAux r st
                    (finalSort, smtFinal) = coerceResultSort targetSort (trSort r) (trSmt r)
                    writeOvf = case (finalSort, trSort r) of
                        (SInt (Just (lo, hi)), SInt Nothing) ->
                            intOverflowOb (SInt (Just (lo, hi))) smtFinal (trPretty r)
                        _ -> []
                    fpObs =
                        [ ( "<fp-finite>"
                          , "result is finite (not NaN/Inf): " ++ trPretty r
                          , "(and (not (fp.isNaN "
                                ++ smtFinal
                                ++ ")) (not (fp.isInfinite "
                                ++ smtFinal
                                ++ ")))"
                          )
                        | isFloatSort finalSort
                        ]
                 in Right $
                        addColDef tag colName finalSort smtFinal (trJust r) (trPretty r) $
                            addObligs (trObligs r ++ writeOvf ++ fpObs) st0
            Nothing ->
                Left
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSpan = mSpan
                        , vfSchema = "<column-write>"
                        , vfColumn = colName
                        , vfRequired = "translatable expression for column '" ++ colName ++ "'"
                        , vfDerived = Just "<opaque>"
                        , vfModel = []
                        , vfNote =
                            Just
                                "Expression contains an unsupported or partial operation (e.g. opaque UDF, sqrt). Validate at runtime with 'validate' or mark explicitly with 'assumeVerified'."
                        }

foldDerives ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    SymState ->
    [(String, CoreExpr)] ->
    [VerifyFailure] ->
    CoreM (Maybe SymState, [VerifyFailure])
foldDerives _ _ _ _ _ st [] fs = pure (Just st, fs)
foldDerives cfg exprEnv topExprs fnName mSpan st ((cName, valE) : rest) fs =
    case stepColWrite cfg exprEnv topExprs fnName mSpan "derived" cName valE st of
        Left failItem -> pure (Nothing, fs ++ [failItem])
        Right st' -> foldDerives cfg exprEnv topExprs fnName mSpan st' rest fs

-- * Join Symbolic Execution (INNER, LEFT, RIGHT, FULL_OUTER, join, joinOn)

execJoin ::
    VerifyConfig ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    [String] ->
    [(String, String)] ->
    CoreExpr ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execJoin cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan jt keys renRight leftExpr rightExpr = do
    (mL, fsL) <-
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
    (mR, fsR) <-
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
    case (mL, mR) of
        (Just stL, Just stR0) -> do
            let stR = foldl (\s (o, n) -> renameColInState o n s) stR0 renRight
                idx = stFresh stL + stFresh stR + 1
                pfx = "r" ++ show idx ++ "_"
                stR' = prefixSymState pfx "right." stR
                nrOut = "nrows_" ++ show idx
                nrL = stRowCount stL
                nrR = stRowCount stR'
            rKeysStrict <- isStrictUniqueIn stR' keys
            lKeysStrict <- isStrictUniqueIn stL keys
            let fkLR = S.member (keys, nrR) (stForeignKeys stL)
                keyEqOne k = case (M.lookup k (stColMap stL), M.lookup k (stColMap stR')) of
                    (Just (vL, sL), Just (vR, sR)) ->
                        let (s, tL, tR) = unifyArith (sL, vL) (sR, vR)
                            valEq =
                                if isFloatSort s
                                    then "(fp.eq " ++ tL ++ " " ++ tR ++ ")"
                                    else "(= " ++ tL ++ " " ++ tR ++ ")"
                         in case (M.lookup k (stNullFlag stL), M.lookup k (stNullFlag stR')) of
                                (Nothing, Nothing) -> Just valEq
                                (Just jL, Nothing) -> Just ("(and " ++ jL ++ " " ++ valEq ++ ")")
                                (Nothing, Just jR) -> Just ("(and " ++ jR ++ " " ++ valEq ++ ")")
                                (Just jL, Just jR) ->
                                    Just ("(and (= " ++ jL ++ " " ++ jR ++ ") (=> " ++ jL ++ " " ++ valEq ++ "))")
                    _ -> Nothing
                keyEqs = mapMaybe keyEqOne keys
                leftCols = M.keysSet (stColMap stL)
                rightCols = M.keysSet (stColMap stR')
                keySet = S.fromList keys
                colliding = S.toList (S.difference (S.intersection leftCols rightCols) keySet)
                rightUnique =
                    M.filterWithKey
                        (\c _ -> not (S.member c leftCols) && not (S.member c keySet))
                        (stColMap stR')
                leftUnique =
                    M.filterWithKey
                        (\c _ -> not (S.member c rightCols) && not (S.member c keySet))
                        (stColMap stL)
                compoundUnique =
                    [ UniqueWitness UPStrict (uwVars uL ++ uwVars uR)
                    | uL <- stUniqueWitnesses stL
                    , uwPolicy uL == UPStrict
                    , uR <- stUniqueWitnesses stR'
                    , uwPolicy uR == UPStrict
                    ]
            case jt of
                "INNER" -> do
                    let nrAx =
                            "(and (>= "
                                ++ nrOut
                                ++ " 0)"
                                ++ " (<= "
                                ++ nrOut
                                ++ " (* "
                                ++ nrL
                                ++ " "
                                ++ nrR
                                ++ "))"
                                ++ (if rKeysStrict then " (<= " ++ nrOut ++ " " ++ nrL ++ ")" else "")
                                ++ (if rKeysStrict && fkLR then " (= " ++ nrOut ++ " " ++ nrL ++ ")" else "")
                                ++ (if lKeysStrict then " (<= " ++ nrOut ++ " " ++ nrR ++ ")" else "")
                                ++ ")"
                        theseCols =
                            M.fromList
                                [ (c, TheseSym vL sL "true" vR sR "true")
                                | c <- colliding
                                , Just (vL, sL) <- [M.lookup c (stColMap stL)]
                                , Just (vR, sR) <- [M.lookup c (stColMap stR')]
                                ]
                        uws =
                            nub $
                                [u | rKeysStrict, u <- stUniqueWitnesses stL]
                                    ++ [u | lKeysStrict, u <- stUniqueWitnesses stR']
                                    ++ compoundUnique
                        joined =
                            SymState
                                { stVars = stVars stL ++ stVars stR' ++ [SmtVar nrOut (SInt Nothing)]
                                , stColMap = M.union (stColMap stL) rightUnique
                                , stNullFlag =
                                    M.union
                                        (stNullFlag stL)
                                        (M.restrictKeys (stNullFlag stR') (M.keysSet rightUnique))
                                , stTheseCols = M.union theseCols (M.union (stTheseCols stL) (stTheseCols stR'))
                                , stAsserts = stAsserts stL ++ stAsserts stR' ++ keyEqs ++ [nrAx]
                                , stObligs = stObligs stL ++ stObligs stR'
                                , stRowCount = nrOut
                                , stUniqueWitnesses = uws
                                , stMonotonic = M.empty
                                , stCovers = M.empty
                                , stTableSums = M.empty
                                , stEmpirical = S.empty
                                , stForeignKeys = S.empty
                                , stFresh = idx + 1
                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                , stVarLabels =
                                    M.insert nrOut "nrows" (M.union (stVarLabels stL) (stVarLabels stR'))
                                }
                    pure (Just joined, fsL ++ fsR)
                "LEFT" -> do
                    let matchVar = "matched_" ++ show idx
                        qualify a = "(=> " ++ matchVar ++ " " ++ a ++ ")"
                        -- Compose right nullability with matchVar!
                        (rNullVars, rNullAsserts, rNullMap) =
                            composeJoinNulls matchVar idx (M.keys rightUnique) (stNullFlag stR')
                        nrAx =
                            if rKeysStrict
                                then "(= " ++ nrOut ++ " " ++ nrL ++ ")"
                                else
                                    "(and (>= "
                                        ++ nrOut
                                        ++ " "
                                        ++ nrL
                                        ++ ") (<= "
                                        ++ nrOut
                                        ++ " (ite (= "
                                        ++ nrR
                                        ++ " 0) "
                                        ++ nrL
                                        ++ " (+ "
                                        ++ nrL
                                        ++ " (* "
                                        ++ nrL
                                        ++ " "
                                        ++ nrR
                                        ++ ")))))"
                        theseCols =
                            M.fromList
                                [ (c, TheseSym vL sL "true" vR sR matchVar)
                                | c <- colliding
                                , Just (vL, sL) <- [M.lookup c (stColMap stL)]
                                , Just (vR, sR) <- [M.lookup c (stColMap stR')]
                                ]
                        rDowngraded =
                            [ UniqueWitness UPIgnoreAllNulls (map (withNullMap rNullMap) (uwVars uR))
                            | lKeysStrict
                            , uR <- stUniqueWitnesses stR'
                            , uwPolicy uR == UPStrict
                            ]
                        uws =
                            nub $
                                [u | rKeysStrict, u <- stUniqueWitnesses stL]
                                    ++ rDowngraded
                                    ++ compoundUnique
                        joined =
                            SymState
                                { stVars =
                                    stVars stL
                                        ++ [SmtVar matchVar SBool, SmtVar nrOut (SInt Nothing)]
                                        ++ stVars stR'
                                        ++ rNullVars
                                , stColMap = M.union (stColMap stL) rightUnique
                                , stNullFlag = M.union (stNullFlag stL) rNullMap
                                , stTheseCols = M.union theseCols (M.union (stTheseCols stL) (stTheseCols stR'))
                                , stAsserts =
                                    stAsserts stL
                                        ++ map qualify (stAsserts stR' ++ keyEqs)
                                        ++ rNullAsserts
                                        ++ [nrAx]
                                , stObligs = stObligs stL ++ stObligs stR'
                                , stRowCount = nrOut
                                , stUniqueWitnesses = uws
                                , stMonotonic = M.empty
                                , stCovers = stCovers stL
                                , stTableSums = if rKeysStrict then stTableSums stL else M.empty
                                , stEmpirical = S.empty
                                , stForeignKeys = S.empty
                                , stFresh = idx + 1
                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                , stVarLabels =
                                    M.insert nrOut "nrows"
                                        . M.insert matchVar "leftJoin matched"
                                        $ M.union (stVarLabels stL) (stVarLabels stR')
                                }
                    pure (Just joined, fsL ++ fsR)
                "RIGHT" -> do
                    let matchVar = "matched_" ++ show idx
                        qualify a = "(=> " ++ matchVar ++ " " ++ a ++ ")"
                        (lNullVars, lNullAsserts, lNullMap) =
                            composeJoinNulls matchVar idx (M.keys leftUnique) (stNullFlag stL)
                        nrAx =
                            if lKeysStrict
                                then "(= " ++ nrOut ++ " " ++ nrR ++ ")"
                                else
                                    "(and (>= "
                                        ++ nrOut
                                        ++ " "
                                        ++ nrR
                                        ++ ") (<= "
                                        ++ nrOut
                                        ++ " (ite (= "
                                        ++ nrL
                                        ++ " 0) "
                                        ++ nrR
                                        ++ " (+ "
                                        ++ nrR
                                        ++ " (* "
                                        ++ nrL
                                        ++ " "
                                        ++ nrR
                                        ++ ")))))"
                        theseCols =
                            M.fromList
                                [ (c, TheseSym vL sL matchVar vR sR "true")
                                | c <- colliding
                                , Just (vL, sL) <- [M.lookup c (stColMap stL)]
                                , Just (vR, sR) <- [M.lookup c (stColMap stR')]
                                ]
                        uws =
                            nub $
                                [u | lKeysStrict, u <- stUniqueWitnesses stR']
                                    ++ compoundUnique
                        joined =
                            SymState
                                { stVars =
                                    stVars stL
                                        ++ [SmtVar matchVar SBool, SmtVar nrOut (SInt Nothing)]
                                        ++ stVars stR'
                                        ++ lNullVars
                                , stColMap = M.union (stColMap stR') leftUnique
                                , stNullFlag = M.union (stNullFlag stR') lNullMap
                                , stTheseCols = M.union theseCols (M.union (stTheseCols stL) (stTheseCols stR'))
                                , stAsserts =
                                    stAsserts stR'
                                        ++ map qualify (stAsserts stL ++ keyEqs)
                                        ++ lNullAsserts
                                        ++ [nrAx]
                                , stObligs = stObligs stL ++ stObligs stR'
                                , stRowCount = nrOut
                                , stUniqueWitnesses = uws
                                , stMonotonic = M.empty
                                , stCovers = stCovers stR'
                                , stTableSums = if lKeysStrict then stTableSums stR' else M.empty
                                , stEmpirical = S.empty
                                , stForeignKeys = S.empty
                                , stFresh = idx + 1
                                , stDerived = M.union (stDerived stR') (stDerived stL)
                                , stVarLabels =
                                    M.insert nrOut "nrows"
                                        . M.insert matchVar "rightJoin matched"
                                        $ M.union (stVarLabels stL) (stVarLabels stR')
                                }
                    pure (Just joined, fsL ++ fsR)
                "FULL_OUTER" -> do
                    let leftPres = "left_pres_" ++ show idx
                        rightPres = "right_pres_" ++ show idx
                        qualL a = "(=> " ++ leftPres ++ " " ++ a ++ ")"
                        qualR a = "(=> " ++ rightPres ++ " " ++ a ++ ")"
                        qualBoth a = "(=> (and " ++ leftPres ++ " " ++ rightPres ++ ") " ++ a ++ ")"
                        (lNullVars, lNullAsserts, lNullMap) =
                            composeJoinNulls leftPres idx (M.keys leftUnique) (stNullFlag stL)
                        (rNullVars, rNullAsserts, rNullMap) =
                            composeJoinNulls rightPres (idx + 1) (M.keys rightUnique) (stNullFlag stR')
                        -- Coalesced key columns: if leftPres then vL else vR
                        (kVars, kAsserts, kColMap, kNullMap, kObs) =
                            coalesceOuterKeys idx leftPres rightPres keys stL stR'
                        nrAx =
                            "(and (>= "
                                ++ nrOut
                                ++ " "
                                ++ nrL
                                ++ ") (>= "
                                ++ nrOut
                                ++ " "
                                ++ nrR
                                ++ ")"
                                ++ ( if lKeysStrict && rKeysStrict
                                        then " (<= " ++ nrOut ++ " (+ " ++ nrL ++ " " ++ nrR ++ "))"
                                        else ""
                                   )
                                ++ ")"
                        keysNonNull =
                            all
                                (\k -> not (M.member k (stNullFlag stL)) && not (M.member k (stNullFlag stR')))
                                keys
                        uws =
                            [ UniqueWitness
                                UPStrict
                                [UniqueKeyVar v Nothing s | k <- keys, Just (v, s) <- [M.lookup k kColMap]]
                            | lKeysStrict && rKeysStrict && keysNonNull && not (null keys)
                            ]
                        theseCols =
                            M.fromList
                                [ (c, TheseSym vL sL leftPres vR sR rightPres)
                                | c <- colliding
                                , Just (vL, sL) <- [M.lookup c (stColMap stL)]
                                , Just (vR, sR) <- [M.lookup c (stColMap stR')]
                                ]
                        baseAsserts =
                            ("(or " ++ leftPres ++ " " ++ rightPres ++ ")")
                                : map qualL (stAsserts stL)
                                ++ map qualR (stAsserts stR')
                                ++ map qualBoth keyEqs
                                ++ lNullAsserts
                                ++ rNullAsserts
                                ++ kAsserts
                                ++ [nrAx]
                        joined =
                            SymState
                                { stVars =
                                    stVars stL
                                        ++ stVars stR'
                                        ++ [SmtVar leftPres SBool, SmtVar rightPres SBool, SmtVar nrOut (SInt Nothing)]
                                        ++ lNullVars
                                        ++ rNullVars
                                        ++ kVars
                                , stColMap = M.union kColMap (M.union leftUnique rightUnique)
                                , stNullFlag = M.union kNullMap (M.union lNullMap rNullMap)
                                , stTheseCols = M.union theseCols (M.union (stTheseCols stL) (stTheseCols stR'))
                                , stAsserts = baseAsserts
                                , stObligs =
                                    stObligs stL ++ stObligs stR' ++ [(c, d, baseAsserts, ob) | (c, d, ob) <- kObs]
                                , stRowCount = nrOut
                                , stUniqueWitnesses = uws
                                , stMonotonic = M.empty
                                , stCovers = M.empty
                                , stTableSums = M.empty
                                , stEmpirical = S.empty
                                , stForeignKeys = S.empty
                                , stFresh = idx + 2
                                , stDerived = M.union (stDerived stL) (stDerived stR')
                                , stVarLabels =
                                    M.insert nrOut "nrows"
                                        . M.insert leftPres "fullOuter left present"
                                        . M.insert rightPres "fullOuter right present"
                                        $ M.union (stVarLabels stL) (stVarLabels stR')
                                }
                    pure (Just joined, fsL ++ fsR)
                _ -> pure (Nothing, fsL ++ fsR)
        _ -> pure (Nothing, fsL ++ fsR)

composeJoinNulls ::
    String ->
    Int ->
    [String] ->
    M.Map String String ->
    ([SmtVar], [String], M.Map String String)
composeJoinNulls matchVar idx cols origNulls =
    let step c (vs, as, mp) =
            let jv = c ++ "_jnull_" ++ show idx
                rhs = case M.lookup c origNulls of
                    Nothing -> matchVar
                    Just origJ -> "(and " ++ matchVar ++ " " ++ origJ ++ ")"
             in ( SmtVar jv SBool : vs
                , ("(= " ++ jv ++ " " ++ rhs ++ ")") : as
                , M.insert c jv mp
                )
     in foldr step ([], [], M.empty) cols

coalesceOuterKeys ::
    Int ->
    String ->
    String ->
    [String] ->
    SymState ->
    SymState ->
    ( [SmtVar]
    , [String]
    , M.Map String (String, SmtSort)
    , M.Map String String
    , [(String, String, String)]
    )
coalesceOuterKeys idx leftPres rightPres keys stL stR' =
    foldr step ([], [], M.empty, M.empty, []) keys
  where
    step k (vs, as, cm, nm, obs) = case (M.lookup k (stColMap stL), M.lookup k (stColMap stR')) of
        (Just (vL, sL), Just (vR, sR)) ->
            let kv = k ++ "_fo_" ++ show idx
                (s, tL, tR) = unifyArith (sL, vL) (sR, vR)
                valDef = "(= " ++ kv ++ " (ite " ++ leftPres ++ " " ++ tL ++ " " ++ tR ++ "))"
                jL = M.findWithDefault "true" k (stNullFlag stL)
                jR = M.findWithDefault "true" k (stNullFlag stR')
                jv = k ++ "_foj_" ++ show idx
                jDef =
                    "(= "
                        ++ jv
                        ++ " (or (and "
                        ++ leftPres
                        ++ " "
                        ++ jL
                        ++ ") (and "
                        ++ rightPres
                        ++ " "
                        ++ jR
                        ++ ")))"
                -- assembleFullOuter crashes if both sides of key are Nothing!
                safeOb =
                    [ ( "<fullOuter-null-key>"
                      , "fullOuterJoin key '" ++ k ++ "' cannot be Nothing on both sides"
                      , "(or (and "
                            ++ leftPres
                            ++ " "
                            ++ jL
                            ++ ") (and "
                            ++ rightPres
                            ++ " "
                            ++ jR
                            ++ "))"
                      )
                    | M.member k (stNullFlag stL) || M.member k (stNullFlag stR')
                    ]
             in ( SmtVar kv s : SmtVar jv SBool : vs
                , valDef : jDef : as
                , M.insert k (kv, s) cm
                , M.insert k jv nm
                , safeOb ++ obs
                )
        _ -> (vs, as, cm, nm, obs)

withNullMap :: M.Map String String -> UniqueKeyVar -> UniqueKeyVar
withNullMap _ kv = kv

-- * Append & Set Operations

execAppend ::
    VerifyConfig ->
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
execAppend cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr rightExpr = do
    (mL, fsL) <-
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
    (mR, fsR) <-
        execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
    case (mL, mR) of
        (Just stL, Just stR) -> do
            let idx = stFresh stL + stFresh stR + 1
                stR' = prefixSymState ("a" ++ show idx ++ "_") "right." stR
                fromLeft = "from_left_" ++ show idx
                nrOut = "nrows_" ++ show idx
                nrAx = "(= " ++ nrOut ++ " (+ " ++ stRowCount stL ++ " " ++ stRowCount stR' ++ "))"
                -- Build unified column SSA vars via ite fromLeft colL colR
                cols = M.keys (stColMap stL)
                buildCol c (vs, as, cm, nm, lbls) =
                    case (M.lookup c (stColMap stL), M.lookup c (stColMap stR')) of
                        (Just (vL, sL), Just (vR, sR)) ->
                            let cv = c ++ "_app_" ++ show idx
                                (s, tL, tR) = unifyArith (sL, vL) (sR, vR)
                                eqA = "(= " ++ cv ++ " (ite " ++ fromLeft ++ " " ++ tL ++ " " ++ tR ++ "))"
                                (nVs, nAs, nm') = case (M.lookup c (stNullFlag stL), M.lookup c (stNullFlag stR')) of
                                    (Nothing, Nothing) -> ([], [], nm)
                                    (mjL, mjR) ->
                                        let jv = c ++ "_appj_" ++ show idx
                                            jL = fromMaybe "true" mjL
                                            jR = fromMaybe "true" mjR
                                         in ( [SmtVar jv SBool]
                                            , ["(= " ++ jv ++ " (ite " ++ fromLeft ++ " " ++ jL ++ " " ++ jR ++ "))"]
                                            , M.insert c jv nm
                                            )
                             in ( SmtVar cv s : nVs ++ vs
                                , eqA : nAs ++ as
                                , M.insert c (cv, s) cm
                                , nm'
                                , M.insert cv c lbls
                                )
                        _ -> (vs, as, cm, nm, lbls)
                (cVs, cAs, cMap, nMap, cLbls) = foldr buildCol ([], [], M.empty, M.empty, M.empty) cols
                -- Check which unique sets hold across append via disjointness
                candidateColSets =
                    nub $
                        [ [ c
                          | (c, (v, _)) <- M.toList (stColMap stL)
                          , any (\uk -> ukValVar uk == v) (uwVars uw)
                          ]
                        | uw <- stUniqueWitnesses stL
                        ]
            keptUnique <- forM candidateColSets $ \cs -> do
                if null cs
                    then pure Nothing
                    else do
                        okL <- isStrictUniqueIn stL cs
                        okR <- isStrictUniqueIn stR' cs
                        if not (okL && okR)
                            then pure Nothing
                            else do
                                disjoint <- checkCrossPartitionDisjoint stL stR' cs
                                if disjoint
                                    then
                                        pure $
                                            Just $
                                                UniqueWitness
                                                    UPStrict
                                                    [ UniqueKeyVar v (M.lookup c nMap) s
                                                    | c <- cs
                                                    , Just (v, s) <- [M.lookup c cMap]
                                                    ]
                                    else pure Nothing
            let qualL a = "(=> " ++ fromLeft ++ " " ++ a ++ ")"
                qualR a = "(=> (not " ++ fromLeft ++ ") " ++ a ++ ")"
                stOut =
                    SymState
                        { stVars =
                            stVars stL
                                ++ stVars stR'
                                ++ [SmtVar fromLeft SBool, SmtVar nrOut (SInt Nothing)]
                                ++ cVs
                        , stColMap = cMap
                        , stNullFlag = nMap
                        , stTheseCols = M.empty
                        , stAsserts =
                            map qualL (stAsserts stL) ++ map qualR (stAsserts stR') ++ cAs ++ [nrAx]
                        , stObligs = stObligs stL ++ stObligs stR'
                        , stRowCount = nrOut
                        , stUniqueWitnesses = catMaybes keptUnique
                        , stMonotonic = M.empty
                        , stCovers = M.unionWith S.union (stCovers stL) (stCovers stR')
                        , stTableSums = M.empty
                        , stEmpirical = S.empty
                        , stForeignKeys = S.empty
                        , stFresh = idx + 1
                        , stDerived = M.empty
                        , stVarLabels =
                            M.insert
                                nrOut
                                "nrows"
                                (M.union cLbls (M.union (stVarLabels stL) (stVarLabels stR')))
                        }
            pure (Just stOut, fsL ++ fsR)
        _ -> pure (Nothing, fsL ++ fsR)

checkCrossPartitionDisjoint :: SymState -> SymState -> [String] -> CoreM Bool
checkCrossPartitionDisjoint stL stR' cols = do
    let vars = nubByName (stVars stL ++ stVars stR')
        asserts = stAsserts stL ++ stAsserts stR'
        diffs =
            [ let (s, tL, tR) = unifyArith (sL, vL) (sR, vR)
                  valEq =
                    if isFloatSort s
                        then "(fp.eq " ++ tL ++ " " ++ tR ++ ")"
                        else "(= " ++ tL ++ " " ++ tR ++ ")"
                  eq = case (M.lookup c (stNullFlag stL), M.lookup c (stNullFlag stR')) of
                    (Nothing, Nothing) -> valEq
                    (mjL, mjR) ->
                        let jL = fromMaybe "true" mjL
                            jR = fromMaybe "true" mjR
                         in "(and (= " ++ jL ++ " " ++ jR ++ ") (=> " ++ jL ++ " " ++ valEq ++ "))"
               in "(not " ++ eq ++ ")"
            | c <- cols
            , Just (vL, sL) <- [M.lookup c (stColMap stL)]
            , Just (vR, sR) <- [M.lookup c (stColMap stR')]
            ]
        ob = case diffs of
            [] -> "false"
            [d] -> d
            ds -> "(or " ++ unwords ds ++ ")"
    res <- liftIO (checkObligation (SmtQuery vars asserts ob))
    pure (res == Proven)

execSetOp ::
    VerifyConfig ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    S.Set Var ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    CoreExpr ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execSetOp cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan op leftExpr rightExpr =
    case op of
        "difference" -> do
            (mL, fsL) <-
                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
            (_, fsR) <-
                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
            pure (fmap (applyDistinct . shrinkRowCount) mL, fsL ++ fsR)
        "intersect" -> do
            (mL, fsL) <-
                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan leftExpr
            (mR, fsR) <-
                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan rightExpr
            case (mL, mR) of
                (Just stL, Just stR) ->
                    let idx = stFresh stL + stFresh stR + 1
                        stR' = prefixSymState ("i" ++ show idx ++ "_") "right." stR
                        eqs =
                            [ "(= " ++ vL ++ " " ++ vR ++ ")"
                            | (c, (vL, _)) <- M.toList (stColMap stL)
                            , Just (vR, _) <- [M.lookup c (stColMap stR')]
                            ]
                        stOut =
                            applyDistinct $
                                shrinkRowCount $
                                    stL
                                        { stVars = stVars stL ++ stVars stR'
                                        , stAsserts = stAsserts stL ++ stAsserts stR' ++ eqs
                                        , stObligs = stObligs stL ++ stObligs stR'
                                        , stUniqueWitnesses = nub (stUniqueWitnesses stL ++ stUniqueWitnesses stR')
                                        , stFresh = idx + 1
                                        }
                     in pure (Just stOut, fsL ++ fsR)
                _ -> pure (Nothing, fsL ++ fsR)
        _ -> do
            (mApp, fs) <-
                execAppend
                    cfg
                    schemas
                    topExprs
                    localVars
                    dfEnv
                    exprEnv
                    fnName
                    mSpan
                    leftExpr
                    rightExpr
            pure (fmap applyDistinct mApp, fs)

-- * GroupBy + Aggregate (Witness-Row & Convex-Envelope Summary Axioms)

execAggregate ::
    VerifyConfig ->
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
execAggregate cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan buildExpr groupedExpr =
    case extractGroupBy exprEnv topExprs groupedExpr of
        Nothing ->
            pure
                ( Nothing
                ,
                    [ VerifyFailure
                        fnName
                        mSpan
                        "<aggregate>"
                        "<groupBy>"
                        "direct groupBy input for aggregate"
                        Nothing
                        []
                        (Just "Could not trace grouped dataframe back to groupBy (fail-closed).")
                    ]
                )
        Just (keys, dfExpr) -> do
            (mInSt, fs) <-
                execDF cfg schemas topExprs localVars dfEnv exprEnv fnName mSpan dfExpr
            case mInSt of
                Nothing -> pure (Nothing, fs)
                Just inSt ->
                    case extractAggBindings exprEnv topExprs buildExpr of
                        Nothing ->
                            pure
                                ( Nothing
                                , fs
                                    ++ [ VerifyFailure
                                            fnName
                                            mSpan
                                            "<aggregate>"
                                            "<aggregate>"
                                            "translatable aggregate specification"
                                            Nothing
                                            []
                                            ( Just
                                                "Could not extract column aggregations from aggregate builder (fail-closed)."
                                            )
                                       ]
                                )
                        Just aggSpecs -> do
                            keysAlreadyUnique <- isStrictUniqueIn inSt keys
                            let idx0 = stFresh inSt
                                groupN = "group_n_" ++ show idx0
                                nrOut = "nrows_" ++ show (idx0 + 1)
                                nrIn = stRowCount inSt
                                maxInt = fromIntegral (maxBound :: Int) :: Integer
                                groupSort = SInt (Just (0, maxInt))
                                groupAxiom =
                                    "(and (>= "
                                        ++ groupN
                                        ++ " 1) (<= "
                                        ++ groupN
                                        ++ " "
                                        ++ renderIntLit maxInt
                                        ++ ")"
                                        ++ (if keysAlreadyUnique then " (= " ++ groupN ++ " 1)" else "")
                                        ++ ")"
                                nrOutAx =
                                    if keysAlreadyUnique
                                        then "(= " ++ nrOut ++ " " ++ nrIn ++ ")"
                                        else
                                            "(and (<= 0 "
                                                ++ nrOut
                                                ++ ") (<= "
                                                ++ nrOut
                                                ++ " "
                                                ++ nrIn
                                                ++ ") (=> (= "
                                                ++ nrIn
                                                ++ " 0) (= "
                                                ++ nrOut
                                                ++ " 0)) (=> (>= "
                                                ++ nrIn
                                                ++ " 1) (>= "
                                                ++ nrOut
                                                ++ " 1)))"
                                keyColMap = M.filterWithKey (\k _ -> k `elem` keys) (stColMap inSt)
                                keyNulls = M.filterWithKey (\k _ -> k `elem` keys) (stNullFlag inSt)
                                keyUniqueVars =
                                    [ UniqueKeyVar v (M.lookup k keyNulls) s
                                    | k <- keys
                                    , Just (v, s) <- [M.lookup k keyColMap]
                                    ]
                                keyUniqueWitness =
                                    [UniqueWitness UPStrict keyUniqueVars | not (null keyUniqueVars)]
                                st0 =
                                    inSt
                                        { stVars = stVars inSt ++ [SmtVar groupN groupSort, SmtVar nrOut (SInt Nothing)]
                                        , stColMap = keyColMap
                                        , stNullFlag = keyNulls
                                        , stTheseCols = M.empty
                                        , stAsserts = stAsserts inSt ++ [groupAxiom, nrOutAx]
                                        , stRowCount = nrOut
                                        , stUniqueWitnesses = keyUniqueWitness
                                        , stMonotonic = M.empty
                                        , stCovers = M.restrictKeys (stCovers inSt) (S.fromList keys)
                                        , stTableSums = M.empty
                                        , stEmpirical = S.empty
                                        , stForeignKeys = S.empty
                                        , stFresh = idx0 + 2
                                        , stDerived = M.filterWithKey (\k _ -> k `elem` keys) (stDerived inSt)
                                        , stVarLabels =
                                            M.insert nrOut "nrows"
                                                . M.insert groupN "group_size"
                                                $ stVarLabels inSt
                                        }
                                keyFixedVars =
                                    S.fromList $
                                        stRowCount inSt
                                            : [v | (v, _) <- M.elems keyColMap]
                                            ++ M.elems keyNulls
                            (mRes, aggRecs, fs') <-
                                stepAggs
                                    cfg
                                    exprEnv
                                    topExprs
                                    fnName
                                    mSpan
                                    inSt
                                    keyFixedVars
                                    groupN
                                    st0
                                    aggSpecs
                                    []
                                    fs
                            case mRes of
                                Nothing -> pure (Nothing, fs')
                                Just stAgg -> do
                                    stFinal <- addCrossAggRelations inSt groupN aggRecs stAgg
                                    pure (Just stFinal, fs')

data AggRecord = AggRecord
    { arOutVar :: !String
    , arOutSort :: !SmtSort
    , arKind :: !String
    , arInSort :: !SmtSort
    , arInSmt :: !String
    }

stepAggs ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    SymState ->
    S.Set String ->
    String ->
    SymState ->
    [(String, CoreExpr)] ->
    [AggRecord] ->
    [VerifyFailure] ->
    CoreM (Maybe SymState, [AggRecord], [VerifyFailure])
stepAggs _ _ _ _ _ _ _ _ curSt [] recs fs = pure (Just curSt, reverse recs, fs)
stepAggs cfg exprEnv topExprs fnName mSpan inSt fixedVars groupN curSt ((outName, aggExpr) : rest) recs fs = do
    res <-
        applyAggSpec
            cfg
            exprEnv
            topExprs
            fnName
            mSpan
            inSt
            fixedVars
            groupN
            curSt
            outName
            aggExpr
    case res of
        Left failItem -> pure (Nothing, [], fs ++ [failItem])
        Right (nextSt, mRec) ->
            stepAggs
                cfg
                exprEnv
                topExprs
                fnName
                mSpan
                inSt
                fixedVars
                groupN
                nextSt
                rest
                (maybe recs (: recs) mRec)
                fs

applyAggSpec ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    SymState ->
    S.Set String ->
    String ->
    SymState ->
    String ->
    CoreExpr ->
    CoreM (Either VerifyFailure (SymState, Maybe AggRecord))
applyAggSpec cfg exprEnv topExprs fnName mSpan inSt fixedVars groupN curSt outName aggExpr = do
    let outSort = exprResultSort cfg aggExpr
        idx = stFresh curSt
        vName = outName ++ "_" ++ show idx
        baseAxioms = sortAxioms outSort vName
        addAggState extraVars extraAsserts mJust extraObs prettyDesc mTableSum =
            let (jVars, jAsserts, nullMap') = case mJust of
                    Nothing -> ([], [], M.delete outName (stNullFlag curSt))
                    Just jTerm ->
                        let jv = outName ++ "_just_" ++ show idx
                         in ( [SmtVar jv SBool]
                            , ["(= " ++ jv ++ " " ++ jTerm ++ ")"]
                            , M.insert outName jv (stNullFlag curSt)
                            )
                tSums' = case mTableSum of
                    Just tsVar -> M.insert outName tsVar (stTableSums curSt)
                    Nothing -> stTableSums curSt
             in curSt
                    { stVars = stVars curSt ++ [SmtVar vName outSort] ++ extraVars ++ jVars
                    , stColMap = M.insert outName (vName, outSort) (stColMap curSt)
                    , stNullFlag = nullMap'
                    , stAsserts = stAsserts curSt ++ baseAxioms ++ extraAsserts ++ jAsserts
                    , stObligs =
                        stObligs curSt ++ [(c, d, stAsserts inSt, ob) | (c, d, ob) <- extraObs]
                    , stTableSums = tSums'
                    , stFresh = idx + 3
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
        valArgs = filterValArgs allArgs
    case peel hd of
        Var f ->
            let fName = occNameString (getOccName f)
             in case (fName, valArgs) of
                    ("countAll", []) ->
                        pure $
                            Right
                                ( addAggState
                                    []
                                    ["(= " ++ vName ++ " " ++ groupN ++ ")"]
                                    Nothing
                                    []
                                    "countAll"
                                    (Just (stRowCount inSt))
                                , Nothing
                                )
                    ("count", [e]) ->
                        let nullable = isMaybeExpr e || isNullableColExpr e inSt
                            ax =
                                if nullable
                                    then ["(and (<= 0 " ++ vName ++ ") (<= " ++ vName ++ " " ++ groupN ++ "))"]
                                    else ["(= " ++ vName ++ " " ++ groupN ++ ")"]
                         in pure $ Right (addAggState [] ax Nothing [] "count(...)" Nothing, Nothing)
                    ("countDistinct", [e]) ->
                        let nullable = isMaybeExpr e || isNullableColExpr e inSt
                            mCol = extractBareColName exprEnv e
                            colUnique = maybe False (\c -> hasStrictUniqueFast [c] inSt) mCol
                            ax
                                | not nullable && colUnique = ["(= " ++ vName ++ " " ++ groupN ++ ")"]
                                | not nullable =
                                    ["(and (<= 1 " ++ vName ++ ") (<= " ++ vName ++ " " ++ groupN ++ "))"]
                                | otherwise =
                                    ["(and (<= 0 " ++ vName ++ ") (<= " ++ vName ++ " " ++ groupN ++ "))"]
                         in pure $
                                Right (addAggState [] ax Nothing [] "countDistinct(...)" Nothing, Nothing)
                    ("mode", [e]) ->
                        case mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wm_" ++ show idx ++ "_") e of
                            Nothing -> pure (Left (aggFail "mode" "untranslatable argument to mode"))
                            Just (wVars, wAsserts, wSort, wSmt, wPretty, wObs) ->
                                let (_, wSmt') = coerceResultSort outSort wSort wSmt
                                    eqAx =
                                        if isFloatSort outSort
                                            then "(fp.eq " ++ vName ++ " " ++ wSmt' ++ ")"
                                            else "(= " ++ vName ++ " " ++ wSmt' ++ ")"
                                 in pure $
                                        Right
                                            ( addAggState
                                                wVars
                                                (wAsserts ++ [eqAx])
                                                Nothing
                                                wObs
                                                ("mode(" ++ wPretty ++ ")")
                                                Nothing
                                            , Nothing
                                            )
                    ("sum", [e]) ->
                        case ( mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wlo_" ++ show idx ++ "_") e
                             , mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("whi_" ++ show idx ++ "_") e
                             , coreToSmtEx cfg exprEnv topExprs inSt e
                             ) of
                            (Just (vLo, aLo, sLo, tLo, pLo, oLo), Just (vHi, aHi, _, tHi, _, _), Just rIn) -> do
                                let (_, lo') = coerceResultSort outSort sLo tLo
                                    (_, hi') = coerceResultSort outSort sLo tHi
                                    ordAx = smtCmp "<=" outSort lo' hi'
                                    sumBounds =
                                        if isFloatSort outSort
                                            then []
                                            else
                                                let gn = if outSort == SReal then "(to_real " ++ groupN ++ ")" else groupN
                                                 in [ smtCmp "<=" outSort ("(* " ++ gn ++ " " ++ lo' ++ ")") vName
                                                    , smtCmp "<=" outSort vName ("(* " ++ gn ++ " " ++ hi' ++ ")")
                                                    ]
                                    mTSum = extractBareColName exprEnv e >>= \c -> M.lookup c (stTableSums inSt)
                                    st' =
                                        addAggState
                                            (vLo ++ vHi)
                                            (aLo ++ aHi ++ [ordAx] ++ sumBounds)
                                            Nothing
                                            oLo
                                            ("sum(" ++ pLo ++ ")")
                                            mTSum
                                pure $
                                    Right (st', Just (AggRecord vName outSort "sum" (trSort rIn) (trSmt rIn)))
                            _ -> pure (Left (aggFail "sum" "untranslatable argument to sum"))
                    ("sumMaybe", [e]) ->
                        case mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wsm_" ++ show idx ++ "_") e of
                            Just (vW, aW, sW, tW, pW, oW) -> do
                                (geZ, _, _, leZ) <- inferExprBounds inSt sW tW
                                let ax = [cmpZero ">=" outSort vName | geZ] ++ [cmpZero "<=" outSort vName | leZ]
                                pure $
                                    Right
                                        ( addAggState vW (aW ++ ax) Nothing oW ("sumMaybe(" ++ pW ++ ")") Nothing
                                        , Nothing
                                        )
                            Nothing -> pure (Left (aggFail "sumMaybe" "untranslatable argument to sumMaybe"))
                    (op, [e])
                        | op `elem` ["minimum", "maximum", "mean", "median"] ->
                            case ( mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wlo_" ++ show idx ++ "_") e
                                 , mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("whi_" ++ show idx ++ "_") e
                                 , coreToSmtEx cfg exprEnv topExprs inSt e
                                 ) of
                                (Just (vLo, aLo, sLo, tLo, pLo, oLo), Just (vHi, aHi, _, tHi, _, _), Just rIn) ->
                                    let (_, lo') = coerceResultSort outSort sLo tLo
                                        (_, hi') = coerceResultSort outSort sLo tHi
                                        ax = case op of
                                            "minimum" -> [smtCmp "<=" outSort lo' hi', smtEq outSort vName lo']
                                            "maximum" -> [smtCmp "<=" outSort lo' hi', smtEq outSort vName hi']
                                            _ ->
                                                [ smtCmp "<=" outSort lo' hi'
                                                , smtCmp "<=" outSort lo' vName
                                                , smtCmp "<=" outSort vName hi'
                                                ]
                                        st' =
                                            addAggState
                                                (vLo ++ vHi)
                                                (aLo ++ aHi ++ ax)
                                                Nothing
                                                oLo
                                                (op ++ "(" ++ pLo ++ ")")
                                                Nothing
                                     in pure $ Right (st', Just (AggRecord vName outSort op (trSort rIn) (trSmt rIn)))
                                _ -> pure (Left (aggFail op ("untranslatable argument to " ++ op)))
                    ("percentile", [_, e]) ->
                        case ( mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wlo_" ++ show idx ++ "_") e
                             , mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("whi_" ++ show idx ++ "_") e
                             ) of
                            (Just (vLo, aLo, sLo, tLo, pLo, oLo), Just (vHi, aHi, _, tHi, _, _)) ->
                                let (_, lo') = coerceResultSort outSort sLo tLo
                                    (_, hi') = coerceResultSort outSort sLo tHi
                                    ax =
                                        [ smtCmp "<=" outSort lo' hi'
                                        , smtCmp "<=" outSort lo' vName
                                        , smtCmp "<=" outSort vName hi'
                                        ]
                                 in pure $
                                        Right
                                            ( addAggState
                                                (vLo ++ vHi)
                                                (aLo ++ aHi ++ ax)
                                                Nothing
                                                oLo
                                                ("percentile(" ++ pLo ++ ")")
                                                Nothing
                                            , Nothing
                                            )
                            _ -> pure (Left (aggFail "percentile" "untranslatable argument to percentile"))
                    (op, [e])
                        | op `elem` ["variance", "stddev"] ->
                            case ( mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wlo_" ++ show idx ++ "_") e
                                 , mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("whi_" ++ show idx ++ "_") e
                                 ) of
                                (Just (vLo, aLo, sLo, tLo, pLo, oLo), Just (vHi, aHi, _, tHi, _, _)) ->
                                    let (_, lo') = coerceResultSort outSort sLo tLo
                                        (_, hi') = coerceResultSort outSort sLo tHi
                                        spanT = if isFloatSort outSort then "" else "(- " ++ hi' ++ " " ++ lo' ++ ")"
                                        -- Bessel var/sd bounds from [lo, hi]
                                        ax =
                                            [ smtCmp "<=" outSort lo' hi'
                                            , cmpZero ">=" outSort vName
                                            , "(=> (= " ++ groupN ++ " 1) " ++ smtEq outSort vName (zeroLit outSort) ++ ")"
                                            ]
                                                ++ [ smtCmp
                                                        "<="
                                                        outSort
                                                        vName
                                                        ( if op == "variance"
                                                            then "(* 0.5 (* " ++ spanT ++ " " ++ spanT ++ "))"
                                                            else spanT
                                                        )
                                                   | not (isFloatSort outSort)
                                                   ]
                                     in pure $
                                            Right
                                                ( addAggState
                                                    (vLo ++ vHi)
                                                    (aLo ++ aHi ++ ax)
                                                    Nothing
                                                    oLo
                                                    (op ++ "(" ++ pLo ++ ")")
                                                    Nothing
                                                , Nothing
                                                )
                                _ -> pure (Left (aggFail op ("untranslatable argument to " ++ op)))
                    (op, [e])
                        | op `elem` ["meanMaybe", "medianMaybe", "stddevMaybe"] ->
                            case ( mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("wlo_" ++ show idx ++ "_") e
                                 , mkWitnessEval cfg exprEnv topExprs inSt fixedVars ("whi_" ++ show idx ++ "_") e
                                 ) of
                                (Just (vLo, aLo, sLo, tLo, pLo, oLo), Just (vHi, aHi, _, tHi, _, _)) ->
                                    let (_, lo') = coerceResultSort outSort sLo tLo
                                        (_, hi') = coerceResultSort outSort sLo tHi
                                        jVar = outName ++ "_mjust_" ++ show idx
                                        ax =
                                            if op == "stddevMaybe"
                                                then ["(=> " ++ jVar ++ " " ++ cmpZero ">=" outSort vName ++ ")"]
                                                else
                                                    [ smtCmp "<=" outSort lo' hi'
                                                    , "(=> "
                                                        ++ jVar
                                                        ++ " (and "
                                                        ++ smtCmp "<=" outSort lo' vName
                                                        ++ " "
                                                        ++ smtCmp "<=" outSort vName hi'
                                                        ++ "))"
                                                    ]
                                     in pure $
                                            Right
                                                ( addAggState
                                                    (SmtVar jVar SBool : vLo ++ vHi)
                                                    (aLo ++ aHi ++ ax)
                                                    (Just jVar)
                                                    oLo
                                                    (op ++ "(" ++ pLo ++ ")")
                                                    Nothing
                                                , Nothing
                                                )
                                _ -> pure (Left (aggFail op ("untranslatable argument to " ++ op)))
                    _ ->
                        pure
                            (Left (aggFail fName ("unsupported aggregation '" ++ fName ++ "' (fail-closed)")))
        _ ->
            pure (Left (aggFail "<agg>" "unsupported aggregation expression (fail-closed)"))
  where
    aggFail tag noteStr =
        VerifyFailure
            fnName
            mSpan
            "<aggregate>"
            outName
            ("translatable aggregation (" ++ tag ++ ") for '" ++ outName ++ "'")
            (Just "<opaque>")
            []
            (Just noteStr)

-- | Instantiate a witness row sharing @fixedVars@ and translate @e@.
mkWitnessEval ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    SymState ->
    S.Set String ->
    String ->
    CoreExpr ->
    Maybe ([SmtVar], [String], SmtSort, String, String, [(String, String, String)])
mkWitnessEval cfg exprEnv topExprs inSt fixedVars pfx e =
    let wSt = cloneWitnessState fixedVars pfx inSt
     in case coreToSmtEx cfg exprEnv topExprs wSt e of
            Nothing -> Nothing
            Just r ->
                Just
                    ( stVars wSt ++ trExtraVars r
                    , stAsserts wSt ++ trExtraAsserts r
                    , trSort r
                    , trSmt r
                    , trPretty r
                    , trObligs r
                    )

-- | Cross-aggregate dominance and sum/mean conservation relations.
addCrossAggRelations ::
    SymState -> String -> [AggRecord] -> SymState -> CoreM SymState
addCrossAggRelations inSt groupN recs st0 = do
    let pairs = [(a, b) | a <- recs, b <- recs, arOutVar a /= arOutVar b]
    extraAsserts <- fmap concat $ forM pairs $ \(a, b) -> do
        if isFloatSort (arOutSort a) || isFloatSort (arOutSort b)
            then pure []
            else do
                -- Same expression sum & mean identity
                let sameExpr = arInSmt a == arInSmt b
                    sumMeanEq =
                        [ "(= (to_real "
                            ++ arOutVar a
                            ++ ") (* (to_real "
                            ++ groupN
                            ++ ") "
                            ++ arOutVar b
                            ++ "))"
                        | sameExpr && arKind a == "sum" && arKind b == "mean"
                        ]
                -- Dominance: e_a <= e_b on all rows ==> agg(e_a) <= agg(e_b)
                dom <-
                    if arKind a == arKind b
                        && arKind a `elem` ["sum", "mean", "minimum", "maximum", "median"]
                        then do
                            let (s, ta, tb) = unifyArith (arInSort a, arInSmt a) (arInSort b, arInSmt b)
                            ok <- entailsIn inSt (smtCmp "<=" s ta tb)
                            pure
                                [ smtCmp
                                    "<="
                                    (fst (unifyOut (arOutSort a) (arOutSort b)))
                                    (coerceOut (arOutSort a) (arOutSort b) (arOutVar a))
                                    (coerceOut (arOutSort b) (arOutSort a) (arOutVar b))
                                | ok
                                ]
                        else pure []
                -- Exclusive indicators: e_a + e_b <= 1 ==> sum sum <= group_n
                excl <-
                    if arKind a == "sum" && arKind b == "sum" && arOutVar a < arOutVar b
                        then do
                            let (s, ta, tb) = unifyArith (arInSort a, arInSmt a) (arInSort b, arInSmt b)
                                one = if s == SReal then "1.0" else "1"
                            ok <- entailsIn inSt ("(<= (+ " ++ ta ++ " " ++ tb ++ ") " ++ one ++ ")")
                            let sOut = fst (unifyOut (arOutSort a) (arOutSort b))
                                gn = if sOut == SReal then "(to_real " ++ groupN ++ ")" else groupN
                            pure
                                [ "(<= (+ "
                                    ++ coerceOut (arOutSort a) sOut (arOutVar a)
                                    ++ " "
                                    ++ coerceOut (arOutSort b) sOut (arOutVar b)
                                    ++ ") "
                                    ++ gn
                                    ++ ")"
                                | ok
                                ]
                        else pure []
                pure (sumMeanEq ++ dom ++ excl)
    pure st0{stAsserts = stAsserts st0 ++ extraAsserts}
  where
    unifyOut SReal _ = (SReal, ())
    unifyOut _ SReal = (SReal, ())
    unifyOut s _ = (s, ())
    coerceOut (SInt _) SReal t = "(to_real " ++ t ++ ")"
    coerceOut _ _ t = t

-- * Core TExpr -> SMT-LIB2 translator (Row, Nullable, Regex, Agg, Over)

data TransRes = TransRes
    { trSort :: !SmtSort
    , trSmt :: !String
    , trJust :: !(Maybe String)
    , trPretty :: !String
    , trObligs :: ![(String, String, String)]
    , trExtraVars :: ![SmtVar]
    , trExtraAsserts :: ![String]
    }

mergeExprAux :: TransRes -> SymState -> SymState
mergeExprAux r st =
    st
        { stVars = nubByName (stVars st ++ trExtraVars r)
        , stAsserts = stAsserts st ++ trExtraAsserts r
        }

mkRes :: SmtSort -> String -> String -> [(String, String, String)] -> TransRes
mkRes s t p o = TransRes s t Nothing p o [] []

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

coreToSmtEx ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    SymState ->
    CoreExpr ->
    Maybe TransRes
coreToSmtEx cfg exprEnv topExprs st = go (32 :: Int) exprEnv
  where
    colMap = stColMap st
    nullMap = stNullFlag st

    go 0 _ _ = Nothing
    go fuel env e = case peel e of
        Lit l -> literalToSmt cfg l
        Var v
            | Just rhs <- M.lookup v env -> go (fuel - 1) env (snd (collectBinders rhs))
            | Just rhs <- M.lookup v topExprs ->
                go (fuel - 1) env (snd (collectBinders rhs))
            | occNameString (getOccName v) == "True" -> Just (mkRes SBool "true" "True" [])
            | occNameString (getOccName v) == "False" ->
                Just (mkRes SBool "false" "False" [])
            | occNameString (getOccName v) == "countAll" ->
                Just (mkRes (SInt Nothing) (stRowCount st) "countAll" [])
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) ->
                go (fuel - 1) env (snd (collectBinders rhs))
        Let (NonRec v rhs) body -> go fuel (M.insert v rhs env) body
        Let (Rec pairs) body -> go fuel (foldr (uncurry M.insert) env pairs) body
        app ->
            let (hd, allArgs) = collectArgsPeeling app
                tyArgs = [t | Type t <- allArgs]
                valArgs = filterValArgs allArgs
                resSort = exprResultSort cfg app
             in case peel hd of
                    Var f ->
                        let fn = stripWorkerPrefix (occNameString (getOccName f))
                         in case (fn, valArgs) of
                                (_, [])
                                    | Just rhs <- M.lookup f env -> go (fuel - 1) env (snd (collectBinders rhs))
                                    | Just rhs <- M.lookup f topExprs ->
                                        go (fuel - 1) env (snd (collectBinders rhs))
                                ("countAll", []) ->
                                    Just (mkRes (SInt Nothing) (stRowCount st) "countAll" [])
                                ("col", []) -> lookupCol tyArgs resSort
                                ("fromLabel", []) -> lookupCol tyArgs resSort
                                (_, [])
                                    | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding f) ->
                                        go (fuel - 1) env (snd (collectBinders rhs))
                                ("Col", args) | (nameExpr : _) <- reverse args -> do
                                    cName <- extractStringLit env nameExpr
                                    pure (colTransRes cName resSort)
                                ("Lit", args) | (a : _) <- reverse args ->
                                    case (resSort, extractStringLit env a) of
                                        (SString, Just s) ->
                                            Just (mkRes SString ("\"" ++ escapeStr s ++ "\"") (show s) [])
                                        _ -> do
                                            r <- go (fuel - 1) env a
                                            case resSort of
                                                SInt (Just (lo, hi)) ->
                                                    let ovf = intOverflowOb (SInt (Just (lo, hi))) (trSmt r) (trPretty r)
                                                     in Just r{trSort = SInt (Just (lo, hi)), trObligs = trObligs r ++ ovf}
                                                SFloat32 -> Just r{trSort = SFloat32, trSmt = toFloatTerm SFloat32 (trSort r) (trSmt r)}
                                                SFloat64 -> Just r{trSort = SFloat64, trSmt = toFloatTerm SFloat64 (trSort r) (trSmt r)}
                                                SReal -> Just r{trSort = SReal, trSmt = toRealTerm (trSort r) (trSmt r)}
                                                _ -> Just r
                                ("If", args)
                                    | (eExpr : tExpr : cExpr : _) <- reverse args ->
                                        transIte fuel env cExpr tExpr eExpr
                                -- Window function: Over keys inner
                                ("Over", [_, inner]) -> transOver fuel env resSort inner
                                ("over", [inner]) -> transOver fuel env resSort inner
                                -- Whole-table Aggregation inside TExpr!
                                ("Aggregation", [stratE, inner]) -> transTableAgg fuel env resSort stratE inner
                                ("sum", [inner]) -> transNamedAgg fuel env resSort "sum" inner
                                ("mean", [inner]) -> transNamedAgg fuel env resSort "mean" inner
                                ("median", [inner]) -> transNamedAgg fuel env resSort "median" inner
                                ("minimum", [inner]) -> transNamedAgg fuel env resSort "minimum" inner
                                ("maximum", [inner]) -> transNamedAgg fuel env resSort "maximum" inner
                                ("count", [inner]) -> transNamedAgg fuel env resSort "count" inner
                                ("countDistinct", [inner]) -> transNamedAgg fuel env resSort "countDistinct" inner
                                ("stddev", [inner]) -> transNamedAgg fuel env resSort "stddev" inner
                                ("variance", [inner]) -> transNamedAgg fuel env resSort "variance" inner
                                ("mode", [inner]) -> transNamedAgg fuel env resSort "mode" inner
                                ("percentile", [_, inner]) -> transNamedAgg fuel env resSort "percentile" inner
                                ("zScore", [inner]) -> do
                                    rVal <- go (fuel - 1) env inner
                                    rMean <- transNamedAgg fuel env SReal "mean" inner
                                    rSd <- transNamedAgg fuel env SReal "stddev" inner
                                    let valR = toRealTerm (trSort rVal) (trSmt rVal)
                                        divOb = ("<division>", "stddev > 0 for zScore", "(> " ++ trSmt rSd ++ " 0.0)")
                                    Just $
                                        combine3
                                            rVal
                                            rMean
                                            rSd
                                            SReal
                                            ("(/ (- " ++ valR ++ " " ++ trSmt rMean ++ ") " ++ trSmt rSd ++ ")")
                                            ("zScore(" ++ trPretty rVal ++ ")")
                                            [divOb]
                                -- High-level Verify.Expr combinators
                                ("=~", [sExpr, patExpr]) -> transRegexMatch fuel env False sExpr patExpr
                                ("!~", [sExpr, patExpr]) -> transRegexMatch fuel env True sExpr patExpr
                                ("like", [sExpr, patExpr]) -> transLikeMatch fuel env False sExpr patExpr
                                ("notLike", [sExpr, patExpr]) -> transLikeMatch fuel env True sExpr patExpr
                                ("startsWith", [pfxExpr, sExpr]) -> do
                                    pfx <- extractStringLit env pfxExpr
                                    r <- go (fuel - 1) env sExpr
                                    Just
                                        r
                                            { trSort = SBool
                                            , trSmt = "(str.prefixof \"" ++ escapeStr pfx ++ "\" " ++ trSmt r ++ ")"
                                            , trPretty = "startsWith(" ++ show pfx ++ ", " ++ trPretty r ++ ")"
                                            }
                                ("endsWith", [sfxExpr, sExpr]) -> do
                                    sfx <- extractStringLit env sfxExpr
                                    r <- go (fuel - 1) env sExpr
                                    Just
                                        r
                                            { trSort = SBool
                                            , trSmt = "(str.suffixof \"" ++ escapeStr sfx ++ "\" " ++ trSmt r ++ ")"
                                            , trPretty = "endsWith(" ++ show sfx ++ ", " ++ trPretty r ++ ")"
                                            }
                                ("isLower", [sExpr]) -> transRegexStr fuel env False "^[^A-Z]*$" sExpr
                                ("isUpper", [sExpr]) -> transRegexStr fuel env False "^[^a-z]*$" sExpr
                                ("isAlphaText", [sExpr]) -> transRegexStr fuel env False "^[A-Za-z]+$" sExpr
                                ("contains", [needleE, sExpr]) -> do
                                    needle <- extractStringLit env needleE
                                    r <- go (fuel - 1) env sExpr
                                    Just
                                        r
                                            { trSort = SBool
                                            , trSmt = "(str.contains " ++ trSmt r ++ " \"" ++ escapeStr needle ++ "\")"
                                            , trPretty = "contains(" ++ show needle ++ ", " ++ trPretty r ++ ")"
                                            }
                                (".=>.", [pExpr, qExpr]) -> do
                                    rp <- go (fuel - 1) env pExpr
                                    rq <- go (fuel - 1) env qExpr
                                    Just
                                        ( combine2
                                            rp
                                            rq
                                            SBool
                                            ("(=> " ++ trSmt rp ++ " " ++ trSmt rq ++ ")")
                                            (trPretty rp ++ " ==> " ++ trPretty rq)
                                            []
                                        )
                                ("between", [xExpr, tupExpr]) -> case collectArgsPeeling (peel tupExpr) of
                                    (Var c, tArgs) | occNameString (getOccName c) == "(,)" ->
                                        case filterValArgs tArgs of
                                            [loE, hiE] -> do
                                                rx <- go (fuel - 1) env xExpr
                                                rLo <- go (fuel - 1) env loE
                                                rHi <- go (fuel - 1) env hiE
                                                let (s1, tx1, tLo) = unifyArith (trSort rx, trSmt rx) (trSort rLo, trSmt rLo)
                                                    (s2, tx2, tHi) = unifyArith (trSort rx, trSmt rx) (trSort rHi, trSmt rHi)
                                                Just $
                                                    combine3
                                                        rx
                                                        rLo
                                                        rHi
                                                        SBool
                                                        ("(and " ++ smtCmp ">=" s1 tx1 tLo ++ " " ++ smtCmp "<=" s2 tx2 tHi ++ ")")
                                                        (trPretty rx ++ " between (" ++ trPretty rLo ++ ", " ++ trPretty rHi ++ ")")
                                                        []
                                            _ -> Nothing
                                    _ -> Nothing
                                ("strictBetween", [xExpr, tupExpr]) -> case collectArgsPeeling (peel tupExpr) of
                                    (Var c, tArgs) | occNameString (getOccName c) == "(,)" ->
                                        case filterValArgs tArgs of
                                            [loE, hiE] -> do
                                                rx <- go (fuel - 1) env xExpr
                                                rLo <- go (fuel - 1) env loE
                                                rHi <- go (fuel - 1) env hiE
                                                let (s1, tx1, tLo) = unifyArith (trSort rx, trSmt rx) (trSort rLo, trSmt rLo)
                                                    (s2, tx2, tHi) = unifyArith (trSort rx, trSmt rx) (trSort rHi, trSmt rHi)
                                                Just $
                                                    combine3
                                                        rx
                                                        rLo
                                                        rHi
                                                        SBool
                                                        ("(and " ++ smtCmp ">" s1 tx1 tLo ++ " " ++ smtCmp "<" s2 tx2 tHi ++ ")")
                                                        (trPretty rx ++ " strictBetween (" ++ trPretty rLo ++ ", " ++ trPretty rHi ++ ")")
                                                        []
                                            _ -> Nothing
                                    _ -> Nothing
                                ("inSet", [xExpr, listExpr]) -> transInSet fuel env False xExpr listExpr
                                ("notInSet", [xExpr, listExpr]) -> transInSet fuel env True xExpr listExpr
                                ("mostly", [ratioE, condE]) -> do
                                    ratio <- extractDoubleLit env ratioE
                                    rCond <- go (fuel - 1) env condE
                                    -- mostly ratio cond == mean(0/1) >= ratio
                                    let idx = stFresh st
                                        loV = "mostly_lo_" ++ show idx
                                        hiV = "mostly_hi_" ++ show idx
                                        mV = "mostly_m_" ++ show idx
                                        wLo =
                                            cloneWitnessState (S.singleton (stRowCount st)) ("mlo_" ++ show idx ++ "_") st
                                        wHi =
                                            cloneWitnessState (S.singleton (stRowCount st)) ("mhi_" ++ show idx ++ "_") st
                                    rLo <- coreToSmtEx cfg env topExprs wLo condE
                                    rHi <- coreToSmtEx cfg env topExprs wHi condE
                                    let extraVs =
                                            stVars wLo
                                                ++ stVars wHi
                                                ++ trExtraVars rLo
                                                ++ trExtraVars rHi
                                                ++ [SmtVar loV SReal, SmtVar hiV SReal, SmtVar mV SReal]
                                        extraAs =
                                            stAsserts wLo
                                                ++ stAsserts wHi
                                                ++ trExtraAsserts rLo
                                                ++ trExtraAsserts rHi
                                                ++ [ "(= " ++ loV ++ " (ite " ++ trSmt rLo ++ " 1.0 0.0))"
                                                   , "(= " ++ hiV ++ " (ite " ++ trSmt rHi ++ " 1.0 0.0))"
                                                   , "(<= " ++ loV ++ " " ++ hiV ++ ")"
                                                   , "(<= " ++ loV ++ " " ++ mV ++ ")"
                                                   , "(<= " ++ mV ++ " " ++ hiV ++ ")"
                                                   ]
                                        nonEmptyOb =
                                            ("<non-empty>", "non-empty table for mostly", "(>= " ++ stRowCount st ++ " 1)")
                                    Just
                                        TransRes
                                            { trSort = SBool
                                            , trSmt = "(>= " ++ mV ++ " " ++ renderRational (toRational ratio) ++ ")"
                                            , trJust = Nothing
                                            , trPretty = "mostly " ++ show ratio ++ " (" ++ trPretty rCond ++ ")"
                                            , trObligs = trObligs rCond ++ [nonEmptyOb]
                                            , trExtraVars = extraVs
                                            , trExtraAsserts = extraAs
                                            }
                                -- Unary builtin ops
                                ("Unary", args) | (a : opExpr : _) <- reverse args -> do
                                    unTag <- extractBuiltinTag env topExprs opExpr
                                    transUnaryTag fuel env resSort unTag opExpr a
                                -- Binary builtin ops
                                ("Binary", args) | (b : a : opExpr : _) <- reverse args -> do
                                    binTag <- extractBuiltinTag env topExprs opExpr
                                    transBinaryTag fuel env resSort binTag a b
                                -- Nullable combinators (un-inlined)
                                (op, [a])
                                    | op `elem` ["isJust", "isNotNull"] -> transIsJust fuel env False a
                                    | op `elem` ["isNothing", "isNull"] -> transIsJust fuel env True a
                                    | op == "toMaybe" -> do
                                        r <- go (fuel - 1) env a
                                        Just r{trJust = Just "true"}
                                    | op == "fromJust" -> do
                                        r <- go (fuel - 1) env a
                                        let j = fromMaybe "true" (trJust r)
                                            ob = ("<null>", "fromJust on nullable expression: " ++ trPretty r, j)
                                        Just r{trJust = Nothing, trObligs = trObligs r ++ [ob]}
                                ("fromMaybe", [defE, a]) -> do
                                    rDef <- go (fuel - 1) env defE
                                    rA <- go (fuel - 1) env a
                                    let (s, tA, tD) = unifyArith (trSort rA, trSmt rA) (trSort rDef, trSmt rDef)
                                        j = fromMaybe "true" (trJust rA)
                                    Just
                                        ( combine2
                                            rA
                                            rDef
                                            s
                                            ("(ite " ++ j ++ " " ++ tA ++ " " ++ tD ++ ")")
                                            ("fromMaybe(" ++ trPretty rDef ++ ", " ++ trPretty rA ++ ")")
                                            []
                                        )
                                -- Coercions & wrappers
                                (conv, [a])
                                    | conv `elem` ["lit", "fromInteger", "fromIntegral", "toDouble"] -> do
                                        r <- go (fuel - 1) env a
                                        case resSort of
                                            SInt (Just (lo, hi)) ->
                                                let ovf = intOverflowOb (SInt (Just (lo, hi))) (trSmt r) (trPretty r)
                                                 in Just r{trSort = SInt (Just (lo, hi)), trObligs = trObligs r ++ ovf}
                                            SFloat32 -> Just r{trSort = SFloat32, trSmt = toFloatTerm SFloat32 (trSort r) (trSmt r)}
                                            SFloat64 -> Just r{trSort = SFloat64, trSmt = toFloatTerm SFloat64 (trSort r) (trSmt r)}
                                            SReal -> Just r{trSort = SReal, trSmt = toRealTerm (trSort r) (trSmt r)}
                                            _ -> Just r
                                ("lift", [fnExpr, a])
                                    | isNewtypeCoercionExpr env topExprs fnExpr -> do
                                        r <- go (fuel - 1) env a
                                        let (finalSort, ta') = coerceResultSort resSort (trSort r) (trSmt r)
                                        Just r{trSort = finalSort, trSmt = ta'}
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
                                               , "TExpr"
                                               , "fromRational"
                                               , "integerFromInt#"
                                               , "unpackCString#"
                                               , "unpackCStringAscii#"
                                               , "unpackCStringUtf8#"
                                               , "pack"
                                               , "fromString"
                                               ] -> do
                                        r <- go (fuel - 1) env a
                                        case (wrap, resSort) of
                                            ("fromRational", SFloat32) -> Just r{trSort = SFloat32, trSmt = toFloatTerm SFloat32 (trSort r) (trSmt r)}
                                            ("fromRational", SFloat64) -> Just r{trSort = SFloat64, trSmt = toFloatTerm SFloat64 (trSort r) (trSmt r)}
                                            _ -> Just r
                                (op, [nExpr, dExpr])
                                    | op `elem` ["%", ":%"] -> do
                                        n <- extractIntLit env nExpr
                                        d <- extractIntLit env dExpr
                                        if d /= 0
                                            then
                                                let r = n % d
                                                    pStr = show (fromRational r :: Double)
                                                 in if vcFpExact cfg
                                                        then
                                                            let fpS = if resSort == SFloat32 then SFloat32 else SFloat64
                                                             in Just (mkRes fpS (renderFloatLit fpS r) pStr [])
                                                        else Just (mkRes SReal (renderRational r) pStr [])
                                            else Nothing
                                ("not", [a]) -> transUnaryTag fuel env resSort "UNot" app a
                                ("negate", [a]) -> transUnaryTag fuel env resSort "UNegate" app a
                                ("abs", [a]) -> transUnaryTag fuel env resSort "UAbs" app a
                                ("signum", [a]) -> transUnaryTag fuel env resSort "USignum" app a
                                ("length", [a]) -> transUnaryTag fuel env resSort "UTextLength" app a
                                ("relu", [a]) -> transUnaryTag fuel env resSort "URelu" app a
                                (op, [cExpr, tExpr, eExpr])
                                    | op `elem` ["ifThenElse", "caseWhen"] ->
                                        transIte fuel env cExpr tExpr eExpr
                                ("orElse", [a]) -> go (fuel - 1) env a
                                ("min", [a, b]) -> transBinaryTag fuel env resSort "BMin" a b
                                ("max", [a, b]) -> transBinaryTag fuel env resSort "BMax" a b
                                ("div", [a, b]) -> transBinaryTag fuel env resSort "BDiv" a b
                                ("mod", [a, b]) -> transBinaryTag fuel env resSort "BMod" a b
                                ("pow", [a, b]) -> transBinaryTag fuel env resSort "BPow" a b
                                ("daysBetween", [a, b]) -> transBinaryTag fuel env resSort "BDaysBetween" a b
                                ("appendText", [a, b]) -> transBinaryTag fuel env resSort "BConcat" a b
                                (op, [a, b])
                                    | op `elem` [".&&.", ".&&", "and", "&&"] ->
                                        transBinaryTag fuel env resSort "BAnd" a b
                                    | op `elem` [".||.", ".||", "or", "||"] ->
                                        transBinaryTag fuel env resSort "BOr" a b
                                    | Just (smtOp, fpOp, sym) <- matchCmp op -> transCmp fuel env smtOp fpOp sym a b
                                    | op `elem` ["+", ".+.", ".+"] -> binArith fuel env resSort "+" "fp.add RNE" a b
                                    | op `elem` ["-", ".-.", ".-"] -> binArith fuel env resSort "-" "fp.sub RNE" a b
                                    | op `elem` ["*", ".*.", ".*"] -> binArith fuel env resSort "*" "fp.mul RNE" a b
                                    | op `elem` ["/", "./.", "./"] -> transBinaryTag fuel env resSort "BDivide" a b
                                    | op `elem` [".^.", ".^"] -> transBinaryTag fuel env resSort "BPow" a b
                                ("$", [g, x]) -> go (fuel - 1) env (App g x)
                                (op, [x, g]) | op `elem` ["&", "|>"] -> go (fuel - 1) env (App g x)
                                _ -> Nothing
                    _ -> Nothing

    lookupCol tyArgs resSort = case firstSymMaybe tyArgs of
        Just cName -> Just (colTransRes cName resSort)
        Nothing -> Nothing

    colTransRes cName resSort = case M.lookup cName colMap of
        Just (vName, sort) ->
            TransRes sort vName (M.lookup cName nullMap) cName [] [] []
        Nothing ->
            TransRes resSort cName (M.lookup cName nullMap) cName [] [] []

    transIte fuel env cExpr tExpr eExpr = do
        rc <- go (fuel - 1) env cExpr
        rt <- go (fuel - 1) env tExpr
        re <- go (fuel - 1) env eExpr
        let (sort, tt', te') = unifyArith (trSort rt, trSmt rt) (trSort re, trSmt re)
            ot' =
                [ (obCat, desc, "(=> " ++ trSmt rc ++ " " ++ ob ++ ")")
                | (obCat, desc, ob) <- trObligs rt
                ]
            oe' =
                [ (obCat, desc, "(=> (not " ++ trSmt rc ++ ") " ++ ob ++ ")")
                | (obCat, desc, ob) <- trObligs re
                ]
            mJust = case (trJust rt, trJust re) of
                (Nothing, Nothing) -> Nothing
                (jt, je) ->
                    Just
                        ( "(ite "
                            ++ trSmt rc
                            ++ " "
                            ++ fromMaybe "true" jt
                            ++ " "
                            ++ fromMaybe "true" je
                            ++ ")"
                        )
        Just
            TransRes
                { trSort = sort
                , trSmt = "(ite " ++ trSmt rc ++ " " ++ tt' ++ " " ++ te' ++ ")"
                , trJust = mJust
                , trPretty =
                    "if " ++ trPretty rc ++ " then " ++ trPretty rt ++ " else " ++ trPretty re
                , trObligs = trObligs rc ++ ot' ++ oe'
                , trExtraVars = trExtraVars rc ++ trExtraVars rt ++ trExtraVars re
                , trExtraAsserts = trExtraAsserts rc ++ trExtraAsserts rt ++ trExtraAsserts re
                }

    transIsJust fuel env negated a =
        -- Special case: isJust (match pat s) -> (str.in_re s re)
        case matchRegexApp env a of
            Just (patStr, sExpr) -> transRegexStr fuel env negated patStr sExpr
            Nothing -> do
                r <- go (fuel - 1) env a
                let j = fromMaybe "true" (trJust r)
                    smt = if negated then "(not " ++ j ++ ")" else j
                    p = (if negated then "isNull(" else "isNotNull(") ++ trPretty r ++ ")"
                Just r{trSort = SBool, trSmt = smt, trJust = Nothing, trPretty = p}

    matchRegexApp env ex = case peel ex of
        Var v | Just rhs <- M.lookup v env -> matchRegexApp env rhs
        app -> case collectArgsPeeling app of
            (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
                ("match", [patE, sE]) -> (,sE) <$> extractStringLit env patE
                ("Unary", args)
                    | (sE : opE : _) <- reverse args ->
                        (,sE) <$> extractUMatchPat env topExprs opE
                _ -> Nothing
            _ -> Nothing

    transRegexMatch fuel env negated sExpr patExpr = do
        patStr <- extractStringLit env patExpr
        transRegexStr fuel env negated patStr sExpr

    transRegexStr fuel env negated patStr sExpr = do
        reSmt <- regexToSmtRe patStr
        r <- go (fuel - 1) env sExpr
        let m = "(str.in_re " ++ trSmt r ++ " " ++ reSmt ++ ")"
            smt = if negated then "(not " ++ m ++ ")" else m
            op = if negated then " !~ " else " =~ "
        Just
            r
                { trSort = SBool
                , trSmt = smt
                , trJust = Nothing
                , trPretty = trPretty r ++ op ++ show patStr
                }

    transLikeMatch fuel env negated sExpr patExpr = do
        patStr <- extractStringLit env patExpr
        let reSmt = likeToSmtRe patStr
        r <- go (fuel - 1) env sExpr
        let m = "(str.in_re " ++ trSmt r ++ " " ++ reSmt ++ ")"
            smt = if negated then "(not " ++ m ++ ")" else m
            op = if negated then " notLike " else " like "
        Just
            r
                { trSort = SBool
                , trSmt = smt
                , trJust = Nothing
                , trPretty = trPretty r ++ op ++ show patStr
                }

    transInSet fuel env negated xExpr listExpr = do
        rx <- go (fuel - 1) env xExpr
        let lits = extractScalarLitList env topExprs listExpr
            eqOne l =
                if isFloatSort (trSort rx)
                    then "(fp.eq " ++ trSmt rx ++ " " ++ toFloatTerm (trSort rx) SReal l ++ ")"
                    else "(= " ++ trSmt rx ++ " " ++ l ++ ")"
            disj = case lits of
                [] -> "false"
                [l] -> eqOne l
                ls -> "(or " ++ unwords (map eqOne ls) ++ ")"
            smt = if negated then "(not " ++ disj ++ ")" else disj
            op = if negated then " notIn " else " in "
        Just
            rx
                { trSort = SBool
                , trSmt = smt
                , trJust = Nothing
                , trPretty = trPretty rx ++ op ++ show lits
                }

    transUnaryTag fuel env resSort unTag opExpr a = case unTag of
        "UNot" -> do
            r <- go (fuel - 1) env a
            Just
                r
                    { trSort = SBool
                    , trSmt = "(not " ++ trSmt r ++ ")"
                    , trPretty = "not (" ++ trPretty r ++ ")"
                    }
        "UNegate" -> do
            r <- go (fuel - 1) env a
            let sort = refineSort (trSort r) resSort
                smt =
                    if isFloatSort sort
                        then "(fp.neg " ++ trSmt r ++ ")"
                        else "(- " ++ trSmt r ++ ")"
                ovf = intOverflowOb sort smt ("-" ++ trPretty r)
            Just
                r
                    { trSort = sort
                    , trSmt = smt
                    , trPretty = "-" ++ trPretty r
                    , trObligs = trObligs r ++ ovf
                    }
        "UAbs" -> do
            r <- go (fuel - 1) env a
            let sort = refineSort (trSort r) resSort
                smt = case sort of
                    SFloat32 -> "(fp.abs " ++ trSmt r ++ ")"
                    SFloat64 -> "(fp.abs " ++ trSmt r ++ ")"
                    SReal -> "(ite (< " ++ trSmt r ++ " 0.0) (- " ++ trSmt r ++ ") " ++ trSmt r ++ ")"
                    _ -> "(abs " ++ trSmt r ++ ")"
                ovf = intOverflowOb sort smt ("abs(" ++ trPretty r ++ ")")
            Just
                r
                    { trSort = sort
                    , trSmt = smt
                    , trPretty = "abs(" ++ trPretty r ++ ")"
                    , trObligs = trObligs r ++ ovf
                    }
        "USignum" -> do
            r <- go (fuel - 1) env a
            let sort = refineSort (trSort r) resSort
                z = zeroLit sort
                o = oneLit sort
                m1 = if isFloatSort sort then "(fp.neg " ++ o ++ ")" else "(- " ++ o ++ ")"
                smt =
                    "(ite "
                        ++ smtCmp ">" sort (trSmt r) z
                        ++ " "
                        ++ o
                        ++ " (ite "
                        ++ smtCmp "<" sort (trSmt r) z
                        ++ " "
                        ++ m1
                        ++ " "
                        ++ z
                        ++ "))"
            Just r{trSort = sort, trSmt = smt, trPretty = "signum(" ++ trPretty r ++ ")"}
        "UTextLength" -> do
            r <- go (fuel - 1) env a
            Just
                r
                    { trSort = SInt Nothing
                    , trSmt = "(str.len " ++ trSmt r ++ ")"
                    , trPretty = "length(" ++ trPretty r ++ ")"
                    }
        "UToDouble" -> do
            r <- go (fuel - 1) env a
            case resSort of
                SFloat32 -> Just r{trSort = SFloat32, trSmt = toFloatTerm SFloat32 (trSort r) (trSmt r)}
                SFloat64 -> Just r{trSort = SFloat64, trSmt = toFloatTerm SFloat64 (trSort r) (trSmt r)}
                _ -> Just r{trSort = SReal, trSmt = toRealTerm (trSort r) (trSmt r)}
        "URelu" -> do
            r <- go (fuel - 1) env a
            let z = zeroLit (trSort r)
                smt =
                    "(ite "
                        ++ smtCmp ">" (trSort r) (trSmt r) z
                        ++ " "
                        ++ trSmt r
                        ++ " "
                        ++ z
                        ++ ")"
            Just r{trSmt = smt, trPretty = "relu(" ++ trPretty r ++ ")"}
        "UIsJust" -> transIsJust fuel env False a
        "UIsNothing" -> transIsJust fuel env True a
        "UToMaybe" -> do
            r <- go (fuel - 1) env a
            Just r{trJust = Just "true"}
        "UFromJust" -> do
            r <- go (fuel - 1) env a
            let j = fromMaybe "true" (trJust r)
                ob = ("<null>", "fromJust on nullable expression: " ++ trPretty r, j)
            Just r{trJust = Nothing, trObligs = trObligs r ++ [ob]}
        _ | Just patStr <- extractUMatchPat env topExprs opExpr ->
            -- Bare match returns Maybe Text; treat as nullable text
            do
                reSmt <- regexToSmtRe patStr
                r <- go (fuel - 1) env a
                Just
                    r
                        { trSort = SString
                        , trJust = Just ("(str.in_re " ++ trSmt r ++ " " ++ reSmt ++ ")")
                        , trPretty = "match(" ++ show patStr ++ ", " ++ trPretty r ++ ")"
                        }
        _ -> Nothing

    transBinaryTag fuel env resSort binTag a b = case binTag of
        "BAnd" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            Just
                ( combine2
                    ra
                    rb
                    SBool
                    ("(and " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    (trPretty ra ++ " && " ++ trPretty rb)
                    []
                )
        "BOr" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            Just
                ( combine2
                    ra
                    rb
                    SBool
                    ("(or " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    ("(" ++ trPretty ra ++ " || " ++ trPretty rb ++ ")")
                    []
                )
        "BNullAnd" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            let mJ = combineNulls (trJust ra) (trJust rb)
            Just
                ( combine2
                    ra
                    rb
                    SBool
                    ("(and " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    (trPretty ra ++ " .&& " ++ trPretty rb)
                    []
                )
                    { trJust = mJ
                    }
        "BNullOr" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            let mJ = combineNulls (trJust ra) (trJust rb)
            Just
                ( combine2
                    ra
                    rb
                    SBool
                    ("(or " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    (trPretty ra ++ " .|| " ++ trPretty rb)
                    []
                )
                    { trJust = mJ
                    }
        "BAdd" -> binArith fuel env resSort "+" "fp.add RNE" a b
        "BNullAdd" -> binArithNull fuel env resSort "+" "fp.add RNE" a b
        "BSub" -> binArith fuel env resSort "-" "fp.sub RNE" a b
        "BNullSub" -> binArithNull fuel env resSort "-" "fp.sub RNE" a b
        "BMult" -> binArith fuel env resSort "*" "fp.mul RNE" a b
        "BNullMul" -> binArithNull fuel env resSort "*" "fp.mul RNE" a b
        "BDivide" -> transDiv fuel env resSort False a b
        "BNullDiv" -> transDiv fuel env resSort True a b
        "BDiv" -> transIntDivMod fuel env resSort True a b
        "BMod" -> transIntDivMod fuel env resSort False a b
        "BPow" -> do
            ra <- go (fuel - 1) env a
            k <- extractIntLit env b
            if k >= 0 && k <= 8
                then
                    let sort = refineSort (trSort ra) resSort
                        t = trSmt ra
                        smt
                            | k == 0 = oneLit sort
                            | k == 1 = t
                            | otherwise =
                                foldr1
                                    ( \x y ->
                                        if isFloatSort sort
                                            then "(fp.mul RNE " ++ x ++ " " ++ y ++ ")"
                                            else "(* " ++ x ++ " " ++ y ++ ")"
                                    )
                                    (replicate (fromIntegral k) t)
                        pStr = "(" ++ trPretty ra ++ " ^ " ++ show k ++ ")"
                        ovf = intOverflowOb sort smt pStr
                     in Just
                            ra{trSort = sort, trSmt = smt, trPretty = pStr, trObligs = trObligs ra ++ ovf}
                else Nothing
        "BMin" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            let (sort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            Just
                ( combine2
                    ra
                    rb
                    sort
                    ("(ite " ++ smtCmp "<=" sort ta' tb' ++ " " ++ ta' ++ " " ++ tb' ++ ")")
                    ("min(" ++ trPretty ra ++ ", " ++ trPretty rb ++ ")")
                    []
                )
        "BMax" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            let (sort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            Just
                ( combine2
                    ra
                    rb
                    sort
                    ("(ite " ++ smtCmp ">=" sort ta' tb' ++ " " ++ ta' ++ " " ++ tb' ++ ")")
                    ("max(" ++ trPretty ra ++ ", " ++ trPretty rb ++ ")")
                    []
                )
        "BContains" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            Just
                ( combine2
                    ra
                    rb
                    SBool
                    ("(str.contains " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    ("contains(" ++ trPretty rb ++ ", " ++ trPretty ra ++ ")")
                    []
                )
        "BConcat" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            Just
                ( combine2
                    ra
                    rb
                    SString
                    ("(str.++ " ++ trSmt ra ++ " " ++ trSmt rb ++ ")")
                    (trPretty ra ++ " ++ " ++ trPretty rb)
                    []
                )
        "BDaysBetween" -> do
            ra <- go (fuel - 1) env a
            rb <- go (fuel - 1) env b
            let smt = "(- " ++ trSmt ra ++ " " ++ trSmt rb ++ ")"
                pStr = "daysBetween(" ++ trPretty ra ++ ", " ++ trPretty rb ++ ")"
                ovf = intOverflowOb resSort smt pStr
            Just (combine2 ra rb resSort smt pStr ovf)
        _
            | Just (smtOp, fpOp, sym) <- matchBuiltinCmp binTag ->
                transCmp fuel env smtOp fpOp sym a b
        _ -> Nothing

    transDiv fuel env resSort isNullable a b = do
        ra <- go (fuel - 1) env a
        rb <- go (fuel - 1) env b
        let mJ = if isNullable then combineNulls (trJust ra) (trJust rb) else Nothing
            guardOb ob = maybe ob (\j -> "(=> " ++ j ++ " " ++ ob ++ ")") mJ
        if vcFpExact cfg
            || isFloatSort (trSort ra)
            || isFloatSort (trSort rb)
            || isFloatSort resSort
            then
                let fpS =
                        if resSort == SFloat32 || trSort ra == SFloat32 || trSort rb == SFloat32
                            then SFloat32
                            else SFloat64
                    ta' = toFloatTerm fpS (trSort ra) (trSmt ra)
                    tb' = toFloatTerm fpS (trSort rb) (trSmt rb)
                    divOb =
                        ( "<division>"
                        , "division by zero: " ++ trPretty rb ++ " /= 0"
                        , guardOb ("(not (fp.isZero " ++ tb' ++ "))")
                        )
                 in Just
                        ( combine2
                            ra
                            rb
                            fpS
                            ("(fp.div RNE " ++ ta' ++ " " ++ tb' ++ ")")
                            ("(" ++ trPretty ra ++ " / " ++ trPretty rb ++ ")")
                            [divOb]
                        )
                            { trJust = mJ
                            }
            else
                let ta' = toRealTerm (trSort ra) (trSmt ra)
                    tb' = toRealTerm (trSort rb) (trSmt rb)
                    zero = if trSort rb == SReal then "0.0" else "0"
                    divOb =
                        ( "<division>"
                        , "division by zero: " ++ trPretty rb ++ " /= 0"
                        , guardOb ("(not (= " ++ trSmt rb ++ " " ++ zero ++ "))")
                        )
                 in Just
                        ( combine2
                            ra
                            rb
                            SReal
                            ("(/ " ++ ta' ++ " " ++ tb' ++ ")")
                            ("(" ++ trPretty ra ++ " / " ++ trPretty rb ++ ")")
                            [divOb]
                        )
                            { trJust = mJ
                            }

    transIntDivMod fuel env resSort isDiv a b = do
        ra <- go (fuel - 1) env a
        rb <- go (fuel - 1) env b
        let (uSort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            sort = refineSort uSort resSort
            opName = if isDiv then "div" else "mod"
            pStr = "(" ++ trPretty ra ++ " `" ++ opName ++ "` " ++ trPretty rb ++ ")"
            smt = if isDiv then flooredDivSmt ta' tb' else flooredModSmt ta' tb'
            divOb =
                ( "<division>"
                , "integer " ++ opName ++ " by zero: " ++ trPretty rb ++ " /= 0"
                , "(not (= " ++ tb' ++ " 0))"
                )
            -- Fixed-width IntW: minBound `div` (-1) overflows!
            ovf = if isDiv then intOverflowOb sort smt pStr else []
        Just (combine2 ra rb sort smt pStr (divOb : ovf))

    transCmp fuel env smtOp fpOp sym a b = do
        ra <- go (fuel - 1) env a
        rb <- go (fuel - 1) env b
        let (sort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            smt = case (isFloatSort sort, smtOp) of
                (True, "/=") -> "(not (fp.eq " ++ ta' ++ " " ++ tb' ++ "))"
                (True, _) -> "(" ++ fpOp ++ " " ++ ta' ++ " " ++ tb' ++ ")"
                (False, "/=") -> "(not (= " ++ ta' ++ " " ++ tb' ++ "))"
                _ -> "(" ++ smtOp ++ " " ++ ta' ++ " " ++ tb' ++ ")"
            mJ = combineNulls (trJust ra) (trJust rb)
        Just
            (combine2 ra rb SBool smt (trPretty ra ++ " " ++ sym ++ " " ++ trPretty rb) [])
                { trJust = mJ
                }

    binArith fuel env resSort op fpOp a b = do
        ra <- go (fuel - 1) env a
        rb <- go (fuel - 1) env b
        let (uSort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            sort = refineSort uSort resSort
            pStr = "(" ++ trPretty ra ++ " " ++ op ++ " " ++ trPretty rb ++ ")"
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
        Just (combine2 ra rb sort smt pStr ovf)

    binArithNull fuel env resSort op fpOp a b = do
        ra <- go (fuel - 1) env a
        rb <- go (fuel - 1) env b
        let mJ = combineNulls (trJust ra) (trJust rb)
            (uSort, ta', tb') = unifyArith (trSort ra, trSmt ra) (trSort rb, trSmt rb)
            sort = refineSort uSort resSort
            pStr = "(" ++ trPretty ra ++ " " ++ op ++ " " ++ trPretty rb ++ ")"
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
            ovf =
                [ (c, d, maybe ob (\j -> "(=> " ++ j ++ " " ++ ob ++ ")") mJ)
                | (c, d, ob) <- intOverflowOb sort smt pStr
                ]
        Just (combine2 ra rb sort smt pStr ovf){trJust = mJ}

    -- Whole-table Agg inside TExpr (for `table` constraints & `verify [...]`)
    transTableAgg fuel env resSort stratE inner =
        case extractAggId env topExprs stratE of
            Just "ACount" -> transNamedAgg fuel env resSort "count" inner
            Just "ACountDistinct" -> transNamedAgg fuel env resSort "countDistinct" inner
            Just "ASum" -> transNamedAgg fuel env resSort "sum" inner
            Just "AMean" -> transNamedAgg fuel env resSort "mean" inner
            Just "AMedian" -> transNamedAgg fuel env resSort "median" inner
            Just "AMinimum" -> transNamedAgg fuel env resSort "minimum" inner
            Just "AMaximum" -> transNamedAgg fuel env resSort "maximum" inner
            Just "AStddev" -> transNamedAgg fuel env resSort "stddev" inner
            Just "AVariance" -> transNamedAgg fuel env resSort "variance" inner
            Just "AMode" -> transNamedAgg fuel env resSort "mode" inner
            Just "APercentile" -> transNamedAgg fuel env resSort "percentile" inner
            _ -> Nothing

    transNamedAgg _fuel env resSort aggKind inner =
        let idx = stFresh st
            nr = stRowCount st
            fixed = S.singleton nr
            aggV = "tagg_" ++ aggKind ++ "_" ++ show idx
            nonEmptyOb = ("<non-empty>", "non-empty table for " ++ aggKind, "(>= " ++ nr ++ " 1)")
         in case aggKind of
                "count" ->
                    let nullable = isMaybeExpr inner || isNullableColExpr inner st
                     in if not nullable
                            then Just (mkRes (SInt Nothing) nr "count(...)" [])
                            else
                                Just
                                    TransRes
                                        { trSort = SInt Nothing
                                        , trSmt = aggV
                                        , trJust = Nothing
                                        , trPretty = "count(...)"
                                        , trObligs = []
                                        , trExtraVars = [SmtVar aggV (SInt Nothing)]
                                        , trExtraAsserts =
                                            ["(and (<= 0 " ++ aggV ++ ") (<= " ++ aggV ++ " " ++ nr ++ "))"]
                                        }
                "countDistinct" ->
                    let nullable = isMaybeExpr inner || isNullableColExpr inner st
                        mCol = extractBareColName env inner
                        colUnique = maybe False (\c -> hasStrictUniqueFast [c] st) mCol
                        ax
                            | not nullable && colUnique = ["(= " ++ aggV ++ " " ++ nr ++ ")"]
                            | not nullable =
                                [ "(and (<= 0 "
                                    ++ aggV
                                    ++ ") (<= "
                                    ++ aggV
                                    ++ " "
                                    ++ nr
                                    ++ ") (=> (>= "
                                    ++ nr
                                    ++ " 1) (>= "
                                    ++ aggV
                                    ++ " 1)))"
                                ]
                            | otherwise = ["(and (<= 0 " ++ aggV ++ ") (<= " ++ aggV ++ " " ++ nr ++ "))"]
                     in Just
                            TransRes
                                { trSort = SInt Nothing
                                , trSmt = aggV
                                , trJust = Nothing
                                , trPretty = "countDistinct(...)"
                                , trObligs = []
                                , trExtraVars = [SmtVar aggV (SInt Nothing)]
                                , trExtraAsserts = ax
                                }
                "mode" -> do
                    (wV, wA, wS, wT, wP, wO) <-
                        mkWitnessEval cfg env topExprs st fixed ("tm_" ++ show idx ++ "_") inner
                    let (_, wT') = coerceResultSort resSort wS wT
                    Just
                        TransRes
                            { trSort = resSort
                            , trSmt = aggV
                            , trJust = Nothing
                            , trPretty = "mode(" ++ wP ++ ")"
                            , trObligs = wO ++ [nonEmptyOb]
                            , trExtraVars = SmtVar aggV resSort : wV
                            , trExtraAsserts = wA ++ [smtEq resSort aggV wT']
                            }
                "sum" ->
                    case extractBareColName env inner >>= \c -> M.lookup c (stTableSums st) of
                        Just knownSumVar ->
                            Just
                                ( mkRes
                                    resSort
                                    knownSumVar
                                    ("sum(" ++ fromMaybe "?" (extractBareColName env inner) ++ ")")
                                    []
                                )
                        Nothing -> do
                            (vLo, aLo, sLo, tLo, pLo, oLo) <-
                                mkWitnessEval cfg env topExprs st fixed ("tslo_" ++ show idx ++ "_") inner
                            (vHi, aHi, _, tHi, _, _) <-
                                mkWitnessEval cfg env topExprs st fixed ("tshi_" ++ show idx ++ "_") inner
                            let (_, lo') = coerceResultSort resSort sLo tLo
                                (_, hi') = coerceResultSort resSort sLo tHi
                                gn = if resSort == SReal then "(to_real " ++ nr ++ ")" else nr
                                ax =
                                    [smtCmp "<=" resSort lo' hi']
                                        ++ [ smtCmp "<=" resSort ("(* " ++ gn ++ " " ++ lo' ++ ")") aggV
                                           | not (isFloatSort resSort)
                                           ]
                                        ++ [ smtCmp "<=" resSort aggV ("(* " ++ gn ++ " " ++ hi' ++ ")")
                                           | not (isFloatSort resSort)
                                           ]
                            Just
                                TransRes
                                    { trSort = resSort
                                    , trSmt = aggV
                                    , trJust = Nothing
                                    , trPretty = "sum(" ++ pLo ++ ")"
                                    , trObligs = oLo
                                    , trExtraVars = SmtVar aggV resSort : vLo ++ vHi
                                    , trExtraAsserts = aLo ++ aHi ++ ax
                                    }
                _ -> do
                    (vLo, aLo, sLo, tLo, pLo, oLo) <-
                        mkWitnessEval cfg env topExprs st fixed ("talo_" ++ show idx ++ "_") inner
                    (vHi, aHi, _, tHi, _, _) <-
                        mkWitnessEval cfg env topExprs st fixed ("tahi_" ++ show idx ++ "_") inner
                    let (_, lo') = coerceResultSort resSort sLo tLo
                        (_, hi') = coerceResultSort resSort sLo tHi
                        spanT = if isFloatSort resSort then "" else "(- " ++ hi' ++ " " ++ lo' ++ ")"
                        ax = case aggKind of
                            "minimum" -> [smtCmp "<=" resSort lo' hi', smtEq resSort aggV lo']
                            "maximum" -> [smtCmp "<=" resSort lo' hi', smtEq resSort aggV hi']
                            "variance" ->
                                [ smtCmp "<=" resSort lo' hi'
                                , cmpZero ">=" resSort aggV
                                , "(=> (<= " ++ nr ++ " 1) " ++ smtEq resSort aggV (zeroLit resSort) ++ ")"
                                ]
                                    ++ [ smtCmp "<=" resSort aggV ("(* 0.5 (* " ++ spanT ++ " " ++ spanT ++ "))")
                                       | not (isFloatSort resSort)
                                       ]
                            "stddev" ->
                                [ smtCmp "<=" resSort lo' hi'
                                , cmpZero ">=" resSort aggV
                                , "(=> (<= " ++ nr ++ " 1) " ++ smtEq resSort aggV (zeroLit resSort) ++ ")"
                                ]
                                    ++ [smtCmp "<=" resSort aggV spanT | not (isFloatSort resSort)]
                            _ ->
                                [ smtCmp "<=" resSort lo' hi'
                                , smtCmp "<=" resSort lo' aggV
                                , smtCmp "<=" resSort aggV hi'
                                ]
                    Just
                        TransRes
                            { trSort = resSort
                            , trSmt = aggV
                            , trJust = Nothing
                            , trPretty = aggKind ++ "(" ++ pLo ++ ")"
                            , trObligs =
                                oLo
                                    ++ [ nonEmptyOb
                                       | aggKind `elem` ["minimum", "maximum", "mean", "median", "percentile"]
                                       ]
                            , trExtraVars = SmtVar aggV resSort : vLo ++ vHi
                            , trExtraAsserts = aLo ++ aHi ++ ax
                            }

    -- Window function: Over keys (agg e) — current row is in its own partition!
    transOver fuel env resSort inner =
        let (hd, allArgs) = collectArgsPeeling (peel inner)
            valArgs = filterValArgs allArgs
            idx = stFresh st
            partN = "part_n_" ++ show idx
            ovV = "over_" ++ show idx
         in case peel hd of
                Var f ->
                    let fn = occNameString (getOccName f)
                     in case (fn, valArgs) of
                            ("sum", [e]) -> do
                                rCur <- go (fuel - 1) env e
                                (vLo, aLo, sLo, tLo, pLo, oLo) <-
                                    mkWitnessEval
                                        cfg
                                        env
                                        topExprs
                                        st
                                        (S.singleton (stRowCount st))
                                        ("ovlo_" ++ show idx ++ "_")
                                        e
                                (vHi, aHi, _, tHi, _, _) <-
                                    mkWitnessEval
                                        cfg
                                        env
                                        topExprs
                                        st
                                        (S.singleton (stRowCount st))
                                        ("ovhi_" ++ show idx ++ "_")
                                        e
                                let (_, lo') = coerceResultSort resSort sLo tLo
                                    (_, hi') = coerceResultSort resSort sLo tHi
                                    (_, cur') = coerceResultSort resSort (trSort rCur) (trSmt rCur)
                                    pn = if resSort == SReal then "(to_real " ++ partN ++ ")" else partN
                                    ax =
                                        [ "(>= " ++ partN ++ " 1)"
                                        , smtCmp "<=" resSort lo' cur'
                                        , smtCmp "<=" resSort cur' hi'
                                        ]
                                            ++ [ smtCmp
                                                    "<="
                                                    resSort
                                                    ("(+ " ++ cur' ++ " (* (- " ++ pn ++ " " ++ oneLit resSort ++ ") " ++ lo' ++ "))")
                                                    ovV
                                               | not (isFloatSort resSort)
                                               ]
                                            ++ [ smtCmp
                                                    "<="
                                                    resSort
                                                    ovV
                                                    ("(+ " ++ cur' ++ " (* (- " ++ pn ++ " " ++ oneLit resSort ++ ") " ++ hi' ++ "))")
                                               | not (isFloatSort resSort)
                                               ]
                                Just
                                    TransRes
                                        { trSort = resSort
                                        , trSmt = ovV
                                        , trJust = Nothing
                                        , trPretty = "over(sum(" ++ pLo ++ "))"
                                        , trObligs = trObligs rCur ++ oLo
                                        , trExtraVars =
                                            SmtVar partN (SInt Nothing)
                                                : SmtVar ovV resSort
                                                : trExtraVars rCur
                                                ++ vLo
                                                ++ vHi
                                        , trExtraAsserts = trExtraAsserts rCur ++ aLo ++ aHi ++ ax
                                        }
                            (op, [e])
                                | op `elem` ["minimum", "maximum", "mean", "median"] -> do
                                    rCur <- go (fuel - 1) env e
                                    (vLo, aLo, sLo, tLo, pLo, oLo) <-
                                        mkWitnessEval
                                            cfg
                                            env
                                            topExprs
                                            st
                                            (S.singleton (stRowCount st))
                                            ("ovlo_" ++ show idx ++ "_")
                                            e
                                    (vHi, aHi, _, tHi, _, _) <-
                                        mkWitnessEval
                                            cfg
                                            env
                                            topExprs
                                            st
                                            (S.singleton (stRowCount st))
                                            ("ovhi_" ++ show idx ++ "_")
                                            e
                                    let (_, lo') = coerceResultSort resSort sLo tLo
                                        (_, hi') = coerceResultSort resSort sLo tHi
                                        (_, cur') = coerceResultSort resSort (trSort rCur) (trSmt rCur)
                                        ax =
                                            [ smtCmp "<=" resSort lo' cur'
                                            , smtCmp "<=" resSort cur' hi'
                                            , smtCmp "<=" resSort lo' ovV
                                            , smtCmp "<=" resSort ovV hi'
                                            ]
                                                ++ [smtCmp "<=" resSort ovV cur' | op == "minimum"]
                                                ++ [smtCmp "<=" resSort cur' ovV | op == "maximum"]
                                    Just
                                        TransRes
                                            { trSort = resSort
                                            , trSmt = ovV
                                            , trJust = Nothing
                                            , trPretty = "over(" ++ op ++ "(" ++ pLo ++ "))"
                                            , trObligs = trObligs rCur ++ oLo
                                            , trExtraVars = SmtVar ovV resSort : trExtraVars rCur ++ vLo ++ vHi
                                            , trExtraAsserts = trExtraAsserts rCur ++ aLo ++ aHi ++ ax
                                            }
                            _ -> Nothing
                _ -> Nothing

    combineNulls Nothing Nothing = Nothing
    combineNulls (Just a) Nothing = Just a
    combineNulls Nothing (Just b) = Just b
    combineNulls (Just a) (Just b) = Just ("(and " ++ a ++ " " ++ b ++ ")")

    combine2 ra rb s t p extraObs =
        TransRes
            { trSort = s
            , trSmt = t
            , trJust = Nothing
            , trPretty = p
            , trObligs = trObligs ra ++ trObligs rb ++ extraObs
            , trExtraVars = trExtraVars ra ++ trExtraVars rb
            , trExtraAsserts = trExtraAsserts ra ++ trExtraAsserts rb
            }

    combine3 ra rb rc s t p extraObs =
        TransRes
            { trSort = s
            , trSmt = t
            , trJust = Nothing
            , trPretty = p
            , trObligs = trObligs ra ++ trObligs rb ++ trObligs rc ++ extraObs
            , trExtraVars = trExtraVars ra ++ trExtraVars rb ++ trExtraVars rc
            , trExtraAsserts = trExtraAsserts ra ++ trExtraAsserts rb ++ trExtraAsserts rc
            }

    refineSort (SInt Nothing) (SInt (Just b)) = SInt (Just b)
    refineSort s _ = s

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

-- * Builtin OpId & AggId tag extractors

extractUMatchPat ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractUMatchPat exprEnv topExprs = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
        Let (NonRec v rhs) body -> extractUMatchPat (M.insert v rhs exprEnv) topExprs body
        app -> case collectArgsPeeling app of
            (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
                ("UMatch", [patE]) -> extractStringLit exprEnv patE
                ("Builtin", [inner]) -> go (fuel - 1) inner
                (ctor, args) | ctor `elem` ["MkUnaryOp", "MkPartialUnaryOp"] ->
                    case mapMaybe (go (fuel - 1)) args of
                        (p : _) -> Just p
                        [] -> Nothing
                _ -> Nothing
            _ -> Nothing

extractAggId ::
    M.Map Var CoreExpr -> M.Map Var CoreExpr -> CoreExpr -> Maybe String
extractAggId exprEnv topExprs = go (12 :: Int)
  where
    go 0 _ = Nothing
    go fuel ex = case peel ex of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (fuel - 1) rhs
            | Just rhs <- M.lookup v topExprs -> go (fuel - 1) rhs
            | Just rhs <- maybeUnfoldingTemplate (realIdUnfolding v) -> go (fuel - 1) rhs
            | occNameString (getOccName v) `elem` aggTags ->
                Just (occNameString (getOccName v))
        app -> case collectArgsPeeling app of
            (Var f, allArgs) ->
                let fn = occNameString (getOccName f)
                 in if fn `elem` aggTags
                        then Just fn
                        else case mapMaybe (go (fuel - 1)) (filterValArgs allArgs) of
                            (t : _) -> Just t
                            [] -> Nothing
            _ -> Nothing
    aggTags =
        [ "ASum"
        , "AMinimum"
        , "AMaximum"
        , "AMean"
        , "ACount"
        , "ACountDistinct"
        , "AMode"
        , "AVariance"
        , "AMedian"
        , "AStddev"
        , "APercentile"
        ]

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
        app -> case collectArgsPeeling app of
            (Var f, allArgs) -> case (occNameString (getOccName f), filterValArgs allArgs) of
                ("Builtin", [tagExpr]) -> case peel tagExpr of
                    Var tagV -> Just (occNameString (getOccName tagV))
                    tApp -> case collectArgsPeeling tApp of
                        (Var tv, _) -> Just (occNameString (getOccName tv))
                        _ -> Nothing
                (ctor, args)
                    | ctor `elem` ["MkBinaryOp", "MkUnaryOp", "MkPartialUnaryOp"] ->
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
        | "signum" `isPrefixOfStr` s = Just "USignum"
        | "min" `isPrefixOfStr` s = Just "BMin"
        | "max" `isPrefixOfStr` s = Just "BMax"
        | "isJust" `isPrefixOfStr` s = Just "UIsJust"
        | "isNothing" `isPrefixOfStr` s = Just "UIsNothing"
        | "isNull" `isPrefixOfStr` s = Just "UIsNothing"
        | "isNotNull" `isPrefixOfStr` s = Just "UIsJust"
        | "fromJust" `isPrefixOfStr` s = Just "UFromJust"
        | "toMaybe" `isPrefixOfStr` s = Just "UToMaybe"
        | "contains" `isPrefixOfStr` s = Just "BContains"
        | "div" `isPrefixOfStr` s = Just "BDiv"
        | "mod" `isPrefixOfStr` s = Just "BMod"
        | otherwise = Nothing

    isPrefixOfStr [] _ = True
    isPrefixOfStr _ [] = False
    isPrefixOfStr (x : xs) (y : ys) = x == y && isPrefixOfStr xs ys

literalToSmt :: VerifyConfig -> Literal -> Maybe TransRes
literalToSmt _ (LitNumber _ n) = Just (mkRes (SInt Nothing) (renderIntLit n) (show n) [])
literalToSmt cfg (LitFloat r) =
    if vcFpExact cfg
        then
            Just
                (mkRes SFloat32 (renderFloatLit SFloat32 r) (show (fromRational r :: Float)) [])
        else Just (mkRes SReal (renderRational r) (show (fromRational r :: Float)) [])
literalToSmt cfg (LitDouble r) =
    if vcFpExact cfg
        then
            Just
                (mkRes SFloat64 (renderFloatLit SFloat64 r) (show (fromRational r :: Double)) [])
        else Just (mkRes SReal (renderRational r) (show (fromRational r :: Double)) [])
literalToSmt _ (LitString bs) =
    let s = BS.unpack bs
     in Just (mkRes SString ("\"" ++ escapeStr s ++ "\"") (show s) [])
literalToSmt _ _ = Nothing

-- * Helpers for SMT comparisons, GroupBy extraction, and coercion

coerceResultSort :: SmtSort -> SmtSort -> String -> (SmtSort, String)
coerceResultSort SFloat32 s t = (SFloat32, toFloatTerm SFloat32 s t)
coerceResultSort SFloat64 s t = (SFloat64, toFloatTerm SFloat64 s t)
coerceResultSort SReal (SInt _) t = (SReal, "(to_real " ++ t ++ ")")
coerceResultSort _ SFloat32 t = (SFloat32, t)
coerceResultSort _ SFloat64 t = (SFloat64, t)
coerceResultSort _ SReal t = (SReal, t)
coerceResultSort target _ t = (target, t)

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
    leOne <-
        if geZero
            then entailsIn inSt (smtCmp "<=" eSort eSmt (oneLit eSort))
            else pure False
    leZero <-
        if not geZero then entailsIn inSt (cmpZero "<=" eSort eSmt) else pure False
    pure (geZero, gtZero, leOne, leZero)

entailsIn :: SymState -> String -> CoreM Bool
entailsIn st formula = do
    res <- liftIO (checkObligation (SmtQuery (stVars st) (stAsserts st) formula))
    pure (res == Proven)

zeroLit :: SmtSort -> String
zeroLit SFloat32 = renderFloatLit SFloat32 0
zeroLit SFloat64 = renderFloatLit SFloat64 0
zeroLit SReal = "0.0"
zeroLit _ = "0"

oneLit :: SmtSort -> String
oneLit SFloat32 = renderFloatLit SFloat32 1
oneLit SFloat64 = renderFloatLit SFloat64 1
oneLit SReal = "1.0"
oneLit _ = "1"

cmpZero :: String -> SmtSort -> String -> String
cmpZero op s t = smtCmp op s t (zeroLit s)

smtCmp :: String -> SmtSort -> String -> String -> String
smtCmp op s a b
    | isFloatSort s = "(" ++ fpCmpOp op ++ " " ++ a ++ " " ++ b ++ ")"
    | otherwise = "(" ++ op ++ " " ++ a ++ " " ++ b ++ ")"

smtEq :: SmtSort -> String -> String -> String
smtEq s a b
    | isFloatSort s = "(fp.eq " ++ a ++ " " ++ b ++ ")"
    | otherwise = "(= " ++ a ++ " " ++ b ++ ")"

fpCmpOp :: String -> String
fpCmpOp ">=" = "fp.geq"
fpCmpOp ">" = "fp.gt"
fpCmpOp "<=" = "fp.leq"
fpCmpOp "<" = "fp.lt"
fpCmpOp _ = "fp.eq"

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

isMaybeExpr :: CoreExpr -> Bool
isMaybeExpr e = case splitTyConApp_maybe (exprType e) of
    Just (tc, [_, aTy]) | occNameString (getOccName tc) == "TExpr" -> isMaybeType aTy
    _ -> isMaybeType (exprType e)

isMaybeType :: Type -> Bool
isMaybeType ty = case splitTyConApp_maybe ty of
    Just (tc, [_]) -> occNameString (getOccName tc) == "Maybe"
    _ -> False

isNullableColExpr :: CoreExpr -> SymState -> Bool
isNullableColExpr e st = case extractBareColName M.empty e of
    Just c -> M.member c (stNullFlag st)
    Nothing -> False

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
                valArgs = filterValArgs allArgs
             in case peel hd of
                    Var f -> case (occNameString (getOccName f), valArgs) of
                        (op, [x, g]) | op `elem` ["&", "|>"] -> go env (App g x)
                        ("$", [g, x]) -> go env (App g x)
                        ("groupBy", [dfExpr]) -> Just (firstSymList tyArgs, dfExpr)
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
                valArgs = filterValArgs allArgs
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
                        ("as", [aggExpr]) -> case firstSymMaybe tyArgs of
                            Just s -> Just [(s, aggExpr)]
                            _ -> Nothing
                        ("as", [aggExpr, rest]) -> case firstSymMaybe tyArgs of
                            Just s -> ((s, aggExpr) :) <$> go env accVars rest
                            _ -> Nothing
                        ("TAggCons", [nameExpr, aggExpr, rest]) -> do
                            cName <- extractStringLit env nameExpr
                            ((cName, aggExpr) :) <$> go env accVars rest
                        _ -> Nothing
                    _ -> Nothing

-- * 2-Row Self-Composition Uniqueness Verification

hasStrictUniqueFast :: [String] -> SymState -> Bool
hasStrictUniqueFast cols st =
    let targetKVs =
            S.fromList
                [ UniqueKeyVar v (M.lookup c (stNullFlag st)) s
                | c <- cols
                , Just (v, s) <- [M.lookup c (stColMap st)]
                ]
     in not (S.null targetKVs)
            && any
                ( \uw ->
                    (uwPolicy uw == UPStrict || not (any (isJust . ukJustVar) (uwVars uw)))
                        && S.fromList (uwVars uw) `S.isSubsetOf` targetKVs
                )
                (stUniqueWitnesses st)

isStrictUniqueIn :: SymState -> [String] -> CoreM Bool
isStrictUniqueIn st cols
    | hasStrictUniqueFast cols st = pure True
    | otherwise = do
        res <- checkTwoRowUnique st UPStrict cols
        pure (res == Proven)

checkTwoRowUnique :: SymState -> UniquePolicy -> [String] -> CoreM SmtResult
checkTwoRowUnique st targetPol cols = do
    -- 1. Vacuously unique if nrows <= 1
    atMostOneRow <- entailsIn st ("(<= " ++ stRowCount st ++ " 1)")
    if atMostOneRow
        then pure Proven
        else do
            let targetKVs =
                    [ UniqueKeyVar v (M.lookup c (stNullFlag st)) s
                    | c <- cols
                    , Just (v, s) <- [M.lookup c (stColMap st)]
                    ]
                targetSet = S.fromList targetKVs
                fastOk =
                    length targetKVs == length cols
                        && not (null targetKVs)
                        && any
                            ( \uw ->
                                ( policyEntails (uwPolicy uw) targetPol
                                    || not (any (isJust . ukJustVar) (uwVars uw))
                                )
                                    && S.fromList (uwVars uw) `S.isSubsetOf` targetSet
                            )
                            (stUniqueWitnesses st)
            if fastOk
                then pure Proven
                else
                    if null (stUniqueWitnesses st) || length targetKVs /= length cols
                        then
                            pure
                                ( SolverUnknown
                                    "no uniqueness witness in scope to prove uniqueness (establish via freeze/enforce/groupBy/distinct)"
                                )
                        else do
                            -- 2. Z3 2-Row Self-Composition (Row 1 vs Row 2)
                            let st2 = prefixSymState "row2_" "row2." st
                                allVars = stVars st ++ stVars st2
                                witnessDiffs =
                                    [ distinctTupleSmt (uwPolicy uw) (uwVars uw) ("row2_" ++)
                                    | uw <- stUniqueWitnesses st
                                    ]
                                allAsserts = stAsserts st ++ stAsserts st2 ++ witnessDiffs
                                ob = distinctTupleSmt targetPol targetKVs ("row2_" ++)
                            liftIO (checkObligation (SmtQuery allVars allAsserts ob))

distinctTupleSmt ::
    UniquePolicy -> [UniqueKeyVar] -> (String -> String) -> String
distinctTupleSmt pol kvs ren =
    let eqOne (UniqueKeyVar v mj s) =
            let valEq = smtEq s v (ren v)
             in case mj of
                    Nothing -> valEq
                    Just j -> "(and (= " ++ j ++ " " ++ ren j ++ ") (=> " ++ j ++ " " ++ valEq ++ "))"
        anyDiff = case map (\kv -> "(not " ++ eqOne kv ++ ")") kvs of
            [] -> "false"
            [d] -> d
            ds -> "(or " ++ unwords ds ++ ")"
        isNull1 (UniqueKeyVar _ Nothing _) = "false"
        isNull1 (UniqueKeyVar _ (Just j) _) = "(not " ++ j ++ ")"
        isNull2 (UniqueKeyVar _ Nothing _) = "false"
        isNull2 (UniqueKeyVar _ (Just j) _) = "(not " ++ ren j ++ ")"
        allNull1 = "(and " ++ unwords (map isNull1 kvs) ++ ")"
        allNull2 = "(and " ++ unwords (map isNull2 kvs) ++ ")"
        anyNull1 = "(or " ++ unwords (map isNull1 kvs) ++ ")"
        anyNull2 = "(or " ++ unwords (map isNull2 kvs) ++ ")"
     in case pol of
            UPStrict -> anyDiff
            UPIgnoreAllNulls -> "(or " ++ allNull1 ++ " " ++ allNull2 ++ " " ++ anyDiff ++ ")"
            UPIgnoreAnyNull -> "(or " ++ anyNull1 ++ " " ++ anyNull2 ++ " " ++ anyDiff ++ ")"

-- * Discharging proof obligations with Z3 (FAIL-CLOSED)

checkSideObligs ::
    String -> Maybe String -> String -> SymState -> CoreM [VerifyFailure]
checkSideObligs fnName mSpan schemaName st = do
    sideFailures <- forM (stObligs st) $ \(obCat, desc, preAsserts, obSmt) -> do
        res <- liftIO (checkObligation (SmtQuery (stVars st) preAsserts obSmt))
        pure $
            toFailureForOblig
                (Just obSmt)
                fnName
                mSpan
                schemaName
                obCat
                desc
                Nothing
                Nothing
                st
                res
    pure (catMaybes sideFailures)

checkStateAgainstSchema ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    LoadedSchema ->
    SymState ->
    CoreM [VerifyFailure]
checkStateAgainstSchema cfg topExprs fnName mSpan targetSpec st = do
    sideFailures <- checkSideObligs fnName mSpan (lsName targetSpec) st
    invFailures <-
        concat
            <$> forM
                (lsRules targetSpec)
                ( \(origin, ruleExpr) ->
                    checkExprAgainstState
                        cfg
                        M.empty
                        topExprs
                        fnName
                        mSpan
                        (lsName targetSpec)
                        origin
                        st
                        ruleExpr
                )
    tableFailures <-
        checkConstraintsAgainstState
            cfg
            M.empty
            topExprs
            fnName
            mSpan
            (lsName targetSpec)
            st
            (lsConstraints targetSpec)
    pure (sideFailures ++ invFailures ++ tableFailures)

checkExprAgainstState ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    String ->
    SymState ->
    CoreExpr ->
    CoreM [VerifyFailure]
checkExprAgainstState cfg exprEnv topExprs fnName mSpan schemaName origin st ruleExpr =
    let (baseCol, _) = splitProvenance origin
     in case coreToSmtEx cfg exprEnv topExprs st ruleExpr of
            Nothing ->
                pure
                    [ VerifyFailure
                        { vfFunc = fnName
                        , vfSpan = mSpan
                        , vfSchema = schemaName
                        , vfColumn = origin
                        , vfRequired = "<untranslatable predicate>"
                        , vfDerived = M.lookup baseCol (stDerived st)
                        , vfModel = []
                        , vfNote = Just "Target predicate could not be translated to SMT (fail-closed)."
                        }
                    ]
            Just r -> do
                let st' = mergeExprAux r st
                ruleSideFs <- forM (trObligs r) $ \(obCat, desc, rObSmt) -> do
                    res <- liftIO (checkObligation (SmtQuery (stVars st') (stAsserts st') rObSmt))
                    pure $
                        toFailureForOblig
                            (Just rObSmt)
                            fnName
                            mSpan
                            schemaName
                            obCat
                            desc
                            Nothing
                            Nothing
                            st'
                            res
                res <-
                    liftIO (checkObligation (SmtQuery (stVars st') (stAsserts st') (trSmt r)))
                let mainF =
                        toFailureForOblig
                            (Just (trSmt r))
                            fnName
                            mSpan
                            schemaName
                            origin
                            (trPretty r)
                            (M.lookup baseCol (stDerived st))
                            Nothing
                            st'
                            res
                pure (catMaybes (ruleSideFs ++ [mainF]))

checkConstraintsAgainstState ::
    VerifyConfig ->
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    String ->
    Maybe String ->
    String ->
    SymState ->
    [CoreConstraint] ->
    CoreM [VerifyFailure]
checkConstraintsAgainstState cfg exprEnv topExprs fnName mSpan schemaName st =
    fmap concat . mapM checkOne
  where
    checkOne cc = case cc of
        CCCheck origin e ->
            checkExprAgainstState cfg exprEnv topExprs fnName mSpan schemaName origin st e
        CCUnique pol cols -> do
            res <- checkTwoRowUnique st pol cols
            let st2 = prefixSymState "row2_" "row2." st
                combSt =
                    st
                        { stVars = stVars st ++ stVars st2
                        , stVarLabels = M.union (stVarLabels st) (stVarLabels st2)
                        }
                reqStr = "unique(" ++ intercalate ", " cols ++ ")"
            pure $
                catMaybes
                    [ toFailure
                        fnName
                        mSpan
                        schemaName
                        ("unique:" ++ intercalate "," cols)
                        reqStr
                        Nothing
                        Nothing
                        combSt
                        res
                    ]
        CCOrderedBy col isAsc isStrict -> do
            atMostOneRow <- entailsIn st ("(<= " ++ stRowCount st ++ " 1)")
            let ok =
                    atMostOneRow || case M.lookup col (stMonotonic st) of
                        Just (MonoAsc s) -> isAsc && (not isStrict || s)
                        Just (MonoDesc s) -> not isAsc && (not isStrict || s)
                        Nothing -> False
            if ok
                then pure []
                else
                    pure
                        [ VerifyFailure
                            fnName
                            mSpan
                            schemaName
                            col
                            ( (if isStrict then "strictly " else "")
                                ++ (if isAsc then "increasing" else "decreasing")
                                ++ " ["
                                ++ col
                                ++ "]"
                            )
                            Nothing
                            []
                            ( Just
                                "Column ordering is not statically guaranteed (use sortBy/topBy or enforce)."
                            )
                        ]
        CCCovers col lits -> do
            let known = M.findWithDefault S.empty col (stCovers st)
                missing = [l | l <- lits, not (S.member l known)]
            if null missing
                then pure []
                else
                    pure
                        [ VerifyFailure
                            fnName
                            mSpan
                            schemaName
                            col
                            ("covers " ++ col ++ " " ++ show lits)
                            Nothing
                            []
                            ( Just
                                ("Could not statically prove presence of " ++ show missing ++ " (use enforce).")
                            )
                        ]
        CCNoDateGaps col stepStr ->
            if S.member ("NoDateGaps:" ++ col ++ ":" ++ stepStr) (stEmpirical st)
                then pure []
                else
                    pure
                        [ VerifyFailure
                            fnName
                            mSpan
                            schemaName
                            col
                            ("noDateGaps " ++ stepStr ++ " " ++ col)
                            Nothing
                            []
                            ( Just
                                "Empirical time-series completeness cannot be deduced statically; validate with 'enforce' or 'validate'."
                            )
                        ]
        CCRollingZScore col w sig ->
            if S.member
                ("RollingZScore:" ++ col ++ ":" ++ show w ++ ":" ++ show sig)
                (stEmpirical st)
                then pure []
                else
                    pure
                        [ VerifyFailure
                            fnName
                            mSpan
                            schemaName
                            col
                            ("rollingZScore " ++ show w ++ " " ++ show sig ++ " " ++ col)
                            Nothing
                            []
                            ( Just
                                "Empirical rolling Z-score bound cannot be deduced statically; validate with 'enforce' or 'validate'."
                            )
                        ]
        CCWhere _ cond inner ->
            case coreToSmtEx cfg exprEnv topExprs st cond of
                Just r ->
                    let stFilt = shrinkRowCount (addFilter (trSmt r) (mergeExprAux r st))
                     in checkConstraintsAgainstState
                            cfg
                            exprEnv
                            topExprs
                            fnName
                            mSpan
                            schemaName
                            stFilt
                            [inner]
                Nothing ->
                    pure
                        [ VerifyFailure
                            fnName
                            mSpan
                            schemaName
                            "<whereRows>"
                            "translatable whereRows condition"
                            Nothing
                            []
                            (Just "Could not translate whereRows condition (fail-closed).")
                        ]
        CCPerGroup _ inner ->
            checkConstraintsAgainstState
                cfg
                exprEnv
                topExprs
                fnName
                mSpan
                schemaName
                st
                [inner]
        CCOpaque tag ->
            pure
                [ VerifyFailure
                    fnName
                    mSpan
                    schemaName
                    "<constraint>"
                    ("supported constraint: " ++ tag)
                    Nothing
                    []
                    (Just "Unsupported constraint constructor (fail-closed).")
                ]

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
toFailure = toFailureForOblig Nothing

toFailureForOblig ::
    Maybe String ->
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
toFailureForOblig _ _ _ _ _ _ _ _ _ Proven = Nothing
toFailureForOblig mOb fn sp sch col req drv note st (Counterexample model) =
    Just
        (VerifyFailure fn sp sch col req drv (relevantModelForOblig st mOb model) note)
toFailureForOblig _ fn sp sch col req drv _ _ (SolverUnknown errMsg) =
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
toFailureForOblig _ fn sp sch col req drv _ _ (SolverError errMsg) =
    Just (VerifyFailure fn sp sch col req drv [] (Just ("Z3 error: " ++ errMsg)))

relevantModelForOblig ::
    SymState -> Maybe String -> [(String, String)] -> [(String, String)]
relevantModelForOblig st mOb model =
    let m = M.fromList model
        allVarNames = S.fromList (map svName (stVars st))
        slicedVars = case mOb of
            Nothing -> allVarNames
            Just obSmt ->
                let seed = S.intersection allVarNames (smtIdentTokens obSmt)
                    depMap = buildDefDeps allVarNames (stAsserts st)
                    reached = reachDeps depMap seed
                 in if S.null reached then allVarNames else reached
        entries =
            [ ( M.findWithDefault (svName v) (svName v) (stVarLabels st)
              , formatModelValForSort (svSort v) val
              )
            | v <- stVars st
            , S.member (svName v) slicedVars
            , Just val <- [M.lookup (svName v) m]
            ]
     in if null entries
            then
                [ ( M.findWithDefault (svName v) (svName v) (stVarLabels st)
                  , formatModelValForSort (svSort v) val
                  )
                | v <- stVars st
                , Just val <- [M.lookup (svName v) m]
                ]
            else entries

-- | Extract identifier tokens from an SMT-LIB2 S-expression (ignoring string
smtIdentTokens :: String -> S.Set String
smtIdentTokens = go S.empty
  where
    go acc [] = acc
    go acc ('"' : rest) = go acc (skipStr rest)
    go acc (c : cs)
        | isIdentStart c =
            let (tok, rest) = span isIdentChar (c : cs)
             in go (S.insert tok acc) rest
        | otherwise = go acc cs
    skipStr [] = []
    skipStr ('"' : '"' : rest) = skipStr rest
    skipStr ('"' : rest) = rest
    skipStr (_ : rest) = skipStr rest
    isIdentStart ch = isAlphaNum ch || ch == '_'
    isIdentChar ch = isAlphaNum ch || ch == '_'

-- | Map each SSA variable defined by @(= v rhs)@ to the variables referenced in
buildDefDeps :: S.Set String -> [String] -> M.Map String (S.Set String)
buildDefDeps allVars = foldl addAssert M.empty
  where
    addAssert mp a = case stripPrefixStr "(= " a of
        Just rest ->
            let (lhs, rhs) = span (\c -> isAlphaNum c || c == '_') rest
             in if not (null lhs) && S.member lhs allVars
                    then
                        let refs = S.delete lhs (S.intersection allVars (smtIdentTokens rhs))
                         in M.insertWith S.union lhs refs mp
                    else mp
        Nothing -> mp

stripPrefixStr :: String -> String -> Maybe String
stripPrefixStr [] ys = Just ys
stripPrefixStr (x : xs) (y : ys) | x == y = stripPrefixStr xs ys
stripPrefixStr _ _ = Nothing

reachDeps :: M.Map String (S.Set String) -> S.Set String -> S.Set String
reachDeps depMap = go
  where
    go seen =
        let next =
                S.unions
                    [ M.findWithDefault S.empty v depMap
                    | v <- S.toList seen
                    ]
            grown = S.union seen next
         in if S.size grown == S.size seen then seen else go grown

-- | Split @"col | via domain Positive, included from Catalog"@ into @("col"
splitProvenance :: String -> (String, Maybe String)
splitProvenance s = case findSep s of
    Nothing -> (s, Nothing)
    Just (a, b) -> (a, Just b)
  where
    findSep [] = Nothing
    findSep (' ' : '|' : ' ' : rest) = Just ("", rest)
    findSep (c : cs) = case findSep cs of
        Nothing -> Nothing
        Just (a, b) -> Just (c : a, b)

isInfixStr :: String -> String -> Bool
isInfixStr needle haystack = any (isPrefixStr needle) (tailsStr haystack)
  where
    isPrefixStr [] _ = True
    isPrefixStr (x : xs) (y : ys) = x == y && isPrefixStr xs ys
    isPrefixStr _ [] = False
    tailsStr [] = [[]]
    tailsStr xs@(_ : t) = xs : tailsStr t

-- | Classify a 'VerifyFailure' into @(errorCode, title, repairDirectives)@
classifyAndRepair :: VerifyFailure -> (String, String, [String])
classifyAndRepair f =
    let (col, mProv) = splitProvenance (vfColumn f)
        req = vfRequired f
        fn = vfFunc f
        sch = vfSchema f
        provSuffix = maybe "" (\p -> " (" ++ p ++ ")") mProv
     in if col == "<schema>"
            then
                ( "DF-VERIFY-E013"
                , "Contradictory refinements in schema `" ++ sch ++ "` (no valid row can exist)"
                ,
                    [ "Remove or relax one of the conflicting predicates in `[schema| "
                        ++ sch
                        ++ " ... |]`."
                    , "If an included column's bound was tightened in a conflicting way, use `replace <col> : <Type> where ...`."
                    ]
                )
            else
                if col == "<division>" || isInfixStr "/= 0" req || isInfixStr "div by zero" req
                    then
                        ( "DF-VERIFY-E002"
                        , "Possible division by zero"
                        ,
                            [ "Filter out zero divisors BEFORE the division in `"
                                ++ fn
                                ++ "`: `& T.filter (T.col @\"<divisor>\" ./=. 0)`"
                            , "Or guard the division with `T.ifThenElse (T.col @\"<divisor>\" .==. 0) (T.lit 0) (<num> / T.col @\"<divisor>\")`."
                            , "Or strengthen the divisor column in the input schema to exclude 0."
                            ]
                        )
                    else
                        if col == "<overflow>" || isInfixStr "integer overflow" req
                            then
                                ( "DF-VERIFY-E003"
                                , "Fixed-width integer overflow"
                                ,
                                    [ "Filter inputs to safe bounds BEFORE the arithmetic in `" ++ fn ++ "`."
                                    , "Or tighten upper/lower bounds on the input schema columns."
                                    , "Or widen to `Integer` or `Double` (`T.toDouble`) before computing."
                                    ]
                                )
                            else
                                if isInfixStr "isJust" req || isInfixStr "fromJust" req
                                    then
                                        ( "DF-VERIFY-E004"
                                        , "Nullable column may be Nothing"
                                        ,
                                            [ "Impute a valid default in `"
                                                ++ fn
                                                ++ "`: `& T.impute @\""
                                                ++ col
                                                ++ "\" <valid_default>`"
                                            , "Or drop null rows before returning: `& T.filterJust @\"" ++ col ++ "\"`"
                                            ]
                                        )
                                    else
                                        if isInfixStr "unique:" col
                                            || col == "nrows"
                                            || isInfixStr "increasing" req
                                            || isInfixStr "decreasing" req
                                            || isInfixStr "covers " req
                                            || isInfixStr "noDateGaps" req
                                            || isInfixStr "rollingZScore" req
                                            then
                                                ( "DF-VERIFY-E005"
                                                , "Table constraint not statically guaranteed"
                                                ,
                                                    [ "Establish the constraint in `"
                                                        ++ fn
                                                        ++ "` (e.g. `T.distinct`, `T.sortBy`, or `sameRowCount` after a 1-to-1 `leftJoin`)."
                                                    , "Or validate empirically at runtime with `enforce [...]` / `enforceChecked [...]`."
                                                    ]
                                                )
                                            else
                                                if col == "<pipeline>"
                                                    || col == "<call>"
                                                    || isInfixStr "untranslatable" req
                                                    || maybe False (isInfixStr "fail-closed") (vfNote f)
                                                    then
                                                        ( "DF-VERIFY-E006"
                                                        , "Pipeline cannot be statically verified (fail-closed)"
                                                        ,
                                                            [ "Ingest untyped data with `freeze @" ++ sch ++ "` instead of `unsafeFreeze`."
                                                            , "Or validate the output at runtime with `validate @"
                                                                ++ sch
                                                                ++ "` / `enforceChecked [...]`."
                                                            , "Or mark an intentional trusted boundary explicitly with `assumeVerified`."
                                                            ]
                                                        )
                                                    else case vfDerived f of
                                                        Just _ ->
                                                            ( "DF-VERIFY-E001"
                                                            , "Postcondition might fail"
                                                            ,
                                                                [ "Clamp or cap `"
                                                                    ++ col
                                                                    ++ "` in `"
                                                                    ++ fn
                                                                    ++ "` (e.g. `TE.min` / `TE.max` / `T.ifThenElse`) so `"
                                                                    ++ req
                                                                    ++ "` always holds."
                                                                , "Or filter rows in `"
                                                                    ++ fn
                                                                    ++ "` before returning: `& T.filter (<predicate establishing "
                                                                    ++ req
                                                                    ++ ">)`"
                                                                , "Or relax `"
                                                                    ++ req
                                                                    ++ "` in schema `"
                                                                    ++ sch
                                                                    ++ "`"
                                                                    ++ provSuffix
                                                                    ++ "."
                                                                ]
                                                            )
                                                        Nothing ->
                                                            ( "DF-VERIFY-E001"
                                                            , "Postcondition might fail"
                                                            ,
                                                                [ "Add a filter in `"
                                                                    ++ fn
                                                                    ++ "` to establish `"
                                                                    ++ req
                                                                    ++ "` (e.g. `& T.filter (...)`)."
                                                                , "Or strengthen the input schema so `" ++ req ++ "` holds on all input rows."
                                                                , "Or relax `"
                                                                    ++ req
                                                                    ++ "` in schema `"
                                                                    ++ sch
                                                                    ++ "`"
                                                                    ++ provSuffix
                                                                    ++ "."
                                                                ]
                                                            )

-- * Human-readable & JSON diagnostics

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
        let (col, mProv) = splitProvenance (vfColumn f)
            (errCode, title, repairs) = classifyAndRepair f
            (computedVars, inputVars) = partitionComputed (vfModel f)
         in [ text ("[" ++ errCode ++ "] " ++ title)
            , text
                ( "  Location:   "
                    ++ maybe "" (++ " ") (vfSpan f)
                    ++ "in function `"
                    ++ vfFunc f
                    ++ "`"
                )
            , text ("  Target:     schema `" ++ vfSchema f ++ "`, column `" ++ col ++ "`")
            , text
                ( "  Violated:   "
                    ++ vfRequired f
                    ++ maybe "" (\p -> "  (" ++ p ++ ")") mProv
                )
            ]
                ++ maybe
                    []
                    (\d -> [text ("  Expression: " ++ col ++ " = " ++ d)])
                    (vfDerived f)
                ++ maybe [] (\n -> [text ("  Note:       " ++ n)]) (vfNote f)
                ++ ( if null (vfModel f)
                        then []
                        else
                            text "  Counterexample:"
                                : [ text
                                        ( "    Input row:  "
                                            ++ intercalate ", " [k ++ " = " ++ v | (k, v) <- inputVars]
                                        )
                                  | not (null inputVars)
                                  ]
                                ++ [ text
                                        ( "    Computed:   "
                                            ++ intercalate ", " [k ++ " = " ++ v | (k, v) <- computedVars]
                                        )
                                   | not (null computedVars)
                                   ]
                   )
                ++ ( if null repairs
                        then []
                        else
                            text "  Repair (choose one):"
                                : [ text ("    " ++ show idx ++ ". " ++ r)
                                  | (idx, r) <- zip [(1 :: Int) ..] repairs
                                  ]
                   )
                ++ [text ""]

    partitionComputed [] = ([], [])
    partitionComputed (kv@(k, _) : rest) =
        let (cs, is) = partitionComputed rest
         in if isInfixStr " (" k then (kv : cs, is) else (cs, kv : is)

renderFailuresJson :: [VerifyFailure] -> SDoc
renderFailuresJson fs =
    text
        ( "DATAFRAME_VERIFY_JSON:{\"kind\":\"violations\",\"violations\":["
            ++ intercalate "," (map one fs)
            ++ "]}"
        )
  where
    one f =
        let (col, mProv) = splitProvenance (vfColumn f)
            (errCode, title, repairs) = classifyAndRepair f
         in "{"
                ++ intercalate
                    ","
                    [ "\"error_code\":" ++ jStr errCode
                    , "\"title\":" ++ jStr title
                    , "\"function\":" ++ jStr (vfFunc f)
                    , "\"span\":" ++ maybe "null" jStr (vfSpan f)
                    , "\"schema\":" ++ jStr (vfSchema f)
                    , "\"column\":" ++ jStr col
                    , "\"provenance\":" ++ maybe "null" jStr mProv
                    , "\"required\":" ++ jStr (vfRequired f)
                    , "\"derived\":" ++ maybe "null" jStr (vfDerived f)
                    , "\"note\":" ++ maybe "null" jStr (vfNote f)
                    , "\"counterexample\":{"
                        ++ intercalate "," [jStr k ++ ":" ++ jStr v | (k, v) <- vfModel f]
                        ++ "}"
                    , "\"repairs\":[" ++ intercalate "," (map jStr repairs) ++ "]"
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
    text
        ( "DATAFRAME_VERIFY_JSON:{\"kind\":\"verified\",\"functions\":["
            ++ intercalate "," (map jStr fns)
            ++ "]}"
        )

jStr :: String -> String
jStr s = "\"" ++ concatMap esc s ++ "\""
  where
    esc '"' = "\\\""
    esc '\\' = "\\\\"
    esc '\n' = "\\n"
    esc c = [c]
