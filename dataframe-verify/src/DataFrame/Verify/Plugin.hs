{-# LANGUAGE OverloadedStrings #-}

-- | GHC Core-to-Core plugin that verifies 'TypedDataFrame' pipelines using Z3.
module DataFrame.Verify.Plugin (
    plugin,
) where

import Control.Monad (forM, unless, when)
import qualified Data.ByteString.Char8 as BS
import Data.Char (isAlphaNum)
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, mapMaybe)
import Data.Ratio ((%))

import GHC.Core.TyCo.Rep (Type (..), scaledThing)
import GHC.Plugins

import DataFrame.Verify.SMT

-- Plugin registration

plugin :: Plugin
plugin =
    defaultPlugin
        { installCoreToDos = install
        , pluginRecompile = purePlugin
        }

install :: [CommandLineOption] -> [CoreToDo] -> CoreM [CoreToDo]
install opts todos =
    pure
        (CoreDoPluginPass "DataFrame.Verify" (verifyModule ("debug" `elem` opts)) : todos)

-- Schema representation extracted directly from GHC Core

data LoadedSchema = LoadedSchema
    { lsName :: String
    , lsCols :: [(String, SmtSort)]
    , lsRules :: [(String, CoreExpr)]
    -- ^ (origin column or "where", CoreExpr of type TExpr cols Bool)
    }

-- Symbolic execution state (SSA)

data SymState = SymState
    { stVars :: [SmtVar]
    , stColMap :: M.Map String (String, SmtSort)
    , stAsserts :: [String]
    , stDivObligs :: [(String, String)]
    , stFresh :: Int
    , stDerived :: M.Map String String
    }
    deriving (Show)

initStateFromSchema :: M.Map Var CoreExpr -> LoadedSchema -> SymState
initStateFromSchema topExprs spec =
    let vars = [SmtVar (c ++ "_0") s | (c, s) <- lsCols spec]
        colMap = M.fromList [(c, (c ++ "_0", s)) | (c, s) <- lsCols spec]
        asserts =
            [ smt
            | (_, ruleExpr) <- lsRules spec
            , Just (_, smt, _, _) <- [coreToSmt M.empty topExprs colMap ruleExpr]
            ]
     in SymState
            { stVars = vars
            , stColMap = colMap
            , stAsserts = asserts
            , stDivObligs = []
            , stFresh = 1
            , stDerived = M.empty
            }

addColDef :: String -> SmtSort -> String -> String -> SymState -> SymState
addColDef colName sort smtExpr prettyExpr st =
    let idx = stFresh st
        vName = colName ++ "_" ++ show idx
        eqAssert = "(= " ++ vName ++ " " ++ smtExpr ++ ")"
     in st
            { stVars = stVars st ++ [SmtVar vName sort]
            , stColMap = M.insert colName (vName, sort) (stColMap st)
            , stAsserts = stAsserts st ++ [eqAssert]
            , stFresh = idx + 1
            , stDerived = M.insert colName prettyExpr (stDerived st)
            }

addOpaqueCol :: String -> SmtSort -> SymState -> SymState
addOpaqueCol colName sort st =
    let idx = stFresh st
        vName = colName ++ "_" ++ show idx
     in st
            { stVars = stVars st ++ [SmtVar vName sort]
            , stColMap = M.insert colName (vName, sort) (stColMap st)
            , stFresh = idx + 1
            , stDerived = M.insert colName "<opaque>" (stDerived st)
            }

addFilter :: String -> SymState -> SymState
addFilter smtPred st = st{stAsserts = stAsserts st ++ [smtPred]}

addDivObligs :: [(String, String)] -> SymState -> SymState
addDivObligs obs st = st{stDivObligs = stDivObligs st ++ obs}

-- Verification failure representation

data VerifyFailure = VerifyFailure
    { vfFunc :: String
    , vfSchema :: String
    , vfColumn :: String
    , vfRequired :: String
    , vfDerived :: Maybe String
    , vfModel :: [(String, String)]
    , vfNote :: Maybe String
    }

-- Module-level pass

verifyModule :: Bool -> ModGuts -> CoreM ModGuts
verifyModule debug guts = do
    let allBinds = flattenBinds (mg_binds guts)
        topExprs = M.fromList allBinds
        schemas = collectSchemas allBinds
    when debug $
        putMsg (text ("DataFrame.Verify: loaded schemas = " ++ show (M.keys schemas)))
    if M.null schemas
        then pure guts
        else do
            failures <- concat <$> mapM (verifyBind debug schemas topExprs) allBinds
            unless (null failures) $ do
                let doc = renderFailures failures
                liftIO $ throwGhcExceptionIO (PprProgramError "DataFrame.Verify" doc)
            pure guts

-- | Discover refined schemas from top-level @[Rule MySchema]@ bindings.
collectSchemas :: [(Var, CoreExpr)] -> M.Map String LoadedSchema
collectSchemas binds =
    M.fromList
        [ (lsName s, s)
        | (bndr, rhs) <- binds
        , Just (sName, cols) <- [matchRulesListType (idType bndr)]
        , let rules = extractRuleList rhs
              s = LoadedSchema sName cols rules
        ]

matchRulesListType :: Type -> Maybe (String, [(String, SmtSort)])
matchRulesListType ty = case splitTyConApp_maybe (dropForAlls ty) of
    Just (listTc, [elemTy])
        | listTc == listTyCon -> matchRuleElemType elemTy
    _ -> Nothing

matchRuleElemType :: Type -> Maybe (String, [(String, SmtSort)])
matchRuleElemType ty = case ty of
    -- Direct synonym: Rule ClinicalTrial
    TyConApp synTc [schemaArg]
        | occNameString (getOccName synTc) == "Rule" -> extractSchemaSyn schemaArg
    _ -> case splitTyConApp_maybe ty of
        -- Expanded tuple: (Text, TExpr ClinicalTrial Bool)
        Just (_, [_, texprTy]) -> case splitTyConApp_maybe texprTy of
            Just (tc, [schemaArg, _])
                | occNameString (getOccName tc) == "TExpr" -> extractSchemaSyn schemaArg
            _ -> Nothing
        _ -> Nothing

extractSchemaSyn :: Type -> Maybe (String, [(String, SmtSort)])
extractSchemaSyn ty = case ty of
    TyConApp synTc []
        | isTypeSynonymTyCon synTc ->
            let sName = occNameString (getOccName synTc)
                cols = extractSchemaCols (expandTypeSynonyms ty)
             in Just (sName, cols)
    _ -> Nothing

-- | Walk a promoted schema list @'[ '("col", Ty), ... ]@ into @(col, SmtSort)@.
extractSchemaCols :: Type -> [(String, SmtSort)]
extractSchemaCols ty = case splitTyConApp_maybe ty of
    Just (tc, [_, pairTy, restTy])
        | occNameString (getOccName tc) == ":" ->
            case extractColPair pairTy of
                Just p -> p : extractSchemaCols restTy
                Nothing -> extractSchemaCols restTy
    _ -> []

extractColPair :: Type -> Maybe (String, SmtSort)
extractColPair ty = case splitTyConApp_maybe ty of
    Just (_, [_, _, symTy, colTy]) -> do
        fs <- isStrLitTy symTy
        Just (unpackFS fs, ghcTypeToSort colTy)
    _ -> Nothing

-- | Extract @[(origin, texpr)]@ from a Core list of @(Text, TExpr cols Bool)@.
extractRuleList :: CoreExpr -> [(String, CoreExpr)]
extractRuleList = go M.empty
  where
    go env expr = case peel expr of
        Let (NonRec v rhs) body -> go (M.insert v rhs env) body
        Let (Rec pairs) body -> go (foldr (uncurry M.insert) env pairs) body
        Var v | Just rhs <- M.lookup v env -> go env rhs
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
                                maybe id (:) (extractRulePair env pairExpr) (go env restExpr)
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
extractRulePair env expr = case peel expr of
    Var v | Just rhs <- M.lookup v env -> extractRulePair env rhs
    Let (NonRec v rhs) body -> extractRulePair (M.insert v rhs env) body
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
extractStringLit env e = case peel e of
    Lit (LitString bs) -> Just (BS.unpack bs)
    Var v | Just rhs <- M.lookup v env -> extractStringLit env rhs
    app -> case collectArgsPeeling app of
        (Var f, allArgs)
            | occNameString (getOccName f) `elem` ["pack", "unpackCString#", "fromString"] ->
                let valArgs =
                        [ a
                        | a <- allArgs
                        , not (isTypeArg a)
                        , not (isCoArg a)
                        , not (isPredTy (exprType a))
                        ]
                 in case valArgs of
                        [a] -> extractStringLit env a
                        _ -> Nothing
        _ -> Nothing

-- Verifying a single top-level binding

verifyBind ::
    Bool ->
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    (Var, CoreExpr) ->
    CoreM [VerifyFailure]
verifyBind debug schemas topExprs (bndr, rhs) = do
    let fnName = occNameString (getOccName bndr)
        fnTy = idType bndr
        (_, retTy) = splitFunTys (dropForAlls fnTy)
        mRetSchema = lookupSchemaType schemas retTy
    when debug $
        putMsg
            (text ("  bind " ++ fnName ++ " -> retSchema=" ++ show (fmap lsName mRetSchema)))
    case mRetSchema of
        Nothing -> pure []
        Just retSpec -> do
            let (lams, body) = collectBinders rhs
                initDfEnv =
                    M.fromList
                        [ (v, initStateFromSchema topExprs sp)
                        | v <- lams
                        , not (isTyVar v)
                        , Just sp <- [lookupSchemaType schemas (idType v)]
                        ]
            (mSt, callFailures) <- execDF schemas topExprs initDfEnv M.empty fnName body
            when debug $
                putMsg
                    ( text
                        ( "    initDfEnv="
                            ++ show (M.size initDfEnv)
                            ++ " mSt="
                            ++ show (fmap stColMap mSt)
                        )
                    )
            case mSt of
                Nothing -> pure callFailures
                Just finalSt -> do
                    retFailures <- checkStateAgainstSchema topExprs fnName retSpec finalSt
                    pure (callFailures ++ retFailures)

-- Recognizing TypedDataFrame <Schema> and column types

lookupSchemaType :: M.Map String LoadedSchema -> Type -> Maybe LoadedSchema
lookupSchemaType schemas ty = case snd (splitForAllTyCoVars ty) of
    TyConApp tc [arg]
        | occNameString (getOccName tc) == "TypedDataFrame" ->
            case arg of
                TyConApp synTc []
                    | isTypeSynonymTyCon synTc ->
                        M.lookup (occNameString (getOccName synTc)) schemas
                _ -> Nothing
    _ -> Nothing

exprResultSort :: CoreExpr -> SmtSort
exprResultSort e = case splitTyConApp_maybe (exprType e) of
    Just (tc, [_, aTy]) | occNameString (getOccName tc) == "TExpr" -> ghcTypeToSort aTy
    _ -> ghcTypeToSort (exprType e)

ghcTypeToSort :: Type -> SmtSort
ghcTypeToSort ty = case splitTyConApp_maybe ty of
    Just (tc, _) -> case occNameString (getOccName tc) of
        "Double" -> SReal
        "Float" -> SReal
        "Int" -> SInt
        "Int8" -> SInt
        "Int16" -> SInt
        "Int32" -> SInt
        "Int64" -> SInt
        "Integer" -> SInt
        "Word" -> SInt
        "Word8" -> SInt
        "Word16" -> SInt
        "Word32" -> SInt
        "Word64" -> SInt
        "Text" -> SString
        "Bool" -> SBool
        other -> SOpaque ("Sort_" ++ filter isAlphaNum other)
    Nothing -> SOpaque "Sort_Opaque"

-- Symbolic execution of TypedDataFrame pipelines in Core

execDF ::
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execDF schemas topExprs dfEnv exprEnv fnName expr = case peel expr of
    Var v -> pure (M.lookup v dfEnv, [])
    Let (NonRec v rhs) body -> do
        (mSt, fs1) <- execDF schemas topExprs dfEnv exprEnv fnName rhs
        let dfEnv' = maybe dfEnv (\st -> M.insert v st dfEnv) mSt
            exprEnv' = M.insert v rhs exprEnv
        (res, fs2) <- execDF schemas topExprs dfEnv' exprEnv' fnName body
        pure (res, fs1 ++ fs2)
    Let (Rec pairs) body -> do
        let exprEnv' = foldr (\(v, r) m -> M.insert v r m) exprEnv pairs
        execDF schemas topExprs dfEnv exprEnv' fnName body
    Case scrut _ _ alts -> do
        (mScrutSt, fs1) <- execDF schemas topExprs dfEnv exprEnv fnName scrut
        case alts of
            [Alt _ [v] rhs] -> do
                let dfEnv' = maybe dfEnv (\st -> M.insert v st dfEnv) mScrutSt
                (res, fs2) <- execDF schemas topExprs dfEnv' exprEnv fnName rhs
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
                        ("&", [x, g]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName (App g x)
                        ("$", [g, x]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName (App g x)
                        ("filter", [predExpr, dfExpr]) -> do
                            (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                            case mSt of
                                Nothing -> pure (Nothing, fs)
                                Just st ->
                                    case coreToSmt exprEnv topExprs (stColMap st) predExpr of
                                        Just (_, smtP, _, divObs) ->
                                            pure (Just (addDivObligs divObs (addFilter smtP st)), fs)
                                        Nothing -> pure (Just st, fs)
                        ("replaceColumn", [valExpr, dfExpr]) ->
                            execColWrite schemas topExprs dfEnv exprEnv fnName tyArgs valExpr dfExpr
                        ("derive", [valExpr, dfExpr]) ->
                            execColWrite schemas topExprs dfEnv exprEnv fnName tyArgs valExpr dfExpr
                        (op, [_, dfExpr])
                            | op `elem` ["sortBy", "take", "takeLast", "drop", "dropLast", "range", "topBy"] ->
                                execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        (op, [dfExpr])
                            | op `elem` ["distinct", "select", "exclude"] ->
                                execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        ("rename", [dfExpr]) -> do
                            (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                            let symNames = mapMaybe isStrLitTy tyArgs
                            case (mSt, symNames) of
                                (Just st, oldFs : newFs : _) ->
                                    let oldName = unpackFS oldFs
                                        newName = unpackFS newFs
                                        colMap' = case M.lookup oldName (stColMap st) of
                                            Just entry -> M.insert newName entry (M.delete oldName (stColMap st))
                                            Nothing -> stColMap st
                                     in pure (Just st{stColMap = colMap'}, fs)
                                _ -> pure (mSt, fs)
                        (op, _)
                            | op `elem` ["freeze", "validate", "freezeWith", "validateWith"] ->
                                case lookupSchemaType schemas (exprType appExpr) of
                                    Just sp -> pure (Just (initStateFromSchema topExprs sp), [])
                                    Nothing -> pure (Nothing, [])
                        ("forget", [dfExpr]) -> do
                            (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                            pure (fmap (\st -> st{stAsserts = [], stDivObligs = []}) mSt, fs)
                        (_, [dfArg]) -> do
                            (mArgSt, fs1) <- execDF schemas topExprs dfEnv exprEnv fnName dfArg
                            let (fArgTys, fRetTy) = splitFunTys (dropForAlls (idType f))
                                valArgTys = [scaledThing a | a <- fArgTys, not (isPredTy (scaledThing a))]
                                mExpectedIn = case valArgTys of
                                    (t : _) -> lookupSchemaType schemas t
                                    [] -> Nothing
                                mOut = lookupSchemaType schemas fRetTy
                            callFs <- case (mArgSt, mExpectedIn) of
                                (Just argSt, Just inSpec) ->
                                    checkStateAgainstSchema topExprs (fnName ++ " -> " ++ fName) inSpec argSt
                                _ -> pure []
                            let outSt = fmap (initStateFromSchema topExprs) mOut
                            pure (outSt, fs1 ++ callFs)
                        _ -> pure (Nothing, [])
            _ -> pure (Nothing, [])

execColWrite ::
    M.Map String LoadedSchema ->
    M.Map Var CoreExpr ->
    M.Map Var SymState ->
    M.Map Var CoreExpr ->
    String ->
    [Type] ->
    CoreExpr ->
    CoreExpr ->
    CoreM (Maybe SymState, [VerifyFailure])
execColWrite schemas topExprs dfEnv exprEnv fnName tyArgs valExpr dfExpr = do
    (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
    let mColName = case mapMaybe isStrLitTy tyArgs of
            (fsName : _) -> Just (unpackFS fsName)
            [] -> Nothing
    case (mSt, mColName) of
        (Just st, Just colName) ->
            let sort = exprResultSort valExpr
             in case coreToSmt exprEnv topExprs (stColMap st) valExpr of
                    Just (eSort, smtTerm, prettyStr, divObs) ->
                        let finalSort = if sort == SReal || eSort == SReal then SReal else sort
                            smtFinal =
                                if finalSort == SReal && eSort == SInt
                                    then "(to_real " ++ smtTerm ++ ")"
                                    else smtTerm
                            st' =
                                addDivObligs divObs $
                                    addColDef colName finalSort smtFinal prettyStr st
                         in pure (Just st', fs)
                    Nothing ->
                        pure (Just (addOpaqueCol colName sort st), fs)
        _ -> pure (mSt, fs)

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

-- Core TExpr -> SMT-LIB2 translator returning (sort, term, pretty, divObligs).

coreToSmt ::
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    M.Map String (String, SmtSort) ->
    CoreExpr ->
    Maybe (SmtSort, String, String, [(String, String)])
coreToSmt exprEnv topExprs colMap = go
  where
    go e = case peel e of
        Lit l -> literalToSmt l
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (snd (collectBinders rhs))
            | Just rhs <- M.lookup v topExprs -> go (snd (collectBinders rhs))
            | occNameString (getOccName v) == "True" -> Just (SBool, "true", "True", [])
            | occNameString (getOccName v) == "False" -> Just (SBool, "false", "False", [])
        Let (NonRec v rhs) body ->
            coreToSmt (M.insert v rhs exprEnv) topExprs colMap body
        Let (Rec pairs) body ->
            coreToSmt (foldr (uncurry M.insert) exprEnv pairs) topExprs colMap body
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
                    Var f ->
                        let fn = occNameString (getOccName f)
                         in case (fn, valArgs) of
                                (_, [])
                                    | Just rhs <- M.lookup f exprEnv -> go (snd (collectBinders rhs))
                                    | Just rhs <- M.lookup f topExprs -> go (snd (collectBinders rhs))
                                ("col", []) -> case mapMaybe isStrLitTy tyArgs of
                                    (s : _) ->
                                        let cName = unpackFS s
                                         in case M.lookup cName colMap of
                                                Just (vName, sort) -> Just (sort, vName, cName, [])
                                                Nothing -> Just (SInt, cName, cName, [])
                                    _ -> Nothing
                                (wrap, [a])
                                    | wrap
                                        `elem` [ "lit"
                                               , "I#"
                                               , "D#"
                                               , "F#"
                                               , "IS"
                                               , "fromInteger"
                                               , "fromIntegral"
                                               , "fromRational"
                                               , "integerFromInt#"
                                               , "unpackCString#"
                                               , "pack"
                                               , "fromString"
                                               ] ->
                                        go a
                                (op, [nExpr, dExpr])
                                    | op `elem` ["%", ":%"] -> do
                                        n <- extractInt nExpr
                                        d <- extractInt dExpr
                                        if d /= 0
                                            then
                                                let r = n % d
                                                 in Just (SReal, renderRational r, show (fromRational r :: Double), [])
                                            else Nothing
                                ("not", [a]) -> do
                                    (_, ta, pa, oa) <- go a
                                    Just (SBool, "(not " ++ ta ++ ")", "not (" ++ pa ++ ")", oa)
                                ("negate", [a]) -> do
                                    (sa, ta, pa, oa) <- go a
                                    Just (sa, "(- " ++ ta ++ ")", "-" ++ pa, oa)
                                ("abs", [a]) -> do
                                    (sa, ta, pa, oa) <- go a
                                    let smt = case sa of
                                            SReal -> "(ite (< " ++ ta ++ " 0.0) (- " ++ ta ++ ") " ++ ta ++ ")"
                                            _ -> "(abs " ++ ta ++ ")"
                                    Just (sa, smt, "abs(" ++ pa ++ ")", oa)
                                ("length", [a]) -> do
                                    (_, ta, pa, oa) <- go a
                                    Just (SInt, "(str.len " ++ ta ++ ")", "length(" ++ pa ++ ")", oa)
                                ("relu", [a]) -> do
                                    (sa, ta, pa, oa) <- go a
                                    let z = if sa == SReal then "0.0" else "0"
                                    Just
                                        ( sa
                                        , "(ite (> " ++ ta ++ " " ++ z ++ ") " ++ ta ++ " " ++ z ++ ")"
                                        , "relu(" ++ pa ++ ")"
                                        , oa
                                        )
                                ("ifThenElse", [cExpr, tExpr, eExpr]) -> do
                                    (_, tc, pc, oc) <- go cExpr
                                    (st, tt, pt, ot) <- go tExpr
                                    (se, te, pe, oe) <- go eExpr
                                    let (sort, tt', te') = unifyArith (st, tt) (se, te)
                                        ot' = [(desc, "(=> " ++ tc ++ " " ++ ob ++ ")") | (desc, ob) <- ot]
                                        oe' = [(desc, "(=> (not " ++ tc ++ ") " ++ ob ++ ")") | (desc, ob) <- oe]
                                    Just
                                        ( sort
                                        , "(ite " ++ tc ++ " " ++ tt' ++ " " ++ te' ++ ")"
                                        , "if " ++ pc ++ " then " ++ pt ++ " else " ++ pe
                                        , oc ++ ot' ++ oe'
                                        )
                                ("min", [a, b]) -> do
                                    (sa, ta, pa, oa) <- go a
                                    (sb, tb, pb, ob) <- go b
                                    let (sort, ta', tb') = unifyArith (sa, ta) (sb, tb)
                                    Just
                                        ( sort
                                        , "(ite (<= " ++ ta' ++ " " ++ tb' ++ ") " ++ ta' ++ " " ++ tb' ++ ")"
                                        , "min(" ++ pa ++ ", " ++ pb ++ ")"
                                        , oa ++ ob
                                        )
                                ("max", [a, b]) -> do
                                    (sa, ta, pa, oa) <- go a
                                    (sb, tb, pb, ob) <- go b
                                    let (sort, ta', tb') = unifyArith (sa, ta) (sb, tb)
                                    Just
                                        ( sort
                                        , "(ite (>= " ++ ta' ++ " " ++ tb' ++ ") " ++ ta' ++ " " ++ tb' ++ ")"
                                        , "max(" ++ pa ++ ", " ++ pb ++ ")"
                                        , oa ++ ob
                                        )
                                (op, [a, b])
                                    | op `elem` [".&&.", ".&&", "and", "&&"] -> do
                                        (_, ta, pa, oa) <- go a
                                        (_, tb, pb, ob) <- go b
                                        Just (SBool, "(and " ++ ta ++ " " ++ tb ++ ")", pa ++ " && " ++ pb, oa ++ ob)
                                    | op `elem` [".||.", ".||", "or", "||"] -> do
                                        (_, ta, pa, oa) <- go a
                                        (_, tb, pb, ob) <- go b
                                        Just
                                            ( SBool
                                            , "(or " ++ ta ++ " " ++ tb ++ ")"
                                            , "(" ++ pa ++ " || " ++ pb ++ ")"
                                            , oa ++ ob
                                            )
                                    | Just (smtOp, sym) <- matchCmp op -> do
                                        (sa, ta, pa, oa) <- go a
                                        (sb, tb, pb, ob) <- go b
                                        let (_, ta', tb') = unifyArith (sa, ta) (sb, tb)
                                            smt =
                                                if smtOp == "/="
                                                    then "(not (= " ++ ta' ++ " " ++ tb' ++ "))"
                                                    else "(" ++ smtOp ++ " " ++ ta' ++ " " ++ tb' ++ ")"
                                        Just (SBool, smt, pa ++ " " ++ sym ++ " " ++ pb, oa ++ ob)
                                    | op `elem` ["+", ".+.", ".+"] -> binArith "+" a b
                                    | op `elem` ["-", ".-.", ".-"] -> binArith "-" a b
                                    | op `elem` ["*", ".*.", ".*"] -> binArith "*" a b
                                    | op `elem` ["/", "./.", "./"] -> do
                                        (sa, ta, pa, oa) <- go a
                                        (sb, tb, pb, ob) <- go b
                                        let ta' = toRealTerm sa ta
                                            tb' = toRealTerm sb tb
                                            zero = if sb == SReal then "0.0" else "0"
                                            divOb =
                                                ( "division by zero: " ++ pb ++ " /= 0"
                                                , "(not (= " ++ tb ++ " " ++ zero ++ "))"
                                                )
                                        Just
                                            ( SReal
                                            , "(/ " ++ ta' ++ " " ++ tb' ++ ")"
                                            , "(" ++ pa ++ " / " ++ pb ++ ")"
                                            , oa ++ ob ++ [divOb]
                                            )
                                ("$", [g, x]) -> go (App g x)
                                ("&", [x, g]) -> go (App g x)
                                _ -> Nothing
                    _ -> Nothing

    binArith op a b = do
        (sa, ta, pa, oa) <- go a
        (sb, tb, pb, ob) <- go b
        let (sort, ta', tb') = unifyArith (sa, ta) (sb, tb)
        Just
            ( sort
            , "(" ++ op ++ " " ++ ta' ++ " " ++ tb' ++ ")"
            , "(" ++ pa ++ " " ++ op ++ " " ++ pb ++ ")"
            , oa ++ ob
            )

    matchCmp op
        | op `elem` [".==.", ".==", "eq", "=="] = Just ("=", "==")
        | op `elem` ["./=.", "./=", "/="] = Just ("/=", "/=")
        | op `elem` [".<.", ".<", "lt", "<"] = Just ("<", "<")
        | op `elem` [".<=.", ".<=", "leq", "<="] = Just ("<=", "<=")
        | op `elem` [".>.", ".>", "gt", ">"] = Just (">", ">")
        | op `elem` [".>=.", ".>=", "geq", ">="] = Just (">=", ">=")
        | otherwise = Nothing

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

literalToSmt :: Literal -> Maybe (SmtSort, String, String, [(String, String)])
literalToSmt (LitNumber _ n) =
    let smt = if n < 0 then "(- " ++ show (abs n) ++ ")" else show n
     in Just (SInt, smt, show n, [])
literalToSmt (LitFloat r) = Just (SReal, renderRational r, show (fromRational r :: Double), [])
literalToSmt (LitDouble r) = Just (SReal, renderRational r, show (fromRational r :: Double), [])
literalToSmt (LitString bs) =
    let s = BS.unpack bs
     in Just (SString, "\"" ++ escapeStr s ++ "\"", show s, [])
literalToSmt _ = Nothing

-- Discharging proof obligations with Z3

checkStateAgainstSchema ::
    M.Map Var CoreExpr ->
    String ->
    LoadedSchema ->
    SymState ->
    CoreM [VerifyFailure]
checkStateAgainstSchema topExprs fnName targetSpec st = do
    divFailures <- forM (stDivObligs st) $ \(desc, obSmt) -> do
        res <- liftIO (checkObligation (SmtQuery (stVars st) (stAsserts st) obSmt))
        pure $
            toFailure
                fnName
                (lsName targetSpec)
                "<division>"
                desc
                Nothing
                (Just "Denominator could be 0 on a valid input row.")
                st
                res

    invFailures <- forM (lsRules targetSpec) $ \(origin, ruleExpr) ->
        case coreToSmt M.empty topExprs (stColMap st) ruleExpr of
            Nothing -> pure Nothing
            Just (_, obSmt, prettyRule, _) -> do
                res <- liftIO (checkObligation (SmtQuery (stVars st) (stAsserts st) obSmt))
                pure $
                    toFailure
                        fnName
                        (lsName targetSpec)
                        origin
                        prettyRule
                        (M.lookup origin (stDerived st))
                        Nothing
                        st
                        res

    pure (catMaybes (divFailures ++ invFailures))

toFailure ::
    String ->
    String ->
    String ->
    String ->
    Maybe String ->
    Maybe String ->
    SymState ->
    SmtResult ->
    Maybe VerifyFailure
toFailure _ _ _ _ _ _ _ Proven = Nothing
toFailure fn sch col req drv note st (Counterexample model) =
    Just (VerifyFailure fn sch col req drv (relevantModel st model) note)
toFailure fn sch col req drv _ _ (SolverUnknown errMsg) =
    Just
        (VerifyFailure fn sch col req drv [] (Just ("Z3 returned unknown: " ++ errMsg)))
toFailure fn sch col req drv _ _ (SolverError errMsg) =
    Just (VerifyFailure fn sch col req drv [] (Just ("Z3 error: " ++ errMsg)))

relevantModel :: SymState -> [(String, String)] -> [(String, String)]
relevantModel st model =
    let m = M.fromList model
     in [(svName v, val) | v <- stVars st, Just val <- [M.lookup (svName v) m]]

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
        [ text ("  Function: " ++ vfFunc f)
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
                            : [ text ("    " ++ pad 20 k ++ " = " ++ v)
                              | (k, v) <- vfModel f
                              ]
               )
            ++ [text ""]

    pad n s = s ++ replicate (max 1 (n - length s)) ' '
