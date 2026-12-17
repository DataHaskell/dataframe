{-# LANGUAGE OverloadedStrings #-}

-- | GHC Core-to-Core plugin that verifies 'TypedDataFrame' pipelines with Z3.
module DataFrame.Verify.Plugin (
    plugin,
) where

import Control.Monad (forM, unless, when)
import qualified Data.ByteString.Char8 as BS
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, mapMaybe)
import Data.Ratio ((%))
import qualified Data.Set as S

import GHC.Core.TyCo.Rep (Type (..), scaledThing)
import GHC.Plugins
import GHC.Types.Literal (Literal (..))
import GHC.Unit.Module.Deps (dep_direct_mods)
import GHC.Unit.Types (Definite (..), GenUnit (..), GenWithIsBoot (..))

import DataFrame.Verify.AST
import DataFrame.Verify.SMT

-- * Plugin registration

plugin :: Plugin
plugin =
    defaultPlugin
        { installCoreToDos = install
        , pluginRecompile = purePlugin
        }

install :: [CommandLineOption] -> [CoreToDo] -> CoreM [CoreToDo]
install opts todos =
    -- Insert at the very front so we inspect un-inlined Core.
    pure
        (CoreDoPluginPass "DataFrame.Verify" (verifyModule ("debug" `elem` opts)) : todos)

-- * Symbolic execution state

data SymState = SymState
    { stVars :: [SmtVar]
    , stColMap :: M.Map String (String, SmtSort)
    -- ^ Column name -> (current SSA var name, SMT sort)
    , stAsserts :: [String]
    -- ^ Accumulated SMT-LIB2 boolean assertions (axioms, filters, SSA defs)
    , stDivObligs :: [(String, String)]
    -- ^ (human description, SMT-LIB2 obligation "denom /= 0")
    , stFresh :: Int
    -- ^ Counter for fresh SSA indices
    , stDerived :: M.Map String String
    -- ^ Column name -> pretty-printed defining expression (for diagnostics)
    }
    deriving (Show)

initStateFromSchema :: SchemaSpec -> SymState
initStateFromSchema spec =
    let vars = [SmtVar (csName c ++ "_0") (colTypeToSort (csType c)) | c <- ssCols spec]
        colMap =
            M.fromList
                [(csName c, (csName c ++ "_0", colTypeToSort (csType c))) | c <- ssCols spec]
        asserts = [renderPredSMT colMap p | (_orig, p) <- allSchemaPreds spec]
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

-- * Verification failure representation

data VerifyFailure = VerifyFailure
    { vfFunc :: String
    , vfSchema :: String
    , vfColumn :: String
    , vfRequired :: String
    , vfDerived :: Maybe String
    , vfModel :: [(String, String)]
    , vfNote :: Maybe String
    }

-- * Module-level pass

verifyModule :: Bool -> ModGuts -> CoreM ModGuts
verifyModule debug guts = do
    schemas <- collectSchemas guts
    when debug $
        putMsg (text ("DataFrame.Verify: loaded schemas = " ++ show (M.keys schemas)))
    if M.null schemas
        then pure guts
        else do
            let allBinds = flattenBinds (mg_binds guts)
                -- Map of top-level Exprs so helper TExprs can be resolved
                topExprs = M.fromList allBinds
            failures <- concat <$> mapM (verifyBind debug schemas topExprs) allBinds
            unless (null failures) $ do
                let doc = renderFailures failures
                liftIO $ throwGhcExceptionIO (PprProgramError "DataFrame.Verify" doc)
            pure guts

collectSchemas :: ModGuts -> CoreM (M.Map String SchemaSpec)
collectSchemas guts = do
    hscEnv <- getHscEnv
    annEnv <- liftIO $ prepareAnnotations hscEnv (Just guts)
    let thisMod = mg_module guts
        impMods =
            [ mkModule (RealUnit (Definite uid)) (gwib_mod gwib)
            | (uid, gwib) <- S.toList (dep_direct_mods (mg_deps guts))
            ]
        allMods = thisMod : impMods
        specs =
            concatMap
                (\m -> findAnns deserializeWithData annEnv (ModuleTarget m) :: [SchemaSpec])
                allMods
    pure $ M.fromList [(ssName s, s) | s <- specs]

-- * Verifying a single top-level binding

verifyBind ::
    Bool ->
    M.Map String SchemaSpec ->
    M.Map Var CoreExpr ->
    (Var, CoreExpr) ->
    CoreM [VerifyFailure]
verifyBind debug schemas topExprs (bndr, rhs) = do
    let fnName = occNameString (getOccName bndr)
        fnTy = idType bndr
        (argTys, retTy) = splitFunTys (dropForAlls fnTy)
        -- Only verify bindings returning a known refined schema.
        mRetSchema = lookupSchemaType schemas retTy
    when debug $
        putMsg
            (text ("  bind " ++ fnName ++ " -> retSchema=" ++ show (fmap ssName mRetSchema)))
    case mRetSchema of
        Nothing -> pure []
        Just retSpec -> do
            let (lams, body) = collectBinders rhs
                -- Initialize symbolic state for schema-typed parameters
                initDfEnv =
                    M.fromList
                        [ (v, initStateFromSchema sp)
                        | v <- lams
                        , not (isTyVar v)
                        , Just sp <- [lookupSchemaType schemas (idType v)]
                        ]
                _ = argTys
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
                    retFailures <- checkStateAgainstSchema fnName retSpec finalSt
                    pure (callFailures ++ retFailures)

-- * Recognizing TypedDataFrame <Schema> in GHC Types

lookupSchemaType :: M.Map String SchemaSpec -> Type -> Maybe SchemaSpec
lookupSchemaType schemas ty = case stripType ty of
    TyConApp tc [arg]
        | occNameString (getOccName tc) == "TypedDataFrame" ->
            case arg of
                TyConApp synTc []
                    | isTypeSynonymTyCon synTc ->
                        M.lookup (occNameString (getOccName synTc)) schemas
                _ -> Nothing
    _ -> Nothing
  where
    stripType t = case splitForAllTyCoVars t of
        (_, inner) -> inner

-- | Extract the column's SMT sort from a @TExpr cols a@ Core expression.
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
        "Integer" -> SInt
        "Text" -> SString
        "Bool" -> SBool
        _ -> SInt
    Nothing -> SInt

-- * Symbolic execution of TypedDataFrame pipelines in Core

execDF ::
    M.Map String SchemaSpec ->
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
        -- Handle e.g. `case freeze @Schema raw of Right df -> ...`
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
                        -- x & g  ==>  g x
                        ("&", [x, g]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName (App g x)
                        -- g $ x  ==>  g x
                        ("$", [g, x]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName (App g x)
                        -- filter predExpr df
                        ("filter", [predExpr, dfExpr]) -> do
                            (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                            case mSt of
                                Nothing -> pure (Nothing, fs)
                                Just st ->
                                    case translatePred exprEnv topExprs (stColMap st) predExpr of
                                        Just (p, divObs) -> do
                                            let smtP = renderPredSMT (stColMap st) p
                                                st' = addDivObligs divObs (addFilter smtP st)
                                            pure (Just st', fs)
                                        Nothing -> pure (Just st, fs)
                        -- replaceColumn @"col" valExpr df
                        ("replaceColumn", [valExpr, dfExpr]) ->
                            execColWrite schemas topExprs dfEnv exprEnv fnName tyArgs valExpr dfExpr
                        -- derive @"col" valExpr df
                        ("derive", [valExpr, dfExpr]) ->
                            execColWrite schemas topExprs dfEnv exprEnv fnName tyArgs valExpr dfExpr
                        -- Row-preserving operations (keep all invariants!)
                        (op, [_, dfExpr])
                            | op `elem` ["sortBy", "take", "takeLast", "drop", "dropLast", "range", "topBy"] ->
                                execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        ("distinct", [dfExpr]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        ("select", [dfExpr]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        ("exclude", [dfExpr]) ->
                            execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                        -- rename @"old" @"new" df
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
                        -- freeze / validate establish the target schema
                        (op, _)
                            | op `elem` ["freeze", "validate", "freezeWith", "validateWith"] ->
                                case lookupSchemaType schemas (exprType appExpr) of
                                    Just sp -> pure (Just (initStateFromSchema sp), [])
                                    Nothing -> pure (Nothing, [])
                        -- forget drops accumulated path conditions
                        ("forget", [dfExpr]) -> do
                            (mSt, fs) <- execDF schemas topExprs dfEnv exprEnv fnName dfExpr
                            pure (fmap (\st -> st{stAsserts = [], stDivObligs = []}) mSt, fs)
                        -- Modular call to f :: TypedDataFrame S1 -> S2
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
                                    checkStateAgainstSchema (fnName ++ " -> " ++ fName) inSpec argSt
                                _ -> pure []
                            let outSt = case mOut of
                                    Just outSpec -> Just (initStateFromSchema outSpec)
                                    Nothing -> Nothing
                            pure (outSt, fs1 ++ callFs)
                        _ -> pure (Nothing, [])
            _ -> pure (Nothing, [])

execColWrite ::
    M.Map String SchemaSpec ->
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
             in case translateAExpr exprEnv topExprs (stColMap st) valExpr of
                    Just (aexpr, divObs) ->
                        let (eSort, smtTerm) = renderAExprSMT (stColMap st) aexpr
                            finalSort = if sort == SReal || eSort == SReal then SReal else sort
                            smtFinal =
                                if finalSort == SReal && eSort == SInt
                                    then "(to_real " ++ smtTerm ++ ")"
                                    else smtTerm
                            st' =
                                addDivObligs divObs $
                                    addColDef colName finalSort smtFinal (prettyAExpr aexpr) st
                         in pure (Just st', fs)
                    Nothing ->
                        -- Opaque expression (e.g. UDF): drop column facts
                        pure (Just (addOpaqueCol colName sort st), fs)
        _ -> pure (mSt, fs)

peel :: CoreExpr -> CoreExpr
peel (Tick _ e) = peel e
peel (Cast e _) = peel e
peel e = e

-- | Like 'collectArgs', peeling 'Tick' and 'Cast' along the application spine.
collectArgsPeeling :: CoreExpr -> (CoreExpr, [CoreExpr])
collectArgsPeeling = go []
  where
    go args (Tick _ e) = go args e
    go args (Cast e _) = go args e
    go args (App f a) = go (a : args) f
    go args e = (e, args)

-- * Translating Core TExpr ASTs into DataFrame.Verify.AST

translatePred ::
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    M.Map String (String, SmtSort) ->
    CoreExpr ->
    Maybe (Pred, [(String, String)])
translatePred exprEnv topExprs colMap = go
  where
    go e = case peel e of
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (snd (collectBinders rhs))
            | Just rhs <- M.lookup v topExprs -> go (snd (collectBinders rhs))
            | occNameString (getOccName v) == "True" -> Just (PBool True, [])
            | occNameString (getOccName v) == "False" -> Just (PBool False, [])
        Let (NonRec v rhs) body ->
            translatePred (M.insert v rhs exprEnv) topExprs colMap body
        Let (Rec pairs) body ->
            translatePred (foldr (uncurry M.insert) exprEnv pairs) topExprs colMap body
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
                                    (s : _) -> Just (PCol (unpackFS s), [])
                                    _ -> Nothing
                                ("lit", [a]) -> go a
                                ("not", [a]) -> do
                                    (p, obs) <- go a
                                    Just (PNot p, obs)
                                (op, [a, b])
                                    | op `elem` [".&&.", ".&&", "and", "&&"] -> do
                                        (p1, o1) <- go a
                                        (p2, o2) <- go b
                                        Just (PAnd p1 p2, o1 ++ o2)
                                    | op `elem` [".||.", ".||", "or", "||"] -> do
                                        (p1, o1) <- go a
                                        (p2, o2) <- go b
                                        Just (POr p1 p2, o1 ++ o2)
                                    | Just cmp <- matchCmp op -> do
                                        (e1, o1) <- translateAExpr exprEnv topExprs colMap a
                                        (e2, o2) <- translateAExpr exprEnv topExprs colMap b
                                        Just (PCmp cmp e1 e2, o1 ++ o2)
                                ("$", [g, x]) -> go (App g x)
                                ("&", [x, g]) -> go (App g x)
                                _ -> Nothing
                    _ -> Nothing

    matchCmp op
        | op `elem` [".==.", ".==", "eq", "=="] = Just CEq
        | op `elem` ["./=.", "./=", "/="] = Just CNe
        | op `elem` [".<.", ".<", "lt", "<"] = Just CLt
        | op `elem` [".<=.", ".<=", "leq", "<="] = Just CLe
        | op `elem` [".>.", ".>", "gt", ">"] = Just CGt
        | op `elem` [".>=.", ".>=", "geq", ">="] = Just CGe
        | otherwise = Nothing

translateAExpr ::
    M.Map Var CoreExpr ->
    M.Map Var CoreExpr ->
    M.Map String (String, SmtSort) ->
    CoreExpr ->
    Maybe (AExpr, [(String, String)])
translateAExpr exprEnv topExprs colMap = go
  where
    go e = case peel e of
        Lit l -> literalToAExpr l
        Var v
            | Just rhs <- M.lookup v exprEnv -> go (snd (collectBinders rhs))
            | Just rhs <- M.lookup v topExprs -> go (snd (collectBinders rhs))
        Let (NonRec v rhs) body ->
            translateAExpr (M.insert v rhs exprEnv) topExprs colMap body
        Let (Rec pairs) body ->
            translateAExpr (foldr (uncurry M.insert) exprEnv pairs) topExprs colMap body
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
                                    (s : _) -> Just (ACol (unpackFS s), [])
                                    _ -> Nothing
                                ("lit", [a]) -> go a
                                ("I#", [a]) -> go a
                                ("D#", [a]) -> go a
                                ("F#", [a]) -> go a
                                ("IS", [a]) -> go a
                                ("fromInteger", [a]) -> go a
                                ("fromIntegral", [a]) -> go a
                                ("fromRational", [a]) -> go a
                                ("integerFromInt#", [a]) -> go a
                                ("unpackCString#", [a]) -> go a
                                ("pack", [a]) -> go a
                                ("fromString", [a]) -> go a
                                (op, [nExpr, dExpr]) | op `elem` ["%", ":%"] -> do
                                    (AInt n, _) <- go nExpr
                                    (AInt d, _) <- go dExpr
                                    if d /= 0 then Just (AReal (n % d), []) else Nothing
                                ("negate", [a]) -> do
                                    (e1, o1) <- go a
                                    Just (ANeg e1, o1)
                                ("abs", [a]) -> do
                                    (e1, o1) <- go a
                                    Just (AAbs e1, o1)
                                ("length", [a]) -> do
                                    (e1, o1) <- go a
                                    Just (ALen e1, o1)
                                ("relu", [a]) -> do
                                    (e1, o1) <- go a
                                    Just (AIte (PCmp CGt e1 (AInt 0)) e1 (AInt 0), o1)
                                ("ifThenElse", [cExpr, tExpr, eExpr]) -> do
                                    (c, oc) <- translatePred exprEnv topExprs colMap cExpr
                                    (t, ot) <- go tExpr
                                    (f', of') <- go eExpr
                                    -- Guard branch division obligations
                                    let cSmt = renderPredSMT colMap c
                                        ot' = [(desc, "(=> " ++ cSmt ++ " " ++ ob ++ ")") | (desc, ob) <- ot]
                                        of'' = [(desc, "(=> (not " ++ cSmt ++ ") " ++ ob ++ ")") | (desc, ob) <- of']
                                    Just (AIte c t f', oc ++ ot' ++ of'')
                                ("min", [a, b]) -> do
                                    (e1, o1) <- go a
                                    (e2, o2) <- go b
                                    Just (AIte (PCmp CLe e1 e2) e1 e2, o1 ++ o2)
                                ("max", [a, b]) -> do
                                    (e1, o1) <- go a
                                    (e2, o2) <- go b
                                    Just (AIte (PCmp CGe e1 e2) e1 e2, o1 ++ o2)
                                (op, [a, b])
                                    | op `elem` ["+", ".+.", ".+"] -> bin BAdd a b
                                    | op `elem` ["-", ".-.", ".-"] -> bin BSub a b
                                    | op `elem` ["*", ".*.", ".*"] -> bin BMul a b
                                    | op `elem` ["/", "./.", "./"] -> do
                                        (e1, o1) <- go a
                                        (e2, o2) <- go b
                                        let (sb, tb) = renderAExprSMT colMap e2
                                            zero = if sb == SReal then "0.0" else "0"
                                            divOb =
                                                ( "division by zero: " ++ prettyAExpr e2 ++ " /= 0"
                                                , "(not (= " ++ tb ++ " " ++ zero ++ "))"
                                                )
                                        Just (ABin BDiv e1 e2, o1 ++ o2 ++ [divOb])
                                ("$", [g, x]) -> go (App g x)
                                ("&", [x, g]) -> go (App g x)
                                _ -> Nothing
                    _ -> Nothing

    bin op a b = do
        (e1, o1) <- go a
        (e2, o2) <- go b
        Just (ABin op e1 e2, o1 ++ o2)

literalToAExpr :: Literal -> Maybe (AExpr, [(String, String)])
literalToAExpr (LitNumber _ n) = Just (AInt n, [])
literalToAExpr (LitFloat r) = Just (AReal r, [])
literalToAExpr (LitDouble r) = Just (AReal r, [])
literalToAExpr (LitString bs) = Just (AStr (BS.unpack bs), [])
literalToAExpr _ = Nothing

-- * Discharging proof obligations with Z3

checkStateAgainstSchema ::
    String ->
    SchemaSpec ->
    SymState ->
    CoreM [VerifyFailure]
checkStateAgainstSchema fnName targetSpec st = do
    -- 1. Check all division-by-zero obligations accumulated along the pipeline
    divFailures <- forM (stDivObligs st) $ \(desc, obSmt) -> do
        let q =
                SmtQuery
                    { sqVars = stVars st
                    , sqColMap = stColMap st
                    , sqAssertions = stAsserts st
                    , sqObligation = obSmt
                    }
        res <- liftIO (checkObligation q)
        pure $ case res of
            Proven -> Nothing
            Counterexample model ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = "<division>"
                        , vfRequired = desc
                        , vfDerived = Nothing
                        , vfModel = relevantModel st model
                        , vfNote = Just "Denominator could be 0 on a valid input row."
                        }
            SolverUnknown msg ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = "<division>"
                        , vfRequired = desc
                        , vfDerived = Nothing
                        , vfModel = []
                        , vfNote = Just ("Z3 returned unknown: " ++ msg)
                        }
            SolverError msg ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = "<division>"
                        , vfRequired = desc
                        , vfDerived = Nothing
                        , vfModel = []
                        , vfNote = Just ("Z3 error: " ++ msg)
                        }

    -- 2. Check every declared invariant of targetSpec
    invFailures <- forM (allSchemaPreds targetSpec) $ \(origin, p) -> do
        let obSmt = renderPredSMT (stColMap st) p
            q =
                SmtQuery
                    { sqVars = stVars st
                    , sqColMap = stColMap st
                    , sqAssertions = stAsserts st
                    , sqObligation = obSmt
                    }
        res <- liftIO (checkObligation q)
        pure $ case res of
            Proven -> Nothing
            Counterexample model ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = origin
                        , vfRequired = prettyPred p
                        , vfDerived = M.lookup origin (stDerived st)
                        , vfModel = relevantModel st model
                        , vfNote = Nothing
                        }
            SolverUnknown msg ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = origin
                        , vfRequired = prettyPred p
                        , vfDerived = M.lookup origin (stDerived st)
                        , vfModel = []
                        , vfNote = Just ("Z3 returned unknown: " ++ msg)
                        }
            SolverError msg ->
                Just
                    VerifyFailure
                        { vfFunc = fnName
                        , vfSchema = ssName targetSpec
                        , vfColumn = origin
                        , vfRequired = prettyPred p
                        , vfDerived = M.lookup origin (stDerived st)
                        , vfModel = []
                        , vfNote = Just ("Z3 error: " ++ msg)
                        }

    pure (catMaybes (divFailures ++ invFailures))

-- | Filter Z3 model to declared SSA variables in declaration order.
relevantModel :: SymState -> [(String, String)] -> [(String, String)]
relevantModel st model =
    let m = M.fromList model
     in [(svName v, val) | v <- stVars st, Just val <- [M.lookup (svName v) m]]

-- * Error formatting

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
