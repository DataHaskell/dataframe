{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveDataTypeable #-}
{-# LANGUAGE DeriveLift #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskellQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | @[domain| ... |]@ and @[schema| ... |]@ quasiquoters, runtime validation
module DataFrame.Verify.Schema (
    -- * Quasiquoters
    domain,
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

    -- * Metadata types (used in TH annotations)
    DomainSpec (..),
    SchemaColSpec (..),
    SchemaRuleSpec (..),
    SchemaSpec (..),
    SchemaItem (..),
    ParsedSchema (..),

    -- * Exposed for testing
    parseDomainBlock,
    parseSchemaBlock,
    compilePredToTH,
    compileTableClauseToTH,
) where

import Control.Exception (throw, throwIO)
import Data.Char (isAlpha, isAlphaNum, isDigit, isSpace, toLower)
import Data.Data (Data)
import Data.Kind (Type)
import Data.List (dropWhileEnd, intercalate, nub)
import qualified Data.Map.Strict as M
import Data.Ratio ((%))
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import GHC.TypeLits (Symbol)
import qualified Language.Haskell.TH as TH
import Language.Haskell.TH.Quote (QuasiQuoter (..))
import qualified Language.Haskell.TH.Syntax as THS

import qualified DataFrame.Internal.Column as C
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
            Just col -> case C.toVector @Double @VU.Vector col of
                Right vec -> mkFiniteViol name (badUnboxed vec)
                Left _ -> case C.toVector @(Maybe Double) @V.Vector col of
                    Right vec -> mkFiniteViol name (badMaybe vec)
                    Left _ -> case C.toVector @Float @VU.Vector col of
                        Right vec -> mkFiniteViol name (badUnboxed vec)
                        Left _ -> case C.toVector @(Maybe Float) @V.Vector col of
                            Right vec -> mkFiniteViol name (badMaybe vec)
                            Left _ -> []
            Nothing -> []
        badUnboxed :: (RealFloat a, VU.Unbox a) => VU.Vector a -> [Int]
        badUnboxed vec =
            [ i
            | i <- [0 .. VU.length vec - 1]
            , let x = vec VU.! i
            , isNaN x || isInfinite x
            ]
        badMaybe :: (RealFloat a) => V.Vector (Maybe a) -> [Int]
        badMaybe vec =
            [ i
            | i <- [0 .. V.length vec - 1]
            , Just x <- [vec V.! i]
            , isNaN x || isInfinite x
            ]
        mkFiniteViol name bad =
            [ Violation
                { violOrigin = name
                , violRule = name <> " is finite (not NaN/Inf)"
                , violCount = length bad
                , violRows = take 5 bad
                }
            | not (null bad)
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

-- * Compile-time metadata for [domain| ... |] & [schema| ... |] composition

data DomainSpec = DomainSpec
    { dsName :: String
    , dsBinder :: String
    , dsBaseType :: String
    , dsPred :: String
    }
    deriving (Eq, Show, Data, THS.Lift)

data SchemaColSpec = SchemaColSpec
    { scName :: String
    , scType :: String
    , scOrigin :: String
    }
    deriving (Eq, Show, Data, THS.Lift)

data SchemaRuleSpec = SchemaRuleSpec
    { srOriginCol :: String
    , srProvenance :: [String]
    , srPred :: String
    , srRefCols :: [String]
    }
    deriving (Eq, Show, Data, THS.Lift)

data SchemaSpec = SchemaSpec
    { ssName :: String
    , ssCols :: [SchemaColSpec]
    , ssRules :: [SchemaRuleSpec]
    }
    deriving (Eq, Show, Data, THS.Lift)

newtype DomainRegistry = DomainRegistry (M.Map String DomainSpec)
    deriving (Show)

newtype SchemaRegistry = SchemaRegistry (M.Map String SchemaSpec)
    deriving (Show)

registerDomainSpec :: DomainSpec -> TH.Q ()
registerDomainSpec ds = do
    mReg <- THS.getQ
    let reg = case mReg of
            Just (DomainRegistry m) -> m
            Nothing -> M.empty
    THS.putQ (DomainRegistry (M.insert (dsName ds) ds reg))

lookupDomainSpec :: String -> TH.Q (Maybe DomainSpec)
lookupDomainSpec dName = do
    mReg <- THS.getQ
    let local = case mReg of
            Just (DomainRegistry m) -> M.lookup dName m
            Nothing -> Nothing
    case local of
        Just ds -> pure (Just ds)
        Nothing -> do
            mNm <- TH.lookupTypeName dName
            case mNm of
                Nothing -> pure Nothing
                Just nm -> do
                    anns <- THS.reifyAnnotations (THS.AnnLookupName nm) :: TH.Q [DomainSpec]
                    pure $ case anns of
                        (ds : _) -> Just ds
                        [] -> Nothing

registerSchemaSpec :: SchemaSpec -> TH.Q ()
registerSchemaSpec ss = do
    mReg <- THS.getQ
    let reg = case mReg of
            Just (SchemaRegistry m) -> m
            Nothing -> M.empty
    THS.putQ (SchemaRegistry (M.insert (ssName ss) ss reg))

lookupSchemaSpec :: String -> TH.Q (Maybe SchemaSpec)
lookupSchemaSpec sName = do
    mReg <- THS.getQ
    let local = case mReg of
            Just (SchemaRegistry m) -> M.lookup sName m
            Nothing -> Nothing
    case local of
        Just ss -> pure (Just ss)
        Nothing -> do
            mNm <- TH.lookupTypeName sName
            case mNm of
                Nothing -> pure Nothing
                Just nm -> do
                    anns <- THS.reifyAnnotations (THS.AnnLookupName nm) :: TH.Q [SchemaSpec]
                    pure $ case anns of
                        (ss : _) -> Just ss
                        [] -> Nothing

knownLocalSchemaNames :: TH.Q [String]
knownLocalSchemaNames = do
    mReg <- THS.getQ
    pure $ case mReg of
        Just (SchemaRegistry m) -> M.keys m
        Nothing -> []

-- * [domain| ... |] QuasiQuoter

domain :: QuasiQuoter
domain =
    QuasiQuoter
        { quoteExp = const (fail "[domain| ... |] is a declaration quasiquoter")
        , quotePat = const (fail "[domain| ... |] is a declaration quasiquoter")
        , quoteType = const (fail "[domain| ... |] is a declaration quasiquoter")
        , quoteDec = quoteDomainDec
        }

parseDomainBlock :: String -> Either String [DomainSpec]
parseDomainBlock input = do
    let ls = filter (not . null) (map stripComment (lines input))
    if null ls
        then Left "empty [domain| ... |] block"
        else mapM parseDomainLine ls
  where
    stripComment = trim . takeWhileNotComment
    takeWhileNotComment [] = []
    takeWhileNotComment ('-' : '-' : _) = []
    takeWhileNotComment (c : cs) = c : takeWhileNotComment cs

    parseDomainLine l = case break (== '=') l of
        (lhs, '=' : rhs) -> case words (trim lhs) of
            [dName, binder] ->
                if binder `elem` reservedPredIdents
                    then
                        Left
                            ( "[DF-VERIFY-E014] Reserved keyword '"
                                ++ binder
                                ++ "' cannot be used as domain binder in '"
                                ++ l
                                ++ "'.\n  Repair: choose a variable name such as `x`, `v`, or `s`."
                            )
                    else
                        let ws = words (trim rhs)
                            (tyWords, rest) = break (== "where") ws
                         in case (tyWords, rest) of
                                ([], _) ->
                                    Left
                                        ( "[DF-VERIFY-E014] Missing base type for domain '"
                                            ++ dName
                                            ++ "'.\n  Repair: write `"
                                            ++ dName
                                            ++ " "
                                            ++ binder
                                            ++ " = Double where "
                                            ++ binder
                                            ++ " > 0.0`."
                                        )
                                (_, "where" : pWords)
                                    | not (null pWords) ->
                                        let pStr = unwords pWords
                                         in case compilePredToTH pStr of
                                                Left err ->
                                                    Left
                                                        ( "[DF-VERIFY-E014] Invalid predicate in domain '"
                                                            ++ dName
                                                            ++ "': "
                                                            ++ err
                                                        )
                                                Right _ ->
                                                    Right (DomainSpec dName binder (unwords tyWords) pStr)
                                _ ->
                                    Left
                                        ( "[DF-VERIFY-E014] Missing `where <predicate>` in domain '"
                                            ++ dName
                                            ++ "'.\n  Repair: write `"
                                            ++ dName
                                            ++ " "
                                            ++ binder
                                            ++ " = "
                                            ++ unwords tyWords
                                            ++ " where "
                                            ++ binder
                                            ++ " ...`."
                                        )
            _ ->
                Left
                    ( "[DF-VERIFY-E014] Expected `<DomainName> <var> = <Type> where <pred>`, got: "
                        ++ l
                        ++ "\n  Repair: bind an explicit variable name, e.g. `Positive x = Double where x > 0.0`."
                    )
        _ ->
            Left
                ( "[DF-VERIFY-E014] Expected `<DomainName> <var> = <Type> where <pred>`, got: "
                    ++ l
                )

quoteDomainDec :: String -> TH.Q [TH.Dec]
quoteDomainDec raw = case parseDomainBlock raw of
    Left err -> fail err
    Right specs -> concat <$> mapM emitDomain specs
  where
    emitDomain ds = do
        registerDomainSpec ds
        let nm = TH.mkName (dsName ds)
        baseTy <- parseTHType (dsBaseType ds)
        annExp <- THS.lift ds
        let synDec = TH.TySynD nm [] baseTy
            annDec = TH.PragmaD (TH.AnnP (TH.TypeAnnotation nm) annExp)
        pure [synDec, annDec]

-- * [schema| ... |] QuasiQuoter

schema :: QuasiQuoter
schema =
    QuasiQuoter
        { quoteExp = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quotePat = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quoteType = const (fail "[schema| ... |] is a declaration quasiquoter")
        , quoteDec = quoteSchemaDec
        }

data SchemaItem
    = SIInclude String [String]
    | SICol String String (Maybe String)
    | SIReplace String String (Maybe String)
    deriving (Eq, Show)

data ParsedSchema = ParsedSchema
    { psName :: String
    , psItems :: [SchemaItem]
    , psWheres :: [String]
    , psTables :: [String]
    }
    deriving (Eq, Show)

quoteSchemaDec :: String -> TH.Q [TH.Dec]
quoteSchemaDec raw = case parseSchemaBlock raw of
    Left err -> fail ("Invalid [schema| ... |] block:\n" ++ err)
    Right ps -> do
        let sName = psName ps
            name = TH.mkName sName
            rulesName = TH.mkName (lowerFirst sName ++ "Rules")
            constraintsName = TH.mkName (lowerFirst sName ++ "Constraints")
        (resolvedCols, resolvedRules) <-
            resolveSchemaItems sName (psItems ps) (psWheres ps)
        let colNames = map scName resolvedCols
        validateRuleColumns sName colNames resolvedRules
        validateTableColumns sName colNames (psTables ps)
        colPairs <- mapM (\c -> (,) (scName c) <$> parseTHType (scType c)) resolvedCols
        let schemaListTy = foldr consCol TH.PromotedNilT colPairs
            typeDec = TH.TySynD name [] schemaListTy
            spec = SchemaSpec sName resolvedCols resolvedRules
        registerSchemaSpec spec
        annExp <- THS.lift spec
        let annDec = TH.PragmaD (TH.AnnP (TH.TypeAnnotation name) annExp)
        ruleExps <- mapM (compileRule sName) resolvedRules
        tableExps <- mapM compileTable (psTables ps)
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
            , annDec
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

    compileRule sName sr =
        let originLabel =
                if null (srProvenance sr)
                    then srOriginCol sr
                    else srOriginCol sr ++ " | " ++ intercalate ", " (srProvenance sr)
         in case compilePredToTH (srPred sr) of
                Left err ->
                    fail
                        ( "[DF-VERIFY-E014] Invalid predicate `"
                            ++ srPred sr
                            ++ "` in schema `"
                            ++ sName
                            ++ "`:\n  "
                            ++ err
                        )
                Right pExp ->
                    pure $
                        TH.TupE
                            [ Just (TH.AppE (TH.VarE 'T.pack) (TH.LitE (TH.StringL originLabel)))
                            , Just pExp
                            ]

    compileTable tStr = case compileTableClauseToTH tStr of
        Left err ->
            fail ("[DF-VERIFY-E014] Invalid table constraint `" ++ tStr ++ "`:\n  " ++ err)
        Right cExp -> pure cExp

    lowerFirst [] = "schema"
    lowerFirst (c : cs) = toLower c : cs

resolveSchemaItems ::
    String ->
    [SchemaItem] ->
    [String] ->
    TH.Q ([SchemaColSpec], [SchemaRuleSpec])
resolveSchemaItems sName items whereStrs = do
    (cols, rules) <- go [] [] items
    if null cols
        then
            fail
                ( "[DF-VERIFY-E014] Schema `"
                    ++ sName
                    ++ "` must declare or include at least one column."
                )
        else do
            let whereRules =
                    [ SchemaRuleSpec
                        { srOriginCol = "where"
                        , srProvenance = []
                        , srPred = wStr
                        , srRefCols = extractRefCols wStr
                        }
                    | wStr <- whereStrs
                    ]
            pure (cols, rules ++ whereRules)
  where
    go cols rules [] = pure (cols, rules)
    go cols rules (item : rest) = case item of
        SIInclude baseName withoutCols -> do
            mSpec <- lookupSchemaSpec baseName
            spec <- case mSpec of
                Just sp -> pure sp
                Nothing -> do
                    avail <- knownLocalSchemaNames
                    let sug =
                            maybe
                                ""
                                (\x -> "\n  Did you mean: `" ++ x ++ "`?")
                                (closestMatch baseName avail)
                    fail
                        ( "[DF-VERIFY-E014] Unknown schema `"
                            ++ baseName
                            ++ "` in `include "
                            ++ baseName
                            ++ "` inside schema `"
                            ++ sName
                            ++ "`."
                            ++ sug
                            ++ "\n  Repair: define `[schema| "
                            ++ baseName
                            ++ " where ... |]` above `"
                            ++ sName
                            ++ "` or import it."
                        )
            let baseColNames = map scName (ssCols spec)
            mapM_
                ( \wc ->
                    if wc `elem` baseColNames
                        then pure ()
                        else
                            let sug =
                                    maybe
                                        ""
                                        (\x -> "\n  Did you mean: `" ++ x ++ "`?")
                                        (closestMatch wc baseColNames)
                             in fail
                                    ( "[DF-VERIFY-E010] Unknown column `"
                                        ++ wc
                                        ++ "` in `include "
                                        ++ baseName
                                        ++ " without [...]` inside schema `"
                                        ++ sName
                                        ++ "`.\n  Available in `"
                                        ++ baseName
                                        ++ "`: "
                                        ++ intercalate ", " baseColNames
                                        ++ sug
                                        ++ "\n  Repair: remove `"
                                        ++ wc
                                        ++ "` from `without [...]` or fix the column name."
                                    )
                )
                withoutCols
            let dropSet = S.fromList withoutCols
                keptCols = [c | c <- ssCols spec, not (S.member (scName c) dropSet)]
                keptRules =
                    [ r{srProvenance = appendProv ("included from " ++ baseName) (srProvenance r)}
                    | r <- ssRules spec
                    , not (S.member (srOriginCol r) dropSet)
                    , not (any (`S.member` dropSet) (srRefCols r))
                    ]
            mapM_
                ( \kc -> case filter (\c -> scName c == scName kc) cols of
                    (prev : _) ->
                        fail
                            ( "[DF-VERIFY-E011] Duplicate column `"
                                ++ scName kc
                                ++ "` in schema `"
                                ++ sName
                                ++ "`\n  Included from: `"
                                ++ scOrigin prev
                                ++ "` ("
                                ++ scName prev
                                ++ " : "
                                ++ scType prev
                                ++ ") and `"
                                ++ baseName
                                ++ "` ("
                                ++ scName kc
                                ++ " : "
                                ++ scType kc
                                ++ ")\n  Repair (choose one to pick column position):\n    1. Keep `"
                                ++ scOrigin prev
                                ++ "`'s column slot:   `include "
                                ++ baseName
                                ++ " without ["
                                ++ scName kc
                                ++ "]`\n    2. Keep `"
                                ++ baseName
                                ++ "`'s column slot: `include "
                                ++ scOrigin prev
                                ++ " without ["
                                ++ scName kc
                                ++ "]`"
                            )
                    [] -> pure ()
                )
                keptCols
            go (cols ++ keptCols) (rules ++ keptRules) rest
        SICol cName tyStr mPred -> do
            case filter (\c -> scName c == cName) cols of
                (prev : _) ->
                    if scOrigin prev == sName
                        then
                            fail
                                ( "[DF-VERIFY-E011] Duplicate column `"
                                    ++ cName
                                    ++ "` declared twice in schema `"
                                    ++ sName
                                    ++ "`.\n  Repair: remove one of the `"
                                    ++ cName
                                    ++ "` declarations."
                                )
                        else
                            fail
                                ( "[DF-VERIFY-E012] Column `"
                                    ++ cName
                                    ++ "` is already included from `"
                                    ++ scOrigin prev
                                    ++ "` in schema `"
                                    ++ sName
                                    ++ "`.\n  Repair (choose one):\n    1. To narrow `"
                                    ++ cName
                                    ++ "` (keeping existing bounds), move the refinement to the `where` section.\n    2. To overwrite `"
                                    ++ cName
                                    ++ "`'s type or rule in-place, write: `replace "
                                    ++ cName
                                    ++ " : "
                                    ++ tyStr
                                    ++ maybe "" (" where " ++) mPred
                                    ++ "`\n    3. To drop it from `"
                                    ++ scOrigin prev
                                    ++ "` and re-append at the end, write: `include "
                                    ++ scOrigin prev
                                    ++ " without ["
                                    ++ cName
                                    ++ "]`"
                                )
                [] -> do
                    (baseTy, newRules) <- expandColTypeAndRules cName tyStr mPred
                    let newCol = SchemaColSpec cName baseTy sName
                    go (cols ++ [newCol]) (rules ++ newRules) rest
        SIReplace cName tyStr mPred -> do
            let colNames = map scName cols
            if cName `notElem` colNames
                then
                    let sug =
                            maybe
                                ""
                                (\x -> "\n  Did you mean: `" ++ x ++ "`?")
                                (closestMatch cName colNames)
                     in fail
                            ( "[DF-VERIFY-E010] Cannot `replace` unknown column `"
                                ++ cName
                                ++ "` in schema `"
                                ++ sName
                                ++ "`.\n  Available: "
                                ++ intercalate ", " colNames
                                ++ sug
                                ++ "\n  Repair: declare a new column without `replace` (`"
                                ++ cName
                                ++ " : "
                                ++ tyStr
                                ++ "`), or fix the column name."
                            )
                else do
                    (baseTy, newRules) <- expandColTypeAndRules cName tyStr mPred
                    let cols' =
                            [ if scName c == cName then SchemaColSpec cName baseTy sName else c
                            | c <- cols
                            ]
                        rules' = [r | r <- rules, srOriginCol r /= cName] ++ newRules
                    go cols' rules' rest

expandColTypeAndRules ::
    String -> String -> Maybe String -> TH.Q (String, [SchemaRuleSpec])
expandColTypeAndRules cName tyStr mPred = do
    mDom <- case words tyStr of
        [dName] -> lookupDomainSpec dName
        _ -> pure Nothing
    let (baseTy, domRules) = case mDom of
            Just ds ->
                let expandedPred = substIdent (dsBinder ds) cName (dsPred ds)
                 in ( dsBaseType ds
                    ,
                        [ SchemaRuleSpec
                            { srOriginCol = cName
                            , srProvenance = ["via domain " ++ dsName ds]
                            , srPred = expandedPred
                            , srRefCols = extractRefCols expandedPred
                            }
                        ]
                    )
            Nothing -> (tyStr, [])
        inlineRules = case mPred of
            Nothing -> []
            Just pStr ->
                [ SchemaRuleSpec
                    { srOriginCol = cName
                    , srProvenance = []
                    , srPred = pStr
                    , srRefCols = extractRefCols pStr
                    }
                ]
    pure (baseTy, domRules ++ inlineRules)

appendProv :: String -> [String] -> [String]
appendProv p ps = if p `elem` ps then ps else ps ++ [p]

validateRuleColumns :: String -> [String] -> [SchemaRuleSpec] -> TH.Q ()
validateRuleColumns sName colNames = mapM_ checkOne
  where
    colSet = S.fromList colNames
    checkOne sr =
        mapM_
            ( \ref ->
                if S.member ref colSet
                    then pure ()
                    else
                        let sug =
                                maybe "" (\x -> "\n  Did you mean: `" ++ x ++ "`?") (closestMatch ref colNames)
                            fixHint = case closestMatch ref colNames of
                                Just best ->
                                    "Replace `"
                                        ++ ref
                                        ++ "` with `"
                                        ++ best
                                        ++ "` in `[schema| "
                                        ++ sName
                                        ++ " ... |]`."
                                Nothing ->
                                    "Declare column `"
                                        ++ ref
                                        ++ "` in schema `"
                                        ++ sName
                                        ++ "` or remove it from the predicate."
                         in fail
                                ( "[DF-VERIFY-E010] Unknown column `"
                                    ++ ref
                                    ++ "` in schema `"
                                    ++ sName
                                    ++ "`\n  Clause:     "
                                    ++ srPred sr
                                    ++ "\n  Available:  "
                                    ++ intercalate ", " colNames
                                    ++ sug
                                    ++ "\n  Repair:\n    "
                                    ++ fixHint
                                )
            )
            (srRefCols sr)

validateTableColumns :: String -> [String] -> [String] -> TH.Q ()
validateTableColumns sName colNames = mapM_ checkOne
  where
    colSet = S.fromList colNames
    checkOne tStr =
        mapM_
            ( \ref ->
                if S.member ref colSet
                    then pure ()
                    else
                        let sug =
                                maybe "" (\x -> "\n  Did you mean: `" ++ x ++ "`?") (closestMatch ref colNames)
                         in fail
                                ( "[DF-VERIFY-E010] Unknown column `"
                                    ++ ref
                                    ++ "` in `table` clause of schema `"
                                    ++ sName
                                    ++ "`\n  Clause:     "
                                    ++ tStr
                                    ++ "\n  Available:  "
                                    ++ intercalate ", " colNames
                                    ++ sug
                                    ++ "\n  Repair:\n    Use one of the declared columns in `table`."
                                )
            )
            (extractTableRefCols tStr)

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

parseSchemaBlock :: String -> Either String ParsedSchema
parseSchemaBlock input = do
    let ls = filter (not . null) (map stripComment (lines input))
    case ls of
        [] -> Left "empty schema block"
        (hdr : rest) -> do
            name <- case words hdr of
                [n, "where"] -> Right n
                [n] -> Right n
                _ -> Left ("expected '<SchemaName> where', got: " ++ hdr)
            (items, wheres, tables) <- goItems [] rest
            if null items
                then Left "schema must declare or include at least one column"
                else Right (ParsedSchema name items wheres tables)
  where
    stripComment = trim . takeWhileNotComment
    takeWhileNotComment [] = []
    takeWhileNotComment ('-' : '-' : _) = []
    takeWhileNotComment (c : cs) = c : takeWhileNotComment cs

    goItems acc [] = Right (reverse acc, [], [])
    goItems acc (l : ls)
        | l == "where" = goWheres (reverse acc) [] ls
        | l == "table" = Right (reverse acc, [], ls)
        | otherwise = do
            it <- parseSchemaItemLine l
            goItems (it : acc) ls

    goWheres items acc [] = Right (items, reverse acc, [])
    goWheres items acc (l : ls)
        | l == "table" = Right (items, reverse acc, ls)
        | otherwise = goWheres items (l : acc) ls

    parseSchemaItemLine l = case words l of
        ["include", baseName] -> Right (SIInclude baseName [])
        ("include" : baseName : "without" : restWords) -> do
            toks <- tokenize (unwords restWords)
            (dropCols, trailing) <- parseIdentList toks
            if null trailing
                then Right (SIInclude baseName dropCols)
                else
                    Left
                        ("unexpected trailing text in `include " ++ baseName ++ " without [...]`: " ++ l)
        ("include" : _) ->
            Left
                ( "expected `include <Schema>` or `include <Schema> without [col1, ...]`, got: "
                    ++ l
                )
        ("replace" : restWords) -> do
            (cName, tyStr, mPred) <- parseColParts (unwords restWords)
            Right (SIReplace cName tyStr mPred)
        _ -> do
            (cName, tyStr, mPred) <- parseColParts l
            Right (SICol cName tyStr mPred)

    parseColParts l = case break (== ':') l of
        (lhs, ':' : rhs) ->
            let cName = trim lhs
                ws = words (trim rhs)
                (tyWords, rest) = break (== "where") ws
             in case (tyWords, rest) of
                    ([], _) -> Left ("missing type for column '" ++ cName ++ "'")
                    (_, []) -> Right (cName, unwords tyWords, Nothing)
                    (_, "where" : pWords) -> Right (cName, unwords tyWords, Just (unwords pWords))
                    _ -> Left ("unexpected syntax in column line: " ++ l)
        _ ->
            Left ("expected 'col : Type [where pred]' or 'include <Schema>', got: " ++ l)

-- * Identifier substitution, column extraction & Levenshtein suggestions

substIdent :: String -> String -> String -> String
substIdent target replacement = go
  where
    go [] = []
    go ('"' : rest) = '"' : copyStr rest
    go (c : cs)
        | isAlpha c || c == '_' =
            let (ident, rest) = span (\x -> isAlphaNum x || x == '_') (c : cs)
                out = if ident == target then replacement else ident
             in out ++ go rest
        | otherwise = c : go cs

    copyStr [] = []
    copyStr ('\\' : c : rest) = '\\' : c : copyStr rest
    copyStr ('"' : rest) = '"' : go rest
    copyStr (c : rest) = c : copyStr rest

reservedPredIdents :: [String]
reservedPredIdents =
    [ "in"
    , "notIn"
    , "like"
    , "notLike"
    , "between"
    , "not"
    , "True"
    , "False"
    , "length"
    , "abs"
    , "toDouble"
    , "relu"
    , "isNull"
    , "isNotNull"
    , "isJust"
    , "isNothing"
    , "isLower"
    , "isUpper"
    , "isAlphaText"
    , "startsWith"
    , "endsWith"
    , "contains"
    , "fromMaybe"
    , "div"
    , "mod"
    , "allDistinct"
    , "countAll"
    , "count"
    , "countDistinct"
    , "sum"
    , "mean"
    , "median"
    , "minimum"
    , "maximum"
    , "stddev"
    , "variance"
    , "mode"
    , "zScore"
    , "percentile"
    , "mostly"
    , "if"
    , "then"
    , "else"
    ]

reservedTableIdents :: [String]
reservedTableIdents =
    reservedPredIdents
        ++ [ "unique"
           , "uniqueNotNull"
           , "uniqueIgnoreAnyNull"
           , "increasing"
           , "strictlyIncreasing"
           , "decreasing"
           , "strictlyDecreasing"
           , "covers"
           , "noDateGaps"
           , "day"
           , "days"
           , "week"
           , "weeks"
           , "month"
           , "months"
           , "year"
           , "years"
           , "rollingZScore"
           , "whereRows"
           , "perGroup"
           ]

extractRefCols :: String -> [String]
extractRefCols s = case tokenize s of
    Left _ -> []
    Right toks -> nub [ident | TIdent ident <- toks, ident `notElem` reservedPredIdents]

extractTableRefCols :: String -> [String]
extractTableRefCols s = case tokenize s of
    Left _ -> []
    Right toks -> nub [ident | TIdent ident <- toks, ident `notElem` reservedTableIdents]

closestMatch :: String -> [String] -> Maybe String
closestMatch _ [] = Nothing
closestMatch target candidates =
    let scored = [(editDist target c, c) | c <- candidates]
        (bestDist, bestName) = minimum scored
        threshold = max 2 (length target `div` 2)
     in if bestDist <= threshold then Just bestName else Nothing

editDist :: String -> String -> Int
editDist a b = go (length a) (length b)
  where
    la = length a
    lb = length b
    go i j = table M.! (i, j)
    table =
        M.fromList
            [ ((i, j), cell i j)
            | i <- [0 .. la]
            , j <- [0 .. lb]
            ]
    cell 0 j = j
    cell i 0 = i
    cell i j
        | a !! (i - 1) == b !! (j - 1) = table M.! (i - 1, j - 1)
        | otherwise =
            1
                + minimum
                    [ table M.! (i - 1, j)
                    , table M.! (i, j - 1)
                    , table M.! (i - 1, j - 1)
                    ]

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

-- | Format tokens for human/LLM-readable syntax errors (no raw AST dumps).
prettyTok :: Tok -> String
prettyTok (TIdent s) = s
prettyTok (TIntLit n) = show n
prettyTok (TRealLit r) = show (fromRational r :: Double)
prettyTok (TStrLit s) = show s
prettyTok (TOp op) = op
prettyTok TLParen = "("
prettyTok TRParen = ")"
prettyTok TLBrack = "["
prettyTok TRBrack = "]"
prettyTok TComma = ","

prettyToks :: [Tok] -> String
prettyToks [] = "<end of expression>"
prettyToks ts = unwords (map prettyTok ts)

-- | Compile a predicate string directly into a TH @TExpr cols Bool@ expression.
compilePredToTH :: String -> Either String TH.Exp
compilePredToTH s = do
    toks <- tokenize s
    (e, rest) <- pImp toks
    case rest of
        [] -> Right e
        _ -> Left ("unexpected syntax near `" ++ prettyToks (take 5 rest) ++ "`")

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
pAtom toks =
    Left
        ( "expected column name, literal, or '(' near `"
            ++ prettyToks (take 3 toks)
            ++ "`"
        )

packStrE :: String -> TH.Exp
packStrE s = TH.AppE (TH.VarE 'T.pack) (TH.LitE (TH.StringL s))

app2 :: TH.Name -> TH.Exp -> TH.Exp -> TH.Exp
app2 op a = TH.AppE (TH.AppE (TH.VarE op) a)
