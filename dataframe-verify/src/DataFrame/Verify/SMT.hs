-- | SMT-LIB2 backend powered by Z3.
module DataFrame.Verify.SMT (
    SmtSort (..),
    SmtVar (..),
    SmtResult (..),
    SmtQuery (..),
    colTypeToSort,
    checkObligation,
    checkSat,
    renderPredSMT,
    renderAExprSMT,
) where

import Data.Char (isSpace)
import Data.List (dropWhileEnd, isPrefixOf)
import qualified Data.Map.Strict as M
import Data.Ratio (denominator, numerator)
import System.Exit (ExitCode (..))
import System.Process (readProcessWithExitCode)

import DataFrame.Verify.AST

data SmtSort
    = SInt
    | SReal
    | SString
    | SBool
    deriving (Eq, Ord, Show)

colTypeToSort :: ColType -> SmtSort
colTypeToSort TyInt = SInt
colTypeToSort TyInteger = SInt
colTypeToSort TyDouble = SReal
colTypeToSort TyText = SString
colTypeToSort TyBool = SBool

data SmtVar = SmtVar
    { svName :: String
    , svSort :: SmtSort
    }
    deriving (Eq, Show)

data SmtQuery = SmtQuery
    { sqVars :: [SmtVar]
    , sqColMap :: M.Map String (String, SmtSort)
    -- ^ Current column name -> (SSA variable name, sort)
    , sqAssertions :: [String]
    -- ^ Raw SMT-LIB2 boolean terms already rendered
    , sqObligation :: String
    -- ^ Raw SMT-LIB2 boolean term to prove
    }
    deriving (Eq, Show)

data SmtResult
    = Proven
    | Counterexample [(String, String)]
    | SolverUnknown String
    | SolverError String
    deriving (Eq, Show)

-- | Prove @sqAssertions ==> sqObligation@ via unsatisfiability of its negation.
checkObligation :: SmtQuery -> IO SmtResult
checkObligation q = do
    let script =
            unlines $
                [ "(set-logic ALL)"
                , "(set-option :produce-models true)"
                ]
                    ++ [ "(declare-const " ++ svName v ++ " " ++ renderSort (svSort v) ++ ")"
                       | v <- sqVars q
                       ]
                    ++ ["(assert " ++ a ++ ")" | a <- sqAssertions q]
                    ++ [ "(assert (not " ++ sqObligation q ++ "))"
                       , "(check-sat)"
                       , "(get-model)"
                       ]
    runZ3 script

-- | Check whether a set of assertions is satisfiable (e.g. dead filters).
checkSat :: [SmtVar] -> [String] -> IO SmtResult
checkSat vars asserts = do
    let script =
            unlines $
                ["(set-logic ALL)"]
                    ++ [ "(declare-const " ++ svName v ++ " " ++ renderSort (svSort v) ++ ")"
                       | v <- vars
                       ]
                    ++ ["(assert " ++ a ++ ")" | a <- asserts]
                    ++ ["(check-sat)"]
    (ec, out, err) <- readProcessWithExitCode "z3" ["-in", "-T:5"] script
    case ec of
        ExitFailure _ | null out -> pure (SolverError err)
        _ -> case lines out of
            ("unsat" : _) -> pure Proven
            ("sat" : _) -> pure (Counterexample [])
            (l : _) -> pure (SolverUnknown l)
            [] -> pure (SolverError ("empty z3 output: " ++ err))

runZ3 :: String -> IO SmtResult
runZ3 script = do
    (ec, out, err) <- readProcessWithExitCode "z3" ["-in", "-T:5"] script
    let ls = filter (not . null) (map trim (lines out))
    case ls of
        ("unsat" : _) -> pure Proven
        ("sat" : rest) -> pure (Counterexample (parseModel (unlines rest)))
        ("unknown" : _) -> pure (SolverUnknown "z3 returned unknown")
        _ -> case ec of
            ExitFailure _ -> pure (SolverError (if null err then out else err))
            ExitSuccess -> pure (SolverError ("unexpected z3 output: " ++ out))

renderSort :: SmtSort -> String
renderSort SInt = "Int"
renderSort SReal = "Real"
renderSort SString = "String"
renderSort SBool = "Bool"

-- * Rendering AST predicates & expressions into SMT-LIB2

renderPredSMT :: M.Map String (String, SmtSort) -> Pred -> String
renderPredSMT env = go
  where
    go (PBool True) = "true"
    go (PBool False) = "false"
    go (PCol s) = case M.lookup s env of
        Just (v, _) -> v
        Nothing -> s
    go (PNot p) = "(not " ++ go p ++ ")"
    go (PAnd a b) = "(and " ++ go a ++ " " ++ go b ++ ")"
    go (POr a b) = "(or " ++ go a ++ " " ++ go b ++ ")"
    go (PImp a b) = "(=> " ++ go a ++ " " ++ go b ++ ")"
    go (PCmp op a b) =
        let (sa, ta) = renderAExprSMT env a
            (sb, tb) = renderAExprSMT env b
            (ta', tb') = coercePair (sa, ta) (sb, tb)
         in case op of
                CEq -> "(= " ++ ta' ++ " " ++ tb' ++ ")"
                CNe -> "(not (= " ++ ta' ++ " " ++ tb' ++ "))"
                CLt -> "(< " ++ ta' ++ " " ++ tb' ++ ")"
                CLe -> "(<= " ++ ta' ++ " " ++ tb' ++ ")"
                CGt -> "(> " ++ ta' ++ " " ++ tb' ++ ")"
                CGe -> "(>= " ++ ta' ++ " " ++ tb' ++ ")"

renderAExprSMT :: M.Map String (String, SmtSort) -> AExpr -> (SmtSort, String)
renderAExprSMT env = go
  where
    go (ACol s) = case M.lookup s env of
        Just (v, sort) -> (sort, v)
        Nothing -> (SInt, s)
    go (AInt n)
        | n < 0 = (SInt, "(- " ++ show (abs n) ++ ")")
        | otherwise = (SInt, show n)
    go (AReal r) = (SReal, renderRational r)
    go (AStr s) = (SString, "\"" ++ escapeStr s ++ "\"")
    go (ALen e) =
        let (_, t) = go e
         in (SInt, "(str.len " ++ t ++ ")")
    go (AAbs e) =
        let (s, t) = go e
         in case s of
                SReal -> (SReal, "(ite (< " ++ t ++ " 0.0) (- " ++ t ++ ") " ++ t ++ ")")
                _ -> (SInt, "(abs " ++ t ++ ")")
    go (ANeg e) =
        let (s, t) = go e
         in (s, "(- " ++ t ++ ")")
    go (ABin BDiv a b) =
        let (sa, ta) = go a
            (sb, tb) = go b
            ta' = toRealTerm sa ta
            tb' = toRealTerm sb tb
         in (SReal, "(/ " ++ ta' ++ " " ++ tb' ++ ")")
    go (ABin op a b) =
        let (sa, ta) = go a
            (sb, tb) = go b
            (sort, ta', tb') = unifyArith (sa, ta) (sb, tb)
            opStr = case op of
                BAdd -> "+"
                BSub -> "-"
                BMul -> "*"
         in (sort, "(" ++ opStr ++ " " ++ ta' ++ " " ++ tb' ++ ")")
    go (AIte c t e) =
        let cStr = renderPredSMT env c
            (st, tt) = go t
            (se, te) = go e
            (sort, tt', te') = unifyArith (st, tt) (se, te)
         in (sort, "(ite " ++ cStr ++ " " ++ tt' ++ " " ++ te' ++ ")")

unifyArith ::
    (SmtSort, String) -> (SmtSort, String) -> (SmtSort, String, String)
unifyArith (SReal, a) (SInt, b) = (SReal, a, "(to_real " ++ b ++ ")")
unifyArith (SInt, a) (SReal, b) = (SReal, "(to_real " ++ a ++ ")", b)
unifyArith (s, a) (_, b) = (s, a, b)

coercePair :: (SmtSort, String) -> (SmtSort, String) -> (String, String)
coercePair a b = let (_, a', b') = unifyArith a b in (a', b')

toRealTerm :: SmtSort -> String -> String
toRealTerm SInt t = "(to_real " ++ t ++ ")"
toRealTerm _ t = t

renderRational :: Rational -> String
renderRational r
    | r < 0 = "(- " ++ renderPosRational (abs r) ++ ")"
    | otherwise = renderPosRational r
  where
    renderPosRational q
        | denominator q == 1 = show (numerator q) ++ ".0"
        | otherwise =
            "(/ " ++ show (numerator q) ++ ".0 " ++ show (denominator q) ++ ".0)"

escapeStr :: String -> String
escapeStr = concatMap (\c -> if c == '"' then "\"\"" else [c])

-- * Z3 (get-model) parser

parseModel :: String -> [(String, String)]
parseModel raw = go (lines raw)
  where
    go [] = []
    go (l : ls)
        | "(define-fun " `isPrefixOf` trim l =
            let ws = words (trim l)
                varName = case ws of
                    (_ : n : _) -> n
                    _ -> "?"
                (bodyLines, rest) = collectUntilBalanced (parenDelta l) ls
                valRaw = extractValue (trim l) bodyLines
             in (varName, formatModelVal valRaw) : go rest
        | otherwise = go ls

    collectUntilBalanced d rest
        | d <= 0 = ([], rest)
    collectUntilBalanced _ [] = ([], [])
    collectUntilBalanced d (x : xs) =
        let d' = d + parenDelta x
            (more, rem') = collectUntilBalanced d' xs
         in (x : more, rem')

    parenDelta s = length (filter (== '(') s) - length (filter (== ')') s)

    extractValue hdr body =
        let combined = unwords (map trim body)
         in if null combined
                then
                    -- Single-line define-fun: (define-fun x () Int 5)
                    let stripped = dropWhileEnd (== ')') (trim hdr)
                     in case reverse (words stripped) of
                            (v : _) -> v
                            [] -> "?"
                else
                    -- Drop the single closing ')' of the define-fun
                    case reverse combined of
                        (')' : revBody) -> trim (reverse revBody)
                        _ -> combined

-- | Pretty-print Z3 values like @(/ 3.0 2.0)@ or @(- 10.0)@ as @1.5@ / @-10.0@.
formatModelVal :: String -> String
formatModelVal s = case parseSmtNum (trim s) of
    Just d -> showDouble d
    Nothing -> trim s

parseSmtNum :: String -> Maybe Double
parseSmtNum s
    | "(- " `isPrefixOf` s && last s == ')' =
        negate <$> parseSmtNum (trim (init (drop 3 s)))
    | "(/ " `isPrefixOf` s && last s == ')' =
        case splitTopLevel (trim (init (drop 3 s))) of
            [a, b] -> (/) <$> parseSmtNum a <*> parseSmtNum b
            _ -> Nothing
    | otherwise = case reads s :: [(Double, String)] of
        [(d, "")] -> Just d
        _ -> Nothing

splitTopLevel :: String -> [String]
splitTopLevel = go (0 :: Int) "" []
  where
    go _ cur acc [] = reverse (if null cur then acc else reverse cur : acc)
    go 0 cur acc (c : cs)
        | isSpace c =
            go 0 "" (if null cur then acc else reverse cur : acc) cs
    go d cur acc (c : cs) =
        let d' = case c of
                '(' -> d + 1
                ')' -> d - 1
                _ -> d
         in go d' (c : cur) acc cs

showDouble :: Double -> String
showDouble d
    | fromIntegral (round d :: Integer) == d && abs d < 1e12 =
        show (round d :: Integer) ++ ".0"
    | otherwise = show d

trim :: String -> String
trim = dropWhileEnd isSpace . dropWhile isSpace
