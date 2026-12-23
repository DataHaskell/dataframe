-- | Thin SMT-LIB2 backend powered by Z3.
module DataFrame.Verify.SMT (
    SmtSort (..),
    SmtVar (..),
    SmtFunDecl (..),
    SmtResult (..),
    SmtQuery (..),
    isFloatSort,
    checkObligation,
    checkObligationWithFuns,
    checkSat,
    checkSatWithFuns,
    unifyArith,
    toRealTerm,
    toFloatTerm,
    renderIntLit,
    renderRational,
    renderFloatLit,
    escapeStr,
    parseModel,
    formatModelVal,
) where

import Data.Char (isSpace)
import Data.List (dropWhileEnd, isPrefixOf, nub)
import Data.Ratio (denominator, numerator)
import System.Exit (ExitCode (..))
import System.Process (readProcessWithExitCode)

data SmtSort
    = -- | @Nothing@ for 'Integer', @Just (lo, hi)@ for fixed-width ints.
      SInt (Maybe (Integer, Integer))
    | -- | Mathematical real approximation for 'Double'/'Float' (default, fast).
      SReal
    | -- | IEEE-754 binary32 (@FloatingPoint 8 24@) for 'Float' (@fp-exact@).
      SFloat32
    | -- | IEEE-754 binary64 (@FloatingPoint 11 53@) for 'Double' (@fp-exact@).
      SFloat64
    | SString
    | SBool
    | -- | Uninterpreted SMT sort for arbitrary Haskell column types.
      SOpaque String
    deriving (Eq, Ord, Show)

isFloatSort :: SmtSort -> Bool
isFloatSort SFloat32 = True
isFloatSort SFloat64 = True
isFloatSort _ = False

data SmtVar = SmtVar
    { svName :: String
    , svSort :: SmtSort
    }
    deriving (Eq, Show)

data SmtFunDecl = SmtFunDecl
    { sfName :: String
    , sfArgSorts :: [SmtSort]
    , sfRetSort :: SmtSort
    }
    deriving (Eq, Ord, Show)

data SmtQuery = SmtQuery
    { sqVars :: [SmtVar]
    , sqAssertions :: [String]
    , sqObligation :: String
    }
    deriving (Eq, Show)

data SmtResult
    = Proven
    | Counterexample [(String, String)]
    | SolverUnknown String
    | SolverError String
    deriving (Eq, Show)

-- | Prove @sqAssertions ==> sqObligation@ via unsatisfiability of the negation.
checkObligation :: SmtQuery -> IO SmtResult
checkObligation = checkObligationWithFuns []

-- | Like 'checkObligation', declaring uninterpreted SMT functions for LH UDFs.
checkObligationWithFuns :: [SmtFunDecl] -> SmtQuery -> IO SmtResult
checkObligationWithFuns funs q = do
    let uniqFuns = nub funs
        funSorts = concatMap (\f -> sfRetSort f : sfArgSorts f) uniqFuns
        opaqueSorts =
            nub
                ( [s | SmtVar _ (SOpaque s) <- sqVars q]
                    ++ [s | SOpaque s <- funSorts]
                )
        script =
            unlines $
                [ "(set-logic ALL)"
                , "(set-option :produce-models true)"
                ]
                    ++ ["(declare-sort " ++ s ++ " 0)" | s <- opaqueSorts]
                    ++ [ "(declare-fun "
                            ++ sfName f
                            ++ " ("
                            ++ unwords (map renderSort (sfArgSorts f))
                            ++ ") "
                            ++ renderSort (sfRetSort f)
                            ++ ")"
                       | f <- uniqFuns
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

-- | Check if assertions are unsatisfiable (for dead-filter warnings).
checkSat :: [SmtVar] -> [String] -> IO SmtResult
checkSat = checkSatWithFuns []

-- | Like 'checkSat', declaring uninterpreted SMT functions.
checkSatWithFuns :: [SmtFunDecl] -> [SmtVar] -> [String] -> IO SmtResult
checkSatWithFuns funs vars asserts = do
    let uniqFuns = nub funs
        funSorts = concatMap (\f -> sfRetSort f : sfArgSorts f) uniqFuns
        opaqueSorts =
            nub
                ( [s | SmtVar _ (SOpaque s) <- vars]
                    ++ [s | SOpaque s <- funSorts]
                )
        script =
            unlines $
                ["(set-logic ALL)"]
                    ++ ["(declare-sort " ++ s ++ " 0)" | s <- opaqueSorts]
                    ++ [ "(declare-fun "
                            ++ sfName f
                            ++ " ("
                            ++ unwords (map renderSort (sfArgSorts f))
                            ++ ") "
                            ++ renderSort (sfRetSort f)
                            ++ ")"
                       | f <- uniqFuns
                       ]
                    ++ [ "(declare-const " ++ svName v ++ " " ++ renderSort (svSort v) ++ ")"
                       | v <- vars
                       ]
                    ++ ["(assert " ++ a ++ ")" | a <- asserts]
                    ++ ["(check-sat)"]
    (ec, out, err) <- readProcessWithExitCode "z3" ["-in", "-T:5"] script
    case ec of
        ExitFailure _ | null out -> pure (SolverError err)
        _ -> case filter (not . null) (map trim (lines out)) of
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
renderSort (SInt _) = "Int"
renderSort SReal = "Real"
renderSort SFloat32 = "(_ FloatingPoint 8 24)"
renderSort SFloat64 = "(_ FloatingPoint 11 53)"
renderSort SString = "String"
renderSort SBool = "Bool"
renderSort (SOpaque s) = s

fpTag :: SmtSort -> String
fpTag SFloat32 = "(_ to_fp 8 24)"
fpTag _ = "(_ to_fp 11 53)"

renderIntLit :: Integer -> String
renderIntLit n
    | n < 0 = "(- " ++ show (abs n) ++ ")"
    | otherwise = show n

unifyArith ::
    (SmtSort, String) -> (SmtSort, String) -> (SmtSort, String, String)
unifyArith (SFloat64, a) (sb, b) | sb /= SFloat64 = (SFloat64, a, toFloatTerm SFloat64 sb b)
unifyArith (sa, a) (SFloat64, b) | sa /= SFloat64 = (SFloat64, toFloatTerm SFloat64 sa a, b)
unifyArith (SFloat32, a) (sb, b) | sb /= SFloat32 = (SFloat32, a, toFloatTerm SFloat32 sb b)
unifyArith (sa, a) (SFloat32, b) | sa /= SFloat32 = (SFloat32, toFloatTerm SFloat32 sa a, b)
unifyArith (SReal, a) (SInt _, b) = (SReal, a, "(to_real " ++ b ++ ")")
unifyArith (SInt _, a) (SReal, b) = (SReal, "(to_real " ++ a ++ ")", b)
unifyArith (SInt b1, a) (SInt b2, b) =
    let bounds = case (b1, b2) of
            (Just x, _) -> Just x
            (_, Just y) -> Just y
            _ -> Nothing
     in (SInt bounds, a, b)
unifyArith (s, a) (_, b) = (s, a, b)

toRealTerm :: SmtSort -> String -> String
toRealTerm (SInt _) t = "(to_real " ++ t ++ ")"
toRealTerm SFloat32 t = "(fp.to_real " ++ t ++ ")"
toRealTerm SFloat64 t = "(fp.to_real " ++ t ++ ")"
toRealTerm _ t = t

toFloatTerm :: SmtSort -> SmtSort -> String -> String
toFloatTerm target src t
    | target == src = t
    | otherwise = case src of
        SInt _ -> "(" ++ fpTag target ++ " RNE (to_real " ++ t ++ "))"
        SReal -> "(" ++ fpTag target ++ " RNE " ++ t ++ ")"
        SFloat32 -> "(" ++ fpTag target ++ " RNE " ++ t ++ ")"
        SFloat64 -> "(" ++ fpTag target ++ " RNE " ++ t ++ ")"
        _ -> t

renderFloatLit :: SmtSort -> Rational -> String
renderFloatLit target r = "(" ++ fpTag target ++ " RNE " ++ renderRational r ++ ")"

renderRational :: Rational -> String
renderRational r
    | r < 0 = "(- " ++ renderPos (abs r) ++ ")"
    | otherwise = renderPos r
  where
    renderPos q
        | denominator q == 1 = show (numerator q) ++ ".0"
        | otherwise =
            "(/ " ++ show (numerator q) ++ ".0 " ++ show (denominator q) ++ ".0)"

escapeStr :: String -> String
escapeStr = concatMap (\c -> if c == '"' then "\"\"" else [c])

-- Z3 (get-model) parser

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

    collectUntilBalanced d rest | d <= 0 = ([], rest)
    collectUntilBalanced _ [] = ([], [])
    collectUntilBalanced d (x : xs) =
        let (more, rem') = collectUntilBalanced (d + parenDelta x) xs
         in (x : more, rem')

    parenDelta s = length (filter (== '(') s) - length (filter (== ')') s)

    extractValue hdr body =
        let combined = unwords (map trim body)
         in if null combined
                then case reverse (words (dropWhileEnd (== ')') (trim hdr))) of
                    (v : _) -> v
                    [] -> "?"
                else case reverse combined of
                    (')' : revBody) -> trim (reverse revBody)
                    _ -> combined

formatModelVal :: String -> String
formatModelVal s = case parseSmtNum (trim s) of
    Just d -> showDouble d
    Nothing -> trim s

parseSmtNum :: String -> Maybe Double
parseSmtNum s
    | "(- " `isPrefixOf` s && length s > 4 && last s == ')' =
        negate <$> parseSmtNum (trim (init (drop 3 s)))
    | "(/ " `isPrefixOf` s && length s > 4 && last s == ')' =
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
        | isSpace c = go 0 "" (if null cur then acc else reverse cur : acc) cs
    go d cur acc (c : cs) =
        let d' = case c of '(' -> d + 1; ')' -> d - 1; _ -> d
         in go d' (c : cur) acc cs

showDouble :: Double -> String
showDouble d
    | fromIntegral (round d :: Integer) == d && abs d < 1e12 =
        show (round d :: Integer) ++ ".0"
    | otherwise = show d

trim :: String -> String
trim = dropWhileEnd isSpace . dropWhile isSpace
