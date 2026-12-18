-- | Thin SMT-LIB2 backend powered by Z3.
module DataFrame.Verify.SMT (
    SmtSort (..),
    SmtVar (..),
    SmtResult (..),
    SmtQuery (..),
    checkObligation,
    unifyArith,
    toRealTerm,
    renderRational,
    escapeStr,
) where

import Data.Char (isSpace)
import Data.List (dropWhileEnd, isPrefixOf, nub)
import Data.Ratio (denominator, numerator)
import System.Exit (ExitCode (..))
import System.Process (readProcessWithExitCode)

data SmtSort
    = SInt
    | SReal
    | SString
    | SBool
    | -- | Uninterpreted SMT sort for arbitrary Haskell column types.
      SOpaque String
    deriving (Eq, Ord, Show)

data SmtVar = SmtVar
    { svName :: String
    , svSort :: SmtSort
    }
    deriving (Eq, Show)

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
checkObligation q = do
    let opaqueSorts = nub [s | SmtVar _ (SOpaque s) <- sqVars q]
        script =
            unlines $
                [ "(set-logic ALL)"
                , "(set-option :produce-models true)"
                ]
                    ++ ["(declare-sort " ++ s ++ " 0)" | s <- opaqueSorts]
                    ++ [ "(declare-const " ++ svName v ++ " " ++ renderSort (svSort v) ++ ")"
                       | v <- sqVars q
                       ]
                    ++ ["(assert " ++ a ++ ")" | a <- sqAssertions q]
                    ++ [ "(assert (not " ++ sqObligation q ++ "))"
                       , "(check-sat)"
                       , "(get-model)"
                       ]
    runZ3 script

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
renderSort (SOpaque s) = s

unifyArith ::
    (SmtSort, String) -> (SmtSort, String) -> (SmtSort, String, String)
unifyArith (SReal, a) (SInt, b) = (SReal, a, "(to_real " ++ b ++ ")")
unifyArith (SInt, a) (SReal, b) = (SReal, "(to_real " ++ a ++ ")", b)
unifyArith (s, a) (_, b) = (s, a, b)

toRealTerm :: SmtSort -> String -> String
toRealTerm SInt t = "(to_real " ++ t ++ ")"
toRealTerm _ t = t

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
