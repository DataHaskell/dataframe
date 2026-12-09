{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | FlashFill-style string, date, parsing, and active-disambiguation tests.
module Synthesis.Strings (tests) where

import qualified Data.Text as T
import Test.HUnit

import DataFrame.Internal.Column (Columnable)
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (fromColumns)
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Synthesis

import Synthesis.Support

textCase ::
    (Columnable a, Show a, Eq a) =>
    String -> [(T.Text, a)] -> [(T.Text, a)] -> Test
textCase name ex held = TestLabel name . TestCase $ do
    let spec =
            examples
                (Col "out")
                (fromColumns [("s", DI.fromList (map fst ex)), ("out", DI.fromList (map snd ex))])
    solvesOn
        name
        (synthesize defaultSynthesisConfig strings spec)
        (fromColumns [("s", DI.fromList (map fst held))])
        (map snd held)

firstName :: Test
firstName =
    textCase
        "extract first name"
        [("Ada Lovelace", "Ada" :: T.Text), ("Alan Turing", "Alan")]
        [("Grace Hopper", "Grace"), ("Edsger Dijkstra", "Edsger")]

emailDomain :: Test
emailDomain =
    textCase
        "extract domain"
        [("alice@example.com", "example.com" :: T.Text), ("bob@uni.ac.uk", "uni.ac.uk")]
        [("carol@test.org", "test.org"), ("d.e@mail.co", "mail.co")]

dateReformat :: Test
dateReformat =
    textCase
        "reformat dates"
        [("2026-11-15", "11/15/2026" :: T.Text), ("1999-01-02", "01/02/1999")]
        [("2024-02-29", "02/29/2024"), ("2000-12-31", "12/31/2000")]

username :: Test
username =
    textCase
        "construct username"
        [("Jane Smith", "jsmith" :: T.Text), ("Alan Turing", "aturing")]
        [("Grace Hopper", "ghopper"), ("Ada Lovelace", "alovelace")]

normalizeWhitespace :: Test
normalizeWhitespace =
    textCase
        "normalize whitespace"
        [("a   b", "a b" :: T.Text), ("x  y   z", "x y z")]
        [("p    q", "p q"), ("one two", "one two")]

extractDigits :: Test
extractDigits =
    textCase
        "extract digits"
        [("Order #123", "123" :: T.Text), ("Order #98765", "98765")]
        [("Order #4", "4"), ("Order #2026", "2026")]

parseField :: Test
parseField =
    textCase
        "parse structured fields"
        [("age=27", 27 :: Int), ("age=3", 3)]
        [("age=101", 101), ("age=0", 0)]

prefixSuffix :: Test
prefixSuffix =
    textCase
        "add prefix/suffix"
        [("report", "file_report.csv" :: T.Text), ("data", "file_data.csv")]
        [("x", "file_x.csv"), ("summary_2026", "file_summary_2026.csv")]

distinguishingRow :: Test
distinguishingRow = TestLabel "ambiguous name reformat" . TestCase $ do
    -- Two-word names leave "last word" and "second word" indistinguishable.
    let names = ["john smith", "li wei", "MARY ann jones", "anne-marie o'neil"]
        labels = [Just "Smith, J.", Just "Wei, L.", Nothing, Nothing]
        spec =
            partialExamples
                (Col "out" :: Expr (Maybe T.Text))
                ( fromColumns
                    [ ("s", DI.fromList (names :: [T.Text]))
                    , ("out", DI.fromList (labels :: [Maybe T.Text]))
                    ]
                )
    case synthesize defaultSynthesisConfig strings spec of
        Ambiguous cands row -> do
            assertBool "at least two disagreeing candidates" (length cands >= 2)
            assertEqual
                "distinguishing row"
                ["MARY ann jones"]
                (columnAsList (Col "s" :: Expr T.Text) row)
        other ->
            assertFailure ("expected Ambiguous with distinguishing row, got " ++ show other)

byExampleTitle :: Test
byExampleTitle = TestLabel "byExample extracts Titanic titles" . TestCase $ do
    let expr =
            synthesized $
                byExample @T.Text
                    (Col "Name" :: Expr T.Text)
                    [ ("Braund, Mr. Owen Harris", "Mr")
                    , ("Cumings, Mrs. John Bradley (Florence Briggs Thayer)", "Mrs")
                    , ("Heikkinen, Miss. Laina", "Miss")
                    , ("Vander Planke, Mrs. Julius (Emelia Maria Vandemoortele)", "Mrs")
                    ]
        held =
            fromColumns
                [ ( "Name"
                  , DI.fromList
                        [ "Palsson, Master. Gosta Leonard" :: T.Text
                        , "Rothes, the Countess. of (Lucy Noel Martha Dyer-Edwards)"
                        ]
                  )
                ]
    solvesOn "byExample Titanic titles" (Solved (Candidate expr 0 (HoldsOn 4)) []) held ["Master", "the Countess"]

byExampleOnAmbiguous :: Test
byExampleOnAmbiguous = TestLabel "byExampleOn flags ambiguity on unlabelled rows" . TestCase $ do
    let df =
            fromColumns
                [ ( "s"
                  , DI.fromList
                        [ "john smith" :: T.Text
                        , "li wei"
                        , "MARY ann jones"
                        , "anne-marie o'neil"
                        ]
                  )
                ]
    case byExampleOn @T.Text df (Col "s" :: Expr T.Text) [("john smith", "Smith, J."), ("li wei", "Wei, L.")] of
        Ambiguous cands row -> do
            assertBool "at least two disagreeing candidates" (length cands >= 2)
            assertEqual
                "distinguishing row"
                ["MARY ann jones"]
                (columnAsList (Col "s" :: Expr T.Text) row)
        other ->
            assertFailure ("expected Ambiguous with distinguishing row, got " ++ show other)

-- | Simulate an active-disambiguation loop with an oracle: start from seed
-- inputs, label any distinguishing row returned by 'Ambiguous', and assert
-- convergence within @maxRounds@ plus 100% generalization on unseen inputs.
convergesWithOracle ::
    String ->
    Int ->
    T.Text ->
    [T.Text] ->
    (T.Text -> T.Text) ->
    [T.Text] ->
    [T.Text] ->
    Assertion
convergesWithOracle label maxRounds colName pool oracle seeds heldIns =
    go 0 [(x, oracle x) | x <- seeds]
  where
    df = fromColumns [(colName, DI.fromList pool)]
    heldDf = fromColumns [(colName, DI.fromList heldIns)]
    colExpr = Col colName :: Expr T.Text
    go roundIdx pairs
        | roundIdx > maxRounds =
            assertFailure
                ( label
                    ++ ": did not converge within "
                    ++ show maxRounds
                    ++ " disambiguation rounds (pairs="
                    ++ show pairs
                    ++ ")"
                )
        | otherwise =
            case byExampleOn @T.Text df colExpr pairs of
                Solved best rest ->
                    solvesOn label (Solved best rest) heldDf (map oracle heldIns)
                Ambiguous _ row ->
                    case columnAsList colExpr row of
                        (x : _) -> go (roundIdx + 1) (pairs ++ [(x, oracle x)])
                        [] -> assertFailure (label ++ ": Ambiguous returned empty distinguishing row")
                other ->
                    assertFailure (label ++ ": unexpected outcome " ++ show other)

-- | Delimiter-presence extraction vs. constant fallback, even when values
-- legitimately repeat in the column (testing against memorization loops).
oracleDelimiterFallback :: Test
oracleDelimiterFallback =
    TestLabel "oracle convergence: delimiter fallback with repeated values" . TestCase $ do
        let oracle t = case T.breakOn "-" t of
                (pre, rest) | not (T.null rest) -> pre
                _ -> "NONE"
            pool =
                [ "AX-101"
                , "AX-101"
                , "BZ-42"
                , "99412"
                , "99412"
                , "99412"
                , "Q7-8801"
                , "771234"
                , "771234"
                , "12009"
                , "MN-5"
                ]
            held = ["KP-300", "445566", "8812", "RT-9"]
        convergesWithOracle
            "delimiter fallback"
            4
            "code"
            pool
            oracle
            ["AX-101", "BZ-42", "99412"]
            held

-- | All-numeric vs. alphabetic dispatch without any delimiter, exercising
-- character-class predicates (digits / charShape).
oracleCharClassDispatch :: Test
oracleCharClassDispatch =
    TestLabel "oracle convergence: numeric vs alpha without delimiters" . TestCase $ do
        let oracle t
                | T.all (\c -> c >= '0' && c <= '9') t = "NUM"
                | otherwise = t
            pool =
                [ "12345"
                , "12345"
                , "987654"
                , "ALPHA"
                , "BETA"
                , "42"
                , "GAMMA"
                , "7777"
                ]
            held = ["55555", "19", "DELTA", "OMEGA"]
        convergesWithOracle
            "char-class dispatch"
            4
            "token"
            pool
            oracle
            ["12345", "ALPHA", "987654"]
            held

-- | Edge-case hygiene: empty and conflicting examples must return NoProgram.
byExampleEdgeCases :: Test
byExampleEdgeCases = TestLabel "byExample / byExampleOn edge cases" . TestCase $ do
    let df = fromColumns [("s", DI.fromList ["a" :: T.Text, "b", "c"])]
        c = Col "s" :: Expr T.Text
        expectNoProgram msg out = case out of
            NoProgram -> pure ()
            other -> assertFailure (msg ++ ": expected NoProgram, got " ++ show other)
    expectNoProgram "empty byExample" (byExample @T.Text c [])
    expectNoProgram "empty byExampleOn" (byExampleOn @T.Text df c [])
    expectNoProgram
        "conflicting byExample"
        (byExample @T.Text c [("a", "1"), ("a", "2")])
    expectNoProgram
        "conflicting byExampleOn"
        (byExampleOn @T.Text df c [("a", "1"), ("a", "2")])

tests :: [Test]
tests =
    [ firstName
    , emailDomain
    , dateReformat
    , username
    , normalizeWhitespace
    , extractDigits
    , parseField
    , prefixSuffix
    , distinguishingRow
    , byExampleTitle
    , byExampleOnAmbiguous
    , oracleDelimiterFallback
    , oracleCharClassDispatch
    , byExampleEdgeCases
    ]
