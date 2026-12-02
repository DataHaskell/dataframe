{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}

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
    ]
