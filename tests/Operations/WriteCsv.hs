{-# LANGUAGE OverloadedStrings #-}

module Operations.WriteCsv where

import qualified Data.Text as T
import qualified Data.Text.IO.Utf8 as TIO
import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Internal.DataFrame (DataFrame (..), toCsv, toSeparated)
import System.Directory (getTemporaryDirectory)
import Test.HUnit

-- Basic test: Int and Text columns produce correct CSV
toCsvBasic :: Test
toCsvBasic = TestLabel "toCsv_basic" $ TestCase $ do
    let df =
            D.fromColumns
                [ "name" =: (["Alice", "Bob", "Charlie"] :: [T.Text])
                , "age" =: ([30, 25, 35] :: [Int])
                ]
        expected = "name,age\nAlice,30\nBob,25\nCharlie,35\n"
    assertEqual "basic toCsv" expected (toCsv df)

toCsvWithNulls :: Test
toCsvWithNulls = TestLabel "toCsv_withNulls" $ TestCase $ do
    let df =
            D.fromColumns
                [ "name"
                    =: ([Nothing, Just "Alice", Just "Bob", Just "Charlie"] :: [Maybe T.Text])
                , "age" =: ([Just 30, Nothing, Just 25, Just 35] :: [Maybe Int])
                ]
        expected = "name,age\nnull,30\nAlice,null\nBob,25\nCharlie,35\n"
    assertEqual "toCsv with nulls" expected (toCsv df)

-- Empty DataFrame produces empty text
toCsvEmpty :: Test
toCsvEmpty =
    TestLabel "toCsv_empty" $
        TestCase $
            assertEqual "empty toCsv" T.empty (toCsv D.empty)

-- toSeparated with tab produces tab-delimited output
toSeparatedTab :: Test
toSeparatedTab = TestLabel "toSeparated_tab" $ TestCase $ do
    let df =
            D.fromColumns
                [ "x" =: ([1, 2] :: [Int])
                , "y" =: ([3, 4] :: [Int])
                ]
        expected = "x\ty\n1\t3\n2\t4\n"
    assertEqual "tab separated" expected (toSeparated '\t' df)

-- Double values render correctly
toCsvDouble :: Test
toCsvDouble = TestLabel "toCsv_double" $ TestCase $ do
    let df =
            D.fromColumns
                [ "value" =: ([1.5, 2.0, 2.5] :: [Double])
                ]
        expected = "value\n1.5\n2.0\n2.5\n"
    assertEqual "double toCsv" expected (toCsv df)

-- Single column DataFrame
toCsvSingleColumn :: Test
toCsvSingleColumn = TestLabel "toCsv_single_column" $ TestCase $ do
    let df =
            D.fromColumns
                [ "id" =: ([10, 20, 30] :: [Int])
                ]
        expected = "id\n10\n20\n30\n"
    assertEqual "single column toCsv" expected (toCsv df)

-- Round trip: toCsv then readCsv preserves data
toCsvRoundTrip :: Test
toCsvRoundTrip = TestLabel "toCsv_roundTrip" $ TestCase $ do
    let df =
            D.fromColumns
                [ "a" =: ([1, 2, 3] :: [Int])
                , "b" =: (["hello", "world", "test"] :: [T.Text])
                ]
    let csvText = toCsv df
    tmpDir <- getTemporaryDirectory
    let tmpPath = tmpDir <> "/dataframe_test_toCsv_roundtrip.csv"
    TIO.writeFile tmpPath csvText
    df' <- D.readCsv tmpPath
    assertEqual
        "round trip dimensions"
        (dataframeDimensions df)
        (dataframeDimensions df')
    assertEqual "round trip data" df df'

-- Multiline fields are quoted per RFC 4180
toCsvMultiline :: Test
toCsvMultiline = TestLabel "toCsv_multiline" $ TestCase $ do
    let df =
            D.fromColumns
                [ "prompt"
                    =: (["Problem:\nLine 2\nLine 3", "Single line"] :: [T.Text])
                , "code"
                    =: (["solve :: Int -> Int\nsolve x = x + 1", "id"] :: [T.Text])
                ]
        expected =
            "prompt,code\n\"Problem:\nLine 2\nLine 3\",\"solve :: Int -> Int\nsolve x = x + 1\"\nSingle line,id\n"
    assertEqual "multiline toCsv" expected (toCsv df)

-- Fields with commas, quotes, carriage returns, and newlines are properly
toCsvSpecialChars :: Test
toCsvSpecialChars = TestLabel "toCsv_specialChars" $ TestCase $ do
    let df =
            D.fromColumns
                [ "a,b"
                    =: (["hello, world", "say \"hi\"", "line1\r\nline2"] :: [T.Text])
                , "col\"2"
                    =: (["plain", "a,\"b\"\nc", "ok"] :: [T.Text])
                ]
        expected =
            "\"a,b\",\"col\"\"2\"\n\"hello, world\",plain\n\"say \"\"hi\"\"\",\"a,\"\"b\"\"\nc\"\n\"line1\r\nline2\",ok\n"
    assertEqual "special chars toCsv" expected (toCsv df)

-- Custom separator quoting (e.g. tab in TSV)
toSeparatedEscaping :: Test
toSeparatedEscaping = TestLabel "toSeparated_escaping" $ TestCase $ do
    let df =
            D.fromColumns
                [ "x" =: (["a\tb", "a,b"] :: [T.Text])
                , "y" =: (["line1\nline2", "plain"] :: [T.Text])
                ]
        expected = "x\ty\n\"a\tb\"\t\"line1\nline2\"\na,b\tplain\n"
    assertEqual "tab escaping" expected (toSeparated '\t' df)

-- Round trip via writeCsv and readCsv with multiline, quotes, commas, and Maybe
writeCsvMultilineRoundTrip :: Test
writeCsvMultilineRoundTrip = TestLabel "writeCsv_multiline_roundTrip" $ TestCase $ do
    let df =
            D.fromColumns
                [ "code_context"
                    =: ( [ Just "{-# LANGUAGE OverloadedStrings #-}\nimport qualified DataFrame as D"
                         , Nothing
                         ] ::
                            [Maybe T.Text]
                       )
                , "prompt"
                    =: ( [ Just "Problem:\nI have a \"dataframe\", with commas, and\nmultiple lines."
                         , Just "Simple prompt"
                         ] ::
                            [Maybe T.Text]
                       )
                , "reference_code"
                    =: ( [ Just "solve :: DataFrame -> [Int]\nsolve df = [1, 2, 3]"
                         , Just "solve = id"
                         ] ::
                            [Maybe T.Text]
                       )
                ]
    tmpDir <- getTemporaryDirectory
    let tmpPath = tmpDir <> "/dataframe_test_writeCsv_multiline_roundtrip.csv"
    D.writeCsv tmpPath df
    df' <- D.readCsv tmpPath
    assertEqual
        "multiline round trip dimensions"
        (dataframeDimensions df)
        (dataframeDimensions df')
    assertEqual "multiline round trip data" df df'

tests :: [Test]
tests =
    [ toCsvBasic
    , toCsvWithNulls
    , toCsvEmpty
    , toSeparatedTab
    , toCsvDouble
    , toCsvSingleColumn
    , toCsvRoundTrip
    , toCsvMultiline
    , toCsvSpecialChars
    , toSeparatedEscaping
    , writeCsvMultilineRoundTrip
    ]
