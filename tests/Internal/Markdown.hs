{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Table rendering, Markdown escaping, and display formatting tests.
module Internal.Markdown (tests) where

import qualified Data.Text as T

import DataFrame.Display.Format (
    FloatFormat (..),
    IntFormat (..),
    formatDouble,
    formatInteger,
 )
import DataFrame.Display.Terminal.PrettyPrint (
    escapeMarkdownCell,
    escapePlainCell,
 )
import DataFrame.Internal.Column (ensureOptional, fromList)
import qualified DataFrame.Internal.DataFrame as D
import Test.HUnit

-- Count a rendered row's delimiter pipes; an escaped "\|" is not one.
unescapedPipes :: T.Text -> Int
unescapedPipes = go . T.unpack
  where
    go ('\\' : '|' : rest) = go rest
    go ('|' : rest) = 1 + go rest
    go (_ : rest) = go rest
    go [] = 0

tests :: [Test]
tests =
    [ TestLabel "escapeMarkdownCell escapes a bare pipe" $
        TestCase (escapeMarkdownCell "f<|>g" @?= "f<\\|>g")
    , TestLabel "escapeMarkdownCell turns a newline into <br>" $
        TestCase (escapeMarkdownCell "a\nb" @?= "a<br>b")
    , TestLabel "toMarkdown keeps an operator name in one cell" $
        TestCase $ do
            let df =
                    D.fromColumns
                        [ ("name", fromList ["plain" :: T.Text, "f<|>g"])
                        , ("mb", fromList [1.0 :: Double, 2.0])
                        ]
                md = D.toMarkdown df
                tableRows = filter (T.isPrefixOf "|") (T.lines md)
                delims = map unescapedPipes tableRows
            assertBool "pipe in a value left unescaped" ("f<\\|>g" `T.isInfixOf` md)
            assertBool
                ("rows misaligned, delimiter counts: " ++ show delims)
                (case delims of [] -> False; (d : ds) -> all (== d) ds)
    , TestLabel "nullable boxed Text renders without quotes" $
        TestCase $ do
            let df =
                    D.fromColumns
                        [("name", ensureOptional (fromList ["Ada" :: T.Text]))]
                md = D.toMarkdown df
            assertBool
                "nullable Text value is missing"
                ("Ada" `T.isInfixOf` md)
            assertBool "nullable Text contains quotes" (not ("\"Ada\"" `T.isInfixOf` md))
    , TestLabel "nested DataFrame renders as compact dimensions in show" $
        TestCase $ do
            let inner =
                    D.fromColumns
                        [ ("a", fromList [1 :: Int .. 10])
                        , ("b", fromList [11 :: Int .. 20])
                        ]
                outer =
                    D.fromColumns
                        [ ("id", fromList [1 :: Int, 2])
                        , ("nesting", fromList [inner, inner])
                        ]
                rendered = T.pack (show outer)
                ls = T.lines rendered
            -- 5 header/border lines + 2 data rows = 7 lines (no inner newlines)
            length ls @?= 7
            assertBool
                ("expected compact summary in: " ++ T.unpack rendered)
                ("DataFrame (10 x 2)" `T.isInfixOf` rendered)
    , TestLabel "nullable nested DataFrame renders summary and null" $
        TestCase $ do
            let inner =
                    D.fromColumns
                        [ ("a", fromList [1 :: Int, 2, 3])
                        ]
                outer =
                    D.fromColumns
                        [ ("id", fromList [1 :: Int, 2])
                        , ("nesting", fromList [Just inner, Nothing])
                        ]
                rendered = T.pack (show outer)
            length (T.lines rendered) @?= 7
            assertBool
                ("expected compact summary in: " ++ T.unpack rendered)
                ("DataFrame (3 x 1)" `T.isInfixOf` rendered)
            assertBool
                ("expected null in: " ++ T.unpack rendered)
                ("null" `T.isInfixOf` rendered)
    , TestLabel "nested DataFrame renders cleanly in toMarkdown and toCsv" $
        TestCase $ do
            let inner = D.fromColumns [("a", fromList [1 :: Int, 2])]
                outer = D.fromColumns [("nesting", fromList [inner])]
                md = D.toMarkdown outer
                csv = D.toCsv outer
            assertBool "markdown contains summary" ("DataFrame (2 x 1)" `T.isInfixOf` md)
            assertBool "csv contains summary" ("DataFrame (2 x 1)" `T.isInfixOf` csv)
            length (T.lines csv) @?= 2
    , TestLabel "escapePlainCell keeps multiline text on one line" $
        TestCase $ do
            escapePlainCell "a\nb\r\nc\rd" @?= "a\\nb\\nc\\rd"
            let df = D.fromColumns [("msg", fromList ["line1\nline2" :: T.Text])]
                rendered = T.pack (show df)
            length (T.lines rendered) @?= 6
            assertBool "newline escaped" ("line1\\nline2" `T.isInfixOf` rendered)
    , TestLabel
        "formatDouble handles fixed, scientific, significant, percent, fractions, thousands"
        $ TestCase
        $ do
            formatDouble (Fixed 2) 3.14159 @?= "3.14"
            formatDouble (Fixed 2) (-0.0) @?= "0.00"
            formatDouble (Scientific 2) 1234.5 @?= "1.23e3"
            formatDouble (Significant 4) 3.14159 @?= "3.142"
            formatDouble (Significant 4) 0.0012346 @?= "0.001235"
            formatDouble (Significant 4) 123456.0 @?= "1.235e5"
            formatDouble (Significant 4) 0.0 @?= "0"
            formatDouble (Percent 1) 0.125 @?= "12.5%"
            formatDouble (Fraction 16) 1.75 @?= "7/4"
            formatDouble (Fraction 16) (-0.5) @?= "-1/2"
            formatDouble (Fraction 16) 2.0 @?= "2"
            formatDouble (MixedFraction 16) 1.75 @?= "1 3/4"
            formatDouble (MixedFraction 16) (-1.75) @?= "-1 3/4"
            formatDouble (MixedFraction 16) 0.75 @?= "3/4"
            formatDouble (MixedFraction 16) (1 / 3) @?= "1/3"
            formatDouble (WithThousands ',' (Fixed 2)) 1234567.89 @?= "1,234,567.89"
            formatDouble (WithThousands ',' (Fixed 2)) (-1234.5) @?= "-1,234.50"
            formatDouble (Fixed 2) (0 / 0) @?= "NaN"
            formatDouble (Fixed 2) (1 / 0) @?= "Infinity"
            formatDouble (Fixed 2) (-(1 / 0)) @?= "-Infinity"
            formatInteger (IntThousands ',') 1234567 @?= "1,234,567"
            formatInteger (IntThousands '_') (-1000000) @?= "-1_000_000"
    , TestLabel "toTextWith formats floats, ints, thousands, and nullText" $
        TestCase $ do
            let df =
                    D.fromColumns
                        [ ("x", fromList [1234.5 :: Double, 0.25])
                        , ("n", ensureOptional (fromList [1000000 :: Int, 42]))
                        , ("m", fromList [Just (1.75 :: Double), Nothing])
                        ]
                out = D.toTextWith [D.fixed 2, D.thousands ',', D.withNullText "NA"] df
            assertBool
                ("expected 1,234.50 in: " ++ T.unpack out)
                ("1,234.50" `T.isInfixOf` out)
            assertBool
                ("expected 1,000,000 in: " ++ T.unpack out)
                ("1,000,000" `T.isInfixOf` out)
            assertBool ("expected NA in: " ++ T.unpack out) ("NA" `T.isInfixOf` out)
            let fracOut = D.toTextWith [D.mixedFraction 16] df
            assertBool
                ("expected 1 3/4 in: " ++ T.unpack fracOut)
                ("1 3/4" `T.isInfixOf` fracOut)
    , TestLabel
        "toTextWith allCols expands collapsed columns and footer reports truncation"
        $ TestCase
        $ do
            let df =
                    D.fromColumns
                        [ (T.pack ("c" ++ show i), fromList [1 :: Int .. 25])
                        | i <- [1 :: Int .. 15]
                        ]
                defaultOut = D.toTextWith [] df
                expandedColsOut = D.toTextWith [D.allCols] df
                noFooterOut = D.toTextWith [D.noFooter] df
            assertBool
                ("expected row+col footer in: " ++ T.unpack defaultOut)
                ("Showing 20 of 25 rows, 10 of 15 columns" `T.isInfixOf` defaultOut)
            assertBool "c8 collapsed by default" (not ("c8" `T.isInfixOf` defaultOut))
            assertBool "c8 visible with allCols" ("c8" `T.isInfixOf` expandedColsOut)
            assertBool
                "footer only mentions rows after allCols"
                ("Showing 20 rows out of 25" `T.isInfixOf` expandedColsOut)
            assertBool
                "noFooter omits footer"
                (not ("Showing " `T.isInfixOf` noFooterOut))
    , TestLabel "formatCol and formatType precedence and nestedSchema" $
        TestCase $ do
            let inner = D.fromColumns [("a", fromList [1 :: Int]), ("b", fromList [2 :: Int])]
                df =
                    D.fromColumns
                        [ ("price", fromList [12.5 :: Double])
                        , ("rate", fromList [0.125 :: Double])
                        , ("sub", fromList [inner])
                        ]
                out =
                    D.toTextWith
                        [ D.allWidth
                        , D.nestedSchema
                        , D.formatType @Double (\x -> "T:" <> formatDouble (Fixed 1) x)
                        , D.formatCol @Double "price" (\x -> "$" <> formatDouble (Fixed 2) x)
                        , D.formatColFloat "rate" (Percent 1)
                        ]
                        df
            assertBool ("expected $12.50 in: " ++ T.unpack out) ("$12.50" `T.isInfixOf` out)
            assertBool ("expected 12.5% in: " ++ T.unpack out) ("12.5%" `T.isInfixOf` out)
            assertBool
                ("expected nested schema in: " ++ T.unpack out)
                ("DataFrame (1 x 2) [a, b]" `T.isInfixOf` out)
    , TestLabel "toMarkdownWith applies formatting without truncating by default" $
        TestCase $ do
            let df =
                    D.fromColumns
                        [ ("x", fromList [1.2345 :: Double, 2.3456, 3.4567])
                        ]
                md = D.toMarkdownWith [D.fixed 2] df
            assertBool "markdown has 1.23" ("1.23" `T.isInfixOf` md)
            assertBool "markdown has 3.46" ("3.46" `T.isInfixOf` md)
            let md2 = D.toMarkdownWith [D.fixed 2, D.rows 1] df
            assertBool "markdown rows 1 keeps 1.23" ("1.23" `T.isInfixOf` md2)
            assertBool "markdown rows 1 drops 2.35" (not ("2.35" `T.isInfixOf` md2))
    ]
