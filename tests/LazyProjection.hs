{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | A lazy scan reads only the columns its schema names.
module LazyProjection (tests) where

import qualified Data.Text as T
import qualified Data.Text.IO as TIO

import Control.Exception (SomeException, evaluate, try)
import Data.List (isInfixOf)
import qualified DataFrame as D
import qualified DataFrame.IO.CSV as Csv
import DataFrame.Internal.DataFrame (forceDataFrame)
import qualified DataFrame.Lazy as L
import System.Directory (removeFile)
import System.IO.Temp (emptySystemTempFile)
import Test.HUnit

-- | Four columns; every schema below names at most two of them.
withCsv :: Char -> (FilePath -> IO a) -> IO a
withCsv sep k = do
    csvPath <- emptySystemTempFile "lazy_projection_.csv"
    TIO.writeFile csvPath (T.unlines (map (T.intercalate (T.singleton sep)) rows))
    r <- k csvPath
    removeFile csvPath
    pure r
  where
    rows =
        [ ["id", "name", "surname", "dob"]
        , ["1", "Ada", "Lovelace", "1815"]
        , ["2", "Alan", "Turing", "1912"]
        ]

-- | The scan keeps only the projected columns, in requested order.
scanProjects :: Test
scanProjects = TestLabel "scan_projects" $ TestCase $ withCsv ',' $ \csvPath -> do
    df <- L.run (L.select ["id", "dob"] (L.scanCsv (T.pack csvPath)))
    assertEqual "dims" (2, 2) (D.dimensions df)
    assertEqual "columns" ["id", "dob"] (D.columnNames df)

-- | Explicit reader hook agrees with default scanCsv.
scanWithExplicitReader :: Test
scanWithExplicitReader = TestLabel "scan_with_explicit_reader" $ TestCase $ withCsv ',' $ \csvPath -> do
    def <- L.run (L.select ["id", "dob"] (L.scanCsv (T.pack csvPath)))
    explicit <-
        L.run
            (L.select ["id", "dob"] (L.scanCsvWith Csv.readCsvWithOpts (T.pack csvPath)))
    assertEqual "same frame" def explicit

-- | scanSeparated must honour its separator, not always split on commas.
scanHonoursSeparator :: Test
scanHonoursSeparator =
    TestLabel "scan_honours_separator" $ TestCase $ withCsv ';' $ \csvPath -> do
        -- With the separator ignored, the projected columns are not found.
        df <- L.run (L.select ["id", "dob"] (L.scanSeparated ';' (T.pack csvPath)))
        assertEqual "dims" (2, 2) (D.dimensions df)
        assertEqual "columns" ["id", "dob"] (D.columnNames df)

-- | Selecting a column the file lacks is an error, not a short frame.
scanMissingColumn :: Test
scanMissingColumn = TestLabel "scan_missing_column" $ TestCase $ withCsv ',' $ \csvPath -> do
    r <-
        try
            ( L.run (L.select ["nope"] (L.scanCsv (T.pack csvPath)))
                >>= evaluate . forceDataFrame
            )
    case r of
        Left (e :: SomeException) ->
            assertBool
                ("expected Column not found, got " <> show e)
                ("Column not found" `isInfixOf` show e)
        Right _ -> assertFailure "expected a missing-column error"

-- | Invalid option values are rejected at construction time.
invalidOptionCase ::
    String -> Either Csv.InvalidReadOptions a -> String -> Test
invalidOptionCase label res needle = TestLabel label $
    TestCase $
        case res of
            Left e ->
                assertBool
                    (label <> ": should mention " <> show needle <> ", got " <> show e)
                    (needle `isInfixOf` show e)
            Right _ -> assertFailure (label <> ": construction should have failed")

invalidOptions :: [Test]
invalidOptions =
    [ invalidOptionCase
        "reject_empty_selection"
        (Csv.mkColumnSelection [])
        "empty selection"
    , invalidOptionCase
        "reject_duplicate_selection"
        (Csv.mkColumnSelection ["a", "b", "a"])
        "more than once"
    , invalidOptionCase
        "reject_quote_separator"
        (Csv.mkSeparator '"')
        "cannot delimit fields"
    , invalidOptionCase
        "reject_lf_separator"
        (Csv.mkSeparator '\n')
        "cannot delimit fields"
    , invalidOptionCase
        "reject_cr_separator"
        (Csv.mkSeparator '\r')
        "cannot delimit fields"
    ]

tests :: [Test]
tests =
    [ scanProjects
    , scanWithExplicitReader
    , scanHonoursSeparator
    , scanMissingColumn
    ]
        <> invalidOptions
