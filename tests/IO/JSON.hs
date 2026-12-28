{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

module IO.JSON where

import Data.Bifunctor (first)
import qualified Data.ByteString.Lazy.Char8 as LBSC
import Data.List (isInfixOf)
import qualified Data.Text as T
import qualified Data.Vector as V
import DataFrame.IO.JSON (readJSON, readJSONEither)
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.DataFrame as DI
import qualified DataFrame.JSON as J
import qualified DataFrame.Operations.Core as D
import System.IO.Error (tryIOError)
import System.IO.Temp (withSystemTempDirectory)
import Test.HUnit (
    Test (TestCase, TestLabel),
    assertBool,
    assertEqual,
    assertFailure,
 )

-- | Happy path: array of objects with string and number columns.
jsonHappyPath :: Test
jsonHappyPath =
    TestCase
        ( case readJSONEither
            (LBSC.pack "[{\"name\":\"Alice\",\"age\":30},{\"name\":\"Bob\",\"age\":25}]") of
            Left err -> assertFailure $ "Unexpected Left: " ++ err
            Right df -> do
                assertEqual "Happy path: 2 rows" 2 (D.nRows df)
                assertEqual "Happy path: 2 columns" 2 (D.nColumns df)
        )

-- | Boolean column is preserved correctly.
jsonBoolColumn :: Test
jsonBoolColumn =
    TestCase
        ( case readJSONEither (LBSC.pack "[{\"flag\":true},{\"flag\":false}]") of
            Left err -> assertFailure $ "Unexpected Left: " ++ err
            Right df -> do
                assertEqual "Bool column: 2 rows" 2 (D.nRows df)
                assertEqual "Bool column: 1 column" 1 (D.nColumns df)
        )

-- | A key absent from some objects produces an Optional column.
jsonMissingKeyBecomesOptional :: Test
jsonMissingKeyBecomesOptional =
    TestCase
        ( case readJSONEither (LBSC.pack "[{\"a\":1,\"b\":2},{\"a\":3}]") of
            Left err -> assertFailure $ "Unexpected Left: " ++ err
            Right df -> do
                assertEqual "Missing key: 2 rows" 2 (D.nRows df)
                assertEqual "Missing key: 2 columns" 2 (D.nColumns df)
                -- 'b' is absent from the second row, so it is missing
                assertBool
                    "b column should have missing values"
                    (maybe False DI.hasMissing (DI.getColumn "b" df))
        )

-- | Column values of different types across rows make the column generic.
jsonMixedTypeColumn :: Test
jsonMixedTypeColumn =
    TestCase
        ( case readJSONEither (LBSC.pack "[{\"x\":1},{\"x\":\"hello\"}]") of
            Left err -> assertFailure $ "Unexpected Left: " ++ err
            Right df -> do
                assertEqual "Mixed type: 2 rows" 2 (D.nRows df)
                assertEqual "Mixed type: 1 column" 1 (D.nColumns df)
        )

-- | An empty top-level JSON array is rejected.
jsonEmptyArray :: Test
jsonEmptyArray =
    TestCase
        ( case readJSONEither (LBSC.pack "[]") of
            Left _ -> return ()
            Right _ -> assertFailure "Expected Left for empty array"
        )

-- | A non-array top-level JSON value is rejected.
jsonNonArray :: Test
jsonNonArray =
    TestCase
        ( case readJSONEither (LBSC.pack "{\"name\":\"Alice\"}") of
            Left _ -> return ()
            Right _ -> assertFailure "Expected Left for non-array top-level value"
        )

-- | Array elements that are not objects are rejected.
jsonNonObjectElement :: Test
jsonNonObjectElement =
    TestCase
        ( case readJSONEither (LBSC.pack "[1, 2, 3]") of
            Left _ -> return ()
            Right _ -> assertFailure "Expected Left for non-object array elements"
        )

-- | Completely invalid JSON is rejected.
jsonInvalidJSON :: Test
jsonInvalidJSON =
    TestCase
        ( case readJSONEither (LBSC.pack "not valid json at all") of
            Left _ -> return ()
            Right _ -> assertFailure "Expected Left for invalid JSON"
        )

jsonLines :: Test
jsonLines = TestCase $ withSystemTempDirectory "json" $ \dir -> do
    let path = dir ++ "/rows.jsonl"
    LBSC.writeFile path "{\"a\":1}\r\n\n{\"a\":2,\"b\":true}"
    df <- readJSON path
    assertEqual "JSON Lines dimensions" (2, 2) (D.nRows df, D.nColumns df)

    LBSC.writeFile path " [\n{\"a\":1}\n]"
    array <- readJSON path
    assertEqual "Array with a .jsonl extension" 1 (D.nRows array)

    LBSC.writeFile path "{\"a\":1}\n\n{"
    result <- tryIOError (readJSON path)
    case result of
        Left err -> assertBool (show err) ("line 3" `isInfixOf` show err)
        Right _ -> assertFailure "Accepted malformed JSON Lines"

jsonSparse :: Test
jsonSparse = TestCase $
    case readJSONEither "[{}, {\"x\":null}, {\"x\":2,\"y\":null}, {\"x\":3.5}]" of
        Left err -> assertFailure err
        Right df -> do
            let xs = first show . DI.toVector @(Maybe Double) @V.Vector <$> DI.getColumn "x" df
                ys = first show . DI.toVector @(Maybe J.Value) @V.Vector <$> DI.getColumn "y" df
            assertEqual
                "Absent and null cells stay aligned"
                (Just (Right (V.fromList [Nothing, Nothing, Just 2, Just 3.5])))
                xs
            assertEqual "All-null field survives" (Just (Right (V.replicate 4 Nothing))) ys

jsonNested :: Test
jsonNested = TestCase $ do
    let input = "[{\"a\":{\"b\":[null,{\"c\":true}]},\"a.b\":0},{\"a\":{}},{},{\"a\":false}]"
    case readJSONEither input of
        Left err -> assertFailure err
        Right df -> do
            assertEqual "Literal dotted key is separate" 2 (D.nColumns df)
            case DI.toVector @(Maybe J.Value) @V.Vector <$> DI.getColumn "a" df of
                Just (Right xs) ->
                    assertEqual
                        "Nested and mixed values survive"
                        [Just "{\"b\":[null,{\"c\":true}]}", Just "{}", Nothing, Just "false"]
                        (map (fmap J.encode) (V.toList xs))
                _ -> assertFailure "Missing mixed column"

jsonArrays :: Test
jsonArrays = TestCase $
    case readJSONEither "[{\"a\":[]},{\"a\":null},{},{\"a\":[{},[null]]}]" of
        Left err -> assertFailure err
        Right df -> case DI.toVector @(Maybe J.Array) @V.Vector <$> DI.getColumn "a" df of
            Just (Right xs) ->
                assertEqual
                    "Empty arrays differ from missing cells"
                    [Just "[]", Nothing, Nothing, Just "[{},[null]]"]
                    (map (fmap (J.encode . J.Array)) (V.toList xs))
            _ -> assertFailure "Missing array column"

jsonLargeInteger :: Test
jsonLargeInteger = TestCase $
    case readJSONEither "[{\"id\":1},{\"id\":9007199254740993}]" of
        Left err -> assertFailure err
        Right df -> case DI.toVector @J.Value @V.Vector <$> DI.getColumn "id" df of
            Just (Right xs) -> assertEqual "No rounding" "9007199254740993" (J.encode (V.last xs))
            _ -> assertFailure "Lost exact integer column"

jsonEmptyObjects :: Test
jsonEmptyObjects = TestCase $
    case readJSONEither "[{},{}]" of
        Left err -> assertFailure err
        Right df ->
            assertEqual
                "Empty objects preserve row count"
                (2, 0)
                (D.nRows df, D.nColumns df)

-- | Nested objects and arrays serialize as valid JSON (no Haskell 'fromList')
jsonCsvAndDisplayNoInternals :: Test
jsonCsvAndDisplayNoInternals = TestCase $ do
    let input =
            LBSC.unlines
                [ "{\"id\":1,\"metadata\":{\"library\":\"Pandas\",\"problem_id\":0,\"active\":true,\"extra\":null},\"tags\":[\"a\",\"b\"]}"
                , "{\"id\":2,\"metadata\":{\"library\":\"NumPy\",\"nested\":{\"k\":[1,false]}},\"tags\":[]}"
                ]
    withSystemTempDirectory "json-csv" $ \dir -> do
        let path = dir ++ "/ds.jsonl"
        LBSC.writeFile path input
        df <- readJSON path
        let csvOut = DI.toCsv df
            tableOut = T.pack (show df)
            mdOut = DI.toMarkdown df
        assertBool
            ("toCsv leaked fromList:\n" ++ T.unpack csvOut)
            (not ("fromList" `T.isInfixOf` csvOut))
        assertBool
            ("asText leaked fromList:\n" ++ T.unpack tableOut)
            (not ("fromList" `T.isInfixOf` tableOut))
        assertBool
            ("toMarkdown leaked fromList:\n" ++ T.unpack mdOut)
            (not ("fromList" `T.isInfixOf` mdOut))
        assertEqual
            "toCsv encodes nested objects and arrays as RFC 8259 JSON"
            ( T.unlines
                [ "id,metadata,tags"
                , "1.0,\"{\"\"active\"\":true,\"\"extra\"\":null,\"\"library\"\":\"\"Pandas\"\",\"\"problem_id\"\":0}\",\"[\"\"a\"\",\"\"b\"\"]\""
                , "2.0,\"{\"\"library\"\":\"\"NumPy\"\",\"\"nested\"\":{\"\"k\"\":[1,false]}}\",[]"
                ]
            )
            csvOut
        assertBool
            ("asText should render JSON arrays with quotes:\n" ++ T.unpack tableOut)
            ("[\"a\",\"b\"]" `T.isInfixOf` tableOut)

tests :: [Test]
tests =
    [ TestLabel "jsonHappyPath" jsonHappyPath
    , TestLabel "jsonSparse" jsonSparse
    , TestLabel "jsonArrays" jsonArrays
    , TestLabel "jsonNested" jsonNested
    , TestLabel "jsonLargeInteger" jsonLargeInteger
    , TestLabel "jsonEmptyObjects" jsonEmptyObjects
    , TestLabel "jsonCsvAndDisplayNoInternals" jsonCsvAndDisplayNoInternals
    , TestLabel "jsonLines" jsonLines
    , TestLabel "jsonBoolColumn" jsonBoolColumn
    , TestLabel "jsonMissingKeyBecomesOptional" jsonMissingKeyBecomesOptional
    , TestLabel "jsonMixedTypeColumn" jsonMixedTypeColumn
    , TestLabel "jsonEmptyArray" jsonEmptyArray
    , TestLabel "jsonNonArray" jsonNonArray
    , TestLabel "jsonNonObjectElement" jsonNonObjectElement
    , TestLabel "jsonInvalidJSON" jsonInvalidJSON
    ]
