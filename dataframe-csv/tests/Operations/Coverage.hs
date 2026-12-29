{-# LANGUAGE DataKinds #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Coverage tests for Typed CSV I/O, Options, and engine paths.
module Operations.Coverage (tests) where

import Control.Exception (ErrorCall, SomeException, evaluate, try)
import Control.Monad (when)
import Data.Char (ord)
import Data.Int (Int64)
import Data.List (isInfixOf)
import Data.List.NonEmpty (NonEmpty ((:|)))
import qualified Data.Map.Strict as M
import Data.Maybe (isJust)
import Data.Time.Calendar (Day, fromGregorian)
import qualified Data.Vector.Storable as VS
import Data.Word (Word8)
import System.Directory (doesFileExist, removeFile)
import Test.HUnit

import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BL
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Text.IO as TIO

import DataFrame.IO.CSV (
    CsvParseError (..),
    HeaderSpec (..),
    RaggedRowPolicy (..),
    ReadOptions (..),
    TypeSpec (..),
    UnclosedQuotePolicy (..),
    columnSelectionFromMap,
    commaSeparator,
    decodeCsv,
    decodeCsvWithOpts,
    decodeSeparated,
    decodeSeparatedStrict,
    defaultReadOptions,
    fromCsv,
    fromCsvBytes,
    mkColumnSelection,
    mkSeparator,
    pipeSeparator,
    readCsvWithOpts,
    readCsvWithSchema,
    readSeparated,
    resolveSelection,
    schemaReadOptions,
    schemaTypeMap,
    selectedColumnNames,
    semicolonSeparator,
    separatorChar,
    shouldInferFromSample,
    sortColumnSelectionOn,
    spaceSeparator,
    stripQuotes,
    tabSeparator,
    typeInferenceSampleSize,
    withColumnNames,
    withColumns,
    withHeaderNames,
    withRowLimit,
    withSchema,
    withSeparator,
    withSeparatorChar,
    writeCsv,
    writeSeparated,
    writeTsv,
 )
import qualified DataFrame.IO.CSV.Internal as DInternal
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    dataframeDimensions,
    forceDataFrame,
    getColumn,
 )
import DataFrame.Operations.Typing (SafeReadMode (..))
import DataFrame.Schema (Schema (..), schemaType)
import qualified DataFrame.Typed.Freeze as TFreeze
import qualified DataFrame.Typed.IO.CSV as TCSV

type PersonCols = '[ '("name", T.Text), '("age", Int)]

withTempFile :: String -> T.Text -> (FilePath -> IO a) -> IO a
withTempFile tag content action = do
    let path = "./csv_cov_" <> tag <> ".tmp"
    TIO.writeFile path content
    res <- try @SomeException (action path)
    exists <- doesFileExist path
    when exists (removeFile path)
    either ioError pure (either (Left . userError . show) Right res)

expectCol :: String -> T.Text -> DataFrame -> DI.Column -> Assertion
expectCol msg name df expected = case getColumn name df of
    Nothing -> assertFailure (msg <> ": missing column " <> T.unpack name)
    Just actual -> assertEqual msg expected actual

-- 1. DataFrame.IO.CSV top-level helpers & writers
testCsvEntryPoints :: Test
testCsvEntryPoints = TestLabel "cov_csv_entrypoints" $ TestCase $ do
    -- stripQuotes branches
    assertEqual "stripQuotes quoted" "abc" (stripQuotes "\"abc\"")
    assertEqual "stripQuotes empty quoted" "" (stripQuotes "\"\"")
    assertEqual "stripQuotes unclosed" "\"abc" (stripQuotes "\"abc")
    assertEqual "stripQuotes plain" "abc" (stripQuotes "abc")
    assertEqual "stripQuotes empty" "" (stripQuotes "")

    -- fromCsv happy + error, fromCsvBytes, decodeCsv, decodeSeparated
    rOk <- fromCsv "a,b\n1,hello\n2,world\n"
    df0 <- either assertFailure pure rOk
    assertEqual "fromCsv dims" (2, 2) (dataframeDimensions df0)

    rBad <- fromCsv "a,b\n\"unclosed,1\n"
    case rBad of
        Left err -> assertBool "mentions unclosed" ("CsvUnclosedQuote" `isInfixOf` err)
        Right _ -> assertFailure "expected Left on unclosed quote"

    dfBytes <- fromCsvBytes (BL.fromStrict "x,y\n10,2.5\n")
    assertEqual "fromCsvBytes dims" (1, 2) (dataframeDimensions dfBytes)

    dfStrict <- decodeCsv "x,y\n10,2.5\n"
    assertEqual "decodeCsv eq" dfBytes dfStrict

    let semiOpts = withSeparator semicolonSeparator defaultReadOptions
    dfSemi <- decodeSeparated semiOpts (BL.fromStrict "x;y\n3;4\n")
    assertEqual "decodeSeparated semi" (1, 2) (dataframeDimensions dfSemi)

    -- Writers, schemaReadOptions, and readCsvWithSchema.
    withTempFile "write_csv" "" $ \pCsv -> do
        writeCsv pCsv df0
        let sch = Schema (M.fromList [("a", schemaType @Double), ("b", schemaType @T.Text)])
            sOpts = schemaReadOptions sch
        assertEqual
            "schemaReadOptions has selection"
            True
            (isJust (readColumns sOpts))
        dfSch <- readCsvWithSchema sch pCsv
        expectCol "a coerced to Double" "a" dfSch (DI.fromList @Double [1.0, 2.0])

    withTempFile "write_tsv" "" $ \pTsv -> do
        writeTsv pTsv df0
        dfTsv <- readSeparated (withSeparator tabSeparator defaultReadOptions) pTsv
        assertEqual "writeTsv roundtrip" df0 dfTsv

    withTempFile "write_pipe" "" $ \pPipe -> do
        writeSeparated '|' pPipe df0
        dfPipe <- readCsvWithOpts (withSeparator pipeSeparator defaultReadOptions) pPipe
        assertEqual "writeSeparated pipe roundtrip" df0 dfPipe

-- 2. DataFrame.Typed.IO.CSV full coverage
testTypedCsvIO :: Test
testTypedCsvIO = TestLabel "cov_typed_csv_io" $ TestCase $ do
    withTempFile "typed_ok" "name,age,extra\nAda,36,x\nAlan,41,y\n" $ \path -> do
        tdf <- TCSV.readCsv @PersonCols path
        assertEqual "typed dims" (2, 2) (dataframeDimensions (TFreeze.thaw tdf))

        rRight <- TCSV.readCsvWithError @PersonCols path
        case rRight of
            Left err -> assertFailure ("unexpected Left: " <> T.unpack err)
            Right tdf2 -> assertEqual "readCsvWithError eq" (TFreeze.thaw tdf) (TFreeze.thaw tdf2)

        -- Custom readColumns option preserved in schemaOptions
        Right sel <- pure (mkColumnSelection ["name", "age"])
        tdfSel <-
            TCSV.readSeparated @PersonCols (withColumns sel defaultReadOptions) path
        assertEqual "typed readSeparated" (TFreeze.thaw tdf) (TFreeze.thaw tdfSel)

        -- Writers: writeCsv, writeTsv, writeSeparated
        withTempFile "typed_wcsv" "" $ \pOut -> do
            TCSV.writeCsv pOut tdf
            tdfBack <- TCSV.readCsv @PersonCols pOut
            assertEqual "typed writeCsv roundtrip" (TFreeze.thaw tdf) (TFreeze.thaw tdfBack)

        withTempFile "typed_wtsv" "" $ \pTsv -> do
            TCSV.writeTsv pTsv tdf
            tdfTsv <- TCSV.readTsv @PersonCols pTsv
            assertEqual
                "typed writeTsv/readTsv roundtrip"
                (TFreeze.thaw tdf)
                (TFreeze.thaw tdfTsv)

        withTempFile "typed_wsep" "" $ \pSep -> do
            TCSV.writeSeparated ';' pSep tdf
            tdfSep <-
                TCSV.readCsvWithOpts @PersonCols
                    (withSeparator semicolonSeparator defaultReadOptions)
                    pSep
            assertEqual
                "typed writeSeparated roundtrip"
                (TFreeze.thaw tdf)
                (TFreeze.thaw tdfSep)

    -- Missing column triggers Left in readCsvWithError
    withTempFile "typed_missing" "name\nAda\n" $ \pathMissing -> do
        rLeft <- TCSV.readCsvWithError @PersonCols pathMissing
        case rLeft of
            Left _ -> pure ()
            Right _ -> assertFailure "expected Left for missing column"

    -- Schema type mismatch triggers Left in readCsvWithError
    withTempFile "typed_badtype" "name,age\nAda,not_an_int\n" $ \pathBad -> do
        rLeft <- TCSV.readCsvWithError @PersonCols pathBad
        case rLeft of
            Left _ -> pure ()
            Right _ -> assertFailure "expected Left for schema mismatch"

-- 3. DataFrame.IO.CSV.Internal.Options builders, predicates, instances
testOptionsCoverage :: Test
testOptionsCoverage = TestLabel "cov_options" $ TestCase $ do
    -- Separators
    assertEqual "comma" ',' (separatorChar commaSeparator)
    assertEqual "tab" '\t' (separatorChar tabSeparator)
    assertEqual "pipe" '|' (separatorChar pipeSeparator)
    assertEqual "semi" ';' (separatorChar semicolonSeparator)
    assertEqual "space" ' ' (separatorChar spaceSeparator)
    assertEqual
        "sep eq/show"
        True
        (commaSeparator == commaSeparator && not (null (show spaceSeparator)))
    assertEqual "mkSeparator valid" (Right spaceSeparator) (mkSeparator ' ')
    case withSeparatorChar '"' defaultReadOptions of
        Left e -> do
            assertEqual "InvalidReadOptions eq" True (e == e)
            assertBool "InvalidReadOptions show" ("Invalid ReadOptions:" `isInfixOf` show e)
        Right _ -> assertFailure "quote separator must fail"
    case mkSeparator '\n' of
        Left _ -> pure ()
        Right _ -> assertFailure "LF separator must fail"
    case mkSeparator '\r' of
        Left _ -> pure ()
        Right _ -> assertFailure "CR separator must fail"
    case withSeparatorChar ';' defaultReadOptions of
        Right o -> assertEqual "withSeparatorChar ;" semicolonSeparator (columnSeparator o)
        Left e -> assertFailure (show e)

    -- ColumnSelection
    assertEqual "empty map selection" Nothing (columnSelectionFromMap M.empty)
    case mkColumnSelection [] of
        Left e -> assertBool "empty selection msg" ("empty selection" `isInfixOf` show e)
        Right _ -> assertFailure "empty selection must fail"
    case withColumnNames ["b", "a", "b"] defaultReadOptions of
        Left e -> assertBool "dup selection msg" ("more than once" `isInfixOf` show e)
        Right _ -> assertFailure "dup selection must fail"
    Right sel <- pure (mkColumnSelection ["b", "a"])
    assertEqual "sel eq/show" True (sel == sel && not (null (show sel)))
    let sorted = sortColumnSelectionOn id sel
    assertEqual "sorted selection" ("a" :| ["b"]) (selectedColumnNames sorted)

    -- HeaderSpec, RaggedRowPolicy, UnclosedQuotePolicy, CsvParseError instances
    let oNoHdr = withHeaderNames [] defaultReadOptions
        oNamed = withHeaderNames ["c1", "c2"] (withRowLimit 5 oNoHdr)
    assertEqual "NoHeader" NoHeader (headerSpec oNoHdr)
    assertEqual "ProvideNames" (ProvideNames ("c1" :| ["c2"])) (headerSpec oNamed)
    assertEqual "HeaderSpec show" True (not (null (show (headerSpec oNamed))))
    assertEqual "numRowsToRead" (Just 5) (numRowsToRead oNamed)
    assertEqual
        "RaggedRowPolicy eq/show"
        True
        (Truncate == Truncate && not (null (show Truncate)))
    assertEqual
        "UnclosedQuotePolicy eq/show"
        True
        (BestEffort == BestEffort && not (null (show BestEffort)))
    assertEqual
        "CsvParseError eq/show"
        True
        ( CsvUnclosedQuote == CsvUnclosedQuote
            && CsvRaggedRow 1 2 3 /= CsvUnclosedQuote
            && not (null (show (CsvRaggedRow 1 2 3)))
        )

    -- TypeSpec helpers
    let ts0 = NoInference
        ts1 = SpecifyTypes [("a", schemaType @Int)] NoInference
        ts2 = SpecifyTypes [("a", schemaType @Int)] (InferFromSample 25)
    assertEqual "shouldInfer NoInference" False (shouldInferFromSample ts0)
    assertEqual "shouldInfer Specify+NoInfer" False (shouldInferFromSample ts1)
    assertEqual "shouldInfer Specify+Infer" True (shouldInferFromSample ts2)
    assertEqual "sampleSize NoInference" 0 (typeInferenceSampleSize ts0)
    assertEqual "sampleSize Specify+NoInfer" 0 (typeInferenceSampleSize ts1)
    assertEqual "sampleSize Specify+Infer" 25 (typeInferenceSampleSize ts2)
    assertEqual "schemaTypeMap empty" 0 (M.size (schemaTypeMap ts0))
    assertEqual "schemaTypeMap 1" 1 (M.size (schemaTypeMap ts1))
    assertEqual
        "resolveSelection all"
        [("a", 0), ("b", 1)]
        (resolveSelection defaultReadOptions ["a", "b"])

-- 5. Engine branches across types, headers, trimming, dates, and chunk pools.
testEngineBranches :: Test
testEngineBranches = TestLabel "cov_engine_branches" $ TestCase $ do
    -- EitherRead + non-native schema type (Int64) sequential & chunked
    let csvMixed = TE.encodeUtf8 "id,score,label\n1,10,a\n2,bad,b\n3,30,c\n4,40,d\n"
        schInt64 = Schema (M.fromList [("id", schemaType @Int64)])
        optsEither =
            (withSchema schInt64 defaultReadOptions{typeSpec = InferFromSample 1})
                { safeRead = NoSafeRead
                , safeReadOverrides = [("score", EitherRead)]
                , compactText = False
                }
    dfSeq <- decodeSeparatedStrict optsEither csvMixed
    dfPar <- DInternal.decodeCsvWithChunks 2 optsEither csvMixed
    assertEqual "seq vs chunked EitherRead + Int64" dfSeq dfPar
    expectCol "id is Int64" "id" dfSeq (DI.fromList @Int64 [1, 2, 3, 4])
    expectCol
        "score is Either Text Int"
        "score"
        dfSeq
        (DI.fromList @(Either T.Text Int) [Right 10, Left "bad", Right 30, Right 40])

    -- SpecifyTypes + NoInference sequential & chunked
    let optsNoInf =
            defaultReadOptions
                { typeSpec = SpecifyTypes [("id", schemaType @Int)] NoInference
                , compactText = False
                }
        csvSimple = TE.encodeUtf8 "id,num\n1,100\n2,200\n3,300\n4,400\n"
    dfNoInfSeq <- decodeCsvWithOpts optsNoInf csvSimple
    dfNoInfPar <- DInternal.decodeCsvWithChunks 2 optsNoInf csvSimple
    assertEqual "NoInference seq vs chunked" dfNoInfSeq dfNoInfPar
    expectCol
        "num stays Text under NoInference"
        "num"
        dfNoInfSeq
        (DI.fromList @T.Text ["100", "200", "300", "400"])

    -- NoHeader, ProvideNames, and numRowsToRead.
    let rawNoHdr = TE.encodeUtf8 "10,20\n30,40\n50,60\n"
    dfNH <-
        decodeCsvWithOpts
            (withRowLimit 2 defaultReadOptions{headerSpec = NoHeader})
            rawNoHdr
    assertEqual "NoHeader + rowLimit dims" (2, 2) (dataframeDimensions dfNH)
    assertEqual "NoHeader names" ["0", "1"] (columnNames dfNH)

    dfFewer <-
        decodeCsvWithOpts (withHeaderNames ["first"] defaultReadOptions) rawNoHdr
    assertEqual
        "ProvideNames fewer pads positional"
        ["first", "1"]
        (columnNames dfFewer)

    let optsMoreRagged =
            (withHeaderNames ["a", "b", "c"] defaultReadOptions)
                { onRaggedRow = RaiseOnRagged
                }
    rRag <-
        try @CsvParseError
            (decodeCsvWithOpts optsMoreRagged rawNoHdr >>= evaluate . forceDataFrame)
    case rRag of
        Left (CsvRaggedRow _ 3 2) -> pure ()
        other -> assertFailure ("expected CsvRaggedRow _ 3 2, got " <> show other)

    -- Non-uniform layout (blank lines -> LayoutCompact16) + numRowsToRead
    let rawBlanks = TE.encodeUtf8 "a,b,c\n\n1,x,10.5\n\n2,y,20.5\n3,z,30.5\n"
    dfBlanksCap <- decodeCsvWithOpts (withRowLimit 2 defaultReadOptions) rawBlanks
    assertEqual "blank lines + rowLimit" (2, 3) (dataframeDimensions dfBlanksCap)

    -- trimUnquoted = True across Int, Double, Bool, Date, and Text.
    let rawTrim =
            TE.encodeUtf8
                "i,d,b,dt,t\n 1 , 2.5 , True , 02/01/2024 , hello \n 2 , 3.5 , False , 03/02/2024 , \"\"\"hi\"\"\" \n NA , NA , NA , NA , NA \n"
        optsTrim = defaultReadOptions{trimUnquoted = True, dateFormat = "%d/%m/%Y"}
    dfTrim <- decodeCsvWithOpts optsTrim rawTrim
    expectCol
        "trimmed int"
        "i"
        dfTrim
        (DI.fromList @(Maybe Int) [Just 1, Just 2, Nothing])
    expectCol
        "trimmed double"
        "d"
        dfTrim
        (DI.fromList @(Maybe Double) [Just 2.5, Just 3.5, Nothing])
    expectCol
        "trimmed bool"
        "b"
        dfTrim
        (DI.fromList @(Maybe Bool) [Just True, Just False, Nothing])
    expectCol
        "trimmed custom date"
        "dt"
        dfTrim
        ( DI.fromList @(Maybe Day)
            [Just (fromGregorian 2024 1 2), Just (fromGregorian 2024 2 3), Nothing]
        )

    -- MaybeRead with unparseable cells on Double, Bool, Date + chain fallbacks
    let rawMaybe =
            TE.encodeUtf8
                "d,b,dt,allnull\n1.5,True,2024-01-01,\nbad,nope,bad-date,\n2.5,False,2024-01-02,val\n"
        schMaybe =
            Schema
                ( M.fromList
                    [ ("d", schemaType @Double)
                    , ("b", schemaType @Bool)
                    , ("dt", schemaType @Day)
                    ]
                )
        optsMaybe =
            (withSchema schMaybe (defaultReadOptions{typeSpec = InferFromSample 1}))
                { safeRead = MaybeRead
                }
    dfMaybe <- decodeCsvWithOpts optsMaybe rawMaybe
    expectCol
        "MaybeRead Double"
        "d"
        dfMaybe
        (DI.fromList @(Maybe Double) [Just 1.5, Nothing, Just 2.5])
    expectCol
        "MaybeRead Bool"
        "b"
        dfMaybe
        (DI.fromList @(Maybe Bool) [Just True, Nothing, Just False])
    expectCol
        "MaybeRead Day"
        "dt"
        dfMaybe
        ( DI.fromList @(Maybe Day)
            [Just (fromGregorian 2024 1 1), Nothing, Just (fromGregorian 2024 1 2)]
        )
    expectCol
        "NoAssumption chain fallback"
        "allnull"
        dfMaybe
        (DI.fromList @(Maybe T.Text) [Nothing, Nothing, Just "val"])

    -- Schema parse errors on Double, Bool, Day under NoSafeRead.
    checkSchemaErrors

    -- High chunk count (32 chunks) to exercise bounded Async worker pool.
    let bigRows =
            TE.encodeUtf8 $
                "k,v,t\n"
                    <> T.concat
                        [ T.pack (show i)
                            <> ","
                            <> T.pack (show (fromIntegral i * 1.25 :: Double))
                            <> ",txt"
                            <> T.pack (show i)
                            <> "\n"
                        | i <- [1 .. 160 :: Int]
                        ]
    df32 <- DInternal.decodeCsvWithChunks 32 defaultReadOptions bigRows
    assertEqual "32-chunk bounded pool dims" (160, 3) (dataframeDimensions df32)

    -- Direct getDelimiterIndices and BestEffort unclosed-quote policy.
    let pad64 = BS.replicate 70 (fromIntegral (ord 'a'))
        longCsv = pad64 <> ",\"quoted,across,boundary\"\n1,2"
        vecFromBS bs = VS.fromList (BS.unpack bs :: [Word8])
    ixs <-
        DInternal.getDelimiterIndices
            0x2C
            (BS.length longCsv)
            (vecFromBS (longCsv <> BS.replicate 64 0))
    assertEqual "delims count (comma, lf, comma, synthetic eof)" 4 (VS.length ixs)

    let unclosedLong = pad64 <> ",\"unclosed"
    rUnc <-
        try @CsvParseError
            ( DInternal.getDelimiterIndices
                0x2C
                (BS.length unclosedLong)
                (vecFromBS (unclosedLong <> BS.replicate 64 0))
            )
    assertEqual "unclosed quote throws" (Left CsvUnclosedQuote) rUnc

    dfBestEffort <-
        decodeCsvWithOpts
            defaultReadOptions{onUnclosedQuote = BestEffort}
            "a,b\n1,ok\n\"unclosed,2\n"
    assertEqual
        "BestEffort drops unclosed trailing row"
        (1, 2)
        (dataframeDimensions dfBestEffort)

checkSchemaErrors :: Assertion
checkSchemaErrors = do
    let check name st input needle = do
            let opts = withSchema (Schema (M.fromList [(name, st)])) defaultReadOptions
            r <- try @ErrorCall (decodeCsvWithOpts opts input >>= evaluate . forceDataFrame)
            case r of
                Left e -> assertBool ("error mentions " <> needle) (needle `isInfixOf` show e)
                Right _ -> assertFailure ("expected schema error for " <> needle)
    check "x" (schemaType @Double) "x\nnope\n" "Double"
    check "x" (schemaType @Bool) "x\nnope\n" "Bool"
    check "x" (schemaType @Day) "x\nnope\n" "Day"

tests :: [Test]
tests =
    [ testCsvEntryPoints
    , testTypedCsvIO
    , testOptionsCoverage
    , testEngineBranches
    ]
