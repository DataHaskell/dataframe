{-# LANGUAGE DataKinds #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Coverage tests for Typed CSV I/O, MutableColumn, Options, and engine paths.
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
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Unboxed.Mutable as VUM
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
import DataFrame.IO.Internal.MutableColumn (freezeColumn', writeColumn)
import DataFrame.Internal.Column (MutableColumn (..))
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

-- 3. DataFrame.IO.Internal.MutableColumn full coverage
testMutableColumn :: Test
testMutableColumn = TestLabel "cov_mutable_column" $ TestCase $ do
    -- Boxed Text: no nulls
    mvTxt0 <- VM.new 2 :: IO (VM.IOVector T.Text)
    rT1 <- writeColumn 0 "hello" (MBoxedColumn mvTxt0)
    rT2 <- writeColumn 1 "world" (MBoxedColumn mvTxt0)
    assertEqual "boxed text writes" [Right True, Right True] [rT1, rT2]
    cTxt0 <- freezeColumn' [] (MBoxedColumn mvTxt0)
    assertEqual "boxed text frozen" (DI.fromList @T.Text ["hello", "world"]) cTxt0

    -- Boxed Text: nullish -> bitmap
    mvTxt1 <- VM.new 2 :: IO (VM.IOVector T.Text)
    rTN <- writeColumn 0 "NA" (MBoxedColumn mvTxt1)
    _ <- writeColumn 1 "ok" (MBoxedColumn mvTxt1)
    assertEqual "boxed nullish returns Left" (Left "NA") rTN
    cTxt1 <- freezeColumn' [(0, "NA")] (MBoxedColumn mvTxt1)
    assertEqual
        "boxed text nullable"
        (DI.fromList @(Maybe T.Text) [Nothing, Just "ok"])
        cTxt1

    -- Boxed Text: non-nullish failure -> Either column
    mvTxt2 <- VM.new 2 :: IO (VM.IOVector T.Text)
    _ <- writeColumn 0 "" (MBoxedColumn mvTxt2)
    _ <- writeColumn 1 "ok" (MBoxedColumn mvTxt2)
    cTxt2 <- freezeColumn' [(0, "bad")] (MBoxedColumn mvTxt2)
    assertEqual
        "boxed text either"
        (DI.fromList @(Either T.Text T.Text) [Left "bad", Right "ok"])
        cTxt2

    -- Boxed non-Text fallback
    mvBoolB <- VM.new 1 :: IO (VM.IOVector Bool)
    rBB <- writeColumn 0 "True" (MBoxedColumn mvBoolB)
    assertEqual "boxed non-text fallback" (Left "True") rBB

    -- Unboxed Int: no nulls, nullish bitmap, and Either fallback
    mvInt0 <- VUM.new 2 :: IO (VUM.IOVector Int)
    rI1 <- writeColumn 0 "42" (MUnboxedColumn mvInt0)
    rI2 <- writeColumn 1 "7" (MUnboxedColumn mvInt0)
    assertEqual "unboxed int writes" [Right True, Right True] [rI1, rI2]
    cInt0 <- freezeColumn' [] (MUnboxedColumn mvInt0)
    assertEqual "unboxed int frozen" (DI.fromList @Int [42, 7]) cInt0

    mvInt1 <- VUM.new 2 :: IO (VUM.IOVector Int)
    rIN <- writeColumn 0 "NA" (MUnboxedColumn mvInt1)
    _ <- writeColumn 1 "9" (MUnboxedColumn mvInt1)
    assertEqual "unboxed int null" (Left "NA") rIN
    cInt1 <- freezeColumn' [(0, "NA")] (MUnboxedColumn mvInt1)
    assertEqual
        "unboxed int nullable"
        (DI.fromList @(Maybe Int) [Nothing, Just 9])
        cInt1

    mvInt2 <- VUM.new 2 :: IO (VUM.IOVector Int)
    _ <- writeColumn 0 "oops" (MUnboxedColumn mvInt2)
    _ <- writeColumn 1 "9" (MUnboxedColumn mvInt2)
    cInt2 <- freezeColumn' [(0, "oops")] (MUnboxedColumn mvInt2)
    assertEqual
        "unboxed int either"
        (DI.fromList @(Either T.Text Int) [Left "oops", Right 9])
        cInt2

    -- Unboxed Double: no nulls, nullish bitmap, Either fallback
    mvDbl0 <- VUM.new 2 :: IO (VUM.IOVector Double)
    rD1 <- writeColumn 0 "1.5" (MUnboxedColumn mvDbl0)
    rD2 <- writeColumn 1 "2.5" (MUnboxedColumn mvDbl0)
    assertEqual "unboxed double writes" [Right True, Right True] [rD1, rD2]
    cDbl0 <- freezeColumn' [] (MUnboxedColumn mvDbl0)
    assertEqual "unboxed double frozen" (DI.fromList @Double [1.5, 2.5]) cDbl0

    mvDbl1 <- VUM.new 2 :: IO (VUM.IOVector Double)
    rDN <- writeColumn 0 "NULL" (MUnboxedColumn mvDbl1)
    _ <- writeColumn 1 "3.5" (MUnboxedColumn mvDbl1)
    assertEqual "unboxed double null" (Left "NULL") rDN
    cDbl1 <- freezeColumn' [(0, "NULL")] (MUnboxedColumn mvDbl1)
    assertEqual
        "unboxed double nullable"
        (DI.fromList @(Maybe Double) [Nothing, Just 3.5])
        cDbl1

    mvDbl2 <- VUM.new 2 :: IO (VUM.IOVector Double)
    _ <- writeColumn 0 "bad" (MUnboxedColumn mvDbl2)
    _ <- writeColumn 1 "3.5" (MUnboxedColumn mvDbl2)
    cDbl2 <- freezeColumn' [(0, "bad")] (MUnboxedColumn mvDbl2)
    assertEqual
        "unboxed double either"
        (DI.fromList @(Either T.Text Double) [Left "bad", Right 3.5])
        cDbl2

    -- Unboxed non-Int/Double fallback
    mvBoolU <- VUM.new 1 :: IO (VUM.IOVector Bool)
    rBU <- writeColumn 0 "True" (MUnboxedColumn mvBoolU)
    assertEqual "unboxed bool fallback" (Left "True") rBU

-- 4. DataFrame.IO.CSV.Internal.Options builders, predicates, instances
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
    , testMutableColumn
    , testOptionsCoverage
    , testEngineBranches
    ]
