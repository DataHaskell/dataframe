{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Tests for the Vega-Lite plotting backend, including typed parity.
module Plotting (tests, props) where

import qualified Data.ByteString.Lazy as BL
import Data.Function ((&))
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe, isJust)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import DataFrame.JSON (
    Value,
    decode,
    toJSON,
    pattern Array,
    pattern Null,
    pattern Number,
    pattern Object,
    pattern String,
 )
import Test.HUnit
import Test.QuickCheck (
    Gen,
    Property,
    arbitrary,
    choose,
    forAll,
    ioProperty,
    listOf1,
    oneof,
    suchThat,
    (===),
 )

import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Functions (col)
import qualified DataFrame.Typed as DT

import qualified DataFrame.Display.Web.Chart as C
import qualified DataFrame.Display.Web.Chart.Typed as CT
import qualified DataFrame.Display.Web.Plot as P

-- Unqualified: GHC < 9.8 can't disambiguate the qualified duplicate field.
import DataFrame.Display.Web.Plot (Scatter (includeZero))

numFrame :: D.DataFrame
numFrame =
    D.fromColumns
        [ "a" =: ([1.0, 2.0, 3.0, 4.0] :: [Double])
        , "b" =: ([10.0, 20.0, 30.0, 40.0] :: [Double])
        ]

mixedFrame :: D.DataFrame
mixedFrame =
    D.fromColumns
        [ "a" =: ([1.0, 2.0, 3.0] :: [Double])
        , "g" =: (["x", "y", "x"] :: [T.Text])
        ]

lookupKey :: T.Text -> Value -> Maybe Value
lookupKey k (Object o) = M.lookup k o
lookupKey _ _ = Nothing

jpath :: [T.Text] -> Value -> Maybe Value
jpath ks v = foldl (\mv k -> mv >>= lookupKey k) (Just v) ks

dataValues :: Value -> V.Vector Value
dataValues spec = case jpath ["data", "values"] spec of
    Just (Array xs) -> xs
    _ -> V.empty

-- | The Vega-Lite spec in the HTML of a "DataFrame.Display.Web.Plot" function.
htmlSpec :: String -> Value
htmlSpec html =
    let call = snd (T.breakOn "vegaEmbed(" (T.pack html))
        json = fst (T.breakOn ");" (T.drop 3 (snd (T.breakOn "', " call))))
     in fromMaybe Null (decode (BL.fromStrict (TE.encodeUtf8 json)))

histogramCounts :: String -> [Value]
histogramCounts html = map count (V.toList (dataValues (htmlSpec html)))
  where
    count row = fromMaybe Null (lookupKey "count" row)

histogramOf :: Int -> [Double] -> IO [Value]
histogramOf b vs = histogramCounts <$> P.histogram spec frame
  where
    spec = (P.mkHistogram "v"){P.bins = b}
    frame = D.fromColumns ["v" =: vs]

fieldTypeInference :: Test
fieldTypeInference = TestCase $ do
    let spec =
            C.toVegaSpec
                ( C.chart mixedFrame
                    & C.mark C.Point
                    & C.enc C.X (col @Double "a")
                    & C.enc C.Y (col @T.Text "g")
                )
    assertEqual
        "numeric column -> quantitative"
        (Just (String "quantitative"))
        (jpath ["encoding", "x", "type"] spec)
    assertEqual
        "text column -> nominal"
        (Just (String "nominal"))
        (jpath ["encoding", "y", "type"] spec)

boxIsBoxplot :: Test
boxIsBoxplot = TestCase $ do
    let spec =
            C.toVegaSpec (C.chart numFrame & C.mark C.Boxplot & C.enc C.Y (col @Double "a"))
    assertEqual
        "Chart box uses boxplot mark"
        (Just (String "boxplot"))
        (jpath ["mark", "type"] spec)

legacyBoxIsBoxplot :: Test
legacyBoxIsBoxplot = TestCase $ do
    html <- P.box (P.mkBox ["a", "b"]) numFrame
    assertBool
        "legacy box HTML mentions the boxplot mark"
        ("boxplot" `L.isInfixOf` html)
    assertBool
        "legacy box HTML no longer claims 'showing medians'"
        (not ("showing medians" `L.isInfixOf` html))

plotLoadsVegaInOneScript :: Test
plotLoadsVegaInOneScript = TestCase $ do
    html <- P.bar (P.mkBar "g") mixedFrame
    assertEqual
        "one script, no <script src> tags that notebooks may run out of order"
        1
        (length (T.breakOnAll "<script" (T.pack html)))
    assertBool "the script draws the chart" ("vegaEmbed('#" `L.isInfixOf` html)

nanBecomesNull :: Test
nanBecomesNull = TestCase $ do
    let df = D.fromColumns ["a" =: ([0 / 0, 1.0] :: [Double])]
        spec = C.toVegaSpec (C.chart df & C.enc C.Y (col @Double "a"))
        firstA = lookupKey "a" (fromMaybe Null (dataValues spec V.!? 0))
    assertEqual "NaN inlines as null" (Just Null) firstA

escapingSafe :: Test
escapingSafe = TestCase $ do
    let weird = "we\"ir\\d"
        df = D.fromColumns [weird =: ([1.0, 2.0] :: [Double])]
        spec = C.toVegaSpec (C.chart df & C.enc C.X (col @Double weird))
        row0 = fromMaybe Null (dataValues spec V.!? 0)
    assertBool
        "weird column name present as a data key"
        (Data.Maybe.isJust (lookupKey weird row0))
    assertEqual
        "encoding references the weird field name, backslash escaped"
        (Just (String "we\"ir\\\\d"))
        (jpath ["encoding", "x", "field"] spec)

dottedFieldName :: Test
dottedFieldName = TestCase $ do
    let name = "sepal.length"
        df =
            D.fromColumns
                [ name =: ([5.1, 4.9] :: [Double])
                , "variety" =: (["a", "b"] :: [T.Text])
                ]
        spec =
            C.toVegaSpec
                ( C.chart df
                    & C.mark C.Bar
                    & C.enc C.X (col @T.Text "variety")
                    & C.enc C.Y (col @Double name)
                    & C.aggregateOn C.Y C.Sum
                )
        row0 = fromMaybe Null (dataValues spec V.!? 0)
    assertEqual
        "data key keeps the dot"
        (Just (toJSON (5.1 :: Double)))
        (lookupKey name row0)
    assertEqual
        "field reference escapes the dot so Vega-Lite does not nest"
        (Just (String "sepal\\.length"))
        (jpath ["encoding", "y", "field"] spec)

computedExpr :: Test
computedExpr = TestCase $ do
    let spec =
            C.toVegaSpec
                (C.chart numFrame & C.enc C.Y (col @Double "a" + col @Double "a"))
        row0 = fromMaybe Null (dataValues spec V.!? 0)
    assertEqual
        "computed field named after channel"
        (Just (String "y"))
        (jpath ["encoding", "y", "field"] spec)
    assertEqual
        "computed value is a + a = 2"
        (Just (toJSON (2.0 :: Double)))
        (lookupKey "y" row0)

chartHtmlIdsDiffer :: Test
chartHtmlIdsDiffer = TestCase $ do
    let scatter y =
            C.chart numFrame
                & C.mark C.Point
                & C.enc C.X (col @Double "a")
                & C.enc C.Y (col @Double y)
        idOf = takeWhile (/= '"') . drop 1 . dropWhile (/= '"') . C.toHtml
    assertBool
        "different charts on one page get different element ids"
        (idOf (scatter "a") /= idOf (scatter "b"))
    assertBool
        "the chart is drawn into its element"
        ( ("vegaEmbed('#" ++ idOf (scatter "b") ++ "'")
            `L.isInfixOf` C.toHtml (scatter "b")
        )

includeZeroChart :: Test
includeZeroChart = TestCase $ do
    let spec =
            C.toVegaSpec
                ( C.chart numFrame
                    & C.mark C.Point
                    & C.enc C.X (col @Double "a")
                    & C.enc C.Y (col @Double "b")
                    & C.includeZero C.X False
                )
    assertEqual
        "x scale drops the zero anchor"
        (Just (toJSON False))
        (jpath ["encoding", "x", "scale", "zero"] spec)
    assertEqual
        "y scale untouched"
        Nothing
        (jpath ["encoding", "y", "scale"] spec)

includeZeroMergesWithLog :: Test
includeZeroMergesWithLog = TestCase $ do
    let spec =
            C.toVegaSpec
                ( C.chart numFrame
                    & C.enc C.Y (col @Double "a")
                    & C.logScale C.Y
                    & C.includeZero C.Y False
                )
    assertEqual
        "log scale survives alongside the zero flag"
        (Just (String "log"))
        (jpath ["encoding", "y", "scale", "type"] spec)
    assertEqual
        "zero flag lands on the same scale object"
        (Just (toJSON False))
        (jpath ["encoding", "y", "scale", "zero"] spec)

scatterFitsAxesByDefault :: Test
scatterFitsAxesByDefault = TestCase $ do
    html <- P.scatter (P.mkScatter "a" "b") numFrame
    assertBool
        "scatter axes fit the data by default"
        ("\"zero\":false" `L.isInfixOf` html)
    anchored <- P.scatter ((P.mkScatter "a" "b"){includeZero = True}) numFrame
    assertBool
        "includeZero = True anchors the axes at zero explicitly"
        ("\"zero\":true" `L.isInfixOf` anchored)

lineFitsAxesByDefault :: Test
lineFitsAxesByDefault = TestCase $ do
    html <- P.line (P.mkLine "a" ["b"]) numFrame
    assertBool
        "line axes fit the data by default"
        ("\"zero\":false" `L.isInfixOf` html)

histogramBins :: Test
histogramBins = TestCase $ do
    html <- P.histogram (P.mkHistogram "a") numFrame
    assertEqual
        "1, 2, 3 and 4 land in bins 0, 10, 20 and the last one"
        [ Number (if i `elem` [0, 10, 20, 29] then 1 else 0)
        | i <- [0 .. 29 :: Int]
        ]
        (histogramCounts html)
    let equal = D.fromColumns ["c" =: ([5.0, 5.0, 5.0] :: [Double])]
    equalHtml <- P.histogram (P.mkHistogram "c") equal
    assertEqual
        "a column of equal values is counted"
        3
        (sum [n | Number n <- histogramCounts equalHtml])
    let tenths = [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
        tenthsFrame = D.fromColumns ["t" =: (tenths :: [Double])]
    tenthsHtml <- P.histogram ((P.mkHistogram "t"){P.bins = 10}) tenthsFrame
    assertEqual
        "a value on a boundary goes in the bin starting there"
        (map Number (replicate 9 1 ++ [2]))
        (histogramCounts tenthsHtml)

-- | Every finite value is counted once, whatever the data and bin count.
prop_histogramCountsEveryValue :: Property
prop_histogramCountsEveryValue =
    forAll (choose (1, 60)) $ \b ->
        forAll (listOf1 value) $ \vs -> ioProperty $ do
            counts <- histogramOf b vs
            pure $
                (length counts, sum [n | Number n <- counts])
                    === (b, fromIntegral (length vs))
  where
    -- Arbitrary doubles, and decimals with two places as in a CSV file.
    value =
        oneof [arbitrary, (/ 100) . fromInteger <$> arbitrary]
            `suchThat` (\x -> not (isNaN x || isInfinite x))

-- | Each boundary value starts a bin; the maximum joins the last one.
prop_histogramBoundariesStartBins :: Property
prop_histogramBoundariesStartBins =
    forAll ends $ \(lo, width) ->
        forAll (choose (1, 60)) $ \b -> ioProperty $ do
            let boundary :: Int -> Double
                boundary i =
                    fromRational (lo + width * fromIntegral i / fromIntegral b)
            counts <- histogramOf b (map boundary [0 .. b])
            pure (counts === map Number (replicate (b - 1) 1 ++ [2]))
  where
    ends :: Gen (Rational, Rational)
    ends =
        (,) . fromInteger
            <$> choose (-1000000, 1000000)
            <*> (fromInteger <$> choose (1, 1000000))

typedParity :: Test
typedParity = TestCase $ do
    let tdf =
            DT.unsafeFreeze numFrame ::
                DT.TypedDataFrame '[ '("a", Double), '("b", Double)]
        specU =
            C.toVegaSpec
                ( C.chart numFrame
                    & C.mark C.Point
                    & C.enc C.X (col @Double "a")
                    & C.enc C.Y (col @Double "b")
                )
        specT =
            CT.toVegaSpec
                ( CT.chart tdf
                    & CT.mark CT.Point
                    & CT.enc CT.X (DT.col @"a")
                    & CT.enc CT.Y (DT.col @"b")
                )
    assertEqual "typed spec equals untyped spec" specU specT

nullableBecomesNull :: Test
nullableBecomesNull = TestCase $ do
    let df =
            D.fromColumns
                [ "g" =: ([Just "a", Nothing, Just "b"] :: [Maybe T.Text])
                , "n" =: ([Just 1, Nothing, Just 3] :: [Maybe Double])
                ]
        spec =
            C.toVegaSpec
                ( C.chart df
                    & C.mark C.Bar
                    & C.enc C.X (col @(Maybe T.Text) "g")
                    & C.enc C.Y (col @(Maybe Double) "n")
                )
        row1 = fromMaybe Null (dataValues spec V.!? 1)
    assertEqual "null category is JSON null" (Just Null) (lookupKey "g" row1)
    assertEqual "null number is JSON null, not 0" (Just Null) (lookupKey "n" row1)
    assertEqual "row count kept" 3 (V.length (dataValues spec))

tests :: [Test]
tests =
    [ TestLabel "Plotting.fieldTypeInference" fieldTypeInference
    , TestLabel "Plotting.boxIsBoxplot" boxIsBoxplot
    , TestLabel "Plotting.legacyBoxIsBoxplot" legacyBoxIsBoxplot
    , TestLabel "Plotting.plotLoadsVegaInOneScript" plotLoadsVegaInOneScript
    , TestLabel "Plotting.nanBecomesNull" nanBecomesNull
    , TestLabel "Plotting.nullableBecomesNull" nullableBecomesNull
    , TestLabel "Plotting.escapingSafe" escapingSafe
    , TestLabel "Plotting.dottedFieldName" dottedFieldName
    , TestLabel "Plotting.computedExpr" computedExpr
    , TestLabel "Plotting.chartHtmlIdsDiffer" chartHtmlIdsDiffer
    , TestLabel "Plotting.includeZeroChart" includeZeroChart
    , TestLabel "Plotting.includeZeroMergesWithLog" includeZeroMergesWithLog
    , TestLabel "Plotting.scatterFitsAxesByDefault" scatterFitsAxesByDefault
    , TestLabel "Plotting.lineFitsAxesByDefault" lineFitsAxesByDefault
    , TestLabel "Plotting.histogramBins" histogramBins
    , TestLabel "Plotting.typedParity" typedParity
    ]

props :: [Property]
props =
    [ prop_histogramCountsEveryValue
    , prop_histogramBoundariesStartBins
    ]
