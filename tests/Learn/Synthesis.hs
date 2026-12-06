{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Synthesis on small formulas and on the real datasets under @data/@.
module Learn.Synthesis (tests) where

import qualified Data.Text as T
import qualified DataFrame as D
import DataFrame.Synthesis

import Test.HUnit

quad :: D.DataFrame
quad =
    D.fromColumns
        [ ("x", D.fromList xs)
        , ("y", D.fromList (map (\x -> x * x) xs))
        ]
  where
    xs = map fromIntegral [1 .. 12 :: Int] :: [Double]

ratio :: D.DataFrame
ratio =
    D.fromColumns
        [ ("a", D.fromList ([2, 6, 12, 20, 30, 42] :: [Double]))
        , ("b", D.fromList ([1, 2, 3, 4, 5, 6] :: [Double]))
        , ("y", D.fromList ([2, 3, 4, 5, 6, 7] :: [Double]))
        ]

-- | 12 features over 3000 rows: search runs on a sample, scores on all rows.
wide :: D.DataFrame
wide =
    D.fromColumns
        ( ("y", D.fromList (map (\i -> fromIntegral (i `mod` 7) :: Double) idx))
            : [ ( "f" <> T.pack (show c)
                , D.fromList (map (\i -> fromIntegral ((i * c) `mod` 13) :: Double) idx)
                )
              | c <- [1 .. 12 :: Int]
              ]
        )
  where
    idx = [0 .. 2999 :: Int]

solved :: String -> Outcome p -> IO (Candidate p)
solved name out = case out of
    Solved c _ -> pure c
    _ -> assertFailure (name ++ ": expected a solved outcome")

evalText :: D.DataFrame -> D.Expr T.Text -> [T.Text]
evalText df e = D.columnAsList (D.col @T.Text "__out") (D.derive "__out" e df)

-- | Pearson r^2: the fitted feature tracks x * x.
recoversQuadratic :: Test
recoversQuadratic = TestCase $ do
    let m = fit defaultSynthesisConfig (D.col @Double "y") quad
    assertBool ("quadratic r2 = " ++ show (smScore m)) (smScore m > 0.999)

-- | MSE: the best formula reproduces the target, so -MSE is ~0.
exactRecoveryMSE :: Test
exactRecoveryMSE = TestCase $ do
    c <-
        solved "mse" $
            synthesize
                defaultSynthesisConfig
                symbolicRegression
                (fittingFormula (D.col "y") quad)
    case candVerdict c of
        Score s -> assertBool ("exact -mse = " ++ show s) (s > -1.0e-6)
        v -> assertFailure ("expected a score, got " ++ show v)

-- | Division is enumerated: a / b is recovered.
recoversRatio :: Test
recoversRatio = TestCase $ do
    let m = fit defaultSynthesisConfig (D.col @Double "y") ratio
    assertBool ("ratio r2 = " ++ show (smScore m)) (smScore m > 0.999)

-- | Columns differing only in sign pattern are both kept: a * b is found.
recoversInteraction :: Test
recoversInteraction = TestCase $ do
    let as = [-1, -1, 1, 1, -2, 2, -2, 2] :: [Double]
        bs = [-1, 1, -1, 1, -2, -2, 2, 2] :: [Double]
        df =
            D.fromColumns
                [ ("a", D.fromList as)
                , ("b", D.fromList bs)
                , ("y", D.fromList (zipWith (*) as bs))
                ]
        m = fit defaultSynthesisConfig (D.col @Double "y") df
    assertEqual "discovered feature" "a * b" (D.prettyPrint (smBest m))

-- | Ranked candidates are distinct expressions.
distinctFeatures :: Test
distinctFeatures = TestCase $ do
    let m = fit defaultSynthesisConfig (D.col @Double "y") quad
        names = map (D.prettyPrint . candProgram) (smCandidates m)
    assertBool "more than one candidate" (length names > 1)
    assertBool "candidates are distinct" (length names == length (dedup names))
  where
    dedup = foldr (\x acc -> if x `elem` acc then acc else x : acc) []

-- | Same config and data give the same best expression.
deterministic :: Test
deterministic = TestCase $ do
    let a = fit defaultSynthesisConfig (D.col @Double "y") quad
        b = fit defaultSynthesisConfig (D.col @Double "y") quad
    assertEqual
        "same best expression"
        (D.prettyPrint (smBest a))
        (D.prettyPrint (smBest b))

-- | A frame larger than the search sample still returns a scored model.
handlesWideFrame :: Test
handlesWideFrame = TestCase $ do
    let m = fit defaultSynthesisConfig{scMaxSize = 3} (D.col @Double "y") wide
    assertBool "a size-3 search over the wide frame scores" (smScore m >= 0)

-- | Above the sample size the smallest exact formula still wins.
sampledSearchStaysParsimonious :: Test
sampledSearchStaysParsimonious = TestCase $ do
    let rows = [0 .. 2999 :: Int]
        as = map (\i -> fromIntegral ((i * 37) `mod` 101) / 10) rows :: [Double]
        bs = map (\i -> fromIntegral ((i * 53) `mod` 89) / 7) rows :: [Double]
        ys = zipWith (\a b -> 2 * a * b + 1) as bs
        df =
            D.fromColumns [("a", D.fromList as), ("b", D.fromList bs), ("y", D.fromList ys)]
        config = defaultSynthesisConfig{scMaxSize = 5}
    c <-
        solved
            "sampled"
            (synthesize config symbolicRegression (fittingFormula (D.col "y") df))
    let got = D.columnAsList (D.col @Double "__o") (D.derive "__o" (candProgram c) df)
        mse = sum (zipWith (\g y -> (g - y) * (g - y)) got ys) / 3000
    assertBool (D.prettyPrint (candProgram c) ++ " mse " ++ show mse) (mse < 1e-9)
    assertBool
        (D.prettyPrint (candProgram c) ++ " has cost " ++ show (candCost c))
        (candCost c <= 7)

-- | Chipotle: three labelled prices give a program right on all 4,622 rows.
chipotlePrices :: Test
chipotlePrices = TestCase $ do
    chipotle <- D.readTsv "tests/data/chipotle.tsv"
    let labelled =
            D.fromColumns
                [ ("item_price", D.fromList ["$2.39 ", "$3.39 ", "$16.98 " :: T.Text])
                , ("out", D.fromList [239, 339, 1698 :: Int])
                ]
    c <-
        solved "price" $
            synthesize defaultSynthesisConfig strings (examples (D.col @Int "out") labelled)
    let prices = D.columnAsList (D.col @T.Text "item_price") chipotle
        cents = D.columnAsList (D.col @Int "__c") (D.derive "__c" (candProgram c) chipotle)
        want = map (read . T.unpack . T.filter (`elem` ['0' .. '9'])) prices
    assertEqual (D.prettyPrint (candProgram c)) want cents

-- | Chipotle: unwrap a bracketed choice description from two examples.
chipotleBrackets :: Test
chipotleBrackets = TestCase $ do
    let labelled =
            D.fromColumns
                [ ("s", D.fromList ["[Clementine]", "[Dr. Pepper]" :: T.Text])
                , ("out", D.fromList ["Clementine", "Dr. Pepper" :: T.Text])
                ]
        held = D.fromColumns [("s", D.fromList ["[Apple]", "[Diet Coke]" :: T.Text])]
    c <-
        solved "brackets" $
            synthesize
                defaultSynthesisConfig
                strings
                (examples (D.col @T.Text "out") labelled)
    assertEqual
        (D.prettyPrint (candProgram c))
        ["Apple", "Diet Coke"]
        (evalText held (candProgram c))

-- | Titanic: honorific extraction from three names, checked on other rows.
titanicHonorific :: Test
titanicHonorific = TestCase $ do
    let labelled =
            D.fromColumns
                [
                    ( "Name"
                    , D.fromList
                        [ "Braund, Mr. Owen Harris"
                        , "Cumings, Mrs. John Bradley (Florence Briggs Thayer)"
                        , "Heikkinen, Miss. Laina" :: T.Text
                        ]
                    )
                , ("out", D.fromList ["Mr", "Mrs", "Miss" :: T.Text])
                ]
        held =
            D.fromColumns
                [
                    ( "Name"
                    , D.fromList
                        [ "Allen, Mr. William Henry"
                        , "Palsson, Master. Gosta Leonard"
                        , "Nasser, Mrs. Nicholas (Adele Achem)" :: T.Text
                        ]
                    )
                ]
    c <-
        solved "honorific" $
            synthesize
                defaultSynthesisConfig
                strings
                (examples (D.col @T.Text "out") labelled)
    assertEqual
        (D.prettyPrint (candProgram c))
        ["Mr", "Master", "Mrs"]
        (evalText held (candProgram c))

-- | Housing: auditing a plausible rule returns the rows that break it.
housingAudit :: Test
housingAudit = TestCase $ do
    housing <- D.readCsv "tests/data/housing.csv"
    let rule (_ :: D.Expr Bool) =
            D.col @Double "population" D..>=. D.col @Double "households"
        spec = checkedOn (Rows housing) (satisfying rule)
    case verify defaultSynthesisConfig spec (D.lit True) of
        Refuted rows -> do
            let pop = D.columnAsList (D.col @Double "population") rows
                hh = D.columnAsList (D.col @Double "households") rows
            assertBool "counterexample rows returned" (not (null pop))
            assertBool "every returned row breaks the rule" (and (zipWith (<) pop hh))
        v -> assertFailure ("expected Refuted, got " ++ show v)

-- | Housing: every discovered invariant holds on every row.
housingInvariants :: Test
housingInvariants = TestCase $ do
    housing <- D.readCsv "tests/data/housing.csv"
    let cols = D.select ["total_rooms", "households", "population"] housing
        laws = discoverInvariants defaultSynthesisConfig (comparisons @Double) cols
        holds :: D.Expr Bool -> Bool
        holds law = and (D.columnAsList (D.col @Bool "__l") (D.derive "__l" law cols))
    assertBool "at least one invariant" (not (null laws))
    assertBool "invariants hold on all rows" (all (holds . candProgram) laws)

-- | Employees: department then salary, inferred from five row preferences.
employeeSortKey :: Test
employeeSortKey = TestCase $ do
    employees <- D.readCsv "tests/data/employees.csv"
    let prefs = [(5, 0), (0, 2), (2, 3), (3, 4), (4, 1)]
    c <-
        solved
            "sort key"
            (synthesizeSortKey defaultSynthesisConfig mempty employees prefs)
    assertEqual
        (show (candProgram c))
        ["Frank", "Alice", "Carol", "Dave", "Eve", "Bob"]
        ( D.columnAsList
            (D.col @T.Text "name")
            (sortByKey (candProgram c) employees)
        )

tests :: [Test]
tests =
    [ recoversQuadratic
    , exactRecoveryMSE
    , recoversRatio
    , recoversInteraction
    , distinctFeatures
    , deterministic
    , handlesWideFrame
    , sampledSearchStaysParsimonious
    , chipotlePrices
    , chipotleBrackets
    , titanicHonorific
    , housingAudit
    , housingInvariants
    , employeeSortKey
    ]
