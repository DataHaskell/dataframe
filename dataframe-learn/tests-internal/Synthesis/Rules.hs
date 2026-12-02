{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | What a learned rule set promises, whatever the data looks like.
module Synthesis.Rules (tests) where

import Control.Exception (SomeException, evaluate, try)
import Data.Maybe (isJust)
import qualified Data.Text as T
import Test.HUnit

import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)
import DataFrame.Internal.Expression (Expr (..), getColumns, prettyPrint)
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Operations.Transformations (derive)
import DataFrame.Synthesis

-- | A deterministic stream of small numbers.
stream :: Int -> [Int]
stream = drop 1 . iterate (\s -> (s * 1103515245 + 12345) `mod` 2147483648)

pick :: [a] -> Int -> a
pick xs k = xs !! ((k `div` 65536) `mod` length xs)

rowCount :: Int
rowCount = 600

-- | One row: a code, a note that is sometimes missing, a group, a weight.
data Row = Row
    { rCode :: T.Text
    , rNote :: Maybe T.Text
    , rGroup :: T.Text
    , rUrgent :: Bool
    , rDashed :: Bool
    }

rowAt :: Int -> Row
rowAt i = Row code note grp urgent dashed
  where
    (a, b, c) = case stream (i * 31 + 7) of
        (x : y : z : _) -> (x, y, z)
        _ -> (0, 0, 0)
    dashed = even i
    urgent = i `mod` 3 == 0
    digits4 = T.justifyRight 4 '0' (T.pack (show (a `mod` 10000)))
    stem = T.pack [pick ['a' .. 'z'] r | r <- take 2 (stream (b + 1))]
    code = if dashed then stem <> "-" <> digits4 else stem <> digits4 <> "x"
    grp = "g" <> T.pack (show (i `mod` 12))
    body = pick ["call back", "send form", "check stock"] c
    note
        | b `mod` 10 < 3 = Nothing
        | urgent = Just ("URGENT " <> body)
        | otherwise = Just body

rows :: [Row]
rows = map rowAt [0 .. rowCount - 1]

frameWith :: [Bool] -> DataFrame
frameWith labels =
    fromColumns
        [ ("code", DI.fromList (map rCode rows))
        , ("note", DI.fromList (map rNote rows))
        , ("group", DI.fromList (map rGroup rows))
        ,
            ( "weight"
            , DI.fromList [fromIntegral i / 7 :: Double | i <- [0 .. rowCount - 1]]
            )
        , ("label", DI.fromList labels)
        ]

-- | The label follows the code's punctuation.
byCode :: DataFrame
byCode = frameWith (map rDashed rows)

-- | The label follows a word in the nullable note.
byNote :: DataFrame
byNote = frameWith [rUrgent r && isJust (rNote r) | r <- rows]

-- | The label ignores every column.
byNothing :: DataFrame
byNothing = frameWith [pick [True, False] r | r <- take rowCount (stream 99)]

label :: Expr Bool
label = Col "label"

learn :: RuleConfig -> [T.Text] -> DataFrame -> RuleSet
learn rc inputs = synthesizeRules rc defaultSynthesisConfig emails inputs label

flags :: Expr Bool -> DataFrame -> [Bool]
flags rule df = columnAsList (Col @Bool "__hit") (derive "__hit" rule df)

-- | The returned program flags exactly the rows the counts describe.
countsMatchProgram :: String -> RuleConfig -> [T.Text] -> DataFrame -> Test
countsMatchProgram name rc inputs df = TestLabel name . TestCase $ do
    let rules = learn rc inputs df
        scored = zip (flags (rsExpr rules) df) (columnAsList (Col @Bool "label") df)
        shown = prettyPrint (rsExpr rules)
    assertBool ("no clauses for " ++ name) (not (null (rsClauses rules)))
    assertEqual ("true positives of " ++ shown) (rsTruePositives rules) $
        length [() | (True, True) <- scored]
    assertEqual ("false positives of " ++ shown) (rsFalsePositives rules) $
        length [() | (True, False) <- scored]

-- | A clause is false wherever a nullable column it reads has no value.
silentOnMissing :: Test
silentOnMissing = TestLabel "clauses are false on missing values" . TestCase $ do
    let rules = learn defaultRuleConfig ["code", "note"] byNote
        readsNote c = "note" `elem` getColumns (clExpr c)
        noteClauses = filter readsNote (rsClauses rules)
    assertBool "expected a clause over the note" (not (null noteClauses))
    assertBool
        ("the printed rule shows the default: " ++ prettyPrint (rsExpr rules))
        ("fromMaybe \"\"" `T.isInfixOf` T.pack (prettyPrint (rsExpr rules)))
    mapM_
        ( \c ->
            assertEqual
                (prettyPrint (clExpr c))
                []
                [() | (True, Nothing) <- zip (flags (clExpr c) byNote) (map rNote rows)]
        )
        noteClauses

noiseGivesNothing :: Test
noiseGivesNothing = TestLabel "labels without signal give no clauses" . TestCase $ do
    let rules = learn defaultRuleConfig ["code", "note"] byNothing
    assertEqual (prettyPrint (rsExpr rules)) 0 (length (rsClauses rules))

unusedInputsAreNamed :: Test
unusedInputsAreNamed = TestLabel "unused inputs are reported" . TestCase $ do
    let rules = learn defaultRuleConfig ["code", "absent", "weight"] byCode
    assertEqual "inputs nothing could read" ["absent", "weight"] $
        map fst (rsUnusedInputs rules)

validationIsReported :: Test
validationIsReported = TestLabel "validation kind is reported" . TestCase $ do
    let grouped = defaultRuleConfig{rcGroupBy = Just (Col "group")}
        tiny =
            fromColumns
                [ ("code", DI.fromList ["a-1" :: T.Text, "b2", "c-3", "d4"])
                , ("label", DI.fromList [True, False, True, False])
                ]
    assertEqual "group key" ByGroup (rsValidation (learn grouped ["code"] byCode))
    assertEqual
        "no group key"
        ByRow
        (rsValidation (learn defaultRuleConfig ["code"] byCode))
    assertEqual "too few rows" NotValidated $
        rsValidation (learn defaultRuleConfig{rcMinSupport = 1} ["code"] tiny)

-- | A target that is not Bool is an error, never an empty rule.
badTargetFails :: Test
badTargetFails = TestLabel "non-Bool target is an error" . TestCase $ do
    let wrong =
            synthesizeRules
                defaultRuleConfig
                defaultSynthesisConfig
                emails
                ["code"]
                (Col "code")
                byCode
    result <- try (evaluate (length (rsClauses wrong)))
    case result of
        Left (_ :: SomeException) -> pure ()
        Right n -> assertFailure ("returned " ++ show n ++ " clauses")

tests :: [Test]
tests =
    [ countsMatchProgram
        "counts match, plain column"
        defaultRuleConfig
        ["code"]
        byCode
    , countsMatchProgram
        "counts match, nullable column"
        defaultRuleConfig
        ["code", "note"]
        byNote
    , countsMatchProgram
        "counts match, group key"
        defaultRuleConfig{rcGroupBy = Just (Col "group")}
        ["code", "note"]
        byNote
    , silentOnMissing
    , noiseGivesNothing
    , unusedInputsAreNamed
    , validationIsReported
    , badTargetFails
    ]
