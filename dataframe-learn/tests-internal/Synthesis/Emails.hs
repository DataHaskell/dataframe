{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Rules and grouping keys that separate generated e-mail addresses.
module Synthesis.Emails (tests) where

import qualified Data.Text as T
import Test.HUnit

import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)
import DataFrame.Internal.Expression (Expr (..), prettyPrint)
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Operations.Transformations (derive)
import DataFrame.Synthesis

-- | A deterministic stream of small numbers.
stream :: Int -> [Int]
stream = drop 1 . iterate (\s -> (s * 1103515245 + 12345) `mod` 2147483648)

pick :: [a] -> Int -> a
pick xs k = xs !! ((k `div` 65536) `mod` length xs)

names :: [T.Text]
names = ["ada", "bela", "chidi", "dana", "emeka", "farah", "goran", "hana"]

surnames :: [T.Text]
surnames = ["okafor", "lind", "moreau", "tanaka", "ruiz", "novak", "banda"]

-- | Organic addresses: a name, sometimes a surname or a two-digit year.
organic :: Int -> T.Text
organic k = case k `mod` 3 of
    0 -> pick names a <> "." <> pick surnames b <> "@corp.example"
    1 -> pick names a <> pick surnames b <> "@mail.example"
    _ -> pick names a <> T.pack (show (60 + b `mod` 39)) <> "@mail.example"
  where
    (a, b) = case stream (k + 1) of
        (x : y : _) -> (x, y)
        _ -> (0, 0)

-- | One inbox behind many addresses: dots in the stem and a random tag.
dotted :: Int -> T.Text
dotted k = T.intercalate "." pieces <> "+" <> tag <> "@mail.example"
  where
    (r0, rest) = case stream (k + 7) of
        (x : xs) -> (x, xs)
        [] -> (0, [])
    stem = "buildbot42"
    cut = 1 + pick [1 .. 8 :: Int] r0
    pieces = [T.take cut stem, T.drop cut stem]
    tag = T.pack [pick ['a' .. 'z'] r | r <- take 8 rest]

-- | Throwaway inboxes: ten random letters and digits.
random10 :: Int -> T.Text
random10 k = T.pack [pick alnum r | r <- take 10 (stream (k + 3))] <> "@drop.test"
  where
    alnum = ['a' .. 'z'] ++ ['0' .. '9']

frame :: [Int] -> DataFrame
frame ks =
    fromColumns
        [ ("email", DI.fromList (map fst rows))
        , ("generated", DI.fromList (map snd rows))
        ]
  where
    rows =
        [(organic k, False) | k <- ks]
            ++ [(dotted k, True) | k <- ks]
            ++ [(random10 k, True) | k <- ks]

train, heldOut :: DataFrame
train = frame [0 .. 199]
heldOut = frame [1000 .. 1199]

config :: RuleConfig
config = defaultRuleConfig{rcMinSupport = 10}

search :: SynthesisConfig
search = defaultSynthesisConfig{scMaxSize = 6}

hits :: Expr Bool -> DataFrame -> [(Bool, Bool)]
hits rule df =
    zip
        (columnAsList (Col @Bool "__hit") (derive "__hit" rule df))
        (columnAsList (Col @Bool "generated") df)

-- | The learned rule flags held-out farm rows and spares organic ones.
detectsHeldOutFarms :: Test
detectsHeldOutFarms = TestLabel "flags unseen rows of known farms" . TestCase $ do
    let rules = synthesizeRules config search emails ["email"] (Col "generated") train
        scored = hits (rsExpr rules) heldOut
        caught = length [() | (True, True) <- scored]
        wrong = length [() | (True, False) <- scored]
        shown = prettyPrint (rsExpr rules)
    assertBool ("no clauses in " ++ shown) (not (null (rsClauses rules)))
    assertBool ("recall " ++ show caught ++ "/400 for " ++ shown) (caught >= 380)
    assertBool ("false positives " ++ show wrong ++ " for " ++ shown) (wrong <= 4)

-- | With only shape literals the rule names no stem or domain.
structureOnlyRule :: Test
structureOnlyRule = TestLabel "structure-only rule" . TestCase $ do
    let rules =
            synthesizeRules
                config{rcLiterals = ShapeLiterals}
                search
                emails
                ["email"]
                (Col "generated")
                train
        shown = T.pack (prettyPrint (rsExpr rules))
    assertBool "covers most farm rows" (rsTruePositives rules >= 360)
    assertBool
        ("names an identity: " ++ T.unpack shown)
        (not (any (`T.isInfixOf` shown) ["buildbot", "drop.test", "mail.example"]))

-- | The best grouping key maps every dotted variant to one value.
keyCollapsesDottedInbox :: Test
keyCollapsesDottedInbox = TestLabel "key collapses dotted inbox" . TestCase $ do
    let keys = synthesizeKey config search emails ["email"] 20 (Col "generated") train
    case keys of
        [] -> assertFailure "no grouping key found"
        (best : _) -> do
            let variants = fromColumns [("email", DI.fromList (map dotted [5000 .. 5019]))]
                values =
                    columnAsList
                        (Col @T.Text "__key")
                        (derive "__key" (gkExpr best) variants)
            assertBool "flags at least the dotted farm" (gkPositivesFlagged best >= 200)
            assertEqual
                (prettyPrint (gkExpr best))
                1
                (length (foldr (\v acc -> if v `elem` acc then acc else v : acc) [] values))

tests :: [Test]
tests = [detectsHeldOutFarms, structureOnlyRule, keyCollapsesDottedInbox]
