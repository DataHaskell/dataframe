{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Text rule problems with a known answer, scored on unseen groups.
module Learn.TextRules (
    Problem (..),
    Transfer (..),
    problems,
    score,
    passes,
    tests,
) where

import qualified Data.Text as T
import qualified DataFrame as D
import DataFrame.Synthesis

import Test.HUnit

-- | A labelled table generator; rows of one group share a group key.
data Problem = Problem
    { pName :: String
    , pInputs :: [T.Text]
    , pFrame :: [Int] -> D.DataFrame
    -- ^ The rows of the given groups, with a @label@ column.
    , pGroupKeys :: [Int] -> [T.Text]
    -- ^ Texts that identify those groups; a general rule names none.
    , pExpectClauses :: Bool
    -- ^ False for the control whose labels carry no signal.
    }

-- | How a learned rule did on groups it never saw.
data Transfer = Transfer
    { tfRule :: String
    , tfClauses :: Int
    , tfTrainRecall :: Double
    , tfUnseenRecall :: Double
    , tfUnseenFalsePositives :: Int
    , tfUnseenNegatives :: Int
    , tfNamesGroup :: Bool
    }
    deriving (Show)

trainGroups, unseenGroups :: [Int]
trainGroups = [0 .. 19]
unseenGroups = [100 .. 119]

rowsPerGroup :: Int
rowsPerGroup = 40

-- | A deterministic stream of small numbers.
stream :: Int -> [Int]
stream = drop 1 . iterate (\s -> (s * 1103515245 + 12345) `mod` 2147483648)

pick :: [a] -> Int -> a
pick xs k = xs !! ((k `div` 65536) `mod` length xs)

-- | Four random numbers for row @i@ of group @g@ in problem @salt@.
draws :: Int -> Int -> Int -> (Int, Int, Int, Int)
draws salt g i = case stream (salt * 7919 + g * 104729 + i * 31 + 1) of
    (a : b : c : d : _) -> (a, b, c, d)
    _ -> (0, 0, 0, 0)

digitsOf :: Int -> Int -> T.Text
digitsOf width k = T.justifyRight width '0' (T.pack (show (k `mod` (10 ^ width))))

lettersOf :: [Char] -> Int -> Int -> T.Text
lettersOf alphabet len seed = T.pack [pick alphabet r | r <- take len (stream seed)]

-- | Every row index of the given groups.
cells :: [Int] -> [(Int, Int)]
cells groups = [(g, i) | g <- groups, i <- [0 .. rowsPerGroup - 1]]

-- | A frame of text columns and a label.
table :: [(T.Text, [T.Text])] -> [Bool] -> D.DataFrame
table cols labels =
    D.fromColumns
        ( [(name, D.fromList vals) | (name, vals) <- cols]
            ++ [("label", D.fromList labels)]
        )

-- | Vendor stock codes @AB-1234-X@ among other identifiers.
productCodes :: Problem
productCodes = Problem "product codes" ["code"] frame keys True
  where
    vendor g = lettersOf ['A' .. 'Z'] 2 (g + 11)
    keys = map vendor
    frame groups = table [("code", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i)
        | even i =
            (vendor g <> "-" <> digitsOf 4 a <> "-" <> lettersOf ['A' .. 'Z'] 1 b, True)
        | i `mod` 4 == 1 = (digitsOf 4 a <> "-" <> vendor g <> "-" <> check, False)
        | otherwise =
            (vendor g <> check <> "-" <> digitsOf 2 a <> "-" <> digitsOf 2 b, False)
      where
        (a, b, _, _) = draws 1 g i
        check = lettersOf ['A' .. 'Z'] 1 b

-- | Codes with the same punctuation; only the field widths differ.
fixedWidths :: Problem
fixedWidths = Problem "fixed-width fields" ["code"] frame keys True
  where
    vendor g = lettersOf ['A' .. 'Z'] 2 (g + 61)
    keys = map vendor
    frame groups = table [("code", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i)
        | even i = (vendor g <> "-" <> digitsOf 4 a <> "-" <> check, True)
        | i `mod` 4 == 1 =
            (vendor g <> check <> "-" <> digitsOf 3 a <> "-" <> check, False)
        | otherwise =
            (T.take 1 (vendor g) <> "-" <> digitsOf 5 a <> "-" <> check, False)
      where
        (a, b, _, _) = draws 10 g i
        check = lettersOf ['A' .. 'Z'] 1 b

-- | Tab-delimited log lines; errors are flagged, whatever the host.
logLines :: Problem
logLines = Problem "log lines" ["line"] frame keys True
  where
    host g = "host" <> digitsOf 3 (g * 7 + 3)
    keys = map host
    frame groups = table [("line", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i) =
        ( T.intercalate "\t" [stamp, level, host g, message]
        , level == "ERROR"
        )
      where
        (a, b, c, _) = draws 2 g i
        stamp = "2026-01-" <> digitsOf 2 (1 + a `mod` 28)
        level = pick ["INFO", "INFO", "WARN", "ERROR", "DEBUG"] b
        message =
            pick ["disk check", "user login", "cache miss", "job done"] c
                <> " "
                <> digitsOf 3 a

-- | Postal addresses; post-office boxes are flagged, whatever the town.
addresses :: Problem
addresses = Problem "postal addresses" ["address"] frame keys True
  where
    town g = "Town" <> lettersOf ['a' .. 'z'] 5 (g + 5)
    keys = map town
    frame groups = table [("address", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i)
        | i `mod` 3 == 0 = ("PO Box " <> digitsOf 3 a <> ", " <> town g, True)
        | otherwise =
            ( T.pack (show (1 + a `mod` 180))
                <> " "
                <> pick ["Oak", "Main", "Hill", "Lake", "Box"] b
                <> " "
                <> pick ["St", "Rd", "Ave"] c
                <> ", "
                <> town g
            , False
            )
      where
        (a, b, c, _) = draws 3 g i

-- | Support tickets; any mention of a refund is flagged.
freeText :: Problem
freeText = Problem "free-text keyword" ["ticket"] frame keys True
  where
    customer g = "cust" <> lettersOf ['a' .. 'z'] 6 (g + 17)
    keys = map customer
    frame groups = table [("ticket", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i) = (T.unwords (before ++ middle ++ after), wantsRefund)
      where
        (a, b, c, d) = draws 4 g i
        wantsRefund = i `mod` 3 == 0
        filler = ["the", "order", "arrived", "late", "please", "advise", "thanks"]
        before = customer g : [pick filler r | r <- take (1 + a `mod` 4) (stream b)]
        middle = if wantsRefund then ["refund"] else [pick ["invoice", "update"] c]
        after = [pick filler r | r <- take (d `mod` 4) (stream c)]

-- | Names in several scripts; "Family, Given" order is flagged.
names :: Problem
names = Problem "non-ASCII names" ["name"] frame keys True
  where
    families = ["Иванов", "Παππάς", "Müller", "Nguyễn", "Åberg", "Çelik", "Łuczak"]
    givens =
        ["Анна", "Александра", "Ελένη", "Κωνσταντίνος", "Jürgen", "Thảo", "Zoë"]
    family g = pick families (g * 65536) <> lettersOf ['a' .. 'z'] 3 (g + 23)
    keys = map family
    frame groups = table [("name", map fst rows)] (map snd rows)
      where
        rows = map row (cells groups)
    row (g, i)
        | even i = (family g <> ", " <> given, True)
        | otherwise = (given <> " " <> family g, False)
      where
        (a, _, _, _) = draws 5 g i
        given = pick givens a

-- | A note that is missing equally often in both classes.
nullableNote :: Problem
nullableNote = Problem "nullable column" ["ref", "note"] frame keys True
  where
    desk g = "desk" <> digitsOf 3 (g * 13 + 1)
    keys = map desk
    frame groups =
        D.fromColumns
            [ ("ref", D.fromList [r | (r, _, _) <- rows])
            , ("note", D.fromList [n | (_, n, _) <- rows])
            , ("label", D.fromList [l | (_, _, l) <- rows])
            ]
      where
        rows = map row (cells groups)
    row :: (Int, Int) -> (T.Text, Maybe T.Text, Bool)
    row (g, i) = (desk g <> "-" <> digitsOf 4 a, note, urgent && not missing)
      where
        (a, b, c, _) = draws 6 g i
        urgent = i `mod` 3 == 0
        missing = b `mod` 10 < 3
        body = pick ["call back", "send form", "check stock"] c
        note
            | missing = Nothing
            | urgent = Just ("URGENT " <> body)
            | otherwise = Just body

-- | An account id built from the owner's handle, or from someone else's.
derivedColumn :: Problem
derivedColumn = Problem "two-column derivation" ["handle", "account"] frame keys True
  where
    team g = lettersOf ['a' .. 'z'] 4 (g + 41)
    keys = map team
    frame groups =
        table
            [("handle", [h | (h, _, _) <- rows]), ("account", [a | (_, a, _) <- rows])]
            [l | (_, _, l) <- rows]
      where
        rows = map row (cells groups)
    row (g, i) = (handle, account, own)
      where
        (a, b, c, _) = draws 7 g i
        own = even i
        handle = team g <> lettersOf ['a' .. 'z'] 5 a
        other = team g <> lettersOf ['a' .. 'z'] 5 (b + 1)
        account = (if own then handle else other) <> "-" <> digitsOf 4 c

-- | A five-value status where naming the value is the right answer.
categorical :: Problem
categorical = Problem "five-value category" ["status", "owner"] frame keys True
  where
    owner g = "owner" <> digitsOf 3 (g * 3 + 2)
    keys = map owner
    frame groups =
        table
            [("status", [s | (s, _, _) <- rows]), ("owner", [o | (_, o, _) <- rows])]
            [l | (_, _, l) <- rows]
      where
        rows = map row (cells groups)
    row (g, i) = (status, owner g, status == "void")
      where
        (a, _, _, _) = draws 8 g i
        status = pick ["new", "open", "held", "closed", "void"] a

-- | Product codes with labels that ignore the code: nothing to learn.
shuffled :: Problem
shuffled = Problem "shuffled labels" ["code"] frame (pGroupKeys productCodes) False
  where
    frame groups =
        table
            [("code", D.columnAsList (D.col @T.Text "code") (pFrame productCodes groups))]
            [even b | (g, i) <- cells groups, let (_, b, _, _) = draws 9 g i]

problems :: [Problem]
problems =
    [ productCodes
    , fixedWidths
    , logLines
    , addresses
    , freeText
    , names
    , nullableNote
    , derivedColumn
    , categorical
    , shuffled
    ]

-- | Learn on the training groups, score on unseen ones; @group@ is no input.
score :: RuleConfig -> SynthesisConfig -> Grammar -> Problem -> Transfer
score rc cfg grammar p =
    Transfer
        { tfRule = shown
        , tfClauses = length (rsClauses rules)
        , tfTrainRecall = ratio (rsTruePositives rules) (rsPositives rules)
        , tfUnseenRecall = ratio caught positives
        , tfUnseenFalsePositives = wrong
        , tfUnseenNegatives = negatives
        , tfNamesGroup = any (`T.isInfixOf` T.pack shown) (pGroupKeys p trainGroups)
        }
  where
    label = D.col @Bool "label"
    grouped gs = D.insert "group" [T.pack (show g) | (g, _) <- cells gs] (pFrame p gs)
    rules = synthesizeRules rc cfg grammar (pInputs p) label (grouped trainGroups)
    shown = D.prettyPrint (rsExpr rules)
    unseen = grouped unseenGroups
    hits = D.columnAsList (D.col @Bool "__hit") (D.derive "__hit" (rsExpr rules) unseen)
    truth = D.columnAsList label unseen
    count f = length (filter f (zip hits truth))
    caught = count (== (True, True))
    wrong = count (== (True, False))
    positives = count snd
    negatives = count (not . snd)
    ratio a b = if b == 0 then 0 else fromIntegral a / fromIntegral b

-- | The bar every problem must clear; the control must return nothing.
passes :: RuleConfig -> Problem -> Transfer -> Bool
passes rc p s
    | not (pExpectClauses p) = tfClauses s == 0
    | otherwise =
        tfUnseenRecall s >= 0.9
            && fromIntegral (tfUnseenFalsePositives s) <= allowed
            && not (tfNamesGroup s)
  where
    allowed =
        2 * rcMaxFalsePositiveRate rc * fromIntegral (tfUnseenNegatives s) :: Double

-- | Every problem, with and without telling the learner what a group is.
tests :: [Test]
tests =
    [ solves "shapes" keyed shapes defaultSynthesisConfig key p
    | p <- problems
    , (keyed, key) <- [("", Nothing), (" (group key)", Just (D.col @T.Text "group"))]
    ]
        -- The wider grammar needs a search bound to stay quick.
        ++ [solves "strings" "" strings bounded Nothing p | p <- problems]
  where
    bounded = defaultSynthesisConfig{scMaxSize = 7, scMaxEvaluations = 5000}
    solves gn keyed grammar search key p =
        let name = gn ++ ": " ++ pName p ++ keyed
            rc = defaultRuleConfig{rcGroupBy = key}
         in TestLabel name . TestCase $ do
                let s = score rc search grammar p
                assertBool (name ++ ": " ++ show s) (passes rc p s)
