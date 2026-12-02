{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}

-- | Readable Boolean rules and grouping keys learned from labelled rows.
module DataFrame.Synthesis.Engine.Rules (
    RuleConfig (..),
    LiteralPolicy (..),
    Unverified (..),
    Validation (..),
    defaultRuleConfig,
    Clause (..),
    RuleSet (..),
    RuleLimits (..),
    defaultRuleLimits,
    synthesizeRulesImpl,
    synthesizeRulesWith,
    Atom (..),
    Features (..),
    buildFeatures,
    evalOrThrow,
    GroupKey (..),
    synthesizeKeyImpl,
) where

import Control.Exception (throw)
import Data.Bits (complement, popCount, setBit, shiftR, xor, (.&.), (.|.))
import Data.Char (isAlphaNum, ord)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, isJust, listToMaybe, mapMaybe)
import Data.Ord (Down (..), comparing)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)

import DataFrame.Expression.Operators ((.&&.), (.<=.), (.==.), (.>=.), (.||.))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (
    Column,
    Columnable,
    TypedColumn (..),
    fromList,
    toVector,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    dataframeDimensions,
    getColumn,
    insertColumn,
 )
import DataFrame.Internal.Expression (
    Expr (..),
    OpRef (..),
    SomeExpr (..),
    UnOpId (..),
    UnaryOp (..),
    getColumns,
    substituteColumns,
 )
import DataFrame.Internal.Interpreter (interpret)
import DataFrame.Operations.Subset (selectRows)
import DataFrame.Synthesis.Engine.Enumerate (
    EnumResult (..),
    buildSeedContext,
    enumerateBank,
    lookupEntries,
 )
import DataFrame.Synthesis.Engine.Shared (Shared, evalShared, newShared)
import DataFrame.Synthesis.Engine.Types (
    BankEntry (..),
    SynthesisConfig (..),
 )
import DataFrame.Synthesis.Internal.Grammar (Grammar)

-- | Which mined text values may appear as literals in a rule.
data LiteralPolicy
    = -- | Any frequent value of any derived text (stems, domains, shapes).
      AnyLiteral
    | -- | Only character-class shapes, which describe structure, not identity.
      ShapeLiterals
    | -- | No mined text literals.
      NoLiterals
    deriving (Eq, Show)

-- | What to do with clauses that too few negative rows can contradict.
data Unverified
    = -- | Leave them out of the rule and list them in 'rsUnverified'.
      RejectUnverified
    | -- | Use them; 'clEvaluableNegatives' shows how little checked them.
      AllowUnverified
    deriving (Eq, Show)

-- | How clauses were checked on rows they were not fitted on.
data Validation
    = -- | Held-out rows belong to groups the clause never saw.
      ByGroup
    | -- | Held-out rows are a random third; groups may sit on both sides.
      ByRow
    | -- | Too few rows to hold any out.
      NotValidated
    deriving (Eq, Show)

-- | Limits on the rules a search may return.
data RuleConfig = RuleConfig
    { rcMaxFalsePositiveRate :: !Double
    -- ^ Largest share of negative rows the whole rule may match.
    , rcMaxClauses :: !Int
    -- ^ Most clauses joined by @||@.
    , rcMaxConjuncts :: !Int
    -- ^ Most atoms joined by @&&@ inside a clause (1 or 2).
    , rcMinSupport :: !Int
    -- ^ Fewest not-yet-covered positives a clause must add.
    , rcLiterals :: !LiteralPolicy
    , rcUnverified :: !Unverified
    , rcPresenceAtoms :: !Bool
    -- ^ Whether "this nullable column has a value" may be a test.
    , rcGroupBy :: !(Maybe (Expr T.Text))
    -- ^ Rows with equal keys form a group; clauses must hold on unseen groups.
    }
    deriving (Show)

defaultRuleConfig :: RuleConfig
defaultRuleConfig =
    RuleConfig
        { rcMaxFalsePositiveRate = 0.01
        , rcMaxClauses = 8
        , rcMaxConjuncts = 2
        , rcMinSupport = 20
        , rcLiterals = AnyLiteral
        , rcUnverified = RejectUnverified
        , rcPresenceAtoms = False
        , rcGroupBy = Nothing
        }

-- | Search limits that are not part of the public configuration.
data RuleLimits = RuleLimits
    { rlSamplePerClass :: !Int
    -- ^ Rows of each label that features are enumerated on.
    , rlTextFeatures :: !Int
    , rlIntFeatures :: !Int
    , rlBoolFeatures :: !Int
    , rlLiteralsPerFeature :: !Int
    -- ^ Most frequent values of a text feature tried as literals.
    , rlBroadAtoms :: !Int
    -- ^ Imprecise atoms that are narrowed by a second conjunct.
    }
    deriving (Eq, Show)

defaultRuleLimits :: RuleLimits
defaultRuleLimits =
    RuleLimits
        { rlSamplePerClass = 256
        , rlTextFeatures = 160
        , rlIntFeatures = 80
        , rlBoolFeatures = 240
        , rlLiteralsPerFeature = 24
        , rlBroadAtoms = 32
        }

-- | One disjunct of a rule with the counts that justified it.
data Clause = Clause
    { clExpr :: !(Expr Bool)
    , clNewPositives :: !Int
    -- ^ Positives this clause covers that earlier clauses did not.
    , clNegatives :: !Int
    -- ^ Negatives this clause matches that earlier clauses did not.
    , clHeldOutPositives :: !Int
    -- ^ The same count on the rows the clause was not fitted on.
    , clHeldOutNegatives :: !Int
    , clEvaluableNegatives :: !Int
    -- ^ Negative rows with a value in every column the clause reads.
    }
    deriving (Show)

-- | A disjunction of clauses and its counts on the labelled rows.
data RuleSet = RuleSet
    { rsExpr :: !(Expr Bool)
    , rsClauses :: ![Clause]
    , rsTruePositives :: !Int
    , rsFalsePositives :: !Int
    , rsPositives :: !Int
    , rsNegatives :: !Int
    , rsValidation :: !Validation
    , rsHeldOutTruePositives :: !Int
    -- ^ The four counts again, on the held-out rows alone.
    , rsHeldOutFalsePositives :: !Int
    , rsHeldOutPositives :: !Int
    , rsHeldOutNegatives :: !Int
    , rsUnverified :: ![Clause]
    -- ^ Strong clauses left out because too few negatives could test them.
    , rsUnusedInputs :: ![(T.Text, T.Text)]
    -- ^ Input columns no clause could read, each with the reason.
    }
    deriving (Show)

-- | A text key whose large groups are mostly positive rows.
data GroupKey = GroupKey
    { gkExpr :: !(Expr T.Text)
    , gkMinGroup :: !Int
    , gkPositivesFlagged :: !Int
    , gkNegativesFlagged :: !Int
    , gkGroupsFlagged :: !Int
    -- ^ Fewer groups for the same coverage means a tighter collapse.
    }
    deriving (Show)

-- One bit per row, packed 64 to a word.
type Bits = VU.Vector Word64

packBits :: Int -> (Int -> Bool) -> Bits
packBits n test = VU.generate ((n + 63) `div` 64) word
  where
    word w = go (w * 64) (min n (w * 64 + 64)) 0 0
    go !i !end !b !acc
        | i >= end = acc
        | test i = go (i + 1) end (b + 1) (setBit acc b)
        | otherwise = go (i + 1) end (b + 1) acc
-- Inlined so each test compiles to a loop over its own column.
{-# INLINE packBits #-}

-- | For each of the distinct values, the rows holding it, in one pass.
equalityBits :: V.Vector T.Text -> [T.Text] -> [Bits]
equalityBits v values = [VU.slice (j * width) width table | j <- [0 .. count - 1]]
  where
    n = V.length v
    width = (n + 63) `div` 64
    count = length values
    slot = M.fromList (zip values [0 :: Int ..])
    table = VU.create $ do
        bits <- VUM.replicate (count * width) 0
        V.iforM_ v $ \i x -> case M.lookup x slot of
            Just j ->
                VUM.unsafeModify bits (`setBit` (i `mod` 64)) (j * width + i `div` 64)
            Nothing -> pure ()
        pure bits

-- Counting is the covering loop's inner step, so it never relies on fusion.
countBits :: Bits -> Int
countBits a = go 0 0
  where
    go !i !acc
        | i >= VU.length a = acc
        | otherwise = go (i + 1) (acc + popCount (VU.unsafeIndex a i))

countAnd :: Bits -> Bits -> Int
countAnd a b = go 0 0
  where
    n = min (VU.length a) (VU.length b)
    go !i !acc
        | i >= n = acc
        | otherwise =
            go (i + 1) (acc + popCount (VU.unsafeIndex a i .&. VU.unsafeIndex b i))

andBits, minusBits, orBits :: Bits -> Bits -> Bits
andBits = VU.zipWith (.&.)
minusBits = VU.zipWith (\x y -> x .&. complement y)
orBits = VU.zipWith (.|.)

testBit' :: Bits -> Int -> Bool
testBit' bits i = (bits VU.! (i `div` 64)) .&. setBit 0 (i `mod` 64) /= 0

-- | One test over the rows, false wherever a column it reads is missing.
data Atom = Atom
    { atExpr :: !(Expr Bool)
    , atCost :: !Int
    , atBits :: !Bits
    , atPresent :: !Bits
    -- ^ Rows with a value in every nullable column the test reads.
    , atGuards :: ![T.Text]
    -- ^ The nullable columns the test reads.
    }

-- Features enumerated on a row sample, each evaluated on every row.
data Features = Features
    { ftTexts :: ![(Expr T.Text, Int, V.Vector T.Text)]
    , ftInts :: ![(Expr Int, Int, V.Vector Int)]
    , ftBools :: ![(Expr Bool, Int, V.Vector Bool)]
    }

-- | The frame the search reads: nullable inputs filled, presence remembered.
data Prepared = Prepared
    { prFrame :: !DataFrame
    , prPresent :: !(M.Map T.Text Bits)
    , prRestore :: !(M.Map T.Text SomeExpr)
    -- ^ Each filled column as an expression over the caller's frame.
    , prGuards :: !(M.Map T.Text (Expr Bool))
    , prMissing :: ![(T.Text, T.Text)]
    }

prepareInputs :: [T.Text] -> DataFrame -> Prepared
prepareInputs inputs df =
    L.foldl' step (Prepared df M.empty M.empty M.empty []) inputs
  where
    n = fst (dataframeDimensions df)
    step p nm = case getColumn nm df of
        Nothing -> p{prMissing = (nm, "no such column") : prMissing p}
        Just col ->
            fromMaybe p . listToMaybe . catMaybes $
                [ fill @T.Text T.empty p nm col
                , fill @Int 0 p nm col
                , fill @Double 0 p nm col
                ]
    fill ::
        forall a.
        (Columnable a, Columnable (Maybe a)) =>
        a -> Prepared -> T.Text -> Column -> Maybe Prepared
    fill d p nm col = case (toVector @a @V.Vector col, toVector @(Maybe a) @V.Vector col) of
        (Left _, Right vec) ->
            Just
                p
                    { prFrame =
                        insertColumn nm (fromList (map (fromMaybe d) (V.toList vec))) (prFrame p)
                    , prPresent = M.insert nm (packBits n (isJust . (vec V.!))) (prPresent p)
                    , prRestore =
                        M.insert nm (SomeExpr (F.fromMaybe d (Col @(Maybe a) nm))) (prRestore p)
                    , prGuards = M.insert nm (F.isJust (Col @(Maybe a) nm)) (prGuards p)
                    }
        _ -> Nothing

-- | A clause over the caller's frame: presence tests, then the body.
restore :: Prepared -> [T.Text] -> Expr Bool -> Expr Bool
restore prep guards body = L.foldr1 (.&&.) (tests ++ rest)
  where
    tests = mapMaybe (`M.lookup` prGuards prep) guards
    rest = case body of
        Lit True | not (null tests) -> []
        _ -> [substituteColumns (prRestore prep) body]

buildFeatures ::
    RuleLimits ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    DataFrame ->
    V.Vector Bool ->
    Features
buildFeatures lim cfg grammar inputs df labels
    | n == 0 || null sampleIdx = Features [] [] []
    | otherwise = Features texts ints bools
  where
    -- Text parts are computed first: the other features are built on them.
    (afterText, texts) = full (newShared df) (rlTextFeatures lim)
    (afterInt, ints) = full afterText (rlIntFeatures lim)
    (_, bools) = full afterInt (rlBoolFeatures lim)
    n = fst (dataframeDimensions df)
    rowsWith want = [i | i <- [0 .. n - 1], labels V.! i == want]
    spaced k xs =
        let m = length xs
         in if m <= k then xs else [xs !! ((j * m) `div` k) | j <- [0 .. k - 1]]
    perClass = rlSamplePerClass lim
    sampleIdx =
        L.sort (spaced perClass (rowsWith True) ++ spaced perClass (rowsWith False))
    sampleDf = selectRows sampleIdx df
    seedCtx = buildSeedContext sampleDf inputs [] Nothing
    bank = enumBank (enumerateBank cfg grammar seedCtx sampleDf)
    full ::
        forall a.
        (Columnable a) => Shared -> Int -> (Shared, [(Expr a, Int, V.Vector a)])
    full shared k =
        catMaybes
            <$> L.mapAccumL
                one
                shared
                (L.take k (filter (varies . beOut) (lookupEntries @a bank)))
    one ::
        forall a.
        (Columnable a) =>
        Shared -> BankEntry a -> (Shared, Maybe (Expr a, Int, V.Vector a))
    one shared b =
        let (after, values) = evalShared shared (beExpr b)
         in (after, (beExpr b,beCost b,) <$> values)
    varies v = V.length v > 1 && V.any (/= V.head v) v

isShape :: Expr T.Text -> Bool
isShape e = case e of
    Unary op _ -> case unaryId op of
        Builtin UCharShape -> True
        _ -> False
    _ -> False

-- | Candidate tests: Boolean features, text equalities, words, integer bounds.
buildAtoms ::
    RuleLimits ->
    RuleConfig ->
    Prepared ->
    Features ->
    Bits ->
    Bits ->
    Int ->
    [Atom]
buildAtoms lim rc prep feats posBits negBits n =
    dedupe (filter useful (boolAtoms ++ textAtoms ++ wordAtoms ++ intAtoms))
        ++ presenceAtoms
  where
    everyRow = packBits n (const True)
    nullable :: Expr x -> [T.Text]
    nullable e = [c | c <- L.nub (getColumns e), M.member c (prPresent prep)]
    present cols = L.foldl' andBits everyRow (mapMaybe (`M.lookup` prPresent prep) cols)
    mk :: Expr x -> Expr Bool -> Int -> (Int -> Bool) -> Atom
    mk source test cost holds = atom source test cost (packBits n holds)
    {-# INLINE mk #-}
    atom :: Expr x -> Expr Bool -> Int -> Bits -> Atom
    atom source test cost holds =
        let cols = nullable source
            here = present cols
         in Atom test cost (andBits here holds) here cols
    -- A test true on nearly every row it can read says only "readable".
    useful a =
        countAnd (atBits a) posBits >= rcMinSupport rc
            && countBits (atPresent a) - countBits (atBits a) >= rarest (atPresent a)
    rarest here = max 1 (min (rcMinSupport rc) (countAnd here negBits))
    presenceAtoms =
        [ Atom (Lit True) 1 bits bits [c]
        | rcPresenceAtoms rc
        , (c, bits) <- M.toList (prPresent prep)
        ]
    boolAtoms = [mk e e c (v V.!) | (e, c, v) <- ftBools feats]
    literalsAllowed e = case rcLiterals rc of
        AnyLiteral -> True
        ShapeLiterals -> isShape e
        NoLiterals -> False
    textAtoms =
        [ atom e (e .==. Lit val) (c + 2) holds
        | (e, c, v) <- ftTexts feats
        , literalsAllowed e
        , let values = frequent (rowsOf e) (\i -> [v V.! i])
        , (val, holds) <- zip values (equalityBits v values)
        ]
    -- Words of the plainest text features, wherever they sit in the value.
    wordAtoms =
        [ mk e (F.contains w e) (c + 2) (\i -> w `T.isInfixOf` (v V.! i))
        | rcLiterals rc == AnyLiteral
        , (e, c, v) <- ftTexts feats
        , c <= 2
        , w <- frequent (rowsOf e) (\i -> wordsOf (v V.! i))
        ]
    wordsOf = L.nub . filter ((>= 2) . T.length) . T.split (not . isAlphaNum)
    rowsOf e = andBits posBits (present (nullable e))
    -- Values common among positives; rarer ones cannot meet the support floor.
    frequent :: Bits -> (Int -> [T.Text]) -> [T.Text]
    frequent rows valuesAt =
        let counts =
                M.fromListWith
                    (+)
                    [(x, 1 :: Int) | i <- [0 .. n - 1], testBit' rows i, x <- valuesAt i]
         in map fst $
                L.take (rlLiteralsPerFeature lim) $
                    L.sortBy (comparing (Down . snd)) $
                        filter ((>= rcMinSupport rc) . snd) (M.toList counts)
    intAtoms =
        concat
            [ [mk e (e .>=. Lit t) (c + 2) (\i -> v V.! i >= t) | t <- ts]
                ++ [mk e (e .<=. Lit t) (c + 2) (\i -> v V.! i <= t) | t <- ts]
                ++ [ mk e (e .==. Lit t) (c + 2) (\i -> v V.! i == t)
                   | length ts <= 16
                   , t <- ts
                   ]
            | (e, c, v) <- ftInts feats
            , let ts = thresholds v
            ]
    thresholds v =
        let distinct = M.keys (M.fromList [(x, ()) | x <- V.toList v])
            m = length distinct
         in if m <= 32 then distinct else [distinct !! ((j * m) `div` 32) | j <- [0 .. 31]]
    -- Keep the cheapest atom for each distinct row set.
    dedupe atoms =
        L.sortBy
            (comparing (\a -> (atCost a, atBits a)))
            (concat (M.elems (byHash atoms)))
    byHash atoms =
        M.fromListWith
            (flip (L.foldl' (flip keepCheapest)))
            [ ( VU.foldl' (\h w -> (h `xor` w) * 1099511628211) 14695981039346656037 (atBits a)
              , [a]
              )
            | a <- atoms
            ]
    -- Atoms sharing a hash are compared in full before one is dropped.
    keepCheapest a held = case L.partition ((== atBits a) . atBits) held of
        ([], others) -> a : others
        (same : _, others)
            | atCost a < atCost same -> a : others
            | otherwise -> same : others

-- | A clause under consideration with its counts on the fitting rows.
data Candidate = Candidate
    { cdExpr :: !(Expr Bool)
    , cdCost :: !Int
    , cdBits :: !Bits
    , cdPresent :: !Bits
    , cdGuards :: ![T.Text]
    , cdPositives :: !Int
    , cdNegatives :: !Int
    }

-- | Greedy covering: add the clause that covers most uncovered positives.
synthesizeRulesImpl ::
    RuleConfig ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    V.Vector Bool ->
    DataFrame ->
    RuleSet
synthesizeRulesImpl = synthesizeRulesWith defaultRuleLimits

-- | 'synthesizeRulesImpl' with explicit search limits.
synthesizeRulesWith ::
    RuleLimits ->
    RuleConfig ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    V.Vector Bool ->
    DataFrame ->
    RuleSet
synthesizeRulesWith lim rc cfg grammar inputs labels df =
    RuleSet
        { rsExpr = case map clExpr clauses of
            [] -> Lit False
            es -> L.foldr1 (.||.) es
        , rsClauses = clauses
        , rsTruePositives = countAnd covered posBits
        , rsFalsePositives = countAnd covered negBits
        , rsPositives = countBits posBits
        , rsNegatives = countBits negBits
        , rsValidation = validation
        , rsHeldOutTruePositives = countAnd covered posHeld
        , rsHeldOutFalsePositives = countAnd covered negHeld
        , rsHeldOutPositives = countBits posHeld
        , rsHeldOutNegatives = countBits negHeld
        , rsUnverified = map (clauseOf none . single) (L.take 5 strongest)
        , rsUnusedInputs = prMissing prep ++ unread
        }
  where
    n = fst (dataframeDimensions df)
    rate = rcMaxFalsePositiveRate rc
    prep = prepareInputs inputs df
    everyRow = packBits n (const True)
    none = VU.map (const 0) everyRow
    posBits = packBits n (labels V.!)
    negBits = packBits n (not . (labels V.!))
    feats = buildFeatures lim cfg grammar inputs (prFrame prep) labels
    unread =
        [ (c, "no production of the grammar reads this column")
        | c <- inputs
        , c `notElem` map fst (prMissing prep)
        , c `notElem` readCols
        ]
    readCols =
        concat $
            [getColumns e | (e, _, _) <- ftTexts feats]
                ++ [getColumns e | (e, _, _) <- ftInts feats]
                ++ [getColumns e | (e, _, _) <- ftBools feats]
    -- Rows held out from fitting; a clause must also hold there.
    (validation, heldOut) = case rcGroupBy rc of
        Just key
            | usable (byKey (evalOrThrow df key)) -> (ByGroup, byKey (evalOrThrow df key))
            | otherwise -> rowSplit
        Nothing -> rowSplit
    rowSplit
        | usable byRow = (ByRow, byRow)
        | otherwise = (NotValidated, none)
    -- Every third group in hash order, so a third is held out however few.
    byKey keys =
        let ordered =
                L.sortOn
                    (\k -> (textHash k, k))
                    (M.keys (M.fromList (map (,()) (V.toList keys))))
            held = M.fromList [(k, ()) | (j, k) <- zip [0 :: Int ..] ordered, j `mod` 3 == 0]
         in packBits n (\i -> M.member (keys V.! i) held)
    byRow = packBits n (\i -> mixInt i `mod` 3 == 0)
    usable held =
        all
            (>= rcMinSupport rc)
            [countAnd held posBits, countAnd (minusBits everyRow held) posBits]
            && countAnd held negBits >= 1
            && countAnd (minusBits everyRow held) negBits >= 1
    fitRows = minusBits everyRow heldOut
    posFit = andBits posBits fitRows
    negFit = andBits negBits fitRows
    posHeld = andBits posBits heldOut
    negHeld = andBits negBits heldOut
    -- A clause is testable when enough negatives have the columns it reads.
    needed = min (countBits negBits) (ceiling (1 / max 1e-9 rate) :: Int)
    verified a = countAnd (atPresent a) negBits >= needed
    allAtoms = buildAtoms lim rc prep feats posFit negFit n
    (atoms, setAside) = case rcUnverified rc of
        AllowUnverified -> (allAtoms, [])
        RejectUnverified -> L.partition verified allAtoms
    strongest = L.sortBy (comparing (Down . (`countAnd` posBits) . atBits)) setAside
    single a =
        Candidate
            (atExpr a)
            (atCost a)
            (atBits a)
            (atPresent a)
            (atGuards a)
            (countAnd (atBits a) posBits)
            (countAnd (atBits a) negBits)
    clauseOf done c =
        let fresh = minusBits (cdBits c) done
         in Clause
                { clExpr = restore prep (cdGuards c) (cdExpr c)
                , clNewPositives = countAnd fresh posBits
                , clNegatives = countAnd fresh negBits
                , clHeldOutPositives = countAnd fresh posHeld
                , clHeldOutNegatives = countAnd fresh negHeld
                , clEvaluableNegatives = countAnd (cdPresent c) negBits
                }
    -- The whole rule may match this many negatives among the fitting rows.
    allowance = floor (rate * fromIntegral (countBits negFit)) :: Int
    -- False positives are paid for when they are no larger a share than gains.
    paidFor :: Bits -> Bits -> Int -> Int -> Bool
    paidFor poss negs tp fp =
        fromIntegral fp * fromIntegral (countBits poss)
            <= rate * fromIntegral (countBits negs) * (fromIntegral tp :: Double)
    holdsHeldOut done c = case validation of
        NotValidated -> True
        _ ->
            let fresh = minusBits (cdBits c) done
                tp = countAnd fresh posHeld
                fp = countAnd fresh negHeld
                spent = countAnd done negHeld
                fitRate =
                    ratio
                        (countAnd fresh posFit)
                        (countBits (minusBits posFit done))
                heldRate = ratio tp (countBits (minusBits posHeld done))
             in tp >= heldOutSupport
                    -- It must reach held-out positives at half its fitted rate.
                    && 2 * heldRate >= fitRate
                    && paidFor posHeld negHeld tp fp
                    && spent + fp <= heldOutAllowance
    ratio :: Int -> Int -> Double
    ratio a b = fromIntegral a / fromIntegral (max 1 b)
    -- The whole rule may match this many held-out negatives.
    heldOutAllowance = floor (rate * fromIntegral (countBits negHeld)) :: Int
    -- The support floor, scaled to the share of positives that is held out.
    heldOutSupport =
        max 1 $
            (rcMinSupport rc * countBits posHeld) `div` max 1 (countBits posFit)
    (clauses, covered) = cover (rcMaxClauses rc) posFit none []
    cover 0 _ done acc = (reverse acc, done)
    cover slots remaining done acc =
        case filter (holdsHeldOut done) (ranked remaining done) of
            [] -> (reverse acc, done)
            (c : _) ->
                cover
                    (slots - 1)
                    (minusBits remaining (cdBits c))
                    (orBits done (cdBits c))
                    (clauseOf done c : acc)
    -- Candidate clauses for the uncovered positives, best first.
    ranked remaining done =
        L.sortBy (comparing order) (singles ++ pairs)
      where
        negLeft = minusBits negFit done
        room = allowance - (countBits negFit - countBits negLeft)
        -- Spending the whole allowance costs as much as all positives left.
        price =
            fromIntegral (countBits remaining) / fromIntegral (max 1 room) :: Double
        worth tp fp = fromIntegral tp - price * fromIntegral fp
        acceptable tp fp = tp >= rcMinSupport rc && fp <= room && worth tp fp > 0
        order c = (Down (worth (cdPositives c) (cdNegatives c)), cdCost c)
        scored =
            [ (a, countAnd (atBits a) remaining, countAnd (atBits a) negLeft)
            | a <- atoms
            ]
        singles =
            [ (single a){cdPositives = tp, cdNegatives = fp}
            | (a, tp, fp) <- scored
            , acceptable tp fp
            ]
        -- A pair covers no more positives than either test does alone.
        partners = [b | (b, tp, _) <- scored, tp >= rcMinSupport rc]
        -- Broad but imprecise atoms are the ones worth narrowing.
        broad =
            L.take (rlBroadAtoms lim) $
                L.sortBy
                    (comparing (\(_, tp, _) -> Down tp))
                    [s | s@(_, tp, fp) <- scored, tp >= rcMinSupport rc, not (acceptable tp fp)]
        pairs =
            [ Candidate
                (atExpr a .&&. atExpr b)
                (atCost a + atCost b)
                (andBits (atBits a) (atBits b))
                (andBits (atPresent a) (atPresent b))
                (L.nub (atGuards a ++ atGuards b))
                tp
                fp
            | rcMaxConjuncts rc >= 2
            , (a, _, _) <- broad
            , let aLeft = andBits (atBits a) remaining
            , let aNeg = andBits (atBits a) negLeft
            , b <- partners
            , atBits a /= atBits b
            , let tp = countAnd aLeft (atBits b)
            , tp >= rcMinSupport rc
            , let fp = countAnd aNeg (atBits b)
            , acceptable tp fp
            ]

-- | An expression's value on every row; a failure is the library's error.
evalOrThrow :: forall a. (Columnable a) => DataFrame -> Expr a -> V.Vector a
evalOrThrow df e = case interpret @a df e of
    Right (TColumn col) -> either throw id (toVector @a @V.Vector col)
    Left err -> throw err

-- A cheap integer mix so that row position does not decide the split.
mixInt :: Int -> Int
mixInt i =
    let x = (i + 1) * 2654435761
     in (x `xor` (x `shiftR` 15)) .&. 0x7fffffff

textHash :: T.Text -> Int
textHash = mixInt . T.foldl' (\h c -> (h * 31 + ord c) .&. 0xffffffff) 7

falsePositiveAllowance :: RuleConfig -> Bits -> Int
falsePositiveAllowance rc negBits =
    floor (rcMaxFalsePositiveRate rc * fromIntegral (countBits negBits))

-- | Text keys whose groups of at least @minGroup@ rows are mostly positive.
synthesizeKeyImpl ::
    RuleConfig ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    Int ->
    V.Vector Bool ->
    DataFrame ->
    [GroupKey]
synthesizeKeyImpl rc cfg grammar inputs minGroup labels df =
    L.sortBy
        ( comparing
            (\k -> (Down (gkPositivesFlagged k), gkNegativesFlagged k, gkGroupsFlagged k))
        )
        (mapMaybe score (ftTexts feats))
  where
    n = fst (dataframeDimensions df)
    prep = prepareInputs inputs df
    feats = buildFeatures defaultRuleLimits cfg grammar inputs (prFrame prep) labels
    allowance = falsePositiveAllowance rc (packBits n (not . (labels V.!)))
    -- Rows missing a column the key reads belong to no group.
    readable e =
        L.foldl'
            andBits
            (packBits n (const True))
            (mapMaybe (`M.lookup` prPresent prep) (L.nub (getColumns e)))
    score (key, _, v) =
        let e = substituteColumns (prRestore prep) key
            here = readable key
            groups =
                M.fromListWith
                    add2
                    [ (v V.! i, if labels V.! i then (1, 0) else (0, 1))
                    | i <- [0 .. n - 1]
                    , testBit' here i
                    ]
            flagged = [g | g@(p, q) <- M.elems groups, p + q >= minGroup]
            pos = sum (map fst flagged)
            neg = sum (map snd flagged)
         in if pos >= rcMinSupport rc && neg <= allowance
                then Just (GroupKey e minGroup pos neg (length flagged))
                else Nothing
    add2 :: (Int, Int) -> (Int, Int) -> (Int, Int)
    add2 (a, b) (x, y) = (a + x, b + y)
