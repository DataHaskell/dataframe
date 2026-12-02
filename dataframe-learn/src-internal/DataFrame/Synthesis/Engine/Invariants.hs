{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Boolean schema invariant discovery and multi-column SortKey inference.
module DataFrame.Synthesis.Engine.Invariants (
    SortKey (..),
    discoverInvariantsImpl,
    synthesizeSortKeyImpl,
    sortByKeyImpl,
) where

import qualified Data.List as L
import Data.Maybe (catMaybes)
import qualified Data.Text as T
import qualified Data.Vector as V

import DataFrame.Expression.Operators (
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
 )
import DataFrame.Expression.Optimize (Ruleset (..), equivExpr, optimizeExpr)
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (
    Column,
    Columnable,
    fromList,
    hasElemType,
    toVector,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    dataframeDimensions,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (
    Expr (..),
    eqExpr,
    prettyPrint,
 )
import DataFrame.Internal.Expression.Simplify (entails, factTrue, simplify)
import DataFrame.Operations.Permutation (SortOrder (..), sortBy)
import DataFrame.Synthesis.Engine.Enumerate (
    EnumResult (..),
    buildSeedContext,
    enumerateBank,
    lookupEntriesUpTo,
 )
import DataFrame.Synthesis.Engine.Types (
    BankEntry (..),
    Candidate (..),
    Outcome (..),
    SynthesisConfig (..),
    Verdict (..),
    costOfExpr,
    evalVectorOn,
    sampleFrame,
 )
import DataFrame.Synthesis.Internal.Grammar (Grammar)

-- | Ordered list of lexicographic sort-key expressions and directions.
newtype SortKey = SortKey {unSortKey :: [SortOrder]}
    deriving (Show)

instance Eq SortKey where
    SortKey a == SortKey b = map show a == map show b

-- | Discover concise, non-tautological Boolean invariants holding on every row.
discoverInvariantsImpl ::
    SynthesisConfig -> Grammar -> DataFrame -> [Candidate (Expr Bool)]
discoverInvariantsImpl cfg grammar df
    | nRows == 0 = []
    | otherwise =
        let schemaLaws = generateSchemaLaws df cols
            bankLaws = enumerateBoolLaws
            rawLaws = map optimizeExpr (schemaLaws ++ bankLaws)
            trueOnDf =
                [ law
                | law <- rawLaws
                , holdsEverywhere df law
                , not (isTautology scrambledDf law)
                ]
            sorted =
                L.sortOn
                    (\e -> (costOfExpr (scCost cfg) e, prettyPrint e))
                    trueOnDf
            pruned = pruneRedundant [] sorted
         in [ Candidate
                { candProgram = e
                , candCost = costOfExpr (scCost cfg) e
                , candVerdict = HoldsOn nRows
                }
            | e <- L.take (max 1 (scAlternatives cfg * 4)) pruned
            ]
  where
    (nRows, _) = dataframeDimensions df
    cols = columnNames df
    scrambledDf = buildScrambledFrame df cols
    enumerateBoolLaws =
        let sampledDf = sampleFrame 512 df
            seedCtx = buildSeedContext sampledDf cols [] Nothing
            bCfg = cfg{scMaxSize = min 6 (scMaxSize cfg), scBankCap = min 120 (scBankCap cfg)}
            mb = enumBank (enumerateBank bCfg grammar seedCtx sampledDf)
         in [ beExpr b
            | b <- lookupEntriesUpTo @Bool (min 6 (scMaxSize cfg)) mb
            , V.all id (beOut b)
            , holdsEverywhere df (beExpr b)
            ]
    holdsEverywhere frame law = case evalVectorOn @Bool frame law of
        Just bv -> V.length bv == fst (dataframeDimensions frame) && V.all id bv
        Nothing -> False
    isTautology synthFrame law =
        eqExpr (simplify law) (Lit True)
            || equivExpr SoundRules law (Lit True)
            || (fst (dataframeDimensions synthFrame) > 0 && holdsEverywhere synthFrame law)
    implies p e = maybe False (\f -> entails [f] e == Just True) (factTrue p)
    pruneRedundant acc [] = reverse acc
    pruneRedundant acc (e : rest)
        | any
            (\p -> prettyPrint p == prettyPrint e || equivExpr SoundRules p e || implies p e)
            acc =
            pruneRedundant acc rest
        | otherwise = pruneRedundant (e : acc) rest

generateSchemaLaws :: DataFrame -> [T.Text] -> [Expr Bool]
generateSchemaLaws df cols =
    let intCols =
            [ (nm, vec)
            | nm <- cols
            , Just col <- [getColumn nm df]
            , hasElemType @Int col
            , Right vec <- [toVector @Int @V.Vector col]
            , not (V.null vec)
            ]
        dblCols =
            [ (nm, vec)
            | nm <- cols
            , Just col <- [getColumn nm df]
            , hasElemType @Double col
            , Right vec <- [toVector @Double @V.Vector col]
            , not (V.null vec)
            , V.all (\x -> not (isNaN x) && not (isInfinite x)) vec
            ]
        txtCols =
            [ nm
            | nm <- cols
            , Just col <- [getColumn nm df]
            , hasElemType @T.Text col
            ]
        intBounds = concatMap intColBounds intCols
        dblBounds = concatMap dblColBounds dblCols
        intPairs =
            [ Col @Int a .<=. Col @Int b
            | (a, _) <- intCols
            , (b, _) <- intCols
            , a /= b
            ]
        dblPairs =
            [ Col @Double a .<=. Col @Double b
            | (a, _) <- dblCols
            , (b, _) <- dblCols
            , a /= b
            ]
        txtBounds = [F.textLength (Col nm) .>. Lit 0 | nm <- txtCols]
     in intBounds ++ dblBounds ++ intPairs ++ dblPairs ++ txtBounds
  where
    intColBounds (nm, vec) =
        let c = Col nm :: Expr Int
            lo = V.minimum vec
            hi = V.maximum vec
            loLaws
                | lo >= 1 = [c .>=. Lit 1, c .>=. Lit 0]
                | lo >= 0 = [c .>=. Lit 0]
                | otherwise = []
            hiLaws
                | hi == lo = [c .==. Lit lo]
                | hi <= 100 && hi > 0 = [c .<=. Lit hi]
                | otherwise = []
         in loLaws ++ hiLaws
    dblColBounds (nm, vec) =
        let c = Col nm :: Expr Double
            lo = V.minimum vec
            hi = V.maximum vec
            loLaws
                | lo > 0 = [c .>. Lit 0.0, c .>=. Lit 0.0]
                | lo >= 0 = [c .>=. Lit 0.0]
                | otherwise = []
            hiLaws
                | hi <= 1.0 && lo >= 0 = [c .<=. Lit 1.0]
                | hi <= 100.0 && lo >= 0 = [c .<=. Lit 100.0]
                | otherwise = []
         in loLaws ++ hiLaws

buildScrambledFrame :: DataFrame -> [T.Text] -> DataFrame
buildScrambledFrame df cols =
    let k = 8
        synthCols =
            catMaybes
                [ getColumn nm df >>= scrambleCol k idx >>= \c -> Just (nm, c)
                | (idx, nm) <- zip [0 :: Int ..] cols
                ]
     in fromColumns synthCols
  where
    scrambleCol :: Int -> Int -> Column -> Maybe Column
    scrambleCol k idx col
        | hasElemType @Int col =
            let base = [-100, -1, 0, 1, 2, 5, 50, 1000 :: Int]
             in Just (fromList (L.take k (drop (idx `mod` 4) (cycle base))))
        | hasElemType @Double col =
            let base = [-50.5, -1.0, 0.0, 0.5, 2.0, 10.0, 200.0, -0.1 :: Double]
             in Just (fromList (L.take k (drop (idx `mod` 5) (cycle base))))
        | hasElemType @Bool col =
            let base = [False, True, False, False, True, True, False, True]
             in Just (fromList (L.take k (drop (idx `mod` 3) (cycle base))))
        | hasElemType @T.Text col =
            let base = ["", "a", "xyz", "0", "", "hello", "b", "c" :: T.Text]
             in Just (fromList (L.take k (drop (idx `mod` 3) (cycle base))))
        | otherwise = Nothing

-- | Infer a multi-column lexicographic SortKey from pairwise row preferences.
synthesizeSortKeyImpl ::
    SynthesisConfig ->
    Grammar ->
    DataFrame ->
    [(Int, Int)] ->
    Outcome SortKey
synthesizeSortKeyImpl cfg grammar df preferences
    | null preferences =
        Solved (Candidate (SortKey []) 0 (HoldsOn 0)) []
    | any
        (\(i, j) -> i == j || i < 0 || j < 0 || i >= nRows || j >= nRows)
        preferences =
        NoProgram
    | otherwise =
        let colKeys = columnKeyAtoms df (columnNames df)
            extraKeys = grammarKeyAtoms cfg grammar df
            atoms = colKeys ++ extraKeys
            solutions = searchKeys 3 preferences atoms
         in case solutions of
                (best : rest) ->
                    let mkCand (sk, cost) =
                            Candidate
                                { candProgram = SortKey sk
                                , candCost = cost
                                , candVerdict = HoldsOn (length preferences)
                                }
                     in Solved (mkCand best) (map mkCand (L.take (scAlternatives cfg) rest))
                [] -> NoProgram
  where
    (nRows, _) = dataframeDimensions df

data KeyAtom = KeyAtom
    { kaOrder :: !SortOrder
    , kaCost :: !Int
    , kaCompare :: !(Int -> Int -> Ordering)
    }

columnKeyAtoms :: DataFrame -> [T.Text] -> [KeyAtom]
columnKeyAtoms df names =
    concat
        [ case getColumn nm df of
            Nothing -> []
            Just col -> atomsForCol nm col
        | nm <- names
        ]
  where
    atomsForCol nm col
        | hasElemType @Int col = mkAtoms (Col @Int nm)
        | hasElemType @Double col = mkAtoms (Col @Double nm)
        | hasElemType @T.Text col = mkAtoms (Col @T.Text nm)
        | hasElemType @Bool col = mkAtoms (Col @Bool nm)
        | otherwise = []
    mkAtoms :: forall a. (Columnable a, Ord a) => Expr a -> [KeyAtom]
    mkAtoms expr = case evalVectorOn @a df expr of
        Nothing -> []
        Just vec ->
            [ KeyAtom (Asc expr) 1 (\i j -> compare (vec V.! i) (vec V.! j))
            , KeyAtom (Desc expr) 1 (\i j -> compare (vec V.! j) (vec V.! i))
            ]

grammarKeyAtoms :: SynthesisConfig -> Grammar -> DataFrame -> [KeyAtom]
grammarKeyAtoms cfg grammar df =
    let seedCtx = buildSeedContext df (columnNames df) [] Nothing
        bCfg = cfg{scMaxSize = 3, scBankCap = 40}
        mb = enumBank (enumerateBank bCfg grammar seedCtx df)
     in concatMap mkBankAtom (filter ((> 1) . beCost) (lookupEntriesUpTo @Int 3 mb))
            ++ concatMap
                mkBankAtom
                (filter ((> 1) . beCost) (lookupEntriesUpTo @Double 3 mb))
  where
    mkBankAtom :: forall a. (Columnable a, Ord a) => BankEntry a -> [KeyAtom]
    mkBankAtom b =
        let vec = beOut b
            c = beCost b
         in [ KeyAtom (Asc (beExpr b)) c (\i j -> compare (vec V.! i) (vec V.! j))
            , KeyAtom (Desc (beExpr b)) c (\i j -> compare (vec V.! j) (vec V.! i))
            ]

searchKeys ::
    Int -> [(Int, Int)] -> [KeyAtom] -> [([SortOrder], Int)]
searchKeys maxLen allPairs atoms =
    L.sortOn snd (concatMap searchLen [1 .. maxLen])
  where
    searchLen k = go k allPairs [] 0
    go _ [] acc !cost = [(reverse acc, cost)]
    go 0 _ _ _ = []
    go depth remaining acc !cost =
        concat
            [ let outcomes = [(p, uncurry (kaCompare atom) p) | p <- remaining]
                  violated = any (\(_, o) -> o == GT) outcomes
                  progressed = any (\(_, o) -> o == LT) outcomes
                  stillTied = [p | (p, EQ) <- outcomes]
               in if violated || not progressed
                    then []
                    else
                        go
                            (depth - 1)
                            stillTied
                            (kaOrder atom : acc)
                            (cost + kaCost atom)
            | atom <- L.take 24 atoms
            ]

-- | Sort a DataFrame lexicographically using a synthesized SortKey.
sortByKeyImpl :: SortKey -> DataFrame -> DataFrame
sortByKeyImpl (SortKey []) df = df
sortByKeyImpl (SortKey keys) df = sortBy keys df
