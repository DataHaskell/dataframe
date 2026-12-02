{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Pure CEGIS verification, boundary-seeded sampling, and superoptimization.
module DataFrame.Synthesis.Engine.Cegis (
    DomainCoverage (..),
    MaterializedDomain (..),
    materializeDomain,
    verifyCandidate,
    checkConstraintsRows,
    superoptimizeExpr,
    cegisLoop,
    cegisWithOracle,
) where

import Data.Bits (Bits (..), FiniteBits (..))
import Data.Either (fromRight)
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import Data.Maybe (catMaybes, fromMaybe)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import System.Random (mkStdGen, uniformR)

import DataFrame.Expression.Optimize (
    ExprCost (..),
    OptimizeConfig (..),
    Ruleset (..),
    defaultOptimizeConfig,
    equivExpr,
    optimizeExpr,
    optimizeExprWith,
 )
import DataFrame.Internal.Column (
    Column,
    Columnable,
    atIndicesStable,
    columnLength,
    fromList,
    hasElemType,
    takeColumn,
    toVector,
 )
import DataFrame.Internal.Column.Merge (concatColumns)
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    dataframeDimensions,
    empty,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (Expr (..), prettyPrint)
import DataFrame.Operations.Subset (selectRows)
import DataFrame.Synthesis.Engine.Types (
    Candidate (..),
    CostModel (..),
    Outcome (..),
    SynthesisConfig (..),
    Verdict (..),
    costOfExpr,
    evalRowSafe,
    sameValue,
 )
import DataFrame.Synthesis.Internal.Spec (
    Domain (..),
    Requirement (..),
    Spec (..),
 )

-- | Whether a materialized verification frame covers every point in the domain.
data DomainCoverage
    = ExhaustiveCoverage
    | SampledCoverage
    deriving (Eq, Ord, Show)

-- | A verification domain materialized into a concrete 'DataFrame'.
data MaterializedDomain = MaterializedDomain
    { mdFrame :: !DataFrame
    , mdCoverage :: !DomainCoverage
    }

-- | Materialize a verification 'Domain' into a 'DataFrame' and its coverage.
materializeDomain :: Int -> Domain -> DataFrame -> MaterializedDomain
materializeDomain seed dom fallbackDf = case dom of
    ExamplesOnly -> MaterializedDomain fallbackDf SampledCoverage
    Rows df -> MaterializedDomain df SampledCoverage
    Grid cols -> buildGrid cols
    Sampled n cols -> MaterializedDomain (buildSampled seed (max 1 n) cols) SampledCoverage

buildGrid :: [(T.Text, Column)] -> MaterializedDomain
buildGrid [] = MaterializedDomain empty ExhaustiveCoverage
buildGrid cols =
    let lengths = [max 0 (columnLength c) | (_, c) <- cols]
        totalProd :: Integer
        totalProd = product (map fromIntegral lengths)
     in if 0 `elem` lengths
            then MaterializedDomain empty ExhaustiveCoverage
            else
                if totalProd <= 50000
                    then
                        let total = fromIntegral totalProd :: Int
                            expanded = expandCartesian total lengths cols
                         in MaterializedDomain (fromColumns expanded) ExhaustiveCoverage
                    else MaterializedDomain (buildSampled 42 2048 cols) SampledCoverage
  where
    expandCartesian _ _ [] = []
    expandCartesian total (_ : ls) ((nm, col) : rest) =
        let innerBlock = product ls
            k = columnLength col
            indices = [(r `div` max 1 innerBlock) `mod` k | r <- [0 .. total - 1]]
         in (nm, indexColumnBy indices col) : expandCartesian total ls rest
    expandCartesian _ _ _ = []

buildSampled :: Int -> Int -> [(T.Text, Column)] -> DataFrame
buildSampled _ _ [] = empty
buildSampled seed targetN cols =
    fromColumns
        [ (nm, sampleCol (seed + i * 7919) targetN col)
        | (i, (nm, col)) <- zip [0 :: Int ..] cols
        ]
  where
    sampleCol colSeed n col
        | hasElemType @Int col = sampleTyped @Int colSeed n col boundaryInts
        | hasElemType @Int8 col = sampleTyped @Int8 colSeed n col boundaryBoundedBits
        | hasElemType @Int16 col = sampleTyped @Int16 colSeed n col boundaryBoundedBits
        | hasElemType @Int32 col = sampleTyped @Int32 colSeed n col boundaryBoundedBits
        | hasElemType @Int64 col = sampleTyped @Int64 colSeed n col boundaryBoundedBits
        | hasElemType @Word col = sampleTyped @Word colSeed n col boundaryBoundedBits
        | hasElemType @Word8 col = sampleTyped @Word8 colSeed n col boundaryBoundedBits
        | hasElemType @Word16 col =
            sampleTyped @Word16 colSeed n col boundaryBoundedBits
        | hasElemType @Word32 col =
            sampleTyped @Word32 colSeed n col boundaryBoundedBits
        | hasElemType @Word64 col =
            sampleTyped @Word64 colSeed n col boundaryBoundedBits
        | hasElemType @Double col =
            sampleTyped @Double colSeed n col [0.0, 1.0, -1.0, 0.5, -0.5, 2.0, 10.0, -10.0]
        | hasElemType @Bool col = sampleTyped @Bool colSeed n col [False, True]
        | hasElemType @T.Text col =
            sampleTyped @T.Text colSeed n col ["", " ", "a", "0"]
        | otherwise =
            let len = max 1 (columnLength col)
                idxs = drawIndices colSeed n len
             in indexColumnBy idxs col

    sampleTyped ::
        forall a.
        (Columnable a) =>
        Int ->
        Int ->
        Column ->
        [a] ->
        Column
    sampleTyped colSeed n col boundaries =
        let poolVec = fromRight V.empty (toVector @a @V.Vector col)
            poolLen = V.length poolVec
            bPrefix = L.take (min (n `div` 2) (length boundaries)) boundaries
            remCount = max 0 (n - length bPrefix)
            sampled =
                if poolLen == 0
                    then L.take remCount (cycle (if null boundaries then [] else boundaries))
                    else [poolVec V.! idx | idx <- drawIndices colSeed remCount poolLen]
         in fromList (bPrefix ++ sampled)

    drawIndices s count upper
        | upper <= 0 || count <= 0 = []
        | otherwise = L.take count (go (mkStdGen s))
      where
        go g = let (i, g') = uniformR (0, upper - 1) g in i : go g'

boundaryInts :: [Int]
boundaryInts =
    [0, 1, -1, 2, -2, 3, 7, 8, 10, -10, 16, 32, 64, 127, -128, minBound, maxBound]

boundaryBoundedBits :: forall w. (Bounded w, Integral w, FiniteBits w) => [w]
boundaryBoundedBits =
    L.nub $
        [ 0
        , 1
        , minBound
        , maxBound
        , minBound + 1
        , maxBound - 1
        ]
            ++ [shiftL 1 k | k <- [1 .. min 16 (finiteBitSize (0 :: w) - 1)]]
            ++ [shiftL 1 k - 1 | k <- [1 .. min 16 (finiteBitSize (0 :: w) - 1)]]

indexColumnBy :: [Int] -> Column -> Column
indexColumnBy idxs col =
    atIndicesStable (VU.fromList (filter inRange idxs)) col
  where
    inRange i = i >= 0 && i < columnLength col

-- | Find row indices where any relational constraint fails.
checkConstraintsRows ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    [Expr a -> Expr Bool] ->
    Expr a ->
    Maybe [Int]
checkConstraintsRows _ [] _ = Just []
checkConstraintsRows df constraints expr = do
    let (n, _) = dataframeDimensions df
    if n == 0
        then Just []
        else do
            -- A predicate that throws on a candidate rejects that candidate.
            boolCols <- traverse (\p -> evalRowSafe @Bool df (p expr)) constraints
            let bad =
                    [ i
                    | i <- [0 .. n - 1]
                    , any (\bv -> i >= V.length bv || not (bv V.! i)) boolCols
                    ]
            Just bad

-- | Verify a candidate expression against a Spec and its Domain.
verifyCandidate ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Spec a ->
    Expr a ->
    Verdict
verifyCandidate cfg spec expr = case spRequirement spec of
    StatisticalReq{} -> Unchecked
    ExactReq mExamples constraints ->
        let frameOk = checkFrame mExamples constraints (spFrame spec)
         in case frameOk of
                Left cexDf -> Refuted cexDf
                Right nFrame ->
                    case spDomain spec of
                        ExamplesOnly -> HoldsOn nFrame
                        dom ->
                            let MaterializedDomain domDf coverage =
                                    materializeDomain (scSeed cfg) dom (spFrame spec)
                                (nDom, _) = dataframeDimensions domDf
                             in case evalRowSafe @a domDf expr of
                                    Nothing -> Refuted (selectRows [0] domDf)
                                    Just _ ->
                                        case checkConstraintsRows domDf constraints expr of
                                            Nothing -> Refuted (selectRows [0] domDf)
                                            Just (b0 : bs) ->
                                                Refuted (selectRows (L.take 5 (b0 : bs)) domDf)
                                            Just []
                                                -- No laws: nothing new.
                                                | null constraints -> HoldsOn nFrame
                                                | coverage == ExhaustiveCoverage -> Proven
                                                | otherwise -> HoldsOn (max nFrame nDom)
  where
    checkFrame Nothing constraints df
        | null (columnNames df) = Right 0
        | otherwise = case checkConstraintsRows df constraints expr of
            Nothing -> Left (selectRows [0] df)
            Just (b0 : bs) -> Left (selectRows (L.take 5 (b0 : bs)) df)
            Just [] -> Right (fst (dataframeDimensions df))
    checkFrame (Just wantVec) constraints df =
        case evalRowSafe @a df expr of
            Nothing -> Left (selectRows [0] df)
            Just gotVec ->
                let badEx =
                        [ i
                        | i <- [0 .. min (V.length wantVec) (V.length gotVec) - 1]
                        , Just w <- [wantVec V.! i]
                        , not (sameValue (gotVec V.! i) w)
                        ]
                    badCons = fromMaybe [0] (checkConstraintsRows df constraints expr)
                    allBad = L.nub (badEx ++ badCons)
                 in case allBad of
                        (b0 : bs) -> Left (selectRows (L.take 5 (b0 : bs)) df)
                        [] -> Right (length [() | Just _ <- V.toList wantVec])

-- | Pure CEGIS refinement loop adding refuting counterexample rows iteratively.
cegisLoop ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Spec a ->
    (DataFrame -> Outcome (Expr a)) ->
    Outcome (Expr a)
cegisLoop cfg spec synthOnFrame =
    let MaterializedDomain domDf _ = materializeDomain (scSeed cfg) (spDomain spec) (spFrame spec)
        -- Labelled rows must stay first: labels are matched to rows by index.
        hasExamples = case spRequirement spec of
            ExactReq (Just _) _ -> True
            _ -> False
        initDf =
            if not (null (columnNames (spFrame spec)))
                && (hasExamples || fst (dataframeDimensions (spFrame spec)) >= 8)
                then spFrame spec
                else
                    let (nDom, _) = dataframeDimensions domDf
                     in if nDom <= 256
                            then domDf
                            else selectRows [0 .. min (nDom - 1) 63] domDf
     in loop (6 :: Int) initDf domDf
  where
    loop !roundsLeft activeDf domDf
        | roundsLeft <= 0 = BudgetExceeded
        | otherwise = case synthOnFrame activeDf of
            Solved best rest ->
                let checked =
                        [ c{candVerdict = verifyCandidate cfg spec (candProgram c)}
                        | c <- best : rest
                        ]
                    valid = filter (not . isRefuted . candVerdict) checked
                 in case valid of
                        (v0 : vs) -> Solved v0 (L.take (scAlternatives cfg) vs)
                        [] -> case checked of
                            (Candidate _ _ (Refuted cex) : _)
                                | fst (dataframeDimensions activeDf) < fst (dataframeDimensions domDf) ->
                                    loop (roundsLeft - 1) (appendFirstRow activeDf cex) domDf
                            _ -> NoProgram
            other -> other
    isRefuted (Refuted _) = True
    isRefuted _ = False

-- | Pluggable IO-oracle CEGIS loop for external verifiers or property checkers.
cegisWithOracle ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    (Expr a -> IO (Maybe DataFrame)) ->
    (DataFrame -> Outcome (Expr a)) ->
    DataFrame ->
    IO (Outcome (Expr a))
cegisWithOracle cfg oracle synthOnFrame = go (12 :: Int)
  where
    go !rounds activeDf
        | rounds <= 0 = pure BudgetExceeded
        | otherwise = case synthOnFrame activeDf of
            Solved best rest -> do
                cex <- oracle (candProgram best)
                case cex of
                    Nothing ->
                        let v0 = best{candVerdict = Proven}
                         in pure (Solved v0 (L.take (scAlternatives cfg) rest))
                    Just cexDf ->
                        go (rounds - 1) (appendFirstRow activeDf cexDf)
            other -> pure other

appendFirstRow :: DataFrame -> DataFrame -> DataFrame
appendFirstRow df1 df2 =
    let cols1 = columnNames df1
        merged =
            catMaybes
                [ do
                    c1 <- getColumn nm df1
                    c2 <- getColumn nm df2
                    appendCol1 c1 c2 >>= \c -> Just (nm, c)
                | nm <- cols1
                ]
     in if null merged then df1 else fromColumns merged
  where
    appendCol1 c1 c2
        | columnLength c2 == 0 = Just c1
        | otherwise = Just (concatColumns [c1, takeColumn 1 c2])

-- | Superoptimize an expression via hegg SoundRules + domain-guided search.
superoptimizeExpr ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Domain ->
    Expr a ->
    (Spec a -> Outcome (Expr a)) ->
    Outcome (Expr a)
superoptimizeExpr cfg dom refExpr runSynth =
    let optCost = case scCost cfg of
            SizeCost -> AstSize
            HeightCost -> DepthCost
            WeightedCost ws -> WeightedOps ws
        optCfg = defaultOptimizeConfig{ocRuleset = SoundRules, ocCost = optCost}
        heggOpt = optimizeExprWith optCfg refExpr
        heggCand =
            Candidate
                { candProgram = heggOpt
                , candCost = costOfExpr (scCost cfg) heggOpt
                , candVerdict = Proven
                }
        MaterializedDomain domDf coverage = materializeDomain (scSeed cfg) dom empty
        searchCands =
            if null (columnNames domDf)
                then []
                else case evalRowSafe @a domDf refExpr of
                    Nothing -> []
                    Just refOut ->
                        let spec =
                                Spec
                                    { spFrame = domDf
                                    , spTargetCol = Nothing
                                    , spAllowedInputs = Nothing
                                    , spRequirement = ExactReq (Just (V.map Just refOut)) []
                                    , spDomain = dom
                                    }
                         in case runSynth spec of
                                Solved b rs -> map (upgradeVerdict coverage) (b : rs)
                                _ -> []
        allCands =
            dedupCands $
                L.sortOn
                    (\c -> (candCost c, if candVerdict c == Proven then 0 :: Int else 1))
                    (heggCand : searchCands ++ [fallbackRef])
     in case allCands of
            (best : rest) -> Solved best (L.take (scAlternatives cfg) rest)
            [] -> Solved fallbackRef []
  where
    refOpt = optimizeExpr refExpr
    fallbackRef =
        Candidate
            { candProgram = refOpt
            , candCost = costOfExpr (scCost cfg) refOpt
            , candVerdict = Proven
            }
    upgradeVerdict coverage c
        | equivExpr SoundRules (candProgram c) refExpr = c{candVerdict = Proven}
        | coverage == ExhaustiveCoverage = c{candVerdict = Proven}
        | otherwise = c
    dedupCands = go []
      where
        go acc [] = reverse acc
        go acc (c : cs)
            | prettyPrint (candProgram c) `elem` map (prettyPrint . candProgram) acc =
                go acc cs
            | otherwise = go (c : acc) cs
