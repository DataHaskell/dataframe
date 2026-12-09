{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}

-- | Unified program, formula, and feature synthesis over DataFrames.
module DataFrame.Synthesis (
    -- * Configuration and outcomes
    SynthesisConfig (..),
    defaultSynthesisConfig,
    Strategy (..),
    CostModel (..),
    Verdict (..),
    isProven,
    Candidate (..),
    Outcome (..),

    -- * Core synthesis entrypoints
    synthesize,
    synthesizeFront,
    synthesizeTimeout,
    byExample,
    byExampleOn,
    synthesized,
    cegisWith,
    complete,
    repair,
    superoptimize,
    verify,

    -- * Tabular ranking and invariant discovery
    SortKey (..),
    synthesizeSortKey,
    sortByKey,
    discoverInvariants,
    alignSplitLines,

    -- * Rules and grouping keys from labelled rows
    RuleConfig (..),
    LiteralPolicy (..),
    Unverified (..),
    Validation (..),
    defaultRuleConfig,
    Clause (..),
    RuleSet (..),
    synthesizeRules,
    GroupKey (..),
    synthesizeKey,

    -- * DataFrame.Model estimator integration
    module DataFrame.Model,
    SynthesizedModel (..),
    synthesizedTransform,

    -- * Re-exported specification, grammar, and sketch surfaces
    module DataFrame.Synthesis.Spec,
    module DataFrame.Synthesis.Grammar,
    module DataFrame.Synthesis.Sketch,
) where

import Control.Exception (evaluate, throw)
import qualified Data.IntSet as IS
import qualified Data.List as L
import Data.Maybe (catMaybes, fromMaybe, isJust, isNothing, mapMaybe)
import Data.Ord (Down (..))
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import System.Timeout (timeout)
import Type.Reflection (typeRep)

import DataFrame.Errors (DataFrameException (..))
import DataFrame.Expression.Operators ((.<.), (.==.))
import DataFrame.Expression.Optimize (optimizeExpr)
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable, fromList, fromVector, toVector)
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    dataframeDimensions,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (
    BinaryOp (..),
    Expr (..),
    SomeExpr (..),
    foldChildren,
    prettyPrint,
 )
import DataFrame.Model
import DataFrame.Operations.Subset (selectRows)
import DataFrame.Synthesis.Engine.Cegis (
    MaterializedDomain (..),
    cegisLoop,
    cegisWithOracle,
    checkConstraintsRows,
    materializeDomain,
    superoptimizeExpr,
    verifyCandidate,
 )
import DataFrame.Synthesis.Engine.Constants (
    fitExactIntLinear,
    fitNonlinearTemplates,
    fitSparseLinear,
 )
import DataFrame.Synthesis.Engine.Deductive (
    alignSplitLines,
    synthesizeBankConcatDAG,
    synthesizeIntFromTextDeductive,
    synthesizeTextDeductive,
 )
import DataFrame.Synthesis.Engine.Enumerate (
    EnumCursor (..),
    EnumResult (..),
    EnumState (..),
    EnumStatus (..),
    Goal (..),
    MultiBank,
    advanceEnumCursor,
    buildSeedContext,
    enumerateBank,
    initEnumCursor,
    lookupEntries,
 )
import DataFrame.Synthesis.Engine.Invariants (
    SortKey (..),
    discoverInvariantsImpl,
    sortByKeyImpl,
    synthesizeSortKeyImpl,
 )
import DataFrame.Synthesis.Engine.Piecewise (
    CoveredCandidate (..),
    piecewiseArms,
    synthesizePiecewiseDouble,
    unifyPiecewise,
    unifyPiecewiseMasks,
 )
import DataFrame.Synthesis.Engine.Repair (completeSketch, repairExpr)
import DataFrame.Synthesis.Engine.Rules (
    Clause (..),
    GroupKey (..),
    LiteralPolicy (..),
    RuleConfig (..),
    RuleSet (..),
    Unverified (..),
    Validation (..),
    defaultRuleConfig,
    evalOrThrow,
    synthesizeKeyImpl,
    synthesizeRulesImpl,
 )
import DataFrame.Synthesis.Engine.Statistical (rankStatisticalCandidates)
import DataFrame.Synthesis.Engine.Types (
    BankEntry (..),
    Candidate (..),
    CostModel (..),
    Outcome (..),
    Strategy (..),
    SynthesisConfig (..),
    Verdict (..),
    costOfExpr,
    defaultSynthesisConfig,
    evalHashed,
    evalRowSafe,
    isProven,
    sameValue,
    sampleRows,
 )
import DataFrame.Synthesis.Grammar
import DataFrame.Synthesis.Internal.Spec (Requirement (..), Spec (..))
import DataFrame.Synthesis.Sketch
import DataFrame.Synthesis.Spec
import DataFrame.Transform (Transform (..))

-- | Synthesize ranked expressions matching an exact or statistical 'Spec'.
synthesize ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Outcome (Expr a)
synthesize cfg grammar spec = case spRequirement spec of
    StatisticalReq target obj ->
        case statisticalCandidates cfg grammar spec target obj of
            (best : rest) -> Solved best (L.take (scAlternatives cfg) rest)
            [] -> NoProgram
    ExactReq mExamples constraints ->
        case (mExamples, spDomain spec, scStrategy cfg) of
            (Nothing, ExamplesOnly, _) -> NoProgram
            (Nothing, _, _) ->
                cegisLoop
                    cfg
                    spec
                    ( \activeDf -> synthesizeExactOnFrame cfg grammar (onRows activeDf) Nothing constraints
                    )
            (_, _, Cegis) ->
                cegisLoop
                    cfg
                    spec
                    ( \activeDf -> synthesizeExactOnFrame cfg grammar (onRows activeDf) mExamples constraints
                    )
            _ ->
                synthesizeExactOnFrame cfg grammar spec mExamples constraints
  where
    -- The loop, not the inner search, checks candidates against the domain.
    onRows activeDf = spec{spFrame = activeDf, spDomain = ExamplesOnly}

-- | The accuracy/size trade-off for a numeric target, smallest program first.
synthesizeFront ::
    SynthesisConfig -> Grammar -> Spec Double -> [Candidate (Expr Double)]
synthesizeFront cfg grammar spec = case spRequirement spec of
    StatisticalReq target obj ->
        nonDominated
            (L.sortOn candCost (statisticalCandidates cfg grammar spec target obj))
    ExactReq{} -> []
  where
    -- A larger program stays only if it clearly beats every smaller one.
    nonDominated = go Nothing
    go _ [] = []
    go best (c : rest) = case (best, candVerdict c) of
        (Nothing, Score s) -> c : go (Just s) rest
        (Just b, Score s) | s > b + scFrontMargin cfg * abs b -> c : go (Just s) rest
        _ -> go best rest

-- | Run 'synthesize' under an IO wall-clock timeout in microseconds.
synthesizeTimeout ::
    (Columnable a) =>
    Int ->
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    IO (Outcome (Expr a))
synthesizeTimeout micros cfg grammar spec
    | micros <= 0 = pure TimedOut
    | otherwise = do
        mRes <- timeout micros (evaluate (forceOutcome (synthesize cfg grammar spec)))
        case mRes of
            Nothing -> pure TimedOut
            Just out -> pure out
  where
    forceOutcome o = case o of
        Solved (Candidate p !c !v) rest ->
            let !_ = (p, c, v, length rest) in o
        Ambiguous cs !df ->
            let !_ = (length cs, dataframeDimensions df) in o
        NoProgram -> o
        BudgetExceeded -> o
        TimedOut -> o

-- | Synthesize an expression from @(input, expectedOutput)@ pairs for a single
-- column using 'defaultSynthesisConfig' and 'autoGrammar'.
--
-- The output type @b@ is listed first so @byExample \@T.Text (D.text "Name") [...]@
-- or @byExample \@Int (D.text "price") [...]@ needs at most one type application.
byExample ::
    forall b a.
    (Columnable a, Columnable b) =>
    Expr a ->
    [(a, b)] ->
    Outcome (Expr b)
byExample (Col inCol) pairs
    | null pairs || hasConflictingPairs pairs = NoProgram
    | otherwise =
        let outCol = freshTargetName [inCol]
            df =
                fromColumns
                    [ (inCol, fromList (map fst pairs))
                    , (outCol, fromList (map snd pairs))
                    ]
            spec = withInputs [inCol] (examples (Col outCol :: Expr b) df)
         in synthesize defaultSynthesisConfig (autoGrammar spec) spec
byExample expr _ =
    throw
        ( NonColumnReferenceException
            ("DataFrame.Synthesis.byExample: expected Col, got " <> T.pack (show expr))
        )

-- | Like 'byExample', but also includes the unlabelled rows of @df@ so
-- delimiter mining sees the full column and 'Ambiguous' reports a concrete row
-- from @df@ where top candidates disagree.
byExampleOn ::
    forall b a.
    (Columnable a, Columnable b) =>
    DataFrame ->
    Expr a ->
    [(a, b)] ->
    Outcome (Expr b)
byExampleOn df (Col inCol) pairs
    | null pairs || hasConflictingPairs pairs = NoProgram
    | otherwise =
        case getColumn inCol df of
            Nothing ->
                throw
                    ( ColumnsNotFoundException
                        [inCol]
                        "DataFrame.Synthesis.byExampleOn"
                        (columnNames df)
                    )
            Just col ->
                case toVector @a @V.Vector col of
                    Left err -> throw err
                    Right colVec ->
                        let outCol = freshTargetName [inCol]
                            colList = V.toList colVec
                            extraPairs = [p | p@(k, _) <- pairs, k `notElem` colList]
                            allInputs = V.fromList (map fst extraPairs) <> colVec
                            allOutputs =
                                V.fromList (map (Just . snd) extraPairs)
                                    <> V.map (`lookup` pairs) colVec
                            exDf =
                                fromColumns
                                    [ (inCol, fromVector allInputs)
                                    , (outCol, fromVector allOutputs)
                                    ]
                            spec =
                                withInputs
                                    [inCol]
                                    (partialExamples (Col outCol :: Expr (Maybe b)) exDf)
                         in synthesize defaultSynthesisConfig (autoGrammar spec) spec
byExampleOn _ expr _ =
    throw
        ( NonColumnReferenceException
            ("DataFrame.Synthesis.byExampleOn: expected Col, got " <> T.pack (show expr))
        )

-- | Unwrap a 'Solved' synthesis 'Outcome' into its 'Expr', or throw a
-- descriptive 'DataFrameException' on failure or ambiguity.
--
-- On 'Ambiguous', the error message includes the distinguishing row and each
-- candidate's predicted output on that row so you can add one more
-- @(input, expected)@ pair to disambiguate.
synthesized :: forall a. (Columnable a) => Outcome (Expr a) -> Expr a
synthesized (Solved best _) = candProgram best
synthesized (Ambiguous cands row) =
    throw (InternalException (T.pack (formatAmbiguous cands row)))
synthesized NoProgram =
    throw
        ( InternalException
            "DataFrame.Synthesis.synthesized: no program found matching the specification."
        )
synthesized BudgetExceeded =
    throw
        ( InternalException
            "DataFrame.Synthesis.synthesized: search budget exceeded before finding a program."
        )
synthesized TimedOut =
    throw
        ( InternalException
            "DataFrame.Synthesis.synthesized: synthesis timed out before finding a program."
        )

freshTargetName :: [T.Text] -> T.Text
freshTargetName used =
    case [cand | cand <- "__synth_target__" : [T.pack ("__synth_target_" ++ show i ++ "__") | i <- [1 :: Int ..]], cand `notElem` used] of
        (c : _) -> c
        [] -> "__synth_target__"

hasConflictingPairs :: (Eq a, Eq b) => [(a, b)] -> Bool
hasConflictingPairs [] = False
hasConflictingPairs ((k, v) : rest) =
    any (\(k', v') -> k == k' && v /= v') rest || hasConflictingPairs rest

formatAmbiguous :: forall a. (Columnable a) => [Candidate (Expr a)] -> DataFrame -> String
formatAmbiguous cands row =
    unlines $
        [ "Ambiguous synthesis: multiple candidate programs agree on your examples"
        , "but disagree on this row:"
        , show row
        , "Candidate predictions on this row:"
        ]
            ++ [ "  - " ++ prettyPrint (candProgram c) ++ "  ->  " ++ predStr c
               | c <- L.take 4 cands
               ]
            ++ ["Add this input and its expected output to your examples to disambiguate."]
  where
    predStr c = case evalRowSafe @a row (candProgram c) of
        Just vec | not (V.null vec) -> show (vec V.! 0)
        _ -> "<error>"

-- | Open CEGIS loop accepting a custom IO counterexample oracle.
cegisWith ::
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    (Expr a -> IO (Maybe DataFrame)) ->
    Spec a ->
    IO (Outcome (Expr a))
cegisWith cfg grammar oracle spec =
    let initDf =
            let (n, _) = dataframeDimensions (spFrame spec)
             in if n > 0
                    then spFrame spec
                    else mdFrame (materializeDomain (scSeed cfg) (spDomain spec) (spFrame spec))
     in cegisWithOracle cfg oracle onFrame initDf
  where
    onFrame df =
        let active = spec{spFrame = df, spDomain = ExamplesOnly}
         in case spRequirement spec of
                ExactReq mEx cs -> synthesizeExactOnFrame cfg grammar active mEx cs
                StatisticalReq{} -> synthesize cfg grammar active

-- | Complete typed holes in a 'Sketch' against a 'Spec'.
complete ::
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Sketch a ->
    Outcome (Expr a)
complete = completeSketch

-- | Localize and repair a faulty 'Expr' using minimal AST edits.
repair ::
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Expr a ->
    Outcome (Expr a)
repair = repairExpr

-- | Find a lower-cost equivalent 'Expr' via 'hegg' and domain-guided search.
superoptimize ::
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Domain ->
    Expr a ->
    Outcome (Expr a)
superoptimize cfg grammar dom refExpr =
    superoptimizeExpr cfg dom refExpr (synthesize cfg grammar)

-- | Audit whether a candidate 'Expr' satisfies a 'Spec', returning a 'Verdict'.
verify ::
    (Columnable a) =>
    SynthesisConfig ->
    Spec a ->
    Expr a ->
    Verdict
verify = verifyCandidate

-- | Infer a multi-column lexicographic 'SortKey' from pairwise row orderings.
synthesizeSortKey ::
    SynthesisConfig ->
    Grammar ->
    DataFrame ->
    [(Int, Int)] ->
    Outcome SortKey
synthesizeSortKey = synthesizeSortKeyImpl

-- | Sort a 'DataFrame' using an inferred 'SortKey'.
sortByKey :: SortKey -> DataFrame -> DataFrame
sortByKey = sortByKeyImpl

-- | Discover non-tautological Boolean schema laws deduplicated via 'hegg'.
discoverInvariants ::
    SynthesisConfig -> Grammar -> DataFrame -> [Candidate (Expr Bool)]
discoverInvariants = discoverInvariantsImpl

-- | A short rule matching the rows where the target holds and few others.
synthesizeRules ::
    RuleConfig ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    Expr Bool ->
    DataFrame ->
    RuleSet
synthesizeRules rc cfg grammar inputs label df =
    synthesizeRulesImpl rc cfg grammar inputs (labelVector label df) df

-- | Text keys that put positive rows, not negative ones, in large groups.
synthesizeKey ::
    RuleConfig ->
    SynthesisConfig ->
    Grammar ->
    [T.Text] ->
    Int ->
    Expr Bool ->
    DataFrame ->
    [GroupKey]
synthesizeKey rc cfg grammar inputs minGroup label df =
    synthesizeKeyImpl rc cfg grammar inputs minGroup (labelVector label df) df

-- | The target on every row; a target that cannot be evaluated is an error.
labelVector :: Expr Bool -> DataFrame -> V.Vector Bool
labelVector label df = evalOrThrow df label

-- | Fitted estimator produced by @fit cfg target df@ via 'DataFrame.Model'.
data SynthesizedModel = SynthesizedModel
    { smBest :: !(Expr Double)
    , smScore :: !Double
    , smCandidates :: ![Candidate (Expr Double)]
    }
    deriving (Show)

instance Fit SynthesisConfig (Expr Double) where
    type ModelOf SynthesisConfig (Expr Double) = SynthesizedModel
    fit cfg target df =
        let spec = tracking (scObjective cfg) target df
            grammar = symbolicRegression
         in case synthesize cfg grammar spec of
                Solved best rest ->
                    let s = case candVerdict best of
                            Score v -> v
                            _ -> 0.0
                     in SynthesizedModel
                            { smBest = candProgram best
                            , smScore = s
                            , smCandidates = best : rest
                            }
                _ ->
                    SynthesizedModel
                        { smBest = Lit 0.0
                        , smScore = -(1 / 0)
                        , smCandidates = []
                        }

instance Predict SynthesizedModel where
    type Prediction SynthesizedModel = Expr Double
    predict = smBest

-- | Package top-K synthesized features into a reusable 'Transform'.
synthesizedTransform :: T.Text -> Int -> SynthesizedModel -> Transform
synthesizedTransform prefix k model =
    Transform
        [ (prefix <> "_" <> T.pack (show idx), SomeExpr (candProgram c))
        | (idx, c) <- zip [1 :: Int ..] (L.take (max 0 k) (smCandidates model))
        ]

-- | Every scored candidate for a statistical spec, best first.
statisticalCandidates ::
    SynthesisConfig ->
    Grammar ->
    Spec Double ->
    VU.Vector Double ->
    LossObjective ->
    [Candidate (Expr Double)]
statisticalCandidates cfg grammar spec fullTarget obj
    | VU.null fullTarget = []
    | otherwise =
        let seedCtx = buildSeedContext df (specInputNames spec) [] (Just target)
         in case enumerateBank cfg grammar seedCtx df of
                EnumResult mb _ ->
                    let bankEntries = lookupEntries @Double mb
                        bankPairs =
                            [ (optimizeExpr (beExpr b), VU.convert (beOut b))
                            | b <- bankEntries
                            ]
                        basisPool =
                            [ (beExpr b, VU.convert (beOut b), beCost b)
                            | b <- bankEntries
                            ]
                        cc = gConstantConfig grammar
                        linearFits =
                            if cdFitLinear cc
                                then
                                    [ (e, v)
                                    | (e, v, _) <-
                                        fitSparseLinear
                                            (cdMaxLinearTerms cc)
                                            (cdSnapTolerance cc)
                                            basisPool
                                            target
                                    ]
                                else []
                        nonlinearFits =
                            if cdFitNonlinear cc
                                then
                                    [ (e, v)
                                    | (e, v, _) <-
                                        fitNonlinearTemplates
                                            (cdMaxNonlinearParams cc)
                                            (cdSnapTolerance cc)
                                            (sctxDoubleCols seedCtx)
                                            target
                                    ]
                                else []
                        piecewiseFits =
                            if cdFitLinear cc && hasConditionalProd grammar
                                then
                                    [ (e, v)
                                    | (e, v, _) <-
                                        synthesizePiecewiseDouble
                                            (cdSnapTolerance cc)
                                            (sctxDoubleCols seedCtx)
                                            target
                                    ]
                                else []
                        armFits =
                            if cdFitLinear cc && hasConditionalProd grammar
                                then
                                    [ (e, v)
                                    | (e, v, _) <-
                                        piecewiseArms
                                            (cdSnapTolerance cc)
                                            (lookupEntries @Bool mb)
                                            basisPool
                                            target
                                    ]
                                else []
                        allRaw =
                            linearFits ++ nonlinearFits ++ piecewiseFits ++ armFits ++ bankPairs
                        ranked = rankStatisticalCandidates (scCost cfg) obj target allRaw
                     in rescore ranked
  where
    -- Search on a row sample; the reported scores come from the full frame.
    fullDf = spFrame spec
    n = VU.length fullTarget
    rows = sampleRows statisticalSampleCap [] n
    sampled = n > statisticalSampleCap
    df = if sampled then selectRows rows fullDf else fullDf
    target = if sampled then VU.fromList (map (fullTarget VU.!) rows) else fullTarget
    -- Same ranking rule as on the sample, now with full-frame outputs.
    rescore ranked
        | not sampled = ranked
        | otherwise =
            rankStatisticalCandidates
                (scCost cfg)
                obj
                fullTarget
                (mapMaybe onFull (L.take 64 ranked ++ L.take 32 (L.sortOn candCost ranked)))
    onFull c = do
        v <- evalRowSafe fullDf (candProgram c)
        pure (candProgram c, VU.convert v)

statisticalSampleCap, exactSampleCap :: Int
statisticalSampleCap = 2048
exactSampleCap = 512

synthesizeExactOnFrame ::
    forall a.
    (Columnable a) =>
    SynthesisConfig ->
    Grammar ->
    Spec a ->
    Maybe (V.Vector (Maybe a)) ->
    [Expr a -> Expr Bool] ->
    Outcome (Expr a)
synthesizeExactOnFrame cfg grammar spec givenExamples constraints =
    deepen sizes
  where
    -- A conditional of cost c waits until no direct program can cost <= c.
    sizes = takeWhile (< scMaxSize cfg) [3, 5, 7, 9] ++ [scMaxSize cfg]
    isTextTarget = isJust (testEquality (typeRep @a) (typeRep @T.Text))
    initCursor = initEnumCursor goal cfg grammar seedCtx df
    deductiveFast =
        if scStrategy cfg == Adaptive
            then deductiveCandidates df inCols labelledPairs
            else []
    deepen = go Nothing initCursor
    go held _ [] = fromMaybe NoProgram held
    go held cur (size : rest) =
        let cur' = advanceEnumCursor goal cfg grammar df size cur
            -- For Text targets, defer deductive mixing until size >= 5.
            allowDeductive = not isTextTarget || size >= 5 || null rest
         in case exactRound (isNothing held) allowDeductive cur' of
                NoProgram -> go held cur' rest
                BudgetExceeded -> fromMaybe BudgetExceeded held
                out -> case held of
                    -- Prefer non-constant, unconditional, or cheaper direct.
                    Just kept
                        | isTextTarget && isConstantOutcome kept && not (isConstantOutcome out) -> out
                        | isTextTarget && isConstantOutcome kept && size < 7 -> go held cur' rest
                        | isTextTarget && viaStun kept && not (viaStun out) -> out
                        | bestCost out < bestCost kept -> out
                        | otherwise -> kept
                    Nothing
                        | isTextTarget && isConstantOutcome out && size < 7 ->
                            go (Just out) cur' rest
                        | not (viaStun out) -> out
                        | otherwise ->
                            let nextRounds =
                                    if isTextTarget
                                        then takeWhile (<= 7) rest
                                        else roundsUpTo (bestCost out) rest
                             in go (Just out) cur' nextRounds
    isConstantOutcome out = case out of
        Solved c _ -> S.null (referencedCols (candProgram c))
        Ambiguous (c : _) _ -> S.null (referencedCols (candProgram c))
        _ -> False
    -- Rounds that can still hold a direct program of at most this cost.
    roundsUpTo c rest = case scCost cfg of
        SizeCost ->
            let (below, above) = span (< c) rest
             in below ++ take 1 above
        _ -> rest
    viaStun out = case out of
        Solved c _ -> isConditional (candProgram c)
        _ -> False
    bestCost out = case out of
        Solved c _ -> candCost c
        _ -> 0
    isConditional e = case e of
        If{} -> True
        _ -> False
    fullDf = spFrame spec
    nFull = fst (dataframeDimensions fullDf)
    -- Rows added after the examples were given carry no label.
    fullExamples = fmap (\wv -> V.generate nFull (fromMaybe Nothing . (wv V.!?))) givenExamples
    labelledRows = case fullExamples of
        Nothing -> []
        Just wv -> [i | (i, Just _) <- zip [0 :: Int ..] (V.toList wv)]
    -- Search on a row sample that keeps labelled rows; verify on every row.
    rows = sampleRows exactSampleCap labelledRows nFull
    sampled = nFull > exactSampleCap
    df = if sampled then selectRows rows fullDf else fullDf
    mExamples
        | sampled =
            fmap (\wv -> V.fromList [wv V.! i | i <- rows, i < V.length wv]) fullExamples
        | otherwise = fullExamples
    nRows = fst (dataframeDimensions df)
    inCols = specInputNames spec
    labelledPairs = case mExamples of
        Nothing -> []
        Just wv -> [(i, v) | (i, Just v) <- zip [0 :: Int ..] (V.toList wv)]
    seedCtx =
        buildSeedContext
            df
            inCols
            (extractTextOuts labelledPairs)
            (extractDoubleTarget nRows labelledPairs)
    -- Programs matching every labelled row are kept even in a full layer.
    goal = case mExamples of
        Just wv | not (null labelledPairs) -> Just (Goal (vecMatchesExamples (Just wv)))
        _ -> Nothing
    exactRound allowStun allowDeductive cur =
        let mb = esBank (ecState cur)
            status = ecStatus cur
            bankMatches = matchingBankEntries df mExamples constraints mb
            bankDag =
                if allowDeductive
                    then bankDagCandidates df inCols labelledPairs mb
                    else []
            constFits =
                constantDiscoveryExact grammar seedCtx df labelledPairs constraints mb
            direct =
                (if allowDeductive then deductiveFast else [])
                    ++ bankDag
                    ++ constFits
                    ++ bankMatches
            stunMatches =
                if allowStun
                    && ( shouldTryPiecewise cfg grammar direct
                            || (isTextTarget && null direct && allowDeductive && length labelledPairs >= 2)
                       )
                    then piecewiseCandidates df inCols nRows mExamples constraints mb
                    else []
            verified =
                [ Candidate e (costOfExpr (scCost cfg) e) verdict
                | e <- dedupByPretty (map optimizeExpr (direct ++ stunMatches))
                , constraintsHoldOn df constraints e
                , let verdict = verifyCandidate cfg spec e
                , not (isRefutedVerdict verdict)
                ]
            sorted = rankExactCandidates df labelledPairs verified
         in case sorted of
                [] -> case status of
                    SearchExhausted -> NoProgram
                    SearchBudgetHit -> BudgetExceeded
                (best : rest) ->
                    case checkDisambiguation df mExamples (best : rest) of
                        Just (disagreeing, splitRowDf) ->
                            Ambiguous disagreeing splitRowDf
                        Nothing ->
                            Solved best (L.take (scAlternatives cfg) rest)

-- | Rank exact candidates by BlinkFill score for Text, or cost for other types.
rankExactCandidates ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    [(Int, a)] ->
    [Candidate (Expr a)] ->
    [Candidate (Expr a)]
rankExactCandidates df labelled cands
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        L.sortOn (blinkFillRankKey df labelled) cands
    | otherwise =
        L.sortOn (\c -> (candCost c, prettyPrint (candProgram c))) cands

blinkFillRankKey ::
    DataFrame ->
    [(Int, T.Text)] ->
    Candidate (Expr T.Text) ->
    (Int, Down Int, Down Int, Int, String)
blinkFillRankKey df labelled c =
    let e = candProgram c
        usedCols = S.size (referencedCols e)
        constTier = if usedCols == 0 then 1 else 0
        pieces = splitConcatPieces e
        bfScore = sum (map (pieceBlinkFillScore df labelled) pieces)
        -- Quantize to 1e-4 so floating-point noise does not perturb ties.
        quantScore = round (bfScore * 10000.0) :: Int
     in (constTier, Down quantScore, Down usedCols, candCost c, prettyPrint e)

-- | BlinkFill [4] piece score averaged over labelled examples.
pieceBlinkFillScore :: DataFrame -> [(Int, T.Text)] -> Expr T.Text -> Double
pieceBlinkFillScore df labelled piece =
    let weight = if S.null (referencedCols piece) then 0.1 else 1.5
        avgLen = case evalRowSafe @T.Text df piece of
            Nothing -> 0.0
            Just vec ->
                let lens =
                        [ fromIntegral (T.length (vec V.! i)) :: Double
                        | (i, _) <- labelled
                        , i < V.length vec
                        ]
                 in if null lens then 0.0 else sum lens / fromIntegral (length lens)
     in weight * avgLen * avgLen

splitConcatPieces :: Expr T.Text -> [Expr T.Text]
splitConcatPieces expr = case expr of
    Binary op (l :: Expr x) (r :: Expr y)
        | binarySymbol op == Just "++"
        , Just Refl <- testEquality (typeRep @x) (typeRep @T.Text)
        , Just Refl <- testEquality (typeRep @y) (typeRep @T.Text) ->
            splitConcatPieces l ++ splitConcatPieces r
    _ -> [expr]

referencedCols :: Expr x -> S.Set T.Text
referencedCols expr = case expr of
    Col nm -> S.singleton nm
    _ -> S.unions (foldChildren (\child -> [referencedCols child]) expr)

extractTextOuts :: forall a. (Columnable a) => [(Int, a)] -> [T.Text]
extractTextOuts pairs
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = map snd pairs
    | otherwise = []

extractDoubleTarget ::
    forall a. (Columnable a) => Int -> [(Int, a)] -> Maybe (VU.Vector Double)
extractDoubleTarget nRows pairs
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double)
    , length pairs == nRows && nRows > 0 =
        Just (VU.fromList (map snd pairs))
    | otherwise = Nothing

deductiveCandidates ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    [T.Text] ->
    [(Int, a)] ->
    [Expr a]
deductiveCandidates df inCols labelled
    | null labelled = []
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        synthesizeTextDeductive df inCols labelled
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        synthesizeIntFromTextDeductive df inCols labelled
    | otherwise = []

bankDagCandidates ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    [T.Text] ->
    [(Int, a)] ->
    MultiBank ->
    [Expr a]
bankDagCandidates df inCols labelled mb
    | null labelled = []
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        synthesizeBankConcatDAG df inCols labelled (lookupEntries @T.Text mb)
    | otherwise = []

constantDiscoveryExact ::
    forall a.
    (Columnable a) =>
    Grammar ->
    SeedContext ->
    DataFrame ->
    [(Int, a)] ->
    [Expr a -> Expr Bool] ->
    MultiBank ->
    [Expr a]
constantDiscoveryExact grammar seedCtx df labelled constraints mb
    | length labelled < 2 = []
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , cdFitLinear cc =
        let idxs = map fst labelled
            tgt = VU.fromList (map snd labelled)
            pool =
                [ (beExpr b, VU.fromList [beOut b V.! i | i <- idxs], beCost b)
                | b <- lookupEntries @Int mb
                ]
         in [ e
            | (e, _) <- fitExactIntLinear (cdMaxLinearTerms cc) pool tgt
            , constraintsHoldOn df constraints e
            ]
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        let idxs = map fst labelled
            tgt = VU.fromList (map snd labelled)
            sliceD v = VU.fromList [v VU.! i | i <- idxs]
            subCols = [(nm, sliceD v) | (nm, v) <- sctxDoubleCols seedCtx]
            pool =
                [ (beExpr b, VU.fromList [beOut b V.! i | i <- idxs], beCost b)
                | b <- lookupEntries @Double mb
                ]
            lin =
                if cdFitLinear cc
                    then fitSparseLinear (cdMaxLinearTerms cc) (cdSnapTolerance cc) pool tgt
                    else []
            nonlin =
                if cdFitNonlinear cc
                    then
                        fitNonlinearTemplates (cdMaxNonlinearParams cc) (cdSnapTolerance cc) subCols tgt
                    else []
            pw =
                if cdFitLinear cc && hasConditionalProd grammar
                    then synthesizePiecewiseDouble (cdSnapTolerance cc) subCols tgt
                    else []
            tolScale =
                let maxY = VU.foldl' (\m y -> max m (abs y)) 1.0 tgt
                 in 1e-10 * maxY * maxY
         in [ e
            | (e, _, mse) <- lin ++ nonlin ++ pw
            , mse <= tolScale
            , matchesLabelledDouble df labelled e
            , constraintsHoldOn df constraints e
            ]
    | otherwise = []
  where
    cc = gConstantConfig grammar

matchesLabelledDouble :: DataFrame -> [(Int, Double)] -> Expr Double -> Bool
matchesLabelledDouble df labelled expr = case evalRowSafe @Double df expr of
    Nothing -> False
    Just outV ->
        all
            ( \(i, w) ->
                i < V.length outV && abs ((outV V.! i) - w) <= 1e-5 * max 1.0 (abs w)
            )
            labelled

matchingBankEntries ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    Maybe (V.Vector (Maybe a)) ->
    [Expr a -> Expr Bool] ->
    MultiBank ->
    [Expr a]
matchingBankEntries df mExamples constraints mb =
    [ beExpr b
    | b <- lookupEntries @a mb
    , vecMatchesExamples mExamples (beOut b)
    , constraintsHoldOn df constraints (beExpr b)
    ]

vecMatchesExamples ::
    forall a. (Columnable a) => Maybe (V.Vector (Maybe a)) -> V.Vector a -> Bool
vecMatchesExamples Nothing _ = True
vecMatchesExamples (Just wantVec) gotVec =
    and
        [ case wantVec V.! i of
            Nothing -> True
            Just w -> sameValue (gotVec V.! i) w
        | i <- [0 .. min (V.length wantVec) (V.length gotVec) - 1]
        ]

shouldTryPiecewise :: SynthesisConfig -> Grammar -> [Expr a] -> Bool
shouldTryPiecewise cfg grammar found = case scStrategy cfg of
    Enumerative -> False
    Piecewise -> True
    _ -> null found && hasConditionalProd grammar

hasConditionalProd :: Grammar -> Bool
hasConditionalProd g = any (\r -> grammarRuleName r == "if") (gRules g)

piecewiseCandidates ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    [T.Text] ->
    Int ->
    Maybe (V.Vector (Maybe a)) ->
    [Expr a -> Expr Bool] ->
    MultiBank ->
    [Expr a]
piecewiseCandidates df inCols nRows mExamples constraints mb
    | nRows == 0 = []
    | null constraints =
        let reqRows = case mExamples of
                Nothing -> IS.fromAscList [0 .. nRows - 1]
                Just wv ->
                    IS.fromAscList
                        [ i
                        | (i, Just _) <- zip [0 ..] (V.toList wv)
                        ]
         in unifyPiecewise 3 reqRows exRowOk valEntries predEntries
    | otherwise =
        let allRows = IS.fromAscList [0 .. nRows - 1]
            passingRows b =
                let outVec = beOut b
                    exMask =
                        IS.fromAscList
                            [ i
                            | i <- [0 .. min nRows (V.length outVec) - 1]
                            , exRowOk outVec i
                            ]
                    conMask = case checkConstraintsRows df constraints (beExpr b) of
                        Nothing -> IS.empty
                        Just bad -> IS.difference allRows (IS.fromList bad)
                 in IS.intersection exMask conMask
            annotatedVals =
                [ CoveredCandidate (beExpr b) (beCost b) (passingRows b)
                | b <- L.take 64 valEntries
                ]
         in unifyPiecewiseMasks 2 allRows annotatedVals predEntries
  where
    rawVals = lookupEntries @a mb
    valEntries
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
            let nonConsts = filter (not . S.null . referencedCols . beExpr) rawVals
                consts = filter (S.null . referencedCols . beExpr) rawVals
                -- Allow literal fallback arms only on low-cardinality outputs.
                outLits = case mExamples of
                    Nothing -> []
                    Just wv ->
                        let outs = L.nub (catMaybes (V.toList wv))
                            nLab = length [() | Just _ <- V.toList wv]
                            shortOrRepeated =
                                all (\o -> T.length o <= 16) outs
                                    && (length outs < nLab || any T.null outs || all (\o -> T.length o <= 2) outs)
                         in if shortOrRepeated
                                then
                                    [ BankEntry (Lit o) 20 vec h
                                    | o <- take 4 outs
                                    , Just (vec, h) <- [evalHashed @T.Text df (Lit o)]
                                    ]
                                else []
             in nonConsts ++ consts ++ outLits
        | otherwise = rawVals
    predEntries =
        let basePreds = lookupEntries @Bool mb
         in case testEquality (typeRep @a) (typeRep @T.Text) of
                Just Refl -> basePreds ++ textInputPredicates df inCols mExamples
                Nothing -> basePreds
    exRowOk outVec i = case mExamples of
        Nothing -> True
        Just wv -> case wv V.! i of
            Nothing -> True
            Just w -> sameValue (outVec V.! i) w

-- | Synthesize string predicates for decision-tree case splitting.
textInputPredicates ::
    DataFrame -> [T.Text] -> Maybe (V.Vector (Maybe T.Text)) -> [BankEntry Bool]
textInputPredicates df inCols mExamples =
    let labIdxs = case mExamples of
            Nothing -> []
            Just wv -> [i | (i, Just _) <- zip [0 :: Int ..] (V.toList wv)]
        mkPred cost e = case evalHashed @Bool df e of
            Just (vec, h)
                | not (V.null vec)
                , let labBools = [vec V.! i | i <- labIdxs, i < V.length vec]
                , or labBools && any not labBools ->
                    Just (BankEntry e cost vec h)
            _ -> Nothing
        predsForCol nm = case getColumn nm df of
            Just col -> case toVector @T.Text @V.Vector col of
                Right vec ->
                    let c = Col nm :: Expr T.Text
                        labIns = L.nub [vec V.! i | i <- labIdxs, i < V.length vec]
                        delimChecks =
                            [ (2, F.positionOf First rx BeforeMatch c .<. F.textLength c)
                            | (tok, rx) <-
                                [ (", ", ", ")
                                , (",", ",")
                                , ("(", "\\(")
                                , (")", "\\)")
                                , ("-", "-")
                                , ("/", "/")
                                , ("\\", "\\\\")
                                , (".", "\\.")
                                , (":", ":")
                                , (" ", " ")
                                , ("@", "@")
                                ]
                            , any (T.isInfixOf tok) labIns
                            ]
                        classChecks =
                            (2, F.digits c .==. c)
                                : case evalRowSafe @T.Text df (F.charShape c) of
                                    Just shapeVec ->
                                        let labShapes =
                                                L.nub
                                                    [ shapeVec V.! i
                                                    | i <- labIdxs
                                                    , i < V.length shapeVec
                                                    ]
                                         in [(2, F.charShape c .==. Lit sh) | sh <- take 4 labShapes]
                                    Nothing -> []
                        -- Exact match only for values repeating in the column, at higher cost
                        -- so structural predicates are always preferred when they separate equally well.
                        allVals = V.toList vec
                        repeatsInCol v = length (filter (== v) allVals) >= 2
                        valChecks =
                            [(6, c .==. Lit v) | v <- take 6 labIns, repeatsInCol v]
                                ++ [ (6, F.textLength c .==. Lit l)
                                   | l <- take 4 (L.nub (map T.length labIns))
                                   , length (filter (\x -> T.length x == l) allVals) >= 2
                                   ]
                     in catMaybes [mkPred cost e | (cost, e) <- delimChecks ++ classChecks ++ valChecks]
                Left _ -> []
            Nothing -> []
     in concatMap predsForCol inCols

constraintsHoldOn ::
    (Columnable a) => DataFrame -> [Expr a -> Expr Bool] -> Expr a -> Bool
constraintsHoldOn _ [] _ = True
constraintsHoldOn df cs e = case checkConstraintsRows df cs e of
    Just [] -> True
    _ -> False

isRefutedVerdict :: Verdict -> Bool
isRefutedVerdict (Refuted _) = True
isRefutedVerdict _ = False

checkDisambiguation ::
    forall a.
    (Columnable a) =>
    DataFrame ->
    Maybe (V.Vector (Maybe a)) ->
    [Candidate (Expr a)] ->
    Maybe ([Candidate (Expr a)], DataFrame)
checkDisambiguation _ Nothing _ = Nothing
checkDisambiguation df (Just wantVec) cands
    | null unlabelledIdxs || length topPool < 2 = Nothing
    | otherwise = findSplittingRow unlabelledIdxs
  where
    unlabelledIdxs = [i | (i, Nothing) <- zip [0 :: Int ..] (V.toList wantVec)]
    minIfDepth = minimum (map (ifBranches . candProgram) cands)
    simplerCands = filter (\c -> ifBranches (candProgram c) <= minIfDepth) cands
    minCost = minimum (map candCost simplerCands)
    topPool =
        L.take 16 $
            filter (\c -> candCost c <= minCost + 4) simplerCands
    ifBranches :: Expr x -> Int
    ifBranches (If _ t f) = 1 + ifBranches t + ifBranches f
    ifBranches _ = 0
    evaluated =
        catMaybes
            [ evalRowSafe @a df (candProgram c) >>= \v -> Just (c, v)
            | c <- topPool
            ]
    findSplittingRow [] = Nothing
    findSplittingRow (idx : rest) =
        let valsAtIdx =
                [ (c, vec V.! idx)
                | (c, vec) <- evaluated
                , idx < V.length vec
                ]
            distinct = dedupDisagreeing valsAtIdx
         in if length distinct >= 2
                then Just (map fst distinct, selectRows [idx] df)
                else findSplittingRow rest
    dedupDisagreeing = go []
      where
        go acc [] = reverse acc
        go acc ((c, v) : xs)
            | v `elem` map snd acc = go acc xs
            | otherwise = go ((c, v) : acc) xs

dedupByPretty :: [Expr a] -> [Expr a]
dedupByPretty = go []
  where
    go acc [] = reverse acc
    go acc (e : es)
        | prettyPrint e `elem` map prettyPrint acc = go acc es
        | otherwise = go (e : acc) es
