{-# LANGUAGE BangPatterns #-}

-- | Equality-saturation genetic programming search over SRExpr backed by hegg.
module DataFrame.SymbolicRegression.GP (
    GPParams (..),
    runGP,
) where

import qualified Data.IntMap.Strict as IM
import Data.List (minimumBy, sortBy)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Ord (comparing)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import Data.Equality.Graph (ClassId)

import DataFrame.Random (Gen, nextDouble, nextIntR)
import DataFrame.SymbolicRegression.EGraph (
    SREGraph,
    compactSREGraph,
    egraphNodeCount,
    emptySREGraph,
    fromSkeleton,
    insertSkeleton,
    lookupCanonical,
    saturateSREGraph,
 )
import DataFrame.SymbolicRegression.Expr
import DataFrame.SymbolicRegression.Optimize (
    algebraicSeeds,
    fitCandidate,
    fitLinearScale,
    fitLinearScaleRungs,
 )
import DataFrame.SymbolicRegression.Simplify (simplify)

-- | GP hyper-parameters resolved from the public config.
data GPParams = GPParams
    { gpFeats :: !(V.Vector (VU.Vector Double))
    , gpN :: !Int
    , gpTarget :: !(VU.Vector Double)
    , gpNVars :: !Int
    , gpUnOps :: ![UnOp]
    , gpPopSize :: !Int
    , gpGenerations :: !Int
    , gpMaxSize :: !Int
    , gpTournament :: !Int
    , gpCrossoverP :: !Double
    , gpMutationP :: !Double
    , gpOptimizeP :: !Double
    , gpParsimony :: !Double
    }

type Individual = (ClassId, SRExpr, Double)

data SearchState = SearchState
    { ssEGraph :: !SREGraph
    , ssCache :: !(IM.IntMap (SRExpr, Double))
    , ssArchive :: !(M.Map Int [(ClassId, Double, SRExpr)])
    , ssGen :: !Gen
    }

-- | Run the e-graph GP search; returns @(best, pareto front, generations run)@.
runGP :: GPParams -> Gen -> (SRExpr, [(Int, Double, SRExpr)], Int)
runGP p g0 =
    let !varY = targetVariance (gpN p) (gpTarget p)
        st0 =
            SearchState
                { ssEGraph = emptySREGraph (gpUnOps p)
                , ssCache = IM.empty
                , ssArchive = M.empty
                , ssGen = g0
                }
        (rawInit, g1) = initPop p varY g0
        (pop0, st1) = evalBatch p varY True rawInit st0{ssGen = g1}
        st2 = saturateAndReconcile p varY pop0 st1
        (_, finalSt, gensRun) = loop 0 0 varY pop0 st2
        rawFront =
            [ (sz, mse, e)
            | (sz, entries) <- M.toList (ssArchive finalSt)
            , (_, mse, e) <- entries
            ]
        front = nonDominated varY (sortBy (comparing fst3) rawFront)
        best = bestOfArchive (ssArchive finalSt)
     in (best, front, gensRun)
  where
    fst3 (a, _, _) = a
    -- Keep larger expressions only when they improve MSE beyond machine rounding.
    nonDominated !varY = go (1 / 0)
      where
        !eps = 1e-15 * max 1e-12 varY
        go _ [] = []
        go bestMse (c@(_, mse, _) : rest)
            | mse < bestMse - eps = c : go mse rest
            | otherwise = go bestMse rest
    bestOfArchive arch =
        let allEntries = concat (M.elems arch)
         in case allEntries of
                [] -> SConst 0
                xs ->
                    let (_, _, e) = minimumBy (comparing (\(_, m, _) -> m)) xs
                     in e
    hasExact arch varY =
        any
            (any (\(_, m, _) -> m <= 1e-22 * max 1e-12 varY))
            (M.elems arch)
    loop !gen !exactStreak !varY pop st
        | gen >= gpGenerations p = (pop, st, gen)
        | exactStreak >= 2 = (pop, st, gen)
        | otherwise =
            let (pop', st1) = nextGen p varY pop st
                st2 =
                    if even gen
                        then saturateAndReconcile p varY pop' st1
                        else st1
                !streak' = if hasExact (ssArchive st2) varY then exactStreak + 1 else 0
             in loop (gen + 1) streak' varY pop' st2

targetVariance :: Int -> VU.Vector Double -> Double
targetVariance n target
    | n <= 1 = 1.0
    | otherwise =
        let nD = fromIntegral n
            mu = VU.sum target / nD
            v = VU.foldl' (\s y -> let d = y - mu in s + d * d) 0 target / nD
         in if isNaN v || isInfinite v || v < 1e-12 then 1.0 else v

fitness :: GPParams -> Double -> Individual -> Double
fitness p !varY (_, e, mse) =
    (mse / varY) + gpParsimony p * fromIntegral (srSize e)

-- | Evaluate a candidate through the hegg skeleton e-graph and cache.
evalCandidate ::
    GPParams ->
    Double ->
    Bool ->
    SRExpr ->
    SearchState ->
    (Individual, SearchState)
evalCandidate p !varY forceOpt rawExpr st0 =
    let e0 = simplify rawExpr
        capped = if srSize e0 > gpMaxSize p then SConst 0 else e0
        (cid, minExpr, nParams, sreg1) = insertSkeleton capped (ssEGraph st0)
     in case IM.lookup cid (ssCache st0) of
            Just (cachedE, cachedMse) ->
                -- Quick O(N) check in case rawExpr carries sharper constants than cache
                let (quickE, quickMse) =
                        if capped == minExpr
                            then (cachedE, cachedMse)
                            else fitLinearScale (gpFeats p) (gpN p) (gpTarget p) varY (gpMaxSize p) capped
                 in if quickMse < cachedMse - 1e-14 * varY && srSize quickE <= gpMaxSize p
                        then
                            let (cidQ, _, _, sreg2) = insertSkeleton quickE sreg1
                                cache' =
                                    IM.insert cidQ (quickE, quickMse) $
                                        IM.insert cid (quickE, quickMse) (ssCache st0)
                                arch' = archiveInsert (gpMaxSize p) cidQ quickE quickMse (ssArchive st0)
                             in ( (cidQ, quickE, quickMse)
                                , st0{ssEGraph = sreg2, ssCache = cache', ssArchive = arch'}
                                )
                        else ((cid, cachedE, cachedMse), st0{ssEGraph = sreg1})
            Nothing ->
                let (r, g1) = nextDouble (ssGen st0)
                    doFullOpt =
                        forceOpt
                            || nParams == 0
                            || (nParams <= 5 && r < max 0.55 (gpOptimizeP p))
                            || r < gpOptimizeP p
                    (fittedE, fittedMse, rungs, g2) =
                        if doFullOpt
                            then
                                let iters = if forceOpt then 25 else 18
                                    retries = if nParams >= 1 && nParams <= 4 then 1 else 0
                                    (_, baseRungs) =
                                        if nParams == 0
                                            then
                                                fitLinearScaleRungs
                                                    (gpFeats p)
                                                    (gpN p)
                                                    (gpTarget p)
                                                    varY
                                                    (gpMaxSize p)
                                                    minExpr
                                            else ((minExpr, 1 / 0), [])
                                    (fE, fM, g1') =
                                        fitCandidate
                                            (gpFeats p)
                                            (gpN p)
                                            (gpTarget p)
                                            varY
                                            (gpMaxSize p)
                                            iters
                                            retries
                                            minExpr
                                            g1
                                 in (fE, fM, baseRungs, g1')
                            else
                                let ((scE, scM), baseRungs) =
                                        fitLinearScaleRungs
                                            (gpFeats p)
                                            (gpN p)
                                            (gpTarget p)
                                            varY
                                            (gpMaxSize p)
                                            minExpr
                                 in (scE, scM, baseRungs, g1)
                    (cidF, _, _, sreg2) = insertSkeleton fittedE sreg1
                    (sreg3, archWithRungs) =
                        L.foldl'
                            ( \(sg, ar) (rE, rM) ->
                                let (cR, _, _, sg') = insertSkeleton rE sg
                                 in (sg', archiveInsert (gpMaxSize p) cR rE rM ar)
                            )
                            (sreg2, ssArchive st0)
                            rungs
                    cache' =
                        IM.insertWith betterPair cidF (fittedE, fittedMse) $
                            IM.insertWith betterPair cid (fittedE, fittedMse) (ssCache st0)
                    arch' = archiveInsert (gpMaxSize p) cidF fittedE fittedMse archWithRungs
                 in ( (cidF, fittedE, fittedMse)
                    , st0
                        { ssEGraph = sreg3
                        , ssCache = cache'
                        , ssArchive = arch'
                        , ssGen = g2
                        }
                    )
  where
    betterPair newP@(_, m1) oldP@(_, m2) = if m1 < m2 then newP else oldP

evalBatch ::
    GPParams ->
    Double ->
    Bool ->
    [SRExpr] ->
    SearchState ->
    ([Individual], SearchState)
evalBatch p !varY forceOpt exprs = go exprs []
  where
    go [] acc st = (reverse acc, st)
    go (e : es) acc st =
        let (ind, st') = evalCandidate p varY forceOpt e st
         in go es (ind : acc) st'

-- | Keep up to 2 distinct e-classes per AST size tier.
archiveInsert ::
    Int ->
    ClassId ->
    SRExpr ->
    Double ->
    M.Map Int [(ClassId, Double, SRExpr)] ->
    M.Map Int [(ClassId, Double, SRExpr)]
archiveInsert maxSize cid expr mse arch
    | isNaN mse || isInfinite mse = arch
    | sz > maxSize = arch
    | otherwise = M.alter (Just . insertTier) sz arch
  where
    !eSimp = simplify expr
    !sz = srSize eSimp
    entry = (cid, mse, eSimp)
    insertTier Nothing = [entry]
    insertTier (Just existing) =
        let filtered = filter (\(c, _, _) -> c /= cid) existing
            merged =
                case [old | old@(c, _, _) <- existing, c == cid] of
                    ((_, oldM, _) : _) | oldM <= mse -> existing
                    _ -> entry : filtered
         in take 2 (L.sortBy (comparing (\(_, m, _) -> m)) merged)

-- | Run bounded hegg saturation, merge cache entries, and compact when large.
saturateAndReconcile ::
    GPParams -> Double -> [Individual] -> SearchState -> SearchState
saturateAndReconcile p !varY pop st0 =
    let sreg1 = saturateSREGraph 1 5500 (ssEGraph st0)
        -- Re-key cache by post-saturation canonical ClassId and upgrade to smaller skeletons
        reconciled =
            L.foldl'
                ( \acc (oldCid, (e, m)) ->
                    case lookupCanonical oldCid sreg1 of
                        Nothing -> acc
                        Just (newCid, minSkel, nP) ->
                            let candSkel = fromSkeleton [] minSkel
                                (eBest, mBest) =
                                    if nP == 0 && srSize candSkel < srSize e
                                        then
                                            let (scE, scM) =
                                                    fitLinearScale
                                                        (gpFeats p)
                                                        (gpN p)
                                                        (gpTarget p)
                                                        varY
                                                        (gpMaxSize p)
                                                        candSkel
                                             in if scM <= m + 1e-12 * varY && srSize scE < srSize e
                                                    then (scE, scM)
                                                    else (e, m)
                                        else (e, m)
                             in IM.insertWith
                                    (\newV@(_, m1) oldV@(_, m2) -> if m1 < m2 then newV else oldV)
                                    newCid
                                    (eBest, mBest)
                                    acc
                )
                IM.empty
                (IM.toList (ssCache st0))
        prevArchItems =
            [ (newCid, (e, m))
            | entries <- M.elems (ssArchive st0)
            , (oldCid, m, e) <- entries
            , Just (newCid, _, _) <- [lookupCanonical oldCid sreg1]
            ]
        arch1 =
            L.foldl'
                (\a (cid, (e, m)) -> archiveInsert (gpMaxSize p) cid e m a)
                M.empty
                (prevArchItems ++ IM.toList reconciled)
     in if egraphNodeCount sreg1 <= 5500
            then st0{ssEGraph = sreg1, ssCache = reconciled, ssArchive = arch1}
            else
                let archiveItems = [(e, m) | (_, m, e) <- concat (M.elems arch1)]
                    popItems = [(e, m) | (_, e, m) <- take 64 pop]
                    elitePairs = archiveItems ++ popItems
                    elites = map fst elitePairs
                    (newCids, sregCompact) = compactSREGraph elites sreg1
                    compactPairs = zip newCids elitePairs
                    compactCache =
                        L.foldl'
                            ( \acc (cid, (e, m)) ->
                                IM.insertWith
                                    (\n1@(_, m1) n2@(_, m2) -> if m1 < m2 then n1 else n2)
                                    cid
                                    (e, m)
                                    acc
                            )
                            IM.empty
                            compactPairs
                    archCompact =
                        L.foldl'
                            (\a (cid, (e, m)) -> archiveInsert (gpMaxSize p) cid e m a)
                            M.empty
                            compactPairs
                 in st0{ssEGraph = sregCompact, ssCache = compactCache, ssArchive = archCompact}

-- | Initial population: algebraic seeds + single variables + ramped random trees.
initPop :: GPParams -> Double -> Gen -> ([SRExpr], Gen)
initPop p _ g0 =
    let algSeeds =
            algebraicSeeds
                (gpFeats p)
                (gpN p)
                (gpTarget p)
                (gpUnOps p)
                (gpMaxSize p)
        meanY =
            if gpN p > 0
                then VU.sum (gpTarget p) / fromIntegral (gpN p)
                else 0
        varSeeds = SConst meanY : [SVar j | j <- [0 .. gpNVars p - 1]]
        detSeeds = take (max 4 (gpPopSize p `div` 4)) (algSeeds ++ varSeeds)
        remCount = max 1 (gpPopSize p - length detSeeds)
        (rndExprs, g1) = genRandom remCount [] g0
     in (detSeeds ++ rndExprs, g1)
  where
    genRandom 0 acc g = (acc, g)
    genRandom k acc g =
        let (depth, g1) = nextIntR (1, 4) g
            (e, g2) = randomExpr p depth g1
         in genRandom (k - 1) (e : acc) g2

randomExpr :: GPParams -> Int -> Gen -> (SRExpr, Gen)
randomExpr p depth g
    | depth <= 1 = randomLeaf p g
    | otherwise =
        let (r, g1) = nextDouble g
         in if r < 0.25
                then randomLeaf p g1
                else
                    let (isUn, g2) = nextDouble g1
                     in if isUn < 0.30 && not (null (gpUnOps p))
                            then
                                let (op, g3) = pickUnOp (gpUnOps p) g2
                                    (e, g4) = randomExpr p (depth - 1) g3
                                 in (SUn op e, g4)
                            else
                                let (oi, g3) = nextIntR (0, length allBinOps - 1) g2
                                    (a, g4) = randomExpr p (depth - 1) g3
                                    (b, g5) = randomExpr p (depth - 1) g4
                                 in (SBin (allBinOps !! oi) a b, g5)

-- | Favor algebraic unary operators slightly over transcendental ones when available.
pickUnOp :: [UnOp] -> Gen -> (UnOp, Gen)
pickUnOp ops g =
    let algOps = [op | op <- ops, op `elem` [SSquare, SRecip, SSqrt, SNeg, SCube]]
        (r, g1) = nextDouble g
     in if not (null algOps) && r < 0.55
            then
                let (i, g2) = nextIntR (0, length algOps - 1) g1
                 in (algOps !! i, g2)
            else
                let (i, g2) = nextIntR (0, length ops - 1) g1
                 in (ops !! i, g2)

randomLeaf :: GPParams -> Gen -> (SRExpr, Gen)
randomLeaf p g =
    let (r, g1) = nextDouble g
     in if r < 0.72 && gpNVars p > 0
            then let (j, g2) = nextIntR (0, gpNVars p - 1) g1 in (SVar j, g2)
            else let (c, g2) = nextDouble g1 in (SConst (c * 4 - 2), g2)

-- | Evolve one generation, combining Pareto archive elites with novel offspring.
nextGen ::
    GPParams ->
    Double ->
    [Individual] ->
    SearchState ->
    ([Individual], SearchState)
nextGen p !varY pop st0 =
    let paretoPool =
            [ (cid, e, m)
            | entries <- M.elems (ssArchive st0)
            , (cid, m, e) <- entries
            ]
        parentPool =
            if null paretoPool
                then pop
                else paretoPool ++ pop
        poolVec = V.fromList parentPool
        elites =
            take
                (min (gpPopSize p `div` 5) (length paretoPool))
                (L.sortBy (comparing (fitness p varY)) paretoPool)
        bestOne =
            case parentPool of
                [] -> (0, SConst 0, 1 / 0)
                xs -> minimumBy (comparing (fitness p varY)) xs
        survivors = if null elites then [bestOne] else elites
        needed = max 0 (gpPopSize p - length survivors)
        (children, st1) = breedLoop needed poolVec [] st0
     in (survivors ++ children, st1)
  where
    breedLoop 0 _ acc st = (acc, st)
    breedLoop k poolVec acc st =
        let (cand0, g1) = breed p varY poolVec (ssGen st)
            -- Novelty check: if skeleton already cached, try one extra mutation
            (cid0, _, _, sreg1) = insertSkeleton cand0 (ssEGraph st)
            (candFinal, g2) =
                if IM.member cid0 (ssCache st)
                    then
                        let (mCand, g1') = mutate p cand0 g1
                            sCand = simplify mCand
                         in if srSize sCand <= gpMaxSize p then (sCand, g1') else (cand0, g1')
                    else (cand0, g1)
            (ind, st') =
                evalCandidate
                    p
                    varY
                    False
                    candFinal
                    st{ssEGraph = sreg1, ssGen = g2}
         in breedLoop (k - 1) poolVec (ind : acc) st'

breed :: GPParams -> Double -> V.Vector Individual -> Gen -> (SRExpr, Gen)
breed p !varY pool g0 =
    let (pa, g1) = tournament p varY pool g0
        (doX, g2) = nextDouble g1
        (child, g3) =
            if doX < gpCrossoverP p
                then
                    let (pb, g2') = tournament p varY pool g2
                        (c, g3') = crossover pa pb g2'
                     in (c, g3')
                else (pa, g2)
        (doM, g4) = nextDouble g3
        (child', g5) =
            if doM < gpMutationP p then mutate p child g4 else (child, g4)
        sChild = simplify child'
        capped = if srSize sChild > gpMaxSize p then pa else sChild
     in (capped, g5)

tournament :: GPParams -> Double -> V.Vector Individual -> Gen -> (SRExpr, Gen)
tournament p !varY pool g0
    | n == 0 = (SConst 0, g0)
    | otherwise =
        let (i0, g1) = nextIntR (0, n - 1) g0
            best0 = pool V.! i0
            (winner, gFinal) = go (max 0 (gpTournament p - 1)) best0 g1
            (_, eWin, _) = winner
         in (eWin, gFinal)
  where
    !n = V.length pool
    go 0 best g = (best, g)
    go k best g =
        let (i, g') = nextIntR (0, n - 1) g
            cand = pool V.! i
            best' =
                if fitness p varY cand < fitness p varY best
                    then cand
                    else best
         in go (k - 1) best' g'

crossover :: SRExpr -> SRExpr -> Gen -> (SRExpr, Gen)
crossover a b g0 =
    let (ia, g1) = nextIntR (0, srSize a - 1) g0
        (ib, g2) = nextIntR (0, srSize b - 1) g1
        sub = subtreeAt ib b
     in (replaceAt ia a sub, g2)

-- | Multi-mode mutation: subtree replacement, point op/leaf swap, wrap, and hoist.
mutate :: GPParams -> SRExpr -> Gen -> (SRExpr, Gen)
mutate p e g0 =
    let (mode, g1) = nextDouble g0
     in if mode < 0.45
            then mutateSubtree p e g1
            else
                if mode < 0.70
                    then mutatePoint p e g1
                    else
                        if mode < 0.85
                            then mutateWrap p e g1
                            else mutateHoist e g1

mutateSubtree :: GPParams -> SRExpr -> Gen -> (SRExpr, Gen)
mutateSubtree p e g0 =
    let (i, g1) = nextIntR (0, srSize e - 1) g0
        (depth, g2) = nextIntR (1, 3) g1
        (newSub, g3) = randomExpr p depth g2
     in (replaceAt i e newSub, g3)

mutatePoint :: GPParams -> SRExpr -> Gen -> (SRExpr, Gen)
mutatePoint p e g0 =
    let (i, g1) = nextIntR (0, srSize e - 1) g0
        target = subtreeAt i e
        (replacement, g2) = case target of
            SVar _ -> randomLeaf p g1
            SConst c ->
                let (u, g1') = nextDouble g1
                 in (SConst (c * (0.5 + u) + (u - 0.5)), g1')
            SUn _ sub
                | not (null (gpUnOps p)) ->
                    let (op', g1') = pickUnOp (gpUnOps p) g1
                     in (SUn op' sub, g1')
                | otherwise -> (sub, g1)
            SBin _ l r ->
                let (oi, g1') = nextIntR (0, length allBinOps - 1) g1
                 in (SBin (allBinOps !! oi) l r, g1')
     in (replaceAt i e replacement, g2)

mutateWrap :: GPParams -> SRExpr -> Gen -> (SRExpr, Gen)
mutateWrap p e g0 =
    let (i, g1) = nextIntR (0, srSize e - 1) g0
        sub = subtreeAt i e
        (r, g2) = nextDouble g1
     in if r < 0.5 && not (null (gpUnOps p))
            then
                let (op, g3) = pickUnOp (gpUnOps p) g2
                 in (replaceAt i e (SUn op sub), g3)
            else
                let (oi, g3) = nextIntR (0, length allBinOps - 1) g2
                    (leaf, g4) = randomLeaf p g3
                    (side, g5) = nextDouble g4
                    wrapped =
                        if side < 0.5
                            then SBin (allBinOps !! oi) sub leaf
                            else SBin (allBinOps !! oi) leaf sub
                 in (replaceAt i e wrapped, g5)

mutateHoist :: SRExpr -> Gen -> (SRExpr, Gen)
mutateHoist e g0 =
    let (i, g1) = nextIntR (0, srSize e - 1) g0
        sub = subtreeAt i e
     in case sub of
            SUn _ child -> (replaceAt i e child, g1)
            SBin _ l r ->
                let (pickL, g2) = nextDouble g1
                 in (replaceAt i e (if pickL < 0.5 then l else r), g2)
            _ -> (e, g1)

subtreeAt :: Int -> SRExpr -> SRExpr
subtreeAt 0 e = e
subtreeAt i (SUn _ e) = subtreeAt (i - 1) e
subtreeAt i (SBin _ a b) =
    let sa = srSize a
     in if i <= sa then subtreeAt (i - 1) a else subtreeAt (i - 1 - sa) b
subtreeAt _ e = e

replaceAt :: Int -> SRExpr -> SRExpr -> SRExpr
replaceAt 0 _ new = new
replaceAt i (SUn op e) new = SUn op (replaceAt (i - 1) e new)
replaceAt i (SBin op a b) new =
    let sa = srSize a
     in if i <= sa
            then SBin op (replaceAt (i - 1) a new) b
            else SBin op a (replaceAt (i - 1 - sa) b new)
replaceAt _ e _ = e
