{-# LANGUAGE BangPatterns #-}

-- | Constant optimization, linear scaling, and algebraic seeding for SR.
module DataFrame.SymbolicRegression.Optimize (
    optimizeConstants,
    meanSquaredError,
    fitLinearScale,
    fitLinearScaleRungs,
    fitCandidate,
    snapExpression,
    algebraicSeeds,
) where

import qualified Data.List as L
import Data.Maybe (catMaybes)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import DataFrame.LinearAlgebra.Solve (qrLeastSquares)
import DataFrame.Random (Gen, nextDouble)
import DataFrame.SymbolicRegression.Expr (
    BinOp (..),
    SRExpr (..),
    UnOp (..),
    constants,
    countConstants,
    evalSR,
    setConstants,
    srSize,
 )
import DataFrame.SymbolicRegression.Simplify (simplify)
import DataFrame.Synthesis.Engine.Constants (
    Dual (..),
    dualConst,
    levenbergMarquardt,
    snapScalar,
 )

-- | Mean squared error of an expression's predictions against the target.
meanSquaredError ::
    V.Vector (VU.Vector Double) -> Int -> VU.Vector Double -> SRExpr -> Double
meanSquaredError feats n target e
    | n <= 0 = 0
    | otherwise =
        let predV = evalSR feats n e
            acc = VU.foldl' (\s x -> s + x * x) 0 (VU.zipWith (-) predV target)
            mse = acc / fromIntegral n
         in if isNaN mse || isInfinite mse then 1 / 0 else mse

-- | Refine constants using forward-mode Dual AD and Levenberg-Marquardt.
optimizeConstants ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    Int ->
    SRExpr ->
    SRExpr
optimizeConstants feats n target iters expr
    | null theta0 || n <= 0 = expr
    | otherwise =
        let baseMse = meanSquaredError feats n target expr
            evalFn = compileDualSR feats expr
            (theta', _) = levenbergMarquardt (max 5 iters) evalFn n target theta0
            cand = setConstants theta' expr
            candMse = meanSquaredError feats n target cand
         in if not (isNaN candMse) && candMse < baseMse
                then cand
                else expr
  where
    theta0 = constants expr

-- | Strip outer affine constants @a * phi + b@ to expose the core basis @phi@.
unwrapAffine :: SRExpr -> SRExpr
unwrapAffine = stripMul . stripAdd
  where
    stripAdd (SBin SAdd (SConst _) e) = e
    stripAdd (SBin SAdd e (SConst _)) = e
    stripAdd (SBin SSub e (SConst _)) = e
    stripAdd e = e
    stripMul (SBin SMul (SConst _) e) = e
    stripMul (SBin SMul e (SConst _)) = e
    stripMul (SBin SDiv e (SConst _)) = e
    stripMul (SUn SNeg e) = e
    stripMul e = e

-- | Closed-form O(N) multiplicative and affine OLS scaling on an expression.
fitLinearScale ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    Double ->
    Int ->
    SRExpr ->
    (SRExpr, Double)
fitLinearScale feats n target varY maxSize expr0 =
    fst (fitLinearScaleRungs feats n target varY maxSize expr0)

-- | Like 'fitLinearScale', also returning intermediate unscaled and multiplicative rungs.
fitLinearScaleRungs ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    Double ->
    Int ->
    SRExpr ->
    ((SRExpr, Double), [(SRExpr, Double)])
fitLinearScaleRungs feats n target varY maxSize expr0
    | n <= 0 = ((expr0, 0), [])
    | otherwise =
        let rawPred = evalSR feats n expr0
            rawMse = mseVec rawPred target
            core = simplify (unwrapAffine expr0)
            phi = if core == expr0 then rawPred else evalSR feats n core
            coreMse = if core == expr0 then rawMse else mseVec phi target
            best0 =
                if coreMse <= rawMse
                    then (core, coreMse)
                    else (expr0, rawMse)
            rungs0 = [(core, coreMse) | srSize core <= maxSize && not (isInfinite coreMse)]
         in if not (validVec phi)
                then (best0, rungs0)
                else
                    let nD = fromIntegral n
                        sxx0 = VU.foldl' (\s x -> s + x * x) 0 phi
                        sxy0 = VU.sum (VU.zipWith (*) phi target)
                        -- Pure multiplicative fit: y ~ a * phi
                        (best1, rungs1) =
                            if sxx0 > 1e-24 && srSize core + 2 <= maxSize
                                then
                                    let aRaw = sxy0 / sxx0
                                        aSnap = snapScalar 1e-7 aRaw
                                        mSnap = mseScaled aSnap 0 phi target
                                        mRaw = mseScaled aRaw 0 phi target
                                        (aUse, mMul) =
                                            if mSnap <= mRaw + 1e-12 * (mRaw + varY)
                                                then (aSnap, mSnap)
                                                else (aRaw, mRaw)
                                        mulExpr = simplify (mulByConst aUse core)
                                        r1 =
                                            if srSize mulExpr <= maxSize && not (isInfinite mMul)
                                                then (mulExpr, mMul) : rungs0
                                                else rungs0
                                     in if srSize mulExpr <= maxSize
                                            && (mMul < 1e-13 * max 1e-12 varY || mMul < 0.995 * snd best0)
                                            then ((mulExpr, mMul), r1)
                                            else (best0, r1)
                                else (best0, rungs0)
                        -- Full affine fit: y ~ a * phi + b
                        muX = VU.sum phi / nD
                        muY = VU.sum target / nD
                        varX = VU.foldl' (\s x -> let d = x - muX in s + d * d) 0 phi / nD
                        covXY =
                            VU.sum (VU.zipWith (\x y -> (x - muX) * (y - muY)) phi target) / nD
                     in if varX > 1e-24 && srSize core + 4 <= maxSize
                            then
                                let aRaw = covXY / varX
                                    bRaw = muY - aRaw * muX
                                    aSnap = snapScalar 1e-7 aRaw
                                    bSnap = snapScalar 1e-7 (muY - aSnap * muX)
                                    mSnap = mseScaled aSnap bSnap phi target
                                    mRaw = mseScaled aRaw bRaw phi target
                                    (aUse, bUse, mAff) =
                                        if mSnap <= mRaw + 1e-12 * (mRaw + varY)
                                            then (aSnap, bSnap, mSnap)
                                            else (aRaw, bRaw, mRaw)
                                    affExpr = simplify (addConst bUse (mulByConst aUse core))
                                 in if srSize affExpr <= maxSize
                                        && (mAff < 1e-13 * max 1e-12 varY || mAff < 0.98 * snd best1)
                                        then ((affExpr, mAff), rungs1)
                                        else (best1, rungs1)
                            else (best1, rungs1)
  where
    validVec = VU.all (\x -> not (isNaN x) && not (isInfinite x))
    mseVec pv tv =
        let s = VU.foldl' (\acc d -> acc + d * d) 0 (VU.zipWith (-) pv tv)
            m = s / fromIntegral n
         in if isNaN m || isInfinite m then 1 / 0 else m
    mseScaled a b pv tv =
        let step !acc !i
                | i >= n = acc
                | otherwise =
                    let d = (a * (pv VU.! i) + b) - (tv VU.! i)
                     in step (acc + d * d) (i + 1)
            m = step 0 0 / fromIntegral n
         in if isNaN m || isInfinite m then 1 / 0 else m

mulByConst :: Double -> SRExpr -> SRExpr
mulByConst 0 _ = SConst 0
mulByConst 1 e = e
mulByConst (-1) e = SUn SNeg e
mulByConst a e = SBin SMul (SConst a) e

addConst :: Double -> SRExpr -> SRExpr
addConst 0 e = e
addConst b e
    | b < 0 = SBin SSub e (SConst (negate b))
    | otherwise = SBin SAdd e (SConst b)

-- | Fit a newly discovered skeleton using multi-start LM + linear scaling + snapping.
fitCandidate ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    Double ->
    Int ->
    Int ->
    Int ->
    SRExpr ->
    Gen ->
    (SRExpr, Double, Gen)
fitCandidate feats n target varY maxSize lmIters retries expr0 g0
    | n <= 0 = (expr0, 0, g0)
    | nParams == 0 =
        let (scaled, mse) = fitLinearScale feats n target varY maxSize expr0
         in (scaled, mse, g0)
    | nParams > 8 =
        let (scaled, mse) = fitLinearScale feats n target varY maxSize expr0
         in (scaled, mse, g0)
    | otherwise =
        let evalFn = compileDualSR feats expr0
            thetaInit = constants expr0
            (theta1, _) = levenbergMarquardt lmIters evalFn n target thetaInit
            cand1 = setConstants theta1 expr0
            mse1 = meanSquaredError feats n target cand1
            (bestLM, bestLMMse, g1) =
                if mse1 <= 1e-13 * max 1e-12 varY || retries <= 0
                    then (cand1, mse1, g0)
                    else runRetries retries cand1 mse1 evalFn g0
            -- Try closed-form outer scaling on top of the LM-fitted expression
            (scaled, scaledMse) = fitLinearScale feats n target varY maxSize bestLM
            (chosen, chosenMse) =
                if scaledMse < bestLMMse && srSize scaled <= maxSize
                    then (scaled, scaledMse)
                    else (bestLM, bestLMMse)
            (snapped, snappedMse) = snapExpression feats n target varY chosen chosenMse
         in (snapped, snappedMse, g1)
  where
    nParams = countConstants expr0
    runRetries 0 bestE bestM _ g = (bestE, bestM, g)
    runRetries k bestE bestM evalFn g =
        let (seedTheta, g') = randomTheta nParams g
            (th, _) = levenbergMarquardt lmIters evalFn n target seedTheta
            cand = setConstants th expr0
            m = meanSquaredError feats n target cand
            (bestE', bestM') =
                if not (isNaN m) && m < bestM then (cand, m) else (bestE, bestM)
         in if bestM' <= 1e-13 * max 1e-12 varY
                then (bestE', bestM', g')
                else runRetries (k - 1) bestE' bestM' evalFn g'
    randomTheta 0 g = ([], g)
    randomTheta k g =
        let (u, g1) = nextDouble g
            val = u * 4.0 - 2.0
            (rest, g2) = randomTheta (k - 1) g1
         in (val : rest, g2)

-- | Snap near-integer and near-rational constants when doing so preserves MSE.
snapExpression ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    Double ->
    SRExpr ->
    Double ->
    (SRExpr, Double)
snapExpression feats n target varY expr rawMse
    | null vals = (expr, rawMse)
    | otherwise =
        let snappedVals = map (snapScalar 1e-7) vals
            cand = simplify (setConstants snappedVals expr)
            candMse = meanSquaredError feats n target cand
         in if not (isNaN candMse)
                && candMse <= rawMse + 1e-12 * (rawMse + max 1e-12 varY)
                then (cand, candMse)
                else (expr, rawMse)
  where
    vals = constants expr

-- | Fast (< 1.5ms) deterministic algebraic seeds: log-linear monomials & sparse polynomials.
algebraicSeeds ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    [UnOp] ->
    Int ->
    [SRExpr]
algebraicSeeds feats n target unOps maxSize
    | n < 4 || d == 0 = []
    | otherwise =
        filter (\e -> srSize e <= maxSize) $
            monomialSeeds feats n target unOps
                ++ polyTargetSeeds feats n target unOps maxSize
  where
    d = V.length feats

-- | Log-linear regression log|y| ~ c + sum_j p_j log|x_j| to propose exact power laws.
monomialSeeds ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    [UnOp] ->
    [SRExpr]
monomialSeeds feats n target unOps =
    let validRows =
            [ i
            | i <- [0 .. n - 1]
            , abs (target VU.! i) > 1e-12
            , all (\j -> abs ((feats V.! j) VU.! i) > 1e-12) [0 .. d - 1]
            ]
        m = length validRows
     in if m < d + 2
            then []
            else
                let design =
                        V.fromList
                            [ VU.generate (d + 1) $ \col ->
                                if col == 0
                                    then 1.0
                                    else log (abs ((feats V.! (col - 1)) VU.! i))
                            | i <- validRows
                            ]
                    rhs = VU.fromList [log (abs (target VU.! i)) | i <- validRows]
                 in case qrLeastSquares design rhs of
                        Left _ -> []
                        Right sol ->
                            let exps = [sol VU.! (j + 1) | j <- [0 .. d - 1]]
                                intExps = map roundIntExp exps
                                halfExps = map roundHalfExp exps
                             in catMaybes
                                    [ buildMonomial unOps intExps
                                    , if hasSqrt && halfExps /= map (2 *) intExps
                                        then buildHalfMonomial unOps halfExps
                                        else Nothing
                                    ]
  where
    d = V.length feats
    hasSqrt = SSqrt `elem` unOps
    roundIntExp p
        | abs p < 0.35 = 0 :: Int
        | otherwise = max (-3) (min 3 (round p))
    -- Returns 2*p rounded to integer in [-6..6]
    roundHalfExp p
        | abs p < 0.22 = 0 :: Int
        | otherwise = max (-6) (min 6 (round (2.0 * p)))

buildMonomial :: [UnOp] -> [Int] -> Maybe SRExpr
buildMonomial unOps exps =
    let posTerms = [powTerm unOps (SVar j) k | (j, k) <- zip [0 ..] exps, k > 0]
        negTerms = [powTerm unOps (SVar j) (negate k) | (j, k) <- zip [0 ..] exps, k < 0]
     in case (posTerms, negTerms) of
            ([], []) -> Nothing
            (ps, []) -> Just (prodTerms ps)
            ([], ns) ->
                let denom = prodTerms ns
                 in Just $
                        if SRecip `elem` unOps
                            then SUn SRecip denom
                            else SBin SDiv (SConst 1) denom
            (ps, ns) -> Just (SBin SDiv (prodTerms ps) (prodTerms ns))

-- | Build monomial with half-integer exponents (represented as 2*p in 'twiceExps').
buildHalfMonomial :: [UnOp] -> [Int] -> Maybe SRExpr
buildHalfMonomial unOps twiceExps =
    let intPart = [quot k 2 | k <- twiceExps]
        remPart = [rem k 2 | k <- twiceExps]
        sqrtPos = [SVar j | (j, r) <- zip [0 ..] remPart, r > 0]
        sqrtNeg = [SVar j | (j, r) <- zip [0 ..] remPart, r < 0]
        mInt = buildMonomial unOps intPart
        mRad = case (sqrtPos, sqrtNeg) of
            ([], []) -> Nothing
            (ps, []) -> Just (SUn SSqrt (prodTerms ps))
            ([], ns) -> Just (SUn SSqrt (SBin SDiv (SConst 1) (prodTerms ns)))
            (ps, ns) -> Just (SUn SSqrt (SBin SDiv (prodTerms ps) (prodTerms ns)))
     in case (mInt, mRad) of
            (Nothing, r) -> r
            (i, Nothing) -> i
            (Just i, Just r) -> Just (SBin SMul i r)

powTerm :: [UnOp] -> SRExpr -> Int -> SRExpr
powTerm _ e 1 = e
powTerm unOps e 2
    | SSquare `elem` unOps = SUn SSquare e
    | otherwise = SBin SMul e e
powTerm unOps e 3
    | SCube `elem` unOps = SUn SCube e
    | SSquare `elem` unOps = SBin SMul e (SUn SSquare e)
    | otherwise = SBin SMul e (SBin SMul e e)
powTerm _ e _ = e

prodTerms :: [SRExpr] -> SRExpr
prodTerms [] = SConst 1
prodTerms (t : ts) = L.foldl' (SBin SMul) t ts

-- | Sparse degree-2 polynomial QR seeds on y and invertible unary preimages (y^2, log y, 1/y).
polyTargetSeeds ::
    V.Vector (VU.Vector Double) ->
    Int ->
    VU.Vector Double ->
    [UnOp] ->
    Int ->
    [SRExpr]
polyTargetSeeds feats n target unOps maxSize
    | d > 9 = []
    | otherwise =
        catMaybes
            [ solvePoly target id
            , if SSqrt `elem` unOps && VU.all (>= 0) target
                then solvePoly (VU.map (\y -> y * y) target) (SUn SSqrt)
                else Nothing
            , if SExp `elem` unOps && VU.all (> 1e-12) target
                then solvePoly (VU.map log target) (SUn SExp)
                else Nothing
            , if VU.all (\y -> abs y > 1e-9) target
                then
                    solvePoly
                        (VU.map (1 /) target)
                        (\e -> if SRecip `elem` unOps then SUn SRecip e else SBin SDiv (SConst 1) e)
                else Nothing
            ]
  where
    d = V.length feats
    -- Linear + degree-2 basis when d <= 6, linear-only when 7 <= d <= 9
    basis :: [(SRExpr, VU.Vector Double)]
    basis =
        [(SVar i, feats V.! i) | i <- [0 .. d - 1]]
            ++ [ ( if i == j && SSquare `elem` unOps
                    then SUn SSquare (SVar i)
                    else SBin SMul (SVar i) (SVar j)
                 , VU.zipWith (*) (feats V.! i) (feats V.! j)
                 )
               | d <= 6
               , i <- [0 .. d - 1]
               , j <- [i .. d - 1]
               ]
    mCols = length basis
    solvePoly zTarget wrap
        | n < mCols + 2 = Nothing
        | otherwise =
            let nD = fromIntegral n
                muZ = VU.sum zTarget / nD
                sdZ =
                    sqrt
                        (VU.foldl' (\s z -> let dz = z - muZ in s + dz * dz) 0 zTarget / nD)
                design =
                    V.generate n $ \row ->
                        VU.generate (mCols + 1) $ \col ->
                            if col == 0
                                then 1.0
                                else snd (basis !! (col - 1)) VU.! row
             in if sdZ < 1e-15 || isNaN sdZ || isInfinite sdZ
                    then Nothing
                    else case qrLeastSquares design zTarget of
                        Left _ -> Nothing
                        Right sol ->
                            let scoredTerms =
                                    [ ( abs w * colStd v
                                      , (e, v)
                                      )
                                    | (idx, (e, v)) <- zip [1 ..] basis
                                    , let w = sol VU.! idx
                                    , abs w * colStd v > 0.02 * sdZ
                                    ]
                                kept =
                                    map snd $
                                        take 6 $
                                            L.sortBy (\a b -> compare (fst b) (fst a)) scoredTerms
                             in refitActive zTarget sdZ wrap kept
    colStd v =
        let nD = fromIntegral n
            mu = VU.sum v / nD
         in sqrt (VU.foldl' (\s x -> let dx = x - mu in s + dx * dx) 0 v / nD)
    refitActive _ _ _ [] = Nothing
    refitActive zTarget sdZ wrap active =
        let k = length active
            design =
                V.generate n $ \row ->
                    VU.generate (k + 1) $ \col ->
                        if col == 0
                            then 1.0
                            else snd (active !! (col - 1)) VU.! row
         in case qrLeastSquares design zTarget of
                Left _ -> Nothing
                Right sol ->
                    let b0Raw = sol VU.! 0
                        b0 =
                            let s = snapScalar 1e-6 b0Raw
                             in if abs s < 1e-5 * sdZ then 0 else s
                        terms =
                            [ mulByConst (snapScalar 1e-6 w) e
                            | (j, (e, v)) <- zip [1 ..] active
                            , let w = sol VU.! j
                            , abs w * colStd v > 1e-5 * sdZ
                            ]
                     in case terms of
                            [] -> Nothing
                            (t0 : ts) ->
                                let sumE = L.foldl' (SBin SAdd) t0 ts
                                    polyE = simplify (addConst b0 sumE)
                                    fullE = simplify (wrap polyE)
                                 in if srSize fullE <= maxSize then Just fullE else Nothing

compileDualSR ::
    V.Vector (VU.Vector Double) -> SRExpr -> ([Dual] -> Int -> Dual)
compileDualSR feats root = fst (go 0 root)
  where
    go !idx (SVar j) =
        let col = if j >= 0 && j < V.length feats then Just (feats V.! j) else Nothing
            fn _ i = case col of
                Just v -> dualConst (v VU.! i)
                Nothing -> dualConst 0
         in (fn, idx)
    go !idx (SConst _) =
        let fn params _ = params !! idx
         in (fn, idx + 1)
    go !idx (SUn op sub) =
        let (subFn, idx') = go idx sub
            fn params i = applyDualUn op (subFn params i)
         in (fn, idx')
    go !idx (SBin op l r) =
        let (lFn, idx1) = go idx l
            (rFn, idx2) = go idx1 r
            fn params i = applyDualBin op (lFn params i) (rFn params i)
         in (fn, idx2)

applyDualUn :: UnOp -> Dual -> Dual
applyDualUn SNeg x = negate x
applyDualUn SSquare x = x * x
applyDualUn SCube x = x * x * x
applyDualUn SRecip x@(Dual xv _)
    | xv == 0 = Dual (0 / 0) 0
    | otherwise = dualConst 1 / x
applyDualUn SSin x = sin x
applyDualUn SCos x = cos x
applyDualUn SExp (Dual a da) =
    let ea = exp a
     in Dual ea (if isInfinite ea || isNaN ea then 0 else ea * da)
applyDualUn SLog (Dual a da)
    | a <= 0 = Dual (0 / 0) 0
    | otherwise = Dual (log a) (da / a)
applyDualUn SSqrt (Dual a da)
    | a < 0 = Dual (0 / 0) 0
    | otherwise =
        let sa = sqrt a
         in Dual sa (if sa < 1e-15 then 0 else da / (2 * sa))

applyDualBin :: BinOp -> Dual -> Dual -> Dual
applyDualBin SAdd a b = a + b
applyDualBin SSub a b = a - b
applyDualBin SMul a b = a * b
applyDualBin SDiv a b@(Dual bv _)
    | bv == 0 = Dual (0 / 0) 0
    | otherwise = a / b
