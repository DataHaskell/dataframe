{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Four-tier numerical and discrete constant discovery for synthesis and SR.
module DataFrame.Synthesis.Engine.Constants (
    Dual (..),
    ParamRole (..),
    dualConst,
    dualVar,
    levenbergMarquardt,
    scaleInvariantHash,
    snapScalar,
    cleanDecimal,
    fitAffineDouble,
    fitSparseLinear,
    fitNonlinearTemplates,
    fitExactIntLinear,
    fitDoubleSketchHoles,
    mineThresholds,
    mineDelimiters,
    mineTextLiterals,
    mineDateFormats,
) where

import Data.Bits (xor)
import qualified Data.Char as Char
import Data.Int (Int64)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, listToMaybe, mapMaybe)
import Data.Ord (Down (..), comparing)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word64)
import Type.Reflection (Typeable, typeRep)

import DataFrame.Expression.Operators ((.*.), (.+.), (.-.), (./.))
import DataFrame.Expression.Optimize (
    fastMathOptimizeConfig,
    optimizeExpr,
    optimizeExprWith,
 )
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinaryOp (..),
    Expr (..),
    SomeExpr (..),
    UnOpId (..),
    UnaryOp (..),
    builtinOf,
    eSize,
 )
import DataFrame.LinearAlgebra (Matrix)
import DataFrame.LinearAlgebra.Solve (choleskySolve, qrLeastSquares)
import DataFrame.Synthesis.Internal.Sketch (
    HoleSpec (..),
    Sketch (..),
    fillSketch,
    sketchHoleSpecs,
 )

-- | Forward-mode automatic differentiation number (primal + directional deriv).
data Dual = Dual !Double !Double
    deriving (Eq, Show)

-- | Whether a dual-number parameter is being differentiated against.
data ParamRole
    = ActiveParam
    | ConstantParam
    deriving (Eq, Ord, Show)

dualConst :: Double -> Dual
dualConst x = Dual x 0

dualVar :: Double -> ParamRole -> Dual
dualVar x ActiveParam = Dual x 1
dualVar x ConstantParam = Dual x 0

instance Num Dual where
    Dual a da + Dual b db = Dual (a + b) (da + db)
    Dual a da - Dual b db = Dual (a - b) (da - db)
    Dual a da * Dual b db = Dual (a * b) (da * b + a * db)
    negate (Dual a da) = Dual (negate a) (negate da)
    abs (Dual a da) = Dual (abs a) (if a >= 0 then da else negate da)
    signum (Dual a _) = Dual (signum a) 0
    fromInteger n = Dual (fromInteger n) 0

instance Fractional Dual where
    Dual a da / Dual b db =
        let denom = if abs b < 1e-12 then (if b >= 0 then 1e-12 else -1e-12) else b
         in Dual (a / denom) ((da * denom - a * db) / (denom * denom))
    fromRational r = Dual (fromRational r) 0

instance Floating Dual where
    pi = Dual pi 0
    exp (Dual a da) =
        let ea = exp (max (-50) (min 50 a))
         in Dual ea (ea * da)
    log (Dual a da) =
        let safeA = max 1e-12 (abs a)
            sgn = if a >= 0 then 1 else -1
         in Dual (log safeA) (sgn * da / safeA)
    sqrt (Dual a da) =
        let sa = sqrt (max 1e-15 (abs a))
            sgn = if a >= 0 then 1 else -1
         in Dual sa (sgn * da / (2 * sa))
    sin (Dual a da) = Dual (sin a) (cos a * da)
    cos (Dual a da) = Dual (cos a) (negate (sin a) * da)
    tan (Dual a da) =
        let ca = cos a
            denom = max 1e-12 (ca * ca)
         in Dual (tan a) (da / denom)
    asin (Dual a da) =
        let clamped = max (-0.999999) (min 0.999999 a)
         in Dual (asin clamped) (da / sqrt (1 - clamped * clamped))
    acos (Dual a da) =
        let clamped = max (-0.999999) (min 0.999999 a)
         in Dual (acos clamped) (negate da / sqrt (1 - clamped * clamped))
    atan (Dual a da) = Dual (atan a) (da / (1 + a * a))
    sinh (Dual a da) = Dual (sinh a) (cosh a * da)
    cosh (Dual a da) = Dual (cosh a) (sinh a * da)
    asinh (Dual a da) = Dual (asinh a) (da / sqrt (a * a + 1))
    acosh (Dual a da) =
        let safeA = max 1.000001 a
         in Dual (acosh safeA) (da / sqrt (safeA * safeA - 1))
    atanh (Dual a da) =
        let clamped = max (-0.999999) (min 0.999999 a)
         in Dual (atanh clamped) (da / (1 - clamped * clamped))

-- | Damped Levenberg-Marquardt optimizer using analytic Dual Jacobians.
levenbergMarquardt ::
    Int ->
    ([Dual] -> Int -> Dual) ->
    Int ->
    VU.Vector Double ->
    [Double] ->
    ([Double], Double)
levenbergMarquardt maxIters evalRow nRows target theta0
    | null theta0 || nRows <= 0 = (theta0, mseOf theta0)
    | otherwise = go maxIters 1e-3 theta0 (mseOf theta0)
  where
    p = length theta0
    nD = fromIntegral nRows
    mseOf theta =
        let !acc = foldRows 0 0
            foldRows !i !s
                | i >= nRows = s
                | otherwise =
                    let Dual yHat _ = evalRow (map dualConst theta) i
                        d = yHat - (target VU.! i)
                     in if isNaN yHat || isInfinite yHat
                            then 1 / 0
                            else foldRows (i + 1) (s + d * d)
         in acc / nD
    residualsAndJacobian theta =
        let cols =
                [ VU.generate nRows $ \i ->
                    let seeds =
                            [ dualVar tk (if k == j then ActiveParam else ConstantParam)
                            | (k, tk) <- zip [0 ..] theta
                            ]
                        Dual yHat dy = evalRow seeds i
                     in (yHat - (target VU.! i), dy)
                | j <- [0 .. p - 1]
                ]
            res = case cols of
                (c0 : _) -> VU.map fst c0
                [] -> VU.empty
            jac = V.fromList (map (VU.map snd) cols)
         in (res, jac)
    validVec = VU.all (\x -> not (isNaN x) && not (isInfinite x))
    go !itersLeft !lam !theta !curMse
        | itersLeft <= 0 || isNaN curMse || isInfinite curMse || curMse < 1e-24 =
            (theta, curMse)
        | otherwise =
            let (res, jacCols) = residualsAndJacobian theta
             in if not (validVec res) || not (V.all validVec jacCols)
                    then (theta, curMse)
                    else
                        let grad =
                                VU.generate p $ \a ->
                                    VU.sum (VU.zipWith (*) (jacCols V.! a) res)
                            gradMax =
                                VU.foldl' (\m x -> max m (abs x)) 0 grad
                         in if gradMax < 1e-12
                                then (theta, curMse)
                                else
                                    let jtj =
                                            V.generate p $ \a ->
                                                VU.generate p $ \b ->
                                                    VU.sum
                                                        ( VU.zipWith
                                                            (*)
                                                            (jacCols V.! a)
                                                            (jacCols V.! b)
                                                        )
                                     in tryStep itersLeft lam theta curMse jtj grad 0
    tryStep !itersLeft !lam !theta !curMse !jtj !grad !tries
        | tries >= 10 || lam > 1e10 = (theta, curMse)
        | otherwise =
            let damped :: Matrix
                damped =
                    V.imap
                        ( \a row ->
                            VU.imap
                                ( \b v ->
                                    if a == b
                                        then v + lam * max 1e-6 v
                                        else v
                                )
                                row
                        )
                        jtj
                negGrad = VU.map negate grad
             in case choleskySolve damped negGrad of
                    Nothing ->
                        tryStep itersLeft (lam * 8) theta curMse jtj grad (tries + 1)
                    Just delta ->
                        let theta' = zipWith (+) theta (VU.toList delta)
                            nextMse = mseOf theta'
                         in if not (isNaN nextMse) && nextMse < curMse
                                then
                                    let relDrop =
                                            (curMse - nextMse) / (1 + curMse)
                                        lam' = max 1e-10 (lam / 3)
                                     in if relDrop < 1e-14
                                            then (theta', nextMse)
                                            else go (itersLeft - 1) lam' theta' nextMse
                                else
                                    tryStep
                                        itersLeft
                                        (lam * 5)
                                        theta
                                        curMse
                                        jtj
                                        grad
                                        (tries + 1)

-- | Scale and shift invariant FNV-1a fingerprint of a numeric basis vector.
scaleInvariantHash :: VU.Vector Double -> Maybe Word64
scaleInvariantHash vec
    | n == 0 = Nothing
    | not (VU.all (\x -> not (isNaN x) && not (isInfinite x)) vec) = Nothing
    | sigma < 1e-11 = Just 0
    | otherwise =
        let sgn = firstSign 0
            step !h !x =
                let u = sgn * (x - mu) / sigma
                    q = round (u * 1e6) :: Int64
                    w = fromIntegral q :: Word64
                 in (h `xor` w) * 1099511628211
         in Just (VU.foldl' step 14695981039346656037 vec)
  where
    n = VU.length vec
    nD = fromIntegral n
    mu = VU.sum vec / nD
    var = VU.sum (VU.map (\x -> let d = x - mu in d * d) vec) / nD
    sigma = sqrt var
    firstSign !i
        | i >= n = 1.0
        | abs ((vec VU.! i) - mu) > 1e-6 * sigma =
            if (vec VU.! i) >= mu then 1.0 else -1.0
        | otherwise = firstSign (i + 1)

-- | Snap a floating-point constant to an integer or small-denominator rational.
snapScalar :: Double -> Double -> Double
snapScalar tol x
    | isNaN x || isInfinite x = x
    | abs x <= tol = 0.0
    | abs (x - fromIntegral nearestInt) <= scaleTol = fromIntegral nearestInt
    | Just r <- bestRational = r
    | otherwise = cleanDecimal x
  where
    scaleTol = tol * max 1.0 (abs x)
    nearestInt = round x :: Int64
    bestRational =
        listToMaybe
            [ cand
            | q <- [2 .. 12 :: Int]
            , let qD = fromIntegral q
                  p = round (x * qD) :: Int64
                  cand = fromIntegral p / qD
            , abs (x - cand) <= scaleTol
            ]

-- | Strip 1-2 ULP floating-point noise from clean decimal constants.
cleanDecimal :: Double -> Double
cleanDecimal x
    | isNaN x || isInfinite x || x == 0 = x
    | otherwise =
        let e = floor (logBase 10 (abs x)) :: Int
            scale = 10.0 ^^ max 0 (10 - e)
            rounded = fromIntegral (round (x * scale) :: Int64) / scale
         in if abs (x - rounded) <= 1e-11 * max 1.0 (abs x)
                then rounded
                else x

-- | Closed-form O(N) affine OLS fit: yHat = alpha * phi + beta.
fitAffineDouble ::
    Double ->
    Expr Double ->
    VU.Vector Double ->
    VU.Vector Double ->
    Maybe (Expr Double, VU.Vector Double, Double)
fitAffineDouble snapTol phiExpr phiVec target
    | n == 0 || VU.length target /= n = Nothing
    | not (VU.all isFinite phiVec) || not (VU.all isFinite target) = Nothing
    | varPhi < 1e-18 =
        let b = snapScalar snapTol muY
            predVec = VU.replicate n b
            mse = mseBetween predVec target
         in Just (Lit b, predVec, mse)
    | otherwise =
        let rawA = cov / varPhi
            rawB = muY - rawA * muPhi
            snapA = snapScalar snapTol rawA
            snapB = snapScalar snapTol (muY - snapA * muPhi)
            fitWith a b =
                let predVec = VU.map (\x -> a * x + b) phiVec
                 in (buildLinearExpr b [(a, phiExpr)], predVec, mseBetween predVec target)
            snapped@(_, _, snappedMse) = fitWith snapA snapB
            raw@(_, _, rawMse) = fitWith rawA rawB
            varY = VU.sum (VU.map (\y -> (y - muY) * (y - muY)) target) / nD
         in -- Snapping is cosmetic: keep it only when it costs no accuracy.
            Just (if snappedMse <= rawMse + 1e-12 * (rawMse + varY) then snapped else raw)
  where
    n = VU.length phiVec
    nD = fromIntegral n
    isFinite x = not (isNaN x) && not (isInfinite x)
    muPhi = VU.sum phiVec / nD
    muY = VU.sum target / nD
    varPhi = VU.sum (VU.map (\x -> let d = x - muPhi in d * d) phiVec) / nD
    cov =
        VU.sum
            (VU.zipWith (\x y -> (x - muPhi) * (y - muY)) phiVec target)
            / nD

-- | Forward OMP + Householder QR sparse multi-basis linear combinations.
fitSparseLinear ::
    Int ->
    Double ->
    [(Expr Double, VU.Vector Double, Int)] ->
    VU.Vector Double ->
    [(Expr Double, VU.Vector Double, Double)]
fitSparseLinear maxTerms snapTol rawPool target
    | n == 0 || maxTerms <= 0 = []
    | otherwise = catMaybes [singleBest, ompResult] ++ subsetBests
  where
    n = VU.length target
    nD = fromIntegral n
    muY = VU.sum target / nD
    varY = VU.sum (VU.map (\y -> let d = y - muY in d * d) target) / nD
    sigmaY = max 1e-9 (sqrt varY)
    pool = dedupBasis (L.sortOn (\(_, _, c) -> c) rawPool)
    singleBest =
        let fits =
                [ fit
                | BasisItem{basisExpr = e, basisVec = v} <- take 48 pool
                , Just fit <- [fitAffineDouble snapTol e v target]
                ]
         in listToMaybe (L.sortOn (\(_, _, m) -> m) fits)
    -- The best pair and the best triple both go on to be ranked by parsimony.
    subsetBests =
        let cheap = take 20 pool
            pairs = [[a, b] | maxTerms >= 2, (a : rest) <- L.tails cheap, b <- rest]
            triples =
                [ [a, b, c]
                | maxTerms >= 3
                , (a : rest) <- L.tails cheap
                , (b : rest') <- L.tails rest
                , c <- rest'
                ]
            bestOf sets =
                listToMaybe $
                    L.sortOn
                        (\(_, _, m) -> m)
                        [(e, v, m) | Just (_, e, v, m) <- map solveSubset sets]
         in catMaybes [bestOf pairs, bestOf triples]
    ompResult
        | length pool < 2 || maxTerms < 2 = Nothing
        | otherwise = ompStep [] (VU.map (\y -> y - muY) target) varY Nothing
    ompStep chosen residual prevMse bestSoFar
        | length chosen >= maxTerms || prevMse <= 1e-22 * (1 + varY) = bestSoFar
        | otherwise =
            let ranked =
                    L.sortBy
                        (comparing (Down . snd))
                        [ (cand, absCorr (basisVec cand) residual)
                        | cand <- pool
                        , basisHash cand `notElem` map basisHash chosen
                        ]
                topNext = map fst (take 4 ranked)
                trials =
                    mapMaybe
                        (\c -> solveSubset (chosen ++ [c]))
                        topNext
             in case L.sortOn (\(_, _, _, m) -> m) trials of
                    ((subChosen, expr, predV, mse) : _)
                        | mse < 1e-14 * (1 + varY) ->
                            Just (expr, predV, mse)
                        | mse < 0.92 * prevMse && length subChosen > length chosen ->
                            let newRes = VU.zipWith (-) target predV
                             in ompStep
                                    subChosen
                                    newRes
                                    mse
                                    (Just (expr, predV, mse))
                    _ -> bestSoFar
    solveSubset cands = do
        let cols = map basisVec cands
        (b0, weights) <- solveWithOrWithoutIntercept cols
        let pruned =
                [ ( snapScalar snapTol w
                  , basisExpr c
                  , basisVec c
                  )
                | (w, c) <- zip weights cands
                , abs w * basisStd c > 1e-8 * sigmaY
                ]
        if null pruned
            then Nothing
            else do
                let activeCands =
                        [ c
                        | (_, _, v) <- pruned
                        , c <- cands
                        , basisVec c == v
                        ]
                (b0Final, wFinal) <-
                    solveWithOrWithoutIntercept (map (\(_, _, v) -> v) pruned)
                let bSnap =
                        let s = snapScalar snapTol b0Final
                         in if abs s <= 1e-8 * sigmaY then 0 else s
                    wSnapped = map (snapScalar snapTol) wFinal
                    fitWith b ws =
                        let eOut = buildLinearExpr b (zip ws (map (\(_, e, _) -> e) pruned))
                            pVec =
                                VU.generate n $ \i ->
                                    b + sum [w * (v VU.! i) | (w, (_, _, v)) <- zip ws pruned]
                         in (eOut, pVec, mseBetween pVec target)
                    (snapE, snapP, snapM) = fitWith bSnap wSnapped
                    (rawE, rawP, rawM) = fitWith b0Final wFinal
                    (expr, predV, mse) =
                        if snapM <= rawM + 1e-12 * (rawM + varY)
                            then (snapE, snapP, snapM)
                            else (rawE, rawP, rawM)
                pure (take (length pruned) activeCands, expr, predV, mse)
    solveWithOrWithoutIntercept cols =
        let d = length cols
            designWithInt =
                V.generate n $ \i ->
                    VU.generate (d + 1) $ \j ->
                        if j == 0 then 1.0 else (cols !! (j - 1)) VU.! i
            designNoInt =
                V.generate n $ \i ->
                    VU.generate d $ \j -> (cols !! j) VU.! i
         in case qrLeastSquares designWithInt target of
                Right sol ->
                    let b0 = sol VU.! 0
                        ws = VU.toList (VU.drop 1 sol)
                     in if abs b0 <= 1e-8 * sigmaY && n >= d
                            then case qrLeastSquares designNoInt target of
                                Right sol0 -> Just (0.0, VU.toList sol0)
                                Left _ -> Just (b0, ws)
                            else Just (b0, ws)
                Left _ -> case qrLeastSquares designNoInt target of
                    Right sol0 -> Just (0.0, VU.toList sol0)
                    Left _ -> Nothing

data BasisItem = BasisItem
    { basisHash :: !Word64
    , basisExpr :: !(Expr Double)
    , basisVec :: !(VU.Vector Double)
    , basisStd :: !Double
    }

dedupBasis :: [(Expr Double, VU.Vector Double, Int)] -> [BasisItem]
dedupBasis = go S.empty
  where
    go _ [] = []
    go seen ((e, v, _) : rest) = case scaleInvariantHash v of
        Nothing -> go seen rest
        Just 0 -> go seen rest
        Just h
            | S.member h seen -> go seen rest
            | otherwise ->
                let nD = fromIntegral (max 1 (VU.length v))
                    mu = VU.sum v / nD
                    sd =
                        sqrt
                            ( VU.sum (VU.map (\x -> let d = x - mu in d * d) v)
                                / nD
                            )
                 in BasisItem h e v sd : go (S.insert h seen) rest

absCorr :: VU.Vector Double -> VU.Vector Double -> Double
absCorr x r =
    let nD = fromIntegral (max 1 (VU.length x))
        mx = VU.sum x / nD
        sx = sqrt (VU.sum (VU.map (\v -> let d = v - mx in d * d) x) / nD)
        dot = VU.sum (VU.zipWith (\v rv -> (v - mx) * rv) x r) / nD
     in if sx < 1e-12 then 0 else abs dot / sx

buildLinearExpr :: Double -> [(Double, Expr Double)] -> Expr Double
buildLinearExpr b0 rawTerms =
    let nonZeroTerms =
            [ if w == 1.0
                then e
                else
                    if w == -1.0
                        then negate e
                        else Lit w .*. e
            | (w, e) <- rawTerms
            , abs w > 0
            ]
        combined = case nonZeroTerms of
            [] -> Lit b0
            (t0 : ts) ->
                let s = L.foldl' (.+.) t0 ts
                 in if b0 == 0 then s else s .+. Lit b0
     in optimizeExprWith fastMathOptimizeConfig combined

-- | Fit interior nonlinear constant templates via multi-start Dual-AD LM.
fitNonlinearTemplates ::
    Int ->
    Double ->
    [(T.Text, VU.Vector Double)] ->
    VU.Vector Double ->
    [(Expr Double, VU.Vector Double, Double)]
fitNonlinearTemplates maxParams snapTol cols target
    | n < 3 || maxParams < 1 = []
    | otherwise =
        L.sortOn
            (\(_, _, m) -> m)
            (concatMap fitColTemplates cols)
  where
    n = VU.length target
    fitColTemplates (colName, xVec) =
        let xExpr = Col colName :: Expr Double
            cands =
                catMaybes
                    [ if maxParams >= 2 then fitRational xExpr xVec else Nothing
                    , if maxParams >= 2 then fitShiftedSq xExpr xVec else Nothing
                    , if maxParams >= 3 then fitExpDecay xExpr xVec else Nothing
                    , if maxParams >= 3 then fitHarmonic xExpr xVec else Nothing
                    ]
         in cands
    -- (c0 * x) / (c1 + x): seeded algebraically via [x, -y] \approx x * y.
    fitRational xExpr xVec =
        let algSeed =
                let rhs = VU.zipWith (*) xVec target
                    mat =
                        V.generate n $ \i ->
                            VU.fromList [xVec VU.! i, negate (target VU.! i)]
                 in case qrLeastSquares mat rhs of
                        Right sol
                            | VU.length sol == 2 -> [[sol VU.! 0, sol VU.! 1]]
                        _ -> []
            maxY = max 1.0 (VU.foldl' (\m y -> max m (abs y)) 0 target)
            medX = max 0.1 (VU.sum (VU.map abs xVec) / fromIntegral n)
            seeds = algSeed ++ [[maxY, medX], [1.0, 1.0], [-maxY, medX]]
            evalDual [c0, c1] i =
                let dx = dualConst (xVec VU.! i)
                 in (c0 * dx) / (c1 + dx)
            evalDual _ _ = dualConst 0
            runs = [levenbergMarquardt 18 evalDual n target s | s <- seeds]
         in case L.sortOn snd runs of
                (([raw0, raw1], _) : _) ->
                    let c0 = snapScalar snapTol raw0
                        c1 = snapScalar snapTol raw1
                        denomOk = VU.all (\x -> abs (c1 + x) > 1e-9) xVec
                        predV = VU.map (\x -> (c0 * x) / (c1 + x)) xVec
                        mse = mseBetween predV target
                        expr =
                            optimizeExprWith
                                fastMathOptimizeConfig
                                ((Lit c0 .*. xExpr) ./. (Lit c1 .+. xExpr))
                     in if denomOk && not (isNaN mse) && not (isInfinite mse)
                            then Just (expr, predV, mse)
                            else Nothing
                _ -> Nothing
    -- c1 * (x + c0)^2 + c2 (including pure (x + c0)^2 when c1=1, c2=0).
    fitShiftedSq xExpr xVec =
        let quadVertex =
                let mat =
                        V.generate n $ \i ->
                            let xi = xVec VU.! i
                             in VU.fromList [1.0, xi, xi * xi]
                 in case qrLeastSquares mat target of
                        Right sol
                            | VU.length sol == 3 && abs (sol VU.! 2) > 1e-8 ->
                                let a = sol VU.! 2
                                    b = sol VU.! 1
                                    c = sol VU.! 0
                                    c0 = b / (2 * a)
                                    c2 = c - a * c0 * c0
                                 in [(c0, a, c2)]
                        _ -> []
            muX = VU.sum xVec / fromIntegral n
            pureSeeds =
                [[c0] | (c0, _, _) <- quadVertex] ++ [[negate muX], [0.0], [1.0], [-1.0]]
            evalPure [c0] i =
                let d = dualConst (xVec VU.! i) + c0
                 in d * d
            evalPure _ _ = dualConst 0
            bestPure =
                L.sortOn
                    snd
                    [levenbergMarquardt 15 evalPure n target s | s <- pureSeeds]
            pureCand = case bestPure of
                (([raw0], _) : _) ->
                    let c0 = snapScalar snapTol raw0
                        predV = VU.map (\x -> let u = x + c0 in u * u) xVec
                        mse = mseBetween predV target
                        shifted =
                            if c0 >= 0
                                then xExpr .+. Lit c0
                                else xExpr .-. Lit (negate c0)
                     in Just (shifted .*. shifted, predV, mse)
                _ -> Nothing
            fullCand
                | maxParams < 3 = Nothing
                | otherwise =
                    let seeds =
                            [[c0, c1, c2] | (c0, c1, c2) <- quadVertex]
                                ++ [[negate muX, 1.0, 0.0]]
                        evalFull [c0, c1, c2] i =
                            let d = dualConst (xVec VU.! i) + c0
                             in c1 * (d * d) + c2
                        evalFull _ _ = dualConst 0
                        runs = [levenbergMarquardt 15 evalFull n target s | s <- seeds]
                     in case L.sortOn snd runs of
                            (([r0, r1, r2], _) : _) ->
                                let c0 = snapScalar snapTol r0
                                    c1 = snapScalar snapTol r1
                                    c2 = snapScalar snapTol r2
                                    predV =
                                        VU.map
                                            (\x -> let u = x + c0 in c1 * u * u + c2)
                                            xVec
                                    mse = mseBetween predV target
                                    uExpr =
                                        if c0 >= 0
                                            then xExpr .+. Lit c0
                                            else xExpr .-. Lit (negate c0)
                                    sqExpr = uExpr .*. uExpr
                                    expr = buildLinearExpr c2 [(c1, sqExpr)]
                                 in Just (expr, predV, mse)
                            _ -> Nothing
         in case (pureCand, fullCand) of
                (Just p@(_, _, mp), Just f@(_, _, mf))
                    | mp <= mf + 1e-12 -> Just p
                    | otherwise -> Just f
                (Just p, Nothing) -> Just p
                (Nothing, Just f) -> Just f
                (Nothing, Nothing) -> Nothing
    -- c0 * exp(c1 * x) + c2: affine-initialized over rate grid, refined by LM.
    fitExpDecay xExpr xVec =
        let nD = fromIntegral n
            muX = VU.sum xVec / nD
            sdX =
                max
                    1e-3
                    ( sqrt
                        ( VU.sum (VU.map (\x -> let d = x - muX in d * d) xVec)
                            / nD
                        )
                    )
            rateSeeds =
                [r / sdX | r <- [-2.0, -0.8, -0.3, 0.3, 0.8, 2.0]]
                    ++ [-1.0, -0.5, -0.2, 0.2, 0.5, 1.0]
            mkSeed r =
                let eVec = VU.map (\x -> exp (max (-40) (min 40 (r * x)))) xVec
                 in case fitAffineDouble 0 (Lit 0) eVec target of
                        Just (_, _, _) ->
                            let muE = VU.sum eVec / nD
                                muY = VU.sum target / nD
                                varE =
                                    VU.sum
                                        (VU.map (\v -> (v - muE) * (v - muE)) eVec)
                                        / nD
                                covEY =
                                    VU.sum
                                        (VU.zipWith (\v y -> (v - muE) * (y - muY)) eVec target)
                                        / nD
                                c0 = if varE > 1e-15 then covEY / varE else 1.0
                                c2 = muY - c0 * muE
                             in Just ([c0, r, c2], mseBetween (VU.map (\v -> c0 * v + c2) eVec) target)
                        Nothing -> Nothing
            topSeeds =
                map fst $
                    take 4 $
                        L.sortOn snd (mapMaybe mkSeed rateSeeds)
            evalExp [c0, c1, c2] i =
                c0 * exp (c1 * dualConst (xVec VU.! i)) + c2
            evalExp _ _ = dualConst 0
            runs = [levenbergMarquardt 20 evalExp n target s | s <- topSeeds]
         in case L.sortOn snd runs of
                (([r0, r1, r2], _) : _) ->
                    let c0 = snapScalar snapTol r0
                        c1 = snapScalar snapTol r1
                        c2 = snapScalar snapTol r2
                        predV = VU.map (\x -> c0 * exp (c1 * x) + c2) xVec
                        mse = mseBetween predV target
                        inner
                            | c1 == 1.0 = exp xExpr
                            | c1 == -1.0 = exp (negate xExpr)
                            | otherwise = exp (Lit c1 .*. xExpr)
                        expr = buildLinearExpr c2 [(c0, inner)]
                     in if VU.all (\v -> not (isNaN v) && not (isInfinite v)) predV
                            then Just (expr, predV, mse)
                            else Nothing
                _ -> Nothing
    -- c0 * sin(c1 * x + c2) + c3 (or sin(c1 * x + c2)).
    fitHarmonic xExpr xVec =
        let freqSeeds = [0.5, 1.0, 1.5, 2.0, 3.0, pi]
            phaseSeeds = [0.0, 0.5, 1.0, -0.5]
            evalSin [c1, c2] i = sin (c1 * dualConst (xVec VU.! i) + c2)
            evalSin _ _ = dualConst 0
            ranked =
                L.sortOn
                    snd
                    [ levenbergMarquardt 15 evalSin n target [w, p]
                    | w <- freqSeeds
                    , p <- phaseSeeds
                    ]
         in case ranked of
                (([r1, r2], _) : _) ->
                    let c1 = snapScalar snapTol r1
                        c2 = snapScalar snapTol r2
                        predV = VU.map (\x -> sin (c1 * x + c2)) xVec
                        mse = mseBetween predV target
                        arg = buildLinearExpr c2 [(c1, xExpr)]
                     in Just (sin arg, predV, mse)
                _ -> Nothing

-- | Exact integer linear/polynomial coefficient recovery via QR + rounding.
fitExactIntLinear ::
    Int ->
    [(Expr Int, VU.Vector Int, Int)] ->
    VU.Vector Int ->
    [(Expr Int, Int)]
fitExactIntLinear maxTerms pool target
    | n == 0 || maxTerms <= 0 = []
    | otherwise =
        let dTarget = VU.map fromIntegral target
            dPool =
                [ (e, v, VU.map fromIntegral v, cost)
                | (e, v, cost) <- take 24 (L.sortOn (\(_, _, c) -> c) pool)
                ]
            singles =
                catMaybes
                    [ trySubset [(e, iv, dv)] dTarget
                    | (e, iv, dv, _) <- dPool
                    ]
            pairs =
                if maxTerms >= 2
                    then
                        catMaybes
                            [ trySubset [(e1, iv1, dv1), (e2, iv2, dv2)] dTarget
                            | ((e1, iv1, dv1, _), idx1) <- zip dPool [0 :: Int ..]
                            , ((e2, iv2, dv2, _), idx2) <- zip dPool [0 ..]
                            , idx1 < idx2
                            ]
                    else []
         in L.nubBy (\(a, _) (b, _) -> show a == show b) $
                L.sortOn snd (singles ++ pairs)
  where
    n = VU.length target
    trySubset items dTarget = do
        let d = length items
            design =
                V.generate n $ \i ->
                    VU.generate (d + 1) $ \j ->
                        if j == 0
                            then 1.0
                            else let (_, _, dv) = items !! (j - 1) in dv VU.! i
        sol <- case qrLeastSquares design dTarget of
            Right s -> Just s
            Left _ ->
                let designNoInt =
                        V.generate n $ \i ->
                            VU.generate d $ \j ->
                                let (_, _, dv) = items !! j in dv VU.! i
                 in case qrLeastSquares designNoInt dTarget of
                        Right s0 -> Just (VU.cons 0 s0)
                        Left _ -> Nothing
        let b0 = round (sol VU.! 0) :: Int
            ws = [round (sol VU.! j) :: Int | j <- [1 .. d]]
            checkRow !i
                | i >= n = True
                | otherwise =
                    let v =
                            b0
                                + sum
                                    [ w * (iv VU.! i)
                                    | (w, (_, iv, _)) <- zip ws items
                                    ]
                     in v == (target VU.! i) && checkRow (i + 1)
        if not (checkRow 0)
            then Nothing
            else
                let terms =
                        [ if w == 1
                            then e
                            else
                                if w == -1
                                    then negate e
                                    else Lit w * e
                        | (w, (e, _, _)) <- zip ws items
                        , w /= 0
                        ]
                    rawExpr = case terms of
                        [] -> Lit b0
                        (t0 : ts) ->
                            let s = L.foldl' (+) t0 ts
                             in if b0 == 0 then s else s + Lit b0
                    opt = optimizeExpr rawExpr
                 in Just (opt, eSize opt)

-- | Fit Double holes of a Sketch directly via Dual-AD Levenberg-Marquardt.
fitDoubleSketchHoles ::
    Double ->
    M.Map T.Text (VU.Vector Double) ->
    VU.Vector Double ->
    Sketch Double ->
    Maybe (Expr Double, Double)
fitDoubleSketchHoles snapTol colMap target sketch
    | null holeNames || n == 0 = Nothing
    | not allDoubleHoles = Nothing
    | otherwise = do
        evalFn <- compileDualSketch holeNames colMap sketch
        let maxY = max 1.0 (VU.foldl' (\m y -> max m (abs y)) 0 target)
            p = length holeNames
            seeds =
                [ replicate p 1.0
                , replicate p maxY
                , [if even k then maxY else 1.0 | k <- [0 .. p - 1]]
                , replicate p 0.5
                , replicate p (-1.0)
                ]
            runs = [levenbergMarquardt 25 evalFn n target s | s <- seeds]
        case L.sortOn snd runs of
            ((bestTheta, _) : _) -> do
                let snapped = map (snapScalar snapTol) bestTheta
                    fills =
                        M.fromList
                            [ (nm, SomeExpr (Lit v))
                            | (nm, v) <- zip holeNames snapped
                            ]
                filled <- either (const Nothing) Just (fillSketch fills sketch)
                let predV =
                        VU.generate n $ \i ->
                            let Dual yHat _ = evalFn (map dualConst snapped) i
                             in yHat
                    mse = mseBetween predV target
                if isNaN mse || isInfinite mse
                    then Nothing
                    else Just (filled, mse)
            [] -> Nothing
  where
    n = VU.length target
    specs = sketchHoleSpecs sketch
    holeNames = [nm | HoleSpec nm _ <- specs]
    allDoubleHoles =
        all
            ( \(HoleSpec _ (_ :: proxy h)) ->
                isDoubleProxy (ProxyOf :: ProxyOf h)
            )
            specs

data ProxyOf a = ProxyOf

isDoubleProxy :: forall a. (Typeable a) => ProxyOf a -> Bool
isDoubleProxy _ = case testEquality (typeRep @a) (typeRep @Double) of
    Just Refl -> True
    Nothing -> False

compileDualSketch ::
    [T.Text] ->
    M.Map T.Text (VU.Vector Double) ->
    Sketch Double ->
    Maybe ([Dual] -> Int -> Dual)
compileDualSketch holeOrder colMap = go
  where
    idxMap = M.fromList (zip holeOrder [0 :: Int ..])
    go :: Sketch Double -> Maybe ([Dual] -> Int -> Dual)
    go (SExpr e) = compileDualExpr colMap e
    go (SHole nm) = do
        idx <- M.lookup nm idxMap
        pure (\params _ -> params !! idx)
    go (SUnary (op :: op b Double) sub) = do
        Refl <- testEquality (typeRep @b) (typeRep @Double)
        uid <- builtinOf (unaryId op)
        fn <- dualUnOp uid
        subFn <- go sub
        pure (\params i -> fn (subFn params i))
    go (SBinary (op :: op c b Double) l r) = do
        Refl <- testEquality (typeRep @c) (typeRep @Double)
        Refl <- testEquality (typeRep @b) (typeRep @Double)
        bid <- builtinOf (binaryId op)
        fn <- dualBinOp bid
        lFn <- go l
        rFn <- go r
        pure (\params i -> fn (lFn params i) (rFn params i))
    go SIf{} = Nothing
    go SNode{} = Nothing

compileDualExpr ::
    M.Map T.Text (VU.Vector Double) ->
    Expr Double ->
    Maybe ([Dual] -> Int -> Dual)
compileDualExpr colMap expr = case expr of
    Lit v -> Just (\_ _ -> dualConst v)
    Col nm -> do
        vec <- M.lookup nm colMap
        Just (\_ i -> dualConst (vec VU.! i))
    Unary (op :: op b Double) sub -> do
        Refl <- testEquality (typeRep @b) (typeRep @Double)
        uid <- builtinOf (unaryId op)
        fn <- dualUnOp uid
        subFn <- compileDualExpr colMap sub
        Just (\params i -> fn (subFn params i))
    Binary (op :: op c b Double) l r -> do
        Refl <- testEquality (typeRep @c) (typeRep @Double)
        Refl <- testEquality (typeRep @b) (typeRep @Double)
        bid <- builtinOf (binaryId op)
        fn <- dualBinOp bid
        lFn <- compileDualExpr colMap l
        rFn <- compileDualExpr colMap r
        Just (\params i -> fn (lFn params i) (rFn params i))
    _ -> Nothing

dualUnOp :: UnOpId -> Maybe (Dual -> Dual)
dualUnOp uid = case uid of
    UNegate -> Just negate
    UAbs -> Just abs
    UExp -> Just exp
    ULog -> Just log
    USqrt -> Just sqrt
    USin -> Just sin
    UCos -> Just cos
    UTan -> Just tan
    UAtan -> Just atan
    _ -> Nothing

dualBinOp :: BinOpId -> Maybe (Dual -> Dual -> Dual)
dualBinOp bid = case bid of
    BAdd -> Just (+)
    BSub -> Just (-)
    BMult -> Just (*)
    BDivide -> Just (/)
    _ -> Nothing

-- | Tier 4: Mine candidate piecewise split thresholds from sorted x/y pairs.
mineThresholds :: VU.Vector Double -> VU.Vector Double -> [Double]
mineThresholds xVec yVec
    | n < 2 = []
    | otherwise =
        let pairs =
                L.sortOn
                    fst
                    [ (xVec VU.! i, yVec VU.! i)
                    | i <- [0 .. n - 1]
                    ]
            uniq = dedupX pairs
            ratioJumps =
                [ ( abs (safeRatio y2 x2 - safeRatio y1 x1)
                  , [snapScalar 1e-6 x2, snapScalar 1e-6 ((x1 + x2) / 2)]
                  )
                | ((x1, y1), (x2, y2)) <- zip uniq (drop 1 uniq)
                , x2 - x1 > 1e-9
                ]
            slopeJumps =
                [ ( abs ((y3 - y2) / (x3 - x2) - (y2 - y1) / (x2 - x1))
                  , [snapScalar 1e-6 x2, snapScalar 1e-6 ((x1 + x2) / 2)]
                  )
                | ((x1, y1), (x2, y2), (x3, y3)) <-
                    zip3 uniq (drop 1 uniq) (drop 2 uniq)
                , x2 - x1 > 1e-9 && x3 - x2 > 1e-9
                ]
            quantiles =
                [ snapScalar 1e-6 (fst (uniq !! idx))
                | q <- [1, 2, 3 :: Int]
                , let idx = (q * length uniq) `div` 4
                , idx < length uniq
                ]
            ranked =
                concatMap snd (take 3 (L.sortBy (comparing (Down . fst)) ratioJumps))
                    ++ concatMap snd (take 3 (L.sortBy (comparing (Down . fst)) slopeJumps))
                    ++ quantiles
         in take 8 (dedupDoubles ranked)
  where
    n = min (VU.length xVec) (VU.length yVec)
    safeRatio y x = if abs x < 1e-9 then y else y / x
    dedupX [] = []
    dedupX [p] = [p]
    dedupX (p@(x1, _) : rest@((x2, _) : _))
        | abs (x2 - x1) < 1e-9 = dedupX (p : drop 1 rest)
        | otherwise = p : dedupX rest
    dedupDoubles = go []
      where
        go acc [] = reverse acc
        go acc (v : vs)
            | any (\u -> abs (u - v) < 1e-7) acc = go acc vs
            | otherwise = go (v : acc) vs

-- | Mine frequent string delimiters present across observed text columns.
mineDelimiters :: [T.Text] -> [T.Text]
mineDelimiters samples =
    let candidates =
            [ ", "
            , ". "
            , " "
            , ","
            , "@"
            , "."
            , "-"
            , "/"
            , "_"
            , "="
            , ":"
            , ";"
            , "|"
            , "["
            , "]"
            , "("
            , ")"
            , "$"
            ]
        nonEmpty = take 64 (filter (not . T.null) samples)
     in [ d
        | d <- candidates
        , any (T.isInfixOf d) nonEmpty
        ]

-- | Mine constant prefixes, suffixes, and non-input glue literals from outputs.
mineTextLiterals :: [[T.Text]] -> [T.Text] -> [T.Text]
mineTextLiterals inputRows outputs
    | null nonEmptyOut = []
    | otherwise =
        L.nub $
            filter
                (\t -> not (T.null t) && T.length t <= 24)
                (prefixes ++ suffixes ++ glueTokens)
  where
    nonEmptyOut = filter (not . T.null) outputs
    lcp a b = T.pack (map fst (takeWhile (uncurry (==)) (T.zip a b)))
    lcs a b = T.reverse (lcp (T.reverse a) (T.reverse b))
    commonPre = L.foldl1' lcp nonEmptyOut
    commonSuf = L.foldl1' lcs nonEmptyOut
    prefixes = [commonPre | not (T.null commonPre)]
    suffixes = [commonSuf | not (T.null commonSuf)]
    glueTokens =
        concat
            [ extractUnseen rowIns out
            | (rowIns, out) <- take 16 (zip inputRows outputs)
            , not (T.null out)
            ]
    extractUnseen rowIns out =
        let loweredIns = map T.toLower rowIns
            pieces =
                T.groupBy
                    (\a b -> Char.isAlphaNum a == Char.isAlphaNum b)
                    out
         in [ p
            | p <- pieces
            , not (any (T.isInfixOf (T.toLower p)) loweredIns)
            ]

-- | Detect strftime date formats matching observed input and output strings.
mineDateFormats :: [T.Text] -> [T.Text] -> [(T.Text, T.Text)]
mineDateFormats inputs outputs =
    [ (inFmt, outFmt)
    | (inFmt, inCheck) <- knownFormats
    , not (null sampleIns) && all inCheck sampleIns
    , (outFmt, outCheck) <- knownFormats
    , outFmt /= inFmt
    , not (null sampleOuts) && all outCheck sampleOuts
    ]
  where
    sampleIns = take 8 (filter (not . T.null) inputs)
    sampleOuts = take 8 (filter (not . T.null) outputs)
    isDigits k s = T.length s == k && T.all Char.isDigit s
    isRange lo hi k s =
        isDigits k s
            && let v = read (T.unpack s) :: Int in v >= lo && v <= hi
    split3 sep s = case T.splitOn sep s of
        [a, b, c] -> Just (a, b, c)
        _ -> Nothing
    ymd sep s = case split3 sep s of
        Just (y, m, d) -> isDigits 4 y && isRange 1 12 2 m && isRange 1 31 2 d
        Nothing -> False
    mdy sep s = case split3 sep s of
        Just (m, d, y) -> isRange 1 12 2 m && isRange 1 31 2 d && isDigits 4 y
        Nothing -> False
    dmy sep s = case split3 sep s of
        Just (d, m, y) -> isRange 1 31 2 d && isRange 1 12 2 m && isDigits 4 y
        Nothing -> False
    compactYmd s =
        T.length s == 8
            && isDigits 4 (T.take 4 s)
            && isRange 1 12 2 (T.take 2 (T.drop 4 s))
            && isRange 1 31 2 (T.drop 6 s)
    knownFormats =
        [ ("%Y-%m-%d", ymd "-")
        , ("%m/%d/%Y", mdy "/")
        , ("%d/%m/%Y", dmy "/")
        , ("%Y/%m/%d", ymd "/")
        , ("%d-%m-%Y", dmy "-")
        , ("%m-%d-%Y", mdy "-")
        , ("%Y%m%d", compactYmd)
        ]

mseBetween :: VU.Vector Double -> VU.Vector Double -> Double
mseBetween a b =
    let n = max 1 (VU.length a)
     in VU.sum (VU.zipWith (\x y -> let d = x - y in d * d) a b)
            / fromIntegral n
