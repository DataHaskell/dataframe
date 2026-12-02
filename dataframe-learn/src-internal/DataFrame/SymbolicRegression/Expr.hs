{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}

-- | The symbolic-regression expression tree with protected, total operators.
module DataFrame.SymbolicRegression.Expr (
    SRExpr (..),
    BinOp (..),
    UnOp (..),
    evalSR,
    evalSR1,
    toDataFrameExpr,
    srSize,
    countConstants,
    constants,
    setConstants,
    allBinOps,
    allUnOps,
) where

import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import DataFrame.Expression.Operators ((.*.), (.+.), (.-.), (./.))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Expression (Expr (..))

data BinOp = SAdd | SSub | SMul | SDiv
    deriving (Eq, Ord, Show, Enum, Bounded)

data UnOp
    = SNeg
    | SSquare
    | SCube
    | SRecip
    | SSin
    | SCos
    | SExp
    | SLog
    | SSqrt
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | A symbolic-regression expression over feature variables and constants.
data SRExpr
    = SVar !Int
    | SConst !Double
    | SUn !UnOp SRExpr
    | SBin !BinOp SRExpr SRExpr
    deriving (Eq, Ord, Show)

allBinOps :: [BinOp]
allBinOps = [minBound .. maxBound]

allUnOps :: [UnOp]
allUnOps = [minBound .. maxBound]

-- | Evaluate over a column-major feature matrix with protected operators.
evalSR :: V.Vector (VU.Vector Double) -> Int -> SRExpr -> VU.Vector Double
evalSR feats n = go
  where
    nCols = V.length feats
    go (SVar j)
        | j >= 0 && j < nCols = feats V.! j
        | otherwise = VU.replicate n 0
    go (SConst c) = VU.replicate n c
    go (SUn op e) = VU.map (unFn op) (go e)
    go (SBin op a b) = VU.zipWith (binFn op) (go a) (go b)

-- | Evaluate at a single row index without allocating intermediate vectors.
evalSR1 :: V.Vector (VU.Vector Double) -> Int -> SRExpr -> Double
evalSR1 feats !row = go
  where
    !nCols = V.length feats
    go (SVar j)
        | j >= 0 && j < nCols = (feats V.! j) VU.! row
        | otherwise = 0
    go (SConst c) = c
    go (SUn op e) = unFn op (go e)
    go (SBin op a b) = binFn op (go a) (go b)

binFn :: BinOp -> Double -> Double -> Double
binFn SAdd !a !b = a + b
binFn SSub !a !b = a - b
binFn SMul !a !b = a * b
binFn SDiv !a !b = a / b

unFn :: UnOp -> Double -> Double
unFn SNeg = negate
unFn SSquare = \x -> x * x
unFn SCube = \x -> x * x * x
unFn SRecip = (1 /)
unFn SSin = sin
unFn SCos = cos
unFn SExp = exp
unFn SLog = log
unFn SSqrt = sqrt

-- | Translate to a dataframe expression over the named feature columns.
toDataFrameExpr :: V.Vector T.Text -> SRExpr -> Expr Double
toDataFrameExpr names = go
  where
    go (SVar j)
        | j >= 0 && j < V.length names = Col (names V.! j)
        | otherwise = F.lit 0
    go (SConst c) = F.lit c
    go (SUn op e) = unExpr op (go e)
    go (SBin op a b) = binExpr op (go eLeft) (go eRight)
      where
        eLeft = a
        eRight = b
    unExpr SNeg = negate
    unExpr SSquare = (`F.pow` 2)
    unExpr SCube = (`F.pow` 3)
    unExpr SRecip = \e -> F.lit 1 ./. e
    unExpr SSin = sin
    unExpr SCos = cos
    unExpr SExp = exp
    unExpr SLog = log
    unExpr SSqrt = sqrt
    binExpr SAdd = (.+.)
    binExpr SSub = (.-.)
    binExpr SMul = (.*.)
    binExpr SDiv = (./.)

srSize :: SRExpr -> Int
srSize (SVar _) = 1
srSize (SConst _) = 1
srSize (SUn _ e) = 1 + srSize e
srSize (SBin _ a b) = 1 + srSize a + srSize b

countConstants :: SRExpr -> Int
countConstants (SConst _) = 1
countConstants (SVar _) = 0
countConstants (SUn _ e) = countConstants e
countConstants (SBin _ a b) = countConstants a + countConstants b

-- | The constant values in left-to-right traversal order.
constants :: SRExpr -> [Double]
constants root = go root []
  where
    go (SConst c) acc = c : acc
    go (SVar _) acc = acc
    go (SUn _ e) acc = go e acc
    go (SBin _ a b) acc = go a (go b acc)

-- | Replace the constants in traversal order; extra values are ignored.
setConstants :: [Double] -> SRExpr -> SRExpr
setConstants vals e = fst (go vals e)
  where
    go vs (SConst _) = case vs of
        (v : rest) -> (SConst v, rest)
        [] -> (SConst 0, [])
    go vs (SVar j) = (SVar j, vs)
    go vs (SUn op a) = let (a', vs') = go vs a in (SUn op a', vs')
    go vs (SBin op a b) =
        let (a', vs') = go vs a
            (b', vs'') = go vs' b
         in (SBin op a' b', vs'')
