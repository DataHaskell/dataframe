-- | A fuel-bounded, deterministic algebraic simplifier.
module DataFrame.SymbolicRegression.Simplify (
    simplify,
) where

import DataFrame.SymbolicRegression.Expr (BinOp (..), SRExpr (..), UnOp (..))

-- | Simplify to a fixed point (bounded by a fuel counter).
simplify :: SRExpr -> SRExpr
simplify = go (12 :: Int)
  where
    go 0 e = e
    go fuel e =
        let e' = step e
         in if e' == e then e else go (fuel - 1) e'

step :: SRExpr -> SRExpr
step (SUn op e) = simplifyUn op (step e)
step (SBin op a b) = simplifyBin op (step a) (step b)
step e = e

simplifyUn :: UnOp -> SRExpr -> SRExpr
simplifyUn SNeg (SUn SNeg e) = e
simplifyUn SSquare (SUn SNeg e) = SUn SSquare e
simplifyUn op (SConst c) =
    let v = foldUn op c
     in if isNaN v || isInfinite v then SUn op (SConst c) else SConst v
simplifyUn op e = SUn op e

simplifyBin :: BinOp -> SRExpr -> SRExpr -> SRExpr
simplifyBin op (SConst a) (SConst b) =
    let v = foldBin op a b
     in if isNaN v || isInfinite v then SBin op (SConst a) (SConst b) else SConst v
simplifyBin SAdd a (SConst 0) = a
simplifyBin SAdd (SConst 0) b = b
simplifyBin SAdd a (SUn SNeg b) = simplifyBin SSub a b
simplifyBin SAdd (SUn SNeg a) b = simplifyBin SSub b a
simplifyBin SSub a (SConst 0) = a
simplifyBin SSub (SConst 0) b = simplifyUn SNeg b
simplifyBin SSub a (SUn SNeg b) = simplifyBin SAdd a b
simplifyBin SSub a b | a == b = SConst 0
simplifyBin SMul _ (SConst 0) = SConst 0
simplifyBin SMul (SConst 0) _ = SConst 0
simplifyBin SMul a (SConst 1) = a
simplifyBin SMul (SConst 1) b = b
simplifyBin SMul a (SConst (-1)) = simplifyUn SNeg a
simplifyBin SMul (SConst (-1)) b = simplifyUn SNeg b
simplifyBin SDiv (SConst 0) _ = SConst 0
simplifyBin SDiv a (SConst 1) = a
simplifyBin SDiv a (SConst (-1)) = simplifyUn SNeg a
simplifyBin SDiv a b | a == b = SConst 1
simplifyBin op a b
    | commutative op && a > b = SBin op b a
    | otherwise = SBin op a b

commutative :: BinOp -> Bool
commutative SAdd = True
commutative SMul = True
commutative _ = False

foldBin :: BinOp -> Double -> Double -> Double
foldBin SAdd a b = a + b
foldBin SSub a b = a - b
foldBin SMul a b = a * b
foldBin SDiv a b = a / b

foldUn :: UnOp -> Double -> Double
foldUn SNeg = negate
foldUn SSquare = \x -> x * x
foldUn SCube = \x -> x * x * x
foldUn SRecip = (1 /)
foldUn SSin = sin
foldUn SCos = cos
foldUn SExp = exp
foldUn SLog = log
foldUn SSqrt = sqrt
