{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Internal GADT representation for typed expression sketches.
module DataFrame.Synthesis.Internal.Sketch (
    Sketch (..),
    SomeSketch (..),
    HoleSpec (..),
    showSketch,
    hole,
    sCol,
    sLit,
    sIf,
    sMin,
    sMax,
    sNot,
    liftExpr,
    sketchHoles,
    sketchHoleSpecs,
    sketchColumns,
    sketchSize,
    fillSketch,
    (.==?),
    (./=?),
    (.<?),
    (.<=?),
    (.>?),
    (.>=?),
    (.&&?),
    (.||?),
) where

import qualified Data.Map.Strict as M
import Data.Proxy (Proxy (..))
import qualified Data.Set as S
import Data.String (IsString (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import Type.Reflection (typeRep)

import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (
    BinOpId (..),
    BinUDF (..),
    BinaryOp,
    Expr (..),
    OpRef (..),
    SomeExpr (..),
    UnOpId (..),
    UnUDF (..),
    UnaryOp,
    binaryName,
    eSize,
    getColumns,
    prettyPrint,
    unaryName,
 )

-- | A partially specified 'Expr' containing typed 'SHole' placeholders.
data Sketch a where
    SExpr :: !(Expr a) -> Sketch a
    SHole :: (Columnable a) => !T.Text -> Sketch a
    SUnary ::
        (UnaryOp op, Columnable b, Columnable a) =>
        !(op b a) -> !(Sketch b) -> Sketch a
    SBinary ::
        (BinaryOp op, Columnable c, Columnable b, Columnable a) =>
        !(op c b a) -> !(Sketch c) -> !(Sketch b) -> Sketch a
    SIf ::
        (Columnable a) =>
        !(Sketch Bool) -> !(Sketch a) -> !(Sketch a) -> Sketch a
    -- | A named operator over any number of children, with its weight.
    SNode ::
        (Columnable a) =>
        !T.Text ->
        !Int ->
        ![SomeSketch] ->
        !([SomeExpr] -> Maybe (Expr a)) ->
        Sketch a

-- | A sketch of some column type.
data SomeSketch where
    SomeSketch :: (Columnable a) => Sketch a -> SomeSketch

-- | Name and expected type of a hole appearing in a 'Sketch'.
data HoleSpec where
    HoleSpec :: (Columnable a) => !T.Text -> !(Proxy a) -> HoleSpec

-- | A named typed hole to be filled by 'DataFrame.Synthesis.complete'.
hole :: (Columnable a) => T.Text -> Sketch a
hole = SHole

-- | A column reference lifted into a 'Sketch'.
sCol :: (Columnable a) => T.Text -> Sketch a
sCol = SExpr . Col

-- | A literal value lifted into a 'Sketch'.
sLit :: (Columnable a) => a -> Sketch a
sLit = SExpr . Lit

-- | Lift an existing concrete 'Expr' into a 'Sketch'.
liftExpr :: Expr a -> Sketch a
liftExpr = SExpr

-- | Conditional branch over sketches.
sIf :: (Columnable a) => Sketch Bool -> Sketch a -> Sketch a -> Sketch a
sIf = SIf

sMin :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch a
sMin = SBinary (MkBinaryOp min (Builtin BMin) Nothing True 9)

sMax :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch a
sMax = SBinary (MkBinaryOp max (Builtin BMax) Nothing True 9)

sNot :: Sketch Bool -> Sketch Bool
sNot = SUnary (MkUnaryOp not (Builtin UNot) Nothing)

infix 4 .==?, ./=?, .<?, .<=?, .>?, .>=?
infixr 3 .&&?
infixr 2 .||?

(.==?) :: (Columnable a) => Sketch a -> Sketch a -> Sketch Bool
(.==?) = SBinary (MkBinaryOp (==) (Builtin BEq) (Just "==") True 4)

(./=?) :: (Columnable a) => Sketch a -> Sketch a -> Sketch Bool
(./=?) = SBinary (MkBinaryOp (/=) (Builtin BNeq) (Just "/=") True 4)

(.<?) :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch Bool
(.<?) = SBinary (MkBinaryOp (<) (Builtin BLt) (Just "<") False 4)

(.<=?) :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch Bool
(.<=?) = SBinary (MkBinaryOp (<=) (Builtin BLeq) (Just "<=") False 4)

(.>?) :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch Bool
(.>?) = SBinary (MkBinaryOp (>) (Builtin BGt) (Just ">") False 4)

(.>=?) :: (Columnable a, Ord a) => Sketch a -> Sketch a -> Sketch Bool
(.>=?) = SBinary (MkBinaryOp (>=) (Builtin BGeq) (Just ">=") False 4)

(.&&?) :: Sketch Bool -> Sketch Bool -> Sketch Bool
(.&&?) = SBinary (MkBinaryOp (&&) (Builtin BAnd) (Just "&&") True 3)

(.||?) :: Sketch Bool -> Sketch Bool -> Sketch Bool
(.||?) = SBinary (MkBinaryOp (||) (Builtin BOr) (Just "||") True 2)

instance (Num a, Columnable a) => Num (Sketch a) where
    (+) = SBinary (MkBinaryOp (+) (Builtin BAdd) (Just "+") True 6)
    (-) = SBinary (MkBinaryOp (-) (Builtin BSub) (Just "-") False 6)
    (*) = SBinary (MkBinaryOp (*) (Builtin BMult) (Just "*") True 7)
    negate = SUnary (MkUnaryOp negate (Builtin UNegate) Nothing)
    abs = SUnary (MkUnaryOp abs (Builtin UAbs) Nothing)
    signum = SUnary (MkUnaryOp signum (Builtin USignum) Nothing)
    fromInteger = SExpr . fromInteger

instance (Fractional a, Columnable a) => Fractional (Sketch a) where
    (/) = SBinary (MkBinaryOp (/) (Builtin BDivide) (Just "/") False 7)
    fromRational = SExpr . fromRational

instance (Floating a, Columnable a) => Floating (Sketch a) where
    pi = SExpr pi
    exp = SUnary (MkUnaryOp exp (Builtin UExp) Nothing)
    log = SUnary (MkUnaryOp log (Builtin ULog) Nothing)
    sqrt = SUnary (MkUnaryOp sqrt (Builtin USqrt) Nothing)
    (**) = SBinary (MkBinaryOp (**) (Builtin BExponentiate) (Just "**") False 8)
    logBase = SBinary (MkBinaryOp logBase (Builtin BLogBase) Nothing False 1)
    sin = SUnary (MkUnaryOp sin (Builtin USin) Nothing)
    cos = SUnary (MkUnaryOp cos (Builtin UCos) Nothing)
    tan = SUnary (MkUnaryOp tan (Builtin UTan) Nothing)
    asin = SUnary (MkUnaryOp asin (Builtin UAsin) Nothing)
    acos = SUnary (MkUnaryOp acos (Builtin UAcos) Nothing)
    atan = SUnary (MkUnaryOp atan (Builtin UAtan) Nothing)
    sinh = SUnary (MkUnaryOp sinh (Builtin USinh) Nothing)
    cosh = SUnary (MkUnaryOp cosh (Builtin UCosh) Nothing)
    asinh = SUnary (MkUnaryOp asinh (Builtin UAsinh) Nothing)
    acosh = SUnary (MkUnaryOp acosh (Builtin UAcosh) Nothing)
    atanh = SUnary (MkUnaryOp atanh (Builtin UAtanh) Nothing)

instance (IsString a, Columnable a) => IsString (Sketch a) where
    fromString = SExpr . fromString

-- | Unique holes in left-to-right order of first appearance.
sketchHoleSpecs :: Sketch a -> [HoleSpec]
sketchHoleSpecs = dedup S.empty . collect
  where
    collect :: forall x. Sketch x -> [HoleSpec]
    collect (SExpr _) = []
    collect (SHole n) = [HoleSpec n (Proxy @x)]
    collect (SUnary _ e) = collect e
    collect (SBinary _ l r) = collect l ++ collect r
    collect (SIf c l r) = collect c ++ collect l ++ collect r
    collect (SNode _ _ kids _) = concat [collect k | SomeSketch k <- kids]
    dedup :: S.Set T.Text -> [HoleSpec] -> [HoleSpec]
    dedup _ [] = []
    dedup seen (h@(HoleSpec n _) : hs)
        | S.member n seen = dedup seen hs
        | otherwise = h : dedup (S.insert n seen) hs

-- | Hole names in left-to-right order of first appearance.
sketchHoles :: Sketch a -> [T.Text]
sketchHoles s = [n | HoleSpec n _ <- sketchHoleSpecs s]

-- | Column names referenced by concrete parts of the sketch.
sketchColumns :: Sketch a -> [T.Text]
sketchColumns (SExpr e) = getColumns e
sketchColumns (SHole _) = []
sketchColumns (SUnary _ e) = sketchColumns e
sketchColumns (SBinary _ l r) = sketchColumns l ++ sketchColumns r
sketchColumns (SIf c l r) = sketchColumns c ++ sketchColumns l ++ sketchColumns r
sketchColumns (SNode _ _ kids _) = concat [sketchColumns k | SomeSketch k <- kids]

-- | Total AST node count of a sketch (each hole counts as 1).
sketchSize :: Sketch a -> Int
sketchSize (SExpr e) = eSize e
sketchSize (SHole _) = 1
sketchSize (SUnary _ e) = 1 + sketchSize e
sketchSize (SBinary _ l r) = 1 + sketchSize l + sketchSize r
sketchSize (SIf c l r) = 1 + sketchSize c + sketchSize l + sketchSize r
sketchSize (SNode _ _ kids _) = 1 + sum [sketchSize k | SomeSketch k <- kids]

-- | Instantiate every hole from @fills@, checking that types match.
fillSketch :: M.Map T.Text SomeExpr -> Sketch a -> Either String (Expr a)
fillSketch fills = go
  where
    go :: forall x. Sketch x -> Either String (Expr x)
    go (SExpr e) = Right e
    go (SHole n) = case M.lookup n fills of
        Nothing -> Left ("fillSketch: unfilled hole ?" ++ T.unpack n)
        Just (SomeExpr (t :: Expr c)) -> case testEquality (typeRep @x) (typeRep @c) of
            Just Refl -> Right t
            Nothing ->
                Left $
                    "fillSketch: hole ?"
                        ++ T.unpack n
                        ++ " has type "
                        ++ show (typeRep @x)
                        ++ " but filler has type "
                        ++ show (typeRep @c)
    go (SUnary op e) = Unary op <$> go e
    go (SBinary op l r) = Binary op <$> go l <*> go r
    go (SIf c l r) = If <$> go c <*> go l <*> go r
    go (SNode name _ kids build) = do
        filled <- traverse (\(SomeSketch k) -> SomeExpr <$> go k) kids
        maybe
            (Left ("fillSketch: ill-typed node " ++ T.unpack name))
            Right
            (build filled)

-- | An s-expression view: holes print as @?name@, nodes as @(name args)@.
showSketch :: Sketch a -> String
showSketch s = case s of
    SExpr e -> prettyPrint e
    SHole n -> '?' : T.unpack n
    SUnary op e -> call (T.unpack (unaryName op)) [showSketch e]
    SBinary op l r -> call (T.unpack (binaryName op)) [showSketch l, showSketch r]
    SIf c l r -> call "if" [showSketch c, showSketch l, showSketch r]
    SNode name _ kids _ -> call (T.unpack name) [showSketch k | SomeSketch k <- kids]
  where
    call name [] = name
    call name args = "(" ++ unwords (name : args) ++ ")"
