{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Binders, typed closures, guarded conditional arms, and substitution.
module Operations.Lambda (tests) where

import Data.Either (isLeft)
import Data.Function ((&))
import qualified Data.Map.Strict as M
import qualified Data.Text as T

import qualified DataFrame as D
import DataFrame.Expr.Serialize (decodeExprAt, encodeExpr)
import DataFrame.Expression.Operators (as, ifThenElse, (./=.), (.>.))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression
import DataFrame.Internal.Interpreter (interpret, interpretAggregation)
import Type.Reflection (SomeTypeRep (..), typeRep)

import Test.HUnit

a, b :: Expr Int
a = Col "a"
b = Col "b"

v :: Int -> Expr Int
v = Var

-- | Equal by every notion of identity the search relies on.
same :: String -> Expr x -> Expr x -> Test
same label l r =
    TestLabel label . TestList $
        [ TestCase (assertBool "eqExpr" (eqExpr l r))
        , TestCase (assertEqual "structuralKey" (structuralKey l) (structuralKey r))
        , TestCase (assertEqual "show" (show (normalize l)) (show (normalize r)))
        ]

plusOne :: Expr (Int -> Int)
plusOne = Lam (v 0 + 1)

-- | Rows: a list column, two integer columns and a grouping key.
frame :: D.DataFrame
frame =
    D.fromColumns
        [ ("xs", D.fromList [[1, -2, 3], [], [-4, 5], [6 :: Int]])
        , ("a", D.fromList [10, 20, 30, 40 :: Int])
        , ("b", D.fromList [2, 0, 5, 0 :: Int])
        , ("k", D.fromList ["u", "v", "u", "v" :: T.Text])
        ]

xs :: Expr [Int]
xs = Col "xs"

-- | A named function applied through the closure tier.
call1 :: (Columnable p, Columnable r) => T.Text -> (p -> r) -> Expr p -> Expr r
call1 name f = App (Prim (Named name) f)

call2 ::
    (Columnable p, Columnable q, Columnable r) =>
    T.Text -> (p -> q -> r) -> Expr p -> Expr q -> Expr r
call2 name f x = App (App (Prim (Named name) f) x)

inc :: Expr Int -> Expr Int
inc = call1 "inc" (+ 1)

rows :: (Columnable r, Eq r, Show r) => String -> [r] -> Expr r -> Test
rows label want e =
    TestLabel label . TestCase $
        assertEqual label want (D.columnAsList e (D.derive "out" e frame))

roundtrip :: (Columnable r, Eq r, Show r) => String -> Expr r -> Test
roundtrip label e = TestLabel (label ++ " wire roundtrip") . TestCase $
    case encodeExpr e >>= decodeExprAt of
        Left err -> assertFailure ("roundtrip failed: " ++ err)
        Right e' ->
            assertEqual
                label
                (D.columnAsList e (D.derive "out" e frame))
                (D.columnAsList e' (D.derive "out" e' frame))

grouped :: String -> Expr Int -> Expr Int -> Test
grouped label l r =
    TestLabel label . TestCase $
        assertEqual label (run r) (run l)
  where
    run e =
        D.columnAsList
            (Col "s" :: Expr Int)
            ( frame
                & D.groupBy ["k"]
                & D.aggregate [e `as` "s"]
                & D.sortBy [D.Asc (Col @T.Text "k")]
            )

tests :: [Test]
tests =
    [ rows
        "filter with a lambda"
        [[1, 3], [], [5], [6]]
        (App (App (Prim (Builtin PFilter) (filter @Int)) (lam (.>. 0))) xs)
    , rows
        "map with a lambda"
        [[1, 4, 9], [], [16, 25], [36]]
        (App (App (Prim (Builtin PMap) (map @Int @Int)) (lam (\x -> x * x))) xs)
    , rows
        "foldr with a seed is total on the empty list"
        [2, 0, 1, 6]
        ( App
            ( App
                ( App
                    (Prim (Builtin PFoldr) (foldr @[] @Int @Int))
                    (lam (\x -> lam (x +)))
                )
                0
            )
            xs
        )
    , rows
        "a lambda may read a column of the row it runs on"
        [[11, 8, 13], [], [26, 35], [46]]
        (App (App (Prim (Builtin PMap) (map @Int @Int)) (lam (+ a))) xs)
    , rows "an applied lambda reduces to its body" [11, 21, 31, 41] (App plusOne a)
    , rows "a named function agrees with the operator" [11, 21, 31, 41] (inc a)
    , rows "an application of constants" [4, 4, 4, 4] (inc 3)
    , rows
        "a branch not taken is not run on its rows"
        [5, 0, 6, 0]
        ( ifThenElse
            (b ./=. 0)
            (call2 "div" div a b)
            0
        )
    , rows
        "guarded If inside a lambda does not divide by zero on masked rows"
        [[6, 3, 8], [], [2, 11], [0]]
        ( F.listMap
            (\x -> ifThenElse (b ./=. 0) (x + F.div a b) 0)
            xs
        )
    , rows
        "a named function over a window"
        [41, 61, 41, 61]
        (inc (F.over ["k"] (F.sum a)))
    , grouped "a named function inside an aggregation" (F.sum (inc a)) (F.sum (a + 1))
    , grouped "a named function of an aggregate" (inc (F.sum a)) (F.sum a + 1)
    , TestLabel "mixing rows and aggregates in an application is an error" . TestCase $
        assertBool
            "Left"
            ( isLeft
                ( interpretAggregation @Int
                    (D.groupBy ["k"] frame)
                    (call2 "minus" (-) (F.sum a) a)
                )
            )
    , TestLabel "an aggregation cannot use a bound variable" . TestCase $
        assertBool
            "Left"
            ( isLeft
                ( interpret @[Int]
                    frame
                    (App (App (Prim (Builtin PMap) (map @Int @Int)) (Lam (F.sum (a + Var 0)))) xs)
                )
            )
    , TestLabel "an unbound variable does not evaluate" . TestCase $
        assertBool "Left" (isLeft (interpret @Int frame (inc (v 0))))
    , TestLabel "an ill-typed beta-redex returns Left instead of crashing" . TestCase $
        assertBool
            "Left"
            ( isLeft
                ( interpret @Bool
                    frame
                    (App (Lam (Var 0 :: Expr Bool) :: Expr (Int -> Bool)) a)
                )
            )
    , same
        "lam builds de Bruijn indices"
        (lam (\x -> lam (x -)))
        (Lam (Lam (v 1 - v 0)) :: Expr (Int -> Int -> Int))
    , same
        "an inner lam does not capture the outer variable"
        (lam (\x -> App (lam (\y -> y - x)) x))
        (Lam (App (Lam (v 0 - v 1)) (v 0)) :: Expr (Int -> Int))
    , same
        "sibling lams under one binder"
        (lam (\x -> App (lam (\y -> y - x)) (App (lam (x -)) x)))
        (Lam (App (Lam (v 0 - v 1)) (App (Lam (v 1 - v 0)) (v 0))) :: Expr (Int -> Int))
    , same "beta" (App plusOne a) (a + 1)
    , same
        "beta shifts an argument moved under a binder"
        (Lam (App (Lam (Lam (v 1 - v 0))) (v 0)) :: Expr (Int -> Int -> Int))
        (Lam (Lam (v 1 - v 0)))
    , same
        "beta lowers variables bound outside the removed binder"
        (Lam (App (Lam (v 1 - v 0)) a) :: Expr (Int -> Int))
        (Lam (v 0 - a))
    , TestLabel "lambdas of different argument types have different keys" . TestCase $
        assertBool
            "keys"
            ( structuralKey (Lam (Lit 1) :: Expr (Int -> Int))
                /= structuralKey (Lam (Lit 1) :: Expr (Bool -> Int))
            )
    , same
        "substituteColumns reaches under a binder"
        (substituteColumns (M.fromList [("a", SomeExpr (b + 1))]) (App (Lam (v 0 - a)) a))
        ((b + 1) - (b + 1))
    , let subs = M.fromList [("a", SomeExpr (b + 1))]
          e = v 0 - a
       in same
            "shift commutes with substituteColumns"
            (shift 1 0 (substituteColumns subs e))
            (substituteColumns subs (shift 1 0 e))
    , same
        "replaceExpr reaches under a binder"
        (replaceExpr a b (Lam (v 0 - a) :: Expr (Int -> Int)))
        (Lam (v 0 - b))
    , TestLabel "typecheck" . TestList $
        [ TestCase (assertEqual "bound" (Right ()) (typecheck [] plusOne))
        , TestCase (assertBool "unbound" (isLeft (typecheck [] (v 0))))
        , TestCase
            ( assertBool
                "wrong type"
                (isLeft (typecheck [] (Lam (Var 0 :: Expr Bool) :: Expr (Int -> Bool))))
            )
        , TestCase
            ( assertEqual
                "environment"
                (Right ())
                (typecheck [SomeTypeRep (typeRep @Int)] (v 0))
            )
        ]
    , TestLabel "closed and binderClosed" . TestList $
        [ TestCase (assertBool "lambda" (closed plusOne))
        , TestCase
            ( assertBool
                "column not closed"
                (not (closed (Lam (v 0 - a) :: Expr (Int -> Int))))
            )
        , TestCase
            ( assertBool
                "column is binderClosed"
                (binderClosed (Lam (v 0 - a) :: Expr (Int -> Int)))
            )
        , TestCase (assertBool "free variable" (not (closed (v 0))))
        ]
    , TestLabel "columns and size see through binders" . TestList $
        [ TestCase
            (assertEqual "columns" ["a"] (getColumns (Lam (v 0 - a) :: Expr (Int -> Int))))
        , TestCase (assertEqual "size" 4 (eSize (Lam (v 0 - a) :: Expr (Int -> Int))))
        ]
    , TestLabel "prettyPrint" . TestList $
        [ TestCase $
            assertEqual
                "filter"
                "filter (\\x0 -> x0 .>. 0) xs"
                ( prettyPrint
                    ( App
                        (App (Prim (Builtin PFilter) (filter @Int)) (Lam (v 0 .>. 0)))
                        (Col "xs")
                    )
                )
        , TestCase $
            assertEqual
                "nested lambdas share one arrow"
                "\\x0 x1 -> x0 - x1"
                (prettyPrint (Lam (Lam (v 1 - v 0)) :: Expr (Int -> Int -> Int)))
        ]
    , roundtrip "listFilter" (F.listFilter (.>. 0) xs)
    , roundtrip "listMap" (F.listMap (\x -> x * x + a) xs)
    , roundtrip "listFold" (F.listFold (+) 0 xs)
    ]
