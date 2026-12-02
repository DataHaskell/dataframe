{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Shared assertion helpers for the internal synthesis benchmark suite.
module Synthesis.Support (
    expectSolved,
    expectCandidate,
    evalOn,
    agreesOn,
    solvesOn,
    agreesApproxOn,
    solvesApproxOn,
) where

import Test.HUnit

import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.DataFrame (DataFrame)
import DataFrame.Internal.Expression (Expr (..), prettyPrint)
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Operations.Transformations (derive)
import DataFrame.Synthesis (Candidate (..), Outcome (..))

-- | Extract the best program from a Solved outcome, or fail the test.
expectSolved :: String -> Outcome p -> IO p
expectSolved name o = candProgram <$> expectCandidate name o

-- | Extract the best Candidate from a Solved outcome, or fail the test.
expectCandidate :: String -> Outcome p -> IO (Candidate p)
expectCandidate name o = case o of
    Solved c _ -> pure c
    Ambiguous _ _ -> assertFailure (name ++ ": ambiguous, expected Solved")
    NoProgram -> assertFailure (name ++ ": no program, expected Solved")
    BudgetExceeded -> assertFailure (name ++ ": budget exceeded, expected Solved")
    TimedOut -> assertFailure (name ++ ": timed out, expected Solved")

-- | Evaluate a candidate expression over every row of a DataFrame.
evalOn :: forall a. (Columnable a) => DataFrame -> Expr a -> [a]
evalOn df e = columnAsList (Col "__synth_out" :: Expr a) (derive "__synth_out" e df)

-- | Assert exact equality on held-out rows.
agreesOn ::
    (Columnable a, Show a, Eq a) => DataFrame -> [a] -> Expr a -> Assertion
agreesOn df want e = assertEqual (prettyPrint e) want (evalOn df e)

-- | Synthesize and verify exact equality on held-out rows.
solvesOn ::
    (Columnable a, Show a, Eq a) =>
    String -> Outcome (Expr a) -> DataFrame -> [a] -> Assertion
solvesOn name o df want = expectSolved name o >>= agreesOn df want

-- | Assert approximate floating-point agreement on held-out rows.
agreesApproxOn :: Double -> DataFrame -> [Double] -> Expr Double -> Assertion
agreesApproxOn tol df want e = do
    let got = evalOn df e
        ok =
            length got == length want
                && and
                    [ not (isNaN g) && abs (g - w) <= tol * max 1.0 (abs w)
                    | (g, w) <- zip got want
                    ]
    assertBool
        (prettyPrint e ++ " got " ++ show got ++ " expected " ++ show want)
        ok

-- | Synthesize, then check approximate agreement on held-out rows.
solvesApproxOn ::
    String -> Double -> Outcome (Expr Double) -> DataFrame -> [Double] -> Assertion
solvesApproxOn name tol o df want = expectSolved name o >>= agreesApproxOn tol df want
