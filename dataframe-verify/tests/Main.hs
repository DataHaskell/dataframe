{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- | Stage 1 tests: manual 'HasRefinements' schemas and runtime boundary
module Main (main) where

import Control.Exception (try)
import Data.Either (isRight)
import qualified Data.Text as T
import qualified Data.Vector as V
import System.Exit (exitFailure)

import DataFrame.Internal.Column (fromVector)
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Operations.Core as DO
import DataFrame.Typed.Expr ((.&&.), (.<=.), (.>.), (.>=.))
import qualified DataFrame.Typed.Expr as TE
import DataFrame.Typed.Freeze (thaw, unsafeFreeze)
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify

-- Hand-written schema & HasRefinements instance (no [schema| ... |] QQ yet!)

type PatientSchema =
    '[ '("age", Int)
     , '("weight_kg", Double)
     , '("dose_mg", Double)
     , '("max_dose_mg", Double)
     ]

instance HasRefinements PatientSchema where
    refinementRules =
        [ ("age", TE.col @"age" .>=. TE.lit 18 .&&. TE.col @"age" .<=. TE.lit 90)
        , ("weight_kg", TE.col @"weight_kg" .>. TE.lit 0.0)
        , ("dose_mg", TE.col @"dose_mg" .>. TE.lit 0.0)
        , ("where", TE.col @"dose_mg" .<=. TE.col @"max_dose_mg")
        ]

type FloatSchema = '[ '("temp", Float)]

instance HasRefinements FloatSchema where
    refinementRules = []

mkPatientDF :: [Int] -> [Double] -> [Double] -> [Double] -> D.DataFrame
mkPatientDF ages weights doses maxDoses =
    D.fromColumns
        [ ("age", fromVector (V.fromList ages))
        , ("weight_kg", fromVector (V.fromList weights))
        , ("dose_mg", fromVector (V.fromList doses))
        , ("max_dose_mg", fromVector (V.fromList maxDoses))
        ]

assert :: String -> Bool -> IO ()
assert label True = putStrLn ("  PASS: " ++ label)
assert label False = do
    putStrLn ("  FAIL: " ++ label)
    exitFailure

main :: IO ()
main = do
    putStrLn "=== Stage 1: DataFrame.Verify.Schema tests ==="

    -- 1. Valid dataframe passes freeze
    let validRaw =
            mkPatientDF
                [25, 40, 65]
                [70.0, 82.5, 68.0]
                [100.0, 150.0, 80.0]
                [200.0, 200.0, 100.0]
    assert
        "freeze accepts valid dataframe"
        (isRight (freeze @PatientSchema validRaw))

    -- 2. Missing column -> SchemaMismatch
    let missingColRaw =
            D.fromColumns
                [ ("age", fromVector (V.fromList ([25] :: [Int])))
                , ("weight_kg", fromVector (V.fromList ([70.0] :: [Double])))
                ]
    case freeze @PatientSchema missingColRaw of
        Left (SchemaMismatch _) -> assert "freeze rejects missing columns with SchemaMismatch" True
        other -> assert ("expected SchemaMismatch, got " ++ show other) False

    -- 3. Wrong column type -> SchemaMismatch
    let wrongTypeRaw =
            D.fromColumns
                [ ("age", fromVector (V.fromList (["25"] :: [T.Text])))
                , ("weight_kg", fromVector (V.fromList ([70.0] :: [Double])))
                , ("dose_mg", fromVector (V.fromList ([100.0] :: [Double])))
                , ("max_dose_mg", fromVector (V.fromList ([200.0] :: [Double])))
                ]
    case freeze @PatientSchema wrongTypeRaw of
        Left (SchemaMismatch _) -> assert "freeze rejects wrong column type with SchemaMismatch" True
        other -> assert ("expected SchemaMismatch, got " ++ show other) False

    -- 4. Per-column refinement violation + sample row indices (capped at 5)
    let badAgeRaw =
            mkPatientDF
                [10, 12, 25, 15, 95, 100, 17, 40]
                (replicate 8 70.0)
                (replicate 8 50.0)
                (replicate 8 100.0)
    case freeze @PatientSchema badAgeRaw of
        Left (RefinementViolations [v]) -> do
            assert "violation origin is 'age'" (violOrigin v == "age")
            assert "violation count is 6" (violCount v == 6)
            assert
                "violation sample rows capped at first 5 bad indices"
                (violRows v == [0, 1, 3, 4, 5])
        other -> assert ("expected 1 age violation, got " ++ show other) False

    -- 5. Cross-column violation (dose_mg <= max_dose_mg)
    let badDoseRaw = mkPatientDF [30, 45] [70.0, 80.0] [100.0, 250.0] [200.0, 200.0]
    case freeze @PatientSchema badDoseRaw of
        Left (RefinementViolations [v]) -> do
            assert "cross-column violation origin is 'where'" (violOrigin v == "where")
            assert "cross-column violation at row 1" (violCount v == 1 && violRows v == [1])
        other -> assert ("expected cross-column violation, got " ++ show other) False

    -- 6. Non-finite Double (NaN / Inf) rejected even with passing numeric rules
    let nanVal = 0.0 / 0.0 :: Double
        infVal = 1.0 / 0.0 :: Double
        nonFiniteRaw =
            mkPatientDF
                [30, 45, 50]
                [70.0, nanVal, infVal]
                [50.0, 50.0, 50.0]
                [100.0, 100.0, 100.0]
    case freeze @PatientSchema nonFiniteRaw of
        Left (RefinementViolations vs) ->
            assert
                "non-finite Double (NaN/Inf) triggers finiteness violation"
                ( any
                    ( \v ->
                        violOrigin v == "weight_kg"
                            && "finite" `T.isInfixOf` violRule v
                            && violRows v == [1, 2]
                    )
                    vs
                )
        other -> assert ("expected finiteness violation, got " ++ show other) False

    -- 7. Non-finite Float rejected even when refinementRules is empty
    let badFloatRaw =
            D.fromColumns
                [("temp", fromVector (V.fromList ([36.5, 1.0 / 0.0, 37.0] :: [Float])))]
    case freeze @FloatSchema badFloatRaw of
        Left (RefinementViolations [v]) ->
            assert
                "non-finite Float rejected with row index [1]"
                (violOrigin v == "temp" && violRows v == [1])
        other -> assert ("expected Float finiteness violation, got " ++ show other) False

    -- 8. validate re-checks an already-typed dataframe (e.g. from unsafeFreeze)
    let unsafeBad :: TypedDataFrame PatientSchema
        unsafeBad = unsafeFreeze badDoseRaw
    case validate unsafeBad of
        Left (RefinementViolations [_]) -> assert "validate catches violations on unsafeFreeze'd df" True
        other -> assert ("expected validate failure, got " ++ show other) False

    -- 9. freezeWith / validateWith accept ad-hoc rules
    let strictRule = [("strict_age", TE.col @"age" .>=. TE.lit 30)]
    case freezeWith @PatientSchema strictRule validRaw of
        Left (RefinementViolations [v]) ->
            assert
                "freezeWith enforces custom rule (row 0 has age 25)"
                (violOrigin v == "strict_age" && violRows v == [0])
        other -> assert ("expected custom rule violation, got " ++ show other) False

    -- 10. freezeOrThrow succeeds on valid data and throws VerifyError on
    dfOk <- freezeOrThrow @PatientSchema validRaw
    assert
        "freezeOrThrow returns dataframe on valid input"
        (fst (DO.dimensions (thaw dfOk)) == 3)
    resErr <- try @VerifyError (freezeOrThrow @PatientSchema badDoseRaw)
    case resErr of
        Left (RefinementViolations _) -> assert "freezeOrThrow throws VerifyError on invalid input" True
        other -> assert ("expected VerifyError exception, got " ++ show other) False

    -- 11. forget and assumeVerified are runtime identities
    assert
        "forget preserves row count"
        (fst (DO.dimensions (thaw (forget dfOk))) == 3)
    assert
        "assumeVerified preserves row count"
        (fst (DO.dimensions (thaw (assumeVerified dfOk))) == 3)

    -- 12. renderVerifyError formats both error variants
    let renderedMismatch = renderVerifyError (SchemaMismatch "missing col")
        renderedViol =
            renderVerifyError
                (RefinementViolations [Violation "age" "age >= 18" 2 [0, 3]])
    assert
        "renderVerifyError formats SchemaMismatch"
        ("Schema mismatch:" `T.isInfixOf` renderedMismatch)
    assert
        "renderVerifyError formats RefinementViolations"
        ("Refinement check failed (1 rule(s)):" `T.isInfixOf` renderedViol)

    putStrLn "All Stage 1 tests passed!"
