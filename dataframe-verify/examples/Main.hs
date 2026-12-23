{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

-- | Real-world verified TypedDataFrame pipelines.
module Main (main) where

import Data.Function ((&))
import qualified Data.Text.IO as TIO

import DataFrame.IO.CSV (readCsv)
import DataFrame.Typed.Expr ((.&&.), (.<=.), (.>.), (.>=.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Expr.Extra as TE
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify
import VerifiedUDFs (
    clampBetween,
    isRenalCohortEligible,
    renalDoseFactor,
    underwritingScore,
 )

-- * Example 1: Clinical Trial Eligibility & Renal-Adjusted Dosing

[schema|
ClinicalTrial where
  patient_id  : Text   where length patient_id >= 4 && length patient_id <= 20
  age         : Int    where 18 <= age && age <= 90
  weight_kg   : Double where 30.0 <= weight_kg && weight_kg <= 250.0
  creatinine  : Double where creatinine > 0.0
  dose_mg     : Double where dose_mg > 0.0
  max_dose_mg : Double where max_dose_mg > 0.0 && max_dose_mg <= 1000.0

  where
    dose_mg <= max_dose_mg
|]

[schema|
DosedCohort where
  patient_id    : Text   where length patient_id >= 4 && length patient_id <= 20
  age           : Int    where 21 <= age && age <= 90
  weight_kg     : Double where 30.0 <= weight_kg && weight_kg <= 250.0
  creatinine    : Double where creatinine >= 0.5
  dose_mg       : Double where dose_mg > 0.0
  max_dose_mg   : Double where max_dose_mg > 0.0 && max_dose_mg <= 1000.0
  years_adult   : Int    where years_adult >= 3

  where
    dose_mg <= max_dose_mg
|]

adjustClinicalDosing ::
    TypedDataFrame ClinicalTrial -> TypedDataFrame DosedCohort
adjustClinicalDosing df =
    let rawDose = T.col @"weight_kg" * T.lit 1.5 / T.col @"creatinine"
        cappedDose =
            T.ifThenElse
                (rawDose .>. T.col @"max_dose_mg")
                (T.col @"max_dose_mg")
                rawDose
     in df
            -- Filter strengthens age >= 21 and creatinine >= 0.5
            & T.filter (T.col @"age" .>=. 21 .&&. T.col @"creatinine" .>=. 0.5)
            -- Safe div by creatinine; cap ensures dose_mg <= max_dose_mg
            & T.replaceColumn @"dose_mg" cappedDose
            -- Propagates age >= 21 ==> years_adult >= 3 automatically
            & T.derive @"years_adult" (T.col @"age" - 18)

-- * Example 2: B2B SaaS / E-Commerce Tiered Pricing & Margin Guardrails

[schema|
Catalog where
  sku           : Text   where length sku >= 3 && length sku <= 16
  customer_age  : Int    where customer_age >= 18
  unit_cost     : Double where unit_cost > 0.0
  list_price    : Double where list_price > 0.0
  discount_pct  : Double where 0.0 <= discount_pct && discount_pct <= 0.15
  is_enterprise : Bool

  where
    list_price >= unit_cost * 1.2
|]

[schema|
PricedCatalog where
  sku           : Text   where length sku >= 3 && length sku <= 16
  customer_age  : Int    where customer_age >= 18
  unit_cost     : Double where unit_cost > 0.0
  list_price    : Double where list_price > 0.0
  discount_pct  : Double where 0.0 <= discount_pct && discount_pct <= 0.15
  is_enterprise : Bool
  net_price     : Double where net_price > 0.0
  margin_pct    : Double where margin_pct >= 0.0

  where
    net_price >= unit_cost
|]

applyTieredPricing :: TypedDataFrame Catalog -> TypedDataFrame PricedCatalog
applyTieredPricing df =
    let
        -- Enterprise <= 15%, senior (65+) +5% capped at 15%, standard <= 10%.
        effectiveDiscount =
            T.ifThenElse
                (T.col @"is_enterprise")
                (T.col @"discount_pct")
                ( T.ifThenElse
                    (T.col @"customer_age" .>=. 65)
                    (TE.min (T.col @"discount_pct" + 0.05) 0.15)
                    (TE.min (T.col @"discount_pct") 0.10)
                )
        netPrice = T.col @"list_price" * (1.0 - effectiveDiscount)
     in
        df
            & T.derive @"net_price" netPrice
            -- Safe div (> 0.0); 1.2 * 0.85 = 1.02 >= 1.0 proves margin >= 0.
            & T.derive @"margin_pct"
                ((T.col @"net_price" - T.col @"unit_cost") / T.col @"unit_cost")

-- * Example 3: Mortgage Underwriting & QM Regulatory Compliance

[schema|
LoanApplications where
  applicant_id   : Text   where length applicant_id >= 5 && length applicant_id <= 16
  age            : Int    where 18 <= age && age <= 85
  years_employed : Int    where years_employed >= 0
  annual_income  : Double where annual_income > 0.0
  monthly_debt   : Double where monthly_debt >= 0.0
  loan_amount    : Double where loan_amount > 0.0

  where
    years_employed <= age - 14
|]

[schema|
PrimeApproved where
  applicant_id   : Text   where length applicant_id >= 5 && length applicant_id <= 16
  age            : Int    where 21 <= age && age <= 85
  years_employed : Int    where years_employed >= 2
  annual_income  : Double where annual_income >= 36000.0
  monthly_debt   : Double where monthly_debt >= 0.0
  loan_amount    : Double where loan_amount > 0.0
  monthly_income : Double where monthly_income >= 3000.0
  dti_ratio      : Double where 0.0 <= dti_ratio && dti_ratio <= 0.43
  lti_ratio      : Double where lti_ratio > 0.0

  where
    years_employed <= age - 14
|]

underwritePrime ::
    TypedDataFrame LoanApplications -> TypedDataFrame PrimeApproved
underwritePrime df =
    df
        & T.filter
            ( T.col @"age"
                .>=. 21
                .&&. T.col @"years_employed"
                .>=. 2
                .&&. T.col @"annual_income"
                .>=. 36000.0
                .&&. (T.col @"monthly_debt" * 12.0)
                .<=. (T.col @"annual_income" * 0.43)
            )
        & T.derive @"monthly_income" (T.col @"annual_income" / 12.0)
        & T.derive @"dti_ratio" ((T.col @"monthly_debt" * 12.0) / T.col @"annual_income")
        & T.derive @"lti_ratio" (T.col @"loan_amount" / T.col @"annual_income")

-- * Example 4: Hybrid Liquid Haskell UDFs + Z3 Fast Path (Clinical Renal ADT)

[schema|
RenalAdjustedCohort where
  patient_id   : Text   where length patient_id >= 4 && length patient_id <= 20
  age          : Int    where 21 <= age && age <= 90
  weight_kg    : Double where 30.0 <= weight_kg && weight_kg <= 250.0
  creatinine   : Double where creatinine >= 0.5
  dose_mg      : Double where dose_mg > 0.0
  max_dose_mg  : Double where max_dose_mg > 0.0 && max_dose_mg <= 1000.0
  renal_factor : Double where 0.25 <= renal_factor && renal_factor <= 1.0
  years_adult  : Int    where years_adult >= 3

  where
    dose_mg <= max_dose_mg
|]

-- | Uses LiquidHaskell-verified UDFs inside a Z3-verified DataFrame pipeline.
adjustClinicalWithLhUdfs ::
    TypedDataFrame ClinicalTrial -> TypedDataFrame RenalAdjustedCohort
adjustClinicalWithLhUdfs df =
    let factor = T.lift2 renalDoseFactor (T.col @"age") (T.col @"creatinine")
     in df
            -- Filter calls LH-verified Bool UDF: b <=> (age >= 21 && cr >= 0.5)
            & T.filter (T.lift2 isRenalCohortEligible (T.col @"age") (T.col @"creatinine"))
            -- Z3 discharges preconditions and imports 0.25 <= factor <= 1.0
            & T.derive @"renal_factor" factor
            -- Z3 fast path proves 0 < dose_mg * renal_factor <= max_dose_mg
            & T.replaceColumn @"dose_mg" (T.col @"dose_mg" * T.col @"renal_factor")
            & T.derive @"years_adult" (T.col @"age" - 18)

-- * Example 5: Hybrid Dependent Clamping & Recursive Credit Scoring UDFs

-- | Partially applies 3-arg LH UDF @clampBetween 0.0 0.12@ via 'T.lift'.
applyClampedPromoPricing ::
    TypedDataFrame Catalog -> TypedDataFrame PricedCatalog
applyClampedPromoPricing df =
    let safeDiscount = T.lift (clampBetween 0.0 0.12) (T.col @"discount_pct")
        netPrice = T.col @"list_price" * (1.0 - safeDiscount)
     in df
            & T.derive @"net_price" netPrice
            & T.derive @"margin_pct"
                ((T.col @"net_price" - T.col @"unit_cost") / T.col @"unit_cost")

[schema|
ScoredPrimeLoans where
  applicant_id   : Text   where length applicant_id >= 5 && length applicant_id <= 16
  age            : Int    where 21 <= age && age <= 85
  years_employed : Int    where years_employed >= 2
  annual_income  : Double where annual_income >= 36000.0
  monthly_debt   : Double where monthly_debt >= 0.0
  loan_amount    : Double where loan_amount > 0.0
  monthly_income : Double where monthly_income >= 3000.0
  dti_ratio      : Double where 0.0 <= dti_ratio && dti_ratio <= 0.43
  credit_score   : Int    where 600 <= credit_score && credit_score <= 850

  where
    years_employed <= age - 14
|]

-- | Z3 discharges @underwritingScore@ preconditions from schema invariants.
scorePrimeLoansWithLhUdf ::
    TypedDataFrame LoanApplications -> TypedDataFrame ScoredPrimeLoans
scorePrimeLoansWithLhUdf df =
    df
        & T.filter
            ( T.col @"age"
                .>=. 21
                .&&. T.col @"years_employed"
                .>=. 2
                .&&. T.col @"annual_income"
                .>=. 36000.0
                .&&. (T.col @"monthly_debt" * 12.0)
                .<=. (T.col @"annual_income" * 0.43)
            )
        & T.derive @"monthly_income" (T.col @"annual_income" / 12.0)
        & T.derive @"dti_ratio" ((T.col @"monthly_debt" * 12.0) / T.col @"annual_income")
        & T.derive @"credit_score"
            (T.lift2 underwritingScore (T.col @"dti_ratio") (T.col @"years_employed"))

-- * Runner

main :: IO ()
main = do
    putStrLn "=== 1. Clinical Trial Dosing (good CSV) ==="
    rawClin <- readCsv "dataframe-verify/data/clinical.csv"
    case freeze @ClinicalTrial rawClin of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (adjustClinicalDosing df)

    putStrLn "\n=== 1b. Clinical Trial Dosing (bad CSV caught at boundary) ==="
    rawClinBad <- readCsv "dataframe-verify/data/clinical_bad.csv"
    case freeze @ClinicalTrial rawClinBad of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (adjustClinicalDosing df)

    putStrLn "=== 2. B2B SaaS Tiered Pricing & Margin Guardrails ==="
    rawCat <- readCsv "dataframe-verify/data/pricing.csv"
    case freeze @Catalog rawCat of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (applyTieredPricing df)

    putStrLn "\n=== 3. Mortgage Underwriting (QM 43% DTI Compliance) ==="
    rawLoan <- readCsv "dataframe-verify/data/underwriting.csv"
    case freeze @LoanApplications rawLoan of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (underwritePrime df)

    putStrLn
        "\n=== 4. Hybrid Liquid Haskell ADT UDFs + Z3 (Clinical Renal Dosing) ==="
    case freeze @ClinicalTrial rawClin of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (adjustClinicalWithLhUdfs df)

    putStrLn "\n=== 5. Hybrid Dependent Clamping & Recursive LH Credit Scoring ==="
    case freeze @Catalog rawCat of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (applyClampedPromoPricing df)
    case freeze @LoanApplications rawLoan of
        Left err -> TIO.putStrLn (renderVerifyError err)
        Right df -> print (scorePrimeLoansWithLhUdf df)
