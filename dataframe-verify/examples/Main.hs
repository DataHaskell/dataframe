{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

module Main (main) where

import Data.Function ((&))
import qualified Data.Text as Txt
import qualified Data.Text.IO as TIO

import DataFrame ((=:))
import DataFrame.IO.CSV (readCsv)
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Typed.Aggregate as TA
import DataFrame.Typed.Expr ((.&&.), (.<=.), (.>.), (.>=.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Expr.Extra as TE
import qualified DataFrame.Typed.Join as TJ
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify

-- * Shared Domain Refinements

[domain|
  Positive   x = Double where x > 0.0
  NonNeg     x = Double where x >= 0.0
  MerchantId m = Text   where m =~ "^M-[0-9]{4}$"
  Region     r = Text   where r in ["US", "EU", "APAC"]
|]

-- * Example 1: Clinical Trial Eligibility & Renal-Adjusted Dosing

[schema|
ClinicalTrial where
  patient_id  : Text     where length patient_id between (4, 20)
  age         : Int      where age between (18, 90)
  weight_kg   : Double   where weight_kg between (30.0, 250.0)
  creatinine  : Positive
  dose_mg     : Positive
  max_dose_mg : Positive where max_dose_mg <= 1000.0

  where
    dose_mg <= max_dose_mg
|]

[schema|
DosedCohort where
  include ClinicalTrial
  years_adult : Int where years_adult >= 3

  where
    age >= 21
    creatinine >= 0.5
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
  sku           : Text     where length sku between (3, 16)
  customer_age  : Int      where customer_age >= 18
  unit_cost     : Positive
  list_price    : Positive
  discount_pct  : Double   where discount_pct between (0.0, 0.15)
  is_enterprise : Bool

  where
    list_price >= unit_cost * 1.2
|]

[schema|
PricedCatalog where
  include Catalog
  net_price  : Positive
  margin_pct : NonNeg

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
  applicant_id   : Text     where length applicant_id between (5, 16)
  age            : Int      where age between (18, 85)
  years_employed : Int      where years_employed >= 0
  annual_income  : Positive
  monthly_debt   : NonNeg
  loan_amount    : Positive

  where
    years_employed <= age - 14
|]

[schema|
PrimeApproved where
  include LoanApplications
  monthly_income : Double where monthly_income >= 3000.0
  dti_ratio      : Double where dti_ratio between (0.0, 0.43)
  lti_ratio      : Positive

  where
    age >= 21
    years_employed >= 2
    annual_income >= 36000.0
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

-- * Example 4: E-Commerce Order & Regional Revenue Reconciliation

[schema|
MerchantDim where
  merchant_id : MerchantId
  region      : Region
  fee_rate    : Double where fee_rate between (0.01, 0.15)

  table
    countAll >= 1
    unique [merchant_id]
|]

[schema|
OrderFact where
  order_id    : Int        where order_id >= 1
  merchant_id : MerchantId
  sku         : Text       where sku like "SKU-%"
  gross_amt   : Double     where gross_amt between (10.0, 5000.0)

  table
    countAll >= 1
    unique [order_id]
|]

[schema|
RegionalSummary where
  region      : Region
  order_count : Int      where order_count >= 1
  avg_gross   : Double   where avg_gross between (10.0, 5000.0)
  total_gross : Positive where total_gross >= 10.0

  table
    countAll >= 1
    unique [region]
|]

reconcileRegionalRevenue ::
    TypedDataFrame OrderFact ->
    TypedDataFrame MerchantDim ->
    TypedDataFrame RegionalSummary
reconcileRegionalRevenue orders merchants =
    let enriched =
            TJ.leftJoin @'["merchant_id"] orders merchants
                & sameRowCount orders
                & T.impute @"region" ("US" :: Txt.Text)
     in enriched
            & TA.groupBy @'["region"]
            & TA.aggregate
                ( TA.as @"total_gross" (T.sum (T.col @"gross_amt"))
                    . TA.as @"avg_gross" (T.mean (T.col @"gross_amt"))
                    . TA.as @"order_count" T.countAll
                )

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

    putStrLn "\n=== 4. E-Commerce Order & Regional Revenue Reconciliation ==="
    let rawMerchants =
            D.fromColumns
                [ "merchant_id" =: ["M-1001", "M-1002" :: Txt.Text]
                , "region" =: ["US", "EU" :: Txt.Text]
                , "fee_rate" =: [0.05, 0.08 :: Double]
                ]
        rawOrders =
            D.fromColumns
                [ "order_id" =: [101, 102, 103 :: Int]
                , "merchant_id" =: ["M-1001", "M-1002", "M-1001" :: Txt.Text]
                , "sku" =: ["SKU-A1", "SKU-B2", "SKU-C3" :: Txt.Text]
                , "gross_amt" =: [120.0, 250.0, 80.0 :: Double]
                ]
    case (freeze @OrderFact rawOrders, freeze @MerchantDim rawMerchants) of
        (Right oDf, Right mDf) -> print (reconcileRegionalRevenue oDf mDf)
        (Left err, _) -> TIO.putStrLn (renderVerifyError err)
        (_, Left err) -> TIO.putStrLn (renderVerifyError err)
