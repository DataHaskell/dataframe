{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

-- | Deliberate domain bugs that DataFrame.Verify must reject at compile time.
module BrokenPipelines where

import Data.Function ((&))

import DataFrame.Typed.Expr ((.&&.), (.>=.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Expr.Extra as TE
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify

-- * Bug 1: Uncapped clinical dose can exceed max_dose_mg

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

-- Forgot the ifThenElse cap against max_dose_mg!
uncappedDosing :: TypedDataFrame ClinicalTrial -> TypedDataFrame ClinicalTrial
uncappedDosing df =
    df
        & T.replaceColumn @"dose_mg"
            (T.col @"weight_kg" * T.lit 1.5 / T.col @"creatinine")

-- * Bug 2: Promo discount cap bumped to 20% violates net_price >= unit_cost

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

-- Bumping senior promo cap from 0.15 to 0.20 allows selling below cost!
brokenMarginPromo :: TypedDataFrame Catalog -> TypedDataFrame PricedCatalog
brokenMarginPromo df =
    let effectiveDiscount =
            T.ifThenElse
                (T.col @"customer_age" .>=. 65)
                (TE.min (T.col @"discount_pct" + 0.10) 0.20)
                (T.col @"discount_pct")
        netPrice = T.col @"list_price" * (1.0 - effectiveDiscount)
     in df
            & T.derive @"net_price" netPrice
            & T.derive @"margin_pct"
                ((T.col @"net_price" - T.col @"unit_cost") / T.col @"unit_cost")

-- * Bug 3: Underwriting forgets the 43% DTI filter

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

-- Forgot to filter by monthly_debt * 12 <= annual_income * 0.43!
brokenUnderwrite ::
    TypedDataFrame LoanApplications -> TypedDataFrame PrimeApproved
brokenUnderwrite df =
    df
        & T.filter
            ( T.col @"age"
                .>=. 21
                .&&. T.col @"years_employed"
                .>=. 2
                .&&. T.col @"annual_income"
                .>=. 36000.0
            )
        & T.derive @"monthly_income" (T.col @"annual_income" / 12.0)
        & T.derive @"dti_ratio" ((T.col @"monthly_debt" * 12.0) / T.col @"annual_income")
        & T.derive @"lti_ratio" (T.col @"loan_amount" / T.col @"annual_income")

-- * Bug 4: Potential division by zero (creatinine >= 0 allows 0.0)

[schema|
UncheckedLab where
  weight_kg  : Double where weight_kg > 0.0
  creatinine : Double where creatinine >= 0.0
  clearance  : Double where clearance >= 0.0
|]

brokenDivByZero :: TypedDataFrame UncheckedLab -> TypedDataFrame UncheckedLab
brokenDivByZero df =
    df & T.replaceColumn @"clearance" (T.col @"weight_kg" / T.col @"creatinine")
