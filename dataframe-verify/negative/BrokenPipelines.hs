{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

-- | Deliberate domain bugs that DataFrame.Verify must reject at compile time.
module BrokenPipelines where

import Data.Function ((&))
import Data.Int (Int64, Int8)
import qualified Data.Text as Txt

import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Typed.Expr ((.&&.), (.==.), (.>.), (.>=.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Expr.Extra as TE
import DataFrame.Typed.Freeze (unsafeFreeze)
import qualified DataFrame.Typed.Join as TJ
import DataFrame.Typed.Lazy (TypedLazyDataFrame)
import qualified DataFrame.Typed.Lazy as TL
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify
import UnverifiedUDFs (fakeSafeDose)
import VerifiedUDFs (
    clampBetween,
    renalDoseFactor,
    uncheckedAssumedBoost,
 )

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

-- * Bug 5: Fixed-width Int8 overflow (x <= 125, x + 10 can reach 135 > 127)

[schema|
SmallCounter where
  count : Int8 where count >= 0 && count <= 125
|]

brokenInt8Overflow :: TypedDataFrame SmallCounter -> TypedDataFrame SmallCounter
brokenInt8Overflow df =
    df & T.replaceColumn @"count" (T.col @"count" + 10)

-- * Bug 6: Fail-closed rejection of unsafeFreeze producing a refined schema

brokenUnsafeBypass :: D.DataFrame -> TypedDataFrame UncheckedLab
brokenUnsafeBypass = unsafeFreeze

-- * Bug 7: Filtering AFTER dividing does not protect the earlier division!

--   (Soundness bug caught by our Agda formalization of pSeq.)

brokenFilterAfterDiv ::
    TypedDataFrame UncheckedLab -> TypedDataFrame UncheckedLab
brokenFilterAfterDiv df =
    df
        & T.replaceColumn @"clearance" (T.col @"weight_kg" / T.col @"creatinine")
        & T.filter (T.col @"creatinine" .>. 0.0)

-- * Bug 8: Modular call bypass (unsafeFreeze passed to verified fn)

validIdentity :: TypedDataFrame UncheckedLab -> TypedDataFrame UncheckedLab
validIdentity df = df

brokenModularBypass :: D.DataFrame -> TypedDataFrame UncheckedLab
brokenModularBypass raw = validIdentity (unsafeFreeze raw)

-- * Bug 9: Unverified local helper cannot return a refined schema

brokenLocalHelper :: D.DataFrame -> TypedDataFrame UncheckedLab
brokenLocalHelper raw =
    let sneak :: D.DataFrame -> TypedDataFrame UncheckedLab
        sneak = unsafeFreeze
     in sneak raw

-- * Bug 10: forget must NOT erase pending division-by-zero obligations

brokenForgetBypass :: TypedDataFrame UncheckedLab -> TypedDataFrame UncheckedLab
brokenForgetBypass df =
    df
        & T.replaceColumn @"clearance" (T.col @"weight_kg" / T.col @"creatinine")
        & forget

-- * Bug 11: Fixed-width Int8 pure-literal overflow (200 wraps to -56)

brokenLiteralOverflow ::
    TypedDataFrame SmallCounter -> TypedDataFrame SmallCounter
brokenLiteralOverflow df =
    df & T.replaceColumn @"count" 200

-- * Bug 12: Fail-closed rejection of untranslatable partial op (TE.div by 0)

[schema|
UnconstrainedAge where
  age : Int
|]

brokenOpaquePartial ::
    TypedDataFrame UnconstrainedAge -> TypedDataFrame UnconstrainedAge
brokenOpaquePartial df =
    df & T.replaceColumn @"age" (TE.div (T.col @"age") 0)

-- * Bug 13: Target schema predicate itself overflows on Int8 (count + 10 > 0)

[schema|
OverflowingTarget where
  count : Int8
  tag   : Int where tag >= 0
  where
    count + 10 > 0
|]

brokenTargetPredOverflow ::
    TypedDataFrame SmallCounter -> TypedDataFrame OverflowingTarget
brokenTargetPredOverflow df = df & T.derive @"tag" 0

-- * Bug 14: Negative impute after leftJoin violates refund_amt >= 0.0

[schema|
Orders where
  order_id  : Int    where order_id >= 1
  gross_amt : Double where gross_amt > 0.0
|]

[schema|
Refunds where
  order_id   : Int    where order_id >= 1
  refund_amt : Double where refund_amt >= 0.0
|]

[schema|
OrderRefunds where
  order_id   : Int    where order_id >= 1
  gross_amt  : Double where gross_amt > 0.0
  refund_amt : Double where refund_amt >= 0.0
|]

brokenNegativeImpute ::
    TypedDataFrame Orders -> TypedDataFrame Refunds -> TypedDataFrame OrderRefunds
brokenNegativeImpute orders refunds =
    TJ.leftJoin @'["order_id"] orders refunds
        & T.impute @"refund_amt" (-5.0 :: Double)

-- * Bug 15: Unverified lazy scanParquetStreaming fails closed

newtype ByteOffset = ByteOffset {unByteOffset :: Int64}
    deriving (Eq, Ord, Show, Num, Enum, Real, Integral)

newtype ByteLength = ByteLength {unByteLength :: Int64}
    deriving (Eq, Ord, Show, Num, Enum, Real, Integral)

[schema|
CrawlRow where
  domain   : Text
  lang     : Text
  warc_off : Int64 where warc_off >= 0
  warc_len : Int64 where warc_len > 0
|]

[schema|
WarcRange where
  warc_off : ByteOffset where warc_off >= 0
  warc_len : ByteLength where warc_len > 0
  end_byte : Int64      where end_byte >= 0
|]

[schema|
DomainShare where
  domain        : Text
  total_pages   : Int    where total_pages >= 1
  english_pages : Int    where english_pages >= 0
  english_share : Double where 0.0 <= english_share && english_share <= 1.0
|]

brokenUnverifiedLazyScan :: Txt.Text -> TypedLazyDataFrame CrawlRow
brokenUnverifiedLazyScan = TL.scanParquetStreaming @CrawlRow

-- * Bug 16: Semantic newtype ByteOffset + ByteLength Int64 overflow

brokenNewtypeWarcOverflow ::
    TypedLazyDataFrame CrawlRow -> TypedLazyDataFrame WarcRange
brokenNewtypeWarcOverflow ldf =
    ldf
        & TL.select @'["warc_off", "warc_len"]
        & TL.apply @"warc_off" ByteOffset
        & TL.apply @"warc_len" ByteLength
        & TL.derive @"end_byte"
            ( T.lift unByteOffset (T.col @"warc_off")
                + T.lift unByteLength (T.col @"warc_len")
                - 1
            )

-- * Bug 17: Double-counting in groupBy/aggregate violates english_share <= 1.0

brokenAggDoubleCount ::
    TypedLazyDataFrame CrawlRow -> TypedLazyDataFrame DomainShare
brokenAggDoubleCount ldf =
    ldf
        & TL.groupBy @'["domain"]
        & TL.aggregate
            ( TL.as @"english_pages"
                (T.sum (T.ifThenElse (T.col @"lang" .==. "eng") (T.lit (2 :: Int)) (T.lit 0)))
                . TL.as @"total_pages" T.countAll
            )
        & TL.derive @"english_share"
            (T.toDouble (T.col @"english_pages") / T.toDouble (T.col @"total_pages"))

-- * Bug 18: Swapped denominator in groupBy/aggregate triggers div-by-zero

brokenAggDivByZero ::
    TypedLazyDataFrame CrawlRow -> TypedLazyDataFrame DomainShare
brokenAggDivByZero ldf =
    ldf
        & TL.groupBy @'["domain"]
        & TL.aggregate
            ( TL.as @"english_pages"
                (T.sum (T.ifThenElse (T.col @"lang" .==. "eng") (T.lit (1 :: Int)) (T.lit 0)))
                . TL.as @"total_pages" T.countAll
            )
        & TL.derive @"english_share"
            (T.toDouble (T.col @"total_pages") / T.toDouble (T.col @"english_pages"))

-- * Bug 19: Calling LiquidHaskell UDF without satisfying its preconditions

--   ClinicalTrial allows age=18 and cr=0.2, violating renalDoseFactor!

brokenLhPrecondition ::
    TypedDataFrame ClinicalTrial -> TypedDataFrame ClinicalTrial
brokenLhPrecondition df =
    df
        & T.replaceColumn @"dose_mg"
            ( T.col @"dose_mg"
                * T.lift2 renalDoseFactor (T.col @"age") (T.col @"creatinine")
            )

-- * Bug 20: LH UDF postcondition allows 25% discount, breaking margin

--   clampBetween 0.0 0.25 allows selling below unit_cost!

brokenLhWeakPostcondition ::
    TypedDataFrame Catalog -> TypedDataFrame PricedCatalog
brokenLhWeakPostcondition df =
    let riskyDiscount =
            T.lift (clampBetween 0.0 0.25) (T.col @"discount_pct" + 0.15)
        netPrice = T.col @"list_price" * (1.0 - riskyDiscount)
     in df
            & T.derive @"net_price" netPrice
            & T.derive @"margin_pct"
                ((T.col @"net_price" - T.col @"unit_cost") / T.col @"unit_cost")

-- * Bug 21: UDF module has LH comment but was not verified by LiquidHaskell

--   (UnverifiedUDFs.hi lacks LiquidLibBytes, so DataFrame.Verify fails closed!)

brokenUnverifiedLhModule ::
    TypedDataFrame ClinicalTrial -> TypedDataFrame ClinicalTrial
brokenUnverifiedLhModule df =
    df & T.replaceColumn @"dose_mg" (T.lift fakeSafeDose (T.col @"dose_mg"))

-- * Bug 22: UDF uses unchecked LH assume specification (fail-closed)

brokenAssumedLhUdf ::
    TypedDataFrame ClinicalTrial -> TypedDataFrame ClinicalTrial
brokenAssumedLhUdf df =
    df
        & T.replaceColumn @"dose_mg"
            (T.lift uncheckedAssumedBoost (T.col @"dose_mg"))
