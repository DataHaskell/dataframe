{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

-- | Conformance, property, and fuzz test suite for @dataframe-verify@.
module Main (main) where

import Control.Exception (SomeException, evaluate, try)
import Control.Monad (void)
import Data.Either (isLeft, isRight)
import Data.Function ((&))
import Data.Int (Int64, Int8)
import qualified Data.Text as Txt
import Data.Time (Day, fromGregorian)
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import System.Exit (exitFailure)
import System.IO.Temp (withSystemTempDirectory)
import Test.QuickCheck hiding ((.&&.))

import DataFrame.IO.Parquet (writeParquet)
import DataFrame.Internal.Column (
    TypedColumn (..),
    fromUnboxedVector,
    fromUnboxedWithValidity,
    fromVector,
    toVector,
    validityFromNulls,
 )
import DataFrame.Internal.Data.PackedText.Regex (regexMatch)
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Internal.Interpreter (interpret)
import qualified DataFrame.Typed.Aggregate as TA
import DataFrame.Typed.Expr ((.&&.), (.<.), (.<=.), (.==.), (.>.), (.>=.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Expr.Extra as TE
import DataFrame.Typed.Freeze (unsafeFreeze)
import qualified DataFrame.Typed.Join as TJ
import DataFrame.Typed.Lazy (TypedLazyDataFrame)
import qualified DataFrame.Typed.Lazy as TL
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TExpr (..), TSortOrder (..), TypedDataFrame)
import DataFrame.Verify
import DataFrame.Verify.Regex (likeToRegex, likeToSmtRe, regexToSmtRe)
import DataFrame.Verify.SMT
import DataFrame.Verify.Schema (
    compilePredToTH,
    parseDomainBlock,
    parseSchemaBlock,
 )
import FpExact (SafeTemp, clampTemp)

-- Schemas & verified pipelines (checked by -fplugin=DataFrame.Verify!)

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
  patient_id  : Text   where length patient_id >= 4 && length patient_id <= 20
  age         : Int    where 21 <= age && age <= 90
  weight_kg   : Double where 30.0 <= weight_kg && weight_kg <= 250.0
  creatinine  : Double where creatinine >= 0.5
  dose_mg     : Double where dose_mg > 0.0
  max_dose_mg : Double where max_dose_mg > 0.0 && max_dose_mg <= 1000.0
  years_adult : Int    where years_adult >= 3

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
            & T.filter (T.col @"age" .>=. 21 .&&. T.col @"creatinine" .>=. 0.5)
            & T.replaceColumn @"dose_mg" cappedDose
            & T.derive @"years_adult" (T.col @"age" - 18)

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
    let effectiveDiscount =
            T.ifThenElse
                (T.col @"is_enterprise")
                (T.col @"discount_pct")
                ( T.ifThenElse
                    (T.col @"customer_age" .>=. 65)
                    (TE.min (T.col @"discount_pct" + 0.05) 0.15)
                    (TE.min (T.col @"discount_pct") 0.10)
                )
        netPrice = T.col @"list_price" * (1.0 - effectiveDiscount)
     in df
            & T.derive @"net_price" netPrice
            & T.derive @"margin_pct"
                ((T.col @"net_price" - T.col @"unit_cost") / T.col @"unit_cost")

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
    let !filtered =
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
     in filtered
            & T.topBy 0 100 [Desc (T.col @"annual_income")]
            & T.derive @"monthly_income" (T.col @"annual_income" / 12.0)
            & T.derive @"dti_ratio" ((T.col @"monthly_debt" * 12.0) / T.col @"annual_income")
            & T.derive @"lti_ratio" (T.col @"loan_amount" / T.col @"annual_income")

-- Exercises assumeVerified escape hatch under fail-closed plugin.
trustedBypass :: D.DataFrame -> TypedDataFrame SafeTemp
trustedBypass raw = assumeVerified (unsafeFreeze raw)

-- Exercises forget on an unrefined target (no pending obligations -> compiles).
forgetSafe :: TypedDataFrame SafeTemp -> TypedDataFrame '[ '("temp_c", Float)]
forgetSafe = forget

-- Multi-table payout pipeline: leftJoin + impute + cross-table invariants.

[schema|
Orders where
  order_id    : Int    where order_id >= 1
  merchant_id : Text   where length merchant_id >= 3
  gross_amt   : Double where gross_amt > 0.0
  fee_rate    : Double where 0.0 <= fee_rate && fee_rate <= 0.15
|]

[schema|
Refunds where
  order_id   : Int    where order_id >= 1
  refund_amt : Double where refund_amt >= 0.0
|]

[schema|
OrderPayouts where
  order_id    : Int    where order_id >= 1
  merchant_id : Text   where length merchant_id >= 3
  gross_amt   : Double where gross_amt > 0.0
  fee_rate    : Double where 0.0 <= fee_rate && fee_rate <= 0.15
  refund_amt  : Double where refund_amt >= 0.0
  net_payout  : Double where net_payout >= 0.0
|]

computeOrderPayouts ::
    TypedDataFrame Orders ->
    TypedDataFrame Refunds ->
    TypedDataFrame OrderPayouts
computeOrderPayouts orders refunds =
    let joined = TJ.leftJoin @'["order_id"] orders refunds
        withRefunds = T.impute @"refund_amt" (0.0 :: Double) joined
        afterFee = T.col @"gross_amt" * (1.0 - T.col @"fee_rate")
        cappedPayout =
            T.ifThenElse
                (afterFee .>. T.col @"refund_amt")
                (afterFee - T.col @"refund_amt")
                0.0
     in withRefunds & T.derive @"net_payout" cappedPayout

-- Exercises 2-arg modular call verification on computeOrderPayouts.
computeHighValuePayouts ::
    TypedDataFrame Orders ->
    TypedDataFrame Refunds ->
    TypedDataFrame OrderPayouts
computeHighValuePayouts orders refunds =
    computeOrderPayouts orders refunds
        & T.filter (T.col @"gross_amt" .>=. 10.0)

-- Lazy Parquet + semantic newtypes + groupBy/aggregate verification

newtype ByteOffset = ByteOffset {unByteOffset :: Int64}
    deriving (Eq, Ord, Show, Num, Enum, Real, Integral)

newtype ByteLength = ByteLength {unByteLength :: Int64}
    deriving (Eq, Ord, Show, Num, Enum, Real, Integral)

[schema|
CrawlSample where
  domain     : Maybe Text
  lang       : Maybe Text
  warc_off   : Int64 where warc_off >= 0
  warc_len   : Int64 where warc_len > 0
|]

[schema|
DomainShare where
  domain        : Text
  total_pages   : Int    where total_pages >= 1
  english_pages : Int    where english_pages >= 0
  total_bytes   : Int64  where total_bytes > 0
  english_share : Double where 0.0 <= english_share && english_share <= 1.0

  where
    english_pages <= total_pages
|]

[schema|
WarcRange where
  warc_off : ByteOffset where warc_off >= 0 && warc_off <= 1000000000000
  warc_len : ByteLength where warc_len > 0 && warc_len <= 100000000
  end_byte : Int64      where end_byte >= 0
|]

lazyDomainSharePipeline :: Txt.Text -> TypedLazyDataFrame DomainShare
lazyDomainSharePipeline path =
    scanParquetVerified @CrawlSample path
        & TL.filterJust @"domain"
        & TL.impute @"lang" ("und" :: Txt.Text)
        & TL.groupBy @'["domain"]
        & TL.aggregate
            ( TL.as @"total_bytes" (T.sum (T.col @"warc_len"))
                . TL.as @"english_pages"
                    (T.sum (T.ifThenElse (T.col @"lang" .==. "eng") (T.lit (1 :: Int)) (T.lit 0)))
                . TL.as @"total_pages" T.countAll
            )
        & TL.derive @"english_share"
            (T.toDouble (T.col @"english_pages") / T.toDouble (T.col @"total_pages"))

lazyWarcRanges :: TypedLazyDataFrame CrawlSample -> TypedLazyDataFrame WarcRange
lazyWarcRanges ldf =
    ldf
        & TL.select @'["warc_off", "warc_len"]
        & TL.filter
            ( T.col @"warc_off"
                .<=. T.lit (1000000000000 :: Int64)
                .&&. T.col @"warc_len"
                .<=. T.lit (100000000 :: Int64)
            )
        & TL.apply @"warc_off" ByteOffset
        & TL.apply @"warc_len" ByteLength
        & TL.derive @"end_byte"
            ( T.lift unByteOffset (T.col @"warc_off")
                + T.lift unByteLength (T.col @"warc_len")
                - 1
            )

-- 1. Conformance: Z3 SMT encoding == dataframe-core's interpret

type ArithSchema = '[ '("x", Int), '("y", Int)]

data GenExpr
    = GX
    | GY
    | GLit Int
    | GAdd GenExpr GenExpr
    | GSub GenExpr GenExpr
    | GMul GenExpr GenExpr
    | GAbs GenExpr
    | GMin GenExpr GenExpr
    | GMax GenExpr GenExpr
    | -- | if a >= b then t else e
      GIte GenExpr GenExpr GenExpr GenExpr
    deriving (Show)

genExprSized :: Int -> Gen GenExpr
genExprSized 0 = oneof [pure GX, pure GY, GLit <$> choose (-20, 20)]
genExprSized n =
    let sub = genExprSized (n `div` 2)
     in oneof
            [ pure GX
            , pure GY
            , GLit <$> choose (-20, 20)
            , GAdd <$> sub <*> sub
            , GSub <$> sub <*> sub
            , GMul <$> genExprSized 0 <*> sub
            , GAbs <$> sub
            , GMin <$> sub <*> sub
            , GMax <$> sub <*> sub
            , GIte <$> sub <*> sub <*> sub <*> sub
            ]

instance Arbitrary GenExpr where
    arbitrary = sized (genExprSized . min 3)

toTExpr :: GenExpr -> TExpr ArithSchema Int
toTExpr GX = T.col @"x"
toTExpr GY = T.col @"y"
toTExpr (GLit k) = T.lit k
toTExpr (GAdd a b) = toTExpr a + toTExpr b
toTExpr (GSub a b) = toTExpr a - toTExpr b
toTExpr (GMul a b) = toTExpr a * toTExpr b
toTExpr (GAbs a) = abs (toTExpr a)
toTExpr (GMin a b) = TE.min (toTExpr a) (toTExpr b)
toTExpr (GMax a b) = TE.max (toTExpr a) (toTExpr b)
toTExpr (GIte a b t e) = T.ifThenElse (toTExpr a .>=. toTExpr b) (toTExpr t) (toTExpr e)

toSmt :: GenExpr -> String
toSmt GX = "x"
toSmt GY = "y"
toSmt (GLit k) = renderIntLit (fromIntegral k)
toSmt (GAdd a b) = "(+ " ++ toSmt a ++ " " ++ toSmt b ++ ")"
toSmt (GSub a b) = "(- " ++ toSmt a ++ " " ++ toSmt b ++ ")"
toSmt (GMul a b) = "(* " ++ toSmt a ++ " " ++ toSmt b ++ ")"
toSmt (GAbs a) = "(abs " ++ toSmt a ++ ")"
toSmt (GMin a b) =
    "(ite (<= "
        ++ toSmt a
        ++ " "
        ++ toSmt b
        ++ ") "
        ++ toSmt a
        ++ " "
        ++ toSmt b
        ++ ")"
toSmt (GMax a b) =
    "(ite (>= "
        ++ toSmt a
        ++ " "
        ++ toSmt b
        ++ ") "
        ++ toSmt a
        ++ " "
        ++ toSmt b
        ++ ")"
toSmt (GIte a b t e) =
    "(ite (>= "
        ++ toSmt a
        ++ " "
        ++ toSmt b
        ++ ") "
        ++ toSmt t
        ++ " "
        ++ toSmt e
        ++ ")"

prop_conformance_int_expr :: Property
prop_conformance_int_expr =
    forAll (choose (-50, 50 :: Int)) $ \x ->
        forAll (choose (-50, 50 :: Int)) $ \y ->
            forAll arbitrary $ \ge -> ioProperty $ do
                let df =
                        D.fromColumns
                            [ ("x", fromUnboxedVector (VU.singleton x))
                            , ("y", fromUnboxedVector (VU.singleton y))
                            ]
                    TExpr raw = toTExpr ge
                case interpret @Int df raw of
                    Left _ -> pure False
                    Right (TColumn col) -> case toVector @Int @VU.Vector col of
                        Left _ -> pure False
                        Right v -> do
                            let runtimeVal = v VU.! 0
                                q =
                                    SmtQuery
                                        [SmtVar "x" (SInt Nothing), SmtVar "y" (SInt Nothing)]
                                        [ "(= x " ++ renderIntLit (fromIntegral x) ++ ")"
                                        , "(= y " ++ renderIntLit (fromIntegral y) ++ ")"
                                        ]
                                        ("(= " ++ toSmt ge ++ " " ++ renderIntLit (fromIntegral runtimeVal) ++ ")")
                            res <- checkObligation q
                            pure (res == Proven)

prop_conformance_text_len :: Property
prop_conformance_text_len =
    forAll (listOf (elements ['a' .. 'z'])) $ \str -> ioProperty $ do
        let txt = Txt.pack str
            df = D.fromColumns [("s", fromVector (pure txt))]
            TExpr raw = TE.length (T.col @"s" :: TExpr '[ '("s", Txt.Text)] Txt.Text)
        case interpret @Int df raw of
            Left _ -> pure False
            Right (TColumn col) -> case toVector @Int @VU.Vector col of
                Left _ -> pure False
                Right v -> do
                    let runtimeLen = v VU.! 0
                        q =
                            SmtQuery
                                [SmtVar "s" SString]
                                ["(= s \"" ++ escapeStr str ++ "\")"]
                                ("(= (str.len s) " ++ show runtimeLen ++ ")")
                    res <- checkObligation q
                    pure (res == Proven)

prop_conformance_int8_overflow :: Property
prop_conformance_int8_overflow =
    forAll (choose (0, 127 :: Int8)) $ \a ->
        forAll (choose (0, 127 :: Int8)) $ \b -> ioProperty $ do
            let exactSum = fromIntegral a + fromIntegral b :: Integer
                wrappedSum = fromIntegral (a + b) :: Integer
                didOverflow = exactSum /= wrappedSum
                q =
                    SmtQuery
                        [SmtVar "a" (SInt (Just (-128, 127))), SmtVar "b" (SInt (Just (-128, 127)))]
                        ["(= a " ++ show a ++ ")", "(= b " ++ show b ++ ")"]
                        "(and (<= (- 128) (+ a b)) (<= (+ a b) 127))"
            res <- checkObligation q
            pure $ if didOverflow then res /= Proven else res == Proven

testFpExactConformance :: IO Bool
testFpExactConformance = do
    -- Binary64: 1e308 * 2.0 overflows to +Inf (caught by SFloat64, not SReal).
    let qOverflow64 =
            SmtQuery
                [SmtVar "x" SFloat64]
                ["(= x " ++ renderFloatLit SFloat64 (toRational (1e308 :: Double)) ++ ")"]
                "(not (fp.isInfinite (fp.mul RNE x ((_ to_fp 11 53) RNE 2.0))))"
    r1 <- checkObligation qOverflow64
    -- Binary32: 3e38 * 2.0 overflows to +Inf (caught by SFloat32, not 64).
    let qOverflow32 =
            SmtQuery
                [SmtVar "x" SFloat32]
                ["(= x " ++ renderFloatLit SFloat32 (toRational (3e38 :: Float)) ++ ")"]
                "(not (fp.isInfinite (fp.mul RNE x ((_ to_fp 8 24) RNE 2.0))))"
    r2 <- checkObligation qOverflow32
    -- In IEEE-754 binary64, 0.1 + 0.2 /= 0.3 (matches Haskell Double!).
    let qRounding =
            SmtQuery
                []
                []
                "(fp.eq (fp.add RNE ((_ to_fp 11 53) RNE (/ 1.0 10.0)) ((_ to_fp 11 53) RNE (/ 2.0 10.0))) ((_ to_fp 11 53) RNE (/ 3.0 10.0)))"
    r3 <- checkObligation qRounding
    let haskellAgrees = (0.1 + 0.2 :: Double) /= 0.3
    pure (r1 /= Proven && r2 /= Proven && r3 /= Proven && haskellAgrees)

-- 2. Boundary soundness & completeness + 3. End-to-end pipeline fuzzing

genValidClinicalRow :: Gen (Txt.Text, Int, Double, Double, Double, Double)
genValidClinicalRow = do
    len <- choose (4, 20)
    pid <- Txt.pack <$> vectorOf len (elements (['A' .. 'Z'] ++ ['0' .. '9']))
    age <- choose (18, 90)
    wt <- choose (30.0, 250.0)
    cr <- choose (0.1, 5.0)
    maxD <- choose (10.0, 1000.0)
    dose <- choose (0.1, maxD)
    pure (pid, age, wt, cr, dose, maxD)

mkClinicalDF :: [(Txt.Text, Int, Double, Double, Double, Double)] -> D.DataFrame
mkClinicalDF rows =
    D.fromColumns
        [
            ( "patient_id"
            , fromVector (foldMap (\(a, _, _, _, _, _) -> pure a) rows)
            )
        , ("age", fromUnboxedVector (VU.fromList [b | (_, b, _, _, _, _) <- rows]))
        ,
            ( "weight_kg"
            , fromUnboxedVector (VU.fromList [c | (_, _, c, _, _, _) <- rows])
            )
        ,
            ( "creatinine"
            , fromUnboxedVector (VU.fromList [d | (_, _, _, d, _, _) <- rows])
            )
        ,
            ( "dose_mg"
            , fromUnboxedVector (VU.fromList [e | (_, _, _, _, e, _) <- rows])
            )
        ,
            ( "max_dose_mg"
            , fromUnboxedVector (VU.fromList [f | (_, _, _, _, _, f) <- rows])
            )
        ]

prop_clinical_end_to_end :: Property
prop_clinical_end_to_end =
    forAll (listOf1 genValidClinicalRow) $ \rows ->
        case freeze @ClinicalTrial (mkClinicalDF rows) of
            Left _ -> False
            Right df -> isRight (validate @DosedCohort (adjustClinicalDosing df))

prop_clinical_rejects_nan :: Property
prop_clinical_rejects_nan =
    forAll genValidClinicalRow $ \(pid, age, wt, _cr, dose, maxD) ->
        let nanRow = (pid, age, wt, 0.0 / 0.0, dose, maxD)
         in isLeft (freeze @ClinicalTrial (mkClinicalDF [nanRow]))

prop_clinical_rejects_bad_age :: Property
prop_clinical_rejects_bad_age =
    forAll genValidClinicalRow $ \(pid, _age, wt, cr, dose, maxD) ->
        forAll (oneof [choose (-10, 17), choose (91, 150)]) $ \badAge ->
            isLeft
                (freeze @ClinicalTrial (mkClinicalDF [(pid, badAge, wt, cr, dose, maxD)]))

genValidCatalogRow :: Gen (Txt.Text, Int, Double, Double, Double, Bool)
genValidCatalogRow = do
    len <- choose (3, 16)
    sku <- Txt.pack <$> vectorOf len (elements ['A' .. 'Z'])
    age <- choose (18, 95)
    cost <- choose (1.0, 5000.0)
    -- Buffer above 1.2x to avoid 1-ULP IEEE-754 rounding in Real mode.
    listP <- choose (cost * 1.2001, cost * 3.0)
    disc <- choose (0.0, 0.15)
    ent <- arbitrary
    pure (sku, age, cost, listP, disc, ent)

mkCatalogDF :: [(Txt.Text, Int, Double, Double, Double, Bool)] -> D.DataFrame
mkCatalogDF rows =
    D.fromColumns
        [ ("sku", fromVector (foldMap (\(a, _, _, _, _, _) -> pure a) rows))
        ,
            ( "customer_age"
            , fromUnboxedVector (VU.fromList [b | (_, b, _, _, _, _) <- rows])
            )
        ,
            ( "unit_cost"
            , fromUnboxedVector (VU.fromList [c | (_, _, c, _, _, _) <- rows])
            )
        ,
            ( "list_price"
            , fromUnboxedVector (VU.fromList [d | (_, _, _, d, _, _) <- rows])
            )
        ,
            ( "discount_pct"
            , fromUnboxedVector (VU.fromList [e | (_, _, _, _, e, _) <- rows])
            )
        ,
            ( "is_enterprise"
            , fromUnboxedVector (VU.fromList [f | (_, _, _, _, _, f) <- rows])
            )
        ]

prop_pricing_end_to_end :: Property
prop_pricing_end_to_end =
    forAll (listOf1 genValidCatalogRow) $ \rows ->
        case freeze @Catalog (mkCatalogDF rows) of
            Left _ -> False
            Right df -> isRight (validate @PricedCatalog (applyTieredPricing df))

genValidLoanRow :: Gen (Txt.Text, Int, Int, Double, Double, Double)
genValidLoanRow = do
    len <- choose (5, 16)
    aid <- Txt.pack <$> vectorOf len (elements (['A' .. 'Z'] ++ ['0' .. '9']))
    age <- choose (18, 85)
    emp <- choose (0, age - 14)
    inc <- choose (10000.0, 300000.0)
    debt <- choose (0.0, inc / 12.0)
    loan <- choose (1000.0, 500000.0)
    pure (aid, age, emp, inc, debt, loan)

mkLoanDF :: [(Txt.Text, Int, Int, Double, Double, Double)] -> D.DataFrame
mkLoanDF rows =
    D.fromColumns
        [
            ( "applicant_id"
            , fromVector (foldMap (\(a, _, _, _, _, _) -> pure a) rows)
            )
        , ("age", fromUnboxedVector (VU.fromList [b | (_, b, _, _, _, _) <- rows]))
        ,
            ( "years_employed"
            , fromUnboxedVector (VU.fromList [c | (_, _, c, _, _, _) <- rows])
            )
        ,
            ( "annual_income"
            , fromUnboxedVector (VU.fromList [d | (_, _, _, d, _, _) <- rows])
            )
        ,
            ( "monthly_debt"
            , fromUnboxedVector (VU.fromList [e | (_, _, _, _, e, _) <- rows])
            )
        ,
            ( "loan_amount"
            , fromUnboxedVector (VU.fromList [f | (_, _, _, _, _, f) <- rows])
            )
        ]

prop_underwriting_end_to_end :: Property
prop_underwriting_end_to_end =
    forAll (listOf1 genValidLoanRow) $ \rows ->
        case freeze @LoanApplications (mkLoanDF rows) of
            Left _ -> False
            Right df -> isRight (validate @PrimeApproved (underwritePrime df))

testFloatFinitenessAndFpExact :: IO Bool
testFloatFinitenessAndFpExact = do
    let badFloatDF =
            D.fromColumns
                [("temp_c", fromUnboxedVector (VU.singleton (0.0 / 0.0 :: Float)))]
        infFloatDF =
            D.fromColumns
                [("temp_c", fromUnboxedVector (VU.singleton (1.0 / 0.0 :: Float)))]
        goodFloatDF =
            D.fromColumns
                [("temp_c", fromUnboxedVector (VU.singleton (120.0 :: Float)))]
    case freeze @SafeTemp goodFloatDF of
        Left _ -> pure False
        Right okDf -> do
            let clamped = clampTemp okDf
                _ = trustedBypass goodFloatDF
                _ = forgetSafe clamped
            pure
                ( isLeft (freeze @SafeTemp badFloatDF)
                    && isLeft (freeze @SafeTemp infFloatDF)
                    && isRight (validate @SafeTemp clamped)
                )

testMultiTableJoinImpute :: IO Bool
testMultiTableJoinImpute = do
    let ordersDF =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList [1, 2 :: Int]))
                , ("merchant_id", fromVector (foldMap pure ["M-01", "M-02" :: Txt.Text]))
                , ("gross_amt", fromUnboxedVector (VU.fromList [100.0, 50.0 :: Double]))
                , ("fee_rate", fromUnboxedVector (VU.fromList [0.10, 0.05 :: Double]))
                ]
        refundsDF =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList [1 :: Int]))
                , ("refund_amt", fromUnboxedVector (VU.fromList [25.0 :: Double]))
                ]
    case (freeze @Orders ordersDF, freeze @Refunds refundsDF) of
        (Right o, Right r) ->
            pure
                ( isRight (validate @OrderPayouts (computeOrderPayouts o r))
                    && isRight (validate @OrderPayouts (computeHighValuePayouts o r))
                )
        _ -> pure False

testBitmapMaskedNullNaN :: IO Bool
testBitmapMaskedNullNaN = do
    -- Row 0 is Nothing with a NaN payload; row 1 is Just 42.0.
    let vm = validityFromNulls 2 (VU.singleton 0)
        df =
            D.fromColumns
                [("x", fromUnboxedWithValidity vm (VU.fromList [0.0 / 0.0, 42.0 :: Double]))]
    pure
        ( isRight
            (validateWith ([] :: [Rule '[ '("x", Maybe Double)]]) (unsafeFreeze df))
        )

-- 4. Counterexample replay: Z3 counterexample triggers real runtime violation

testCounterexampleReplay :: IO Bool
testCounterexampleReplay = do
    -- Ask Z3 for a counterexample to uncapped dosing <= max_dose_mg.
    let q =
            SmtQuery
                [ SmtVar "weight_kg" SReal
                , SmtVar "creatinine" SReal
                , SmtVar "max_dose_mg" SReal
                ]
                [ "(and (<= 30.0 weight_kg) (<= weight_kg 250.0))"
                , "(> creatinine 0.0)"
                , "(and (> max_dose_mg 0.0) (<= max_dose_mg 1000.0))"
                ]
                "(<= (/ (* weight_kg 1.5) creatinine) max_dose_mg)"
    res <- checkObligation q
    case res of
        Counterexample model ->
            case ( lookup "weight_kg" model >>= readMaybeD
                 , lookup "creatinine" model >>= readMaybeD
                 , lookup "max_dose_mg" model >>= readMaybeD
                 ) of
                (Just wt, Just cr, Just maxD) -> do
                    let inputDF = mkClinicalDF [("PT-CE", 30, wt, cr, min 1.0 maxD, maxD)]
                    case freeze @ClinicalTrial inputDF of
                        Left _ -> pure False
                        Right validDF ->
                            -- Replay uncapped transform on Z3 counterexample.
                            let brokenOut =
                                    validDF
                                        & T.replaceColumn @"dose_mg"
                                            (T.col @"weight_kg" * T.lit 1.5 / T.col @"creatinine")
                             in pure (isLeft (validate @ClinicalTrial brokenOut))
                _ -> pure False
        _ -> pure False
  where
    readMaybeD s = case reads s of
        [(d, "")] -> Just d
        _ -> Nothing

-- 5. Parser & model-parser fuzz tests (totality / no crashes)

prop_fuzz_schema_parser :: String -> Property
prop_fuzz_schema_parser s = ioProperty $ do
    r <-
        try (evaluate (length (show (parseSchemaBlock s)))) ::
            IO (Either SomeException Int)
    pure (isRight r)

prop_fuzz_pred_parser :: String -> Property
prop_fuzz_pred_parser s = ioProperty $ do
    r <-
        try (evaluate (length (show (compilePredToTH s)))) ::
            IO (Either SomeException Int)
    pure (isRight r)

prop_fuzz_model_parser :: String -> Property
prop_fuzz_model_parser s = ioProperty $ do
    r <-
        try (evaluate (length (show (parseModel s)) + length (formatModelVal s))) ::
            IO (Either SomeException Int)
    pure (isRight r)

testLazyParquetNewtypeAgg :: IO Bool
testLazyParquetNewtypeAgg = withSystemTempDirectory "df-verify-lazy" $ \dir -> do
    let goodPath = dir ++ "/good.parquet"
        badPath = dir ++ "/bad.parquet"
        goodDF =
            D.fromColumns
                [
                    ( "domain"
                    , fromVector @(Maybe Txt.Text)
                        (V.fromList [Just "bbc.co.uk", Just "bbc.co.uk", Nothing, Just "lemonde.fr"])
                    )
                ,
                    ( "lang"
                    , fromVector @(Maybe Txt.Text)
                        (V.fromList [Just "eng", Nothing, Just "eng", Just "fra"])
                    )
                , ("warc_off", fromUnboxedVector (VU.fromList [0, 1024, 2048, 4096 :: Int64]))
                ,
                    ( "warc_len"
                    , fromUnboxedVector (VU.fromList [512, 1024, 256, 2048 :: Int64])
                    )
                ]
        badDF =
            D.fromColumns
                [ ("domain", fromVector @(Maybe Txt.Text) (V.singleton (Just "bad.example")))
                , ("lang", fromVector @(Maybe Txt.Text) (V.singleton (Just "eng")))
                , ("warc_off", fromUnboxedVector (VU.singleton (-5 :: Int64)))
                , ("warc_len", fromUnboxedVector (VU.singleton (100 :: Int64)))
                ]
    writeParquet goodPath goodDF
    writeParquet badPath badDF
    outStats <- TL.run (lazyDomainSharePipeline (Txt.pack goodPath))
    outRanges <-
        TL.run (lazyWarcRanges (scanParquetVerified @CrawlSample (Txt.pack goodPath)))
    badRes <-
        try (TL.run (lazyDomainSharePipeline (Txt.pack badPath))) ::
            IO (Either VerifyError (TypedDataFrame DomainShare))
    let v1 = validate @DomainShare outStats
        v2 = validate @WarcRange outRanges
        ok = isRight v1 && isRight v2 && isLeft badRes
    if ok
        then pure True
        else do
            putStrLn
                ( "\n    v1="
                    ++ show (void v1)
                    ++ "\n    v2="
                    ++ show (void v2)
                    ++ "\n    badRes="
                    ++ show (void badRes)
                )
            pure False

-- 6. Compile-time verified pipelines: regex/LIKE, uniqueness, joins, groupBy

[schema|
UniqueOrders where
  order_id : Int    where order_id >= 1
  sku      : Text   where sku =~ "^SKU-[0-9]{4}$"
  region   : Text   where region in ["US", "EU"]
  amount   : Double where amount between (10.0, 500.0)

  table
    countAll >= 1
    unique [order_id]
|]

[schema|
UniqueMerchants where
  order_id : Int    where order_id >= 1
  fee      : Double where fee between (0.0, 5.0)

  table
    unique [order_id]
|]

[schema|
CheckedOrders where
  order_id : Int    where order_id >= 1
  sku      : Text   where length sku == 8 && sku like "SKU-%"
  region   : Text   where region in ["US", "EU"]
  amount   : Double where amount between (10.0, 500.0)
  fee      : Double where fee between (0.0, 5.0)

  table
    countAll >= 1
    unique [order_id]
    mean amount between (10.0, 500.0)
    mostly 0.99 (amount >= 10.0)
|]

verifiedJoinAndTableInvariants ::
    TypedDataFrame UniqueOrders ->
    TypedDataFrame UniqueMerchants ->
    TypedDataFrame CheckedOrders
verifiedJoinAndTableInvariants orders merchants =
    TJ.leftJoin @'["order_id"] orders merchants
        & sameRowCount orders
        & T.impute @"fee" (0.0 :: Double)
        & verify [unique @'["order_id"], check (T.countAll .>=. 1)]

-- 2-row self-composition: mixed-radix compound key -> single unique key!
[schema|
CompoundKeyRow where
  hi_id : Int where hi_id >= 0 && hi_id <= 100000
  lo_id : Int where lo_id >= 0 && lo_id < 1000

  table
    unique [hi_id, lo_id]
|]

[schema|
EncodedKeyRow where
  combined_id : Int where combined_id >= 0

  table
    unique [combined_id]
|]

verifiedInjectiveKeyEncoding ::
    TypedDataFrame CompoundKeyRow -> TypedDataFrame EncodedKeyRow
verifiedInjectiveKeyEncoding df =
    df
        & T.derive @"combined_id" (T.col @"hi_id" * 1000 + T.col @"lo_id")
        & T.select @'["combined_id"]

-- Shard-disjoint append preserves unique [order_id]!
verifiedDisjointAppend ::
    TypedDataFrame UniqueOrders ->
    TypedDataFrame UniqueOrders ->
    TypedDataFrame UniqueOrders
verifiedDisjointAppend a b =
    T.append
        (T.filter (T.col @"order_id" .<. 1000) a)
        (T.filter (T.col @"order_id" .>=. 1000) b)
        & enforceChecked [check (T.countAll .>=. 1)]

-- Monotonic ordering established by sortBy and preserved by filter!
[schema|
SortedOrders where
  order_id : Int    where order_id >= 1
  sku      : Text   where sku =~ "^SKU-[0-9]{4}$"
  region   : Text   where region in ["US", "EU"]
  amount   : Double where amount between (20.0, 500.0)
  net_amt  : Double where net_amt >= 20.0

  table
    strictlyIncreasing [order_id]
|]

verifiedSortAndFilterMonotonic ::
    TypedDataFrame UniqueOrders -> TypedDataFrame SortedOrders
verifiedSortAndFilterMonotonic df =
    df
        & T.sortBy [Asc (T.col @"order_id")]
        & T.filter (T.col @"amount" .>=. 20.0)
        & T.derive @"net_amt" (T.col @"amount")

-- GroupBy + aggregate: mode inSet, mean/median/stddev bounds, unique [region]
[schema|
RegionMetrics where
  region   : Text   where region in ["US", "EU"]
  avg_amt  : Double where avg_amt between (10.0, 500.0)
  sd_amt   : Double where sd_amt between (0.0, 490.0)
  top_reg  : Text   where top_reg in ["US", "EU"]

  table
    unique [region]
|]

verifiedGroupByMetrics ::
    TypedDataFrame UniqueOrders -> TypedDataFrame RegionMetrics
verifiedGroupByMetrics df =
    df
        & TA.groupBy @'["region"]
        & TA.aggregate
            ( TA.as @"top_reg" (TE.mode (T.col @"region"))
                . TA.as @"sd_amt" (TE.stddev (T.col @"amount"))
                . TA.as @"avg_amt" (T.mean (T.col @"amount"))
            )

-- 7. QuickCheck conformance properties (Regex, LIKE, div/mod, agg envelope)

prop_conformance_regex_smt :: Property
prop_conformance_regex_smt =
    forAll (elements ["^SKU-[0-9]{2}$", "^[a-z]+$", "ab|cd", "^foo.bar$", "a+b?"]) $ \pat ->
        forAll
            ( listOf
                (elements ['a', 'b', 'c', 'd', 'S', 'K', 'U', '-', '0', '9', 'f', 'o', 'r', '\n'])
            )
            $ \str ->
                ioProperty $ do
                    let rtMatch = case regexMatch (Txt.pack pat) (Txt.pack str) of
                            Just _ -> True
                            Nothing -> False
                    case regexToSmtRe pat of
                        Nothing -> pure False
                        Just reSmt -> do
                            let smtPred = "(str.in_re \"" ++ escapeStr str ++ "\" " ++ reSmt ++ ")"
                                q = SmtQuery [] [] (if rtMatch then smtPred else "(not " ++ smtPred ++ ")")
                            res <- checkObligation q
                            pure (res == Proven)

prop_conformance_like_smt :: Property
prop_conformance_like_smt =
    forAll (elements ["SKU-%", "%_9", "a%b", "foo_bar"]) $ \pat ->
        forAll
            (listOf (elements ['a', 'b', 'S', 'K', 'U', '-', '9', 'f', 'o', 'r', '\n']))
            $ \str ->
                ioProperty $ do
                    let rtMatch = case regexMatch (likeToRegex (Txt.pack pat)) (Txt.pack str) of
                            Just _ -> True
                            Nothing -> False
                        reSmt = likeToSmtRe pat
                        smtPred = "(str.in_re \"" ++ escapeStr str ++ "\" " ++ reSmt ++ ")"
                        q = SmtQuery [] [] (if rtMatch then smtPred else "(not " ++ smtPred ++ ")")
                    res <- checkObligation q
                    pure (res == Proven)

prop_conformance_int_div_mod :: Property
prop_conformance_int_div_mod =
    forAll (choose (-50, 50 :: Int)) $ \a ->
        forAll (choose (-20, 20 :: Int) `suchThat` (/= 0)) $ \b ->
            ioProperty $ do
                let qVal = Prelude.div a b
                    rVal = Prelude.mod a b
                    aS = renderIntLit (fromIntegral a)
                    bS = renderIntLit (fromIntegral b)
                    q =
                        SmtQuery
                            []
                            []
                            ( "(and (= "
                                ++ flooredDivSmt aS bS
                                ++ " "
                                ++ renderIntLit (fromIntegral qVal)
                                ++ ") (= "
                                ++ flooredModSmt aS bS
                                ++ " "
                                ++ renderIntLit (fromIntegral rVal)
                                ++ "))"
                            )
                res <- checkObligation q
                pure (res == Proven)

prop_conformance_agg_bounds :: Property
prop_conformance_agg_bounds =
    forAll (listOf1 (choose (-100.0, 100.0 :: Double))) $ \xs ->
        let n = fromIntegral (length xs) :: Double
            mn = minimum xs
            mx = maximum xs
            s = sum xs
            mu = s / n
            var =
                if length xs < 2
                    then 0.0
                    else sum (map (\x -> (x - mu) * (x - mu)) xs) / (n - 1.0)
            sd = sqrt var
            eps = 1e-9 * max 1.0 (abs mx + abs mn)
         in mn <= mu + eps
                && mu <= mx + eps
                && n * mn <= s + n * eps
                && s <= n * mx + n * eps
                && var >= 0.0
                && var <= 0.5 * (mx - mn) * (mx - mn) + eps * (mx - mn + 1.0)
                && sd >= 0.0
                && sd <= (mx - mn) + eps

-- 8. Runtime DataFrame/SQL constraints & lazy whole-frame barrier tests

testRuntimeConstraints :: IO Bool
testRuntimeConstraints = do
    let goodOrdersDF =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList [1, 2, 3 :: Int]))
                ,
                    ( "sku"
                    , fromVector
                        (V.fromList ["SKU-1001", "SKU-1002", "SKU-1003" :: Txt.Text])
                    )
                , ("region", fromVector (V.fromList ["US", "EU", "US" :: Txt.Text]))
                , ("amount", fromUnboxedVector (VU.fromList [50.0, 120.0, 80.0 :: Double]))
                ]
        dupOrdersDF =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList [1, 2, 1 :: Int]))
                ,
                    ( "sku"
                    , fromVector
                        (V.fromList ["SKU-1001", "SKU-1002", "SKU-1003" :: Txt.Text])
                    )
                , ("region", fromVector (V.fromList ["US", "EU", "US" :: Txt.Text]))
                , ("amount", fromUnboxedVector (VU.fromList [50.0, 120.0, 80.0 :: Double]))
                ]
        merchantsDF =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList [1, 2, 3 :: Int]))
                , ("fee", fromUnboxedVector (VU.fromList [1.0, 2.0, 1.5 :: Double]))
                ]
        daysGood =
            D.fromColumns
                [
                    ( "d"
                    , fromVector
                        ( V.fromList
                            [fromGregorian 2026 1 1, fromGregorian 2026 1 2, fromGregorian 2026 1 3]
                        )
                    )
                ,
                    ( "v"
                    , fromUnboxedVector
                        (VU.fromList [10.0, 10.5, 11.0, 10.2, 10.8] :: VU.Vector Double)
                    )
                ]
        daysGap =
            D.fromColumns
                [
                    ( "d"
                    , fromVector
                        (V.fromList [fromGregorian 2026 1 1, fromGregorian 2026 1 3])
                    )
                , ("v", fromUnboxedVector (VU.fromList [10.0, 10.0] :: VU.Vector Double))
                ]
    case (freeze @UniqueOrders goodOrdersDF, freeze @UniqueMerchants merchantsDF) of
        (Right oDf, Right mDf) -> do
            let outJoin = verifiedJoinAndTableInvariants oDf mDf
                outSort = verifiedSortAndFilterMonotonic oDf
                outGrp = verifiedGroupByMetrics oDf
                cOk =
                    isRight
                        ( checkConstraints
                            [ unique @'["order_id"]
                            , increasing @"order_id"
                            , covers @"region" ["US", "EU" :: Txt.Text]
                            , check (T.mean (T.col @"amount") `between` (50.0, 120.0))
                            , check (mostly 0.66 (T.col @"amount" .>=. 80.0))
                            , whereRows (T.col @"region" .==. "US") (check (T.countAll .==. 2))
                            , perGroup @'["region"] (check (T.countAll .>=. 1))
                            ]
                            oDf
                        )
                cFailCovers =
                    isLeft
                        (checkConstraints [covers @"region" ["US", "EU", "APAC" :: Txt.Text]] oDf)
                cFailDup = isLeft (freeze @UniqueOrders dupOrdersDF)
                fkOk = isRight (foreignKey @'["order_id"] mDf oDf)
                sameCntOk = isRight (checkSameRowCount oDf outJoin)
                daysTypedOk =
                    unsafeFreeze @'[ '("d", Day), '("v", Double)]
                        ( D.fromColumns
                            [
                                ( "d"
                                , fromVector
                                    ( V.fromList
                                        [fromGregorian 2026 1 1, fromGregorian 2026 1 2, fromGregorian 2026 1 3]
                                    )
                                )
                            , ("v", fromUnboxedVector (VU.fromList [10.0, 10.5, 11.0 :: Double]))
                            ]
                        )
                daysTypedGap = unsafeFreeze @'[ '("d", Day), '("v", Double)] daysGap
                noGapOk = isRight (checkConstraints [noDateGaps @"d" (EveryDays 1)] daysTypedOk)
                noGapFail = isLeft (checkConstraints [noDateGaps @"d" (EveryDays 1)] daysTypedGap)
                _ = (daysGood, verifiedInjectiveKeyEncoding, verifiedDisjointAppend)
            pure
                ( isRight (validate @CheckedOrders outJoin)
                    && isRight (validate @SortedOrders outSort)
                    && isRight (validate @RegionMetrics outGrp)
                    && cOk
                    && cFailCovers
                    && cFailDup
                    && fkOk
                    && sameCntOk
                    && noGapOk
                    && noGapFail
                )
        _ -> pure False

[schema|
ParquetUniqueRow where
  order_id : Int64  where order_id >= 1
  sku      : Text   where sku =~ "^SKU-[0-9]{4}$"
  amount   : Double where amount between (10.0, 500.0)

  table
    countAll >= 1
    unique [order_id]
|]

testLazyTableBarrier :: IO Bool
testLazyTableBarrier = withSystemTempDirectory "df-verify-table-lazy" $ \dir -> do
    let dupPath = dir ++ "/dup.parquet"
        goodPath = dir ++ "/good.parquet"
        mkDF :: [Int64] -> D.DataFrame
        mkDF ids =
            D.fromColumns
                [ ("order_id", fromUnboxedVector (VU.fromList ids))
                ,
                    ( "sku"
                    , fromVector
                        (V.fromList (replicate (length ids) ("SKU-1234" :: Txt.Text)))
                    )
                ,
                    ( "amount"
                    , fromUnboxedVector (VU.fromList (replicate (length ids) (100.0 :: Double)))
                    )
                ]
    writeParquet goodPath (mkDF [1, 2, 3 :: Int64])
    writeParquet dupPath (mkDF [1, 2, 1 :: Int64])
    goodRes <-
        try
            ( TL.run (scanParquetVerified @ParquetUniqueRow (Txt.pack goodPath))
                >>= evaluate . T.nRows
            ) ::
            IO (Either SomeException Int)
    badRes <-
        try
            ( TL.run (scanParquetVerified @ParquetUniqueRow (Txt.pack dupPath))
                >>= evaluate . T.nRows
            ) ::
            IO (Either VerifyError Int)
    let ok = isRight goodRes && isLeft badRes
    if ok
        then pure True
        else do
            putStrLn
                ("\n    goodRes=" ++ show (void goodRes) ++ "\n    badRes=" ++ show (void badRes))
            pure False

-- Test runner

runProp :: (Testable p) => String -> Int -> p -> IO Bool
runProp name n p = do
    putStr ("  " ++ name ++ " ... ")
    r <- quickCheckWithResult stdArgs{maxSuccess = n, chatty = False} p
    case r of
        Success{} -> putStrLn ("OK (" ++ show n ++ " cases)") >> pure True
        _ -> putStrLn ("FAILED: " ++ output r) >> pure False

runIO :: String -> IO Bool -> IO Bool
runIO name act = do
    putStr ("  " ++ name ++ " ... ")
    ok <- act
    putStrLn (if ok then "OK" else "FAILED")
    pure ok

-- Exercises [domain| ... |], multi-schema include, without [...], replace

[domain|
  PosDouble x = Double where x > 0.0
  NonNegDbl x = Double where x >= 0.0
  CodeTag   s = Text   where s =~ "^C-[0-9]{3}$"
|]

[schema|
AuditCols where
  audit_id : Int where audit_id >= 1
  tag      : CodeTag
|]

[schema|
ItemBase where
  item_id  : Int       where item_id >= 1
  tag      : CodeTag
  price    : PosDouble
  discount : NonNegDbl where discount <= 0.25
|]

[schema|
AuditedItem where
  include AuditCols
  include ItemBase without [tag]
  replace discount : NonNegDbl where discount <= 0.10
  net_amt          : PosDouble
  where
    net_amt <= price
|]

verifiedComposedPipeline ::
    TypedDataFrame AuditedItem -> TypedDataFrame AuditedItem
verifiedComposedPipeline df =
    df
        & T.replaceColumn @"net_amt" (T.col @"price" * (1.0 - T.col @"discount"))

-- Input-driven verification (no output [schema| ... |] synonym; checked via
verifiedInputDriven ::
    TypedDataFrame ItemBase ->
    TypedDataFrame
        '[ '("item_id", Int)
         , '("tag", Txt.Text)
         , '("price", Double)
         , '("discount", Double)
         , '("net", Double)
         ]
verifiedInputDriven df =
    df
        & T.derive @"net" (T.col @"price" * (1.0 - T.col @"discount"))
        & verify [check (T.col @"net" .>. 0.0)]

testDomainIncludeAndDiagnostics :: IO Bool
testDomainIncludeAndDiagnostics = do
    let rawGood =
            D.fromColumns
                [ ("audit_id", fromUnboxedVector (VU.fromList [1 :: Int]))
                , ("tag", fromVector (V.fromList ["C-123" :: Txt.Text]))
                , ("item_id", fromUnboxedVector (VU.fromList [10 :: Int]))
                , ("price", fromUnboxedVector (VU.fromList [100.0 :: Double]))
                , ("discount", fromUnboxedVector (VU.fromList [0.05 :: Double]))
                , ("net_amt", fromUnboxedVector (VU.fromList [95.0 :: Double]))
                ]
        rawBadDomain =
            D.fromColumns
                [ ("audit_id", fromUnboxedVector (VU.fromList [1 :: Int]))
                , ("tag", fromVector (V.fromList ["BAD" :: Txt.Text]))
                , ("item_id", fromUnboxedVector (VU.fromList [10 :: Int]))
                , ("price", fromUnboxedVector (VU.fromList [100.0 :: Double]))
                , ("discount", fromUnboxedVector (VU.fromList [0.05 :: Double]))
                , ("net_amt", fromUnboxedVector (VU.fromList [95.0 :: Double]))
                ]
        okFreeze = case freeze @AuditedItem rawGood of
            Right df ->
                let _ = verifiedComposedPipeline df
                 in True
            Left _ -> False
        okRejectDom = case freeze @AuditedItem rawBadDomain of
            Left err -> Txt.isInfixOf "via domain CodeTag" (renderVerifyError err)
            Right _ -> False
        okSortFmt =
            formatModelValForSort (SInt Nothing) "21.0" == "21"
                && formatModelValForSort (SInt Nothing) "(- 5)" == "-5"
                && formatModelValForSort SReal "21" == "21.0"
                && formatModelValForSort SBool "true" == "True"
        okInputDriven = case freeze @ItemBase
            ( D.fromColumns
                [ ("item_id", fromUnboxedVector (VU.fromList [1 :: Int]))
                , ("tag", fromVector (V.fromList ["C-001" :: Txt.Text]))
                , ("price", fromUnboxedVector (VU.fromList [50.0 :: Double]))
                , ("discount", fromUnboxedVector (VU.fromList [0.10 :: Double]))
                ]
            ) of
            Right df ->
                let _ = verifiedInputDriven df
                 in True
            Left _ -> False
        okDomErr = isLeft (parseDomainBlock "Bad = Double where x > 0")
    pure (okFreeze && okRejectDom && okSortFmt && okInputDriven && okDomErr)

main :: IO ()
main = do
    putStrLn "=== dataframe-verify conformance, property & fuzz tests ==="
    results <-
        sequence
            [ runProp "conformance: Int TExpr (Z3 == interpret)" 30 prop_conformance_int_expr
            , runProp
                "conformance: Text.length (Z3 == interpret)"
                30
                prop_conformance_text_len
            , runProp
                "conformance: Int8 overflow (Z3 == wraparound)"
                30
                prop_conformance_int8_overflow
            , runProp
                "conformance: Regex (PackedText.Regex == Z3 RegLan)"
                40
                prop_conformance_regex_smt
            , runProp
                "conformance: SQL LIKE (likeToRegex == Z3 RegLan)"
                30
                prop_conformance_like_smt
            , runProp
                "conformance: Floored Int div/mod (Haskell == Z3)"
                40
                prop_conformance_int_div_mod
            , runProp
                "conformance: Aggregate witness & Bessel variance bounds"
                100
                prop_conformance_agg_bounds
            , runIO
                "runtime + compile-time: SQL/DataFrame constraints, joins, groupBy, 2-row unique, date gaps"
                testRuntimeConstraints
            , runIO
                "lazy whole-frame barrier: Parquet scan catches duplicate unique keys"
                testLazyTableBarrier
            , runIO "conformance: IEEE-754 Float64 overflow & rounding" testFpExactConformance
            , runProp
                "fuzz: ClinicalTrial -> adjustClinicalDosing -> DosedCohort"
                100
                prop_clinical_end_to_end
            , runProp "soundness: ClinicalTrial rejects NaN" 50 prop_clinical_rejects_nan
            , runProp
                "soundness: ClinicalTrial rejects out-of-range age"
                50
                prop_clinical_rejects_bad_age
            , runProp
                "fuzz: Catalog -> applyTieredPricing -> PricedCatalog"
                100
                prop_pricing_end_to_end
            , runProp
                "fuzz: LoanApplications -> underwritePrime (strict + topBy) -> PrimeApproved"
                100
                prop_underwriting_end_to_end
            , runIO
                "fp-exact & Float finiteness: SafeTemp -> clampTemp + assumeVerified + forget"
                testFloatFinitenessAndFpExact
            , runIO
                "multi-table: Orders leftJoin Refunds -> impute 0.0 -> OrderPayouts (+ 2-arg call)"
                testMultiTableJoinImpute
            , runIO
                "lazy + newtypes + groupBy/aggregate: Parquet streaming, ByteOffset/ByteLength, [0,1] share"
                testLazyParquetNewtypeAgg
            , runIO
                "soundness: bitmap-masked Nothing slot with NaN payload is accepted"
                testBitmapMaskedNullNaN
            , runIO
                "replay: Z3 counterexample reproduces real runtime violation"
                testCounterexampleReplay
            , runIO
                "domain + multi-schema include/without/replace + input-driven verify + sort-aware model"
                testDomainIncludeAndDiagnostics
            , runProp "fuzz: parseSchemaBlock totality" 200 prop_fuzz_schema_parser
            , runProp "fuzz: compilePredToTH totality" 200 prop_fuzz_pred_parser
            , runProp
                "fuzz: SMT parseModel / formatModelVal totality"
                200
                prop_fuzz_model_parser
            ]
    if and results
        then putStrLn "ALL TESTS PASSED."
        else exitFailure
