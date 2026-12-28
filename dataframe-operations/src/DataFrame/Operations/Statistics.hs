{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE UndecidableInstances #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module DataFrame.Operations.Statistics (
    -- * Summaries
    summarize,
    frequencies,

    -- * Aggregate statistics
    mean,
    meanMaybe,
    median,
    medianMaybe,
    percentile,
    genericPercentile,
    standardDeviation,
    skewness,
    variance,
    interQuartileRange,
    correlation,
    sum,

    -- * Imputation
    imputeWith,
    -- Also exports the orphan @ImputeOp (Maybe b)@ instance.
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU

import Prelude hiding (sum)
import qualified Prelude as P

import Control.Exception (throw)
import Data.Function ((&))
import Data.Maybe (fromMaybe, isJust)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import DataFrame.Errors (DataFrameException (..))
import DataFrame.Internal.Column
import DataFrame.Internal.Control.Parallel (parChunks, parThreshold)
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
    empty,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression
import DataFrame.Internal.Expression.Operators.Nullable (BaseType)
import DataFrame.Internal.Interpreter
import DataFrame.Internal.Interpreter.Kernels (parSumBy)
import DataFrame.Internal.Row (showValue, toAny)
import DataFrame.Internal.Statistics
import DataFrame.Operations.Core
import DataFrame.Operations.Subset (filterJust)
import DataFrame.Operations.Transformations (ImputeOp (..), imputeCore)
import Text.Printf (printf)
import Type.Reflection (typeRep)

-- | Show a frequency table for a categorical feature.
frequencies ::
    forall a. (Columnable a, Ord a) => Expr a -> DataFrame -> DataFrame
frequencies expr df =
    let
        counts = valueCounts expr df
        calculatePercentage cs k = toAny $ toPct2dp (fromIntegral k / fromIntegral (P.sum $ map snd cs))
        initDf =
            empty
                & insertVector "Statistic" (V.fromList ["Count" :: T.Text, "Percentage (%)"])
        freqs _col' =
            L.foldl'
                ( \d (col'', k) ->
                    insertVector
                        (showValue @a col'')
                        (V.fromList [toAny k, calculatePercentage counts k])
                        d
                )
                initDf
                counts
     in
        case columnAsVector expr df of
            Left err -> throw err
            Right column -> freqs column

-- | Calculates the mean of a given column as a standalone value.
mean ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
mean (Col name) df = case _getColumnAsDouble name df of
    Just xs -> meanDouble' xs
    Nothing -> error "[INTERNAL ERROR] Column is non-numeric"
mean expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> mean' xs

-- | The mean of the non-null values; 'Nothing' when there are none.
meanMaybe ::
    forall a. (Columnable a, Real a) => Expr (Maybe a) -> DataFrame -> Maybe Double
meanMaybe expr df = case interpret @(Maybe a) df expr of
    Left e -> throw e
    Right (TColumn col) ->
        let !cnt = numElements col
         in if cnt <= 0
                then Nothing
                else case testEquality (typeRep @a) (typeRep @Double) of
                    Just Refl
                        | Just s <- sumPrimitiveColumn @Double col ->
                            Just (s / fromIntegral cnt)
                    _ -> case testEquality (typeRep @a) (typeRep @Int) of
                        Just Refl
                            | Just s <- sumPrimitiveColumn @Int col ->
                                Just (fromIntegral s / fromIntegral cnt)
                        _ ->
                            either
                                throw
                                meanMaybeFinal
                                (foldlColumn @a (\(!s, !c) x -> (s + realToFrac x, c + 1)) (0, 0) col)

-- | Calculates the median of a given column as a standalone value.
median ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
median (Col name) df = case columnAsUnboxedVector (Col @a name) df of
    Right xs -> median' xs
    Left e -> throw e
median expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> median' xs

-- | The median of the non-null values; 'Nothing' when there are none.
medianMaybe ::
    forall a. (Columnable a, Real a) => Expr (Maybe a) -> DataFrame -> Maybe Double
medianMaybe expr df = case interpret @(Maybe a) df expr of
    Left e -> throw e
    Right (TColumn col) -> either throw medianMaybe' (toVector @(Maybe a) col)

-- | Calculates the nth percentile of a given column as a standalone value.
percentile ::
    forall a.
    (Columnable a, Real a, VU.Unbox a) => Int -> Expr a -> DataFrame -> Double
percentile n (Col name) df = case columnAsUnboxedVector (Col @a name) df of
    Right xs -> percentile' n xs
    Left e -> throw e
percentile n expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> percentile' n xs

-- | Calculates the nth percentile of a given column as a standalone value.
genericPercentile ::
    forall a.
    (Columnable a, Ord a) => Int -> Expr a -> DataFrame -> a
genericPercentile n (Col name) df = case columnAsVector (Col @a name) df of
    Right xs -> percentileOrd' n xs
    Left e -> throw e
genericPercentile n expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toVector @a col of
        Left e -> throw e
        Right xs -> percentileOrd' n xs

-- | Calculates the standard deviation of a given column as a standalone value.
standardDeviation ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
standardDeviation (Col name) df = case columnAsUnboxedVector (Col @a name) df of
    Right xs -> (sqrt . variance') xs
    Left e -> throw e
standardDeviation expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> (sqrt . variance') xs

-- | Calculates the skewness of a given column as a standalone value.
skewness ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
skewness (Col name) df = case columnAsUnboxedVector (Col @a name) df of
    Right xs -> skewness' xs
    Left e -> throw e
skewness expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> skewness' xs

-- | Calculates the variance of a given column as a standalone value.
variance ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
variance (Col name) df = case _getColumnAsDouble name df of
    Just xs -> varianceDouble' xs
    Nothing -> error "[INTERNAL ERROR] Column is non-numeric"
variance expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> variance' xs

-- | The inter-quartile range of a column as a standalone value.
interQuartileRange ::
    forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> DataFrame -> Double
interQuartileRange (Col name) df = case columnAsUnboxedVector (Col @a name) df of
    Right xs -> interQuartileRange' xs
    Left e -> throw e
interQuartileRange expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn col) -> case toUnboxedVector @a col of
        Left e -> throw e
        Right xs -> interQuartileRange' xs

-- | Pearson's correlation coefficient of two columns, as a standalone value.
correlation :: T.Text -> T.Text -> DataFrame -> Maybe Double
correlation first second df = do
    f <- _getColumnAsDouble first df
    s <- _getColumnAsDouble second df
    correlation' f s

_getColumnAsDouble :: T.Text -> DataFrame -> Maybe (VU.Vector Double)
_getColumnAsDouble name df = case getColumn name df of
    Just col -> either (const Nothing) Just (toDoubleVector col)
    Nothing ->
        throw $
            ColumnsNotFoundException [name] "_getColumnAsDouble" (M.keys $ columnIndices df)
{-# INLINE _getColumnAsDouble #-}

-- | Calculates the sum of a given column as a standalone value.
sum ::
    forall a. (Columnable a, Num a) => Expr a -> DataFrame -> a
sum (Col name) df = case getColumn name df of
    Nothing -> throw $ ColumnsNotFoundException [name] "sum" (M.keys $ columnIndices df)
    Just col -> case sumPrimitiveColumn @a col of
        Just s -> s
        Nothing -> case toVector @a @V.Vector col of
            Right v -> VG.sum v
            Left _ -> 0
sum expr df = case interpret df expr of
    Left e -> throw e
    Right (TColumn xs) -> case sumPrimitiveColumn @a xs of
        Just s -> s
        Nothing -> case toVector @a @V.Vector xs of
            Left e -> throw e
            Right xs' -> VG.sum xs'

sumPrimitiveColumn :: forall a. (Columnable a, Num a) => Column -> Maybe a
sumPrimitiveColumn (Column lt pa) = case lt of
    LPrimitive tag -> sumWithTag tag pa
    LNullable (LPrimitive tag) -> sumWithTag tag pa
    _ -> Nothing
  where
    sumWithTag :: forall b. PrimitiveTag b -> PhysicalArray -> Maybe a
    sumWithTag tag (PhysicalArray !n vm st) =
        case testEquality (typeRep @a) (logicalTypeRep (LPrimitive tag)) of
            Nothing -> Nothing
            Just Refl
                | n <= 0 -> Just 0
                | AllNull <- vm -> Just 0
                | otherwise -> case st of
                    EmptyStorage -> Just 0
                    BroadcastStorage val1 ->
                        withPrimVec tag (arrayStorage val1) $ \v1 ->
                            let !validCnt = n - validityNullCount n vm
                             in fromIntegral validCnt * VU.unsafeIndex v1 0
                    PrimitiveStorage pb ->
                        withPrimVec tag (PrimitiveStorage pb) (parSumMasked n vm)
                    DictionaryStorage ixs _ vals ->
                        withPrimVec tag (arrayStorage vals) (parSumDict n vm ixs)
                    _ -> Nothing

    withPrimVec ::
        forall r.
        PrimitiveTag a ->
        PhysicalStorage ->
        ((VU.Unbox a) => VU.Vector a -> r) ->
        Maybe r
    withPrimVec tag (PrimitiveStorage pb) k = case (tag, pb) of
        (PInt, PrimI64 v) -> Just (k (primI64ToIntVec v))
        (PInt8, PrimI8 v) -> Just (k v)
        (PInt16, PrimI16 v) -> Just (k v)
        (PInt32, PrimI32 v) -> Just (k v)
        (PInt64, PrimI64 v) -> Just (k v)
        (PWord, PrimU64 v) -> Just (k (primU64ToWordVec v))
        (PWord8, PrimU8 v) -> Just (k v)
        (PWord16, PrimU16 v) -> Just (k v)
        (PWord32, PrimU32 v) -> Just (k v)
        (PWord64, PrimU64 v) -> Just (k v)
        (PFloat, PrimF32 v) -> Just (k v)
        (PDouble, PrimF64 v) -> Just (k v)
        _ -> Nothing
    withPrimVec _ _ _ = Nothing
{-# INLINE sumPrimitiveColumn #-}

parSumMasked :: (VU.Unbox a, Num a) => Int -> ValidityMask -> VU.Vector a -> a
parSumMasked !n vm v = case vm of
    AllValid -> parSumBy id v
    AllNull -> 0
    SomeValid bs _ ->
        sumStrict 0 $
            parChunks parThreshold n $ \lo hi ->
                foldlSetBits
                    (\acc rel -> acc + VU.unsafeIndex v (lo + rel))
                    0
                    (sliceBits lo (hi - lo) bs)
  where
    sumStrict !acc [] = acc
    sumStrict !acc (x : xs) = sumStrict (acc + x) xs
{-# INLINE parSumMasked #-}

parSumDict ::
    (VU.Unbox a, Num a) => Int -> ValidityMask -> IndexVector -> VU.Vector a -> a
parSumDict !n vm ixs dictV = case (vm, ixs) of
    (AllNull, _) -> 0
    (AllValid, Indices32 s) ->
        parSumBy (VU.unsafeIndex dictV . fromIntegral) s
    (AllValid, Indices64 s) ->
        parSumBy (VU.unsafeIndex dictV . fromIntegral) s
    (SomeValid bs _, Indices32 s) ->
        sumStrict 0 $
            parChunks parThreshold n $ \lo hi ->
                foldlSetBits
                    ( \acc rel -> acc + VU.unsafeIndex dictV (fromIntegral (VU.unsafeIndex s (lo + rel)))
                    )
                    0
                    (sliceBits lo (hi - lo) bs)
    (SomeValid bs _, Indices64 s) ->
        sumStrict 0 $
            parChunks parThreshold n $ \lo hi ->
                foldlSetBits
                    ( \acc rel -> acc + VU.unsafeIndex dictV (fromIntegral (VU.unsafeIndex s (lo + rel)))
                    )
                    0
                    (sliceBits lo (hi - lo) bs)
  where
    sumStrict !acc [] = acc
    sumStrict !acc (x : xs) = sumStrict (acc + x) xs
{-# INLINE parSumDict #-}

-- | /O(n)/ Impute missing values in a column using a derived scalar.
instance {-# OVERLAPPING #-} (Columnable b) => ImputeOp (Maybe b) where
    runImpute = imputeCore

    runImputeWith f col@(Col columnName) df =
        case interpret @b (filterJust columnName df) (f (Col @b columnName)) of
            Left e -> throw e
            Right (TColumn value) -> case headColumn @b value of
                Left e -> throw e
                Right h ->
                    if all (== h) (toList @b value)
                        then imputeCore col h df
                        else error "Impute expression returned more than one value"
    runImputeWith _ expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

imputeWith ::
    forall a.
    (ImputeOp a, Columnable (BaseType a)) =>
    (Expr (BaseType a) -> Expr (BaseType a)) ->
    Expr a ->
    DataFrame ->
    DataFrame
imputeWith = runImputeWith

applyStatistic ::
    (VU.Vector Double -> Double) -> T.Text -> DataFrame -> Maybe Double
applyStatistic f name df = apply =<< _getColumnAsDouble name (filterJust name df)
  where
    apply col =
        let
            res = f col
         in
            if isNaN res then Nothing else pure res
{-# INLINE applyStatistic #-}

applyStatistics ::
    (VU.Vector Double -> VU.Vector Double) ->
    T.Text ->
    DataFrame ->
    Maybe (VU.Vector Double)
applyStatistics f name df = fmap f (_getColumnAsDouble name (filterJust name df))

-- | Descriptive statistics of the numeric columns.
summarize :: DataFrame -> DataFrame
summarize df =
    fold
        columnStats
        (columnNames df)
        ( fromColumns
            [
                ( "Statistic"
                , fromList
                    [ "Count" :: T.Text
                    , "Mean"
                    , "Minimum"
                    , "25%"
                    , "Median"
                    , "75%"
                    , "Max"
                    , "StdDev"
                    , "IQR"
                    , "Skewness"
                    ]
                )
            ]
        )
  where
    columnStats name d =
        if all isJust (stats name)
            then
                insertUnboxedVector
                    name
                    (VU.fromList (map (roundTo 2 . fromMaybe 0) $ stats name))
                    d
            else d
    stats name =
        let
            count = fromIntegral . numElements <$> getColumn name df
            quantiles = applyStatistics (quantiles' (VU.fromList [0, 1, 2, 3, 4]) 4) name df
            min' = flip (VG.!) 0 <$> quantiles
            quartile1 = flip (VG.!) 1 <$> quantiles
            medianVal = flip (VG.!) 2 <$> quantiles
            quartile3 = flip (VG.!) 3 <$> quantiles
            max' = flip (VG.!) 4 <$> quantiles
            iqr = (-) <$> quartile3 <*> quartile1
            doubleColumn col = _getColumnAsDouble col (filterJust col df)
         in
            [ count
            , mean' <$> doubleColumn name
            , min'
            , quartile1
            , medianVal
            , quartile3
            , max'
            , sqrt . variance' <$> doubleColumn name
            , iqr
            , skewness' <$> doubleColumn name
            ]

-- | Round a @Double@ to Specified Precision
roundTo :: Int -> Double -> Double
roundTo n x = fromInteger (round $ x * 10 ^ n) / 10.0 ^^ n

toPct2dp :: Double -> String
toPct2dp x
    | x < 0.00005 = "<0.01%"
    | otherwise = printf "%.2f%%" (x * 100)
