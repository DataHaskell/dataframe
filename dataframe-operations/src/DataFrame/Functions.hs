{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE IncoherentInstances #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

module DataFrame.Functions (
    module DataFrame.Functions,
    module DataFrame.Expression.Operators,
    add,
    sub,
    mult,
    divide,
    prettyPrint,
) where

import DataFrame.Internal.Algorithms.CryptoHash (
    jsonExtractTextVal,
    jsonExtractTypedVal,
    md5HexText,
    sha256HexText,
    urlDecodeText,
 )
import DataFrame.Internal.Column
import DataFrame.Internal.Column.Coerce (coerceElemWith, promoteColumnWith)
import DataFrame.Internal.Expression
import DataFrame.Internal.Expression.Intervals (
    IntervalSet (..),
    isTotalOrdType,
    mkIntervalMatcher,
    toIntervalVal,
 )
import DataFrame.Internal.Statistics
import qualified DataFrame.JSON as JSON

import Control.Applicative
import Data.Bits (Bits)
import qualified Data.Bits as Bits
import qualified Data.Char as Char
import Data.Either
import Data.Function (on)
import Data.Int
import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Maybe as Maybe
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Text.Read as TR
import Data.Time
import Data.Time.Clock.POSIX (posixSecondsToUTCTime, utcTimeToPOSIXSeconds)
import Data.Type.Equality (testEquality, type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Text.Printf (printf)

import DataFrame.Expression.Operators
import DataFrame.Internal.Expression.Operators.Nullable (
    BaseType,
    NullLift1Op (applyNull1),
    NullLift1Result,
    NullLift2Op (applyNull2),
    NullLift2Result,
 )
import DataFrame.Internal.Expression.Reflect (Dict (..), ordDict)
import DataFrame.Internal.Regex (
    regexMatch,
    regexMatchAll,
    regexMatchSpans,
    regexValid,
 )
import qualified DataFrame.Internal.Regex as Regex
import Type.Reflection (typeRep)
import Prelude hiding (maximum, minimum)
import Prelude as P

lift :: (Columnable a, Columnable b) => (a -> b) -> Expr a -> Expr b
lift f =
    Unary
        (MkUnaryOp{unaryFn = f, unaryId = Anonymous "unaryUdf", unarySymbol = Nothing})

lift2 ::
    (Columnable c, Columnable b, Columnable a) =>
    (c -> b -> a) ->
    Expr c ->
    Expr b ->
    Expr a
lift2 f =
    Binary
        ( MkBinaryOp
            { binaryFn = f
            , binaryId = Anonymous "binaryUdf"
            , binarySymbol = Nothing
            , binaryCommutative = False
            , binaryPrecedence = 0
            }
        )

-- | Lift a unary function over a nullable or non-nullable column expression.
nullLift ::
    (NullLift1Op a r (NullLift1Result a r), Columnable (NullLift1Result a r)) =>
    (BaseType a -> r) ->
    Expr a ->
    Expr (NullLift1Result a r)
nullLift f =
    Unary
        ( MkUnaryOp
            { unaryFn = applyNull1 f
            , unaryId = Anonymous "nullLift"
            , unarySymbol = Nothing
            }
        )

-- | Lift a binary function over nullable or non-nullable column expressions.
nullLift2 ::
    (NullLift2Op a b r (NullLift2Result a b r), Columnable (NullLift2Result a b r)) =>
    (BaseType a -> BaseType b -> r) ->
    Expr a ->
    Expr b ->
    Expr (NullLift2Result a b r)
nullLift2 f =
    Binary
        ( MkBinaryOp
            { binaryFn = applyNull2 f
            , binaryId = Anonymous "nullLift2"
            , binarySymbol = Nothing
            , binaryCommutative = False
            , binaryPrecedence = 0
            }
        )

-- | Lenient coercion of a column to @Maybe a@; failures become 'Nothing'.
cast :: forall a. (Columnable a, Read a) => T.Text -> Expr (Maybe a)
cast =
    ColWith
        ( DecodeCol
            (Builtin (CDecodeCast (T.pack (show (typeRep @a)))))
            (fmap TColumn . promoteColumnWith @a @(Maybe a) (either (const Nothing) Just))
        )

-- | Lenient coercion that substitutes a default for unconvertible values.
castWithDefault :: forall a. (Columnable a, Read a) => a -> T.Text -> Expr a
castWithDefault def colName = fromMaybe def (cast @a colName)

-- | Lenient coercion to @Either T.Text a@, keeping unparsed values as 'Left'.
castEither ::
    forall a. (Columnable a, Read a) => T.Text -> Expr (Either T.Text a)
castEither =
    ColWith
        ( DecodeCol
            (Builtin (CDecodeCastEither (T.pack (show (typeRep @a)))))
            ( fmap TColumn
                . promoteColumnWith @a @(Either T.Text a) (either (Left . T.pack) Right)
            )
        )

-- | Lenient coercion that crashes at evaluation if a @Nothing@ is found.
unsafeCast :: forall a. (Columnable a, Read a) => T.Text -> Expr a
unsafeCast colName = fromJust (cast @a colName)

castExpr ::
    forall b src.
    (Columnable b, Columnable src, Read b) =>
    Expr src ->
    Expr (Maybe b)
castExpr =
    Unary
        ( MkUnaryOp
            { unaryFn = coerceElemWith @b @(Maybe b) @src (either (const Nothing) Just)
            , unaryId = Builtin (UCast (T.pack (show (typeRep @b))))
            , unarySymbol = Nothing
            }
        )

castExprWithDefault ::
    forall b src. (Columnable b, Columnable src, Read b) => b -> Expr src -> Expr b
castExprWithDefault def = fromMaybe def . castExpr @b

castExprEither ::
    forall b src.
    (Columnable b, Columnable src, Read b) =>
    Expr src ->
    Expr (Either T.Text b)
castExprEither =
    Unary
        ( MkUnaryOp
            { unaryFn =
                coerceElemWith @b @(Either T.Text b) @src (either (Left . T.pack) Right)
            , unaryId = Builtin (UCastEither (T.pack (show (typeRep @b))))
            , unarySymbol = Nothing
            }
        )

unsafeCastExpr ::
    forall b src. (Columnable b, Columnable src, Read b) => Expr src -> Expr b
unsafeCastExpr = fromJust . castExpr @b

toDouble :: (Columnable a, Real a) => Expr a -> Expr Double
toDouble =
    Unary
        ( MkUnaryOp
            { unaryFn = realToFrac
            , unaryId = Builtin UToDouble
            , unarySymbol = Nothing
            }
        )

infix 8 `div`
div :: (Integral a, Columnable a) => Expr a -> Expr a -> Expr a
div = lift2Builtin BDiv Prelude.div (Just "//") False 7

mod :: (Integral a, Columnable a) => Expr a -> Expr a -> Expr a
mod = lift2Builtin BMod Prelude.mod Nothing False 7

eq :: (Columnable a, Eq a, a ~ BaseType a) => Expr a -> Expr a -> Expr Bool
eq = lift2Builtin BEq (==) (Just "==") True 4

lt :: (Columnable a, Ord a, a ~ BaseType a) => Expr a -> Expr a -> Expr Bool
lt = lift2Builtin BLt (<) (Just "<") False 4

gt :: (Columnable a, Ord a, a ~ BaseType a) => Expr a -> Expr a -> Expr Bool
gt = lift2Builtin BGt (>) (Just ">") False 4

leq ::
    (Columnable a, Ord a, Eq a, a ~ BaseType a) => Expr a -> Expr a -> Expr Bool
leq = lift2Builtin BLeq (<=) (Just "<=") False 4

geq ::
    (Columnable a, Ord a, Eq a, a ~ BaseType a) => Expr a -> Expr a -> Expr Bool
geq = lift2Builtin BGeq (>=) (Just ">=") False 4

and :: Expr Bool -> Expr Bool -> Expr Bool
and = (.&&)

or :: Expr Bool -> Expr Bool -> Expr Bool
or = (.||)

not :: Expr Bool -> Expr Bool
not =
    Unary
        (MkUnaryOp{unaryFn = Prelude.not, unaryId = Builtin UNot, unarySymbol = Just "~"})

-- | Single-pass membership test over a canonical 'IntervalSet' for any 'Ord'
inIntervals ::
    forall a. (Columnable a, Ord a) => IntervalSet a -> Expr a -> Expr Bool
inIntervals iset =
    Unary
        ( MkUnaryOp
            { unaryFn = mkIntervalMatcher (isTotalOrdType @a) iset
            , unaryId = case traverse (traverse toIntervalVal) (unIntervals iset) of
                Just ivs -> Builtin (UInIntervals ivs)
                Nothing -> Anonymous "inIntervals"
            , unarySymbol = Nothing
            }
        )

count :: (Columnable a) => Expr a -> Expr Int
count = Aggregation (MergeAgg (Builtin ACount) (0 :: Int) (\c _ -> c + 1) (+) id)
{-# SPECIALIZE count :: Expr Double -> Expr Int #-}
{-# SPECIALIZE count :: Expr Float -> Expr Int #-}
{-# SPECIALIZE count :: Expr Int -> Expr Int #-}
{-# SPECIALIZE count :: Expr Int8 -> Expr Int #-}
{-# SPECIALIZE count :: Expr Int16 -> Expr Int #-}
{-# SPECIALIZE count :: Expr Int32 -> Expr Int #-}
{-# SPECIALIZE count :: Expr Int64 -> Expr Int #-}
{-# INLINEABLE count #-}

-- | Number of distinct values, the equivalent of SQL's @COUNT(DISTINCT x)@.
countDistinct :: forall a. (Columnable a, Ord a) => Expr a -> Expr Int
countDistinct =
    Aggregation
        ( MergeAgg
            (Builtin ACountDistinct)
            (S.empty :: S.Set a)
            (flip S.insert)
            S.union
            S.size
        )
{-# SPECIALIZE countDistinct :: Expr Double -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Float -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Int -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Int8 -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Int16 -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Int32 -> Expr Int #-}
{-# SPECIALIZE countDistinct :: Expr Int64 -> Expr Int #-}

-- | Row count, the equivalent of SQL's @COUNT(*)@.
countAll :: Expr Int
countAll = count (Lit (0 :: Int))
{-# INLINE countAll #-}

collect :: (Columnable a) => Expr a -> Expr [a]
collect = Aggregation (FoldAgg (Builtin ACollect) (Just []) (flip (:)))
{-# SPECIALIZE collect :: Expr Double -> Expr [Double] #-}
{-# SPECIALIZE collect :: Expr Float -> Expr [Float] #-}
{-# SPECIALIZE collect :: Expr Int -> Expr [Int] #-}
{-# INLINEABLE collect #-}

-- | Collect distinct values per group in sorted order (SQL ARRAY_AGG DISTINCT).
arrayAggDistinct :: forall a. (Columnable a, Ord a) => Expr a -> Expr [a]
arrayAggDistinct =
    Aggregation
        ( MergeAgg
            (Builtin AArrayAggDistinct)
            (S.empty :: S.Set a)
            (flip S.insert)
            S.union
            S.toList
        )
{-# INLINEABLE arrayAggDistinct #-}

mode :: (Ord a, Columnable a, Eq a) => Expr a -> Expr a
mode =
    Aggregation
        ( CollectAgg
            (Builtin AMode)
            ( fst
                . L.maximumBy (compare `on` snd)
                . M.toList
                . V.foldl' (\m e -> M.insertWith (+) e (1 :: Int) m) M.empty
            )
        )
{-# SPECIALIZE mode :: Expr Double -> Expr Double #-}
{-# SPECIALIZE mode :: Expr Float -> Expr Float #-}
{-# SPECIALIZE mode :: Expr Int -> Expr Int #-}
{-# SPECIALIZE mode :: Expr Int8 -> Expr Int8 #-}
{-# SPECIALIZE mode :: Expr Int16 -> Expr Int16 #-}
{-# SPECIALIZE mode :: Expr Int32 -> Expr Int32 #-}
{-# SPECIALIZE mode :: Expr Int64 -> Expr Int64 #-}
{-# INLINEABLE mode #-}

minimum :: (Columnable a, Ord a) => Expr a -> Expr a
minimum = Aggregation (FoldAgg (Builtin AMinimum) Nothing Prelude.min)
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Double -> Expr Double #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Float -> Expr Float #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Int -> Expr Int #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Int8 -> Expr Int8 #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Int16 -> Expr Int16 #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Int32 -> Expr Int32 #-}
{-# SPECIALIZE DataFrame.Functions.minimum :: Expr Int64 -> Expr Int64 #-}
{-# INLINEABLE DataFrame.Functions.minimum #-}

maximum :: (Columnable a, Ord a) => Expr a -> Expr a
maximum = Aggregation (FoldAgg (Builtin AMaximum) Nothing Prelude.max)
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Double -> Expr Double #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Float -> Expr Float #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Int -> Expr Int #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Int8 -> Expr Int8 #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Int16 -> Expr Int16 #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Int32 -> Expr Int32 #-}
{-# SPECIALIZE DataFrame.Functions.maximum :: Expr Int64 -> Expr Int64 #-}
{-# INLINEABLE DataFrame.Functions.maximum #-}

sum :: forall a. (Columnable a, Num a) => Expr a -> Expr a
sum = Aggregation (FoldAgg (Builtin ASum) Nothing (+))
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Double -> Expr Double #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Float -> Expr Float #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Int -> Expr Int #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Int8 -> Expr Int8 #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Int16 -> Expr Int16 #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Int32 -> Expr Int32 #-}
{-# SPECIALIZE DataFrame.Functions.sum :: Expr Int64 -> Expr Int64 #-}
{-# INLINEABLE DataFrame.Functions.sum #-}

-- | Sum of the non-null values; nulls are skipped, so all-null gives 0.
sumMaybe :: forall a. (Columnable a, Num a) => Expr (Maybe a) -> Expr a
sumMaybe =
    Aggregation
        (CollectAgg (Builtin ASumMaybe) (P.sum . Maybe.catMaybes . V.toList))
{-# SPECIALIZE sumMaybe :: Expr (Maybe Double) -> Expr Double #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Float) -> Expr Float #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Int) -> Expr Int #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Int8) -> Expr Int8 #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Int16) -> Expr Int16 #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Int32) -> Expr Int32 #-}
{-# SPECIALIZE sumMaybe :: Expr (Maybe Int64) -> Expr Int64 #-}
{-# INLINEABLE sumMaybe #-}

mean :: (Columnable a, Real a) => Expr a -> Expr Double
mean =
    Aggregation
        ( MergeAgg
            (Builtin AMean)
            ((0.0, 0) :: (Double, Int))
            (\(!s, !c) x -> (s + realToFrac x, c + 1))
            (\(!s1, !c1) (!s2, !c2) -> (s1 + s2, c1 + c2))
            (\(s, c) -> if c == 0 then 0 / 0 else s / fromIntegral c)
        )
{-# SPECIALIZE mean :: Expr Double -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Float -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Int -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Int8 -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Int16 -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Int32 -> Expr Double #-}
{-# SPECIALIZE mean :: Expr Int64 -> Expr Double #-}
{-# INLINEABLE mean #-}

-- | The k largest values per group.
topK :: (Columnable a, Ord a) => Int -> Expr a -> Expr [a]
topK = kExtremes True
{-# INLINEABLE topK #-}

-- | The k smallest values per group.
bottomK :: (Columnable a, Ord a) => Int -> Expr a -> Expr [a]
bottomK = kExtremes False
{-# INLINEABLE bottomK #-}

-- | The k largest (True) or smallest (False) values, dropping NaNs.
kExtremes ::
    forall a. (Columnable a, Ord a) => Bool -> Int -> Expr a -> Expr [a]
kExtremes largest k =
    Aggregation
        ( MergeAgg
            (Builtin (if largest then ATopK k else ABottomK k))
            []
            step
            (L.foldl' step)
            id
        )
  where
    wins = if largest then (>) else (<)
    step acc x
        | isNaNLike x = acc
        | otherwise = insert x acc
    insert x = P.take k . go
      where
        go (z : zs) | wins z x = z : go zs
        go zs = x : zs

    isNaNLike :: a -> Bool
    isNaNLike x
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) = isNaN x
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) = isNaN x
        | otherwise = False

-- | Mean of the non-null values; nulls are skipped, all-null gives 'Nothing'.
meanMaybe ::
    forall a. (Columnable a, Real a) => Expr (Maybe a) -> Expr (Maybe Double)
meanMaybe =
    Aggregation
        ( MergeAgg
            (Builtin AMeanMaybe)
            ((0.0, 0) :: (Double, Int))
            meanMaybeStep
            (\(!s1, !c1) (!s2, !c2) -> (s1 + s2, c1 + c2))
            meanMaybeFinal
        )
{-# SPECIALIZE meanMaybe :: Expr (Maybe Double) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Float) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Int) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Int8) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Int16) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Int32) -> Expr (Maybe Double) #-}
{-# SPECIALIZE meanMaybe :: Expr (Maybe Int64) -> Expr (Maybe Double) #-}
{-# INLINEABLE meanMaybe #-}

variance :: (Columnable a, Real a, VU.Unbox a) => Expr a -> Expr Double
variance = Aggregation (CollectAgg (Builtin AVariance) variance')
{-# SPECIALIZE variance :: Expr Double -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Float -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Int -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Int8 -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Int16 -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Int32 -> Expr Double #-}
{-# SPECIALIZE variance :: Expr Int64 -> Expr Double #-}
{-# INLINEABLE variance #-}

median :: (Columnable a, Real a, VU.Unbox a) => Expr a -> Expr Double
median = Aggregation (CollectAgg (Builtin AMedian) median')
{-# SPECIALIZE median :: Expr Double -> Expr Double #-}
{-# SPECIALIZE median :: Expr Float -> Expr Double #-}
{-# SPECIALIZE median :: Expr Int -> Expr Double #-}
{-# SPECIALIZE median :: Expr Int8 -> Expr Double #-}
{-# SPECIALIZE median :: Expr Int16 -> Expr Double #-}
{-# SPECIALIZE median :: Expr Int32 -> Expr Double #-}
{-# SPECIALIZE median :: Expr Int64 -> Expr Double #-}
{-# INLINEABLE median #-}

-- | Median of the non-null values; nulls are skipped, all-null gives 'Nothing'.
medianMaybe :: (Columnable a, Real a) => Expr (Maybe a) -> Expr (Maybe Double)
medianMaybe = Aggregation (CollectAgg (Builtin AMedianMaybe) medianMaybe')
{-# SPECIALIZE medianMaybe :: Expr (Maybe Double) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Float) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Int) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Int8) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Int16) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Int32) -> Expr (Maybe Double) #-}
{-# SPECIALIZE medianMaybe :: Expr (Maybe Int64) -> Expr (Maybe Double) #-}
{-# INLINEABLE medianMaybe #-}

percentile :: Int -> Expr Double -> Expr Double
percentile n =
    Aggregation
        ( CollectAgg
            (Builtin (APercentile n))
            (percentile' n)
        )

stddev :: (Columnable a, Real a, VU.Unbox a) => Expr a -> Expr Double
stddev = Aggregation (CollectAgg (Builtin AStddev) (sqrt . variance'))
{-# SPECIALIZE stddev :: Expr Double -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Float -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Int -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Int8 -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Int16 -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Int32 -> Expr Double #-}
{-# SPECIALIZE stddev :: Expr Int64 -> Expr Double #-}
{-# INLINEABLE stddev #-}

-- | Standard deviation of the non-null values; all-null gives 'Nothing'.
stddevMaybe ::
    forall a. (Columnable a, Real a) => Expr (Maybe a) -> Expr (Maybe Double)
stddevMaybe = Aggregation (CollectAgg (Builtin AStddevMaybe) stddevMaybe')
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Double) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Float) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Int) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Int8) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Int16) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Int32) -> Expr (Maybe Double) #-}
{-# SPECIALIZE stddevMaybe :: Expr (Maybe Int64) -> Expr (Maybe Double) #-}
{-# INLINEABLE stddevMaybe #-}

zScore :: Expr Double -> Expr Double
zScore c = (c - mean c) / stddev c

pow :: (Columnable a, Num a) => Expr a -> Int -> Expr a
pow expr i = lift2Builtin BPow (^) (Just "^") False 8 expr (Lit i)
{-# SPECIALIZE pow :: Expr Double -> Int -> Expr Double #-}
{-# SPECIALIZE pow :: Expr Float -> Int -> Expr Float #-}
{-# SPECIALIZE pow :: Expr Int -> Int -> Expr Int #-}
{-# INLINEABLE pow #-}

relu :: (Columnable a, Num a, Ord a) => Expr a -> Expr a
relu = liftBuiltin URelu (Prelude.max 0) Nothing
{-# SPECIALIZE relu :: Expr Double -> Expr Double #-}
{-# SPECIALIZE relu :: Expr Float -> Expr Float #-}
{-# SPECIALIZE relu :: Expr Int -> Expr Int #-}
{-# INLINEABLE relu #-}

min :: (Columnable a, Ord a) => Expr a -> Expr a -> Expr a
min = lift2Builtin BMin Prelude.min Nothing True 1
{-# SPECIALIZE DataFrame.Functions.min ::
    Expr Double -> Expr Double -> Expr Double
    #-}
{-# SPECIALIZE DataFrame.Functions.min ::
    Expr Float -> Expr Float -> Expr Float
    #-}
{-# SPECIALIZE DataFrame.Functions.min :: Expr Int -> Expr Int -> Expr Int #-}
{-# INLINEABLE DataFrame.Functions.min #-}

max :: (Columnable a, Ord a) => Expr a -> Expr a -> Expr a
max = lift2Builtin BMax Prelude.max Nothing True 1
{-# SPECIALIZE DataFrame.Functions.max ::
    Expr Double -> Expr Double -> Expr Double
    #-}
{-# SPECIALIZE DataFrame.Functions.max ::
    Expr Float -> Expr Float -> Expr Float
    #-}
{-# SPECIALIZE DataFrame.Functions.max :: Expr Int -> Expr Int -> Expr Int #-}
{-# INLINEABLE DataFrame.Functions.max #-}

reduce ::
    forall a b.
    (Columnable a, Columnable b) =>
    Expr b ->
    a ->
    (a -> b -> a) ->
    Expr a
reduce expr start f = Aggregation (FoldAgg (Anonymous "foldUdf") (Just start) f) expr
{-# INLINEABLE reduce #-}

toMaybe :: (Columnable a) => Expr a -> Expr (Maybe a)
toMaybe = liftBuiltin UToMaybe Just Nothing
{-# SPECIALIZE toMaybe :: Expr Double -> Expr (Maybe Double) #-}
{-# SPECIALIZE toMaybe :: Expr Float -> Expr (Maybe Float) #-}
{-# SPECIALIZE toMaybe :: Expr Int -> Expr (Maybe Int) #-}
{-# INLINEABLE toMaybe #-}

fromMaybe :: (Columnable a) => a -> Expr (Maybe a) -> Expr a
fromMaybe d = liftBuiltin (UFromMaybe (T.pack (show d))) (Maybe.fromMaybe d) Nothing
{-# SPECIALIZE fromMaybe :: Double -> Expr (Maybe Double) -> Expr Double #-}
{-# SPECIALIZE fromMaybe :: Float -> Expr (Maybe Float) -> Expr Float #-}
{-# SPECIALIZE fromMaybe :: Int -> Expr (Maybe Int) -> Expr Int #-}
{-# INLINEABLE fromMaybe #-}

isJust :: (Columnable a) => Expr (Maybe a) -> Expr Bool
isJust = liftBuiltin UIsJust Maybe.isJust Nothing
{-# SPECIALIZE isJust :: Expr (Maybe Double) -> Expr Bool #-}
{-# SPECIALIZE isJust :: Expr (Maybe Int) -> Expr Bool #-}
{-# INLINEABLE isJust #-}

isNothing :: (Columnable a) => Expr (Maybe a) -> Expr Bool
isNothing = liftBuiltin UIsNothing Maybe.isNothing Nothing
{-# SPECIALIZE isNothing :: Expr (Maybe Double) -> Expr Bool #-}
{-# SPECIALIZE isNothing :: Expr (Maybe Int) -> Expr Bool #-}
{-# INLINEABLE isNothing #-}

-- | SQL spelling of 'isNothing'.
isNull :: (Columnable a) => Expr (Maybe a) -> Expr Bool
isNull = isNothing
{-# INLINEABLE isNull #-}

-- | SQL spelling of 'isJust'.
isNotNull :: (Columnable a) => Expr (Maybe a) -> Expr Bool
isNotNull = isJust
{-# INLINEABLE isNotNull #-}

fromJust :: (Columnable a) => Expr (Maybe a) -> Expr a
fromJust = Unary (MkPartialUnaryOp Maybe.fromJust id (Builtin UFromJust) Nothing)
{-# SPECIALIZE fromJust :: Expr (Maybe Double) -> Expr Double #-}
{-# SPECIALIZE fromJust :: Expr (Maybe Int) -> Expr Int #-}
{-# INLINEABLE fromJust #-}

whenPresent ::
    forall a b.
    (Columnable a, Columnable b) =>
    (a -> b) ->
    Expr (Maybe a) ->
    Expr (Maybe b)
whenPresent f = Unary (MkUnaryOp (fmap f) (Anonymous "whenPresent") Nothing)
{-# INLINEABLE whenPresent #-}

whenBothPresent ::
    forall a b c.
    (Columnable a, Columnable b, Columnable c) =>
    (a -> b -> c) ->
    Expr (Maybe a) ->
    Expr (Maybe b) ->
    Expr (Maybe c)
whenBothPresent f =
    Binary
        (MkBinaryOp (\l r -> f <$> l <*> r) (Anonymous "whenBothPresent") Nothing False 0)
{-# INLINEABLE whenBothPresent #-}

recode ::
    forall a b.
    (Columnable a, Columnable b, Show (a, b)) =>
    [(a, b)] ->
    Expr a ->
    Expr (Maybe b)
recode mapping =
    Unary
        ( MkUnaryOp
            { unaryFn = (`lookup` mapping)
            , unaryId = Builtin (URecode (T.pack (show mapping)))
            , unarySymbol = Nothing
            }
        )

recodeWithCondition ::
    forall a b.
    (Columnable a, Columnable b) =>
    Expr b ->
    [(Expr a -> Expr Bool, b)] ->
    Expr a ->
    Expr b
recodeWithCondition fallback [] _val = fallback
recodeWithCondition fallback ((cond, val) : rest) expr = ifThenElse (cond expr) (lit val) (recodeWithCondition fallback rest expr)

recodeWithDefault ::
    forall a b.
    (Columnable a, Columnable b, Show (a, b)) =>
    b ->
    [(a, b)] ->
    Expr a ->
    Expr b
recodeWithDefault d mapping =
    Unary
        ( MkUnaryOp
            { unaryFn = Maybe.fromMaybe d . (`lookup` mapping)
            , unaryId =
                Builtin (URecodeWithDefault (T.pack (show d)) (T.pack (show mapping)))
            , unarySymbol = Nothing
            }
        )

firstOrNothing :: (Columnable a) => Expr [a] -> Expr (Maybe a)
firstOrNothing = liftBuiltin UFirstOrNothing Maybe.listToMaybe Nothing

lastOrNothing :: (Columnable a) => Expr [a] -> Expr (Maybe a)
lastOrNothing = liftBuiltin ULastOrNothing (Maybe.listToMaybe . reverse) Nothing

-- | Whether the text contains the literal substring.
contains :: T.Text -> Expr T.Text -> Expr Bool
contains needle expr =
    lift2Builtin BContains (flip T.isInfixOf) Nothing False 4 expr (Lit needle)

-- | Character count.
length :: Expr T.Text -> Expr Int
length = liftBuiltin UTextLength T.length Nothing

splitOn :: T.Text -> Expr T.Text -> Expr [T.Text]
splitOn delim = liftBuiltin (USplitOn delim) (T.splitOn delim) Nothing

match :: T.Text -> Expr T.Text -> Expr (Maybe T.Text)
match regex =
    Unary
        ( MkPartialUnaryOp
            (regexMatch regex)
            (if regexValid regex then Just . regexMatch regex else const Nothing)
            (Builtin (UMatch regex))
            Nothing
        )

matchAll :: T.Text -> Expr T.Text -> Expr [T.Text]
matchAll regex =
    Unary
        ( MkPartialUnaryOp
            (regexMatchAll regex)
            (if regexValid regex then Just . regexMatchAll regex else const Nothing)
            (Builtin (UMatchAll regex))
            Nothing
        )

-- | Replace disjoint matches using captures @\\1@–@\\9@ or @$1@–@$9@.
regexReplace :: T.Text -> T.Text -> Expr T.Text -> Expr T.Text
regexReplace regex repl
    | regexValid regex =
        liftBuiltin (URegexReplace regex repl) (Regex.regexReplace regex repl) Nothing
    | otherwise =
        Unary
            ( MkPartialUnaryOp
                (Regex.regexReplace regex repl)
                (const Nothing)
                (Builtin (URegexReplace regex repl))
                Nothing
            )

-- | Extract regex capture group @groupIdx@ (0 = full match, 1+ = group).
regexCapture :: T.Text -> Int -> Expr T.Text -> Expr (Maybe T.Text)
regexCapture regex groupIdx
    | regexValid regex =
        liftBuiltin
            (URegexCapture regex groupIdx)
            (Regex.regexCapture regex groupIdx)
            Nothing
    | otherwise =
        Unary
            ( MkPartialUnaryOp
                (Regex.regexCapture regex groupIdx)
                (const Nothing)
                (Builtin (URegexCapture regex groupIdx))
                Nothing
            )

-- | Extract a value at a JSONPath (e.g. @$.user.name@) as 'Text'.
jsonExtractText :: T.Text -> Expr T.Text -> Expr (Maybe T.Text)
jsonExtractText path =
    liftBuiltin (UJsonExtractText path) (jsonExtractTextVal path) Nothing

-- | Extract and decode a typed value at a JSONPath (e.g. @$.count@).
jsonExtractTyped ::
    forall a.
    (JSON.FromJSON a, Columnable a) => T.Text -> Expr T.Text -> Expr (Maybe a)
jsonExtractTyped path =
    liftBuiltin
        (UJsonExtractTyped path (T.pack (show (typeRep @a))))
        (jsonExtractTypedVal path)
        Nothing

-- | Lowercase 32-character hexadecimal MD5 digest of UTF-8 text.
md5Hex :: Expr T.Text -> Expr T.Text
md5Hex = liftBuiltin UMd5Hex md5HexText Nothing

-- | Lowercase 64-character hexadecimal SHA-256 digest of UTF-8 text.
sha256Hex :: Expr T.Text -> Expr T.Text
sha256Hex = liftBuiltin USha256Hex sha256HexText Nothing

-- | RFC 3986 percent-decoding (@%XX@) of UTF-8 URL text.
urlDecode :: Expr T.Text -> Expr T.Text
urlDecode = liftBuiltin UUrlDecode urlDecodeText Nothing

parseDate ::
    (ParseTime t, Columnable t) => T.Text -> Expr T.Text -> Expr (Maybe t)
parseDate format =
    liftBuiltin
        (UParseDate format)
        (parseTimeM True defaultTimeLocale (T.unpack format) . T.unpack)
        Nothing

daysBetween :: Expr Day -> Expr Day -> Expr Int
daysBetween =
    lift2Builtin
        BDaysBetween
        (\d1 d2 -> fromIntegral (diffDays d1 d2))
        Nothing
        False
        2

infixr 1 .=>.

-- | Implication: false only when the premise holds and the conclusion fails.
(.=>.) :: Expr Bool -> Expr Bool -> Expr Bool
p .=>. q = DataFrame.Functions.or (DataFrame.Functions.not p) q

bitAnd :: (Columnable w, Bits w) => Expr w -> Expr w -> Expr w
bitAnd = lift2Builtin BBitAnd (Bits..&.) (Just "&") True 7

bitOr :: (Columnable w, Bits w) => Expr w -> Expr w -> Expr w
bitOr = lift2Builtin BBitOr (Bits..|.) (Just "|") True 5

bitXor :: (Columnable w, Bits w) => Expr w -> Expr w -> Expr w
bitXor = lift2Builtin BBitXor Bits.xor (Just "^") True 6

complement :: (Columnable w, Bits w) => Expr w -> Expr w
complement = liftBuiltin UComplement Bits.complement Nothing

shiftL :: (Columnable w, Bits w) => Expr w -> Expr Int -> Expr w
shiftL = lift2Builtin BShiftL Bits.shiftL (Just "<<") False 8

shiftR :: (Columnable w, Bits w) => Expr w -> Expr Int -> Expr w
shiftR = lift2Builtin BShiftR Bits.shiftR (Just ">>") False 8

-- | A named three-argument function as one expression node.
lift3Named ::
    (Columnable a, Columnable b, Columnable c, Columnable d) =>
    T.Text -> (a -> b -> c -> d) -> Expr a -> Expr b -> Expr c -> Expr d
lift3Named name f x y = App (App (App (Prim (Named name) f) x) y)

-- | Characters in @[start, end)@, clamped to the text (total).
substring :: Expr Int -> Expr Int -> Expr T.Text -> Expr T.Text
substring start end = App (App (App (Prim (Builtin PSubstring) cut) start) end)
  where
    cut :: Int -> Int -> T.Text -> T.Text
    cut s e t =
        let n = T.length t
            s' = P.max 0 (P.min n s)
            e' = P.max s' (P.min n e)
         in T.take (e' - s') (T.drop s' t)

-- | Position just before or after a regex match; text length if none.
positionOf :: Occurrence -> T.Text -> MatchBoundary -> Expr T.Text -> Expr Int
positionOf occ regex boundary =
    Unary
        ( MkPartialUnaryOp
            position
            (if regexValid regex then Just . position else const Nothing)
            (Builtin (UPositionOf occ regex boundary))
            Nothing
        )
  where
    spansOf = regexMatchSpans regex
    position :: T.Text -> Int
    position t =
        let found = spansOf t
            chosen = case occ of
                First -> take 1 found
                Last -> take 1 (reverse found)
                Nth k -> if k < 0 then [] else take 1 (drop k found)
         in case chosen of
                [(offset, len)] -> case boundary of
                    AfterMatch -> offset + len
                    BeforeMatch -> offset
                _ -> T.length t

textLength :: Expr T.Text -> Expr Int
textLength = DataFrame.Functions.length

appendText :: Expr T.Text -> Expr T.Text -> Expr T.Text
appendText = lift2Builtin BConcat (<>) (Just "++") False 5

concatText :: [Expr T.Text] -> Expr T.Text
concatText [] = Lit T.empty
concatText parts = L.foldr1 appendText parts

toLower :: Expr T.Text -> Expr T.Text
toLower = liftBuiltin UToLower T.toLower Nothing

toUpper :: Expr T.Text -> Expr T.Text
toUpper = liftBuiltin UToUpper T.toUpper Nothing

toTitle :: Expr T.Text -> Expr T.Text
toTitle = liftBuiltin UToTitle T.toTitle Nothing

strip :: Expr T.Text -> Expr T.Text
strip = liftBuiltin UStrip T.strip Nothing

-- | Replace each run of whitespace with one space.
collapseSpaces :: Expr T.Text -> Expr T.Text
collapseSpaces = liftBuiltin UCollapseSpaces collapse Nothing
  where
    collapse = T.concat . map squash . T.groupBy (\x y -> Char.isSpace x == Char.isSpace y)
    squash run = if T.any Char.isSpace run then " " else run

-- | Keep only the digit characters.
digits :: Expr T.Text -> Expr T.Text
digits = liftBuiltin UDigits (T.filter Char.isDigit) Nothing

-- | Keep only the alphabetic characters.
letters :: Expr T.Text -> Expr T.Text
letters = liftBuiltin ULetters (T.filter Char.isAlpha) Nothing

-- | Letter runs become @a@, digit runs @9@; other repeats collapse too.
charShape :: Expr T.Text -> Expr T.Text
charShape = liftBuiltin UCharShape shapeOf Nothing
  where
    shapeOf = T.pack . foldr addClass [] . T.unpack
    addClass c rest =
        let cl = classOf c
         in if take 1 rest == [cl] then rest else cl : rest
    classOf c
        | Char.isAlpha c = 'a'
        | Char.isDigit c = '9'
        | otherwise = c

-- | Drop every occurrence of the given characters.
removeChars :: T.Text -> Expr T.Text -> Expr T.Text
removeChars cs = liftBuiltin (URemoveChars cs) (T.filter (P.not . dropped)) Nothing
  where
    dropped c = T.any (== c) cs

-- | Field @i@ of a split; empty text when out of range (total).
splitIndex :: T.Text -> Int -> Expr T.Text -> Expr T.Text
splitIndex sep i = liftBuiltin (USplitIndex sep i) field Nothing
  where
    field t
        | T.null sep || i < 0 = T.empty
        | otherwise =
            Maybe.fromMaybe T.empty (Maybe.listToMaybe (drop i (T.splitOn sep t)))

-- | Parse a signed integer, returning 'Nothing' when unparseable.
readIntMaybe :: Expr T.Text -> Expr (Maybe Int)
readIntMaybe = liftBuiltin UReadIntMaybe parseIntText Nothing

-- | Parse a signed integer, returning @def@ when unparseable.
readIntOr :: Int -> Expr T.Text -> Expr Int
readIntOr def =
    liftBuiltin (UReadIntOr def) (Maybe.fromMaybe def . parseIntText) Nothing

parseIntText :: T.Text -> Maybe Int
parseIntText t = case TR.signed TR.decimal (T.strip t) of
    Right (n, rest) | T.null rest -> Just n
    _ -> Nothing

-- | Reformat a date between strftime formats; unchanged when unparseable.
reformatDate :: T.Text -> T.Text -> Expr T.Text -> Expr T.Text
reformatDate from to = liftBuiltin (UReformatDate from to) reformat Nothing
  where
    reformat t = case parseTimeM True defaultTimeLocale (T.unpack from) (T.unpack t) of
        Just (day :: Day) -> T.pack (formatTime defaultTimeLocale (T.unpack to) day)
        Nothing -> t

-- | Parse a formatted number (currency, thousands, EU decimals, scientific).
parseNumber :: Expr T.Text -> Expr Double
parseNumber = liftBuiltin UParseNumber (Maybe.fromMaybe (0 / 0) . parseNumberText) Nothing

parseNumberText :: T.Text -> Maybe Double
parseNumberText raw =
    let s0 = T.strip raw
        (neg, s1) = case T.uncons s0 of
            Just ('-', rest) -> (True, T.stripStart rest)
            Just ('+', rest) -> (False, T.stripStart rest)
            _ -> (False, s0)
        s2 = T.dropWhile (\c -> c `elem` ("$€£¥₹ " :: String)) s1
        (neg2, s3) = case T.uncons s2 of
            Just ('-', rest) -> (P.not neg, T.stripStart rest)
            _ -> (neg, s2)
        -- Detect European decimal comma (e.g. "2.345,23292" or "12,5").
        hasComma = T.elem ',' s3
        hasDot = T.elem '.' s3
        euroStyle
            | hasComma && hasDot =
                let (_, afterComma) = T.breakOnEnd "," s3
                    (_, afterDot) = T.breakOnEnd "." s3
                 in T.length afterComma < T.length afterDot
            | hasComma =
                case T.splitOn "," s3 of
                    [_, frac] -> T.length frac /= 3
                    _ -> False
            | otherwise = False
        cleaned =
            if euroStyle
                then T.replace "," "." (T.filter (/= '.') s3)
                else T.filter (/= ',') s3
     in case TR.double cleaned of
            Right (v, rest)
                | T.null rest && P.not (isNaN v) && P.not (isInfinite v) ->
                    Just (if neg2 then negate v else v)
            _ -> Nothing

-- | Round a number to @offset + k * step@ ("floor", "ceil", or "nearest").
roundNumber :: Double -> Double -> T.Text -> Expr Double -> Expr Double
roundNumber off step mode =
    liftBuiltin (URoundNumber off step mode) (roundNumberVal off step mode) Nothing

roundNumberVal :: Double -> Double -> T.Text -> Double -> Double
roundNumberVal off step mode x
    | step <= 0 || isNaN x || isInfinite x = x
    | otherwise =
        let q = (x - off) / step
            r = case mode of
                "floor" -> off + step * fromIntegral (floor (q + 1e-12) :: Integer)
                "ceil" -> off + step * fromIntegral (ceiling (q - 1e-12) :: Integer)
                "next" -> off + step * fromIntegral ((floor (q + 1e-12) :: Integer) + 1)
                "next-1" -> off + step * fromIntegral ((floor (q + 1e-12) :: Integer) + 1) - 1.0
                _ ->
                    let k :: Integer
                        k =
                            if q >= 0
                                then floor (q + 0.5 + 1e-12)
                                else ceiling (q - 0.5 - 1e-12)
                     in off + step * fromIntegral k
         in if abs r < 1e-12 then 0.0 else r

-- | Format a number by a compact descriptor (scale, grouping, pad, decimals).
formatNumber :: T.Text -> Expr Double -> Expr T.Text
formatNumber desc = liftBuiltin (UFormatNumber desc) (formatNumberVal desc) Nothing

formatNumberVal :: T.Text -> Double -> T.Text
formatNumberVal desc0 x0
    | isNaN x0 || isInfinite x0 = T.pack (show x0)
    | otherwise =
        let (scalePow, desc1) = case T.stripPrefix "s" desc0 of
                Just r ->
                    let (numT, rest) = T.breakOn ":" r
                     in case TR.signed TR.decimal numT of
                            Right (k :: Int, remT)
                                | T.null remT -> (k, Maybe.fromMaybe rest (T.stripPrefix ":" rest))
                            _ -> (0, desc0)
                Nothing -> (0, desc0)
            x =
                let v = x0 * (10.0 ** fromIntegral scalePow) in if abs v < 1e-12 then 0.0 else v
            (grpMode, desc2)
                | Just r <- T.stripPrefix "eu:" desc1 = ("eu" :: T.Text, r)
                | Just r <- T.stripPrefix "in:" desc1 = ("in", r)
                | Just r <- T.stripPrefix ",:" desc1 = (",", r)
                | otherwise = ("", desc1)
            (padW, core) = case T.stripPrefix "z" desc2 of
                Just r ->
                    let (wT, rest) = T.breakOn ":" r
                     in case TR.decimal wT of
                            Right (w :: Int, remT)
                                | T.null remT -> (w, Maybe.fromMaybe rest (T.stripPrefix ":" rest))
                            _ -> (0, desc2)
                Nothing -> (0, desc2)
            neg = x < 0
            ax = abs x
            rawStr = case T.uncons core of
                Just ('f', dT) -> case TR.decimal dT of
                    Right (d :: Int, remT)
                        | T.null remT ->
                            T.pack (printf ("%." ++ show d ++ "f") ax)
                    _ -> T.pack (show ax)
                Just ('g', dT) -> case TR.decimal dT of
                    Right (d :: Int, remT)
                        | T.null remT ->
                            trimZeros (T.pack (printf ("%." ++ show d ++ "f") ax))
                    _ -> T.pack (show ax)
                Just ('m', dT) -> case TR.decimal dT of
                    Right (d :: Int, remT)
                        | T.null remT ->
                            let trimmed = trimZeros (T.pack (printf "%.7f" ax))
                                (ip, fp) = T.breakOn "." trimmed
                                frac = T.drop 1 fp
                                paddedFrac =
                                    if T.length frac >= d
                                        then frac
                                        else frac <> T.replicate (d - T.length frac) "0"
                             in if d <= 0 && T.null paddedFrac
                                    then ip
                                    else ip <> "." <> paddedFrac
                    _ -> T.pack (show ax)
                _ -> trimZeros (T.pack (printf "%.7f" ax))
            (intPart0, fracPart) = T.breakOn "." rawStr
            intPart1 =
                if padW > T.length intPart0
                    then T.replicate (padW - T.length intPart0) "0" <> intPart0
                    else intPart0
            intPart2 = case grpMode of
                "," -> groupThousands "," intPart1
                "eu" -> groupThousands "." intPart1
                "in" -> groupIndian intPart1
                _ -> intPart1
            fracFinal =
                if grpMode == "eu"
                    then T.replace "." "," fracPart
                    else fracPart
         in (if neg then "-" else "") <> intPart2 <> fracFinal
  where
    trimZeros t
        | T.elem '.' t =
            let t1 = T.dropWhileEnd (== '0') t
             in Maybe.fromMaybe t1 (T.stripSuffix "." t1)
        | otherwise = t
    groupThousands sep s =
        let revChunks = chunksOf 3 (T.reverse s)
         in T.intercalate sep (reverse (map T.reverse revChunks))
    groupIndian s
        | T.length s <= 3 = s
        | otherwise =
            let (hd, tl) = T.splitAt (T.length s - 3) s
                revPairs = chunksOf 2 (T.reverse hd)
             in T.intercalate "," (reverse (map T.reverse revPairs)) <> "," <> tl
    chunksOf k t
        | T.null t = []
        | otherwise = let (a, b) = T.splitAt k t in a : chunksOf k b

-- | Parse a date or time string into 'UTCTime' across common formats.
parseDateTime :: Expr T.Text -> Expr UTCTime
parseDateTime =
    Unary
        ( MkPartialUnaryOp
            (Maybe.fromMaybe (error "parseDateTime: unparseable") . parseDateTimeText)
            parseDateTimeText
            (Builtin UParseDateTime)
            Nothing
        )

parseDateTimeText :: T.Text -> Maybe UTCTime
parseDateTimeText raw =
    let s0 = T.strip raw
        sNorm = T.replace "--" "-" s0
        sStr = T.unpack sNorm
        tryFmt fmt = parseTimeM True defaultTimeLocale fmt sStr :: Maybe UTCTime
        tryDay fmt = do
            d <- parseTimeM True defaultTimeLocale fmt sStr :: Maybe Day
            pure (UTCTime d 0)
        tryCompactTime
            | T.all Char.isDigit s0 && (T.length s0 == 3 || T.length s0 == 4) =
                let (hT, mT) = T.splitAt (T.length s0 - 2) s0
                    h = read (T.unpack hT) :: Int
                    m = read (T.unpack mT) :: Int
                 in if h >= 0 && h <= 23 && m >= 0 && m <= 59
                        then Just (UTCTime (fromGregorian 1970 1 1) (fromIntegral (h * 3600 + m * 60)))
                        else Nothing
            | otherwise = Nothing
        dtFmts =
            [ "%Y-%m-%dT%H:%M:%SZ"
            , "%Y-%m-%dT%H:%M:%S"
            , "%Y-%m-%d %H:%M:%S"
            , "%Y-%m-%d %H:%M"
            , "%m/%d/%Y %H:%M:%S"
            , "%m/%d/%Y %H:%M"
            , "%d/%m/%Y %H:%M:%S"
            , "%d/%m/%Y %H:%M"
            , "%d-%b-%Y %H:%M:%S"
            , "%d-%b-%Y %H:%M"
            , "%b %d, %Y %H:%M:%S"
            , "%m/%d/%Y %I:%M:%S %p"
            , "%m/%d/%Y %I:%M %p"
            , "%H:%M:%S"
            , "%H:%M"
            , "%H.%M"
            , "%I:%M:%S%p"
            , "%I:%M%p"
            , "%I:%M %p"
            , "%I%p"
            , "%I %p"
            ]
        dayFmts =
            [ "%Y-%m-%d"
            , "%Y/%m/%d"
            , "%m/%d/%Y"
            , "%d/%m/%Y"
            , "%d.%m.%Y"
            , "%m.%d.%Y"
            , "%d-%m-%Y"
            , "%m-%d-%Y"
            , "%Y%m%d"
            , "%d %b %Y"
            , "%d %B %Y"
            , "%b %d %Y"
            , "%B %d %Y"
            , "%b %d, %Y"
            , "%B %d, %Y"
            , "%d-%b-%Y"
            , "%Y %j"
            , "%d/%m"
            , "%m/%d"
            ]
     in Maybe.listToMaybe
            (Maybe.mapMaybe tryFmt dtFmts ++ Maybe.mapMaybe tryDay dayFmts)
            <|> tryCompactTime

-- | Round a 'UTCTime' to @offsetSec + k * stepSec@ (floor/ceil/nearest).
roundDateTime :: Int -> Int -> T.Text -> Expr UTCTime -> Expr UTCTime
roundDateTime off step mode =
    liftBuiltin
        (URoundDateTime off step mode)
        (roundDateTimeVal off step mode)
        Nothing

roundDateTimeVal :: Int -> Int -> T.Text -> UTCTime -> UTCTime
roundDateTimeVal offSec stepSec mode t
    | stepSec <= 0 = t
    | otherwise =
        let secs = floor (utcTimeToPOSIXSeconds t) :: Integer
            off = fromIntegral offSec :: Integer
            step = fromIntegral stepSec :: Integer
            diff = secs - off
            res = case mode of
                "floor" -> off + (diff `P.div` step) * step
                "ceil" -> off + ((diff + step - 1) `P.div` step) * step
                "next" -> off + ((diff `P.div` step) + 1) * step
                "next-60" -> off + ((diff `P.div` step) + 1) * step - 60
                "next-1" -> off + ((diff `P.div` step) + 1) * step - 1
                _ -> off + ((diff + step `P.div` 2) `P.div` step) * step
         in posixSecondsToUTCTime (fromIntegral res)

-- | Format a 'UTCTime' with strftime specifiers (plus @%#W@ week-of-month).
formatDateTime :: T.Text -> Expr UTCTime -> Expr T.Text
formatDateTime fmt = liftBuiltin (UFormatDateTime fmt) (formatDateTimeVal fmt) Nothing

formatDateTimeVal :: T.Text -> UTCTime -> T.Text
formatDateTimeVal fmt t =
    let (_, _, dom) = toGregorian (utctDay t)
        wom = T.pack (show ((dom - 1) `P.div` 7 + 1))
        fmt1 = T.replace "%#W" wom fmt
     in T.pack (formatTime defaultTimeLocale (T.unpack fmt1) t)

listSum :: (Columnable a, Num a) => Expr [a] -> Expr a
listSum = liftBuiltin UListSum P.sum Nothing

-- | Maximum element, or 'Nothing' on an empty list.
listMaximumMaybe :: (Columnable a, Ord a) => Expr [a] -> Expr (Maybe a)
listMaximumMaybe =
    liftBuiltin
        UListMaximumMaybe
        (\xs -> if null xs then Nothing else Just (P.maximum xs))
        Nothing

-- | Maximum element, or @def@ on an empty list.
listMaximumOr :: (Columnable a, Ord a) => a -> Expr [a] -> Expr a
listMaximumOr def =
    liftBuiltin
        (UListMaximumOr (T.pack (show def)))
        (\xs -> if null xs then def else P.maximum xs)
        Nothing

listReverse :: (Columnable a) => Expr [a] -> Expr [a]
listReverse = liftBuiltin UListReverse reverse Nothing

-- | Drop duplicates, keeping first occurrences (O(n log n) when Ord holds).
listNub :: forall a. (Columnable a) => Expr [a] -> Expr [a]
listNub = liftBuiltin UListNub dedup Nothing
  where
    dedup = case ordDict @a of
        Just Dict -> ordNub S.empty
        Nothing -> L.nub
    ordNub _ [] = []
    ordNub seen (x : xs)
        | S.member x seen = ordNub seen xs
        | otherwise = x : ordNub (S.insert x seen) xs

listLength :: (Columnable a) => Expr [a] -> Expr Int
listLength = liftBuiltin UListLength P.length Nothing

-- | Keep the elements the predicate holds for.
listFilter :: (Columnable a) => (Expr a -> Expr Bool) -> Expr [a] -> Expr [a]
listFilter p = App (App (Prim (Builtin PFilter) filter) (lam p))

listMap ::
    (Columnable a, Columnable b) => (Expr a -> Expr b) -> Expr [a] -> Expr [b]
listMap f = App (App (Prim (Builtin PMap) map) (lam f))

-- | A left fold from a seed, so an empty list gives the seed.
listFold ::
    (Columnable a, Columnable b) =>
    (Expr b -> Expr a -> Expr b) -> Expr b -> Expr [a] -> Expr b
listFold f seed =
    App
        (App (App (Prim (Builtin PFoldl) L.foldl') (lam (lam . f))) seed)

-- | How many elements the predicate holds for.
listCount :: (Columnable a) => (Expr a -> Expr Bool) -> Expr [a] -> Expr Int
listCount p = listLength . listFilter p

-- | Flatten one level of nested lists (@[[a]] -> [a]@).
flatten :: (Columnable a) => Expr [[a]] -> Expr [a]
flatten = liftDecorated concat "flatten" Nothing

bind ::
    forall a b m.
    (Columnable a, Columnable (m a), Monad m, Columnable b, Columnable (m b)) =>
    (a -> m b) ->
    Expr (m a) ->
    Expr (m b)
bind f = Unary (MkUnaryOp (>>= f) (Anonymous "bind") Nothing)

-- | Window function: evaluate an expression partitioned by the given columns.
over :: (Columnable a) => [T.Text] -> Expr a -> Expr a
over = Over

-- | Single-pass stateful scan over a column (or partition inside 'over').
scan ::
    (Columnable a, Columnable b, Columnable acc) =>
    acc -> (acc -> b -> (acc, a)) -> Expr b -> Expr a
scan seed step = Scan (MealyScan (Anonymous "scanUdf") seed step)

-- | Cumulative sum across rows (or within each partition inside 'over').
cumSum :: (Num a, Columnable a) => Expr a -> Expr a
cumSum =
    Scan
        (MealyScan (Builtin SCumSum) 0 (\ !acc x -> let !s = acc + x in (s, s)))

-- | 0-based row position within a frame or @over keys rowNumber@ partition.
rowNumber :: Expr Int
rowNumber =
    Scan
        (MealyScan (Builtin SRowNumber) (0 :: Int) (\ !i _ -> (i + 1, i)))
        (Lit (0 :: Int))
