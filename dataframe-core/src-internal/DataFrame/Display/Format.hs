{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Pure value formatters for table display.
module DataFrame.Display.Format (
    FloatFormat (..),
    IntFormat (..),
    CellFormatter (..),
    ColumnFormatter (..),
    formatDouble,
    formatInteger,
    addThousandsSep,
    bestRational,
    tryApplyCellFormatter,
    tryApplyColumnFormatter,
) where

import Data.Char (isDigit)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Ratio ((%))
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word16, Word32, Word64, Word8)
import Numeric (showEFloat, showFFloat)
import Type.Reflection (Typeable, typeRep)

-- | How floating-point ('Double' / 'Float') values are rendered in tables.
data FloatFormat
    = -- | Standard Haskell 'show'.
      DefaultFloat
    | -- | Fixed number of decimal places, e.g. @Fixed 2@ renders @3.14@.
      Fixed Int
    | -- | Scientific notation with @n@ decimal digits, e.g. @3.14e0@.
      Scientific Int
    | -- | Significant figures (like @%.ng@), e.g. @3.142@.
      Significant Int
    | -- | Multiply by 100 and append @%@ with @n@ decimal places, e.g. @12.5%@.
      Percent Int
    | -- | Improper fraction with denominator capped at @maxDen@, e.g. @7/4@.
      Fraction Int
    | -- | Mixed fraction with denominator capped at @maxDen@, e.g. @1 3/4@.
      MixedFraction Int
    | -- | Insert a thousands separator into another 'FloatFormat'.
      WithThousands Char FloatFormat
    | -- | Arbitrary custom formatter.
      CustomFloat (Double -> T.Text)

-- | How integral ('Int', 'Integer', 'Word', ...) values are rendered in tables.
data IntFormat
    = -- | Standard Haskell 'show'.
      DefaultInt
    | -- | Insert a thousands separator, e.g. @1,234,567@.
      IntThousands Char
    | -- | Arbitrary custom formatter.
      CustomInt (Integer -> T.Text)

-- | Type-indexed cell formatter for an arbitrary 'Typeable' value type.
data CellFormatter where
    CellFormatter :: (Typeable a) => (a -> T.Text) -> CellFormatter

-- | Per-column formatter override: either a typed function or a numeric format.
data ColumnFormatter
    = TypedFormatter CellFormatter
    | ColFloatFormatter FloatFormat
    | ColIntFormatter IntFormat

-- | Try to apply a 'CellFormatter' to a value of type @a@.
tryApplyCellFormatter ::
    forall a. (Typeable a) => CellFormatter -> a -> Maybe T.Text
tryApplyCellFormatter (CellFormatter (f :: b -> T.Text)) x =
    case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> Just (f x)
        Nothing -> Nothing

-- | Try to apply a 'ColumnFormatter' to a value of type @a@.
tryApplyColumnFormatter ::
    forall a. (Typeable a) => ColumnFormatter -> a -> Maybe T.Text
tryApplyColumnFormatter (TypedFormatter cf) x = tryApplyCellFormatter cf x
tryApplyColumnFormatter (ColFloatFormatter ff) x = tryFormatFloat ff x
tryApplyColumnFormatter (ColIntFormatter intFmt) x = tryFormatIntegral intFmt x

tryFormatFloat :: forall a. (Typeable a) => FloatFormat -> a -> Maybe T.Text
tryFormatFloat ff x
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just (formatDouble ff x)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Float) =
        Just (formatDouble ff (realToFrac x))
    | otherwise = Nothing

tryFormatIntegral :: forall a. (Typeable a) => IntFormat -> a -> Maybe T.Text
tryFormatIntegral fmt x
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) =
        Just (formatInteger fmt x)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) =
        Just (formatInteger fmt (toInteger x))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) =
        Just (formatInteger fmt (toInteger x))
    | otherwise = Nothing

-- | Format a 'Double' according to a 'FloatFormat'.
formatDouble :: FloatFormat -> Double -> T.Text
formatDouble (CustomFloat f) x = f x
formatDouble fmt x
    | isNaN x = "NaN"
    | isInfinite x = if x < 0 then "-Infinity" else "Infinity"
    | otherwise = formatFiniteDouble fmt (if x == 0 then 0 else x)

formatFiniteDouble :: FloatFormat -> Double -> T.Text
formatFiniteDouble DefaultFloat x = T.pack (show x)
formatFiniteDouble (Fixed n) x = T.pack (showFFloat (Just (max 0 n)) x "")
formatFiniteDouble (Scientific n) x = T.pack (showEFloat (Just (max 0 n)) x "")
formatFiniteDouble (Significant n) x = formatSignificant (max 1 n) x
formatFiniteDouble (Percent n) x = T.pack (showFFloat (Just (max 0 n)) (x * 100) "%")
formatFiniteDouble (Fraction maxDen) x = formatFraction maxDen x
formatFiniteDouble (MixedFraction maxDen) x = formatMixedFraction maxDen x
formatFiniteDouble (WithThousands sep inner) x =
    insertThousandsInNumber sep (formatDouble inner x)
formatFiniteDouble (CustomFloat f) x = f x

-- | Format an 'Integer' according to an 'IntFormat'.
formatInteger :: IntFormat -> Integer -> T.Text
formatInteger DefaultInt n = T.pack (show n)
formatInteger (IntThousands sep) n = addThousandsSep sep (T.pack (show n))
formatInteger (CustomInt f) n = f n

-- | Insert a thousands separator into a signed decimal integer string.
addThousandsSep :: Char -> T.Text -> T.Text
addThousandsSep sep t =
    case T.uncons t of
        Just ('-', rest) -> T.cons '-' (groupDigits sep rest)
        _ -> groupDigits sep t

groupDigits :: Char -> T.Text -> T.Text
groupDigits sep digits
    | T.length digits <= 3 = digits
    | otherwise =
        let revChunks = T.chunksOf 3 (T.reverse digits)
         in T.reverse (T.intercalate (T.singleton sep) revChunks)

-- | Insert a thousands separator into the integer part of a formatted number.
insertThousandsInNumber :: Char -> T.Text -> T.Text
insertThousandsInNumber sep t =
    let (sign, unsigned) = case T.uncons t of
            Just ('-', rest) -> ("-", rest)
            _ -> ("", t)
        (intPart, suffix) = T.span isDigit unsigned
     in if T.null intPart
            then t
            else sign <> groupDigits sep intPart <> suffix

-- | Format a finite non-NaN Double to @n@ significant digits (@%.ng@-style).
formatSignificant :: Int -> Double -> T.Text
formatSignificant n x
    | x == 0 = "0"
    | otherwise =
        let e = floor (logBase 10 (abs x)) :: Int
         in if e >= -4 && e < n
                then
                    let dec = max 0 (n - 1 - e)
                        raw = T.pack (showFFloat (Just dec) x "")
                     in stripTrailingZeros raw
                else
                    let raw = T.pack (showEFloat (Just (max 0 (n - 1))) x "")
                     in case T.breakOn "e" raw of
                            (mant, expo) -> stripTrailingZeros mant <> expo

stripTrailingZeros :: T.Text -> T.Text
stripTrailingZeros t
    | not ("." `T.isInfixOf` t) = t
    | otherwise =
        let trimmed = T.dropWhileEnd (== '0') t
         in fromMaybe' trimmed (T.stripSuffix "." trimmed)
  where
    fromMaybe' def Nothing = def
    fromMaybe' _ (Just v) = v

-- | Best rational @(num, den)@ with @den <= maxDen@ via continued fractions.
bestRational :: Int -> Double -> (Integer, Integer)
bestRational maxD x0
    | maxD <= 1 = (round x0, 1)
    | x0 < 0 = let (n, d) = bestRational maxD (negate x0) in (negate n, d)
    | otherwise = go (toRational x0) 0 1 1 0
  where
    maxDen = toInteger maxD
    orig = toRational x0
    go r pPrev qPrev pCurr qCurr =
        let a = floor r :: Integer
            pNext = a * pCurr + pPrev
            qNext = a * qCurr + qPrev
         in if qNext > maxDen
                then
                    let k = (maxDen - qPrev) `div` qCurr
                        pSemi = k * pCurr + pPrev
                        qSemi = k * qCurr + qPrev
                        errCurr = abs (orig - (pCurr % qCurr))
                        errSemi = abs (orig - (pSemi % qSemi))
                     in if k > 0 && errSemi < errCurr
                            then (pSemi, qSemi)
                            else (pCurr, qCurr)
                else
                    let remR = r - fromInteger a
                     in if remR == 0
                            then (pNext, qNext)
                            else go (1 / remR) pCurr qCurr pNext qNext

formatFraction :: Int -> Double -> T.Text
formatFraction maxDen x =
    let (n, d) = bestRational maxDen x
     in if d == 1
            then T.pack (show n)
            else T.pack (show n) <> "/" <> T.pack (show d)

formatMixedFraction :: Int -> Double -> T.Text
formatMixedFraction maxDen x =
    let (n, d) = bestRational maxDen x
        sign = if n < 0 then "-" else ""
        (w, remN) = quotRem (abs n) d
     in if remN == 0
            then sign <> T.pack (show w)
            else
                if w == 0
                    then sign <> T.pack (show remN) <> "/" <> T.pack (show d)
                    else
                        sign
                            <> T.pack (show w)
                            <> " "
                            <> T.pack (show remN)
                            <> "/"
                            <> T.pack (show d)
