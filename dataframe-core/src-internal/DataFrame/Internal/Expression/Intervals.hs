{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveTraversable #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Canonical sorted, disjoint, non-adjacent interval sets for any 'Ord' type.
module DataFrame.Internal.Expression.Intervals (
    -- * Comparison kinds
    CmpOp (..),
    flipCmpOp,

    -- * Polymorphic interval algebra
    LowerBound (..),
    UpperBound (..),
    Interval (..),
    IntervalSet (..),
    emptyIntervals,
    fullIntervals,
    isEmptyIntervals,
    isFullIntervals,
    isValidInterval,
    fromRange,
    fromIntervals,
    fromCmpOp,
    unionIntervals,
    intersectIntervals,
    complementIntervals,
    normalizeDiscrete,
    inInterval,
    mkIntervalMatcher,
    isTotalOrdType,

    -- * Monomorphic interval values (for 'UnOpId' and e-graph nodes)
    IntervalVal (..),
    withIntervalType,
    intervalValFromCmp,
    intervalValUnion,
    intervalValIntersect,
    intervalValComplement,
    intervalValMember,
    intervalValIsEmpty,
    intervalValIsFull,
    intervalValIsTotalOrd,
    intervalValSingleCmp,
    toIntervalVal,
    fromIntervalVal,
    intervalValToInt,
) where

import Data.Bits (unsafeShiftR)
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Float (
    castDoubleToWord64,
    castFloatToWord32,
    castWord32ToFloat,
    castWord64ToDouble,
 )
import Type.Reflection (SomeTypeRep (..), Typeable, typeRep)

-- | Comparison operator tag shared by interval analysis and numeric kernels.
data CmpOp = CmpLt | CmpLeq | CmpGt | CmpGeq | CmpEq | CmpNeq
    deriving (Eq, Ord, Show)

flipCmpOp :: CmpOp -> CmpOp
flipCmpOp c = case c of
    CmpEq -> CmpEq
    CmpNeq -> CmpNeq
    CmpLt -> CmpGt
    CmpLeq -> CmpGeq
    CmpGt -> CmpLt
    CmpGeq -> CmpLeq

-- | Lower endpoint of an interval.
data LowerBound a
    = NegInf
    | LoIncl !a
    | LoExcl !a
    deriving (Eq, Show, Functor, Foldable, Traversable)

instance (Ord a) => Ord (LowerBound a) where
    compare NegInf NegInf = EQ
    compare NegInf _ = LT
    compare _ NegInf = GT
    compare (LoIncl a) (LoIncl b) = compare a b
    compare (LoExcl a) (LoExcl b) = compare a b
    compare (LoIncl a) (LoExcl b) = case compare a b of
        EQ -> LT
        o -> o
    compare (LoExcl a) (LoIncl b) = case compare a b of
        EQ -> GT
        o -> o

-- | Upper endpoint of an interval.
data UpperBound a
    = UpExcl !a
    | UpIncl !a
    | PosInf
    deriving (Eq, Show, Functor, Foldable, Traversable)

instance (Ord a) => Ord (UpperBound a) where
    compare PosInf PosInf = EQ
    compare PosInf _ = GT
    compare _ PosInf = LT
    compare (UpExcl a) (UpExcl b) = compare a b
    compare (UpIncl a) (UpIncl b) = compare a b
    compare (UpExcl a) (UpIncl b) = case compare a b of
        EQ -> LT
        o -> o
    compare (UpIncl a) (UpExcl b) = case compare a b of
        EQ -> GT
        o -> o

-- | A single non-empty interval with open/closed or unbounded endpoints.
data Interval a = Interval !(LowerBound a) !(UpperBound a)
    deriving (Eq, Ord, Show, Functor, Foldable, Traversable)

-- | Canonical sorted, non-empty, disjoint, non-touching intervals.
newtype IntervalSet a = IntervalSet {unIntervals :: [Interval a]}
    deriving (Eq, Ord, Show, Functor, Foldable, Traversable)

emptyIntervals :: IntervalSet a
emptyIntervals = IntervalSet []

fullIntervals :: IntervalSet a
fullIntervals = IntervalSet [Interval NegInf PosInf]

isEmptyIntervals :: IntervalSet a -> Bool
isEmptyIntervals (IntervalSet []) = True
isEmptyIntervals _ = False

isFullIntervals :: IntervalSet a -> Bool
isFullIntervals (IntervalSet [Interval NegInf PosInf]) = True
isFullIntervals _ = False

isValidInterval :: (Ord a) => Interval a -> Bool
isValidInterval (Interval NegInf _) = True
isValidInterval (Interval _ PosInf) = True
isValidInterval (Interval (LoIncl a) (UpIncl b)) = a <= b
isValidInterval (Interval (LoIncl a) (UpExcl b)) = a < b
isValidInterval (Interval (LoExcl a) (UpIncl b)) = a < b
isValidInterval (Interval (LoExcl a) (UpExcl b)) = a < b

fromRange :: (Ord a) => a -> a -> IntervalSet a
fromRange lo hi
    | lo > hi = emptyIntervals
    | otherwise = IntervalSet [Interval (LoIncl lo) (UpIncl hi)]

fromIntervals :: (Ord a) => [Interval a] -> IntervalSet a
fromIntervals ivs =
    IntervalSet $ mergeSorted $ L.sort $ filter isValidInterval ivs

-- | Whether two sorted intervals (with @lo1 <= lo2@) overlap or touch.
overlapsOrTouches :: (Ord a) => UpperBound a -> LowerBound a -> Bool
overlapsOrTouches PosInf _ = True
overlapsOrTouches _ NegInf = True
overlapsOrTouches (UpIncl b) (LoIncl c) = c <= b
overlapsOrTouches (UpIncl b) (LoExcl c) = c <= b
overlapsOrTouches (UpExcl b) (LoIncl c) = c <= b
overlapsOrTouches (UpExcl b) (LoExcl c) = c < b

mergeSorted :: (Ord a) => [Interval a] -> [Interval a]
mergeSorted [] = []
mergeSorted (Interval lo0 hi0 : rest) = go lo0 hi0 rest
  where
    go lo hi [] = [Interval lo hi]
    go lo hi (Interval a b : xs)
        | overlapsOrTouches hi a = go lo (max hi b) xs
        | otherwise = Interval lo hi : go a b xs

-- | Interval set for @x <cmp> k@.
fromCmpOp :: (Ord a) => CmpOp -> a -> IntervalSet a
fromCmpOp cmp k = case cmp of
    CmpEq -> IntervalSet [Interval (LoIncl k) (UpIncl k)]
    CmpNeq -> IntervalSet [Interval NegInf (UpExcl k), Interval (LoExcl k) PosInf]
    CmpLt -> IntervalSet [Interval NegInf (UpExcl k)]
    CmpLeq -> IntervalSet [Interval NegInf (UpIncl k)]
    CmpGt -> IntervalSet [Interval (LoExcl k) PosInf]
    CmpGeq -> IntervalSet [Interval (LoIncl k) PosInf]

unionIntervals :: (Ord a) => IntervalSet a -> IntervalSet a -> IntervalSet a
unionIntervals (IntervalSet xs) (IntervalSet ys) =
    IntervalSet (mergeSorted (mergeOrdered xs ys))
  where
    mergeOrdered [] bs = bs
    mergeOrdered as [] = as
    mergeOrdered (a : as) (b : bs)
        | a <= b = a : mergeOrdered as (b : bs)
        | otherwise = b : mergeOrdered (a : as) bs

intersectIntervals :: (Ord a) => IntervalSet a -> IntervalSet a -> IntervalSet a
intersectIntervals (IntervalSet xs0) (IntervalSet ys0) =
    IntervalSet (go xs0 ys0)
  where
    go [] _ = []
    go _ [] = []
    go (Interval a b : xs) (Interval c d : ys) =
        let iv = Interval (max a c) (min b d)
            rest
                | b < d = go xs (Interval c d : ys)
                | d < b = go (Interval a b : xs) ys
                | otherwise = go xs ys
         in if isValidInterval iv then iv : rest else rest

complementIntervals :: (Ord a) => IntervalSet a -> IntervalSet a
complementIntervals (IntervalSet rs) = IntervalSet (go NegInf rs)
  where
    go cur [] = [Interval cur PosInf]
    go cur (Interval lo hi : rest) =
        let prefix = case lo of
                NegInf -> []
                LoIncl a ->
                    let iv = Interval cur (UpExcl a)
                     in [iv | isValidInterval iv]
                LoExcl a ->
                    let iv = Interval cur (UpIncl a)
                     in [iv | isValidInterval iv]
         in case hi of
                PosInf -> prefix
                UpIncl b -> prefix ++ go (LoExcl b) rest
                UpExcl b -> prefix ++ go (LoIncl b) rest

-- | Tighten open bounds and merge adjacent integer intervals (e.g. @[1,5] U
normalizeDiscrete ::
    forall a. (Typeable a, Ord a) => IntervalSet a -> IntervalSet a
normalizeDiscrete iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) = tightenBounded iset
    | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) =
        tightenUnbounded iset
    | otherwise = iset
  where
    tightenBounded ::
        forall n. (Ord n, Enum n, Bounded n) => IntervalSet n -> IntervalSet n
    tightenBounded (IntervalSet ivs) =
        IntervalSet $ mergeAdj $ concatMap (filter isValidInterval . closeOne) ivs
      where
        closeOne (Interval lo hi) = case (closeLo lo, closeHi hi) of
            (Just lo', Just hi') -> [Interval lo' hi']
            _ -> []
        closeLo NegInf = Just NegInf
        closeLo (LoIncl a) = Just (if a == minBound then NegInf else LoIncl a)
        closeLo (LoExcl a)
            | a == maxBound = Nothing
            | otherwise = Just (LoIncl (succ a))
        closeHi PosInf = Just PosInf
        closeHi (UpIncl b) = Just (if b == maxBound then PosInf else UpIncl b)
        closeHi (UpExcl b)
            | b == minBound = Nothing
            | otherwise = Just (UpIncl (pred b))
        mergeAdj [] = []
        mergeAdj (Interval lo0 hi0 : rest) = go lo0 hi0 rest
          where
            go lo hi [] = [Interval lo hi]
            go lo hi (Interval a b : xs)
                | adjOrOverlap hi a = go lo (max hi b) xs
                | otherwise = Interval lo hi : go a b xs
            adjOrOverlap PosInf _ = True
            adjOrOverlap _ NegInf = True
            adjOrOverlap (UpIncl b) (LoIncl c) = c <= b || (b < maxBound && c == succ b)
            adjOrOverlap hi a = overlapsOrTouches hi a

    tightenUnbounded :: IntervalSet Integer -> IntervalSet Integer
    tightenUnbounded (IntervalSet ivs) =
        IntervalSet $ mergeAdj $ filter isValidInterval (map closeOne ivs)
      where
        closeOne (Interval lo hi) = Interval (closeLo lo) (closeHi hi)
        closeLo (LoExcl a) = LoIncl (a + 1)
        closeLo x = x
        closeHi (UpExcl b) = UpIncl (b - 1)
        closeHi x = x
        mergeAdj [] = []
        mergeAdj (Interval lo0 hi0 : rest) = go lo0 hi0 rest
          where
            go lo hi [] = [Interval lo hi]
            go lo hi (Interval a b : xs)
                | adjOrOverlap hi a = go lo (max hi b) xs
                | otherwise = Interval lo hi : go a b xs
            adjOrOverlap (UpIncl b) (LoIncl c) = c <= b + 1
            adjOrOverlap hi a = overlapsOrTouches hi a

-- | True if @x@ satisfies the lower bound (returns False for NaN unless
aboveLo :: (Ord a) => LowerBound a -> a -> Bool
aboveLo NegInf _ = True
aboveLo (LoIncl a) x = x >= a
aboveLo (LoExcl a) x = x > a
{-# INLINE aboveLo #-}

-- | True if @x@ satisfies the upper bound (returns False for NaN unless
belowHi :: (Ord a) => UpperBound a -> a -> Bool
belowHi PosInf _ = True
belowHi (UpIncl b) x = x <= b
belowHi (UpExcl b) x = x < b
{-# INLINE belowHi #-}

-- | Membership test for a single interval. Note: caller handles NaN on
inInterval :: (Ord a) => Interval a -> a -> Bool
inInterval (Interval lo hi) x = aboveLo lo x && belowHi hi x
{-# INLINE inInterval #-}

-- | Build an @O(log m)@ matcher for an 'IntervalSet'. When @isTotalOrd@ is
mkIntervalMatcher :: (Ord a) => Bool -> IntervalSet a -> (a -> Bool)
mkIntervalMatcher isTotal (IntervalSet ivs) = case ivs of
    [] -> const False
    [Interval NegInf PosInf]
        | isTotal -> const True
        | otherwise -> \x -> x == x
    [iv] -> inInterval iv
    [iv1, iv2] -> \x -> inInterval iv1 x || inInterval iv2 x
    _ ->
        let !vec = V.fromList ivs
            !lastIdx = V.length vec - 1
         in \x ->
                not (not isTotal && x /= x) && bsearch vec 0 lastIdx x
  where
    bsearch !vec !lo !hi !x
        | lo > hi = False
        | otherwise =
            let !mid = (lo + hi) `unsafeShiftR` 1
                !(Interval a b) = V.unsafeIndex vec mid
             in if not (aboveLo a x)
                    then bsearch vec lo (mid - 1) x
                    else
                        belowHi b x || bsearch vec (mid + 1) hi x

-- | False for 'Double' and 'Float' (where @NaN@ breaks total order).
isTotalOrdType :: forall a. (Typeable a) => Bool
isTotalOrdType =
    case ( testEquality (typeRep @a) (typeRep @Double)
         , testEquality (typeRep @a) (typeRep @Float)
         ) of
        (Just Refl, _) -> False
        (_, Just Refl) -> False
        _ -> True

-- | Monomorphic value carrier for 'UnOpId' ('UInIntervals') and e-graph
data IntervalVal
    = IVInt !Int
    | IVInt8 !Int8
    | IVInt16 !Int16
    | IVInt32 !Int32
    | IVInt64 !Int64
    | IVInteger !Integer
    | IVWord !Word
    | IVWord8 !Word8
    | IVWord16 !Word16
    | IVWord32 !Word32
    | IVWord64 !Word64
    | IVDouble !Word64
    | IVFloat !Word32
    | IVChar !Char
    | IVText !T.Text
    deriving (Eq, Ord, Show)

-- | Single dispatch point from a 'SomeTypeRep' to its concrete @(Typeable a
withIntervalType ::
    SomeTypeRep ->
    (forall a. (Typeable a, Ord a) => Proxy a -> r) ->
    Maybe r
withIntervalType tr k
    | tr == SomeTypeRep (typeRep @Int) = Just (k (Proxy @Int))
    | tr == SomeTypeRep (typeRep @Int8) = Just (k (Proxy @Int8))
    | tr == SomeTypeRep (typeRep @Int16) = Just (k (Proxy @Int16))
    | tr == SomeTypeRep (typeRep @Int32) = Just (k (Proxy @Int32))
    | tr == SomeTypeRep (typeRep @Int64) = Just (k (Proxy @Int64))
    | tr == SomeTypeRep (typeRep @Integer) = Just (k (Proxy @Integer))
    | tr == SomeTypeRep (typeRep @Word) = Just (k (Proxy @Word))
    | tr == SomeTypeRep (typeRep @Word8) = Just (k (Proxy @Word8))
    | tr == SomeTypeRep (typeRep @Word16) = Just (k (Proxy @Word16))
    | tr == SomeTypeRep (typeRep @Word32) = Just (k (Proxy @Word32))
    | tr == SomeTypeRep (typeRep @Word64) = Just (k (Proxy @Word64))
    | tr == SomeTypeRep (typeRep @Double) = Just (k (Proxy @Double))
    | tr == SomeTypeRep (typeRep @Float) = Just (k (Proxy @Float))
    | tr == SomeTypeRep (typeRep @Char) = Just (k (Proxy @Char))
    | tr == SomeTypeRep (typeRep @T.Text) = Just (k (Proxy @T.Text))
    | otherwise = Nothing

toIntervalVal :: forall a. (Typeable a) => a -> Maybe IntervalVal
toIntervalVal v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = Just (IVInt v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) = Just (IVInt8 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) = Just (IVInt16 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) = Just (IVInt32 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) = Just (IVInt64 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) = Just (IVInteger v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word) = Just (IVWord v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) = Just (IVWord8 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) = Just (IVWord16 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) = Just (IVWord32 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) = Just (IVWord64 v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        if isNaN v
            then Nothing
            else Just (IVDouble (castDoubleToWord64 (if v == 0 then 0 else v)))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Float) =
        if isNaN v
            then Nothing
            else Just (IVFloat (castFloatToWord32 (if v == 0 then 0 else v)))
    | Just Refl <- testEquality (typeRep @a) (typeRep @Char) = Just (IVChar v)
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = Just (IVText v)
    | otherwise = Nothing

fromIntervalVal :: forall a. (Typeable a) => IntervalVal -> Maybe a
fromIntervalVal iv = case iv of
    IVInt x -> (\Refl -> x) <$> testEquality (typeRep @Int) (typeRep @a)
    IVInt8 x -> (\Refl -> x) <$> testEquality (typeRep @Int8) (typeRep @a)
    IVInt16 x -> (\Refl -> x) <$> testEquality (typeRep @Int16) (typeRep @a)
    IVInt32 x -> (\Refl -> x) <$> testEquality (typeRep @Int32) (typeRep @a)
    IVInt64 x -> (\Refl -> x) <$> testEquality (typeRep @Int64) (typeRep @a)
    IVInteger x -> (\Refl -> x) <$> testEquality (typeRep @Integer) (typeRep @a)
    IVWord x -> (\Refl -> x) <$> testEquality (typeRep @Word) (typeRep @a)
    IVWord8 x -> (\Refl -> x) <$> testEquality (typeRep @Word8) (typeRep @a)
    IVWord16 x -> (\Refl -> x) <$> testEquality (typeRep @Word16) (typeRep @a)
    IVWord32 x -> (\Refl -> x) <$> testEquality (typeRep @Word32) (typeRep @a)
    IVWord64 x -> (\Refl -> x) <$> testEquality (typeRep @Word64) (typeRep @a)
    IVDouble w ->
        (\Refl -> castWord64ToDouble w) <$> testEquality (typeRep @Double) (typeRep @a)
    IVFloat w ->
        (\Refl -> castWord32ToFloat w) <$> testEquality (typeRep @Float) (typeRep @a)
    IVChar x -> (\Refl -> x) <$> testEquality (typeRep @Char) (typeRep @a)
    IVText x -> (\Refl -> x) <$> testEquality (typeRep @T.Text) (typeRep @a)

-- | Extract an 'Int' from integer 'IntervalVal's (used by Parquet row-group
intervalValToInt :: IntervalVal -> Maybe Int
intervalValToInt (IVInt x) = Just x
intervalValToInt (IVInt32 x) = Just (fromIntegral x)
intervalValToInt (IVInt64 x) = Just (fromIntegral x)
intervalValToInt _ = Nothing

intervalValIsTotalOrd :: SomeTypeRep -> Bool
intervalValIsTotalOrd tr =
    tr /= SomeTypeRep (typeRep @Double) && tr /= SomeTypeRep (typeRep @Float)

intervalValIsEmpty :: [Interval IntervalVal] -> Bool
intervalValIsEmpty [] = True
intervalValIsEmpty _ = False

intervalValIsFull :: [Interval IntervalVal] -> Bool
intervalValIsFull [Interval NegInf PosInf] = True
intervalValIsFull _ = False

-- | If an interval list represents a single comparison @x <cmp> k@, return
intervalValSingleCmp ::
    Bool -> [Interval IntervalVal] -> Maybe (CmpOp, IntervalVal)
intervalValSingleCmp _ [Interval (LoIncl a) (UpIncl b)] | a == b = Just (CmpEq, a)
intervalValSingleCmp _ [Interval (LoIncl a) PosInf] = Just (CmpGeq, a)
intervalValSingleCmp _ [Interval (LoExcl a) PosInf] = Just (CmpGt, a)
intervalValSingleCmp _ [Interval NegInf (UpIncl b)] = Just (CmpLeq, b)
intervalValSingleCmp _ [Interval NegInf (UpExcl b)] = Just (CmpLt, b)
intervalValSingleCmp True [Interval NegInf (UpExcl a), Interval (LoExcl b) PosInf]
    | a == b = Just (CmpNeq, a)
intervalValSingleCmp _ _ = Nothing

-- | Build canonical intervals for @x <cmp> k@ (rejecting NaN and float @/=@).
intervalValFromCmp ::
    SomeTypeRep -> CmpOp -> IntervalVal -> Maybe [Interval IntervalVal]
intervalValFromCmp tr cmp iv
    | not (intervalValIsTotalOrd tr) && cmp == CmpNeq = Nothing
    | otherwise = joinMaybe $ withIntervalType tr $ \(_ :: Proxy a) -> do
        x <- fromIntervalVal @a iv
        if not (isTotalOrdType @a) && x /= x
            then Nothing
            else
                traverse
                    (traverse toIntervalVal)
                    (unIntervals (normalizeDiscrete (fromCmpOp cmp x)))

liftBinIV ::
    (forall a. (Ord a) => IntervalSet a -> IntervalSet a -> IntervalSet a) ->
    SomeTypeRep ->
    [Interval IntervalVal] ->
    [Interval IntervalVal] ->
    Maybe [Interval IntervalVal]
liftBinIV f tr xs ys = joinMaybe $ withIntervalType tr $ \(_ :: Proxy a) -> do
    xs' <- traverse (traverse (fromIntervalVal @a)) xs
    ys' <- traverse (traverse (fromIntervalVal @a)) ys
    let res = unIntervals (normalizeDiscrete (f (IntervalSet xs') (IntervalSet ys')))
    traverse (traverse toIntervalVal) res

intervalValUnion ::
    SomeTypeRep ->
    [Interval IntervalVal] ->
    [Interval IntervalVal] ->
    Maybe [Interval IntervalVal]
intervalValUnion = liftBinIV unionIntervals

intervalValIntersect ::
    SomeTypeRep ->
    [Interval IntervalVal] ->
    [Interval IntervalVal] ->
    Maybe [Interval IntervalVal]
intervalValIntersect = liftBinIV intersectIntervals

intervalValComplement ::
    SomeTypeRep ->
    [Interval IntervalVal] ->
    Maybe [Interval IntervalVal]
intervalValComplement tr xs
    | not (intervalValIsTotalOrd tr) = Nothing
    | otherwise = joinMaybe $ withIntervalType tr $ \(_ :: Proxy a) -> do
        xs' <- traverse (traverse (fromIntervalVal @a)) xs
        let res = unIntervals (normalizeDiscrete (complementIntervals (IntervalSet xs')))
        traverse (traverse toIntervalVal) res

intervalValMember ::
    SomeTypeRep -> [Interval IntervalVal] -> IntervalVal -> Maybe Bool
intervalValMember tr xs v = joinMaybe $ withIntervalType tr $ \(_ :: Proxy a) -> do
    xs' <- traverse (traverse (fromIntervalVal @a)) xs
    x <- fromIntervalVal @a v
    pure (mkIntervalMatcher (isTotalOrdType @a) (IntervalSet xs') x)

joinMaybe :: Maybe (Maybe a) -> Maybe a
joinMaybe (Just x) = x
joinMaybe Nothing = Nothing
