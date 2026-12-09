{-# LANGUAGE DeriveFoldable #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE DeriveTraversable #-}

-- | An inclusive-or ('These') datatype, lawful @base@ instances, and common
-- combinators.
--
-- Adapted from the @these@ library on Hackage
-- (<https://hackage.haskell.org/package/these>, BSD-3-Clause) to keep
-- @dataframe-core@'s dependency footprint minimal.
module DataFrame.These (
    -- * Type
    These (..),

    -- * Eliminators and coalescing
    these,
    fromThese,
    mergeThese,
    mergeTheseWith,

    -- * Predicates
    isThis,
    isThat,
    isThese,

    -- * Projections
    justThis,
    justThat,
    justThese,
    justHere,
    justThere,

    -- * Partitioning and filtering
    partitionThese,
    partitionHereThere,
    catThis,
    catThat,
    catThese,
    catHere,
    catThere,

    -- * Transformations
    swapThese,
    mapThis,
    mapThat,
    mapHere,
    mapThere,
) where

import Data.Bifoldable (Bifoldable (..))
import Data.Bifunctor (Bifunctor (..))
import Data.Bitraversable (Bitraversable (..))
import Data.Maybe (mapMaybe)

-- | The 'These' type represents values with two non-exclusive possibilities:
-- a value of type @a@, a value of type @b@, or both.
data These a b
    = This a
    | That b
    | These a b
    deriving (Eq, Ord, Show, Read, Functor, Foldable, Traversable)

instance (Semigroup a, Semigroup b) => Semigroup (These a b) where
    This a <> This b = This (a <> b)
    This a <> That b = These a b
    This a <> These b c = These (a <> b) c
    That a <> This b = These b a
    That a <> That b = That (a <> b)
    That a <> These b c = These b (a <> c)
    These a b <> This c = These (a <> c) b
    These a b <> That c = These a (b <> c)
    These a b <> These c d = These (a <> c) (b <> d)

instance (Semigroup a) => Applicative (These a) where
    pure = That
    This a <*> _ = This a
    That _ <*> This b = This b
    That f <*> That x = That (f x)
    That f <*> These b x = These b (f x)
    These a _ <*> This b = This (a <> b)
    These a f <*> That x = These a (f x)
    These a f <*> These b x = These (a <> b) (f x)

instance (Semigroup a) => Monad (These a) where
    return = pure
    This a >>= _ = This a
    That x >>= k = k x
    These a x >>= k = case k x of
        This b -> This (a <> b)
        That y -> These a y
        These b y -> These (a <> b) y

instance Bifunctor These where
    bimap f _ (This a) = This (f a)
    bimap _ g (That b) = That (g b)
    bimap f g (These a b) = These (f a) (g b)

instance Bifoldable These where
    bifold = these id id (<>)
    bifoldMap f _ (This a) = f a
    bifoldMap _ g (That b) = g b
    bifoldMap f g (These a b) = f a <> g b
    bifoldr f _ z (This a) = f a z
    bifoldr _ g z (That b) = g b z
    bifoldr f g z (These a b) = f a (g b z)
    bifoldl f _ z (This a) = f z a
    bifoldl _ g z (That b) = g z b
    bifoldl f g z (These a b) = g (f z a) b

instance Bitraversable These where
    bitraverse f _ (This a) = This <$> f a
    bitraverse _ g (That b) = That <$> g b
    bitraverse f g (These a b) = These <$> f a <*> g b

-- * Eliminators and coalescing

-- | Case analysis for the 'These' type.
these :: (a -> c) -> (b -> c) -> (a -> b -> c) -> These a b -> c
these l _ _ (This a) = l a
these _ r _ (That b) = r b
these _ _ lr (These a b) = lr a b

-- | Extract both sides with defaults for missing values.
fromThese :: a -> b -> These a b -> (a, b)
fromThese _ b (This a) = (a, b)
fromThese a _ (That b) = (a, b)
fromThese _ _ (These a b) = (a, b)

-- | Coalesce with the provided operation.
mergeThese :: (a -> a -> a) -> These a a -> a
mergeThese = these id id

-- | 'bimap' and coalesce results with the provided operation.
mergeTheseWith :: (a -> c) -> (b -> c) -> (c -> c -> c) -> These a b -> c
mergeTheseWith f g op = mergeThese op . bimap f g

-- * Predicates

isThis :: These a b -> Bool
isThis (This _) = True
isThis _ = False

isThat :: These a b -> Bool
isThat (That _) = True
isThat _ = False

isThese :: These a b -> Bool
isThese (These _ _) = True
isThese _ = False

-- * Projections

-- | Returns @Just a@ if the value is @This a@, otherwise @Nothing@.
justThis :: These a b -> Maybe a
justThis (This a) = Just a
justThis _ = Nothing

-- | Returns @Just b@ if the value is @That b@, otherwise @Nothing@.
justThat :: These a b -> Maybe b
justThat (That b) = Just b
justThat _ = Nothing

-- | Returns @Just (a, b)@ if the value is @These a b@, otherwise @Nothing@.
justThese :: These a b -> Maybe (a, b)
justThese (These a b) = Just (a, b)
justThese _ = Nothing

-- | Returns @Just a@ if the left value is present (@This@ or @These@).
justHere :: These a b -> Maybe a
justHere (This a) = Just a
justHere (These a _) = Just a
justHere (That _) = Nothing

-- | Returns @Just b@ if the right value is present (@That@ or @These@).
justThere :: These a b -> Maybe b
justThere (That b) = Just b
justThere (These _ b) = Just b
justThere (This _) = Nothing

-- * Partitioning and filtering

-- | Partition a list of 'These' into 'This', 'That', and 'These' components.
partitionThese :: [These a b] -> ([a], [b], [(a, b)])
partitionThese = foldr go ([], [], [])
  where
    go (This a) (as, bs, abs') = (a : as, bs, abs')
    go (That b) (as, bs, abs') = (as, b : bs, abs')
    go (These a b) (as, bs, abs') = (as, bs, (a, b) : abs')

-- | Partition a list of 'These' into all left values and all right values.
partitionHereThere :: [These a b] -> ([a], [b])
partitionHereThere = foldr go ([], [])
  where
    go (This a) (as, bs) = (a : as, bs)
    go (That b) (as, bs) = (as, b : bs)
    go (These a b) (as, bs) = (a : as, b : bs)

catThis :: [These a b] -> [a]
catThis = mapMaybe justThis

catThat :: [These a b] -> [b]
catThat = mapMaybe justThat

catThese :: [These a b] -> [(a, b)]
catThese = mapMaybe justThese

catHere :: [These a b] -> [a]
catHere = mapMaybe justHere

catThere :: [These a b] -> [b]
catThere = mapMaybe justThere

-- * Transformations

swapThese :: These a b -> These b a
swapThese (This a) = That a
swapThese (That b) = This b
swapThese (These a b) = These b a

-- | Map over the 'This' case only.
mapThis :: (a -> a) -> These a b -> These a b
mapThis f (This a) = This (f a)
mapThis _ x = x

-- | Map over the 'That' case only.
mapThat :: (b -> b) -> These a b -> These a b
mapThat f (That b) = That (f b)
mapThat _ x = x

-- | Map over the left value (@This@ and @These@).
mapHere :: (a -> c) -> These a b -> These c b
mapHere = first

-- | Map over the right value (@That@ and @These@).
mapThere :: (b -> c) -> These a b -> These a c
mapThere = second
