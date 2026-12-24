{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | A flat open-addressing hash table mapping row hash to a dense group id.
module DataFrame.Internal.Data.HashTable (
    HashTable (..),
    newHashTable,
    htInsert,
    nextPow2Above,
) where

import Control.Monad.Primitive (PrimMonad, PrimState)
import Data.Bits (popCount, unsafeShiftL, unsafeShiftR, (.&.), (.|.))
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)

-- | Linear probing packs the group ID and representative row into 'htMeta'.
data HashTable s = HashTable
    { htHash :: !(VUM.MVector s Int)
    , htMeta :: !(VUM.MVector s Int)
    , htMask :: !Int
    , htShift :: !Int
    }

-- | Smallest power of two strictly greater than @n@, at least 2.
nextPow2Above :: Int -> Int
nextPow2Above n = go 2
  where
    go !p
        | p > n = p
        | otherwise = go (p * 2)
{-# INLINE nextPow2Above #-}

-- | Allocate an empty table for up to @n@ groups at load factor under 0.5.
newHashTable :: (PrimMonad m) => Int -> m (HashTable (PrimState m))
newHashTable n = do
    let !cap = nextPow2Above (2 * max 1 n)
        !mask = cap - 1
        !shift = 64 - popCount mask
    h <- VUM.unsafeNew cap
    m <- VUM.replicate cap (-1)
    pure (HashTable h m mask shift)
{-# INLINE newHashTable #-}

-- | Look up @row@ by hash and return its group id, adding one if new.
htInsert ::
    (PrimMonad m) =>
    HashTable (PrimState m) ->
    -- | @eqRow a b@: do rows @a@ and @b@ have equal key columns?
    (Int -> Int -> Bool) ->
    -- | Next dense group id to assign if this row starts a new group.
    Int ->
    -- | Row index being inserted.
    Int ->
    -- | Precomputed hash of the row's key.
    Int ->
    m (Int, Bool)
htInsert ht eqRow !nextGroup !row !hash = go (homeSlot shift hash)
  where
    !mask = htMask ht
    !shift = htShift ht
    !hs = htHash ht
    !ms = htMeta ht
    go !slot = do
        !meta <- VUM.unsafeRead ms slot
        if meta < 0
            then do
                let !packed =
                        ((nextGroup .&. 0x7FFFFFFF) `unsafeShiftL` 32)
                            .|. (row .&. 0x7FFFFFFF)
                VUM.unsafeWrite ms slot packed
                VUM.unsafeWrite hs slot hash
                pure (nextGroup, True)
            else do
                !h <- VUM.unsafeRead hs slot
                if h == hash
                    then do
                        let !rep = meta .&. 0x7FFFFFFF
                        if eqRow rep row
                            then pure (meta `unsafeShiftR` 32, False)
                            else go ((slot + 1) .&. mask)
                    else go ((slot + 1) .&. mask)
{-# INLINE htInsert #-}

-- | Home slot of a hash: the top bits of a Fibonacci multiply.
homeSlot :: Int -> Int -> Int
homeSlot !shift !hash =
    fromIntegral
        ( (fromIntegral hash * (0x9E3779B97F4A7C15 :: Word64))
            `unsafeShiftR` shift
        )
{-# INLINE homeSlot #-}
