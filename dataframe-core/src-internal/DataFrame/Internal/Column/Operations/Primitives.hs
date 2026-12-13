{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Shared parallel-generation and validity-bitmap helpers for column ops.
module DataFrame.Internal.Column.Operations.Primitives where

import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad.ST (ST)
import Data.Type.Equality (TestEquality (..))
import DataFrame.Internal.Column.Base (Column (BoxedColumn), Columnable)
import DataFrame.Internal.Column.Bitmap (Bitmap, bitmapHasNulls, bitmapTestBit)
import DataFrame.Internal.Column.Conversion (fromVector)
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parGenerateUnboxedST,
    parThreshold,
    rwhnfUnit,
 )
import Type.Reflection (
    Typeable,
    eqTypeRep,
    typeRep,
    pattern App,
    type (:~:) (Refl),
    type (:~~:) (HRefl),
 )

-- | Parallel unboxed 'VU.generate', one contiguous chunk per capability.
parGenerateUnboxed :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenerateUnboxed n f = parGenerateUnboxedST parThreshold n (fillGenerate f)
{-# NOINLINE parGenerateUnboxed #-}

-- | The chunk body shared by 'parGenerateUnboxed' and its inline variant.
fillGenerate ::
    (VU.Unbox c) => (Int -> c) -> VUM.MVector s c -> Int -> Int -> ST s ()
fillGenerate f mv !lo !hi =
    let !len = hi - lo
        go !j
            | j >= len = pure ()
            | otherwise = VUM.unsafeWrite mv j (f (lo + j)) >> go (j + 1)
     in go 0
{-# INLINE fillGenerate #-}

-- | 'parGenerateUnboxed' with an INLINE body for monomorphic wrappers.
parGenerateUnboxedInline :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenerateUnboxedInline n f =
    parGenerateUnboxedST parThreshold n (fillGenerate f)
{-# INLINE parGenerateUnboxedInline #-}

-- | Run @k@ with the element type known, or 'Nothing' for other types.
withKnownElem ::
    forall a r. (Typeable a) => (forall x. (VU.Unbox x) => a :~: x -> r) -> Maybe r
withKnownElem k
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just (k @Double Refl)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = Just (k @Int Refl)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) = Just (k @Bool Refl)
    | otherwise = Nothing
{-# INLINE withKnownElem #-}

-- | The bitmap, if it marks any of the first @n@ rows null.
nullsIn :: Int -> Maybe Bitmap -> Maybe Bitmap
nullsIn n (Just bm) | bitmapHasNulls n bm = Just bm
nullsIn _ _ = Nothing
{-# INLINE nullsIn #-}

validAt :: Maybe Bitmap -> Int -> Bool
validAt bm i = maybe True (`bitmapTestBit` i) bm
{-# INLINE validAt #-}

-- | @g i@ for the valid rows only; null rows hold zero.
generateValidUnboxed ::
    (VU.Unbox c) => Bitmap -> Int -> (Int -> c) -> VU.Vector c
generateValidUnboxed bm n g
    | n <= 0 = VU.empty
    | otherwise =
        concatUnboxed $
            parChunksWith rwhnfUnit (chunksFor parThreshold n) $ \ !lo !hi ->
                VU.create $ do
                    let !len = hi - lo
                    mv <- VUM.new len
                    let go !j
                            | j >= len = pure ()
                            | bitmapTestBit bm (lo + j) =
                                VUM.unsafeWrite mv j (g (lo + j)) >> go (j + 1)
                            | otherwise = go (j + 1)
                    go 0
                    pure mv
{-# NOINLINE generateValidUnboxed #-}

-- | A boxed column of @g i@ for the valid rows only; null rows stay null.
generateValidBoxed ::
    forall c. (Columnable c) => Bitmap -> Int -> (Int -> c) -> Column
generateValidBoxed bm n g = case typeRep @c of
    App tMaybe _
        | Just HRefl <- eqTypeRep tMaybe (typeRep @Maybe) ->
            fromVector @c
                (VB.generate n (\i -> if bitmapTestBit bm i then g i else Nothing))
    _ ->
        BoxedColumn
            (Just bm)
            ( VB.generate
                n
                (\i -> if bitmapTestBit bm i then g i else errorWithoutStackTrace "null slot")
            )
