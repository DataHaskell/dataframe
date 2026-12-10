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

import Data.Type.Equality (TestEquality (..))
import DataFrame.Internal.Column.Base (Column (BoxedColumn), Columnable)
import DataFrame.Internal.Column.Bitmap (Bitmap, bitmapHasNulls, bitmapTestBit)
import DataFrame.Internal.Column.Conversion (fromVector)
import DataFrame.Internal.Control.Concurrent (
    parThreshold,
    parallelChunks_,
    shouldParallelize,
 )
import System.IO.Unsafe (unsafePerformIO)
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
parGenerateUnboxed n f
    | not (shouldParallelize parThreshold n) = VU.generate n f
    | otherwise = unsafePerformIO $ do
        mv <- VUM.unsafeNew n
        parallelChunks_ parThreshold n (fillGenerate mv f)
        VU.unsafeFreeze mv
{-# NOINLINE parGenerateUnboxed #-}

-- | The chunk body shared by 'parGenerateUnboxed' and its inline variant.
fillGenerate ::
    (VU.Unbox c) => VUM.IOVector c -> (Int -> c) -> Int -> Int -> IO ()
fillGenerate mv f !lo !hi =
    let go !i
            | i >= hi = pure ()
            | otherwise = VUM.unsafeWrite mv i (f i) >> go (i + 1)
     in go lo
{-# INLINE fillGenerate #-}

-- | 'parGenerateUnboxed' with an INLINE body for monomorphic wrappers.
parGenerateUnboxedInline :: (VU.Unbox c) => Int -> (Int -> c) -> VU.Vector c
parGenerateUnboxedInline n f
    | not (shouldParallelize parThreshold n) = VU.generate n f
    | otherwise = unsafePerformIO $ do
        mv <- VUM.unsafeNew n
        parallelChunks_ parThreshold n (fillGenerate mv f)
        VU.unsafeFreeze mv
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
generateValidUnboxed bm n g = unsafePerformIO $ do
    mv <- VUM.new n
    let fill !lo !hi =
            let go !i
                    | i >= hi = pure ()
                    | bitmapTestBit bm i = VUM.unsafeWrite mv i (g i) >> go (i + 1)
                    | otherwise = go (i + 1)
             in go lo
    if shouldParallelize parThreshold n
        then parallelChunks_ parThreshold n fill
        else fill 0 n
    VU.unsafeFreeze mv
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
