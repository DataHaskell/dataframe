{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE InstanceSigs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Core two-layer 'Column' definition: 'LogicalType a' paired with
module DataFrame.Internal.Column.Base (
    Columnable (..),
    Column (..),
    TypedColumn (..),
    unwrapTypedColumn,
    columnLength,
    columnValidity,
    forceColumn,
    takeColumn,
    ensureNullable,
    wrapNullable,
    narrowAllValid,
    mkPrimitiveColumn,
    mkTextColumn,
    mkBytesColumn,
    mkAllNullColumn,
    mkBroadcastColumn,
    viewIntColumn,
    viewDoubleColumn,
    viewBitColumn,
    viewTextBytes,
    withColumnElements,
) where

import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU

import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))

import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    allZerosBitSlice,
 )
import DataFrame.Internal.Column.Logical (
    Columnable (..),
    LogicalType (..),
    PrimitiveTag (..),
    consumesValidity,
    eqLogicalPhysical,
    logicalType,
    logicalTypeRep,
    showLogicalPhysical,
    toVectorLogical,
 )
import DataFrame.Internal.Column.Physical (
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    expandBroadcast,
    forcePhysical,
    materializeWrappers,
    mkAllNullArray,
    mkBroadcastArray,
    mkPhysicalArray,
    primI64ToIntVec,
    slicePhysical,
 )

-- | Two-layer column: existential Haskell 'LogicalType a' + closed
data Column where
    Column ::
        (Columnable a) =>
        { columnLogicalType :: !(LogicalType a)
        , columnPhysicalArray :: {-# UNPACK #-} !PhysicalArray
        } ->
        Column

instance Show Column where
    show :: Column -> String
    show (Column lt pa) = showLogicalPhysical lt pa

instance Eq Column where
    (==) :: Column -> Column -> Bool
    Column lt1 pa1 == Column lt2 pa2 =
        case testEquality (logicalTypeRep lt1) (logicalTypeRep lt2) of
            Just Refl -> eqLogicalPhysical lt1 pa1 lt2 pa2
            Nothing -> case (lt1, lt2) of
                (LNullable inner1, _)
                    | arrayValidity pa1 == AllValid
                    , Just Refl <- testEquality (logicalTypeRep inner1) (logicalTypeRep lt2) ->
                        eqLogicalPhysical inner1 (unwrapAllValid inner1 pa1) lt2 pa2
                (_, LNullable inner2)
                    | arrayValidity pa2 == AllValid
                    , Just Refl <- testEquality (logicalTypeRep lt1) (logicalTypeRep inner2) ->
                        eqLogicalPhysical lt1 pa1 inner2 (unwrapAllValid inner2 pa2)
                _ -> False
      where
        unwrapAllValid inner p = case arrayStorage p of
            StructStorage cs | consumesValidity inner && VB.length cs == 1 -> cs VB.! 0
            _ -> p{arrayValidity = AllValid}

-- | A type-erased 'Column' with a phantom element type, for expressions.
data TypedColumn a where
    TColumn :: (Columnable a) => Column -> TypedColumn a

instance (Eq a) => Eq (TypedColumn a) where
    (==) (TColumn a) (TColumn b) = a == b

instance (Show a) => Show (TypedColumn a) where
    show (TColumn col) = show col

-- | Unwrap a 'TypedColumn' back to its type-erased 'Column'.
unwrapTypedColumn :: TypedColumn a -> Column
unwrapTypedColumn (TColumn value) = value

-- | O(1) number of rows in the column.
columnLength :: Column -> Int
columnLength (Column _ pa) = arrayLength pa
{-# INLINE columnLength #-}

-- | O(1) normalized 3-state validity mask of the column.
columnValidity :: Column -> ValidityMask
columnValidity (Column _ pa) = arrayValidity pa
{-# INLINE columnValidity #-}

-- | Force evaluation of all physical buffers and boxed elements (always
forceColumn :: Column -> ()
forceColumn (Column _ pa) = forcePhysical pa
{-# INLINE forceColumn #-}

-- | O(1) prefix slice of a column.
takeColumn :: Int -> Column -> Column
takeColumn n (Column lt pa) =
    let !k = max 0 (min n (arrayLength pa))
     in Column lt (slicePhysical 0 k pa)
{-# INLINE takeColumn #-}

-- | O(1) idempotent promotion to @Maybe a@ (leaves existing @LNullable@
ensureNullable :: Column -> Column
ensureNullable c@(Column (LNullable _) _) = c
ensureNullable c = wrapNullable c

-- | O(1) non-idempotent wrap of any column @a@ into @Maybe a@ (preserves nested
wrapNullable :: Column -> Column
wrapNullable (Column (lt :: LogicalType a) pa)
    | consumesValidity lt =
        Column
            (LNullable lt)
            (mkPhysicalArray (arrayLength pa) AllValid (StructStorage (VB.singleton pa)))
    | otherwise =
        Column (LNullable lt) pa

-- | O(1) narrow an 'AllValid' @Maybe a@ column back to @a@; no-op otherwise.
narrowAllValid :: Column -> Column
narrowAllValid c@(Column (LNullable inner) pa)
    | arrayValidity pa == AllValid =
        let pa' = case arrayStorage pa of
                StructStorage cs | consumesValidity inner && VB.length cs == 1 -> cs VB.! 0
                _ -> pa{arrayValidity = AllValid}
         in Column inner pa'
    | otherwise = c
narrowAllValid c = c

-- | Construct a primitive column directly from a 'PrimitiveBuffer', wrapping in
mkPrimitiveColumn ::
    forall a.
    (Columnable a) =>
    PrimitiveTag a -> Int -> ValidityMask -> PrimitiveBuffer -> Column
mkPrimitiveColumn tag n AllValid pb =
    Column (LPrimitive tag) (mkPhysicalArray n AllValid (PrimitiveStorage pb))
mkPrimitiveColumn tag n vm pb =
    Column (LNullable (LPrimitive tag)) (mkPhysicalArray n vm (PrimitiveStorage pb))

-- | Construct a 'T.Text' column directly from 'PackedBytes'.
mkTextColumn :: Int -> ValidityMask -> PackedBytes -> Column
mkTextColumn n AllValid pb =
    Column LText (mkPhysicalArray n AllValid (PackedBytesStorage pb))
mkTextColumn n vm pb =
    Column (LNullable LText) (mkPhysicalArray n vm (PackedBytesStorage pb))

-- | Construct a 'BS.ByteString' column directly from 'PackedBytes'.
mkBytesColumn :: Int -> ValidityMask -> PackedBytes -> Column
mkBytesColumn n AllValid pb =
    Column LBytes (mkPhysicalArray n AllValid (PackedBytesStorage pb))
mkBytesColumn n vm pb =
    Column (LNullable LBytes) (mkPhysicalArray n vm (PackedBytesStorage pb))

-- | Construct an O(1) zero-buffer all-null column of type @Maybe a@.
mkAllNullColumn :: forall a. (Columnable a) => Int -> Column
mkAllNullColumn n = Column (LNullable (logicalType @a)) (mkAllNullArray n)

-- | Construct an O(1) constant broadcast column of length @n@.
mkBroadcastColumn :: forall a. (Columnable a) => Int -> PhysicalArray -> Column
mkBroadcastColumn n val1 =
    Column (logicalType @a) (mkBroadcastArray n (arrayValidity val1) val1)

-- | Physical view of a clean or nullable 'Int' column.
viewIntColumn :: Column -> Maybe (ValidityMask, VU.Vector Int)
viewIntColumn (Column lt pa) = case lt of
    LPrimitive PInt -> extractInt pa
    LNullable (LPrimitive PInt) -> extractInt pa
    _ -> Nothing
  where
    extractInt p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimI64 v) -> Just (arrayValidity p, primI64ToIntVec v)
        EmptyStorage -> Just (arrayValidity p, VU.replicate (arrayLength p) 0)
        _ -> Nothing

-- | Physical view of a clean or nullable 'Double' column.
viewDoubleColumn :: Column -> Maybe (ValidityMask, VU.Vector Double)
viewDoubleColumn (Column lt pa) = case lt of
    LPrimitive PDouble -> extractDbl pa
    LNullable (LPrimitive PDouble) -> extractDbl pa
    _ -> Nothing
  where
    extractDbl p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimF64 v) -> Just (arrayValidity p, v)
        EmptyStorage -> Just (arrayValidity p, VU.replicate (arrayLength p) 0)
        _ -> Nothing

-- | Physical view of a clean or nullable bit-packed 'Bool' column.
viewBitColumn :: Column -> Maybe (ValidityMask, BitSlice)
viewBitColumn (Column lt pa) = case lt of
    LPrimitive PBool -> extractBool pa
    LNullable (LPrimitive PBool) -> extractBool pa
    _ -> Nothing
  where
    extractBool p = case arrayStorage (materializeWrappers p) of
        PrimitiveStorage (PrimBit bs) -> Just (arrayValidity p, bs)
        EmptyStorage -> Just (arrayValidity p, allZerosBitSlice (arrayLength p))
        _ -> Nothing

-- | Physical view of contiguous 'PackedBytes' backing a 'T.Text' column.
viewTextBytes :: Column -> Maybe (ValidityMask, PackedBytes)
viewTextBytes (Column lt pa) = case lt of
    LText -> extractPB pa
    LNullable LText -> extractPB pa
    _ -> Nothing
  where
    extractPB p = case arrayStorage p of
        PackedBytesStorage pb -> Just (arrayValidity p, pb)
        _ -> Nothing

-- | Run a continuation with the column's decoded boxed element vector.
withColumnElements ::
    Column -> (forall a. (Columnable a) => LogicalType a -> VB.Vector a -> r) -> r
withColumnElements (Column lt pa) k = k lt (toVectorLogical lt pa)
