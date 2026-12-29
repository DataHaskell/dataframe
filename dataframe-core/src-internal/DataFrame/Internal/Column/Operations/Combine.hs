{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Column zipping, padding, and concatenation.
module DataFrame.Internal.Column.Operations.Combine (
    zipColumns,
    zipTheseColumns,
    zipWithColumns,
    expandColumn,
    leftExpandColumn,
    mappendColumns,
    concatColumns,
    tryConcatColumns,
    mappendColumnsEither,
) where

import Data.Type.Equality (TestEquality (..), type (:~:) (Refl))
import qualified Data.Vector as VB
import Type.Reflection (TypeRep, typeRep)

import DataFrame.Errors (
    DataFrameException (TypeMismatchException),
    TypeErrorContext (..),
 )
import DataFrame.Internal.Column.Base
import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    andValidity,
    orValidity,
    validityIsValidAt,
 )
import DataFrame.Internal.Column.Conversion (fromVector, toVector)
import DataFrame.Internal.Column.Logical (
    LogicalType (..),
    consumesValidity,
    indexLogical,
    logicalType,
    logicalTypeRep,
 )
import DataFrame.Internal.Column.Physical (
    PhysicalArray (..),
    PhysicalStorage (..),
    concatPhysical,
    mkAllNullArray,
    mkPhysicalArray,
    slicePhysical,
 )
import DataFrame.Internal.Column.Properties (columnTypeString)

-- | O(1) structural zip of two columns into a @(a, b)@ (or @Maybe (a, b)@ if
zipColumns :: Column -> Column -> Column
zipColumns (Column ltA0 paA0) (Column ltB0 paB0) =
    let !n = min (arrayLength paA0) (arrayLength paB0)
        !a0 = slicePhysical 0 n paA0
        !b0 = slicePhysical 0 n paB0
     in case (ltA0, ltB0) of
            (LNullable innerA, LNullable innerB) ->
                let !vm = andValidity (arrayValidity a0) (arrayValidity b0)
                    !a' = unwrapChild innerA a0
                    !b' = unwrapChild innerB b0
                 in Column
                        (LNullable (LPair innerA innerB))
                        (mkPhysicalArray n vm (StructStorage (VB.fromList [a', b'])))
            (LNullable innerA, _) ->
                let !vm = arrayValidity a0
                    !a' = unwrapChild innerA a0
                 in Column
                        (LNullable (LPair innerA ltB0))
                        (mkPhysicalArray n vm (StructStorage (VB.fromList [a', b0])))
            (_, LNullable innerB) ->
                let !vm = arrayValidity b0
                    !b' = unwrapChild innerB b0
                 in Column
                        (LNullable (LPair ltA0 innerB))
                        (mkPhysicalArray n vm (StructStorage (VB.fromList [a0, b'])))
            _ ->
                Column
                    (LPair ltA0 ltB0)
                    (mkPhysicalArray n AllValid (StructStorage (VB.fromList [a0, b0])))
  where
    unwrapChild :: LogicalType x -> PhysicalArray -> PhysicalArray
    unwrapChild inner p = case arrayStorage p of
        StructStorage cs | VB.length cs == 1 && consumesValidity inner -> cs VB.! 0
        _ -> p{arrayValidity = AllValid}

-- | Element-wise @zipWith@ over two columns.
zipWithColumns ::
    forall a b c.
    (Columnable a, Columnable b, Columnable c) =>
    (a -> b -> c) -> Column -> Column -> Either DataFrameException Column
zipWithColumns f left@(Column (ltL :: LogicalType d) paL) right@(Column (ltR :: LogicalType e) paR) =
    case ( testEquality (typeRep @a) (logicalTypeRep ltL)
         , testEquality (typeRep @b) (logicalTypeRep ltR)
         ) of
        (Just Refl, Just Refl) ->
            let !n = min (arrayLength paL) (arrayLength paR)
             in Right $
                    fromVector @c $
                        VB.generate n (\i -> f (indexLogical ltL paL i) (indexLogical ltR paR i))
        _ ->
            case (toVector @a @VB.Vector left, toVector @b @VB.Vector right) of
                (Right vl, Right vr) -> Right (fromVector @c (VB.zipWith f vl vr))
                _ -> zipNullable f left right

zipNullable ::
    forall a b c.
    (Columnable a, Columnable b, Columnable c) =>
    (a -> b -> c) -> Column -> Column -> Either DataFrameException Column
zipNullable f left@(Column (ltL :: LogicalType d) paL) right@(Column (ltR :: LogicalType e) paR) =
    case (unwrapMaybe @a ltL paL, unwrapMaybe @b ltR paR) of
        (Just (vmL, rdL), Just (vmR, rdR)) ->
            let !n = min (arrayLength paL) (arrayLength paR)
                !vm = andValidity vmL vmR
             in case logicalType @c of
                    LNullable _ ->
                        Right $
                            fromVector @c $
                                VB.generate n $ \i ->
                                    if validityIsValidAt vm i
                                        then f (rdL i) (rdR i)
                                        else Nothing
                    _ ->
                        Right $
                            fromVector @(Maybe c) $
                                VB.generate n $ \i ->
                                    if validityIsValidAt vm i
                                        then Just (f (rdL i) (rdR i))
                                        else Nothing
        _ ->
            Left $
                TypeMismatchException
                    MkTypeErrorContext
                        { userType = Right (typeRep @(a, b))
                        , expectedType =
                            Left (columnTypeString left ++ ", " ++ columnTypeString right) ::
                                Either String (TypeRep ())
                        , callingFunctionName = Just "zipWithColumns"
                        , errorColumnName = Nothing
                        }
  where
    unwrapMaybe ::
        forall t x.
        (Columnable t) =>
        LogicalType x -> PhysicalArray -> Maybe (ValidityMask, Int -> t)
    unwrapMaybe lt pa = case testEquality (typeRep @t) (logicalTypeRep lt) of
        Just Refl -> Just (AllValid, indexLogical lt pa)
        Nothing -> case lt of
            LNullable inner -> case testEquality (typeRep @t) (logicalTypeRep inner) of
                Just Refl ->
                    Just
                        ( arrayValidity pa
                        , \i -> case indexLogical lt pa i of
                            Just x -> x
                            Nothing -> error "zipNullable: null read"
                        )
                Nothing -> Nothing
            _ -> Nothing

-- | O(1) horizontal merge producing @These a b@ (or @Maybe (These a b)@) over
zipTheseColumns :: Column -> Column -> Column
zipTheseColumns (Column ltA0 paA0) (Column ltB0 paB0) =
    let !n = min (arrayLength paA0) (arrayLength paB0)
        !a0 = slicePhysical 0 n paA0
        !b0 = slicePhysical 0 n paB0
     in case (ltA0, ltB0) of
            (LNullable innerA, LNullable innerB) -> build innerA a0 innerB b0
            (LNullable innerA, _) -> build innerA a0 ltB0 b0
            (_, LNullable innerB) -> build ltA0 a0 innerB b0
            _ -> build ltA0 a0 ltB0 b0
  where
    build ::
        forall x y.
        (Columnable x, Columnable y) =>
        LogicalType x -> PhysicalArray -> LogicalType y -> PhysicalArray -> Column
    build ltA a' ltB b' =
        let !n = arrayLength a'
            !bothAbsent = anyBothAbsent n (arrayValidity a') (arrayValidity b')
            wrapSide :: forall z. LogicalType z -> PhysicalArray -> PhysicalArray
            wrapSide lt p
                | consumesValidity lt =
                    case arrayStorage p of
                        StructStorage cs | VB.length cs == 1 -> p
                        _ -> mkPhysicalArray n (arrayValidity p) (StructStorage (VB.singleton p))
                | otherwise = p
            !st = StructStorage (VB.fromList [wrapSide ltA a', wrapSide ltB b'])
         in if bothAbsent
                then
                    let !vm = orValidity (arrayValidity a') (arrayValidity b')
                     in Column (LNullable (LThese ltA ltB)) (mkPhysicalArray n vm st)
                else Column (LThese ltA ltB) (mkPhysicalArray n AllValid st)
    anyBothAbsent !n vmA vmB = case (vmA, vmB) of
        (AllValid, _) -> False
        (_, AllValid) -> False
        (AllNull, AllNull) -> n > 0
        _ -> go 0
      where
        go !i
            | i >= n = False
            | not (validityIsValidAt vmA i) && not (validityIsValidAt vmB i) = True
            | otherwise = go (i + 1)

-- | Right-pad a column to length @n@ with nulls (promoting to @Maybe@).
expandColumn :: Int -> Column -> Column
expandColumn targetLen col =
    let !cur = columnLength col
     in if targetLen <= cur
            then col
            else case ensureNullable col of
                Column lt pa ->
                    Column lt (concatPhysical [pa, mkAllNullArray (targetLen - cur)])

-- | Left-pad a column to length @n@ with nulls (promoting to @Maybe@).
leftExpandColumn :: Int -> Column -> Column
leftExpandColumn targetLen col =
    let !cur = columnLength col
     in if targetLen <= cur
            then col
            else case ensureNullable col of
                Column lt pa ->
                    Column lt (concatPhysical [mkAllNullArray (targetLen - cur), pa])

-- | Concatenate two columns of compatible types (promoting T + Maybe T -> Maybe
mappendColumns :: Column -> Column -> Either DataFrameException Column
mappendColumns c1@(Column lt1 pa1) c2@(Column lt2 pa2) =
    case testEquality (logicalTypeRep lt1) (logicalTypeRep lt2) of
        Just Refl -> Right (Column lt1 (concatPhysical [pa1, pa2]))
        Nothing
            | LNullable inner1 <- lt1
            , Just Refl <- testEquality (logicalTypeRep inner1) (logicalTypeRep lt2) ->
                case wrapNullable c2 of
                    Column _ pa2' -> Right (Column lt1 (concatPhysical [pa1, pa2']))
            | LNullable inner2 <- lt2
            , Just Refl <- testEquality (logicalTypeRep lt1) (logicalTypeRep inner2) ->
                case wrapNullable c1 of
                    Column _ pa1' -> Right (Column lt2 (concatPhysical [pa1', pa2]))
            | otherwise -> mismatch
  where
    mismatch =
        Left $
            TypeMismatchException
                MkTypeErrorContext
                    { userType = Left (columnTypeString c1) :: Either String (TypeRep ())
                    , expectedType = Left (columnTypeString c2) :: Either String (TypeRep ())
                    , callingFunctionName = Just "mappendColumns"
                    , errorColumnName = Nothing
                    }

-- | Concatenate a list of compatible columns in one pass. Resolves a single
tryConcatColumns :: [Column] -> Maybe Column
tryConcatColumns [] = Nothing
tryConcatColumns [c] = Just c
tryConcatColumns cols@(Column lt0 _ : rest) = do
    SomeTarget targetLt <- resolveTarget (SomeTarget lt0) rest
    normalized <- traverse (promoteTo targetLt) cols
    pure (Column targetLt (concatPhysical normalized))
  where
    resolveTarget :: SomeTarget -> [Column] -> Maybe SomeTarget
    resolveTarget acc [] = Just acc
    resolveTarget acc@(SomeTarget tgt) (Column lt _ : cs)
        | Just Refl <- testEquality (logicalTypeRep tgt) (logicalTypeRep lt) =
            resolveTarget acc cs
        | LNullable innerTgt <- tgt
        , Just Refl <- testEquality (logicalTypeRep innerTgt) (logicalTypeRep lt) =
            resolveTarget acc cs
        | LNullable innerLt <- lt
        , Just Refl <- testEquality (logicalTypeRep tgt) (logicalTypeRep innerLt) =
            resolveTarget (SomeTarget lt) cs
        | otherwise = Nothing

    promoteTo :: LogicalType t -> Column -> Maybe PhysicalArray
    promoteTo tgt c@(Column lt pa)
        | Just Refl <- testEquality (logicalTypeRep tgt) (logicalTypeRep lt) =
            Just pa
        | LNullable innerTgt <- tgt
        , Just Refl <- testEquality (logicalTypeRep innerTgt) (logicalTypeRep lt) =
            case wrapNullable c of
                Column _ pa' -> Just pa'
        | otherwise = Nothing

data SomeTarget = forall a. (Columnable a) => SomeTarget !(LogicalType a)

-- | Concatenate a list of compatible columns in one pass (errors if
concatColumns :: [Column] -> Column
concatColumns [] = error "concatColumns: empty list"
concatColumns cols = case tryConcatColumns cols of
    Just c -> c
    Nothing -> error "concatColumns: incompatible column types"

-- | Concatenate two columns, falling back to @Either a b@ if their types
mappendColumnsEither :: Column -> Column -> Column
mappendColumnsEither c1 c2 = case mappendColumns c1 c2 of
    Right c -> c
    Left _ ->
        case (c1, c2) of
            (Column (lt1 :: LogicalType a) pa1, Column (lt2 :: LogicalType b) pa2) ->
                let v1 = VB.generate (arrayLength pa1) (Left . indexLogical lt1 pa1)
                    v2 = VB.generate (arrayLength pa2) (Right . indexLogical lt2 pa2)
                 in fromVector @(Either a b) (v1 VB.++ v2)
