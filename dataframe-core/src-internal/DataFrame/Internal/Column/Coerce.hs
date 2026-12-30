{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Lenient column and element coercion helpers used by 'cast' and 'castExpr'.
module DataFrame.Internal.Column.Coerce (
    promoteColumnWith,
    coerceElemWith,
) where

import qualified Data.Text as T
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Type.Reflection (Typeable, typeRep)
import Unsafe.Coerce (unsafeCoerce)

import DataFrame.Errors
import DataFrame.Internal.Column

-- | Coerce a column to type @a@, then apply @onResult@ to each element.
promoteColumnWith ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    (Either String a -> b) -> Column -> Either DataFrameException Column
promoteColumnWith onResult col
    | hasElemType @b col = Right col
    | hasElemType @a col = mapColumn @a (onResult . Right) col
    | Just result <- tryMaybeWrap @a @b onResult col = result
    | otherwise =
        case testEquality (typeRep @a) (typeRep @Double) of
            Just Refl -> promoteToDoubleWith onResult col
            Nothing ->
                case testEquality (typeRep @a) (typeRep @Float) of
                    Just Refl -> promoteToFloatWith onResult col
                    Nothing ->
                        case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl -> promoteToIntWith onResult col
                            Nothing -> tryParseWith @a onResult col

-- | Element-wise lenient coercion from a statically known @src@ type to @b@.
coerceElemWith ::
    forall a b src.
    (Columnable a, Columnable b, Columnable src, Read a) =>
    (Either String a -> b) -> src -> b
coerceElemWith onResult =
    case testEquality (typeRep @src) (typeRep @b) of
        Just Refl -> id
        Nothing -> case testEquality (typeRep @src) (typeRep @a) of
            Just Refl -> onResult . Right
            Nothing -> case testEquality (typeRep @b) (typeRep @(Maybe src)) of
                Just Refl -> Just
                Nothing -> case testEquality (typeRep @a) (typeRep @Double) of
                    Just Refl -> coerceToDouble @b @src onResult
                    Nothing -> case testEquality (typeRep @a) (typeRep @Float) of
                        Just Refl -> coerceToFloat @b @src onResult
                        Nothing -> case testEquality (typeRep @a) (typeRep @Int) of
                            Just Refl -> coerceToInt @b @src onResult
                            Nothing -> coerceByParse @a @b @src onResult

coerceToDouble ::
    forall b src.
    (Columnable src) =>
    (Either String Double -> b) -> src -> b
coerceToDouble onResult = case numericToDouble @src of
    Just f -> onResult . f
    Nothing -> coerceByParse @Double @b @src onResult

coerceToFloat ::
    forall b src.
    (Columnable src) =>
    (Either String Float -> b) -> src -> b
coerceToFloat onResult = case numericToDouble @src of
    Just f -> onResult . fmap realToFrac . f
    Nothing -> coerceByParse @Float @b @src onResult

coerceToInt ::
    forall b src.
    (Columnable src) =>
    (Either String Int -> b) -> src -> b
coerceToInt onResult = case numericToInt @src of
    Just f -> onResult . f
    Nothing -> coerceByParse @Int @b @src onResult

numericToDouble ::
    forall src. (Columnable src) => Maybe (src -> Either String Double)
numericToDouble = case logicalType @src of
    LPrimitive p -> primToDouble p
    LNullable (LPrimitive p) -> maybe (Left "null") <$> primToDouble p
    LBoxed
        | Just Refl <- testEquality (typeRep @src) (typeRep @Integer) ->
            Just (Right . fromInteger)
    LNullable (LBoxed :: LogicalType inner)
        | Just Refl <- testEquality (typeRep @inner) (typeRep @Integer) ->
            Just (maybe (Left "null") (Right . fromInteger))
    _ -> Nothing
  where
    primToDouble :: PrimitiveTag x -> Maybe (x -> Either String Double)
    primToDouble PInt = Just (Right . fromIntegral)
    primToDouble PInt8 = Just (Right . fromIntegral)
    primToDouble PInt16 = Just (Right . fromIntegral)
    primToDouble PInt32 = Just (Right . fromIntegral)
    primToDouble PInt64 = Just (Right . fromIntegral)
    primToDouble PWord = Just (Right . fromIntegral)
    primToDouble PWord8 = Just (Right . fromIntegral)
    primToDouble PWord16 = Just (Right . fromIntegral)
    primToDouble PWord32 = Just (Right . fromIntegral)
    primToDouble PWord64 = Just (Right . fromIntegral)
    primToDouble PDouble = Just Right
    primToDouble PFloat = Just (Right . realToFrac)
    primToDouble PBool = Nothing

numericToInt :: forall src. (Columnable src) => Maybe (src -> Either String Int)
numericToInt = case logicalType @src of
    LPrimitive p -> primToInt p
    LNullable (LPrimitive p) -> maybe (Left "null") <$> primToInt p
    LBoxed
        | Just Refl <- testEquality (typeRep @src) (typeRep @Integer) ->
            Just (Right . fromInteger)
    LNullable (LBoxed :: LogicalType inner)
        | Just Refl <- testEquality (typeRep @inner) (typeRep @Integer) ->
            Just (maybe (Left "null") (Right . fromInteger))
    _ -> Nothing
  where
    primToInt :: PrimitiveTag x -> Maybe (x -> Either String Int)
    primToInt PInt = Just Right
    primToInt PInt8 = Just (Right . fromIntegral)
    primToInt PInt16 = Just (Right . fromIntegral)
    primToInt PInt32 = Just (Right . fromIntegral)
    primToInt PInt64 = Just (Right . fromIntegral)
    primToInt PWord = Just (Right . fromIntegral)
    primToInt PWord8 = Just (Right . fromIntegral)
    primToInt PWord16 = Just (Right . fromIntegral)
    primToInt PWord32 = Just (Right . fromIntegral)
    primToInt PWord64 = Just (Right . fromIntegral)
    primToInt PDouble = Just (Right . round)
    primToInt PFloat = Just (Right . round)
    primToInt PBool = Nothing

coerceByParse ::
    forall a b src.
    (Columnable src, Read a) =>
    (Either String a -> b) -> src -> b
coerceByParse onResult
    | Just Refl <- testEquality (typeRep @src) (typeRep @String) =
        parseWith onResult
    | Just Refl <- testEquality (typeRep @src) (typeRep @(Maybe String)) =
        maybe (onResult (Left "null")) (parseWith onResult)
    | Just Refl <- testEquality (typeRep @src) (typeRep @T.Text) =
        parseWith onResult . T.unpack
    | Just Refl <- testEquality (typeRep @src) (typeRep @(Maybe T.Text)) =
        maybe (onResult (Left "null")) (parseWith onResult . T.unpack)
    | otherwise = case logicalType @src of
        LNullable _ -> \v -> case show v of
            "Nothing" -> onResult (Left "null")
            s -> parseWith onResult s
        _ -> parseWith onResult . show

promoteToDoubleWith ::
    forall b.
    (Columnable b) =>
    (Either String Double -> b) -> Column -> Either DataFrameException Column
promoteToDoubleWith onResult col@(Column lt pa)
    | isNumericLogical lt = Right $ fromVector @b (V.generate n elemAt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Double onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemAt i
        | validityIsValidAt vm i = onResult (Right (readNumericDoubleAt lt pa i))
        | otherwise = onResult (Left "null")

promoteToFloatWith ::
    forall b.
    (Columnable b) =>
    (Either String Float -> b) -> Column -> Either DataFrameException Column
promoteToFloatWith onResult col@(Column lt pa)
    | isNumericLogical lt = Right $ fromVector @b (V.generate n elemAt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Float onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemAt i
        | validityIsValidAt vm i =
            onResult (Right (realToFrac (readNumericDoubleAt lt pa i)))
        | otherwise = onResult (Left "null")

promoteToIntWith ::
    forall b.
    (Columnable b) =>
    (Either String Int -> b) -> Column -> Either DataFrameException Column
promoteToIntWith onResult col@(Column lt pa)
    | isFloatingLogical lt = Right $ fromVector @b (V.generate n elemFloat)
    | isIntegralLogical lt = Right $ fromVector @b (V.generate n elemInt)
    | LPrimitive PBool <- lt = castMismatch @Bool @b
    | LNullable (LPrimitive PBool) <- lt = castMismatch @(Maybe Bool) @b
    | otherwise = tryParseWith @Int onResult col
  where
    !n = arrayLength pa
    !vm = arrayValidity pa
    elemFloat i
        | validityIsValidAt vm i =
            onResult (Right (round (readNumericDoubleAt lt pa i)))
        | otherwise = onResult (Left "null")
    elemInt i
        | validityIsValidAt vm i = onResult (Right (readNumericIntAt lt pa i))
        | otherwise = onResult (Left "null")

readNumericDoubleAt :: LogicalType a -> PhysicalArray -> Int -> Double
readNumericDoubleAt lt (PhysicalArray _ _ st) i = case st of
    PrimitiveStorage buf -> case buf of
        PrimI64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimF64 v -> VU.unsafeIndex v i
        PrimF32 v -> realToFrac (VU.unsafeIndex v i)
        PrimBit _ -> 0
    BroadcastStorage sub -> readNumericDoubleAt lt sub 0
    DictionaryStorage ixs _ vals -> readNumericDoubleAt lt vals (indexVecAt ixs i)
    BoxedStorage arr -> case lt of
        (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        LNullable (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        _ -> 0
    _ -> 0

readNumericIntAt :: LogicalType a -> PhysicalArray -> Int -> Int
readNumericIntAt lt (PhysicalArray _ _ st) i = case st of
    PrimitiveStorage buf -> case buf of
        PrimI64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimI8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU64 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU32 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU16 v -> fromIntegral (VU.unsafeIndex v i)
        PrimU8 v -> fromIntegral (VU.unsafeIndex v i)
        PrimF64 v -> round (VU.unsafeIndex v i)
        PrimF32 v -> round (VU.unsafeIndex v i)
        PrimBit _ -> 0
    BroadcastStorage sub -> readNumericIntAt lt sub 0
    DictionaryStorage ixs _ vals -> readNumericIntAt lt vals (indexVecAt ixs i)
    BoxedStorage arr -> case lt of
        (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        LNullable (LBoxed :: LogicalType x)
            | Just Refl <- testEquality (typeRep @x) (typeRep @Integer) ->
                fromInteger (unsafeCoerce (indexBoxedAny arr i) :: Integer)
        _ -> 0
    _ -> 0

-- | Single parse primitive: apply @onResult@ to the result of 'reads'.
parseWith :: (Read a) => (Either String a -> b) -> String -> b
parseWith f s = case reads s of
    [(x, "")] -> f (Right x)
    _ -> case reads (show s) of
        [(x, "")] -> f (Right x)
        _ -> f (Left s)

tryParseWith ::
    forall a b.
    (Columnable a, Columnable b, Read a) =>
    (Either String a -> b) -> Column -> Either DataFrameException Column
tryParseWith onResult col@(Column (lt :: LogicalType c) pa) =
    case testEquality (logicalTypeRep lt) (typeRep @String) of
        Just Refl -> case toVector @String @V.Vector col of
            Right v -> Right $ fromVector @b $ V.map (parseWith onResult) v
            Left _ -> castMismatch @c @b
        Nothing -> case testEquality (logicalTypeRep lt) (typeRep @(Maybe String)) of
            Just Refl -> case toVector @(Maybe String) @V.Vector col of
                Right v ->
                    Right $
                        fromVector @b $
                            V.map (maybe (onResult (Left "null")) (parseWith onResult)) v
                Left _ -> castMismatch @c @b
            Nothing -> case testEquality (logicalTypeRep lt) (typeRep @T.Text) of
                Just Refl -> case toVector @T.Text @V.Vector col of
                    Right v -> Right $ fromVector @b $ V.map (parseWith onResult . T.unpack) v
                    Left _ -> castMismatch @c @b
                Nothing -> case testEquality (logicalTypeRep lt) (typeRep @(Maybe T.Text)) of
                    Just Refl -> case toVector @(Maybe T.Text) @V.Vector col of
                        Right v ->
                            Right $
                                fromVector @b $
                                    V.map (maybe (onResult (Left "null")) (parseWith onResult . T.unpack)) v
                        Left _ -> castMismatch @c @b
                    Nothing -> case lt of
                        LPrimitive _ -> case toVector @c @V.Vector col of
                            Right v -> Right $ fromVector @b $ V.map (parseWith onResult . show) v
                            Left _ -> castMismatch @c @b
                        LNullable (LPrimitive _ :: LogicalType inner) -> case toVector @(Maybe inner) @V.Vector col of
                            Right v ->
                                Right $
                                    fromVector @b $
                                        V.map (maybe (onResult (Left "null")) (parseWith onResult . show)) v
                            Left _ -> castMismatch @c @b
                        _ -> let _ = pa in castMismatch @c @b

-- | Wrap each element in 'Just' when the output type is @Maybe c@.
tryMaybeWrap ::
    forall a b.
    (Columnable a, Columnable b) =>
    (Either String a -> b) -> Column -> Maybe (Either DataFrameException Column)
tryMaybeWrap _onResult col@(Column (lt :: LogicalType c) pa)
    | AllValid <- arrayValidity pa =
        case testEquality (typeRep @b) (typeRep @(Maybe c)) of
            Just Refl -> Just $ Right (ensureNullable col)
            Nothing ->
                case testEquality (typeRep @b) (typeRep @(Maybe (Maybe c))) of
                    Just _ -> Just $ Right (ensureNullable col)
                    Nothing -> Nothing
    | otherwise = Nothing

castMismatch ::
    forall src tgt.
    (Typeable src, Typeable tgt) =>
    Either DataFrameException Column
castMismatch =
    Left $
        TypeMismatchException
            MkTypeErrorContext
                { userType = Right (typeRep @tgt)
                , expectedType = Right (typeRep @src)
                , callingFunctionName = Just "cast"
                , errorColumnName = Nothing
                }
