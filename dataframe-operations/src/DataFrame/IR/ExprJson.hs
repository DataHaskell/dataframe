{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE ConstraintKinds #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | JSON wire format for 'Expr' values, decoding and encoding.
module DataFrame.IR.ExprJson (
    SomeExpr (..),
    encodeExpr,
    encodeExprToBytes,
    decodeExprAny,
    decodeExprAt,
    parseSomeExpr,
    typeTagOf,
    withTypeTag,
    withOrdTypeTag,
    withNumTypeTag,
    withFracTypeTag,
    withRealTypeTag,
    withRealUnboxTypeTag,
) where

import Data.Bits (Bits)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BL
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.JSON (object, (.:), (.=))
import qualified DataFrame.JSON as JSON
import Text.Read (readMaybe)
import Type.Reflection (Typeable, typeRep)

import DataFrame.Expression.Operators (
    ifThenElse,
    (.&&.),
    (./=.),
    (.<.),
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
    (.||.),
 )
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (
    AggId (..),
    AggStrategy (..),
    BinOpId (..),
    BinaryOp (binaryId),
    ColRead (..),
    Expr (..),
    MatchBoundary (..),
    Occurrence (..),
    OpRef (..),
    PrimId (..),
    ScanId (..),
    SomeExpr (..),
    UnOpId (..),
    UnaryOp (unaryId),
    aggName,
    aggStrategyId,
    binOpName,
    builtinOf,
    scanStrategyId,
    unOpName,
 )
import DataFrame.Internal.Expression.Reflect (
    Dict (..),
    RealUnbox,
    bitsDict,
    floatingDict,
    fracDict,
    integralDict,
    numDict,
    ordDict,
    readDict,
    realDict,
    realUnboxDict,
 )

-- | Map a Haskell type to its wire-format tag string.
typeTagOf :: forall a. (Typeable a) => Maybe T.Text
typeTagOf
    | Just _ <- testEquality (typeRep @a) (typeRep @Int) = Just "int"
    | Just _ <- testEquality (typeRep @a) (typeRep @Int8) = Just "int8"
    | Just _ <- testEquality (typeRep @a) (typeRep @Int16) = Just "int16"
    | Just _ <- testEquality (typeRep @a) (typeRep @Int32) = Just "int32"
    | Just _ <- testEquality (typeRep @a) (typeRep @Int64) = Just "int64"
    | Just _ <- testEquality (typeRep @a) (typeRep @Word) = Just "word"
    | Just _ <- testEquality (typeRep @a) (typeRep @Word8) = Just "word8"
    | Just _ <- testEquality (typeRep @a) (typeRep @Word16) = Just "word16"
    | Just _ <- testEquality (typeRep @a) (typeRep @Word32) = Just "word32"
    | Just _ <- testEquality (typeRep @a) (typeRep @Word64) = Just "word64"
    | Just _ <- testEquality (typeRep @a) (typeRep @Integer) = Just "integer"
    | Just _ <- testEquality (typeRep @a) (typeRep @Double) = Just "double"
    | Just _ <- testEquality (typeRep @a) (typeRep @Float) = Just "float"
    | Just _ <- testEquality (typeRep @a) (typeRep @Bool) = Just "bool"
    | Just _ <- testEquality (typeRep @a) (typeRep @Char) = Just "char"
    | Just _ <- testEquality (typeRep @a) (typeRep @T.Text) = Just "text"
    | Just _ <- testEquality (typeRep @a) (typeRep @String) = Just "string"
    | Just _ <- testEquality (typeRep @a) (typeRep @[Int]) = Just "[int]"
    | Just _ <- testEquality (typeRep @a) (typeRep @[Double]) = Just "[double]"
    | Just _ <- testEquality (typeRep @a) (typeRep @[Bool]) = Just "[bool]"
    | Just _ <- testEquality (typeRep @a) (typeRep @[T.Text]) = Just "[text]"
    | Just _ <- testEquality (typeRep @a) (typeRep @(Maybe Int)) = Just "maybe_int"
    | Just _ <- testEquality (typeRep @a) (typeRep @(Maybe Double)) =
        Just "maybe_double"
    | Just _ <- testEquality (typeRep @a) (typeRep @(Maybe Bool)) =
        Just "maybe_bool"
    | Just _ <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) =
        Just "maybe_text"
    | otherwise = Nothing

-- | Dispatch on a type tag with a 'Columnable' continuation.
withTypeTag ::
    T.Text ->
    (forall a. (Columnable a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withTypeTag t k = case t of
    "int" -> k (Proxy @Int)
    "int8" -> k (Proxy @Int8)
    "int16" -> k (Proxy @Int16)
    "int32" -> k (Proxy @Int32)
    "int64" -> k (Proxy @Int64)
    "word" -> k (Proxy @Word)
    "word8" -> k (Proxy @Word8)
    "word16" -> k (Proxy @Word16)
    "word32" -> k (Proxy @Word32)
    "word64" -> k (Proxy @Word64)
    "integer" -> k (Proxy @Integer)
    "double" -> k (Proxy @Double)
    "float" -> k (Proxy @Float)
    "bool" -> k (Proxy @Bool)
    "char" -> k (Proxy @Char)
    "text" -> k (Proxy @T.Text)
    "string" -> k (Proxy @String)
    "[int]" -> k (Proxy @[Int])
    "[double]" -> k (Proxy @[Double])
    "[bool]" -> k (Proxy @[Bool])
    "[text]" -> k (Proxy @[T.Text])
    "maybe_int" -> k (Proxy @(Maybe Int))
    "maybe_double" -> k (Proxy @(Maybe Double))
    "maybe_bool" -> k (Proxy @(Maybe Bool))
    "maybe_text" -> k (Proxy @(Maybe T.Text))
    _ -> fail $ "DataFrame.IR.ExprJson: unknown type tag: " <> T.unpack t

-- | Dispatch on a list type tag, providing its element type @e@.
withListTag ::
    T.Text ->
    (forall e. (Columnable e, Columnable [e]) => Proxy e -> JSON.Parser r) ->
    JSON.Parser r
withListTag t k = case t of
    "[int]" -> k (Proxy @Int)
    "[double]" -> k (Proxy @Double)
    "[bool]" -> k (Proxy @Bool)
    "[text]" -> k (Proxy @T.Text)
    _ -> fail $ "DataFrame.IR.ExprJson: expected list type tag, got: " <> T.unpack t

-- | Dispatch on a @Maybe@ type tag, providing its inner type @e@.
withMaybeTag ::
    T.Text ->
    (forall e. (Columnable e, Columnable (Maybe e)) => Proxy e -> JSON.Parser r) ->
    JSON.Parser r
withMaybeTag t k = case t of
    "maybe_int" -> k (Proxy @Int)
    "maybe_double" -> k (Proxy @Double)
    "maybe_bool" -> k (Proxy @Bool)
    "maybe_text" -> k (Proxy @T.Text)
    _ -> fail $ "DataFrame.IR.ExprJson: expected maybe type tag, got: " <> T.unpack t

-- | A tag whose type has the class evidence @dict@ provides.
withClassTag ::
    forall c r.
    (forall a. (Columnable a) => Maybe (Dict (c a))) ->
    String ->
    T.Text ->
    (forall a. (Columnable a, c a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withClassTag dict what t k = withTypeTag t $ \(p :: Proxy a) -> case dict @a of
    Just Dict -> k p
    Nothing ->
        fail $
            "DataFrame.IR.ExprJson: type does not support " <> what <> ": " <> T.unpack t

-- | Types that support 'Ord' (comparison ops).
withOrdTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Ord a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withOrdTypeTag = withClassTag @Ord ordDict "ordering"

-- | Types that support 'Num' (arithmetic).
withNumTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Num a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withNumTypeTag = withClassTag @Num numDict "arithmetic"

-- | Types that support 'Integral' (div/mod).
withIntegralTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Integral a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withIntegralTypeTag = withClassTag @Integral integralDict "integral division"

-- | Types that support 'Bits' (bitwise ops).
withBitsTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Bits a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withBitsTypeTag = withClassTag @Bits bitsDict "bitwise operations"

-- | Types that support 'Fractional' (division).
withFracTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Fractional a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withFracTypeTag = withClassTag @Fractional fracDict "fractional division"

-- | Types that support 'Real' (toDouble sources).
withRealTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Real a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withRealTypeTag = withClassTag @Real realDict "Real (toDouble source)"

-- | Types that support 'Floating'.
withFloatingTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Floating a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withFloatingTypeTag = withClassTag @Floating floatingDict "Floating"

-- | Types that support 'Real' and 'VU.Unbox' (variance, median).
withRealUnboxTypeTag ::
    T.Text ->
    (forall a. (Columnable a, Real a, VU.Unbox a) => Proxy a -> JSON.Parser r) ->
    JSON.Parser r
withRealUnboxTypeTag = withClassTag @RealUnbox realUnboxDict "Real+Unbox (variance/median)"

noWireFormat :: String -> String
noWireFormat ctor =
    "DataFrame.IR.ExprJson.encodeExpr: "
        ++ ctor
        ++ " is not supported in the wire format"

-- | Encode an 'Expr' to JSON, failing on unsupported constructors or operators.
encodeExpr :: forall a. (Columnable a) => Expr a -> Either String JSON.Value
encodeExpr expr = case expr of
    ColWith ExactCol name -> do
        outTag <- requireTypeTag @a
        Right $
            object
                [ "node" .= ("col" :: T.Text)
                , "out_type" .= outTag
                , "name" .= name
                ]
    ColWith (DecodeCol _ _) _ -> Left (noWireFormat "DecodeCol")
    Lit v -> do
        outTag <- requireTypeTag @a
        litVal <- encodeLit @a v
        Right $
            object
                [ "node" .= ("lit" :: T.Text)
                , "out_type" .= outTag
                , "value" .= litVal
                ]
    Var k -> do
        outTag <- requireTypeTag @a
        Right $
            object
                [ "node" .= ("var" :: T.Text)
                , "out_type" .= outTag
                , "index" .= k
                ]
    Unary op (arg :: Expr b) -> do
        outTag <- requireTypeTag @a
        argTag <- requireTypeTag @b
        (opTag, extra) <- recognizeUnary (unaryId op)
        argEnc <- encodeExpr arg
        Right $
            object
                ( [ "node" .= ("unary" :: T.Text)
                  , "out_type" .= outTag
                  , "op" .= opTag
                  , "arg_type" .= argTag
                  , "arg" .= argEnc
                  ]
                    ++ extra
                )
    Binary op (lhs :: Expr c) (rhs :: Expr b) -> do
        outTag <- requireTypeTag @a
        argTag <- requireTypeTag @c
        opTag <- recognizeBinary (binaryId op)
        lEnc <- encodeExpr lhs
        rEnc <- encodeExpr rhs
        Right $
            object
                [ "node" .= ("binary" :: T.Text)
                , "out_type" .= outTag
                , "op" .= opTag
                , "arg_type" .= argTag
                , "lhs" .= lEnc
                , "rhs" .= rEnc
                ]
    If cond th el -> do
        outTag <- requireTypeTag @a
        cEnc <- encodeExpr cond
        tEnc <- encodeExpr th
        eEnc <- encodeExpr el
        Right $
            object
                [ "node" .= ("if" :: T.Text)
                , "out_type" .= outTag
                , "cond" .= cEnc
                , "then" .= tEnc
                , "else" .= eEnc
                ]
    Lam{} -> Left (noWireFormat "Lam")
    Prim{} -> Left (noWireFormat "Prim")
    App{} -> encodeApplied expr
    Aggregation (strat :: AggStrategy a b) (inner :: Expr b) -> do
        outTag <- requireTypeTag @a
        argTag <- requireTypeTag @b
        innerEnc <- encodeExpr inner
        aggTag <- aggStrategyWireName strat
        Right $
            object
                [ "node" .= ("agg" :: T.Text)
                , "out_type" .= outTag
                , "agg" .= aggTag
                , "arg_type" .= argTag
                , "arg" .= innerEnc
                ]
    Scan strat _ -> case builtinOf (scanStrategyId strat) of
        Just SRowNumber ->
            Right $
                object
                    [ "node" .= ("row_number" :: T.Text)
                    , "out_type" .= ("int" :: T.Text)
                    ]
        _ -> Left (noWireFormat "Scan")
    Over names inner -> do
        outTag <- requireTypeTag @a
        innerEnc <- encodeExpr inner
        Right $
            object
                [ "node" .= ("over" :: T.Text)
                , "out_type" .= outTag
                , "partition_by" .= names
                , "arg" .= innerEnc
                ]

requireTypeTag :: forall x. (Typeable x) => Either String T.Text
requireTypeTag = case typeTagOf @x of
    Just t -> Right t
    Nothing ->
        Left $
            "DataFrame.IR.ExprJson.encodeExpr: unsupported type: " <> show (typeRep @x)

-- | Encode a supported applied 'Prim' spine at a 'Columnable' result type.
encodeApplied :: forall a. (Columnable a) => Expr a -> Either String JSON.Value
encodeApplied expr = do
    outTag <- requireTypeTag @a
    case expr of
        App
            (App (App (Prim (Builtin PSubstring) _) (s :: Expr sTy)) (e :: Expr eTy))
            (t :: Expr tTy)
                | Just Refl <- testEquality (typeRep @sTy) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @eTy) (typeRep @Int)
                , Just Refl <- testEquality (typeRep @tTy) (typeRep @T.Text) -> do
                    sEnc <- encodeExpr s
                    eEnc <- encodeExpr e
                    tEnc <- encodeExpr t
                    Right $
                        object
                            [ "node" .= ("prim_app" :: T.Text)
                            , "out_type" .= outTag
                            , "prim" .= ("substring" :: T.Text)
                            , "args" .= [sEnc, eEnc, tEnc]
                            ]
        App (App (Prim (Builtin PFilter) _) (Lam (body :: Expr bTy))) (xs :: Expr xsTy)
            | Just Refl <- testEquality (typeRep @bTy) (typeRep @Bool) -> do
                xsTag <- requireTypeTag @xsTy
                bodyEnc <- encodeExpr body
                xsEnc <- encodeExprFromBody (Just xsTag) xs
                Right $
                    object
                        [ "node" .= ("prim_app" :: T.Text)
                        , "out_type" .= outTag
                        , "prim" .= ("filter" :: T.Text)
                        , "list_type" .= xsTag
                        , "fn_body" .= bodyEnc
                        , "list" .= xsEnc
                        ]
        App (App (Prim (Builtin PMap) _) (Lam (body :: Expr outElem))) (xs :: Expr xsTy) -> do
            xsTag <- requireTypeTag @xsTy
            bodyEnc <- encodeExprFromBody outElemTag body
            xsEnc <- encodeExprFromBody (Just xsTag) xs
            Right $
                object
                    [ "node" .= ("prim_app" :: T.Text)
                    , "out_type" .= outTag
                    , "prim" .= ("map" :: T.Text)
                    , "list_type" .= xsTag
                    , "fn_body" .= bodyEnc
                    , "list" .= xsEnc
                    ]
          where
            outElemTag = typeTagOf @outElem
        App
            ( App
                    (App (Prim (Builtin PFoldl) _) (Lam (Lam (body :: Expr bTy))))
                    (seed :: Expr sTy)
                )
            (xs :: Expr xsTy)
                | Just Refl <- testEquality (typeRep @bTy) (typeRep @a)
                , Just Refl <- testEquality (typeRep @sTy) (typeRep @a) -> do
                    xsTag <- requireTypeTag @xsTy
                    bodyEnc <- encodeExpr body
                    seedEnc <- encodeExpr seed
                    xsEnc <- encodeExprFromBody (Just xsTag) xs
                    Right $
                        object
                            [ "node" .= ("prim_app" :: T.Text)
                            , "out_type" .= outTag
                            , "prim" .= ("foldl" :: T.Text)
                            , "list_type" .= xsTag
                            , "fn_body" .= bodyEnc
                            , "seed" .= seedEnc
                            , "list" .= xsEnc
                            ]
        App
            ( App
                    (App (Prim (Builtin PFoldr) _) (Lam (Lam (body :: Expr bTy))))
                    (seed :: Expr sTy)
                )
            (xs :: Expr xsTy)
                | Just Refl <- testEquality (typeRep @bTy) (typeRep @a)
                , Just Refl <- testEquality (typeRep @sTy) (typeRep @a) -> do
                    xsTag <- requireTypeTag @xsTy
                    bodyEnc <- encodeExpr body
                    seedEnc <- encodeExpr seed
                    xsEnc <- encodeExprFromBody (Just xsTag) xs
                    Right $
                        object
                            [ "node" .= ("prim_app" :: T.Text)
                            , "out_type" .= outTag
                            , "prim" .= ("foldr" :: T.Text)
                            , "list_type" .= xsTag
                            , "fn_body" .= bodyEnc
                            , "seed" .= seedEnc
                            , "list" .= xsEnc
                            ]
        _ -> Left (noWireFormat "App")

-- | Encode a sub-expression whose type tag is known dynamically.
encodeExprFromBody ::
    forall b. (Typeable b) => Maybe T.Text -> Expr b -> Either String JSON.Value
encodeExprFromBody mtag body = case mtag of
    Just "int" | Just Refl <- testEquality (typeRep @b) (typeRep @Int) -> encodeExpr body
    Just "double" | Just Refl <- testEquality (typeRep @b) (typeRep @Double) -> encodeExpr body
    Just "bool" | Just Refl <- testEquality (typeRep @b) (typeRep @Bool) -> encodeExpr body
    Just "text" | Just Refl <- testEquality (typeRep @b) (typeRep @T.Text) -> encodeExpr body
    Just "[int]" | Just Refl <- testEquality (typeRep @b) (typeRep @[Int]) -> encodeExpr body
    Just "[double]" | Just Refl <- testEquality (typeRep @b) (typeRep @[Double]) -> encodeExpr body
    Just "[bool]" | Just Refl <- testEquality (typeRep @b) (typeRep @[Bool]) -> encodeExpr body
    Just "[text]" | Just Refl <- testEquality (typeRep @b) (typeRep @[T.Text]) -> encodeExpr body
    _ ->
        Left
            ("DataFrame.IR.ExprJson.encodeExpr: unsupported type: " <> show (typeRep @b))

-- | Wire-format name for an aggregation strategy.
aggStrategyWireName :: AggStrategy a b -> Either String T.Text
aggStrategyWireName strat = case aggStrategyId strat of
    Builtin ACollect ->
        Left "DataFrame.IR.ExprJson: 'collect' is not supported in the wire format"
    Builtin a -> Right (aggName a)
    Named n -> Right n
    Anonymous l ->
        Left $
            "DataFrame.IR.ExprJson: anonymous aggregation (cannot serialize): "
                <> T.unpack l

-- | Encode an 'Expr' to a strict 'BS.ByteString' of JSON.
encodeExprToBytes ::
    forall a. (Columnable a) => Expr a -> Either String BS.ByteString
encodeExprToBytes e = BL.toStrict . JSON.encode <$> encodeExpr e

encodeLit :: forall a. (Columnable a) => a -> Either String JSON.Value
encodeLit v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        Right $ JSON.toJSON (v :: Int)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) =
        Right $ JSON.toJSON (v :: Int8)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) =
        Right $ JSON.toJSON (v :: Int16)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) =
        Right $ JSON.toJSON (v :: Int32)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) =
        Right $ JSON.toJSON (v :: Int64)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word) =
        Right $ JSON.toJSON (v :: Word)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) =
        Right $ JSON.toJSON (v :: Word8)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) =
        Right $ JSON.toJSON (v :: Word16)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) =
        Right $ JSON.toJSON (v :: Word32)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) =
        Right $ JSON.toJSON (v :: Word64)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) =
        Right $ JSON.toJSON (v :: Integer)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Right $ JSON.toJSON (v :: Double)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Float) =
        Right $ JSON.toJSON (v :: Float)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) =
        Right $ JSON.toJSON (v :: Bool)
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) =
        Right $ JSON.toJSON (v :: T.Text)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Char) =
        Right $ JSON.toJSON [v :: Char]
    | Just Refl <- testEquality (typeRep @a) (typeRep @String) =
        Right $ JSON.toJSON (v :: String)
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Int]) =
        Right $ JSON.toJSON (v :: [Int])
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Double]) =
        Right $ JSON.toJSON (v :: [Double])
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Bool]) =
        Right $ JSON.toJSON (v :: [Bool])
    | Just Refl <- testEquality (typeRep @a) (typeRep @[T.Text]) =
        Right $ JSON.toJSON (v :: [T.Text])
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) =
        Right $ JSON.toJSON (v :: Maybe Int)
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) =
        Right $ JSON.toJSON (v :: Maybe Double)
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Bool)) =
        Right $ JSON.toJSON (v :: Maybe Bool)
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) =
        Right $ JSON.toJSON (v :: Maybe T.Text)
    | otherwise =
        Left $
            "DataFrame.IR.ExprJson.encodeLit: unsupported type: " <> show (typeRep @a)

-- | Wire-format op name of a binary builtin.
recognizeBinary :: OpRef BinOpId -> Either String T.Text
recognizeBinary ident = case ident of
    Builtin op -> case op of
        BNullAdd -> Right "add"
        BNullSub -> Right "sub"
        BNullMul -> Right "mult"
        BNullDiv -> Right "divide"
        BNullAnd -> Right "and"
        BNullOr -> Right "or"
        BPowFrac -> Right "powFrac"
        _
            | op `elem` wireBinary -> Right (binOpName op)
            | otherwise -> unsupported (binOpName op)
    Named n -> unsupported n
    Anonymous l -> unsupported l
  where
    unsupported n =
        Left $
            "DataFrame.IR.ExprJson: unsupported binary op (cannot serialize): "
                <> T.unpack n
    wireBinary =
        [ BAdd
        , BSub
        , BMult
        , BDivide
        , BEq
        , BNeq
        , BLt
        , BLeq
        , BGt
        , BGeq
        , BAnd
        , BOr
        , BExponentiate
        , BLogBase
        , BDiv
        , BMod
        , BPow
        , BMin
        , BMax
        , BContains
        , BBitAnd
        , BBitOr
        , BBitXor
        , BShiftL
        , BShiftR
        , BConcat
        ]

-- | Wire-format op name and optional parameter fields for a unary builtin.
recognizeUnary :: OpRef UnOpId -> Either String (T.Text, [JSON.Pair])
recognizeUnary ident = case ident of
    Builtin op -> case op of
        USplitIndex sep i ->
            Right ("splitIndex", ["params" .= object ["sep" .= sep, "index" .= i]])
        URemoveChars cs ->
            Right ("removeChars", ["params" .= object ["chars" .= cs]])
        UReadIntOr d ->
            Right ("readIntOr", ["params" .= object ["default" .= d]])
        UReformatDate from to ->
            Right ("reformatDate", ["params" .= object ["from" .= from, "to" .= to]])
        UParseNumber ->
            Right ("parseNumber", [])
        URoundNumber off step mode ->
            Right
                ( "roundNumber"
                , ["params" .= object ["offset" .= off, "step" .= step, "mode" .= mode]]
                )
        UFormatNumber desc ->
            Right ("formatNumber", ["params" .= object ["desc" .= desc]])
        UParseDateTime ->
            Right ("parseDateTime", [])
        URoundDateTime off step mode ->
            Right
                ( "roundDateTime"
                , ["params" .= object ["offset" .= off, "step" .= step, "mode" .= mode]]
                )
        UFormatDateTime fmt ->
            Right ("formatDateTime", ["params" .= object ["format" .= fmt]])
        UPositionOf occ regex boundary ->
            Right
                ( "positionOf"
                ,
                    [ "params"
                        .= object
                            [ "occ" .= encodeOcc occ
                            , "regex" .= regex
                            , "after" .= (boundary == AfterMatch)
                            ]
                    ]
                )
        URegexReplace pat repl ->
            Right
                ( "regexReplace"
                , ["params" .= object ["regex" .= pat, "replacement" .= repl]]
                )
        URegexCapture pat grp ->
            Right
                ( "regexCapture"
                , ["params" .= object ["regex" .= pat, "group" .= grp]]
                )
        UJsonExtractText p ->
            Right ("jsonExtractText", ["params" .= object ["path" .= p]])
        UJsonExtractTyped p ty ->
            Right
                ( "jsonExtractTyped"
                , ["params" .= object ["path" .= p, "target_type" .= ty]]
                )
        UListMaximumOr d ->
            Right ("listMaximumOr", ["params" .= object ["default" .= d]])
        UFromMaybe d ->
            Right ("fromMaybe", ["params" .= object ["default" .= d]])
        _
            | op `elem` wireUnary -> Right (unOpName op, [])
            | otherwise -> unsupported (unOpName op)
    Named n -> unsupported n
    Anonymous l -> unsupported l
  where
    encodeOcc First = object ["kind" .= ("first" :: T.Text)]
    encodeOcc Last = object ["kind" .= ("last" :: T.Text)]
    encodeOcc (Nth k) = object ["kind" .= ("nth" :: T.Text), "n" .= k]
    unsupported n =
        Left $
            "DataFrame.IR.ExprJson: unsupported unary op (cannot serialize): "
                <> T.unpack n
    wireUnary =
        [ UNot
        , UNegate
        , UAbs
        , USignum
        , UExp
        , USqrt
        , ULog
        , USin
        , UCos
        , UTan
        , UAsin
        , UAcos
        , UAtan
        , USinh
        , UCosh
        , UAsinh
        , UAcosh
        , UAtanh
        , UToDouble
        , URelu
        , UIsJust
        , UIsNothing
        , UTextLength
        , UComplement
        , UToLower
        , UToUpper
        , UToTitle
        , UStrip
        , UCollapseSpaces
        , UDigits
        , ULetters
        , UCharShape
        , UReadIntMaybe
        , UListSum
        , UListMaximumMaybe
        , UListReverse
        , UListNub
        , UListLength
        , UMd5Hex
        , USha256Hex
        , UUrlDecode
        ]

-- | Decode a JSON value into a 'SomeExpr' using the root @out_type@.
decodeExprAny :: JSON.Value -> Either String SomeExpr
decodeExprAny = JSON.parseEither parseSomeExpr

-- | Decode a JSON value, asserting the result type matches @a@.
decodeExprAt ::
    forall a. (Columnable a) => JSON.Value -> Either String (Expr a)
decodeExprAt v = do
    SomeExpr (expr :: Expr b) <- decodeExprAny v
    case testEquality (typeRep @b) (typeRep @a) of
        Just Refl -> Right expr
        Nothing ->
            Left $
                "DataFrame.IR.ExprJson.decodeExprAt: expected "
                    <> show (typeRep @a)
                    <> " but got "
                    <> show (typeRep @b)

-- | The JSON.Parser entry point, composable with larger JSON parsers.
parseSomeExpr :: JSON.Value -> JSON.Parser SomeExpr
parseSomeExpr = JSON.withObject "Expr" $ \o -> do
    node <- o .: "node" :: JSON.Parser T.Text
    outType <- o .: "out_type" :: JSON.Parser T.Text
    case node of
        "col" -> do
            name <- o .: "name" :: JSON.Parser T.Text
            withTypeTag outType $ \(_ :: Proxy a) ->
                return $ SomeExpr (Col @a name)
        "lit" -> do
            rawVal <- o .: "value"
            withTypeTag outType $ \(_ :: Proxy a) -> do
                litVal <- decodeLit @a rawVal
                return $ SomeExpr (Lit @a litVal)
        "var" -> do
            idx <- o .: "index" :: JSON.Parser Int
            withTypeTag outType $ \(_ :: Proxy a) ->
                return $ SomeExpr (Var @a idx)
        "if" -> do
            rawCond <- o .: "cond"
            rawThen <- o .: "then"
            rawElse <- o .: "else"
            cond <- parseExprAt @Bool rawCond
            withTypeTag outType $ \(_ :: Proxy a) -> do
                thenE <- parseExprAt @a rawThen
                elseE <- parseExprAt @a rawElse
                return $ SomeExpr (ifThenElse cond thenE elseE)
        "unary" -> do
            op <- o .: "op" :: JSON.Parser T.Text
            argType <- o .: "arg_type" :: JSON.Parser T.Text
            rawArg <- o .: "arg"
            parseUnary o op outType argType rawArg
        "binary" -> do
            op <- o .: "op" :: JSON.Parser T.Text
            argType <- o .: "arg_type" :: JSON.Parser T.Text
            rawLhs <- o .: "lhs"
            rawRhs <- o .: "rhs"
            parseBinary op outType argType rawLhs rawRhs
        "prim_app" -> parsePrimApp o outType
        "agg" -> do
            aggTag <- o .: "agg" :: JSON.Parser T.Text
            argType <- o .: "arg_type" :: JSON.Parser T.Text
            rawArg <- o .: "arg"
            parseAgg aggTag outType argType rawArg
        "over" -> do
            names <- o .: "partition_by" :: JSON.Parser [T.Text]
            rawArg <- o .: "arg"
            withTypeTag outType $ \(_ :: Proxy a) -> do
                inner <- parseExprAt @a rawArg
                return $ SomeExpr (F.over names inner)
        "row_number" -> do
            requireTag outType "int"
            return $ SomeExpr F.rowNumber
        other -> fail $ "DataFrame.IR.ExprJson: unknown node kind: " <> T.unpack other

parsePrimApp :: JSON.Object -> T.Text -> JSON.Parser SomeExpr
parsePrimApp o outType = do
    prim <- o .: "prim" :: JSON.Parser T.Text
    case prim of
        "substring" -> do
            requireTag outType "text"
            args <- o .: "args" :: JSON.Parser [JSON.Value]
            case args of
                [rawS, rawE, rawT] -> do
                    s <- parseExprAt @Int rawS
                    e <- parseExprAt @Int rawE
                    t <- parseExprAt @T.Text rawT
                    return $ SomeExpr (F.substring s e t)
                _ -> fail "DataFrame.IR.ExprJson: substring expects 3 args"
        "filter" -> do
            listTag <- o .: "list_type" :: JSON.Parser T.Text
            requireSame outType listTag
            rawBody <- o .: "fn_body"
            rawList <- o .: "list"
            withListTag listTag $ \(_ :: Proxy e) -> do
                body <- parseExprAt @Bool rawBody
                xs <- parseExprAt @[e] rawList
                return $
                    SomeExpr
                        (App (App (Prim (Builtin PFilter) (filter @e)) (Lam @e body)) xs)
        "map" -> do
            listTag <- o .: "list_type" :: JSON.Parser T.Text
            rawBody <- o .: "fn_body"
            rawList <- o .: "list"
            withListTag listTag $ \(_ :: Proxy src) ->
                withListTag outType $ \(_ :: Proxy dst) -> do
                    body <- parseExprAt @dst rawBody
                    xs <- parseExprAt @[src] rawList
                    return $
                        SomeExpr
                            (App (App (Prim (Builtin PMap) (map @src @dst)) (Lam @src body)) xs)
        "foldl" -> do
            listTag <- o .: "list_type" :: JSON.Parser T.Text
            rawBody <- o .: "fn_body"
            rawSeed <- o .: "seed"
            rawList <- o .: "list"
            withListTag listTag $ \(_ :: Proxy e) ->
                withTypeTag outType $ \(_ :: Proxy acc) -> do
                    body <- parseExprAt @acc rawBody
                    seed <- parseExprAt @acc rawSeed
                    xs <- parseExprAt @[e] rawList
                    return $
                        SomeExpr
                            ( App
                                ( App
                                    (App (Prim (Builtin PFoldl) (L.foldl' @[] @acc @e)) (Lam @acc (Lam @e body)))
                                    seed
                                )
                                xs
                            )
        "foldr" -> do
            listTag <- o .: "list_type" :: JSON.Parser T.Text
            rawBody <- o .: "fn_body"
            rawSeed <- o .: "seed"
            rawList <- o .: "list"
            withListTag listTag $ \(_ :: Proxy e) ->
                withTypeTag outType $ \(_ :: Proxy acc) -> do
                    body <- parseExprAt @acc rawBody
                    seed <- parseExprAt @acc rawSeed
                    xs <- parseExprAt @[e] rawList
                    return $
                        SomeExpr
                            ( App
                                ( App
                                    (App (Prim (Builtin PFoldr) (foldr @[] @e @acc)) (Lam @e (Lam @acc body)))
                                    seed
                                )
                                xs
                            )
        other -> fail $ "DataFrame.IR.ExprJson: unsupported prim: " <> T.unpack other

parseExprAt :: forall a. (Columnable a) => JSON.Value -> JSON.Parser (Expr a)
parseExprAt v = do
    SomeExpr (expr :: Expr b) <- parseSomeExpr v
    case testEquality (typeRep @b) (typeRep @a) of
        Just Refl -> return expr
        Nothing ->
            fail $
                "DataFrame.IR.ExprJson: expected "
                    <> show (typeRep @a)
                    <> " but got "
                    <> show (typeRep @b)

decodeLit :: forall a. (Columnable a) => JSON.Value -> JSON.Parser a
decodeLit v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = parseAs @Int v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) = parseAs @Int8 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) = parseAs @Int16 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) = parseAs @Int32 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) = parseAs @Int64 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word) = parseAs @Word v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) = parseAs @Word8 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) = parseAs @Word16 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) = parseAs @Word32 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) = parseAs @Word64 v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) = parseAs @Integer v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) = parseAs @Double v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Float) = parseAs @Float v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) = parseAs @Bool v
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = parseAs @T.Text v
    | Just Refl <- testEquality (typeRep @a) (typeRep @Char) = parseChar v
    | Just Refl <- testEquality (typeRep @a) (typeRep @String) = parseAs @String v
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Int]) = parseAs @[Int] v
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Double]) =
        parseAs @[Double] v
    | Just Refl <- testEquality (typeRep @a) (typeRep @[Bool]) = parseAs @[Bool] v
    | Just Refl <- testEquality (typeRep @a) (typeRep @[T.Text]) =
        parseAs @[T.Text] v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) =
        parseAs @(Maybe Int) v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) =
        parseAs @(Maybe Double) v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Bool)) =
        parseAs @(Maybe Bool) v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) =
        parseAs @(Maybe T.Text) v
    | otherwise =
        fail $
            "DataFrame.IR.ExprJson.decodeLit: unsupported type: " <> show (typeRep @a)

parseAs :: forall b. (JSON.FromJSON b) => JSON.Value -> JSON.Parser b
parseAs = JSON.parseJSON

parseChar :: JSON.Value -> JSON.Parser Char
parseChar v = do
    s <- JSON.parseJSON v :: JSON.Parser T.Text
    case T.unpack s of
        [c] -> return c
        _ ->
            fail $
                "DataFrame.IR.ExprJson: expected single-character string, got: " <> show s

requireTag :: T.Text -> T.Text -> JSON.Parser ()
requireTag actual expected
    | actual == expected = return ()
    | otherwise =
        fail $
            "DataFrame.IR.ExprJson: type mismatch — expected "
                <> T.unpack expected
                <> " but got "
                <> T.unpack actual

requireSame :: T.Text -> T.Text -> JSON.Parser ()
requireSame a b
    | a == b = return ()
    | otherwise =
        fail $
            "DataFrame.IR.ExprJson: type mismatch — "
                <> T.unpack a
                <> " vs "
                <> T.unpack b

parseUnary ::
    JSON.Object ->
    T.Text ->
    T.Text ->
    T.Text ->
    JSON.Value ->
    JSON.Parser SomeExpr
parseUnary o op outType argType rawArg = case op of
    "not" -> do
        requireTag outType "bool"
        requireTag argType "bool"
        SomeExpr . F.not <$> parseExprAt @Bool rawArg
    "negate" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        SomeExpr . negate <$> parseExprAt @a rawArg
    "abs" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        SomeExpr . abs <$> parseExprAt @a rawArg
    "signum" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        SomeExpr . signum <$> parseExprAt @a rawArg
    "relu" -> withNumTypeTag outType $ \(_ :: Proxy a) -> case ordDict @a of
        Just Dict -> do
            requireSame outType argType
            SomeExpr . F.relu <$> parseExprAt @a rawArg
        Nothing -> fail "DataFrame.IR.ExprJson: relu requires Ord"
    "complement" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        SomeExpr . F.complement <$> parseExprAt @w rawArg
    "toDouble" -> do
        requireTag outType "double"
        withRealTypeTag argType $ \(_ :: Proxy a) ->
            SomeExpr . F.toDouble <$> parseExprAt @a rawArg
    "isJust" -> do
        requireTag outType "bool"
        withMaybeTag argType $ \(_ :: Proxy e) ->
            SomeExpr . F.isJust <$> parseExprAt @(Maybe e) rawArg
    "isNothing" -> do
        requireTag outType "bool"
        withMaybeTag argType $ \(_ :: Proxy e) ->
            SomeExpr . F.isNothing <$> parseExprAt @(Maybe e) rawArg
    "fromMaybe" -> do
        params <- o .: "params"
        defTxt <- params .: "default" :: JSON.Parser T.Text
        withTypeTag outType $ \(_ :: Proxy a) -> case readDict @a of
            Just Dict
                | Just defVal <- readMaybe (T.unpack defTxt) -> do
                    arg <- parseExprAt @(Maybe a) rawArg
                    return $ SomeExpr (F.fromMaybe defVal arg)
            _ -> fail "DataFrame.IR.ExprJson: invalid fromMaybe default"
    "textLength" -> do
        requireTag outType "int"
        requireTag argType "text"
        SomeExpr . F.textLength <$> parseExprAt @T.Text rawArg
    "toLower" -> textUnary outType argType rawArg F.toLower
    "toUpper" -> textUnary outType argType rawArg F.toUpper
    "toTitle" -> textUnary outType argType rawArg F.toTitle
    "strip" -> textUnary outType argType rawArg F.strip
    "collapseSpaces" -> textUnary outType argType rawArg F.collapseSpaces
    "digits" -> textUnary outType argType rawArg F.digits
    "letters" -> textUnary outType argType rawArg F.letters
    "charShape" -> textUnary outType argType rawArg F.charShape
    "removeChars" -> do
        params <- o .: "params"
        cs <- params .: "chars" :: JSON.Parser T.Text
        textUnary outType argType rawArg (F.removeChars cs)
    "splitIndex" -> do
        params <- o .: "params"
        sep <- params .: "sep" :: JSON.Parser T.Text
        idx <- params .: "index" :: JSON.Parser Int
        textUnary outType argType rawArg (F.splitIndex sep idx)
    "readIntMaybe" -> do
        requireTag outType "maybe_int"
        requireTag argType "text"
        SomeExpr . F.readIntMaybe <$> parseExprAt @T.Text rawArg
    "readIntOr" -> do
        requireTag outType "int"
        requireTag argType "text"
        params <- o .: "params"
        defVal <- params .: "default" :: JSON.Parser Int
        SomeExpr . F.readIntOr defVal <$> parseExprAt @T.Text rawArg
    "reformatDate" -> do
        params <- o .: "params"
        fromFmt <- params .: "from" :: JSON.Parser T.Text
        toFmt <- params .: "to" :: JSON.Parser T.Text
        textUnary outType argType rawArg (F.reformatDate fromFmt toFmt)
    "regexReplace" -> do
        params <- o .: "params"
        pat <- params .: "regex" :: JSON.Parser T.Text
        repl <- params .: "replacement" :: JSON.Parser T.Text
        textUnary outType argType rawArg (F.regexReplace pat repl)
    "positionOf" -> do
        requireTag outType "int"
        requireTag argType "text"
        params <- o .: "params"
        occObj <- params .: "occ"
        occ <- parseOcc occObj
        regex <- params .: "regex" :: JSON.Parser T.Text
        after <- params .: "after" :: JSON.Parser Bool
        let boundary = if after then AfterMatch else BeforeMatch
        SomeExpr . F.positionOf occ regex boundary <$> parseExprAt @T.Text rawArg
    "listSum" -> withListTag argType $ \(_ :: Proxy e) -> case numDict @e of
        Just Dict -> do
            arg <- parseExprAt @[e] rawArg
            return $ SomeExpr (F.listSum arg)
        Nothing -> fail "DataFrame.IR.ExprJson: listSum requires Num element"
    "listMaximumMaybe" -> withListTag argType $ \(_ :: Proxy e) -> case ordDict @e of
        Just Dict -> do
            arg <- parseExprAt @[e] rawArg
            return $ SomeExpr (F.listMaximumMaybe arg)
        Nothing -> fail "DataFrame.IR.ExprJson: listMaximumMaybe requires Ord"
    "listMaximumOr" -> do
        params <- o .: "params"
        defTxt <- params .: "default" :: JSON.Parser T.Text
        withListTag argType $ \(_ :: Proxy e) -> case (ordDict @e, readDict @e) of
            (Just Dict, Just Dict)
                | Just defVal <- readMaybe @e (T.unpack defTxt) -> do
                    arg <- parseExprAt @[e] rawArg
                    return $ SomeExpr (F.listMaximumOr defVal arg)
            _ -> fail "DataFrame.IR.ExprJson: invalid listMaximumOr default"
    "listReverse" -> withListTag argType $ \(_ :: Proxy e) -> do
        requireSame outType argType
        SomeExpr . F.listReverse <$> parseExprAt @[e] rawArg
    "listNub" -> withListTag argType $ \(_ :: Proxy e) -> do
        requireSame outType argType
        SomeExpr . F.listNub <$> parseExprAt @[e] rawArg
    "listLength" -> do
        requireTag outType "int"
        withListTag argType $ \(_ :: Proxy e) ->
            SomeExpr . F.listLength <$> parseExprAt @[e] rawArg
    "exp" -> floatingUnary outType argType rawArg exp
    "sqrt" -> floatingUnary outType argType rawArg sqrt
    "log" -> floatingUnary outType argType rawArg log
    "sin" -> floatingUnary outType argType rawArg sin
    "cos" -> floatingUnary outType argType rawArg cos
    "tan" -> floatingUnary outType argType rawArg tan
    "asin" -> floatingUnary outType argType rawArg asin
    "acos" -> floatingUnary outType argType rawArg acos
    "atan" -> floatingUnary outType argType rawArg atan
    "sinh" -> floatingUnary outType argType rawArg sinh
    "cosh" -> floatingUnary outType argType rawArg cosh
    "asinh" -> floatingUnary outType argType rawArg asinh
    "acosh" -> floatingUnary outType argType rawArg acosh
    "atanh" -> floatingUnary outType argType rawArg atanh
    "md5Hex" -> textUnary outType argType rawArg F.md5Hex
    "sha256Hex" -> textUnary outType argType rawArg F.sha256Hex
    "urlDecode" -> textUnary outType argType rawArg F.urlDecode
    "regexCapture" -> do
        requireTag outType "maybe_text"
        requireTag argType "text"
        ps <- o .: "params"
        (pat, grp) <-
            JSON.withObject
                "regexCapture params"
                (\po -> (,) <$> (po .: "regex") <*> (po .: "group"))
                ps
        SomeExpr . F.regexCapture pat grp <$> parseExprAt @T.Text rawArg
    "jsonExtractText" -> do
        requireTag outType "maybe_text"
        requireTag argType "text"
        ps <- o .: "params"
        path <- JSON.withObject "jsonExtractText params" (.: "path") ps
        SomeExpr . F.jsonExtractText path <$> parseExprAt @T.Text rawArg
    "jsonExtractTyped" -> do
        requireTag argType "text"
        ps <- o .: "params"
        path <- JSON.withObject "jsonExtractTyped params" (.: "path") ps
        arg <- parseExprAt @T.Text rawArg
        case outType of
            "maybe_int" -> return $ SomeExpr (F.jsonExtractTyped @Int path arg)
            "maybe_double" -> return $ SomeExpr (F.jsonExtractTyped @Double path arg)
            "maybe_bool" -> return $ SomeExpr (F.jsonExtractTyped @Bool path arg)
            "maybe_text" -> return $ SomeExpr (F.jsonExtractTyped @T.Text path arg)
            _ ->
                fail $
                    "DataFrame.IR.ExprJson: unsupported jsonExtractTyped out_type: "
                        <> T.unpack outType
    other -> fail $ "DataFrame.IR.ExprJson: unsupported unary op: " <> T.unpack other

parseOcc :: JSON.Object -> JSON.Parser Occurrence
parseOcc o = do
    kind <- o .: "kind" :: JSON.Parser T.Text
    case kind of
        "first" -> return First
        "last" -> return Last
        "nth" -> Nth <$> (o .: "n" :: JSON.Parser Int)
        other -> fail $ "DataFrame.IR.ExprJson: invalid Occurrence: " <> T.unpack other

textUnary ::
    T.Text ->
    T.Text ->
    JSON.Value ->
    (Expr T.Text -> Expr T.Text) ->
    JSON.Parser SomeExpr
textUnary outType argType rawArg f = do
    requireTag outType "text"
    requireTag argType "text"
    SomeExpr . f <$> parseExprAt @T.Text rawArg

floatingUnary ::
    T.Text ->
    T.Text ->
    JSON.Value ->
    (forall x. (Columnable x, Floating x) => Expr x -> Expr x) ->
    JSON.Parser SomeExpr
floatingUnary outType argType rawArg f = withFloatingTypeTag outType $ \(_ :: Proxy a) -> do
    requireSame outType argType
    arg <- parseExprAt @a rawArg
    return $ SomeExpr (f arg)

parseBinary ::
    T.Text ->
    T.Text ->
    T.Text ->
    JSON.Value ->
    JSON.Value ->
    JSON.Parser SomeExpr
parseBinary op outType argType rawLhs rawRhs = case op of
    "eq" -> do
        requireTag outType "bool"
        withTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l .==. r)
    "neq" -> do
        requireTag outType "bool"
        withTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l ./=. r)
    "lt" -> do
        requireTag outType "bool"
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l .<. r)
    "leq" -> do
        requireTag outType "bool"
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l .<=. r)
    "gt" -> do
        requireTag outType "bool"
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l .>. r)
    "geq" -> do
        requireTag outType "bool"
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            l <- parseExprAt @a rawLhs
            r <- parseExprAt @a rawRhs
            return $ SomeExpr (l .>=. r)
    "and" -> do
        requireTag outType "bool"
        l <- parseExprAt @Bool rawLhs
        r <- parseExprAt @Bool rawRhs
        return $ SomeExpr (l .&&. r)
    "or" -> do
        requireTag outType "bool"
        l <- parseExprAt @Bool rawLhs
        r <- parseExprAt @Bool rawRhs
        return $ SomeExpr (l .||. r)
    "add" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (l + r)
    "sub" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (l - r)
    "mult" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (l * r)
    "divide" -> withFracTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (l / r)
    "div" -> withIntegralTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (F.div l r)
    "mod" -> withIntegralTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (F.mod l r)
    "pow" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @Int rawRhs
        return $ SomeExpr (F.lift2Builtin BPow (^) (Just "^") False 8 l r)
    "min" -> withOrdTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (F.min l r)
    "max" -> withOrdTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (F.max l r)
    "bitAnd" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        l <- parseExprAt @w rawLhs
        r <- parseExprAt @w rawRhs
        return $ SomeExpr (F.bitAnd l r)
    "bitOr" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        l <- parseExprAt @w rawLhs
        r <- parseExprAt @w rawRhs
        return $ SomeExpr (F.bitOr l r)
    "bitXor" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        l <- parseExprAt @w rawLhs
        r <- parseExprAt @w rawRhs
        return $ SomeExpr (F.bitXor l r)
    "shiftL" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        l <- parseExprAt @w rawLhs
        r <- parseExprAt @Int rawRhs
        return $ SomeExpr (F.shiftL l r)
    "shiftR" -> withBitsTypeTag outType $ \(_ :: Proxy w) -> do
        requireSame outType argType
        l <- parseExprAt @w rawLhs
        r <- parseExprAt @Int rawRhs
        return $ SomeExpr (F.shiftR l r)
    "concat" -> do
        requireTag outType "text"
        requireTag argType "text"
        l <- parseExprAt @T.Text rawLhs
        r <- parseExprAt @T.Text rawRhs
        return $ SomeExpr (F.appendText l r)
    "contains" -> do
        requireTag outType "bool"
        requireTag argType "text"
        l <- parseExprAt @T.Text rawLhs
        r <- parseExprAt @T.Text rawRhs
        return $
            SomeExpr (F.lift2Builtin BContains (flip T.isInfixOf) Nothing False 4 l r)
    "exponentiate" -> withFloatingTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (l ** r)
    "logBase" -> withFloatingTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        l <- parseExprAt @a rawLhs
        r <- parseExprAt @a rawRhs
        return $ SomeExpr (logBase l r)
    "nulladd" -> parseBinary "add" outType argType rawLhs rawRhs
    "nullsub" -> parseBinary "sub" outType argType rawLhs rawRhs
    "nullmul" -> parseBinary "mult" outType argType rawLhs rawRhs
    "nulldiv" -> parseBinary "divide" outType argType rawLhs rawRhs
    "nulland" -> parseBinary "and" outType argType rawLhs rawRhs
    "nullor" -> parseBinary "or" outType argType rawLhs rawRhs
    other -> fail $ "DataFrame.IR.ExprJson: unsupported binary op: " <> T.unpack other

-- | Decode an aggregation node by dispatching on its stored aggregation name.
parseAgg :: T.Text -> T.Text -> T.Text -> JSON.Value -> JSON.Parser SomeExpr
parseAgg aggTag outType argType rawArg = case aggTag of
    "count" -> do
        requireTag outType "int"
        withTypeTag argType $ \(_ :: Proxy a) -> do
            arg <- parseExprAt @a rawArg
            return $ SomeExpr (F.count arg)
    "sum" -> withNumTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        arg <- parseExprAt @a rawArg
        return $ SomeExpr (F.sum arg)
    "minimum" -> ordAgg F.minimum
    "maximum" -> ordAgg F.maximum
    "mode" -> ordAgg F.mode
    "mean" -> do
        requireTag outType "double"
        withRealTypeTag argType $ \(_ :: Proxy a) -> do
            arg <- parseExprAt @a rawArg
            return $ SomeExpr (F.mean arg)
    "variance" -> realUnboxAgg F.variance
    "median" -> realUnboxAgg F.median
    "stddev" -> realUnboxAgg F.stddev
    "countDistinct" -> do
        requireTag outType "int"
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            arg <- parseExprAt @a rawArg
            return $ SomeExpr (F.countDistinct arg)
    "arrayAggDistinct" -> do
        withOrdTypeTag argType $ \(_ :: Proxy a) -> do
            requireTag outType ("[" <> argType <> "]")
            arg <- parseExprAt @a rawArg
            return $ SomeExpr (F.arrayAggDistinct arg)
    "collect" ->
        fail "DataFrame.IR.ExprJson: 'collect' is not supported in the wire format"
    other -> fail $ "DataFrame.IR.ExprJson: unsupported aggregation: " <> T.unpack other
  where
    ordAgg ::
        (forall a. (Columnable a, Ord a) => Expr a -> Expr a) ->
        JSON.Parser SomeExpr
    ordAgg op = withOrdTypeTag outType $ \(_ :: Proxy a) -> do
        requireSame outType argType
        arg <- parseExprAt @a rawArg
        return $ SomeExpr (op arg)
    realUnboxAgg ::
        (forall a. (Columnable a, Real a, VU.Unbox a) => Expr a -> Expr Double) ->
        JSON.Parser SomeExpr
    realUnboxAgg op = do
        requireTag outType "double"
        withRealUnboxTypeTag argType $ \(_ :: Proxy a) -> do
            arg <- parseExprAt @a rawArg
            return $ SomeExpr (op arg)
