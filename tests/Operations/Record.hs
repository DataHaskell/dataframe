{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskell #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

module Operations.Record where

import Data.Int (Int64)
import qualified Data.Text as T
import GHC.Generics (Generic)

import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Typed (Schema)
import qualified DataFrame.Typed as DT

import Test.HUnit

-- Basic record with three different-type fields (Int64 / Text / Double).
data Order = Order
    { orderId :: Int64
    , region :: T.Text
    , amount :: Double
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Order)

-- Nullable (Maybe Text -> RNullableBoxed, Maybe Int -> RNullableUnboxed).
data User = User
    { userId :: Int64
    , userName :: Maybe T.Text
    , userAge :: Maybe Int
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''User)

-- Identity-cased: keep the record selector names verbatim.
data Account = Account
    { accountId :: Int64
    , accountName :: T.Text
    }
    deriving (Show, Eq)

$( DT.deriveSchemaFromTypeWith
    DT.defaultSchemaOptions{DT.nameTransform = id}
    ''Account
 )

-- Schema-name override.
data Item = Item
    { itemId :: Int64
    , itemPrice :: Double
    }
    deriving (Show, Eq)

$( DT.deriveSchemaFromTypeWith
    DT.defaultSchemaOptions{DT.schemaTypeName = Just "ItemsSchema"}
    ''Item
 )

-- Wide record (more than zipWith3 can handle).
data Wide = Wide
    { f1 :: Int
    , f2 :: Int
    , f3 :: Int
    , f4 :: Int
    , f5 :: Int
    , f6 :: Int
    , f7 :: Int
    , f8 :: Int
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Wide)

-- Polymorphic record with a single type parameter.
data Box a = Box
    { boxValue :: a
    , boxLabel :: T.Text
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Box)

-- Polymorphic record wrapping the type variable in a type constructor.
data Token a = Token
    { token :: Maybe a
    , global :: Bool
    }
    deriving (Show, Eq)

$( DT.deriveSchemaFromTypeWith
    DT.defaultSchemaOptions{DT.nameTransform = id}
    ''Token
 )

-- Multi-parameter polymorphic record + duplicate polymorphic field types.
data Pair a b = Pair
    { pairLeft :: a
    , pairRight :: a
    , pairMeta :: b
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Pair)

-- Polymorphic newtype record.
newtype Wrapped a = Wrapped
    { unwrapped :: a
    }
    deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Wrapped)

-- Generics opt-in: derive the schema via Generic, not TH.
data Foo = Foo
    { fooId :: Int64
    , fooName :: T.Text
    , fooValue :: Double
    }
    deriving (Show, Eq, Generic)

type FooSchema = DT.SchemaOf Foo

instance DT.HasSchema Foo where
    type Schema Foo = FooSchema
    recordsToColumns = DT.genericToColumns
    recordsFromFrame = DT.genericFromColumns

orderSample :: [Order]
orderSample =
    [ Order 1 "us" 10.0
    , Order 2 "eu" 20.5
    , Order 3 "ap" 30.0
    ]

basicTypedRoundTrip :: Test
basicTypedRoundTrip = TestCase $ do
    let df :: DT.TypedDataFrame OrderSchema
        df = DT.fromRecords orderSample
    case DT.toRecords df of
        Left e -> assertFailure (T.unpack e)
        Right xs -> assertEqual "typed round-trip" orderSample xs

basicUntypedRoundTrip :: Test
basicUntypedRoundTrip = TestCase $ do
    let df = D.fromRecords orderSample
    case D.toRecords df :: Either T.Text [Order] of
        Left e -> assertFailure (T.unpack e)
        Right xs -> assertEqual "untyped round-trip" orderSample xs

emptyRoundTrip :: Test
emptyRoundTrip = TestCase $ do
    let df = D.fromRecords ([] :: [Order])
    case D.toRecords df :: Either T.Text [Order] of
        Left e -> assertFailure (T.unpack e)
        Right xs -> assertEqual "empty round-trip" [] xs

nullableRoundTrip :: Test
nullableRoundTrip = TestCase $ do
    let xs =
            [ User 1 (Just "alice") (Just 30)
            , User 2 Nothing (Just 40)
            , User 3 (Just "carol") Nothing
            , User 4 Nothing Nothing
            ]
        df = D.fromRecords xs
    case D.toRecords df :: Either T.Text [User] of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "nullable round-trip" xs ys

identityRoundTrip :: Test
identityRoundTrip = TestCase $ do
    let xs = [Account 1 "alice", Account 2 "bob"]
        df = D.fromRecords xs
    assertEqual
        "identity column names"
        ["accountId", "accountName"]
        (D.columnNames df)
    case D.toRecords df :: Either T.Text [Account] of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "identity round-trip" xs ys

schemaNameOverride :: Test
schemaNameOverride = TestCase $ do
    let xs = [Item 1 9.99, Item 2 19.99]
        df :: DT.TypedDataFrame ItemsSchema
        df = DT.fromRecords xs
    case DT.toRecords df of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "schema-name override round-trip" xs ys

-- order_id is deliberately Int (not the schema's Int64) to force a mismatch.
typeMismatchError :: Test
typeMismatchError = TestCase $ do
    let badDf =
            D.fromColumns
                [ "order_id" =: ([1, 2, 3] :: [Int])
                , "region" =: (["us", "eu", "ap"] :: [T.Text])
                , "amount" =: ([10.0, 20.5, 30.0] :: [Double])
                ]
    case D.toRecords badDf :: Either T.Text [Order] of
        Right _ -> assertFailure "expected error on type mismatch"
        Left e ->
            assertBool
                ("error should mention order_id, got: " ++ T.unpack e)
                ("order_id" `T.isInfixOf` e)

missingColumnError :: Test
missingColumnError = TestCase $ do
    let badDf =
            D.fromColumns
                [ "region" =: (["us"] :: [T.Text])
                , "amount" =: ([10.0] :: [Double])
                ]
    case D.toRecords badDf :: Either T.Text [Order] of
        Right _ -> assertFailure "expected error on missing column"
        Left e ->
            assertBool
                ("error should mention order_id, got: " ++ T.unpack e)
                ("order_id" `T.isInfixOf` e)

wideRoundTrip :: Test
wideRoundTrip = TestCase $ do
    let xs =
            [ Wide 1 2 3 4 5 6 7 8
            , Wide 9 10 11 12 13 14 15 16
            ]
        df = D.fromRecords xs
    case D.toRecords df :: Either T.Text [Wide] of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "wide round-trip" xs ys

genericRoundTrip :: Test
genericRoundTrip = TestCase $ do
    let xs = [Foo 1 "a" 1.0, Foo 2 "b" 2.5]
        df = D.fromRecords xs
    case D.toRecords df :: Either T.Text [Foo] of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "generic round-trip" xs ys

genericColumnNames :: Test
genericColumnNames = TestCase $ do
    let df = D.fromRecords [Foo 1 "a" 1.0]
    assertEqual
        "generic snake-cased column names"
        ["foo_id", "foo_name", "foo_value"]
        (D.columnNames df)

labelColumnFilter :: Test
labelColumnFilter = TestCase $ do
    let df :: DT.TypedDataFrame OrderSchema
        df = DT.fromRecords orderSample
        usOnly = DT.filter (#region DT..==. "us") df
    case DT.toRecords usOnly of
        Left e -> assertFailure (T.unpack e)
        Right xs ->
            assertEqual
                "#region OverloadedLabel resolves to col @\"region\""
                [Order 1 "us" 10.0]
                xs

polyBoxRoundTrip :: Test
polyBoxRoundTrip = TestCase $ do
    let intBoxes = [Box (1 :: Int) "a", Box 2 "b"]
        dfInt :: DT.TypedDataFrame (BoxSchema Int)
        dfInt = DT.fromRecords intBoxes
    case DT.toRecords dfInt of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "polymorphic Box Int round-trip" intBoxes ys
    let txtBoxes = [Box ("x" :: T.Text) "a", Box "y" "b"]
        dfTxt :: DT.TypedDataFrame (BoxSchema T.Text)
        dfTxt = DT.fromRecords txtBoxes
    case DT.toRecords dfTxt of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "polymorphic Box Text round-trip" txtBoxes ys

polyNestedFieldRoundTrip :: Test
polyNestedFieldRoundTrip = TestCase $ do
    let toks = [Token (Just (10 :: Int)) True, Token Nothing False]
        df :: DT.TypedDataFrame (TokenSchema Int)
        df = DT.fromRecords toks
    case DT.toRecords df of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "polymorphic nested field round-trip" toks ys
    let dfOverridden ::
            DT.TypedDataFrame (DT.SetColumnType "token" (Maybe Int) (TokenSchema ()))
        dfOverridden = DT.fromRecords toks
    case DT.toRecords dfOverridden of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "SetColumnType on polymorphic schema round-trip" toks ys

polyMultiParamRoundTrip :: Test
polyMultiParamRoundTrip = TestCase $ do
    let pairs = [Pair (1 :: Int) 2 ("ok" :: T.Text), Pair 3 4 "done"]
        df :: DT.TypedDataFrame (PairSchema Int T.Text)
        df = DT.fromRecords pairs
    case DT.toRecords df of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "polymorphic Pair round-trip" pairs ys

polyNewtypeRoundTrip :: Test
polyNewtypeRoundTrip = TestCase $ do
    let xs = [Wrapped (1.5 :: Double), Wrapped 2.5]
        df :: DT.TypedDataFrame (WrappedSchema Double)
        df = DT.fromRecords xs
    case DT.toRecords df of
        Left e -> assertFailure (T.unpack e)
        Right ys -> assertEqual "polymorphic newtype round-trip" xs ys

tests :: [Test]
tests =
    [ TestLabel "basicTypedRoundTrip" basicTypedRoundTrip
    , TestLabel "labelColumnFilter" labelColumnFilter
    , TestLabel "basicUntypedRoundTrip" basicUntypedRoundTrip
    , TestLabel "emptyRoundTrip" emptyRoundTrip
    , TestLabel "nullableRoundTrip" nullableRoundTrip
    , TestLabel "identityRoundTrip" identityRoundTrip
    , TestLabel "schemaNameOverride" schemaNameOverride
    , TestLabel "typeMismatchError" typeMismatchError
    , TestLabel "missingColumnError" missingColumnError
    , TestLabel "wideRoundTrip" wideRoundTrip
    , TestLabel "genericRoundTrip" genericRoundTrip
    , TestLabel "genericColumnNames" genericColumnNames
    , TestLabel "polyBoxRoundTrip" polyBoxRoundTrip
    , TestLabel "polyNestedFieldRoundTrip" polyNestedFieldRoundTrip
    , TestLabel "polyMultiParamRoundTrip" polyMultiParamRoundTrip
    , TestLabel "polyNewtypeRoundTrip" polyNewtypeRoundTrip
    ]
