{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module Operations.Nullable where

import Control.Exception (SomeException, evaluate, try)
import Data.Function ((&))
import qualified Data.Text as T
import qualified Data.Vector as V
import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Expression.Operators (as, (.*), (.+), (.-), (./), (.==))
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.DataFrame as DI
import DataFrame.Internal.Expression (Expr)
import qualified DataFrame.Typed as DT
import qualified DataFrame.Typed.Expr as TE
import DataFrame.Typed.Types (TExpr (..))

import Test.HUnit

-- DataFrame with one plain Int column and one Maybe Int column
testData :: D.DataFrame
testData =
    D.fromColumns
        [ "x" =: ([1, 2, 3] :: [Int])
        , ("y", DI.fromVector (V.fromList [Just 10, Nothing, Just 30 :: Maybe Int]))
        ]

-- | col @Int .+ col @(Maybe Int)  should give Maybe Int column
addIntMaybeInt :: Test
addIntMaybeInt =
    TestCase
        ( assertEqual
            "Int .+ Maybe Int = Maybe Int"
            (Just $ DI.fromVector (V.fromList [Just 11, Nothing, Just 33 :: Maybe Int]))
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.int "x" .+ F.maybeInt "y")
                    testData
            )
        )

-- | col @(Maybe Int) .+ col @Int  should give Maybe Int column
addMaybeIntInt :: Test
addMaybeIntInt =
    TestCase
        ( assertEqual
            "Maybe Int .+ Int = Maybe Int"
            (Just $ DI.fromVector (V.fromList [Just 11, Nothing, Just 33 :: Maybe Int]))
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.maybeInt "y" .+ F.int "x")
                    testData
            )
        )

-- | col @Int .+ col @Int  (same-type non-nullable) should give Int column
addIntInt :: Test
addIntInt =
    TestCase
        ( assertEqual
            "Int .+ Int = Int (non-nullable preserved)"
            (Just $ DI.fromList [2, 4, 6 :: Int])
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.int "x" .+ F.int "x")
                    testData
            )
        )

-- | col @(Maybe Int) .+ col @(Maybe Int)  should give Maybe Int column
addMaybeMaybe :: Test
addMaybeMaybe =
    TestCase
        ( assertEqual
            "Maybe Int .+ Maybe Int = Maybe Int"
            (Just $ DI.fromVector (V.fromList [Just 20, Nothing, Just 60 :: Maybe Int]))
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.maybeInt "y" .+ F.maybeInt "y")
                    testData
            )
        )

-- | Subtraction: Int .- Maybe Int
subIntMaybeInt :: Test
subIntMaybeInt =
    TestCase
        ( assertEqual
            "Int .- Maybe Int = Maybe Int"
            ( Just $
                DI.fromVector (V.fromList [Just (-9), Nothing, Just (-27) :: Maybe Int])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.int "x" .- F.maybeInt "y")
                    testData
            )
        )

-- | Comparison: Int .== Maybe Int gives Maybe Bool
eqIntMaybeInt :: Test
eqIntMaybeInt =
    TestCase
        ( assertEqual
            "Int .== Maybe Int = Maybe Bool"
            ( Just $
                DI.fromVector (V.fromList [Just False, Nothing, Just False :: Maybe Bool])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.int "x" .== F.maybeInt "y" :: Expr (Maybe Bool))
                    testData
            )
        )

-- | Comparison: Int .== Int  gives plain Bool (backwards compatible)
eqIntInt :: Test
eqIntInt =
    TestCase
        ( assertEqual
            "Int .== Int = Bool (non-nullable, backwards compatible)"
            (Just $ DI.fromList [True, False, False :: Bool])
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.int "x" .== F.lit (1 :: Int) :: Expr Bool)
                    testData
            )
        )

-- | nullLift negate on Maybe Int propagates Nothing
nullLiftMaybeInt :: Test
nullLiftMaybeInt =
    TestCase
        ( assertEqual
            "nullLift negate (Maybe Int) propagates Nothing"
            ( Just $
                DI.fromVector (V.fromList [Just (-10), Nothing, Just (-30) :: Maybe Int])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.nullLift negate (F.maybeInt "y") :: Expr (Maybe Int))
                    testData
            )
        )

-- | nullLift negate on plain Int — no Nothing, plain result
nullLiftInt :: Test
nullLiftInt =
    TestCase
        ( assertEqual
            "nullLift negate (Int) gives Int column"
            (Just $ DI.fromList [-1, -2, -3 :: Int])
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.nullLift negate (F.int "x") :: Expr Int)
                    testData
            )
        )

-- | nullLift2 (+) Int (Maybe Int) → Maybe Int
nullLift2IntMaybeInt :: Test
nullLift2IntMaybeInt =
    TestCase
        ( assertEqual
            "nullLift2 (+) Int (Maybe Int) = Maybe Int"
            (Just $ DI.fromVector (V.fromList [Just 11, Nothing, Just 33 :: Maybe Int]))
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.nullLift2 (+) (F.int "x") (F.maybeInt "y") :: Expr (Maybe Int))
                    testData
            )
        )

-- | nullLift2 (+) (Maybe Int) Int → Maybe Int
nullLift2MaybeIntInt :: Test
nullLift2MaybeIntInt =
    TestCase
        ( assertEqual
            "nullLift2 (+) (Maybe Int) Int = Maybe Int"
            (Just $ DI.fromVector (V.fromList [Just 11, Nothing, Just 33 :: Maybe Int]))
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.nullLift2 (+) (F.maybeInt "y") (F.int "x") :: Expr (Maybe Int))
                    testData
            )
        )

-- | nullLift2 (+) Int Int → plain Int
nullLift2IntInt :: Test
nullLift2IntInt =
    TestCase
        ( assertEqual
            "nullLift2 (+) Int Int = Int (non-nullable)"
            (Just $ DI.fromList [2, 4, 6 :: Int])
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.nullLift2 (+) (F.int "x") (F.int "x") :: Expr Int)
                    testData
            )
        )

-- DataFrame with Int, Maybe Int, Double, Maybe Double columns
crossData :: D.DataFrame
crossData =
    D.fromColumns
        [ "x" =: ([1, 2, 3] :: [Int])
        , ("y", DI.fromVector (V.fromList [Just 10, Nothing, Just 30 :: Maybe Int]))
        , "d" =: ([1.5, 2.5, 3.5] :: [Double])
        ,
            ( "md"
            , DI.fromVector (V.fromList [Just 10.5, Nothing, Just 30.5 :: Maybe Double])
            )
        ]

-- | col @Int .+ col @Double → Double
addIntDouble :: Test
addIntDouble =
    TestCase
        ( assertEqual
            "Int .+ Double = Double"
            (Just $ DI.fromList [2.5, 4.5, 6.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .+ F.double "d") crossData
            )
        )

-- | col @Double .+ col @Int → Double
addDoubleInt :: Test
addDoubleInt =
    TestCase
        ( assertEqual
            "Double .+ Int = Double"
            (Just $ DI.fromList [2.5, 4.5, 6.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.double "d" .+ F.int "x") crossData
            )
        )

-- | col @(Maybe Int) .+ col @Double → Maybe Double
addMaybeIntDouble :: Test
addMaybeIntDouble =
    TestCase
        ( assertEqual
            "Maybe Int .+ Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 11.5, Nothing, Just 33.5 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.maybeInt "y" .+ F.double "d") crossData
            )
        )

-- | col @Int .+ col @(Maybe Double) → Maybe Double
addIntMaybeDouble :: Test
addIntMaybeDouble =
    TestCase
        ( assertEqual
            "Int .+ Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 11.5, Nothing, Just 33.5 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .+ F.maybeDouble "md") crossData
            )
        )

-- | col @(Maybe Int) .+ col @(Maybe Double) → Maybe Double
addMaybeIntMaybeDouble :: Test
addMaybeIntMaybeDouble =
    TestCase
        ( assertEqual
            "Maybe Int .+ Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 20.5, Nothing, Just 60.5 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.maybeInt "y" .+ F.maybeDouble "md")
                    crossData
            )
        )

-- | col @Int .- col @Double → Double
subIntDouble :: Test
subIntDouble =
    TestCase
        ( assertEqual
            "Int .- Double = Double"
            (Just $ DI.fromList [-0.5, -0.5, -0.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .- F.double "d") crossData
            )
        )

-- | col @Int .* col @Double → Double
mulIntDouble :: Test
mulIntDouble =
    TestCase
        ( assertEqual
            "Int .* Double = Double"
            (Just $ DI.fromList [1.5, 5.0, 10.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .* F.double "d") crossData
            )
        )

-- | col @Double .- col @Int → Double
subDoubleInt :: Test
subDoubleInt =
    TestCase
        ( assertEqual
            "Double .- Int = Double"
            (Just $ DI.fromList [0.5, 0.5, 0.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.double "d" .- F.int "x") crossData
            )
        )

-- | col @(Maybe Int) .- col @Double → Maybe Double
subMaybeIntDouble :: Test
subMaybeIntDouble =
    TestCase
        ( assertEqual
            "Maybe Int .- Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 8.5, Nothing, Just 26.5 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.maybeInt "y" .- F.double "d") crossData
            )
        )

-- | col @Int .- col @(Maybe Double) → Maybe Double
subIntMaybeDouble :: Test
subIntMaybeDouble =
    TestCase
        ( assertEqual
            "Int .- Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector
                    (V.fromList [Just (-9.5), Nothing, Just (-27.5) :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .- F.maybeDouble "md") crossData
            )
        )

-- | col @(Maybe Int) .- col @(Maybe Double) → Maybe Double
subMaybeIntMaybeDouble :: Test
subMaybeIntMaybeDouble =
    TestCase
        ( assertEqual
            "Maybe Int .- Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector
                    (V.fromList [Just (-0.5), Nothing, Just (-0.5) :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.maybeInt "y" .- F.maybeDouble "md")
                    crossData
            )
        )

-- | col @Double .* col @Int → Double
mulDoubleInt :: Test
mulDoubleInt =
    TestCase
        ( assertEqual
            "Double .* Int = Double"
            (Just $ DI.fromList [1.5, 5.0, 10.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.double "d" .* F.int "x") crossData
            )
        )

-- | col @(Maybe Int) .* col @Double → Maybe Double
mulMaybeIntDouble :: Test
mulMaybeIntDouble =
    TestCase
        ( assertEqual
            "Maybe Int .* Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 15.0, Nothing, Just 105.0 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.maybeInt "y" .* F.double "d") crossData
            )
        )

-- | col @Int .* col @(Maybe Double) → Maybe Double
mulIntMaybeDouble :: Test
mulIntMaybeDouble =
    TestCase
        ( assertEqual
            "Int .* Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 10.5, Nothing, Just 91.5 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" .* F.maybeDouble "md") crossData
            )
        )

-- | col @(Maybe Int) .* col @(Maybe Double) → Maybe Double
mulMaybeIntMaybeDouble :: Test
mulMaybeIntMaybeDouble =
    TestCase
        ( assertEqual
            "Maybe Int .* Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 105.0, Nothing, Just 915.0 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive
                    "result"
                    (F.maybeInt "y" .* F.maybeDouble "md")
                    crossData
            )
        )

-- Division tests use clean-dividing data: x=[2,4,6], d=[1,2,3]
divData :: D.DataFrame
divData =
    D.fromColumns
        [ "x" =: ([2, 4, 6] :: [Int])
        , ("y", DI.fromVector (V.fromList [Just 4, Nothing, Just 6 :: Maybe Int]))
        , "d" =: ([1.0, 2.0, 3.0] :: [Double])
        ,
            ( "md"
            , DI.fromVector (V.fromList [Just 1.0, Nothing, Just 3.0 :: Maybe Double])
            )
        ]

-- | col @Int ./ col @Double → Double
divIntDouble :: Test
divIntDouble =
    TestCase
        ( assertEqual
            "Int ./ Double = Double"
            (Just $ DI.fromList [2.0, 2.0, 2.0 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" ./ F.double "d") divData
            )
        )

-- | col @Double ./ col @Int → Double
divDoubleInt :: Test
divDoubleInt =
    TestCase
        ( assertEqual
            "Double ./ Int = Double"
            (Just $ DI.fromList [0.5, 0.5, 0.5 :: Double])
            ( DI.getColumn "result" $
                D.derive "result" (F.double "d" ./ F.int "x") divData
            )
        )

-- | col @(Maybe Int) ./ col @Double → Maybe Double
divMaybeIntDouble :: Test
divMaybeIntDouble =
    TestCase
        ( assertEqual
            "Maybe Int ./ Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 4.0, Nothing, Just 2.0 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.maybeInt "y" ./ F.double "d") divData
            )
        )

-- | col @Int ./ col @(Maybe Double) → Maybe Double
divIntMaybeDouble :: Test
divIntMaybeDouble =
    TestCase
        ( assertEqual
            "Int ./ Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 2.0, Nothing, Just 2.0 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.int "x" ./ F.maybeDouble "md") divData
            )
        )

-- | col @(Maybe Int) ./ col @(Maybe Double) → Maybe Double
divMaybeIntMaybeDouble :: Test
divMaybeIntMaybeDouble =
    TestCase
        ( assertEqual
            "Maybe Int ./ Maybe Double = Maybe Double"
            ( Just $
                DI.fromVector (V.fromList [Just 4.0, Nothing, Just 2.0 :: Maybe Double])
            )
            ( DI.getColumn "result" $
                D.derive "result" (F.maybeInt "y" ./ F.maybeDouble "md") divData
            )
        )

type CrossSchema =
    '[ '("x", Int)
     , '("y", Maybe Int)
     , '("d", Double)
     , '("md", Maybe Double)
     ]

typedCrossData :: DT.TypedDataFrame CrossSchema
typedCrossData =
    either (error . show) id $
        DT.freezeWithError @CrossSchema crossData

-- | Typed: col @"x" .+ col @"d"  → Double
typedAddIntDouble :: Test
typedAddIntDouble =
    TestCase
        ( assertEqual
            "Typed: Int .+ Double = Double"
            [2.5, 4.5, 6.5 :: Double]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"x" TE..+ TE.col @"d") typedCrossData
            )
        )

-- | Typed: col @"y" .+ col @"d"  → Maybe Double
typedAddMaybeIntDouble :: Test
typedAddMaybeIntDouble =
    TestCase
        ( assertEqual
            "Typed: Maybe Int .+ Double = Maybe Double"
            [Just 11.5, Nothing, Just 33.5]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"y" TE..+ TE.col @"d") typedCrossData
            )
        )

-- | Typed: col @"x" .+ col @"md"  → Maybe Double
typedAddIntMaybeDouble :: Test
typedAddIntMaybeDouble =
    TestCase
        ( assertEqual
            "Typed: Int .+ Maybe Double = Maybe Double"
            [Just 11.5, Nothing, Just 33.5]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"x" TE..+ TE.col @"md") typedCrossData
            )
        )

-- | Typed: col @"y" .+ col @"md"  → Maybe Double
typedAddMaybeIntMaybeDouble :: Test
typedAddMaybeIntMaybeDouble =
    TestCase
        ( assertEqual
            "Typed: Maybe Int .+ Maybe Double = Maybe Double"
            [Just 20.5, Nothing, Just 60.5]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"y" TE..+ TE.col @"md") typedCrossData
            )
        )

-- | Typed: col @"x" .- col @"d"  → Double
typedSubIntDouble :: Test
typedSubIntDouble =
    TestCase
        ( assertEqual
            "Typed: Int .- Double = Double"
            [-0.5, -0.5, -0.5 :: Double]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"x" TE..- TE.col @"d") typedCrossData
            )
        )

-- | Typed: col @"x" .* col @"d"  → Double
typedMulIntDouble :: Test
typedMulIntDouble =
    TestCase
        ( assertEqual
            "Typed: Int .* Double = Double"
            [1.5, 5.0, 10.5 :: Double]
            ( DT.columnAsList @"result" $
                DT.derive @"result" (TE.col @"x" TE..* TE.col @"d") typedCrossData
            )
        )

type TestSchema = '[ '("x", Int), '("y", Maybe Int)]

typedTestData :: DT.TypedDataFrame TestSchema
typedTestData =
    either (error . show) id $
        DT.freezeWithError @TestSchema testData

-- | Typed: col @"x" .+ col @"y"  should give Maybe Int column
typedAddIntMaybeInt :: Test
typedAddIntMaybeInt =
    TestCase
        ( assertEqual
            "Typed: Int .+ Maybe Int = Maybe Int"
            [Just 11, Nothing, Just 33]
            ( DT.columnAsList @"result" $
                DT.derive
                    @"result"
                    (TE.col @"x" TE..+ TE.col @"y")
                    typedTestData
            )
        )

-- | Typed: nullLift negate on Maybe Int propagates Nothing
typedNullLiftMaybeInt :: Test
typedNullLiftMaybeInt =
    TestCase
        ( assertEqual
            "Typed nullLift negate (Maybe Int) propagates Nothing"
            [Just (-10), Nothing, Just (-30 :: Int)]
            ( DT.columnAsList @"result" $
                DT.derive
                    @"result"
                    (TE.nullLift negate (TE.col @"y") :: TExpr TestSchema (Maybe Int))
                    typedTestData
            )
        )

-- | Typed: nullLift negate on plain Int
typedNullLiftInt :: Test
typedNullLiftInt =
    TestCase
        ( assertEqual
            "Typed nullLift negate (Int) gives Int column"
            [-1, -2, -3 :: Int]
            ( DT.columnAsList @"result" $
                DT.derive
                    @"result"
                    (TE.nullLift negate (TE.col @"x") :: TExpr TestSchema Int)
                    typedTestData
            )
        )

-- | Typed: nullLift2 (+) col @"x" col @"y" → Maybe Int
typedNullLift2IntMaybeInt :: Test
typedNullLift2IntMaybeInt =
    TestCase
        ( assertEqual
            "Typed nullLift2 (+) Int (Maybe Int) = Maybe Int"
            [Just 11, Nothing, Just 33 :: Maybe Int]
            ( DT.columnAsList @"result" $
                DT.derive
                    @"result"
                    (TE.nullLift2 (+) (TE.col @"x") (TE.col @"y") :: TExpr TestSchema (Maybe Int))
                    typedTestData
            )
        )

-- | Typed: col @"y" .== col @"y"  should give Maybe Bool column
typedEqMaybeMaybe :: Test
typedEqMaybeMaybe =
    TestCase
        ( assertEqual
            "Typed: Maybe Int .== Maybe Int = Maybe Bool"
            [Just True, Nothing, Just True]
            ( DT.columnAsList @"result" $
                DT.derive
                    @"result"
                    (TE.col @"y" TE..== TE.col @"y")
                    typedTestData
            )
        )

-- | apply negate to a Maybe Int column — should fmap over inner values
applyFmapMaybeInt :: Test
applyFmapMaybeInt =
    TestCase
        ( assertEqual
            "apply negate to Maybe Int column fmaps"
            (Just $ DI.fromVector (V.fromList [Just (-10), Nothing, Just (-30 :: Int)]))
            ( DI.getColumn "y" $
                D.apply @Int negate "y" testData
            )
        )

-- | apply to a plain Int column still works
applyPlainInt :: Test
applyPlainInt =
    TestCase
        ( assertEqual
            "apply negate to plain Int column still works"
            (Just $ DI.fromList [-1, -2, -3 :: Int])
            ( DI.getColumn "x" $
                D.apply @Int negate "x" testData
            )
        )

-- | Interleaved, so grouping's row permutation is not the identity.
interleavedKeys :: [T.Text]
interleavedKeys = ["a", "b", "a", "b", "a", "b", "a", "b"]

-- | Group @a@ holds 1,2,3,4; group @b@ is entirely null.
nullsInOneGroupValues :: [Maybe Double]
nullsInOneGroupValues =
    [Just 1, Nothing, Just 2, Nothing, Just 3, Nothing, Just 4, Nothing]

nullsInOneGroup :: D.DataFrame
nullsInOneGroup =
    D.fromColumns
        [ "k" =: interleavedKeys
        , ("v", DI.fromVector (V.fromList nullsInOneGroupValues))
        ]

-- | Group @a@ sums to 7, group @b@ to 40.
nullsInBothGroupsValues :: [Maybe Double]
nullsInBothGroupsValues =
    [Just 1, Just 10, Just 2, Nothing, Nothing, Just 30, Just 4, Nothing]

nullsInBothGroups :: D.DataFrame
nullsInBothGroups =
    D.fromColumns
        [ "k" =: interleavedKeys
        , ("v", DI.fromVector (V.fromList nullsInBothGroupsValues))
        ]

sumGroupedNullable :: D.DataFrame -> D.DataFrame
sumGroupedNullable df =
    df
        & D.groupBy ["k"]
        & D.aggregate [F.sumMaybe (F.maybeDouble "v") `as` "s"]
        & D.sortBy [D.Asc (F.text "k")]

expectedGroupSums :: [Double] -> D.DataFrame
expectedGroupSums sums =
    D.fromColumns
        [ "k" =: (["a", "b"] :: [T.Text])
        , "s" =: sums
        ]

sumMaybeOverInterleavedGroups :: Test
sumMaybeOverInterleavedGroups =
    TestCase
        ( assertEqual
            "sumMaybe sums each group's own non-null values"
            (expectedGroupSums [10.0, 0.0])
            (sumGroupedNullable nullsInOneGroup)
        )

sumMaybeWithNullsInEveryGroup :: Test
sumMaybeWithNullsInEveryGroup =
    TestCase
        ( assertEqual
            "sumMaybe skips nulls in every group, not just one"
            (expectedGroupSums [7.0, 40.0])
            (sumGroupedNullable nullsInBothGroups)
        )

-- | One nullable aggregate per group of @k@, as a frame sorted by key.
groupedNullableStat ::
    (Expr (Maybe Double) -> Expr (Maybe Double)) -> D.DataFrame -> D.DataFrame
groupedNullableStat stat df =
    df
        & D.groupBy ["k"]
        & D.aggregate [stat (F.maybeDouble "v") `as` "s"]
        & D.sortBy [D.Asc (F.text "k")]

expectedGroupStats :: [Maybe Double] -> D.DataFrame
expectedGroupStats stats =
    D.fromColumns
        [ "k" =: (["a", "b"] :: [T.Text])
        , "s" =: stats
        ]

groupedStatCase ::
    String ->
    (Expr (Maybe Double) -> Expr (Maybe Double)) ->
    D.DataFrame ->
    [Maybe Double] ->
    Test
groupedStatCase label stat df expected =
    TestCase
        (assertEqual label (expectedGroupStats expected) (groupedNullableStat stat df))

meanMaybeSkipsNullsPerGroup :: Test
meanMaybeSkipsNullsPerGroup =
    groupedStatCase
        "meanMaybe divides by each group's non-null count"
        F.meanMaybe
        nullsInBothGroups
        [Just (7 / 3), Just 20]

meanMaybeAllNullGroup :: Test
meanMaybeAllNullGroup =
    groupedStatCase
        "meanMaybe of an all-null group is Nothing"
        F.meanMaybe
        nullsInOneGroup
        [Just 2.5, Nothing]

-- | A compound argument takes the per-group fold, not the bare-column one.
meanMaybeOfCompoundExpr :: Test
meanMaybeOfCompoundExpr =
    groupedStatCase
        "meanMaybe of a compound nullable expression"
        (\v -> F.meanMaybe (v .+ v))
        nullsInBothGroups
        [Just (14 / 3), Just 40]

medianMaybeSkipsNullsPerGroup :: Test
medianMaybeSkipsNullsPerGroup =
    groupedStatCase
        "medianMaybe takes the median of each group's non-null values"
        F.medianMaybe
        nullsInBothGroups
        [Just 2, Just 20]

medianMaybeAllNullGroup :: Test
medianMaybeAllNullGroup =
    groupedStatCase
        "medianMaybe of an all-null group is Nothing"
        F.medianMaybe
        nullsInOneGroup
        [Just 2.5, Nothing]

-- | Group @a@ holds 1 and 3 around a null; group @b@ is entirely null.
stddevFrame :: D.DataFrame
stddevFrame =
    D.fromColumns
        [ "k" =: (["a", "a", "a", "b"] :: [T.Text])
        ,
            ( "v"
            , DI.fromVector
                (V.fromList [Just 1, Nothing, Just 3, Nothing :: Maybe Double])
            )
        ]

stddevMaybeSkipsNulls :: Test
stddevMaybeSkipsNulls =
    groupedStatCase
        "stddevMaybe skips nulls; an all-null group is Nothing"
        F.stddevMaybe
        stddevFrame
        [Just (sqrt 2), Nothing]

nullableDoubles :: [Maybe Double] -> D.DataFrame
nullableDoubles xs = D.fromColumns [("v", DI.fromVector (V.fromList xs))]

standaloneMeanMaybe :: Test
standaloneMeanMaybe =
    TestList
        [ TestCase
            ( assertEqual
                "meanMaybe divides by the non-null count"
                (Just 9.4)
                (D.meanMaybe (F.maybeDouble "v") nullsInBothGroups)
            )
        , TestCase
            ( assertEqual
                "meanMaybe of an all-null column is Nothing"
                Nothing
                (D.meanMaybe (F.maybeDouble "v") (nullableDoubles [Nothing, Nothing]))
            )
        , TestCase
            ( assertEqual
                "meanMaybe of a nullable column without nulls"
                (Just 2)
                (D.meanMaybe (F.maybeDouble "v") (nullableDoubles [Just 1, Just 3]))
            )
        , TestCase
            ( assertEqual
                "meanMaybe of a nullable Int column"
                (Just 2.5)
                ( D.meanMaybe
                    (F.maybeInt "n")
                    ( D.fromColumns
                        [("n", DI.fromVector (V.fromList [Just 1, Nothing, Just (4 :: Int)]))]
                    )
                )
            )
        ]

standaloneMedianMaybe :: Test
standaloneMedianMaybe =
    TestList
        [ TestCase
            ( assertEqual
                "medianMaybe takes the median of the non-null values"
                (Just 4)
                (D.medianMaybe (F.maybeDouble "v") nullsInBothGroups)
            )
        , TestCase
            ( assertEqual
                "medianMaybe of an all-null column is Nothing"
                Nothing
                (D.medianMaybe (F.maybeDouble "v") (nullableDoubles [Nothing, Nothing]))
            )
        ]

-- | A missing column is reported, not swallowed into a 'Nothing'.
maybeStatsReportMissingColumn :: Test
maybeStatsReportMissingColumn =
    TestCase $ do
        let df = nullableDoubles [Just 1]
        mean <- try (evaluate (D.meanMaybe (F.maybeDouble "nope") df))
        median <- try (evaluate (D.medianMaybe (F.maybeDouble "nope") df))
        assertBool "meanMaybe throws on a missing column" (threw mean)
        assertBool "medianMaybe throws on a missing column" (threw median)
  where
    threw :: Either SomeException (Maybe Double) -> Bool
    threw = either (const True) (const False)

type AllMaybeSchema =
    '[ '("i", Maybe Int)
     , '("d", Maybe Double)
     , '("s", Maybe T.Text)
     ]

-- | Non-null columns freeze into 'Maybe' schemas with all-valid bitmaps.
freezeNonNullIntoMaybe :: Test
freezeNonNullIntoMaybe = TestCase $ do
    let df =
            D.fromColumns
                [ "i" =: ([1, 2, 3] :: [Int])
                , "d" =: ([1.5, 2.5, 3.5] :: [Double])
                , "s" =: (["a", "b", "c"] :: [T.Text])
                ]
    tdf <- case DT.freezeWithError @AllMaybeSchema df of
        Left err -> assertFailure ("expected freeze to succeed: " ++ T.unpack err)
        Right ok -> pure ok
    assertEqual
        "Maybe Int values"
        [Just 1, Just 2, Just 3]
        (DT.columnAsList @"i" tdf)
    assertEqual
        "Maybe Double values"
        [Just 1.5, Just 2.5, Just 3.5]
        (DT.columnAsList @"d" tdf)
    assertEqual
        "Maybe Text values"
        [Just "a", Just "b", Just "c"]
        (DT.columnAsList @"s" tdf)
    assertEqual
        "derive over promoted Maybe Int"
        [Just (2 :: Int), Just 3, Just 4]
        (DT.columnAsList @"r" (DT.derive @"r" (TE.col @"i" TE..+ TE.lit (1 :: Int)) tdf))
    assertEqual
        "impute over promoted Maybe Int"
        [1, 2, 3 :: Int]
        (DT.columnAsList @"i" (DT.impute @"i" (0 :: Int) tdf))

-- | Empty non-null columns freeze into 'Maybe' schemas without error.
freezeEmptyIntoMaybe :: Test
freezeEmptyIntoMaybe = TestCase $ do
    let df =
            D.fromColumns
                [ "i" =: ([] :: [Int])
                , "d" =: ([] :: [Double])
                , "s" =: ([] :: [T.Text])
                ]
    case DT.freezeWithError @AllMaybeSchema df of
        Left err -> assertFailure ("expected empty freeze to succeed: " ++ T.unpack err)
        Right tdf ->
            assertEqual "empty Maybe Int" ([] :: [Maybe Int]) (DT.columnAsList @"i" tdf)

-- | Nullable columns must still fail to freeze into non-null schemas.
freezeNullableRejectsNonNull :: Test
freezeNullableRejectsNonNull = TestCase $ do
    let df = D.fromColumns ["i" =: ([Just 1, Nothing] :: [Maybe Int])]
    assertBool
        "nullable -> non-null must fail"
        ( case DT.freezeWithError @'[ '("i", Int)] df of
            Left _ -> True
            Right _ -> False
        )
    assertBool
        "Int -> Maybe Double must fail"
        ( case DT.freezeWithError @'[ '("i", Maybe Double)]
            (D.fromColumns ["i" =: ([1, 2] :: [Int])]) of
            Left _ -> True
            Right _ -> False
        )

tests :: [Test]
tests =
    [ TestLabel "sumMaybeOverInterleavedGroups" sumMaybeOverInterleavedGroups
    , TestLabel "sumMaybeWithNullsInEveryGroup" sumMaybeWithNullsInEveryGroup
    , TestLabel "meanMaybeSkipsNullsPerGroup" meanMaybeSkipsNullsPerGroup
    , TestLabel "meanMaybeAllNullGroup" meanMaybeAllNullGroup
    , TestLabel "meanMaybeOfCompoundExpr" meanMaybeOfCompoundExpr
    , TestLabel "medianMaybeSkipsNullsPerGroup" medianMaybeSkipsNullsPerGroup
    , TestLabel "medianMaybeAllNullGroup" medianMaybeAllNullGroup
    , TestLabel "stddevMaybeSkipsNulls" stddevMaybeSkipsNulls
    , TestLabel "standaloneMeanMaybe" standaloneMeanMaybe
    , TestLabel "standaloneMedianMaybe" standaloneMedianMaybe
    , TestLabel "maybeStatsReportMissingColumn" maybeStatsReportMissingColumn
    , TestLabel "addIntMaybeInt" addIntMaybeInt
    , TestLabel "addMaybeIntInt" addMaybeIntInt
    , TestLabel "addIntInt" addIntInt
    , TestLabel "addMaybeMaybe" addMaybeMaybe
    , TestLabel "subIntMaybeInt" subIntMaybeInt
    , TestLabel "eqIntMaybeInt" eqIntMaybeInt
    , TestLabel "eqIntInt" eqIntInt
    , TestLabel "nullLiftMaybeInt" nullLiftMaybeInt
    , TestLabel "nullLiftInt" nullLiftInt
    , TestLabel "nullLift2IntMaybeInt" nullLift2IntMaybeInt
    , TestLabel "nullLift2MaybeIntInt" nullLift2MaybeIntInt
    , TestLabel "nullLift2IntInt" nullLift2IntInt
    , TestLabel "typedAddIntMaybeInt" typedAddIntMaybeInt
    , TestLabel "typedEqMaybeMaybe" typedEqMaybeMaybe
    , TestLabel "typedNullLiftMaybeInt" typedNullLiftMaybeInt
    , TestLabel "typedNullLiftInt" typedNullLiftInt
    , TestLabel "typedNullLift2IntMaybeInt" typedNullLift2IntMaybeInt
    , TestLabel "applyFmapMaybeInt" applyFmapMaybeInt
    , TestLabel "applyPlainInt" applyPlainInt
    , TestLabel "addIntDouble" addIntDouble
    , TestLabel "addDoubleInt" addDoubleInt
    , TestLabel "addMaybeIntDouble" addMaybeIntDouble
    , TestLabel "addIntMaybeDouble" addIntMaybeDouble
    , TestLabel "addMaybeIntMaybeDouble" addMaybeIntMaybeDouble
    , TestLabel "subIntDouble" subIntDouble
    , TestLabel "subDoubleInt" subDoubleInt
    , TestLabel "subMaybeIntDouble" subMaybeIntDouble
    , TestLabel "subIntMaybeDouble" subIntMaybeDouble
    , TestLabel "subMaybeIntMaybeDouble" subMaybeIntMaybeDouble
    , TestLabel "mulIntDouble" mulIntDouble
    , TestLabel "mulDoubleInt" mulDoubleInt
    , TestLabel "mulMaybeIntDouble" mulMaybeIntDouble
    , TestLabel "mulIntMaybeDouble" mulIntMaybeDouble
    , TestLabel "mulMaybeIntMaybeDouble" mulMaybeIntMaybeDouble
    , TestLabel "divIntDouble" divIntDouble
    , TestLabel "divDoubleInt" divDoubleInt
    , TestLabel "divMaybeIntDouble" divMaybeIntDouble
    , TestLabel "divIntMaybeDouble" divIntMaybeDouble
    , TestLabel "divMaybeIntMaybeDouble" divMaybeIntMaybeDouble
    , TestLabel "typedAddIntDouble" typedAddIntDouble
    , TestLabel "typedAddMaybeIntDouble" typedAddMaybeIntDouble
    , TestLabel "typedAddIntMaybeDouble" typedAddIntMaybeDouble
    , TestLabel "typedAddMaybeIntMaybeDouble" typedAddMaybeIntMaybeDouble
    , TestLabel "typedSubIntDouble" typedSubIntDouble
    , TestLabel "typedMulIntDouble" typedMulIntDouble
    , TestLabel "freezeNonNullIntoMaybe" freezeNonNullIntoMaybe
    , TestLabel "freezeEmptyIntoMaybe" freezeEmptyIntoMaybe
    , TestLabel "freezeNullableRejectsNonNull" freezeNullableRejectsNonNull
    ]
