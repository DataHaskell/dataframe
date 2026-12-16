{-# LANGUAGE CPP #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Runs with: cabal build --project-file=cabal.project.liquid -f verify liquid-accounts
module Main where

import Data.Function ((&))
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.IO as TIO

import DataFrame.IO.CSV (readCsv)
import DataFrame.Internal.Column (Columnable)
import DataFrame.Liquid.Refine (
    Refinement,
    freezeRefined,
    refine,
    renderRefinementError,
 )
import DataFrame.Typed.Expr (col, lift, lift2)
import DataFrame.Typed.Operations (replaceColumn)
import DataFrame.Typed.Types (TExpr, TypedDataFrame)

type Accounts =
    '[ '("name", Text)
     , '("balance", Double)
     , '("fee", Double)
     , '("rate", Double)
     ]

{-@ type Positive = {v:Double | v > 0}             @-}
{-@ type NonNeg   = {v:Double | v >= 0}            @-}
{-@ type Rate     = {v:Double | 0 <= v && v <= 1}  @-}
{-@ type Name     = {v:Text   | tlen v <= 50}      @-}

{-@ measure tlen :: Text -> Int @-}

{-@ assume textLength :: t:Text -> {v:Int | v == tlen t && v >= 0} @-}
textLength :: Text -> Int
textLength = T.length

{-@ assume stripText :: t:Text -> {v:Text | tlen v <= tlen t} @-}
stripText :: Text -> Text
stripText = T.strip

{-@ isPositive :: x:Double -> {b:Bool | b <=> x > 0} @-}
isPositive :: Double -> Bool
isPositive x = x > 0

{-@ isNonNeg :: x:Double -> {b:Bool | b <=> x >= 0} @-}
isNonNeg :: Double -> Bool
isNonNeg x = x >= 0

{-@ isRate :: x:Double -> {b:Bool | b <=> (0 <= x && x <= 1)} @-}
isRate :: Double -> Bool
isRate x = 0 <= x && x <= 1

{-@ isName :: t:Text -> {b:Bool | b <=> tlen t <= 50} @-}
isName :: Text -> Bool
isName t = textLength t <= 50

accountRefinements :: [Refinement Accounts]
accountRefinements =
    [ refine @"name" "tlen name <= 50" isName
    , refine @"balance" "balance > 0" isPositive
    , refine @"fee" "fee >= 0" isNonNeg
    , refine @"rate" "0 <= rate <= 1" isRate
    ]

{-@ assume name :: TExpr Accounts Name @-}
name :: TExpr Accounts Text
name = col @"name"

{-@ assume balance :: TExpr Accounts Positive @-}
balance :: TExpr Accounts Double
balance = col @"balance"

{-@ assume fee :: TExpr Accounts NonNeg @-}
fee :: TExpr Accounts Double
fee = col @"fee"

{-@ assume rate :: TExpr Accounts Rate @-}
rate :: TExpr Accounts Double
rate = col @"rate"

{-@ data variance TExpr invariant covariant @-}

{-@ setName :: TExpr Accounts Name -> TypedDataFrame Accounts -> TypedDataFrame Accounts @-}
setName ::
    TExpr Accounts Text -> TypedDataFrame Accounts -> TypedDataFrame Accounts
setName = replaceColumn @"name"

{-@ setBalance :: TExpr Accounts Positive -> TypedDataFrame Accounts -> TypedDataFrame Accounts @-}
setBalance ::
    TExpr Accounts Double -> TypedDataFrame Accounts -> TypedDataFrame Accounts
setBalance = replaceColumn @"balance"

{-@ assume liftR :: forall a b <p :: a -> Bool, q :: b -> Bool>.
        (a<p> -> b<q>) -> TExpr cols a<p> -> TExpr cols b<q> @-}
liftR ::
    (Columnable a, Columnable b) => (a -> b) -> TExpr cols a -> TExpr cols b
liftR = lift

{-@ assume lift2R :: forall a b c <p :: a -> Bool, q :: b -> Bool, r :: c -> Bool>.
        (a<p> -> b<q> -> c<r>) -> TExpr cols a<p> -> TExpr cols b<q> -> TExpr cols c<r> @-}
lift2R ::
    (Columnable a, Columnable b, Columnable c) =>
    (a -> b -> c) -> TExpr cols a -> TExpr cols b -> TExpr cols c
lift2R = lift2

-- Compounding interest keeps a positive balance positive.
{-@ addInterest :: Positive -> Rate -> Positive @-}
addInterest :: Double -> Double -> Double
addInterest b r = b + b * r

-- A fee is only charged if it can't overdraw the account.
{-@ applyFee :: Positive -> NonNeg -> Positive @-}
applyFee :: Double -> Double -> Double
applyFee b f
    | f < b = b - f -- removing the guard and leaving just the expression b - f fails.
    | otherwise = 0.1 -- changing to (-1) fails

-- Stripping whitespace never makes a name longer.
{-@ normaliseName :: Name -> Name @-}
normaliseName :: Text -> Text
normaliseName = stripText

monthEnd :: TypedDataFrame Accounts -> TypedDataFrame Accounts
monthEnd df =
    df
        & setName (liftR normaliseName name)
        & setBalance (lift2R addInterest balance rate)
        & setBalance (lift2R applyFee balance fee)

loadAndProcess :: FilePath -> IO ()
loadAndProcess path = do
    putStrLn ("== " <> path)
    raw <- readCsv path
    case freezeRefined @Accounts accountRefinements raw of
        Left err -> TIO.putStrLn (renderRefinementError err)
        Right df -> do
            putStrLn "Boundary check passed. After month-end processing:"
            print (monthEnd df)

main :: IO ()
main = do
    loadAndProcess "dataframe-liquid/data/accounts.csv"
    loadAndProcess "dataframe-liquid/data/accounts_bad.csv"
