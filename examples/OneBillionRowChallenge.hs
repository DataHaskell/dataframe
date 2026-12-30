{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE Strict #-}

module OneBillionRowChallenge (run) where

import qualified DataFrame as D
import qualified DataFrame.Functions as F
import qualified DataFrame.Lazy as L

import Data.Time
import DataFrame.Expression.Operators

run :: IO ()
run = do
    startCalculation <- getCurrentTime
    let names = F.text "names"
        temperature = F.double "temperature"
    df <-
        L.scanCsvStreaming "../../1brc/measurements.csv"
            |> L.groupBy [F.name names]
            |> L.aggregate
                [ F.minimum temperature `as` "minimum"
                , F.mean temperature `as` "mean"
                , F.maximum temperature `as` "maximum"
                ]
            |> L.run
    print $ D.sortBy [D.asc names] df
    endCalculation <- getCurrentTime
    let calculationTime = diffUTCTime endCalculation startCalculation
    putStrLn $ "Calculation Time: " ++ show calculationTime
