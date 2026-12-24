module Main where

import qualified Chipotle
import qualified OneBillionRowChallenge
import System.Environment (getArgs)

main :: IO ()
main = do
    args <- getArgs
    case args of
        ["chipotle"] -> Chipotle.run
        ["one_billion_row_challenge"] -> OneBillionRowChallenge.run
        _ ->
            putStrLn
                "Usage: examples <chipotle|one_billion_row_challenge [csv-path]>"
