-- | Deliberately not compiled with @-fplugin=LiquidHaskell@ (fail-closed test).
module UnverifiedUDFs (
    fakeSafeDose,
) where

{-@ fakeSafeDose :: x:Double -> {v:Double | v > 0.0 && v <= 100.0} @-}
fakeSafeDose :: Double -> Double
fakeSafeDose _ = -999.0
