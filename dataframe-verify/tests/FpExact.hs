{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans -Wno-unrecognised-pragmas #-}
{-# OPTIONS_GHC -fplugin-opt=DataFrame.Verify:fp-exact #-}
{-# OPTIONS_GHC -fplugin=DataFrame.Verify #-}

{-# HLINT ignore "Unused LANGUAGE pragma" #-}

-- | End-to-end test of @fp-exact@ IEEE-754 verification via the plugin.
module FpExact (
    SafeTemp,
    clampTemp,
) where

import Data.Function ((&))

import DataFrame.Typed.Expr ((.>.))
import qualified DataFrame.Typed.Expr as T
import qualified DataFrame.Typed.Operations as T
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify

[schema|
SafeTemp where
  temp_c : Float where temp_c >= -50.0 && temp_c <= 150.0
|]

-- Verified under exact IEEE-754 binary32 (SFloat32).
clampTemp :: TypedDataFrame SafeTemp -> TypedDataFrame SafeTemp
clampTemp df =
    df
        & T.replaceColumn @"temp_c"
            (T.ifThenElse (T.col @"temp_c" .>. 100.0) 100.0 (T.col @"temp_c"))
