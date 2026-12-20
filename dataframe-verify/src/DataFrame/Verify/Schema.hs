{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Stage 1: vectorized runtime boundary validation using @dataframe-core@'s
module DataFrame.Verify.Schema (
    Rule,
    HasRefinements (..),
    VerifyError (..),
    Violation (..),
    freeze,
    freezeOrThrow,
    freezeWith,
    validate,
    validateWith,
    forget,
    assumeVerified,
    renderVerifyError,
) where

import Control.Exception (Exception, throwIO)
import Data.Kind (Type)
import qualified Data.Text as T
import Data.Type.Equality (testEquality, type (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import GHC.TypeLits (Symbol)
import Type.Reflection (typeRep)

import qualified DataFrame.Internal.Column as C
import DataFrame.Internal.Column.Bitmap (bitmapTestBit)
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Internal.Interpreter (interpret)
import qualified DataFrame.Typed.Core as TC
import DataFrame.Typed.Freeze (freezeWithError, thaw)
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TExpr (..), TypedDataFrame)

-- | A named invariant over schema @cols@: @(originColumnOrWhere, expr)@.
type Rule cols = (T.Text, TExpr cols Bool)

class (KnownSchema cols) => HasRefinements (cols :: [(Symbol, Type)]) where
    refinementRules :: [Rule cols]

data Violation = Violation
    { violOrigin :: T.Text
    , violRule :: T.Text
    , violCount :: Int
    , violRows :: [Int]
    }
    deriving (Eq, Show)

data VerifyError
    = SchemaMismatch T.Text
    | RefinementViolations [Violation]
    deriving (Eq, Show)

instance Exception VerifyError

-- | Validate an untyped dataframe against @cols@ and all its refinements.
freeze ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freeze = freezeWith @cols (refinementRules @cols)

-- | Like 'freeze', throwing 'VerifyError' on failure.
freezeOrThrow ::
    forall cols.
    (HasRefinements cols) =>
    D.DataFrame ->
    IO (TypedDataFrame cols)
freezeOrThrow = either throwIO pure . freeze @cols

-- | Validate using an explicit list of 'Rule's.
freezeWith ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    D.DataFrame ->
    Either VerifyError (TypedDataFrame cols)
freezeWith rules raw = do
    typed <- either (Left . SchemaMismatch) Right (freezeWithError @cols raw)
    validateWith rules typed

-- | Re-validate an already-typed dataframe against @cols@'s refinements.
validate ::
    forall cols.
    (HasRefinements cols) =>
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validate = validateWith (refinementRules @cols)

-- | Validate a typed dataframe using @dataframe-core@'s vectorized 'interpret'.
validateWith ::
    [Rule cols] ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
validateWith rules typed =
    let df = thaw typed
        -- Ensure Double/Float columns are finite so the SMT Real model is
        finiteViols :: [Violation]
        finiteViols = concatMap checkFinite (D.columnNames df)
        checkFinite name = case D.getColumn name df of
            Just (C.UnboxedColumn mBm (vec :: VU.Vector c))
                | Just Refl <- testEquality (typeRep @c) (typeRep @Double) ->
                    mkFiniteViol name (badNonFinite mBm vec)
                | Just Refl <- testEquality (typeRep @c) (typeRep @Float) ->
                    mkFiniteViol name (badNonFinite mBm vec)
            _ -> []
        badNonFinite mBm =
            VU.imapMaybe
                ( \i x ->
                    let isValid = maybe True (`bitmapTestBit` i) mBm
                     in if isValid && (isNaN x || isInfinite x) then Just i else Nothing
                )
        mkFiniteViol name bad =
            [ Violation
                { violOrigin = name
                , violRule = name <> " is finite (not NaN/Inf)"
                , violCount = VU.length bad
                , violRows = VU.toList (VU.take 5 bad)
                }
            | not (VU.null bad)
            ]
        ruleViols = concatMap (checkRule df) rules
     in case finiteViols ++ ruleViols of
            [] -> Right typed
            vs -> Left (RefinementViolations vs)

checkRule :: D.DataFrame -> Rule cols -> [Violation]
checkRule df (origin, expr@(TExpr rawExpr)) =
    case interpret df rawExpr of
        Left err ->
            [Violation origin (T.pack (show err)) 0 []]
        Right (C.TColumn col) ->
            case C.toVector @Bool @VU.Vector col of
                Left err ->
                    [Violation origin (T.pack (show err)) 0 []]
                Right flags ->
                    let bad = VU.findIndices not flags
                     in [ Violation
                            { violOrigin = origin
                            , violRule = T.pack (TC.prettyPrint expr)
                            , violCount = VU.length bad
                            , violRows = VU.toList (VU.take 5 bad)
                            }
                        | not (VU.null bad)
                        ]

-- | Identity at runtime; will tell the plugin to drop accumulated path
forget :: TypedDataFrame cols -> TypedDataFrame cols
forget = id
{-# NOINLINE forget #-}

-- | Escape hatch: identity at runtime; will tell the plugin to trust @cols@.
assumeVerified :: TypedDataFrame cols -> TypedDataFrame cols
assumeVerified = id
{-# NOINLINE assumeVerified #-}

renderVerifyError :: VerifyError -> T.Text
renderVerifyError (SchemaMismatch msg) = "Schema mismatch: " <> msg
renderVerifyError (RefinementViolations vs) =
    T.unlines $
        ("Refinement check failed (" <> tshow (length vs) <> " rule(s)):")
            : map renderOne vs
  where
    renderOne v =
        "  "
            <> violOrigin v
            <> "  ["
            <> violRule v
            <> "]  "
            <> tshow (violCount v)
            <> " row(s), e.g. rows "
            <> tshow (violRows v)

tshow :: (Show a) => a -> T.Text
tshow = T.pack . show
