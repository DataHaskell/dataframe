-- | Stage 1: runtime refinement validation boundary for 'TypedDataFrame'.
module DataFrame.Verify (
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

import DataFrame.Verify.Schema (
    HasRefinements (..),
    Rule,
    VerifyError (..),
    Violation (..),
    assumeVerified,
    forget,
    freeze,
    freezeOrThrow,
    freezeWith,
    renderVerifyError,
    validate,
    validateWith,
 )
