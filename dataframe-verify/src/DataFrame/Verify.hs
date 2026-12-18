-- | Compile-time refinement verification for 'TypedDataFrame' via GHC + Z3.
module DataFrame.Verify (
    -- * GHC Plugin
    plugin,

    -- * Schema quasiquoter
    schema,

    -- * Runtime boundary validation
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
    renderVerifyError,
) where

import DataFrame.Verify.Plugin (plugin)
import DataFrame.Verify.Schema (
    HasRefinements (..),
    Rule,
    VerifyError (..),
    Violation (..),
    forget,
    freeze,
    freezeOrThrow,
    freezeWith,
    renderVerifyError,
    schema,
    validate,
    validateWith,
 )
