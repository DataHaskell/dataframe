-- | Compile-time refinement verification for TypedDataFrame via GHC + Z3.
module DataFrame.Verify (
    -- * GHC Plugin
    plugin,

    -- * Schema quasiquoter
    schema,

    -- * Runtime boundary validation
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

    -- * AST
    SchemaSpec (..),
) where

import DataFrame.Verify.AST (SchemaSpec (..))
import DataFrame.Verify.Plugin (plugin)
import DataFrame.Verify.Schema (
    HasRefinements (..),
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
