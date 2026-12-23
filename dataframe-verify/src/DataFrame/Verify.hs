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
    assumeVerified,
    renderVerifyError,

    -- * Lazy / streaming boundary validation
    validateLazy,
    validateLazyWith,
    scanParquetVerified,
    scanParquetBatchVerified,
    scanCsvVerified,
    assumeVerifiedLazy,
    forgetLazy,

    -- * Liquid Haskell UDF contract annotation
    TrustedLhSpec (..),
) where

import DataFrame.Verify.Lazy (
    assumeVerifiedLazy,
    forgetLazy,
    scanCsvVerified,
    scanParquetBatchVerified,
    scanParquetVerified,
    validateLazy,
    validateLazyWith,
 )
import DataFrame.Verify.Liquid (TrustedLhSpec (..))
import DataFrame.Verify.Plugin (plugin)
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
    schema,
    validate,
    validateWith,
 )
