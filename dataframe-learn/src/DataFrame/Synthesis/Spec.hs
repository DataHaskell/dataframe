-- | Unified specifications for exact and statistical expression synthesis.
module DataFrame.Synthesis.Spec (
    Spec,
    LossObjective (..),
    Domain (..),
    examples,
    partialExamples,
    satisfying,
    tracking,
    correlatingWith,
    fittingFormula,
    withInputs,
    checkedOn,
    specInputNames,
) where

import DataFrame.Synthesis.Internal.Spec
