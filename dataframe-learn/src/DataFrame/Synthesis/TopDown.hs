-- | Top-down program search: expand holes by grammar rules.
module DataFrame.Synthesis.TopDown (
    -- * Expanding holes in a sketch
    expandHole,
    rulesFor,
    ruleNamed,

    -- * Search
    TopDownConfig (..),
    defaultTopDownConfig,
    SearchStats (..),
    TopDownResult (..),
    topDownSearch,
    iterativeDeepening,

    -- * Closed programs
    evalClosed,
) where

import DataFrame.Synthesis.Engine.TopDown
