{-# LANGUAGE FlexibleContexts #-}

-- | Equality-saturation optimization and equivalence checking for 'Expr'.
module DataFrame.Expression.Optimize (
    Ruleset (..),
    ExprCost (..),
    OptimizeConfig (..),
    defaultOptimizeConfig,
    fastMathOptimizeConfig,
    optimizeExpr,
    optimizeExprWith,
    equivExpr,
) where

import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (Expr)
import DataFrame.Internal.Expression.EGraph (
    ExprCost (..),
    OptimizeParams (..),
    Ruleset (..),
    equivTypedExpr,
    optimizeTypedExpr,
 )

-- | Configuration for 'hegg'-backed equality saturation over 'Expr'.
data OptimizeConfig = OptimizeConfig
    { ocRuleset :: !Ruleset
    -- ^ Algebraic axiom set ('SoundRules' by default).
    , ocCost :: !ExprCost
    -- ^ Extraction cost objective ('AstSize' by default).
    , ocMaxIters :: !Int
    -- ^ Maximum equality-saturation iterations (default 20).
    , ocNodeLimit :: !Int
    -- ^ Maximum e-nodes before stopping saturation early (default 8000).
    , ocMatchLimit :: !Int
    -- ^ Initial rule match threshold for 'BackoffScheduler' (default 1000).
    , ocBanLength :: !Int
    -- ^ Initial backoff ban duration in iterations (default 5).
    }
    deriving (Eq, Ord, Show)

-- | Default semantics-preserving configuration ('SoundRules' + 'AstSize').
defaultOptimizeConfig :: OptimizeConfig
defaultOptimizeConfig =
    OptimizeConfig
        { ocRuleset = SoundRules
        , ocCost = AstSize
        , ocMaxIters = 20
        , ocNodeLimit = 8000
        , ocMatchLimit = 1000
        , ocBanLength = 5
        }

-- | Real-field configuration ('FastMathRules') for finite numeric pipelines.
fastMathOptimizeConfig :: OptimizeConfig
fastMathOptimizeConfig = defaultOptimizeConfig{ocRuleset = FastMathRules}

toParams :: OptimizeConfig -> OptimizeParams
toParams cfg =
    OptimizeParams
        { opRuleset = ocRuleset cfg
        , opCost = ocCost cfg
        , opMaxIters = ocMaxIters cfg
        , opNodeLimit = ocNodeLimit cfg
        , opMatchLimit = ocMatchLimit cfg
        , opBanLength = ocBanLength cfg
        }

-- | Simplify and optimize an expression using 'defaultOptimizeConfig'.
optimizeExpr :: (Columnable a) => Expr a -> Expr a
optimizeExpr = optimizeExprWith defaultOptimizeConfig

-- | Optimize an expression under a custom 'OptimizeConfig'.
optimizeExprWith :: (Columnable a) => OptimizeConfig -> Expr a -> Expr a
optimizeExprWith cfg = optimizeTypedExpr (toParams cfg)

-- | Test whether two expressions prove equivalent under the given 'Ruleset'.
equivExpr :: (Columnable a) => Ruleset -> Expr a -> Expr a -> Bool
equivExpr rules =
    equivTypedExpr (toParams defaultOptimizeConfig{ocRuleset = rules})
