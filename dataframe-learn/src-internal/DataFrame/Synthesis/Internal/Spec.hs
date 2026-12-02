{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Internal representation of exact and statistical synthesis specifications.
module DataFrame.Synthesis.Internal.Spec (
    Spec (..),
    Requirement (..),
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

import Control.Exception (throw)
import Data.Either (fromRight)
import Data.Maybe (isNothing)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU

import DataFrame.Errors (DataFrameException (..))
import DataFrame.Internal.Column (
    Column,
    Columnable,
    TypedColumn (..),
    columnLength,
    takeColumn,
    toVector,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    columnNames,
    empty,
    fromColumns,
 )
import DataFrame.Internal.Expression (Expr (..), getColumns)
import DataFrame.Internal.Interpreter (interpret)
import DataFrame.Operations.Core (columnAsDoubleVector)

-- | Objective for noisy / statistical feature and formula synthesis.
data LossObjective
    = -- | Scale-invariant Pearson @r^2@: best for derived linear features.
      PearsonR2
    | -- | Binned mutual information: captures nonlinear association.
      MutualInfo
    | -- | Negative mean squared error: reproduces a target formula directly.
      NegMSE
    deriving (Eq, Show)

-- | Input domain over which universal constraints or equivalence are checked.
data Domain
    = -- | Check only on the example rows in 'spFrame'.
      ExamplesOnly
    | -- | Check on an explicit validation or held-out frame.
      Rows DataFrame
    | -- | Exhaustive cartesian product of finite per-column value lists.
      Grid [(T.Text, Column)]
    | -- | Boundary-enriched seeded random sample of @n@ rows from column pools.
      Sampled !Int [(T.Text, Column)]

-- | Exact input/output + relational laws, or statistical loss minimization.
data Requirement a where
    ExactReq ::
        { erExamples :: !(Maybe (V.Vector (Maybe a)))
        , erConstraints :: ![Expr a -> Expr Bool]
        } ->
        Requirement a
    StatisticalReq ::
        { srTarget :: !(VU.Vector Double)
        , srObjective :: !LossObjective
        } ->
        Requirement Double

-- | What a synthesized expression of type @a@ must satisfy.
data Spec a = Spec
    { spFrame :: !DataFrame
    , spTargetCol :: !(Maybe T.Text)
    , spAllowedInputs :: !(Maybe [T.Text])
    , spRequirement :: !(Requirement a)
    , spDomain :: !Domain
    }

instance Semigroup (Spec a) where
    s1 <> s2 =
        Spec
            { spFrame = if null (columnNames (spFrame s1)) then spFrame s2 else spFrame s1
            , spTargetCol =
                if isNothing (spTargetCol s1) then spTargetCol s2 else spTargetCol s1
            , spAllowedInputs =
                if isNothing (spAllowedInputs s2)
                    then spAllowedInputs s1
                    else spAllowedInputs s2
            , spRequirement = mergeReq (spRequirement s1) (spRequirement s2)
            , spDomain = case spDomain s2 of
                ExamplesOnly -> spDomain s1
                d -> d
            }
      where
        mergeReq :: Requirement x -> Requirement x -> Requirement x
        mergeReq (ExactReq ex1 cs1) (ExactReq ex2 cs2) =
            ExactReq (if isNothing ex1 then ex2 else ex1) (cs1 ++ cs2)
        mergeReq _ r2 = r2

-- | Supervised input/output examples: target column holds expected outputs.
examples :: forall a. (Columnable a) => Expr a -> DataFrame -> Spec a
examples (Col target) df =
    Spec
        { spFrame = df
        , spTargetCol = Just target
        , spAllowedInputs = Nothing
        , spRequirement = ExactReq (Just (V.map Just outVec)) []
        , spDomain = ExamplesOnly
        }
  where
    outVec = case interpret @a df (Col target) of
        Right (TColumn col) -> either throw id (toVector @a col)
        Left err -> throw err
examples expr _ =
    throw
        ( NonColumnReferenceException
            ("DataFrame.Synthesis.examples: expected Col, got " <> T.pack (show expr))
        )

-- | FlashFill-style examples where 'Nothing' rows are unlabelled inputs.
partialExamples ::
    forall a. (Columnable a) => Expr (Maybe a) -> DataFrame -> Spec a
partialExamples (Col target) df =
    Spec
        { spFrame = df
        , spTargetCol = Just target
        , spAllowedInputs = Nothing
        , spRequirement = ExactReq (Just outVec) []
        , spDomain = ExamplesOnly
        }
  where
    outVec = case interpret @(Maybe a) df (Col target) of
        Right (TColumn col) -> either throw id (toVector @(Maybe a) col)
        Left err -> throw err
partialExamples expr _ =
    throw
        ( NonColumnReferenceException
            ( "DataFrame.Synthesis.partialExamples: expected Col, got "
                <> T.pack (show expr)
            )
        )

-- | A universally quantified relational constraint between output and inputs.
satisfying :: (Columnable a) => (Expr a -> Expr Bool) -> Spec a
satisfying p =
    Spec
        { spFrame = empty
        , spTargetCol = Nothing
        , spAllowedInputs = Nothing
        , spRequirement = ExactReq Nothing [p]
        , spDomain = ExamplesOnly
        }

-- | Statistical synthesis: rank expressions against a numeric target column.
tracking :: LossObjective -> Expr Double -> DataFrame -> Spec Double
tracking obj target df =
    Spec
        { spFrame = df
        , spTargetCol = targetColName
        , spAllowedInputs = Nothing
        , spRequirement = StatisticalReq tgt obj
        , spDomain = ExamplesOnly
        }
  where
    tgt = fromRight VU.empty (columnAsDoubleVector target df)
    targetColName = case target of
        Col n -> Just n
        _ -> case getColumns target of
            [n] -> Just n
            _ -> Nothing

-- | Statistical feature synthesis maximizing Pearson @r^2@.
correlatingWith :: Expr Double -> DataFrame -> Spec Double
correlatingWith = tracking PearsonR2

-- | Symbolic-regression-style formula synthesis minimizing MSE.
fittingFormula :: Expr Double -> DataFrame -> Spec Double
fittingFormula = tracking NegMSE

-- | Restrict candidate expressions to use only the listed input columns.
withInputs :: [T.Text] -> Spec a -> Spec a
withInputs names s = s{spAllowedInputs = Just names}

-- | Set the verification domain, seeding the schema if 'spFrame' is empty.
checkedOn :: Domain -> Spec a -> Spec a
checkedOn dom s =
    s
        { spDomain = dom
        , spFrame =
            if null (columnNames (spFrame s))
                then seedFrameOf dom
                else spFrame s
        }
  where
    seedFrameOf ExamplesOnly = empty
    seedFrameOf (Rows df) = df
    seedFrameOf (Grid cols) = samplePrefix cols
    seedFrameOf (Sampled _ cols) = samplePrefix cols
    samplePrefix [] = empty
    samplePrefix cols =
        let k = minimum [min 8 (columnLength c) | (_, c) <- cols]
         in fromColumns [(n, takeColumn k c) | (n, c) <- cols]

-- | Input column names available to candidate programs for this specification.
specInputNames :: Spec a -> [T.Text]
specInputNames s =
    [ n
    | n <- baseNames
    , Just n /= spTargetCol s
    , maybe True (n `elem`) (spAllowedInputs s)
    ]
  where
    baseNames =
        let ns = columnNames (spFrame s)
         in if not (null ns) then ns else domainCols (spDomain s)
    domainCols ExamplesOnly = []
    domainCols (Rows df) = columnNames df
    domainCols (Grid cols) = map fst cols
    domainCols (Sampled _ cols) = map fst cols
