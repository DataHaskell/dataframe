{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}

module DataFrame.Liquid.Refine (
    -- * Declaring refinements
    Refinement,
    refine,
    refinementColumn,
    refinementLabel,

    -- * Checking at the boundary
    freezeRefined,
    freezeRefinedOrThrow,
    checkRefinements,

    -- * Errors
    RefinementError (..),
    Violation (..),
    renderRefinementError,
) where

import Control.Exception (Exception, throwIO)
import Data.Kind (Type)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import qualified Data.Vector as V
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)

import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Typed.Freeze (freezeWithError, thaw)
import DataFrame.Typed.Record (requireColumn)
import DataFrame.Typed.Schema (AssertPresent, KnownSchema, Lookup)
import DataFrame.Typed.Types (TypedDataFrame)

-- | A named predicate over one column of schema @cols@.
data Refinement (cols :: [(Symbol, Type)]) = Refinement
    { refinementColumn :: T.Text
    -- ^ Column the predicate applies to.
    , refinementLabel :: T.Text
    -- ^ Human-readable description, e.g. @"balance > 0"@.
    , runRefinement :: D.DataFrame -> Either T.Text (Maybe Violation)
    }

-- | Declare a refinement on column @name@.
refine ::
    forall (name :: Symbol) cols a.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ Lookup name cols
    , C.Columnable a
    ) =>
    T.Text ->
    (a -> Bool) ->
    Refinement cols
refine label p =
    Refinement
        { refinementColumn = colName
        , refinementLabel = label
        , runRefinement = \df -> do
            vals <- requireColumn @a colName df
            let bad = V.findIndices (not . p) vals
            pure $
                if V.null bad
                    then Nothing
                    else
                        Just
                            Violation
                                { violationColumn = colName
                                , violationRule = label
                                , violationCount = V.length bad
                                , violationRows = V.toList (V.take sampleSize bad)
                                , violationSample =
                                    [T.pack (show (vals V.! i)) | i <- V.toList (V.take sampleSize bad)]
                                }
        }
  where
    colName = T.pack (symbolVal (Proxy @name))

sampleSize :: Int
sampleSize = 10

-- | One refinement that failed on one or more rows.
data Violation = Violation
    { violationColumn :: T.Text
    , violationRule :: T.Text
    , violationCount :: Int
    -- ^ Total number of failing rows.
    , violationRows :: [Int]
    -- ^ First few failing row indices (0-based).
    , violationSample :: [T.Text]
    -- ^ The values at 'violationRows', rendered with 'show'.
    }
    deriving (Eq, Show)

-- | Why 'freezeRefined' rejected a dataframe.
data RefinementError
    = -- | The columns or types did not match the schema (same as 'freezeWithError').
      SchemaMismatch T.Text
    | -- | The schema matched but some rows break a refinement.
      RefinementViolations [Violation]
    deriving (Eq, Show)

instance Exception RefinementError

freezeRefined ::
    forall cols.
    (KnownSchema cols) =>
    [Refinement cols] ->
    D.DataFrame ->
    Either RefinementError (TypedDataFrame cols)
freezeRefined refinements raw = do
    typed <- either (Left . SchemaMismatch) Right (freezeWithError @cols raw)
    case checkRefinements refinements typed of
        [] -> Right typed
        vs -> Left (RefinementViolations vs)

-- | Like 'freezeRefined' but throws 'RefinementError'.
freezeRefinedOrThrow ::
    forall cols.
    (KnownSchema cols) =>
    [Refinement cols] ->
    D.DataFrame ->
    IO (TypedDataFrame cols)
freezeRefinedOrThrow rs = either throwIO pure . freezeRefined @cols rs

-- | Run refinements against an already-typed frame and return the failures.
checkRefinements :: [Refinement cols] -> TypedDataFrame cols -> [Violation]
checkRefinements refinements typed =
    concatMap run refinements
  where
    df = thaw typed
    run r = case runRefinement r df of
        Left err ->
            [Violation (refinementColumn r) (refinementLabel r) 0 [] [err]]
        Right Nothing -> []
        Right (Just v) -> [v]

-- | Multi-line, human-readable report.
renderRefinementError :: RefinementError -> T.Text
renderRefinementError (SchemaMismatch msg) = "Schema mismatch: " <> msg
renderRefinementError (RefinementViolations vs) =
    T.unlines $
        ("Refinement check failed (" <> tshow (length vs) <> " rule(s)):")
            : map renderOne vs
  where
    renderOne v =
        "  "
            <> violationColumn v
            <> "  ["
            <> violationRule v
            <> "]  "
            <> tshow (violationCount v)
            <> " row(s), e.g. "
            <> T.intercalate
                ", "
                [ "row " <> tshow i <> " = " <> s
                | (i, s) <- zip (violationRows v) (violationSample v)
                ]

tshow :: (Show a) => a -> T.Text
tshow = T.pack . show
