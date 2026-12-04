{-# LANGUAGE DataKinds #-}
{-# LANGUAGE TypeApplications #-}

-- | Must NOT compile: referencing a misspelled column suggests the closest schema column.
module ColumnNotFoundSuggestion where

import qualified DataFrame.Typed as DT

type S = '[ '("name", String), '("age", Int), '("salary", Double)]

badCol :: DT.TExpr S Int
badCol = DT.col @"ag"
