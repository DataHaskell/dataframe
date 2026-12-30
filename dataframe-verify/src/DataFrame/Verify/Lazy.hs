{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Per-batch and whole-frame validation for 'TypedLazyDataFrame'.
module DataFrame.Verify.Lazy (
    validateLazy,
    validateLazyWith,
    validateLazyWithConstraints,
    validateLazyRowsOnly,
    scanParquetVerified,
    scanParquetBatchVerified,
    scanCsvVerified,
    enforceLazyChecked,
    verifyLazy,
    runVerified,
    assumeVerifiedLazy,
    forgetLazy,
) where

import Control.Exception (throw, throwIO)
import qualified Data.Text as T

import DataFrame.Schema (RuntimeSchema)
import DataFrame.Typed.Freeze (thaw)
import DataFrame.Typed.Lazy (TypedLazyDataFrame)
import qualified DataFrame.Typed.Lazy as TL
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Verify.Constraint (Constraint)
import DataFrame.Verify.Schema (
    HasRefinements (..),
    Rule,
    checkConstraints,
    freezeWith,
    validate,
    validateWithConstraints,
 )

-- | Attach row-level and table-level validation to a 'TypedLazyDataFrame'.
validateLazy ::
    forall cols.
    (HasRefinements cols) =>
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazy =
    validateLazyWithConstraints @cols
        (refinementRules @cols)
        (tableConstraints @cols)
{-# NOINLINE validateLazy #-}

-- | Validate row-level 'Rule's per-batch (strictly bounded-memory streaming).
validateLazyWith ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazyWith rules =
    TL.streamApply "validate" (either throw thaw . freezeWith @cols rules)
{-# NOINLINE validateLazyWith #-}

-- | Validate row 'Rule's per-batch and 'Constraint's across the full frame.
validateLazyWithConstraints ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    [Constraint cols] ->
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazyWithConstraints rules cs ldf =
    let rowChecked =
            TL.streamApply "validate-rows" (either throw thaw . freezeWith @cols rules) ldf
     in if null cs
            then rowChecked
            else
                TL.collectApply
                    "validate-table"
                    ( \df ->
                        either throw thaw $ do
                            typed <- freezeWith @cols [] df
                            validateWithConstraints [] cs typed
                    )
                    rowChecked
{-# NOINLINE validateLazyWithConstraints #-}

-- | Validate only row-level 'refinementRules' per-batch without buffering.
validateLazyRowsOnly ::
    forall cols.
    (HasRefinements cols) =>
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazyRowsOnly = validateLazyWith @cols (refinementRules @cols)
{-# NOINLINE validateLazyRowsOnly #-}

-- | Stream a Parquet file row-group-by-row-group, validating against @cols@.
scanParquetVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanParquetVerified path = validateLazy @cols (TL.scanParquetStreaming @cols path)
{-# NOINLINE scanParquetVerified #-}

-- | Scan a Parquet path or glob, validating against @cols@.
scanParquetBatchVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanParquetBatchVerified path = validateLazy @cols (TL.scanParquet @cols path)
{-# NOINLINE scanParquetBatchVerified #-}

-- | Scan a CSV file lazily, validating against @cols@.
scanCsvVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanCsvVerified path = validateLazy @cols (TL.scanCsv @cols path)
{-# NOINLINE scanCsvVerified #-}

-- | Runtime lazy checkpoint: validates @cs@ and injects them into Z3.
enforceLazyChecked ::
    forall cols.
    (KnownSchema cols) =>
    [Constraint cols] ->
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
enforceLazyChecked cs =
    TL.collectApply
        "enforce"
        ( \df ->
            either throw thaw $ do
                typed <- freezeWith @cols [] df
                checkConstraints cs typed
        )
{-# NOINLINE enforceLazyChecked #-}

-- | Compile-time static assertion on a 'TypedLazyDataFrame'.
verifyLazy ::
    [Constraint cols] -> TypedLazyDataFrame cols -> TypedLazyDataFrame cols
verifyLazy _ ldf = ldf
{-# NOINLINE verifyLazy #-}

-- | Execute a lazy query and validate the resulting eager frame against @cols@.
runVerified ::
    forall cols.
    (HasRefinements cols) =>
    TypedLazyDataFrame cols ->
    IO (TypedDataFrame cols)
runVerified ldf = TL.run ldf >>= either throwIO pure . validate @cols

-- | Escape hatch: identity at runtime; tells the plugin to trust @cols@.
assumeVerifiedLazy :: TypedLazyDataFrame cols -> TypedLazyDataFrame cols
assumeVerifiedLazy = id
{-# NOINLINE assumeVerifiedLazy #-}

-- | Identity at runtime; tells the plugin to drop accumulated path conditions.
forgetLazy :: TypedLazyDataFrame cols -> TypedLazyDataFrame cols
forgetLazy = id
{-# NOINLINE forgetLazy #-}
