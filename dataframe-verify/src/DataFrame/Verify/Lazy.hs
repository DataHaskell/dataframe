{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Streaming per-batch boundary validation for 'TypedLazyDataFrame'.
module DataFrame.Verify.Lazy (
    validateLazy,
    validateLazyWith,
    scanParquetVerified,
    scanParquetBatchVerified,
    scanCsvVerified,
    assumeVerifiedLazy,
    forgetLazy,
) where

import Control.Exception (throw)
import qualified Data.Text as T

import DataFrame.Schema (RuntimeSchema)
import DataFrame.Typed.Freeze (thaw)
import DataFrame.Typed.Lazy (TypedLazyDataFrame)
import qualified DataFrame.Typed.Lazy as TL
import DataFrame.Typed.Schema (KnownSchema)
import DataFrame.Verify.Schema (
    HasRefinements (..),
    Rule,
    freezeWith,
 )

-- | Attach a per-batch refinement check to a 'TypedLazyDataFrame'.
validateLazy ::
    forall cols.
    (HasRefinements cols) =>
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazy = validateLazyWith @cols (refinementRules @cols)
{-# NOINLINE validateLazy #-}

-- | Like 'validateLazy', using an explicit list of 'Rule's.
validateLazyWith ::
    forall cols.
    (KnownSchema cols) =>
    [Rule cols] ->
    TypedLazyDataFrame cols ->
    TypedLazyDataFrame cols
validateLazyWith rules =
    TL.mapBatch "validate" (either throw thaw . freezeWith @cols rules)
{-# NOINLINE validateLazyWith #-}

-- | Stream a Parquet file row-group-by-row-group, validating each batch.
scanParquetVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanParquetVerified path = validateLazy @cols (TL.scanParquetStreaming @cols path)
{-# NOINLINE scanParquetVerified #-}

-- | Scan a Parquet path or glob, validating each batch against @cols@.
scanParquetBatchVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanParquetBatchVerified path = validateLazy @cols (TL.scanParquet @cols path)
{-# NOINLINE scanParquetBatchVerified #-}

-- | Scan a CSV file lazily, validating each batch against @cols@.
scanCsvVerified ::
    forall cols.
    (HasRefinements cols, RuntimeSchema cols) =>
    T.Text ->
    TypedLazyDataFrame cols
scanCsvVerified path = validateLazy @cols (TL.scanCsv @cols path)
{-# NOINLINE scanCsvVerified #-}

-- | Escape hatch: identity at runtime; tells the plugin to trust @cols@.
assumeVerifiedLazy :: TypedLazyDataFrame cols -> TypedLazyDataFrame cols
assumeVerifiedLazy = id
{-# NOINLINE assumeVerifiedLazy #-}

-- | Identity at runtime; tells the plugin to drop accumulated path conditions.
forgetLazy :: TypedLazyDataFrame cols -> TypedLazyDataFrame cols
forgetLazy = id
{-# NOINLINE forgetLazy #-}
