{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Typed.Freeze (
    -- * Safe boundary
    freeze,
    freezeWithError,
    freezeOrThrow,

    -- * Escape hatches
    thaw,
    unsafeFreeze,

    -- * Frame coercion
    ToDataFrame (..),
) where

import Control.Exception (throwIO)
import Control.Monad (foldM)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Type.Reflection (SomeTypeRep)

import DataFrame.Errors (DataFrameException (InternalException))
import qualified DataFrame.Internal.Column as C
import DataFrame.Internal.Column.Bitmap (allValidBitmap)
import DataFrame.Internal.Data.PackedText (packedLength)
import DataFrame.Internal.DataFrame (columnNames)
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Typed.Schema (KnownSchema (..))
import DataFrame.Typed.Types (TypedDataFrame (..))

-- | Validate an untyped 'DataFrame' against schema @cols@ and wrap it.
freeze ::
    forall cols. (KnownSchema cols) => D.DataFrame -> Maybe (TypedDataFrame cols)
freeze = either (const Nothing) Just . freezeWithError @cols

-- | Like 'freeze' but returns a descriptive error message on failure.
freezeWithError ::
    forall cols.
    (KnownSchema cols) =>
    D.DataFrame -> Either T.Text (TypedDataFrame cols)
freezeWithError df = TDF <$> validateAndPromote @cols df

-- | Like 'freezeWithError' but throws a 'DataFrameException' on mismatch.
freezeOrThrow ::
    forall cols. (KnownSchema cols) => D.DataFrame -> IO (TypedDataFrame cols)
freezeOrThrow = either (throwIO . InternalException) pure . freezeWithError @cols

-- | Unwrap a typed DataFrame back to the untyped representation.
thaw :: TypedDataFrame cols -> D.DataFrame
thaw (TDF df) = df

class ToDataFrame f where
    toDataFrame :: f -> D.DataFrame

instance ToDataFrame D.DataFrame where
    toDataFrame = id

instance ToDataFrame (TypedDataFrame cols) where
    toDataFrame = thaw

-- | Wrap an untyped DataFrame without any validation.
unsafeFreeze :: D.DataFrame -> TypedDataFrame cols
unsafeFreeze = TDF

validateAndPromote ::
    forall cols.
    (KnownSchema cols) =>
    D.DataFrame -> Either T.Text D.DataFrame
validateAndPromote df0 = foldM checkCol df0 (schemaEvidence @cols)
  where
    checkCol :: D.DataFrame -> (T.Text, SomeTypeRep) -> Either T.Text D.DataFrame
    checkCol df (name, expectedRep) = case D.getColumn name df of
        Nothing ->
            Left $
                "Column '"
                    <> name
                    <> "' not found in DataFrame. "
                    <> "Available columns: "
                    <> T.pack (show (columnNames df))
        Just col
            | expectedStr == colTypeStr -> Right df
            | not (C.hasMissing col) && expectedStr == wrapMaybe colTypeStr ->
                Right (D.insertColumn name (promoteToNullable col) df)
            | otherwise ->
                Left $
                    "Type mismatch on column '"
                        <> name
                        <> "': expected "
                        <> T.pack expectedStr
                        <> ", got "
                        <> T.pack colTypeStr
          where
            expectedStr = show expectedRep
            colTypeStr = C.columnTypeString col

wrapMaybe :: String -> String
wrapMaybe s = "Maybe " ++ if ' ' `elem` s then "(" ++ s ++ ")" else s

-- | Attach an all-valid bitmap so a non-null column satisfies a 'Maybe' schema.
promoteToNullable :: C.Column -> C.Column
promoteToNullable (C.UnboxedColumn Nothing v) =
    C.UnboxedColumn (Just (allValidBitmap (VU.length v))) v
promoteToNullable (C.BoxedColumn Nothing v) =
    C.BoxedColumn (Just (allValidBitmap (V.length v))) v
promoteToNullable (C.PackedText Nothing p) =
    C.PackedText (Just (allValidBitmap (packedLength p))) p
promoteToNullable c@(C.MergedColumn _ _) =
    promoteToNullable (C.materializeMerged c)
promoteToNullable c = c
