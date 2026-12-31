{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ScopedTypeVariables #-}

module DataFrame.Typed.Core (
    -- * Core types
    TypedDataFrame,
    TypedGrouped,
    These (..),
    TExpr (..),
    TSortOrder (..),

    -- * Element constraints
    Columnable,
    Columnable',

    -- * Pipeline operator
    (|>),

    -- * Freeze / thaw boundary
    freeze,
    freezeWithError,
    freezeOrThrow,
    thaw,
    unsafeFreeze,
    ToDataFrame (..),

    -- * Record bridge (ADT <-> TypedDataFrame)
    HasSchema (..),
    fromRecords,
    toRecords,

    -- * Display and pure rendering
    DisplayOptions (..),
    defaultDisplayOptions,
    prettyPrint,
    prettyPrintWidth,
    toMarkdown,
    toMarkdown',
    toCsv,
    toCsv',
    toSeparated,

    -- * Generics opt-in for schema derivation
    SchemaOf,
    SchemaOfRaw,
    NameCase (..),
    genericToColumns,
    genericFromColumns,

    -- * Schema type families (for advanced use)
    Lookup,
    LookupOrError,
    HasName,
    SubsetSchema,
    SelectBySchema,
    SelectionCriterion (..),
    ColumnPredicate (..),
    ExcludeSchema,
    RenameInSchema,
    RenameManyInSchema,
    RemoveColumn,
    Impute,
    SetColumnType,
    SetColumnTypes,
    UpsertColumn,
    UpsertColumns,
    Append,
    Reverse,
    StripAllMaybe,
    StripMaybeAt,
    GroupKeyColumns,
    InnerJoinSchema,
    LeftJoinSchema,
    RightJoinSchema,
    FullOuterJoinSchema,
    AssertAbsent,
    AssertAllPresent,
    AssertPresent,
    AssertDisjoint,
    AssertRealColumn,
    AllColumnsReal,
    IsRealType,

    -- * Constraints
    KnownSchema (..),
    schemaColumnNames,
    AllKnownSymbol (..),
) where

import qualified Data.Text as T

import DataFrame.Core (
    Columnable,
    Columnable',
    DisplayOptions (..),
    defaultDisplayOptions,
 )
import qualified DataFrame.Core as Core
import DataFrame.Expression.Operators ((|>))
import DataFrame.Typed.Freeze (
    ToDataFrame (..),
    freeze,
    freezeOrThrow,
    freezeWithError,
    thaw,
    unsafeFreeze,
 )
import DataFrame.Typed.Generic (
    NameCase (..),
    SchemaOf,
    SchemaOfRaw,
    genericFromColumns,
    genericToColumns,
 )
import DataFrame.Typed.Record (
    HasSchema (..),
    fromRecordsTyped,
    toRecordsTyped,
 )
import DataFrame.Typed.Schema (
    AllColumnsReal,
    AllKnownSymbol (..),
    Append,
    AssertAbsent,
    AssertAllPresent,
    AssertDisjoint,
    AssertPresent,
    AssertRealColumn,
    ColumnPredicate (..),
    ExcludeSchema,
    FullOuterJoinSchema,
    GroupKeyColumns,
    HasName,
    Impute,
    InnerJoinSchema,
    IsRealType,
    KnownSchema (..),
    LeftJoinSchema,
    Lookup,
    LookupOrError,
    RemoveColumn,
    RenameInSchema,
    RenameManyInSchema,
    Reverse,
    RightJoinSchema,
    SelectBySchema,
    SelectionCriterion (..),
    SetColumnType,
    SetColumnTypes,
    StripAllMaybe,
    StripMaybeAt,
    SubsetSchema,
    UpsertColumn,
    UpsertColumns,
    schemaColumnNames,
 )
import DataFrame.Typed.Types (
    TExpr (..),
    TSortOrder (..),
    These (..),
    TypedDataFrame,
    TypedGrouped,
 )

-- | Render a typed expression as source-like text.
prettyPrint :: TExpr cols a -> String
prettyPrint (TExpr e) = Core.prettyPrint e

-- | Render a typed expression as source-like text with a target width.
prettyPrintWidth :: Int -> TExpr cols a -> String
prettyPrintWidth w (TExpr e) = Core.prettyPrintWidth w e

-- | Render the frame as a Markdown table.
toMarkdown :: TypedDataFrame cols -> T.Text
toMarkdown = Core.toMarkdown . thaw

-- | 'toMarkdown' as a 'String'.
toMarkdown' :: TypedDataFrame cols -> String
toMarkdown' = Core.toMarkdown' . thaw

-- | Render the frame as CSV.
toCsv :: TypedDataFrame cols -> T.Text
toCsv = Core.toCsv . thaw

-- | 'toCsv' as a 'String'.
toCsv' :: TypedDataFrame cols -> String
toCsv' = Core.toCsv' . thaw

-- | Render the frame with the given separator.
toSeparated :: Char -> TypedDataFrame cols -> T.Text
toSeparated sep = Core.toSeparated sep . thaw

-- | Build a typed frame from records; the schema comes from the record type.
fromRecords :: forall a. (HasSchema a) => [a] -> TypedDataFrame (Schema a)
fromRecords = fromRecordsTyped

-- | Parse records back out of a typed frame.
toRecords ::
    forall a. (HasSchema a) => TypedDataFrame (Schema a) -> Either T.Text [a]
toRecords = toRecordsTyped
