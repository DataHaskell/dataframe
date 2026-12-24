{-# LANGUAGE CPP #-}

-- | Batteries-included entry point re-exporting the common pieces for GHCi.
module DataFrame (
    -- * Core data structures
    module CoreTypes,

    -- * Operator symbols.
    module Operators,
    module Optimize,

    -- * Display operations
    module Display,

    -- * Core dataframe operations
    module Core,

    -- * Types
    module Schema,
#ifdef WITH_TH
    module SchemaTH,
#endif

    -- * I/O
#ifdef WITH_CSV
    module CSV,
#endif
#ifdef WITH_PARQUET
    module Parquet,
#endif
    module JSON,

    -- * Lazy query engine
#ifdef WITH_LAZY
    module Lazy,
#endif

    -- * Feature synthesis & decision trees
    module Synthesis,
    module DecisionTree,

    -- * Type conversion
    module Typing,

    -- * Operations
    module Subset,
    module Transformations,
    module Aggregation,
    module Permutation,
    module Reshape,
    module SetOps,
    module Join,
    module Statistics,

    -- * Errors
    module Errors,

    -- * Record bridge
    module Record,
    module TypedSchema,

    -- * Template Haskell column-binding splices
#ifdef WITH_TH
    module TH,
#endif

    -- * Plotting
    module Plot,
)
where

-- DecisionTree's `percentile`/`percentiles` are hidden to avoid ambiguity.
import DataFrame.DecisionTree as DecisionTree
import DataFrame.Display as Display (
    DisplayOption,
    DisplayOptions (..),
    FloatFormat (..),
    IntFormat (..),
    NestedFormat (..),
    allCols,
    allRows,
    allWidth,
    applyDisplayOptions,
    cellWidth,
    cols,
    defaultDisplayOptions,
    display,
    displayAll,
    displayAllCols,
    displayCols,
    displayFull,
    displayRows,
    displayWide,
    displayWith,
    fixed,
    formatCol,
    formatColFloat,
    formatColInt,
    formatType,
    fraction,
    mixedFraction,
    nestedSchema,
    noFooter,
    noTruncate,
    percent,
    rows,
    scientific,
    significant,
    thousands,
    toMarkdownWith,
    toTextWith,
    withFloatFormat,
    withFooter,
    withIntFormat,
    withNestedFormat,
    withNullText,
 )
import DataFrame.Display.Terminal.Plot as Plot
import DataFrame.Errors as Errors
#ifdef WITH_CSV
import DataFrame.IO.CSV as CSV (
    ColumnSelection,
    CsvParseError (..),
    HeaderSpec (..),
    InvalidReadOptions (..),
    RaggedRowPolicy (..),
    ReadOptions (..),
    Separator,
    TypeSpec (..),
    UnclosedQuotePolicy (..),
    columnSelectionFromMap,
    commaSeparator,
    decodeCsv,
    decodeCsvWithOpts,
    defaultReadOptions,
    fromCsv,
    fromCsvBytes,
    mkColumnSelection,
    mkSeparator,
    pipeSeparator,
    readCsv,
    readCsvWithOpts,
    readCsvWithSchema,
    readSeparated,
    readTsv,
    selectedColumnNames,
    semicolonSeparator,
    separatorChar,
    spaceSeparator,
    tabSeparator,
    withColumnNames,
    withColumns,
    withHeaderNames,
    withRowLimit,
    withSchema,
    withSeparator,
    withSeparatorChar,
    writeCsv,
    writeSeparated,
 )
#endif
import DataFrame.IO.JSON as JSON (
    readJSON,
    readJSONEither,
 )
#ifdef WITH_PARQUET
import DataFrame.IO.Parquet as Parquet (
    ParquetReadOptions (..),
    ParquetWriteOptions (..),
    WriterStrategy (..),
    defaultParquetReadOptions,
    defaultParquetWriteOptions,
    readParquet,
    readParquetFiles,
    readParquetFilesWithOpts,
    readParquetWithOpts,
    writeParquet,
    writeParquetWithOptions,
 )

#endif
import DataFrame.Core as CoreTypes (
    Any,
    Column,
    Columnable,
    Columnable',
    DataFrame,
    Expr,
    GroupedDataFrame,
    NamedExpr,
    Row,
    These (..),
    TruncateConfig (..),
    columnNames,
    defaultTruncateConfig,
    (|||),
    toNamedExpr,
    toSomeExpr,
    fromSomeExpr,
    eSize,
    empty,
    fromAny,
    fromList,
    fromColumns,
    fromUnboxedVector,
    fromVector,
    hasElemType,
    hasMissing,
    insertColumn,
    isNumeric,
    mkRandom,
    null,
    prettyPrint,
    prettyPrintWidth,
    rowValue,
    toAny,
    toCsv,
    toCsv',
    toList,
    toMarkdown,
    toMarkdown',
    toRowList,
    toRowVector,
    toSeparated,
    toVector,
    (=:),
 )
import DataFrame.Schema as Schema (
    SchemaType (..),
    makeSchema,
    schemaType,
 )
#ifdef WITH_TH
import DataFrame.Typed.TH.Records as SchemaTH (deriveSchemaFromType, deriveSchemaValues)
#endif
#ifdef WITH_LAZY
-- Re-export only the lazy types and sources; its operators clash with eager.
import DataFrame.Lazy as Lazy (
    LazyDataFrame,
    fromDataFrame,
    run,
    scanCsv,
    scanCsvWith,
    scanParquet,
    scanParquetStreaming,
    scanParquetStreamingWithMetadata,
    scanParquetWithMetadata,
    scanSeparated,
    scanSeparatedWith,
 )
#endif
import DataFrame.Operations.Aggregation as Aggregation (
    aggregate,
    aggregateAll,
    distinct,
    groupBy,
 )
import DataFrame.Operations.Core as Core
import DataFrame.Operations.Join as Join (
    JoinType (..),
    fullOuterJoin,
    innerJoin,
    join,
    joinOn,
    leftJoin,
    rightJoin,
 )
import DataFrame.Operations.SetOps as SetOps (
    difference,
    intersect,
    symmetricDifference,
    union,
 )
import DataFrame.Operations.Permutation as Permutation (
    SortOrder (..),
    shuffle,
    sortBy,
    topBy,
 )
import DataFrame.Operations.Reshape as Reshape (
    ExplodeOp (..),
    UnnestOp (..),
    flatten,
    transpose,
 )
import DataFrame.Operations.Statistics as Statistics (
    correlation,
    frequencies,
    genericPercentile,
    imputeWith,
    interQuartileRange,
    mean,
    meanMaybe,
    median,
    medianMaybe,
    percentile,
    skewness,
    standardDeviation,
    sum,
    summarize,
    variance,
 )
import DataFrame.Synthesis as Synthesis
import DataFrame.Operations.Subset as Subset (
    SelectionCriteria,
    byIndexRange,
    byName,
    byNameProperty,
    byNameRange,
    byProperty,
    cube,
    drop,
    dropLast,
    exclude,
    filter,
    filterAllJust,
    filterAllNothing,
    filterBy,
    filterJust,
    filterNothing,
    kFolds,
    randomSplit,
    range,
    sample,
    select,
    selectBy,
    selectRows,
    stratifiedSample,
    stratifiedSplit,
    take,
    takeLast,
 )
import DataFrame.Operations.Transformations as Transformations (
    apply,
    applyAtIndex,
    applyDouble,
    applyInt,
    applyMany,
    applyWhere,
    derive,
    deriveMany,
    deriveWithExpr,
    impute,
    safeApply,
 )
import DataFrame.Operations.Typing as Typing (
    ParseOptions (..),
    SafeReadMode (..),
    defaultParseOptions,
    effectiveSafeRead,
    parseDefaults,
 )
import DataFrame.Expression.Optimize as Optimize
import DataFrame.Expression.Operators as Operators
#ifdef WITH_TH
import DataFrame.TH as TH (
    declareColumns,
#ifdef WITH_CSV_TH
    declareColumnsFromCsvFile,
    declareColumnsFromCsvWithOpts,
    deriveSchemaValuesFromCsvFile,
    deriveSchemaValuesFromCsvWithOpts,
#endif
#ifdef WITH_PARQUET_TH
    declareColumnsFromParquetFile,
    deriveSchemaValuesFromParquetFile,
#endif
    declareColumnsWithPrefix,
    declareColumnsWithPrefix',
    declareSchemaValues,
 )
#endif
import DataFrame.Typed.Record as Record (
    HasSchema (..),
    fromRecords,
    toRecords,
 )
import DataFrame.Typed.Schema as TypedSchema (schemaColumnNames)
