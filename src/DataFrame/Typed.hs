{-# LANGUAGE CPP #-}
{-# LANGUAGE DataKinds #-}

-- | A type-safe layer that tracks column names and types over the core API.
module DataFrame.Typed (
    -- * Core types, expressions, operations, and statistics
    module DataFrame.Typed.Base,

#ifdef WITH_TH
    -- * Template Haskell
    deriveSchema,
#ifdef WITH_CSV_TH
    deriveSchemaFromCsvFile,
    deriveSchemaFromCsvFileWith,
#endif
#ifdef WITH_PARQUET_TH
    deriveSchemaFromParquetFile,
#endif
    deriveSchemaFromType,
    deriveSchemaFromTypeWith,
    SchemaOptions (..),
    defaultSchemaOptions,
#endif

    -- * Terminal display
    display,

    -- * IO
    readJSON,
    readJSONEither,
#ifdef WITH_CSV
    ReadOptions (..),
    defaultReadOptions,
    readCsv,
    readCsvWithError,
    readCsvWithOpts,
    readTsv,
    readSeparated,
    writeCsv,
    writeTsv,
    writeSeparated,
#endif
#ifdef WITH_PARQUET
    ParquetReadOptions (..),
    ParquetWriteOptions (..),
    defaultParquetReadOptions,
    defaultParquetWriteOptions,
    readParquet,
    readParquetWithError,
    readParquetWithOpts,
    readParquetFiles,
    readParquetFilesWithOpts,
    writeParquet,
    writeParquetWithOptions,
#endif
) where

import DataFrame.Typed.Base
#ifdef WITH_CSV
import DataFrame.IO.CSV (ReadOptions (..), defaultReadOptions)
import DataFrame.Typed.IO.CSV (
    readCsv,
    readCsvWithError,
    readCsvWithOpts,
    readSeparated,
    readTsv,
    writeCsv,
    writeSeparated,
    writeTsv,
 )
#endif
#ifdef WITH_PARQUET
import DataFrame.IO.Parquet (
    ParquetReadOptions (..),
    ParquetWriteOptions (..),
    defaultParquetReadOptions,
    defaultParquetWriteOptions,
 )
import DataFrame.Typed.IO.Parquet (
    readParquet,
    readParquetFiles,
    readParquetFilesWithOpts,
    readParquetWithError,
    readParquetWithOpts,
    writeParquet,
    writeParquetWithOptions,
 )
#endif
import DataFrame.Typed.IO.JSON (readJSON, readJSONEither)
import DataFrame.Typed.Interop (display)
#ifdef WITH_TH
import DataFrame.Typed.TH (
    SchemaOptions (..),
    defaultSchemaOptions,
    deriveSchema,
#ifdef WITH_CSV_TH
    deriveSchemaFromCsvFile,
    deriveSchemaFromCsvFileWith,
#endif
#ifdef WITH_PARQUET_TH
    deriveSchemaFromParquetFile,
#endif
    deriveSchemaFromType,
    deriveSchemaFromTypeWith,
 )
#endif
