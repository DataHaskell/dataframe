{-# LANGUAGE DuplicateRecordFields #-}

module DataFrame.IO.Parquet.Reader.Types (
    ReadPlan (..),
    ColumnPlan (..),
    ColumnLayout (..),
    PageSlice (..),
    PageKind (..),
    PageEncoding (..),
    ParsedPageHeader (..),
    FixedOutKind (..),
    FixedLayout (..),
    FixedFreeze (..),
    BytesLayout (..),
    RepeatedLayout (..),
    WorkerScratch,
) where

import Data.Int (Int64)
import qualified Data.Text as T
import qualified Data.Vector as VB
import DataFrame.IO.Parquet.Metadata (NativeTypeHint)
import DataFrame.IO.Parquet.Reader.Options (ParquetReadOptions)
import DataFrame.IO.Parquet.Thrift (CompressionCodec, ThriftType)
import DataFrame.IO.Parquet.Utils (ColumnDescription)
import DataFrame.IO.Utils.RandomAccess (Range)

-- | Complete immutable read plan computed before allocating column memory.
data ReadPlan = ReadPlan
    { totalRows :: !Int
    , postOptions :: !ParquetReadOptions
    , columnPlans :: !(VB.Vector ColumnPlan)
    }

-- | Per-column decode plan, resolved target layout, and scheduled page slices.
data ColumnPlan = ColumnPlan
    { columnIndex :: !Int
    , columnName :: !T.Text
    , description :: !ColumnDescription
    , nativeHint :: !NativeTypeHint
    , widenIntegers :: !Bool
    , layout :: !ColumnLayout
    , slices :: !(VB.Vector PageSlice)
    }

-- | Target decoding strategy for one leaf column.
data ColumnLayout
    = FixedColumn !FixedLayout !FixedFreeze -- for unboxed values
    | BytesColumn !BytesLayout
    | RepeatedColumn !RepeatedLayout

-- | Parquet page type tag matching the C page-header parser.
data PageKind
    = PageData
    | PageDataV2
    | PageDictionary
    | PageIndex
    deriving (Eq, Show)

-- | Parquet encoding tag relevant to page slicing and decoding.
data PageEncoding
    = EncPlain
    | EncDict
    | EncRle
    | EncOther
    deriving (Eq, Show)

-- | Pre-parsed Parquet page header and file byte offset of its payload.
data ParsedPageHeader = ParsedPageHeader
    { payloadOffset :: !Int64
    , pageKind :: !PageKind
    , headerBytes :: !Int
    , compressedBytes :: !Int
    , uncompressedBytes :: !Int
    , numValues :: !Int
    , numRows :: !Int
    , encoding :: !PageEncoding
    , defEncoding :: !PageEncoding
    , repEncoding :: !PageEncoding
    , defByteLen :: !Int
    , repByteLen :: !Int
    , isCompressed :: !Bool
    }
    deriving (Eq, Show)

-- | One contiguous group of pages inside a single column chunk.
data PageSlice = PageSlice
    { dictionaryRange :: !(Maybe Range)
    , dictionaryHeader :: !(Maybe ParsedPageHeader)
    , dataRange :: !Range
    , pageHeaders :: !(Maybe (VB.Vector ParsedPageHeader))
    , codec :: !CompressionCodec
    , destinationRow :: !Int
    , rowCount :: !Int
    , uncompressedBytes :: !Int
    }

-- | Fixed-width byte representation written by the C decoder.
data FixedOutKind
    = OutRaw32
    | OutRaw64
    | OutRaw96
    | OutWidenInt32To64
    | OutBoolByte
    | OutDecimal32ToDouble
    | OutDecimal64ToDouble
    deriving (Eq, Show)

-- | Physical-to-buffer conversion parameters for a fixed-width column.
data FixedLayout = FixedLayout
    { physicalType :: !ThriftType
    , outputKind :: !FixedOutKind
    , decimalDivisor :: !Double
    }

-- | Final Haskell column representation to freeze a fixed-width buffer into.
data FixedFreeze
    = FreezeInt32
    | FreezeInt64
    | FreezeInt
    | FreezeFloat
    | FreezeDouble
    | FreezeBool
    | FreezeInteger
    | FreezeInt96Timestamp
    | FreezeTimestamp
        { unitsPerSecond :: !Int64
        , picosecondsPerUnit :: !Integer
        }

-- | Physical layout for variable- or fixed-length byte-array text columns.
data BytesLayout = BytesLayout
    { physicalType :: !ThriftType
    , fixedByteLength :: !Int
    }

-- | Physical layout and nesting levels for repeated columns (maxRep > 0).
data RepeatedLayout = RepeatedLayout
    { physicalType :: !ThriftType
    , fixedByteLength :: !Int
    , maxRepetitionLevel :: !Int
    , maxDefinitionLevel :: !Int
    }

-- | Opaque per-worker reusable C decompression and dictionary scratchpad.
data WorkerScratch
