{-# LANGUAGE DuplicateRecordFields #-}

module DataFrame.IO.Parquet.Reader.Types (
    ReadPlan (..),
    PostDecodePlan (..),
    ColumnPlan (..),
    ColumnLayout (..),
    PageSlice (..),
    SlicePages (..),
    PageKind (..),
    PageEncoding (..),
    ParsedPageHeader (..),
    FixedOutKind (..),
    FixedColumnSpec (..),
    FixedDecodeSpec (..),
    fixedDecodeSpec,
    elementByteWidth,
    NullIntPolicy (..),
    ValidatedRowGroup (..),
    BytesLayout (..),
    RepeatedLayout (..),
    WorkerScratch,
    ByteSlab,
    is64BitInt,
    isBitmapAligned,
    checkedAdd,
    checkedMul,
    checkedNonNegInt,
    checkedNonNegInteger,
) where

import Data.Bits ((.&.))
import Data.Int (Int64)
import qualified Data.Text as T
import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU
import DataFrame.IO.Parquet.Thrift (
    ColumnChunk,
    CompressionCodec,
    ThriftType (..),
 )
import DataFrame.IO.Parquet.Utils (ColumnDescription)
import DataFrame.IO.Utils.RandomAccess (Range)
import DataFrame.Internal.Expression (Expr)
import Foreign.Storable (sizeOf)
import qualified Pinch

-- | Complete immutable read plan computed before allocating column memory.
data ReadPlan = ReadPlan
    { totalRows :: !Int
    , postDecode :: !PostDecodePlan
    , columnPlans :: !(VB.Vector ColumnPlan)
    }

-- | A row group with validated counts and chunks converted for repeated access.
data ValidatedRowGroup = ValidatedRowGroup
    { rowCount :: !Integer
    , chunks :: !(VB.Vector ColumnChunk)
    }

-- | Operations applied to the assembled dataframe after decoding.
data PostDecodePlan = PostDecodePlan
    { predicate :: !(Maybe (Expr Bool))
    , selectedColumns :: !(Maybe [T.Text])
    , rowRange :: !(Maybe (Int, Int))
    , selectedRows :: !(Maybe (VU.Vector Int))
    , safeRead :: !Bool
    }

-- | Per-column decode plan, resolved target layout, and scheduled page slices.
data ColumnPlan = ColumnPlan
    { columnIndex :: !Int
    , columnName :: !T.Text
    , description :: !ColumnDescription
    , layout :: !ColumnLayout
    , slices :: !(VB.Vector PageSlice)
    }

-- | Target decoding strategy for one leaf column.
data ColumnLayout
    = FixedColumn !FixedColumnSpec -- Fixed-width values, boxed or unboxed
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
    , encoding :: !PageEncoding
    , defEncoding :: !PageEncoding
    , repEncoding :: !PageEncoding
    , defByteLen :: !Int
    , repByteLen :: !Int
    , isCompressed :: !Bool
    }
    deriving (Eq, Show)

-- | Page source for one slice: raw file ranges until scanned into headers.
data SlicePages
    = -- | Unscanned @(dictionaryRange, dataRange)@ file byte ranges.
      RawSlice !(Maybe Range) !Range
    | -- | Pre-scanned @(dictionaryHeader, dataPageHeaders)@ for direct decode.
      ParsedSlice !(Maybe ParsedPageHeader) !(VB.Vector ParsedPageHeader)
    deriving (Eq, Show)

-- | One contiguous group of pages inside a single column chunk.
data PageSlice = PageSlice
    { pages :: !SlicePages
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

elementByteWidth :: FixedOutKind -> Int
elementByteWidth OutRaw32 = 4
elementByteWidth OutRaw64 = 8
elementByteWidth OutRaw96 = 12
elementByteWidth OutWidenInt32To64 = 8
elementByteWidth OutBoolByte = 1
elementByteWidth OutDecimal32ToDouble = 8
elementByteWidth OutDecimal64ToDouble = 8

-- | Complete decode and freeze semantics for a fixed-width column.
data FixedColumnSpec
    = FixedInt32 !NullIntPolicy
    | FixedInt64 !NullIntPolicy
    | FixedIntFrom32
    | FixedIntFrom64
    | FixedFloat
    | FixedDouble
    | FixedDecimal32 !Double
    | FixedDecimal64 !Double
    | FixedBool
    | FixedInteger
    | FixedInt96Timestamp
    | FixedTimestamp
        { unitsPerSecond :: !Int64
        , picosecondsPerUnit :: !Integer
        }

-- | Physical-to-buffer conversion parameters for the C decoder.
data FixedDecodeSpec = FixedDecodeSpec
    { physicalType :: !ThriftType
    , outputKind :: !FixedOutKind
    , decimalDivisor :: !Double
    }

-- | Whether a nullable integer column widens to 'Int' when no nulls appear.
data NullIntPolicy
    = KeepNarrow
    | WidenIfNoNulls
    deriving (Eq, Show)

fixedDecodeSpec :: FixedColumnSpec -> FixedDecodeSpec
fixedDecodeSpec spec = case spec of
    FixedInt32 _ -> decode INT32 OutRaw32 1.0
    FixedInt64 _ -> decode INT64 OutRaw64 1.0
    FixedIntFrom32
        | is64BitInt -> decode INT32 OutWidenInt32To64 1.0
        | otherwise -> decode INT32 OutRaw32 1.0
    FixedIntFrom64 -> decode INT64 OutRaw64 1.0
    FixedFloat -> decode FLOAT OutRaw32 1.0
    FixedDouble -> decode DOUBLE OutRaw64 1.0
    FixedDecimal32 divisor -> decode INT32 OutDecimal32ToDouble divisor
    FixedDecimal64 divisor -> decode INT64 OutDecimal64ToDouble divisor
    FixedBool -> decode BOOLEAN OutBoolByte 1.0
    FixedInteger -> decode INT64 OutRaw64 1.0
    FixedInt96Timestamp -> decode INT96 OutRaw96 1.0
    FixedTimestamp _ _ -> decode INT64 OutRaw64 1.0
  where
    decode physical = FixedDecodeSpec (physical Pinch.Enumeration)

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

-- | Opaque C slab holding decoded UTF-8 bytes and row offsets for one slice.
data ByteSlab

is64BitInt :: Bool
is64BitInt = sizeOf (0 :: Int) == 8

-- | Validity bitmaps can be shared only at byte-aligned destination rows.
isBitmapAligned :: Int -> Bool
isBitmapAligned row = row .&. 7 == 0

checkedAdd :: String -> Int -> Int -> Int
checkedAdd label a b =
    let r = toInteger a + toInteger b
     in if r < 0 || r > toInteger (maxBound :: Int)
            then error ("Integer overflow in " <> label)
            else fromInteger r

checkedMul :: String -> Int -> Int -> Int
checkedMul label a b =
    let r = toInteger a * toInteger b
     in if r < 0 || r > toInteger (maxBound :: Int)
            then error ("Integer overflow in " <> label)
            else fromInteger r

checkedNonNegInteger :: String -> Integer -> Integer
checkedNonNegInteger label n
    | n < 0 = error ("Negative " <> label <> ": " <> show n)
    | otherwise = n

checkedNonNegInt :: String -> Integer -> Int
checkedNonNegInt label n
    | n < 0 || n > toInteger (maxBound :: Int) =
        error ("Out-of-range " <> label <> ": " <> show n)
    | otherwise = fromInteger n
