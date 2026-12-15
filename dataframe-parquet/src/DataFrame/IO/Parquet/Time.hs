{-# LANGUAGE NumericUnderscores #-}

module DataFrame.IO.Parquet.Time where

import qualified Data.ByteString as BS
import Data.Int (Int64)
import Data.Time
import Data.Word
import DataFrame.IO.Parquet.Thrift (
    LogicalType (LT_TIMESTAMP),
    MicroSeconds (MicroSeconds),
    TimeUnit (..),
    TimestampType (..),
 )
import DataFrame.Internal.Binary (
    littleEndianWord32,
    littleEndianWord64,
    word32ToLittleEndian,
    word64ToLittleEndian,
 )
import Pinch (putField)

int96ToUTCTime :: BS.ByteString -> UTCTime
int96ToUTCTime bytes
    | BS.length bytes /= 12 = error "INT96 must be exactly 12 bytes"
    | otherwise =
        let (nanosBytes, julianBytes) = BS.splitAt 8 bytes
            nanosSinceMidnight = littleEndianWord64 nanosBytes
            julianDay = littleEndianWord32 julianBytes
         in julianDayAndNanosToUTCTime (fromIntegral julianDay) nanosSinceMidnight

julianDayAndNanosToUTCTime :: Integer -> Word64 -> UTCTime
julianDayAndNanosToUTCTime julianDay nanosSinceMidnight =
    let day = julianDayToDay julianDay
        secondsSinceMidnight = fromIntegral nanosSinceMidnight / (1_000_000_000 :: Double)
        diffTime = secondsToDiffTime (floor secondsSinceMidnight)
     in UTCTime day diffTime

julianDayToDay :: Integer -> Day
julianDayToDay julianDay =
    let a = julianDay + 32_044
        b = (4 * a + 3) `div` 146_097
        c = a - (146_097 * b) `div` 4
        d = (4 * c + 3) `div` 1461
        e = c - (1461 * d) `div` 4
        m = (5 * e + 2) `div` 153
        day = e - (153 * m + 2) `div` 5 + 1
        month = m + 3 - 12 * (m `div` 10)
        year = 100 * b + d - 4800 + m `div` 10
     in fromGregorian year (fromIntegral month) (fromIntegral day)

-- Unused for now; kept for the writer since int96 is deprecated.
utcTimeToInt96 :: UTCTime -> BS.ByteString
utcTimeToInt96 (UTCTime day diffTime) =
    let julianDay = dayToJulianDay day
        nanosSinceMidnight = floor (realToFrac diffTime * (1_000_000_000 :: Double))
        nanosBytes = word64ToLittleEndian nanosSinceMidnight
        julianBytes = word32ToLittleEndian (fromIntegral julianDay)
     in nanosBytes `BS.append` julianBytes

dayToJulianDay :: Day -> Integer
dayToJulianDay day =
    let (year, month, dayOfMonth) = toGregorian day
        a = (fromIntegral $ (14 - fromIntegral month) `div` (12 :: Integer)) :: Integer
        y = fromIntegral $ year + 4800 - a
        m = fromIntegral $ month + 12 * fromIntegral a - 3
     in fromIntegral dayOfMonth
            + (153 * m + 2) `div` 5
            + 365 * y
            + y `div` 4
            - y `div` 100
            + y `div` 400
            - 32_045

-- | Default Parquet logical type for UTC microsecond timestamps.
timestampLogical :: LogicalType
timestampLogical =
    LT_TIMESTAMP
        ( putField
            TimestampType
                { timestamp_isAdjustedToUTC = putField True
                , timestamp_unit = putField (MICROS (putField MicroSeconds))
                }
        )

-- | Tick rate @(ticksPerSecond, picosecondsPerTick)@ for a Parquet time unit.
timestampUnitScale :: TimeUnit -> (Int64, Integer)
timestampUnitScale (MILLIS _) = (1_000, 1_000_000_000)
timestampUnitScale (MICROS _) = (1_000_000, 1_000_000)
timestampUnitScale (NANOS _) = (1_000_000_000, 1_000)
{-# INLINE timestampUnitScale #-}

-- | Convert a 'UTCTime' to signed microseconds since the Unix epoch.
utcToMicros :: UTCTime -> Int64
utcToMicros (UTCTime day dt) =
    fromIntegral
        ( (toModifiedJulianDay day - 40_587) * 86_400 * 1_000_000
            + diffTimeToPicoseconds dt `div` 1_000_000
        )
{-# INLINE utcToMicros #-}

-- | Convert an epoch timestamp with the given tick rate to 'UTCTime'.
epochToUTCTime :: Int64 -> Integer -> Int64 -> UTCTime
epochToUTCTime ticksPerSecond psPerTick v =
    let (s, subTicks) = v `divMod` ticksPerSecond
        (days, sInDay) = s `divMod` 86_400
        ps = fromIntegral sInDay * 1_000_000_000_000 + fromIntegral subTicks * psPerTick
     in UTCTime
            (ModifiedJulianDay (40_587 + fromIntegral days))
            (picosecondsToDiffTime ps)
