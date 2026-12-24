{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE NumericUnderscores #-}

module DataFrame.IO.Parquet.Time (
    int96ToUTCTime,
    julianDayAndNanosToUTCTime,
    julianDayToDay,
    utcTimeToInt96,
    dayToJulianDay,
    timestampLogical,
    timestampUnitScale,
    utcToMicros,
    epochToUTCTime,
    unixEpoch,
    int96At,
) where

import Data.Bits (shiftL, (.|.))
import qualified Data.ByteString as BS
import Data.Int (Int64)
import Data.Primitive.ByteArray (ByteArray, indexByteArray)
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

julianDayOffset :: Integer
julianDayOffset = 2_400_001

unixEpochMjd :: Integer
unixEpochMjd = 40_587

unixEpoch :: UTCTime
unixEpoch = UTCTime (ModifiedJulianDay unixEpochMjd) 0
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
julianDayToDay jdn = ModifiedJulianDay (jdn - julianDayOffset)

-- Unused for now; kept for the writer since int96 is deprecated.
utcTimeToInt96 :: UTCTime -> BS.ByteString
utcTimeToInt96 (UTCTime day diffTime) =
    let julianDay = dayToJulianDay day
        nanosSinceMidnight = fromInteger (diffTimeToPicoseconds diffTime `div` 1_000)
        nanosBytes = word64ToLittleEndian nanosSinceMidnight
        julianBytes = word32ToLittleEndian (fromIntegral julianDay)
     in nanosBytes `BS.append` julianBytes

dayToJulianDay :: Day -> Integer
dayToJulianDay day = toModifiedJulianDay day + julianDayOffset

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
        ( (toModifiedJulianDay day - unixEpochMjd) * 86_400 * 1_000_000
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
            (ModifiedJulianDay (unixEpochMjd + fromIntegral days))
            (picosecondsToDiffTime ps)

int96At :: ByteArray -> Int -> UTCTime
int96At ba i =
    let !base = i * 12
        byte k = fromIntegral (indexByteArray ba (base + k) :: Word8) :: Word64
        !nanos =
            byte 0
                .|. (byte 1 `shiftL` 8)
                .|. (byte 2 `shiftL` 16)
                .|. (byte 3 `shiftL` 24)
                .|. (byte 4 `shiftL` 32)
                .|. (byte 5 `shiftL` 40)
                .|. (byte 6 `shiftL` 48)
                .|. (byte 7 `shiftL` 56)
        !jday =
            byte 8
                .|. (byte 9 `shiftL` 8)
                .|. (byte 10 `shiftL` 16)
                .|. (byte 11 `shiftL` 24)
     in julianDayAndNanosToUTCTime (fromIntegral jday) nanos
