{-# LANGUAGE CPP #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

module DataFrame.Internal.Parsing where

import qualified Data.ByteString.Char8 as C
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Text.IO as TIO

import Data.ByteString.Lex.Fractional
import Data.Text.Read (decimal, double, signed)
import Data.Time (Day, defaultTimeLocale, parseTimeM)
import GHC.Stack (HasCallStack)
import System.IO (
    Handle,
    IOMode (..),
    hIsEOF,
    hSetEncoding,
    hTell,
    utf8,
    withFile,
 )
import Prelude hiding (takeWhile)

isNullish :: T.Text -> Bool
isNullish =
    ( `S.member`
        S.fromList
            ["Nothing", "NULL", "", " ", "nan", "null", "N/A", "NaN", "NAN", "NA"]
    )

isNullishBS :: C.ByteString -> Bool
isNullishBS =
    ( `S.member`
        S.fromList
            ["Nothing", "NULL", "", " ", "nan", "null", "N/A", "NaN", "NAN", "NA"]
    )

isTrueish :: T.Text -> Bool
isTrueish t = t `elem` ["True", "true", "TRUE"]

isFalseish :: T.Text -> Bool
isFalseish t = t `elem` ["False", "false", "FALSE"]

readBool :: (HasCallStack) => T.Text -> Maybe Bool
readBool s
    | isTrueish s = Just True
    | isFalseish s = Just False
    | otherwise = Nothing

readByteStringBool :: C.ByteString -> Maybe Bool
readByteStringBool s
    | s `elem` ["True", "true", "TRUE"] = Just True
    | s `elem` ["False", "false", "FALSE"] = Just False
    | otherwise = Nothing

readByteStringDate :: String -> C.ByteString -> Maybe Day
readByteStringDate fmt = parseTimeM True defaultTimeLocale fmt . C.unpack

readInteger :: (HasCallStack) => T.Text -> Maybe Integer
readInteger s = case signed decimal (T.strip s) of
    Left _ -> Nothing
    Right (value, "") -> Just value
    Right (_value, _) -> Nothing

readInt :: (HasCallStack) => T.Text -> Maybe Int
readInt s = case signed decimal (T.strip s) of
    Left _ -> Nothing
    Right (value, "") -> Just value
    Right (_value, _) -> Nothing
{-# INLINE readInt #-}

readByteStringInt :: (HasCallStack) => C.ByteString -> Maybe Int
#if MIN_VERSION_bytestring(0,12,0)
-- bytestring >= 0.12: 'C.readInt' returns 'Nothing' on overflow.
readByteStringInt s = case C.readInt (C.strip s) of
    Just (value, "") -> Just value
    _ -> Nothing
#else
-- bytestring < 0.12 'C.readInt' wraps on overflow; long fields use Integer.
readByteStringInt s
    | C.length t <= 18 = case C.readInt t of
        Just (value, "") -> Just value
        _ -> Nothing
    | otherwise = case C.readInteger t of
        Just (value, "")
            | value >= toInteger (minBound :: Int)
            , value <= toInteger (maxBound :: Int) ->
                Just (fromInteger value)
        _ -> Nothing
  where
    t = C.strip s
#endif
{-# INLINE readByteStringInt #-}

readByteStringDouble :: (HasCallStack) => C.ByteString -> Maybe Double
readByteStringDouble s =
    let
        readFunc = if C.any (\c -> c == 'e' || c == 'E') s then readExponential else readDecimal
     in
        case readSigned readFunc (C.strip s) of
            Nothing -> Nothing
            Just (value, "") -> Just value
            Just (_value, _) -> Nothing
{-# INLINE readByteStringDouble #-}

readDouble :: (HasCallStack) => T.Text -> Maybe Double
readDouble s =
    case signed double s of
        Left _ -> Nothing
        Right (value, "") -> Just value
        Right (_value, _) -> Nothing
{-# INLINE readDouble #-}

readIntegerEither :: (HasCallStack) => T.Text -> Either T.Text Integer
readIntegerEither s = case signed decimal (T.strip s) of
    Left _ -> Left s
    Right (value, "") -> Right value
    Right (_value, _) -> Left s
{-# INLINE readIntegerEither #-}

readIntEither :: (HasCallStack) => T.Text -> Either T.Text Int
readIntEither s = case signed decimal (T.strip s) of
    Left _ -> Left s
    Right (value, "") -> Right value
    Right (_value, _) -> Left s
{-# INLINE readIntEither #-}

readDoubleEither :: (HasCallStack) => T.Text -> Either T.Text Double
readDoubleEither s =
    case signed double s of
        Left _ -> Left s
        Right (value, "") -> Right value
        Right (_value, _) -> Left s
{-# INLINE readDoubleEither #-}

parseSep :: Char -> T.Text -> [T.Text]
parseSep sep s = case parseRecordFromText sep True s of
    Right (row, _) -> row
    Left err -> error err
{-# INLINE parseSep #-}

-- | Incrementally parse one CSV record; 'Nothing' means more input needed.
parseRecordIncremental ::
    Char -> Bool -> T.Text -> Either String (Maybe ([T.Text], T.Text))
parseRecordIncremental sep atEOF = goFields []
  where
    goFields acc t =
        case parseField t of
            Left err -> Left err
            Right Nothing -> Right Nothing
            Right (Just (fld, rest)) ->
                let acc' = fld : acc
                 in case T.uncons rest of
                        Nothing ->
                            if atEOF
                                then Right (Just (reverse acc', T.empty))
                                else Right Nothing
                        Just (c, rest')
                            | c == sep -> goFields acc' rest'
                            | c == '\n' -> Right (Just (reverse acc', rest'))
                            | c == '\r' ->
                                case T.uncons rest' of
                                    Just ('\n', rest'') -> Right (Just (reverse acc', rest''))
                                    Nothing | not atEOF -> Right Nothing
                                    _ -> Right (Just (reverse acc', rest'))
                            | otherwise -> Left ("Unexpected character in CSV record: " <> show c)

    parseField t =
        case T.uncons t of
            Nothing ->
                if atEOF then Right (Just (T.empty, T.empty)) else Right Nothing
            Just ('"', rest) -> parseQuoted [] rest
            _ ->
                let (fld, rest) = T.break (\c -> c == sep || c == '\n' || c == '\r' || c == '"') t
                 in if T.null rest && not atEOF
                        then Right Nothing
                        else Right (Just (fld, rest))

    parseQuoted chunks t =
        let (chunk, rest) = T.break (\c -> c == '"' || c == '\\') t
         in case T.uncons rest of
                Nothing ->
                    if atEOF
                        then Left "Unterminated quoted field in CSV"
                        else Right Nothing
                Just ('"', rest') ->
                    case T.uncons rest' of
                        -- RFC 4180 doubled quote "" inside a quoted field
                        Just ('"', rest'') ->
                            parseQuoted ("\"" : chunk : chunks) rest''
                        Nothing | not atEOF -> Right Nothing
                        _ -> Right (Just (T.concat (reverse (chunk : chunks)), rest'))
                Just ('\\', rest') ->
                    case T.uncons rest' of
                        Nothing ->
                            if atEOF
                                then Left "Unterminated escape in quoted CSV field"
                                else Right Nothing
                        Just (esc, rest'')
                            | esc == '\\' || esc == '"' ->
                                parseQuoted (T.singleton esc : chunk : chunks) rest''
                            | otherwise ->
                                Left ("Invalid escape sequence in CSV quoted field: \\" <> [esc])
                _ -> Left "Unexpected state in quoted CSV field"

parseRecordFromText ::
    Char -> Bool -> T.Text -> Either String ([T.Text], T.Text)
parseRecordFromText sep atEOF input =
    case parseRecordIncremental sep atEOF input of
        Left err -> Left err
        Right (Just res) -> Right res
        Right Nothing -> Left "Incomplete CSV record"

-- | First pass to count rows for exact allocation.
countRows :: Char -> FilePath -> IO Int
countRows c path = withFile path ReadMode $ \h ->
    hSetEncoding h utf8 >> go 0 "" h
  where
    go n input h = do
        isEOF <- hIsEOF h
        if isEOF && T.null input
            then pure n
            else do
                (_, unconsumed) <- readSingleLine c input h
                go (n + 1) unconsumed h
{-# INLINE countRows #-}

-- | Infer the Haskell type name from a text sample.
inferValueType :: T.Text -> T.Text
inferValueType s = case readInt s of
    Just _ -> "Int"
    Nothing -> case readDouble s of
        Just _ -> "Double"
        Nothing -> "Other"
{-# INLINE inferValueType #-}

-- | Read a single CSV row from a handle using the given separator.
readSingleLine :: Char -> T.Text -> Handle -> IO ([T.Text], T.Text)
readSingleLine c unused handle = go unused
  where
    go buf = do
        atEOF <- hIsEOF handle
        case parseRecordIncremental c atEOF buf of
            Left err -> do
                erpos <- hTell handle
                fail $
                    "Failed to parse CSV file around "
                        <> show erpos
                        <> " byte; due: "
                        <> err
            Right (Just res) -> return res
            Right Nothing -> do
                chunk <- TIO.hGetChunk handle
                if T.null chunk
                    then case parseRecordIncremental c True buf of
                        Left err -> do
                            erpos <- hTell handle
                            fail $
                                "Failed to parse CSV file around "
                                    <> show erpos
                                    <> " byte; due: "
                                    <> err
                        Right (Just res) -> return res
                        Right Nothing -> fail "Unexpected EOF while parsing CSV row"
                    else go (buf <> chunk)
