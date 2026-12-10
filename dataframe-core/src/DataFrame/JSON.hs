{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE ViewPatterns #-}

-- | Minimal, zero-dependency, MIT-licensed RFC 8259 JSON backed by 'Any'.
module DataFrame.JSON (
    -- * Core types (reusing 'Any')
    Value,
    pattern Object,
    pattern Array,
    pattern String,
    pattern Number,
    pattern Bool,
    pattern Null,
    Object,
    Array,
    Pair,
    Parser,

    -- * Type classes
    ToJSON (..),
    FromJSON (..),

    -- * Construction & extraction
    object,
    (.=),
    (.:),
    (.:?),
    withObject,
    withText,
    withArray,
    parseEither,

    -- * Encoding & decoding
    encode,
    encodeToLazyText,
    decode,
    decodeFileStrict',
    eitherDecode,
    eitherDecodeStrict,
) where

import Control.Applicative (Alternative (..))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import Data.Char (chr, digitToInt, isDigit, isHexDigit, ord)
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.Map.Strict as M
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Text.Lazy as TL
import qualified Data.Text.Lazy.Encoding as TLE
import qualified Data.Vector as V
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.Internal.Row (Any, fromAny, toAny)
import qualified DataFrame.Internal.Row as Row
import Numeric (readFloat, showHex)

-- * Core Types (backed by DataFrame.Internal.Row.Any)

type Value = Any
type Object = M.Map Text Any
type Array = V.Vector Any
type Pair = (Text, Any)

pattern Object :: Object -> Value
pattern Object o <- (fromAny @Object -> Just o)
    where
        Object o = toAny o

pattern Array :: Array -> Value
pattern Array a <- (fromAny @Array -> Just a)
    where
        Array a = toAny a

pattern String :: Text -> Value
pattern String s <- (fromAny @Text -> Just s)
    where
        String s = toAny s

-- | Matches any JSON number in 'Any' ('Integer' or 'Double') as 'Double'.
matchNumber :: Value -> Maybe Double
matchNumber v =
    case fromAny @Double v of
        Just d -> Just d
        Nothing -> case fromAny @Integer v of
            Just n -> Just (fromInteger n)
            Nothing -> Nothing

pattern Number :: Double -> Value
pattern Number d <- (matchNumber -> Just d)
    where
        Number d = toAny d

pattern Bool :: Bool -> Value
pattern Bool b <- (fromAny @Bool -> Just b)
    where
        Bool b = toAny b

pattern Null :: Value
pattern Null = Row.Null

newtype Parser a = Parser {unParser :: Either String a}

instance Functor Parser where
    fmap f (Parser e) = Parser (fmap f e)

instance Applicative Parser where
    pure = Parser . Right
    Parser f <*> Parser x = Parser (f <*> x)

instance Monad Parser where
    Parser (Left err) >>= _ = Parser (Left err)
    Parser (Right x) >>= f = f x

instance MonadFail Parser where
    fail = Parser . Left

instance Alternative Parser where
    empty = Parser (Left "empty")
    Parser (Right x) <|> _ = Parser (Right x)
    Parser (Left _) <|> p = p

parseEither :: (a -> Parser b) -> a -> Either String b
parseEither p = unParser . p

-- * Type Classes

class ToJSON a where
    toJSON :: a -> Value
    toJSONList :: [a] -> Value
    toJSONList = Array . V.fromList . map toJSON

class FromJSON a where
    parseJSON :: Value -> Parser a
    parseJSONList :: Value -> Parser [a]
    parseJSONList (Array xs) = V.toList <$> traverse parseJSON xs
    parseJSONList v = fail ("expected Array, got " <> valueType v)

object :: [Pair] -> Value
object = Object . M.fromList

(.=) :: (ToJSON a) => Text -> a -> Pair
k .= v = (k, toJSON v)
infixr 8 .=

(.:) :: (FromJSON a) => Object -> Text -> Parser a
o .: k = case M.lookup k o of
    Nothing -> fail ("key " <> show k <> " not found")
    Just v -> parseJSON v
infixl 5 .:

(.:?) :: (FromJSON a) => Object -> Text -> Parser (Maybe a)
o .:? k = case M.lookup k o of
    Nothing -> pure Nothing
    Just Null -> pure Nothing
    Just v -> Just <$> parseJSON v
infixl 5 .:?

withObject :: String -> (Object -> Parser a) -> Value -> Parser a
withObject _ f (Object o) = f o
withObject expected _ v = fail ("expected " <> expected <> " (Object), got " <> valueType v)

withText :: String -> (Text -> Parser a) -> Value -> Parser a
withText _ f (String s) = f s
withText expected _ v = fail ("expected " <> expected <> " (String), got " <> valueType v)

withArray :: String -> (Array -> Parser a) -> Value -> Parser a
withArray _ f (Array a) = f a
withArray expected _ v = fail ("expected " <> expected <> " (Array), got " <> valueType v)

valueType :: Value -> String
valueType (Object _) = "Object"
valueType (Array _) = "Array"
valueType (String _) = "String"
valueType (Number _) = "Number"
valueType (Bool _) = "Bool"
valueType Null = "Null"
valueType _ = "Any"

-- * Integral Parsing Helpers

parseExactInteger :: String -> Value -> Parser Integer
parseExactInteger tyName v =
    case fromAny @Integer v of
        Just n -> pure n
        Nothing -> case fromAny @Double v of
            Just d
                | isNaN d || isInfinite d ->
                    fail ("expected " <> tyName <> ", got non-finite Double")
                | let n = round d :: Integer
                , fromInteger n == d ->
                    pure n
                | otherwise ->
                    fail ("expected integral " <> tyName <> ", got fractional number " <> show d)
            Nothing -> fail ("expected " <> tyName <> ", got " <> valueType v)

parseBoundedIntegral ::
    forall a. (Integral a, Bounded a) => String -> Value -> Parser a
parseBoundedIntegral tyName v = do
    n <- parseExactInteger tyName v
    let lo = toInteger (minBound :: a)
        hi = toInteger (maxBound :: a)
    if n >= lo && n <= hi
        then pure (fromInteger n)
        else fail (tyName <> " out of bounds: " <> show n)

-- * Instances

instance ToJSON Value where toJSON = id
instance FromJSON Value where parseJSON = pure

instance ToJSON Bool where toJSON = Bool
instance FromJSON Bool where
    parseJSON (Bool b) = pure b
    parseJSON v = fail ("expected Bool, got " <> valueType v)

instance ToJSON Double where
    toJSON d
        | isNaN d || isInfinite d = Null
        | otherwise = Number d
instance FromJSON Double where
    parseJSON (Number d) = pure d
    parseJSON v = fail ("expected Number, got " <> valueType v)

instance ToJSON Float where
    toJSON f
        | isNaN f || isInfinite f = Null
        | otherwise = Number (realToFrac f)
instance FromJSON Float where
    parseJSON (Number d) = pure (realToFrac d)
    parseJSON v = fail ("expected Number, got " <> valueType v)

instance ToJSON Int where toJSON = toAny . toInteger
instance FromJSON Int where parseJSON = parseBoundedIntegral "Int"

instance ToJSON Int8 where toJSON = toAny . toInteger
instance FromJSON Int8 where parseJSON = parseBoundedIntegral "Int8"

instance ToJSON Int16 where toJSON = toAny . toInteger
instance FromJSON Int16 where parseJSON = parseBoundedIntegral "Int16"

instance ToJSON Int32 where toJSON = toAny . toInteger
instance FromJSON Int32 where parseJSON = parseBoundedIntegral "Int32"

instance ToJSON Int64 where toJSON = toAny . toInteger
instance FromJSON Int64 where parseJSON = parseBoundedIntegral "Int64"

instance ToJSON Word where toJSON = toAny . toInteger
instance FromJSON Word where parseJSON = parseBoundedIntegral "Word"

instance ToJSON Word8 where toJSON = toAny . toInteger
instance FromJSON Word8 where parseJSON = parseBoundedIntegral "Word8"

instance ToJSON Word16 where toJSON = toAny . toInteger
instance FromJSON Word16 where parseJSON = parseBoundedIntegral "Word16"

instance ToJSON Word32 where toJSON = toAny . toInteger
instance FromJSON Word32 where parseJSON = parseBoundedIntegral "Word32"

instance ToJSON Word64 where toJSON = toAny . toInteger
instance FromJSON Word64 where parseJSON = parseBoundedIntegral "Word64"

instance ToJSON Integer where toJSON = toAny
instance FromJSON Integer where parseJSON = parseExactInteger "Integer"

instance ToJSON Text where toJSON = String
instance FromJSON Text where
    parseJSON (String s) = pure s
    parseJSON v = fail ("expected String, got " <> valueType v)

instance ToJSON Char where
    toJSON = String . T.singleton
    toJSONList = String . T.pack

instance FromJSON Char where
    parseJSON (String s)
        | T.length s == 1 = pure (T.head s)
        | otherwise = fail "expected single-character String"
    parseJSON v = fail ("expected Char, got " <> valueType v)
    parseJSONList (String s) = pure (T.unpack s)
    parseJSONList v = fail ("expected String, got " <> valueType v)

instance (ToJSON a) => ToJSON (Maybe a) where
    toJSON Nothing = Null
    toJSON (Just x) = toJSON x

instance (FromJSON a) => FromJSON (Maybe a) where
    parseJSON Null = pure Nothing
    parseJSON v = Just <$> parseJSON v

instance (ToJSON a) => ToJSON [a] where
    toJSON = toJSONList

instance (FromJSON a) => FromJSON [a] where
    parseJSON = parseJSONList

instance (ToJSON a) => ToJSON (V.Vector a) where
    toJSON = Array . V.map toJSON

instance (FromJSON a) => FromJSON (V.Vector a) where
    parseJSON (Array xs) = traverse parseJSON xs
    parseJSON v = fail ("expected Array, got " <> valueType v)

instance (ToJSON a, ToJSON b) => ToJSON (a, b) where
    toJSON (a, b) = Array (V.fromList [toJSON a, toJSON b])

instance (FromJSON a, FromJSON b) => FromJSON (a, b) where
    parseJSON (Array xs)
        | V.length xs == 2 = (,) <$> parseJSON (xs V.! 0) <*> parseJSON (xs V.! 1)
        | otherwise = fail "expected 2-element Array"
    parseJSON v = fail ("expected Array, got " <> valueType v)

instance (ToJSON a) => ToJSON (M.Map Text a) where
    toJSON = Object . M.map toJSON

instance (FromJSON a) => FromJSON (M.Map Text a) where
    parseJSON (Object o) = traverse parseJSON o
    parseJSON v = fail ("expected Object, got " <> valueType v)

-- * Fast Encoding

encode :: (ToJSON a) => a -> LBS.ByteString
encode = BB.toLazyByteString . buildValue . toJSON

encodeToLazyText :: (ToJSON a) => a -> TL.Text
encodeToLazyText = TLE.decodeUtf8 . encode

buildValue :: Value -> BB.Builder
buildValue Null = BB.string7 "null"
buildValue (Bool True) = BB.string7 "true"
buildValue (Bool False) = BB.string7 "false"
buildValue (fromAny @Integer -> Just n) = BB.integerDec n
buildValue (fromAny @Double -> Just d)
    | isNaN d || isInfinite d = BB.string7 "null"
    | otherwise = BB.doubleDec d
buildValue (String s) = buildString s
buildValue (Array xs)
    | V.null xs = BB.string7 "[]"
    | otherwise =
        BB.char7 '['
            <> buildValue (V.unsafeHead xs)
            <> V.foldr
                (\v acc -> BB.char7 ',' <> buildValue v <> acc)
                (BB.char7 ']')
                (V.unsafeTail xs)
buildValue (Object o) =
    case M.toList o of
        [] -> BB.string7 "{}"
        ((k0, v0) : rest) ->
            BB.char7 '{'
                <> buildPair k0 v0
                <> foldr (\(k, v) acc -> BB.char7 ',' <> buildPair k v <> acc) (BB.char7 '}') rest
  where
    buildPair k v = buildString k <> BB.char7 ':' <> buildValue v
-- Support typed primitives stored directly in Any
buildValue (fromAny @Int -> Just n) = BB.intDec n
buildValue (fromAny @Int8 -> Just n) = BB.int8Dec n
buildValue (fromAny @Int16 -> Just n) = BB.int16Dec n
buildValue (fromAny @Int32 -> Just n) = BB.int32Dec n
buildValue (fromAny @Int64 -> Just n) = BB.int64Dec n
buildValue (fromAny @Word -> Just n) = BB.wordDec n
buildValue (fromAny @Word8 -> Just n) = BB.word8Dec n
buildValue (fromAny @Word16 -> Just n) = BB.word16Dec n
buildValue (fromAny @Word32 -> Just n) = BB.word32Dec n
buildValue (fromAny @Word64 -> Just n) = BB.word64Dec n
buildValue (fromAny @Float -> Just f)
    | isNaN f || isInfinite f = BB.string7 "null"
    | otherwise = BB.floatDec f
buildValue (fromAny @String -> Just s) = buildString (T.pack s)
buildValue v = buildString (T.pack (show v))

-- | Chunked string encoder: emits unescaped UTF-8 spans in bulk via T.break.
buildString :: Text -> BB.Builder
buildString s = BB.char7 '"' <> go s <> BB.char7 '"'
  where
    needsEscape c = c == '"' || c == '\\' || ord c < 0x20
    go t =
        let (plain, rest) = T.break needsEscape t
            plainB = if T.null plain then mempty else TE.encodeUtf8Builder plain
         in case T.uncons rest of
                Nothing -> plainB
                Just (c, rest') -> plainB <> escapeChar c <> go rest'

escapeChar :: Char -> BB.Builder
escapeChar '"' = BB.string7 "\\\""
escapeChar '\\' = BB.string7 "\\\\"
escapeChar '\b' = BB.string7 "\\b"
escapeChar '\f' = BB.string7 "\\f"
escapeChar '\n' = BB.string7 "\\n"
escapeChar '\r' = BB.string7 "\\r"
escapeChar '\t' = BB.string7 "\\t"
escapeChar c =
    let hex = showHex (ord c) ""
        padded = replicate (4 - length hex) '0' ++ hex
     in BB.string7 ("\\u" ++ padded)

-- * Decoding (RFC 8259)

decode :: (FromJSON a) => LBS.ByteString -> Maybe a
decode bs = either (const Nothing) Just (eitherDecode bs)

decodeFileStrict' :: (FromJSON a) => FilePath -> IO (Maybe a)
decodeFileStrict' path = do
    bs <- BS.readFile path
    pure $! either (const Nothing) Just (eitherDecodeStrict bs)

eitherDecode :: (FromJSON a) => LBS.ByteString -> Either String a
eitherDecode = eitherDecodeStrict . LBS.toStrict

eitherDecodeStrict :: (FromJSON a) => BS.ByteString -> Either String a
eitherDecodeStrict bs =
    case TE.decodeUtf8' bs of
        Left err -> Left ("Invalid UTF-8 in JSON: " <> show err)
        Right txt -> do
            (val, rest) <- parseValue (skipWS txt)
            if T.null (skipWS rest)
                then parseEither parseJSON val
                else Left ("Trailing characters after JSON value: " <> show (T.take 20 rest))

skipWS :: Text -> Text
skipWS = T.dropWhile (\c -> c == ' ' || c == '\t' || c == '\n' || c == '\r')

parseValue :: Text -> Either String (Value, Text)
parseValue t = case T.uncons t of
    Nothing -> Left "Unexpected end of JSON input"
    Just ('{', rest) -> parseObject (skipWS rest)
    Just ('[', rest) -> parseArray (skipWS rest)
    Just ('"', rest) -> do
        (s, r) <- parseString rest
        Right (String s, r)
    Just ('t', _) ->
        case T.stripPrefix "true" t of
            Just rest -> Right (Bool True, rest)
            Nothing -> Left "Invalid JSON literal"
    Just ('f', _) ->
        case T.stripPrefix "false" t of
            Just rest -> Right (Bool False, rest)
            Nothing -> Left "Invalid JSON literal"
    Just ('n', _) ->
        case T.stripPrefix "null" t of
            Just rest -> Right (Null, rest)
            Nothing -> Left "Invalid JSON literal"
    Just (c, _)
        | c == '-' || isDigit c -> parseNumber t
        | otherwise -> Left ("Unexpected character in JSON: " <> show c)

parseObject :: Text -> Either String (Value, Text)
parseObject t = case T.uncons t of
    Just ('}', rest) -> Right (Object M.empty, rest)
    _ -> go M.empty t
  where
    go !acc cur = do
        rest1 <- case T.uncons (skipWS cur) of
            Just ('"', r) -> Right r
            _ -> Left "Expected string key in JSON object"
        (k, rest2) <- parseString rest1
        rest3 <- case T.uncons (skipWS rest2) of
            Just (':', r) -> Right r
            _ -> Left "Expected ':' after key in JSON object"
        (v, rest4) <- parseValue (skipWS rest3)
        let acc' = M.insert k v acc
        case T.uncons (skipWS rest4) of
            Just (',', rest5) -> go acc' rest5
            Just ('}', rest5) -> Right (Object acc', rest5)
            _ -> Left "Expected ',' or '}' in JSON object"

parseArray :: Text -> Either String (Value, Text)
parseArray t = case T.uncons t of
    Just (']', rest) -> Right (Array V.empty, rest)
    _ -> go [] t
  where
    go acc cur = do
        (v, rest1) <- parseValue (skipWS cur)
        let acc' = v : acc
        case T.uncons (skipWS rest1) of
            Just (',', rest2) -> go acc' rest2
            Just (']', rest2) -> Right (Array (V.fromList (reverse acc')), rest2)
            _ -> Left "Expected ',' or ']' in JSON array"

parseString :: Text -> Either String (Text, Text)
parseString = go []
  where
    go chunks t =
        let (chunk, rest) = T.break (\c -> c == '"' || c == '\\' || ord c < 0x20) t
         in case T.uncons rest of
                Nothing -> Left "Unterminated JSON string"
                Just ('"', rest') -> Right (T.concat (reverse (chunk : chunks)), rest')
                Just ('\\', rest') -> case T.uncons rest' of
                    Nothing -> Left "Unterminated escape in JSON string"
                    Just ('"', r) -> go ("\"" : chunk : chunks) r
                    Just ('\\', r) -> go ("\\" : chunk : chunks) r
                    Just ('/', r) -> go ("/" : chunk : chunks) r
                    Just ('b', r) -> go ("\b" : chunk : chunks) r
                    Just ('f', r) -> go ("\f" : chunk : chunks) r
                    Just ('n', r) -> go ("\n" : chunk : chunks) r
                    Just ('r', r) -> go ("\r" : chunk : chunks) r
                    Just ('t', r) -> go ("\t" : chunk : chunks) r
                    Just ('u', r) ->
                        case parseHex4 r of
                            Nothing -> Left "Invalid \\uXXXX escape in JSON string"
                            Just (code, r')
                                | code >= 0xD800 && code <= 0xDBFF ->
                                    case T.stripPrefix "\\u" r' >>= parseHex4 of
                                        Just (low, r'')
                                            | low >= 0xDC00 && low <= 0xDFFF ->
                                                let !cp = 0x10000 + (code - 0xD800) * 0x400 + (low - 0xDC00)
                                                 in go (T.singleton (chr cp) : chunk : chunks) r''
                                        _ -> go (T.singleton '\xFFFD' : chunk : chunks) r'
                                | code >= 0xDC00 && code <= 0xDFFF ->
                                    go (T.singleton '\xFFFD' : chunk : chunks) r'
                                | otherwise ->
                                    go (T.singleton (chr code) : chunk : chunks) r'
                    Just (c, _) -> Left ("Invalid escape sequence \\" <> [c])
                Just (c, _) ->
                    Left ("Unescaped control character in JSON string: " <> show c)

    parseHex4 :: Text -> Maybe (Int, Text)
    parseHex4 r =
        let (hex, r') = T.splitAt 4 r
         in if T.length hex == 4 && T.all isHexDigit hex
                then Just (T.foldl' (\a c -> a * 16 + digitToInt c) 0 hex, r')
                else Nothing

-- | Strict RFC 8259 number parser ('Integer' for ints, 'Double' for floats).
parseNumber :: Text -> Either String (Value, Text)
parseNumber t0 = do
    let (isNeg, t1) = case T.uncons t0 of
            Just ('-', r) -> (True, r)
            _ -> (False, t0)
    -- Integer part: "0" or [1-9][0-9]*
    (intPart, t2) <- case T.uncons t1 of
        Just ('0', r) ->
            case T.uncons r of
                Just (c, _) | isDigit c -> Left "Invalid JSON number: leading zero"
                _ -> Right ("0", r)
        Just (c, _)
            | isDigit c -> Right (T.span isDigit t1)
        _ -> Left "Invalid JSON number: expected digit"
    -- Optional fraction: "." [0-9]+
    (fracPart, t3) <- case T.uncons t2 of
        Just ('.', r) ->
            let (ds, r') = T.span isDigit r
             in if T.null ds
                    then Left "Invalid JSON number: expected digit after '.'"
                    else Right (T.cons '.' ds, r')
        _ -> Right (T.empty, t2)
    -- Optional exponent: [eE] [+-]? [0-9]+
    (expPart, t4) <- case T.uncons t3 of
        Just (e, r)
            | e == 'e' || e == 'E' ->
                let (sgn, r1) = case T.uncons r of
                        Just ('+', r') -> ("+", r')
                        Just ('-', r') -> ("-", r')
                        _ -> ("", r)
                    (ds, r2) = T.span isDigit r1
                 in if T.null ds
                        then Left "Invalid JSON number: expected digit in exponent"
                        else Right (T.singleton e <> sgn <> ds, r2)
        _ -> Right (T.empty, t3)
    if T.null fracPart && T.null expPart
        then
            let !mag =
                    T.foldl'
                        (\acc c -> acc * 10 + fromIntegral (digitToInt c))
                        (0 :: Integer)
                        intPart
                !val = if isNeg then negate mag else mag
             in Right (toAny val, t4)
        else
            let raw = T.unpack (intPart <> fracPart <> expPart)
             in case readFloat @Double raw of
                    [(val, "")]
                        | isInfinite val || isNaN val ->
                            Left ("JSON number out of finite Double range: " <> raw)
                        | otherwise ->
                            let !signedVal = if isNeg then negate val else val
                             in Right (toAny signedVal, t4)
                    _ -> Left ("Invalid JSON number: " <> raw)
