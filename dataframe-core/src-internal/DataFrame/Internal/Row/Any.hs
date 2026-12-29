{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE InstanceSigs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE ViewPatterns #-}

module DataFrame.Internal.Row.Any (
    Any (..),
    Row,
    showValue,
    toAny,
    fromAny,
    buildJsonValue,
    buildJsonObject,
    buildJsonArray,
    buildJsonString,
    encodeObjectText,
    encodeArrayText,
) where

import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V

import Data.Char (ord)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Maybe (fromMaybe)
import Data.Type.Equality (TestEquality (..))
import Data.Typeable (type (:~:) (..))
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.Internal.Column.Base (Columnable)
import Numeric (showHex)
import Type.Reflection (typeOf, typeRep)

data Any where
    Value :: (Columnable a) => a -> Any
    -- Null is its own constructor to avoid unpacking a Value (Maybe a).
    Null :: Any

type Row = V.Vector Any

instance Eq Any where
    (==) :: Any -> Any -> Bool
    (Value a) == (Value b) = fromMaybe False $ do
        Refl <- testEquality (typeOf a) (typeOf b)
        return $ a == b
    Null == Null = True
    _ == _ = False

instance Show Any where
    show :: Any -> String
    show (Value a) = T.unpack (showValue a)
    show Null = "null"

showValue :: forall a. (Columnable a) => a -> T.Text
showValue v
    | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) = v
    | Just Refl <- testEquality (typeRep @a) (typeRep @String) = T.pack v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(M.Map T.Text Any)) =
        encodeObjectText v
    | Just Refl <- testEquality (typeRep @a) (typeRep @(V.Vector Any)) =
        encodeArrayText v
    | otherwise = T.pack (show v)

-- | Wraps a value into an @Any@ type to represent rows as heterogeneous lists.
toAny :: forall a. (Columnable a) => a -> Any
toAny = Value

-- | Unwraps a value from an @Any@ type. A 'Null' cell yields 'Nothing'.
fromAny :: forall a. (Columnable a) => Any -> Maybe a
fromAny Null = Nothing
fromAny (Value (v :: b)) = do
    Refl <- testEquality (typeRep @a) (typeRep @b)
    pure v

-- | Render a JSON object ('M.Map' 'T.Text' 'Any') as RFC 8259 JSON text.
encodeObjectText :: M.Map T.Text Any -> T.Text
encodeObjectText = TE.decodeUtf8 . LBS.toStrict . BB.toLazyByteString . buildJsonObject

-- | Render a JSON array ('V.Vector' 'Any') as RFC 8259 JSON text.
encodeArrayText :: V.Vector Any -> T.Text
encodeArrayText = TE.decodeUtf8 . LBS.toStrict . BB.toLazyByteString . buildJsonArray

buildJsonObject :: M.Map T.Text Any -> BB.Builder
buildJsonObject o =
    case M.toList o of
        [] -> BB.string7 "{}"
        ((k0, v0) : rest) ->
            BB.char7 '{'
                <> buildPair k0 v0
                <> foldr (\(k, v) acc -> BB.char7 ',' <> buildPair k v <> acc) (BB.char7 '}') rest
  where
    buildPair k v = buildJsonString k <> BB.char7 ':' <> buildJsonValue v

buildJsonArray :: V.Vector Any -> BB.Builder
buildJsonArray xs
    | V.null xs = BB.string7 "[]"
    | otherwise =
        BB.char7 '['
            <> buildJsonValue (V.unsafeHead xs)
            <> V.foldr
                (\v acc -> BB.char7 ',' <> buildJsonValue v <> acc)
                (BB.char7 ']')
                (V.unsafeTail xs)

buildJsonValue :: Any -> BB.Builder
buildJsonValue Null = BB.string7 "null"
buildJsonValue (fromAny @Bool -> Just True) = BB.string7 "true"
buildJsonValue (fromAny @Bool -> Just False) = BB.string7 "false"
buildJsonValue (fromAny @Integer -> Just n) = BB.integerDec n
buildJsonValue (fromAny @Double -> Just d)
    | isNaN d || isInfinite d = BB.string7 "null"
    | otherwise = BB.doubleDec d
buildJsonValue (fromAny @T.Text -> Just s) = buildJsonString s
buildJsonValue (fromAny @(V.Vector Any) -> Just xs) = buildJsonArray xs
buildJsonValue (fromAny @(M.Map T.Text Any) -> Just o) = buildJsonObject o
-- Support typed primitives stored directly in Any
buildJsonValue (fromAny @Int -> Just n) = BB.intDec n
buildJsonValue (fromAny @Int8 -> Just n) = BB.int8Dec n
buildJsonValue (fromAny @Int16 -> Just n) = BB.int16Dec n
buildJsonValue (fromAny @Int32 -> Just n) = BB.int32Dec n
buildJsonValue (fromAny @Int64 -> Just n) = BB.int64Dec n
buildJsonValue (fromAny @Word -> Just n) = BB.wordDec n
buildJsonValue (fromAny @Word8 -> Just n) = BB.word8Dec n
buildJsonValue (fromAny @Word16 -> Just n) = BB.word16Dec n
buildJsonValue (fromAny @Word32 -> Just n) = BB.word32Dec n
buildJsonValue (fromAny @Word64 -> Just n) = BB.word64Dec n
buildJsonValue (fromAny @Float -> Just f)
    | isNaN f || isInfinite f = BB.string7 "null"
    | otherwise = BB.floatDec f
buildJsonValue (fromAny @String -> Just s) = buildJsonString (T.pack s)
buildJsonValue v = buildJsonString (T.pack (show v))

-- | Chunked string encoder: emits unescaped UTF-8 spans in bulk via T.break.
buildJsonString :: T.Text -> BB.Builder
buildJsonString s = BB.char7 '"' <> go s <> BB.char7 '"'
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
