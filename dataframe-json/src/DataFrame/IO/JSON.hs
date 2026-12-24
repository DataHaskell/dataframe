{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.IO.JSON (
    readJSON,
    readJSONEither,
) where

import qualified Data.ByteString.Lazy as LBS
import qualified Data.ByteString.Lazy.Char8 as LBSC
import Data.Char (isSpace, toLower)
import Data.Containers.ListUtils (nubOrd)
import Data.List (isSuffixOf)
import qualified Data.Map.Strict as M
import Data.Maybe (isJust)
import Data.Text (Text)
import qualified Data.Vector as V
import DataFrame.JSON

import Control.Monad
import qualified DataFrame.Internal.Column as D
import qualified DataFrame.Internal.DataFrame as D
import DataFrame.Internal.Row (fromAny)

-- | Decode an array of objects. Absent fields and explicit nulls are missing.
readJSONEither :: LBS.ByteString -> Either String D.DataFrame
readJSONEither bs = do
    v <- eitherDecode bs
    fromObjects <$> toArrayOfObjects v

fromObjects :: V.Vector Object -> D.DataFrame
fromObjects rows =
    case nubOrd (concatMap M.keys (V.toList rows)) of
        [] -> D.empty{D.dataframeDimensions = (V.length rows, 0)}
        names -> D.fromColumns [(name, buildColumn rows name) | name <- names]

readJSON :: FilePath -> IO D.DataFrame
readJSON path = do
    contents <- LBS.readFile path
    let isLines = any (`isSuffixOf` map toLower path) [".jsonl", ".ndjson"]
        reader
            | isLines
            , Just ('[', _) <- LBSC.uncons (LBSC.dropWhile isSpace contents) =
                readJSONEither
            | isLines = readLines
            | otherwise = readJSONEither
    case reader contents of
        Left err -> fail $ "readJSON: " <> err
        Right df -> pure df

readLines :: LBS.ByteString -> Either String D.DataFrame
readLines contents = do
    let records = zip [1 :: Int ..] (LBSC.lines contents)
    rows <- traverse parseLine (filter (not . LBSC.all isSpace . snd) records)
    if null rows
        then Left "No JSON objects found"
        else Right (fromObjects (V.fromList rows))
  where
    parseLine (n, line) =
        case eitherDecode line of
            Right (Object obj) -> Right obj
            Right _ -> Left (prefix <> "expected a JSON object")
            Left err -> Left (prefix <> err)
      where
        prefix = "line " <> show n <> ": "

toArrayOfObjects :: Value -> Either String (V.Vector Object)
toArrayOfObjects (Array xs)
    | V.null xs = Left "Top-level JSON array is empty"
    | otherwise = V.imapM asObject xs
toArrayOfObjects _ =
    Left "Top-level JSON value must be a JSON array of objects"

asObject :: Int -> Value -> Either String Object
asObject _ (Object o) = Right o
asObject i _ = Left ("Expected a JSON object at row " <> show (i + 1))

buildColumn :: V.Vector Object -> Text -> D.Column
buildColumn rows name =
    case V.find isJust values of
        Just (Just (String _)) -> convert (fromAny @Text)
        Just (Just (Number _)) -> convert exactNumber
        Just (Just (Bool _)) -> convert (fromAny @Bool)
        Just (Just (Array _)) -> convert (fromAny @Array)
        _ -> generic
  where
    values = V.map (M.lookup name >=> nonNull) rows
    nonNull Null = Nothing
    nonNull value = Just value
    generic = D.fromVector values
    convert extract = maybe generic D.fromVector (traverse (traverse extract) values)

-- Keep the original JSON values if converting an integer would round it.
exactNumber :: Value -> Maybe Double
exactNumber value = case fromAny @Integer value of
    Nothing -> fromAny value
    Just n
        | isInfinite d || truncate d /= n -> Nothing
        | otherwise -> Just d
      where
        d = fromInteger n
