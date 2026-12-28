{-# LANGUAGE OverloadedStrings #-}

-- | Regex and SQL @LIKE@ compiler targeting SMT-LIB2 @RegLan@.
module DataFrame.Verify.Regex (
    regexToSmtRe,
    likeToRegex,
    likeToSmtRe,
    escapeRegexLit,
    smtEscapeChar,
    smtEscapeStr,
) where

import Data.Char (isDigit, ord)
import qualified Data.Text as T
import Numeric (showHex)

-- * Regex AST (mirrors DataFrame.Internal.Data.PackedText.Regex)

data CharClassItem
    = CCChar !Char
    | CCRange !Char !Char
    | CCDigit
    | CCNotDigit
    | CCWord
    | CCNotWord
    | CCSpace
    | CCNotSpace
    | CCAlpha
    | CCAlnum
    | CCUpper
    | CCLower
    | CCXDigit
    | CCBlank
    deriving (Eq, Show)

data RegAst
    = REmpty
    | RChar !Char
    | RAny
    | RClass !Bool [CharClassItem]
    | RStart
    | REnd
    | RSeq [RegAst]
    | RAlt RegAst RegAst
    | RStar RegAst
    | RPlus RegAst
    | ROpt RegAst
    | RLoop !Int !(Maybe Int) RegAst
    deriving (Eq, Show)

-- * Public compilers

-- | Translate a PikeVM regex string into an SMT-LIB2 @RegLan@ term.
regexToSmtRe :: String -> Maybe String
regexToSmtRe pat = do
    ast <- parseRegex pat
    compileTop ast

-- | Compile a SQL @LIKE@ pattern into an anchored PikeVM regex string.
likeToRegex :: T.Text -> T.Text
likeToRegex pat = "^" <> T.pack (go (T.unpack pat)) <> "$"
  where
    go [] = []
    go ('\\' : c : rest) = escMeta c ++ go rest
    go ('%' : rest) = "[\\s\\S]*" ++ go rest
    go ('_' : rest) = "[\\s\\S]" ++ go rest
    go (c : rest) = escMeta c ++ go rest

    escMeta c
        | c `elem` ("\\.^$*+?()[]{}|" :: String) = ['\\', c]
        | otherwise = [c]

-- | Compile a SQL @LIKE@ pattern directly into an SMT-LIB2 @RegLan@ term.
likeToSmtRe :: String -> String
likeToSmtRe pat =
    let parts = go pat
     in case parts of
            [] -> "(str.to_re \"\")"
            [p] -> p
            ps -> "(re.++ " ++ unwords ps ++ ")"
  where
    go [] = []
    go ('\\' : c : rest) = charToRe c : go rest
    go ('%' : rest) = "re.all" : go rest
    go ('_' : rest) = "re.allchar" : go rest
    go (c : rest) = charToRe c : go rest

-- | Escape a literal 'T.Text' so it matches only itself as a PikeVM regex.
escapeRegexLit :: T.Text -> T.Text
escapeRegexLit = T.concatMap esc
  where
    esc c
        | c `elem` ("\\.^$*+?()[]{}|" :: String) = T.pack ['\\', c]
        | otherwise = T.singleton c

-- * Regex parser

parseRegex :: String -> Maybe RegAst
parseRegex s = do
    (r, rest) <- parseAlt s
    case rest of
        [] -> Just r
        _ -> Nothing

parseAlt :: String -> Maybe (RegAst, String)
parseAlt s = do
    (r1, rest) <- parseSeq s
    case rest of
        '|' : rest' -> do
            (r2, rest'') <- parseAlt rest'
            Just (RAlt r1 r2, rest'')
        _ -> Just (r1, rest)

parseSeq :: String -> Maybe (RegAst, String)
parseSeq = go []
  where
    go acc rest = case rest of
        [] -> Just (mkSeq (reverse acc), [])
        (')' : _) -> Just (mkSeq (reverse acc), rest)
        ('|' : _) -> Just (mkSeq (reverse acc), rest)
        _ -> do
            (item, rest') <- parseQuant rest
            go (item : acc) rest'

    mkSeq [] = REmpty
    mkSeq [x] = x
    mkSeq xs = RSeq xs

parseQuant :: String -> Maybe (RegAst, String)
parseQuant s = do
    (atom, rest) <- parseAtom s
    parseSuffix atom rest
  where
    parseSuffix r ('*' : '?' : cs) = parseSuffix (RStar r) cs
    parseSuffix r ('*' : cs) = parseSuffix (RStar r) cs
    parseSuffix r ('+' : '?' : cs) = parseSuffix (RPlus r) cs
    parseSuffix r ('+' : cs) = parseSuffix (RPlus r) cs
    parseSuffix r ('?' : '?' : cs) = parseSuffix (ROpt r) cs
    parseSuffix r ('?' : cs) = parseSuffix (ROpt r) cs
    parseSuffix r ('{' : cs) = case parseBrace cs of
        Just (lo, mHi, rest') ->
            let rest'' = case rest' of
                    ('?' : rs) -> rs
                    rs -> rs
             in parseSuffix (RLoop lo mHi r) rest''
        Nothing -> Just (r, '{' : cs)
    parseSuffix r cs = Just (r, cs)

parseBrace :: String -> Maybe (Int, Maybe Int, String)
parseBrace cs =
    let (d1, r1) = span isDigit cs
     in if null d1
            then Nothing
            else
                let lo = read d1 :: Int
                 in if lo > 1000
                        then Nothing
                        else case r1 of
                            ('}' : rest) -> Just (lo, Just lo, rest)
                            (',' : '}' : rest) -> Just (lo, Nothing, rest)
                            (',' : r2) ->
                                let (d2, r3) = span isDigit r2
                                 in case r3 of
                                        ('}' : rest)
                                            | not (null d2) ->
                                                let hi = read d2 :: Int
                                                 in if hi >= lo && hi <= 1000
                                                        then Just (lo, Just hi, rest)
                                                        else Nothing
                                        _ -> Nothing
                            _ -> Nothing

parseAtom :: String -> Maybe (RegAst, String)
parseAtom [] = Nothing
parseAtom ('(' : '?' : ':' : rest) = do
    (inner, rest') <- parseAlt rest
    case rest' of
        ')' : rest'' -> Just (inner, rest'')
        _ -> Nothing
parseAtom ('(' : '?' : _) = Nothing -- Fail closed on lookaround / flags.
parseAtom ('(' : rest) = do
    (inner, rest') <- parseAlt rest
    case rest' of
        ')' : rest'' -> Just (inner, rest'')
        _ -> Nothing
parseAtom ('[' : rest) = parseClass rest
parseAtom ('^' : rest) = Just (RStart, rest)
parseAtom ('$' : rest) = Just (REnd, rest)
parseAtom ('.' : rest) = Just (RAny, rest)
parseAtom ('\\' : rest) = parseEscape rest
parseAtom (c : rest) = Just (RChar c, rest)

parseEscape :: String -> Maybe (RegAst, String)
parseEscape [] = Nothing
parseEscape ('d' : cs) = Just (RClass False [CCDigit], cs)
parseEscape ('D' : cs) = Just (RClass False [CCNotDigit], cs)
parseEscape ('w' : cs) = Just (RClass False [CCWord], cs)
parseEscape ('W' : cs) = Just (RClass False [CCNotWord], cs)
parseEscape ('s' : cs) = Just (RClass False [CCSpace], cs)
parseEscape ('S' : cs) = Just (RClass False [CCNotSpace], cs)
parseEscape ('n' : cs) = Just (RChar '\n', cs)
parseEscape ('r' : cs) = Just (RChar '\r', cs)
parseEscape ('t' : cs) = Just (RChar '\t', cs)
parseEscape ('f' : cs) = Just (RChar '\f', cs)
parseEscape ('v' : cs) = Just (RChar '\v', cs)
parseEscape (c : cs)
    | isDigit c = Nothing -- Fail closed on backreferences (\1 .. \9).
    | otherwise = Just (RChar c, cs)

parseClass :: String -> Maybe (RegAst, String)
parseClass s =
    let (neg, s1) = case s of
            ('^' : rest) -> (True, rest)
            _ -> (False, s)
        (firstItems, s2) = case s1 of
            (']' : rest) -> ([CCChar ']'], rest)
            ('-' : rest) -> ([CCChar '-'], rest)
            _ -> ([], s1)
     in go neg firstItems s2
  where
    go _ _ [] = Nothing
    go neg acc (']' : rest) = Just (RClass neg (reverse acc), rest)
    go neg acc ('[' : ':' : rest) = case parsePosix rest of
        Just (item, rest') -> go neg (item : acc) rest'
        Nothing -> go neg (CCChar '[' : acc) (':' : rest)
    go neg acc ('\\' : c : rest) =
        let item = case c of
                'd' -> CCDigit
                'D' -> CCNotDigit
                'w' -> CCWord
                'W' -> CCNotWord
                's' -> CCSpace
                'S' -> CCNotSpace
                'n' -> CCChar '\n'
                'r' -> CCChar '\r'
                't' -> CCChar '\t'
                'f' -> CCChar '\f'
                'v' -> CCChar '\v'
                _ -> CCChar c
         in go neg (item : acc) rest
    go neg acc (c1 : '-' : c2 : rest)
        | c2 /= ']' && c1 <= c2 = go neg (CCRange c1 c2 : acc) rest
    go neg acc (c : rest) = go neg (CCChar c : acc) rest

    parsePosix cs = case break (== ':') cs of
        (name, ':' : ']' : rest) -> do
            it <- case name of
                "digit" -> Just CCDigit
                "alpha" -> Just CCAlpha
                "alnum" -> Just CCAlnum
                "upper" -> Just CCUpper
                "lower" -> Just CCLower
                "space" -> Just CCSpace
                "xdigit" -> Just CCXDigit
                "blank" -> Just CCBlank
                _ -> Nothing
            Just (it, rest)
        _ -> Nothing

-- * SMT-LIB2 RegLan compilation

compileTop :: RegAst -> Maybe String
compileTop (RAlt a b) = do
    sa <- compileTop a
    sb <- compileTop b
    Just ("(re.union " ++ sa ++ " " ++ sb ++ ")")
compileTop ast = do
    let flat = flattenSeq ast
        (hasStart, flat1) = case flat of
            (RStart : xs) -> (True, xs)
            xs -> (False, xs)
        (hasEnd, core) = case reverse flat1 of
            (REnd : rxs) -> (True, reverse rxs)
            _ -> (False, flat1)
    coreTerms <- mapM compileBody core
    let inner = case coreTerms of
            [] -> "(str.to_re \"\")"
            [t] -> t
            ts -> "(re.++ " ++ unwords ts ++ ")"
        parts =
            ["re.all" | not hasStart]
                ++ [inner]
                ++ ["re.all" | not hasEnd]
    Just $ case parts of
        [p] -> p
        ps -> "(re.++ " ++ unwords ps ++ ")"

flattenSeq :: RegAst -> [RegAst]
flattenSeq (RSeq xs) = concatMap flattenSeq xs
flattenSeq REmpty = []
flattenSeq x = [x]

compileBody :: RegAst -> Maybe String
compileBody REmpty = Just "(str.to_re \"\")"
compileBody (RChar c) = Just (charToRe c)
-- Matches PackedText.Regex IAny: any char except newline.
compileBody RAny = Just "(re.diff re.allchar (str.to_re \"\\u{0a}\"))"
compileBody (RClass neg items) = Just (compileClass neg items)
compileBody RStart = Nothing -- Interior anchor not supported (fail-closed).
compileBody REnd = Nothing
compileBody (RSeq xs) = do
    ts <- mapM compileBody xs
    Just $ case ts of
        [] -> "(str.to_re \"\")"
        [t] -> t
        _ -> "(re.++ " ++ unwords ts ++ ")"
compileBody (RAlt a b) = do
    sa <- compileBody a
    sb <- compileBody b
    Just ("(re.union " ++ sa ++ " " ++ sb ++ ")")
compileBody (RStar r) = do
    sr <- compileBody r
    Just ("(re.* " ++ sr ++ ")")
compileBody (RPlus r) = do
    sr <- compileBody r
    Just ("(re.+ " ++ sr ++ ")")
compileBody (ROpt r) = do
    sr <- compileBody r
    Just ("(re.opt " ++ sr ++ ")")
compileBody (RLoop lo mHi r) = do
    sr <- compileBody r
    Just $ case mHi of
        Just hi -> "((_ re.loop " ++ show lo ++ " " ++ show hi ++ ") " ++ sr ++ ")"
        Nothing
            | lo == 0 -> "(re.* " ++ sr ++ ")"
            | lo == 1 -> "(re.+ " ++ sr ++ ")"
            | otherwise ->
                "(re.++ ((_ re.loop "
                    ++ show lo
                    ++ " "
                    ++ show lo
                    ++ ") "
                    ++ sr
                    ++ ") (re.* "
                    ++ sr
                    ++ "))"

compileClass :: Bool -> [CharClassItem] -> String
compileClass False [CCSpace, CCNotSpace] = "re.allchar"
compileClass False [CCNotSpace, CCSpace] = "re.allchar"
compileClass neg items =
    let pos = case map compileCCItem items of
            [] -> "re.none"
            [x] -> x
            xs -> "(re.union " ++ unwords xs ++ ")"
     in if neg
            then "(re.diff re.allchar " ++ pos ++ ")"
            else pos

compileCCItem :: CharClassItem -> String
compileCCItem (CCChar c) = charToRe c
compileCCItem (CCRange a b) =
    "(re.range \"" ++ smtEscapeChar a ++ "\" \"" ++ smtEscapeChar b ++ "\")"
compileCCItem CCDigit = "(re.range \"0\" \"9\")"
compileCCItem CCNotDigit = "(re.diff re.allchar (re.range \"0\" \"9\"))"
compileCCItem CCUpper = "(re.range \"A\" \"Z\")"
compileCCItem CCLower = "(re.range \"a\" \"z\")"
compileCCItem CCAlpha = "(re.union (re.range \"A\" \"Z\") (re.range \"a\" \"z\"))"
compileCCItem CCAlnum =
    "(re.union (re.range \"A\" \"Z\") (re.range \"a\" \"z\") (re.range \"0\" \"9\"))"
compileCCItem CCWord =
    "(re.union (re.range \"A\" \"Z\") (re.range \"a\" \"z\") (re.range \"0\" \"9\") (str.to_re \"_\"))"
compileCCItem CCNotWord =
    "(re.diff re.allchar " ++ compileCCItem CCWord ++ ")"
compileCCItem CCSpace =
    "(re.union (str.to_re \" \") (str.to_re \"\\u{09}\") (str.to_re \"\\u{0a}\") (str.to_re \"\\u{0b}\") (str.to_re \"\\u{0c}\") (str.to_re \"\\u{0d}\"))"
compileCCItem CCNotSpace =
    "(re.diff re.allchar " ++ compileCCItem CCSpace ++ ")"
compileCCItem CCBlank = "(re.union (str.to_re \" \") (str.to_re \"\\u{09}\"))"
compileCCItem CCXDigit =
    "(re.union (re.range \"0\" \"9\") (re.range \"A\" \"F\") (re.range \"a\" \"f\"))"

charToRe :: Char -> String
charToRe c = "(str.to_re \"" ++ smtEscapeChar c ++ "\")"

-- | Escape a single character for SMT-LIB 2.6 string literals (Z3 4.8+).
smtEscapeChar :: Char -> String
smtEscapeChar '"' = "\"\""
smtEscapeChar '\\' = "\\u{5c}"
smtEscapeChar c
    | ord c >= 32 && ord c <= 126 = [c]
    | otherwise = "\\u{" ++ showHex (ord c) "}"

-- | Escape a full string for Z3 SMT-LIB2 string literals.
smtEscapeStr :: String -> String
smtEscapeStr = concatMap smtEscapeChar
