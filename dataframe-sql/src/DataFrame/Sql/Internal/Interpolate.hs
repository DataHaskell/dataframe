-- | SQL-aware position-tracking splitter for @#{expr}@ interpolations.
module DataFrame.Sql.Internal.Interpolate (
    Pos (..),
    Segment (..),
    advancePos,
    advanceStr,
    fmtPos,
    takeSplice,
    splitInterpolations,
) where

import Data.Char (isAlphaNum, isAsciiLower, isAsciiUpper)
import qualified Data.List as L

data Pos = Pos
    { posLine :: !Int
    , posCol :: !Int
    }
    deriving (Eq, Show)

data Segment
    = LitSeg !Pos !String
    | SpliceSeg !Pos !String
    deriving (Eq, Show)

advancePos :: Pos -> Char -> Pos
advancePos (Pos l _) '\n' = Pos (l + 1) 1
advancePos (Pos l c) _ = Pos l (c + 1)

advanceStr :: Pos -> String -> Pos
advanceStr = L.foldl' advancePos

fmtPos :: Pos -> String
fmtPos (Pos l c) = "line " ++ show l ++ ", col " ++ show c

takeSplice :: Pos -> String -> Either String (String, Pos, String)
takeSplice start = takeBalanced start 0 Nothing start ""

-- | Split raw SQL quasiquote text into literal and @#{expr}@ segments.
splitInterpolations :: Pos -> String -> Either String [Segment]
splitInterpolations start = go Nothing start start ""
  where
    flush litPos acc = [LitSeg litPos (reverse acc) | not (null acc)]

    isSqlIdentChar :: Maybe Char -> Bool
    isSqlIdentChar (Just c) = isAlphaNum c || c == '_' || c == '$'
    isSqlIdentChar Nothing = False

    go _ litPos _ acc [] = Right (flush litPos acc)
    go _ litPos p acc ('\\' : '#' : '{' : rest) =
        let p' = advanceStr p "\\#{"
         in go (Just '{') litPos p' ('{' : '#' : acc) rest
    go _ litPos p acc ('-' : '-' : rest) =
        let (cmt, rest') = break (== '\n') rest
            chunk = "--" ++ cmt
            p' = advanceStr p chunk
         in go Nothing litPos p' (reverse chunk ++ acc) rest'
    go _ litPos p acc ('/' : '*' : rest) =
        let p0 = advanceStr p "/*"
            (cmt, p', rest') = takeSqlBlockComment (1 :: Int) p0 "/*" rest
         in go Nothing litPos p' (reverse cmt ++ acc) rest'
    go prev litPos p acc (e : '\'' : rest)
        | (e == 'E' || e == 'e') && not (isSqlIdentChar prev) =
            let (lit, p', rest') =
                    takeSqlEscapedQuoted (advanceStr p [e, '\'']) ['\'', e] rest
             in go (Just '\'') litPos p' (reverse lit ++ acc) rest'
    go _ litPos p acc ('\'' : rest) =
        let (lit, p', rest') = takeSqlQuoted '\'' (advancePos p '\'') "'" rest
         in go (Just '\'') litPos p' (reverse lit ++ acc) rest'
    go _ litPos p acc ('"' : rest) =
        let (lit, p', rest') = takeSqlQuoted '"' (advancePos p '"') "\"" rest
         in go (Just '"') litPos p' (reverse lit ++ acc) rest'
    go _ litPos p acc ('`' : rest) =
        let (lit, p', rest') = takeSqlQuoted '`' (advancePos p '`') "`" rest
         in go (Just '`') litPos p' (reverse lit ++ acc) rest'
    go prev litPos p acc ('$' : rest)
        | not (isSqlIdentChar prev)
        , Just (delim, afterOpen) <- matchDollarTag rest =
            let p0 = advanceStr p delim
                (lit, p', rest') = takeDollarQuoted delim p0 (reverse delim) afterOpen
             in go (Just '$') litPos p' (reverse lit ++ acc) rest'
    go _ litPos p acc ('#' : '{' : rest) =
        case takeBalanced p 0 Nothing (advanceStr p "#{") "" rest of
            Left err -> Left err
            Right (expr, pAfter, rest') ->
                let segs = flush litPos acc ++ [SpliceSeg p expr]
                 in (segs ++) <$> go Nothing pAfter pAfter "" rest'
    go _ litPos p acc (c : rest) =
        go (Just c) litPos (advancePos p c) (c : acc) rest

takeSqlEscapedQuoted :: Pos -> String -> String -> (String, Pos, String)
takeSqlEscapedQuoted p acc [] = (reverse acc, p, [])
takeSqlEscapedQuoted p acc ('\\' : c : rest) =
    takeSqlEscapedQuoted (advanceStr p ['\\', c]) (c : '\\' : acc) rest
takeSqlEscapedQuoted p acc ('\'' : '\'' : rest) =
    takeSqlEscapedQuoted (advanceStr p "''") ('\'' : '\'' : acc) rest
takeSqlEscapedQuoted p acc ('\'' : rest) =
    (reverse ('\'' : acc), advancePos p '\'', rest)
takeSqlEscapedQuoted p acc (c : rest) =
    takeSqlEscapedQuoted (advancePos p c) (c : acc) rest

takeSqlQuoted :: Char -> Pos -> String -> String -> (String, Pos, String)
takeSqlQuoted _ p acc [] = (reverse acc, p, [])
takeSqlQuoted q p acc (c1 : c2 : rest)
    | c1 == q && c2 == q =
        takeSqlQuoted q (advanceStr p [c1, c2]) (c2 : c1 : acc) rest
takeSqlQuoted q p acc (c : rest)
    | c == q = (reverse (c : acc), advancePos p c, rest)
    | otherwise = takeSqlQuoted q (advancePos p c) (c : acc) rest

matchDollarTag :: String -> Maybe (String, String)
matchDollarTag ('$' : rest) = Just ("$$", rest)
matchDollarTag (c : rest)
    | isDollarTagStart c =
        let (tagRest, afterTag) = span isDollarTagChar rest
         in case afterTag of
                ('$' : afterClose) -> Just ('$' : c : tagRest ++ "$", afterClose)
                _ -> Nothing
  where
    isDollarTagStart ch = isAsciiLower ch || isAsciiUpper ch || ch == '_'
    isDollarTagChar ch = isAlphaNum ch || ch == '_'
matchDollarTag _ = Nothing

takeDollarQuoted :: String -> Pos -> String -> String -> (String, Pos, String)
takeDollarQuoted _ p acc [] = (reverse acc, p, [])
takeDollarQuoted delim p acc s
    | delim `L.isPrefixOf` s =
        let rest' = drop (length delim) s
         in (reverse (reverse delim ++ acc), advanceStr p delim, rest')
takeDollarQuoted delim p acc (c : rest) =
    takeDollarQuoted delim (advancePos p c) (c : acc) rest

takeSqlBlockComment :: Int -> Pos -> String -> String -> (String, Pos, String)
takeSqlBlockComment 0 p acc rest = (reverse acc, p, rest)
takeSqlBlockComment _ p acc [] = (reverse acc, p, [])
takeSqlBlockComment d p acc ('/' : '*' : rest) =
    takeSqlBlockComment (d + 1) (advanceStr p "/*") ('*' : '/' : acc) rest
takeSqlBlockComment d p acc ('*' : '/' : rest) =
    takeSqlBlockComment (d - 1) (advanceStr p "*/") ('/' : '*' : acc) rest
takeSqlBlockComment d p acc (c : rest) =
    takeSqlBlockComment d (advancePos p c) (c : acc) rest

isIdentTrail :: Maybe Char -> Bool
isIdentTrail (Just c) =
    isAlphaNum c || c == '_' || c == '\'' || c == ')' || c == ']'
isIdentTrail Nothing = False

takeBalanced ::
    Pos ->
    Int ->
    Maybe Char ->
    Pos ->
    String ->
    String ->
    Either String (String, Pos, String)
takeBalanced openPos _ _ _ _ [] =
    Left ("unclosed #{...} interpolation starting at " ++ fmtPos openPos)
takeBalanced _ 0 _ p acc ('}' : rest) =
    Right (reverse acc, advancePos p '}', rest)
takeBalanced openPos d _ p acc ('{' : rest) =
    takeBalanced openPos (d + 1) (Just '{') (advancePos p '{') ('{' : acc) rest
takeBalanced openPos d _ p acc ('}' : rest) =
    takeBalanced openPos (d - 1) (Just '}') (advancePos p '}') ('}' : acc) rest
takeBalanced openPos d _ p acc ('"' : rest) =
    case takeStrLit p (advancePos p '"') "\"" rest of
        Left err -> Left err
        Right (lit, p', rest') ->
            takeBalanced openPos d (Just '"') p' (reverse lit ++ acc) rest'
takeBalanced openPos d prev p acc ('\'' : '\\' : c : '\'' : rest)
    | not (isIdentTrail prev) =
        let chunk = ['\'', '\\', c, '\'']
            p' = advanceStr p chunk
         in takeBalanced openPos d (Just '\'') p' (reverse chunk ++ acc) rest
takeBalanced openPos d prev p acc ('\'' : c : '\'' : rest)
    | not (isIdentTrail prev) && c /= '\'' =
        let chunk = ['\'', c, '\'']
            p' = advanceStr p chunk
         in takeBalanced openPos d (Just '\'') p' (reverse chunk ++ acc) rest
takeBalanced openPos d _ p acc (c : rest) =
    takeBalanced openPos d (Just c) (advancePos p c) (c : acc) rest

takeStrLit ::
    Pos -> Pos -> String -> String -> Either String (String, Pos, String)
takeStrLit openPos _ _ [] =
    Left ("unclosed string literal inside #{...} at " ++ fmtPos openPos)
takeStrLit openPos p acc ('\\' : c : rest) =
    takeStrLit openPos (advanceStr p ['\\', c]) (c : '\\' : acc) rest
takeStrLit _ p acc ('"' : rest) =
    Right (reverse ('"' : acc), advancePos p '"', rest)
takeStrLit openPos p acc (c : rest) =
    takeStrLit openPos (advancePos p c) (c : acc) rest
