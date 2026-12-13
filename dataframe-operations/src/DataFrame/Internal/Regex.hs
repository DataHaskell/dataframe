{-# LANGUAGE BangPatterns #-}

-- | Minimal, linear-time pure-Haskell PikeVM regular expression engine.
module DataFrame.Internal.Regex (
    regexValid,
    regexMatch,
    regexMatchAll,
    regexMatchSpans,
) where

import Data.Bits (bit, setBit, testBit, (.&.))
import Data.Char (
    chr,
    isAlpha,
    isAlphaNum,
    isDigit,
    isHexDigit,
    isLower,
    isPrint,
    isPunctuation,
    isSpace,
    isUpper,
    ord,
 )
import qualified Data.IntSet as IS
import Data.List (stripPrefix)
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word64)

-- * AST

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
    | CCPunct
    | CCBlank
    | CCPrint

data Regex
    = REmpty
    | RChar !Char
    | RAny
    | RClass !Bool [CharClassItem]
    | RStart
    | REnd
    | RSeq [Regex]
    | RAlt Regex Regex
    | RStar !Bool Regex
    | RPlus !Bool Regex
    | ROpt !Bool Regex

-- * Parser

maxRepeatCount :: Int
maxRepeatCount = 1000

parseRegex :: String -> Either String Regex
parseRegex s = do
    (r, rest) <- parseAlt s
    case rest of
        [] -> Right r
        (')' : _) -> Left ("Invalid regex: unmatched ')' in " <> show s)
        _ -> Left ("Invalid regex: unexpected trailing input " <> show rest)

parseAlt :: String -> Either String (Regex, String)
parseAlt s = do
    (r1, rest) <- parseSeq s
    case rest of
        '|' : rest' -> do
            (r2, rest'') <- parseAlt rest'
            Right (RAlt r1 r2, rest'')
        _ -> Right (r1, rest)

parseSeq :: String -> Either String (Regex, String)
parseSeq = go []
  where
    go acc [] = Right (mkSeq (reverse acc), [])
    go acc rest@(c : _)
        | c == '|' || c == ')' = Right (mkSeq (reverse acc), rest)
        | c == '*' || c == '+' || c == '?' =
            Left ("Invalid regex: unexpected quantifier '" <> [c] <> "'")
        | otherwise = do
            (atom, rest1) <- parseAtom rest
            let (quant, rest2) = parseQuant atom rest1
            go (quant : acc) rest2

    mkSeq [] = REmpty
    mkSeq [x] = x
    mkSeq xs = RSeq xs

parseAtom :: String -> Either String (Regex, String)
parseAtom [] = Right (REmpty, [])
parseAtom ('(' : '?' : ':' : rest) = parseGroup rest
parseAtom ('(' : rest) = parseGroup rest
parseAtom ('[' : rest) = parseClass rest
parseAtom ('^' : rest) = Right (RStart, rest)
parseAtom ('$' : rest) = Right (REnd, rest)
parseAtom ('.' : rest) = Right (RAny, rest)
parseAtom ('\\' : rest) = Right (parseEscape rest)
parseAtom (c : rest) = Right (RChar c, rest)

parseGroup :: String -> Either String (Regex, String)
parseGroup s = do
    (r, rest) <- parseAlt s
    case rest of
        ')' : rest' -> Right (r, rest')
        _ -> Left "Invalid regex: unmatched '('"

parseEscape :: String -> (Regex, String)
parseEscape [] = (RChar '\\', [])
parseEscape (c : rest) = case c of
    'd' -> (RClass False [CCDigit], rest)
    'D' -> (RClass False [CCNotDigit], rest)
    'w' -> (RClass False [CCWord], rest)
    'W' -> (RClass False [CCNotWord], rest)
    's' -> (RClass False [CCSpace], rest)
    'S' -> (RClass False [CCNotSpace], rest)
    'n' -> (RChar '\n', rest)
    't' -> (RChar '\t', rest)
    'r' -> (RChar '\r', rest)
    _ -> (RChar c, rest)

posixClasses :: [(String, CharClassItem)]
posixClasses =
    [ ("[:digit:]", CCDigit)
    , ("[:alpha:]", CCAlpha)
    , ("[:alnum:]", CCAlnum)
    , ("[:space:]", CCSpace)
    , ("[:upper:]", CCUpper)
    , ("[:lower:]", CCLower)
    , ("[:xdigit:]", CCXDigit)
    , ("[:punct:]", CCPunct)
    , ("[:blank:]", CCBlank)
    , ("[:print:]", CCPrint)
    , ("[:word:]", CCWord)
    ]

matchPosixClass :: String -> Maybe (CharClassItem, String)
matchPosixClass s = go posixClasses
  where
    go [] = Nothing
    go ((prefix, item) : ps) =
        case stripPrefix prefix s of
            Just rest -> Just (item, rest)
            Nothing -> go ps

parseClass :: String -> Either String (Regex, String)
parseClass s =
    let (neg, s1) = case s of
            '^' : rest -> (True, rest)
            _ -> (False, s)
     in do
            (items, rest) <- go [] True s1
            Right (RClass neg (reverse items), rest)
  where
    go _ _ [] = Left "Invalid regex: unterminated '['"
    go acc False (']' : rest) = Right (acc, rest)
    go acc _ rest@('[' : ':' : _)
        | Just (item, rest') <- matchPosixClass rest =
            go (item : acc) False rest'
    go acc _ ('\\' : c : rest) =
        let item = case c of
                'd' -> CCDigit
                'D' -> CCNotDigit
                'w' -> CCWord
                'W' -> CCNotWord
                's' -> CCSpace
                'S' -> CCNotSpace
                'n' -> CCChar '\n'
                't' -> CCChar '\t'
                'r' -> CCChar '\r'
                _ -> CCChar c
         in go (item : acc) False rest
    go acc _ (c1 : '-' : c2 : rest)
        | c2 /= ']' = go (CCRange c1 c2 : acc) False rest
    go acc _ (c : rest) = go (CCChar c : acc) False rest

parseQuant :: Regex -> String -> (Regex, String)
parseQuant r ('*' : '?' : rest) = (RStar False r, rest)
parseQuant r ('*' : rest) = (RStar True r, rest)
parseQuant r ('+' : '?' : rest) = (RPlus False r, rest)
parseQuant r ('+' : rest) = (RPlus True r, rest)
parseQuant r ('?' : '?' : rest) = (ROpt False r, rest)
parseQuant r ('?' : rest) = (ROpt True r, rest)
parseQuant r rest@('{' : s) =
    case parseBrace s of
        Just (lo, mHi, rest') ->
            let (greedy, rest'') = case rest' of
                    '?' : r2 -> (False, r2)
                    _ -> (True, rest')
             in (expandRepeat greedy lo mHi r, rest'')
        Nothing -> (r, rest)
parseQuant r rest = (r, rest)

parseBrace :: String -> Maybe (Int, Maybe Int, String)
parseBrace s =
    let (d1, r1) = span isDigit s
     in if null d1 || length d1 > 4
            then Nothing
            else
                let lo = min maxRepeatCount (read d1)
                 in case r1 of
                        '}' : r2 -> Just (lo, Just lo, r2)
                        ',' : '}' : r2 -> Just (lo, Nothing, r2)
                        ',' : r2 ->
                            let (d2, r3) = span isDigit r2
                             in case r3 of
                                    '}' : r4
                                        | not (null d2) && length d2 <= 4 ->
                                            Just (lo, Just (min maxRepeatCount (read d2)), r4)
                                    _ -> Nothing
                        _ -> Nothing

expandRepeat :: Bool -> Int -> Maybe Int -> Regex -> Regex
expandRepeat greedy lo mHi r =
    let req = replicate lo r
        optPart = case mHi of
            Nothing -> [RStar greedy r]
            Just hi -> replicate (max 0 (hi - lo)) (ROpt greedy r)
     in case req ++ optPart of
            [] -> REmpty
            [x] -> x
            xs -> RSeq xs

-- * NFA Bytecode Compiler

data Inst
    = IChar !Char
    | IAny
    | -- | Precompiled 128-bit ASCII mask plus fallback for non-ASCII chars.
      IClass !Word64 !Word64 !Bool [CharClassItem]
    | IStart
    | IEnd
    | IJmp !Int
    | ISplit !Int !Int
    | IMatch

compileClass :: Bool -> [CharClassItem] -> Inst
compileClass neg items = IClass lo hi neg items
  where
    !lo =
        foldr
            (\i acc -> if matchClass neg items (chr i) then setBit acc i else acc)
            0
            [0 .. 63]
    !hi =
        foldr
            (\i acc -> if matchClass neg items (chr (i + 64)) then setBit acc i else acc)
            0
            [0 .. 63]

compile :: Regex -> V.Vector Inst
compile re = V.fromList (go 0 re ++ [IMatch])
  where
    go :: Int -> Regex -> [Inst]
    go _ REmpty = []
    go _ (RChar c) = [IChar c]
    go _ RAny = [IAny]
    go _ (RClass neg items) = [compileClass neg items]
    go _ RStart = [IStart]
    go _ REnd = [IEnd]
    go pc (RSeq rs) = goSeq pc rs
    go pc (RAlt r1 r2) =
        let c1 = go (pc + 1) r1
            l2 = pc + 1 + length c1 + 1
            c2 = go l2 r2
            l3 = l2 + length c2
         in [ISplit (pc + 1) l2] ++ c1 ++ [IJmp l3] ++ c2
    go pc (RStar greedy r) =
        let c1 = go (pc + 1) r
            lOut = pc + 1 + length c1 + 1
            split = if greedy then ISplit (pc + 1) lOut else ISplit lOut (pc + 1)
         in split : c1 ++ [IJmp pc]
    go pc (RPlus greedy r) =
        let c1 = go pc r
            lSplit = pc + length c1
            lOut = lSplit + 1
            split = if greedy then ISplit pc lOut else ISplit lOut pc
         in c1 ++ [split]
    go pc (ROpt greedy r) =
        let c1 = go (pc + 1) r
            lOut = pc + 1 + length c1
            split = if greedy then ISplit (pc + 1) lOut else ISplit lOut (pc + 1)
         in split : c1

    goSeq _ [] = []
    goSeq pc (r : rs) =
        let c = go pc r
         in c ++ goSeq (pc + length c) rs

matchClassItem :: Char -> CharClassItem -> Bool
matchClassItem c (CCChar x) = c == x
matchClassItem c (CCRange lo hi) = c >= lo && c <= hi
matchClassItem c CCDigit = isDigit c
matchClassItem c CCNotDigit = not (isDigit c)
matchClassItem c CCWord = isAlphaNum c || c == '_'
matchClassItem c CCNotWord = not (isAlphaNum c || c == '_')
matchClassItem c CCSpace = isSpace c
matchClassItem c CCNotSpace = not (isSpace c)
matchClassItem c CCAlpha = isAlpha c
matchClassItem c CCAlnum = isAlphaNum c
matchClassItem c CCUpper = isUpper c
matchClassItem c CCLower = isLower c
matchClassItem c CCXDigit = isHexDigit c
matchClassItem c CCPunct = isPunctuation c
matchClassItem c CCBlank = c == ' ' || c == '\t'
matchClassItem c CCPrint = isPrint c

matchClass :: Bool -> [CharClassItem] -> Char -> Bool
matchClass neg items c =
    let hit = any (matchClassItem c) items
     in if neg then not hit else hit

-- * Single-Pass Unanchored PikeVM Execution

data Thread = Thread !Int !Int

matchCompiledClass ::
    Word64 -> Word64 -> Bool -> [CharClassItem] -> Char -> Bool
matchCompiledClass !lo !hi !neg items !ch =
    let !code = ord ch
     in if code < 64
            then testBit lo code
            else
                if code < 128
                    then testBit hi (code - 64)
                    else matchClass neg items ch
{-# INLINE matchCompiledClass #-}

-- | Find first match at or after @startIdx@ in a single O(n * m) pass.
findFirstFrom :: V.Vector Inst -> VU.Vector Char -> Int -> Maybe (Int, Int)
findFirstFrom prog chars startIdx
    | V.length prog <= 64 = findFirstFast prog chars startIdx
    | otherwise = findFirstGeneral prog chars startIdx

-- | Fast path for NFAs with <= 64 instructions using a Word64 bitmask.
findFirstFast :: V.Vector Inst -> VU.Vector Char -> Int -> Maybe (Int, Int)
findFirstFast prog chars startIdx = step startIdx initThreads Nothing
  where
    !n = VU.length chars

    initThreads = addThread startIdx startIdx 0 0 []

    addThread :: Int -> Int -> Int -> Word64 -> [Thread] -> ([Thread], Word64)
    addThread !pos !startPos !pc !seen !acc
        | (seen .&. bit pc) /= 0 = (acc, seen)
        | otherwise =
            let !seen' = setBit seen pc
             in case V.unsafeIndex prog pc of
                    IJmp target -> addThread pos startPos target seen' acc
                    ISplit a b ->
                        let (!acc1, !seen1) = addThread pos startPos a seen' acc
                         in addThread pos startPos b seen1 acc1
                    IStart ->
                        if pos == 0
                            then addThread pos startPos (pc + 1) seen' acc
                            else (acc, seen')
                    IEnd ->
                        if pos == n
                            then addThread pos startPos (pc + 1) seen' acc
                            else (acc, seen')
                    _ -> (Thread pc startPos : acc, seen')

    step :: Int -> ([Thread], Word64) -> Maybe (Int, Int) -> Maybe (Int, Int)
    step !pos (threadsRev, _) !best =
        let threads = reverse threadsRev
            (!best', active) = checkMatch pos threads best
         in if pos >= n
                then best'
                else case best' of
                    Just _ | null active -> best'
                    _ ->
                        let !ch = VU.unsafeIndex chars pos
                            !nextPos = pos + 1
                            (!acc1, !seen1) = advance nextPos ch active 0 []
                            nextRes = case best' of
                                Nothing -> addThread nextPos nextPos 0 seen1 acc1
                                Just _ -> (acc1, seen1)
                         in step nextPos nextRes best'

    checkMatch ::
        Int -> [Thread] -> Maybe (Int, Int) -> (Maybe (Int, Int), [Thread])
    checkMatch !_ [] best = (best, [])
    checkMatch !pos (t@(Thread pc s) : ts) best =
        case V.unsafeIndex prog pc of
            IMatch -> (Just (s, pos), [])
            _ ->
                let (!b, rest) = checkMatch pos ts best
                 in (b, t : rest)

    advance :: Int -> Char -> [Thread] -> Word64 -> [Thread] -> ([Thread], Word64)
    advance _ _ [] seen acc = (acc, seen)
    advance !nextPos !ch (Thread pc s : ts) !seen acc =
        let !matched = case V.unsafeIndex prog pc of
                IChar c -> ch == c
                IAny -> ch /= '\n'
                IClass lo hi neg items -> matchCompiledClass lo hi neg items ch
                _ -> False
         in if matched
                then
                    let (!acc', !seen') = addThread nextPos s (pc + 1) seen acc
                     in advance nextPos ch ts seen' acc'
                else advance nextPos ch ts seen acc

-- | General fallback for NFAs with > 64 instructions.
findFirstGeneral :: V.Vector Inst -> VU.Vector Char -> Int -> Maybe (Int, Int)
findFirstGeneral prog chars startIdx = step startIdx initThreads Nothing
  where
    !n = VU.length chars

    initThreads = addThread startIdx startIdx 0 IS.empty []

    addThread :: Int -> Int -> Int -> IS.IntSet -> [Thread] -> ([Thread], IS.IntSet)
    addThread !pos !startPos !pc !seen !acc
        | IS.member pc seen = (acc, seen)
        | otherwise =
            let seen' = IS.insert pc seen
             in case V.unsafeIndex prog pc of
                    IJmp target -> addThread pos startPos target seen' acc
                    ISplit a b ->
                        let (acc1, seen1) = addThread pos startPos a seen' acc
                         in addThread pos startPos b seen1 acc1
                    IStart ->
                        if pos == 0
                            then addThread pos startPos (pc + 1) seen' acc
                            else (acc, seen')
                    IEnd ->
                        if pos == n
                            then addThread pos startPos (pc + 1) seen' acc
                            else (acc, seen')
                    _ -> (Thread pc startPos : acc, seen')

    step :: Int -> ([Thread], IS.IntSet) -> Maybe (Int, Int) -> Maybe (Int, Int)
    step !pos (threadsRev, _) !best =
        let threads = reverse threadsRev
            (!best', active) = checkMatch pos threads best
         in if pos >= n
                then best'
                else case best' of
                    Just _ | null active -> best'
                    _ ->
                        let !ch = VU.unsafeIndex chars pos
                            !nextPos = pos + 1
                            (acc1, seen1) = advance nextPos ch active IS.empty []
                            nextRes = case best' of
                                Nothing -> addThread nextPos nextPos 0 seen1 acc1
                                Just _ -> (acc1, seen1)
                         in step nextPos nextRes best'

    checkMatch ::
        Int -> [Thread] -> Maybe (Int, Int) -> (Maybe (Int, Int), [Thread])
    checkMatch !_ [] best = (best, [])
    checkMatch !pos (t@(Thread pc s) : ts) best =
        case V.unsafeIndex prog pc of
            IMatch -> (Just (s, pos), [])
            _ ->
                let (!b, rest) = checkMatch pos ts best
                 in (b, t : rest)

    advance ::
        Int -> Char -> [Thread] -> IS.IntSet -> [Thread] -> ([Thread], IS.IntSet)
    advance _ _ [] seen acc = (acc, seen)
    advance !nextPos !ch (Thread pc s : ts) seen acc =
        let matched = case V.unsafeIndex prog pc of
                IChar c -> ch == c
                IAny -> ch /= '\n'
                IClass lo hi neg items -> matchCompiledClass lo hi neg items ch
                _ -> False
         in if matched
                then
                    let (acc', seen') = addThread nextPos s (pc + 1) seen acc
                     in advance nextPos ch ts seen' acc'
                else advance nextPos ch ts seen acc

-- * Public API

compilePattern :: T.Text -> V.Vector Inst

-- | Whether a regex pattern parses cleanly without error.
regexValid :: T.Text -> Bool
regexValid pat = case parseRegex (T.unpack pat) of
    Left _ -> False
    Right _ -> True

compilePattern pat = case parseRegex (T.unpack pat) of
    Left err -> error err
    Right re -> compile re

-- | Find all non-overlapping match spans @(offset, length)@ in char indices.
regexMatchSpans :: T.Text -> T.Text -> [(Int, Int)]
regexMatchSpans !pat =
    let !prog = compilePattern pat
     in \input ->
            let chars = VU.fromList (T.unpack input)
                !n = VU.length chars
                go !idx
                    | idx > n = []
                    | otherwise =
                        case findFirstFrom prog chars idx of
                            Nothing -> []
                            Just (s, e) ->
                                let !len = e - s
                                    !nextIdx = if len == 0 then e + 1 else e
                                 in (s, len) : go nextIdx
             in go 0

-- | First non-empty regex match (or 'Nothing').
regexMatch :: T.Text -> T.Text -> Maybe T.Text
regexMatch !pat =
    let !prog = compilePattern pat
     in \input ->
            let chars = VU.fromList (T.unpack input)
             in case findFirstFrom prog chars 0 of
                    Nothing -> Nothing
                    Just (s, e)
                        | e <= s -> Nothing
                        | otherwise -> Just (T.take (e - s) (T.drop s input))

-- | All non-overlapping regex matches (O(n) incremental slicing).
regexMatchAll :: T.Text -> T.Text -> [T.Text]
regexMatchAll !pat =
    let !spansOf = regexMatchSpans pat
     in \input -> sliceSpans 0 input (spansOf input)
  where
    sliceSpans !_ _ [] = []
    sliceSpans !prevOff txt ((off, len) : rest) =
        let afterSkip = T.drop (off - prevOff) txt
            (matched, remainder) = T.splitAt len afterSkip
         in matched : sliceSpans (off + len) remainder rest
