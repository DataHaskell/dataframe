{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE UnboxedTuples #-}

-- | Linear-time regex matching with captures over packed UTF-8 buffers.
module DataFrame.Internal.Data.PackedText.Regex (
    regexValid,
    regexMatch,
    regexMatchAll,
    regexMatchSpans,
    regexCapture,
    regexReplace,
    packedRegexReplace,
) where

import Control.Monad (when)
import Control.Monad.ST (runST)
import Data.Array.Byte (ByteArray (..))
import Data.Bits (bit, complement, setBit, testBit, xor, (.&.))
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
import qualified Data.List as L
import qualified Data.Text as T
import qualified Data.Text.Array as A
import Data.Text.Internal (Text (Text))
import Data.Text.Internal.Encoding.Utf8 (
    DecoderResult (..),
    utf8DecodeContinue,
    utf8DecodeStart,
 )
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import DataFrame.Internal.Column.Physical (
    ByteOffsets (..),
    IndexVector,
    PackedBytes (..),
    PackedTextView (..),
    byteOffsetAt,
    byteOffsetsCount,
    indexVecAt,
    mkPackedBytes,
    packedTextViewLength,
 )
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    parChunksWith,
    parThreshold,
 )
import GHC.Conc (pseq)
import GHC.Exts (Int (I#), indexWord8ArrayAsWord64#)
import GHC.Word (Word64 (W64#), Word8)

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
    | RGroup !Int Regex
    | RSeq [Regex]
    | RAlt Regex Regex
    | RStar !Bool Regex
    | RPlus !Bool Regex
    | ROpt !Bool Regex

-- * Parser (tracks 1-based capture group index)

maxRepeatCount :: Int
maxRepeatCount = 1000

parseRegex :: String -> Either String (Regex, Int)
parseRegex s = do
    (r, rest, nGroups) <- parseAlt 0 s
    case rest of
        [] -> Right (r, nGroups)
        (')' : _) -> Left ("Invalid regex: unmatched ')' in " <> show s)
        _ -> Left ("Invalid regex: unexpected trailing input " <> show rest)

parseAlt :: Int -> String -> Either String (Regex, String, Int)
parseAlt g0 s = do
    (r1, rest, g1) <- parseSeq g0 s
    case rest of
        '|' : rest' -> do
            (r2, rest'', g2) <- parseAlt g1 rest'
            Right (RAlt r1 r2, rest'', g2)
        _ -> Right (r1, rest, g1)

parseSeq :: Int -> String -> Either String (Regex, String, Int)
parseSeq = go []
  where
    go acc !g [] = Right (mkSeq (reverse acc), [], g)
    go acc !g rest@(c : _)
        | c == '|' || c == ')' = Right (mkSeq (reverse acc), rest, g)
        | c == '*' || c == '+' || c == '?' =
            Left ("Invalid regex: unexpected quantifier '" <> [c] <> "'")
        | otherwise = do
            (atom, rest1, g1) <- parseAtom g rest
            let (quant, rest2) = parseQuant atom rest1
            go (quant : acc) g1 rest2

    mkSeq [] = REmpty
    mkSeq [x] = x
    mkSeq xs = RSeq xs

parseAtom :: Int -> String -> Either String (Regex, String, Int)
parseAtom !g [] = Right (REmpty, [], g)
parseAtom !g ('(' : '?' : ':' : rest) = parseNonCapGroup g rest
parseAtom !g ('(' : rest) =
    let !gid = g + 1
     in do
            (inner, rest', g') <- parseNonCapGroup gid rest
            Right (RGroup gid inner, rest', g')
parseAtom !g ('[' : rest) = do
    (cls, rest') <- parseClass rest
    Right (cls, rest', g)
parseAtom !g ('^' : rest) = Right (RStart, rest, g)
parseAtom !g ('$' : rest) = Right (REnd, rest, g)
parseAtom !g ('.' : rest) = Right (RAny, rest, g)
parseAtom !g ('\\' : rest) =
    let (r, rest') = parseEscape rest
     in Right (r, rest', g)
parseAtom !g (c : rest) = Right (RChar c, rest, g)

parseNonCapGroup :: Int -> String -> Either String (Regex, String, Int)
parseNonCapGroup !g s = do
    (r, rest, g') <- parseAlt g s
    case rest of
        ')' : rest' -> Right (r, rest', g')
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
        case L.stripPrefix prefix s of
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

-- * Character classes & NFA Bytecode

data Inst
    = IChar !Char
    | IAny
    | IClass !Word64 !Word64 !Bool [CharClassItem]
    | IStart
    | IEnd
    | ISave !Int
    | IJmp !Int
    | ISplit !Int !Int
    | IMatch

compileClassMasks :: Bool -> [CharClassItem] -> (Word64, Word64)
compileClassMasks neg items = (lo, hi)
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

compileClass :: Bool -> [CharClassItem] -> Inst
compileClass neg items =
    let (!lo, !hi) = compileClassMasks neg items
     in IClass lo hi neg items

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
    go pc (RGroup gid inner) =
        let c1 = go (pc + 1) inner
         in [ISave (2 * gid)] ++ c1 ++ [ISave (2 * gid + 1)]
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

-- * One-Pass Anchored Byte Matcher (zero allocation on ASCII/UTF-8 byte slices)

-- | One-pass steps for anchored patterns with a single capture.
data OPStep
    = OPLit !(VU.Vector Word8)
    | OPOptLit !(VU.Vector Word8)
    | -- | Group ID, ASCII mask (128 bits), allow non-ASCII, minimum bytes.
      OPCapClass !Int !Word64 !Word64 !Bool !Int
    | OPClassSpan !Word64 !Word64 !Bool !Int
    | -- | @.*$@ at the very end (fails only if a newline @0x0A@ appears).
      OPDotStarEnd

flattenSeq :: Regex -> [Regex]
flattenSeq (RSeq rs) = concatMap flattenSeq rs
flattenSeq REmpty = []
flattenSeq r = [r]

litAsciiBytes :: Regex -> Maybe [Word8]
litAsciiBytes (RChar c)
    | ord c < 128 = Just [fromIntegral (ord c)]
    | otherwise = Nothing
litAsciiBytes (RSeq rs) = concat <$> traverse litAsciiBytes rs
litAsciiBytes REmpty = Just []
litAsciiBytes _ = Nothing

-- | True when every class item tests only ASCII characters.
isPureAsciiClass :: [CharClassItem] -> Bool
isPureAsciiClass = all ok
  where
    ok (CCChar c) = ord c < 128
    ok (CCRange a b) = ord a < 128 && ord b < 128
    ok CCDigit = True
    ok CCBlank = True
    ok _ = False

-- | Compile an anchored regex to a one-pass byte program.
compileOnePass :: Regex -> Maybe (V.Vector OPStep)
compileOnePass root = case flattenSeq root of
    (RStart : body) -> V.fromList <$> go True body
    _ -> Nothing
  where
    -- Require an end anchor to compile the pattern.
    go _ [RStar True RAny, REnd] = Just [OPDotStarEnd]
    go _ [REnd] = Just []
    go allowCap (r : rest) = case r of
        RChar c
            | ord c < 128 ->
                (OPLit (VU.singleton (fromIntegral (ord c))) :) <$> go allowCap rest
        ROpt True inner
            | Just bs <- litAsciiBytes inner
            , not (null bs) ->
                (OPOptLit (VU.fromList bs) :) <$> go allowCap rest
        RGroup gid (RPlus True (RClass neg items))
            | allowCap
            , gid == 1
            , isPureAsciiClass items ->
                let (!lo, !hi) = compileClassMasks neg items
                 in (OPCapClass 1 lo hi neg 1 :) <$> go False rest
        RGroup gid (RStar True (RClass neg items))
            | allowCap
            , gid == 1
            , isPureAsciiClass items ->
                let (!lo, !hi) = compileClassMasks neg items
                 in (OPCapClass 1 lo hi neg 0 :) <$> go False rest
        RPlus True (RClass neg items)
            | isPureAsciiClass items ->
                let (!lo, !hi) = compileClassMasks neg items
                 in (OPClassSpan lo hi neg 1 :) <$> go allowCap rest
        RStar True (RClass neg items)
            | isPureAsciiClass items ->
                let (!lo, !hi) = compileClassMasks neg items
                 in (OPClassSpan lo hi neg 0 :) <$> go allowCap rest
        _ -> Nothing
    go _ [] = Nothing

-- | SWAR check that @arr[pos .. end - 1]@ contains no @0x0A@ ('\n') byte.
noNewlineBytes :: A.Array -> Int -> Int -> Bool
noNewlineBytes arr@(ByteArray ba#) !pos0 !end = goWord pos0
  where
    !nlMask = 0x0A0A0A0A0A0A0A0A :: Word64
    !loOnes = 0x0101010101010101 :: Word64
    !hiBits = 0x8080808080808080 :: Word64
    goWord !p
        | p + 8 <= end =
            let !(I# p#) = p
                !w = W64# (indexWord8ArrayAsWord64# ba# p#)
                !x = w `xor` nlMask
                !z = (x - loOnes) .&. complement x .&. hiBits
             in z == 0 && goWord (p + 8)
        | otherwise = goByte p
    goByte !p
        | p >= end = True
        | A.unsafeIndex arr p == 0x0A = False
        | otherwise = goByte (p + 1)
{-# INLINE noNewlineBytes #-}

-- | Return the group 1 byte span for @arr[off .. off + len)@.
runOnePassGroup1 :: V.Vector OPStep -> A.Array -> Int -> Int -> Maybe (Int, Int)
runOnePassGroup1 steps arr !off !len = go 0 off (-1) (-1)
  where
    !end = off + len
    !nSteps = V.length steps

    matchByte :: Word64 -> Word64 -> Bool -> Word8 -> Bool
    matchByte !lo !hi !nonAsciiOk !b
        | b < 64 = testBit lo (fromIntegral b)
        | b < 128 = testBit hi (fromIntegral b - 64)
        | otherwise = nonAsciiOk
    {-# INLINE matchByte #-}

    matchLit :: VU.Vector Word8 -> Int -> Bool
    matchLit bs !pos
        | pos + n > end = False
        | otherwise = loop 0
      where
        !n = VU.length bs
        loop !k
            | k >= n = True
            | A.unsafeIndex arr (pos + k) == VU.unsafeIndex bs k = loop (k + 1)
            | otherwise = False
    {-# INLINE matchLit #-}

    scanSpan :: Word64 -> Word64 -> Bool -> Int -> Int
    scanSpan !lo !hi !nonAsciiOk !pos
        | pos >= end = pos
        | matchByte lo hi nonAsciiOk (A.unsafeIndex arr pos) =
            scanSpan lo hi nonAsciiOk (pos + 1)
        | otherwise = pos

    go :: Int -> Int -> Int -> Int -> Maybe (Int, Int)
    go !si !pos !gStart !gEnd
        | si >= nSteps = if pos == end then Just (gStart, gEnd - gStart) else Nothing
        | otherwise = case V.unsafeIndex steps si of
            OPLit bs
                | matchLit bs pos -> go (si + 1) (pos + VU.length bs) gStart gEnd
                | otherwise -> Nothing
            OPOptLit bs
                | matchLit bs pos ->
                    case go (si + 1) (pos + VU.length bs) gStart gEnd of
                        Just res -> Just res
                        Nothing -> go (si + 1) pos gStart gEnd
                | otherwise -> go (si + 1) pos gStart gEnd
            OPCapClass _ lo hi nonAsciiOk minLen ->
                -- A literal outside the class rules out backtracking.
                let !stop = scanSpan lo hi nonAsciiOk pos
                 in trySpan (si + 1) pos stop minLen True gStart gEnd
            OPClassSpan lo hi nonAsciiOk minLen ->
                let !stop = scanSpan lo hi nonAsciiOk pos
                 in trySpan (si + 1) pos stop minLen False gStart gEnd
            OPDotStarEnd
                | noNewlineBytes arr pos end -> Just (gStart, gEnd - gStart)
                | otherwise -> Nothing

    -- Try the longest span first. Backtrack only on overlap.
    trySpan !nextSi !pos !stop !minLen !isCap !gs !ge
        | stop - pos < minLen = Nothing
        | nextCannotMatchClass nextSi =
            let !gs' = if isCap then pos else gs
                !ge' = if isCap then stop else ge
             in go nextSi stop gs' ge'
        | otherwise = backtrack stop
      where
        backtrack !cur
            | cur - pos < minLen = Nothing
            | otherwise =
                let !gs' = if isCap then pos else gs
                    !ge' = if isCap then cur else ge
                 in case go nextSi cur gs' ge' of
                        Just res -> Just res
                        Nothing -> backtrack (cur - 1)

    -- Check whether the next literal falls outside the preceding class.
    nextCannotMatchClass !nextSi
        | nextSi >= nSteps = True
        | otherwise = case (V.unsafeIndex steps (nextSi - 1), V.unsafeIndex steps nextSi) of
            (OPCapClass _ lo hi nonAsciiOk _, OPLit bs)
                | not (VU.null bs) -> not (matchByte lo hi nonAsciiOk (VU.unsafeIndex bs 0))
            (OPClassSpan lo hi nonAsciiOk _, OPLit bs)
                | not (VU.null bs) -> not (matchByte lo hi nonAsciiOk (VU.unsafeIndex bs 0))
            _ -> False

-- * General byte-offset UTF-8 PikeVM with captures

data CapThread = CapThread
    { ctPc :: !Int
    , ctStart :: !Int
    , ctCaps :: !(VU.Vector Int)
    }

decodeUtf8At :: A.Array -> Int -> Int -> (# Char, Int #)
decodeUtf8At arr !end !pos =
    let !b0 = A.unsafeIndex arr pos
     in if b0 < 0x80
            then (# chr (fromIntegral b0), pos + 1 #)
            else decodeMulti (utf8DecodeStart b0) (pos + 1)
  where
    decodeMulti (Accept c) !j = (# c, j #)
    decodeMulti Reject !_ = (# '\xFFFD', pos + 1 #)
    decodeMulti (Incomplete st cp) !j
        | j >= end = (# '\xFFFD', pos + 1 #)
        | otherwise =
            decodeMulti (utf8DecodeContinue (A.unsafeIndex arr j) st cp) (j + 1)
{-# INLINE decodeUtf8At #-}

-- | Return byte bounds and capture slots for the first match from @startPos@.
findFirstUtf8Bytes ::
    V.Vector Inst ->
    Int ->
    A.Array ->
    Int ->
    Int ->
    Int ->
    Maybe (Int, Int, VU.Vector Int)
findFirstUtf8Bytes prog !nGroups arr !off !len !startPos =
    step startPos (addThread startPos startPos emptyCaps 0 IS.empty []) Nothing
  where
    !end = off + len
    !emptyCaps = if nGroups <= 0 then VU.empty else VU.replicate (2 * nGroups + 2) (-1)

    setCap :: VU.Vector Int -> Int -> Int -> VU.Vector Int
    setCap caps !slot !val
        | slot < VU.length caps = caps VU.// [(slot, val)]
        | otherwise = caps

    addThread ::
        Int ->
        Int ->
        VU.Vector Int ->
        Int ->
        IS.IntSet ->
        [CapThread] ->
        ([CapThread], IS.IntSet)
    addThread !pos !sPos caps !pc !seen acc
        | IS.member pc seen = (acc, seen)
        | otherwise =
            let !seen' = IS.insert pc seen
             in case V.unsafeIndex prog pc of
                    IJmp target -> addThread pos sPos caps target seen' acc
                    ISplit a b ->
                        let (acc1, seen1) = addThread pos sPos caps a seen' acc
                         in addThread pos sPos caps b seen1 acc1
                    ISave slot ->
                        -- The leftmost thread reaches each PC first per byte.
                        addThread pos sPos (setCap caps slot pos) (pc + 1) seen' acc
                    IStart ->
                        if pos == off
                            then addThread pos sPos caps (pc + 1) seen' acc
                            else (acc, seen')
                    IEnd ->
                        if pos == end
                            then addThread pos sPos caps (pc + 1) seen' acc
                            else (acc, seen')
                    _ -> (CapThread pc sPos caps : acc, seen')

    step ::
        Int ->
        ([CapThread], IS.IntSet) ->
        Maybe (Int, Int, VU.Vector Int) ->
        Maybe (Int, Int, VU.Vector Int)
    step !pos (threadsRev, _) !best =
        let threads = reverse threadsRev
            (!best', active) = checkMatch pos threads best
         in if pos >= end
                then best'
                else case best' of
                    Just _ | null active -> best'
                    _ ->
                        let !(# ch, nextPos #) = decodeUtf8At arr end pos
                            (acc1, seen1) = advance nextPos ch active IS.empty []
                            nextRes = case best' of
                                Nothing -> addThread nextPos nextPos emptyCaps 0 seen1 acc1
                                Just _ -> (acc1, seen1)
                         in step nextPos nextRes best'

    checkMatch ::
        Int ->
        [CapThread] ->
        Maybe (Int, Int, VU.Vector Int) ->
        (Maybe (Int, Int, VU.Vector Int), [CapThread])
    checkMatch !_ [] best = (best, [])
    checkMatch !pos (t@(CapThread pc s caps) : ts) best =
        case V.unsafeIndex prog pc of
            IMatch -> (Just (s, pos, caps), [])
            _ ->
                let (!b, rest) = checkMatch pos ts best
                 in (b, t : rest)

    advance ::
        Int ->
        Char ->
        [CapThread] ->
        IS.IntSet ->
        [CapThread] ->
        ([CapThread], IS.IntSet)
    advance _ _ [] seen acc = (acc, seen)
    advance !nextPos !ch (CapThread pc s caps : ts) seen acc =
        let !matched = case V.unsafeIndex prog pc of
                IChar c -> ch == c
                IAny -> ch /= '\n'
                IClass lo hi neg items -> matchCompiledClass lo hi neg items ch
                _ -> False
         in if matched
                then
                    let (acc', seen') = addThread nextPos s caps (pc + 1) seen acc
                     in advance nextPos ch ts seen' acc'
                else advance nextPos ch ts seen acc

-- * Character-index PikeVM for 'regexMatchSpans' and 'positionOf'

data Thread = Thread !Int !Int

findFirstFrom :: V.Vector Inst -> VU.Vector Char -> Int -> Maybe (Int, Int)
findFirstFrom prog chars startIdx
    | V.length prog <= 64 = findFirstFast prog chars startIdx
    | otherwise = findFirstGeneral prog chars startIdx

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
                    ISave _ -> addThread pos startPos (pc + 1) seen' acc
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
                    ISave _ -> addThread pos startPos (pc + 1) seen' acc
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

-- * Replacement Template Compiler & Vectorized PackedText Execution

data ReplPart
    = ReplLit !A.Array !Int !Int
    | ReplGroup !Int

parseReplacement :: T.Text -> [ReplPart]
parseReplacement (Text rArr rOff rLen) = go rOff rOff
  where
    !rEnd = rOff + rLen
    emitLit !s !e
        | e > s = [ReplLit rArr s (e - s)]
        | otherwise = []
    go !litStart !i
        | i >= rEnd = emitLit litStart rEnd
        | i + 1 < rEnd
        , let !b0 = A.unsafeIndex rArr i
              !b1 = A.unsafeIndex rArr (i + 1)
        , b0 == 0x5C || b0 == 0x24 -- '\' or '$'
        , b1 >= 0x30 && b1 <= 0x39 =
            emitLit litStart i
                ++ [ReplGroup (fromIntegral (b1 - 0x30))]
                ++ go (i + 2) (i + 2)
        | i + 1 < rEnd
        , let !b0 = A.unsafeIndex rArr i
              !b1 = A.unsafeIndex rArr (i + 1)
        , (b0 == 0x5C && (b1 == 0x5C || b1 == 0x24))
            || (b0 == 0x24 && b1 == 0x24) =
            emitLit litStart i ++ [ReplLit rArr (i + 1) 1] ++ go (i + 2) (i + 2)
        | otherwise = go litStart (i + 1)

-- | Replace all non-overlapping matches of @pat@ with @repl@ in one byte slice.
replaceAllBytes ::
    V.Vector Inst ->
    Int ->
    [ReplPart] ->
    A.Array ->
    Int ->
    Int ->
    [(A.Array, Int, Int)]
replaceAllBytes prog !nGroups parts arr !off !len = go off
  where
    !end = off + len
    go !cur
        | cur > end = []
        | otherwise = case findFirstUtf8Bytes prog nGroups arr off len cur of
            Nothing -> ([(arr, cur, end - cur) | end > cur])
            Just (mStart, mEnd, caps) ->
                let prefix = [(arr, cur, mStart - cur) | mStart > cur]
                    expanded = concatMap (expandPart mStart mEnd caps) parts
                 in if mEnd == mStart
                        then
                            if mEnd >= end
                                then prefix ++ expanded
                                else
                                    let !(# _, nextByte #) = decodeUtf8At arr end mEnd
                                     in prefix ++ expanded ++ [(arr, mEnd, nextByte - mEnd)] ++ go nextByte
                        else prefix ++ expanded ++ if mEnd >= end then [] else go mEnd

    expandPart !ms !me caps part = case part of
        ReplLit a o l -> [(a, o, l) | l > 0]
        ReplGroup 0 -> [(arr, ms, me - ms) | me > ms]
        ReplGroup g
            | 2 * g + 1 < VU.length caps ->
                let !gs = VU.unsafeIndex caps (2 * g)
                    !ge = VU.unsafeIndex caps (2 * g + 1)
                 in [(arr, gs, ge - gs) | gs >= 0 && ge > gs]
            | otherwise -> []

-- | Extract capture group @groupIdx@ (0 = full, 1..n = group) of first match.
regexCapture :: T.Text -> Int -> T.Text -> Maybe T.Text
regexCapture !pat !groupIdx =
    let (re, !nGroups) = case parseRegex (T.unpack pat) of
            Left err -> error err
            Right x -> x
        !prog = compile re
     in \(Text arr off len) ->
            case findFirstUtf8Bytes prog nGroups arr off len off of
                Nothing -> Nothing
                Just (mStart, mEnd, caps)
                    | groupIdx == 0 ->
                        if mEnd >= mStart
                            then Just (Text arr mStart (mEnd - mStart))
                            else Nothing
                    | groupIdx > 0 && 2 * groupIdx + 1 < VU.length caps ->
                        let !gs = VU.unsafeIndex caps (2 * groupIdx)
                            !ge = VU.unsafeIndex caps (2 * groupIdx + 1)
                         in if gs >= 0 && ge >= gs
                                then Just (Text arr gs (ge - gs))
                                else Nothing
                    | otherwise -> Nothing

-- | Replace all non-overlapping regex matches in scalar text.
regexReplace :: T.Text -> T.Text -> T.Text -> T.Text
regexReplace !pat !repl =
    let (re, !nGroups) = case parseRegex (T.unpack pat) of
            Left err -> error err
            Right x -> x
        !prog = compile re
        !parts = parseReplacement repl
        !mOnePass1 = case parts of
            [ReplGroup 1] -> compileOnePass re
            _ -> Nothing
     in \input@(Text arr off len) ->
            case mOnePass1 of
                Just opProg -> case runOnePassGroup1 opProg arr off len of
                    Nothing -> input
                    Just (gs, gl) -> if gl <= 0 then T.empty else Text arr gs gl
                Nothing ->
                    let slices = replaceAllBytes prog nGroups parts arr off len
                        !tot = L.foldl' (\acc (_, _, l) -> acc + l) 0 slices
                     in if tot <= 0
                            then T.empty
                            else runST $ do
                                m <- A.new tot
                                let copyAll !_ [] = pure ()
                                    copyAll !p ((sa, so, sl) : rest) = do
                                        A.copyI sl m p sa so
                                        copyAll (p + sl) rest
                                copyAll 0 slices
                                farr <- A.unsafeFreeze m
                                pure (Text farr 0 tot)

-- | Replace packed matches without unpacking text or discarding dictionaries.
packedRegexReplace :: T.Text -> T.Text -> PackedTextView -> PackedTextView
packedRegexReplace !pat !repl p@(PackedTextView pb@(PackedBytes _ offs) msel _)
    | Just sel <- msel
    , let !dictN = max 0 (byteOffsetsCount offs - 1)
          !nRows = packedTextViewLength p
    , dictN > 0
    , dictN * 2 <= nRows =
        let PackedTextView pb' _ _ =
                packedRegexReplace pat repl (PackedTextView pb Nothing False)
         in PackedTextView pb' (Just sel) False
    | otherwise =
        let (re, !nGroups) = case parseRegex (T.unpack pat) of
                Left err -> error err
                Right x -> x
            !prog = compile re
            !parts = parseReplacement repl
            !n = packedTextViewLength p
         in case (parts, compileOnePass re) of
                ([ReplGroup 1], Just opProg) ->
                    runSubsliceReplace
                        n
                        p
                        ( \a o l -> case runOnePassGroup1 opProg a o l of
                            Nothing -> (# o, l #)
                            Just (gs, gl) -> (# gs, gl #)
                        )
                _ -> runGeneralReplace n p prog nGroups parts

-- | Reuse input slices in parallel when each result is a span of its input.
runSubsliceReplace ::
    Int ->
    PackedTextView ->
    (A.Array -> Int -> Int -> (# Int, Int #)) ->
    PackedTextView
runSubsliceReplace !n (PackedTextView (PackedBytes arr offs) msel _) spanFn
    | n <= 0 = PackedTextView (mkPackedBytes arr (VU.singleton 0)) Nothing False
    | otherwise =
        let chunks =
                parChunksWith
                    (\(a, o) -> a `pseq` o `pseq` ())
                    (chunksFor parThreshold n)
                    packSpanChunk
            !totalBytes = sum [VU.unsafeIndex o (VU.length o - 1) | (_, o) <- chunks]
            !totalRows = sum [VU.length o - 1 | (_, o) <- chunks]
         in spliceChunks totalBytes totalRows chunks
  where
    rowOff :: Int -> (# Int, Int #)
    rowOff = case (msel, offs) of
        (Nothing, Offsets32 o) -> \i ->
            let !s = fromIntegral (VU.unsafeIndex o i)
                !e = fromIntegral (VU.unsafeIndex o (i + 1))
             in (# s, e - s #)
        (Nothing, Offsets64 o) -> \i ->
            let !s = fromIntegral (VU.unsafeIndex o i)
                !e = fromIntegral (VU.unsafeIndex o (i + 1))
             in (# s, e - s #)
        (Just sel, Offsets32 o) -> \i ->
            let !r = selIdx sel i
             in if r < 0
                    then (# 0, 0 #)
                    else
                        let !s = fromIntegral (VU.unsafeIndex o r)
                            !e = fromIntegral (VU.unsafeIndex o (r + 1))
                         in (# s, e - s #)
        (Just sel, Offsets64 o) -> \i ->
            let !r = selIdx sel i
             in if r < 0
                    then (# 0, 0 #)
                    else
                        let !s = fromIntegral (VU.unsafeIndex o r)
                            !e = fromIntegral (VU.unsafeIndex o (r + 1))
                         in (# s, e - s #)

    selIdx :: IndexVector -> Int -> Int
    selIdx = indexVecAt

    packSpanChunk !lo !hi = runST $ do
        let !cnt = hi - lo
        mStarts <- VUM.unsafeNew cnt
        mOffs <- VUM.unsafeNew (cnt + 1)
        VUM.unsafeWrite mOffs 0 0
        let pass1 !j !byteAcc
                | j >= cnt = pure byteAcc
                | otherwise = do
                    let !(# ro, rl #) = rowOff (lo + j)
                        !(# gs, gl #) = if rl <= 0 then (# 0, 0 #) else spanFn arr ro rl
                        !nextAcc = byteAcc + gl
                    VUM.unsafeWrite mStarts j gs
                    VUM.unsafeWrite mOffs (j + 1) nextAcc
                    pass1 (j + 1) nextAcc
        !chunkBytes <- pass1 0 0
        mOut <- A.new (max 1 chunkBytes)
        let pass2 !j !prevOff
                | j >= cnt = pure ()
                | otherwise = do
                    !endOff <- VUM.unsafeRead mOffs (j + 1)
                    let !gl = endOff - prevOff
                    when (gl > 0) $ do
                        !gs <- VUM.unsafeRead mStarts j
                        A.copyI gl mOut prevOff arr gs
                    pass2 (j + 1) endOff
        pass2 0 0
        fOut <- A.unsafeFreeze mOut
        fOffs <- VU.unsafeFreeze mOffs
        pure (fOut, fOffs)

runGeneralReplace ::
    Int ->
    PackedTextView ->
    V.Vector Inst ->
    Int ->
    [ReplPart] ->
    PackedTextView
runGeneralReplace !n (PackedTextView (PackedBytes arr offs) msel _) prog !nGroups parts
    | n <= 0 = PackedTextView (mkPackedBytes arr (VU.singleton 0)) Nothing False
    | otherwise =
        let chunks =
                parChunksWith
                    (\(a, o) -> a `pseq` o `pseq` ())
                    (chunksFor parThreshold n)
                    packGenChunk
            !totalBytes = sum [VU.unsafeIndex o (VU.length o - 1) | (_, o) <- chunks]
            !totalRows = sum [VU.length o - 1 | (_, o) <- chunks]
         in spliceChunks totalBytes totalRows chunks
  where
    packGenChunk !lo !hi =
        let !cnt = hi - lo
            rowSlices = V.generate cnt $ \j ->
                let !r = case msel of
                        Nothing -> lo + j
                        Just s -> indexVecAt s (lo + j)
                 in if r < 0
                        then []
                        else
                            let !ro = byteOffsetAt offs r
                                !rl = byteOffsetAt offs (r + 1) - ro
                             in replaceAllBytes prog nGroups parts arr ro rl
            rowLens =
                VU.generate
                    cnt
                    (L.foldl' (\a (_, _, l) -> a + l) 0 . V.unsafeIndex rowSlices)
            cOffs = VU.scanl' (+) 0 rowLens
            !cBytes = VU.unsafeIndex cOffs cnt
            cArr = runST $ do
                m <- A.new (max 1 cBytes)
                let fillRow !j
                        | j >= cnt = pure ()
                        | otherwise = do
                            let copySlices !_ [] = pure ()
                                copySlices !pos ((sa, so, sl) : rs) = do
                                    A.copyI sl m pos sa so
                                    copySlices (pos + sl) rs
                            copySlices (VU.unsafeIndex cOffs j) (V.unsafeIndex rowSlices j)
                            fillRow (j + 1)
                fillRow 0
                A.unsafeFreeze m
         in (cArr, cOffs)

spliceChunks :: Int -> Int -> [(A.Array, VU.Vector Int)] -> PackedTextView
spliceChunks !totalBytes !totalRows chunks = runST $ do
    arr <- A.new (max 1 totalBytes)
    offs <- VUM.unsafeNew (totalRows + 1)
    VUM.unsafeWrite offs 0 0
    let splice !_ !_ [] = pure ()
        splice !bBase !rBase ((a, o) : rest) = do
            let !rows = VU.length o - 1
                !used = VU.unsafeIndex o rows
                writeOffs !i
                    | i > rows = pure ()
                    | otherwise = do
                        VUM.unsafeWrite offs (rBase + i) (bBase + VU.unsafeIndex o i)
                        writeOffs (i + 1)
            when (used > 0) $ A.copyI used arr bBase a 0
            writeOffs 1
            splice (bBase + used) (rBase + rows) rest
    splice 0 0 chunks
    fArr <- A.unsafeFreeze arr
    fOffs <- VU.unsafeFreeze offs
    pure (PackedTextView (mkPackedBytes fArr fOffs) Nothing False)

-- * Public Compatibility API

regexValid :: T.Text -> Bool
regexValid pat = case parseRegex (T.unpack pat) of
    Left _ -> False
    Right _ -> True

compilePattern :: T.Text -> V.Vector Inst
compilePattern pat = case parseRegex (T.unpack pat) of
    Left err -> error err
    Right (re, _) -> compile re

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
