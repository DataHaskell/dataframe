{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE OverloadedStrings #-}

-- | What an operator computes; kernels key on these tags, not display names.
module DataFrame.Internal.Expression.OpId (
    OpRef (..),
    ColOpId (..),
    UnOpId (..),
    BinOpId (..),
    AggId (..),
    ScanId (..),
    PrimId (..),
    Occurrence (..),
    MatchBoundary (..),
    sameOp,
    builtinOf,
    opRefName,
    colOpName,
    unOpName,
    binOpName,
    aggName,
    scanName,
    primName,
    cmpOpOf,
    binOpOfCmp,
) where

import qualified Data.Text as T
import DataFrame.Internal.Expression.Intervals (
    CmpOp (..),
    Interval,
    IntervalVal,
 )

-- | Builtin: library op; Named: equal names, equal functions; Anonymous: label.
data OpRef k
    = Builtin !k
    | Named !T.Text
    | Anonymous !T.Text
    deriving (Show, Functor)

-- | Provable equality: 'Anonymous' is never equal to anything, even itself.
sameOp :: (Eq k) => OpRef k -> OpRef k -> Bool
sameOp (Builtin a) (Builtin b) = a == b
sameOp (Named a) (Named b) = a == b
sameOp _ _ = False
{-# INLINE sameOp #-}

-- | The builtin tag, if any; the only thing kernels may dispatch on.
builtinOf :: OpRef k -> Maybe k
builtinOf (Builtin k) = Just k
builtinOf _ = Nothing
{-# INLINE builtinOf #-}

-- | The display name: the builtin's name, the given name, or the label.
opRefName :: (k -> T.Text) -> OpRef k -> T.Text
opRefName f (Builtin k) = f k
opRefName _ (Named n) = n
opRefName _ (Anonymous l) = l

-- | Library unary operators. Parameters are part of the identity.
data UnOpId
    = UNegate
    | UAbs
    | USignum
    | UExp
    | USqrt
    | ULog
    | USin
    | UCos
    | UTan
    | UAsin
    | UAcos
    | UAtan
    | USinh
    | UCosh
    | UAsinh
    | UAcosh
    | UAtanh
    | UNot
    | UToDouble
    | URelu
    | UToMaybe
    | -- | The default, rendered with 'show'.
      UFromMaybe !T.Text
    | UIsJust
    | UIsNothing
    | UFromJust
    | UFirstOrNothing
    | ULastOrNothing
    | UTextLength
    | USplitOn !T.Text
    | UMatch !T.Text
    | UMatchAll !T.Text
    | URegexReplace !T.Text !T.Text
    | UParseDate !T.Text
    | -- | The mapping, rendered with 'show'.
      URecode !T.Text
    | -- | The default and the mapping, rendered with 'show'.
      URecodeWithDefault !T.Text !T.Text
    | UComplement
    | UToLower
    | UToUpper
    | UToTitle
    | UStrip
    | UCollapseSpaces
    | UDigits
    | ULetters
    | UCharShape
    | -- | The characters to drop.
      URemoveChars !T.Text
    | -- | The separator and the field index.
      USplitIndex !T.Text !Int
    | UReadIntMaybe
    | UReadIntOr !Int
    | -- | The format read and the format written.
      UReformatDate !T.Text !T.Text
    | UParseNumber
    | -- | Rounding offset, step, and mode ("floor" | "ceil" | "nearest").
      URoundNumber !Double !Double !T.Text
    | -- | Number format descriptor.
      UFormatNumber !T.Text
    | UParseDateTime
    | -- | Rounding offset/step (seconds) and mode ("floor"|"ceil"|"nearest").
      URoundDateTime !Int !Int !T.Text
    | -- | strftime-like date-time format descriptor.
      UFormatDateTime !T.Text
    | -- | Which match of the regex, and which boundary of the match to return.
      UPositionOf !Occurrence !T.Text !MatchBoundary
    | UListSum
    | UListMaximumMaybe
    | UListMaximumOr !T.Text
    | UListReverse
    | UListNub
    | UListLength
    | -- | JSONPath string extraction, e.g. @$.user.name@.
      UJsonExtractText !T.Text
    | -- | JSONPath typed extraction: path and target type tag.
      UJsonExtractTyped !T.Text !T.Text
    | UMd5Hex
    | USha256Hex
    | -- | Regex pattern and capture group index (0 = full match, 1+ = group).
      URegexCapture !T.Text !Int
    | UUrlDecode
    | -- | Lenient cast to @Maybe target@; parameter is target type tag.
      UCast !T.Text
    | -- | Lenient cast to @Either Text target@; parameter is target type tag.
      UCastEither !T.Text
    | -- | Canonical sorted disjoint interval membership for any supported 'Ord'
      UInIntervals ![Interval IntervalVal]
    deriving (Eq, Ord, Show)

-- | Which regex match a position refers to; 'Nth' counts from zero.
data Occurrence = First | Last | Nth !Int
    deriving (Eq, Ord, Show)

-- | Which boundary of a regex match 'positionOf' returns.
data MatchBoundary = BeforeMatch | AfterMatch
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | Library binary operators.
data BinOpId
    = BAdd
    | BSub
    | BMult
    | BDivide
    | BExponentiate
    | BLogBase
    | BDiv
    | BMod
    | -- | @(^)@: integral exponent.
      BPow
    | -- | @(^^)@: fractional base, integral exponent.
      BPowFrac
    | BEq
    | BNeq
    | BLt
    | BLeq
    | BGt
    | BGeq
    | BAnd
    | BOr
    | BNullAnd
    | BNullOr
    | BNullAdd
    | BNullSub
    | BNullMul
    | BNullDiv
    | BMin
    | BMax
    | BContains
    | BDaysBetween
    | BBitAnd
    | BBitOr
    | BBitXor
    | BShiftL
    | BShiftR
    | BConcat
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | Library aggregations.
data AggId
    = ASum
    | AMinimum
    | AMaximum
    | AMean
    | ACount
    | ACountDistinct
    | AMode
    | ACollect
    | ASumMaybe
    | AMeanMaybe
    | AMedianMaybe
    | AVariance
    | AMedian
    | AStddev
    | AStddevMaybe
    | APercentile !Int
    | ATopK !Int
    | ABottomK !Int
    | AArrayAggDistinct
    deriving (Eq, Ord, Show)

-- | Display and wire name of a unary builtin.
unOpName :: UnOpId -> T.Text
unOpName op = case op of
    UNegate -> "negate"
    UAbs -> "abs"
    USignum -> "signum"
    UExp -> "exp"
    USqrt -> "sqrt"
    ULog -> "log"
    USin -> "sin"
    UCos -> "cos"
    UTan -> "tan"
    UAsin -> "asin"
    UAcos -> "acos"
    UAtan -> "atan"
    USinh -> "sinh"
    UCosh -> "cosh"
    UAsinh -> "asinh"
    UAcosh -> "acosh"
    UAtanh -> "atanh"
    UNot -> "not"
    UToDouble -> "toDouble"
    URelu -> "relu"
    UToMaybe -> "toMaybe"
    UFromMaybe d -> "fromMaybe " <> d
    UIsJust -> "isJust"
    UIsNothing -> "isNothing"
    UFromJust -> "fromJust"
    UFirstOrNothing -> "firstOrNothing"
    ULastOrNothing -> "lastOrNothing"
    UTextLength -> "textLength"
    USplitOn _ -> "splitOn"
    UMatch r -> "match " <> T.pack (show r)
    UMatchAll r -> "matchAll " <> T.pack (show r)
    URegexReplace pat repl ->
        "regexReplace " <> T.pack (show pat) <> " " <> T.pack (show repl)
    UParseDate f -> "parseDate " <> f
    URecode m -> "recode " <> m
    URecodeWithDefault d m -> "recodeWithDefault " <> d <> " " <> m
    UComplement -> "complement"
    UToLower -> "toLower"
    UToUpper -> "toUpper"
    UToTitle -> "toTitle"
    UStrip -> "strip"
    UCollapseSpaces -> "collapseSpaces"
    UDigits -> "digits"
    ULetters -> "letters"
    UCharShape -> "charShape"
    URemoveChars cs -> "removeChars " <> T.pack (show cs)
    USplitIndex sep i -> "splitIndex " <> T.pack (show sep) <> " " <> T.pack (show i)
    UReadIntMaybe -> "readIntMaybe"
    UReadIntOr d -> "readIntOr " <> T.pack (show d)
    UReformatDate from to ->
        "reformatDate " <> T.pack (show from) <> " " <> T.pack (show to)
    UParseNumber -> "parseNumber"
    URoundNumber off step mode ->
        "roundNumber "
            <> T.pack (show off)
            <> " "
            <> T.pack (show step)
            <> " "
            <> T.pack (show mode)
    UFormatNumber desc -> "formatNumber " <> T.pack (show desc)
    UParseDateTime -> "parseDateTime"
    URoundDateTime off step mode ->
        "roundDateTime "
            <> T.pack (show off)
            <> " "
            <> T.pack (show step)
            <> " "
            <> T.pack (show mode)
    UFormatDateTime fmt -> "formatDateTime " <> T.pack (show fmt)
    UPositionOf occ regex boundary ->
        ( case boundary of
            AfterMatch -> "positionAfter "
            BeforeMatch -> "positionBefore "
        )
            <> T.pack (show occ)
            <> " "
            <> T.pack (show regex)
    UListSum -> "listSum"
    UListMaximumMaybe -> "listMaximumMaybe"
    UListMaximumOr d -> "listMaximumOr " <> d
    UListReverse -> "listReverse"
    UListNub -> "listNub"
    UListLength -> "listLength"
    UJsonExtractText p -> "jsonExtractText " <> T.pack (show p)
    UJsonExtractTyped p ty ->
        "jsonExtractTyped " <> T.pack (show p) <> " " <> T.pack (show ty)
    UMd5Hex -> "md5Hex"
    USha256Hex -> "sha256Hex"
    URegexCapture pat grp ->
        "regexCapture " <> T.pack (show pat) <> " " <> T.pack (show grp)
    UUrlDecode -> "urlDecode"
    UCast ty -> "castExpr@" <> ty
    UCastEither ty -> "castExprEither@" <> ty
    UInIntervals rs -> "inIntervals " <> T.pack (show rs)

-- | Display and wire name of a binary builtin.
binOpName :: BinOpId -> T.Text
binOpName op = case op of
    BAdd -> "add"
    BSub -> "sub"
    BMult -> "mult"
    BDivide -> "divide"
    BExponentiate -> "exponentiate"
    BLogBase -> "logBase"
    BDiv -> "div"
    BMod -> "mod"
    BPow -> "pow"
    BPowFrac -> "pow"
    BEq -> "eq"
    BNeq -> "neq"
    BLt -> "lt"
    BLeq -> "leq"
    BGt -> "gt"
    BGeq -> "geq"
    BAnd -> "and"
    BOr -> "or"
    BNullAnd -> "nulland"
    BNullOr -> "nullor"
    BNullAdd -> "nulladd"
    BNullSub -> "nullsub"
    BNullMul -> "nullmul"
    BNullDiv -> "nulldiv"
    BMin -> "min"
    BMax -> "max"
    BContains -> "contains"
    BDaysBetween -> "daysBetween"
    BBitAnd -> "bitAnd"
    BBitOr -> "bitOr"
    BBitXor -> "bitXor"
    BShiftL -> "shiftL"
    BShiftR -> "shiftR"
    BConcat -> "concat"

-- | Display and wire name of an aggregation builtin.
aggName :: AggId -> T.Text
aggName op = case op of
    ASum -> "sum"
    AMinimum -> "minimum"
    AMaximum -> "maximum"
    AMean -> "mean"
    ACount -> "count"
    ACountDistinct -> "countDistinct"
    AMode -> "mode"
    ACollect -> "collect"
    ASumMaybe -> "sumMaybe"
    AMeanMaybe -> "meanMaybe"
    AMedianMaybe -> "medianMaybe"
    AVariance -> "variance"
    AMedian -> "median"
    AStddev -> "stddev"
    AStddevMaybe -> "stddevMaybe"
    APercentile n -> "percentile " <> T.pack (show n)
    ATopK k -> "topK_" <> T.pack (show k)
    ABottomK k -> "bottomK_" <> T.pack (show k)
    AArrayAggDistinct -> "arrayAggDistinct"

-- | Library column decoders (reading a named column with coercion).
data ColOpId
    = CDecodeCast !T.Text
    | CDecodeCastEither !T.Text
    deriving (Eq, Ord, Show)

-- | Display and wire name of a column decoder.
colOpName :: ColOpId -> T.Text
colOpName (CDecodeCast ty) = "cast@" <> ty
colOpName (CDecodeCastEither ty) = "castEither@" <> ty

-- | Library length-preserving (n -> n) partition scans / window transforms.
data ScanId
    = SRowNumber
    | SCumSum
    | SCumProd
    | SCumMin
    | SCumMax
    | SLag !Int !(Maybe T.Text)
    | SLead !Int !(Maybe T.Text)
    | SFillForward
    | SFillBackward
    deriving (Eq, Ord, Show)

-- | Display and wire name of a partition scan / window transform.
scanName :: ScanId -> T.Text
scanName op = case op of
    SRowNumber -> "rowNumber"
    SCumSum -> "cumSum"
    SCumProd -> "cumProd"
    SCumMin -> "cumMin"
    SCumMax -> "cumMax"
    SLag k Nothing -> "lag " <> T.pack (show k)
    SLag k (Just d) -> "lag " <> T.pack (show k) <> " " <> d
    SLead k Nothing -> "lead " <> T.pack (show k)
    SLead k (Just d) -> "lead " <> T.pack (show k) <> " " <> d
    SFillForward -> "fillForward"
    SFillBackward -> "fillBackward"

-- | Library functions an operator node cannot hold: higher-order or ternary.
data PrimId
    = PMap
    | PFilter
    | PFoldr
    | PFoldl
    | PZipWith
    | PSortOn
    | PSubstring
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | Display and wire name of a higher-order primitive.
primName :: PrimId -> T.Text
primName p = case p of
    PMap -> "map"
    PFilter -> "filter"
    PFoldr -> "foldr"
    PFoldl -> "foldl"
    PZipWith -> "zipWith"
    PSortOn -> "sortOn"
    PSubstring -> "substring"

cmpOpOf :: BinOpId -> Maybe CmpOp
cmpOpOf op = case op of
    BLt -> Just CmpLt
    BLeq -> Just CmpLeq
    BGt -> Just CmpGt
    BGeq -> Just CmpGeq
    BEq -> Just CmpEq
    BNeq -> Just CmpNeq
    _ -> Nothing

binOpOfCmp :: CmpOp -> BinOpId
binOpOfCmp cmp = case cmp of
    CmpLt -> BLt
    CmpLeq -> BLeq
    CmpGt -> BGt
    CmpGeq -> BGeq
    CmpEq -> BEq
    CmpNeq -> BNeq
