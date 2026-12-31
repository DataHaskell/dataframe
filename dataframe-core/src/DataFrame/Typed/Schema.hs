{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE ConstraintKinds #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE PolyKinds #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

module DataFrame.Typed.Schema (
    -- * Type families for schema manipulation
    Lookup,
    LookupOrError,
    HasName,
    RemoveColumn,
    Impute,
    SetColumnType,
    SetColumnTypes,
    UpsertColumn,
    UpsertColumns,
    SubsetSchema,
    SelectBySchema,
    ColumnPredicate (..),
    SelectionCriterion (..),
    ExcludeSchema,
    RenameInSchema,
    RenameManyInSchema,
    Append,
    Snoc,
    Reverse,
    ColumnNames,
    AssertAbsent,
    AssertPresent,
    AssertAllPresent,
    AssertKeyTypesMatch,
    AssertDisjoint,
    AssertAllAbsent,
    AssertAllColumnsHaveType,
    AssertRealColumn,
    AllColumnsReal,
    AllDouble,
    IsRealType,
    IsElem,

    -- * Maybe-stripping families
    StripAllMaybe,
    StripMaybeAt,

    -- * Join schema families
    SharedNames,
    UniqueLeft,
    InnerJoinSchema,
    LeftJoinSchema,
    RightJoinSchema,
    FullOuterJoinSchema,
    ToMaybe,
    WrapMaybe,
    WrapMaybeColumns,
    CollidingColumns,

    -- * GroupBy helpers
    GroupKeyColumns,

    -- * KnownSchema class
    KnownSchema (..),
    schemaColumnNames,

    -- * Helpers
    AllKnownSymbol (..),
) where

import Data.Int (Int16, Int32, Int64, Int8)
import Data.Kind (Constraint, Type)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import Data.Type.Bool (If, Not, type (&&), type (||))
import Data.Type.Equality (type (==))
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.TypeLits
import Type.Reflection (SomeTypeRep, Typeable, someTypeRep)

import DataFrame.Internal.Column (Columnable)
import DataFrame.These (These)

-- | Look up a column's type by name, falling back to 'Int' if absent.
type family Lookup (name :: Symbol) (cols :: [(Symbol, Type)]) :: Type where
    Lookup name ('(name, a) ': _) = a
    Lookup name (_ ': rest) = Lookup name rest
    Lookup name '[] = Int

-- | Like 'Lookup' but emits a 'TypeError' when the column is absent.
type family LookupOrError (name :: Symbol) (cols :: [(Symbol, Type)]) :: Type where
    LookupOrError name cols = LookupOrErrorGo name cols cols

type family
    LookupOrErrorGo
        (name :: Symbol)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        Type
    where
    LookupOrErrorGo name ('(name, a) ': _) _ = a
    LookupOrErrorGo name (_ ': rest) allCols = LookupOrErrorGo name rest allCols
    LookupOrErrorGo name '[] allCols =
        TypeError (ColumnNotFoundMessage name allCols)

-- | Unwrap a Maybe from a type after we impute values.
type family Impute (name :: Symbol) (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    Impute name ('(name, Maybe a) ': rest) = '(name, a) ': rest
    Impute name ('(name, _) ': rest) =
        TypeError
            ('Text "Column '" ':<>: 'Text name ':<>: 'Text "' is not of kind Maybe *")
    Impute name (col ': rest) = col ': Impute name rest
    Impute name '[] = '[]

type family
    SetColumnType (name :: Symbol) (b :: Type) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SetColumnType name b cols = SetColumnTypeGo name b cols cols

type family
    SetColumnTypeGo
        (name :: Symbol)
        (b :: Type)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SetColumnTypeGo name b ('(name, _) ': rest) _ = '(name, b) ': rest
    SetColumnTypeGo name b (col ': rest) allCols =
        col ': SetColumnTypeGo name b rest allCols
    SetColumnTypeGo name b '[] allCols =
        TypeError (ColumnNotFoundMessage name allCols)

-- | Update the element type of multiple columns in a schema.
type family
    SetColumnTypes (names :: [Symbol]) (b :: Type) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SetColumnTypes '[] _ cols = cols
    SetColumnTypes (n ': ns) b cols = SetColumnTypes ns b (SetColumnType n b cols)

-- | Insert a column at the end if absent, or replace its type in place.
type family
    UpsertColumn (name :: Symbol) (a :: Type) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    UpsertColumn name a '[] = '[ '(name, a)]
    UpsertColumn name a ('(name, _) ': rest) = '(name, a) ': rest
    UpsertColumn name a (col ': rest) = col ': UpsertColumn name a rest

-- | Upsert multiple columns in order.
type family
    UpsertColumns (new :: [(Symbol, Type)]) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    UpsertColumns '[] cols = cols
    UpsertColumns ('(name, a) ': rest) cols =
        UpsertColumns rest (UpsertColumn name a cols)

-- | Add type to the end of a list.
type family Snoc (xs :: [k]) (x :: k) :: [k] where
    Snoc '[] x = '[x]
    Snoc (y ': ys) x = y ': Snoc ys x

-- | Check whether a column name exists in a schema (type-level Bool).
type family HasName (name :: Symbol) (cols :: [(Symbol, Type)]) :: Bool where
    HasName name ('(name, _) ': _) = 'True
    HasName name (_ ': rest) = HasName name rest
    HasName name '[] = 'False

-- | Remove a column by name from a schema.
type family RemoveColumn (name :: Symbol) (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    RemoveColumn name ('(name, _) ': rest) = rest
    RemoveColumn name (col ': rest) = col ': RemoveColumn name rest
    RemoveColumn name '[] = '[]

-- | Select a subset of columns by a list of names.
type family SubsetSchema (names :: [Symbol]) (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    SubsetSchema '[] cols = '[]
    SubsetSchema (n ': ns) cols = '(n, LookupOrError n cols) ': SubsetSchema ns cols

-- | Type-level predicates for column selection.
data ColumnPredicate
    = IsNumeric
    | HasElemType Type

-- | Type-level selection criteria for 'selectBy'.
data SelectionCriterion
    = ByName Symbol
    | ByNameRange Symbol Symbol
    | ByIndexRange Nat Nat
    | ByNamePrefix Symbol
    | ByNameSuffix Symbol
    | ByNameContains Symbol
    | ByNameGlob Symbol
    | ByNameRegex Symbol
    | ByProperty ColumnPredicate

-- | Convert a type-level 'Symbol' to a list of type-level 'Char's.
type family SymbolToChars (s :: Symbol) :: [Char] where
    SymbolToChars s = SymbolToCharsHelper (UnconsSymbol s)

type family SymbolToCharsHelper (m :: Maybe (Char, Symbol)) :: [Char] where
    SymbolToCharsHelper 'Nothing = '[]
    SymbolToCharsHelper ('Just '(c, rest)) = c ': SymbolToChars rest

type family ReverseChars (cs :: [Char]) :: [Char] where
    ReverseChars cs = ReverseCharsAcc cs '[]

type family ReverseCharsAcc (cs :: [Char]) (acc :: [Char]) :: [Char] where
    ReverseCharsAcc '[] acc = acc
    ReverseCharsAcc (c ': cs) acc = ReverseCharsAcc cs (c ': acc)

type family IsPrefixOfChars (prefix :: [Char]) (str :: [Char]) :: Bool where
    IsPrefixOfChars '[] _ = 'True
    IsPrefixOfChars (_ ': _) '[] = 'False
    IsPrefixOfChars (p ': ps) (c ': cs) = (p == c) && IsPrefixOfChars ps cs

type family IsSuffixOfChars (suffix :: [Char]) (str :: [Char]) :: Bool where
    IsSuffixOfChars suffix str =
        IsPrefixOfChars (ReverseChars suffix) (ReverseChars str)

type family IsInfixOfChars (needle :: [Char]) (haystack :: [Char]) :: Bool where
    IsInfixOfChars '[] _ = 'True
    IsInfixOfChars _ '[] = 'False
    IsInfixOfChars needle (c ': cs) =
        IsPrefixOfChars needle (c ': cs) || IsInfixOfChars needle cs

-- | Type-level glob matching with @*@ and @?@ wildcards.
type family GlobMatch (pat :: [Char]) (str :: [Char]) :: Bool where
    GlobMatch '[] '[] = 'True
    GlobMatch ('*' ': ps) '[] = GlobMatch ps '[]
    GlobMatch ('*' ': ps) (c ': cs) =
        GlobMatch ps (c ': cs) || GlobMatch ('*' ': ps) cs
    GlobMatch ('?' ': ps) (_ ': cs) = GlobMatch ps cs
    GlobMatch (p ': ps) (c ': cs) = (p == c) && GlobMatch ps cs
    GlobMatch _ _ = 'False

-- | Type-level regex character matcher.
data CharMatcher
    = CMChar Char
    | CMRange Char Char
    | CMAny
    | CMDigit
    | CMWord
    | CMSpace
    | CMUnion CharMatcher CharMatcher
    | CMNeg CharMatcher

-- | Type-level regex AST evaluated via Brzozowski derivatives.
data Regex
    = REmpty
    | REps
    | RChar CharMatcher
    | RSeq Regex Regex
    | RAlt Regex Regex
    | RStar Regex

type family MatchChar (cm :: CharMatcher) (c :: Char) :: Bool where
    MatchChar ('CMChar x) c = x == c
    MatchChar ('CMRange lo hi) c =
        (CharToNat lo <=? CharToNat c) && (CharToNat c <=? CharToNat hi)
    MatchChar 'CMAny _ = 'True
    MatchChar 'CMDigit c =
        (CharToNat '0' <=? CharToNat c) && (CharToNat c <=? CharToNat '9')
    MatchChar 'CMWord c =
        MatchChar ('CMRange 'a' 'z') c
            || MatchChar ('CMRange 'A' 'Z') c
            || MatchChar 'CMDigit c
            || (c == '_')
    MatchChar 'CMSpace c =
        (c == ' ') || (c == '\t') || (c == '\n') || (c == '\r')
    MatchChar ('CMUnion a b) c = MatchChar a c || MatchChar b c
    MatchChar ('CMNeg m) c = Not (MatchChar m c)

type family Nullable (r :: Regex) :: Bool where
    Nullable 'REmpty = 'False
    Nullable 'REps = 'True
    Nullable ('RChar _) = 'False
    Nullable ('RSeq a b) = Nullable a && Nullable b
    Nullable ('RAlt a b) = Nullable a || Nullable b
    Nullable ('RStar _) = 'True

type family MkSeq (a :: Regex) (b :: Regex) :: Regex where
    MkSeq 'REmpty _ = 'REmpty
    MkSeq _ 'REmpty = 'REmpty
    MkSeq 'REps b = b
    MkSeq a 'REps = a
    MkSeq a b = 'RSeq a b

type family MkAlt (a :: Regex) (b :: Regex) :: Regex where
    MkAlt 'REmpty b = b
    MkAlt a 'REmpty = a
    MkAlt 'REps 'REps = 'REps
    MkAlt a b = 'RAlt a b

type family MkStar (a :: Regex) :: Regex where
    MkStar 'REmpty = 'REps
    MkStar 'REps = 'REps
    MkStar ('RStar a) = 'RStar a
    MkStar a = 'RStar a

type family Deriv (c :: Char) (r :: Regex) :: Regex where
    Deriv _ 'REmpty = 'REmpty
    Deriv _ 'REps = 'REmpty
    Deriv c ('RChar cm) = If (MatchChar cm c) 'REps 'REmpty
    Deriv c ('RSeq a b) =
        If
            (Nullable a)
            (MkAlt (MkSeq (Deriv c a) b) (Deriv c b))
            (MkSeq (Deriv c a) b)
    Deriv c ('RAlt a b) = MkAlt (Deriv c a) (Deriv c b)
    Deriv c ('RStar a) = MkSeq (Deriv c a) ('RStar a)

type family RunRegex (r :: Regex) (cs :: [Char]) :: Bool where
    RunRegex 'REmpty _ = 'False
    RunRegex r '[] = Nullable r
    RunRegex r (c ': cs) = RunRegex (Deriv c r) cs

type family StripStartAnchor (cs :: [Char]) :: (Bool, [Char]) where
    StripStartAnchor ('^' ': rest) = '( 'True, rest)
    StripStartAnchor cs = '( 'False, cs)

type family StripEndAnchor (cs :: [Char]) :: (Bool, [Char]) where
    StripEndAnchor cs = StripEndAnchorRev (ReverseChars cs) cs

type family StripEndAnchorRev (rev :: [Char]) (orig :: [Char]) :: (Bool, [Char]) where
    StripEndAnchorRev ('$' ': '\\' ': _) orig = '( 'False, orig)
    StripEndAnchorRev ('$' ': rest) _ = '( 'True, ReverseChars rest)
    StripEndAnchorRev _ orig = '( 'False, orig)

type family CompileRegex (cs :: [Char]) :: Regex where
    CompileRegex cs = CompileRegexStart (StripStartAnchor cs)

type family CompileRegexStart (st :: (Bool, [Char])) :: Regex where
    CompileRegexStart '(anchoredStart, body1) =
        CompileRegexEnd anchoredStart (StripEndAnchor body1)

type family CompileRegexEnd (anchoredStart :: Bool) (en :: (Bool, [Char])) :: Regex where
    CompileRegexEnd anchoredStart '(anchoredEnd, body2) =
        WrapAnchors anchoredStart anchoredEnd (CheckRegexLeftover (ParseAlt body2))

type family CheckRegexLeftover (res :: (Regex, [Char])) :: Regex where
    CheckRegexLeftover '(r, '[]) = r
    CheckRegexLeftover '(_, ')' ': _) =
        TypeError ('Text "ByNameRegex: unmatched ')' in regex pattern")
    CheckRegexLeftover '(_, _) =
        TypeError ('Text "ByNameRegex: invalid regex pattern")

type family WrapAnchors (anchoredStart :: Bool) (anchoredEnd :: Bool) (r :: Regex) :: Regex where
    WrapAnchors 'True 'True r = r
    WrapAnchors 'True 'False r = MkSeq r ('RStar ('RChar 'CMAny))
    WrapAnchors 'False 'True r = MkSeq ('RStar ('RChar 'CMAny)) r
    WrapAnchors 'False 'False r =
        MkSeq ('RStar ('RChar 'CMAny)) (MkSeq r ('RStar ('RChar 'CMAny)))

type family ParseAlt (cs :: [Char]) :: (Regex, [Char]) where
    ParseAlt cs = ParseAltRest (ParseSeq cs)

type family ParseAltRest (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseAltRest '(r1, '|' ': rest) = ParseAltJoin r1 (ParseAlt rest)
    ParseAltRest res = res

type family ParseAltJoin (r1 :: Regex) (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseAltJoin r1 '(r2, rest) = '(MkAlt r1 r2, rest)

type family ParseSeq (cs :: [Char]) :: (Regex, [Char]) where
    ParseSeq '[] = '( 'REps, '[])
    ParseSeq ('|' ': rest) = '( 'REps, '|' ': rest)
    ParseSeq (')' ': rest) = '( 'REps, ')' ': rest)
    ParseSeq cs = ParseSeqStep (ParseQuant cs)

type family ParseSeqStep (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseSeqStep '(r1, rest) = ParseSeqJoin r1 (ParseSeq rest)

type family ParseSeqJoin (r1 :: Regex) (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseSeqJoin r1 '(r2, rest) = '(MkSeq r1 r2, rest)

type family ParseQuant (cs :: [Char]) :: (Regex, [Char]) where
    ParseQuant cs = ParseQuantSuffix (ParseAtom cs)

type family ParseQuantSuffix (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseQuantSuffix '(r, '*' ': rest) = '(MkStar r, rest)
    ParseQuantSuffix '(r, '+' ': rest) = '(MkSeq r (MkStar r), rest)
    ParseQuantSuffix '(r, '?' ': rest) = '(MkAlt 'REps r, rest)
    ParseQuantSuffix res = res

type family ParseAtom (cs :: [Char]) :: (Regex, [Char]) where
    ParseAtom ('(' ': rest) = ParseGroup (ParseAlt rest)
    ParseAtom ('[' ': '^' ': rest) = ParseCharClass 'True rest
    ParseAtom ('[' ': rest) = ParseCharClass 'False rest
    ParseAtom ('\\' ': 'd' ': rest) = '( 'RChar 'CMDigit, rest)
    ParseAtom ('\\' ': 'D' ': rest) = '( 'RChar ('CMNeg 'CMDigit), rest)
    ParseAtom ('\\' ': 'w' ': rest) = '( 'RChar 'CMWord, rest)
    ParseAtom ('\\' ': 'W' ': rest) = '( 'RChar ('CMNeg 'CMWord), rest)
    ParseAtom ('\\' ': 's' ': rest) = '( 'RChar 'CMSpace, rest)
    ParseAtom ('\\' ': 'S' ': rest) = '( 'RChar ('CMNeg 'CMSpace), rest)
    ParseAtom ('\\' ': c ': rest) = '( 'RChar ('CMChar c), rest)
    ParseAtom ('\\' ': '[]) =
        TypeError ('Text "ByNameRegex: trailing backslash in regex pattern")
    ParseAtom ('.' ': rest) = '( 'RChar 'CMAny, rest)
    ParseAtom (c ': rest) = '( 'RChar ('CMChar c), rest)
    ParseAtom '[] =
        TypeError ('Text "ByNameRegex: unexpected end of regex pattern")

type family ParseGroup (res :: (Regex, [Char])) :: (Regex, [Char]) where
    ParseGroup '(r, ')' ': rest) = '(r, rest)
    ParseGroup _ =
        TypeError ('Text "ByNameRegex: unmatched '(' in regex pattern")

type family ParseCharClass (neg :: Bool) (cs :: [Char]) :: (Regex, [Char]) where
    ParseCharClass neg cs = WrapCharClass neg (ParseCCStart (ParseCCItem cs))

type family ParseCCStart (res :: (CharMatcher, [Char])) :: (CharMatcher, [Char]) where
    ParseCCStart '(cm, rest) = ParseCCRest cm rest

type family ParseCCRest (acc :: CharMatcher) (cs :: [Char]) :: (CharMatcher, [Char]) where
    ParseCCRest acc (']' ': rest) = '(acc, rest)
    ParseCCRest _ '[] =
        TypeError ('Text "ByNameRegex: unclosed '[' in regex pattern")
    ParseCCRest acc cs = ParseCCRestStep acc (ParseCCItem cs)

type family
    ParseCCRestStep (acc :: CharMatcher) (res :: (CharMatcher, [Char])) ::
        (CharMatcher, [Char])
    where
    ParseCCRestStep acc '(cm, rest) = ParseCCRest ('CMUnion acc cm) rest

type family ParseCCItem (cs :: [Char]) :: (CharMatcher, [Char]) where
    ParseCCItem ('\\' ': 'd' ': rest) = '( 'CMDigit, rest)
    ParseCCItem ('\\' ': 'w' ': rest) = '( 'CMWord, rest)
    ParseCCItem ('\\' ': 's' ': rest) = '( 'CMSpace, rest)
    ParseCCItem ('\\' ': c ': rest) = '( 'CMChar c, rest)
    ParseCCItem (c ': '-' ': ']' ': rest) =
        '( 'CMUnion ('CMChar c) ('CMChar '-'), ']' ': rest)
    ParseCCItem (lo ': '-' ': hi ': rest) = '( 'CMRange lo hi, rest)
    ParseCCItem (c ': rest) = '( 'CMChar c, rest)
    ParseCCItem '[] =
        TypeError ('Text "ByNameRegex: unclosed '[' in regex pattern")

type family WrapCharClass (neg :: Bool) (res :: (CharMatcher, [Char])) :: (Regex, [Char]) where
    WrapCharClass 'False '(cm, rest) = '( 'RChar cm, rest)
    WrapCharClass 'True '(cm, rest) = '( 'RChar ('CMNeg cm), rest)

-- | Match a type-level 'Symbol' against a regex pattern 'Symbol'.
type family RegexMatch (pat :: Symbol) (str :: Symbol) :: Bool where
    RegexMatch pat str =
        RunRegex (CompileRegex (SymbolToChars pat)) (SymbolToChars str)

type family IsNumericType (a :: Type) :: Bool where
    IsNumericType Int = 'True
    IsNumericType Int8 = 'True
    IsNumericType Int16 = 'True
    IsNumericType Int32 = 'True
    IsNumericType Int64 = 'True
    IsNumericType Integer = 'True
    IsNumericType Word = 'True
    IsNumericType Word8 = 'True
    IsNumericType Word16 = 'True
    IsNumericType Word32 = 'True
    IsNumericType Word64 = 'True
    IsNumericType Float = 'True
    IsNumericType Double = 'True
    IsNumericType _ = 'False

type family IndexOf (name :: Symbol) (cols :: [(Symbol, Type)]) :: Nat where
    IndexOf name ('(name, _) ': _) = 0
    IndexOf name (_ ': rest) = 1 + IndexOf name rest
    IndexOf name '[] =
        TypeError
            ( 'Text "Column '"
                ':<>: 'Text name
                ':<>: 'Text "' not found in schema (used in ByNameRange)."
            )

type family
    MatchesCriterion
        (c :: SelectionCriterion)
        (n :: Symbol)
        (a :: Type)
        (i :: Nat)
        (cols :: [(Symbol, Type)]) ::
        Bool
    where
    MatchesCriterion ('ByName target) n a i cols = n == target
    MatchesCriterion ('ByIndexRange lo hi) n a i cols = (lo <=? i) && (i <=? hi)
    MatchesCriterion ('ByNameRange lo hi) n a i cols =
        (IndexOf lo cols <=? i) && (i <=? IndexOf hi cols)
    MatchesCriterion ('ByNamePrefix p) n a i cols =
        IsPrefixOfChars (SymbolToChars p) (SymbolToChars n)
    MatchesCriterion ('ByNameSuffix s) n a i cols =
        IsSuffixOfChars (SymbolToChars s) (SymbolToChars n)
    MatchesCriterion ('ByNameContains sub) n a i cols =
        IsInfixOfChars (SymbolToChars sub) (SymbolToChars n)
    MatchesCriterion ('ByNameGlob g) n a i cols =
        GlobMatch (SymbolToChars g) (SymbolToChars n)
    MatchesCriterion ('ByNameRegex pat) n a i cols = RegexMatch pat n
    MatchesCriterion ('ByProperty 'IsNumeric) n a i cols = IsNumericType a
    MatchesCriterion ('ByProperty ('HasElemType t)) n a i cols = a == t

type family
    MatchesAny
        (cs :: [SelectionCriterion])
        (n :: Symbol)
        (a :: Type)
        (i :: Nat)
        (cols :: [(Symbol, Type)]) ::
        Bool
    where
    MatchesAny '[] n a i cols = 'False
    MatchesAny (c ': cs) n a i cols =
        MatchesCriterion c n a i cols || MatchesAny cs n a i cols

-- | Select columns matching any 'SelectionCriterion', keeping column order.
type family
    SelectBySchema
        (criteria :: [SelectionCriterion])
        (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SelectBySchema criteria cols = SelectBySchemaHelper criteria 0 cols cols

type family
    SelectBySchemaHelper
        (criteria :: [SelectionCriterion])
        (i :: Nat)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SelectBySchemaHelper criteria i '[] allCols = '[]
    SelectBySchemaHelper criteria i ('(n, a) ': rest) allCols =
        SelectByKeep
            (MatchesAny criteria n a i allCols)
            n
            a
            (SelectBySchemaHelper criteria (i + 1) rest allCols)

type family
    SelectByKeep
        (keep :: Bool)
        (n :: Symbol)
        (a :: Type)
        (rest :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    SelectByKeep 'True n a rest = '(n, a) ': rest
    SelectByKeep 'False n a rest = rest

-- | Exclude columns by a list of names.
type family ExcludeSchema (names :: [Symbol]) (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    ExcludeSchema names '[] = '[]
    ExcludeSchema names ('(n, a) ': rest) =
        ExcludeSchemaHelper (IsElem n names) n a names rest

type family
    ExcludeSchemaHelper
        (found :: Bool)
        (n :: Symbol)
        (a :: Type)
        (names :: [Symbol])
        (rest :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    ExcludeSchemaHelper 'True n a names rest = ExcludeSchema names rest
    ExcludeSchemaHelper 'False n a names rest =
        '(n, a) ': ExcludeSchema names rest

-- | Type-level elem for Symbols
type family IsElem (x :: Symbol) (xs :: [Symbol]) :: Bool where
    IsElem x '[] = 'False
    IsElem x (x ': _) = 'True
    IsElem x (_ ': xs) = IsElem x xs

-- | Rename a column in the schema.
type family
    RenameInSchema (old :: Symbol) (new :: Symbol) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    RenameInSchema old new cols = RenameInSchemaGo old new cols cols

type family
    RenameInSchemaGo
        (old :: Symbol)
        (new :: Symbol)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    RenameInSchemaGo old new ('(old, a) ': rest) _ = '(new, a) ': rest
    RenameInSchemaGo old new (col ': rest) allCols =
        col ': RenameInSchemaGo old new rest allCols
    RenameInSchemaGo old new '[] allCols =
        TypeError
            ( WithColumnSuggestion
                ('Text "Cannot rename: column '" ':<>: 'Text old ':<>: 'Text "' not found")
                (GuessColumnName old allCols)
            )

-- | Rename multiple columns.
type family
    RenameManyInSchema (pairs :: [(Symbol, Symbol)]) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    RenameManyInSchema '[] cols = cols
    RenameManyInSchema ('(old, new) ': rest) cols =
        RenameManyInSchema rest (RenameInSchema old new cols)

-- | Append two type-level lists.
type family Append (xs :: [k]) (ys :: [k]) :: [k] where
    Append '[] ys = ys
    Append (x ': xs) ys = x ': Append xs ys

-- | Reverse a type-level list.
type family Reverse (xs :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    Reverse xs = ReverseAcc xs '[]

type family
    ReverseAcc (xs :: [(Symbol, Type)]) (acc :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    ReverseAcc '[] acc = acc
    ReverseAcc (x ': xs) acc = ReverseAcc xs (x ': acc)

-- | Extract column names as a type-level list of Symbols.
type family ColumnNames (cols :: [(Symbol, Type)]) :: [Symbol] where
    ColumnNames '[] = '[]
    ColumnNames ('(n, _) ': rest) = n ': ColumnNames rest

-- | Assert that none of the new columns already exists in the schema.
type family
    AssertAllAbsent (new :: [(Symbol, Type)]) (cols :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertAllAbsent '[] cols = ()
    AssertAllAbsent ('(n, _) ': rest) cols =
        (AssertAbsent n cols, AssertAllAbsent rest cols)

-- | Assert that a column name is absent from the schema (for derive/insert).
type family AssertAbsent (name :: Symbol) (cols :: [(Symbol, Type)]) :: Constraint where
    AssertAbsent name cols = AssertAbsentHelper name (HasName name cols) cols

type family
    AssertAbsentHelper (name :: Symbol) (found :: Bool) (cols :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertAbsentHelper name 'False cols = ()
    AssertAbsentHelper name 'True cols =
        TypeError
            ( 'Text "Column '"
                ':<>: 'Text name
                ':<>: 'Text "' already exists in schema."
            )

-- | Assert that a column name is present in the schema.
type family AssertPresent (name :: Symbol) (cols :: [(Symbol, Type)]) :: Constraint where
    AssertPresent name cols = AssertPresentHelper name (HasName name cols) cols

type family
    AssertPresentHelper (name :: Symbol) (found :: Bool) (cols :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertPresentHelper name 'True cols = ()
    AssertPresentHelper name 'False cols =
        TypeError (ColumnNotFoundMessage name cols)

-- | Assert that a column name is present in the schema.
type family AssertAllPresent (name :: [Symbol]) (cols :: [(Symbol, Type)]) :: Constraint where
    AssertAllPresent (name ': rest) cols =
        AssertAllPresentHelper (HasName name cols) name rest cols
    AssertAllPresent '[] cols = ()

type family
    AssertAllPresentHelper
        (found :: Bool)
        (name :: Symbol)
        (rest :: [Symbol])
        (cols :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertAllPresentHelper 'True name rest cols = AssertAllPresent rest cols
    AssertAllPresentHelper 'False name rest cols =
        TypeError (ColumnNotFoundMessage name cols)

-- | Assert each join key has the same element type in both schemas.
type family
    AssertKeyTypesMatch
        (keys :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertKeyTypesMatch '[] left right = ()
    AssertKeyTypesMatch (k ': ks) left right =
        ( KeyTypeMatchHelper k (Lookup k left) (Lookup k right)
        , AssertKeyTypesMatch ks left right
        )

type family
    KeyTypeMatchHelper (k :: Symbol) (l :: Type) (r :: Type) ::
        Constraint
    where
    KeyTypeMatchHelper k a a = ()
    KeyTypeMatchHelper k (Maybe a) a = ()
    KeyTypeMatchHelper k a (Maybe a) = ()
    KeyTypeMatchHelper k l r =
        TypeError
            ( 'Text "Join key '"
                ':<>: 'Text k
                ':<>: 'Text "' has type "
                ':<>: 'ShowType l
                ':<>: 'Text " in the left table but "
                ':<>: 'ShowType r
                ':<>: 'Text " in the right table"
            )

type family
    AssertDisjoint (left :: [(Symbol, Type)]) (right :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertDisjoint left right =
        AssertDisjointHelper (SharedNames left right) left right

type family
    AssertDisjointHelper
        (shared :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertDisjointHelper '[] left right = ()
    AssertDisjointHelper (n ': ns) left right =
        TypeError
            ( 'Text "Cannot horizontally merge: column '"
                ':<>: 'Text n
                ':<>: 'Text "' appears in both schemas"
            )

type family
    AssertAllColumnsHaveType
        (names :: [Symbol])
        (a :: Type)
        (cols :: [(Symbol, Type)]) ::
        Constraint
    where
    AssertAllColumnsHaveType '[] a cols = ()
    AssertAllColumnsHaveType (n ': ns) a cols =
        ( Lookup n cols ~ a
        , AssertPresent n cols
        , AssertAllColumnsHaveType ns a cols
        )

-- | Is @a@ a real, unboxed numeric type?
type family IsRealType (a :: Type) :: Bool where
    IsRealType Int = 'True
    IsRealType Int8 = 'True
    IsRealType Int16 = 'True
    IsRealType Int32 = 'True
    IsRealType Int64 = 'True
    IsRealType Word = 'True
    IsRealType Word8 = 'True
    IsRealType Word16 = 'True
    IsRealType Word32 = 'True
    IsRealType Word64 = 'True
    IsRealType Double = 'True
    IsRealType Float = 'True
    IsRealType _ = 'False

-- | Emit a readable compile error when a column is not a real-number type.
type family AssertRealColumn (fn :: Symbol) (name :: Symbol) (a :: Type) :: Constraint where
    AssertRealColumn fn name a = AssertRealColumnGo fn name a (IsRealType a)

type family
    AssertRealColumnGo (fn :: Symbol) (name :: Symbol) (a :: Type) (isReal :: Bool) ::
        Constraint
    where
    AssertRealColumnGo fn name a 'True = ()
    AssertRealColumnGo fn name a 'False =
        TypeError
            ( 'Text fn
                ':<>: 'Text ": expected a real number column for '"
                ':<>: 'Text name
                ':<>: 'Text "' but instead you gave "
                ':<>: 'ShowType a
            )

-- | Constraint that every column in the schema is a real unboxed type.
type family AllColumnsReal (fn :: Symbol) (cols :: [(Symbol, Type)]) :: Constraint where
    AllColumnsReal fn '[] = ()
    AllColumnsReal fn ('(n, a) ': rest) =
        (AssertRealColumn fn n a, Real a, VU.Unbox a, AllColumnsReal fn rest)

-- TODO: mchavinda - we can generalist to AllX
type family AllDouble (cols :: [(Symbol, Type)]) :: Constraint where
    AllDouble '[] = ()
    AllDouble ('(n, Double) ': rest) = AllDouble rest
    AllDouble ('(n, a) ': rest) =
        TypeError
            ( 'Text "Column '"
                ':<>: 'Text n
                ':<>: 'Text "' must be Double for this model, but is "
                ':<>: 'ShowType a
                ':$$: 'Text "Convert it (toDouble) or drop it before fitting."
            )

-- | Strip 'Maybe' from all columns; used by 'filterAllJust'.
type family StripAllMaybe (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    StripAllMaybe '[] = '[]
    StripAllMaybe ('(n, Maybe a) ': rest) = '(n, a) ': StripAllMaybe rest
    StripAllMaybe ('(n, a) ': rest) = '(n, a) ': StripAllMaybe rest

-- | Strip 'Maybe' from a single named column; used by 'filterJust'.
type family StripMaybeAt (name :: Symbol) (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    StripMaybeAt name cols = StripMaybeAtGo name cols cols

type family
    StripMaybeAtGo
        (name :: Symbol)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    StripMaybeAtGo name ('(name, Maybe a) ': rest) _ = '(name, a) ': rest
    StripMaybeAtGo name ('(name, a) ': rest) _ = '(name, a) ': rest
    StripMaybeAtGo name (col ': rest) allCols =
        col ': StripMaybeAtGo name rest allCols
    StripMaybeAtGo name '[] allCols =
        TypeError (ColumnNotFoundMessage name allCols)

-- | Extract column names that appear in both schemas.
type family SharedNames (left :: [(Symbol, Type)]) (right :: [(Symbol, Type)]) :: [Symbol] where
    SharedNames '[] right = '[]
    SharedNames ('(n, _) ': rest) right =
        SharedNamesHelper (HasName n right) n rest right

type family
    SharedNamesHelper
        (found :: Bool)
        (n :: Symbol)
        (rest :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        [Symbol]
    where
    SharedNamesHelper 'True n rest right = n ': SharedNames rest right
    SharedNamesHelper 'False n rest right = SharedNames rest right

-- | Columns from @left@ whose names do NOT appear in @right@.
type family
    UniqueLeft (left :: [(Symbol, Type)]) (rightNames :: [Symbol]) ::
        [(Symbol, Type)]
    where
    UniqueLeft '[] _ = '[]
    UniqueLeft ('(n, a) ': rest) rn =
        UniqueLeftHelper (IsElem n rn) n a rest rn

type family
    UniqueLeftHelper
        (found :: Bool)
        (n :: Symbol)
        (a :: Type)
        (rest :: [(Symbol, Type)])
        (rn :: [Symbol]) ::
        [(Symbol, Type)]
    where
    UniqueLeftHelper 'True n a rest rn = UniqueLeft rest rn
    UniqueLeftHelper 'False n a rest rn = '(n, a) ': UniqueLeft rest rn

type family ToMaybe (a :: Type) :: Type where
    ToMaybe (Maybe a) = Maybe a
    ToMaybe a = Maybe a

-- | Wrap column types in Maybe; idempotent on already-optional columns.
type family WrapMaybe (cols :: [(Symbol, Type)]) :: [(Symbol, Type)] where
    WrapMaybe '[] = '[]
    WrapMaybe ('(n, a) ': rest) = '(n, ToMaybe a) ': WrapMaybe rest

-- | Wrap selected columns in Maybe by name list.
type family
    WrapMaybeColumns (names :: [Symbol]) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    WrapMaybeColumns names '[] = '[]
    WrapMaybeColumns names ('(n, a) ': rest) =
        WrapMaybeColumnsHelper (IsElem n names) n a names rest

type family
    WrapMaybeColumnsHelper
        (found :: Bool)
        (n :: Symbol)
        (a :: Type)
        (names :: [Symbol])
        (rest :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    WrapMaybeColumnsHelper 'True n a names rest =
        '(n, ToMaybe a) ': WrapMaybeColumns names rest
    WrapMaybeColumnsHelper 'False n a names rest =
        '(n, a) ': WrapMaybeColumns names rest

-- | Columns in left whose names collide with right (excluding keys).
type family
    CollidingColumns
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)])
        (keys :: [Symbol]) ::
        [(Symbol, Type)]
    where
    CollidingColumns '[] _ _ = '[]
    CollidingColumns ('(n, a) ': rest) right keys =
        CollidingColumnsHelper1 (IsElem n keys) n a rest right keys

type family
    CollidingColumnsHelper1
        (isKey :: Bool)
        (n :: Symbol)
        (a :: Type)
        (rest :: [(Symbol, Type)])
        (right :: [(Symbol, Type)])
        (keys :: [Symbol]) ::
        [(Symbol, Type)]
    where
    CollidingColumnsHelper1 'True n a rest right keys =
        CollidingColumns rest right keys
    CollidingColumnsHelper1 'False n a rest right keys =
        CollidingColumnsHelper2 (HasName n right) n a rest right keys

type family
    CollidingColumnsHelper2
        (inRight :: Bool)
        (n :: Symbol)
        (a :: Type)
        (rest :: [(Symbol, Type)])
        (right :: [(Symbol, Type)])
        (keys :: [Symbol]) ::
        [(Symbol, Type)]
    where
    CollidingColumnsHelper2 'True n a rest right keys =
        '(n, These a (LookupOrError n right)) ': CollidingColumns rest right keys
    CollidingColumnsHelper2 'False n a rest right keys =
        CollidingColumns rest right keys

-- | Inner join result schema.
type family
    InnerJoinSchema
        (keys :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    InnerJoinSchema keys left right =
        Append
            (SubsetSchema keys left)
            ( Append
                (UniqueLeft left (Append keys (ColumnNames right)))
                ( Append
                    (UniqueLeft right (Append keys (ColumnNames left)))
                    (CollidingColumns left right keys)
                )
            )

-- | Left join result schema.
type family
    LeftJoinSchema
        (keys :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    LeftJoinSchema keys left right =
        Append
            (SubsetSchema keys left)
            ( Append
                (UniqueLeft left (Append keys (ColumnNames right)))
                ( Append
                    (WrapMaybe (UniqueLeft right (Append keys (ColumnNames left))))
                    (CollidingColumns left right keys)
                )
            )

-- | Right join result schema.
type family
    RightJoinSchema
        (keys :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    RightJoinSchema keys left right =
        Append
            (SubsetSchema keys right)
            ( Append
                (WrapMaybe (UniqueLeft left (Append keys (ColumnNames right))))
                ( Append
                    (UniqueLeft right (Append keys (ColumnNames left)))
                    (CollidingColumns left right keys)
                )
            )

-- | Full outer join result schema.
type family
    FullOuterJoinSchema
        (keys :: [Symbol])
        (left :: [(Symbol, Type)])
        (right :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    FullOuterJoinSchema keys left right =
        Append
            (WrapMaybe (SubsetSchema keys left))
            ( Append
                (WrapMaybe (UniqueLeft left (Append keys (ColumnNames right))))
                ( Append
                    (WrapMaybe (UniqueLeft right (Append keys (ColumnNames left))))
                    (CollidingColumns left right keys)
                )
            )

-- | Extract Column entries from a schema whose names appear in @keys@.
type family
    GroupKeyColumns (keys :: [Symbol]) (cols :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    GroupKeyColumns keys '[] = '[]
    GroupKeyColumns keys ('(n, a) ': rest) =
        GroupKeyColumnsHelper (IsElem n keys) n a keys rest

type family
    GroupKeyColumnsHelper
        (found :: Bool)
        (n :: Symbol)
        (a :: Type)
        (keys :: [Symbol])
        (rest :: [(Symbol, Type)]) ::
        [(Symbol, Type)]
    where
    GroupKeyColumnsHelper 'True n a keys rest =
        '(n, a) ': GroupKeyColumns keys rest
    GroupKeyColumnsHelper 'False n a keys rest = GroupKeyColumns keys rest

-- | Provides runtime evidence of a schema: a list of (name, TypeRep) pairs.
class KnownSchema (cols :: [(Symbol, Type)]) where
    schemaEvidence :: [(T.Text, SomeTypeRep)]

instance KnownSchema '[] where
    schemaEvidence = []

instance
    (KnownSymbol name, Typeable a, Columnable a, KnownSchema rest) =>
    KnownSchema ('(name, a) ': rest)
    where
    schemaEvidence =
        (T.pack (symbolVal (Proxy @name)), someTypeRep (Proxy @a))
            : schemaEvidence @rest

-- | The column names a schema declares, in schema order.
schemaColumnNames :: forall cols. (KnownSchema cols) => [T.Text]
schemaColumnNames = map fst (schemaEvidence @cols)

-- | A class giving a list of 'Text' values for a type-level list of Symbols.
class AllKnownSymbol (names :: [Symbol]) where
    symbolVals :: [T.Text]

instance AllKnownSymbol '[] where
    symbolVals = []

instance (KnownSymbol n, AllKnownSymbol ns) => AllKnownSymbol (n ': ns) where
    symbolVals = T.pack (symbolVal (Proxy @n)) : symbolVals @ns

-- * Type-level Levenshtein edit distance & closest-column suggestions

-- | Format a missing-column error with a closest-column suggestion.
type family
    ColumnNotFoundMessage
        (name :: Symbol)
        (cols :: [(Symbol, Type)]) ::
        ErrorMessage
    where
    ColumnNotFoundMessage name cols =
        WithColumnSuggestion
            ('Text "Column '" ':<>: 'Text name ':<>: 'Text "' not found in schema")
            (GuessColumnName name cols)

type family
    WithColumnSuggestion
        (base :: ErrorMessage)
        (suggestion :: Maybe Symbol) ::
        ErrorMessage
    where
    WithColumnSuggestion base 'Nothing = base
    WithColumnSuggestion base ('Just guessed) =
        base ':$$: ('Text "Did you mean '" ':<>: 'Text guessed ':<>: 'Text "'?")

-- | Closest column name in @cols@ by Levenshtein distance (ties alphabetical).
type family GuessColumnName (target :: Symbol) (cols :: [(Symbol, Type)]) :: Maybe Symbol where
    GuessColumnName _ '[] = 'Nothing
    GuessColumnName target cols =
        'Just (GuessColumnNameStart (SymbolToChars target) cols)

type family
    GuessColumnNameStart (targetChars :: [Char]) (cols :: [(Symbol, Type)]) ::
        Symbol
    where
    GuessColumnNameStart targetChars ('(c, _) ': rest) =
        GuessColumnNameGo
            targetChars
            c
            (EditDistanceChars targetChars (SymbolToChars c))
            rest

type family
    GuessColumnNameGo
        (targetChars :: [Char])
        (bestName :: Symbol)
        (bestDist :: Nat)
        (rest :: [(Symbol, Type)]) ::
        Symbol
    where
    GuessColumnNameGo _ bestName _ '[] = bestName
    GuessColumnNameGo targetChars bestName bestDist ('(c, _) ': rest) =
        GuessColumnNamePick
            targetChars
            bestName
            bestDist
            c
            (EditDistanceChars targetChars (SymbolToChars c))
            rest

type family
    GuessColumnNamePick
        (targetChars :: [Char])
        (bestName :: Symbol)
        (bestDist :: Nat)
        (candName :: Symbol)
        (candDist :: Nat)
        (rest :: [(Symbol, Type)]) ::
        Symbol
    where
    GuessColumnNamePick targetChars bestName bestDist candName candDist rest =
        GuessColumnNameCmp
            (CmpNat candDist bestDist)
            targetChars
            bestName
            bestDist
            candName
            candDist
            rest

type family
    GuessColumnNameCmp
        (ord :: Ordering)
        (targetChars :: [Char])
        (bestName :: Symbol)
        (bestDist :: Nat)
        (candName :: Symbol)
        (candDist :: Nat)
        (rest :: [(Symbol, Type)]) ::
        Symbol
    where
    GuessColumnNameCmp 'LT targetChars _ _ candName candDist rest =
        GuessColumnNameGo targetChars candName candDist rest
    GuessColumnNameCmp 'GT targetChars bestName bestDist _ _ rest =
        GuessColumnNameGo targetChars bestName bestDist rest
    GuessColumnNameCmp 'EQ targetChars bestName bestDist candName candDist rest =
        GuessColumnNameTie
            (CmpSymbol candName bestName)
            targetChars
            bestName
            bestDist
            candName
            candDist
            rest

type family
    GuessColumnNameTie
        (ord :: Ordering)
        (targetChars :: [Char])
        (bestName :: Symbol)
        (bestDist :: Nat)
        (candName :: Symbol)
        (candDist :: Nat)
        (rest :: [(Symbol, Type)]) ::
        Symbol
    where
    GuessColumnNameTie 'LT targetChars _ _ candName candDist rest =
        GuessColumnNameGo targetChars candName candDist rest
    GuessColumnNameTie _ targetChars bestName bestDist _ _ rest =
        GuessColumnNameGo targetChars bestName bestDist rest

-- | Type-level minimum of two 'Nat's.
type family MinNat (a :: Nat) (b :: Nat) :: Nat where
    MinNat a b = MinNatGo (CmpNat a b) a b

type family MinNatGo (ord :: Ordering) (a :: Nat) (b :: Nat) :: Nat where
    MinNatGo 'GT a b = b
    MinNatGo _ a b = a

-- | Initial DP row @[n, n+1, ..., n + length ys]@ for Wagner-Fischer.
type family InitRow (n :: Nat) (ys :: [Char]) :: [Nat] where
    InitRow n '[] = '[n]
    InitRow n (_ ': ys) = n ': InitRow (n + 1) ys

-- | Last element of a non-empty type-level list of 'Nat's.
type family LastNat (xs :: [Nat]) :: Nat where
    LastNat '[x] = x
    LastNat (_ ': xs) = LastNat xs

-- | Compute one Wagner-Fischer DP row for character @x@ against @ys@.
type family
    EditDistanceRow
        (x :: Char)
        (ys :: [Char])
        (diag :: Nat)
        (left :: Nat)
        (prev :: [Nat]) ::
        [Nat]
    where
    EditDistanceRow _ '[] _ _ _ = '[]
    EditDistanceRow x (y ': ys) diag left (up ': restPrev) =
        EditDistanceCell (CmpChar x y) x ys diag left up restPrev

type family
    EditDistanceCell
        (eq :: Ordering)
        (x :: Char)
        (ys :: [Char])
        (diag :: Nat)
        (left :: Nat)
        (up :: Nat)
        (restPrev :: [Nat]) ::
        [Nat]
    where
    EditDistanceCell 'EQ x ys diag _ up restPrev =
        diag ': EditDistanceRow x ys up diag restPrev
    EditDistanceCell _ x ys diag left up restPrev =
        EditDistanceStep x ys (1 + MinNat diag (MinNat left up)) up restPrev

-- | Bind @cur@ once so it is not recomputed as both head and @left@.
type family
    EditDistanceStep
        (x :: Char)
        (ys :: [Char])
        (cur :: Nat)
        (up :: Nat)
        (restPrev :: [Nat]) ::
        [Nat]
    where
    EditDistanceStep x ys cur up restPrev =
        cur ': EditDistanceRow x ys up cur restPrev

-- | Run Wagner-Fischer DP across all characters of @xs@.
type family EditDistanceRows (xs :: [Char]) (ys :: [Char]) (prev :: [Nat]) :: Nat where
    EditDistanceRows '[] _ prev = LastNat prev
    EditDistanceRows (x ': xs) ys (p ': ps) =
        EditDistanceRows xs ys ((p + 1) ': EditDistanceRow x ys p (p + 1) ps)

-- | Levenshtein edit distance between two type-level lists of 'Char's.
type family EditDistanceChars (xs :: [Char]) (ys :: [Char]) :: Nat where
    EditDistanceChars xs ys = EditDistanceRows xs ys (InitRow 0 ys)
