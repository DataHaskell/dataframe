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
    SafeLookup,
    HasName,
    RemoveColumn,
    Impute,
    SetColumnType,
    SetColumnTypes,
    SubsetSchema,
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
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.TypeLits
import Type.Reflection (SomeTypeRep, Typeable, someTypeRep)

import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Column.Types (These)

-- | Look up the element type of a column by name.
type family Lookup (name :: Symbol) (cols :: [(Symbol, Type)]) :: Type where
    Lookup name cols = LookupGo name cols cols

type family
    LookupGo
        (name :: Symbol)
        (remaining :: [(Symbol, Type)])
        (allCols :: [(Symbol, Type)]) ::
        Type
    where
    LookupGo name ('(name, a) ': _) _ = a
    LookupGo name (_ ': rest) allCols = LookupGo name rest allCols
    LookupGo name '[] allCols =
        TypeError (ColumnNotFoundMessage name allCols)

-- | Like 'Lookup' but falls back to 'Int' instead of a 'TypeError'.
type family SafeLookup (name :: Symbol) (cols :: [(Symbol, Type)]) :: Type where
    SafeLookup name ('(name, a) ': _) = a
    SafeLookup name (_ ': rest) = SafeLookup name rest
    SafeLookup name '[] = Int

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
    SubsetSchema (n ': ns) cols = '(n, Lookup n cols) ': SubsetSchema ns cols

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
                ':<>: 'Text "' already exists in schema. "
                ':<>: 'Text "Use replaceColumn to overwrite."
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
        ( KeyTypeMatchHelper k (SafeLookup k left) (SafeLookup k right)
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
        ( SafeLookup n cols ~ a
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
        '(n, These a (Lookup n right)) ': CollidingColumns rest right keys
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

-- ---------------------------------------------------------------------------
-- Type-level Levenshtein edit distance & closest-column suggestions
-- ---------------------------------------------------------------------------

{- | Format a missing-column error message with a closest-column suggestion
  when the schema is non-empty.
-}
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

{- | Find the column name in @cols@ with the smallest Levenshtein edit distance
  to @target@ (breaking ties lexicographically, matching
  'DataFrame.Errors.guessColumnName').
-}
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

-- | Convert a type-level 'Symbol' into a type-level list of 'Char's.
type family SymbolToChars (s :: Symbol) :: [Char] where
    SymbolToChars s = SymbolToCharsGo (UnconsSymbol s)

type family SymbolToCharsGo (m :: Maybe (Char, Symbol)) :: [Char] where
    SymbolToCharsGo 'Nothing = '[]
    SymbolToCharsGo ('Just '(c, rest)) = c ': SymbolToChars rest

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
