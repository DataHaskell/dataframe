{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}

-- | Typed column transformations that track schema changes in the types.
module DataFrame.Typed.Apply (
    apply,
    applyInt,
    applyDouble,
    applyMany,
    applyWhere,
    applyAtIndex,
    safeApply,
    deriveWithExpr,
    insertWithDefault,
    insertVectorWithDefault,
    insertUnboxedVector,
    (|||),
) where

import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)

import DataFrame.Errors (DataFrameException)
import DataFrame.Internal.Column (Columnable)
import qualified DataFrame.Operations.Core as D
import qualified DataFrame.Operations.Merge as D
import qualified DataFrame.Operations.Transformations as D
import DataFrame.Typed.Freeze (unsafeFreeze)
import DataFrame.Typed.Schema (
    AllKnownSymbol,
    Append,
    AssertAbsent,
    AssertAllColumnsHaveType,
    AssertDisjoint,
    AssertPresent,
    SafeLookup,
    SetColumnType,
    SetColumnTypes,
    Snoc,
    symbolVals,
 )
import DataFrame.Typed.Types (TExpr (..), TypedDataFrame (..))

-- | Map a function over a column, rewriting its element type from @a@ to @b@.
apply ::
    forall name a b cols.
    ( KnownSymbol name
    , a ~ SafeLookup name cols
    , Columnable a
    , Columnable b
    , AssertPresent name cols
    ) =>
    (a -> b) ->
    TypedDataFrame cols ->
    TypedDataFrame (SetColumnType name b cols)
apply f (TDF df) = unsafeFreeze (D.apply f colName df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | 'apply' specialised to an @Int@ column.
applyInt ::
    forall name b cols.
    ( KnownSymbol name
    , Int ~ SafeLookup name cols
    , Columnable b
    , AssertPresent name cols
    ) =>
    (Int -> b) ->
    TypedDataFrame cols ->
    TypedDataFrame (SetColumnType name b cols)
applyInt = apply @name

-- | 'apply' specialised to a @Double@ column.
applyDouble ::
    forall name b cols.
    ( KnownSymbol name
    , Double ~ SafeLookup name cols
    , Columnable b
    , AssertPresent name cols
    ) =>
    (Double -> b) ->
    TypedDataFrame cols ->
    TypedDataFrame (SetColumnType name b cols)
applyDouble = apply @name

-- | Like 'apply' but returns the error instead of throwing.
safeApply ::
    forall name a b cols.
    ( KnownSymbol name
    , a ~ SafeLookup name cols
    , Columnable a
    , Columnable b
    , AssertPresent name cols
    ) =>
    (a -> b) ->
    TypedDataFrame cols ->
    Either DataFrameException (TypedDataFrame (SetColumnType name b cols))
safeApply f (TDF df) = fmap unsafeFreeze (D.safeApply f colName df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Map a function over several columns at once, rewriting their element types from @a@ to @b@.
applyMany ::
    forall (names :: [Symbol]) a b cols.
    ( AllKnownSymbol names
    , Columnable a
    , Columnable b
    , AssertAllColumnsHaveType names a cols
    ) =>
    (a -> b) ->
    TypedDataFrame cols ->
    TypedDataFrame (SetColumnTypes names b cols)
applyMany f (TDF df) = unsafeFreeze (D.applyMany f (symbolVals @names) df)

-- | Apply a function to a target column on rows passing a condition.
applyWhere ::
    forall filterName targetName a b cols.
    ( KnownSymbol filterName
    , KnownSymbol targetName
    , a ~ SafeLookup filterName cols
    , b ~ SafeLookup targetName cols
    , Columnable a
    , Columnable b
    , AssertPresent filterName cols
    , AssertPresent targetName cols
    ) =>
    (a -> Bool) ->
    (b -> b) ->
    TypedDataFrame cols ->
    TypedDataFrame cols
applyWhere cond f (TDF df) = TDF (D.applyWhere cond filterName f targetName df)
  where
    filterName = T.pack (symbolVal (Proxy @filterName))
    targetName = T.pack (symbolVal (Proxy @targetName))

-- | Apply a type-preserving function to a single row of a column.
applyAtIndex ::
    forall name a cols.
    ( KnownSymbol name
    , a ~ SafeLookup name cols
    , Columnable a
    , AssertPresent name cols
    ) =>
    Int ->
    (a -> a) ->
    TypedDataFrame cols ->
    TypedDataFrame cols
applyAtIndex i f (TDF df) = TDF (D.applyAtIndex i f colName df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Derive a new column and also return a typed reference to it.
deriveWithExpr ::
    forall name a cols.
    ( KnownSymbol name
    , Columnable a
    , AssertAbsent name cols
    ) =>
    TExpr cols a ->
    TypedDataFrame cols ->
    ( TExpr (Snoc cols '(name, a)) a
    , TypedDataFrame (Snoc cols '(name, a))
    )
deriveWithExpr (TExpr expr) (TDF df) =
    let (e', df') = D.deriveWithExpr colName expr df
     in (TExpr e', unsafeFreeze df')
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Insert a column from a 'Foldable', padding missing rows with a default.
insertWithDefault ::
    forall name a cols t.
    ( KnownSymbol name
    , Columnable a
    , Foldable t
    , AssertAbsent name cols
    ) =>
    a -> t a -> TypedDataFrame cols -> TypedDataFrame ('(name, a) ': cols)
insertWithDefault def xs (TDF df) =
    unsafeFreeze (D.insertWithDefault def colName xs df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Insert a boxed 'V.Vector', padding missing rows with a default.
insertVectorWithDefault ::
    forall name a cols.
    ( KnownSymbol name
    , Columnable a
    , AssertAbsent name cols
    ) =>
    a -> V.Vector a -> TypedDataFrame cols -> TypedDataFrame ('(name, a) ': cols)
insertVectorWithDefault def vec (TDF df) =
    unsafeFreeze (D.insertVectorWithDefault def colName vec df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Insert an unboxed 'VU.Vector' as a new column.
insertUnboxedVector ::
    forall name a cols.
    ( KnownSymbol name
    , Columnable a
    , VU.Unbox a
    , AssertAbsent name cols
    ) =>
    VU.Vector a -> TypedDataFrame cols -> TypedDataFrame ('(name, a) ': cols)
insertUnboxedVector vec (TDF df) =
    unsafeFreeze (D.insertUnboxedVector colName vec df)
  where
    colName = T.pack (symbolVal (Proxy @name))

-- | Horizontal merge: place two DataFrames with disjoint schemas side by side.
(|||) ::
    (AssertDisjoint left right) =>
    TypedDataFrame left ->
    TypedDataFrame right ->
    TypedDataFrame (Append left right)
(TDF a) ||| (TDF b) = unsafeFreeze (a D.||| b)
