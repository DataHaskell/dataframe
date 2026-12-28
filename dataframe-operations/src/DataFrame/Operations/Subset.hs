{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE ConstraintKinds #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Operations.Subset (
    -- * Row slicing
    take,
    takeLast,
    drop,
    dropLast,
    range,
    cube,
    selectRows,

    -- * Filtering
    filter,
    filterBy,
    filterJust,
    filterNothing,
    filterAllJust,
    filterAllNothing,

    -- * Column selection
    select,
    selectBy,
    exclude,
    SelectionCriteria,
    byName,
    byProperty,
    byNameProperty,
    byNameRange,
    byIndexRange,

    -- * Sampling & splitting
    SplittableGen,
    sample,
    randomSplit,
    kFolds,
    stratifiedSample,
    stratifiedSplit,

    -- * Label helpers (exported for satellite packages)
    rowsAtIndices,
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Unboxed as VU
import qualified Prelude

import Control.Exception (throw)
import Data.Function ((&))
import Data.Maybe (
    fromJust,
    fromMaybe,
    isJust,
    isNothing,
 )
import Data.Type.Equality (TestEquality (..))
import DataFrame.Errors (
    DataFrameException (..),
    TypeErrorContext (..),
 )
import DataFrame.Expression.Operators (
    col,
    name,
    (.<.),
    (.<=.),
    (.>.),
    (.>=.),
 )
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    TypedColumn (TColumn),
    columnToTextVec,
    findIndices,
    gatherColumnsPar,
    hasMissing,
    maskIndices,
    mkRandom,
    sliceColumn,
    takeColumn,
    takeLastColumn,
    viewBitColumn,
 )
import DataFrame.Internal.Column.Bits (
    BitSlice (..),
    ValidityMask (..),
    testBitSlice,
 )
import DataFrame.Internal.Column.Logical (LogicalType (..))
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
    dataframeDimensions,
    empty,
    getColumn,
    insertColumn,
    unsafeGetColumn,
 )
import DataFrame.Internal.Expression (Expr (Col, Lit), normalize)
import DataFrame.Internal.Interpreter (Ctx (..), eval, interpret, materialize)
import DataFrame.Operations.Core ()
import DataFrame.Operations.Transformations (apply)
import System.Random (RandomGen)
import qualified System.Random as R
import Type.Reflection (
    eqTypeRep,
    typeRep,
    pattern App,
    type (:~:) (Refl),
    type (:~~:) (HRefl),
 )
import Prelude hiding (drop, filter, take)

#if MIN_VERSION_random(1,3,0)
type SplittableGen g = (R.SplitGen g, RandomGen g)

splitForStratified :: SplittableGen g => g -> (g, g)
splitForStratified = R.splitGen
#else
type SplittableGen g = RandomGen g

splitForStratified :: SplittableGen g => g -> (g, g)
splitForStratified = R.split
#endif

-- | O(k * n) Take the first n rows of a DataFrame.
take :: Int -> DataFrame -> DataFrame
take n d = d{columns = V.map (takeColumn n') (columns d), dataframeDimensions = (n', c)}
  where
    (r, c) = dataframeDimensions d
    n' = clip n 0 r

-- | O(k * n) Take the last n rows of a DataFrame.
takeLast :: Int -> DataFrame -> DataFrame
takeLast n d =
    d
        { columns = V.map (takeLastColumn n') (columns d)
        , dataframeDimensions = (n', c)
        }
  where
    (r, c) = dataframeDimensions d
    n' = clip n 0 r

-- | O(k * n) Drop the first n rows of a DataFrame.
drop :: Int -> DataFrame -> DataFrame
drop n d =
    d
        { columns = V.map (sliceColumn n' (max (r - n') 0)) (columns d)
        , dataframeDimensions = (max (r - n') 0, c)
        }
  where
    (r, c) = dataframeDimensions d
    n' = clip n 0 r

-- | O(k * n) Drop the last n rows of a DataFrame.
dropLast :: Int -> DataFrame -> DataFrame
dropLast n d =
    d{columns = V.map (sliceColumn 0 n') (columns d), dataframeDimensions = (n', c)}
  where
    (r, c) = dataframeDimensions d
    n' = clip (r - n) 0 r

-- | O(k * n) Take a range of rows of a DataFrame.
range :: (Int, Int) -> DataFrame -> DataFrame
range (start, end) d =
    d
        { columns = V.map (sliceColumn start' n') (columns d)
        , dataframeDimensions = (n', c)
        }
  where
    (r, c) = dataframeDimensions d
    start' = clip start 0 r
    -- Clamp both endpoints first: an unclamped very negative end wraps.
    end' = clip end start' r
    n' = end' - start'

clip :: Int -> Int -> Int -> Int
clip n left right = min right $ max n left

-- | O(n * k) Keep rows whose value of the expression satisfies the predicate.
filterBy ::
    forall a.
    (Columnable a) =>
    -- | Filter condition
    (a -> Bool) ->
    -- | Column to filter by
    Expr a ->
    -- | Dataframe to filter
    DataFrame ->
    DataFrame
filterBy condition e@(Col filterColumnName) df = case getColumn filterColumnName df of
    Nothing ->
        throw $
            ColumnsNotFoundException
                [filterColumnName]
                "filterBy"
                (M.keys $ columnIndices df)
    Just col -> case findIndices @a condition col of
        Right ixs ->
            df
                { columns = gatherColumnsPar ixs (columns df)
                , dataframeDimensions = (VU.length ixs, snd (dataframeDimensions df))
                }
        Left (TypeMismatchException ctx) ->
            throw $
                TypeMismatchException
                    ctx
                        { errorColumnName = Just (T.unpack filterColumnName)
                        , callingFunctionName = Just "filterBy"
                        }
        Left err -> throw err
filterBy condition expr df =
    let
        (TColumn col') = case interpret @a df (normalize expr) of
            Left e -> throw e
            Right c -> c
        indexes = case findIndices condition col' of
            Right ixs -> ixs
            Left e -> throw e
        c' = snd $ dataframeDimensions df
     in
        df
            { columns = gatherColumnsPar indexes (columns df)
            , dataframeDimensions = (VU.length indexes, c')
            }

-- | O(k) Filter the dataframe with a boolean expression.
filter :: Expr Bool -> DataFrame -> DataFrame
filter expr df =
    let
        (TColumn col') = case interpret @Bool df (normalize expr) of
            Left e -> throw e
            Right c -> c
        indexes = case viewBitColumn col' of
            Just (AllValid, bs) -> maskIndices (VU.generate (bitLength bs) (testBitSlice bs))
            _ -> case findIndices id col' of
                Right ixs -> ixs
                Left e -> throw e
        c' = snd $ dataframeDimensions df
     in
        df
            { columns = gatherColumnsPar indexes (columns df)
            , dataframeDimensions = (VU.length indexes, c')
            }

-- | O(k) Remove all rows with Nothing in a given column.
filterJust :: T.Text -> DataFrame -> DataFrame
filterJust colName df = case getColumn colName df of
    Nothing ->
        throw $
            ColumnsNotFoundException [colName] "filterJust" (M.keys $ columnIndices df)
    Just column | hasMissing column -> case column of
        Column (LNullable (_ :: LogicalType a)) _ ->
            filterBy isJust (Col @(Maybe a) colName) df & apply @(Maybe a) fromJust colName
        _ -> df
    Just _ -> df

-- | O(k) Return all rows with Nothing in a given column.
filterNothing :: T.Text -> DataFrame -> DataFrame
filterNothing colName df = case getColumn colName df of
    Nothing ->
        throw $
            ColumnsNotFoundException [colName] "filterNothing" (M.keys $ columnIndices df)
    Just column | hasMissing column -> case column of
        Column (LNullable (_ :: LogicalType a)) _ -> filterBy isNothing (Col @(Maybe a) colName) df
        _ -> df
    _ -> df

-- | O(n * k) Remove all rows with Nothing from the dataframe.
filterAllJust :: DataFrame -> DataFrame
filterAllJust df = foldr filterJust df (columnNames df)

-- | O(n * k) Keep any row with a null value.
filterAllNothing :: DataFrame -> DataFrame
filterAllNothing df = foldr filterNothing df (columnNames df)

-- | O(k) Cut the dataframe to a cube of size (length, width).
cube :: (Int, Int) -> DataFrame -> DataFrame
cube (len, width) = take len . selectBy [ColumnIndexRange (0, width - 1)]

-- | O(n) Select a number of columns in a given dataframe.
select ::
    [T.Text] ->
    DataFrame ->
    DataFrame
select cs df
    | L.null cs = empty
    | any (`notElem` columnNames df) cs =
        throw $
            ColumnsNotFoundException
                (cs L.\\ columnNames df)
                "select"
                (columnNames df)
    | otherwise = L.foldl' addKeyValue empty cs
  where
    addKeyValue d k = fromMaybe df $ do
        col' <- getColumn k df
        pure $ insertColumn k col' d

data SelectionCriteria
    = ColumnProperty (Column -> Bool)
    | ColumnNameProperty (T.Text -> Bool)
    | ColumnTextRange (T.Text, T.Text)
    | ColumnIndexRange (Int, Int)
    | ColumnName T.Text

-- | Criteria for selecting a column by name.
byName :: T.Text -> SelectionCriteria
byName = ColumnName

-- | Criteria for selecting columns whose property satisfies a predicate.
byProperty :: (Column -> Bool) -> SelectionCriteria
byProperty = ColumnProperty

-- | Criteria for selecting columns whose name satisfies a predicate.
byNameProperty :: (T.Text -> Bool) -> SelectionCriteria
byNameProperty = ColumnNameProperty

-- | Criteria for selecting columns whose names are in a lexicographic range.
byNameRange :: (T.Text, T.Text) -> SelectionCriteria
byNameRange = ColumnTextRange

-- | Criteria for selecting columns whose indices are in an inclusive range.
byIndexRange :: (Int, Int) -> SelectionCriteria
byIndexRange = ColumnIndexRange

-- | O(n) select columns by column predicate name.
selectBy :: [SelectionCriteria] -> DataFrame -> DataFrame
selectBy xs df = select finalSelection df
  where
    finalSelection = Prelude.filter (`S.member` columnsWithProperties) (columnNames df)
    columnsWithProperties = S.fromList (L.foldl' columnWithProperty [] xs)
    columnWithProperty acc (ColumnName colName) = acc ++ [colName]
    columnWithProperty acc (ColumnNameProperty f) = acc ++ L.filter f (columnNames df)
    columnWithProperty acc (ColumnTextRange (from, to)) =
        acc
            ++ reverse
                (Prelude.dropWhile (to /=) $ reverse $ dropWhile (from /=) (columnNames df))
    columnWithProperty acc (ColumnIndexRange (from, to)) = acc ++ Prelude.take (to - from + 1) (Prelude.drop from (columnNames df))
    columnWithProperty acc (ColumnProperty f) =
        acc
            ++ map fst (L.filter (\(_k, v) -> v `elem` ixs) (M.toAscList (columnIndices df)))
      where
        ixs = V.ifoldl' (\acc' i c -> if f c then i : acc' else acc') [] (columns df)

-- | O(k * n) Select rows by index.
selectRows :: [Int] -> DataFrame -> DataFrame
selectRows ixs = rowsAtIndices (VU.fromList ixs)

-- | O(n) Inverse of select.
exclude ::
    [T.Text] ->
    DataFrame ->
    DataFrame
exclude cs df =
    let keysToKeep = columnNames df L.\\ cs
     in select keysToKeep df

-- | Sample a dataframe; the fraction must be between 0 and 1 inclusive.
sample :: (RandomGen g) => g -> Double -> DataFrame -> DataFrame
sample pureGen p df =
    let
        rand = mkRandom pureGen (fst (dataframeDimensions df)) (0 :: Double) 1
        cRand = col @Double "__rand__"
     in
        df
            & insertColumn (name cRand) rand
            & filter (cRand .>=. Lit (1 - p))
            & exclude [name cRand]

-- | Split a dataset in two: a sample of fraction p and the remainder.
randomSplit ::
    (RandomGen g) => g -> Double -> DataFrame -> (DataFrame, DataFrame)
randomSplit pureGen p df =
    let
        rand = mkRandom pureGen (fst (dataframeDimensions df)) (0 :: Double) 1
        cRand = col @Double "__rand__"
        withRand = df & insertColumn (name cRand) rand
     in
        ( withRand
            & filter (cRand .<=. Lit p)
            & exclude [name cRand]
        , withRand
            & filter
                (cRand .>. Lit p)
            & exclude [name cRand]
        )

-- | Create n folds of a dataframe.
kFolds :: (RandomGen g) => g -> Int -> DataFrame -> [DataFrame]
kFolds pureGen folds df =
    let
        rand = mkRandom pureGen (fst (dataframeDimensions df)) (0 :: Double) 1
        cRand = col @Double "__rand__"
        withRand = df & insertColumn (name cRand) rand
        partitionSize = 1 / fromIntegral folds
        singleFold n d =
            d & filter (cRand .>=. Lit (fromIntegral n * partitionSize))
        go (-1) _ = []
        go n d =
            let
                d' = singleFold n d
                d'' = d & filter (cRand .<. Lit (fromIntegral n * partitionSize))
             in
                d' : go (n - 1) d''
     in
        map (exclude [name cRand]) (go (folds - 1) withRand)

-- | Build a map from stringified label to row indices.
groupByIndices :: Column -> M.Map T.Text (VU.Vector Int)
groupByIndices col' =
    let textVec = columnToTextVec col'
        (grouped, _) =
            V.foldl'
                (\(!m, !i) key -> (M.insertWith (++) key [i] m, i + 1))
                (M.empty, 0)
                textVec
     in M.map (VU.fromList . L.reverse) grouped

-- | Select rows at the given indices from all columns.
rowsAtIndices :: VU.Vector Int -> DataFrame -> DataFrame
rowsAtIndices ixs df =
    df
        { columns = gatherColumnsPar ixs (columns df)
        , dataframeDimensions = (VU.length ixs, snd (dataframeDimensions df))
        }

-- | Sample a dataframe, preserving per-stratum proportions.
stratifiedSample ::
    forall a g.
    (SplittableGen g, Columnable a) =>
    g -> Double -> Expr a -> DataFrame -> DataFrame
stratifiedSample gen p strataCol df =
    let col' = case strataCol of
            Col colName -> unsafeGetColumn colName df
            _ -> either throw id $ do
                v <- eval (FlatCtx df) strataCol
                pure $ materialize @a (fst (dataframeDimensions df)) v
        groups = M.elems (groupByIndices col')
        go _ [] = mempty
        go g (ixs : rest) =
            let stratum = rowsAtIndices ixs df
                (g1, g2) = splitForStratified g
             in sample g1 p stratum <> go g2 rest
     in go gen groups

-- | Split a dataframe into two, preserving per-stratum proportions.
stratifiedSplit ::
    forall a g.
    (SplittableGen g, Columnable a) =>
    g -> Double -> Expr a -> DataFrame -> (DataFrame, DataFrame)
stratifiedSplit gen p strataCol df =
    let col' = case strataCol of
            Col colName -> unsafeGetColumn colName df
            _ -> either throw id $ do
                v <- eval (FlatCtx df) strataCol
                pure $ materialize @a (fst (dataframeDimensions df)) v
        groups = M.elems (groupByIndices col')
        go _ [] = (mempty, mempty)
        go g (ixs : rest) =
            let stratum = rowsAtIndices ixs df
                (g1, g2) = splitForStratified g
                (tr, va) = randomSplit g1 p stratum
                (trAcc, vaAcc) = go g2 rest
             in (tr <> trAcc, va <> vaAcc)
     in go gen groups
