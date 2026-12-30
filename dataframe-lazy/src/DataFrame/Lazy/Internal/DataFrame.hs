{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

module DataFrame.Lazy.Internal.DataFrame where

import qualified Data.List as L
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified DataFrame.Functions as DF
import DataFrame.IO.CSV (
    CsvBytesReader,
    CsvReader,
    decodeSeparatedStrict,
    readSeparated,
 )
import qualified DataFrame.IO.Parquet as Parquet
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import DataFrame.Internal.Expression.Operators.Nullable (BaseType)
import DataFrame.Lazy.Internal.Executor (execute)
import DataFrame.Lazy.Internal.LogicalPlan (
    BackendKey (..),
    ColumnEffect (..),
    DataSource (..),
    FrameFn (..),
    FrameFn2 (..),
    LogicalPlan (..),
    SetOpKind (..),
    SomeListExpr (..),
    SqlTableRef (..),
    WindowFrame (..),
    WindowFunc (..),
    WindowSpec (..),
    emptyWindowSpec,
    opaque,
 )
import qualified DataFrame.Lazy.Internal.Optimizer as Opt
import qualified DataFrame.Operations.Aggregation as Agg
import qualified DataFrame.Operations.Core as Core
import DataFrame.Operations.Join (JoinType (..))
import DataFrame.Operations.Permutation (SortOrder)
import qualified DataFrame.Operations.Permutation as Perm
import qualified DataFrame.Operations.Reshape as Reshape
import qualified DataFrame.Operations.SetOps as SetOps
import qualified DataFrame.Operations.Statistics as Stats
import DataFrame.Operations.Subset (SelectionCriteria, SplittableGen)
import qualified DataFrame.Operations.Subset as Sub
import DataFrame.Operations.Transformations (ImputeOp)
import qualified DataFrame.Operations.Transformations as Trans
import qualified DataFrame.Operations.Typing as Typing
import DataFrame.Schema (Schema, elements)
import System.Random (RandomGen)
import Prelude hiding (drop, filter, take)

-- | A lazy query: a 'LogicalPlan' whose execution waits for 'run'.
data LazyDataFrame = LazyDataFrame
    { plan :: LogicalPlan
    , batchSize :: Int
    }

instance Show LazyDataFrame where
    show ldf =
        "LazyDataFrame { batchSize = "
            <> (show (batchSize ldf) <> (", plan = " <> (show (plan ldf) <> " }")))

-- | Optimise and stream-execute the lazy query into a 'D.DataFrame'.
run :: LazyDataFrame -> IO D.DataFrame
run ldf = execute (Opt.optimize (batchSize ldf) (plan ldf))

-- | Lift an already-loaded eager 'D.DataFrame' into the lazy plan.
fromDataFrame :: D.DataFrame -> LazyDataFrame
fromDataFrame df = LazyDataFrame{plan = SourceDF df, batchSize = 1_000_000}

-- | The query with no rows and no columns.
empty :: LazyDataFrame
empty = fromDataFrame D.empty

-- | Attach an explicit 'Schema' hint to a scan node.
withScanSchema :: Schema -> LazyDataFrame -> LazyDataFrame
withScanSchema schema ldf = case plan ldf of
    Scan ds _ _ ->
        let cols = M.keys (elements schema)
            mProj = if null cols then Nothing else Just cols
            mSchema = if null cols then Nothing else Just schema
         in ldf{plan = Scan ds mProj mSchema}
    _ -> ldf

-- | Scan a remote table on the given typed 'BackendKey'.
scanTable :: (BackendKey b) => b -> SqlTableRef -> LazyDataFrame
scanTable backend ref =
    LazyDataFrame
        { plan = Scan (TableSource (toSomeBackend backend) ref) Nothing Nothing
        , batchSize = 65_536
        }

-- | Scan a CSV file with the default comma separator and strict reader.
scanCsv :: T.Text -> LazyDataFrame
scanCsv = scanCsvWith readSeparated

-- | Like 'scanCsv' but with an explicit 'CsvReader'.
scanCsvWith :: CsvReader -> T.Text -> LazyDataFrame
scanCsvWith reader path =
    LazyDataFrame
        { plan = Scan (CsvSource (T.unpack path) ',' reader) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Scan a CSV in bounded-memory windows with the default strict reader.
scanCsvStreaming :: T.Text -> LazyDataFrame
scanCsvStreaming = scanCsvStreamingBytesWith decodeSeparatedStrict

-- | Like 'scanCsvWith', but reads the file in bounded-memory windows.
scanCsvStreamingWith :: CsvReader -> T.Text -> LazyDataFrame
scanCsvStreamingWith reader path =
    LazyDataFrame
        { plan = Scan (CsvSourceStreaming (T.unpack path) ',' reader) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Stream a CSV in bounded-memory windows decoded by a 'CsvBytesReader'.
scanCsvStreamingBytesWith :: CsvBytesReader -> T.Text -> LazyDataFrame
scanCsvStreamingBytesWith reader path =
    LazyDataFrame
        { plan = Scan (CsvSourceStreamingBytes (T.unpack path) ',' reader) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Scan a character-separated file with the default strict reader.
scanSeparated :: Char -> T.Text -> LazyDataFrame
scanSeparated = scanSeparatedWith readSeparated

-- | Like 'scanSeparated' but with an explicit CSV reader.
scanSeparatedWith ::
    CsvReader -> Char -> T.Text -> LazyDataFrame
scanSeparatedWith reader sep path =
    LazyDataFrame
        { plan = Scan (CsvSource (T.unpack path) sep reader) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Scan a Parquet file, directory of files, or glob pattern.
scanParquet :: T.Text -> LazyDataFrame
scanParquet path =
    LazyDataFrame
        { plan = Scan (ParquetSource (T.unpack path)) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Scan Parquet using cached 'Parquet.FileMetadata' to skip the footer read.
scanParquetWithMetadata ::
    Parquet.FileMetadata -> Bool -> T.Text -> LazyDataFrame
scanParquetWithMetadata meta widen path =
    LazyDataFrame
        { plan =
            Scan (ParquetSourceWithMetadata (T.unpack path) meta widen) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Stream a Parquet file row-group-by-row-group in bounded memory.
scanParquetStreaming :: T.Text -> LazyDataFrame
scanParquetStreaming path =
    LazyDataFrame
        { plan =
            Scan (ParquetSourceStreaming (T.unpack path) Nothing False) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Stream Parquet row groups using cached 'Parquet.FileMetadata'.
scanParquetStreamingWithMetadata ::
    Parquet.FileMetadata -> Bool -> T.Text -> LazyDataFrame
scanParquetStreamingWithMetadata meta widen path =
    LazyDataFrame
        { plan =
            Scan (ParquetSourceStreaming (T.unpack path) (Just meta) widen) Nothing Nothing
        , batchSize = 1_000_000
        }

-- | Add a computed column (or overwrite an existing one).
derive ::
    (C.Columnable a) => T.Text -> E.Expr a -> LazyDataFrame -> LazyDataFrame
derive name expr ldf =
    ldf{plan = Derive name (E.SomeExpr expr) (plan ldf)}

-- | Retain only the listed columns.
select :: [T.Text] -> LazyDataFrame -> LazyDataFrame
select cols ldf = ldf{plan = Project cols (plan ldf)}

-- | Keep rows that satisfy the predicate.
filter :: E.Expr Bool -> LazyDataFrame -> LazyDataFrame
filter cond ldf = ldf{plan = Filter cond (plan ldf)}

-- | Join two lazy queries on key columns shared by name, like eager @join@.
join :: JoinType -> [T.Text] -> LazyDataFrame -> LazyDataFrame -> LazyDataFrame
join jt keys = joinOn jt [(k, k) | k <- keys]

-- | Join on @(leftKey, rightKey)@ pairs; the result keeps the left names.
joinOn ::
    JoinType ->
    [(T.Text, T.Text)] ->
    LazyDataFrame ->
    LazyDataFrame ->
    LazyDataFrame
joinOn jt keyPairs left right =
    LazyDataFrame
        { plan = Join jt keyPairs (plan left) (plan right)
        , batchSize = batchSize left
        }

-- | Inner join on the given key columns.
innerJoin :: [T.Text] -> LazyDataFrame -> LazyDataFrame -> LazyDataFrame
innerJoin = join INNER

-- | Left join, keeping every row of the left query.
leftJoin :: [T.Text] -> LazyDataFrame -> LazyDataFrame -> LazyDataFrame
leftJoin = join LEFT

-- | Right join, keeping every row of the right query.
rightJoin :: [T.Text] -> LazyDataFrame -> LazyDataFrame -> LazyDataFrame
rightJoin = join RIGHT

-- | Full outer join, keeping every row of both queries.
fullOuterJoin :: [T.Text] -> LazyDataFrame -> LazyDataFrame -> LazyDataFrame
fullOuterJoin = join FULL_OUTER

-- | A lazy query grouped by key columns, awaiting 'aggregate'.
data LazyGroupedDataFrame = LazyGroupedDataFrame [T.Text] LazyDataFrame
    deriving (Show)

-- | Group by key columns; finish with 'aggregate', as in the eager API.
groupBy :: [T.Text] -> LazyDataFrame -> LazyGroupedDataFrame
groupBy = LazyGroupedDataFrame

-- | Compute @[(outputName, aggregateExpr)]@ for each group.
aggregate :: [E.NamedExpr] -> LazyGroupedDataFrame -> LazyDataFrame
aggregate aggs (LazyGroupedDataFrame keys ldf) =
    ldf{plan = Aggregate keys aggs (plan ldf)}

-- | Compute global aggregations over the whole frame without grouping.
aggregateAll :: [E.NamedExpr] -> LazyDataFrame -> LazyDataFrame
aggregateAll aggs = collectApply "aggregateAll" opaque (Agg.aggregateAll aggs)

-- | Sort by the given orders, as the eager @sortBy@ does.
sortBy :: [SortOrder] -> LazyDataFrame -> LazyDataFrame
sortBy ords ldf = ldf{plan = Sort ords (plan ldf)}

-- | Apply an ordered window function, adding @outCol@ to the result.
window :: T.Text -> WindowFunc -> WindowSpec -> LazyDataFrame -> LazyDataFrame
window outCol wf spec ldf = ldf{plan = Window outCol wf spec (plan ldf)}

-- | Post-window filter (lowers to SQL @QUALIFY@ where supported).
qualify :: E.Expr Bool -> LazyDataFrame -> LazyDataFrame
qualify cond ldf = ldf{plan = Qualify cond (plan ldf)}

-- | Explode a list expression into rows bound to @outCol@ (SQL @UNNEST@).
unnestAs ::
    (C.Columnable a) => T.Text -> E.Expr [a] -> LazyDataFrame -> LazyDataFrame
unnestAs outCol expr ldf = ldf{plan = Unnest outCol (SomeListExpr expr) (plan ldf)}

-- * Window Smart Constructors (aligned with "DataFrame.Typed.Lazy")

-- | Empty window specification (single partition, original order).
windowSpec :: WindowSpec
windowSpec = emptyWindowSpec

-- | Set @PARTITION BY@ columns on a window specification.
partitionBy :: [T.Text] -> WindowSpec -> WindowSpec
partitionBy ks s = s{wsPartitionBy = ks}

-- | Set @ORDER BY@ keys on a window specification.
orderBy :: [SortOrder] -> WindowSpec -> WindowSpec
orderBy ords s = s{wsOrderBy = ords}

-- | Attach an explicit @ROWS@ or @RANGE@ window frame.
withFrame :: WindowFrame -> WindowSpec -> WindowSpec
withFrame fr s = s{wsFrame = Just fr}

wRowNumber :: WindowFunc
wRowNumber = WRowNumber

wRank :: WindowFunc
wRank = WRank

wDenseRank :: WindowFunc
wDenseRank = WDenseRank

wLag :: (C.Columnable a) => Int -> E.Expr a -> Maybe (E.Expr a) -> WindowFunc
wLag off e mDef = WLag off (E.SomeExpr e) (fmap E.SomeExpr mDef)

wLead :: (C.Columnable a) => Int -> E.Expr a -> Maybe (E.Expr a) -> WindowFunc
wLead off e mDef = WLead off (E.SomeExpr e) (fmap E.SomeExpr mDef)

wFirstValue :: (C.Columnable a) => E.Expr a -> WindowFunc
wFirstValue = WFirstValue . E.SomeExpr

wLastValue :: (C.Columnable a) => E.Expr a -> WindowFunc
wLastValue = WLastValue . E.SomeExpr

wAgg :: (C.Columnable a) => E.Expr a -> WindowFunc
wAgg = WAgg . E.SomeExpr

wSum :: (C.Columnable a, Num a) => E.Expr a -> WindowFunc
wSum = WAgg . E.SomeExpr . DF.sum

wCount :: (C.Columnable a) => E.Expr a -> WindowFunc
wCount = WAgg . E.SomeExpr . DF.count

wMin :: (C.Columnable a, Ord a) => E.Expr a -> WindowFunc
wMin = WAgg . E.SomeExpr . DF.minimum

wMax :: (C.Columnable a, Ord a) => E.Expr a -> WindowFunc
wMax = WAgg . E.SomeExpr . DF.maximum

wMean :: (C.Columnable a, Real a) => E.Expr a -> WindowFunc
wMean = WAgg . E.SomeExpr . DF.mean

-- | Retain at most @n@ rows.
take :: Int -> LazyDataFrame -> LazyDataFrame
take n ldf = ldf{plan = Limit n (plan ldf)}

-- * Generic nodes

-- | Run a row-local eager op on each batch as it streams.
streamApply ::
    T.Text ->
    ColumnEffect ->
    (D.DataFrame -> D.DataFrame) ->
    LazyDataFrame ->
    LazyDataFrame
streamApply lbl eff f ldf = ldf{plan = StreamApply lbl eff (FrameFn f) (plan ldf)}

-- | Collect the whole input, then run an eager op on it.
collectApply ::
    T.Text ->
    ColumnEffect ->
    (D.DataFrame -> D.DataFrame) ->
    LazyDataFrame ->
    LazyDataFrame
collectApply lbl eff f ldf = ldf{plan = CollectApply lbl eff (FrameFn f) (plan ldf)}

-- | Collect both inputs, then run an eager two-frame op on them.
collectCombine ::
    T.Text ->
    (D.DataFrame -> D.DataFrame -> D.DataFrame) ->
    LazyDataFrame ->
    LazyDataFrame ->
    LazyDataFrame
collectCombine lbl f l r = l{plan = CollectCombine lbl (FrameFn2 f) (plan l) (plan r)}

-- | Effect of an op that reads the given columns and defines others.
effect :: [T.Text] -> [T.Text] -> ColumnEffect
effect rs = ColumnEffect (Just rs)

-- | Effect of an op that only looks at row positions, never at values.
positional :: ColumnEffect
positional = effect [] []

-- | Concatenate rows (lowers to SQL @UNION ALL@ when pushable).
instance Semigroup LazyDataFrame where
    l <> r = l{plan = SetOp UnionAll (plan l) (plan r)}

instance Monoid LazyDataFrame where
    mempty = empty

-- * Row operations

-- | Keep rows whose value of the expression satisfies the predicate.
filterBy ::
    (C.Columnable a) => (a -> Bool) -> E.Expr a -> LazyDataFrame -> LazyDataFrame
filterBy p e = streamApply "filterBy" (effect (E.getColumns e) []) (Sub.filterBy p e)

-- | Drop rows with Nothing in the column and unwrap its Justs.
filterJust :: T.Text -> LazyDataFrame -> LazyDataFrame
filterJust c = streamApply "filterJust" (effect [c] [c]) (Sub.filterJust c)

-- | Keep only rows with Nothing in the column.
filterNothing :: T.Text -> LazyDataFrame -> LazyDataFrame
filterNothing c = streamApply "filterNothing" (effect [c] []) (Sub.filterNothing c)

-- | Keep rows with no Nothing in any column.
filterAllJust :: LazyDataFrame -> LazyDataFrame
filterAllJust = streamApply "filterAllJust" opaque Sub.filterAllJust

-- | Keep rows that are Nothing in every column.
filterAllNothing :: LazyDataFrame -> LazyDataFrame
filterAllNothing = streamApply "filterAllNothing" opaque Sub.filterAllNothing

-- | Skip the first @n@ rows.
drop :: Int -> LazyDataFrame -> LazyDataFrame
drop n ldf = ldf{plan = Offset (max 0 n) (plan ldf)}

-- | Keep the last @n@ rows.
takeLast :: Int -> LazyDataFrame -> LazyDataFrame
takeLast n = collectApply "takeLast" positional (Sub.takeLast n)

-- | Drop the last @n@ rows.
dropLast :: Int -> LazyDataFrame -> LazyDataFrame
dropLast n = collectApply "dropLast" positional (Sub.dropLast n)

-- | Rows @[start, end)@, clamped like the eager @range@.
range :: (Int, Int) -> LazyDataFrame -> LazyDataFrame
range (start, end) = take (max 0 (end - start')) . drop start'
  where
    start' = max 0 start

-- | The first @rows@ rows of the first @cols@ columns.
cube :: (Int, Int) -> LazyDataFrame -> LazyDataFrame
cube (rows, cols) =
    streamApply "cube" opaque (Sub.selectBy [Sub.byIndexRange (0, cols - 1)])
        . take rows

-- | Rows at the given positions.
selectRows :: [Int] -> LazyDataFrame -> LazyDataFrame
selectRows ixs = collectApply "selectRows" positional (Sub.selectRows ixs)

-- | Keep each row with probability @p@.
sample :: (RandomGen g) => g -> Double -> LazyDataFrame -> LazyDataFrame
sample g p = collectApply "sample" positional (Sub.sample g p)

-- | Shuffle the rows.
shuffle :: (RandomGen g) => g -> LazyDataFrame -> LazyDataFrame
shuffle g = collectApply "shuffle" positional (Perm.shuffle g)

-- | Drop duplicate rows (lowers to SQL @SELECT DISTINCT@ when pushable).
distinct :: LazyDataFrame -> LazyDataFrame
distinct ldf = ldf{plan = Distinct (plan ldf)}

-- | Rows @[offset, offset + count)@ after sorting (SQL @ORDER BY ... LIMIT@).
topBy :: Int -> Int -> [SortOrder] -> LazyDataFrame -> LazyDataFrame
topBy offset count ords = take count . drop offset . sortBy ords

-- | Split into a sample of fraction @p@ and the remainder.
randomSplit ::
    (RandomGen g) => g -> Double -> LazyDataFrame -> (LazyDataFrame, LazyDataFrame)
randomSplit g p ldf =
    ( collectApply "randomSplit" positional (fst . Sub.randomSplit g p) ldf
    , collectApply "randomSplit" positional (snd . Sub.randomSplit g p) ldf
    )

-- | Split into @k@ folds.
kFolds :: (RandomGen g) => g -> Int -> LazyDataFrame -> [LazyDataFrame]
kFolds g k ldf =
    [ collectApply "kFolds" positional ((!! i) . Sub.kFolds g k) ldf
    | i <- [0 .. k - 1]
    ]

-- | Sample a fraction of each stratum of the expression.
stratifiedSample ::
    (SplittableGen g, C.Columnable a) =>
    g -> Double -> E.Expr a -> LazyDataFrame -> LazyDataFrame
stratifiedSample g p e =
    collectApply
        "stratifiedSample"
        (effect (E.getColumns e) [])
        (Sub.stratifiedSample g p e)

-- | Split each stratum of the expression into a sample and the remainder.
stratifiedSplit ::
    (SplittableGen g, C.Columnable a) =>
    g -> Double -> E.Expr a -> LazyDataFrame -> (LazyDataFrame, LazyDataFrame)
stratifiedSplit g p e ldf =
    ( collectApply "stratifiedSplit" eff (fst . Sub.stratifiedSplit g p e) ldf
    , collectApply "stratifiedSplit" eff (snd . Sub.stratifiedSplit g p e) ldf
    )
  where
    eff = effect (E.getColumns e) []

-- * Column operations

-- | Add several columns, chaining 'Derive' unless expressions shadow.
deriveMany :: [E.NamedExpr] -> LazyDataFrame -> LazyDataFrame
deriveMany nes ldf
    | hasIntraShadowing nes =
        streamApply
            "deriveMany"
            (effect (concatMap (\(_, E.SomeExpr e) -> E.getColumns e) nes) (map fst nes))
            (Trans.deriveMany nes)
            ldf
    | otherwise =
        L.foldl' (\acc (nm, se) -> acc{plan = Derive nm se (plan acc)}) ldf nes
  where
    hasIntraShadowing [] = False
    hasIntraShadowing ((nm, _) : rest) =
        any (\(_, E.SomeExpr e) -> nm `elem` E.getColumns e) rest
            || hasIntraShadowing rest

-- | 'derive', also returning a reference to the new column.
deriveWithExpr ::
    (C.Columnable a) =>
    T.Text -> E.Expr a -> LazyDataFrame -> (E.Expr a, LazyDataFrame)
deriveWithExpr name e ldf = (E.Col name, derive name e ldf)

-- | Select columns by name, property or range.
selectBy :: [SelectionCriteria] -> LazyDataFrame -> LazyDataFrame
selectBy crit = streamApply "selectBy" opaque (Sub.selectBy crit)

-- | Drop the listed columns (pushable to SQL).
exclude :: [T.Text] -> LazyDataFrame -> LazyDataFrame
exclude cols ldf = ldf{plan = Exclude cols (plan ldf)}

-- | Rename a column.
rename :: T.Text -> T.Text -> LazyDataFrame -> LazyDataFrame
rename old new = renameMany [(old, new)]

-- | Rename columns by @(old, new)@ pairs.
renameMany :: [(T.Text, T.Text)] -> LazyDataFrame -> LazyDataFrame
renameMany pairs ldf = ldf{plan = Rename pairs (plan ldf)}

-- | Copy a column under a new name.
cloneColumn :: T.Text -> T.Text -> LazyDataFrame -> LazyDataFrame
cloneColumn old new =
    streamApply "cloneColumn" (effect [old] [new]) (Core.cloneColumn old new)

-- | Insert a column from a container aligned with the whole result.
insert ::
    (C.Columnable a, Foldable t) => T.Text -> t a -> LazyDataFrame -> LazyDataFrame
insert name xs = collectApply "insert" (effect [] [name]) (Core.insert name xs)

-- | Insert a boxed vector aligned with the whole result.
insertVector ::
    (C.Columnable a) => T.Text -> V.Vector a -> LazyDataFrame -> LazyDataFrame
insertVector name xs =
    collectApply "insertVector" (effect [] [name]) (Core.insertVector name xs)

-- | Insert an unboxed vector aligned with the whole result.
insertUnboxedVector ::
    (C.Columnable a, VU.Unbox a) =>
    T.Text -> VU.Vector a -> LazyDataFrame -> LazyDataFrame
insertUnboxedVector name xs =
    collectApply
        "insertUnboxedVector"
        (effect [] [name])
        (Core.insertUnboxedVector name xs)

-- | Insert a container, padding with the default to the result's length.
insertWithDefault ::
    (C.Columnable a, Foldable t) =>
    a -> T.Text -> t a -> LazyDataFrame -> LazyDataFrame
insertWithDefault d name xs =
    collectApply
        "insertWithDefault"
        (effect [] [name])
        (Core.insertWithDefault d name xs)

-- | Insert a vector, padding with the default to the result's length.
insertVectorWithDefault ::
    (C.Columnable a) => a -> T.Text -> V.Vector a -> LazyDataFrame -> LazyDataFrame
insertVectorWithDefault d name xs =
    collectApply
        "insertVectorWithDefault"
        (effect [] [name])
        (Core.insertVectorWithDefault d name xs)

-- | Insert a prepared column aligned with the whole result.
insertColumn :: T.Text -> C.Column -> LazyDataFrame -> LazyDataFrame
insertColumn name c = collectApply "insertColumn" (effect [] [name]) (D.insertColumn name c)

-- | Replace Nothing in a column with a value.
impute ::
    (ImputeOp a) => E.Expr a -> BaseType a -> LazyDataFrame -> LazyDataFrame
impute e v = streamApply "impute" (effect cols cols) (Trans.impute e v)
  where
    cols = E.getColumns e

-- | Replace Nothing with a statistic of the whole column.
imputeWith ::
    (ImputeOp a, C.Columnable (BaseType a)) =>
    (E.Expr (BaseType a) -> E.Expr (BaseType a)) ->
    E.Expr a ->
    LazyDataFrame ->
    LazyDataFrame
imputeWith f e = collectApply "imputeWith" (effect cols cols) (Stats.imputeWith f e)
  where
    cols = E.getColumns e

-- | Map a function over a column.
apply ::
    (C.Columnable b, C.Columnable c) =>
    (b -> c) -> T.Text -> LazyDataFrame -> LazyDataFrame
apply f name = streamApply "apply" (effect [name] [name]) (Trans.apply f name)

-- | 'apply' over an Int column.
applyInt ::
    (C.Columnable b) => (Int -> b) -> T.Text -> LazyDataFrame -> LazyDataFrame
applyInt = apply

-- | 'apply' over a Double column.
applyDouble ::
    (C.Columnable b) => (Double -> b) -> T.Text -> LazyDataFrame -> LazyDataFrame
applyDouble = apply

-- | Map a function over several columns.
applyMany ::
    (C.Columnable b, C.Columnable c) =>
    (b -> c) -> [T.Text] -> LazyDataFrame -> LazyDataFrame
applyMany f names = streamApply "applyMany" (effect names names) (Trans.applyMany f names)

-- | Map over the target column where the criterion column passes.
applyWhere ::
    (C.Columnable a, C.Columnable b) =>
    (a -> Bool) -> T.Text -> (b -> b) -> T.Text -> LazyDataFrame -> LazyDataFrame
applyWhere p fc f tc =
    streamApply "applyWhere" (effect [fc, tc] [tc]) (Trans.applyWhere p fc f tc)

-- | Map a function over one row of a column.
applyAtIndex ::
    (C.Columnable a) => Int -> (a -> a) -> T.Text -> LazyDataFrame -> LazyDataFrame
applyAtIndex i f name =
    collectApply "applyAtIndex" (effect [name] [name]) (Trans.applyAtIndex i f name)

-- | Thread the query through a step for each element.
fold ::
    (a -> LazyDataFrame -> LazyDataFrame) -> [a] -> LazyDataFrame -> LazyDataFrame
fold f xs ldf = foldl (flip f) ldf xs

-- * Merges and set operations

-- | Place two results side by side.
(|||) :: LazyDataFrame -> LazyDataFrame -> LazyDataFrame
(|||) = collectCombine "|||" (D.|||)

-- | Rows in either result, without duplicates (lowers to SQL @UNION@).
union :: LazyDataFrame -> LazyDataFrame -> LazyDataFrame
union l r = l{plan = SetOp UnionDistinct (plan l) (plan r)}

-- | Rows in both results (lowers to SQL @INTERSECT@).
intersect :: LazyDataFrame -> LazyDataFrame -> LazyDataFrame
intersect l r = l{plan = SetOp Intersect (plan l) (plan r)}

-- | Rows in the first result but not the second (lowers to SQL @EXCEPT@).
difference :: LazyDataFrame -> LazyDataFrame -> LazyDataFrame
difference l r = l{plan = SetOp Except (plan l) (plan r)}

-- | Rows in exactly one of the results.
symmetricDifference :: LazyDataFrame -> LazyDataFrame -> LazyDataFrame
symmetricDifference = collectCombine "symmetricDifference" SetOps.symmetricDifference

-- * Reshape and typing

-- | Expand a list-valued column so each element becomes its own row.
explode :: (Reshape.ExplodeOp a) => E.Expr a -> LazyDataFrame -> LazyDataFrame
explode e = streamApply "explode" opaque (Reshape.explode e)

-- | Flatten a nested list column (@[[a]]@ -> @[a]@) in place.
flatten :: (C.Columnable a) => E.Expr [[a]] -> LazyDataFrame -> LazyDataFrame
flatten e = streamApply "flatten" (effect cols cols) (Reshape.flatten e)
  where
    cols = E.getColumns e

-- | Unnest a structured column (@DataFrame@, @Map@, or list) into cols or rows.
unnest :: (Reshape.UnnestOp a) => E.Expr a -> LazyDataFrame -> LazyDataFrame
unnest e = collectApply "unnest" opaque (Reshape.unnest e)

-- | Transpose rows and columns of the result.
transpose :: LazyDataFrame -> LazyDataFrame
transpose = collectApply "transpose" opaque Reshape.transpose

-- | Infer and parse column types from text columns using the given options.
parseDefaults :: Typing.ParseOptions -> LazyDataFrame -> LazyDataFrame
parseDefaults opts = collectApply "parseDefaults" opaque (Typing.parseDefaults opts)

-- * Frame-valued summaries

-- | Summary statistics per numeric column.
summarize :: LazyDataFrame -> LazyDataFrame
summarize = collectApply "summarize" opaque Stats.summarize

-- | Name, type and null counts per column.
describeColumns :: LazyDataFrame -> LazyDataFrame
describeColumns = collectApply "describeColumns" opaque Core.describeColumns

-- | Value counts and proportions of an expression.
frequencies ::
    (C.Columnable a, Ord a) => E.Expr a -> LazyDataFrame -> LazyDataFrame
frequencies e = collectApply "frequencies" opaque (Stats.frequencies e)
