{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Core-inspectable constraint AST, combinators, and runtime evaluator.
module DataFrame.Verify.Constraint (
    -- * Errors & diagnostics
    Violation (..),
    VerifyError (..),
    renderVerifyError,

    -- * Structural constraint AST
    UniqueNullPolicy (..),
    TableLit (..),
    ToTableLit (..),
    DateStep (..),
    Constraint (..),

    -- * SQL / DataFrame constraint combinators
    check,
    checkNamed,
    unique,
    uniqueNotNull,
    uniqueWith,
    increasing,
    strictlyIncreasing,
    decreasing,
    strictlyDecreasing,
    covers,
    distinctEquals,
    noDateGaps,
    rollingZScore,
    whereRows,
    perGroup,

    -- * Cross-DataFrame relational assertions
    sameRowCount,
    rowCountRatio,
    sameAgg,
    checkSameRowCount,
    checkSameAgg,
    foreignKey,

    -- * Runtime evaluation
    evalConstraint,
    evalConstraints,
    evalExprRule,
    prettyConstraint,
) where

import Control.Exception (Exception)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Kind (Type)
import Data.List (intercalate)
import Data.Maybe (catMaybes, isNothing, mapMaybe)
import Data.Proxy (Proxy (..))
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Time (
    Day (..),
    addDays,
    addGregorianMonthsClip,
    addGregorianYearsClip,
 )
import Data.Type.Equality (testEquality, type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import Type.Reflection (typeRep)

import qualified DataFrame.Internal.Column as C
import DataFrame.Internal.Column.Bitmap (Bitmap, bitmapTestBit)
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Grouping as G
import DataFrame.Internal.Interpreter (Ctx (..), Value (..), eval)
import qualified DataFrame.Operations.Subset as DS
import qualified DataFrame.Typed.Core as TC
import qualified DataFrame.Typed.Expr as TE
import DataFrame.Typed.Freeze (thaw)
import DataFrame.Typed.Schema (
    AllKnownSymbol (..),
    AssertAllPresent,
    AssertPresent,
    SafeLookup,
 )
import DataFrame.Typed.Types (TExpr (..), TypedDataFrame)
import DataFrame.Verify.Expr (inSet)

-- * Diagnostics & errors

data Violation = Violation
    { violOrigin :: T.Text
    , violRule :: T.Text
    , violCount :: Int
    , violRows :: [Int]
    }
    deriving (Eq, Show)

data VerifyError
    = SchemaMismatch T.Text
    | RefinementViolations [Violation]
    deriving (Eq, Show)

instance Exception VerifyError

renderVerifyError :: VerifyError -> T.Text
renderVerifyError (SchemaMismatch msg) = "Schema mismatch: " <> msg
renderVerifyError (RefinementViolations vs) =
    T.unlines $
        ("Refinement check failed (" <> tshow (length vs) <> " rule(s)):")
            : map renderOne vs
  where
    renderOne v =
        "  "
            <> violOrigin v
            <> "  ["
            <> violRule v
            <> "]  "
            <> tshow (violCount v)
            <> (if null (violRows v) then "" else " row(s), e.g. rows " <> tshow (violRows v))

tshow :: (Show a) => a -> T.Text
tshow = T.pack . show

-- * Structural constraint AST (Core-inspectable, zero opaque closures)

-- | How 'Nothing' values are treated in 'Unique' constraints.
data UniqueNullPolicy
    = -- | Primary-key / SQL @NULLS NOT DISTINCT@: @Nothing == Nothing@.
      UniqueStrict
    | -- | Exempt rows where ALL key columns are 'Nothing' (dbt default).
      UniqueIgnoreAllNulls
    | -- | Exempt rows where ANY key column is 'Nothing' (ANSI SQL @UNIQUE@).
      UniqueIgnoreAnyNull
    deriving (Eq, Ord, Show)

-- | Core-inspectable scalar literal for 'Covers' set-coverage constraints.
data TableLit
    = TLInt !Integer
    | TLDouble !Double
    | TLText !T.Text
    | TLBool !Bool
    | TLDay !Integer
    deriving (Eq, Ord, Show)

class ToTableLit a where
    toTableLit :: a -> TableLit

instance ToTableLit Int where toTableLit = TLInt . fromIntegral
instance ToTableLit Int8 where toTableLit = TLInt . fromIntegral
instance ToTableLit Int16 where toTableLit = TLInt . fromIntegral
instance ToTableLit Int32 where toTableLit = TLInt . fromIntegral
instance ToTableLit Int64 where toTableLit = TLInt . fromIntegral
instance ToTableLit Integer where toTableLit = TLInt
instance ToTableLit Double where toTableLit = TLDouble
instance ToTableLit Float where toTableLit = TLDouble . realToFrac
instance ToTableLit T.Text where toTableLit = TLText
instance ToTableLit Bool where toTableLit = TLBool
instance ToTableLit Day where toTableLit = TLDay . toModifiedJulianDay

-- | Step size for 'NoDateGaps' time-series completeness checks.
data DateStep
    = EveryDays !Int
    | EveryWeeks !Int
    | EveryMonths !Int
    | EveryYears !Int
    deriving (Eq, Ord, Show)

-- | A declarative row-level or DataFrame-level constraint over schema @cols@.
data Constraint (cols :: [(Symbol, Type)])
    = -- | Row-level, aggregate (@HAVING@), or windowed (@OVER@) bool expr.
      Check !T.Text !(TExpr cols Bool)
    | -- | SQL @UNIQUE (c1, c2, ...)@ with explicit null policy.
      Unique !UniqueNullPolicy ![T.Text]
    | -- | Monotonic ordering: @(col, isAscending, isStrict)@.
      OrderedBy !T.Text !Bool !Bool
    | -- | Existential coverage: every literal appears at least once in @col@.
      Covers !T.Text ![TableLit]
    | -- | Time-series completeness: every @DateStep@ in @[min, max]@ exists.
      NoDateGaps !T.Text !DateStep
    | -- | Rolling-window outlier bound: @|x_i - mean_w| <= k * sd_w@.
      RollingZScore !T.Text !Int !Double
    | -- | SQL @FILTER (WHERE cond)@: evaluate inner constraint on matches.
      Where !T.Text !(TExpr cols Bool) !(Constraint cols)
    | -- | SQL @GROUP BY (k1, ...)@: evaluate inner constraint on every group.
      PerGroup ![T.Text] !(Constraint cols)

-- * SQL / DataFrame constraint combinators

-- | Lift a row-level, aggregate, or windowed 'TExpr' into a 'Constraint'.
check :: TExpr cols Bool -> Constraint cols
check = Check "check"
{-# INLINEABLE check #-}

-- | Like 'check', with a custom origin label for diagnostics.
checkNamed :: T.Text -> TExpr cols Bool -> Constraint cols
checkNamed = Check
{-# INLINEABLE checkNamed #-}

-- | Strict primary-key uniqueness (@NULLS NOT DISTINCT@).
unique ::
    forall (keys :: [Symbol]) cols.
    (AllKnownSymbol keys, AssertAllPresent keys cols) =>
    Constraint cols
unique = Unique UniqueStrict (symbolVals @keys)
{-# INLINEABLE unique #-}

-- | Nullable uniqueness ignoring rows where all key columns are 'Nothing'.
uniqueNotNull ::
    forall (keys :: [Symbol]) cols.
    (AllKnownSymbol keys, AssertAllPresent keys cols) =>
    Constraint cols
uniqueNotNull = Unique UniqueIgnoreAllNulls (symbolVals @keys)
{-# INLINEABLE uniqueNotNull #-}

-- | Uniqueness with an explicit 'UniqueNullPolicy'.
uniqueWith ::
    forall (keys :: [Symbol]) cols.
    (AllKnownSymbol keys, AssertAllPresent keys cols) =>
    UniqueNullPolicy -> Constraint cols
uniqueWith pol = Unique pol (symbolVals @keys)
{-# INLINEABLE uniqueWith #-}

-- | Non-strictly increasing column ordering: @v[i] <= v[i+1]@.
increasing ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    Constraint cols
increasing = OrderedBy (T.pack (symbolVal (Proxy @name))) True False
{-# INLINEABLE increasing #-}

-- | Strictly increasing column ordering: @v[i] < v[i+1]@.
strictlyIncreasing ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    Constraint cols
strictlyIncreasing = OrderedBy (T.pack (symbolVal (Proxy @name))) True True
{-# INLINEABLE strictlyIncreasing #-}

-- | Non-strictly decreasing column ordering: @v[i] >= v[i+1]@.
decreasing ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    Constraint cols
decreasing = OrderedBy (T.pack (symbolVal (Proxy @name))) False False
{-# INLINEABLE decreasing #-}

-- | Strictly decreasing column ordering: @v[i] > v[i+1]@.
strictlyDecreasing ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    Constraint cols
strictlyDecreasing = OrderedBy (T.pack (symbolVal (Proxy @name))) False True
{-# INLINEABLE strictlyDecreasing #-}

-- | Every value in @vals@ appears at least once in column @name@.
covers ::
    forall (name :: Symbol) a cols.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , ToTableLit a
    ) =>
    [a] -> Constraint cols
covers vals = Covers (T.pack (symbolVal (Proxy @name))) (map toTableLit vals)
{-# INLINEABLE covers #-}

-- | Exact distinct value set: rows are in @vals@ and all @vals@ appear.
distinctEquals ::
    forall (name :: Symbol) a cols.
    ( KnownSymbol name
    , AssertPresent name cols
    , a ~ SafeLookup name cols
    , C.Columnable a
    , Eq a
    , ToTableLit a
    ) =>
    [a] -> [Constraint cols]
distinctEquals vals =
    [ Check (T.pack (symbolVal (Proxy @name))) (TE.col @name `inSet` vals)
    , covers @name vals
    ]
{-# INLINEABLE distinctEquals #-}

-- | Every @DateStep@ bucket in @[min(col), max(col)]@ has at least one row.
noDateGaps ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    DateStep -> Constraint cols
noDateGaps = NoDateGaps (T.pack (symbolVal (Proxy @name)))
{-# INLINEABLE noDateGaps #-}

-- | Values after warmup @win@ lie within @nSigma@ rolling stddevs.
rollingZScore ::
    forall (name :: Symbol) cols.
    (KnownSymbol name, AssertPresent name cols) =>
    Int -> Double -> Constraint cols
rollingZScore = RollingZScore (T.pack (symbolVal (Proxy @name)))
{-# INLINEABLE rollingZScore #-}

-- | Evaluate a constraint on rows matching @cond@ (SQL @FILTER@).
whereRows :: TExpr cols Bool -> Constraint cols -> Constraint cols
whereRows cond = Where (T.pack (TC.prettyPrint cond)) cond
{-# INLINEABLE whereRows #-}

-- | Evaluate a constraint independently on every @groupBy \@keys@ partition.
perGroup ::
    forall (keys :: [Symbol]) cols.
    (AllKnownSymbol keys, AssertAllPresent keys cols) =>
    Constraint cols -> Constraint cols
perGroup = PerGroup (symbolVals @keys)
{-# INLINEABLE perGroup #-}

-- * Cross-DataFrame relational assertions

-- | Compile-time assertion that @df@ has the same row count as @refDf@.
sameRowCount :: TypedDataFrame ref -> TypedDataFrame cols -> TypedDataFrame cols
sameRowCount _ df = df
{-# NOINLINE sameRowCount #-}

-- | Compile-time assertion that @nrows(df) == factor * nrows(refDf)@.
rowCountRatio ::
    Double -> TypedDataFrame ref -> TypedDataFrame cols -> TypedDataFrame cols
rowCountRatio _ _ df = df
{-# NOINLINE rowCountRatio #-}

-- | Compile-time assertion that scalar aggregates on @df@ and @refDf@ match.
sameAgg ::
    TypedDataFrame ref ->
    TExpr ref a ->
    TExpr cols a ->
    TypedDataFrame cols ->
    TypedDataFrame cols
sameAgg _ _ _ df = df
{-# NOINLINE sameAgg #-}

-- | Runtime check that two frames have identical row counts.
checkSameRowCount ::
    TypedDataFrame ref -> TypedDataFrame cols -> Either VerifyError ()
checkSameRowCount refDf targetDf =
    let n1 = dfRows (thaw refDf)
        n2 = dfRows (thaw targetDf)
     in if n1 == n2
            then Right ()
            else
                Left $
                    RefinementViolations
                        [ Violation
                            { violOrigin = "sameRowCount"
                            , violRule = "nrows (" <> tshow n2 <> ") == ref nrows (" <> tshow n1 <> ")"
                            , violCount = abs (n2 - n1)
                            , violRows = []
                            }
                        ]

-- | Runtime check that a scalar aggregate matches on two frames.
checkSameAgg ::
    (C.Columnable a, Eq a, Show a) =>
    TypedDataFrame ref ->
    TExpr ref a ->
    TypedDataFrame cols ->
    TExpr cols a ->
    Either VerifyError ()
checkSameAgg refDf (TExpr eRef) targetDf (TExpr eTgt) =
    case (eval (FlatCtx (thaw refDf)) eRef, eval (FlatCtx (thaw targetDf)) eTgt) of
        (Right (Scalar v1), Right (Scalar v2))
            | v1 == v2 -> Right ()
            | otherwise ->
                Left $
                    RefinementViolations
                        [ Violation
                            { violOrigin = "sameAgg"
                            , violRule = "agg (" <> tshow v2 <> ") == ref agg (" <> tshow v1 <> ")"
                            , violCount = 1
                            , violRows = []
                            }
                        ]
        (Left err, _) -> Left (RefinementViolations [Violation "sameAgg" (tshow err) 0 []])
        (_, Left err) -> Left (RefinementViolations [Violation "sameAgg" (tshow err) 0 []])
        _ ->
            Left
                ( RefinementViolations
                    [Violation "sameAgg" "expected scalar aggregate expressions" 0 []]
                )

-- | Runtime FK check (@child.keys ⊆ parent.keys@) recognized by the plugin.
foreignKey ::
    forall (keys :: [Symbol]) parent cols.
    (AllKnownSymbol keys, AssertAllPresent keys parent, AssertAllPresent keys cols) =>
    TypedDataFrame parent ->
    TypedDataFrame cols ->
    Either VerifyError (TypedDataFrame cols)
foreignKey parentDf childDf =
    let ks = symbolVals @keys
        pDf = thaw parentDf
        cDf = thaw childDf
        pKeys = S.fromList (extractKeyTuples ks pDf)
        cTuples = zip [0 :: Int ..] (extractKeyTuples ks cDf)
        missing = [i | (i, k) <- cTuples, not (S.member k pKeys)]
     in if null missing
            then Right childDf
            else
                Left $
                    RefinementViolations
                        [ Violation
                            { violOrigin = "foreignKey " <> T.intercalate "," ks
                            , violRule =
                                "every key in [" <> T.intercalate ", " ks <> "] exists in parent table"
                            , violCount = length missing
                            , violRows = take 5 missing
                            }
                        ]
{-# NOINLINE foreignKey #-}

-- * Vectorized runtime constraint evaluator

evalConstraints :: D.DataFrame -> [Constraint cols] -> [Violation]
evalConstraints df = concatMap (evalConstraint df)

evalConstraint :: D.DataFrame -> Constraint cols -> [Violation]
evalConstraint df c = case c of
    Check origin expr -> evalExprRule df origin expr
    Unique policy cols -> checkUnique df policy cols
    OrderedBy colName isAsc isStrict -> checkOrdered df colName isAsc isStrict
    Covers colName lits -> checkCovers df colName lits
    NoDateGaps colName step -> checkNoDateGaps df colName step
    RollingZScore colName win nSigma -> checkRollingZScore df colName win nSigma
    Where label (TExpr cond) inner ->
        let filtered = DS.filter cond df
            vs = evalConstraint filtered inner
         in map (\v -> v{violOrigin = "where(" <> label <> ") / " <> violOrigin v}) vs
    PerGroup keys inner -> checkPerGroup df keys inner

-- | Evaluate a row, aggregate, or windowed boolean 'TExpr' via 'eval'.
evalExprRule :: D.DataFrame -> T.Text -> TExpr cols Bool -> [Violation]
evalExprRule df origin expr@(TExpr rawExpr) =
    case eval (FlatCtx df) rawExpr of
        Left err ->
            [Violation origin (T.pack (show err)) 0 []]
        Right (Scalar True) -> []
        Right (Scalar False) ->
            [ Violation
                { violOrigin = origin
                , violRule = T.pack (TC.prettyPrint expr)
                , violCount = 1
                , violRows = []
                }
            ]
        Right (Flat col) ->
            case C.toVector @Bool @VU.Vector col of
                Left err ->
                    [Violation origin (T.pack (show err)) 0 []]
                Right flags ->
                    let bad = VU.findIndices not flags
                     in [ Violation
                            { violOrigin = origin
                            , violRule = T.pack (TC.prettyPrint expr)
                            , violCount = VU.length bad
                            , violRows = VU.toList (VU.take 5 bad)
                            }
                        | not (VU.null bad)
                        ]
        Right (Group _) ->
            [Violation origin "unexpected unflattened grouped value in boolean rule" 0 []]

-- | Exact O(N) uniqueness check via 'DataFrame.Internal.Grouping.groupBy'.
checkUnique :: D.DataFrame -> UniqueNullPolicy -> [T.Text] -> [Violation]
checkUnique df policy cols
    | dfRows df <= 1 || null cols = []
    | otherwise =
        let n = dfRows df
            keepRow i = case policy of
                UniqueStrict -> True
                UniqueIgnoreAllNulls -> any (\c -> not (rowIsNull df c i)) cols
                UniqueIgnoreAnyNull -> all (\c -> not (rowIsNull df c i)) cols
            keptIndices = VU.fromList [i | i <- [0 .. n - 1], keepRow i]
            subDf =
                if VU.length keptIndices == n
                    then df
                    else gatherRows keptIndices df
         in if dfRows subDf <= 1
                then []
                else
                    let (D.Grouped _ _ vis os _) = G.groupBy cols subDf
                        nGroups = VU.length os - 1
                     in if nGroups == dfRows subDf
                            then []
                            else
                                let dupRows =
                                        [ keptIndices VU.! (vis VU.! pos)
                                        | g <- [0 .. nGroups - 1]
                                        , let s = os VU.! g
                                              e = os VU.! (g + 1)
                                        , e - s > 1
                                        , pos <- [s .. e - 1]
                                        ]
                                 in [ Violation
                                        { violOrigin = "unique(" <> T.intercalate ", " cols <> ")"
                                        , violRule = prettyConstraint (Unique policy cols)
                                        , violCount = length dupRows
                                        , violRows = take 5 dupRows
                                        }
                                    ]

checkOrdered :: D.DataFrame -> T.Text -> Bool -> Bool -> [Violation]
checkOrdered df colName isAsc isStrict =
    case D.getColumn colName df of
        Nothing -> [Violation colName ("column not found: " <> colName) 0 []]
        Just col ->
            let bad = checkColOrdered col isAsc isStrict
             in [ Violation
                    { violOrigin = colName
                    , violRule = prettyConstraint (OrderedBy colName isAsc isStrict)
                    , violCount = length bad
                    , violRows = take 5 bad
                    }
                | not (null bad)
                ]

checkColOrdered :: C.Column -> Bool -> Bool -> [Int]
checkColOrdered col isAsc isStrict = case col of
    C.UnboxedColumn mBm (v :: VU.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) -> scanUnboxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) -> scanUnboxed mBm v
    C.BoxedColumn mBm (v :: V.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) -> scanBoxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Day) -> scanBoxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) -> scanBoxed mBm v
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) ->
            scanMaybeBoxed v
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) ->
            scanMaybeBoxed v
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) ->
            scanMaybeBoxed v
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Day)) ->
            scanMaybeBoxed v
    _ -> case C.toVector @T.Text @V.Vector col of
        Right v -> scanBoxed Nothing v
        Left _ -> []
  where
    ok :: (Ord x) => x -> x -> Bool
    ok a b = case (isAsc, isStrict) of
        (True, True) -> a < b
        (True, False) -> a <= b
        (False, True) -> a > b
        (False, False) -> a >= b

    scanUnboxed :: (Ord x, VU.Unbox x) => Maybe Bitmap -> VU.Vector x -> [Int]
    scanUnboxed mBm vec =
        let n = VU.length vec
            go _ [] = []
            go Nothing ((_, x) : rest) = go (Just x) rest
            go (Just prev) ((i, x) : rest) =
                if ok prev x then go (Just x) rest else i : go (Just x) rest
            valid =
                [ (i, vec VU.! i)
                | i <- [0 .. n - 1]
                , maybe True (`bitmapTestBit` i) mBm
                ]
         in go Nothing valid

    scanBoxed :: (Ord x) => Maybe Bitmap -> V.Vector x -> [Int]
    scanBoxed mBm vec =
        let n = V.length vec
            go _ [] = []
            go Nothing ((_, x) : rest) = go (Just x) rest
            go (Just prev) ((i, x) : rest) =
                if ok prev x then go (Just x) rest else i : go (Just x) rest
            valid =
                [ (i, vec V.! i)
                | i <- [0 .. n - 1]
                , maybe True (`bitmapTestBit` i) mBm
                ]
         in go Nothing valid

    scanMaybeBoxed :: (Ord x) => V.Vector (Maybe x) -> [Int]
    scanMaybeBoxed vec =
        let valid = [(i, x) | (i, Just x) <- zip [0 :: Int ..] (V.toList vec)]
            go _ [] = []
            go Nothing ((_, x) : rest) = go (Just x) rest
            go (Just prev) ((i, x) : rest) =
                if ok prev x then go (Just x) rest else i : go (Just x) rest
         in go Nothing valid

checkCovers :: D.DataFrame -> T.Text -> [TableLit] -> [Violation]
checkCovers df colName expected =
    case D.getColumn colName df of
        Nothing -> [Violation colName ("column not found: " <> colName) 0 []]
        Just col ->
            let present = S.fromList (columnTableLits col)
                missing = [l | l <- expected, not (S.member l present)]
             in [ Violation
                    { violOrigin = colName
                    , violRule =
                        "covers "
                            <> colName
                            <> " missing: "
                            <> T.pack (show (map showLit missing))
                    , violCount = length missing
                    , violRows = []
                    }
                | not (null missing)
                ]

checkNoDateGaps :: D.DataFrame -> T.Text -> DateStep -> [Violation]
checkNoDateGaps df colName step =
    case D.getColumn colName df of
        Nothing -> [Violation colName ("column not found: " <> colName) 0 []]
        Just col ->
            let days = extractDays col
             in case days of
                    [] -> []
                    (d0 : ds) ->
                        let minD = foldl min d0 ds
                            maxD = foldl max d0 ds
                            present = S.fromList days
                            expected = generateDateRange step minD maxD
                            missing = [d | d <- expected, not (S.member d present)]
                         in [ Violation
                                { violOrigin = colName
                                , violRule =
                                    "noDateGaps("
                                        <> tshow step
                                        <> ") missing "
                                        <> tshow (length missing)
                                        <> " date(s), e.g. "
                                        <> T.pack (intercalate ", " (map show (take 5 missing)))
                                , violCount = length missing
                                , violRows = []
                                }
                            | not (null missing)
                            ]

generateDateRange :: DateStep -> Day -> Day -> [Day]
generateDateRange step start end
    | stepSize step <= 0 = [start]
    | otherwise = go start
  where
    go d
        | d > end = []
        | otherwise = d : go (advance d)
    advance d = case step of
        EveryDays k -> addDays (fromIntegral k) d
        EveryWeeks k -> addDays (fromIntegral (7 * k)) d
        EveryMonths k -> addGregorianMonthsClip (fromIntegral k) d
        EveryYears k -> addGregorianYearsClip (fromIntegral k) d
    stepSize (EveryDays k) = k
    stepSize (EveryWeeks k) = k
    stepSize (EveryMonths k) = k
    stepSize (EveryYears k) = k

checkRollingZScore :: D.DataFrame -> T.Text -> Int -> Double -> [Violation]
checkRollingZScore df colName win nSigma
    | win < 2 =
        [Violation colName "rollingZScore window must be >= 2" 0 []]
    | otherwise = case D.getColumn colName df of
        Nothing -> [Violation colName ("column not found: " <> colName) 0 []]
        Just col -> case extractDoubles col of
            Nothing ->
                [Violation colName ("rollingZScore requires numeric column: " <> colName) 0 []]
            Just xs ->
                let n = VU.length xs
                    bad =
                        [ i
                        | i <- [win .. n - 1]
                        , let slice = VU.slice (i - win) win xs
                              mu = VU.sum slice / fromIntegral win
                              var =
                                VU.sum (VU.map (\x -> let d = x - mu in d * d) slice)
                                    / fromIntegral (win - 1)
                              sd = sqrt var
                              xi = xs VU.! i
                        , if sd > 0
                            then abs (xi - mu) > nSigma * sd
                            else abs (xi - mu) > 0
                        ]
                 in [ Violation
                        { violOrigin = colName
                        , violRule =
                            "rollingZScore(win=" <> tshow win <> ", sigma=" <> tshow nSigma <> ")"
                        , violCount = length bad
                        , violRows = take 5 bad
                        }
                    | not (null bad)
                    ]

checkPerGroup :: D.DataFrame -> [T.Text] -> Constraint cols -> [Violation]
checkPerGroup df keys inner
    | dfRows df == 0 = []
    | otherwise =
        let (D.Grouped _ _ vis os _) = G.groupBy keys df
            nGroups = VU.length os - 1
            checkOne g =
                let s = os VU.! g
                    e = os VU.! (g + 1)
                    idxs = VU.slice s (e - s) vis
                    gDf = gatherRows idxs df
                    vs = evalConstraint gDf inner
                 in map
                        ( \v ->
                            v{violOrigin = "perGroup(" <> T.intercalate "," keys <> ") / " <> violOrigin v}
                        )
                        vs
         in concatMap checkOne [0 .. nGroups - 1]

-- * Column helpers

rowIsNull :: D.DataFrame -> T.Text -> Int -> Bool
rowIsNull df colName i = case D.getColumn colName df of
    Just (C.UnboxedColumn (Just bm) _) -> not (bitmapTestBit bm i)
    Just (C.BoxedColumn (Just bm) _) -> not (bitmapTestBit bm i)
    Just (C.BoxedColumn Nothing (v :: V.Vector a))
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) ->
            isNothing (v V.! i)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) ->
            isNothing (v V.! i)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) ->
            isNothing (v V.! i)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Day)) ->
            isNothing (v V.! i)
    _ -> False

gatherRows :: VU.Vector Int -> D.DataFrame -> D.DataFrame
gatherRows ixs df =
    df
        { D.columns = V.map (C.atIndicesStable ixs) (D.columns df)
        , D.dataframeDimensions = (VU.length ixs, V.length (D.columns df))
        }

dfRows :: D.DataFrame -> Int
dfRows = fst . D.dataframeDimensions

extractKeyTuples :: [T.Text] -> D.DataFrame -> [[Maybe TableLit]]
extractKeyTuples ks df =
    let n = dfRows df
        colLits =
            [ case D.getColumn k df of
                Just c -> columnMaybeTableLits n c
                Nothing -> replicate n Nothing
            | k <- ks
            ]
     in [[c !! i | c <- colLits] | i <- [0 .. n - 1]]

columnTableLits :: C.Column -> [TableLit]
columnTableLits col = catMaybes (columnMaybeTableLits (C.columnLength col) col)

columnMaybeTableLits :: Int -> C.Column -> [Maybe TableLit]
columnMaybeTableLits n col = case col of
    C.UnboxedColumn mBm (v :: VU.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int8) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int16) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word8) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word16) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word32) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Word64) ->
            unboxedLits mBm (TLInt . fromIntegral) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) ->
            unboxedLits mBm TLDouble v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) ->
            unboxedLits mBm (TLDouble . realToFrac) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) ->
            unboxedLits mBm TLBool v
    C.BoxedColumn mBm (v :: V.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @T.Text) ->
            boxedLits mBm TLText v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Integer) ->
            boxedLits mBm TLInt v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Day) ->
            boxedLits mBm (TLDay . toModifiedJulianDay) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe T.Text)) ->
            map (fmap TLText) (V.toList v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Int)) ->
            map (fmap (TLInt . fromIntegral)) (V.toList v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Double)) ->
            map (fmap TLDouble) (V.toList v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Day)) ->
            map (fmap (TLDay . toModifiedJulianDay)) (V.toList v)
    _ -> case C.toVector @T.Text @V.Vector col of
        Right v -> map (Just . TLText) (V.toList v)
        Left _ -> replicate n Nothing
  where
    unboxedLits mBm f vec =
        [ if maybe True (`bitmapTestBit` i) mBm then Just (f (vec VU.! i)) else Nothing
        | i <- [0 .. VU.length vec - 1]
        ]
    boxedLits mBm f vec =
        [ if maybe True (`bitmapTestBit` i) mBm then Just (f (vec V.! i)) else Nothing
        | i <- [0 .. V.length vec - 1]
        ]

extractDays :: C.Column -> [Day]
extractDays col = case col of
    C.BoxedColumn mBm (v :: V.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Day) ->
            [v V.! i | i <- [0 .. V.length v - 1], maybe True (`bitmapTestBit` i) mBm]
        | Just Refl <- testEquality (typeRep @a) (typeRep @(Maybe Day)) ->
            catMaybes (V.toList v)
    _ -> []

extractDoubles :: C.Column -> Maybe (VU.Vector Double)
extractDoubles col = case col of
    C.UnboxedColumn Nothing (v :: VU.Vector a)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) -> Just v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) ->
            Just (VU.map realToFrac v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int) ->
            Just (VU.map fromIntegral v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int64) ->
            Just (VU.map fromIntegral v)
        | Just Refl <- testEquality (typeRep @a) (typeRep @Int32) ->
            Just (VU.map fromIntegral v)
    _ -> Nothing

showLit :: TableLit -> String
showLit (TLInt n) = show n
showLit (TLDouble d) = show d
showLit (TLText t) = show (T.unpack t)
showLit (TLBool b) = show b
showLit (TLDay mjd) = show (ModifiedJulianDay mjd)

prettyConstraint :: Constraint cols -> T.Text
prettyConstraint (Check _ expr) = T.pack (TC.prettyPrint expr)
prettyConstraint (Unique UniqueStrict cols) = "unique [" <> T.intercalate ", " cols <> "]"
prettyConstraint (Unique UniqueIgnoreAllNulls cols) = "uniqueNotNull [" <> T.intercalate ", " cols <> "]"
prettyConstraint (Unique UniqueIgnoreAnyNull cols) = "uniqueIgnoreAnyNull [" <> T.intercalate ", " cols <> "]"
prettyConstraint (OrderedBy c True False) = "increasing [" <> c <> "]"
prettyConstraint (OrderedBy c True True) = "strictlyIncreasing [" <> c <> "]"
prettyConstraint (OrderedBy c False False) = "decreasing [" <> c <> "]"
prettyConstraint (OrderedBy c False True) = "strictlyDecreasing [" <> c <> "]"
prettyConstraint (Covers c ls) = "covers " <> c <> " " <> T.pack (show (map showLit ls))
prettyConstraint (NoDateGaps c st) = "noDateGaps " <> tshow st <> " " <> c
prettyConstraint (RollingZScore c w s) = "rollingZScore " <> tshow w <> " " <> tshow s <> " " <> c
prettyConstraint (Where l _ inner) = "whereRows (" <> l <> ") (" <> prettyConstraint inner <> ")"
prettyConstraint (PerGroup ks inner) =
    "perGroup [" <> T.intercalate ", " ks <> "] (" <> prettyConstraint inner <> ")"
