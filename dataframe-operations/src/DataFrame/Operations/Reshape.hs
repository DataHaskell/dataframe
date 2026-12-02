{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Structural reshaping operations over dataframes.
module DataFrame.Operations.Reshape (
    ExplodeOp (..),
    flatten,
    UnnestOp (..),
    transpose,
) where

import Control.Exception (throw)
import Control.Monad (forM_)
import Control.Monad.ST (ST, runST)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, isNothing)
import Data.Semigroup (Max (..))
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (TestEquality (..), (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Generic as VG
import qualified Data.Vector.Generic.Mutable as VGM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word8)
import DataFrame.Errors (DataFrameException (..), TypeErrorContext (..))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (
    Column (..),
    Columnable,
    SBool (..),
    atIndicesStable,
    fromList,
    fromVector,
    materializeMerged,
    sUnbox,
 )
import DataFrame.Internal.Column.Bitmap (
    Bitmap,
    bitmapHasNulls,
    bitmapTestBit,
    packValidity,
 )
import DataFrame.Internal.Data.PackedText (packedIndexText, packedLength)
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
    empty,
    fromColumns,
    getColumn,
    insertColumn,
    unsafeGetColumn,
 )
import DataFrame.Internal.Expression (
    Expr (Agg, Col, Over),
    SomeExpr (..),
    foldChildren,
    getColumns,
 )
import DataFrame.Internal.Row (Any (..), cellAny)
import DataFrame.Operations.Core (columnAsVector)
import DataFrame.Operations.Subset (exclude)
import DataFrame.Operations.Transformations (derive)
import GHC.TypeLits (ErrorMessage (..), TypeError)
import Type.Reflection (TypeRep, Typeable, typeRep)

-- | Expand a list-valued column so each element becomes its own row.
class ExplodeOp a where
    explode :: Expr a -> DataFrame -> DataFrame

instance (Columnable a) => ExplodeOp [a] where
    explode (Col colName) df = explodeColumn @[a] @a False colName df
    explode expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance (Columnable a) => ExplodeOp (Maybe [a]) where
    explode (Col colName) df = explodeColumn @(Maybe [a]) @a True colName df
    explode expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance
    {-# OVERLAPPABLE #-}
    ( Columnable a
    , TypeError
        ( 'Text "explode needs a list column ([a] or Maybe [a]), but was given Expr "
            ':<>: 'ShowType a
        )
    ) =>
    ExplodeOp a
    where
    explode = errorWithoutStackTrace "explode: unreachable"

explodeColumn ::
    forall userT a.
    (Columnable userT, Columnable a) =>
    Bool ->
    T.Text ->
    DataFrame ->
    DataFrame
explodeColumn allowNulls colName df = case getColumn colName df of
    Nothing ->
        throw $
            ColumnsNotFoundException
                [colName]
                "explode"
                (M.keys (columnIndices df))
    Just col -> go col
      where
        go c@(MergedColumn _ _) = go (materializeMerged c)
        go (BoxedColumn bm (vec :: V.Vector c)) =
            case testEquality (typeRep @c) (typeRep @[a]) of
                Just Refl
                    | not allowNulls && maybe False (bitmapHasNulls (V.length vec)) bm ->
                        throw $
                            TypeMismatchException
                                ( MkTypeErrorContext
                                    { userType = Right (typeRep @userT)
                                    , expectedType = Right (typeRep @(Maybe [a]))
                                    , callingFunctionName = Just "explode"
                                    , errorColumnName = Just (T.unpack colName)
                                    }
                                )
                    | otherwise ->
                        let mbm = if allowNulls then bm else Nothing
                         in explodeListColumn colName mbm vec df
                Nothing -> typeMismatch (typeRep @c)
        go (UnboxedColumn _ (_ :: VU.Vector c)) = typeMismatch (typeRep @c)
        go (PackedText _ _) = typeMismatch (typeRep @T.Text)

        typeMismatch :: forall c. (Typeable c) => TypeRep c -> DataFrame
        typeMismatch expected =
            throw $
                TypeMismatchException
                    ( MkTypeErrorContext
                        { userType = Right (typeRep @userT)
                        , expectedType = Right expected
                        , callingFunctionName = Just "explode"
                        , errorColumnName = Just (T.unpack colName)
                        }
                    )

explodeListColumn ::
    forall a.
    (Columnable a) =>
    T.Text ->
    Maybe Bitmap ->
    V.Vector [a] ->
    DataFrame ->
    DataFrame
explodeListColumn colName mbm lists df =
    let !nIn = V.length lists
        rowAt !i
            | maybe True (`bitmapTestBit` i) mbm = V.unsafeIndex lists i
            | otherwise = []
        !totalLen = V.ifoldl' (\acc i _ -> acc + max 1 (length (rowAt i))) 0 lists
        (!rowIndices, !explodedCol) = runST $ case sUnbox @a of
            STrue -> do
                (idxs, bm, vals) <- fill @VU.Vector totalLen nIn rowAt Nothing
                pure (idxs, UnboxedColumn (Just bm) vals)
            SFalse -> do
                (idxs, bm, vals) <-
                    fill @V.Vector
                        totalLen
                        nIn
                        rowAt
                        (Just (errorWithoutStackTrace "explode: Nothing slot"))
                pure (idxs, BoxedColumn (Just bm) vals)
        colIdx = columnIndices df M.!? colName
        gatheredCols =
            V.imap
                (\j c -> if Just j == colIdx then explodedCol else atIndicesStable rowIndices c)
                (columns df)
     in df
            { columns = gatheredCols
            , dataframeDimensions = (totalLen, snd (dataframeDimensions df))
            , derivingExpressions = retainRowWiseExprs colName (derivingExpressions df)
            }
  where
    fill ::
        forall v s.
        (VG.Vector v a) =>
        Int ->
        Int ->
        (Int -> [a]) ->
        Maybe a ->
        ST s (VU.Vector Int, Bitmap, v a)
    fill totalLen nIn rowAt nullPlaceholder = do
        idxMV <- VUM.new totalLen
        valMV <- VGM.new totalLen
        validMV <- VUM.replicate totalLen (1 :: Word8)
        let go !i !out
                | i >= nIn = pure ()
                | otherwise = case rowAt i of
                    [] -> do
                        VUM.unsafeWrite idxMV out i
                        VUM.unsafeWrite validMV out 0
                        forM_ nullPlaceholder (VGM.unsafeWrite valMV out)
                        go (i + 1) (out + 1)
                    xs -> do
                        out' <- writeList i out xs
                        go (i + 1) out'
            writeList !_ !out [] = pure out
            writeList !i !out (x : xs) = do
                VUM.unsafeWrite idxMV out i
                VGM.unsafeWrite valMV out x
                writeList i (out + 1) xs
        go 0 0
        (,,)
            <$> VU.unsafeFreeze idxMV
            <*> packValidity totalLen validMV
            <*> VG.unsafeFreeze valMV

-- | Flatten a nested list column (@[[a]]@ -> @[a]@) in place.
flatten :: forall a. (Columnable a) => Expr [[a]] -> DataFrame -> DataFrame
flatten expr@(Col colName) df = derive colName (F.flatten expr) df
flatten expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

-- | Unnest a structured column (@DataFrame@, @Map@, or list) into cols or rows.
class UnnestOp a where
    unnest :: Expr a -> DataFrame -> DataFrame

instance (Columnable a) => UnnestOp [a] where
    unnest = explode

instance (Columnable a) => UnnestOp (Maybe [a]) where
    unnest = explode

instance (Columnable a) => UnnestOp (M.Map T.Text a) where
    unnest (Col colName) df =
        case columnAsVector (Col @(M.Map T.Text a) colName) df of
            Left e -> throw e
            Right vec -> unnestMaps colName (V.map Just vec) df
    unnest expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance (Columnable a) => UnnestOp (Maybe (M.Map T.Text a)) where
    unnest (Col colName) df =
        case columnAsVector (Col @(Maybe (M.Map T.Text a)) colName) df of
            Left e -> throw e
            Right vec -> unnestMaps colName vec df
    unnest expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance UnnestOp DataFrame where
    unnest (Col colName) df =
        case columnAsVector (Col @DataFrame colName) df of
            Left e -> throw e
            Right vec -> unnestFrames colName (V.map Just vec) df
    unnest expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance UnnestOp (Maybe DataFrame) where
    unnest (Col colName) df =
        case columnAsVector (Col @(Maybe DataFrame) colName) df of
            Left e -> throw e
            Right vec -> unnestFrames colName vec df
    unnest expr _ = throw (NonColumnReferenceException (T.pack (show expr)))

instance
    {-# OVERLAPPABLE #-}
    ( Columnable a
    , TypeError
        ( 'Text "unnest needs a DataFrame, Map Text a, or [a] column, but was given Expr "
            ':<>: 'ShowType a
        )
    ) =>
    UnnestOp a
    where
    unnest = errorWithoutStackTrace "unnest: unreachable"

unnestMaps ::
    forall a.
    (Columnable a) =>
    T.Text ->
    V.Vector (Maybe (M.Map T.Text a)) ->
    DataFrame ->
    DataFrame
unnestMaps colName maps df =
    let base = exclude [colName] df
        existing = S.fromList (columnNames base)
        keys =
            S.toAscList $
                V.foldl'
                    (\acc mm -> maybe acc (S.union acc . M.keysSet) mm)
                    S.empty
                    maps
        addKey d k =
            let outName = disambiguate existing colName k
                vals = V.map (>>= M.lookup k) maps
             in insertColumn outName (fromVector @(Maybe a) vals) d
     in L.foldl' addKey base keys

unnestFrames ::
    T.Text ->
    V.Vector (Maybe DataFrame) ->
    DataFrame ->
    DataFrame
unnestFrames colName frames df =
    let base = exclude [colName] df
        existing = S.fromList (columnNames base)
        subColNames = collectSubColNames frames
        rowIndices =
            VU.fromList
                [ i
                | (i, mSub) <- zip [0 :: Int ..] (V.toList frames)
                , let m = maybe 0 (fst . dataframeDimensions) mSub
                , _ <- [0 .. max 1 m - 1]
                ]
        expandedBase =
            if snd (dataframeDimensions base) == 0
                then empty
                else
                    base
                        { columns = V.map (atIndicesStable rowIndices) (columns base)
                        , dataframeDimensions = (VU.length rowIndices, snd (dataframeDimensions base))
                        , derivingExpressions = retainRowWiseExprs colName (derivingExpressions base)
                        }
        addSubCol d subName =
            let outName = disambiguate existing colName subName
                cells =
                    concat
                        [ subColCells subName mSub
                        | mSub <- V.toList frames
                        ]
             in insertColumn outName (columnFromAnys cells) d
     in L.foldl' addSubCol expandedBase subColNames
  where
    collectSubColNames :: V.Vector (Maybe DataFrame) -> [T.Text]
    collectSubColNames =
        snd
            . V.foldl'
                ( \(seen, acc) mSub ->
                    case mSub of
                        Nothing -> (seen, acc)
                        Just sub ->
                            L.foldl'
                                ( \(s, names) nm ->
                                    if S.member nm s
                                        then (s, names)
                                        else (S.insert nm s, names ++ [nm])
                                )
                                (seen, acc)
                                (columnNames sub)
                )
                (S.empty, [])

    subColCells :: T.Text -> Maybe DataFrame -> [Any]
    subColCells _ Nothing = [Null]
    subColCells subName (Just sub) =
        let m = fst (dataframeDimensions sub)
         in if m == 0
                then [Null]
                else case getColumn subName sub of
                    Nothing -> replicate m Null
                    Just c -> V.toList (columnCells c)

disambiguate :: S.Set T.Text -> T.Text -> T.Text -> T.Text
disambiguate existing prefix field =
    if S.member field existing then prefix <> "." <> field else field

-- | Drop deriving expressions invalidated by exploding or unnesting @colName@.
retainRowWiseExprs :: T.Text -> M.Map T.Text SomeExpr -> M.Map T.Text SomeExpr
retainRowWiseExprs colName =
    M.filterWithKey $ \k (SomeExpr expr) ->
        k /= colName
            && colName `notElem` getColumns expr
            && not (hasAggOrWindow expr)
  where
    hasAggOrWindow :: Expr x -> Bool
    hasAggOrWindow Agg{} = True
    hasAggOrWindow Over{} = True
    hasAggOrWindow e = getMax (foldChildren (Max . hasAggOrWindow) e)

-- | Transpose rows and columns such that @transpose (transpose df) == df@.
transpose :: DataFrame -> DataFrame
transpose df
    | nCols == 0 = empty
    | otherwise =
        case headerRowLabels of
            Just rowLabels ->
                let restNames = drop 1 colNames
                    dataCols = drop 1 colData
                    transposedCols =
                        [ columnFromAnys [c V.! r | c <- dataCols]
                        | r <- [0 .. nRows - 1]
                        ]
                 in if restNames == positionalNames (length restNames)
                        then fromColumns (zip rowLabels transposedCols)
                        else
                            fromColumns
                                ( ("column", fromList restNames)
                                    : zip rowLabels transposedCols
                                )
            Nothing ->
                let transposedCols =
                        [ columnFromAnys [c V.! r | c <- colData]
                        | r <- [0 .. nRows - 1]
                        ]
                 in fromColumns
                        ( ("column", fromList colNames)
                            : zip (positionalNames nRows) transposedCols
                        )
  where
    (nRows, nCols) = dataframeDimensions df
    colNames = columnNames df
    colData = map (\nm -> columnCells (unsafeGetColumn nm df)) colNames

    positionalNames :: Int -> [T.Text]
    positionalNames k = [T.pack (show i) | i <- [0 .. k - 1]]

    headerRowLabels :: Maybe [T.Text]
    headerRowLabels = case colNames of
        ("column" : _) -> case columnAsVector (Col @T.Text "column") df of
            Right vec ->
                let xs = V.toList vec
                 in if S.size (S.fromList xs) == length xs
                        then Just xs
                        else Nothing
            Left _ -> Nothing
        _ -> Nothing

-- | Extract every cell of a 'Column' as 'Any', unwrapping @Any@ columns.
columnCells :: Column -> V.Vector Any
columnCells c@(MergedColumn _ _) = columnCells (materializeMerged c)
columnCells (PackedText bm p) =
    V.generate (packedLength p) (\i -> cellAny bm i (packedIndexText p i))
columnCells (BoxedColumn bm (vec :: V.Vector a)) =
    case testEquality (typeRep @a) (typeRep @Any) of
        Just Refl ->
            V.generate (V.length vec) $ \i ->
                case bm of
                    Just b | not (bitmapTestBit b i) -> Null
                    _ -> vec V.! i
        Nothing ->
            V.generate (V.length vec) (\i -> cellAny bm i (vec V.! i))
columnCells (UnboxedColumn bm vec) =
    V.generate (VU.length vec) (\i -> cellAny bm i (vec VU.! i))

-- | Build a typed 'Column' from 'Any' cells (native if homogeneous, else Any).
columnFromAnys :: [Any] -> Column
columnFromAnys cells = case L.find isValue cells of
    Nothing ->
        fromVector (V.fromList (map (const (Nothing :: Maybe T.Text)) cells))
    Just (Value (_ :: a)) ->
        case traverse (castCell @a) cells of
            Just maybes
                | any isNothing maybes -> fromVector (V.fromList maybes)
                | otherwise -> fromList (catMaybes maybes)
            Nothing -> BoxedColumn Nothing (V.fromList cells)
    Just Null ->
        fromVector (V.fromList (map (const (Nothing :: Maybe T.Text)) cells))
  where
    isValue (Value _) = True
    isValue Null = False

    castCell :: forall a. (Columnable a) => Any -> Maybe (Maybe a)
    castCell Null = Just Nothing
    castCell (Value (v :: b)) = case testEquality (typeRep @a) (typeRep @b) of
        Just Refl -> Just (Just v)
        Nothing -> Nothing
