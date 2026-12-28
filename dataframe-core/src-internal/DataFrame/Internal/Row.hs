{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module DataFrame.Internal.Row (
    module DataFrame.Internal.Row.Any,
    mkColumnFromRow,
    toRowList,
    toRowVector,
    rowValue,
    mkRowFromArgs,
    mkRowRep,
) where

import qualified Data.List as L
import qualified Data.Map as M
import qualified Data.Text as T
import qualified Data.Vector as V

import Control.Exception (throw)
import Data.Function (on)
import Data.Maybe (catMaybes, fromMaybe, isNothing)
import Data.Type.Equality (TestEquality (..))
import Data.Typeable (Typeable, type (:~:) (..))
import DataFrame.Errors (DataFrameException (..), TypeErrorContext (..))
import DataFrame.Internal.Column (
    Column (..),
    LogicalType (..),
    PhysicalArray (..),
    columnLength,
    fromList,
    fromVector,
    indexLogical,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (columnIndices, dataframeDimensions),
    getColumn,
 )
import DataFrame.Internal.Expression (Expr (..))
import DataFrame.Internal.Row.Any (
    Any (..),
    Row,
    fromAny,
    showValue,
    toAny,
 )
import Type.Reflection (TypeRep, typeRep)

(!?) :: [a] -> Int -> Maybe a
(!?) [] _ = Nothing
(!?) (x : _) 0 = Just x
(!?) (_x : xs) n = (!?) xs (n - 1)

mkColumnFromRow :: T.Text -> Int -> [[Any]] -> Column
mkColumnFromRow name i rows =
    case L.find isValue cells of
        Just (Value (_ :: a)) ->
            let collect _ Null = Nothing :: Maybe a
                collect r (Value (v' :: b)) =
                    case testEquality (typeRep @a) (typeRep @b) of
                        Just Refl -> Just v'
                        Nothing -> throw (mismatchAt r (typeRep @b) (typeRep @a))
                maybes = zipWith collect [0 :: Int ..] cells
             in if any isNothing maybes
                    then fromVector (V.fromList maybes)
                    else fromList (catMaybes maybes)
        _ -> fromVector (V.fromList (map (const (Nothing :: Maybe T.Text)) cells))
  where
    cells = zipWith cellAt [0 :: Int ..] rows
    cellAt r row = fromMaybe (throw (missingCellAt r)) (row !? i)
    isValue (Value _) = True
    isValue Null = False
    mismatchAt ::
        forall x y.
        (Typeable x, Typeable y) => Int -> TypeRep x -> TypeRep y -> DataFrameException
    mismatchAt r actual expected =
        TypeMismatchException
            MkTypeErrorContext
                { userType = Right actual
                , expectedType = Right expected
                , errorColumnName = Just (T.unpack name ++ ", row " ++ show r)
                , callingFunctionName = Just "fromRows"
                }
    missingCellAt r =
        InternalException
            ( "fromRows: row "
                <> T.pack (show r)
                <> " has no cell for column "
                <> name
            )

toRowList :: DataFrame -> [[(T.Text, Any)]]
toRowList df =
    let names = map fst (L.sortBy (compare `on` snd) $ M.toList (columnIndices df))
     in map
            (zip names . V.toList . mkRowRep df names)
            [0 .. (fst (dataframeDimensions df) - 1)]

toRowVector :: [T.Text] -> DataFrame -> V.Vector Row
toRowVector names df = V.generate (fst (dataframeDimensions df)) (mkRowRep df names)

rowValue :: forall a. Expr a -> [(T.Text, Any)] -> Maybe a
rowValue (Col name) row = lookup name row >>= fromAny @a
rowValue _ _ = error "Can only get rowValue of column reference"

colIndexAny :: Column -> Int -> Any
colIndexAny (Column (LNullable inner) pa) i =
    maybe Null Value (indexLogical (LNullable inner) pa i)
colIndexAny (Column lt pa) i = Value (indexLogical lt pa i)

mkRowFromArgs :: [T.Text] -> DataFrame -> Int -> Row
mkRowFromArgs names df i = V.map get (V.fromList names)
  where
    get name = case getColumn name df of
        Nothing ->
            throw $
                ColumnsNotFoundException
                    [name]
                    "[INTERNAL] mkRowFromArgs"
                    (M.keys $ columnIndices df)
        Just col -> colIndexAny col i

mkRowRep :: DataFrame -> [T.Text] -> Int -> Row
mkRowRep df names i = V.generate (L.length names) (\index -> get (names' V.! index))
  where
    names' = V.fromList names
    throwError name =
        error $
            "Column "
                ++ T.unpack name
                ++ " has less items than "
                ++ "the other columns at index "
                ++ show i
    get name = case getColumn name df of
        Just col
            | i < columnLength col -> colIndexAny col i
            | otherwise -> throwError name
        Nothing ->
            throw $ ColumnsNotFoundException [name] "mkRowRep" (M.keys $ columnIndices df)
