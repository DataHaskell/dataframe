{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}

module DataFrame.IO.Parquet.Utils (
    ColumnDescription (..),
    generateColumnDescriptions,
    getColumnNames,
    semanticType,
) where

import Control.Applicative ((<|>))
import Data.Int (Int32)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import qualified Data.Text as T
import DataFrame.IO.Parquet.Thrift
import Pinch (putField)

data ColumnDescription = ColumnDescription
    { colElementType :: !(Maybe ThriftType)
    , maxDefinitionLevel :: !Int32
    , maxRepetitionLevel :: !Int32
    , colLogicalType :: !(Maybe LogicalType)
    , colConvertedType :: !(Maybe ConvertedType)
    , typeLength :: !(Maybe Int32)
    , repeatedDefLevels :: ![Int]
    -- ^ Definition level at each repeated ancestor, outermost first.
    }
    deriving (Show, Eq)

levelContribution :: Maybe FieldRepetitionType -> (Int, Int)
levelContribution = \case
    Just (REPEATED _) -> (1, 1)
    Just (OPTIONAL _) -> (1, 0)
    _ -> (0, 0) -- REQUIRED or absent

data SchemaTree = SchemaTree SchemaElement [SchemaTree]

buildTree :: [SchemaElement] -> (SchemaTree, [SchemaElement])
buildTree [] = error "buildTree: schema ended unexpectedly"
buildTree (se : rest) =
    let n = fromIntegral $ fromMaybe 0 (unField (num_children se)) :: Int
        (children, rest') = buildChildren n rest
     in (SchemaTree se children, rest')

-- | Build a forest of sibling trees from a flat depth-first element list.
buildForest :: [SchemaElement] -> ([SchemaTree], [SchemaElement])
buildForest [] = ([], [])
buildForest xs =
    let (tree, rest') = buildTree xs
        (siblings, rest'') = buildForest rest'
     in (tree : siblings, rest'')

-- | Build exactly @n@ child trees, each consuming only its own subtree.
buildChildren :: Int -> [SchemaElement] -> ([SchemaTree], [SchemaElement])
buildChildren 0 xs = ([], xs)
buildChildren n xs =
    let (child, rest') = buildTree xs
        (siblings, rest'') = buildChildren (n - 1) rest'
     in (child : siblings, rest'')

collectLeaves :: Int -> Int -> [Int] -> SchemaTree -> [ColumnDescription]
collectLeaves defAcc repAcc repDefs (SchemaTree se children) =
    let (dInc, rInc) = levelContribution (unField (repetition_type se))
        defLevel = defAcc + dInc
        repLevel = repAcc + rInc
        -- Definition level reached at each repeated ancestor (innermost first).
        repDefs' = [defLevel | rInc > 0] ++ repDefs
     in case children of
            [] ->
                -- leaf: emit a description
                let pType = unField (schematype se)
                 in [ ColumnDescription
                        pType
                        (fromIntegral defLevel)
                        (fromIntegral repLevel)
                        (semanticType se)
                        (unField (converted_type se))
                        (unField (type_length se))
                        (reverse repDefs')
                    ]
            _ ->
                -- internal node: recurse into children
                concatMap (collectLeaves defLevel repLevel repDefs') children

-- | Resolve logical types, falling back to legacy decimal and UTC timestamps.
semanticType :: SchemaElement -> Maybe LogicalType
semanticType se = unField (logicalType se) <|> legacy
  where
    legacy = case unField (converted_type se) of
        Just (DECIMAL _) -> do
            let s = fromMaybe 0 (unField (scale se))
            p <- unField (precision se)
            if p >= 1 && s >= 0 && s <= p
                then Just (LT_DECIMAL (putField (DecimalType (putField s) (putField p))))
                else Nothing
        Just (TIMESTAMP_MILLIS _) -> timestamp (MILLIS (putField MilliSeconds))
        Just (TIMESTAMP_MICROS _) -> timestamp (MICROS (putField MicroSeconds))
        _ -> Nothing
    timestamp unit =
        Just (LT_TIMESTAMP (putField (TimestampType (putField True) (putField unit))))

generateColumnDescriptions :: [SchemaElement] -> [ColumnDescription]
generateColumnDescriptions [] = []
generateColumnDescriptions (_ : rest) =
    -- drop schema root
    let (forest, _) = buildForest rest
     in concatMap (collectLeaves 0 0 []) forest

-- | Return leaf paths, eliding LIST wrappers and their sole children.
getColumnNames :: [SchemaElement] -> [Text]
getColumnNames = go [] False False . fst . buildForest
  where
    go :: [Text] -> Bool -> Bool -> [SchemaTree] -> [Text]
    go path skipName inList = concatMap node
      where
        node (SchemaTree se children)
            | null children =
                [ T.intercalate "." $
                    if (skipName || (inList && isRepeated se)) && not (null path)
                        then path
                        else path ++ [nameOf se]
                ]
            | inList && isRepeated se =
                if isList se
                    then go path False True children
                    else go path (length children == 1) False children
            | skipName = go path False (isList se) children
            | otherwise = go (path ++ [nameOf se]) False (isList se) children
    nameOf = unField . name
    isRepeated se = case unField (repetition_type se) of
        Just (REPEATED _) -> True
        _ -> False
    isList se = case (unField (converted_type se), unField (logicalType se)) of
        (Just (LIST _), _) -> True
        (_, Just (LT_LIST _)) -> True
        _ -> False
