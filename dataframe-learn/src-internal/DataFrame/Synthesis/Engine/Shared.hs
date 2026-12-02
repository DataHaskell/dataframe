{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Evaluate many expressions over one frame, computing shared parts once.
module DataFrame.Synthesis.Engine.Shared (
    Shared,
    newShared,
    evalShared,
) where

import qualified Data.Map as M
import qualified Data.Text as T
import qualified Data.Vector as V

import DataFrame.Internal.Column (Column, Columnable)
import DataFrame.Internal.DataFrame (DataFrame, insertColumn)
import DataFrame.Internal.Expression (Expr (..), structuralKey)
import DataFrame.Synthesis.Engine.Types (evalKept)

-- | The frame plus the columns already computed for sub-expressions.
data Shared = Shared
    { shFrame :: !DataFrame
    , shNames :: !(M.Map String T.Text)
    -- ^ Computed parts that are in the frame, by structural key.
    , shRoots :: !(M.Map String Column)
    -- ^ Whole expressions computed so far, added to the frame on reuse.
    }

newShared :: DataFrame -> Shared
newShared df = Shared df M.empty M.empty

-- | An expression's value on every row, or Nothing where evaluation fails.
evalShared ::
    forall a. (Columnable a) => Shared -> Expr a -> (Shared, Maybe (V.Vector a))
evalShared s0 expr =
    let (s1, e) = parts s0 expr
     in case evalKept (shFrame s1) e of
            Nothing -> (s1, Nothing)
            Just (col, vec, _) -> (remember s1 e col, Just vec)
  where
    remember s e col = case structuralKey e of
        Just key -> s{shRoots = M.insert key col (shRoots s)}
        Nothing -> s

-- | Replace each operand by a reference to its computed column.
parts :: Shared -> Expr a -> (Shared, Expr a)
parts s expr = case expr of
    Unary op x ->
        let (s1, x') = operand s x
         in (s1, Unary op x')
    Binary op l r ->
        let (s1, l') = operand s l
            (s2, r') = operand s1 r
         in (s2, Binary op l' r')
    _ -> (s, expr)

-- | A column reference for the operand, or the operand if it has no key.
operand :: forall x. (Columnable x) => Shared -> Expr x -> (Shared, Expr x)
operand s expr = case expr of
    Col{} -> (s, expr)
    Lit{} -> (s, expr)
    _ ->
        let (s1, e) = parts s expr
         in case structuralKey e of
                Nothing -> (s1, e)
                Just key -> case M.lookup key (shNames s1) of
                    Just name -> (s1, Col name)
                    Nothing -> case column s1 key e of
                        Nothing -> (s1, e)
                        Just col -> add s1 key col
  where
    column s' key e = case M.lookup key (shRoots s') of
        Just col -> Just col
        Nothing -> (\(col, _, _) -> col) <$> evalKept (shFrame s') e
    add s' key col =
        let name = "__synth_shared_" <> T.pack (show (M.size (shNames s')))
         in ( s'
                { shFrame = insertColumn name col (shFrame s')
                , shNames = M.insert key name (shNames s')
                }
            , Col name
            )
