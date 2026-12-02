{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Core synthesis configuration, outcomes, verdicts, and bank types.
module DataFrame.Synthesis.Engine.Types (
    Strategy (..),
    CostModel (..),
    SynthesisConfig (..),
    defaultSynthesisConfig,
    Verdict (..),
    isProven,
    Candidate (..),
    Outcome (..),
    BankEntry (..),
    costOfExpr,
    evalVectorOn,
    evalRowSafe,
    evalHashed,
    evalKept,
    fnvHashVector,
    sampleRows,
    sampleFrame,
    sameValue,
) where

import Control.Applicative ((<|>))
import Control.Exception (
    SomeAsyncException (..),
    SomeException,
    catch,
    evaluate,
    fromException,
    throwIO,
 )
import Data.Bits (Bits (..), xor)
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.IntSet as IS
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe)
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Float (castDoubleToWord64, castFloatToWord32)
import System.IO.Unsafe (unsafePerformIO)
import Type.Reflection (Typeable, typeRep)

import DataFrame.Internal.Column (
    Column,
    Columnable,
    TypedColumn (..),
    toVector,
 )
import DataFrame.Internal.DataFrame (DataFrame, dataframeDimensions)
import DataFrame.Internal.Expression (
    BinaryOp (..),
    Expr (..),
    UnaryOp (..),
    binOpName,
    builtinOf,
    foldChildren,
    primName,
    unOpName,
 )
import DataFrame.Internal.Interpreter (interpret)
import DataFrame.Operations.Subset (selectRows)
import DataFrame.Synthesis.Internal.Spec (LossObjective (..))

-- | Search strategy used by 'synthesize'.
data Strategy
    = -- | Adaptive dispatch: deductive strings, constants, enumeration, STUN.
      Adaptive
    | -- | Pure bottom-up observational-equivalence enumeration.
      Enumerative
    | -- | Enumeration followed by STUN conditional unification.
      Piecewise
    | -- | Counterexample-guided loop over 'Grid' or 'Sampled' domains.
      Cegis
    deriving (Eq, Ord, Show)

-- | Complexity objective used to rank candidate programs.
data CostModel
    = -- | Total AST node count ('eSize').
      SizeCost
    | -- | Expression tree height.
      HeightCost
    | -- | Operator weights by name (defaulting to 1 for unlisted nodes).
      WeightedCost ![(T.Text, Int)]
    deriving (Eq, Ord, Show)

-- | Hyperparameters controlling synthesis search space and resource limits.
data SynthesisConfig = SynthesisConfig
    { scMaxSize :: !Int
    -- ^ Maximum AST cost layer to enumerate (default 11).
    , scBankCap :: !Int
    -- ^ Max observationally distinct programs retained per type and cost (400).
    , scStrategy :: !Strategy
    -- ^ Search algorithm ('Adaptive' by default).
    , scCost :: !CostModel
    -- ^ Ranking cost model ('SizeCost' by default).
    , scAlternatives :: !Int
    -- ^ Extra ranked candidates returned in 'Solved' (default 4).
    , scSeed :: !Int
    -- ^ Deterministic PRNG seed for 'Sampled' domains (default 42).
    , scMaxEvaluations :: !Int
    -- ^ Hard cap on candidate evaluations before returning 'BudgetExceeded'.
    , scMaxAllocBytes :: !Int
    -- ^ Hard cap on estimated bank memory bytes (default 2 GiB).
    , scObjective :: !LossObjective
    -- ^ What 'fit' maximises ('PearsonR2' by default).
    , scFrontMargin :: !Double
    -- ^ Relative gain a larger program needs to join a front (default 0.02).
    }
    deriving (Eq, Show)

-- | Sensible defaults balancing sub-second interactivity and expressiveness.
defaultSynthesisConfig :: SynthesisConfig
defaultSynthesisConfig =
    SynthesisConfig
        { scMaxSize = 11
        , scBankCap = 400
        , scStrategy = Adaptive
        , scCost = SizeCost
        , scAlternatives = 4
        , scSeed = 42
        , scMaxEvaluations = 50000
        , scMaxAllocBytes = 2 * 1024 * 1024 * 1024
        , scObjective = PearsonR2
        , scFrontMargin = 0.02
        }

-- | Verification certificate attached to a 'Candidate'.
data Verdict
    = -- | Exhaustively verified on 'Grid' or algebraically proven via 'hegg'.
      Proven
    | -- | Passed all @n@ checked rows ('Rows', 'ExamplesOnly', or 'Sampled').
      HoldsOn !Int
    | -- | Statistical objective score ('PearsonR2', 'MutualInfo', or 'NegMSE').
      Score !Double
    | -- | Falsified on the attached counterexample 'DataFrame' rows.
      Refuted DataFrame
    | -- | Not checked against an external domain.
      Unchecked
    deriving (Eq, Show)

-- | True only when the candidate carries an exhaustive or algebraic proof.
isProven :: Verdict -> Bool
isProven Proven = True
isProven _ = False

-- | A ranked synthesized program along with its cost and verification verdict.
data Candidate p = Candidate
    { candProgram :: !p
    , candCost :: !Int
    , candVerdict :: !Verdict
    }
    deriving (Eq, Show)

-- | Result of a synthesis, completion, repair, or superoptimization query.
data Outcome p
    = -- | Best candidate plus up to 'scAlternatives' consistent alternatives.
      Solved !(Candidate p) ![Candidate p]
    | -- | Multiple top programs agree on labelled rows; 1-row DataFrame splits.
      Ambiguous ![Candidate p] !DataFrame
    | -- | Search space exhausted with no valid program within 'scMaxSize'.
      NoProgram
    | -- | Stopped because 'scMaxEvaluations' or 'scMaxAllocBytes' was exceeded.
      BudgetExceeded
    | -- | Stopped because the microsecond wall-clock budget expired.
      TimedOut
    deriving (Eq, Show)

-- | A memoized typed expression in the bottom-up bank with its output vector.
data BankEntry a = BankEntry
    { beExpr :: !(Expr a)
    , beCost :: !Int
    , beOut :: !(V.Vector a)
    , beHash :: !Word64
    }

-- | Compute the integer cost of an 'Expr' under a 'CostModel'.
costOfExpr :: CostModel -> Expr a -> Int
costOfExpr SizeCost e = size e
  where
    -- Application and binder nodes are plumbing, not program content.
    size :: Expr x -> Int
    size x =
        let kids = sum (foldChildren (\c -> [size c]) x)
         in case x of
                App{} -> kids
                Lam{} -> kids
                _ -> 1 + kids
costOfExpr HeightCost e = height e
  where
    height :: Expr x -> Int
    height x = 1 + maximum (0 : foldChildren (\c -> [height c]) x)
costOfExpr (WeightedCost ws) root = go root
  where
    wMap = M.fromList ws
    go :: Expr x -> Int
    go expr =
        let childSum = sum (foldChildren (\c -> [go c]) expr)
            here = case expr of
                Unary op _ -> case builtinOf (unaryId op) of
                    Just uid -> fromMaybe 1 (M.lookup (unOpName uid) wMap)
                    Nothing -> 1
                Binary op _ _ -> case builtinOf (binaryId op) of
                    Just bid ->
                        fromMaybe
                            1
                            ( M.lookup (binOpName bid) wMap
                                <|> (binarySymbol op >>= (`M.lookup` wMap))
                            )
                    Nothing -> 1
                If{} -> fromMaybe 1 (M.lookup "if" wMap)
                Prim ref _ -> case builtinOf ref of
                    Just pid -> fromMaybe 1 (M.lookup (primName pid) wMap)
                    Nothing -> 1
                _ -> 1
         in here + childSum

-- | Evaluate a candidate expression over a DataFrame into a boxed Vector.
evalVectorOn ::
    forall a. (Columnable a) => DataFrame -> Expr a -> Maybe (V.Vector a)
evalVectorOn df expr = case interpret @a df expr of
    Right (TColumn col) -> either (const Nothing) Just (toVector @a @V.Vector col)
    Left _ -> Nothing

-- | Evaluate a candidate; Nothing if it fails, throws, or is non-finite.
evalRowSafe ::
    forall a. (Columnable a) => DataFrame -> Expr a -> Maybe (V.Vector a)
evalRowSafe df expr = fst <$> evalHashed df expr

-- | 'evalRowSafe' paired with the output's observational-equivalence hash.
evalHashed ::
    forall a. (Columnable a) => DataFrame -> Expr a -> Maybe (V.Vector a, Word64)
evalHashed df expr = (\(_, vec, h) -> (vec, h)) <$> evalKept df expr

-- | 'evalHashed' that also keeps the column the interpreter produced.
evalKept ::
    forall a.
    (Columnable a) =>
    DataFrame -> Expr a -> Maybe (Column, V.Vector a, Word64)
evalKept df expr = unsafePerformIO (run `catch` recover)
  where
    -- Hashing forces every element, so a partial candidate fails here.
    run = evaluate $ case interpret @a df expr of
        Left _ -> Nothing
        Right (TColumn col) -> case toVector @a @V.Vector col of
            Left _ -> Nothing
            Right vec ->
                let !h = fnvHashVector vec
                 in if validValues vec then Just (col, vec, h) else Nothing
    recover :: SomeException -> IO (Maybe (Column, V.Vector a, Word64))
    recover e = case fromException e of
        Just (SomeAsyncException _) -> throwIO e
        Nothing -> pure Nothing
    validValues :: V.Vector a -> Bool
    validValues v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
            V.all (\x -> not (isNaN x) && not (isInfinite x)) v
        | Just Refl <- testEquality (typeRep @a) (typeRep @Float) =
            V.all (\x -> not (isNaN x) && not (isInfinite x)) v
        | otherwise = True

-- | Fast 64-bit FNV-1a observational-equivalence hash of an output column.
fnvHashVector :: forall a. (Typeable a, Eq a, Show a) => V.Vector a -> Word64
fnvHashVector = V.foldl' mixValue 14695981039346656037
  where
    prime :: Word64
    prime = 1099511628211
    -- Words are mixed first: raw FNV over 64-bit words keeps a high bit high.
    step :: Word64 -> Word64 -> Word64
    step !h !w = (h `xor` mix w) * prime
    mix :: Word64 -> Word64
    mix x0 =
        let x1 = (x0 `xor` (x0 `shiftR` 33)) * 0xff51afd7ed558ccd
            x2 = (x1 `xor` (x1 `shiftR` 33)) * 0xc4ceb9fe1a85ec53
         in x2 `xor` (x2 `shiftR` 33)
    mixText :: Word64 -> T.Text -> Word64
    mixText = T.foldl' (\h ch -> step h (fromIntegral (fromEnum ch)))
    mixValue :: Word64 -> a -> Word64
    mixValue !h val
        | Just Refl <- testEquality tr (typeRep @Int) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Int8) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Int16) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Int32) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Int64) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Word) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Word8) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Word16) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Word32) = step h (fromIntegral val)
        | Just Refl <- testEquality tr (typeRep @Word64) = step h val
        | Just Refl <- testEquality tr (typeRep @Bool) =
            step h (if val then 1 else 0)
        | Just Refl <- testEquality tr (typeRep @Double) =
            let d = if val == 0 then 0.0 else val
             in step h (castDoubleToWord64 d)
        | Just Refl <- testEquality tr (typeRep @Float) =
            let f = if val == 0 then 0.0 else val
             in step h (fromIntegral (castFloatToWord32 f))
        | Just Refl <- testEquality tr (typeRep @T.Text) =
            mixText (step (step h 0xFF) (fromIntegral (T.length val))) val
        | otherwise =
            mixText (step h 0xFE) (T.pack (show val))
    tr = typeRep @a

-- | Up to @cap@ row indices: the @keep@ rows first, then evenly spaced rows.
sampleRows :: Int -> [Int] -> Int -> [Int]
sampleRows cap keep n
    | n <= cap = [0 .. n - 1]
    | otherwise = IS.toAscList (IS.union kept spaced)
  where
    -- Spread over the rows to keep, so a sorted frame is not sampled by head.
    kept = IS.fromList (spread (cap - cap `div` 4) keep)
    room = max 0 (cap - IS.size kept)
    spread k xs =
        let m = length xs
            v = V.fromList xs
         in if m <= k then xs else [v V.! ((j * m) `div` k) | j <- [0 .. k - 1]]
    spaced = IS.fromList [(i * n) `div` room | room > 0, i <- [0 .. room - 1]]

-- | A frame of at most @cap@ evenly spaced rows.
sampleFrame :: Int -> DataFrame -> DataFrame
sampleFrame cap df
    | n <= cap = df
    | otherwise = selectRows (sampleRows cap [] n) df
  where
    n = fst (dataframeDimensions df)

-- | Equality on outputs, with a relative tolerance for floating types.
sameValue :: forall a. (Columnable a) => a -> a -> Bool
sameValue x y
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) = close x y
    | Just Refl <- testEquality (typeRep @a) (typeRep @Float) = close x y
    | otherwise = x == y
  where
    close :: (RealFloat b) => b -> b -> Bool
    close u v = abs (u - v) <= 1e-6 * max 1 (abs v)
