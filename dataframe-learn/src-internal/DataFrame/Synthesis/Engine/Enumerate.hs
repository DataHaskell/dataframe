{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Multi-sorted bottom-up enumerator with FNV-1a observational equivalence.
module DataFrame.Synthesis.Engine.Enumerate (
    MultiBank (..),
    EnumStatus (..),
    EnumResult (..),
    EnumState (..),
    EnumCursor (..),
    Goal (..),
    lookupEntries,
    lookupEntriesUpTo,
    enumerateBank,
    enumerateGoal,
    initEnumCursor,
    advanceEnumCursor,
    detectColumnLeaves,
    buildSeedContext,
) where

import Data.Dynamic (Dynamic, fromDynamic, toDyn)
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.IntMap.Strict as IM
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, isJust)
import Data.Proxy (Proxy (..))
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import Type.Reflection (SomeTypeRep (..), Typeable, typeRep)

import DataFrame.Expression.Operators (ifThenElse)
import DataFrame.Expression.Optimize (optimizeExpr)
import DataFrame.Internal.Column (
    Column,
    Columnable,
    fromList,
    hasElemType,
    toDoubleVector,
    toVector,
 )
import DataFrame.Internal.DataFrame (
    DataFrame,
    dataframeDimensions,
    fromColumns,
    getColumn,
 )
import DataFrame.Internal.Expression (
    Expr (..),
    SomeExpr (..),
    substituteColumns,
    unaryName,
 )
import DataFrame.Synthesis.Engine.Types (
    BankEntry (..),
    SynthesisConfig (..),
    costOfExpr,
    evalHashed,
 )
import DataFrame.Synthesis.Internal.Grammar (
    Commutativity (..),
    ConstantConfig (..),
    Grammar (..),
    GrammarRule (..),
    OpName (..),
    SeedContext (..),
    Weight (..),
 )

-- | Per-type DP bank indexed by integer cost layer plus OE hash set.
data TypedBank a = TypedBank
    { tbLayers :: !(IM.IntMap [BankEntry a])
    , tbLayerSizes :: !(IM.IntMap Int)
    , tbHashes :: !(S.Set Word64)
    , tbCount :: !Int
    }

emptyTypedBank :: TypedBank a
emptyTypedBank = TypedBank IM.empty IM.empty S.empty 0

-- | Multi-sorted bank mapping each runtime SomeTypeRep to its TypedBank.
newtype MultiBank = MultiBank (M.Map SomeTypeRep Dynamic)

emptyMultiBank :: MultiBank
emptyMultiBank = MultiBank M.empty

-- | Whether enumeration explored every cost layer or hit a budget limit.
data EnumStatus
    = SearchExhausted
    | SearchBudgetHit
    deriving (Eq, Ord, Show)

-- | The bank built so far, and whether every cost layer was explored.
data EnumResult = EnumResult
    { enumBank :: !MultiBank
    , enumStatus :: !EnumStatus
    }

-- | Whether dataset-seeded productions should be expanded before enumeration.
data SeededPolicy
    = ExpandSeeded
    | SkipSeeded
    deriving (Eq, Ord, Show)

-- | Mutable-style accumulator threaded through bottom-up bank insertion.
data EnumState = EnumState
    { esBank :: !MultiBank
    , esRemainingEvals :: !Int
    , esRemainingRaw :: !Int
    , esAllocatedBytes :: !Int
    }

-- | Result of attempting to insert a batch of candidate expressions.
data InsertStep
    = BudgetHit !MultiBank
    | Continue !EnumState

lookupTypedBank :: forall a. (Typeable a) => MultiBank -> TypedBank a
lookupTypedBank (MultiBank m) =
    fromMaybe emptyTypedBank $ do
        dyn <- M.lookup (SomeTypeRep (typeRep @a)) m
        fromDynamic dyn

putTypedBank :: forall a. (Typeable a) => TypedBank a -> MultiBank -> MultiBank
putTypedBank tb (MultiBank m) =
    MultiBank (M.insert (SomeTypeRep (typeRep @a)) (toDyn tb) m)

-- | All memoized entries of type @a@ in increasing cost order.
lookupEntries :: forall a. (Typeable a) => MultiBank -> [BankEntry a]
lookupEntries mb =
    concatMap snd (IM.toAscList (tbLayers (lookupTypedBank @a mb)))

-- | All memoized entries of type @a@ with cost <= @maxC@.
lookupEntriesUpTo :: forall a. (Typeable a) => Int -> MultiBank -> [BankEntry a]
lookupEntriesUpTo maxC mb =
    concat
        [ es
        | (c, es) <- IM.toAscList (tbLayers (lookupTypedBank @a mb))
        , c <= maxC
        ]

lookupAtCost :: forall a. (Typeable a) => Int -> MultiBank -> [BankEntry a]
lookupAtCost c mb = IM.findWithDefault [] c (tbLayers (lookupTypedBank @a mb))

-- | Build SeedContext for dynamic PSeeded productions.
buildSeedContext ::
    DataFrame ->
    [T.Text] ->
    [T.Text] ->
    Maybe (VU.Vector Double) ->
    SeedContext
buildSeedContext df inputCols textOuts mDoubleTgt =
    SeedContext
        { sctxFrame = df
        , sctxInputCols = inputCols
        , sctxInputTexts = rowTexts
        , sctxFlatInputTexts = concat textColLists
        , sctxTextOutputs = textOuts
        , sctxDoubleCols = doubleCols
        , sctxDoubleTarget = mDoubleTgt
        }
  where
    textColLists =
        [ V.toList vec
        | nm <- inputCols
        , Just col <- [getColumn nm df]
        , Right vec <- [toVector @T.Text @V.Vector col]
        ]
    rowTexts = L.transpose textColLists
    doubleCols =
        [ (nm, vec)
        | nm <- inputCols
        , Just col <- [getColumn nm df]
        , Right vec <- [toDoubleVector col]
        ]

-- | Detect typed Col leaves from a DataFrame's named columns.
detectColumnLeaves :: DataFrame -> [T.Text] -> [SomeExpr]
detectColumnLeaves df names =
    catMaybes
        [ getColumn nm df >>= colToExpr nm
        | nm <- names
        ]
  where
    colToExpr :: T.Text -> Column -> Maybe SomeExpr
    colToExpr nm col
        | hasElemType @Int col = Just (SomeExpr (Col @Int nm))
        | hasElemType @Double col = Just (SomeExpr (Col @Double nm))
        | hasElemType @Bool col = Just (SomeExpr (Col @Bool nm))
        | hasElemType @T.Text col = Just (SomeExpr (Col @T.Text nm))
        | hasElemType @Float col = Just (SomeExpr (Col @Float nm))
        | hasElemType @Int8 col = Just (SomeExpr (Col @Int8 nm))
        | hasElemType @Int16 col = Just (SomeExpr (Col @Int16 nm))
        | hasElemType @Int32 col = Just (SomeExpr (Col @Int32 nm))
        | hasElemType @Int64 col = Just (SomeExpr (Col @Int64 nm))
        | hasElemType @Word col = Just (SomeExpr (Col @Word nm))
        | hasElemType @Word8 col = Just (SomeExpr (Col @Word8 nm))
        | hasElemType @Word16 col = Just (SomeExpr (Col @Word16 nm))
        | hasElemType @Word32 col = Just (SomeExpr (Col @Word32 nm))
        | hasElemType @Word64 col = Just (SomeExpr (Col @Word64 nm))
        | hasElemType @Integer col = Just (SomeExpr (Col @Integer nm))
        | hasElemType @Char col = Just (SomeExpr (Col @Char nm))
        | hasElemType @String col = Just (SomeExpr (Col @String nm))
        | hasElemType @[Int] col = Just (SomeExpr (Col @[Int] nm))
        | hasElemType @[Double] col = Just (SomeExpr (Col @[Double] nm))
        | hasElemType @[Bool] col = Just (SomeExpr (Col @[Bool] nm))
        | hasElemType @[T.Text] col = Just (SomeExpr (Col @[T.Text] nm))
        | hasElemType @(Maybe Int) col = Just (SomeExpr (Col @(Maybe Int) nm))
        | hasElemType @(Maybe Double) col = Just (SomeExpr (Col @(Maybe Double) nm))
        | hasElemType @(Maybe Bool) col = Just (SomeExpr (Col @(Maybe Bool) nm))
        | hasElemType @(Maybe T.Text) col = Just (SomeExpr (Col @(Maybe T.Text) nm))
        | otherwise = Nothing

-- | A test on output columns of one type; passing entries bypass the cap.
data Goal = forall a. (Columnable a) => Goal (V.Vector a -> Bool)

-- | 'enumerateGoal' with no goal.
enumerateBank ::
    SynthesisConfig -> Grammar -> SeedContext -> DataFrame -> EnumResult
enumerateBank = enumerateGoal Nothing

-- | Incremental cursor carrying the bank and budget across deepening rounds.
data EnumCursor = EnumCursor
    { ecState :: !EnumState
    , ecNextCost :: !Int
    , ecRules :: ![GrammarRule]
    , ecStatus :: !EnumStatus
    }

-- | Initialize a deepening cursor by expanding rules and seeding layer 1.
initEnumCursor ::
    Maybe Goal ->
    SynthesisConfig ->
    Grammar ->
    SeedContext ->
    DataFrame ->
    EnumCursor
initEnumCursor goal cfg grammar seedCtx evalDf
    | scMaxSize cfg <= 0 =
        EnumCursor
            (EnumState emptyMultiBank (scMaxEvaluations cfg) rawCap 0)
            2
            []
            SearchExhausted
    | upfrontBytes > scMaxAllocBytes cfg =
        EnumCursor (EnumState emptyMultiBank 0 0 upfrontBytes) 2 [] SearchBudgetHit
    | otherwise =
        case foldInsertLayer
            goal
            cfg
            evalDf
            (scMaxSize cfg)
            seedItems
            (EnumState emptyMultiBank (scMaxEvaluations cfg) rawCap 0) of
            BudgetHit mb ->
                EnumCursor
                    (EnumState mb 0 0 (scMaxAllocBytes cfg))
                    2
                    expandedRules
                    SearchBudgetHit
            Continue st1 ->
                EnumCursor st1 2 expandedRules SearchExhausted
  where
    rawCap =
        let n = scMaxEvaluations cfg
         in if n > maxBound `div` 4 then maxBound else n * 4
    (nRows, _) = dataframeDimensions evalDf
    colLeaves = detectColumnLeaves evalDf (sctxInputCols seedCtx)
    nBaseLeaves = length colLeaves + length (gConstants grammar)
    upfrontBytes =
        max 1 nBaseLeaves * max 1 (scBankCap cfg) * max 1 nRows * 16
    seededPolicy =
        if cdMineDiscrete (gConstantConfig grammar)
            then ExpandSeeded
            else SkipSeeded
    expandedRules = expandRules seededPolicy seedCtx (gRules grammar)
    seedItems =
        [(1, se) | se <- colLeaves]
            ++ [(max 1 (unWeight w), SomeExpr e) | LeafRule _ w e <- expandedRules]
            ++ [(1, se) | se <- gConstants grammar]

-- | Advance cursor up to @targetMaxSize@ without re-enumerating earlier layers.
advanceEnumCursor ::
    Maybe Goal ->
    SynthesisConfig ->
    Grammar ->
    DataFrame ->
    Int ->
    EnumCursor ->
    EnumCursor
advanceEnumCursor goal cfg grammar evalDf targetMaxSize cur
    | ecStatus cur == SearchBudgetHit = cur
    | otherwise = expandFrom (ecNextCost cur) (ecState cur)
  where
    maxCost = min targetMaxSize (scMaxSize cfg)
    globalMax = scMaxSize cfg
    rules = ecRules cur
    expandFrom !cost st@(EnumState !mb _ _ _)
        | cost > maxCost =
            cur{ecState = st, ecNextCost = cost, ecStatus = SearchExhausted}
        | otherwise =
            let activeRules = filterByTypeReach goal rules (globalMax - cost)
             in -- Interleave rules so a full layer starves none of them.
                case foldInsertLayer
                    goal
                    cfg
                    evalDf
                    maxCost
                    (concat (L.transpose (map (applyRuleAt cfg grammar evalDf cost mb) activeRules)))
                    st of
                    BudgetHit partial ->
                        cur
                            { ecState = EnumState partial 0 0 (esAllocatedBytes st)
                            , ecNextCost = cost
                            , ecStatus = SearchBudgetHit
                            }
                    Continue st' -> expandFrom (cost + 1) st'

-- | Enumerate observationally distinct expressions up to scMaxSize.
enumerateGoal ::
    Maybe Goal ->
    SynthesisConfig ->
    Grammar ->
    SeedContext ->
    DataFrame ->
    EnumResult
enumerateGoal goal cfg grammar seedCtx evalDf =
    let cur0 = initEnumCursor goal cfg grammar seedCtx evalDf
        cur1 = advanceEnumCursor goal cfg grammar evalDf (scMaxSize cfg) cur0
     in EnumResult (esBank (ecState cur1)) (ecStatus cur1)

foldInsertLayer ::
    Maybe Goal ->
    SynthesisConfig ->
    DataFrame ->
    Int ->
    [(Int, SomeExpr)] ->
    EnumState ->
    InsertStep
foldInsertLayer goal cfg evalDf maxCost = go
  where
    meetsGoalType :: forall b. (Typeable b) => Proxy b -> Bool
    meetsGoalType _ = case goal of
        Just (Goal (_ :: V.Vector g -> Bool)) ->
            isJust (testEquality (typeRep @g) (typeRep @b))
        Nothing -> False
    go [] !st = Continue st
    go ((layerCost, SomeExpr (expr :: Expr b)) : rest) (EnumState !mb !remEvals !remRaw !allocB)
        | remEvals <= 0 || remRaw <= 0 || allocB > scMaxAllocBytes cfg = BudgetHit mb
        | full && not goalTyped = go rest (EnumState mb remEvals remRaw allocB)
        | actualCost > maxCost = go rest (EnumState mb remEvals remRaw allocB)
        | otherwise = case evalHashed evalDf expr of
            Nothing -> go rest (EnumState mb (remEvals - 1) (remRaw - 1) allocB)
            Just (outVec, h)
                | S.member h (tbHashes tb) ->
                    -- Do not charge OE duplicates to the novel eval budget.
                    go rest (EnumState mb remEvals (remRaw - 1) allocB)
                | full && not (meetsGoal outVec) ->
                    go rest (EnumState mb (remEvals - 1) (remRaw - 1) allocB)
                | otherwise ->
                    let entry = BankEntry expr actualCost outVec h
                        tb' =
                            TypedBank
                                { tbLayers =
                                    IM.insertWith
                                        (flip (++))
                                        layerCost
                                        [entry]
                                        (tbLayers tb)
                                , tbLayerSizes =
                                    IM.insertWith (+) layerCost 1 (tbLayerSizes tb)
                                , tbHashes = S.insert h (tbHashes tb)
                                , tbCount = tbCount tb + 1
                                }
                        entryBytes = 128 + V.length outVec * 16
                     in go
                            rest
                            ( EnumState
                                (putTypedBank tb' mb)
                                (remEvals - 1)
                                (remRaw - 1)
                                (allocB + entryBytes)
                            )
      where
        actualCost = max layerCost (costOfExpr (scCost cfg) expr)
        tb = lookupTypedBank mb
        full = IM.findWithDefault 0 layerCost (tbLayerSizes tb) >= scBankCap cfg
        goalTyped = meetsGoalType (Proxy :: Proxy b)
        meetsGoal :: V.Vector b -> Bool
        meetsGoal v = case goal of
            Just (Goal (test :: V.Vector g -> Bool))
                | Just Refl <- testEquality (typeRep @g) (typeRep @b) -> test v
            _ -> False

applyRuleAt ::
    SynthesisConfig ->
    Grammar ->
    DataFrame ->
    Int ->
    MultiBank ->
    GrammarRule ->
    [(Int, SomeExpr)]
applyRuleAt cfg grammar _evalDf targetCost mb rule = case rule of
    LeafRule{} -> []
    DataSeededRule{} -> []
    UnaryRule name (Weight opCost) (fn :: Expr a -> Expr b) ->
        let argCost = targetCost - max 1 opCost
         in [ (targetCost, SomeExpr (fn (beExpr x)))
            | argCost >= 1
            , x <- lookupAtCost @a argCost mb
            , not (redundantUnary name (beExpr x))
            ]
    BinaryRule _ (Weight opCost) comm (fn :: Expr a -> Expr b -> Expr c) ->
        let remCost = targetCost - max 1 opCost
            isCommutative = comm == Commutative
            sameArgTypes = SomeTypeRep (typeRep @a) == SomeTypeRep (typeRep @b)
         in [ (targetCost, SomeExpr (fn (beExpr l) (beExpr r)))
            | c1 <- [1 .. remCost - 1]
            , let c2 = remCost - c1
            , not (isCommutative && sameArgTypes && c1 > c2)
            , (idxL, l) <- zip [0 :: Int ..] (lookupAtCost @a c1 mb)
            , (idxR, r) <- zip [0 :: Int ..] (lookupAtCost @b c2 mb)
            , not (isCommutative && sameArgTypes && c1 == c2 && idxL > idxR)
            ]
    TernaryRule name (Weight opCost) (fn :: Expr a -> Expr b -> Expr c -> Expr d) ->
        let remCost = targetCost - max 1 opCost
            isSub = name == "substring"
            cap = if isSub then 32 else 16
            rankArg :: forall t. (Eq t) => [BankEntry t] -> [BankEntry t]
            rankArg =
                takeList cap
                    . L.sortOn (\b -> (isConstVec (beOut b), beCost b))
         in [ (targetCost, SomeExpr (fn (beExpr x) (beExpr y) (beExpr z)))
            | c1 <- [1 .. remCost - 2]
            , c2 <- [1 .. remCost - c1 - 1]
            , let c3 = remCost - c1 - c2
            , c3 >= 1
            , x <- rankArg (lookupAtCost @a c1 mb)
            , y <- rankArg (lookupAtCost @b c2 mb)
            , z <- rankArg (lookupAtCost @c c3 mb)
            , not isSub || validSubstringArgs (beOut x) (beOut y) (beOut z)
            ]
    ConditionalRule (Weight opCost) (_ :: proxy a) ->
        let remCost = targetCost - max 1 opCost
         in [ (targetCost, SomeExpr (ifThenElse (beExpr c) (beExpr t) (beExpr e)))
            | cc <- [1 .. min 5 (remCost - 2)]
            , tc <- [1 .. remCost - cc - 1]
            , let ec = remCost - cc - tc
            , ec >= 1
            , c <- takeList 24 (lookupAtCost @Bool cc mb)
            , not (isConstantBool (beOut c))
            , t <- takeList 24 (lookupAtCost @a tc mb)
            , e <- takeList 24 (lookupAtCost @a ec mb)
            , beHash t /= beHash e
            ]
    ListCombinatorRule
        _
        (Weight opCost)
        (comb :: (Expr a -> Expr b) -> Expr [a] -> Expr d) ->
            let remCost = targetCost - max 1 opCost
             in [ (targetCost, SomeExpr (comb fn (beExpr xs)))
                | listCost <- [1 .. remCost - 1]
                , let bodyBudget = min 6 (remCost - listCost)
                , bodyBudget >= 1
                , xs <- lookupAtCost @[a] listCost mb
                , (bCost, fn) <- buildElemFunctions @a @b cfg grammar bodyBudget (beOut xs)
                , bCost == remCost - listCost
                ]

buildElemFunctions ::
    forall a b.
    (Columnable a, Columnable b) =>
    SynthesisConfig ->
    Grammar ->
    Int ->
    V.Vector [a] ->
    [(Int, Expr a -> Expr b)]
buildElemFunctions cfg grammar maxBody listVec =
    let observed = takeList 24 (concat (V.toList listVec))
        elemVals =
            if null observed
                then fallbackElems @a
                else observed
        elemDf = fromColumns [("__elem", fromList elemVals)]
        miniCfg =
            defaultMiniCfg
                { scMaxSize = maxBody
                , scBankCap = 96
                }
        miniGrammar =
            Grammar
                { gRules = filter isFirstOrder (gRules grammar)
                , gConstants = gConstants grammar
                , gConstantConfig = gConstantConfig grammar
                }
        miniCtx = buildSeedContext elemDf ["__elem"] [] Nothing
     in let miniMb = enumBank (enumerateBank miniCfg miniGrammar miniCtx elemDf)
         in [ ( beCost entry
              , \v ->
                    substituteColumns
                        (M.singleton "__elem" (SomeExpr v))
                        canonBody
              )
            | entry <- lookupEntriesUpTo @b maxBody miniMb
            , not (isConstVec (beOut entry))
            , let canonBody = optimizeExpr (beExpr entry)
            ]
  where
    defaultMiniCfg =
        cfg
            { scMaxSize = 5
            , scBankCap = 48
            , scAlternatives = 1
            , scMaxEvaluations = 12000
            }

expandRules :: SeededPolicy -> SeedContext -> [GrammarRule] -> [GrammarRule]
expandRules policy ctx = concatMap step
  where
    step (DataSeededRule _ mk) = case policy of
        ExpandSeeded -> concatMap step (mk ctx)
        SkipSeeded -> []
    step r = [r]

isFirstOrder :: GrammarRule -> Bool
isFirstOrder ListCombinatorRule{} = False
isFirstOrder DataSeededRule{} = False
isFirstOrder _ = True

isConstantBool :: V.Vector Bool -> Bool
isConstantBool v = V.null v || V.all id v || V.all not v

isConstVec :: (Eq a) => V.Vector a -> Bool
isConstVec v
    | V.length v <= 1 = False
    | otherwise = let h = V.head v in V.all (== h) v

-- | Guard @substring i j s@ to valid, non-trivial bounds on evaluated vectors.
validSubstringArgs ::
    forall a b c.
    (Typeable a, Typeable b, Typeable c) =>
    V.Vector a ->
    V.Vector b ->
    V.Vector c ->
    Bool
validSubstringArgs vx vy vz
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int)
    , Just Refl <- testEquality (typeRep @b) (typeRep @Int)
    , Just Refl <- testEquality (typeRep @c) (typeRep @T.Text) =
        let n = min (V.length vx) (min (V.length vy) (V.length vz))
            go !i !anyNonEmpty !anyStrict
                | i >= n = anyNonEmpty && anyStrict
                | otherwise =
                    let lo = vx V.! i
                        hi = vy V.! i
                        len = T.length (vz V.! i)
                        hiC = min hi len
                     in lo >= 0
                            && hi >= lo
                            && go (i + 1) (anyNonEmpty || hiC > lo) (anyStrict || lo > 0 || hiC < len)
         in n > 0 && go 0 False False
    | otherwise = True

fallbackElems :: forall a. (Typeable a) => [a]
fallbackElems
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) =
        [-3, -2, -1, 0, 1, 2, 3, 4, 5]
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        [-2.0, -1.0, 0.0, 1.0, 2.0, 3.0]
    | Just Refl <- testEquality (typeRep @a) (typeRep @Bool) =
        [False, True]
    | otherwise = []

-- | Keep rules whose output can reach the goal type within @remBudget@ steps.
filterByTypeReach :: Maybe Goal -> [GrammarRule] -> Int -> [GrammarRule]
filterByTypeReach Nothing rules _ = rules
filterByTypeReach (Just (Goal (_ :: V.Vector g -> Bool))) rules remBudget =
    let hasCond = any isCondRule rules
        roots =
            S.fromList $
                SomeTypeRep (typeRep @g)
                    : [SomeTypeRep (typeRep @Bool) | hasCond]
        stepReach acc =
            S.union acc $
                S.fromList
                    [ argT
                    | r <- rules
                    , Just resT <- [ruleResultType r]
                    , S.member resT acc
                    , argT <- ruleArgTypes r
                    ]
        reachSteps 0 s = s
        reachSteps k s =
            let s' = stepReach s
             in if S.size s' == S.size s then s else reachSteps (k - 1) s'
        allowed = reachSteps (max 0 remBudget) roots
     in [ r
        | r <- rules
        , maybe True (`S.member` allowed) (ruleResultType r)
        ]
  where
    isCondRule ConditionalRule{} = True
    isCondRule _ = False

ruleResultType :: GrammarRule -> Maybe SomeTypeRep
ruleResultType r = case r of
    LeafRule _ _ (_ :: Expr a) -> Just (SomeTypeRep (typeRep @a))
    UnaryRule _ _ (_ :: Expr a -> Expr b) -> Just (SomeTypeRep (typeRep @b))
    BinaryRule _ _ _ (_ :: Expr a -> Expr b -> Expr c) -> Just (SomeTypeRep (typeRep @c))
    TernaryRule _ _ (_ :: Expr a -> Expr b -> Expr c -> Expr d) -> Just (SomeTypeRep (typeRep @d))
    ConditionalRule _ (_ :: Proxy a) -> Just (SomeTypeRep (typeRep @a))
    ListCombinatorRule _ _ (_ :: (Expr a -> Expr b) -> Expr [a] -> Expr d) -> Just (SomeTypeRep (typeRep @d))
    DataSeededRule{} -> Nothing

ruleArgTypes :: GrammarRule -> [SomeTypeRep]
ruleArgTypes r = case r of
    LeafRule{} -> []
    UnaryRule _ _ (_ :: Expr a -> Expr b) -> [SomeTypeRep (typeRep @a)]
    BinaryRule _ _ _ (_ :: Expr a -> Expr b -> Expr c) ->
        [SomeTypeRep (typeRep @a), SomeTypeRep (typeRep @b)]
    TernaryRule _ _ (_ :: Expr a -> Expr b -> Expr c -> Expr d) ->
        [SomeTypeRep (typeRep @a), SomeTypeRep (typeRep @b), SomeTypeRep (typeRep @c)]
    ConditionalRule _ (_ :: Proxy a) ->
        [SomeTypeRep (typeRep @Bool), SomeTypeRep (typeRep @a)]
    ListCombinatorRule _ _ (_ :: (Expr a -> Expr b) -> Expr [a] -> Expr d) ->
        [SomeTypeRep (typeRep @[a])]
    DataSeededRule{} -> []

-- | Normal-form guard skipping idempotent or absorbing unary nestings.
redundantUnary :: OpName -> Expr a -> Bool
redundantUnary (OpName outer) expr = case expr of
    Unary op _ ->
        let inner = unaryName op
         in case outer of
                "toLower" -> inner `elem` ["toLower", "toUpper", "toTitle", "digits"]
                "toUpper" -> inner `elem` ["toLower", "toUpper", "toTitle", "digits"]
                "toTitle" -> inner `elem` ["toLower", "toUpper", "toTitle", "digits"]
                "strip" -> inner `elem` ["strip", "collapseSpaces", "digits"]
                "collapseSpaces" -> inner `elem` ["collapseSpaces", "digits"]
                "digits" -> inner `elem` ["digits", "toLower", "toUpper", "toTitle"]
                "not" -> inner == "not"
                _ -> False
    _ -> False

takeList :: Int -> [x] -> [x]
takeList = L.take
