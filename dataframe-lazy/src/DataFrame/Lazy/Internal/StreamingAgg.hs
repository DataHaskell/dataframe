{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE UnboxedTuples #-}

-- | Pushforward aggregation via fiberwise monoids and DFBN colimits.
module DataFrame.Lazy.Internal.StreamingAgg (
    StreamingAggPlan,
    planStreamingAgg,
    defaultMaxInSituGroups,
    runStreamingAgg,
    runStreamingAggWithLimit,
) where

import Control.Concurrent.Async (mapConcurrently)
import Control.Exception (evaluate, finally)
import Control.Monad (forM_, void, when)
import Control.Monad.ST (RealWorld, stToIO)
import Data.Array.Byte (ByteArray (..), MutableByteArray (..))
import Data.Bits (popCount, unsafeShiftR, (.&.))
import Data.IORef (IORef, modifyIORef', newIORef, readIORef, writeIORef)
import Data.Int (Int32)
import qualified Data.List as L
import qualified Data.Maybe as Maybe
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import Data.Text.Internal (Text (..))
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import GHC.Exts (
    Int (..),
    eqWord64#,
    eqWord8#,
    indexWord8Array#,
    indexWord8ArrayAsWord64#,
    isTrue#,
    readWord8Array#,
    readWord8ArrayAsWord64#,
    (+#),
    (-#),
    (>=#),
 )
import GHC.IO (IO (..))
import System.Directory (removeFile)
import System.IO.Temp (emptySystemTempFile)
import Type.Reflection (TypeRep, typeRep)

import DataFrame.Internal.Algorithms.Hash (fnvOffset, mixBytes, mixInt)
import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import qualified DataFrame.Lazy.IO.Binary as Bin
import qualified DataFrame.Operations.Aggregation as Agg
import qualified DataFrame.Operations.Core as Core

-- | Per-worker distinct-group limit before spilling a partial instance to DFBN.
defaultMaxInSituGroups :: Int
defaultMaxInSituGroups = 262144

blockSize :: Int
blockSize = 4096

initialGroupCap :: Int
initialGroupCap = 1024

-- * Type-Side Fiber Monoid Algebras & Readout Morphisms

-- | Commutative monoid operations over unboxed numeric fibers.
data FiberOp = FMin | FMax | FSum
    deriving (Eq)

-- | Pullback from a row attribute into a 'Double' fiber carrier.
data DoubleSource
    = DoubleCol !T.Text
    | WidenedIntCol !T.Text
    deriving (Eq)

-- | Pullback from a row attribute into an 'Int' fiber carrier.
data IntSource
    = IntCol !T.Text
    | UnitCol !T.Text
    deriving (Eq)

-- | Atomic colimit-preserving fiber monoid specification.
data FiberSpec
    = FiberDouble !T.Text !FiberOp !DoubleSource
    | FiberInt !T.Text !FiberOp !IntSource
    deriving (Eq)

-- | Post-colimit readout natural transformation into output columns.
data Readout
    = ReadDirect !T.Text !T.Text
    | ReadQuotient !T.Text !T.Text !T.Text

-- | Factorization of an aggregation query into unique fibers and readouts.
data StreamingAggPlan = StreamingAggPlan
    { sapKeyCol :: !T.Text
    , sapFibers :: ![FiberSpec]
    , sapReadouts :: ![Readout]
    }

-- | Factor a single-key query into colimit-preserving fiber monoids + readouts.
planStreamingAgg :: [T.Text] -> [E.NamedExpr] -> Maybe StreamingAggPlan
planStreamingAgg [keyCol] aggs
    | null aggs = Nothing
    | otherwise = do
        parts <- traverse classifyNamedAgg aggs
        pure
            StreamingAggPlan
                { sapKeyCol = keyCol
                , sapFibers = L.nub (concatMap fst parts)
                , sapReadouts = map snd parts
                }
planStreamingAgg _ _ = Nothing

classifyNamedAgg :: E.NamedExpr -> Maybe ([FiberSpec], Readout)
classifyNamedAgg (out, E.SomeExpr (expr :: E.Expr a)) = case expr of
    E.Aggregation (E.FoldAgg op _ _) (E.Col src :: E.Expr b) -> do
        tag <- E.builtinOf op
        fop <- foldFiberOp tag
        classifyFold out fop src (typeRep @a) (typeRep @b)
    E.Aggregation (E.MergeAgg op _ _ _ _) (E.Col src :: E.Expr b) -> do
        tag <- E.builtinOf op
        classifyMerge out tag src (typeRep @a) (typeRep @b)
    _ -> Nothing

foldFiberOp :: E.AggId -> Maybe FiberOp
foldFiberOp E.AMinimum = Just FMin
foldFiberOp E.AMaximum = Just FMax
foldFiberOp E.ASum = Just FSum
foldFiberOp _ = Nothing

opTag :: FiberOp -> T.Text
opTag FMin = "min_"
opTag FMax = "max_"
opTag FSum = "sum_"

classifyFold ::
    T.Text ->
    FiberOp ->
    T.Text ->
    TypeRep a ->
    TypeRep b ->
    Maybe ([FiberSpec], Readout)
classifyFold out fop src ta tb
    | Just Refl <- testEquality ta (typeRep @Double)
    , Just Refl <- testEquality tb (typeRep @Double) =
        let slot = "__f_d_" <> opTag fop <> src
         in Just ([FiberDouble slot fop (DoubleCol src)], ReadDirect out slot)
    | Just Refl <- testEquality ta (typeRep @Int)
    , Just Refl <- testEquality tb (typeRep @Int) =
        let slot = "__f_i_" <> opTag fop <> src
         in Just ([FiberInt slot fop (IntCol src)], ReadDirect out slot)
    | otherwise = Nothing

classifyMerge ::
    T.Text ->
    E.AggId ->
    T.Text ->
    TypeRep a ->
    TypeRep b ->
    Maybe ([FiberSpec], Readout)
classifyMerge out E.AMean src ta tb
    | Just Refl <- testEquality ta (typeRep @Double) = do
        (dSrc, sTag) <-
            case testEquality tb (typeRep @Double) of
                Just Refl -> Just (DoubleCol src, "__f_d_sum_" <> src)
                Nothing -> case testEquality tb (typeRep @Int) of
                    Just Refl -> Just (WidenedIntCol src, "__f_w_sum_" <> src)
                    Nothing -> Nothing
        let cntSlot = "__f_cnt_" <> src
        Just
            ( [FiberDouble sTag FSum dSrc, FiberInt cntSlot FSum (UnitCol src)]
            , ReadQuotient out sTag cntSlot
            )
classifyMerge out E.ACount src ta _
    | Just Refl <- testEquality ta (typeRep @Int) =
        let cntSlot = "__f_cnt_" <> src
         in Just ([FiberInt cntSlot FSum (UnitCol src)], ReadDirect out cntSlot)
classifyMerge _ _ _ _ _ = Nothing

-- * Parallel Execution & Colimit Fold

-- | Execute a 'StreamingAggPlan' across @workers@ threads with DFBN spilling.
runStreamingAgg ::
    Int ->
    IO (Maybe D.DataFrame) ->
    StreamingAggPlan ->
    IO (Maybe D.DataFrame)
runStreamingAgg = runStreamingAggWithLimit defaultMaxInSituGroups

-- | Execute a 'StreamingAggPlan' with an explicit per-worker group limit.
runStreamingAggWithLimit ::
    Int ->
    Int ->
    IO (Maybe D.DataFrame) ->
    StreamingAggPlan ->
    IO (Maybe D.DataFrame)
runStreamingAggWithLimit maxGroups workers pullBatch plan = do
    let !wCount = max 1 workers
        !limit = max 1 maxGroups
    results <- mapConcurrently (\_ -> runWorker limit pullBatch plan) [1 .. wCount]
    let inMem = Maybe.mapMaybe fst results
        spills = concatMap snd results
        cleanup = forM_ spills $ \p -> void (removeFile p `finally` pure ())
    ( do
            spilled <- mapM Bin.readSpilled spills
            fmap (applyReadouts plan) <$> foldPartialColimit plan (inMem ++ spilled)
        )
        `finally` cleanup

-- * Entity-Side Quotient Factorization (KeyDomain & HashQuotient)

-- | Monomorphism @Group -> Key@ storing unique group representatives.
data KeyDomain
    = TextDomain
        { tdBytes :: !(IORef (TA.MArray RealWorld))
        , tdByteCap :: !(IORef Int)
        , tdByteUsed :: !(IORef Int)
        , tdOffs :: !(IORef (VUM.IOVector Int))
        }
    | IntDomain !(IORef (VUM.IOVector Int))

-- | Open-addressing hash index implementing the epimorphism @Row -> Group@.
data HashQuotient = HashQuotient
    { hqHash :: !(IORef (VUM.IOVector Int))
    , hqGroup :: !(IORef (VUM.IOVector Int32))
    , hqMask :: !(IORef Int)
    , hqShift :: !(IORef Int)
    }

-- | Mutable unboxed carrier for a single 'FiberSpec'.
data FiberCarrier
    = CarrierDouble !T.Text !FiberOp !DoubleSource !(IORef (VUM.IOVector Double))
    | CarrierInt !T.Text !FiberOp !IntSource !(IORef (VUM.IOVector Int))

-- | Per-worker persistent algebra state.
data WorkerState = WorkerState
    { wsQuotient :: !HashQuotient
    , wsDomain :: !KeyDomain
    , wsCarriers :: ![FiberCarrier]
    , wsCount :: !(IORef Int)
    , wsCap :: !(IORef Int)
    , wsGBuf :: !(VUM.IOVector Int)
    , wsSpills :: !(IORef [FilePath])
    , wsMaxGroups :: !Int
    , wsKeyName :: !T.Text
    }

initWorkerState :: Int -> T.Text -> Bool -> [FiberSpec] -> IO WorkerState
initWorkerState maxGroups keyName isIntKey specs = do
    let !gCap = min (max 16 initialGroupCap) (max 16 maxGroups)
    hq <- newHashQuotient (nextPow2 (2 * gCap))
    dom <- if isIntKey then newIntDomain gCap else newTextDomain gCap
    carriers <- mapM (newCarrier gCap) specs
    cntRef <- newIORef 0
    capRef <- newIORef gCap
    gBuf <- VUM.unsafeNew blockSize
    spillsRef <- newIORef []
    pure
        WorkerState
            { wsQuotient = hq
            , wsDomain = dom
            , wsCarriers = carriers
            , wsCount = cntRef
            , wsCap = capRef
            , wsGBuf = gBuf
            , wsSpills = spillsRef
            , wsMaxGroups = maxGroups
            , wsKeyName = keyName
            }

newHashQuotient :: Int -> IO HashQuotient
newHashQuotient tCap = do
    let !mask = tCap - 1
    HashQuotient
        <$> (newIORef =<< VUM.unsafeNew tCap)
        <*> (newIORef =<< VUM.replicate tCap (-1 :: Int32))
        <*> newIORef mask
        <*> newIORef (64 - popCount mask)

newIntDomain :: Int -> IO KeyDomain
newIntDomain gCap = IntDomain <$> (newIORef =<< VUM.unsafeNew gCap)

newTextDomain :: Int -> IO KeyDomain
newTextDomain gCap = do
    let !bCap = max 4096 (gCap * 16)
    arr <- stToIO (TA.new bCap)
    offs <- VUM.unsafeNew (gCap + 1)
    VUM.unsafeWrite offs 0 0
    TextDomain
        <$> newIORef arr
        <*> newIORef bCap
        <*> newIORef 0
        <*> newIORef offs

newCarrier :: Int -> FiberSpec -> IO FiberCarrier
newCarrier cap (FiberDouble slot op src) =
    CarrierDouble slot op src <$> (newIORef =<< VUM.unsafeNew cap)
newCarrier cap (FiberInt slot op src) =
    CarrierInt slot op src <$> (newIORef =<< VUM.unsafeNew cap)

nextPow2 :: Int -> Int
nextPow2 n = until (>= n) (* 2) 2

homeSlot :: Int -> Int -> Int
homeSlot !shift !h =
    fromIntegral
        ((fromIntegral h * (0x9E3779B97F4A7C15 :: Word64)) `unsafeShiftR` shift)
{-# INLINE homeSlot #-}

-- * Coalgebraic Morsel Consumer

runWorker ::
    Int ->
    IO (Maybe D.DataFrame) ->
    StreamingAggPlan ->
    IO (Maybe D.DataFrame, [FilePath])
runWorker maxGroups pullBatch plan = do
    stateRef <- newIORef Nothing
    fallbackRef <- newIORef []
    let consume = do
            mb <- pullBatch
            case mb of
                Nothing -> pure ()
                Just df
                    | Core.nRows df == 0 -> consume
                    | otherwise -> stepBatch stateRef fallbackRef df >> consume
    consume
    collectWorkerOutputs plan stateRef fallbackRef
  where
    stepBatch stateRef fallbackRef df = do
        let keyCol = D.unsafeGetColumn (sapKeyCol plan) df
        if isSupportedMorsel keyCol (sapFibers plan) df
            then do
                ws <- getOrInitState stateRef keyCol
                ingestMorsel ws keyCol df
            else do
                !forced <- evaluate (D.forceDataFrame (eagerPartial plan df))
                modifyIORef' fallbackRef (forced :)

    getOrInitState stateRef keyCol = do
        ms <- readIORef stateRef
        case ms of
            Just s -> pure s
            Nothing -> do
                let isInt = isIntCol keyCol
                s <- initWorkerState maxGroups (sapKeyCol plan) isInt (sapFibers plan)
                writeIORef stateRef (Just s)
                pure s

collectWorkerOutputs ::
    StreamingAggPlan ->
    IORef (Maybe WorkerState) ->
    IORef [D.DataFrame] ->
    IO (Maybe D.DataFrame, [FilePath])
collectWorkerOutputs plan stateRef fallbackRef = do
    ms <- readIORef stateRef
    fbs <- readIORef fallbackRef
    case ms of
        Nothing -> (,[]) <$> foldPartialColimit plan fbs
        Just ws -> do
            n <- readIORef (wsCount ws)
            spills <- readIORef (wsSpills ws)
            inMem <- if n > 0 then (: fbs) <$> freezeWorkerState ws else pure fbs
            (,spills) <$> foldPartialColimit plan inMem

isIntCol :: C.Column -> Bool
isIntCol (C.Column (C.LPrimitive C.PInt) pa) = C.arrayValidity pa == C.AllValid
isIntCol (C.Column (C.LNullable (C.LPrimitive C.PInt)) pa) = C.arrayValidity pa == C.AllValid
isIntCol _ = False

isDoubleCol :: C.Column -> Bool
isDoubleCol (C.Column (C.LPrimitive C.PDouble) pa) = C.arrayValidity pa == C.AllValid
isDoubleCol (C.Column (C.LNullable (C.LPrimitive C.PDouble)) pa) = C.arrayValidity pa == C.AllValid
isDoubleCol _ = False

isSupportedMorsel :: C.Column -> [FiberSpec] -> D.DataFrame -> Bool
isSupportedMorsel keyCol fibers df =
    supportedKey keyCol && all supportedFiber fibers
  where
    supportedKey (C.Column C.LText pa) = C.arrayValidity pa == C.AllValid
    supportedKey (C.Column (C.LNullable C.LText) pa) = C.arrayValidity pa == C.AllValid
    supportedKey c = isIntCol c

    supportedFiber (FiberDouble _ _ (DoubleCol s)) = maybe False isDoubleCol (D.getColumn s df)
    supportedFiber (FiberDouble _ _ (WidenedIntCol s)) = maybe False isIntCol (D.getColumn s df)
    supportedFiber (FiberInt _ _ (IntCol s)) = maybe False isIntCol (D.getColumn s df)
    supportedFiber (FiberInt _ _ (UnitCol s)) =
        maybe False (\c -> C.columnValidity c == C.AllValid) (D.getColumn s df)

-- * Morsel Ingestion & Dictionary Pullback

ingestMorsel :: WorkerState -> C.Column -> D.DataFrame -> IO ()
ingestMorsel ws keyCol df = do
    let !nRows = Core.nRows df
        !steps = resolveBlockSteps df (wsCarriers ws)
    case (wsDomain ws, keyCol) of
        (TextDomain{}, C.Column lt pa)
            | isCleanTextLt lt ->
                case C.arrayStorage pa of
                    C.DictionaryStorage ixs props vals
                        | C.PackedBytesStorage pb <- C.arrayStorage vals ->
                            if C.dictionaryIsUnique props
                                && C.byteOffsetsCount (C.packedOffsets pb) - 1 <= wsMaxGroups ws
                                then ingestPackedDict ws pb ixs nRows steps
                                else ingestPackedDirect ws pb (Just ixs) (C.arrayLength pa) nRows steps
                    C.PackedBytesStorage pb ->
                        ingestPackedDirect ws pb Nothing (C.arrayLength pa) nRows steps
                    _ ->
                        ingestBoxedText
                            ws
                            (C.toVectorLogical C.LText pa{C.arrayValidity = C.AllValid})
                            nRows
                            steps
        (IntDomain{}, c)
            | Just (C.AllValid, v) <- C.viewIntColumn c ->
                ingestIntKeys ws v nRows steps
        _ -> error "StreamingAgg: mismatched key column representation"
  where
    isCleanTextLt :: C.LogicalType a -> Bool
    isCleanTextLt C.LText = True
    isCleanTextLt (C.LNullable C.LText) = True
    isCleanTextLt _ = False

-- | Factor dictionary entries once and pull back group IDs along
ingestPackedDict ::
    WorkerState ->
    C.PackedBytes ->
    C.IndexVector ->
    Int ->
    [BlockStep] ->
    IO ()
ingestPackedDict ws pb sel nRows steps = do
    let !card = C.byteOffsetsCount (C.packedOffsets pb) - 1
    curGroups <- readIORef (wsCount ws)
    if curGroups + card > wsMaxGroups ws
        then ingestPackedDirect ws pb (Just sel) (C.indexVecLength sel) nRows steps
        else do
            remap <- factorDictionary ws (C.packedBytes pb) (C.packedOffsets pb) card
            pullbackAlongSel (wsGBuf ws) remap sel (min nRows (C.indexVecLength sel)) steps

factorDictionary ::
    WorkerState -> TA.Array -> C.ByteOffsets -> Int -> IO (VUM.IOVector Int)
factorDictionary ws arr offs card = do
    remap <- VUM.unsafeNew card
    let go !c
            | c >= card = pure ()
            | otherwise = do
                let !o = C.byteOffsetAt offs c
                    !l = C.byteOffsetAt offs (c + 1) - o
                mGid <- tryQuotientText ws arr o l (mixBytes fnvOffset arr o l)
                case mGid of
                    Just gid -> VUM.unsafeWrite remap c gid >> go (c + 1)
                    Nothing -> error "StreamingAgg: unexpected dictionary overflow"
    go 0
    pure remap

pullbackAlongSel ::
    VUM.IOVector Int ->
    VUM.IOVector Int ->
    C.IndexVector ->
    Int ->
    [BlockStep] ->
    IO ()
pullbackAlongSel gBuf remap sel lim steps = runBlocks 0
  where
    runBlocks !bLo
        | bLo >= lim = pure ()
        | otherwise = do
            let !bHi = min lim (bLo + blockSize)
                !len = bHi - bLo
                fill !j
                    | j >= len = pure ()
                    | otherwise = do
                        gid <- VUM.unsafeRead remap (C.indexVecAt sel (bLo + j))
                        VUM.unsafeWrite gBuf j gid
                        fill (j + 1)
            fill 0
            runBlockSteps gBuf bLo len steps
            runBlocks bHi

-- | Stream blocks through a row-quotient filler, spilling whenever full.
runSpillableBlocks ::
    WorkerState ->
    Int ->
    [BlockStep] ->
    (Int -> Int -> IO Int) ->
    IO ()
runSpillableBlocks ws lim steps fillBlock = go 0
  where
    !gBuf = wsGBuf ws
    go !bLo
        | bLo >= lim = pure ()
        | otherwise = do
            let !bHi = min lim (bLo + blockSize)
                !len = bHi - bLo
            !done <- fillBlock bLo len
            when (done > 0) $ runBlockSteps gBuf bLo done steps
            if done < len
                then spillAndReset ws >> go (bLo + done)
                else go bHi

ingestPackedDirect ::
    WorkerState ->
    C.PackedBytes ->
    Maybe C.IndexVector ->
    Int ->
    Int ->
    [BlockStep] ->
    IO ()
ingestPackedDirect ws pb mSel colLen nRows steps =
    case wsDomain ws of
        TextDomain bytesRef _ _ offsRef ->
            runSpillableBlocks ws (min nRows colLen) steps $
                fillPackedTextBlock ws bytesRef offsRef pb mSel
        IntDomain _ -> error "StreamingAgg: expected TextDomain"

fillPackedTextBlock ::
    WorkerState ->
    IORef (TA.MArray RealWorld) ->
    IORef (VUM.IOVector Int) ->
    C.PackedBytes ->
    Maybe C.IndexVector ->
    Int ->
    Int ->
    IO Int
fillPackedTextBlock ws bytesRef offsRef pb mSel !bLo !len = do
    let !hq = wsQuotient ws
        !gBuf = wsGBuf ws
        !arr = C.packedBytes pb
        !offs = C.packedOffsets pb
    hVec0 <- readIORef (hqHash hq)
    gVec0 <- readIORef (hqGroup hq)
    !mask0 <- readIORef (hqMask hq)
    !shift0 <- readIORef (hqShift hq)
    kArr0 <- readIORef bytesRef
    kOffs0 <- readIORef offsRef
    let go !j !hVec !gVec !mask !shift !kArr !kOffs
            | j >= len = pure len
            | otherwise = do
                let !row = maybe (bLo + j) (`C.indexVecAt` (bLo + j)) mSel
                    !o = C.byteOffsetAt offs row
                    !l = C.byteOffsetAt offs (row + 1) - o
                    !h = mixBytes fnvOffset arr o l
                    probe !slot = do
                        !g32 <- VUM.unsafeRead gVec slot
                        if g32 < 0
                            then insertOrSpill j arr o l h slot
                            else do
                                !sh <- VUM.unsafeRead hVec slot
                                if sh == h
                                    then matchExisting j hVec gVec mask shift kArr kOffs slot (fromIntegral g32) o l
                                    else probe ((slot + 1) .&. mask)
                probe (homeSlot shift h)

        matchExisting !j !hVec !gVec !mask !shift !kArr !kOffs !slot !g !o !l = do
            !kStart <- VUM.unsafeRead kOffs g
            !kEnd <- VUM.unsafeRead kOffs (g + 1)
            if kEnd - kStart == l
                then do
                    eq <- eqMutSlice kArr kStart arr o l
                    if eq
                        then do
                            VUM.unsafeWrite gBuf j g
                            go (j + 1) hVec gVec mask shift kArr kOffs
                        else stepNext slot mask hVec gVec shift kArr kOffs j o l
                else stepNext slot mask hVec gVec shift kArr kOffs j o l

        stepNext !slot !mask !hVec !gVec !shift !kArr !kOffs !j !o !l =
            let !h = mixBytes fnvOffset arr o l
                probeFrom !s = do
                    !g32 <- VUM.unsafeRead gVec s
                    if g32 < 0
                        then insertOrSpill j arr o l h s
                        else do
                            !sh <- VUM.unsafeRead hVec s
                            if sh == h
                                then matchExisting j hVec gVec mask shift kArr kOffs s (fromIntegral g32) o l
                                else probeFrom ((s + 1) .&. mask)
             in probeFrom ((slot + 1) .&. mask)

        insertOrSpill !j srcArr !o !l !h !slot = do
            !n <- readIORef (wsCount ws)
            if n >= wsMaxGroups ws
                then pure j
                else do
                    !gid <- insertNewText ws srcArr o l h slot n
                    VUM.unsafeWrite gBuf j gid
                    hVec' <- readIORef (hqHash hq)
                    gVec' <- readIORef (hqGroup hq)
                    !mask' <- readIORef (hqMask hq)
                    !shift' <- readIORef (hqShift hq)
                    kArr' <- readIORef bytesRef
                    kOffs' <- readIORef offsRef
                    go (j + 1) hVec' gVec' mask' shift' kArr' kOffs'
    go 0 hVec0 gVec0 mask0 shift0 kArr0 kOffs0

ingestBoxedText ::
    WorkerState -> V.Vector T.Text -> Int -> [BlockStep] -> IO ()
ingestBoxedText ws v nRows steps =
    runSpillableBlocks ws (min nRows (V.length v)) steps $ \bLo len -> do
        let !gBuf = wsGBuf ws
            fill !j
                | j >= len = pure len
                | otherwise = do
                    let !(Text arr o l) = V.unsafeIndex v (bLo + j)
                    mGid <- tryQuotientText ws arr o l (mixBytes fnvOffset arr o l)
                    case mGid of
                        Just gid -> VUM.unsafeWrite gBuf j gid >> fill (j + 1)
                        Nothing -> pure j
        fill 0

ingestIntKeys ::
    WorkerState -> VU.Vector Int -> Int -> [BlockStep] -> IO ()
ingestIntKeys ws v nRows steps =
    runSpillableBlocks ws (min nRows (VU.length v)) steps $ \bLo len -> do
        let !gBuf = wsGBuf ws
            fill !j
                | j >= len = pure len
                | otherwise = do
                    let !k = VU.unsafeIndex v (bLo + j)
                    mGid <- tryQuotientInt ws k (mixInt fnvOffset k)
                    case mGid of
                        Just gid -> VUM.unsafeWrite gBuf j gid >> fill (j + 1)
                        Nothing -> pure j
        fill 0

-- * Quotient Table Lookup, Insertion & Rehash

tryQuotientText ::
    WorkerState -> TA.Array -> Int -> Int -> Int -> IO (Maybe Int)
tryQuotientText ws arr !srcOff !srcLen !h = do
    let !hq = wsQuotient ws
    hVec <- readIORef (hqHash hq)
    gVec <- readIORef (hqGroup hq)
    !mask <- readIORef (hqMask hq)
    !shift <- readIORef (hqShift hq)
    case wsDomain ws of
        TextDomain bytesRef _ _ offsRef -> do
            kArr <- readIORef bytesRef
            kOffs <- readIORef offsRef
            let probe !slot = do
                    !g32 <- VUM.unsafeRead gVec slot
                    if g32 < 0
                        then do
                            !n <- readIORef (wsCount ws)
                            if n >= wsMaxGroups ws
                                then pure Nothing
                                else Just <$> insertNewText ws arr srcOff srcLen h slot n
                        else do
                            !sh <- VUM.unsafeRead hVec slot
                            if sh == h
                                then do
                                    let !g = fromIntegral g32 :: Int
                                    !kStart <- VUM.unsafeRead kOffs g
                                    !kEnd <- VUM.unsafeRead kOffs (g + 1)
                                    if kEnd - kStart == srcLen
                                        then do
                                            eq <- eqMutSlice kArr kStart arr srcOff srcLen
                                            if eq
                                                then pure (Just g)
                                                else probe ((slot + 1) .&. mask)
                                        else probe ((slot + 1) .&. mask)
                                else probe ((slot + 1) .&. mask)
            probe (homeSlot shift h)
        IntDomain _ -> error "StreamingAgg: expected TextDomain"

insertNewText ::
    WorkerState -> TA.Array -> Int -> Int -> Int -> Int -> Int -> IO Int
insertNewText ws arr !srcOff !srcLen !h !slot !gid = do
    ensureGroupCap ws (gid + 1)
    case wsDomain ws of
        TextDomain bytesRef bCapRef bUsedRef offsRef -> do
            !used <- readIORef bUsedRef
            !bCap <- readIORef bCapRef
            when (used + srcLen > bCap) $
                growDomainBytes bytesRef bCapRef used (used + srcLen)
            kArr <- readIORef bytesRef
            when (srcLen > 0) $ stToIO (TA.copyI srcLen kArr used arr srcOff)
            let !newUsed = used + srcLen
            writeIORef bUsedRef newUsed
            kOffs <- readIORef offsRef
            VUM.unsafeWrite kOffs (gid + 1) newUsed
            recordNewGroup ws slot h gid
        IntDomain _ -> error "StreamingAgg: expected TextDomain"

growDomainBytes ::
    IORef (TA.MArray RealWorld) -> IORef Int -> Int -> Int -> IO ()
growDomainBytes bytesRef bCapRef !used !needed = do
    !bCap <- readIORef bCapRef
    let !newBCap = max needed (bCap * 2)
    oldArr <- readIORef bytesRef
    newArr <- stToIO $ do
        na <- TA.new newBCap
        when (used > 0) $ TA.copyM na 0 oldArr 0 used
        pure na
    writeIORef bytesRef newArr
    writeIORef bCapRef newBCap

tryQuotientInt :: WorkerState -> Int -> Int -> IO (Maybe Int)
tryQuotientInt ws !k !h = do
    let !hq = wsQuotient ws
    hVec <- readIORef (hqHash hq)
    gVec <- readIORef (hqGroup hq)
    !mask <- readIORef (hqMask hq)
    !shift <- readIORef (hqShift hq)
    case wsDomain ws of
        IntDomain valsRef -> do
            kVals <- readIORef valsRef
            let probe !slot = do
                    !g32 <- VUM.unsafeRead gVec slot
                    if g32 < 0
                        then do
                            !n <- readIORef (wsCount ws)
                            if n >= wsMaxGroups ws
                                then pure Nothing
                                else do
                                    ensureGroupCap ws (n + 1)
                                    kv' <- readIORef valsRef
                                    VUM.unsafeWrite kv' n k
                                    Just <$> recordNewGroup ws slot h n
                        else do
                            !sh <- VUM.unsafeRead hVec slot
                            if sh == h
                                then do
                                    let !g = fromIntegral g32 :: Int
                                    !kv <- VUM.unsafeRead kVals g
                                    if kv == k
                                        then pure (Just g)
                                        else probe ((slot + 1) .&. mask)
                                else probe ((slot + 1) .&. mask)
            probe (homeSlot shift h)
        TextDomain{} -> error "StreamingAgg: expected IntDomain"

recordNewGroup :: WorkerState -> Int -> Int -> Int -> IO Int
recordNewGroup ws !slot !h !gid = do
    let !hq = wsQuotient ws
    initCarrierUnits (wsCarriers ws) gid
    hVec <- readIORef (hqHash hq)
    gVec <- readIORef (hqGroup hq)
    VUM.unsafeWrite hVec slot h
    VUM.unsafeWrite gVec slot (fromIntegral gid)
    let !n' = gid + 1
    writeIORef (wsCount ws) n'
    when (n' * 2 >= VUM.length gVec) $ rehashQuotient hq
    pure gid

-- | Zero-allocation 64-bit word equality between mutable and frozen slices.
eqMutSlice :: TA.MArray RealWorld -> Int -> TA.Array -> Int -> Int -> IO Bool
eqMutSlice (MutableByteArray mba) (I# off1#) (ByteArray ba) (I# off2#) (I# len#) =
    IO $ \s0 -> goWords 0# s0
  where
    !wordsEnd# = len# -# (case I# len# .&. 7 of I# r# -> r#)
    goWords i# s
        | isTrue# (i# >=# wordsEnd#) = goBytes i# s
        | otherwise =
            case readWord8ArrayAsWord64# mba (off1# +# i#) s of
                (# s1, w1# #) ->
                    let w2# = indexWord8ArrayAsWord64# ba (off2# +# i#)
                     in if isTrue# (eqWord64# w1# w2#)
                            then goWords (i# +# 8#) s1
                            else (# s1, False #)
    goBytes i# s
        | isTrue# (i# >=# len#) = (# s, True #)
        | otherwise =
            case readWord8Array# mba (off1# +# i#) s of
                (# s1, w1# #) ->
                    let w2# = indexWord8Array# ba (off2# +# i#)
                     in if isTrue# (eqWord8# w1# w2#)
                            then goBytes (i# +# 1#) s1
                            else (# s1, False #)
{-# INLINE eqMutSlice #-}

ensureGroupCap :: WorkerState -> Int -> IO ()
ensureGroupCap ws needed = do
    !cap <- readIORef (wsCap ws)
    when (needed > cap) $ do
        let !newCap = min (wsMaxGroups ws) (max needed (cap * 2))
            !delta = newCap - cap
        case wsDomain ws of
            TextDomain _ _ _ offsRef -> growVecRef offsRef delta
            IntDomain valsRef -> growVecRef valsRef delta
        forM_ (wsCarriers ws) $ \case
            CarrierDouble _ _ _ r -> growVecRef r delta
            CarrierInt _ _ _ r -> growVecRef r delta
        writeIORef (wsCap ws) newCap
  where
    growVecRef ref d = readIORef ref >>= flip VUM.unsafeGrow d >>= writeIORef ref

-- | Initialize every fiber carrier at @gid@ to its monoid identity element.
initCarrierUnits :: [FiberCarrier] -> Int -> IO ()
initCarrierUnits carriers !gid = forM_ carriers $ \case
    CarrierDouble _ op _ r -> readIORef r >>= \v -> VUM.unsafeWrite v gid (doubleUnit op)
    CarrierInt _ op _ r -> readIORef r >>= \v -> VUM.unsafeWrite v gid (intUnit op)
  where
    doubleUnit FMin = 1 / 0
    doubleUnit FMax = negate (1 / 0)
    doubleUnit FSum = 0.0

    intUnit FMin = maxBound
    intUnit FMax = minBound
    intUnit FSum = 0
{-# INLINE initCarrierUnits #-}

rehashQuotient :: HashQuotient -> IO ()
rehashQuotient hq = do
    oldH <- readIORef (hqHash hq)
    oldG <- readIORef (hqGroup hq)
    let !oldCap = VUM.length oldG
        !newCap = oldCap * 2
        !newMask = newCap - 1
        !newShift = 64 - popCount newMask
    newH <- VUM.unsafeNew newCap
    newG <- VUM.replicate newCap (-1 :: Int32)
    let go !i
            | i >= oldCap = pure ()
            | otherwise = do
                !g32 <- VUM.unsafeRead oldG i
                when (g32 >= 0) $ do
                    !h <- VUM.unsafeRead oldH i
                    let place !slot = do
                            !cur <- VUM.unsafeRead newG slot
                            if cur < 0
                                then VUM.unsafeWrite newH slot h >> VUM.unsafeWrite newG slot g32
                                else place ((slot + 1) .&. newMask)
                    place (homeSlot newShift h)
                go (i + 1)
    go 0
    writeIORef (hqHash hq) newH
    writeIORef (hqGroup hq) newG
    writeIORef (hqMask hq) newMask
    writeIORef (hqShift hq) newShift

-- * Fiber Monoid Action over L1 Group-ID Blocks

data BlockStep
    = StepDouble !FiberOp !(VU.Vector Double) !(IORef (VUM.IOVector Double))
    | StepWidenedInt !(VU.Vector Int) !(IORef (VUM.IOVector Double))
    | StepInt !FiberOp !(VU.Vector Int) !(IORef (VUM.IOVector Int))
    | StepUnit !(IORef (VUM.IOVector Int))
    | StepFusedStats
        !(VU.Vector Double)
        !(IORef (VUM.IOVector Double))
        !(IORef (VUM.IOVector Double))
        !(IORef (VUM.IOVector Double))
        !(IORef (VUM.IOVector Int))

-- | Resolve carriers against a morsel, fusing product algebras over one column.
resolveBlockSteps :: D.DataFrame -> [FiberCarrier] -> [BlockStep]
resolveBlockSteps df carriers =
    case tryFuseStats carriers of
        Just step -> [step]
        Nothing -> map resolveOne carriers
  where
    tryFuseStats cs
        | length cs == 4
        , [rMin] <- [r | CarrierDouble _ FMin (DoubleCol s) r <- cs, Just s == mSrc]
        , [rMax] <- [r | CarrierDouble _ FMax (DoubleCol s) r <- cs, Just s == mSrc]
        , [rSum] <- [r | CarrierDouble _ FSum (DoubleCol s) r <- cs, Just s == mSrc]
        , [rCnt] <- [r | CarrierInt _ FSum (UnitCol s) r <- cs, Just s == mSrc]
        , Just src <- mSrc =
            Just (StepFusedStats (getDblVec src df) rMin rMax rSum rCnt)
        | otherwise = Nothing
      where
        mSrc = case cs of
            CarrierDouble _ _ (DoubleCol s) _ : _ -> Just s
            CarrierInt _ _ (UnitCol s) _ : _ -> Just s
            _ -> Nothing

    resolveOne (CarrierDouble _ op (DoubleCol s) r) = StepDouble op (getDblVec s df) r
    resolveOne (CarrierDouble _ _ (WidenedIntCol s) r) = StepWidenedInt (getIntVec s df) r
    resolveOne (CarrierInt _ op (IntCol s) r) = StepInt op (getIntVec s df) r
    resolveOne (CarrierInt _ _ (UnitCol _) r) = StepUnit r

getDblVec :: T.Text -> D.DataFrame -> VU.Vector Double
getDblVec name df = case C.viewDoubleColumn (D.unsafeGetColumn name df) of
    Just (C.AllValid, v) -> v
    _ -> error ("StreamingAgg: expected Double column " ++ T.unpack name)

getIntVec :: T.Text -> D.DataFrame -> VU.Vector Int
getIntVec name df = case C.viewIntColumn (D.unsafeGetColumn name df) of
    Just (C.AllValid, v) -> v
    _ -> error ("StreamingAgg: expected Int column " ++ T.unpack name)

runBlockSteps :: VUM.IOVector Int -> Int -> Int -> [BlockStep] -> IO ()
runBlockSteps gBuf !bLo !len = mapM_ runStep
  where
    runStep (StepDouble FMin v r) = foldBlock r $ \acc g j -> do
        let !x = VU.unsafeIndex v (bLo + j)
        !cur <- VUM.unsafeRead acc g
        when (x < cur) $ VUM.unsafeWrite acc g x
    runStep (StepDouble FMax v r) = foldBlock r $ \acc g j -> do
        let !x = VU.unsafeIndex v (bLo + j)
        !cur <- VUM.unsafeRead acc g
        when (x > cur) $ VUM.unsafeWrite acc g x
    runStep (StepDouble FSum v r) = foldBlock r $ \acc g j -> do
        !cur <- VUM.unsafeRead acc g
        VUM.unsafeWrite acc g (cur + VU.unsafeIndex v (bLo + j))
    runStep (StepWidenedInt v r) = foldBlock r $ \acc g j -> do
        !cur <- VUM.unsafeRead acc g
        VUM.unsafeWrite acc g (cur + fromIntegral (VU.unsafeIndex v (bLo + j)))
    runStep (StepInt FMin v r) = foldBlock r $ \acc g j -> do
        let !x = VU.unsafeIndex v (bLo + j)
        !cur <- VUM.unsafeRead acc g
        when (x < cur) $ VUM.unsafeWrite acc g x
    runStep (StepInt FMax v r) = foldBlock r $ \acc g j -> do
        let !x = VU.unsafeIndex v (bLo + j)
        !cur <- VUM.unsafeRead acc g
        when (x > cur) $ VUM.unsafeWrite acc g x
    runStep (StepInt FSum v r) = foldBlock r $ \acc g j -> do
        !cur <- VUM.unsafeRead acc g
        VUM.unsafeWrite acc g (cur + VU.unsafeIndex v (bLo + j))
    runStep (StepUnit r) = foldBlock r $ \acc g _ -> do
        !cur <- VUM.unsafeRead acc g
        VUM.unsafeWrite acc g (cur + 1)
    runStep (StepFusedStats v rMin rMax rSum rCnt) = do
        minA <- readIORef rMin
        maxA <- readIORef rMax
        sumA <- readIORef rSum
        cntA <- readIORef rCnt
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !g <- VUM.unsafeRead gBuf j
                    let !x = VU.unsafeIndex v (bLo + j)
                    !mn <- VUM.unsafeRead minA g
                    when (x < mn) $ VUM.unsafeWrite minA g x
                    !mx <- VUM.unsafeRead maxA g
                    when (x > mx) $ VUM.unsafeWrite maxA g x
                    !sm <- VUM.unsafeRead sumA g
                    !cn <- VUM.unsafeRead cntA g
                    VUM.unsafeWrite sumA g (sm + x)
                    VUM.unsafeWrite cntA g (cn + 1)
                    go (j + 1)
        go 0

    foldBlock ::
        (VUM.Unbox a) =>
        IORef (VUM.IOVector a) ->
        (VUM.IOVector a -> Int -> Int -> IO ()) ->
        IO ()
    foldBlock ref action = do
        acc <- readIORef ref
        let go !j
                | j >= len = pure ()
                | otherwise = do
                    !g <- VUM.unsafeRead gBuf j
                    action acc g j
                    go (j + 1)
        go 0
    {-# INLINE foldBlock #-}

-- * DFBN Spill, Partial Freezing, Colimit Merge & Readout

spillAndReset :: WorkerState -> IO ()
spillAndReset ws = do
    partial <- freezeWorkerState ws
    path <- emptySystemTempFile "lazy_agg_spill_.dfbn"
    Bin.spillToDisk path partial
    modifyIORef' (wsSpills ws) (path :)
    gVec <- readIORef (hqGroup (wsQuotient ws))
    VUM.set gVec (-1 :: Int32)
    writeIORef (wsCount ws) 0
    case wsDomain ws of
        TextDomain _ _ bUsedRef offsRef -> do
            writeIORef bUsedRef 0
            offs <- readIORef offsRef
            VUM.unsafeWrite offs 0 0
        IntDomain _ -> pure ()

freezeWorkerState :: WorkerState -> IO D.DataFrame
freezeWorkerState ws = do
    !n <- readIORef (wsCount ws)
    keyCol <- freezeKeyDomain n (wsDomain ws)
    fiberCols <- mapM (freezeCarrier n) (wsCarriers ws)
    evaluate (D.forceDataFrame (D.fromColumns ((wsKeyName ws, keyCol) : fiberCols)))

freezeKeyDomain :: Int -> KeyDomain -> IO C.Column
freezeKeyDomain !n = \case
    TextDomain bytesRef _ bUsedRef offsRef -> do
        !used <- readIORef bUsedRef
        mArr <- readIORef bytesRef
        offsM <- readIORef offsRef
        frozenArr <- stToIO $ do
            dst <- TA.new (max 1 used)
            when (used > 0) $ TA.copyM dst 0 mArr 0 used
            TA.unsafeFreeze dst
        frozenOffs <- VU.freeze (VUM.slice 0 (n + 1) offsM)
        pure (C.mkTextColumn n C.AllValid (C.mkPackedBytes frozenArr frozenOffs))
    IntDomain valsRef -> do
        valsM <- readIORef valsRef
        C.fromUnboxedVector <$> VU.freeze (VUM.slice 0 n valsM)

freezeCarrier :: Int -> FiberCarrier -> IO (T.Text, C.Column)
freezeCarrier !n (CarrierDouble slot _ _ r) = do
    v <- VU.freeze . VUM.slice 0 n =<< readIORef r
    pure (slot, C.fromUnboxedVector v)
freezeCarrier !n (CarrierInt slot _ _ r) = do
    v <- VU.freeze . VUM.slice 0 n =<< readIORef r
    pure (slot, C.fromUnboxedVector v)

eagerPartial :: StreamingAggPlan -> D.DataFrame -> D.DataFrame
eagerPartial plan df =
    Agg.aggregate
        (map fiberPartialExpr (sapFibers plan))
        (Agg.groupBy [sapKeyCol plan] df)

fiberPartialExpr :: FiberSpec -> E.NamedExpr
fiberPartialExpr (FiberDouble slot op src) =
    let inner = case src of
            DoubleCol c -> E.Col @Double c
            WidenedIntCol c ->
                E.Unary
                    ( E.MkUnaryOp
                        (fromIntegral :: Int -> Double)
                        (E.Builtin E.UToDouble)
                        (Just "toDouble")
                    )
                    (E.Col @Int c)
     in (slot, doubleFoldExpr op inner)
fiberPartialExpr (FiberInt slot op (IntCol c)) =
    (slot, intFoldExpr op (E.Col @Int c))
fiberPartialExpr (FiberInt slot _ (UnitCol c)) =
    ( slot
    , E.SomeExpr
        ( E.Aggregation
            (E.MergeAgg (E.Builtin E.ACount) (0 :: Int) (\n _ -> n + 1) (+) id)
            (E.Col @Double c)
        )
    )

doubleFoldExpr :: FiberOp -> E.Expr Double -> E.SomeExpr
doubleFoldExpr FMin e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.AMinimum) Nothing min) e)
doubleFoldExpr FMax e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.AMaximum) Nothing max) e)
doubleFoldExpr FSum e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.ASum) Nothing (+)) e)

intFoldExpr :: FiberOp -> E.Expr Int -> E.SomeExpr
intFoldExpr FMin e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.AMinimum) Nothing min) e)
intFoldExpr FMax e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.AMaximum) Nothing max) e)
intFoldExpr FSum e = E.SomeExpr (E.Aggregation (E.FoldAgg (E.Builtin E.ASum) Nothing (+)) e)

-- | Fold the colimit of partial instances via each fiber's monoid homomorphism.
foldPartialColimit ::
    StreamingAggPlan -> [D.DataFrame] -> IO (Maybe D.DataFrame)
foldPartialColimit _ [] = pure Nothing
foldPartialColimit _ [single] = pure (Just single)
foldPartialColimit plan (firstDf : restDfs) = Just <$> L.foldl' step (pure firstDf) restDfs
  where
    key = sapKeyCol plan
    mergeExprs = map fiberMergeExpr (sapFibers plan)
    fiberMergeExpr (FiberDouble slot op _) = (slot, doubleFoldExpr op (E.Col @Double slot))
    fiberMergeExpr (FiberInt slot op _) = (slot, intFoldExpr op (E.Col @Int slot))

    step ioAcc p = do
        !acc <- ioAcc
        evaluate . D.forceDataFrame $
            Agg.aggregate mergeExprs (Agg.groupBy [key] (acc <> p))

-- | Apply post-colimit readout morphisms to construct the final query output.
applyReadouts :: StreamingAggPlan -> D.DataFrame -> D.DataFrame
applyReadouts plan df =
    D.fromColumns
        ((key, D.unsafeGetColumn key df) : map evalReadout (sapReadouts plan))
  where
    key = sapKeyCol plan
    evalReadout (ReadDirect out slot) = (out, D.unsafeGetColumn slot df)
    evalReadout (ReadQuotient out sumSlot cntSlot) =
        let sv = getDblVec sumSlot df
            cv = getIntVec cntSlot df
            mv = VU.zipWith (\s c -> if c == 0 then 0 / 0 else s / fromIntegral c) sv cv
         in (out, C.fromUnboxedVector mv)
