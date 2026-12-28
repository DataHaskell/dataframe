{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Two-phase radix-partitioned in-place 'Word64' hash aggregation over
module DataFrame.Internal.Aggregation.HashAgg (
    runWordHashAggregate,
) where

import Control.Monad.ST (ST, runST)
import Data.Bits (countLeadingZeros, unsafeShiftL, unsafeShiftR, (.&.))
import Data.Int (Int32)
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word64)
import GHC.Conc (pseq)

import DataFrame.Internal.Aggregation.Plan (
    AggSpec (..),
    NumericSource (..),
 )
import DataFrame.Internal.Column.Base (Column)
import DataFrame.Internal.Column.Conversion (fromUnboxedVector)
import DataFrame.Internal.Control.Parallel (
    chunksFor,
    concatUnboxed,
    parChunksWith,
    parIndicesWith,
    parThreshold,
 )
import DataFrame.Internal.Grouping.KeyEncoder (
    WordField,
    decodeWordKeys,
    encodeWordMorsel,
    hashWord64,
 )

partBits :: Int
partBits = 8

nParts :: Int
nParts = 1 `unsafeShiftL` partBits

partShift :: Int
partShift = 64 - partBits

morselSize :: Int
morselSize = 4096

data RadixAgg
    = RACountAll
    | RASumInt !(VU.Vector Int)
    | RASumDbl !(VU.Vector Double)
    | RAMeanDbl !(VU.Vector Double)
    | RAMeanInt !(VU.Vector Int)
    | RAMinInt !(VU.Vector Int)
    | RAMaxInt !(VU.Vector Int)
    | RAMinDbl !(VU.Vector Double)
    | RAMaxDbl !(VU.Vector Double)

classifyRadixAgg :: AggSpec -> Maybe RadixAgg
classifyRadixAgg = \case
    SpecCountAll -> Just RACountAll
    SpecSumInt v -> Just (RASumInt v)
    SpecSumDouble (SrcDouble v) -> Just (RASumDbl v)
    SpecSumDouble (SrcInt v) -> Just (RASumInt v)
    SpecMeanDouble (SrcDouble v) -> Just (RAMeanDbl v)
    SpecMeanDouble (SrcInt v) -> Just (RAMeanInt v)
    SpecMinInt v -> Just (RAMinInt v)
    SpecMaxInt v -> Just (RAMaxInt v)
    SpecMinDouble (SrcDouble v) -> Just (RAMinDbl v)
    SpecMaxDouble (SrcDouble v) -> Just (RAMaxDbl v)
    _ -> Nothing

data WorkerPart = WorkerPart
    { wpOffs :: !(VU.Vector Int)
    , wpKeys :: !(VU.Vector Word64)
    , wpRows :: !(VU.Vector Int32)
    }

forceWorkerPart :: WorkerPart -> ()
forceWorkerPart (WorkerPart o k r) = o `pseq` k `pseq` r `pseq` ()

data PartOut = PartOut
    { poKeys :: !(VU.Vector Word64)
    , poCols :: ![PartCol]
    }

data PartCol
    = PCInt !(VU.Vector Int)
    | PCDbl !(VU.Vector Double)

forcePartOut :: PartOut -> ()
forcePartOut (PartOut ks cs) = ks `pseq` foldr forceOne () cs
  where
    forceOne (PCInt v) acc = v `pseq` acc
    forceOne (PCDbl v) acc = v `pseq` acc

-- | Two-phase radix-partitioned in-place hash aggregation over
runWordHashAggregate ::
    Int -> [WordField] -> [AggSpec] -> Maybe ([Column], [Column])
runWordHashAggregate !n fields specs
    | n <= 0 || n > fromIntegral (maxBound :: Int32) = Nothing
    | otherwise = do
        rAggs <- traverse classifyRadixAgg specs
        let (allKeys, aggCols) = case (specs, rAggs) of
                ([SpecSumDouble (SrcDouble v), SpecCountAll], _) ->
                    let (ks, sCol, cCol) = runRadixSumDblCount n fields v
                     in (ks, [sCol, cCol])
                ([SpecCountAll, SpecSumDouble (SrcDouble v)], _) ->
                    let (ks, sCol, cCol) = runRadixSumDblCount n fields v
                     in (ks, [cCol, sCol])
                ([SpecSumDouble (SrcDouble v)], _) ->
                    let (ks, sCol, _) = runRadixSumDblCount n fields v
                     in (ks, [sCol])
                ([SpecCountAll], _) ->
                    let (ks, _, cCol) = runRadixSumDblCount n fields (VU.replicate n 0.0)
                     in (ks, [cCol])
                _ ->
                    runRadixGeneral n fields specs rAggs
            !keyCols = decodeWordKeys fields allKeys
        Just (keyCols, aggCols)

data WorkerPartDbl = WorkerPartDbl
    { wpdOffs :: !(VU.Vector Int)
    , wpdKeys :: !(VU.Vector Word64)
    , wpdVals :: !(VU.Vector Double)
    }

forceWorkerPartDbl :: WorkerPartDbl -> ()
forceWorkerPartDbl (WorkerPartDbl o k v) = o `pseq` k `pseq` v `pseq` ()

-- | Two-phase radix-partitioned in-place (sum :: Double, count :: Int) carrying
runRadixSumDblCount ::
    Int -> [WordField] -> VU.Vector Double -> (VU.Vector Word64, Column, Column)
runRadixSumDblCount !n fields vals =
    let rowSlices = chunksFor parThreshold n
        wParts = parChunksWith forceWorkerPartDbl rowSlices $ \ !lo !hi ->
            runST $ do
                let !len = hi - lo
                kBuf <- VUM.unsafeNew morselSize
                hist <- VUM.replicate nParts (0 :: Int)
                let countBlocks !bLo
                        | bLo >= hi = pure ()
                        | otherwise = do
                            let !bHi = min hi (bLo + morselSize)
                                !bLen = bHi - bLo
                            encodeWordMorsel fields kBuf bLo bHi
                            let go !j
                                    | j >= bLen = pure ()
                                    | otherwise = do
                                        k <- VUM.unsafeRead kBuf j
                                        let !p = fromIntegral (hashWord64 k `unsafeShiftR` partShift)
                                        VUM.unsafeModify hist (+ 1) p
                                        go (j + 1)
                            go 0
                            countBlocks bHi
                countBlocks lo
                offs <- VUM.unsafeNew (nParts + 1)
                let scan !p !acc
                        | p >= nParts = VUM.unsafeWrite offs nParts acc
                        | otherwise = do
                            VUM.unsafeWrite offs p acc
                            c <- VUM.unsafeRead hist p
                            VUM.unsafeWrite hist p acc
                            scan (p + 1) (acc + c)
                scan 0 0
                pKeys <- VUM.unsafeNew len
                pVals <- VUM.unsafeNew len
                let scatterBlocks !bLo
                        | bLo >= hi = pure ()
                        | otherwise = do
                            let !bHi = min hi (bLo + morselSize)
                                !bLen = bHi - bLo
                            encodeWordMorsel fields kBuf bLo bHi
                            let go !j
                                    | j >= bLen = pure ()
                                    | otherwise = do
                                        k <- VUM.unsafeRead kBuf j
                                        let !p = fromIntegral (hashWord64 k `unsafeShiftR` partShift)
                                        pos <- VUM.unsafeRead hist p
                                        VUM.unsafeWrite hist p (pos + 1)
                                        VUM.unsafeWrite pKeys pos k
                                        VUM.unsafeWrite pVals pos (VU.unsafeIndex vals (bLo + j))
                                        go (j + 1)
                            go 0
                            scatterBlocks bHi
                scatterBlocks lo
                WorkerPartDbl
                    <$> VU.unsafeFreeze offs
                    <*> VU.unsafeFreeze pKeys
                    <*> VU.unsafeFreeze pVals

        partOuts = parIndicesWith forcePartOut nParts $ \ !p ->
            let !pTotal =
                    sum
                        [ VU.unsafeIndex (wpdOffs w) (p + 1) - VU.unsafeIndex (wpdOffs w) p | w <- wParts
                        ]
             in if pTotal == 0
                    then PartOut VU.empty [PCDbl VU.empty, PCInt VU.empty]
                    else runST $ do
                        let !cap = nextPow2 (max 16 (pTotal * 2))
                            !mask = cap - 1
                        htKeys <- VUM.unsafeNew cap
                        htCnt <- VUM.replicate cap (0 :: Int)
                        htSum <- VUM.unsafeNew cap
                        outKeys <- VUM.unsafeNew pTotal
                        outSlots <- VUM.unsafeNew pTotal
                        let insertAll !nUniq [] = pure nUniq
                            insertAll !nUniq (w : ws) = do
                                let !s = VU.unsafeIndex (wpdOffs w) p
                                    !e = VU.unsafeIndex (wpdOffs w) (p + 1)
                                    !wk = wpdKeys w
                                    !wv = wpdVals w
                                    go !i !u
                                        | i >= e = pure u
                                        | otherwise = do
                                            let !k = VU.unsafeIndex wk i
                                                !v = VU.unsafeIndex wv i
                                                !h0 = fromIntegral (hashWord64 k) .&. mask
                                                probe !slot = do
                                                    c <- VUM.unsafeRead htCnt slot
                                                    if c == 0
                                                        then do
                                                            VUM.unsafeWrite htKeys slot k
                                                            VUM.unsafeWrite htCnt slot 1
                                                            VUM.unsafeWrite htSum slot v
                                                            VUM.unsafeWrite outKeys u k
                                                            VUM.unsafeWrite outSlots u slot
                                                            pure (u + 1)
                                                        else do
                                                            ek <- VUM.unsafeRead htKeys slot
                                                            if ek == k
                                                                then do
                                                                    s0 <- VUM.unsafeRead htSum slot
                                                                    VUM.unsafeWrite htCnt slot (c + 1)
                                                                    VUM.unsafeWrite htSum slot (s0 + v)
                                                                    pure u
                                                                else probe ((slot + 1) .&. mask)
                                            !u' <- probe h0
                                            go (i + 1) u'
                                !u' <- go s nUniq
                                insertAll u' ws
                        !nUniq <- insertAll 0 wParts
                        fKeys <- VU.unsafeFreeze (VUM.unsafeSlice 0 nUniq outKeys)
                        outSums <- VUM.unsafeNew nUniq
                        outCnts <- VUM.unsafeNew nUniq
                        let emit !i
                                | i >= nUniq = pure ()
                                | otherwise = do
                                    slot <- VUM.unsafeRead outSlots i
                                    s0 <- VUM.unsafeRead htSum slot
                                    c0 <- VUM.unsafeRead htCnt slot
                                    VUM.unsafeWrite outSums i s0
                                    VUM.unsafeWrite outCnts i c0
                                    emit (i + 1)
                        emit 0
                        fSums <- VU.unsafeFreeze outSums
                        fCnts <- VU.unsafeFreeze outCnts
                        pure (PartOut fKeys [PCDbl fSums, PCInt fCnts])

        !allKeys = concatUnboxed (map poKeys partOuts)
        !allSums = concatUnboxed [v | PartOut _ (PCDbl v : _) <- partOuts]
        !allCnts = concatUnboxed [v | PartOut _ (_ : PCInt v : _) <- partOuts]
     in (allKeys, fromUnboxedVector allSums, fromUnboxedVector allCnts)

runRadixGeneral ::
    Int -> [WordField] -> [AggSpec] -> [RadixAgg] -> (VU.Vector Word64, [Column])
runRadixGeneral !n fields origSpecs rAggs =
    let rowSlices = chunksFor parThreshold n
        wParts = parChunksWith forceWorkerPart rowSlices $ \ !lo !hi ->
            runST $ do
                let !len = hi - lo
                kBuf <- VUM.unsafeNew morselSize
                hist <- VUM.replicate nParts (0 :: Int)
                let countBlocks !bLo
                        | bLo >= hi = pure ()
                        | otherwise = do
                            let !bHi = min hi (bLo + morselSize)
                                !bLen = bHi - bLo
                            encodeWordMorsel fields kBuf bLo bHi
                            let go !j
                                    | j >= bLen = pure ()
                                    | otherwise = do
                                        k <- VUM.unsafeRead kBuf j
                                        let !p = fromIntegral (hashWord64 k `unsafeShiftR` partShift)
                                        VUM.unsafeModify hist (+ 1) p
                                        go (j + 1)
                            go 0
                            countBlocks bHi
                countBlocks lo
                offs <- VUM.unsafeNew (nParts + 1)
                let scan !p !acc
                        | p >= nParts = VUM.unsafeWrite offs nParts acc
                        | otherwise = do
                            VUM.unsafeWrite offs p acc
                            c <- VUM.unsafeRead hist p
                            VUM.unsafeWrite hist p acc
                            scan (p + 1) (acc + c)
                scan 0 0
                pKeys <- VUM.unsafeNew len
                pRows <- VUM.unsafeNew len
                let scatterBlocks !bLo
                        | bLo >= hi = pure ()
                        | otherwise = do
                            let !bHi = min hi (bLo + morselSize)
                                !bLen = bHi - bLo
                            encodeWordMorsel fields kBuf bLo bHi
                            let go !j
                                    | j >= bLen = pure ()
                                    | otherwise = do
                                        k <- VUM.unsafeRead kBuf j
                                        let !p = fromIntegral (hashWord64 k `unsafeShiftR` partShift)
                                        pos <- VUM.unsafeRead hist p
                                        VUM.unsafeWrite hist p (pos + 1)
                                        VUM.unsafeWrite pKeys pos k
                                        VUM.unsafeWrite pRows pos (fromIntegral (bLo + j) :: Int32)
                                        go (j + 1)
                            go 0
                            scatterBlocks bHi
                scatterBlocks lo
                WorkerPart
                    <$> VU.unsafeFreeze offs
                    <*> VU.unsafeFreeze pKeys
                    <*> VU.unsafeFreeze pRows

        partOuts = parIndicesWith forcePartOut nParts $ \ !p ->
            let !pTotal =
                    sum
                        [VU.unsafeIndex (wpOffs w) (p + 1) - VU.unsafeIndex (wpOffs w) p | w <- wParts]
             in if pTotal == 0
                    then PartOut VU.empty (map emptyPartCol origSpecs)
                    else runST $ do
                        let !cap = nextPow2 (max 16 (pTotal * 2))
                            !mask = cap - 1
                        htKeys <- VUM.unsafeNew cap
                        htGid <- VUM.replicate cap (-1 :: Int32)
                        outKeys <- VUM.unsafeNew pTotal
                        rowGids <- VUM.unsafeNew pTotal
                        rowIdxs <- VUM.unsafeNew pTotal
                        let buildPart !nUniq !pos0 [] = pure (nUniq, pos0)
                            buildPart !nUniq !pos0 (w : ws) = do
                                let !s = VU.unsafeIndex (wpOffs w) p
                                    !e = VU.unsafeIndex (wpOffs w) (p + 1)
                                    !wk = wpKeys w
                                    !wr = wpRows w
                                    go !i !u !pos
                                        | i >= e = pure (u, pos)
                                        | otherwise = do
                                            let !k = VU.unsafeIndex wk i
                                                !r = VU.unsafeIndex wr i
                                                !h0 = fromIntegral (hashWord64 k) .&. mask
                                                probe !slot = do
                                                    g <- VUM.unsafeRead htGid slot
                                                    if g < 0
                                                        then do
                                                            VUM.unsafeWrite htKeys slot k
                                                            VUM.unsafeWrite htGid slot (fromIntegral u)
                                                            VUM.unsafeWrite outKeys u k
                                                            pure (u, u + 1)
                                                        else do
                                                            ek <- VUM.unsafeRead htKeys slot
                                                            if ek == k
                                                                then pure (fromIntegral g, u)
                                                                else probe ((slot + 1) .&. mask)
                                            (!gid, !u') <- probe h0
                                            VUM.unsafeWrite rowGids pos (fromIntegral gid :: Int32)
                                            VUM.unsafeWrite rowIdxs pos r
                                            go (i + 1) u' (pos + 1)
                                (!u', !pos') <- go s nUniq pos0
                                buildPart u' pos' ws
                        (!nUniq, _) <- buildPart 0 0 wParts
                        fKeys <- VU.unsafeFreeze (VUM.unsafeSlice 0 nUniq outKeys)
                        fGids <- VU.unsafeFreeze rowGids
                        fRows <- VU.unsafeFreeze rowIdxs
                        cols <- mapM (evalPartAgg nUniq pTotal fGids fRows) (zip origSpecs rAggs)
                        pure (PartOut fKeys cols)

        !allKeys = concatUnboxed (map poKeys partOuts)
        !nSpecs = length origSpecs
        aggCols = [finalizeAgg i s | (i, s) <- zip [0 .. nSpecs - 1] origSpecs]
        finalizeAgg !i spec = case spec of
            SpecCountAll ->
                fromUnboxedVector
                    (concatUnboxed [v | PartOut _ cs <- partOuts, PCInt v <- [cs !! i]])
            SpecSumInt _ ->
                fromUnboxedVector
                    (concatUnboxed [v | PartOut _ cs <- partOuts, PCInt v <- [cs !! i]])
            SpecMinInt _ ->
                fromUnboxedVector
                    (concatUnboxed [v | PartOut _ cs <- partOuts, PCInt v <- [cs !! i]])
            SpecMaxInt _ ->
                fromUnboxedVector
                    (concatUnboxed [v | PartOut _ cs <- partOuts, PCInt v <- [cs !! i]])
            _ ->
                fromUnboxedVector
                    (concatUnboxed [v | PartOut _ cs <- partOuts, PCDbl v <- [cs !! i]])
     in (allKeys, aggCols)

emptyPartCol :: AggSpec -> PartCol
emptyPartCol = \case
    SpecCountAll -> PCInt VU.empty
    SpecSumInt _ -> PCInt VU.empty
    SpecMinInt _ -> PCInt VU.empty
    SpecMaxInt _ -> PCInt VU.empty
    _ -> PCDbl VU.empty

evalPartAgg ::
    Int ->
    Int ->
    VU.Vector Int32 ->
    VU.Vector Int32 ->
    (AggSpec, RadixAgg) ->
    ST s PartCol
evalPartAgg !nUniq !pTotal gids rows (origSpec, rAgg) = case rAgg of
    RACountAll -> do
        acc <- VUM.replicate nUniq (0 :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    VUM.unsafeModify acc (+ 1) (fromIntegral (VU.unsafeIndex gids i))
                    go (i + 1)
        go 0
        PCInt <$> VU.unsafeFreeze acc
    RASumInt v -> do
        acc <- VUM.replicate nUniq (0 :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (+ VU.unsafeIndex v r) g
                    go (i + 1)
        go 0
        fv <- VU.unsafeFreeze acc
        case origSpec of
            SpecSumDouble _ -> pure (PCDbl (VU.map fromIntegral fv))
            _ -> pure (PCInt fv)
    RASumDbl v -> do
        acc <- VUM.replicate nUniq (0.0 :: Double)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (+ VU.unsafeIndex v r) g
                    go (i + 1)
        go 0
        PCDbl <$> VU.unsafeFreeze acc
    RAMeanDbl v -> do
        sAcc <- VUM.replicate nUniq (0.0 :: Double)
        cAcc <- VUM.replicate nUniq (0 :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify sAcc (+ VU.unsafeIndex v r) g
                    VUM.unsafeModify cAcc (+ 1) g
                    go (i + 1)
        go 0
        fs <- VU.unsafeFreeze sAcc
        fc <- VU.unsafeFreeze cAcc
        pure
            (PCDbl (VU.zipWith (\s c -> if c == 0 then 0 / 0 else s / fromIntegral c) fs fc))
    RAMeanInt v -> do
        sAcc <- VUM.replicate nUniq (0 :: Int)
        cAcc <- VUM.replicate nUniq (0 :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify sAcc (+ VU.unsafeIndex v r) g
                    VUM.unsafeModify cAcc (+ 1) g
                    go (i + 1)
        go 0
        fs <- VU.unsafeFreeze sAcc
        fc <- VU.unsafeFreeze cAcc
        pure
            ( PCDbl
                ( VU.zipWith
                    (\s c -> if c == 0 then 0 / 0 else fromIntegral s / fromIntegral c)
                    fs
                    fc
                )
            )
    RAMinInt v -> do
        acc <- VUM.replicate nUniq (maxBound :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (min (VU.unsafeIndex v r)) g
                    go (i + 1)
        go 0
        PCInt <$> VU.unsafeFreeze acc
    RAMaxInt v -> do
        acc <- VUM.replicate nUniq (minBound :: Int)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (max (VU.unsafeIndex v r)) g
                    go (i + 1)
        go 0
        PCInt <$> VU.unsafeFreeze acc
    RAMinDbl v -> do
        acc <- VUM.replicate nUniq (1 / 0 :: Double)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (min (VU.unsafeIndex v r)) g
                    go (i + 1)
        go 0
        PCDbl <$> VU.unsafeFreeze acc
    RAMaxDbl v -> do
        acc <- VUM.replicate nUniq (negate (1 / 0) :: Double)
        let go !i
                | i >= pTotal = pure ()
                | otherwise = do
                    let !g = fromIntegral (VU.unsafeIndex gids i)
                        !r = fromIntegral (VU.unsafeIndex rows i)
                    VUM.unsafeModify acc (max (VU.unsafeIndex v r)) g
                    go (i + 1)
        go 0
        PCDbl <$> VU.unsafeFreeze acc

nextPow2 :: Int -> Int
nextPow2 x
    | x <= 1 = 1
    | otherwise = 1 `unsafeShiftL` (64 - countLeadingZeros (x - 1))
{-# INLINE nextPow2 #-}
