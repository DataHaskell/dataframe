{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Dictionary-encode text columns into 'DictionaryStorage' over 'PackedBytes'.
module DataFrame.Internal.Column.Encode (
    dictEncodeColumn,
    dictEncodeColumnUpTo,
    dictCompactColumn,
    dictMaxCardinality,
) where

import Control.Monad (when)
import Control.Monad.ST (runST)
import qualified Data.Text.Array as A
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import DataFrame.Internal.Algorithms.Hash (
    fnvOffset,
    mixBytes,
    nullSalt,
 )
import DataFrame.Internal.Column.Base (Column (..))
import DataFrame.Internal.Column.Bits (ValidityMask (..), validityIsValidAt)
import DataFrame.Internal.Column.Logical (LogicalType (..))
import DataFrame.Internal.Column.Physical (
    DictionaryProperties (..),
    PackedBytes (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    compactPhysical,
    mkDictionaryArray,
    mkIndexVec,
    mkPackedBytes,
    mkPhysicalArray,
    packedBytesSlice,
    sliceEqBytes,
 )
import DataFrame.Internal.Data.HashTable (htInsert, newHashTable)

dictMaxCardinality :: Int
dictMaxCardinality = 1048576

dictEncodeColumn :: Column -> Maybe (VU.Vector Int, Int)
dictEncodeColumn = dictEncodeColumnUpTo dictMaxCardinality

dictEncodeColumnUpTo :: Int -> Column -> Maybe (VU.Vector Int, Int)
dictEncodeColumnUpTo maxCard (Column lt pa) = case lt of
    LText -> encodeTextArray maxCard pa
    LNullable LText -> encodeTextArray maxCard pa
    _ -> Nothing

encodeTextArray :: Int -> PhysicalArray -> Maybe (VU.Vector Int, Int)
encodeTextArray maxCard pa =
    let !flat = compactPhysical pa
        !n = arrayLength flat
        !vm = arrayValidity flat
     in case arrayStorage flat of
            PackedBytesStorage pb ->
                let hashAt i =
                        if validityIsValidAt vm i
                            then let (arr, o, l) = packedBytesSlice pb i in mixBytes fnvOffset arr o l
                            else nullSalt
                    eqAt a b =
                        case (validityIsValidAt vm a, validityIsValidAt vm b) of
                            (True, True) ->
                                let (arrA, oA, lA) = packedBytesSlice pb a
                                    (arrB, oB, lB) = packedBytesSlice pb b
                                 in sliceEqBytes arrA oA lA arrB oB lB
                            (False, False) -> True
                            _ -> False
                 in buildCodes maxCard n hashAt eqAt
            EmptyStorage -> Just (VU.replicate n 0, if n > 0 then 1 else 0)
            _ -> Nothing

buildCodes ::
    Int -> Int -> (Int -> Int) -> (Int -> Int -> Bool) -> Maybe (VU.Vector Int, Int)
buildCodes maxCard n hashAt eqAt
    | n == 0 = Just (VU.empty, 0)
    | otherwise = runST $ do
        ht <- newHashTable (min n (maxCard + 1))
        codes <- VUM.new n
        let go !i !next
                | next > maxCard = pure Nothing
                | i >= n = pure (Just next)
                | otherwise = do
                    let !h = hashAt i
                    (code, isNew) <- htInsert ht eqAt next i h
                    VUM.unsafeWrite codes i code
                    go (i + 1) (if isNew then next + 1 else next)
        mres <- go 0 0
        case mres of
            Nothing -> pure Nothing
            Just card -> do
                frozen <- VU.unsafeFreeze codes
                pure (Just (frozen, card))

-- | Encode only valid rows of a text array; invalid rows receive dummy code 0
encodeValidTextArray :: Int -> PhysicalArray -> Maybe (VU.Vector Int, Int)
encodeValidTextArray maxCard pa =
    let !flat = compactPhysical pa
        !n = arrayLength flat
        !vm = arrayValidity flat
     in case arrayStorage flat of
            PackedBytesStorage pb
                | n == 0 -> Just (VU.empty, 0)
                | otherwise -> runST $ do
                    ht <- newHashTable (min n (maxCard + 1))
                    codes <- VUM.new n
                    let hashAt i =
                            let (arr, o, l) = packedBytesSlice pb i
                             in mixBytes fnvOffset arr o l
                        eqAt a b =
                            let (arrA, oA, lA) = packedBytesSlice pb a
                                (arrB, oB, lB) = packedBytesSlice pb b
                             in sliceEqBytes arrA oA lA arrB oB lB
                        go !i !next
                            | next > maxCard = pure Nothing
                            | i >= n = pure (Just next)
                            | not (validityIsValidAt vm i) = do
                                VUM.unsafeWrite codes i 0
                                go (i + 1) next
                            | otherwise = do
                                let !h = hashAt i
                                (code, isNew) <- htInsert ht eqAt next i h
                                VUM.unsafeWrite codes i code
                                go (i + 1) (if isNew then next + 1 else next)
                    mres <- go 0 0
                    case mres of
                        Nothing -> pure Nothing
                        Just card -> do
                            frozen <- VU.unsafeFreeze codes
                            pure (Just (frozen, card))
            _ -> Nothing

-- | Compact a text column into 'DictionaryStorage' when cardinality <= n / 2.
dictCompactColumn :: Column -> Column
dictCompactColumn col@(Column lt pa) = case lt of
    LText -> compactText lt pa col
    LNullable LText -> compactText lt pa col
    _ -> col
  where
    compactText ltype p orig =
        let !n = arrayLength p
            !vm = arrayValidity p
         in case arrayStorage p of
                PackedBytesStorage pb
                    | n > 0
                    , vm /= AllNull
                    , Just (codes, card) <- encodeValidTextArray dictMaxCardinality p
                    , card > 0
                    , 2 * card <= n ->
                        let !dictPb = buildDictPackedBytes vm pb codes card
                            !dictVals = mkPhysicalArray card AllValid (PackedBytesStorage dictPb)
                            !ixs = mkIndexVec card codes
                            !props = DictionaryProperties{dictionaryIsUnique = True, dictionaryIsSorted = False}
                         in Column ltype (mkDictionaryArray vm ixs props dictVals)
                _ -> orig

buildDictPackedBytes ::
    ValidityMask -> PackedBytes -> VU.Vector Int -> Int -> PackedBytes
buildDictPackedBytes vm pb codes card = runST $ do
    let !n = VU.length codes
    reps <- VUM.replicate card (-1 :: Int)
    let findReps !i !remaining
            | remaining <= 0 || i >= n = pure ()
            | not (validityIsValidAt vm i) = findReps (i + 1) remaining
            | otherwise = do
                let !c = VU.unsafeIndex codes i
                cur <- VUM.unsafeRead reps c
                if cur < 0
                    then VUM.unsafeWrite reps c i >> findReps (i + 1) (remaining - 1)
                    else findReps (i + 1) remaining
    findReps 0 card
    repsV <- VU.unsafeFreeze reps
    let !lens =
            VU.map
                (\r -> if r < 0 then 0 else let (_, _, l) = packedBytesSlice pb r in l)
                repsV
        !offs = VU.scanl' (+) 0 lens
        !total = VU.last offs
    marr <- A.new (max 1 total)
    let copyRep !c =
            when (c < card) $ do
                let !r = VU.unsafeIndex repsV c
                when (r >= 0) $ do
                    let (!src, !o, !l) = packedBytesSlice pb r
                    when (l > 0) $ A.copyI l marr (VU.unsafeIndex offs c) src o
                copyRep (c + 1)
    copyRep 0
    farr <- A.unsafeFreeze marr
    pure (mkPackedBytes farr offs)
