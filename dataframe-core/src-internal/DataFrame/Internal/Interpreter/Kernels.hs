{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

module DataFrame.Internal.Interpreter.Kernels (
    Operand (..),
    Branch (..),
    CmpOp (..),
    cmpOpOf,
    ArithOp (..),
    arithOpOf,
    compareOperands,
    arithOperands,
    zipOperands,
    mergeBranches,
    partitionRows,
    intToDouble,
    packedEqLit,
    packedContainsLit,
    packedCharCount,
    parSumBy,
    inIntervalsUnboxed,
) where

import Control.Monad.ST (runST)
import Data.Array.Byte (ByteArray (..))
import Data.Bits (
    complement,
    countTrailingZeros,
    popCount,
    unsafeShiftL,
    unsafeShiftR,
    xor,
    (.&.),
 )
import qualified Data.Text as T
import qualified Data.Text.Array as A
import Data.Text.Internal (Text (Text))
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import GHC.Exts (Int (I#), indexWord8ArrayAsWord64#)
import GHC.Word (Word64 (W64#), Word8)
import Type.Reflection (Typeable, typeRep)

import DataFrame.Internal.Column.Physical (
    ByteOffsets (..),
    IndexVector (..),
    PackedBytes (..),
    PackedTextView (..),
    byteOffsetsCount,
    indexVecAt,
    packedTextViewLength,
    sliceEqBytes,
 )
import DataFrame.Internal.Control.Parallel (
    parChunks,
    parGenerateUnboxedInline,
    parThreshold,
 )
import DataFrame.Internal.Expression.Intervals (
    CmpOp (..),
    Interval (..),
    IntervalSet (..),
    LowerBound (..),
    UpperBound (..),
    inInterval,
 )
import DataFrame.Internal.Expression.OpId (BinOpId (..), cmpOpOf)

-- | One side of an operation: the same value in every row, or one per row.
data Operand a = Literal !a | Column !(VU.Vector a)

data ArithOp = ArithAdd | ArithSub | ArithMult
    deriving (Eq, Show)

arithOpOf :: BinOpId -> Maybe ArithOp
arithOpOf op = case op of
    BAdd -> Just ArithAdd
    BSub -> Just ArithSub
    BMult -> Just ArithMult
    _ -> Nothing

-- | Runs @k@ with the element type known, only for 'Double' or 'Int'.
withNumeric ::
    forall a r.
    (Typeable a) =>
    (forall x. (VU.Unbox x, Ord x, Num x) => a :~: x -> r) -> Maybe r
withNumeric k
    | Just Refl <- testEquality (typeRep @a) (typeRep @Double) =
        Just (k @Double Refl)
    | Just Refl <- testEquality (typeRep @a) (typeRep @Int) = Just (k @Int Refl)
    | otherwise = Nothing
{-# INLINE withNumeric #-}

compareOperands ::
    forall a.
    (Typeable a) => Maybe (CmpOp -> Operand a -> Operand a -> Operand Bool)
compareOperands = withNumeric @a (\Refl -> compareLoop)

arithOperands ::
    forall a. (Typeable a) => Maybe (ArithOp -> Operand a -> Operand a -> Operand a)
arithOperands = withNumeric @a (\Refl -> arithLoop)

-- | One branch of an if-then-else: constant, every-row, or chosen-rows values.
data Branch a = Constant !a | EveryRow !(VU.Vector a) | ChosenRows !(VU.Vector a)

-- | Each row's value from the branch its condition chooses.
mergeBranches ::
    forall a.
    (Typeable a) => Maybe (VU.Vector Bool -> Branch a -> Branch a -> VU.Vector a)
mergeBranches = withNumeric @a (\Refl -> mergeLoop)

-- The operator must be fully applied or it is not inlined into the loop.
compareLoop ::
    (VU.Unbox a, Ord a) => CmpOp -> Operand a -> Operand a -> Operand Bool
compareLoop op l r = case op of
    CmpLt -> zipOperands (<) l r
    CmpLeq -> zipOperands (<=) l r
    CmpGt -> zipOperands (>) l r
    CmpGeq -> zipOperands (>=) l r
    CmpEq -> zipOperands (==) l r
    CmpNeq -> zipOperands (/=) l r
{-# INLINE compareLoop #-}

arithLoop ::
    (VU.Unbox a, Num a) => ArithOp -> Operand a -> Operand a -> Operand a
arithLoop op l r = case op of
    ArithAdd -> zipOperands (+) l r
    ArithSub -> zipOperands (-) l r
    ArithMult -> zipOperands (*) l r
{-# INLINE arithLoop #-}

zipOperands ::
    (VU.Unbox a, VU.Unbox b, VU.Unbox c) =>
    (a -> b -> c) -> Operand a -> Operand b -> Operand c
zipOperands f (Literal x) (Literal y) = Literal (f x y)
zipOperands f (Column xs) (Literal y) =
    Column
        (parGenerateUnboxedInline (VU.length xs) (\i -> f (VU.unsafeIndex xs i) y))
zipOperands f (Literal x) (Column ys) =
    Column (parGenerateUnboxedInline (VU.length ys) (f x . VU.unsafeIndex ys))
zipOperands f (Column xs) (Column ys) =
    Column
        ( parGenerateUnboxedInline
            (min (VU.length xs) (VU.length ys))
            (\i -> f (VU.unsafeIndex xs i) (VU.unsafeIndex ys i))
        )
{-# INLINE zipOperands #-}

mergeLoop ::
    (VU.Unbox a) => VU.Vector Bool -> Branch a -> Branch a -> VU.Vector a
mergeLoop cs l r = case (l, r) of
    -- With a value per chosen row, the output is filled in row order.
    (ChosenRows _, _) -> inOrder
    (_, ChosenRows _) -> inOrder
    _ ->
        parGenerateUnboxedInline
            n
            (\i -> if VU.unsafeIndex cs i then at l i 0 else at r i 0)
  where
    n = VU.length cs
    -- Row i's value, given how many values this branch has given out.
    at (Constant x) _ _ = x
    at (EveryRow xs) i _ = VU.unsafeIndex xs i
    at (ChosenRows xs) _ used = VU.unsafeIndex xs used
    {-# INLINE at #-}
    inOrder = runST $ do
        out <- VUM.unsafeNew n
        let go !i !lUsed !rUsed
                | i >= n = pure ()
                | VU.unsafeIndex cs i =
                    VUM.unsafeWrite out i (at l i lUsed) >> go (i + 1) (lUsed + 1) rUsed
                | otherwise =
                    VUM.unsafeWrite out i (at r i rUsed) >> go (i + 1) lUsed (rUsed + 1)
        go 0 0 0
        VU.unsafeFreeze out
{-# INLINE mergeLoop #-}

-- | The positions where the condition holds and where it does not.
partitionRows :: VU.Vector Bool -> (VU.Vector Int, VU.Vector Int)
partitionRows cs = runST $ do
    let n = VU.length cs
    yes <- VUM.unsafeNew n
    no <- VUM.unsafeNew n
    -- Write to both and advance one side, so there is no data-dependent branch.
    let go !i !ny !nn
            | i >= n = pure (ny, nn)
            | otherwise = do
                let c = fromEnum (VU.unsafeIndex cs i)
                VUM.unsafeWrite yes ny i
                VUM.unsafeWrite no nn i
                go (i + 1) (ny + c) (nn + 1 - c)
    (ny, nn) <- go 0 0 0
    (,) <$> VU.unsafeFreeze (VUM.take ny yes) <*> VU.unsafeFreeze (VUM.take nn no)

intToDouble :: VU.Vector Int -> VU.Vector Double
intToDouble v = parGenerateUnboxedInline (VU.length v) (fromIntegral . VU.unsafeIndex v)
{-# NOINLINE intToDouble #-}

-- | Gather a dictionary-level unboxed result vector by an 'IndexVector'.
gatherDictResult ::
    (VU.Unbox a) => IndexVector -> a -> VU.Vector a -> VU.Vector a
gatherDictResult sel negVal dictRes = case sel of
    Indices32 sv ->
        parGenerateUnboxedInline (VU.length sv) $ \i ->
            let !r = fromIntegral (VU.unsafeIndex sv i) :: Int
             in if r < 0 then negVal else VU.unsafeIndex dictRes r
    Indices64 sv ->
        parGenerateUnboxedInline (VU.length sv) $ \i ->
            let !r = fromIntegral (VU.unsafeIndex sv i) :: Int
             in if r < 0 then negVal else VU.unsafeIndex dictRes r
{-# INLINE gatherDictResult #-}

-- | Whether each row of a packed Text column equals a literal.
packedEqLit :: Bool -> PackedTextView -> T.Text -> VU.Vector Bool
packedEqLit wantEq p@(PackedTextView (PackedBytes arr offs) sel _) lit@(Text la lo ll)
    | Just s <- sel
    , let !dictN = max 0 (byteOffsetsCount offs - 1)
    , dictN > 0
    , dictN * 2 <= packedTextViewLength p =
        let !dictRes = packedEqLit wantEq (PackedTextView (PackedBytes arr offs) Nothing False) lit
            !negVal = (ll == 0) == wantEq
         in gatherDictResult s negVal dictRes
    | otherwise =
        -- Match the layout once for two offset reads per row.
        case (sel, offs) of
            (Nothing, Offsets32 o) -> gen id (off32 o)
            (Nothing, Offsets64 o) -> gen id (off64 o)
            (Just s, Offsets32 o) -> gen (indexVecAt s) (off32 o)
            (Just s, Offsets64 o) -> gen (indexVecAt s) (off64 o)
  where
    off32 o i = fromIntegral (VU.unsafeIndex o i)
    off64 o i = fromIntegral (VU.unsafeIndex o i)
    -- A negative base row is the empty string.
    gen base off =
        parGenerateUnboxedInline (packedTextViewLength p) $ \i ->
            let !r = base i
                !o = if r < 0 then 0 else off r
                !l = if r < 0 then 0 else off (r + 1) - o
             in (l == ll && sliceEqBytes arr o l la lo ll) == wantEq
    {-# INLINE gen #-}
{-# NOINLINE packedEqLit #-}

-- | Test packed rows for a literal using dictionary reuse and SWAR search.
packedContainsLit :: PackedTextView -> T.Text -> VU.Vector Bool
packedContainsLit p@(PackedTextView (PackedBytes arr@(ByteArray arr#) offs) sel _) lit@(Text la lo ll)
    | ll == 0 = VU.replicate (packedTextViewLength p) True
    | Just s <- sel
    , let !dictN = max 0 (byteOffsetsCount offs - 1)
    , dictN > 0
    , dictN * 2 <= packedTextViewLength p =
        let !dictRes = packedContainsLit (PackedTextView (PackedBytes arr offs) Nothing False) lit
         in gatherDictResult s False dictRes
    | otherwise = case (sel, offs) of
        (Nothing, Offsets32 o) -> gen id (off32 o)
        (Nothing, Offsets64 o) -> gen id (off64 o)
        (Just s, Offsets32 o) -> gen (indexVecAt s) (off32 o)
        (Just s, Offsets64 o) -> gen (indexVecAt s) (off64 o)
  where
    off32 o i = fromIntegral (VU.unsafeIndex o i)
    off64 o i = fromIntegral (VU.unsafeIndex o i)
    !first8 = A.unsafeIndex la lo
    !last8 = A.unsafeIndex la (lo + ll - 1)
    !loOnes = 0x0101010101010101 :: Word64
    !hiBits = 0x8080808080808080 :: Word64
    !mask0 = loOnes * fromIntegral first8
    !maskLast = loOnes * fromIntegral last8
    !midLen = ll - 2
    !loMid = lo + 1

    readW64 :: Int -> Word64
    readW64 (I# k#) = W64# (indexWord8ArrayAsWord64# arr# k#)
    {-# INLINE readW64 #-}

    hasZeroBytes :: Word64 -> Word64
    hasZeroBytes !x = (x - loOnes) .&. complement x .&. hiBits
    {-# INLINE hasZeroBytes #-}

    gen base off =
        parGenerateUnboxedInline (packedTextViewLength p) $ \i ->
            let !r = base i
             in r >= 0 && search (off r) (off (r + 1))
    {-# INLINE gen #-}

    search !o !end
        | ll == 1 = search1 o
        | otherwise = search2 o
      where
        !lastStart = end - ll

        -- Single-byte needle: SWAR 8 bytes per iteration.
        search1 !k
            | k + 8 <= end =
                let !z = hasZeroBytes (readW64 k `xor` mask0)
                 in z /= 0 || search1 (k + 8)
            | otherwise = tail1 k
        tail1 !k
            | k >= end = False
            | A.unsafeIndex arr k == first8 = True
            | otherwise = tail1 (k + 1)

        -- Use SWAR to find both end bytes before comparing the full needle.
        search2 !k
            | k + 7 <= lastStart =
                let !z0 = hasZeroBytes (readW64 k `xor` mask0)
                    !zL = hasZeroBytes (readW64 (k + ll - 1) `xor` maskLast)
                    !hits = z0 .&. zL
                 in checkHits k hits
            | otherwise = tail2 k

        checkHits !k !hits
            | hits == 0 = search2 (k + 8)
            | otherwise =
                let !byteOff = countTrailingZeros hits `unsafeShiftR` 3
                    !cand = k + byteOff
                 in ( (midLen == 0 || sliceEqBytes arr (cand + 1) midLen la loMid midLen)
                        || checkHits k (hits .&. (hits - 1))
                    )

        tail2 !k
            | k > lastStart = False
            | A.unsafeIndex arr k == first8
                && A.unsafeIndex arr (k + ll - 1) == last8
                && (midLen == 0 || sliceEqBytes arr (k + 1) midLen la loMid midLen) =
                True
            | otherwise = tail2 (k + 1)
{-# NOINLINE packedContainsLit #-}

-- | Count UTF-8 lead bytes per packed row using SWAR.
packedCharCount :: PackedTextView -> VU.Vector Int
packedCharCount p@(PackedTextView (PackedBytes arr@(ByteArray arr#) offs) sel _)
    | Just s <- sel
    , let !dictN = max 0 (byteOffsetsCount offs - 1)
    , dictN > 0
    , dictN * 2 <= packedTextViewLength p =
        let !dictRes = packedCharCount (PackedTextView (PackedBytes arr offs) Nothing False)
         in gatherDictResult s 0 dictRes
    | otherwise = case (sel, offs) of
        (Nothing, Offsets32 o) -> gen id (off32 o)
        (Nothing, Offsets64 o) -> gen id (off64 o)
        (Just s, Offsets32 o) -> gen (indexVecAt s) (off32 o)
        (Just s, Offsets64 o) -> gen (indexVecAt s) (off64 o)
  where
    off32 o i = fromIntegral (VU.unsafeIndex o i)
    off64 o i = fromIntegral (VU.unsafeIndex o i)
    !hiBits = 0x8080808080808080 :: Word64
    gen base off =
        parGenerateUnboxedInline (packedTextViewLength p) $ \i ->
            let !r = base i
             in if r < 0 then 0 else countWord (off r) (off (r + 1)) 0
    {-# INLINE gen #-}
    countWord !k !end !n
        | k + 8 <= end =
            let !(I# k#) = k
                !w = W64# (indexWord8ArrayAsWord64# arr# k#)
                !cont = (w .&. hiBits) .&. (complement w `unsafeShiftL` 1)
             in countWord (k + 8) end (n + 8 - popCount cont)
        | otherwise = countByte k end n
    countByte !k !end !n
        | k >= end = n
        | A.unsafeIndex arr k .&. 0xC0 == 0x80 = countByte (k + 1) end n
        | otherwise = countByte (k + 1) end (n + 1)
{-# NOINLINE packedCharCount #-}

-- | @sum (map f v)@ as one parallel loop with no intermediate column.
parSumBy :: (VU.Unbox a, Num b) => (a -> b) -> VU.Vector a -> b
parSumBy f v =
    sumStrict 0 (parChunks parThreshold (VU.length v) (\lo hi -> go lo hi 0))
  where
    sumStrict !acc [] = acc
    sumStrict !acc (x : xs) = sumStrict (acc + x) xs
    go !i !hi !acc
        | i >= hi = acc
        | otherwise = go (i + 1) hi (acc + f (VU.unsafeIndex v i))
{-# INLINE parSumBy #-}

-- | Unboxed parallel membership test over a canonical 'IntervalSet'. When
inIntervalsUnboxed ::
    forall a.
    (VU.Unbox a, Ord a) =>
    Bool -> IntervalSet a -> VU.Vector a -> VU.Vector Bool
inIntervalsUnboxed isTotal (IntervalSet ivs) v
    | n == 0 = VU.empty
    | otherwise = case ivs of
        [] -> VU.replicate n False
        [Interval NegInf PosInf]
            | isTotal -> VU.replicate n True
            | otherwise ->
                parGenerateUnboxedInline n (\i -> let !x = VU.unsafeIndex v i in x == x)
        [Interval (LoIncl lo) (UpIncl hi)] ->
            parGenerateUnboxedInline
                n
                (\i -> let !x = VU.unsafeIndex v i in x >= lo && x <= hi)
        [iv] ->
            parGenerateUnboxedInline n (inInterval iv . VU.unsafeIndex v)
        [iv1, iv2] ->
            parGenerateUnboxedInline
                n
                (\i -> let !x = VU.unsafeIndex v i in inInterval iv1 x || inInterval iv2 x)
        _ ->
            let !(loVals, loKinds, hiVals, hiKinds) = packBounds (VU.unsafeIndex v 0) ivs
                !lastIdx = VU.length loVals - 1
             in parGenerateUnboxedInline n $ \i ->
                    let !x = VU.unsafeIndex v i
                     in (isTotal || x == x)
                            && bsearchUnboxed loVals loKinds hiVals hiKinds 0 lastIdx x
  where
    !n = VU.length v
{-# INLINE inIntervalsUnboxed #-}

packBounds ::
    (VU.Unbox a) =>
    a ->
    [Interval a] ->
    (VU.Vector a, VU.Vector Word8, VU.Vector a, VU.Vector Word8)
packBounds !dummy ivs =
    ( VU.fromList [loVal lo | Interval lo _ <- ivs]
    , VU.fromList [loKind lo | Interval lo _ <- ivs]
    , VU.fromList [hiVal hi | Interval _ hi <- ivs]
    , VU.fromList [hiKind hi | Interval _ hi <- ivs]
    )
  where
    loVal NegInf = dummy
    loVal (LoIncl a) = a
    loVal (LoExcl a) = a
    loKind :: LowerBound a -> Word8
    loKind NegInf = 0
    loKind (LoIncl _) = 1
    loKind (LoExcl _) = 2
    hiVal PosInf = dummy
    hiVal (UpIncl b) = b
    hiVal (UpExcl b) = b
    hiKind :: UpperBound a -> Word8
    hiKind PosInf = 0
    hiKind (UpIncl _) = 1
    hiKind (UpExcl _) = 2

bsearchUnboxed ::
    (VU.Unbox a, Ord a) =>
    VU.Vector a ->
    VU.Vector Word8 ->
    VU.Vector a ->
    VU.Vector Word8 ->
    Int ->
    Int ->
    a ->
    Bool
bsearchUnboxed !loVals !loKinds !hiVals !hiKinds !lo !hi !x
    | lo > hi = False
    | otherwise =
        let !mid = (lo + hi) `unsafeShiftR` 1
            !lk = VU.unsafeIndex loKinds mid
            !okLo =
                lk == 0
                    || ( if lk == 1
                            then x >= VU.unsafeIndex loVals mid
                            else x > VU.unsafeIndex loVals mid
                       )
         in if not okLo
                then bsearchUnboxed loVals loKinds hiVals hiKinds lo (mid - 1) x
                else
                    let !hk = VU.unsafeIndex hiKinds mid
                        !okHi =
                            hk == 0
                                || ( if hk == 1
                                        then x <= VU.unsafeIndex hiVals mid
                                        else x < VU.unsafeIndex hiVals mid
                                   )
                     in (okHi || bsearchUnboxed loVals loKinds hiVals hiKinds (mid + 1) hi x)
{-# INLINE bsearchUnboxed #-}
