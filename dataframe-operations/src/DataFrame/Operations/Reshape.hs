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
import Control.Monad (when)
import Control.Monad.ST (ST, runST)
import Data.Bits (clearBit, setBit, unsafeShiftL, unsafeShiftR, (.&.))
import qualified Data.ByteString as BS
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, isNothing)
import Data.Primitive.Array (
    indexArray,
    newArray,
    unsafeFreezeArray,
    writeArray,
 )
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import qualified Data.Text.Internal as TI
import Data.Type.Equality (TestEquality (..), (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Generic.Mutable as VGM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM
import Data.Word (Word16, Word32, Word64, Word8)
import DataFrame.Errors (DataFrameException (..), TypeErrorContext (..))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (
    BitSlice (..),
    Column (..),
    Columnable,
    LogicalCodec (..),
    LogicalType (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    PrimitiveTag (..),
    ValidityMask (..),
    atIndicesStable,
    consumesValidity,
    fromList,
    fromVector,
    fromVectorLogical,
    hasMissing,
    indexLogical,
    intVecToPrimI64,
    logicalType,
    logicalTypeRep,
    mkAllNullArray,
    mkPackedBytes,
    mkPackedBytes32,
    mkPhysicalArray,
    nullSlotAny,
    validityIsValidAt,
    wordVecToPrimU64,
    wrapNullable,
 )
import DataFrame.Internal.DataFrame (
    DataFrame (..),
    columnNames,
    empty,
    fromColumns,
    getColumn,
    insertColumn,
    unsafeGetColumn,
 )
import DataFrame.Internal.Expression (Expr (Col))
import DataFrame.Internal.Row (Any (..))
import DataFrame.Operations.Core (columnAsVector)
import DataFrame.Operations.Subset (exclude)
import DataFrame.Operations.Transformations (derive)
import GHC.TypeLits (ErrorMessage (..), TypeError)
import Type.Reflection (TypeRep, Typeable, typeRep)
import Unsafe.Coerce (unsafeCoerce)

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
        go (Column (lt :: LogicalType c) pa) =
            let !nIn = arrayLength pa
             in case testEquality (logicalTypeRep lt) (typeRep @[a]) of
                    Just Refl ->
                        let rowAt = case (lt, arrayStorage pa) of
                                (LBoxed, BoxedStorage arr) ->
                                    \i -> unsafeCoerce (indexArray arr i) :: [a]
                                _ -> indexLogical lt pa
                         in explodeWithRowAt @a colName nIn rowAt df
                    Nothing -> case testEquality (logicalTypeRep lt) (typeRep @(Maybe [a])) of
                        Just Refl
                            | not allowNulls && hasMissing col ->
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
                                let !vm = arrayValidity pa
                                    rowAt = case (lt, arrayStorage pa) of
                                        (LNullable LBoxed, BoxedStorage arr) ->
                                            \i ->
                                                if validityIsValidAt vm i
                                                    then unsafeCoerce (indexArray arr i) :: [a]
                                                    else []
                                        _ -> fromMaybe [] . indexLogical lt pa
                                 in explodeWithRowAt @a colName nIn rowAt df
                        Nothing -> typeMismatch (logicalTypeRep lt)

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

explodeWithRowAt ::
    forall a.
    (Columnable a) =>
    T.Text ->
    Int ->
    (Int -> [a]) ->
    DataFrame ->
    DataFrame
explodeWithRowAt colName !nIn rowAt df =
    let ltA = logicalType @a
        (!totalLen, !rowIndices, !explodedCol)
            | consumesValidity ltA = explodeCompositeFallback @a nIn rowAt
            | otherwise =
                let (!tLen, !idxs, !pa) = explodeToPhysical ltA nIn rowAt
                 in (tLen, idxs, Column (LNullable ltA) pa)
        colIdx = columnIndices df M.!? colName
        gatheredCols =
            V.imap
                (\j c -> if Just j == colIdx then explodedCol else atIndicesStable rowIndices c)
                (columns df)
     in df
            { columns = gatheredCols
            , dataframeDimensions = (totalLen, snd (dataframeDimensions df))
            }

-- | Build exploded (totalLen, parentRowIndices, PhysicalArray) directly in ST
explodeToPhysical ::
    forall b.
    LogicalType b ->
    Int ->
    (Int -> [b]) ->
    (Int, VU.Vector Int, PhysicalArray)
explodeToPhysical lt !nIn rowAt = case lt of
    LPrimitive tag -> case tag of
        PInt -> explodePrimBuf 0 intVecToPrimI64 nIn rowAt
        PInt8 -> explodePrimBuf (0 :: Int8) PrimI8 nIn rowAt
        PInt16 -> explodePrimBuf (0 :: Int16) PrimI16 nIn rowAt
        PInt32 -> explodePrimBuf (0 :: Int32) PrimI32 nIn rowAt
        PInt64 -> explodePrimBuf (0 :: Int64) PrimI64 nIn rowAt
        PWord -> explodePrimBuf 0 wordVecToPrimU64 nIn rowAt
        PWord8 -> explodePrimBuf (0 :: Word8) PrimU8 nIn rowAt
        PWord16 -> explodePrimBuf (0 :: Word16) PrimU16 nIn rowAt
        PWord32 -> explodePrimBuf (0 :: Word32) PrimU32 nIn rowAt
        PWord64 -> explodePrimBuf (0 :: Word64) PrimU64 nIn rowAt
        PFloat -> explodePrimBuf (0 :: Float) PrimF32 nIn rowAt
        PDouble -> explodePrimBuf (0 :: Double) PrimF64 nIn rowAt
        PBool -> explodeBoolBuf nIn rowAt
    LText -> explodeTextBuf nIn rowAt
    LBytes -> explodeBytesBuf nIn rowAt
    LEncoded codec inner ->
        explodeToPhysical inner nIn (map (codecEncode codec) . rowAt)
    LBoxed -> explodeBoxedStorage nIn rowAt
    _ -> explodeStructuredPhysical lt nIn rowAt

countListRows :: Int -> (Int -> [b]) -> (Int, Int)
countListRows !nIn rowAt = go 0 0 0
  where
    listLen !acc [] = acc
    listLen !acc (_ : rs) = listLen (acc + 1) rs
    go !i !tot !nulls
        | i >= nIn = (tot, nulls)
        | otherwise = case rowAt i of
            [] -> go (i + 1) (tot + 1) (nulls + 1)
            xs -> go (i + 1) (tot + listLen 0 xs) nulls
{-# INLINE countListRows #-}

newAllValidBitmapST :: Int -> ST s (VUM.MVector s Word8)
newAllValidBitmapST !totalLen = do
    let !nBytes = (totalLen + 7) `unsafeShiftR` 3
        !remBits = totalLen .&. 7
    mBm <- VUM.replicate nBytes (0xFF :: Word8)
    when (remBits /= 0) $
        VUM.unsafeModify mBm (.&. ((1 `unsafeShiftL` remBits) - 1)) (nBytes - 1)
    pure mBm
{-# INLINE newAllValidBitmapST #-}

clearValidityBitST :: VUM.MVector s Word8 -> Int -> ST s ()
clearValidityBitST mBm !pos =
    VUM.unsafeModify mBm (\w -> clearBit w (pos .&. 7)) (pos `unsafeShiftR` 3)
{-# INLINE clearValidityBitST #-}

explodePrimBuf ::
    forall b.
    (VU.Unbox b) =>
    b ->
    (VU.Vector b -> PrimitiveBuffer) ->
    Int ->
    (Int -> [b]) ->
    (Int, VU.Vector Int, PhysicalArray)
explodePrimBuf !defVal wrapBuf !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | nullCnt == 0 =
        let (!idxs, !vals) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VUM.unsafeNew totalLen
                let go !i !out
                        | i >= nIn =
                            (,) <$> VU.unsafeFreeze mIdx <*> VU.unsafeFreeze mVal
                        | otherwise =
                            let writeList !pos [] = go (i + 1) pos
                                writeList !pos (!x : rest) = do
                                    VUM.unsafeWrite mIdx pos i
                                    VUM.unsafeWrite mVal pos x
                                    writeList (pos + 1) rest
                             in writeList out (rowAt i)
                go 0 0
         in ( totalLen
            , idxs
            , mkPhysicalArray totalLen AllValid (PrimitiveStorage (wrapBuf vals))
            )
    | otherwise =
        let (!idxs, !vals, !bm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VUM.unsafeNew totalLen
                mBm <- newAllValidBitmapST totalLen
                let go !i !out
                        | i >= nIn =
                            (,,)
                                <$> VU.unsafeFreeze mIdx
                                <*> VU.unsafeFreeze mVal
                                <*> VU.unsafeFreeze mBm
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VUM.unsafeWrite mVal out defVal
                                clearValidityBitST mBm out
                                go (i + 1) (out + 1)
                            xs ->
                                let writeList !pos [] = go (i + 1) pos
                                    writeList !pos (!x : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        VUM.unsafeWrite mVal pos x
                                        writeList (pos + 1) rest
                                 in writeList out xs
                go 0 0
            !vm = SomeValid (BitSlice 0 totalLen bm) nullCnt
         in (totalLen, idxs, mkPhysicalArray totalLen vm (PrimitiveStorage (wrapBuf vals)))
  where
    (!totalLen, !nullCnt) = countListRows nIn rowAt
{-# INLINE explodePrimBuf #-}

explodeBoolBuf ::
    Int -> (Int -> [Bool]) -> (Int, VU.Vector Int, PhysicalArray)
explodeBoolBuf !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | nullCnt == 0 =
        let !nBytes = (totalLen + 7) `unsafeShiftR` 3
            (!idxs, !bits) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mBits <- VUM.replicate nBytes (0 :: Word8)
                let go !i !out
                        | i >= nIn =
                            (,) <$> VU.unsafeFreeze mIdx <*> VU.unsafeFreeze mBits
                        | otherwise =
                            let writeList !pos [] = go (i + 1) pos
                                writeList !pos (!x : rest) = do
                                    VUM.unsafeWrite mIdx pos i
                                    when x $
                                        VUM.unsafeModify
                                            mBits
                                            (\w -> setBit w (pos .&. 7))
                                            (pos `unsafeShiftR` 3)
                                    writeList (pos + 1) rest
                             in writeList out (rowAt i)
                go 0 0
            !pb = PrimBit (BitSlice 0 totalLen bits)
         in (totalLen, idxs, mkPhysicalArray totalLen AllValid (PrimitiveStorage pb))
    | otherwise =
        let !nBytes = (totalLen + 7) `unsafeShiftR` 3
            (!idxs, !bits, !bm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mBits <- VUM.replicate nBytes (0 :: Word8)
                mBm <- newAllValidBitmapST totalLen
                let go !i !out
                        | i >= nIn =
                            (,,)
                                <$> VU.unsafeFreeze mIdx
                                <*> VU.unsafeFreeze mBits
                                <*> VU.unsafeFreeze mBm
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                clearValidityBitST mBm out
                                go (i + 1) (out + 1)
                            xs ->
                                let writeList !pos [] = go (i + 1) pos
                                    writeList !pos (!x : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        when x $
                                            VUM.unsafeModify
                                                mBits
                                                (\w -> setBit w (pos .&. 7))
                                                (pos `unsafeShiftR` 3)
                                        writeList (pos + 1) rest
                                 in writeList out xs
                go 0 0
            !vm = SomeValid (BitSlice 0 totalLen bm) nullCnt
            !pb = PrimBit (BitSlice 0 totalLen bits)
         in (totalLen, idxs, mkPhysicalArray totalLen vm (PrimitiveStorage pb))
  where
    (!totalLen, !nullCnt) = countListRows nIn rowAt

explodeTextBuf ::
    Int -> (Int -> [T.Text]) -> (Int, VU.Vector Int, PhysicalArray)
explodeTextBuf !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | totalBytes <= fromIntegral (maxBound :: Int32) =
        let (!idxs, !arr, !offs32, !vm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mArr <- TA.new totalBytes
                mOffs <- VUM.unsafeNew (totalLen + 1)
                VUM.unsafeWrite mOffs 0 (0 :: Int32)
                mBm <-
                    if nullCnt > 0 then Just <$> newAllValidBitmapST totalLen else pure Nothing
                let go !i !out !bPos
                        | i >= nIn = do
                            idxs' <- VU.unsafeFreeze mIdx
                            arr' <- TA.unsafeFreeze mArr
                            offs' <- VU.unsafeFreeze mOffs
                            vm' <- case mBm of
                                Nothing -> pure AllValid
                                Just bm -> (\v -> SomeValid (BitSlice 0 totalLen v) nullCnt) <$> VU.unsafeFreeze bm
                            pure (idxs', arr', offs', vm')
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VUM.unsafeWrite mOffs (out + 1) (fromIntegral bPos)
                                case mBm of
                                    Just bm -> clearValidityBitST bm out
                                    Nothing -> pure ()
                                go (i + 1) (out + 1) bPos
                            xs ->
                                let writeList !pos !bp [] = go (i + 1) pos bp
                                    writeList !pos !bp (TI.Text src sOff sLen : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        when (sLen > 0) $ TA.copyI sLen mArr bp src sOff
                                        let !bp' = bp + sLen
                                        VUM.unsafeWrite mOffs (pos + 1) (fromIntegral bp')
                                        writeList (pos + 1) bp' rest
                                 in writeList out bPos xs
                go 0 0 0
         in ( totalLen
            , idxs
            , mkPhysicalArray totalLen vm (PackedBytesStorage (mkPackedBytes32 arr offs32))
            )
    | otherwise =
        let (!idxs, !arr, !offs64, !vm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mArr <- TA.new totalBytes
                mOffs <- VUM.unsafeNew (totalLen + 1)
                VUM.unsafeWrite mOffs 0 (0 :: Int)
                mBm <-
                    if nullCnt > 0 then Just <$> newAllValidBitmapST totalLen else pure Nothing
                let go !i !out !bPos
                        | i >= nIn = do
                            idxs' <- VU.unsafeFreeze mIdx
                            arr' <- TA.unsafeFreeze mArr
                            offs' <- VU.unsafeFreeze mOffs
                            vm' <- case mBm of
                                Nothing -> pure AllValid
                                Just bm -> (\v -> SomeValid (BitSlice 0 totalLen v) nullCnt) <$> VU.unsafeFreeze bm
                            pure (idxs', arr', offs', vm')
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VUM.unsafeWrite mOffs (out + 1) bPos
                                case mBm of
                                    Just bm -> clearValidityBitST bm out
                                    Nothing -> pure ()
                                go (i + 1) (out + 1) bPos
                            xs ->
                                let writeList !pos !bp [] = go (i + 1) pos bp
                                    writeList !pos !bp (TI.Text src sOff sLen : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        when (sLen > 0) $ TA.copyI sLen mArr bp src sOff
                                        let !bp' = bp + sLen
                                        VUM.unsafeWrite mOffs (pos + 1) bp'
                                        writeList (pos + 1) bp' rest
                                 in writeList out bPos xs
                go 0 0 0
         in ( totalLen
            , idxs
            , mkPhysicalArray totalLen vm (PackedBytesStorage (mkPackedBytes arr offs64))
            )
  where
    sizeList !c !b [] = (c, b)
    sizeList !c !b (TI.Text _ _ l : rs) = sizeList (c + 1) (b + l) rs
    countText !i !tot !nulls !bytes
        | i >= nIn = (tot, nulls, bytes)
        | otherwise = case rowAt i of
            [] -> countText (i + 1) (tot + 1) (nulls + 1) bytes
            xs ->
                let (!cnt, !bs) = sizeList 0 0 xs
                 in countText (i + 1) (tot + cnt) nulls (bytes + bs)
    (!totalLen, !nullCnt, !totalBytes) = countText 0 0 0 0

explodeBytesBuf ::
    Int -> (Int -> [BS.ByteString]) -> (Int, VU.Vector Int, PhysicalArray)
explodeBytesBuf !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | otherwise =
        let (!idxs, !arr, !offs, !vm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mArr <- TA.new totalBytes
                mOffs <- VUM.unsafeNew (totalLen + 1)
                VUM.unsafeWrite mOffs 0 (0 :: Int)
                mBm <-
                    if nullCnt > 0 then Just <$> newAllValidBitmapST totalLen else pure Nothing
                let copyBs !dstPos bs =
                        let !l = BS.length bs
                            stepByte !k
                                | k >= l = pure ()
                                | otherwise = do
                                    TA.unsafeWrite mArr (dstPos + k) (BS.index bs k)
                                    stepByte (k + 1)
                         in stepByte 0
                    go !i !out !bPos
                        | i >= nIn = do
                            idxs' <- VU.unsafeFreeze mIdx
                            arr' <- TA.unsafeFreeze mArr
                            offs' <- VU.unsafeFreeze mOffs
                            vm' <- case mBm of
                                Nothing -> pure AllValid
                                Just bm -> (\v -> SomeValid (BitSlice 0 totalLen v) nullCnt) <$> VU.unsafeFreeze bm
                            pure (idxs', arr', offs', vm')
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VUM.unsafeWrite mOffs (out + 1) bPos
                                case mBm of
                                    Just bm -> clearValidityBitST bm out
                                    Nothing -> pure ()
                                go (i + 1) (out + 1) bPos
                            xs ->
                                let writeList !pos !bp [] = go (i + 1) pos bp
                                    writeList !pos !bp (bs : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        copyBs bp bs
                                        let !bp' = bp + BS.length bs
                                        VUM.unsafeWrite mOffs (pos + 1) bp'
                                        writeList (pos + 1) bp' rest
                                 in writeList out bPos xs
                go 0 0 0
         in ( totalLen
            , idxs
            , mkPhysicalArray totalLen vm (PackedBytesStorage (mkPackedBytes arr offs))
            )
  where
    sizeList !c !b [] = (c, b)
    sizeList !c !b (bs : rs) = sizeList (c + 1) (b + BS.length bs) rs
    countBs !i !tot !nulls !bytes
        | i >= nIn = (tot, nulls, bytes)
        | otherwise = case rowAt i of
            [] -> countBs (i + 1) (tot + 1) (nulls + 1) bytes
            xs ->
                let (!cnt, !bs) = sizeList 0 0 xs
                 in countBs (i + 1) (tot + cnt) nulls (bytes + bs)
    (!totalLen, !nullCnt, !totalBytes) = countBs 0 0 0 0

explodeBoxedStorage ::
    forall b.
    Int -> (Int -> [b]) -> (Int, VU.Vector Int, PhysicalArray)
explodeBoxedStorage !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | otherwise =
        let (!idxs, !arr, !vm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mArr <- newArray totalLen nullSlotAny
                mBm <-
                    if nullCnt > 0 then Just <$> newAllValidBitmapST totalLen else pure Nothing
                let go !i !out
                        | i >= nIn = do
                            idxs' <- VU.unsafeFreeze mIdx
                            arr' <- unsafeFreezeArray mArr
                            vm' <- case mBm of
                                Nothing -> pure AllValid
                                Just bm -> (\v -> SomeValid (BitSlice 0 totalLen v) nullCnt) <$> VU.unsafeFreeze bm
                            pure (idxs', arr', vm')
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                case mBm of
                                    Just bm -> clearValidityBitST bm out
                                    Nothing -> pure ()
                                go (i + 1) (out + 1)
                            xs ->
                                let writeList !pos [] = go (i + 1) pos
                                    writeList !pos (x : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        writeArray mArr pos (unsafeCoerce x)
                                        writeList (pos + 1) rest
                                 in writeList out xs
                go 0 0
         in (totalLen, idxs, mkPhysicalArray totalLen vm (BoxedStorage arr))
  where
    (!totalLen, !nullCnt) = countListRows nIn rowAt

explodeStructuredPhysical ::
    forall b.
    LogicalType b -> Int -> (Int -> [b]) -> (Int, VU.Vector Int, PhysicalArray)
explodeStructuredPhysical lt !nIn rowAt
    | nIn <= 0 = (0, VU.empty, mkPhysicalArray 0 AllValid EmptyStorage)
    | nullCnt == totalLen = (totalLen, VU.enumFromN 0 nIn, mkAllNullArray totalLen)
    | nullCnt == 0 =
        let (!idxs, !vals) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VGM.unsafeNew totalLen :: ST s (V.MVector s b)
                let go !i !out
                        | i >= nIn = (,) <$> VU.unsafeFreeze mIdx <*> V.unsafeFreeze mVal
                        | otherwise =
                            let writeList !pos [] = go (i + 1) pos
                                writeList !pos (x : rest) = do
                                    VUM.unsafeWrite mIdx pos i
                                    VGM.unsafeWrite mVal pos x
                                    writeList (pos + 1) rest
                             in writeList out (rowAt i)
                go 0 0
         in (totalLen, idxs, fromVectorLogical lt vals)
    | otherwise =
        -- Fill missing slots with the first valid element and attach
        let findSample !i
                | i >= nIn = error "explodeStructuredPhysical: unreachable all-null"
                | (x : _) <- rowAt i = x
                | otherwise = findSample (i + 1)
            sampleVal = findSample 0
            (!idxs, !vals, !bm) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VGM.unsafeNew totalLen :: ST s (V.MVector s b)
                mBm <- newAllValidBitmapST totalLen
                let go !i !out
                        | i >= nIn =
                            (,,)
                                <$> VU.unsafeFreeze mIdx
                                <*> V.unsafeFreeze mVal
                                <*> VU.unsafeFreeze mBm
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VGM.unsafeWrite mVal out sampleVal
                                clearValidityBitST mBm out
                                go (i + 1) (out + 1)
                            xs ->
                                let writeList !pos [] = go (i + 1) pos
                                    writeList !pos (x : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        VGM.unsafeWrite mVal pos x
                                        writeList (pos + 1) rest
                                 in writeList out xs
                go 0 0
            basePa = fromVectorLogical lt vals
            !vm = SomeValid (BitSlice 0 totalLen bm) nullCnt
         in (totalLen, idxs, mkPhysicalArray totalLen vm (arrayStorage basePa))
  where
    (!totalLen, !nullCnt) = countListRows nIn rowAt

explodeCompositeFallback ::
    forall a.
    (Columnable a) =>
    Int ->
    (Int -> [a]) ->
    (Int, VU.Vector Int, Column)
explodeCompositeFallback !nIn rowAt
    | nullCnt == 0 =
        let (!idxs, !vals) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VGM.unsafeNew totalLen :: ST s (V.MVector s a)
                let go !i !out
                        | i >= nIn = (,) <$> VU.unsafeFreeze mIdx <*> V.unsafeFreeze mVal
                        | otherwise =
                            let writeList !pos [] = go (i + 1) pos
                                writeList !pos (x : rest) = do
                                    VUM.unsafeWrite mIdx pos i
                                    VGM.unsafeWrite mVal pos x
                                    writeList (pos + 1) rest
                             in writeList out (rowAt i)
                go 0 0
         in (totalLen, idxs, wrapNullable (fromVector @a vals))
    | otherwise =
        let (!rowIndices, !explodedVals) = runST $ do
                mIdx <- VUM.unsafeNew totalLen
                mVal <- VGM.unsafeNew totalLen :: ST s (V.MVector s (Maybe a))
                let go !i !out
                        | i >= nIn = (,) <$> VU.unsafeFreeze mIdx <*> V.unsafeFreeze mVal
                        | otherwise = case rowAt i of
                            [] -> do
                                VUM.unsafeWrite mIdx out i
                                VGM.unsafeWrite mVal out Nothing
                                go (i + 1) (out + 1)
                            xs ->
                                let writeList !pos [] = go (i + 1) pos
                                    writeList !pos (x : rest) = do
                                        VUM.unsafeWrite mIdx pos i
                                        VGM.unsafeWrite mVal pos (Just x)
                                        writeList (pos + 1) rest
                                 in writeList out xs
                go 0 0
         in (totalLen, rowIndices, fromVector @(Maybe a) explodedVals)
  where
    (!totalLen, !nullCnt) = countListRows nIn rowAt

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
columnCells (Column (lt :: LogicalType a) pa) =
    let !n = arrayLength pa
     in case testEquality (logicalTypeRep lt) (typeRep @Any) of
            Just Refl -> V.generate n (indexLogical lt pa)
            Nothing -> case lt of
                LNullable inner -> case testEquality (logicalTypeRep inner) (typeRep @Any) of
                    Just Refl -> V.generate n (fromMaybe Null . indexLogical lt pa)
                    Nothing -> V.generate n (maybe Null Value . indexLogical lt pa)
                _ -> V.generate n (Value . indexLogical lt pa)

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
            Nothing -> fromVector (V.fromList cells)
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
