{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE Strict #-}
{-# LANGUAGE UnboxedTuples #-}
{-# LANGUAGE UnliftedFFITypes #-}

-- | Typed column passes pulling back field slices into columnar storage.
module DataFrame.IO.CSV.Internal.Passes (
    ColumnEnv (..),
    NullSpec (..),
    PassCol (..),
    PassResult,
    passColumn,
    nullSpecFor,
    isNullSlice,
    isNullText,
    rowAt,
    intPass,
    doublePass,
    boolPass,
    textPass,
    textPassCol,
    datePass,
    allNullPass,
) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import qualified Data.ByteString.Unsafe as BSU
import qualified Data.Text as T
import qualified Data.Text.Array as TA
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive.Mutable as VPM
import qualified Data.Vector.Storable as VS
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad (when)
import Control.Monad.ST (RealWorld, stToIO)
import Data.Array.Byte (MutableByteArray (..))
import Data.Int (Int32)
import qualified Data.Primitive.ByteArray as PBA
import Data.Word (Word32, Word8)
import Foreign.C.Types (CSize (..))
import Foreign.Marshal.Alloc (alloca)
import Foreign.Ptr (Ptr, nullPtr, plusPtr)
import Foreign.Storable (peek, poke)
import GHC.Exts (
    Int (..),
    Int#,
    MutableByteArray#,
    Ptr (..),
    copyAddrToByteArray#,
    isTrue#,
    plusAddr#,
    (+#),
    (>=#),
 )
import GHC.IO (IO (..))

import DataFrame.IO.CSV.Internal.Index (quote)
import DataFrame.IO.CSV.Internal.Options (
    ReadOptions (..),
    defaultReadOptions,
 )
import DataFrame.IO.CSV.Internal.Slice
import DataFrame.Internal.Column (
    BitSlice (..),
    Column (..),
    Columnable,
    LogicalType (..),
    PhysicalArray (..),
    ValidityMask (..),
    fromUnboxedVector,
    fromVector,
    mkPackedBytes32,
    mkPhysicalArray,
    mkTextColumn,
    mkValidityMask,
 )
import DataFrame.Internal.Column.Bits (packValidityMask)
import DataFrame.Internal.Column.Builder (
    ColumnBuilder (..),
    TextChunk (..),
    appendNum,
    appendText,
    appendTextSliceFromPtr,
    freezeTextChunk,
    mergeTextChunks,
    newNumBuilder,
    newTextBuilder,
 )
import DataFrame.Internal.Parsing.Fast (
    isMissingFieldIn,
    isMissingFieldSlice,
    parseBoolFieldSlice,
    parseDateFieldSlice,
    parseDoubleFieldSlice,
    parseIntFieldSlice,
 )
import DataFrame.Operations.Typing (
    SafeReadMode (..),
    isNullishOrMissing,
    parseTimeOpt,
 )

-- | Per-read context shared by every column pass.
data ColumnEnv = ColumnEnv
    { ceCtx :: !FieldCtx
    , ceRows :: !(VS.Vector Int)
    , ceRowOffset :: !Int
    , ceNumRow :: !Int
    , cePtr :: !(Ptr Word8)
    , ceTextHint :: !Int
    , ceOpts :: !ReadOptions
    }

-- | Byte-level null predicate determined by 'missingIndicators' and mode.
data NullSpec
    = NullNone
    | NullCanonical
    | NullCustom ![BS.ByteString] ![T.Text]

nullSpecFor :: ReadOptions -> SafeReadMode -> NullSpec
nullSpecFor _ EitherRead = NullNone
nullSpecFor opts _
    | null toks = NullNone
    | toks == missingIndicators defaultReadOptions = NullCanonical
    | otherwise = NullCustom (map TE.encodeUtf8 toks) toks
  where
    toks = missingIndicators opts

{-# INLINE isNullSlice #-}
isNullSlice :: NullSpec -> BS.ByteString -> Int -> Int -> Bool
isNullSlice NullNone _ _ _ = False
isNullSlice NullCanonical bs s e = isMissingFieldSlice bs s e
isNullSlice (NullCustom extras _) bs s e =
    isMissingFieldIn extras (sliceBS bs s e)

-- | Text-level null predicate for trimmed fields.
isNullText :: NullSpec -> T.Text -> Bool
isNullText NullNone _ = False
isNullText NullCanonical t =
    isNullishOrMissing (missingIndicators defaultReadOptions) t
isNullText (NullCustom _ toks) t = t `elem` toks

-- | Output of a single column pass.
data PassCol = PassFull !Column | PassText !TextChunk

-- | Materialize a 'PassCol' into a 'Column'.
passColumn :: PassCol -> Column
passColumn (PassFull c) = c
passColumn (PassText tc) = mergeTextChunks [tc]

-- | Result of a fallible pass, reporting the first failing row index on error.
type PassResult = Either Int PassCol

-- | Contravariant row reindexing morphism @LogicalRow -> PhysicalRow@.
rowAt :: ColumnEnv -> Int -> Int
rowAt env i
    | VS.null (ceRows env) = ceRowOffset env + i
    | otherwise = VS.unsafeIndex (ceRows env) i
{-# INLINE rowAt #-}

foreign import ccall unsafe "process_csv.h parse_double_col_u32"
    c_parse_double_col_u32 ::
        Ptr Word8 ->
        CSize ->
        Ptr Word32 ->
        CSize ->
        CSize ->
        CSize ->
        CSize ->
        MutableByteArray# RealWorld ->
        IO CSize

foreign import ccall unsafe "process_csv.h parse_int_col_u32"
    c_parse_int_col_u32 ::
        Ptr Word8 ->
        CSize ->
        Ptr Word32 ->
        CSize ->
        CSize ->
        CSize ->
        CSize ->
        MutableByteArray# RealWorld ->
        IO CSize

foreign import ccall unsafe "process_csv.h extract_text_col_u32"
    c_extract_text_col_u32 ::
        Ptr Word8 ->
        CSize ->
        Ptr Word32 ->
        CSize ->
        CSize ->
        CSize ->
        CSize ->
        MutableByteArray# RealWorld ->
        CSize ->
        MutableByteArray# RealWorld ->
        Ptr CSize ->
        IO CSize

-- | Check whether a column is eligible for the uniform 32-bit C batch kernel.
uniform32Target :: ColumnEnv -> Int -> Maybe (VS.Vector Word32, Int)
uniform32Target env col = case fcLayout (ceCtx env) of
    LayoutUniform32 d32 stride
        | VS.null (ceRows env) && not (fcTrim (ceCtx env)) && col < stride ->
            Just (d32, stride)
    _ -> Nothing
{-# INLINE uniform32Target #-}

-- | Generic unboxed builder pass used for 'Bool' and fallback shapes.
{-# INLINE unboxedPass #-}
unboxedPass ::
    (Columnable a, VU.Unbox a) =>
    ColumnEnv ->
    NullSpec ->
    Int ->
    Bool ->
    a ->
    (BS.ByteString -> Int -> Int -> Maybe a) ->
    IO PassResult
unboxedPass env nspec col nullOnFail nullVal parser = do
    let ctx = ceCtx env
        bs = fcBS ctx
        !(I# n) = ceNumRow env
    b <- stToIO (newNumBuilder nullVal (ceNumRow env))
    let go :: Int# -> IO PassResult
        go i
            | isTrue# (i >=# n) =
                Right . PassFull <$> stToIO (freezeBuilder b)
            | otherwise =
                withParseSlice ctx (rowAt env (I# i)) col $ \s e ->
                    if isNullSlice nspec bs s e
                        then stToIO (appendNull b) >> go (i +# 1#)
                        else case parser bs s e of
                            Just v -> stToIO (appendNum b v) >> go (i +# 1#)
                            Nothing
                                | nullOnFail ->
                                    stToIO (appendNull b) >> go (i +# 1#)
                                | otherwise -> pure (Left (I# i))
    go 0#

-- | Finish remaining rows of a pre-allocated numeric vector after a C prefix.
{-# INLINE finishNumericTail #-}
finishNumericTail ::
    (Columnable a, VU.Unbox a) =>
    ColumnEnv ->
    NullSpec ->
    Int ->
    Bool ->
    a ->
    (BS.ByteString -> Int -> Int -> Maybe a) ->
    VUM.IOVector a ->
    Int ->
    IO PassResult
finishNumericTail env nspec col nullOnFail zeroVal parser out startRow = do
    let ctx = ceCtx env
        bs = fcBS ctx
        !nRows = ceNumRow env
        !(I# n#) = nRows
        !(I# start#) = startRow
        freezeNullable val = do
            vec <- VU.unsafeFreeze out
            vm <- stToIO (packValidityMask nRows val)
            case fromUnboxedVector vec of
                Column lt pa ->
                    pure
                        ( Right
                            (PassFull (Column (LNullable lt) (mkPhysicalArray nRows vm (arrayStorage pa))))
                        )
        writeNull val idx = do
            VUM.unsafeWrite out idx zeroVal
            VUM.unsafeWrite val idx (0 :: Word8)
        goNulls val i
            | isTrue# (i >=# n#) = freezeNullable val
            | otherwise =
                withParseSlice ctx (rowAt env (I# i)) col $ \s e ->
                    if isNullSlice nspec bs s e
                        then writeNull val (I# i) >> goNulls val (i +# 1#)
                        else case parser bs s e of
                            Nothing
                                | nullOnFail -> writeNull val (I# i) >> goNulls val (i +# 1#)
                                | otherwise -> pure (Left (I# i))
                            Just v -> do
                                VUM.unsafeWrite out (I# i) v
                                VUM.unsafeWrite val (I# i) (1 :: Word8)
                                goNulls val (i +# 1#)
        enterNulls i = do
            val <- VUM.replicate nRows (1 :: Word8)
            writeNull val (I# i)
            goNulls val (i +# 1#)
        go i
            | isTrue# (i >=# n#) = do
                vec <- VU.unsafeFreeze out
                pure (Right (PassFull (fromUnboxedVector vec)))
            | otherwise =
                withParseSlice ctx (rowAt env (I# i)) col $ \s e ->
                    if isNullSlice nspec bs s e
                        then enterNulls i
                        else case parser bs s e of
                            Nothing
                                | nullOnFail -> enterNulls i
                                | otherwise -> pure (Left (I# i))
                            Just v -> VUM.unsafeWrite out (I# i) v >> go (i +# 1#)
    go start#

intPass :: ColumnEnv -> NullSpec -> Int -> Bool -> IO PassResult
intPass env nspec col nullOnFail = do
    let !nRows = ceNumRow env
    out <- VUM.unsafeNew nRows
    startRow <- case (uniform32Target env col, out) of
        (Just (d32, stride), VUB.MV_Int (VPM.MVector 0 _ (PBA.MutableByteArray mba#))) ->
            VS.unsafeWith d32 $ \dPtr ->
                fromIntegral
                    <$> c_parse_int_col_u32
                        (cePtr env)
                        (fromIntegral (fcContentLen (ceCtx env)))
                        dPtr
                        (fromIntegral stride)
                        (fromIntegral (ceRowOffset env))
                        (fromIntegral nRows)
                        (fromIntegral col)
                        mba#
        _ -> pure 0
    finishNumericTail
        env
        nspec
        col
        nullOnFail
        (0 :: Int)
        parseIntFieldSlice
        out
        startRow

doublePass :: ColumnEnv -> NullSpec -> Int -> Bool -> IO PassResult
doublePass env nspec col nullOnFail = do
    let !nRows = ceNumRow env
    out <- VUM.unsafeNew nRows
    startRow <- case (uniform32Target env col, out) of
        ( Just (d32, stride)
            , VUB.MV_Double (VPM.MVector 0 _ (PBA.MutableByteArray mba#))
            ) ->
                VS.unsafeWith d32 $ \dPtr ->
                    fromIntegral
                        <$> c_parse_double_col_u32
                            (cePtr env)
                            (fromIntegral (fcContentLen (ceCtx env)))
                            dPtr
                            (fromIntegral stride)
                            (fromIntegral (ceRowOffset env))
                            (fromIntegral nRows)
                            (fromIntegral col)
                            mba#
        _ -> pure 0
    finishNumericTail
        env
        nspec
        col
        nullOnFail
        (0.0 :: Double)
        parseDoubleFieldSlice
        out
        startRow

boolPass :: ColumnEnv -> NullSpec -> Int -> Bool -> IO PassResult
boolPass env nspec col nullOnFail =
    unboxedPass env nspec col nullOnFail False parseBoolFieldSlice

-- | Shared tail copier for 'textPass' and 'textPassCol' with an offset writer.
{-# INLINE copyTextTail #-}
copyTextTail ::
    ColumnEnv ->
    NullSpec ->
    Int ->
    (Int -> Int -> IO ()) ->
    TA.MArray RealWorld ->
    Int ->
    Int ->
    Int ->
    IO (TA.Array, Int, Maybe (VUM.IOVector Word8))
copyTextTail env nspec col writeOff arr0 cap0 startRow startPos = do
    let ctx = ceCtx env
        bs = fcBS ctx
        ptr@(Ptr baseAddr#) = cePtr env
        !nRows = ceNumRow env
        !(I# n#) = nRows
        !(I# start#) = startRow
        copyAddr (MutableByteArray mba#) (I# dstOff#) (I# srcOff#) (I# len#) =
            IO $ \s0 ->
                case copyAddrToByteArray# (plusAddr# baseAddr# srcOff#) mba# dstOff# len# s0 of
                    s1 -> (# s1, () #)
        growIfNeeded arr !cap !need
            | need <= cap = pure (arr, cap)
            | otherwise = do
                let !cap' = max need (cap * 2)
                arr' <- stToIO (TA.resizeM arr cap')
                pure (arr', cap')
        copyUnescaped arr !cap !pos s e = do
            let bsU = TE.encodeUtf8 (unescapeDoubledQuotes (decodeSlice bs s e))
                !lenU = BS.length bsU
            (arr', !cap') <- growIfNeeded arr cap (pos + lenU)
            when (lenU > 0) $
                BSU.unsafeUseAsCStringLen bsU $ \(Ptr a#, l) ->
                    stToIO (TA.copyFromPointer arr' pos (Ptr a#) l)
            pure (arr', cap', pos + lenU)
        finish arr !cap !pos mVal = do
            when (pos < cap) $ stToIO (TA.shrinkM arr pos)
            frozenArr <- stToIO (TA.unsafeFreeze arr)
            pure (frozenArr, pos, mVal)
        go i arr !cap !pos mVal
            | isTrue# (i >=# n#) = finish arr cap pos mVal
            | otherwise =
                withFieldSlice ctx (rowAt env (I# i)) col $ \s e q ->
                    if isNullSlice nspec bs s e
                        then do
                            val <- maybe (VUM.replicate nRows (1 :: Word8)) pure mVal
                            VUM.unsafeWrite val (I# i) (0 :: Word8)
                            writeOff (I# i + 1) pos
                            go (i +# 1#) arr cap pos (Just val)
                        else do
                            hasQ <- if q then containsQuote ptr s e else pure False
                            if hasQ
                                then do
                                    (arr', !cap', !pos') <- copyUnescaped arr cap pos s e
                                    writeOff (I# i + 1) pos'
                                    go (i +# 1#) arr' cap' pos' mVal
                                else do
                                    let !len = e - s
                                        !pos' = pos + len
                                    (arr', !cap') <-
                                        if pos' <= cap
                                            then pure (arr, cap)
                                            else growIfNeeded arr cap pos'
                                    when (len > 0) $ copyAddr arr' pos s len
                                    writeOff (I# i + 1) pos'
                                    go (i +# 1#) arr' cap' pos' mVal
    go start# arr0 cap0 startPos Nothing

-- | Build a raw 'TextChunk' for chunk-parallel merging.
textPass :: ColumnEnv -> NullSpec -> Int -> IO TextChunk
textPass env nspec col
    | fcTrim (ceCtx env) = textPassBuilder env nspec col
    | otherwise = do
        let !nRows = ceNumRow env
            !initCap = max 64 (ceTextHint env)
        offs <- VUM.unsafeNew (nRows + 1)
        VUM.unsafeWrite offs 0 0
        arr0 <- stToIO (TA.new initCap)
        (frozenArr, used, mVal) <-
            copyTextTail env nspec col (VUM.unsafeWrite offs) arr0 initCap 0 0
        frozenOffs <- VU.unsafeFreeze offs
        vm <- maybe (pure AllValid) (stToIO . packValidityMask nRows) mVal
        pure (TextChunk frozenArr used frozenOffs vm)

-- | Build a packed text column directly using 32-bit offsets when under 1 GiB.
textPassCol :: ColumnEnv -> NullSpec -> Int -> IO Column
textPassCol env nspec col
    | fcTrim (ceCtx env) || fcContentLen (ceCtx env) >= 1073741824 =
        passColumn . PassText <$> textPass env nspec col
    | otherwise = do
        let ctx = ceCtx env
            !nRows = ceNumRow env
            !initCap = max 64 (max (ceTextHint env) ((fcContentLen ctx * 3) `div` 4))
        offs <- VUM.unsafeNew (nRows + 1) :: IO (VUM.IOVector Int32)
        VUM.unsafeWrite offs 0 0
        arr0 <- stToIO (TA.new initCap)
        (startRow, startPos) <- tryBatchTextC env nspec col initCap arr0 offs
        let writeOff32 idx v = VUM.unsafeWrite offs idx (fromIntegral v)
        (frozenArr, _, mVal) <-
            copyTextTail env nspec col writeOff32 arr0 initCap startRow startPos
        frozenOffs <- VU.unsafeFreeze offs
        vm <- maybe (pure AllValid) (stToIO . packValidityMask nRows) mVal
        pure (mkTextColumn nRows vm (mkPackedBytes32 frozenArr frozenOffs))

tryBatchTextC ::
    ColumnEnv ->
    NullSpec ->
    Int ->
    Int ->
    TA.MArray RealWorld ->
    VUM.IOVector Int32 ->
    IO (Int, Int)
tryBatchTextC env nspec col initCap (MutableByteArray bMba#) offs
    | case nspec of NullNone -> True; NullCanonical -> True; NullCustom _ _ -> False
    , Just (d32, stride) <- uniform32Target env col
    , VUB.MV_Int32 (VPM.MVector 0 _ (PBA.MutableByteArray oMba#)) <- offs =
        VS.unsafeWith d32 $ \dPtr ->
            alloca $ \posPtr -> do
                poke posPtr (0 :: CSize)
                done <-
                    c_extract_text_col_u32
                        (cePtr env)
                        (fromIntegral (fcContentLen (ceCtx env)))
                        dPtr
                        (fromIntegral stride)
                        (fromIntegral (ceRowOffset env))
                        (fromIntegral (ceNumRow env))
                        (fromIntegral col)
                        bMba#
                        (fromIntegral initCap)
                        oMba#
                        posPtr
                pos <- peek posPtr
                pure (fromIntegral done, fromIntegral pos)
tryBatchTextC _ _ _ _ _ _ = pure (0, 0)

-- | Trim-mode text pass using 'TextBuilder'.
textPassBuilder :: ColumnEnv -> NullSpec -> Int -> IO TextChunk
textPassBuilder env nspec col = do
    let ctx = ceCtx env
        bs = fcBS ctx
        ptr = cePtr env
        !(I# n) = ceNumRow env
    b <- stToIO (newTextBuilder (ceNumRow env) (ceTextHint env))
    let go :: Int# -> IO TextChunk
        go i
            | isTrue# (i >=# n) = stToIO (freezeTextChunk b)
            | otherwise =
                withFieldSlice ctx (rowAt env (I# i)) col $ \s e q ->
                    if fcTrim ctx && not q
                        then do
                            let t = T.strip (decodeSlice bs s e)
                            if isNullText nspec t
                                then stToIO (appendNull b)
                                else stToIO (appendText b t)
                            go (i +# 1#)
                        else
                            if isNullSlice nspec bs s e
                                then stToIO (appendNull b) >> go (i +# 1#)
                                else do
                                    hasQ <- if q then containsQuote ptr s e else pure False
                                    if hasQ
                                        then
                                            stToIO . appendText b $
                                                unescapeDoubledQuotes (decodeSlice bs s e)
                                        else
                                            stToIO $
                                                appendTextSliceFromPtr
                                                    b
                                                    (ptr `plusPtr` s)
                                                    (e - s)
                                    go (i +# 1#)
    go 0#

-- | Check for a doubled-quote candidate inside a quoted field's content.
containsQuote :: Ptr Word8 -> Int -> Int -> IO Bool
containsQuote ptr s e = do
    p <- BSI.memchr (ptr `plusPtr` s) quote (fromIntegral (e - s))
    pure (p /= nullPtr)
{-# INLINE containsQuote #-}

-- | Date pass: boxed (Day is not unboxable).
datePass :: ColumnEnv -> NullSpec -> Int -> Bool -> IO PassResult
datePass env nspec col nullOnFail = do
    let ctx = ceCtx env
        bs = fcBS ctx
        n = ceNumRow env
        dfmt = dateFormat (ceOpts env)
        parseAt s e
            | dfmt == "%Y-%m-%d" = parseDateFieldSlice bs s e
            | otherwise = parseTimeOpt dfmt (decodeSlice bs s e)
    out <- VM.new n
    let go !i !anyNull
            | i >= n = do
                vec <- V.unsafeFreeze out
                pure . Right . PassFull $
                    if anyNull
                        then fromVector vec
                        else fromVector (V.mapMaybe id vec)
            | otherwise =
                withParseSlice ctx (rowAt env i) col $ \s e ->
                    if isNullSlice nspec bs s e
                        then VM.unsafeWrite out i Nothing >> go (i + 1) True
                        else case parseAt s e of
                            Just d ->
                                VM.unsafeWrite out i (Just d) >> go (i + 1) anyNull
                            Nothing
                                | nullOnFail ->
                                    VM.unsafeWrite out i Nothing >> go (i + 1) True
                                | otherwise -> pure (Left i)
    go (0 :: Int) False

-- | Test whether every data cell of the column is null.
allNullPass :: ColumnEnv -> NullSpec -> Int -> IO Bool
allNullPass env nspec col = go 0
  where
    ctx = ceCtx env
    bs = fcBS ctx
    n = ceNumRow env
    go !i
        | i >= n = pure True
        | otherwise =
            withParseSlice ctx (rowAt env i) col $ \s e ->
                if isNullSlice nspec bs s e then go (i + 1) else pure False
