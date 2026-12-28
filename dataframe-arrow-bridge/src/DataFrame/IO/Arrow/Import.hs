{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExplicitNamespaces #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Validated import from Arrow C Data & Stream Interface structs.
module DataFrame.IO.Arrow.Import (
    ImportPolicy (..),
    DecimalPolicy (..),
    DuplicateColumnPolicy (..),
    defaultImportPolicy,
    strictSqlImportPolicy,
    fromArrowBatch,
    foldArrowStream,
    foldArrowStreamWith,
    fromArrowStream,
    fromArrowStreamWith,
) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import qualified Data.Map.Strict as M
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Base as VUB
import qualified Data.Vector.Unboxed.Mutable as VUM
import qualified DataFrame.Internal.Column as DI

import Control.Exception (evaluate, finally, mask, throwIO)
import Control.Monad (forM, forM_, unless, when)
import Control.Monad.ST (runST, stToIO)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.List (elemIndex)
import Data.Ratio ((%))
import Data.Time.Calendar (Day (ModifiedJulianDay))
import Data.Time.Clock (DiffTime, UTCTime (UTCTime), picosecondsToDiffTime)
import Data.Time.LocalTime (TimeOfDay, timeToTimeOfDay)
import Data.Type.Equality (TestEquality (testEquality), type (:~:) (Refl))
import Data.Word (Word16, Word32, Word64, Word8)
import Foreign (
    FunPtr,
    Ptr,
    Storable (peekElemOff),
    advancePtr,
    allocaBytes,
    castPtr,
    copyBytes,
    fillBytes,
    nullFunPtr,
    nullPtr,
    plusPtr,
 )
import Foreign.C.String (CString, peekCString)
import Foreign.C.Types (CInt (..))
import GHC.Float (castWord64ToDouble)
import Text.Read (readMaybe)
import Type.Reflection (typeRep)

import DataFrame.IO.Arrow.Concat (concatBatches)
import DataFrame.IO.Arrow.Internal
import DataFrame.Internal.Column (
    BitSlice (..),
    Column (..),
    LogicalType (..),
    PhysicalArray (..),
    PhysicalStorage (..),
    PrimitiveBuffer (..),
    PrimitiveTag (..),
    ValidityMask (..),
    consumesValidity,
    gatherPhysicalWithSentinel,
    indexLogical,
    logicalType,
    logicalTypeRep,
    mkAllNullColumn,
    mkEmptyArray,
    mkPackedBytes,
    mkPackedBytes32,
    mkPhysicalArray,
    mkTextColumn,
    mkValidityMask,
    validityIsValidAt,
 )
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)
import qualified DataFrame.Internal.Row as Row

foreign import ccall "dynamic"
    callStreamGetSchema ::
        FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt) ->
        Ptr ArrowArrayStream ->
        Ptr ArrowSchema ->
        IO CInt

foreign import ccall "dynamic"
    callStreamGetNext ::
        FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt) ->
        Ptr ArrowArrayStream ->
        Ptr ArrowArray ->
        IO CInt

foreign import ccall "dynamic"
    callStreamGetLastError ::
        FunPtr (Ptr ArrowArrayStream -> IO CString) ->
        Ptr ArrowArrayStream ->
        IO CString

-- | Import an Arrow RecordBatch from C Data Interface pointers and release it.
fromArrowBatch :: Ptr schema -> Ptr array -> IO DataFrame
fromArrowBatch rawSchema rawArray = do
    when (rawSchema == nullPtr) $ invalidArrow "NULL ArrowSchema pointer"
    when (rawArray == nullPtr) $ invalidArrow "NULL ArrowArray pointer"
    let schemaPtr = castPtr rawSchema :: Ptr ArrowSchema
        arrayPtr = castPtr rawArray :: Ptr ArrowArray
    mask $ \restore ->
        ( do
            relS <-
                readAt schemaPtr _schemaRelease ::
                    IO (FunPtr (Ptr ArrowSchema -> IO ()))
            when (relS == nullFunPtr) $
                invalidArrow "ArrowSchema is already released"
            relA <-
                readAt arrayPtr _arrayRelease ::
                    IO (FunPtr (Ptr ArrowArray -> IO ()))
            when (relA == nullFunPtr) $
                invalidArrow "ArrowArray is already released"
            restore (readBatchWithSchema schemaPtr arrayPtr)
        )
            `finally` ( releaseArrayIfLive arrayPtr
                            `finally` releaseSchemaIfLive schemaPtr
                      )

-- | How Arrow Decimal columns (@Decimal32/64/128/256@) are handled on import.
data DecimalPolicy
    = -- | Convert decimal columns to 'Double' (legacy default).
      DecimalAsDouble
    | -- | Reject decimal columns before conversion to avoid silent precision
      DecimalReject
    deriving (Eq, Show)

-- | How duplicate column names in an Arrow schema are handled on import.
data DuplicateColumnPolicy
    = AllowDuplicateColumns
    | RejectDuplicateColumns
    deriving (Eq, Show)

-- | Schema validation and conversion policy for Arrow stream imports.
data ImportPolicy = ImportPolicy
    { policyDecimal :: !DecimalPolicy
    , policyDuplicateColumns :: !DuplicateColumnPolicy
    }
    deriving (Eq, Show)

-- | Default backwards-compatible import policy.
defaultImportPolicy :: ImportPolicy
defaultImportPolicy =
    ImportPolicy
        { policyDecimal = DecimalAsDouble
        , policyDuplicateColumns = AllowDuplicateColumns
        }

-- | Conservative SQL import policy: rejects lossy decimal-to-Double coercion
strictSqlImportPolicy :: ImportPolicy
strictSqlImportPolicy =
    ImportPolicy
        { policyDecimal = DecimalReject
        , policyDuplicateColumns = RejectDuplicateColumns
        }

-- | Strict left fold over 'DataFrame' batches from an @ArrowArrayStream@.
foldArrowStream ::
    Ptr stream ->
    acc ->
    (acc -> DataFrame -> IO acc) ->
    IO acc
foldArrowStream = foldArrowStreamWith defaultImportPolicy

-- | Policy-aware strict left fold over 'DataFrame' batches from an
foldArrowStreamWith ::
    ImportPolicy ->
    Ptr stream ->
    acc ->
    (acc -> DataFrame -> IO acc) ->
    IO acc
foldArrowStreamWith policy rawStream z step = do
    when (rawStream == nullPtr) $ invalidArrow "NULL ArrowArrayStream pointer"
    let streamPtr = castPtr rawStream :: Ptr ArrowArrayStream
    mask $ \restore ->
        ( do
            relSt <-
                readAt streamPtr _streamRelease ::
                    IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
            when (relSt == nullFunPtr) $
                invalidArrow "ArrowArrayStream is already released"
            allocaBytes arrowSchemaSize $ \schemaBuf -> do
                fillBytes schemaBuf 0 arrowSchemaSize
                ( do
                        (getSchemaFn, getNextFn) <- readStreamCallbacks streamPtr
                        rcS <- callStreamGetSchema getSchemaFn streamPtr schemaBuf
                        when (rcS /= 0) $ throwStreamError streamPtr rcS
                        _ <- restore (emptyDataFrameFromSchemaWith policy schemaBuf)
                        let loop !acc = do
                                mDf <- pullNextBatch restore streamPtr getNextFn schemaBuf
                                case mDf of
                                    Nothing -> pure acc
                                    Just df -> do
                                        !acc' <- restore (step acc df)
                                        loop acc'
                        loop z
                    )
                    `finally` releaseSchemaIfLive schemaBuf
        )
            `finally` releaseStreamIfLive streamPtr

-- | Import an @ArrowArrayStream@ into one 'DataFrame', preserving schema.
fromArrowStream :: Ptr stream -> IO DataFrame
fromArrowStream = fromArrowStreamWith defaultImportPolicy

-- | Policy-aware import of an @ArrowArrayStream@ into one 'DataFrame'
fromArrowStreamWith :: ImportPolicy -> Ptr stream -> IO DataFrame
fromArrowStreamWith policy rawStream = do
    when (rawStream == nullPtr) $ invalidArrow "NULL ArrowArrayStream pointer"
    let streamPtr = castPtr rawStream :: Ptr ArrowArrayStream
    mask $ \restore ->
        ( do
            relSt <-
                readAt streamPtr _streamRelease ::
                    IO (FunPtr (Ptr ArrowArrayStream -> IO ()))
            when (relSt == nullFunPtr) $
                invalidArrow "ArrowArrayStream is already released"
            allocaBytes arrowSchemaSize $ \schemaBuf -> do
                fillBytes schemaBuf 0 arrowSchemaSize
                ( do
                        (getSchemaFn, getNextFn) <- readStreamCallbacks streamPtr
                        rcS <- callStreamGetSchema getSchemaFn streamPtr schemaBuf
                        when (rcS /= 0) $ throwStreamError streamPtr rcS
                        emptyDf <- restore (emptyDataFrameFromSchemaWith policy schemaBuf)
                        batchesRef <- newIORef []
                        let loop = do
                                mDf <- pullNextBatch restore streamPtr getNextFn schemaBuf
                                case mDf of
                                    Nothing -> pure ()
                                    Just df -> do
                                        modifyIORef' batchesRef (df :)
                                        loop
                        loop
                        batches <- reverse <$> readIORef batchesRef
                        case batches of
                            [] -> pure emptyDf
                            _ -> restore (evaluate (concatBatches batches))
                    )
                    `finally` releaseSchemaIfLive schemaBuf
        )
            `finally` releaseStreamIfLive streamPtr

readStreamCallbacks ::
    Ptr ArrowArrayStream ->
    IO
        ( FunPtr (Ptr ArrowArrayStream -> Ptr ArrowSchema -> IO CInt)
        , FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt)
        )
readStreamCallbacks streamPtr = do
    getSchemaFn <- readAt streamPtr _streamGetSchema
    when (getSchemaFn == nullFunPtr) $
        invalidArrow "NULL ArrowArrayStream.get_schema callback"
    getNextFn <- readAt streamPtr _streamGetNext
    when (getNextFn == nullFunPtr) $
        invalidArrow "NULL ArrowArrayStream.get_next callback"
    pure (getSchemaFn, getNextFn)

-- | Pull and decode one batch under 'mask' so arrayBuf cannot leak on cancel.
pullNextBatch ::
    (IO DataFrame -> IO DataFrame) ->
    Ptr ArrowArrayStream ->
    FunPtr (Ptr ArrowArrayStream -> Ptr ArrowArray -> IO CInt) ->
    Ptr ArrowSchema ->
    IO (Maybe DataFrame)
pullNextBatch restore streamPtr getNextFn schemaBuf =
    allocaBytes arrowArraySize $ \arrayBuf -> do
        fillBytes arrayBuf 0 arrowArraySize
        ( do
                rcN <- callStreamGetNext getNextFn streamPtr arrayBuf
                when (rcN /= 0) $ throwStreamError streamPtr rcN
                relA <-
                    readAt arrayBuf _arrayRelease ::
                        IO (FunPtr (Ptr ArrowArray -> IO ()))
                if relA == nullFunPtr
                    then pure Nothing
                    else Just <$> restore (readBatchWithSchema schemaBuf arrayBuf)
            )
            `finally` releaseArrayIfLive arrayBuf

throwStreamError :: Ptr ArrowArrayStream -> CInt -> IO a
throwStreamError streamPtr code = do
    getErrFn <-
        readAt streamPtr _streamGetLastError ::
            IO (FunPtr (Ptr ArrowArrayStream -> IO CString))
    msg <-
        if getErrFn == nullFunPtr
            then pure (T.pack "unknown Arrow stream error")
            else do
                cs <- callStreamGetLastError getErrFn streamPtr
                if cs == nullPtr
                    then pure (T.pack "unknown Arrow stream error")
                    else T.pack <$> peekCString cs
    throwIO (ArrowStreamError code msg)

peekCStringOrEmpty :: CString -> IO String
peekCStringOrEmpty cs
    | cs == nullPtr = pure ""
    | otherwise = peekCString cs

-- * Format String Parsers

splitOn :: Char -> String -> [String]
splitOn _ "" = [""]
splitOn sep s = case break (== sep) s of
    (a, "") -> [a]
    (a, _ : rest) -> a : splitOn sep rest

parseDecimalFormat :: String -> Maybe (Int, Int, Int)
parseDecimalFormat ('d' : ':' : rest) = case splitOn ',' rest of
    [pStr, sStr] -> do
        p <- readMaybe pStr
        s <- readMaybe sStr
        if p > 0 then Just (p, s, 128) else Nothing
    [pStr, sStr, bStr] -> do
        p <- readMaybe pStr
        s <- readMaybe sStr
        b <- readMaybe bStr
        if p > 0 && b `elem` [32, 64, 128, 256]
            then Just (p, s, b)
            else Nothing
    _ -> Nothing
parseDecimalFormat _ = Nothing

parseFixedWidth :: String -> String -> Maybe Int
parseFixedWidth prefix fmt = do
    rest <- stripPrefixStr prefix fmt
    n <- readMaybe rest
    if n >= 0 then Just n else Nothing

stripPrefixStr :: String -> String -> Maybe String
stripPrefixStr [] ys = Just ys
stripPrefixStr (x : xs) (y : ys)
    | x == y = stripPrefixStr xs ys
stripPrefixStr _ _ = Nothing

parseTimestampFormat :: String -> Maybe (Int64, Integer)
parseTimestampFormat ('t' : 's' : unit : ':' : _) = case unit of
    's' -> Just (1, 1_000_000_000_000)
    'm' -> Just (1_000, 1_000_000_000)
    'u' -> Just (1_000_000, 1_000_000)
    'n' -> Just (1_000_000_000, 1_000)
    _ -> Nothing
parseTimestampFormat _ = Nothing

parseUnionFormat :: String -> Maybe (Bool, [Int])
parseUnionFormat ('+' : 'u' : kind : ':' : rest) = do
    isDense <- case kind of
        'd' -> Just True
        's' -> Just False
        _ -> Nothing
    ids <-
        if null rest
            then Just []
            else mapM readMaybe (splitOn ',' rest)
    Just (isDense, ids)
parseUnionFormat _ = Nothing

isDictIndexFormat :: String -> Bool
isDictIndexFormat fmt = fmt `elem` ["c", "s", "i", "l", "C", "S", "I", "L"]

-- * Schema Parsing

readSchemaChildren ::
    Ptr ArrowSchema -> IO [(T.Text, String, Ptr ArrowSchema)]
readSchemaChildren schemaPtr = do
    nCols <- readAt schemaPtr _schemaNChildren :: IO Int64
    when (nCols < 0) $ invalidArrow "negative ArrowSchema.n_children"
    childSArr <- readAt schemaPtr _schemaChildren :: IO (Ptr (Ptr ArrowSchema))
    when (nCols > 0 && childSArr == nullPtr) $
        invalidArrow "NULL ArrowSchema.children with n_children > 0"
    forM [0 .. fromIntegral nCols - 1] $ \i -> do
        cs <- peekElemOff childSArr i
        when (cs == nullPtr) $ invalidArrow "NULL child ArrowSchema pointer"
        nameStr <- (readAt cs _schemaName :: IO CString) >>= peekCStringOrEmpty
        let !name = T.pack nameStr
        fmtCS <- readAt cs _schemaFormat :: IO CString
        when (fmtCS == nullPtr) $
            throwIO (UnsupportedArrowFormat name "<null>")
        fmtStr <- peekCString fmtCS
        pure (name, fmtStr, cs)

parseTopSchema :: Ptr ArrowSchema -> IO [(T.Text, String, Ptr ArrowSchema)]
parseTopSchema schemaPtr = do
    rootFmtCS <- readAt schemaPtr _schemaFormat :: IO CString
    when (rootFmtCS == nullPtr) $
        throwIO (UnsupportedArrowFormat (T.pack "<root>") "<null>")
    rootFmt <- peekCString rootFmtCS
    rootDict <- readAt schemaPtr _schemaDictionary :: IO (Ptr ArrowSchema)
    when (rootDict /= nullPtr) $
        throwIO
            ( UnsupportedArrowFormat
                (T.pack "<root>")
                ("dictionary(" ++ rootFmt ++ ")")
            )
    when (rootFmt /= "+s") $
        throwIO (UnsupportedArrowFormat (T.pack "<root>") rootFmt)
    readSchemaChildren schemaPtr

emptyDataFrameFromSchemaWith :: ImportPolicy -> Ptr ArrowSchema -> IO DataFrame
emptyDataFrameFromSchemaWith policy schemaPtr = do
    fields <- parseTopSchema schemaPtr
    when (policyDuplicateColumns policy == RejectDuplicateColumns) $
        checkDuplicateNames S.empty (map (\(n, _, _) -> n) fields)
    cols <- forM fields $ \(name, fmtStr, cs) -> do
        col <- emptyColumnFromSchemaWith policy name fmtStr cs
        pure (name, col)
    pure (fromColumns cols)
  where
    checkDuplicateNames _ [] = pure ()
    checkDuplicateNames seen (n : ns)
        | S.member n seen = throwIO (DuplicateArrowColumn n)
        | otherwise = checkDuplicateNames (S.insert n seen) ns

emptyColumnFromSchemaWith ::
    ImportPolicy -> T.Text -> String -> Ptr ArrowSchema -> IO Column
emptyColumnFromSchemaWith policy name fmtStr schemaPtr = do
    dictPtr <- readAt schemaPtr _schemaDictionary :: IO (Ptr ArrowSchema)
    if dictPtr /= nullPtr
        then do
            unless (isDictIndexFormat fmtStr) $
                throwIO
                    ( UnsupportedArrowFormat
                        name
                        ("dictionary(" ++ fmtStr ++ ")")
                    )
            dictFmtCS <- readAt dictPtr _schemaFormat :: IO CString
            when (dictFmtCS == nullPtr) $
                throwIO (UnsupportedArrowFormat name "<null>")
            dictFmt <- peekCString dictFmtCS
            emptyColumnFromSchemaWith policy name dictFmt dictPtr
        else case fmtStr of
            "n" -> pure (mkEmptyCol @())
            "b" -> pure (mkEmptyCol @Bool)
            "c" -> pure (mkEmptyCol @Int8)
            "s" -> pure (mkEmptyCol @Int16)
            "i" -> pure (mkEmptyCol @Int32)
            "l" -> pure (mkEmptyCol @Int64)
            "C" -> pure (mkEmptyCol @Word8)
            "S" -> pure (mkEmptyCol @Word16)
            "I" -> pure (mkEmptyCol @Word32)
            "L" -> pure (mkEmptyCol @Word64)
            "e" -> pure (mkEmptyCol @Double)
            "f" -> pure (mkEmptyCol @Double)
            "g" -> pure (mkEmptyCol @Double)
            "u" -> pure emptyPackedText
            "U" -> pure emptyPackedText
            "vu" -> pure emptyPackedText
            "z" -> pure (mkEmptyCol @BS.ByteString)
            "Z" -> pure (mkEmptyCol @BS.ByteString)
            "vz" -> pure (mkEmptyCol @BS.ByteString)
            "tdD" -> pure (mkEmptyCol @Day)
            "tdm" -> pure (mkEmptyCol @Day)
            "tts" -> pure (mkEmptyCol @TimeOfDay)
            "ttm" -> pure (mkEmptyCol @TimeOfDay)
            "ttu" -> pure (mkEmptyCol @TimeOfDay)
            "ttn" -> pure (mkEmptyCol @TimeOfDay)
            "tDs" -> pure (mkEmptyCol @DiffTime)
            "tDm" -> pure (mkEmptyCol @DiffTime)
            "tDu" -> pure (mkEmptyCol @DiffTime)
            "tDn" -> pure (mkEmptyCol @DiffTime)
            "tiM" -> pure (mkEmptyCol @Int32)
            "tiD" -> pure (mkEmptyCol @(Int32, Int32))
            "tin" -> pure (mkEmptyCol @(Int32, Int32, Int64))
            "+l" -> emptyListColumnWith policy name schemaPtr
            "+L" -> emptyListColumnWith policy name schemaPtr
            "+vl" -> emptyListColumnWith policy name schemaPtr
            "+vL" -> emptyListColumnWith policy name schemaPtr
            "+m" -> emptyMapColumnWith policy name schemaPtr
            "+s" -> do
                children <- readSchemaChildren schemaPtr
                forM_ children $ \(cn, cf, cs) -> emptyColumnFromSchemaWith policy cn cf cs
                pure (mkEmptyCol @(M.Map T.Text Row.Any))
            "+r" -> do
                children <- readSchemaChildren schemaPtr
                case children of
                    [(_, reFmt, _), (vn, vFmt, vs)]
                        | reFmt `elem` ["s", "i", "l"] ->
                            emptyColumnFromSchemaWith policy vn vFmt vs
                    _ -> invalidArrow "invalid Run-End Encoded schema children"
            _
                | Just _ <- parseDecimalFormat fmtStr ->
                    case policyDecimal policy of
                        DecimalAsDouble ->
                            pure (mkEmptyCol @Double)
                        DecimalReject ->
                            throwIO
                                ( UnsupportedArrowFormat
                                    name
                                    ( fmtStr
                                        ++ " (decimal rejected by strict policy; cast to VARCHAR in SQL for exact transport)"
                                    )
                                )
                | Just _ <- parseFixedWidth "w:" fmtStr ->
                    pure (mkEmptyCol @BS.ByteString)
                | Just _ <- parseTimestampFormat fmtStr ->
                    pure (mkEmptyCol @UTCTime)
                | Just _ <- parseFixedWidth "+w:" fmtStr ->
                    emptyListColumnWith policy name schemaPtr
                | Just (_, typeIds) <- parseUnionFormat fmtStr -> do
                    children <- readSchemaChildren schemaPtr
                    when (length children /= length typeIds) $
                        invalidArrow "union schema children count mismatch"
                    forM_ children $ \(cn, cf, cs) -> emptyColumnFromSchemaWith policy cn cf cs
                    pure (mkEmptyCol @Row.Any)
                | otherwise -> throwIO (UnsupportedArrowFormat name fmtStr)

emptyColumnFromSchema :: T.Text -> String -> Ptr ArrowSchema -> IO Column
emptyColumnFromSchema = emptyColumnFromSchemaWith defaultImportPolicy

emptyListColumn :: T.Text -> Ptr ArrowSchema -> IO Column
emptyListColumn = emptyListColumnWith defaultImportPolicy

emptyMapColumn :: T.Text -> Ptr ArrowSchema -> IO Column
emptyMapColumn = emptyMapColumnWith defaultImportPolicy

mkEmptyCol :: forall a. (DI.Columnable a) => Column
mkEmptyCol = Column (logicalType @a) mkEmptyArray

mkPrimCol ::
    forall a.
    (DI.Columnable a) =>
    PrimitiveTag a -> Int -> ValidityMask -> PrimitiveBuffer -> Column
mkPrimCol tag n AllValid pb =
    Column (LPrimitive tag) (mkPhysicalArray n AllValid (PrimitiveStorage pb))
mkPrimCol tag n vm pb =
    Column (LNullable (LPrimitive tag)) (mkPhysicalArray n vm (PrimitiveStorage pb))

mkBoxedOrEncodedCol ::
    forall a.
    (DI.Columnable a) =>
    Int -> ValidityMask -> V.Vector a -> Column
mkBoxedOrEncodedCol _ AllValid vec =
    DI.fromVector vec
mkBoxedOrEncodedCol n AllNull _ =
    mkAllNullColumn @a n
mkBoxedOrEncodedCol n vm vec =
    DI.fromVector
        ( V.generate n $ \i ->
            if validityIsValidAt vm i
                then Just (V.unsafeIndex vec i)
                else Nothing
        )

emptyPackedText :: Column
emptyPackedText = mkEmptyCol @T.Text

emptyListColumnWith :: ImportPolicy -> T.Text -> Ptr ArrowSchema -> IO Column
emptyListColumnWith policy name schemaPtr = do
    children <- readSchemaChildren schemaPtr
    case children of
        [(cn, cf, cs)] -> do
            elemEmpty <- emptyColumnFromSchemaWith policy cn cf cs
            pure (wrapEmptyList elemEmpty)
        _ ->
            invalidArrow
                ( "list column '"
                    ++ T.unpack name
                    ++ "' must have exactly 1 child"
                )

wrapEmptyList :: Column -> Column
wrapEmptyList (Column (_ :: LogicalType a) _) =
    mkEmptyCol @[Maybe a]

emptyMapColumnWith :: ImportPolicy -> T.Text -> Ptr ArrowSchema -> IO Column
emptyMapColumnWith policy name schemaPtr = do
    children <- readSchemaChildren schemaPtr
    case children of
        [(_, "+s", entrySchema)] -> do
            entryChildren <- readSchemaChildren entrySchema
            case entryChildren of
                [(kn, kf, ks), (vn, vf, vs)] -> do
                    keyEmpty <- emptyColumnFromSchemaWith policy kn kf ks
                    valEmpty <- emptyColumnFromSchemaWith policy vn vf vs
                    pure (wrapEmptyMap keyEmpty valEmpty)
                _ ->
                    invalidArrow
                        ( "map column '"
                            ++ T.unpack name
                            ++ "' entries struct must have 2 children"
                        )
        _ ->
            invalidArrow
                ( "map column '"
                    ++ T.unpack name
                    ++ "' must have 1 struct child"
                )

wrapEmptyMap :: Column -> Column -> Column
wrapEmptyMap (Column (_ :: LogicalType k) _) (Column (_ :: LogicalType v) _) =
    mkEmptyCol @[(k, Maybe v)]

-- * Batch & Column Import

readBatchWithSchema :: Ptr ArrowSchema -> Ptr ArrowArray -> IO DataFrame
readBatchWithSchema schemaPtr arrayPtr = do
    fields <- parseTopSchema schemaPtr
    let !nCols = length fields
    topLen <- readAt arrayPtr _arrayLength :: IO Int64
    topOff <- readAt arrayPtr _arrayOffset :: IO Int64
    when (topLen < 0 || topOff < 0) $
        invalidArrow "negative ArrowArray length or offset"
    arrNCols <- readAt arrayPtr _arrayNChildren :: IO Int64
    when (arrNCols < fromIntegral nCols) $
        invalidArrow "ArrowArray.n_children < ArrowSchema.n_children"
    childAArr <- readAt arrayPtr _arrayChildren :: IO (Ptr (Ptr ArrowArray))
    when (nCols > 0 && childAArr == nullPtr) $
        invalidArrow "NULL ArrowArray.children with n_children > 0"
    let !nRows = fromIntegral topLen :: Int
    cols <- forM (zip [0 ..] fields) $ \(i, (name, fmtStr, cs)) -> do
        ca <- peekElemOff childAArr i
        when (ca == nullPtr) $ invalidArrow "NULL child ArrowArray pointer"
        col <- readArrowColumn name fmtStr cs nRows topLen topOff ca
        pure (name, col)
    pure (fromColumns cols)

readArrowColumn ::
    T.Text ->
    String ->
    Ptr ArrowSchema ->
    Int ->
    Int64 ->
    Int64 ->
    Ptr ArrowArray ->
    IO Column
readArrowColumn name fmtStr schemaPtr nRows topLen topOff arrayPtr = do
    childLen <- readAt arrayPtr _arrayLength :: IO Int64
    childOff <- readAt arrayPtr _arrayOffset :: IO Int64
    when (childLen < 0 || childOff < 0) $
        invalidArrow "negative child ArrowArray length or offset"
    when (nRows > 0 && topOff > childLen - topLen) $
        invalidArrow "child ArrowArray shorter than parent slice"
    dictSchemaPtr <- readAt schemaPtr _schemaDictionary :: IO (Ptr ArrowSchema)
    if dictSchemaPtr /= nullPtr
        then readDictionaryCol name fmtStr dictSchemaPtr nRows topOff childOff arrayPtr
        else readPlainColumn name fmtStr schemaPtr nRows topOff childOff arrayPtr

readPlainColumn ::
    T.Text ->
    String ->
    Ptr ArrowSchema ->
    Int ->
    Int64 ->
    Int64 ->
    Ptr ArrowArray ->
    IO Column
readPlainColumn name fmtStr schemaPtr nRows topOff childOff arrayPtr = do
    nullCnt <- readAt arrayPtr _arrayNullCount :: IO Int64
    nBufs <- readAt arrayPtr _arrayNBuffers :: IO Int64
    bufArr <- readAt arrayPtr _arrayBuffers :: IO (Ptr (Ptr ()))
    let !off = fromIntegral (topOff + childOff) :: Int
        requireBufs req =
            when (nRows > 0) $ do
                when (bufArr == nullPtr) $
                    invalidArrow "NULL ArrowArray.buffers on non-empty column"
                when (nBufs < req) $
                    invalidArrow "insufficient ArrowArray.n_buffers"
    case fmtStr of
        "n" -> pure (readNullCol nRows)
        "b" -> requireBufs 2 >> readBoolCol off nRows nullCnt bufArr
        "c" -> requireBufs 2 >> readInt8Col off nRows nullCnt bufArr
        "s" -> requireBufs 2 >> readInt16Col off nRows nullCnt bufArr
        "i" -> requireBufs 2 >> readInt32Col off nRows nullCnt bufArr
        "l" -> requireBufs 2 >> readInt64Col off nRows nullCnt bufArr
        "C" -> requireBufs 2 >> readWord8Col off nRows nullCnt bufArr
        "S" -> requireBufs 2 >> readWord16Col off nRows nullCnt bufArr
        "I" -> requireBufs 2 >> readWord32Col off nRows nullCnt bufArr
        "L" -> requireBufs 2 >> readWord64Col off nRows nullCnt bufArr
        "e" -> requireBufs 2 >> readFloat16Col off nRows nullCnt bufArr
        "f" -> requireBufs 2 >> readFloat32Col off nRows nullCnt bufArr
        "g" -> requireBufs 2 >> readFloat64Col off nRows nullCnt bufArr
        "u" -> requireBufs 3 >> readUtf8Col off nRows nullCnt bufArr
        "U" -> requireBufs 3 >> readLargeUtf8Col off nRows nullCnt bufArr
        "vu" -> requireBufs 2 >> readUtf8ViewCol off nRows nullCnt nBufs bufArr
        "z" -> requireBufs 3 >> readBinaryCol off nRows nullCnt bufArr
        "Z" -> requireBufs 3 >> readLargeBinaryCol off nRows nullCnt bufArr
        "vz" -> requireBufs 2 >> readBinaryViewCol off nRows nullCnt nBufs bufArr
        "tdD" -> requireBufs 2 >> readDate32Col off nRows nullCnt bufArr
        "tdm" -> requireBufs 2 >> readDate64Col off nRows nullCnt bufArr
        "tts" ->
            requireBufs 2
                >> readTime32Col 1_000_000_000_000 off nRows nullCnt bufArr
        "ttm" ->
            requireBufs 2
                >> readTime32Col 1_000_000_000 off nRows nullCnt bufArr
        "ttu" ->
            requireBufs 2
                >> readTime64Col 1_000_000 off nRows nullCnt bufArr
        "ttn" ->
            requireBufs 2
                >> readTime64Col 1_000 off nRows nullCnt bufArr
        "tDs" ->
            requireBufs 2
                >> readDurationCol 1_000_000_000_000 off nRows nullCnt bufArr
        "tDm" ->
            requireBufs 2
                >> readDurationCol 1_000_000_000 off nRows nullCnt bufArr
        "tDu" ->
            requireBufs 2
                >> readDurationCol 1_000_000 off nRows nullCnt bufArr
        "tDn" ->
            requireBufs 2
                >> readDurationCol 1_000 off nRows nullCnt bufArr
        "tiM" -> requireBufs 2 >> readIntervalMonthsCol off nRows nullCnt bufArr
        "tiD" -> requireBufs 2 >> readIntervalDayTimeCol off nRows nullCnt bufArr
        "tin" -> requireBufs 2 >> readIntervalMonthDayNanoCol off nRows nullCnt bufArr
        "+l" ->
            requireBufs 2
                >> readListCol name schemaPtr arrayPtr off nRows nullCnt bufArr False
        "+L" ->
            requireBufs 2
                >> readListCol name schemaPtr arrayPtr off nRows nullCnt bufArr True
        "+vl" ->
            requireBufs 3
                >> readListViewCol name schemaPtr arrayPtr off nRows nullCnt bufArr False
        "+vL" ->
            requireBufs 3
                >> readListViewCol name schemaPtr arrayPtr off nRows nullCnt bufArr True
        "+m" ->
            requireBufs 2
                >> readMapCol name schemaPtr arrayPtr off nRows nullCnt bufArr
        "+s" ->
            requireBufs 1
                >> readStructCol schemaPtr arrayPtr off nRows nullCnt bufArr
        "+r" ->
            readRunEndEncodedCol schemaPtr arrayPtr off nRows
        _
            | Just (_, scale, bitWidth) <- parseDecimalFormat fmtStr ->
                requireBufs 2
                    >> readDecimalCol bitWidth scale off nRows nullCnt bufArr
            | Just byteWidth <- parseFixedWidth "w:" fmtStr ->
                requireBufs 2
                    >> readFixedBinaryCol byteWidth off nRows nullCnt bufArr
            | Just (tps, psPerTick) <- parseTimestampFormat fmtStr ->
                requireBufs 2
                    >> readTimestampCol tps psPerTick off nRows nullCnt bufArr
            | Just listSize <- parseFixedWidth "+w:" fmtStr ->
                requireBufs 1
                    >> readFixedSizeListCol name schemaPtr arrayPtr listSize off nRows nullCnt bufArr
            | Just (isDense, typeIds) <- parseUnionFormat fmtStr -> do
                requireBufs (if isDense then 2 else 1)
                readUnionCol schemaPtr arrayPtr isDense typeIds off nRows bufArr
            | otherwise -> throwIO (UnsupportedArrowFormat name fmtStr)

-- * Validity Bitmap Helpers

readValidity :: Int -> Int -> Int64 -> Ptr () -> IO ValidityMask
readValidity !off !n !nullCnt !bitmapVoid
    | n <= 0 || nullCnt == 0 || bitmapVoid == nullPtr = pure AllValid
    | otherwise = do
        let bitmapPtr = castPtr bitmapVoid :: Ptr Word8
            !outBytes = (n + 7) `shiftR` 3
            !tmask = validityTailMask n
        bm <-
            if off .&. 7 == 0
                then readAlignedBitmap bitmapPtr (off `shiftR` 3) outBytes tmask
                else readShiftedBitmap bitmapPtr off n outBytes tmask
        pure (mkValidityMask (BitSlice 0 n bm))

validityTailMask :: Int -> Word8
validityTailMask !n =
    let !r = n .&. 7
     in if r == 0 then 0xFF else (1 `shiftL` r) - 1

readAlignedBitmap :: Ptr Word8 -> Int -> Int -> Word8 -> IO (VU.Vector Word8)
readAlignedBitmap bitmapPtr !byteOff !outBytes !tmask = stToIO $ do
    marr <- A.new outBytes
    A.copyFromPointer marr 0 (bitmapPtr `plusPtr` byteOff) outBytes
    when (tmask /= 0xFF) $ do
        let mv = VUB.MV_Word8 (VPM.MVector 0 outBytes marr)
        b <- VUM.unsafeRead mv (outBytes - 1)
        VUM.unsafeWrite mv (outBytes - 1) (b .&. tmask)
    farr <- A.unsafeFreeze marr
    pure (VUB.V_Word8 (VP.Vector 0 outBytes farr))

readShiftedBitmap ::
    Ptr Word8 -> Int -> Int -> Int -> Word8 -> IO (VU.Vector Word8)
readShiftedBitmap bitmapPtr !off !n !outBytes !tmask =
    let !byteOff = off `shiftR` 3
        !sh = off .&. 7
        !srcBytes = ((off + n + 7) `shiftR` 3) - byteOff
     in VU.generateM outBytes $ \k -> do
            b0 <- peekElemOff bitmapPtr (byteOff + k)
            b1 <-
                if k + 1 < srcBytes
                    then peekElemOff bitmapPtr (byteOff + k + 1)
                    else pure 0
            let !w = (b0 `shiftR` sh) .|. (b1 `shiftL` (8 - sh))
            pure (if k == outBytes - 1 then w .&. tmask else w)

copyPtrToByteArray :: Ptr a -> Int -> IO A.Array
copyPtrToByteArray !ptr !byteLen
    | byteLen <= 0 = pure A.empty
    | otherwise = stToIO $ do
        marr <- A.new byteLen
        A.copyFromPointer marr 0 (castPtr ptr) byteLen
        A.unsafeFreeze marr

copyPtrToByteString :: Ptr Word8 -> Int -> IO BS.ByteString
copyPtrToByteString !ptr !byteLen
    | byteLen <= 0 = pure BS.empty
    | otherwise = BSI.create byteLen $ \dst ->
        copyBytes dst ptr byteLen

requireNonNullData :: Ptr () -> String -> IO ()
requireNonNullData p label =
    when (p == nullPtr) $
        invalidArrow ("NULL " ++ label ++ " buffer on non-empty column")

-- * Null & Boolean Readers

readNullCol :: Int -> Column
readNullCol !n
    | n <= 0 = mkEmptyCol @()
    | otherwise = mkAllNullColumn @() n

readBoolCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readBoolCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Bool)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Bool data"
        let dataPtr = castPtr dataVoid :: Ptr Word8
            !outBytes = (n + 7) `shiftR` 3
            !tmask = validityTailMask n
        vm <- readValidity off n nullCnt bitmapVoid
        bytes <-
            if off .&. 7 == 0
                then readAlignedBitmap dataPtr (off `shiftR` 3) outBytes tmask
                else readShiftedBitmap dataPtr off n outBytes tmask
        pure (mkPrimCol PBool n vm (PrimBit (BitSlice 0 n bytes)))

-- * Integer & Unsigned Integer Readers

readInt8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt8Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Int8)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int8 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int8) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr n
        pure (mkPrimCol PInt8 n vm (PrimI8 (VUB.V_Int8 (VP.Vector 0 n arr))))

readInt16Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt16Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Int16)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int16 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int16) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 2)
        pure (mkPrimCol PInt16 n vm (PrimI16 (VUB.V_Int16 (VP.Vector 0 n arr))))

readInt32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt32Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Int32)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 4)
        pure (mkPrimCol PInt32 n vm (PrimI32 (VUB.V_Int32 (VP.Vector 0 n arr))))

readInt64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readInt64Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Int64)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Int64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 8)
        pure (mkPrimCol PInt64 n vm (PrimI64 (VUB.V_Int64 (VP.Vector 0 n arr))))

readWord8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readWord8Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Word8)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "UInt8 data"
        let dataPtr = (castPtr dataVoid :: Ptr Word8) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr n
        pure (mkPrimCol PWord8 n vm (PrimU8 (VUB.V_Word8 (VP.Vector 0 n arr))))

readWord16Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readWord16Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Word16)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "UInt16 data"
        let dataPtr = (castPtr dataVoid :: Ptr Word16) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 2)
        pure (mkPrimCol PWord16 n vm (PrimU16 (VUB.V_Word16 (VP.Vector 0 n arr))))

readWord32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readWord32Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Word32)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "UInt32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Word32) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 4)
        pure (mkPrimCol PWord32 n vm (PrimU32 (VUB.V_Word32 (VP.Vector 0 n arr))))

readWord64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readWord64Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Word64)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "UInt64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Word64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 8)
        pure (mkPrimCol PWord64 n vm (PrimU64 (VUB.V_Word64 (VP.Vector 0 n arr))))

-- * Floating Point & Decimal Readers

halfToDouble :: Word16 -> Double
halfToDouble w =
    let !sign = (w `shiftR` 15) .&. 1
        !exp16 = (w `shiftR` 10) .&. 0x1F
        !frac16 = w .&. 0x03FF
        !sign64 = (fromIntegral sign :: Word64) `shiftL` 63
     in case exp16 of
            0
                | frac16 == 0 -> castWord64ToDouble sign64
                | otherwise ->
                    let !mag = fromIntegral frac16 * (2.0 ** (-24))
                     in if sign == 1 then negate mag else mag
            31
                | frac16 == 0 -> castWord64ToDouble (sign64 .|. 0x7FF0_0000_0000_0000)
                | otherwise -> castWord64ToDouble (sign64 .|. 0x7FF8_0000_0000_0000)
            _ ->
                let !exp64 = (fromIntegral exp16 + 1008 :: Word64) `shiftL` 52
                    !frac64 = (fromIntegral frac16 :: Word64) `shiftL` 42
                 in castWord64ToDouble (sign64 .|. exp64 .|. frac64)

readFloat16Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFloat16Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Double)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Float16 data"
        let dataPtr = (castPtr dataVoid :: Ptr Word16) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- VU.generateM n (fmap halfToDouble . peekElemOff dataPtr)
        pure (mkPrimCol PDouble n vm (PrimF64 vec))

readFloat32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFloat32Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Double)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Float32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Float) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <-
            VU.generateM
                n
                (fmap (realToFrac :: Float -> Double) . peekElemOff dataPtr)
        pure (mkPrimCol PDouble n vm (PrimF64 vec))

readFloat64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFloat64Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Double)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Float64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Double) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 8)
        pure (mkPrimCol PDouble n vm (PrimF64 (VUB.V_Double (VP.Vector 0 n arr))))

scaleDecimalToDouble :: Int -> Integer -> Double
scaleDecimalToDouble !scale !val
    | scale == 0 = fromInteger val
    | scale > 0 = fromRational (val % (10 ^ scale))
    | otherwise = fromInteger (val * (10 ^ negate scale))

readDecimalCol :: Int -> Int -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readDecimalCol !bitWidth !scale !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Double)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Decimal data"
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- case bitWidth of
            32 -> do
                let p = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
                VU.generateM n (fmap (scaleDecimalToDouble scale . toInteger) . peekElemOff p)
            64 -> do
                let p = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
                VU.generateM n (fmap (scaleDecimalToDouble scale . toInteger) . peekElemOff p)
            128 -> do
                let p = (castPtr dataVoid :: Ptr Word64) `advancePtr` (off * 2)
                VU.generateM n $ \i -> do
                    lo <- peekElemOff p (i * 2)
                    hi <- peekElemOff p (i * 2 + 1)
                    let !hiSigned = toInteger (fromIntegral hi :: Int64)
                        !val = (hiSigned `shiftL` 64) .|. toInteger lo
                    pure (scaleDecimalToDouble scale val)
            256 -> do
                let p = (castPtr dataVoid :: Ptr Word64) `advancePtr` (off * 4)
                VU.generateM n $ \i -> do
                    w0 <- peekElemOff p (i * 4)
                    w1 <- peekElemOff p (i * 4 + 1)
                    w2 <- peekElemOff p (i * 4 + 2)
                    w3 <- peekElemOff p (i * 4 + 3)
                    let !w3Signed = toInteger (fromIntegral w3 :: Int64)
                        !val =
                            (w3Signed `shiftL` 192)
                                .|. (toInteger w2 `shiftL` 128)
                                .|. (toInteger w1 `shiftL` 64)
                                .|. toInteger w0
                    pure (scaleDecimalToDouble scale val)
            _ -> invalidArrow ("unsupported decimal bit width: " ++ show bitWidth)
        pure (mkPrimCol PDouble n vm (PrimF64 vec))

-- * String & Binary Readers

validateMonotonic32 :: VU.Vector Int32 -> IO ()
validateMonotonic32 offs = do
    let !len = VU.length offs
        check !i
            | i >= len = True
            | otherwise =
                let !prev = VU.unsafeIndex offs (i - 1)
                    !cur = VU.unsafeIndex offs i
                 in prev <= cur && check (i + 1)
    unless (len == 0 || (VU.unsafeIndex offs 0 >= 0 && check 1)) $
        invalidArrow "non-monotonic or negative 32-bit offsets"

validateMonotonicInt :: VU.Vector Int -> IO ()
validateMonotonicInt offs = do
    let !len = VU.length offs
        check !i
            | i >= len = True
            | otherwise =
                let !prev = VU.unsafeIndex offs (i - 1)
                    !cur = VU.unsafeIndex offs i
                 in prev <= cur && check (i + 1)
    unless (len == 0 || (VU.unsafeIndex offs 0 >= 0 && check 1)) $
        invalidArrow "non-monotonic or negative 64-bit offsets"

readUtf8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readUtf8Col !off !n !nullCnt bufArr
    | n == 0 = pure emptyPackedText
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        charVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "Utf8 offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
            charPtr = castPtr charVoid :: Ptr Word8
        baseOff32 <- peekElemOff offsetPtr 0
        endOff32 <- peekElemOff offsetPtr n
        when (baseOff32 < 0 || endOff32 < baseOff32) $
            invalidArrow "non-monotonic or negative Utf8 offsets"
        let !baseByte = fromIntegral baseOff32 :: Int
            !totalBytes = fromIntegral endOff32 - baseByte :: Int
        when (totalBytes > 0) $ requireNonNullData charVoid "Utf8 data"
        foffs <-
            if baseOff32 == 0
                then do
                    offArr <- copyPtrToByteArray offsetPtr ((n + 1) * 4)
                    pure (VUB.V_Int32 (VP.Vector 0 (n + 1) offArr))
                else
                    VU.generateM
                        (n + 1)
                        (fmap (subtract baseOff32) . peekElemOff offsetPtr)
        validateMonotonic32 foffs
        vm <- readValidity off n nullCnt bitmapVoid
        farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
        pure (mkTextColumn n vm (mkPackedBytes32 farr foffs))

readLargeUtf8Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readLargeUtf8Col !off !n !nullCnt bufArr
    | n == 0 = pure emptyPackedText
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        charVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "LargeUtf8 offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int64) `advancePtr` off
            charPtr = castPtr charVoid :: Ptr Word8
        baseOff64 <- peekElemOff offsetPtr 0
        endOff64 <- peekElemOff offsetPtr n
        when (baseOff64 < 0 || endOff64 < baseOff64) $
            invalidArrow "non-monotonic or negative LargeUtf8 offsets"
        let !baseByte = fromIntegral baseOff64 :: Int
            !totalBytes = fromIntegral (endOff64 - baseOff64) :: Int
        when (totalBytes > 0) $ requireNonNullData charVoid "LargeUtf8 data"
        vm <- readValidity off n nullCnt bitmapVoid
        if totalBytes <= int32Max
            then do
                foffs <-
                    VU.generateM (n + 1) $ \i -> do
                        o <- peekElemOff offsetPtr i
                        pure (fromIntegral (o - baseOff64) :: Int32)
                validateMonotonic32 foffs
                farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
                pure (mkTextColumn n vm (mkPackedBytes32 farr foffs))
            else do
                foffs <-
                    VU.generateM (n + 1) $ \i -> do
                        o <- peekElemOff offsetPtr i
                        pure (fromIntegral (o - baseOff64) :: Int)
                validateMonotonicInt foffs
                farr <- copyPtrToByteArray (charPtr `plusPtr` baseByte) totalBytes
                pure (mkTextColumn n vm (mkPackedBytes farr foffs))

readViewSlicePtr ::
    Ptr Word8 -> Int64 -> Ptr (Ptr ()) -> Int -> IO (Ptr Word8, Int)
readViewSlicePtr !viewsPtr !nBufs !bufArr !rowIdx = do
    let !vPtr = viewsPtr `plusPtr` (rowIdx * 16)
    len32 <- readAt vPtr 0 :: IO Int32
    when (len32 < 0) $ invalidArrow "negative Arrow view length"
    let !len = fromIntegral len32 :: Int
    if len <= 12
        then pure (vPtr `plusPtr` 4, len)
        else do
            bufIdx32 <- readAt vPtr 8 :: IO Int32
            bufOff32 <- readAt vPtr 12 :: IO Int32
            let !bufIdx = fromIntegral bufIdx32 :: Int
                !bufOff = fromIntegral bufOff32 :: Int
            when (bufIdx < 0 || bufOff < 0 || fromIntegral (2 + bufIdx) >= nBufs) $
                invalidArrow "out-of-bounds Arrow view buffer index or offset"
            dataVoid <- peekElemOff bufArr (2 + bufIdx)
            requireNonNullData dataVoid "Arrow view variadic"
            pure (castPtr dataVoid `plusPtr` bufOff, len)

readUtf8ViewCol :: Int -> Int -> Int64 -> Int64 -> Ptr (Ptr ()) -> IO Column
readUtf8ViewCol !off !n !nullCnt !nBufs bufArr
    | n == 0 = pure emptyPackedText
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        viewsVoid <- peekElemOff bufArr 1
        requireNonNullData viewsVoid "Utf8View views"
        vm <- readValidity off n nullCnt bitmapVoid
        let viewsPtr = castPtr viewsVoid :: Ptr Word8
        slices <- V.generateM n $ \i ->
            if validityIsValidAt vm i
                then readViewSlicePtr viewsPtr nBufs bufArr (off + i)
                else pure (nullPtr, 0)
        let !totalBytes = V.foldl' (\acc (_, l) -> acc + l) 0 slices
        marr <- stToIO (A.new (max 1 totalBytes))
        let fillBytesLoop !i !pos
                | i >= n = pure ()
                | otherwise = do
                    let (srcPtr, len) = V.unsafeIndex slices i
                    when (len > 0) $
                        stToIO (A.copyFromPointer marr pos srcPtr len)
                    fillBytesLoop (i + 1) (pos + len)
        fillBytesLoop 0 0
        farr <- stToIO (A.unsafeFreeze marr)
        if totalBytes <= int32Max
            then do
                let !foffs =
                        VU.scanl'
                            (\acc i -> acc + fromIntegral (snd (V.unsafeIndex slices i)))
                            (0 :: Int32)
                            (VU.enumFromN 0 n)
                pure (mkTextColumn n vm (mkPackedBytes32 farr foffs))
            else do
                let !foffs =
                        VU.scanl'
                            (\acc i -> acc + snd (V.unsafeIndex slices i))
                            (0 :: Int)
                            (VU.enumFromN 0 n)
                pure (mkTextColumn n vm (mkPackedBytes farr foffs))

readBinaryCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readBinaryCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @BS.ByteString)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        dataVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "Binary offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
            dataPtr = castPtr dataVoid :: Ptr Word8
        offs <- VU.generateM (n + 1) (peekElemOff offsetPtr)
        validateMonotonic32 offs
        let !totalBytes =
                fromIntegral (VU.unsafeIndex offs n)
                    - fromIntegral (VU.unsafeIndex offs 0) ::
                    Int
        when (totalBytes > 0) $ requireNonNullData dataVoid "Binary data"
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            let !s = fromIntegral (VU.unsafeIndex offs i) :: Int
                !e = fromIntegral (VU.unsafeIndex offs (i + 1)) :: Int
            copyPtrToByteString (dataPtr `plusPtr` s) (e - s)
        pure (mkBoxedOrEncodedCol n vm vec)

readLargeBinaryCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readLargeBinaryCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @BS.ByteString)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        dataVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "LargeBinary offset"
        let offsetPtr = (castPtr offsetVoid :: Ptr Int64) `advancePtr` off
            dataPtr = castPtr dataVoid :: Ptr Word8
        offs <- VU.generateM (n + 1) (fmap fromIntegral . peekElemOff offsetPtr)
        validateMonotonicInt offs
        let !totalBytes = VU.unsafeIndex offs n - VU.unsafeIndex offs 0
        when (totalBytes > 0) $ requireNonNullData dataVoid "LargeBinary data"
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            let !s = VU.unsafeIndex offs i
                !e = VU.unsafeIndex offs (i + 1)
            copyPtrToByteString (dataPtr `plusPtr` s) (e - s)
        pure (mkBoxedOrEncodedCol n vm vec)

readBinaryViewCol :: Int -> Int -> Int64 -> Int64 -> Ptr (Ptr ()) -> IO Column
readBinaryViewCol !off !n !nullCnt !nBufs bufArr
    | n == 0 = pure (mkEmptyCol @BS.ByteString)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        viewsVoid <- peekElemOff bufArr 1
        requireNonNullData viewsVoid "BinaryView views"
        vm <- readValidity off n nullCnt bitmapVoid
        let viewsPtr = castPtr viewsVoid :: Ptr Word8
        vec <- V.generateM n $ \i ->
            if validityIsValidAt vm i
                then do
                    (srcPtr, len) <- readViewSlicePtr viewsPtr nBufs bufArr (off + i)
                    copyPtrToByteString srcPtr len
                else pure BS.empty
        pure (mkBoxedOrEncodedCol n vm vec)

readFixedBinaryCol :: Int -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readFixedBinaryCol !byteWidth !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @BS.ByteString)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        when (byteWidth > 0) $ requireNonNullData dataVoid "FixedSizeBinary data"
        let dataPtr = castPtr dataVoid :: Ptr Word8
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i ->
            copyPtrToByteString (dataPtr `plusPtr` ((off + i) * byteWidth)) byteWidth
        pure (mkBoxedOrEncodedCol n vm vec)

-- * Temporal Readers (Date, Time, Timestamp, Duration, Interval)

-- | Convert Unix epoch ticks to 'UTCTime' (handles negative pre-1970 ticks).
epochToUTCTime :: Int64 -> Integer -> Int64 -> UTCTime
epochToUTCTime !ticksPerSecond !psPerTick !v =
    let (!s, !subTicks) = v `divMod` ticksPerSecond
        (!days, !sInDay) = s `divMod` 86_400
        !ps =
            fromIntegral sInDay * 1_000_000_000_000
                + fromIntegral subTicks * psPerTick
     in UTCTime
            (ModifiedJulianDay (40_587 + fromIntegral days))
            (picosecondsToDiffTime ps)

readDate32Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readDate32Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Day)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Date32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            d <- peekElemOff dataPtr i
            pure (ModifiedJulianDay (40_587 + fromIntegral d))
        pure (mkBoxedOrEncodedCol n vm vec)

readDate64Col :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readDate64Col !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Day)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Date64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            ms <- peekElemOff dataPtr i
            let !days = ms `div` 86_400_000
            pure (ModifiedJulianDay (40_587 + fromIntegral days))
        pure (mkBoxedOrEncodedCol n vm vec)

readTime32Col :: Integer -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readTime32Col !psPerTick !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @TimeOfDay)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Time32 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            v <- peekElemOff dataPtr i
            pure (timeToTimeOfDay (picosecondsToDiffTime (fromIntegral v * psPerTick)))
        pure (mkBoxedOrEncodedCol n vm vec)

readTime64Col :: Integer -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readTime64Col !psPerTick !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @TimeOfDay)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Time64 data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            v <- peekElemOff dataPtr i
            pure (timeToTimeOfDay (picosecondsToDiffTime (fromIntegral v * psPerTick)))
        pure (mkBoxedOrEncodedCol n vm vec)

readTimestampCol ::
    Int64 -> Integer -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readTimestampCol !tps !psPerTick !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @UTCTime)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Timestamp data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            v <- peekElemOff dataPtr i
            pure (epochToUTCTime tps psPerTick v)
        pure (mkBoxedOrEncodedCol n vm vec)

readDurationCol :: Integer -> Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readDurationCol !psPerTick !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @DiffTime)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Duration data"
        let dataPtr = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            v <- peekElemOff dataPtr i
            pure (picosecondsToDiffTime (fromIntegral v * psPerTick))
        pure (mkBoxedOrEncodedCol n vm vec)

readIntervalMonthsCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readIntervalMonthsCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @Int32)
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Interval(months) data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
        vm <- readValidity off n nullCnt bitmapVoid
        arr <- copyPtrToByteArray dataPtr (n * 4)
        pure (mkPrimCol PInt32 n vm (PrimI32 (VUB.V_Int32 (VP.Vector 0 n arr))))

readIntervalDayTimeCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readIntervalDayTimeCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @(Int32, Int32))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Interval(day_time) data"
        let dataPtr = (castPtr dataVoid :: Ptr Int32) `advancePtr` (off * 2)
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            d <- peekElemOff dataPtr (i * 2)
            ms <- peekElemOff dataPtr (i * 2 + 1)
            pure (d, ms)
        pure (mkBoxedOrEncodedCol n vm vec)

readIntervalMonthDayNanoCol :: Int -> Int -> Int64 -> Ptr (Ptr ()) -> IO Column
readIntervalMonthDayNanoCol !off !n !nullCnt bufArr
    | n == 0 = pure (mkEmptyCol @(Int32, Int32, Int64))
    | otherwise = do
        bitmapVoid <- peekElemOff bufArr 0
        dataVoid <- peekElemOff bufArr 1
        requireNonNullData dataVoid "Interval(month_day_nano) data"
        let basePtr = castPtr dataVoid :: Ptr Word8
        vm <- readValidity off n nullCnt bitmapVoid
        vec <- V.generateM n $ \i -> do
            let !p = basePtr `plusPtr` ((off + i) * 16)
            m <- readAt p 0 :: IO Int32
            d <- readAt p 4 :: IO Int32
            ns <- readAt p 8 :: IO Int64
            pure (m, d, ns)
        pure (mkBoxedOrEncodedCol n vm vec)

-- * Dictionary-Encoded Column Reader

readIndexBuffer :: String -> Int -> Int -> Ptr () -> IO (VU.Vector Int)
readIndexBuffer fmtStr !off !n dataVoid = case fmtStr of
    "c" ->
        let p = (castPtr dataVoid :: Ptr Int8) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "s" ->
        let p = (castPtr dataVoid :: Ptr Int16) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "i" ->
        let p = (castPtr dataVoid :: Ptr Int32) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "l" ->
        let p = (castPtr dataVoid :: Ptr Int64) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "C" ->
        let p = (castPtr dataVoid :: Ptr Word8) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "S" ->
        let p = (castPtr dataVoid :: Ptr Word16) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "I" ->
        let p = (castPtr dataVoid :: Ptr Word32) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    "L" ->
        let p = (castPtr dataVoid :: Ptr Word64) `advancePtr` off
         in VU.generateM n (fmap fromIntegral . peekElemOff p)
    _ -> invalidArrow ("unsupported dictionary index format: " ++ fmtStr)

readDictionaryCol ::
    T.Text ->
    String ->
    Ptr ArrowSchema ->
    Int ->
    Int64 ->
    Int64 ->
    Ptr ArrowArray ->
    IO Column
readDictionaryCol name fmtStr dictSchemaPtr nRows topOff childOff arrayPtr = do
    unless (isDictIndexFormat fmtStr) $
        throwIO (UnsupportedArrowFormat name ("dictionary(" ++ fmtStr ++ ")"))
    dictFmtCS <- readAt dictSchemaPtr _schemaFormat :: IO CString
    when (dictFmtCS == nullPtr) $
        throwIO (UnsupportedArrowFormat name "<null>")
    dictFmt <- peekCString dictFmtCS
    dictArrayPtr <- readAt arrayPtr _arrayDictionary :: IO (Ptr ArrowArray)
    when (dictArrayPtr == nullPtr) $
        invalidArrow "NULL ArrowArray.dictionary on dictionary-encoded column"
    if nRows == 0
        then emptyColumnFromSchema name dictFmt dictSchemaPtr
        else do
            nullCnt <- readAt arrayPtr _arrayNullCount :: IO Int64
            nBufs <- readAt arrayPtr _arrayNBuffers :: IO Int64
            bufArr <- readAt arrayPtr _arrayBuffers :: IO (Ptr (Ptr ()))
            when (bufArr == nullPtr) $
                invalidArrow "NULL ArrowArray.buffers on non-empty dictionary column"
            when (nBufs < 2) $
                invalidArrow "insufficient ArrowArray.n_buffers on dictionary column"
            bitmapVoid <- peekElemOff bufArr 0
            dataVoid <- peekElemOff bufArr 1
            requireNonNullData dataVoid "Dictionary index"
            let !off = fromIntegral (topOff + childOff) :: Int
            idxVm <- readValidity off nRows nullCnt bitmapVoid
            idxs <- readIndexBuffer fmtStr off nRows dataVoid
            dictLen64 <- readAt dictArrayPtr _arrayLength :: IO Int64
            when (dictLen64 < 0) $ invalidArrow "negative dictionary ArrowArray length"
            let !dictLen = fromIntegral dictLen64 :: Int
            dictCol <-
                readArrowColumn name dictFmt dictSchemaPtr dictLen dictLen64 0 dictArrayPtr
            gatherColumn idxVm idxs dictCol

gatherColumn :: ValidityMask -> VU.Vector Int -> Column -> IO Column
gatherColumn idxVm idxs (Column lt dictPa) = do
    let !n = VU.length idxs
        !dictLen = arrayLength dictPa
    forM_ [0 .. n - 1] $ \i ->
        when (validityIsValidAt idxVm i) $ do
            let !dIdx = VU.unsafeIndex idxs i
            when (dIdx < 0 || dIdx >= dictLen) $
                invalidArrow "dictionary index out of bounds"
    let !sentIxs =
            VU.generate n $ \i ->
                if validityIsValidAt idxVm i
                    then VU.unsafeIndex idxs i
                    else (-1)
        !gathered = gatherPhysicalWithSentinel sentIxs dictPa
        !outVm = arrayValidity gathered
    pure $ case (lt, outVm) of
        (LNullable inner, AllValid)
            | not (consumesValidity inner) -> Column inner gathered
        (LNullable _, _) -> Column lt gathered
        (_, AllValid) -> Column lt gathered
        (_, _) -> Column (LNullable lt) gathered

-- * Nested / Compound Type Readers

readChildArray :: Ptr ArrowArray -> Int -> IO (Ptr ArrowArray)
readChildArray arrayPtr !idx = do
    nChildren <- readAt arrayPtr _arrayNChildren :: IO Int64
    when (fromIntegral idx >= nChildren) $
        invalidArrow "insufficient ArrowArray.n_children"
    childAArr <- readAt arrayPtr _arrayChildren :: IO (Ptr (Ptr ArrowArray))
    when (childAArr == nullPtr) $
        invalidArrow "NULL ArrowArray.children"
    ca <- peekElemOff childAArr idx
    when (ca == nullPtr) $ invalidArrow "NULL child ArrowArray pointer"
    pure ca

readListCol ::
    T.Text ->
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Int ->
    Int ->
    Int64 ->
    Ptr (Ptr ()) ->
    Bool ->
    IO Column
readListCol name schemaPtr arrayPtr !off !n !nullCnt bufArr !isLarge
    | n == 0 = emptyListColumn name schemaPtr
    | otherwise = do
        children <- readSchemaChildren schemaPtr
        (cn, cf, cs) <- case children of
            [c] -> pure c
            _ -> invalidArrow "list schema must have exactly 1 child"
        childArr <- readChildArray arrayPtr 0
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        requireNonNullData offsetVoid "List offset"
        vm <- readValidity off n nullCnt bitmapVoid
        offs <-
            if isLarge
                then do
                    let p = (castPtr offsetVoid :: Ptr Int64) `advancePtr` off
                    v <- VU.generateM (n + 1) (fmap fromIntegral . peekElemOff p)
                    validateMonotonicInt v
                    pure v
                else do
                    let p = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
                    v32 <- VU.generateM (n + 1) (peekElemOff p)
                    validateMonotonic32 v32
                    pure (VU.map fromIntegral v32)
        let !start0 = VU.unsafeIndex offs 0
            !endN = VU.unsafeIndex offs n
            !childSliceLen = endN - start0
        childCol <-
            readArrowColumn
                cn
                cf
                cs
                childSliceLen
                (fromIntegral childSliceLen)
                (fromIntegral start0)
                childArr
        let !starts = VU.generate n (\i -> VU.unsafeIndex offs i - start0)
            !lens =
                VU.generate n (\i -> VU.unsafeIndex offs (i + 1) - VU.unsafeIndex offs i)
        pure (sliceIntoListColumn vm n starts lens childCol)

readListViewCol ::
    T.Text ->
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Int ->
    Int ->
    Int64 ->
    Ptr (Ptr ()) ->
    Bool ->
    IO Column
readListViewCol name schemaPtr arrayPtr !off !n !nullCnt bufArr !isLarge
    | n == 0 = emptyListColumn name schemaPtr
    | otherwise = do
        children <- readSchemaChildren schemaPtr
        (cn, cf, cs) <- case children of
            [c] -> pure c
            _ -> invalidArrow "list view schema must have exactly 1 child"
        childArr <- readChildArray arrayPtr 0
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        sizeVoid <- peekElemOff bufArr 2
        requireNonNullData offsetVoid "ListView offset"
        requireNonNullData sizeVoid "ListView size"
        vm <- readValidity off n nullCnt bitmapVoid
        (starts, lens) <-
            if isLarge
                then do
                    let op = (castPtr offsetVoid :: Ptr Int64) `advancePtr` off
                        sp = (castPtr sizeVoid :: Ptr Int64) `advancePtr` off
                    os <- VU.generateM n (fmap fromIntegral . peekElemOff op)
                    ss <- VU.generateM n (fmap fromIntegral . peekElemOff sp)
                    pure (os, ss)
                else do
                    let op = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
                        sp = (castPtr sizeVoid :: Ptr Int32) `advancePtr` off
                    os <- VU.generateM n (fmap fromIntegral . peekElemOff op)
                    ss <- VU.generateM n (fmap fromIntegral . peekElemOff sp)
                    pure (os, ss)
        childLen64 <- readAt childArr _arrayLength :: IO Int64
        when (childLen64 < 0) $ invalidArrow "negative list view child length"
        let !childLen = fromIntegral childLen64 :: Int
        forM_ [0 .. n - 1] $ \i ->
            when (validityIsValidAt vm i) $ do
                let !s = VU.unsafeIndex starts i
                    !l = VU.unsafeIndex lens i
                when (s < 0 || l < 0 || s + l > childLen) $
                    invalidArrow "out-of-bounds ListView offset/size"
        childCol <- readArrowColumn cn cf cs childLen childLen64 0 childArr
        pure (sliceIntoListColumn vm n starts lens childCol)

readFixedSizeListCol ::
    T.Text ->
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Int ->
    Int ->
    Int ->
    Int64 ->
    Ptr (Ptr ()) ->
    IO Column
readFixedSizeListCol name schemaPtr arrayPtr !listSize !off !n !nullCnt bufArr
    | n == 0 = emptyListColumn name schemaPtr
    | otherwise = do
        children <- readSchemaChildren schemaPtr
        (cn, cf, cs) <- case children of
            [c] -> pure c
            _ -> invalidArrow "fixed-size list schema must have exactly 1 child"
        childArr <- readChildArray arrayPtr 0
        bitmapVoid <- peekElemOff bufArr 0
        vm <- readValidity off n nullCnt bitmapVoid
        let !start0 = off * listSize
            !childSliceLen = n * listSize
        childCol <-
            readArrowColumn
                cn
                cf
                cs
                childSliceLen
                (fromIntegral childSliceLen)
                (fromIntegral start0)
                childArr
        let !starts = VU.generate n (* listSize)
            !lens = VU.replicate n listSize
        pure (sliceIntoListColumn vm n starts lens childCol)

sliceIntoListColumn ::
    ValidityMask -> Int -> VU.Vector Int -> VU.Vector Int -> Column -> Column
sliceIntoListColumn vm !n starts lens (Column lt childPa) = case lt of
    LNullable _ ->
        let !vec = V.generate n $ \i ->
                if not (validityIsValidAt vm i)
                    then []
                    else
                        let !s = VU.unsafeIndex starts i
                            !l = VU.unsafeIndex lens i
                         in [indexLogical lt childPa k | k <- [s .. s + l - 1]]
         in mkBoxedOrEncodedCol n vm vec
    _ ->
        let !vec = V.generate n $ \i ->
                if not (validityIsValidAt vm i)
                    then []
                    else
                        let !s = VU.unsafeIndex starts i
                            !l = VU.unsafeIndex lens i
                         in [Just (indexLogical lt childPa k) | k <- [s .. s + l - 1]]
         in mkBoxedOrEncodedCol n vm vec

readMapCol ::
    T.Text ->
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Int ->
    Int ->
    Int64 ->
    Ptr (Ptr ()) ->
    IO Column
readMapCol name schemaPtr arrayPtr !off !n !nullCnt bufArr
    | n == 0 = emptyMapColumn name schemaPtr
    | otherwise = do
        children <- readSchemaChildren schemaPtr
        entrySchema <- case children of
            [(_, "+s", es)] -> pure es
            _ -> invalidArrow "map schema must have 1 struct child"
        entryChildren <- readSchemaChildren entrySchema
        ((kn, kf, ks), (vn, vf, vs)) <- case entryChildren of
            [k, v] -> pure (k, v)
            _ -> invalidArrow "map entries struct must have 2 children"
        entryArr <- readChildArray arrayPtr 0
        keyArr <- readChildArray entryArr 0
        valArr <- readChildArray entryArr 1
        entryOff <- readAt entryArr _arrayOffset :: IO Int64
        when (entryOff < 0) $ invalidArrow "negative map entry ArrowArray offset"
        bitmapVoid <- peekElemOff bufArr 0
        offsetVoid <- peekElemOff bufArr 1
        requireNonNullData offsetVoid "Map offset"
        vm <- readValidity off n nullCnt bitmapVoid
        let p = (castPtr offsetVoid :: Ptr Int32) `advancePtr` off
        offs32 <- VU.generateM (n + 1) (peekElemOff p)
        validateMonotonic32 offs32
        let !start0 = fromIntegral (VU.unsafeIndex offs32 0) :: Int
            !endN = fromIntegral (VU.unsafeIndex offs32 n) :: Int
            !sliceLen = endN - start0
            !childTopOff = entryOff + fromIntegral start0
        keyCol <-
            readArrowColumn kn kf ks sliceLen (fromIntegral sliceLen) childTopOff keyArr
        valCol <-
            readArrowColumn vn vf vs sliceLen (fromIntegral sliceLen) childTopOff valArr
        let !starts =
                VU.generate n (\i -> fromIntegral (VU.unsafeIndex offs32 i) - start0)
            !lens =
                VU.generate
                    n
                    ( \i ->
                        fromIntegral (VU.unsafeIndex offs32 (i + 1))
                            - fromIntegral (VU.unsafeIndex offs32 i)
                    )
        pure (sliceIntoMapColumn vm n starts lens keyCol valCol)

sliceIntoMapColumn ::
    ValidityMask ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    Column ->
    Column ->
    Column
sliceIntoMapColumn vm !n starts lens (Column kLt kPa) (Column vLt vPa) =
    case vLt of
        LNullable _ ->
            let !vec = V.generate n $ \i ->
                    if not (validityIsValidAt vm i)
                        then []
                        else
                            let !s = VU.unsafeIndex starts i
                                !l = VU.unsafeIndex lens i
                             in [(indexLogical kLt kPa k, indexLogical vLt vPa k) | k <- [s .. s + l - 1]]
             in mkBoxedOrEncodedCol n vm vec
        _ ->
            let !vec = V.generate n $ \i ->
                    if not (validityIsValidAt vm i)
                        then []
                        else
                            let !s = VU.unsafeIndex starts i
                                !l = VU.unsafeIndex lens i
                             in [ (indexLogical kLt kPa k, Just (indexLogical vLt vPa k)) | k <- [s .. s + l - 1]
                                ]
             in mkBoxedOrEncodedCol n vm vec

colElemToAny :: Column -> Int -> Row.Any
colElemToAny (Column lt pa) !i = case lt of
    LNullable inner ->
        case indexLogical lt pa i of
            Nothing -> Row.Null
            Just x -> toAnyWithLogical inner x (Row.toAny (Just x))
    _ -> Row.toAny (indexLogical lt pa i)

toAnyWithLogical :: LogicalType a -> a -> Row.Any -> Row.Any
toAnyWithLogical lt x fallback = case lt of
    LPrimitive tag -> case tag of
        PInt -> Row.toAny x
        PInt8 -> Row.toAny x
        PInt16 -> Row.toAny x
        PInt32 -> Row.toAny x
        PInt64 -> Row.toAny x
        PWord -> Row.toAny x
        PWord8 -> Row.toAny x
        PWord16 -> Row.toAny x
        PWord32 -> Row.toAny x
        PWord64 -> Row.toAny x
        PFloat -> Row.toAny x
        PDouble -> Row.toAny x
        PBool -> Row.toAny x
    LText -> Row.toAny x
    LBytes -> Row.toAny x
    _
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @Day) -> Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @TimeOfDay) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @UTCTime) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @DiffTime) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @()) -> Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @(Int32, Int32)) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @(Int32, Int32, Int64)) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @(M.Map T.Text Row.Any)) ->
            Row.toAny x
        | Just Refl <- testEquality (logicalTypeRep lt) (typeRep @Row.Any) ->
            Row.toAny x
        | otherwise -> fallback

readStructCol ::
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Int ->
    Int ->
    Int64 ->
    Ptr (Ptr ()) ->
    IO Column
readStructCol schemaPtr arrayPtr !off !n !nullCnt bufArr = do
    children <- readSchemaChildren schemaPtr
    if n == 0
        then do
            forM_ children $ \(cn, cf, cs) -> emptyColumnFromSchema cn cf cs
            pure (mkEmptyCol @(M.Map T.Text Row.Any))
        else do
            bitmapVoid <- peekElemOff bufArr 0
            vm <- readValidity off n nullCnt bitmapVoid
            childCols <- forM (zip [0 ..] children) $ \(idx, (cn, cf, cs)) -> do
                ca <- readChildArray arrayPtr idx
                col <-
                    readArrowColumn cn cf cs n (fromIntegral n) (fromIntegral off) ca
                pure (cn, col)
            let !vec = V.generate n $ \i ->
                    if not (validityIsValidAt vm i)
                        then M.empty
                        else
                            M.fromList
                                [(cn, colElemToAny col i) | (cn, col) <- childCols]
            pure (mkBoxedOrEncodedCol n vm vec)

readUnionCol ::
    Ptr ArrowSchema ->
    Ptr ArrowArray ->
    Bool ->
    [Int] ->
    Int ->
    Int ->
    Ptr (Ptr ()) ->
    IO Column
readUnionCol schemaPtr arrayPtr !isDense typeIds !off !n bufArr = do
    children <- readSchemaChildren schemaPtr
    when (length children /= length typeIds) $
        invalidArrow "union schema children count mismatch"
    if n == 0
        then do
            forM_ children $ \(cn, cf, cs) -> emptyColumnFromSchema cn cf cs
            pure (mkEmptyCol @Row.Any)
        else do
            typeIdVoid <- peekElemOff bufArr 0
            requireNonNullData typeIdVoid "Union type_ids"
            let typeIdPtr = (castPtr typeIdVoid :: Ptr Int8) `advancePtr` off
            if isDense
                then do
                    offsetsVoid <- peekElemOff bufArr 1
                    requireNonNullData offsetsVoid "DenseUnion offsets"
                    let offPtr = (castPtr offsetsVoid :: Ptr Int32) `advancePtr` off
                    childCols <-
                        V.fromList
                            <$> forM
                                (zip [0 ..] children)
                                ( \(idx, (cn, cf, cs)) -> do
                                    ca <- readChildArray arrayPtr idx
                                    cLen64 <- readAt ca _arrayLength :: IO Int64
                                    when (cLen64 < 0) $ invalidArrow "negative union child length"
                                    readArrowColumn cn cf cs (fromIntegral cLen64) cLen64 0 ca
                                )
                    vec <- V.generateM n $ \i -> do
                        tid <- fromIntegral <$> peekElemOff typeIdPtr i
                        cOff <- fromIntegral <$> peekElemOff offPtr i
                        case elemIndex tid typeIds of
                            Nothing -> invalidArrow ("unknown union type_id: " ++ show tid)
                            Just cIdx -> do
                                let col = V.unsafeIndex childCols cIdx
                                when (cOff < 0 || cOff >= DI.columnLength col) $
                                    invalidArrow "dense union offset out of bounds"
                                pure (colElemToAny col cOff)
                    pure (DI.fromVector vec)
                else do
                    childCols <-
                        V.fromList
                            <$> forM
                                (zip [0 ..] children)
                                ( \(idx, (cn, cf, cs)) -> do
                                    ca <- readChildArray arrayPtr idx
                                    readArrowColumn cn cf cs n (fromIntegral n) (fromIntegral off) ca
                                )
                    vec <- V.generateM n $ \i -> do
                        tid <- fromIntegral <$> peekElemOff typeIdPtr i
                        case elemIndex tid typeIds of
                            Nothing -> invalidArrow ("unknown union type_id: " ++ show tid)
                            Just cIdx -> pure (colElemToAny (V.unsafeIndex childCols cIdx) i)
                    pure (DI.fromVector vec)

readRunEndEncodedCol ::
    Ptr ArrowSchema -> Ptr ArrowArray -> Int -> Int -> IO Column
readRunEndEncodedCol schemaPtr arrayPtr !off !n = do
    children <- readSchemaChildren schemaPtr
    ((rn, rFmt, rs), (vn, vFmt, vs)) <- case children of
        [r, v]
            | let (_, rf, _) = r
            , rf `elem` ["s", "i", "l"] ->
                pure (r, v)
        _ -> invalidArrow "invalid Run-End Encoded schema children"
    if n == 0
        then emptyColumnFromSchema vn vFmt vs
        else do
            runEndsArr <- readChildArray arrayPtr 0
            valuesArr <- readChildArray arrayPtr 1
            nRuns64 <- readAt runEndsArr _arrayLength :: IO Int64
            when (nRuns64 <= 0) $
                invalidArrow "non-empty Run-End Encoded array with 0 runs"
            let !nRuns = fromIntegral nRuns64 :: Int
            runEndsCol <- readArrowColumn rn rFmt rs nRuns nRuns64 0 runEndsArr
            valuesCol <- readArrowColumn vn vFmt vs nRuns nRuns64 0 valuesArr
            runEnds <- case runEndsCol of
                Column (LPrimitive _) pa | arrayValidity pa == AllValid ->
                    case DI.toIntVector runEndsCol of
                        Right iv -> pure iv
                        Left _ -> invalidArrow "run_ends must be integer vector"
                _ -> invalidArrow "run_ends must be non-null integer vector"
            -- Validate strictly increasing positive run_ends and coverage.
            forM_ [0 .. nRuns - 1] $ \i -> do
                let !cur = VU.unsafeIndex runEnds i
                when (cur <= 0) $ invalidArrow "non-positive run_end"
                when (i > 0 && cur <= VU.unsafeIndex runEnds (i - 1)) $
                    invalidArrow "non-monotonic run_ends"
            when (VU.unsafeIndex runEnds (nRuns - 1) < off + n) $
                invalidArrow "run_ends shorter than logical length"
            -- Expand logical positions [off .. off + n - 1] in O(n + nRuns).
            let !idxs = runST $ do
                    mv <- VUM.unsafeNew n
                    let findStart !r
                            | r >= nRuns = nRuns - 1
                            | VU.unsafeIndex runEnds r > off = r
                            | otherwise = findStart (r + 1)
                        fill !i !r
                            | i >= n = pure ()
                            | otherwise = do
                                let !pos = off + i
                                    advance !k
                                        | k < nRuns && VU.unsafeIndex runEnds k <= pos =
                                            advance (k + 1)
                                        | otherwise = k
                                    !r' = advance r
                                VUM.unsafeWrite mv i r'
                                fill (i + 1) r'
                    fill 0 (findStart 0)
                    VU.unsafeFreeze mv
            gatherColumn AllValid idxs valuesCol
