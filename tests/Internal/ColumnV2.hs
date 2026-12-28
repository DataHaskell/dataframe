{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Thorough unit and QuickCheck tests for the v2 two-layer Column
module Internal.ColumnV2 (tests, props) where

import Control.Monad.ST (runST)
import qualified Data.ByteString as BS
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Maybe (catMaybes, isJust, isNothing)
import qualified Data.Text as T
import Data.Time (
    Day,
    DiffTime,
    NominalDiffTime,
    TimeOfDay (..),
    UTCTime (..),
    fromGregorian,
    picosecondsToDiffTime,
    secondsToNominalDiffTime,
 )
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Generics (Generic)

import DataFrame.Errors (DataFrameException (ExpectedNonNullableException))
import DataFrame.Internal.Column
import DataFrame.Internal.Column.Builder (
    appendNull,
    appendNum,
    freezeBuilder,
    newNumBuilder,
 )
import DataFrame.Internal.Column.Encode (dictCompactColumn)
import qualified DataFrame.Internal.DataFrame as DF
import DataFrame.Internal.Row.RowHash (computeRowHashes)
import DataFrame.These (These (..))
import Test.HUnit
import Test.QuickCheck

-- * Custom user types exercising Generic auto-unboxing & cycle-safe LBoxed

data Color = Red | Green | Blue
    deriving stock (Eq, Ord, Show, Generic)
    deriving anyclass (Columnable)

data Point2D = Point2D !Int !Double
    deriving stock (Eq, Show, Generic)
    deriving anyclass (Columnable)

newtype UserId = UserId Int64
    deriving stock (Eq, Ord, Show)
    deriving newtype (Columnable)

newtype OptInt = OptInt (Maybe Int)
    deriving stock (Eq, Ord, Show)
    deriving newtype (Columnable)

-- Recursive ADT: must NOT diverge in ClassifyRep and must safely fall back to
data Tree = Leaf !Int | Node Tree Tree
    deriving stock (Eq, Show, Generic)
    deriving anyclass (Columnable)

-- * BitSlice & ValidityMask unit tests

testBitSliceNonZeroOffset :: Test
testBitSliceNonZeroOffset = TestLabel "v2_bitSlice_nonZeroOffset" $ TestCase $ do
    let bools = [i `mod` 3 == 0 || i `mod` 7 == 1 | i <- [0 .. 99 :: Int]]
        bs = packBoolsToBitSlice (VU.fromList bools)
    -- Slice starting at non-zero bit offsets across byte & word boundaries
    mapM_
        ( \(off, len) -> do
            let sl = sliceBits off len bs
                expected = take len (drop off bools)
                realigned = realignBitsToZero sl
            assertEqual
                ("sliceBits (" ++ show off ++ "," ++ show len ++ ")")
                expected
                (VU.toList (unpackBitSliceToBools sl))
            assertEqual
                ("realignBitsToZero (" ++ show off ++ "," ++ show len ++ ")")
                expected
                (VU.toList (unpackBitSliceToBools realigned))
            assertEqual "realigned offset is 0" 0 (bitOffset realigned)
        )
        [(0, 0), (1, 1), (3, 17), (7, 65), (13, 87), (64, 36), (99, 1)]

testBitSliceGatherAndConcat :: Test
testBitSliceGatherAndConcat = TestLabel "v2_bitSlice_gather_concat" $ TestCase $ do
    let a = [True, False, True, True, False, False, True, False, True, True, False]
        b = [False, True, True, False, True, False, True, True, True]
        sa = sliceBits 2 7 (packBoolsToBitSlice (VU.fromList a))
        sb = sliceBits 3 5 (packBoolsToBitSlice (VU.fromList b))
        cat = concatBits [sa, sb]
        expCat = take 7 (drop 2 a) ++ take 5 (drop 3 b)
    assertEqual
        "concatBits across non-zero offsets"
        expCat
        (VU.toList (unpackBitSliceToBools cat))
    let ixs = VU.fromList [11, 0, 5, 5, 2, 9]
        g = gatherBits ixs cat
    assertEqual
        "gatherBits"
        [expCat !! i | i <- VU.toList ixs]
        (VU.toList (unpackBitSliceToBools g))

testValidityMaskNormalization :: Test
testValidityMaskNormalization = TestLabel "v2_validityMask_3state" $ TestCase $ do
    let allT = packBoolsToBitSlice (VU.fromList (replicate 25 True))
        allF = packBoolsToBitSlice (VU.fromList (replicate 25 False))
        mixed =
            packBoolsToBitSlice
                (VU.fromList [True, False, True, False, True, True, False, True, True, False])
    assertEqual "all true -> AllValid" AllValid (mkValidityMask allT)
    assertEqual "all false -> AllNull" AllNull (mkValidityMask allF)
    case mkValidityMask mixed of
        SomeValid _ nulls -> assertEqual "exact null count" 4 nulls
        other -> assertFailure ("expected SomeValid, got " ++ show other)
    assertEqual
        "slice all-true region -> AllValid"
        AllValid
        (sliceValidity 4 2 (mkValidityMask mixed))
    assertEqual
        "slice single null -> AllNull"
        AllNull
        (sliceValidity 1 1 (mkValidityMask mixed))
    assertEqual "andValidity AllNull" AllNull (andValidity AllValid AllNull)
    let gSent = gatherValidityWithSentinel (VU.fromList [0, -1, 2, -1]) AllValid
    assertEqual
        "gatherValidityWithSentinel null count"
        2
        (validityNullCount 4 gSent)
    assertEqual
        "gatherValidityWithSentinel bits"
        [True, False, True, False]
        [validityIsValidAt gSent i | i <- [0 .. 3]]

-- * All 11 primitive widths & encoded/temporal types

testAllPrimitivesRoundTrip :: Test
testAllPrimitivesRoundTrip = TestLabel "v2_all_11_primitives" $ TestCase $ do
    let check ::
            forall a. (Columnable a, VU.Unbox a, Eq a, Show a) => String -> [a] -> Assertion
        check lbl xs = do
            let c1 = fromList xs
                c2 = fromUnboxedVector (VU.fromList xs)
            assertEqual (lbl ++ " fromList == fromUnboxedVector") c1 c2
            assertEqual (lbl ++ " toList") xs (toList @a c1)
            assertEqual
                (lbl ++ " slice")
                (take 2 (drop 1 xs))
                (toList @a (sliceColumn 1 2 c1))
            let ixs = VU.fromList [2, 0, 2]
            assertEqual
                (lbl ++ " gather")
                [xs !! 2, head xs, xs !! 2]
                (toList @a (atIndicesStable ixs c1))
            case mappendColumns c1 c2 of
                Left e -> assertFailure (lbl ++ " mappend failed: " ++ show e)
                Right c12 -> assertEqual (lbl ++ " mappend") (xs ++ xs) (toList @a c12)
    check @Int "Int" [-100, 0, 42, maxBound]
    check @Int8 "Int8" [-128, 0, 12, 127]
    check @Int16 "Int16" [-1000, 0, 42, 32767]
    check @Int32 "Int32" [-100000, 0, 42, 100000]
    check @Int64 "Int64" [-10000000000, 0, 42, 10000000000]
    check @Word "Word" [0, 1, 42, 9999]
    check @Word8 "Word8" [0, 1, 128, 255]
    check @Word16 "Word16" [0, 1, 500, 65535]
    check @Word32 "Word32" [0, 1, 70000, 4000000000]
    check @Word64 "Word64" [0, 1, 70000, 10000000000]
    check @Float "Float" [-1.5, 0.0, 3.25, 1e6]
    check @Double "Double" [-1.5, 0.0, 3.141592653589793, 1e12]
    check @Bool "Bool" [True, False, True, False, True, True, False, False, True]

testTemporalAndEncodedCodecs :: Test
testTemporalAndEncodedCodecs = TestLabel "v2_temporal_and_char_codecs" $ TestCase $ do
    -- Char -> LEncoded Word32
    let chars = ['a', 'λ', '雪', '\0']
        cChar = fromList chars
    assertEqual "Char round-trip" chars (toList @Char cChar)
    -- Day -> LEncoded Int32
    let days =
            [fromGregorian 1970 1 1, fromGregorian 2024 2 29, fromGregorian 1969 12 31] ::
                [Day]
        cDay = fromList days
    assertEqual "Day round-trip" days (toList @Day cDay)
    -- TimeOfDay -> LEncoded Int64
    let tods = [TimeOfDay 0 0 0, TimeOfDay 12 34 56, TimeOfDay 23 59 59.123456]
    assertEqual "TimeOfDay round-trip" tods (toList @TimeOfDay (fromList tods))
    -- DiffTime & NominalDiffTime
    let dts = [picosecondsToDiffTime 0, picosecondsToDiffTime 1234567890000] :: [DiffTime]
    assertEqual "DiffTime round-trip" dts (toList @DiffTime (fromList dts))
    let ndts =
            [secondsToNominalDiffTime 0, secondsToNominalDiffTime 42.5] :: [NominalDiffTime]
    assertEqual
        "NominalDiffTime round-trip"
        ndts
        (toList @NominalDiffTime (fromList ndts))
    -- UTCTime including leap second clamping (>= 86400s clamped to
    let t0 =
            UTCTime
                (fromGregorian 2016 12 31)
                (picosecondsToDiffTime (86399 * 1000000000000))
        tLeap =
            UTCTime
                (fromGregorian 2016 12 31)
                (picosecondsToDiffTime (86400 * 1000000000000))
        tNext = UTCTime (fromGregorian 2017 1 1) 0
        cUtc = fromList [t0, tLeap, tNext]
        decoded = toList @UTCTime cUtc
    assertEqual "UTCTime normal round-trip" t0 (head decoded)
    assertEqual "UTCTime next day round-trip" tNext (decoded !! 2)
    assertBool
        "UTCTime leap second clamped strictly before next day"
        ((decoded !! 1) < (decoded !! 2))
    assertBool
        "UTCTime leap second clamped >= 23:59:59"
        ((decoded !! 1) >= head decoded)

-- * Nullable narrowing, EmptyStorage, Nested Maybe

testNullableNarrowingAndEmpty :: Test
testNullableNarrowingAndEmpty = TestLabel "v2_nullable_narrowing" $ TestCase $ do
    -- 0-null Maybe Int narrows O(1) to Int
    let cleanMaybe = fromList @(Maybe Int) [Just 10, Just 20, Just 30]
    case toVector @Int @V.Vector cleanMaybe of
        Right v -> assertEqual "AllValid Maybe Int narrows to Int" (V.fromList [10, 20, 30]) v
        Left e -> assertFailure ("unexpected Left: " ++ show e)
    -- Nullable with nulls rejects narrowing with ExpectedNonNullableException
    let withNull = fromList @(Maybe Int) [Just 10, Nothing, Just 30]
    case toVector @Int @V.Vector withNull of
        Left ExpectedNonNullableException -> pure ()
        other -> assertFailure ("expected ExpectedNonNullableException, got: " ++ show other)
    -- O(1) ensureNullable preserves AllValid and equals original
    let plain = fromList @Int [10, 20, 30]
        promoted = ensureNullable plain
    assertEqual "ensureNullable AllValid" AllValid (columnValidity promoted)
    assertEqual "ensureNullable == plain" plain promoted
    assertEqual
        "ensureNullable toList Maybe"
        [Just 10, Just 20, Just 30]
        (toList @(Maybe Int) promoted)
    -- AllNull uses EmptyStorage
    let allNullCol = fromList @(Maybe Int) [Nothing, Nothing, Nothing]
    assertEqual "AllNull validity" AllNull (columnValidity allNullCol)
    assertEqual
        "AllNull toList"
        [Nothing, Nothing, Nothing]
        (toList @(Maybe Int) allNullCol)
    -- Nested Maybe (Maybe Int) preserves outer vs inner Nothing via
    let nested = [Just (Just (1 :: Int)), Just Nothing, Nothing, Just (Just 2)]
        cNested = fromList nested
    assertEqual
        "Maybe (Maybe Int) round-trip"
        nested
        (toList @(Maybe (Maybe Int)) cNested)

-- * Generic auto-unboxing, OrderedNewtype, OrderedEnum, and Recursive LBoxed

testGenericAndCustomColumnable :: Test
testGenericAndCustomColumnable = TestLabel "v2_generic_columnable" $ TestCase $ do
    -- Enum unboxes into PrimitiveStorage (Word8) via LEncoded
    let colors = [Red, Blue, Green, Red]
        cColors = fromList colors
    () <- case cColors of
        Column
            (LEncoded _ (LPrimitive PWord8))
            (PhysicalArray 4 AllValid (PrimitiveStorage (PrimU8 _))) -> pure ()
        other ->
            assertFailure
                ("Color enum should unbox to PrimU8, got: " ++ columnStorageDescription other)
    assertEqual "Color round-trip" colors (toList @Color cColors)
    -- OrderedEnum wrapper
    let oColors = map OrderedEnum colors
    assertEqual
        "OrderedEnum round-trip"
        oColors
        (toList @(OrderedEnum Color) (fromList oColors))
    -- Flat product unboxes into StructStorage via LEncoded
    let pts = [Point2D 1 1.5, Point2D 2 2.5, Point2D 3 3.5]
        cPts = fromList pts
    () <- case cPts of
        Column (LEncoded _ _) (PhysicalArray 3 AllValid (StructStorage _)) -> pure ()
        other ->
            assertFailure
                ("Point2D should unbox to StructStorage, got: " ++ columnStorageDescription other)
    assertEqual "Point2D round-trip" pts (toList @Point2D cPts)
    -- Newtype via GND & OrderedNewtype
    let uids = [UserId 10, UserId 20, UserId 30]
    assertEqual "UserId GND round-trip" uids (toList @UserId (fromList uids))
    let oUids = map (OrderedNewtype @_ @Int64) uids
    assertEqual
        "OrderedNewtype round-trip"
        oUids
        (toList @(OrderedNewtype UserId Int64) (fromList oUids))
    -- Recursive ADT safely falls back to LBoxed (and Maybe Tree uses NullSlot
    let trees = [Just (Leaf 1), Nothing, Just (Node (Leaf 2) (Leaf 3))]
        cTrees = fromList trees
    assertEqual
        "Maybe Tree (BoxedStorage + NullSlot) round-trip"
        trees
        (toList @(Maybe Tree) cTrees)

-- * Struct, Union, Broadcast, Dictionary, and NumBuilder regression guard

testStructuralAndWrapperStorages :: Test
testStructuralAndWrapperStorages = TestLabel "v2_struct_union_broadcast_dict" $ TestCase $ do
    -- Pair (StructStorage)
    let pairs = [(1 :: Int, "a" :: T.Text), (2, "bb"), (3, "")]
    assertEqual "Pair round-trip" pairs (toList @(Int, T.Text) (fromList pairs))
    -- Either (DenseUnion UnionStorage)
    let eithers = [Left (1 :: Int), Right ("hi" :: T.Text), Left 2, Right ""]
        cEither = fromList eithers
    assertEqual "Either round-trip" eithers (toList @(Either Int T.Text) cEither)
    assertEqual
        "Either slice"
        [Right "hi", Left 2]
        (toList @(Either Int T.Text) (sliceColumn 1 2 cEither))
    assertEqual
        "Either gather"
        [Right "", Left 1]
        (toList @(Either Int T.Text) (atIndicesStable (VU.fromList [3, 0]) cEither))
    -- These (StructStorage)
    let theses = [This (1 :: Int), That ("x" :: T.Text), These 2 "y"]
    assertEqual
        "These round-trip"
        theses
        (toList @(These Int T.Text) (fromList theses))
    -- BroadcastStorage
    let oneVal = case fromList @Int [42] of Column _ pa -> pa
        bc = mkBroadcastColumn @Int 5 oneVal
    assertEqual "Broadcast toList" [42, 42, 42, 42, 42] (toList @Int bc)
    assertEqual "Broadcast slice" [42, 42] (toList @Int (sliceColumn 2 2 bc))
    () <- case bc of
        Column lt@(LPrimitive PInt) pa ->
            assertEqual
                "expandBroadcast"
                ([42, 42, 42, 42, 42] :: [Int])
                (V.toList (V.generate 5 (indexLogical lt (expandBroadcast pa))))
        other -> assertFailure ("expected LPrimitive PInt broadcast, got " ++ show other)
    -- DictionaryStorage + compactPhysical
    let dictVals = case fromList @T.Text ["alpha", "beta", "gamma"] of Column _ pa -> pa
        dictArr =
            mkDictionaryArray
                AllValid
                (Indices32 (VU.fromList [2, 0, 1, 0, 2]))
                (DictionaryProperties True False)
                dictVals
        dictCol = Column LText dictArr
    assertEqual
        "Dictionary toList"
        ["gamma", "alpha", "beta", "alpha", "gamma"]
        (toList @T.Text dictCol)
    assertEqual
        "Dictionary compactPhysical"
        (toList @T.Text dictCol)
        (toList @T.Text (Column LText (compactPhysical dictArr)))
    -- Regression guard: NumBuilder for Int, Double, Bool must produce
    let nbInt = runST $ do
            b <- newNumBuilder (0 :: Int) 4; appendNum b 1; appendNum b 2; freezeBuilder b
        nbDbl = runST $ do
            b <- newNumBuilder (0 :: Double) 4
            appendNum b 1.5
            appendNull b
            freezeBuilder b
        nbBool = runST $ do
            b <- newNumBuilder False 4; appendNum b True; appendNum b False; freezeBuilder b
    assertEqual
        "NumBuilder Int stays Prim[Int64]"
        "AllValid:Prim[Int64]"
        (columnStorageDescription nbInt)
    assertEqual
        "NumBuilder Bool stays Prim[Bit]"
        "AllValid:Prim[Bit]"
        (columnStorageDescription nbBool)
    assertEqual
        "NumBuilder Double nullable"
        [Just 1.5, Nothing]
        (toList @(Maybe Double) nbDbl)
    -- ByteString PackedBytesStorage
    let bss = [BS.pack [0, 1, 2], BS.empty, BS.pack [255, 128]]
    assertEqual "ByteString round-trip" bss (toList @BS.ByteString (fromList bss))

testRowHashConsistencyAcrossStorage :: Test
testRowHashConsistencyAcrossStorage = TestLabel "v2_rowHash_storage_invariance" $ TestCase $ do
    -- Text across PackedBytes, DictionaryStorage, BroadcastStorage, and
    let xs = ["alpha" :: T.Text, "beta", "alpha", "gamma"]
        packed = fromList xs
        dictVals = case fromList @T.Text ["alpha", "beta", "gamma"] of Column _ pa -> pa
        dictCol =
            Column
                LText
                ( mkDictionaryArray
                    AllValid
                    (Indices32 (VU.fromList [0, 1, 0, 2]))
                    (DictionaryProperties True False)
                    dictVals
                )
        nullValidText = fromList (map Just xs)
    assertEqual
        "rowHash identical for PackedBytes and DictionaryStorage"
        (computeRowHashes 4 [packed])
        (computeRowHashes 4 [dictCol])
    assertEqual
        "rowHash identical for Text and AllValid Maybe Text"
        (computeRowHashes 4 [packed])
        (computeRowHashes 4 [nullValidText])
    let tSingle = case fromList @T.Text ["hello"] of Column _ pa -> pa
        tBroad = mkBroadcastColumn @T.Text 4 tSingle
        tFlat = fromList (replicate 4 ("hello" :: T.Text))
    assertEqual
        "rowHash identical for flat Text and BroadcastStorage Text"
        (computeRowHashes 4 [tFlat])
        (computeRowHashes 4 [tBroad])
    -- Int across PrimitiveStorage, BroadcastStorage, DictionaryStorage, and
    let iSingle = case fromList @Int [42] of Column _ pa -> pa
        iBroad = mkBroadcastColumn @Int 4 iSingle
        iFlat = fromList (replicate 4 (42 :: Int))
        iDict =
            Column
                (LPrimitive PInt)
                ( mkDictionaryArray
                    AllValid
                    (Indices32 (VU.fromList [0, 0, 0, 0]))
                    (DictionaryProperties True False)
                    iSingle
                )
        iNullValid = fromList (replicate 4 (Just (42 :: Int)))
    assertEqual
        "rowHash identical for flat Int and BroadcastStorage Int"
        (computeRowHashes 4 [iFlat])
        (computeRowHashes 4 [iBroad])
    assertEqual
        "rowHash identical for flat Int and DictionaryStorage Int"
        (computeRowHashes 4 [iFlat])
        (computeRowHashes 4 [iDict])
    assertEqual
        "rowHash identical for flat Int and AllValid Maybe Int"
        (computeRowHashes 4 [iFlat])
        (computeRowHashes 4 [iNullValid])

testConversionNullSafety :: Test
testConversionNullSafety = TestLabel "v2_conversion_null_safety" $ TestCase $ do
    let someNull = fromList [Just (10 :: Int), Nothing]
        allNull = fromList [Nothing, Nothing :: Maybe Int]
        allNullBool = fromList [Nothing, Nothing :: Maybe Bool]
        expectNonNullable label res = case res of
            Left ExpectedNonNullableException -> pure ()
            other ->
                assertFailure
                    (label ++ ": expected ExpectedNonNullableException, got " ++ show other)
    expectNonNullable "toIntVector SomeValid" (toIntVector someNull)
    expectNonNullable "toIntVector AllNull" (toIntVector allNull)
    expectNonNullable "toUnboxedVector SomeValid" (toUnboxedVector @Int someNull)
    expectNonNullable "toUnboxedVector AllNull" (toUnboxedVector @Int allNull)
    assertEqual
        "viewBitColumn handles AllNull EmptyStorage"
        (Just (AllNull, allZerosBitSlice 2))
        (viewBitColumn allNullBool)

testNestedMaybeAndConsumesValidity :: Test
testNestedMaybeAndConsumesValidity = TestLabel "v2_nested_maybe_consumes_validity" $ TestCase $ do
    -- mappendColumns of Maybe Int and Maybe (Maybe Int) must wrap via
    let c1 = fromList [Just (1 :: Int), Nothing]
        c2 = fromList [Just (Just (2 :: Int)), Just Nothing, Nothing]
    case mappendColumns c1 c2 of
        Left err ->
            assertFailure
                ("mappendColumns Maybe Int + Maybe (Maybe Int) failed: " ++ show err)
        Right joined ->
            assertEqual
                "mappendColumns nested Maybe round-trip"
                [Just (Just (1 :: Int)), Just Nothing, Just (Just 2), Just Nothing, Nothing]
                (toList @(Maybe (Maybe Int)) joined)
    -- gatherWithSentinel on newtype over Maybe (consumesValidity == True)
    let cOpt = fromList [OptInt (Just 7), OptInt Nothing]
        gathered = gatherWithSentinel (VU.fromList [0, -1, 1]) cOpt
    assertEqual
        "gatherWithSentinel preserves inner Nothing on newtype over Maybe"
        [Just (OptInt (Just 7)), Nothing, Just (OptInt Nothing)]
        (toList @(Maybe OptInt) gathered)
    -- imapColumn mapping Int -> Maybe Int over Maybe Int flattens to Maybe Int
    case imapColumn (\i x -> if even i then Just (x + 1 :: Int) else Nothing) c1 of
        Left err -> assertFailure ("imapColumn failed: " ++ show err)
        Right mapped ->
            assertEqual
                "imapColumn flattens Maybe"
                [Just (2 :: Int), Nothing]
                (toList @(Maybe Int) mapped)

testDictCompactNullAndEmptyString :: Test
testDictCompactNullAndEmptyString = TestLabel "v2_dictCompact_null_empty_string" $ TestCase $ do
    let xs = [Nothing, Just ("" :: T.Text), Nothing, Just ""]
        c = dictCompactColumn (fromList xs)
    assertEqual "dictCompactColumn round-trip" xs (toList @(Maybe T.Text) c)
    case c of
        Column _ (PhysicalArray 4 (SomeValid _ 2) (DictionaryStorage _ props vals)) -> do
            assertEqual "dictionaryIsUnique is True" True (dictionaryIsUnique props)
            assertEqual "nulls do not allocate duplicate \"\" entry" 1 (arrayLength vals)
        other ->
            assertFailure
                ("expected DictionaryStorage, got: " ++ columnStorageDescription other)

testCompactionNullAndDenseUnion :: Test
testCompactionNullAndDenseUnion = TestLabel "v2_compaction_null_and_dense_union" $ TestCase $ do
    -- compactPhysical on DictionaryStorage with large vals[0] and nulls
    let bigStr = T.replicate 100 "x"
        dictVals = case fromList @T.Text [bigStr, "y"] of Column _ pa -> pa
        vm = validityFromValidBytes (VU.fromList [0, 0, 1, 0, 0])
        dictArr =
            mkDictionaryArray
                vm
                (Indices32 (VU.fromList [0, 0, 1, 0, 0]))
                (DictionaryProperties True False)
                dictVals
        compacted = compactPhysical dictArr
    case arrayStorage compacted of
        PackedBytesStorage (PackedBytes _ offs) ->
            assertEqual
                "null rows occupy 0 bytes in compacted PackedBytes"
                1
                (byteOffsetAt offs 5)
        other ->
            assertFailure
                ("expected PackedBytesStorage, got: " ++ physicalStorageDescription compacted)
    assertEqual
        "compacted nullable dict round-trip"
        [Nothing, Nothing, Just ("y" :: T.Text), Nothing, Nothing]
        (toList @(Maybe T.Text) (Column (LNullable LText) compacted))
    -- concatPhysical on 1-row slices of a 100-row Either column compacts
    let bigEither =
            fromList
                [if even i then Left (i :: Int) else Right (T.pack (show i)) | i <- [0 .. 99]]
        slices = [case sliceColumn i 1 bigEither of Column _ pa -> pa | i <- [0, 1, 50, 99]]
        catArr = concatPhysical slices
    case arrayStorage catArr of
        UnionStorage (DenseUnion _ _) cs ->
            assertEqual
                "concatDenseUnions compacts sliced children"
                4
                (V.sum (V.map arrayLength cs))
        _ ->
            assertFailure
                ("expected DenseUnion, got: " ++ physicalStorageDescription catArr)
    assertEqual
        "concatDenseUnions values match"
        [Left (0 :: Int), Right "1", Left 50, Right "99"]
        (toList @(Either Int T.Text) (Column (logicalType @(Either Int T.Text)) catArr))

testDiffTimeLargeDuration :: Test
testDiffTimeLargeDuration = TestLabel "v2_diffTime_large_duration" $ TestCase $ do
    -- 200 days exceeds Int64 picoseconds (~106.75 days) but fits Int64
    let twoHundredDays = picosecondsToDiffTime (200 * 86400 * 1000000000000)
        xs = [0 :: DiffTime, twoHundredDays, negate twoHundredDays]
    assertEqual "DiffTime > 107 days round-trip" xs (toList @DiffTime (fromList xs))

testCompactPhysicalRepresentations :: Test
testCompactPhysicalRepresentations = TestLabel "v2_compact_physical_representations" $ TestCase $ do
    -- All 13 primitive types must use unboxed/bit-packed PrimitiveStorage
    assertEqual
        "Int layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList @Int [1, 2]))
    assertEqual
        "Int8 layout"
        "AllValid:Prim[Int8]"
        (columnStorageDescription (fromList @Int8 [1, 2]))
    assertEqual
        "Int16 layout"
        "AllValid:Prim[Int16]"
        (columnStorageDescription (fromList @Int16 [1, 2]))
    assertEqual
        "Int32 layout"
        "AllValid:Prim[Int32]"
        (columnStorageDescription (fromList @Int32 [1, 2]))
    assertEqual
        "Int64 layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList @Int64 [1, 2]))
    assertEqual
        "Word layout"
        "AllValid:Prim[Word64]"
        (columnStorageDescription (fromList @Word [1, 2]))
    assertEqual
        "Word8 layout"
        "AllValid:Prim[Word8]"
        (columnStorageDescription (fromList @Word8 [1, 2]))
    assertEqual
        "Word16 layout"
        "AllValid:Prim[Word16]"
        (columnStorageDescription (fromList @Word16 [1, 2]))
    assertEqual
        "Word32 layout"
        "AllValid:Prim[Word32]"
        (columnStorageDescription (fromList @Word32 [1, 2]))
    assertEqual
        "Word64 layout"
        "AllValid:Prim[Word64]"
        (columnStorageDescription (fromList @Word64 [1, 2]))
    assertEqual
        "Float layout"
        "AllValid:Prim[Float]"
        (columnStorageDescription (fromList @Float [1.5, 2.5]))
    assertEqual
        "Double layout"
        "AllValid:Prim[Double]"
        (columnStorageDescription (fromList @Double [1.5, 2.5]))
    let bools1000 = fromList @Bool (replicate 1000 True)
    assertEqual
        "Bool layout"
        "AllValid:Prim[Bit]"
        (columnStorageDescription bools1000)
    case viewBitColumn bools1000 of
        Just (AllValid, bs) -> assertEqual "1000 Bools pack into 125 bytes" 125 (VU.length (bitBytes bs))
        other -> assertFailure ("expected PrimBit, got " ++ show other)
    -- Encoded & temporal codecs
    assertEqual
        "Char layout"
        "AllValid:Prim[Word32]"
        (columnStorageDescription (fromList @Char ['a', 'b']))
    assertEqual
        "Day layout"
        "AllValid:Prim[Int32]"
        (columnStorageDescription (fromList @Day [fromGregorian 2024 1 1]))
    assertEqual
        "TimeOfDay layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList @TimeOfDay [TimeOfDay 12 0 0]))
    assertEqual
        "DiffTime layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList @DiffTime [0]))
    assertEqual
        "NominalDiffTime layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList @NominalDiffTime [0]))
    assertEqual
        "UTCTime layout"
        "AllValid:Prim[Int64]"
        ( columnStorageDescription
            (fromList @UTCTime [UTCTime (fromGregorian 2024 1 1) 0])
        )
    assertEqual
        "UserId GND layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList [UserId 1, UserId 2]))
    assertEqual
        "OrderedNewtype layout"
        "AllValid:Prim[Int64]"
        (columnStorageDescription (fromList [OrderedNewtype @_ @Int64 (UserId 1)]))
    assertEqual
        "OrderedEnum layout"
        "AllValid:Prim[Word8]"
        (columnStorageDescription (fromList [OrderedEnum Red, OrderedEnum Blue]))
    -- Packed bytes
    assertEqual
        "Text layout"
        "AllValid:PackedBytes"
        (columnStorageDescription (fromList @T.Text ["a", "bb"]))
    assertEqual
        "ByteString layout"
        "AllValid:PackedBytes"
        (columnStorageDescription (fromList @BS.ByteString [BS.pack [1, 2]]))
    -- Composites, nullability, and recursive fallback
    let pairCol = fromList [(1 :: Int, 2.5 :: Double), (3, 4.5)]
    assertEqual
        "Pair layout"
        "AllValid:Struct[2]"
        (columnStorageDescription pairCol)
    case pairCol of
        Column _ (PhysicalArray 2 AllValid (StructStorage cs)) -> do
            assertEqual
                "Pair fst unboxed"
                "AllValid:Prim[Int64]"
                (physicalStorageDescription (cs V.! 0))
            assertEqual
                "Pair snd unboxed"
                "AllValid:Prim[Double]"
                (physicalStorageDescription (cs V.! 1))
        other ->
            assertFailure
                ("expected StructStorage for Pair, got " ++ columnStorageDescription other)
    assertEqual
        "These layout"
        "AllValid:Struct[2]"
        (columnStorageDescription (fromList [This (1 :: Int), That ("x" :: T.Text)]))
    assertEqual
        "Either layout"
        "AllValid:DenseUnion[2]"
        (columnStorageDescription (fromList [Left (1 :: Int), Right ("x" :: T.Text)]))
    assertEqual
        "Maybe Int layout"
        "SomeValid(nulls=1):Prim[Int64]"
        (columnStorageDescription (fromList [Just (1 :: Int), Nothing]))
    assertEqual
        "Maybe (Maybe Int) layout"
        "SomeValid(nulls=1):Struct[1]"
        (columnStorageDescription (fromList [Just (Just (1 :: Int)), Nothing]))
    assertEqual
        "AllNull layout"
        "AllNull:Empty"
        (columnStorageDescription (fromList [Nothing, Nothing :: Maybe Int]))
    assertEqual
        "Recursive Tree layout"
        "AllValid:Boxed"
        (columnStorageDescription (fromList [Leaf 1, Node (Leaf 2) (Leaf 3)]))

testAuditRegressionFixes :: Test
testAuditRegressionFixes = TestLabel "v2_audit_regression_fixes" $ TestCase $ do
    -- 1.1: BroadcastStorage of Nothing (AllNull) must not crash
    let nothing1 = case fromList @(Maybe Int) [Nothing] of Column _ pa -> pa
        bcNothing = mkBroadcastColumn @(Maybe Int) 5 nothing1
    assertEqual
        "broadcast Nothing round-trip"
        (replicate 5 (Nothing :: Maybe Int))
        (toList @(Maybe Int) bcNothing)
    -- 1.2: BroadcastStorage & DictionaryStorage over nested Maybe
    let justNothing1 = case fromList @(Maybe (Maybe Int)) [Just Nothing] of Column _ pa -> pa
        bcJustNothing = mkBroadcastColumn @(Maybe (Maybe Int)) 4 justNothing1
    assertEqual
        "broadcast Just Nothing"
        (replicate 4 (Just Nothing :: Maybe (Maybe Int)))
        (toList @(Maybe (Maybe Int)) bcJustNothing)
    let nestedVals = case fromList @(Maybe (Maybe Int)) [Just (Just 7), Just Nothing] of
            Column _ pa -> pa
        dictNested =
            Column
                (logicalType @(Maybe (Maybe Int)))
                ( mkDictionaryArray
                    AllValid
                    (Indices32 (VU.fromList [1, 0, 1]))
                    (DictionaryProperties True False)
                    nestedVals
                )
    assertEqual
        "dict nested Maybe"
        [Just Nothing, Just (Just (7 :: Int)), Just Nothing]
        (toList @(Maybe (Maybe Int)) dictNested)
    -- 1.3: DataFrame.mconcat Monoid law with nested Maybe
    let df1 = DF.fromColumns [("a", fromList [Just (1 :: Int), Nothing])]
        df2 = DF.fromColumns [("a", fromList [Just (Just (2 :: Int)), Nothing])]
        df3 = DF.fromColumns [("a", fromList [3 :: Int, 4])]
    assertEqual
        "mconcat [Maybe Int, Maybe (Maybe Int)] == (<>)"
        (df1 <> df2)
        (mconcat [df1, df2])
    assertEqual
        "mconcat [Maybe Int, Int, Maybe (Maybe Int)] == foldr (<>)"
        (df1 <> df3 <> df2)
        (mconcat [df1, df3, df2])
    -- 1.4: LEncoded over LNullable (OptInt) must have outer AllValid and not
    let cOpt = fromList [OptInt (Just 7), OptInt Nothing]
    assertEqual "OptInt outer validity is AllValid" AllValid (columnValidity cOpt)
    assertEqual "OptInt hasMissing is False" False (hasMissing cOpt)
    assertEqual "OptInt allMissing is False" False (allMissing cOpt)
    assertEqual "OptInt columnElemIsNull 1 is False" False (columnElemIsNull cOpt 1)
    assertEqual "OptInt numElements is 2" 2 (numElements cOpt)
    assertEqual
        "OptInt round-trip"
        [OptInt (Just 7), OptInt Nothing]
        (toList @OptInt cOpt)
    -- 2.1: realignBitsToZero trims length and masks dirty tail bits when off ==
    let allOnes100 = allOnesBitSlice 100
        sl5 = sliceBits 0 5 allOnes100
        realigned5 = realignBitsToZero sl5
    assertEqual
        "realignBitsToZero off=0 trims to 1 byte"
        1
        (VU.length (bitBytes realigned5))
    assertEqual
        "realignBitsToZero off=0 masks high 3 bits"
        0x1F
        (VU.head (bitBytes realigned5))
    -- 3.2: mapColumn over BroadcastStorage, DictionaryStorage, and SomeValid
    let bcInt = mkBroadcastColumn @Int 4 (case fromList @Int [10] of Column _ pa -> pa)
    case mapColumn (\x -> (x :: Int) + 1) bcInt of
        Right c ->
            assertEqual "mapColumn BroadcastStorage" [11, 11, 11, 11 :: Int] (toList @Int c)
        Left e -> assertFailure ("mapColumn broadcast failed: " ++ show e)
    case mapColumn (\x -> (x :: Int) * 2) (fromList [Just (5 :: Int), Nothing, Just 8]) of
        Right c ->
            assertEqual
                "mapColumn SomeValid Maybe Int"
                [Just (10 :: Int), Nothing, Just 16]
                (toList @(Maybe Int) c)
        Left e -> assertFailure ("mapColumn nullable failed: " ++ show e)

-- * QuickCheck properties

prop_bitSliceSliceRealign :: [Bool] -> Int -> Int -> Property
prop_bitSliceSliceRealign bs rawOff rawLen =
    let n = length bs
        off = if n == 0 then 0 else abs rawOff `mod` n
        len = if n - off == 0 then 0 else abs rawLen `mod` (n - off + 1)
        packed = packBoolsToBitSlice (VU.fromList bs)
        sl = sliceBits off len packed
        realigned = realignBitsToZero sl
        expected = take len (drop off bs)
     in conjoin
            [ VU.toList (unpackBitSliceToBools sl) === expected
            , VU.toList (unpackBitSliceToBools realigned) === expected
            , bitOffset realigned === 0
            ]

prop_nullableIntRoundTripAndOps :: [Maybe Int] -> Property
prop_nullableIntRoundTripAndOps xs =
    let col = fromList xs
        n = length xs
        nulls = length (filter isNothing xs)
        validCheck =
            [validityIsValidAt (columnValidity col) i | i <- [0 .. n - 1]]
                === map isJust xs
        narrowCheck =
            if nulls == 0
                then case toVector @Int @V.Vector col of
                    Right v -> v === V.fromList (catMaybes xs)
                    Left e -> counterexample ("unexpected Left: " ++ show e) False
                else case toVector @Int @V.Vector col of
                    Left ExpectedNonNullableException -> property True
                    other ->
                        counterexample
                            ("expected ExpectedNonNullableException, got " ++ show other)
                            False
     in conjoin
            [ toList @(Maybe Int) col === xs
            , validityNullCount n (columnValidity col) === nulls
            , validCheck
            , narrowCheck
            ]

prop_sliceConcatGatherLaws :: [Maybe String] -> Int -> Property
prop_sliceConcatGatherLaws rawXs rawCut =
    let xs = map (fmap T.pack) rawXs
        col = fromList xs
        n = length xs
        cut = if n == 0 then 0 else abs rawCut `mod` (n + 1)
        left = sliceColumn 0 cut col
        right = sliceColumn cut (n - cut) col
        rejoined = either (error . show) id (mappendColumns left right)
        revIxs = VU.fromList [n - 1, n - 2 .. 0]
     in conjoin
            [ toList @(Maybe T.Text) rejoined === xs
            , toList @(Maybe T.Text) (atIndicesStable revIxs col) === reverse xs
            ]

tests :: [Test]
tests =
    [ testBitSliceNonZeroOffset
    , testBitSliceGatherAndConcat
    , testValidityMaskNormalization
    , testAllPrimitivesRoundTrip
    , testTemporalAndEncodedCodecs
    , testNullableNarrowingAndEmpty
    , testGenericAndCustomColumnable
    , testStructuralAndWrapperStorages
    , testRowHashConsistencyAcrossStorage
    , testConversionNullSafety
    , testNestedMaybeAndConsumesValidity
    , testDictCompactNullAndEmptyString
    , testCompactionNullAndDenseUnion
    , testDiffTimeLargeDuration
    , testCompactPhysicalRepresentations
    , testAuditRegressionFixes
    ]

props :: [Property]
props =
    [ property prop_bitSliceSliceRealign
    , property prop_nullableIntRoundTripAndOps
    , property prop_sliceConcatGatherLaws
    ]
