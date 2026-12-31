{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Tests for hegg-based equality saturation (DataFrame.Expression.Optimize).
module Operations.Optimize (tests) where

import Data.Bits ((.&.), (.|.))
import Data.Int (Int64)
import qualified Data.Text as T
import Data.Time (Day, fromGregorian)
import Data.Word (Word32, Word8)
import Test.HUnit
import Test.QuickCheck hiding ((.&&.), (.&.), (.||.))
import qualified Test.QuickCheck as QC

import DataFrame.Expression.Operators
import DataFrame.Expression.Optimize
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import DataFrame.Internal.DataFrame (DataFrame, fromColumns)
import DataFrame.Internal.Expression (Expr (..), eSize)
import DataFrame.Operations.Core (columnAsList)
import DataFrame.Operations.Transformations (derive)

evalCol :: forall a. (DI.Columnable a) => DataFrame -> Expr a -> [a]
evalCol df e = columnAsList (Col "__opt" :: Expr a) (derive "__opt" e df)

genIntExpr :: Int -> Gen (Expr Int)
genIntExpr 0 =
    oneof
        [ pure (Col "x")
        , pure (Col "y")
        , Lit <$> choose (-5, 5)
        ]
genIntExpr d =
    oneof
        [ genIntExpr 0
        , negate <$> sub
        , abs <$> sub
        , (+) <$> sub <*> sub
        , (-) <$> sub <*> sub
        , (*) <$> sub <*> sub
        , ifThenElse <$> genBoolExpr (d - 1) <*> sub <*> sub
        ]
  where
    sub = genIntExpr (d - 1)

genBoolExpr :: Int -> Gen (Expr Bool)
genBoolExpr 0 =
    oneof
        [ pure (Col "b")
        , Lit <$> arbitrary
        , (.==.) <$> genIntExpr 0 <*> genIntExpr 0
        , (.<.) <$> genIntExpr 0 <*> genIntExpr 0
        ]
genBoolExpr d =
    oneof
        [ genBoolExpr 0
        , F.not <$> sub
        , (.&&.) <$> sub <*> sub
        , (.||.) <$> sub <*> sub
        ]
  where
    sub = genBoolExpr (d - 1)

genWord8Expr :: Int -> Gen (Expr Word8)
genWord8Expr 0 =
    oneof
        [ pure (Col "w")
        , pure (Col "m")
        , Lit <$> arbitrary
        ]
genWord8Expr d =
    oneof
        [ genWord8Expr 0
        , F.complement <$> sub
        , F.bitAnd <$> sub <*> sub
        , F.bitOr <$> sub <*> sub
        , F.bitXor <$> sub <*> sub
        , F.shiftL <$> sub <*> (Lit <$> choose (0, 5))
        , (*) <$> sub <*> sub
        ]
  where
    sub = genWord8Expr (d - 1)

sampleFrame :: DataFrame
sampleFrame =
    fromColumns
        [ ("x", DI.fromList [-10, -1, 0, 1, 3, 7, 12 :: Int])
        , ("y", DI.fromList [4, -3, 0, 2, -5, 7, 1 :: Int])
        , ("b", DI.fromList [True, False, True, True, False, False, True])
        , ("w", DI.fromList [0, 1, 7, 42, 127, 200, 255 :: Word8])
        , ("m", DI.fromList [0x0F, 0xF0, 0xFF, 0x00, 0x55, 0xAA, 0x3C :: Word8])
        ]

propIntSound :: Property
propIntSound =
    forAll (genIntExpr 3) $ \e ->
        let opt = optimizeExpr e
         in evalCol sampleFrame opt === evalCol sampleFrame e
                QC..&&. counterexample "size increased" (eSize opt <= eSize e)

propBoolSound :: Property
propBoolSound =
    forAll (genBoolExpr 3) $ \e ->
        let opt = optimizeExpr e
         in evalCol sampleFrame opt === evalCol sampleFrame e
                QC..&&. counterexample "size increased" (eSize opt <= eSize e)

propWord8Sound :: Property
propWord8Sound =
    forAll (genWord8Expr 3) $ \e ->
        let opt = optimizeExpr e
         in evalCol sampleFrame opt === evalCol sampleFrame e

quickCheckAsHUnit :: String -> Property -> Test
quickCheckAsHUnit lbl prop = TestLabel lbl . TestCase $ do
    res <- quickCheckWithResult stdArgs{maxSuccess = 100, chatty = False} prop
    case res of
        Success{} -> pure ()
        _ -> assertFailure (lbl ++ ": " ++ output res)

ringSimplification :: Test
ringSimplification = TestLabel "exact ring simplification" . TestCase $ do
    let x = Col "x" :: Expr Int
        raw = ((x + Lit 0) * Lit 1) + (x - x) + ((x + x) + (x + x))
        opt = optimizeExpr raw
    assertEqual
        "values preserved"
        (map (* 5) [-10, -1, 0, 1, 3, 7, 12])
        (evalCol sampleFrame opt)
    assertBool "shrunk significantly" (eSize opt <= 4)
    assertBool "proven equivalent" (equivExpr SoundRules raw (5 * x))

shiftStrengthReduction :: Test
shiftStrengthReduction = TestLabel "bidirectional shift/mul strength reduction" . TestCase $ do
    let w = Col "x" :: Expr Word32
        df = fromColumns [("x", DI.fromList [0, 1, 3, 200, 100000 :: Word32])]
        cheapShift =
            defaultOptimizeConfig
                { ocCost = WeightedOps [("*", 5), ("<<", 1)]
                }
        cheapMul =
            defaultOptimizeConfig
                { ocCost = WeightedOps [("<<", 5), ("*", 1)]
                }
        asShift = optimizeExprWith cheapShift (w * 8)
        asMul = optimizeExprWith cheapMul (F.shiftL w 3)
    assertBool "equiv w*8 and w<<3" (equivExpr SoundRules (w * 8) (F.shiftL w 3))
    assertEqual "shift semantics" [0, 8, 24, 1600, 800000] (evalCol df asShift)
    assertEqual "mul semantics" [0, 8, 24, 1600, 800000] (evalCol df asMul)

bitwiseDeMorgan :: Test
bitwiseDeMorgan = TestLabel "bitwise De Morgan and mux identities" . TestCase $ do
    let w = Col "w" :: Expr Word8
        m = Col "m" :: Expr Word8
        deMorganL = F.complement (F.bitAnd w m)
        deMorganR = F.bitOr (F.complement w) (F.complement m)
    assertBool "De Morgan equiv" (equivExpr SoundRules deMorganL deMorganR)
    assertBool
        "double complement"
        (equivExpr SoundRules (F.complement (F.complement w)) w)
    let opt = optimizeExpr (F.bitOr (F.bitAnd w m) (F.bitAnd w (F.complement m)))
    assertEqual
        "mux same-branch values"
        [ a .&. mask .|. (a .&. (255 - mask))
        | (a, mask) <-
            zip
                [0, 1, 7, 42, 127, 200, 255]
                [0x0F, 0xF0, 0xFF, 0x00, 0x55, 0xAA, 0x3C :: Word8]
        ]
        (evalCol sampleFrame opt)

floatIeeeSafety :: Test
floatIeeeSafety = TestLabel "IEEE-754 NaN/Inf safety vs FastMath" . TestCase $ do
    let d = Col "d" :: Expr Double
        nanVal = 0 / 0 :: Double
        infVal = 1 / 0 :: Double
        df = fromColumns [("d", DI.fromList [nanVal, infVal, -0.0, 3.5])]
        soundOpt = optimizeExpr (d * 0.0)
        fastOpt = optimizeExprWith fastMathOptimizeConfig (d * 0.0)
    assertBool
        "SoundRules keeps NaN on d * 0.0"
        (any isNaN (take 1 (evalCol df soundOpt)))
    assertEqual
        "FastMathRules folds d * 0.0 to 0.0"
        [0, 0, 0, 0]
        (evalCol df fastOpt)
    let affine = 2.0 * ((d - 10.0) / 4.0) + 5.0
        fused = optimizeExprWith fastMathOptimizeConfig affine
        dfFinite = fromColumns [("d", DI.fromList [2.0, 10.0, 18.0 :: Double])]
    assertBool
        "affine scaler fused"
        (eSize fused <= 5)
    assertEqual "affine values" [1.0, 5.0, 9.0] (evalCol dfFinite fused)

listFusion :: Test
listFusion = TestLabel "higher-order list fusion" . TestCase $ do
    let xs = Col "xs" :: Expr [Int]
        df = fromColumns [("xs", DI.fromList [[1, -2, 3, 4], [], [-5, 6 :: Int]])]
        mapped = F.listMap (+ 1) (F.listMap (* 2) xs)
        optMap = optimizeExpr mapped
        filtered = F.listFilter (.<. 10) (F.listFilter (.>. 0) xs)
        optFilt = optimizeExpr filtered
        lenMapped = F.listLength (F.listReverse (F.listMap (* 3) xs))
        optLen = optimizeExpr lenMapped
    assertEqual
        "map fusion values"
        [[3, -3, 7, 9], [], [-9, 13]]
        (evalCol df optMap)
    assertBool "map fusion shrunk AST" (eSize optMap < eSize mapped)
    assertEqual "filter fusion values" [[1, 3, 4], [], [6]] (evalCol df optFilt)
    assertBool "filter fusion shrunk AST" (eSize optFilt < eSize filtered)
    assertEqual "length(reverse(map)) == length" [4, 0, 2] (evalCol df optLen)
    assertEqual "length shrunk to 2 nodes" 2 (eSize optLen)

textAndUdfPreservation :: Test
textAndUdfPreservation = TestLabel "text idempotence and opaque UDF preservation" . TestCase $ do
    let s = Col "s" :: Expr T.Text
        df = fromColumns [("s", DI.fromList ["  Hello  ", "WORLD" :: T.Text])]
        tExpr = F.appendText "" (F.strip (F.strip (F.toLower (F.toLower s))))
        tOpt = optimizeExpr tExpr
        x = Col "x" :: Expr Int
        udfExpr = F.lift (\n -> n * n + 1) ((x + Lit 0) * Lit 1)
        udfOpt = optimizeExpr udfExpr
    assertEqual "text values" ["hello", "world"] (evalCol df tOpt)
    assertBool "text shrunk" (eSize tOpt < eSize tExpr)
    assertEqual
        "UDF preserved while inner arg simplified"
        [n * n + 1 | n <- [-10, -1, 0, 1, 3, 7, 12 :: Int]]
        (evalCol sampleFrame udfOpt)
    assertEqual "UDF inner arg simplified to Col x" 2 (eSize udfOpt)
    assertEqual
        "charShape constant fold"
        1
        (eSize (optimizeExpr (F.charShape (Lit "ab12--34"))))
    assertEqual
        "charShape folded value"
        ["a9-9", "a9-9"]
        (evalCol df (optimizeExpr (F.charShape (Lit "ab12--34"))))
    assertEqual
        "letters, removeChars, collapseSpaces constant fold"
        ["abc", "abc"]
        ( evalCol
            df
            ( optimizeExpr
                (F.letters (F.removeChars ".-" (F.collapseSpaces (Lit "a. 1-b\tc"))))
            )
        )

intervalMembershipInt :: Test
intervalMembershipInt = TestLabel "interval membership optimization (Int)" . TestCase $ do
    let p = Col "product" :: Expr Int
        sc = Col "score" :: Expr Double
        vals = [minBound, -100, 0, 1, 2, 5, 10, 15, 20, 25, 30, 50, maxBound :: Int]
        scores = [fromIntegral i | i <- [1 .. length vals]]
        df = fromColumns [("product", DI.fromList vals), ("score", DI.fromList scores)]
        buildInRange =
            foldr
                (\(lo, hi) acc -> ((p .>=. Lit lo) .&&. (p .<=. Lit hi)) .||. acc)
                (Lit False)
        refInRange ranges x = any (\(lo, hi) -> x >= lo && x <= hi) ranges
        -- Multiple overlapping & unsorted intervals
        ranges1 = [(20, 30), (1, 5), (3, 10), (50, 50)]
        e1 = buildInRange ranges1
        opt1 = optimizeExpr e1
        expected1 = map (refInRange ranges1) vals
    assertEqual "opt1 collapses to single UInRanges unary op" 2 (eSize opt1)
    assertEqual "opt1 values match reference" expected1 (evalCol df opt1)
    assertEqual "eager derive matches reference" expected1 (evalCol df e1)
    -- Full solve-style ifThenElse expression
    let solveExpr = ifThenElse e1 (sc .*. Lit 10.0) sc
        optSolve = optimizeExpr solveExpr
        expectedScores =
            zipWith (\m s -> if m then s * 10.0 else s) expected1 scores
    assertEqual "opt solve values" expectedScores (evalCol df optSolve)
    assertEqual "eager solve values" expectedScores (evalCol df solveExpr)
    assertBool "opt solve shrunk significantly" (eSize optSolve < 10)
    -- Empty range -> Lit False
    let eEmpty = (p .>=. Lit 10) .&&. (p .<=. Lit 5)
    assertEqual "empty collapses to Lit False" 1 (eSize (optimizeExpr eEmpty))
    assertEqual
        "empty eager values"
        (replicate (length vals) False)
        (evalCol df eEmpty)
    -- Full cover -> Lit True
    let eFull = (p .<. Lit 10) .||. (p .>=. Lit 10)
    assertEqual "full cover collapses to Lit True" 1 (eSize (optimizeExpr eFull))
    assertEqual
        "full cover eager values"
        (replicate (length vals) True)
        (evalCol df eFull)
    -- Single point -> p == 10 (size 3, stays a comparison)
    let ePoint = (p .>=. Lit 10) .&&. (p .<=. Lit 10)
    assertEqual "point collapses to p == 10" 3 (eSize (optimizeExpr ePoint))
    assertEqual "point values" (map (== 10) vals) (evalCol df (optimizeExpr ePoint))
    -- Negation of range disjunction
    let eNeg = F.not e1
        optNeg = optimizeExpr eNeg
    assertEqual "negated ranges collapses to size 2" 2 (eSize optNeg)
    assertEqual "negated opt values" (map not expected1) (evalCol df optNeg)
    assertEqual "negated eager values" (map not expected1) (evalCol df eNeg)
    -- Discrete adjacent integer merging: [1,5] U [6,10] -> [1,10], and
    let eAdj =
            ((p .>=. Lit 1) .&&. (p .<=. Lit 5)) .||. ((p .>=. Lit 6) .&&. (p .<=. Lit 10))
        ePts = (p .==. Lit 1) .||. (p .==. Lit 2) .||. (p .==. Lit 3)
    assertEqual
        "adjacent int ranges collapse to size 2"
        2
        (eSize (optimizeExpr eAdj))
    assertEqual
        "adjacent int ranges values"
        (map (\v -> v >= 1 && v <= 10) vals)
        (evalCol df (optimizeExpr eAdj))
    assertEqual
        "adjacent int points collapse to size 2"
        2
        (eSize (optimizeExpr ePts))
    assertEqual
        "adjacent int points values"
        (map (\v -> v >= 1 && v <= 3) vals)
        (evalCol df (optimizeExpr ePts))
    -- Unbounded endpoints inside >=3-interval binary search (exercises NegInf &
    let eUnbounded =
            (p .<. Lit (-10))
                .||. ((p .>=. Lit 0) .&&. (p .<=. Lit 5))
                .||. ((p .>=. Lit 15) .&&. (p .<=. Lit 20))
                .||. (p .>. Lit 30)
        refUnbounded v = v < (-10) || (v >= 0 && v <= 5) || (v >= 15 && v <= 20) || v > 30
    assertEqual
        "unbounded 4-interval opt"
        (map refUnbounded vals)
        (evalCol df (optimizeExpr eUnbounded))
    assertEqual
        "unbounded 4-interval eager"
        (map refUnbounded vals)
        (evalCol df eUnbounded)
    -- E-graph composition: constant folding feeds into interval merging
    let eComposed =
            ((p .>=. (Lit 1 + Lit 2)) .&&. (p .<=. (Lit 3 * Lit 4)))
                .||. (p .==. (Lit 5 + Lit 5))
        optComposed = optimizeExpr eComposed
    assertEqual
        "constant folding + interval merge collapses to size 2"
        2
        (eSize optComposed)
    assertEqual
        "composed values"
        (map (\v -> v >= 3 && v <= 12) vals)
        (evalCol df optComposed)
    -- Empty DataFrame (0 rows) and nested ifThenElse (narrowed envRows)
    let emptyDf =
            fromColumns
                [ ("product", DI.fromList ([] :: [Int]))
                , ("score", DI.fromList ([] :: [Double]))
                ]
    assertEqual "empty dataframe eager" ([] :: [Bool]) (evalCol emptyDf e1)
    assertEqual "empty dataframe opt" ([] :: [Bool]) (evalCol emptyDf opt1)
    let nestedIf =
            ifThenElse
                (p .>. Lit 0)
                (ifThenElse e1 (sc .*. Lit 10.0) sc)
                (Lit 0.0)
        refNested v s = if v > 0 then (if refInRange ranges1 v then s * 10.0 else s) else 0.0
    assertEqual
        "nested ifThenElse eager"
        (zipWith refNested vals scores)
        (evalCol df nestedIf)
    assertEqual
        "nested ifThenElse opt"
        (zipWith refNested vals scores)
        (evalCol df (optimizeExpr nestedIf))
    -- Mixed-column predicates must not collapse across columns
    let x = Col "x" :: Expr Int
        y = Col "y" :: Expr Int
        eMixed =
            ((x .>=. Lit 0) .&&. (x .<=. Lit 5)) .||. ((y .>=. Lit 0) .&&. (y .<=. Lit 5))
        refMixed =
            zipWith
                (\vx vy -> (vx >= 0 && vx <= 5) || (vy >= 0 && vy <= 5))
                [-10, -1, 0, 1, 3, 7, 12 :: Int]
                [4, -3, 0, 2, -5, 7, 1 :: Int]
    assertEqual
        "mixed-column opt values"
        refMixed
        (evalCol sampleFrame (optimizeExpr eMixed))
    assertEqual "mixed-column eager values" refMixed (evalCol sampleFrame eMixed)
    -- Bool equality disjunction must not produce spurious intervals
    let b = Col "b" :: Expr Bool
        eBoolDisj = (b .==. Lit True) .||. (b .==. Lit False)
    assertEqual
        "bool disjunction values"
        (replicate 7 True)
        (evalCol sampleFrame (optimizeExpr eBoolDisj))
    assertEqual
        "bool disjunction eager"
        (replicate 7 True)
        (evalCol sampleFrame eBoolDisj)

intervalMembershipOrdTypes :: Test
intervalMembershipOrdTypes = TestLabel "interval membership across Ord types (Double, Text)" . TestCase $ do
    -- Double with NaN, -0.0, +0.0, -Inf, +Inf
    let d = Col "d" :: Expr Double
        nan = 0.0 / 0.0 :: Double
        inf = 1.0 / 0.0 :: Double
        dVals = [nan, -inf, -5.0, -0.0, 0.0, 1.5, 3.0, 5.0, 10.0, inf]
        dfD = fromColumns [("d", DI.fromList dVals)]
        dRanges =
            ((d .>=. Lit (-1.0)) .&&. (d .<=. Lit 2.0))
                .||. ((d .>. Lit 4.0) .&&. (d .<. Lit 10.0))
        optD = optimizeExpr dRanges
        refD x = (x >= (-1.0) && x <= 2.0) || (x > 4.0 && x < 10.0)
    assertEqual "Double ranges collapse to size 2" 2 (eSize optD)
    assertEqual "Double opt values (NaN safe)" (map refD dVals) (evalCol dfD optD)
    assertEqual
        "Double eager values (NaN safe)"
        (map refD dVals)
        (evalCol dfD dRanges)
    -- Double cover: (d < 5.0 || d >= 3.0) must STILL be False on NaN!
    let dCover = (d .<. Lit 5.0) .||. (d .>=. Lit 3.0)
        optDCover = optimizeExpr dCover
        refDCover x = x < 5.0 || x >= 3.0
    assertEqual
        "Double cover opt preserves NaN -> False"
        (map refDCover dVals)
        (evalCol dfD optDCover)
    assertEqual
        "Double cover eager preserves NaN -> False"
        (map refDCover dVals)
        (evalCol dfD dCover)
    -- Double /= with NaN must remain True on NaN
    let dNeq = (d ./=. Lit 5.0) .&&. (d ./=. Lit 10.0)
        refDNeq x = x /= 5.0 && x /= 10.0
    assertEqual
        "Double /= opt preserves NaN -> True"
        (map refDNeq dVals)
        (evalCol dfD (optimizeExpr dNeq))
    assertEqual
        "Double /= eager preserves NaN -> True"
        (map refDNeq dVals)
        (evalCol dfD dNeq)
    -- Open vs closed touching/gap boundary precision on Double
    let dGap = (d .<. Lit 3.0) .||. (d .>. Lit 3.0)
        refDGap x = x < 3.0 || x > 3.0
    assertEqual
        "Double open gap at 3.0 opt"
        (map refDGap dVals)
        (evalCol dfD (optimizeExpr dGap))
    assertEqual
        "Double open gap at 3.0 eager"
        (map refDGap dVals)
        (evalCol dfD dGap)
    -- Float with NaN
    let f = Col "f" :: Expr Float
        fnan = 0.0 / 0.0 :: Float
        fVals = [fnan, -2.0, 0.0, 1.5, 5.0, 10.0 :: Float]
        dfF = fromColumns [("f", DI.fromList fVals)]
        fExpr = ((f .>=. Lit 0.0) .&&. (f .<=. Lit 2.0)) .||. (f .>. Lit 6.0)
        refF x = (x >= 0.0 && x <= 2.0) || x > 6.0
    assertEqual
        "Float opt values (NaN safe)"
        (map refF fVals)
        (evalCol dfF (optimizeExpr fExpr))
    assertEqual "Float eager values (NaN safe)" (map refF fVals) (evalCol dfF fExpr)
    -- Int64 and Word8
    let i64 = Col "i64" :: Expr Int64
        i64Vals = [-10, 0, 5, 10, 20, 100 :: Int64]
        dfI64 = fromColumns [("i64", DI.fromList i64Vals)]
        i64Expr = ((i64 .>=. Lit 0) .&&. (i64 .<=. Lit 5)) .||. (i64 .==. Lit 20)
        refI64 x = (x >= 0 && x <= 5) || x == 20
    assertEqual
        "Int64 opt values"
        (map refI64 i64Vals)
        (evalCol dfI64 (optimizeExpr i64Expr))
    assertEqual "Int64 eager values" (map refI64 i64Vals) (evalCol dfI64 i64Expr)
    let w = Col "w" :: Expr Word8
        wExpr =
            ((w .>=. Lit 1) .&&. (w .<=. Lit 10))
                .||. ((w .>=. Lit 100) .&&. (w .<=. Lit 200))
        refW x = (x >= 1 && x <= 10) || (x >= 100 && x <= 200)
        wVals = [0, 1, 7, 42, 127, 200, 255 :: Word8]
    assertEqual
        "Word8 opt values"
        (map refW wVals)
        (evalCol sampleFrame (optimizeExpr wExpr))
    assertEqual "Word8 eager values" (map refW wVals) (evalCol sampleFrame wExpr)
    -- Day (eager Ord path without IntervalVal)
    let day = Col "day" :: Expr Day
        d1 = fromGregorian 2025 1 1
        d2 = fromGregorian 2025 6 1
        d3 = fromGregorian 2025 12 31
        dayVals =
            [ fromGregorian 2024 12 31
            , d1
            , fromGregorian 2025 3 15
            , d2
            , d3
            , fromGregorian 2026 1 1
            ]
        dfDay = fromColumns [("day", DI.fromList dayVals)]
        dayExpr = ((day .>=. Lit d1) .&&. (day .<=. Lit d2)) .||. (day .==. Lit d3)
        refDay x = (x >= d1 && x <= d2) || x == d3
    assertEqual "Day eager values" (map refDay dayVals) (evalCol dfDay dayExpr)
    -- Text ranges
    let s = Col "s" :: Expr T.Text
        sVals = ["a", "b", "c", "d", "e", "m", "z" :: T.Text]
        dfS = fromColumns [("s", DI.fromList sVals)]
        sExpr =
            ((s .>=. Lit "b") .&&. (s .<=. Lit "d"))
                .||. (s .==. Lit "z")
        optS = optimizeExpr sExpr
        refS x = (x >= "b" && x <= "d") || x == "z"
    assertEqual "Text ranges collapse to size 2" 2 (eSize optS)
    assertEqual "Text opt values" (map refS sVals) (evalCol dfS optS)
    assertEqual "Text eager values" (map refS sVals) (evalCol dfS sExpr)

propIntervalSound :: Property
propIntervalSound =
    forAll (resize 8 $ listOf ((,) <$> choose (-15, 15) <*> choose (-15, 15))) $ \ranges ->
        let x = Col "x" :: Expr Int
            expr =
                foldr
                    (\(lo, hi) acc -> ((x .>=. Lit lo) .&&. (x .<=. Lit hi)) .||. acc)
                    (Lit False)
                    ranges
            opt = optimizeExpr expr
            expected =
                [ any (\(lo, hi) -> v >= lo && v <= hi) ranges
                | v <- [-10, -1, 0, 1, 3, 7, 12 :: Int]
                ]
         in evalCol sampleFrame opt === expected
                QC..&&. evalCol sampleFrame expr === expected
                QC..&&. counterexample ("eSize=" ++ show (eSize opt)) (eSize opt <= 3)

tests :: [Test]
tests =
    [ quickCheckAsHUnit "QuickCheck Int SoundRules" propIntSound
    , quickCheckAsHUnit "QuickCheck Bool SoundRules" propBoolSound
    , quickCheckAsHUnit "QuickCheck Word8 SoundRules" propWord8Sound
    , quickCheckAsHUnit "QuickCheck Interval SoundRules" propIntervalSound
    , ringSimplification
    , shiftStrengthReduction
    , bitwiseDeMorgan
    , floatIeeeSafety
    , listFusion
    , textAndUdfPreservation
    , intervalMembershipInt
    , intervalMembershipOrdTypes
    ]
