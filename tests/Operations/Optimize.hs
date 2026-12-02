{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Tests for hegg-based equality saturation (DataFrame.Expression.Optimize).
module Operations.Optimize (tests) where

import Data.Bits ((.&.), (.|.))
import qualified Data.Text as T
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

tests :: [Test]
tests =
    [ quickCheckAsHUnit "QuickCheck Int SoundRules" propIntSound
    , quickCheckAsHUnit "QuickCheck Bool SoundRules" propBoolSound
    , quickCheckAsHUnit "QuickCheck Word8 SoundRules" propWord8Sound
    , ringSimplification
    , shiftStrengthReduction
    , bitwiseDeMorgan
    , floatIeeeSafety
    , listFusion
    , textAndUdfPreservation
    ]
