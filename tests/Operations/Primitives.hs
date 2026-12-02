{-# LANGUAGE BinaryLiterals #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | The bit, text, date, and list primitives that program search draws on.
module Operations.Primitives (tests) where

import Data.Maybe (isJust)
import qualified Data.Text as T
import Data.Word (Word8)

import qualified DataFrame as D
import DataFrame.Expr.Serialize (decodeExprAt, encodeExpr)
import DataFrame.Expression.Operators (ifThenElse, (.==.), (.>.))
import DataFrame.Functions ((.=>.))
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable)
import DataFrame.Internal.Expression (
    Expr (..),
    MatchBoundary (..),
    Occurrence (..),
    prettyPrint,
    structuralKey,
 )

import Test.HUnit

frame :: D.DataFrame
frame =
    D.fromColumns
        [ ("w", D.fromList [0b101100, 0b001100, 0b100000, 0 :: Word8])
        ,
            ( "t"
            , D.fromList ["Ada Lovelace", "alice@example.com", "a   b ", "age=27" :: T.Text]
            )
        , ("d", D.fromList ["2026-11-15", "1999-01-02", "nope", "" :: T.Text])
        , ("xs", D.fromList [[1, -2, 3, 1], [], [-4, 6], [7 :: Int]])
        , ("ts", D.fromList [["b", "a"], [], ["z"], ["c", "d" :: T.Text]])
        , ("p", D.fromList [True, True, False, False])
        , ("q", D.fromList [True, False, True, False])
        ]

w :: Expr Word8
w = Col "w"

t, d :: Expr T.Text
t = Col "t"
d = Col "d"

xs :: Expr [Int]
xs = Col "xs"

ts :: Expr [T.Text]
ts = Col "ts"

rows :: (Columnable r, Eq r, Show r) => String -> [r] -> Expr r -> Test
rows label want e =
    TestLabel label . TestCase $ do
        assertEqual label want (D.columnAsList e (D.derive "out" e frame))
        assertBool (label ++ ": has a structural key") (isJust (structuralKey e))
        case encodeExpr e >>= decodeExprAt of
            Left err -> assertFailure (label ++ ": wire roundtrip failed: " ++ err)
            Right e' ->
                assertEqual
                    (label ++ ": wire roundtrip agrees")
                    want
                    (D.columnAsList e' (D.derive "out" e' frame))

tests :: [Test]
tests =
    [ rows "clear lowest set bit" [0b101000, 0b001000, 0, 0] (F.bitAnd w (w - 1))
    , rows
        "isolate lowest set bit"
        [0b100, 0b100, 0b100000, 0]
        (F.bitAnd w (negate w))
    , rows "or" [0b101101, 0b001101, 0b100001, 1] (F.bitOr w 1)
    , rows "xor" [0b101101, 0b001101, 0b100001, 1] (F.bitXor w 1)
    , rows "complement" [0b11010011, 0b11110011, 0b11011111, 0xFF] (F.complement w)
    , rows
        "shift left wraps at the width"
        [0b01100000, 0b01100000, 0, 0]
        (F.shiftL w 3)
    , rows "shift right" [0b1011, 0b11, 0b1000, 0] (F.shiftR w 2)
    , TestLabel "bit operators print as symbols" . TestCase $
        assertEqual "pretty" "w & (w - 1)" (prettyPrint (F.bitAnd w (w - 1)))
    , rows "substring" ["Ada", "ali", "a  ", "age"] (F.substring 0 3 t)
    , rows "substring clamps to the text" ["", "", "", ""] (F.substring 40 50 t)
    , rows
        "text before the first space"
        ["Ada", "alice@example.com", "a", "age=27"]
        (F.substring 0 (F.positionOf First " " BeforeMatch t) t)
    , rows
        "text after the first at sign"
        ["", "example.com", "", ""]
        (F.substring (F.positionOf First "@" AfterMatch t) (F.textLength t) t)
    , rows
        "position of the last match"
        [3, 13, 5, 6]
        (F.positionOf Last "[ .]" BeforeMatch t)
    , rows
        "position of a numbered match"
        [12, 17, 2, 6]
        (F.positionOf (Nth 1) "[ .]" BeforeMatch t)
    , rows
        "concatenation"
        ["<Ada Lovelace>", "<alice@example.com>", "<a   b >", "<age=27>"]
        (F.concatText ["<", t, ">"])
    , rows
        "lower"
        ["ada lovelace", "alice@example.com", "a   b ", "age=27"]
        (F.toLower t)
    , rows
        "upper"
        ["ADA LOVELACE", "ALICE@EXAMPLE.COM", "A   B ", "AGE=27"]
        (F.toUpper t)
    , rows
        "title"
        ["Ada Lovelace", "Alice@example.com", "A   B ", "Age=27"]
        (F.toTitle t)
    , rows
        "strip"
        ["Ada Lovelace", "alice@example.com", "a   b", "age=27"]
        (F.strip t)
    , rows
        "collapse spaces"
        ["Ada Lovelace", "alice@example.com", "a b ", "age=27"]
        (F.collapseSpaces t)
    , rows "digits" ["", "", "", "27"] (F.digits t)
    , rows "split index" ["", "", "", "27"] (F.splitIndex "=" 1 t)
    , rows
        "readIntOr returns fallback when unparseable"
        [0, 0, 0, 27]
        (F.readIntOr 0 (F.splitIndex "=" 1 t))
    , rows
        "readIntMaybe distinguishes Nothing from zero"
        [Nothing, Nothing, Nothing, Just 27]
        (F.readIntMaybe (F.splitIndex "=" 1 t))
    , rows
        "reformat a date, unchanged when it is not one"
        ["11/15/2026", "01/02/1999", "nope", ""]
        (F.reformatDate "%Y-%m-%d" "%m/%d/%Y" d)
    , rows "list sum" [3, 0, 2, 7] (F.listSum xs)
    , rows
        "list maximumOr uses fallback on empty list"
        [3, 0, 6, 7]
        (F.listMaximumOr 0 xs)
    , rows
        "list maximumMaybe works on non-numeric Ord types"
        [Just "b", Nothing, Just "z", Just "d"]
        (F.listMaximumMaybe ts)
    , rows "list reverse" [[1, 3, -2, 1], [], [6, -4], [7]] (F.listReverse xs)
    , rows "list nub" [[1, -2, 3], [], [-4, 6], [7]] (F.listNub xs)
    , rows "list length" [4, 0, 2, 1] (F.listLength xs)
    , rows "filter positives" [[1, 3, 1], [], [6], [7]] (F.listFilter (.>. 0) xs)
    , rows
        "square each"
        [[1, 4, 9, 1], [], [16, 36], [49]]
        (F.listMap (\x -> x * x) xs)
    , rows "count positives" [3, 0, 1, 1] (F.listCount (.>. 0) xs)
    , rows
        "sum the even elements"
        [-2, 0, 2, 0]
        (F.listFold (\acc x -> ifThenElse (F.mod x 2 .==. 0) (acc + x) acc) 0 xs)
    , rows "implication" [True, False, True, True] (Col "p" .=>. Col "q")
    , rows
        "char shape"
        (replicate 4 "a9.a+a@a.a")
        (F.charShape (Lit ("ab12.cd+tag@x.yz" :: T.Text)))
    , rows "letters" (replicate 4 "abcd") (F.letters (Lit ("ab12.cd" :: T.Text)))
    , rows
        "remove characters"
        (replicate 4 "abc+d")
        (F.removeChars "._" (Lit ("a.b_c+d" :: T.Text)))
    , TestLabel "a lambda prints as a program" . TestCase $
        assertEqual
            "pretty"
            "filter (\\x0 -> x0 .>. 0) xs"
            (prettyPrint (F.listFilter (.>. 0) xs))
    ]
