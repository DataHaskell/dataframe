{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Internal representation of composable synthesis grammars and grammar rules.
module DataFrame.Synthesis.Internal.Grammar (
    ConstantConfig (..),
    defaultConstantConfig,
    exactConstantConfig,
    noConstantDiscovery,
    SeedContext (..),
    OpName (..),
    Weight (..),
    Commutativity (..),
    GrammarRule (..),
    grammarRuleName,
    Grammar (..),
    onlyOps,
    withoutConstants,
    withConstants,
    withConstantConfig,
    withWeights,
    autoGrammar,
    symbolicRegression,
    arithmetic,
    floating,
    integerDivision,
    boolean,
    comparisons,
    conditionals,
    minMax,
    bitvector,
    strings,
    shapes,
    emails,
    dates,
    lists,
) where

import Data.Bits (Bits (..), FiniteBits (..))
import Data.Int (Int16, Int32, Int64, Int8)
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (fromMaybe, isJust)
import Data.Proxy (Proxy (..))
import Data.String (IsString (..))
import qualified Data.Text as T
import Data.Type.Equality (testEquality, (:~:) (Refl))
import qualified Data.Vector as V
import qualified Data.Vector.Unboxed as VU
import Data.Word (Word16, Word32, Word64, Word8)
import Type.Reflection (SomeTypeRep (..), TypeRep, typeRep)

import DataFrame.Expression.Operators (
    (.&&.),
    (./=.),
    (.<.),
    (.<=.),
    (.==.),
    (.>.),
    (.>=.),
    (.||.),
 )
import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (Columnable, hasElemType, toVector)
import DataFrame.Internal.DataFrame (DataFrame, getColumn)
import DataFrame.Internal.Expression (
    Expr (..),
    MatchBoundary (..),
    Occurrence (..),
    SomeExpr (..),
 )
import DataFrame.Internal.Expression.Reflect (
    floatingDict,
 )
import DataFrame.Synthesis.Engine.Constants (
    mineDateFormats,
    mineDelimiters,
    mineTextLiterals,
    mineThresholds,
 )
import DataFrame.Synthesis.Internal.Spec (
    Requirement (..),
    Spec (..),
    specInputNames,
 )

-- | Configuration for numerical and discrete constant discovery.
data ConstantConfig = ConstantConfig
    { cdFitLinear :: !Bool
    -- ^ Closed-form affine + sparse QR multi-basis combinations.
    , cdMaxLinearTerms :: !Int
    -- ^ Maximum basis terms in a sparse linear combination (default 3).
    , cdFitNonlinear :: !Bool
    -- ^ Dual-AD Levenberg-Marquardt on nonlinear templates (default True).
    , cdMaxNonlinearParams :: !Int
    -- ^ Maximum interior parameters in nonlinear templates (default 3).
    , cdSnapTolerance :: !Double
    -- ^ Relative tolerance for snapping floats to ints/rationals (1e-8).
    , cdMineDiscrete :: !Bool
    -- ^ Mine string delimiters, glue tokens, date formats, and thresholds.
    }
    deriving (Eq, Show)

-- | Full constant discovery enabled (default for numeric and string grammars).
defaultConstantConfig :: ConstantConfig
defaultConstantConfig =
    ConstantConfig
        { cdFitLinear = True
        , cdMaxLinearTerms = 3
        , cdFitNonlinear = True
        , cdMaxNonlinearParams = 3
        , cdSnapTolerance = 1e-8
        , cdMineDiscrete = True
        }

-- | Linear/integer projection and discrete mining without nonlinear float LM.
exactConstantConfig :: ConstantConfig
exactConstantConfig =
    defaultConstantConfig
        { cdFitNonlinear = False
        }

-- | Disable all learned/mined constant synthesis beyond explicit literals.
noConstantDiscovery :: ConstantConfig
noConstantDiscovery =
    ConstantConfig
        { cdFitLinear = False
        , cdMaxLinearTerms = 0
        , cdFitNonlinear = False
        , cdMaxNonlinearParams = 0
        , cdSnapTolerance = 0
        , cdMineDiscrete = False
        }

-- | Dataset context supplied to 'PSeeded' productions before enumeration.
data SeedContext = SeedContext
    { sctxFrame :: !DataFrame
    , sctxInputCols :: ![T.Text]
    , sctxInputTexts :: ![[T.Text]]
    , sctxFlatInputTexts :: ![T.Text]
    , sctxTextOutputs :: ![T.Text]
    , sctxDoubleCols :: ![(T.Text, VU.Vector Double)]
    , sctxDoubleTarget :: !(Maybe (VU.Vector Double))
    }

-- | Display and filter name of a grammar rule.
newtype OpName = OpName {unOpName :: T.Text}
    deriving (Eq, Ord, Show, IsString)

-- | Complexity weight charged when a rule is used during search.
newtype Weight = Weight {unWeight :: Int}
    deriving (Eq, Ord, Show, Num, Enum, Real, Integral)

-- | Whether a binary operator commutes (used to prune symmetric pairs).
data Commutativity
    = Commutative
    | NonCommutative
    deriving (Eq, Ord, Show, Enum, Bounded)

-- | A typed rule in a synthesis 'Grammar'.
data GrammarRule where
    -- | A fixed leaf expression (literal, column, or pre-built subexpression).
    LeafRule ::
        (Columnable a) =>
        !OpName ->
        !Weight ->
        !(Expr a) ->
        GrammarRule
    -- | A unary operator rule @Expr a -> Expr b@.
    UnaryRule ::
        (Columnable a, Columnable b) =>
        !OpName ->
        !Weight ->
        !(Expr a -> Expr b) ->
        GrammarRule
    -- | A binary operator rule @Expr a -> Expr b -> Expr c@.
    BinaryRule ::
        (Columnable a, Columnable b, Columnable c) =>
        !OpName ->
        !Weight ->
        !Commutativity ->
        !(Expr a -> Expr b -> Expr c) ->
        GrammarRule
    -- | A ternary operator rule @Expr a -> Expr b -> Expr c -> Expr d@.
    TernaryRule ::
        (Columnable a, Columnable b, Columnable c, Columnable d) =>
        !OpName ->
        !Weight ->
        !(Expr a -> Expr b -> Expr c -> Expr d) ->
        GrammarRule
    -- | A conditional @if-then-else@ branch returning values of type @a@.
    ConditionalRule ::
        (Columnable a) =>
        !Weight ->
        !(Proxy a) ->
        GrammarRule
    -- | Higher-order list combinator (@listMap@, @listFilter@, @listCount@).
    ListCombinatorRule ::
        (Columnable a, Columnable b, Columnable d) =>
        !OpName ->
        !Weight ->
        !((Expr a -> Expr b) -> Expr [a] -> Expr d) ->
        GrammarRule
    -- | Dataset-dependent rules synthesized from a 'SeedContext' before search.
    DataSeededRule ::
        !OpName ->
        !(SeedContext -> [GrammarRule]) ->
        GrammarRule

-- | Name of a grammar rule for filtering and cost weighting.
grammarRuleName :: GrammarRule -> OpName
grammarRuleName r = case r of
    LeafRule n _ _ -> n
    UnaryRule n _ _ -> n
    BinaryRule n _ _ _ -> n
    TernaryRule n _ _ -> n
    ConditionalRule _ _ -> "if"
    ListCombinatorRule n _ _ -> n
    DataSeededRule n _ -> n

-- | Composable grammar of typed operators, seed literals, and constant config.
data Grammar = Grammar
    { gRules :: [GrammarRule]
    , gConstants :: [SomeExpr]
    , gConstantConfig :: !ConstantConfig
    }

instance Semigroup Grammar where
    g1 <> g2 =
        Grammar
            { gRules = dedupGrammarRules (gRules g1 ++ gRules g2)
            , gConstants = dedupSomeExprs (gConstants g1 ++ gConstants g2)
            , gConstantConfig = mergeConstCfg (gConstantConfig g1) (gConstantConfig g2)
            }
      where
        mergeConstCfg c1 c2 =
            ConstantConfig
                { cdFitLinear = cdFitLinear c1 || cdFitLinear c2
                , cdMaxLinearTerms = max (cdMaxLinearTerms c1) (cdMaxLinearTerms c2)
                , cdFitNonlinear = cdFitNonlinear c1 || cdFitNonlinear c2
                , cdMaxNonlinearParams =
                    max (cdMaxNonlinearParams c1) (cdMaxNonlinearParams c2)
                , cdSnapTolerance = max (cdSnapTolerance c1) (cdSnapTolerance c2)
                , cdMineDiscrete = cdMineDiscrete c1 || cdMineDiscrete c2
                }

dedupGrammarRules :: [GrammarRule] -> [GrammarRule]
dedupGrammarRules = L.nubBy (\a b -> ruleKey a == ruleKey b)
  where
    ruleKey :: GrammarRule -> (Int, OpName, [SomeTypeRep], String)
    ruleKey r = case r of
        LeafRule n _ (e :: Expr a) ->
            (0, n, [SomeTypeRep (typeRep @a)], show e)
        UnaryRule n _ (_ :: Expr a -> Expr b) ->
            (1, n, [SomeTypeRep (typeRep @a), SomeTypeRep (typeRep @b)], "")
        BinaryRule n _ _ (_ :: Expr a -> Expr b -> Expr c) ->
            ( 2
            , n
            , [SomeTypeRep (typeRep @a), SomeTypeRep (typeRep @b), SomeTypeRep (typeRep @c)]
            , ""
            )
        TernaryRule n _ (_ :: Expr a -> Expr b -> Expr c -> Expr d) ->
            ( 3
            , n
            ,
                [ SomeTypeRep (typeRep @a)
                , SomeTypeRep (typeRep @b)
                , SomeTypeRep (typeRep @c)
                , SomeTypeRep (typeRep @d)
                ]
            , ""
            )
        ConditionalRule _ (_ :: Proxy a) ->
            (4, "if", [SomeTypeRep (typeRep @a)], "")
        ListCombinatorRule n _ (_ :: (Expr a -> Expr b) -> Expr [a] -> Expr d) ->
            ( 5
            , n
            , [SomeTypeRep (typeRep @a), SomeTypeRep (typeRep @b), SomeTypeRep (typeRep @d)]
            , ""
            )
        DataSeededRule n _ ->
            (6, n, [], "")

instance Monoid Grammar where
    mempty = Grammar [] [] noConstantDiscovery

dedupSomeExprs :: [SomeExpr] -> [SomeExpr]
dedupSomeExprs =
    L.nubBy
        ( \(SomeExpr (a :: Expr x)) (SomeExpr (b :: Expr y)) ->
            SomeTypeRep (typeRep @x) == SomeTypeRep (typeRep @y) && show a == show b
        )

-- | Keep only rules whose names are in the given list.
onlyOps :: [OpName] -> Grammar -> Grammar
onlyOps allowed g =
    let keepConsts = "constants" `elem` allowed || "no_constants" `notElem` allowed
        filtered =
            [ r
            | r <- gRules g
            , grammarRuleName r `elem` allowed
            ]
     in g
            { gRules = filtered
            , gConstants = if keepConsts then gConstants g else []
            }

-- | Strip all seed constants and disable automatic constant discovery.
withoutConstants :: Grammar -> Grammar
withoutConstants g =
    g
        { gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- | Add explicit typed constant literals to a grammar.
withConstants :: (Columnable a) => [a] -> Grammar -> Grammar
withConstants xs g =
    g
        { gConstants = dedupSomeExprs (gConstants g ++ map (SomeExpr . Lit) xs)
        }

-- | Override the constant-discovery configuration of a grammar.
withConstantConfig :: ConstantConfig -> Grammar -> Grammar
withConstantConfig cc g = g{gConstantConfig = cc}

-- | Adjust operator base weights in a grammar.
withWeights :: [(OpName, Weight)] -> Grammar -> Grammar
withWeights ws g =
    let wMap = M.fromList ws
        reweight r = case r of
            LeafRule n c e -> LeafRule n (M.findWithDefault c n wMap) e
            UnaryRule n c f -> UnaryRule n (M.findWithDefault c n wMap) f
            BinaryRule n c comm f ->
                BinaryRule n (M.findWithDefault c n wMap) comm f
            TernaryRule n c f -> TernaryRule n (M.findWithDefault c n wMap) f
            ConditionalRule c prx ->
                ConditionalRule (M.findWithDefault c "if" wMap) prx
            ListCombinatorRule n c f ->
                ListCombinatorRule n (M.findWithDefault c n wMap) f
            DataSeededRule n mk -> DataSeededRule n (map reweight . mk)
     in g{gRules = map reweight (gRules g)}

-- | Ring arithmetic: +, -, *, negate, abs, and small seed constants.
arithmetic :: forall a. (Columnable a, Num a) => Grammar
arithmetic =
    Grammar
        { gRules =
            [ BinaryRule "+" (Weight 1) Commutative ((+) @(Expr a))
            , BinaryRule "-" (Weight 1) NonCommutative ((-) @(Expr a))
            , BinaryRule "*" (Weight 1) Commutative ((*) @(Expr a))
            , UnaryRule "negate" (Weight 1) (negate @(Expr a))
            , UnaryRule "abs" (Weight 1) (abs @(Expr a))
            ]
        , gConstants = baseConsts
        , gConstantConfig =
            if isJust (floatingDict @a)
                then defaultConstantConfig
                else exactConstantConfig
        }
  where
    baseConsts =
        if isUnsignedType (SomeTypeRep (typeRep @a))
            then [SomeExpr (Lit (0 :: a)), SomeExpr (Lit (1 :: a)), SomeExpr (Lit (2 :: a))]
            else
                [ SomeExpr (Lit (0 :: a))
                , SomeExpr (Lit (1 :: a))
                , SomeExpr (Lit (2 :: a))
                , SomeExpr (Lit (negate 1 :: a))
                ]

isUnsignedType :: SomeTypeRep -> Bool
isUnsignedType tr =
    tr
        `elem` [ SomeTypeRep (typeRep @Word)
               , SomeTypeRep (typeRep @Word8)
               , SomeTypeRep (typeRep @Word16)
               , SomeTypeRep (typeRep @Word32)
               , SomeTypeRep (typeRep @Word64)
               ]

-- | Division and elementary transcendental functions at floating-point types.
floating :: forall a. (Columnable a, Floating a) => Grammar
floating =
    Grammar
        { gRules =
            [ BinaryRule "/" (Weight 1) NonCommutative ((/) @(Expr a))
            , UnaryRule "exp" (Weight 2) (exp @(Expr a))
            , UnaryRule "log" (Weight 2) (log @(Expr a))
            , UnaryRule "sqrt" (Weight 2) (sqrt @(Expr a))
            , UnaryRule "sin" (Weight 2) (sin @(Expr a))
            , UnaryRule "cos" (Weight 2) (cos @(Expr a))
            ]
        , gConstants = [SomeExpr (Lit (1.0 :: a)), SomeExpr (Lit (2.0 :: a))]
        , gConstantConfig = defaultConstantConfig
        }

-- | Preset grammar for symbolic regression and continuous formula discovery.
symbolicRegression :: Grammar
symbolicRegression =
    arithmetic @Double
        <> floating @Double
        <> comparisons @Double
        <> conditionals @Double
        <> Grammar
            { gRules = [DataSeededRule "thresholds" seededThresholds]
            , gConstants = []
            , gConstantConfig = defaultConstantConfig
            }
  where
    seededThresholds ctx = case sctxDoubleTarget ctx of
        Nothing -> []
        Just tgt ->
            let ts =
                    L.nub $
                        concat
                            [ mineThresholds xVec tgt
                            | (_, xVec) <- sctxDoubleCols ctx
                            ]
             in [LeafRule "threshold" (Weight 1) (Lit t) | t <- take 8 ts]

-- | Exact integer division and remainder.
integerDivision :: forall a. (Columnable a, Integral a) => Grammar
integerDivision =
    Grammar
        { gRules =
            [ BinaryRule "div" (Weight 2) NonCommutative (F.div @a)
            , BinaryRule "mod" (Weight 2) NonCommutative (F.mod @a)
            ]
        , gConstants = [SomeExpr (Lit (2 :: a)), SomeExpr (Lit (10 :: a))]
        , gConstantConfig = noConstantDiscovery
        }

-- | Boolean connectives and truth constants.
boolean :: Grammar
boolean =
    Grammar
        { gRules =
            [ BinaryRule "&&" (Weight 1) Commutative (.&&.)
            , BinaryRule "||" (Weight 1) Commutative (.||.)
            , UnaryRule "not" (Weight 1) F.not
            , BinaryRule "/=" (Weight 1) Commutative ((./=.) @Bool)
            ]
        , gConstants = [SomeExpr (Lit True), SomeExpr (Lit False)]
        , gConstantConfig = noConstantDiscovery
        }

-- | Equality and ordering predicates on type @a@.
comparisons :: forall a. (Columnable a, Ord a) => Grammar
comparisons =
    Grammar
        { gRules =
            [ BinaryRule "==" (Weight 1) Commutative ((.==.) @a)
            , BinaryRule "/=" (Weight 1) Commutative ((./=.) @a)
            , BinaryRule "<" (Weight 1) NonCommutative ((.<.) @a)
            , BinaryRule "<=" (Weight 1) NonCommutative ((.<=.) @a)
            , BinaryRule ">" (Weight 1) NonCommutative ((.>.) @a)
            , BinaryRule ">=" (Weight 1) NonCommutative ((.>=.) @a)
            ]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- | Conditional branching @If@ at result type @a@.
conditionals :: forall a. (Columnable a) => Grammar
conditionals =
    Grammar
        { gRules = [ConditionalRule (Weight 1) (Proxy @a)]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- | Pointwise minimum and maximum at type @a@.
minMax :: forall a. (Columnable a, Ord a) => Grammar
minMax =
    Grammar
        { gRules =
            [ BinaryRule "min" (Weight 1) Commutative (F.min @a)
            , BinaryRule "max" (Weight 1) Commutative (F.max @a)
            ]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- | Fixed-width bitwise logic, shifts, wrapping arithmetic, and byte masks.
bitvector :: forall w. (Columnable w, Bits w, Integral w) => Grammar
bitvector =
    Grammar
        { gRules =
            [ BinaryRule "&" (Weight 1) Commutative (F.bitAnd @w)
            , BinaryRule "|" (Weight 1) Commutative (F.bitOr @w)
            , BinaryRule "xor" (Weight 1) Commutative (F.bitXor @w)
            , UnaryRule "complement" (Weight 1) (F.complement @w)
            , BinaryRule "<<" (Weight 1) NonCommutative (F.shiftL @w)
            , BinaryRule ">>" (Weight 1) NonCommutative (F.shiftR @w)
            , BinaryRule "+" (Weight 1) Commutative ((+) @(Expr w))
            , BinaryRule "-" (Weight 1) NonCommutative ((-) @(Expr w))
            , BinaryRule "*" (Weight 1) Commutative ((*) @(Expr w))
            , UnaryRule "negate" (Weight 1) (negate @(Expr w))
            ]
        , gConstants = wordMasks ++ shiftConsts
        , gConstantConfig = noConstantDiscovery{cdMineDiscrete = True}
        }
  where
    width = fromMaybe 64 (bitsWidth (SomeTypeRep (typeRep @w)))
    rawMasks :: [Integer]
    rawMasks =
        [0, 1, 2, 0x0F, 0xF0, 0xFF]
            ++ [0x00FF | width >= 16]
            ++ [0xFF00 | width >= 16]
            ++ [0xFFFF | width >= 16]
    wordMasks = [SomeExpr (Lit (fromInteger m :: w)) | m <- L.nub rawMasks]
    shiftAmounts = [k | k <- [1, 2, 3, 4, 8, 16, 24], k < width]
    shiftConsts = [SomeExpr (Lit (k :: Int)) | k <- shiftAmounts]

bitsWidth :: SomeTypeRep -> Maybe Int
bitsWidth tr
    | tr == SomeTypeRep (typeRep @Word8) || tr == SomeTypeRep (typeRep @Int8) =
        Just 8
    | tr == SomeTypeRep (typeRep @Word16) || tr == SomeTypeRep (typeRep @Int16) =
        Just 16
    | tr == SomeTypeRep (typeRep @Word32) || tr == SomeTypeRep (typeRep @Int32) =
        Just 32
    | tr == SomeTypeRep (typeRep @Word64) || tr == SomeTypeRep (typeRep @Int64) =
        Just 64
    | tr == SomeTypeRep (typeRep @Int) = Just (finiteBitSize (0 :: Int))
    | tr == SomeTypeRep (typeRep @Word) = Just (finiteBitSize (0 :: Word))
    | otherwise = Nothing

-- | FlashFill-style string slicing, delimiters, case, digits, and int parsing.
strings :: Grammar
strings =
    Grammar
        { gRules =
            [ UnaryRule "toLower" (Weight 1) F.toLower
            , UnaryRule "toUpper" (Weight 1) F.toUpper
            , UnaryRule "toTitle" (Weight 1) F.toTitle
            , UnaryRule "strip" (Weight 1) F.strip
            , UnaryRule "collapseSpaces" (Weight 1) F.collapseSpaces
            , UnaryRule "digits" (Weight 1) F.digits
            , UnaryRule "charShape" (Weight 1) F.charShape
            , UnaryRule "textLength" (Weight 1) F.textLength
            , BinaryRule "==" (Weight 1) Commutative ((.==.) @T.Text)
            , UnaryRule "readIntOr" (Weight 1) (F.readIntOr 0)
            , UnaryRule "readIntMaybe" (Weight 1) F.readIntMaybe
            , BinaryRule "++" (Weight 1) NonCommutative F.appendText
            , TernaryRule "substring" (Weight 1) F.substring
            , DataSeededRule "stringContext" seededStringOps
            ]
        , gConstants =
            [ SomeExpr (Lit (0 :: Int))
            , SomeExpr (Lit (1 :: Int))
            , SomeExpr (Lit (2 :: Int))
            ]
        , gConstantConfig = exactConstantConfig
        }
  where
    seededStringOps ctx =
        let textCols = L.transpose (sctxInputTexts ctx)
            delims = L.nub (concatMap mineDelimiters textCols)
            splitOps =
                [ UnaryRule
                    (OpName ("splitIndex:" <> d <> ":" <> T.pack (show i)))
                    (Weight 1)
                    (F.splitIndex d i)
                | d <- take 8 delims
                , i <- [0, 1, 2 :: Int]
                ]
            posRegexes =
                [ rx
                | (tok, rx) <-
                    [ (" ", " ")
                    , (",", ",")
                    , ("@", "@")
                    , (".", "\\.")
                    , ("-", "-")
                    , ("_", "_")
                    , ("[", "\\[")
                    , ("]", "\\]")
                    , ("=", "=")
                    , ("/", "/")
                    ]
                , any (any (T.isInfixOf tok) . take 32) textCols
                ]
            posOps =
                concat
                    [ [ UnaryRule
                            (OpName ("posFirstBefore:" <> rx))
                            (Weight 1)
                            (F.positionOf First rx BeforeMatch)
                      , UnaryRule
                            (OpName ("posFirstAfter:" <> rx))
                            (Weight 1)
                            (F.positionOf First rx AfterMatch)
                      , UnaryRule
                            (OpName ("posLastBefore:" <> rx))
                            (Weight 1)
                            (F.positionOf Last rx BeforeMatch)
                      , UnaryRule
                            (OpName ("posLastAfter:" <> rx))
                            (Weight 1)
                            (F.positionOf Last rx AfterMatch)
                      ]
                    | rx <- take 6 posRegexes
                    ]
            datePairs =
                L.nub
                    ( concatMap
                        (\col -> mineDateFormats col (sctxTextOutputs ctx))
                        textCols
                    )
            dateOps =
                [ UnaryRule
                    (OpName ("reformatDate:" <> f1 <> ":" <> f2))
                    (Weight 1)
                    (F.reformatDate f1 f2)
                | (f1, f2) <- take 4 datePairs
                ]
            glues = mineTextLiterals (sctxInputTexts ctx) (sctxTextOutputs ctx)
            glueLeaves =
                [ LeafRule (OpName ("lit:" <> g)) (Weight 1) (Lit g)
                | g <- take 8 glues
                ]
         in dateOps ++ splitOps ++ posOps ++ glueLeaves

-- | Date formatting and calendar day arithmetic.
dates :: Grammar
dates =
    Grammar
        { gRules =
            [ BinaryRule "daysBetween" (Weight 1) NonCommutative F.daysBetween
            , UnaryRule "isoToUs" (Weight 1) (F.reformatDate "%Y-%m-%d" "%m/%d/%Y")
            , UnaryRule "usToIso" (Weight 1) (F.reformatDate "%m/%d/%Y" "%Y-%m-%d")
            , UnaryRule "isoToEu" (Weight 1) (F.reformatDate "%Y-%m-%d" "%d/%m/%Y")
            , DataSeededRule "dateContext" seededDateOps
            ]
        , gConstants = []
        , gConstantConfig = exactConstantConfig
        }
  where
    seededDateOps ctx =
        let textCols = L.transpose (sctxInputTexts ctx)
            datePairs =
                L.nub
                    ( concatMap
                        (\col -> mineDateFormats col (sctxTextOutputs ctx))
                        textCols
                    )
         in [ UnaryRule
                (OpName ("reformatDate:" <> f1 <> ":" <> f2))
                (Weight 1)
                (F.reformatDate f1 f2)
            | (f1, f2) <- take 6 datePairs
            ]

-- | Character shapes, lengths and equality: the structure of any text.
shapes :: Grammar
shapes =
    Grammar
        { gRules =
            [ UnaryRule "charShape" (Weight 1) F.charShape
            , UnaryRule "letters" (Weight 1) F.letters
            , UnaryRule "digits" (Weight 1) F.digits
            , UnaryRule "textLength" (Weight 1) F.textLength
            , UnaryRule "removeDots" (Weight 1) (F.removeChars ".")
            , UnaryRule "removeSeparators" (Weight 1) (F.removeChars "._-")
            , BinaryRule "==" (Weight 1) Commutative ((.==.) @T.Text)
            ]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery{cdMineDiscrete = True}
        }

-- | 'shapes' plus the parts of an e-mail address in columns that hold them.
emails :: Grammar
emails = shapes <> Grammar [DataSeededRule "emailParts" addressParts] [] seeded
  where
    seeded = noConstantDiscovery{cdMineDiscrete = True}
    -- Local part, domain, and the base and tag around a plus sign.
    addressParts ctx =
        concat
            [ [ LeafRule (OpName (nm <> ".local")) (Weight 1) local
              , LeafRule (OpName (nm <> ".domain")) (Weight 1) (F.splitIndex "@" 1 address)
              , LeafRule (OpName (nm <> ".base")) (Weight 1) (F.splitIndex "+" 0 local)
              , LeafRule (OpName (nm <> ".tag")) (Weight 1) (F.splitIndex "+" 1 local)
              ]
            | nm <- sctxInputCols ctx
            , holdsAddresses nm (sctxFrame ctx)
            , let address = Col nm :: Expr T.Text
            , let local = F.splitIndex "@" 0 address
            ]
    holdsAddresses nm df = case getColumn nm df >>= textValues of
        Just vs -> not (null vs) && 2 * length (filter (T.isInfixOf "@") vs) > length vs
        Nothing -> False
    textValues col = either (const Nothing) (Just . V.toList) (toVector @T.Text @V.Vector col)

-- | First-order list reductions and higher-order filter/map/count combinators.
lists :: forall a. (Columnable a, Num a, Ord a) => Grammar
lists =
    Grammar
        { gRules =
            [ UnaryRule "listSum" (Weight 1) (F.listSum @a)
            , UnaryRule "listReverse" (Weight 1) (F.listReverse @a)
            , UnaryRule "listNub" (Weight 1) (F.listNub @a)
            , UnaryRule "listLength" (Weight 1) (F.listLength @a)
            , UnaryRule "listMaximumMaybe" (Weight 1) (F.listMaximumMaybe @a)
            , UnaryRule "listMaximumOr0" (Weight 1) (F.listMaximumOr (0 :: a))
            , UnaryRule "firstOrNothing" (Weight 1) (F.firstOrNothing @a)
            , UnaryRule "lastOrNothing" (Weight 1) (F.lastOrNothing @a)
            , ListCombinatorRule "listFilter" (Weight 2) (F.listFilter @a)
            , ListCombinatorRule "listMap" (Weight 2) (F.listMap @a @a)
            , ListCombinatorRule "listCount" (Weight 2) (F.listCount @a)
            ]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- | Automatically select a sensible composite grammar from the Spec's schema.
autoGrammar :: forall a. (Columnable a) => Spec a -> Grammar
autoGrammar spec =
    let outPart = grammarForOut (typeRep @a)
        colPart = mconcat [grammarForCol nm | nm <- specInputNames spec]
        statBonus = case spRequirement spec of
            StatisticalReq{} -> symbolicRegression
            ExactReq{} -> mempty
     in outPart <> colPart <> statBonus
  where
    df = spFrame spec
    grammarForOut :: TypeRep a -> Grammar
    grammarForOut tr
        | Just Refl <- testEquality tr (typeRep @Double) = symbolicRegression
        | Just Refl <- testEquality tr (typeRep @Int) =
            arithmetic @Int <> integerDivision @Int <> comparisons @Int <> conditionals @Int
        | Just Refl <- testEquality tr (typeRep @Bool) =
            boolean <> comparisons @Int <> comparisons @Double
        | Just Refl <- testEquality tr (typeRep @T.Text) =
            strings <> dates <> conditionals @T.Text
        | Just Refl <- testEquality tr (typeRep @Word8) =
            bitvector @Word8 <> comparisons @Word8
        | Just Refl <- testEquality tr (typeRep @Word32) =
            bitvector @Word32 <> comparisons @Word32
        | Just Refl <- testEquality tr (typeRep @[Int]) =
            lists @Int <> arithmetic @Int <> integerDivision @Int <> comparisons @Int
        | otherwise = conditionals @a
    grammarForCol :: T.Text -> Grammar
    grammarForCol nm = case getColumn nm df of
        Nothing -> mempty
        Just col
            | hasElemType @T.Text col -> strings
            | hasElemType @Int col -> arithmetic @Int <> comparisons @Int
            | hasElemType @Double col -> symbolicRegression
            | hasElemType @Bool col -> boolean
            | hasElemType @Word8 col -> bitvector @Word8 <> comparisons @Word8
            | hasElemType @Word32 col -> bitvector @Word32 <> comparisons @Word32
            | hasElemType @[Int] col -> lists @Int <> arithmetic @Int <> comparisons @Int
            | otherwise -> mempty
