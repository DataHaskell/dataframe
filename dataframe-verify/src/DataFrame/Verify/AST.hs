{-# LANGUAGE DeriveDataTypeable #-}
{-# LANGUAGE DeriveLift #-}

-- | Shared AST for refined dataframe schemas, predicates, and expressions.
module DataFrame.Verify.AST (
    ColType (..),
    ColSpec (..),
    SchemaSpec (..),
    Pred (..),
    CmpOp (..),
    AExpr (..),
    BinOp (..),
    allSchemaPreds,
    prettyPred,
    prettyAExpr,
    prettyCmp,
    prettyBin,
) where

import Data.Data (Data, Typeable)
import Data.Ratio (denominator, numerator)
import Language.Haskell.TH.Syntax (Lift)

data ColType
    = TyInt
    | TyInteger
    | TyDouble
    | TyText
    | TyBool
    deriving (Eq, Ord, Show, Data, Typeable, Lift)

data ColSpec = ColSpec
    { csName :: String
    , csType :: ColType
    , csPreds :: [Pred]
    }
    deriving (Eq, Show, Data, Typeable, Lift)

data SchemaSpec = SchemaSpec
    { ssName :: String
    , ssCols :: [ColSpec]
    , ssWhere :: [Pred]
    }
    deriving (Eq, Show, Data, Typeable, Lift)

data CmpOp
    = CEq
    | CNe
    | CLt
    | CLe
    | CGt
    | CGe
    deriving (Eq, Ord, Show, Data, Typeable, Lift)

data BinOp
    = BAdd
    | BSub
    | BMul
    | BDiv
    deriving (Eq, Ord, Show, Data, Typeable, Lift)

data AExpr
    = ACol String
    | AInt Integer
    | AReal Rational
    | AStr String
    | ALen AExpr
    | AAbs AExpr
    | ANeg AExpr
    | ABin BinOp AExpr AExpr
    | AIte Pred AExpr AExpr
    deriving (Eq, Show, Data, Typeable, Lift)

data Pred
    = PBool Bool
    | PCol String
    | PNot Pred
    | PAnd Pred Pred
    | POr Pred Pred
    | PImp Pred Pred
    | PCmp CmpOp AExpr AExpr
    deriving (Eq, Show, Data, Typeable, Lift)

-- | Every invariant declared by a schema, paired with its column or @"where"@.
allSchemaPreds :: SchemaSpec -> [(String, Pred)]
allSchemaPreds spec =
    [(csName c, p) | c <- ssCols spec, p <- csPreds c]
        ++ [("where", p) | p <- ssWhere spec]

prettyCmp :: CmpOp -> String
prettyCmp CEq = "=="
prettyCmp CNe = "/="
prettyCmp CLt = "<"
prettyCmp CLe = "<="
prettyCmp CGt = ">"
prettyCmp CGe = ">="

prettyBin :: BinOp -> String
prettyBin BAdd = "+"
prettyBin BSub = "-"
prettyBin BMul = "*"
prettyBin BDiv = "/"

prettyAExpr :: AExpr -> String
prettyAExpr (ACol s) = s
prettyAExpr (AInt n) = show n
prettyAExpr (AReal r)
    | denominator r == 1 = show (numerator r) ++ ".0"
    | otherwise = show (fromRational r :: Double)
prettyAExpr (AStr s) = show s
prettyAExpr (ALen e) = "length(" ++ prettyAExpr e ++ ")"
prettyAExpr (AAbs e) = "abs(" ++ prettyAExpr e ++ ")"
prettyAExpr (ANeg e) = "-" ++ parenA e
prettyAExpr (ABin op a b) = parenA a ++ " " ++ prettyBin op ++ " " ++ parenA b
prettyAExpr (AIte c t e) =
    "if " ++ prettyPred c ++ " then " ++ prettyAExpr t ++ " else " ++ prettyAExpr e

parenA :: AExpr -> String
parenA e@(ACol _) = prettyAExpr e
parenA e@(AInt _) = prettyAExpr e
parenA e@(AReal _) = prettyAExpr e
parenA e@(AStr _) = prettyAExpr e
parenA e@(ALen _) = prettyAExpr e
parenA e@(AAbs _) = prettyAExpr e
parenA e = "(" ++ prettyAExpr e ++ ")"

prettyPred :: Pred -> String
prettyPred (PBool b) = show b
prettyPred (PCol s) = s
prettyPred (PNot p) = "not (" ++ prettyPred p ++ ")"
prettyPred (PAnd a b) = prettyPred a ++ " && " ++ prettyPred b
prettyPred (POr a b) = "(" ++ prettyPred a ++ " || " ++ prettyPred b ++ ")"
prettyPred (PImp a b) = "(" ++ prettyPred a ++ " ==> " ++ prettyPred b ++ ")"
prettyPred (PCmp op a b) = prettyAExpr a ++ " " ++ prettyCmp op ++ " " ++ prettyAExpr b
