<!-- scripths: 0.5.5.0 -->

<!--
  Runnable scripths notebook for dataframe-learn.
  Regenerate from dataframe-learn/ with:
      scripths README.md -o README.md
-->

# dataframe-learn

Symbolic machine learning for [`dataframe`](https://hackage.haskell.org/package/dataframe). The API follows the scikit-learn `fit` / `predict` convention: `fit` returns a fitted model record, and `predict` compiles it to a normal dataframe `Expr`. Because the prediction is an `Expr`, you can apply it with `derive`, pretty-print it, or compose it with preprocessing transforms.

## Linear regression

```haskell
-- cabal: packages: .., ., ../dataframe-core, ../dataframe-parsing, ../dataframe-operations, ../dataframe-csv, ../dataframe-json, ../dataframe-parquet, ../dataframe-lazy, ../dataframe-viz, ../dataframe-th, ../dataframe-csv-th, ../dataframe-parquet-th
-- cabal: build-depends: dataframe, dataframe-learn, text, random
-- cabal: default-extensions: OverloadedStrings, TypeApplications, DataKinds, TypeOperators, FlexibleContexts
-- cabal: ghc-options: -w
import qualified DataFrame as D
import DataFrame ((=:))
import DataFrame.Learn

sales = D.fromColumns
    [ "x" =: ([1, 2, 3, 4, 5, 6] :: [Double])
    , "y" =: ([2 * x + 1 | x <- [1, 2, 3, 4, 5, 6]] :: [Double])
    ]

model = fit defaultLinearConfig (D.double "y") sales
putStrLn (D.prettyPrint (predict model))
```

> <!-- scripths:mime text/plain -->
> 2.0 * x + 0.9999999999999989

Score a frame by passing `predict model` to `D.derive`:

```haskell
D.columnNames (D.derive "prediction" (predict model) sales)
```

> <!-- scripths:mime text/plain -->
> ["x","y","prediction"]

## Type-safe linear regression

`fit` and `predict` also work on `TypedDataFrame`, so the compiler checks that columns exist and are non-nullable `Double`s:

```haskell
import qualified DataFrame.Typed as T

salesT     = T.unsafeFreeze @'[ '("x", Double), '("y", Double) ] sales
typedModel = fit defaultLinearConfig (T.col @"y") salesT
scored     = T.derive @"prediction" (predict typedModel) salesT

putStr (unlines
    [ "typed model:  " ++ D.prettyPrint (T.unTExpr (predict typedModel))
    , "schema after: " ++ show (T.columnNames scored) ])
```

> <!-- scripths:mime text/plain -->
> typed model:  2.0 * x + 0.9999999999999989
> schema after: ["x","y","prediction"]

## Decision trees

Decision trees compile to nested `if/then/else` expressions:

```haskell
flowers = D.fromColumns
    [ "petal_length" =: ([1.4, 1.3, 1.5, 1.4, 4.5, 4.7, 4.6, 4.4, 5.5, 5.8, 5.6, 5.7] :: [Double])
    , "petal_width"  =: ([0.2, 0.2, 0.1, 0.3, 1.5, 1.4, 1.6, 1.3, 2.0, 2.1, 1.9, 2.2] :: [Double])
    , "species"      =: ([0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2] :: [Double])
    ]

tree = fit defaultTreeConfig (D.double "species") flowers
putStrLn (D.prettyPrint (predict tree))
```

> <!-- scripths:mime text/plain -->
> if petal_length .<=. 2.95
>     0.0
> else if petal_length .<=. 5.1
>     1.0
> else
>     2.0

## Symbolic regression

Genetic programming searches for an expression fitting the target and returns the best formula alongside the accuracy/complexity Pareto front:

```haskell
curve = D.fromColumns
    [ "x" =: xs
    , "y" =: [x * x + x | x <- xs]
    ]
  where xs = [-3, -2, -1, 0, 1, 2, 3, 4, 5, 6] :: [Double]

sr = fit
        defaultSRConfig { srSeed = 3, srGenerations = 50, srPopSize = 300, srUnaryOps = [] }
        (D.double "y") curve
putStrLn (D.prettyPrint (srBest sr) ++ "   (mse " ++ show (srBestMSE sr) ++ ")")
```

> <!-- scripths:mime text/plain -->
> x + x * x   (mse 0.0)

## Preprocessing and `compileThrough`

Preprocessing steps are `Transform` values that compose with `<>`. `compileThrough` substitutes a transform back into a fitted model expression, producing a single formula over the raw columns:

```haskell
scaler      = standardScaler ["x"] sales
scaledSales = applyTransform (scalerTransform scaler) sales
scaledModel = fit defaultLinearConfig (D.double "y") scaledSales

deployed = compileThrough (scalerTransform scaler) (predict scaledModel)
putStr (unlines
    [ "trained in scaled space: " ++ D.prettyPrint (predict scaledModel)
    , "folded to raw columns:   " ++ D.prettyPrint deployed
    , "raw RMSE:                " ++ show (evaluate rmse deployed (D.double "y") sales) ])
```

> <!-- scripths:mime text/plain -->
> trained in scaled space: 3.4156502553198655 * x + 8.0
> folded to raw columns:   3.4156502553198655 * (x - 3.5) / 1.707825127659933 + 8.0
> raw RMSE:                3.6259732146947156e-16

Transforms compose with `<>` (for example, scaling followed by PCA):

```haskell
features = ["petal_length", "petal_width"]
scalerF  = standardScaler features flowers
pca      = fit (PCAConfig (NComp 2) True) (map D.double features) flowers
pipeline = scalerTransform scalerF <> pcaTransform pca

D.columnNames (applyTransform pipeline flowers)
```

> <!-- scripths:mime text/plain -->
> ["petal_length","petal_width","species","pc1","pc2"]

## Train/test split, cross-validation, and metrics

```haskell
import System.Random (mkStdGen)

noisy = D.fromColumns
    [ "x" =: xs
    , "y" =: [2 * x + 1 + noise i | (i, x) <- zip [0 :: Int ..] xs]
    ]
  where
    xs      = map fromIntegral [1 .. 40 :: Int] :: [Double]
    noise i = fromIntegral ((i * 2654435761 + 12345) `mod` 1000) / 100 - 5

(train, test) = D.randomSplit (mkStdGen 7) 0.75 noisy
heldModel     = fit defaultLinearConfig (D.double "y") train
cv            = crossValidate 5 0 rmse (D.double "y")
                    (\tr -> predict (fit defaultLinearConfig (D.double "y") tr))
                    noisy

putStr (unlines
    [ "held-out R^2:  " ++ show (evaluate r2   (predict heldModel) (D.double "y") test)
    , "held-out RMSE: " ++ show (evaluate rmse (predict heldModel) (D.double "y") test)
    , "5-fold RMSE:   " ++ show (sum cv / fromIntegral (length cv)) ])
```

> <!-- scripths:mime text/plain -->
> held-out R^2:  0.9671190074242891
> held-out RMSE: 3.56674709632647
> 5-fold RMSE:   3.0325616706245713

`classificationReportExpr` prints per-class precision, recall, F1, and support:

```haskell
clf = fit defaultLogisticConfig (D.double "species") flowers
putStr (show (classificationReportExpr (predict clf) (D.double "species") flowers))
```

> <!-- scripths:mime text/plain -->
> class       precision   recall      f1          support     
> 0.0         1.0         1.0         1.0         4           
> 1.0         1.0         1.0         1.0         4           
> 2.0         1.0         1.0         1.0         4           
> 
> accuracy    = 1.0
> macro f1    = 1.0
> weighted f1 = 1.0

## Feature and program synthesis

`fit` with `SynthesisConfig` searches for a small expression that tracks a numeric target:

```haskell
interactions = D.fromColumns
    [ "a" =: as
    , "b" =: bs
    , "y" =: zipWith (*) as bs
    ]
  where
    as = [-1, -1, 1, 1, -2, 2, -2, 2] :: [Double]
    bs = [-1, 1, -1, 1, -2, -2, 2, 2] :: [Double]

feature = fit defaultSynthesisConfig (D.double "y") interactions
putStrLn (D.prettyPrint (predict feature))
```

> <!-- scripths:mime text/plain -->
> a * b

`synthesize` finds the smallest expression in a grammar that satisfies input/output examples:

```haskell
import qualified Data.Text as T

labelled = D.fromColumns
    [ "item_price" =: ["$2.39 ", "$3.39 ", "$16.98 " :: T.Text]
    , "cents"      =: [239, 339, 1698 :: Int]
    ]

case synthesize defaultSynthesisConfig strings (examples (D.col @Int "cents") labelled) of
    Solved best _ -> putStrLn (D.prettyPrint (candProgram best))
    _             -> putStrLn "no program"
```

> <!-- scripths:mime text/plain -->
> readIntOr 0(digits(item_price))

## Rule synthesis

`synthesizeRules` learns a short disjunction of Boolean predicates matching labelled rows within a false-positive budget. One third of the rows are held out for validation (set `rcGroupBy` to hold out whole groups instead of random rows):

```haskell
signups = D.fromColumns
    [ "email"     =: (organic ++ farm)
    , "generated" =: (map (const False) organic ++ map (const True) farm)
    ]
  where
    organic =
        [ n <> "." <> s <> "@corp.example"
        | n <- ["ada", "bela", "chidi", "dana", "emeka"]
        , s <- ["okafor", "lind", "moreau", "tanaka", "ruiz"]
        ] :: [T.Text]
    farm = [T.pack ("u" ++ show (1000 + 37 * i)) <> "@drop.test" | i <- [1 .. 25 :: Int]]

rules =
    synthesizeRules
        defaultRuleConfig{rcLiterals = ShapeLiterals}
        defaultSynthesisConfig{scMaxSize = 6}
        emails
        ["email"]
        (D.col @Bool "generated")
        signups

putStrLn (D.prettyPrint (rsExpr rules))
print (rsTruePositives rules, rsFalsePositives rules)
```

> <!-- scripths:mime text/plain -->
> charShape(email) .==. "a9@a.a"
> (25,0)
