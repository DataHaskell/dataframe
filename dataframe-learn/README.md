<!-- scripths: 0.5.5.0 -->

<!--
  This README is a runnable scripths (https://github.com/DataHaskell/scripths)
  notebook. Every ```haskell block runs top-to-bottom in one shared session and
  scripths inserts each block's output beneath it as a blockquote. The
  `-- cabal: packages:` directive builds against the local working tree.
  Regenerate (from the repo root) with:

      scripths dataframe-learn/README.md -o dataframe-learn/README.md
-->

# dataframe-learn

Symbolic machine learning for [`dataframe`](https://hackage.haskell.org/package/dataframe)
where a fitted model is a dataframe expression. The API borrows from the now ubiquitous
scikit-learn `fit` + `predict` convention. `fit` returns a record containing model information.
`predict` takes that record and returns an `Expr` over your columns. The expression is a
normal dataframe expression that can be:

* applied with `derive`
* pretty-printed
* manipulated symbolically.

## Linear regression

For a linear regression `fit` returns a record (with `regCoef`/`regIntercept` for inspection)
and `predict` compiles it to an `Expr Double`.

```haskell
-- cabal: packages: .., ., ../dataframe-core, ../dataframe-parsing, ../dataframe-operations, ../dataframe-csv, ../dataframe-json, ../dataframe-parquet, ../dataframe-lazy, ../dataframe-viz, ../dataframe-expr-serializer, ../dataframe-th, ../dataframe-csv-th, ../dataframe-parquet-th, ../dataframe-huggingface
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

## Type-safe linear regression

`fit` and `predict` work on both typed and untyped dataframes. You can
have the compiler enforce that you don't hand the fit function a frame
with nullable fields or a non-Double:

```haskell
import qualified DataFrame.Typed as T
import Data.Maybe (fromJust)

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

The tree compiles to nested `if/then/else` over your columns:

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

## Symbolic regression discovers a formula

Genetic programming searches for an expression that fits the data, and returns
it as a dataframe `Expr` plus the accuracy/complexity Pareto front:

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

## Deploy: applying an expression to a frame

Because the model is an `Expr` you can use `derive` to do inference.

```haskell
D.columnNames (D.derive "prediction" (predict model) sales)
```

> <!-- scripths:mime text/plain -->
> ["x","y","prediction"]

## A model and its preprocessing compose by substitution

Preprocessing is an expression too, so a model trained in a transformed space and
the transform that produced it compose. Composition of expressions is
substitution of one into the other. `compileThrough` performs that composition,
folding a fitted transform into a prediction so the result is a single formula
over the raw inputs. Below we standardize `x`, fit in the scaled space, then fold
the scaler back in to recover a raw-column model:

```haskell
scaler      = standardScaler ["x"] sales
scaledSales = applyTransform (scalerTransform scaler) sales
scaledModel = fit defaultLinearConfig (D.double "y") scaledSales

deployed = compileThrough (scalerTransform scaler) (predict scaledModel)
putStr (unlines
    [ "trained in scaled space: " ++ D.prettyPrint (predict scaledModel)
    , "folded to raw columns:   " ++ D.prettyPrint deployed ])
```

> <!-- scripths:mime text/plain -->
> trained in scaled space: 3.4156502553198655 * x + 8.0
> folded to raw columns:   3.4156502553198655 * (x - 3.5) / 1.707825127659933 + 8.0

The folded expression is a function of the raw `x` alone, so it scores the
original frame with no preprocessing step at inference time.

```haskell
evaluate rmse deployed (D.double "y") sales
```

> <!-- scripths:mime text/plain -->
> 3.6259732146947156e-16

## Splitting the data, and evaluation

```haskell
import qualified DataFrame as D

realistic = D.fromColumns
    [ "id" =: [fromIntegral ((i * 7919) `mod` 97) | i <- [1 .. 40 :: Int]]
    , "x"  =: xs
    , "y"  =: [2 * x + 1 + noise i | (i, x) <- zip [0 :: Int ..] xs]
    ]
  where
    xs      = map fromIntegral [1 .. 40 :: Int] :: [Double]
    noise i = fromIntegral ((i * 2654435761 + 12345) `mod` 1000) / 100 - 5

clean = D.select ["x", "y"] realistic
```

> <!-- scripths:mime text/plain -->

**Hold-out evaluation.** `randomSplit` (seeded, deterministic) keeps the
score honest — evaluate on rows the model never saw, and the metrics are
realistic, not the `1e-15` of an in-sample toy:

```haskell
import System.Random (mkStdGen)

(train, test) = D.randomSplit (mkStdGen 7) 0.75 clean
heldModel     = fit defaultLinearConfig (D.double "y") train
putStr (unlines
    [ "held-out R^2:  " ++ show (evaluate r2   (predict heldModel) (D.double "y") test)
    , "held-out RMSE: " ++ show (evaluate rmse (predict heldModel) (D.double "y") test) ])
```

> <!-- scripths:mime text/plain -->
> held-out R^2:  0.9671190074242891
> held-out RMSE: 3.56674709632647

**Cross-validation.** `crossValidate` is scikit-learn's `cross_val_score`: it
fits on each training fold and scores the prediction expression on the held-out
fold. You pass a `train -> Expr` closure, so it works with any model:

```haskell
cv = crossValidate 5 0 rmse (D.double "y")
         (\tr -> predict (fit defaultLinearConfig (D.double "y") tr))
         clean
putStrLn ("5-fold RMSE: " ++ show (sum cv / fromIntegral (length cv)))
```

> <!-- scripths:mime text/plain -->
> 5-fold RMSE: 3.0325616706245713

`gridSearch` tunes hyperparameters the same way, over a list of configs.

## Reporting metrics

Metrics are plain functions (`rmse`, `mse`, `r2`, `accuracy`, multiclass
`precision`/`recall`/`f1`), and `classificationReport` bundles the common numbers
with a scikit-learn-style layout (per-class precision/recall/F1/support plus
macro/weighted averages):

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

## Pipelines compose as a monoid

A fitted preprocessing step is a `Transform`, and transforms compose with `<>`.
`applyTransform` runs the whole pipeline; `compileThrough` folds it into a single
expression over the raw columns for export:

```haskell
features = ["petal_length", "petal_width"]
scalerF  = standardScaler features flowers
pca      = fit (PCAConfig (NComp 2) True) (map (D.double) features) flowers
pipeline = scalerTransform scalerF <> pcaTransform pca

D.columnNames (applyTransform pipeline flowers)
```

> <!-- scripths:mime text/plain -->
> ["petal_length","petal_width","species","pc1","pc2"]

## Synthesize the feature you would have hand-engineered

`fit` with a `SynthesisConfig` is automated feature engineering: a bottom-up
enumerative search (with observational-equivalence pruning) for a small,
interpretable expression over your columns that tracks the target. Here `y` is the interaction
`a * b`, which a linear model on the raw columns cannot capture; synthesis
discovers the term, and feeding it back as a column lifts the fit from mediocre
to exact — still a formula you can read:

```haskell
interactions = D.fromColumns
    [ "a" =: as
    , "b" =: bs
    , "y" =: zipWith (*) as bs
    ]
  where
    as = [-1, -1, 1, 1, -2, 2, -2, 2] :: [Double]
    bs = [-1, 1, -1, 1, -2, -2, 2, 2] :: [Double]

rawModel = fit defaultLinearConfig (D.double "y") interactions
feature  = fit defaultSynthesisConfig (D.double "y") interactions
withFeat = D.derive "synth" (predict feature) interactions
fitModel =
    fit defaultLinearConfig (D.double "y")
        (D.select ["synth", "y"] withFeat)

putStr (unlines
    [ "discovered feature: " ++ D.prettyPrint (predict feature)
    , "raw linear R^2:     " ++ show (evaluate r2 (predict rawModel) (D.double "y") interactions)
    , "with synth feature: " ++ show (evaluate r2 (predict fitModel) (D.double "y") withFeat)
    ])
```

> <!-- scripths:mime text/plain -->
> discovered feature: a * b
> raw linear R^2:     0.0
> with synth feature: 1.0

`predict feature` is the single best expression; `smCandidates feature` is the
ranked list of alternatives with their scores.

## Synthesize a program from examples

`synthesize` takes a grammar and a specification and returns the smallest
expressions that satisfy it. Three labelled prices are enough to clean the
Chipotle price column:

```haskell
import qualified Data.Text as T

labelled = D.fromColumns
    [ "item_price" =: ["$2.39 ", "$3.39 ", "$16.98 " :: T.Text]
    , "cents" =: [239, 339, 1698 :: Int]
    ]

case synthesize defaultSynthesisConfig strings (examples (D.col @Int "cents") labelled) of
    Solved best _ -> putStrLn (D.prettyPrint (candProgram best))
    _ -> putStrLn "no program"
```

> <!-- scripths:mime text/plain -->
> readIntOr 0(digits(item_price))

A specification can also be a law the output must obey (`satisfying`), a
numeric target to track (`tracking`, `fittingFormula`), or examples with gaps
(`partialExamples`, which reports an `Ambiguous` outcome with the row that
would settle it). `complete` fills holes in a `Sketch`, `repair` edits a
faulty expression, and `verify` returns the rows that break a rule.

## Synthesize a rule from labelled rows

`synthesizeRules` learns a short disjunction of tests that matches the rows
where a Boolean target holds while staying inside a false-positive budget on
the rest. With the `shapes` grammar the tests are built from character shapes
(`charShape "ab12" == "a9"`), lengths, words and equality between columns;
`emails` adds the parts of an address:

```haskell
signups = D.fromColumns
    [ "email" =: (organic ++ farm)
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

`rsClauses rules` lists each clause with the positives it adds and the
negatives it costs, on all rows and on the third it was not fitted on.

A third of the rows is held out and a clause is kept only if it also holds
there. By default that third is random, so a test naming one customer or one
domain still passes: its rows sit on both sides. Set `rcGroupBy` to the
expression that says which rows belong together and whole groups are held
out, which leaves only tests that carry over to groups never seen:

```haskell
config = defaultRuleConfig{rcGroupBy = Just (D.splitIndex "@" 1 (D.col @T.Text "email"))}
```

> <!-- scripths:mime text/plain -->

`rsValidation` reports which of the two happened. Nullable input columns are
read only where they have a value, and the clause says so
(`isJust(note) .&&. ...`). `rsUnusedInputs` names inputs no test could read,
and `rsUnverified` lists strong clauses left out because too few negative
rows had the columns they read. `synthesizeKey` instead returns text expressions under
which generated addresses fall into large groups, such as the local part
with dots and any `+tag` removed.
