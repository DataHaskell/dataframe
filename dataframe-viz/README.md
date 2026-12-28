<!-- scripths: 0.5.5.0 -->

<!--
  Runnable scripths notebook for dataframe-viz.
  Regenerate from dataframe-viz/ with:
      scripths README.md -o README.md
-->

# dataframe-viz

Plotting for [`dataframe`](https://hackage.haskell.org/package/dataframe) with two backends:

* Terminal (`DataFrame.Display.Terminal.Plot`), rendered to stdout via [`granite`](https://hackage.haskell.org/package/granite).
* Web (`DataFrame.Display.Web.*`), emitting Vega-Lite v5 specs rendered in the browser via `vega-embed`.

## Install

```cabal
build-depends: dataframe-viz
```

The web plotting modules are also re-exported from the `dataframe` umbrella package.

## Setup

In the REPL, `showChart` and `showInDefaultBrowser` open the chart in your browser. To keep the output here readable, the examples below print the generated Vega-Lite spec without its inlined data:

```haskell
-- cabal: build-depends: text, containers
-- cabal: packages: ../dataframe-core, ../dataframe-parsing
-- cabal: packages: ../dataframe-operations, ../dataframe-viz
-- cabal: default-extensions: OverloadedStrings, TypeApplications, OverloadedLabels
-- cabal: default-extensions: DataKinds, TypeOperators, FlexibleContexts, PatternSynonyms
import DataFrame.Core (DataFrame, fromColumns, fromList)
import DataFrame.Expression.Operators ((|>))
import qualified DataFrame.Functions as F
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Typed.Freeze (freeze)
import qualified DataFrame.Typed.Expr as TE
import Data.Text (Text)

import qualified DataFrame.Display.Web.Plot as Plot
import qualified DataFrame.Display.Web.Chart as Chart
import qualified DataFrame.Display.Web.Chart.Typed as TPlot

import DataFrame.JSON (Value, encodeToLazyText, pattern Object)
import qualified Data.Map.Strict as M
import qualified Data.Text.Lazy as TL

df = fromColumns
    [ ("income", fromList [1.5, 2.0, 3.1, 4.2, 5.0, 2.2, 3.3, 1.1 :: Double])
    , ("value",  fromList [100, 150, 200, 250, 300, 180, 220, 90 :: Double])
    , ("region", fromList (["INLAND","NEAR BAY","INLAND","NEAR OCEAN","ISLAND","INLAND","NEAR BAY","INLAND"] :: [Text]))
    ]

income = F.double "income"
value  = F.double "value"
region = F.text   "region"

grammar v = case v of
    Object o -> TL.unpack (encodeToLazyText (Object (M.delete "data" o)))
    _        -> TL.unpack (encodeToLazyText v)
```

> <!-- scripths:mime text/plain -->

## Terminal plots

```text
import qualified DataFrame.Display.Terminal.Plot as T
T.scatter (T.mkScatter "income" "value") df
T.histogram (T.mkHistogram "income") df
```

## Web plots

Three modules target the same Vega-Lite output:

| Module | Keyed by | Use |
|---|---|---|
| `DataFrame.Display.Web.Plot` | column name strings | quick one-liners returning HTML |
| `DataFrame.Display.Web.Chart` | untyped `Expr` | composable chart combinators |
| `DataFrame.Display.Web.Chart.Typed` | typed `TExpr` / `#col` | compile-time schema-checked combinators |

Field types (`Quantitative`, `Nominal`, `Ordinal`, `Temporal`) are inferred from the expression's Haskell type and can be overridden with `encAs`.

### Scatter plot with colour

```haskell
grammar (Chart.toVegaSpec
    (Chart.chart df
        |> Chart.mark Chart.Point
        |> Chart.enc Chart.X income
        |> Chart.enc Chart.Y value
        |> Chart.enc Chart.Color region))
```

> <!-- scripths:mime text/plain -->
> {"$schema":"https://vega.github.io/schema/vega-lite/v5.json","encoding":{"color":{"field":"region","type":"nominal"},"x":{"field":"income","type":"quantitative"},"y":{"field":"value","type":"quantitative"}},"height":400,"mark":{"tooltip":true,"type":"point"},"width":600}

### Aggregated bar chart

```haskell
grammar (Chart.toVegaSpec
    (Chart.chart df
        |> Chart.mark Chart.Bar
        |> Chart.enc Chart.X region
        |> Chart.enc Chart.Y value
        |> Chart.aggregateOn Chart.Y Chart.Sum
        |> Chart.enc Chart.Color region))
```

> <!-- scripths:mime text/plain -->
> {"$schema":"https://vega.github.io/schema/vega-lite/v5.json","encoding":{"color":{"field":"region","type":"nominal"},"x":{"field":"region","type":"nominal"},"y":{"aggregate":"sum","field":"value","type":"quantitative"}},"height":400,"mark":{"tooltip":true,"type":"bar"},"width":600}

### Histogram

```haskell
grammar (Chart.toVegaSpec
    (Chart.chart df
        |> Chart.mark Chart.Bar
        |> Chart.enc Chart.X income
        |> Chart.binX
        |> Chart.aggregateOn Chart.Y Chart.Count))
```

> <!-- scripths:mime text/plain -->
> {"$schema":"https://vega.github.io/schema/vega-lite/v5.json","encoding":{"x":{"bin":true,"field":"income","type":"quantitative"},"y":{"aggregate":"count","type":"quantitative"}},"height":400,"mark":{"tooltip":true,"type":"bar"},"width":600}

### Facets and regression overlay

```haskell
grammar (Chart.toVegaSpec
    (Chart.regression income value
        (Chart.chart df
            |> Chart.mark Chart.Point
            |> Chart.enc Chart.X income
            |> Chart.enc Chart.Y value
            |> Chart.facet region)))
```

> <!-- scripths:mime text/plain -->
> {"$schema":"https://vega.github.io/schema/vega-lite/v5.json","height":400,"layer":[{"encoding":{"column":{"field":"region","type":"nominal"},"x":{"field":"income","type":"quantitative"},"y":{"field":"value","type":"quantitative"}},"mark":{"tooltip":true,"type":"point"}},{"encoding":{"x":{"field":"income","type":"quantitative"},"y":{"field":"value","type":"quantitative"}},"mark":{"tooltip":true,"type":"line"},"transform":[{"on":"income","regression":"value"}]}],"width":600}

Other combinators include `layer`, `density`, `logScale`, `title`, and `size`. Expressions like `value + income` can be passed directly to `enc` and are evaluated and inlined automatically.

### Typed charts

`DataFrame.Display.Web.Chart.Typed` mirrors the combinators above over `TypedDataFrame`, checking `#column` labels against the schema at compile time:

```haskell
type Cols = '[ '("income", Double), '("value", Double), '("region", Text)]

case freeze @Cols df of
    Nothing  -> "schema mismatch"
    Just tdf -> grammar (TPlot.toVegaSpec
        (TPlot.chart tdf
            |> TPlot.mark TPlot.Boxplot
            |> TPlot.enc TPlot.X #region
            |> TPlot.enc TPlot.Y #value))
```

> <!-- scripths:mime text/plain -->
> {"$schema":"https://vega.github.io/schema/vega-lite/v5.json","encoding":{"x":{"field":"region","type":"nominal"},"y":{"field":"value","type":"quantitative"}},"height":400,"mark":{"tooltip":true,"type":"boxplot"},"width":600}

### Quick one-liners (`DataFrame.Display.Web.Plot`)

```text
Plot.bar       (Plot.mkBar "region")             df >>= Plot.showInDefaultBrowser
Plot.histogram (Plot.mkHistogram "income")       df >>= Plot.showInDefaultBrowser
Plot.scatter   (Plot.mkScatter "income" "value") df >>= Plot.showInDefaultBrowser
Plot.line      (Plot.mkLine "income" ["value"])  df >>= Plot.showInDefaultBrowser
```

### Rendering

* `toVegaSpec :: Chart -> Value`: raw Vega-Lite JSON (`DataFrame.JSON.Value`).
* `toHtml :: Chart -> String`: self-contained HTML with inlined data.
* `showChart :: Chart -> IO ()`: write HTML to a temp file and open the browser.
* `showInDefaultBrowser :: String -> IO ()`: open an HTML `String` from `DataFrame.Display.Web.Plot`.
