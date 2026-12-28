<!-- scripths: 0.5.3.0 -->

<!--
  Runnable scripths notebook for the project README.
  Blocks tagged ```text are compile-error demos and are not run.
-->
<h1 align="center">
  <a href="https://dataframe.readthedocs.io/en/latest/">
    <img width="100" height="100" src="https://raw.githubusercontent.com/mchav/dataframe/master/docs/_static/haskell-logo.svg" alt="dataframe logo">
  </a>
</h1>

<div align="center">
  <a href="https://hackage.haskell.org/package/dataframe">
    <img src="https://img.shields.io/hackage/v/dataframe" alt="hackage Latest Release"/>
  </a>
  <a href="https://github.com/mchav/dataframe/actions/workflows/haskell-ci.yml">
    <img src="https://github.com/mchav/dataframe/actions/workflows/haskell-ci.yml/badge.svg" alt="C/I"/>
  </a>
</div>

<p align="center">
  <a href="https://dataframe.readthedocs.io/en/latest/">User guide</a>
  |
  <a href="https://discord.gg/8u8SCWfrNC">Discord</a>
</p>

# DataFrame

Tabular data analysis and symbolic ML in Haskell. Supports eager, lazy/streaming, and type-safe APIs over an Apache Arrow-compatible columnar layout.

Notebooks: IHaskell integration with [pre-built Binder examples](https://mybinder.org/v2/gh/mchav/ihaskell-dataframe/HEAD), or reactive markdown notebooks via [Sabela](https://github.com/DataHaskell/sabela).

## Install

Install the standalone REPL (comes with imports pre-loaded):

```bash
cabal update
cabal install dataframe
```

Or add it to a project (GHC 9.6 through 9.14):

```cabal
build-depends: base >= 4, dataframe
```

## Quick Start

```haskell
-- cabal: build-depends: dataframe, text
-- cabal: default-extensions: OverloadedStrings, TypeApplications, TemplateHaskell, DataKinds, TypeFamilies, FlexibleInstances, FlexibleContexts, ScopedTypeVariables, DeriveGeneric, UndecidableInstances
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import DataFrame.Expression.Operators

import DataFrame ((=:), as)

sales = D.fromColumns
    [ "product" =: [1, 1, 2, 2, 3, 3 :: Int]
    , "amount"  =: [100, 120, 50, 20, 40, 30 :: Int]
    ]

-- Group by product and compute totals
sales
    |> D.groupBy ["product"]
    |> D.aggregate [ F.sum (F.int "amount") `as` "total"
                   , F.count (F.int "amount") `as` "orders"
                   ]
    |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | product<br>Int | total<br>Int | orders<br>Int |
> | ---------------|--------------|-------------- |
> | 1              | 220          | 2             |
> | 2              | 70           | 2             |
> | 3              | 70           | 2             |

Reading CSV and Parquet files:

```haskell
fileDf <- D.readCsv "./data/housing.csv"
fileDf <- D.readParquet "./data/mtcars.parquet"

D.dimensions fileDf
```

> <!-- scripths:mime text/plain -->
> (32,12)

## Interactive Exploration

In the `dataframe` REPL, imports are pre-loaded. Load a CSV and inspect its columns:

```haskell
df <- D.readCsv "./data/housing.csv"
D.describeColumns df |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | Column Name<br>Text | # Non-null Values<br>Int | # Null Values<br>Int | Type<br>Text |
> | --------------------|--------------------------|----------------------|------------- |
> | total_bedrooms      | 20433                    | 207                  | Maybe Double |
> | ocean_proximity     | 20640                    | 0                    | Text         |
> | median_house_value  | 20640                    | 0                    | Double       |
> | median_income       | 20640                    | 0                    | Double       |
> | households          | 20640                    | 0                    | Double       |
> | population          | 20640                    | 0                    | Double       |
> | total_rooms         | 20640                    | 0                    | Double       |
> | housing_median_age  | 20640                    | 0                    | Double       |
> | latitude            | 20640                    | 0                    | Double       |
> | longitude           | 20640                    | 0                    | Double       |

`:declareColumns` (or `$(D.declareColumns df)` outside the REPL) generates typed column bindings so you can reference columns directly instead of writing `F.double "median_house_value"`:

```haskell
$(D.declareColumns df)
```

> <!-- scripths:mime text/plain -->

```haskell
df |> D.groupBy ["ocean_proximity"]
   |> D.aggregate [F.mean median_house_value `as` "avg_value"]
   |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | ocean_proximity<br>Text | avg_value<br>Double |
> | ------------------------|-------------------- |
> | ISLAND                  | 380440.0            |
> | NEAR BAY                | 259212.31179039303  |
> | <1H OCEAN               | 240084.28546409807  |
> | INLAND                  | 124805.39200122119  |
> | NEAR OCEAN              | 249433.97742663656  |

Type mismatches fail at compile time:

```text
dataframe> df |> D.derive "nonsense" (latitude + ocean_proximity)

<interactive>:14:47: error: [GHC-83865]
    • Couldn't match type 'Text' with 'Double'
        Expected: Expr Double
          Actual: Expr Text
    • In the second argument of '(+)', namely 'ocean_proximity'
      In the second argument of 'derive', namely
        '(latitude + ocean_proximity)'
```

In compiled code, `declareColumnsFromCsvFile` generates those same bindings at compile time from a CSV header:

```haskell
$(D.declareColumnsFromCsvFile "./data/housing.csv")

df <- D.readCsv "./data/housing.csv"
df |> D.derive "rooms_per_household" (total_rooms / households)
   |> D.filter (median_income .>. 5)
   |> D.groupBy ["ocean_proximity"]
   |> D.aggregate [F.mean median_house_value `as` "avg_value"]
   |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | ocean_proximity<br>Text | avg_value<br>Double |
> | ------------------------|-------------------- |
> | NEAR BAY                | 361441.9354304636   |
> | <1H OCEAN               | 333411.75125531096  |
> | INLAND                  | 234817.86695906433  |
> | NEAR OCEAN              | 380041.63071895426  |

## Converting to and from Records

`deriveSchemaFromType` generates a schema and `HasSchema` instance from a record type so you can convert between `[a]`, `DataFrame`, and `TypedDataFrame` (`camelCase` fields map to `snake_case` by default):

```haskell
import qualified DataFrame.Typed as DT
import Data.Text (Text)
import Data.Int (Int64)

data Order = Order
    { orderId :: Int64
    , region  :: Text
    , amount  :: Double
    } deriving (Show, Eq)

$(DT.deriveSchemaFromType ''Order)

xs :: [Order]
xs = [Order 1 "us" 10.0, Order 2 "eu" 20.5]

ordersDf :: D.DataFrame
ordersDf = D.fromRecords xs

ordersDf |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | order_id<br>Int64 | region<br>Text | amount<br>Double |
> | ------------------|----------------|----------------- |
> | 1                 | us             | 10.0             |
> | 2                 | eu             | 20.5             |

```haskell
D.toRecords ordersDf :: Either Text [Order]
```

> <!-- scripths:mime text/plain -->
> Right [Order {orderId = 1, region = "us", amount = 10.0},Order {orderId = 2, region = "eu", amount = 20.5}]

If you prefer not to use Template Haskell, `DT.SchemaOf`, `DT.genericToColumns`, and `DT.genericFromColumns` provide the same conversion via `GHC.Generics`.

## Typed API

When you want column names and types checked at compile time, freeze a `DataFrame` into a `TypedDataFrame`:

```haskell
type EmployeeSchema =
    '[ '("name", Text)
     , '("department", Text)
     , '("salary", Double)
     ]

employees <- D.readCsv "./data/employees.csv"
case DT.freeze @EmployeeSchema employees of
    Nothing  -> "Schema mismatch!"
    Just tdf -> tdf
        |> DT.derive @"bonus" (DT.col @"salary" * DT.lit 0.1)
        |> DT.filter (DT.col @"salary" DT..>. DT.lit 50000)
        |> DT.select @'["name", "bonus"]
        |> DT.thaw
        |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | name<br>Text | bonus<br>Double |
> | -------------|---------------- |
> | Alice        | 8500.0          |
> | Carol        | 12000.0         |
> | Dave         | 5200.0          |
> | Frank        | 6700.0          |

`DT.freeze` validates the schema once at the boundary. After that, typos and type errors fail at compile time:

```text
tdf |> DT.filter (DT.col @"slary" DT..>. DT.lit 50000)
-- error: Column 'slary' not found in schema

tdf |> DT.filter (DT.col @"name" DT..>. DT.lit 50000)
-- error: Couldn't match type 'Text' with 'Double'
```

`DT.filterAllJust` drops null rows and strips `Maybe` from the schema type, so downstream expressions operate on non-nullable columns directly:

```haskell
type ScoreSchema = '[ '("name", Text), '("score", Maybe Double)]

scoresDf = D.fromColumns
    [ "name"  =: ["a", "b", "c" :: Text]
    , "score" =: [Just 1.0, Nothing, Just 3.0 :: Maybe Double]
    ]

Just stdf = DT.freeze @ScoreSchema scoresDf

DT.thaw (DT.filterAllJust stdf |> DT.derive @"scaled" (DT.col @"score" * DT.lit 100)) |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | name<br>Text | score<br>Double | scaled<br>Double |
> | -------------|-----------------|----------------- |
> | a            | 1.0             | 100.0            |
> | c            | 3.0             | 300.0            |

## Lazy Queries

For datasets that do not fit in memory, `DataFrame.Lazy` builds a query plan, pushes filters and column projections into the scan, and streams batches on `L.run`:

```haskell
import qualified DataFrame.Lazy as L
import DataFrame.Schema (schemaType, makeSchema)

housingSchema = makeSchema
    [ ("longitude",          schemaType @Double)
    , ("latitude",           schemaType @Double)
    , ("housing_median_age", schemaType @Double)
    , ("total_rooms",        schemaType @Double)
    , ("total_bedrooms",     schemaType @(Maybe Double))
    , ("population",         schemaType @Double)
    , ("households",         schemaType @Double)
    , ("median_income",      schemaType @Double)
    , ("median_house_value", schemaType @Double)
    , ("ocean_proximity",    schemaType @Text)
    ]

lazyResult <- L.run $
    L.scanCsv housingSchema "./data/housing.csv"
    |> L.filter  (F.double "median_income" .>. F.lit 5)
    |> L.derive  "value_per_income"
                 (F.double "median_house_value" / F.double "median_income")
    |> L.select  ["ocean_proximity", "median_house_value", "value_per_income"]
    |> L.take 1000

D.take 5 lazyResult |> D.toMarkdown'
```

> <!-- scripths:mime text/plain -->
> | ocean_proximity<br>Text | median_house_value<br>Double | value_per_income<br>Double |
> | ------------------------|------------------------------|--------------------------- |
> | NEAR BAY                | 452600.0                     | 54365.06029885168          |
> | NEAR BAY                | 358500.0                     | 43185.48678536151          |
> | NEAR BAY                | 352100.0                     | 48515.997464656764         |
> | NEAR BAY                | 341300.0                     | 60480.94132657581          |
> | NEAR BAY                | 75000.0                      | 12258.307046074891         |

### Switching between APIs

The eager, typed, lazy, and typed-lazy APIs share operation names and argument order:

| | Frame ops | Expressions |
|---|---|---|
| Eager | `DataFrame` | `DataFrame.Functions` |
| Typed | `DataFrame.Typed` | `DataFrame.Typed.Functions` |
| Lazy | `DataFrame.Lazy` | `DataFrame.Functions` |
| Typed lazy | `DataFrame.Typed.Lazy` | `DataFrame.Typed.Functions` |

## Documentation

* User guide: https://dataframe.readthedocs.io/en/latest/
* API reference: https://hackage.haskell.org/package/dataframe/docs/DataFrame.html
* [Coming from pandas, Polars, dplyr, or Frames?](docs/coming_from_other_implementations.md)
* [Cookbook (SQL-style patterns)](docs/cookbook.md)
* [Tutorials](docs/tutorial.md)
* Discord: https://discord.gg/8u8SCWfrNC
