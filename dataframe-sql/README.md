<!-- scripths: 0.5.5.0 -->

<!--
  This file is a runnable scripths notebook for dataframe-sql.
  Every ```haskell block below executes in order in a single shared session.

  Render outputs in place from the repo root with:
      scripths dataframe-sql/README.md -o dataframe-sql/README.md
  (Blocks tagged ```text are illustrative compile-error demos and are not run.)
-->

# dataframe-sql

Ergonomic, SQL-injection-safe `[sql| ... |]` quasiquoters and a columnar DuckDB backend for the [`dataframe`](../README.md) ecosystem.

> **This README is a runnable [scripths](https://github.com/DataHaskell/scripths) notebook.** Every Haskell block runs top-to-bottom in one shared session against [`./data/iris.parquet`](../data/iris.parquet).

## Overview

`dataframe-sql` eliminates the boilerplate of running DuckDB queries against files and in-memory `DataFrame`s:

* **Multi-line `[sql| ... |]` and `[sqlFrag| ... |]` quasiquoters** with a single `#{expr}` interpolation syntax.
* **Type-directed, SQL-injection-safe splicing**:
  * Scalar values (`Int`, `Int64`, `Word`, `Word64`, `Double`, `Text`, `String`, `Bool`, `Day`, `UTCTime`, `ByteString`, `Maybe a`) are always bound as prepared-statement parameters (`$1, $2, ...`).
  * In-memory `DataFrame` and `TypedDataFrame cols` values are exposed directly in `FROM #{df}` via DuckDB's Arrow C Data Interface—no disk I/O and no row-by-row marshaling.
  * Composable `SqlFragment` values splice inline while preserving their own bound parameters and table bindings.
  * Dynamic column/table identifiers use `ident colName` (safely double-quoted).
* **Compile-time SQL syntax validation** backed by DuckDB's native SQL parser (`duckdb_v2_parse_sql`), catching typos before runtime without requiring runtime tables to exist.
* **Columnar Arrow path in both directions**: Results stream into `DataFrame` via `ArrowArrayStream` (preserving column schemas even on 0-row results), with opt-in `TypedDataFrame cols` validation via `queryTyped` / `tryQueryTyped`.
* **Zero-ceremony Sabela integration**: Declaring `dataframe-sql` in a Sabela notebook automatically enables `QuasiQuotes`, imports `DuckDB` / `sql` / `sqlFrag`, opens a shared in-memory session connection, and tracks `#{...}` splices reactively.

## Install

Add `dataframe-sql` to your `build-depends` (requires GHC 9.6+ / `base >= 4.18`):

```cabal
build-depends:
    base >= 4.18 && < 5,
    dataframe,
    dataframe-sql
```

## Quick Start

Import `DataFrame.Sql.DuckDB` qualified and bring `sql` (and optionally `sqlFrag`) into scope:

```haskell
-- cabal: build-depends: dataframe, dataframe-sql, text
-- cabal: default-extensions: DataKinds, OverloadedStrings, QuasiQuotes, TypeApplications
import Data.Int (Int64)
import Data.Text (Text)
import qualified DataFrame as D
import DataFrame.Sql.DuckDB (SqlFragment, ident, sql, sqlFrag, sqlUnchecked)
import qualified DataFrame.Sql.DuckDB as DuckDB
import qualified DataFrame.Typed as DT

minWidth = 3.5 :: Double

wide <- DuckDB.query [sql|
    SELECT "sepal.length" AS sepal_length,
           "sepal.width"  AS sepal_width,
           "petal.length" AS petal_length,
           variety
    FROM './data/iris.parquet'
    WHERE "sepal.width" > #{minWidth}
    ORDER BY sepal_width DESC
    LIMIT 5
  |]

D.toMarkdown' wide
```

> <!-- scripths:mime text/plain -->
> | sepal_length<br>Double | sepal_width<br>Double | petal_length<br>Double | variety<br>Text |
> | -----------------------|-----------------------|------------------------|---------------- |
> | 5.7                    | 4.4                   | 1.5                    | Setosa          |
> | 5.5                    | 4.2                   | 1.4                    | Setosa          |
> | 5.2                    | 4.1                   | 1.5                    | Setosa          |
> | 5.8                    | 4.0                   | 1.2                    | Setosa          |
> | 5.4                    | 3.9                   | 1.3                    | Setosa          |

## Querying In-Memory `DataFrame`s (`FROM #{df}`)

Splice any Haskell `DataFrame` directly into `FROM #{df}` (or `JOIN #{df2}`). `dataframe-sql` exports it over the Arrow C Data Interface into a scoped DuckDB table scan—no temporary files or catalog mutations:

```haskell
top5 = D.take 5 wide

summary <- DuckDB.query [sql|
    SELECT variety,
           round(avg(petal_length), 2) AS mean_petal,
           count(*)                    AS n
    FROM #{top5}
    GROUP BY variety
    ORDER BY mean_petal DESC
  |]

D.toMarkdown' summary
```

> <!-- scripths:mime text/plain -->
> | variety<br>Text | mean_petal<br>Double | n<br>Int64 |
> | ----------------|----------------------|----------- |
> | Setosa          | 1.38                 | 5          |

## Composable Fragments & Dynamic Identifiers

Build reusable predicates with `[sqlFrag| ... |]` and quote dynamic column/table names safely with `ident`:

```haskell
filterByVariety :: Maybe Text -> SqlFragment
filterByVariety Nothing  = [sqlFrag| TRUE |]
filterByVariety (Just v) = [sqlFrag| variety = #{v} |]

col = ident "petal.length"
flt = filterByVariety (Just "Setosa")

setosa <- DuckDB.query [sql|
    SELECT variety,
           round(avg(#{col}), 2) AS avg_len,
           count(*)              AS n
    FROM './data/iris.parquet'
    WHERE #{flt}
    GROUP BY variety
  |]

D.toMarkdown' setosa
```

> <!-- scripths:mime text/plain -->
> | variety<br>Text | avg_len<br>Double | n<br>Int64 |
> | ----------------|-------------------|----------- |
> | Setosa          | 1.46              | 50         |

If you need to splice a multi-clause dynamic tail (such as an optional `ORDER BY ... LIMIT ...` fragment that cannot parse as a single identifier placeholder), use `[sqlUnchecked| ... |]`:

```haskell
tailClause = [sqlFrag| ORDER BY variety DESC LIMIT 2 |]

varieties <- DuckDB.query [sqlUnchecked|
    SELECT DISTINCT variety
    FROM './data/iris.parquet'
    #{tailClause}
  |]

D.toMarkdown' varieties
```

> <!-- scripths:mime text/plain -->
> | variety<br>Text |
> | --------------- |
> | Virginica       |
> | Versicolor      |

## Schema-Checked `TypedDataFrame` Results

Use `queryTyped @Cols` (or `tryQueryTyped @Cols` for `Either Text`) to validate the returned columns and types at runtime, and splice `TypedDataFrame` values back into DuckDB with `FROM #{tdf}`:

```haskell
type VarietyCounts =
    '[ '("variety", Text)
     , '("n", Int64)
     ]

typedCounts <- DuckDB.queryTyped @VarietyCounts [sql|
    SELECT variety, count(*) AS n
    FROM './data/iris.parquet'
    GROUP BY variety
    ORDER BY variety
  |]

D.toMarkdown' (DT.thaw typedCounts)
```

> <!-- scripths:mime text/plain -->
> | variety<br>Text | n<br>Int64 |
> | ----------------|----------- |
> | Setosa          | 50         |
> | Versicolor      | 50         |
> | Virginica       | 50         |

```haskell
total <- DuckDB.query [sql|
    SELECT CAST(sum(n) AS BIGINT) AS total_rows
    FROM #{typedCounts}
  |]

D.toMarkdown' total
```

> <!-- scripths:mime text/plain -->
> | total_rows<br>Int64 |
> | ------------------- |
> | 150                 |

> **Note on numeric types:** Arrow fixed-width signed integers (`TINYINT` / `SMALLINT` / `INTEGER` / `BIGINT`) decode directly to `Int8` / `Int16` / `Int32` / `Int64`. DuckDB `HUGEINT` results (such as `SUM(BIGINT)`) are exported over Arrow as `Decimal128(38, 0)` and decoded as `Double`; use `CAST(sum(...) AS BIGINT)` when you want an `Int64` column in a `TypedDataFrame`.

## Connections & DDL Statements

`DuckDB.query` and `DuckDB.exec` use a fresh `:memory:` connection per call by default. To persist temporary tables, `ATTACH` databases, or run transactions across multiple queries, open a connection with `withConnection` (or wrap an existing `duckdb-simple` connection via `wrapConnection`):

```haskell
DuckDB.withConnection ":memory:" $ \conn -> do
    DuckDB.execWith conn [sql|
        CREATE TEMP TABLE metrics (label VARCHAR, value BIGINT)
    |]
    DuckDB.execWith conn [sql|
        INSERT INTO metrics VALUES ('a', 10), ('b', 25), ('c', 15)
    |]
    res <- DuckDB.queryWith conn [sql|
        SELECT count(*) AS n, CAST(sum(value) AS BIGINT) AS total
        FROM metrics
    |]
    putStrLn (D.toMarkdown' res)
```

> <!-- scripths:mime text/plain -->
> | n<br>Int64 | total<br>Int64 |
> | -----------|--------------- |
> | 3          | 50             |

For interactive sessions (such as Sabela), `withDefaultConnection` / `setDefaultConnection` binds a shared session connection so bare `DuckDB.query` and `DuckDB.exec` calls reuse it automatically.

## Compile-Time SQL Syntax Checking

`[sql| ... |]` validates SQL syntax at compile time using DuckDB's parser. Invalid SQL fails during compilation with file/line diagnostics:

```text
bad = [sql| SELEC * FORM 'data/iris.parquet' |]
```

```text
Main.hs:12:7: SQL syntax error:
Parser Error: syntax error at or near "SELEC"
```

## API Summary

| Symbol | Module | Purpose |
|---|---|---|
| `[sql\| ... \|]` | `DataFrame.Sql.DuckDB` / `Quote` | Compile-time validated `SqlQuery` quasiquoter |
| `[sqlUnchecked\| ... \|]` | `DataFrame.Sql.DuckDB` / `Quote` | Unchecked `SqlQuery` quasiquoter for multi-clause fragments |
| `[sqlFrag\| ... \|]` | `DataFrame.Sql.DuckDB` / `Quote` | Composable `SqlFragment` quasiquoter |
| `ident` / `unsafeRaw` | `DataFrame.Sql.DuckDB` / `Query` | Safe double-quoted identifier / raw SQL escape hatch |
| `DuckDB.query` / `queryWith` | `DataFrame.Sql.DuckDB` | Execute query into a dynamic `DataFrame` |
| `DuckDB.queryTyped` / `tryQueryTyped` | `DataFrame.Sql.DuckDB` | Execute query into a schema-checked `TypedDataFrame cols` |
| `DuckDB.exec` / `execWith` | `DataFrame.Sql.DuckDB` | Execute DDL / DML / `ATTACH` / `COPY` statements |
| `DuckDB.withConnection` / `open` / `close` | `DataFrame.Sql.DuckDB` | Manage thread-safe DuckDB connections |
| `DuckDB.wrapConnection` / `withRawConnection` | `DataFrame.Sql.DuckDB` | Interoperate with `duckdb-simple` `Connection`s |
| `DuckDB.withDefaultConnection` / `setDefaultConnection` | `DataFrame.Sql.DuckDB` | Configure a shared default connection for interactive sessions |
