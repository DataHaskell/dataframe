<!-- scripths: 0.5.5.0 -->

<!--
  Runnable scripths notebook for dataframe-sql.
  Regenerate from the repo root with:
      scripths dataframe-sql/README.md -o dataframe-sql/README.md
-->

# dataframe-sql

SQL quasiquoters (`[sql| ... |]`, `[ducksql| ... |]`, and `[sqlFrag| ... |]`) with DuckDB and Apache Arrow ADBC backends for [`dataframe`](../README.md).

`[ducksql| ... |]` checks DuckDB syntax at compile time using DuckDB's parser; `[sql| ... |]` is dialect-agnostic for PostgreSQL, BigQuery, Snowflake, SQLite, Flight SQL, or dynamic multi-clause queries. In both, `#{expr}` binds scalars as prepared-statement parameters, splices in-memory `DataFrame`s into `FROM #{df}` over the Arrow C Data Interface (DuckDB), and inlines composable `SqlFragment` values.

Supported databases:

| Database | Module | Driver / helper |
|---|---|---|
| DuckDB (in-process) | `DataFrame.Sql.DuckDB` | `DuckDB.query`, `DuckDB.withConnection` |
| DuckDB (via ADBC) | `DataFrame.Sql.ADBC` | `ADBC.DuckDB (ADBC.duckDBMemory)` / `ADBC.duckDBFile` |
| PostgreSQL | `DataFrame.Sql.ADBC` | `ADBC.Postgres (ADBC.postgres uri)` |
| SQLite | `DataFrame.Sql.ADBC` | `ADBC.SQLite ADBC.sqliteMemory` / `ADBC.sqliteFile` |
| BigQuery | `DataFrame.Sql.ADBC` | `ADBC.BigQuery (ADBC.bigQuery projectId)` |
| Snowflake | `DataFrame.Sql.ADBC` | `ADBC.Snowflake (ADBC.snowflake uri)` |
| Arrow Flight SQL | `DataFrame.Sql.ADBC` | `ADBC.FlightSQL (ADBC.flightSQL uri)` |
| Any ADBC driver | `DataFrame.Sql.ADBC` | `ADBC.driverSpec` |

Both backends implement `SqlBackend` in `DataFrame.Sql`, so `queryWith`, `queryTypedWith`, `execWith`, `forQueryBatches`, and `foldQueryWith` work across any connection.

## Install

Requires GHC 9.6+ (`base >= 4.18`):

```cabal
build-depends:
    base >= 4.18 && < 5,
    dataframe,
    dataframe-sql
```

## Querying files (DuckDB)

```haskell
-- cabal: build-depends: dataframe, dataframe-sql, text
-- cabal: default-extensions: DataKinds, OverloadedStrings, QuasiQuotes, TypeApplications
import Data.Int (Int64)
import Data.Text (Text)
import qualified DataFrame as D
import DataFrame.Sql.DuckDB (SqlFragment, ducksql, ident, sqlFrag)
import qualified DataFrame.Sql.DuckDB as DuckDB
import qualified DataFrame.Typed as DT

minWidth = 3.5 :: Double

wide <- DuckDB.query [ducksql|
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

## Querying in-memory DataFrames

Splice any `DataFrame` or `TypedDataFrame` into `FROM #{df}` or `JOIN #{df2}`. DuckDB reads it over the Arrow C Data Interface without writing temporary files:

```haskell
top5 = D.take 5 wide

summary <- DuckDB.query [ducksql|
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

## Fragments and dynamic identifiers

Use `[sqlFrag| ... |]` for reusable predicates and `ident` for safely quoted column or table names. For multi-clause dynamic tails (such as optional `ORDER BY ... LIMIT ...`), use `[sql| ... |]`.

```haskell
filterByVariety :: Maybe Text -> SqlFragment
filterByVariety Nothing  = [sqlFrag| TRUE |]
filterByVariety (Just v) = [sqlFrag| variety = #{v} |]

col = ident "petal.length"
flt = filterByVariety (Just "Setosa")

setosa <- DuckDB.query [ducksql|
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

## Typed results

`queryTyped @Cols` (or `tryQueryTyped @Cols` for `Either Text`) checks column names and types against a schema at runtime:

```haskell
type VarietyCounts =
    '[ '("variety", Text)
     , '("n", Int64)
     ]

typedCounts <- DuckDB.queryTyped @VarietyCounts [ducksql|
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

Note: DuckDB `HUGEINT` results (such as `SUM(BIGINT)`) decode as `Double` over Arrow; use `CAST(sum(...) AS BIGINT)` if you want `Int64`.

## Connections and DDL

`DuckDB.query` and `DuckDB.exec` open a fresh `:memory:` connection per call. Use `withConnection` to keep temp tables, `ATTACH`ed databases, or transactions across calls (or `withDefaultConnection` / `setDefaultConnection` for a shared REPL/notebook session):

```haskell
DuckDB.withConnection ":memory:" $ \conn -> do
    DuckDB.execWith conn [ducksql|
        CREATE TEMP TABLE metrics (label VARCHAR, value BIGINT)
    |]
    DuckDB.execWith conn [ducksql|
        INSERT INTO metrics VALUES ('a', 10), ('b', 25), ('c', 15)
    |]
    res <- DuckDB.queryWith conn [ducksql|
        SELECT count(*) AS n, CAST(sum(value) AS BIGINT) AS total
        FROM metrics
    |]
    putStrLn (D.toMarkdown' res)
```

> <!-- scripths:mime text/plain -->
> | n<br>Int64 | total<br>Int64 |
> | -----------|--------------- |
> | 3          | 50             |

## ADBC (PostgreSQL, SQLite, BigQuery, Snowflake, Flight SQL)

`DataFrame.Sql.ADBC` connects to external databases through Apache Arrow ADBC and streams results directly into `DataFrame`s.

PostgreSQL:

```text
import DataFrame.Sql (sql)
import qualified DataFrame.Sql.ADBC as ADBC

let pg = ADBC.Postgres (ADBC.postgres "postgresql://user:pass@localhost:5432/mydb")
rows <- ADBC.queryOn pg [sql|
    SELECT id, region, amount
    FROM orders
    WHERE amount > #{minAmount}
  |]
```

BigQuery and local DuckDB:

```text
import DataFrame.Sql (ducksql, sql)
import qualified DataFrame.Sql.ADBC as ADBC
import qualified DataFrame.Sql.DuckDB as DuckDB

let bq = (ADBC.bigQuery "my-project")
            { ADBC.bqDatasetId = Just "utility_us"
            , ADBC.bqAuth      = ADBC.BqAuthAppDefaultCredentials
            , ADBC.bqLocation  = Just "US"
            }

cities <- ADBC.queryOn (ADBC.BigQuery bq) [sql|
    SELECT name, area_type, CAST(area_land_meters AS FLOAT64) AS area_land_meters
    FROM `bigquery-public-data.utility_us.us_cities_area`
    ORDER BY area_land_meters DESC
    LIMIT 20
  |]

summary <- DuckDB.query [ducksql|
    SELECT area_type, count(*) AS n_cities
    FROM #{cities}
    GROUP BY area_type
  |]
```

For multiple statements, bulk ingestion, or streaming batches, open a connection with `withConnectionOn`:

```text
ADBC.withConnectionOn (ADBC.SQLite ADBC.sqliteMemory) $ \conn -> do
    _ <- ADBC.ingestWith conn (ADBC.tableRef "sales") ADBC.IngestCreate salesDf
    ADBC.forQueryBatches conn [sql| SELECT * FROM sales |] $ \batch ->
        print (D.dimensions batch)
```

## Compile-time syntax checks

Invalid SQL in `[ducksql| ... |]` fails during compilation:

```text
bad = [ducksql| SELEC * FORM 'data/iris.parquet' |]
-- Main.hs:12:7: SQL syntax error:
-- Parser Error: syntax error at or near "SELEC"
```
