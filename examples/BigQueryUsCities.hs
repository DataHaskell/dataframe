{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

module Main (main) where

import DataFrame.Sql (sql, sqlUnchecked)
import qualified DataFrame.Sql.ADBC as ADBC
import qualified DataFrame.Sql.DuckDB as DuckDB

main :: IO ()
main = do
    let bq =
            (ADBC.bigQuery "datahaskell")
                { ADBC.bqDatasetId = Just "utility_us"
                , ADBC.bqAuth = ADBC.BqAuthAppDefaultCredentials
                , ADBC.bqLocation = Just "US"
                }

    -- One-shot read from BigQuery into a DataFrame
    cities <-
        ADBC.queryOn
            (ADBC.BigQuery bq)
            [sqlUnchecked|
                SELECT urban_area_code,
                       geo_code,
                       name,
                       area_type,
                       CAST(area_land_meters AS FLOAT64) AS area_land_meters,
                       ST_AsText(city_geom) AS city_wkt
                FROM `bigquery-public-data.utility_us.us_cities_area`
                ORDER BY area_land_meters DESC
                LIMIT 20
            |]

    print cities

    -- Query the fetched DataFrame locally in DuckDB
    summary <-
        DuckDB.query
            [sql|
                SELECT area_type,
                       count(*)                              AS n_cities,
                       round(avg(area_land_meters) / 1e6, 1) AS avg_km2
                FROM #{cities}
                GROUP BY area_type
                ORDER BY avg_km2 DESC
            |]

    print summary
