# Revision history for dataframe-json

## 1.4.0.0
* Update JSON reader/writer for the two-layer `Column` representation in
  `dataframe-core` 2.10.
* Update dependency bounds for `dataframe-core` 2.10 and `dataframe-parsing`
  2.5.

## 1.3.0.0
* Support reading line-delimited JSON (JSONL / NDJSON) files in
  `DataFrame.IO.JSON`.
* Render nested JSON objects and arrays as valid RFC 8259 JSON (instead of
  Haskell `Show` internals such as `fromList`) when displaying or writing
  parsed dataframes to CSV/TSV (via `dataframe-core` 2.9).
* Update dependency bounds for `dataframe-core` 2.9.
* Clean up imports in `DataFrame.IO.JSON`.

## 1.2.1.2
* Improve compile times and add GHC 9.14.1 support.

## 1.2.1.1
* Dependency bound and formatting updates.
