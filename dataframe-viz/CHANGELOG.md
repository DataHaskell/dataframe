# Revision history for dataframe-viz

## 1.8.0.0
* Update chart/table rendering for the two-layer `Column` representation in
  `dataframe-core` 2.10.
* Update dependency bounds for `dataframe-core` 2.10.

## 1.7.0.0
* Update dependency bounds for `dataframe-core` 2.9.

## 1.6.0.0
* Fix `Plot.histogram` bin counting so each value is counted in its proper
  bin (#243).
* Load Vega scripts in order so charts render reliably in notebooks (#244).
* Give each `Chart.toHtml` output its own unique element ID (#245).
* Improve compile times and add GHC 9.14.1 support.

## 1.5.0.0
* Add composable `DisplayOptions` and value formatting for table rendering.

## 1.4.0.0
* Reject nullable columns at compile time in typed charts and add
  `displayRows`.
