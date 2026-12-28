# hyrax

Python bindings for the Haskell [`dataframe`](https://github.com/DataHaskell/dataframe) library. Tabular operations, statistics, and decision-tree training over the Arrow C Data Interface.

## Quickstart

```python
import hyrax as hx

df = hx.read_csv("data/titanic.csv")

adults = (df
    .filter(hx.col("Age") > 0.0)
    .derive("price_per_class", hx.col("Fare") / hx.col("Pclass"))
    .groupBy(["Sex"])
    .aggregate({
        "n":          hx.count(hx.col("Sex")),
        "median_age": hx.median(hx.col("Age")),
        "mean_fare":  hx.mean(hx.col("Fare")),
    }))

# pyarrow.RecordBatch
print(adults.to_pandas())
```

## Decision tree

```python
features = df.filter(hx.col("Age") > 0.0).select(
    ["Survived", "Pclass", "Sex", "Age", "Fare"]
)

clf = hx.DecisionTreeClassifier(max_depth=3, min_samples_split=20).fit(
    features, target="Survived", target_type="int"
)
preds = clf.predict_array(features).to_pylist()
```

## Expressions

```python
hx.col("age")                          # type inferred from source schema
hx.col("price", type=float)            # explicit Python type or string
hx.lit(0.5)
hx.col("a") > hx.col("b") + 1
(hx.col("x") > 0) & (hx.col("y") < 0)
hx.when(cond).then(a).otherwise(b)
expr.cast(float)
```
