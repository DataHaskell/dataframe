dataframe
=========

A practical, modern DataFrame library for Haskell.

The API allows you to move between two axes that other dataframe implementations don't let you:

* dynamic, notebook-friendly ergonomics and statically-typed compile-safety for workflows.
* an eager API and deferred query optimization for larger than memory datasets.

``dataframe`` gives lets you do this with a cohesive API backed by an Arrow-compatible columnar engine benchmarked 
against mainstream engines on the `DuckDB Database-like Ops Benchmark <https://duckdblabs.github.io/db-benchmark/>`_.

*******************************
Why use this DataFrame library?
*******************************

There are many dataframe implementations to choose from. In fact, the popular ones (like Polars and DuckDB) are typically the most
obvious choice. But ``dataframe`` brings some unique benefits for to your data pipeline that are inaccessible to
most other languages and ecosystems.

* **Flexible enough to transition from exploration to production** The code you write can transition from scratch code to production code with compile time guarantees fairly easily.
* **Catch bugs before runtime**: if you use typed dataframes then if it compiles then it likely won't crash. You get schema tracking and provenance from the compile without bolting on validation tools.
* **Expressive and composable**: Encourages concise, declarative, and composable data pipelines that read like the logic you're thinking.
* **Interactive-first design**: Familiar syntax, helpful error messages, and sensible defaults make safe exploration enjoyable (not usually the case with Haskell libraries).
* **Works everywhere**: Works seamlessly in both command-line and notebook environments—great for exploration and scripting alike.

Example using typed, pipeline-style dataframe:

.. code-block:: haskell

   -- cabal: build-depends: dataframe == 3.10.0.0, text
   {-# LANGUAGE DataKinds #-}
   {-# LANGUAGE OverloadedStrings #-}

   import qualified DataFrame.Typed as DT
   import Data.Text (Text)
   import Data.Function

   type IrisSchema = '[ '("sepal.width", Double)
                      , '("sepal.length", Double)
                      , '("petal.width", Double)
                      , '("petal.length", Double)
                      , '("variety", Text)]

   df <- DT.readParquet @IrisSchema "./examples/data/iris.parquet"
   df & DT.derive @"petal.area" (DT.col @"petal.width" * DT.col @"petal.length")
      & DT.derive @"sepal.area" (DT.col @"sepal.width" * DT.col @"sepal.length")
      & DT.select @'["petal.area", "sepal.area", "variety"]

Tutorials
---------
*Learn by doing—step-by-step lessons to get you started.*

.. toctree::
   :maxdepth: 1

   quick_start
   tutorial
   using_dataframe_in_a_standalone_script
   exploratory_data_analysis_primer
   intro_to_probability_and_data

How-to Guides
-------------
*Practical guides for accomplishing specific tasks.*

.. toctree::
   :maxdepth: 1

   cookbook
   coming_from_other_implementations
   working_with_nulls

Explanation
-----------
*Understand the concepts and design decisions.*

.. toctree::
   :maxdepth: 1

   dataframes_in_haskell
   haskell_for_data_analysis

Reference
---------
The API is documented in Hackage.
