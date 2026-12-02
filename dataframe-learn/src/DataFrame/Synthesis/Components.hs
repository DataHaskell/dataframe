-- | Component discovery: abstract the sub-program a corpus repeats most.
module DataFrame.Synthesis.Components (
    PruningMode (..),
    ComponentConfig (..),
    defaultComponentConfig,
    Corpus,
    corpusOf,
    corpusWeight,
    corpusSources,
    corpusPrograms,
    Component (..),
    findComponent,
    matchUpperBound,
) where

import DataFrame.Synthesis.Engine.Components
