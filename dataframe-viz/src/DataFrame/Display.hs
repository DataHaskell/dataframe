module DataFrame.Display (
    -- * Display options and format types
    D.DisplayOptions (..),
    D.DisplayOption,
    D.FloatFormat (..),
    D.IntFormat (..),
    D.NestedFormat (..),
    D.defaultDisplayOptions,
    D.applyDisplayOptions,

    -- * Truncation & expansion options
    D.rows,
    D.allRows,
    D.cols,
    D.allCols,
    D.cellWidth,
    D.allWidth,
    D.noTruncate,

    -- * Value formatting options
    D.withFloatFormat,
    D.fixed,
    D.scientific,
    D.significant,
    D.percent,
    D.fraction,
    D.mixedFraction,
    D.thousands,
    D.withIntFormat,
    D.withNestedFormat,
    D.nestedSchema,
    D.withNullText,
    D.withFooter,
    D.noFooter,
    D.formatType,
    D.formatCol,
    D.formatColFloat,
    D.formatColInt,

    -- * Pure renderers
    D.toTextWith,
    D.toMarkdownWith,

    -- * Terminal display actions
    display,
    displayWith,
    displayRows,
    displayCols,
    displayAllCols,
    displayWide,
    displayAll,
    displayFull,
) where

import qualified Data.Text.IO as T
import DataFrame.Display.Terminal.PrettyPrint (RenderFormat (..))
import qualified DataFrame.Internal.DataFrame as D

-- | Render a 'DataFrame' to stdout according to 'D.DisplayOptions'.
display :: D.DisplayOptions -> D.DataFrame -> IO ()
display opts = T.putStrLn . D.renderWith Plain opts

-- | Render a 'DataFrame' to stdout with composable 'D.DisplayOption's.
displayWith :: [D.DisplayOption] -> D.DataFrame -> IO ()
displayWith opts = display (D.applyDisplayOptions opts D.defaultDisplayOptions)

-- | Display up to @n@ rows with default column and width caps.
displayRows :: Int -> D.DataFrame -> IO ()
displayRows n = displayWith [D.rows n]

-- | Display up to @n@ columns with default row and width caps.
displayCols :: Int -> D.DataFrame -> IO ()
displayCols n = displayWith [D.cols n]

-- | Display all columns (expanding collapsed columns) with default row cap.
displayAllCols :: D.DataFrame -> IO ()
displayAllCols = displayWith [D.allCols]

-- | Alias for 'displayAllCols'.
displayWide :: D.DataFrame -> IO ()
displayWide = displayAllCols

-- | Display all columns and unclipped cells with the default row cap.
displayFull :: D.DataFrame -> IO ()
displayFull = displayWith [D.allCols, D.allWidth]

-- | Display every row, every column, and unclipped cells.
displayAll :: D.DataFrame -> IO ()
displayAll = displayWith [D.noTruncate]
