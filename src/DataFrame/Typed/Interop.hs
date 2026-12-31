-- | Typed display, rendering and record helpers mirroring "DataFrame".
module DataFrame.Typed.Interop (
    -- * Display and rendering
    display,
    prettyPrint,
    prettyPrintWidth,
    toMarkdown,
    toMarkdown',
    toCsv,
    toCsv',
    toSeparated,

    -- * Records
    fromRecords,
    toRecords,
) where

import DataFrame.Display (DisplayOptions)
import qualified DataFrame.Display as Display
import DataFrame.Typed.Core (
    TypedDataFrame,
    fromRecords,
    prettyPrint,
    prettyPrintWidth,
    thaw,
    toCsv,
    toCsv',
    toMarkdown,
    toMarkdown',
    toRecords,
    toSeparated,
 )

-- | Print the frame with the given options.
display :: DisplayOptions -> TypedDataFrame cols -> IO ()
display opts = Display.display opts . thaw
