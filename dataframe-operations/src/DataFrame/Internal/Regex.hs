-- | Re-export of the pure-Haskell linear-time PikeVM regex engine.
module DataFrame.Internal.Regex (
    regexValid,
    regexMatch,
    regexMatchAll,
    regexMatchSpans,
    regexCapture,
    regexReplace,
) where

import DataFrame.Internal.Data.PackedText.Regex (
    regexCapture,
    regexMatch,
    regexMatchAll,
    regexMatchSpans,
    regexReplace,
    regexValid,
 )
