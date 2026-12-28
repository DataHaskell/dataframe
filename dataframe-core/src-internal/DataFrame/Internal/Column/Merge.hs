{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Concatenation of per-chunk 'Column's and text chunks over PhysicalArray.
module DataFrame.Internal.Column.Merge (
    TextChunk (..),
    concatColumns,
    mergeTextChunks,
    freezeTextChunkColumn,
    tcRows,
) where

import qualified Data.Text.Array as A
import qualified Data.Vector.Unboxed as VU
import qualified Data.Vector.Unboxed.Mutable as VUM

import Control.Monad (foldM_)
import Control.Monad.ST (runST)
import DataFrame.Internal.Column.Base (
    Column (..),
    mkTextColumn,
 )
import DataFrame.Internal.Column.Bits (
    ValidityMask (..),
    concatValidityMasks,
 )
import DataFrame.Internal.Column.Operations.Combine (concatColumns)
import DataFrame.Internal.Column.Physical (
    mkPackedBytes,
 )

data TextChunk = TextChunk
    { tcBytes :: !A.Array
    , tcUsed :: !Int
    , tcOffsets :: !(VU.Vector Int)
    , tcValidity :: !ValidityMask
    }

tcRows :: TextChunk -> Int
tcRows c = VU.length (tcOffsets c) - 1

freezeTextChunkColumn :: TextChunk -> Column
freezeTextChunkColumn (TextChunk arr _used offs vm) =
    let !n = VU.length offs - 1
     in mkTextColumn n vm (mkPackedBytes arr offs)

mergeTextChunks :: [TextChunk] -> Column
mergeTextChunks [] = error "DataFrame.Internal.Column.Merge.mergeTextChunks: empty list"
mergeTextChunks [c] = freezeTextChunkColumn c
mergeTextChunks cs = runST $ do
    let totalBytes = sum (map tcUsed cs)
        totalRows = sum (map tcRows cs)
    arr <- A.new (max 1 totalBytes)
    offs <- VUM.unsafeNew (totalRows + 1)
    VUM.unsafeWrite offs 0 0
    let splice !byteBase !rowBase c = do
            let !n = tcRows c
                co = tcOffsets c
                writeOffs !i
                    | i > n = pure ()
                    | otherwise = do
                        VUM.unsafeWrite offs (rowBase + i) (byteBase + VU.unsafeIndex co i)
                        writeOffs (i + 1)
            A.copyI (tcUsed c) arr byteBase (tcBytes c) 0
            writeOffs 1
            pure (byteBase + tcUsed c, rowBase + n)
    foldM_ (\(b, r) c -> splice b r c) (0, 0) cs
    farr <- A.unsafeFreeze arr
    foffs <- VU.unsafeFreeze offs
    let !vm = concatValidityMasks [(tcRows c, tcValidity c) | c <- cs]
    pure (mkTextColumn totalRows vm (mkPackedBytes farr foffs))
