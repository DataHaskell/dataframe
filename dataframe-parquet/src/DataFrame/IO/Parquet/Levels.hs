module DataFrame.IO.Parquet.Levels (
    -- * Stitch functions
    stitchList,
    stitchList2,
    stitchList3,
) where

import qualified Data.Vector as VB
import qualified Data.Vector.Unboxed as VU

-- | (repetition level, definition level, present value).
type Triplet a = (Int, Int, Maybe a)

-- | Stitch a singly-nested list using the repeated node's definition level.
stitchList ::
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VB.Vector a ->
    [Maybe [Maybe a]]
stitchList def1 maxDef repVec defVec values =
    map (listLevel 1 def1 leaf) (rows maxDef repVec defVec values)

-- | Stitch a doubly-nested list column (@maxRep == 2@).
stitchList2 ::
    Int ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VB.Vector a ->
    [Maybe [Maybe [Maybe a]]]
stitchList2 def1 def2 maxDef repVec defVec values =
    map
        (listLevel 1 def1 (listLevel 2 def2 leaf))
        (rows maxDef repVec defVec values)

-- | Stitch a triply-nested list column (@maxRep == 3@).
stitchList3 ::
    Int ->
    Int ->
    Int ->
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VB.Vector a ->
    [Maybe [Maybe [Maybe [Maybe a]]]]
stitchList3 def1 def2 def3 maxDef repVec defVec values =
    map
        (listLevel 1 def1 (listLevel 2 def2 (listLevel 3 def3 leaf)))
        (rows maxDef repVec defVec values)

-- | Group the flat level stream into one triplet group per top-level row.
rows ::
    Int -> VU.Vector Int -> VU.Vector Int -> VB.Vector a -> [[Triplet a]]
rows maxDef repVec defVec = splitAtRepBound 0 . pairWithValsV maxDef repVec defVec

-- | Below @defRep - 1@ a list is null; at @defRep - 1@ it is empty.
listLevel :: Int -> Int -> ([Triplet a] -> r) -> [Triplet a] -> Maybe [r]
listLevel level defRep element grp = case grp of
    (_, d, _) : _
        | d < defRep - 1 -> Nothing
        | d < defRep -> Just []
    _ -> Just (map element (splitAtRepBound level grp))

leaf :: [Triplet a] -> Maybe a
leaf ((_, _, v) : _) = v
leaf [] = Nothing

-- | Zip rep and def levels with present values into triplets.
pairWithValsV ::
    Int ->
    VU.Vector Int ->
    VU.Vector Int ->
    VB.Vector a ->
    [Triplet a]
pairWithValsV maxDef repVec defVec values = go 0 0
  where
    n = VU.length defVec
    go i j
        | i >= n = []
        | otherwise =
            let r = VU.unsafeIndex repVec i
                d = VU.unsafeIndex defVec i
             in if d == maxDef
                    then (r, d, Just (VB.unsafeIndex values j)) : go (i + 1) (j + 1)
                    else (r, d, Nothing) : go (i + 1) j

-- | Group a flat triplet list into rows.
splitAtRepBound :: Int -> [Triplet a] -> [[Triplet a]]
splitAtRepBound _ [] = []
splitAtRepBound bound (t : ts) =
    let (rest, remaining) = span (\(r, _, _) -> r > bound) ts
     in (t : rest) : splitAtRepBound bound remaining
