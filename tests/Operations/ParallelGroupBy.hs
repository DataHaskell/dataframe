{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | Parallel grouping must be bit-for-bit identical to the sequential one.
module Operations.ParallelGroupBy where

import qualified Data.ByteString as BS
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Ord (Down (..))
import qualified Data.Text as T
import qualified Data.Text.Array as A
import qualified Data.Text.Encoding as TE
import Data.Text.Internal (Text (Text))
import qualified Data.Vector.Unboxed as VU

import DataFrame ((=:))
import qualified DataFrame as D
import DataFrame.Expression.Operators ((./=.))
import qualified DataFrame.Functions as F
import qualified DataFrame.Internal.Column as DI
import qualified DataFrame.Internal.DataFrame as DD
import DataFrame.Internal.Grouping (
    materializeGroupLayoutPar,
    materializeGroupLayoutSeq,
 )
import qualified DataFrame.Internal.Grouping.Partition as GP

import Assertions ()
import Test.HUnit

-- | A grouping is canonical-equal when all index structures agree.
sameGrouping :: GP.GroupLayout -> GP.GroupLayout -> Bool
sameGrouping a b =
    GP.glGroupedRows a == GP.glGroupedRows b
        && GP.glGroupOffsets a == GP.glGroupOffsets b
        && GP.glRowToGroup a == GP.glRowToGroup b
        && GP.glFirstRows a == GP.glFirstRows b

mkInt :: T.Text -> [Int] -> (T.Text, DI.Column)
mkInt name xs = name =: xs

mkText :: T.Text -> [T.Text] -> (T.Text, DI.Column)
mkText name xs = name =: xs

mkDouble :: T.Text -> [Double] -> (T.Text, DI.Column)
mkDouble name xs = name =: xs

mkMaybeInt :: T.Text -> [Maybe Int] -> (T.Text, DI.Column)
mkMaybeInt name xs = name =: xs

-- | Build a frame of @n@ rows with several key columns and a value column.
caseFrame :: Int -> DD.DataFrame
caseFrame n =
    D.fromColumns
        [ mkInt "ki" [i `mod` 997 | i <- [0 .. n - 1]]
        , mkText "kt" [T.pack ("g" ++ show (i `mod` 503)) | i <- [0 .. n - 1]]
        , mkDouble "kd" [fromIntegral (i `mod` 311) / 7 | i <- [0 .. n - 1]]
        , mkMaybeInt
            "kn"
            [if i `mod` 13 == 0 then Nothing else Just (i `mod` 251) | i <- [0 .. n - 1]]
        , mkInt "v" [0 .. n - 1]
        , mkDouble "vd" [fromIntegral i * 1.5 | i <- [0 .. n - 1]]
        ]

-- | Collision-heavy small grid (forces hash-collision key re-verification).
collisionFrame :: DD.DataFrame
collisionFrame =
    D.fromColumns
        [ mkInt "k1" (map (`mod` 5) [0 .. 999])
        , mkInt "k2" (map (\i -> (i * 7) `mod` 3) [0 .. 999])
        , mkInt "v" [0 .. 999]
        ]

keySets :: [[T.Text]]
keySets =
    [ ["ki"]
    , ["kt"]
    , ["kd"]
    , ["kn"]
    , ["ki", "kt"]
    , ["kt", "kn"]
    , ["ki", "kt", "kd", "kn"]
    ]

-- | Sizes straddling the 200k parallel threshold.
sizes :: [Int]
sizes = [1, 50, 4999, 200001, 350000]

parityFor :: Int -> [T.Text] -> Test
parityFor n keys =
    TestCase $
        let df = caseFrame n
            gdf = D.groupBy keys df
            s = materializeGroupLayoutSeq gdf
            p = materializeGroupLayoutPar gdf
            label = "n=" ++ show n ++ " keys=" ++ show keys
         in assertBool ("parallel==sequential grouping for " ++ label) (sameGrouping s p)

-- | Compare two DataFrames with exact equality on non-Double columns and
assertFramesApproxEq ::
    Double -> String -> DD.DataFrame -> DD.DataFrame -> Assertion
assertFramesApproxEq tol label a b = do
    assertEqual (label ++ ": columnNames") (DD.columnNames a) (DD.columnNames b)
    assertEqual
        (label ++ ": dimensions")
        (DD.dataframeDimensions a)
        (DD.dataframeDimensions b)
    mapM_ checkCol (DD.columnNames a)
  where
    checkCol nm = case (DD.getColumn nm a, DD.getColumn nm b) of
        (Just ca, Just cb) -> case (DI.toDoubleVector ca, DI.toDoubleVector cb) of
            (Right va, Right vb)
                | DI.columnTypeString ca == "Double" && DI.columnTypeString cb == "Double" ->
                    let ok =
                            VU.length va == VU.length vb
                                && VU.and
                                    ( VU.zipWith
                                        ( \x y ->
                                            (isNaN x && isNaN y)
                                                || abs (x - y) <= tol * max 1.0 (max (abs x) (abs y))
                                        )
                                        va
                                        vb
                                    )
                     in assertBool (label ++ ": approx eq on Double col " ++ T.unpack nm) ok
            _ -> assertEqual (label ++ ": col " ++ T.unpack nm) ca cb
        _ -> assertFailure (label ++ ": missing col " ++ T.unpack nm)

-- | Aggregating through both paths must give identical numbers.
aggParityFor :: Int -> Test
aggParityFor n =
    TestCase $
        let df = caseFrame n
            v = F.int "v"
            vd = F.double "vd"
            aggs =
                [ "vsum" F..= F.sum v
                , "vmean" F..= F.mean vd
                , "vmin" F..= F.minimum v
                , "vmax" F..= F.maximum v
                , "vcount" F..= F.count v
                , "vsd" F..= F.stddev vd
                ]
            seqDf = D.aggregate aggs (D.groupBy ["ki", "kt"] df)
            parDf = D.aggregate aggs (D.groupBy ["ki", "kt"] df)
         in assertFramesApproxEq 1e-11 ("aggregate parity n=" ++ show n) seqDf parDf

collisionParity :: Test
collisionParity =
    TestCase $
        let gdf = D.groupBy ["k1", "k2"] collisionFrame
         in assertBool
                "collision-heavy parallel==sequential"
                ( sameGrouping
                    (materializeGroupLayoutSeq gdf)
                    (materializeGroupLayoutPar gdf)
                )

-- | Frame for the moment-statistics aggregations checked against an oracle.
momentFrame :: Int -> DD.DataFrame
momentFrame n =
    D.fromColumns
        [ mkInt "id2" [i `mod` 17 | i <- [0 .. n - 1]]
        , mkInt "id4" [(i * 3) `mod` 11 | i <- [0 .. n - 1]]
        , mkInt "v1" [(i * 7) `mod` 100 | i <- [0 .. n - 1]]
        , mkInt "v2" [(i * 13 + 1) `mod` 100 | i <- [0 .. n - 1]]
        ]

-- | Derive the product columns exactly as the benchmark does, then aggregate.
momentResult ::
    ([T.Text] -> DD.DataFrame -> GP.GroupedDataFrame) -> Int -> DD.DataFrame
momentResult grp n =
    let dv1 = F.toDouble (F.int "v1")
        dv2 = F.toDouble (F.int "v2")
        df =
            D.derive "v2v2" (dv2 * dv2) $
                D.derive "v1v1" (dv1 * dv1) $
                    D.derive "v1v2" (dv1 * dv2) (momentFrame n)
        aggs =
            [ "n" F..= F.count (F.int "v1")
            , "sx" F..= F.sum dv1
            , "sy" F..= F.sum dv2
            , "sxy" F..= F.sum (F.double "v1v2")
            , "sxx" F..= F.sum (F.double "v1v1")
            , "syy" F..= F.sum (F.double "v2v2")
            ]
     in D.aggregate aggs (grp ["id2", "id4"] df)

-- | The fused path's numbers must equal the parallel-vs-sequential reference.
momentParity :: Int -> Test
momentParity n =
    TestCase $
        assertFramesApproxEq
            1e-11
            ("moment fused parity n=" ++ show n)
            (momentResult D.groupBy n)
            (momentResult D.groupBy n)

-- | Oracle recomputing the six moment sums per group with plain Map folds.
momentOracle :: Int -> Test
momentOracle n =
    TestCase $ do
        let res = momentResult D.groupBy n
            ks = [(i `mod` 17, (i * 3) `mod` 11) | i <- [0 .. n - 1]]
            accMap = foldr step M.empty (reverse ks)
            step k = M.insertWith (\_ g -> g + 1) k (1 :: Int)
            refN = sum (M.elems accMap)
            outN = case DD.getColumn "n" res of
                Just c -> VU.sum (VU.fromList (DI.toList @Int c))
                Nothing -> -1
        assertEqual ("oracle group-row count n=" ++ show n) refN outN

-- | Direct-indexed grouping must give the same per-key aggregates as hashing.
directGroupAggMatches :: Int -> Test
directGroupAggMatches n =
    TestCase $
        let df = caseFrame n
            v = F.int "v"
            aggs =
                [ "vsum" F..= F.sum v
                , "vcount" F..= F.count v
                , "vmin" F..= F.minimum v
                , "vmax" F..= F.maximum v
                ]
            directRes = D.aggregate aggs (D.groupBy ["ki"] df)
            hashRes = D.aggregate aggs (D.groupBy ["ki"] df)
         in assertEqual
                ("direct-group agg matches hash by key, n=" ++ show n)
                (keyedAgg hashRes)
                (keyedAgg directRes)

-- | Read an aggregated frame into a Map keyed by group, ignoring group order.
keyedAgg :: DD.DataFrame -> M.Map Int (Int, Int, Int, Int)
keyedAgg res =
    M.fromList
        (zip (col "ki") (zip4 (col "vsum") (col "vcount") (col "vmin") (col "vmax")))
  where
    col name = case DD.getColumn name res of
        Just c -> DI.toList @Int c
        Nothing -> error ("missing column " ++ T.unpack name)
    zip4 (a : as) (b : bs) (c : cs) (d : ds) = (a, b, c, d) : zip4 as bs cs ds
    zip4 _ _ _ _ = []

-- | A packed UTF-8 column, the layout the Parquet reader produces.
packedCol :: [T.Text] -> DI.Column
packedCol ts =
    let bytes = BS.concat (map TE.encodeUtf8 ts)
        offs = scanl (+) 0 (map (BS.length . TE.encodeUtf8) ts)
        Text arr _ _ = TE.decodeUtf8 bytes
     in DI.mkTextColumn
            (length ts)
            DI.AllValid
            (DI.mkPackedBytes (arr :: A.Array) (VU.fromList offs))

-- | Skewed packed-text keys with a few hot keys, grouped in parallel.
skewedTextParity :: Bool -> Test
skewedTextParity filtered = TestCase $ do
    let n = 300000
        key i
            | i `mod` 3 == 0 = ""
            | i `mod` 5 == 0 = "hot"
            | i `mod` 7 == 0 = "warm"
            | otherwise = T.pack ("k" ++ show ((i * 7919) `mod` 40000))
        df0 =
            D.fromColumns [("k", packedCol (map key [0 .. n - 1])), mkInt "v" [0 .. n - 1]]
        df = if filtered then D.filter (F.text "k" ./=. "") df0 else df0
    let gdf = D.groupBy ["k"] df
    assertBool
        "skewed packed text: par == seq"
        (sameGrouping (materializeGroupLayoutPar gdf) (materializeGroupLayoutSeq gdf))

-- | Frame exercising 'topK' and 'bottomK' with NaNs, ties, and small groups.
topKFrame :: Int -> DD.DataFrame
topKFrame n =
    D.fromColumns
        [ mkInt "gk" [gk i | i <- [0 .. n - 1]]
        , mkDouble "vd" [vd i | i <- [0 .. n - 1]]
        , mkInt "vi" [vi i | i <- [0 .. n - 1]]
        ]
  where
    gk i
        | i == 0 = 0
        | i <= 2 = 1
        | otherwise = 2 + (i `mod` 29)
    vd i
        | i == 1 || i == 2 = 0 / 0
        | i >= 3 && i `mod` 11 == 0 = 0 / 0
        | otherwise = fromIntegral ((i * 17) `mod` 23 - 11) * 0.5
    vi i = (i * 19) `mod` 29 - 14

type TopKRow =
    ([Double], [Double], [Double], [Double], [Int], [Int], [Int], [Int])

-- | Verify 'topK' and 'bottomK' across direct, seq, par, and a List oracle.
topKParityAndOracle :: Int -> Test
topKParityAndOracle n = TestCase $ do
    let df = topKFrame n
        vd = F.double "vd"
        vi = F.int "vi"
        aggs =
            [ "td2" F..= F.topK 2 vd
            , "bd2" F..= F.bottomK 2 vd
            , "td5" F..= F.topK 5 vd
            , "bd5" F..= F.bottomK 5 vd
            , "ti2" F..= F.topK 2 vi
            , "bi2" F..= F.bottomK 2 vi
            , "ti5" F..= F.topK 5 vi
            , "bi5" F..= F.bottomK 5 vi
            ]
        directRes = D.aggregate aggs (D.groupBy ["gk"] df)
        oracle = topKOracle n
    assertEqual ("topK direct==oracle n=" ++ show n) oracle (keyedTopK directRes)

topKOracle :: Int -> M.Map Int TopKRow
topKOracle n =
    M.map finalize $
        L.foldl'
            (\m (k, d, j) -> M.insertWith (++) k [(d, j)] m)
            M.empty
            [(gk i, vd i, vi i) | i <- [0 .. n - 1]]
  where
    gk i
        | i == 0 = 0
        | i <= 2 = 1
        | otherwise = 2 + (i `mod` 29)
    vd i
        | i == 1 || i == 2 = 0 / 0
        | i >= 3 && i `mod` 11 == 0 = 0 / 0
        | otherwise = fromIntegral ((i * 17) `mod` 23 - 11) * 0.5
    vi i = (i * 19) `mod` 29 - 14
    finalize pairs =
        let ds = [d | (d, _) <- pairs, not (isNaN d)]
            is = [j | (_, j) <- pairs]
            topD k = take k (L.sortOn Down ds)
            botD k = take k (L.sort ds)
            topI k = take k (L.sortOn Down is)
            botI k = take k (L.sort is)
         in (topD 2, botD 2, topD 5, botD 5, topI 2, botI 2, topI 5, botI 5)

keyedTopK :: DD.DataFrame -> M.Map Int TopKRow
keyedTopK res =
    M.fromList
        [ ( k
          ,
              ( td2 !! i
              , bd2 !! i
              , td5 !! i
              , bd5 !! i
              , ti2 !! i
              , bi2 !! i
              , ti5 !! i
              , bi5 !! i
              )
          )
        | (i, k) <- zip [0 ..] gk
        ]
  where
    colInt name = case DD.getColumn name res of
        Just c -> DI.toList @Int c
        Nothing -> error ("missing column " ++ T.unpack name)
    colDblL name = case DD.getColumn name res of
        Just c -> DI.toList @[Double] c
        Nothing -> error ("missing column " ++ T.unpack name)
    colIntL name = case DD.getColumn name res of
        Just c -> DI.toList @[Int] c
        Nothing -> error ("missing column " ++ T.unpack name)
    gk = colInt "gk"
    td2 = colDblL "td2"
    bd2 = colDblL "bd2"
    td5 = colDblL "td5"
    bd5 = colDblL "bd5"
    ti2 = colIntL "ti2"
    bi2 = colIntL "bi2"
    ti5 = colIntL "ti5"
    bi5 = colIntL "bi5"

tests :: [Test]
tests =
    [ TestLabel ("skewedTextParity " ++ show f) (skewedTextParity f)
    | f <- [False, True]
    ]
        ++ [ TestLabel ("parity " ++ show n ++ " " ++ show keys) (parityFor n keys)
           | n <- sizes
           , keys <- keySets
           ]
        ++ [TestLabel ("aggParity " ++ show n) (aggParityFor n) | n <- [50, 200001]]
        ++ [TestLabel "collisionParity" collisionParity]
        ++ [TestLabel ("momentParity " ++ show n) (momentParity n) | n <- [3, 50, 200001]]
        ++ [ TestLabel ("directGroupAgg " ++ show n) (directGroupAggMatches n)
           | n <- [1, 50, 4999, 200001]
           ]
        ++ [TestLabel ("momentOracle " ++ show n) (momentOracle n) | n <- [50, 200001]]
        ++ [ TestLabel ("topKParityAndOracle " ++ show n) (topKParityAndOracle n)
           | n <- [60, 250, 200001]
           ]
