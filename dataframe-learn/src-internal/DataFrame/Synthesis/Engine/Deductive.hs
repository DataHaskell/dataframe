{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | Top-down FlashFill-style deductive decomposition for string and int specs.
module DataFrame.Synthesis.Engine.Deductive (
    synthesizeTextDeductive,
    synthesizeIntFromTextDeductive,
    synthesizeBankConcatDAG,
    alignSplitLines,
) where

import qualified Data.Char as Char
import qualified Data.List as L
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes)
import qualified Data.Maybe as Maybe
import qualified Data.Set as S
import qualified Data.Text as T
import qualified Data.Vector as V

import qualified DataFrame.Functions as F
import DataFrame.Internal.Column (toVector)
import DataFrame.Internal.DataFrame (DataFrame, getColumn)
import DataFrame.Internal.Expression (
    Expr (..),
    MatchBoundary (..),
    Occurrence (..),
    foldChildren,
 )
import DataFrame.Synthesis.Engine.Constants (
    mineDateFormats,
    mineDelimiters,
 )
import DataFrame.Synthesis.Engine.Types (BankEntry (..), evalVectorOn)

-- | Synthesize Text expressions from (possibly partial) input/output examples.
synthesizeTextDeductive ::
    DataFrame ->
    [T.Text] ->
    [(Int, T.Text)] ->
    [Expr T.Text]
synthesizeTextDeductive df inputCols labelled
    | null labelled || null textCols = []
    | otherwise =
        L.nubBy (\a b -> show a == show b) $
            filter matchesLabelled allCandidates
  where
    textCols :: [(T.Text, V.Vector T.Text)]
    textCols =
        catMaybes
            [ case getColumn nm df of
                Just col -> case toVector @T.Text @V.Vector col of
                    Right vec -> Just (nm, vec)
                    Left _ -> Nothing
                Nothing -> Nothing
            | nm <- inputCols
            ]
    labelOuts = map snd labelled
    matchesLabelled expr = case evalVectorOn @T.Text df expr of
        Nothing -> False
        Just outVec ->
            all (\(idx, want) -> idx < V.length outVec && (outVec V.! idx) == want) labelled
    allCandidates =
        directAtomics
            ++ numericCutCandidates
            ++ dateTimeCutCandidates
            ++ prefixSuffixDecomp
            ++ twoPartConcats
            ++ formattedNameCandidates
    -- Single-column atomic extractors and case transforms.
    directAtomics = concatMap (atomicsForCol True) textCols
    atomicsForCol includeCase (nm, colVec) =
        let c = Col nm :: Expr T.Text
            colList = V.toList colVec
            colDelims = mineDelimiters (colList ++ labelOuts)
            dateOps =
                [ F.reformatDate f1 f2 c
                | (f1, f2) <- mineDateFormats colList labelOuts
                ]
            splits =
                [ F.splitIndex d i c
                | d <- take 8 colDelims
                , i <- [0, 1, 2 :: Int]
                ]
            nestedSplits =
                [ F.splitIndex d2 0 (F.splitIndex d1 1 c)
                | d1 <- take 5 colDelims
                , d2 <- take 5 colDelims
                , d1 /= d2
                ]
            posSlices =
                [ F.substring (Lit 0) (Lit 1) c
                , F.substring
                    (F.positionOf Last " " AfterMatch c)
                    (F.textLength c)
                    c
                , F.substring
                    (F.positionOf First " " BeforeMatch c)
                    (F.textLength c)
                    c
                , F.substring
                    (Lit 0)
                    (F.positionOf First " " BeforeMatch c)
                    c
                ]
                    ++ bracketSlices colList c
            rawBase =
                [c, F.strip c, F.collapseSpaces c, F.digits c]
                    ++ dateOps
                    ++ splits
                    ++ nestedSplits
                    ++ posSlices
            cased e =
                [ e
                , F.toLower e
                , F.toUpper e
                , F.toTitle e
                , capitalizeFirst e
                ]
         in if includeCase then concatMap cased rawBase else rawBase
    bracketSlices colList c =
        catMaybes
            [ if any (T.isInfixOf "[") colList && any (T.isInfixOf "]") colList
                then
                    Just
                        ( F.substring
                            (F.positionOf First "\\[" AfterMatch c)
                            (F.positionOf Last "\\]" BeforeMatch c)
                            c
                        )
                else Nothing
            , if any (T.isInfixOf "(") colList && any (T.isInfixOf ")") colList
                then
                    Just
                        ( F.substring
                            (F.positionOf First "\\(" AfterMatch c)
                            (F.positionOf Last "\\)" BeforeMatch c)
                            c
                        )
                else Nothing
            ]
    capitalizeFirst e =
        F.appendText
            (F.toUpper (F.substring (Lit 0) (Lit 1) e))
            (F.toLower (F.substring (Lit 1) (F.textLength e) e))
    -- Strip common constant prefix and/or suffix, then solve the middle!
    lcp a b = T.pack (map fst (takeWhile (uncurry (==)) (T.zip a b)))
    lcs a b = T.reverse (lcp (T.reverse a) (T.reverse b))
    commonPre = L.foldl1' lcp labelOuts
    commonSuf =
        let stripped = map (T.drop (T.length commonPre)) labelOuts
         in if any T.null stripped then "" else L.foldl1' lcs stripped
    prefixSuffixDecomp
        | T.null commonPre && T.null commonSuf = []
        | all (T.null . snd) midTargets = []
        | otherwise =
            let wrapMid m =
                    let withPre =
                            if T.null commonPre
                                then m
                                else F.appendText (Lit commonPre) m
                     in if T.null commonSuf
                            then withPre
                            else F.appendText withPre (Lit commonSuf)
                smallAtomics = concatMap (atomicsForCol True) textCols
                matchingMids =
                    [ e
                    | e <- smallAtomics
                    , Just vec <- [evalVectorOn @T.Text df e]
                    , all (\(idx, want) -> (vec V.! idx) == want) midTargets
                    ]
             in map wrapMid matchingMids
      where
        preLen = T.length commonPre
        sufLen = T.length commonSuf
        midTargets =
            [ (idx, T.dropEnd sufLen (T.drop preLen out))
            | (idx, out) <- labelled
            ]
    -- Two-piece concatenations like toLower(sub 0 1 s) <> toLower(split).
    twoPartConcats =
        concatMap buildTwoParts textCols
      where
        buildTwoParts (nm, _) =
            let c = Col nm :: Expr T.Text
                initials =
                    [ F.substring (Lit 0) (Lit 1) c
                    , F.toLower (F.substring (Lit 0) (Lit 1) c)
                    , F.toUpper (F.substring (Lit 0) (Lit 1) c)
                    ]
                words1 =
                    [ F.splitIndex " " 1 c
                    , F.toLower (F.splitIndex " " 1 c)
                    , F.toUpper (F.splitIndex " " 1 c)
                    , F.toTitle (F.splitIndex " " 1 c)
                    , F.toLower
                        ( F.substring
                            (F.positionOf Last " " AfterMatch c)
                            (F.textLength c)
                            c
                        )
                    ]
             in [F.appendText a b | a <- initials, b <- words1]
    -- Name templates ("Last, F." with both toTitle and capitalizeFirst).
    formattedNameCandidates
        | not (all (\(_, o) -> T.any (not . Char.isAlphaNum) o) labelled) = []
        | otherwise =
            concatMap nameFormatsFor textCols
      where
        nameFormatsFor (nm, _) =
            let c = Col nm :: Expr T.Text
                lastSpaceWord =
                    F.substring
                        (F.positionOf Last " " AfterMatch c)
                        (F.textLength c)
                        c
                secondWord = F.splitIndex " " 1 c
                firstInitial = F.toUpper (F.substring (Lit 0) (Lit 1) c)
                surnames =
                    [ F.toTitle lastSpaceWord
                    , capitalizeFirst lastSpaceWord
                    , F.toTitle secondWord
                    , capitalizeFirst secondWord
                    ]
                seps = [", ", " ", ". "]
                endings = [".", ""]
             in [ F.concatText [sur, Lit sep, firstInitial, Lit end]
                | sur <- surnames
                , sep <- seps
                , end <- endings
                ]
    -- E7: Typed Number parse / round(offset, step, mode) / format cuts.
    numericCutCandidates = concatMap numericCutsForCol textCols
    numericCutsForCol (nm, colVec) =
        let c = Col nm :: Expr T.Text
            baseExprs =
                (c, [colVec V.! idx | (idx, _) <- labelled, idx < V.length colVec])
                    : [ ( F.splitIndex d i c
                        , [ Maybe.fromMaybe "" (Maybe.listToMaybe (drop i (T.splitOn d (colVec V.! idx))))
                          | (idx, _) <- labelled
                          , idx < V.length colVec
                          ]
                        )
                      | d <- take 3 (mineDelimiters (V.toList colVec))
                      , i <- [0, 1 :: Int]
                      ]
         in concatMap solveNumericSource baseExprs
      where
        solveNumericSource (srcExpr, rawIns) = case traverse F.parseNumberText rawIns of
            Nothing -> []
            Just xs ->
                let pre = if T.null commonPre then "" else commonPre
                    suf = if T.null commonSuf then "" else commonSuf
                    wrap e =
                        let e1 = if T.null pre then e else F.appendText (Lit pre) e
                         in if T.null suf then e1 else F.appendText e1 (Lit suf)
                    strippedOuts =
                        [ T.dropEnd (T.length suf) (T.drop (T.length pre) out)
                        | (_, out) <- labelled
                        ]
                    -- Try direct/rounded on raw outputs and on common-prefix/suffix stripped outputs.
                    direct = solveNumTargets srcExpr xs labelOuts
                    wrapped =
                        if T.null pre && T.null suf
                            then []
                            else map wrap (solveNumTargets srcExpr xs strippedOuts)
                    ranges = solveNumRanges srcExpr xs labelOuts
                 in take 6 (direct ++ wrapped ++ ranges)
        numDescs =
            [ "f0"
            , "f1"
            , "f2"
            , "f3"
            , "f4"
            , "f7"
            , "g0"
            , "g1"
            , "g2"
            , "g3"
            , "g6"
            , "m2"
            , ",:f0"
            , ",:f2"
            , ",:g6"
            , "eu:g6"
            , "eu:f2"
            , "in:f0"
            , "z2:f0"
            , "z4:f0"
            , "z5:g6"
            , "z2:g6"
            , "s3:f0"
            , "s-3:f3"
            , "s-3:g6"
            , "s-3:f1"
            ]
        numSteps =
            [ 0.001
            , 0.01
            , 0.05
            , 0.1
            , 0.25
            , 0.5
            , 1.0
            , 5.0
            , 10.0
            , 25.0
            , 50.0
            , 100.0
            , 500.0
            , 1000.0
            ]
        numModes = ["nearest", "floor", "ceil" :: T.Text]
        solveNumTargets srcExpr xs outs =
            let parsedE = F.parseNumber srcExpr
                fmtOnly =
                    [ F.formatNumber d parsedE
                    | d <- numDescs
                    , all (\(x, o) -> F.formatNumberVal d x == o) (zip xs outs)
                    ]
                rounded =
                    [ F.formatNumber d (F.roundNumber 0.0 step mode parsedE)
                    | step <- numSteps
                    , mode <- numModes
                    , let rxs = map (F.roundNumberVal 0.0 step mode) xs
                    , d <- numDescs
                    , all (\(rx, o) -> F.formatNumberVal d rx == o) (zip rxs outs)
                    ]
             in take 4 (fmtOnly ++ rounded)
        solveNumRanges srcExpr xs outs =
            let parsedE = F.parseNumber srcExpr
                trySep sep =
                    let splitPairs = [T.breakOn sep o | o <- outs]
                     in if all (\(_, r) -> not (T.null r)) splitPairs
                            then
                                let los = map fst splitPairs
                                    his = map (T.drop (T.length sep) . snd) splitPairs
                                 in [ F.concatText
                                        [ F.formatNumber d (F.roundNumber 0.0 step "floor" parsedE)
                                        , Lit sep
                                        , F.formatNumber d (F.roundNumber 0.0 step hiMode parsedE)
                                        ]
                                    | step <- [1.0, 5.0, 10.0, 25.0, 50.0, 100.0]
                                    , hiMode <- ["next", "next-1" :: T.Text]
                                    , d <- ["f0", "g0", "f1", "f2"]
                                    , all
                                        ( \(x, lo) ->
                                            F.formatNumberVal d (F.roundNumberVal 0.0 step "floor" x) == lo
                                        )
                                        (zip xs los)
                                    , all
                                        ( \(x, hi) ->
                                            F.formatNumberVal d (F.roundNumberVal 0.0 step hiMode x) == hi
                                        )
                                        (zip xs his)
                                    ]
                            else []
             in take 4 (concatMap trySep ["-", " to "])
    -- E7: Typed DateTime parse / round(offset, step, mode) / format cuts.
    dateTimeCutCandidates = concatMap dateTimeCutsForCol textCols
    dateTimeCutsForCol (nm, colVec) =
        let c = Col nm :: Expr T.Text
            rawIns = [colVec V.! idx | (idx, _) <- labelled, idx < V.length colVec]
         in case traverse F.parseDateTimeText rawIns of
                Nothing -> []
                Just ts ->
                    let parsedE = F.parseDateTime c
                        direct =
                            [ F.formatDateTime fmt parsedE
                            | fmt <- dtFormats
                            , all (\(t, o) -> F.formatDateTimeVal fmt t == o) (zip ts labelOuts)
                            ]
                        rounded =
                            [ F.formatDateTime fmt (F.roundDateTime off step mode parsedE)
                            | step <- dtSteps
                            , off <- dtOffsets step
                            , mode <- ["floor", "nearest", "ceil" :: T.Text]
                            , let rts = map (F.roundDateTimeVal off step mode) ts
                            , fmt <- dtTimeFormats
                            , all (\(rt, o) -> F.formatDateTimeVal fmt rt == o) (zip rts labelOuts)
                            ]
                        ranges = solveDtRanges parsedE ts labelOuts
                     in take 6 (direct ++ rounded ++ ranges)
      where
        dtSteps =
            [ 60
            , 300
            , 600
            , 900
            , 1800
            , 3600
            , 5400
            , 7200
            , 10800
            , 14400
            , 21600
            , 43200
            , 86400 :: Int
            ]
        dtOffsets step =
            L.nub ([0] ++ [1800 | step >= 3600] ++ [3600 | step >= 7200])
        dtTimeFormats =
            [ "%-I:%M%p"
            , "%-I:%M %p"
            , "%-I%p"
            , "%-I %p"
            , "%-I%P"
            , "%-I:%M:%S%p"
            , "%-H:%M"
            , "%H:%M"
            , "%-H"
            , "%H"
            , "%M"
            , "%-M"
            , "%Y-%m-%d %H:%M"
            , "%a %-I:%M %p"
            , "%a %-I:%M%p"
            , "%a %-H:%M"
            , "%Hh %Mm %Ss"
            ]
        dtFormats =
            dtTimeFormats
                ++ [ "%Y-%m-%d"
                   , "%m/%d/%Y"
                   , "%-m/%-d/%Y"
                   , "%d/%m/%Y"
                   , "%-d-%-m-%Y"
                   , "%m-%d"
                   , "%d-%m"
                   , "%b %Y"
                   , "%B %Y"
                   , "%b %-d, %Y"
                   , "%B %-d, %Y"
                   , "%A, %B %-d, %Y"
                   , "%A #%#W %B %Y"
                   , "%m%d%Y %-H:%M"
                   , "%Y"
                   , "%-m"
                   , "%-d"
                   , "%m"
                   , "%d"
                   , "%a"
                   , "%A"
                   , "%b"
                   , "%B"
                   , "%Y %d %m"
                   , "%Y %-d %-m"
                   , "%Y %-m %-d"
                   ]
        solveDtRanges parsedE ts outs =
            let trySep sep =
                    let splitPairs = [T.breakOn sep o | o <- outs]
                     in if all (\(_, r) -> not (T.null r)) splitPairs
                            then
                                let los = map fst splitPairs
                                    his = map (T.drop (T.length sep) . snd) splitPairs
                                 in [ F.concatText
                                        [ F.formatDateTime fmt (F.roundDateTime off step "floor" parsedE)
                                        , Lit sep
                                        , F.formatDateTime fmt (F.roundDateTime off step hiMode parsedE)
                                        ]
                                    | step <- dtSteps
                                    , off <- dtOffsets step
                                    , fmt <- dtTimeFormats
                                    , all
                                        ( \(t, lo) ->
                                            F.formatDateTimeVal fmt (F.roundDateTimeVal off step "floor" t) == lo
                                        )
                                        (zip ts los)
                                    , hiMode <- ["next", "next-60", "next-1" :: T.Text]
                                    , all
                                        ( \(t, hi) ->
                                            F.formatDateTimeVal fmt (F.roundDateTimeVal off step hiMode t) == hi
                                        )
                                        (zip ts his)
                                    ]
                            else []
             in take 4 (concatMap trySep ["-", " to "])

-- | Synthesize Int expressions extracted from Text columns (e.g. "$2.39 ").
synthesizeIntFromTextDeductive ::
    DataFrame ->
    [T.Text] ->
    [(Int, Int)] ->
    [Expr Int]
synthesizeIntFromTextDeductive df inputCols labelled
    | null labelled = []
    | otherwise =
        let textSlices =
                concat
                    [ let c = Col nm :: Expr T.Text
                          delims = mineDelimiters (V.toList vec)
                       in [ c
                          , F.digits c
                          , F.strip c
                          ]
                            ++ [ F.splitIndex d i c
                               | d <- take 6 delims
                               , i <- [0, 1, 2 :: Int]
                               ]
                            ++ [ F.digits (F.splitIndex d i c)
                               | d <- take 4 delims
                               , i <- [0, 1 :: Int]
                               ]
                    | nm <- inputCols
                    , Just col <- [getColumn nm df]
                    , Right vec <- [toVector @T.Text @V.Vector col]
                    ]
            intCands =
                [ F.readIntOr 0 s
                | s <- textSlices
                ]
                    ++ [ F.textLength (Col nm)
                       | nm <- inputCols
                       , Just col <- [getColumn nm df]
                       , Right (_ :: V.Vector T.Text) <- [toVector @T.Text @V.Vector col]
                       ]
         in [ e
            | e <- intCands
            , Just outVec <- [evalVectorOn @Int df e]
            , all (\(idx, want) -> idx < V.length outVec && (outVec V.! idx) == want) labelled
            ]

{- | E6: BlinkFill/Duet output-position DAG concatenation over the bottom-up bank.
Indexes every input-derived bank value (plus per-column typed formats) by where
it occurs in each example's output, intersects across examples, and extracts
the highest-scoring path under BlinkFill's untuned score (1.5*len^2 vs 0.1*len^2).
-}
synthesizeBankConcatDAG ::
    DataFrame ->
    [T.Text] ->
    [(Int, T.Text)] ->
    [BankEntry T.Text] ->
    [Expr T.Text]
synthesizeBankConcatDAG df inputCols labelled bankEntries
    | null labelled || all (T.null . snd) labelled = []
    | otherwise =
        case M.lookup goalPos finalBest of
            Just (_, _, revParts)
                | not (all isLitExpr revParts) ->
                    let expr = F.concatText (reverse revParts)
                     in case evalVectorOn @T.Text df expr of
                            Just vec
                                | all (\(idx, want) -> idx < V.length vec && vec V.! idx == want) labelled ->
                                    [expr]
                            _ -> []
            _ -> []
  where
    k = length labelled
    outs = map snd labelled
    startPos = replicate k 0
    goalPos = map T.length outs
    maxPieces = 12 :: Int
    maxStates = 400 :: Int

    isLitExpr :: Expr x -> Bool
    isLitExpr e = case e of
        Col _ -> False
        _ -> and (foldChildren (\child -> [isLitExpr child]) e)

    -- Input-derived bank entries that appear as non-empty substrings in every output.
    bankComps :: [(Int, Expr T.Text, [T.Text])]
    bankComps =
        [ (beCost b, beExpr b, vals)
        | b <- bankEntries
        , not (isLitExpr (beExpr b))
        , let vec = beOut b
              vals = [vec V.! idx | (idx, _) <- labelled, idx < V.length vec]
        , length vals == k
        , all (\(v, o) -> not (T.null v) && T.isInfixOf v o) (zip vals outs)
        ]

    -- Augment with per-column typed Number/DateTime formatted components that appear in every output.
    typedComps :: [(Int, Expr T.Text, [T.Text])]
    typedComps = concatMap typedForCol inputCols
    typedForCol nm = case getColumn nm df of
        Just col -> case toVector @T.Text @V.Vector col of
            Right vec ->
                let c = Col nm :: Expr T.Text
                    rawIns = [vec V.! idx | (idx, _) <- labelled, idx < V.length vec]
                    numPieces = case traverse F.parseNumberText rawIns of
                        Nothing -> []
                        Just xs ->
                            let pe = F.parseNumber c
                                descs = ["f0", "f1", "f2", "f3", "g0", "g1", "g2", "g6", "z2:f0", "s-3:f3", "s3:f0"]
                             in [ (3, F.formatNumber d pe, vals)
                                | d <- descs
                                , let vals = map (F.formatNumberVal d) xs
                                , all (\(v, o) -> not (T.null v) && T.isInfixOf v o) (zip vals outs)
                                ]
                    dtPieces = case traverse F.parseDateTimeText rawIns of
                        Nothing -> []
                        Just ts ->
                            let pe = F.parseDateTime c
                                fmts =
                                    [ "%Y"
                                    , "%b"
                                    , "%B"
                                    , "%a"
                                    , "%A"
                                    , "%-H:%M"
                                    , "%H:%M"
                                    , "%-I:%M%p"
                                    , "%-I%p"
                                    , "%-m/%-d/%Y"
                                    , "%Y-%m-%d"
                                    ]
                                directDt =
                                    [ (3, F.formatDateTime fmt pe, vals)
                                    | fmt <- fmts
                                    , let vals = map (F.formatDateTimeVal fmt) ts
                                    , all (\(v, o) -> not (T.null v) && T.isInfixOf v o) (zip vals outs)
                                    ]
                                rangeDt =
                                    [ ( 6
                                      , F.concatText
                                            [ F.formatDateTime fmt (F.roundDateTime 0 step "floor" pe)
                                            , Lit "-"
                                            , F.formatDateTime fmt (F.roundDateTime 0 step "next" pe)
                                            ]
                                      , vals
                                      )
                                    | step <- [1800, 3600, 7200 :: Int]
                                    , fmt <- ["%-H:%M", "%-I:%M%p", "%-I%p"]
                                    , let vals =
                                            [ F.formatDateTimeVal fmt (F.roundDateTimeVal 0 step "floor" t)
                                                <> "-"
                                                <> F.formatDateTimeVal fmt (F.roundDateTimeVal 0 step "next" t)
                                            | t <- ts
                                            ]
                                    , all (\(v, o) -> not (T.null v) && T.isInfixOf v o) (zip vals outs)
                                    ]
                             in directDt ++ rangeDt
                 in numPieces ++ dtPieces
            Left _ -> []
        Nothing -> []

    -- Deduplicate components by their labelled output tuple, keeping lowest cost.
    comps :: [(Expr T.Text, [T.Text])]
    comps =
        map (\(_, e, vs) -> (e, vs))
            . M.elems
            $ L.foldl'
                ( \acc item@(c, _, vs) ->
                    M.insertWith
                        (\new@(c1, _, _) old@(c2, _, _) -> if c1 < c2 then new else old)
                        vs
                        item
                        acc
                )
                M.empty
                (bankComps ++ typedComps)

    lcp a b = T.pack (map fst (takeWhile (uncurry (==)) (T.zip a b)))

    -- Topological DP ordered by (sum pos, pos) so each DAG state is expanded once.
    finalBest =
        go
            0
            (M.singleton (0 :: Int, startPos) ())
            (M.singleton startPos (0.0 :: Double, 0 :: Int, [] :: [Expr T.Text]))

    go expanded queue bestMap
        | expanded >= maxStates = bestMap
        | otherwise = case M.minViewWithKey queue of
            Nothing -> bestMap
            Just (((_, pos), ()), qRest)
                | pos == goalPos -> bestMap
                | otherwise ->
                    case M.lookup pos bestMap of
                        Nothing -> go expanded qRest bestMap
                        Just (sc, nP, revEs)
                            | nP >= maxPieces -> go (expanded + 1) qRest bestMap
                            | otherwise ->
                                let rems = zipWith T.drop pos outs
                                    bankNexts =
                                        [ ( pos'
                                          , sc + 1.5 * avgL * avgL
                                          , nP + 1
                                          , e : revEs
                                          )
                                        | (e, vals) <- comps
                                        , and (zipWith T.isPrefixOf vals rems)
                                        , let pos' = zipWith (\p v -> p + T.length v) pos vals
                                              avgL =
                                                fromIntegral (sum (map T.length vals))
                                                    / fromIntegral k ::
                                                    Double
                                        ]
                                    commonC = L.foldl1' lcp rems
                                    constNexts = case rems of
                                        (rem0 : _)
                                            | not (T.null commonC) ->
                                                let cLen = T.length commonC
                                                    -- Split at full common prefix and at any position where a bank component can start.
                                                    alignPts =
                                                        S.toList . S.fromList $
                                                            cLen
                                                                : [ len
                                                                  | len <- [1 .. cLen - 1]
                                                                  , let after0 = T.drop len rem0
                                                                  , any
                                                                        (\(_, vs) -> case vs of (v0 : _) -> T.isPrefixOf v0 after0; [] -> False)
                                                                        comps
                                                                  ]
                                                 in [ ( map (+ len) pos
                                                      , sc + 0.1 * fromIntegral (len * len)
                                                      , nP + 1
                                                      , Lit (T.take len commonC) : revEs
                                                      )
                                                    | len <- take 12 alignPts
                                                    ]
                                        _ -> []
                                    (q', b') = L.foldl' relax (qRest, bestMap) (bankNexts ++ constNexts)
                                 in go (expanded + 1) q' b'

    relax (q, bm) (pos', sc', nP', revEs') =
        case M.lookup pos' bm of
            Just (oldSc, oldN, _)
                | oldSc > sc' + 1e-9 || (abs (oldSc - sc') <= 1e-9 && oldN <= nP') ->
                    (q, bm)
            _ ->
                ( M.insert (sum pos', pos') () q
                , M.insert pos' (sc', nP', revEs') bm
                )

{- | E9: Predictive text splitting by joint delimiter alignment from inputs alone
(Raza & Gulwani, AAAI 2017 [23]). Produces one tiling per line with concat == line.
-}
alignSplitLines :: [T.Text] -> [[T.Text]]
alignSplitLines [] = []
alignSplitLines ls =
    case candidates of
        [] -> map (: []) ls
        _ -> snd (L.maximumBy (\a b -> compare (fst a) (fst b)) candidates)
  where
    sample = take 40 ls
    -- Candidate 1: Single uniform delimiter occurring the exact same count >= 1 on every line.
    uniformDelimCands =
        [ (scoreTiling tiled + (if d == " " then 0.0 else 0.6), tiled)
        | d <- [", ", ": ", "; ", " - ", ",", "\t", "|", ";", ":", "=", "/", ".", " "]
        , let cnts = map (countOcc d) ls
        , case cnts of
            (c0 : _) -> c0 >= 1 && all (== c0) cnts
            [] -> False
        , let tiled = map (splitKeepDelim d) ls
        ]
    -- Candidate 2: Heterogeneous aligned separator sequence (punctuation + optional spaces, or spaces).
    sepSeqCands =
        concatMap sepCandsFor [True, False]
      where
        sepCandsFor keepDotDash =
            let sampleSeps = map (extractSeps keepDotDash) sample
                commonSeps = case sampleSeps of
                    [] -> []
                    (s0 : rest) -> L.foldl' lcsSeps s0 rest
                trySeq seps
                    | null seps = Nothing
                    | otherwise = do
                        tiled <- traverse (applySepSeq seps) ls
                        let widths = map length tiled
                        case widths of
                            (w0 : _)
                                | w0 >= 2 && all (== w0) widths ->
                                    Just (scoreTiling tiled, tiled)
                            _ -> Nothing
                punctOnly = filter (\(_, isWs) -> not isWs) commonSeps
             in catMaybes [trySeq commonSeps, trySeq punctOnly]
    -- Candidate 3: Character-class boundary splits (digits<->alpha, currency<->digits, CamelCase).
    classCands =
        let tryFn fn =
                let tiled = map fn ls
                    widths = map length tiled
                 in case widths of
                        (w0 : _)
                            | w0 >= 2 && all (== w0) widths ->
                                Just (scoreTiling tiled, tiled)
                        _ -> Nothing
         in catMaybes
                [ tryFn splitCharClasses
                , tryFn splitCamelCase
                ]
    -- Candidate 4: Fixed-width aligned column starts when all lines share the same length.
    fixedWidthCands =
        let lens = map T.length ls
         in case lens of
                (l0 : _)
                    | l0 >= 8 && all (== l0) lens ->
                        let starts =
                                [ i
                                | i <- [1 .. l0 - 1]
                                , all
                                    ( \t ->
                                        T.index t (i - 1) == ' ' && T.index t i /= ' '
                                    )
                                    ls
                                ]
                         in if null starts
                                then []
                                else
                                    let tiled = map (sliceAt starts) ls
                                     in [(scoreTiling tiled + 0.5, tiled)]
                _ -> []
    candidates = uniformDelimCands ++ sepSeqCands ++ classCands ++ fixedWidthCands

    countOcc d t = length (T.splitOn d t) - 1
    splitKeepDelim d t = L.intersperse d (T.splitOn d t)

    -- Extract separator tokens: (exact punct/symbol text or "" for WS, isWhitespaceOnly).
    -- Keep '-' and '.' attached to adjacent digits (negative signs / decimals).
    extractSeps :: Bool -> T.Text -> [(T.Text, Bool)]
    extractSeps keepDotDash t =
        [ if T.all Char.isSpace g then ("", True) else (T.strip g, False)
        | g <- groupWithContext t
        , not (T.null g)
        , isSepChar (T.index g 0)
        ]
      where
        isSepChar c
            | keepDotDash = not (Char.isAlphaNum c)
            | otherwise = not (Char.isAlphaNum c) && c /= '-' && c /= '.'
        groupWithContext = T.groupBy (\a b -> isSepChar a == isSepChar b)

    lcsSeps :: (Eq a) => [a] -> [a] -> [a]
    lcsSeps xs ys = go xs ys
      where
        go [] _ = []
        go _ [] = []
        go (a : as) (b : bs)
            | a == b = a : go as bs
            | otherwise =
                case elemIndexBounded 6 a bs of
                    Just idx -> a : go as (drop (idx + 1) bs)
                    Nothing -> go as (b : bs)
        elemIndexBounded 0 _ _ = Nothing
        elemIndexBounded _ _ [] = Nothing
        elemIndexBounded n a (z : zs)
            | a == z = Just 0
            | otherwise = (+ 1) <$> elemIndexBounded (n - 1) a zs

    applySepSeq :: [(T.Text, Bool)] -> T.Text -> Maybe [T.Text]
    applySepSeq seps0 line = go seps0 line []
      where
        go [] remT acc =
            let final = if T.null remT && not (null acc) then acc else remT : acc
             in Just (reverse final)
        go ((tok, isWs) : rest) remT acc
            | isWs =
                let (pre, spAndRest) = T.break Char.isSpace remT
                    (sp, after) = T.span Char.isSpace spAndRest
                 in if T.null sp
                        then Nothing
                        else
                            let acc1 = if T.null pre then sp : acc else sp : pre : acc
                             in go rest after acc1
            | otherwise =
                let (preRaw, hitAndAfter) = T.breakOn tok remT
                 in if T.null hitAndAfter
                        then Nothing
                        else
                            let (pre, leadSp) = splitTrailingSpaces preRaw
                                afterRaw = T.drop (T.length tok) hitAndAfter
                                (trailSp, after) = T.span Char.isSpace afterRaw
                                sepCell = leadSp <> tok <> trailSp
                                acc1 = if T.null pre then sepCell : acc else sepCell : pre : acc
                             in go rest after acc1
        splitTrailingSpaces t =
            let pre = T.dropWhileEnd Char.isSpace t
             in (pre, T.drop (T.length pre) t)

    splitCharClasses :: T.Text -> [T.Text]
    splitCharClasses = T.groupBy (\a b -> charCls a == charCls b)
      where
        charCls c
            | Char.isDigit c = 0 :: Int
            | Char.isAlpha c = 1
            | Char.isSpace c = 2
            | otherwise = 3

    splitCamelCase :: T.Text -> [T.Text]
    splitCamelCase t =
        case T.uncons t of
            Nothing -> [t, ""]
            Just (c0, rest) ->
                let (firstTail, second) = T.break Char.isUpper rest
                 in [T.cons c0 firstTail, second]

    sliceAt :: [Int] -> T.Text -> [T.Text]
    sliceAt pts t = go 0 pts
      where
        go prev [] = [T.drop prev t]
        go prev (p : ps) = T.take (p - prev) (T.drop prev t) : go p ps

    -- Score a tiling strictly from input-column structural homogeneity.
    scoreTiling :: [[T.Text]] -> Double
    scoreTiling rows =
        let cols = L.transpose rows
            nCols = length cols
            colScore col =
                let nonEmpty = filter (not . T.null) col
                    allEq = case col of
                        (x : xs) -> all (== x) xs
                        [] -> False
                    allWs = all (T.all Char.isSpace) col && not (null nonEmpty)
                    allDig = not (null nonEmpty) && all (T.all Char.isDigit) nonEmpty
                    allAlpha = not (null nonEmpty) && all (T.all Char.isAlpha) nonEmpty
                    allPunct = not (null nonEmpty) && all (T.all (not . Char.isAlphaNum)) nonEmpty
                 in if allEq || allWs
                        then 2.0
                        else
                            if allDig || allAlpha || allPunct
                                then 1.5
                                else if null nonEmpty then -1.0 else 0.7
            avgColScore = sum (map colScore cols) / fromIntegral (max 1 nCols)
            widthBonus = min 2.0 (fromIntegral nCols * 0.15)
         in avgColScore + widthBonus
