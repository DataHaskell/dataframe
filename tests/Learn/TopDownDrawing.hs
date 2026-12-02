{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

-- | MIT synthesis course, assignment 2, problem 2: top-down drawing search.
module Learn.TopDownDrawing (tests) where

import qualified Data.IntMap.Strict as IM
import Data.Maybe (isJust, isNothing)
import Data.Proxy (Proxy (..))
import qualified Data.Text as T
import qualified DataFrame as D
import qualified DataFrame.Functions as F
import DataFrame.Synthesis
import DataFrame.Synthesis.Components
import DataFrame.Synthesis.TopDown

import Test.HUnit

-- * The drawing language

-- | An angle in radians; the grammar's only angle constant is a full turn.
newtype Angle = Angle Double
    deriving (Eq)

instance Show Angle where
    show (Angle a) = if a == 2 * pi then "tau" else show a

-- | The small step used to draw circles.
newtype Tiny = Tiny Double
    deriving (Eq)

instance Show Tiny where
    show _ = "eps"

-- | A turtle program; every command carries what runs after it.
data Cmd
    = Done
    | -- | Turn, move forward, continue.
      Move Double Double Cmd
    | -- | Run the first command with the pen up, then continue.
      PenUp Cmd Cmd
    | -- | Run the body a number of times, then continue.
      Repeat Double Cmd Cmd
    deriving (Eq)

-- Only the empty program appears as a literal in a printed expression.
instance Show Cmd where
    show Done = "done"
    show _ = "<cmd>"

done :: D.Expr Cmd
done = D.lit Done

move :: D.Expr Angle -> D.Expr Double -> D.Expr Cmd -> D.Expr Cmd
move = F.lift3Named "move" (\(Angle a) n k -> Move a n k)

penup :: D.Expr Cmd -> D.Expr Cmd -> D.Expr Cmd
penup = F.lift2Decorated PenUp "penup" Nothing False 9

repeatN :: D.Expr Double -> D.Expr Cmd -> D.Expr Cmd -> D.Expr Cmd
repeatN = F.lift3Named "repeat" Repeat

tau :: D.Expr Angle
tau = D.lit (Angle (2 * pi))

turnFraction :: D.Expr Angle -> D.Expr Double -> D.Expr Angle
turnFraction = F.lift2Decorated (\(Angle a) n -> Angle (a / n)) "/" Nothing False 7

tiny :: D.Expr Tiny -> D.Expr Double -> D.Expr Double
tiny = F.lift2Decorated (\(Tiny e) n -> e * n) "*" Nothing False 7

eps :: D.Expr Tiny
eps = D.lit (Tiny (1 / 20))

-- | The course grammar; @done@, @tau@ and @eps@ weigh nothing.
drawingGrammar :: Grammar
drawingGrammar =
    Grammar
        { gRules =
            [ TernaryRule "move" (Weight 1) move
            , BinaryRule "penup" (Weight 1) NonCommutative penup
            , TernaryRule "repeat" (Weight 1) repeatN
            , LeafRule "done" (Weight 0) done
            , LeafRule "tau" (Weight 0) tau
            , BinaryRule "/" (Weight 1) NonCommutative turnFraction
            , UnaryRule "neg" (Weight 1) (F.liftDecorated (negate @Double) "neg" Nothing)
            ]
                ++ [ LeafRule
                        (OpName (T.pack (show k)))
                        (Weight 1)
                        (D.lit (fromIntegral k :: Double))
                   | k <- [1 .. 6 :: Int]
                   ]
                ++ [ LeafRule "inf" (Weight 1) (D.lit (20 :: Double))
                   , BinaryRule "*" (Weight 1) NonCommutative tiny
                   , LeafRule "eps" (Weight 0) eps
                   ]
        , gConstants = []
        , gConstantConfig = noConstantDiscovery
        }

-- * Rendering

-- | Turtle state: position, heading, pen, and the pixels drawn so far.
data Turtle = Turtle
    { tx :: !Double
    , ty :: !Double
    , heading :: !Double
    , penIsUp :: !Bool
    , step :: !Int
    , pixels :: !(IM.IntMap Int)
    }

resolution, extent :: Int
resolution = 64
extent = 16

-- | Each pixel holds the step at which it was last drawn, as in the course.
render :: Cmd -> IM.IntMap Int
render program = pixels (exec program start)
  where
    start = Turtle (fromIntegral extent / 2) (fromIntegral extent / 2) 0 False 0 IM.empty

exec :: Cmd -> Turtle -> Turtle
exec cmd t = case cmd of
    Done -> t
    Move turn distance next ->
        let h = heading t + turn
            x' = tx t + distance * cos h
            y' = ty t - distance * sin h
            moved = t{tx = x', ty = y', heading = h}
         in exec next (if penIsUp t then moved else line (tx t) (ty t) x' y' moved)
    PenUp inner next ->
        let after = exec inner t{penIsUp = True}
         in exec next after{penIsUp = penIsUp t}
    Repeat n body next ->
        exec next (iterate (exec body) t !! max 0 (floor n))

-- | A line as 101 samples; a new step whenever the sample changes pixel.
line :: Double -> Double -> Double -> Double -> Turtle -> Turtle
line x1 y1 x2 y2 = go (0 :: Int) (minBound, minBound)
  where
    scale v = v * fromIntegral resolution / fromIntegral extent
    go i previous t
        | i > 100 = t
        | pixel == previous = go (i + 1) previous t
        | otherwise = go (i + 1) pixel (plot pixel t{step = step t + 1})
      where
        s = fromIntegral i / 100
        pixel =
            ( round (scale x1 * (1 - s) + scale x2 * s) :: Int
            , round (scale y1 * (1 - s) + scale y2 * s) :: Int
            )
    plot (px, py) t
        | px < 1 || px > resolution || py < 1 || py > resolution = t
        | otherwise =
            t{pixels = IM.insert (px * (resolution + 1) + py) (step t) (pixels t)}

-- * Tasks

ngon :: Double -> D.Expr Double -> D.Expr Cmd
ngon n side = repeatN (D.lit n) (move (turnFraction tau (D.lit n)) side done) done

tasks :: [(String, D.Expr Cmd)]
tasks =
    [ ("Line", move tau (D.lit 1) done)
    , ("Triangle", ngon 3 (D.lit 4))
    , ("Pentagon", ngon 5 (D.lit 2))
    ]

-- | A program is correct when it draws the same canvas, step for step.
draws :: D.Expr Cmd -> D.Expr Cmd -> Bool
draws reference = case render <$> evalClosed reference of
    -- The target canvas is rendered once, not once per candidate.
    Just target -> maybe False ((== target) . render) . evalClosed
    Nothing -> const False

-- * The corpus for component discovery

-- | Move with the pen up, then draw @body@; repeated @n@ times.
spaced :: Double -> D.Expr Angle -> Double -> D.Expr Cmd -> D.Expr Cmd
spaced n turn distance body =
    repeatN (D.lit n) (penup (move turn (D.lit distance) done) body) done

ring :: D.Expr Cmd
ring = ngon 20 (tiny eps (D.lit 6))

-- | The assignment's eleven drawings.
drawings :: [(T.Text, D.Expr Cmd)]
drawings =
    [ ("Line", move tau (D.lit 1) done)
    , ("Circle", ring)
    , ("Triangle", ngon 3 (D.lit 4))
    , ("Pentagon", ngon 5 (D.lit 2))
    , ("Hexagon", ngon 6 (D.lit 3))
    ,
        ( "Rotated & Translated Square"
        , penup (move (turnFraction tau (D.lit 3)) (D.lit 2) done) (ngon 4 (D.lit 3))
        )
    , ("Chain Squares", spaced 3 tau 3 (ngon 4 (D.lit 3)))
    , ("Chain Pentagons", spaced 3 tau 3 (ngon 5 (D.lit 3)))
    ,
        ( "Rotationally Symmetric Squares"
        , spaced 5 (turnFraction tau (D.lit 5)) 4 (ngon 4 (D.lit 2))
        )
    ,
        ( "Rotationally Symmetric Pentagons"
        , spaced 6 (turnFraction tau (D.lit 6)) 4 (ngon 5 (D.lit 2))
        )
    ,
        ( "Rotationally Symmetric Circles"
        , spaced 6 (turnFraction tau (D.lit 6)) 4 ring
        )
    ]

-- | The course's weights: @done@, @tau@ and @eps@ are free.
drawingWeights :: ComponentConfig
drawingWeights =
    defaultComponentConfig
        { ccWeight = \name -> if name `elem` ["done", "tau", "eps"] then 0 else 1
        }

-- * Tests

-- | Expanding a hole puts fresh holes where the production has arguments.
expandsHoles :: Test
expandsHoles = TestLabel "expand a hole by a production" . TestCase $ do
    let start = hole "p" :: Sketch Cmd
        production ofType name =
            maybe
                (assertFailure ("no production " ++ T.unpack (unOpName name)))
                pure
                (ofType name)
        expand p name s =
            maybe
                (assertFailure ("cannot expand ?" ++ T.unpack name))
                pure
                (expandHole p name s)
    moveP <- production (\n -> ruleNamed (Proxy @Cmd) n drawingGrammar) "move"
    doneP <- production (\n -> ruleNamed (Proxy @Cmd) n drawingGrammar) "done"
    tauP <- production (\n -> ruleNamed (Proxy @Angle) n drawingGrammar) "tau"
    fiveP <- production (\n -> ruleNamed (Proxy @Double) n drawingGrammar) "5"
    one <- expand moveP "p" start
    assertEqual "after move" "(move ?p.1 ?p.2 ?p.3)" (showSketch one)
    assertEqual "holes left to right" ["p.1", "p.2", "p.3"] (sketchHoles one)
    two <- expand doneP "p.3" one
    assertEqual "after done" "(move ?p.1 ?p.2 done)" (showSketch two)
    three <- expand fiveP "p.2" two
    four <- expand tauP "p.1" three
    assertEqual "no holes left" [] (sketchHoles four)
    assertBool
        "a command cannot fill an angle hole"
        (isNothing (expandHole doneP "p.1" one))
    case fillSketch mempty four of
        Right program -> assertBool (D.prettyPrint program) (draws (move tau (D.lit 5) done) program)
        Left err -> assertFailure err

-- | Iterative deepening finds a program that draws each target.
solves :: (String, D.Expr Cmd) -> Test
solves (name, reference) = TestLabel ("draw " ++ name) . TestCase $ do
    let config = defaultTopDownConfig drawingGrammar (draws reference)
        result = iterativeDeepening config
    case tdSolution result of
        Nothing ->
            assertFailure
                (name ++ ": no program up to weight " ++ show (tdMaxWeight config))
        Just program -> do
            assertBool (D.prettyPrint program) (draws reference program)
            assertBool
                ("stats " ++ show (tdStats result))
                (ssExpansions (tdStats result) >= ssCompletions (tdStats result))

-- | Three rounds of discovery; each rewrite keeps every drawing intact.
discoversComponents :: Test
discoversComponents = TestLabel "component discovery" . TestCase $ do
    let start = corpusOf drawingWeights drawings
        rounds corpus k = case findComponent (T.pack ("component" ++ show (k :: Int))) corpus of
            Just (component, corpus') -> (component, corpus') : rounds corpus' (k + 1)
            Nothing -> []
        found = take 3 (rounds start 1)
    assertEqual "three components pay for themselves" 3 (length found)
    case found of
        ((first, afterFirst) : _) -> do
            assertEqual
                "the first component is the regular polygon"
                "(repeat $2 (move (/ tau $2) $1 done) done)"
                (cmPattern first)
            assertEqual "two arguments" 2 (cmArity first)
            -- Utility is the saving net of the definition and argument penalty.
            assertEqual
                "the corpus shrinks by utility plus the definition"
                (corpusWeight start - corpusWeight afterFirst)
                (round (cmUtility first) + cmWeight first)
        [] -> pure ()
    let final = snd (last found)
        weights = corpusWeight start : map (corpusWeight . snd) found
    assertBool
        ("weights fall: " ++ show weights)
        (and (zipWith (>) weights (drop 1 weights)))
    mapM_
        ( \((name, original), (_, rewritten)) -> case rewritten of
            Just program ->
                assertBool (T.unpack name ++ " still draws the same") (draws original program)
            Nothing -> assertFailure (T.unpack name ++ " lost its type")
        )
        (zip drawings (corpusPrograms final))

-- | Without arguments the best component is a whole repeated drawing.
discoversWholePrograms :: Test
discoversWholePrograms = TestLabel "component discovery without arguments" . TestCase $ do
    let corpus = corpusOf drawingWeights{ccMaxArity = 0} drawings
    case findComponent "component1" corpus of
        Just (component, _) -> do
            assertEqual "no arguments" 0 (cmArity component)
            assertBool
                ("a repeated drawing: " ++ T.unpack (cmPattern component))
                ("(repeat " `T.isPrefixOf` cmPattern component)
        Nothing -> assertFailure "no component found"

-- | The branch-and-bound cuts change the effort, not the answer.
pruningKeepsTheAnswer :: Test
pruningKeepsTheAnswer = TestLabel "pruning keeps the answer" . TestCase $ do
    let find cfg = fst <$> findComponent "component1" (corpusOf cfg drawings)
    case (find drawingWeights, find drawingWeights{ccPruning = NoPruning}) of
        (Just pruned, Just full) -> do
            assertEqual "same component" (cmPattern full) (cmPattern pruned)
            assertBool
                ("fewer expansions: " ++ show (cmStats pruned, cmStats full))
                (ssExpansions (cmStats pruned) < ssExpansions (cmStats full))
        _ -> assertFailure "no component found"

-- | An argument that mentions a lambda's own variable is never lifted out.
respectsBinders :: Test
respectsBinders = TestLabel "components respect binders" . TestCase $ do
    let cube v = v * v * v
        programs =
            [ ("signed", F.listMap (\v -> cube v + signum v) (D.lit [1, -2, 3 :: Int]))
            , ("absolute", F.listMap (\v -> cube v + abs v) (D.lit [4, -5, 6 :: Int]))
            ]
        corpus = corpusOf defaultComponentConfig programs
        final = maybe corpus snd (findComponent "component1" corpus)
    mapM_
        ( \((name, original), (_, rewritten)) ->
            assertEqual
                (T.unpack name ++ " keeps its value")
                (evalClosed original)
                (rewritten >>= evalClosed)
        )
        (zip programs (corpusPrograms final))
    assertBool "originals evaluate" (all (isJust . evalClosed . snd) programs)

-- | A hole named twice is one hole: both places are filled together.
expandsSharedHoles :: Test
expandsSharedHoles = TestLabel "a repeated hole expands everywhere" . TestCase $ do
    let twice = hole "n" + hole "n" :: Sketch Double
    case ruleNamed (Proxy @Double) "neg" drawingGrammar >>= \p -> expandHole p "n" twice of
        Just expanded -> assertEqual "one shared argument hole" ["n.1"] (sketchHoles expanded)
        Nothing -> assertFailure "could not expand"

tests :: [Test]
tests =
    expandsHoles
        : respectsBinders
        : expandsSharedHoles
        : map solves tasks
        ++ [discoversComponents, discoversWholePrograms, pruningKeepsTheAnswer]
