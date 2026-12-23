-- | Domain UDFs verified at compile time by @-fplugin=LiquidHaskell@.
module VerifiedUDFs (
    RenalStage (..),
    classifyRenal,
    stageMultiplier,
    isRenalCohortEligible,
    renalDoseFactor,
    clampBetween,
    loyaltyBonusSteps,
    dtiBaseScore,
    underwritingScore,
    uncheckedAssumedBoost,
) where

{-@ type AdultAge   = {v:Int    | 21 <= v && v <= 90}   @-}
{-@ type SafeCr     = {v:Double | v >= 0.5}             @-}
{-@ type Btwn Lo Hi = {v:Double | Lo <= v && v <= Hi}   @-}

-- * 1. Custom Haskell ADT + pattern matching for renal-stage dosing

data RenalStage = Stage1 | Stage2 | Stage3 | Stage4
    deriving (Eq, Show)

classifyRenal :: Double -> RenalStage
classifyRenal cr
    | cr < 1.2 = Stage1
    | cr < 2.0 = Stage2
    | cr < 3.5 = Stage3
    | otherwise = Stage4

{-@ stageMultiplier :: RenalStage -> {v:Double | 0.35 <= v && v <= 1.0} @-}
stageMultiplier :: RenalStage -> Double
stageMultiplier stage = case stage of
    Stage1 -> 1.0
    Stage2 -> 0.75
    Stage3 -> 0.50
    Stage4 -> 0.35

{-@ isRenalCohortEligible ::
      age:Int -> cr:Double -> {b:Bool | b <=> (age >= 21 && cr >= 0.5)} @-}
isRenalCohortEligible :: Int -> Double -> Bool
isRenalCohortEligible age cr = age >= 21 && cr >= 0.5

-- | Combines ADT classification with geriatric (>= 75) dose reduction.

{-@ renalDoseFactor ::
      age:AdultAge -> cr:SafeCr -> {v:Double | 0.25 <= v && v <= 1.0} @-}
renalDoseFactor :: Int -> Double -> Double
renalDoseFactor age cr =
    let base = stageMultiplier (classifyRenal cr)
     in if age >= 75 then base * 0.8 else base

-- * 2. Dependent curried clamping (supports partial application in T.lift)

{-@ clampBetween ::
      lo:Double -> hi:{Double | hi >= lo} -> x:Double -> Btwn lo hi @-}
clampBetween :: Double -> Double -> Double -> Double
clampBetween lo hi x
    | x < lo = lo
    | x > hi = hi
    | otherwise = x

-- * 3. Recursive tenure ladder with Liquid Haskell termination proof

{-@ loyaltyBonusSteps ::
      n:{Int | 0 <= n && n <= 85} -> {v:Int | 0 <= v && v <= n} / [n] @-}
loyaltyBonusSteps :: Int -> Int
loyaltyBonusSteps n
    | n <= 1 = 0
    | otherwise = 1 + loyaltyBonusSteps (n - 2)

{-@ dtiBaseScore ::
      dti:{Double | 0.0 <= dti && dti <= 0.43}
      -> {v:Int | 640 <= v && v <= 760} @-}
dtiBaseScore :: Double -> Int
dtiBaseScore dti
    | dti <= 0.20 = 760
    | dti <= 0.35 = 700
    | otherwise = 640

{-@ underwritingScore ::
      dti:{Double | 0.0 <= dti && dti <= 0.43}
      -> tenure:{Int | 2 <= tenure && tenure <= 85}
      -> {v:Int | 600 <= v && v <= 850} @-}
underwritingScore :: Double -> Int -> Int
underwritingScore dti tenure =
    let total = dtiBaseScore dti + loyaltyBonusSteps tenure
     in min total 850

-- * 4. Unchecked assumption (must be rejected fail-closed by DataFrame.Verify)

{-@ assume uncheckedAssumedBoost ::
      x:Double -> {v:Double | v > 0.0 && v <= x} @-}
uncheckedAssumedBoost :: Double -> Double
uncheckedAssumedBoost x = x - 5000.0
