{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE Strict #-}

-- | Bounded-concurrency worker helpers backed by 'Control.Concurrent.Async'.
module DataFrame.IO.CSV.Internal.Async (
    pooledSequence,
) where

import Control.Concurrent.Async (mapConcurrently, replicateConcurrently_)
import Control.Monad (when)
import Data.IORef (atomicModifyIORef', newIORef)
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM

-- | Run @actions@ concurrently across at most @width@ 'Async' workers.
pooledSequence :: Int -> [IO a] -> IO [a]
pooledSequence _ [] = pure []
pooledSequence _ [act] = (: []) <$> act
pooledSequence width actions
    | width <= 1 = sequence actions
    | width >= n = mapConcurrently id actions
    | otherwise = do
        let tasks = V.fromListN n actions
        results <- VM.new n
        nextIx <- newIORef (0 :: Int)
        let worker = do
                ix <- atomicModifyIORef' nextIx (\i -> (i + 1, i))
                when (ix < n) $ do
                    r <- V.unsafeIndex tasks ix
                    VM.unsafeWrite results ix r
                    worker
        replicateConcurrently_ width worker
        V.toList <$> V.unsafeFreeze results
  where
    !n = length actions
{-# INLINEABLE pooledSequence #-}
