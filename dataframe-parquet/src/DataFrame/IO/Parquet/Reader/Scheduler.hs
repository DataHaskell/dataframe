{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Scheduler (
    WorkItem (..),
    runWorkQueue,
) where

import Control.Concurrent.Async (replicateConcurrently_)
import Control.Concurrent.MVar (modifyMVar, newMVar)
import Control.Monad (forM_, when)
import Data.List (sortBy)
import Data.Ord (Down (..), comparing)
import qualified Data.Vector as VB
import GHC.Conc (getNumCapabilities)

-- | One unit of decode work scheduled by descending weight.
data WorkItem s = WorkItem
    { weight :: !Int
    , run :: !(s -> IO ())
    }

-- | Execute all work items (LPT work-stealing in parallel, or sequentially).
runWorkQueue ::
    Bool -> ((s -> IO ()) -> IO ()) -> [WorkItem s] -> IO ()
runWorkQueue useParallel withScratch workItems = do
    let nItems = length workItems
    when (nItems > 0) $ do
        caps <- getNumCapabilities
        if useParallel && caps > 1 && nItems > 1
            then runParallel (min caps nItems) withScratch workItems
            else withScratch $ \scratch -> forM_ workItems (\item -> item.run scratch)

runParallel :: Int -> ((s -> IO ()) -> IO ()) -> [WorkItem s] -> IO ()
runParallel numWorkers withScratch workItems = do
    let itemsVec = VB.fromList (sortBy (comparing (Down . (.weight))) workItems)
        nItems = VB.length itemsVec
    cursor <- newMVar 0
    replicateConcurrently_ numWorkers $
        withScratch $ \scratch ->
            let loop = do
                    idx <- modifyMVar cursor (\i -> let !i' = i + 1 in pure (i', i))
                    when (idx < nItems) $ do
                        (itemsVec VB.! idx).run scratch
                        loop
             in loop
