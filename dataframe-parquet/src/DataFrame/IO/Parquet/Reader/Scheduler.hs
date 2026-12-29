{-# LANGUAGE OverloadedRecordDot #-}

module DataFrame.IO.Parquet.Reader.Scheduler (
    WorkItem (..),
    runWorkQueue,
    runWorkQueueWith,
) where

import Control.Concurrent.Async (replicateConcurrently_)
import Control.Monad (forM_, when)
import Data.IORef (atomicModifyIORef', newIORef)
import Data.List (sortBy)
import Data.Ord (Down (..), comparing)
import qualified Data.Vector as VB
import GHC.Conc (getNumCapabilities)

-- | One unit of work scheduled in descending weight order.
data WorkItem a = WorkItem
    { weight :: !Int
    , run :: !a
    }

-- | Execute scratchless work items (LPT in parallel, or sequentially).
runWorkQueue :: Bool -> [WorkItem (IO ())] -> IO ()
runWorkQueue useParallel items =
    runWorkQueueWith
        useParallel
        ($ ())
        [WorkItem w (const io) | WorkItem w io <- items]

-- | Execute work items with per-worker scratch state.
runWorkQueueWith ::
    Bool -> ((s -> IO ()) -> IO ()) -> [WorkItem (s -> IO ())] -> IO ()
runWorkQueueWith useParallel withScratch workItems = do
    let nItems = length workItems
    when (nItems > 0) $ do
        caps <- getNumCapabilities
        if useParallel && caps > 1 && nItems > 1
            then runParallel (min caps nItems) withScratch workItems
            else withScratch $ \scratch -> forM_ workItems (\item -> item.run scratch)

runParallel ::
    Int -> ((s -> IO ()) -> IO ()) -> [WorkItem (s -> IO ())] -> IO ()
runParallel numWorkers withScratch workItems = do
    let itemsVec = VB.fromList (sortBy (comparing (Down . (.weight))) workItems)
        nItems = VB.length itemsVec
    cursor <- newIORef 0
    replicateConcurrently_ numWorkers $
        withScratch $ \scratch ->
            let loop = do
                    idx <- atomicModifyIORef' cursor (\i -> (i + 1, i))
                    when (idx < nItems) $ do
                        (itemsVec VB.! idx).run scratch
                        loop
             in loop
