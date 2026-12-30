module DataFrame.Lazy.Internal.PhysicalPlan where

import qualified Data.Text as T
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Expression as E
import DataFrame.Lazy.Internal.LogicalPlan (
    DataSource,
    FrameFn,
    FrameFn2,
    SetOpKind,
    SomeListExpr,
    WindowFunc,
    WindowSpec,
 )
import DataFrame.Operations.Join (JoinType)
import DataFrame.Operations.Permutation (SortOrder)
import DataFrame.Schema (Schema)

-- | Scan-level configuration: batch size, separator, optional pushdowns.
data ScanConfig = ScanConfig
    { scanBatchSize :: !Int
    , scanSeparator :: !Char
    , scanProjectedCols :: !(Maybe [T.Text])
    , scanSchema :: !(Maybe Schema)
    , scanPushdownPredicate :: !(Maybe (E.Expr Bool))
    }
    deriving (Show)

-- | External pull-stream factory returning @(pullBatch, closeStream)@.
newtype StreamSource = StreamSource
    { openStreamSource :: IO (IO (Maybe D.DataFrame), IO ())
    }

instance Show StreamSource where
    show _ = "<stream>"

-- | Physical plan: nodes carry what the executor needs to pick algorithms.
data PhysicalPlan
    = PhysicalScan DataSource ScanConfig
    | PhysicalProject [T.Text] PhysicalPlan
    | PhysicalExclude [T.Text] PhysicalPlan
    | PhysicalFilter (E.Expr Bool) PhysicalPlan
    | PhysicalDerive T.Text E.SomeExpr PhysicalPlan
    | PhysicalHashJoin JoinType [(T.Text, T.Text)] PhysicalPlan PhysicalPlan
    | PhysicalSortMergeJoin JoinType [(T.Text, T.Text)] PhysicalPlan PhysicalPlan
    | PhysicalHashAggregate [T.Text] [(T.Text, E.SomeExpr)] PhysicalPlan
    | PhysicalWindow !T.Text !WindowFunc !WindowSpec PhysicalPlan
    | PhysicalQualify !(E.Expr Bool) PhysicalPlan
    | PhysicalDistinct PhysicalPlan
    | PhysicalUnnest !T.Text !SomeListExpr PhysicalPlan
    | PhysicalSetOp !SetOpKind PhysicalPlan PhysicalPlan
    | PhysicalSort [SortOrder] PhysicalPlan
    | -- | Sort, offset and limit: @PhysicalTopK offset count orders child@.
      PhysicalTopK !Int !Int [SortOrder] PhysicalPlan
    | PhysicalLimit Int PhysicalPlan
    | PhysicalRename [(T.Text, T.Text)] PhysicalPlan
    | PhysicalOffset Int PhysicalPlan
    | PhysicalStreamApply T.Text FrameFn PhysicalPlan
    | PhysicalCollectApply T.Text FrameFn PhysicalPlan
    | PhysicalCollectCombine T.Text FrameFn2 PhysicalPlan PhysicalPlan
    | -- | Materialize child to a binary file on disk (used for build sides).
      PhysicalSpill PhysicalPlan FilePath
    | -- | Emit an already-loaded DataFrame as a stream of batches of size @n@.
      PhysicalSourceDF Int D.DataFrame
    | -- | Pull batches from an external bounded-memory stream (e.g. ADBC).
      PhysicalStreamSource !T.Text !StreamSource
    deriving (Show)
