-- | Single-import facade for @dataframe-sql@ (execution, pushdown, sinks, QQ).
module DataFrame.Sql (
    -- * Backend abstraction & execution
    module DataFrame.Sql.Internal.Backend,

    -- * Multi-dialect SQL compiler
    module DataFrame.Sql.Compiler,

    -- * Automatic boundary splitter & hybrid execution
    module DataFrame.Sql.Pushdown,

    -- * Transactional warehouse materialization sinks
    module DataFrame.Sql.Sink,

    -- * Re-exports for single-import convenience
    sql,
    ducksql,
    sqlFrag,
    SqlQuery (..),
    SqlFragment (..),
    SqlPart (..),
    SqlParam (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    sqlLit,
    unsafeRaw,
) where

import DataFrame.Sql.Compiler
import DataFrame.Sql.Internal.Backend
import DataFrame.Sql.Pushdown
import DataFrame.Sql.Query (
    SqlFragment (..),
    SqlParam (..),
    SqlPart (..),
    SqlQuery (..),
    ToSqlParam (..),
    ToSqlSplice (..),
    ident,
    sqlLit,
    unsafeRaw,
 )
import DataFrame.Sql.Quote (ducksql, sql, sqlFrag)
import DataFrame.Sql.Sink
