{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Backend-agnostic structured SQL query and splice types.
module DataFrame.Sql.Query (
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

import Data.ByteString (ByteString)
import Data.Int (Int16, Int32, Int64, Int8)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Calendar (Day)
import Data.Time.Clock (DiffTime, UTCTime)
import Data.Time.LocalTime (TimeOfDay)
import Data.Word (Word16, Word32, Word64, Word8)
import GHC.Float (float2Double)

import DataFrame.Internal.DataFrame (DataFrame)
import qualified DataFrame.Typed.Freeze as DT
import DataFrame.Typed.Types (TypedDataFrame)

-- | Structured SQL template with literals, bound params, and tables.
newtype SqlQuery = SqlQuery {unSqlQuery :: [SqlPart]}
    deriving (Eq, Show, Semigroup, Monoid)

-- | Composable SQL fragment spliced into @[sql| ... |]@ via @#{frag}@.
newtype SqlFragment = SqlFragment {unSqlFragment :: [SqlPart]}
    deriving (Eq, Show, Semigroup, Monoid)

data SqlPart
    = SqlLit !Text
    | SqlParamPart !SqlParam
    | SqlTablePart !DataFrame
    deriving (Eq, Show)

-- | Backend-agnostic scalar parameter value.
data SqlParam
    = ParamNull
    | ParamBool !Bool
    | ParamInt64 !Int64
    | ParamWord64 !Word64
    | ParamDouble !Double
    | ParamText !Text
    | ParamBytes !ByteString
    | ParamDay !Day
    | ParamUTCTime !UTCTime
    | ParamTimeOfDay !TimeOfDay
    | ParamDiffTime !DiffTime
    deriving (Eq, Show)

-- | Types that encode as a single bound SQL scalar parameter.
class ToSqlParam a where
    toSqlParam :: a -> SqlParam

instance ToSqlParam SqlParam where
    toSqlParam = id

instance ToSqlParam Bool where
    toSqlParam = ParamBool

instance ToSqlParam Int where
    toSqlParam = ParamInt64 . fromIntegral

instance ToSqlParam Int8 where
    toSqlParam = ParamInt64 . fromIntegral

instance ToSqlParam Int16 where
    toSqlParam = ParamInt64 . fromIntegral

instance ToSqlParam Int32 where
    toSqlParam = ParamInt64 . fromIntegral

instance ToSqlParam Int64 where
    toSqlParam = ParamInt64

instance ToSqlParam Word where
    toSqlParam = ParamWord64 . fromIntegral

instance ToSqlParam Word8 where
    toSqlParam = ParamWord64 . fromIntegral

instance ToSqlParam Word16 where
    toSqlParam = ParamWord64 . fromIntegral

instance ToSqlParam Word32 where
    toSqlParam = ParamWord64 . fromIntegral

instance ToSqlParam Word64 where
    toSqlParam = ParamWord64

instance ToSqlParam Double where
    toSqlParam = ParamDouble

instance ToSqlParam Float where
    toSqlParam = ParamDouble . float2Double

instance ToSqlParam Text where
    toSqlParam = ParamText

instance ToSqlParam String where
    toSqlParam = ParamText . T.pack

instance ToSqlParam ByteString where
    toSqlParam = ParamBytes

instance ToSqlParam Day where
    toSqlParam = ParamDay

instance ToSqlParam UTCTime where
    toSqlParam = ParamUTCTime

instance ToSqlParam TimeOfDay where
    toSqlParam = ParamTimeOfDay

instance ToSqlParam DiffTime where
    toSqlParam = ParamDiffTime

instance (ToSqlParam a) => ToSqlParam (Maybe a) where
    toSqlParam Nothing = ParamNull
    toSqlParam (Just x) = toSqlParam x

-- | Types spliceable via @#{expr}@ into @[sql| ... |]@ or @[sqlFrag| ... |]@.
class ToSqlSplice a where
    toSqlSplice :: a -> [SqlPart]

instance ToSqlSplice SqlParam where
    toSqlSplice p = [SqlParamPart p]

instance ToSqlSplice Bool where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Int where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Int8 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Int16 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Int32 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Int64 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Word where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Word8 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Word16 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Word32 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Word64 where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Double where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Float where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Text where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice String where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice ByteString where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice Day where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice UTCTime where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice TimeOfDay where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice DiffTime where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance (ToSqlParam a) => ToSqlSplice (Maybe a) where
    toSqlSplice x = [SqlParamPart (toSqlParam x)]

instance ToSqlSplice DataFrame where
    toSqlSplice df = [SqlTablePart df]

instance ToSqlSplice (TypedDataFrame cols) where
    toSqlSplice tdf = [SqlTablePart (DT.thaw tdf)]

instance ToSqlSplice SqlFragment where
    toSqlSplice = unSqlFragment

-- | Safely double-quote a SQL identifier, escaping embedded double quotes.
ident :: Text -> SqlFragment
ident name = SqlFragment [SqlLit ("\"" <> T.replace "\"" "\"\"" name <> "\"")]

-- | Safely single-quote a SQL string literal, escaping embedded single
sqlLit :: Text -> SqlFragment
sqlLit txt = SqlFragment [SqlLit ("'" <> T.replace "'" "''" txt <> "'")]

-- | Explicit escape hatch for splicing raw, unescaped SQL text.
unsafeRaw :: Text -> SqlFragment
unsafeRaw raw = SqlFragment [SqlLit raw]
