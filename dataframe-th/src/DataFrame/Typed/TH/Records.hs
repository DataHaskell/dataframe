{-# LANGUAGE CPP #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskellQuotes #-}
{-# LANGUAGE TypeApplications #-}

-- | Record-based typed-API schema derivation, the IO-agnostic core.
module DataFrame.Typed.TH.Records (
    -- * Schema inference from an existing DataFrame value
    deriveSchema,

    -- * ADT-based schema derivation
    deriveSchemaFromType,
    deriveSchemaFromTypeWith,
    deriveSchemaValues,
    SchemaOptions (..),
    defaultSchemaOptions,
    camelToSnake,

    -- * Re-export for TH splices
    TypedDataFrame,

    -- * Shared helpers (used by sibling TH modules)
    getSchemaInfo,
    findDuplicate,
) where

import Control.Monad (when)
import Data.Data (Data, cast, gmapQ, gmapT)
import qualified Data.List as L
import qualified Data.Map as M
import Data.Maybe (fromMaybe)
import qualified Data.Text as T
import qualified Data.Vector as VB

import Language.Haskell.TH

import qualified DataFrame.Internal.Column as C
import qualified DataFrame.Internal.DataFrame as D
import qualified DataFrame.Internal.Schema.TH as SchemaTH
import DataFrame.Typed.Record (
    HasSchema,
    Schema,
    recordsFromFrame,
    recordsToColumns,
    requireColumn,
 )
import DataFrame.Typed.Types (TypedDataFrame)
import DataFrame.Typed.Util (camelToSnake)

-- | Derive an untyped 'Schema' value and per-column accessors from a record.
deriveSchemaValues :: Name -> DecsQ
deriveSchemaValues = SchemaTH.deriveSchema

deriveSchema :: String -> D.DataFrame -> DecsQ
deriveSchema typeName df = do
    let cols = getSchemaInfo df
    let names = map fst cols
    case findDuplicate names of
        Just dup -> fail $ "Duplicate column name in DataFrame: " ++ T.unpack dup
        Nothing -> pure ()
    colTypes <- mapM mkColumnType cols
    let schemaType = foldr (\t acc -> PromotedConsT `AppT` t `AppT` acc) PromotedNilT colTypes
    let synName = mkName typeName
    pure [TySynD synName [] schemaType]

getSchemaInfo :: D.DataFrame -> [(T.Text, String)]
getSchemaInfo df =
    let orderedNames =
            map fst $
                L.sortBy (\(_, a) (_, b) -> compare a b) $
                    M.toList (D.columnIndices df)
     in map (\name -> (name, getColumnTypeStr name df)) orderedNames

getColumnTypeStr :: T.Text -> D.DataFrame -> String
getColumnTypeStr name df = case D.getColumn name df of
    Just col -> C.columnTypeString col
    Nothing -> error $ "Column not found: " ++ T.unpack name

mkColumnType :: (T.Text, String) -> Q Type
mkColumnType (name, tyStr) = do
    ty <- parseTypeString tyStr
    let nameLit = LitT (StrTyLit (T.unpack name))
    pure $ PromotedTupleT 2 `AppT` nameLit `AppT` ty

parseTypeString :: String -> Q Type
parseTypeString "Int" = pure $ ConT ''Int
parseTypeString "Double" = pure $ ConT ''Double
parseTypeString "Float" = pure $ ConT ''Float
parseTypeString "Bool" = pure $ ConT ''Bool
parseTypeString "Char" = pure $ ConT ''Char
parseTypeString "String" = pure $ ConT ''String
parseTypeString "Text" = pure $ ConT ''T.Text
parseTypeString "Integer" = pure $ ConT ''Integer
parseTypeString s
    | "Maybe " `L.isPrefixOf` s = do
        inner <- parseTypeString (L.drop 6 s)
        pure $ ConT ''Maybe `AppT` inner
parseTypeString s = fail $ "Unsupported column type in schema inference: " ++ s

findDuplicate :: (Eq a) => [a] -> Maybe a
findDuplicate [] = Nothing
findDuplicate (x : xs)
    | x `elem` xs = Just x
    | otherwise = findDuplicate xs

-- | Options controlling 'deriveSchemaFromTypeWith'.
data SchemaOptions = SchemaOptions
    { nameTransform :: String -> String
    -- ^ Map each selector name to a column name. Default: 'camelToSnake'.
    , schemaTypeName :: Maybe String
    -- ^ Override the generated type name. Default: @\<TypeName\>Schema@.
    , generateInstance :: Bool
    -- ^ When @True@ (default), also generate a 'HasSchema' instance.
    }

defaultSchemaOptions :: SchemaOptions
defaultSchemaOptions =
    SchemaOptions
        { nameTransform = camelToSnake
        , schemaTypeName = Nothing
        , generateInstance = True
        }

deriveSchemaFromType :: Name -> DecsQ
deriveSchemaFromType = deriveSchemaFromTypeWith defaultSchemaOptions

deriveSchemaFromTypeWith :: SchemaOptions -> Name -> DecsQ
deriveSchemaFromTypeWith opts tyName = do
    info <- reify tyName
    (rawTvbs, conName, vbts) <- extractRecord tyName info
    when (Prelude.null vbts) $
        fail $
            "deriveSchemaFromType: record "
                ++ show tyName
                ++ " has no fields"
    let origTyVarNames = map tyVarBndrName rawTvbs
        tyVarNames = map (mkName . nameBase) origTyVarNames
        tyVarEnv = zip origTyVarNames tyVarNames
        tvbs = map (renameTyVarBndr tyVarEnv) rawTvbs
        fields =
            [ (nameTransform opts (nameBase fName), fName, substTypeVars tyVarEnv ty)
            | (fName, _bang, ty) <- vbts
            ]
        colNames = [c | (c, _, _) <- fields]
    case findDuplicate colNames of
        Just dup ->
            fail $
                "deriveSchemaFromType: duplicate transformed column name "
                    ++ show dup
                    ++ " (consider customizing nameTransform via deriveSchemaFromTypeWith)"
        Nothing -> pure ()
    let synName = case schemaTypeName opts of
            Just s -> mkName s
            Nothing -> mkName (nameBase tyName ++ "Schema")
    let columnTypes =
            [ PromotedTupleT 2 `AppT` LitT (StrTyLit colName) `AppT` ty
            | (colName, _, ty) <- fields
            ]
        schemaType =
            foldr
                (\t acc -> PromotedConsT `AppT` t `AppT` acc)
                PromotedNilT
                columnTypes
        synDec = TySynD synName tvbs schemaType
    if generateInstance opts
        then do
            inst <- mkHasSchemaInstance tyName tyVarNames synName conName fields
            pure [synDec, inst]
        else pure [synDec]

#if MIN_VERSION_template_haskell(2,21,0)
type DataTyVarBndr = TyVarBndr BndrVis
#else
type DataTyVarBndr = TyVarBndr ()
#endif

tyVarBndrName :: TyVarBndr flag -> Name
tyVarBndrName (PlainTV n _) = n
tyVarBndrName (KindedTV n _ _) = n

renameTyVarBndr :: [(Name, Name)] -> TyVarBndr flag -> TyVarBndr flag
renameTyVarBndr env (PlainTV n flag) =
    PlainTV (fromMaybe n (lookup n env)) flag
renameTyVarBndr env (KindedTV n flag k) =
    KindedTV (fromMaybe n (lookup n env)) flag (substTypeVars env k)

substTypeVars :: [(Name, Name)] -> Type -> Type
substTypeVars [] = id
substTypeVars env = go
  where
    go :: (Data a) => a -> a
    go x = case cast x :: Maybe Type of
        Just (VarT n) -> case lookup n env of
            Just n' -> fromMaybe x (cast (VarT n'))
            Nothing -> x
        _ -> gmapT go x

typeMentionsAny :: [Name] -> Type -> Bool
typeMentionsAny [] _ = False
typeMentionsAny vars t = go t
  where
    go :: (Data a) => a -> Bool
    go x = case cast x :: Maybe Type of
        Just (VarT n) -> n `elem` vars
        _ -> or (gmapQ go x)

extractRecord :: Name -> Info -> Q ([DataTyVarBndr], Name, [VarBangType])
extractRecord _ (TyConI dec) = case dec of
    DataD _ _ tvbs _ [RecC conName fs] _ -> pure (tvbs, conName, fs)
    NewtypeD _ _ tvbs _ (RecC conName fs) _ -> pure (tvbs, conName, fs)
    DataD _ name _ _ _ _ ->
        fail $
            "deriveSchemaFromType: "
                ++ show name
                ++ " must have exactly one record constructor"
    NewtypeD _ name _ _ _ _ ->
        fail $
            "deriveSchemaFromType: "
                ++ show name
                ++ " newtype must use record syntax"
    other ->
        fail $
            "deriveSchemaFromType: unsupported declaration: " ++ show other
extractRecord tyName _ =
    fail $
        "deriveSchemaFromType: " ++ show tyName ++ " is not a data/newtype declaration"

mkHasSchemaInstance ::
    Name -> [Name] -> Name -> Name -> [(String, Name, Type)] -> Q Dec
mkHasSchemaInstance tyName tyVarNames synName conName fields = do
    toClause <- mkToColumnsClause fields
    fromClause <- mkFromColumnsClause conName fields
    let appliedType = foldl (\acc n -> AppT acc (VarT n)) (ConT tyName) tyVarNames
        appliedSyn = foldl (\acc n -> AppT acc (VarT n)) (ConT synName) tyVarNames
        polyFieldTys =
            L.nub
                [ ty
                | (_, _, ty) <- fields
                , typeMentionsAny tyVarNames ty
                ]
        cxt = [ConT ''C.Columnable `AppT` ty | ty <- polyFieldTys]
        instType = ConT ''HasSchema `AppT` appliedType
        schemaInst =
            TySynInstD
                (TySynEqn Nothing (ConT ''Schema `AppT` appliedType) appliedSyn)
    pure $
        InstanceD
            Nothing
            cxt
            instType
            [ schemaInst
            , FunD 'recordsToColumns [toClause]
            , FunD 'recordsFromFrame [fromClause]
            ]

mkToColumnsClause :: [(String, Name, Type)] -> Q Clause
mkToColumnsClause fields = do
    rs <- newName "rs"
    let mkPair (colName, fieldFn, _ty) =
            let nameE = AppE (VarE 'T.pack) (LitE (StringL colName))
                colE =
                    AppE
                        (VarE 'C.fromList)
                        ( AppE
                            (AppE (VarE 'map) (VarE fieldFn))
                            (VarE rs)
                        )
             in TupE [Just nameE, Just colE]
        listExp = ListE (map mkPair fields)
    pure $ Clause [VarP rs] (NormalB listExp) []

mkFromColumnsClause :: Name -> [(String, Name, Type)] -> Q Clause
mkFromColumnsClause conName fields = do
    df <- newName "df"
    iN <- newName "i"
    nN <- newName "n"
    vNames <- mapM (\k -> newName ("v" ++ show (k :: Int))) [0 .. length fields - 1]
    let mkBind v (colName, _, _ty) =
            let nameE = AppE (VarE 'T.pack) (LitE (StringL colName))
                callE =
                    AppE
                        (AppE (VarE 'requireColumn) nameE)
                        (VarE df)
             in BindS (VarP v) callE
        binds = zipWith mkBind vNames fields
        firstV = case vNames of
            (v0 : _) -> v0
            [] -> error "mkFromColumnsClause: empty fields (should have failed earlier)"
        lengthBind =
            LetS
                [ ValD
                    (VarP nN)
                    (NormalB (AppE (VarE 'VB.length) (VarE firstV)))
                    []
                ]
        indexE v =
            AppE (AppE (VarE 'VB.unsafeIndex) (VarE v)) (VarE iN)
        elemE =
            foldl
                (\acc v -> AppE acc (indexE v))
                (ConE conName)
                vNames
        nMinus1E =
            InfixE
                (Just (VarE nN))
                (VarE '(-))
                (Just (LitE (IntegerL 1)))
        rangeE = ArithSeqE (FromToR (LitE (IntegerL 0)) nMinus1E)
        compExp = CompE [BindS (VarP iN) rangeE, NoBindS elemE]
        rightE = AppE (ConE 'Right) compExp
        body = DoE Nothing (binds ++ [lengthBind, NoBindS rightE])
    pure $ Clause [VarP df] (NormalB body) []
