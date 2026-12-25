//! Local projection keys. Dictionaries never change identities or participate in replication.
use super::{ItemError, ItemResult, ItemSpaceKey, crdt};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult,
    sea_query::{
        Alias, BinOper, ColumnDef, Cond, Expr, ExprTrait, Func, Index, OnConflict, Query,
        SelectStatement, Table,
    },
};
use std::{collections::HashMap, sync::Arc};

/// The persisted EAV kind is local to the SQL projection, never the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::items) enum OwnerKind {
    Item,
    Edge,
}

impl OwnerKind {
    pub(in crate::items) fn as_i64(self) -> i64 {
        match self {
            Self::Item => 0,
            Self::Edge => 1,
        }
    }
}

/// A database-assigned key in one of the two owner tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::items) enum OwnerKey {
    Item(i64),
    Edge(i64),
}

impl OwnerKey {
    pub(in crate::items) fn kind(self) -> OwnerKind {
        match self {
            Self::Item(_) => OwnerKind::Item,
            Self::Edge(_) => OwnerKind::Edge,
        }
    }

    pub(in crate::items) fn key(self) -> i64 {
        match self {
            Self::Item(key) | Self::Edge(key) => key,
        }
    }
}

const SPACES: &str = "weft_item_space_key";
const NAMES: &str = "weft_item_name";
const PATHS: &str = "weft_item_path";
const MAX_CACHE_ENTRIES: usize = 1024;
const MAX_CACHE_KEY_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct DictionaryCache {
    names: HashMap<String, i64>,
    paths: HashMap<String, i64>,
    single_paths: HashMap<String, (i64, Arc<str>)>,
    key_bytes: usize,
}

impl DictionaryCache {
    fn can_cache(&self, key_bytes: usize) -> bool {
        self.names.len() + self.paths.len() + self.single_paths.len() < MAX_CACHE_ENTRIES
            && key_bytes <= MAX_CACHE_KEY_BYTES - self.key_bytes
    }

    pub(super) async fn find_name(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        name: &str,
    ) -> ItemResult<Option<i64>> {
        if let Some(id) = self.names.get(name) {
            return Ok(Some(*id));
        }
        let id = find_name(tx, space_id, name).await?;
        if let Some(id) = id
            && self.can_cache(name.len())
        {
            self.key_bytes += name.len();
            self.names.insert(name.to_owned(), id);
        }
        Ok(id)
    }
}

/// One projection batch's dictionary, bound to its locked transaction and space.
/// Only successful interns are cached. Full values decide identity, and names
/// and canonical path JSON share both limits. Overflow keeps using the database.
pub(super) struct Dictionary<'tx> {
    tx: &'tx DatabaseTransaction,
    space_id: i64,
    cache: DictionaryCache,
}

impl<'tx> Dictionary<'tx> {
    #[cfg(test)]
    pub(super) fn new(tx: &'tx DatabaseTransaction, space_id: i64) -> Self {
        Self::with_cache(tx, space_id, DictionaryCache::default())
    }

    pub(super) fn with_cache(
        tx: &'tx DatabaseTransaction,
        space_id: i64,
        cache: DictionaryCache,
    ) -> Self {
        Self {
            tx,
            space_id,
            cache,
        }
    }

    pub(super) fn into_cache(self) -> DictionaryCache {
        self.cache
    }

    pub(super) async fn name_id(&mut self, name: &str) -> ItemResult<i64> {
        if let Some(id) = self.cache.names.get(name) {
            return Ok(*id);
        }
        let id = intern_name(self.tx, self.space_id, name).await?;
        if self.cache.can_cache(name.len()) {
            self.cache.key_bytes += name.len();
            self.cache.names.insert(name.to_owned(), id);
        }
        Ok(id)
    }

    #[cfg(test)]
    pub(super) async fn path_id(&mut self, path: &[String]) -> ItemResult<i64> {
        if let [root] = path {
            return Ok(self.single_segment_path(root).await?.0);
        }
        let root = path.first().ok_or(ItemError::InvalidPage)?;
        let encoded = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
        self.path_id_encoded(&encoded, root).await
    }

    pub(super) async fn single_segment_path(&mut self, root: &str) -> ItemResult<(i64, Arc<str>)> {
        if let Some((id, encoded)) = self.cache.single_paths.get(root) {
            return Ok((*id, encoded.clone()));
        }
        let encoded = serde_json::to_string(&[root]).map_err(|_| ItemError::InvalidPage)?;
        let id = self.path_id_encoded(&encoded, root).await?;
        let shared: Arc<str> = Arc::from(encoded);
        let extra = root.len().saturating_add(shared.len());
        if self.cache.can_cache(extra) {
            self.cache.key_bytes += extra;
            self.cache
                .single_paths
                .insert(root.to_owned(), (id, shared.clone()));
        }
        Ok((id, shared))
    }

    pub(super) async fn path_id_encoded(&mut self, encoded: &str, root: &str) -> ItemResult<i64> {
        if let Some(id) = self.cache.paths.get(encoded) {
            return Ok(*id);
        }
        let id = self.intern_path_encoded(encoded, root).await?;
        if self.cache.can_cache(encoded.len()) {
            self.cache.key_bytes += encoded.len();
            self.cache.paths.insert(encoded.to_owned(), id);
        }
        Ok(id)
    }

    async fn intern_path_encoded(&mut self, encoded: &str, root: &str) -> ItemResult<i64> {
        if self.space_id <= 0 {
            return Err(ItemError::Schema);
        }
        let hash = blake3::hash(encoded.as_bytes()).as_bytes().to_vec();
        let query = Query::select()
            .column(Alias::new("path_id"))
            .from(Alias::new(PATHS))
            .and_where(col("space_id").eq(self.space_id))
            .and_where(col("path_hash").eq(hash.clone()))
            .and_where(col("path").eq(encoded))
            .to_owned();
        if let Some(row) = db!(self.tx.query_one(&query))? {
            return positive(&row, "path_id");
        }
        let root_name_id = self.name_id(root).await?;
        let insert = Query::insert()
            .into_table(Alias::new(PATHS))
            .columns(["space_id", "path_hash", "path", "root_name_id"].map(Alias::new))
            .values_panic([
                self.space_id.into(),
                hash.into(),
                encoded.into(),
                root_name_id.into(),
            ])
            .returning_col(Alias::new("path_id"))
            .to_owned();
        positive(
            &db!(self.tx.query_one(&insert))?.ok_or(ItemError::Schema)?,
            "path_id",
        )
    }
}

fn col(name: &str) -> Expr {
    Expr::col(Alias::new(name))
}
fn field(alias: &str, name: &str) -> Expr {
    Expr::col((Alias::new(alias), Alias::new(name)))
}
fn scalar(query: SelectStatement) -> Expr {
    Expr::SubQuery(None, Box::new(query.into()))
}
fn space_query(key: &ItemSpaceKey) -> SelectStatement {
    Query::select()
        .column(Alias::new("space_id"))
        .from(Alias::new(SPACES))
        .and_where(col("app_id").eq(&key.app_id))
        .and_where(col("workspace_id").eq(&key.workspace_id))
        .to_owned()
}

pub(crate) fn space_expr(key: &ItemSpaceKey) -> Expr {
    scalar(space_query(key))
}
pub(crate) fn scope(key: &ItemSpaceKey, alias: &str) -> Cond {
    Cond::all().add(field(alias, "space_id").eq(space_expr(key)))
}
pub(crate) fn same_space(left: &str, right: &str) -> Expr {
    field(left, "space_id").eq(field(right, "space_id"))
}
/// Public Item IDs keep their local key for the lifetime of the projection.
pub(crate) fn item_key(space: Expr, uuid: impl Into<Expr>) -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("local_id"))
            .from_as(Alias::new("weft_item"), Alias::new("endpoint_key"))
            .and_where(field("endpoint_key", "space_id").eq(space))
            .and_where(field("endpoint_key", "item_id").eq(uuid.into()))
            .to_owned(),
    )
}
pub(crate) fn name_expr(space: Expr, name: impl Into<Expr>) -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("name_id"))
            .from(Alias::new(NAMES))
            .and_where(col("space_id").eq(space))
            .and_where(col("name").eq(name.into()))
            .to_owned(),
    )
}
pub(crate) fn name_value(id: Expr) -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("name"))
            .from(Alias::new(NAMES))
            .and_where(col("name_id").eq(id))
            .to_owned(),
    )
}
pub(super) fn path_query(space: Expr, path: &[String]) -> ItemResult<SelectStatement> {
    let path = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
    let hash = blake3::hash(path.as_bytes()).as_bytes().to_vec();
    Ok(Query::select()
        .column(Alias::new("path_id"))
        .from(Alias::new(PATHS))
        .and_where(col("space_id").eq(space))
        .and_where(col("path_hash").eq(hash))
        .and_where(col("path").eq(path))
        .to_owned())
}
pub(crate) fn path_expr(space: Expr, path: &[String]) -> ItemResult<Expr> {
    Ok(scalar(path_query(space, path)?))
}
pub(crate) fn uuid_bytes(id: &str) -> ItemResult<Vec<u8>> {
    Ok(crdt::node_id(id)?.as_bytes().to_vec())
}
pub(crate) fn uuid_string(bytes: &[u8]) -> ItemResult<String> {
    uuid::Uuid::from_slice(bytes)
        .map(|id| id.to_string())
        .map_err(|_| ItemError::Schema)
}
pub(crate) fn uuid_result(row: &QueryResult, prefix: &str, column: &str) -> ItemResult<String> {
    uuid_string(&row.try_get::<Vec<u8>>(prefix, column)?)
}

/// Decode only at text-domain boundaries, including the established shuffle hash preimage.
pub(crate) fn uuid_text(backend: DbBackend, bytes: Expr) -> Expr {
    let missing = bytes.clone().is_null();
    let hex: Expr = if backend == DbBackend::Postgres {
        Func::cust(Alias::new("encode"))
            .args([bytes, Expr::val("hex")])
            .into()
    } else {
        Func::lower(Func::cust(Alias::new("hex")).arg(bytes)).into()
    };
    let part = |start: i32, len: i32| -> Expr {
        Func::cust(Alias::new("substr"))
            .args([hex.clone(), start.into(), len.into()])
            .into()
    };
    let text =
        [(9, 4), (13, 4), (17, 4), (21, 12)]
            .into_iter()
            .fold(part(1, 8), |text, (start, len)| {
                text.binary(BinOper::Custom("||"), "-")
                    .binary(BinOper::Custom("||"), part(start, len))
            });
    Expr::case(missing, Expr::val(None::<String>))
        .finally(text)
        .into()
}

pub(super) fn uuid_check(backend: DbBackend, bytes: Expr) -> Expr {
    let width = Expr::from(Func::cust(Alias::new("length")).arg(bytes.clone())).eq(16);
    if backend == DbBackend::Sqlite {
        width.and(Expr::from(Func::cust(Alias::new("typeof")).arg(bytes)).eq("blob"))
    } else {
        width
    }
}

pub(crate) async fn find_space(
    tx: &impl ConnectionTrait,
    key: &ItemSpaceKey,
) -> ItemResult<Option<i64>> {
    db!(tx.query_one(&space_query(key)))?
        .map(|row| positive(&row, "space_id"))
        .transpose()
}
fn positive(row: &QueryResult, column: &str) -> ItemResult<i64> {
    let id: i64 = row.try_get("", column)?;
    if id <= 0 {
        return Err(ItemError::Schema);
    }
    Ok(id)
}

/// The caller holds the existing natural-space write lock through commit.
pub(crate) async fn ensure_space(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<i64> {
    crdt::validate_key(key)?;
    if let Some(id) = find_space(tx, key).await? {
        return Ok(id);
    }
    let insert = Query::insert()
        .into_table(Alias::new(SPACES))
        .columns(["app_id", "workspace_id"].map(Alias::new))
        .values_panic([key.app_id.clone().into(), key.workspace_id.clone().into()])
        .on_conflict(
            OnConflict::columns([Alias::new("app_id"), Alias::new("workspace_id")])
                .do_nothing()
                .to_owned(),
        )
        .to_owned();
    db!(tx.execute(&insert))?;
    find_space(tx, key).await?.ok_or(ItemError::Schema)
}

pub(crate) async fn find_name(
    tx: &DatabaseTransaction,
    space_id: i64,
    name: &str,
) -> ItemResult<Option<i64>> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    let query = Query::select()
        .column(Alias::new("name_id"))
        .from(Alias::new(NAMES))
        .and_where(col("space_id").eq(space_id))
        .and_where(col("name").eq(name))
        .to_owned();
    db!(tx.query_one(&query))?
        .map(|row| positive(&row, "name_id"))
        .transpose()
}

pub(crate) async fn find_path(
    tx: &DatabaseTransaction,
    space_id: i64,
    path: &[String],
) -> ItemResult<Option<i64>> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    if path.is_empty() {
        return Err(ItemError::InvalidPage);
    }
    let query = path_query(space_id.into(), path)?;
    db!(tx.query_one(&query))?
        .map(|row| positive(&row, "path_id"))
        .transpose()
}

pub(crate) async fn find_names(
    tx: &DatabaseTransaction,
    space_id: i64,
    names: &[&str],
) -> ItemResult<HashMap<String, Option<i64>>> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    let mut resolved: HashMap<String, Option<i64>> =
        names.iter().map(|&name| (name.to_owned(), None)).collect();
    if resolved.is_empty() {
        return Ok(resolved);
    }
    if resolved.len() == 1 {
        let name = names[0];
        if let Some(id) = find_name(tx, space_id, name).await? {
            resolved.insert(name.to_owned(), Some(id));
        }
        return Ok(resolved);
    }
    let unique: Vec<&str> = resolved.keys().map(String::as_str).collect();
    let mut found = Vec::new();
    for chunk in unique.chunks(128) {
        let query = Query::select()
            .columns([Alias::new("name"), Alias::new("name_id")])
            .from(Alias::new(NAMES))
            .and_where(col("space_id").eq(space_id))
            .and_where(col("name").is_in(chunk.iter().copied()))
            .to_owned();
        for row in db!(tx.query_all(&query))? {
            let name: String = row.try_get("", "name")?;
            let id = positive(&row, "name_id")?;
            found.push((name, id));
        }
    }
    for (name, id) in found {
        resolved.insert(name, Some(id));
    }
    Ok(resolved)
}

pub(crate) async fn find_paths(
    tx: &DatabaseTransaction,
    space_id: i64,
    paths: &[&[String]],
) -> ItemResult<HashMap<Vec<String>, Option<i64>>> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    let mut resolved: HashMap<Vec<String>, Option<i64>> = HashMap::new();
    let mut encoded_map: HashMap<String, Vec<String>> = HashMap::new();
    for &path in paths {
        if path.is_empty() {
            return Err(ItemError::InvalidPage);
        }
        if resolved.contains_key(path) {
            continue;
        }
        let encoded = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
        resolved.insert(path.to_vec(), None);
        encoded_map.insert(encoded, path.to_vec());
    }
    if resolved.is_empty() {
        return Ok(resolved);
    }
    if resolved.len() == 1 {
        let path = paths[0];
        if let Some(id) = find_path(tx, space_id, path).await? {
            resolved.insert(path.to_vec(), Some(id));
        }
        return Ok(resolved);
    }
    let entries: Vec<(&str, Vec<u8>)> = encoded_map
        .keys()
        .map(|encoded| {
            (
                encoded.as_str(),
                blake3::hash(encoded.as_bytes()).as_bytes().to_vec(),
            )
        })
        .collect();
    for chunk in entries.chunks(64) {
        let query = Query::select()
            .columns([Alias::new("path"), Alias::new("path_id")])
            .from(Alias::new(PATHS))
            .and_where(col("space_id").eq(space_id))
            .and_where(col("path_hash").is_in(chunk.iter().map(|(_, hash)| hash.clone())))
            .and_where(col("path").is_in(chunk.iter().map(|(path, _)| *path)))
            .to_owned();
        for row in db!(tx.query_all(&query))? {
            let encoded: String = row.try_get("", "path")?;
            let id = positive(&row, "path_id")?;
            if let Some(path) = encoded_map.get(&encoded) {
                resolved.insert(path.clone(), Some(id));
            }
        }
    }
    Ok(resolved)
}

pub(crate) async fn intern_name(
    tx: &DatabaseTransaction,
    space_id: i64,
    name: &str,
) -> ItemResult<i64> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    let query = Query::select()
        .column(Alias::new("name_id"))
        .from(Alias::new(NAMES))
        .and_where(col("space_id").eq(space_id))
        .and_where(col("name").eq(name))
        .to_owned();
    if let Some(row) = db!(tx.query_one(&query))? {
        return positive(&row, "name_id");
    }
    let insert = Query::insert()
        .into_table(Alias::new(NAMES))
        .columns(["space_id", "name"].map(Alias::new))
        .values_panic([space_id.into(), name.into()])
        .returning_col(Alias::new("name_id"))
        .to_owned();
    positive(
        &db!(tx.query_one(&insert))?.ok_or(ItemError::Schema)?,
        "name_id",
    )
}

pub(crate) async fn intern_path(
    tx: &DatabaseTransaction,
    space_id: i64,
    path: &[String],
) -> ItemResult<i64> {
    if space_id <= 0 {
        return Err(ItemError::Schema);
    }
    let root = path.first().ok_or(ItemError::InvalidPage)?;
    let query = path_query(space_id.into(), path)?;
    if let Some(row) = db!(tx.query_one(&query))? {
        return positive(&row, "path_id");
    }
    let root_name_id = intern_name(tx, space_id, root).await?;
    let encoded = serde_json::to_string(path).map_err(|_| ItemError::Schema)?;
    let hash = blake3::hash(encoded.as_bytes()).as_bytes().to_vec();
    let insert = Query::insert()
        .into_table(Alias::new(PATHS))
        .columns(["space_id", "path_hash", "path", "root_name_id"].map(Alias::new))
        .values_panic([
            space_id.into(),
            hash.into(),
            encoded.into(),
            root_name_id.into(),
        ])
        .returning_col(Alias::new("path_id"))
        .to_owned();
    positive(
        &db!(tx.query_one(&insert))?.ok_or(ItemError::Schema)?,
        "path_id",
    )
}

pub(super) const TABLES: &[(&str, &[&str])] = &[
    (SPACES, &["space_id", "app_id", "workspace_id"]),
    (NAMES, &["name_id", "space_id", "name"]),
    (
        PATHS,
        &["path_id", "space_id", "path_hash", "path", "root_name_id"],
    ),
];

pub(super) const INDEXES: &[(&str, &str, [&str; 2], bool)] = &[
    (
        "weft_item_space_key_natural",
        SPACES,
        ["app_id", "workspace_id"],
        true,
    ),
    ("weft_item_name_value", NAMES, ["space_id", "name"], true),
    (
        "weft_item_path_hash",
        PATHS,
        ["space_id", "path_hash"],
        false,
    ),
];

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let collation = if tx.get_database_backend() == DbBackend::Postgres {
        "COLLATE \"C\""
    } else {
        "COLLATE BINARY"
    };
    for &(table, columns) in TABLES {
        let id = columns[0];
        let mut create = Table::create();
        create.table(Alias::new(table)).col(
            ColumnDef::new(Alias::new(id))
                .big_integer()
                .not_null()
                .auto_increment()
                .primary_key()
                .check(col(id).gt(0_i64)),
        );
        if table == SPACES {
            for name in ["app_id", "workspace_id"] {
                create.col(
                    ColumnDef::new(Alias::new(name))
                        .text()
                        .not_null()
                        .extra(collation),
                );
            }
        } else {
            create.col(
                ColumnDef::new(Alias::new("space_id"))
                    .big_integer()
                    .not_null(),
            );
            if table == NAMES {
                create.col(
                    ColumnDef::new(Alias::new("name"))
                        .text()
                        .not_null()
                        .extra(collation),
                );
            } else {
                create
                    .col(
                        ColumnDef::new(Alias::new("path_hash"))
                            .blob()
                            .not_null()
                            .check(
                                Expr::from(Func::cust(Alias::new("length")).arg(col("path_hash")))
                                    .eq(32),
                            ),
                    )
                    .col(
                        ColumnDef::new(Alias::new("path"))
                            .text()
                            .not_null()
                            .extra(collation),
                    )
                    .col(
                        ColumnDef::new(Alias::new("root_name_id"))
                            .big_integer()
                            .not_null(),
                    );
            }
        }
        db!(tx.execute(&create))?;
    }
    for &(name, table, columns, unique) in INDEXES {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        for column in columns {
            index.col(Alias::new(column));
        }
        if unique {
            index.unique();
        }
        db!(tx.execute(&index))?;
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "physical_keys_contracts.rs"]
mod contracts;
