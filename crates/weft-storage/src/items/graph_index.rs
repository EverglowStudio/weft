//! Rebuildable, owner-scoped type and lossless property search projections.
use super::{
    ItemError, ItemProperties, ItemResult, ItemScalar, ItemSpaceKey,
    apply_timing::{Phase, RebuildPhase, RebuildTimer, Timer, timed},
    crdt, physical_keys,
    physical_keys::OwnerKey,
    query_source::QueryTable,
    retained_inputs,
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, ColumnDef, Cond, Expr, ExprTrait, Func, Index, Query, Table},
};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

pub(super) mod auxiliary;

pub(super) const TYPE_COLUMNS: [&str; 5] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "type_id",
    "valid_from",
];
pub(super) const PROPERTY_COLUMNS: [&str; 10] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "entry_id",
    "path_id",
    "value_kind",
    "value_key",
    "value_hash",
    "value_data",
    "valid_from",
];
pub(super) const REBUILD_INDEX_NAMES: [&str; 5] = [
    "weft_item_type_lookup",
    "weft_item_property_lookup",
    auxiliary::REBUILD_INDEX_NAMES[0],
    auxiliary::REBUILD_INDEX_NAMES[1],
    auxiliary::REBUILD_INDEX_NAMES[2],
];
const BINARY_PROPERTY_COLUMNS: [&str; 4] = ["entry_id", "value_key", "value_hash", "value_data"];
const VALUE_PREFIX_BYTES: usize = 64;
// At most 10,240 parameters per statement, within SQLite and PostgreSQL limits.
const INSERT_ROWS: usize = 1024;
const SORT_BUFFER_ROWS: usize = INSERT_ROWS * 8;

struct TypeRow {
    owner_kind: i64,
    owner_key: i64,
    type_id: i64,
}

struct PropertyRow {
    owner_kind: i64,
    owner_key: i64,
    entry_id: [u8; 32],
    path_id: i64,
    value_kind: &'static str,
    value_hash: [u8; 32],
    value_data: Vec<u8>,
}

impl PropertyRow {
    fn value_prefix(&self) -> &[u8] {
        &self.value_data[..self.value_data.len().min(VALUE_PREFIX_BYTES)]
    }
}

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    auxiliary::create_schema(tx).await?;
    // Byte ordering must be identical on SQLite and databases with a locale collation.
    let collation = if tx.get_database_backend() == DbBackend::Postgres {
        "COLLATE \"C\""
    } else {
        "COLLATE BINARY"
    };
    for (table, columns) in [
        ("weft_item_type", TYPE_COLUMNS.as_slice()),
        ("weft_item_property", PROPERTY_COLUMNS.as_slice()),
    ] {
        let mut create = Table::create();
        create.table(Alias::new(table));
        let mut primary = Index::create();
        for column in columns {
            let mut definition = ColumnDef::new(Alias::new(*column));
            if *column == "valid_from" {
                definition.big_integer().default(0);
            } else if matches!(
                *column,
                "space_id" | "owner_kind" | "owner_key" | "type_id" | "path_id"
            ) {
                definition.big_integer();
            } else if BINARY_PROPERTY_COLUMNS.contains(column) {
                definition.blob();
            } else {
                definition.text().extra(collation);
            }
            if *column == "owner_kind" {
                definition.check(Expr::col(Alias::new(*column)).is_in([0_i64, 1_i64]));
            } else if *column == "owner_key" {
                definition.check(Expr::col(Alias::new(*column)).gt(0_i64));
            }
            create.col(definition.not_null());
        }
        // Full paths/values are deliberately absent from every B-tree, including the PK.
        for column in &columns[..4] {
            primary.col(Alias::new(*column));
        }
        create.primary_key(&mut primary);
        if table == "weft_item_type" && tx.get_database_backend() == DbBackend::Sqlite {
            create.extra("WITHOUT ROWID");
        }
        db!(tx.execute(&create))?;
    }
    create_type_property_indexes(tx).await
}

async fn create_type_property_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    for (name, table, columns) in [
        (
            "weft_item_type_lookup",
            "weft_item_type",
            vec!["space_id", "type_id", "owner_kind", "owner_key"],
        ),
        (
            "weft_item_property_lookup",
            "weft_item_property",
            vec![
                "space_id",
                "path_id",
                "value_kind",
                "value_hash",
                "owner_kind",
                "owner_key",
            ],
        ),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        for column in columns {
            index.col(Alias::new(column));
        }
        db!(tx.execute(&index))?;
    }
    // Both primary keys begin with (space, owner kind, owner key), covering owner deletion.
    Ok(())
}

pub(super) async fn create_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    auxiliary::create_rebuild_indexes(tx).await?;
    create_type_property_indexes(tx).await
}

pub(super) struct EncodedPropertyRow {
    pub path: String,
    pub entry_id: Vec<u8>,
    pub value_kind: String,
    pub value_key: Vec<u8>,
    pub value_hash: Vec<u8>,
    pub value_data: Vec<u8>,
}

pub(super) fn encode_indexed_values(
    properties: &ItemProperties,
    indexed: &BTreeSet<String>,
) -> ItemResult<(Vec<EncodedPropertyRow>, BTreeMap<String, i64>)> {
    let mut rows = BTreeSet::new();
    let mut times = BTreeMap::new();
    for (name, value) in properties {
        if indexed.contains(name) {
            collect(&mut vec![name.clone()], value, &mut rows, &mut times)?;
        }
    }
    let mut encoded = Vec::with_capacity(rows.len());
    for (path, kind, value) in rows {
        let entry_id = entry_id_hash(&path, kind, &value)?.to_vec();
        encoded.push(EncodedPropertyRow {
            path,
            entry_id,
            value_kind: kind.to_owned(),
            value_key: key_prefix(&value).to_vec(),
            value_hash: value_hash(&value),
            value_data: value.into_bytes(),
        });
    }
    Ok((encoded, times))
}

pub(super) async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    auxiliary::validate_schema(conn).await?;
    for (table, columns) in [
        ("weft_item_type", TYPE_COLUMNS.as_slice()),
        ("weft_item_property", PROPERTY_COLUMNS.as_slice()),
    ] {
        let mut query = Query::select();
        query.from(Alias::new(table)).limit(0);
        for column in columns {
            query.column(Alias::new(*column));
        }
        db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    }
    // An empty old Item layout has no space version row. Check the declared
    // binary columns as well, without reading property payloads or changing DDL.
    let mut query = Query::select();
    let (name, data_type) = if conn.get_database_backend() == DbBackend::Sqlite {
        query
            .column(Alias::new("name"))
            .expr_as(Expr::col(Alias::new("type")), Alias::new("data_type"))
            .from_function(
                Func::cust(Alias::new("pragma_table_info")).arg("weft_item_property"),
                Alias::new("columns"),
            );
        ("name", "blob")
    } else {
        query
            .expr_as(Expr::col(Alias::new("column_name")), Alias::new("name"))
            .column(Alias::new("data_type"))
            .from((Alias::new("information_schema"), Alias::new("columns")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq("weft_item_property"));
        ("column_name", "bytea")
    };
    query.and_where(Expr::col(Alias::new(name)).is_in(BINARY_PROPERTY_COLUMNS));
    let rows = db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    if rows.len() != BINARY_PROPERTY_COLUMNS.len() {
        return Err(ItemError::Schema);
    }
    for row in rows {
        if !row
            .try_get::<String>("", "data_type")
            .map_err(|_| ItemError::Schema)?
            .eq_ignore_ascii_case(data_type)
        {
            return Err(ItemError::Schema);
        }
    }
    Ok(())
}

pub(super) async fn clear(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    all: bool,
) -> ItemResult<()> {
    auxiliary::clear(tx, key, all).await?;
    for (table, phase) in [
        ("weft_item_type", RebuildPhase::ClearTypes),
        ("weft_item_property", RebuildPhase::ClearProperties),
    ] {
        let mut query = Query::delete();
        query.from_table(Alias::new(table));
        if !all {
            query.cond_where(physical_keys::scope(key, table));
        }
        RebuildTimer::start(phase).finish(db!(tx.execute(&query)))?;
    }
    Ok(())
}

/// Bounded INSERTs for distinct dirty owners in one shard projection.
/// The caller must flush before returning or reading these indexes; errors
/// abandon the buffers and require the same transaction rollback as projection.
pub(super) struct Batch<'a> {
    tx: &'a DatabaseTransaction,
    key: &'a ItemSpaceKey,
    next: i64,
    space_id: i64,
    has_retainers: bool,
    dictionary: physical_keys::Dictionary<'a>,
    types: Vec<TypeRow>,
    properties: Vec<PropertyRow>,
    indexed: BTreeSet<String>,
    auxiliary: auxiliary::Batch,
}

impl<'a> Batch<'a> {
    pub(super) async fn new(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
    ) -> ItemResult<Self> {
        let has_retainers = retained_inputs::has_active_retainers(tx, key).await?;
        Self::new_with_retainers(tx, key, next, has_retainers).await
    }

    pub(super) async fn new_with_retainers(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
        has_retainers: bool,
    ) -> ItemResult<Self> {
        Self::with_policy_retainers(
            tx,
            key,
            next,
            super::graph_schema::value_indexes(tx, key).await?,
            has_retainers,
        )
        .await
    }

    pub(super) async fn with_policy(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
        indexed: BTreeSet<String>,
    ) -> ItemResult<Self> {
        let has_retainers = retained_inputs::has_active_retainers(tx, key).await?;
        Self::with_policy_retainers(tx, key, next, indexed, has_retainers).await
    }

    pub(super) async fn with_policy_retainers(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
        indexed: BTreeSet<String>,
        has_retainers: bool,
    ) -> ItemResult<Self> {
        let space_id = physical_keys::ensure_space(tx, key).await?;
        Ok(Self::with_policy_retainers_cached(
            tx,
            key,
            space_id,
            next,
            indexed,
            has_retainers,
            physical_keys::DictionaryCache::default(),
        ))
    }

    pub(super) fn with_policy_retainers_cached(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        space_id: i64,
        next: i64,
        indexed: BTreeSet<String>,
        has_retainers: bool,
        dict_cache: physical_keys::DictionaryCache,
    ) -> Self {
        Self {
            space_id,
            has_retainers,
            dictionary: physical_keys::Dictionary::with_cache(tx, space_id, dict_cache),
            tx,
            key,
            next,
            types: Vec::new(),
            properties: Vec::new(),
            indexed,
            auxiliary: auxiliary::Batch::new(space_id, next),
        }
    }

    pub(super) async fn name_id(&mut self, name: &str) -> ItemResult<i64> {
        self.dictionary.name_id(name).await
    }

    /// Remove stale rows immediately, even when the replacement is empty.
    /// Only a canonically new owner may skip deletion. Projection visits each
    /// dirty owner once, so a later DELETE cannot erase this batch's queued rows.
    pub(super) async fn project(
        &mut self,
        owner: OwnerKey,
        replace_existing: bool,
        types: &[String],
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        let _timer = Timer::start(Phase::IndexMaintenance);
        if owner.key() <= 0 {
            return Err(ItemError::Schema);
        }
        // Both inputs were canonicalized and serialized by the owner projection.
        if replace_existing {
            for table in [
                QueryTable::Type,
                QueryTable::Presence,
                QueryTable::Reference,
            ] {
                self.delete_owner(table, owner).await?;
            }
        }
        self.auxiliary
            .project_dependencies(self.tx, &mut self.dictionary, owner, properties)
            .await?;
        let owner_kind = owner.kind().as_i64();
        let owner_key = owner.key();
        for name in types {
            let type_id = self.name_id(name).await?;
            self.types.push(TypeRow {
                owner_kind,
                owner_key,
                type_id,
            });
            if self.types.len() >= SORT_BUFFER_ROWS {
                self.flush_types().await?;
            }
        }
        self.project_values(owner, replace_existing, properties)
            .await
    }

    async fn delete_owner(&self, table: QueryTable, owner: OwnerKey) -> ItemResult<()> {
        self.delete_matching(table, owner, None).await
    }

    async fn delete_matching(
        &self,
        table: QueryTable,
        owner: OwnerKey,
        extra: Option<Cond>,
    ) -> ItemResult<()> {
        let mut filter = Cond::all()
            .add(Expr::col(Alias::new("owner_kind")).eq(owner.kind().as_i64()))
            .add(Expr::col(Alias::new("owner_key")).eq(owner.key()));
        if let Some(extra) = extra {
            filter = filter.add(extra);
        }
        if self.has_retainers {
            retained_inputs::capture(self.tx, self.key, table, filter.clone(), self.next).await?;
        }
        let delete = Query::delete()
            .from_table(Alias::new(table.name()))
            .and_where(Expr::col(Alias::new("space_id")).eq(self.space_id))
            .cond_where(filter)
            .to_owned();
        timed!(IndexDelete, db!(self.tx.execute(&delete)))?;
        Ok(())
    }

    /// Field-level partial projection driven by Loro `MapDiff` (`EntityDiff`).
    /// Touches only changed types and changed top-level property/index entries.
    pub(super) async fn project_partial(
        &mut self,
        owner: OwnerKey,
        diff: &crdt::EntityDiff,
        old_types_json: &str,
        new_types: &[String],
        old_properties_json: &str,
        new_properties: &ItemProperties,
    ) -> ItemResult<()> {
        if diff.full {
            return self.project(owner, true, new_types, new_properties).await;
        }
        if !diff.types_changed && diff.properties.is_empty() {
            return Ok(());
        }
        let _timer = Timer::start(Phase::IndexMaintenance);
        if owner.key() <= 0 {
            return Err(ItemError::Schema);
        }
        if diff.types_changed {
            let old_types: Vec<String> =
                serde_json::from_str(old_types_json).map_err(|_| ItemError::Schema)?;
            let old_set: BTreeSet<String> = old_types.into_iter().collect();
            let new_set: BTreeSet<String> = crdt::canonical_types(new_types)?.into_iter().collect();
            let mut removed_ids = Vec::new();
            for name in old_set.difference(&new_set) {
                removed_ids.push(self.name_id(name).await?);
            }
            for chunk in removed_ids.chunks(INSERT_ROWS) {
                self.delete_matching(
                    QueryTable::Type,
                    owner,
                    Some(Cond::all().add(Expr::col(Alias::new("type_id")).is_in(chunk.to_vec()))),
                )
                .await?;
            }
            for name in new_set.difference(&old_set) {
                let type_id = self.name_id(name).await?;
                self.types.push(TypeRow {
                    owner_kind: owner.kind().as_i64(),
                    owner_key: owner.key(),
                    type_id,
                });
                if self.types.len() >= SORT_BUFFER_ROWS {
                    self.flush_types().await?;
                }
            }
        }
        if diff.properties.is_empty() {
            return Ok(());
        }
        let old_properties: ItemProperties =
            serde_json::from_str(old_properties_json).map_err(|_| ItemError::Schema)?;
        let mut removed_presence = Vec::new();
        let mut added_presence = Vec::new();
        let mut removed_refs: Vec<(i64, Vec<Vec<u8>>)> = Vec::new();
        let mut added_refs: Vec<(i64, [u8; 16])> = Vec::new();
        let mut removed_time_paths = Vec::new();
        let mut added_times = Vec::new();
        let mut removed_entry_ids: Vec<Vec<u8>> = Vec::new();
        let mut added_prop_rows: Vec<(i64, String, &'static str, String)> = Vec::new();

        for prop_name in &diff.properties {
            let old_val = old_properties.get(prop_name);
            let new_val = new_properties.get(prop_name);
            if old_val == new_val {
                continue;
            }
            let prop_id = self.name_id(prop_name).await?;
            match (old_val.is_some(), new_val.is_some()) {
                (true, false) => removed_presence.push(prop_id),
                (false, true) => added_presence.push(prop_id),
                _ => {}
            }
            let old_refs = old_val.map(auxiliary::references).unwrap_or_default();
            let new_refs = new_val.map(auxiliary::references).unwrap_or_default();
            if old_refs != new_refs {
                let mut del_targets = Vec::new();
                for target in old_refs.difference(&new_refs) {
                    del_targets.push(physical_keys::uuid_bytes(target)?);
                }
                if !del_targets.is_empty() {
                    removed_refs.push((prop_id, del_targets));
                }
                for target in new_refs.difference(&old_refs) {
                    added_refs.push((prop_id, *crdt::node_id(target)?.as_bytes()));
                }
            }
            if self.indexed.contains(prop_name) {
                let mut old_rows = BTreeSet::new();
                let mut old_times = BTreeMap::new();
                if let Some(value) = old_val {
                    collect(
                        &mut vec![prop_name.clone()],
                        value,
                        &mut old_rows,
                        &mut old_times,
                    )?;
                }
                let mut new_rows = BTreeSet::new();
                let mut new_times = BTreeMap::new();
                if let Some(value) = new_val {
                    collect(
                        &mut vec![prop_name.clone()],
                        value,
                        &mut new_rows,
                        &mut new_times,
                    )?;
                }
                for (path, old_t) in &old_times {
                    let new_t = new_times.get(path);
                    if new_t.is_none() || (self.has_retainers && new_t != Some(old_t)) {
                        removed_time_paths
                            .push(self.dictionary.path_id_encoded(path, prop_name).await?);
                    }
                }
                for (path, new_t) in &new_times {
                    if old_times.get(path) != Some(new_t) {
                        added_times.push((
                            self.dictionary.path_id_encoded(path, prop_name).await?,
                            *new_t,
                            !self.has_retainers && old_times.contains_key(path),
                        ));
                    }
                }
                for (path, kind, value) in old_rows.difference(&new_rows) {
                    removed_entry_ids.push(entry_id_hash(path, kind, value)?.to_vec());
                }
                for (path, kind, value) in new_rows.difference(&old_rows) {
                    let path_id = self.dictionary.path_id_encoded(path, prop_name).await?;
                    added_prop_rows.push((path_id, path.clone(), *kind, value.clone()));
                }
            }
        }

        for chunk in removed_presence.chunks(INSERT_ROWS) {
            self.delete_matching(
                QueryTable::Presence,
                owner,
                Some(Cond::all().add(Expr::col(Alias::new("property_id")).is_in(chunk.to_vec()))),
            )
            .await?;
        }
        for prop_id in added_presence {
            self.auxiliary
                .push_presence(self.tx, owner, prop_id)
                .await?;
        }
        for (prop_id, targets) in removed_refs {
            for chunk in targets.chunks(INSERT_ROWS) {
                self.delete_matching(
                    QueryTable::Reference,
                    owner,
                    Some(
                        Cond::all()
                            .add(Expr::col(Alias::new("property_id")).eq(prop_id))
                            .add(Expr::col(Alias::new("target_id")).is_in(chunk.to_vec())),
                    ),
                )
                .await?;
            }
        }
        for (prop_id, target_id) in added_refs {
            self.auxiliary
                .push_reference(self.tx, owner, prop_id, target_id)
                .await?;
        }
        for chunk in removed_time_paths.chunks(INSERT_ROWS) {
            self.delete_matching(
                QueryTable::Time,
                owner,
                Some(Cond::all().add(Expr::col(Alias::new("path_id")).is_in(chunk.to_vec()))),
            )
            .await?;
        }
        for (path_id, time_key, replace_existing) in added_times {
            self.auxiliary
                .push_time(self.tx, owner, path_id, time_key, replace_existing)
                .await?;
        }
        for chunk in removed_entry_ids.chunks(INSERT_ROWS) {
            self.delete_matching(
                QueryTable::Property,
                owner,
                Some(Cond::all().add(Expr::col(Alias::new("entry_id")).is_in(chunk.to_vec()))),
            )
            .await?;
        }
        let owner_kind = owner.kind().as_i64();
        let owner_key = owner.key();
        for (path_id, path, kind, value) in added_prop_rows {
            let entry_id = entry_id_hash(&path, kind, &value)?;
            let value_hash = *blake3::hash(value.as_bytes()).as_bytes();
            self.properties.push(PropertyRow {
                owner_kind,
                owner_key,
                entry_id,
                path_id,
                value_kind: kind,
                value_hash,
                value_data: value.into_bytes(),
            });
            if self.properties.len() >= SORT_BUFFER_ROWS {
                self.flush_properties().await?;
            }
        }
        Ok(())
    }

    /// Reconcile an owner's value projection under a final effective registry.
    /// Presence and reference dependencies remain independent of this policy.
    pub(super) async fn project_values(
        &mut self,
        owner: OwnerKey,
        replace_existing: bool,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        if owner.key() <= 0 {
            return Err(ItemError::Schema);
        }
        if replace_existing {
            for table in [QueryTable::Property, QueryTable::Time] {
                self.delete_owner(table, owner).await?;
            }
        }
        let owner_kind = owner.kind().as_i64();
        let owner_key = owner.key();
        for (name, value) in properties {
            if !self.indexed.contains(name) {
                continue;
            }
            match value {
                serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                    let mut rows = BTreeSet::new();
                    let mut times = BTreeMap::new();
                    collect(&mut vec![name.clone()], value, &mut rows, &mut times)?;
                    self.auxiliary
                        .project_times(self.tx, &mut self.dictionary, owner, name, &times)
                        .await?;
                    for (path, kind, encoded) in rows {
                        let path_id = self.dictionary.path_id_encoded(&path, name).await?;
                        let entry_id = entry_id_hash(&path, kind, &encoded)?;
                        let value_hash = *blake3::hash(encoded.as_bytes()).as_bytes();
                        self.properties.push(PropertyRow {
                            owner_kind,
                            owner_key,
                            entry_id,
                            path_id,
                            value_kind: kind,
                            value_hash,
                            value_data: encoded.into_bytes(),
                        });
                        if self.properties.len() >= SORT_BUFFER_ROWS {
                            self.flush_properties().await?;
                        }
                    }
                }
                _ => {
                    let (kind, encoded) = scalar_key_json(value)?;
                    let (path_id, path_encoded) = self.dictionary.single_segment_path(name).await?;
                    if let Some(timestamp) = value.as_i64() {
                        self.auxiliary
                            .push_time(self.tx, owner, path_id, timestamp, false)
                            .await?;
                    }
                    let entry_id = entry_id_hash(&path_encoded, kind, &encoded)?;
                    let value_hash = *blake3::hash(encoded.as_bytes()).as_bytes();
                    self.properties.push(PropertyRow {
                        owner_kind,
                        owner_key,
                        entry_id,
                        path_id,
                        value_kind: kind,
                        value_hash,
                        value_data: encoded.into_owned().into_bytes(),
                    });
                    if self.properties.len() >= SORT_BUFFER_ROWS {
                        self.flush_properties().await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn flush_types(&mut self) -> ItemResult<()> {
        if self.types.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.types);
        rows.sort_unstable_by(|left, right| {
            left.type_id
                .cmp(&right.type_id)
                .then_with(|| left.owner_kind.cmp(&right.owner_kind))
                .then_with(|| left.owner_key.cmp(&right.owner_key))
        });
        for chunk in rows.chunks(INSERT_ROWS) {
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item_type"))
                .columns(TYPE_COLUMNS.map(Alias::new));
            for row in chunk {
                insert
                    .values([
                        self.space_id.into(),
                        row.owner_kind.into(),
                        row.owner_key.into(),
                        row.type_id.into(),
                        self.next.into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            timed!(IndexTypeInsert, db!(self.tx.execute(&insert)))?;
        }
        Ok(())
    }

    async fn flush_properties(&mut self) -> ItemResult<()> {
        if self.properties.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.properties);
        rows.sort_unstable_by(|left, right| {
            left.path_id
                .cmp(&right.path_id)
                .then_with(|| left.value_kind.cmp(right.value_kind))
                .then_with(|| left.value_prefix().cmp(right.value_prefix()))
                .then_with(|| left.owner_kind.cmp(&right.owner_kind))
                .then_with(|| left.owner_key.cmp(&right.owner_key))
        });
        let mut iter = rows.into_iter();
        loop {
            let mut chunk = iter.by_ref().take(INSERT_ROWS).peekable();
            if chunk.peek().is_none() {
                break;
            }
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item_property"))
                .columns(PROPERTY_COLUMNS.map(Alias::new));
            for row in chunk {
                let value_key = row.value_prefix().to_vec();
                insert
                    .values([
                        self.space_id.into(),
                        row.owner_kind.into(),
                        row.owner_key.into(),
                        row.entry_id.to_vec().into(),
                        row.path_id.into(),
                        row.value_kind.into(),
                        value_key.into(),
                        row.value_hash.to_vec().into(),
                        row.value_data.into(),
                        self.next.into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            timed!(IndexPropertyInsert, db!(self.tx.execute(&insert)))?;
        }
        Ok(())
    }

    pub(super) async fn flush(mut self) -> ItemResult<()> {
        self.flush_types().await?;
        self.flush_properties().await?;
        self.auxiliary.flush(self.tx).await
    }

    pub(super) async fn flush_returning_cache(
        mut self,
    ) -> ItemResult<physical_keys::DictionaryCache> {
        self.flush_types().await?;
        self.flush_properties().await?;
        self.auxiliary.flush(self.tx).await?;
        Ok(self.dictionary.into_cache())
    }
}

pub(super) fn value_hash(value: &str) -> Vec<u8> {
    value_hash_bytes(value.as_bytes())
}

fn value_hash_bytes(value: &[u8]) -> Vec<u8> {
    blake3::hash(value).as_bytes().to_vec()
}

fn entry_id_hash(path: &str, kind: &str, value: &str) -> ItemResult<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, &(path, kind, value)).map_err(|_| ItemError::Schema)?;
    Ok(*hasher.finalize().as_bytes())
}

/// A bounded byte prefix narrows ranges without excluding ties. UTF-8 may split mid-character.
pub(super) fn key_prefix(data: &str) -> &[u8] {
    &data.as_bytes()[..data.len().min(VALUE_PREFIX_BYTES)]
}

fn collect(
    path: &mut Vec<String>,
    value: &serde_json::Value,
    rows: &mut BTreeSet<(String, &'static str, String)>,
    times: &mut BTreeMap<String, i64>,
) -> ItemResult<()> {
    let (kind, key) = match value {
        serde_json::Value::Object(values) => {
            for (key, value) in values {
                path.push(key.clone());
                collect(path, value, rows, times)?;
                path.pop();
            }
            return Ok(());
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect(path, value, rows, times)?;
            }
            return Ok(());
        }
        _ => scalar_key_json(value)?,
    };
    let path = serde_json::to_string(path).map_err(|_| ItemError::Schema)?;
    // Time is the earliest exact signed value at this path. Keep it native
    // through projection writes; Property retains its wider binary encoding.
    if let Some(value) = value.as_i64() {
        times
            .entry(path.clone())
            .and_modify(|old| *old = std::cmp::min(*old, value))
            .or_insert(value);
    }
    rows.insert((path, kind, key.into_owned()));
    Ok(())
}

fn scalar_key_json(value: &serde_json::Value) -> ItemResult<(&'static str, Cow<'_, str>)> {
    match value {
        serde_json::Value::Null => Ok(("null", Cow::Borrowed(""))),
        serde_json::Value::Bool(flag) => Ok(("bool", Cow::Borrowed(if *flag { "1" } else { "0" }))),
        serde_json::Value::String(text) => Ok(("string", Cow::Borrowed(text.as_str()))),
        serde_json::Value::Number(number) => {
            if let Some(signed) = number.as_i64() {
                Ok((
                    "integer",
                    Cow::Owned(format!("{:017x}", i128::from(signed) + (1_i128 << 63))),
                ))
            } else if let Some(unsigned) = number.as_u64() {
                Ok((
                    "integer",
                    Cow::Owned(format!("{:017x}", i128::from(unsigned) + (1_i128 << 63))),
                ))
            } else {
                let float = number.as_f64().ok_or(ItemError::Schema)?;
                if !float.is_finite() {
                    return Err(ItemError::InvalidPage);
                }
                let bits = if float == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    float.to_bits()
                };
                let ordered = if bits >> 63 == 0 {
                    bits ^ (1_u64 << 63)
                } else {
                    !bits
                };
                Ok(("float", Cow::Owned(format!("{ordered:016x}"))))
            }
        }
        _ => Err(ItemError::Schema),
    }
}
/// Fixed-width integer/float keys preserve numeric order without a SQL numeric cast.
/// Signed and unsigned integers share the range [-2^63, 2^64-1]; floats are separate.
pub(super) fn scalar_key(value: &ItemScalar) -> ItemResult<(String, String)> {
    let (kind, key) = match value {
        ItemScalar::Null => ("null", String::new()),
        ItemScalar::Bool(value) => ("bool", if *value { "1" } else { "0" }.to_owned()),
        ItemScalar::Integer(value) => (
            "integer",
            format!("{:017x}", i128::from(*value) + (1_i128 << 63)),
        ),
        ItemScalar::Unsigned(value) => (
            "integer",
            format!("{:017x}", i128::from(*value) + (1_i128 << 63)),
        ),
        ItemScalar::Float(value) => {
            if !value.is_finite() {
                return Err(ItemError::InvalidPage);
            }
            // IEEE negative zero compares equal to positive zero in the float domain.
            let bits = if *value == 0.0 {
                0.0_f64.to_bits()
            } else {
                value.to_bits()
            };
            let ordered = if bits >> 63 == 0 {
                bits ^ (1_u64 << 63)
            } else {
                !bits
            };
            ("float", format!("{ordered:016x}"))
        }
        ItemScalar::String(value) => ("string", value.clone()),
    };
    Ok((kind.to_owned(), key))
}
