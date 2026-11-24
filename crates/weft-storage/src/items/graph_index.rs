//! Rebuildable, owner-scoped type and lossless property search projections.
use super::{
    ItemError, ItemProperties, ItemResult, ItemScalar, ItemSpaceKey,
    apply_timing::{Phase, RebuildPhase, RebuildTimer, Timer, timed},
    bulk_insert::{INDEX_LADDER, InsertLadder, build_insert},
    crdt, eav, physical_keys,
    physical_keys::OwnerKey,
    query_source::QueryTable,
    retained_inputs,
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, ColumnDef, Cond, Expr, ExprTrait, Index, Query, Table},
};
use std::collections::BTreeSet;

pub(super) mod auxiliary;

pub(super) const TYPE_COLUMNS: [&str; 5] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "type_id",
    "valid_from",
];
pub(super) use eav::{EncodedPropertyRow, encode_indexed_values};
type SearchIndex = (&'static str, QueryTable, usize);
const OWNER_INDEXES: &[SearchIndex] = &[
    ("weft_item_type_lookup", QueryTable::Type, 0),
    ("weft_item_eav_int_owner", QueryTable::Integer, 0),
    ("weft_item_eav_real_owner", QueryTable::Real, 0),
    ("weft_item_eav_str_owner", QueryTable::String, 0),
];
const AUX_INDEXES: &[SearchIndex] = &[
    ("weft_item_presence_lookup", QueryTable::Presence, 0),
    ("weft_item_eav_ref_lookup", QueryTable::Reference, 0),
    ("weft_item_eav_date_order", QueryTable::Time, 0),
];
const ADDRESS_INDEXES: &[SearchIndex] = &[
    ("weft_item_eav_int_address", QueryTable::Integer, 1),
    ("weft_item_eav_real_address", QueryTable::Real, 1),
];

pub(super) fn rebuild_indexes() -> impl Iterator<Item = &'static SearchIndex> {
    OWNER_INDEXES
        .iter()
        .chain(AUX_INDEXES)
        .chain(ADDRESS_INDEXES)
}

async fn create_indexes(tx: &DatabaseTransaction, indexes: &[SearchIndex]) -> ItemResult<()> {
    for &(name, table, ordinal) in indexes {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table.name()));
        for &key in table.indexes()[ordinal] {
            index.col(Alias::new(key));
        }
        db!(tx.execute(&index))?;
    }
    Ok(())
}

// At most 10,240 parameters per statement, within SQLite and PostgreSQL limits.
const INSERT_ROWS: usize = 1024;
const SORT_BUFFER_ROWS: usize = INSERT_ROWS * 8;

static TYPE_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    build_insert("weft_item_type", TYPE_COLUMNS, rows)
});
struct TypeRow {
    owner_kind: i64,
    owner_key: i64,
    type_id: i64,
}

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    auxiliary::create_schema(tx).await?;
    for table in [
        QueryTable::ValueRoute,
        QueryTable::Type,
        QueryTable::Integer,
        QueryTable::Real,
        QueryTable::String,
    ] {
        let mut create = Table::create();
        create.table(Alias::new(table.name()));
        for &name in table.columns() {
            let mut column = ColumnDef::new(Alias::new(name));
            match name {
                "value_key" | "value_rest" | "hint" => {
                    column.blob();
                }
                "value_real" => {
                    column.double();
                }
                _ => {
                    column.big_integer();
                }
            }
            match name {
                "owner_kind" => {
                    column.check(Expr::col(Alias::new(name)).is_in([0_i64, 1_i64]));
                }
                "owner_key" => {
                    column.check(Expr::col(Alias::new(name)).gt(0_i64));
                }
                "valid_from" => {
                    column.default(0_i64);
                }
                _ => {}
            }
            create.col(column.not_null());
        }
        if table == QueryTable::String {
            create.col(eav::leaf_column(tx.get_database_backend()));
        }
        let mut pk = Index::create();
        for &column in table.primary() {
            pk.col(Alias::new(column));
        }
        create.primary_key(&mut pk);
        if tx.get_database_backend() == DbBackend::Sqlite {
            create.extra("WITHOUT ROWID");
        }
        db!(tx.execute(&create))?;
    }
    create_scalar_indexes(tx).await
}

async fn create_scalar_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    create_indexes(tx, OWNER_INDEXES).await?;
    create_indexes(tx, ADDRESS_INDEXES).await?;
    leaf_index(tx, QueryTable::String.name()).await
}

pub(super) async fn leaf_index(tx: &DatabaseTransaction, table: &str) -> ItemResult<()> {
    let mut index = Index::create();
    index
        .name(format!("{table}_path_leaf"))
        .table(Alias::new(table));
    for &key in eav::LEAF {
        if key == "leaf_key" && tx.get_database_backend() == DbBackend::Postgres {
            // PG18 expands virtual columns on read but cannot index them directly.
            index.col(super::path_leaf::index_key(
                DbBackend::Postgres,
                eav::text_bytes(DbBackend::Postgres, ""),
            ));
        } else {
            index.col(Alias::new(key));
        }
    }
    db!(tx.execute(&index))?;
    Ok(())
}

pub(super) async fn create_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    auxiliary::create_rebuild_indexes(tx).await?;
    create_scalar_indexes(tx).await
}

pub(super) async fn clear(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    all: bool,
) -> ItemResult<()> {
    auxiliary::clear(tx, key, all).await?;
    for table in [
        QueryTable::ValueRoute,
        QueryTable::Type,
        QueryTable::Integer,
        QueryTable::Real,
        QueryTable::String,
    ] {
        let phase = if table == QueryTable::Type {
            RebuildPhase::ClearTypes
        } else {
            RebuildPhase::ClearProperties
        };
        let mut query = Query::delete();
        query.from_table(Alias::new(table.name()));
        if !all {
            query.cond_where(physical_keys::scope(key, table.name()));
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
    properties: eav::Batch,
    indexed: BTreeSet<String>,
    auxiliary: auxiliary::Batch,
}

impl<'a> Batch<'a> {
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
            properties: eav::Batch::default(),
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
        let mut delete = Query::delete()
            .from_table(Alias::new(table.name()))
            .and_where(Expr::col(Alias::new("space_id")).eq(self.space_id))
            .cond_where(filter)
            .to_owned();
        if table == QueryTable::String {
            delete.returning(Query::returning().columns(["path_id", "value_key", "value_rest"]));
            let rows = timed!(IndexDelete, db!(self.tx.query_all(&delete)))?;
            super::value_lookup::Routes::remove(
                self.tx,
                self.key,
                self.space_id,
                rows,
                self.has_retainers,
                self.next,
            )
            .await?;
        } else {
            timed!(IndexDelete, db!(self.tx.execute(&delete)))?;
        }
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
        let mut removed_values = Vec::new();
        let mut added_values = Vec::new();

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
                let values = |v| match v {
                    Some(v) => eav::encode(prop_name, v),
                    None => Ok(Default::default()),
                };
                let (old_rows, old_times) = values(old_val)?;
                let (new_rows, new_times) = values(new_val)?;
                let old_rows: BTreeSet<_> = old_rows.into_iter().collect();
                let new_rows: BTreeSet<_> = new_rows.into_iter().collect();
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
                for row in old_rows.difference(&new_rows) {
                    let path = self
                        .dictionary
                        .path_id_encoded(&row.path, prop_name)
                        .await?;
                    removed_values.push((path, row.value.clone()));
                }
                for row in new_rows.difference(&old_rows) {
                    let path = self
                        .dictionary
                        .path_id_encoded(&row.path, prop_name)
                        .await?;
                    added_values.push((path, row.value.clone()));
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
        for (path, value) in removed_values {
            let condition = value
                .condition("", super::ItemPropertyOperator::Eq)?
                .add(Expr::col(Alias::new("path_id")).eq(path));
            self.delete_matching(value.table(), owner, Some(condition))
                .await?;
        }
        for (path, value) in added_values {
            self.properties
                .push(self.tx, self.space_id, self.next, owner, path, value)
                .await?;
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
            for table in eav::TABLES.into_iter().chain([QueryTable::Time]) {
                self.delete_owner(table, owner).await?;
            }
        }
        for (name, value) in properties {
            if !self.indexed.contains(name) {
                continue;
            }
            if let Some(atom) = eav::Value::json_atom(value)? {
                let (path, _) = self.dictionary.single_segment_path(name).await?;
                if let eav::Value::Int(0, time) = atom {
                    self.auxiliary
                        .push_time(self.tx, owner, path, time, false)
                        .await?;
                }
                self.properties
                    .push(self.tx, self.space_id, self.next, owner, path, atom)
                    .await?;
                continue;
            }
            let (rows, times) = eav::encode(name, value)?;
            self.auxiliary
                .project_times(self.tx, &mut self.dictionary, owner, name, &times)
                .await?;
            for row in rows {
                let path = self.dictionary.path_id_encoded(&row.path, name).await?;
                self.properties
                    .push(self.tx, self.space_id, self.next, owner, path, row.value)
                    .await?;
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
        let space_id = self.space_id;
        let next = self.next;
        TYPE_INSERT
            .execute(
                self.tx,
                &rows,
                TYPE_COLUMNS.len(),
                Phase::IndexTypeInsert,
                |row, values| {
                    values.extend([
                        space_id.into(),
                        row.owner_kind.into(),
                        row.owner_key.into(),
                        row.type_id.into(),
                        next.into(),
                    ]);
                },
            )
            .await
    }

    pub(super) async fn flush(mut self) -> ItemResult<()> {
        self.flush_types().await?;
        self.properties
            .flush(self.tx, self.space_id, self.next)
            .await?;
        self.auxiliary.flush(self.tx).await
    }

    pub(super) async fn flush_returning_cache(
        mut self,
    ) -> ItemResult<physical_keys::DictionaryCache> {
        self.flush_types().await?;
        self.properties
            .flush(self.tx, self.space_id, self.next)
            .await?;
        self.auxiliary.flush(self.tx).await?;
        Ok(self.dictionary.into_cache())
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
