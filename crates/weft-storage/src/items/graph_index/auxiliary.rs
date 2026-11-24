//! Narrow owner presence, reference dependencies, and exact earliest-time keys.
use super::*;
use crate::items::bulk_insert::{INDEX_LADDER, InsertLadder, build_insert, build_upsert};
use std::collections::BTreeMap;

pub(in crate::items) const PRESENCE: [&str; 5] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "property_id",
    "valid_from",
];
pub(in crate::items) const REFERENCES: [&str; 6] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "property_id",
    "target_id",
    "valid_from",
];
pub(in crate::items) const TIMES: [&str; 6] = [
    "space_id",
    "owner_kind",
    "owner_key",
    "path_id",
    "time_key",
    "valid_from",
];
pub(super) const REBUILD_INDEX_NAMES: [&str; 3] = [
    "weft_item_presence_lookup",
    "weft_item_reference_lookup",
    "weft_item_time_order",
];
const TABLES: [(&str, &[&str]); 3] = [
    ("weft_item_presence", &PRESENCE),
    ("weft_item_reference", &REFERENCES),
    ("weft_item_time", &TIMES),
];

static PRESENCE_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    build_insert("weft_item_presence", PRESENCE, rows)
});
static REFERENCE_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    build_insert("weft_item_reference", REFERENCES, rows)
});
static TIME_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    build_insert("weft_item_time", TIMES, rows)
});
static TIME_UPSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    build_upsert(
        "weft_item_time",
        TIMES,
        ["space_id", "owner_kind", "owner_key", "path_id"],
        ["time_key", "valid_from"],
        rows,
    )
});

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let collation = if tx.get_database_backend() == DbBackend::Postgres {
        "COLLATE \"C\""
    } else {
        "COLLATE BINARY"
    };
    for (table, columns) in TABLES {
        let mut create = Table::create();
        create.table(Alias::new(table));
        let mut primary = Index::create();
        for column in columns {
            let mut definition = ColumnDef::new(Alias::new(*column));
            if *column == "valid_from" {
                definition.big_integer().default(0);
            } else if matches!(
                *column,
                "space_id" | "owner_kind" | "owner_key" | "property_id" | "path_id" | "time_key"
            ) {
                definition.big_integer();
            } else if *column == "target_id" {
                definition.blob();
            } else {
                definition.text().extra(collation);
            }
            if *column == "owner_kind" {
                definition.check(Expr::col(Alias::new(*column)).is_in([0_i64, 1_i64]));
            } else if *column == "owner_key" {
                definition.check(Expr::col(Alias::new(*column)).gt(0_i64));
            } else if *column == "target_id" {
                definition.check(physical_keys::uuid_check(
                    tx.get_database_backend(),
                    Expr::col(Alias::new(*column)),
                ));
            }
            create.col(definition.not_null());
            if !matches!(*column, "time_key" | "valid_from") {
                primary.col(Alias::new(*column));
            }
        }
        create.primary_key(&mut primary);
        // These narrow projections are addressed exclusively by their composite keys.
        // SQLite can store them directly in that B-tree without a duplicate rowid index.
        if tx.get_database_backend() == DbBackend::Sqlite {
            create.extra("WITHOUT ROWID");
        }
        db!(tx.execute(&create))?;
    }
    create_rebuild_indexes(tx).await
}

pub(super) async fn create_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    for (name, table, columns) in [
        (
            "weft_item_presence_lookup",
            "weft_item_presence",
            &["space_id", "property_id", "owner_kind", "owner_key"][..],
        ),
        (
            "weft_item_reference_lookup",
            "weft_item_reference",
            &[
                "space_id",
                "property_id",
                "target_id",
                "owner_kind",
                "owner_key",
            ][..],
        ),
        (
            "weft_item_time_order",
            "weft_item_time",
            &["space_id", "owner_kind", "path_id", "time_key", "owner_key"][..],
        ),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        for column in columns {
            index.col(Alias::new(*column));
        }
        db!(tx.execute(&index))?;
    }
    Ok(())
}

pub(super) async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    for (table, columns) in TABLES {
        let query = Query::select()
            .columns(columns.iter().map(|name| Alias::new(*name)))
            .from(Alias::new(table))
            .limit(0)
            .to_owned();
        db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    }
    // Empty SQL11 stores have no space version row. Reject their binary Time
    // columns, including a mismatched history table, without reading payloads.
    for table in ["weft_item_time", "weft_item_time_history"] {
        let mut query = Query::select();
        let expected = match conn.get_database_backend() {
            DbBackend::Sqlite => {
                query
                    .expr_as(Expr::col(Alias::new("type")), Alias::new("data_type"))
                    .from_function(
                        Func::cust(Alias::new("pragma_table_info")).arg(table),
                        Alias::new("columns"),
                    )
                    .and_where(Expr::col(Alias::new("name")).eq("time_key"));
                "integer"
            }
            DbBackend::Postgres => {
                query
                    .column(Alias::new("data_type"))
                    .from((Alias::new("information_schema"), Alias::new("columns")))
                    .and_where(
                        Expr::col(Alias::new("table_schema"))
                            .eq(Func::cust(Alias::new("current_schema"))),
                    )
                    .and_where(Expr::col(Alias::new("table_name")).eq(table))
                    .and_where(Expr::col(Alias::new("column_name")).eq("time_key"));
                "bigint"
            }
            _ => return Err(ItemError::Schema),
        };
        let row = db!(conn.query_one(&query))
            .map_err(|_| ItemError::Schema)?
            .ok_or(ItemError::Schema)?;
        if !row
            .try_get::<String>("", "data_type")
            .map_err(|_| ItemError::Schema)?
            .eq_ignore_ascii_case(expected)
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
    for ((table, _), phase) in TABLES.into_iter().zip([
        RebuildPhase::ClearPresence,
        RebuildPhase::ClearReferences,
        RebuildPhase::ClearTimes,
    ]) {
        let mut query = Query::delete();
        query.from_table(Alias::new(table));
        if !all {
            query.cond_where(physical_keys::scope(key, table));
        }
        RebuildTimer::start(phase).finish(db!(tx.execute(&query)))?;
    }
    Ok(())
}

/// These candidate references deliberately do not depend on an active Ref definition.
/// Only a top-level string or a direct array member can be a Ref One/Many value.
pub(in crate::items) fn references(value: &serde_json::Value) -> BTreeSet<&str> {
    match value {
        serde_json::Value::String(text) => {
            let mut set = BTreeSet::new();
            if text.len() == 36 && crdt::node_id(text).is_ok() {
                set.insert(text.as_str());
            }
            set
        }
        serde_json::Value::Array(values) => values
            .iter()
            .filter_map(serde_json::Value::as_str)
            .filter(|text| text.len() == 36 && crdt::node_id(text).is_ok())
            .collect(),
        _ => BTreeSet::new(),
    }
}

const SORT_BUFFER_ROWS: usize = INSERT_ROWS * 8;

struct PresenceRow {
    owner_kind: i64,
    owner_key: i64,
    property_id: i64,
}

struct ReferenceRow {
    owner_kind: i64,
    owner_key: i64,
    property_id: i64,
    target_id: [u8; 16],
}

struct TimeRow {
    owner_kind: i64,
    owner_key: i64,
    path_id: i64,
    time_key: i64,
    replace_existing: bool,
}

pub(super) struct Batch {
    space_id: i64,
    next: i64,
    presence: Vec<PresenceRow>,
    references: Vec<ReferenceRow>,
    times: Vec<TimeRow>,
}
impl Batch {
    pub(super) fn new(space_id: i64, next: i64) -> Self {
        Self {
            space_id,
            next,
            presence: Vec::new(),
            references: Vec::new(),
            times: Vec::new(),
        }
    }

    pub(super) async fn project_dependencies(
        &mut self,
        tx: &DatabaseTransaction,
        dictionary: &mut physical_keys::Dictionary<'_>,
        owner: OwnerKey,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        let owner_kind = owner.kind().as_i64();
        let owner_key = owner.key();
        for (name, value) in properties {
            let property_id = dictionary.name_id(name).await?;
            self.presence.push(PresenceRow {
                owner_kind,
                owner_key,
                property_id,
            });
            if self.presence.len() >= SORT_BUFFER_ROWS {
                self.flush_presence(tx).await?;
            }
            match value {
                serde_json::Value::String(text) => {
                    if text.len() == 36
                        && let Ok(uuid) = crdt::node_id(text)
                    {
                        self.references.push(ReferenceRow {
                            owner_kind,
                            owner_key,
                            property_id,
                            target_id: *uuid.as_bytes(),
                        });
                        if self.references.len() >= SORT_BUFFER_ROWS {
                            self.flush_references(tx).await?;
                        }
                    }
                }
                serde_json::Value::Array(values) => {
                    let mut seen = BTreeSet::new();
                    for member in values {
                        if let Some(text) = member.as_str()
                            && text.len() == 36
                            && let Ok(uuid) = crdt::node_id(text)
                            && seen.insert(*uuid.as_bytes())
                        {
                            self.references.push(ReferenceRow {
                                owner_kind,
                                owner_key,
                                property_id,
                                target_id: *uuid.as_bytes(),
                            });
                            if self.references.len() >= SORT_BUFFER_ROWS {
                                self.flush_references(tx).await?;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) async fn project_times(
        &mut self,
        tx: &DatabaseTransaction,
        dictionary: &mut physical_keys::Dictionary<'_>,
        owner: OwnerKey,
        root_name: &str,
        times: &BTreeMap<String, i64>,
    ) -> ItemResult<()> {
        let owner_kind = owner.kind().as_i64();
        let owner_key = owner.key();
        for (path, value) in times {
            let path_id = dictionary.path_id_encoded(path, root_name).await?;
            self.times.push(TimeRow {
                owner_kind,
                owner_key,
                path_id,
                time_key: *value,
                replace_existing: false,
            });
            if self.times.len() >= SORT_BUFFER_ROWS {
                self.flush_times(tx).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn push_presence(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        property_id: i64,
    ) -> ItemResult<()> {
        self.presence.push(PresenceRow {
            owner_kind: owner.kind().as_i64(),
            owner_key: owner.key(),
            property_id,
        });
        if self.presence.len() >= SORT_BUFFER_ROWS {
            self.flush_presence(tx).await?;
        }
        Ok(())
    }

    pub(super) async fn push_reference(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        property_id: i64,
        target_id: [u8; 16],
    ) -> ItemResult<()> {
        self.references.push(ReferenceRow {
            owner_kind: owner.kind().as_i64(),
            owner_key: owner.key(),
            property_id,
            target_id,
        });
        if self.references.len() >= SORT_BUFFER_ROWS {
            self.flush_references(tx).await?;
        }
        Ok(())
    }

    pub(super) async fn push_time(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        path_id: i64,
        time_key: i64,
        replace_existing: bool,
    ) -> ItemResult<()> {
        self.times.push(TimeRow {
            owner_kind: owner.kind().as_i64(),
            owner_key: owner.key(),
            path_id,
            time_key,
            replace_existing,
        });
        if self.times.len() >= SORT_BUFFER_ROWS {
            self.flush_times(tx).await?;
        }
        Ok(())
    }

    async fn flush_presence(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        if self.presence.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.presence);
        rows.sort_unstable_by(|left, right| {
            left.property_id
                .cmp(&right.property_id)
                .then_with(|| left.owner_kind.cmp(&right.owner_kind))
                .then_with(|| left.owner_key.cmp(&right.owner_key))
        });
        let space_id = self.space_id;
        let next = self.next;
        PRESENCE_INSERT
            .execute(
                tx,
                &rows,
                PRESENCE.len(),
                Phase::IndexPropertyInsert,
                |row, values| {
                    values.extend([
                        space_id.into(),
                        row.owner_kind.into(),
                        row.owner_key.into(),
                        row.property_id.into(),
                        next.into(),
                    ]);
                },
            )
            .await
    }
    async fn flush_references(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        if self.references.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.references);
        rows.sort_unstable_by(|left, right| {
            left.property_id
                .cmp(&right.property_id)
                .then_with(|| left.target_id.cmp(&right.target_id))
                .then_with(|| left.owner_kind.cmp(&right.owner_kind))
                .then_with(|| left.owner_key.cmp(&right.owner_key))
        });
        let space_id = self.space_id;
        let next = self.next;
        REFERENCE_INSERT
            .execute(
                tx,
                &rows,
                REFERENCES.len(),
                Phase::IndexPropertyInsert,
                |row, values| {
                    values.extend([
                        space_id.into(),
                        row.owner_kind.into(),
                        row.owner_key.into(),
                        row.property_id.into(),
                        row.target_id.to_vec().into(),
                        next.into(),
                    ]);
                },
            )
            .await
    }
    async fn flush_times(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        if self.times.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.times);
        rows.sort_unstable_by(|left, right| {
            left.replace_existing
                .cmp(&right.replace_existing)
                .then_with(|| left.owner_kind.cmp(&right.owner_kind))
                .then_with(|| left.path_id.cmp(&right.path_id))
                .then_with(|| left.time_key.cmp(&right.time_key))
                .then_with(|| left.owner_key.cmp(&right.owner_key))
        });
        let space_id = self.space_id;
        let next = self.next;
        for group in rows.chunk_by(|a, b| a.replace_existing == b.replace_existing) {
            // A changed value keeps the same primary key. With no retained history
            // to capture, update it in the batch that also writes its new validity.
            let ladder = if group[0].replace_existing {
                &TIME_UPSERT
            } else {
                &TIME_INSERT
            };
            ladder
                .execute(
                    tx,
                    group,
                    TIMES.len(),
                    Phase::IndexPropertyInsert,
                    |row, values| {
                        values.extend([
                            space_id.into(),
                            row.owner_kind.into(),
                            row.owner_key.into(),
                            row.path_id.into(),
                            row.time_key.into(),
                            next.into(),
                        ]);
                    },
                )
                .await?;
        }
        Ok(())
    }
    pub(super) async fn flush(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        self.flush_presence(tx).await?;
        self.flush_references(tx).await?;
        self.flush_times(tx).await
    }
}
