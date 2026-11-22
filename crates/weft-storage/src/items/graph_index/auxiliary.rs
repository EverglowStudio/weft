//! Narrow owner presence, reference dependencies, and exact earliest-time keys.
use super::*;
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
    let values = match value {
        serde_json::Value::Array(values) => values.as_slice(),
        value => std::slice::from_ref(value),
    };
    values
        .iter()
        .filter_map(serde_json::Value::as_str)
        .filter(|value| crdt::node_id(value).is_ok())
        .collect()
}

pub(super) struct Batch {
    next: i64,
    presence: Vec<[Expr; PRESENCE.len()]>,
    references: Vec<[Expr; REFERENCES.len()]>,
    times: Vec<[Expr; TIMES.len()]>,
}
impl Batch {
    pub(super) fn new(next: i64) -> Self {
        Self {
            next,
            presence: Vec::new(),
            references: Vec::new(),
            times: Vec::new(),
        }
    }

    pub(super) async fn project_dependencies(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        dictionary: &mut physical_keys::Dictionary<'_>,
        owner: OwnerKey,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        for (name, value) in properties {
            let property_id = dictionary.name_id(name).await?;
            self.presence.push([
                space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                property_id.into(),
                self.next.into(),
            ]);
            if self.presence.len() == INSERT_ROWS {
                self.flush_presence(tx).await?;
            }
            for target in references(value) {
                self.references.push([
                    space_id.into(),
                    owner.kind().as_i64().into(),
                    owner.key().into(),
                    property_id.into(),
                    physical_keys::uuid_bytes(target)?.into(),
                    self.next.into(),
                ]);
                if self.references.len() == INSERT_ROWS {
                    self.flush_references(tx).await?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn project_times(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        dictionary: &mut physical_keys::Dictionary<'_>,
        owner: OwnerKey,
        times: &BTreeMap<String, i64>,
    ) -> ItemResult<()> {
        for (path, value) in times {
            let segments: Vec<String> =
                serde_json::from_str(path).map_err(|_| ItemError::Schema)?;
            let path_id = dictionary.path_id(&segments).await?;
            self.times.push([
                space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                path_id.into(),
                (*value).into(),
                self.next.into(),
            ]);
            if self.times.len() == INSERT_ROWS {
                self.flush_times(tx).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn push_presence(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        owner: OwnerKey,
        property_id: i64,
    ) -> ItemResult<()> {
        self.presence.push([
            space_id.into(),
            owner.kind().as_i64().into(),
            owner.key().into(),
            property_id.into(),
            self.next.into(),
        ]);
        if self.presence.len() == INSERT_ROWS {
            self.flush_presence(tx).await?;
        }
        Ok(())
    }

    pub(super) async fn push_reference(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        owner: OwnerKey,
        property_id: i64,
        target_id: Vec<u8>,
    ) -> ItemResult<()> {
        self.references.push([
            space_id.into(),
            owner.kind().as_i64().into(),
            owner.key().into(),
            property_id.into(),
            target_id.into(),
            self.next.into(),
        ]);
        if self.references.len() == INSERT_ROWS {
            self.flush_references(tx).await?;
        }
        Ok(())
    }

    pub(super) async fn push_time(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        owner: OwnerKey,
        path_id: i64,
        time_key: i64,
    ) -> ItemResult<()> {
        self.times.push([
            space_id.into(),
            owner.kind().as_i64().into(),
            owner.key().into(),
            path_id.into(),
            time_key.into(),
            self.next.into(),
        ]);
        if self.times.len() == INSERT_ROWS {
            self.flush_times(tx).await?;
        }
        Ok(())
    }

    async fn flush_presence(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        insert(tx, "weft_item_presence", PRESENCE, &mut self.presence).await
    }
    async fn flush_references(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        insert(tx, "weft_item_reference", REFERENCES, &mut self.references).await
    }
    async fn flush_times(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        insert(tx, "weft_item_time", TIMES, &mut self.times).await
    }
    pub(super) async fn flush(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        self.flush_presence(tx).await?;
        self.flush_references(tx).await?;
        self.flush_times(tx).await
    }
}

async fn insert<const N: usize>(
    tx: &DatabaseTransaction,
    table: &str,
    columns: [&str; N],
    rows: &mut Vec<[Expr; N]>,
) -> ItemResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new(table))
        .columns(columns.map(Alias::new));
    for values in rows.drain(..) {
        insert.values(values).map_err(|_| ItemError::Schema)?;
    }
    timed!(IndexPropertyInsert, db!(tx.execute(&insert)))?;
    Ok(())
}
