//! Narrow owner presence, reference dependencies, and exact earliest-time keys.
use super::*;
use std::collections::BTreeMap;

const PRESENCE: [&str; 6] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "property_name",
    "valid_from",
];
const REFERENCES: [&str; 7] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "property_name",
    "target_id",
    "valid_from",
];
const TIMES: [&str; 8] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "path_key",
    "path",
    "time_key",
    "valid_from",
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
            } else if matches!(*column, "path_key" | "time_key") {
                definition.blob();
            } else {
                definition.text().extra(collation);
            }
            create.col(definition.not_null());
            if !matches!(*column, "path" | "time_key" | "valid_from") {
                primary.col(Alias::new(*column));
            }
        }
        create.primary_key(&mut primary);
        db!(tx.execute(&create))?;
    }
    for (name, table, columns) in [
        (
            "weft_item_presence_lookup",
            "weft_item_presence",
            &[
                "app_id",
                "workspace_id",
                "property_name",
                "owner_kind",
                "owner_id",
            ][..],
        ),
        (
            "weft_item_reference_lookup",
            "weft_item_reference",
            &[
                "app_id",
                "workspace_id",
                "property_name",
                "target_id",
                "owner_kind",
                "owner_id",
            ][..],
        ),
        (
            "weft_item_time_order",
            "weft_item_time",
            &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "path_key",
                "time_key",
                "owner_id",
            ][..],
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
    Ok(())
}

pub(super) async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    for (table, _) in TABLES {
        let query = Query::delete()
            .from_table(Alias::new(table))
            .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
            .to_owned();
        db!(tx.execute(&query))?;
    }
    Ok(())
}

/// These candidate references deliberately do not depend on an active Ref definition.
/// Only a top-level string or a direct array member can be a Ref One/Many value.
pub(super) fn references(value: &serde_json::Value) -> BTreeSet<&str> {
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

pub(super) fn earliest_times(rows: &BTreeSet<(String, String, String)>) -> BTreeMap<&str, &[u8]> {
    let mut result = BTreeMap::new();
    for (path, kind, value) in rows {
        // The shared 17-hex-digit integer encoding is offset by 2^63. Unsigned
        // values above i64::MAX start with 1 and are not epoch milliseconds.
        if kind == "integer" && value.len() == 17 && value.starts_with('0') {
            result
                .entry(path.as_str())
                .and_modify(|old: &mut &[u8]| *old = std::cmp::Ord::min(*old, value.as_bytes()))
                .or_insert(value.as_bytes());
        }
    }
    result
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
        key: &ItemSpaceKey,
        kind: &str,
        id: &str,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        for (name, value) in properties {
            self.presence.push([
                key.app_id.clone().into(),
                key.workspace_id.clone().into(),
                kind.into(),
                id.into(),
                name.clone().into(),
                self.next.into(),
            ]);
            if self.presence.len() == INSERT_ROWS {
                self.flush_presence(tx).await?;
            }
            for target in references(value) {
                self.references.push([
                    key.app_id.clone().into(),
                    key.workspace_id.clone().into(),
                    kind.into(),
                    id.into(),
                    name.clone().into(),
                    target.into(),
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
        key: &ItemSpaceKey,
        kind: &str,
        id: &str,
        rows: &BTreeSet<(String, String, String)>,
    ) -> ItemResult<()> {
        for (path, value) in earliest_times(rows) {
            self.times.push([
                key.app_id.clone().into(),
                key.workspace_id.clone().into(),
                kind.into(),
                id.into(),
                value_hash(path).into(),
                path.into(),
                value.into(),
                self.next.into(),
            ]);
            if self.times.len() == INSERT_ROWS {
                self.flush_times(tx).await?;
            }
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
