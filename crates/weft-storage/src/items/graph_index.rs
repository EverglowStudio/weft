//! Rebuildable, owner-scoped type and lossless property search projections.
use super::{
    ItemError, ItemProperties, ItemResult, ItemScalar, ItemSpaceKey,
    apply_timing::{Phase, Timer, timed},
    crdt,
    query_source::QueryTable,
    retained_inputs,
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, ColumnDef, Cond, Expr, ExprTrait, Func, Index, Query, Table},
};
use std::collections::BTreeSet;

mod auxiliary;

const TYPE_COLUMNS: [&str; 6] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "type_id",
    "valid_from",
];
const PROPERTY_COLUMNS: [&str; 12] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "entry_id",
    "path_key",
    "path",
    "value_kind",
    "value_key",
    "value_hash",
    "value_data",
    "valid_from",
];
const BINARY_PROPERTY_COLUMNS: [&str; 5] = [
    "entry_id",
    "path_key",
    "value_key",
    "value_hash",
    "value_data",
];
const VALUE_PREFIX_BYTES: usize = 64;
// Each statement stays below SQLite's traditional 999 bound parameters:
// 80 * 6 type columns or 80 * 12 property columns. Buffers never span projections.
const INSERT_ROWS: usize = 80;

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
            } else if BINARY_PROPERTY_COLUMNS.contains(column) {
                definition.blob();
            } else {
                definition.text().extra(collation);
            }
            create.col(definition.not_null());
        }
        // Full paths/values are deliberately absent from every B-tree, including the PK.
        for column in &columns[..5] {
            primary.col(Alias::new(*column));
        }
        create.primary_key(&mut primary);
        db!(tx.execute(&create))?;
    }
    for (name, table, columns) in [
        (
            "weft_item_type_lookup",
            "weft_item_type",
            vec![
                "app_id",
                "workspace_id",
                "type_id",
                "owner_kind",
                "owner_id",
            ],
        ),
        (
            "weft_item_property_lookup",
            "weft_item_property",
            vec![
                "app_id",
                "workspace_id",
                "path_key",
                "value_kind",
                "value_hash",
                "owner_kind",
                "owner_id",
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
    // Both primary keys begin with (space, owner kind, owner ID), covering owner deletion.
    Ok(())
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

pub(super) async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    auxiliary::clear(tx, key).await?;
    for table in ["weft_item_type", "weft_item_property"] {
        let query = Query::delete()
            .from_table(Alias::new(table))
            .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
            .to_owned();
        db!(tx.execute(&query))?;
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
    types: Vec<[Expr; TYPE_COLUMNS.len()]>,
    properties: Vec<[Expr; PROPERTY_COLUMNS.len()]>,
    indexed: BTreeSet<String>,
    auxiliary: auxiliary::Batch,
}

impl<'a> Batch<'a> {
    pub(super) async fn new(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
    ) -> ItemResult<Self> {
        Ok(Self::with_policy(
            tx,
            key,
            next,
            super::graph_schema::value_indexes(tx, key).await?,
        ))
    }

    pub(super) fn with_policy(
        tx: &'a DatabaseTransaction,
        key: &'a ItemSpaceKey,
        next: i64,
        indexed: BTreeSet<String>,
    ) -> Self {
        Self {
            tx,
            key,
            next,
            types: Vec::new(),
            properties: Vec::new(),
            indexed,
            auxiliary: auxiliary::Batch::new(next),
        }
    }

    /// Remove stale rows immediately, even when the replacement is empty.
    /// Only a canonically new owner may skip deletion. Projection visits each
    /// dirty owner once, so a later DELETE cannot erase this batch's queued rows.
    pub(super) async fn project(
        &mut self,
        owner_kind: &str,
        owner_id: &str,
        replace_existing: bool,
        types: &[String],
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        let _timer = Timer::start(Phase::IndexMaintenance);
        if !matches!(owner_kind, "item" | "edge") {
            return Err(ItemError::Schema);
        }
        let types = crdt::normalize_types(types)?;
        crdt::properties_json(properties)?;
        if replace_existing {
            for table in [
                QueryTable::Type,
                QueryTable::Presence,
                QueryTable::Reference,
            ] {
                self.delete_owner(table, owner_kind, owner_id).await?;
            }
        }
        self.auxiliary
            .project_dependencies(self.tx, self.key, owner_kind, owner_id, properties)
            .await?;
        for type_id in types {
            self.types.push([
                self.key.app_id.clone().into(),
                self.key.workspace_id.clone().into(),
                owner_kind.into(),
                owner_id.into(),
                type_id.into(),
                self.next.into(),
            ]);
            if self.types.len() == INSERT_ROWS {
                self.flush_types().await?;
            }
        }
        self.project_values(owner_kind, owner_id, replace_existing, properties)
            .await
    }

    async fn delete_owner(
        &self,
        table: QueryTable,
        owner_kind: &str,
        owner_id: &str,
    ) -> ItemResult<()> {
        let owner = Cond::all()
            .add(Expr::col(Alias::new("owner_kind")).eq(owner_kind))
            .add(Expr::col(Alias::new("owner_id")).eq(owner_id));
        retained_inputs::capture(self.tx, self.key, table, owner.clone(), self.next).await?;
        let delete = Query::delete()
            .from_table(Alias::new(table.name()))
            .and_where(Expr::col(Alias::new("app_id")).eq(&self.key.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&self.key.workspace_id))
            .cond_where(owner)
            .to_owned();
        timed!(IndexDelete, db!(self.tx.execute(&delete)))?;
        Ok(())
    }

    /// Reconcile an owner's value projection under a final effective registry.
    /// Presence and reference dependencies remain independent of this policy.
    pub(super) async fn project_values(
        &mut self,
        owner_kind: &str,
        owner_id: &str,
        replace_existing: bool,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        if replace_existing {
            for table in [QueryTable::Property, QueryTable::Time] {
                self.delete_owner(table, owner_kind, owner_id).await?;
            }
        }
        let mut rows = BTreeSet::new();
        for (name, value) in properties {
            if self.indexed.contains(name) {
                collect(&mut vec![name.clone()], value, &mut rows)?;
            }
        }
        self.auxiliary
            .project_times(self.tx, self.key, owner_kind, owner_id, &rows)
            .await?;
        for (path, kind, value) in rows {
            let entry =
                serde_json::to_vec(&(&path, &kind, &value)).map_err(|_| ItemError::Schema)?;
            self.properties.push([
                self.key.app_id.clone().into(),
                self.key.workspace_id.clone().into(),
                owner_kind.into(),
                owner_id.into(),
                value_hash_bytes(&entry).into(),
                value_hash(&path).into(),
                path.into(),
                kind.into(),
                key_prefix(&value).into(),
                value_hash(&value).into(),
                value.as_bytes().into(),
                self.next.into(),
            ]);
            if self.properties.len() == INSERT_ROWS {
                self.flush_properties().await?;
            }
        }
        Ok(())
    }

    async fn flush_types(&mut self) -> ItemResult<()> {
        if self.types.is_empty() {
            return Ok(());
        }
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("weft_item_type"))
            .columns(TYPE_COLUMNS.map(Alias::new));
        for values in self.types.drain(..) {
            insert.values(values).map_err(|_| ItemError::Schema)?;
        }
        timed!(IndexTypeInsert, db!(self.tx.execute(&insert)))?;
        Ok(())
    }

    async fn flush_properties(&mut self) -> ItemResult<()> {
        if self.properties.is_empty() {
            return Ok(());
        }
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("weft_item_property"))
            .columns(PROPERTY_COLUMNS.map(Alias::new));
        for values in self.properties.drain(..) {
            insert.values(values).map_err(|_| ItemError::Schema)?;
        }
        timed!(IndexPropertyInsert, db!(self.tx.execute(&insert)))?;
        Ok(())
    }

    pub(super) async fn flush(mut self) -> ItemResult<()> {
        self.flush_types().await?;
        self.flush_properties().await?;
        self.auxiliary.flush(self.tx).await
    }
}

/// Index the canonical JSON key path; callers also compare the original `path` column.
pub(super) fn path_key(path: &[String]) -> ItemResult<Vec<u8>> {
    let path = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
    Ok(value_hash(&path))
}

pub(super) fn value_hash(value: &str) -> Vec<u8> {
    value_hash_bytes(value.as_bytes())
}

fn value_hash_bytes(value: &[u8]) -> Vec<u8> {
    blake3::hash(value).as_bytes().to_vec()
}

/// A bounded byte prefix narrows ranges without excluding ties. UTF-8 may split mid-character.
pub(super) fn key_prefix(data: &str) -> &[u8] {
    &data.as_bytes()[..data.len().min(VALUE_PREFIX_BYTES)]
}

fn collect(
    path: &mut Vec<String>,
    value: &serde_json::Value,
    rows: &mut BTreeSet<(String, String, String)>,
) -> ItemResult<()> {
    let (kind, key) = match value {
        serde_json::Value::Object(values) => {
            for (key, value) in values {
                path.push(key.clone());
                collect(path, value, rows)?;
                path.pop();
            }
            return Ok(());
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect(path, value, rows)?;
            }
            return Ok(());
        }
        serde_json::Value::Null => scalar_key(&ItemScalar::Null)?,
        serde_json::Value::Bool(value) => scalar_key(&ItemScalar::Bool(*value))?,
        serde_json::Value::String(value) => ("string".to_owned(), value.clone()),
        serde_json::Value::Number(value) => {
            let scalar = if let Some(value) = value.as_i64() {
                ItemScalar::Integer(value)
            } else if let Some(value) = value.as_u64() {
                ItemScalar::Unsigned(value)
            } else {
                ItemScalar::Float(value.as_f64().ok_or(ItemError::Schema)?)
            };
            scalar_key(&scalar)?
        }
    };
    rows.insert((
        serde_json::to_string(path).map_err(|_| ItemError::Schema)?,
        kind,
        key,
    ));
    Ok(())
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
