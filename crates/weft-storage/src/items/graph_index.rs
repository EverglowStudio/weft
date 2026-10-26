//! Rebuildable, owner-scoped type and lossless property search projections.
use super::{ItemError, ItemProperties, ItemResult, ItemScalar, ItemSpaceKey, crdt};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Index, Query, Table},
};
use std::collections::BTreeSet;

const TYPE_COLUMNS: [&str; 5] = [
    "app_id",
    "workspace_id",
    "owner_kind",
    "owner_id",
    "type_id",
];
const PROPERTY_COLUMNS: [&str; 11] = [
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
];
const VALUE_PREFIX_BYTES: usize = 128;

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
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
            create.col(
                ColumnDef::new(Alias::new(*column))
                    .text()
                    .not_null()
                    .extra(collation),
            );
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
        (
            "weft_item_property_reference",
            "weft_item_property",
            vec![
                "app_id",
                "workspace_id",
                "path_key",
                "value_kind",
                "value_key",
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
    Ok(())
}

pub(super) async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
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

/// Project one owner's search state in the same transaction as its canonical projection.
/// Skip deletion only when the canonical owner is known to be new.
pub(super) async fn project(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    owner_kind: &str,
    owner_id: &str,
    replace_existing: bool,
    types: &[String],
    properties: &ItemProperties,
) -> ItemResult<()> {
    if !matches!(owner_kind, "item" | "edge") {
        return Err(ItemError::Schema);
    }
    let types = crdt::normalize_types(types)?;
    crdt::properties_json(properties)?;
    let mut rows = BTreeSet::new();
    for (name, value) in properties {
        collect(&mut vec![name.clone()], value, &mut rows)?;
    }
    if replace_existing {
        for table in ["weft_item_type", "weft_item_property"] {
            let delete = Query::delete()
                .from_table(Alias::new(table))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
                .and_where(Expr::col(Alias::new("owner_kind")).eq(owner_kind))
                .and_where(Expr::col(Alias::new("owner_id")).eq(owner_id))
                .to_owned();
            db!(tx.execute(&delete))?;
        }
    }
    if !types.is_empty() {
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("weft_item_type"))
            .columns(TYPE_COLUMNS.map(Alias::new));
        for type_id in types {
            insert
                .values([
                    key.app_id.clone().into(),
                    key.workspace_id.clone().into(),
                    owner_kind.into(),
                    owner_id.into(),
                    type_id.into(),
                ])
                .map_err(|_| ItemError::Schema)?;
        }
        db!(tx.execute(&insert))?;
    }
    // Stay below SQLite's traditional 999-parameter limit, including all eleven columns.
    let rows: Vec<_> = rows.into_iter().collect();
    for chunk in rows.chunks(80) {
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("weft_item_property"))
            .columns(PROPERTY_COLUMNS.map(Alias::new));
        for (path, kind, value) in chunk {
            let entry = serde_json::to_vec(&(path, kind, value)).map_err(|_| ItemError::Schema)?;
            insert
                .values([
                    key.app_id.clone().into(),
                    key.workspace_id.clone().into(),
                    owner_kind.into(),
                    owner_id.into(),
                    value_hash_bytes(&entry).into(),
                    value_hash(path).into(),
                    path.clone().into(),
                    kind.clone().into(),
                    key_prefix(value).into(),
                    value_hash(value).into(),
                    value.clone().into(),
                ])
                .map_err(|_| ItemError::Schema)?;
        }
        db!(tx.execute(&insert))?;
    }
    Ok(())
}

/// Index the canonical JSON key path; callers also compare the original `path` column.
pub(super) fn path_key(path: &[String]) -> ItemResult<String> {
    let path = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
    Ok(value_hash(&path))
}

pub(super) fn value_hash(value: &str) -> String {
    value_hash_bytes(value.as_bytes())
}

fn value_hash_bytes(value: &[u8]) -> String {
    blake3::hash(value).to_hex().to_string()
}

/// Scalar encodings are ASCII. A bounded prefix narrows ranges without excluding ties.
pub(super) fn key_prefix(data: &str) -> &str {
    &data[..data.len().min(VALUE_PREFIX_BYTES)]
}

fn collect(
    path: &mut Vec<String>,
    value: &serde_json::Value,
    rows: &mut BTreeSet<(String, String, String)>,
) -> ItemResult<()> {
    let (kind, key) = match value {
        serde_json::Value::Object(_) => ("object".to_owned(), String::new()),
        serde_json::Value::Array(_) => ("array".to_owned(), String::new()),
        serde_json::Value::Null => scalar_key(&ItemScalar::Null)?,
        serde_json::Value::Bool(value) => scalar_key(&ItemScalar::Bool(*value))?,
        serde_json::Value::String(value) => ("string".to_owned(), string_key(value)),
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
    match value {
        serde_json::Value::Object(values) => {
            for (key, value) in values {
                path.push(key.clone());
                collect(path, value, rows)?;
                path.pop();
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect(path, value, rows)?;
            }
        }
        _ => {}
    }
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
        ItemScalar::String(value) => ("string", string_key(value)),
    };
    Ok((kind.to_owned(), key))
}

/// Hex encodes UTF-8 bytes so every JSON string, including NUL, is legal PostgreSQL TEXT.
fn string_key(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(value.len() * 2);
    for byte in value.bytes() {
        result.push(HEX[usize::from(byte >> 4)] as char);
        result.push(HEX[usize::from(byte & 15)] as char);
    }
    result
}
