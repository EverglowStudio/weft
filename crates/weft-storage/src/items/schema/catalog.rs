//! Read-only checks for every current Item table, including empty retained inputs.
use super::*;
use crate::items::{eav, graph_index, graph_schema, path_leaf, physical_keys, retained_inputs};
use sea_orm::{
    IdenStatic, Iterable, PrimaryKeyToColumn, Statement,
    sea_query::{PostgresQueryBuilder, SqliteQueryBuilder, TableBuilder, token::Tokenizer},
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Clone)]
struct TableLayout {
    columns: BTreeSet<&'static str>,
    generated_column: Option<&'static str>,
    native_keys: &'static [&'static str],
    primary: Vec<&'static str>,
    indexes: BTreeMap<String, (Vec<&'static str>, bool)>,
}

impl TableLayout {
    fn new(columns: &[&'static str], primary: &[&'static str]) -> Self {
        Self {
            columns: columns.iter().copied().collect(),
            primary: primary.to_vec(),
            ..Default::default()
        }
    }

    fn index(&mut self, name: impl Into<String>, keys: &[&'static str], unique: bool) {
        self.indexes.insert(name.into(), (keys.to_vec(), unique));
    }
}

fn entity<E: EntityTrait>(e: E) -> (String, TableLayout) {
    let columns = E::Column::iter().map(|c| c.as_str()).collect();
    let primary = E::PrimaryKey::iter()
        .map(|k| k.into_column().as_str())
        .collect();
    (
        e.table_name().into(),
        TableLayout {
            columns,
            primary,
            ..Default::default()
        },
    )
}

fn layouts(backend: DbBackend) -> BTreeMap<String, TableLayout> {
    let mut layouts = BTreeMap::from([
        entity(space::Entity),
        entity(shard::Entity),
        entity(shard_checkpoint::Entity),
        entity(shard_tail::Entity),
        entity(operation::Entity),
        entity(chunk::Entity),
        entity(local_file::Entity),
        entity(body_state::Entity),
        entity(body_update::Entity),
        entity(body_clock::Entity),
        entity(graph_schema::issue::Entity),
    ]);
    for &(table, columns) in physical_keys::TABLES {
        layouts.insert(table.into(), TableLayout::new(columns, &columns[..1]));
    }
    for &(table, columns, primary) in retained_inputs::TABLES {
        layouts.insert(table.into(), TableLayout::new(columns, primary));
    }
    for table in QueryTable::ALL {
        let mut live = TableLayout::new(table.columns(), table.primary());
        live.native_keys = match table {
            QueryTable::Item => &["local_id", "shuffle_key"],
            QueryTable::Edge => &["local_id", "parent_key", "child_key"],
            QueryTable::Type | QueryTable::Presence => &["owner_kind", "owner_key"],
            QueryTable::Definition => &[],
            _ => table.columns(),
        };
        let mut history = live.clone();
        let history_name = table.history();
        history
            .columns
            .extend(["input_epoch", "valid_to", "history_bytes"]);
        history.primary.extend(["input_epoch", "valid_from"]);
        for (ordinal, &keys) in table.indexes().iter().enumerate() {
            history.index(
                format!("{history_name}_query_{ordinal}"),
                &[keys, &HISTORY_VALIDITY_KEYS].concat(),
                false,
            );
        }
        history.index(
            format!("{history_name}_retirement"),
            &["space_id", "valid_to", "input_epoch", "valid_from"],
            false,
        );
        if matches!(table, QueryTable::Item | QueryTable::Edge) {
            live.primary = vec!["local_id"];
        }
        if table == QueryTable::String {
            for (name, layout) in [
                (table.name(), &mut live),
                (history_name.as_str(), &mut history),
            ] {
                layout.columns.insert("leaf_key");
                layout.generated_column = Some("leaf_key");
                layout.index(format!("{name}_path_leaf"), eav::LEAF, false);
            }
        }
        layouts.insert(table.name().into(), live);
        layouts.insert(history_name, history);
    }
    let mut index = |table: &str, name: &str, keys: &[&'static str], unique| {
        layouts
            .get_mut(table)
            .expect("declared Item table")
            .index(name, keys, unique);
    };
    for &(name, table, keys, unique) in STANDARD_INDEXES.iter().chain(REBUILD_STANDARD_INDEXES) {
        index(table, name, index_keys(backend, name, keys), unique);
    }
    for (name, keys) in ADJACENCY_INDEXES {
        index("weft_item_edge", name, keys, false);
    }
    let endpoint = if backend == DbBackend::Sqlite {
        "sqlite_autoindex_weft_item_1"
    } else {
        "weft_item_endpoint"
    };
    index("weft_item", endpoint, &["space_id", "local_id"], true);
    for &(name, table, keys, unique) in physical_keys::INDEXES {
        index(table, name, &keys, unique);
    }
    for &(name, keys, unique) in retained_inputs::INDEXES {
        index(retained_inputs::OWNERS, name, keys, unique);
    }
    for &(name, table, ordinal) in graph_index::rebuild_indexes() {
        index(table.name(), name, table.indexes()[ordinal], false);
    }
    let def = QueryTable::Definition;
    index(
        def.name(),
        graph_schema::REBUILD_INDEX_NAMES[0],
        def.indexes()[0],
        false,
    );
    layouts
}

pub(super) async fn validate(conn: &impl ConnectionTrait) -> ItemResult<()> {
    let backend = conn.get_database_backend();
    let mut tables = layouts(backend);
    if backend == DbBackend::Sqlite {
        // CatalogStore provisions its own tables and both Edge indexes in one transaction.
        let mount = Query::select()
            .expr(Expr::Constant(1.into()))
            .from("sqlite_schema")
            .and_where(Expr::col("type").eq("table"))
            .and_where(Expr::col("name").eq("weft_mount_metadata"))
            .to_owned();
        if db!(conn.query_one(&mount))?.is_some() {
            let edges = tables
                .get_mut(QueryTable::Edge.name())
                .expect("declared Edge table");
            for &(name, keys) in MOUNT_EDGE_INDEXES {
                edges.index(name, keys, false);
            }
        }
    }
    let columns = match backend {
        DbBackend::Sqlite => "SELECT t.name AS tbl, c.name, c.pk, lower(c.type) AS kind, c.[notnull] AS required,
            c.hidden IN (2,3) AS is_generated, lower(c.type)='blob' AS is_binary
            FROM main.sqlite_schema t JOIN pragma_table_xinfo(t.name,'main') c
            WHERE t.type='table' AND (t.name='weft_item' OR t.name GLOB 'weft_item_*')",
        DbBackend::Postgres => "SELECT t.relname::text AS tbl, a.attname::text AS name, 0::bigint AS pk, format_type(a.atttypid,NULL) AS kind, a.attnotnull AS required,
            a.attgenerated<>'' AS is_generated, a.atttypid='bytea'::regtype AS is_binary
            FROM pg_class t JOIN pg_attribute a ON a.attrelid=t.oid
            WHERE t.relnamespace=current_schema()::regnamespace AND t.relkind='r'
            AND (t.relname='weft_item' OR starts_with(t.relname::text,'weft_item_')) AND a.attnum>0 AND NOT a.attisdropped",
        _ => return Err(ItemError::Schema),
    };
    let mut sqlite_pk = BTreeMap::new();
    for row in db!(conn.query_all_raw(Statement::from_string(backend, columns)))? {
        let name: String = row.try_get("", "tbl")?;
        let Some(table) = tables.get_mut(&name) else {
            continue;
        };
        let col: String = row.try_get("", "name")?;
        let expected_generated = table.generated_column == Some(col.as_str());
        if !table.columns.remove(col.as_str())
            || row.try_get::<bool>("", "is_generated")? != expected_generated
            || (expected_generated && !row.try_get::<bool>("", "is_binary")?)
        {
            return Err(ItemError::Schema);
        }
        if table.native_keys.contains(&col.as_str()) {
            let kind = match (col.as_str(), backend) {
                ("value_key" | "value_rest" | "target_id" | "hint", DbBackend::Postgres) => "bytea",
                ("value_key" | "value_rest" | "target_id" | "hint", _) => "blob",
                ("value_real", DbBackend::Postgres) => "double precision",
                ("value_real", _) => "double",
                (_, DbBackend::Postgres) => "bigint",
                _ => "integer",
            };
            if row.try_get::<String>("", "kind")? != kind || !row.try_get::<bool>("", "required")? {
                return Err(ItemError::Schema);
            }
        }
        let ordinal: i64 = row.try_get("", "pk")?;
        if ordinal > 0 {
            sqlite_pk
                .entry(name)
                .or_insert_with(BTreeMap::new)
                .insert(ordinal, col);
        }
    }
    for (name, table) in tables {
        if !table.columns.is_empty() {
            return Err(ItemError::Schema);
        }
        if backend == DbBackend::Sqlite
            && !sqlite_pk
                .remove(&name)
                .into_iter()
                .flat_map(BTreeMap::into_values)
                .eq(table.primary.iter().copied())
        {
            return Err(ItemError::Schema);
        }
        validate_indexes(conn, &name, table).await?;
    }
    validate_leaf_columns(conn).await
}

async fn validate_indexes(
    conn: &impl ConnectionTrait,
    name: &str,
    mut table: TableLayout,
) -> ItemResult<()> {
    let backend = conn.get_database_backend();
    // SQLite's single INTEGER primary keys are rowid aliases without a separate index.
    let mut need_primary = backend == DbBackend::Postgres || table.primary.len() != 1;
    for row in db!(conn.query_all(&index_catalog(conn, name)?))? {
        let index: String = row.try_get("", "name")?;
        let (keys, unique) = if row.try_get::<bool>("", "primary_key")? {
            if !need_primary {
                return Err(ItemError::Schema);
            }
            need_primary = false;
            (std::mem::take(&mut table.primary), true)
        } else {
            table.indexes.remove(&index).ok_or(ItemError::Schema)?
        };
        if backend == DbBackend::Postgres && index == format!("{name}_path_leaf") {
            // An expression rather than a regular column occupies the third key on PG18.
            // Its complete shape and expression are checked with the generated column.
            continue;
        }
        let included = match (backend, index.as_str()) {
            (DbBackend::Postgres, "weft_item_natural") => "local_id,alive",
            (DbBackend::Postgres, "weft_item_endpoint") => "alive,item_id",
            _ => "",
        };
        let columns: String = row.try_get("", "columns")?;
        if !row.try_get::<bool>("", "ordinary")?
            || row.try_get::<bool>("", "unique_key")? != unique
            || row.try_get::<String>("", "included")? != included
            || !columns
                .split(',')
                .map(|c| {
                    if backend == DbBackend::Postgres {
                        c.trim_matches('"')
                    } else {
                        c
                    }
                })
                .eq(keys)
        {
            return Err(ItemError::Schema);
        }
    }
    if need_primary || !table.indexes.is_empty() {
        return Err(ItemError::Schema);
    }
    Ok(())
}

/// Keep quoted literals and punctuation intact when comparing SQL expressions.
fn tokens(sql: &str) -> Vec<sea_orm::sea_query::token::Token<'_>> {
    Tokenizer::new(sql)
        .filter(|token| !token.is_space())
        .collect()
}

/// SQLite exposes the generated flag through table_xinfo and the expression only
/// through sqlite_schema. Compare the complete top-level column declaration.
fn sqlite_has_leaf(ddl: &str, canonical: &str) -> bool {
    let ddl = tokens(ddl);
    let expected = tokens(canonical);
    let mut depth = 0;
    let mut start = 0;
    for (i, token) in ddl.iter().enumerate() {
        match token.as_str() {
            "(" => {
                if depth == 0 {
                    start = i + 1;
                }
                depth += 1;
            }
            "," | ")" if depth == 1 => {
                if ddl[start..i] == expected {
                    return true;
                }
                start = i + 1;
                if token.as_str() == ")" {
                    break;
                }
            }
            ")" => depth -= 1,
            _ => {}
        }
    }
    false
}

async fn validate_leaf_columns(conn: &impl ConnectionTrait) -> ItemResult<()> {
    let backend = conn.get_database_backend();
    let tables = [
        QueryTable::String.name().to_owned(),
        QueryTable::String.history(),
    ];
    if backend == DbBackend::Sqlite {
        let mut canonical = String::new();
        SqliteQueryBuilder.prepare_column_def(&eav::leaf_column(backend), &mut canonical);
        for name in tables {
            let query = Query::select()
                .column("sql")
                .from("sqlite_schema")
                .and_where(Expr::col("name").eq(name))
                .to_owned();
            let row = db!(conn.query_one(&query))?.ok_or(ItemError::Schema)?;
            if !sqlite_has_leaf(&row.try_get::<String>("", "sql")?, &canonical) {
                return Err(ItemError::Schema);
            }
        }
        return Ok(());
    }
    // Ask PostgreSQL to parse and deparse the product expression with the actual
    // column types and session settings. WHERE FALSE yields a Result node even
    // when the site's parallel plan settings would wrap the output in a Gather.
    let expr = path_leaf::index_key(backend, eav::text_bytes(backend, ""));
    let select = Query::select()
        .expr(expr)
        .from(QueryTable::String.name())
        .and_where(Expr::Constant(false.into()))
        .to_string(PostgresQueryBuilder);
    let plan = Statement::from_string(backend, format!("EXPLAIN (VERBOSE, COSTS OFF) {select}"));
    let canonical = db!(conn.query_all_raw(plan))?
        .into_iter()
        .find_map(|row| {
            let line = row.try_get::<String>("", "QUERY PLAN").ok()?;
            line.trim_start()
                .strip_prefix("Output: ")
                .map(str::to_owned)
        })
        .ok_or(ItemError::Schema)?;
    let expected = tokens(&canonical);
    for table in tables {
        let sql = "SELECT pg_get_expr(x.indexprs,t.oid) AS index_expr, pg_get_expr(d.adbin,t.oid) AS column_expr
            FROM pg_index x JOIN pg_class i ON i.oid=x.indexrelid JOIN pg_class t ON t.oid=x.indrelid
            JOIN pg_am am ON am.oid=i.relam
            JOIN pg_attribute a ON a.attrelid=t.oid AND a.attname='leaf_key' AND a.attgenerated='v'
            JOIN pg_attrdef d ON d.adrelid=t.oid AND d.adnum=a.attnum
            WHERE t.relnamespace=current_schema()::regnamespace AND t.relname=$1 AND i.relname=$2
            AND x.indisvalid AND x.indisready AND NOT x.indisunique AND x.indpred IS NULL
            AND x.indnatts=5 AND x.indnkeyatts=5 AND am.amname='btree'
            AND NOT EXISTS (SELECT 1 FROM unnest(x.indoption) opt WHERE opt<>0)
            AND pg_get_indexdef(i.oid,1,false)='space_id' AND pg_get_indexdef(i.oid,2,false)='path_id'
            AND x.indkey[2]=0 AND pg_get_indexdef(i.oid,4,false)='owner_kind' AND pg_get_indexdef(i.oid,5,false)='owner_key'";
        let query = Statement::from_sql_and_values(
            backend,
            sql,
            [table.clone().into(), format!("{table}_path_leaf").into()],
        );
        let row = db!(conn.query_one_raw(query))?.ok_or(ItemError::Schema)?;
        for column in ["index_expr", "column_expr"] {
            if tokens(&row.try_get::<String>("", column)?) != expected {
                return Err(ItemError::Schema);
            }
        }
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
