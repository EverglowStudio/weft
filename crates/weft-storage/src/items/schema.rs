use super::{ItemError, ItemResult, entities::*, query_source::QueryTable};
use crate::repository::db;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QuerySelect, Schema,
    sea_query::{
        Alias, ColumnDef, Expr, ExprTrait, Func, Index, Query, Table, TableCreateStatement,
    },
};

pub(super) const SCHEMA_VERSION: i32 = 19;

pub(super) const CHILDREN_KEYS: &[&str] = &[
    "space_id",
    "parent_key",
    "relation_id",
    "alive",
    "position",
    "edge_id",
    "child_key",
];
pub(super) const PARENTS_KEYS: &[&str] = &[
    "space_id",
    "child_key",
    "alive",
    "relation_id",
    "edge_id",
    "parent_key",
];
pub(super) const RELATION_CHILDREN_KEYS: &[&str] = &[
    "space_id",
    "relation_id",
    "alive",
    "parent_key",
    "child_key",
    "edge_id",
];
pub(super) const HISTORY_VALIDITY_KEYS: [&str; 3] = ["input_epoch", "valid_from", "valid_to"];

const ADJACENCY_INDEXES: [(&str, &[&str]); 3] = [
    ("weft_item_children", CHILDREN_KEYS),
    ("weft_item_parents", PARENTS_KEYS),
    ("weft_item_relation_children", RELATION_CHILDREN_KEYS),
];

const REBUILD_STANDARD_INDEXES: &[(&str, &str, &[&str], bool)] = &[
    (
        "weft_item_natural",
        "weft_item",
        &["space_id", "item_id"],
        true,
    ),
    (
        "weft_item_edge_natural",
        "weft_item_edge",
        &["space_id", "edge_id"],
        true,
    ),
    (
        "weft_item_title",
        "weft_item",
        &["space_id", "alive", "title_sort", "item_id"],
        false,
    ),
    (
        "weft_item_visible",
        "weft_item",
        &["space_id", "alive", "item_id", "local_id", "shuffle_key"],
        false,
    ),
    (
        "weft_item_shuffle_owner",
        "weft_item",
        &["space_id", "alive", "local_id", "shuffle_key", "item_id"],
        false,
    ),
    (
        "weft_item_hash_obligation",
        "weft_item",
        &["file_hash", "space_id", "item_id"],
        false,
    ),
];

fn index_keys<'a>(backend: DbBackend, name: &str, columns: &'a [&'a str]) -> &'a [&'a str] {
    // SQLite secondary indexes already carry the INTEGER PRIMARY KEY as rowid.
    if backend == DbBackend::Sqlite && name == "weft_item_visible" {
        &["space_id", "alive", "item_id", "shuffle_key"]
    } else {
        columns
    }
}

async fn create_standard_indexes(
    tx: &DatabaseTransaction,
    indexes: &[(&str, &str, &[&str], bool)],
) -> ItemResult<()> {
    for &(name, table, columns, unique) in indexes {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        let backend = tx.get_database_backend();
        for column in index_keys(backend, name, columns) {
            index.col(Alias::new(*column));
        }
        if backend == DbBackend::Postgres && name == "weft_item_natural" {
            index.include("local_id").include("alive");
        }
        if unique {
            index.unique();
        }
        db!(tx.execute(&index))?;
    }
    Ok(())
}

async fn create_rebuild_standard_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    create_standard_indexes(tx, REBUILD_STANDARD_INDEXES).await?;
    create_standard_indexes(
        tx,
        &ADJACENCY_INDEXES.map(|(name, keys)| (name, "weft_item_edge", keys, false)),
    )
    .await
}

pub async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    // A partially present Item layout also needs validation. Bootstrap only a
    // namespace with no Item objects; never repair one piecemeal.
    let tables = match tx.get_database_backend() {
        DbBackend::Sqlite => {
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND (name='weft_item' OR name GLOB 'weft_item_*') LIMIT 1"
        }
        DbBackend::Postgres => {
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND (table_name='weft_item' OR starts_with(table_name::text, 'weft_item_')) LIMIT 1"
        }
        _ => return Err(ItemError::Schema),
    };
    if db!(tx.query_one_raw(sea_orm::Statement::from_string(
        tx.get_database_backend(),
        tables
    )))?
    .is_some()
    {
        return validate_schema(tx).await;
    }
    super::physical_keys::create_schema(tx).await?;
    let schema = Schema::new(tx.get_database_backend());
    let mut item_table = owner_table(
        schema.create_table_from_entity(item::Entity),
        tx.get_database_backend(),
    )?;
    item_table.check(super::physical_keys::uuid_check(
        tx.get_database_backend(),
        Expr::col(item::Column::ItemId),
    ));
    // The endpoint foreign keys include the space so a local key from another
    // library cannot satisfy them. This unique constraint survives bulk rebuild.
    let mut endpoint = Index::create();
    endpoint
        .unique()
        .col(item::Column::SpaceId)
        .col(item::Column::LocalId);
    if tx.get_database_backend() == DbBackend::Postgres {
        endpoint
            .name("weft_item_endpoint")
            .include("alive")
            .include("item_id");
    }
    item_table.index(&mut endpoint);
    let mut edge_table = owner_table(
        schema.create_table_from_entity(edge::Entity),
        tx.get_database_backend(),
    )?;
    for column in [edge::Column::ParentKey, edge::Column::ChildKey] {
        edge_table.check(Expr::col(column).gt(0_i64));
        edge_table.foreign_key(
            sea_orm::sea_query::ForeignKey::create()
                .from(edge::Entity, (edge::Column::SpaceId, column))
                .to(item::Entity, (item::Column::SpaceId, item::Column::LocalId)),
        );
    }
    for column in [
        edge::Column::EdgeId,
        edge::Column::ParentId,
        edge::Column::ChildId,
    ] {
        edge_table.check(super::physical_keys::uuid_check(
            tx.get_database_backend(),
            Expr::col(column),
        ));
    }
    for table in [
        schema.create_table_from_entity(space::Entity),
        schema.create_table_from_entity(shard::Entity),
        schema.create_table_from_entity(shard_checkpoint::Entity),
        schema.create_table_from_entity(shard_tail::Entity),
        schema.create_table_from_entity(operation::Entity),
        schema.create_table_from_entity(chunk::Entity),
        item_table,
        edge_table,
        schema.create_table_from_entity(local_file::Entity),
        schema.create_table_from_entity(body_state::Entity),
        schema.create_table_from_entity(body_update::Entity),
        schema.create_table_from_entity(body_clock::Entity),
    ] {
        db!(tx.execute(&table))?;
    }
    if tx.get_database_backend() == DbBackend::Postgres {
        // New tables only: retain out-of-line TOAST storage without compression.
        let external = Table::alter()
            .table(shard_checkpoint::Entity)
            .modify_column(
                ColumnDef::new(shard_checkpoint::Column::Snapshot)
                    .extra("ALTER COLUMN \"snapshot\" SET STORAGE EXTERNAL"),
            )
            .to_owned();
        db!(tx.execute(&external))?;
    }
    create_standard_indexes(
        tx,
        &[
            (
                "weft_item_sequence",
                "weft_item_operation",
                &["app_id", "workspace_id", "sequence"],
                true,
            ),
            (
                "weft_item_change",
                "weft_item_operation",
                &["app_id", "workspace_id", "change_sequence"],
                true,
            ),
            (
                "weft_item_command",
                "weft_item_operation",
                &["app_id", "workspace_id", "command_id"],
                true,
            ),
            (
                "weft_item_writer",
                "weft_item_operation",
                &["app_id", "workspace_id", "writer", "counter"],
                true,
            ),
            (
                "weft_item_pending",
                "weft_item_operation",
                &["app_id", "workspace_id", "applied", "batch_id"],
                false,
            ),
            (
                "weft_item_allocate",
                "weft_item_shard",
                &[
                    "app_id",
                    "workspace_id",
                    "kind",
                    "allocation_owner",
                    "allocation_bucket",
                    "records",
                    "doc_id",
                ],
                false,
            ),
            (
                "weft_item_fragment_doc",
                "weft_item_fragment_chunk",
                &["app_id", "workspace_id", "doc_id", "batch_id", "offset"],
                false,
            ),
            (
                "weft_item_local_hash_obligation",
                "weft_item_local_file",
                &["hash", "app_id", "workspace_id", "item_id"],
                false,
            ),
            (
                "weft_item_selected",
                "weft_item_local_file",
                &["selected", "app_id", "workspace_id"],
                false,
            ),
            (
                "weft_item_body_batch",
                "weft_item_body_update",
                &["app_id", "workspace_id", "item_id", "batch_id"],
                true,
            ),
            (
                "weft_item_body_command",
                "weft_item_body_update",
                &["app_id", "workspace_id", "item_id", "command_id"],
                true,
            ),
            (
                "weft_item_body_tail",
                "weft_item_body_update",
                &[
                    "app_id",
                    "workspace_id",
                    "item_id",
                    "checkpointed",
                    "sequence",
                ],
                false,
            ),
            (
                "weft_item_body_selected",
                "weft_item_body_state",
                &["app_id", "workspace_id", "selected", "item_id"],
                false,
            ),
            (
                "weft_item_body_changes",
                "weft_item_body_state",
                &["app_id", "workspace_id", "change_position"],
                false,
            ),
        ],
    )
    .await?;
    create_rebuild_standard_indexes(tx).await?;
    super::graph_index::create_schema(tx).await?;
    super::graph_schema::create_schema(tx).await?;
    super::retained_inputs::create_schema(tx).await?;
    Ok(())
}

pub(super) async fn drop_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    for name in REBUILD_STANDARD_INDEXES
        .iter()
        .map(|index| index.0)
        .chain(ADJACENCY_INDEXES.map(|index| index.0))
        .chain(["weft_item_eav_str_path_leaf"])
    {
        db!(tx.execute(&Index::drop().if_exists().name(name).to_owned()))?;
    }
    for name in super::graph_index::REBUILD_INDEX_NAMES {
        db!(tx.execute(&Index::drop().if_exists().name(name).to_owned()))?;
    }
    for name in super::graph_schema::REBUILD_INDEX_NAMES {
        db!(tx.execute(&Index::drop().if_exists().name(name).to_owned()))?;
    }
    Ok(())
}

pub(super) async fn recreate_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    create_rebuild_standard_indexes(tx).await?;
    super::graph_index::create_rebuild_indexes(tx).await?;
    super::graph_schema::create_rebuild_indexes(tx).await?;
    Ok(())
}

pub async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    super::physical_keys::validate_schema(conn).await?;
    super::graph_index::validate_schema(conn).await?;
    super::graph_schema::validate_schema(conn).await?;
    // LIMIT 0 checks column existence without loading a checkpoint or body payload.
    macro_rules! check { ($($entity:ident),+) => { $(
        db!($entity::Entity::find().limit(0).all(conn)).map_err(|_| ItemError::Schema)?;
    )+ }; }
    check!(
        space,
        shard,
        shard_checkpoint,
        shard_tail,
        operation,
        chunk,
        item,
        edge,
        local_file,
        body_state,
        body_update,
        body_clock
    );
    if db!(space::Entity::find()
        .filter(space::Column::SchemaVersion.ne(SCHEMA_VERSION))
        .one(conn))?
    .is_some()
        || db!(body_state::Entity::find()
            .select_only()
            .column(body_state::Column::ItemId)
            .filter(body_state::Column::SchemaVersion.ne(super::ITEM_BODY_SCHEMA_VERSION as i32))
            .into_tuple::<String>()
            .one(conn))?
        .is_some()
    {
        return Err(ItemError::Schema);
    }
    super::retained_inputs::validate_schema(conn).await?;
    validate_adjacency_indexes(conn).await
}

fn index_catalog(
    conn: &impl ConnectionTrait,
    table: &str,
) -> ItemResult<sea_orm::sea_query::SelectStatement> {
    Ok(match conn.get_database_backend() {
        DbBackend::Sqlite => {
            let ordinary = "idx.partial = 0 AND NOT EXISTS (
                    SELECT 1 FROM pragma_index_xinfo(idx.name) k WHERE k.key = 1
                    AND (k.cid < 0 OR instr(k.name, ',') > 0 OR k.desc <> 0 OR k.coll <> 'BINARY'))";
            let keys = "(SELECT group_concat(name, ',') FROM (
                    SELECT k.name FROM pragma_index_xinfo(idx.name) k WHERE k.key = 1 ORDER BY k.seqno))";
            Query::select()
                .column((Alias::new("idx"), Alias::new("name")))
                .expr_as(
                    Expr::col((Alias::new("idx"), Alias::new("unique"))),
                    Alias::new("unique_key"),
                )
                .expr_as(
                    Expr::col((Alias::new("idx"), Alias::new("origin")))
                        .eq(Expr::Constant("pk".into())),
                    Alias::new("primary_key"),
                )
                .expr_as(Expr::cust(ordinary), Alias::new("ordinary"))
                .expr_as(Expr::cust(keys), Alias::new("columns"))
                .expr_as(Expr::Constant("".into()), Alias::new("included"))
                .from_function(
                    Func::cust(Alias::new("pragma_index_list")).arg(table),
                    Alias::new("idx"),
                )
                .to_owned()
        }
        DbBackend::Postgres => crate::schema::postgres_index_catalog(table),
        _ => return Err(ItemError::Schema),
    })
}

/// The adjacency key order is part of the on-disk contract, even in an empty store.
async fn validate_adjacency_indexes(conn: &impl ConnectionTrait) -> ItemResult<()> {
    for (table, history) in [("weft_item_edge", false), ("weft_item_edge_history", true)] {
        let catalog = index_catalog(conn, table)?;
        let mut expected = std::collections::BTreeMap::new();
        for (ordinal, (name, columns)) in ADJACENCY_INDEXES.iter().enumerate() {
            if history {
                expected.insert(
                    format!("{table}_query_{ordinal}"),
                    [*columns, &HISTORY_VALIDITY_KEYS].concat(),
                );
            } else {
                expected.insert((*name).to_owned(), columns.to_vec());
            }
        }
        for row in db!(conn.query_all(&catalog))? {
            let name: String = row.try_get("", "name")?;
            let Some(keys) = expected.remove(&name) else {
                continue;
            };
            if row.try_get::<bool>("", "unique_key")?
                || !row.try_get::<bool>("", "ordinary")?
                || !row.try_get::<String>("", "included")?.is_empty()
            {
                return Err(ItemError::Schema);
            }
            let columns: String = row.try_get("", "columns")?;
            let actual = columns.split(',').map(|column| {
                // pg_get_indexdef quotes identifiers such as "position"; SQLite returns raw names.
                if conn.get_database_backend() == DbBackend::Postgres {
                    column
                        .strip_prefix('"')
                        .and_then(|key| key.strip_suffix('"'))
                        .unwrap_or(column)
                } else {
                    column
                }
            });
            if !actual.eq(keys) {
                return Err(ItemError::Schema);
            }
        }
        if !expected.is_empty() {
            return Err(ItemError::Schema);
        }
    }
    validate_scalar_indexes(conn).await
}

/// PostgreSQL 18 indexes the generating expression, leaving each string's
/// bytes stored only once. Compare the parsed expression to the virtual
/// column's catalog definition and check every covering key in order.
async fn validate_pg_leaf_index(conn: &impl ConnectionTrait, table: &str) -> ItemResult<()> {
    let sql = "SELECT 1 FROM pg_index x JOIN pg_class i ON i.oid=x.indexrelid
        JOIN pg_class t ON t.oid=x.indrelid JOIN pg_am am ON am.oid=i.relam
        JOIN pg_attribute a ON a.attrelid=t.oid AND a.attname='leaf_key' AND a.attgenerated='v'
        JOIN pg_attrdef d ON d.adrelid=t.oid AND d.adnum=a.attnum
        WHERE t.relnamespace=current_schema()::regnamespace AND t.relname=$1 AND i.relname=$2
        AND x.indisvalid AND x.indisready AND NOT x.indisunique AND x.indpred IS NULL
        AND x.indnatts=5 AND x.indnkeyatts=5 AND am.amname='btree'
        AND NOT EXISTS (SELECT 1 FROM unnest(x.indoption) opt WHERE opt<>0)
        AND pg_get_expr(x.indexprs,t.oid)=pg_get_expr(d.adbin,t.oid)
        AND pg_get_indexdef(i.oid,1,false)='space_id' AND pg_get_indexdef(i.oid,2,false)='path_id'
        AND x.indkey[2]=0 AND pg_get_indexdef(i.oid,4,false)='owner_kind' AND pg_get_indexdef(i.oid,5,false)='owner_key'";
    let query = sea_orm::Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [table.into(), format!("{table}_path_leaf").into()],
    );
    if db!(conn.query_one_raw(query))?.is_none() {
        return Err(ItemError::Schema);
    }
    Ok(())
}

async fn validate_scalar_indexes(conn: &impl ConnectionTrait) -> ItemResult<()> {
    let backend = conn.get_database_backend();
    let legacy = [
        "weft_item_property",
        "weft_item_time",
        "weft_item_reference",
        "weft_item_property_history",
        "weft_item_time_history",
        "weft_item_reference_history",
    ];
    let mut query = Query::select();
    if backend == DbBackend::Sqlite {
        query
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("name")).is_in(legacy));
    } else {
        query
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).is_in(legacy));
    }
    query.expr(Expr::Constant(1.into())).limit(1);
    if db!(conn.query_one(&query))?.is_some() {
        return Err(ItemError::Schema);
    }
    if backend == DbBackend::Sqlite {
        let names = [
            QueryTable::ValueRoute,
            QueryTable::Integer,
            QueryTable::Real,
            QueryTable::String,
            QueryTable::Time,
            QueryTable::Reference,
        ]
        .map(QueryTable::name);
        let layouts = Query::select()
            .column("name")
            .from("pragma_table_list")
            .and_where(Expr::col("schema").eq("main"))
            .and_where(Expr::col("wr").eq(1))
            .and_where(Expr::col("name").is_in(names))
            .to_owned();
        if db!(conn.query_all(&layouts))?.len() != names.len() {
            return Err(ItemError::Schema);
        }
    }
    for table in [
        QueryTable::ValueRoute,
        QueryTable::Integer,
        QueryTable::Real,
        QueryTable::String,
        QueryTable::Time,
        QueryTable::Reference,
        QueryTable::Item,
    ] {
        for history in [false, true] {
            let name = if history {
                table.history()
            } else {
                table.name().to_owned()
            };
            let mut indexes = std::collections::BTreeMap::new();
            if history {
                for (ordinal, &keys) in table.indexes().iter().enumerate() {
                    indexes.insert(
                        format!("{name}_query_{ordinal}"),
                        [keys, &HISTORY_VALIDITY_KEYS].concat(),
                    );
                }
            } else {
                match table {
                    QueryTable::ValueRoute => {}
                    QueryTable::Item => {
                        if backend == DbBackend::Postgres {
                            indexes
                                .insert("weft_item_endpoint".into(), vec!["space_id", "local_id"]);
                        }
                        indexes.insert("weft_item_natural".to_owned(), vec!["space_id", "item_id"]);
                        indexes.insert(
                            "weft_item_visible".to_owned(),
                            index_keys(backend, "weft_item_visible", table.indexes()[1]).to_vec(),
                        );
                        indexes.insert(
                            "weft_item_shuffle_owner".to_owned(),
                            table.indexes()[4].to_vec(),
                        );
                    }
                    QueryTable::Time => {
                        indexes.insert(format!("{name}_order"), table.indexes()[0].to_vec());
                    }
                    QueryTable::Reference => {
                        indexes.insert(format!("{name}_lookup"), table.indexes()[0].to_vec());
                    }
                    _ => {
                        indexes.insert(format!("{name}_owner"), table.indexes()[0].to_vec());
                        if let Some(keys) = table.indexes().get(1) {
                            indexes.insert(format!("{name}_address"), keys.to_vec());
                        }
                    }
                }
            }
            if table == QueryTable::String {
                if backend == DbBackend::Postgres {
                    validate_pg_leaf_index(conn, &name).await?;
                } else {
                    indexes.insert(format!("{name}_path_leaf"), super::eav::LEAF.to_vec());
                }
            }
            let mut primary = if history {
                Some([table.primary(), &["input_epoch", "valid_from"]].concat())
            } else if table != QueryTable::Item {
                Some(table.primary().to_vec())
            } else {
                None
            };
            for row in db!(conn.query_all(&index_catalog(conn, &name)?))? {
                let index: String = row.try_get("", "name")?;
                let is_primary: bool = row.try_get("", "primary_key")?;
                let Some(expected) = (if is_primary {
                    primary.take()
                } else {
                    indexes.remove(&index)
                }) else {
                    continue;
                };
                let columns: String = row.try_get("", "columns")?;
                let unique = matches!(index.as_str(), "weft_item_natural" | "weft_item_endpoint");
                let included = match (backend, index.as_str()) {
                    (DbBackend::Postgres, "weft_item_natural") => "local_id,alive",
                    (DbBackend::Postgres, "weft_item_endpoint") => "alive,item_id",
                    _ => "",
                };
                if !row.try_get::<bool>("", "ordinary")?
                    || row.try_get::<String>("", "included")? != included
                    || row.try_get::<bool>("", "unique_key")? != (is_primary || unique)
                    || !columns
                        .split(',')
                        .map(|c| {
                            if backend == DbBackend::Postgres {
                                c.trim_matches('"')
                            } else {
                                c
                            }
                        })
                        .eq(expected)
                {
                    return Err(ItemError::Schema);
                }
            }
            if primary.is_some() || !indexes.is_empty() {
                return Err(ItemError::Schema);
            }
        }
    }
    Ok(())
}

/// Override only the local PK: ORM auto_increment otherwise emits BIGSERIAL on PG.
/// SQLite requires the exact INTEGER type to alias rowid; no AUTOINCREMENT is needed.
fn owner_table(
    table: TableCreateStatement,
    backend: DbBackend,
) -> ItemResult<TableCreateStatement> {
    let mut create = Table::create();
    create.table(table.get_table_name().cloned().ok_or(ItemError::Schema)?);
    for column in table.get_columns() {
        if column.get_column_name() == "local_id" {
            let mut local = ColumnDef::new(Alias::new("local_id"));
            match backend {
                DbBackend::Sqlite => {
                    local.integer();
                }
                DbBackend::Postgres => {
                    local.big_integer().extra("GENERATED ALWAYS AS IDENTITY");
                }
                _ => return Err(ItemError::Schema),
            }
            create.col(
                local
                    .not_null()
                    .primary_key()
                    .check(Expr::col(Alias::new("local_id")).gt(0_i64)),
            );
        } else {
            create.col(column.clone());
        }
    }
    Ok(create)
}

#[cfg(test)]
mod owner_layout_tests {
    use super::*;
    use sea_orm::sea_query::{ColumnType, PostgresQueryBuilder, SqliteQueryBuilder};

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn typed_indexes_and_tables_are_required_in_an_empty_store() {
        use sea_orm::TransactionTrait;
        let store = crate::Store::open("sqlite::memory:").await.unwrap();
        for table in [
            QueryTable::Integer,
            QueryTable::Real,
            QueryTable::String,
            QueryTable::Reference,
            QueryTable::Time,
        ] {
            for name in [table.name().to_owned(), table.history()] {
                let tx = store.connection.begin().await.unwrap();
                tx.execute(&Table::drop().table(Alias::new(name)).to_owned())
                    .await
                    .unwrap();
                assert!(matches!(validate_schema(&tx).await, Err(ItemError::Schema)));
                assert!(matches!(create_schema(&tx).await, Err(ItemError::Schema)));
                tx.rollback().await.unwrap();
            }
        }
        for index in [
            "weft_item_eav_str_path_leaf",
            "weft_item_eav_str_history_path_leaf",
            "weft_item_eav_int_owner",
            "weft_item_eav_real_history_query_0",
            "weft_item_visible",
            "weft_item_natural",
        ] {
            let tx = store.connection.begin().await.unwrap();
            tx.execute(&Index::drop().name(index).to_owned())
                .await
                .unwrap();
            assert!(matches!(validate_schema(&tx).await, Err(ItemError::Schema)));
            assert!(matches!(create_schema(&tx).await, Err(ItemError::Schema)));
            tx.rollback().await.unwrap();
        }
        store.close().await.unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn reject_wrong_adjacency_indexes(url: &str) {
        let store = crate::Store::open(url).await.unwrap();
        store.close().await.unwrap();
        let conn = sea_orm::Database::connect(url).await.unwrap();
        if conn.get_database_backend() == DbBackend::Postgres {
            let drop = Index::drop().name("weft_item_natural").to_owned();
            let mut natural = Index::create();
            natural
                .name("weft_item_natural")
                .table("weft_item")
                .unique()
                .col("space_id")
                .col("item_id");
            for missing in [true, false] {
                conn.execute(&drop).await.unwrap();
                if !missing {
                    natural.include("local_id");
                }
                conn.execute(&natural).await.unwrap();
                assert_schema_rejected(url, &conn).await;
            }
            conn.execute(&drop).await.unwrap();
            conn.execute(natural.include("alive")).await.unwrap();
        }
        for (ordinal, (live_name, keys)) in ADJACENCY_INDEXES.iter().enumerate() {
            for (table, name, columns) in [
                ("weft_item_edge", (*live_name).to_owned(), keys.to_vec()),
                (
                    "weft_item_edge_history",
                    format!("weft_item_edge_history_query_{ordinal}"),
                    [*keys, &HISTORY_VALIDITY_KEYS].concat(),
                ),
            ] {
                let replace = |columns: &[&str]| {
                    let mut index = Index::create();
                    index.name(&name).table(Alias::new(table));
                    for column in columns {
                        index.col(Alias::new(*column));
                    }
                    index
                };
                let drop_index = Index::drop().name(&name).to_owned();
                conn.execute(&drop_index).await.unwrap();
                let legacy: Vec<_> = columns
                    .iter()
                    .map(|column| match *column {
                        "parent_key" => "parent_id",
                        "child_key" => "child_id",
                        other => other,
                    })
                    .collect();
                conn.execute(&replace(&legacy)).await.unwrap();
                assert_schema_rejected(url, &conn).await;
                conn.execute(&drop_index).await.unwrap();
                if *live_name == "weft_item_parents" {
                    assert_schema_rejected(url, &conn).await;
                    let mut wrong_order = columns.clone();
                    wrong_order.swap(4, 5);
                    conn.execute(&replace(&wrong_order)).await.unwrap();
                    assert_schema_rejected(url, &conn).await;
                    conn.execute(&drop_index).await.unwrap();
                }
                conn.execute(&replace(&columns)).await.unwrap();
            }
        }
        crate::Store::check_offline(&conn).await.unwrap();
        crate::Store::open_existing(url)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn assert_schema_rejected(url: &str, conn: &sea_orm::DatabaseConnection) {
        assert!(matches!(
            validate_schema(conn).await,
            Err(ItemError::Schema)
        ));
        assert!(matches!(
            crate::Store::open(url).await,
            Err(crate::StoreError::Schema)
        ));
        assert!(matches!(
            crate::Store::open_existing(url).await,
            Err(crate::StoreError::Schema)
        ));
        assert!(matches!(
            crate::Store::check_offline(conn).await,
            Err(crate::StoreError::Schema)
        ));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn sqlite_rejects_wrong_adjacency_indexes_on_open_and_offline() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("adjacency.sqlite").display()
        );
        reject_wrong_adjacency_indexes(&url).await;
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    #[tokio::test]
    #[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
    async fn postgres_rejects_wrong_adjacency_indexes_on_open_and_offline() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        crate::Store::migrate(&url).await.unwrap();
        reject_wrong_adjacency_indexes(&url).await;
    }

    #[test]
    fn owner_primary_keys_have_backend_specific_generation() {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let schema = Schema::new(backend);
            for table in [
                schema.create_table_from_entity(item::Entity),
                schema.create_table_from_entity(edge::Entity),
            ] {
                let table = owner_table(table, backend).unwrap();
                let local = table
                    .get_columns()
                    .iter()
                    .find(|column| column.get_column_name() == "local_id")
                    .unwrap();
                assert_eq!(
                    local.get_column_type(),
                    Some(&match backend {
                        DbBackend::Sqlite => ColumnType::Integer,
                        DbBackend::Postgres => ColumnType::BigInteger,
                        _ => unreachable!(),
                    })
                );
                let sql = match backend {
                    DbBackend::Sqlite => table.to_string(SqliteQueryBuilder),
                    DbBackend::Postgres => table.to_string(PostgresQueryBuilder),
                    _ => unreachable!(),
                };
                eprintln!("{backend:?}: {sql}");
                if backend == DbBackend::Sqlite {
                    assert!(
                        sql.contains("\"local_id\" integer NOT NULL PRIMARY KEY"),
                        "{sql}"
                    );
                    assert!(!sql.to_ascii_uppercase().contains("AUTOINCREMENT"), "{sql}");
                } else {
                    assert!(sql.contains("\"local_id\" bigint"), "{sql}");
                    assert_eq!(
                        sql.matches("GENERATED ALWAYS AS IDENTITY").count(),
                        1,
                        "{sql}"
                    );
                    assert!(!sql.to_ascii_uppercase().contains("SERIAL"), "{sql}");
                }
            }
        }
    }

    #[tokio::test]
    async fn rebuild_index_drop_and_recreate_preserves_sqlite_schema_identically() {
        let store = crate::Store::open("sqlite::memory:").await.unwrap();
        let tx = super::super::persistence::begin(&store).await.unwrap();
        let fetch = || {
            Query::select()
                .columns([Alias::new("name"), Alias::new("sql")])
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("index"))
                .and_where(Expr::col(Alias::new("sql")).is_not_null())
                .order_by(Alias::new("name"), sea_orm::sea_query::Order::Asc)
                .to_owned()
        };
        let before: Vec<(String, String)> = tx
            .query_all(&fetch())
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    r.try_get("", "name").unwrap(),
                    r.try_get("", "sql").unwrap(),
                )
            })
            .collect();
        drop_rebuild_indexes(&tx).await.unwrap();
        let dropped: Vec<(String, String)> = tx
            .query_all(&fetch())
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    r.try_get("", "name").unwrap(),
                    r.try_get("", "sql").unwrap(),
                )
            })
            .collect();
        assert_eq!(before.len() - dropped.len(), 20);
        recreate_rebuild_indexes(&tx).await.unwrap();
        let after: Vec<(String, String)> = tx
            .query_all(&fetch())
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    r.try_get("", "name").unwrap(),
                    r.try_get("", "sql").unwrap(),
                )
            })
            .collect();
        assert_eq!(before, after);
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }
}
