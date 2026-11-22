#![cfg(all(feature = "postgres", not(target_arch = "wasm32")))]

use std::collections::BTreeMap;
use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait, Database,
        sea_query::{
            Alias, ColumnDef, Cond, Expr, ExprTrait, Func, Index, JoinType, Order,
            PostgresQueryBuilder, Query, Table,
        },
    },
};

const CHILDREN: usize = 64;
const LARGE_SNAPSHOT: usize = 64 * 1024;

#[test]
fn postgres_external_alter_renders_only_the_snapshot_storage_clause() {
    let statement = Table::alter()
        .table(Alias::new("weft_item_shard_checkpoint"))
        .modify_column(
            ColumnDef::new(Alias::new("snapshot"))
                .extra("ALTER COLUMN \"snapshot\" SET STORAGE EXTERNAL"),
        )
        .to_owned();
    assert_eq!(
        statement.to_string(PostgresQueryBuilder),
        "ALTER TABLE \"weft_item_shard_checkpoint\" ALTER COLUMN \"snapshot\" SET STORAGE EXTERNAL"
    );
}

async fn tables(db: &impl ConnectionTrait) -> Vec<String> {
    let query = Query::select()
        .column(Alias::new("table_name"))
        .from((Alias::new("information_schema"), Alias::new("tables")))
        .and_where(
            Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
        )
        .order_by(Alias::new("table_name"), Order::Asc)
        .to_owned();
    db.query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get("", "table_name").unwrap())
        .collect()
}

async fn fresh_url() -> String {
    let url =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("fresh isolated PostgreSQL URL required");
    assert!(url.starts_with("postgres"));
    let db = Database::connect(&url).await.unwrap();
    assert!(
        tables(&db).await.is_empty(),
        "each exact test needs its own empty database"
    );
    db.close().await.unwrap();
    url
}

async fn storage(db: &impl ConnectionTrait, table: &str) -> BTreeMap<String, String> {
    let query = Query::select()
        .column(Alias::new("attname"))
        .expr_as(
            Expr::col(Alias::new("attstorage")).cast_as(Alias::new("text")),
            Alias::new("storage"),
        )
        .from((Alias::new("pg_catalog"), Alias::new("pg_attribute")))
        .and_where(
            Expr::col(Alias::new("attrelid")).eq(Func::cust(Alias::new("to_regclass")).arg(table)),
        )
        .and_where(Expr::col(Alias::new("attnum")).gt(0))
        .and_where(Expr::col(Alias::new("attisdropped")).eq(false))
        .to_owned();
    db.query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "attname").unwrap(),
                row.try_get("", "storage").unwrap(),
            )
        })
        .collect()
}

async fn assert_only_snapshot_external(db: &impl ConnectionTrait) {
    let checkpoint_columns = storage(db, "weft_item_shard_checkpoint").await;
    assert_eq!(checkpoint_columns["snapshot"], "e");
    assert_eq!(
        checkpoint_columns
            .values()
            .filter(|mode| mode.as_str() == "e")
            .count(),
        1
    );
    let shard_columns = storage(db, "weft_item_shard").await;
    assert_eq!(shard_columns["heads"], "x");
    assert_eq!(shard_columns["snapshot_hash"], "x");
    assert_eq!(
        shard_columns
            .values()
            .filter(|mode| mode.as_str() == "e")
            .count(),
        0
    );
    assert_eq!(storage(db, "weft_item_fragment_chunk").await["raw"], "x");
    assert_eq!(storage(db, "weft_item_body_state").await["checkpoint"], "x");
    assert_eq!(storage(db, "weft_item_body_update").await["raw"], "x");
}

#[derive(Debug, PartialEq, Eq)]
struct StoredSnapshot {
    id: String,
    kind: String,
    bytes: Vec<u8>,
    hash: Vec<u8>,
    stored_size: i32,
    compression: Option<String>,
}

async fn snapshots(db: &impl ConnectionTrait, key: &ItemSpaceKey) -> Vec<StoredSnapshot> {
    let col = |table: &str, column: &str| Expr::col((Alias::new(table), Alias::new(column)));
    let query = Query::select()
        .column((Alias::new("s"), Alias::new("doc_id")))
        .column((Alias::new("s"), Alias::new("kind")))
        .column((Alias::new("c"), Alias::new("snapshot")))
        .column((Alias::new("s"), Alias::new("snapshot_hash")))
        .column((Alias::new("s"), Alias::new("snapshot_bytes")))
        .expr_as(
            Func::cust(Alias::new("pg_column_size")).arg(col("c", "snapshot")),
            Alias::new("stored_size"),
        )
        .expr_as(
            Func::cust(Alias::new("pg_column_compression")).arg(col("c", "snapshot")),
            Alias::new("compression"),
        )
        .from_as(Alias::new("weft_item_shard"), Alias::new("s"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_shard_checkpoint"),
            Alias::new("c"),
            Cond::all()
                .add(col("c", "app_id").eq(col("s", "app_id")))
                .add(col("c", "workspace_id").eq(col("s", "workspace_id")))
                .add(col("c", "doc_id").eq(col("s", "doc_id"))),
        )
        .and_where(col("s", "app_id").eq(key.app_id.clone()))
        .and_where(col("s", "workspace_id").eq(key.workspace_id.clone()))
        .order_by((Alias::new("s"), Alias::new("doc_id")), Order::Asc)
        .to_owned();
    db.query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            let bytes: Vec<u8> = row.try_get("", "snapshot").unwrap();
            let hash: Vec<u8> = row.try_get("", "snapshot_hash").unwrap();
            let encoded: i32 = row.try_get("", "snapshot_bytes").unwrap();
            assert_eq!(usize::try_from(encoded).unwrap(), bytes.len());
            assert_eq!(blake3::hash(&bytes).as_bytes().as_slice(), hash);
            StoredSnapshot {
                id: row.try_get("", "doc_id").unwrap(),
                kind: row.try_get("", "kind").unwrap(),
                bytes,
                hash,
                stored_size: row.try_get("", "stored_size").unwrap(),
                compression: row.try_get("", "compression").unwrap(),
            }
        })
        .collect()
}

fn assert_large_uncompressed(rows: &[StoredSnapshot]) {
    for kind in ["items", "entries"] {
        assert!(
            rows.iter()
                .any(|row| row.kind == kind && row.bytes.len() >= LARGE_SNAPSHOT)
        );
    }
    for row in rows {
        assert!(row.compression.is_none());
        if row.bytes.len() >= LARGE_SNAPSHOT {
            assert_eq!(usize::try_from(row.stored_size).unwrap(), row.bytes.len());
        }
    }
}

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "snapshot-storage-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn payload(kind: &str, index: usize) -> ItemProperties {
    // Fixed bounded data with distinct content: real Item/Entry changes create the checkpoints.
    let value: String = (0..128)
        .map(|block| {
            blake3::hash(format!("snapshot-{kind}-{index}-{block}").as_bytes())
                .to_hex()
                .to_string()
        })
        .collect();
    assert_eq!(value.len(), 8192);
    BTreeMap::from([("payload".into(), serde_json::Value::String(value))])
}

fn folder(temp: &str, properties: ItemProperties) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: temp.into(),
        properties,
        file: None,
    }
}

async fn public_read(store: &Store, key: &ItemSpaceKey, root: &str) -> (Vec<Item>, Vec<ItemEntry>) {
    let mut items = vec![store.item_get(key, root).await.unwrap().unwrap()];
    let mut entries = Vec::new();
    let mut after = String::new();
    for _ in 0..=CHILDREN {
        let page = store
            .item_children(key, Some(root), &after, 17)
            .await
            .unwrap();
        assert!(page.entries.len() <= 17);
        for row in &page.entries {
            let item = store.item_get(key, &row.item.id).await.unwrap().unwrap();
            assert_eq!(item.summary, row.item);
            items.push(item);
        }
        entries.extend(page.entries);
        assert!(entries.len() <= CHILDREN);
        if !page.has_more {
            assert_eq!(entries.len(), CHILDREN);
            return (items, entries);
        }
        assert_ne!(after, page.through);
        after = page.through;
    }
    panic!("bounded full listing did not finish");
}

#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_new_snapshots_external_full_bytes_reopen_and_cold_update() {
    let url = fresh_url().await;
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    assert_only_snapshot_external(store.connection()).await;
    let key = key();
    let mut mutations = vec![folder("root", Default::default())];
    for index in 0..CHILDREN {
        let name = format!("child-{index}");
        mutations.push(folder(&name, payload("item", index)));
        mutations.push(ItemMutation::Link {
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            temp_id: name.clone(),
            parent: ItemRef::Temp("root".into()),
            child: ItemRef::Temp(name.clone()),
            name,
            properties: payload("entry", index),
            order: ItemOrderTarget::End,
        });
    }
    let made = store
        .item_mutate(&key, "large-checkpoints", None, &mutations)
        .await
        .unwrap();
    assert_eq!(
        (
            made.state.item_count,
            made.state.edge_count,
            made.state.pending
        ),
        (65, 64, 0)
    );
    let root = &made.created_items["root"];
    let original = public_read(&store, &key, root).await;
    for index in 0..CHILDREN {
        let name = format!("child-{index}");
        let item = original
            .0
            .iter()
            .find(|item| item.summary.id == made.created_items[&name])
            .unwrap();
        assert_eq!(item.properties, payload("item", index));
        assert_eq!(item.summary.title, name);
        let edge = original
            .1
            .iter()
            .find_map(|row| {
                row.edge
                    .as_ref()
                    .filter(|edge| edge.id == made.created_edges[&name])
            })
            .unwrap();
        assert_eq!(edge.properties, payload("entry", index));
        assert_eq!(edge.name, name);
    }
    store.item_checkpoint(&key).await.unwrap();
    let before = snapshots(store.connection(), &key).await;
    assert_large_uncompressed(&before);
    store.close().await.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    assert_only_snapshot_external(reopened.connection()).await;
    assert_eq!(snapshots(reopened.connection(), &key).await, before);
    assert_eq!(public_read(&reopened, &key, root).await, original);
    assert_eq!(reopened.item_cache_stats().resident_docs, 0);
    let changed = reopened
        .item_mutate(
            &key,
            "cold-update",
            None,
            &[
                ItemMutation::SetTitle {
                    item: ItemRef::Id(made.created_items["child-0"].clone()),
                    title: "after-reopen".into(),
                },
                ItemMutation::SetEdgeName {
                    edge_id: made.created_edges["child-0"].clone(),
                    name: "after-reopen".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            changed.state.item_count,
            changed.state.edge_count,
            changed.state.pending
        ),
        (65, 64, 0)
    );
    assert!(reopened.item_cache_stats().imports >= 2);
    let updated = public_read(&reopened, &key, root).await;
    assert_eq!(
        updated
            .0
            .iter()
            .find(|item| item.summary.id == made.created_items["child-0"])
            .unwrap()
            .summary
            .title,
        "after-reopen"
    );
    assert_eq!(
        updated
            .1
            .iter()
            .find_map(|row| row
                .edge
                .as_ref()
                .filter(|edge| edge.id == made.created_edges["child-0"]))
            .unwrap()
            .name,
        "after-reopen"
    );
    reopened.item_checkpoint(&key).await.unwrap();
    let after = snapshots(reopened.connection(), &key).await;
    assert_large_uncompressed(&after);
    reopened.close().await.unwrap();
    let again = Store::open_existing(&url).await.unwrap();
    assert_eq!(snapshots(again.connection(), &key).await, after);
    assert_eq!(public_read(&again, &key, root).await, updated);
    again.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_current_layout_keeps_storage_and_old_layout_is_rejected() {
    let url = fresh_url().await;
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let key = key();
    let made = store
        .item_mutate(
            &key,
            "current-layout",
            None,
            &[folder("root", Default::default())],
        )
        .await
        .unwrap();
    let original = store
        .item_get(&key, &made.created_items["root"])
        .await
        .unwrap()
        .unwrap();
    store.item_checkpoint(&key).await.unwrap();
    let before = snapshots(store.connection(), &key).await;
    // Model an existing current-version deployment's physical policy without rewriting rows.
    let extended = Table::alter()
        .table(Alias::new("weft_item_shard_checkpoint"))
        .modify_column(
            ColumnDef::new(Alias::new("snapshot"))
                .extra("ALTER COLUMN \"snapshot\" SET STORAGE EXTENDED"),
        )
        .to_owned();
    store.connection().execute(&extended).await.unwrap();
    let existing_modes = storage(store.connection(), "weft_item_shard_checkpoint").await;
    assert_eq!(existing_modes["snapshot"], "x");
    store.close().await.unwrap();
    for migrate in [false, true] {
        if migrate {
            Store::migrate(&url).await.unwrap();
        }
        let reopened = Store::open_existing(&url).await.unwrap();
        assert_eq!(
            storage(reopened.connection(), "weft_item_shard_checkpoint").await,
            existing_modes
        );
        assert_eq!(snapshots(reopened.connection(), &key).await, before);
        assert_eq!(
            reopened
                .item_get(&key, &made.created_items["root"])
                .await
                .unwrap()
                .unwrap(),
            original
        );
        reopened.close().await.unwrap();
    }
    let db = Database::connect(&url).await.unwrap();
    for version in [1, 7, 10, 15, 16] {
        let old = Query::update()
            .table(Alias::new("weft_item_space"))
            .value(Alias::new("schema_version"), version)
            .to_owned();
        db.execute(&old).await.unwrap();
        assert!(matches!(
            Store::open_existing(&url).await,
            Err(StoreError::Schema)
        ));
        assert!(matches!(
            Store::migrate(&url).await,
            Err(StoreError::Schema)
        ));
        assert_eq!(
            storage(&db, "weft_item_shard_checkpoint").await,
            existing_modes
        );
        assert_eq!(snapshots(&db, &key).await, before);
        let query = Query::select()
            .column(Alias::new("schema_version"))
            .from(Alias::new("weft_item_space"))
            .to_owned();
        let rows = db.query_all(&query).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].try_get::<i32>("", "schema_version").unwrap(),
            version
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_bootstrap_ddl_failure_rolls_back_new_external_table() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    let blocker = Table::create()
        .table(Alias::new("s18_schema_blocker"))
        .col(ColumnDef::new(Alias::new("id")).integer())
        .to_owned();
    db.execute(&blocker).await.unwrap();
    let index = Index::create()
        .name("weft_item_sequence")
        .table(Alias::new("s18_schema_blocker"))
        .col(Alias::new("id"))
        .to_owned();
    db.execute(&index).await.unwrap();
    // The real bootstrap creates all Item tables and applies EXTERNAL before this index collision.
    assert!(matches!(
        Store::migrate(&url).await,
        Err(StoreError::Database(_))
    ));
    assert_eq!(tables(&db).await, ["s18_schema_blocker"]);
    assert!(storage(&db, "weft_item_shard_checkpoint").await.is_empty());
    db.execute(
        &Table::drop()
            .table(Alias::new("s18_schema_blocker"))
            .to_owned(),
    )
    .await
    .unwrap();
    db.close().await.unwrap();
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    assert_only_snapshot_external(store.connection()).await;
    store.close().await.unwrap();
}
