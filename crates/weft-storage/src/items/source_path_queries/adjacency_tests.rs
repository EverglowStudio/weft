//! Exercise the same adjacency and namespace SELECTs used by the Store on skewed data.
use super::*;
use crate::items::entities::{edge, item, space};
use sea_orm::{
    ActiveValue::NotSet, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, Set,
    TransactionTrait, sea_query::Table,
};
use std::{collections::BTreeMap, time::Instant};

async fn explain(tx: &DatabaseTransaction, select: SelectStatement) -> String {
    let backend = tx.get_database_backend();
    let explain = ExplainStatement::new().statement(select);
    let ((sql, values), column) = match backend {
        DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
        DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
        _ => unreachable!(),
    };
    let rows = tx
        .query_all_raw(Statement::from_sql_and_values(backend, sql, values.0))
        .await
        .unwrap();
    rows.iter()
        .map(|row| row.try_get::<String>("", column).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
}

fn link(parent: usize, child: usize, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: format!("{parent}-{child}-{relation}"),
        relation: relation.into(),
        parent: ItemRef::Temp(parent.to_string()),
        child: ItemRef::Temp(child.to_string()),
        name: String::new(),
        types: vec![],
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

async fn schema_rejection(store: &Store, key: &ItemSpaceKey) {
    let tx = store.connection.begin().await.unwrap();
    tx.execute(
        Query::update()
            .table(space::Entity)
            .value(space::Column::SchemaVersion, 17)
            .and_where(Expr::col(space::Column::AppId).eq(&key.app_id)),
    )
    .await
    .unwrap();
    assert!(matches!(
        crate::items::schema::validate_schema(&tx).await,
        Err(ItemError::Schema)
    ));
    tx.rollback().await.unwrap();
    for table in ["weft_item_edge", "weft_item_edge_history"] {
        for column in ["parent_key", "child_key"] {
            let tx = store.connection.begin().await.unwrap();
            tx.execute(
                Table::alter()
                    .table(Alias::new(table))
                    .rename_column(Alias::new(column), Alias::new("wrong_key")),
            )
            .await
            .unwrap();
            assert!(matches!(
                crate::items::schema::validate_schema(&tx).await,
                Err(ItemError::Schema)
            ));
            tx.rollback().await.unwrap();
        }
    }
}

// Local IDs can be reassigned by a rebuild. Hash all endpoint bindings after mapping
// through each actual local key, and require the cached public IDs to match as well.
async fn endpoint_digest(store: &Store, space_id: i64) -> String {
    let items: BTreeMap<_, _> = item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .all(&store.connection)
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.local_id, row.item_id))
        .collect();
    let mut edges = edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .all(&store.connection)
        .await
        .unwrap();
    edges.sort_by(|a, b| a.edge_id.cmp(&b.edge_id));
    let mut digest = blake3::Hasher::new();
    for edge in edges {
        assert_eq!(&items[&edge.parent_key], &edge.parent_id);
        assert_eq!(&items[&edge.child_key], &edge.child_id);
        for value in [edge.edge_id, edge.parent_id, edge.child_id] {
            digest.update(&value);
        }
    }
    digest.finalize().to_hex().to_string()
}

async fn contract(store: &Store, url: &str) {
    let key = ItemSpaceKey {
        app_id: "adjacency".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut mutations: Vec<_> = (0..384)
        .map(|index| ItemMutation::Create {
            temp_id: index.to_string(),
            title: index.to_string(),
            kind: ItemContentKind::Metadata,
            types: vec![],
            properties: Default::default(),
            file: None,
        })
        .collect();
    mutations.extend([
        link(0, 3, "namespace"),
        link(1, 3, "namespace"),
        link(0, 3, "member"),
        link(2, 3, "member"),
        link(5, 4, "bulk"),
    ]);
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let child = &made.created_items["3"];
    let mut expected: Vec<_> = (0..3)
        .map(|i| made.created_items[&i.to_string()].clone())
        .collect();
    expected.sort();
    let mut namespace_parents = vec![
        made.created_items["0"].clone(),
        made.created_items["1"].clone(),
    ];
    namespace_parents.sort();
    // Hidden parents, hidden children and unlinked parallel assertions keep their
    // stored local keys. Restoring them must reveal the original public identities.
    let hidden_parent = &made.created_items["1"];
    let removed_edge = &made.created_edges["2-3-member"];
    store
        .item_mutate(
            &key,
            "hide",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(hidden_parent.clone()),
                },
                ItemMutation::Unlink {
                    edge_id: removed_edge.clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_parent_ids(&key, child, None, None, 128)
            .await
            .unwrap(),
        [made.created_items["0"].clone()]
    );
    store
        .item_mutate(
            &key,
            "hide-child",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(child.clone()),
            }],
        )
        .await
        .unwrap();
    assert!(
        store
            .item_parent_ids(&key, child, None, None, 128)
            .await
            .unwrap()
            .is_empty()
    );
    store
        .item_mutate(
            &key,
            "restore",
            None,
            &[
                ItemMutation::Restore {
                    item: ItemRef::Id(hidden_parent.clone()),
                },
                ItemMutation::Restore {
                    item: ItemRef::Id(child.clone()),
                },
                ItemMutation::RestoreEdge {
                    edge_id: removed_edge.clone(),
                },
            ],
        )
        .await
        .unwrap();
    let space_id = physical_keys::find_space(&store.connection, &key)
        .await
        .unwrap()
        .unwrap();
    schema_rejection(store, &key).await;
    let fingerprint = endpoint_digest(store, space_id).await;
    let fast = store.item_rebuild(&key).await.unwrap();
    assert_eq!(fingerprint, endpoint_digest(store, space_id).await);
    let genesis = store.item_rebuild_from_genesis(&key).await.unwrap();
    assert_eq!(fast.applied_version, genesis.applied_version);
    assert_eq!(
        (fast.item_count, fast.edge_count),
        (genesis.item_count, genesis.edge_count)
    );
    assert_eq!(fingerprint, endpoint_digest(store, space_id).await);
    Store::check_offline(&store.connection).await.unwrap();

    // Model a large unrelated relation in a disposable projection, without including
    // CRDT allocation and replay in the query measurement. Reuse real endpoint keys.
    let tx = store.connection.begin().await.unwrap();
    let template = edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(
            edge::Column::EdgeId
                .eq(physical_keys::uuid_bytes(&made.created_edges["5-4-bulk"]).unwrap()),
        )
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    let mut items = item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .all(&tx)
        .await
        .unwrap();
    let unrelated: std::collections::BTreeSet<_> = (6..384)
        .map(|n| physical_keys::uuid_bytes(&made.created_items[&n.to_string()]).unwrap())
        .collect();
    items.retain(|row| unrelated.contains(&row.item_id));
    items.sort_by_key(|row| row.local_id);
    for base in (0..50_000).step_by(250) {
        let rows = (base..base + 250).map(|n| {
            let parent = &items[n % items.len()];
            let child = &items[(n / items.len() + n) % items.len()];
            let mut row = template.clone().into_active_model();
            row.local_id = NotSet;
            row.edge_id = Set(uuid::Uuid::now_v7().as_bytes().to_vec());
            row.parent_key = Set(parent.local_id);
            row.parent_id = Set(parent.item_id.clone());
            row.child_key = Set(child.local_id);
            row.child_id = Set(child.item_id.clone());
            row
        });
        edge::Entity::insert_many(rows)
            .exec_without_returning(&tx)
            .await
            .unwrap();
    }
    for table in ["weft_item_edge", "weft_item", "weft_item_name"] {
        tx.execute_unprepared(&format!("ANALYZE {table}"))
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let relation = namespace_relation(&tx, &input, &key, "namespace")
        .await
        .unwrap();
    let namespace =
        witnesses::namespace_ids(&input, &key, &super::plan_tests::request(), relation).unwrap();
    assert_eq!(tx.query_all(&namespace).await.unwrap().len(), 1);
    let namespace_plan = explain(&tx, namespace).await;
    let forward = queries::select_query(
        &input,
        &key,
        &ItemQueryScope::Children {
            parent: made.created_items["0"].clone(),
            relation: "namespace".into(),
        },
        1,
    )
    .unwrap();
    let forward_plan = explain(&tx, forward).await;
    let all_plan = explain(
        &tx,
        queries::parent_ids_query(&input, &key, child, None, None, 128).unwrap(),
    )
    .await;
    let single_plan = explain(
        &tx,
        queries::parent_ids_query(&input, &key, child, Some("namespace"), None, 128).unwrap(),
    )
    .await;
    eprintln!(
        "backend={:?}\nforward:\n{forward_plan}\nreverse:\n{all_plan}\nreverse relation:\n{single_plan}\nnamespace:\n{namespace_plan}",
        tx.get_database_backend()
    );
    assert!(
        namespace_plan.contains("weft_item_relation_children")
            && !namespace_plan.contains("weft_item_parents"),
        "{namespace_plan}"
    );
    assert!(
        forward_plan.contains("weft_item_children"),
        "{forward_plan}"
    );
    for plan in [&all_plan, &single_plan] {
        assert!(plan.contains("weft_item_parents"), "{plan}");
    }
    match tx.get_database_backend() {
        DbBackend::Sqlite => {
            assert!(
                namespace_plan.contains("space_id=? AND relation_id=? AND alive=?"),
                "{namespace_plan}"
            );
            assert!(
                all_plan.contains("space_id=? AND child_key=? AND alive=?"),
                "{all_plan}"
            );
            assert!(
                single_plan.contains("space_id=? AND child_key=? AND alive=? AND relation_id=?"),
                "{single_plan}"
            );
            assert!(
                forward_plan.contains("space_id=? AND parent_key=? AND relation_id=?"),
                "{forward_plan}"
            );
        }
        DbBackend::Postgres => {
            for (plan, endpoint) in [
                (&namespace_plan, "relation_id"),
                (&forward_plan, "parent_key"),
                (&all_plan, "child_key"),
                (&single_plan, "child_key"),
            ] {
                assert!(
                    plan.lines().any(|line| line.contains("Index Cond:")
                        && line.contains("space_id")
                        && line.contains(endpoint)
                        && line.contains("alive")),
                    "{plan}"
                );
            }
        }
        _ => unreachable!(),
    }
    tx.rollback().await.unwrap();
    for new_connection in [false, true] {
        let mut times = Vec::new();
        for _ in 0..if new_connection { 20 } else { 40 } {
            // Reopen outside the timed query. OS pages and PG shared buffers stay warm.
            let fresh = if new_connection {
                Some(Store::open_existing(url).await.unwrap())
            } else {
                None
            };
            let reader = fresh.as_ref().unwrap_or(store);
            let started = Instant::now();
            let parents = reader
                .item_parent_ids(&key, child, None, None, 128)
                .await
                .unwrap();
            times.push(started.elapsed());
            assert_eq!(parents, expected);
            if let Some(fresh) = fresh {
                fresh.close().await.unwrap()
            }
        }
        times.sort();
        let p95 = times[times.len() * 95 / 100 - 1];
        eprintln!(
            "reverse parent IDs: backend={:?} edges=50005 fresh_connection={new_connection} samples={} p95_us={}",
            store.connection.get_database_backend(),
            times.len(),
            p95.as_micros()
        );
        assert!(p95 < std::time::Duration::from_millis(10), "{p95:?}");
    }
    assert_eq!(
        store
            .item_parent_ids(&key, child, None, Some(&expected[0]), 1)
            .await
            .unwrap(),
        expected[1..2]
    );
    assert_eq!(
        store
            .item_parent_ids(&key, child, Some("namespace"), None, 128)
            .await
            .unwrap(),
        namespace_parents
    );
}

#[tokio::test]
async fn sqlite_skewed_adjacency_contract() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("adjacency.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    contract(&store, &url).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_skewed_adjacency_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    contract(&store, &url).await;
    store.close().await.unwrap();
}
