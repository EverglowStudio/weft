//! Local identities are private to one Store; UUIDs remain the public contract.
use super::*;
use item_support::physical;

async fn local_keys(store: &Store, key: &ItemSpaceKey, item: &str, edge: &str) -> [i64; 2] {
    let mut keys = [0; 2];
    for (index, (kind, id)) in [("item", item), ("edge", edge)].into_iter().enumerate() {
        let query = Query::select()
            .expr_as(physical::owner_key(key, kind, id), Alias::new("local_id"))
            .to_owned();
        keys[index] = store
            .connection()
            .query_one(&query)
            .await
            .unwrap()
            .unwrap()
            .try_get("", "local_id")
            .unwrap();
        assert!(keys[index] > 0);
    }
    keys
}

fn children(item: &str) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::Children {
            parent: item.into(),
            relation: "test:loop".into(),
        },
        predicate: ItemPredicate::default(),
        order: vec![],
    }
}

async fn isolated_owners(
    store: &Store,
    key: &ItemSpaceKey,
    item: &str,
    edge: &str,
    values: [i64; 2],
) {
    for (index, (kind, id)) in [("item", item), ("edge", edge)].into_iter().enumerate() {
        assert_index_rows(store, key, &[(kind, id)], [1, 1, 3]).await;
        for (table, field, expected) in [
            (
                "weft_item_presence",
                "property_name",
                format!("{kind}_only"),
            ),
            (
                "weft_item_reference",
                "property_name",
                format!("{kind}_ref"),
            ),
            ("weft_item_type", "type_id", format!("test:{kind}")),
        ] {
            let query = Query::select()
                .expr_as(physical::column(table, "owner_id"), Alias::new("public_id"))
                .from(Alias::new(table))
                .and_where(physical::scope(key))
                .and_where(physical::owner(key, kind, id))
                .and_where(physical::column(table, field).eq(expected))
                .to_owned();
            let rows = store.connection().query_all(&query).await.unwrap();
            assert_eq!(rows.len(), 1, "{table}: {kind}");
            assert_eq!(
                rows[0].try_get::<Vec<u8>>("", "public_id").unwrap(),
                physical::uuid(id)
            );
        }
        let time = Query::select()
            .column(Alias::new("time_key"))
            .from(Alias::new("weft_item_time"))
            .and_where(physical::scope(key))
            .and_where(physical::owner(key, kind, id))
            .to_owned();
        let rows = store.connection().query_all(&time).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].try_get::<i64>("", "time_key").unwrap(),
            values[index]
        );
        for value in values {
            let filter = ItemFilter {
                types: vec![format!("test:{kind}")],
                properties: vec![ItemPropertyFilter {
                    path: vec!["when".into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::Integer(value),
                }],
            };
            let query = if kind == "item" {
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: filter.into(),
                    order: vec![],
                }
            } else {
                ItemQuery {
                    predicate: ItemPredicate::ScopeEdge {
                        predicate: filter.into(),
                    },
                    ..children(item)
                }
            };
            let page = store.item_query(key, &query, "", 2).await.unwrap();
            assert!(!page.has_more);
            let actual: Vec<_> = page
                .entries
                .into_iter()
                .map(|entry| {
                    if kind == "item" {
                        entry.item.id
                    } else {
                        entry.edge.unwrap().id
                    }
                })
                .collect();
            assert_eq!(
                actual,
                if value == values[index] {
                    vec![id.to_owned()]
                } else {
                    vec![]
                }
            );
        }
    }
}

async fn owner_key_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "owner-key-contract".into(),
        workspace_id: "overlap".into(),
    };
    // The first Item and first Edge have independent allocators. No SQL key
    // injection or assumption about UUID generation order is involved.
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                metadata_item(
                    "item",
                    vec!["test:item".into()],
                    ItemProperties::from([
                        ("when".into(), json!(11)),
                        ("item_only".into(), json!(true)),
                    ]),
                ),
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("item".into()),
                    child: ItemRef::Temp("item".into()),
                    relation: "test:loop".into(),
                    types: vec!["test:edge".into()],
                    name: "edge".into(),
                    properties: ItemProperties::from([
                        ("when".into(), json!(22)),
                        ("edge_only".into(), json!(true)),
                    ]),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let item = &made.created_items["item"];
    let edge = &made.created_edges["edge"];
    let keys = local_keys(&store, &key, item, edge).await;
    assert_eq!(
        keys[0], keys[1],
        "fresh fixture must exercise overlapping local keys"
    );
    let version = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .to_owned();
    assert_eq!(
        store
            .connection()
            .query_one(&version)
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "schema_version")
            .unwrap(),
        13
    );
    store
        .item_mutate(
            &key,
            "index",
            None,
            &[
                item_support::indexed_property("when"),
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item.clone()),
                    key: "item_ref".into(),
                    value: Some(json!(item)),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge.clone(),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "edge_ref".into(),
                        value: ItemPropertyValue::Json(json!(item)),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    isolated_owners(&store, &key, item, edge, [11, 22]).await;
    store
        .item_mutate(
            &key,
            "update",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item.clone()),
                    key: "when".into(),
                    value: Some(json!(31)),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge.clone(),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "when".into(),
                        value: ItemPropertyValue::Json(json!(42)),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(local_keys(&store, &key, item, edge).await, keys);
    isolated_owners(&store, &key, item, edge, [31, 42]).await;
    let expected_item = store.item_get(&key, item).await.unwrap().unwrap();
    let expected_entries = store
        .item_query(&key, &children(item), "", 2)
        .await
        .unwrap()
        .entries;
    assert_eq!(expected_entries.len(), 1);
    assert_eq!(expected_entries[0].edge.as_ref().unwrap().id, *edge);
    store
        .item_mutate(
            &key,
            "tombstones",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(item.clone()),
                },
                ItemMutation::Unlink {
                    edge_id: edge.clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(local_keys(&store, &key, item, edge).await, keys);
    let tombstone = store.item_get(&key, item).await.unwrap().unwrap();
    assert_eq!(tombstone.summary.id, *item);
    assert!(!tombstone.summary.alive);
    assert!(
        store
            .item_query(&key, &children(item), "", 2)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.close().await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    assert_eq!(local_keys(&store, &key, item, edge).await, keys);
    assert_eq!(store.item_get(&key, item).await.unwrap(), Some(tombstone));
    store
        .item_mutate(
            &key,
            "restore",
            None,
            &[
                ItemMutation::Restore {
                    item: ItemRef::Id(item.clone()),
                },
                ItemMutation::RestoreEdge {
                    edge_id: edge.clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(local_keys(&store, &key, item, edge).await, keys);
    isolated_owners(&store, &key, item, edge, [31, 42]).await;
    store.close().await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    assert_eq!(local_keys(&store, &key, item, edge).await, keys);
    assert_eq!(
        store.item_get(&key, item).await.unwrap(),
        Some(expected_item)
    );
    assert_eq!(
        store
            .item_query(&key, &children(item), "", 2)
            .await
            .unwrap()
            .entries,
        expected_entries
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_owner_keys_overlap_without_changing_public_identity() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("owners.db").display()
    );
    owner_key_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_owner_keys_overlap_without_changing_public_identity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    owner_key_contract(&url).await;
}
