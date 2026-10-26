#![cfg(not(target_arch = "wasm32"))]

mod item_support;

use serde_json::json;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn assert_index_rows(
    store: &Store,
    key: &ItemSpaceKey,
    owners: &[(&str, &str)],
    expected: usize,
) {
    for table in ["weft_item_type", "weft_item_property"] {
        for &(kind, id) in owners {
            let query = Query::select()
                .column(Alias::new("owner_id"))
                .from(Alias::new(table))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
                .and_where(Expr::col(Alias::new("owner_kind")).eq(kind))
                .and_where(Expr::col(Alias::new("owner_id")).eq(id))
                .to_owned();
            let rows = store.connection().query_all(&query).await.unwrap();
            assert_eq!(rows.len(), expected, "{table} rows for {kind}");
        }
    }
}

#[tokio::test]
async fn clearing_last_metadata_values_removes_item_and_edge_indexes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "metadata-projection-test".into(),
        workspace_id: "clear-last-values".into(),
    };
    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                ItemMutation::Create {
                    temp_id: "parent".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "parent".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "item".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["test:indexed".into()],
                    title: "item".into(),
                    properties: ItemProperties::from([("flag".into(), json!(true))]),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("parent".into()),
                    child: ItemRef::Temp("item".into()),
                    relation: "test:link".into(),
                    types: vec!["test:indexed".into()],
                    name: "edge".into(),
                    properties: ItemProperties::from([("flag".into(), json!(true))]),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let item_id = &created.created_items["item"];
    let edge_id = &created.created_edges["edge"];
    let owners = [("item", item_id.as_str()), ("edge", edge_id.as_str())];
    item_support::forward(&store, &remote, &key).await;
    for current in [&store, &remote] {
        assert_index_rows(current, &key, &owners, 1).await;
    }

    // Empty incoming metadata must still replace every existing index row.
    store
        .item_mutate(
            &key,
            "clear",
            None,
            &[
                ItemMutation::RemoveType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "test:indexed".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "flag".into(),
                    value: None,
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: edge_id.clone(),
                    type_id: "test:indexed".into(),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge_id.clone(),
                    mutations: vec![ItemPropertyMutation::MapDelete {
                        path: vec![],
                        key: "flag".into(),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    item_support::forward(&store, &remote, &key).await;
    for current in [&store, &remote] {
        assert_index_rows(current, &key, &owners, 0).await;
        current.item_rebuild(&key).await.unwrap();
        assert_index_rows(current, &key, &owners, 0).await;
    }
    remote.close().await.unwrap();
    store.close().await.unwrap();
}
