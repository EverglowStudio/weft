#![cfg(not(target_arch = "wasm32"))]

use sea_orm::{ConnectionTrait, DbBackend, Statement};
use weft_storage::{
    Store,
    items::{
        ItemContentKind, ItemError, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef,
        ItemSpaceKey,
        publication::{publication_edges_between, publication_edges_from, publication_edges_to},
    },
};

fn create_item(temp_id: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::Metadata,
        types: vec!["test:node".into()],
        title: temp_id.into(),
        properties: ItemProperties::new(),
        file: None,
    }
}

fn link_edge(temp_id: &str, relation: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp_id.into(),
        relation: relation.into(),
        parent,
        child,
        types: vec![],
        name: temp_id.into(),
        order: ItemOrderTarget::End,
        properties: ItemProperties::new(),
    }
}

#[tokio::test]
async fn publication_retained_edges_return_live_and_tombstoned_pages_via_endpoint_keys() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("retained.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: "retained-edges".into(),
    };

    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create_item("p1"),
                create_item("p2"),
                create_item("c1"),
                create_item("c2"),
                link_edge(
                    "e1",
                    "test:rel",
                    ItemRef::Temp("p1".into()),
                    ItemRef::Temp("c1".into()),
                ),
                link_edge(
                    "e2",
                    "test:rel",
                    ItemRef::Temp("p1".into()),
                    ItemRef::Temp("c2".into()),
                ),
                link_edge(
                    "e3",
                    "test:rel",
                    ItemRef::Temp("p2".into()),
                    ItemRef::Temp("c1".into()),
                ),
                link_edge(
                    "e4",
                    "test:other",
                    ItemRef::Temp("p1".into()),
                    ItemRef::Temp("c1".into()),
                ),
            ],
        )
        .await
        .unwrap();

    let p1 = created.created_items["p1"].clone();
    let p2 = created.created_items["p2"].clone();
    let c1 = created.created_items["c1"].clone();
    let e1 = created.created_edges["e1"].clone();
    let e2 = created.created_edges["e2"].clone();
    let e3 = created.created_edges["e3"].clone();

    // Tombstone e2 so we verify retained queries still return `alive = false` edges.
    store
        .item_mutate(
            &key,
            "unlink-e2",
            None,
            &[ItemMutation::Unlink {
                edge_id: e2.clone(),
            }],
        )
        .await
        .unwrap();

    let tx = store.item_query_snapshot().await.unwrap();

    // Outgoing edges from p1 include both live e1 and tombstoned e2 in ascending edge_id order.
    let mut expected_from_p1 = vec![e1.clone(), e2.clone()];
    expected_from_p1.sort();
    let from_p1 = publication_edges_from(&tx, &key, &p1, "test:rel", None, 10)
        .await
        .unwrap();
    let from_p1_ids: Vec<String> = from_p1.iter().map(|e| e.id.clone()).collect();
    assert_eq!(from_p1_ids, expected_from_p1);
    assert!(from_p1.iter().any(|e| e.id == e1 && e.alive && e.visible));
    assert!(from_p1.iter().any(|e| e.id == e2 && !e.alive && !e.visible));

    // Paginate outgoing edges using `after` cursor.
    let page1 = publication_edges_from(&tx, &key, &p1, "test:rel", None, 1)
        .await
        .unwrap();
    assert_eq!(page1.len(), 1);
    let page2 = publication_edges_from(&tx, &key, &p1, "test:rel", Some(&page1[0].id), 10)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(
        vec![page1[0].id.clone(), page2[0].id.clone()],
        expected_from_p1
    );

    // Incoming edges to c1 include e1 (from p1) and e3 (from p2), excluding test:other (e4).
    let mut expected_to_c1 = vec![e1.clone(), e3.clone()];
    expected_to_c1.sort();
    let to_c1 = publication_edges_to(&tx, &key, &c1, "test:rel", None, 10)
        .await
        .unwrap();
    let to_c1_ids: Vec<String> = to_c1.iter().map(|e| e.id.clone()).collect();
    assert_eq!(to_c1_ids, expected_to_c1);

    // Between p2 and c1 returns only e3.
    let between = publication_edges_between(&tx, &key, &p2, "test:rel", &c1, None, 10)
        .await
        .unwrap();
    assert_eq!(between.len(), 1);
    assert_eq!(between[0].id, e3);

    // Missing valid UUID endpoint returns empty without error; malformed UUIDs error even if the
    // other endpoint does not exist.
    let absent = uuid::Uuid::now_v7().to_string();
    assert!(
        publication_edges_from(&tx, &key, &absent, "test:rel", None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        publication_edges_to(&tx, &key, &absent, "test:rel", None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        publication_edges_from(&tx, &key, &absent, "test:rel", Some("not-a-uuid"), 10)
            .await
            .unwrap_err(),
        ItemError::InvalidKey
    );
    assert_eq!(
        publication_edges_between(&tx, &key, &absent, "test:rel", "not-a-uuid", None, 10)
            .await
            .unwrap_err(),
        ItemError::InvalidKey
    );
    // Validation must also reject malformed keys/UUIDs even when the space or relation is absent.
    let missing_space = ItemSpaceKey {
        app_id: "absent-app".into(),
        workspace_id: "absent-ws".into(),
    };
    assert_eq!(
        publication_edges_from(&tx, &missing_space, "not-a-uuid", "test:rel", None, 10)
            .await
            .unwrap_err(),
        ItemError::InvalidKey
    );
    assert_eq!(
        publication_edges_to(&tx, &key, "not-a-uuid", "test:uninterned", None, 10)
            .await
            .unwrap_err(),
        ItemError::InvalidKey
    );
    let invalid_space = ItemSpaceKey {
        app_id: String::new(),
        workspace_id: "ws".into(),
    };
    assert_eq!(
        publication_edges_from(&tx, &invalid_space, &p1, "test:rel", None, 10)
            .await
            .unwrap_err(),
        ItemError::InvalidKey
    );

    tx.rollback().await.unwrap();

    // Verify SQLite uses endpoint-key indexes rather than scanning `weft_item_edge_natural`.
    let plan_details = |sql: &str| {
        let store_conn = store.connection().clone();
        let sql = sql.to_owned();
        async move {
            let rows = store_conn
                .query_all_raw(Statement::from_string(
                    DbBackend::Sqlite,
                    format!("EXPLAIN QUERY PLAN {sql}"),
                ))
                .await
                .unwrap();
            rows.into_iter()
                .map(|row| row.try_get::<String>("", "detail").unwrap())
                .collect::<Vec<_>>()
                .join(" | ")
        }
    };

    let from_plan = plan_details(
        "WITH retained AS MATERIALIZED ( \
             SELECT local_id, edge_id FROM weft_item_edge \
             WHERE space_id = 1 AND relation_id = 1 AND alive = 1 AND parent_key = 1 \
         ) SELECT local_id, edge_id FROM retained WHERE edge_id > X'01' ORDER BY edge_id ASC LIMIT 1",
    )
    .await;
    assert!(
        from_plan.contains("COVERING INDEX weft_item_relation_children")
            || from_plan.contains("COVERING INDEX weft_item_children")
            || from_plan.contains("COVERING INDEX weft_mount_graph_id"),
        "expected covering parent_key composite index, got: {from_plan}"
    );
    assert!(
        !from_plan.contains("weft_item_edge_natural"),
        "must not scan weft_item_edge_natural: {from_plan}"
    );

    let to_plan = plan_details(
        "SELECT local_id, edge_id FROM weft_item_edge \
         WHERE space_id = 1 AND relation_id = 1 AND alive = 0 AND child_key = 1 AND edge_id > X'01' \
         ORDER BY edge_id ASC LIMIT 1",
    )
    .await;
    assert!(
        to_plan.contains("COVERING INDEX weft_item_parents"),
        "expected direct covering weft_item_parents index, got: {to_plan}"
    );
    assert!(
        !to_plan.contains("weft_item_edge_natural")
            && !to_plan.contains("MATERIALIZE")
            && !to_plan.contains("TEMP B-TREE"),
        "to-query must stream directly from weft_item_parents: {to_plan}"
    );

    let between_plan = plan_details(
        "SELECT local_id, edge_id FROM weft_item_edge \
         WHERE space_id = 1 AND relation_id = 1 AND alive = 1 AND parent_key = 1 AND child_key = 2 AND edge_id > X'01' \
         ORDER BY edge_id ASC LIMIT 1",
    )
    .await;
    assert!(
        between_plan.contains("COVERING INDEX weft_item_relation_children"),
        "expected direct covering weft_item_relation_children index for between-query, got: {between_plan}"
    );
    assert!(
        !between_plan.contains("weft_item_edge_natural")
            && !between_plan.contains("MATERIALIZE")
            && !between_plan.contains("TEMP B-TREE"),
        "between-query must stream directly from weft_item_relation_children: {between_plan}"
    );
}
