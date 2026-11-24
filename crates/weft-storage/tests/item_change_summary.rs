#![cfg(not(target_arch = "wasm32"))]
mod item_support;

use serde_json::json;
use weft_storage::{Store, items::*};

fn create(id: &str, file: Option<ItemFile>) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: if file.is_some() {
            ItemContentKind::File
        } else {
            ItemContentKind::Metadata
        },
        types: vec![],
        title: id.into(),
        properties: Default::default(),
        file,
    }
}

async fn version(store: &Store, key: &ItemSpaceKey) -> ItemReadVersion {
    (&store.item_state(key).await.unwrap()).into()
}

#[tokio::test]
async fn local_and_synced_summaries_cover_owners_nested_properties_and_old_and_new_relations() {
    let dir = tempfile::tempdir().unwrap();
    let url = |name: &str| format!("sqlite://{}?mode=rwc", dir.path().join(name).display());
    let left = Store::open(&url("left")).await.unwrap();
    let right = Store::open(&url("right")).await.unwrap();
    synced_summary_contract(left, right).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_and_sqlite_project_the_same_checked_change_summary() {
    let dir = tempfile::tempdir().unwrap();
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let left = Store::open_existing(&url).await.unwrap();
    let replica = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("replica.db").display()
    );
    let right = Store::open(&replica).await.unwrap();
    synced_summary_contract(left, right).await;
}

async fn synced_summary_contract(left: Store, right: Store) {
    let key = ItemSpaceKey {
        app_id: "change-summary".into(),
        workspace_id: "local-and-remote".into(),
    };
    let old_file = ItemFile {
        hash: "12".repeat(32),
        size: 9,
        media_type: "application/octet-stream".into(),
    };
    let base = left
        .item_mutate(
            &key,
            "base",
            None,
            &[
                create("parent", None),
                create("other", None),
                create("file", Some(old_file.clone())),
            ],
        )
        .await
        .unwrap();
    item_support::forward(&left, &right, &key).await;
    let a = version(&left, &key).await;
    let b = version(&right, &key).await;
    let file = &base.created_items["file"];
    let parent = &base.created_items["parent"];
    let other = &base.created_items["other"];
    let linked = left
        .item_mutate(
            &key,
            "link",
            None,
            &[ItemMutation::Link {
                temp_id: "link".into(),
                parent: ItemRef::Id(parent.clone()),
                child: ItemRef::Id(file.clone()),
                relation: "summary:file".into(),
                name: String::new(),
                types: vec![],
                order: ItemOrderTarget::End,
                properties: Default::default(),
            }],
        )
        .await
        .unwrap();
    left.item_mutate(
        &key,
        "edit",
        None,
        &[
            ItemMutation::MoveEdge {
                edge_id: linked.created_edges["link"].clone(),
                parent: ItemRef::Id(other.clone()),
                order: ItemOrderTarget::End,
            },
            ItemMutation::SetTitle {
                item: ItemRef::Id(parent.clone()),
                title: "renamed".into(),
            },
            ItemMutation::SetProperty {
                item: ItemRef::Id(parent.clone()),
                key: "summary:nested".into(),
                value: Some(json!({"one":{"two":3}})),
            },
            ItemMutation::SetFile {
                item: ItemRef::Id(file.clone()),
                file: ItemFile {
                    hash: "34".repeat(32),
                    size: 10,
                    ..old_file
                },
            },
        ],
    )
    .await
    .unwrap();
    item_support::forward(&left, &right, &key).await;
    for (store, from) in [(&left, a), (&right, b)] {
        let expected = version(store, &key).await;
        let ItemChangeDelta::Summary(delta) = store
            .item_change_summary(&key, &from, &expected)
            .await
            .unwrap()
        else {
            panic!("expected a bounded summary")
        };
        assert_eq!(delta.title_item_ids, [parent.clone()].into());
        assert!(delta.untyped_titles);
        assert!(delta.files_changed);
        assert_eq!(delta.file_item_ids, [file.clone()].into());
        assert!(delta.existing_edges_changed);
        assert_eq!(
            delta.edge_endpoint_ids,
            [parent.clone(), other.clone(), file.clone()].into()
        );
        assert_eq!(delta.relations, ["summary:file".to_owned()].into());
        assert!(delta.property_paths.contains(&vec![
            "summary:nested".to_owned(),
            "one".into(),
            "two".into()
        ]));
        assert!(
            store
                .item_incident_relations_checked(
                    &key,
                    &expected,
                    std::slice::from_ref(file),
                    &["summary:file".into()]
                )
                .await
                .unwrap()
        );
        assert!(
            store
                .item_incident_relations_checked(
                    &key,
                    &expected,
                    std::slice::from_ref(other),
                    &["summary:file".into()]
                )
                .await
                .unwrap()
        );
        assert!(
            !store
                .item_incident_relations_checked(
                    &key,
                    &expected,
                    std::slice::from_ref(parent),
                    &["summary:file".into()]
                )
                .await
                .unwrap()
        );
        for (endpoint, is_child) in [(file, true), (other, false)] {
            let found = store
                .item_relations_checked(
                    &key,
                    &expected,
                    std::slice::from_ref(endpoint),
                    &["summary:file".into()],
                    Some(ItemRelationDirection::Incoming),
                )
                .await
                .unwrap();
            assert_eq!(found, is_child);
        }
        assert_eq!(
            store
                .item_change_summary(&key, &expected, &expected)
                .await
                .unwrap(),
            ItemChangeDelta::Unchanged
        );
        assert_eq!(
            store.item_change_summary(&key, &from, &from).await,
            Err(ItemError::StaleVersion)
        );
        assert_eq!(
            store
                .item_incident_relations_checked(&key, &from, &[], &[])
                .await,
            Err(ItemError::StaleVersion)
        );
        let previous_epoch = ItemReadVersion {
            epoch: uuid::Uuid::now_v7().to_string(),
            change_head: 0,
        };
        assert_eq!(
            store
                .item_change_summary(&key, &previous_epoch, &expected)
                .await
                .unwrap(),
            ItemChangeDelta::EpochChanged
        );
    }
    let before = version(&left, &key).await;
    left.item_mutate(
        &key,
        "schema",
        None,
        &[item_support::indexed_property("summary:nested")],
    )
    .await
    .unwrap();
    assert!(
        matches!(left.item_change_summary(&key,&before,&version(&left,&key).await).await.unwrap(),ItemChangeDelta::Summary(s) if s.definitions_changed)
    );
    let before = version(&left, &key).await;
    let bulk = (0..=MAX_CHANGE_SUMMARY_IDS)
        .map(|i| create(&format!("bulk-{i}"), None))
        .collect::<Vec<_>>();
    left.item_mutate(&key, "bulk", None, &bulk).await.unwrap();
    assert_eq!(
        left.item_change_summary(&key, &before, &version(&left, &key).await)
            .await
            .unwrap(),
        ItemChangeDelta::Overflow
    );
    left.close().await.unwrap();
    right.close().await.unwrap();
}
