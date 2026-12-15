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
        let page = store
            .item_change_summary_page_through_filtered(
                &key,
                &from,
                &expected,
                expected.change_head,
                |_| panic!("mixed and edge commits must bypass the property filter"),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.through, expected);
        assert_eq!(page.summary, delta);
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
            store.item_change_summary_page(&key, &from, &from).await,
            Err(ItemError::StaleVersion)
        );
        assert_eq!(
            store
                .item_change_summary_page(&key, &expected, &expected)
                .await
                .unwrap()
                .unwrap()
                .through,
            expected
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
        assert!(
            store
                .item_change_summary_page(&key, &previous_epoch, &expected)
                .await
                .unwrap()
                .is_none()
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
    item_support::forward(&left, &right, &key).await;
    let replica_before = version(&right, &key).await;
    let applied = left.item_mutate(&key, "bulk", None, &bulk).await.unwrap();
    let retried = left.item_mutate(&key, "bulk", None, &bulk).await.unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(retried.receipt.batch_id, applied.receipt.batch_id);
    assert_eq!(retried.state.change_head, before.change_head + 1);
    item_support::forward(&left, &right, &key).await;
    item_support::forward(&left, &right, &key).await;
    for (store, from) in [(&left, &before), (&right, &replica_before)] {
        let to = version(store, &key).await;
        assert_eq!(to.change_head, from.change_head + 1);
        let changes = store
            .item_changes(&key, Some(&from.epoch), from.change_head, 2)
            .await
            .unwrap();
        assert_eq!(changes.entries.len(), 1);
        assert_eq!(changes.entries[0].batch_id, applied.receipt.batch_id);
        let page = store
            .item_change_summary_window_through_filtered(&key, from, &to, to.change_head, |_| {
                panic!("creates must never be filtered")
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.through, to);
        assert_eq!(
            page.summary.created_item_ids,
            applied.created_items.values().cloned().collect()
        );
        assert_eq!(page.summary.touched_item_ids, page.summary.created_item_ids);
        assert_eq!(
            page.summary.membership_item_ids,
            page.summary.created_item_ids
        );
        assert_eq!(page.summary.title_item_ids, page.summary.created_item_ids);
        let tx = store.item_query_snapshot().await.unwrap();
        assert!(
            Store::item_can_publish_pinned(&tx, &key, from, &to)
                .await
                .unwrap()
        );
        tx.rollback().await.unwrap();
    }
    assert_eq!(
        left.item_change_summary(&key, &before, &version(&left, &key).await)
            .await
            .unwrap(),
        ItemChangeDelta::Overflow
    );
    left.close().await.unwrap();
    right.close().await.unwrap();
}

fn link(id: &str, parent: ItemRef, child: ItemRef, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: id.into(),
        parent,
        child,
        relation: relation.into(),
        name: String::new(),
        types: Vec::new(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    }
}

#[tokio::test]
async fn property_filter_keeps_whole_commits_and_preserves_other_changes_to_the_same_item() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("items").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "change-summary".into(),
        workspace_id: "property-filter".into(),
    };
    let base = store
        .item_mutate(&key, "base", None, &[create("a", None), create("b", None)])
        .await
        .unwrap();
    let a = &base.created_items["a"];
    let b = &base.created_items["b"];
    let set = |id: &String, key: &str| ItemMutation::SetProperty {
        item: ItemRef::Id(id.clone()),
        key: key.into(),
        value: Some(json!({"nested": true})),
    };
    let from = version(&store, &key).await;
    store
        .item_mutate(&key, "unrelated", None, &[set(a, "summary:unrelated")])
        .await
        .unwrap();
    let middle = version(&store, &key).await;
    store
        .item_mutate(
            &key,
            "related",
            None,
            &[set(a, "summary:other"), set(b, "summary:used")],
        )
        .await
        .unwrap();
    let related = version(&store, &key).await;
    store
        .item_mutate(
            &key,
            "mixed",
            None,
            &[
                set(b, "summary:mixed"),
                ItemMutation::Delete {
                    item: ItemRef::Id(a.clone()),
                },
            ],
        )
        .await
        .unwrap();
    let end = version(&store, &key).await;
    let relevant = |s: &ItemChangeSummary| s.properties.contains("summary:used");
    let filtered = store
        .item_change_summary_page_through_filtered(&key, &from, &end, end.change_head, relevant)
        .await
        .unwrap()
        .unwrap();
    let expected = store
        .item_change_summary_page(&key, &middle, &end)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filtered, expected);
    assert!(filtered.summary.touched_item_ids.contains(a));
    assert!(filtered.summary.properties.contains("summary:other"));
    assert!(filtered.summary.properties.contains("summary:mixed"));
    assert!(filtered.summary.membership_item_ids.contains(a));
    let skipped = store
        .item_change_summary_page_through_filtered(&key, &from, &end, middle.change_head, relevant)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(skipped.through, middle);
    assert_eq!(*skipped.summary, ItemChangeSummary::default());
    let mixed = store
        .item_change_summary_page_through_filtered(&key, &from, &end, end.change_head, |_| false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        mixed,
        store
            .item_change_summary_page(&key, &related, &end)
            .await
            .unwrap()
            .unwrap()
    );
    assert_eq!(
        store
            .item_change_summary_page_through_filtered(
                &key,
                &from,
                &middle,
                middle.change_head,
                relevant
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn batches_keep_the_complete_in_memory_summary_past_the_persisted_byte_limit() {
    use weft_storage::sea_orm::TransactionTrait;

    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("items").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "change-summary".into(),
        workspace_id: "ordinary-batch".into(),
    };
    let base = store
        .item_mutate(
            &key,
            "base",
            None,
            &[
                create("source", None),
                create("stored", None),
                create("existing", None),
            ],
        )
        .await
        .unwrap();
    let existing = base.created_items["existing"].clone();
    let source = ItemRef::Id(base.created_items["source"].clone());
    let stored = ItemRef::Id(base.created_items["stored"].clone());
    let from = version(&store, &key).await;
    let work = || ItemRef::Temp("work".into());
    let member = || ItemRef::Temp("member".into());
    let append = |file| {
        vec![
            create("work", None),
            create("member", None),
            link("work-member", work(), member(), "summary:member"),
            link("member-file", member(), file, "summary:body"),
            link("source-member", source.clone(), member(), "summary:source"),
        ]
    };
    for i in 0..24 {
        store
            .item_mutate(&key, &format!("append-{i}"), None, &append(stored.clone()))
            .await
            .unwrap();
    }
    let additive = version(&store, &key).await;
    let prefix = ItemReadVersion {
        change_head: from.change_head + 23,
        ..from.clone()
    };
    let existing_work = ItemRef::Id(existing.clone());
    store
        .item_mutate(
            &key,
            "append-to-existing",
            None,
            &[
                create("member", None),
                ItemMutation::SetTitle {
                    item: existing_work.clone(),
                    title: "Updated work".into(),
                },
                link("work-member", existing_work, member(), "summary:member"),
                link("member-file", member(), stored, "summary:body"),
                link("source-member", source.clone(), member(), "summary:source"),
            ],
        )
        .await
        .unwrap();
    store
        .item_mutate(&key, "control", None, &[create("control", None)])
        .await
        .unwrap();
    let file = store
        .item_mutate(
            &key,
            "store-file",
            None,
            &[
                create(
                    "file",
                    Some(ItemFile {
                        hash: "12".repeat(32),
                        size: 9,
                        media_type: "application/octet-stream".into(),
                    }),
                ),
                link(
                    "source-file",
                    source.clone(),
                    ItemRef::Temp("file".into()),
                    "summary:stored",
                ),
            ],
        )
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "append-stored-file",
            None,
            &append(ItemRef::Id(file.created_items["file"].clone())),
        )
        .await
        .unwrap();

    let latest = version(&store, &key).await;
    assert_eq!(latest.change_head - from.change_head, 28);
    let ItemChangeDelta::Summary(delta) = store
        .item_change_summary(&key, &from, &latest)
        .await
        .unwrap()
    else {
        panic!("complete bounded batches must keep their merged witnesses");
    };
    assert!(serde_json::to_vec(&delta).unwrap().len() > MAX_CHANGE_SUMMARY_BYTES);
    assert_eq!(delta.created_item_ids.len(), 53);
    assert_eq!(delta.touched_item_ids.len(), 54);
    assert_eq!(delta.added_edges.len(), 79);
    assert!(delta.title_item_ids.contains(&existing));
    assert!(delta.files_changed);

    let tx = store.connection().begin().await.unwrap();
    assert!(
        Store::item_can_publish_pinned(&tx, &key, &from, &additive)
            .await
            .unwrap()
    );
    assert!(
        !Store::item_can_publish_pinned(&tx, &key, &prefix, &latest)
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();

    let pinned = store.pin_item_reads(&key).await.unwrap();
    assert_eq!(pinned.version(), &latest);
    store
        .item_mutate(&key, "after-pin", None, &[create("after-pin", None)])
        .await
        .unwrap();
    assert_eq!(
        store
            .item_change_summary_page_through(&key, &from, &latest, additive.change_head)
            .await,
        Err(ItemError::StaleVersion)
    );
    pinned
        .read(async |snapshot| {
            let page = snapshot
                .item_change_summary_page_through(&key, &from, &latest, additive.change_head)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(page.through, additive);
            assert_eq!(page.summary.created_item_ids.len(), 48);
            assert!(!page.summary.title_item_ids.contains(&existing));
            let tail = snapshot
                .item_change_summary_page(&key, &page.through, &latest)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(tail.through, latest);
            assert!(tail.summary.title_item_ids.contains(&existing));
            for invalid_end in [from.change_head - 1, latest.change_head + 1] {
                assert!(
                    snapshot
                        .item_change_summary_page_through(&key, &from, &latest, invalid_end)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let other_epoch = ItemReadVersion {
                epoch: uuid::Uuid::now_v7().to_string(),
                change_head: from.change_head,
            };
            assert!(
                snapshot
                    .item_change_summary_page_through(
                        &key,
                        &other_epoch,
                        &latest,
                        additive.change_head,
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
            let tx = snapshot.item_query_snapshot().await.unwrap();
            let state = Store::item_state_in_transaction(&tx, &key).await.unwrap();
            assert_eq!(ItemReadVersion::from(&state), latest);
            tx.rollback().await.unwrap();
        })
        .await;
    drop(pinned);
    store.close().await.unwrap();
}

#[tokio::test]
async fn a_large_commit_keeps_its_own_window_without_changing_single_page_limits() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("items").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "change-summary".into(),
        workspace_id: "summary-capacity".into(),
    };
    store
        .item_mutate(&key, "base", None, &[create("base", None)])
        .await
        .unwrap();
    let initial = version(&store, &key).await;
    store
        .item_mutate(&key, "prefix", None, &[create("prefix", None)])
        .await
        .unwrap();
    let before = version(&store, &key).await;
    let oversized = (0..96)
        .map(|i| create(&format!("one-{i}"), None))
        .collect::<Vec<_>>();
    assert!(oversized.len() < MAX_CHANGE_SUMMARY_IDS);
    store
        .item_mutate(&key, "oversized-record", None, &oversized)
        .await
        .unwrap();
    let after = version(&store, &key).await;
    assert_eq!(
        store
            .item_change_summary(&key, &before, &after)
            .await
            .unwrap(),
        ItemChangeDelta::Overflow
    );
    assert!(
        store
            .item_change_summary_page(&key, &before, &after)
            .await
            .unwrap()
            .is_none()
    );

    let large = store
        .item_change_summary_window_through_filtered(
            &key,
            &before,
            &after,
            after.change_head,
            |_| true,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(large.through, after);
    assert_eq!(large.summary.created_item_ids.len(), oversized.len());
    assert!(serde_json::to_vec(&large.summary).unwrap().len() > MAX_CHANGE_SUMMARY_BYTES);

    let mut previous = after.clone();
    let count = MAX_CHANGE_SUMMARY_IDS + 1;
    for (batch, start) in (0..count).step_by(32).enumerate() {
        let mutations = (start..count.min(start + 32))
            .map(|i| create(&format!("small-{i}"), None))
            .collect::<Vec<_>>();
        store
            .item_mutate(&key, &format!("small-{batch}"), None, &mutations)
            .await
            .unwrap();
        let current = version(&store, &key).await;
        assert!(matches!(
            store
                .item_change_summary(&key, &previous, &current)
                .await
                .unwrap(),
            ItemChangeDelta::Summary(_)
        ));
        previous = current;
    }
    assert_eq!(
        store
            .item_change_summary(&key, &after, &previous)
            .await
            .unwrap(),
        ItemChangeDelta::Overflow
    );
    let prefix = store
        .item_change_summary_page_through(&key, &initial, &previous, after.change_head + 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prefix.through, before);
    assert_eq!(prefix.summary.created_item_ids.len(), 1);
    assert!(
        store
            .item_change_summary_page_through_filtered(
                &key,
                &before,
                &previous,
                previous.change_head,
                |_| false
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .item_change_summary_page_through(
                &key,
                &prefix.through,
                &previous,
                after.change_head + 1
            )
            .await
            .unwrap()
            .is_none()
    );
    let first = store
        .item_change_summary_window_through_filtered(
            &key,
            &initial,
            &previous,
            previous.change_head,
            |_| true,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, prefix);
    assert_eq!(
        store
            .item_change_summary_window_through_filtered(
                &key,
                &first.through,
                &previous,
                previous.change_head,
                |_| true
            )
            .await
            .unwrap()
            .unwrap(),
        large
    );
    let mut through = after;
    let mut seen = std::collections::BTreeSet::new();
    let mut pages = 0;
    while through != previous {
        let page = store
            .item_change_summary_page(&key, &through, &previous)
            .await
            .unwrap()
            .unwrap();
        assert!(page.through.change_head > through.change_head);
        assert!(page.summary.created_item_ids.len() <= MAX_CHANGE_SUMMARY_IDS);
        for id in page.summary.created_item_ids {
            assert!(seen.insert(id));
        }
        through = page.through;
        pages += 1;
    }
    assert!(pages > 1);
    assert_eq!(seen.len(), count);

    // The raw ID bound also applies when every property commit is skipped.
    let edits = seen
        .into_iter()
        .map(|id| ItemMutation::SetProperty {
            item: ItemRef::Id(id),
            key: "summary:ignored".into(),
            value: Some(json!(true)),
        })
        .collect::<Vec<_>>();
    for (batch, chunk) in edits.chunks(64).enumerate() {
        store
            .item_mutate(&key, &format!("edit-{batch}"), None, chunk)
            .await
            .unwrap();
    }
    let end = version(&store, &key).await;
    let raw = store
        .item_change_summary_page(&key, &previous, &end)
        .await
        .unwrap()
        .unwrap();
    assert!(raw.through.change_head < end.change_head);
    let filtered = store
        .item_change_summary_page_through_filtered(&key, &previous, &end, end.change_head, |_| {
            false
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filtered.through, raw.through);
    assert_eq!(*filtered.summary, ItemChangeSummary::default());
    store.close().await.unwrap();
}

#[tokio::test]
async fn multi_page_filter_and_publication_proofs_require_the_complete_commit_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("items").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "change-summary".into(),
        workspace_id: "whole-operation".into(),
    };
    let owners = (0..=MAX_CHANGE_SUMMARY_IDS)
        .map(|i| create(&format!("o-{i}"), None))
        .collect::<Vec<_>>();
    let made = store
        .item_mutate(&key, "seed", None, &owners)
        .await
        .unwrap();
    let before = version(&store, &key).await;
    let edits = made
        .created_items
        .values()
        .enumerate()
        .map(|(i, id)| ItemMutation::SetProperty {
            item: ItemRef::Id(id.clone()),
            key: if i == MAX_CHANGE_SUMMARY_IDS {
                "test:relevant"
            } else {
                "test:other"
            }
            .into(),
            value: Some(json!({"one": true})),
        })
        .collect::<Vec<_>>();
    store.item_mutate(&key, "edit", None, &edits).await.unwrap();
    let edited = version(&store, &key).await;
    let mut mixed = owners;
    mixed.push(ItemMutation::SetTitle {
        item: ItemRef::Id(made.created_items["o-0"].clone()),
        title: "changed existing owner".into(),
    });
    store
        .item_mutate(&key, "mixed", None, &mixed)
        .await
        .unwrap();
    let latest = version(&store, &key).await;
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let page = store
        .item_change_summary_window_through_filtered(
            &key,
            &before,
            &latest,
            latest.change_head,
            |commit| {
                assert_eq!(commit.touched_item_ids.len(), MAX_CHANGE_SUMMARY_IDS + 1);
                commit.properties.contains("test:relevant")
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.through, edited);
    assert_eq!(
        page.summary.touched_item_ids,
        made.created_items.values().cloned().collect()
    );
    assert!(page.summary.properties.contains("test:other"));
    let skipped = store
        .item_change_summary_window_through_filtered(
            &key,
            &before,
            &latest,
            edited.change_head,
            |_| false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(skipped.through, edited);
    assert_eq!(*skipped.summary, ItemChangeSummary::default());
    let mixed_page = store
        .item_change_summary_window_through_filtered(
            &key,
            &edited,
            &latest,
            latest.change_head,
            |_| panic!("not property-only"),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mixed_page.through, latest);
    assert_eq!(
        mixed_page.summary.created_item_ids.len(),
        MAX_CHANGE_SUMMARY_IDS + 1
    );
    assert!(
        mixed_page
            .summary
            .title_item_ids
            .contains(&made.created_items["o-0"])
    );
    let tx = store.item_query_snapshot().await.unwrap();
    assert!(
        !Store::item_can_publish_pinned(&tx, &key, &edited, &latest)
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        store
            .item_change_summary_window_through_filtered(
                &key,
                &before,
                &edited,
                edited.change_head,
                |_| true,
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    store.close().await.unwrap();
}
