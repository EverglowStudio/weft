//! Real Loro trees, transactional receipts, recovery and independent body replication.
#![cfg(not(target_arch = "wasm32"))]
use loro::{Container, ExportMode, LoroDoc, ValueOrContainer};
use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

fn map(values: impl IntoIterator<Item = (&'static str, ItemBodyValue)>) -> ItemBodyValue {
    ItemBodyValue::Map(
        values
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect(),
    )
}
fn path(keys: &[&str]) -> ItemBodyPath {
    keys.iter()
        .map(|key| ItemBodyPathSegment::Key((*key).into()))
        .collect()
}
fn set(key: &str, value: ItemBodyValue) -> ItemBodyMutation {
    ItemBodyMutation::MapSet {
        path: vec![],
        key: key.into(),
        value,
    }
}
fn root(key: &ItemBodyKey) -> String {
    serde_json::to_string(&(
        "weft.item.body",
        ITEM_BODY_SCHEMA_VERSION,
        &key.space.app_id,
        &key.space.workspace_id,
        &key.item_id,
    ))
    .unwrap()
}
async fn create(store: &Store, kind: ItemKind) -> ItemBodyKey {
    let space = ItemSpaceKey {
        app_id: "structured".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let result = store
        .item_mutate(
            &space,
            "create",
            None,
            &[ItemMutation::Create {
                temp_id: "body".into(),
                kind,
                title: "title".into(),
                properties: BTreeMap::new(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let key = ItemBodyKey {
        space,
        item_id: result.created_items["body"].clone(),
    };
    let item = store
        .item_get(&key.space, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.summary.kind, kind);
    assert_eq!(item.body_ref.as_deref(), Some(key.item_id.as_str()));
    key
}
async fn batches(store: &Store, key: &ItemBodyKey) -> Vec<ItemBodyBatch> {
    let mut result = vec![];
    let mut after = 0;
    loop {
        let page = store
            .item_body_page(key, after, MAX_ITEM_IMPORT_BATCHES as u32)
            .await
            .unwrap();
        assert!(
            page.entries
                .iter()
                .all(|entry| entry.bytes.len() <= MAX_ITEM_BODY_BATCH_BYTES)
        );
        assert!(
            page.entries
                .iter()
                .map(|entry| entry.bytes.len())
                .sum::<usize>()
                <= MAX_ITEM_BODY_PAGE_BYTES
        );
        if page.entries.is_empty() {
            break;
        }
        assert!(page.through > after);
        after = page.through;
        result.extend(page.entries);
    }
    result
}
fn imports(entries: &[ItemBodyBatch]) -> Vec<ItemBodyImport> {
    entries
        .iter()
        .map(|entry| ItemBodyImport {
            key: entry.key.clone(),
            schema_version: entry.schema_version,
            batch_id: entry.batch_id.clone(),
            bytes: entry.bytes.clone(),
        })
        .collect()
}
async fn copy(source: &Store, target: &Store, key: &ItemBodyKey) {
    let mut after = 0;
    loop {
        let page = source.item_body_page(key, after, 64).await.unwrap();
        if page.entries.is_empty() {
            break;
        }
        let result = target
            .item_body_import_many(key, &imports(&page.entries))
            .await
            .unwrap();
        assert!(result.receipts.iter().all(|receipt| receipt.durable));
        after = page.through;
    }
}
async fn copy_organization(source: &Store, target: &Store, key: &ItemBodyKey) {
    let page = source.item_page(&key.space, 0, 64).await.unwrap();
    target
        .item_import_many(
            &key.space,
            &page
                .entries
                .into_iter()
                .map(|entry| ItemImport {
                    batch_id: entry.batch_id,
                    bytes: entry.bytes,
                })
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
}
fn pseudorandom_text(bytes: usize) -> String {
    let mut state = 0xd1b54a32d192ed03u64;
    let mut value = String::with_capacity(bytes);
    while value.len() + 4 <= bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        value.push(char::from_u32(0x10000 + (state % 0x100000) as u32).unwrap());
    }
    value
}

async fn tree_contract(store: &Store) {
    let key = create(store, ItemKind::Message).await;
    let empty = store.item_body_get(&key).await.unwrap();
    assert_eq!(empty.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(empty.text, None);
    assert_eq!(empty.structured, Some(map([])));
    let seed = vec![
        set(
            "entries",
            ItemBodyValue::List(vec![map([
                ("text", ItemBodyValue::Text("你🦀é".into())),
                ("done", ItemBodyValue::Bool(false)),
            ])]),
        ),
        set("schema", ItemBodyValue::Integer(1)),
        set("nullable", ItemBodyValue::Null),
    ];
    let first = store
        .item_body_mutate(&key, "seed", Some(&empty.state.applied_version), &seed)
        .await
        .unwrap();
    let mut text_path = path(&["entries"]);
    text_path.push(ItemBodyPathSegment::Index(0));
    text_path.push(ItemBodyPathSegment::Key("text".into()));
    let edits = vec![
        ItemBodyMutation::TextDelete {
            path: text_path.clone(),
            index: 1,
            len: 1,
        },
        ItemBodyMutation::TextInsert {
            path: text_path,
            index: 1,
            text: "界🌍".into(),
        },
        ItemBodyMutation::ListInsert {
            path: path(&["entries"]),
            index: 1,
            values: vec![ItemBodyValue::Integer(7), ItemBodyValue::Null],
        },
        ItemBodyMutation::ListDelete {
            path: path(&["entries"]),
            index: 1,
            len: 1,
        },
        ItemBodyMutation::MapDelete {
            path: vec![],
            key: "nullable".into(),
        },
    ];
    let result = store
        .item_body_mutate(
            &key,
            "edit",
            Some(&first.snapshot.state.applied_version),
            &edits,
        )
        .await
        .unwrap();
    assert_eq!(
        result.snapshot.structured,
        Some(map([
            (
                "entries",
                ItemBodyValue::List(vec![
                    map([
                        ("text", ItemBodyValue::Text("你界🌍é".into())),
                        ("done", ItemBodyValue::Bool(false)),
                    ]),
                    ItemBodyValue::Null
                ])
            ),
            ("schema", ItemBodyValue::Integer(1)),
        ]))
    );
    assert!(result.receipt.durable && result.receipt.applied && !result.receipt.duplicate);
    let retry = store
        .item_body_mutate(
            &key,
            "edit",
            Some(&first.snapshot.state.applied_version),
            &edits,
        )
        .await
        .unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.receipt.batch_id, result.receipt.batch_id);
    assert_eq!(retry.receipt.sequence, result.receipt.sequence);
    assert_eq!(retry.snapshot, result.snapshot);
    assert_eq!(
        store.item_body_mutate(&key, "edit", None, &edits).await,
        Err(ItemError::Conflict)
    );
    assert_eq!(
        store
            .item_body_mutate(
                &key,
                "stale",
                Some(&first.snapshot.state.applied_version),
                &edits
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store.item_body_edit(&key, "plain", None, "no").await,
        Err(ItemError::InvalidMutation)
    );
    let before = batches(store, &key).await;
    let bad = vec![
        set("must-rollback", ItemBodyValue::Bool(true)),
        ItemBodyMutation::ListDelete {
            path: path(&["entries"]),
            index: 100,
            len: 1,
        },
    ];
    assert_eq!(
        store.item_body_mutate(&key, "rollback", None, &bad).await,
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), result.snapshot);
    assert_eq!(batches(store, &key).await, before);
    assert_eq!(
        store.item_body_rebuild(&key).await.unwrap(),
        result.snapshot
    );
    assert!(
        !store
            .item_body_mutate(
                &key,
                "rollback",
                None,
                &[set("ok", ItemBodyValue::Bool(true))]
            )
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    let doc = LoroDoc::new();
    for batch in batches(store, &key).await {
        doc.import(&batch.bytes).unwrap();
    }
    let Some(ValueOrContainer::Container(Container::Map(data))) =
        doc.get_map(root(&key)).get("data")
    else {
        panic!("real LoroMap")
    };
    let Some(ValueOrContainer::Container(Container::List(entries))) = data.get("entries") else {
        panic!("real LoroList")
    };
    let Some(ValueOrContainer::Container(Container::Map(entry))) = entries.get(0) else {
        panic!("real entry Map")
    };
    let Some(ValueOrContainer::Container(Container::Text(text))) = entry.get("text") else {
        panic!("real LoroText")
    };
    assert_eq!(text.to_string(), "你界🌍é");
}

#[tokio::test]
async fn message_trees_atomic_receipts_and_unicode_edits() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    tree_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_map_list_text_deltas_converge_and_metadata_may_arrive_last() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = create(&a, ItemKind::Message).await;
    a.item_body_mutate(
        &key,
        "seed",
        None,
        &[
            set("text", ItemBodyValue::Text("中".into())),
            set("list", ItemBodyValue::List(vec![])),
        ],
    )
    .await
    .unwrap();
    let entries = batches(&a, &key).await;
    let pending = b
        .item_body_import_many(&key, &imports(&entries[1..]))
        .await
        .unwrap();
    assert!(pending.state.pending > 0);
    assert_eq!(
        pending.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert_eq!(b.item_body_get(&key).await.unwrap().structured, None);
    b.item_body_import_many(&key, &imports(&entries[..1]))
        .await
        .unwrap();
    assert!(
        b.item_get(&key.space, &key.item_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        b.item_body_get(&key).await.unwrap().structured,
        a.item_body_get(&key).await.unwrap().structured
    );
    copy_organization(&a, &b, &key).await;
    for (store, name) in [(&a, "A"), (&b, "B")] {
        store
            .item_body_mutate(
                &key,
                name,
                None,
                &[
                    set(name, ItemBodyValue::Bool(true)),
                    ItemBodyMutation::ListInsert {
                        path: path(&["list"]),
                        index: 0,
                        values: vec![ItemBodyValue::Text(name.into())],
                    },
                    ItemBodyMutation::TextInsert {
                        path: path(&["text"]),
                        index: 1,
                        text: name.into(),
                    },
                ],
            )
            .await
            .unwrap();
    }
    copy(&a, &b, &key).await;
    copy(&b, &a, &key).await;
    let left = a.item_body_get(&key).await.unwrap();
    let right = b.item_body_get(&key).await.unwrap();
    assert_eq!(left.structured, right.structured);
    assert_eq!(left.state.applied_version, right.state.applied_version);
    let ItemBodyValue::Map(tree) = left.structured.unwrap() else {
        panic!("root Map")
    };
    assert_eq!(tree["A"], ItemBodyValue::Bool(true));
    assert_eq!(tree["B"], ItemBodyValue::Bool(true));
    let ItemBodyValue::Text(text) = &tree["text"] else {
        panic!("text")
    };
    assert!(text.starts_with('中') && text.contains('A') && text.contains('B'));
    let ItemBodyValue::List(list) = &tree["list"] else {
        panic!("list")
    };
    assert_eq!(list.len(), 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn four_mib_nonrepeating_multibyte_body_splits_raw_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("large.db").display());
    let source = Store::open(&url).await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let text = pseudorandom_text(MAX_ITEM_BODY_BYTES);
    assert_eq!(text.len(), MAX_ITEM_BODY_BYTES);
    assert!(
        text.chars()
            .take(1000)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            > 950
    );
    let mut saved = Vec::new();
    for kind in [ItemKind::Document, ItemKind::Message] {
        let key = create(&source, kind).await;
        let mutations = [set("output", ItemBodyValue::Text(text.clone()))];
        let result = if kind == ItemKind::Document {
            source
                .item_body_edit(&key, "large", None, &text)
                .await
                .unwrap()
        } else {
            source
                .item_body_mutate(&key, "large", None, &mutations)
                .await
                .unwrap()
        };
        let entries = batches(&source, &key).await;
        assert!(
            entries.len() > 2,
            "non-compressible change must exercise split raw updates"
        );
        // Last piece first exercises missing dependencies, durable pending and recovery.
        target
            .item_body_import_many(&key, &imports(&entries[entries.len() - 1..]))
            .await
            .unwrap();
        assert!(target.item_body_get(&key).await.unwrap().state.pending > 0);
        copy(&source, &target, &key).await;
        let remote = target.item_body_get(&key).await.unwrap();
        assert_eq!(remote.state.pending, 0);
        assert_eq!(remote.text, result.snapshot.text);
        assert_eq!(remote.structured, result.snapshot.structured);
        assert_eq!(
            source.item_body_rebuild(&key).await.unwrap(),
            result.snapshot
        );
        let retry = if kind == ItemKind::Document {
            source
                .item_body_edit(&key, "large", None, &text)
                .await
                .unwrap()
        } else {
            source
                .item_body_mutate(&key, "large", None, &mutations)
                .await
                .unwrap()
        };
        assert!(retry.receipt.duplicate);
        assert_eq!(retry.receipt.sequence, result.receipt.sequence);
        source.item_body_select(&key, false).await.unwrap();
        saved.push((key.clone(), source.item_body_get(&key).await.unwrap()));
    }
    source.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    for (key, expected) in saved {
        assert_eq!(reopened.item_body_get(&key).await.unwrap(), expected);
        assert_eq!(reopened.item_body_rebuild(&key).await.unwrap(), expected);
        let retry = if expected.text.is_some() {
            reopened
                .item_body_edit(&key, "large", None, &text)
                .await
                .unwrap()
        } else {
            reopened
                .item_body_mutate(
                    &key,
                    "large",
                    None,
                    &[set("output", ItemBodyValue::Text(text.clone()))],
                )
                .await
                .unwrap()
        };
        assert!(retry.receipt.duplicate);
        assert_eq!(retry.snapshot, expected);
    }
    reopened.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn split_frontiers_reject_temporary_overflow_and_valid_replacement_reopens_each_page() {
    let dir = tempfile::tempdir().unwrap();
    let target_url = format!("sqlite:{}", dir.path().join("one-piece.db").display());
    let source = Store::open("sqlite::memory:").await.unwrap();
    let key = create(&source, ItemKind::Message).await;
    let original = pseudorandom_text(MAX_ITEM_BODY_BYTES);
    let replacement: String = original.chars().rev().collect();
    assert_ne!(replacement, original);
    assert_eq!(replacement.len(), MAX_ITEM_BODY_BYTES);
    let scalar_len = original.chars().count() as u32;
    let seed = [set("output", ItemBodyValue::Text(original))];
    let initial = source
        .item_body_mutate(&key, "seed", None, &seed)
        .await
        .unwrap();
    let before = batches(&source, &key).await;
    let insert = ItemBodyMutation::TextInsert {
        path: path(&["output"]),
        index: 0,
        text: replacement.clone(),
    };
    // Both sequences have the same legal 4 MiB final tree. Inserting before
    // deleting would publish an oversized prefix when the raw change is split.
    let overflow = [
        insert.clone(),
        ItemBodyMutation::TextDelete {
            path: path(&["output"]),
            index: scalar_len,
            len: scalar_len,
        },
    ];
    assert_eq!(
        source
            .item_body_mutate(&key, "replacement", None, &overflow)
            .await,
        Err(ItemError::Capacity)
    );
    assert_eq!(source.item_body_get(&key).await.unwrap(), initial.snapshot);
    assert_eq!(batches(&source, &key).await, before);
    let retried_seed = source
        .item_body_mutate(&key, "seed", None, &seed)
        .await
        .unwrap();
    assert!(retried_seed.receipt.duplicate);
    assert_eq!(retried_seed.receipt.batch_id, initial.receipt.batch_id);
    assert_eq!(retried_seed.receipt.sequence, initial.receipt.sequence);
    assert_eq!(retried_seed.snapshot, initial.snapshot);

    // Reusing the failed command ID proves no receipt survived the rejection.
    // Deleting first also proves the rejected candidate did not poison recovery.
    let valid = [
        ItemBodyMutation::TextDelete {
            path: path(&["output"]),
            index: 0,
            len: scalar_len,
        },
        insert,
    ];
    let changed = source
        .item_body_mutate(&key, "replacement", None, &valid)
        .await
        .unwrap();
    assert!(!changed.receipt.duplicate);
    assert!(changed.snapshot.state.head > initial.snapshot.state.head + 1);
    assert_eq!(
        changed.snapshot.structured,
        Some(map([("output", ItemBodyValue::Text(replacement))]))
    );
    let mut after = 0;
    loop {
        let page = source.item_body_page(&key, after, 1).await.unwrap();
        if page.entries.is_empty() {
            break;
        }
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.through, after + 1);
        assert!(page.entries[0].bytes.len() <= MAX_ITEM_BODY_BATCH_BYTES);
        let target = Store::open(&target_url).await.unwrap();
        let imported = target
            .item_body_import_many(&key, &imports(&page.entries))
            .await
            .unwrap();
        assert!(imported.receipts[0].durable && imported.receipts[0].applied);
        let prefix = target.item_body_get(&key).await.unwrap();
        assert_eq!(prefix.state.pending, 0);
        assert_eq!(prefix.state.availability, ItemBodyAvailability::Ready);
        prefix.structured.as_ref().unwrap().validate().unwrap();
        target.close().await.unwrap();
        let reopened = Store::open(&target_url).await.unwrap();
        assert_eq!(reopened.item_body_get(&key).await.unwrap(), prefix);
        assert_eq!(reopened.item_body_rebuild(&key).await.unwrap(), prefix);
        reopened.close().await.unwrap();
        after = page.through;
    }
    let target = Store::open(&target_url).await.unwrap();
    let final_snapshot = target.item_body_get(&key).await.unwrap();
    assert_eq!(final_snapshot.structured, changed.snapshot.structured);
    assert_eq!(
        final_snapshot.state.applied_version,
        changed.snapshot.state.applied_version
    );
    assert_eq!(after, changed.snapshot.state.head);
    target.close().await.unwrap();
    source.close().await.unwrap();
}

#[tokio::test]
async fn depth_text_projection_and_mutation_capacity_roll_back_without_receipts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = create(&store, ItemKind::Message).await;
    let before = store.item_body_get(&key).await.unwrap();
    let mut nested = ItemBodyValue::Null;
    for _ in 0..MAX_ITEM_BODY_DEPTH {
        nested = map([("child", nested)]);
    }
    let cases = vec![
        vec![set("deep", nested)],
        vec![set(
            "large",
            ItemBodyValue::Text("x".repeat(MAX_ITEM_BODY_BYTES + 1)),
        )],
        vec![
            set("a", ItemBodyValue::Text("a".repeat(MAX_ITEM_BODY_BYTES))),
            set("b", ItemBodyValue::Text("b".into())),
        ],
        vec![set(
            "escaped",
            ItemBodyValue::Text("\u{0001}".repeat(MAX_ITEM_BODY_BYTES)),
        )],
        vec![set("many", ItemBodyValue::Null); MAX_ITEM_BODY_MUTATIONS + 1],
    ];
    for command in cases {
        assert_eq!(
            store.item_body_mutate(&key, "retry", None, &command).await,
            Err(ItemError::Capacity)
        );
        assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    }
    assert!(
        !store
            .item_body_mutate(&key, "retry", None, &[set("ok", ItemBodyValue::Null)])
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn invalid_import_rolls_back_tree_raw_projection_and_schema_is_explicit() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = create(&store, ItemKind::Message).await;
    let initial = store.item_body_get(&key).await.unwrap();
    let entries = batches(&store, &key).await;
    let mut old = imports(&entries);
    old[0].schema_version = 1;
    assert_eq!(
        store.item_body_import_many(&key, &old).await,
        Err(ItemError::InvalidBatch)
    );
    let doc = LoroDoc::new();
    doc.import(&entries[0].bytes).unwrap();
    let vv = doc.oplog_vv();
    let Some(ValueOrContainer::Container(Container::Map(data))) =
        doc.get_map(root(&key)).get("data")
    else {
        panic!("Map")
    };
    data.insert("atomic-json", "{\"not\":\"a CRDT tree\"}")
        .unwrap();
    doc.commit();
    let invalid = ItemBodyImport {
        key: key.clone(),
        schema_version: ITEM_BODY_SCHEMA_VERSION,
        batch_id: "invalid".into(),
        bytes: doc.export(ExportMode::updates(&vv)).unwrap(),
    };
    assert_eq!(
        store.item_body_import_many(&key, &[invalid]).await,
        Err(ItemError::Schema)
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), initial);
    assert_eq!(batches(&store, &key).await, entries);
    // A valid retry after candidate poisoning must use a freshly recovered candidate.
    store
        .item_body_mutate(&key, "valid", None, &[set("ok", ItemBodyValue::Bool(true))])
        .await
        .unwrap();
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_structured_transactions_and_conditional_writers() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    tree_contract(&a).await;
    let key = create(&a, ItemKind::Message).await;
    let initial = a.item_body_get(&key).await.unwrap();
    let mutations = [set("writer", ItemBodyValue::Bool(true))];
    let (left, right) = tokio::join!(
        a.item_body_mutate(
            &key,
            "left",
            Some(&initial.state.applied_version),
            &mutations
        ),
        b.item_body_mutate(
            &key,
            "right",
            Some(&initial.state.applied_version),
            &mutations
        ),
    );
    assert!(matches!(
        (&left, &right),
        (Ok(_), Err(ItemError::StaleVersion)) | (Err(ItemError::StaleVersion), Ok(_))
    ));
    let (left, right) = tokio::join!(
        a.item_body_mutate(&key, "same", None, &mutations),
        b.item_body_mutate(&key, "same", None, &mutations)
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_eq!(left.receipt.batch_id, right.receipt.batch_id);
    assert_ne!(left.receipt.duplicate, right.receipt.duplicate);
    let sqlite = Store::open("sqlite::memory:").await.unwrap();
    copy(&a, &sqlite, &key).await;
    assert_eq!(
        sqlite.item_body_get(&key).await.unwrap().structured,
        left.snapshot.structured
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
    sqlite.close().await.unwrap();
}
