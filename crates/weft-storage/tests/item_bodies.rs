#![cfg(not(target_arch = "wasm32"))]
use loro::{
    Container, ExportMode, IdSpan, JsonListOp, JsonOpContent, LoroDoc, LoroText, ValueOrContainer,
};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "bodies".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}
fn create(temp: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemKind::Document,
        title: temp.into(),
        properties: Default::default(),
        file: None,
    }
}
async fn document(store: &Store, space: &ItemSpaceKey, command: &str) -> ItemBodyKey {
    let made = store
        .item_mutate(space, command, None, &[create("doc")])
        .await
        .unwrap();
    ItemBodyKey {
        space: space.clone(),
        item_id: made.created_items["doc"].clone(),
    }
}
fn detached_key() -> ItemBodyKey {
    let doc = LoroDoc::new();
    ItemBodyKey {
        space: space(),
        item_id: doc.get_graph("items").create_node().unwrap().to_string(),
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
fn chain(key: &ItemBodyKey, peer: u64) -> (Vec<u8>, Vec<u8>) {
    let doc = LoroDoc::new();
    doc.set_peer_id(peer).unwrap();
    let text = doc
        .get_map(root(key))
        .insert_container("text", LoroText::new())
        .unwrap();
    text.insert(0, "A🧑🏽‍💻").unwrap();
    doc.commit();
    let first = doc.export(ExportMode::all_updates()).unwrap();
    let before = doc.oplog_vv();
    text.insert(0, "Bé\n").unwrap();
    doc.commit();
    (first, doc.export(ExportMode::updates(&before)).unwrap())
}

fn body_text(doc: &LoroDoc, key: &ItemBodyKey) -> LoroText {
    let Some(ValueOrContainer::Container(Container::Text(text))) =
        doc.get_map(root(key)).get("text")
    else {
        panic!("initialized body text")
    };
    text
}

fn pending_unlock_fixture(key: &ItemBodyKey) -> (Vec<u8>, Vec<u8>, Vec<u8>, LoroDoc) {
    let a = LoroDoc::new();
    a.set_peer_id(1).unwrap();
    a.get_map(root(key))
        .insert_container("text", LoroText::new())
        .unwrap();
    body_text(&a, key).insert(0, "A0").unwrap();
    a.commit();
    let a0 = a.export(ExportMode::all_updates()).unwrap();
    let vv_a0 = a.oplog_vv();
    let counter_a0 = *vv_a0.get(&1).unwrap();
    let b = LoroDoc::new();
    b.set_peer_id(2).unwrap();
    b.import(&a0).unwrap();
    body_text(&b, key).insert(2, "B0").unwrap();
    b.commit();
    a.import(&b.export(ExportMode::updates(&vv_a0)).unwrap())
        .unwrap();
    body_text(&a, key).insert(4, "A1").unwrap();
    a.commit();
    let counter_a1 = *a.oplog_vv().get(&1).unwrap();
    let a1 = a
        .export(ExportMode::updates_in_range(vec![IdSpan::new(
            1, counter_a0, counter_a1,
        )]))
        .unwrap();
    b.import(&a1).unwrap();
    body_text(&b, key).insert(6, "B1").unwrap();
    b.commit();
    let b0_b1 = b.export(ExportMode::updates(&vv_a0)).unwrap();
    (a0, a1, b0_b1, b)
}

#[test]
fn loro_public_pending_unlock_regressions_preserve_body_context() {
    let key = detached_key();
    let (a0, a1, b0_b1, expected) = pending_unlock_fixture(&key);
    for mode in 0..3 {
        let target = LoroDoc::new();
        target.import(&a0).unwrap();
        match mode {
            0 => {
                assert!(target.import(&a1).unwrap().pending.is_some());
                assert!(target.import(&b0_b1).unwrap().pending.is_none());
            }
            1 => {
                assert!(target.import(&a1).unwrap().pending.is_some());
                target.import_batch(std::slice::from_ref(&b0_b1)).unwrap();
            }
            _ => {
                target.import_batch(&[a1.clone(), b0_b1.clone()]).unwrap();
            }
        }
        assert!(!target.is_detached());
        assert_eq!(target.oplog_vv(), expected.oplog_vv());
        assert_eq!(target.get_deep_value(), expected.get_deep_value());
    }
}

fn malformed_list_update() -> Vec<u8> {
    let source = LoroDoc::new();
    source.set_peer_id(999).unwrap();
    source.get_list("list").insert(0, "seed").unwrap();
    source.get_list("list").insert(1, "tail").unwrap();
    source.commit();
    let mut json = source.export_json_updates(&Default::default(), &source.oplog_vv());
    let op = json.changes.last_mut().unwrap().ops.last_mut().unwrap();
    match &mut op.content {
        JsonOpContent::List(JsonListOp::Insert { pos, .. }) => *pos = 1000,
        other => panic!("unexpected operation: {other:?}"),
    }
    let carrier = LoroDoc::new();
    carrier.detach();
    carrier.import_json_updates(json).unwrap();
    carrier.export(ExportMode::all_updates()).unwrap()
}

#[tokio::test]
async fn import_batch_failure_keeps_candidate_attached_and_sql_unchanged() {
    let key = detached_key();
    let (a0, a1, b0_b1, _) = pending_unlock_fixture(&key);
    let target = LoroDoc::new();
    target.import(&a0).unwrap();
    let vv = target.oplog_vv();
    let view = target.get_deep_value();
    let bad = malformed_list_update();
    assert!(
        target
            .import_batch(&[bad.clone(), a1.clone(), b0_b1.clone()])
            .is_err()
    );
    assert!(!target.is_detached());
    assert_eq!(target.oplog_vv(), vv);
    assert_eq!(target.get_deep_value(), view);
    target.import_batch(&[a1.clone(), b0_b1.clone()]).unwrap();
    assert_eq!(body_text(&target, &key).to_string(), "A0B0A1B1");
    let store = Store::open("sqlite::memory:").await.unwrap();
    store
        .item_body_import_many(&key, &[import(&key, "a0", &a0), import(&key, "a1", &a1)])
        .await
        .unwrap();
    let before = store.item_body_get(&key).await.unwrap();
    let page = store.item_body_page(&key, 0, 64).await.unwrap();
    assert!(
        store
            .item_body_import_many(
                &key,
                &[import(&key, "retry", &bad), import(&key, "unlock", &b0_b1)]
            )
            .await
            .is_err()
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    assert_eq!(store.item_body_page(&key, 0, 64).await.unwrap(), page);
    let fixed = store
        .item_body_import_many(&key, &[import(&key, "retry", &b0_b1)])
        .await
        .unwrap();
    assert_eq!(
        store.item_body_get(&key).await.unwrap().text.as_deref(),
        Some("A0B0A1B1")
    );
    assert_eq!(fixed.state.pending, 0);
    assert!(fixed.receipts[0].applied && !fixed.receipts[0].duplicate);
    store.close().await.unwrap();
}

#[tokio::test]
async fn atomic_import_unlocks_pending_in_page_and_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("unlock.db").display());
    let mut store = Store::open(&url).await.unwrap();
    for restart in [false, true] {
        let key = detached_key();
        let (a0, a1, b, expected) = pending_unlock_fixture(&key);
        let entries = if restart {
            let pending = store
                .item_body_import_many(&key, &[import(&key, "a1", &a1), import(&key, "b", &b)])
                .await
                .unwrap();
            assert_eq!(pending.state.pending, 2);
            assert!(pending.receipts.iter().all(|r| !r.applied && r.durable));
            store.close().await.unwrap();
            store = Store::open(&url).await.unwrap();
            vec![
                import(&key, "a1", &a1),
                import(&key, "a0", &a0),
                import(&key, "b", &b),
            ]
        } else {
            vec![
                import(&key, "a1", &a1),
                import(&key, "b", &b),
                import(&key, "a0", &a0),
                import(&key, "a1", &a1),
            ]
        };
        let result = store.item_body_import_many(&key, &entries).await.unwrap();
        assert_eq!(result.state.pending, 0);
        assert!(result.receipts.iter().all(|r| r.applied && r.durable));
        assert_eq!(
            result
                .receipts
                .iter()
                .map(|r| r.sequence)
                .collect::<Vec<_>>(),
            if restart {
                vec![1, 3, 2]
            } else {
                vec![1, 2, 3, 1]
            }
        );
        assert_eq!(
            result
                .receipts
                .iter()
                .map(|r| r.duplicate)
                .collect::<Vec<_>>(),
            if restart {
                vec![true, false, true]
            } else {
                vec![false, false, false, true]
            }
        );
        let snapshot = store.item_body_get(&key).await.unwrap();
        assert_eq!(
            snapshot.text.as_deref(),
            Some(body_text(&expected, &key).to_string().as_str())
        );
        assert_eq!(store.item_body_rebuild(&key).await.unwrap(), snapshot);
    }
    store.close().await.unwrap();
}
fn import(key: &ItemBodyKey, id: &str, bytes: &[u8]) -> ItemBodyImport {
    ItemBodyImport {
        key: key.clone(),
        schema_version: ITEM_BODY_SCHEMA_VERSION,
        batch_id: id.into(),
        bytes: bytes.into(),
    }
}
async fn forward_bodies(a: &Store, b: &Store, key: &ItemBodyKey) {
    let mut after = 0;
    loop {
        let page = a.item_body_page(key, after, 64).await.unwrap();
        if page.entries.is_empty() {
            break;
        }
        let entries: Vec<_> = page
            .entries
            .into_iter()
            .map(|entry| ItemBodyImport {
                key: entry.key,
                schema_version: entry.schema_version,
                batch_id: entry.batch_id,
                bytes: entry.bytes,
            })
            .collect();
        assert!(
            b.item_body_import_many(key, &entries)
                .await
                .unwrap()
                .receipts
                .iter()
                .all(|r| r.durable)
        );
        after = page.through;
    }
}
async fn forward_items(a: &Store, b: &Store, key: &ItemSpaceKey) {
    let mut after = 0;
    loop {
        let page = a.item_page(key, after, 64).await.unwrap();
        if page.entries.is_empty() {
            break;
        }
        b.item_import_many(
            key,
            &page
                .entries
                .into_iter()
                .map(|b| ItemImport {
                    batch_id: b.batch_id,
                    bytes: b.bytes,
                })
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        after = page.through;
    }
}
async fn count(store: &Store, table: &str) -> i64 {
    store
        .connection()
        .query_one(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from(Alias::new(table)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}

#[test]
fn removed_body_commands_and_unknown_create_fields_are_rejected() {
    let value = serde_json::to_value(create("doc")).unwrap();
    for body in [serde_json::Value::Null, serde_json::json!("lost text")] {
        let mut old = value.clone();
        old["body"] = body;
        assert!(serde_json::from_value::<ItemMutation>(old).is_err());
    }
    assert!(
        serde_json::from_value::<ItemMutation>(
            serde_json::json!({"op":"set_body", "item":{"id":"0@1"}, "body":"old"})
        )
        .is_err()
    );
    assert_eq!(
        serde_json::from_value::<ItemMutation>(value).unwrap(),
        create("doc")
    );
}

#[tokio::test]
async fn missing_reads_do_not_write_and_local_creation_is_empty_ready_unselected() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = detached_key();
    let missing = store.item_body_get(&key).await.unwrap();
    assert_eq!(missing.state.availability, ItemBodyAvailability::NotLoaded);
    assert_eq!(missing.state.peer_id, None);
    assert_eq!(missing.text, None);
    assert_eq!(missing.state.head, 0);
    assert!(!missing.state.selected);
    assert_eq!(store.item_body_state(&key).await.unwrap(), missing.state);
    assert!(
        store
            .item_body_page(&key, 0, 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(store.item_body_rebuild(&key).await.unwrap(), missing);
    assert_eq!(
        store.item_body_select(&key, false).await.unwrap(),
        missing.state
    );
    assert_eq!(count(&store, "weft_item_body_state").await, 0);
    assert_eq!(count(&store, "weft_item_space").await, 0);
    assert_eq!(
        store.item_snapshot(&key.space, &key.item_id).await,
        Err(ItemError::NotFound)
    );
    let made = document(&store, &key.space, "create").await;
    let body = store.item_body_get(&made).await.unwrap();
    assert_eq!(body.text.as_deref(), Some(""));
    assert_eq!(body.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(body.state.head, 1);
    assert!(!body.state.applied_version.is_empty());
    assert!(!body.state.selected);
    assert_eq!(store.item_body_state(&made).await.unwrap(), body.state);
    let item = store
        .item_snapshot(&made.space, &made.item_id)
        .await
        .unwrap();
    assert_eq!(item.item.body_ref.as_deref(), Some(made.item_id.as_str()));
    assert_eq!(item.state, store.item_state(&made.space).await.unwrap());
    assert_eq!(count(&store, "weft_item_body_update").await, 1);
    store.close().await.unwrap();
}

#[tokio::test]
async fn organization_only_import_selection_and_body_before_organization_are_independent() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let c = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&a, &space(), "create").await;
    forward_items(&a, &b, &key.space).await;
    assert_eq!(
        b.item_body_get(&key).await.unwrap().state.availability,
        ItemBodyAvailability::NotLoaded
    );
    assert_eq!(
        b.item_body_edit(&key, "early", None, "x").await,
        Err(ItemError::BodyNotReady)
    );
    let selected = b.item_body_select(&key, true).await.unwrap();
    assert!(selected.selected);
    assert_eq!(
        selected.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert_eq!(selected.head, 0);
    assert_eq!(b.item_body_state(&key).await.unwrap(), selected);
    assert_eq!(count(&b, "weft_item_body_update").await, 0);
    forward_bodies(&a, &b, &key).await;
    assert_eq!(
        b.item_body_get(&key).await.unwrap().text.as_deref(),
        Some("")
    );
    assert!(b.item_body_get(&key).await.unwrap().state.selected);
    forward_bodies(&a, &c, &key).await;
    assert!(
        c.item_get(&key.space, &key.item_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!c.item_body_get(&key).await.unwrap().state.selected);
    assert_eq!(
        c.item_body_edit(&key, "missing-item", None, "x").await,
        Err(ItemError::NotFound)
    );
    forward_items(&a, &c, &key.space).await;
    assert_eq!(c.item_body_get(&key).await.unwrap().state.head, 1);
    a.close().await.unwrap();
    b.close().await.unwrap();
    c.close().await.unwrap();
}

#[tokio::test]
async fn independent_versions_delete_retry_restore_and_persistent_selection() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("body.db").display());
    let s = Store::open(&url).await.unwrap();
    let key = document(&s, &space(), "create").await;
    let initial = s.item_body_get(&key).await.unwrap();
    assert_eq!(
        s.item_body_edit(&key, "empty-vv", Some(&[]), "x").await,
        Err(ItemError::StaleVersion)
    );
    s.item_mutate(
        &key.space,
        "rename",
        None,
        &[ItemMutation::SetTitle {
            item: ItemRef::Id(key.item_id.clone()),
            title: "new title".into(),
        }],
    )
    .await
    .unwrap();
    let edited = s
        .item_body_edit(&key, "edit", Some(&initial.state.applied_version), "持久👩🏽‍🚀")
        .await
        .unwrap();
    assert!(edited.snapshot.state.selected);
    assert_eq!(
        s.item_body_edit(&key, "edit", None, "持久👩🏽‍🚀").await,
        Err(ItemError::Conflict)
    );
    let noop = s
        .item_body_edit(&key, "no-change", None, "持久👩🏽‍🚀")
        .await
        .unwrap();
    assert_eq!(
        noop.snapshot.state.applied_version,
        edited.snapshot.state.applied_version
    );
    assert_eq!(noop.snapshot.state.head, edited.snapshot.state.head + 1);
    s.item_mutate(
        &key.space,
        "delete",
        None,
        &[ItemMutation::Delete {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await
    .unwrap();
    assert_eq!(
        s.item_body_edit(&key, "new-edit", None, "bad").await,
        Err(ItemError::InvalidMutation)
    );
    let duplicate = s
        .item_body_edit(&key, "edit", Some(&initial.state.applied_version), "持久👩🏽‍🚀")
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate && duplicate.receipt.applied && duplicate.receipt.durable);
    assert_eq!(duplicate.receipt.sequence, edited.receipt.sequence);
    assert_eq!(
        s.item_body_selected(&key.space, "", 8)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        !s.item_snapshot(&key.space, &key.item_id)
            .await
            .unwrap()
            .item
            .summary
            .alive
    );
    s.item_body_select(&key, false).await.unwrap();
    assert_eq!(
        s.item_body_get(&key).await.unwrap().text,
        edited.snapshot.text
    );
    s.item_mutate(
        &key.space,
        "restore",
        None,
        &[ItemMutation::Restore {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await
    .unwrap();
    let restored = s.item_body_get(&key).await.unwrap();
    assert_eq!(
        restored.state.applied_version,
        edited.snapshot.state.applied_version
    );
    assert!(!restored.state.selected);
    s.item_body_select(&key, true).await.unwrap();
    s.close().await.unwrap();
    let s = Store::open(&url).await.unwrap();
    assert!(s.item_body_get(&key).await.unwrap().state.selected);
    assert_eq!(
        s.item_body_get(&key).await.unwrap().text,
        edited.snapshot.text
    );
    assert!(
        s.item_body_edit(&key, "edit", Some(&initial.state.applied_version), "持久👩🏽‍🚀")
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    s.close().await.unwrap();
}

async fn atomic_import_contract(store: &Store, key: &ItemBodyKey) {
    let (first, second) = chain(key, 711);
    let (_, pending) = chain(key, 712);
    store
        .item_body_import_many(key, &[import(key, "old", &first)])
        .await
        .unwrap();
    let result = store
        .item_body_import_many(
            key,
            &[
                import(key, "second", &second),
                import(key, "old", &first),
                import(key, "second", &second),
                import(key, "pending", &pending),
                import(key, "alias", &first),
            ],
        )
        .await
        .unwrap();
    assert_eq!(result.state.head, 4);
    assert_eq!(result.state.pending, 1);
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| r.sequence)
            .collect::<Vec<_>>(),
        [2, 1, 2, 3, 4]
    );
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| r.duplicate)
            .collect::<Vec<_>>(),
        [false, true, true, false, false]
    );
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| r.applied)
            .collect::<Vec<_>>(),
        [true, true, true, false, true]
    );
    let before = store.item_body_get(key).await.unwrap();
    assert_eq!(before.text.as_deref(), Some("Bé\nA🧑🏽‍💻"));
    let page = store.item_body_page(key, 0, 64).await.unwrap();
    assert_eq!(
        page.entries
            .iter()
            .map(|e| e.batch_id.as_str())
            .collect::<Vec<_>>(),
        ["old", "second", "pending", "alias"]
    );
    let bad = LoroDoc::new();
    bad.get_map(root(key)).insert("invalid", "field").unwrap();
    let bad = bad.export(ExportMode::all_updates()).unwrap();
    for entries in [
        vec![import(key, "retry", &first), import(key, "retry", &second)],
        vec![import(key, "retry", &first), import(key, "old", &second)],
        vec![
            import(key, "retry", &first),
            import(key, "invalid", &[0; 20]),
        ],
        vec![import(key, "retry", &first), import(key, "invalid", &bad)],
    ] {
        assert!(store.item_body_import_many(key, &entries).await.is_err());
        assert_eq!(store.item_body_get(key).await.unwrap(), before);
        assert_eq!(store.item_body_page(key, 0, 64).await.unwrap(), page);
    }
    let fixed = store
        .item_body_import_many(
            key,
            &[
                import(key, "retry", &first),
                import(key, "invalid", &second),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        fixed
            .receipts
            .iter()
            .map(|r| r.sequence)
            .collect::<Vec<_>>(),
        [5, 6]
    );
    assert!(
        fixed
            .receipts
            .iter()
            .all(|r| !r.duplicate && r.applied && r.durable)
    );
    let snapshot = store.item_body_get(key).await.unwrap();
    assert_eq!(store.item_body_rebuild(key).await.unwrap(), snapshot);
}
#[tokio::test]
async fn atomic_import_preserves_raw_aliases_receipts_and_rolls_back_all_failures() {
    let s = Store::open("sqlite::memory:").await.unwrap();
    atomic_import_contract(&s, &detached_key()).await;
    s.close().await.unwrap();
}

#[tokio::test]
async fn pending_before_initialization_and_before_checkpoint_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("pending.db").display());
    let s = Store::open(&url).await.unwrap();
    let key = detached_key();
    let (dependency, pending) = chain(&key, 8800);
    let result = s
        .item_body_import_many(&key, &[import(&key, "pending", &pending)])
        .await
        .unwrap();
    assert_eq!(
        result.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert_eq!(result.state.pending, 1);
    assert!(!result.receipts[0].applied);
    assert_eq!(s.item_body_get(&key).await.unwrap().text, None);
    let (independent, _) = chain(&key, 8801);
    for n in 0..35 {
        s.item_body_import_many(
            &key,
            &[import(&key, &format!("independent-{n}"), &independent)],
        )
        .await
        .unwrap();
    }
    let before = s.item_body_get(&key).await.unwrap();
    assert_eq!(before.state.pending, 1);
    assert_eq!(before.state.availability, ItemBodyAvailability::Ready);
    s.close().await.unwrap();
    let s = Store::open(&url).await.unwrap();
    assert_eq!(s.item_body_get(&key).await.unwrap(), before);
    assert_eq!(s.item_body_rebuild(&key).await.unwrap(), before);
    let accepted = s
        .item_body_import_many(&key, &[import(&key, "dependency", &dependency)])
        .await
        .unwrap();
    assert_eq!(accepted.state.pending, 0);
    let retry = s
        .item_body_import_many(&key, &[import(&key, "pending", &pending)])
        .await
        .unwrap();
    assert!(retry.receipts[0].duplicate && retry.receipts[0].applied);
    assert_eq!(retry.receipts[0].sequence, 1);
    s.close().await.unwrap();
}

#[tokio::test]
async fn contextual_batches_reject_cross_item_schema_root_type_and_fields() {
    let s = Store::open("sqlite::memory:").await.unwrap();
    let key = detached_key();
    let other = detached_key();
    let (raw, delta) = chain(&key, 700);
    let mut wrong = import(&key, "wrong", &delta);
    wrong.schema_version += 1;
    assert_eq!(
        s.item_body_import_many(&key, &[wrong]).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(
        s.item_body_import_many(&other, &[import(&key, "cross", &delta)])
            .await,
        Err(ItemError::InvalidBatch)
    );
    // A relabelled full update also fails the immutable root context check.
    assert_eq!(
        s.item_body_import_many(&other, &[import(&other, "cross", &raw)])
            .await,
        Err(ItemError::Schema)
    );
    for mode in 0..4 {
        let doc = LoroDoc::new();
        if mode == 0 {
            doc.get_text(root(&key)).insert(0, "wrong type").unwrap();
        } else {
            let map = doc.get_map(root(&key));
            map.insert_container("text", LoroText::new()).unwrap();
            if mode == 1 {
                map.insert("extra", "bad").unwrap();
            }
            if mode == 2 {
                doc.get_text(root(&key))
                    .insert(0, "same-name wrong type")
                    .unwrap();
            }
            if mode == 3 {
                doc.get_map("other-root").insert("x", 1).unwrap();
            }
        }
        let invalid = doc.export(ExportMode::all_updates()).unwrap();
        assert_eq!(
            s.item_body_import_many(&key, &[import(&key, "invalid", &invalid)])
                .await,
            Err(ItemError::Schema)
        );
        assert_eq!(
            s.item_body_get(&key).await.unwrap().state.availability,
            ItemBodyAvailability::NotLoaded
        );
    }
    assert_eq!(count(&s, "weft_item_body_state").await, 0);
    s.close().await.unwrap();
}

#[tokio::test]
async fn offline_unicode_edits_merge_and_forward_through_unselected_relay() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let c = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&a, &space(), "create").await;
    a.item_body_edit(&key, "seed", None, "中心🦀")
        .await
        .unwrap();
    forward_items(&a, &b, &key.space).await;
    forward_bodies(&a, &b, &key).await;
    a.item_body_edit(&key, "a", None, "左/中心🦀")
        .await
        .unwrap();
    b.item_body_edit(&key, "b", None, "中心🦀/右")
        .await
        .unwrap();
    forward_bodies(&a, &c, &key).await;
    forward_bodies(&b, &c, &key).await;
    forward_bodies(&c, &a, &key).await;
    forward_bodies(&c, &b, &key).await;
    for s in [&a, &b, &c] {
        assert_eq!(
            s.item_body_get(&key).await.unwrap().text.as_deref(),
            Some("左/中心🦀/右")
        );
    }
    assert!(!c.item_body_get(&key).await.unwrap().state.selected);
    assert!(
        c.item_body_selected(&key.space, "", 8)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
    c.close().await.unwrap();
}

#[tokio::test]
async fn selected_keysets_are_scoped_bounded_and_include_deleted_items() {
    let s = Store::open("sqlite::memory:").await.unwrap();
    let space = space();
    let mut keys = Vec::new();
    for n in 0..5 {
        let key = document(&s, &space, &format!("create-{n}")).await;
        s.item_body_select(&key, true).await.unwrap();
        keys.push(key);
    }
    s.item_mutate(
        &space,
        "delete",
        None,
        &[ItemMutation::Delete {
            item: ItemRef::Id(keys[0].item_id.clone()),
        }],
    )
    .await
    .unwrap();
    let mut after = String::new();
    let mut ids = Vec::new();
    loop {
        let page = s.item_body_selected(&space, &after, 2).await.unwrap();
        assert!(page.entries.len() <= 2);
        ids.extend(page.entries.iter().map(|e| e.key.item_id.clone()));
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    ids.sort();
    let mut expected: Vec<_> = keys.into_iter().map(|k| k.item_id).collect();
    expected.sort();
    assert_eq!(ids, expected);
    assert_eq!(
        s.item_body_selected(
            &ItemSpaceKey {
                app_id: "other".into(),
                ..space.clone()
            },
            &after,
            2
        )
        .await,
        Err(ItemError::InvalidPage)
    );
    assert_eq!(
        s.item_body_selected(&space, "", 0).await,
        Err(ItemError::InvalidPage)
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn body_size_version_key_and_batch_limits_preserve_state_and_ids() {
    let s = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&s, &space(), "create").await;
    let before = s.item_body_get(&key).await.unwrap();
    for text in ["x".repeat(MAX_ITEM_BODY_BYTES + 1), "nul\0text".into()] {
        assert!(s.item_body_edit(&key, "retry", None, &text).await.is_err());
    }
    for vv in [
        vec![ItemPeerVersion {
            peer_id: 1,
            counter: 0,
        }],
        vec![
            ItemPeerVersion {
                peer_id: 2,
                counter: 1,
            },
            ItemPeerVersion {
                peer_id: 1,
                counter: 1,
            },
        ],
    ] {
        assert_eq!(
            s.item_body_edit(&key, "retry", Some(&vv), "x").await,
            Err(ItemError::InvalidVersion)
        );
    }
    assert_eq!(s.item_body_get(&key).await.unwrap(), before);
    let full = "x".repeat(MAX_ITEM_BODY_BYTES);
    let edited = s.item_body_edit(&key, "retry", None, &full).await.unwrap();
    assert_eq!(edited.snapshot.text.as_deref(), Some(full.as_str()));
    assert_eq!(
        s.item_body_import_many(&key, &[]).await,
        Err(ItemError::InvalidBatch)
    );
    let page = s.item_body_page(&key, 0, 64).await.unwrap();
    let batch = &page.entries[0];
    let entry = import(&key, &batch.batch_id, &batch.bytes);
    assert_eq!(
        s.item_body_import_many(&key, &vec![entry; 65]).await,
        Err(ItemError::Capacity)
    );
    assert_eq!(
        s.item_body_page(&key, u64::MAX, 64).await,
        Err(ItemError::InvalidPage)
    );
    assert_eq!(
        s.item_body_page(&key, 0, 65).await,
        Err(ItemError::InvalidPage)
    );
    let bad = ItemBodyKey {
        item_id: "not-a-graph-id".into(),
        ..key.clone()
    };
    assert_eq!(s.item_body_get(&bad).await, Err(ItemError::InvalidKey));
    s.close().await.unwrap();
}

#[tokio::test]
async fn import_page_bounds_charge_repeated_input_before_parsing_or_writing() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = detached_key();
    let (raw, _) = chain(&key, 730);
    let entries = vec![import(&key, "same", &raw); MAX_ITEM_IMPORT_BATCHES];
    let accepted = store.item_body_import_many(&key, &entries).await.unwrap();
    assert_eq!(accepted.state.head, 1);
    assert_eq!(accepted.receipts.len(), MAX_ITEM_IMPORT_BATCHES);
    assert!(!accepted.receipts[0].duplicate);
    assert!(
        accepted.receipts[1..]
            .iter()
            .all(|r| r.duplicate && r.sequence == 1)
    );
    let before = store.item_body_get(&key).await.unwrap();
    let page = store.item_body_page(&key, 0, 64).await.unwrap();
    assert_eq!(
        store
            .item_body_import_many(&key, &vec![entries[0].clone(); MAX_ITEM_IMPORT_BATCHES + 1])
            .await,
        Err(ItemError::Capacity)
    );
    assert_eq!(
        store
            .item_body_import_many(
                &key,
                &[import(&key, "retry", &vec![0; MAX_ITEM_BATCH_BYTES + 1])]
            )
            .await,
        Err(ItemError::Capacity)
    );
    let limit = vec![0; MAX_ITEM_BATCH_BYTES];
    assert_eq!(MAX_ITEM_PAGE_BYTES, 2 * MAX_ITEM_BATCH_BYTES);
    assert_eq!(
        store
            .item_body_import_many(
                &key,
                &[import(&key, "retry", &limit), import(&key, "retry", &limit)]
            )
            .await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(
        store
            .item_body_import_many(
                &key,
                &[
                    import(&key, "retry", &limit),
                    import(&key, "retry", &limit),
                    import(&key, "retry", &[0])
                ]
            )
            .await,
        Err(ItemError::Capacity)
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    assert_eq!(store.item_body_page(&key, 0, 64).await.unwrap(), page);
    let retry = store
        .item_body_import_many(&key, &[import(&key, "retry", &raw)])
        .await
        .unwrap();
    assert!(!retry.receipts[0].duplicate);
    assert_eq!(retry.receipts[0].sequence, 2);
    store.close().await.unwrap();
}

#[tokio::test]
async fn external_store_revalidates_warm_body_without_notifications() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("shared.db").display());
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let key = document(&a, &space(), "create").await;
    let first = a.item_body_edit(&key, "one", None, "seed").await.unwrap();
    let page = a.item_body_page(&key, 0, 64).await.unwrap();
    b.item_body_import_many(&key, &[import(&key, "alias", &page.entries[1].bytes)])
        .await
        .unwrap();
    let second = b
        .item_body_edit(
            &key,
            "two",
            Some(&first.snapshot.state.applied_version),
            "seed-b",
        )
        .await
        .unwrap();
    assert_eq!(
        a.item_body_edit(
            &key,
            "stale",
            Some(&first.snapshot.state.applied_version),
            "lost"
        )
        .await,
        Err(ItemError::StaleVersion)
    );
    let third = a
        .item_body_edit(
            &key,
            "three",
            Some(&second.snapshot.state.applied_version),
            "seed-b-a",
        )
        .await
        .unwrap();
    assert_eq!(b.item_body_rebuild(&key).await.unwrap(), third.snapshot);
    assert!(
        a.item_body_edit(&key, "one", None, "seed")
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_atomic_import_and_same_body_conditional_writers() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    atomic_import_contract(&a, &detached_key()).await;
    let key = document(&a, &space(), "create").await;
    let initial = a.item_body_get(&key).await.unwrap();
    let (left, right) = tokio::join!(
        a.item_body_edit(&key, "a", Some(&initial.state.applied_version), "a"),
        b.item_body_edit(&key, "b", Some(&initial.state.applied_version), "b")
    );
    assert!(matches!(
        (&left, &right),
        (Ok(_), Err(ItemError::StaleVersion)) | (Err(ItemError::StaleVersion), Ok(_))
    ));
    let (left, right) = tokio::join!(
        a.item_body_edit(&key, "same", None, "same"),
        b.item_body_edit(&key, "same", None, "same")
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.receipt.batch_id, right.receipt.batch_id);
    assert_ne!(left.receipt.duplicate, right.receipt.duplicate);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_body_cache_revalidates_external_writer_and_sqlite_sync() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let sqlite = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&a, &space(), "create").await;
    let first = a.item_body_edit(&key, "one", None, "seed").await.unwrap();
    let second = b
        .item_body_edit(
            &key,
            "two",
            Some(&first.snapshot.state.applied_version),
            "seed-b",
        )
        .await
        .unwrap();
    assert_eq!(first.snapshot.state.peer_id, second.snapshot.state.peer_id);
    assert_eq!(
        a.item_body_edit(
            &key,
            "stale",
            Some(&first.snapshot.state.applied_version),
            "lost"
        )
        .await,
        Err(ItemError::StaleVersion)
    );
    let third = a
        .item_body_edit(
            &key,
            "three",
            Some(&second.snapshot.state.applied_version),
            "seed-b-a",
        )
        .await
        .unwrap();
    assert_eq!(b.item_body_get(&key).await.unwrap(), third.snapshot);
    forward_items(&a, &sqlite, &key.space).await;
    forward_bodies(&b, &sqlite, &key).await;
    assert_ne!(
        sqlite.item_body_get(&key).await.unwrap().state.peer_id,
        third.snapshot.state.peer_id
    );
    sqlite
        .item_body_edit(&key, "sqlite", None, "seed-b-a-sqlite")
        .await
        .unwrap();
    forward_bodies(&sqlite, &a, &key).await;
    let after = b
        .item_body_edit(&key, "after-remote", None, "all replicas")
        .await
        .unwrap();
    forward_bodies(&b, &sqlite, &key).await;
    assert_eq!(
        sqlite.item_body_get(&key).await.unwrap().text,
        after.snapshot.text
    );
    assert_eq!(a.item_body_rebuild(&key).await.unwrap(), after.snapshot);
    assert!(
        b.item_body_edit(&key, "one", None, "seed")
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    let imports_key = detached_key();
    let (raw, _) = chain(&imports_key, 902);
    let entries = [import(&imports_key, "same", &raw)];
    let (one, two) = tokio::join!(
        a.item_body_import_many(&imports_key, &entries),
        b.item_body_import_many(&imports_key, &entries)
    );
    let one = one.unwrap();
    let two = two.unwrap();
    assert_eq!(one.state, two.state);
    assert_ne!(one.receipts[0].duplicate, two.receipts[0].duplicate);
    assert_eq!(one.receipts[0].sequence, two.receipts[0].sequence);
    a.close().await.unwrap();
    b.close().await.unwrap();
    sqlite.close().await.unwrap();
}

#[tokio::test]
async fn raw_history_and_batch_capacity_are_durable_and_failed_pages_leave_no_ids() {
    let s = Store::open("sqlite::memory:").await.unwrap();
    let key = detached_key();
    let source = LoroDoc::new();
    source.set_peer_id(702).unwrap();
    source
        .get_map(root(&key))
        .insert_container("text", LoroText::new())
        .unwrap();
    let raw = source.export(ExportMode::all_updates()).unwrap();
    let capacity = MAX_ITEM_BODY_BATCHES.min(MAX_ITEM_BODY_HISTORY_BYTES / raw.len());
    let mut accepted = 0;
    while accepted < capacity {
        let count = (capacity - accepted).min(MAX_ITEM_IMPORT_BATCHES);
        let entries: Vec<_> = (accepted..accepted + count)
            .map(|n| import(&key, &format!("copy-{n}"), &raw))
            .collect();
        s.item_body_import_many(&key, &entries).await.unwrap();
        accepted += count;
    }
    let before = s.item_body_get(&key).await.unwrap();
    assert_eq!(before.state.head, capacity as u64);
    assert_eq!(
        s.item_body_import_many(&key, &[import(&key, "overflow", &raw)])
            .await,
        Err(ItemError::Capacity)
    );
    assert_eq!(s.item_body_get(&key).await.unwrap(), before);
    assert!(
        s.item_body_import_many(&key, &[import(&key, "copy-0", &raw)])
            .await
            .unwrap()
            .receipts[0]
            .duplicate
    );
    assert_eq!(s.item_body_rebuild(&key).await.unwrap(), before);
    let mut after = 0;
    loop {
        let page = s.item_body_page(&key, after, 64).await.unwrap();
        assert!(page.entries.len() <= 64);
        assert!(page.entries.iter().map(|e| e.bytes.len()).sum::<usize>() <= MAX_ITEM_PAGE_BYTES);
        if page.entries.is_empty() {
            break;
        }
        assert!(page.entries.iter().all(|e| e.batch_id != "overflow"));
        assert_eq!(page.entries[0].sequence, after + 1);
        after = page.through;
    }
    assert_eq!(after, before.state.head);
    s.close().await.unwrap();
}
