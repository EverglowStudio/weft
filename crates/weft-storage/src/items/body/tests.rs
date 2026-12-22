use super::*;
use sea_orm::{
    PaginatorTrait,
    sea_query::{Alias, Table},
};

pub(super) async fn document(store: &Store, name: &str) -> ItemBodyKey {
    let space = ItemSpaceKey {
        app_id: "body-tests".into(),
        workspace_id: name.into(),
    };
    let result = store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "doc".into(),
                kind: ItemContentKind::Text,
                types: vec![],
                title: "title".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    ItemBodyKey {
        space,
        item_id: result.created_items["doc"].clone(),
    }
}
pub(super) fn entry(key: &ItemBodyKey, id: &str, raw: &[u8]) -> ItemBodyImport {
    ItemBodyImport {
        key: key.clone(),
        schema_version: ITEM_BODY_SCHEMA_VERSION,
        batch_id: id.into(),
        bytes: raw.into(),
    }
}
pub(super) async fn saved(store: &Store, key: &ItemBodyKey) -> body_state::Model {
    body_state::Entity::find_by_id(pk(key))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
}

#[test]
fn command_and_raw_digests_bind_scope_schema_fields_and_optional_version() {
    let key = ItemBodyKey {
        space: ItemSpaceKey {
            app_id: "a".into(),
            workspace_id: "b".into(),
        },
        item_id: uuid::Uuid::now_v7().to_string(),
    };
    let empty = crdt::encode_version(&[]).unwrap();
    let digest = command_digest(&key, "cmd", None, "你好é");
    assert_eq!(digest.len(), 32);
    assert_ne!(digest, command_digest(&key, "cmd", Some(&empty), "你好é"));
    for other in [
        ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "ab".into(),
                workspace_id: "".into(),
            },
            ..key.clone()
        },
        ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "a".into(),
                workspace_id: "bc".into(),
            },
            ..key.clone()
        },
        ItemBodyKey {
            item_id: uuid::Uuid::now_v7().to_string(),
            ..key.clone()
        },
    ] {
        assert_ne!(digest, command_digest(&other, "cmd", None, "你好é"));
        assert_ne!(raw_hash(&key, b"raw"), raw_hash(&other, b"raw"));
        assert_ne!(
            checkpoint_hash(&key, 1, b"raw"),
            checkpoint_hash(&other, 1, b"raw")
        );
    }
    assert_ne!(
        command_digest(&key, "a", None, "bc"),
        command_digest(&key, "ab", None, "c")
    );
    assert_ne!(raw_hash(&key, b"raw"), checkpoint_hash(&key, 1, b"raw"));
}

#[tokio::test]
async fn fixed_size_receipts_and_cache_eviction_preserve_long_body_and_retry() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "long").await;
    let original = store.item_body_get(&key).await.unwrap();
    let text = "a".repeat(MAX_ITEM_BODY_BYTES);
    let first = store
        .item_body_edit(&key, "long", Some(&original.state.applied_version), &text)
        .await
        .unwrap();
    for n in 0..10 {
        let other = document(&store, &format!("evict-{n}")).await;
        store
            .item_body_edit(&other, "warm", None, "other")
            .await
            .unwrap();
    }
    let retry = store
        .item_body_edit(&key, "long", Some(&original.state.applied_version), &text)
        .await
        .unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.snapshot, first.snapshot);
    let next = store
        .item_body_edit(
            &key,
            "next",
            Some(&first.snapshot.state.applied_version),
            &(text.clone() + ""),
        )
        .await
        .unwrap();
    assert_eq!(
        next.snapshot.state.applied_version,
        first.snapshot.state.applied_version
    );
    let rows = updates(&key).all(&store.connection).await.unwrap();
    assert!(
        rows.iter()
            .filter_map(|r| r.command_digest.as_ref())
            .all(|d| d.len() == 32)
    );
    assert_eq!(rows.iter().filter(|r| r.command_id.is_some()).count(), 2);
    assert_eq!(store.item_body_rebuild(&key).await.unwrap(), next.snapshot);
    store.close().await.unwrap();
}

#[tokio::test]
async fn warm_candidates_and_cold_checkpoint_tails_preserve_pending_on_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("cache.db").display());
    let store = Store::open(&url).await.unwrap();
    let key = document(&store, "cache-tail").await;
    let first = store
        .item_body_edit(&key, "seed", None, "seed")
        .await
        .unwrap();
    for n in 0..33 {
        store
            .item_body_edit(&key, &format!("edit-{n}"), None, &format!("text-{n}"))
            .await
            .unwrap();
    }
    let row = saved(&store, &key).await;
    assert_eq!(row.head, 35);
    assert_eq!(row.checkpoint_head, 32);
    assert_eq!(store.body_cache_guard().metrics(), (1, 33, 1, 1));
    let before = store.item_body_get(&key).await.unwrap();
    let page = store.item_body_page(&key, 0, 64).await.unwrap();
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    assert_eq!(store.item_body_state(&key).await.unwrap(), before.state);
    assert_eq!(store.body_cache_guard().metrics(), (0, 0, 0, 0));
    store
        .item_body_edit(&key, "cold", Some(&before.state.applied_version), "cold")
        .await
        .unwrap();
    assert_eq!(store.body_cache_guard().metrics(), (1, 0, 1, 3));
    let after = store.item_body_page(&key, 0, 64).await.unwrap();
    assert_eq!(
        &after.entries[..page.entries.len()],
        page.entries.as_slice()
    );
    let source = LoroDoc::new();
    source.set_peer_id(887700).unwrap();
    let text = source
        .get_map(root_name(&key).unwrap())
        .insert_container("text", LoroText::new())
        .unwrap();
    text.insert(0, "dependency").unwrap();
    source.commit();
    let dependency = source.export(ExportMode::all_updates()).unwrap();
    let vv = source.oplog_vv();
    text.insert(0, "pending ").unwrap();
    let pending = source.export(ExportMode::updates(&vv)).unwrap();
    let imported = store
        .item_body_import_many(&key, &[entry(&key, "pending", &pending)])
        .await
        .unwrap();
    assert_eq!(imported.state.pending, 1);
    for n in 0..8 {
        let other = document(&store, &format!("evict-pending-{n}")).await;
        store
            .item_body_edit(&other, "edit", None, "other")
            .await
            .unwrap();
        assert!(store.body_cache_guard().metrics().0 <= 8);
    }
    let restores = store.body_cache_guard().metrics().2;
    let unlocked = store
        .item_body_import_many(&key, &[entry(&key, "dependency", &dependency)])
        .await
        .unwrap();
    assert_eq!(unlocked.state.pending, 0);
    assert_eq!(store.body_cache_guard().metrics().2, restores + 1);
    let retry = store
        .item_body_edit(&key, "seed", None, "seed")
        .await
        .unwrap();
    assert!(retry.receipt.duplicate && retry.receipt.applied);
    assert_eq!(retry.receipt.sequence, first.receipt.sequence);
    assert_eq!(retry.snapshot.state, unlocked.state);
    store.close().await.unwrap();
}

#[tokio::test]
async fn projection_and_checkpoint_corruption_require_rebuild_even_after_warm_edit() {
    for fault in 0..3 {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = document(&store, "repair").await;
        let edited = store
            .item_body_edit(&key, "one", None, "正文🦀")
            .await
            .unwrap();
        store.item_body_rebuild(&key).await.unwrap();
        let before = saved(&store, &key).await;
        let mut active: body_state::ActiveModel = before.clone().into();
        match fault {
            0 => active.text = Set(Some("wrong".into())),
            1 => {
                active.checkpoint_hash = Set(vec![0; 32]);
                store.body_cache_guard().invalidate(&key);
            }
            _ => active.applied_version = Set(crdt::encode_version(&[]).unwrap()),
        }
        active.update(&store.connection).await.unwrap();
        assert_eq!(
            store.item_body_edit(&key, "retry", None, "new").await,
            Err(ItemError::Schema)
        );
        let repaired = store.item_body_rebuild(&key).await.unwrap();
        assert_eq!(repaired, edited.snapshot);
        assert!(
            store
                .item_body_edit(&key, "retry", Some(&repaired.state.applied_version), "new")
                .await
                .is_ok()
        );
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn history_corruption_is_checked_on_new_work_but_pure_retries_check_requested_rows() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "corruption").await;
    store
        .item_body_edit(&key, "one", None, "one")
        .await
        .unwrap();
    store
        .item_body_edit(&key, "two", None, "two")
        .await
        .unwrap();
    store.item_body_rebuild(&key).await.unwrap();
    let page = store.item_body_page(&key, 0, 64).await.unwrap();
    let before = store.item_body_get(&key).await.unwrap();
    let row = updates(&key)
        .order_by_asc(body_update::Column::Sequence)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut active: body_update::ActiveModel = row.into();
    active.raw = Set(vec![0; 20]);
    active.update(&store.connection).await.unwrap();
    let requested = &page.entries[2];
    let retried = store
        .item_body_import_many(&key, &[entry(&key, &requested.batch_id, &requested.bytes)])
        .await
        .unwrap();
    assert!(retried.receipts[0].duplicate && retried.receipts[0].applied);
    assert_eq!(
        store.item_body_edit(&key, "fresh", None, "new").await,
        Err(ItemError::Schema)
    );
    assert_eq!(
        store
            .item_body_import_many(&key, &[entry(&key, "alias", &requested.bytes)])
            .await,
        Err(ItemError::Schema)
    );
    assert_eq!(store.item_body_rebuild(&key).await, Err(ItemError::Schema));
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    let requested_row = updates(&key)
        .filter(body_update::Column::BatchId.eq(&requested.batch_id))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut active: body_update::ActiveModel = requested_row.into();
    active.raw_hash = Set(vec![0; 32]);
    active.update(&store.connection).await.unwrap();
    assert_eq!(
        store
            .item_body_import_many(&key, &[entry(&key, &requested.batch_id, &requested.bytes)])
            .await,
        Err(ItemError::Schema)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn corrupted_command_digest_is_rejected_before_duplicate_ack() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "receipt").await;
    store
        .item_body_edit(&key, "cmd", None, "text")
        .await
        .unwrap();
    let row = updates(&key)
        .filter(body_update::Column::CommandId.eq("cmd"))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut active: body_update::ActiveModel = row.into();
    active.command_digest = Set(Some(vec![0; 31]));
    active.update(&store.connection).await.unwrap();
    assert_eq!(
        store.item_body_edit(&key, "cmd", None, "text").await,
        Err(ItemError::Schema)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sql_failure_discards_candidate_and_rolls_back_raw_receipt_projection_checkpoint() {
    for stage in 0..3 {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = document(&store, "rollback").await;
        let before = store
            .item_body_edit(&key, "warm", None, "original")
            .await
            .unwrap()
            .snapshot;
        let page = store.item_body_page(&key, 0, 64).await.unwrap();
        let saved_before = saved(&store, &key).await;
        let tx = persistence::begin_transaction(&store).await.unwrap();
        let result: ItemResult<((), Option<Retained>)> = async {
            let mut row = lock_body(&tx, &key, false).await?.unwrap();
            let journal = Journal::load(&tx, &row).await?;
            let doc = store.body_candidate(&tx, &row, &journal, false).await?;
            doc.set_peer_id(row.peer_id.parse().unwrap()).unwrap();
            let before = doc.oplog_vv();
            let Some(loro::ValueOrContainer::Container(loro::Container::Text(text))) =
                doc.get_map(root_name(&key)?).get("text")
            else {
                panic!()
            };
            text.insert(0, "candidate").unwrap();
            doc.commit();
            let raw = doc.export(ExportMode::updates(&before)).unwrap();
            let digest = command_digest(&key, "retry", None, "candidateoriginal");
            let batch = append(
                &tx,
                &mut row,
                "fault",
                &raw,
                (stage >= 1).then_some(("retry", digest.as_slice())),
            )
            .await?;
            if stage >= 2 {
                finalize(&tx, &mut row, &doc, true).await?;
            }
            // Fail after real writes using the same primary key, without hooks or raw SQL.
            let active: body_update::ActiveModel = batch.into();
            body_update::Entity::insert(active)
                .exec_without_returning(&tx)
                .await?;
            panic!("duplicate primary key unexpectedly succeeded")
        }
        .await;
        assert!(matches!(
            store.finish_body(&key, tx, result).await,
            Err(ItemError::Database(_))
        ));
        assert_eq!(store.item_body_get(&key).await.unwrap(), before);
        assert_eq!(store.item_body_page(&key, 0, 64).await.unwrap(), page);
        assert_eq!(saved(&store, &key).await, saved_before);
        let retried = store
            .item_body_edit(&key, "retry", None, "candidateoriginal")
            .await
            .unwrap();
        assert!(!retried.receipt.duplicate);
        assert_eq!(
            store.item_body_rebuild(&key).await.unwrap(),
            retried.snapshot
        );
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn organization_and_all_new_bodies_rollback_when_body_sql_fails() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let space = ItemSpaceKey {
        app_id: "atomic-create".into(),
        workspace_id: "scope".into(),
    };
    store
        .connection
        .execute(
            Table::alter()
                .table(Alias::new("weft_item_body_update"))
                .rename_column(Alias::new("raw"), Alias::new("unavailable_raw")),
        )
        .await
        .unwrap();
    let mutations: Vec<_> = (0..2)
        .map(|n| ItemMutation::Create {
            temp_id: format!("d{n}"),
            kind: if n == 0 {
                ItemContentKind::Text
            } else {
                ItemContentKind::Structured
            },
            types: vec![],
            title: String::new(),
            properties: Default::default(),
            file: None,
        })
        .collect();
    assert!(matches!(
        store.item_mutate(&space, "retry", None, &mutations).await,
        Err(ItemError::Database(_))
    ));
    assert_eq!(
        super::super::entities::space::Entity::find()
            .count(&store.connection)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        item::Entity::find().count(&store.connection).await.unwrap(),
        0
    );
    assert_eq!(
        body_state::Entity::find()
            .count(&store.connection)
            .await
            .unwrap(),
        0
    );
    store
        .connection
        .execute(
            Table::alter()
                .table(Alias::new("weft_item_body_update"))
                .rename_column(Alias::new("unavailable_raw"), Alias::new("raw")),
        )
        .await
        .unwrap();
    let result = store
        .item_mutate(&space, "retry", None, &mutations)
        .await
        .unwrap();
    assert_eq!(result.created_items.len(), 2);
    assert_eq!(
        body_state::Entity::find()
            .count(&store.connection)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        body_update::Entity::find()
            .count(&store.connection)
            .await
            .unwrap(),
        2
    );
    for (temp_id, item_id) in &result.created_items {
        let snapshot = store
            .item_body_get(&ItemBodyKey {
                space: space.clone(),
                item_id: item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(snapshot.state.availability, ItemBodyAvailability::Ready);
        if temp_id == "d0" {
            assert_eq!(snapshot.text.as_deref(), Some(""));
            assert_eq!(snapshot.structured, None);
        } else {
            assert_eq!(snapshot.text, None);
            assert_eq!(
                snapshot.structured,
                Some(ItemBodyValue::Map(Default::default()))
            );
        }
        assert!(!snapshot.state.selected);
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_raw_operations_and_pending_peers_keep_capacity_across_checkpoint() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "operations").await;
    let source = LoroDoc::new();
    source.set_peer_id(8890).unwrap();
    let text = source
        .get_map(root_name(&key).unwrap())
        .insert_container("text", LoroText::new())
        .unwrap();
    // Keep approximately 32 durable copies so the test reaches the current
    // operation ceiling without a quadratic thousands-of-receipts fixture.
    text.insert(0, &"a".repeat((MAX_ITEM_BODY_OPERATIONS / 32) as usize))
        .unwrap();
    source.commit();
    let raw = source.export(ExportMode::all_updates()).unwrap();
    let mut accepted = 0;
    loop {
        match store
            .item_body_import_many(&key, &[entry(&key, &format!("copy-{accepted}"), &raw)])
            .await
        {
            Ok(_) => accepted += 1,
            Err(ItemError::Capacity) => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(accepted > 1);
    let before = store.item_body_rebuild(&key).await.unwrap();
    store.body_cache_guard().invalidate(&key);
    assert_eq!(
        store
            .item_body_import_many(&key, &[entry(&key, "overflow", &raw)])
            .await,
        Err(ItemError::Capacity)
    );
    assert!(
        store
            .item_body_import_many(&key, &[entry(&key, "copy-0", &raw)])
            .await
            .unwrap()
            .receipts[0]
            .duplicate
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    let pending_key = ItemBodyKey {
        item_id: uuid::Uuid::now_v7().to_string(),
        space: key.space.clone(),
    };
    for peer in 0..MAX_ITEM_BODY_PEERS {
        let source = LoroDoc::new();
        source.set_peer_id(peer as u64).unwrap();
        let text = source
            .get_map(root_name(&pending_key).unwrap())
            .insert_container("text", LoroText::new())
            .unwrap();
        text.insert(0, "base").unwrap();
        source.commit();
        let vv = source.oplog_vv();
        text.insert(0, "pending").unwrap();
        source.commit();
        let raw = source.export(ExportMode::updates(&vv)).unwrap();
        store
            .item_body_import_many(
                &pending_key,
                &[entry(&pending_key, &format!("p{peer}"), &raw)],
            )
            .await
            .unwrap();
    }
    let before = store.item_body_rebuild(&pending_key).await.unwrap();
    assert_eq!(before.state.pending, MAX_ITEM_BODY_PEERS as u32);
    store.body_cache_guard().invalidate(&pending_key);
    let extra = LoroDoc::new();
    extra.set_peer_id(999).unwrap();
    extra
        .get_map(root_name(&pending_key).unwrap())
        .insert_container("text", LoroText::new())
        .unwrap();
    let raw = extra.export(ExportMode::all_updates()).unwrap();
    assert_eq!(
        store
            .item_body_import_many(&pending_key, &[entry(&pending_key, "over-peer", &raw)])
            .await,
        Err(ItemError::Capacity)
    );
    assert_eq!(store.item_body_get(&pending_key).await.unwrap(), before);
    store.close().await.unwrap();
}

#[tokio::test]
async fn old_body_schema_and_missing_digest_columns_are_rejected() {
    for fault in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("old.db").display());
        let store = Store::open(&url).await.unwrap();
        let key = document(&store, "schema").await;
        if fault != 0 {
            store
                .connection
                .execute(
                    Table::alter()
                        .table(Alias::new(if fault == 1 {
                            "weft_item_body_update"
                        } else {
                            "weft_item_body_state"
                        }))
                        .rename_column(
                            Alias::new(if fault == 1 { "raw_hash" } else { "structured" }),
                            Alias::new("old_column"),
                        ),
                )
                .await
                .unwrap();
        } else {
            let mut row: body_state::ActiveModel = saved(&store, &key).await.into();
            row.schema_version = Set(1);
            row.update(&store.connection).await.unwrap();
        }
        store.close().await.unwrap();
        assert!(matches!(
            Store::open(&url).await,
            Err(crate::StoreError::Schema)
        ));
    }
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_existing_bodies_share_writer_fence_and_isolate_space_and_body_locks() {
    use sea_orm::TransactionTrait;
    use std::time::Duration;
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let workspace = uuid::Uuid::now_v7().to_string();
    let key = document(&a, &workspace).await;
    let other = document(&a, &workspace).await;
    assert_ne!(key.item_id, other.item_id);
    let held = a.connection.begin().await.unwrap();
    // An independent write shares the writer fence. An exclusive metadata
    // lock would simulate an epoch promotion, which must block all writers.
    a.verify_writer_fence(&held).await.unwrap();
    lock_item(&held, &key)
        .await
        .unwrap()
        .expect("existing item");
    lock_body(&held, &key, false)
        .await
        .unwrap()
        .expect("existing body");
    super::super::entities::space::Entity::find_by_id((
        key.space.app_id.clone(),
        key.space.workspace_id.clone(),
    ))
    .lock_exclusive()
    .one(&held)
    .await
    .unwrap()
    .expect("existing space");
    let written = tokio::time::timeout(
        Duration::from_secs(5),
        b.item_body_edit(&other, "independent", None, "not blocked"),
    )
    .await
    .expect("unrelated body must share the fence without waiting on space or another Item/body")
    .unwrap();
    assert!(written.receipt.durable);
    tokio::time::timeout(Duration::from_secs(5), async {
        assert!(!b.item_body_select(&other, false).await.unwrap().selected);
        let page = b.item_body_page(&other, 0, 64).await.unwrap();
        assert_eq!(page.through, written.snapshot.state.head);
        let imported = b
            .item_body_import_many(
                &other,
                &[entry(
                    &other,
                    "independent-import",
                    &page.entries.last().unwrap().bytes,
                )],
            )
            .await
            .unwrap();
        assert!(!imported.receipts[0].duplicate);
        assert_eq!(imported.state.head, page.through + 1);
        let rebuilt = b.item_body_rebuild(&other).await.unwrap();
        assert_eq!(rebuilt.state, imported.state);
        assert_eq!(rebuilt.text, written.snapshot.text);
        assert!(b.item_body_select(&other, true).await.unwrap().selected);

        // Body-first replication may create a row before its Item is present.
        // Neither creating that row nor rebuilding it needs the lifecycle fence.
        let detached = ItemBodyKey {
            space: other.space.clone(),
            item_id: uuid::Uuid::now_v7().to_string(),
        };
        let source = LoroDoc::new();
        let text = source
            .get_map(root_name(&detached).unwrap())
            .insert_container("text", LoroText::new())
            .unwrap();
        text.insert(0, "body before Item").unwrap();
        let raw = source.export(ExportMode::all_updates()).unwrap();
        let imported = b
            .item_body_import_many(&detached, &[entry(&detached, "detached", &raw)])
            .await
            .unwrap();
        assert!(imported.receipts[0].durable);
        assert!(!imported.receipts[0].duplicate);
        let rebuilt = b.item_body_rebuild(&detached).await.unwrap();
        assert_eq!(rebuilt.state, imported.state);
        assert_eq!(rebuilt.text.as_deref(), Some("body before Item"));
    })
    .await
    .expect("body selection, paging, import and rebuild must not wait for unrelated locks");
    held.rollback().await.unwrap();

    // Concurrency across bodies must never bypass a writer change.
    let before = b.item_body_get(&other).await.unwrap();
    assert_eq!(
        a.promote_writer_epoch(Some(1), "new-writer").await.unwrap(),
        2
    );
    assert_eq!(
        b.item_body_edit(&other, "stale", None, "must not persist")
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(a.item_body_get(&other).await.unwrap(), before);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn item_body_select_batch_rechecks_semantic_types_restored_items_and_rebuild_fence() {
    use sea_orm::sea_query::{Alias, Expr, Query};

    let store = Store::open("sqlite::memory:").await.unwrap();
    let space = ItemSpaceKey {
        app_id: "body-reconcile".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let created = store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Text,
                    types: vec!["test:work_body".into()],
                    title: "A".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "b".into(),
                    kind: ItemContentKind::Text,
                    types: vec!["test:work_body".into()],
                    title: "B".into(),
                    properties: Default::default(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let id_a = created.created_items["a"].clone();
    let id_b = created.created_items["b"].clone();
    let key_a = ItemBodyKey {
        space: space.clone(),
        item_id: id_a.clone(),
    };
    let key_b = ItemBodyKey {
        space: space.clone(),
        item_id: id_b.clone(),
    };

    // Scan sees both A and B as matching candidates.
    let scanned = store
        .item_body_candidates(&space, Some(&["test:work_body".into()]), None, 16)
        .await
        .unwrap();
    assert_eq!(scanned.entries.len(), 2);

    // Between scan and select transaction, item A loses its semantic type.
    store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::RemoveType {
                item: ItemRef::Id(id_a.clone()),
                type_id: "test:work_body".into(),
            }],
        )
        .await
        .unwrap();

    // Recheck inside the selection transaction skips A and selects only B.
    let selected = store
        .item_body_select_batch(
            &space,
            &[id_a.clone(), id_b.clone()],
            &ItemBodyBatchSelection::Select {
                semantic_types: Some(vec!["test:work_body".into()]),
                skip_ineligible: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(selected, 1);
    assert!(!store.item_body_state(&key_a).await.unwrap().selected);
    assert!(store.item_body_state(&key_b).await.unwrap().selected);

    // Strict mode (skip_ineligible = false) rejects the ineligible item.
    assert!(matches!(
        store
            .item_body_select_batch(
                &space,
                std::slice::from_ref(&id_a),
                &ItemBodyBatchSelection::Select {
                    semantic_types: Some(vec!["test:work_body".into()]),
                    skip_ineligible: false,
                },
            )
            .await,
        Err(ItemError::InvalidMutation)
    ));

    // Delete B, observe it as stale, then restore B before the unselect transaction runs.
    store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(id_b.clone()),
            }],
        )
        .await
        .unwrap();
    let stale = store
        .item_body_stale_selected(&space, None, 16)
        .await
        .unwrap();
    assert_eq!(stale.item_ids, vec![id_b.clone()]);

    store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Restore {
                item: ItemRef::Id(id_b.clone()),
            }],
        )
        .await
        .unwrap();

    // Unselect { only_if_stale: true } rechecks liveness inside the transaction and preserves B.
    let unselected = store
        .item_body_select_batch(
            &space,
            &stale.item_ids,
            &ItemBodyBatchSelection::Unselect {
                only_if_stale: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(unselected, 0);
    assert!(store.item_body_state(&key_b).await.unwrap().selected);

    // When the space is fenced for rebuild, selection batch fails with RebuildRequired.
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_item_space"))
                .value(Alias::new("rebuild_required"), true)
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await
        .unwrap();
    assert!(matches!(
        store
            .item_body_select_batch(
                &space,
                std::slice::from_ref(&id_b),
                &ItemBodyBatchSelection::Select {
                    semantic_types: None,
                    skip_ineligible: true,
                },
            )
            .await,
        Err(ItemError::RebuildRequired)
    ));

    store.close().await.unwrap();
}

#[tokio::test]
async fn semantic_type_filtered_candidates_dedup_paginate_and_drive_from_type_index() {
    use sea_orm::{ConnectionTrait, DatabaseBackend, Statement, TransactionTrait};

    let store = Store::open("sqlite::memory:").await.unwrap();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "body-type-plan".into(),
    };
    let mut mutations = Vec::new();
    for idx in 0..32 {
        mutations.push(ItemMutation::Create {
            temp_id: format!("other-{idx}"),
            kind: ItemContentKind::Structured,
            types: vec!["test:other".into()],
            title: format!("Other {idx}"),
            properties: Default::default(),
            file: None,
        });
    }
    mutations.push(ItemMutation::Create {
        temp_id: "t1".into(),
        kind: ItemContentKind::Text,
        types: vec!["test:body_a".into(), "test:body_b".into()],
        title: "Dual".into(),
        properties: Default::default(),
        file: None,
    });
    mutations.push(ItemMutation::Create {
        temp_id: "t2".into(),
        kind: ItemContentKind::Text,
        types: vec!["test:body_b".into()],
        title: "SingleB".into(),
        properties: Default::default(),
        file: None,
    });
    let created = store
        .item_mutate(&space, &uuid::Uuid::now_v7().to_string(), None, &mutations)
        .await
        .unwrap();
    let mut expected = [
        created.created_items["t1"].clone(),
        created.created_items["t2"].clone(),
    ];
    expected.sort();

    let filter = ["test:body_a".to_owned(), "test:body_b".to_owned()];
    let p1 = store
        .item_body_candidates(&space, Some(&filter), None, 1)
        .await
        .unwrap();
    assert_eq!(p1.entries.len(), 1);
    assert_eq!(p1.entries[0].item_id, expected[0]);
    assert!(p1.has_more);
    assert!(p1.through.is_some());

    let p2 = store
        .item_body_candidates(&space, Some(&filter), p1.through.as_deref(), 4)
        .await
        .unwrap();
    assert_eq!(p2.entries.len(), 1);
    assert_eq!(p2.entries[0].item_id, expected[1]);
    assert!(!p2.has_more);

    let readiness = store
        .item_body_sync_readiness(&space, Some(&filter))
        .await
        .unwrap();
    assert_eq!(readiness.total_alive_bodies, 2);

    // Verify SQLite plans the typed candidate query via weft_item_type_lookup, not weft_item_visible.
    let tx = store.connection().begin().await.unwrap();
    let space_id = super::super::physical_keys::find_space(&tx, &space)
        .await
        .unwrap()
        .unwrap();
    let type_id = super::super::physical_keys::find_name(&tx, space_id, "test:body_a")
        .await
        .unwrap()
        .unwrap();
    let query = super::queries::build_candidates_query(
        &space,
        space_id,
        Some(&[type_id]),
        None,
        true,
        1000,
    );
    let (sql, values) = query.build(sea_orm::sea_query::SqliteQueryBuilder);
    let plan_rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            format!("EXPLAIN QUERY PLAN {sql}"),
            values.0,
        ))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let details: Vec<String> = plan_rows
        .iter()
        .map(|row| row.try_get::<String>("", "detail").unwrap())
        .collect();
    assert!(
        details
            .iter()
            .any(|line| line.contains("weft_item_type_lookup")),
        "typed body query must drive from weft_item_type_lookup, got: {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|line| line.contains("weft_item_visible")),
        "typed body query must not scan weft_item_visible, got: {details:?}"
    );

    store.close().await.unwrap();
}
