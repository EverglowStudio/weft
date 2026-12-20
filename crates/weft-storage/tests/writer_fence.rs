#![cfg(not(target_arch = "wasm32"))]

use weft_storage::{
    Store, StoreError, WriterFence,
    file_lifecycle::{LockError, lock_file_lifecycle_for, lock_metadata_shared_for},
    items::*,
    ledger,
    pairings::{PairingError, PairingRecord, PairingRoute},
    relay::{AcknowledgeRelay, PullRelay, RelayEnvelope, RelayError, RelayTarget},
};

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "fence-test".into(),
        workspace_id: "ws-1".into(),
    }
}

fn pairing(id: &str) -> PairingRecord {
    PairingRecord {
        id: id.into(),
        app_id: "fence-test".into(),
        workspace_id: "ws-1".into(),
        base_url: "http://127.0.0.1:8787".into(),
        trusted_cert_pem: String::new(),
        bearer_token: "test-only-pairing-token-0123456789abcdef".into(),
        route: PairingRoute::SshLoopback,
        enabled: true,
    }
}

fn create_text_and_file() -> Vec<ItemMutation> {
    vec![
        ItemMutation::Create {
            temp_id: "doc".into(),
            kind: ItemContentKind::Text,
            types: vec![],
            title: "Doc".into(),
            properties: Default::default(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![],
            title: "File".into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: "a".repeat(64),
                size: 11,
                media_type: "application/octet-stream".into(),
            }),
        },
    ]
}

#[tokio::test]
async fn writer_epoch_initializes_and_promotes_monotonically() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("epoch.db").display());
    let store = Store::open(&url).await.unwrap();

    assert_eq!(store.writer_fence(), WriterFence::Unfenced);
    assert_eq!(store.writer_epoch().await.unwrap(), (1, String::new()));

    // Empty or NUL-containing holder_id must be rejected without advancing epoch.
    assert!(matches!(
        store.promote_writer_epoch(Some(1), "").await,
        Err(StoreError::InvalidDatabase)
    ));
    assert!(matches!(
        store.promote_writer_epoch(Some(1), "bad\0holder").await,
        Err(StoreError::InvalidDatabase)
    ));
    assert_eq!(store.writer_epoch().await.unwrap(), (1, String::new()));

    // Wrong expected_prev_epoch is fenced without mutating weft_metadata.
    assert!(matches!(
        store.promote_writer_epoch(Some(99), "host-a").await,
        Err(StoreError::Fenced)
    ));
    assert_eq!(store.writer_epoch().await.unwrap(), (1, String::new()));
    assert_eq!(store.writer_fence(), WriterFence::Unfenced);

    // Promote 1 -> 2 -> 3, including atomic expected_prev_holder verification.
    assert!(matches!(
        store
            .promote_writer_epoch_from(Some(1), Some("bad\0prev"), "host-a")
            .await,
        Err(StoreError::InvalidDatabase)
    ));
    assert!(matches!(
        store
            .promote_writer_epoch_from(Some(1), Some("wrong-holder"), "host-a")
            .await,
        Err(StoreError::Fenced)
    ));
    assert_eq!(store.writer_epoch().await.unwrap(), (1, String::new()));

    let e2 = store
        .promote_writer_epoch_from(Some(1), Some(""), "host-a")
        .await
        .unwrap();
    assert_eq!(e2, 2);
    assert_eq!(store.writer_epoch().await.unwrap(), (2, "host-a".into()));
    assert_eq!(
        store.writer_fence(),
        WriterFence::Active {
            epoch: 2,
            holder_id: "host-a".into(),
        }
    );

    // Matching epoch with wrong expected_prev_holder is fenced without mutation.
    assert!(matches!(
        store
            .promote_writer_epoch_from(Some(2), Some("impostor"), "host-b")
            .await,
        Err(StoreError::Fenced)
    ));
    // Wrong epoch with matching expected_prev_holder is also fenced without mutation.
    assert!(matches!(
        store
            .promote_writer_epoch_from(Some(1), Some("host-a"), "host-b")
            .await,
        Err(StoreError::Fenced)
    ));
    assert_eq!(store.writer_epoch().await.unwrap(), (2, "host-a".into()));

    let e3 = store
        .promote_writer_epoch_from(Some(2), Some("host-a"), "host-b")
        .await
        .unwrap();
    assert_eq!(e3, 3);
    assert_eq!(store.writer_epoch().await.unwrap(), (3, "host-b".into()));
    assert_eq!(
        store.writer_fence(),
        WriterFence::Active {
            epoch: 3,
            holder_id: "host-b".into(),
        }
    );

    // Unconditional promotion (expected_prev_epoch = None) also increments monotonically.
    let e4 = store.promote_writer_epoch(None, "host-c").await.unwrap();
    assert_eq!(e4, 4);
    assert_eq!(store.writer_epoch().await.unwrap(), (4, "host-c".into()));

    store.close().await.unwrap();
}

#[tokio::test]
async fn readonly_fence_rejects_all_writes_with_zero_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("readonly.db").display());

    // Seed initial state unfenced, then open a read-only fenced Store.
    let seed = Store::open(&url).await.unwrap();
    let key = space();
    let created = seed
        .item_mutate(&key, "seed", None, &create_text_and_file())
        .await
        .unwrap();
    let doc_id = created.created_items["doc"].clone();
    let file_id = created.created_items["file"].clone();
    seed.pairing_save(pairing("p1")).await.unwrap();
    let relay_target = RelayTarget {
        app_id: "fence-test".into(),
        workspace_id: "ws-1".into(),
        node_id: "remote-1".into(),
    };
    let seeded_relay = RelayEnvelope::new(
        relay_target.clone(),
        "cmd-seed".into(),
        b"seed-ctx".to_vec(),
        b"seed-body".to_vec(),
    )
    .unwrap();
    let seeded_receipt = seed.relay_submit(&seeded_relay).await.unwrap();
    seed.close().await.unwrap();

    let ro = Store::open_existing(&url).await.unwrap();
    ro.set_writer_fence(WriterFence::ReadOnly);

    // Pure reads continue to work under ReadOnly fence.
    assert_eq!(
        ro.item_state_without_recovery(&key)
            .await
            .unwrap()
            .item_count,
        2
    );
    assert!(ro.item_get(&key, &doc_id).await.unwrap().is_some());
    assert_eq!(
        ro.pairing_list("fence-test", "ws-1").await.unwrap().len(),
        1
    );
    let pulled = ro
        .relay_pull(&PullRelay {
            target: relay_target.clone(),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    assert_eq!(pulled.entries.len(), 1);
    assert_eq!(pulled.entries[0].receipt, seeded_receipt);
    assert_eq!(
        pulled.entries[0].payload.as_deref(),
        Some(&b"seed-body"[..])
    );
    assert_eq!(
        ro.relay_query(&seeded_relay.command).await.unwrap(),
        seeded_receipt
    );
    let body_key = ItemBodyKey {
        space: key.clone(),
        item_id: doc_id.clone(),
    };
    assert!(ro.item_body_get(&body_key).await.is_ok());
    assert!(ro.item_body_page(&body_key, 0, 16).await.is_ok());
    // `item_state` performs inbox recovery and writes; ReadOnly must fence it.
    assert_eq!(ro.item_state(&key).await, Err(ItemError::Fenced));

    // Item/Edge writes fail with ItemError::Fenced.
    assert_eq!(
        ro.item_mutate(
            &key,
            "blocked-create",
            None,
            &[ItemMutation::Create {
                temp_id: "x".into(),
                kind: ItemContentKind::Metadata,
                types: vec![],
                title: "Blocked".into(),
                properties: Default::default(),
                file: None,
            }]
        )
        .await,
        Err(ItemError::Fenced)
    );

    // FileFact writes fail with ItemError::Fenced.
    assert_eq!(
        ro.item_record_file_fact(
            &key,
            &file_id,
            &LocalFileFact {
                hash: "a".repeat(64),
                size: 11,
                status: LocalFileStatus::Ready,
                verified_bytes: 11,
            },
            false,
        )
        .await,
        Err(ItemError::Fenced)
    );

    // Body writes fail with ItemError::Fenced.
    assert_eq!(
        ro.item_body_edit(&body_key, "edit-ro", None, "mutated")
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        ro.item_body_select(&body_key, true).await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        ro.item_body_select_batch(
            &key,
            std::slice::from_ref(&doc_id),
            &ItemBodyBatchSelection::Select {
                semantic_types: None,
                skip_ineligible: false,
            }
        )
        .await,
        Err(ItemError::Fenced)
    );

    // Pairing writes fail with PairingError::Fenced.
    assert_eq!(
        ro.pairing_save(pairing("p2")).await,
        Err(PairingError::Fenced)
    );
    assert_eq!(
        ro.pairing_delete("fence-test", "ws-1", "p1").await,
        Err(PairingError::Fenced)
    );

    // Relay writes fail with RelayError::Fenced.
    let envelope = RelayEnvelope::new(
        RelayTarget {
            app_id: "fence-test".into(),
            workspace_id: "ws-1".into(),
            node_id: "remote-1".into(),
        },
        "cmd-ro".into(),
        b"ctx".to_vec(),
        b"body".to_vec(),
    )
    .unwrap();
    assert_eq!(ro.relay_submit(&envelope).await, Err(RelayError::Fenced));
    assert_eq!(
        ro.relay_withdraw(&seeded_relay.command).await,
        Err(RelayError::Fenced)
    );
    assert_eq!(
        ro.relay_acknowledge(&AcknowledgeRelay {
            command: seeded_relay.command.clone(),
            revision: seeded_receipt.revision,
        })
        .await,
        Err(RelayError::Fenced)
    );

    // Direct ledger::begin_fenced and file_lifecycle locks fail with Fenced.
    assert!(matches!(
        ledger::begin_fenced(&ro).await,
        Err(StoreError::Fenced)
    ));
    let raw_tx = ledger::begin(ro.connection()).await.unwrap();
    assert!(matches!(
        lock_file_lifecycle_for(&ro, &raw_tx).await,
        Err(LockError::Fenced)
    ));
    assert!(matches!(
        lock_metadata_shared_for(&ro, &raw_tx).await,
        Err(LockError::Fenced)
    ));
    assert!(matches!(
        ro.verify_writer_fence(&raw_tx).await,
        Err(StoreError::Fenced)
    ));
    raw_tx.rollback().await.unwrap();

    // Verify zero DB mutations occurred.
    assert_eq!(
        ro.item_state_without_recovery(&key)
            .await
            .unwrap()
            .item_count,
        2
    );
    assert_eq!(
        ro.item_body_get(&body_key).await.unwrap().text.as_deref(),
        Some("")
    );
    assert!(ro.item_local_file(&key, &file_id).await.unwrap().is_none());
    assert_eq!(
        ro.pairing_list("fence-test", "ws-1").await.unwrap().len(),
        1
    );
    let pulled = ro
        .relay_pull(&PullRelay {
            target: relay_target.clone(),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    assert_eq!(pulled.entries.len(), 1);
    assert_eq!(pulled.entries[0].receipt, seeded_receipt);
    assert_eq!(
        pulled.entries[0].payload.as_deref(),
        Some(&b"seed-body"[..])
    );
    assert_eq!(
        ro.relay_query(&seeded_relay.command).await.unwrap(),
        seeded_receipt
    );
    ro.close().await.unwrap();
}

#[tokio::test]
async fn stale_active_store_is_fenced_with_zero_mutation_after_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("split.db").display());
    Store::migrate(&url).await.unwrap();

    let host_a = Store::open_existing(&url).await.unwrap();
    let host_b = Store::open_existing(&url).await.unwrap();

    // Host A starts as active writer at initial epoch 1 (after setting holder or promoting 1->2).
    let epoch_a = host_a
        .promote_writer_epoch(Some(1), "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);

    // Host A commits initial items, body edit, and pairing cleanly under epoch 2.
    let key = space();
    let created = host_a
        .item_mutate(&key, "host-a-create", None, &create_text_and_file())
        .await
        .unwrap();
    let doc_id = created.created_items["doc"].clone();
    let file_id = created.created_items["file"].clone();
    let body_key = ItemBodyKey {
        space: key.clone(),
        item_id: doc_id.clone(),
    };
    host_a
        .item_body_edit(&body_key, "a-edit-1", None, "from-a")
        .await
        .unwrap();
    host_a.pairing_save(pairing("p-a")).await.unwrap();

    // Host B promotes epoch 2 -> 3, fencing Host A!
    let epoch_b = host_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);
    assert_eq!(host_b.writer_epoch().await.unwrap(), (3, "host-b".into()));

    // Stale Host A (still holding Active { epoch: 2, holder_id: "host-a" }) is rejected on every write path.
    assert_eq!(
        host_a
            .item_mutate(
                &key,
                "stale-create",
                None,
                &[ItemMutation::Create {
                    temp_id: "stale".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "Stale".into(),
                    properties: Default::default(),
                    file: None,
                }]
            )
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        host_a
            .item_record_file_fact(
                &key,
                &file_id,
                &LocalFileFact {
                    hash: "a".repeat(64),
                    size: 11,
                    status: LocalFileStatus::Ready,
                    verified_bytes: 11,
                },
                false,
            )
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        host_a
            .item_body_edit(&body_key, "stale-edit", None, "stale-body")
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        host_a.pairing_save(pairing("p-stale")).await,
        Err(PairingError::Fenced)
    );
    assert_eq!(
        host_a.pairing_delete("fence-test", "ws-1", "p-a").await,
        Err(PairingError::Fenced)
    );
    assert!(matches!(
        ledger::begin_fenced(&host_a).await,
        Err(StoreError::Fenced)
    ));
    let envelope = RelayEnvelope::new(
        RelayTarget {
            app_id: "fence-test".into(),
            workspace_id: "ws-1".into(),
            node_id: "remote-1".into(),
        },
        "stale-relay".into(),
        b"ctx".to_vec(),
        b"body".to_vec(),
    )
    .unwrap();
    assert_eq!(
        host_a.relay_submit(&envelope).await,
        Err(RelayError::Fenced)
    );

    // Host B observes zero mutation from stale Host A and can write cleanly under epoch 3.
    assert_eq!(host_b.item_state(&key).await.unwrap().item_count, 2);
    assert_eq!(
        host_b
            .item_body_get(&body_key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("from-a")
    );
    assert!(
        host_b
            .item_local_file(&key, &file_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        host_b
            .pairing_list("fence-test", "ws-1")
            .await
            .unwrap()
            .len(),
        1
    );

    host_b
        .item_body_edit(&body_key, "b-edit-1", None, "from-b")
        .await
        .unwrap();
    host_b
        .item_record_file_fact(
            &key,
            &file_id,
            &LocalFileFact {
                hash: "a".repeat(64),
                size: 11,
                status: LocalFileStatus::Ready,
                verified_bytes: 11,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        host_b
            .item_body_get(&body_key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("from-b")
    );
    assert_eq!(
        host_b
            .item_local_file(&key, &file_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        LocalFileStatus::Ready
    );

    // Also verify holder_id mismatch with same epoch number is fenced!
    host_a.set_writer_fence(WriterFence::Active {
        epoch: 3,
        holder_id: "wrong-holder".into(),
    });
    assert!(matches!(
        ledger::begin_fenced(&host_a).await,
        Err(StoreError::Fenced)
    ));

    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
}

#[tokio::test]
async fn reopened_unfenced_store_is_fenced_after_epoch_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("reopen-unfenced.db").display());
    Store::migrate(&url).await.unwrap();

    let host_a = Store::open_existing(&url).await.unwrap();
    let epoch = host_a
        .promote_writer_epoch_from(Some(1), Some(""), "host-a")
        .await
        .unwrap();
    assert_eq!(epoch, 2);

    let key = space();
    let created = host_a
        .item_mutate(&key, "seed", None, &create_text_and_file())
        .await
        .unwrap();
    let doc_id = created.created_items["doc"].clone();
    let file_id = created.created_items["file"].clone();
    let body_key = ItemBodyKey {
        space: key.clone(),
        item_id: doc_id.clone(),
    };
    host_a
        .item_body_edit(&body_key, "seed-body", None, "initial")
        .await
        .unwrap();
    host_a.pairing_save(pairing("p-seed")).await.unwrap();

    // Reopen a fresh Store with default WriterFence::Unfenced against the promoted DB.
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.writer_fence(), WriterFence::Unfenced);

    // Every write path must fail closed with Fenced once an epoch has been established.
    assert_eq!(
        reopened
            .item_mutate(
                &key,
                "unfenced-create",
                None,
                &[ItemMutation::Create {
                    temp_id: "x".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "Bypass".into(),
                    properties: Default::default(),
                    file: None,
                }]
            )
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        reopened
            .item_record_file_fact(
                &key,
                &file_id,
                &LocalFileFact {
                    hash: "a".repeat(64),
                    size: 11,
                    status: LocalFileStatus::Ready,
                    verified_bytes: 11,
                },
                false,
            )
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        reopened
            .item_body_edit(&body_key, "unfenced-edit", None, "bypassed")
            .await,
        Err(ItemError::Fenced)
    );
    assert_eq!(
        reopened.pairing_save(pairing("p-unfenced")).await,
        Err(PairingError::Fenced)
    );
    assert_eq!(
        reopened
            .pairing_delete("fence-test", "ws-1", "p-seed")
            .await,
        Err(PairingError::Fenced)
    );
    let envelope = RelayEnvelope::new(
        RelayTarget {
            app_id: "fence-test".into(),
            workspace_id: "ws-1".into(),
            node_id: "remote-1".into(),
        },
        "unfenced-relay".into(),
        b"ctx".to_vec(),
        b"body".to_vec(),
    )
    .unwrap();
    assert_eq!(
        reopened.relay_submit(&envelope).await,
        Err(RelayError::Fenced)
    );
    assert!(matches!(
        ledger::begin_fenced(&reopened).await,
        Err(StoreError::Fenced)
    ));

    let raw_tx = ledger::begin(reopened.connection()).await.unwrap();
    assert!(matches!(
        lock_file_lifecycle_for(&reopened, &raw_tx).await,
        Err(LockError::Fenced)
    ));
    assert!(matches!(
        lock_metadata_shared_for(&reopened, &raw_tx).await,
        Err(LockError::Fenced)
    ));
    assert!(matches!(
        reopened.verify_writer_fence(&raw_tx).await,
        Err(StoreError::Fenced)
    ));
    raw_tx.rollback().await.unwrap();

    // Pure reads still succeed, and DB state is completely unchanged.
    assert_eq!(
        reopened
            .item_state_without_recovery(&key)
            .await
            .unwrap()
            .item_count,
        2
    );
    assert_eq!(
        reopened
            .item_body_get(&body_key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("initial")
    );
    assert!(
        reopened
            .item_local_file(&key, &file_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reopened
            .pairing_list("fence-test", "ws-1")
            .await
            .unwrap()
            .len(),
        1
    );

    reopened.close().await.unwrap();
    host_a.close().await.unwrap();
}
