#![cfg(not(target_arch = "wasm32"))]

use loro::{ExportMode, IdSpan, JsonListOp, JsonOpContent, LoroDoc};
use weft_storage::{
    Store,
    documents::{
        DocumentError, DocumentKey, DocumentSnapshot, MAX_DOCUMENT_BATCH_BYTES,
        MAX_DOCUMENT_HISTORY_BYTES, MAX_DOCUMENT_PAGE_BYTES, MAX_DOCUMENT_TEXT_BYTES,
        MAX_WORKSPACE_DOCUMENTS,
    },
};

fn key(document_id: &str) -> DocumentKey {
    DocumentKey {
        app_id: "aster".into(),
        workspace_id: "documents-test".into(),
        document_id: document_id.into(),
    }
}
fn chain(peer: u64) -> (Vec<u8>, Vec<u8>) {
    let doc = LoroDoc::new();
    doc.set_peer_id(peer).unwrap();
    doc.get_text("body").insert(0, "A🧑🏽‍💻").unwrap();
    doc.get_map("meta").insert("title", "中文").unwrap();
    doc.commit();
    let first = doc.export(ExportMode::all_updates()).unwrap();
    let vv = doc.oplog_vv();
    doc.get_text("body").insert(0, "Bé\n").unwrap();
    doc.commit();
    (first, doc.export(ExportMode::updates(&vv)).unwrap())
}
async fn forward(source: &Store, target: &Store, key: &DocumentKey) {
    let mut after = 0;
    loop {
        let page = source.doc_page(key, after, 64).await.unwrap();
        assert!(
            page.entries.iter().map(|b| b.bytes.len()).sum::<usize>() <= MAX_DOCUMENT_PAGE_BYTES
        );
        for batch in page.entries {
            let ack = target
                .doc_import(key, &batch.batch_id, &batch.bytes)
                .await
                .unwrap();
            assert!(ack.durable);
        }
        after = page.through;
        if after == page.head {
            break;
        }
    }
}
fn same_projection(a: &DocumentSnapshot, b: &DocumentSnapshot) {
    assert_eq!(a.text, b.text);
    assert_eq!(a.title, b.title);
    assert_eq!(a.applied_version, b.applied_version);
    assert_eq!(a.pending, b.pending);
}

#[tokio::test]
async fn sqlite_pending_survives_reopen_and_ack_tracks_each_batch() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("pending.db").display());
    let doc_key = key("pending");
    let (first, second) = chain(101);
    let (_, unrelated_pending) = chain(202);
    let store = Store::open(&url).await.unwrap();
    let pending = store.doc_import(&doc_key, "second", &second).await.unwrap();
    assert!(pending.durable && !pending.applied && !pending.duplicate);
    assert_eq!(pending.snapshot.pending, 1);
    assert!(pending.snapshot.applied_version.is_empty());
    assert!(pending.snapshot.text.is_empty());
    let peer = pending.snapshot.peer_id;
    store
        .doc_import(&doc_key, "other-pending", &unrelated_pending)
        .await
        .unwrap();
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    let initial = store.doc_snapshot(&doc_key).await.unwrap();
    assert_eq!(initial.peer_id, peer);
    assert_eq!(initial.pending, 2);
    let duplicate = store.doc_import(&doc_key, "second", &second).await.unwrap();
    assert!(duplicate.duplicate && !duplicate.applied);
    assert_eq!(duplicate.sequence, 1);
    let ack = store.doc_import(&doc_key, "first", &first).await.unwrap();
    assert!(ack.durable && ack.applied);
    assert_eq!(ack.snapshot.pending, 1); // Pending operations from an unrelated peer do not prevent an ACK for this batch.
    assert_eq!(ack.snapshot.text, "Bé\nA🧑🏽‍💻");
    let duplicate = store.doc_import(&doc_key, "second", &second).await.unwrap();
    assert!(duplicate.duplicate && duplicate.applied);
    assert_eq!(duplicate.sequence, 1);
    assert_eq!(duplicate.snapshot.head, 3);
    assert_eq!(
        store.doc_rebuild(&doc_key).await.unwrap(),
        duplicate.snapshot
    );
    assert_eq!(
        store.doc_page(&doc_key, 0, 1).await.unwrap().entries[0].bytes,
        second
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_command_receipt_stale_version_conflict_and_unicode_diff() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("commands.db").display());
    let store = Store::open(&url).await.unwrap();
    let k = key("unicode");
    let before = store.doc_snapshot(&k).await.unwrap();
    let one = store
        .doc_edit(&k, "one", &[], "你好 👨‍👩‍👧‍👦\ne\u{301}", "标题")
        .await
        .unwrap();
    assert!(one.durable && one.applied && !one.duplicate);
    let two = store
        .doc_edit(
            &k,
            "two",
            &one.snapshot.applied_version,
            "你好 👨‍👩‍👧‍👦!\ne\u{301} 🇨🇳",
            "标题二",
        )
        .await
        .unwrap();
    assert_eq!(two.snapshot.peer_id, before.peer_id);
    let one_counter = one
        .snapshot
        .applied_version
        .iter()
        .find(|v| v.peer_id == before.peer_id)
        .unwrap()
        .counter;
    let two_counter = two
        .snapshot
        .applied_version
        .iter()
        .find(|v| v.peer_id == before.peer_id)
        .unwrap()
        .counter;
    assert!(
        two_counter - one_counter < 12,
        "unchanged Unicode text must not be reset"
    );
    assert_eq!(
        store
            .doc_edit(&k, "stale", &one.snapshot.applied_version, "overwrite", "")
            .await,
        Err(DocumentError::StaleVersion)
    );
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), two.snapshot);
    let retry = store
        .doc_edit(&k, "one", &[], "你好 👨‍👩‍👧‍👦\ne\u{301}", "标题")
        .await
        .unwrap();
    assert!(retry.duplicate && retry.applied);
    assert_eq!(retry.batch_id, one.batch_id);
    assert_eq!(retry.sequence, one.sequence);
    assert_eq!(retry.snapshot, two.snapshot);
    assert_eq!(
        store.doc_edit(&k, "one", &[], "different", "标题").await,
        Err(DocumentError::Conflict)
    );
    assert_eq!(
        store
            .doc_edit(
                &k,
                "one",
                &two.snapshot.applied_version,
                "你好 👨‍👩‍👧‍👦\ne\u{301}",
                "标题"
            )
            .await,
        Err(DocumentError::Conflict)
    );
    // Failed commands consume no receipt; correcting the same command ID succeeds, and unchanged content is still recorded durably.
    let retry = store
        .doc_edit(
            &k,
            "stale",
            &two.snapshot.applied_version,
            &two.snapshot.text,
            &two.snapshot.title,
        )
        .await
        .unwrap();
    assert_eq!(retry.snapshot.applied_version, two.snapshot.applied_version);
    assert_eq!(retry.snapshot.head, 3);
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let repeated = store
        .doc_edit(&k, "one", &[], "你好 👨‍👩‍👧‍👦\ne\u{301}", "标题")
        .await
        .unwrap();
    assert!(repeated.duplicate);
    assert_eq!(repeated.snapshot.peer_id, before.peer_id);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_offline_edits_merge_and_raw_batches_forward_a_b_c() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let c = Store::open("sqlite::memory:").await.unwrap();
    let k = key("offline");
    a.doc_edit(&k, "base", &[], "base", "base").await.unwrap();
    forward(&a, &b, &k).await;
    let av = a.doc_snapshot(&k).await.unwrap();
    let bv = b.doc_snapshot(&k).await.unwrap();
    assert_ne!(av.peer_id, bv.peer_id);
    a.doc_edit(&k, "a", &av.applied_version, "A-base", "from-a")
        .await
        .unwrap();
    b.doc_edit(&k, "b", &bv.applied_version, "base-B", "from-b")
        .await
        .unwrap();
    forward(&a, &b, &k).await;
    forward(&b, &a, &k).await;
    forward(&b, &c, &k).await;
    let merged = a.doc_snapshot(&k).await.unwrap();
    assert_eq!(merged.text, "A-base-B");
    same_projection(&merged, &b.doc_snapshot(&k).await.unwrap());
    same_projection(&merged, &c.doc_snapshot(&k).await.unwrap());
    assert_eq!(c.doc_snapshot(&k).await.unwrap().head, 3);
    let ap = a.doc_page(&k, 0, 64).await.unwrap();
    let cp = c.doc_page(&k, 0, 64).await.unwrap();
    for batch in ap.entries {
        let forwarded = cp
            .entries
            .iter()
            .find(|v| v.batch_id == batch.batch_id)
            .unwrap();
        assert_eq!(forwarded.bytes, batch.bytes);
    }
    // Traversing the full log again must not create new journal rows.
    forward(&a, &c, &k).await;
    assert_eq!(c.doc_snapshot(&k).await.unwrap().head, 3);
    a.close().await.unwrap();
    b.close().await.unwrap();
    c.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_namespace_directory_and_workspace_capacity_are_bounded() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    for id in ["a", "b", "c"] {
        store.doc_snapshot(&key(id)).await.unwrap();
    }
    let page = store
        .doc_list("aster", "documents-test", "", 2)
        .await
        .unwrap();
    assert_eq!(
        page.entries
            .iter()
            .map(|e| e.document_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(page.has_more);
    let tail = store
        .doc_list("aster", "documents-test", &page.through, 2)
        .await
        .unwrap();
    assert_eq!(tail.entries[0].document_id, "c");
    assert!(!tail.has_more);
    assert_eq!(
        tail.entries[0].replica_id,
        store
            .doc_snapshot(&key("c"))
            .await
            .unwrap()
            .peer_id
            .to_string()
    );
    for i in 3..MAX_WORKSPACE_DOCUMENTS {
        store
            .doc_snapshot(&key(&format!("d-{i:03}")))
            .await
            .unwrap();
    }
    assert_eq!(
        store.doc_snapshot(&key("over-capacity")).await,
        Err(DocumentError::Capacity)
    );
    store
        .doc_edit(&key("a"), "still-writable", &[], "ok", "")
        .await
        .unwrap();
    let x = DocumentKey {
        app_id: "a/b".into(),
        workspace_id: "c".into(),
        document_id: "d:e".into(),
    };
    let y = DocumentKey {
        app_id: "a".into(),
        workspace_id: "b/c".into(),
        document_id: "d:e".into(),
    };
    store.doc_edit(&x, "same", &[], "x", "").await.unwrap();
    store.doc_edit(&y, "same", &[], "y", "").await.unwrap();
    assert_eq!(store.doc_snapshot(&x).await.unwrap().text, "x");
    assert_eq!(store.doc_snapshot(&y).await.unwrap().text, "y");
    assert_eq!(
        store
            .doc_list("a/b", "c", "", 64)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_invalid_inputs_do_not_consume_receipts_or_batch_ids() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("invalid");
    let original = store.doc_snapshot(&k).await.unwrap();
    assert_eq!(
        store
            .doc_edit(
                &k,
                "retry",
                &[],
                &"a".repeat(MAX_DOCUMENT_TEXT_BYTES + 1),
                ""
            )
            .await,
        Err(DocumentError::Capacity)
    );
    assert_eq!(
        store.doc_import(&k, "retry", &[0; 20]).await,
        Err(DocumentError::InvalidBatch)
    );
    assert_eq!(
        store
            .doc_import(&k, "retry", &vec![0; MAX_DOCUMENT_BATCH_BYTES + 1])
            .await,
        Err(DocumentError::Capacity)
    );
    let bad = LoroDoc::new();
    bad.get_map("unexpected").insert("x", true).unwrap();
    let raw = bad.export(ExportMode::all_updates()).unwrap();
    assert_eq!(
        store.doc_import(&k, "retry", &raw).await,
        Err(DocumentError::Schema)
    );
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), original);
    let (valid, second) = chain(51);
    store.doc_import(&k, "retry", &valid).await.unwrap();
    assert_eq!(
        store.doc_import(&k, "retry", &second).await,
        Err(DocumentError::Conflict)
    );
    let current = store.doc_snapshot(&k).await.unwrap();
    store
        .doc_edit(&k, "retry", &current.applied_version, "valid", "")
        .await
        .unwrap();
    assert_eq!(
        store.doc_page(&k, 100, 1).await,
        Err(DocumentError::InvalidPage)
    );
    assert_eq!(
        store.doc_page(&k, 0, 0).await,
        Err(DocumentError::InvalidPage)
    );
    assert_eq!(
        store.doc_list("aster", "documents-test", "", 65).await,
        Err(DocumentError::InvalidPage)
    );
    let mut invalid_key = k.clone();
    invalid_key.app_id = "bad\0id".into();
    assert_eq!(
        store.doc_snapshot(&invalid_key).await,
        Err(DocumentError::InvalidKey)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_pages_enforce_byte_limit_and_history_eventually_refuses() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("bounded");
    // Avoid relying on compression ratios: generate deterministic nonrepeating ASCII text and verify the actual raw size first.
    let mut state = 19u64;
    let body: String = (0..32_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect();
    let source = LoroDoc::new();
    // Repeated title writes retain history and add only one operation each, ensuring the raw byte limit is reached first.
    for title in body.as_bytes().chunks(1000) {
        source
            .get_map("meta")
            .insert("title", std::str::from_utf8(title).unwrap())
            .unwrap();
        source.commit();
    }
    let raw = source.export(ExportMode::all_updates()).unwrap();
    assert!(raw.len() > MAX_DOCUMENT_PAGE_BYTES / 2 && raw.len() <= MAX_DOCUMENT_BATCH_BYTES);
    let mut accepted = 0;
    for i in 0..64 {
        match store.doc_import(&k, &format!("alias-{i}"), &raw).await {
            Ok(ack) => {
                assert!(ack.applied);
                accepted += 1;
            }
            Err(DocumentError::Capacity) => break,
            error => panic!("unexpected result: {error:?}"),
        }
    }
    assert!((2..64).contains(&accepted));
    assert_eq!(accepted as usize, MAX_DOCUMENT_HISTORY_BYTES / raw.len());
    let before = store.doc_snapshot(&k).await.unwrap();
    let page = store.doc_page(&k, 0, 64).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.through, 1);
    assert_eq!(page.head, accepted);
    assert_eq!(
        store.doc_import(&k, "overflow", &raw).await,
        Err(DocumentError::Capacity)
    );
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    assert!(
        store
            .doc_import(&k, "alias-0", &raw)
            .await
            .unwrap()
            .duplicate
    );
    store.close().await.unwrap();
}

// Reproduce the interleaved causal fixture from d5da57d through the public loro=1.16.0 API, without using the internal crate.
fn pending_unlock_fixture() -> (Vec<u8>, Vec<u8>, Vec<u8>, LoroDoc) {
    let a = LoroDoc::new();
    a.set_peer_id(1).unwrap();
    a.get_text("body").insert(0, "A0").unwrap();
    a.commit();
    let a0 = a.export(ExportMode::all_updates()).unwrap();
    let vv_a0 = a.oplog_vv();
    let counter_a0 = *vv_a0.get(&1).unwrap();
    let b = LoroDoc::new();
    b.set_peer_id(2).unwrap();
    b.import(&a0).unwrap();
    b.get_text("body").insert(2, "B0").unwrap();
    b.commit();
    a.import(&b.export(ExportMode::updates(&vv_a0)).unwrap())
        .unwrap();
    a.get_text("body").insert(4, "A1").unwrap();
    a.commit();
    let counter_a1 = *a.oplog_vv().get(&1).unwrap();
    let a1 = a
        .export(ExportMode::updates_in_range(vec![IdSpan::new(
            1, counter_a0, counter_a1,
        )]))
        .unwrap();
    b.import(&a1).unwrap();
    b.get_text("body").insert(6, "B1").unwrap();
    b.commit();
    let b0_b1 = b.export(ExportMode::updates(&vv_a0)).unwrap();
    (a0, a1, b0_b1, b)
}
#[test]
fn loro_1_16_public_pending_unlock_regressions() {
    let (a0, a1, b0_b1, expected) = pending_unlock_fixture();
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
async fn loro_1_16_import_batch_failure_keeps_candidate_attached_and_sql_unchanged() {
    let (a0, a1, b0_b1, _) = pending_unlock_fixture();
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
    assert_eq!(target.get_text("body").to_string(), "A0B0A1B1");

    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("failed-import");
    store.doc_import(&k, "a0", &a0).await.unwrap();
    store.doc_import(&k, "a1", &a1).await.unwrap();
    let before = store.doc_snapshot(&k).await.unwrap();
    let page = store.doc_page(&k, 0, 64).await.unwrap();
    assert!(store.doc_import(&k, "retry", &bad).await.is_err());
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    assert_eq!(store.doc_page(&k, 0, 64).await.unwrap(), page);
    let fixed = store.doc_import(&k, "retry", &b0_b1).await.unwrap();
    assert_eq!(fixed.snapshot.text, "A0B0A1B1");
    assert_eq!(fixed.snapshot.pending, 0);
    assert!(fixed.applied && !fixed.duplicate);
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_shared_peer_serializes_edits_and_syncs_with_sqlite() {
    use std::sync::Arc;
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let a = Arc::new(Store::open(&url).await.unwrap());
    let b = Arc::new(Store::open(&url).await.unwrap());
    let k = key(&uuid::Uuid::new_v4().to_string());
    let (asnap, bsnap) = tokio::join!(a.doc_snapshot(&k), b.doc_snapshot(&k));
    let initial = asnap.unwrap();
    assert_eq!(initial, bsnap.unwrap());
    let (one, two) = tokio::join!(
        a.doc_edit(&k, "a", &[], "one", ""),
        b.doc_edit(&k, "b", &[], "two", "")
    );
    assert!(matches!(
        (&one, &two),
        (Ok(_), Err(DocumentError::StaleVersion)) | (Err(DocumentError::StaleVersion), Ok(_))
    ));
    let winner = one.ok().or(two.ok()).unwrap();
    assert_eq!(winner.snapshot.peer_id, initial.peer_id);
    let (one, two) = tokio::join!(
        a.doc_edit(
            &k,
            "same-command",
            &winner.snapshot.applied_version,
            "same",
            ""
        ),
        b.doc_edit(
            &k,
            "same-command",
            &winner.snapshot.applied_version,
            "same",
            ""
        ),
    );
    let one = one.unwrap();
    let two = two.unwrap();
    assert_ne!(one.duplicate, two.duplicate);
    assert_eq!(one.batch_id, two.batch_id);
    assert_eq!(one.snapshot.head, 2);
    let sqlite = Store::open("sqlite::memory:").await.unwrap();
    forward(&a, &sqlite, &k).await;
    same_projection(&one.snapshot, &sqlite.doc_snapshot(&k).await.unwrap());
    let (first, second) = chain(505);
    let pending = b.doc_import(&k, "pending", &second).await.unwrap();
    assert!(!pending.applied);
    a.doc_import(&k, "first", &first).await.unwrap();
    assert!(b.doc_import(&k, "pending", &second).await.unwrap().applied);
    assert_eq!(
        a.doc_rebuild(&k).await.unwrap(),
        b.doc_snapshot(&k).await.unwrap()
    );
    sqlite.close().await.unwrap();
    Arc::try_unwrap(a).ok().unwrap().close().await.unwrap();
    Arc::try_unwrap(b).ok().unwrap().close().await.unwrap();
}
