use super::*;
use runtime::{CACHE_DOCUMENTS, CHECKPOINT_BATCHES};

fn key(id: &str) -> DocumentKey {
    DocumentKey {
        app_id: "aster".into(),
        workspace_id: "cache-tests".into(),
        document_id: id.into(),
    }
}

async fn edit(store: &Store, key: &DocumentKey, command: &str, title: &str) -> DocumentSnapshot {
    let before = store.doc_snapshot(key).await.unwrap();
    store
        .doc_edit(
            key,
            command,
            &before.applied_version,
            "persistent 文本",
            title,
        )
        .await
        .unwrap()
        .snapshot
}

async fn saved(store: &Store, key: &DocumentKey) -> checkpoint::Model {
    checkpoint::Entity::find_by_id(document_pk(key))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
}

fn metrics(store: &Store) -> (usize, usize, usize, usize) {
    let cache = store.document_cache.lock().unwrap();
    (
        cache.len(),
        cache.hits,
        cache.restores,
        cache.replayed_batches,
    )
}

fn chain() -> (Vec<u8>, Vec<u8>) {
    let doc = LoroDoc::new();
    doc.set_peer_id(8800).unwrap();
    doc.get_map("meta").insert("title", "first").unwrap();
    doc.commit();
    let first = doc.export(ExportMode::all_updates()).unwrap();
    let vv = doc.oplog_vv();
    doc.get_map("meta").insert("title", "second").unwrap();
    (first, doc.export(ExportMode::updates(&vv)).unwrap())
}

#[tokio::test]
async fn warm_edits_reuse_candidate_and_cold_edits_replay_only_checkpoint_tail() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("checkpoint.db").display()
    );
    let k = key("tail");
    let store = Store::open(&url).await.unwrap();
    let mut current = edit(&store, &k, "seed", "seed").await;
    assert_eq!(saved(&store, &k).await.head, 1);
    for i in 0..CHECKPOINT_BATCHES + 3 {
        current = edit(&store, &k, &format!("edit-{i}"), &format!("title-{i}")).await;
    }
    let checkpoint = saved(&store, &k).await;
    assert_eq!(checkpoint.head, 1 + CHECKPOINT_BATCHES as i64);
    assert_eq!(current.head - checkpoint.head as u64, 3);
    assert_eq!(metrics(&store), (1, CHECKPOINT_BATCHES + 3, 1, 0));
    let original_page = store.doc_page(&k, 0, 64).await.unwrap();
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), current);
    assert_eq!(metrics(&store), (0, 0, 0, 0));
    let next = edit(&store, &k, "cold", "cold").await;
    assert_eq!(next.head, current.head + 1);
    assert_eq!(next.peer_id, current.peer_id);
    assert_eq!(metrics(&store), (1, 0, 1, 3));
    assert_eq!(
        store.doc_page(&k, 0, 64).await.unwrap().entries,
        original_page.entries
    );
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), next);
    store.close().await.unwrap();
}

#[tokio::test]
async fn pending_blocks_checkpoint_watermark_and_survives_long_tail_restart() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("pending.db").display());
    let k = key("pending");
    let store = Store::open(&url).await.unwrap();
    edit(&store, &k, "seed", "seed").await;
    let (first, second) = chain();
    let pending = store.doc_import(&k, "second", &second).await.unwrap();
    assert!(pending.durable && !pending.applied);
    for i in 0..CHECKPOINT_BATCHES + 2 {
        let current = edit(&store, &k, &format!("edit-{i}"), "local").await;
        assert_eq!(current.pending, 1);
    }
    assert_eq!(saved(&store, &k).await.head, 1);
    let before = store.doc_snapshot(&k).await.unwrap();
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    let duplicate = store.doc_import(&k, "second", &second).await.unwrap();
    assert!(duplicate.duplicate && !duplicate.applied);
    let completed = store.doc_import(&k, "first", &first).await.unwrap();
    assert_eq!(completed.snapshot.pending, 0);
    assert!(completed.applied);
    assert_eq!(saved(&store, &k).await.head as u64, completed.snapshot.head);
    let duplicate = store.doc_import(&k, "second", &second).await.unwrap();
    assert!(duplicate.duplicate && duplicate.applied);
    assert_eq!(duplicate.sequence, pending.sequence);
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), completed.snapshot);
    store.close().await.unwrap();
}

#[tokio::test]
async fn bounded_cache_eviction_restores_pending_and_preserves_receipts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("evicted");
    let seed = edit(&store, &k, "seed", "seed").await;
    let (first, second) = chain();
    store.doc_import(&k, "pending", &second).await.unwrap();
    for i in 0..CACHE_DOCUMENTS {
        edit(&store, &key(&format!("other-{i}")), "seed", "title").await;
        assert!(metrics(&store).0 <= CACHE_DOCUMENTS);
    }
    let previous = metrics(&store);
    let merged = store.doc_import(&k, "dependency", &first).await.unwrap();
    assert_eq!(merged.snapshot.pending, 0);
    assert_eq!(metrics(&store).2, previous.2 + 1);
    assert_eq!(metrics(&store).3, previous.3 + 1);
    let duplicate = store
        .doc_edit(&k, "seed", &[], &seed.text, "seed")
        .await
        .unwrap();
    assert!(duplicate.duplicate && duplicate.applied);
    assert_eq!(duplicate.sequence, 1);
    assert_eq!(duplicate.snapshot, merged.snapshot);
    store.close().await.unwrap();
}

#[tokio::test]
async fn damaged_checkpoint_and_summary_require_explicit_raw_rebuild() {
    for damage_summary in [false, true] {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let k = key("damaged-checkpoint");
        let before = edit(&store, &k, "seed", "seed").await;
        let page = store.doc_page(&k, 0, 64).await.unwrap();
        let old = saved(&store, &k).await;
        let mut broken: checkpoint::ActiveModel = old.into();
        if damage_summary {
            broken.operations = Set(0);
        } else {
            broken.snapshot = Set(vec![0; 32]);
        }
        broken.update(&store.connection).await.unwrap();
        store.forget_document(&k);
        assert_eq!(
            store
                .doc_edit(&k, "retry", &before.applied_version, "new", "new")
                .await,
            Err(DocumentError::Schema)
        );
        assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
        assert_eq!(store.doc_page(&k, 0, 64).await.unwrap(), page);
        assert_eq!(metrics(&store).0, 0);
        assert_eq!(store.doc_rebuild(&k).await.unwrap(), before);
        let retry = store
            .doc_edit(&k, "retry", &before.applied_version, "new", "new")
            .await
            .unwrap();
        assert!(!retry.duplicate && retry.applied && retry.durable);
        assert_eq!(retry.sequence, 2);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn rebuild_with_pending_discards_checkpoint_and_keeps_unresolved_raw() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("pending-rebuild");
    edit(&store, &k, "seed", "seed").await;
    let (first, second) = chain();
    let before = store
        .doc_import(&k, "pending", &second)
        .await
        .unwrap()
        .snapshot;
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), before);
    assert!(
        checkpoint::Entity::find_by_id(document_pk(&k))
            .one(&store.connection)
            .await
            .unwrap()
            .is_none()
    );
    store.forget_document(&k);
    let after = store
        .doc_import(&k, "first", &first)
        .await
        .unwrap()
        .snapshot;
    assert_eq!(after.pending, 0);
    assert!(
        store
            .doc_import(&k, "pending", &second)
            .await
            .unwrap()
            .applied
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn warm_projection_corruption_still_requires_explicit_rebuild() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("projection");
    let before = edit(&store, &k, "seed", "seed").await;
    let mut row: document::ActiveModel = document::Entity::find_by_id(document_pk(&k))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
        .into();
    row.title = Set("corrupted projection".into());
    row.update(&store.connection).await.unwrap();
    assert_eq!(
        store
            .doc_edit(&k, "retry", &before.applied_version, "new", "new")
            .await,
        Err(DocumentError::Schema)
    );
    assert_eq!(metrics(&store).0, 0);
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), before);
    assert!(
        !store
            .doc_edit(&k, "retry", &before.applied_version, "new", "new")
            .await
            .unwrap()
            .duplicate
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sql_failure_discards_warm_candidate_and_rolls_back_checkpoint() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("sql-failure");
    let before = edit(&store, &k, "seed", "seed").await;
    let checkpoint_before = saved(&store, &k).await;
    let page_before = store.doc_page(&k, 0, 64).await.unwrap();
    let tx = store.connection.begin().await.unwrap();
    let mut row = lock_document(&tx, &k).await.unwrap();
    let mut journal = Journal::load(&tx, &row).await.unwrap();
    let mut candidate = store.restore_document(&tx, &row, &journal).await.unwrap();
    let (raw, _) = chain();
    candidate
        .account(&metadata(&raw).unwrap(), raw.len())
        .unwrap();
    let index = journal.push(&k, "uncommitted".into(), raw);
    candidate.import(&journal.rows[index..]).unwrap();
    candidate.project(&mut row).unwrap();
    append_rows(&tx, &mut row, &journal, index).await.unwrap();
    candidate
        .checkpoint(&tx, &row, &journal, true)
        .await
        .unwrap();
    save_document(&tx, &row).await.unwrap();
    // A real SQL uniqueness violation after both projection and checkpoint writes.
    let duplicate: inbox::ActiveModel = journal.rows[index].clone().into();
    let result: Result<()> = inbox::Entity::insert(duplicate)
        .exec(&tx)
        .await
        .map(|_| ())
        .map_err(Into::into);
    assert!(result.is_err());
    assert_eq!(
        store
            .finish_document(tx, result, &k, Some((before.peer_id, candidate)))
            .await,
        Err(DocumentError::Database)
    );
    assert_eq!(metrics(&store).0, 0);
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    assert_eq!(store.doc_page(&k, 0, 64).await.unwrap(), page_before);
    assert_eq!(saved(&store, &k).await, checkpoint_before);
    let after = edit(&store, &k, "retry", "retried").await;
    assert_eq!(after.head, before.head + 1);
    assert_eq!(after.pending, 0);
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), after);
    store.close().await.unwrap();
}

#[tokio::test]
async fn checkpoint_preserves_capacity_charged_for_duplicate_raw_operations() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("capacity.db").display());
    let k = key("operations");
    let store = Store::open(&url).await.unwrap();
    let source = LoroDoc::new();
    source.set_peer_id(8810).unwrap();
    let atoms = MAX_DOCUMENT_TEXT_BYTES / 2;
    source
        .get_text("body")
        .insert(0, &"x".repeat(atoms))
        .unwrap();
    let seed = source.export(ExportMode::all_updates()).unwrap();
    let vv = source.oplog_vv();
    source.get_text("body").delete(0, atoms).unwrap();
    let raw = source.export(ExportMode::updates(&vv)).unwrap();
    store.doc_import(&k, "seed", &seed).await.unwrap();
    let count = MAX_DOCUMENT_OPERATIONS / atoms as u64 - 1;
    for i in 0..count {
        store
            .doc_import(&k, &format!("alias-{i}"), &raw)
            .await
            .unwrap();
    }
    let before = store.doc_rebuild(&k).await.unwrap();
    assert_eq!(
        saved(&store, &k).await.operations as u64,
        MAX_DOCUMENT_OPERATIONS
    );
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(
        store.doc_import(&k, "over", &raw).await,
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

#[tokio::test]
async fn checkpoint_preserves_peer_capacity_after_cache_eviction() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("peer-capacity");
    for peer in 0..MAX_DOCUMENT_PEERS {
        let source = LoroDoc::new();
        source.set_peer_id(peer as u64).unwrap();
        source.get_text("body").insert(0, "x").unwrap();
        let raw = source.export(ExportMode::all_updates()).unwrap();
        store
            .doc_import(&k, &format!("peer-{peer}"), &raw)
            .await
            .unwrap();
    }
    let before = store.doc_rebuild(&k).await.unwrap();
    assert_eq!(before.applied_version.len(), MAX_DOCUMENT_PEERS);
    assert_eq!(saved(&store, &k).await.peers.len(), MAX_DOCUMENT_PEERS * 8);
    store.forget_document(&k);
    let source = LoroDoc::new();
    source.set_peer_id(MAX_DOCUMENT_PEERS as u64).unwrap();
    source.get_text("body").insert(0, "overflow").unwrap();
    let raw = source.export(ExportMode::all_updates()).unwrap();
    assert_eq!(
        store.doc_import(&k, "over", &raw).await,
        Err(DocumentError::Capacity)
    );
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    store.close().await.unwrap();
}

#[tokio::test]
async fn layout_two_and_missing_raw_digest_are_rejected_without_migration() {
    use sea_orm::sea_query::{Alias, Table};
    for missing_digest in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            directory.path().join("old-layout.db").display()
        );
        let store = Store::open(&url).await.unwrap();
        if missing_digest {
            // Even an empty old physical layout must fail validation.
            store
                .connection
                .execute(
                    Table::alter()
                        .table(Alias::new("weft_document_inbox"))
                        .rename_column(Alias::new("raw_digest"), Alias::new("old_unused_column")),
                )
                .await
                .unwrap();
        } else {
            let k = key("layout-two");
            store.doc_snapshot(&k).await.unwrap();
            let mut row: document::ActiveModel = document::Entity::find_by_id(document_pk(&k))
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap()
                .into();
            row.schema_version = Set(2);
            row.update(&store.connection).await.unwrap();
        }
        assert_eq!(
            validate_schema(&store.connection).await,
            Err(DocumentError::Schema)
        );
        store.close().await.unwrap();
        assert!(matches!(
            Store::open(&url).await,
            Err(crate::StoreError::Schema)
        ));
    }
}
