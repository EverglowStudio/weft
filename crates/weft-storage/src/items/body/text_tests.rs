use super::{
    tests::{document, entry, saved},
    *,
};

fn multibyte_text(bytes: usize, upper_alphabet: bool) -> String {
    assert_eq!(bytes % 4, 0);
    let base = if upper_alphabet { 0x90000 } else { 0x10000 };
    let mut state = 0xd1b54a32d192ed03u64;
    let mut text = String::with_capacity(bytes);
    while text.len() < bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        // Disjoint alphabets keep both common edges empty on full replacement.
        // High entropy also exercises real raw splitting, unlike repeated text.
        text.push(char::from_u32(base + (state % 0x80000) as u32).unwrap());
    }
    text
}

#[tokio::test]
async fn document_text_mebibyte_to_short_retries_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("short-replacement.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let key = document(&store, "large-to-short").await;
    let original = multibyte_text(1024 * 1024, false);
    assert_eq!(original.len(), 1024 * 1024);
    let seeded = store
        .item_body_edit(&key, "seed", None, &original)
        .await
        .unwrap();
    let expected = &seeded.snapshot.state.applied_version;
    let replacement = "replacement\n汉字";
    let changed = store
        .item_body_edit(&key, "replace", Some(expected), replacement)
        .await
        .unwrap();
    assert!(changed.receipt.durable && changed.receipt.applied);
    assert!(!changed.receipt.duplicate);
    assert_eq!(changed.snapshot.text.as_deref(), Some(replacement));
    assert_eq!(changed.snapshot.structured, None);
    assert_eq!(changed.snapshot.state.key, key);
    assert_eq!(
        store
            .item_body_edit(&key, "stale", Some(expected), "must not commit")
            .await,
        Err(ItemError::StaleVersion)
    );
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), changed.snapshot);
    assert_eq!(
        store.item_body_rebuild(&key).await.unwrap(),
        changed.snapshot
    );
    let duplicate = store
        .item_body_edit(&key, "replace", Some(expected), replacement)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, changed.receipt.batch_id);
    assert_eq!(duplicate.receipt.sequence, changed.receipt.sequence);
    assert_eq!(duplicate.snapshot, changed.snapshot);
    assert_eq!(
        store
            .item_body_edit(&key, "replace", None, replacement)
            .await,
        Err(ItemError::Conflict)
    );
    assert_eq!(store.item_body_get(&key).await.unwrap(), changed.snapshot);
    store.close().await.unwrap();
}

#[tokio::test]
async fn document_text_four_mebibyte_replacement_keeps_each_raw_frontier_valid() {
    let dir = tempfile::tempdir().unwrap();
    let source_url = format!("sqlite:{}", dir.path().join("source.db").display());
    let target_url = format!("sqlite:{}", dir.path().join("target.db").display());
    let source = Store::open(&source_url).await.unwrap();
    let key = document(&source, "full-replacement").await;
    let original = multibyte_text(MAX_ITEM_BODY_BYTES, false);
    let replacement = multibyte_text(MAX_ITEM_BODY_BYTES, true);
    assert_eq!(original.len(), MAX_ITEM_BODY_BYTES);
    assert_eq!(replacement.len(), original.len());
    let seeded = source
        .item_body_edit(&key, "seed", None, &original)
        .await
        .unwrap();
    let changed = source
        .item_body_edit(
            &key,
            "replace",
            Some(&seeded.snapshot.state.applied_version),
            &replacement,
        )
        .await
        .unwrap();
    assert!(changed.receipt.durable && changed.receipt.applied);
    assert!(changed.snapshot.state.head > seeded.snapshot.state.head + 1);
    assert_eq!(changed.receipt.sequence, changed.snapshot.state.head);
    assert_eq!(changed.snapshot.text.as_deref(), Some(replacement.as_str()));

    // Import every actual raw piece independently, with real database close/open
    // boundaries. An insert-before-delete replacement cannot pass these limits.
    let mut after = 0;
    while after < changed.snapshot.state.head {
        let page = source.item_body_page(&key, after, 1).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.through, after + 1);
        let batch = &page.entries[0];
        assert!(batch.bytes.len() <= MAX_ITEM_BODY_BATCH_BYTES);
        let target = Store::open(&target_url).await.unwrap();
        let imported = target
            .item_body_import_many(&key, &[entry(&key, &batch.batch_id, &batch.bytes)])
            .await
            .unwrap();
        assert!(imported.receipts[0].durable && imported.receipts[0].applied);
        let prefix = target.item_body_get(&key).await.unwrap();
        assert_eq!(prefix.state.pending, 0);
        assert_eq!(prefix.state.availability, ItemBodyAvailability::Ready);
        assert_eq!(prefix.structured, None);
        assert!(prefix.text.as_ref().unwrap().len() <= MAX_ITEM_BODY_BYTES);
        target.close().await.unwrap();
        let target = Store::open(&target_url).await.unwrap();
        assert_eq!(target.item_body_get(&key).await.unwrap(), prefix);
        assert_eq!(target.item_body_rebuild(&key).await.unwrap(), prefix);
        target.close().await.unwrap();
        after = page.through;
    }
    let target = Store::open(&target_url).await.unwrap();
    let received = target.item_body_get(&key).await.unwrap();
    assert_eq!(received.text, changed.snapshot.text);
    assert_eq!(
        received.state.applied_version,
        changed.snapshot.state.applied_version
    );
    target.close().await.unwrap();
    source.close().await.unwrap();

    let source = Store::open(&source_url).await.unwrap();
    assert_eq!(source.item_body_get(&key).await.unwrap(), changed.snapshot);
    assert_eq!(
        source.item_body_rebuild(&key).await.unwrap(),
        changed.snapshot
    );
    let duplicate = source
        .item_body_edit(
            &key,
            "replace",
            Some(&seeded.snapshot.state.applied_version),
            &replacement,
        )
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, changed.receipt.batch_id);
    assert_eq!(duplicate.snapshot, changed.snapshot);
    source.close().await.unwrap();
}

async fn assert_small_delta(store: &Store, key: &ItemBodyKey, head: u64) {
    let page = store.item_body_page(key, head, 64).await.unwrap();
    let operations: u64 = page
        .entries
        .iter()
        .map(|batch| metadata(&batch.bytes).unwrap().1)
        .sum();
    assert!(
        (1..=8).contains(&operations),
        "unexpected rewrite: {operations}"
    );
    assert_eq!(page.through, page.state.head);
}

#[tokio::test]
async fn document_text_full_body_small_delta_preserves_unicode_edges() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "small-delta-full-body").await;
    let original = multibyte_text(MAX_ITEM_BODY_BYTES, false);
    let seeded = store
        .item_body_edit(&key, "seed", None, &original)
        .await
        .unwrap();
    let mut edited = original.clone();
    let offset = MAX_ITEM_BODY_BYTES / 2;
    // Replace one astral scalar with three scalars of the same UTF-8 byte length.
    // Both retained edges are large, and an insert-first edit would exceed 4 MiB.
    edited.replace_range(offset..offset + 4, "e\u{301}a");
    assert_eq!(edited.len(), MAX_ITEM_BODY_BYTES);
    let changed = store
        .item_body_edit(
            &key,
            "delta",
            Some(&seeded.snapshot.state.applied_version),
            &edited,
        )
        .await
        .unwrap();
    assert_eq!(changed.snapshot.text.as_deref(), Some(edited.as_str()));
    assert_small_delta(&store, &key, seeded.snapshot.state.head).await;
    let unchanged = store
        .item_body_edit(
            &key,
            "unchanged",
            Some(&changed.snapshot.state.applied_version),
            &edited,
        )
        .await
        .unwrap();
    assert_eq!(
        unchanged.snapshot.state.applied_version,
        changed.snapshot.state.applied_version
    );
    assert_eq!(
        store.item_body_rebuild(&key).await.unwrap(),
        unchanged.snapshot
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn document_text_small_separated_edits_preserve_shared_interior() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = document(&store, "separated-deltas").await;
    let interior = "é🙂e\u{301}".repeat(12);
    let original = format!("A旧{interior}旧Z");
    let edited = format!("A新{interior}新Z");
    let seeded = store
        .item_body_edit(&key, "seed", None, &original)
        .await
        .unwrap();
    let changed = store
        .item_body_edit(&key, "deltas", None, &edited)
        .await
        .unwrap();
    assert_eq!(changed.snapshot.text.as_deref(), Some(edited.as_str()));
    assert_small_delta(&store, &key, seeded.snapshot.state.head).await;
    assert_eq!(
        store.item_body_rebuild(&key).await.unwrap(),
        changed.snapshot
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn document_text_large_candidate_sql_failure_rolls_back_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("rollback.db").display());
    let store = Store::open(&url).await.unwrap();
    let key = document(&store, "large-rollback").await;
    let original = multibyte_text(1024 * 1024, false);
    let replacement = multibyte_text(1024 * 1024, true);
    let before = store
        .item_body_edit(&key, "seed", None, &original)
        .await
        .unwrap()
        .snapshot;
    let page_before = store.item_body_page(&key, 0, 64).await.unwrap();
    let row_before = saved(&store, &key).await;
    let tx = persistence::begin_transaction(&store).await.unwrap();
    let result: ItemResult<((), Option<Retained>)> = async {
        let mut row = lock_body(&tx, &key, false).await?.unwrap();
        let journal = Journal::load(&tx, &row).await?;
        let doc = store.body_candidate(&tx, &row, &journal, false).await?;
        doc.set_peer_id(row.peer_id.parse().unwrap()).unwrap();
        let previous = doc.oplog_vv();
        BodyCommand::Text(&replacement).apply(&doc, &key)?;
        doc.commit();
        assert_eq!(
            projection(&doc, &key)?.text.as_deref(),
            Some(replacement.as_str())
        );
        let expected = crdt::encode_version(&before.state.applied_version)?;
        let digest = command_digest(&key, "retry", Some(&expected), &replacement);
        let batch =
            append_command(&tx, &mut row, &doc, &previous, &journal, "retry", &digest).await?;
        finalize(&tx, &mut row, &doc, true).await?;
        // Fail after the new raw, receipt, projection and checkpoint were written.
        // The real duplicate-key error uses SeaORM rather than a production hook.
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
    assert_eq!(
        store.item_body_page(&key, 0, 64).await.unwrap(),
        page_before
    );
    assert_eq!(saved(&store, &key).await, row_before);
    assert!(
        updates(&key)
            .filter(body_update::Column::CommandId.eq("retry"))
            .one(&store.connection)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.body_cache_guard().metrics().0, 0);
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), before);
    assert_eq!(store.item_body_rebuild(&key).await.unwrap(), before);
    let retried = store
        .item_body_edit(
            &key,
            "retry",
            Some(&before.state.applied_version),
            &replacement,
        )
        .await
        .unwrap();
    assert!(!retried.receipt.duplicate);
    assert_eq!(retried.snapshot.text.as_deref(), Some(replacement.as_str()));
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), retried.snapshot);
    let duplicate = store
        .item_body_edit(
            &key,
            "retry",
            Some(&before.state.applied_version),
            &replacement,
        )
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, retried.receipt.batch_id);
    assert_eq!(duplicate.snapshot, retried.snapshot);
    store.close().await.unwrap();
}
