use super::*;
use sea_orm::sea_query::{Alias, ColumnDef, Table};

fn key(id: &str) -> DocumentKey {
    DocumentKey {
        app_id: "aster".into(),
        workspace_id: "storage-proof".into(),
        document_id: id.into(),
    }
}

#[test]
fn command_digest_domain_fields_and_canonical_version() {
    let original = key("digest");
    let digest = command_digest(&original, "cmd", &[], "你好", "title");
    assert_eq!(digest.len(), 32);
    assert_eq!(
        digest,
        command_digest(&original, "cmd", &[], "你好", "title")
    );
    let mut other = original.clone();
    other.app_id.push('x');
    assert_ne!(digest, command_digest(&other, "cmd", &[], "你好", "title"));
    other = original.clone();
    other.workspace_id.push('x');
    assert_ne!(digest, command_digest(&other, "cmd", &[], "你好", "title"));
    other = original.clone();
    other.document_id.push('x');
    assert_ne!(digest, command_digest(&other, "cmd", &[], "你好", "title"));
    assert_ne!(
        digest,
        command_digest(&original, "cmdx", &[], "你好", "title")
    );
    assert_ne!(
        digest,
        command_digest(&original, "cmd", &[], "你", "好title")
    );
    assert_ne!(
        command_digest(&original, "cmd", &[], "é", ""),
        command_digest(&original, "cmd", &[], "e\u{301}", "")
    );
    let vv = encode_version(&[DocumentPeerVersion {
        peer_id: 1,
        counter: 1,
    }])
    .unwrap();
    assert_ne!(
        digest,
        command_digest(&original, "cmd", &vv, "你好", "title")
    );
    assert_eq!(
        encode_version(&[
            DocumentPeerVersion {
                peer_id: 2,
                counter: 1
            },
            DocumentPeerVersion {
                peer_id: 1,
                counter: 1
            }
        ]),
        Err(DocumentError::InvalidVersion)
    );
    // Delimiters occurring inside one scope component cannot impersonate another scope.
    let x = DocumentKey {
        app_id: "a/b".into(),
        workspace_id: "c".into(),
        document_id: "d".into(),
    };
    let y = DocumentKey {
        app_id: "a".into(),
        workspace_id: "b/c".into(),
        document_id: "d".into(),
    };
    assert_ne!(
        command_digest(&x, "cmd", &[], "", ""),
        command_digest(&y, "cmd", &[], "", "")
    );
}

#[tokio::test]
async fn long_document_receipts_store_real_fixed_size_digests() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("receipt-proof.db");
    let url = format!("sqlite:{}", path.display());
    let store = Store::open(&url).await.unwrap();
    let k = key("long");
    let text = "文".repeat(16_000);
    let mut current = store.doc_snapshot(&k).await.unwrap();
    let mut old_payload_bytes = 0usize;
    for i in 0..32 {
        let command = format!("long-{i:02}");
        let title = format!("标题{i}");
        old_payload_bytes += text.len()
            + title.len()
            + command.len()
            + encode_version(&current.applied_version).unwrap().len();
        current = store
            .doc_edit(&k, &command, &current.applied_version, &text, &title)
            .await
            .unwrap()
            .snapshot;
    }
    let receipts = receipt::Entity::find()
        .all(&store.connection)
        .await
        .unwrap();
    assert_eq!(receipts.len(), 32);
    assert!(receipts.iter().all(|r| r.command_digest.len() == 32));
    let digest_bytes = receipts
        .iter()
        .map(|r| r.command_digest.len())
        .sum::<usize>();
    let payload_bytes = receipts
        .iter()
        .map(|r| r.command_digest.len() + r.command_id.len())
        .sum::<usize>();
    let total_receipt_value_bytes = receipts
        .iter()
        .map(|r| {
            r.app_id.len()
                + r.workspace_id.len()
                + r.document_id.len()
                + r.command_id.len()
                + r.command_digest.len()
                + r.batch_id.len()
                + std::mem::size_of::<i64>()
        })
        .sum::<usize>();
    let row = document::Entity::find_by_id(document_pk(&k))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.receipt_count, 32);
    assert_eq!(row.receipt_bytes as usize, payload_bytes);
    assert_eq!(digest_bytes, 1024);
    assert!(old_payload_bytes > MAX_DOCUMENT_RECEIPT_BYTES);
    assert!(total_receipt_value_bytes < 5 * 1024);
    assert_eq!(current.text, text);
    assert_eq!(store.doc_rebuild(&k).await.unwrap(), current);
    store.close().await.unwrap();
    let database_bytes = std::fs::metadata(&path).unwrap().len();
    eprintln!(
        "receipt-storage-proof commands=32 text_utf8_bytes={} old_payload_bytes={} digest_bytes={} receipt_accounted_bytes={} receipt_value_bytes={} sqlite_file_bytes={}",
        text.len(),
        old_payload_bytes,
        digest_bytes,
        payload_bytes,
        total_receipt_value_bytes,
        database_bytes
    );
    let store = Store::open(&url).await.unwrap();
    let retry = store
        .doc_edit(&k, "long-00", &[], &text, "标题0")
        .await
        .unwrap();
    assert!(retry.duplicate && retry.applied);
    assert_eq!(retry.snapshot, current);
    store.close().await.unwrap();
}

#[tokio::test]
async fn old_receipt_layout_is_rejected_even_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("legacy.db").display());
    let store = Store::open(&url).await.unwrap();
    // Recreate the old physical receipt layout using the SQL builder, without a migration path.
    store
        .connection
        .execute(
            Table::alter()
                .table(Alias::new("weft_document_receipt"))
                .rename_column(Alias::new("command_digest"), Alias::new("expected_version")),
        )
        .await
        .unwrap();
    for column in ["text", "title"] {
        store
            .connection
            .execute(
                Table::alter()
                    .table(Alias::new("weft_document_receipt"))
                    .add_column(
                        ColumnDef::new(Alias::new(column))
                            .text()
                            .not_null()
                            .default(""),
                    ),
            )
            .await
            .unwrap();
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

#[tokio::test]
async fn old_document_layout_version_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("legacy-version.db").display());
    let store = Store::open(&url).await.unwrap();
    let k = key("old-version");
    store.doc_snapshot(&k).await.unwrap();
    let row = document::Entity::find_by_id(document_pk(&k))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut row: document::ActiveModel = row.into();
    row.schema_version = Set(1);
    row.update(&store.connection).await.unwrap();
    assert_eq!(store.doc_snapshot(&k).await, Err(DocumentError::Schema));
    store.close().await.unwrap();
    assert!(matches!(
        Store::open(&url).await,
        Err(crate::StoreError::Schema)
    ));
}

#[tokio::test]
async fn corrupted_receipt_digest_is_rejected() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("corrupt-receipt");
    store
        .doc_edit(&k, "cmd", &[], "text", "title")
        .await
        .unwrap();
    let row = receipt::Entity::find()
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut row: receipt::ActiveModel = row.into();
    row.command_digest = Set(vec![0; 31]);
    row.update(&store.connection).await.unwrap();
    assert_eq!(
        store.doc_edit(&k, "cmd", &[], "text", "title").await,
        Err(DocumentError::Schema)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn pure_import_retries_skip_unrelated_history_but_validate_requested_bytes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let k = key("retry-fast-path");
    let first = store
        .doc_edit(&k, "one", &[], "one", "title")
        .await
        .unwrap();
    store
        .doc_edit(
            &k,
            "two",
            &first.snapshot.applied_version,
            "one-two",
            "title",
        )
        .await
        .unwrap();
    let mut page = store.doc_page(&k, 0, 64).await.unwrap();
    let unrelated = page.entries.remove(0);
    let requested = page.entries.remove(0);
    // Also keep a genuinely pending requested update to distinguish durable and applied ACKs.
    let pending_doc = LoroDoc::new();
    pending_doc.set_peer_id(1777).unwrap();
    pending_doc.get_text("body").insert(0, "missing").unwrap();
    pending_doc.commit();
    let vv = pending_doc.oplog_vv();
    pending_doc.get_text("body").insert(0, "pending").unwrap();
    let pending = pending_doc.export(ExportMode::updates(&vv)).unwrap();
    store.doc_import(&k, "pending", &pending).await.unwrap();
    let before = store.doc_snapshot(&k).await.unwrap();
    assert_eq!(before.pending, 1);

    let row = inbox_query(&k)
        .filter(inbox::Column::BatchId.eq(&unrelated.batch_id))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let mut corrupt: inbox::ActiveModel = row.into();
    // Same length preserves accounting; a full-history restore must still reject these bytes.
    corrupt.raw = Set(vec![0; unrelated.bytes.len()]);
    corrupt.update(&store.connection).await.unwrap();
    let entries = [
        DocumentImport {
            batch_id: requested.batch_id.clone(),
            bytes: requested.bytes.clone(),
        },
        DocumentImport {
            batch_id: "pending".into(),
            bytes: pending.clone(),
        },
        DocumentImport {
            batch_id: requested.batch_id.clone(),
            bytes: requested.bytes.clone(),
        },
    ];
    let result = store.doc_import_many(&k, &entries).await.unwrap();
    assert_eq!(result.snapshot, before);
    assert_eq!(result.receipts.len(), 3);
    assert!(result.receipts.iter().all(|r| r.duplicate && r.durable));
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| r.applied)
            .collect::<Vec<_>>(),
        [true, false, true]
    );
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| r.sequence)
            .collect::<Vec<_>>(),
        [requested.sequence, 3, requested.sequence]
    );
    assert_eq!(
        store
            .doc_import(&k, &requested.batch_id, &requested.bytes)
            .await
            .unwrap()
            .snapshot,
        before
    );

    let mut conflict = entries.clone();
    conflict[2].bytes = pending;
    assert_eq!(
        store.doc_import_many(&k, &conflict).await,
        Err(DocumentError::Conflict)
    );
    // Correctly matching an ID cannot hide changed raw bytes or corrupt requested metadata.
    assert_eq!(
        store
            .doc_import(&k, &unrelated.batch_id, &unrelated.bytes)
            .await,
        Err(DocumentError::Conflict)
    );
    assert_eq!(
        store
            .doc_import(&k, &unrelated.batch_id, &vec![0; unrelated.bytes.len()])
            .await,
        Err(DocumentError::InvalidBatch)
    );
    let mut mixed = entries.to_vec();
    mixed.push(DocumentImport {
        batch_id: "new-alias".into(),
        bytes: requested.bytes.clone(),
    });
    assert_eq!(
        store.doc_import_many(&k, &mixed).await,
        Err(DocumentError::InvalidBatch)
    );
    assert_eq!(
        store.doc_rebuild(&k).await,
        Err(DocumentError::InvalidBatch)
    );
    assert_eq!(store.doc_snapshot(&k).await.unwrap(), before);
    assert!(
        inbox_query(&k)
            .filter(inbox::Column::BatchId.eq("new-alias"))
            .one(&store.connection)
            .await
            .unwrap()
            .is_none()
    );
    store.close().await.unwrap();
}
