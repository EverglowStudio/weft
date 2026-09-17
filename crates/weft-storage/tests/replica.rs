use weft_storage::{JournalEntry, ReplicaOperation, Store, StoreError};

const WORKSPACE: &str = "d08.lan-demo";

fn operation(id: &str, delta: i64) -> ReplicaOperation {
    ReplicaOperation {
        id: id.to_owned(),
        kind: "counter.add.v1".to_owned(),
        payload: delta.to_string().into_bytes(),
    }
}

fn entry(sequence: u64, id: &str, delta: i64) -> JournalEntry {
    JournalEntry {
        sequence,
        operation: operation(id, delta),
    }
}

async fn pull(sender: &Store, receiver: &Store) {
    let remote = sender.replica_snapshot(WORKSPACE).await.unwrap().replica_id;
    loop {
        let cursor = receiver.replica_cursor(WORKSPACE, &remote).await.unwrap();
        let page = sender.replica_page(WORKSPACE, cursor, 64).await.unwrap();
        receiver
            .replica_import(WORKSPACE, &remote, cursor, page.through, page.entries)
            .await
            .unwrap();
        if page.through == page.head {
            break;
        }
    }
}

#[tokio::test]
async fn offline_two_database_merge_uses_i128_and_preserves_existing_counter() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let original = a.add("same-id".into(), 42, 1).await.unwrap();
    let a_initial = a.replica_snapshot(WORKSPACE).await.unwrap();
    let b_initial = b.replica_snapshot(WORKSPACE).await.unwrap();
    assert_ne!(a_initial.replica_id, b_initial.replica_id);
    uuid::Uuid::parse_str(&a_initial.replica_id).unwrap();
    for id in ["same-id", "a2"] {
        a.replica_add(WORKSPACE, operation(id, i64::MAX))
            .await
            .unwrap();
    }
    b.replica_add(WORKSPACE, operation("b1", i64::MIN))
        .await
        .unwrap();
    assert_eq!(
        a.replica_snapshot(WORKSPACE).await.unwrap().total,
        (2 * i128::from(i64::MAX)).to_string()
    );
    pull(&a, &b).await;
    pull(&b, &a).await;
    pull(&a, &b).await;
    for store in [&a, &b] {
        let snapshot = store.replica_snapshot(WORKSPACE).await.unwrap();
        assert_eq!(snapshot.head, 3);
        assert_eq!(snapshot.total, (i128::from(i64::MAX) - 1).to_string());
    }
    assert_eq!(a.query().await.unwrap(), original);
    assert_eq!(b.query().await.unwrap().value, 0);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn replay_deduplicates_and_conflict_rolls_back_facts_projection_and_cursor() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let first = store
        .replica_add(WORKSPACE, operation("existing", 10))
        .await
        .unwrap();
    assert_eq!(
        store
            .replica_add(WORKSPACE, operation("existing", 10))
            .await
            .unwrap(),
        first
    );
    assert!(matches!(
        store
            .replica_add(WORKSPACE, operation("existing", 11))
            .await,
        Err(StoreError::Conflict)
    ));

    // The first entry is already inserted in the transaction; a conflict on the second must roll it back without advancing the cursor.
    assert!(matches!(
        store
            .replica_import(
                WORKSPACE,
                "remote",
                0,
                2,
                vec![entry(1, "new", 5), entry(2, "existing", 11)]
            )
            .await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(store.replica_snapshot(WORKSPACE).await.unwrap(), first);
    assert_eq!(store.replica_cursor(WORKSPACE, "remote").await.unwrap(), 0);
    assert_eq!(
        store
            .replica_page(WORKSPACE, 0, 64)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );

    let batch = vec![entry(1, "new", 5), entry(2, "existing", 10)];
    let merged = store
        .replica_import(WORKSPACE, "remote", 0, 2, batch.clone())
        .await
        .unwrap();
    assert_eq!((merged.head, merged.total.as_str()), (2, "15"));
    assert_eq!(store.replica_cursor(WORKSPACE, "remote").await.unwrap(), 2);
    assert!(matches!(
        store
            .replica_import(WORKSPACE, "remote", 0, 2, batch.clone())
            .await,
        Err(StoreError::CursorConflict)
    ));
    // The same fact arriving through another relay advances only that relay's cursor.
    assert_eq!(
        store
            .replica_import(WORKSPACE, "relay", 0, 2, batch)
            .await
            .unwrap(),
        merged
    );
    assert_eq!(store.replica_cursor(WORKSPACE, "relay").await.unwrap(), 2);
    assert_eq!(
        store
            .replica_add(WORKSPACE, operation("existing", 10))
            .await
            .unwrap(),
        merged
    );
    assert_eq!(
        store
            .replica_import(WORKSPACE, "remote", 2, 2, vec![])
            .await
            .unwrap(),
        merged
    );

    // Conflicting duplicate IDs within one batch also roll back; a later attempt with corrected content can commit.
    assert!(matches!(
        store
            .replica_import(
                WORKSPACE,
                "remote",
                2,
                4,
                vec![entry(3, "batch-id", 1), entry(4, "batch-id", 2)]
            )
            .await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(store.replica_snapshot(WORKSPACE).await.unwrap(), merged);
    assert_eq!(store.replica_cursor(WORKSPACE, "remote").await.unwrap(), 2);
    let fixed = store
        .replica_import(
            WORKSPACE,
            "remote",
            2,
            4,
            vec![entry(3, "batch-id", 1), entry(4, "batch-id", 1)],
        )
        .await
        .unwrap();
    assert_eq!((fixed.head, fixed.total.as_str()), (3, "16"));
    store.close().await.unwrap();
}

#[tokio::test]
async fn pages_are_bounded_and_imports_reject_gaps_and_cursor_mismatch() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    for (id, delta) in [("a", 1), ("b", 2), ("c", 3)] {
        store
            .replica_add(WORKSPACE, operation(id, delta))
            .await
            .unwrap();
    }
    let first = store.replica_page(WORKSPACE, 0, 2).await.unwrap();
    assert_eq!((first.head, first.through), (3, 2));
    assert_eq!(first.entries, vec![entry(1, "a", 1), entry(2, "b", 2)]);
    let second = store.replica_page(WORKSPACE, 2, 2).await.unwrap();
    assert_eq!((second.head, second.through), (3, 3));
    assert_eq!(second.entries, vec![entry(3, "c", 3)]);
    let empty = store.replica_page(WORKSPACE, 3, 64).await.unwrap();
    assert_eq!(empty.through, 3);
    assert!(empty.entries.is_empty());
    for (after, limit) in [(0, 0), (0, 65), (4, 64), (u64::MAX, 64)] {
        assert!(matches!(
            store.replica_page(WORKSPACE, after, limit).await,
            Err(StoreError::InvalidPage)
        ));
    }
    for (expected, through, entries) in [
        (0, 2, vec![entry(1, "x", 1)]),
        (0, 2, vec![entry(1, "x", 1), entry(3, "y", 1)]),
        (0, 2, vec![entry(2, "x", 1), entry(1, "y", 1)]),
        (1, 0, vec![]),
        (0, 1, vec![]),
        (u64::MAX, u64::MAX, vec![]),
        (
            0,
            65,
            (1..=65)
                .map(|sequence| entry(sequence, &sequence.to_string(), 1))
                .collect(),
        ),
    ] {
        assert!(matches!(
            store
                .replica_import(WORKSPACE, "remote", expected, through, entries)
                .await,
            Err(StoreError::InvalidPage)
        ));
    }
    assert!(matches!(
        store
            .replica_import(WORKSPACE, "remote", 1, 2, vec![entry(2, "x", 1)])
            .await,
        Err(StoreError::CursorConflict)
    ));
    assert_eq!(store.replica_cursor(WORKSPACE, "remote").await.unwrap(), 0);
    assert_eq!(store.replica_snapshot(WORKSPACE).await.unwrap().head, 3);
    store.close().await.unwrap();
}

#[tokio::test]
async fn reopen_preserves_identity_facts_projection_and_remote_cursor() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("replica.db").display());
    let store = Store::open(&url).await.unwrap();
    store
        .replica_add(WORKSPACE, operation("local", 7))
        .await
        .unwrap();
    let snapshot = store
        .replica_import(WORKSPACE, "remote", 0, 1, vec![entry(1, "import", -4)])
        .await
        .unwrap();
    let page = store.replica_page(WORKSPACE, 0, 64).await.unwrap();
    store.close().await.unwrap();
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.replica_snapshot(WORKSPACE).await.unwrap(), snapshot);
    assert_eq!(store.replica_page(WORKSPACE, 0, 64).await.unwrap(), page);
    assert_eq!(store.replica_cursor(WORKSPACE, "remote").await.unwrap(), 1);
    assert!(matches!(
        store
            .replica_import(WORKSPACE, "remote", 0, 1, vec![entry(1, "import", -4)])
            .await,
        Err(StoreError::CursorConflict)
    ));
    assert_eq!(
        store
            .replica_add(WORKSPACE, operation("import", -4))
            .await
            .unwrap(),
        snapshot
    );
    let next = store
        .replica_import(WORKSPACE, "remote", 1, 2, vec![entry(2, "next", 2)])
        .await
        .unwrap();
    assert_eq!((next.head, next.total.as_str()), (3, "5"));
    store.close().await.unwrap();
}

#[tokio::test]
async fn three_peers_forward_imported_facts_using_receiver_sequences() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let c = Store::open("sqlite::memory:").await.unwrap();
    a.replica_add(WORKSPACE, operation("a", 7)).await.unwrap();
    b.replica_add(WORKSPACE, operation("b", -2)).await.unwrap();
    c.replica_add(WORKSPACE, operation("c", 3)).await.unwrap();
    pull(&a, &b).await;
    let b_page = b.replica_page(WORKSPACE, 0, 64).await.unwrap();
    assert_eq!(b_page.entries, vec![entry(1, "b", -2), entry(2, "a", 7)]);
    pull(&b, &c).await;
    let c_page = c.replica_page(WORKSPACE, 0, 64).await.unwrap();
    assert_eq!(
        c_page.entries,
        vec![entry(1, "c", 3), entry(2, "b", -2), entry(3, "a", 7)]
    );
    pull(&c, &a).await;
    pull(&a, &b).await;
    pull(&b, &c).await;
    for store in [&a, &b, &c] {
        let snapshot = store.replica_snapshot(WORKSPACE).await.unwrap();
        assert_eq!((snapshot.head, snapshot.total.as_str()), (3, "8"));
    }
    a.close().await.unwrap();
    b.close().await.unwrap();
    c.close().await.unwrap();
}

#[tokio::test]
async fn validation_workspace_isolation_and_sync_facts_have_no_receipt_cap() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    for workspace in [
        "".to_owned(),
        "a/b".to_owned(),
        "a b".to_owned(),
        "中文".to_owned(),
        "x".repeat(129),
    ] {
        assert!(matches!(
            store.replica_snapshot(&workspace).await,
            Err(StoreError::InvalidWorkspace)
        ));
    }
    for remote in ["".to_owned(), "r".repeat(129)] {
        assert!(matches!(
            store.replica_cursor(WORKSPACE, &remote).await,
            Err(StoreError::InvalidReplica)
        ));
    }
    for payload in [
        "",
        "+1",
        "01",
        "-0",
        " 1",
        "1\n",
        "1.0",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        let mut invalid = operation("id", 1);
        invalid.payload = payload.as_bytes().to_vec();
        assert!(matches!(
            store.replica_add(WORKSPACE, invalid).await,
            Err(StoreError::InvalidOperation)
        ));
    }
    for invalid in [
        ReplicaOperation {
            kind: "unknown".into(),
            ..operation("id", 1)
        },
        ReplicaOperation {
            payload: vec![255],
            ..operation("id", 1)
        },
        operation("", 1),
        operation(&"i".repeat(129), 1),
    ] {
        assert!(matches!(
            store.replica_add(WORKSPACE, invalid).await,
            Err(StoreError::InvalidOperation)
        ));
    }
    let maximum_id = "x".repeat(128);
    store
        .replica_add(&maximum_id, operation(&maximum_id, 0))
        .await
        .unwrap();
    let other = store
        .replica_add("other", operation("id", -9))
        .await
        .unwrap();
    let original = store.add("receipt".into(), 7, 1).await.unwrap();
    for start in (0..1025u64).step_by(64) {
        let through = (start + 64).min(1025);
        let entries = (start + 1..=through)
            .map(|sequence| entry(sequence, &format!("op-{sequence}"), 1))
            .collect();
        store
            .replica_import(WORKSPACE, "remote", start, through, entries)
            .await
            .unwrap();
    }
    let current = store
        .replica_add(WORKSPACE, operation("id", 1))
        .await
        .unwrap();
    assert_eq!((current.head, current.total.as_str()), (1026, "1026"));
    assert_eq!(
        store
            .replica_add(WORKSPACE, operation("op-1", 1))
            .await
            .unwrap(),
        current
    );
    assert_eq!(
        store.replica_page(WORKSPACE, 0, 1).await.unwrap().entries,
        vec![entry(1, "op-1", 1)]
    );
    assert_eq!(store.replica_snapshot("other").await.unwrap(), other);
    assert_eq!(store.replica_cursor("other", "remote").await.unwrap(), 0);
    assert_eq!(store.query().await.unwrap(), original);
    assert!(matches!(
        store.add("full".into(), 1, 1).await,
        Err(StoreError::Capacity)
    ));
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_shared_workspace_locks_cursor_and_emits_committed_changes() {
    use std::{sync::Arc, time::Duration};
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture URL");
    Store::migrate(&url).await.unwrap();
    let a = Arc::new(Store::open(&url).await.unwrap());
    let b = Arc::new(Store::open(&url).await.unwrap());
    let workspace = uuid::Uuid::new_v4().to_string();
    let mut changes = a.changes().await.unwrap();
    let mut tasks = vec![];
    for id in 0..16 {
        for store in [a.clone(), b.clone()] {
            let workspace = workspace.clone();
            tasks.push(tokio::spawn(async move {
                store
                    .replica_add(&workspace, operation(&id.to_string(), i64::MAX))
                    .await
                    .unwrap();
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), changes.changed())
        .await
        .unwrap()
        .unwrap();
    let snapshot = a.replica_snapshot(&workspace).await.unwrap();
    assert_eq!(snapshot.head, 16);
    assert_eq!(snapshot.total, (16 * i128::from(i64::MAX)).to_string());
    assert_eq!(b.replica_snapshot(&workspace).await.unwrap(), snapshot);
    let (one, two) = tokio::join!(
        a.replica_import(&workspace, "remote", 0, 1, vec![entry(1, "import", -1)]),
        b.replica_import(&workspace, "remote", 0, 1, vec![entry(1, "import", -1)]),
    );
    assert!(matches!(
        (&one, &two),
        (Ok(_), Err(StoreError::CursorConflict)) | (Err(StoreError::CursorConflict), Ok(_))
    ));
    assert_eq!(a.replica_cursor(&workspace, "remote").await.unwrap(), 1);
    assert_eq!(a.replica_snapshot(&workspace).await.unwrap().head, 17);
    drop(changes);
    Arc::try_unwrap(a).ok().unwrap().close().await.unwrap();
    Arc::try_unwrap(b).ok().unwrap().close().await.unwrap();
}
