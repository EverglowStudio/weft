use organization_shards::{
    Command, EntryInput, Error, FRAGMENT_BYTES, ItemInput, OrderTarget, Result, SHARD_RECORDS,
    Store,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    path::Path,
    process::{Command as Process, Stdio},
    time::{Duration, Instant},
};

fn operation() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn sqlite(path: &Path) -> String {
    format!("sqlite://{}?mode=rwc", path.display())
}
fn item(key: impl Into<String>, kind: &str) -> ItemInput {
    let key = key.into();
    ItemInput {
        title: key.clone(),
        input_key: key,
        kind: kind.into(),
        properties: json!({"fixture":true}),
    }
}
fn entry(key: impl Into<String>, parent: &str, child: &str) -> EntryInput {
    EntryInput {
        input_key: key.into(),
        parent_id: parent.into(),
        child_id: child.into(),
        name: "shared-name".into(),
        order: OrderTarget::End,
    }
}

async fn transfer(from: &Store, to: &mut Store, operation: &str) -> Result<()> {
    assert!(
        to.receive(&from.export_operation(operation).await?)
            .await?
            .applied
    );
    Ok(())
}

async fn contracts(source_url: &str, replica_url: &str) -> Result<()> {
    let mut source = Store::open(source_url).await?;
    let mut replica = Store::open(replica_url).await?;
    assert_eq!(
        source.footprint().await?.items,
        0,
        "use an empty isolated database"
    );
    assert_eq!(
        replica.footprint().await?.items,
        0,
        "use an empty isolated replica database"
    );
    let seed = operation();
    let seed_command = Command::CreateItems(vec![
        item("root", "folder"),
        item("a", "folder"),
        item("b", "folder"),
        item("file", "file"),
    ]);
    let receipt = source.apply(&seed, seed_command.clone()).await?;
    let ids = receipt.result_ids.clone();
    let (root, a, b, file) = (&ids[0], &ids[1], &ids[2], &ids[3]);
    assert_eq!(source.apply(&seed, seed_command).await?, receipt);
    assert!(matches!(
        source.apply(&seed, Command::DeleteItem(root.clone())).await,
        Err(Error::Conflict(_))
    ));
    let root_record = source.item(root).await?.unwrap();
    assert_ne!(root_record.id, root_record.native_id);
    assert_ne!(root_record.id, root_record.doc_id);

    let links = operation();
    let mut inputs = vec![
        entry("a-root", root, a),
        entry("b-root", root, b),
        entry("file-root", root, file),
        entry("file-a", a, file),
        entry("cycle-a-b", a, b),
        entry("cycle-b-a", b, a),
        entry("self", b, b),
    ];
    inputs[2].name = "e\u{301}".into();
    inputs.push(EntryInput {
        name: "é".into(),
        ..entry("parallel", root, file)
    });
    let edge_receipt = source.apply(&links, Command::CreateEntries(inputs)).await?;
    let moved = edge_receipt.result_ids[2].clone();
    let delayed = replica
        .receive(&source.export_operation(&links).await?)
        .await?;
    assert!(delayed.durable && !delayed.applied);
    assert_eq!(replica.footprint().await?.entries, 0);
    transfer(&source, &mut replica, &seed).await?;
    assert!(replica.receipt(&links).await?.unwrap().applied);
    assert_eq!(
        source.children(root, None, 128).await?.entries,
        replica.children(root, None, 128).await?.entries
    );
    assert_eq!(source.parents(file, None, 128).await?.len(), 3);
    assert!(source.parents(root, None, 128).await?.is_empty());
    let names: Vec<_> = source
        .children(root, None, 128)
        .await?
        .entries
        .into_iter()
        .filter(|e| e.child_id == *file)
        .map(|e| e.name)
        .collect();
    assert_eq!(names, vec!["é", "é"]);

    // Fill real association records until one operation crosses the 4096-record boundary.
    let crossing = operation();
    source
        .apply(
            &crossing,
            Command::CreateEntries(
                (0..SHARD_RECORDS)
                    .map(|n| entry(format!("wide-{n}"), root, file))
                    .collect(),
            ),
        )
        .await?;
    let envelope = source.export_operation(&crossing).await?;
    assert_eq!(envelope.fragments.len(), 2);
    let original_count = replica.footprint().await?.entries;
    assert!(
        replica
            .receive_fragment(&envelope.fragments[1])
            .await?
            .is_none()
    );
    let pending = replica.receive_manifest(&envelope.manifest).await?;
    assert!(!pending.durable && !pending.applied);
    assert_eq!(replica.footprint().await?.entries, original_count);
    replica.close().await?;
    replica = Store::open(replica_url).await?;
    assert!(!replica.receipt(&crossing).await?.unwrap().applied);
    assert_eq!(replica.footprint().await?.entries, original_count);
    assert!(
        replica
            .receive_fragment(&envelope.fragments[0])
            .await?
            .unwrap()
            .applied
    );
    assert_eq!(
        replica.footprint().await?.entries,
        original_count + SHARD_RECORDS as u64
    );
    assert!(replica.receive(&envelope).await?.applied);
    let mut conflict = envelope.fragments[0].clone();
    conflict.bytes[0] ^= 1;
    assert!(matches!(
        replica.receive_fragment(&conflict).await,
        Err(Error::Conflict(_))
    ));

    // SQL pages must stay local: no Loro import, even on a cold Store.
    let reader = Store::open(source_url).await?;
    assert_eq!(reader.cache_stats().imports, 0);
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    loop {
        let page = reader.children(root, cursor.as_ref(), 128).await?;
        for entry in page.entries {
            assert!(seen.insert(entry.id));
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), SHARD_RECORDS + 4);
    assert_eq!(reader.cache_stats().imports, 0);

    let prior = source.entry_record(&moved).await?.unwrap();
    let change = operation();
    let move_command = Command::Move {
        entry_id: moved.clone(),
        parent_id: b.clone(),
        order: OrderTarget::Start,
    };
    source.apply(&change, move_command.clone()).await?;
    transfer(&source, &mut replica, &change).await?;
    let after = replica.entry_record(&moved).await?.unwrap();
    assert_eq!(
        (&prior.id, &prior.doc_id, &prior.native_id, &prior.child_id),
        (&after.id, &after.doc_id, &after.native_id, &after.child_id)
    );
    assert_eq!(&after.parent_id, b);

    // Two connections see none of the candidate's raw, identity mapping, or receipt before COMMIT.
    let rollback = operation();
    let before = source.footprint().await?;
    let failed = source
        .apply_with_hook(
            &rollback,
            Command::CreateItems(vec![item("rollback", "file")]),
            || async {
                assert!(reader.resolve_items(&["rollback".into()]).await?.is_empty());
                assert!(reader.receipt(&rollback).await?.is_none());
                assert_eq!(reader.footprint().await?.items, before.items);
                Err(Error::Injected)
            },
        )
        .await;
    assert!(matches!(failed, Err(Error::Injected)));
    assert!(source.resolve_items(&["rollback".into()]).await?.is_empty());
    assert!(source.receipt(&rollback).await?.is_none());
    assert_eq!(
        source.footprint().await?.history_update_bytes,
        before.history_update_bytes
    );
    assert_eq!(
        source.footprint().await?.snapshot_bytes,
        before.snapshot_bytes
    );
    reader.close().await?;

    // Losing the response after COMMIT preserves both public identity and the receipt on reopen.
    let ack = operation();
    let command = Command::CreateItems(vec![item("lost-ack", "document")]);
    let expected = source.apply(&ack, command.clone()).await?;
    source.close().await?;
    source = Store::open(source_url).await?;
    assert_eq!(source.apply(&ack, command).await?, expected);
    transfer(&source, &mut replica, &ack).await?;

    // Item deletion hides relationships through SQL joins. Restoring the Item does not restore an explicitly deleted Entry.
    let delete_item = operation();
    source
        .apply(&delete_item, Command::DeleteItem(file.clone()))
        .await?;
    transfer(&source, &mut replica, &delete_item).await?;
    assert!(replica.parents(file, None, 128).await?.is_empty());
    let delete_entry = operation();
    source
        .apply(&delete_entry, Command::DeleteEntry(moved.clone()))
        .await?;
    transfer(&source, &mut replica, &delete_entry).await?;
    let restore_item = operation();
    source
        .apply(&restore_item, Command::RestoreItem(file.clone()))
        .await?;
    transfer(&source, &mut replica, &restore_item).await?;
    assert!(!replica.entry_record(&moved).await?.unwrap().alive);
    assert!(!replica.parents(file, None, 128).await?.is_empty());
    let restore_entry = operation();
    source
        .apply(&restore_entry, Command::RestoreEntry(moved.clone()))
        .await?;
    transfer(&source, &mut replica, &restore_entry).await?;
    assert!(replica.entry_record(&moved).await?.unwrap().alive);

    // Concurrent delete and observed restore preserve native remove-wins semantics.
    let first_delete = operation();
    source
        .apply(&first_delete, Command::DeleteEntry(moved.clone()))
        .await?;
    transfer(&source, &mut replica, &first_delete).await?;
    let unseen_delete = operation();
    source
        .apply(&unseen_delete, Command::DeleteEntry(moved.clone()))
        .await?;
    let concurrent_restore = operation();
    replica
        .apply(&concurrent_restore, Command::RestoreEntry(moved.clone()))
        .await?;
    transfer(&replica, &mut source, &concurrent_restore).await?;
    transfer(&source, &mut replica, &unseen_delete).await?;
    assert!(!source.entry_record(&moved).await?.unwrap().alive);
    assert!(!replica.entry_record(&moved).await?.unwrap().alive);
    let final_restore = operation();
    source
        .apply(&final_restore, Command::RestoreEntry(moved.clone()))
        .await?;
    transfer(&source, &mut replica, &final_restore).await?;

    // A full placement register converges to one submitted parent+position pair.
    let left_op = operation();
    source
        .apply(
            &left_op,
            Command::Move {
                entry_id: moved.clone(),
                parent_id: a.clone(),
                order: OrderTarget::End,
            },
        )
        .await?;
    let left = source.entry_record(&moved).await?.unwrap();
    let right_op = operation();
    replica
        .apply(
            &right_op,
            Command::Move {
                entry_id: moved.clone(),
                parent_id: b.clone(),
                order: OrderTarget::End,
            },
        )
        .await?;
    let right = replica.entry_record(&moved).await?.unwrap();
    transfer(&source, &mut replica, &left_op).await?;
    transfer(&replica, &mut source, &right_op).await?;
    let merged = source.entry_record(&moved).await?.unwrap();
    let merged_remote = replica.entry_record(&moved).await?.unwrap();
    assert_eq!(
        (&merged.parent_id, &merged.position),
        (&merged_remote.parent_id, &merged_remote.position)
    );
    assert!(
        (&merged.parent_id, &merged.position) == (&left.parent_id, &left.position)
            || (&merged.parent_id, &merged.position) == (&right.parent_id, &right.position)
    );

    // Concurrent appends yield equal position values; tie ordering uses UUID and local repair emits ordinary replicated edits.
    let left_tie = operation();
    let left_entry = source
        .apply(
            &left_tie,
            Command::CreateEntries(vec![entry("tie-left", a, file)]),
        )
        .await?
        .result_ids[0]
        .clone();
    let right_tie = operation();
    let right_entry = replica
        .apply(
            &right_tie,
            Command::CreateEntries(vec![entry("tie-right", a, file)]),
        )
        .await?
        .result_ids[0]
        .clone();
    assert_eq!(
        source.entry_record(&left_entry).await?.unwrap().position,
        replica.entry_record(&right_entry).await?.unwrap().position
    );
    transfer(&source, &mut replica, &left_tie).await?;
    transfer(&replica, &mut source, &right_tie).await?;
    let mut ties = [left_entry, right_entry];
    ties.sort();
    let repair = operation();
    source
        .apply(
            &repair,
            Command::Move {
                entry_id: moved.clone(),
                parent_id: a.clone(),
                order: OrderTarget::Before(ties[1].clone()),
            },
        )
        .await?;
    transfer(&source, &mut replica, &repair).await?;
    let order: Vec<_> = source
        .children(a, None, 128)
        .await?
        .entries
        .into_iter()
        .map(|e| e.id)
        .collect();
    let gap = order.iter().position(|id| id == &ties[0]).unwrap();
    assert_eq!(
        &order[gap..gap + 3],
        &[ties[0].clone(), moved, ties[1].clone()]
    );
    assert_eq!(
        source.children(a, None, 128).await?.entries,
        replica.children(a, None, 128).await?.entries
    );

    let oversized = Command::CreateItems(
        (0..=SHARD_RECORDS)
            .map(|n| item(format!("budget-{n}"), "file"))
            .collect(),
    );
    assert!(matches!(
        source.apply(&operation(), oversized).await,
        Err(Error::Budget(_))
    ));
    let too_large = organization_shards::Fragment {
        operation_id: operation(),
        doc_id: operation(),
        bytes: vec![0; FRAGMENT_BYTES + 1],
    };
    assert!(matches!(
        source.receive_fragment(&too_large).await,
        Err(Error::Budget(_))
    ));
    assert!(matches!(
        source.children(root, None, 129).await,
        Err(Error::Budget(_))
    ));
    let audited = source.audit().await?;
    assert_eq!(audited.items, 5);
    assert_eq!(audited.entries, (SHARD_RECORDS + 10) as u64);
    assert!(audited.max_shard_records <= SHARD_RECORDS as u64);
    replica.audit().await?;
    source.close().await?;
    replica.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_contracts() -> Result<()> {
    let directory = tempfile::tempdir()?;
    contracts(
        &sqlite(&directory.path().join("source.db")),
        &sqlite(&directory.path().join("replica.db")),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two empty isolated PostgreSQL databases; run explicitly, never silently skip"]
async fn postgres_contracts() -> Result<()> {
    let source =
        std::env::var("P03_TEST_POSTGRES_URL").expect("set the isolated source PostgreSQL URL");
    let replica = std::env::var("P03_TEST_POSTGRES_REPLICA_URL")
        .expect("set the isolated replica PostgreSQL URL");
    assert_ne!(source, replica);
    contracts(&source, &replica).await?;
    strong_stop_contract(Some(&source)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_sigkill_before_commit_and_after_commit_before_ack() -> Result<()> {
    strong_stop_contract(None).await
}

async fn strong_stop_contract(postgres_url: Option<&str>) -> Result<()> {
    let directory = tempfile::tempdir()?;
    for phase in ["before", "after"] {
        let db = directory.path().join(format!("{phase}.db"));
        let marker = directory.path().join(format!("{phase}.ready"));
        let url = postgres_url
            .map(str::to_owned)
            .unwrap_or_else(|| sqlite(&db));
        let existing = Store::open(&url).await?;
        let baseline = existing.footprint().await?;
        existing.close().await?;
        let mut command = Process::new(env!("CARGO_BIN_EXE_organization-shards"));
        if let Some(url) = postgres_url {
            command.env("P03_CRASH_DATABASE_URL", url);
        } else {
            command.env_remove("P03_CRASH_DATABASE_URL");
        }
        let mut child = command
            .arg("crash-worker")
            .arg(&db)
            .arg(&marker)
            .arg(phase)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?;
        let start = Instant::now();
        while !marker.exists() {
            if let Some(status) = child.try_wait()? {
                panic!("crash worker exited before checkpoint: {status}");
            }
            if start.elapsed() > Duration::from_secs(30) {
                child.kill()?;
                child.wait()?;
                panic!("crash worker checkpoint timeout");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        child.kill()?;
        assert!(!child.wait()?.success());
        let mut reopened = Store::open(&url).await?;
        let id = "00000000-0000-4000-8000-000000000001";
        if phase == "before" {
            assert!(reopened.receipt(id).await?.is_none());
            assert!(
                reopened
                    .resolve_items(&["crash-item".into()])
                    .await?
                    .is_empty()
            );
            let actual = reopened.footprint().await?;
            assert_eq!(actual.history_update_bytes, baseline.history_update_bytes);
            assert_eq!(actual.snapshot_bytes, baseline.snapshot_bytes);
            assert_eq!(actual.items, baseline.items);
        } else {
            let receipt = reopened.receipt(id).await?.unwrap();
            assert!(receipt.applied && receipt.durable);
            let retry = reopened
                .apply(
                    id,
                    Command::CreateItems(vec![ItemInput {
                        input_key: "crash-item".into(),
                        kind: "folder".into(),
                        title: "crash".into(),
                        properties: json!({}),
                    }]),
                )
                .await?;
            assert_eq!(receipt, retry);
            assert_eq!(reopened.footprint().await?.items, baseline.items + 1);
        }
        reopened.audit().await?;
        reopened.close().await?;
    }
    Ok(())
}
