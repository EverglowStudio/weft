//! Source-only contracts for the central SQLite queue. Existing recovery and
//! publication implementations are exercised directly; no fake filesystem/SQL.

use super::*;
use crate::{
    create_schema,
    disk::Disk,
    entities::{root, session},
    journal::{Journal, save},
    pins::Pins,
    types::{Mutation, decode, encode},
    validate_schema,
    worker::Worker,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, Set,
    sea_query::{Expr, Index, Table},
};
use weft_core::files::Manifest;

fn manifest(file: &ItemFile) -> Manifest {
    Manifest {
        hash: file.hash.clone(),
        size: file.size,
    }
}

async fn worker(f: &Fixture, name: &str, store: Arc<Store>) -> Worker {
    let node = store.identity().await.unwrap();
    let disk = Arc::new(Disk::open(&f.root.path().join(name), &node, Default::default()).unwrap());
    let journal = Journal::open(
        store,
        disk.root_id.clone(),
        node,
        limits(),
        disk.has_payloads().unwrap(),
    )
    .await
    .unwrap();
    Worker {
        journal,
        disk,
        files: f.files.clone(),
        pins: Pins::default(),
    }
}

async fn hydrate(w: &Worker, f: &Fixture, request: &OpenWrite) {
    let (progress, _) = tokio::sync::watch::channel(Progress::Queued);
    w.open(request, f.source(), &CancellationToken::new(), &progress)
        .await
        .unwrap();
}

async fn projected(w: &Worker, session_id: &str) -> SessionObligations {
    let tx = w.journal.store.connection().begin().await.unwrap();
    let value = session_obligations(&tx, &w.disk.root_id, session_id)
        .await
        .unwrap()
        .unwrap();
    tx.rollback().await.unwrap();
    value
}

async fn assert_roles(w: &Worker, session_id: &str, phase: Phase, source: bool, pending: bool) {
    let value = projected(w, session_id).await;
    assert_eq!(value.snapshot.phase, phase);
    assert_eq!(value.recovery_source.is_some(), source);
    assert_eq!(value.pending_file.is_some(), pending);
    if source {
        let file = value.recovery_source.unwrap();
        assert_eq!(file.hash, value.snapshot.request.initial_file.hash);
        assert_eq!(file.size, value.snapshot.request.initial_file.size);
    }
    if pending {
        let file = value.pending_file.unwrap();
        let expected = &value.snapshot.pending.unwrap().new_file;
        assert_eq!(file.hash, expected.hash);
        assert_eq!(file.size, expected.size);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real SQLite/work/redo/CAS recovery and projection lifecycle"]
async fn recovery_publication_ack_and_cleanup_preserve_only_the_two_live_roles() {
    let f = Fixture::new(b"original").await;
    let sid = &f.request.session_id;
    let w = worker(&f, "projection-dirty", f.store.clone()).await;
    w.journal.create(&f.request).await.unwrap();
    assert_roles(&w, sid, Phase::Initializing, true, false).await;
    drop(w);
    let reopened = Arc::new(Store::open(&f.url()).await.unwrap());
    let w = worker(&f, "projection-dirty", reopened.clone()).await;
    w.recover().await.unwrap();
    assert_roles(&w, sid, Phase::Initializing, true, false).await;
    hydrate(&w, &f, &f.request).await;
    assert_roles(&w, sid, Phase::Dirty, false, false).await;

    let op = id();
    let bytes = b"modified";
    let mutation = Mutation::Write {
        offset: 0,
        bytes: bytes.len() as u32,
        hash: blake3::hash(bytes).to_hex().to_string(),
    };
    w.journal.prepare(sid, &op, &mutation).await.unwrap();
    w.disk.stage_redo(sid, &op, bytes).unwrap();
    assert_roles(&w, sid, Phase::Applying, false, false).await;
    drop(w);
    let w = worker(&f, "projection-dirty", reopened.clone()).await;
    w.recover().await.unwrap();
    assert_eq!(w.read(sid, 0, 8).await.unwrap().as_ref(), bytes);
    assert_roles(&w, sid, Phase::Dirty, false, false).await;

    // An incomplete accepted redo is aborted by the original recovery path.
    let incomplete = id();
    w.journal
        .prepare(sid, &incomplete, &mutation)
        .await
        .unwrap();
    assert_roles(&w, sid, Phase::Applying, false, false).await;
    w.recover().await.unwrap();
    assert_roles(&w, sid, Phase::Dirty, false, false).await;
    assert_eq!(
        w.journal
            .operation(reopened.connection(), sid, &incomplete)
            .await
            .unwrap()
            .unwrap()
            .state,
        "aborted"
    );

    let close = id();
    w.journal.begin_seal(sid, &close).await.unwrap();
    assert_roles(&w, sid, Phase::Sealing, false, false).await;
    drop(w);
    let w = worker(&f, "projection-dirty", reopened.clone()).await;
    w.recover().await.unwrap();
    assert_roles(&w, sid, Phase::Sealing, false, false).await;
    w.journal.faults.arm(crate::fault::Fault::PublishSql);
    let (progress, _) = tokio::sync::watch::channel(Progress::Queued);
    assert!(matches!(
        w.seal(sid, &close, &CancellationToken::new(), &progress)
            .await,
        Err(Error::Sql(_))
    ));
    assert_roles(&w, sid, Phase::PendingPublish, false, true).await;
    assert_eq!(f.file().await, f.request.initial_file);
    let output = projected(&w, sid).await.pending_file.unwrap();
    // Redo reclamation must not clear a pending publication's CAS role.
    w.checkpoint(sid).await.unwrap();
    assert_eq!(projected(&w, sid).await.snapshot.retained_payload_bytes, 0);
    assert_roles(&w, sid, Phase::PendingPublish, false, true).await;
    drop(w);

    let reopened_again = Arc::new(Store::open(&f.url()).await.unwrap());
    let w = worker(&f, "projection-dirty", reopened_again.clone()).await;
    w.recover().await.unwrap();
    assert_roles(&w, sid, Phase::PendingPublish, false, true).await;
    let tx = reopened_again.connection().begin().await.unwrap();
    assert!(
        file_obligation(&tx, &manifest(&f.request.initial_file))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        file_obligation(&tx, &output).await.unwrap().unwrap().role,
        ObligationRole::PendingPublication
    );
    tx.rollback().await.unwrap();
    let receipt = w
        .seal(sid, &close, &CancellationToken::new(), &progress)
        .await
        .unwrap();
    assert_roles(&w, sid, Phase::Published, false, true).await;
    let mut wrong = receipt.clone();
    wrong.operation_id = id();
    assert!(matches!(
        w.journal.acknowledge(sid, &wrong).await,
        Err(Error::Conflict)
    ));
    assert_roles(&w, sid, Phase::Published, false, true).await;
    w.journal.acknowledge(sid, &receipt).await.unwrap();
    w.journal.acknowledge(sid, &receipt).await.unwrap();
    assert_roles(&w, sid, Phase::Published, false, false).await;
    assert_eq!(
        projected(&w, sid)
            .await
            .snapshot
            .published_receipt()
            .unwrap(),
        Some(receipt.clone())
    );
    w.journal.faults.arm(crate::fault::Fault::CleanupSync);
    assert!(matches!(w.retire(sid).await, Err(Error::Io(_))));
    assert_roles(&w, sid, Phase::Retiring, false, false).await;
    drop(w);
    let w = worker(&f, "projection-dirty", reopened_again.clone()).await;
    w.recover().await.unwrap();
    let tx = reopened_again.connection().begin().await.unwrap();
    assert!(
        session_obligations(&tx, &w.disk.root_id, sid)
            .await
            .unwrap()
            .is_none()
    );
    assert!(file_obligation(&tx, &output).await.unwrap().is_none());
    tx.rollback().await.unwrap();
    let mut reader = f.files.open_reader(&output.hash).unwrap();
    assert_eq!(reader.read_at(0, output.size).unwrap().as_ref(), bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: all-root same-hash query and borrowed transaction visibility"]
async fn all_roots_spaces_and_uncommitted_projection_are_visible_in_the_supplied_tx() {
    let f = Fixture::new(b"same-file").await;
    let a = worker(&f, "root-a", f.store.clone()).await;
    let b = worker(&f, "root-b", f.store.clone()).await;
    let mut other = f.request.clone();
    other.session_id = id();
    other.space = ItemSpaceKey {
        app_id: "other-app".into(),
        workspace_id: id(),
    };
    let created = f
        .store
        .item_mutate(
            &other.space,
            &id(),
            None,
            &[ItemMutation::Create {
                types: vec!["weft:file".into()],
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                title: "other".into(),
                properties: Default::default(),
                file: Some(other.initial_file.clone()),
            }],
        )
        .await
        .unwrap();
    other.canonical_item_id = created.created_items["file"].clone();
    a.journal.create(&f.request).await.unwrap();
    b.journal.create(&other).await.unwrap();
    hydrate(&a, &f, &f.request).await;
    let file = manifest(&f.request.initial_file);
    let tx = f
        .store
        .connection()
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let hit = file_obligation(&tx, &file).await.unwrap().unwrap();
    assert_eq!(hit.role, ObligationRole::RecoverySource);
    assert_eq!(hit.session.root_id, b.disk.root_id);
    assert_eq!(hit.session.snapshot.request.space, other.space);
    let mut wrong_size = file.clone();
    wrong_size.size += 1;
    assert!(matches!(
        file_obligation(&tx, &wrong_size).await,
        Err(Error::Schema)
    ));
    let row = b.journal.row(&tx, &other.session_id).await.unwrap();
    let mut snapshot = crate::journal::unpack(&row).unwrap();
    snapshot.phase = Phase::Dirty;
    snapshot.durable_revision = 1;
    // A transaction-local transition is deliberately rolled back. No hydration
    // success is committed here; this probes exactly which tx the reader uses.
    save(&tx, row, &snapshot).await.unwrap();
    assert!(file_obligation(&tx, &file).await.unwrap().is_none());
    assert_eq!(
        session_obligations(&tx, &b.disk.root_id, &other.session_id)
            .await
            .unwrap()
            .unwrap()
            .snapshot
            .phase,
        Phase::Dirty
    );
    tx.rollback().await.unwrap();
    assert_roles(&b, &other.session_id, Phase::Initializing, true, false).await;
    let tx = f.store.connection().begin().await.unwrap();
    assert_eq!(
        file_obligation(&tx, &file)
            .await
            .unwrap()
            .unwrap()
            .session
            .root_id,
        b.disk.root_id
    );
    tx.rollback().await.unwrap();
}

fn changed_snapshot(row: &session::Model, change: impl FnOnce(&mut Snapshot)) -> session::Model {
    let mut row = row.clone();
    let mut snapshot: Snapshot = decode(&row.snapshot).unwrap();
    change(&mut snapshot);
    row.snapshot = encode(&snapshot).unwrap();
    row
}

// Test-only corruption of the actual SQLite row; bypasses production validation
// intentionally so readers/recovery must reject it. No raw SQL is used.
async fn corrupt(tx: &DatabaseTransaction, row: &session::Model) {
    let mut update = row.clone().into_active_model();
    update.snapshot = Set(row.snapshot.clone());
    update.app_id = Set(row.app_id.clone());
    update.workspace_id = Set(row.workspace_id.clone());
    update.canonical_item_id = Set(row.canonical_item_id.clone());
    update.active_operation = Set(row.active_operation.clone());
    update.close_operation = Set(row.close_operation.clone());
    update.charged_bytes = Set(row.charged_bytes);
    update.recovery_source_hash = Set(row.recovery_source_hash.clone());
    update.recovery_source_size = Set(row.recovery_source_size);
    update.pending_file_hash = Set(row.pending_file_hash.clone());
    update.pending_file_size = Set(row.pending_file_size);
    update.update(tx).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: malformed SQLite payload/phase/ACK and projection rejection"]
async fn malformed_phase_ack_identity_and_role_pairs_are_typed_errors() {
    let f = Fixture::new(b"unchanged").await;
    let w = worker(&f, "strict", f.store.clone()).await;
    hydrate(&w, &f, &f.request).await;
    let (progress, _) = tokio::sync::watch::channel(Progress::Queued);
    w.seal(
        &f.request.session_id,
        &id(),
        &CancellationToken::new(),
        &progress,
    )
    .await
    .unwrap();
    let good = w
        .journal
        .row(f.store.connection(), &f.request.session_id)
        .await
        .unwrap();
    let file = manifest(&f.request.initial_file);
    let mut bad = vec![
        changed_snapshot(&good, |s| s.pending = None),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().catalog_revision = None
        }),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().catalog_revision = Some(0)
        }),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().catalog_revision = Some(u64::MAX)
        }),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().expected_file.hash = "0".repeat(64)
        }),
        changed_snapshot(&good, |s| s.pending.as_mut().unwrap().new_file.size += 1),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().new_file.hash = "not-a-hash".into()
        }),
        changed_snapshot(&good, |s| s.pending.as_mut().unwrap().durable_revision += 1),
        changed_snapshot(&good, |s| s.pending.as_mut().unwrap().operation_id = id()),
        changed_snapshot(&good, |s| {
            s.pending.as_mut().unwrap().new_file.media_type = "other".into()
        }),
        changed_snapshot(&good, |s| s.phase = Phase::Dirty),
        changed_snapshot(&good, |s| s.phase = Phase::Sealing),
        changed_snapshot(&good, |s| s.phase = Phase::PendingPublish),
        changed_snapshot(&good, |s| {
            s.phase = Phase::PendingPublish;
            let p = s.pending.as_mut().unwrap();
            p.catalog_revision = None;
            p.remote_acknowledged = true;
        }),
        changed_snapshot(&good, |s| s.phase = Phase::Retiring),
        changed_snapshot(&good, |s| s.durable_revision = 0),
        changed_snapshot(&good, |s| s.retained_payload_bytes = u64::MAX),
        changed_snapshot(&good, |s| s.request.canonical_item_id = id()),
    ];
    let mut row = good.clone();
    row.active_operation = Some(id());
    bad.push(row);
    let mut row = good.clone();
    row.close_operation = None;
    bad.push(row);
    let mut row = good.clone();
    row.close_operation = Some(id());
    bad.push(row);
    let mut row = good.clone();
    row.pending_file_size = None;
    bad.push(row);
    let mut row = good.clone();
    row.pending_file_size = Some(-1);
    bad.push(row);
    let mut row = good.clone();
    row.pending_file_size = Some(file.size as i64 + 1);
    bad.push(row);
    let mut row = good.clone();
    row.recovery_source_size = Some(1);
    bad.push(row);
    let mut row = good.clone();
    row.pending_file_hash = None;
    row.pending_file_size = None;
    bad.push(row);
    let mut row = good.clone();
    row.charged_bytes = -1;
    bad.push(row);
    let mut row = good.clone();
    row.snapshot = b"{".to_vec();
    bad.push(row);
    let mut row = good.clone();
    row.snapshot = vec![b' '; crate::types::MAX_RECORD_BYTES + 1];
    bad.push(row);
    let mut row = good.clone();
    let mut json: serde_json::Value = serde_json::from_slice(&row.snapshot).unwrap();
    json["phase"] = "unknown-phase".into();
    row.snapshot = serde_json::to_vec(&json).unwrap();
    bad.push(row);
    let mut row = good.clone();
    let mut json: serde_json::Value = serde_json::from_slice(&row.snapshot).unwrap();
    json["unknown_field"] = true.into();
    row.snapshot = serde_json::to_vec(&json).unwrap();
    bad.push(row);
    for (case, row) in bad.into_iter().enumerate() {
        let tx = f.store.connection().begin().await.unwrap();
        corrupt(&tx, &row).await;
        assert!(
            matches!(
                session_obligations(&tx, &row.root_id, &row.session_id).await,
                Err(Error::Schema)
            ),
            "case {case}"
        );
        if row.pending_file_hash.as_deref() == Some(file.hash.as_str()) {
            assert!(
                matches!(file_obligation(&tx, &file).await, Err(Error::Schema)),
                "indexed case {case}"
            );
        }
        tx.rollback().await.unwrap();
    }
    assert_roles(&w, &f.request.session_id, Phase::Published, false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: strict FORMAT2 SQL roots/empty layout and disk owner, no migration"]
async fn format_two_rejects_old_sql_roots_empty_old_layout_and_disk_owner() {
    let f = Fixture::new(b"format-two").await;
    let w = worker(&f, "format-dirty", f.store.clone()).await;
    let owner = f.root.path().join("format-dirty/owner.json");
    let bytes = std::fs::read(&owner).unwrap();
    let mut json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["format"], 2);
    let tx = f.store.connection().begin().await.unwrap();
    root::Entity::update_many()
        .col_expr(root::Column::Format, Expr::val(1))
        .filter(root::Column::Id.eq(&w.disk.root_id))
        .exec(&tx)
        .await
        .unwrap();
    assert!(matches!(validate_schema(&tx).await, Err(Error::Schema)));
    assert!(matches!(
        file_obligation(&tx, &manifest(&f.request.initial_file)).await,
        Err(Error::Schema)
    ));
    tx.rollback().await.unwrap();
    drop(w);
    json["format"] = 1.into();
    let old_owner = serde_json::to_vec(&json).unwrap();
    std::fs::write(&owner, &old_owner).unwrap();
    let node = f.store.identity().await.unwrap();
    assert!(matches!(
        Disk::open(
            &f.root.path().join("format-dirty"),
            &node,
            Default::default()
        ),
        Err(Error::Schema)
    ));
    assert_eq!(std::fs::read(&owner).unwrap(), old_owner);

    let empty = Store::open(&format!(
        "sqlite:{}",
        f.root.path().join("empty-old.db").display()
    ))
    .await
    .unwrap();
    let tx = empty.connection().begin().await.unwrap();
    create_schema(&tx).await.unwrap();
    for name in [
        "weft_writeback_recovery_source",
        "weft_writeback_pending_file",
    ] {
        tx.execute(Index::drop().name(name).table(session::Entity))
            .await
            .unwrap();
    }
    for column in [
        session::Column::RecoverySourceHash,
        session::Column::RecoverySourceSize,
        session::Column::PendingFileHash,
        session::Column::PendingFileSize,
    ] {
        tx.execute(Table::alter().table(session::Entity).drop_column(column))
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    assert!(matches!(
        validate_schema(empty.connection()).await,
        Err(Error::Sql(_))
    ));
    assert!(create_schema(empty.connection()).await.is_err());
    assert!(matches!(
        validate_schema(empty.connection()).await,
        Err(Error::Sql(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: reopen recovery rejects a corrupt sparse projection"]
async fn recovery_rejects_projection_corruption_without_rehydrating_or_rewriting_it() {
    let f = Fixture::new(b"durable work").await;
    let w = worker(&f, "corrupt-dirty", f.store.clone()).await;
    hydrate(&w, &f, &f.request).await;
    let mut row = w
        .journal
        .row(f.store.connection(), &f.request.session_id)
        .await
        .unwrap();
    row.recovery_source_hash = Some(f.request.initial_file.hash.clone());
    row.recovery_source_size = Some(f.request.initial_file.size as i64);
    let tx = f.store.connection().begin().await.unwrap();
    corrupt(&tx, &row).await;
    tx.commit().await.unwrap();
    let work_path = w.disk.work_path(&f.request.session_id).unwrap();
    let work_bytes = std::fs::read(&work_path).unwrap();
    drop(w);
    let reopened = Arc::new(Store::open(&f.url()).await.unwrap());
    let w = worker(&f, "corrupt-dirty", reopened.clone()).await;
    assert!(matches!(w.recover().await, Err(Error::Schema)));
    assert_eq!(std::fs::read(work_path).unwrap(), work_bytes);
    let current = session::Entity::find_by_id((row.root_id.clone(), row.session_id.clone()))
        .one(reopened.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current, row);
}
