use super::*;
use bytes::Bytes;
use sea_orm::TransactionTrait;
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use weft_core::files::{FileStore, FileUse};
use weft_mount_catalog::{CatalogStore, MountConfig, OccurrenceId};
use weft_storage::{Store, items::*};

mod initialization;
mod obligations;
mod receipt;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
pub(crate) fn limits() -> Limits {
    Limits {
        max_dirty_bytes: 32 * 1024 * 1024,
        max_sessions: 32,
        max_operations_per_session: 1024,
    }
}

pub(crate) struct Fixture {
    pub(crate) root: tempfile::TempDir,
    pub(crate) store: Arc<Store>,
    pub(crate) files: FileStore,
    pub(crate) request: OpenWrite,
    mount: String,
}

impl Fixture {
    pub(crate) async fn new(bytes: &[u8]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&format!(
                "sqlite:{}",
                root.path().join("state.db").display()
            ))
            .await
            .unwrap(),
        );
        let catalog = CatalogStore::initialize(&store).await.unwrap();
        let tx = store
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        crate::create_schema(&tx).await.unwrap();
        tx.commit().await.unwrap();
        let files = FileStore::open(root.path().join("cas")).unwrap();
        let source = root.path().join("base.input");
        std::fs::write(&source, bytes).unwrap();
        let manifest = files.import_file(&source).unwrap();
        let initial = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let space = ItemSpaceKey {
            app_id: "writeback-contract".into(),
            workspace_id: id(),
        };
        let result = store
            .item_mutate(
                &space,
                &id(),
                None,
                &[
                    ItemMutation::Create {
                        types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        title: "root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        types: vec!["weft:file".into()],
                        temp_id: "file".into(),
                        kind: ItemContentKind::File,
                        title: "file".into(),
                        properties: Default::default(),
                        file: Some(initial.clone()),
                    },
                    ItemMutation::Link {
                        relation: weft_storage::items::DIRECTORY_RELATION.into(),
                        types: vec![],
                        temp_id: "edge".into(),
                        parent: ItemRef::Temp("root".into()),
                        child: ItemRef::Temp("file".into()),
                        name: "file".into(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        relation: weft_storage::items::DIRECTORY_RELATION.into(),
                        types: vec![],
                        temp_id: "alias".into(),
                        parent: ItemRef::Temp("root".into()),
                        child: ItemRef::Temp("file".into()),
                        name: "alias".into(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        let request = OpenWrite {
            session_id: id(),
            space: space.clone(),
            canonical_item_id: result.created_items["file"].clone(),
            initial_file: initial,
        };
        let mount = id();
        catalog
            .create_mount(&MountConfig {
                mount_id: mount.clone(),
                space,
                root_item_id: result.created_items["root"].clone(),
                max_realized_entries: 128,
            })
            .await
            .unwrap();
        let a = catalog
            .lookup(&mount, OccurrenceId::ROOT, "file")
            .await
            .unwrap();
        let b = catalog
            .lookup(&mount, OccurrenceId::ROOT, "alias")
            .await
            .unwrap();
        assert_eq!(a.file_id, b.file_id);
        assert_ne!(a.occurrence_id, b.occurrence_id);
        Self {
            root,
            store,
            files,
            request,
            mount,
        }
    }
    pub(crate) fn url(&self) -> String {
        format!("sqlite:{}", self.root.path().join("state.db").display())
    }
    pub(crate) fn dirty(&self) -> PathBuf {
        self.root.path().join("dirty")
    }
    pub(crate) fn source(&self) -> Source {
        Source::local(
            self.files
                .open_reader(&self.request.initial_file.hash)
                .unwrap(),
        )
    }
    pub(crate) async fn file_use(&self) -> Arc<FileUse> {
        file_use(&self.files).await
    }
    pub(crate) async fn runtime(&self) -> Writeback {
        self.runtime_with(limits()).await
    }
    async fn runtime_with(&self, limits: Limits) -> Writeback {
        Writeback::open(
            self.store.clone(),
            self.files.clone(),
            self.dirty(),
            limits,
            self.file_use().await,
        )
        .await
        .unwrap()
    }
    pub(crate) async fn handle(&self, runtime: &Writeback) -> WriteHandle {
        runtime
            .open_write(
                self.request.clone(),
                self.source(),
                CancellationToken::new(),
                self.file_use().await,
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
    }
    async fn file(&self) -> ItemFile {
        self.store
            .item_get(&self.request.space, &self.request.canonical_item_id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file
            .unwrap()
    }
    async fn assert_aliases(&self, expected: &ItemFile) {
        let catalog = CatalogStore::open(&self.store).await.unwrap();
        for name in ["file", "alias"] {
            assert_eq!(
                catalog
                    .lookup(&self.mount, OccurrenceId::ROOT, name)
                    .await
                    .unwrap()
                    .file
                    .as_ref(),
                Some(expected)
            );
        }
    }
}

async fn file_use(files: &FileStore) -> Arc<FileUse> {
    let files = files.clone();
    Arc::new(
        tokio::task::spawn_blocking(move || files.acquire_use())
            .await
            .unwrap()
            .unwrap(),
    )
}

async fn contents(handle: &WriteHandle, size: usize, files: &FileStore) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < size {
        let chunk = handle
            .read_at(
                bytes.len() as u64,
                (size - bytes.len()).min(MAX_WRITE_BYTES),
                file_use(files).await,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(!chunk.is_empty());
        bytes.extend_from_slice(&chunk);
    }
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn random_writes_truncate_holes_and_single_canonical_publication() {
    let base: Vec<u8> = (0..600_123).map(|n| (n % 251) as u8).collect();
    let f = Fixture::new(&base).await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    assert_eq!(f.files.pin_count(&f.request.initial_file.hash).unwrap(), 0);
    let mut expected = base;
    for (offset, data) in [
        (262_137, b"across a chunk".as_slice()),
        (65530, b"across 64K"),
        (11, b"random"),
    ] {
        h.write_at(
            id(),
            offset,
            Bytes::copy_from_slice(data),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
        expected[offset as usize..offset as usize + data.len()].copy_from_slice(data);
    }
    h.truncate(id(), 77_000, CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    expected.truncate(77_000);
    h.truncate(id(), 300_000, CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    expected.resize(300_000, 0);
    h.write_at(
        id(),
        300_017,
        Bytes::from_static(b"tail"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    expected.resize(300_021, 0);
    expected[300_017..].copy_from_slice(b"tail");
    let empty = h
        .write_at(
            id(),
            900_000,
            Bytes::new(),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(empty.size, expected.len() as u64);
    assert_eq!(contents(&h, expected.len(), &f.files).await, expected);
    assert!(
        h.read_at(expected.len() as u64 + 4096, 32, f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .is_empty()
    );
    let op = id();
    let receipt = h
        .close(op.clone(), CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        receipt.file.hash,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(
        h.close(op, CancellationToken::new(), f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(f.file().await, receipt.file);
    assert!(matches!(
        h.write_at(
            id(),
            0,
            Bytes::from_static(b"late"),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await,
        Err(Error::Closed)
    ));
    f.assert_aliases(&receipt.file).await;
    let ready = f
        .store
        .item_local_file(&f.request.space, &f.request.canonical_item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ready.status, LocalFileStatus::Ready);
    assert_eq!(ready.verified_bytes, expected.len() as u64);
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(!snapshot.pending.unwrap().remote_acknowledged);
    drop(h);
    runtime.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_observers_close_drain_and_receipt_idempotency() {
    let f = Fixture::new(b"abcdefgh").await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    let write = id();
    let close = id();
    let write_use = f.file_use().await;
    let close_use = f.file_use().await;
    drop(
        h.write_at(
            write.clone(),
            2,
            Bytes::from_static(b"XY"),
            CancellationToken::new(),
            write_use,
        )
        .unwrap(),
    );
    drop(
        h.close(close.clone(), CancellationToken::new(), close_use)
            .unwrap(),
    );
    let first_close = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.close().await }
    });
    // Losing a close observer cannot abort the owned worker.
    first_close.abort();
    runtime.close().await.unwrap();
    runtime.close().await.unwrap();
    assert!(matches!(
        h.read_at(0, 8, f.file_use().await),
        Err(Error::Closed)
    ));
    drop(h);
    let reopened = f.runtime().await;
    let receipt = reopened
        .mutation_receipt(f.request.session_id.clone(), write, f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.durable_revision, 2);
    let h = reopened
        .resume(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(contents(&h, 8, &f.files).await, b"abXYefgh");
    let saved = h
        .close(close.clone(), CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        h.close(close, CancellationToken::new(), f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        saved
    );
    drop(h);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cas_success_sql_failure_rolls_back_catalog_ready_and_pending_together() {
    let f = Fixture::new(b"original").await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    h.write_at(
        id(),
        0,
        Bytes::from_static(b"modified"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    runtime
        .inject(crate::fault::Fault::PublishSql, f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let op = id();
    assert!(matches!(
        h.close(op.clone(), CancellationToken::new(), f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Sql(_))
    ));
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snapshot.phase, Phase::PendingPublish);
    let pending = snapshot.pending.as_ref().unwrap();
    assert!(pending.catalog_revision.is_none());
    assert_eq!(f.file().await, f.request.initial_file);
    f.assert_aliases(&f.request.initial_file).await;
    assert!(
        CatalogStore::new(&f.store)
            .file_receipt(&crate::publish::file_commit(&snapshot).unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        f.store
            .item_local_file(&f.request.space, &f.request.canonical_item_id)
            .await
            .unwrap()
            .is_none()
    );
    let mut reader = f.files.open_reader(&pending.new_file.hash).unwrap();
    assert_eq!(reader.read_at(0, 8).unwrap().as_ref(), b"modified");
    drop(reader);
    runtime
        .recover(f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let receipt = h
        .close(op, CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(receipt.file, pending.new_file);
    f.assert_aliases(&receipt.file).await;
    drop(h);
    assert!(matches!(runtime.close().await, Err(Error::Sql(_))));
    assert!(matches!(runtime.close().await, Err(Error::Sql(_))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_sqlite_writer_wins_without_overwriting_accepted_local_edit() {
    let f = Fixture::new(b"old data").await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    h.write_at(
        id(),
        0,
        Bytes::from_static(b"my edits"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let close_use = f.file_use().await;
    let other = Store::open(&f.url()).await.unwrap();
    let tx = other
        .connection()
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let new_version = ItemFile {
        hash: blake3::hash(b"remote!!").to_hex().to_string(),
        size: 8,
        media_type: "application/octet-stream".into(),
    };
    other
        .item_mutate_in_transaction(
            &tx,
            &f.request.space,
            &id(),
            None,
            &[ItemMutation::SetFile {
                item: ItemRef::Id(f.request.canonical_item_id.clone()),
                file: new_version.clone(),
            }],
        )
        .await
        .unwrap();
    let close = h.close(id(), CancellationToken::new(), close_use).unwrap();
    let mut waiting = tokio::spawn(close.wait());
    assert!(
        tokio::time::timeout(Duration::from_millis(75), &mut waiting)
            .await
            .is_err(),
        "Immediate must wait for the independent writer"
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        waiting.await.unwrap(),
        Err(Error::Catalog(weft_mount_catalog::CatalogError::Conflict))
    ));
    assert_eq!(f.file().await, new_version);
    assert_eq!(contents(&h, 8, &f.files).await, b"my edits");
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snapshot.phase, Phase::PendingPublish);
    assert!(snapshot.pending.unwrap().catalog_revision.is_none());
    assert!(
        f.dirty()
            .join(format!("{}.work", f.request.session_id))
            .exists()
    );
    drop(h);
    runtime.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_checkpoint_pins_and_explicit_remote_ack_gate_retirement() {
    let f = Fixture::new(b"a").await;
    let runtime = f
        .runtime_with(Limits {
            max_dirty_bytes: 8,
            ..limits()
        })
        .await;
    let h = f.handle(&runtime).await;
    let op = id();
    let receipt = h
        .write_at(
            op.clone(),
            0,
            Bytes::from_static(b"abc"),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        h.write_at(
            op.clone(),
            0,
            Bytes::from_static(b"abc"),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap(),
        receipt
    );
    assert!(matches!(
        h.write_at(
            op,
            0,
            Bytes::from_static(b"xyz"),
            CancellationToken::new(),
            f.file_use().await
        )
        .unwrap()
        .wait()
        .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        h.write_at(
            id(),
            0,
            Bytes::from_static(b"xyz"),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await,
        Err(Error::Capacity)
    ));
    runtime
        .checkpoint(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.write_at(
        id(),
        0,
        Bytes::from_static(b"xyz"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let close = h
        .close(id(), CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .retire(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Busy)
    ));
    drop(h);
    assert!(matches!(
        runtime
            .retire(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Conflict)
    ));
    runtime
        .acknowledge(
            f.request.session_id.clone(),
            close.clone(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let pin = runtime
        .pin(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .retire(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Busy)
    ));
    drop(pin);
    runtime
        .inject(crate::fault::Fault::CleanupSync, f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .retire(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Io(_))
    ));
    assert_eq!(
        runtime
            .snapshot(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .phase,
        Phase::Retiring
    );
    runtime
        .recover(f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        runtime
            .list(String::new(), MAX_PAGE, f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(f.files.open_reader(&close.file.hash).is_ok());
    assert!(matches!(runtime.close().await, Err(Error::Io(_))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enospc_and_uncertain_sync_never_acknowledge_before_recovery() {
    for fault in [
        crate::fault::Fault::DiskFull,
        crate::fault::Fault::SyncUncertain,
    ] {
        let f = Fixture::new(b"old data").await;
        let runtime = f.runtime().await;
        let h = f.handle(&runtime).await;
        let op = id();
        runtime
            .inject(fault, f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(
            h.write_at(
                op.clone(),
                0,
                Bytes::from_static(b"new data"),
                CancellationToken::new(),
                f.file_use().await,
            )
            .unwrap()
            .wait()
            .await,
            Err(Error::Uncertain { .. })
        ));
        assert!(matches!(
            h.read_at(0, 8, f.file_use().await).unwrap().wait().await,
            Err(Error::RecoveryRequired)
        ));
        runtime
            .recover(f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let result = runtime
            .mutation_receipt(f.request.session_id.clone(), op, f.file_use().await)
            .unwrap()
            .wait()
            .await;
        match fault {
            crate::fault::Fault::DiskFull => {
                assert!(matches!(result, Err(Error::Cancelled)));
                assert_eq!(contents(&h, 8, &f.files).await, b"old data");
            }
            crate::fault::Fault::SyncUncertain => {
                assert_eq!(result.unwrap().unwrap().durable_revision, 2);
                assert_eq!(contents(&h, 8, &f.files).await, b"new data");
            }
            _ => unreachable!(),
        }
        drop(h);
        assert!(matches!(
            runtime.close().await,
            Err(Error::Uncertain { .. })
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_source_cancellation_and_root_ownership_are_explicit() {
    let f = Fixture::new(&vec![41; 2 * MAX_WRITE_BYTES + 71]).await;
    let runtime = f.runtime().await;
    assert!(matches!(
        Writeback::open(
            f.store.clone(),
            f.files.clone(),
            f.dirty(),
            limits(),
            f.file_use().await
        )
        .await,
        Err(Error::Busy)
    ));
    let cache =
        weft_file_cache::FileCache::open(f.root.path().join("cache"), Default::default()).unwrap();
    let source = cache
        .open_local(f.files.open_reader(&f.request.initial_file.hash).unwrap())
        .unwrap();
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        runtime
            .open_write(
                f.request.clone(),
                Source::cached(source),
                cancelled,
                f.file_use().await
            )
            .unwrap()
            .wait()
            .await,
        Err(Error::Cancelled)
    ));
    let source = cache
        .open_local(f.files.open_reader(&f.request.initial_file.hash).unwrap())
        .unwrap();
    let h = runtime
        .open_write(
            f.request.clone(),
            Source::cached(source),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        contents(&h, 2 * MAX_WRITE_BYTES + 71, &f.files).await,
        vec![41; 2 * MAX_WRITE_BYTES + 71]
    );
    assert_eq!(cache.snapshot().pins, 0);
    cache.close().await.unwrap();
    drop(h);
    runtime.close().await.unwrap();
    let legacy = f.root.path().join("unmarked");
    std::fs::create_dir(&legacy).unwrap();
    std::fs::write(legacy.join("valuable"), b"keep").unwrap();
    assert!(
        Writeback::open(
            f.store.clone(),
            f.files.clone(),
            legacy.clone(),
            limits(),
            f.file_use().await
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(legacy.join("valuable")).unwrap(), b"keep");
    assert!(!legacy.join("writer.lock").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_remote_hydration_failure_does_not_poison_writeback_while_integrity_does() {
    let f = Fixture::new(b"local healthy bytes").await;
    let runtime = f.runtime().await;
    let cache =
        weft_file_cache::FileCache::open(f.root.path().join("cache"), Default::default()).unwrap();

    // Bind and immediately drop a loopback listener so the remote peer rejects connections.
    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_origin = format!("http://{}/", closed_listener.local_addr().unwrap());
    drop(closed_listener);
    let client = weft_core::client::Client::authenticated_loopback(
        &dead_origin,
        "writeback-outage-token-000000000001",
    )
    .unwrap();
    let remote_manifest = weft_core::files::Manifest {
        hash: blake3::hash(b"remote-only content").to_hex().to_string(),
        size: 19,
    };
    let remote_reader = cache
        .open_remote(remote_manifest.clone(), client.clone(), 60)
        .unwrap();
    let remote_request = OpenWrite {
        session_id: id(),
        space: f.request.space.clone(),
        canonical_item_id: id(),
        initial_file: ItemFile {
            hash: remote_manifest.hash,
            size: remote_manifest.size,
            media_type: "application/octet-stream".into(),
        },
    };
    let err = runtime
        .open_write(
            remote_request,
            Source::cached(remote_reader),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .err()
        .expect("unreachable remote hydration must fail");
    assert!(
        matches!(&err, Error::Cache(cache) if cache.remote_unavailable()),
        "expected transient Cache(Unavailable), got {err:?}"
    );

    // Subsequent local write + close must succeed cleanly without RecoveryRequired.
    let local = f.handle(&runtime).await;
    local
        .write_at(
            id(),
            0,
            Bytes::from_static(b"updated"),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    local
        .close(
            local.request().session_id.clone(),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    client.close().await;
    cache.close().await.unwrap();
    runtime.close().await.unwrap();

    // Corrupting the base CAS object produces an Integrity hydration failure that MUST poison.
    let corrupt_fixture = Fixture::new(b"corrupted local cas payload").await;
    let corrupt_runtime = corrupt_fixture.runtime().await;
    let corrupt_cache = weft_file_cache::FileCache::open(
        corrupt_fixture.root.path().join("cache"),
        Default::default(),
    )
    .unwrap();
    let object = corrupt_fixture
        .files
        .ready_path(&corrupt_fixture.request.initial_file.hash)
        .unwrap();
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&object)
            .unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
    }
    let bad_reader = corrupt_cache
        .open_local(
            corrupt_fixture
                .files
                .open_reader(&corrupt_fixture.request.initial_file.hash)
                .unwrap(),
        )
        .unwrap();
    let err = corrupt_runtime
        .open_write(
            corrupt_fixture.request.clone(),
            Source::cached(bad_reader),
            CancellationToken::new(),
            corrupt_fixture.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .err()
        .expect("corrupted hydration must fail");
    let is_integrity = |e: &Error| {
        matches!(
            e,
            Error::Cache(c) if matches!(c.as_ref(), weft_file_cache::CacheError::Integrity(_))
        )
    };
    assert!(
        is_integrity(&err)
            || matches!(&err, Error::SourceClose { cause, .. } if is_integrity(cause)),
        "expected Integrity failure, got {err:?}"
    );
    // Worker must now be poisoned and refuse normal writes with RecoveryRequired.
    let follow_up = corrupt_runtime
        .open_write(
            OpenWrite {
                session_id: id(),
                ..corrupt_fixture.request.clone()
            },
            Source::local(
                corrupt_fixture
                    .files
                    .open_reader(&corrupt_fixture.request.initial_file.hash)
                    .unwrap(),
            ),
            CancellationToken::new(),
            corrupt_fixture.file_use().await,
        )
        .unwrap()
        .wait()
        .await;
    assert!(matches!(follow_up, Err(Error::RecoveryRequired)));
    assert!(corrupt_cache.close().await.is_err());
    assert!(corrupt_runtime.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_temp_replace_and_unlink_never_retarget_existing_handle() {
    let f = Fixture::new(b"original").await;
    let runtime = f.runtime().await;
    let old = f.handle(&runtime).await;
    let catalog = CatalogStore::new(&f.store);
    let root = catalog
        .lookup(&f.mount, OccurrenceId::ROOT, ".")
        .await
        .unwrap();
    let target = catalog
        .lookup(&f.mount, OccurrenceId::ROOT, "file")
        .await
        .unwrap();
    let path = f.root.path().join("replacement.input");
    std::fs::write(&path, b"replaced").unwrap();
    let manifest = f.files.import_file(&path).unwrap();
    let new_file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let created = f
        .store
        .item_mutate(
            &f.request.space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    types: vec!["weft:file".into()],
                    temp_id: "new".into(),
                    kind: ItemContentKind::File,
                    title: "temp".into(),
                    properties: Default::default(),
                    file: Some(new_file.clone()),
                },
                ItemMutation::Link {
                    relation: weft_storage::items::DIRECTORY_RELATION.into(),
                    types: vec![],
                    temp_id: "new-edge".into(),
                    parent: ItemRef::Id(root.canonical_item_id),
                    child: ItemRef::Temp("new".into()),
                    name: "temp".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let temp = catalog
        .lookup(&f.mount, OccurrenceId::ROOT, "temp")
        .await
        .unwrap();
    let replaced = catalog
        .rename(
            &f.store,
            &weft_mount_catalog::RenameEntry {
                operation_id: id(),
                mount_id: f.mount.clone(),
                source: temp.stamp(),
                destination_parent: OccurrenceId::ROOT,
                name: "file".into(),
                replace: Some(target.stamp()),
            },
        )
        .await
        .unwrap();
    assert_ne!(replaced.entry.file_id, target.file_id);
    let request = OpenWrite {
        session_id: id(),
        space: f.request.space.clone(),
        canonical_item_id: created.created_items["new"].clone(),
        initial_file: new_file.clone(),
    };
    let new = runtime
        .open_write(
            request,
            Source::local(f.files.open_reader(&new_file.hash).unwrap()),
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(contents(&old, 8, &f.files).await, b"original");
    assert_eq!(contents(&new, 8, &f.files).await, b"replaced");
    catalog
        .unlink(
            &f.store,
            &weft_mount_catalog::UnlinkEntry {
                operation_id: id(),
                mount_id: f.mount.clone(),
                expected: replaced.entry.stamp(),
            },
        )
        .await
        .unwrap();
    assert_eq!(contents(&new, 8, &f.files).await, b"replaced");
    old.write_at(
        id(),
        0,
        Bytes::from_static(b"old edit"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let receipt = old
        .close(id(), CancellationToken::new(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(receipt.canonical_item_id, f.request.canonical_item_id);
    assert_eq!(
        f.store
            .item_get(&f.request.space, &created.created_items["new"])
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(new_file)
    );
    assert_eq!(contents(&new, 8, &f.files).await, b"replaced");
    drop(old);
    drop(new);
    runtime.close().await.unwrap();
}

struct ReapedChild(Child);
impl Drop for ReapedChild {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|status| status.is_none()) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_is_bounded_and_close_drains_behind_an_independent_sql_lock() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    let file_use = f.file_use().await;
    let uses = (0..QUEUE_CAPACITY + 3).map(|_| file_use.clone());
    let closed_use = file_use.clone();
    let other = Store::open(&f.url()).await.unwrap();
    let tx = other
        .connection()
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut admitted = Vec::new();
    let mut full = false;
    for file_use in uses {
        match h.write_at(
            id(),
            0,
            Bytes::from_static(b"data"),
            CancellationToken::new(),
            file_use,
        ) {
            Ok(task) => admitted.push(task),
            Err(Error::Capacity) => {
                full = true;
                break;
            }
            Err(error) => panic!("unexpected admission error: {error}"),
        }
    }
    assert!(full);
    assert!(admitted.len() <= QUEUE_CAPACITY + 1);
    runtime.begin_close();
    assert!(matches!(
        h.truncate(id(), 0, CancellationToken::new(), closed_use),
        Err(Error::Closed)
    ));
    tx.rollback().await.unwrap();
    let count = admitted.len();
    for task in admitted {
        task.wait().await.unwrap();
    }
    runtime.close().await.unwrap();
    drop(h);
    let reopened = f.runtime().await;
    assert_eq!(
        reopened
            .snapshot(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .durable_revision,
        count as u64 + 1
    );
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_close_preserves_dirty_bytes_and_missing_schema_is_not_initialized() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("missing.db").display()
        ))
        .await
        .unwrap(),
    );
    let files = FileStore::open(root.path().join("cas")).unwrap();
    let untouched = root.path().join("never-created");
    assert!(
        Writeback::open(
            store,
            files.clone(),
            untouched.clone(),
            limits(),
            file_use(&files).await
        )
        .await
        .is_err()
    );
    assert!(!untouched.exists());
    let f = Fixture::new(b"original").await;
    let runtime = f.runtime().await;
    let h = f.handle(&runtime).await;
    h.write_at(
        id(),
        0,
        Bytes::from_static(b"modified"),
        CancellationToken::new(),
        f.file_use().await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        h.close(id(), stop, f.file_use().await)
            .unwrap()
            .wait()
            .await,
        Err(Error::Cancelled)
    ));
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        (snapshot.phase, snapshot.durable_revision),
        (Phase::Dirty, 2)
    );
    assert_eq!(contents(&h, 8, &f.files).await, b"modified");
    assert_eq!(f.file().await, f.request.initial_file);
    drop(h);
    runtime.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_reopens_real_disk_at_intent_data_cas_and_sql_boundaries() {
    for boundary in [
        "after-intent",
        "after-ready",
        "after-data-sync",
        "after-write-commit",
        "after-cas",
        "before-publish-commit",
        "after-publish-commit",
    ] {
        let f = Fixture::new(b"original").await;
        let runtime = f.runtime().await;
        let handle = f.handle(&runtime).await;
        drop(handle);
        runtime.close().await.unwrap();
        let request_path = f.root.path().join("request.json");
        std::fs::write(&request_path, serde_json::to_vec(&f.request).unwrap()).unwrap();
        let marker = f.root.path().join("boundary.marker");
        let write = id();
        let close = id();
        let log = std::fs::File::create(f.root.path().join("child.log")).unwrap();
        let mut child = ReapedChild(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "contracts::crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("WEFT_WRITEBACK_CHILD", f.root.path())
                .env("WEFT_WRITEBACK_CRASH_AT", boundary)
                .env("WEFT_WRITEBACK_MARKER", &marker)
                .env("WEFT_WRITEBACK_WRITE", &write)
                .env("WEFT_WRITEBACK_CLOSE", &close)
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while !marker.exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "child exited at {boundary}: {}",
                std::fs::read_to_string(f.root.path().join("child.log")).unwrap()
            );
            assert!(Instant::now() < deadline, "child did not reach {boundary}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        child.0.kill().unwrap();
        let status = child.0.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
        let recovered = f.runtime().await;
        let h = recovered
            .resume(f.request.session_id.clone(), f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        if boundary == "after-intent" {
            assert_eq!(contents(&h, 8, &f.files).await, b"original");
            assert!(matches!(
                recovered
                    .mutation_receipt(f.request.session_id.clone(), write, f.file_use().await)
                    .unwrap()
                    .wait()
                    .await,
                Err(Error::Cancelled)
            ));
        } else {
            let mut expected = b"original".to_vec();
            expected.resize(17, 0);
            expected.extend_from_slice(b"after-restart");
            assert_eq!(contents(&h, expected.len(), &f.files).await, expected);
            assert_eq!(
                recovered
                    .mutation_receipt(f.request.session_id.clone(), write, f.file_use().await)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .unwrap()
                    .durable_revision,
                2
            );
            if matches!(boundary, "after-cas" | "before-publish-commit") {
                assert_eq!(f.file().await, f.request.initial_file);
            }
            if matches!(
                boundary,
                "after-cas" | "before-publish-commit" | "after-publish-commit"
            ) {
                let receipt = h
                    .close(close, CancellationToken::new(), f.file_use().await)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert_eq!(
                    receipt.file.hash,
                    blake3::hash(&expected).to_hex().to_string()
                );
            }
        }
        drop(h);
        recovered.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "invoked only by the bounded parent SIGKILL contract"]
async fn crash_child() {
    let root =
        PathBuf::from(std::env::var_os("WEFT_WRITEBACK_CHILD").expect("parent child directory"));
    let request: OpenWrite =
        serde_json::from_slice(&std::fs::read(root.join("request.json")).unwrap()).unwrap();
    let store = Arc::new(
        Store::open(&format!("sqlite:{}", root.join("state.db").display()))
            .await
            .unwrap(),
    );
    let files = FileStore::open(root.join("cas")).unwrap();
    let source = Source::local(files.open_reader(&request.initial_file.hash).unwrap());
    let runtime = Writeback::open(
        store,
        files.clone(),
        root.join("dirty"),
        limits(),
        file_use(&files).await,
    )
    .await
    .unwrap();
    let h = runtime
        .open_write(
            request,
            source,
            CancellationToken::new(),
            file_use(&files).await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.write_at(
        std::env::var("WEFT_WRITEBACK_WRITE").unwrap(),
        17,
        Bytes::from_static(b"after-restart"),
        CancellationToken::new(),
        file_use(&files).await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    h.close(
        std::env::var("WEFT_WRITEBACK_CLOSE").unwrap(),
        CancellationToken::new(),
        file_use(&files).await,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    panic!("child must be killed at its requested durable boundary");
}
