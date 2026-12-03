//! Close-time metadata contracts against real SQLite, CAS and `weft-writeback` receipts.
//! No filesystem is mounted and no FSKit callback or timestamp is fabricated.

use super::{host, id};
use crate::{
    FileHost,
    mount::{MountHost, extension_process_identity},
};
use futures::FutureExt;
use std::sync::Arc;
use weft_mount_bridge::{self as wire, MountService};
use weft_writeback::Phase;

const DATA: &[u8] = b"content for the unchanged writer close metadata contract\n";
const ACCESS_TIME: i64 = 11_000_000_000;
const ORIGINAL_MTIME: i64 = 13_000_000_000;

struct Fixture {
    _temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    target: wire::ItemRequest,
}

impl Fixture {
    async fn new() -> Self {
        let (temporary, host, mount) = host().await;
        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount.inner.options.catalog.mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();
        let made = mount
            .create(wire::CreateRequest {
                session: info.session.clone(),
                operation_id: id(),
                parent: 2,
                name: "close-times.txt".into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        let fixture = Self {
            _temporary: temporary,
            host,
            mount,
            target: wire::ItemRequest {
                session: info.session,
                item: made.item.entry.identity(),
                native_incarnation: made.item.native_incarnation,
            },
        };
        let seed = fixture.open(wire::OpenMode::Write).await;
        fixture.write(&seed).await;
        fixture.close_handle(&seed).await;
        fixture
    }

    async fn open(&self, mode: wire::OpenMode) -> wire::HandleRequest {
        let opened = self
            .mount
            .open(wire::OpenRequest {
                target: self.target.clone(),
                handle_id: id(),
                mode,
            })
            .await
            .unwrap();
        wire::HandleRequest {
            session: self.target.session.clone(),
            handle_id: opened.handle_id,
        }
    }

    async fn write(&self, handle: &wire::HandleRequest) -> wire::Snapshot {
        let result = self
            .mount
            .write(wire::WriteRequest {
                handle: handle.clone(),
                operation_id: id(),
                offset: 0,
                data: DATA.to_vec(),
            })
            .await
            .unwrap();
        assert_eq!(result.written as usize, DATA.len());
        result.snapshot
    }

    async fn set_times(&self, mtime: i64) -> wire::Snapshot {
        self.mount
            .set_attributes(wire::SetAttributesRequest {
                target: self.target.clone(),
                operation_id: id(),
                update: wire::AttributeUpdate {
                    access_time_ns: Some(ACCESS_TIME),
                    modify_time_ns: Some(mtime),
                    ..Default::default()
                },
            })
            .await
            .unwrap()
    }

    async fn snapshot(&self) -> wire::Snapshot {
        self.mount.get(self.target.clone()).await.unwrap()
    }

    async fn journal(&self, handle: &wire::HandleRequest) -> weft_writeback::Snapshot {
        self.mount
            .inner
            .writeback
            .snapshot(
                handle.handle_id.clone(),
                Arc::new(self.host.files().acquire_use().await.unwrap()),
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
    }

    async fn close_handle(&self, handle: &wire::HandleRequest) {
        MountService::close(self.mount.as_ref(), handle.clone())
            .await
            .unwrap();
    }

    async fn finish(self) {
        self.mount.detach(self.target.session).await.unwrap();
        self.host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unmodified_shared_writer_close_preserves_times_and_fixed_reader() {
    let fixture = Fixture::new().await;
    let before = fixture.set_times(ORIGINAL_MTIME).await;
    let old_reader = fixture.open(wire::OpenMode::Read).await;
    let first = fixture.open(wire::OpenMode::Write).await;
    let second = fixture.open(wire::OpenMode::Write).await;
    let last_reader = fixture.open(wire::OpenMode::Read).await;
    let dirty = fixture.journal(&first).await;
    assert_eq!(dirty.phase, Phase::Dirty);
    assert_eq!(dirty.operations, 0);
    assert_eq!(dirty.durable_revision, 1);

    fixture.close_handle(&first).await;
    fixture.close_handle(&second).await;
    assert_eq!(fixture.journal(&first).await, dirty);
    assert_eq!(fixture.snapshot().await.attributes, before.attributes);
    // This read-mode handle shares `weft-writeback` and owns the final resource, unlike
    // the independent `weft-file-cache` reader opened before the writer existed.
    fixture.close_handle(&last_reader).await;
    let published = fixture.journal(&first).await;
    assert_eq!(published.phase, Phase::Published);
    assert_eq!(published.operations, 0);
    assert_eq!(published.durable_revision, 1);
    let pending = published.pending.as_ref().unwrap();
    assert_eq!(pending.expected_file, pending.new_file);
    let after = fixture.snapshot().await;
    assert_eq!(after.attributes, before.attributes);
    assert_eq!(after.entry.file, before.entry.file);
    assert!(after.entry.content_revision > before.entry.content_revision);
    assert!(pending.catalog_revision.is_some());

    fixture.close_handle(&last_reader).await;
    assert_eq!(fixture.journal(&first).await, published);
    assert_eq!(fixture.snapshot().await.attributes, before.attributes);
    let old = fixture
        .mount
        .read(wire::ReadRequest {
            handle: old_reader.clone(),
            offset: 0,
            length: DATA.len() as u32,
        })
        .await
        .unwrap();
    assert_eq!(old.data, DATA);
    assert_eq!(old.snapshot.attributes, before.attributes);
    fixture.close_handle(&old_reader).await;
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_bytes_write_updates_times_without_a_close_touch() {
    let fixture = Fixture::new().await;
    let before = fixture.set_times(ORIGINAL_MTIME).await;
    let writer = fixture.open(wire::OpenMode::Write).await;
    let written = fixture.write(&writer).await;
    assert_ne!(written.attributes.modify_time_ns, ORIGINAL_MTIME);
    assert_eq!(written.attributes.access_time_ns, ACCESS_TIME);
    assert_eq!(
        written.attributes.modify_time_ns,
        written.attributes.change_time_ns
    );
    let dirty = fixture.journal(&writer).await;
    assert_eq!(dirty.phase, Phase::Dirty);
    assert_eq!(dirty.operations, 1);
    assert_eq!(dirty.durable_revision, 2);

    fixture.close_handle(&writer).await;
    let published = fixture.journal(&writer).await;
    assert_eq!(published.phase, Phase::Published);
    assert_eq!(published.operations, 1);
    assert_eq!(published.durable_revision, 2);
    let pending = published.pending.unwrap();
    assert_eq!(pending.expected_file, pending.new_file);
    let after = fixture.snapshot().await;
    assert_eq!(after.entry.file, before.entry.file);
    assert_eq!(after.attributes, written.attributes);
    fixture.close_handle(&writer).await;
    assert_eq!(fixture.snapshot().await.attributes, written.attributes);
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_mtime_after_truncate_survives_last_close() {
    let fixture = Fixture::new().await;
    fixture.set_times(ORIGINAL_MTIME).await;
    let writer = fixture.open(wire::OpenMode::Write).await;
    let truncated = fixture
        .mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size: DATA.len() as u64,
        })
        .await
        .unwrap();
    assert_ne!(truncated.attributes.modify_time_ns, ORIGINAL_MTIME);
    let explicit_mtime = 29_000_000_000;
    let explicit = fixture.set_times(explicit_mtime).await;
    assert_eq!(explicit.attributes.modify_time_ns, explicit_mtime);
    fixture.close_handle(&writer).await;
    let published = fixture.journal(&writer).await;
    assert_eq!(published.phase, Phase::Published);
    assert_eq!(published.operations, 1);
    assert_eq!(published.durable_revision, 2);
    let pending = published.pending.unwrap();
    assert_eq!(pending.expected_file, pending.new_file);
    assert_eq!(fixture.snapshot().await.attributes, explicit.attributes);
    fixture.close_handle(&writer).await;
    assert_eq!(fixture.snapshot().await.attributes, explicit.attributes);
    fixture.finish().await;
}

fn release_probe(
    fixture: &Fixture,
    file: &weft_storage::items::ItemFile,
) -> weft_core::files::FileResult<()> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                fixture
                    .mount
                    .inner
                    .files
                    .try_release_exact(&weft_core::files::Manifest {
                        hash: file.hash.clone(),
                        size: file.size,
                    })
                    .map(drop)
            })
            .join()
            .unwrap()
    })
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_mount_observer_keeps_one_operation_use_through_ordering_and_both_jobs() {
    let fixture = Fixture::new().await;
    let writer = fixture.open(wire::OpenMode::Write).await;
    let dirty = fixture.journal(&writer).await;
    release_probe(&fixture, &dirty.request.initial_file).unwrap();
    let order = fixture.mount.inner.snapshots.write().await;
    let mut observation = Box::pin(fixture.mount.write(wire::WriteRequest {
        handle: writer.clone(),
        operation_id: id(),
        offset: 0,
        data: DATA.to_vec(),
    }));
    assert!(futures::poll!(&mut observation).is_pending());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match release_probe(&fixture, &dirty.request.initial_file) {
                Err(weft_core::files::FileError::Busy) => break,
                Ok(()) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected real release probe: {error}"),
            }
        }
    })
    .await
    .unwrap();
    drop(observation);
    assert!(matches!(
        release_probe(&fixture, &dirty.request.initial_file),
        Err(weft_core::files::FileError::Busy)
    ));
    drop(order);
    // Observe the actual durable mutation before using the ordering gate to
    // join its remaining snapshot. Acquisition wake order is not a test clock.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let observed = fixture.journal(&writer).await;
            if observed.durable_revision == dirty.durable_revision + 1 {
                break;
            }
            assert_eq!(observed.durable_revision, dirty.durable_revision);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let flushed = fixture.mount.flush(writer.clone()).await.unwrap();
    assert_eq!(flushed.attributes.size, DATA.len() as u64);
    let after = fixture.journal(&writer).await;
    assert_eq!(after.durable_revision, dirty.durable_revision + 1);
    release_probe(&fixture, &dirty.request.initial_file).unwrap();
    fixture.close_handle(&writer).await;
    fixture.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn busy_close_keeps_dirty_journal_and_releases_the_original_lease() {
    let fixture = Fixture::new().await;
    let writer = fixture.open(wire::OpenMode::Write).await;
    let dirty = fixture.journal(&writer).await;
    let leases = fixture.mount.inner.active.stats().leases;
    let manifest = weft_core::files::Manifest {
        hash: dirty.request.initial_file.hash.clone(),
        size: dirty.request.initial_file.size,
    };
    let exclusive = std::thread::scope(|scope| {
        scope
            .spawn(|| fixture.mount.inner.files.try_release_exact(&manifest))
            .join()
            .unwrap()
    })
    .unwrap();
    let request = writer.clone();
    let result = fixture
        .mount
        .inner
        .owned(Some(writer.session.clone()), move |inner| {
            async move { inner.close_handle(request).await }.boxed()
        })
        .await;
    assert!(matches!(
        result,
        Err(crate::Error::Writeback(weft_writeback::Error::Busy))
    ));
    assert_eq!(fixture.mount.inner.active.stats().leases, leases - 1);
    assert!(
        fixture
            .mount
            .inner
            .writer_for(
                fixture.target.item.file_id,
                fixture.target.native_incarnation,
            )
            .is_none()
    );
    drop(exclusive);
    assert_eq!(fixture.journal(&writer).await, dirty); // No successful seal was fabricated.
    assert!(matches!(
        fixture.mount.inner.close_handle(writer).await,
        Err(crate::Error::Writeback(weft_writeback::Error::Busy))
    ));
    assert!(
        fixture
            .mount
            .detach(fixture.target.session.clone())
            .await
            .is_err()
    );
    assert!(fixture.host.close().await.is_err());
    assert_eq!(fixture.mount.inner.active.stats().leases, 0);
    assert!(fixture.mount.inner.cache.snapshot().closing);
    assert!(fixture.mount.inner.handles.lock().unwrap().is_empty());
    release_probe(&fixture, &dirty.request.initial_file).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn fixed_handle_uses_its_own_reader_pin_when_managed_acquisition_is_closed() {
    let fixture = Fixture::new().await;
    let file = fixture.snapshot().await.entry.file.unwrap();
    fixture.host.files().close().await.unwrap();
    let reader = fixture.open(wire::OpenMode::Read).await;
    let leases = fixture.mount.inner.active.stats().leases;
    assert!(matches!(
        fixture.exclusive_release().await,
        Err(weft_core::files::FileError::Busy)
    ));
    let read = fixture
        .mount
        .read(wire::ReadRequest {
            handle: reader.clone(),
            offset: 0,
            length: DATA.len() as u32,
        })
        .await
        .unwrap();
    assert_eq!(read.data, DATA);
    assert_eq!(
        fixture.mount.flush(reader.clone()).await.unwrap(),
        read.snapshot
    );
    fixture.close_handle(&reader).await;
    fixture.close_handle(&reader).await;
    assert_eq!(fixture.mount.inner.cache.snapshot().pins, 0);
    assert_eq!(fixture.mount.inner.active.stats().leases, leases - 1);
    // A repeated Closed acquisition during drain must still close every lane.
    assert!(
        fixture
            .mount
            .detach(fixture.target.session.clone())
            .await
            .is_err()
    );
    assert!(fixture.host.close().await.is_err());
    assert!(fixture.mount.inner.handles.lock().unwrap().is_empty());
    assert_eq!(fixture.mount.inner.active.stats().leases, 0);
    assert!(fixture.mount.inner.cache.snapshot().closing);
    // Only the real file lock is probed; no remove or product release is invoked.
    let manifest = weft_core::files::Manifest {
        hash: file.hash,
        size: file.size,
    };
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                fixture
                    .mount
                    .inner
                    .files
                    .try_release_exact(&manifest)
                    .map(drop)
            })
            .join()
            .unwrap()
    })
    .unwrap();
}

impl Fixture {
    async fn root(&self) -> wire::ItemRequest {
        let root = self
            .mount
            .get_root(self.target.session.mount_id.clone())
            .await
            .unwrap();
        wire::ItemRequest {
            session: self.target.session.clone(),
            item: root.entry.identity(),
            native_incarnation: root.native_incarnation,
        }
    }

    async fn exclusive_release(
        &self,
    ) -> weft_core::files::FileResult<weft_core::files::ExactReleaseGuard> {
        let file = self.snapshot().await.entry.file.unwrap();
        let files = self.mount.inner.files.clone();
        tokio::task::spawn_blocking(move || {
            files.try_release_exact(&weft_core::files::Manifest {
                hash: file.hash,
                size: file.size,
            })
        })
        .await
        .unwrap()
    }
}

fn child(root: &wire::ItemRequest) -> wire::LookupRequest {
    wire::LookupRequest {
        target: root.clone(),
        name: "close-times.txt".into(),
    }
}

fn page(root: &wire::ItemRequest) -> wire::PageRequest {
    wire::PageRequest {
        target: root.clone(),
        through: String::new(),
        limit: 64,
        lease_id: None,
        include_dots: true,
    }
}

fn capacity<T: std::fmt::Debug>(result: Result<T, wire::MountError>) {
    assert!(matches!(
        result.unwrap_err(),
        wire::MountError::Failure {
            code: wire::FailureCode::Capacity,
            ..
        }
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn sixty_four_metadata_calls_pass_during_exclusive_release_and_the_next_is_refused() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let exclusive = f.exclusive_release().await.unwrap();
    let baseline = f.mount.inner.items.lock().unwrap().len();
    let count = wire::MAX_PENDING_OPERATIONS;
    assert_eq!(count, 64);
    let order = f.mount.inner.snapshots.write().await;
    let mut workers = tokio::task::JoinSet::new();
    for index in 0..count {
        let mount = f.mount.clone();
        let target = f.target.clone();
        let root = root.clone();
        workers.spawn(async move {
            match index % 3 {
                0 => {
                    let snapshot = mount.lookup(child(&root)).await.unwrap();
                    assert_eq!(snapshot.entry.identity(), target.item);
                    mount
                        .reclaim(wire::ReclaimRequest {
                            target,
                            retain_id: snapshot.retain_id.unwrap(),
                        })
                        .await
                        .unwrap();
                }
                1 => assert_eq!(
                    mount.get(target).await.unwrap().attributes.size,
                    DATA.len() as u64
                ),
                _ => {
                    let entries = mount.page(page(&root)).await.unwrap();
                    assert_eq!(entries.entries.len(), 1);
                    assert_eq!(entries.entries[0].entry.identity(), target.item);
                    assert!(entries.dots.unwrap().has_exact_parent());
                }
            }
        });
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while f.mount.inner.slots.available_permits() != 0 {
            assert!(
                workers.try_join_next().is_none(),
                "a worker left before the read barrier"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    capacity(f.mount.get(f.target.clone()).await);
    drop(order);
    while let Some(worker) = workers.join_next().await {
        worker.unwrap();
    }
    assert_eq!(f.mount.inner.items.lock().unwrap().len(), baseline);
    assert_eq!(f.root().await, root);
    let process = f
        .mount
        .inner
        .admission
        .lock()
        .unwrap()
        .session
        .as_ref()
        .unwrap()
        .process
        .clone();
    let boot = f
        .mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: root.session.mount_id.clone(),
            process: process.clone(),
        })
        .await
        .unwrap();
    assert_eq!(boot.session, root.session);
    assert_eq!(boot.root.entry.identity(), root.item);
    // No native mount has announced Ready. Attach must reach this exact
    // precondition even while the CAS is held for release.
    assert!(matches!(
        f.mount
            .attach(wire::AttachRequest {
                mount_id: root.session.mount_id.clone(),
                process,
                path: String::new(),
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Conflict,
            ..
        })
    ));
    // FileStore opens local bytes under its own CAS pin, independently of writeback.
    capacity(
        f.mount
            .open(wire::OpenRequest {
                target: f.target.clone(),
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await,
    );
    assert!(f.mount.inner.failure.borrow().is_none());
    drop(exclusive);
    let handle = f.open(wire::OpenMode::Read).await;
    f.close_handle(&handle).await;
    f.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn dirty_snapshots_require_cas_use_for_the_observed_file_only() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let writer = f.open(wire::OpenMode::Write).await;
    let size = 3;
    f.mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size,
        })
        .await
        .unwrap();
    assert_eq!(f.snapshot().await.attributes.size, size);
    assert_eq!(
        f.mount.lookup(child(&root)).await.unwrap().attributes.size,
        size
    );
    assert_eq!(
        f.mount.page(page(&root)).await.unwrap().entries[0]
            .attributes
            .size,
        size
    );
    let read = wire::OpenRequest {
        target: f.target.clone(),
        handle_id: id(),
        mode: wire::OpenMode::Read,
    };
    let exclusive = f.exclusive_release().await.unwrap();
    let leases = f.mount.inner.active.stats().leases;
    let retains = f.mount.inner.items.lock().unwrap().len();
    assert_eq!(
        f.mount.get(root.clone()).await.unwrap().entry.identity(),
        root.item
    );
    capacity(f.mount.get(f.target.clone()).await);
    capacity(f.mount.lookup(child(&root)).await);
    capacity(f.mount.page(page(&root)).await);
    capacity(f.mount.open(read.clone()).await);
    assert_eq!(f.mount.inner.active.stats().leases, leases);
    assert_eq!(f.mount.inner.items.lock().unwrap().len(), retains);
    assert!(f.mount.inner.failure.borrow().is_none());
    drop(exclusive);
    let opened = f.mount.open(read).await.unwrap();
    assert_eq!(opened.snapshot.attributes.size, size);
    let shared = wire::HandleRequest {
        session: f.target.session.clone(),
        handle_id: opened.handle_id,
    };
    let read = f
        .mount
        .read(wire::ReadRequest {
            handle: shared.clone(),
            offset: 0,
            length: 32,
        })
        .await
        .unwrap();
    assert_eq!(read.data, &DATA[..size as usize]);
    f.close_handle(&shared).await;
    f.close_handle(&writer).await;
    f.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn racing_writer_releases_the_snapshot_gate_before_retrying_read_open() {
    let f = Fixture::new().await;
    let inner = &f.mount.inner;
    let first_read = inner.snapshots.read().await;
    let mount = f.mount.clone();
    let writer_request = wire::OpenRequest {
        target: f.target.clone(),
        handle_id: id(),
        mode: wire::OpenMode::Write,
    };
    let writer_task = tokio::spawn(async move { mount.open(writer_request).await.unwrap() });
    // Tokio refuses new readers once a writer queues behind our first read.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while inner.snapshots.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let request = wire::OpenRequest {
        target: f.target.clone(),
        handle_id: id(),
        mode: wire::OpenMode::Read,
    };
    let mut opening = Box::pin(inner.open_handle(request));
    assert!(futures::poll!(&mut opening).is_pending());
    // The read performs an authorization lookup before entering the snapshot gate.
    // Queue behind that lookup on the single platform connection and keep polling
    // the read until it has returned the connection.
    let platform = f.host.platform();
    let pool = platform.connection().get_sqlite_connection_pool();
    tokio::select! {
        biased;
        result = &mut opening => panic!("read passed the held snapshot gate: {result:?}"),
        connection = pool.acquire() => drop(connection.unwrap()),
    }
    drop(first_read);
    let writer = writer_task.await.unwrap();
    let leases = inner.active.stats().leases;
    let retains = inner.items.lock().unwrap().len();

    // The previously queued read owns the next permit. Drive it up to the
    // FileUse retry: the real managed queue cannot reply during this single
    // current-thread poll. The snapshot gate must already be released.
    let gate = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            assert!(opening.as_mut().poll(cx).is_pending());
            match inner.snapshots.try_write() {
                Ok(guard) => std::task::Poll::Ready(guard),
                Err(_) => std::task::Poll::Pending,
            }
        }),
    )
    .await
    .expect("read retained the snapshot gate across CAS acquisition");
    assert_eq!(inner.active.stats().leases, leases);
    assert_eq!(inner.items.lock().unwrap().len(), retains);
    drop(gate);
    let reader = opening.await.unwrap();
    assert_eq!(inner.active.stats().leases, leases + 1);
    let handle = |handle_id| wire::HandleRequest {
        handle_id,
        session: f.target.session.clone(),
    };
    let writer = handle(writer.handle_id);
    let reader = handle(reader.handle_id);
    f.mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size: 2,
        })
        .await
        .unwrap();
    assert_eq!(
        f.mount.flush(reader.clone()).await.unwrap().attributes.size,
        2
    );
    f.close_handle(&reader).await;
    f.close_handle(&writer).await;
    assert_eq!(inner.active.stats().leases, leases - 1);
    assert_eq!(inner.items.lock().unwrap().len(), retains);
    f.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn queue_and_cas_refusals_emit_distinct_anonymous_sources() {
    use futures::FutureExt;
    use serde_json::{Value, json};
    use tracing::instrument::WithSubscriber;
    use weft_core::managed_files::MANAGED_FILE_QUEUE_CAPACITY;
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging};

    let f = Fixture::new().await;
    let exclusive = f.exclusive_release().await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let logging = Logging::open(directory.path(), "weft::mount_resource=warn").unwrap();
    let inner = &f.mount.inner;
    let files = f.host.files();
    // All polls run in the current task before the single-threaded queue
    // consumer runs. This fills the real channel without timing its workers.
    let mut pending = Vec::new();
    for _ in 0..MANAGED_FILE_QUEUE_CAPACITY {
        let mut work = Box::pin(files.acquire_use());
        assert!(futures::poll!(&mut work).is_pending());
        pending.push(work);
    }
    assert!(matches!(
        inner
            .acquire_writeback_use()
            .with_subscriber(logging.dispatch())
            .now_or_never(),
        Some(Err(crate::Error::Capacity))
    ));
    for work in pending {
        assert!(matches!(
            work.await,
            Err(weft_core::managed_files::ManagedFileError::File(
                weft_core::files::FileError::Busy
            ))
        ));
    }
    assert!(matches!(
        inner
            .acquire_writeback_use()
            .with_subscriber(logging.dispatch())
            .await,
        Err(crate::Error::Writeback(weft_writeback::Error::Busy))
    ));
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    let output = std::fs::read_to_string(directory.path().join(ACTIVE_FILE)).unwrap();
    let records: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 2);
    for (record, source, count) in [
        (
            &records[0],
            "writeback_use_queue",
            MANAGED_FILE_QUEUE_CAPACITY,
        ),
        (&records[1], "writeback_use_cas_lock", 0),
    ] {
        assert_eq!(record["target"], "weft::mount_resource");
        assert_eq!(
            record["fields"],
            json!({"source": source, "code": "Capacity", "a": count, "b": count})
        );
    }
    drop(exclusive);
    f.finish().await;
}

#[tokio::test]
async fn missing_local_reader_records_only_its_error_class_and_errno() {
    use serde_json::{Value, json};
    use tracing::instrument::WithSubscriber;
    use weft_core::{files::FileError, managed_files::ManagedFileError};
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging};
    use weft_storage::items::ItemFile;

    let fixture = Fixture::new().await;
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::mount_resource=warn").unwrap();
    let hash = blake3::hash(b"reader diagnostic absent object")
        .to_hex()
        .to_string();
    let file = ItemFile {
        hash: hash.clone(),
        size: 1,
        media_type: "private/test".into(),
    };
    let error = fixture
        .mount
        .inner
        .reader(file)
        .with_subscriber(logging.dispatch())
        .await
        .err()
        .expect("absent CAS object");
    assert!(
        matches!(error, crate::Error::Files(cause) if matches!(cause.as_ref(), ManagedFileError::File(FileError::Io(cause)) if cause.raw_os_error() == Some(nix::libc::ENOENT)))
    );
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    let output = std::fs::read_to_string(logs.path().join(ACTIVE_FILE)).unwrap();
    let records: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["target"], "weft::mount_resource");
    assert_eq!(
        records[0]["fields"],
        json!({"source":"reader_open","category":"io","raw_os_error":nix::libc::ENOENT})
    );
    assert!(!output.contains(&hash));
    assert!(!output.contains("private/test"));
    assert!(!output.contains(fixture._temporary.path().to_str().unwrap()));
    fixture.finish().await;
}
