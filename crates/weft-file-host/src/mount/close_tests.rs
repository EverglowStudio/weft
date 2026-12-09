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
async fn metadata_lane_passes_during_exclusive_release_and_the_next_is_refused() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let exclusive = f.exclusive_release().await.unwrap();
    let baseline = f.mount.inner.items.lock().unwrap().len();
    let count = crate::mount::MAX_METADATA_OPERATIONS;
    assert_eq!(count, 128);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_handles_and_lanes_allow_1024_handle_budget_and_clean_drain() {
    assert_eq!(crate::mount::MAX_HANDLES, 1024);
    assert_eq!(crate::mount::MAX_METADATA_OPERATIONS, 128);
    assert_eq!(crate::mount::MAX_READ_OPERATIONS, 64);

    let f = Fixture::new().await;
    // Cap live reader opens by the current cache reader limit so this test
    // remains green before and after weft-file-cache raises MAX_READERS to 1024.
    let target_opens = weft_file_cache::MAX_READERS.min(crate::mount::MAX_HANDLES);
    let mut handles = Vec::with_capacity(target_opens);
    for _ in 0..target_opens {
        handles.push(f.open(wire::OpenMode::Read).await);
    }
    assert_eq!(handles.len(), target_opens);
    for handle in handles {
        f.close_handle(&handle).await;
    }
    assert_eq!(f.mount.inner.cache.snapshot().pins, 0);
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readonly_close_never_blocks_or_waits_behind_snapshots_while_reader_drains() {
    use std::time::Duration;

    let f = Fixture::new().await;
    let root = f.root().await;
    let handle = f.open(wire::OpenMode::Read).await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    // Hold a live ReadBuffer so reader.close().await deterministically stays
    // pending inside weft-file-cache until this buffer is dropped.
    let pinned = reader
        .read_at(
            0,
            1,
            weft_file_cache::Priority::Foreground,
            weft_core::CancellationToken::new(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();

    let close_first = {
        let mount = f.mount.clone();
        let req = handle.clone();
        tokio::spawn(async move { MountService::close(mount.as_ref(), req).await })
    };
    // Wait until close_handle has taken the resource and entered reader.close().await.
    tokio::time::timeout(Duration::from_secs(5), async {
        while internal.test_reader().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!close_first.is_finished());

    // A second concurrent close on the same read-only handle must serialize on
    // the per-handle close lock and observe the same Ok(()) result.
    let close_second = {
        let mount = f.mount.clone();
        let req = handle.clone();
        tokio::spawn(async move { MountService::close(mount.as_ref(), req).await })
    };

    // While reader.close().await is draining, the volume snapshot gate is
    // completely free and concurrent metadata RPCs succeed immediately.
    assert!(f.mount.inner.snapshots.try_write().is_ok());
    let looked = tokio::time::timeout(Duration::from_secs(5), f.mount.lookup(child(&root)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(looked.entry.identity(), f.target.item);
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: f.target.clone(),
            retain_id: looked.retain_id.unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), f.mount.get(f.target.clone()))
            .await
            .unwrap()
            .unwrap()
            .attributes
            .size,
        DATA.len() as u64
    );
    let listed = tokio::time::timeout(Duration::from_secs(5), f.mount.page(page(&root)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(listed.entries.len(), 1);

    // Even while another caller holds snapshots.write() exclusively, dropping
    // the pinned buffer lets BOTH read-only closes finish immediately!
    let exclusive_snapshots = f.mount.inner.snapshots.write().await;
    drop(pinned);
    tokio::time::timeout(Duration::from_secs(5), close_first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), close_second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(exclusive_snapshots);
    assert_eq!(f.mount.inner.cache.snapshot().pins, 0);
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_succeeds_on_cleanup_lane_when_read_and_metadata_lanes_are_saturated() {
    let f = Fixture::new().await;
    let handle = f.open(wire::OpenMode::Read).await;
    let root = f.root().await;
    let looked = f.mount.lookup(child(&root)).await.unwrap();

    let read_permits = f
        .mount
        .inner
        .read_slots
        .clone()
        .acquire_many_owned(crate::mount::MAX_READ_OPERATIONS as u32)
        .await
        .unwrap();
    let meta_permits = f
        .mount
        .inner
        .slots
        .clone()
        .acquire_many_owned(crate::mount::MAX_METADATA_OPERATIONS as u32)
        .await
        .unwrap();

    // Ordinary read and metadata lanes reject with Capacity when saturated.
    capacity(
        f.mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 16,
            })
            .await,
    );
    capacity(f.mount.get(f.target.clone()).await);

    // Close and reclaim run on dedicated non-starving cleanup lanes and succeed.
    MountService::close(f.mount.as_ref(), handle).await.unwrap();
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: f.target.clone(),
            retain_id: looked.retain_id.unwrap(),
        })
        .await
        .unwrap();

    drop(read_permits);
    drop(meta_permits);
    assert!(f.mount.inner.failure.borrow().is_none());
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_reads_never_block_or_reject_metadata_operations() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let handle = f.open(wire::OpenMode::Read).await;

    let read_permits = f
        .mount
        .inner
        .read_slots
        .clone()
        .acquire_many_owned(crate::mount::MAX_READ_OPERATIONS as u32)
        .await
        .unwrap();
    assert_eq!(f.mount.inner.read_slots.available_permits(), 0);

    // Additional data reads reject with Capacity on the read lane.
    capacity(
        f.mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 16,
            })
            .await,
    );

    // Metadata RPCs (lookup, get, begin_directory, page, end_directory) all succeed!
    let looked = f.mount.lookup(child(&root)).await.unwrap();
    assert_eq!(looked.entry.identity(), f.target.item);
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: f.target.clone(),
            retain_id: looked.retain_id.unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(
        f.mount.get(f.target.clone()).await.unwrap().attributes.size,
        DATA.len() as u64
    );
    let lease_id = id();
    let lease = f
        .mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: root.clone(),
            lease_id: lease_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(lease.lease_id, lease_id);
    let listed = f
        .mount
        .page(wire::PageRequest {
            target: root.clone(),
            through: String::new(),
            limit: 64,
            lease_id: Some(lease_id.clone()),
            include_dots: true,
        })
        .await
        .unwrap();
    assert_eq!(listed.entries.len(), 1);
    f.mount
        .end_directory(wire::EndDirectoryRequest {
            session: f.target.session.clone(),
            lease_id,
        })
        .await
        .unwrap();

    drop(read_permits);
    f.close_handle(&handle).await;
    assert!(f.mount.inner.failure.borrow().is_none());
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_readonly_rpcs_cancels_cache_reads_and_frees_slots_cleanly() {
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::sync::oneshot;
    use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, ItemSpaceKey};

    // Part A: Real remote ReadPeer stalled on loopback TCP; dropping the read
    // RPC future cancels weft-file-cache's CancellationToken and aborts the fetch.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = oneshot::channel();
    let (eof_tx, eof_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = accepted_tx.send(());
        let mut buf = [0u8; 4096];
        loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    let _ = eof_tx.send(());
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    let temporary = tempfile::tempdir().unwrap();
    let host = FileHost::initialize(crate::Config {
        data_root: temporary.path().join("library"),
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 1024 * 1024,
        },
    })
    .await
    .unwrap();
    let space = ItemSpaceKey {
        app_id: "cancel-read-contract".into(),
        workspace_id: id(),
    };
    let root_created = host
        .platform()
        .item_mutate(
            &space,
            &id(),
            None,
            &[ItemMutation::Create {
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                title: "Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let remote_hash = blake3::hash(b"remote-only-file-not-in-local-cas")
        .to_hex()
        .to_string();
    let root_id = root_created.created_items["root"].clone();
    host.platform()
        .item_mutate(
            &space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    types: vec![],
                    temp_id: "remote-file".into(),
                    kind: ItemContentKind::File,
                    title: "remote.bin".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: remote_hash,
                        size: 4096,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    relation: weft_storage::items::DIRECTORY_RELATION.into(),
                    types: vec![],
                    temp_id: "link".into(),
                    parent: ItemRef::Id(root_id.clone()),
                    child: ItemRef::Temp("remote-file".into()),
                    name: "remote.bin".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let remote_client = weft_core::client::Client::authenticated_loopback(
        &format!("http://{addr}/"),
        "cancel-test-token-0123456789abcdef",
    )
    .unwrap();
    let mount = host
        .initialize_mount(crate::mount::MountOptions {
            filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
            derived_namespace: None,
            catalog: weft_mount_catalog::MountConfig {
                mount_id: id(),
                space,
                root_item_id: root_id,
                max_realized_entries: 1000,
            },
            cache: Default::default(),
            writeback: weft_writeback::Limits {
                max_dirty_bytes: 4 * 1024 * 1024,
                max_sessions: 16,
                max_operations_per_session: 128,
            },
            uid: 501,
            gid: 20,
            volume_name: "Cancel contract".into(),
            remote: Some(weft_file_cache::ReadPeer::from(remote_client.clone())),
        })
        .await
        .unwrap();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount.inner.options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let root_snap = mount.get_root(info.session.mount_id.clone()).await.unwrap();
    let root_req = wire::ItemRequest {
        session: info.session.clone(),
        item: root_snap.entry.identity(),
        native_incarnation: root_snap.native_incarnation,
    };
    let remote_snap = mount
        .lookup(wire::LookupRequest {
            target: root_req.clone(),
            name: "remote.bin".into(),
        })
        .await
        .unwrap();
    let remote_target = wire::ItemRequest {
        session: info.session.clone(),
        item: remote_snap.entry.identity(),
        native_incarnation: remote_snap.native_incarnation,
    };
    let opened = mount
        .open(wire::OpenRequest {
            target: remote_target.clone(),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: info.session.clone(),
        handle_id: opened.handle_id,
    };

    let mut reading = Box::pin(mount.read(wire::ReadRequest {
        handle: handle.clone(),
        offset: 0,
        length: 64,
    }));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut reading => panic!("stalled remote read completed unexpectedly: {res:?}"),
            res = accepted_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    assert_eq!(
        mount.inner.read_slots.available_permits(),
        crate::mount::MAX_READ_OPERATIONS - 1
    );

    // Dropping the read RPC future must immediately trigger cancellation in weft-file-cache.
    drop(reading);
    tokio::time::timeout(Duration::from_secs(5), eof_rx)
        .await
        .expect("cancelling read did not abort remote HTTP request in weft-file-cache")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while mount.inner.read_slots.available_permits() != crate::mount::MAX_READ_OPERATIONS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("read slot was not released after cancellation");
    assert!(mount.inner.failure.borrow().is_none());

    // Part B: Dropping queued lookup/get/page frees metadata slots immediately
    // without waiting for snapshots.write() and leaks zero retains.
    let baseline_retains = mount.inner.items.lock().unwrap().len();
    let order = mount.inner.snapshots.write().await;
    let mut pending_lookup = Box::pin(mount.lookup(wire::LookupRequest {
        target: root_req.clone(),
        name: "remote.bin".into(),
    }));
    let mut pending_get = Box::pin(mount.get(remote_target.clone()));
    let mut pending_page = Box::pin(mount.page(page(&root_req)));
    assert!(futures::poll!(&mut pending_lookup).is_pending());
    assert!(futures::poll!(&mut pending_get).is_pending());
    assert!(futures::poll!(&mut pending_page).is_pending());
    tokio::time::timeout(Duration::from_secs(5), async {
        while mount.inner.slots.available_permits() != crate::mount::MAX_METADATA_OPERATIONS - 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(pending_lookup);
    drop(pending_get);
    drop(pending_page);
    tokio::time::timeout(Duration::from_secs(5), async {
        while mount.inner.slots.available_permits() != crate::mount::MAX_METADATA_OPERATIONS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("metadata slots did not release immediately on cancellation");
    assert_eq!(mount.inner.items.lock().unwrap().len(), baseline_retains);
    assert!(mount.inner.failure.borrow().is_none());
    drop(order);

    MountService::close(mount.as_ref(), handle).await.unwrap();
    mount.detach(info.session).await.unwrap();
    remote_client.close().await;
    host.close().await.unwrap();
    server.await.unwrap();
}
