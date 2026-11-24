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
async fn closed_acquisition_still_joins_reader_and_full_mount_cleanup() {
    let fixture = Fixture::new().await;
    let reader = fixture.open(wire::OpenMode::Read).await;
    let file = fixture.snapshot().await.entry.file.unwrap();
    let leases = fixture.mount.inner.active.stats().leases;
    assert!(fixture.mount.inner.cache.snapshot().pins > 0);
    // Real acquisition failure; the existing local CacheReader remains open.
    fixture.host.files().close().await.unwrap();
    let request = reader.clone();
    let result = fixture
        .mount
        .inner
        .owned(Some(reader.session.clone()), move |inner| {
            async move { inner.close_handle(request).await }.boxed()
        })
        .await;
    assert!(matches!(result, Err(crate::Error::Closed)));
    assert_eq!(fixture.mount.inner.cache.snapshot().pins, 0);
    assert_eq!(fixture.mount.inner.active.stats().leases, leases - 1);
    // Keep the original close failure and the new acquisition failure separately.
    match fixture.mount.inner.close_handle(reader).await {
        Err(crate::Error::Cleanup { cause, cleanup }) => {
            assert!(matches!(cause.as_ref(), crate::Error::Closed));
            assert!(matches!(cleanup.as_ref(), crate::Error::Closed));
        }
        other => panic!("lost typed close/acquisition errors: {other:?}"),
    }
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
