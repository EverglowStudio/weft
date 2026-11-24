//! Real SQLite/CAS/`weft-writeback` inspection inputs. These contracts never fabricate an
//! FSKit stat result or attach a filesystem; `weft-mount-publisher` owns the native comparison.

use super::{host, id};
use crate::{
    Error, FileHost,
    mount::{MountHost, extension_process_identity},
};
use std::{future::Future, sync::Arc, task::Poll, time::Duration};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{CatalogError, OccurrenceId};
use weft_mount_publisher as publisher;
use weft_writeback::Phase;

const DATA: &[u8] = b"01234567890123456789";

struct Fixture {
    _temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    session: wire::MountSession,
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
        Self {
            _temporary: temporary,
            host,
            mount,
            session: info.session,
        }
    }

    async fn file(&self, name: &str) -> wire::ItemRequest {
        let result = self
            .mount
            .create(wire::CreateRequest {
                session: self.session.clone(),
                operation_id: id(),
                parent: 2,
                name: name.into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        wire::ItemRequest {
            session: self.session.clone(),
            item: result.item.entry.identity(),
            native_incarnation: result.item.native_incarnation,
        }
    }

    async fn open(&self, target: &wire::ItemRequest, mode: wire::OpenMode) -> wire::HandleRequest {
        let opened = self
            .mount
            .open(wire::OpenRequest {
                target: target.clone(),
                handle_id: id(),
                mode,
            })
            .await
            .unwrap();
        wire::HandleRequest {
            session: self.session.clone(),
            handle_id: opened.handle_id,
        }
    }

    async fn write(&self, handle: &wire::HandleRequest) {
        self.mount
            .write(wire::WriteRequest {
                handle: handle.clone(),
                operation_id: id(),
                offset: 0,
                data: DATA.to_vec(),
            })
            .await
            .unwrap();
    }

    async fn close(self) {
        self.mount.detach(self.session).await.unwrap();
        self.host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_tracks_dirty_revision_then_current_sealed_catalog() {
    let fixture = Fixture::new().await;
    let target = fixture.file("dirty.bin").await;
    let clean = fixture.file("unrelated.bin").await;
    let occurrence = OccurrenceId(target.item.occurrence_id);
    let old_reader = fixture.open(&target, wire::OpenMode::Read).await;
    let writer = fixture.open(&target, wire::OpenMode::Write).await;
    fixture.write(&writer).await;
    let flushed = fixture.mount.flush(writer.clone()).await.unwrap();
    assert_eq!(flushed.entry.file.unwrap().size, 0);
    assert_eq!(flushed.attributes.size, DATA.len() as u64);

    let inspect = fixture.mount.inner.inspector();
    let dirty = inspect(occurrence).await.unwrap();
    assert!(
        fixture.mount.inner.snapshots.try_write().is_ok(),
        "sampling releases the host gate before native stat"
    );
    assert_eq!(dirty.entry.file.as_ref().unwrap().size, 0);
    assert_eq!(dirty.size, DATA.len() as u64);
    let revision = dirty.write_revision.as_ref().unwrap();
    assert_eq!(revision.session_id, writer.handle_id);
    assert_eq!(inspect(occurrence).await.unwrap(), dirty);
    assert_eq!(
        fixture
            .mount
            .inner
            .writeback
            .snapshot(
                writer.handle_id.clone(),
                Arc::new(fixture.host.files().acquire_use().await.unwrap())
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .phase,
        Phase::Dirty
    );

    // Returning to the same byte count must not conceal intervening mutations.
    fixture
        .mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size: 0,
        })
        .await
        .unwrap();
    fixture.write(&writer).await;
    let changed = inspect(occurrence).await.unwrap();
    assert_eq!(changed.entry, dirty.entry);
    assert_eq!(changed.size, dirty.size);
    assert!(changed.write_revision.as_ref().unwrap().durable_revision > revision.durable_revision);
    let unrelated = inspect(OccurrenceId(clean.item.occurrence_id))
        .await
        .unwrap();
    assert_eq!(unrelated.size, 0);
    assert!(
        unrelated.write_revision.is_none(),
        "another dirty file does not defer inspection"
    );

    MountService::close(fixture.mount.as_ref(), writer.clone())
        .await
        .unwrap();
    let sealed = inspect(occurrence).await.unwrap();
    let published = fixture
        .mount
        .inner
        .writeback
        .snapshot(
            writer.handle_id,
            Arc::new(fixture.host.files().acquire_use().await.unwrap()),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(published.phase, Phase::Published);
    assert_eq!(sealed.size, DATA.len() as u64);
    assert_eq!(sealed.entry.file.as_ref().unwrap().size, sealed.size);
    assert!(sealed.entry.content_revision > dirty.entry.content_revision);
    assert!(sealed.write_revision.is_none());
    assert_eq!(
        sealed.entry,
        fixture
            .mount
            .inner
            .catalog
            .get(&fixture.session.mount_id, occurrence)
            .await
            .unwrap()
    );

    let old = fixture
        .mount
        .read(wire::ReadRequest {
            handle: old_reader.clone(),
            offset: 0,
            length: wire::MAX_BLOCK_BYTES as u32,
        })
        .await
        .unwrap();
    assert!(old.data.is_empty());
    assert_eq!(
        old.snapshot.attributes.size, 0,
        "the old pinned reader stays fixed"
    );
    MountService::close(fixture.mount.as_ref(), old_reader)
        .await
        .unwrap();
    drop(inspect);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_waiting_behind_last_close_reads_the_sealed_version() {
    let fixture = Fixture::new().await;
    let target = fixture.file("cross-seal.bin").await;
    let occurrence = OccurrenceId(target.item.occurrence_id);
    let writer = fixture.open(&target, wire::OpenMode::Write).await;
    fixture.write(&writer).await;
    let before = fixture
        .mount
        .inner
        .inspect_snapshot(occurrence)
        .await
        .unwrap();

    // Hold a real Immediate transaction so last-writer close owns the snapshot
    // gate while waiting on catalog/`weft-writeback` SQL publication; the
    // waiting sample must wait behind that gate through sealing and publication.
    let transaction = fixture.mount.inner.catalog.begin().await.unwrap();
    let mut close = Box::pin(fixture.mount.inner.close_handle(writer));
    tokio::time::timeout(
        Duration::from_secs(5),
        futures::future::poll_fn(|cx| {
            if let Poll::Ready(result) = close.as_mut().poll(cx) {
                panic!("close completed before transaction release: {result:?}");
            }
            if fixture.mount.inner.snapshots.try_write().is_err() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .expect("close did not acquire the snapshot gate");
    let mut sample = Box::pin(fixture.mount.inner.inspect_snapshot(occurrence));
    assert!(futures::poll!(&mut sample).is_pending());
    transaction.rollback().await.unwrap();
    let (closed, sampled) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(close, sample)
    })
    .await
    .unwrap();
    closed.unwrap();
    let sampled = sampled.unwrap();
    assert_ne!(sampled.entry, before.entry);
    assert_eq!(sampled.entry.file.as_ref().unwrap().size, DATA.len() as u64);
    assert_eq!(sampled.size, DATA.len() as u64);
    assert!(sampled.write_revision.is_none());
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_second_sample_joins_an_uncommitted_write() {
    let fixture = Fixture::new().await;
    let target = fixture.file("in-flight.bin").await;
    let occurrence = OccurrenceId(target.item.occurrence_id);
    let writer = fixture.open(&target, wire::OpenMode::Write).await;
    let before = fixture
        .mount
        .inner
        .inspect_snapshot(occurrence)
        .await
        .unwrap();

    // A real Immediate transaction prevents `weft-writeback`'s next mutation from committing.
    // A second inspector must not mistake the unchanged durable revision for stability.
    let transaction = fixture.mount.inner.catalog.begin().await.unwrap();
    let mut write = Box::pin(fixture.mount.inner.write_handle(wire::WriteRequest {
        handle: writer.clone(),
        operation_id: id(),
        offset: 0,
        data: DATA.to_vec(),
    }));
    // FileUse acquisition can yield before the snapshot gate. Drive the write
    // with its registered waker until it owns the gate, keeping the transaction open.
    tokio::time::timeout(
        Duration::from_secs(5),
        futures::future::poll_fn(|cx| {
            if let Poll::Ready(result) = write.as_mut().poll(cx) {
                panic!("write completed before transaction release: {result:?}");
            }
            if fixture.mount.inner.snapshots.try_write().is_err() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .expect("write did not acquire the snapshot gate");
    let mut sample = Box::pin(fixture.mount.inner.inspect_snapshot(occurrence));
    assert!(futures::poll!(&mut sample).is_pending());
    transaction.rollback().await.unwrap();
    let (written, sampled) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(write, sample)
    })
    .await
    .unwrap();
    assert_eq!(written.unwrap().written as usize, DATA.len());
    let sampled = sampled.unwrap();
    assert_eq!(sampled.entry, before.entry);
    assert_eq!(sampled.size, DATA.len() as u64);
    assert!(
        sampled.write_revision.unwrap().durable_revision
            > before.write_revision.unwrap().durable_revision
    );
    MountService::close(fixture.mount.as_ref(), writer)
        .await
        .unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_retains_the_typed_catalog_failure() {
    let fixture = Fixture::new().await;
    let inspect = fixture.mount.inner.inspector();
    let error = inspect(OccurrenceId(u64::MAX / 4)).await.unwrap_err();
    let publisher::Error::Inspection(source) = error else {
        panic!("inspection failure lost its typed source: {error:?}");
    };
    assert!(matches!(
        source.downcast_ref::<Error>(),
        Some(Error::Catalog(CatalogError::NotFound))
    ));
    drop(inspect);
    fixture.close().await;
}
