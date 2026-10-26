//! Inspection contracts use real local stat, SQLite and CAS. The direct native
//! binding below is a component fixture, never an FSKit mount or callback shim.
//! `weft-writeback` dirty/commit ordering is covered by the composed FileHost contracts.

use super::*;
use crate::{
    InspectSnapshot, InspectWriteRevision,
    contracts::{Fixture, folder, link, temp},
};
use std::{
    collections::VecDeque,
    fs,
    os::unix::fs::MetadataExt,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Notify;
use weft_core::files::FileStore;
use weft_mount_catalog::{CatalogStore, Entry, EntryStamp, FileId, RenameEntry};
use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation};

const DATA: &[u8] = b"01234567890123456789";

struct InspectionFixture {
    disk: tempfile::TempDir,
    sql: Fixture,
    native: Native,
    repository: Repository,
    entry: Entry,
}

impl InspectionFixture {
    async fn new() -> Self {
        let disk = tempfile::tempdir().unwrap();
        let directory = disk.path().join("native");
        fs::create_dir(&directory).unwrap();
        let source = directory.join("source");
        fs::write(&source, []).unwrap();
        let manifest = FileStore::open(disk.path().join("cas"))
            .unwrap()
            .import_file(&source)
            .unwrap();
        let sql = Fixture::new(vec![
            folder("root"),
            ItemMutation::Create {
                types: vec!["weft:file".into()],
                temp_id: "source".into(),
                kind: ItemContentKind::File,
                title: "Source".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: manifest.hash,
                    size: manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            },
            link("source", temp("root"), temp("source")),
        ])
        .await;
        let mut entry = sql.lookup(OccurrenceId::ROOT, "source".into()).await;
        // The comparison component is given the actual local vnode identity.
        // It does not rewrite SQL IDs or claim this directory is mounted FSKit.
        entry.file_id = FileId(fs::metadata(&source).unwrap().ino());
        let native =
            Native::open(&directory, FileId(fs::metadata(&directory).unwrap().ino())).unwrap();
        let repository = sql.repository().await;
        Self {
            disk,
            sql,
            native,
            repository,
            entry,
        }
    }

    fn executor(&self) -> Executor {
        Executor {
            repository: self.repository.clone(),
            native: self.native.clone(),
            gate: Gate::new(),
            inspector: None,
        }
    }

    fn dirty(&self) -> InspectSnapshot {
        InspectSnapshot {
            entry: self.entry.clone(),
            size: DATA.len() as u64,
            write_revision: Some(InspectWriteRevision {
                session_id: Uuid::new_v4().to_string(),
                durable_revision: 2,
            }),
        }
    }

    fn write_native(&self) {
        fs::write(self.disk.path().join("native/source"), DATA).unwrap();
    }

    fn sealed(&self) -> InspectSnapshot {
        let manifest = FileStore::open(self.disk.path().join("cas"))
            .unwrap()
            .import_file(self.disk.path().join("native/source"))
            .unwrap();
        let mut entry = self.entry.clone();
        entry.file = Some(ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        });
        entry.revision += 1;
        entry.content_revision = Some(entry.revision);
        InspectSnapshot {
            entry,
            size: manifest.size,
            write_revision: None,
        }
    }

    async fn publisher(&self) -> Publisher {
        let publisher = Publisher::open(self.sql.owner.clone(), self.sql.config.clone())
            .await
            .unwrap();
        // Direct internal binding tests bounded discovery only. Public Attach's
        // real mount/session checks are not replaced or exercised by this fixture.
        publisher.0.state.lock().unwrap().as_mut().unwrap().binding = Some(Binding {
            native: self.native.clone(),
        });
        publisher
    }

    async fn close(self) {
        self.sql.owner.close().await.unwrap();
    }
}

fn fixed(snapshot: InspectSnapshot) -> Inspector {
    Arc::new(move |_| futures::future::ready(Ok(snapshot.clone())).boxed())
}

fn samples(before: InspectSnapshot, after: InspectSnapshot) -> Inspector {
    let values = Mutex::new(VecDeque::from([before, after]));
    Arc::new(move |_| {
        let value = values
            .lock()
            .unwrap()
            .pop_front()
            .expect("exactly two samples");
        futures::future::ready(Ok(value)).boxed()
    })
}

#[tokio::test]
async fn active_file_oracle_distinguishes_dirty_ready_sealed_obsolete_and_changed_samples() {
    use crate::verification::Check;
    let fixture = InspectionFixture::new().await;
    fixture.write_native();
    let mut executor = fixture.executor();
    let dirty = fixture.dirty();
    executor.inspector = Some(fixed(dirty.clone()));
    assert_eq!(
        executor.check_entry(&fixture.entry).await.unwrap(),
        Check::Ready
    );
    let sealed = fixture.sealed();
    executor.inspector = Some(fixed(sealed.clone()));
    assert_eq!(
        executor.check_entry(&fixture.entry).await.unwrap(),
        Check::Obsolete
    );
    executor.inspector = Some(samples(dirty.clone(), sealed));
    assert_eq!(
        executor.check_entry(&fixture.entry).await.unwrap(),
        Check::Resample
    );
    let mut next_write = dirty.clone();
    next_write.write_revision.as_mut().unwrap().durable_revision += 1;
    executor.inspector = Some(samples(dirty, next_write));
    assert_eq!(
        executor.check_entry(&fixture.entry).await.unwrap(),
        Check::Resample
    );
    fixture.close().await;
}

#[tokio::test]
async fn active_file_oracle_keeps_exact_identity_and_stable_size_or_missing_failures() {
    let fixture = InspectionFixture::new().await;
    fixture.write_native();
    let dirty = fixture.dirty();
    let mut executor = fixture.executor();
    for field in 0..10 {
        let mut wrong = dirty.clone();
        match field {
            0 => wrong.entry.occurrence_id.0 += 1,
            1 => wrong.entry.file_id.0 += 1,
            2 => wrong.entry.native_incarnation += 1,
            3 => wrong.entry.parent = OccurrenceId(99),
            4 => wrong.entry.name = "another".into(),
            5 => wrong.entry.kind = EntryKind::Directory,
            6 => wrong.entry.canonical_item_id = Uuid::new_v4().to_string(),
            7 => wrong.entry.present = false,
            8 => wrong.entry.entry_id = Some(Uuid::new_v4().to_string()),
            _ => wrong.entry.link_target = Some("..".into()),
        }
        executor.inspector = Some(fixed(wrong));
        assert!(matches!(
            executor.check_entry(&fixture.entry).await,
            Err(Error::ReconciliationRequired)
        ));
    }
    let mut wrong_size = dirty.clone();
    wrong_size.size += 1;
    executor.inspector = Some(fixed(wrong_size));
    assert!(matches!(
        executor.check_entry(&fixture.entry).await,
        Err(Error::ReconciliationRequired)
    ));
    fs::remove_file(fixture.disk.path().join("native/source")).unwrap();
    executor.inspector = Some(fixed(dirty));
    assert!(matches!(
        executor.check_entry(&fixture.entry).await,
        Err(Error::ReconciliationRequired)
    ));
    fixture.close().await;
}

#[tokio::test]
async fn stable_dirty_inspection_preserves_strict_size_identity_and_publication_checks() {
    let fixture = InspectionFixture::new().await;
    fixture.write_native();
    let executor = fixture.executor();
    let dirty = fixture.dirty();
    assert!(
        executor
            .inspect_file(fixture.entry.clone(), &fixed(dirty.clone()))
            .await
            .unwrap()
    );
    assert!(
        matches!(
            executor.verify_entry(fixture.entry.clone()).await,
            Err(Error::ReconciliationRequired)
        ),
        "publication/staging keep the exact committed-size check"
    );

    let mut wrong_size = dirty.clone();
    wrong_size.size += 1;
    assert!(matches!(
        executor
            .inspect_file(fixture.entry.clone(), &fixed(wrong_size))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    let mut unproven_size = dirty.clone();
    unproven_size.write_revision = None;
    assert!(matches!(
        executor
            .inspect_file(fixture.entry.clone(), &fixed(unproven_size))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    // Each case is sampled consistently; only the actual native observation
    // can reject the wrong inode, kind or link target.
    let mut wrong_identity = dirty.clone();
    wrong_identity.entry.file_id.0 += 1;
    assert!(matches!(
        executor
            .inspect_file(wrong_identity.entry.clone(), &fixed(wrong_identity))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    let mut wrong_kind = dirty.clone();
    wrong_kind.entry.kind = EntryKind::Directory;
    assert!(matches!(
        executor
            .inspect_file(wrong_kind.entry.clone(), &fixed(wrong_kind))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    let mut wrong_link = dirty.clone();
    wrong_link.entry.link_target = Some(".".into());
    assert!(matches!(
        executor
            .inspect_file(wrong_link.entry.clone(), &fixed(wrong_link))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    fs::remove_file(fixture.disk.path().join("native/source")).unwrap();
    assert!(matches!(
        executor
            .inspect_file(fixture.entry.clone(), &fixed(dirty))
            .await,
        Err(Error::ReconciliationRequired)
    ));
    fixture.close().await;
}

#[tokio::test]
async fn changed_write_revision_session_or_sealed_entry_requires_fresh_inspection() {
    let fixture = InspectionFixture::new().await;
    fixture.write_native();
    let executor = fixture.executor();
    let before = fixture.dirty();
    let mut written = before.clone();
    written.write_revision.as_mut().unwrap().durable_revision += 1;
    assert!(
        !executor
            .inspect_file(fixture.entry.clone(), &samples(before.clone(), written))
            .await
            .unwrap(),
        "same-size writes still require retry"
    );
    let mut reopened = before.clone();
    reopened.write_revision.as_mut().unwrap().session_id = Uuid::new_v4().to_string();
    assert!(
        !executor
            .inspect_file(fixture.entry.clone(), &samples(before.clone(), reopened))
            .await
            .unwrap()
    );
    let sealed = fixture.sealed();
    assert!(
        !executor
            .inspect_file(fixture.entry.clone(), &samples(before, sealed.clone()))
            .await
            .unwrap()
    );
    assert!(
        !executor
            .inspect_file(fixture.entry.clone(), &fixed(sealed.clone()))
            .await
            .unwrap(),
        "an already completed seal cannot reuse the planned old entry"
    );
    assert!(
        executor
            .inspect_file(sealed.entry.clone(), &fixed(sealed))
            .await
            .unwrap()
    );
    fixture.close().await;
}

fn renaming_inspector(
    fixture: &InspectionFixture,
    barrier: Option<(Arc<Notify>, Arc<Notify>)>,
    calls: Arc<AtomicUsize>,
) -> Inspector {
    let owner = fixture.sql.owner.clone();
    let config = fixture.sql.config.clone();
    Arc::new(move |occurrence| {
        let owner = owner.clone();
        let mount = config.mount_id.clone();
        let barrier = barrier.clone();
        let calls = calls.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            if let Some((entered, release)) = barrier {
                entered.notify_one();
                release.notified().await;
            }
            let result = owner
                .storage_write(move |store| {
                    async move {
                        let catalog = CatalogStore::new(store);
                        Ok(async {
                            catalog.configure_attributes(&mount, 501, 20).await?;
                            let entry = catalog.get(&mount, occurrence).await?;
                            catalog
                                .rename(
                                    store,
                                    &RenameEntry {
                                        operation_id: Uuid::new_v4().to_string(),
                                        mount_id: mount,
                                        source: EntryStamp {
                                            occurrence_id: occurrence,
                                            revision: entry.revision,
                                        },
                                        destination_parent: OccurrenceId::ROOT,
                                        name: Uuid::new_v4().to_string(),
                                        replace: None,
                                    },
                                )
                                .await
                        }
                        .await)
                    }
                    .boxed()
                })
                .await??;
            Ok(InspectSnapshot {
                size: result.entry.file.as_ref().unwrap().size,
                entry: result.entry,
                write_revision: None,
            })
        }
        .boxed()
    })
}

#[tokio::test]
async fn changing_sql_samples_restart_bounded_rounds_without_advancing_cursor() {
    let fixture = InspectionFixture::new().await;
    let publisher = fixture.publisher().await;
    let cursor = fixture.repository.cursor().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let inspector = renaming_inspector(&fixture, None, calls.clone());
    for expected in 1..=3 {
        let progress = publisher
            .reconcile_with_inspector(inspector.clone())
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(progress.mounted && progress.more);
        assert!(progress.scanned > 0 && progress.scanned <= MAX_WORK_PER_ROUND);
        assert_eq!(progress.published, 0);
        assert_eq!(progress.cursor, cursor);
        assert_eq!(fixture.repository.cursor().await.unwrap(), cursor);
        assert_eq!(calls.load(Ordering::SeqCst), expected);
        let state = publisher.0.state.lock().unwrap();
        assert!(state.as_ref().unwrap().planner.is_none());
        assert!(state.as_ref().unwrap().publication.is_none());
    }
    assert!(
        fixture.disk.path().join("native/source").exists(),
        "no native mutation was issued"
    );
    publisher.close().await.unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn inspection_observer_drop_keeps_the_owned_round_and_current_sql_sample() {
    let fixture = InspectionFixture::new().await;
    let publisher = fixture.publisher().await;
    let cursor = fixture.repository.cursor().await.unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let inspector = renaming_inspector(
        &fixture,
        Some((entered.clone(), release.clone())),
        calls.clone(),
    );
    let observer = publisher.reconcile_with_inspector(inspector).unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    drop(observer);
    release.notify_one();
    let joined = publisher
        .submit(|state, repository, _| {
            async move { Ok((state.planner.is_none(), repository.cursor().await?)) }.boxed()
        })
        .unwrap();
    let (restarted, after) = tokio::time::timeout(Duration::from_secs(5), joined.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(restarted);
    assert_eq!(after, cursor);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_ne!(
        fixture
            .repository
            .entry(fixture.entry.occurrence_id)
            .await
            .unwrap()
            .name,
        fixture.entry.name
    );
    publisher.close().await.unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn inspection_io_source_survives_round_and_repeated_close() {
    let fixture = InspectionFixture::new().await;
    let publisher = fixture.publisher().await;
    let source = Arc::new(fs::File::open(fixture.disk.path().join("missing-source")).unwrap_err());
    let inspector: Inspector =
        Arc::new(move |_| futures::future::ready(Err(Error::Inspection(source.clone()))).boxed());
    let error = publisher
        .reconcile_with_inspector(inspector)
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let Error::Inspection(source) = &error else {
        panic!("lost inspection source: {error:?}")
    };
    assert_eq!(
        source.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::NotFound
    );
    let first = publisher.close().await.unwrap_err();
    let again = publisher.close().await.unwrap_err();
    assert_eq!(format!("{error:?}"), format!("{first:?}"));
    assert_eq!(format!("{first:?}"), format!("{again:?}"));
    fixture.close().await;
}
