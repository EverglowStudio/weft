//! Real unmounted FileHost/`weft-writeback`/SQLite/CAS contracts; no native mount is simulated.
use super::*;
use crate::Config;
use bytes::Bytes;
use std::time::Duration;
use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef};
use weft_writeback::{OpenWrite, Phase, Source, WriteHandle};

mod external_cas;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn config(root: PathBuf) -> Config {
    Config {
        data_root: root,
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 8 * 1024 * 1024,
        },
    }
}

struct Fixture {
    directory: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    options: MountOptions,
    item: String,
    initial: ItemFile,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_external_cas(false).await
    }

    async fn with_external_cas(external: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let config = config(directory.path().join("library"));
        let host = if external {
            let cas = directory.path().join("external-cas");
            std::fs::create_dir(&cas).unwrap();
            for name in ["objects", "manifests", "progress", "staging"] {
                std::fs::create_dir(cas.join(name)).unwrap();
            }
            FileHost::initialize_with_cas(config, std::fs::canonicalize(cas).unwrap()).await
        } else {
            FileHost::initialize(config).await
        }
        .unwrap();
        let input = directory.path().join("input");
        std::fs::write(&input, b"original").unwrap();
        let manifest = host.files().import_file(&input).await.unwrap();
        let initial = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "text/plain".into(),
        };
        let space = ItemSpaceKey {
            app_id: "writeback-page".into(),
            workspace_id: id(),
        };
        let made = host
            .platform()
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
                        temp_id: "link".into(),
                        parent: ItemRef::Temp("root".into()),
                        child: ItemRef::Temp("file".into()),
                        name: "file".into(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        let options = MountOptions {
            filesystem_type: weft_mount_bridge::FileSystemType::parse("weftfs".into()).unwrap(),
            derived_namespace: None,
            catalog: MountConfig {
                mount_id: id(),
                space,
                root_item_id: made.created_items["root"].clone(),
                max_realized_entries: 512,
            },
            cache: Default::default(),
            writeback: Limits {
                max_dirty_bytes: 16 * 1024 * 1024,
                max_sessions: 256,
                max_operations_per_session: 32,
            },
            uid: 501,
            gid: 20,
            volume_name: "writeback gate".into(),
            remote: None,
        };
        let mount = host.initialize_mount(options.clone()).await.unwrap();
        Self {
            directory,
            host,
            mount,
            options,
            item: made.created_items["file"].clone(),
            initial,
        }
    }

    async fn open(&self, session: String, initial: ItemFile) -> WriteHandle {
        let reader = self.mount.inner.files.open_reader(&initial.hash).unwrap();
        self.mount
            .inner
            .writeback
            .open_write(
                OpenWrite {
                    session_id: session,
                    space: self.options.catalog.space.clone(),
                    canonical_item_id: self.item.clone(),
                    initial_file: initial,
                },
                Source::local(reader),
                weft_core::CancellationToken::new(),
                Arc::new(self.host.files().acquire_use().await.unwrap()),
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
    }

    async fn publish(&self, handle: &WriteHandle, bytes: &'static [u8]) -> FileReceipt {
        let file_use = Arc::new(self.host.files().acquire_use().await.unwrap());
        handle
            .truncate(
                id(),
                0,
                weft_core::CancellationToken::new(),
                file_use.clone(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        handle
            .write_at(
                id(),
                0,
                Bytes::from_static(bytes),
                weft_core::CancellationToken::new(),
                file_use.clone(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        handle
            .close(id(), weft_core::CancellationToken::new(), file_use.clone())
            .unwrap()
            .wait()
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn raw_pages_keep_nonpublished_rows_exact_full_cursor_and_rescan_earlier_uuids() {
    let f = Fixture::new().await;
    for n in 1..=128u128 {
        drop(
            f.open(
                uuid::Uuid::from_u128(n + 128).to_string(),
                f.initial.clone(),
            )
            .await,
        );
    }
    for limit in [0, 129] {
        assert!(matches!(
            f.host.writeback_page(String::new(), limit).await,
            Err(Error::Writeback(weft_writeback::Error::Invalid(_)))
        ));
    }
    let page = f.host.writeback_page(String::new(), 128).await.unwrap();
    assert_eq!(page.entries.len(), 128);
    assert!(!page.exhausted);
    assert_eq!(page.through, uuid::Uuid::from_u128(256).to_string());
    assert!(
        page.entries
            .iter()
            .all(|s| s.phase == Phase::Dirty && s.published_receipt().unwrap().is_none())
    );
    assert_eq!(page.mount_id, f.options.catalog.mount_id);
    assert_eq!(page.source_node_id, f.host.owner().identity());
    assert_eq!(page.space, f.options.catalog.space);
    let state = f.host.owner().item_state(page.space.clone()).await.unwrap();
    assert_eq!(page.source_epoch, state.epoch);
    assert_eq!(page.required_applied, state.applied_version);
    let end = f
        .host
        .writeback_page(page.through.clone(), 128)
        .await
        .unwrap();
    assert!(end.exhausted && end.entries.is_empty());
    assert_eq!(end.through, page.through);
    let earlier = uuid::Uuid::from_u128(1).to_string();
    drop(f.open(earlier.clone(), f.initial.clone()).await);
    assert!(
        f.host
            .writeback_page(page.through, 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        f.host
            .writeback_page(String::new(), 1)
            .await
            .unwrap()
            .entries[0]
            .request
            .session_id,
        earlier
    );
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn published_versions_keep_exact_receipts_fence_and_ack_pin_boundaries_after_reopen() {
    let f = Fixture::new().await;
    let session1 = id();
    let first = f.open(session1.clone(), f.initial.clone()).await;
    let receipt1 = f.publish(&first, b"version one").await;
    let version1 = f
        .host
        .owner()
        .item_state(f.options.catalog.space.clone())
        .await
        .unwrap()
        .applied_version;
    let session2 = id();
    let second = f.open(session2.clone(), receipt1.file.clone()).await;
    let receipt2 = f.publish(&second, b"version two").await;
    let page = f.host.writeback_page(String::new(), 128).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    assert!(version1.iter().all(|v| {
        page.required_applied
            .iter()
            .any(|p| p.peer_id == v.peer_id && p.counter >= v.counter)
    }));
    for (session, receipt) in [(&session1, &receipt1), (&session2, &receipt2)] {
        let row = page
            .entries
            .iter()
            .find(|s| &s.request.session_id == session)
            .unwrap();
        assert_eq!(row.published_receipt().unwrap().as_ref(), Some(receipt));
        assert!(!row.pending.as_ref().unwrap().remote_acknowledged);
    }
    for field in 0..6 {
        let mut wrong = receipt1.clone();
        match field {
            0 => wrong.operation_id = id(),
            1 => wrong.canonical_item_id = id(),
            2 => wrong.file.hash = "a".repeat(64),
            3 => wrong.file.size += 1,
            4 => wrong.file.media_type = "application/octet-stream".into(),
            _ => wrong.catalog_revision += 1,
        }
        assert!(matches!(
            f.host.acknowledge_writeback(session1.clone(), wrong).await,
            Err(Error::Writeback(weft_writeback::Error::Conflict))
        ));
    }
    assert!(matches!(
        f.host
            .acknowledge_writeback(session1.clone(), receipt2.clone())
            .await,
        Err(Error::Writeback(weft_writeback::Error::Conflict))
    ));
    f.host
        .acknowledge_writeback(session1.clone(), receipt1.clone())
        .await
        .unwrap();
    assert!(matches!(
        f.host.retire_writeback(session1.clone()).await,
        Err(Error::Writeback(weft_writeback::Error::Busy))
    ));
    drop(first);
    f.host.retire_writeback(session1).await.unwrap();
    drop(second);
    f.host.close().await.unwrap();
    let host = FileHost::open(config(f.directory.path().join("library")))
        .await
        .unwrap();
    host.open_mount(f.options).await.unwrap();
    let page = host.writeback_page(String::new(), 128).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].published_receipt().unwrap(),
        Some(receipt2.clone())
    );
    assert!(
        !page.entries[0]
            .pending
            .as_ref()
            .unwrap()
            .remote_acknowledged
    );
    host.acknowledge_writeback(session2.clone(), receipt2)
        .await
        .unwrap();
    host.retire_writeback(session2).await.unwrap();
    assert!(
        host.writeback_page(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    host.close().await.unwrap();
}

#[tokio::test]
async fn admitted_ack_outlives_its_observer_and_close_waits_for_the_gate() {
    let f = Fixture::new().await;
    let session = id();
    let handle = f.open(session.clone(), f.initial.clone()).await;
    let receipt = f.publish(&handle, b"owned acknowledgement").await;
    drop(handle);
    let order = f.mount.inner.snapshots.write().await;
    let mut ack = Box::pin(f.host.acknowledge_writeback(session, receipt));
    assert!(futures::poll!(&mut ack).is_pending());
    assert_eq!(f.mount.inner.requests.len(), 1);
    drop(ack);
    let mut closing = Box::pin(f.host.close());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut closing)
            .await
            .is_err()
    );
    assert!(matches!(
        f.host.writeback_page(String::new(), 1).await,
        Err(Error::Closed)
    ));
    drop(order);
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .unwrap()
        .unwrap();
    let host = FileHost::open(config(f.directory.path().join("library")))
        .await
        .unwrap();
    host.open_mount(f.options).await.unwrap();
    let page = host.writeback_page(String::new(), 1).await.unwrap();
    assert!(
        page.entries[0]
            .pending
            .as_ref()
            .unwrap()
            .remote_acknowledged
    );
    host.close().await.unwrap();
}

#[tokio::test]
async fn missing_mount_and_full_operation_gate_preserve_existing_errors() {
    let directory = tempfile::tempdir().unwrap();
    let host = FileHost::initialize(config(directory.path().join("no-mount")))
        .await
        .unwrap();
    assert!(matches!(
        host.writeback_page(String::new(), 1).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        host.retire_writeback(id()).await,
        Err(Error::Conflict)
    ));
    host.close().await.unwrap();
    let f = Fixture::new().await;
    let permits = f
        .mount
        .inner
        .slots
        .clone()
        .acquire_many_owned(MAX_OPERATIONS as u32)
        .await
        .unwrap();
    assert!(matches!(
        f.host.writeback_page(String::new(), 1).await,
        Err(Error::Capacity)
    ));
    drop(permits);
    assert!(
        f.host
            .writeback_page(String::new(), 1)
            .await
            .unwrap()
            .exhausted
    );
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn exclusive_cas_refuses_writeback_before_admission_without_poisoning_mount() {
    let f = Fixture::new().await;
    let files = f.mount.inner.files.clone();
    let hash = f.initial.hash.clone();
    let exclusive = tokio::task::spawn_blocking(move || {
        let manifest = files.manifest(&hash).unwrap();
        files.try_release_exact(&manifest).unwrap()
    })
    .await
    .unwrap();
    assert!(matches!(
        f.host.writeback_page(String::new(), 1).await,
        Err(Error::Writeback(weft_writeback::Error::Busy))
    ));
    assert!(f.mount.inner.failure.borrow().is_none());
    drop(exclusive);
    assert!(
        f.host
            .writeback_page(String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(f.mount.inner.failure.borrow().is_none());
    f.host.close().await.unwrap();
}
