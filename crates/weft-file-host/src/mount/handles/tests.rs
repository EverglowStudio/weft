//! Deterministic contracts for bounded concurrent cross-block reads on read-only handles.

use super::MAX_CONCURRENT_REQUEST_BLOCKS;
use crate::{
    Config, FileHost,
    mount::{MAX_READ_OPERATIONS, MountHost, MountOptions, extension_process_identity},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Barrier, mpsc, oneshot};
use weft_core::{
    CancellationToken, ConnectError,
    client::Client,
    file_http::TicketAuthorizer,
    files::{CHUNK_SIZE, FileScopeAuthorizer, FileStore, Manifest},
    lan::{AccessConfig, LanFileAccess, serve_ssh_loopback},
    service::Owner,
};
use weft_file_cache::{CacheLimits, MAX_FOREGROUND_REQUESTS, Priority, READ_RESERVATION, ReadPeer};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::MountConfig;
use weft_storage::items::{
    DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget,
    ItemRef, ItemSpaceKey,
};

const DEADLINE: Duration = Duration::from_secs(10);
const REMOTE_TOKEN: &str = "cross-block-read-contract-token-00000001";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn pattern(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i % 251 + (i / CHUNK_SIZE) * 17 + seed * 31) % 251) as u8)
        .collect()
}

struct ActiveGuard {
    active: Arc<AtomicUsize>,
    on_drop: Option<oneshot::Sender<()>>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        if let Some(tx) = self.on_drop.take() {
            let _ = tx.send(());
        }
    }
}

struct RemoteFixture {
    _tmp: tempfile::TempDir,
    remote_owner: Arc<Owner>,
    remote_stop: CancellationToken,
    remote_server: tokio::task::JoinHandle<std::io::Result<()>>,
    remote_client: Client,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    session: wire::MountSession,
    root: wire::ItemRequest,
    files: Vec<(String, Vec<u8>, Manifest)>,
}

impl RemoteFixture {
    async fn start(
        file_specs: &[(&str, usize, usize)],
        cache: CacheLimits,
        authorize: FileScopeAuthorizer,
        ticket_authorizer: TicketAuthorizer,
    ) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let remote_store = FileStore::open(tmp.path().join("remote-cas")).unwrap();
        let mut files = Vec::with_capacity(file_specs.len());
        for &(name, seed, size) in file_specs {
            let bytes = pattern(seed, size);
            let input = tmp.path().join(name);
            std::fs::write(&input, &bytes).unwrap();
            let manifest = remote_store.import_file(&input).unwrap();
            files.push((name.to_owned(), bytes, manifest));
        }

        let remote_owner = Owner::open("sqlite::memory:").await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let remote_client = Client::authenticated_loopback(&origin, REMOTE_TOKEN).unwrap();
        let access =
            AccessConfig::new(REMOTE_TOKEN)
                .unwrap()
                .with_files(LanFileAccess::with_authorizers(
                    remote_store,
                    authorize,
                    ticket_authorizer,
                ));
        let remote_stop = CancellationToken::new();
        let remote_server = tokio::spawn(serve_ssh_loopback(
            listener,
            remote_owner.clone(),
            Arc::new(|_, _| Ok(())),
            remote_stop.clone(),
            access,
        ));

        let host = FileHost::initialize(Config {
            data_root: tmp.path().join("host"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                provider_capacity: Default::default(),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        })
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "cross-block-read-contract".into(),
            workspace_id: id(),
        };
        let root_created = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[ItemMutation::Create {
                    types: vec![DIRECTORY_TYPE.into()],
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    title: "Root".into(),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let root_id = root_created.created_items["root"].clone();
        let mut mutations = Vec::new();
        for (name, _, manifest) in &files {
            mutations.extend([
                ItemMutation::Create {
                    temp_id: name.clone(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: name.clone(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: id(),
                    relation: DIRECTORY_RELATION.into(),
                    parent: ItemRef::Id(root_id.clone()),
                    child: ItemRef::Temp(name.clone()),
                    name: name.clone(),
                    order: ItemOrderTarget::End,
                    types: Vec::new(),
                    properties: Default::default(),
                },
            ]);
        }
        host.platform()
            .item_mutate(&space, &id(), None, &mutations)
            .await
            .unwrap();

        let mount = host
            .initialize_mount(MountOptions {
                filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
                derived_namespace: None,
                catalog: MountConfig {
                    mount_id: id(),
                    space,
                    root_item_id: root_id,
                    max_realized_entries: 1000,
                },
                cache,
                writeback: weft_writeback::Limits {
                    max_dirty_bytes: 4 * 1024 * 1024,
                    max_sessions: 16,
                    max_operations_per_session: 128,
                },
                uid: 501,
                gid: 20,
                volume_name: "Cross-block contract".into(),
                remote: Some(ReadPeer::from(remote_client.clone())),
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
        let root = wire::ItemRequest {
            session: info.session.clone(),
            item: root_snap.entry.identity(),
            native_incarnation: root_snap.native_incarnation,
        };
        Self {
            _tmp: tmp,
            remote_owner,
            remote_stop,
            remote_server,
            remote_client,
            host,
            mount,
            session: info.session,
            root,
            files,
        }
    }

    async fn open_read(&self, name: &str) -> wire::HandleRequest {
        let looked = self
            .mount
            .lookup(wire::LookupRequest {
                target: self.root.clone(),
                name: name.to_owned(),
            })
            .await
            .unwrap();
        let target = wire::ItemRequest {
            session: self.session.clone(),
            item: looked.entry.identity(),
            native_incarnation: looked.native_incarnation,
        };
        let opened = self
            .mount
            .open(wire::OpenRequest {
                target,
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        assert!(opened.immutable_reader);
        wire::HandleRequest {
            session: self.session.clone(),
            handle_id: opened.handle_id,
        }
    }

    fn payload(&self, name: &str) -> &[u8] {
        &self
            .files
            .iter()
            .find(|(candidate, _, _)| candidate == name)
            .unwrap()
            .1
    }

    async fn close_handle(&self, handle: &wire::HandleRequest) {
        MountService::close(self.mount.as_ref(), handle.clone())
            .await
            .unwrap();
    }

    async fn finish(self) {
        self.mount.detach(self.session).await.unwrap();
        self.host.close().await.unwrap();
        self.remote_client.close().await;
        self.remote_stop.cancel();
        tokio::time::timeout(DEADLINE, self.remote_server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.remote_owner.close().await.unwrap();
    }
}

fn allow_rpc() -> FileScopeAuthorizer {
    Arc::new(|_, _| Box::pin(async { Ok(None) }))
}

fn allow_ticket() -> TicketAuthorizer {
    Arc::new(|_, _| Box::pin(async { true }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_block_read_fetches_both_chunks_concurrently() {
    let barrier = Arc::new(Barrier::new(2));
    let total_gets = Arc::new(AtomicUsize::new(0));
    let active_gets = Arc::new(AtomicUsize::new(0));
    let peak_gets = Arc::new(AtomicUsize::new(0));
    let shutdown = CancellationToken::new();

    let ticket_auth: TicketAuthorizer = {
        let barrier = barrier.clone();
        let total = total_gets.clone();
        let active = active_gets.clone();
        let peak = peak_gets.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let barrier = barrier.clone();
            let total = total.clone();
            let active = active.clone();
            let peak = peak.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                let seq = total.fetch_add(1, Ordering::AcqRel);
                let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(current, Ordering::AcqRel);
                let _guard = ActiveGuard {
                    active,
                    on_drop: None,
                };
                if seq < 2 {
                    // Sequential chunk fetches would deadlock on this 2-party barrier.
                    tokio::select! {
                        _ = barrier.wait() => {}
                        _ = shutdown.cancelled() => return false,
                    }
                }
                true
            })
        })
    };

    let f = RemoteFixture::start(
        &[("movie.bin", 1, CHUNK_SIZE * 2 + 4096)],
        CacheLimits::default(),
        allow_rpc(),
        ticket_auth,
    )
    .await;
    let handle = f.open_read("movie.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    // 192 KiB read straddling chunk 0 (last 80 KiB) and chunk 1 (first 112 KiB).
    let offset = CHUNK_SIZE - 80 * 1024;
    let length = 192 * 1024;
    let reply = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .expect("cross-block read timed out — chunk 0 and chunk 1 did not execute concurrently")
    .unwrap();

    assert_eq!(reply.data, &f.payload("movie.bin")[offset..offset + length]);
    assert_eq!(total_gets.load(Ordering::Acquire), 2);
    assert_eq!(peak_gets.load(Ordering::Acquire), 2);
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);

    f.close_handle(&handle).await;
    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn synthetic_multi_block_read_caps_concurrency_at_two() {
    let barrier = Arc::new(Barrier::new(2));
    let total_gets = Arc::new(AtomicUsize::new(0));
    let active_gets = Arc::new(AtomicUsize::new(0));
    let peak_gets = Arc::new(AtomicUsize::new(0));
    let shutdown = CancellationToken::new();

    let ticket_auth: TicketAuthorizer = {
        let barrier = barrier.clone();
        let total = total_gets.clone();
        let active = active_gets.clone();
        let peak = peak_gets.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let barrier = barrier.clone();
            let total = total.clone();
            let active = active.clone();
            let peak = peak.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                let seq = total.fetch_add(1, Ordering::AcqRel);
                let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(current, Ordering::AcqRel);
                let _guard = ActiveGuard {
                    active,
                    on_drop: None,
                };
                if seq < 2 {
                    tokio::select! {
                        _ = barrier.wait() => {}
                        _ = shutdown.cancelled() => return false,
                    }
                }
                true
            })
        })
    };

    let f = RemoteFixture::start(
        &[("three-chunks.bin", 2, CHUNK_SIZE * 3 + 512)],
        CacheLimits::default(),
        allow_rpc(),
        ticket_auth,
    )
    .await;
    let handle = f.open_read("three-chunks.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    // Range spanning chunks 0, 1, and 2 (more than MAX_CONCURRENT_REQUEST_BLOCKS).
    let start = CHUNK_SIZE - 4096;
    let end = 2 * CHUNK_SIZE + 4096;
    let data = tokio::time::timeout(
        DEADLINE,
        f.mount.inner.read_cached_range(
            &reader,
            &internal,
            1,
            start as u64,
            end as u64,
            &CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(data, &f.payload("three-chunks.bin")[start..end]);
    assert_eq!(total_gets.load(Ordering::Acquire), 3);
    assert_eq!(
        peak_gets.load(Ordering::Acquire),
        MAX_CONCURRENT_REQUEST_BLOCKS
    );
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);

    f.close_handle(&handle).await;
    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_block_read_succeeds_under_single_reservation_memory_budget() {
    // Part A: 3 sibling remote reads actively in flight hold 3 of 4 READ_RESERVATION
    // slots, leaving exactly 1 READ_RESERVATION free while running_total > 0.
    // The cross-block read must copy and immediately drop the first block's ReadBuffer
    // so the waiting second block acquires that freed slot without Busy or deadlock.
    let gate_release = CancellationToken::new();
    let (gated_tx, mut gated_rx) = mpsc::unbounded_channel();
    let gate_budget = Arc::new(AtomicUsize::new(3));
    let shutdown = CancellationToken::new();

    let ticket_auth: TicketAuthorizer = {
        let gate_release = gate_release.clone();
        let gated_tx = gated_tx.clone();
        let gate_budget = gate_budget.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let gate_release = gate_release.clone();
            let gated_tx = gated_tx.clone();
            let gate_budget = gate_budget.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                let prev = gate_budget
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
                if prev.is_ok() {
                    let _ = gated_tx.send(());
                    tokio::select! {
                        _ = gate_release.cancelled() => {}
                        _ = shutdown.cancelled() => return false,
                    }
                }
                true
            })
        })
    };

    let tight_limits = CacheLimits {
        resident_bytes: 4 * READ_RESERVATION,
        ..CacheLimits::default()
    };
    let f = RemoteFixture::start(
        &[
            ("file-a.bin", 3, CHUNK_SIZE * 5),
            ("file-b.bin", 4, CHUNK_SIZE * 2 + 1024),
        ],
        tight_limits,
        allow_rpc(),
        ticket_auth,
    )
    .await;

    let handle_a = f.open_read("file-a.bin").await;
    let internal_a = f.mount.inner.handle(&handle_a).unwrap();
    let reader_a = internal_a.test_reader().expect("read-only handle");

    // Park 3 distinct chunk fetches inside the remote server so 3/4 slots are in flight.
    let mut parked_tasks = Vec::new();
    for chunk in 2..5 {
        let off = (chunk * CHUNK_SIZE) as u64;
        parked_tasks.push(
            reader_a
                .read_at(
                    off,
                    off + 64,
                    Priority::Foreground,
                    CancellationToken::new(),
                )
                .unwrap(),
        );
    }
    for _ in 0..3 {
        tokio::time::timeout(DEADLINE, gated_rx.recv())
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(f.mount.inner.cache.snapshot().in_flight, 3);
    assert_eq!(
        f.mount.inner.cache.snapshot().resident_bytes,
        3 * READ_RESERVATION
    );

    // Cross-block read spanning chunk 0 and chunk 1 with only 1 READ_RESERVATION free
    // while the 3 parked tasks remain gated in flight.
    let offset = CHUNK_SIZE - 4096;
    let length = 16 * 1024;
    let reply_a = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle_a.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .expect("cross-block read deadlocked waiting for sibling ReadBuffer drop")
    .unwrap();
    assert_eq!(
        reply_a.data,
        &f.payload("file-a.bin")[offset..offset + length]
    );
    assert_eq!(
        f.mount.inner.cache.snapshot().resident_bytes,
        3 * READ_RESERVATION
    );

    // Part B: Release the 3 parked tasks and hold their returned ReadBuffers externally
    // (running_total == 0, 3/4 resident slots held, exactly 1 READ_RESERVATION free).
    // A cold cross-block read on file-b must still complete cleanly even if the scheduler
    // rejects the queued sibling with Busy when the first block hands off its ReadBuffer.
    gate_release.cancel();
    let mut held_buffers = Vec::new();
    for task in parked_tasks {
        held_buffers.push(
            tokio::time::timeout(DEADLINE, task.wait())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(f.mount.inner.cache.snapshot().in_flight, 0);
    assert_eq!(
        f.mount.inner.cache.snapshot().resident_bytes,
        3 * READ_RESERVATION
    );

    let handle_b = f.open_read("file-b.bin").await;
    let reply_b = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle_b.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .expect("cross-block read failed to recover under tight resident budget")
    .unwrap();
    assert_eq!(
        reply_b.data,
        &f.payload("file-b.bin")[offset..offset + length]
    );
    assert_eq!(
        f.mount.inner.cache.snapshot().resident_bytes,
        3 * READ_RESERVATION
    );

    // Part C: Hold the 4th READ_RESERVATION (0 free slots) and prove the cross-block
    // read fails cleanly with Capacity rather than looping or poisoning the mount.
    held_buffers.push(
        reader_a
            .read_at(0, 64, Priority::Foreground, CancellationToken::new())
            .unwrap()
            .wait()
            .await
            .unwrap(),
    );
    assert_eq!(
        f.mount.inner.cache.snapshot().resident_bytes,
        4 * READ_RESERVATION
    );
    let busy_err = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle_b.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(
            busy_err,
            wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        ),
        "expected Capacity when all 4 resident slots are held, got {busy_err:?}"
    );
    assert!(f.mount.inner.failure.borrow().is_none());

    drop(held_buffers);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);
    f.close_handle(&handle_a).await;
    f.close_handle(&handle_b).await;
    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_block_read_retries_sequentially_on_synchronous_busy_from_second_read_at() {
    let f = RemoteFixture::start(
        &[("sync-busy.bin", 5, CHUNK_SIZE * 2 + 4096)],
        CacheLimits::default(),
        allow_rpc(),
        allow_ticket(),
    )
    .await;
    let handle = f.open_read("sync-busy.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    // Empty [0, 0) ReadBuffers hold foreground admission slots without consuming
    // resident memory. Holding MAX_FOREGROUND_REQUESTS - 1 leaves exactly 1 slot so
    // the 2nd reader.read_at in a cross-block read synchronously returns CacheError::Busy.
    let mut held_slots = Vec::with_capacity(MAX_FOREGROUND_REQUESTS);
    for _ in 0..(MAX_FOREGROUND_REQUESTS - 1) {
        held_slots.push(
            reader
                .read_at(0, 0, Priority::Foreground, CancellationToken::new())
                .unwrap()
                .wait()
                .await
                .unwrap(),
        );
    }
    assert_eq!(
        f.mount.inner.cache.snapshot().requests,
        MAX_FOREGROUND_REQUESTS - 1
    );
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);

    let offset = CHUNK_SIZE - 8192;
    let length = 32 * 1024;
    let reply = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        reply.data,
        &f.payload("sync-busy.bin")[offset..offset + length]
    );
    assert_eq!(
        f.mount.inner.cache.snapshot().requests,
        MAX_FOREGROUND_REQUESTS - 1
    );

    // Exhaust the final slot (0 free): the 1st read_at fails synchronously with Busy
    // and must surface as Capacity without poisoning the mount.
    held_slots.push(
        reader
            .read_at(0, 0, Priority::Foreground, CancellationToken::new())
            .unwrap()
            .wait()
            .await
            .unwrap(),
    );
    let err = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: offset as u64,
            length: length as u32,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        ),
        "expected Capacity when 0 foreground slots remain, got {err:?}"
    );
    assert!(f.mount.inner.failure.borrow().is_none());

    drop(held_slots);
    assert_eq!(reader.active_requests(), 0);
    f.close_handle(&handle).await;
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_block_read_revocation_cancels_sibling_and_drains_cleanly() {
    let revoked = Arc::new(AtomicBool::new(false));
    let total_gets = Arc::new(AtomicUsize::new(0));
    let active_gets = Arc::new(AtomicUsize::new(0));
    let both_arrived = Arc::new(Barrier::new(2));
    let (sibling_aborted_tx, sibling_aborted_rx) = oneshot::channel();
    let sibling_aborted_tx = Arc::new(std::sync::Mutex::new(Some(sibling_aborted_tx)));
    let shutdown = CancellationToken::new();

    let rpc_auth: FileScopeAuthorizer = {
        let revoked = revoked.clone();
        Arc::new(move |_, _| {
            let revoked = revoked.clone();
            Box::pin(async move {
                if revoked.load(Ordering::Acquire) {
                    Err(ConnectError::permission_denied("revoked mid-flight"))
                } else {
                    Ok(None)
                }
            })
        })
    };

    let ticket_auth: TicketAuthorizer = {
        let revoked = revoked.clone();
        let total = total_gets.clone();
        let active = active_gets.clone();
        let both_arrived = both_arrived.clone();
        let sibling_aborted_tx = sibling_aborted_tx.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let revoked = revoked.clone();
            let total = total.clone();
            let active = active.clone();
            let both_arrived = both_arrived.clone();
            let sibling_aborted_tx = sibling_aborted_tx.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                let seq = total.fetch_add(1, Ordering::AcqRel);
                active.fetch_add(1, Ordering::AcqRel);
                if seq == 0 {
                    let on_drop = sibling_aborted_tx.lock().unwrap().take();
                    let _guard = ActiveGuard { active, on_drop };
                    tokio::select! {
                        _ = both_arrived.wait() => {}
                        _ = shutdown.cancelled() => return false,
                    }
                    // Park the first chunk until cancelled by sibling failure or shutdown.
                    shutdown.cancelled().await;
                    false
                } else if seq == 1 {
                    let _guard = ActiveGuard {
                        active,
                        on_drop: None,
                    };
                    tokio::select! {
                        _ = both_arrived.wait() => {}
                        _ = shutdown.cancelled() => return false,
                    }
                    revoked.store(true, Ordering::Release);
                    false
                } else {
                    let _guard = ActiveGuard {
                        active,
                        on_drop: None,
                    };
                    false
                }
            })
        })
    };

    let f = RemoteFixture::start(
        &[("revoked.bin", 6, CHUNK_SIZE * 2 + 4096)],
        CacheLimits::default(),
        rpc_auth,
        ticket_auth,
    )
    .await;
    let handle = f.open_read("revoked.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    let offset = CHUNK_SIZE - 4096;
    let length = 16 * 1024;
    let err = tokio::time::timeout(
        DEADLINE,
        f.mount.read(wire::ReadRequest {
            handle: handle.clone(),
            offset: offset as u64,
            length: length as u32,
        }),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        err,
        wire::MountError::new(
            wire::FailureCode::PermissionDenied,
            "remote file access denied"
        )
    );
    // Dropping the in-flight sibling ReadTask must cancel its server-side HTTP fetch.
    tokio::time::timeout(DEADLINE, sibling_aborted_rx)
        .await
        .expect("mid-flight error did not cancel sibling block's remote request")
        .unwrap();
    assert!(f.mount.inner.failure.borrow().is_none());

    // Close drains reader active operations to 0 cleanly.
    tokio::time::timeout(DEADLINE, f.close_handle(&handle))
        .await
        .unwrap();
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(f.mount.inner.cache.snapshot().pins, 0);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);

    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_cross_block_read_aborts_both_in_flight_blocks_and_drains_close() {
    let both_entered = Arc::new(Barrier::new(3));
    let active_gets = Arc::new(AtomicUsize::new(0));
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel();
    let shutdown = CancellationToken::new();

    let ticket_auth: TicketAuthorizer = {
        let both_entered = both_entered.clone();
        let active = active_gets.clone();
        let drop_tx = drop_tx.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let both_entered = both_entered.clone();
            let active = active.clone();
            let drop_tx = drop_tx.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                active.fetch_add(1, Ordering::AcqRel);
                let (tx, rx) = oneshot::channel();
                let drop_tx_forward = drop_tx.clone();
                tokio::spawn(async move {
                    let _ = rx.await;
                    let _ = drop_tx_forward.send(());
                });
                let _guard = ActiveGuard {
                    active,
                    on_drop: Some(tx),
                };
                tokio::select! {
                    _ = both_entered.wait() => {}
                    _ = shutdown.cancelled() => return false,
                }
                shutdown.cancelled().await;
                false
            })
        })
    };

    let f = RemoteFixture::start(
        &[("cancel-both.bin", 7, CHUNK_SIZE * 2 + 4096)],
        CacheLimits::default(),
        allow_rpc(),
        ticket_auth,
    )
    .await;
    let handle = f.open_read("cancel-both.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    let mut reading: Pin<Box<dyn Future<Output = _> + Send>> =
        Box::pin(f.mount.read(wire::ReadRequest {
            handle: handle.clone(),
            offset: (CHUNK_SIZE - 4096) as u64,
            length: (16 * 1024) as u32,
        }));
    assert!(futures::poll!(&mut reading).is_pending());

    // Wait until BOTH chunk 0 and chunk 1 are simultaneously active on the remote server.
    tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            res = &mut reading => panic!("stalled cross-block read resolved unexpectedly: {res:?}"),
            _ = both_entered.wait() => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(reader.active_requests(), 2);
    assert_eq!(f.mount.inner.cache.snapshot().in_flight, 2);
    assert_eq!(
        f.mount.inner.read_slots.available_permits(),
        MAX_READ_OPERATIONS - 1
    );

    // Drop the read future: both remote requests must cancel and all slots must release.
    drop(reading);
    for _ in 0..2 {
        tokio::time::timeout(DEADLINE, drop_rx.recv())
            .await
            .expect("cancelling cross-block read did not abort both remote chunk requests")
            .unwrap();
    }
    tokio::time::timeout(DEADLINE, async {
        while f.mount.inner.read_slots.available_permits() != MAX_READ_OPERATIONS
            || reader.active_requests() != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(f.mount.inner.failure.borrow().is_none());

    tokio::time::timeout(DEADLINE, f.close_handle(&handle))
        .await
        .unwrap();
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(f.mount.inner.cache.snapshot().pins, 0);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);

    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_handle_during_in_flight_cross_block_read_drains_both_blocks_nonfatally() {
    let both_entered = Arc::new(Barrier::new(3));
    let active_gets = Arc::new(AtomicUsize::new(0));
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel();
    let shutdown = CancellationToken::new();

    let ticket_auth: TicketAuthorizer = {
        let both_entered = both_entered.clone();
        let active = active_gets.clone();
        let drop_tx = drop_tx.clone();
        let shutdown = shutdown.clone();
        Arc::new(move |_, _| {
            let both_entered = both_entered.clone();
            let active = active.clone();
            let drop_tx = drop_tx.clone();
            let shutdown = shutdown.clone();
            Box::pin(async move {
                active.fetch_add(1, Ordering::AcqRel);
                let (tx, rx) = oneshot::channel();
                let drop_tx_forward = drop_tx.clone();
                tokio::spawn(async move {
                    let _ = rx.await;
                    let _ = drop_tx_forward.send(());
                });
                let _guard = ActiveGuard {
                    active,
                    on_drop: Some(tx),
                };
                tokio::select! {
                    _ = both_entered.wait() => {}
                    _ = shutdown.cancelled() => return false,
                }
                shutdown.cancelled().await;
                false
            })
        })
    };

    let f = RemoteFixture::start(
        &[("close-race.bin", 9, CHUNK_SIZE * 2 + 4096)],
        CacheLimits::default(),
        allow_rpc(),
        ticket_auth,
    )
    .await;
    let handle = f.open_read("close-race.bin").await;
    let internal = f.mount.inner.handle(&handle).unwrap();
    let reader = internal.test_reader().expect("read-only handle");

    let read_task = {
        let mount = f.mount.clone();
        let req = wire::ReadRequest {
            handle: handle.clone(),
            offset: (CHUNK_SIZE - 4096) as u64,
            length: (16 * 1024) as u32,
        };
        tokio::spawn(async move { mount.read(req).await })
    };

    tokio::time::timeout(DEADLINE, both_entered.wait())
        .await
        .unwrap();
    assert_eq!(reader.active_requests(), 2);

    // Racing handle close must cancel both in-flight cache blocks, drain to 0,
    // and never poison the mount.
    tokio::time::timeout(DEADLINE, f.close_handle(&handle))
        .await
        .unwrap();
    let read_err = tokio::time::timeout(DEADLINE, read_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(
            read_err,
            wire::MountError::Failure {
                code: wire::FailureCode::Closed | wire::FailureCode::Unavailable,
                ..
            }
        ),
        "expected nonfatal Closed/Unavailable during racing handle close, got {read_err:?}"
    );
    for _ in 0..2 {
        tokio::time::timeout(DEADLINE, drop_rx.recv())
            .await
            .expect("racing close did not cancel both remote chunk requests")
            .unwrap();
    }
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(f.mount.inner.cache.snapshot().pins, 0);
    assert_eq!(f.mount.inner.cache.snapshot().resident_bytes, 0);
    assert!(f.mount.inner.failure.borrow().is_none());

    shutdown.cancel();
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_block_and_eof_boundary_reads_preserve_bytes_and_telemetry() {
    use serde_json::Value;
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging};

    let size = CHUNK_SIZE * 2 + 137;
    let f = RemoteFixture::start(
        &[("boundaries.bin", 8, size)],
        CacheLimits::default(),
        allow_rpc(),
        allow_ticket(),
    )
    .await;
    let payload = f.payload("boundaries.bin").to_vec();

    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::mount_read=debug").unwrap();
    let dispatch = logging.dispatch();
    let guard = tracing::dispatcher::set_default(&dispatch);

    let handle = f.open_read("boundaries.bin").await;

    // 1. Aligned full single-block read (chunk 0).
    let r1 = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: 0,
            length: CHUNK_SIZE as u32,
        })
        .await
        .unwrap();
    assert_eq!(r1.data, &payload[0..CHUNK_SIZE]);

    // 2. Unaligned single-block read wholly inside chunk 1.
    let r2 = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: (CHUNK_SIZE + 1234) as u64,
            length: 4096,
        })
        .await
        .unwrap();
    assert_eq!(
        r2.data,
        &payload[CHUNK_SIZE + 1234..CHUNK_SIZE + 1234 + 4096]
    );

    // 3. Cross-block read straddling chunk 1 -> chunk 2 and truncated by EOF.
    let cross_eof_off = 2 * CHUNK_SIZE - 100;
    let r3 = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: cross_eof_off as u64,
            length: 4096,
        })
        .await
        .unwrap();
    assert_eq!(r3.data, &payload[cross_eof_off..size]);
    assert_eq!(r3.data.len(), 237);

    // 4. Single-block tail read truncated by EOF inside chunk 2.
    let tail_off = 2 * CHUNK_SIZE + 10;
    let r4 = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: tail_off as u64,
            length: 4096,
        })
        .await
        .unwrap();
    assert_eq!(r4.data, &payload[tail_off..size]);
    assert_eq!(r4.data.len(), 127);

    // 5. At-EOF, past-EOF, and zero-length reads all return empty slices with 0 block reads.
    for (offset, length) in [(size as u64, 64), (size as u64 + 1024, 64), (10, 0)] {
        let empty = f
            .mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset,
                length,
            })
            .await
            .unwrap();
        assert!(empty.data.is_empty());
    }

    f.close_handle(&handle).await;
    drop(guard);
    assert_eq!(logging.close().await.unwrap(), Counts::default());

    let output = std::fs::read_to_string(logs.path().join(ACTIVE_FILE)).unwrap();
    let records: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].clone())
        .collect();
    let block_count = |read_id: u64| {
        records
            .iter()
            .filter(|row| row["event"] == "mount.read.block" && row["read"] == read_id)
            .count()
    };
    assert_eq!(block_count(1), 1, "aligned single-block read");
    assert_eq!(block_count(2), 1, "unaligned single-block read");
    assert_eq!(block_count(3), 2, "cross-block EOF read");
    assert_eq!(block_count(4), 1, "single-block EOF tail read");
    assert_eq!(block_count(5), 0, "at-EOF empty read");
    assert_eq!(block_count(6), 0, "past-EOF empty read");
    assert_eq!(block_count(7), 0, "zero-length read");

    let released = records
        .iter()
        .find(|row| row["event"] == "mount.read.release")
        .unwrap();
    assert_eq!(released["reads"], 7);
    assert_eq!(released["bytes"], (CHUNK_SIZE + 4096 + 237 + 127) as u64);
    assert_eq!(released["active_at_close"], 0);
    assert_eq!(released["outcome"], "ok");

    f.finish().await;
}
