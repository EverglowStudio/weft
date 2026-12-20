use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;

#[cfg(target_os = "macos")]
mod swift;

type Gate = (oneshot::Sender<()>, oneshot::Receiver<Result<()>>);

#[derive(Default)]
struct Checkpoint(Mutex<Option<Gate>>);

impl Checkpoint {
    fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<Result<()>>) {
        let (entered, observed) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        assert!(lock(&self.0).replace((entered, resume)).is_none());
        (observed, release)
    }

    async fn reach(&self) -> Result<()> {
        let gate = lock(&self.0).take();
        if let Some((entered, resume)) = gate {
            entered.send(()).unwrap();
            resume.await.unwrap()?;
        }
        Ok(())
    }
}

// The host supplies immutable rows over real Connect. Cookie/verifier handling,
// partial replay, native retains and owned cleanup all run in MountBridge.
struct DirectoryFixture {
    info: MountInfo,
    rows: Vec<Snapshot>,
    leases: Mutex<BTreeMap<String, ItemRequest>>,
    release_ids: Mutex<Vec<String>>,
    retains: Mutex<BTreeMap<String, ItemRequest>>,
    changes: Mutex<LiveDirectoryChanges>,
    pages: AtomicUsize,
    filtered_prefix: bool,
    dot_cursors: Mutex<Vec<String>>,
    acquired: Checkpoint,
    reading: Checkpoint,
    releasing: Checkpoint,
}

impl DirectoryFixture {
    fn new() -> Arc<Self> {
        Self::with_count(601)
    }

    fn with_count(count: u64) -> Arc<Self> {
        let root = Snapshot {
            entry: Entry {
                occurrence_id: 2,
                file_id: 2,
                parent: 2,
                entry_id: None,
                canonical_item_id: uuid(),
                name: String::new(),
                kind: EntryKind::Directory,
                file: None,
                link_target: None,
                revision: 1,
                content_revision: None,
                present: true,
            },
            attributes: Attributes {
                mode: 0o755,
                uid: 501,
                gid: 20,
                flags: 0,
                size: 0,
                allocated_size: 0,
                link_count: 1,
                access_time_ns: 0,
                modify_time_ns: 0,
                change_time_ns: 0,
                birth_time_ns: 0,
                added_time_ns: 0,
                backup_time_ns: 0,
            },
            parent_file_id: 2,
            native_incarnation: 2,
            sequence: 1,
            retain_id: None,
        };
        let rows = (0..count)
            .map(|i| {
                let mut row = root.clone();
                row.entry.occurrence_id = i + 10;
                row.entry.file_id = i + 10;
                row.entry.canonical_item_id = uuid();
                row.entry.name = format!("item-{i:03}");
                row.native_incarnation = i + 10;
                row
            })
            .collect();
        Arc::new(Self {
            info: MountInfo {
                session: MountSession {
                    mount_id: uuid(),
                    session_id: uuid(),
                },
                root,
                volume_uuid: uuid(),
                volume_name: "directory-contract".into(),
                statistics: VolumeStatistics {
                    block_size: 4096,
                    total_bytes: 4096,
                    free_bytes: 4096,
                    available_bytes: 4096,
                    total_files: count + 1,
                    free_files: 0,
                },
            },
            rows,
            leases: Mutex::default(),
            release_ids: Mutex::default(),
            retains: Mutex::default(),
            changes: Mutex::default(),
            pages: AtomicUsize::new(0),
            filtered_prefix: false,
            dot_cursors: Mutex::default(),
            acquired: Checkpoint::default(),
            reading: Checkpoint::default(),
            releasing: Checkpoint::default(),
        })
    }

    fn target(&self) -> ItemRequest {
        ItemRequest {
            session: self.info.session.clone(),
            item: self.info.root.entry.identity(),
            native_incarnation: self.info.root.native_incarnation,
        }
    }

    fn pin_root(&self) -> Snapshot {
        let mut root = self.info.root.clone();
        let token = uuid();
        lock(&self.retains).insert(token.clone(), self.target());
        root.retain_id = Some(token);
        root
    }

    fn expected(&self) -> Vec<Snapshot> {
        let mut dot = self.info.root.clone();
        dot.entry.name = ".".into();
        let mut parent = self.info.root.clone();
        parent.entry.name = "..".into();
        let mut rows = vec![dot, parent];
        rows.extend(self.rows.clone());
        rows
    }
}

macro_rules! unsupported {
    ($name:ident, $request:ty, $response:ty) => {
        fn $name(&self, _: $request) -> MountFuture<'_, $response> {
            async {
                Err(MountError::new(
                    FailureCode::Unsupported,
                    "outside directory fixture",
                ))
            }
            .boxed()
        }
    };
}

impl MountService for DirectoryFixture {
    fn bootstrap(&self, request: BootstrapRequest) -> MountFuture<'_, MountInfo> {
        async move {
            assert_eq!(request.mount_id, self.info.session.mount_id);
            Ok(self.info.clone())
        }
        .boxed()
    }

    fn get_root(&self, mount_id: String) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(mount_id, self.info.session.mount_id);
            Ok(self.pin_root())
        }
        .boxed()
    }

    unsupported!(get, ItemRequest, Snapshot);
    unsupported!(lookup, LookupRequest, Snapshot);

    fn begin_directory(&self, request: BeginDirectoryRequest) -> MountFuture<'_, DirectoryLease> {
        async move {
            assert_eq!(request.target, self.target());
            lock(&self.leases).insert(request.lease_id.clone(), request.target);
            self.acquired.reach().await?;
            Ok(DirectoryLease {
                lease_id: request.lease_id,
                generation: "s6-immutable-generation".into(),
            })
        }
        .boxed()
    }

    fn end_directory(&self, request: EndDirectoryRequest) -> MountFuture<'_, ()> {
        async move {
            assert_eq!(request.session, self.info.session);
            lock(&self.release_ids).push(request.lease_id.clone());
            self.releasing.reach().await?;
            lock(&self.leases).remove(&request.lease_id);
            Ok(())
        }
        .boxed()
    }

    fn page(&self, request: PageRequest) -> MountFuture<'_, DirectoryPage> {
        async move {
            assert_eq!(
                lock(&self.leases).get(request.lease_id.as_ref().unwrap()),
                Some(&request.target)
            );
            self.pages.fetch_add(1, Ordering::SeqCst);
            self.reading.reach().await?;
            let dots = request.include_dots.then(|| {
                lock(&self.dot_cursors).push(request.through.clone());
                DirectoryDots {
                    current: self.info.root.clone(),
                    parent: self.info.root.clone(),
                }
            });
            const FILTERED: &str = "after-filtered-prefix";
            if self.filtered_prefix && request.through.is_empty() {
                return Ok(DirectoryPage {
                    dots,
                    entries: vec![],
                    through: FILTERED.into(),
                    has_more: true,
                });
            }
            // Only this host can translate the opaque cursor back to a row index.
            let start = if request.through.is_empty()
                || (self.filtered_prefix && request.through == FILTERED)
            {
                0
            } else {
                self.rows
                    .iter()
                    .position(|row| row.entry.canonical_item_id == request.through)
                    .ok_or_else(|| MountError::invalid("unknown fixture page cursor"))?
                    + 1
            };
            let end = (start + request.child_limit().unwrap() as usize).min(self.rows.len());
            let rows = &self.rows[start..end];
            Ok(DirectoryPage {
                entries: rows.to_vec(),
                through: rows
                    .last()
                    .map_or(request.through, |row| row.entry.canonical_item_id.clone()),
                has_more: end < self.rows.len(),
                dots,
            })
        }
        .boxed()
    }

    fn reclaim(&self, request: ReclaimRequest) -> MountFuture<'_, ()> {
        async move {
            assert_eq!(
                lock(&self.retains).remove(&request.retain_id),
                Some(request.target)
            );
            Ok(())
        }
        .boxed()
    }

    fn detach(&self, session: MountSession) -> MountFuture<'_, ()> {
        async move {
            assert_eq!(session, self.info.session);
            assert!(lock(&self.leases).is_empty());
            assert!(lock(&self.retains).is_empty());
            Ok(())
        }
        .boxed()
    }

    unsupported!(native_ready, MountSession, ());
    unsupported!(attach, AttachRequest, MountInfo);
    unsupported!(disconnect, MountSession, ());
    unsupported!(synchronize, MountSession, ());
    unsupported!(statistics, MountSession, VolumeStatistics);
    fn watch_live_directories(
        &self,
        request: WatchLiveDirectoriesRequest,
    ) -> MountFuture<'_, LiveDirectoryChanges> {
        async move {
            assert_eq!(request.session, self.info.session);
            Ok(lock(&self.changes).clone())
        }
        .boxed()
    }
    unsupported!(readlink, ItemRequest, String);
    unsupported!(set_attributes, SetAttributesRequest, Snapshot);
    unsupported!(get_xattr, XattrRequest, Vec<u8>);
    unsupported!(list_xattrs, ItemRequest, Vec<String>);
    unsupported!(set_xattr, SetXattrRequest, Snapshot);
    unsupported!(open, OpenRequest, OpenedHandle);
    unsupported!(read, ReadRequest, ReadResult);
    unsupported!(write, WriteRequest, WriteResult);
    unsupported!(truncate, TruncateRequest, Snapshot);
    unsupported!(flush, HandleRequest, Snapshot);
    unsupported!(close, HandleRequest, ());
    unsupported!(create, CreateRequest, MutationResult);
    unsupported!(rename, RenameRequest, MutationResult);
    unsupported!(remove, RemoveRequest, MutationResult);
    unsupported!(
        capture_callback,
        CaptureCallbackRequest,
        Option<CallbackTicket>
    );
    unsupported!(callback_ticket, CallbackTicketRequest, CallbackTicket);
    unsupported!(begin_callback, BeginCallbackRequest, CallbackDelivery);
    unsupported!(complete_callback, CompleteCallbackRequest, ());
}

struct Server {
    client: MountClient,
    address: std::net::SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn start(fixture: Arc<DirectoryFixture>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("http://{address}/");
        let expected = format!("Bearer {TOKEN}");
        let router = rpc::register(
            fixture,
            Arc::new(move |context| {
                if context
                    .header("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some(&expected)
                {
                    Ok(())
                } else {
                    Err(connectrpc::ConnectError::unauthenticated(
                        "missing mount credential",
                    ))
                }
            }),
            connectrpc::Router::new(),
        );
        let service = weft_core::rpc::configured_service(router);
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        let service = service.clone();
                        connections.spawn(async move {
                            let builder = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
                            let _ = builder.serve_connection(hyper_util::rt::TokioIo::new(stream), hyper_util::service::TowerToHyperService::new(service)).await;
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self {
            client: MountClient::authenticated_loopback(&url, TOKEN).unwrap(),
            address,
            stop,
            task,
        }
    }

    async fn close(self, bridge: &MountBridge, root: u64) {
        self.close_with_result(bridge, root, Ok(())).await;
    }

    async fn close_with_result(self, bridge: &MountBridge, root: u64, expected: Result<()>) {
        bridge.reclaim_item(root).await.unwrap();
        assert!(lock(&bridge.inner.state).evicted_pages.is_empty());
        assert_eq!(bridge.detach().await, expected);
        {
            let state = lock(&bridge.inner.state);
            assert!(state.detached);
            assert!(state.directory_callbacks.is_empty());
            assert!(state.enumerations.is_empty());
            assert!(state.items.is_empty());
            assert!(state.retains.is_empty());
            assert_eq!(
                (state.pending, state.read_pending, state.cleanup_pending),
                (0, 0, 0)
            );
        }
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }
}

#[tokio::test]
async fn live_watch_returns_all_and_only_the_changed_roots_native_aliases() {
    let fixture = DirectoryFixture::with_count(67);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let first_alias = 1_u64 << 62;
    let mut expected = [Vec::new(), Vec::new()];
    let mut retained = Vec::new();
    for (i, mut row) in fixture.rows.iter().cloned().enumerate() {
        let anchor = 10 + (i % 2) as u64;
        let occurrence = match i {
            0 | 1 => anchor,
            // A shared (non-live) occurrence also has the same low bits.
            66 => (1 << 61) | anchor,
            _ => first_alias | (((i / 2 - 1) as u64) << 37) | anchor,
        };
        row.entry.occurrence_id = occurrence;
        row.native_incarnation = occurrence;
        let token = uuid();
        lock(&fixture.retains).insert(
            token.clone(),
            ItemRequest {
                session: fixture.info.session.clone(),
                item: row.entry.identity(),
                native_incarnation: occurrence,
            },
        );
        row.retain_id = Some(token);
        bridge
            .inner
            .reserve_retain()
            .unwrap()
            .receive(&row)
            .unwrap();
        let native = bridge.retain_item(row).unwrap();
        retained.push(native);
        if i < 66 {
            expected[i % 2].push(native);
        }
    }
    // One Swift watch completion must include the root and all 32 aliases.
    // The next request immediately carries the returned revision.
    let mut after = 0;
    for (index, matches) in expected.iter().enumerate() {
        *lock(&fixture.changes) = LiveDirectoryChanges {
            revision: after + 1,
            roots: vec![10 + index as u64],
            first_alias,
        };
        let update = bridge.watch_live_directories(after).await.unwrap();
        assert_eq!(update.revision, after + 1);
        assert_eq!(update.native_ids.len(), 33);
        assert_eq!(&update.native_ids, matches);
        assert!(
            expected[1 - index]
                .iter()
                .all(|id| !update.native_ids.contains(id))
        );
        after = update.revision;
        assert!(
            bridge
                .watch_live_directories(after)
                .await
                .unwrap()
                .native_ids
                .is_empty()
        );
    }
    for native in retained {
        bridge.reclaim_item(native).await.unwrap();
    }
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn transient_directory_returns_free_every_slot_and_preserve_the_first_error() {
    let fixture = DirectoryFixture::with_count(1);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let failure = |i| MountError::new(FailureCode::Unavailable, format!("lease return {i}"));
    for i in 0..=MAX_DIRECTORY_LEASES {
        let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
        let page = bridge
            .enumerate_item(root, lease.clone(), 0, 0, false)
            .await
            .unwrap();
        check_page(&page, &fixture.rows, 0, 1);
        let (entered, release) = fixture.releasing.hold();
        let (result, ()) = tokio::join!(bridge.end_directory(lease.clone()), async {
            entered.await.unwrap();
            release.send(Err(failure(i))).unwrap();
        });
        assert_eq!(result, Err(failure(i)));
        assert_eq!(
            std::mem::take(&mut *lock(&fixture.release_ids)),
            [lease.clone(), lease]
        );
        assert!(lock(&fixture.leases).is_empty());
        assert!(lock(&bridge.inner.state).directory_callbacks.is_empty());
    }
    let next = bridge.begin_directory(root, 0, 0).await.unwrap();
    bridge.end_directory(next.clone()).await.unwrap();
    server
        .close_with_result(&bridge, root, Err(failure(0)))
        .await;
    assert_eq!(*lock(&fixture.release_ids), [next]);
}

#[tokio::test]
async fn unconfirmed_directory_returns_stay_owned_until_detach() {
    for (code, retry) in [
        (FailureCode::Unavailable, true),
        (FailureCode::DeadlineExceeded, true),
        (FailureCode::Io, false),
        (FailureCode::PermissionDenied, false),
    ] {
        let fixture = DirectoryFixture::with_count(1);
        let server = Server::start(fixture.clone()).await;
        let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
        let root = bridge
            .retain_item(bridge.root_item().await.unwrap())
            .unwrap();
        let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
        let page = bridge
            .enumerate_item(root, lease.clone(), 0, 0, false)
            .await
            .unwrap();
        check_page(&page, &fixture.rows, 0, 1);
        let first = MountError::new(code, "initial return failed");
        let (entered, release) = fixture.releasing.hold();
        let mut ending = std::pin::pin!(bridge.end_directory(lease.clone()));
        tokio::select! {
            result = &mut ending => panic!("end returned before release: {result:?}"),
            result = entered => result.unwrap(),
        }
        let replay = retry.then(|| fixture.releasing.hold());
        release.send(Err(first.clone())).unwrap();
        if let Some((entered, release)) = replay {
            tokio::select! {
                result = &mut ending => panic!("missing retry: {result:?}"),
                result = entered => result.unwrap(),
            }
            assert_eq!(
                lock(&bridge.inner.state).reply_failure.error(),
                Some(first.clone())
            );
            release
                .send(Err(MountError::new(
                    FailureCode::Unavailable,
                    "still unavailable",
                )))
                .unwrap();
        }
        assert_eq!(ending.await, Err(first.clone()));
        let attempts = if retry { 2 } else { 1 };
        assert_eq!(*lock(&fixture.release_ids), vec![lease.clone(); attempts]);
        assert!(lock(&fixture.leases).contains_key(&lease));
        assert!(
            lock(&bridge.inner.state)
                .directory_callbacks
                .contains_key(&lease)
        );
        server
            .close_with_result(&bridge, root, Err(first.clone()))
            .await;
        assert_eq!(bridge.detach().await, Err(first));
        assert_eq!(*lock(&fixture.release_ids), vec![lease; attempts + 1]);
        assert!(lock(&fixture.leases).is_empty());
    }
}

#[tokio::test]
async fn rejected_directory_resume_keeps_the_primary_error_after_release_replay() {
    let fixture = DirectoryFixture::with_count(1);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let cleanup = MountError::new(FailureCode::Unavailable, "lost lease return");
    let (entered, release) = fixture.releasing.hold();
    let (result, lease) = tokio::join!(bridge.begin_directory(root, 1, 1), async {
        entered.await.unwrap();
        let lease = lock(&fixture.leases).keys().next().unwrap().clone();
        release.send(Err(cleanup.clone())).unwrap();
        lease
    });
    let MountError::Failure { code, message, .. } = result.unwrap_err();
    assert_eq!(code, FailureCode::InvalidDirectoryCookie);
    assert!(message.contains("bridge cleanup: Unavailable: lost lease return"));
    assert_eq!(*lock(&fixture.release_ids), [lease.clone(), lease]);
    assert!(lock(&fixture.leases).is_empty());
    assert!(lock(&bridge.inner.state).directory_callbacks.is_empty());
    server.close_with_result(&bridge, root, Err(cleanup)).await;
}

#[tokio::test]
async fn dropped_observers_leave_exact_lease_ownership_with_rust() {
    let fixture = DirectoryFixture::new();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::connect(
        format!(
            "weftfs://{}/?mount={}&token={TOKEN}",
            server.address, fixture.info.session.mount_id
        ),
        "weftfs".into(),
        ExtensionProcess {
            pid: std::process::id(),
            start_identity: "1:0".into(),
            launch_nonce: uuid(),
        },
    )
    .await
    .unwrap();
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let held = bridge.begin_directory(root, 0, 0).await.unwrap();
    let (entered, release) = fixture.releasing.hold();
    let mut ending = Box::pin(bridge.end_directory(held.clone()));
    tokio::select! {
        result = &mut ending => panic!("end returned before release: {result:?}"),
        result = entered => result.unwrap(),
    }
    drop(ending);
    assert!(lock(&fixture.leases).contains_key(&held));
    release.send(Ok(())).unwrap();
    bridge.inner.drained().await;
    assert!(lock(&fixture.leases).is_empty());
    assert!(lock(&bridge.inner.state).directory_callbacks.is_empty());

    // A Rust observer can disappear entirely. The reserved UUID remains
    // attributable until detach, even when the response has yet to arrive.
    let (entered, release) = fixture.acquired.hold();
    let mut beginning = Box::pin(bridge.begin_directory(root, 0, 0));
    tokio::select! {
        result = &mut beginning => panic!("begin returned before delivery: {result:?}"),
        result = entered => result.unwrap(),
    }
    drop(beginning);
    let id = lock(&fixture.leases).keys().next().unwrap().clone();
    assert!(
        lock(&bridge.inner.state)
            .directory_callbacks
            .contains_key(&id)
    );
    release.send(Ok(())).unwrap();
    server.close(&bridge, root).await;
    assert!(lock(&fixture.leases).is_empty());
}

#[tokio::test]
async fn a_remote_page_cannot_forge_a_bridge_diagnostic_or_publish_private_text() {
    let fixture = DirectoryFixture::new();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    for (code, site, text) in [
        (
            FailureCode::Stale,
            ResourceSite::DirectoryPage,
            "directory page parent mismatch",
        ),
        (
            FailureCode::Capacity,
            ResourceSite::DirectoryPage,
            "resource bridge_pending 123 456",
        ),
        (
            FailureCode::InvalidDirectoryCookie,
            ResourceSite::HostCookie,
            "private page cursor",
        ),
    ] {
        let (entered, release) = fixture.reading.hold();
        let read = bridge.enumerate_item(root, lease.clone(), 0, 0, true);
        let (result, ()) = tokio::join!(read, async {
            entered.await.unwrap();
            release
                .send(Err(MountError::new(code.clone(), text)))
                .unwrap();
        });
        let MountError::Failure {
            code: actual,
            message,
            resource,
        } = result.unwrap_err();
        assert_eq!(actual, code);
        assert_eq!(resource, Some(ResourceDiagnostic::at(site)));
        assert!(!message.contains(text));
    }
    bridge.end_directory(lease).await.unwrap();
    server.close(&bridge, root).await;
}

fn check_page(page: &NativeDirectoryPage, expected: &[Snapshot], start: usize, len: usize) {
    assert_eq!(page.entries.len(), len);
    assert_ne!(page.verifier, 0);
    assert_eq!(page.has_more, start + len < expected.len());
    for (index, entry) in page.entries.iter().enumerate() {
        assert_eq!(entry.snapshot, expected[start + index]);
        assert_eq!(entry.next_cookie, (start + index + 1) as u64);
    }
}

#[tokio::test]
async fn s6_601_single_enumeration_replays_and_drains() {
    let fixture = DirectoryFixture::new();
    let expected = fixture.expected();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, lease.clone(), 0, 0, true)
        .await
        .unwrap();
    check_page(&first, &expected, 0, 128); // Two dots and 126 real rows.
    let verifier = first.verifier;
    let partial = bridge
        .enumerate_item(root, lease.clone(), 3, verifier, true)
        .await
        .unwrap();
    assert_eq!(partial.entries, first.entries[3..]);
    assert_eq!(partial.verifier, verifier);
    assert!(partial.has_more);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 1);
    let mut accepted = first.entries[..3].to_vec();
    accepted.extend(partial.entries);
    for (cookie, len) in [(128, 128), (256, 128), (384, 128), (512, 91)] {
        let page = bridge
            .enumerate_item(root, lease.clone(), cookie, verifier, true)
            .await
            .unwrap();
        check_page(&page, &expected, cookie as usize, len);
        assert_eq!(page.verifier, verifier);
        accepted.extend(page.entries);
    }
    assert_eq!(
        accepted
            .iter()
            .map(|row| row.snapshot.clone())
            .collect::<Vec<_>>(),
        expected
    );
    let eof = bridge
        .enumerate_item(root, lease.clone(), 603, verifier, true)
        .await
        .unwrap();
    check_page(&eof, &expected, 603, 0);
    assert_eq!(eof.verifier, verifier);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 5);
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "only the native root is retained"
    );
    bridge.end_directory(lease).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn s6_601_interleaved_enumerations_keep_independent_verifiers() {
    let fixture = DirectoryFixture::new();
    let expected = fixture.expected();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let a_lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let a_first = bridge
        .enumerate_item(root, a_lease.clone(), 0, 0, true)
        .await
        .unwrap();
    check_page(&a_first, &expected, 0, 128);
    assert_eq!(a_first.entries.len() - 2, 126);
    let a_verifier = a_first.verifier;
    let a_second = bridge
        .enumerate_item(root, a_lease.clone(), 128, a_verifier, true)
        .await
        .unwrap();
    check_page(&a_second, &expected, 128, 128);
    assert_eq!(a_second.verifier, a_verifier);
    assert_eq!(a_second.entries.last().unwrap().next_cookie, 256);
    let a_partial = bridge
        .enumerate_item(root, a_lease.clone(), 135, a_verifier, true)
        .await
        .unwrap();
    assert_eq!(a_partial.entries, a_second.entries[7..]);
    assert_eq!(a_partial.verifier, a_verifier);
    assert!(a_partial.has_more);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 2);
    let mut a_rows = a_first.entries;
    a_rows.extend_from_slice(&a_second.entries[..7]);
    a_rows.extend(a_partial.entries);
    assert_eq!(a_rows.len() - 2, 254);

    // B starts on the same native directory while A still owns its callback.
    // Reproduce verifier invalidation without timing-dependent sleeps.
    let b_lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    assert_ne!(a_lease, b_lease);
    assert_eq!(lock(&fixture.leases).len(), 2);
    let b_first = bridge
        .enumerate_item(root, b_lease.clone(), 0, 0, true)
        .await
        .unwrap();
    check_page(&b_first, &expected, 0, 128);
    let b_verifier = b_first.verifier;
    assert_ne!(b_verifier, a_verifier);
    let mut b_rows = b_first.entries;

    let a_third = bridge
        .enumerate_item(root, a_lease.clone(), 256, a_verifier, true)
        .await
        .expect("B starting must preserve A's verifier at cookie 256");
    check_page(&a_third, &expected, 256, 128);
    assert_eq!(a_third.verifier, a_verifier);
    a_rows.extend(a_third.entries);
    let b_second = bridge
        .enumerate_item(root, b_lease.clone(), 128, b_verifier, true)
        .await
        .expect("A advancing must preserve B's verifier");
    check_page(&b_second, &expected, 128, 128);
    assert_eq!(b_second.verifier, b_verifier);
    b_rows.extend(b_second.entries);

    for (cookie, len) in [(384, 128), (512, 91)] {
        let page = bridge
            .enumerate_item(root, a_lease.clone(), cookie, a_verifier, true)
            .await
            .unwrap();
        check_page(&page, &expected, cookie as usize, len);
        assert_eq!(page.verifier, a_verifier);
        a_rows.extend(page.entries);
    }
    assert_eq!(
        a_rows
            .into_iter()
            .map(|row| row.snapshot)
            .collect::<Vec<_>>(),
        expected
    );
    bridge.end_directory(a_lease).await.unwrap();
    assert_eq!(lock(&fixture.leases).len(), 1);
    assert!(lock(&fixture.leases).contains_key(&b_lease));
    for (cookie, len) in [(256, 128), (384, 128), (512, 91)] {
        let page = bridge
            .enumerate_item(root, b_lease.clone(), cookie, b_verifier, true)
            .await
            .unwrap();
        check_page(&page, &expected, cookie as usize, len);
        assert_eq!(page.verifier, b_verifier);
        b_rows.extend(page.entries);
    }
    assert_eq!(
        b_rows
            .into_iter()
            .map(|row| row.snapshot)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 10);
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "only the native root is retained"
    );
    bridge.end_directory(b_lease).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn s6_601_callback_replays_earlier_pages_without_rpc() {
    let fixture = DirectoryFixture::new();
    let expected = fixture.expected();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let first_lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, first_lease.clone(), 0, 0, true)
        .await
        .unwrap();
    check_page(&first, &expected, 0, 128); // Two dots and 126 real rows.
    let verifier = first.verifier;
    let second = bridge
        .enumerate_item(root, first_lease.clone(), 128, verifier, true)
        .await
        .unwrap();
    check_page(&second, &expected, 128, 128);
    assert_eq!(second.verifier, verifier);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 2);
    bridge.end_directory(first_lease.clone()).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());

    // Real FSKit resumed at cookie 114 after the bridge had read page two.
    // A callback boundary must preserve the kernel's opaque resume position.
    let resumed = bridge.begin_directory(root, 114, verifier).await.unwrap();
    assert_ne!(resumed, first_lease);
    let suffix = bridge
        .enumerate_item(root, resumed.clone(), 114, verifier, true)
        .await
        .expect("a new callback may resume inside the preceding page");
    check_page(&suffix, &expected, 114, 14);
    assert_eq!(suffix.entries, first.entries[114..]);
    assert_eq!(suffix.verifier, verifier);
    let cached_second = bridge
        .enumerate_item(root, resumed.clone(), 128, verifier, true)
        .await
        .unwrap();
    assert_eq!(cached_second, second);
    assert_eq!(
        fixture.pages.load(Ordering::SeqCst),
        2,
        "page boundary replay must not fetch again"
    );
    for cookie in [256, 384] {
        let page = bridge
            .enumerate_item(root, resumed.clone(), cookie, verifier, true)
            .await
            .unwrap();
        check_page(&page, &expected, cookie as usize, 128);
        assert_eq!(page.verifier, verifier);
    }
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 4);
    bridge.end_directory(resumed).await.unwrap();

    // Retaining only the latest two pages would still lose this valid replay.
    let resumed = bridge.begin_directory(root, 114, verifier).await.unwrap();
    let earlier = bridge
        .enumerate_item(root, resumed.clone(), 114, verifier, true)
        .await
        .unwrap();
    assert_eq!(earlier, suffix);
    let cached_second = bridge
        .enumerate_item(root, resumed.clone(), 128, verifier, true)
        .await
        .unwrap();
    assert_eq!(cached_second, second);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 4);
    let last = bridge
        .enumerate_item(root, resumed.clone(), 512, verifier, true)
        .await
        .unwrap();
    check_page(&last, &expected, 512, 91);
    assert_eq!(last.verifier, verifier);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 5);
    bridge.end_directory(resumed).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "only the native root is retained"
    );
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn s6_601_global_page_budget_refetches_evicted_pages_from_saved_cursors() {
    let mut fixture = DirectoryFixture::new();
    Arc::get_mut(&mut fixture).unwrap().filtered_prefix = true;
    let expected = fixture.expected();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let page_reads = || fixture.pages.load(Ordering::SeqCst);
    let read_prefix = async |page_count: usize| {
        let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
        let mut verifier = 0;
        for &cookie in &[0, 128, 256, 384, 512][..page_count] {
            let page = bridge
                .enumerate_item(root, lease.clone(), cookie, verifier, true)
                .await
                .unwrap();
            let start = cookie as usize;
            check_page(&page, &expected, start, 128.min(expected.len() - start));
            if cookie == 0 {
                verifier = page.verifier;
            }
            assert_eq!(page.verifier, verifier);
        }
        bridge.end_directory(lease).await.unwrap();
        verifier
    };

    let original = read_prefix(5).await;
    // Twelve complete streams and four pages of another displace all five
    // original payloads from the shared 64-page cache, one callback at a time.
    for _ in 0..12 {
        read_prefix(5).await;
    }
    let partial = read_prefix(4).await;
    assert_ne!(partial, original);
    // Each of the fourteen streams skipped one empty wire page on first read.
    assert_eq!(page_reads(), 83);
    assert_eq!(*lock(&fixture.dot_cursors), vec![String::new(); 14]);
    assert_eq!(lock(&bridge.inner.state).enumerations.len(), 64);
    assert!(lock(&fixture.leases).is_empty());

    // 513 exists in the directory, but this stream has only issued through 512.
    let invalid = [(513, partial), (271, u64::MAX)];
    for (cookie, verifier) in invalid {
        assert!(matches!(
            bridge.begin_directory(root, cookie, verifier).await,
            Err(MountError::Failure {
                code: FailureCode::InvalidDirectoryCookie,
                ..
            })
        ));
        assert!(
            lock(&fixture.leases).is_empty(),
            "failed admission leaked a lease"
        );
    }
    assert_eq!(page_reads(), 83);

    let lease = bridge.begin_directory(root, 271, original).await.unwrap();
    for (cookie, verifier) in invalid {
        assert!(matches!(
            bridge
                .enumerate_item(root, lease.clone(), cookie, verifier, true)
                .await,
            Err(MountError::Failure {
                code: FailureCode::InvalidDirectoryCookie,
                ..
            })
        ));
    }
    let replay = async |cookie, dots| {
        let page = bridge
            .enumerate_item(root, lease.clone(), cookie, original, dots)
            .await
            .unwrap();
        assert_eq!(page.verifier, original);
        page
    };

    // Even the final payload is cold: EOF must be known without reading it.
    check_page(&replay(603, true).await, &expected, 603, 0);
    assert_eq!(page_reads(), 83);

    // With two dots, the third page starts at real row 254, and cookie 271
    // resumes 15 entries into it. Only that page should be fetched again.
    let suffix = replay(271, true).await;
    check_page(&suffix, &expected, 271, 113);
    assert_eq!(page_reads(), 84);
    assert_eq!(replay(271, true).await, suffix);
    check_page(&replay(256, true).await, &expected, 256, 128);
    assert_eq!(page_reads(), 84, "the whole refetched page is cached");
    bridge.end_directory(lease).await.unwrap();

    // A later callback omits dots; replay still owes the original '..' at 1.
    let lease = bridge.begin_directory(root, 1, original).await.unwrap();
    let dots = bridge
        .enumerate_item(root, lease.clone(), 1, original, false)
        .await
        .unwrap();
    check_page(&dots, &expected, 1, 127);
    assert_eq!(dots.verifier, original);
    assert_eq!(page_reads(), 85);
    assert_eq!(
        lock(&fixture.dot_cursors).last().unwrap(),
        "after-filtered-prefix"
    );
    bridge.end_directory(lease).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "only the native root is retained"
    );
    server.close(&bridge, root).await;
}

// Pure bridge checks. The client is lazy: no socket, listener or FSKit process.
pub(super) fn pressure_bridge() -> (Arc<MountBridge>, Snapshot) {
    let fixture = DirectoryFixture::new();
    let row = fixture.rows[0].clone();
    (
        MountBridge::new(
            MountClient::authenticated_loopback("http://127.0.0.1:9", TOKEN).unwrap(),
            fixture.info.clone(),
        ),
        row,
    )
}

#[tokio::test]
async fn resource_pressure_with_unreclaimed_native_owners() {
    let (bridge, mut row) = pressure_bridge();
    row.entry.kind = EntryKind::File;
    let mut first = None;
    for i in 0..5_077 {
        row.entry.file_id = i + 10;
        row.entry.occurrence_id = i + 10;
        row.native_incarnation = i + 10;
        row.sequence = i + 1;
        row.retain_id = Some(uuid());
        bridge
            .inner
            .reserve_retain()
            .unwrap()
            .receive(&row)
            .unwrap();
        let native_id = bridge.retain_item(row.clone()).unwrap();
        if i == 0 {
            first = Some((native_id, row.clone()));
        }
    }
    let (old_id, mut old) = first.unwrap();
    old.retain_id = None;
    let mut replacement = old.clone();
    replacement.native_incarnation += 10_000;
    replacement.sequence += 10_000;
    replacement.attributes.size = 99;
    replacement.retain_id = Some(uuid());
    let new_id = bridge.retain_item(replacement.clone()).unwrap();
    assert_ne!(old_id, new_id);
    assert_eq!(
        bridge
            .select_snapshot(old_id, old.clone())
            .unwrap()
            .attributes,
        old.attributes
    );
    assert!(bridge.select_snapshot(old_id, replacement).is_err());
    assert_eq!(lock(&bridge.inner.state).items.len(), 5_078);

    // Delayed delivery still has a real bound. Distinguish outstanding RPCs
    // from DTOs already received but not yet delivered or reclaimed.
    let reserved: Vec<_> = (0..MAX_METADATA_OPERATIONS)
        .map(|_| bridge.inner.reserve_retain().unwrap())
        .collect();
    let assert_full = |reserved| {
        let MountError::Failure { code, resource, .. } =
            bridge.inner.reserve_retain().err().unwrap();
        assert_eq!(code, FailureCode::Capacity);
        assert_eq!(
            resource,
            Some(ResourceDiagnostic {
                site: ResourceSite::BridgeRetainReserve,
                used: MAX_METADATA_OPERATIONS as u64,
                limit: MAX_METADATA_OPERATIONS as u64,
                reserved,
            })
        );
    };
    assert_full(MAX_METADATA_OPERATIONS as u64);
    let mut delivered = None;
    for slot in reserved {
        row.retain_id = Some(uuid());
        slot.receive(&row).unwrap();
        delivered = Some(row.clone());
    }
    assert_full(0);
    let delivered = delivered.unwrap();
    bridge.retain_item(delivered.clone()).unwrap(); // surplus alias, still charged until Reclaim ACK
    let state = lock(&bridge.inner.state);
    assert_eq!(state.releases.len(), 1);
    assert!(
        state
            .releases
            .contains(delivered.retain_id.as_ref().unwrap())
    );
    assert_eq!(state.unadopted, MAX_METADATA_OPERATIONS);
}

#[tokio::test]
async fn resource_pressure_replays_older_directory_row_after_unrelated_watermarks() {
    let (bridge, mut pending) = pressure_bridge();
    pending.sequence = 1;
    pending.retain_id = None;
    let mut held = pending.clone();
    held.entry.file_id += 1;
    held.native_incarnation += 1;
    held.entry.occurrence_id += 1;
    held.retain_id = Some(uuid());
    let held_id = bridge.retain_item(held.clone()).unwrap();
    let mut latest = held.clone();
    latest.sequence += 1;
    latest.attributes.size += 1;
    bridge.select_snapshot(held_id, latest.clone()).unwrap();
    for i in 0..5_077 {
        let mut other = pending.clone();
        other.entry.file_id = i + 20;
        other.entry.occurrence_id = i + 20;
        other.native_incarnation = i + 20;
        other.sequence = i + 3;
        bridge.select_snapshot(0, other).unwrap();
    }
    assert_eq!(bridge.select_snapshot(0, pending.clone()).unwrap(), pending);
    assert_eq!(
        bridge.select_snapshot(held_id, held).unwrap().attributes,
        latest.attributes
    );
    let state = lock(&bridge.inner.state);
    assert_eq!(state.idle_high.len(), 4096);
    assert_eq!(state.high.len(), state.idle_high.len() + 1);
}

// Attribute mode belongs to the native caller; issued cookies retain their
// original dot layout. This exercises the actual bridge over the Page protocol.
async fn mixed_attribute_mode_replay(initial_dots: bool) {
    let fixture = DirectoryFixture::new();
    let expected = if initial_dots {
        fixture.expected()
    } else {
        fixture.rows.clone()
    };
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, lease.clone(), 0, 0, initial_dots)
        .await
        .unwrap();
    check_page(&first, &expected, 0, 128);
    let verifier = first.verifier;

    // Change mode in the same callback at a partial cookie. A names-first
    // stream still owes '..' at cookie 1; a typed-first stream owes child 1.
    // The Swift typed packer alone skips any dots without renumbering rows.
    let hot = bridge
        .enumerate_item(root, lease.clone(), 1, verifier, !initial_dots)
        .await
        .unwrap();
    assert_eq!(hot.entries, first.entries[1..]);
    check_page(&hot, &expected, 1, 127);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 1);
    let second = bridge
        .enumerate_item(root, lease.clone(), 128, verifier, !initial_dots)
        .await
        .unwrap();
    check_page(&second, &expected, 128, 128);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 2);
    bridge.end_directory(lease).await.unwrap();

    // New initial traversals evict both payloads but leave their immutable
    // checkpoints. They do not alter the original stream's cookies or dots.
    for _ in 0..64 {
        let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
        let fresh = bridge
            .enumerate_item(root, lease.clone(), 0, 0, !initial_dots)
            .await
            .unwrap();
        assert_ne!(fresh.verifier, verifier);
        bridge.end_directory(lease).await.unwrap();
    }
    assert!(
        !lock(&bridge.inner.state)
            .enumerations
            .iter()
            .any(|page| page.checkpoint.verifier == verifier)
    );
    let before = fixture.pages.load(Ordering::SeqCst);
    let lease = bridge.begin_directory(root, 1, verifier).await.unwrap();
    let cold = bridge
        .enumerate_item(root, lease.clone(), 1, verifier, !initial_dots)
        .await
        .unwrap();
    assert_eq!(cold, hot);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), before + 1);
    assert_eq!(
        bridge
            .enumerate_item(root, lease.clone(), 1, verifier, initial_dots)
            .await
            .unwrap(),
        cold,
    );
    assert_eq!(fixture.pages.load(Ordering::SeqCst), before + 1);
    let cold_second = bridge
        .enumerate_item(root, lease.clone(), 128, verifier, !initial_dots)
        .await
        .unwrap();
    assert_eq!(cold_second, second);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), before + 2);

    // Neither direction inserts or removes two cookie positions at a boundary.
    for cookie in [256, 384, 512] {
        let page = bridge
            .enumerate_item(root, lease.clone(), cookie, verifier, !initial_dots)
            .await
            .unwrap();
        check_page(
            &page,
            &expected,
            cookie as usize,
            (expected.len() - cookie as usize).min(128),
        );
    }
    let reads = fixture.pages.load(Ordering::SeqCst);
    let eof = bridge
        .enumerate_item(
            root,
            lease.clone(),
            expected.len() as u64,
            verifier,
            initial_dots,
        )
        .await
        .unwrap();
    check_page(&eof, &expected, expected.len(), 0);
    assert_eq!(
        fixture.pages.load(Ordering::SeqCst),
        reads,
        "known EOF does not fetch"
    );
    bridge.end_directory(lease).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "mode switches acquire no FSItem"
    );
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn names_to_typed_cookie_keeps_dot_offsets_in_hot_and_cold_replay() {
    mixed_attribute_mode_replay(true).await;
}

#[tokio::test]
async fn typed_to_names_cookie_never_inserts_dots_in_hot_and_cold_replay() {
    mixed_attribute_mode_replay(false).await;
}

// The recorded syscall counts are synthetic acceptance budgets here, not a
// claim about FSKit's actual callback sizes or byte packing. Exercise the real
// bridge/protocol when a consumer resumes behind an already prefetched page.
async fn typed_budget_replay(budgets: &[usize], resume: usize) {
    let mut fixture = DirectoryFixture::with_count(616);
    for (index, row) in Arc::get_mut(&mut fixture)
        .unwrap()
        .rows
        .iter_mut()
        .enumerate()
    {
        row.sequence = index as u64 + 2;
        row.attributes.modify_time_ns = (index as i64 + 1) * 1_000_000_000;
        if index >= 63 {
            let size = index as u64 * 64;
            row.entry.kind = EntryKind::File;
            row.entry.file = Some(ItemFile {
                hash: "a".repeat(64),
                size,
                media_type: "application/octet-stream".into(),
            });
            row.entry.content_revision = Some(1);
            row.attributes.mode = 0o644;
            row.attributes.size = size;
            row.attributes.allocated_size = size;
        }
    }
    let expected = fixture.rows.clone();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();

    let pack = async |cookie: u64, verifier: u64, budget: usize| {
        let lease = bridge
            .begin_directory(root, cookie, verifier)
            .await
            .unwrap();
        let mut next = cookie;
        let mut current = verifier;
        let mut accepted = Vec::new();
        'callback: loop {
            let page = bridge
                .enumerate_item(root, lease.clone(), next, current, false)
                .await
                .unwrap();
            let end = ((next as usize / 128 + 1) * 128).min(expected.len());
            check_page(&page, &expected, next as usize, end - next as usize);
            if current != 0 {
                assert_eq!(page.verifier, current);
            }
            current = page.verifier;
            for entry in page.entries {
                // Swift selects attributes before packEntry, including the
                // candidate rejected by a full packer. It creates no FSItem.
                assert_eq!(
                    bridge.select_snapshot(0, entry.snapshot.clone()).unwrap(),
                    entry.snapshot
                );
                if accepted.len() == budget {
                    assert_eq!(entry.snapshot, expected[next as usize]);
                    assert_eq!(entry.next_cookie, next + 1);
                    break 'callback;
                }
                next = entry.next_cookie;
                accepted.push(entry);
            }
            if !page.has_more {
                break;
            }
        }
        assert_eq!(next, cookie + accepted.len() as u64);
        bridge.end_directory(lease).await.unwrap();
        assert!(lock(&fixture.leases).is_empty());
        (accepted, current)
    };

    let mut accepted = Vec::new();
    let mut verifier = 0;
    for &budget in budgets {
        let (batch, current) = pack(accepted.len() as u64, verifier, budget).await;
        assert_eq!(batch.len(), budget);
        accepted.extend(batch);
        verifier = current;
    }
    assert_eq!(accepted.len(), resume);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), resume / 128 + 1);

    let boundary = (resume / 128 + 1) * 128;
    let lease = bridge
        .begin_directory(root, resume as u64, verifier)
        .await
        .unwrap();
    let suffix = bridge
        .enumerate_item(root, lease.clone(), resume as u64, verifier, false)
        .await
        .unwrap();
    check_page(&suffix, &expected, resume, boundary - resume);
    let prefetched = bridge
        .enumerate_item(root, lease.clone(), boundary as u64, verifier, false)
        .await
        .unwrap();
    check_page(
        &prefetched,
        &expected,
        boundary,
        (expected.len() - boundary).min(128),
    );
    for entry in &prefetched.entries {
        assert_eq!(
            bridge.select_snapshot(0, entry.snapshot.clone()).unwrap(),
            entry.snapshot
        );
    }
    bridge.end_directory(lease).await.unwrap();
    let reads = fixture.pages.load(Ordering::SeqCst);

    // Reject the very first replayed row, end that callback, then cross the
    // boundary in another callback. Neither refusal nor prefetch consumes it.
    let (empty, current) = pack(resume as u64, verifier, 0).await;
    assert!(empty.is_empty());
    assert_eq!(current, verifier);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), reads);
    let budget = *budgets.last().unwrap();
    let (batch, current) = pack(resume as u64, verifier, budget).await;
    assert_eq!(current, verifier);
    assert_eq!(&batch[..boundary - resume], suffix.entries.as_slice());
    assert_eq!(
        &batch[boundary - resume..],
        &prefetched.entries[..budget - (boundary - resume)]
    );
    assert_eq!(fixture.pages.load(Ordering::SeqCst), reads);
    accepted.extend(batch);
    while accepted.len() < expected.len() {
        let (batch, current) = pack(accepted.len() as u64, verifier, budget).await;
        assert_eq!(current, verifier);
        assert!(!batch.is_empty());
        accepted.extend(batch);
    }
    let (eof, current) = pack(accepted.len() as u64, verifier, budget).await;
    assert!(eof.is_empty());
    assert_eq!(current, verifier);
    for (index, entry) in accepted.iter().enumerate() {
        assert_eq!(entry.snapshot, expected[index]);
        assert_eq!(entry.next_cookie, index as u64 + 1);
    }
    assert_eq!(accepted.len(), expected.len());
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 5);
    assert!(lock(&fixture.dot_cursors).is_empty());
    assert_eq!(lock(&fixture.retains).len(), 1);
    {
        let state = lock(&bridge.inner.state);
        assert_eq!((state.items.len(), state.retains.len()), (1, 1));
        assert_eq!((state.retain_reservations, state.unadopted), (0, 0));
        assert!(state.releases.is_empty());
    }
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn typed_budget_replay_8k_383_after_prefetch() {
    typed_budget_replay(
        &[28, 28, 28, 28, 27, 28, 27, 26, 27, 27, 28, 27, 26, 28],
        383,
    )
    .await;
}

#[tokio::test]
async fn typed_budget_replay_16k_503_after_prefetch() {
    typed_budget_replay(&[56, 57, 56, 54, 55, 56, 55, 57, 57], 503).await;
}
