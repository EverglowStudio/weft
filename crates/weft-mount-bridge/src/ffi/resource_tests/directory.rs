use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;

// The host supplies immutable rows over real Connect. Cookie/verifier handling,
// partial replay, native retains and owned cleanup all run in MountBridge.
struct DirectoryFixture {
    info: MountInfo,
    rows: Vec<Snapshot>,
    leases: Mutex<BTreeMap<String, ItemRequest>>,
    retains: Mutex<BTreeMap<String, ItemRequest>>,
    pages: AtomicUsize,
}

impl DirectoryFixture {
    fn new() -> Arc<Self> {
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
        let rows = (0..601)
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
                    total_files: 602,
                    free_files: 0,
                },
            },
            rows,
            leases: Mutex::default(),
            retains: Mutex::default(),
            pages: AtomicUsize::new(0),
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
    fn get_root(&self, mount_id: String) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(mount_id, self.info.session.mount_id);
            Ok(self.pin_root())
        }
        .boxed()
    }

    fn get(&self, target: ItemRequest) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(target, self.target());
            Ok(self.info.root.clone())
        }
        .boxed()
    }

    fn lookup(&self, request: LookupRequest) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(request.target, self.target());
            assert_eq!(request.name, "..");
            Ok(self.pin_root())
        }
        .boxed()
    }

    fn begin_directory(&self, request: BeginDirectoryRequest) -> MountFuture<'_, DirectoryLease> {
        async move {
            assert_eq!(request.target, self.target());
            lock(&self.leases).insert(request.lease_id.clone(), request.target);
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
            let start = if request.through.is_empty() {
                0
            } else {
                request.through.parse::<usize>().unwrap()
            };
            let end = (start + request.limit as usize).min(self.rows.len());
            Ok(DirectoryPage {
                entries: self.rows[start..end].to_vec(),
                through: end.to_string(),
                has_more: end < self.rows.len(),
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

    unsupported!(bootstrap, BootstrapRequest, MountInfo);
    unsupported!(native_ready, MountSession, ());
    unsupported!(attach, AttachRequest, MountInfo);
    unsupported!(disconnect, MountSession, ());
    unsupported!(synchronize, MountSession, ());
    unsupported!(statistics, MountSession, VolumeStatistics);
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
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn start(fixture: Arc<DirectoryFixture>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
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
            stop,
            task,
        }
    }

    async fn close(self, bridge: &MountBridge, root: u64) {
        bridge.reclaim_item(root).await.unwrap();
        bridge.detach().await.unwrap();
        {
            let state = lock(&bridge.inner.state);
            assert!(state.detached);
            assert!(state.directory_callbacks.is_empty());
            assert!(state.enumerations.is_empty());
            assert!(state.items.is_empty());
            assert!(state.retains.is_empty());
            assert_eq!((state.pending, state.cleanup_pending), (0, 0));
        }
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }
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
    assert_eq!(lock(&fixture.retains).len(), 1, "dot-parent retain drained");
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
        "both dot-parent retains drained"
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
    assert_eq!(lock(&fixture.retains).len(), 1, "dot-parent retain drained");
    server.close(&bridge, root).await;
}

#[tokio::test]
async fn s6_601_global_page_budget_retires_only_evicted_cookies() {
    let fixture = DirectoryFixture::new();
    let expected = fixture.expected();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client.clone(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let mut first_verifier = 0;

    // Thirteen complete 601-row enumerations consume 65 pages from the shared
    // 64-page budget, rather than reaching the simultaneous callback limit.
    for enumeration in 0..13 {
        let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
        let mut verifier = 0;
        for (cookie, len) in [(0, 128), (128, 128), (256, 128), (384, 128), (512, 91)] {
            let page = bridge
                .enumerate_item(root, lease.clone(), cookie, verifier, true)
                .await
                .unwrap();
            check_page(&page, &expected, cookie as usize, len);
            if cookie == 0 {
                verifier = page.verifier;
                if enumeration == 0 {
                    first_verifier = verifier;
                } else {
                    assert_ne!(verifier, first_verifier);
                }
            }
            assert_eq!(page.verifier, verifier);
            if enumeration == 12 && cookie == 384 {
                assert_eq!(fixture.pages.load(Ordering::SeqCst), 64);
                let replay_lease = bridge
                    .begin_directory(root, 114, first_verifier)
                    .await
                    .unwrap();
                let replay = bridge
                    .enumerate_item(root, replay_lease.clone(), 114, first_verifier, true)
                    .await
                    .expect("the first page must survive until the shared budget is exceeded");
                check_page(&replay, &expected, 114, 14);
                assert_eq!(replay.verifier, first_verifier);
                assert_eq!(fixture.pages.load(Ordering::SeqCst), 64);
                bridge.end_directory(replay_lease).await.unwrap();
            }
        }
        bridge.end_directory(lease).await.unwrap();
    }
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 65);
    assert!(lock(&fixture.leases).is_empty());
    let lease = bridge
        .begin_directory(root, 114, first_verifier)
        .await
        .unwrap();
    assert!(matches!(
        bridge
            .enumerate_item(root, lease.clone(), 114, first_verifier, true)
            .await,
        Err(MountError::Failure {
            code: FailureCode::InvalidDirectoryCookie,
            ..
        })
    ));
    let retained = bridge
        .enumerate_item(root, lease.clone(), 128, first_verifier, true)
        .await
        .expect("evicting page one must preserve page two of the same enumeration");
    check_page(&retained, &expected, 128, 128);
    assert_eq!(retained.verifier, first_verifier);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 65);
    bridge.end_directory(lease).await.unwrap();
    assert!(lock(&fixture.leases).is_empty());
    assert_eq!(
        lock(&fixture.retains).len(),
        1,
        "all dot-parent retains drained"
    );
    server.close(&bridge, root).await;
}
