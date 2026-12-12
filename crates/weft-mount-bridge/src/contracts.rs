//! Real loopback Connect and retained-native-reply contracts. The service here
//! is a transport fixture, not a catalog/`weft-mount-publisher`/FSKit substitute. Host integration
//! contracts must additionally use the real SQL owner and publisher Task.
use crate::*;
use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, oneshot};

mod completion;
mod incarnations;

const TOKEN: &str = "mount-contract-token-0123456789abcdef";
fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn snapshot(file_id: u64, occurrence_id: u64, sequence: u64) -> Snapshot {
    Snapshot {
        entry: Entry {
            occurrence_id,
            file_id,
            parent: 2,
            entry_id: None,
            canonical_item_id: id(),
            name: "entry".into(),
            kind: EntryKind::File,
            file: None,
            link_target: None,
            revision: 1,
            content_revision: None,
            present: true,
        },
        attributes: Attributes {
            mode: 0o644,
            uid: 501,
            gid: 20,
            flags: 0,
            size: 10,
            allocated_size: 4096,
            link_count: 1,
            access_time_ns: 0,
            modify_time_ns: 0,
            change_time_ns: 0,
            birth_time_ns: 0,
            added_time_ns: 0,
            backup_time_ns: 0,
        },
        parent_file_id: 2,
        native_incarnation: file_id,
        sequence,
        retain_id: None,
    }
}
fn info() -> MountInfo {
    let mut root = snapshot(2, 2, 1);
    root.entry.kind = EntryKind::Directory;
    root.entry.name = String::new();
    MountInfo {
        session: MountSession {
            mount_id: id(),
            session_id: id(),
        },
        root,
        volume_uuid: id(),
        volume_name: "contract".into(),
        statistics: VolumeStatistics {
            block_size: 4096,
            total_bytes: 4096 * 16,
            free_bytes: 4096 * 8,
            available_bytes: 4096 * 8,
            total_files: 16,
            free_files: 8,
        },
    }
}
fn delivery() -> CallbackDelivery {
    let mut item = snapshot(10, 11, 2);
    item.retain_id = Some(id());
    let mut directory = snapshot(2, 2, 2);
    directory.entry.kind = EntryKind::Directory;
    CallbackDelivery::Applied {
        entry: Some(Box::new(item.clone())),
        receipt: None,
        mutation: Box::new(MutationResult {
            item,
            source_directory: directory,
            destination_directory: None,
            over_item: None,
        }),
    }
}

struct Slot {
    payload: BeginCallbackRequest,
    sender: Option<oneshot::Sender<NativeReplyOutcome>>,
    outcome: Option<NativeReplyOutcome>,
}
struct Fixture {
    info: MountInfo,
    delivery: CallbackDelivery,
    slots: Mutex<BTreeMap<String, Slot>>,
    begins: AtomicUsize,
    completes: AtomicUsize,
    pages: AtomicUsize,
    empty_pages: AtomicUsize,
    directory_generation: AtomicUsize,
    directory_leases: Mutex<BTreeMap<String, ItemRequest>>,
    drained: Arc<AtomicUsize>,
    changed: Arc<Notify>,
    complete_unavailable: AtomicBool,
    // The fixture's final host control result, independent of native delivery.
    // It does not manufacture catalog rollback or publisher rejection proof.
    complete_error: Mutex<Option<MountError>>,
    native_pins: Mutex<BTreeMap<String, (ItemIdentity, u64)>>,
    reclaimed: Mutex<Vec<ReclaimRequest>>,
    reclaim_gate: Mutex<Option<ReclaimGate>>,
    io: Mutex<incarnations::FixtureIo>,
}
struct ReclaimGate {
    seen: oneshot::Sender<ReclaimRequest>,
    release: oneshot::Receiver<Result<()>>,
}
impl Fixture {
    fn new(delivery: CallbackDelivery) -> Arc<Self> {
        let mut native_pins = BTreeMap::new();
        if let CallbackDelivery::Applied { mutation, .. } = &delivery {
            native_pins.insert(
                mutation.item.retain_id.clone().unwrap(),
                (
                    mutation.item.entry.identity(),
                    mutation.item.native_incarnation,
                ),
            );
        }
        Arc::new(Self {
            info: info(),
            delivery,
            slots: Mutex::new(BTreeMap::new()),
            begins: AtomicUsize::new(0),
            completes: AtomicUsize::new(0),
            pages: AtomicUsize::new(0),
            empty_pages: AtomicUsize::new(0),
            directory_generation: AtomicUsize::new(0),
            directory_leases: Mutex::new(BTreeMap::new()),
            drained: Arc::new(AtomicUsize::new(0)),
            changed: Arc::new(Notify::new()),
            complete_unavailable: AtomicBool::new(false),
            complete_error: Mutex::new(None),
            native_pins: Mutex::new(native_pins),
            reclaimed: Mutex::new(Vec::new()),
            reclaim_gate: Mutex::new(None),
            io: Mutex::new(incarnations::FixtureIo::default()),
        })
    }
    fn pin(&self, mut snapshot: Snapshot) -> Snapshot {
        let token = id();
        self.native_pins.lock().unwrap().insert(
            token.clone(),
            (snapshot.entry.identity(), snapshot.native_incarnation),
        );
        snapshot.retain_id = Some(token);
        snapshot
    }
    fn hold_reclaim(
        &self,
    ) -> (
        oneshot::Receiver<ReclaimRequest>,
        oneshot::Sender<Result<()>>,
    ) {
        let (seen, received) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.reclaim_gate.lock().unwrap() = Some(ReclaimGate {
            seen,
            release: released,
        });
        (received, release)
    }
    async fn await_drained(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.drained.load(Ordering::SeqCst) >= count {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
    }
}
macro_rules! unsupported {
    ($name:ident,$request:ty,$response:ty) => {
        fn $name(&self, _: $request) -> MountFuture<'_, $response> {
            async {
                Err(MountError::new(
                    FailureCode::Unsupported,
                    "outside transport fixture",
                ))
            }
            .boxed()
        }
    };
}
impl MountService for Fixture {
    fn bootstrap(&self, request: BootstrapRequest) -> MountFuture<'_, MountInfo> {
        async move {
            assert_eq!(request.mount_id, self.info.session.mount_id);
            Ok(self.info.clone())
        }
        .boxed()
    }
    fn detach(&self, _: MountSession) -> MountFuture<'_, ()> {
        async move {
            assert_eq!(
                self.begins.load(Ordering::SeqCst),
                self.drained.load(Ordering::SeqCst)
            );
            self.native_pins.lock().unwrap().clear();
            Ok(())
        }
        .boxed()
    }
    fn begin_callback(&self, request: BeginCallbackRequest) -> MountFuture<'_, CallbackDelivery> {
        async move {
            let mut slots = self.slots.lock().unwrap();
            if let Some(slot) = slots.get(&request.reply_id) {
                if slot.payload != request {
                    return Err(MountError::new(
                        FailureCode::Conflict,
                        "reply ID cannot rebind",
                    ));
                }
                return Ok(self.delivery.clone());
            }
            let (sender, receiver) = oneshot::channel();
            slots.insert(
                request.reply_id.clone(),
                Slot {
                    payload: request,
                    sender: Some(sender),
                    outcome: None,
                },
            );
            self.begins.fetch_add(1, Ordering::SeqCst);
            let drained = self.drained.clone();
            let changed = self.changed.clone();
            // The fixture owner remains pending until Complete, while Begin
            // returns its typed delivery immediately over actual Connect.
            tokio::spawn(async move {
                receiver.await.unwrap();
                drained.fetch_add(1, Ordering::SeqCst);
                changed.notify_waiters();
            });
            Ok(self.delivery.clone())
        }
        .boxed()
    }
    fn complete_callback(&self, request: CompleteCallbackRequest) -> MountFuture<'_, ()> {
        async move {
            if self.complete_unavailable.load(Ordering::SeqCst) {
                return Err(MountError::new(
                    FailureCode::Unavailable,
                    "injected lost completion response",
                ));
            }
            let mut slots = self.slots.lock().unwrap();
            let slot = slots
                .get_mut(&request.begin.reply_id)
                .ok_or_else(|| MountError::new(FailureCode::Stale, "unknown reply"))?;
            if slot.payload != request.begin {
                return Err(MountError::new(
                    FailureCode::Conflict,
                    "wrong Complete payload",
                ));
            }
            let completed = self
                .complete_error
                .lock()
                .unwrap()
                .clone()
                .map_or(Ok(()), Err);
            if let Some(previous) = &slot.outcome {
                return if previous == &request.outcome {
                    completed
                } else {
                    Err(MountError::new(
                        FailureCode::Conflict,
                        "outcome cannot change",
                    ))
                };
            }
            self.completes.fetch_add(1, Ordering::SeqCst);
            slot.outcome = Some(request.outcome.clone());
            slot.sender.take().unwrap().send(request.outcome).unwrap();
            completed
        }
        .boxed()
    }
    fn get_root(&self, mount: String) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(mount, self.info.session.mount_id);
            Ok(self.pin(self.info.root.clone()))
        }
        .boxed()
    }
    unsupported!(native_ready, MountSession, ());
    unsupported!(attach, AttachRequest, MountInfo);
    unsupported!(disconnect, MountSession, ());
    unsupported!(synchronize, MountSession, ());
    unsupported!(statistics, MountSession, VolumeStatistics);
    unsupported!(
        watch_live_directories,
        WatchLiveDirectoriesRequest,
        LiveDirectoryChanges
    );
    fn lookup(&self, request: LookupRequest) -> MountFuture<'_, Snapshot> {
        async move {
            assert_eq!(request.target.session, self.info.session);
            let gate = self.io.lock().unwrap().lookup_gate.take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
            if request.name == ".." {
                return Ok(self.pin(self.info.root.clone()));
            }
            Ok(self.pin(snapshot(10, 11, 2)))
        }
        .boxed()
    }
    fn get(&self, request: ItemRequest) -> MountFuture<'_, Snapshot> {
        async move {
            let hold = self.io.lock().unwrap().get_hold.take();
            if let Some((entered, dropped)) = hold {
                struct DropNotify(Option<oneshot::Sender<()>>);
                impl Drop for DropNotify {
                    fn drop(&mut self) {
                        if let Some(tx) = self.0.take() {
                            let _ = tx.send(());
                        }
                    }
                }
                let _notify = DropNotify(Some(dropped));
                let _ = entered.send(());
                futures::future::pending::<()>().await;
            }
            if request.item == self.info.root.entry.identity()
                && request.native_incarnation == self.info.root.native_incarnation
            {
                Ok(self.info.root.clone())
            } else {
                self.fixture_get(request)
            }
        }
        .boxed()
    }
    fn begin_directory(&self, request: BeginDirectoryRequest) -> MountFuture<'_, DirectoryLease> {
        async move {
            assert_eq!(request.target.session, self.info.session);
            assert_eq!(request.target.item, self.info.root.entry.identity());
            assert_eq!(
                request.target.native_incarnation,
                self.info.root.native_incarnation
            );
            self.directory_leases
                .lock()
                .unwrap()
                .insert(request.lease_id.clone(), request.target);
            Ok(DirectoryLease {
                lease_id: request.lease_id,
                generation: self.directory_generation.load(Ordering::SeqCst).to_string(),
            })
        }
        .boxed()
    }
    fn end_directory(&self, request: EndDirectoryRequest) -> MountFuture<'_, ()> {
        async move {
            assert_eq!(request.session, self.info.session);
            self.directory_leases
                .lock()
                .unwrap()
                .remove(&request.lease_id);
            Ok(())
        }
        .boxed()
    }
    fn page(&self, request: PageRequest) -> MountFuture<'_, DirectoryPage> {
        async move {
            assert_eq!(
                self.directory_leases
                    .lock()
                    .unwrap()
                    .get(request.lease_id.as_ref().unwrap()),
                Some(&request.target)
            );
            self.pages.fetch_add(1, Ordering::SeqCst);
            let dots = request.include_dots.then(|| DirectoryDots {
                current: self.info.root.clone(),
                parent: self.info.root.clone(),
            });
            if let Ok(left) =
                self.empty_pages
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            {
                return Ok(DirectoryPage {
                    entries: vec![],
                    through: format!("empty-{left}"),
                    has_more: true,
                    dots,
                });
            }
            let after = if request.through.is_empty() || request.through.starts_with("empty-") {
                0
            } else {
                request
                    .through
                    .parse::<u64>()
                    .map_err(|_| MountError::invalid("fixture cursor"))?
            };
            let end = (after + u64::from(request.child_limit().unwrap())).min(130);
            Ok(DirectoryPage {
                entries: (after..end)
                    .map(|i| snapshot(10 + i, 20 + i, 10 + i))
                    .collect(),
                through: end.to_string(),
                has_more: end < 130,
                dots,
            })
        }
        .boxed()
    }
    unsupported!(readlink, ItemRequest, String);
    unsupported!(set_attributes, SetAttributesRequest, Snapshot);
    unsupported!(get_xattr, XattrRequest, Vec<u8>);
    unsupported!(list_xattrs, ItemRequest, Vec<String>);
    unsupported!(set_xattr, SetXattrRequest, Snapshot);
    fn open(&self, request: OpenRequest) -> MountFuture<'_, OpenedHandle> {
        async move { self.fixture_open_async(request).await }.boxed()
    }
    fn read(&self, request: ReadRequest) -> MountFuture<'_, ReadResult> {
        async move { self.fixture_read_async(request).await }.boxed()
    }
    unsupported!(write, WriteRequest, WriteResult);
    unsupported!(truncate, TruncateRequest, Snapshot);
    fn flush(&self, request: HandleRequest) -> MountFuture<'_, Snapshot> {
        async move { self.fixture_flush(request) }.boxed()
    }
    fn close(&self, request: HandleRequest) -> MountFuture<'_, ()> {
        async move { self.fixture_close_async(request).await }.boxed()
    }
    fn reclaim(&self, request: ReclaimRequest) -> MountFuture<'_, ()> {
        async move {
            if request.target.session != self.info.session {
                return Err(MountError::new(FailureCode::Stale, "wrong native session"));
            }
            let gate = self.reclaim_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.seen.send(request.clone()).unwrap();
                gate.release.await.unwrap()?;
            }
            let mut pins = self.native_pins.lock().unwrap();
            if let Some(identity) = pins.get(&request.retain_id)
                && identity
                    != &(
                        request.target.item.clone(),
                        request.target.native_incarnation,
                    )
            {
                return Err(MountError::new(
                    FailureCode::Conflict,
                    "wrong native target",
                ));
            }
            pins.remove(&request.retain_id);
            self.reclaimed.lock().unwrap().push(request);
            Ok(())
        }
        .boxed()
    }
    fn create(&self, request: CreateRequest) -> MountFuture<'_, MutationResult> {
        async move { self.fixture_create(request) }.boxed()
    }
    unsupported!(rename, RenameRequest, MutationResult);
    unsupported!(remove, RemoveRequest, MutationResult);
    unsupported!(
        capture_callback,
        CaptureCallbackRequest,
        Option<CallbackTicket>
    );
    unsupported!(callback_ticket, CallbackTicketRequest, CallbackTicket);
}

struct Server {
    url: String,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn start(fixture: Arc<Fixture>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let expected = format!("Bearer {TOKEN}");
        let router = rpc::register(
            fixture,
            Arc::new(move |context| {
                if context
                    .header("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some(expected.as_str())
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
                    _=&mut stopped => break,
                    accepted=listener.accept() => {
                        let (stream,_)=accepted.unwrap();let service=service.clone();
                        connections.spawn(async move {
                            let builder=hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
                            let _=builder.serve_connection(hyper_util::rt::TokioIo::new(stream),hyper_util::service::TowerToHyperService::new(service)).await;
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self { url, stop, task }
    }
    async fn close(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }
    fn client(&self) -> MountClient {
        MountClient::authenticated_loopback(&self.url, TOKEN).unwrap()
    }
}

struct NativeGate {
    seen: Mutex<Option<oneshot::Sender<CallbackDelivery>>>,
    release: tokio::sync::Mutex<Option<oneshot::Receiver<Result<()>>>>,
    calls: AtomicUsize,
    completed: AtomicBool,
}
impl NativeGate {
    fn new() -> (
        Arc<Self>,
        oneshot::Receiver<CallbackDelivery>,
        oneshot::Sender<Result<()>>,
    ) {
        let (seen, observed) = oneshot::channel();
        let (release, receive) = oneshot::channel();
        (
            Arc::new(Self {
                seen: Mutex::new(Some(seen)),
                release: tokio::sync::Mutex::new(Some(receive)),
                calls: AtomicUsize::new(0),
                completed: AtomicBool::new(false),
            }),
            observed,
            release,
        )
    }
}
impl NativeReply for NativeGate {
    fn deliver(&self, delivery: CallbackDelivery) -> BoxFuture<'_, Result<()>> {
        async move {
            assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
            self.seen
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(delivery)
                .unwrap();
            let result = self.release.lock().await.take().unwrap().await.unwrap();
            // Represents the completed native block and the later lock/cleanup
            // exit. Merely observing `seen` does not satisfy this barrier.
            self.completed.store(true, Ordering::SeqCst);
            result
        }
        .boxed()
    }
}
fn request(session: MountSession) -> BeginCallbackRequest {
    BeginCallbackRequest {
        session,
        reply_id: id(),
        ticket: CallbackTicket {
            session_id: id(),
            operation_id: id(),
            step: 1,
            direction: CallbackDirection::Forward,
        },
        actual: ActualCallback::Create {
            parent: 2,
            name: "staged".into(),
            kind: EntryKind::File,
            link_target: None,
        },
    }
}

#[tokio::test]
async fn connect_begin_replays_exact_delivery_without_waiting_for_owned_final_task() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let client = server.client();
    let begin = request(fixture.info.session.clone());
    let first = client.begin_callback(begin.clone()).await.unwrap();
    assert_eq!(first, fixture.delivery);
    assert_eq!(fixture.drained.load(Ordering::SeqCst), 0);
    assert_eq!(client.begin_callback(begin.clone()).await.unwrap(), first);
    assert_eq!(fixture.begins.load(Ordering::SeqCst), 1);
    let mut rebound = begin.clone();
    rebound.ticket.step += 1;
    assert!(matches!(
        client.begin_callback(rebound).await,
        Err(MountError::Failure {
            code: FailureCode::Conflict,
            ..
        })
    ));
    let completion = CompleteCallbackRequest {
        begin,
        outcome: NativeReplyOutcome::Replied,
    };
    client.complete_callback(completion.clone()).await.unwrap();
    client.complete_callback(completion).await.unwrap();
    fixture.await_drained(1).await;
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 1);
    client.close_transport().await;
    server.close().await;
}

#[tokio::test]
async fn dropping_observer_keeps_native_reply_and_complete_owned_until_actual_gate_exit() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, release) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    drop(task);
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.drained.load(Ordering::SeqCst), 0);
    assert!(!native.completed.load(Ordering::SeqCst));
    release.send(Ok(())).unwrap();
    fixture.await_drained(1).await;
    assert!(native.completed.load(Ordering::SeqCst));
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn typed_sql_failure_still_reaches_native_reply_and_independent_complete() {
    let error = MountError::new(FailureCode::Io, "injected SQL failure");
    let fixture = Fixture::new(CallbackDelivery::Failed {
        error: error.clone(),
    });
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, release) = NativeGate::new();
    let task = bridge.callback(begin.ticket, begin.actual, native).unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    release.send(Err(error.clone())).unwrap();
    assert_eq!(task.wait().await, Err(error.clone()));
    fixture.await_drained(1).await;
    assert!(matches!(
        fixture
            .slots
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .outcome,
        Some(NativeReplyOutcome::Failed { .. })
    ));
    assert_eq!(bridge.detach().await, Err(error));
    server.close().await;
}

#[tokio::test]
async fn completion_failure_is_retained_in_observation_and_never_claims_drain() {
    let fixture = Fixture::new(delivery());
    fixture.complete_unavailable.store(true, Ordering::SeqCst);
    let server = Server::start(fixture.clone()).await;
    let client = server.client();
    let bridge = MountBridge::new(client.clone(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, release) = NativeGate::new();
    let task = bridge.callback(begin.ticket, begin.actual, native).unwrap();
    seen.await.unwrap();
    release.send(Ok(())).unwrap();
    assert!(matches!(
        task.wait().await,
        Err(MountError::Failure {
            code: FailureCode::Unavailable,
            ..
        })
    ));
    assert_eq!(fixture.drained.load(Ordering::SeqCst), 0);
    // Recover using the exact retained fixture identity; this is not a new SQL
    // admission. The failed observer remains failed after explicit recovery.
    fixture.complete_unavailable.store(false, Ordering::SeqCst);
    let begin = fixture
        .slots
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .payload
        .clone();
    client
        .complete_callback(CompleteCallbackRequest {
            begin,
            outcome: NativeReplyOutcome::Replied,
        })
        .await
        .unwrap();
    fixture.await_drained(1).await;
    assert!(task.wait().await.is_err());
    assert!(bridge.detach().await.is_err());
    server.close().await;
}

#[tokio::test]
async fn actual_connect_rejects_missing_auth_and_oversized_blocks_before_service_work() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let unauthorized =
        MountClient::authenticated_loopback(&server.url, "wrong-mount-token-0123456789abcdef")
            .unwrap();
    assert!(matches!(
        unauthorized
            .begin_callback(request(fixture.info.session.clone()))
            .await,
        Err(MountError::Failure {
            code: FailureCode::PermissionDenied,
            ..
        })
    ));
    let client = server.client();
    let invalid = WriteRequest {
        handle: HandleRequest {
            session: fixture.info.session.clone(),
            handle_id: id(),
        },
        operation_id: id(),
        offset: 0,
        data: vec![0; MAX_BLOCK_BYTES + 1],
    };
    assert!(matches!(
        client.write(invalid).await,
        Err(MountError::Failure {
            code: FailureCode::InvalidArgument,
            ..
        })
    ));
    assert_eq!(fixture.begins.load(Ordering::SeqCst), 0);
    unauthorized.close_transport().await;
    client.close_transport().await;
    server.close().await;
}

#[tokio::test]
async fn native_identity_never_rebinds_and_alias_attributes_share_highwater() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let original = fixture.pin(snapshot(10, 11, 10));
    let native = bridge.retain_item(original.clone()).unwrap();
    let mut alias = original.clone();
    alias.retain_id = None;
    alias.entry.occurrence_id = 12;
    alias.sequence = 12;
    alias.attributes.size = 100;
    assert_eq!(
        bridge
            .select_snapshot(native, alias)
            .unwrap()
            .attributes
            .size,
        100
    );
    assert_eq!(
        bridge
            .select_snapshot(native, original.clone())
            .unwrap()
            .attributes
            .size,
        100
    );
    let mut replacement = original;
    replacement.retain_id = None;
    replacement.entry.file_id = 20;
    replacement.native_incarnation = 20;
    replacement.sequence = 13;
    assert!(bridge.select_snapshot(native, replacement.clone()).is_err());
    let replacement_native = bridge.retain_item(fixture.pin(replacement)).unwrap();
    assert_ne!(native, replacement_native);
    bridge.detach().await.unwrap();
    bridge.reclaim_item(native).await.unwrap();
    assert!(
        bridge
            .select_snapshot(replacement_native, snapshot(20, 11, 14))
            .is_ok()
    );
    server.close().await;
}

#[tokio::test]
async fn directory_partial_packer_replays_earlier_pages_without_rpc() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, lease.clone(), 0, 0, false)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    let partial = bridge
        .enumerate_item(root, lease.clone(), 3, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(partial.entries.as_slice(), &first.entries[3..]);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 1);
    let next = bridge
        .enumerate_item(root, lease.clone(), 128, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(next.entries.len(), 2);
    assert!(!next.has_more);
    // Advancing a page does not retire cookies still held by the kernel.
    let replay = bridge
        .enumerate_item(root, lease.clone(), 3, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(replay, partial);
    let replay_next = bridge
        .enumerate_item(root, lease.clone(), 128, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(replay_next, next);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 2);
    bridge.end_directory(lease).await.unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let with_dots = bridge
        .enumerate_item(root, lease.clone(), 0, 0, true)
        .await
        .unwrap();
    assert_eq!(with_dots.entries.len(), 128);
    assert_eq!(with_dots.entries[0].snapshot.entry.name, ".");
    assert_eq!(with_dots.entries[1].snapshot.entry.name, "..");
    assert_ne!(with_dots.verifier, first.verifier);
    let remaining = bridge
        .enumerate_item(root, lease.clone(), 128, with_dots.verifier, true)
        .await
        .unwrap();
    assert_eq!(remaining.entries.len(), 4);
    assert!(!remaining.has_more);
    bridge.end_directory(lease).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn derived_directory_identity_and_empty_progress_keep_exact_parent_and_cursor() {
    let mut fixture = Fixture::new(delivery());
    Arc::get_mut(&mut fixture)
        .unwrap()
        .info
        .root
        .native_incarnation = 42;
    fixture.empty_pages.store(2, Ordering::SeqCst);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, lease.clone(), 0, 0, true)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 128);
    assert_eq!(first.entries[1].snapshot.native_incarnation, 42);
    assert_eq!(first.entries[1].snapshot.entry.file_id, 2);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 3);
    assert!(fixture.reclaimed.lock().unwrap().is_empty());
    assert!(
        first
            .entries
            .iter()
            .all(|row| row.snapshot.retain_id.is_none())
    );
    let replay = bridge
        .enumerate_item(root, lease.clone(), 3, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(replay.entries.as_slice(), &first.entries[3..]);
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 3);
    bridge.end_directory(lease).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[test]
fn derived_cursor_envelope_is_bounded_and_empty_progress_is_not_eof() {
    use crate::client::Validate;
    let mut page = DirectoryPage {
        entries: vec![],
        through: "x".repeat(MAX_DIRECTORY_CURSOR_BYTES),
        has_more: true,
        dots: None,
    };
    page.validate().unwrap();
    page.through.push('x');
    assert!(page.validate().is_err());
    page.through.clear();
    assert!(page.validate().is_err());
    page.has_more = false;
    page.validate().unwrap();
}

#[test]
fn directory_page_dot_wire_checks_physical_parent_and_exact_target() {
    use crate::wire::Wire;

    let mut current = snapshot(20, 211, 1);
    current.entry.kind = EntryKind::Directory;
    current.entry.parent = 181;
    current.parent_file_id = 18;
    current.native_incarnation = 211;
    let mut parent = snapshot(18, 181, 2);
    parent.entry.kind = EntryKind::Directory;
    parent.native_incarnation = 181;
    let target = current.entry.identity();
    let dots = DirectoryDots { current, parent };
    let empty = DirectoryPage {
        entries: vec![],
        through: String::new(),
        has_more: false,
        dots: Some(dots.clone()),
    };
    let check = |page: &DirectoryPage| page.validate_for(&target, 211, true, 1);
    let decoded = DirectoryPage::decode(empty.clone().encode()).unwrap();
    assert_eq!(decoded, empty);
    check(&decoded).unwrap();
    let MountError::Failure { resource, .. } =
        decoded.validate_for(&target, 210, true, 1).unwrap_err();
    assert_eq!(
        resource,
        Some(ResourceDiagnostic::at(ResourceSite::BridgePageTarget))
    );
    assert!(decoded.validate_for(&target, 211, false, 1).is_err());
    assert!(
        check(&DirectoryPage {
            dots: None,
            ..empty.clone()
        })
        .is_err()
    );

    let corrupt_headers: [fn(&mut DirectoryDots); 8] = [
        |d: &mut DirectoryDots| d.parent.entry.occurrence_id = d.parent.entry.file_id,
        |d| d.parent.entry.file_id += 1,
        |d| d.parent.entry.kind = EntryKind::File,
        |d| d.parent.native_incarnation = 0,
        |d| d.current.entry.occurrence_id += 1,
        |d| d.current.entry.file_id += 1,
        |d| d.current.retain_id = Some(id()),
        |d| d.parent.retain_id = Some(id()),
    ];
    for corrupt in corrupt_headers {
        let mut bad = empty.clone();
        corrupt(bad.dots.as_mut().unwrap());
        assert!(check(&bad).is_err());
    }
    let mut root = info().root;
    root.native_incarnation = 42;
    let mut page = DirectoryPage {
        dots: Some(DirectoryDots {
            current: root.clone(),
            parent: root.clone(),
        }),
        ..empty
    };
    page.validate_for(&root.entry.identity(), 42, true, 1)
        .unwrap();
    page.dots.as_mut().unwrap().parent.native_incarnation = 2;
    let MountError::Failure { resource, .. } = page
        .validate_for(&root.entry.identity(), 42, true, 1)
        .unwrap_err();
    assert_eq!(
        resource,
        Some(ResourceDiagnostic::at(ResourceSite::BridgePageParent))
    );
}

#[test]
fn directory_page_children_keep_the_requested_public_activation() {
    use crate::wire::Wire;

    // G0 -> G1 -> G0: today's SQL attributes name the latest activation.
    // The open G0 callback still enumerates the first occurrence of that public directory.
    let mut old = snapshot(17, 101, 1);
    old.entry.kind = EntryKind::Directory;
    old.native_incarnation = 101;
    let mut sql_child = snapshot(41, 411, 4);
    sql_child.entry.parent = 303;
    sql_child.parent_file_id = 29;
    let mut request = PageRequest {
        target: ItemRequest {
            session: info().session,
            item: old.entry.identity(),
            native_incarnation: old.native_incarnation,
        },
        through: "saved-filtered-cursor".into(),
        limit: MAX_PAGE_ENTRIES,
        lease_id: Some(id()),
        include_dots: false,
    };
    for dots in [false, true] {
        request.include_dots = dots;
        assert_eq!(
            PageRequest::decode(request.clone().encode()).unwrap(),
            request
        );
        let limit = request.child_limit().unwrap();
        assert_eq!(limit, if dots { 126 } else { 128 });
        let check = |page: &DirectoryPage| {
            page.validate_for(
                &request.target.item,
                request.target.native_incarnation,
                dots,
                request.limit,
            )
        };
        let mut page = DirectoryPage {
            entries: vec![sql_child.clone()],
            through: "next".into(),
            has_more: true,
            dots: dots.then(|| DirectoryDots {
                current: old.clone(),
                parent: info().root,
            }),
        };
        assert!(
            check(&page).is_err(),
            "latest SQL parent is not the leased directory"
        );
        let projected = request.child_snapshot(sql_child.clone());
        assert_eq!(projected.entry.parent, 101);
        assert_eq!(projected.parent_file_id, 17);
        assert_eq!(projected.entry.identity(), sql_child.entry.identity());
        assert_eq!(projected.native_incarnation, sql_child.native_incarnation);
        assert_eq!(projected.attributes, sql_child.attributes);
        page.entries = vec![projected; limit as usize];
        check(&page).unwrap();
        if let Some(header) = &page.dots {
            assert_eq!(header.current, old, "header keeps its own physical parent");
        }
        page.entries.push(page.entries[0].clone());
        assert!(check(&page).is_err(), "total wire snapshots are bounded");
    }
    for (limit, expected) in [(0, None), (1, Some(1)), (129, None)] {
        request.limit = limit;
        assert_eq!(request.child_limit(), expected);
    }
}

#[tokio::test]
async fn directory_callback_admission_fences_even_cached_partial_page_replay() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();
    let first = bridge
        .enumerate_item(root, lease.clone(), 0, 0, false)
        .await
        .unwrap();
    fixture.directory_generation.store(1, Ordering::SeqCst);
    // One already admitted callback can finish, including a cached suffix.
    let suffix = bridge
        .enumerate_item(root, lease.clone(), 3, first.verifier, false)
        .await
        .unwrap();
    assert_eq!(suffix.entries.as_slice(), &first.entries[3..]);
    bridge.end_directory(lease.clone()).await.unwrap();
    bridge.end_directory(lease).await.unwrap();
    // A new callback may not replay an old cached page after cutover.
    assert!(matches!(
        bridge.begin_directory(root, 3, first.verifier).await,
        Err(MountError::Failure {
            code: FailureCode::InvalidDirectoryCookie,
            ..
        })
    ));
    assert!(fixture.directory_leases.lock().unwrap().is_empty());
    assert_eq!(fixture.pages.load(Ordering::SeqCst), 1);
    let current = bridge.begin_directory(root, 0, 0).await.unwrap();
    bridge
        .enumerate_item(root, current, 0, 0, false)
        .await
        .unwrap();
    // Detach owns a successfully admitted lease whose caller never ended it.
    bridge.detach().await.unwrap();
    assert!(fixture.directory_leases.lock().unwrap().is_empty());
    server.close().await;
}

#[tokio::test]
async fn exact_old_native_reclaim_keeps_new_generation_and_surplus_releases_once() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    assert!(bridge.info().root.retain_id.is_none());
    assert!(bridge.retain_item(bridge.info().root).is_err());
    let old = bridge.root_item().await.unwrap();
    let old_id = bridge.retain_item(old.clone()).unwrap();
    // The old native object has passed tryReclaim, but its asynchronous exact
    // reclaim has not started. A new FSItem may now hold the same occurrence.
    bridge.retire_item(old_id).unwrap();
    let new = bridge.root_item().await.unwrap();
    let new_id = bridge.retain_item(new.clone()).unwrap();
    assert_ne!(old_id, new_id);
    assert_ne!(old.retain_id, new.retain_id);
    bridge.reclaim_item(old_id).await.unwrap();
    assert!(
        !fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(old.retain_id.as_ref().unwrap())
    );
    assert!(
        fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(new.retain_id.as_ref().unwrap())
    );
    // Selecting a native object's original token does not surrender its pin.
    bridge.select_snapshot(new_id, new.clone()).unwrap();
    bridge.drain_native_retains().await.unwrap();
    assert!(
        fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(new.retain_id.as_ref().unwrap())
    );
    let surplus = bridge.root_item().await.unwrap();
    bridge.select_snapshot(new_id, surplus.clone()).unwrap();
    bridge.select_snapshot(new_id, surplus.clone()).unwrap();
    bridge.drain_native_retains().await.unwrap();
    bridge.select_snapshot(new_id, surplus.clone()).unwrap();
    bridge.drain_native_retains().await.unwrap();
    assert_eq!(
        fixture
            .reclaimed
            .lock()
            .unwrap()
            .iter()
            .filter(|r| Some(&r.retain_id) == surplus.retain_id.as_ref())
            .count(),
        1
    );
    bridge.reclaim_item(old_id).await.unwrap();
    assert!(
        fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(new.retain_id.as_ref().unwrap())
    );
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn native_completion_waits_for_owned_retain_release_on_success_and_failure() {
    for failed in [false, true] {
        let fixture = Fixture::new(delivery());
        let server = Server::start(fixture.clone()).await;
        let bridge = MountBridge::new(server.client(), fixture.info.clone());
        let begin = request(fixture.info.session.clone());
        let (native, seen, native_exit) = NativeGate::new();
        let (reclaim_seen, reclaim_exit) = fixture.hold_reclaim();
        let observer = bridge.callback(begin.ticket, begin.actual, native).unwrap();
        seen.await.unwrap();
        let native_result = if failed {
            Err(MountError::new(FailureCode::Io, "native reply failure"))
        } else {
            Ok(())
        };
        native_exit.send(native_result.clone()).unwrap();
        let reclaimed = reclaim_seen.await.unwrap();
        let CallbackDelivery::Applied { mutation, .. } = &fixture.delivery else {
            unreachable!()
        };
        assert_eq!(Some(reclaimed.retain_id), mutation.item.retain_id);
        assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
        // A second drain must join the executing release after its queue item
        // has been picked, and dropping that observer cannot cancel cleanup.
        let mut drain = Box::pin(bridge.drain_native_retains());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut drain)
                .await
                .is_err()
        );
        drop(drain);
        drop(observer);
        reclaim_exit.send(Ok(())).unwrap();
        fixture.await_drained(1).await;
        let expected = match native_result {
            Ok(()) => NativeReplyOutcome::Replied,
            Err(error) => NativeReplyOutcome::Failed { error },
        };
        assert_eq!(
            fixture
                .slots
                .lock()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .outcome,
            Some(expected)
        );
        assert_eq!(bridge.detach().await.is_err(), failed);
        server.close().await;
    }
}

#[tokio::test]
async fn rejected_native_snapshot_releases_token_and_cleanup_failure_stays_on_detach() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge.root_item().await.unwrap();
    let native = bridge.retain_item(root).unwrap();
    let incoming = bridge.lookup_item(native, "entry".into()).await.unwrap();
    // Wrong native identity is rejected after ownership of the incoming token
    // has transferred to Rust's bounded release set.
    assert!(bridge.select_snapshot(native, incoming.clone()).is_err());
    let (seen, exit) = fixture.hold_reclaim();
    let drainer = {
        let bridge = bridge.clone();
        tokio::spawn(async move { bridge.drain_native_retains().await })
    };
    let request = seen.await.unwrap();
    assert_eq!(Some(request.retain_id), incoming.retain_id);
    drainer.abort();
    let error = MountError::new(FailureCode::Unavailable, "injected native cleanup failure");
    exit.send(Err(error.clone())).unwrap();
    assert_eq!(bridge.drain_native_retains().await, Err(error.clone()));
    // Host detach can still release its own pins; the client never changes the
    // earlier real cleanup failure into an OS-success/close-success claim.
    assert_eq!(bridge.detach().await, Err(error));
    server.close().await;
}

#[tokio::test]
async fn publication_sql_entry_cannot_rebind_the_actual_native_mutation_token() {
    let mut delivered = delivery();
    let CallbackDelivery::Applied { entry, .. } = &mut delivered else {
        unreachable!()
    };
    // Retire/discard can return the installed/restored SQL entry while the
    // actual native operation unlinks a different temporary item.
    *entry = Some(Box::new(snapshot(20, 21, 3)));
    let fixture = Fixture::new(delivered);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let mut begin = request(fixture.info.session.clone());
    begin.actual = ActualCallback::Remove {
        file_id: 10,
        native_incarnation: 10,
        parent: 2,
        name: "temporary".into(),
    };
    let (native, seen, exit) = NativeGate::new();
    let task = bridge.callback(begin.ticket, begin.actual, native).unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    exit.send(Ok(())).unwrap();
    task.wait().await.unwrap();
    fixture.await_drained(1).await;
    let reclaimed = fixture.reclaimed.lock().unwrap().clone();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(
        reclaimed[0].target.item,
        ItemIdentity {
            file_id: 10,
            occurrence_id: 11
        }
    );
    bridge.detach().await.unwrap();
    server.close().await;
}
