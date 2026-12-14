//! Transport/native-ownership contracts, not simulated catalog publication or
//! OS vnode tests. The host and mounted graph contracts supply that evidence.
use super::*;
use crate::client::Validate;
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct FixtureIo {
    contents: BTreeMap<(u64, u64), ReadResult>,
    handles: BTreeMap<String, (OpenRequest, ReadResult)>,
    opens: Vec<OpenRequest>,
    open_calls: usize,
    closes: Vec<String>,
    creates: VecDeque<Snapshot>,
    wrong_incarnation: Option<u64>,
    shared_writer: bool,
    fail_read_open: Option<MountError>,
    fail_write_open: Option<MountError>,
    open_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    read_hold_offset: Option<u64>,
    read_gate: Option<Arc<Notify>>,
    read_entered: Option<tokio::sync::mpsc::UnboundedSender<u64>>,
    read_dropped: Option<tokio::sync::mpsc::UnboundedSender<u64>>,
    close_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    close_release: Option<tokio::sync::watch::Receiver<bool>>,
    close_entered: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    active_closes: usize,
    peak_closes: usize,
    pub(super) lookup_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    pub(super) get_hold: Option<(oneshot::Sender<()>, oneshot::Sender<()>)>,
}

fn stale_fixture() -> MountError {
    MountError::new(FailureCode::Stale, "fixture native binding missing")
}

impl Fixture {
    fn binding(&self, target: &ItemRequest) -> Result<()> {
        if target.session != self.info.session
            || !self
                .native_pins
                .lock()
                .unwrap()
                .values()
                .any(|value| value == &(target.item.clone(), target.native_incarnation))
        {
            return Err(stale_fixture());
        }
        Ok(())
    }

    pub(super) fn fixture_get(&self, target: ItemRequest) -> Result<Snapshot> {
        self.binding(&target)?;
        let io = self.io.lock().unwrap();
        let mut snapshot = io
            .contents
            .get(&(target.item.file_id, target.native_incarnation))
            .ok_or_else(stale_fixture)?
            .snapshot
            .clone();
        if let Some(wrong) = io.wrong_incarnation {
            snapshot.native_incarnation = wrong;
        }
        Ok(snapshot)
    }

    pub(super) async fn fixture_open_async(&self, request: OpenRequest) -> Result<OpenedHandle> {
        let gate = self.io.lock().unwrap().open_gate.take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.await;
        }
        self.fixture_open(request)
    }

    pub(super) fn fixture_open(&self, request: OpenRequest) -> Result<OpenedHandle> {
        self.binding(&request.target)?;
        let mut io = self.io.lock().unwrap();
        io.open_calls += 1;
        if request.mode == OpenMode::Read
            && let Some(error) = io.fail_read_open.clone()
        {
            io.opens.push(request);
            return Err(error);
        }
        if request.mode == OpenMode::Write
            && let Some(error) = io.fail_write_open.clone()
        {
            io.opens.push(request);
            return Err(error);
        }
        let data = if let Some((opened, data)) = io.handles.get(&request.handle_id) {
            assert_eq!(
                opened, &request,
                "open replay must preserve the full native binding"
            );
            data.clone()
        } else {
            let data = io
                .contents
                .get(&(
                    request.target.item.file_id,
                    request.target.native_incarnation,
                ))
                .ok_or_else(stale_fixture)?
                .clone();
            io.opens.push(request.clone());
            io.handles
                .insert(request.handle_id.clone(), (request.clone(), data.clone()));
            data
        };
        let mut snapshot = data.snapshot;
        if let Some(wrong) = io.wrong_incarnation {
            snapshot.native_incarnation = wrong;
        }
        Ok(OpenedHandle {
            immutable_reader: request.mode == OpenMode::Read && !io.shared_writer,
            handle_id: request.handle_id,
            snapshot,
        })
    }

    pub(super) async fn fixture_read_async(&self, request: ReadRequest) -> Result<ReadResult> {
        let (gate, entered, dropped) = {
            let io = self.io.lock().unwrap();
            let should_hold = io
                .read_hold_offset
                .is_none_or(|target| target == request.offset);
            if should_hold {
                (
                    io.read_gate.clone(),
                    io.read_entered.clone(),
                    io.read_dropped.clone(),
                )
            } else {
                (None, None, None)
            }
        };
        struct DropSignal {
            offset: u64,
            tx: Option<tokio::sync::mpsc::UnboundedSender<u64>>,
        }
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(self.offset);
                }
            }
        }
        let mut drop_signal = DropSignal {
            offset: request.offset,
            tx: dropped,
        };
        if let Some(gate) = gate {
            let notified = gate.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(tx) = entered {
                let _ = tx.send(request.offset);
            }
            notified.await;
        }
        drop_signal.tx = None;
        self.fixture_read(request)
    }

    pub(super) fn fixture_read(&self, request: ReadRequest) -> Result<ReadResult> {
        assert_eq!(request.handle.session, self.info.session);
        let io = self.io.lock().unwrap();
        let (_, data) = io
            .handles
            .get(&request.handle.handle_id)
            .ok_or_else(stale_fixture)?;
        let start = usize::try_from(request.offset)
            .unwrap()
            .min(data.data.len());
        let end = start
            .saturating_add(request.length as usize)
            .min(data.data.len());
        let mut snapshot = data.snapshot.clone();
        if let Some(wrong) = io.wrong_incarnation {
            snapshot.native_incarnation = wrong;
        }
        Ok(ReadResult {
            data: data.data[start..end].to_vec(),
            snapshot,
        })
    }

    pub(super) fn fixture_flush(&self, request: HandleRequest) -> Result<Snapshot> {
        assert_eq!(request.session, self.info.session);
        let io = self.io.lock().unwrap();
        let (_, data) = io
            .handles
            .get(&request.handle_id)
            .ok_or_else(|| MountError::new(FailureCode::Conflict, "unknown handle"))?;
        Ok(data.snapshot.clone())
    }

    pub(super) async fn fixture_close_async(&self, request: HandleRequest) -> Result<()> {
        let (gate, release, entered) = {
            let mut io = self.io.lock().unwrap();
            io.active_closes += 1;
            io.peak_closes = io.peak_closes.max(io.active_closes);
            (
                io.close_gate.take(),
                io.close_release.clone(),
                io.close_entered.clone(),
            )
        };
        if let Some((entered_tx, release)) = gate {
            let _ = entered_tx.send(());
            let _ = release.await;
        }
        if let Some(mut release) = release {
            if let Some(tx) = entered {
                let _ = tx.send(request.handle_id.clone());
            }
            let _ = release.wait_for(|done| *done).await;
        }
        self.io.lock().unwrap().active_closes -= 1;
        self.fixture_close(request)
    }

    pub(super) fn fixture_close(&self, request: HandleRequest) -> Result<()> {
        if request.session != self.info.session {
            return Err(stale_fixture());
        }
        let mut io = self.io.lock().unwrap();
        io.handles.remove(&request.handle_id);
        io.closes.push(request.handle_id);
        Ok(())
    }

    pub(super) fn fixture_create(&self, request: CreateRequest) -> Result<MutationResult> {
        assert_eq!(request.session, self.info.session);
        let mut snapshot = self
            .io
            .lock()
            .unwrap()
            .creates
            .pop_front()
            .ok_or_else(stale_fixture)?;
        snapshot.entry.parent = request.parent;
        snapshot.entry.name = request.name;
        assert_eq!(snapshot.entry.kind, request.kind);
        Ok(MutationResult {
            item: self.pin(snapshot),
            source_directory: self.info.root.clone(),
            destination_directory: None,
            over_item: None,
        })
    }

    fn content(
        &self,
        incarnation: u64,
        occurrence: u64,
        sequence: u64,
        bytes: Vec<u8>,
    ) -> Snapshot {
        let mut snapshot = snapshot(50, occurrence, sequence);
        snapshot.native_incarnation = incarnation;
        snapshot.attributes.size = bytes.len() as u64;
        self.io.lock().unwrap().contents.insert(
            (50, incarnation),
            ReadResult {
                data: bytes,
                snapshot: snapshot.clone(),
            },
        );
        snapshot
    }
}

#[tokio::test]
async fn multiple_create_tokens_share_one_native_per_incarnation_and_isolate_attributes() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let old = fixture.content(70, 51, 20, vec![1; 78]);
    let old_id = bridge.retain_item(fixture.pin(old.clone())).unwrap();
    let new = fixture.content(71, 51, 21, vec![2; 90]);
    let mut alias = new.clone();
    alias.entry.occurrence_id = 52;
    // Two independent Create DTOs, as required for realized aliases. This
    // asserts Rust reuse; only actual FSKit can prove the repeated-Create reply.
    fixture.io.lock().unwrap().creates.extend([new, alias]);
    let first = bridge
        .create_item(
            root,
            "first".into(),
            EntryKind::File,
            AttributeUpdate::default(),
        )
        .await
        .unwrap();
    let first_id = bridge.retain_item(first.item.clone()).unwrap();
    let second = bridge
        .create_item(
            root,
            "second".into(),
            EntryKind::File,
            AttributeUpdate::default(),
        )
        .await
        .unwrap();
    let second_id = bridge.retain_item(second.item.clone()).unwrap();
    assert_ne!(first.item.retain_id, second.item.retain_id);
    assert_eq!(first_id, second_id);
    assert_ne!(old_id, first_id);
    assert_eq!(first.item.entry.file_id, old.entry.file_id);
    assert_eq!(
        bridge
            .select_snapshot(0, old.clone())
            .unwrap()
            .attributes
            .size,
        78
    );
    assert_eq!(
        bridge
            .select_snapshot(old_id, old.clone())
            .unwrap()
            .sequence,
        20
    );
    assert_eq!(
        bridge
            .select_snapshot(first_id, first.item.clone())
            .unwrap()
            .attributes
            .size,
        90
    );
    assert!(bridge.select_snapshot(old_id, first.item.clone()).is_err());
    bridge.drain_native_retains().await.unwrap();
    let pins = fixture.native_pins.lock().unwrap().clone();
    assert!(pins.contains_key(first.item.retain_id.as_ref().unwrap()));
    assert!(!pins.contains_key(second.item.retain_id.as_ref().unwrap()));
    assert_eq!(
        fixture
            .reclaimed
            .lock()
            .unwrap()
            .iter()
            .filter(|r| Some(&r.retain_id) == second.item.retain_id.as_ref())
            .count(),
        1
    );
    // A local metadata/content update in the same incarnation shares its native
    // identity and watermark. There is no hash/revision-derived incarnation.
    let mut local = first.item.clone();
    local.retain_id = None;
    local.entry.revision += 1;
    local.sequence = 22;
    local.attributes.size = 91;
    assert_eq!(
        bridge.retain_item(fixture.pin(local.clone())).unwrap(),
        first_id
    );
    bridge.select_snapshot(0, local).unwrap();
    assert_eq!(
        bridge
            .select_snapshot(first_id, first.item)
            .unwrap()
            .attributes
            .size,
        91
    );
    assert_eq!(
        bridge.select_snapshot(old_id, old).unwrap().attributes.size,
        78
    );
    bridge.drain_native_retains().await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn fixed_incarnation_reads_and_retire_gap_keep_new_native_handle_and_token() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let old = fixture.content(70, 51, 20, vec![1; 78]);
    let old = fixture.pin(old);
    let old_id = bridge.retain_item(old.clone()).unwrap();
    bridge.open_item(old_id, OpenMode::Read).await.unwrap();
    let new = fixture.content(71, 51, 21, vec![2; 90]);
    let new_id = bridge.retain_item(fixture.pin(new.clone())).unwrap();
    bridge.open_item(new_id, OpenMode::Read).await.unwrap();
    assert_eq!(
        bridge.get_item(old_id).await.unwrap().native_incarnation,
        70
    );
    assert_eq!(
        bridge.get_item(new_id).await.unwrap().native_incarnation,
        71
    );
    for (native, byte, size, incarnation) in [(old_id, 1, 78, 70), (new_id, 2, 90, 71)] {
        let read = bridge.read_item(native, 0, 128).await.unwrap();
        assert_eq!(read.data, vec![byte; size]);
        let selected = bridge.select_snapshot(native, read.snapshot).unwrap();
        assert_eq!(selected.native_incarnation, incarnation);
        assert_eq!(selected.attributes.size, size as u64);
    }
    assert_eq!(fixture.io.lock().unwrap().opens.len(), 2);
    // Reclaim passed on G0. Before any async cleanup runs, the same (F,G0)
    // receives a fresh native ID and handle. Repeated retirement stays harmless.
    bridge.retire_item(old_id).unwrap();
    bridge.retire_item(old_id).unwrap();
    assert!(bridge.retain_item(old.clone()).is_err());
    let next = fixture.pin(old.clone());
    let next_id = bridge.retain_item(next.clone()).unwrap();
    assert_ne!(next_id, old_id);
    assert_ne!(next_id, new_id);
    bridge.open_item(next_id, OpenMode::Read).await.unwrap();
    let requests = fixture.io.lock().unwrap().opens.clone();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].target, requests[2].target);
    assert_ne!(requests[0].handle_id, requests[2].handle_id);
    let (seen, release) = fixture.hold_reclaim();
    let cleanup = {
        let bridge = bridge.clone();
        tokio::spawn(async move { bridge.reclaim_item(old_id).await })
    };
    let releasing = seen.await.unwrap();
    assert_eq!(Some(&releasing.retain_id), old.retain_id.as_ref());
    assert_eq!(releasing.target.native_incarnation, 70);
    assert_eq!(
        bridge.read_item(next_id, 0, 128).await.unwrap().data,
        vec![1; 78]
    );
    assert_eq!(
        bridge.read_item(new_id, 0, 128).await.unwrap().data,
        vec![2; 90]
    );
    release.send(Ok(())).unwrap();
    cleanup.await.unwrap().unwrap();
    let fresh_alias = fixture.pin(old);
    assert_eq!(bridge.retain_item(fresh_alias).unwrap(), next_id);
    bridge.drain_native_retains().await.unwrap();
    assert!(
        fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(next.retain_id.as_ref().unwrap())
    );
    assert_eq!(
        fixture.io.lock().unwrap().closes,
        vec![requests[0].handle_id.clone()]
    );
    assert_eq!(
        bridge.read_item(next_id, 0, 128).await.unwrap().data,
        vec![1; 78]
    );
    // Close releases handle UUIDs without retiring the still-live native item.
    bridge.close_item(next_id).await.unwrap();
    bridge.open_item(next_id, OpenMode::Read).await.unwrap();
    let requests = fixture.io.lock().unwrap().opens.clone();
    assert_eq!(requests.len(), 4);
    assert_ne!(requests[2].handle_id, requests[3].handle_id);
    assert_eq!(bridge.retain_item(next).unwrap(), next_id);
    bridge.close_item(next_id).await.unwrap();
    bridge.close_item(new_id).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn native_get_open_and_read_reject_new_incarnation_echo() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let old = fixture.content(70, 51, 20, vec![1; 78]);
    let native = bridge.retain_item(fixture.pin(old)).unwrap();
    fixture.io.lock().unwrap().wrong_incarnation = Some(71);
    assert!(matches!(
        bridge.get_item(native).await,
        Err(MountError::Failure {
            code: FailureCode::Stale,
            ..
        })
    ));
    assert!(matches!(
        bridge.open_item(native, OpenMode::Read).await,
        Err(MountError::Failure {
            code: FailureCode::Stale,
            ..
        })
    ));
    fixture.io.lock().unwrap().wrong_incarnation = None;
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    // Keep an existing write handle so read reaches the read-response check,
    // instead of rejecting the repeated read-open response first.
    bridge.open_item(native, OpenMode::Write).await.unwrap();
    fixture.io.lock().unwrap().wrong_incarnation = Some(71);
    assert!(matches!(
        bridge.read_item(native, 0, 128).await,
        Err(MountError::Failure {
            code: FailureCode::Stale,
            ..
        })
    ));
    fixture.io.lock().unwrap().wrong_incarnation = None;
    assert_eq!(
        bridge.read_item(native, 0, 128).await.unwrap().data,
        vec![1; 78]
    );
    bridge.close_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn failed_write_open_keeps_active_reader_and_reuses_pending_write_id() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let content = fixture.content(70, 51, 20, b"warm-cached-bytes".to_vec());
    let native = bridge.retain_item(fixture.pin(content)).unwrap();

    // Open and read cleanly on the read handle.
    assert_eq!(
        bridge.read_item(native, 0, 64).await.unwrap().data,
        b"warm-cached-bytes"
    );

    // Inject a transient remote outage on write open.
    fixture.io.lock().unwrap().fail_write_open = Some(MountError::new(
        FailureCode::Unavailable,
        "remote read peer unavailable",
    ));
    assert!(matches!(
        bridge.open_item(native, OpenMode::Write).await,
        Err(MountError::Failure {
            code: FailureCode::Unavailable,
            ..
        })
    ));

    // Pending failed write handle must NOT displace the active read handle on read or flush.
    assert_eq!(
        bridge.read_item(native, 0, 64).await.unwrap().data,
        b"warm-cached-bytes"
    );
    bridge.flush_item(native).await.unwrap();

    // Retrying write open after recovery reuses the same pending handle UUID and succeeds.
    fixture.io.lock().unwrap().fail_write_open = None;
    bridge.open_item(native, OpenMode::Write).await.unwrap();
    let write_ids: Vec<String> = fixture
        .io
        .lock()
        .unwrap()
        .opens
        .iter()
        .filter(|req| req.mode == OpenMode::Write)
        .map(|req| req.handle_id.clone())
        .collect();
    assert_eq!(write_ids.len(), 2);
    assert_eq!(write_ids[0], write_ids[1]);

    // Now that write is confirmed open, flush and close drain cleanly.
    bridge.flush_item(native).await.unwrap();
    bridge.close_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn exact_callback_operands_roundtrip_and_cannot_rebind_either_incarnation() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let client = server.client();
    let mut begin = request(fixture.info.session.clone());
    begin.actual = ActualCallback::Rename {
        file_id: 50,
        native_incarnation: 71,
        source_parent: 2,
        source_name: "temporary".into(),
        destination_parent: 2,
        destination_name: "alias".into(),
        over_file_id: Some(50),
        over_native_incarnation: Some(70),
    };
    client.begin_callback(begin.clone()).await.unwrap();
    assert_eq!(
        fixture
            .slots
            .lock()
            .unwrap()
            .get(&begin.reply_id)
            .unwrap()
            .payload,
        begin
    );
    for changed_source in [false, true] {
        let mut changed = begin.clone();
        let ActualCallback::Rename {
            native_incarnation,
            over_native_incarnation,
            ..
        } = &mut changed.actual
        else {
            unreachable!()
        };
        if changed_source {
            *native_incarnation += 1;
        } else {
            *over_native_incarnation = Some(69);
        }
        assert!(matches!(
            client.begin_callback(changed).await,
            Err(MountError::Failure {
                code: FailureCode::Conflict,
                ..
            })
        ));
    }
    assert_eq!(fixture.begins.load(Ordering::SeqCst), 1);
    client
        .complete_callback(CompleteCallbackRequest {
            begin,
            outcome: NativeReplyOutcome::Replied,
        })
        .await
        .unwrap();
    fixture.await_drained(1).await;
    client.close_transport().await;
    server.close().await;
}

#[tokio::test]
async fn callback_wrong_source_or_over_incarnation_replies_failure_and_drains_its_token() {
    for wrong_source in [false, true] {
        let mut delivered = delivery();
        let CallbackDelivery::Applied {
            mutation, entry, ..
        } = &mut delivered
        else {
            unreachable!()
        };
        let mut over = snapshot(10, 22, 3);
        over.native_incarnation = 11;
        if wrong_source {
            mutation.item.native_incarnation = 12;
            *entry = Some(Box::new(mutation.item.clone()));
        } else {
            over.native_incarnation = 12;
        }
        mutation.over_item = Some(over);
        let token = mutation.item.retain_id.clone().unwrap();
        let fixture = Fixture::new(delivered);
        let server = Server::start(fixture.clone()).await;
        let bridge = MountBridge::new(server.client(), fixture.info.clone());
        let mut begin = request(fixture.info.session.clone());
        begin.actual = ActualCallback::Rename {
            file_id: 10,
            native_incarnation: 10,
            source_parent: 2,
            source_name: "temporary".into(),
            destination_parent: 2,
            destination_name: "alias".into(),
            over_file_id: Some(10),
            over_native_incarnation: Some(11),
        };
        let (native, seen, exit) = NativeGate::new();
        let task = bridge
            .callback(begin.ticket, begin.actual, native.clone())
            .unwrap();
        let CallbackDelivery::Failed { error } = seen.await.unwrap() else {
            panic!("a different native incarnation must never reach the native success reply")
        };
        let MountError::Failure {
            code,
            message,
            resource,
        } = &error;
        assert_eq!(*code, FailureCode::Stale);
        assert_eq!(
            *resource,
            Some(ResourceDiagnostic::at(ResourceSite::BridgeOther))
        );
        assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
        // The negative block completed correctly. The invalid fetched native
        // binding must still fail the task, Complete and session independently.
        exit.send(Ok(())).unwrap();
        assert_eq!(task.wait().await, Err(error.clone()));
        fixture.await_drained(1).await;
        assert_eq!(native.calls.load(Ordering::SeqCst), 1);
        assert!(native.completed.load(Ordering::SeqCst));
        assert!(!fixture.native_pins.lock().unwrap().contains_key(&token));
        assert_eq!(
            fixture
                .reclaimed
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.retain_id == token)
                .count(),
            1
        );
        assert_eq!(
            fixture
                .slots
                .lock()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .outcome,
            Some(NativeReplyOutcome::Failed {
                // Diagnostics belong to the native delivery. The remote
                // Complete outcome carries exactly the business code and text.
                error: MountError::new(code.clone(), message.clone())
            })
        );
        assert_eq!(bridge.detach().await, Err(error));
        server.close().await;
    }
}

#[test]
fn nonzero_incarnations_and_paired_over_operands_are_required() {
    let mut actual = ActualCallback::Rename {
        file_id: 50,
        native_incarnation: 71,
        source_parent: 2,
        source_name: "temporary".into(),
        destination_parent: 2,
        destination_name: "alias".into(),
        over_file_id: Some(50),
        over_native_incarnation: None,
    };
    assert!(actual.validate().is_err());
    let ActualCallback::Rename {
        over_native_incarnation,
        ..
    } = &mut actual
    else {
        unreachable!()
    };
    *over_native_incarnation = Some(70);
    assert!(actual.validate().is_ok());
    let mut snapshot = snapshot(50, 51, 20);
    snapshot.native_incarnation = 0;
    assert!(snapshot.validate().is_err());
    snapshot.native_incarnation = 71;
    assert!(snapshot.validate().is_ok());

    // Lazy generations keep the logical DirectoryKey's FileId while assigning
    // a fresh native incarnation. Both identifiers must still be nonzero.
    snapshot.entry.kind = EntryKind::Directory;
    snapshot.native_incarnation = 0;
    assert!(snapshot.validate().is_err());
    snapshot.native_incarnation = 71;
    assert!(snapshot.validate().is_ok());
    snapshot.native_incarnation = 50;
    assert!(snapshot.validate().is_ok());

    // Links retain their original identity rule; allowing independent file
    // and directory incarnations must not widen either link kind's contract.
    for (kind, target) in [
        (EntryKind::CycleLink, ".."),
        (
            EntryKind::GenerationLink,
            ".weft-publish-generation-00000000-0000-0000-0000-000000000001",
        ),
    ] {
        snapshot.entry.link_target = Some(target.into());
        snapshot.entry.kind = kind;
        snapshot.native_incarnation = 0;
        assert!(snapshot.validate().is_err());
        snapshot.native_incarnation = 71;
        assert!(snapshot.validate().is_err());
        snapshot.native_incarnation = 50;
        assert!(snapshot.validate().is_ok());
    }
}

#[tokio::test]
async fn read_item_reuses_open_handle_across_chunks_and_runs_reads_concurrently() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let payload: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    let file = fixture.content(70, 51, 20, payload.clone());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();

    bridge.open_item(native, OpenMode::Read).await.unwrap();
    assert_eq!(fixture.io.lock().unwrap().open_calls, 1);

    // Multi-chunk reads must reuse the open handle with zero redundant Open RPCs.
    for chunk in 0..4u64 {
        let offset = chunk * 256;
        let result = bridge.read_item(native, offset, 256).await.unwrap();
        assert_eq!(
            result.data.as_slice(),
            &payload[offset as usize..(offset as usize + 256)]
        );
    }
    assert_eq!(
        fixture.io.lock().unwrap().open_calls,
        1,
        "multi-chunk read_item must reuse the open handle without extra Open RPCs"
    );

    // Concurrent reads on the same open file must not serialize on item.io.
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = Some(0);
        io.read_gate = Some(gate.clone());
        io.read_entered = Some(entered_tx);
    }
    let slow = {
        let bridge = bridge.clone();
        tokio::spawn(async move { bridge.read_item(native, 0, 256).await })
    };
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), entered_rx.recv())
            .await
            .unwrap(),
        Some(0)
    );
    let fast = tokio::time::timeout(Duration::from_secs(5), bridge.read_item(native, 256, 256))
        .await
        .expect("second read on the same file blocked behind first read")
        .unwrap();
    assert_eq!(fast.data.as_slice(), &payload[256..512]);
    assert_eq!(fixture.io.lock().unwrap().open_calls, 1);

    gate.notify_waiters();
    assert_eq!(
        slow.await.unwrap().unwrap().data.as_slice(),
        &payload[..256]
    );
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = None;
        io.read_gate = None;
        io.read_entered = None;
    }
    bridge.close_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn read_item_racing_close_item_never_resurrects_or_leaks_a_handle() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let file = fixture.content(70, 51, 20, b"no-handle-resurrection".to_vec());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();

    bridge.open_item(native, OpenMode::Read).await.unwrap();
    assert_eq!(fixture.io.lock().unwrap().open_calls, 1);
    assert_eq!(fixture.io.lock().unwrap().handles.len(), 1);

    // Hold close on the server so a racing read_item queues behind item.io while close is in flight.
    let (close_entered_tx, close_entered_rx) = oneshot::channel();
    let (close_release_tx, close_release_rx) = oneshot::channel();
    fixture.io.lock().unwrap().close_gate = Some((close_entered_tx, close_release_rx));

    let closing = {
        let bridge = bridge.clone();
        tokio::spawn(async move { bridge.close_item(native).await })
    };
    tokio::time::timeout(Duration::from_secs(5), close_entered_rx)
        .await
        .unwrap()
        .unwrap();

    let racing_read = {
        let bridge = bridge.clone();
        tokio::spawn(async move { bridge.read_item(native, 0, 16).await })
    };
    tokio::task::yield_now().await;

    close_release_tx.send(()).unwrap();
    closing.await.unwrap().unwrap();
    let race_result = racing_read.await.unwrap();
    assert!(
        matches!(
            race_result,
            Err(MountError::Failure {
                code: FailureCode::Conflict,
                ..
            })
        ),
        "expected Conflict for read racing close_item, got {race_result:?}"
    );

    // Calling read_item again after close_item without open_item must also never reopen.
    assert!(matches!(
        bridge.read_item(native, 0, 16).await,
        Err(MountError::Failure {
            code: FailureCode::Conflict,
            ..
        })
    ));
    assert_eq!(fixture.io.lock().unwrap().open_calls, 1);
    assert!(
        fixture.io.lock().unwrap().handles.is_empty(),
        "racing read_item resurrected a leaked host handle"
    );

    // An explicit new open_item re-enables reads cleanly.
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    assert_eq!(fixture.io.lock().unwrap().open_calls, 2);
    assert_eq!(
        bridge.read_item(native, 0, 64).await.unwrap().data,
        b"no-handle-resurrection"
    );
    assert_eq!(fixture.io.lock().unwrap().open_calls, 2);

    bridge.close_item(native).await.unwrap();
    assert!(fixture.io.lock().unwrap().handles.is_empty());
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn saturated_bridge_reads_never_block_metadata_or_close_item() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let file = fixture.content(70, 51, 20, b"saturated-read-lane-bytes".to_vec());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();
    bridge.open_item(native, OpenMode::Read).await.unwrap();

    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = None;
        io.read_gate = Some(gate.clone());
        io.read_entered = Some(entered_tx);
    }

    let mut readers = Vec::with_capacity(MAX_READ_OPERATIONS);
    for _ in 0..MAX_READ_OPERATIONS {
        let bridge = bridge.clone();
        readers.push(tokio::spawn(async move {
            bridge.read_item(native, 0, 16).await
        }));
    }
    for _ in 0..MAX_READ_OPERATIONS {
        tokio::time::timeout(Duration::from_secs(5), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
    }

    // The 65th concurrent read rejects on the read lane with Capacity.
    let MountError::Failure { code, resource, .. } =
        bridge.read_item(native, 0, 16).await.unwrap_err();
    assert_eq!(code, FailureCode::Capacity);
    assert_eq!(
        resource,
        Some(ResourceDiagnostic {
            site: ResourceSite::BridgeReadPending,
            used: MAX_READ_OPERATIONS as u64,
            limit: MAX_READ_OPERATIONS as u64,
            reserved: 0,
        })
    );

    // Metadata operations and close_item on the cleanup/completion lane succeed!
    let looked = tokio::time::timeout(
        Duration::from_secs(5),
        bridge.lookup_item(root, "entry".into()),
    )
    .await
    .unwrap()
    .unwrap();
    bridge.select_snapshot(0, looked).unwrap();
    bridge.drain_native_retains().await.unwrap();

    let got = tokio::time::timeout(Duration::from_secs(5), bridge.get_item(native))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.native_incarnation, 70);

    let lease = tokio::time::timeout(Duration::from_secs(5), bridge.begin_directory(root, 0, 0))
        .await
        .unwrap()
        .unwrap();
    let page = tokio::time::timeout(
        Duration::from_secs(5),
        bridge.enumerate_item(root, lease.clone(), 0, 0, false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(page.entries.len(), 128);
    bridge.end_directory(lease).await.unwrap();

    // close_item runs on owned_cleanup + completion transport without blocking behind reads.
    tokio::time::timeout(Duration::from_secs(5), bridge.close_item(native))
        .await
        .expect("close_item blocked behind saturated reads")
        .unwrap();

    gate.notify_waiters();
    for reader in readers {
        let _ = reader.await.unwrap();
    }
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn dropping_readonly_bridge_futures_cancels_server_rpcs_and_frees_slots() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let file = fixture.content(70, 51, 20, b"cancellable-bridge-read".to_vec());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();
    bridge.open_item(native, OpenMode::Read).await.unwrap();

    // Part A: Dropping read_item cancels the Connect HTTP/2 RPC on the server.
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_gate = Some(gate.clone());
        io.read_entered = Some(entered_tx);
        io.read_dropped = Some(dropped_tx);
    }
    let mut reading = Box::pin(bridge.read_item(native, 0, 16));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut reading => panic!("stalled read completed unexpectedly: {res:?}"),
            entered = entered_rx.recv() => assert_eq!(entered, Some(0)),
        }
    })
    .await
    .unwrap();
    drop(reading);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), dropped_rx.recv())
            .await
            .expect("dropping read_item did not cancel server-side Connect RPC"),
        Some(0)
    );
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_gate = None;
        io.read_entered = None;
        io.read_dropped = None;
    }

    // Part B: Dropping pure read-only get_item cancels the server RPC and frees metadata slot.
    let (get_entered_tx, get_entered_rx) = oneshot::channel();
    let (get_dropped_tx, get_dropped_rx) = oneshot::channel();
    fixture.io.lock().unwrap().get_hold = Some((get_entered_tx, get_dropped_tx));
    let mut getting = Box::pin(bridge.get_item(native));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut getting => panic!("stalled get completed unexpectedly: {res:?}"),
            res = get_entered_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    drop(getting);
    tokio::time::timeout(Duration::from_secs(5), get_dropped_rx)
        .await
        .expect("dropping get_item did not cancel server-side Connect RPC")
        .unwrap();

    // Detach succeeds cleanly only when pending, read_pending, cleanup_pending,
    // and retain_reservations have all drained to zero.
    bridge.close_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn cancelling_lookup_item_preserves_and_reclaims_host_retain() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let baseline_pins = fixture.native_pins.lock().unwrap().len();

    // Subcase A: Caller drops lookup_item while server lookup is still in flight.
    // The metadata lane slot frees immediately, and once the server allocates and
    // returns its retain token, the owned handoff task automatically reclaims it.
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    fixture.io.lock().unwrap().lookup_gate = Some((entered_tx, release_rx));
    let mut looking = Box::pin(bridge.lookup_item(root, "cancelled-inflight".into()));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut looking => panic!("stalled lookup completed unexpectedly: {res:?}"),
            res = entered_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    drop(looking);

    // Metadata lane slot is released immediately while lookup finishes in background.
    assert_eq!(bridge.get_item(root).await.unwrap().entry.file_id, 2);

    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let reclaimed = fixture.reclaimed.lock().unwrap().len();
            let pins = fixture.native_pins.lock().unwrap().len();
            if reclaimed == 1 && pins == baseline_pins {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled lookup leaked host retain token");

    // Subcase B: Server replies and buffers LookupHandoff into the oneshot BEFORE
    // the caller drops lookup_item without polling it again. LookupHandoff::drop
    // must still trigger release_snapshot + retain drain cleanly.
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    fixture.io.lock().unwrap().lookup_gate = Some((entered_tx, release_rx));
    let mut buffered = Box::pin(bridge.lookup_item(root, "cancelled-buffered".into()));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut buffered => panic!("stalled lookup completed unexpectedly: {res:?}"),
            res = entered_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    // At this point the sole await in lookup_item is the handoff receiver.
    // Observe that receiver waking without polling and consuming its value.
    struct HandoffWake(Notify);
    impl std::task::Wake for HandoffWake {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }
    let ready = Arc::new(HandoffWake(Notify::new()));
    let waker = std::task::Waker::from(ready.clone());
    assert!(
        buffered
            .as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), ready.0.notified())
        .await
        .unwrap();
    assert_eq!(fixture.native_pins.lock().unwrap().len(), baseline_pins + 1);
    drop(buffered);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let reclaimed = fixture.reclaimed.lock().unwrap().len();
            let pins = fixture.native_pins.lock().unwrap().len();
            if reclaimed == 2 && pins == baseline_pins {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping buffered LookupHandoff leaked host retain token");

    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn dirty_write_handle_reads_stay_serialized_per_item() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let payload: Vec<u8> = (0..1024u32).map(|index| (index % 251) as u8).collect();
    let file = fixture.content(70, 51, 20, payload.clone());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();
    bridge.open_item(native, OpenMode::Write).await.unwrap();

    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = Some(0);
        io.read_gate = Some(gate.clone());
        io.read_entered = Some(entered_tx);
        io.read_dropped = Some(dropped_tx);
    }

    let mut first = Box::pin(bridge.read_item(native, 0, 256));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut first => panic!("stalled dirty read completed unexpectedly: {res:?}"),
            entered = entered_rx.recv() => assert_eq!(entered, Some(0)),
        }
    })
    .await
    .unwrap();

    let mut second = Box::pin(bridge.read_item(native, 256, 256));
    assert!(futures::poll!(&mut second).is_pending());
    bridge.assert_serialized_reads(native);

    // Cancelling the first dirty read drops item.io immediately, unblocking the second read.
    drop(first);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), dropped_rx.recv())
            .await
            .unwrap(),
        Some(0)
    );
    let second_result = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second_result.data.as_slice(), &payload[256..512]);

    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = None;
        io.read_gate = None;
        io.read_entered = None;
        io.read_dropped = None;
    }
    bridge.close_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn cleanup_burst_exceeding_1024_never_rejects_with_capacity_and_isolates_reclaims() {
    const BURST: usize = 1100;
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let root = bridge
        .retain_item(bridge.root_item().await.unwrap())
        .unwrap();
    let lease = bridge.begin_directory(root, 0, 0).await.unwrap();

    let mut close_targets = Vec::with_capacity(BURST);
    for index in 0..BURST as u64 {
        let file_id = 1000 + index;
        let incarnation = 2000 + index;
        let occurrence = 3000 + index;
        let mut snap = snapshot(file_id, occurrence, 10 + index);
        snap.native_incarnation = incarnation;
        snap.attributes.size = 4;
        fixture.io.lock().unwrap().contents.insert(
            (file_id, incarnation),
            ReadResult {
                data: b"data".to_vec(),
                snapshot: snap.clone(),
            },
        );
        let native = bridge.retain_item(fixture.pin(snap)).unwrap();
        bridge.open_item(native, OpenMode::Read).await.unwrap();
        close_targets.push(native);
    }
    let reclaim_snap = {
        let mut snap = snapshot(9999, 9999, 9999);
        snap.native_incarnation = 9999;
        snap
    };
    let reclaim_target = bridge.retain_item(fixture.pin(reclaim_snap)).unwrap();

    let (release_tx, release_rx) = tokio::sync::watch::channel(false);
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.close_release = Some(release_rx);
        io.close_entered = Some(entered_tx);
    }

    let mut closes = Vec::with_capacity(BURST);
    for native in close_targets {
        let bridge = bridge.clone();
        closes.push(tokio::spawn(async move { bridge.close_item(native).await }));
    }
    // Wait until the full close concurrency lane (64) is saturated on the server.
    for _ in 0..64 {
        tokio::time::timeout(Duration::from_secs(5), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
    }

    // While 1,100 closes are admitted (64 active + 1,036 queued), reclaim_item and
    // end_directory stay isolated on their own lanes and succeed immediately.
    tokio::time::timeout(Duration::from_secs(5), bridge.reclaim_item(reclaim_target))
        .await
        .expect("reclaim_item blocked behind close burst")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), bridge.end_directory(lease))
        .await
        .expect("end_directory blocked behind close burst")
        .unwrap();

    // Release the watch barrier so all 1,100 closes drain cleanly with zero Capacity errors.
    fixture.io.lock().unwrap().close_release = None;
    release_tx.send_replace(true);
    for task in closes {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    {
        let io = fixture.io.lock().unwrap();
        assert_eq!(io.closes.len(), BURST);
        assert!(io.handles.is_empty());
        assert!(
            io.peak_closes <= 64,
            "close concurrency exceeded bound: {}",
            io.peak_closes
        );
    }

    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn cancelling_lazy_read_open_frees_item_io_and_reconciles_pending_handle() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());

    // Subcase A: Cancel lazy read Open while in flight, then verify the read-lane
    // slot is freed immediately and close_item reconciles & closes the host handle.
    let helper_snap = {
        let mut snap = snapshot(49, 50, 19);
        snap.native_incarnation = 69;
        snap.attributes.size = 4;
        fixture.io.lock().unwrap().contents.insert(
            (49, 69),
            ReadResult {
                data: b"help".to_vec(),
                snapshot: snap.clone(),
            },
        );
        snap
    };
    let helper = bridge.retain_item(fixture.pin(helper_snap)).unwrap();
    bridge.open_item(helper, OpenMode::Read).await.unwrap();
    let helper_gate = Arc::new(Notify::new());
    let (helper_entered_tx, mut helper_entered_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = Some(0);
        io.read_gate = Some(helper_gate.clone());
        io.read_entered = Some(helper_entered_tx);
    }
    let mut held_reads = Vec::with_capacity(MAX_READ_OPERATIONS - 1);
    for _ in 0..(MAX_READ_OPERATIONS - 1) {
        let bridge = bridge.clone();
        held_reads.push(tokio::spawn(
            async move { bridge.read_item(helper, 0, 4).await },
        ));
    }
    for _ in 0..(MAX_READ_OPERATIONS - 1) {
        tokio::time::timeout(Duration::from_secs(5), helper_entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
    }

    let file_a = fixture.content(70, 51, 20, b"lazy-open-close-reconcile".to_vec());
    let native_a = bridge.retain_item(fixture.pin(file_a)).unwrap();
    let (open_entered_tx, open_entered_rx) = oneshot::channel();
    let (open_release_tx, open_release_rx) = oneshot::channel();
    fixture.io.lock().unwrap().open_gate = Some((open_entered_tx, open_release_rx));

    // This lazy read takes the final (64th) read-lane slot.
    let mut reading_a = Box::pin(bridge.read_item(native_a, 0, 16));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut reading_a => panic!("stalled lazy read open completed: {res:?}"),
            res = open_entered_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    // Dropping reading_a must immediately wake and exit the read worker, freeing
    // the 64th read-lane slot while Open is still stalled on the server.
    drop(reading_a);
    let freed_slot_read = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match bridge.read_item(helper, 1, 3).await {
                Ok(result) => return result,
                Err(MountError::Failure {
                    code: FailureCode::Capacity,
                    ..
                }) => tokio::task::yield_now().await,
                Err(other) => panic!("unexpected error waiting for freed read slot: {other:?}"),
            }
        }
    })
    .await
    .expect("read-lane slot was not released when cancelling lazy read Open");
    assert_eq!(freed_slot_read.data, b"elp");

    helper_gate.notify_waiters();
    for reader in held_reads {
        reader.await.unwrap().unwrap();
    }
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = None;
        io.read_gate = None;
        io.read_entered = None;
    }
    bridge.close_item(helper).await.unwrap();
    let closes_before_a = fixture.io.lock().unwrap().closes.len();

    // Start close_item while Open is still in flight; it must wait for reconciliation
    // and ensure the lazily opened host handle is closed with zero leak.
    let mut closing_a = Box::pin(bridge.close_item(native_a));
    assert!(futures::poll!(&mut closing_a).is_pending());
    open_release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), closing_a)
        .await
        .unwrap()
        .unwrap();
    assert!(
        fixture.io.lock().unwrap().handles.is_empty(),
        "cancelled lazy read Open leaked host handle after close_item"
    );
    assert_eq!(fixture.io.lock().unwrap().closes.len(), closes_before_a + 1);

    // Subcase B: Cancel lazy read Open WITHOUT close_item; reconciler adopts the
    // handle into io.read so a follow-up read reuses it without another Open RPC.
    let mut snap_b = snapshot(51, 52, 21);
    snap_b.native_incarnation = 71;
    snap_b.attributes.size = 17;
    fixture.io.lock().unwrap().contents.insert(
        (51, 71),
        ReadResult {
            data: b"lazy-open-adopted".to_vec(),
            snapshot: snap_b.clone(),
        },
    );
    let native_b = bridge.retain_item(fixture.pin(snap_b)).unwrap();
    let (open_entered_tx, open_entered_rx) = oneshot::channel();
    let (open_release_tx, open_release_rx) = oneshot::channel();
    fixture.io.lock().unwrap().open_gate = Some((open_entered_tx, open_release_rx));
    let mut reading_b = Box::pin(bridge.read_item(native_b, 0, 17));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut reading_b => panic!("stalled lazy read open completed: {res:?}"),
            res = open_entered_rx => res.unwrap(),
        }
    })
    .await
    .unwrap();
    drop(reading_b);
    open_release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.io.lock().unwrap().handles.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let open_calls_before = fixture.io.lock().unwrap().open_calls;
    let read_b = bridge.read_item(native_b, 0, 17).await.unwrap();
    assert_eq!(read_b.data, b"lazy-open-adopted");
    assert_eq!(
        fixture.io.lock().unwrap().open_calls,
        open_calls_before,
        "reconciled lazy handle should be adopted and reused without extra Open"
    );
    bridge.close_item(native_b).await.unwrap();
    assert!(fixture.io.lock().unwrap().handles.is_empty());

    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn failed_reopen_after_close_preserves_closed_state_and_blocks_lazy_read() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let file = fixture.content(70, 51, 20, b"failed-reopen-stays-closed".to_vec());
    let native = bridge.retain_item(fixture.pin(file)).unwrap();

    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();

    // Failed read reopen must keep io.closed = true.
    fixture.io.lock().unwrap().fail_read_open = Some(MountError::new(
        FailureCode::PermissionDenied,
        "denied reopen",
    ));
    assert!(matches!(
        bridge.open_item(native, OpenMode::Read).await,
        Err(MountError::Failure {
            code: FailureCode::PermissionDenied,
            ..
        })
    ));
    fixture.io.lock().unwrap().fail_read_open = None;

    let open_calls = fixture.io.lock().unwrap().open_calls;
    assert!(matches!(
        bridge.read_item(native, 0, 16).await,
        Err(MountError::Failure {
            code: FailureCode::Conflict,
            ..
        })
    ));
    assert_eq!(
        fixture.io.lock().unwrap().open_calls,
        open_calls,
        "read_item must not lazily reopen after a failed open_item"
    );

    // Failed write reopen must also keep io.closed = true.
    fixture.io.lock().unwrap().fail_write_open = Some(MountError::new(
        FailureCode::PermissionDenied,
        "denied write reopen",
    ));
    assert!(matches!(
        bridge.open_item(native, OpenMode::Write).await,
        Err(MountError::Failure {
            code: FailureCode::PermissionDenied,
            ..
        })
    ));
    fixture.io.lock().unwrap().fail_write_open = None;
    let open_calls = fixture.io.lock().unwrap().open_calls;
    assert!(matches!(
        bridge.read_item(native, 0, 16).await,
        Err(MountError::Failure {
            code: FailureCode::Conflict,
            ..
        })
    ));
    assert_eq!(fixture.io.lock().unwrap().open_calls, open_calls);

    // A subsequent successful open_item clears io.closed and re-enables reads.
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    assert_eq!(
        bridge.read_item(native, 0, 64).await.unwrap().data,
        b"failed-reopen-stays-closed"
    );
    bridge.close_item(native).await.unwrap();
    assert!(fixture.io.lock().unwrap().handles.is_empty());
    bridge.detach().await.unwrap();
    server.close().await;
}

fn mapped_file(fixture: &Fixture) -> Snapshot {
    let mut file = fixture.content(70, 51, 20, b"verified page".to_vec());
    file.entry.file = Some(ItemFile {
        hash: "a".repeat(64),
        size: file.attributes.size,
        media_type: "application/octet-stream".into(),
    });
    fixture
        .io
        .lock()
        .unwrap()
        .contents
        .get_mut(&(50, 70))
        .unwrap()
        .snapshot = file.clone();
    file
}

#[tokio::test]
async fn kernel_pages_after_close_use_independent_exact_version_readers() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let native = bridge
        .retain_item(fixture.pin(mapped_file(&fixture)))
        .unwrap();
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    assert_eq!(
        bridge
            .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 0, 8)
            .await
            .unwrap()
            .data,
        b"verified"
    );
    bridge.close_item(native).await.unwrap();
    let old = fixture.io.lock().unwrap().closes[0].clone();
    for (offset, bytes) in [(9, b"page".as_slice()), (0, b"verified page"), (13, b"")] {
        assert_eq!(
            bridge
                .read_kernel_item(
                    native,
                    bridge.kernel_paging_epoch(native).unwrap(),
                    offset,
                    64
                )
                .await
                .unwrap()
                .data,
            bytes
        );
        assert!(bridge.read_item(native, 0, 8).await.is_err());
        let io = fixture.io.lock().unwrap();
        assert!(io.handles.is_empty());
        let opened = io.opens.last().unwrap();
        assert_eq!(opened.mode, OpenMode::Read);
        assert_ne!(opened.handle_id, old);
        assert_eq!(io.closes.last(), Some(&opened.handle_id));
    }
    fixture.io.lock().unwrap().fail_read_open = Some(MountError::new(
        FailureCode::PermissionDenied,
        "no longer allowed",
    ));
    assert!(matches!(
        bridge
            .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 0, 5)
            .await,
        Err(MountError::Failure {
            code: FailureCode::PermissionDenied,
            ..
        })
    ));
    {
        let mut io = fixture.io.lock().unwrap();
        io.fail_read_open = None;
        io.contents
            .get_mut(&(50, 70))
            .unwrap()
            .snapshot
            .entry
            .file
            .as_mut()
            .unwrap()
            .hash = "b".repeat(64);
    }
    assert!(matches!(
        bridge
            .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 0, 5)
            .await,
        Err(MountError::Failure {
            code: FailureCode::Stale,
            ..
        })
    ));
    assert!(fixture.io.lock().unwrap().handles.is_empty());
    bridge.open_item(native, OpenMode::Write).await.unwrap();
    bridge.close_item(native).await.unwrap();
    assert!(
        bridge
            .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 0, 5)
            .await
            .is_err()
    );
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();
    bridge.retire_item(native).unwrap();
    assert!(
        bridge
            .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 0, 5)
            .await
            .is_err()
    );
    bridge.reclaim_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn cancelled_kernel_page_releases_its_temporary_handle_before_reclaim() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let native = bridge
        .retain_item(fixture.pin(mapped_file(&fixture)))
        .unwrap();
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();

    let helper = bridge
        .retain_item(fixture.pin(fixture.content(71, 52, 21, b"available".to_vec())))
        .unwrap();
    bridge.open_item(helper, OpenMode::Read).await.unwrap();
    let gate = Arc::new(Notify::new());
    let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_entered = Some(tx);
        io.read_gate = Some(gate.clone());
        io.read_hold_offset = Some(0);
    }
    let mut held = Vec::new();
    for _ in 1..MAX_READ_OPERATIONS {
        let bridge = bridge.clone();
        held.push(tokio::spawn(
            async move { bridge.read_item(helper, 0, 1).await },
        ));
    }
    for _ in 1..MAX_READ_OPERATIONS {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), requests.recv())
                .await
                .unwrap(),
            Some(0)
        );
    }
    let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let (closed_tx, mut closed) = tokio::sync::mpsc::unbounded_channel();
    let (release, rx) = tokio::sync::watch::channel(false);
    {
        let mut io = fixture.io.lock().unwrap();
        io.read_hold_offset = Some(9);
        io.read_gate = Some(Arc::new(Notify::new()));
        io.read_entered = Some(entered_tx);
        io.close_entered = Some(closed_tx);
        io.close_release = Some(rx);
    }
    let consumer = tokio::spawn({
        let bridge = bridge.clone();
        async move {
            bridge
                .read_kernel_item(native, bridge.kernel_paging_epoch(native).unwrap(), 9, 4)
                .await
        }
    });
    let limit = Duration::from_secs(5);
    assert_eq!(
        tokio::time::timeout(limit, entered.recv()).await.unwrap(),
        Some(9)
    );
    consumer.abort();
    assert!(consumer.await.unwrap_err().is_cancelled());
    let closing = tokio::time::timeout(limit, closed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(fixture.io.lock().unwrap().handles.contains_key(&closing));
    assert_eq!(bridge.read_item(helper, 1, 1).await.unwrap().data, b"v");
    gate.notify_waiters();
    for h in held {
        h.await.unwrap().unwrap();
    }
    release.send(true).unwrap();
    bridge.close_item(helper).await.unwrap();
    tokio::time::timeout(limit, bridge.reclaim_item(native))
        .await
        .unwrap()
        .unwrap();
    assert!(fixture.io.lock().unwrap().handles.is_empty());
    bridge.detach().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn kernel_page_scope_cannot_cross_reopen_or_borrow_dirty_bytes() {
    let fixture = Fixture::new(delivery());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let native = bridge
        .retain_item(fixture.pin(mapped_file(&fixture)))
        .unwrap();
    fixture.io.lock().unwrap().shared_writer = true;
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();
    assert_eq!(bridge.kernel_paging_epoch(native).unwrap(), 0);
    assert!(bridge.read_kernel_item(native, 0, 0, 1).await.is_err());
    fixture.io.lock().unwrap().shared_writer = false;
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();
    let epoch = bridge.kernel_paging_epoch(native).unwrap();
    assert_ne!(epoch, 0);
    assert_eq!(
        bridge
            .read_kernel_item(native, epoch, 0, 8)
            .await
            .unwrap()
            .data,
        b"verified"
    );
    fixture.io.lock().unwrap().shared_writer = true;
    assert!(bridge.read_kernel_item(native, epoch, 8, 5).await.is_err());
    assert!(fixture.io.lock().unwrap().handles.is_empty());
    fixture.io.lock().unwrap().shared_writer = false;
    bridge.open_item(native, OpenMode::Write).await.unwrap();
    assert!(bridge.read_kernel_item(native, epoch, 8, 5).await.is_err());
    bridge.close_item(native).await.unwrap();
    bridge.open_item(native, OpenMode::Read).await.unwrap();
    bridge.close_item(native).await.unwrap();
    assert!(bridge.read_kernel_item(native, epoch, 8, 5).await.is_err());
    bridge.reclaim_item(native).await.unwrap();
    bridge.detach().await.unwrap();
    server.close().await;
}
