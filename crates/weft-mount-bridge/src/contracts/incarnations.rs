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
    closes: Vec<String>,
    creates: VecDeque<Snapshot>,
    wrong_incarnation: Option<u64>,
    fail_write_open: Option<MountError>,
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

    pub(super) fn fixture_open(&self, request: OpenRequest) -> Result<OpenedHandle> {
        self.binding(&request.target)?;
        let mut io = self.io.lock().unwrap();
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
            handle_id: request.handle_id,
            snapshot,
        })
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
        assert!(matches!(
            error,
            MountError::Failure {
                code: FailureCode::Stale,
                ..
            }
        ));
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
                error: error.clone()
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
