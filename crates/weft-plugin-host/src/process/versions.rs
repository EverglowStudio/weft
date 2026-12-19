//! Exercise the host against separate SDK processes with independently pinned manifests.
use super::*;
use crate::{Attempt, DiscoveryStream, ProcessCapacity, ProcessReservation, ReadStream};
use std::path::Path;
use tokio::{
    io::AsyncReadExt,
    net::{UnixListener, UnixStream},
    time::timeout,
};
use weft_plugin_sdk::{self as sdk, Call, ConnectError, DiscoverRequest, ReadRequest, Target};

mod data_policy;

const WAIT: Duration = Duration::from_secs(5);
const SCOPE: &str = "ba680d2a-4141-4aec-baac-000000000001";

struct Fixture(Manifest);

async fn hold() {
    let mut stream = UnixStream::connect(std::env::var_os("GATE").unwrap())
        .await
        .unwrap();
    // Closing the parent end releases this exact call.
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
}

impl sdk::Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        self.0.clone()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<sdk::DiscoveryStream, ConnectError> {
        match request.target.as_str() {
            "hold" => hold().await,
            "crash" => std::process::exit(73),
            "deadline" => return Err(ConnectError::deadline_exceeded("discovery deadline")),
            _ => {}
        }
        let retained = request.describe_only && request.target == "retained";
        let release_lease_id = if retained {
            call.invocation.lease_id
        } else {
            0
        };
        Ok(Box::pin(connectrpc::stream_iter([Ok(
            sdk::DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                entry: Some(Target {
                    id: request.target,
                    directory: !retained,
                    release_lease_id,
                    version: self.0.artifact.clone(),
                    ..Default::default()
                })
                .into(),
                r#final: true,
                ..Default::default()
            },
        )])))
    }

    async fn release(&self, call: Call, request: sdk::ReleaseRequest) -> Result<(), ConnectError> {
        assert_eq!(call.account_ref(), Some(SCOPE));
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        assert_eq!(request.target.id, "retained");
        assert_ne!(request.target.release_lease_id, call.invocation.lease_id);
        assert_eq!(request.context, [0xff]);
        hold().await;
        Ok(())
    }

    async fn action(
        &self,
        call: Call,
        _: sdk::ActionRequest,
    ) -> Result<sdk::ActionResponse, ConnectError> {
        Ok(sdk::ActionResponse {
            invocation: Some(call.invocation).into(),
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, _: ReadRequest) -> Result<sdk::PluginStream, ConnectError> {
        if call.invocation.request_id == "failed-read" {
            hold().await;
            return Ok(Box::pin(connectrpc::stream_iter([
                Err::<sdk::ReadFrame, _>(ConnectError::unavailable("read failed")),
            ])));
        }
        if call.invocation.request_id == "hold" {
            hold().await;
        }
        let data = self.0.artifact.as_bytes().to_vec();
        let offset = data.len() as u64;
        Ok(Box::pin(connectrpc::stream_iter([
            Ok(sdk::ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data,
                ..Default::default()
            }),
            Ok(sdk::ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset,
                complete: true,
                ..Default::default()
            }),
        ])))
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        if call.invocation.request_id == "failed-cleanup" {
            return Err(ConnectError::unavailable("cleanup failed"));
        }
        if matches!(
            call.invocation.request_id.as_str(),
            "cleanup" | "failed-read"
        ) {
            hold().await;
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "spawned by the version tests as a plugin executable"]
async fn worker() {
    let artifact = std::env::var("ARTIFACT").unwrap();
    let hold_exit = artifact == "hold-exit";
    if artifact == "stall" {
        hold().await;
    }
    let fixture = Fixture(Manifest {
        protocol_version: PROTOCOL_VERSION,
        plugin_id: std::env::var("PLUGIN_ID").unwrap(),
        artifact,
        capabilities: vec!["discover".into(), "read".into(), "action".into()],
        ..Default::default()
    });
    let listener = UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap()).unwrap();
    sdk::Server::new(fixture)
        .unwrap()
        .serve(listener, CancellationToken::new())
        .await
        .unwrap();
    if hold_exit {
        hold().await;
    }
}

fn registration(id: &str, artifact: &str, gate: &Path) -> Registration {
    let mut registration = Registration::executable(id, artifact, std::env::current_exe().unwrap());
    let Endpoint::Executable(executable) = &mut registration.endpoint else {
        unreachable!()
    };
    executable.args = ["--ignored", "--exact", "process::versions::worker"]
        .map(Into::into)
        .into();
    executable.env.insert("PLUGIN_ID".into(), id.into());
    executable.env.insert("ARTIFACT".into(), artifact.into());
    executable.env.insert("GATE".into(), gate.into());
    registration.shutdown_timeout = Duration::from_millis(300);
    registration
}

async fn held(listener: &UnixListener) -> UnixStream {
    timeout(WAIT, listener.accept()).await.unwrap().unwrap().0
}

fn read_request() -> ReadRequest {
    ReadRequest {
        target: Some(Target {
            id: "file".into(),
            version: "pinned".into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

fn read(plugin: &PluginHandle, id: &str) -> ReadStream {
    plugin
        .read(&Attempt::new(id, 1).unwrap(), read_request(), WAIT)
        .unwrap()
}

fn list(plugin: &PluginHandle, target: &str) -> DiscoveryStream {
    plugin
        .discover_stream(
            &Attempt::new("list", 1).unwrap(),
            DiscoverRequest {
                target: target.into(),
                page_size: 1,
                ..Default::default()
            },
            WAIT,
        )
        .unwrap()
}

async fn check_read(mut stream: ReadStream, artifact: &str) {
    assert_eq!(
        stream.message().await.unwrap().unwrap().data,
        artifact.as_bytes()
    );
    assert!(stream.message().await.unwrap().unwrap().complete);
    assert!(stream.message().await.unwrap().is_none());
}

async fn check_list(mut stream: DiscoveryStream, artifact: &str) {
    assert_eq!(
        stream.message().await.unwrap().unwrap().entry.version,
        artifact
    );
    assert!(stream.message().await.unwrap().is_none());
}

#[tokio::test]
async fn release_uses_a_fresh_file_lease_under_the_describing_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::new();
    let plugin = host.register(registration("p", "v1", &gate)).await.unwrap();
    let attempt = Attempt::new("file", 1).unwrap();
    attempt.bind_account_ref(Some(SCOPE)).unwrap();
    let progress = attempt.progress.subscribe();
    let target = plugin
        .describe_when_ready(
            &attempt,
            DiscoverRequest {
                target: "retained".into(),
                context: vec![0xff],
                ..Default::default()
            },
            WAIT,
        )
        .await
        .unwrap();
    let describe = progress.latest().invocation.unwrap();
    assert_eq!(target.release_lease_id, describe.lease_id);
    let mut request = sdk::ReleaseRequest {
        target: Some(target).into(),
        context: vec![0xff],
        ..Default::default()
    };
    request.target.as_option_mut().unwrap().release_lease_id = 0;
    assert!(matches!(
        plugin.release_when_ready(&attempt, request.clone(), WAIT).await,
        Err(Error::Rpc(error)) if error.code == sdk::ErrorCode::InvalidArgument
    ));
    assert_eq!(progress.latest().invocation.as_ref(), Some(&describe));
    request.target.as_option_mut().unwrap().release_lease_id = describe.lease_id;
    let full = host
        .scheduler
        .queue
        .acquire_many(MAX_QUEUED as u32)
        .await
        .unwrap();
    let mut release = std::pin::pin!(plugin.release_when_ready(&attempt, request, WAIT));
    tokio::select! {
        biased;
        result = &mut release => panic!("release skipped the full file queue: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(progress.latest().invocation.as_ref(), Some(&describe));
    drop(full);
    let held_release = tokio::select! {
        result = &mut release => panic!("unexpected early release: {result:?}"),
        stream = held(&listener) => stream,
    };
    let active = progress.latest();
    let invocation = active.invocation.unwrap();
    assert_ne!(invocation.lease_id, describe.lease_id);
    assert!(!invocation.discovery_listing);
    assert!(!active.finished);
    assert_eq!(host.file_slot_status().borrow().active, 1);
    drop(held_release);
    release.await.unwrap();
    assert!(progress.latest().finished);
    assert_eq!(host.file_slot_status().borrow().active, 0);
    host.close().await.unwrap();
}

#[tokio::test]
async fn versions_share_both_lanes_while_original_calls_finish_on_their_own_process() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(2, 1).unwrap());
    let old = host
        .register(registration("provider", "old", &gate))
        .await
        .unwrap();
    let old_read = read(&old, "hold");
    let file_gate = held(&listener).await;
    let old_list = list(&old, "hold");
    let list_gate = held(&listener).await;
    assert!(!old.is_exclusively_held());

    let next = || registration("provider", "new", &gate);
    assert!(matches!(
        host.register(next()).await,
        Err(Error::Invalid(_))
    ));
    let new = host.register_version(next()).await.unwrap();
    assert!(matches!(
        host.register_version(next()).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        host.remove("provider").await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        host.remove_version("provider", "unknown").await,
        Err(Error::Invalid(_))
    ));
    assert!(new.is_exclusively_held());
    assert_eq!(new.runtime.listings.available_permits(), 0);
    let new_read = read(&new, "next");
    let new_list = list(&new, "next");
    let mut status = host.file_slot_status();
    timeout(WAIT, status.wait_for(|s| s.active == 1 && s.queued == 1))
        .await
        .unwrap()
        .unwrap();
    assert!(!new.is_exclusively_held());

    // Neither queued call can take the last global slot away from another provider.
    let other = host
        .register(registration("another", "new", &gate))
        .await
        .unwrap();
    let other_read = read(&other, "hold");
    let other_file_gate = held(&listener).await;
    let other_list = list(&other, "hold");
    let other_list_gate = held(&listener).await;
    assert_eq!(
        *status.borrow(),
        FileSlotStatus {
            active: 2,
            queued: 1
        }
    );
    assert_eq!(host.scheduler.listings.available_permits(), 0);

    drop((file_gate, list_gate));
    check_read(old_read, "old").await;
    check_list(old_list, "old").await;
    assert!(old.is_exclusively_held());
    host.remove_version("provider", "old").await.unwrap();
    assert!(old.is_stopped());
    check_read(new_read, "new").await;
    check_list(new_list, "new").await;
    drop((other_file_gate, other_list_gate));
    check_read(other_read, "new").await;
    check_list(other_list, "new").await;
    host.remove("provider").await.unwrap();
    assert!(new.is_stopped());
    host.close().await.unwrap();
    assert!(other.is_stopped());
}

#[tokio::test]
async fn executor_selection_preserves_handshake_identity_and_isolates_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let version = || registration("p", "v1", dir.path());
    let first = host.register_executor("a", version()).await.unwrap();
    assert!(matches!(
        host.register(registration("p", "other", dir.path())).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        host.remove_version("p", "v1").await,
        Err(Error::Invalid(_))
    ));
    for invalid in ["", &"x".repeat(257), "a"] {
        assert!(matches!(
            host.register_executor(invalid, version()).await,
            Err(Error::Invalid(_))
        ));
    }
    let mut mismatch = version();
    mismatch.artifact = "v2".into();
    assert!(matches!(
        host.register_executor("b", mismatch).await,
        Err(Error::Identity)
    ));

    let second = host.register_executor("b", version()).await.unwrap();
    let ordinary = host.register_version(version()).await.unwrap();
    for plugin in [&first, &second, &ordinary] {
        assert_eq!(plugin.manifest().plugin_id, "p");
        assert_eq!(plugin.manifest().artifact, "v1");
    }
    assert_ne!(first.manifest().instance_id, second.manifest().instance_id);
    assert!(matches!(host.remove("p").await, Err(Error::Invalid(_))));
    assert!(matches!(
        host.remove_executor("missing", "p", "v1").await,
        Err(Error::Invalid(_))
    ));
    host.remove_version("p", "v1").await.unwrap();
    assert!(ordinary.is_stopped());
    let next = host
        .register_executor("b", registration("p", "v2", dir.path()))
        .await
        .unwrap();
    assert!(list(&second, "crash").message().await.is_err());
    assert!(
        matches!(host.remove_executor("b", "p", "v1").await, Err(Error::Crashed(status)) if status.code() == Some(73))
    );
    check_read(read(&first, "survivor"), "v1").await;
    check_list(list(&next, "survivor"), "v2").await;
    let replacement = host.register_executor("b", version()).await.unwrap();
    assert_ne!(
        replacement.manifest().instance_id,
        second.manifest().instance_id
    );
    check_read(read(&replacement, "fresh"), "v1").await;
    host.close().await.unwrap();
    for plugin in [first, next, replacement] {
        assert!(plugin.is_stopped());
        assert!(plugin.wait_exit().await.unwrap().status.is_some());
    }
    assert!(matches!(
        host.register_executor("c", version()).await,
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn executor_removal_cancels_only_its_queued_calls_in_both_provider_lanes() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(2, 1).unwrap());
    let version = || registration("p", "same", &gate);
    let (old, new) = tokio::join!(
        host.register_executor("old", version()),
        host.register_executor("new", version()),
    );
    let (old, new) = (old.unwrap(), new.unwrap());
    let old_read = read(&old, "hold");
    let file_gate = held(&listener).await;
    let old_list = list(&old, "hold");
    let listing_gate = held(&listener).await;

    assert_eq!(new.runtime.listings.available_permits(), 0);
    let mut queued_read = read(&new, "queued");
    let mut queued_list = list(&new, "queued");
    let mut status = host.file_slot_status();
    timeout(WAIT, status.wait_for(|s| s.active == 1 && s.queued == 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(host.scheduler.listings.available_permits(), 1);
    let exit = host.remove_executor("new", "p", "same").await.unwrap();
    assert!(exit.status.is_some());
    assert!(matches!(queued_read.message().await, Err(Error::Closed)));
    assert!(matches!(queued_list.message().await, Err(Error::Closed)));
    assert_eq!(
        *status.borrow(),
        FileSlotStatus {
            active: 1,
            queued: 0
        }
    );

    drop((file_gate, listing_gate));
    check_read(old_read, "same").await;
    check_list(old_list, "same").await;
    assert_eq!(*status.borrow(), FileSlotStatus::default());
    assert_eq!(old.runtime.listings.available_permits(), 1);
    host.close().await.unwrap();
}

#[tokio::test]
async fn executor_handshakes_and_ordinary_versions_share_the_process_limit() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let version = || registration("p", "same", dir.path());
    let ordinary = host.register_version(version()).await.unwrap();

    // Reserve every remaining slot before yielding to the supervisors. Pending
    // development sockets exercise startup admission without spawning 63 children.
    let ids: Vec<_> = (1..MAX_REGISTERED).map(|i| i.to_string()).collect();
    let mut starts = Vec::new();
    for id in &ids {
        let mut entry = version();
        entry.endpoint = Endpoint::DevelopmentSocket(dir.path().join("pending"));
        let mut start = Box::pin(host.register_executor(id, entry));
        tokio::select! {
            biased;
            _ = &mut start => panic!("startup completed before handshake"),
            _ = std::future::ready(()) => {}
        }
        starts.push(start);
    }
    assert!(matches!(
        host.register_executor("overflow", version()).await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        host.register_version(registration("other", "v1", dir.path()))
            .await,
        Err(Error::Capacity)
    ));
    // Interrupted handshakes report Closed, but close still reaps the owned process.
    assert!(matches!(host.close().await, Err(Error::Closed)));
    assert!(ordinary.wait_exit().await.unwrap().status.is_some());
    for start in starts {
        assert!(matches!(start.await, Err(Error::Closed)));
    }
}

#[tokio::test]
async fn graceful_unload_holds_capacity_through_timeout_and_natural_exit() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Arc::new(Host::new());
    let mut reservation: ProcessReservation = host.reserve_processes(MAX_REGISTERED).unwrap();
    let old = reservation
        .register_version(registration("p", "hold-exit", &gate))
        .await
        .unwrap();
    check_read(read(&old, "before"), "hold-exit").await;
    assert_eq!(host.process_capacity().resident, 1);
    assert_eq!(host.process_capacity().reserved, MAX_REGISTERED - 1);
    let (result, exit) = tokio::join!(host.unload_version("p", "hold-exit"), held(&listener));
    assert!(matches!(result, Err(Error::Timeout)));
    assert!(old.is_stopped());
    assert_eq!(host.process_capacity().exiting, 1);
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    // A conflicting registration may only join the unload. It cannot grant
    // permission to kill the old process, even after a second full timeout.
    tokio::select! {
        biased;
        _ = host.register_version(registration("p", "hold-exit", &gate)) => panic!("reused a live process slot"),
        result = host.unload_version("p", "hold-exit") => assert!(matches!(result, Err(Error::Timeout))),
    }
    drop(exit);
    let report = timeout(WAIT, old.wait_exit()).await.unwrap().unwrap();
    assert!(!report.forced);
    assert!(report.status.unwrap().success());
    assert_eq!(host.process_capacity().exiting, 0);
    let mut freed = host.reserve_processes(1).unwrap();
    let mut candidate = registration("p", "new", &gate);
    candidate.shutdown_timeout = WAIT;
    let new = freed.register_executor("one", candidate).await.unwrap();
    assert_eq!(host.process_capacity().executor_replicas, 1);
    check_read(read(&new, "after"), "new").await;
    let report = host.unload_executor("one", "p", "new").await.unwrap();
    assert!(!report.forced);
    assert_eq!(host.process_capacity().executor_replicas, 0);
    assert!(matches!(
        freed
            .register_version(registration("p", "another", &gate))
            .await,
        Err(Error::Capacity)
    ));
    drop(reservation);
    assert_eq!(host.process_capacity().reserved, 0);
    host.close().await.unwrap();
}

const EMPTY: ProcessCapacity = ProcessCapacity {
    limit: 64,
    resident: 0,
    starting: 0,
    exiting: 0,
    reserved: 0,
    executor_replicas: 0,
};

#[tokio::test]
async fn overlapping_reservations_exclude_direct_starts_and_return_only_unused_slots() {
    let dir = tempfile::tempdir().unwrap();
    let host = Arc::new(Host::new());
    let version = || registration("p", "v1", dir.path());
    let ordinary = host.register(version()).await.unwrap();
    let barrier = std::sync::Barrier::new(2);
    let reserve = || {
        barrier.wait();
        host.reserve_processes(63)
    };
    let contenders = std::thread::scope(|scope| {
        let rival = scope.spawn(reserve);
        (reserve(), rival.join().unwrap())
    });
    let mut slots = match contenders {
        (Ok(slots), Err(Error::Capacity)) | (Err(Error::Capacity), Ok(slots)) => slots,
        _ => panic!("exactly one reservation must fit"),
    };
    let next = || registration("other", "v2", dir.path());
    assert!(matches!(
        host.reserve_processes(usize::MAX),
        Err(Error::Capacity)
    ));
    let mut empty = host.reserve_processes(0).unwrap();
    assert!(matches!(
        empty.register_version(next()).await,
        Err(Error::Capacity)
    ));
    assert!(matches!(host.register(next()).await, Err(Error::Capacity)));
    assert!(matches!(
        host.register_version(next()).await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        host.register_executor("a", version()).await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        slots.register_executor("", version()).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        slots.register_version(version()).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            resident: 1,
            reserved: 63,
            ..EMPTY
        }
    );
    let replica = slots.register_executor("a", version()).await.unwrap();
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            resident: 2,
            reserved: 62,
            executor_replicas: 1,
            ..EMPTY
        }
    );
    drop(slots);
    let mut remaining = host.reserve_processes(62).unwrap();
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    check_read(read(&ordinary, "ordinary"), "v1").await;
    check_read(read(&replica, "replica"), "v1").await;
    host.close().await.unwrap();
    assert!(matches!(host.reserve_processes(1), Err(Error::Closed)));
    assert!(matches!(
        remaining.register_version(next()).await,
        Err(Error::Closed)
    ));
    drop(remaining);
    assert_eq!(host.process_capacity(), EMPTY);
}

#[tokio::test]
async fn cancelled_and_failed_handshakes_keep_their_slots_until_reaping() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Arc::new(Host::new());
    let mut slots = host.reserve_processes(64).unwrap();
    let mut stalled = registration("p", "stall", &gate);
    stalled.artifact = "v1".into();
    let mut start = Box::pin(slots.register_executor("a", stalled));
    let mut child = tokio::select! {
        _ = &mut start => panic!("startup completed without a handshake"),
        socket = held(&listener) => socket,
    };
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            starting: 1,
            reserved: 63,
            executor_replicas: 1,
            ..EMPTY
        }
    );
    // The current-thread supervisor cannot reap between drop and this snapshot.
    drop(start);
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            exiting: 1,
            reserved: 63,
            executor_replicas: 1,
            ..EMPTY
        }
    );
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    drop(slots);
    let mut next = host.reserve_processes(63).unwrap();
    let plugin = next
        .register_executor("a", registration("p", "v1", &gate))
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, child.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    let mut mismatch = registration("p", "wrong", &gate);
    mismatch.artifact = "v2".into();
    assert!(matches!(
        next.register_version(mismatch).await,
        Err(Error::Identity)
    ));
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            resident: 1,
            reserved: 61,
            executor_replicas: 1,
            ..EMPTY
        }
    );
    let _freed = host.reserve_processes(2).unwrap();
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    check_read(read(&plugin, "recovered"), "v1").await;
    host.close().await.unwrap();
}

#[tokio::test]
async fn close_drains_a_stalled_executor_after_its_unload_waiter_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Arc::new(Host::new());
    let replica = host
        .register_executor("a", registration("p", "hold-exit", &gate))
        .await
        .unwrap();
    tokio::select! {
        biased;
        _ = host.unload_executor("a", "p", "hold-exit") => panic!("unload completed before shutdown"),
        _ = std::future::ready(()) => {}
    }
    let mut child = held(&listener).await;
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            exiting: 1,
            executor_replicas: 1,
            ..EMPTY
        }
    );
    let _unused = host.reserve_processes(63).unwrap();
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    assert!(matches!(
        host.unload_executor("a", "p", "hold-exit").await,
        Err(Error::Timeout)
    ));
    timeout(WAIT, host.close()).await.unwrap().unwrap();
    let report = replica.wait_exit().await.unwrap();
    assert!(report.forced);
    assert_eq!(
        timeout(WAIT, child.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            reserved: 63,
            ..EMPTY
        }
    );
}

#[tokio::test]
async fn a_full_host_reuses_one_slot_for_65_replacements_only_after_each_exit() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Arc::new(Host::new());
    let mut first = registration("p", "hold-exit", &gate);
    first.shutdown_timeout = WAIT;
    let old = host.register_version(first).await.unwrap();
    let mut survivors = Vec::new();
    for i in 1..64 {
        survivors.push(
            host.register_version(registration("p", &i.to_string(), &gate))
                .await
                .unwrap(),
        );
    }
    let full = ProcessCapacity {
        resident: 64,
        ..EMPTY
    };
    assert_eq!(host.process_capacity(), full);
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    let mut unload = std::pin::pin!(host.unload_version("p", "hold-exit"));
    let exit = tokio::select! {
        _ = &mut unload => panic!("unload completed while the child was still alive"),
        socket = held(&listener) => socket,
    };
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            resident: 63,
            exiting: 1,
            ..EMPTY
        }
    );
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));
    assert!(matches!(
        host.register_version(registration("p", "new", &gate)).await,
        Err(Error::Capacity)
    ));
    check_read(read(&survivors[0], "during"), "1").await;
    drop(exit);
    assert!(!unload.await.unwrap().forced);
    assert!(old.wait_exit().await.unwrap().status.unwrap().success());
    for revision in 1..=65 {
        let version = format!("new-{revision}");
        let mut candidate = registration("p", &version, &gate);
        candidate.shutdown_timeout = WAIT;
        let mut freed = host.reserve_processes(1).unwrap();
        let next = freed.register_version(candidate).await.unwrap();
        assert_eq!(host.process_capacity(), full);
        check_read(read(&next, "after"), &version).await;
        if revision < 65 {
            let report = host.unload_version("p", &version).await.unwrap();
            assert!(!report.forced && report.status.unwrap().success());
        }
    }
    check_read(read(&survivors[62], "original"), "63").await;
    host.close().await.unwrap();
    assert_eq!(host.process_capacity(), EMPTY);
}

#[tokio::test]
async fn candidate_startup_failure_cancellation_and_crash_leave_the_original_available() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::new();
    let old = host
        .register_version(registration("p", "old", &gate))
        .await
        .unwrap();
    let candidate = |actual| {
        let mut value = registration("p", actual, &gate);
        value.artifact = "new".into();
        value
    };
    assert!(matches!(
        host.register_version(candidate("wrong")).await,
        Err(Error::Identity)
    ));
    check_list(list(&old, "first"), "old").await;
    let mut stalled = tokio::select! {
        _ = host.register_version(candidate("stall")) => panic!("stalled startup returned"),
        socket = held(&listener) => socket,
    };
    let new = host.register_version(candidate("new")).await.unwrap();
    assert_eq!(
        timeout(WAIT, stalled.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(list(&new, "crash").message().await.is_err());
    assert!(matches!(new.wait_exit().await, Err(Error::Crashed(_))));
    assert_eq!(
        host.process_capacity(),
        ProcessCapacity {
            resident: 1,
            ..EMPTY
        }
    );
    assert!(
        matches!(host.remove_version("p", "new").await, Err(Error::Crashed(status)) if status.code() == Some(73))
    );
    check_read(read(&old, "survivor"), "old").await;
    let mut replacement = host.register_version(candidate("new")).await.unwrap();
    replacement.inherit_borrows(&new).unwrap();
    assert!(!replacement.is_exclusively_held());
    assert_ne!(
        replacement.manifest().instance_id,
        new.manifest().instance_id
    );
    drop(new);
    assert!(replacement.is_exclusively_held());
    check_list(list(&replacement, "retry"), "new").await;
    host.close().await.unwrap();
    assert!(old.is_stopped() && replacement.is_stopped());
}

#[tokio::test]
async fn cancelled_removals_allow_replacement_after_or_during_reaping() {
    async fn cancel_removal(removal: impl Future<Output = Result<ExitReport, Error>>) {
        // Poll once, then drop the waiter before the supervisor can run.
        tokio::select! {
            biased;
            _ = removal => panic!("removal completed before reaping"),
            _ = std::future::ready(()) => {}
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let version = || registration("p", "same", dir.path());
    let ordinary = host.register_version(version()).await.unwrap();
    let executor = host.register_executor("a", version()).await.unwrap();

    cancel_removal(host.remove_version("p", "same")).await;
    let exit = timeout(WAIT, ordinary.wait_exit()).await.unwrap().unwrap();
    assert!(exit.status.is_some());
    let replacement = host.register_version(version()).await.unwrap();
    assert_ne!(
        ordinary.manifest().instance_id,
        replacement.manifest().instance_id
    );
    check_read(read(&executor, "survivor"), "same").await;

    cancel_removal(host.remove_executor("a", "p", "same")).await;
    // Retry immediately, while the old process still owns its slot.
    let next = host.register_executor("a", version()).await.unwrap();
    tokio::select! {
        biased;
        exit = executor.wait_exit() => assert!(exit.unwrap().status.is_some()),
        _ = std::future::ready(()) => panic!("replacement returned before reaping"),
    }
    assert_ne!(executor.manifest().instance_id, next.manifest().instance_id);
    check_read(read(&replacement, "fresh"), "same").await;
    check_list(list(&next, "fresh"), "same").await;
    host.close().await.unwrap();
}

#[tokio::test]
async fn a_late_remover_cannot_forget_a_new_process_with_the_same_identity() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let version = || registration("p", "same", dir.path());
    let first = host.register_version(version()).await.unwrap();
    let mut late = std::pin::pin!(host.remove_version("p", "same"));
    // Stop the original and pause this waiter before the supervisor gets to run.
    tokio::select! {
        biased;
        _ = &mut late => panic!("removal completed before reaping"),
        _ = std::future::ready(()) => {}
    }
    assert!(first.is_stopped());
    host.remove_version("p", "same").await.unwrap();
    let replacement = host.register_version(version()).await.unwrap();
    late.await.unwrap();
    check_read(read(&replacement, "still-running"), "same").await;
    host.remove("p").await.unwrap();
    assert!(replacement.is_stopped());
    host.close().await.unwrap();
}

#[tokio::test]
async fn retirement_counts_handles_pending_delivery_and_cleanup_after_stream_drop() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::new();
    let plugin = host
        .register_version(registration("p", "old", &gate))
        .await
        .unwrap();
    let borrower = plugin.clone();
    assert!(!plugin.is_exclusively_held());
    drop(borrower);
    assert!(plugin.is_exclusively_held());

    // Before launch there is no tracked worker. The admission future still borrows the version.
    {
        let _full = host
            .scheduler
            .queue
            .acquire_many(MAX_QUEUED as u32)
            .await
            .unwrap();
        let attempt = Attempt::new("waiting", 1).unwrap();
        let mut waiting = std::pin::pin!(plugin.read_when_ready(&attempt, read_request(), WAIT));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("unexpected admission to a full queue"),
            _ = std::future::ready(()) => {}
        }
        assert!(!plugin.is_exclusively_held());
    }
    assert!(plugin.is_exclusively_held());
    let mut listing = list(&plugin, "one");
    assert!(listing.message().await.unwrap().unwrap().r#final);
    timeout(WAIT, async {
        while !plugin.runtime.tracker.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!plugin.is_exclusively_held());
    assert!(listing.message().await.unwrap().is_none());
    assert!(plugin.is_exclusively_held());

    let mut stream = read(&plugin, "cleanup");
    assert!(stream.message().await.unwrap().is_some());
    let cleanup = held(&listener).await;
    drop(stream);
    assert!(!plugin.is_exclusively_held());
    drop(cleanup);
    timeout(WAIT, host.file_slot_status().wait_for(|s| s.active == 0))
        .await
        .unwrap()
        .unwrap();
    assert!(plugin.is_exclusively_held());
    host.close().await.unwrap();
}

#[tokio::test]
async fn shared_capacity_ledger_coordinates_two_hosts_and_external_workers() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let _listener = UnixListener::bind(&gate).unwrap();
    let ledger_dir = dir.path().join("budget");

    let ledger_a = SharedCapacityLedger::open(&ledger_dir, 4).unwrap();
    let ledger_b = SharedCapacityLedger::open(&ledger_dir, 4).unwrap();
    let ledger_ext = SharedCapacityLedger::open(&ledger_dir, 4).unwrap();

    let host_a = Arc::new(Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger_a.clone(),
        "host-blue".into(),
    ));
    let host_b = Arc::new(Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger_b.clone(),
        "host-green".into(),
    ));

    // Host A spawns 1 resident plugin (1/4).
    let plugin_a = host_a
        .register_version(registration("p", "blue-v1", &gate))
        .await
        .unwrap();
    assert_eq!(
        ledger_a.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 1,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );

    // Host B reserves 2 slots (3/4) and consumes 1 for an executor replica.
    let mut reserve_b = host_b.reserve_processes(2).unwrap();
    assert_eq!(host_a.process_capacity().reserved, 2);
    let plugin_b = reserve_b
        .register_executor("exec-1", registration("p", "green-v1", &gate))
        .await
        .unwrap();
    assert_eq!(
        ledger_b.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 2,
            starting: 0,
            exiting: 0,
            reserved: 1,
            executor_replicas: 0,
        }
    );
    assert_eq!(host_b.process_capacity().executor_replicas, 1);

    // Detached external transfer worker takes the final slot (4/4).
    let worker_guard = ledger_ext.reserve_external("transfer-worker-1", 1).unwrap();
    assert_eq!(
        ledger_a.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 2,
            starting: 0,
            exiting: 0,
            reserved: 2,
            executor_replicas: 0,
        }
    );

    // At 4/4, every new admission fails with Error::Capacity while existing holders remain intact.
    assert!(matches!(host_a.reserve_processes(1), Err(Error::Capacity)));
    assert!(matches!(host_b.reserve_processes(1), Err(Error::Capacity)));
    assert!(matches!(
        host_a
            .register_version(registration("other", "v2", &gate))
            .await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        host_b
            .register_executor("exec-2", registration("other", "v2", &gate))
            .await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        ledger_ext.reserve_external("transfer-worker-2", 1),
        Err(Error::Capacity)
    ));

    // Existing live plugins remain healthy and unaffected by rejected admissions.
    check_read(read(&plugin_a, "blue-ok"), "blue-v1").await;
    check_read(read(&plugin_b, "green-ok"), "green-v1").await;
    assert_eq!(
        ledger_a.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 2,
            starting: 0,
            exiting: 0,
            reserved: 2,
            executor_replicas: 0,
        }
    );

    // Host B uses its remaining pre-reserved slot (still 4/4, reserved -> resident).
    let plugin_b2 = reserve_b
        .register_version(registration("p", "green-v2", &gate))
        .await
        .unwrap();
    drop(reserve_b);
    assert_eq!(
        ledger_b.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 3,
            starting: 0,
            exiting: 0,
            reserved: 1,
            executor_replicas: 0,
        }
    );

    // Closing Host A reaps its plugin and cleanly removes its holder entry (3/4 -> 1 free).
    host_a.close().await.unwrap();
    assert!(plugin_a.is_stopped());
    assert_eq!(
        ledger_b.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 2,
            starting: 0,
            exiting: 0,
            reserved: 1,
            executor_replicas: 0,
        }
    );

    // Host B can now claim the slot freed by Host A.
    let plugin_b3 = host_b
        .register_version(registration("other", "green-v3", &gate))
        .await
        .unwrap();
    check_read(read(&plugin_b2, "b2-ok"), "green-v2").await;
    check_read(read(&plugin_b3, "b3-ok"), "green-v3").await;
    assert!(matches!(host_b.reserve_processes(1), Err(Error::Capacity)));

    // Dropping the external worker guard frees its slot.
    drop(worker_guard);
    assert_eq!(
        ledger_b.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 3,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );
    let _freed = host_b.reserve_processes(1).unwrap();
    drop(_freed);

    host_b.close().await.unwrap();
    assert_eq!(
        ledger_b.snapshot().unwrap(),
        ProcessCapacity {
            limit: 4,
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );
}

#[tokio::test]
#[ignore = "spawned by shared_capacity_reclaims_slots_from_crashed_external_child_process"]
async fn external_capacity_crash_worker() {
    let ledger_dir = std::env::var_os("LEDGER_DIR").unwrap();
    let ledger = SharedCapacityLedger::open(&ledger_dir, 2).unwrap();
    let guard = ledger.reserve_external("crashed-worker", 2).unwrap();
    // Keep the guard (and its OS flock) held until the parent closes the gate,
    // then exit abruptly without running Drop to simulate an OOM/SIGKILL crash.
    hold().await;
    std::mem::forget(guard);
    std::process::exit(99);
}

#[tokio::test]
async fn shared_capacity_reclaims_slots_from_crashed_external_child_process() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let ledger_dir = dir.path().join("budget");
    let ledger = SharedCapacityLedger::open(&ledger_dir, 2).unwrap();
    let host = Arc::new(Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger.clone(),
        "host-green".into(),
    ));

    // Spawn a real child process that acquires an ExternalSlotGuard (holding its
    // own OS flock) and then exits abruptly without dropping the guard.
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "process::versions::external_capacity_crash_worker",
        ])
        .env("LEDGER_DIR", &ledger_dir)
        .env("GATE", &gate)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    // Waiting on the gate guarantees the child already acquired its flock & slots.
    let child_gate = held(&listener).await;
    assert_eq!(ledger.snapshot().unwrap().reserved, 2);
    assert!(matches!(host.reserve_processes(1), Err(Error::Capacity)));

    // Release the gate so the child exits abruptly without dropping its guard;
    // the OS kernel closes its FD and releases the flock immediately on exit.
    drop(child_gate);
    let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
    assert_eq!(status.code(), Some(99));

    // Host immediately reclaims the crashed child's slots and spawns a real plugin.
    let plugin = host
        .register_version(registration("p", "recovered", &gate))
        .await
        .unwrap();
    check_read(read(&plugin, "after-reclaim"), "recovered").await;
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 2,
            resident: 1,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );
    host.close().await.unwrap();
}

#[tokio::test]
async fn dropping_process_reservation_during_host_close_retains_exiting_slots_until_reaped() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let ledger = SharedCapacityLedger::open(dir.path().join("budget"), 3).unwrap();

    let host_a = Arc::new(Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger.clone(),
        "host-blue".into(),
    ));
    let host_b = Arc::new(Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger.clone(),
        "host-green".into(),
    ));

    let mut reservation = host_a.reserve_processes(2).unwrap();
    let mut reg = registration("p", "hold-exit", &gate);
    reg.shutdown_timeout = WAIT;
    let _plugin = reservation.register_version(reg).await.unwrap();
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 3,
            resident: 1,
            starting: 0,
            exiting: 0,
            reserved: 1,
            executor_replicas: 0,
        }
    );

    // Begin Host::close() and wait for the plugin to enter its hold-exit barrier.
    let host_a_closing = host_a.clone();
    let close_task = tokio::spawn(async move { host_a_closing.close().await });
    let exit_gate = held(&listener).await;
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 3,
            resident: 0,
            starting: 0,
            exiting: 1,
            reserved: 1,
            executor_replicas: 0,
        }
    );

    // Dropping the unused ProcessReservation while closing == true MUST return only
    // the unused reserved slot and keep the exiting plugin slot charged in the ledger!
    drop(reservation);
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 3,
            resident: 0,
            starting: 0,
            exiting: 1,
            reserved: 0,
            executor_replicas: 0,
        }
    );
    // Peer host cannot overcommit the exiting slot, but can claim the 2 free slots.
    assert!(matches!(host_b.reserve_processes(3), Err(Error::Capacity)));
    let peer_slots = host_b.reserve_processes(2).unwrap();
    assert!(matches!(host_b.reserve_processes(1), Err(Error::Capacity)));

    // Allow the plugin to exit; once reaped, Host A's holder is removed cleanly.
    drop(exit_gate);
    timeout(WAIT, close_task).await.unwrap().unwrap().unwrap();
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 3,
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: 2,
            executor_replicas: 0,
        }
    );
    let last_slot = host_b.reserve_processes(1).unwrap();
    drop((peer_slots, last_slot));
    host_b.close().await.unwrap();
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 3,
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );
}

#[tokio::test]
async fn dropping_host_with_live_plugin_reaps_and_clears_shared_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let ledger = SharedCapacityLedger::open(dir.path().join("budget"), 2).unwrap();

    let host = Host::with_shared_capacity(
        ProviderCapacity::default(),
        ledger.clone(),
        "dropped-host".into(),
    );
    let mut reg = registration("p", "hold-exit", &gate);
    reg.shutdown_timeout = WAIT;
    let plugin = host.register_version(reg).await.unwrap();
    assert_eq!(ledger.snapshot().unwrap().resident, 1);

    // Drop Host directly without calling close().await.
    drop(host);

    // The plugin is stopped and enters its hold-exit barrier; while reaping is in
    // progress, the shared ledger MUST still charge exiting == 1 and keep the
    // holder's incarnation lock alive.
    let exit_gate = held(&listener).await;
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 2,
            resident: 0,
            starting: 0,
            exiting: 1,
            reserved: 0,
            executor_replicas: 0,
        }
    );

    // Release the exit barrier; once the supervisor reaps the plugin, it clears
    // the shared ledger to 0 and removes the holder entry & lock file cleanly.
    drop(exit_gate);
    let report = timeout(WAIT, plugin.wait_exit()).await.unwrap().unwrap();
    assert!(!report.forced);
    assert!(report.status.unwrap().success());
    assert_eq!(
        ledger.snapshot().unwrap(),
        ProcessCapacity {
            limit: 2,
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: 0,
            executor_replicas: 0,
        }
    );
    let holders_dir = ledger.dir().join("process-budget-holders");
    assert_eq!(std::fs::read_dir(holders_dir).unwrap().count(), 0);
}
