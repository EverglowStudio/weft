use crate::{
    cache, close,
    support::{
        DEADLINE, Fixture, Server, pattern,
        peer::{Call, PeerServer, scope},
    },
};
use std::sync::atomic::Ordering;
use weft_core::{ConnectError, ErrorCode, client::Client, files::CHUNK_SIZE, peer::RouteError};
use weft_file_cache::{
    CacheError, CacheReader, CacheResult, CancellationToken, FileCache, Priority, ReadBuffer,
    ReadPeer, ReadTask,
};

fn scoped(server: &PeerServer) -> ReadPeer {
    ReadPeer::scoped(server.client(), scope(), server.node_id.clone()).unwrap()
}

fn open(cache: &FileCache, fixture: &Fixture, peer: impl Into<ReadPeer>) -> CacheReader {
    cache
        .open_remote(fixture.manifest.clone(), peer, 60)
        .unwrap()
}

fn submit(reader: &CacheReader, block: usize) -> ReadTask {
    let start = (block * CHUNK_SIZE + 3) as u64;
    reader
        .read_at(
            start,
            start + 7,
            Priority::Foreground,
            CancellationToken::new(),
        )
        .unwrap()
}

async fn finish(task: ReadTask) -> CacheResult<ReadBuffer> {
    tokio::time::timeout(DEADLINE, task.wait())
        .await
        .expect("read did not finish")
}

async fn expect_block(task: ReadTask, block: usize) {
    let start = block * CHUNK_SIZE + 3;
    assert_eq!(
        finish(task).await.unwrap().as_slice(),
        pattern(start, start + 7)
    );
}

async fn expect_identity_error(task: ReadTask, reason: RouteError) {
    let error = finish(task)
        .await
        .err()
        .expect("read unexpectedly returned bytes");
    assert_eq!(error.peer_identity_failure(), Some(reason), "{error:?}");
}

async fn both_in_flight(cache: &FileCache) {
    tokio::time::timeout(DEADLINE, async {
        while cache.snapshot().in_flight != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the two distinct blocks never ran concurrently");
}

#[tokio::test]
async fn scoped_rejects_plaintext_pairing_and_an_https_url_without_bearer() {
    let fixture = Fixture::new(23);
    let plain = Server::start(fixture.store.clone()).await;
    let (_, config) = plain.client.connection().unwrap();
    let https_url = format!("https://{}/", config.base_uri().authority().unwrap());
    let bare = Client::http(&https_url).unwrap();
    for client in [plain.client.clone(), bare] {
        assert!(matches!(
            ReadPeer::scoped(client, scope(), "fixture-node".into()),
            Err(CacheError::Invalid(_))
        ));
    }
    plain.close().await;
}

#[tokio::test]
async fn open_and_warm_disk_hit_are_silent_and_a_wrong_node_gets_only_identify() {
    let fixture = Fixture::new(CHUNK_SIZE + 17);
    let server = PeerServer::start(fixture.store.clone()).await;
    {
        // A caller with an existing paired Client can still populate the disk cache.
        let cache = cache(&fixture);
        let reader = open(&cache, &fixture, server.client());
        expect_block(submit(&reader, 0), 0).await;
        close(&cache, &reader).await;
    }
    let priming = server.calls();
    assert!(!priming.contains(&Call::Identify));
    for call in [
        Call::Manifest,
        Call::ManifestPage,
        Call::OpenRead,
        Call::Range,
    ] {
        assert!(priming.contains(&call), "fixture never observed {call:?}");
    }

    let cache = cache(&fixture);
    let peer = ReadPeer::scoped(server.client(), scope(), "different-node".into()).unwrap();
    let reader = open(&cache, &fixture, peer.clone());
    assert_eq!(
        server.calls(),
        priming,
        "construction and open performed I/O"
    );
    expect_block(submit(&reader, 0), 0).await;
    assert_eq!(
        server.calls(),
        priming,
        "reopened disk hit contacted the peer"
    );

    expect_identity_error(submit(&reader, 1), RouteError::NodeMismatch).await;
    assert_eq!(&server.calls()[priming.len()..], [Call::Identify]);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 1);
    close(&cache, &reader).await;
    assert!(!server.client().lifetime().is_cancelled());
    peer.close().await;
    server.close().await;
}

#[tokio::test]
async fn concurrent_cold_blocks_across_readers_share_one_successful_identify() {
    let fixture = Fixture::new(2 * CHUNK_SIZE + 17);
    let server = PeerServer::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let peer = scoped(&server);
    let first = open(&cache, &fixture, peer.clone());
    let second = open(&cache, &fixture, peer.clone());
    assert!(server.calls().is_empty());

    let mut gate = server.gate_next_identify();
    let a = submit(&first, 0);
    let b = submit(&second, 1);
    gate.entered().await;
    both_in_flight(&cache).await;
    assert_eq!(server.calls(), [Call::Identify]);
    gate.reply(Ok(()));
    tokio::join!(expect_block(a, 0), expect_block(b, 1));

    // A new reader on the same peer still needs a cold range, but already knows the node.
    first.close().await.unwrap();
    second.close().await.unwrap();
    let third = open(&cache, &fixture, peer.clone());
    expect_block(submit(&third, 2), 2).await;
    let calls = server.calls();
    assert_eq!(calls.first(), Some(&Call::Identify));
    assert_eq!(
        calls.iter().filter(|&&call| call == Call::Identify).count(),
        1
    );
    assert_eq!(calls.iter().filter(|&&call| call == Call::Range).count(), 3);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 3);
    close(&cache, &third).await;
    peer.close().await;
    server.close().await;
}

#[test]
fn concurrent_denial_is_shared_and_later_reads_retry_denied_and_unavailable() {
    // A single blocking worker lets a completed warm read fence the earlier cold disk lookups.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let fixture = Fixture::new(2 * CHUNK_SIZE + 17);
        let server = PeerServer::start(fixture.store.clone()).await;
        let cache = cache(&fixture);
        let primer = open(&cache, &fixture, server.client());
        expect_block(submit(&primer, 2), 2).await;
        primer.close().await.unwrap();
        let baseline = server.calls().len();
        let peer = scoped(&server);
        let first = open(&cache, &fixture, peer.clone());
        let second = open(&cache, &fixture, peer.clone());

        let mut denied = server.gate_next_identify();
        let a = submit(&first, 0);
        let b = submit(&second, 1);
        denied.entered().await;
        both_in_flight(&cache).await;
        // This third block was cached above. It completes on the same scheduler after both
        // misses' disk lookups, while the Identify RPC remains blocked on its reply.
        expect_block(submit(&first, 2), 2).await;
        assert_eq!(&server.calls()[baseline..], [Call::Identify]);
        denied.reply(Err(ConnectError::permission_denied("synthetic denial")));
        tokio::join!(
            expect_identity_error(a, RouteError::ScopeMismatch),
            expect_identity_error(b, RouteError::ScopeMismatch)
        );
        assert_eq!(
            &server.calls()[baseline..],
            [Call::Identify],
            "one failed attempt for both readers"
        );

        let mut unavailable = server.gate_next_identify();
        let retry = submit(&first, 0);
        unavailable.entered().await;
        unavailable.reply(Err(ConnectError::unavailable("synthetic outage")));
        expect_identity_error(retry, RouteError::Unavailable).await;
        assert_eq!(
            &server.calls()[baseline..],
            [Call::Identify, Call::Identify]
        );
        assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 1);

        expect_block(submit(&first, 0), 0).await;
        let calls = server.calls();
        let recovery = &calls[baseline + 2..];
        assert_eq!(recovery.first(), Some(&Call::Identify));
        assert_eq!(recovery.iter().filter(|&&c| c == Call::Identify).count(), 1);
        assert!(recovery.contains(&Call::Range));
        second.close().await.unwrap();
        close(&cache, &first).await;
        peer.close().await;
        server.close().await;
    });
}

#[tokio::test]
async fn closing_a_peer_clone_cancels_pending_identify_and_closes_the_original_client() {
    let fixture = Fixture::new(23);
    let server = PeerServer::start(fixture.store.clone()).await;
    let original = server.client();
    let lifetime = original.lifetime();
    let cache = cache(&fixture);
    let peer = scoped(&server);
    let reader = open(&cache, &fixture, peer.clone());
    let mut gate = server.gate_next_identify();
    let task = submit(&reader, 0);
    gate.entered().await;
    assert!(!lifetime.is_cancelled());

    tokio::time::timeout(DEADLINE, peer.clone().close())
        .await
        .expect("close waited on the peer's reply");
    assert!(lifetime.is_cancelled());
    assert!(original.stats.closed.load(Ordering::Acquire));
    assert_eq!(original.stats.calls.load(Ordering::Acquire), 0);
    assert!(matches!(
        finish(task).await,
        Err(CacheError::Closed | CacheError::Cancelled)
    ));
    assert_eq!(
        original.peer_identity(scope()).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(server.calls(), [Call::Identify]);
    drop(gate);
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn live_denial_fences_warm_and_pending_reads_but_outage_does_not() {
    use crate::support::RpcFault;
    use http::StatusCode;
    use std::sync::Arc;
    use weft_core::files::FileError;

    let fixture = Fixture::new(CHUNK_SIZE + 17);
    let server = PeerServer::start(fixture.store.clone()).await;
    let cache = Arc::new(cache(&fixture));
    let peer = scoped(&server);
    let hash = &fixture.manifest.hash;
    let epoch = peer.file_epoch(hash);
    let other_path = fixture.directory.path().join("another");
    std::fs::write(&other_path, pattern(0, 32)).unwrap();
    let other = fixture.store.import_file(other_path).unwrap();
    let other_epoch = peer.file_epoch(&other.hash);
    let other_reader = cache.open_remote(other.clone(), peer.clone(), 60).unwrap();
    expect_block(submit(&other_reader, 0), 0).await;
    let reader = open(&cache, &fixture, peer.clone());
    let file = peer
        .scoped_file(&scope(), fixture.manifest.clone(), cache.clone())
        .await
        .unwrap();
    assert_eq!(file.chunk(hash, 0).await.unwrap(), pattern(0, CHUNK_SIZE));
    server.probe().rpc_fault(
        "/Manifest",
        RpcFault::ConnectError(StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
    );
    assert!(
        matches!(file.manifest(hash).await, Err(FileError::Remote(e)) if e.code == ErrorCode::Unavailable)
    );
    assert_eq!(peer.file_epoch(hash), epoch);
    expect_block(submit(&reader, 0), 0).await;
    let pending = submit(&reader, 0);
    server.probe().rpc_fault(
        "/Manifest",
        RpcFault::ConnectError(StatusCode::FORBIDDEN, "permission_denied"),
    );
    assert!(
        matches!(file.manifest(hash).await, Err(FileError::Remote(e)) if e.code == ErrorCode::PermissionDenied)
    );
    assert_ne!(peer.file_epoch(hash), epoch);
    assert_eq!(peer.file_epoch(&other.hash), other_epoch);
    expect_block(submit(&other_reader, 0), 0).await;
    other_reader.close().await.unwrap();
    for task in [pending, submit(&reader, 0)] {
        assert!(finish(task).await.err().unwrap().remote_file_denied());
    }
    let reopened = open(&cache, &fixture, peer.clone());
    let revoked = peer.file_epoch(hash);
    assert!(
        finish(submit(&reopened, 0))
            .await
            .err()
            .unwrap()
            .remote_file_denied()
    );
    assert_ne!(peer.file_epoch(hash), revoked);
    reopened.close().await.unwrap();
    server.probe().clear_rpc_fault("/Manifest");
    let rebound = peer.file_epoch(hash);
    let fresh = peer
        .scoped_file(&scope(), fixture.manifest.clone(), cache.clone())
        .await
        .unwrap();
    assert_eq!(fresh.manifest(hash).await.unwrap(), fixture.manifest);
    assert_eq!(peer.file_epoch(hash), rebound);
    assert!(file.manifest(hash).await.is_err());
    assert!(
        finish(submit(&reader, 0))
            .await
            .err()
            .unwrap()
            .remote_file_denied()
    );
    let new_reader = open(&cache, &fixture, peer.clone());
    expect_block(submit(&new_reader, 0), 0).await;
    new_reader.close().await.unwrap();
    close(&cache, &reader).await;
    peer.close().await;
    server.close().await;
}

#[tokio::test]
async fn late_file_and_cache_denials_preserve_reauthorized_reads() {
    use crate::support::{Fault, RpcFault};
    use http::StatusCode;
    use std::sync::Arc;
    use weft_core::files::FileError;

    let fixture = Fixture::new(2 * CHUNK_SIZE + 17);
    let server = PeerServer::start(fixture.store.clone()).await;
    let probe = server.probe();
    let cache = Arc::new(cache(&fixture));
    let peer = scoped(&server);
    let hash = &fixture.manifest.hash;
    let epoch = peer.file_epoch(hash);
    let file = peer
        .scoped_file(&scope(), fixture.manifest.clone(), cache.clone())
        .await
        .unwrap();
    assert_eq!(file.chunk(hash, 0).await.unwrap(), pattern(0, CHUNK_SIZE));

    // Hold both kinds of denial after the server has selected the response.
    let denied = RpcFault::ConnectError(StatusCode::FORBIDDEN, "permission_denied");
    let page_gate = probe.gate_next_rpc_fault();
    probe.rpc_fault("/ManifestPage", denied);
    let mut page = file.manifest_page(hash, 0);
    tokio::select! {
        _ = page_gate.entered() => {},
        _ = &mut page => panic!("page completed before release"),
    }
    probe.clear_rpc_fault("/ManifestPage");

    let reader = open(&cache, &fixture, peer.clone());
    let ticket_gate = probe.gate_next_rpc_fault();
    probe.rpc_fault(
        "/OpenRead",
        RpcFault::ConnectError(StatusCode::UNAUTHORIZED, "unauthenticated"),
    );
    // Account for the parallel page RPC before observing subsequent cache hits.
    *probe.page_ticket_barrier.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let ticket = submit(&reader, 1);
    ticket_gate.entered().await;
    *probe.page_ticket_barrier.lock().unwrap() = None;
    probe.clear_rpc_fault("/OpenRead");

    probe.rpc_fault("/Manifest", denied);
    assert!(
        matches!(file.manifest(hash).await, Err(FileError::Remote(e)) if e.code == ErrorCode::PermissionDenied)
    );
    probe.clear_rpc_fault("/Manifest");
    let rebound = peer.file_epoch(hash);
    assert_ne!(rebound, epoch);
    let fresh = peer
        .scoped_file(&scope(), fixture.manifest.clone(), cache.clone())
        .await
        .unwrap();
    assert_eq!(fresh.manifest(hash).await.unwrap(), fixture.manifest);
    let new_reader = open(&cache, &fixture, peer.clone());
    let calls = server.calls();
    let cold = submit(&new_reader, 1);
    // The later warm request fences admission of the same-block waiter.
    expect_block(submit(&new_reader, 0), 0).await;
    assert_eq!(server.calls(), calls, "warm reads must remain authorized");

    page_gate.release.cancel();
    assert!(
        matches!(page.await, Err(FileError::Remote(e)) if e.code == ErrorCode::PermissionDenied)
    );
    assert_eq!(peer.file_epoch(hash), rebound);
    ticket_gate.release.cancel();
    assert!(finish(ticket).await.err().unwrap().remote_file_denied());
    assert_eq!(peer.file_epoch(hash), rebound);
    expect_block(cold, 1).await;
    let calls = server.calls();
    expect_block(submit(&new_reader, 0), 0).await;
    assert_eq!(server.calls(), calls, "warm reads must remain authorized");
    assert_eq!(fresh.manifest(hash).await.unwrap(), fixture.manifest);
    assert!(
        finish(submit(&reader, 0))
            .await
            .err()
            .unwrap()
            .remote_file_denied()
    );

    // A final range denial from the current epoch still fences warm reads.
    probe.fault(2, Fault::Status(StatusCode::FORBIDDEN));
    assert!(matches!(
        finish(submit(&new_reader, 2)).await,
        Err(CacheError::Http(403))
    ));
    assert_ne!(peer.file_epoch(hash), rebound);
    assert!(fresh.manifest(hash).await.is_err());
    assert!(
        finish(submit(&new_reader, 0))
            .await
            .err()
            .unwrap()
            .remote_file_denied()
    );
    new_reader.close().await.unwrap();
    close(&cache, &reader).await;
    peer.close().await;
    server.close().await;
}

#[tokio::test]
async fn closing_the_first_peer_does_not_close_a_same_block_waiter() {
    let fixture = Fixture::new(CHUNK_SIZE + 17);
    let first = PeerServer::start(fixture.store.clone()).await;
    let second = PeerServer::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let old = scoped(&first);
    let fresh = scoped(&second);
    let reader = open(&cache, &fixture, old.clone());
    let reopened = open(&cache, &fixture, fresh.clone());
    expect_block(submit(&reopened, 0), 0).await;

    let mut gate = first.gate_next_identify();
    let pending = submit(&reader, 1);
    gate.entered().await;
    let cold = submit(&reopened, 1);
    expect_block(submit(&reopened, 0), 0).await;
    old.close().await;
    assert!(matches!(
        finish(pending).await,
        Err(CacheError::Closed | CacheError::Cancelled)
    ));
    drop(gate);
    expect_block(cold, 1).await;
    reader.close().await.unwrap();
    close(&cache, &reopened).await;
    fresh.close().await;
    first.close().await;
    second.close().await;
}
