use crate::{
    cache, close, read,
    support::{DEADLINE, Fixture, pattern, peer::scope},
};
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
};
use weft_core::{
    CancellationToken,
    client::Client,
    file_http::FileHttp,
    files::{CHUNK_SIZE, FileAuthorizer, FileStore},
    rpc::{self, Handler},
    server::{self, UnixFileAccess},
    service::Owner,
};
use weft_file_cache::{CacheError, Manifest, Priority, ReadPeer};

struct UnixServer {
    socket_path: PathBuf,
    owner: Arc<Owner>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl UnixServer {
    async fn start(socket_path: PathBuf, store: FileStore, owner: Arc<Owner>) -> Self {
        let _ = fs::remove_file(&socket_path);
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let file_http = FileHttp::new(store);
        let allow_all: FileAuthorizer = Arc::new(|_ctx, _hash| Box::pin(async { Ok(()) }));
        let stop = CancellationToken::new();
        let task = tokio::spawn(server::serve_unix_service_with_files(
            listener,
            rpc::service(Handler::Owner {
                owner: owner.clone(),
                allow_proxy: true,
            }),
            Some(UnixFileAccess::new(file_http, allow_all)),
            stop.clone(),
        ));
        Self {
            socket_path,
            owner,
            stop,
            task,
        }
    }

    fn client(&self) -> Client {
        Client::unix(self.socket_path.to_str().unwrap()).unwrap()
    }

    async fn stop(self) -> (PathBuf, Arc<Owner>) {
        self.stop.cancel();
        tokio::time::timeout(DEADLINE, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let _ = fs::remove_file(&self.socket_path);
        (self.socket_path, self.owner)
    }
}

#[tokio::test]
async fn unix_uds_range_reads_ticket_renewal_proxy_rejection_and_mismatch_detection() {
    let fixture = Fixture::new(CHUNK_SIZE * 3 + 23);
    let socket_path = fixture.directory.path().join("p.sock");
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let server = UnixServer::start(socket_path, fixture.store.clone(), owner).await;
    let client = server.client();
    let cache = cache(&fixture);

    // Reject UDS clients carrying proxy headers (x-weft-pair / x-weft-remote), and keep
    // ReadPeer::scoped restricted to authenticated HTTPS peers.
    let paired = client.via_pair("trove", "local", "nas").await.unwrap();
    assert!(matches!(
        cache.open_remote(fixture.manifest.clone(), paired.clone(), 60),
        Err(CacheError::Invalid(_))
    ));
    paired.close().await;

    let proxied = client.via_remote("http://127.0.0.1:1").unwrap();
    assert!(matches!(
        cache.open_remote(fixture.manifest.clone(), proxied.clone(), 60),
        Err(CacheError::Invalid(_))
    ));
    proxied.close().await;

    assert!(matches!(
        ReadPeer::scoped(client.clone(), scope(), "local-node".into()),
        Err(CacheError::Invalid(_))
    ));

    // Direct local UDS client opens a fixed-version CacheReader and serves verified Range reads.
    let reader = cache
        .open_remote(fixture.manifest.clone(), client.clone(), 60)
        .unwrap();
    let (cold, cold_obs) = tokio::time::timeout(
        DEADLINE,
        reader
            .read_at(7, 41, Priority::Foreground, CancellationToken::new())
            .unwrap()
            .wait_observed(),
    )
    .await
    .unwrap();
    assert_eq!(cold.unwrap().as_slice(), pattern(7, 41));
    assert_eq!(cold_obs.block.source, Some("remote"));
    assert_eq!(cold_obs.block.status, Some(206));
    assert!(cold_obs.block.manifest_rpc);
    assert!(cold_obs.block.page_rpc);
    assert_eq!(cold_obs.block.ticket_rpcs, 1);

    // Warm read on the same block hits the local disk cache without contacting UDS.
    let (warm, warm_obs) = tokio::time::timeout(
        DEADLINE,
        reader
            .read_at(100, 140, Priority::Foreground, CancellationToken::new())
            .unwrap()
            .wait_observed(),
    )
    .await
    .unwrap();
    assert_eq!(warm.unwrap().as_slice(), pattern(100, 140));
    assert_eq!(warm_obs.block.source, Some("cache"));
    assert_eq!(warm_obs.block.received_bytes, 0);

    // Deterministically invalidate the cached read ticket by restarting the UDS server with a
    // fresh FileHttp instance on the same socket path. The existing reader must observe 403,
    // renew its pinned same-hash ticket via OpenRead, and deliver chunk 1 verified bytes.
    let (socket_path, owner) = server.stop().await;
    assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 0);
    let server = UnixServer::start(socket_path, fixture.store.clone(), owner).await;

    let chunk1_start = (CHUNK_SIZE + 5) as u64;
    let chunk1_end = (CHUNK_SIZE + 39) as u64;
    let (renewed, renew_obs) = tokio::time::timeout(
        DEADLINE,
        reader
            .read_at(
                chunk1_start,
                chunk1_end,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .unwrap()
            .wait_observed(),
    )
    .await
    .unwrap();
    assert_eq!(
        renewed.unwrap().as_slice(),
        pattern(chunk1_start as usize, chunk1_end as usize)
    );
    assert_eq!(renew_obs.block.source, Some("remote"));
    assert_eq!(renew_obs.block.expiry_status, Some(403));
    assert_eq!(renew_obs.block.status, Some(206));
    assert_eq!(renew_obs.block.ticket_rpcs, 1);
    assert!(renew_obs.block.renewal_us.is_some());
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 2);

    // Version / size mismatch is rejected both locally (against an already-cached entry) and
    // remotely (against the UDS daemon's Manifest RPC before any Range GET is issued).
    let wrong_size = Manifest {
        hash: fixture.manifest.hash.clone(),
        size: fixture.manifest.size + 1,
    };
    assert!(matches!(
        cache.open_remote(wrong_size.clone(), client.clone(), 60),
        Err(CacheError::Integrity(_))
    ));
    let fresh_cache = weft_file_cache::FileCache::open(
        fixture.directory.path().join("fresh-cache"),
        weft_file_cache::CacheLimits::default(),
    )
    .unwrap();
    let mismatched_reader = fresh_cache
        .open_remote(wrong_size, client.clone(), 60)
        .unwrap();
    let mismatch_err = read(&mismatched_reader, 0, 16, Priority::Foreground)
        .await
        .err()
        .expect("mismatched manifest size must fail");
    assert!(
        matches!(mismatch_err, CacheError::Integrity(_)),
        "{mismatch_err:?}"
    );
    assert!(matches!(
        tokio::time::timeout(DEADLINE, mismatched_reader.close())
            .await
            .unwrap(),
        Err(CacheError::Integrity(_))
    ));
    assert!(matches!(
        tokio::time::timeout(DEADLINE, fresh_cache.close())
            .await
            .unwrap(),
        Err(CacheError::Integrity(_))
    ));
    let fresh_state = fresh_cache.snapshot();
    assert!(fresh_state.closing);
    assert_eq!(
        (
            fresh_state.requests,
            fresh_state.in_flight,
            fresh_state.resident_bytes,
            fresh_state.pins
        ),
        (0, 0, 0, 0)
    );

    // Missing / different hash fails cleanly without polluting cache coverage.
    let unknown = Manifest {
        hash: "a".repeat(64),
        size: 64,
    };
    let unknown_reader = cache
        .open_remote(unknown.clone(), client.clone(), 60)
        .unwrap();
    let unknown_err = read(&unknown_reader, 0, 16, Priority::Foreground)
        .await
        .err()
        .expect("missing hash must fail");
    assert!(
        matches!(unknown_err, CacheError::Source(_)),
        "{unknown_err:?}"
    );
    assert_eq!(cache.coverage(&unknown).unwrap().cached_blocks, 0);
    // Clean close of primary cache and healthy reader before testing disk corruption on a
    // separate cache instance.
    let _ = tokio::time::timeout(DEADLINE, unknown_reader.close())
        .await
        .unwrap();
    close(&cache, &reader).await;

    // Corrupt an unread chunk in the local daemon's CAS object; the verified read path must
    // reject the damaged chunk and never persist corrupt bytes into the cache.
    let object_path = fixture.store.ready_path(&fixture.manifest.hash).unwrap();
    let mut object = OpenOptions::new().write(true).open(&object_path).unwrap();
    object
        .seek(SeekFrom::Start((CHUNK_SIZE * 2) as u64))
        .unwrap();
    object
        .write_all(&[pattern(CHUNK_SIZE * 2, CHUNK_SIZE * 2 + 1)[0] ^ 0xff])
        .unwrap();
    object.sync_all().unwrap();
    let corrupt_cache = weft_file_cache::FileCache::open(
        fixture.directory.path().join("corrupt-cache"),
        weft_file_cache::CacheLimits::default(),
    )
    .unwrap();
    let corrupt_reader = corrupt_cache
        .open_remote(fixture.manifest.clone(), client.clone(), 60)
        .unwrap();
    let corrupt_err = read(
        &corrupt_reader,
        CHUNK_SIZE * 2,
        CHUNK_SIZE * 2 + 16,
        Priority::Foreground,
    )
    .await
    .err()
    .expect("corrupted chunk must fail");
    assert!(
        matches!(
            corrupt_err,
            CacheError::Source(_) | CacheError::Integrity(_)
        ),
        "{corrupt_err:?}"
    );
    assert_eq!(
        corrupt_cache
            .coverage(&fixture.manifest)
            .unwrap()
            .cached_blocks,
        0
    );
    let _ = tokio::time::timeout(DEADLINE, corrupt_reader.close())
        .await
        .unwrap();
    let _ = tokio::time::timeout(DEADLINE, corrupt_cache.close())
        .await
        .unwrap();
    let corrupt_state = corrupt_cache.snapshot();
    assert!(corrupt_state.closing);
    assert_eq!(
        (
            corrupt_state.requests,
            corrupt_state.in_flight,
            corrupt_state.resident_bytes,
            corrupt_state.pins
        ),
        (0, 0, 0, 0)
    );

    // Clean close leaves zero active requests, zero in-flight tasks, zero cache pins,
    // zero client calls/watches, and zero CAS file pins.
    client.close().await;
    assert_eq!(client.stats.calls.load(Ordering::Acquire), 0);
    assert_eq!(client.stats.watches.load(Ordering::Acquire), 0);
    let (_, owner) = server.stop().await;
    assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    owner.close().await.unwrap();
}
