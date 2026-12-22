#![cfg(not(target_arch = "wasm32"))]

mod scoped_read_peer;
mod support;
#[cfg(unix)]
mod unix_uds;

use futures::poll;
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use support::{DEADLINE, Fault, Fixture, RpcFault, Server, pattern};
use weft_core::files::CHUNK_SIZE;
use weft_file_cache::{
    CacheError, CacheLimits, CacheReader, CacheResult, CancellationToken, FileCache,
    MAX_BACKGROUND_REQUESTS, MAX_FOREGROUND_REQUESTS, MAX_IN_FLIGHT, MAX_PREFETCH_REQUESTS,
    MAX_REQUESTS, Manifest, Priority, READ_RESERVATION, ReadBuffer,
};

fn cache(fixture: &Fixture) -> FileCache {
    FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap()
}

fn remote(cache: &FileCache, fixture: &Fixture, server: &Server) -> CacheReader {
    cache
        .open_remote(fixture.manifest.clone(), server.client.clone(), 60)
        .unwrap()
}

async fn read(
    reader: &CacheReader,
    start: usize,
    end: usize,
    priority: Priority,
) -> CacheResult<ReadBuffer> {
    tokio::time::timeout(
        DEADLINE,
        reader
            .read_at(start as u64, end as u64, priority, CancellationToken::new())?
            .wait(),
    )
    .await
    .expect("read must terminate")
}

async fn close(cache: &FileCache, reader: &CacheReader) {
    tokio::time::timeout(DEADLINE, reader.close())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(DEADLINE, cache.close())
        .await
        .unwrap()
        .unwrap();
    let state = cache.snapshot();
    assert!(state.closing);
    assert_eq!(
        (
            state.requests,
            state.in_flight,
            state.resident_bytes,
            state.pins
        ),
        (0, 0, 0, 0)
    );
}

#[tokio::test]
async fn cold_page_and_ticket_overlap_before_verified_delivery_and_warm_reuse() {
    let fixture = Fixture::new(CHUNK_SIZE + 29);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
    *server.probe.page_ticket_barrier.lock().unwrap() = Some(barrier.clone());
    let start = CHUNK_SIZE as u64 + 3;
    let request = || {
        reader
            .read_at(
                start,
                start + 7,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .unwrap()
    };
    let cold = request();
    let shared = request();
    // Neither control RPC can complete until the other has reached the server.
    tokio::time::timeout(DEADLINE, barrier.wait())
        .await
        .expect("independent control requests must overlap");
    *server.probe.page_ticket_barrier.lock().unwrap() = None;
    let (cold, observed) = tokio::time::timeout(DEADLINE, cold.wait_observed())
        .await
        .unwrap();
    let cold = cold.unwrap();
    assert_eq!(cold.as_slice(), pattern(CHUNK_SIZE + 3, CHUNK_SIZE + 10));
    let (shared, other) = tokio::time::timeout(DEADLINE, shared.wait_observed())
        .await
        .unwrap();
    assert_eq!(shared.unwrap().as_slice(), cold.as_slice());
    assert_eq!(observed.block_id, Some(observed.request_id));
    assert_eq!(other.block_id, observed.block_id);
    assert_ne!(other.request_id, observed.request_id);
    assert_eq!(other.observers, 2);
    assert_eq!(observed.block.source, Some("remote"));
    assert_eq!(observed.block.status, Some(206));
    assert_eq!(observed.block.received_bytes, 29);
    assert!(observed.block.manifest_rpc && observed.block.page_rpc);
    assert_eq!(observed.block.ticket_rpcs, 1);
    assert!(observed.block.first_byte_us.is_some());
    assert!(observed.block.page_us.is_some() && observed.block.ticket_us.is_some());
    assert!(observed.block.verify_us.is_some() && observed.block.write_us.is_some());
    drop(cold);
    let (warm, observed) = tokio::time::timeout(DEADLINE, request().wait_observed())
        .await
        .unwrap();
    assert_eq!(
        warm.unwrap().as_slice(),
        pattern(CHUNK_SIZE + 3, CHUNK_SIZE + 10)
    );
    assert_eq!(observed.block.source, Some("cache"));
    assert!(observed.block.disk_us.is_some());
    assert_eq!(observed.block.first_byte_us, None);
    assert_eq!(observed.block.received_bytes, 0);
    assert_eq!(reader.active_requests(), 0);
    assert_eq!(server.probe.count(), 1);
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn nonsequential_ranges_verify_full_chunks_and_track_sparse_coverage() {
    let fixture = Fixture::new(4 * CHUNK_SIZE + 19);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    assert_eq!(reader.manifest(), &fixture.manifest);
    assert_eq!(server.probe.count(), 0);
    assert_eq!(
        server.probe.controls.load(Ordering::Acquire),
        0,
        "open does not fetch or scan"
    );

    let start = 4 * CHUNK_SIZE + 4;
    let end = fixture.manifest.size as usize;
    let buffer = read(&reader, start, end, Priority::Foreground)
        .await
        .unwrap();
    assert_eq!(buffer.as_slice(), pattern(start, end));
    drop(buffer);
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(
        (
            coverage.cached_bytes,
            coverage.contiguous_bytes,
            coverage.cached_blocks
        ),
        (19, 0, 1)
    );
    assert!(!coverage.all_blocks_cached);

    let buffer = read(
        &reader,
        CHUNK_SIZE - 5,
        CHUNK_SIZE + 7,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(
        buffer.len(),
        5,
        "return only the first verified block slice"
    );
    assert_eq!(buffer.as_slice(), pattern(CHUNK_SIZE - 5, CHUNK_SIZE));
    drop(buffer);
    drop(
        read(&reader, CHUNK_SIZE, CHUNK_SIZE + 7, Priority::Foreground)
            .await
            .unwrap(),
    );
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(coverage.contiguous_bytes, 2 * CHUNK_SIZE as u64);
    assert_eq!(coverage.cached_bytes, 2 * CHUNK_SIZE as u64 + 19);
    assert_eq!(coverage.cached_blocks, 3);
    assert_eq!(server.probe.count(), 3);
    assert_eq!(
        server.probe.chunk_rpcs.load(Ordering::Acquire),
        0,
        "body bytes use actual HTTP Range"
    );
    let ranges = server.probe.ranges.lock().unwrap().clone();
    assert_eq!(
        ranges[0],
        (
            fixture.manifest.hash.clone(),
            4 * CHUNK_SIZE as u64,
            fixture.manifest.size - 1
        )
    );
    assert_eq!(ranges[1].2 - ranges[1].1 + 1, CHUNK_SIZE as u64);

    drop(
        read(&reader, start, end, Priority::Foreground)
            .await
            .unwrap(),
    );
    assert_eq!(server.probe.count(), 3, "verified disk hit performs no GET");
    assert!(
        read(&reader, end, end, Priority::Foreground)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        reader.read_at(2, 1, Priority::Foreground, CancellationToken::new()),
        Err(CacheError::Invalid(_))
    ));
    assert!(matches!(
        reader.read_at(
            0,
            fixture.manifest.size + 1,
            Priority::Foreground,
            CancellationToken::new()
        ),
        Err(CacheError::Invalid(_))
    ));
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn reopen_retains_only_complete_random_records() {
    let fixture = Fixture::new(3 * CHUNK_SIZE + 7);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    drop(
        read(
            &reader,
            2 * CHUNK_SIZE + 3,
            2 * CHUNK_SIZE + 17,
            Priority::Foreground,
        )
        .await
        .unwrap(),
    );
    close(&cache, &reader).await;
    // Simulate a crash before publication, using this format's private canonical staging name.
    let pending = fixture
        .cache_root()
        .join("blocks")
        .join(format!("{}-{:016x}.pending", fixture.manifest.hash, 1));
    fs::write(&pending, b"unverified partial block").unwrap();
    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    assert!(!pending.exists());
    let coverage = reopened.coverage(&fixture.manifest).unwrap();
    assert_eq!(
        (
            coverage.cached_blocks,
            coverage.cached_bytes,
            coverage.contiguous_bytes
        ),
        (1, CHUNK_SIZE as u64, 0)
    );
    assert!(!coverage.all_blocks_cached);
    let reader = remote(&reopened, &fixture, &server);
    let buffer = read(
        &reader,
        2 * CHUNK_SIZE + 3,
        2 * CHUNK_SIZE + 17,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(
        buffer.as_slice(),
        pattern(2 * CHUNK_SIZE + 3, 2 * CHUNK_SIZE + 17)
    );
    drop(buffer);
    assert_eq!(server.probe.count(), 1);
    drop(
        read(
            &reader,
            CHUNK_SIZE + 1,
            CHUNK_SIZE + 2,
            Priority::Foreground,
        )
        .await
        .unwrap(),
    );
    assert_eq!(
        server.probe.count(),
        2,
        "partial staging must be fetched, never treated as ready"
    );
    close(&reopened, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn same_chunk_deduplicates_without_one_observer_cancelling_another() {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    let server = Server::start(fixture.store.clone()).await;
    let gate = server.probe.gate(1);
    let cache = cache(&fixture);
    let first = remote(&cache, &fixture, &server);
    let second = remote(&cache, &fixture, &server);
    let cancel = CancellationToken::new();
    let task_a = first
        .read_at(
            CHUNK_SIZE as u64 + 2,
            CHUNK_SIZE as u64 + 9,
            Priority::Background,
            cancel.clone(),
        )
        .unwrap();
    gate.entered().await;
    let task_b = second
        .read_at(
            CHUNK_SIZE as u64 + 5,
            CHUNK_SIZE as u64 + 13,
            Priority::Foreground,
            CancellationToken::new(),
        )
        .unwrap();
    cancel.cancel();
    first.begin_close();
    let close_a = first.close();
    tokio::pin!(close_a);
    assert!(
        poll!(&mut close_a).is_pending(),
        "cancel must still wait for the shared body owner"
    );
    assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 0);
    assert!(
        !gate.dropped.is_cancelled(),
        "second observer still owns the actual body"
    );
    gate.release.cancel();
    let (cancelled, report) = tokio::time::timeout(DEADLINE, task_a.wait_observed())
        .await
        .unwrap();
    assert!(matches!(cancelled, Err(CacheError::Cancelled)));
    assert_eq!(report.block_id, Some(report.request_id));
    let buffer = tokio::time::timeout(DEADLINE, task_b.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer.as_slice(), pattern(CHUNK_SIZE + 5, CHUNK_SIZE + 13));
    assert_eq!(server.probe.count(), 1);
    tokio::time::timeout(DEADLINE, &mut close_a)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cache.snapshot().resident_bytes,
        READ_RESERVATION,
        "another reader's buffer retains shared bytes"
    );
    drop(buffer);
    close(&cache, &second).await;
    server.close().await;
}

#[tokio::test]
async fn foreground_progresses_while_background_slots_are_blocked() {
    let fixture = Fixture::new(CHUNK_SIZE * 5);
    let server = Server::start(fixture.store.clone()).await;
    let zero = server.probe.gate(0);
    let one = server.probe.gate(1);
    let two = server.probe.gate(2);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let a = reader
        .read_at(0, 1, Priority::Background, CancellationToken::new())
        .unwrap();
    let b = reader
        .read_at(
            CHUNK_SIZE as u64,
            CHUNK_SIZE as u64 + 1,
            Priority::Background,
            CancellationToken::new(),
        )
        .unwrap();
    zero.entered().await;
    one.entered().await;
    let c = reader
        .read_at(
            2 * CHUNK_SIZE as u64,
            2 * CHUNK_SIZE as u64 + 1,
            Priority::Background,
            CancellationToken::new(),
        )
        .unwrap();
    let foreground = read(
        &reader,
        3 * CHUNK_SIZE + 8,
        3 * CHUNK_SIZE + 19,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(
        foreground.as_slice(),
        pattern(3 * CHUNK_SIZE + 8, 3 * CHUNK_SIZE + 19)
    );
    assert!(
        !two.entered.is_cancelled(),
        "a third background job cannot consume a reserved foreground slot"
    );
    assert_eq!(server.probe.count(), 3);
    assert_eq!(server.probe.peak.load(Ordering::Acquire), 3);
    drop(foreground);
    zero.release.cancel();
    drop(
        tokio::time::timeout(DEADLINE, a.wait())
            .await
            .unwrap()
            .unwrap(),
    );
    two.entered().await;
    one.release.cancel();
    two.release.cancel();
    drop(
        tokio::time::timeout(DEADLINE, b.wait())
            .await
            .unwrap()
            .unwrap(),
    );
    drop(
        tokio::time::timeout(DEADLINE, c.wait())
            .await
            .unwrap()
            .unwrap(),
    );
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn seek_cancels_old_prefetch_and_a_new_read_keeps_its_own_scope() {
    let fixture = Fixture::new(CHUNK_SIZE * 3);
    let server = Server::start(fixture.store.clone()).await;
    let gate = server.probe.gate(0);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let old = reader
        .read_at(0, 17, Priority::Prefetch, CancellationToken::new())
        .unwrap();
    gate.entered().await;
    reader.cancel_prefetch();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, old.wait()).await.unwrap(),
        Err(CacheError::Cancelled)
    ));
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 0);
    server.probe.clear_gate(0);
    let buffer = read(&reader, 0, 17, Priority::Foreground).await.unwrap();
    assert_eq!(buffer.as_slice(), pattern(0, 17));
    drop(buffer);
    // A new prefetch token remains live after replacement.
    drop(
        read(&reader, CHUNK_SIZE + 1, CHUNK_SIZE + 7, Priority::Prefetch)
            .await
            .unwrap(),
    );
    assert_eq!(server.probe.count(), 3);
    close(&cache, &reader).await;
    server.close().await;
    gate.dropped().await;
}

#[tokio::test]
async fn admission_is_bounded_even_for_coalesced_observers() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let gate = server.probe.gate(0);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let mut tasks = Vec::new();
    for (priority, limit) in [
        (Priority::Foreground, MAX_FOREGROUND_REQUESTS),
        (Priority::Prefetch, MAX_PREFETCH_REQUESTS),
        (Priority::Background, MAX_BACKGROUND_REQUESTS),
    ] {
        for _ in 0..limit {
            tasks.push(
                reader
                    .read_at(0, 1, priority, CancellationToken::new())
                    .unwrap(),
            );
        }
        assert!(matches!(
            reader.read_at(0, 1, priority, CancellationToken::new()),
            Err(CacheError::Busy)
        ));
    }
    gate.entered().await;
    assert_eq!(cache.snapshot().requests, MAX_REQUESTS);
    assert_eq!(cache.snapshot().in_flight, 1);
    assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
    assert_eq!(server.probe.count(), 1);
    reader.begin_close();
    for task in tasks {
        assert!(matches!(
            tokio::time::timeout(DEADLINE, task.wait()).await.unwrap(),
            Err(CacheError::Cancelled)
        ));
    }
    assert!(matches!(
        reader.read_at(0, 1, Priority::Foreground, CancellationToken::new()),
        Err(CacheError::Closed)
    ));
    close(&cache, &reader).await;
    assert_eq!(fixture.record_count(), 0);
    server.close().await;
    gate.dropped().await;
}

#[tokio::test]
async fn returned_buffers_hold_budget_and_close_until_released() {
    let fixture = Fixture::new(CHUNK_SIZE * 6);
    let server = Server::start(fixture.store.clone()).await;
    let cache = FileCache::open(
        fixture.cache_root(),
        CacheLimits {
            resident_bytes: 4 * READ_RESERVATION,
            ..CacheLimits::default()
        },
    )
    .unwrap();
    let reader = remote(&cache, &fixture, &server);
    let mut buffers = Vec::new();
    for index in 0..4 {
        buffers.push(
            read(
                &reader,
                index * CHUNK_SIZE,
                index * CHUNK_SIZE + 1,
                Priority::Foreground,
            )
            .await
            .unwrap(),
        );
    }
    assert_eq!(cache.snapshot().resident_bytes, 4 * READ_RESERVATION);
    assert!(matches!(
        read(
            &reader,
            4 * CHUNK_SIZE,
            4 * CHUNK_SIZE + 1,
            Priority::Foreground
        )
        .await,
        Err(CacheError::Busy)
    ));
    assert_eq!(server.probe.count(), 4);
    drop(buffers.pop());
    buffers.push(
        read(
            &reader,
            4 * CHUNK_SIZE,
            4 * CHUNK_SIZE + 1,
            Priority::Foreground,
        )
        .await
        .unwrap(),
    );
    let close = reader.close();
    tokio::pin!(close);
    assert!(poll!(&mut close).is_pending());
    assert_eq!(cache.snapshot().pins, 1);
    assert_eq!(cache.snapshot().requests, 4);
    drop(buffers);
    tokio::time::timeout(DEADLINE, &mut close)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(DEADLINE, cache.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().pins, 0);
    server.close().await;
}

#[tokio::test]
async fn close_waiter_and_read_observer_drop_do_not_abandon_owned_work() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let gate = server.probe.gate(0);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let task = reader
        .read_at(0, 5, Priority::Foreground, CancellationToken::new())
        .unwrap();
    gate.entered().await;
    let pin = cache.pin(&fixture.manifest).unwrap();
    let mut abandoned_close = Box::pin(cache.close());
    assert!(poll!(abandoned_close.as_mut()).is_pending());
    drop(abandoned_close);
    drop(task);
    tokio::time::timeout(DEADLINE, reader.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(
        cache.snapshot().pins,
        1,
        "external base retention survives observer cancellation"
    );
    assert!(matches!(
        FileCache::open(fixture.cache_root(), CacheLimits::default()),
        Err(CacheError::Busy)
    ));
    drop(pin);
    tokio::time::timeout(DEADLINE, cache.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.record_count(), 0);
    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    reopened.close().await.unwrap();
    server.close().await;
    gate.dropped().await;
}

#[tokio::test]
async fn expired_tickets_renew_only_the_opened_manifest() {
    let fixture = Fixture::new(CHUNK_SIZE * 3);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = cache
        .open_remote(fixture.manifest.clone(), server.client.clone(), 1)
        .unwrap();
    drop(read(&reader, 0, 7, Priority::Foreground).await.unwrap());
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);
    // Real FileHttp expiry; this is not an injected OpenRead/403 success path.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let replacement = fixture.directory.path().join("replacement");
    fs::write(&replacement, vec![0x55; CHUNK_SIZE * 3]).unwrap();
    let newer = fixture.store.import_file(replacement).unwrap();
    assert_ne!(newer.hash, fixture.manifest.hash);
    let buffer = read(
        &reader,
        CHUNK_SIZE + 2,
        CHUNK_SIZE + 29,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(buffer.as_slice(), pattern(CHUNK_SIZE + 2, CHUNK_SIZE + 29));
    drop(buffer);
    assert_eq!(reader.manifest(), &fixture.manifest);
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 2);
    assert_eq!(
        server.probe.statuses.lock().unwrap().as_slice(),
        &[206, 403, 206]
    );
    assert!(
        server
            .probe
            .ranges
            .lock()
            .unwrap()
            .iter()
            .all(|(hash, _, _)| hash == &fixture.manifest.hash)
    );
    let reader_new = cache.open_remote(newer, server.client.clone(), 60).unwrap();
    let buffer = read(&reader_new, 0, 9, Priority::Foreground).await.unwrap();
    assert_eq!(buffer.as_slice(), &[0x55; 9]);
    drop(buffer);
    reader_new.close().await.unwrap();
    close(&cache, &reader).await;
    server.close().await;
}

async fn rejected_body(fault: Fault) {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    let server = Server::start(fixture.store.clone()).await;
    server.probe.fault(1, fault);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let task = reader
        .read_at(
            CHUNK_SIZE as u64 + 1,
            CHUNK_SIZE as u64 + 8,
            Priority::Foreground,
            CancellationToken::new(),
        )
        .unwrap();
    let (result, observation) = tokio::time::timeout(DEADLINE, task.wait_observed())
        .await
        .unwrap();
    assert_eq!(observation.block.source, Some("remote"));
    assert_eq!(observation.block.write_us, None);
    if matches!(fault, Fault::Corrupt) {
        assert_eq!(observation.block.phase, Some("verify"));
        assert!(observation.block.verify_us.is_some());
        assert_eq!(observation.block.received_bytes, CHUNK_SIZE as u64);
    }
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("faulty chunk was returned"),
    };
    match fault {
        Fault::Status(status) => {
            assert!(
                matches!(&error, CacheError::Http(code) if *code == status.as_u16()),
                "{error:?}"
            );
        }
        _ => assert!(matches!(&error, CacheError::Integrity(_)), "{error:?}"),
    }
    assert!(!error.remote_unavailable());
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_bytes, 0);
    assert_eq!(fixture.record_count(), 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    if matches!(
        fault,
        Fault::Status(http::StatusCode::UNAUTHORIZED | http::StatusCode::FORBIDDEN)
    ) {
        assert!(error.remote_file_denied());
        close(&cache, &reader).await;
        server.close().await;
        return;
    }
    let message = error.to_string();
    assert_eq!(reader.close().await.unwrap_err().to_string(), message);
    assert_eq!(reader.close().await.unwrap_err().to_string(), message);
    assert_eq!(cache.close().await.unwrap_err().to_string(), message);
    assert_eq!(cache.close().await.unwrap_err().to_string(), message);
    assert_eq!(cache.snapshot().pins, 0);
    server.close().await;
}

async fn transient_body_fault(fault: Fault) {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    let server = Server::start(fixture.store.clone()).await;
    server.probe.fault(1, fault);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let error = read(
        &reader,
        CHUNK_SIZE + 1,
        CHUNK_SIZE + 8,
        Priority::Foreground,
    )
    .await
    .err()
    .expect("faulty chunk was returned");
    match fault {
        Fault::Disconnect | Fault::Short => {
            assert!(matches!(&error, CacheError::Source(_)), "{error:?}");
            assert!(error.remote_unavailable(), "{error:?}");
        }
        Fault::Status(status) => {
            assert!(
                matches!(&error, CacheError::Http(code) if *code == status.as_u16()),
                "{error:?}"
            );
            assert!(error.remote_unavailable(), "{error:?}");
            assert_eq!(
                error.remote_timed_out(),
                matches!(status.as_u16(), 408 | 504),
                "{error:?}"
            );
        }
        _ => panic!("expected transient fault"),
    }
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_bytes, 0);
    assert_eq!(fixture.record_count(), 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert!(cache.snapshot().error.is_none());

    server.probe.clear_fault(1);
    let buffer = read(
        &reader,
        CHUNK_SIZE + 1,
        CHUNK_SIZE + 8,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(buffer.as_slice(), pattern(CHUNK_SIZE + 1, CHUNK_SIZE + 8));
    drop(buffer);
    assert_eq!(
        cache.coverage(&fixture.manifest).unwrap().cached_bytes,
        CHUNK_SIZE as u64
    );
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn corruption_never_publishes_or_returns_a_slice() {
    rejected_body(Fault::Corrupt).await;
}
#[tokio::test]
async fn short_body_never_becomes_cached_coverage() {
    transient_body_fault(Fault::Short).await;
}
#[tokio::test]
async fn disconnected_body_stays_local_and_allows_retry() {
    transient_body_fault(Fault::Disconnect).await;
}
#[tokio::test]
async fn transient_http_status_stays_local_and_allows_retry() {
    for status in [
        http::StatusCode::REQUEST_TIMEOUT,
        http::StatusCode::TOO_MANY_REQUESTS,
        http::StatusCode::INTERNAL_SERVER_ERROR,
        http::StatusCode::BAD_GATEWAY,
        http::StatusCode::SERVICE_UNAVAILABLE,
        http::StatusCode::GATEWAY_TIMEOUT,
    ] {
        transient_body_fault(Fault::Status(status)).await;
    }
}
#[tokio::test]
async fn persistent_unauthorized_http_status_stays_local_to_the_read() {
    for status in [http::StatusCode::UNAUTHORIZED, http::StatusCode::FORBIDDEN] {
        rejected_body(Fault::Status(status)).await;
    }
}
#[tokio::test]
async fn mismatched_range_identity_is_rejected() {
    for fault in [Fault::Etag, Fault::Range, Fault::Length] {
        rejected_body(fault).await;
    }
}

#[tokio::test]
async fn remote_server_restart_preserves_reader_and_renews_ticket() {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);

    // Populate chunk 0 and cache a read ticket before stopping the server.
    let first = read(&reader, 0, 13, Priority::Foreground).await.unwrap();
    assert_eq!(first.as_slice(), pattern(0, 13));
    drop(first);
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);

    let (addr, client) = server.stop_listener().await;
    let error = read(
        &reader,
        CHUNK_SIZE + 5,
        CHUNK_SIZE + 19,
        Priority::Foreground,
    )
    .await
    .err()
    .expect("read against stopped server must fail");
    assert!(matches!(&error, CacheError::Source(_)), "{error:?}");
    assert!(error.remote_unavailable(), "{error:?}");
    assert!(!error.remote_timed_out(), "{error:?}");
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(coverage.cached_blocks, 1);
    assert_eq!(coverage.cached_bytes, CHUNK_SIZE as u64);
    assert_eq!(fixture.record_count(), 1);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert!(cache.snapshot().error.is_none());

    // Restart with a fresh FileHttp instance so the cached ticket must renew.
    let restarted = Server::restart(fixture.store.clone(), addr, client).await;
    let second = read(
        &reader,
        CHUNK_SIZE + 5,
        CHUNK_SIZE + 19,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(second.as_slice(), pattern(CHUNK_SIZE + 5, CHUNK_SIZE + 19));
    drop(second);
    assert_eq!(
        restarted.probe.statuses.lock().unwrap().as_slice(),
        &[403, 206]
    );
    assert_eq!(restarted.probe.tickets.load(Ordering::Acquire), 1);
    assert!(cache.coverage(&fixture.manifest).unwrap().all_blocks_cached);
    close(&cache, &reader).await;
    restarted.close().await;
}

#[tokio::test]
async fn rpc_body_disconnect_proxy_outages_and_peer_429_stay_local_while_oversized_and_server_errors_remain_retained()
 {
    // Transient RPC failures: body disconnect, plain proxy 500/504, and genuine peer 429.
    for (method, fault, timed_out) in [
        ("/ManifestPage", RpcFault::BodyDisconnect, false),
        ("/OpenRead", RpcFault::BodyDisconnect, false),
        (
            "/Manifest",
            RpcFault::PlainHttp(http::StatusCode::INTERNAL_SERVER_ERROR),
            false,
        ),
        (
            "/ManifestPage",
            RpcFault::PlainHttp(http::StatusCode::GATEWAY_TIMEOUT),
            true,
        ),
        (
            "/ManifestPage",
            RpcFault::ConnectError(http::StatusCode::TOO_MANY_REQUESTS, "resource_exhausted"),
            false,
        ),
    ] {
        let fixture = Fixture::new(CHUNK_SIZE * 2);
        let server = Server::start(fixture.store.clone()).await;
        server.probe.rpc_fault(method, fault);
        let cache = cache(&fixture);
        let reader = remote(&cache, &fixture, &server);
        let error = read(&reader, 0, 13, Priority::Foreground)
            .await
            .err()
            .expect("injected RPC fault must fail read");
        assert!(error.remote_unavailable(), "{method}: {error:?}");
        assert_eq!(error.remote_timed_out(), timed_out, "{method}: {error:?}");
        assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_bytes, 0);
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert!(cache.snapshot().error.is_none());

        server.probe.clear_rpc_fault(method);
        let buffer = read(&reader, 0, 13, Priority::Foreground).await.unwrap();
        assert_eq!(buffer.as_slice(), pattern(0, 13));
        drop(buffer);
        close(&cache, &reader).await;
        server.close().await;
    }

    // Retained RPC failures: oversized HTTP 200 reply and genuine Connect server Internal/Unknown.
    for (method, fault, expect_integrity) in [
        ("/ManifestPage", RpcFault::OversizedOk, true),
        (
            "/Manifest",
            RpcFault::ConnectError(http::StatusCode::INTERNAL_SERVER_ERROR, "internal"),
            false,
        ),
        (
            "/Manifest",
            RpcFault::ConnectError(http::StatusCode::INTERNAL_SERVER_ERROR, "unknown"),
            false,
        ),
    ] {
        let fixture = Fixture::new(CHUNK_SIZE * 2);
        let server = Server::start(fixture.store.clone()).await;
        server.probe.rpc_fault(method, fault);
        let cache = cache(&fixture);
        let reader = remote(&cache, &fixture, &server);
        let error = read(&reader, 0, 13, Priority::Foreground)
            .await
            .err()
            .expect("retained RPC fault must fail read");
        assert!(!error.remote_unavailable(), "{method}: {error:?}");
        if expect_integrity {
            assert!(matches!(error, CacheError::Integrity(_)), "{error:?}");
        }
        assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_bytes, 0);
        assert!(reader.close().await.is_err());
        assert!(cache.close().await.is_err());
        server.close().await;
    }
}

#[tokio::test]
async fn remote_size_mismatch_is_rejected_before_content_request() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let expected = Manifest {
        size: fixture.manifest.size - 1,
        ..fixture.manifest.clone()
    };
    let reader = cache
        .open_remote(expected, server.client.clone(), 60)
        .unwrap();
    assert!(matches!(
        read(&reader, 0, 1, Priority::Foreground).await,
        Err(CacheError::Integrity(_))
    ));
    assert_eq!(server.probe.count(), 0);
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 0);
    assert!(matches!(
        reader.close().await,
        Err(CacheError::Integrity(_))
    ));
    assert!(matches!(cache.close().await, Err(CacheError::Integrity(_))));
    server.close().await;
}

#[tokio::test]
async fn pins_prevent_eviction_and_dirty_and_cas_paths_are_untouched() {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    let dirty = fixture.directory.path().join("dirty");
    fs::create_dir(&dirty).unwrap();
    fs::write(dirty.join("pending-publish"), b"durable owner data").unwrap();
    let server = Server::start(fixture.store.clone()).await;
    let cache = FileCache::open(
        fixture.cache_root(),
        CacheLimits {
            blocks: 1,
            ..CacheLimits::default()
        },
    )
    .unwrap();
    let reader = remote(&cache, &fixture, &server);
    let pin = cache.pin(&fixture.manifest).unwrap();
    let extra_pin = pin.clone();
    assert_eq!(pin.manifest(), &fixture.manifest);
    let buffer = read(&reader, 0, 1, Priority::Foreground).await.unwrap();
    assert_eq!(cache.evict_unpinned(u64::MAX).unwrap(), 0);
    assert!(matches!(
        read(&reader, CHUNK_SIZE, CHUNK_SIZE + 1, Priority::Foreground).await,
        Err(CacheError::Busy)
    ));
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 1);
    assert_eq!(fixture.record_count(), 1);
    drop(buffer);
    reader.close().await.unwrap();
    drop(pin);
    assert_eq!(cache.evict_unpinned(u64::MAX).unwrap(), 0);
    drop(extra_pin);
    assert_eq!(
        cache.evict_unpinned(u64::MAX).unwrap(),
        CHUNK_SIZE as u64 + 120
    );
    assert_eq!(cache.snapshot().disk_bytes, 0);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 0);
    assert_eq!(
        fs::read(dirty.join("pending-publish")).unwrap(),
        b"durable owner data"
    );
    assert_eq!(
        fs::read(fixture.object()).unwrap(),
        pattern(0, CHUNK_SIZE * 2)
    );
    cache.close().await.unwrap();
    assert!(matches!(
        FileCache::open(&dirty, CacheLimits::default()),
        Err(CacheError::Invalid(_))
    ));
    server.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn exact_eviction_replays_only_the_original_batch() {
    use std::os::unix::fs::MetadataExt;

    let fixture = Fixture::new(CHUNK_SIZE * 3);
    let other_source = fixture.directory.path().join("other");
    fs::write(&other_source, b"independent cache object").unwrap();
    let other = fixture.store.import_file(other_source).unwrap();
    let server = Server::start(fixture.store.clone()).await;
    let cached = cache(&fixture);
    let reader = remote(&cached, &fixture, &server);
    let keep = cached
        .open_remote(other.clone(), server.client.clone(), 60)
        .unwrap();
    for offset in [0, CHUNK_SIZE, 2 * CHUNK_SIZE] {
        drop(
            read(&reader, offset, offset + 1, Priority::Foreground)
                .await
                .unwrap(),
        );
    }
    drop(read(&keep, 0, 1, Priority::Foreground).await.unwrap());
    let operation = [13; 32];
    assert!(matches!(
        cached.evict_exact(&fixture.manifest, operation, 0, 1),
        Err(CacheError::Busy)
    ));
    reader.close().await.unwrap();
    let linked = fixture.directory.path().join("linked");
    fs::hard_link(fixture.block(0), &linked).unwrap();
    let linked_contents = fs::read(&linked).unwrap();
    let linked_allocation = fs::metadata(&linked).unwrap().blocks() * 512;

    assert!(
        cached
            .replay_exact(&fixture.manifest, operation, 0)
            .unwrap()
            .is_none()
    );
    assert_eq!(cached.coverage(&fixture.manifest).unwrap().cached_blocks, 3);
    let first = cached
        .evict_exact(&fixture.manifest, operation, 0, 1)
        .unwrap();
    let record_bytes = CHUNK_SIZE as u64 + 120;
    assert_eq!(
        (first.blocks, first.bytes, first.more),
        (1, record_bytes, true)
    );
    assert_eq!(first.allocated_bytes, 0);
    assert_eq!(first.externally_linked_blocks, 1);
    assert_eq!(first.externally_linked_bytes, linked_allocation);
    assert!(!fixture.block(0).exists() && fixture.block(1).exists());
    assert_eq!(fs::read(&linked).unwrap(), linked_contents);
    assert_eq!(fs::metadata(&linked).unwrap().nlink(), 1);
    assert_eq!(cached.evict_unpinned(record_bytes).unwrap(), record_bytes);
    assert!(!fixture.block(1).exists());
    close(&cached, &keep).await;
    let reopened = cache(&fixture);
    let reader = remote(&reopened, &fixture, &server);
    drop(read(&reader, 0, 1, Priority::Foreground).await.unwrap());
    assert_eq!(
        reopened
            .replay_exact(&fixture.manifest, operation, 0)
            .unwrap(),
        Some(first),
        "a pin delays new evictions but permits replay of the detached records"
    );
    reader.close().await.unwrap();
    let replay = reopened
        .evict_exact(&fixture.manifest, operation, 0, 1)
        .unwrap();
    assert_eq!(replay, first);
    assert!(
        fixture.block(0).exists(),
        "replay leaves the newly cached record"
    );

    reopened.acknowledge_exact(operation, 1).unwrap();
    assert!(
        reopened
            .replay_exact(&fixture.manifest, operation, 1)
            .unwrap()
            .is_none()
    );
    assert!(fixture.block(0).exists() && fixture.block(2).exists());
    let last = reopened
        .evict_exact(&fixture.manifest, operation, 1, 2)
        .unwrap();
    assert_eq!(
        (last.blocks, last.bytes, last.more),
        (2, 2 * record_bytes, false)
    );
    assert_eq!(last.externally_linked_blocks, 0);
    // The LRU removal never joins either exact batch.
    assert_eq!(first.blocks + last.blocks, 3);
    assert_eq!(fixture.record_count(), 1);
    assert_eq!(reopened.coverage(&other).unwrap().cached_blocks, 1);
    reopened.acknowledge_exact(operation, 3).unwrap();
    reopened.acknowledge_exact(operation, 3).unwrap();
    assert!(!fixture.cache_root().join("evictions").exists());
    assert_eq!(
        reopened
            .evict_exact(&fixture.manifest, operation, 3, 1)
            .unwrap()
            .bytes,
        0
    );
    reopened.close().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn local_reader_preserves_real_cas_pin_and_verifies_only_demanded_chunks() {
    let fixture = Fixture::new(CHUNK_SIZE * 2);
    // Corrupt an unrelated block after import. Open and another block remain metadata/bounded I/O.
    let mut object = OpenOptions::new()
        .write(true)
        .open(fixture.object())
        .unwrap();
    object
        .seek(SeekFrom::Start(CHUNK_SIZE as u64 + 11))
        .unwrap();
    object.write_all(&[0xff]).unwrap();
    object.sync_all().unwrap();
    drop(object);
    let cache = cache(&fixture);
    let reader = cache
        .open_local(fixture.store.open_reader(&fixture.manifest.hash).unwrap())
        .unwrap();
    assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 1);
    let buffer = read(&reader, 3, 13, Priority::Foreground).await.unwrap();
    assert_eq!(buffer.as_slice(), pattern(3, 13));
    assert_eq!(
        cache.coverage(&fixture.manifest).unwrap().cached_blocks,
        0,
        "do not duplicate local CAS"
    );
    assert!(matches!(
        read(
            &reader,
            CHUNK_SIZE + 3,
            CHUNK_SIZE + 13,
            Priority::Foreground
        )
        .await,
        Err(CacheError::Integrity(_))
    ));
    let closing = reader.close();
    tokio::pin!(closing);
    assert!(poll!(&mut closing).is_pending());
    assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 1);
    drop(buffer);
    assert!(matches!(
        tokio::time::timeout(DEADLINE, &mut closing).await.unwrap(),
        Err(CacheError::Integrity(_))
    ));
    assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 0);
    assert!(matches!(cache.close().await, Err(CacheError::Integrity(_))));
}

#[test]
fn queued_local_io_keeps_its_pin_and_budget_until_the_blocking_worker_drains() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let cache = cache(&fixture);
        let reader = cache
            .open_local(fixture.store.open_reader(&fixture.manifest.hash).unwrap())
            .unwrap();
        // Occupy the one real blocking worker. `weft-file-cache`'s next local read queues behind this gate.
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let occupant = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            gate.recv_timeout(DEADLINE).unwrap();
        });
        ready.await.unwrap();
        let task = reader
            .read_at(0, 13, Priority::Foreground, CancellationToken::new())
            .unwrap();
        tokio::time::timeout(DEADLINE, async {
            while cache.snapshot().in_flight == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // On this current-thread runtime the scheduler has yielded at its blocking JoinHandle.
        task.cancel();
        let closing = reader.close();
        tokio::pin!(closing);
        assert!(poll!(&mut closing).is_pending());
        assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 1);
        assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
        release.send(()).unwrap();
        occupant.await.unwrap();
        assert!(matches!(
            tokio::time::timeout(DEADLINE, task.wait()).await.unwrap(),
            Err(CacheError::Cancelled)
        ));
        tokio::time::timeout(DEADLINE, &mut closing)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixture.store.pin_count(&fixture.manifest.hash).unwrap(), 0);
        assert_eq!(cache.snapshot().resident_bytes, 0);
        tokio::time::timeout(DEADLINE, cache.close())
            .await
            .unwrap()
            .unwrap();
    });
}

#[tokio::test]
async fn disk_hit_rehashes_torn_payload_and_refetches_from_remote() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    drop(read(&reader, 0, 1, Priority::Foreground).await.unwrap());
    close(&cache, &reader).await;
    let mut file = OpenOptions::new()
        .write(true)
        .open(fixture.block(0))
        .unwrap();
    file.seek(SeekFrom::Start(120 + 7)).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    let reader = remote(&reopened, &fixture, &server);
    let buffer = read(&reader, 0, 16, Priority::Foreground).await.unwrap();
    assert_eq!(buffer.as_slice(), pattern(0, 16));
    drop(buffer);
    assert_eq!(
        server.probe.count(),
        2,
        "full-length torn block must be unlinked and refetched from remote"
    );
    // Subsequent read must hit the newly written clean block without another GET.
    let cached = read(&reader, 0, 16, Priority::Foreground).await.unwrap();
    assert_eq!(cached.as_slice(), pattern(0, 16));
    drop(cached);
    assert_eq!(server.probe.count(), 2);
    assert_eq!(
        reopened.coverage(&fixture.manifest).unwrap().cached_blocks,
        1
    );
    close(&reopened, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn reopen_discards_short_and_corrupt_block_files_from_interrupted_publication() {
    let fixture = Fixture::new(4 * CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    for chunk in 0..4 {
        drop(
            read(
                &reader,
                chunk * CHUNK_SIZE,
                chunk * CHUNK_SIZE + 8,
                Priority::Foreground,
            )
            .await
            .unwrap(),
        );
    }
    close(&cache, &reader).await;
    assert_eq!(fixture.record_count(), 4);

    // Simulate power-loss interrupted publications across valid `.block` names:
    // chunk 0 stays healthy, chunk 1 is 0-byte, chunk 2 has a short header, chunk 3 is truncated.
    fs::write(fixture.block(1), b"").unwrap();
    fs::write(fixture.block(2), b"WFCBLK01short").unwrap();
    let truncated = OpenOptions::new()
        .write(true)
        .open(fixture.block(3))
        .unwrap();
    truncated.set_len(120 + 64).unwrap();
    drop(truncated);

    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    assert!(fixture.block(0).exists());
    assert!(!fixture.block(1).exists());
    assert!(!fixture.block(2).exists());
    assert!(!fixture.block(3).exists());
    assert_eq!(
        reopened.coverage(&fixture.manifest).unwrap().cached_blocks,
        1
    );
    assert_eq!(fixture.record_count(), 1);

    let reader = remote(&reopened, &fixture, &server);
    let hit = read(&reader, 0, 16, Priority::Foreground).await.unwrap();
    assert_eq!(hit.as_slice(), pattern(0, 16));
    drop(hit);
    assert_eq!(server.probe.count(), 4, "healthy block 0 still hits disk");

    for chunk in 1..4 {
        let start = chunk * CHUNK_SIZE + 3;
        let fetched = read(&reader, start, start + 16, Priority::Foreground)
            .await
            .unwrap();
        assert_eq!(fetched.as_slice(), pattern(start, start + 16));
        drop(fetched);
    }
    assert_eq!(server.probe.count(), 7);
    assert_eq!(
        reopened.coverage(&fixture.manifest).unwrap().cached_blocks,
        4
    );
    close(&reopened, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn actual_disk_failure_survives_cancellation_and_close_releases_lock() {
    let fixture = Fixture::new(CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let gate = server.probe.gate(0);
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let task = reader
        .read_at(0, 1, Priority::Foreground, CancellationToken::new())
        .unwrap();
    gate.entered().await;
    // Fault injection on the private test filesystem, after the cache miss and before its write.
    fs::rename(
        fixture.cache_root().join("blocks"),
        fixture.directory.path().join("unavailable-blocks"),
    )
    .unwrap();
    gate.release.cancel();
    let error = match tokio::time::timeout(DEADLINE, task.wait()).await.unwrap() {
        Err(error @ CacheError::Io(_)) => error,
        _ => panic!("missing cache directory must produce a real I/O failure"),
    };
    reader.begin_close();
    assert_eq!(
        reader.close().await.unwrap_err().to_string(),
        error.to_string()
    );
    assert_eq!(
        cache.close().await.unwrap_err().to_string(),
        error.to_string()
    );
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().pins, 0);
    // A failed directory sync still releases the lifetime root lock after actual drain.
    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    reopened.close().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn old_or_foreign_cache_formats_are_rejected_without_migration() {
    let fixture = Fixture::new(0);
    let cache = cache(&fixture);
    assert!(matches!(
        FileCache::open(fixture.cache_root(), CacheLimits::default()),
        Err(CacheError::Busy)
    ));
    cache.close().await.unwrap();
    fs::write(fixture.cache_root().join("format"), b"WEFTRC00").unwrap();
    assert!(matches!(
        FileCache::open(fixture.cache_root(), CacheLimits::default()),
        Err(CacheError::Invalid(_))
    ));
    assert_eq!(
        fs::read(fixture.cache_root().join("format")).unwrap(),
        b"WEFTRC00"
    );
    fs::write(fixture.cache_root().join("format"), b"WEFTRC01").unwrap();
    let name = format!("{}é-{}.block", "a".repeat(63), "0".repeat(15));
    let foreign = fixture.cache_root().join("blocks").join(name);
    fs::write(&foreign, b"foreign data").unwrap();
    assert!(matches!(
        FileCache::open(fixture.cache_root(), CacheLimits::default()),
        Err(CacheError::Invalid(_))
    ));
    assert_eq!(fs::read(foreign).unwrap(), b"foreign data");
}

#[tokio::test]
async fn empty_manifest_is_eof_without_a_remote_request() {
    let fixture = Fixture::new(0);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    let buffer = read(&reader, 0, 0, Priority::Foreground).await.unwrap();
    assert!(buffer.is_empty());
    drop(buffer);
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(coverage.cached_bytes, 0);
    assert!(coverage.all_blocks_cached);
    assert_eq!(server.probe.controls.load(Ordering::Acquire), 0);
    assert_eq!(server.probe.count(), 0);
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn remote_caches_manifest_and_manifest_page_across_concurrent_and_random_chunks() {
    let fixture = Fixture::new(10 * CHUNK_SIZE + 37);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);

    // Issue concurrent cold misses on distinct chunks in the same manifest page.
    let concurrent: Vec<_> = [0_usize, 7, 3, 9]
        .into_iter()
        .map(|chunk| {
            let start = chunk * CHUNK_SIZE + 5;
            (
                start,
                reader
                    .read_at(
                        start as u64,
                        (start + 17) as u64,
                        Priority::Foreground,
                        CancellationToken::new(),
                    )
                    .unwrap(),
            )
        })
        .collect();
    let mut controls = [0usize; 3];
    for (start, task) in concurrent {
        let (buffer, report) = tokio::time::timeout(DEADLINE, task.wait_observed())
            .await
            .unwrap();
        let buffer = buffer.unwrap();
        assert_eq!(buffer.as_slice(), pattern(start, start + 17));
        controls[0] += usize::from(report.block.manifest_rpc);
        controls[1] += usize::from(report.block.page_rpc);
        controls[2] += usize::from(report.block.ticket_rpcs);
        drop(buffer);
    }
    assert_eq!(controls, [1, 1, 1]);

    // Follow with sequential and random misses on the remaining chunks of the same page.
    for chunk in [1_usize, 2, 4, 8, 5, 6, 10] {
        let start = chunk * CHUNK_SIZE + 1;
        let end = (start + 13).min(fixture.manifest.size as usize);
        let buffer = read(&reader, start, end, Priority::Foreground)
            .await
            .unwrap();
        assert_eq!(buffer.as_slice(), pattern(start, end));
        drop(buffer);
    }

    assert_eq!(server.probe.count(), 11);
    assert_eq!(
        server.probe.manifests.load(Ordering::Acquire),
        1,
        "manifest summary must be fetched once per Remote reader"
    );
    assert_eq!(
        server.probe.manifest_pages.load(Ordering::Acquire),
        1,
        "manifest page 0 must be fetched once across all 11 chunks"
    );
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);

    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn queued_and_in_flight_cancellation_frees_slots_immediately() {
    let total_chunks = MAX_IN_FLIGHT + 4;
    let fixture = Fixture::new(total_chunks * CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);

    // Saturate all MAX_IN_FLIGHT slots with gated remote chunk reads.
    let mut in_flight_gates = Vec::with_capacity(MAX_IN_FLIGHT);
    let mut in_flight_tokens = Vec::with_capacity(MAX_IN_FLIGHT);
    let mut in_flight_tasks = Vec::with_capacity(MAX_IN_FLIGHT);
    for chunk in 0..MAX_IN_FLIGHT {
        let gate = server.probe.gate(chunk as u64);
        let token = CancellationToken::new();
        let start = (chunk * CHUNK_SIZE) as u64;
        let task = reader
            .read_at(start, start + 16, Priority::Foreground, token.clone())
            .unwrap();
        in_flight_gates.push(gate);
        in_flight_tokens.push(token);
        in_flight_tasks.push(task);
    }
    for gate in &in_flight_gates {
        gate.entered().await;
    }
    assert_eq!(cache.snapshot().in_flight, MAX_IN_FLIGHT);

    // Queue extra foreground requests behind the saturated in-flight slots.
    let queued_cancel_a = CancellationToken::new();
    let queued_cancel_b = CancellationToken::new();
    let queued_a = reader
        .read_at(
            (MAX_IN_FLIGHT * CHUNK_SIZE) as u64,
            (MAX_IN_FLIGHT * CHUNK_SIZE + 16) as u64,
            Priority::Foreground,
            queued_cancel_a.clone(),
        )
        .unwrap();
    let queued_b = reader
        .read_at(
            ((MAX_IN_FLIGHT + 1) * CHUNK_SIZE) as u64,
            ((MAX_IN_FLIGHT + 1) * CHUNK_SIZE + 16) as u64,
            Priority::Foreground,
            queued_cancel_b.clone(),
        )
        .unwrap();
    let live_queued_chunk = MAX_IN_FLIGHT + 2;
    let live_queued = reader
        .read_at(
            (live_queued_chunk * CHUNK_SIZE) as u64,
            (live_queued_chunk * CHUNK_SIZE + 16) as u64,
            Priority::Foreground,
            CancellationToken::new(),
        )
        .unwrap();
    assert_eq!(cache.snapshot().requests, MAX_IN_FLIGHT + 3);

    // Cancelling queued foreground requests immediately removes them and frees their request slots.
    queued_cancel_a.cancel();
    queued_cancel_b.cancel();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, queued_a.wait())
            .await
            .unwrap(),
        Err(CacheError::Cancelled)
    ));
    assert!(matches!(
        tokio::time::timeout(DEADLINE, queued_b.wait())
            .await
            .unwrap(),
        Err(CacheError::Cancelled)
    ));
    assert_eq!(cache.snapshot().requests, MAX_IN_FLIGHT + 1);
    assert_eq!(cache.snapshot().in_flight, MAX_IN_FLIGHT);

    // Cancelling an in-flight chunk aborts its remote fetch and immediately admits the queued chunk.
    in_flight_tokens[0].cancel();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, in_flight_tasks.remove(0).wait())
            .await
            .unwrap(),
        Err(CacheError::Cancelled)
    ));
    in_flight_gates[0].dropped().await;

    let live_buf = tokio::time::timeout(DEADLINE, live_queued.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        live_buf.as_slice(),
        pattern(
            live_queued_chunk * CHUNK_SIZE,
            live_queued_chunk * CHUNK_SIZE + 16
        )
    );
    drop(live_buf);

    // Release remaining in-flight chunks and verify zero leaked slots or reservations.
    for gate in in_flight_gates.iter().skip(1) {
        gate.release.cancel();
    }
    for task in in_flight_tasks {
        drop(
            tokio::time::timeout(DEADLINE, task.wait())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let state = cache.snapshot();
    assert_eq!(
        (state.requests, state.in_flight, state.resident_bytes),
        (0, 0, 0)
    );

    // Verify opening >128 concurrent remote readers succeeds under the raised limit.
    let extra_readers: Vec<_> = (0..200)
        .map(|_| remote(&cache, &fixture, &server))
        .collect();
    for extra in extra_readers {
        extra.close().await.unwrap();
    }

    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn foreground_burst_waits_for_in_flight_resident_budget_instead_of_spurious_busy() {
    let fixture = Fixture::new(5 * CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = FileCache::open(
        fixture.cache_root(),
        CacheLimits {
            resident_bytes: 4 * READ_RESERVATION,
            ..CacheLimits::default()
        },
    )
    .unwrap();
    let reader = remote(&cache, &fixture, &server);
    let gates: Vec<_> = (0..4_u64).map(|i| server.probe.gate(i)).collect();
    let mut tasks: Vec<_> = (0..4_usize)
        .map(|chunk| {
            let start = chunk * CHUNK_SIZE + 3;
            reader
                .read_at(
                    start as u64,
                    (start + 11) as u64,
                    Priority::Foreground,
                    CancellationToken::new(),
                )
                .unwrap()
        })
        .collect();
    for gate in &gates {
        gate.entered().await;
    }
    assert_eq!(cache.snapshot().in_flight, 4);
    assert_eq!(cache.snapshot().resident_bytes, 4 * READ_RESERVATION);

    // Queue a 5th distinct chunk while 4 jobs are actively in flight; it must wait rather
    // than immediately failing with Busy.
    let fifth_start = 4 * CHUNK_SIZE + 3;
    let fifth = reader
        .read_at(
            fifth_start as u64,
            (fifth_start + 11) as u64,
            Priority::Foreground,
            CancellationToken::new(),
        )
        .unwrap();

    // Release and consume chunk 0 while chunks 1..3 remain in flight; chunk 4 must launch.
    gates[0].release.cancel();
    let first = tokio::time::timeout(DEADLINE, tasks.remove(0).wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.as_slice(), pattern(3, 14));
    drop(first);

    let fifth_buf = tokio::time::timeout(DEADLINE, fifth.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fifth_buf.as_slice(), pattern(fifth_start, fifth_start + 11));
    drop(fifth_buf);

    for gate in gates.iter().skip(1) {
        gate.release.cancel();
    }
    for task in tasks {
        drop(
            tokio::time::timeout(DEADLINE, task.wait())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(server.probe.count(), 5);
    close(&cache, &reader).await;
    server.close().await;
}

#[tokio::test]
async fn unconsumed_read_tasks_do_not_deadlock_next_read_at_resident_cap() {
    let fixture = Fixture::new(5 * CHUNK_SIZE);
    let server = Server::start(fixture.store.clone()).await;
    let cache = FileCache::open(
        fixture.cache_root(),
        CacheLimits {
            resident_bytes: 4 * READ_RESERVATION,
            ..CacheLimits::default()
        },
    )
    .unwrap();
    let reader = remote(&cache, &fixture, &server);

    // Submit 5 distinct foreground chunks and await the 5th BEFORE consuming the first 4.
    // Once the first 4 complete into their ReadTask channels, no scheduler-owned work remains
    // to free resident memory, so the 5th must return Busy instead of deadlocking.
    let mut tasks: Vec<_> = (0..5_usize)
        .map(|chunk| {
            let start = chunk * CHUNK_SIZE;
            reader
                .read_at(
                    start as u64,
                    (start + 16) as u64,
                    Priority::Foreground,
                    CancellationToken::new(),
                )
                .unwrap()
        })
        .collect();
    let fifth = tasks.pop().unwrap();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, fifth.wait()).await.unwrap(),
        Err(CacheError::Busy)
    ));

    // Consuming and dropping the first 4 buffers frees resident budget for chunk 4.
    for (chunk, task) in tasks.into_iter().enumerate() {
        let buf = tokio::time::timeout(DEADLINE, task.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            buf.as_slice(),
            pattern(chunk * CHUNK_SIZE, chunk * CHUNK_SIZE + 16)
        );
        drop(buf);
    }
    let retry = read(
        &reader,
        4 * CHUNK_SIZE,
        4 * CHUNK_SIZE + 16,
        Priority::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(
        retry.as_slice(),
        pattern(4 * CHUNK_SIZE, 4 * CHUNK_SIZE + 16)
    );
    drop(retry);

    close(&cache, &reader).await;
    server.close().await;
}

/// Fixed input/order, raw timings only. Run serially in the central build/measurement queue.
#[tokio::test]
#[ignore = "central serial measurement; not a correctness-suite timing assertion"]
async fn random_read_measurements() {
    const SIZE: usize = 32 * 1024 * 1024;
    let fixture = Fixture::new(SIZE);
    let server = Server::start(fixture.store.clone()).await;
    // 64 distinct even chunks of a 128-chunk file, permuted by a coprime multiplier.
    let order: Vec<usize> = (0..64).map(|i| ((i * 37 + 11) % 64) * 2).collect();
    let mut phases = Vec::new();
    let start = Instant::now();
    let cache = cache(&fixture);
    let reader = remote(&cache, &fixture, &server);
    phases.push(("open", start.elapsed().as_nanos()));
    for phase in ["cold_random", "warm_random"] {
        let start = Instant::now();
        for &index in &order {
            let begin = index * CHUNK_SIZE + 31;
            let buffer = read(&reader, begin, begin + 4096, Priority::Foreground)
                .await
                .unwrap();
            assert_eq!(buffer.as_slice(), pattern(begin, begin + 4096));
        }
        phases.push((phase, start.elapsed().as_nanos()));
    }
    assert_eq!(server.probe.count(), 64);
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(coverage.cached_blocks, 64);
    assert_eq!(coverage.contiguous_bytes, CHUNK_SIZE as u64);
    assert!(!coverage.all_blocks_cached);
    let start = Instant::now();
    close(&cache, &reader).await;
    phases.push(("close", start.elapsed().as_nanos()));
    let start = Instant::now();
    let reopened = FileCache::open(fixture.cache_root(), CacheLimits::default()).unwrap();
    let reader = remote(&reopened, &fixture, &server);
    phases.push(("sparse_reopen", start.elapsed().as_nanos()));
    let start = Instant::now();
    for &index in &order {
        drop(
            read(
                &reader,
                index * CHUNK_SIZE + 31,
                index * CHUNK_SIZE + 4127,
                Priority::Foreground,
            )
            .await
            .unwrap(),
        );
    }
    phases.push(("reopened_hits", start.elapsed().as_nanos()));
    assert_eq!(server.probe.count(), 64);
    close(&reopened, &reader).await;
    println!(
        "{}",
        serde_json::json!({
            "fixture_bytes": SIZE, "manifest": {"hash": fixture.manifest.hash, "size": fixture.manifest.size},
            "order": order, "phases_nanoseconds": phases,
            "http_gets": server.probe.count(), "body_bytes_yielded": server.probe.bytes.load(Ordering::Acquire),
            "control_calls": server.probe.controls.load(Ordering::Acquire), "tickets": server.probe.tickets.load(Ordering::Acquire),
            "record_bytes": reopened.snapshot().disk_bytes, "cached_blocks": coverage.cached_blocks,
            "resident_charge_after_close": reopened.snapshot().resident_bytes,
            "scope": "localhost TCP and temp disk; OS caches retained; not RSS or NAS throughput"
        })
    );
    server.close().await;
}
