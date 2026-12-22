#![cfg(not(target_arch = "wasm32"))]

mod cache_source_support;

use cache_source_support::*;
use futures::poll;
use std::{
    fs::OpenOptions,
    io::{Seek, SeekFrom, Write},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use weft_core::{client::Client, files::CHUNK_SIZE};
use weft_file_cache::{CacheError, FileCache, MAX_FOREGROUND_REQUESTS, READ_RESERVATION};
use weft_media::*;
use weft_storage::Store;

async fn read(source: &dyn MediaSource, offset: u64, length: usize) -> MediaResult<SourceRead> {
    tokio::time::timeout(
        DEADLINE,
        source.read_at(offset, length, CancellationToken::new()),
    )
    .await
    .unwrap()
}

async fn close(source: &dyn MediaSource, cache: &FileCache) {
    tokio::time::timeout(DEADLINE, source.close())
        .await
        .unwrap()
        .unwrap();
    source.close().await.unwrap();
    assert!(
        !cache.snapshot().closing,
        "the host still owns the shared cache"
    );
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().pins, 0);
    tokio::time::timeout(DEADLINE, cache.close())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn local_exact_ranges_allow_unaligned_blocks_and_reject_invalid_bounds() {
    let size = CHUNK_SIZE * 3 + 37;
    let fixture = Fixture::new(size).await;
    let cache = fixture.cache().await;
    let source = fixture
        .local(&cache, Representation::Original)
        .await
        .unwrap();
    assert_eq!(READ_BLOCK_BYTES, CHUNK_SIZE);
    for (offset, length) in [
        (0, 0),
        (0, 31),
        (CHUNK_SIZE - 9, 23),
        (CHUNK_SIZE + 7, READ_BLOCK_BYTES),
        (size - 37, 37),
        (size, 0),
    ] {
        let result = read(&source, offset as u64, length).await.unwrap();
        assert_eq!(result.bytes.as_ref(), pattern(offset, offset + length));
        assert_eq!(result.source, source.descriptor());
        assert_eq!(
            cache.snapshot().resident_bytes,
            0,
            "pinned reader buffers must not escape the adapter"
        );
        assert_eq!(cache.snapshot().requests, 0);
    }
    for (offset, length) in [
        (0, READ_BLOCK_BYTES + 1),
        (size as u64, 1),
        (size as u64 + 1, 0),
        (u64::MAX, 1),
    ] {
        assert_eq!(
            read(&source, offset, length).await.err(),
            Some(MediaError::InvalidInput)
        );
    }
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        source.read_at(0, 1, cancel).await.err(),
        Some(MediaError::Cancelled)
    );
    assert_eq!(
        cache.coverage(&fixture.manifest).unwrap().cached_blocks,
        0,
        "local CAS is not copied into the cache"
    );
    assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 1);
    source.close().await.unwrap();
    assert_eq!(read(&source, 0, 1).await.err(), Some(MediaError::Closed));
    assert_eq!(
        read(&source, size as u64, 0).await.err(),
        Some(MediaError::Closed)
    );
    close(&source, &cache).await;
    assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 0);
    fixture.close().await;
}

#[tokio::test]
async fn empty_cas_source_returns_only_the_valid_empty_range() {
    let fixture = Fixture::new(0).await;
    let cache = fixture.cache().await;
    let source = fixture
        .local(&cache, Representation::Original)
        .await
        .unwrap();
    assert!(read(&source, 0, 0).await.unwrap().bytes.is_empty());
    assert_eq!(
        read(&source, 0, 1).await.err(),
        Some(MediaError::InvalidInput)
    );
    assert_eq!(
        read(&source, 1, 0).await.err(),
        Some(MediaError::InvalidInput)
    );
    close(&source, &cache).await;
    fixture.close().await;
}

#[tokio::test]
async fn sqlite_item_replacement_does_not_retarget_an_open_local_source() {
    let fixture = Fixture::new(CHUNK_SIZE + 37).await;
    let cache = fixture.cache().await;
    let old = fixture
        .local(&cache, Representation::Original)
        .await
        .unwrap();
    let fixed = old.descriptor();
    let next = fixture.replace().await;
    assert_ne!(next, fixture.manifest);
    let reopened = Store::open_existing(&format!(
        "sqlite:{}",
        fixture.root.path().join("library.sqlite").display()
    ))
    .await
    .unwrap();
    let persisted = reopened
        .item_get(&fixture.space, &fixture.item)
        .await
        .unwrap()
        .unwrap()
        .summary
        .file
        .unwrap();
    assert_eq!(persisted.hash, next.hash);
    assert_eq!(persisted.size, next.size);
    reopened.close().await.unwrap();

    let current = fixture
        .local(&cache, Representation::Original)
        .await
        .unwrap();
    let result = read(&old, (CHUNK_SIZE - 3) as u64, 19).await.unwrap();
    assert_eq!(
        result.bytes.as_ref(),
        pattern(CHUNK_SIZE - 3, CHUNK_SIZE + 16)
    );
    assert_eq!(result.source, fixed);
    assert_eq!(old.descriptor(), fixed);
    old.close().await.unwrap();
    assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 0);
    assert_eq!(
        cache.snapshot().pins,
        1,
        "closing one source must leave its sibling live"
    );
    assert_eq!(
        read(&current, 0, next.size as usize)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        b"new independently imported content"
    );
    close(&current, &cache).await;
    fixture.close().await;
}

#[tokio::test]
async fn representation_is_explicit_and_invalid_lineage_releases_the_adopted_reader() {
    let fixture = Fixture::new(CHUNK_SIZE).await;
    let original = SourceIdentity::Cas {
        hash: fixture.manifest.hash.clone(),
    };
    let derived = fixture.replace().await;
    let cache = fixture.cache().await;
    for representation in [
        Representation::Original,
        Representation::Remux {
            original: original.clone(),
        },
        Representation::Proxy {
            original: original.clone(),
        },
        Representation::Preview { original },
    ] {
        let source = fixture.local(&cache, representation.clone()).await.unwrap();
        let result = read(&source, 0, 4).await.unwrap();
        assert_eq!(result.bytes.as_ref(), b"new ");
        assert_eq!(
            result.source.identity,
            SourceIdentity::Cas {
                hash: derived.hash.clone()
            }
        );
        assert_eq!(result.source.size, derived.size);
        assert_eq!(result.source.representation, representation);
        assert_eq!(result.source.channel, ReadChannel::Pinned);
        assert_eq!(
            source.renew(CancellationToken::new()).await,
            Err(MediaError::Unsupported)
        );
        source.close().await.unwrap();
    }
    // Idempotent remux and preview retain their roles even when output bytes
    // have the original CAS identity. Both use the actual adopted reader and
    // MediaSession, including its retained-buffer close barrier.
    let same_identity = SourceIdentity::Cas {
        hash: derived.hash.clone(),
    };
    for representation in [
        Representation::Preview {
            original: same_identity.clone(),
        },
        Representation::Remux {
            original: same_identity.clone(),
        },
    ] {
        let source = Arc::new(fixture.local(&cache, representation.clone()).await.unwrap());
        let descriptor = source.descriptor();
        assert_eq!(descriptor.identity, same_identity);
        assert_eq!(descriptor.representation, representation);
        assert_eq!(descriptor.size, derived.size);
        assert_eq!(descriptor.channel, ReadChannel::Pinned);
        let session = MediaSession::open(source.clone()).unwrap();
        let buffer = tokio::time::timeout(
            DEADLINE,
            session
                .read_at(
                    session.snapshot().generation,
                    0,
                    derived.size as usize,
                    WorkPriority::Visible,
                )
                .unwrap()
                .wait(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            buffer.bytes().unwrap(),
            b"new independently imported content"
        );
        assert_eq!(session.snapshot().source, descriptor);
        assert_eq!(session.snapshot().budget.compressed_bytes, derived.size);
        assert_eq!(cache.snapshot().requests, 0);
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert_eq!(cache.snapshot().pins, 1);
        assert_eq!(fixture.files.pin_count(&derived.hash).unwrap(), 1);
        session.command(MediaCommand::Close).unwrap();
        let mut closing = Box::pin(session.close());
        assert!(poll!(closing.as_mut()).is_pending());
        assert_eq!(buffer.bytes(), Err(MediaError::Closed));
        assert_eq!(fixture.files.pin_count(&derived.hash).unwrap(), 1);
        drop(buffer);
        assert_eq!(
            tokio::time::timeout(DEADLINE, closing).await.unwrap(),
            Ok(MediaCloseResult::default())
        );
        assert_eq!(session.snapshot().phase, MediaPhase::Closed);
        assert_eq!(
            session.snapshot().close_result,
            Some(MediaCloseResult::default())
        );
        assert_eq!(session.snapshot().source, descriptor);
        assert_eq!(session.snapshot().budget.compressed_bytes, 0);
        assert_eq!(session.snapshot().budget.resources, 0);
        source.close().await.unwrap();
        assert!(
            !cache.snapshot().closing,
            "the host still owns the shared cache"
        );
        assert_eq!(cache.snapshot().requests, 0);
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert_eq!(cache.snapshot().pins, 0);
        assert_eq!(fixture.files.pin_count(&derived.hash).unwrap(), 0);
    }

    for representation in [
        Representation::Remux {
            original: SourceIdentity::Cas {
                hash: "invalid".into(),
            },
        },
        Representation::Remux {
            original: SourceIdentity::Versioned {
                source_id: String::new(),
                version: "invalid".into(),
            },
        },
        Representation::Proxy {
            original: same_identity,
        },
        Representation::Preview {
            original: SourceIdentity::Cas {
                hash: "invalid".into(),
            },
        },
        Representation::Preview {
            original: SourceIdentity::Versioned {
                source_id: String::new(),
                version: "invalid".into(),
            },
        },
    ] {
        assert!(matches!(
            fixture.local(&cache, representation).await,
            Err(MediaError::InvalidInput)
        ));
        assert_eq!(cache.snapshot().pins, 0);
        assert_eq!(fixture.files.pin_count(&derived.hash).unwrap(), 0);
    }
    cache.close().await.unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn local_integrity_error_survives_cancellation_and_repeated_close() {
    let fixture = Fixture::new(CHUNK_SIZE * 2).await;
    let cache = fixture.cache().await;
    let source = fixture
        .local(&cache, Representation::Original)
        .await
        .unwrap();
    let path = fixture.files.ready_path(&fixture.manifest.hash).unwrap();
    tokio::task::spawn_blocking(move || {
        let mut file = OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(CHUNK_SIZE as u64 + 7)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        read(&source, 3, 7).await.unwrap().bytes.as_ref(),
        pattern(3, 10)
    );
    assert_eq!(
        read(&source, CHUNK_SIZE as u64 - 3, 17).await.err(),
        Some(MediaError::Integrity)
    );
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        source.read_at(0, 1, cancel).await.err(),
        Some(MediaError::Cancelled)
    );
    for _ in 0..2 {
        assert_eq!(
            tokio::time::timeout(DEADLINE, source.close())
                .await
                .unwrap(),
            Err(MediaError::Integrity)
        );
    }
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 0);
    assert!(matches!(cache.close().await, Err(CacheError::Integrity(_))));
    fixture.close().await;
}

#[tokio::test]
async fn authenticated_remote_ranges_stay_pinned_and_media_buffers_hold_the_session_budget() {
    let fixture = Fixture::new(CHUNK_SIZE * 17 + 93).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let source = Arc::new(
        remote(
            &cache,
            fixture.snapshot().await,
            server.client.clone(),
            Representation::Original,
            30,
        )
        .await,
    );
    let descriptor = source.descriptor();
    assert_eq!(
        server.probe.controls.load(Ordering::Acquire),
        0,
        "open is metadata-only"
    );
    assert!(server.probe.ranges.lock().unwrap().is_empty());
    fixture.replace().await;
    let start = CHUNK_SIZE * 3 - 9;
    let first = read(source.as_ref(), start as u64, 21).await.unwrap();
    assert_eq!(first.bytes.as_ref(), pattern(start, start + 21));
    assert_eq!(first.source, descriptor);
    assert_eq!(
        *server.probe.ranges.lock().unwrap(),
        vec![
            (
                fixture.manifest.hash.clone(),
                (CHUNK_SIZE * 2) as u64,
                (CHUNK_SIZE * 3 - 1) as u64
            ),
            (
                fixture.manifest.hash.clone(),
                (CHUNK_SIZE * 3) as u64,
                (CHUNK_SIZE * 4 - 1) as u64
            ),
        ]
    );
    let coverage = cache.coverage(&fixture.manifest).unwrap();
    assert_eq!(coverage.cached_blocks, 2);
    assert_eq!(coverage.contiguous_bytes, 0);
    assert!(!coverage.all_blocks_cached);
    assert_eq!(
        read(source.as_ref(), start as u64, 21).await.unwrap().bytes,
        first.bytes
    );
    assert_eq!(server.probe.ranges.lock().unwrap().len(), 2);
    assert_eq!(server.probe.unauthorized.load(Ordering::Acquire), 0);

    let session = MediaSession::open(source.clone()).unwrap();
    let start = CHUNK_SIZE * 7 + 123;
    let buffer = tokio::time::timeout(
        DEADLINE,
        session
            .read_at(1, start as u64, MAX_READ_BYTES, WorkPriority::Visible)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        buffer.bytes().unwrap(),
        pattern(start, start + MAX_READ_BYTES)
    );
    assert_eq!(session.snapshot().source, descriptor);
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        MAX_READ_BYTES as u64
    );
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 7);
    assert_eq!(server.probe.ranges.lock().unwrap().len(), 7);
    assert_eq!(session.renew_source().await, Err(MediaError::Unsupported));
    session.command(MediaCommand::Close).unwrap();
    let mut closing = Box::pin(session.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert_eq!(buffer.bytes(), Err(MediaError::Closed));
    drop(buffer);
    assert_eq!(
        tokio::time::timeout(DEADLINE, closing).await.unwrap(),
        Ok(MediaCloseResult::default())
    );
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(session.snapshot().budget.resources, 0);
    close(source.as_ref(), &cache).await;
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn remote_authentication_denial_is_reported_only_on_read() {
    let fixture = Fixture::new(CHUNK_SIZE * 2).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let client =
        Client::authenticated_loopback(&server.origin, "m12-incorrect-pairing-token-only").unwrap();
    let source = remote(
        &cache,
        fixture.snapshot().await,
        client.clone(),
        Representation::Original,
        30,
    )
    .await;

    // Access denial maps to media I/O but must not poison the shared cache.
    assert_eq!(read(&source, 0, 1).await.err(), Some(MediaError::Io));
    assert!(server.probe.unauthorized.load(Ordering::Acquire) > 0);
    assert!(server.probe.ranges.lock().unwrap().is_empty());
    assert_eq!(cache.snapshot().cached_blocks, 0);
    assert!(cache.snapshot().error.is_none());
    close(&source, &cache).await;
    client.close().await;
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn remote_manifest_mismatch_is_retained_on_close() {
    let fixture = Fixture::new(CHUNK_SIZE * 2).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let mut manifest = fixture.snapshot().await;
    manifest.size += 1;
    let source = remote(
        &cache,
        manifest,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;

    assert_eq!(read(&source, 0, 1).await.err(), Some(MediaError::Integrity));
    assert_eq!(server.probe.unauthorized.load(Ordering::Acquire), 0);
    assert!(server.probe.ranges.lock().unwrap().is_empty());
    for _ in 0..2 {
        assert_eq!(source.close().await, Err(MediaError::Integrity));
    }
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().pins, 0);
    assert!(matches!(cache.close().await, Err(CacheError::Integrity(_))));
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn remote_cache_write_failure_is_retained_on_close() {
    let fixture = Fixture::new(CHUNK_SIZE).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let source = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;

    // Remove the write destination after the miss, before the real response arrives.
    let gate = server.probe.gate(0);
    let mut pending = source.read_at(0, 1, CancellationToken::new());
    assert!(poll!(pending.as_mut()).is_pending());
    gate.entered().await;
    let root = fixture.root.path();
    std::fs::rename(root.join("cache/blocks"), root.join("unavailable-blocks")).unwrap();
    gate.release.cancel();
    assert_eq!(
        tokio::time::timeout(DEADLINE, pending).await.unwrap().err(),
        Some(MediaError::Io)
    );
    for _ in 0..2 {
        assert_eq!(source.close().await, Err(MediaError::Io));
    }
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.snapshot().pins, 0);
    assert!(matches!(cache.close().await, Err(CacheError::Io(_))));
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn expired_remote_ticket_is_refreshed_by_file_cache_without_a_media_renewal_api() {
    let fixture = Fixture::new(CHUNK_SIZE * 3).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let source = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        1,
    )
    .await;
    let fixed = source.descriptor();
    assert_eq!(
        read(&source, 0, 13).await.unwrap().bytes.as_ref(),
        pattern(0, 13)
    );
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    fixture.replace().await;
    let offset = CHUNK_SIZE * 2 + 9;
    let result = read(&source, offset as u64, 13).await.unwrap();
    assert_eq!(result.bytes.as_ref(), pattern(offset, offset + 13));
    assert_eq!(result.source, fixed);
    assert_eq!(source.descriptor(), fixed);
    assert_eq!(
        source.renew(CancellationToken::new()).await,
        Err(MediaError::Unsupported)
    );
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 2);
    assert_eq!(*server.probe.statuses.lock().unwrap(), vec![206, 403, 206]);
    assert!(
        server
            .probe
            .ranges
            .lock()
            .unwrap()
            .iter()
            .all(|(hash, _, _)| hash == &fixture.manifest.hash)
    );
    close(&source, &cache).await;
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn cancellation_between_remote_blocks_returns_no_partial_source_read() {
    let fixture = Fixture::new(CHUNK_SIZE * 3).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let gate = server.probe.gate(1);
    let source = Arc::new(
        remote(
            &cache,
            fixture.snapshot().await,
            server.client.clone(),
            Representation::Original,
            30,
        )
        .await,
    );
    let cancel = CancellationToken::new();
    let (worker_source, worker_cancel) = (source.clone(), cancel.clone());
    let reading = tokio::spawn(async move {
        worker_source
            .read_at(CHUNK_SIZE as u64 - 7, 31, worker_cancel)
            .await
    });
    gate.entered().await;
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 1);
    assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
    cancel.cancel();
    assert_eq!(
        tokio::time::timeout(DEADLINE, reading)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(MediaError::Cancelled)
    );
    assert_eq!(cache.snapshot().requests, 0);
    assert_eq!(cache.snapshot().resident_bytes, 0);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 1);
    assert_eq!(
        read(source.as_ref(), CHUNK_SIZE as u64 - 7, 7)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        pattern(CHUNK_SIZE - 7, CHUNK_SIZE)
    );
    close(source.as_ref(), &cache).await;
    server.close().await;
    tokio::time::timeout(DEADLINE, gate.dropped.cancelled())
        .await
        .unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn dropping_a_remote_read_observer_cancels_without_closing_the_source() {
    let fixture = Fixture::new(CHUNK_SIZE * 3).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let gate = server.probe.gate(0);
    let source = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;
    let mut reading = source.read_at(0, 17, CancellationToken::new());
    assert!(poll!(reading.as_mut()).is_pending());
    gate.entered().await;
    drop(reading);
    // Neither an external cancellation token nor close drives this drain.
    tokio::time::timeout(DEADLINE, async {
        while cache.snapshot().requests != 0 || cache.snapshot().resident_bytes != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(cache.snapshot().pins, 1);
    assert!(!cache.snapshot().closing);
    assert_eq!(cache.coverage(&fixture.manifest).unwrap().cached_blocks, 0);
    let offset = CHUNK_SIZE * 2 + 7;
    assert_eq!(
        read(&source, offset as u64, 13)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        pattern(offset, offset + 13)
    );
    close(&source, &cache).await;
    server.close().await;
    tokio::time::timeout(DEADLINE, gate.dropped.cancelled())
        .await
        .unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn media_adapter_preserves_real_cache_admission_backpressure() {
    let fixture = Fixture::new(CHUNK_SIZE).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let gate = server.probe.gate(0);
    let source = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;
    let mut readers = Vec::new();
    // `weft-file-cache`'s foreground lane admits at most MAX_FOREGROUND_REQUESTS owned requests.
    for _ in 0..MAX_FOREGROUND_REQUESTS {
        let mut reading = source.read_at(0, 1, CancellationToken::new());
        assert!(poll!(reading.as_mut()).is_pending());
        readers.push(reading);
    }
    gate.entered().await;
    assert_eq!(read(&source, 0, 1).await.err(), Some(MediaError::Busy));
    assert_eq!(cache.snapshot().requests, MAX_FOREGROUND_REQUESTS);
    assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
    assert_eq!(server.probe.ranges.lock().unwrap().len(), 1);
    drop(readers);
    close(&source, &cache).await;
    server.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn cancelling_one_media_observer_does_not_cancel_a_shared_cache_reader() {
    let fixture = Fixture::new(CHUNK_SIZE).await;
    let cache = fixture.cache().await;
    let server = Server::start(fixture.files.clone()).await;
    let gate = server.probe.gate(0);
    let first = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;
    let second = remote(
        &cache,
        fixture.snapshot().await,
        server.client.clone(),
        Representation::Original,
        30,
    )
    .await;
    let cancel = CancellationToken::new();
    let mut abandoned = first.read_at(0, 19, cancel.clone());
    assert!(poll!(abandoned.as_mut()).is_pending());
    gate.entered().await;
    let mut survivor = second.read_at(3, 23, CancellationToken::new());
    assert!(poll!(survivor.as_mut()).is_pending());
    cancel.cancel();
    assert!(poll!(abandoned.as_mut()).is_pending());
    assert_eq!(cache.snapshot().requests, 2);
    gate.release.cancel();
    assert_eq!(
        tokio::time::timeout(DEADLINE, abandoned)
            .await
            .unwrap()
            .err(),
        Some(MediaError::Cancelled)
    );
    let result = tokio::time::timeout(DEADLINE, survivor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.bytes.as_ref(), pattern(3, 26));
    assert_eq!(server.probe.ranges.lock().unwrap().len(), 1);
    first.close().await.unwrap();
    assert_eq!(cache.snapshot().pins, 1);
    assert_eq!(
        read(&second, 7, 13).await.unwrap().bytes.as_ref(),
        pattern(7, 20)
    );
    close(&second, &cache).await;
    server.close().await;
    fixture.close().await;
}

#[test]
fn cancellation_waits_for_owned_blocking_io_before_returning() {
    blocking_drain(false);
}

#[test]
fn dropped_read_and_close_waiters_do_not_abandon_owned_blocking_io() {
    blocking_drain(true);
}

fn blocking_drain(abandon: bool) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let fixture = Fixture::new(CHUNK_SIZE).await;
        let cache = fixture.cache().await;
        let source = fixture
            .local(&cache, Representation::Original)
            .await
            .unwrap();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let occupant = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            blocked.recv_timeout(DEADLINE).unwrap();
        });
        ready.await.unwrap();
        let cancel = CancellationToken::new();
        let mut reading = source.read_at(0, 13, cancel.clone());
        assert!(poll!(reading.as_mut()).is_pending());
        tokio::time::timeout(DEADLINE, async {
            while cache.snapshot().in_flight == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // The scheduler yielded at the real blocking worker, whose slot remains occupied.
        if !abandon {
            cancel.cancel();
        }
        assert!(poll!(reading.as_mut()).is_pending());
        let mut closing = source.close();
        assert!(poll!(closing.as_mut()).is_pending());
        assert_eq!(cache.snapshot().resident_bytes, READ_RESERVATION);
        assert_eq!(cache.snapshot().requests, 1);
        assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 1);
        assert!(!cache.snapshot().closing);
        drop(closing);
        if abandon {
            drop(reading);
            release.send(()).unwrap();
            occupant.await.unwrap();
        } else {
            release.send(()).unwrap();
            occupant.await.unwrap();
            assert_eq!(
                tokio::time::timeout(DEADLINE, reading).await.unwrap().err(),
                Some(MediaError::Cancelled)
            );
        }
        close(&source, &cache).await;
        assert_eq!(fixture.files.pin_count(&fixture.manifest.hash).unwrap(), 0);
        fixture.close().await;
    });
}
