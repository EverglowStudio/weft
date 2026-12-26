#![cfg(not(target_arch = "wasm32"))]

use std::{fs, sync::Arc};
use weft_core::files::FileStore;
use weft_media::*;

#[tokio::test]
async fn dropping_session_on_foreign_thread_drains_buffers_and_releases_cas_pin() {
    use futures::StreamExt;

    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    fs::write(&input, b"pinned").unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let manifest = store.import_file(input).unwrap();
    let source = Arc::new(PinnedFileSource::new(
        store.open_reader(&manifest.hash).unwrap(),
    ));
    let session = MediaSession::open(source.clone()).unwrap();
    let mut states = session.states();
    let buffer = session
        .read_at(1, 0, 6, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(buffer.bytes().unwrap(), b"pinned");
    std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        drop(session);
        assert!(tokio::runtime::Handle::try_current().is_err());
    })
    .join()
    .unwrap();
    assert_eq!(states.next().await.unwrap().phase, MediaPhase::Closing);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 1);
    drop(buffer);
    let closed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = states.next().await.unwrap();
            if state.phase == MediaPhase::Closed {
                break state;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(closed.close_result, Some(MediaCloseResult::default()));
    assert_eq!(closed.budget.resources, 0);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    assert!(states.next().await.is_none());
    drop(source);
}

#[tokio::test]
async fn real_cas_multiblock_read_retains_pin_and_budget_until_close_drains() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input.bin");
    let expected: Vec<u8> = (0..MAX_READ_BYTES * 2 + 31)
        .map(|n| (n % 251) as u8)
        .collect();
    fs::write(&input, &expected).unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let manifest = store.import_file(&input).unwrap();
    let source = Arc::new(PinnedFileSource::new(
        store.open_reader(&manifest.hash).unwrap(),
    ));
    let session = MediaSession::open(source).unwrap();
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 1);
    assert_eq!(
        session.snapshot().source.identity,
        SourceIdentity::Cas {
            hash: manifest.hash.clone()
        }
    );
    let buffer = session
        .read_at(1, 123, MAX_READ_BYTES, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        buffer.bytes().unwrap(),
        &expected[123..123 + MAX_READ_BYTES]
    );
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        MAX_READ_BYTES as u64
    );
    assert_eq!(session.snapshot().budget.in_flight, 0);
    let empty = session
        .read_at(1, manifest.size, 0, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(empty.is_empty());
    drop(empty);
    assert!(matches!(
        session.read_at(1, 0, MAX_READ_BYTES + 1, WorkPriority::Visible),
        Err(MediaError::InvalidInput)
    ));
    assert!(matches!(
        session.read_at(1, manifest.size, 1, WorkPriority::Visible),
        Err(MediaError::InvalidInput)
    ));
    session.command(MediaCommand::Close).unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Closing);
    assert!(matches!(buffer.bytes(), Err(MediaError::Closed)));
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 1);
    drop(buffer);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn cas_descriptor_stays_pinned_when_the_path_is_replaced() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    fs::write(&input, b"original pinned bytes").unwrap();
    let root = directory.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let manifest = store.import_file(input).unwrap();
    let session = MediaSession::open(Arc::new(PinnedFileSource::new(
        store.open_reader(&manifest.hash).unwrap(),
    )))
    .unwrap();
    let object = root
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    fs::rename(&object, directory.path().join("old-object")).unwrap();
    fs::write(&object, b"replacement is not the pinned descriptor").unwrap();
    let bytes = session
        .read_at(1, 0, manifest.size as usize, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(bytes.bytes().unwrap(), b"original pinned bytes");
    drop(bytes);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn real_cas_corruption_fails_the_requested_chunk_and_close_retains_error() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    fs::write(&input, vec![7; READ_BLOCK_BYTES * 2]).unwrap();
    let root = directory.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let manifest = store.import_file(input).unwrap();
    let object = root
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    // Opening does not scan the later corrupt block. The requested block is verified.
    let mut corrupt = vec![7; READ_BLOCK_BYTES * 2];
    corrupt[READ_BLOCK_BYTES + 19] = 9;
    fs::write(object, corrupt).unwrap();
    let session = MediaSession::open(Arc::new(PinnedFileSource::new(
        store.open_reader(&manifest.hash).unwrap(),
    )))
    .unwrap();
    let first = session
        .read_at(1, 0, 17, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(first.bytes().unwrap(), &[7; 17]);
    drop(first);
    assert!(matches!(
        session
            .read_at(1, READ_BLOCK_BYTES as u64, 1, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await,
        Err(MediaError::Integrity)
    ));
    assert_eq!(session.snapshot().error, Some(MediaError::Integrity));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Integrity),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn ordinary_local_source_has_a_version_and_replacement_invalidates_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("local");
    fs::write(&path, b"version one").unwrap();
    let session = MediaSession::open(Arc::new(LocalFileSource::open(&path).unwrap())).unwrap();
    assert!(!session.reuse_decoder_blocks());
    assert!(matches!(
        session.snapshot().source.identity,
        SourceIdentity::Versioned { .. }
    ));
    let old = session
        .read_at(1, 0, 11, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(old.bytes().unwrap(), b"version one");
    let replacement = directory.path().join("replacement");
    fs::write(&replacement, b"version two").unwrap();
    fs::rename(replacement, &path).unwrap();
    assert!(matches!(
        session
            .read_at(1, 0, 11, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await,
        Err(MediaError::SourceChanged)
    ));
    assert_eq!(old.bytes(), Err(MediaError::SourceChanged));
    drop(old);
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::SourceChanged),
            ..MediaCloseResult::default()
        })
    );
}

#[cfg(unix)]
#[tokio::test]
async fn local_in_place_size_change_is_not_served_under_the_old_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("local");
    fs::write(&path, b"version one").unwrap();
    let session = MediaSession::open(Arc::new(LocalFileSource::open(&path).unwrap())).unwrap();
    fs::write(&path, b"changed and longer").unwrap();
    assert!(matches!(
        session
            .read_at(1, 0, 11, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await,
        Err(MediaError::SourceChanged)
    ));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::SourceChanged),
            ..MediaCloseResult::default()
        })
    );
}
