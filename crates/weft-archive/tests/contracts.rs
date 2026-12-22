#![cfg(not(target_arch = "wasm32"))]

mod support;
use std::{
    io::{Cursor, Write},
    sync::{Arc, atomic::Ordering},
};
use support::*;
use weft_archive::*;
use weft_media::*;
use zip::CompressionMethod;

#[tokio::test]
async fn thousand_pages_natural_order_bounded_index_and_exact_entry_bytes() {
    let source = Arc::new(TestSource::new(pages(1000, 32)));
    let (media, session) = source.open().await;
    assert_eq!(session.info().unwrap().page_count, 1000);
    assert!(session.info().unwrap().index_source_bytes <= MAX_INDEX_READ_BYTES);
    let mut cursor = None;
    let mut count = 0;
    loop {
        let page = session.index_page(cursor, MAX_INDEX_PAGE).unwrap();
        assert!(page.pages.len() <= MAX_INDEX_PAGE);
        for info in page.pages {
            count += 1;
            assert_eq!(info.name, format!("page-{count}.png"));
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(count, 1000);
    let page = read(&session, 998).await;
    assert_eq!(page.bytes().unwrap(), &[(999 % 251) as u8; 32]);
    assert_eq!(page.info().encoded_size, 32);
    assert!(matches!(
        session.index_page(None, MAX_INDEX_PAGE + 1),
        Err(ArchiveError::InvalidInput)
    ));
    assert!(matches!(
        session.index_page(
            Some(PageCursor {
                archive_key: "different".into(),
                next: 0
            }),
            1
        ),
        Err(ArchiveError::InvalidInput)
    ));
    drop(page);
    bounded(session.close()).await.unwrap();
    assert_eq!(media.snapshot().budget, BudgetUsage::default());
}

#[tokio::test]
async fn indexed_zip_skips_unrelated_member_payload_and_cache_avoids_io() {
    let bytes = archive(
        vec![
            ("unrelated.dat".into(), vec![42; 2 * 1024 * 1024]),
            ("p2.png".into(), b"page-two".to_vec()),
        ],
        CompressionMethod::Stored,
    );
    let source = Arc::new(TestSource::new(bytes));
    let (_, session) = source.open().await;
    let info = session.info().unwrap();
    assert_eq!(info.access, ArchiveAccess::IndexedEntry);
    assert_eq!(info.skipped_entries, 1);
    assert!(info.index_source_bytes < 128 * 1024);
    assert!(
        source
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|(offset, _)| *offset > 1024 * 1024)
    );
    source.reads.lock().unwrap().clear();
    let first = read(&session, 0).await;
    assert_eq!(first.bytes().unwrap(), b"page-two");
    assert_eq!(first.cost().entries_visited, 1);
    assert_eq!(first.cost().discarded_bytes, 0);
    let before = source.reads.lock().unwrap().len();
    let hit = read(&session, 0).await;
    assert!(hit.cost().cache_hit);
    assert_eq!(hit.cost().source_bytes, 0);
    assert_eq!(source.reads.lock().unwrap().len(), before);
    drop((first, hit));
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn deflate_and_stored_entries_validate_crc_and_corruption_is_not_an_image_error() {
    let expected = vec![7; 80_000];
    let source = Arc::new(TestSource::new(archive(
        vec![("page.png".into(), expected.clone())],
        CompressionMethod::Deflated,
    )));
    let (_, session) = source.open().await;
    let page = read(&session, 0).await;
    assert_eq!(page.bytes().unwrap(), expected);
    drop(page);
    bounded(session.close()).await.unwrap();

    let mut bytes = archive(
        vec![("page.png".into(), b"correct archive payload".to_vec())],
        CompressionMethod::Stored,
    );
    // Locate payload with the mature ZIP reader, not a hand-written header parser.
    let offset = {
        let mut zip = zip::ZipArchive::new(Cursor::new(&bytes)).unwrap();
        zip.by_index(0).unwrap().data_start().unwrap()
    };
    bytes[offset as usize] ^= 1;
    let source = Arc::new(TestSource::new(bytes));
    let (_, session) = source.open().await;
    let result = bounded(
        session
            .read_page(session.page_info(0).unwrap().id, WorkPriority::Visible)
            .unwrap()
            .wait(),
    )
    .await;
    assert!(matches!(result, Err(ArchiveError::Integrity)));
    bounded(session.close()).await.unwrap();

    let source = Arc::new(TestSource::new(b"not an archive".to_vec()));
    let media = MediaSession::open(source.clone()).unwrap();
    assert!(matches!(
        bounded(
            ArchiveSession::open(media.clone(), ArchiveFormat::Zip)
                .unwrap()
                .wait()
        )
        .await,
        Err(ArchiveError::Format)
    ));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(media.snapshot().budget, BudgetUsage::default());
}

#[tokio::test]
async fn deflate_drains_buffered_output_without_exceeding_compressed_input_allowance() {
    let expected = vec![7; 3 * 1024 * 1024];
    let following = vec![42; 512 * 1024];
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, bytes, method) in [
        ("page.png", expected.as_slice(), CompressionMethod::Deflated),
        (
            "following.dat",
            following.as_slice(),
            CompressionMethod::Stored,
        ),
    ] {
        writer
            .start_file(
                name,
                zip::write::SimpleFileOptions::default().compression_method(method),
            )
            .unwrap();
        writer.write_all(bytes).unwrap();
    }
    let bytes = writer.finish().unwrap().into_inner();
    let (header, compressed, payload_end) = {
        let mut zip = zip::ZipArchive::new(Cursor::new(&bytes)).unwrap();
        let page = zip.by_index(0).unwrap();
        (
            page.header_start(),
            page.compressed_size(),
            page.data_start().unwrap() + page.compressed_size(),
        )
    };
    let allowance = compressed + 256 * 1024;
    assert!(compressed < 32 * 1024);
    // The following stored payload keeps EOF beyond the input allowance. The
    // old eager-fill loop rejected this valid page while draining its output.
    assert!(bytes.len() as u64 > header + allowance);
    let source = Arc::new(TestSource::new(bytes));
    let (media, session) = source.open().await;
    assert_eq!(session.info().unwrap().page_count, 1);
    source.reads.lock().unwrap().clear();
    let page = read(&session, 0).await;
    assert_eq!(page.bytes().unwrap(), expected);
    assert_eq!(page.info().encoded_size, expected.len() as u64);
    assert_eq!(page.info().crc32, Some(crc32fast::hash(&expected)));
    assert!(!page.cost().cache_hit);
    assert_eq!(page.cost().entries_visited, 1);
    assert!(page.cost().source_bytes <= allowance);
    let reads = source.reads.lock().unwrap().clone();
    let supplied: u64 = reads.iter().map(|(_, length)| *length as u64).sum();
    assert_eq!(supplied, page.cost().source_bytes);
    let mut end = header;
    for (offset, length) in reads {
        assert_eq!(offset, end);
        end += length as u64;
        assert!(end <= header + allowance);
    }
    assert!(end >= payload_end);
    drop(page);
    bounded(session.close()).await.unwrap();
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(media.snapshot().budget, BudgetUsage::default());
}

#[tokio::test]
async fn counts_names_and_oversized_entries_have_explicit_limits() {
    for (bytes, expected) in [
        (pages(MAX_ENTRIES + 1, 1), Limit::Entries),
        (
            archive(
                vec![(format!("{}.png", "a".repeat(MAX_NAME_BYTES)), vec![1])],
                CompressionMethod::Stored,
            ),
            Limit::Names,
        ),
        (
            archive(
                (0..1024)
                    .map(|n| (format!("{}-{n}.png", "x".repeat(280)), vec![1]))
                    .collect(),
                CompressionMethod::Stored,
            ),
            Limit::Names,
        ),
        (
            archive(
                (0..1024)
                    .map(|n| (format!("{}-{n}.png", "x".repeat(600)), vec![1]))
                    .collect(),
                CompressionMethod::Stored,
            ),
            Limit::IndexBytes,
        ),
    ] {
        let source = Arc::new(TestSource::new(bytes));
        let media = MediaSession::open(source.clone()).unwrap();
        let result = bounded(
            ArchiveSession::open(media.clone(), ArchiveFormat::Zip)
                .unwrap()
                .wait(),
        )
        .await;
        assert!(matches!(result, Err(ArchiveError::Limit(limit)) if limit == expected));
        assert_eq!(source.closes.load(Ordering::SeqCst), 1);
        assert_eq!(media.snapshot().budget, BudgetUsage::default());
    }
    let source = Arc::new(TestSource::new(archive(
        vec![("large.png".into(), vec![0; MAX_PAGE_BYTES as usize + 1])],
        CompressionMethod::Deflated,
    )));
    let (_, session) = source.open().await;
    let page = session.page_info(0).unwrap();
    assert_eq!(page.availability, PageAvailability::TooLarge);
    assert!(matches!(
        session.read_page(page.id, WorkPriority::Visible),
        Err(ArchiveError::Limit(Limit::PageBytes))
    ));
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn speculative_admission_is_bounded_and_explicit_cancel_never_delivers_a_page() {
    let source = Arc::new(TestSource::new(pages(4, 80_000)));
    let (media, session) = source.open().await;
    source.pause.store(true, Ordering::SeqCst);
    let prefetch = session
        .read_page(
            session.page_info(0).unwrap().id,
            WorkPriority::AdjacentPrefetch,
        )
        .unwrap();
    bounded(source.entered.notified()).await;
    assert!(matches!(
        session.read_page(
            session.page_info(1).unwrap().id,
            WorkPriority::AdjacentPrefetch
        ),
        Err(ArchiveError::Media(MediaError::Busy))
    ));
    let visible = session
        .read_page(session.page_info(2).unwrap().id, WorkPriority::Visible)
        .unwrap();
    bounded(source.entered.notified()).await;
    assert!(matches!(
        session.read_page(session.page_info(3).unwrap().id, WorkPriority::Visible),
        Err(ArchiveError::Media(MediaError::Busy))
    ));
    prefetch.cancel();
    assert!(matches!(
        bounded(prefetch.wait()).await,
        Err(ArchiveError::Media(MediaError::Cancelled))
    ));
    // Delivering cancellation has not freed the blocked source or its slot.
    assert!(matches!(
        session.read_page(session.page_info(3).unwrap().id, WorkPriority::Visible),
        Err(ArchiveError::Media(MediaError::Busy))
    ));
    source.resume();
    let page = bounded(visible.wait()).await.unwrap();
    assert_eq!(page.bytes().unwrap(), vec![3; 80_000]);
    drop(page);
    drained(&media).await;
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn cancelling_a_completed_unreceived_page_does_not_poison_the_next_read() {
    let source = Arc::new(TestSource::new(pages(1, 100)));
    let (media, session) = source.open().await;
    let task = session
        .read_page(session.page_info(0).unwrap().id, WorkPriority::Visible)
        .unwrap();
    drained(&media).await;
    task.cancel();
    assert!(matches!(
        bounded(task.wait()).await,
        Err(ArchiveError::Media(MediaError::Cancelled))
    ));
    let page = read(&session, 0).await;
    assert_eq!(page.bytes().unwrap(), &[1; 100]);
    assert!(!page.cost().cache_hit);
    drop(page);
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn no_image_entries_and_disabled_native_formats_are_honest_rejections() {
    let source = Arc::new(TestSource::new(archive(
        vec![("README.txt".into(), b"text".to_vec())],
        CompressionMethod::Stored,
    )));
    let media = MediaSession::open(source.clone()).unwrap();
    assert!(matches!(
        bounded(
            ArchiveSession::open(media.clone(), ArchiveFormat::Zip)
                .unwrap()
                .wait()
        )
        .await,
        Err(ArchiveError::NoPages)
    ));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    #[cfg(not(all(feature = "native-libarchive", unix)))]
    {
        let source = Arc::new(TestSource::new(pages(1, 1)));
        let media = MediaSession::open(source.clone()).unwrap();
        assert!(matches!(
            ArchiveSession::open(media.clone(), ArchiveFormat::Rar),
            Err(ArchiveError::Unsupported)
        ));
        assert!(matches!(
            ArchiveSession::open(media.clone(), ArchiveFormat::SevenZip),
            Err(ArchiveError::Unsupported)
        ));
        assert_eq!(
            bounded(media.close()).await,
            Ok(MediaCloseResult::default())
        );
    }
}

#[tokio::test]
async fn unsafe_names_are_skipped_and_duplicate_names_keep_distinct_stable_ids() {
    let mut bytes = archive(
        vec![
            ("../escape.png".into(), vec![1]),
            ("__MACOSX/._page.png".into(), vec![1]),
            ("p10.png".into(), vec![10]),
            ("p02.png".into(), vec![2]),
            ("same-A.png".into(), vec![3]),
            ("same-B.png".into(), vec![4]),
        ],
        CompressionMethod::Stored,
    );
    // Equal-length rename in an otherwise genuine ZIP produces duplicate names.
    // Only filename literals are changed; payloads and their CRCs stay intact.
    let mut replaced = 0;
    for start in 0..=bytes.len() - b"same-B.png".len() {
        if &bytes[start..start + 10] == b"same-B.png" {
            bytes[start..start + 10].copy_from_slice(b"same-A.png");
            replaced += 1;
        }
    }
    assert_eq!(replaced, 2);
    let source = Arc::new(TestSource::new(bytes.clone()));
    let (_, session) = source.open().await;
    let infos = session.index_page(None, 128).unwrap().pages;
    assert_eq!(
        infos.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["p02.png", "p10.png", "same-A.png", "same-A.png"]
    );
    assert_ne!(infos[2].id, infos[3].id);
    let a = read(&session, 2).await;
    let b = read(&session, 3).await;
    assert_eq!(a.bytes().unwrap(), &[3]);
    assert_eq!(b.bytes().unwrap(), &[4]);
    drop((a, b));
    bounded(session.close()).await.unwrap();
    let (_, reopened) = source.open().await;
    assert_eq!(reopened.page_info(2).unwrap().id, infos[2].id);
    bounded(reopened.close()).await.unwrap();
    let mut changed = TestSource::new(bytes);
    changed.version = "2".into();
    let (_, changed) = Arc::new(changed).open().await;
    assert_ne!(changed.page_info(2).unwrap().id, infos[2].id);
    assert!(matches!(
        changed.read_page(infos[2].id.clone(), WorkPriority::Visible),
        Err(ArchiveError::InvalidInput)
    ));
    bounded(changed.close()).await.unwrap();
}

#[tokio::test]
async fn layout_prefetch_and_generation_belong_to_rust_not_media_seek() {
    let source = Arc::new(TestSource::new(pages(12, 16)));
    let (media, session) = source.open().await;
    let original_generation = media.snapshot().generation;
    let old = read(&session, 0).await;
    let state = session
        .set_layout(ReadingMode::DoublePage, ReadingDirection::RightToLeft)
        .unwrap();
    assert_eq!(state.visible, [1, 0]);
    assert_eq!(state.prefetch, [2, 3]);
    assert!(matches!(
        old.bytes(),
        Err(ArchiveError::Media(MediaError::Stale))
    ));
    let state = session.turn(Turn::Forward).unwrap();
    assert_eq!(state.visible, [3, 2]);
    let state = session.turn(Turn::Backward).unwrap();
    assert_eq!(state.visible, [1, 0]);
    assert!(state.prefetch.is_empty());
    session
        .set_layout(ReadingMode::VerticalStrip, ReadingDirection::RightToLeft)
        .unwrap();
    let state = session.set_strip_window(3, 8).unwrap();
    assert_eq!(state.visible, (3..11).collect::<Vec<_>>());
    assert_eq!(state.prefetch, [11]);
    assert!(matches!(
        session.set_strip_window(3, 9),
        Err(ArchiveError::InvalidInput)
    ));
    assert_eq!(media.snapshot().generation, original_generation);
    drop(old);
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn page_source_retains_original_lease_and_close_waits_for_consumers() {
    let source = Arc::new(TestSource::new(pages(1, 100_000)));
    let (media, session) = source.open().await;
    let baseline = session.budget().compressed_bytes;
    let page = read(&session, 0).await;
    let page_source = page.into_source().unwrap();
    assert_eq!(page_source.descriptor().size, 100_000);
    assert!(matches!(
        page_source.descriptor().identity,
        SourceIdentity::Versioned { .. }
    ));
    session.clear_cache();
    assert!(session.budget().compressed_bytes >= baseline + 100_000);
    let image_media = MediaSession::open(page_source).unwrap();
    let bytes = image_media
        .read_at(
            image_media.snapshot().generation,
            0,
            100_000,
            WorkPriority::Visible,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(bytes.bytes().unwrap(), vec![1; 100_000]);
    assert!(image_media.snapshot().budget.compressed_bytes >= 100_000);
    let closing_session = session.clone();
    let closing = tokio::spawn(async move { closing_session.close().await });
    bounded(async {
        while !session.reader_state().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!closing.is_finished());
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    drop(bytes);
    assert_eq!(
        bounded(image_media.close()).await,
        Ok(MediaCloseResult::default())
    );
    bounded(closing).await.unwrap().unwrap();
    assert_eq!(media.snapshot().budget, BudgetUsage::default());
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn rapid_navigation_cancels_late_io_without_reusing_budget_before_drain() {
    let source = Arc::new(TestSource::new(pages(3, 80_000)));
    let (media, session) = source.open().await;
    source.pause.store(true, Ordering::SeqCst);
    let task = session
        .read_page(
            session.page_info(0).unwrap().id,
            WorkPriority::AdjacentPrefetch,
        )
        .unwrap();
    bounded(source.entered.notified()).await;
    let second = session
        .read_page(session.page_info(2).unwrap().id, WorkPriority::Visible)
        .unwrap();
    bounded(source.entered.notified()).await;
    session.go_to(1).unwrap();
    let result = bounded(task.wait()).await;
    assert!(matches!(
        result,
        Err(ArchiveError::Media(
            MediaError::Cancelled | MediaError::Stale
        ))
    ));
    assert!(matches!(
        bounded(second.wait()).await,
        Err(ArchiveError::Media(
            MediaError::Cancelled | MediaError::Stale
        ))
    ));
    assert!(matches!(
        session.read_page(session.page_info(1).unwrap().id, WorkPriority::Visible),
        Err(ArchiveError::Media(MediaError::Busy))
    ));
    assert!(
        media.snapshot().budget.in_flight > 0,
        "underlying source read still owns its media resource lease"
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    source.resume();
    drained(&media).await;
    let current = read(&session, 1).await;
    assert_eq!(current.bytes().unwrap(), vec![2; 80_000]);
    drop(current);
    bounded(session.close()).await.unwrap();
}

#[tokio::test]
async fn open_and_page_tasks_are_cancelled_on_drop_and_close_errors_are_preserved() {
    let source = Arc::new(TestSource::new(pages(1, 100)));
    source.pause.store(true, Ordering::SeqCst);
    let media = MediaSession::open(source.clone()).unwrap();
    let task = ArchiveSession::open(media.clone(), ArchiveFormat::Zip).unwrap();
    bounded(source.entered.notified()).await;
    drop(task);
    assert!(media.snapshot().budget.compressed_bytes > 0);
    source.resume();
    assert_eq!(
        bounded(media.close()).await,
        Ok(MediaCloseResult::default())
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);

    let mut source = TestSource::new(pages(2, 80_000));
    source.close_error = Some(MediaError::Io);
    let source = Arc::new(source);
    let (media, session) = source.open().await;
    source.pause.store(true, Ordering::SeqCst);
    let task = session
        .read_page(session.page_info(0).unwrap().id, WorkPriority::Visible)
        .unwrap();
    bounded(source.entered.notified()).await;
    drop(task);
    source.resume();
    drained(&media).await;
    assert_eq!(
        bounded(session.close()).await,
        Err(ArchiveError::Media(MediaError::Io))
    );
    assert_eq!(
        bounded(session.close()).await,
        Err(ArchiveError::Media(MediaError::Io))
    );
    let media_report = MediaCloseResult {
        first_error: Some(MediaError::Io),
        ..MediaCloseResult::default()
    };
    assert_eq!(bounded(media.close()).await, Ok(media_report.clone()));
    assert_eq!(media.snapshot().close_result, Some(media_report));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn source_version_change_fails_cached_handles_and_releases_after_close() {
    let source = Arc::new(TestSource::new(pages(3, 80_000)));
    let (media, session) = source.open().await;
    let held = read(&session, 0).await;
    source.changed.store(true, Ordering::SeqCst);
    let result = bounded(
        session
            .read_page(session.page_info(1).unwrap().id, WorkPriority::Visible)
            .unwrap()
            .wait(),
    )
    .await;
    assert!(matches!(
        result,
        Err(ArchiveError::Media(MediaError::SourceChanged))
    ));
    assert!(matches!(
        held.bytes(),
        Err(ArchiveError::Media(MediaError::SourceChanged))
    ));
    assert!(matches!(
        session.index_page(None, 1),
        Err(ArchiveError::Media(MediaError::SourceChanged))
    ));
    drop(held);
    assert_eq!(
        bounded(session.close()).await,
        Err(ArchiveError::Media(MediaError::SourceChanged))
    );
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
}

#[tokio::test]
async fn external_pages_are_charged_even_after_cache_eviction_and_budget_returns_busy() {
    let source = Arc::new(TestSource::new(pages(5, MAX_PAGE_BYTES as usize)));
    let (media, session) = source.open().await;
    let first = read(&session, 0).await;
    let second = read(&session, 1).await;
    session.clear_cache();
    assert!(session.budget().compressed_bytes <= COMPRESSED_BUDGET_BYTES);
    assert!(session.budget().compressed_bytes > 16 * 1024 * 1024);
    assert!(matches!(
        session.read_page(session.page_info(2).unwrap().id, WorkPriority::Visible),
        Err(ArchiveError::Media(MediaError::Busy))
    ));
    drop(first);
    let third = read(&session, 2).await;
    assert_eq!(third.len(), MAX_PAGE_BYTES as usize);
    drop((second, third));
    bounded(session.close()).await.unwrap();
    assert_eq!(media.snapshot().budget, BudgetUsage::default());
}

#[tokio::test]
async fn close_observers_can_leave_and_reopen_without_reusing_a_retained_page() {
    use futures::FutureExt;

    let source = Arc::new(TestSource::new(pages(3, 512)));
    for cycle in 0..16 {
        let (media, archive) = source.open().await;
        let first = read(&archive, 0).await;
        assert!(!first.cost().cache_hit);
        let retained = read(&archive, 0).await;
        assert!(retained.cost().cache_hit);
        assert_eq!(retained.bytes().unwrap(), &[1; 512]);
        archive.clear_cache();
        drop(first);
        assert!(archive.close().now_or_never().is_none());
        assert_eq!(
            retained.bytes(),
            Err(ArchiveError::Media(MediaError::Closed))
        );
        assert_eq!(media.snapshot().phase, MediaPhase::Closing);
        assert_eq!(media.snapshot().budget.resources, 1);
        assert_eq!(source.closes.load(Ordering::SeqCst), cycle);
        drop(retained);
        let (a, b) = bounded(async { futures::join!(archive.close(), archive.close()) }).await;
        assert_eq!((a, b), (Ok(()), Ok(())));
        assert_eq!(media.snapshot().phase, MediaPhase::Closed);
        assert_eq!(media.snapshot().budget, BudgetUsage::default());
        assert_eq!(source.closes.load(Ordering::SeqCst), cycle + 1);
    }
}
