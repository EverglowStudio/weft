#![cfg(unix)]
use futures::StreamExt;
use serde_json::json;
use std::{
    collections::HashSet,
    ffi::OsString,
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    os::unix::{ffi::OsStringExt, fs::symlink},
    path::Path,
    time::{Duration, UNIX_EPOCH},
};
use weft_local_import::{
    LocalImport, LocalMetadata, MAX_CONTEXT_BYTES, MAX_METADATA_BYTES, MAX_SIDECAR_BYTES,
    SidecarStatus, SourceIssue,
};
use weft_plugin_sdk::*;

fn context(root: &Path) -> Vec<u8> {
    serde_json::to_vec(&json!({"root": root})).unwrap()
}

fn call() -> Call {
    let invocation = Invocation {
        request_id: "from-call".into(),
        attempt: 3,
        lease_id: 29,
        instance_id: "call-instance".into(),
        ..Default::default()
    };
    Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    }
}

fn assert_invocation(value: &Invocation) {
    let expected = call().invocation;
    assert_eq!(value.request_id, expected.request_id);
    assert_eq!(value.attempt, expected.attempt);
    assert_eq!(value.lease_id, expected.lease_id);
    assert_eq!(value.instance_id, expected.instance_id);
}

fn discover_request(root: &Path, target: &str, cursor: Vec<u8>, page_size: u32) -> DiscoverRequest {
    DiscoverRequest {
        invocation: Some(Invocation {
            request_id: "untrusted-request".into(),
            ..Default::default()
        })
        .into(),
        target: target.into(),
        context: context(root),
        cursor,
        page_size,
        ..Default::default()
    }
}

async fn first_frame(
    provider: &LocalImport,
    call: Call,
    mut request: DiscoverRequest,
) -> Result<DiscoveryFrame, ConnectError> {
    request.invocation = Some(call.invocation.clone()).into();
    let mut validator = DiscoveryValidator::new(&request)?;
    let mut stream = provider.discover_stream(call, request).await?;
    let frame = stream.next().await.expect("discovery frame")?;
    validator.accept(&frame)?;
    if frame.r#final {
        assert!(stream.next().await.is_none());
        validator.finish()?;
    }
    Ok(frame)
}

async fn page(
    provider: &LocalImport,
    root: &Path,
    target: &str,
    cursor: Vec<u8>,
    size: u32,
) -> DiscoveryFrame {
    let result = first_frame(
        provider,
        call(),
        discover_request(root, target, cursor, size),
    )
    .await
    .unwrap();
    assert_invocation(result.invocation.as_option().unwrap());

    assert!(result.targets.len() <= size as usize);
    assert!(
        result
            .targets
            .iter()
            .all(|target| target.metadata.len() <= MAX_METADATA_BYTES)
    );
    result
}

async fn resolve(provider: &LocalImport, root: &Path, id: &str) -> Target {
    let response = first_frame(
        provider,
        call(),
        DiscoverRequest {
            describe_only: true,
            page_size: 1,
            target: id.into(),
            context: context(root),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_invocation(response.invocation.as_option().unwrap());
    response.entry.into_option().unwrap()
}

async fn named(provider: &LocalImport, root: &Path, name: &str) -> Target {
    page(provider, root, "", Vec::new(), 128)
        .await
        .targets
        .into_iter()
        .find(|target| target.display_name == name)
        .unwrap()
}

fn metadata(target: &Target) -> LocalMetadata {
    let result: LocalMetadata = serde_json::from_slice(&target.metadata).unwrap();
    assert_eq!(result.schema, 1);
    result
}

fn read_request(root: &Path, target: Target, offset: u64, length: Option<u64>) -> ReadRequest {
    ReadRequest {
        target: Some(target).into(),
        offset,
        length,
        context: context(root),
        ..Default::default()
    }
}

async fn bytes(provider: &LocalImport, request: ReadRequest) -> Vec<u8> {
    let mut offset = request.offset;
    let mut sequence = 1;
    let mut completed = false;
    let mut result = Vec::new();
    let mut stream = provider.read(call(), request).await.unwrap();
    while let Some(frame) = stream.next().await {
        let frame = frame.unwrap();
        assert!(!completed, "completion is the final frame");
        assert_invocation(frame.invocation.as_option().unwrap());
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.offset, offset);
        assert!(frame.progress.as_option().is_none());
        assert!(frame.data.len() <= MAX_CHUNK_BYTES);
        if frame.complete {
            assert!(frame.data.is_empty());
            completed = true;
        } else {
            assert!(!frame.data.is_empty());
            offset += frame.data.len() as u64;
            result.extend(frame.data);
        }
        sequence += 1;
    }
    assert!(completed);
    result
}

#[tokio::test]
async fn directory_pages_have_stable_ids_and_preserve_empty_directories() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..257 {
        fs::write(
            dir.path().join(format!("file-{index:03}.bin")),
            [index as u8],
        )
        .unwrap();
    }
    fs::create_dir(dir.path().join("empty")).unwrap();
    let provider = LocalImport::new().unwrap();
    let root = resolve(&provider, dir.path(), "").await;
    assert!(root.directory);
    assert!(root.size.is_none());
    assert_eq!(metadata(&root).relative_path.as_deref(), Some(""));
    let mut cursor = Vec::new();
    let mut ids = HashSet::new();
    let mut sizes = Vec::new();
    let mut empty = None;
    loop {
        let response = page(&provider, dir.path(), &root.id, cursor.clone(), 128).await;
        sizes.push(response.targets.len());
        for target in response.targets {
            assert!(ids.insert(target.id.clone()));
            if target.display_name == "empty" {
                empty = Some(target);
            }
        }
        if response.cursor.is_empty() {
            break;
        }
        assert_ne!(response.cursor, cursor);
        cursor = response.cursor;
    }
    assert_eq!(sizes, [128, 128, 2]);
    assert_eq!(ids.len(), 258);
    let empty = empty.unwrap();
    assert!(empty.directory);
    let children = page(&provider, dir.path(), &empty.id, Vec::new(), 128).await;
    assert!(children.targets.is_empty() && children.cursor.is_empty());
    let restarted = LocalImport::new().unwrap();
    let same = resolve(&restarted, &fs::canonicalize(dir.path()).unwrap(), &root.id).await;
    assert_eq!(same.id, root.id);
    assert_eq!(same.version, root.version);
    let file = named(&provider, dir.path(), "file-001.bin").await;
    fs::write(dir.path().join("file-001.bin"), b"a changed length").unwrap();
    let changed = resolve(&restarted, dir.path(), &file.id).await;
    assert_eq!(changed.id, file.id);
    assert_ne!(changed.version, file.version);
    restarted.close().await.unwrap();
    provider.close().await.unwrap();
}

#[tokio::test]
async fn selected_file_and_empty_root_have_explicit_discovery_contracts() {
    let dir = tempfile::tempdir().unwrap();
    let provider = LocalImport::new().unwrap();
    let empty = page(&provider, dir.path(), "", Vec::new(), 1).await;
    assert!(empty.targets.is_empty() && empty.cursor.is_empty());
    let file = dir.path().join("empty.bin");
    fs::write(&file, []).unwrap();
    let target = resolve(&provider, &file, "").await;
    assert_eq!(target.size, Some(0));
    let discovered = page(&provider, &file, "", Vec::new(), 1).await;
    assert!(discovered.targets.is_empty() && discovered.r#final);
    assert_eq!(discovered.entry.id, target.id);
    assert!(discovered.cursor.is_empty());
    assert!(
        bytes(&provider, read_request(&file, target, 0, None))
            .await
            .is_empty()
    );
    let error = first_frame(
        &provider,
        call(),
        discover_request(&file, "", b"cursor".to_vec(), 1),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    provider.close().await.unwrap();
}

#[tokio::test]
async fn changed_directories_and_cross_scope_or_malformed_cursors_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a"), b"a").unwrap();
    fs::write(dir.path().join("b"), b"b").unwrap();
    fs::create_dir(dir.path().join("sub")).unwrap();
    let provider = LocalImport::new().unwrap();
    let first = page(&provider, dir.path(), "", Vec::new(), 1).await;
    assert!(!first.cursor.is_empty());
    let sub = named(&provider, dir.path(), "sub").await;
    let other = tempfile::tempdir().unwrap();
    for (root, target) in [(other.path(), ""), (dir.path(), sub.id.as_str())] {
        let error = first_frame(
            &provider,
            call(),
            discover_request(root, target, first.cursor.clone(), 1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::FailedPrecondition);
    }
    fs::write(dir.path().join("c"), b"c").unwrap();
    File::open(dir.path())
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(123)))
        .unwrap();
    let error = first_frame(
        &provider,
        call(),
        discover_request(dir.path(), "", first.cursor, 1),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    for cursor in [b"not json".to_vec(), vec![b'x'; 8193]] {
        assert_eq!(
            first_frame(
                &provider,
                call(),
                discover_request(dir.path(), "", cursor, 1)
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
    }
    for size in [0, 129] {
        assert_eq!(
            first_frame(
                &provider,
                call(),
                discover_request(dir.path(), "", Vec::new(), size)
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
    }
    provider.close().await.unwrap();
}

#[tokio::test]
async fn context_ids_and_symlinks_cannot_escape_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("secret"), b"outside").unwrap();
    symlink(outside.path(), dir.path().join("link")).unwrap();
    fs::write(dir.path().join("ordinary"), b"ordinary name").unwrap();
    fs::write(dir.path().join("good"), b"inside").unwrap();
    let provider = LocalImport::new().unwrap();
    let root = resolve(&provider, dir.path(), "").await;
    let page = page(&provider, dir.path(), "", Vec::new(), 128).await;
    assert_eq!(page.targets.len(), 3);
    let link = page
        .targets
        .iter()
        .find(|target| target.display_name == "link")
        .unwrap();
    assert_eq!(metadata(link).issue, Some(SourceIssue::Unreadable));
    assert!(link.version.is_empty());
    let error = first_frame(
        &provider,
        call(),
        DiscoverRequest {
            describe_only: true,
            page_size: 1,
            target: link.id.clone(),
            context: context(dir.path()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    for suffix in [
        "2e2e2f736563726574",
        "2f736563726574",
        "2e2f736563726574",
        "00",
        "zz",
    ] {
        let error = first_frame(
            &provider,
            call(),
            DiscoverRequest {
                describe_only: true,
                page_size: 1,
                target: format!("{}{suffix}", root.id),
                context: context(dir.path()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
    }
    // A syntactically valid ID traversing an intermediate symlink is also rejected.
    let error = first_frame(
        &provider,
        call(),
        DiscoverRequest {
            describe_only: true,
            page_size: 1,
            target: format!("{}6c696e6b2f736563726574", root.id),
            context: context(dir.path()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    let linked_root = dir.path().join("link");
    for root_path in [
        linked_root.clone(),
        Path::new(&format!("{}/", linked_root.display())).to_owned(),
    ] {
        assert_eq!(
            first_frame(
                &provider,
                call(),
                DiscoverRequest {
                    describe_only: true,
                    page_size: 1,
                    context: context(&root_path),
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::FailedPrecondition
        );
    }
    for context in [
        vec![b' '; MAX_CONTEXT_BYTES + 1],
        b"{}".to_vec(),
        br#"{"root":"relative"}"#.to_vec(),
        serde_json::to_vec(&json!({"root": dir.path().join("..")})).unwrap(),
        serde_json::to_vec(&json!({"root": dir.path().join(".."), "extra": 1})).unwrap(),
    ] {
        assert_eq!(
            first_frame(
                &provider,
                call(),
                DiscoverRequest {
                    describe_only: true,
                    page_size: 1,
                    context,
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
    }
    let foreign = first_frame(
        &provider,
        call(),
        DiscoverRequest {
            describe_only: true,
            page_size: 1,
            target: root.id,
            context: context(outside.path()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(foreign.code, ErrorCode::FailedPrecondition);
    provider.close().await.unwrap();
}

#[tokio::test]
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS/APFS rejects the raw-byte filename fixture with EILSEQ; run on a Linux filesystem that supports non-UTF-8 names"
)]
async fn real_non_utf8_filename_is_reported_without_a_readable_version() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join(OsString::from_vec(vec![b'n', 0xff])),
        b"opaque name",
    )
    .expect("this real-filesystem fixture requires support for non-UTF-8 filenames");
    let provider = LocalImport::new().unwrap();
    let page = page(&provider, dir.path(), "", Vec::new(), 128).await;
    assert_eq!(page.targets.len(), 1);
    assert!(page.targets.iter().any(|target| metadata(target).issue
        == Some(SourceIssue::NonUtf8Name)
        && target.version.is_empty()));
    provider.close().await.unwrap();
}

#[tokio::test]
async fn ranges_are_exact_including_zero_length_eof_and_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bytes.bin");
    let content: Vec<u8> = (0..MAX_CHUNK_BYTES * 2 + 41)
        .map(|index| (index % 251) as u8)
        .collect();
    fs::write(&path, &content).unwrap();
    let provider = LocalImport::new().unwrap();
    let target = resolve(&provider, &path, "").await;
    let length = MAX_CHUNK_BYTES as u64 + 17;
    assert_eq!(
        bytes(
            &provider,
            read_request(&path, target.clone(), 13, Some(length))
        )
        .await,
        content[13..13 + length as usize]
    );
    assert_eq!(
        bytes(&provider, read_request(&path, target.clone(), 23, None)).await,
        content[23..]
    );
    for offset in [0, content.len() as u64] {
        assert!(
            bytes(
                &provider,
                read_request(&path, target.clone(), offset, Some(0))
            )
            .await
            .is_empty()
        );
    }
    assert!(
        bytes(
            &provider,
            read_request(&path, target.clone(), content.len() as u64, None)
        )
        .await
        .is_empty()
    );
    for (offset, length) in [
        (content.len() as u64 + 1, None),
        (content.len() as u64, Some(1)),
        (u64::MAX, Some(1)),
    ] {
        let error = provider
            .read(call(), read_request(&path, target.clone(), offset, length))
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::OutOfRange);
    }
    let directory = resolve(&provider, dir.path(), "").await;
    assert_eq!(
        provider
            .read(call(), read_request(dir.path(), directory, 0, None))
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidArgument
    );
    provider.close().await.unwrap();
}

#[tokio::test]
async fn large_file_streams_in_bounded_chunks_without_collecting_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.bin");
    let size = 12 * 1024 * 1024 + 37;
    let mut file = File::create(&path).unwrap();
    file.set_len(size).unwrap();
    file.write_all(b"start").unwrap();
    file.seek(SeekFrom::End(-3)).unwrap();
    file.write_all(b"end").unwrap();
    drop(file);
    let provider = LocalImport::new().unwrap();
    let target = resolve(&provider, &path, "").await;
    assert_eq!(target.size, Some(size));
    let mut stream = provider
        .read(call(), read_request(&path, target, 0, None))
        .await
        .unwrap();
    let mut offset = 0;
    let mut sequence = 0;
    let mut completed = false;
    while let Some(frame) = stream.next().await {
        let frame = frame.unwrap();
        assert!(!completed);
        sequence += 1;
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.offset, offset);
        assert_invocation(frame.invocation.as_option().unwrap());
        if frame.complete {
            assert_eq!(offset, size);
            assert!(frame.data.is_empty());
            completed = true;
        } else {
            assert!(!frame.data.is_empty() && frame.data.len() <= MAX_CHUNK_BYTES);
            for (index, byte) in frame.data.iter().enumerate() {
                let absolute = offset + index as u64;
                let expected = if absolute < 5 {
                    b"start"[absolute as usize]
                } else if absolute >= size - 3 {
                    b"end"[(absolute - (size - 3)) as usize]
                } else {
                    0
                };
                assert_eq!(*byte, expected);
            }
            offset += frame.data.len() as u64;
        }
    }
    assert!(completed && sequence > 8);
    provider.close().await.unwrap();
}

#[tokio::test]
async fn resolve_read_changes_and_midstream_replacement_fail_without_completion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.bin");
    let file = File::create(&path).unwrap();
    file.set_len(3 * MAX_CHUNK_BYTES as u64).unwrap();
    let provider = LocalImport::new().unwrap();
    let old = named(&provider, dir.path(), "data.bin").await;
    // Force an in-place version change without relying on clock granularity.
    file.set_times(fs::FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(123)))
        .unwrap();
    assert_eq!(
        provider
            .read(call(), read_request(dir.path(), old.clone(), 0, None))
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    let current = resolve(&provider, dir.path(), &old.id).await;
    let mut stream = provider
        .read(call(), read_request(dir.path(), current.clone(), 0, None))
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.data.len(), MAX_CHUNK_BYTES);
    assert!(!first.complete);
    let replacement = dir.path().join("replacement");
    File::create(&replacement)
        .unwrap()
        .set_len(current.size.unwrap())
        .unwrap();
    fs::rename(replacement, &path).unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert!(stream.next().await.is_none());
    let replaced = resolve(&provider, dir.path(), &current.id).await;
    assert_eq!(replaced.id, current.id);
    assert_ne!(replaced.version, current.version);
    // Empty ranges must still check the resolved version.
    assert_eq!(
        provider
            .read(call(), read_request(dir.path(), current, 0, Some(0)))
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    provider.close().await.unwrap();
}

#[tokio::test]
async fn a_changed_open_file_is_rejected_before_the_next_data_or_completion_frame() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let mut file = File::create(&path).unwrap();
    file.set_len(2 * MAX_CHUNK_BYTES as u64).unwrap();
    let provider = LocalImport::new().unwrap();
    let target = resolve(&provider, &path, "").await;
    let mut stream = provider
        .read(
            call(),
            read_request(&path, target, 0, Some(MAX_CHUNK_BYTES as u64)),
        )
        .await
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap().data.len(),
        MAX_CHUNK_BYTES
    );
    file.write_all(b"changed").unwrap();
    file.set_times(fs::FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(456)))
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert!(stream.next().await.is_none());
    provider.close().await.unwrap();
}

#[tokio::test]
async fn cancellation_and_provider_close_end_reads_and_stop_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    File::create(&path)
        .unwrap()
        .set_len(4 * MAX_CHUNK_BYTES as u64)
        .unwrap();
    let provider = LocalImport::new().unwrap();
    let cancelled = call();
    cancelled.cancelled.cancel();
    assert_eq!(
        first_frame(
            &provider,
            cancelled,
            discover_request(dir.path(), "", Vec::new(), 128)
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::Canceled
    );
    let target = resolve(&provider, &path, "").await;
    let reading = call();
    let cancel = reading.cancelled.clone();
    let mut stream = provider
        .read(reading, read_request(&path, target.clone(), 0, None))
        .await
        .unwrap();
    assert!(!stream.next().await.unwrap().unwrap().data.is_empty());
    cancel.cancel();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        ErrorCode::Canceled
    );
    assert!(stream.next().await.is_none());
    let mut dropped = provider
        .read(call(), read_request(&path, target.clone(), 0, None))
        .await
        .unwrap();
    dropped.next().await.unwrap().unwrap();
    drop(dropped);
    let mut held = provider
        .read(call(), read_request(&path, target, 0, None))
        .await
        .unwrap();
    held.next().await.unwrap().unwrap();
    provider.close().await.unwrap();
    assert_eq!(
        held.next().await.unwrap().unwrap_err().code,
        ErrorCode::Canceled
    );
    assert!(held.next().await.is_none());
    provider.close().await.unwrap();
    assert_eq!(
        first_frame(
            &provider,
            call(),
            discover_request(dir.path(), "", Vec::new(), 1)
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::Canceled
    );
}

#[tokio::test]
async fn downie4_and_yt_dlp_sidecars_offer_fields_without_consuming_sources() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("downie.mp4"), b"media").unwrap();
    let downie = json!({"__type": "com.charliemonroe.Downie.4.metadata", "title": "A title", "description": "A description", "url": "https://example.test/watch/1", "author": ["Author"], "tags": ["tag"], "uploadDate": "2026-09-20"});
    let mut downie_bytes = b"\xef\xbb\xbf".to_vec();
    downie_bytes.extend(serde_json::to_vec(&downie).unwrap());
    fs::write(dir.path().join("downie.json"), &downie_bytes).unwrap();
    fs::write(dir.path().join("yt.mp4"), b"other media").unwrap();
    fs::write(dir.path().join("yt.info.json"), serde_json::to_vec(&json!({"extractor_key": "Youtube", "title": "Video", "webpage_url": "https://example.test/watch/2", "uploader": "Uploader", "tags": ["one", "two"], "upload_date": "20260920"})).unwrap()).unwrap();
    let provider = LocalImport::new().unwrap();
    let downie_target = named(&provider, dir.path(), "downie.mp4").await;
    let observation = metadata(&downie_target).sidecar.unwrap();
    assert_eq!(observation.status, SidecarStatus::Parsed);
    assert_eq!(observation.format.as_deref(), Some("downie4"));
    assert_eq!(observation.source.as_deref(), Some("downie.json"));
    assert!(observation.version.is_some());
    let fields = observation.fields.unwrap();
    assert_eq!(fields.title.as_deref(), Some("A title"));
    assert_eq!(fields.description.as_deref(), Some("A description"));
    assert_eq!(
        fields.source_url.as_deref(),
        Some("https://example.test/watch/1")
    );
    assert_eq!(fields.authors, ["Author"]);
    assert_eq!(fields.tags, ["tag"]);
    assert_eq!(fields.published_at.as_deref(), Some("2026-09-20"));
    let yt = named(&provider, dir.path(), "yt.mp4").await;
    let observation = metadata(&yt).sidecar.unwrap();
    assert_eq!(observation.status, SidecarStatus::Parsed);
    assert_eq!(observation.format.as_deref(), Some("yt_dlp"));
    let fields = observation.fields.unwrap();
    assert_eq!(fields.title.as_deref(), Some("Video"));
    assert_eq!(fields.authors, ["Uploader"]);
    assert_eq!(fields.tags, ["one", "two"]);
    assert_eq!(fields.published_at.as_deref(), Some("20260920"));
    let json_target = named(&provider, dir.path(), "downie.json").await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&json_target.public_metadata).unwrap(),
        json!({"companion": "metadata"})
    );
    assert_eq!(
        bytes(&provider, read_request(dir.path(), json_target, 0, None)).await,
        downie_bytes
    );
    assert_eq!(
        bytes(&provider, read_request(dir.path(), downie_target, 0, None)).await,
        b"media"
    );
    // Selecting one file never grants access to a sibling sidecar.
    let standalone = resolve(&provider, &dir.path().join("downie.mp4"), "").await;
    assert!(metadata(&standalone).sidecar.is_none());
    let own_json = resolve(&provider, &dir.path().join("downie.json"), "").await;
    assert!(own_json.public_metadata.is_empty());
    assert_eq!(
        metadata(&own_json).sidecar.unwrap().status,
        SidecarStatus::Parsed
    );
    assert_eq!(
        fs::read(dir.path().join("downie.json")).unwrap(),
        downie_bytes
    );
    provider.close().await.unwrap();
}

#[tokio::test]
async fn companion_roles_require_a_readable_media_sibling_inside_the_selection() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("film.cut.MP4"), b"media").unwrap();
    fs::write(dir.path().join("show.info.mp4"), b"media").unwrap();
    fs::write(outside.path().join("outside.mp4"), b"outside").unwrap();
    symlink(
        outside.path().join("outside.mp4"),
        dir.path().join("outside.mp4"),
    )
    .unwrap();
    fs::create_dir(dir.path().join("folder.mp4")).unwrap();
    let cases = [
        ("film.cut.srt", Some("subtitle")),
        ("film.cut.zh-Hant.vtt", Some("subtitle")),
        ("film.cut.info.json", Some("metadata")),
        ("show.info.json", Some("metadata")),
        ("film.cut.json", None),
        ("orphan.srt", None),
        ("orphan.info.json", None),
        ("outside.srt", None),
        ("folder.info.json", None),
    ];
    for (name, _) in cases {
        let bytes: &[u8] = if name == "show.info.json" {
            br#"{"extractor":"fixture","title":"Recognized"}"#
        } else {
            b"{}"
        };
        fs::write(dir.path().join(name), bytes).unwrap();
    }
    let provider = LocalImport::new().unwrap();
    let page = page(&provider, dir.path(), "", Vec::new(), 128).await;
    for (name, role) in cases {
        let target = page
            .targets
            .iter()
            .find(|target| target.display_name == name)
            .unwrap();
        match role {
            Some(role) => assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&target.public_metadata).unwrap(),
                json!({"companion": role})
            ),
            None => assert!(target.public_metadata.is_empty(), "{name}"),
        }
        assert_eq!(
            resolve(&provider, dir.path(), &target.id)
                .await
                .public_metadata,
            target.public_metadata
        );
    }
    let selected = dir.path().join("film.cut.srt");
    let target = resolve(&provider, &selected, "").await;
    assert!(target.public_metadata.is_empty());
    assert_eq!(
        bytes(&provider, read_request(&selected, target, 0, None)).await,
        b"{}"
    );
    provider.close().await.unwrap();
}

#[tokio::test]
async fn damaged_unsupported_and_oversized_sidecars_are_explicit_partial_results() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        ("broken", b"{".to_vec(), SidecarStatus::Invalid),
        (
            "unknown",
            br#"{"format":"external-export","title":"not a supported sidecar"}"#.to_vec(),
            SidecarStatus::Unsupported,
        ),
        (
            "old",
            br#"{"schema":"downie.v1","title":"no compatibility fallback"}"#.to_vec(),
            SidecarStatus::Unsupported,
        ),
        (
            "type",
            br#"{"extractor":"Youtube","title":42}"#.to_vec(),
            SidecarStatus::Invalid,
        ),
        (
            "large-field",
            serde_json::to_vec(&json!({"extractor":"Youtube","title":"x".repeat(1025)})).unwrap(),
            SidecarStatus::TooLarge,
        ),
        (
            "large-file",
            vec![b' '; MAX_SIDECAR_BYTES + 1],
            SidecarStatus::TooLarge,
        ),
        (
            "tag-count",
            serde_json::to_vec(&json!({"extractor":"Youtube","tags":vec!["tag";33]})).unwrap(),
            SidecarStatus::TooLarge,
        ),
    ];
    for (name, content, _) in &cases {
        fs::write(dir.path().join(format!("{name}.bin")), b"readable").unwrap();
        fs::write(dir.path().join(format!("{name}.json")), content).unwrap();
    }
    let provider = LocalImport::new().unwrap();
    for (name, content, expected) in cases {
        let target = named(&provider, dir.path(), &format!("{name}.bin")).await;
        let observation = metadata(&target).sidecar.unwrap();
        assert_eq!(observation.status, expected, "{name}");
        assert!(observation.fields.is_none());
        let resolved = resolve(&provider, dir.path(), &target.id).await;
        assert_eq!(
            bytes(&provider, read_request(dir.path(), resolved, 0, None)).await,
            b"readable"
        );
        assert_eq!(
            fs::read(dir.path().join(format!("{name}.json"))).unwrap(),
            content
        );
    }
    provider.close().await.unwrap();
}

#[tokio::test]
async fn ambiguous_or_symlink_sidecars_do_not_override_or_read_outside_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let sidecar = br#"{"extractor":"Youtube","title":"outside"}"#;
    fs::write(outside.path().join("secret.json"), sidecar).unwrap();
    fs::write(dir.path().join("link.mp4"), b"media").unwrap();
    symlink(
        outside.path().join("secret.json"),
        dir.path().join("link.json"),
    )
    .unwrap();
    fs::write(dir.path().join("both.mp4"), b"media").unwrap();
    fs::write(dir.path().join("both.json"), sidecar).unwrap();
    fs::write(dir.path().join("both.info.json"), sidecar).unwrap();
    let provider = LocalImport::new().unwrap();
    for (name, expected) in [
        ("link.mp4", SidecarStatus::Unreadable),
        ("both.mp4", SidecarStatus::Ambiguous),
    ] {
        let target = named(&provider, dir.path(), name).await;
        let observation = metadata(&target).sidecar.unwrap();
        assert_eq!(observation.status, expected);
        assert!(observation.fields.is_none());
        assert_eq!(
            bytes(&provider, read_request(dir.path(), target, 0, None)).await,
            b"media"
        );
    }
    provider.close().await.unwrap();
}

#[tokio::test]
async fn metadata_byte_budget_can_shorten_pages_without_losing_entries() {
    let dir = tempfile::tempdir().unwrap();
    let content = serde_json::to_vec(&json!({"extractor":"Youtube", "title":"t".repeat(1000), "description":"d".repeat(2000), "webpage_url":"u".repeat(2000), "tags":vec!["z".repeat(100);10]})).unwrap();
    for index in 0..128 {
        fs::write(dir.path().join(format!("{index:03}.json")), &content).unwrap();
    }
    let provider = LocalImport::new().unwrap();
    let first = page(&provider, dir.path(), "", Vec::new(), 128).await;
    assert!(!first.targets.is_empty() && first.targets.len() < 128);
    assert!(!first.cursor.is_empty());
    let mut ids: HashSet<_> = first
        .targets
        .iter()
        .map(|target| target.id.clone())
        .collect();
    assert!(
        first
            .targets
            .iter()
            .all(|target| metadata(target).sidecar.unwrap().status == SidecarStatus::Parsed)
    );
    let mut cursor = first.cursor;
    loop {
        let response = page(&provider, dir.path(), "", cursor, 128).await;
        for target in response.targets {
            assert!(ids.insert(target.id));
        }
        if response.cursor.is_empty() {
            break;
        }
        cursor = response.cursor;
    }
    assert_eq!(ids.len(), 128);
    provider.close().await.unwrap();
}
