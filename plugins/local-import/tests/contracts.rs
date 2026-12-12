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
    LOCAL_OBSERVATION_SCHEMA_VERSION, LocalImport, LocalMetadata, LocalObservation,
    MAX_CONTEXT_BYTES, MAX_METADATA_BYTES, MAX_PUBLIC_OBSERVATION_BYTES, MAX_SIDECAR_BYTES,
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
    let json_public: serde_json::Value =
        serde_json::from_slice(&json_target.public_metadata).unwrap();
    assert_eq!(json_public["companion"], "metadata");
    let json_obs: LocalObservation =
        serde_json::from_value(json_public["local_observation"].clone()).unwrap();
    let expected_downie_blake3 = blake3::hash(&downie_bytes).to_hex().to_string();
    assert_eq!(json_obs.schema_version, LOCAL_OBSERVATION_SCHEMA_VERSION);
    assert_eq!(json_obs.sidecar_format.as_deref(), Some("json_sidecar"));
    assert_eq!(
        json_obs.sidecar_blake3.as_deref(),
        Some(expected_downie_blake3.as_str())
    );
    assert_eq!(json_obs.source_urls, ["https://example.test/watch/1"]);
    assert_eq!(json_obs.title.as_deref(), Some("A title"));
    assert_eq!(json_obs.description.as_deref(), Some("A description"));
    assert_eq!(json_obs.authors, ["Author"]);
    // Paired media target also carries revision-bound local_observation without a companion role.
    let downie_public: serde_json::Value =
        serde_json::from_slice(&downie_target.public_metadata).unwrap();
    assert!(downie_public.get("companion").is_none());
    let downie_obs: LocalObservation =
        serde_json::from_value(downie_public["local_observation"].clone()).unwrap();
    assert_eq!(downie_obs.sidecar_format.as_deref(), Some("json_sidecar"));
    assert_eq!(
        downie_obs.sidecar_blake3.as_deref(),
        Some(expected_downie_blake3.as_str())
    );
    assert_eq!(
        downie_obs.media_revision.as_deref(),
        Some(downie_target.version.as_str())
    );
    assert_eq!(downie_obs.source_urls, ["https://example.test/watch/1"]);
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
            Some("subtitle") => assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&target.public_metadata).unwrap(),
                json!({"companion": "subtitle"})
            ),
            Some("metadata") => {
                let parsed: serde_json::Value =
                    serde_json::from_slice(&target.public_metadata).unwrap();
                assert_eq!(parsed["companion"], "metadata", "{name}");
                let obs: LocalObservation =
                    serde_json::from_value(parsed["local_observation"].clone()).unwrap();
                assert_eq!(obs.schema_version, LOCAL_OBSERVATION_SCHEMA_VERSION);
                assert_eq!(obs.sidecar_format.as_deref(), Some("info_json"), "{name}");
                let expected_hash = blake3::hash(&fs::read(dir.path().join(name)).unwrap())
                    .to_hex()
                    .to_string();
                assert_eq!(
                    obs.sidecar_blake3.as_deref(),
                    Some(expected_hash.as_str()),
                    "{name}"
                );
            }
            Some(other) => panic!("unexpected role {other}"),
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

#[tokio::test]
async fn all_five_generic_sidecar_formats_emit_companion_role_and_blake3_bound_local_observation() {
    let dir = tempfile::tempdir().unwrap();
    let provider = LocalImport::new().unwrap();

    // 1. Stem-paired `.nfo` + directory-level `movie.nfo`
    let nfo_dir = dir.path().join("nfo_stem");
    fs::create_dir(&nfo_dir).unwrap();
    fs::write(nfo_dir.join("clip.mp4"), b"video-bytes").unwrap();
    let nfo_bytes = b"<movie><title>Clip Title</title></movie>";
    fs::write(nfo_dir.join("clip.nfo"), nfo_bytes).unwrap();
    let nfo_target = named(&provider, &nfo_dir, "clip.nfo").await;
    let nfo_pub: serde_json::Value = serde_json::from_slice(&nfo_target.public_metadata).unwrap();
    assert_eq!(nfo_pub["companion"], "metadata");
    let nfo_obs: LocalObservation =
        serde_json::from_value(nfo_pub["local_observation"].clone()).unwrap();
    let nfo_hash = blake3::hash(nfo_bytes).to_hex().to_string();
    assert_eq!(nfo_obs.sidecar_format.as_deref(), Some("nfo"));
    assert_eq!(nfo_obs.sidecar_blake3.as_deref(), Some(nfo_hash.as_str()));

    let clip_target = named(&provider, &nfo_dir, "clip.mp4").await;
    let clip_pub: serde_json::Value = serde_json::from_slice(&clip_target.public_metadata).unwrap();
    assert!(clip_pub.get("companion").is_none());
    let clip_obs: LocalObservation =
        serde_json::from_value(clip_pub["local_observation"].clone()).unwrap();
    assert_eq!(clip_obs.sidecar_format.as_deref(), Some("nfo"));
    assert_eq!(clip_obs.sidecar_blake3.as_deref(), Some(nfo_hash.as_str()));
    assert_eq!(
        clip_obs.media_revision.as_deref(),
        Some(clip_target.version.as_str())
    );

    // Mutating the sidecar updates `sidecar_blake3`; mutating media updates `media_revision`.
    let nfo_bytes_v2 = b"<movie><title>Updated Clip Title</title></movie>";
    fs::write(nfo_dir.join("clip.nfo"), nfo_bytes_v2).unwrap();
    let nfo_hash_v2 = blake3::hash(nfo_bytes_v2).to_hex().to_string();
    let nfo_updated = resolve(&provider, &nfo_dir, &nfo_target.id).await;
    let nfo_obs_v2: LocalObservation = serde_json::from_value(
        serde_json::from_slice::<serde_json::Value>(&nfo_updated.public_metadata).unwrap()
            ["local_observation"]
            .clone(),
    )
    .unwrap();
    assert_eq!(
        nfo_obs_v2.sidecar_blake3.as_deref(),
        Some(nfo_hash_v2.as_str())
    );
    assert_ne!(nfo_obs_v2.sidecar_blake3, nfo_obs.sidecar_blake3);

    fs::write(nfo_dir.join("clip.mp4"), b"video-bytes-changed").unwrap();
    let clip_updated = resolve(&provider, &nfo_dir, &clip_target.id).await;
    let clip_obs_v2: LocalObservation = serde_json::from_value(
        serde_json::from_slice::<serde_json::Value>(&clip_updated.public_metadata).unwrap()
            ["local_observation"]
            .clone(),
    )
    .unwrap();
    assert_eq!(
        clip_obs_v2.media_revision.as_deref(),
        Some(clip_updated.version.as_str())
    );
    assert_ne!(clip_obs_v2.media_revision, clip_obs.media_revision);

    // Directory-level `movie.nfo` paired with differently named media file.
    let movie_nfo_dir = dir.path().join("nfo_dir");
    fs::create_dir(&movie_nfo_dir).unwrap();
    fs::write(movie_nfo_dir.join("Feature Film (2025).mkv"), b"mkv").unwrap();
    let movie_nfo_bytes = b"<movie><title>Feature</title></movie>";
    fs::write(movie_nfo_dir.join("movie.nfo"), movie_nfo_bytes).unwrap();
    let movie_nfo = named(&provider, &movie_nfo_dir, "movie.nfo").await;
    let movie_nfo_pub: serde_json::Value =
        serde_json::from_slice(&movie_nfo.public_metadata).unwrap();
    assert_eq!(movie_nfo_pub["companion"], "metadata");
    assert_eq!(movie_nfo_pub["local_observation"]["sidecar_format"], "nfo");
    assert_eq!(
        movie_nfo_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(movie_nfo_bytes).to_hex().as_str()
    );

    // 2. `ComicInfo.xml` (`comic_info`) paired with comic pages
    let comic_dir = dir.path().join("comic");
    fs::create_dir(&comic_dir).unwrap();
    fs::write(comic_dir.join("001.jpg"), b"jpeg-page").unwrap();
    let comic_xml = b"<ComicInfo><Title>Issue 1</Title></ComicInfo>";
    fs::write(comic_dir.join("ComicInfo.xml"), comic_xml).unwrap();
    let comic_meta = named(&provider, &comic_dir, "ComicInfo.xml").await;
    let comic_pub: serde_json::Value = serde_json::from_slice(&comic_meta.public_metadata).unwrap();
    assert_eq!(comic_pub["companion"], "metadata");
    assert_eq!(
        comic_pub["local_observation"]["sidecar_format"],
        "comic_info"
    );
    assert_eq!(
        comic_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(comic_xml).to_hex().as_str()
    );
    let page_target = named(&provider, &comic_dir, "001.jpg").await;
    let page_pub: serde_json::Value = serde_json::from_slice(&page_target.public_metadata).unwrap();
    assert!(page_pub.get("companion").is_none());
    assert_eq!(
        page_pub["local_observation"]["sidecar_format"],
        "comic_info"
    );
    assert_eq!(
        page_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(comic_xml).to_hex().as_str()
    );

    // 3. `info.txt` (`gallery_info_txt`) paired with gallery images
    let gallery_dir = dir.path().join("gallery");
    fs::create_dir(&gallery_dir).unwrap();
    fs::write(gallery_dir.join("image01.png"), b"png-page").unwrap();
    let info_txt = b"Gallery Title\nTags: art, sketch\n";
    fs::write(gallery_dir.join("info.txt"), info_txt).unwrap();
    let txt_target = named(&provider, &gallery_dir, "info.txt").await;
    let txt_pub: serde_json::Value = serde_json::from_slice(&txt_target.public_metadata).unwrap();
    assert_eq!(txt_pub["companion"], "metadata");
    assert_eq!(
        txt_pub["local_observation"]["sidecar_format"],
        "gallery_info_txt"
    );
    assert_eq!(
        txt_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(info_txt).to_hex().as_str()
    );

    // 4. `.info.json` (`info_json`) including full-name `<name>.info.json` and oversized > 64 KiB
    let info_json_dir = dir.path().join("info_json");
    fs::create_dir(&info_json_dir).unwrap();
    fs::write(info_json_dir.join("photo.jpg"), b"jpg").unwrap();
    let photo_info = br#"{"extractor":"Generic","title":"Photo","webpage_url":"https://user:pass@example.test/p/1?token=secret&id=1"}"#;
    fs::write(info_json_dir.join("photo.jpg.info.json"), photo_info).unwrap();
    let photo_info_target = named(&provider, &info_json_dir, "photo.jpg.info.json").await;
    let photo_info_pub: serde_json::Value =
        serde_json::from_slice(&photo_info_target.public_metadata).unwrap();
    assert_eq!(photo_info_pub["companion"], "metadata");
    let photo_info_obs: LocalObservation =
        serde_json::from_value(photo_info_pub["local_observation"].clone()).unwrap();
    assert_eq!(photo_info_obs.sidecar_format.as_deref(), Some("info_json"));
    assert_eq!(
        photo_info_obs.sidecar_blake3.as_deref(),
        Some(blake3::hash(photo_info).to_hex().as_str())
    );
    assert_eq!(
        photo_info_obs.source_urls,
        ["https://example.test/p/1?id=1"]
    );

    // Oversized companion (> 64 KiB) keeps format classification without partial blake3 hash.
    let big_dir = dir.path().join("big_sidecar");
    fs::create_dir(&big_dir).unwrap();
    fs::write(big_dir.join("episode.mp4"), b"mp4").unwrap();
    fs::write(
        big_dir.join("episode.nfo"),
        vec![b'x'; MAX_SIDECAR_BYTES + 128],
    )
    .unwrap();
    let big_nfo = named(&provider, &big_dir, "episode.nfo").await;
    let big_pub: serde_json::Value = serde_json::from_slice(&big_nfo.public_metadata).unwrap();
    assert_eq!(big_pub["companion"], "metadata");
    let big_obs: LocalObservation =
        serde_json::from_value(big_pub["local_observation"].clone()).unwrap();
    assert_eq!(big_obs.sidecar_format.as_deref(), Some("nfo"));
    assert_eq!(big_obs.sidecar_blake3, None);

    // 5. `.meta.json` (`json_sidecar`) and orphan non-companion guard
    let meta_dir = dir.path().join("meta_json");
    fs::create_dir(&meta_dir).unwrap();
    fs::write(meta_dir.join("track.flac"), b"audio").unwrap();
    let meta_bytes = br#"{"title":"Track One","custom":true}"#;
    fs::write(meta_dir.join("track.meta.json"), meta_bytes).unwrap();
    fs::write(meta_dir.join("orphan.meta.json"), meta_bytes).unwrap();
    fs::write(meta_dir.join("orphan.nfo"), b"<movie/>").unwrap();
    let meta_target = named(&provider, &meta_dir, "track.meta.json").await;
    let meta_pub: serde_json::Value = serde_json::from_slice(&meta_target.public_metadata).unwrap();
    assert_eq!(meta_pub["companion"], "metadata");
    assert_eq!(
        meta_pub["local_observation"]["sidecar_format"],
        "json_sidecar"
    );
    assert_eq!(
        meta_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(meta_bytes).to_hex().as_str()
    );
    let track_target = named(&provider, &meta_dir, "track.flac").await;
    let track_pub: serde_json::Value =
        serde_json::from_slice(&track_target.public_metadata).unwrap();
    assert_eq!(
        track_pub["local_observation"]["sidecar_format"],
        "json_sidecar"
    );
    assert_eq!(
        track_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(meta_bytes).to_hex().as_str()
    );
    assert!(
        named(&provider, &meta_dir, "orphan.meta.json")
            .await
            .public_metadata
            .is_empty()
    );
    assert!(
        named(&provider, &meta_dir, "orphan.nfo")
            .await
            .public_metadata
            .is_empty()
    );

    // Orphan `ComicInfo.xml` and `info.txt` in a directory without media stay primary.
    let docs_dir = dir.path().join("docs_only");
    fs::create_dir(&docs_dir).unwrap();
    fs::write(docs_dir.join("notes.txt"), b"plain text").unwrap();
    fs::write(docs_dir.join("info.txt"), b"not a gallery").unwrap();
    fs::write(docs_dir.join("ComicInfo.xml"), b"<ComicInfo/>").unwrap();
    assert!(
        named(&provider, &docs_dir, "info.txt")
            .await
            .public_metadata
            .is_empty()
    );
    assert!(
        named(&provider, &docs_dir, "ComicInfo.xml")
            .await
            .public_metadata
            .is_empty()
    );

    // Uppercase `.JSON` companion alongside `.info.json` and media parses its own bytes
    // instead of falling through to sibling lookup (including on case-insensitive APFS).
    let upper_dir = dir.path().join("upper_json");
    fs::create_dir(&upper_dir).unwrap();
    fs::write(upper_dir.join("clip.mp4"), b"media").unwrap();
    let upper_json_bytes = br#"{"__type":"com.charliemonroe.Downie.4.metadata","title":"Upper JSON","url":"https://example.test/upper"}"#;
    let info_json_bytes =
        br#"{"extractor":"Generic","title":"Info JSON","webpage_url":"https://example.test/info"}"#;
    fs::write(upper_dir.join("clip.JSON"), upper_json_bytes).unwrap();
    fs::write(upper_dir.join("clip.info.json"), info_json_bytes).unwrap();
    let upper_target = named(&provider, &upper_dir, "clip.JSON").await;
    assert_eq!(
        metadata(&upper_target).sidecar.unwrap().status,
        SidecarStatus::Parsed
    );
    let upper_pub: serde_json::Value =
        serde_json::from_slice(&upper_target.public_metadata).unwrap();
    assert_eq!(upper_pub["companion"], "metadata");
    let upper_obs: LocalObservation =
        serde_json::from_value(upper_pub["local_observation"].clone()).unwrap();
    assert_eq!(upper_obs.sidecar_format.as_deref(), Some("json_sidecar"));
    assert_eq!(
        upper_obs.sidecar_blake3.as_deref(),
        Some(blake3::hash(upper_json_bytes).to_hex().as_str())
    );
    assert_eq!(upper_obs.title.as_deref(), Some("Upper JSON"));
    assert_eq!(upper_obs.source_urls, ["https://example.test/upper"]);

    let companion_info = named(&provider, &upper_dir, "clip.info.json").await;
    let companion_info_pub: serde_json::Value =
        serde_json::from_slice(&companion_info.public_metadata).unwrap();
    assert_eq!(companion_info_pub["companion"], "metadata");
    assert_eq!(
        companion_info_pub["local_observation"]["sidecar_format"],
        "info_json"
    );
    assert_eq!(
        companion_info_pub["local_observation"]["sidecar_blake3"],
        blake3::hash(info_json_bytes).to_hex().as_str()
    );

    // Sidecar descriptions containing embedded local paths or signed URLs are redacted from
    // `local_observation` while safe fields remain intact.
    let redact_dir = dir.path().join("redact_sidecar");
    fs::create_dir(&redact_dir).unwrap();
    fs::write(redact_dir.join("leak.mp4"), b"media").unwrap();
    let leak_path_sidecar = br#"{"extractor":"Generic","title":"Safe Title","description":"Saved in /Users/alice/Downloads/leak.mp4","webpage_url":"https://example.test/safe?id=1&%74%6f%6b%65%6e=drop"}"#;
    fs::write(redact_dir.join("leak.info.json"), leak_path_sidecar).unwrap();
    let leak_media = named(&provider, &redact_dir, "leak.mp4").await;
    let leak_obs: LocalObservation = serde_json::from_value(
        serde_json::from_slice::<serde_json::Value>(&leak_media.public_metadata).unwrap()
            ["local_observation"]
            .clone(),
    )
    .unwrap();
    assert_eq!(leak_obs.title.as_deref(), Some("Safe Title"));
    assert_eq!(leak_obs.description, None);
    assert_eq!(leak_obs.source_urls, ["https://example.test/safe?id=1"]);

    fs::write(redact_dir.join("signed.mp4"), b"media").unwrap();
    let leak_url_sidecar = br#"{"extractor":"Generic","title":"Signed Desc","description":"Mirror: https://user:secret@example.test/dl?token=abc","webpage_url":"https://example.test/ok"}"#;
    fs::write(redact_dir.join("signed.info.json"), leak_url_sidecar).unwrap();
    let signed_media = named(&provider, &redact_dir, "signed.mp4").await;
    let signed_obs: LocalObservation = serde_json::from_value(
        serde_json::from_slice::<serde_json::Value>(&signed_media.public_metadata).unwrap()
            ["local_observation"]
            .clone(),
    )
    .unwrap();
    assert_eq!(signed_obs.title.as_deref(), Some("Signed Desc"));
    assert_eq!(signed_obs.description, None);
    assert_eq!(signed_obs.source_urls, ["https://example.test/ok"]);

    provider.close().await.unwrap();
}

#[tokio::test]
async fn generic_sidecar_symlinks_are_refused_without_following_outside_root() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(
        outside.path().join("secret.nfo"),
        b"<movie><title>Secret</title></movie>",
    )
    .unwrap();
    fs::write(outside.path().join("secret.xml"), b"<ComicInfo/>").unwrap();
    fs::write(outside.path().join("outside.mp4"), b"outside-media").unwrap();

    fs::write(dir.path().join("movie.mp4"), b"inside-media").unwrap();
    symlink(
        outside.path().join("secret.nfo"),
        dir.path().join("movie.nfo"),
    )
    .unwrap();
    symlink(
        outside.path().join("secret.xml"),
        dir.path().join("ComicInfo.xml"),
    )
    .unwrap();
    symlink(
        outside.path().join("outside.mp4"),
        dir.path().join("linked.mp4"),
    )
    .unwrap();
    fs::write(dir.path().join("linked.nfo"), b"<movie/>").unwrap();

    let provider = LocalImport::new().unwrap();
    for symlink_name in ["movie.nfo", "ComicInfo.xml", "linked.mp4"] {
        let target = named(&provider, dir.path(), symlink_name).await;
        assert_eq!(metadata(&target).issue, Some(SourceIssue::Unreadable));
        assert!(target.version.is_empty());
        assert!(target.public_metadata.is_empty());
    }
    // `movie.mp4` must never follow the symlinked `movie.nfo` or `ComicInfo.xml`.
    let movie = named(&provider, dir.path(), "movie.mp4").await;
    assert!(movie.public_metadata.is_empty());
    // `linked.nfo` has only a symlinked media sibling, so it must NOT become a companion.
    let linked_nfo = named(&provider, dir.path(), "linked.nfo").await;
    assert!(linked_nfo.public_metadata.is_empty());

    provider.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_allowlisted_xattrs_emit_sanitized_local_observation_without_leaking_secrets() {
    use rustix::fs::{XattrFlags, fsetxattr};

    let dir = tempfile::tempdir().unwrap();
    let media_path = dir.path().join("downloaded.mp4");
    fs::write(&media_path, b"media-content").unwrap();
    let subdir = dir.path().join("sub");
    fs::create_dir(&subdir).unwrap();

    // Real Apple binary plist (`bplist00`) for `kMDItemWhereFroms` with userinfo and signed tokens.
    let where_froms_hex = "62706c6973743030a201025f103a68747470733a2f2f757365723a70617373406578616d706c652e746573742f6d656469613f69643d3126746f6b656e3d64726f70267369673d785f102f68747470733a2f2f6578616d706c652e746573742f7265663f5f5f63665f63686c5f746b3d61626326706167653d32080b48000000000000010100000000000000030000000000000000000000000000007a";
    let where_froms_bytes: Vec<u8> = where_froms_hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let quarantine_uuid = "99999999-AAAA-BBBB-CCCC-DDDDDDDDDDDD";
    let quarantine = format!("0083;65a1b2c3;Safari;{quarantine_uuid}");
    let authors_xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><array><string>Creator One</string></array></plist>"#;
    let desc_xml = br#"<plist version="1.0"><string>Captured description</string></plist>"#;
    let title_xml = br#"<plist version="1.0"><string>Captured Title</string></plist>"#;
    let width_xml = br#"<plist version="1.0"><integer>1920</integer></plist>"#;
    let height_xml = br#"<plist version="1.0"><integer>1080</integer></plist>"#;

    let file = File::options()
        .read(true)
        .write(true)
        .open(&media_path)
        .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemWhereFroms",
        &where_froms_bytes,
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.quarantine",
        quarantine.as_bytes(),
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemAuthors",
        authors_xml,
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemDescription",
        desc_xml,
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemTitle",
        title_xml,
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemPixelWidth",
        width_xml,
        XattrFlags::empty(),
    )
    .unwrap();
    fsetxattr(
        &file,
        "com.apple.metadata:kMDItemPixelHeight",
        height_xml,
        XattrFlags::empty(),
    )
    .unwrap();
    // Non-allowlisted xattr must never be read or emitted.
    fsetxattr(
        &file,
        "com.example.private_blob",
        b"TOP_SECRET_RAW_BLOB",
        XattrFlags::empty(),
    )
    .unwrap();
    drop(file);

    // Attach xattr to a directory as well: directories MUST NEVER emit `public_metadata`
    // (otherwise `weft-ingest` would misclassify them as projectable pure-work directories).
    let dir_fd = File::open(&subdir).unwrap();
    fsetxattr(
        &dir_fd,
        "com.apple.metadata:kMDItemWhereFroms",
        &where_froms_bytes,
        XattrFlags::empty(),
    )
    .unwrap();
    drop(dir_fd);

    let provider = LocalImport::new().unwrap();
    let media_target = named(&provider, dir.path(), "downloaded.mp4").await;
    assert!(media_target.public_metadata.len() <= MAX_PUBLIC_OBSERVATION_BYTES);
    let raw_json = std::str::from_utf8(&media_target.public_metadata).unwrap();
    assert!(!raw_json.contains("user:pass"));
    assert!(!raw_json.contains("token=drop"));
    assert!(!raw_json.contains("__cf_chl_tk"));
    assert!(!raw_json.contains(quarantine_uuid));
    assert!(!raw_json.contains("0083"));
    assert!(!raw_json.contains("TOP_SECRET_RAW_BLOB"));

    let parsed: serde_json::Value = serde_json::from_str(raw_json).unwrap();
    assert!(parsed.get("companion").is_none());
    let obs: LocalObservation =
        serde_json::from_value(parsed["local_observation"].clone()).unwrap();
    assert_eq!(obs.schema_version, LOCAL_OBSERVATION_SCHEMA_VERSION);
    assert_eq!(
        obs.media_revision.as_deref(),
        Some(media_target.version.as_str())
    );
    assert_eq!(
        obs.source_urls,
        vec![
            "https://example.test/media?id=1",
            "https://example.test/ref?page=2",
        ]
    );
    assert_eq!(obs.download_client.as_deref(), Some("Safari"));
    assert_eq!(obs.downloaded_ms, Some(0x65a1_b2c3_i64 * 1000));
    assert_eq!(obs.title.as_deref(), Some("Captured Title"));
    assert_eq!(obs.description.as_deref(), Some("Captured description"));
    assert_eq!(obs.authors, vec!["Creator One"]);
    assert_eq!(obs.width, Some(1920));
    assert_eq!(obs.height, Some(1080));

    // Listing and single-target `describe_only` produce identical `public_metadata`.
    assert_eq!(
        resolve(&provider, dir.path(), &media_target.id)
            .await
            .public_metadata,
        media_target.public_metadata
    );

    // Single-file root selection also emits xattr `local_observation` (no sibling access needed).
    let single_file = resolve(&provider, &media_path, "").await;
    assert_eq!(single_file.public_metadata, media_target.public_metadata);

    // Directories NEVER emit `public_metadata` even when xattrs are set on them.
    let sub_target = named(&provider, dir.path(), "sub").await;
    assert!(sub_target.directory);
    assert!(sub_target.public_metadata.is_empty());

    // Pairing a sidecar with the same xattr-bearing media file merges both cleanly:
    // sidecar supplies title/sidecar_format/sidecar_blake3 and first source_url, while xattrs
    // add WhereFroms URLs, quarantine download_client/downloaded_ms, description, and dimensions.
    let sidecar_bytes = br#"{"extractor":"Generic","title":"Sidecar Title","webpage_url":"https://example.test/sidecar?token=drop&id=7"}"#;
    fs::write(dir.path().join("downloaded.info.json"), sidecar_bytes).unwrap();
    let merged = named(&provider, dir.path(), "downloaded.mp4").await;
    assert!(merged.public_metadata.len() <= MAX_PUBLIC_OBSERVATION_BYTES);
    let merged_pub: serde_json::Value = serde_json::from_slice(&merged.public_metadata).unwrap();
    let merged_obs: LocalObservation =
        serde_json::from_value(merged_pub["local_observation"].clone()).unwrap();
    assert_eq!(merged_obs.sidecar_format.as_deref(), Some("info_json"));
    assert_eq!(
        merged_obs.sidecar_blake3.as_deref(),
        Some(blake3::hash(sidecar_bytes).to_hex().as_str())
    );
    assert_eq!(merged_obs.title.as_deref(), Some("Sidecar Title"));
    assert_eq!(
        merged_obs.description.as_deref(),
        Some("Captured description")
    );
    assert_eq!(merged_obs.download_client.as_deref(), Some("Safari"));
    assert_eq!(merged_obs.downloaded_ms, Some(0x65a1_b2c3_i64 * 1000));
    assert_eq!(merged_obs.width, Some(1920));
    assert_eq!(merged_obs.height, Some(1080));
    assert_eq!(
        merged_obs.source_urls,
        vec![
            "https://example.test/sidecar?id=7",
            "https://example.test/media?id=1",
            "https://example.test/ref?page=2",
        ]
    );

    provider.close().await.unwrap();
}
