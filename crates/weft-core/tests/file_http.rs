#![cfg(not(target_arch = "wasm32"))]

use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body::Body;
use http_body_util::{BodyExt, Empty};
use std::{
    fs,
    io::{Seek, SeekFrom, Write},
    time::Duration,
};
use tempfile::TempDir;
use weft_core::{
    file_http::{
        FileHttp, FileHttpBody, MAX_HTTP_READERS, MAX_READ_TICKETS, MAX_READ_TTL, ReadTicket,
        connect_body,
    },
    files::{CHUNK_SIZE, FileError, FileStore, Manifest},
};

fn fixture(size: usize) -> (TempDir, FileStore, Manifest, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let bytes: Vec<_> = (0..size)
        .map(|n| ((n * 13 + n / 251) % 256) as u8)
        .collect();
    fs::write(dir.path().join("source"), &bytes).unwrap();
    let store = FileStore::open(dir.path().join("store")).unwrap();
    let manifest = store.import_file(dir.path().join("source")).unwrap();
    (dir, store, manifest, bytes)
}

async fn ticket(http: &FileHttp, hash: &str) -> ReadTicket {
    http.issue_read(hash, Duration::from_secs(60))
        .await
        .unwrap()
}

async fn request(
    http: &FileHttp,
    path: &str,
    method: Method,
    headers: &[(&str, &str)],
) -> http::Response<FileHttpBody> {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    http.handle(request.body(Empty::<Bytes>::new()).unwrap())
        .await
}

async fn contents(response: http::Response<FileHttpBody>) -> Bytes {
    response.into_body().collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn get_head_and_connect_body_composition() {
    let (_dir, store, manifest, bytes) = fixture(CHUNK_SIZE * 2 + 9);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    assert_eq!(ticket.hash, manifest.hash);
    assert_eq!(ticket.size, manifest.size);
    assert_eq!(ticket.etag, format!("\"{}\"", manifest.hash));
    assert!(ticket.expires_unix_ms > 0);
    let response = request(&http, &ticket.path, Method::GET, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::ETAG], ticket.etag);
    assert_eq!(response.headers()[header::ACCEPT_RANGES], "bytes");
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        bytes.len().to_string()
    );
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    assert_eq!(contents(response).await.as_ref(), bytes);
    for range in ["bytes=2-3", "bytes=99999999-", "bytes=broken"] {
        let response = request(&http, &ticket.path, Method::HEAD, &[("range", range)]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            bytes.len().to_string()
        );
        assert!(!response.headers().contains_key(header::CONTENT_RANGE));
        assert!(contents(response).await.is_empty());
    }
    let body = connect_body(connectrpc::ConnectRpcBody::Full(http_body_util::Full::new(
        Bytes::from_static(b"rpc"),
    )));
    assert_eq!(body.collect().await.unwrap().to_bytes(), "rpc");
}

#[tokio::test]
async fn single_ranges_suffix_open_clamped_and_overflow() {
    let (_dir, store, manifest, bytes) = fixture(CHUNK_SIZE + 9);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    let size = bytes.len();
    let crossing = format!("bytes={}-{}", CHUNK_SIZE - 2, CHUNK_SIZE + 4);
    for (range, start, end) in [
        ("bytes=0-0", 0, 1),
        (crossing.as_str(), CHUNK_SIZE - 2, CHUNK_SIZE + 5),
        ("bytes=5-", 5, size),
        ("bytes=-5", size - 5, size),
        ("bytes=-999999999999999999999999999999", 0, size),
        ("bytes=3-999999999999999999999999999999", 3, size),
        ("Bytes=1-2", 1, 3),
    ] {
        let response = request(&http, &ticket.path, Method::GET, &[("range", range)]).await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT, "{range}");
        assert_eq!(
            response.headers()[header::CONTENT_RANGE],
            format!("bytes {start}-{}/{size}", end - 1)
        );
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            (end - start).to_string()
        );
        assert_eq!(
            contents(response).await.as_ref(),
            &bytes[start..end],
            "{range}"
        );
    }
    let past_end = format!("bytes={size}-");
    for range in [
        past_end.as_str(),
        "bytes=-0",
        "bytes=9223372036854775807-",
        "bytes=18446744073709551615-",
        "bytes=999999999999999999999999999999-",
    ] {
        let response = request(&http, &ticket.path, Method::GET, &[("range", range)]).await;
        assert_eq!(
            response.status(),
            StatusCode::RANGE_NOT_SATISFIABLE,
            "{range}"
        );
        assert_eq!(
            response.headers()[header::CONTENT_RANGE],
            format!("bytes */{size}")
        );
        assert!(contents(response).await.is_empty());
    }
    for range in [
        "bytes=",
        "bytes=-",
        "bytes=7-3",
        "bytes=+1-2",
        "bytes=1-2-3",
        "bytes=a-b",
    ] {
        assert_eq!(
            request(&http, &ticket.path, Method::GET, &[("range", range)])
                .await
                .status(),
            StatusCode::BAD_REQUEST,
            "{range}"
        );
    }
    // Multipart is intentionally unsupported; ignore duplicate Range headers, multiple ranges, and unknown units and return a full 200 response.
    for headers in [
        vec![("range", "bytes=0-1,4-5")],
        vec![("range", "items=1-2")],
        vec![("range", "bytes=0-1"), ("range", "bytes=4-5")],
    ] {
        let response = request(&http, &ticket.path, Method::GET, &headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(header::CONTENT_RANGE));
        assert_eq!(contents(response).await.as_ref(), bytes);
    }
}

#[tokio::test]
async fn ten_byte_range_boundaries_and_invalid_header_values() {
    let (_dir, store, manifest, _) = fixture(10);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    // Literal expectations keep the contract independent of the range parser.
    for (range, content_range, content_length, body) in [
        ("bytes=9-", "bytes 9-9/10", "1", &[117][..]),
        (
            "bytes=0-9",
            "bytes 0-9/10",
            "10",
            &[0, 13, 26, 39, 52, 65, 78, 91, 104, 117][..],
        ),
        (
            "bytes=-10",
            "bytes 0-9/10",
            "10",
            &[0, 13, 26, 39, 52, 65, 78, 91, 104, 117][..],
        ),
    ] {
        let response = request(&http, &ticket.path, Method::GET, &[("range", range)]).await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT, "{range}");
        assert_eq!(
            response.headers()[header::CONTENT_RANGE],
            content_range,
            "{range}"
        );
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            content_length,
            "{range}"
        );
        assert_eq!(contents(response).await.as_ref(), body, "{range}");
    }
    let non_text = http::HeaderValue::from_bytes(b"bytes=0-\xff").unwrap();
    assert!(non_text.to_str().is_err());
    for range in [http::HeaderValue::from_static("bytes0-9"), non_text] {
        let request = Request::builder()
            .method(Method::GET)
            .uri(&ticket.path)
            .header(header::RANGE, range)
            .body(Empty::<Bytes>::new())
            .unwrap();
        let response = http.handle(request).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.headers().contains_key(header::CONTENT_RANGE));
        assert!(contents(response).await.is_empty());
    }
}

#[tokio::test]
async fn empty_file_and_conditions_before_range() {
    let (_dir, store, manifest, _) = fixture(0);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    let response = request(&http, &ticket.path, Method::GET, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_LENGTH], "0");
    assert!(contents(response).await.is_empty());
    for range in ["bytes=0-", "bytes=0-0", "bytes=-1"] {
        let response = request(&http, &ticket.path, Method::GET, &[("range", range)]).await;
        assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes */0");
    }
    for method in [Method::GET, Method::HEAD] {
        let response = request(
            &http,
            &ticket.path,
            method,
            &[("if-none-match", "*"), ("range", "bytes=0-")],
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert!(!response.headers().contains_key(header::CONTENT_LENGTH));
        assert!(contents(response).await.is_empty());
    }
}

#[tokio::test]
async fn etag_strong_weak_lists_if_range_and_preconditions() {
    let (_dir, store, manifest, bytes) = fixture(40);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    for tag in [
        ticket.etag.clone(),
        format!("W/{}", ticket.etag),
        format!("\"other,tag\", W/{}", ticket.etag),
        "*".into(),
    ] {
        for method in [Method::GET, Method::HEAD] {
            let response = request(
                &http,
                &ticket.path,
                method,
                &[("if-none-match", &tag), ("range", "bytes=999-")],
            )
            .await;
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED, "{tag}");
            assert_eq!(response.headers()[header::ETAG], ticket.etag);
            assert!(!response.headers().contains_key(header::CONTENT_RANGE));
            assert!(contents(response).await.is_empty());
        }
    }
    let response = request(
        &http,
        &ticket.path,
        Method::GET,
        &[
            ("if-none-match", "\"different\""),
            ("range", "bytes=2-4"),
            ("if-range", &ticket.etag),
        ],
    )
    .await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(contents(response).await.as_ref(), &bytes[2..5]);
    for tag in [
        "\"different\"".into(),
        format!("W/{}", ticket.etag),
        "Wed, 16 Sep 2026 00:00:00 GMT".into(),
    ] {
        let response = request(
            &http,
            &ticket.path,
            Method::GET,
            &[("range", "bytes=999-"), ("if-range", &tag)],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(contents(response).await.as_ref(), bytes);
    }
    let response = request(
        &http,
        &ticket.path,
        Method::GET,
        &[
            ("if-match", "\"wrong\""),
            ("if-none-match", "*"),
            ("range", "bytes=2-3"),
        ],
    )
    .await;
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert!(contents(response).await.is_empty());
    let weak = format!("W/{}", ticket.etag);
    assert_eq!(
        request(&http, &ticket.path, Method::HEAD, &[("if-match", &weak)])
            .await
            .status(),
        StatusCode::PRECONDITION_FAILED
    );
    for tag in [&ticket.etag[..], "*"] {
        assert_eq!(
            request(&http, &ticket.path, Method::HEAD, &[("if-match", tag)])
                .await
                .status(),
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn capability_binding_expiry_restart_paths_and_methods() {
    let (_dir, store, manifest, _) = fixture(7);
    let http = FileHttp::new(store.clone());
    assert!(
        http.issue_read("../source", Duration::from_secs(1))
            .await
            .is_err()
    );
    assert!(
        http.issue_read(&manifest.hash, Duration::ZERO)
            .await
            .is_err()
    );
    assert!(
        http.issue_read(&manifest.hash, MAX_READ_TTL + Duration::from_secs(1))
            .await
            .is_err()
    );
    let ticket = ticket(&http, &manifest.hash).await;
    let other_hash = blake3::hash(b"different").to_hex().to_string();
    for path in [
        format!("/weft/files/{}", manifest.hash),
        format!("/weft/files/{}?cap={}", manifest.hash, "0".repeat(64)),
        ticket.path.replace(&manifest.hash, &other_hash),
        format!("{}&cap=other", ticket.path),
        format!("{}&extra=1", ticket.path),
    ] {
        let response = request(&http, &path, Method::GET, &[("if-none-match", "*")]).await;
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "bad capability must precede conditions"
        );
        assert!(!response.headers().contains_key(header::ETAG));
    }
    for hash in ["..", "%2e%2e%2fsource", "../source", "UPPER", "abc/def"] {
        let path = ticket.path.replace(&manifest.hash, hash);
        assert_eq!(
            request(&http, &path, Method::GET, &[]).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    for method in [Method::POST, Method::PUT, Method::DELETE] {
        let response = request(&http, &ticket.path, method, &[]).await;
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(response.headers()[header::ALLOW], "GET, HEAD");
    }
    let restarted = FileHttp::new(store);
    assert_eq!(
        request(&restarted, &ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(&http.clone(), &ticket.path, Method::HEAD, &[])
            .await
            .status(),
        StatusCode::OK
    );
    let short = http
        .issue_read(&manifest.hash, Duration::from_millis(10))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(
        request(&http, &short.path, Method::GET, &[("if-none-match", "*")])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn two_readers_above_eight_mib_and_slow_consumer_have_bounded_frames() {
    let (_dir, store, manifest, _) = fixture(9 * 1024 * 1024 + 17);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    let (slow, fast) = tokio::join!(
        request(&http, &ticket.path, Method::GET, &[]),
        request(&http, &ticket.path, Method::GET, &[])
    );
    let mut slow = slow.into_body();
    let mut fast = fast.into_body();
    assert_eq!(slow.size_hint().exact(), Some(manifest.size));
    let first = slow.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(first.len(), CHUNK_SIZE);
    let mut digest = blake3::Hasher::new();
    let mut count = 0;
    while let Some(frame) = fast.frame().await {
        let bytes = frame.unwrap().into_data().unwrap();
        assert!(bytes.len() <= CHUNK_SIZE);
        count += bytes.len();
        digest.update(&bytes);
    }
    assert_eq!(count as u64, manifest.size);
    assert_eq!(digest.finalize().to_hex().as_str(), manifest.hash);
    // slow need not be polled while fast finishes; resuming slow returns its own second chunk.
    assert_eq!(
        slow.size_hint().exact(),
        Some(manifest.size - CHUNK_SIZE as u64)
    );
    let next = slow.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(next.len(), CHUNK_SIZE);
    drop(slow); // Dropping the body releases the handle without draining the entire file.
}

#[tokio::test]
async fn no_prefetch_and_each_delivered_chunk_is_verified() {
    let (dir, store, manifest, _) = fixture(CHUNK_SIZE * 3);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    let mut body = request(&http, &ticket.path, Method::GET, &[])
        .await
        .into_body();
    body.frame().await.unwrap().unwrap();
    // Stop polling after the first frame and modify the next chunk; the next read must access disk and report a hash error.
    let path = dir
        .path()
        .join("store")
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(CHUNK_SIZE as u64)).unwrap();
    file.write_all(b"corrupt").unwrap();
    file.sync_all().unwrap();
    assert!(matches!(
        body.frame().await.unwrap(),
        Err(FileError::Integrity(_))
    ));
    assert!(body.frame().await.is_none());
    let response = request(&http, &ticket.path, Method::GET, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    assert_eq!(
        body.frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .len(),
        CHUNK_SIZE
    );
    assert!(matches!(
        body.frame().await.unwrap(),
        Err(FileError::Integrity(_))
    ));
    assert!(body.frame().await.is_none());
}

#[tokio::test]
async fn tail_seek_ignores_unrelated_damage_but_checks_entire_delivered_blocks() {
    let (dir, store, manifest, bytes) = fixture(9 * 1024 * 1024 + 17);
    let path = dir
        .path()
        .join("store")
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    // The bad byte is outside the tiny requested slice, inside its first complete block.
    file.seek(SeekFrom::Start(CHUNK_SIZE as u64 + 101)).unwrap();
    file.write_all(&[bytes[CHUNK_SIZE + 101] ^ 1]).unwrap();
    file.sync_all().unwrap();
    let http = FileHttp::new(store);
    // Issuing a capability and evaluating metadata conditions do not scan file contents.
    let ticket = ticket(&http, &manifest.hash).await;
    let head = request(&http, &ticket.path, Method::HEAD, &[]).await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers()[header::CONTENT_LENGTH],
        manifest.size.to_string()
    );
    assert!(contents(head).await.is_empty());
    let unchanged = request(
        &http,
        &ticket.path,
        Method::GET,
        &[("if-none-match", &ticket.etag)],
    )
    .await;
    assert_eq!(unchanged.status(), StatusCode::NOT_MODIFIED);
    assert!(contents(unchanged).await.is_empty());

    let tail = request(&http, &ticket.path, Method::GET, &[("range", "bytes=-17")]).await;
    assert_eq!(tail.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        tail.headers()[header::CONTENT_RANGE],
        format!(
            "bytes {}-{}/{}",
            manifest.size - 17,
            manifest.size - 1,
            manifest.size
        )
    );
    assert_eq!(contents(tail).await.as_ref(), &bytes[bytes.len() - 17..]);
    let healthy = request(&http, &ticket.path, Method::GET, &[("range", "bytes=0-6")]).await;
    assert_eq!(healthy.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(contents(healthy).await.as_ref(), &bytes[..7]);

    let damaged_range = format!("bytes={}-{}", CHUNK_SIZE, CHUNK_SIZE + 1);
    let damaged = request(
        &http,
        &ticket.path,
        Method::GET,
        &[("range", &damaged_range)],
    )
    .await;
    assert_eq!(damaged.status(), StatusCode::PARTIAL_CONTENT);
    let mut body = damaged.into_body();
    assert!(matches!(
        body.frame().await.unwrap(),
        Err(FileError::Integrity(_))
    ));
    assert!(body.frame().await.is_none());

    let crossing = format!("bytes={}-{}", CHUNK_SIZE - 2, CHUNK_SIZE + 2);
    let response = request(&http, &ticket.path, Method::GET, &[("range", &crossing)]).await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let mut body = response.into_body();
    let mut delivered = Vec::new();
    let mut failed = false;
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(frame) => delivered.extend_from_slice(&frame.into_data().unwrap()),
            Err(FileError::Integrity(_)) => {
                failed = true;
                break;
            }
            Err(error) => panic!("unexpected read failure: {error}"),
        }
    }
    assert!(failed);
    assert!(
        delivered.len() <= 2,
        "no byte from the damaged block may be delivered"
    );
    assert_eq!(
        delivered,
        &bytes[CHUNK_SIZE - 2..CHUNK_SIZE - 2 + delivered.len()]
    );
    assert!(body.frame().await.is_none());
}

#[tokio::test]
async fn reader_slots_release_on_drop_and_do_not_queue_unbounded_work() {
    let (_dir, store, manifest, _) = fixture(CHUNK_SIZE + 1);
    let http = FileHttp::new(store.clone());
    let ticket = ticket(&http, &manifest.hash).await;
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    let mut responses = Vec::new();
    for _ in 0..MAX_HTTP_READERS {
        let response = request(&http, &ticket.path, Method::GET, &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        responses.push(response);
    }
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), MAX_HTTP_READERS);
    assert_eq!(
        request(&http, &ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(matches!(
        http.issue_read(&manifest.hash, Duration::from_secs(1))
            .await,
        Err(FileError::Busy)
    ));
    drop(responses.pop());
    assert_eq!(
        store.pin_count(&manifest.hash).unwrap(),
        MAX_HTTP_READERS - 1
    );
    assert_eq!(
        request(&http, &ticket.path, Method::HEAD, &[])
            .await
            .status(),
        StatusCode::OK
    );
    drop(responses);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    let mut body = request(&http, &ticket.path, Method::GET, &[])
        .await
        .into_body();
    body.frame().await.unwrap().unwrap();
    drop(body);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    assert_eq!(
        request(&http, &ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn http_pins_release_at_eof_error_head_and_conditional_response() {
    let (_dir, store, manifest, bytes) = fixture(CHUNK_SIZE + 19);
    let http = FileHttp::new(store.clone());
    let ticket = ticket(&http, &manifest.hash).await;
    let response = request(&http, &ticket.path, Method::GET, &[("range", "bytes=2-9")]).await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 1);
    // Keep the exhausted body alive: EOF itself must release its descriptor pin.
    let mut body = response.into_body();
    assert_eq!(
        body.frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .as_ref(),
        &bytes[2..10]
    );
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    assert!(body.frame().await.is_none());

    let head = request(&http, &ticket.path, Method::HEAD, &[]).await;
    assert_eq!(head.status(), StatusCode::OK);
    let conditional = request(
        &http,
        &ticket.path,
        Method::GET,
        &[("if-none-match", &ticket.etag)],
    )
    .await;
    assert_eq!(conditional.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);

    let object = store.ready_path(&manifest.hash).unwrap();
    let mut file = fs::OpenOptions::new().write(true).open(object).unwrap();
    file.write_all(&[bytes[0] ^ 1]).unwrap();
    file.sync_all().unwrap();
    let mut body = request(&http, &ticket.path, Method::GET, &[])
        .await
        .into_body();
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 1);
    assert!(matches!(
        body.frame().await.unwrap(),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
    assert!(body.frame().await.is_none());
}

#[tokio::test]
async fn ticket_registry_is_bounded_without_revoking_live_tickets() {
    let (_dir, store, manifest, _) = fixture(0);
    let http = FileHttp::new(store);
    let first = ticket(&http, &manifest.hash).await;
    for _ in 1..MAX_READ_TICKETS {
        let _ = ticket(&http, &manifest.hash).await;
    }
    assert!(matches!(
        http.issue_read(&manifest.hash, Duration::from_secs(1))
            .await,
        Err(FileError::Busy)
    ));
    assert_eq!(
        request(&http, &first.path, Method::HEAD, &[])
            .await
            .status(),
        StatusCode::OK
    );
}

#[cfg(unix)]
#[tokio::test]
async fn response_pins_blob_and_manifest_handles_when_either_path_changes() {
    for extension in ["blob", "manifest"] {
        let (dir, store, manifest, bytes) = fixture(CHUNK_SIZE + 19);
        let http = FileHttp::new(store);
        let ticket = ticket(&http, &manifest.hash).await;
        let response = request(&http, &ticket.path, Method::GET, &[]).await;
        let path = dir
            .path()
            .join("store")
            .join(if extension == "blob" {
                "objects"
            } else {
                "manifests"
            })
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash);
        let mut changed = fs::read(&path).unwrap();
        if extension == "blob" {
            changed[0] ^= 1;
        } else {
            *changed.last_mut().unwrap() ^= 1;
        }
        fs::rename(&path, path.with_extension("old")).unwrap();
        fs::write(&path, changed).unwrap();
        assert_eq!(contents(response).await.as_ref(), bytes);
        let replacement = request(&http, &ticket.path, Method::GET, &[]).await;
        assert_eq!(replacement.status(), StatusCode::OK);
        let mut body = replacement.into_body();
        if extension == "manifest" {
            assert_eq!(
                body.frame()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_data()
                    .unwrap()
                    .as_ref(),
                &bytes[..CHUNK_SIZE]
            );
        }
        assert!(matches!(
            body.frame().await.unwrap(),
            Err(FileError::Integrity(_))
        ));
        assert!(body.frame().await.is_none());
    }
}

#[tokio::test]
async fn unavailable_and_symlink_blobs_cannot_be_issued_or_read() {
    let (dir, store, manifest, _) = fixture(21);
    let http = FileHttp::new(store);
    let ticket = ticket(&http, &manifest.hash).await;
    let path = dir
        .path()
        .join("store")
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    fs::remove_file(&path).unwrap();
    assert_eq!(
        request(&http, &ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert!(
        http.issue_read(&manifest.hash, Duration::from_secs(1))
            .await
            .is_err()
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path().join("source"), &path).unwrap();
        assert!(
            http.issue_read(&manifest.hash, Duration::from_secs(1))
                .await
                .is_err()
        );
        assert_eq!(
            request(&http, &ticket.path, Method::GET, &[])
                .await
                .status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}

fn rpc_request(method: &str, json: String) -> Request<http_body_util::Full<Bytes>> {
    Request::builder()
        .method(Method::POST)
        .uri(format!("/weft.files.v1.FileService/{method}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("connect-protocol-version", "1")
        .body(http_body_util::Full::new(Bytes::from(json)))
        .unwrap()
}

#[tokio::test]
async fn open_read_rpc_requires_http_mount_and_preserves_manifest_page_and_chunk() {
    use tower::ServiceExt;
    use weft_core::{files, proto::weft::files::v1 as wire};

    let (_dir, store, manifest, bytes) = fixture(41);
    let service = files::service(store);
    let response = service
        .clone()
        .oneshot(rpc_request(
            "Manifest",
            format!(r#"{{"hash":"{}"}}"#, manifest.hash),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let value: wire::FileManifest = buffa::serde_json::from_slice(&data).unwrap();
    assert_eq!(value.hash, manifest.hash);
    assert_eq!(value.size, manifest.size);

    let response = service
        .clone()
        .oneshot(rpc_request(
            "ManifestPage",
            format!(r#"{{"hash":"{}","start":"0"}}"#, manifest.hash),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let value: wire::FileManifestPage = buffa::serde_json::from_slice(&data).unwrap();
    assert_eq!(value.hash, manifest.hash);
    assert_eq!(value.start, 0);
    assert_eq!(value.chunk_hashes.len(), 1);
    assert_eq!(
        value.chunk_hashes[0].as_slice(),
        blake3::hash(&bytes).as_bytes()
    );

    let response = service
        .clone()
        .oneshot(rpc_request(
            "DownloadChunk",
            format!(r#"{{"hash":"{}","index":0}}"#, manifest.hash),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let value: wire::DownloadChunkResponse = buffa::serde_json::from_slice(&data).unwrap();
    assert_eq!(value.data.as_slice(), bytes);

    // A value above u32::MAX must not wrap to the valid page/chunk zero.
    for (method, field) in [("ManifestPage", "start"), ("DownloadChunk", "index")] {
        let response = service
            .clone()
            .oneshot(rpc_request(
                method,
                format!(r#"{{"hash":"{}","{field}":"4294967296"}}"#, manifest.hash),
            ))
            .await
            .unwrap();
        let data = response.into_body().collect().await.unwrap().to_bytes();
        let error: buffa::serde_json::Value = buffa::serde_json::from_slice(&data).unwrap();
        assert_eq!(error["code"], "invalid_argument");
    }

    let response = service
        .oneshot(rpc_request(
            "OpenRead",
            format!(r#"{{"hash":"{}","ttlSeconds":60}}"#, manifest.hash),
        ))
        .await
        .unwrap();
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let value: buffa::serde_json::Value = buffa::serde_json::from_slice(&data).unwrap();
    assert_eq!(value["code"], "unimplemented");
}

#[tokio::test]
async fn open_read_rpc_issues_into_shared_http_and_validates_arguments() {
    use tower::ServiceExt;
    use weft_core::{files, proto::weft::files::v1 as wire};

    let (_dir, store, manifest, bytes) = fixture(67);
    let http = FileHttp::new(store.clone());
    // This unit test calls service dispatch directly; it does not replace LAN authentication integration validation.
    let service = files::service_with_http(store, http.clone());
    let response = service
        .clone()
        .oneshot(rpc_request(
            "OpenRead",
            format!(r#"{{"hash":"{}","ttlSeconds":60}}"#, manifest.hash),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let ticket: wire::ReadTicket = buffa::serde_json::from_slice(&data).unwrap();
    assert_eq!(ticket.hash, manifest.hash);
    assert_eq!(ticket.size, manifest.size);
    assert_eq!(ticket.etag, format!("\"{}\"", manifest.hash));
    assert!(ticket.expires_unix_ms > 0);
    let response = request(&http, &ticket.path, Method::GET, &[("range", "bytes=4-8")]).await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(contents(response).await.as_ref(), &bytes[4..9]);

    for json in [
        format!(r#"{{"hash":"{}","ttlSeconds":0}}"#, manifest.hash),
        format!(r#"{{"hash":"{}","ttlSeconds":301}}"#, manifest.hash),
        r#"{"hash":"../source","ttlSeconds":60}"#.into(),
    ] {
        let response = service
            .clone()
            .oneshot(rpc_request("OpenRead", json))
            .await
            .unwrap();
        let data = response.into_body().collect().await.unwrap().to_bytes();
        let value: buffa::serde_json::Value = buffa::serde_json::from_slice(&data).unwrap();
        assert_eq!(value["code"], "invalid_argument");
    }
}
