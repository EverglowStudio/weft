#![cfg(not(target_arch = "wasm32"))]

use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Empty};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use weft_core::{
    CancellationToken,
    file_http::{FileHttp, FileHttpBody, MAX_READ_TTL},
    files::{CHUNK_SIZE, FileError, FileStore, FileWriterFence},
    lan::{AccessConfig, LanConfig, serve_lan_service_with_grace},
    peer::{PeerScope, PeerService, RouteError},
    rpc::{Handler, service},
    service::Owner,
};

fn snapshot_tree(root: &Path) -> BTreeSet<PathBuf> {
    fn walk(base: &Path, current: &Path, out: &mut BTreeSet<PathBuf>) {
        let Ok(entries) = fs::read_dir(current) else {
            return;
        };
        for entry in entries {
            let entry = entry.unwrap();
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().to_path_buf();
            // Ignore permanent lock files created on open/lock.
            if matches!(
                rel.to_str(),
                Some("writer.lock" | "use.lock" | "writer.epoch")
            ) {
                continue;
            }
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(rel);
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, root, &mut out);
    out
}

async fn http_request(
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

async fn response_bytes(response: http::Response<FileHttpBody>) -> Bytes {
    response.into_body().collect().await.unwrap().to_bytes()
}

fn forge_signed_token(key: &[u8; 32], hash: &str, expires_unix_ms: u64, nonce: [u8; 8]) -> String {
    let expires_be = expires_unix_ms.to_be_bytes();
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(b"weft.file_http.cap.v1");
    hasher.update(hash.as_bytes());
    hasher.update(&expires_be);
    hasher.update(&nonce);
    let digest = hasher.finalize();
    let mac = &digest.as_bytes()[..16];
    let mut raw = [0u8; 32];
    raw[..8].copy_from_slice(&expires_be);
    raw[8..16].copy_from_slice(&nonce);
    raw[16..32].copy_from_slice(mac);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in raw {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    out
}

#[test]
fn cas_readonly_and_monotonic_epoch_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let cas_root = dir.path().join("cas");
    let src_dir = dir.path().join("src");
    let stage_dir = dir.path().join("stage");
    fs::create_dir_all(&src_dir).unwrap();
    fs::create_dir_all(&stage_dir).unwrap();

    let src_a = src_dir.join("a.bin");
    let src_b = src_dir.join("b.bin");
    let src_c = src_dir.join("c.bin");
    fs::write(&src_a, b"alpha-payload").unwrap();
    fs::write(&src_b, b"beta-payload").unwrap();
    fs::write(&src_c, b"gamma-payload").unwrap();

    let host_a = FileStore::open(&cas_root).unwrap();
    let host_b = FileStore::open(&cas_root).unwrap();
    let ro = FileStore::open(&cas_root).unwrap();
    ro.set_writer_fence(FileWriterFence::ReadOnly);

    assert_eq!(host_a.writer_fence(), FileWriterFence::Unfenced);
    assert_eq!(host_a.read_writer_epoch().unwrap(), None);

    // Invalid epoch/holder arguments are rejected before writing writer.epoch.
    assert!(matches!(
        host_a.advance_writer_epoch(None, 0, "host-a"),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(
        host_a.advance_writer_epoch(None, 1, ""),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(
        host_a.advance_writer_epoch(Some(1), 2, "host-a"),
        Err(FileError::Fenced)
    ));

    // Host A advances to epoch 1 and writes initial blob + prepares an OwnedFile before fencing.
    host_a.advance_writer_epoch(None, 1, "host-a").unwrap();
    assert_eq!(
        host_a.writer_fence(),
        FileWriterFence::Active {
            epoch: 1,
            holder_id: "host-a".into(),
        }
    );
    assert_eq!(
        host_a.read_writer_epoch().unwrap(),
        Some((1, "host-a".into()))
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(cas_root.join("writer.epoch"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "writer.epoch must be 0600");
    }

    let manifest_a = host_a.import_file(&src_a).unwrap();

    // Pre-create and finish an OwnedFile on Host A while epoch=1 is active,
    // so we can verify sealing fails after Host B advances to epoch=2.
    let stop = CancellationToken::new();
    let pending_recovery = stage_dir.join("pending-from-a.part");
    let mut owned_writer = host_a.create_owned_file(&pending_recovery, 12).unwrap();
    owned_writer.write(b"owned-from-a", &stop).unwrap();
    let pending_owned = owned_writer.finish(&stop).unwrap();

    // Pre-create two live OwnedFileWriters on Host A at epoch=1 to prove both
    // `write()` and `finish()` fail closed once Host B installs epoch=2 (P1 #7).
    let in_flight_write_path = stage_dir.join("in-flight-write.part");
    let mut in_flight_write = host_a
        .create_owned_file(&in_flight_write_path, 16)
        .unwrap();
    in_flight_write.write(b"first-8!", &stop).unwrap();

    let in_flight_finish_path = stage_dir.join("in-flight-finish.part");
    let mut in_flight_finish = host_a
        .create_owned_file(&in_flight_finish_path, 8)
        .unwrap();
    in_flight_finish.write(b"complete", &stop).unwrap();

    // ReadOnly store can read published blobs but cannot perform any CAS mutation.
    assert_eq!(ro.manifest(&manifest_a.hash).unwrap(), manifest_a);
    let mut reader = ro.open_reader(&manifest_a.hash).unwrap();
    assert_eq!(
        reader.read_at(0, manifest_a.size).unwrap().as_ref(),
        b"alpha-payload"
    );
    drop(reader);

    let before_ro = snapshot_tree(&cas_root);
    assert!(matches!(ro.import_file(&src_b), Err(FileError::Fenced)));
    assert!(matches!(
        ro.create_owned_file(stage_dir.join("ro.part"), 4),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        ro.try_release_exact(&manifest_a),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        ro.try_recover_exact(&manifest_a, &stop),
        Err(FileError::Fenced)
    ));
    assert_eq!(snapshot_tree(&cas_root), before_ro);

    // Non-monotonic epoch or mismatched expected_prev is rejected.
    assert!(matches!(
        host_b.advance_writer_epoch(Some(99), 2, "host-b"),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        host_b.advance_writer_epoch(Some(1), 1, "host-b"),
        Err(FileError::Fenced)
    ));

    // Host B advances epoch 1 -> 2, fencing Host A!
    host_b.advance_writer_epoch(Some(1), 2, "host-b").unwrap();
    assert_eq!(
        host_b.read_writer_epoch().unwrap(),
        Some((2, "host-b".into()))
    );

    let before_stale = snapshot_tree(&cas_root);

    // Stale Host A's live OwnedFileWriters created at epoch=1 fail write() and finish() with Fenced!
    assert!(matches!(
        in_flight_write.write(b"second8!", &stop),
        Err(FileError::Fenced)
    ));
    assert_eq!(
        fs::read(&in_flight_write_path).unwrap(),
        b"first-8!",
        "fenced write() must not append bytes to scratch"
    );
    assert!(matches!(
        in_flight_finish.finish(&stop),
        Err(FileError::Fenced)
    ));
    drop(in_flight_write);

    // Reopening a fresh Unfenced FileStore once writer.epoch exists must fail closed on all mutations!
    let reopened_unfenced = FileStore::open(&cas_root).unwrap();
    assert_eq!(reopened_unfenced.writer_fence(), FileWriterFence::Unfenced);
    assert!(matches!(
        reopened_unfenced.import_file(&src_b),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        reopened_unfenced.seal_owned_file_cancellable(&src_b, &stop, |_, _| {}),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        reopened_unfenced.create_owned_file(stage_dir.join("unfenced.part"), 8),
        Err(FileError::Fenced)
    ));
    assert!(!stage_dir.join("unfenced.part").exists());
    assert!(matches!(
        reopened_unfenced.discard_owned_file(&pending_recovery),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        reopened_unfenced.try_release_exact(&manifest_a),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        reopened_unfenced.try_recover_exact(&manifest_a, &stop),
        Err(FileError::Fenced)
    ));
    // Reopened Unfenced FileStore can still read published blobs.
    assert_eq!(
        reopened_unfenced.manifest(&manifest_a.hash).unwrap(),
        manifest_a
    );

    // Stale Host A (still holding epoch=1) is rejected on EVERY CAS write path with zero CAS change.
    assert!(matches!(host_a.import_file(&src_b), Err(FileError::Fenced)));
    assert!(matches!(
        host_a.create_owned_file(stage_dir.join("stale.part"), 8),
        Err(FileError::Fenced)
    ));
    assert!(!stage_dir.join("stale.part").exists());
    assert!(matches!(
        host_a.seal_owned_stream_cancellable(pending_owned, &stop),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        host_a.try_release_exact(&manifest_a),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        host_a.try_recover_exact(&manifest_a, &stop),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        host_a.discard_owned_file(&pending_recovery),
        Err(FileError::Fenced)
    ));
    // With all live FileUse guards dropped, reopened Unfenced still fails closed through use.lock -> writer.lock.
    assert!(matches!(
        reopened_unfenced.try_release_exact(&manifest_a),
        Err(FileError::Fenced)
    ));
    assert!(matches!(
        reopened_unfenced.try_recover_exact(&manifest_a, &stop),
        Err(FileError::Fenced)
    ));

    // Pending owned blob was NOT published, and manifest_a was NOT removed.
    assert_eq!(host_b.manifest(&manifest_a.hash).unwrap(), manifest_a);
    assert_eq!(
        snapshot_tree(&cas_root),
        before_stale
            .into_iter()
            .filter(|p| !p.starts_with("staging"))
            .collect::<BTreeSet<_>>(),
        "stale Host A must leave published CAS objects and manifests untouched"
    );

    // Holder mismatch with matching epoch number is also fenced.
    host_a.set_writer_fence(FileWriterFence::Active {
        epoch: 2,
        holder_id: "impostor".into(),
    });
    assert!(matches!(host_a.import_file(&src_b), Err(FileError::Fenced)));

    // Active Host B (epoch=2) performs all writes cleanly.
    let manifest_b = host_b.import_file(&src_b).unwrap();
    let owned_b_path = stage_dir.join("owned-b.part");
    let mut writer_b = host_b.create_owned_file(&owned_b_path, 13).unwrap();
    writer_b.write(b"gamma-payload", &stop).unwrap();
    let owned_b = writer_b.finish(&stop).unwrap();
    let manifest_c = host_b.seal_owned_stream_cancellable(owned_b, &stop).unwrap();
    assert_eq!(manifest_c.size, 13);

    // Host B can release manifest_a cleanly.
    let mut guard = host_b.try_release_exact(&manifest_a).unwrap();
    guard.remove_exact().unwrap();
    drop(guard);
    assert!(matches!(
        host_b.manifest(&manifest_a.hash),
        Err(FileError::Io(ref err)) if err.kind() == std::io::ErrorKind::NotFound
    ));
    assert_eq!(host_b.manifest(&manifest_b.hash).unwrap(), manifest_b);
    assert_eq!(host_b.manifest(&manifest_c.hash).unwrap(), manifest_c);
}

#[tokio::test]
async fn signed_file_http_tickets_work_across_hosts_and_reject_tampering_or_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let bytes_a: Vec<u8> = (0..(CHUNK_SIZE * 2 + 37))
        .map(|i| ((i * 29 + i / 257) % 256) as u8)
        .collect();
    let bytes_b: Vec<u8> = b"second-blob-content".to_vec();
    let src_a = dir.path().join("blob-a");
    let src_b = dir.path().join("blob-b");
    fs::write(&src_a, &bytes_a).unwrap();
    fs::write(&src_b, &bytes_b).unwrap();

    let store_a = FileStore::open(dir.path().join("cas")).unwrap();
    let manifest_a = store_a.import_file(&src_a).unwrap();
    let manifest_b = store_a.import_file(&src_b).unwrap();

    let store_b = FileStore::open(dir.path().join("cas")).unwrap();
    let store_c = FileStore::open(dir.path().join("cas")).unwrap();

    // AccessConfig::with_files uses local in-memory tickets only and NEVER derives a
    // signing key from the client bearer token.
    let shared_token = "shared-library-token-0123456789abcdef";
    let local_a = AccessConfig::new(shared_token)
        .unwrap()
        .with_files(store_a.clone())
        .file_http()
        .unwrap();
    let local_b = AccessConfig::new(shared_token)
        .unwrap()
        .with_files(store_b.clone())
        .file_http()
        .unwrap();
    let local_ticket = local_a
        .issue_read(&manifest_a.hash, Duration::from_secs(60))
        .await
        .unwrap();
    // Same instance accepts its own in-memory ticket, but another instance does not.
    assert_eq!(
        http_request(&local_a, &local_ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        http_request(&local_b, &local_ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    // A client knowing the LAN bearer token cannot forge a capability accepted by with_files().
    let now_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let bearer_derived_key = blake3::derive_key("weft.file_http.cap.v1", shared_token.as_bytes());
    let bearer_forged = forge_signed_token(
        &bearer_derived_key,
        &manifest_a.hash,
        now_unix_ms + 60_000,
        [1u8; 8],
    );
    let bearer_forged_path = format!("/weft/files/{}?cap={bearer_forged}", manifest_a.hash);
    assert_eq!(
        http_request(&local_a, &bearer_forged_path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    // Server-only signing keys via AccessConfig::with_files_signing_key work across Host A & B
    // (same server key on A and B, different key on C).
    let server_key_ab = [0x9au8; 32];
    let server_key_c = [0x3cu8; 32];
    let http_a = AccessConfig::new(shared_token)
        .unwrap()
        .with_files_signing_key(store_a, server_key_ab)
        .file_http()
        .unwrap();
    let http_b = AccessConfig::new(shared_token)
        .unwrap()
        .with_files_signing_key(store_b, server_key_ab)
        .file_http()
        .unwrap();
    let http_c = AccessConfig::new(shared_token)
        .unwrap()
        .with_files_signing_key(store_c, server_key_c)
        .file_http()
        .unwrap();

    // Tokens signed with the bearer token are also rejected by with_files_signing_key().
    assert_eq!(
        http_request(&http_b, &bearer_forged_path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    // Ticket issued on Instance A has a 64-lowercase-hex capability token.
    let ticket = http_a
        .issue_read(&manifest_a.hash, Duration::from_secs(60))
        .await
        .unwrap();
    let cap = ticket.path.split("?cap=").nth(1).unwrap();
    assert_eq!(cap.len(), 64);
    assert!(cap.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

    // Instance B (separate FileHttp, empty local tickets map) serves full GET, HEAD,
    // and random Range reads across chunk boundaries.
    let full = http_request(&http_b, &ticket.path, Method::GET, &[]).await;
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(response_bytes(full).await.as_ref(), bytes_a.as_slice());

    let head = http_request(&http_b, &ticket.path, Method::HEAD, &[]).await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers()[header::CONTENT_LENGTH],
        bytes_a.len().to_string()
    );

    let cross_chunk = format!("bytes={}-{}", CHUNK_SIZE - 11, CHUNK_SIZE + 19);
    for (range, start, end) in [
        ("bytes=0-15", 0, 16),
        (cross_chunk.as_str(), CHUNK_SIZE - 11, CHUNK_SIZE + 20),
        ("bytes=-23", bytes_a.len() - 23, bytes_a.len()),
        ("bytes=100-", 100, bytes_a.len()),
    ] {
        let resp = http_request(&http_b, &ticket.path, Method::GET, &[("range", range)]).await;
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT, "range={range}");
        assert_eq!(
            response_bytes(resp).await.as_ref(),
            &bytes_a[start..end],
            "range={range}"
        );
    }

    // Tampered hash (using blob A's token against blob B's URL) is rejected.
    let wrong_hash_path = format!("/weft/files/{}?cap={cap}", manifest_b.hash);
    let resp = http_request(&http_b, &wrong_hash_path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Wrong signing key (Instance C) rejects the ticket.
    let resp = http_request(&http_c, &ticket.path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Tampered MAC character is rejected.
    let mut tampered = cap.as_bytes().to_vec();
    tampered[63] = if tampered[63] == b'0' { b'1' } else { b'0' };
    let tampered_cap = String::from_utf8(tampered).unwrap();
    let tampered_path = format!("/weft/files/{}?cap={tampered_cap}", manifest_a.hash);
    let resp = http_request(&http_b, &tampered_path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Deterministically expired signed ticket (expires_unix_ms = 1, valid MAC) is rejected without sleeping.
    let expired_cap = forge_signed_token(&server_key_ab, &manifest_a.hash, 1, [7u8; 8]);
    let expired_path = format!("/weft/files/{}?cap={expired_cap}", manifest_a.hash);
    let resp = http_request(&http_b, &expired_path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Over-TTL signed tickets (> now + MAX_READ_TTL, including far future) are rejected with 403!
    let max_ttl_ms = MAX_READ_TTL.as_millis() as u64;
    for over_ttl_ms in [
        now_unix_ms + max_ttl_ms + 60_000,
        4_102_444_800_000, // 2100-01-01T00:00:00Z
        u64::MAX,
    ] {
        let over_cap = forge_signed_token(&server_key_ab, &manifest_a.hash, over_ttl_ms, [9u8; 8]);
        let over_path = format!("/weft/files/{}?cap={over_cap}", manifest_a.hash);
        let resp = http_request(&http_b, &over_path, Method::GET, &[]).await;
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "over-TTL token ({over_ttl_ms}) must be rejected"
        );
    }

    // LanConfig::with_files_signing_key wires the same server-only key across instances.
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let lan_a = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), shared_token)
        .unwrap()
        .with_files_signing_key(FileStore::open(dir.path().join("cas")).unwrap(), server_key_ab)
        .file_http()
        .unwrap();
    let lan_b = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), shared_token)
        .unwrap()
        .with_files_signing_key(FileStore::open(dir.path().join("cas")).unwrap(), server_key_ab)
        .file_http()
        .unwrap();
    let lan_ticket = lan_a
        .issue_read(&manifest_b.hash, Duration::from_secs(30))
        .await
        .unwrap();
    let resp = http_request(&lan_b, &lan_ticket.path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(response_bytes(resp).await.as_ref(), bytes_b.as_slice());

    // Direct FileHttp::with_signing_key cross-instance check.
    let explicit_key = [0x42u8; 32];
    let store_d = FileStore::open(dir.path().join("cas")).unwrap();
    let store_e = FileStore::open(dir.path().join("cas")).unwrap();
    let explicit_a = FileHttp::with_signing_key(store_d, explicit_key);
    let explicit_b = FileHttp::with_signing_key(store_e, explicit_key);
    let explicit_ticket = explicit_a
        .issue_read(&manifest_b.hash, Duration::from_secs(30))
        .await
        .unwrap();
    let resp = http_request(&explicit_b, &explicit_ticket.path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(response_bytes(resp).await.as_ref(), bytes_b.as_slice());
}

#[tokio::test]
async fn peer_service_with_generation_and_graceful_servers() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("peer.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let scope = PeerScope {
        app_id: "rolling-app".into(),
        workspace_id: "ws-1".into(),
    };

    // Valid custom generation propagates to identity and Bonjour TXT record.
    let peer = PeerService::with_generation(owner.clone(), scope.clone(), "gen-epoch-2".into())
        .unwrap();
    assert_eq!(peer.identity().service_generation, "gen-epoch-2");
    let txt = peer.bonjour_txt();
    assert!(
        String::from_utf8_lossy(&txt).contains("generation=gen-epoch-2"),
        "bonjour TXT must include custom generation"
    );

    // Invalid generations (empty, whitespace, `=`) are rejected.
    assert!(matches!(
        PeerService::with_generation(owner.clone(), scope.clone(), String::new()),
        Err(RouteError::InvalidInput)
    ));
    assert!(matches!(
        PeerService::with_generation(owner.clone(), scope, "bad=gen".into()),
        Err(RouteError::InvalidInput)
    ));

    // Bounded graceful drain helpers start cleanly and exit immediately when stop is cancelled.
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let lan_cfg = LanConfig::from_pem(
        cert.cert.pem().as_bytes(),
        cert.signing_key.serialize_pem().as_bytes(),
        "graceful-test-token-1234567890abcdef",
    )
    .unwrap();
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lan_stop = CancellationToken::new();
    let lan_svc = service(Handler::Owner {
        owner: owner.clone(),
        allow_proxy: false,
    });
    let lan_task = tokio::spawn(serve_lan_service_with_grace(
        tcp,
        lan_svc,
        lan_stop.clone(),
        lan_cfg,
        Duration::from_millis(250),
    ));
    lan_stop.cancel();
    lan_task.await.unwrap().unwrap();

    #[cfg(unix)]
    {
        let sock_path = dir.path().join("grace.sock");
        let uds = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let uds_stop = CancellationToken::new();
        let uds_svc = service(Handler::Owner {
            owner: owner.clone(),
            allow_proxy: true,
        });
        let uds_task = tokio::spawn(weft_core::server::serve_unix_service_with_grace(
            uds,
            uds_svc,
            uds_stop.clone(),
            Duration::from_millis(250),
        ));
        uds_stop.cancel();
        uds_task.await.unwrap().unwrap();
    }

    owner.close().await.unwrap();
}
