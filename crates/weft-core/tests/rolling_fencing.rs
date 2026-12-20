#![cfg(not(target_arch = "wasm32"))]

use bytes::Bytes;
use connectrpc::client::ClientTransport;
use http::{Method, Request, StatusCode, Uri, header};
use http_body_util::{BodyExt, Empty};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    file_http::{FileHttp, FileHttpBody, MAX_HTTP_READERS, MAX_READ_TTL},
    files::{CHUNK_SIZE, FileClient, FileError, FileStore, FileWriterFence, Manifest},
    items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey},
    lan::{
        AccessConfig, LanConfig, serve_lan_service_with_grace,
        serve_ssh_loopback_service_with_grace,
    },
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
    let mut in_flight_write = host_a.create_owned_file(&in_flight_write_path, 16).unwrap();
    in_flight_write.write(b"first-8!", &stop).unwrap();

    let in_flight_finish_path = stage_dir.join("in-flight-finish.part");
    let mut in_flight_finish = host_a.create_owned_file(&in_flight_finish_path, 8).unwrap();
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
    let manifest_c = host_b
        .seal_owned_stream_cancellable(owned_b, &stop)
        .unwrap();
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

    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("tickets.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    owner.attach_files(store_a.clone()).unwrap();
    let space_a = ItemSpaceKey {
        app_id: "rolling-app".into(),
        workspace_id: "ws-a".into(),
    };
    let _item_a = bind_ready_file(&owner, &space_a, "bind-a", "blob-a", &manifest_a).await;
    let _item_b = bind_ready_file(&owner, &space_a, "bind-b", "blob-b", &manifest_b).await;

    #[derive(serde::Serialize)]
    struct TestBoundWorkspaceTicketScope<'a> {
        app_id: &'a str,
        workspace_id: &'a str,
        space_epoch: &'a str,
        lineage: &'a [(String, u64)],
    }

    let auth_a = owner
        .authorize_ready_file_hash(space_a.clone(), manifest_a.hash.clone())
        .await
        .unwrap()
        .expect("blob-a authorized");
    let scope_json_a = serde_json::to_string(&TestBoundWorkspaceTicketScope {
        app_id: &space_a.app_id,
        workspace_id: &space_a.workspace_id,
        space_epoch: &auth_a.space_epoch,
        lineage: &auth_a.lineage,
    })
    .unwrap();
    let auth_b = owner
        .authorize_ready_file_hash(space_a.clone(), manifest_b.hash.clone())
        .await
        .unwrap()
        .expect("blob-b authorized");
    let scope_json_b = serde_json::to_string(&TestBoundWorkspaceTicketScope {
        app_id: &space_a.app_id,
        workspace_id: &space_a.workspace_id,
        space_epoch: &auth_b.space_epoch,
        lineage: &auth_b.lineage,
    })
    .unwrap();

    // AccessConfig::with_workspace_files uses local in-memory tickets only and NEVER derives a
    // signing key from the client bearer token.
    let shared_token = "shared-library-token-0123456789abcdef";
    let local_a = AccessConfig::new(shared_token)
        .unwrap()
        .with_workspace_files(
            store_a.clone(),
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
        )
        .file_http()
        .unwrap();
    let local_b = AccessConfig::new(shared_token)
        .unwrap()
        .with_workspace_files(
            store_b.clone(),
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
        )
        .file_http()
        .unwrap();
    let local_ticket = local_a
        .issue_read_scoped(
            &manifest_a.hash,
            Duration::from_secs(60),
            Some(scope_json_a.clone()),
        )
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
    // A client knowing the LAN bearer token cannot forge a capability accepted by with_workspace_files().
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

    // Server-only signing keys via AccessConfig::with_workspace_files_signing_key work across
    // Host A & B (same server key on A and B, different key on C).
    let server_key_ab = [0x9au8; 32];
    let server_key_c = [0x3cu8; 32];
    let http_a = AccessConfig::new(shared_token)
        .unwrap()
        .with_workspace_files_signing_key(
            store_a,
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            server_key_ab,
        )
        .file_http()
        .unwrap();
    let http_b = AccessConfig::new(shared_token)
        .unwrap()
        .with_workspace_files_signing_key(
            store_b,
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            server_key_ab,
        )
        .file_http()
        .unwrap();
    let http_c = AccessConfig::new(shared_token)
        .unwrap()
        .with_workspace_files_signing_key(
            store_c,
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            server_key_c,
        )
        .file_http()
        .unwrap();

    // Tokens signed with the bearer token or with the unscoped v1 MAC domain are rejected.
    assert_eq!(
        http_request(&http_b, &bearer_forged_path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let unscoped_same_key = forge_signed_token(
        &server_key_ab,
        &manifest_a.hash,
        now_unix_ms + 60_000,
        [2u8; 8],
    );
    let unscoped_same_key_path = format!("/weft/files/{}?cap={unscoped_same_key}", manifest_a.hash);
    assert_eq!(
        http_request(&http_b, &unscoped_same_key_path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    // Calling unscoped issue_read directly on a workspace-scoped signed FileHttp fails closed.
    assert!(matches!(
        http_a
            .issue_read(&manifest_a.hash, Duration::from_secs(60))
            .await,
        Err(FileError::Invalid(_))
    ));

    // Ticket issued on Instance A has a 64-lowercase-hex capability token.
    let ticket = http_a
        .issue_read_scoped(
            &manifest_a.hash,
            Duration::from_secs(60),
            Some(scope_json_a.clone()),
        )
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

    // Deterministically expired signed ticket (expires_unix_ms = 1, valid scoped MAC) is rejected.
    let expired_cap =
        forge_scoped_signed_token(&server_key_ab, &manifest_a.hash, 1, [7u8; 8], &scope_json_a);
    let expired_path = format!("/weft/files/{}?cap={expired_cap}", manifest_a.hash);
    let resp = http_request(&http_b, &expired_path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Over-TTL signed tickets (> now + MAX_READ_TTL, including far future) are rejected with 403.
    let max_ttl_ms = MAX_READ_TTL.as_millis() as u64;
    for over_ttl_ms in [
        now_unix_ms + max_ttl_ms + 60_000,
        4_102_444_800_000, // 2100-01-01T00:00:00Z
        u64::MAX,
    ] {
        let over_cap = forge_scoped_signed_token(
            &server_key_ab,
            &manifest_a.hash,
            over_ttl_ms,
            [9u8; 8],
            &scope_json_a,
        );
        let over_path = format!("/weft/files/{}?cap={over_cap}", manifest_a.hash);
        let resp = http_request(&http_b, &over_path, Method::GET, &[]).await;
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "over-TTL scoped token ({over_ttl_ms}) must be rejected"
        );
    }

    // begin_close() rejects new signed ticket issuance before signing.
    http_a.begin_close();
    assert!(matches!(
        http_a
            .issue_read_scoped(
                &manifest_a.hash,
                Duration::from_secs(30),
                Some(scope_json_a.clone()),
            )
            .await,
        Err(FileError::Busy)
    ));

    // LanConfig::with_workspace_files_signing_key wires the same server-only key across instances.
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let lan_a = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), shared_token)
        .unwrap()
        .with_workspace_files_signing_key(
            FileStore::open(dir.path().join("cas")).unwrap(),
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            server_key_ab,
        )
        .file_http()
        .unwrap();
    let lan_b = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), shared_token)
        .unwrap()
        .with_workspace_files_signing_key(
            FileStore::open(dir.path().join("cas")).unwrap(),
            owner.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            server_key_ab,
        )
        .file_http()
        .unwrap();
    let lan_ticket = lan_a
        .issue_read_scoped(
            &manifest_b.hash,
            Duration::from_secs(30),
            Some(scope_json_b),
        )
        .await
        .unwrap();
    let resp = http_request(&lan_b, &lan_ticket.path, Method::GET, &[]).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(response_bytes(resp).await.as_ref(), bytes_b.as_slice());

    // Direct FileHttp::with_signing_key cross-instance check (including over-TTL rejection).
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

    let over_unscoped = forge_signed_token(
        &explicit_key,
        &manifest_b.hash,
        now_unix_ms + max_ttl_ms + 60_000,
        [4u8; 8],
    );
    let over_unscoped_path = format!("/weft/files/{}?cap={over_unscoped}", manifest_b.hash);
    assert_eq!(
        http_request(&explicit_b, &over_unscoped_path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    owner.close().await.unwrap();
}

#[tokio::test]
async fn signed_file_http_rejects_in_memory_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("blob.bin");
    fs::write(&src, b"signed-revocation-test-payload").unwrap();
    let store = FileStore::open(dir.path().join("cas")).unwrap();
    let manifest = store.import_file(&src).unwrap();

    // Unscoped stateless signed FileHttp rejects revoke_hash and revoke_scope explicitly.
    let signed_unscoped = FileHttp::with_signing_key(store.clone(), [0x5au8; 32]);
    let unscoped_ticket = signed_unscoped
        .issue_read(&manifest.hash, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(matches!(
        signed_unscoped.revoke_hash(&manifest.hash),
        Err(FileError::Invalid(
            "stateless signed read tickets require durable revocation epoch"
        ))
    ));
    assert!(matches!(
        signed_unscoped.revoke_scope("ws-a"),
        Err(FileError::Invalid(
            "stateless signed read tickets require durable revocation epoch"
        ))
    ));
    assert_eq!(
        http_request(&signed_unscoped, &unscoped_ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::OK
    );

    // Scoped stateless signed FileHttp also rejects revoke_hash and revoke_scope explicitly.
    let scope_resolver: weft_core::file_http::TicketScopeResolver =
        Arc::new(|_hash| Box::pin(async { Some("ws-a".to_string()) }));
    let signed_scoped =
        FileHttp::with_signing_key_and_scope_resolver(store.clone(), [0x6bu8; 32], scope_resolver);
    let scoped_ticket = signed_scoped
        .issue_read_scoped(
            &manifest.hash,
            Duration::from_secs(60),
            Some("ws-a".to_string()),
        )
        .await
        .unwrap();
    assert!(matches!(
        signed_scoped.revoke_hash(&manifest.hash),
        Err(FileError::Invalid(
            "stateless signed read tickets require durable revocation epoch"
        ))
    ));
    assert!(matches!(
        signed_scoped.revoke_scope("ws-a"),
        Err(FileError::Invalid(
            "stateless signed read tickets require durable revocation epoch"
        ))
    ));
    assert_eq!(
        http_request(&signed_scoped, &scoped_ticket.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::OK
    );

    // Unsigned in-memory FileHttp continues to support revoke_hash and revoke_scope cleanly.
    let in_memory = FileHttp::new(store);
    let ticket_a = in_memory
        .issue_read_scoped(
            &manifest.hash,
            Duration::from_secs(60),
            Some("scope-a".to_string()),
        )
        .await
        .unwrap();
    let ticket_b = in_memory
        .issue_read_scoped(
            &manifest.hash,
            Duration::from_secs(60),
            Some("scope-b".to_string()),
        )
        .await
        .unwrap();
    in_memory.revoke_scope("scope-a").unwrap();
    assert_eq!(
        http_request(&in_memory, &ticket_a.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http_request(&in_memory, &ticket_b.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::OK
    );
    in_memory.revoke_hash(&manifest.hash).unwrap();
    assert_eq!(
        http_request(&in_memory, &ticket_b.path, Method::GET, &[])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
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
    let peer =
        PeerService::with_generation(owner.clone(), scope.clone(), "gen-epoch-2".into()).unwrap();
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
    let lan_svc = service(Handler::for_workspace(
        owner.clone(),
        false,
        "rolling-app",
        "ws-1",
    ));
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

fn forge_scoped_signed_token(
    key: &[u8; 32],
    hash: &str,
    expires_unix_ms: u64,
    nonce: [u8; 8],
    scope: &str,
) -> String {
    let expires_be = expires_unix_ms.to_be_bytes();
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(b"weft.file_http.cap.scoped.v1");
    hasher.update(hash.as_bytes());
    hasher.update(&expires_be);
    hasher.update(&nonce);
    hasher.update(scope.as_bytes());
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

async fn bind_ready_file(
    owner: &Arc<Owner>,
    target: &ItemSpaceKey,
    command_id: &str,
    title: &str,
    manifest: &Manifest,
) -> String {
    let created = owner
        .item_apply(ApplyItems {
            space: target.clone(),
            command_id: command_id.into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "f".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: title.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: manifest.hash.clone(),
                    size: manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .expect("create file item")
        .created_items;
    let item_id = created["f"].clone();
    owner
        .item_mark_local_ready(target.clone(), item_id.clone())
        .await
        .expect("mark file item ready");
    item_id
}

async fn install_publication_tables(owner: &Owner) {
    use sea_orm::{ConnectionTrait, Statement};
    owner
        .storage_write(|store| {
            Box::pin(async move {
                let conn = store.connection();
                let backend = conn.get_database_backend();
                conn.execute_raw(Statement::from_string(
                    backend,
                    "CREATE TABLE IF NOT EXISTS weft_publication_scope (
                        namespace TEXT NOT NULL,
                        publication_scope TEXT NOT NULL,
                        plugin_id TEXT NOT NULL,
                        target_node TEXT NOT NULL,
                        app_id TEXT NOT NULL,
                        workspace_id TEXT NOT NULL,
                        PRIMARY KEY (namespace, publication_scope)
                    )",
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                conn.execute_raw(Statement::from_string(
                    backend,
                    "CREATE TABLE IF NOT EXISTS weft_publication_object (
                        namespace TEXT NOT NULL,
                        publication_scope TEXT NOT NULL,
                        target_key TEXT NOT NULL,
                        canonical_id TEXT NOT NULL,
                        item_id TEXT NOT NULL,
                        revision BIGINT NOT NULL,
                        source_version TEXT NOT NULL,
                        kind TEXT NOT NULL,
                        file BLOB NULL,
                        file_hash TEXT NULL,
                        baseline BLOB NOT NULL,
                        PRIMARY KEY (namespace, publication_scope, target_key)
                    )",
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                Ok(())
            })
        })
        .await
        .expect("install publication tables");
}

async fn record_derived_publication(
    owner: &Owner,
    target: &ItemSpaceKey,
    scope_id: &str,
    target_key: &str,
    item_id: &str,
    output_hash: &str,
    canonical_id: &str,
) {
    use sea_orm::{ConnectionTrait, Statement, Value};
    let app_id = target.app_id.clone();
    let workspace_id = target.workspace_id.clone();
    let scope_id = scope_id.to_owned();
    let target_key = target_key.to_owned();
    let item_id = item_id.to_owned();
    let output_hash = output_hash.to_owned();
    let canonical_id = canonical_id.to_owned();
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                let conn = store.connection();
                let backend = conn.get_database_backend();
                conn.execute_raw(Statement::from_sql_and_values(
                    backend,
                    "INSERT OR IGNORE INTO weft_publication_scope
                     (namespace, publication_scope, plugin_id, target_node, app_id, workspace_id)
                     VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        Value::from("weft.media-derive"),
                        Value::from(scope_id.clone()),
                        Value::from("weft.media-derive"),
                        Value::from("node-1"),
                        Value::from(app_id),
                        Value::from(workspace_id),
                    ],
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                conn.execute_raw(Statement::from_sql_and_values(
                    backend,
                    "INSERT INTO weft_publication_object
                     (namespace, publication_scope, target_key, canonical_id, item_id, revision, source_version, kind, file, file_hash, baseline)
                     VALUES (?, ?, ?, ?, ?, 1, 'v1', 'file', NULL, ?, X'00')",
                    [
                        Value::from("weft.media-derive"),
                        Value::from(scope_id),
                        Value::from(target_key),
                        Value::from(canonical_id),
                        Value::from(item_id),
                        Value::from(output_hash),
                    ],
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                Ok(())
            })
        })
        .await
        .expect("record derived publication");
}

async fn loopback_http_request(
    client: &connectrpc::client::HttpClient,
    base_url: &str,
    method: Method,
    path: &str,
) -> (StatusCode, Bytes) {
    let uri: Uri = format!("{base_url}{path}").parse().unwrap();
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap();
    let resp = client.send(req).await.unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

#[tokio::test]
async fn cross_host_scoped_signed_tickets_enforce_live_authz_revocation_and_graceful_drain() {
    const WAIT: Duration = Duration::from_secs(5);
    let dir = tempfile::tempdir().unwrap();
    let cas_root = dir.path().join("shared-cas");
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("joint.sqlite").display()
    );

    let store_a = FileStore::open(&cas_root).unwrap();
    store_a.advance_writer_epoch(None, 1, "host-a").unwrap();

    let direct_bytes: Vec<u8> = (0..(CHUNK_SIZE * 16 + 17))
        .map(|i| ((i * 37 + 11) & 0xff) as u8)
        .collect();
    let derived_bytes = b"derived-preview-cross-host-payload".to_vec();
    let direct_src = dir.path().join("direct.bin");
    let derived_src = dir.path().join("derived.bin");
    fs::write(&direct_src, &direct_bytes).unwrap();
    fs::write(&derived_src, &derived_bytes).unwrap();
    let direct_manifest = store_a.import_file(&direct_src).unwrap();
    let derived_manifest = store_a.import_file(&derived_src).unwrap();

    // Open Host A (Active epoch 2) and seed Workspace A + Workspace B on the shared DB & CAS.
    let host_a = Owner::open(&db_url).await.unwrap();
    host_a.attach_files(store_a.clone()).unwrap();
    let epoch_a = host_a
        .storage(|store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(1), "host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);
    install_publication_tables(&host_a).await;

    let space_a = ItemSpaceKey {
        app_id: "joint-app".into(),
        workspace_id: "ws-a".into(),
    };
    let space_b = ItemSpaceKey {
        app_id: "joint-app".into(),
        workspace_id: "ws-b".into(),
    };
    let direct_item_a =
        bind_ready_file(&host_a, &space_a, "a-direct-1", "direct", &direct_manifest).await;
    let derived_item_a = bind_ready_file(
        &host_a,
        &space_a,
        "a-derived-1",
        "derived",
        &derived_manifest,
    )
    .await;
    let canonical_for_direct = serde_json::json!({
        "recipe_version": 1,
        "source": {
            "hash": direct_manifest.hash,
            "size": direct_manifest.size,
            "version": direct_manifest.hash,
        },
        "operation": { "kind": "thumbnail", "max_edge": 512 },
    })
    .to_string();
    record_derived_publication(
        &host_a,
        &space_a,
        "scope-a",
        "key-a-derived",
        &derived_item_a,
        &derived_manifest.hash,
        &canonical_for_direct,
    )
    .await;

    // Bind the exact same blobs as Ready in Workspace B as well, to prove cross-workspace
    // tickets are rejected even when Workspace B independently owns those CAS blobs.
    let _direct_item_b = bind_ready_file(
        &host_a,
        &space_b,
        "b-direct-1",
        "direct-b",
        &direct_manifest,
    )
    .await;
    let derived_item_b = bind_ready_file(
        &host_a,
        &space_b,
        "b-derived-1",
        "derived-b",
        &derived_manifest,
    )
    .await;
    record_derived_publication(
        &host_a,
        &space_b,
        "scope-b",
        "key-b-derived",
        &derived_item_b,
        &derived_manifest.hash,
        &canonical_for_direct,
    )
    .await;

    // Open Host B as ReadOnly standby against the same DB & shared CAS.
    let store_b = FileStore::open(&cas_root).unwrap();
    store_b.set_writer_fence(FileWriterFence::ReadOnly);
    let host_b = Owner::open_existing(&db_url).await.unwrap();
    host_b.attach_files(store_b.clone()).unwrap();
    host_b
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(weft_storage::WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();

    let signing_key = [0x7du8; 32];
    let token_a = "joint-cross-host-workspace-a-token-0000000001";
    let token_b = "joint-cross-host-workspace-b-token-0000000002";

    // Start Host A (ws-a), Host B (ws-a), and Host B (ws-b) listeners sharing the same signing key.
    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_a = format!("http://{}", listener_a.local_addr().unwrap());
    let stop_a = CancellationToken::new();
    let access_a = AccessConfig::new(token_a)
        .unwrap()
        .with_workspace_files_signing_key(
            store_a.clone(),
            host_a.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            signing_key,
        );
    let file_http_a = access_a.file_http().unwrap();
    let task_a = tokio::spawn(serve_ssh_loopback_service_with_grace(
        listener_a,
        service(Handler::for_workspace(
            host_a.clone(),
            false,
            &space_a.app_id,
            &space_a.workspace_id,
        )),
        stop_a.clone(),
        access_a,
        Duration::from_secs(2),
    ));

    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_b = format!("http://{}", listener_b.local_addr().unwrap());
    let stop_b = CancellationToken::new();
    let access_b = AccessConfig::new(token_a)
        .unwrap()
        .with_workspace_files_signing_key(
            store_b.clone(),
            host_b.clone(),
            &space_a.app_id,
            &space_a.workspace_id,
            signing_key,
        );
    let file_http_b = access_b.file_http().unwrap();
    let task_b = tokio::spawn(serve_ssh_loopback_service_with_grace(
        listener_b,
        service(Handler::for_workspace(
            host_b.clone(),
            false,
            &space_a.app_id,
            &space_a.workspace_id,
        )),
        stop_b.clone(),
        access_b,
        Duration::from_millis(200),
    ));

    let listener_ws_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_ws_b = format!("http://{}", listener_ws_b.local_addr().unwrap());
    let stop_ws_b = CancellationToken::new();
    let access_ws_b = AccessConfig::new(token_b)
        .unwrap()
        .with_workspace_files_signing_key(
            store_b.clone(),
            host_b.clone(),
            &space_b.app_id,
            &space_b.workspace_id,
            signing_key,
        );
    let task_ws_b = tokio::spawn(serve_ssh_loopback_service_with_grace(
        listener_ws_b,
        service(Handler::for_workspace(
            host_b.clone(),
            false,
            &space_b.app_id,
            &space_b.workspace_id,
        )),
        stop_ws_b.clone(),
        access_ws_b,
        Duration::from_millis(200),
    ));

    // Empty workspace component listener must fail closed on both FileService and FileHttp.
    let listener_empty = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_empty = format!("http://{}", listener_empty.local_addr().unwrap());
    let stop_empty = CancellationToken::new();
    let access_empty = AccessConfig::new(token_a)
        .unwrap()
        .with_workspace_files_signing_key(
            store_b.clone(),
            host_b.clone(),
            &space_a.app_id,
            "",
            signing_key,
        );
    let task_empty = tokio::spawn(serve_ssh_loopback_service_with_grace(
        listener_empty,
        service(Handler::for_workspace(
            host_b.clone(),
            false,
            &space_a.app_id,
            "",
        )),
        stop_empty.clone(),
        access_empty,
        Duration::from_millis(200),
    ));

    let client_a = Client::authenticated_loopback(&url_a, token_a).unwrap();
    let (ta, ca) = client_a.connection().unwrap();
    let files_a = FileClient::new(ta, ca);

    let client_b = Client::authenticated_loopback(&url_b, token_a).unwrap();
    let (tb, cb) = client_b.connection().unwrap();
    let files_b = FileClient::new(tb, cb);

    let client_empty = Client::authenticated_loopback(&url_empty, token_a).unwrap();
    let (te, ce) = client_empty.connection().unwrap();
    let files_empty = FileClient::new(te, ce);
    assert!(matches!(
        files_empty.open_read(&direct_manifest.hash, 60).await,
        Err(FileError::Remote(ref e)) if e.code == ErrorCode::PermissionDenied
    ));

    let http = connectrpc::client::HttpClient::plaintext();

    // 1. Issue signed tickets from Active Host A for both direct & derived items; redeem on ReadOnly Host B.
    let direct_ticket_v1 = files_a
        .open_read(&direct_manifest.hash, 120)
        .await
        .expect("Host A open_read direct");
    let derived_ticket_v1 = files_a
        .open_read(&derived_manifest.hash, 120)
        .await
        .expect("Host A open_read derived");
    // Also issue unused tickets that will be tested against revoke+rebind non-revival.
    let direct_unused_v1 = files_a
        .open_read(&direct_manifest.hash, 120)
        .await
        .expect("Host A open_read unused direct");
    let derived_unused_v1 = files_a
        .open_read(&derived_manifest.hash, 120)
        .await
        .expect("Host A open_read unused derived");

    let (status, body) =
        loopback_http_request(&http, &url_b, Method::GET, &direct_ticket_v1.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), direct_bytes.as_slice());

    let (status, body) =
        loopback_http_request(&http, &url_b, Method::GET, &derived_ticket_v1.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), derived_bytes.as_slice());

    // 2. Cross-workspace reuse MUST fail 403 even with identical signing_key and Ready blobs in ws-b.
    let (status, _) =
        loopback_http_request(&http, &url_ws_b, Method::GET, &direct_ticket_v1.path).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) =
        loopback_http_request(&http, &url_ws_b, Method::GET, &derived_ticket_v1.path).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) =
        loopback_http_request(&http, &url_empty, Method::GET, &direct_ticket_v1.path).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Promote Host B to Active (DB epoch 3, CAS epoch 2); cross-host tickets issued by Host A remain valid.
    let epoch_b = host_b
        .storage(|store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(2), "host-b")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);
    store_b.advance_writer_epoch(Some(1), 2, "host-b").unwrap();

    let (status, body) =
        loopback_http_request(&http, &url_b, Method::GET, &direct_ticket_v1.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), direct_bytes.as_slice());
    let (status, body) =
        loopback_http_request(&http, &url_b, Method::GET, &derived_ticket_v1.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), derived_bytes.as_slice());

    // 3. Delete direct source item on promoted Host B -> BOTH direct AND derived tickets immediately
    // fail 403 on BOTH Host A and Host B!
    host_b
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "b-delete-direct".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(direct_item_a),
            }],
        })
        .await
        .expect("delete direct item on promoted host B");

    for base in [&url_a, &url_b] {
        for path in [&direct_ticket_v1.path, &derived_ticket_v1.path] {
            let (status, _) = loopback_http_request(&http, base, Method::GET, path).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "deleted source must revoke {path} on {base}"
            );
        }
    }

    // Rebind the same direct hash as Ready in Workspace A (revoke+rebind bumps
    // weft_item_file_revocation.epoch). Old UNUSED cross-host tickets MUST still fail 403 on
    // BOTH hosts, while fresh tickets issued after rebind succeed on BOTH hosts!
    let _rebound_direct = bind_ready_file(
        &host_b,
        &space_a,
        "b-rebind-direct",
        "direct-rebound",
        &direct_manifest,
    )
    .await;

    for base in [&url_a, &url_b] {
        for old_path in [&direct_unused_v1.path, &derived_unused_v1.path] {
            let (status, _) = loopback_http_request(&http, base, Method::GET, old_path).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "revocation epoch bump must prevent revival of unused {old_path} on {base}"
            );
        }
    }

    let direct_ticket_v2 = files_b
        .open_read(&direct_manifest.hash, 120)
        .await
        .expect("fresh direct ticket after rebind");
    let derived_ticket_v2 = files_b
        .open_read(&derived_manifest.hash, 120)
        .await
        .expect("fresh derived ticket after rebind");

    for base in [&url_a, &url_b] {
        let (status, body) =
            loopback_http_request(&http, base, Method::GET, &direct_ticket_v2.path).await;
        assert_eq!(status, StatusCode::OK, "fresh direct ticket on {base}");
        assert_eq!(body.as_ref(), direct_bytes.as_slice());

        let (status, body) =
            loopback_http_request(&http, base, Method::GET, &derived_ticket_v2.path).await;
        assert_eq!(status, StatusCode::OK, "fresh derived ticket on {base}");
        assert_eq!(body.as_ref(), derived_bytes.as_slice());
    }

    // 4a. Graceful drain on LAN/loopback: an active FileBody stream started BEFORE stop.cancel()
    // MUST finish cleanly without premature begin_close() truncation during `grace`!
    let active_req = Request::builder()
        .method(Method::GET)
        .uri(
            format!("{url_a}{}", direct_ticket_v2.path)
                .parse::<Uri>()
                .unwrap(),
        )
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap();
    let active_resp = http.send(active_req).await.unwrap();
    assert_eq!(active_resp.status(), StatusCode::OK);
    let mut active_body = active_resp.into_body();
    let first_frame = active_body
        .frame()
        .await
        .expect("first frame")
        .expect("first frame ok")
        .into_data()
        .expect("first frame data");
    assert!(!first_frame.is_empty());
    assert_eq!(store_a.pin_count(&direct_manifest.hash).unwrap(), 1);
    assert_eq!(file_http_a.available_readers(), MAX_HTTP_READERS - 1);

    // Initiate graceful shutdown while streaming; Host A must NOT abort the active FileBody!
    stop_a.cancel();
    let mut received = first_frame.to_vec();
    while let Some(frame) = active_body.frame().await {
        let data = frame
            .expect("active FileBody frame must not truncate during grace")
            .into_data()
            .expect("data frame");
        received.extend_from_slice(&data);
    }
    assert_eq!(received, direct_bytes);
    client_a.close().await;
    tokio::time::timeout(WAIT, task_a)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(store_a.pin_count(&direct_manifest.hash).unwrap(), 0);
    assert_eq!(file_http_a.available_readers(), MAX_HTTP_READERS);

    // 4b. Stalled client on Host B: holds an open FileBody without draining it; once `grace`
    // expires, Host B force-closes, aborts the connection, and drains all CAS reader permits.
    let stalled_req = Request::builder()
        .method(Method::GET)
        .uri(
            format!("{url_b}{}", direct_ticket_v2.path)
                .parse::<Uri>()
                .unwrap(),
        )
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap();
    let stalled_resp = http.send(stalled_req).await.unwrap();
    assert_eq!(stalled_resp.status(), StatusCode::OK);
    let mut stalled_body = stalled_resp.into_body();
    let stalled_first = stalled_body
        .frame()
        .await
        .expect("stalled first frame")
        .expect("stalled first frame ok")
        .into_data()
        .expect("stalled data");
    assert!(!stalled_first.is_empty());
    assert_eq!(store_b.pin_count(&direct_manifest.hash).unwrap(), 1);
    assert_eq!(file_http_b.available_readers(), MAX_HTTP_READERS - 1);

    stop_b.cancel();
    tokio::time::timeout(WAIT, task_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(store_b.pin_count(&direct_manifest.hash).unwrap(), 0);
    assert_eq!(file_http_b.available_readers(), MAX_HTTP_READERS);
    drop(stalled_body);

    // 4c. Same graceful-drain & force-drain invariants on UDS `serve_unix_service_with_files_with_grace`.
    #[cfg(unix)]
    {
        use weft_core::server::{UnixFileAccess, serve_unix_service_with_files_with_grace};

        let sock_active = dir.path().join("uds-active.sock");
        let uds_active = tokio::net::UnixListener::bind(&sock_active).unwrap();
        let uds_http_active = FileHttp::new(store_b.clone());
        let expected_hash = direct_manifest.hash.clone();
        let allow_direct: weft_core::files::FileAuthorizer = Arc::new(move |_ctx, hash| {
            let ok = hash == expected_hash;
            Box::pin(async move {
                if ok {
                    Ok(())
                } else {
                    Err(weft_core::ConnectError::permission_denied("denied"))
                }
            })
        });
        let uds_stop_active = CancellationToken::new();
        let uds_task_active = tokio::spawn(serve_unix_service_with_files_with_grace(
            uds_active,
            service(Handler::local_owner(host_b.clone())),
            Some(UnixFileAccess::new(
                uds_http_active.clone(),
                allow_direct.clone(),
            )),
            uds_stop_active.clone(),
            Duration::from_secs(2),
        ));

        let uds_client = Client::unix(sock_active.to_str().unwrap()).unwrap();
        let (tu, cu) = uds_client.connection().unwrap();
        let uds_files = FileClient::new(tu.clone(), cu);
        let uds_ticket = uds_files
            .open_read(&direct_manifest.hash, 60)
            .await
            .unwrap();
        let uds_req = Request::builder()
            .method(Method::GET)
            .uri(format!("http://weft.local{}", uds_ticket.path))
            .body(
                Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .unwrap();
        let uds_resp = tu.send(uds_req).await.unwrap();
        assert_eq!(uds_resp.status(), StatusCode::OK);
        let mut uds_body = uds_resp.into_body();
        let uds_first = uds_body
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert!(!uds_first.is_empty());

        uds_stop_active.cancel();
        let mut uds_received = uds_first.to_vec();
        while let Some(frame) = uds_body.frame().await {
            uds_received.extend_from_slice(&frame.unwrap().into_data().unwrap());
        }
        assert_eq!(uds_received, direct_bytes);
        uds_client.close().await;
        tokio::time::timeout(WAIT, uds_task_active)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(store_b.pin_count(&direct_manifest.hash).unwrap(), 0);
        assert_eq!(uds_http_active.available_readers(), MAX_HTTP_READERS);

        // Stalled UDS client force-closes and drains after grace expires.
        let sock_stalled = dir.path().join("uds-stalled.sock");
        let uds_stalled = tokio::net::UnixListener::bind(&sock_stalled).unwrap();
        let uds_http_stalled = FileHttp::new(store_b.clone());
        let uds_stop_stalled = CancellationToken::new();
        let uds_task_stalled = tokio::spawn(serve_unix_service_with_files_with_grace(
            uds_stalled,
            service(Handler::local_owner(host_b.clone())),
            Some(UnixFileAccess::new(uds_http_stalled.clone(), allow_direct)),
            uds_stop_stalled.clone(),
            Duration::from_millis(200),
        ));

        let uds_client_s = Client::unix(sock_stalled.to_str().unwrap()).unwrap();
        let (tus, cus) = uds_client_s.connection().unwrap();
        let uds_files_s = FileClient::new(tus.clone(), cus);
        let uds_ticket_s = uds_files_s
            .open_read(&direct_manifest.hash, 60)
            .await
            .unwrap();
        let uds_req_s = Request::builder()
            .method(Method::GET)
            .uri(format!("http://weft.local{}", uds_ticket_s.path))
            .body(
                Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .unwrap();
        let uds_resp_s = tus.send(uds_req_s).await.unwrap();
        assert_eq!(uds_resp_s.status(), StatusCode::OK);
        let mut uds_body_s = uds_resp_s.into_body();
        let _ = uds_body_s
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(store_b.pin_count(&direct_manifest.hash).unwrap(), 1);
        assert_eq!(uds_http_stalled.available_readers(), MAX_HTTP_READERS - 1);

        uds_stop_stalled.cancel();
        tokio::time::timeout(WAIT, uds_task_stalled)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(store_b.pin_count(&direct_manifest.hash).unwrap(), 0);
        assert_eq!(uds_http_stalled.available_readers(), MAX_HTTP_READERS);
        drop(uds_body_s);
        uds_client_s.close().await;
    }

    client_b.close().await;
    client_empty.close().await;
    stop_ws_b.cancel();
    stop_empty.cancel();
    tokio::time::timeout(WAIT, task_ws_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, task_empty)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
}
