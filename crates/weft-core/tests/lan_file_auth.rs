#![cfg(not(target_arch = "wasm32"))]

use bytes::Bytes;
use connectrpc::client::ClientTransport;
use http::{Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use std::{fs, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    file_http::{FileHttp, MAX_HTTP_READERS},
    files::{CHUNK_SIZE, FileClient, FileError, FileRemote, FileStore, Manifest},
    items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey},
    lan::{self, AccessConfig, LanConfig, LanFileAccess},
    rpc::{self, Handler},
    service::Owner,
};

const TOKEN_A: &str = "lan-file-auth-workspace-a-token-0000000000000001";
const TOKEN_B: &str = "lan-file-auth-workspace-b-token-0000000000000002";
const WAIT: Duration = Duration::from_secs(5);

fn space(app_id: &str, workspace_id: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: app_id.into(),
        workspace_id: workspace_id.into(),
    }
}

fn identity(names: &[&str]) -> (String, String) {
    let certified = rcgen::generate_simple_self_signed(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
    .expect("generate self-signed cert");
    (certified.cert.pem(), certified.signing_key.serialize_pem())
}

fn import_blob(dir: &tempfile::TempDir, store: &FileStore, name: &str, bytes: &[u8]) -> Manifest {
    let path = dir.path().join(name);
    fs::write(&path, bytes).expect("write source blob");
    store.import_file(&path).expect("import blob into CAS")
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

async fn http_request(
    http: &connectrpc::client::HttpClient,
    base_url: &str,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Bytes) {
    let uri: Uri = format!("{base_url}{path}").parse().expect("valid uri");
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("build http request");
    let response = http.send(request).await.expect("send http request");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("collect http response body")
        .to_bytes();
    (status, body)
}

async fn assert_all_file_rpcs_denied(files: &FileClient, hash: &str, context: &str) {
    let manifest_err = files
        .manifest(hash)
        .await
        .expect_err(&format!("{context}: manifest must be denied"));
    assert!(
        matches!(manifest_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{context}: expected PermissionDenied from manifest, got {manifest_err:?}"
    );
    let page_err = files
        .manifest_page(hash, 0)
        .await
        .expect_err(&format!("{context}: manifest_page must be denied"));
    assert!(
        matches!(page_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{context}: expected PermissionDenied from manifest_page, got {page_err:?}"
    );
    let chunk_err = files
        .chunk(hash, 0)
        .await
        .expect_err(&format!("{context}: download_chunk must be denied"));
    assert!(
        matches!(chunk_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{context}: expected PermissionDenied from download_chunk, got {chunk_err:?}"
    );
    let open_err = files
        .open_read(hash, 60)
        .await
        .err()
        .unwrap_or_else(|| panic!("{context}: open_read must be denied"));
    assert!(
        matches!(open_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{context}: expected PermissionDenied from open_read, got {open_err:?}"
    );
}

struct TlsWorkspaceEndpoint {
    base_url: String,
    cert_pem: String,
    file_http: FileHttp,
    stop: CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl TlsWorkspaceEndpoint {
    async fn start(
        owner: Arc<Owner>,
        store: FileStore,
        app_id: &str,
        workspace_id: &str,
        token: &str,
    ) -> Self {
        let (cert_pem, key_pem) = identity(&["127.0.0.1"]);
        let config = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), token)
            .expect("lan config")
            .with_workspace_files(store, owner.clone(), app_id, workspace_id);
        let file_http = config.file_http().expect("configured file_http");
        let service = rpc::service(Handler::for_workspace(
            owner,
            false,
            app_id.to_owned(),
            workspace_id.to_owned(),
        ));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tls listener");
        let base_url = format!("https://{}", listener.local_addr().expect("local addr"));
        let stop = CancellationToken::new();
        let server = tokio::spawn(lan::serve_lan_service(
            listener,
            service,
            stop.clone(),
            config,
        ));
        Self {
            base_url,
            cert_pem,
            file_http,
            stop,
            server,
        }
    }

    fn client(&self, token: &str) -> (Client, FileClient, connectrpc::client::HttpClient) {
        let client = Client::peer(&self.base_url, &self.cert_pem, token).expect("peer client");
        let (transport, cfg) = client.connection().expect("peer connection");
        let files = FileClient::new(transport, cfg);
        let http = lan::http_client(&self.cert_pem).expect("tls http client");
        (client, files, http)
    }

    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.server)
            .await
            .expect("server shutdown timeout")
            .expect("server task join")
            .expect("server clean exit");
        assert_eq!(
            self.file_http.available_readers(),
            MAX_HTTP_READERS,
            "FileHttp must restore all reader permits on shutdown"
        );
    }
}

#[tokio::test]
async fn lan_workspace_file_auth_enforces_live_isolation_and_revocation_on_shared_cas() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FileStore::open(dir.path().join("shared-cas")).expect("open shared CAS");
    let owner = Owner::open("sqlite::memory:").await.expect("open owner");
    owner.attach_files(store.clone()).expect("attach CAS");

    // Multi-chunk shared blob bound in BOTH Workspace A and Workspace B.
    let shared_bytes: Vec<u8> = (0..(CHUNK_SIZE + 321)).map(|n| (n % 251) as u8).collect();
    let shared_manifest = import_blob(&dir, &store, "shared.bin", &shared_bytes);

    // Second shared blob to verify live revocation on ItemMutation::SetFile replacement.
    let replaceable_v1_bytes = b"shared-replaceable-v1-payload-bytes".to_vec();
    let replaceable_v1 = import_blob(&dir, &store, "replace-v1.bin", &replaceable_v1_bytes);
    let replaceable_v2_bytes = b"workspace-a-replacement-v2-payload".to_vec();
    let replaceable_v2 = import_blob(&dir, &store, "replace-v2.bin", &replaceable_v2_bytes);

    // Blob bound ONLY in Workspace B.
    let only_b_bytes = b"workspace-b-exclusive-secret-blob".to_vec();
    let only_b_manifest = import_blob(&dir, &store, "only-b.bin", &only_b_bytes);

    // Orphan blob present in shared CAS with NO Item binding in any workspace.
    let orphan_manifest = import_blob(&dir, &store, "orphan.bin", b"unreferenced-cas-blob");

    let space_a = space("app-shared", "ws-a");
    let space_b = space("app-shared", "ws-b");

    let item_a_shared = bind_ready_file(
        &owner,
        &space_a,
        "seed-a-shared",
        "shared",
        &shared_manifest,
    )
    .await;
    let _item_b_shared = bind_ready_file(
        &owner,
        &space_b,
        "seed-b-shared",
        "shared",
        &shared_manifest,
    )
    .await;
    let item_a_replace =
        bind_ready_file(&owner, &space_a, "seed-a-v1", "v1", &replaceable_v1).await;
    let _item_b_replace =
        bind_ready_file(&owner, &space_b, "seed-b-v1", "v1", &replaceable_v1).await;
    let _item_b_only =
        bind_ready_file(&owner, &space_b, "seed-b-only", "only-b", &only_b_manifest).await;

    let ep_a =
        TlsWorkspaceEndpoint::start(owner.clone(), store.clone(), "app-shared", "ws-a", TOKEN_A)
            .await;
    let ep_b =
        TlsWorkspaceEndpoint::start(owner.clone(), store.clone(), "app-shared", "ws-b", TOKEN_B)
            .await;

    let (client_a, files_a, http_a) = ep_a.client(TOKEN_A);
    let (client_b, files_b, http_b) = ep_b.client(TOKEN_B);

    // -------------------------------------------------------------------------
    // 1. Positive controls: both Workspace A and Workspace B read the shared CAS blob
    //    via FileService (manifest, manifest_page, chunks, open_read) and FileHttp (GET/Range/HEAD).
    // -------------------------------------------------------------------------
    assert_eq!(
        files_a
            .manifest(&shared_manifest.hash)
            .await
            .expect("ws-a manifest"),
        shared_manifest
    );
    let page_a = files_a
        .manifest_page(&shared_manifest.hash, 0)
        .await
        .expect("ws-a manifest_page");
    page_a
        .validate(&shared_manifest, 0)
        .expect("validate page_a");
    assert_eq!(
        files_a
            .chunk(&shared_manifest.hash, 0)
            .await
            .expect("ws-a chunk 0"),
        shared_bytes[..CHUNK_SIZE]
    );
    assert_eq!(
        files_a
            .chunk(&shared_manifest.hash, 1)
            .await
            .expect("ws-a chunk 1"),
        shared_bytes[CHUNK_SIZE..]
    );
    let ticket_a = files_a
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("ws-a open_read");
    let (status, body) =
        http_request(&http_a, &ep_a.base_url, Method::GET, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_a.path,
        &[("range", "bytes=0-63"), ("if-match", &ticket_a.etag)],
    )
    .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.as_ref(), &shared_bytes[..64]);
    let (status, body) =
        http_request(&http_a, &ep_a.base_url, Method::HEAD, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());

    assert_eq!(
        files_b
            .manifest(&shared_manifest.hash)
            .await
            .expect("ws-b manifest"),
        shared_manifest
    );
    let ticket_b_shared = files_b
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("ws-b open_read shared");
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_b_shared.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());

    let ticket_b_only = files_b
        .open_read(&only_b_manifest.hash, 120)
        .await
        .expect("ws-b open_read exclusive");
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_b_only.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), only_b_bytes.as_slice());

    // -------------------------------------------------------------------------
    // 2. Cross-workspace, orphan CAS, ticket replay, and forged unready-item attacks
    //    all fail closed for Workspace A.
    // -------------------------------------------------------------------------
    assert_all_file_rpcs_denied(
        &files_a,
        &only_b_manifest.hash,
        "ws-a reading ws-b exclusive",
    )
    .await;
    assert_all_file_rpcs_denied(&files_a, &orphan_manifest.hash, "ws-a reading orphan CAS").await;

    // Replaying Workspace B's valid ticket against Workspace A's FileHttp fails closed.
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_b_only.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_b_only.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Even if Workspace A creates a File Item referencing Workspace B's hash via remote
    // ItemService::apply, it has NO local Ready fact in Workspace A and MUST fail closed.
    client_a
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "forged-ref-to-b-hash".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "forged".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "forged".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: only_b_manifest.hash.clone(),
                    size: only_b_manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .expect("remote apply in ws-a succeeds");
    assert_all_file_rpcs_denied(
        &files_a,
        &only_b_manifest.hash,
        "ws-a with unready forged File Item pointing to ws-b hash",
    )
    .await;

    // -------------------------------------------------------------------------
    // 3. Workspace A deletes its Item/File binding while Workspace B retains the exact
    //    same CAS blob on disk.
    //    (a) Workspace A's subsequent FileService RPCs fail closed immediately.
    //    (b) Workspace A's PREVIOUSLY ISSUED FileHttp ticket fails closed immediately on
    //        GET, Range GET, If-None-Match (no 304 leak), and HEAD without manual revocation.
    //    (c) Workspace B still reads the exact same CAS blob via FileService and FileHttp.
    // -------------------------------------------------------------------------
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "delete-a-shared".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(item_a_shared.clone()),
            }],
        })
        .await
        .expect("delete ws-a shared item");

    assert_all_file_rpcs_denied(&files_a, &shared_manifest.hash, "ws-a after Item delete").await;

    // Previously issued ticket_a must fail closed immediately before TTL expiry.
    let (status, body) =
        http_request(&http_a, &ep_a.base_url, Method::GET, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body.is_empty());
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_a.path,
        &[("range", "bytes=0-15")],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_a.path,
        &[("if-none-match", &ticket_a.etag)],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) =
        http_request(&http_a, &ep_a.base_url, Method::HEAD, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Workspace B continues to read the exact same CAS blob with both its existing ticket and new RPCs!
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_b_shared.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, _) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::HEAD,
        &ticket_b_shared.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        files_b
            .manifest(&shared_manifest.hash)
            .await
            .expect("ws-b manifest still succeeds"),
        shared_manifest
    );
    assert_eq!(
        files_b
            .chunk(&shared_manifest.hash, 0)
            .await
            .expect("ws-b chunk still succeeds"),
        shared_bytes[..CHUNK_SIZE]
    );
    let ticket_b_fresh = files_b
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("ws-b fresh open_read still succeeds");
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_b_fresh.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());

    // -------------------------------------------------------------------------
    // 4. Live revocation via ItemMutation::SetFile hash replacement on Workspace A
    //    while Workspace B keeps the old CAS hash.
    // -------------------------------------------------------------------------
    let ticket_a_v1 = files_a
        .open_read(&replaceable_v1.hash, 120)
        .await
        .expect("ws-a open_read v1");
    let ticket_b_v1 = files_b
        .open_read(&replaceable_v1.hash, 120)
        .await
        .expect("ws-b open_read v1");
    let (status, body) =
        http_request(&http_a, &ep_a.base_url, Method::GET, &ticket_a_v1.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), replaceable_v1_bytes.as_slice());

    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "replace-a-v1-with-v2".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(item_a_replace.clone()),
                file: ItemFile {
                    hash: replaceable_v2.hash.clone(),
                    size: replaceable_v2.size,
                    media_type: "application/octet-stream".into(),
                },
            }],
        })
        .await
        .expect("replace file hash in ws-a");

    // Workspace A loses access to v1 immediately on both FileHttp (GET & HEAD) and FileService.
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_a_v1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) =
        http_request(&http_a, &ep_a.base_url, Method::GET, &ticket_a_v1.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_all_file_rpcs_denied(
        &files_a,
        &replaceable_v1.hash,
        "ws-a old hash after SetFile",
    )
    .await;
    // New v2 is not yet marked locally Ready in ws-a, so it also fails closed until ready.
    assert_all_file_rpcs_denied(
        &files_a,
        &replaceable_v2.hash,
        "ws-a unready v2 after SetFile",
    )
    .await;
    owner
        .item_mark_local_ready(space_a.clone(), item_a_replace)
        .await
        .expect("mark v2 ready in ws-a");
    assert_eq!(
        files_a
            .manifest(&replaceable_v2.hash)
            .await
            .expect("ws-a v2 manifest after ready"),
        replaceable_v2
    );

    // Workspace B still reads v1 via existing ticket and FileService.
    let (status, body) =
        http_request(&http_b, &ep_b.base_url, Method::GET, &ticket_b_v1.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), replaceable_v1_bytes.as_slice());
    assert_eq!(
        files_b
            .manifest(&replaceable_v1.hash)
            .await
            .expect("ws-b v1 manifest"),
        replaceable_v1
    );

    // -------------------------------------------------------------------------
    // 5. Re-binding sanity check: restoring Workspace A's shared item allows NEW
    //    RPCs/tickets, while the previously rejected ticket_a stays dead.
    // -------------------------------------------------------------------------
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "restore-a-shared".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Restore {
                item: ItemRef::Id(item_a_shared),
            }],
        })
        .await
        .expect("restore ws-a shared item");

    // Previously evicted ticket stays dead even after restore.
    let (status, _) = http_request(&http_a, &ep_a.base_url, Method::GET, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) =
        http_request(&http_a, &ep_a.base_url, Method::HEAD, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Fresh ticket and RPCs succeed again.
    let ticket_a_rebound = files_a
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("ws-a open_read after restore");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_a_rebound.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_a_rebound.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    client_a.close().await;
    client_b.close().await;
    ep_a.close().await;
    ep_b.close().await;
    assert_eq!(store.pin_count(&shared_manifest.hash).unwrap(), 0);
    assert_eq!(store.pin_count(&replaceable_v1.hash).unwrap(), 0);
    assert_eq!(store.pin_count(&only_b_manifest.hash).unwrap(), 0);
    owner.close().await.expect("close owner");
}

#[tokio::test]
async fn ssh_loopback_workspace_file_auth_and_empty_scope_fail_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FileStore::open(dir.path().join("shared-cas")).expect("open shared CAS");
    let owner = Owner::open("sqlite::memory:").await.expect("open owner");
    owner.attach_files(store.clone()).expect("attach CAS");

    let shared_bytes = b"loopback-shared-cas-blob-payload-for-a-and-b".to_vec();
    let shared_manifest = import_blob(&dir, &store, "loopback-shared.bin", &shared_bytes);
    let only_b_bytes = b"loopback-workspace-b-only-blob".to_vec();
    let only_b_manifest = import_blob(&dir, &store, "loopback-b.bin", &only_b_bytes);

    let space_a = space("app-loop", "ws-a");
    let space_b = space("app-loop", "ws-b");
    let item_a = bind_ready_file(&owner, &space_a, "loop-a", "shared", &shared_manifest).await;
    let _item_b = bind_ready_file(&owner, &space_b, "loop-b", "shared", &shared_manifest).await;
    let _item_b_only =
        bind_ready_file(&owner, &space_b, "loop-b-only", "only-b", &only_b_manifest).await;

    // Start Workspace A and Workspace B on authenticated SSH/reverse-proxy loopback.
    let access_a = AccessConfig::new(TOKEN_A)
        .expect("access_a")
        .with_workspace_files(store.clone(), owner.clone(), "app-loop", "ws-a");
    let file_http_a = access_a.file_http().expect("file_http_a");
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let url_a = format!("http://{}", listener_a.local_addr().unwrap());
    let stop_a = CancellationToken::new();
    let server_a = tokio::spawn(lan::serve_ssh_loopback_service(
        listener_a,
        rpc::service(Handler::for_workspace(
            owner.clone(),
            false,
            "app-loop",
            "ws-a",
        )),
        stop_a.clone(),
        access_a,
    ));

    let access_b = AccessConfig::new(TOKEN_B)
        .expect("access_b")
        .with_workspace_files(store.clone(), owner.clone(), "app-loop", "ws-b");
    let file_http_b = access_b.file_http().expect("file_http_b");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let url_b = format!("http://{}", listener_b.local_addr().unwrap());
    let stop_b = CancellationToken::new();
    let server_b = tokio::spawn(lan::serve_ssh_loopback_service(
        listener_b,
        rpc::service(Handler::for_workspace(
            owner.clone(),
            false,
            "app-loop",
            "ws-b",
        )),
        stop_b.clone(),
        access_b,
    ));

    // Also start an invalid empty-workspace endpoint to confirm fail-closed construction.
    let empty_access = AccessConfig::new(TOKEN_A)
        .expect("empty_access")
        .with_files(LanFileAccess::for_workspace(
            store.clone(),
            owner.clone(),
            "app-loop",
            "",
        ));
    let empty_http = empty_access.file_http().expect("empty_http");
    let empty_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind empty");
    let empty_url = format!("http://{}", empty_listener.local_addr().unwrap());
    let empty_stop = CancellationToken::new();
    let empty_server = tokio::spawn(lan::serve_ssh_loopback_service(
        empty_listener,
        rpc::service(Handler::for_workspace(owner.clone(), false, "app-loop", "")),
        empty_stop.clone(),
        empty_access,
    ));

    let client_a = Client::authenticated_loopback(&url_a, TOKEN_A).expect("client_a");
    let (ta, ca) = client_a.connection().unwrap();
    let files_a = FileClient::new(ta, ca);

    let client_b = Client::authenticated_loopback(&url_b, TOKEN_B).expect("client_b");
    let (tb, cb) = client_b.connection().unwrap();
    let files_b = FileClient::new(tb, cb);

    let empty_client = Client::authenticated_loopback(&empty_url, TOKEN_A).expect("empty_client");
    let (te, ce) = empty_client.connection().unwrap();
    let empty_files = FileClient::new(te, ce);

    let plain_http = connectrpc::client::HttpClient::plaintext();

    // Empty workspace fails closed on FileService AND rejects unscoped direct FileHttp tickets.
    assert_all_file_rpcs_denied(&empty_files, &shared_manifest.hash, "empty workspace scope").await;
    let unscoped_ticket = empty_http
        .issue_read(&shared_manifest.hash, Duration::from_secs(60))
        .await
        .expect("direct unscoped ticket");
    let (status, _) = http_request(
        &plain_http,
        &empty_url,
        Method::GET,
        &unscoped_ticket.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Positive read on A & B, cross-workspace deny on A for only_b.
    let ticket_a = files_a
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("loopback ws-a open_read");
    let ticket_b = files_b
        .open_read(&shared_manifest.hash, 120)
        .await
        .expect("loopback ws-b open_read");
    let (status, body) = http_request(&plain_http, &url_a, Method::GET, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    assert_all_file_rpcs_denied(
        &files_a,
        &only_b_manifest.hash,
        "loopback ws-a reading ws-b",
    )
    .await;

    // Delete Workspace A's binding -> immediate revocation on loopback FileService + FileHttp GET/HEAD,
    // while Workspace B still reads the same CAS blob.
    owner
        .item_apply(ApplyItems {
            space: space_a,
            command_id: "loop-delete-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(item_a),
            }],
        })
        .await
        .expect("delete ws-a item");

    assert_all_file_rpcs_denied(
        &files_a,
        &shared_manifest.hash,
        "loopback ws-a after delete",
    )
    .await;
    let (status, _) = http_request(&plain_http, &url_a, Method::HEAD, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(&plain_http, &url_a, Method::GET, &ticket_a.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Workspace B still succeeds.
    let (status, body) = http_request(&plain_http, &url_b, Method::GET, &ticket_b.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, _) = http_request(&plain_http, &url_b, Method::HEAD, &ticket_b.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        files_b
            .manifest(&shared_manifest.hash)
            .await
            .expect("loopback ws-b manifest"),
        shared_manifest
    );

    // Unscoped ticket minted directly on Workspace B's FileHttp MUST also fail closed.
    let unscoped_b = file_http_b
        .issue_read(&shared_manifest.hash, Duration::from_secs(60))
        .await
        .expect("unscoped ticket on b");
    let (status, _) = http_request(&plain_http, &url_b, Method::GET, &unscoped_b.path, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    client_a.close().await;
    client_b.close().await;
    empty_client.close().await;
    stop_a.cancel();
    stop_b.cancel();
    empty_stop.cancel();
    tokio::time::timeout(WAIT, server_a)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, server_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, empty_server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(file_http_a.available_readers(), MAX_HTTP_READERS);
    assert_eq!(file_http_b.available_readers(), MAX_HTTP_READERS);
    assert_eq!(empty_http.available_readers(), MAX_HTTP_READERS);
    assert_eq!(store.pin_count(&shared_manifest.hash).unwrap(), 0);
    owner.close().await.expect("close owner");
}

#[tokio::test]
async fn shared_cas_selected_set_file_cannot_promote_other_workspace_blob_to_ready() {
    use futures::StreamExt;
    use weft_core::items::LocalFileStatus;
    use weft_storage::pairings::{PairingRecord, PairingRoute};

    let dir = tempfile::tempdir().expect("tempdir");

    // Remote peer serving ONLY Workspace A (does NOT hold Workspace B's secret blob).
    let remote_store = FileStore::open(dir.path().join("remote-cas")).expect("remote CAS");
    let remote_owner = Owner::open("sqlite::memory:").await.expect("remote owner");
    remote_owner
        .attach_files(remote_store.clone())
        .expect("attach remote CAS");
    let blob_a_bytes = b"workspace-a-legitimate-payload-bytes".to_vec();
    let blob_a = import_blob(&dir, &remote_store, "remote-a.bin", &blob_a_bytes);
    let space_a = space("app-cas", "ws-a");
    let space_b = space("app-cas", "ws-b");
    let _remote_item_a =
        bind_ready_file(&remote_owner, &space_a, "remote-seed-a", "a", &blob_a).await;
    let remote_ep = TlsWorkspaceEndpoint::start(
        remote_owner.clone(),
        remote_store.clone(),
        "app-cas",
        "ws-a",
        TOKEN_A,
    )
    .await;

    // Local node with a SHARED CAS serving BOTH Workspace A and Workspace B.
    let shared_store = FileStore::open(dir.path().join("local-shared-cas")).expect("shared CAS");
    let local_owner = Owner::open("sqlite::memory:").await.expect("local owner");
    local_owner
        .attach_files(shared_store.clone())
        .expect("attach shared CAS");

    // Workspace A legitimately has blob_a in shared CAS; Workspace B has blob_b in the SAME CAS.
    let local_a = import_blob(&dir, &shared_store, "local-a.bin", &blob_a_bytes);
    assert_eq!(local_a, blob_a);
    let blob_b_bytes = b"workspace-b-secret-blob-in-shared-cas".to_vec();
    let blob_b = import_blob(&dir, &shared_store, "local-b.bin", &blob_b_bytes);

    let item_a = bind_ready_file(&local_owner, &space_a, "local-seed-a", "a", &blob_a).await;
    let _item_b = bind_ready_file(&local_owner, &space_b, "local-seed-b", "b", &blob_b).await;

    // Save an enabled pairing for Workspace A pointing at the workspace-A-scoped remote peer.
    let pairing = PairingRecord {
        id: "peer-a".into(),
        app_id: space_a.app_id.clone(),
        workspace_id: space_a.workspace_id.clone(),
        base_url: remote_ep.base_url.clone(),
        trusted_cert_pem: remote_ep.cert_pem.clone(),
        bearer_token: TOKEN_A.into(),
        route: PairingRoute::Https,
        enabled: true,
    };
    local_owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(pairing)
                    .await
                    .map(|_| ())
                    .map_err(|error| weft_core::ConnectError::internal(error.to_string()))
            })
        })
        .await
        .expect("save pairing");

    // Select item_a so `selected = true` is persisted on (ws-a, item_a).
    local_owner
        .item_select_file(space_a.clone(), item_a.clone(), Some("peer-a".into()), true)
        .await
        .expect("select item_a");

    // Positive control: same-workspace dedup (a second selected item in ws-a pointing at
    // blob_a, which ws-a ALREADY holds alive & Ready) promotes offline to Ready.
    let dup_a = local_owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "create-dup-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "dup".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "dup-a".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blob_a.hash.clone(),
                    size: blob_a.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .expect("create dup_a")
        .created_items["dup"]
        .clone();
    local_owner
        .item_select_file(space_a.clone(), dup_a.clone(), Some("peer-a".into()), true)
        .await
        .expect("select dup_a");
    let mut dup_watch = local_owner.item_watch_file(space_a.clone(), dup_a.clone());
    tokio::time::timeout(WAIT, async {
        loop {
            let state = dup_watch.next().await.expect("watch").expect("state");
            if state.status == LocalFileStatus::Ready && state.hash == blob_a.hash {
                break;
            }
        }
    })
    .await
    .expect("same-workspace dedup must promote dup_a to Ready");
    drop(dup_watch);

    // Mount Workspace A and Workspace B LAN endpoints on the local node.
    let local_ep_a = TlsWorkspaceEndpoint::start(
        local_owner.clone(),
        shared_store.clone(),
        "app-cas",
        "ws-a",
        TOKEN_A,
    )
    .await;
    let local_ep_b = TlsWorkspaceEndpoint::start(
        local_owner.clone(),
        shared_store.clone(),
        "app-cas",
        "ws-b",
        TOKEN_B,
    )
    .await;
    let (client_a, files_a, _http_a) = local_ep_a.client(TOKEN_A);
    let (client_b, files_b, http_b) = local_ep_b.client(TOKEN_B);

    // Attack: Workspace A replaces already-selected `item_a`'s hash via remote `ItemService::apply`
    // (`SetFile`) to point at Workspace B's `blob_b` (which IS in the shared CAS on disk!).
    client_a
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "set-file-to-ws-b-hash".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(item_a.clone()),
                file: ItemFile {
                    hash: blob_b.hash.clone(),
                    size: blob_b.size,
                    media_type: "application/octet-stream".into(),
                },
            }],
        })
        .await
        .expect("remote SetFile in ws-a");

    // Wait for ItemFileRuntime to attempt processing (ws-a, item_a, blob_b); it MUST transition
    // to Failed (not Ready!) because ws-a does not own blob_b and peer-a denies blob_b.
    let mut watch_a = local_owner.item_watch_file(space_a.clone(), item_a.clone());
    let observed = tokio::time::timeout(WAIT, async {
        loop {
            let state = watch_a.next().await.expect("watch").expect("state");
            assert_ne!(
                state.status,
                LocalFileStatus::Ready,
                "shared CAS must NEVER promote ws-b's blob to Ready in ws-a"
            );
            if state.hash == blob_b.hash && state.status == LocalFileStatus::Failed {
                break state;
            }
        }
    })
    .await
    .expect("ItemFileRuntime must mark unauthorized shared CAS blob Failed");
    assert_eq!(observed.verified_bytes, 0);
    assert!(observed.selected);
    drop(watch_a);

    // Workspace A's LAN FileService & FileHttp reads for blob_b MUST fail closed.
    assert_all_file_rpcs_denied(
        &files_a,
        &blob_b.hash,
        "ws-a after SetFile on selected item pointing to ws-b shared CAS blob",
    )
    .await;

    // Workspace B still reads blob_b normally.
    assert_eq!(
        files_b.manifest(&blob_b.hash).await.expect("ws-b manifest"),
        blob_b
    );
    let ticket_b = files_b
        .open_read(&blob_b.hash, 60)
        .await
        .expect("ws-b open_read");
    let (status, body) = http_request(
        &http_b,
        &local_ep_b.base_url,
        Method::GET,
        &ticket_b.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), blob_b_bytes.as_slice());

    client_a.close().await;
    client_b.close().await;
    local_ep_a.close().await;
    local_ep_b.close().await;
    remote_ep.close().await;
    local_owner.close().await.expect("close local owner");
    remote_owner.close().await.expect("close remote owner");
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
    space: &ItemSpaceKey,
    scope_id: &str,
    target_key: &str,
    item_id: &str,
    output_hash: &str,
    canonical_id: &str,
) {
    use sea_orm::{ConnectionTrait, Statement, Value};
    let app_id = space.app_id.clone();
    let workspace_id = space.workspace_id.clone();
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

#[tokio::test]
async fn derived_lineage_revocation_and_unused_ticket_non_revival_on_direct_and_derived() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FileStore::open(dir.path().join("shared-cas")).expect("open CAS");
    let owner = Owner::open("sqlite::memory:").await.expect("open owner");
    owner.attach_files(store.clone()).expect("attach CAS");
    install_publication_tables(&owner).await;

    let orig_bytes = b"original-high-resolution-media-payload".to_vec();
    let orig_manifest = import_blob(&dir, &store, "orig.bin", &orig_bytes);
    let prev_bytes = b"derived-preview-thumbnail-payload".to_vec();
    let prev_manifest = import_blob(&dir, &store, "prev.bin", &prev_bytes);
    let alt_bytes = b"replacement-original-media-payload".to_vec();
    let alt_manifest = import_blob(&dir, &store, "alt.bin", &alt_bytes);
    let bad_prev_bytes = b"malformed-lineage-preview-payload".to_vec();
    let bad_prev_manifest = import_blob(&dir, &store, "bad-prev.bin", &bad_prev_bytes);
    let dual_bytes = b"blob-bound-by-both-direct-and-derived".to_vec();
    let dual_manifest = import_blob(&dir, &store, "dual.bin", &dual_bytes);

    let space_a = space("app-derive", "ws-a");
    let space_b = space("app-derive", "ws-b");

    // Seed Workspace A: original, derived preview, malformed derived preview, and dual-bound blob.
    let orig_a = bind_ready_file(&owner, &space_a, "a-orig", "orig", &orig_manifest).await;
    let prev_a = bind_ready_file(&owner, &space_a, "a-prev", "prev", &prev_manifest).await;
    let bad_prev_a =
        bind_ready_file(&owner, &space_a, "a-bad-prev", "bad", &bad_prev_manifest).await;
    let _direct_dual_a = bind_ready_file(
        &owner,
        &space_a,
        "a-dual-direct",
        "dual-direct",
        &dual_manifest,
    )
    .await;
    let derived_dual_a = bind_ready_file(
        &owner,
        &space_a,
        "a-dual-derived",
        "dual-derived",
        &dual_manifest,
    )
    .await;

    // Seed Workspace B with the exact same CAS blobs (original + derived preview).
    let _orig_b = bind_ready_file(&owner, &space_b, "b-orig", "orig", &orig_manifest).await;
    let prev_b = bind_ready_file(&owner, &space_b, "b-prev", "prev", &prev_manifest).await;

    let canonical_for_orig = serde_json::json!({
        "recipe_version": 1,
        "source": {
            "hash": orig_manifest.hash,
            "size": orig_manifest.size,
            "version": orig_manifest.hash,
        },
        "operation": { "kind": "thumbnail", "max_edge": 512 },
    })
    .to_string();

    record_derived_publication(
        &owner,
        &space_a,
        "scope-a",
        "key-a-prev",
        &prev_a,
        &prev_manifest.hash,
        &canonical_for_orig,
    )
    .await;
    record_derived_publication(
        &owner,
        &space_a,
        "scope-a",
        "key-a-bad",
        &bad_prev_a,
        &bad_prev_manifest.hash,
        "{\"not_a_valid_source\":true}",
    )
    .await;
    record_derived_publication(
        &owner,
        &space_a,
        "scope-a",
        "key-a-dual",
        &derived_dual_a,
        &dual_manifest.hash,
        &canonical_for_orig,
    )
    .await;
    record_derived_publication(
        &owner,
        &space_b,
        "scope-b",
        "key-b-prev",
        &prev_b,
        &prev_manifest.hash,
        &canonical_for_orig,
    )
    .await;

    let ep_a =
        TlsWorkspaceEndpoint::start(owner.clone(), store.clone(), "app-derive", "ws-a", TOKEN_A)
            .await;
    let ep_b =
        TlsWorkspaceEndpoint::start(owner.clone(), store.clone(), "app-derive", "ws-b", TOKEN_B)
            .await;
    let (client_a, files_a, http_a) = ep_a.client(TOKEN_A);
    let (client_b, files_b, http_b) = ep_b.client(TOKEN_B);

    // -------------------------------------------------------------------------
    // 1. Malformed derived canonical_id fails closed immediately.
    // -------------------------------------------------------------------------
    assert_all_file_rpcs_denied(
        &files_a,
        &bad_prev_manifest.hash,
        "malformed weft.media-derive canonical_id",
    )
    .await;

    // -------------------------------------------------------------------------
    // 2. P0-3 Direct File: unused ticket MUST NOT revive after revoke + rebind,
    //    while non-revoking metadata edits keep active tickets valid.
    // -------------------------------------------------------------------------
    let ticket_orig_1 = files_a
        .open_read(&orig_manifest.hash, 120)
        .await
        .expect("ws-a open_read orig");
    let ticket_orig_b = files_b
        .open_read(&orig_manifest.hash, 120)
        .await
        .expect("ws-b open_read orig");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_orig_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), orig_bytes.as_slice());

    // Non-revoking title & property edits must keep ticket_orig_1 valid!
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "non-revoking-meta-edit".into(),
            expected_version: None,
            mutations: vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(orig_a.clone()),
                    title: "renamed-orig".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(orig_a.clone()),
                    key: "rating".into(),
                    value: Some(5.into()),
                },
            ],
        })
        .await
        .expect("non-revoking edit");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_orig_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), orig_bytes.as_slice());

    // Revoke orig_a via Delete -> DO NOT access ticket_orig_1 during revocation -> Restore orig_a!
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p03-delete-orig-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("delete orig_a");
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p03-restore-orig-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Restore {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("restore orig_a");

    // Unused old ticket_orig_1 MUST NOT revive after delete + restore!
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_orig_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_orig_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Fresh ticket_orig_2 succeeds, and Workspace B's ticket_orig_b remained unaffected!
    let ticket_orig_2 = files_a
        .open_read(&orig_manifest.hash, 120)
        .await
        .expect("ws-a fresh open_read orig");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_orig_2.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), orig_bytes.as_slice());
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_orig_b.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), orig_bytes.as_slice());

    // Local Ready -> Failed -> Ready without touching ticket_orig_2 also prevents revival!
    let orig_a_for_fact = orig_a.clone();
    let space_a_for_fact = space_a.clone();
    let orig_hash_for_fact = orig_manifest.hash.clone();
    let orig_size_for_fact = orig_manifest.size;
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_record_file_fact(
                        &space_a_for_fact,
                        &orig_a_for_fact,
                        &weft_storage::items::LocalFileFact {
                            hash: orig_hash_for_fact,
                            size: orig_size_for_fact,
                            status: weft_core::items::LocalFileStatus::Failed,
                            verified_bytes: 0,
                        },
                        false,
                    )
                    .await
                    .map(|_| ())
                    .map_err(|_| weft_core::ConnectError::unavailable("record failed fact"))
            })
        })
        .await
        .expect("demote orig_a to Failed");
    owner
        .item_mark_local_ready(space_a.clone(), orig_a.clone())
        .await
        .expect("re-mark orig_a Ready");
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_orig_2.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // -------------------------------------------------------------------------
    // 3. P0-2 + P0-3 Derived Preview: live source revocation + unused ticket non-revival!
    // -------------------------------------------------------------------------
    assert_eq!(
        files_a
            .manifest(&prev_manifest.hash)
            .await
            .expect("ws-a preview manifest while source alive"),
        prev_manifest
    );
    let ticket_prev_1 = files_a
        .open_read(&prev_manifest.hash, 120)
        .await
        .expect("ws-a open_read prev");
    let ticket_prev_b = files_b
        .open_read(&prev_manifest.hash, 120)
        .await
        .expect("ws-b open_read prev");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    // Non-revoking metadata edits on BOTH orig_a and prev_a keep ticket_prev_1 valid!
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "non-revoking-prev-and-orig-meta".into(),
            expected_version: None,
            mutations: vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(orig_a.clone()),
                    title: "orig-edited-2".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(prev_a.clone()),
                    title: "prev-edited".into(),
                },
            ],
        })
        .await
        .expect("non-revoking edits");
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_prev_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Delete source Item `orig_a` while `prev_a` remains ALIVE & READY!
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p02-delete-source-orig-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("delete source orig_a");

    // Derived preview MUST immediately fail closed on FileService and existing FileHttp GET/HEAD!
    assert_all_file_rpcs_denied(
        &files_a,
        &prev_manifest.hash,
        "ws-a derived preview after source deleted",
    )
    .await;
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_prev_1.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Dual-bound blob (authorized by independent non-derived direct_dual_a) STILL succeeds!
    assert_eq!(
        files_a
            .manifest(&dual_manifest.hash)
            .await
            .expect("independent non-derived item still authorizes dual_manifest"),
        dual_manifest
    );

    // Workspace B's derived preview ticket and FileService remain 100% unaffected!
    let (status, body) = http_request(
        &http_b,
        &ep_b.base_url,
        Method::GET,
        &ticket_prev_b.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());
    assert_eq!(
        files_b
            .manifest(&prev_manifest.hash)
            .await
            .expect("ws-b prev manifest still succeeds"),
        prev_manifest
    );

    // Restore source `orig_a`, issue `ticket_prev_2`, then test unused derived ticket non-revival:
    // revoke source -> DO NOT ACCESS `ticket_prev_2` -> restore source -> `ticket_prev_2` MUST be 403!
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p02-restore-source-orig-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Restore {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("restore source orig_a");
    let ticket_prev_2 = files_a
        .open_read(&prev_manifest.hash, 120)
        .await
        .expect("ws-a open_read prev after source restore");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_2.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p03-delete-source-for-unused-prev".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("delete source orig_a");
    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p03-restore-source-for-unused-prev".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Restore {
                item: ItemRef::Id(orig_a.clone()),
            }],
        })
        .await
        .expect("restore source orig_a");

    // Unused derived ticket_prev_2 MUST NOT revive!
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_2.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_prev_2.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Fresh derived ticket_prev_3 succeeds, then SetFile replacing source orig_a immediately revokes it!
    let ticket_prev_3 = files_a
        .open_read(&prev_manifest.hash, 120)
        .await
        .expect("ws-a open_read prev 3");
    let (status, body) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_3.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    owner
        .item_apply(ApplyItems {
            space: space_a.clone(),
            command_id: "p02-replace-source-orig-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(orig_a),
                file: ItemFile {
                    hash: alt_manifest.hash,
                    size: alt_manifest.size,
                    media_type: "application/octet-stream".into(),
                },
            }],
        })
        .await
        .expect("replace source orig_a hash");
    assert_all_file_rpcs_denied(
        &files_a,
        &prev_manifest.hash,
        "ws-a derived preview after source SetFile replacement",
    )
    .await;
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::GET,
        &ticket_prev_3.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = http_request(
        &http_a,
        &ep_a.base_url,
        Method::HEAD,
        &ticket_prev_3.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    client_a.close().await;
    client_b.close().await;
    ep_a.close().await;
    ep_b.close().await;
    owner.close().await.expect("close owner");
}
