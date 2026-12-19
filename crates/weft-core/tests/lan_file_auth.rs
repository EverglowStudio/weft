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
