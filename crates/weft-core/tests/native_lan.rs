#![cfg(not(target_arch = "wasm32"))]
//! Real TCP/TLS and Connect dispatch, without replacing certificate verifiers or disabling hostname validation.
use bytes::Bytes;
use connectrpc::client::{ClientTransport, HttpClient};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::net::TcpListener;
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    ErrorCode,
    lan::{self, LanConfig},
    proto::weft::documents::v1::{DocumentKey, DocumentServiceClient, EditRequest},
    service::Owner,
    transport::Transport,
};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WRONG_TOKEN: &str = "1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const QUERY: &str = "/weft.documents.v1.DocumentService/Query";

fn document_key() -> DocumentKey {
    DocumentKey {
        app_id: "platform".into(),
        workspace_id: "lan".into(),
        document_id: "fixture".into(),
        ..Default::default()
    }
}

fn edit(id: &str, text: &str) -> EditRequest {
    EditRequest {
        key: Some(document_key()).into(),
        command_id: id.into(),
        text: text.into(),
        ..Default::default()
    }
}

fn identity(names: &[&str]) -> (String, String) {
    let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(
        names
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    (cert.pem(), signing_key.serialize_pem())
}

struct Node {
    url: String,
    cert: String,
    owner: Arc<Owner>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Node {
    async fn start(names: &[&str]) -> Self {
        let (cert, key) = identity(names);
        let config = LanConfig::from_pem(cert.as_bytes(), key.as_bytes(), TOKEN).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let stop = CancellationToken::new();
        let task = tokio::spawn(lan::serve_lan(
            listener,
            owner.clone(),
            stop.clone(),
            config,
        ));
        Self {
            url,
            cert,
            owner,
            stop,
            task,
        }
    }

    fn client(&self, cert: &str, token: &str) -> DocumentServiceClient<Transport> {
        let (http, config) = lan::client_config(&self.url, cert.as_bytes(), token).unwrap();
        DocumentServiceClient::new(Transport::Http(http), config)
    }

    async fn stop(self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(4), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(self.owner.stats.watches.load(Ordering::Relaxed), 0);
        self.owner.close().await.unwrap();
    }
}

async fn request(
    client: &HttpClient,
    url: &str,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder()
        .uri(format!("{url}{path}"))
        .method(method);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request
        .body(
            Full::new(Bytes::from_static(
                br#"{"appId":"platform","workspaceId":"lan","documentId":"fixture"}"#,
            ))
            .map_err(|never| match never {})
            .boxed(),
        )
        .unwrap();
    let response = tokio::time::timeout(Duration::from_secs(3), client.send(request))
        .await
        .unwrap()
        .unwrap();
    let (parts, body) = response.into_parts();
    (
        parts.status,
        parts.headers,
        body.collect().await.unwrap().to_bytes(),
    )
}

#[tokio::test]
async fn trusted_tls_token_share_owner_and_stream_then_stop() {
    let node = Node::start(&["127.0.0.1", "localhost"]).await;
    let client = node.client(&node.cert, TOKEN);
    let initial = client.query(document_key()).await.unwrap().into_owned();
    assert_eq!(
        initial.replica_id,
        node.owner
            .doc_query(document_key())
            .await
            .unwrap()
            .replica_id
    );
    let (http, config) = lan::client_config(
        &node.url.replace("127.0.0.1", "localhost"),
        node.cert.as_bytes(),
        TOKEN,
    )
    .unwrap();
    let by_name = DocumentServiceClient::new(Transport::Http(http), config);
    assert_eq!(
        by_name.query(document_key()).await.unwrap().into_owned(),
        initial
    );
    let mut watch = client.watch(document_key()).await.unwrap();
    assert_eq!(
        watch
            .message()
            .await
            .unwrap()
            .unwrap()
            .to_owned_message()
            .text,
        ""
    );
    let added = client
        .edit(edit("lan-edit", "7"))
        .await
        .unwrap()
        .into_owned();
    let visible = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let visible = watch.message().await.unwrap().unwrap().to_owned_message();
            // Document streams can repeat cached snapshots between commits.
            if visible.head > initial.head {
                break visible;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(visible.text, "7");
    assert_eq!(visible, *added.snapshot.as_option().unwrap());
    assert_eq!(
        node.owner.doc_query(document_key()).await.unwrap().text,
        "7"
    );
    // Server requests and database calls must be cleaned up even without explicitly closing long-lived streams.
    node.stop().await;
    drop(watch);
}

#[tokio::test]
async fn file_routes_share_tls_auth_and_document_owner() {
    use weft_core::files::{CHUNK_SIZE, FileClient, FileRemote, FileStore};
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let contents = vec![42; CHUNK_SIZE + 1];
    std::fs::write(&source, &contents).unwrap();
    let store = FileStore::open(root.path().join("files")).unwrap();
    let manifest = store.import_file(&source).unwrap();
    let (cert, key) = identity(&["127.0.0.1"]);
    let config = LanConfig::from_pem(cert.as_bytes(), key.as_bytes(), TOKEN)
        .unwrap()
        .with_files(store);
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let task = tokio::spawn(lan::serve_lan(
        listener,
        owner.clone(),
        stop.clone(),
        config,
    ));
    let (http, config) = lan::client_config(&url, cert.as_bytes(), TOKEN).unwrap();
    let files = FileClient::new(Transport::Http(http.clone()), config.clone());
    assert_eq!(files.manifest(&manifest.hash).await.unwrap(), manifest);
    let page = files.manifest_page(&manifest.hash, 0).await.unwrap();
    page.validate(&manifest, 0).unwrap();
    assert_eq!(page.chunk_hashes.len(), 2);
    assert_eq!(
        files.chunk(&manifest.hash, 0).await.unwrap(),
        contents[..CHUNK_SIZE]
    );
    assert_eq!(
        files.chunk(&manifest.hash, 1).await.unwrap(),
        contents[CHUNK_SIZE..]
    );
    let documents = DocumentServiceClient::new(Transport::Http(http), config);
    assert_eq!(
        documents
            .query(document_key())
            .await
            .unwrap()
            .into_owned()
            .replica_id,
        owner.doc_query(document_key()).await.unwrap().replica_id
    );
    let (http, config) = lan::client_config(&url, cert.as_bytes(), WRONG_TOKEN).unwrap();
    assert!(
        FileClient::new(Transport::Http(http), config)
            .manifest(&manifest.hash)
            .await
            .is_err()
    );
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn wrong_trust_wrong_ip_and_wrong_token_are_rejected() {
    let node = Node::start(&["127.0.0.1"]).await;
    let (wrong_cert, _) = identity(&["127.0.0.1"]);
    let wrong_trust = node.client(&wrong_cert, TOKEN);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), wrong_trust.query(document_key()))
            .await
            .unwrap()
            .is_err()
    );
    let wrong_token = node.client(&node.cert, WRONG_TOKEN);
    assert_eq!(
        wrong_token.query(document_key()).await.unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    assert_eq!(node.owner.doc_query(document_key()).await.unwrap().head, 0);
    node.stop().await;

    // Reject the certificate even if explicitly trusted when its SAN does not include the IP in the actual URL.
    let node = Node::start(&["different-device.example"]).await;
    let wrong_name = node.client(&node.cert, TOKEN);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), wrong_name.query(document_key()))
            .await
            .unwrap()
            .is_err()
    );
    node.stop().await;
}

#[tokio::test]
async fn every_rpc_needs_auth_and_lan_never_proxies() {
    let node = Node::start(&["127.0.0.1"]).await;
    let http = lan::http_client(&node.cert).unwrap();
    for path in [
        QUERY,
        "/unknown",
        "/weft.files.v1.FileService/Manifest",
        "/weft.files.v1.FileService/ManifestPage",
        "/weft.files.v1.FileService/DownloadChunk",
    ] {
        let (status, headers, body) = request(&http, &node.url, Method::POST, path, &[]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(headers["www-authenticate"], "Bearer");
        assert!(!String::from_utf8_lossy(&body).contains(TOKEN));
    }
    let authorization = format!("Bearer {TOKEN}");
    let (status, _, _) = request(
        &http,
        &node.url,
        Method::POST,
        QUERY,
        &[
            ("authorization", &authorization),
            ("x-weft-remote", "http://127.0.0.1:1"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = request(
        &http,
        &node.url,
        Method::POST,
        QUERY,
        &[
            ("authorization", &authorization),
            ("authorization", &authorization),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = request(&http, &node.url, Method::OPTIONS, QUERY, &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    node.stop().await;
}

#[tokio::test]
async fn browser_preflight_allows_authorization_but_not_remote_routing() {
    let node = Node::start(&["127.0.0.1"]).await;
    let http = lan::http_client(&node.cert).unwrap();
    let (status, headers, body) = request(
        &http,
        &node.url,
        Method::OPTIONS,
        QUERY,
        &[
            ("origin", "https://app.example"),
            ("access-control-request-method", "POST"),
            (
                "access-control-request-headers",
                "authorization, content-type, connect-protocol-version",
            ),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert_eq!(headers["access-control-allow-origin"], "*");
    let allowed = headers["access-control-allow-headers"].to_str().unwrap();
    assert!(allowed.split(", ").any(|name| name == "authorization"));
    assert!(!allowed.contains("x-weft-remote"));
    let (status, _, _) = request(
        &http,
        &node.url,
        Method::OPTIONS,
        QUERY,
        &[
            ("origin", "https://app.example"),
            ("access-control-request-method", "POST"),
            (
                "access-control-request-headers",
                "authorization, x-weft-remote",
            ),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let authorization = format!("Bearer {TOKEN}");
    let (status, headers, _) = request(
        &http,
        &node.url,
        Method::POST,
        QUERY,
        &[
            ("origin", "https://app.example"),
            ("authorization", &authorization),
            ("content-type", "application/json"),
            ("connect-protocol-version", "1"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["access-control-allow-origin"], "*");
    node.stop().await;
}

#[tokio::test]
async fn stop_cancels_incomplete_tls_handshake() {
    let node = Node::start(&["127.0.0.1"]).await;
    let stream = tokio::net::TcpStream::connect(node.url.strip_prefix("https://").unwrap())
        .await
        .unwrap();
    node.stop().await;
    drop(stream);
}

#[cfg(unix)]
#[tokio::test]
async fn uds_and_lan_reuse_the_same_owner() {
    let node = Node::start(&["127.0.0.1"]).await;
    let directory = tempfile::Builder::new()
        .prefix("weft-lan-")
        .tempdir_in("/tmp")
        .unwrap();
    let path = directory.path().join("owner.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let uds = tokio::spawn(weft_core::server::serve_unix(
        listener,
        node.owner.clone(),
        node.stop.clone(),
    ));
    let local = weft_core::client::Client::unix(path.to_str().unwrap()).unwrap();
    let receipt = local.doc_edit(edit("uds-edit", "11")).await.unwrap();
    let remote = node
        .client(&node.cert, TOKEN)
        .query(document_key())
        .await
        .unwrap()
        .into_owned();
    assert!(receipt.durable && receipt.applied);
    assert_eq!(remote, *receipt.snapshot.as_option().unwrap());
    assert_eq!(remote.text, "11");
    local.close().await;
    node.stop().await;
    uds.await.unwrap().unwrap();
}

#[test]
fn configuration_accepts_empty_ca_for_public_roots_and_rejects_invalid_pairing() {
    let (cert, key) = identity(&["127.0.0.1"]);
    assert!(lan::http_client("").is_ok());
    assert!(lan::http_client("not a certificate").is_err());
    assert!(lan::client_config("http://127.0.0.1:1234", cert.as_bytes(), TOKEN).is_err());
    assert!(lan::client_config("https://user@localhost/", cert.as_bytes(), TOKEN).is_err());
    assert!(LanConfig::from_pem(cert.as_bytes(), key.as_bytes(), "short").is_err());
    assert!(LanConfig::from_pem(cert.as_bytes(), b"bad key", TOKEN).is_err());
    assert!(LanConfig::from_pem(cert.as_bytes(), key.as_bytes(), &format!("{TOKEN}\r\n")).is_ok());
    let (_, wrong_key) = identity(&["127.0.0.1"]);
    assert!(LanConfig::from_pem(cert.as_bytes(), wrong_key.as_bytes(), TOKEN).is_err());
}
