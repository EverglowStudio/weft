#![cfg(not(target_arch = "wasm32"))]
use std::{fs, time::Duration};
use weft_core::{
    CancellationToken,
    client::Client,
    files::{CHUNK_SIZE, FileError, FileStore, Manifest, fixed_file_remote},
    lan::{self, LanConfig},
    managed_files::ManagedFiles,
    service::Owner,
};

const TOKEN: &str = "fixed-file-contract-token-00000000000000000001";
const WAIT: Duration = Duration::from_secs(5);

struct Node {
    root: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
    bytes: Vec<u8>,
    url: String,
    cert: String,
    stop: CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Node {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::open(root.path().join("cas")).unwrap();
        let bytes = (0..CHUNK_SIZE * 2 + 11)
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>();
        fs::write(root.path().join("input"), &bytes).unwrap();
        let manifest = store.import_file(root.path().join("input")).unwrap();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert = cert.pem();
        let config = LanConfig::from_pem(
            cert.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )
        .unwrap()
        .with_files(lan::LanFileAccess::with_authorizers(
            store.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let server = tokio::spawn(lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(connectrpc::Router::new()),
            stop.clone(),
            config,
        ));
        Self {
            root,
            store,
            manifest,
            bytes,
            url,
            cert,
            stop,
            server,
        }
    }
    fn client(&self, token: &str) -> Client {
        Client::peer(&self.url, &self.cert, token).unwrap()
    }
    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn authenticated_fixed_remote_uses_real_cas_and_full_managed_transfer() {
    let node = Node::start().await;
    let client = node.client(TOKEN);
    let remote = fixed_file_remote(client.clone(), node.manifest.clone()).unwrap();
    assert_eq!(
        remote.manifest(&node.manifest.hash).await.unwrap(),
        node.manifest
    );
    let output = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(output.path().join("received")).unwrap());
    let path = files
        .download(remote, &node.manifest.hash)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(fs::read(&path).unwrap(), node.bytes);
    assert_eq!(
        files
            .open_reader(&node.manifest.hash)
            .await
            .unwrap()
            .manifest(),
        &node.manifest
    );
    assert_eq!(files.ready_path(&node.manifest.hash).await.unwrap(), path);
    let unauthenticated = node.client("incorrect-contract-token-0000000000000000");
    let denied = fixed_file_remote(unauthenticated.clone(), node.manifest.clone()).unwrap();
    assert!(matches!(
        denied.manifest(&node.manifest.hash).await,
        Err(FileError::Remote(_))
    ));
    unauthenticated.close().await;
    files.close().await.unwrap();
    client.close().await;
    node.close().await;
}

#[tokio::test]
async fn fixed_remote_rejects_wrong_identity_size_and_real_corrupt_content() {
    let node = Node::start().await;
    let client = node.client(TOKEN);
    let mut wrong = node.manifest.clone();
    wrong.size += 1;
    let remote = fixed_file_remote(client.clone(), wrong).unwrap();
    assert!(matches!(
        remote.manifest(&node.manifest.hash).await,
        Err(FileError::Integrity(_))
    ));
    let other = "a".repeat(64);
    assert!(matches!(
        remote.manifest(&other).await,
        Err(FileError::Integrity(_))
    ));
    assert!(matches!(
        remote.manifest_page(&other, 0).await,
        Err(FileError::Integrity(_))
    ));
    assert!(matches!(
        remote.chunk(&other, 0).await,
        Err(FileError::Integrity(_))
    ));
    assert!(
        fixed_file_remote(
            client.clone(),
            Manifest {
                hash: "../invalid".into(),
                size: 1
            }
        )
        .is_err()
    );
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    assert!(matches!(
        fixed_file_remote(Client::direct(owner.clone()), node.manifest.clone()),
        Err(FileError::Invalid(_))
    ));
    owner.close().await.unwrap();

    let source = node.store.ready_path(&node.manifest.hash).unwrap();
    let mut corrupted = node.bytes.clone();
    corrupted[0] ^= 1;
    fs::write(source, corrupted).unwrap();
    let target = FileStore::open(node.root.path().join("corrupt-target")).unwrap();
    let files = ManagedFiles::new(target.clone());
    let remote = fixed_file_remote(client.clone(), node.manifest.clone()).unwrap();
    assert!(
        files
            .download(remote, &node.manifest.hash)
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert!(target.ready_path(&node.manifest.hash).is_err());
    files.close().await.unwrap();
    client.close().await;
    node.close().await;
}

#[tokio::test]
async fn fixed_remote_client_close_interrupts_an_inflight_real_http_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let client = Client::http(&url).unwrap();
    let expected = Manifest {
        hash: "a".repeat(64),
        size: 1,
    };
    let remote = fixed_file_remote(client.clone(), expected.clone()).unwrap();
    let (accepted, observed) = tokio::sync::oneshot::channel();
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        accepted.send(()).unwrap();
        server_stop.cancelled().await;
        drop(stream);
    });
    let request = tokio::spawn(async move { remote.manifest(&expected.hash).await });
    tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
    client.close().await;
    assert!(matches!(
        tokio::time::timeout(WAIT, request).await.unwrap().unwrap(),
        Err(FileError::Cancelled)
    ));
    assert!(matches!(
        fixed_file_remote(
            client,
            Manifest {
                hash: "a".repeat(64),
                size: 1
            }
        ),
        Err(FileError::Cancelled)
    ));
    stop.cancel();
    server.await.unwrap();
}
