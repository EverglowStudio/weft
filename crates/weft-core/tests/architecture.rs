use futures::StreamExt;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use uniffi_core::async_runtime::{self as rt, CallContext, CancellationToken};
use weft_core::{
    ErrorCode, client::Client, port::Endpoint, proto::weft::documents::v1::*, service::Owner,
};

fn key() -> DocumentKey {
    DocumentKey {
        app_id: "platform".into(),
        workspace_id: "architecture".into(),
        document_id: "fixture".into(),
        ..Default::default()
    }
}

fn edit(id: &str, version: &[PeerVersion], text: &str) -> EditRequest {
    EditRequest {
        key: Some(key()).into(),
        command_id: id.into(),
        expected_version: version.to_vec(),
        title: "Document transport fixture".into(),
        text: text.into(),
        ..Default::default()
    }
}

async fn assert_fixture(client: &Client, local: bool) {
    let initial = client.doc_query(key()).await.unwrap();
    assert_eq!(initial.head, 0);
    assert_eq!(initial.text, "");
    let request = edit("first", &initial.version, "9_007_199_254_740_993 🧵");
    let receipt = client.doc_edit(request.clone()).await.unwrap();
    assert!(receipt.durable && receipt.applied && !receipt.duplicate);
    let snapshot = receipt.snapshot.as_option().unwrap().clone();
    assert_eq!(snapshot.text, request.text);
    let duplicate = client.doc_edit(request.clone()).await.unwrap();
    assert!(duplicate.duplicate && duplicate.durable && duplicate.applied);
    assert_eq!(duplicate.snapshot, receipt.snapshot);
    assert_eq!(duplicate.sequence, receipt.sequence);
    assert_eq!(
        client
            .doc_edit(EditRequest {
                text: "conflict".into(),
                ..request
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        client
            .doc_edit(edit("", &snapshot.version, "invalid"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        client
            .doc_edit(edit("too-large", &snapshot.version, &"x".repeat(65_537)))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut watch = client.doc_watch(key());
    assert_eq!(watch.next().await.unwrap().unwrap(), snapshot);
    let added = client
        .doc_edit(edit("second", &snapshot.version, "second 📝"))
        .await
        .unwrap();
    let added = added.snapshot.as_option().unwrap();
    let visible = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let visible = watch.next().await.unwrap().unwrap();
            // Document streams may repeat their latest snapshot as a heartbeat.
            if visible.head >= added.head {
                break visible;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(visible, *added);
    drop(watch);
    let page = client
        .doc_page(PageRequest {
            key: Some(key()).into(),
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.head, 2);
    assert_eq!(page.updates.len(), 2);
    if local {
        assert_eq!(client.doc_rebuild(key()).await.unwrap(), *added);
    } else {
        assert_eq!(
            client.doc_rebuild(key()).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    assert_eq!(client.doc_query(key()).await.unwrap(), *added);
    let mut invalid = client.doc_watch(DocumentKey::default());
    assert_eq!(
        invalid.next().await.unwrap().unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert!(invalid.next().await.is_none());
}
async fn await_watches_zero(owner: &Owner) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while owner.stats.watches.load(Ordering::Relaxed) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn direct_receipts_errors_stream_lifetime() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    assert_fixture(&client, true).await;
    await_watches_zero(&owner).await;
    let mut watch = client.doc_watch(key());
    watch.next().await.unwrap().unwrap();
    assert!(client.close().await);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert!(watch.next().await.is_none());
    assert_eq!(owner.doc_query(key()).await.unwrap().head, 2);
    owner.close().await.unwrap();
}
struct Pair {
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
}
fn port_pair(owner: Arc<Owner>, generation: u32) -> Pair {
    let (caller, mut requests) = Endpoint::new(None, generation).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner), generation).unwrap();
    let server_weak = Arc::downgrade(&server);
    let caller_weak = Arc::downgrade(&caller);
    rt::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            let Some(server) = server_weak.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    });
    rt::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            let Some(caller) = caller_weak.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    Pair {
        caller,
        server,
        client,
    }
}
#[tokio::test]
async fn real_connect_over_bytes_and_cleanup_ack() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let pair = port_pair(owner.clone(), 7);
    let context = CallContext::new(CancellationToken::new());
    context
        .run(assert_fixture(&pair.client, true))
        .await
        .unwrap();
    context.wait_closed().await.unwrap();
    assert!(pair.caller.wait_idle().await);
    await_watches_zero(&owner).await;
    assert!(pair.caller.stats.sent.load(Ordering::Relaxed) > 15);
    assert_eq!(pair.caller.stats.buffered.load(Ordering::Relaxed), 0);
    assert!(pair.client.close().await);
    assert!(pair.caller.close().await);
    assert!(pair.server.stats.closed.load(Ordering::Relaxed));
    owner.close().await.unwrap();
}
#[tokio::test]
async fn byte_transport_backpressure_cancel_and_peer_loss() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let pair = port_pair(owner.clone(), 11);
    let mut watch = pair.client.doc_watch(key());
    watch.next().await.unwrap().unwrap();
    for i in 0..100 {
        let current = owner.doc_query(key()).await.unwrap();
        owner
            .doc_edit(edit(&format!("b{i}"), &current.version, &i.to_string()))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(pair.caller.stats.buffered.load(Ordering::Relaxed) <= 32_768);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 1);
    assert!(pair.client.close().await);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(pair.caller.stats.buffered.load(Ordering::Relaxed), 0);
    drop(watch);
    pair.caller.peer_lost();
    assert!(!pair.caller.close().await);
    pair.server.peer_lost();
    owner.close().await.unwrap();
}
#[tokio::test]
async fn generation_filter_and_admission_limit() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut bytes) = Endpoint::new(None, 40).unwrap();
    let client = Client::port(caller.clone());
    let call = tokio::spawn(async move { client.doc_query(key()).await });
    let request = bytes.recv().await.unwrap();
    let (server, _) = Endpoint::new(Some(owner.clone()), 41).unwrap();
    server.receive(request).unwrap();
    assert_eq!(server.stats.stale.load(Ordering::Relaxed), 1);
    assert_eq!(server.active_calls(), 0);
    caller.peer_lost();
    assert_eq!(
        call.await.unwrap().unwrap_err().code,
        ErrorCode::Unavailable
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_http_and_unix_use_same_dispatcher() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let stop = CancellationToken::new();
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", tcp.local_addr().unwrap());
    let owner2 = owner.clone();
    let stop2 = stop.clone();
    let server = tokio::spawn(async move {
        weft_core::server::serve_tcp(tcp, owner2, stop2)
            .await
            .unwrap();
    });
    let client = Client::http(&url).unwrap();
    assert_fixture(&client, false).await;
    assert!(!client.close().await); // Connect HTTP provides no peer cleanup ACK.
    await_watches_zero(&owner).await;
    #[cfg(unix)]
    {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("weft.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let owner2 = owner.clone();
        let stop2 = stop.clone();
        let task = tokio::spawn(async move {
            weft_core::server::serve_unix(listener, owner2, stop2)
                .await
                .unwrap();
        });
        let client = Client::unix(path.to_str().unwrap()).unwrap();
        let current = client.doc_query(key()).await.unwrap();
        assert_eq!(current.head, 2);
        let receipt = client
            .doc_edit(edit("uds", &current.version, "unix"))
            .await
            .unwrap();
        assert_eq!(receipt.snapshot.as_option().unwrap().head, 3);
        let mut stream = client.doc_watch(key());
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            *receipt.snapshot.as_option().unwrap()
        );
        drop(stream);
        let mut stream = client.doc_watch(DocumentKey::default());
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        drop(stream);
        client.close().await;
        stop.cancel();
        task.await.unwrap();
    }
    stop.cancel();
    server.await.unwrap();
    owner.close().await.unwrap();
}
#[tokio::test]
async fn port_owner_routes_remote_generated_http_client() {
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let remote = Owner::open("sqlite::memory:").await.unwrap();
    let stop = CancellationToken::new();
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", tcp.local_addr().unwrap());
    let remote2 = remote.clone();
    let stop2 = stop.clone();
    let server = tokio::spawn(async move {
        weft_core::server::serve_tcp(tcp, remote2, stop2)
            .await
            .unwrap();
    });
    let pair = port_pair(local.clone(), 4);
    let routed = pair.client.via_remote(&url).unwrap();
    let context = CallContext::new(CancellationToken::new());
    context.run(assert_fixture(&routed, false)).await.unwrap();
    context.wait_closed().await.unwrap();
    assert_eq!(local.doc_query(key()).await.unwrap().head, 0);
    assert_eq!(remote.doc_query(key()).await.unwrap().head, 2);
    assert_ne!(
        local.doc_query(key()).await.unwrap().replica_id,
        remote.doc_query(key()).await.unwrap().replica_id
    );
    assert!(pair.caller.close().await);
    stop.cancel();
    server.await.unwrap();
    local.close().await.unwrap();
    remote.close().await.unwrap();
}

#[tokio::test]
async fn byte_transport_rejects_ninth_concurrent_call() {
    let (endpoint, mut frames) = Endpoint::new(None, 91).unwrap();
    let client = Client::port(endpoint.clone());
    let mut calls = Vec::new();
    for _ in 0..8 {
        let client = client.clone();
        calls.push(tokio::spawn(async move { client.doc_query(key()).await }));
        frames.recv().await.unwrap();
    }
    assert_eq!(endpoint.active_calls(), 8);
    assert_eq!(
        client.doc_query(key()).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    endpoint.peer_lost();
    for call in calls {
        assert_eq!(
            call.await.unwrap().unwrap_err().code,
            ErrorCode::Unavailable
        );
    }
    assert_eq!(endpoint.active_calls(), 0);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert!(!endpoint.close().await);
}

#[tokio::test]
async fn forced_loss_during_managed_stream_cleanup_is_unacknowledged_not_panic() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let pair = port_pair(owner.clone(), 63);
    let context = CallContext::new(CancellationToken::new());
    context
        .run(async {
            let mut stream = pair.client.doc_watch(key());
            stream.next().await.unwrap().unwrap();
            pair.caller.peer_lost();
            pair.server.peer_lost();
            drop(stream);
        })
        .await
        .unwrap();
    context.wait_closed().await.unwrap();
    assert!(!pair.client.close().await);
    assert!(!pair.caller.close().await);
    assert_eq!(pair.caller.stats.buffered.load(Ordering::Relaxed), 0);
    assert_eq!(pair.client.stats.watches.load(Ordering::Relaxed), 0);
    await_watches_zero(&owner).await;
    owner.close().await.unwrap();
}
