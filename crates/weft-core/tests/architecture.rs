use futures::StreamExt;
use rust_runtime::{self as rt, CallContext, CancellationToken};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use weft_core::{ErrorCode, client::Client, items::*, port::Endpoint, service::Owner};

mod support;
fn key() -> ItemSpaceKey {
    support::space("architecture")
}
async fn assert_fixture(client: &Client, local: bool) -> ItemBodyKey {
    let key = support::create_document(client, &key(), "create").await;
    let initial = client.item_body_get(key.clone()).await.unwrap();
    assert_eq!(initial.state.head, 1);
    assert_eq!(initial.text.as_deref(), Some(""));
    assert!(!initial.state.selected);
    if local {
        let selected = client
            .item_body_select(SelectItemBody {
                key: key.clone(),
                selected: true,
            })
            .await
            .unwrap();
        assert!(selected.selected);
        assert_eq!(selected.applied_version, initial.state.applied_version);
    }
    let request = support::edit(
        &key,
        "first",
        Some(initial.state.applied_version.clone()),
        "9_007_199_254_740_993 🧵",
    );
    let receipt = client.item_body_edit(request.clone()).await.unwrap();
    assert!(receipt.receipt.durable && receipt.receipt.applied && !receipt.receipt.duplicate);
    let snapshot = receipt.snapshot.clone();
    assert_eq!(snapshot.text.as_deref(), Some(request.text.as_str()));
    let duplicate = client.item_body_edit(request.clone()).await.unwrap();
    assert!(duplicate.receipt.duplicate && duplicate.receipt.durable && duplicate.receipt.applied);
    assert_eq!(duplicate.snapshot, receipt.snapshot);
    assert_eq!(duplicate.receipt.sequence, receipt.receipt.sequence);
    assert_eq!(
        client
            .item_body_edit(EditItemBody {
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
            .item_body_edit(support::edit(
                &key,
                "",
                Some(snapshot.state.applied_version.clone()),
                "invalid"
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        client
            .item_body_edit(support::edit(
                &key,
                "too-large",
                Some(snapshot.state.applied_version.clone()),
                &"x".repeat(MAX_ITEM_BODY_BYTES + 1)
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut watch = client.item_body_watch(key.clone());
    assert_eq!(watch.next().await.unwrap().unwrap(), snapshot);
    let added = client
        .item_body_edit(support::edit(
            &key,
            "second",
            Some(snapshot.state.applied_version),
            "second 📝",
        ))
        .await
        .unwrap()
        .snapshot;
    let visible = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let visible = watch.next().await.unwrap().unwrap();
            if visible.state.head >= added.state.head {
                break visible;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(visible, added);
    drop(watch);
    let page = support::bodies(client, &key).await;
    assert_eq!(page.state.head, 3);
    assert_eq!(page.entries.len(), 3);
    if local {
        assert_eq!(client.item_body_rebuild(key.clone()).await.unwrap(), added);
    } else {
        assert_eq!(
            client
                .item_body_rebuild(key.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    }
    assert_eq!(client.item_body_get(key.clone()).await.unwrap(), added);
    let mut invalid = client.item_body_watch(ItemBodyKey {
        space: key.space.clone(),
        item_id: String::new(),
    });
    assert_eq!(
        invalid.next().await.unwrap().unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert!(invalid.next().await.is_none());
    key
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
    let body = assert_fixture(&client, true).await;
    await_watches_zero(&owner).await;
    let mut watch = client.item_watch(key());
    watch.next().await.unwrap().unwrap();
    assert!(client.close().await);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert!(watch.next().await.is_none());
    assert_eq!(owner.item_body_get(body).await.unwrap().state.head, 3);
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
    drop(rt::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            let Some(server) = server_weak.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    }));
    drop(rt::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            let Some(caller) = caller_weak.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    }));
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
    let mut watch = pair.client.item_watch(key());
    watch.next().await.unwrap().unwrap();
    let body = support::create_document(&pair.client, &key(), "backpressure").await;
    for i in 0..100 {
        let current = owner.item_state(key()).await.unwrap();
        owner
            .item_apply(ApplyItems {
                space: key(),
                command_id: format!("b{i}"),
                expected_version: Some(current.applied_version),
                mutations: vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(body.item_id.clone()),
                    title: i.to_string(),
                }],
            })
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while pair.caller.stats.buffered.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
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
    let call = tokio::spawn(async move { client.item_state(key()).await });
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
        weft_core::server::serve_tcp(tcp, owner2, Arc::new(|_, _| Ok(())), stop2)
            .await
            .unwrap();
    });
    let client = Client::http(&url).unwrap();
    let body = assert_fixture(&client, false).await;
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
        let client = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            let client = Client::unix(path.to_str().unwrap()).unwrap();
            assert!(tokio::runtime::Handle::try_current().is_err());
            client
        })
        .join()
        .unwrap();
        let current = client.item_body_get(body.clone()).await.unwrap();
        assert_eq!(current.state.head, 3);
        let receipt = client
            .item_body_edit(support::edit(
                &body,
                "uds",
                Some(current.state.applied_version),
                "unix",
            ))
            .await
            .unwrap();
        assert_eq!(receipt.snapshot.state.head, 4);
        let mut stream = client.item_body_watch(body.clone());
        assert_eq!(stream.next().await.unwrap().unwrap(), receipt.snapshot);
        drop(stream);
        let mut stream = client.item_body_watch(ItemBodyKey {
            space: key(),
            item_id: String::new(),
        });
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
        weft_core::server::serve_tcp(tcp, remote2, Arc::new(|_, _| Ok(())), stop2)
            .await
            .unwrap();
    });
    let pair = port_pair(local.clone(), 4);
    let routed = pair.client.via_remote(&url).unwrap();
    let context = CallContext::new(CancellationToken::new());
    context.run(assert_fixture(&routed, false)).await.unwrap();
    context.wait_closed().await.unwrap();
    // Routing a clone must leave the original client directed at its local Owner.
    assert_eq!(pair.client.item_state(key()).await.unwrap().head, 0);
    assert_eq!(routed.item_state(key()).await.unwrap().head, 1);
    assert_eq!(local.item_state(key()).await.unwrap().head, 0);
    assert_eq!(remote.item_state(key()).await.unwrap().head, 1);
    assert_ne!(
        local.item_state(key()).await.unwrap().peer_id,
        remote.item_state(key()).await.unwrap().peer_id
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
        calls.push(tokio::spawn(async move { client.item_state(key()).await }));
        frames.recv().await.unwrap();
    }
    assert_eq!(endpoint.active_calls(), 8);
    assert_eq!(
        client.item_state(key()).await.unwrap_err().code,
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
            let mut stream = pair.client.item_watch(key());
            stream.next().await.unwrap().unwrap();
            pair.caller.peer_lost();
            pair.server.peer_lost();
            drop(stream);
        })
        .await
        .unwrap();
    context.wait_closed().await.unwrap();
    assert!(matches!(
        context.wait_cleanup().await,
        Err(rt::CleanupFailure::Reported(error))
            if error.downcast_ref::<weft_core::ConnectError>().unwrap().code == ErrorCode::Unavailable
    ));
    assert!(!pair.client.close().await);
    assert!(!pair.caller.close().await);
    assert_eq!(pair.caller.stats.buffered.load(Ordering::Relaxed), 0);
    assert_eq!(pair.client.stats.watches.load(Ordering::Relaxed), 0);
    await_watches_zero(&owner).await;
    owner.close().await.unwrap();
}
