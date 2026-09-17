use futures::StreamExt;
use std::{sync::atomic::Ordering, time::Duration};
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{ErrorCode, client::Client, proto::weft::v1::ReplicaAddRequest, service::Owner};

async fn watches(owner: &Owner, count: u32) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while owner.stats.watches.load(Ordering::Relaxed) != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_proxy_owner_shares_three_upstreams_and_releases_the_last_reader() {
    let remote = Owner::open("sqlite::memory:").await.unwrap();
    let proxy = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp(
        listener,
        remote.clone(),
        stop.clone(),
    ));
    let mut clients = Vec::new();
    let mut counters = Vec::new();
    let mut replicas = Vec::new();
    let mut syncs = Vec::new();
    for _ in 0..4 {
        let client = Client::direct(proxy.clone()).via_remote(&url).unwrap();
        let mut counter = client.watch(0, 0);
        let mut replica = client.replica_watch("same-workspace");
        let mut sync = client.sync_watch("same-workspace");
        assert_eq!(counter.next().await.unwrap().unwrap().value, 0);
        assert_eq!(replica.next().await.unwrap().unwrap().total, "0");
        assert_eq!(sync.next().await.unwrap().unwrap().phase, "Offline");
        clients.push(client);
        counters.push(counter);
        replicas.push(replica);
        syncs.push(sync);
    }
    // The four downstream clients' 12 logical streams use only three remote producers; each client still counts its own three streams.
    watches(&remote, 3).await;
    for client in &clients {
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 3);
    }

    let mut finite = clients[0].watch(0, 1);
    assert!(finite.next().await.unwrap().is_ok());
    assert_eq!(
        finite.next().await.unwrap().unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    assert!(finite.next().await.is_none());
    let mut deadline = clients[0].watch(40, 0);
    assert!(deadline.next().await.unwrap().is_ok());
    assert_eq!(
        deadline.next().await.unwrap().unwrap_err().code,
        ErrorCode::DeadlineExceeded
    );
    drop(deadline);
    drop(finite);
    watches(&remote, 3).await;

    let mut other = clients[0].replica_watch("other-workspace");
    assert_eq!(other.next().await.unwrap().unwrap().total, "0");
    watches(&remote, 4).await;
    drop(other);
    watches(&remote, 3).await;

    assert!(!clients[0].close().await); // Remote HTTP provides no cleanup ACK.
    assert!(counters[0].next().await.is_none());
    watches(&remote, 3).await;
    clients[1].add("shared-counter".into(), 7).await.unwrap();
    clients[1]
        .replica_add("same-workspace", "shared-fact".into(), 11)
        .await
        .unwrap();
    for n in 1..4 {
        assert_eq!(counters[n].next().await.unwrap().unwrap().value, 7);
        assert_eq!(replicas[n].next().await.unwrap().unwrap().total, "11");
    }
    for client in &clients {
        client.close().await;
    }
    watches(&remote, 0).await;

    // After all downstream clients leave, modify the remote and resubscribe; do not replay stale snapshots from the retired producer.
    remote
        .replica_add(ReplicaAddRequest {
            workspace_id: "same-workspace".into(),
            operation_id: "while-away".into(),
            delta: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    let reopened = Client::direct(proxy.clone()).via_remote(&url).unwrap();
    let mut fresh = reopened.replica_watch("same-workspace");
    assert_eq!(fresh.next().await.unwrap().unwrap().total, "16");
    watches(&remote, 1).await;
    proxy.close().await.unwrap();
    assert!(fresh.next().await.is_none());
    watches(&remote, 0).await;
    let mut retired = reopened.replica_watch("same-workspace");
    assert!(retired.next().await.unwrap().is_err());
    reopened.close().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    remote.close().await.unwrap();
}
