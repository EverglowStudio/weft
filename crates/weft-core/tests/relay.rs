//! Real Connect HTTP transport backed by the platform Store; no application command interpretation.
#![cfg(not(target_arch = "wasm32"))]

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use weft_core::{CancellationToken, ErrorCode, client::Client, relay::*, service::Owner};

const WAIT: Duration = Duration::from_secs(10);

struct Node {
    owner: Arc<Owner>,
    client: Client,
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Node {
    async fn open(database: &str) -> Self {
        let owner = Owner::open(database).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::server::serve_tcp(
            listener,
            owner.clone(),
            Arc::new(|_, _| Ok(())),
            stop.clone(),
        ));
        let client = Client::http(&url).unwrap();
        Self {
            owner,
            client,
            url,
            stop,
            task,
        }
    }
    async fn close(self) {
        self.client.close().await;
        self.owner.close().await.unwrap();
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
fn target(namespace: &str) -> RelayTarget {
    RelayTarget {
        app_id: "aster".into(),
        workspace_id: namespace.into(),
        node_id: "execution-node".into(),
    }
}
fn envelope(target: &RelayTarget, id: &str, bytes: &[u8]) -> RelayEnvelope {
    RelayEnvelope::new(target.clone(), id.into(), vec![0, 255, 3], bytes.to_vec()).unwrap()
}
fn pull(target: &RelayTarget, after: u64, limit: u32) -> PullRelay {
    PullRelay {
        target: target.clone(),
        after,
        limit,
    }
}
fn ack(receipt: &RelayReceipt) -> AcknowledgeRelay {
    AcknowledgeRelay {
        command: receipt.command.clone(),
        revision: receipt.revision,
    }
}

async fn http_contract(database: &str) {
    let target = target(&uuid::Uuid::now_v7().to_string());
    let node = Node::open(database).await;
    let value = envelope(&target, "accepted", &[0, 255, 0, 42]);
    let receipt = node.client.relay_submit(value.clone()).await.unwrap();
    assert_eq!(
        node.client.relay_submit(value.clone()).await.unwrap(),
        receipt
    );
    assert_eq!(
        node.owner.relay_query(value.command.clone()).await.unwrap(),
        receipt
    );
    assert_eq!(
        node.client
            .relay_submit(envelope(&target, "accepted", b"conflict"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let late = envelope(&target, "withdraw-first", b"late");
    let tombstone = node
        .client
        .relay_withdraw(late.command.clone())
        .await
        .unwrap();
    assert!(tombstone.withdrawn);
    let other = RelayTarget {
        node_id: "unrelated".into(),
        ..target.clone()
    };
    assert!(
        node.client
            .relay_pull(pull(&other, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let first = node.client.relay_pull(pull(&target, 0, 1)).await.unwrap();
    assert_eq!(first.entries[0].payload, Some(value.payload.clone()));
    assert_eq!(first.entries[0].context, Some(value.context.clone()));
    assert_eq!(first.through, receipt.revision);
    assert!(first.has_more);
    node.close().await;

    let node = Node::open(database).await;
    assert_eq!(node.client.relay_submit(late).await.unwrap(), tombstone);
    assert_eq!(
        node.client.relay_pull(pull(&target, 0, 1)).await.unwrap(),
        first
    );
    let delivered = node.client.relay_acknowledge(ack(&receipt)).await.unwrap();
    assert_eq!(delivered.acknowledged_revision, receipt.revision);
    let withdrawn = node
        .client
        .relay_withdraw(value.command.clone())
        .await
        .unwrap();
    assert!(withdrawn.revision > tombstone.revision);
    assert_eq!(
        node.client.relay_acknowledge(ack(&receipt)).await.unwrap(),
        withdrawn
    );
    let updates = node
        .client
        .relay_pull(pull(&target, tombstone.revision, 64))
        .await
        .unwrap();
    assert_eq!(updates.entries.len(), 1);
    assert_eq!(updates.entries[0].receipt, withdrawn);
    assert!(updates.entries[0].context.is_none() && updates.entries[0].payload.is_none());
    node.client
        .relay_acknowledge(ack(&withdrawn))
        .await
        .unwrap();
    node.client
        .relay_acknowledge(ack(&tombstone))
        .await
        .unwrap();
    assert!(
        node.client
            .relay_pull(pull(&target, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(node.client.relay_submit(value).await.unwrap().withdrawn);
    node.close().await;
}

#[tokio::test]
async fn sqlite_http_durable_delivery_restart_withdrawal_and_target_contract() {
    let directory = tempfile::tempdir().unwrap();
    http_contract(&format!(
        "sqlite:{}",
        directory.path().join("relay.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL; initializes schema explicitly"]
async fn postgres_http_durable_delivery_restart_withdrawal_and_target_contract() {
    let database = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL database");
    Owner::migrate(&database).await.unwrap();
    http_contract(&database).await;
}

#[tokio::test]
async fn http_maximum_envelopes_paginate_without_advancing_past_excluded_bytes() {
    let node = Node::open("sqlite::memory:").await;
    let target = target("bytes");
    let mut receipts = Vec::new();
    for index in 0..5 {
        let value = RelayEnvelope::new(
            target.clone(),
            format!("large-{index}"),
            vec![index; MAX_RELAY_CONTEXT_BYTES],
            vec![index; MAX_RELAY_PAYLOAD_BYTES],
        )
        .unwrap();
        receipts.push(node.client.relay_submit(value).await.unwrap());
    }
    let first = node.client.relay_pull(pull(&target, 0, 64)).await.unwrap();
    assert_eq!(first.entries.len(), 3);
    assert_eq!(first.through, receipts[2].revision);
    assert!(first.has_more);
    let second = node
        .client
        .relay_pull(pull(&target, first.through, 64))
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 2);
    assert_eq!(second.through, receipts[4].revision);
    assert!(!second.has_more);
    for (index, entry) in first
        .entries
        .iter()
        .chain(second.entries.iter())
        .enumerate()
    {
        assert_eq!(
            entry.payload.as_deref(),
            Some(vec![index as u8; MAX_RELAY_PAYLOAD_BYTES].as_slice())
        );
    }
    node.close().await;
}

#[tokio::test]
async fn outbound_http_puller_waits_retries_unacked_pages_and_closes_pending_calls() {
    let node = Node::open("sqlite::memory:").await;
    let target = target("puller");
    let outbound = Client::http(&node.url).unwrap();
    let stats = outbound.stats.clone();
    let puller = Arc::new(RelayPuller::new(outbound, target.clone()).unwrap());
    let pending = tokio::spawn({
        let puller = puller.clone();
        async move { puller.next_page().await }
    });
    tokio::time::timeout(WAIT, async {
        while stats.calls.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let value = envelope(&target, "queued", b"opaque");
    let receipt = node.client.relay_submit(value).await.unwrap();
    let page = tokio::time::timeout(WAIT, pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(page.entries[0].receipt, receipt);
    assert_eq!(puller.next_page().await.unwrap(), page, "no implicit ACK");
    puller.acknowledge(ack(&receipt)).await.unwrap();

    let waiters: Vec<_> = (0..2)
        .map(|_| {
            let puller = puller.clone();
            tokio::spawn(async move { puller.next_page().await })
        })
        .collect();
    tokio::time::timeout(WAIT, async {
        while stats.calls.load(Ordering::Relaxed) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, puller.close()).await.unwrap();
    for waiter in waiters {
        assert_eq!(
            tokio::time::timeout(WAIT, waiter)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err()
                .code,
            ErrorCode::Canceled
        );
    }
    assert_eq!(stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        puller.next_page().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    node.close().await;
}

#[tokio::test]
async fn outbound_puller_close_cancels_an_http_response_that_never_arrives() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::http(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let stats = client.stats.clone();
    let puller = Arc::new(RelayPuller::new(client, target("held-response")).unwrap());
    let pending = tokio::spawn({
        let puller = puller.clone();
        async move { puller.next_page().await }
    });
    // Accept the actual outbound TCP connection but never send an HTTP response.
    let (socket, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, puller.close()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Canceled
    );
    assert_eq!(stats.calls.load(Ordering::Relaxed), 0);
    drop(socket);
}

#[tokio::test]
async fn closing_a_puller_preserves_unacknowledged_delivery_for_reconnect() {
    let node = Node::open("sqlite::memory:").await;
    let target = target("reconnect");
    let receipt = node
        .client
        .relay_submit(envelope(&target, "pending", b"preserve"))
        .await
        .unwrap();
    let puller = RelayPuller::new(Client::http(&node.url).unwrap(), target.clone()).unwrap();
    let page = puller.next_page().await.unwrap();
    puller.close().await;
    let reconnected = RelayPuller::new(Client::http(&node.url).unwrap(), target).unwrap();
    assert_eq!(reconnected.next_page().await.unwrap(), page);
    assert_eq!(
        node.client
            .relay_query(receipt.command)
            .await
            .unwrap()
            .acknowledged_revision,
        0
    );
    reconnected.close().await;
    node.close().await;
}

#[tokio::test]
async fn http_validates_untrusted_wire_digest_bounds_and_forbids_public_url_proxy() {
    use weft_core::proto::weft::relay::v1 as pb;
    let node = Node::open("sqlite::memory:").await;
    let target = target("wire");
    let value = envelope(&target, "wire", b"payload");
    let (transport, config) = node.client.connection().unwrap();
    let remote = pb::RelayServiceClient::new(transport, config);
    let mut wire: pb::RelayEnvelope = value.clone().into();
    wire.payload = b"altered".to_vec();
    assert_eq!(
        remote.submit(wire).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let mut wire: pb::RelayEnvelope = value.clone().into();
    wire.payload = vec![0; MAX_RELAY_PAYLOAD_BYTES + 1];
    assert_eq!(
        remote.submit(wire).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let mut wire: pb::RelayEnvelope = value.clone().into();
    wire.payload = vec![0; MAX_RELAY_MESSAGE_BYTES + 1];
    assert_eq!(
        remote.submit(wire).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let proxy = node.client.via_remote(&node.url).unwrap();
    assert_eq!(
        proxy.relay_submit(value.clone()).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        node.client
            .relay_query(value.command)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    proxy.close().await;
    node.close().await;
}
