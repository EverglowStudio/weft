//! Actual HTTP protobuf/JSON and MessagePort contracts for structured Item bodies.
#![cfg(not(target_arch = "wasm32"))]
mod support;
use buffa::Message;
use bytes::Bytes;
use connectrpc::client::{ClientConfig, HttpClient};
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tower::ServiceExt;
use weft_core::{
    CancellationToken,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    port::Endpoint,
    proto::weft::items::v1 as pb,
    rpc,
    service::Owner,
};

const TOKEN: &str = "structured-body-test-token-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(30);
fn wire_key(key: &ItemBodyKey) -> pb::BodyKey {
    pb::BodyKey {
        space: Some(pb::ItemSpaceKey {
            app_id: key.space.app_id.clone(),
            workspace_id: key.space.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        item_id: key.item_id.clone(),
        ..Default::default()
    }
}
async fn message(client: &Client) -> ItemBodyKey {
    let space = support::space(&uuid::Uuid::now_v7().to_string());
    let result = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "create".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "message".into(),
                kind: ItemContentKind::Structured,
                types: vec!["weft:message".into()],
                title: "turn".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    ItemBodyKey {
        space,
        item_id: result.created_items["message"].clone(),
    }
}
fn set(text: String) -> ItemBodyMutation {
    ItemBodyMutation::MapSet {
        path: vec![],
        key: "output".into(),
        value: ItemBodyValue::Text(text),
    }
}
fn nonrepeating_text(bytes: usize) -> String {
    let mut n = 0x9e3779b97f4a7c15u64;
    (0..bytes / 4)
        .map(|_| {
            n ^= n << 13;
            n ^= n >> 7;
            n ^= n << 17;
            char::from_u32(0x10000 + (n % 0x100000) as u32).unwrap()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn structured_http_json_watch_protobuf_replication_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", dir.path().join("target.db").display());
    let owner = Owner::open(&database).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        owner.clone(),
        Arc::new(|_, _| Ok(())),
        stop.clone(),
        AccessConfig::new(TOKEN).unwrap(),
    ));
    let http = Client::authenticated_loopback(&url, TOKEN).unwrap();
    let key = message(&http).await;
    assert_eq!(
        http.item_get(GetItem {
            space: key.space.clone(),
            item_id: key.item_id.clone()
        })
        .await
        .unwrap()
        .summary
        .kind,
        ItemContentKind::Structured
    );
    let text = nonrepeating_text(1024 * 1024);
    let json = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}"))
            .with_default_max_message_size(MAX_ITEM_BODY_JSON_MESSAGE),
    );
    let request = pb::BodyMutateRequest {
        key: Some(wire_key(&key)).into(),
        command_id: "json".into(),
        mutations_json: serde_json::to_string(&vec![set(text.clone())]).unwrap(),
        ..Default::default()
    };
    let response = json
        .body_mutate(request.clone())
        .await
        .unwrap()
        .into_owned();
    let result: ItemBodyMutationResult = response.try_into().unwrap();
    let expected = ItemBodyValue::Map([(String::from("output"), ItemBodyValue::Text(text))].into());
    assert_eq!(result.snapshot.structured, Some(expected));
    assert_eq!(
        http.item_body_get(key.clone()).await.unwrap(),
        result.snapshot
    );
    let retry: ItemBodyMutationResult = json
        .body_mutate(request)
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert!(retry.receipt.duplicate);
    let mut watch = json.body_watch(wire_key(&key)).await.unwrap();
    let watched: ItemBodySnapshot = tokio::time::timeout(WAIT, watch.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message()
        .try_into()
        .unwrap();
    assert_eq!(watched, result.snapshot);
    drop(watch);

    // Valid document text reaches 24 MiB on the JSON wire after escaping; it must
    // pass the body-specific codec limit in both directions, including a watch.
    let document = support::create_document(&http, &key.space, "escaped-document").await;
    let escaped = pb::BodyEditRequest {
        key: Some(wire_key(&document)).into(),
        command_id: "controls".into(),
        text: "\u{0001}".repeat(MAX_ITEM_BODY_BYTES),
        ..Default::default()
    };
    let encoded = serde_json::to_vec(&escaped).unwrap();
    assert!(
        encoded.len() > MAX_ITEM_BODY_PROTO_MESSAGE && encoded.len() < MAX_ITEM_BODY_JSON_MESSAGE
    );
    let escaped_result: ItemBodyMutationResult = json
        .body_edit(escaped)
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    let fetched: ItemBodySnapshot = json
        .body_get(wire_key(&document))
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(fetched, escaped_result.snapshot);
    let mut escaped_watch = json.body_watch(wire_key(&document)).await.unwrap();
    let observed: ItemBodySnapshot = tokio::time::timeout(WAIT, escaped_watch.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message()
        .try_into()
        .unwrap();
    assert_eq!(observed, fetched);
    let heartbeat = tokio::time::timeout(WAIT, escaped_watch.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(
        heartbeat.encode_to_vec().len(),
        0,
        "unchanged JSON body must not be retransmitted"
    );
    drop(escaped_watch);

    let replica = Owner::open("sqlite::memory:").await.unwrap();
    let replica_client = Client::direct(replica.clone());
    support::copy_organization(&http, &replica_client, &key.space).await;
    let mut after = 0;
    loop {
        let page = http
            .item_body_page(PageItemBody {
                key: key.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        if page.entries.is_empty() {
            break;
        }
        replica_client
            .item_body_import_many(support::imports(&key, &page.entries))
            .await
            .unwrap();
        after = page.through;
    }
    assert_eq!(
        replica.item_body_get(key.clone()).await.unwrap().structured,
        result.snapshot.structured
    );
    let delta = MutateItemBody {
        key: key.clone(),
        command_id: "delta".into(),
        expected_version: Some(result.snapshot.state.applied_version),
        mutations: vec![ItemBodyMutation::TextInsert {
            path: vec![ItemBodyPathSegment::Key("output".into())],
            index: 0,
            text: "增量🦀".into(),
        }],
    };
    let changed = http.item_body_mutate(delta).await.unwrap();
    let page = http
        .item_body_page(PageItemBody {
            key: key.clone(),
            after,
            limit: 64,
        })
        .await
        .unwrap();
    assert!(
        page.entries
            .iter()
            .map(|entry| entry.bytes.len())
            .sum::<usize>()
            < 4096,
        "small edit must remain a CRDT delta"
    );
    replica_client
        .item_body_import_many(support::imports(&key, &page.entries))
        .await
        .unwrap();
    assert_eq!(
        replica.item_body_get(key.clone()).await.unwrap().structured,
        changed.snapshot.structured
    );
    replica_client.close().await;
    replica.close().await.unwrap();
    http.close().await;
    drop(json);
    stop.cancel();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();
    let reopened = Owner::open(&database).await.unwrap();
    assert_eq!(reopened.item_body_get(key).await.unwrap(), changed.snapshot);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn escaped_eight_mib_projection_crosses_old_limit_over_port_and_frames_remain_bounded() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut requests) = Endpoint::new(None, 203).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner.clone()), 203).unwrap();
    let server_weak = Arc::downgrade(&server);
    let caller_weak = Arc::downgrade(&caller);
    let largest = Arc::new(AtomicUsize::new(0));
    let seen = largest.clone();
    let request_pump = tokio::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            let Some(server) = server_weak.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    });
    let response_pump = tokio::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            seen.fetch_max(bytes.len(), Ordering::Relaxed);
            let Some(caller) = caller_weak.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    let key = message(&client).await;
    // Each input character uses six bytes in the projection and seven in outer JSON.
    let text = "\u{0001}".repeat((MAX_ITEM_BODY_PROJECTION_BYTES - 512) / 6);
    let ack = client
        .item_body_mutate(MutateItemBody {
            key: key.clone(),
            command_id: "escape".into(),
            expected_version: None,
            mutations: vec![set(text)],
        })
        .await
        .unwrap();
    let wire = pb::BodySnapshot::try_from(ack.snapshot.clone()).unwrap();
    assert!(wire.encode_to_vec().len() > MAX_ITEM_MESSAGE);
    assert!(wire.encode_to_vec().len() <= MAX_ITEM_BODY_PROTO_MESSAGE);
    assert_eq!(
        client.item_body_get(key.clone()).await.unwrap(),
        ack.snapshot
    );
    let mut watch = client.item_body_watch(key);
    assert_eq!(
        tokio::time::timeout(WAIT, watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        ack.snapshot
    );
    drop(watch);
    assert!(largest.load(Ordering::Relaxed) < 32 * 1024 + 512);
    assert!(client.close().await);
    assert!(tokio::time::timeout(WAIT, caller.close()).await.unwrap());
    tokio::time::timeout(WAIT, request_pump)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, response_pump)
        .await
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn codec_specific_body_wire_limits_are_enforced_and_organization_stays_six_mib() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let service = rpc::service(rpc::Handler::scoped_owner(
        owner.clone(),
        false,
        Arc::new(|_, _| Ok(())),
    ));
    for (method, content_type, limit) in [
        ("BodyEdit", "application/proto", MAX_ITEM_BODY_PROTO_MESSAGE),
        ("BodyEdit", "application/json", MAX_ITEM_BODY_JSON_MESSAGE),
        ("Apply", "application/proto", MAX_ITEM_MESSAGE),
        ("Apply", "application/json", MAX_ITEM_MESSAGE),
    ] {
        for request_len in [limit, limit + 1] {
            let request = http::Request::builder()
                .method("POST")
                .uri(format!("/weft.items.v1.ItemService/{method}"))
                .header("content-type", content_type)
                .body(Full::new(Bytes::from(vec![0; request_len])))
                .unwrap();
            let response = service.clone().oneshot(request).await.unwrap();
            let response_bytes = response.into_body().collect().await.unwrap().to_bytes();
            let error: serde_json::Value = serde_json::from_slice(&response_bytes).unwrap();
            let expected = if request_len == limit {
                "invalid_argument"
            } else {
                "resource_exhausted"
            };
            assert_eq!(
                error["code"], expected,
                "{method}/{content_type}/{request_len}: {error}"
            );
        }
    }
    owner.close().await.unwrap();
}
