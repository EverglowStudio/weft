//! Direct, protobuf and Connect JSON use the same real Store fixture.
#![cfg(not(target_arch = "wasm32"))]
#[path = "../../weft-storage/tests/item_support/physical.rs"]
mod physical;
#[path = "../../weft-storage/tests/source_path_support/mod.rs"]
pub mod source_path_support;
use connectrpc::client::{ClientConfig, HttpClient};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

const TOKEN: &str = "source-path-contract-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

fn wire_space(space: &ItemSpaceKey) -> pb::ItemSpaceKey {
    pb::ItemSpaceKey {
        app_id: space.app_id.clone(),
        workspace_id: space.workspace_id.clone(),
        ..Default::default()
    }
}

#[tokio::test]
async fn source_path_direct_protobuf_json_page_lookup_stale_and_close() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let f = owner
        .storage_write(|store| {
            Box::pin(async move { Ok(source_path_support::seed(store, "core").await) })
        })
        .await
        .unwrap();
    let direct = Client::direct(owner.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let task = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        owner.clone(),
        Arc::new(|_, _| Ok(())),
        stop.clone(),
        AccessConfig::new(TOKEN).unwrap(),
    ));
    let http = Client::authenticated_loopback(&url, TOKEN).unwrap();
    let json_client = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}")),
    );
    let requests = [
        f.request(None),
        f.request(Some(f.position("namespace-a", &[]))),
        f.request(Some(f.position("namespace-a", &["abc"]))),
        f.request(Some(f.position("namespace-b", &["abc"]))),
    ];
    let mut first_cursor = None;
    for request in &requests {
        let mut next = request.clone();
        loop {
            let call = SourceChildren {
                space: f.key.clone(),
                request: next.clone(),
            };
            let page = direct.item_source_children(call.clone()).await.unwrap();
            assert_eq!(
                owner.item_source_children(call.clone()).await.unwrap(),
                page
            );
            assert_eq!(http.item_source_children(call).await.unwrap(), page);
            let json: ItemSourceChildrenPage = json_client
                .source_children(pb::SourceChildrenRequest {
                    space: Some(wire_space(&f.key)).into(),
                    request_json: serde_json::to_vec(&next).unwrap(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
                .try_into()
                .unwrap();
            assert_eq!(json, page);
            if first_cursor.is_none() {
                first_cursor = Some(page.through.clone());
            }
            for entry in &page.entries {
                let exact = ItemSourceChildrenRequest {
                    identity: Some(source_path_support::identity(entry)),
                    after: String::new(),
                    ..request.clone()
                };
                let call = SourceChildren {
                    space: f.key.clone(),
                    request: exact.clone(),
                };
                let found = direct.item_source_children(call.clone()).await.unwrap();
                assert_eq!(found.entries.as_slice(), std::slice::from_ref(entry));
                assert_eq!(http.item_source_children(call).await.unwrap(), found);
                let json: ItemSourceChildrenPage = json_client
                    .source_children(pb::SourceChildrenRequest {
                        space: Some(wire_space(&f.key)).into(),
                        request_json: serde_json::to_vec(&exact).unwrap(),
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .into_owned()
                    .try_into()
                    .unwrap();
                assert_eq!(json, found);
                if let ItemSourceChild::Directory { position } = entry {
                    let hash = ItemSourceChildrenRequest {
                        identity: Some(ItemSourceChildIdentity::DirectoryHash {
                            value_hash: blake3::hash(
                                position.components.last().unwrap().as_bytes(),
                            )
                            .to_hex()
                            .to_string(),
                            component_path: vec!["directory_components".into()],
                        }),
                        after: String::new(),
                        limit: 128,
                        ..request.clone()
                    };
                    let call = SourceChildren {
                        space: f.key.clone(),
                        request: hash.clone(),
                    };
                    let found = direct.item_source_children(call.clone()).await.unwrap();
                    assert_eq!(found.entries.as_slice(), std::slice::from_ref(entry));
                    assert!(!found.has_more);
                    assert!(found.through.is_empty());
                    assert_eq!(http.item_source_children(call).await.unwrap(), found);
                    let json: ItemSourceChildrenPage = json_client
                        .source_children(pb::SourceChildrenRequest {
                            space: Some(wire_space(&f.key)).into(),
                            request_json: serde_json::to_vec(&hash).unwrap(),
                            ..Default::default()
                        })
                        .await
                        .unwrap()
                        .into_owned()
                        .try_into()
                        .unwrap();
                    assert_eq!(json, found);
                }
            }
            next.after = page.through;
            if !page.has_more {
                break;
            }
        }
    }
    // A raw prefix returns both long components intact through all transports.
    let prefix = ItemSourceChildrenRequest {
        identity: Some(ItemSourceChildIdentity::DirectoryPrefix {
            value_prefix: "é".repeat(128),
            component_path: vec!["directory_components".into()],
        }),
        limit: 128,
        ..f.request(Some(f.position("namespace-a", &[])))
    };
    let call = SourceChildren {
        space: f.key.clone(),
        request: prefix.clone(),
    };
    let found = direct.item_source_children(call.clone()).await.unwrap();
    assert_eq!(
        found.entries,
        ["1", "2"].map(|suffix| ItemSourceChild::Directory {
            position: f.position(
                "namespace-a",
                &[&source_path_support::long_component(suffix)]
            ),
        })
    );
    assert!(!found.has_more);
    assert!(found.through.is_empty());
    assert_eq!(http.item_source_children(call).await.unwrap(), found);
    let json: ItemSourceChildrenPage = json_client
        .source_children(pb::SourceChildrenRequest {
            space: Some(wire_space(&f.key)).into(),
            request_json: serde_json::to_vec(&prefix).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, found);

    let plan = ExplainSourceChildren {
        space: f.key.clone(),
        request: requests[2].clone(),
    };
    let expected = direct
        .item_source_children_explain(plan.clone())
        .await
        .unwrap();
    assert!(!expected.is_empty());
    assert_eq!(
        http.item_source_children_explain(plan.clone())
            .await
            .unwrap(),
        expected
    );
    let json: Vec<String> = json_client
        .source_children_explain(pb::SourceChildrenExplainRequest {
            space: Some(wire_space(&f.key)).into(),
            request_json: serde_json::to_vec(&plan.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, expected);
    let collision = owner
        .storage_write(|store| {
            Box::pin(async move { Ok(source_path_support::hash_collisions(store, "core").await) })
        })
        .await
        .unwrap();
    let capacity = SourceChildren {
        space: collision.key.clone(),
        request: source_path_support::directory_prefix(
            &collision,
            "namespace-a",
            &[],
            source_path_support::COLLISION_PREFIX,
        ),
    };
    let mut invalid = capacity.clone();
    invalid.request.limit = 1;
    for (call, code) in [
        (capacity, ErrorCode::ResourceExhausted),
        (invalid, ErrorCode::InvalidArgument),
    ] {
        assert_eq!(
            direct
                .item_source_children(call.clone())
                .await
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(
            http.item_source_children(call.clone())
                .await
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(
            json_client
                .source_children(pb::SourceChildrenRequest {
                    space: Some(wire_space(&call.space)).into(),
                    request_json: serde_json::to_vec(&call.request).unwrap(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let stale = SourceChildren {
        space: f.key.clone(),
        request: ItemSourceChildrenRequest {
            after: first_cursor.unwrap(),
            ..requests[0].clone()
        },
    };
    direct
        .item_apply(ApplyItems {
            space: f.key.clone(),
            command_id: "rename-namespace".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(f.id("namespace-a").into()),
                title: "renamed namespace".into(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        direct
            .item_source_children(stale.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        http.item_source_children(stale.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        json_client
            .source_children(pb::SourceChildrenRequest {
                space: Some(wire_space(&f.key)).into(),
                request_json: serde_json::to_vec(&stale.request).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    for client in [&http, &direct] {
        tokio::time::timeout(WAIT, client.close()).await.unwrap();
    }
    assert!(direct.item_source_children(stale).await.is_err());
    stop.cancel();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, Arc::clone(&owner).close())
        .await
        .unwrap()
        .unwrap();
}
