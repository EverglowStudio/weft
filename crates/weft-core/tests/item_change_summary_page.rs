//! Direct and HTTP Connect (protobuf + JSON) contracts for read-only ChangeSummaryPage RPC.
#![cfg(not(target_arch = "wasm32"))]

use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

const TOKEN: &str = "change-summary-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

struct Node {
    owner: Arc<Owner>,
    direct: Client,
    http: Client,
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    _dir: tempfile::TempDir,
}

impl Node {
    async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url_db = format!("sqlite:{}", dir.path().join("summary.db").display());
        let owner = Owner::open(&url_db).await.unwrap();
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
        Self {
            direct: Client::direct(owner.clone()),
            http: Client::authenticated_loopback(&url, TOKEN).unwrap(),
            owner,
            url,
            stop,
            task,
            _dir: dir,
        }
    }

    fn config(&self, json: bool) -> ClientConfig {
        let config = ClientConfig::new(self.url.parse().unwrap())
            .with_default_max_message_size(MAX_ITEM_MESSAGE)
            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2)
            .with_default_header("authorization", format!("Bearer {TOKEN}"));
        if json { config.json() } else { config }
    }

    async fn summary_page(
        &self,
        request: &ItemChangeSummaryPageRequest,
    ) -> ItemChangeSummaryPageResponse {
        let direct = self
            .direct
            .item_change_summary_page(request.clone())
            .await
            .unwrap();
        let proto_http = self
            .http
            .item_change_summary_page(request.clone())
            .await
            .unwrap();
        assert_eq!(proto_http, direct);
        let json_client = pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(true));
        let json_resp: ItemChangeSummaryPageResponse = json_client
            .change_summary_page(wire(request))
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json_resp, direct);
        direct
    }

    async fn expect_err(&self, request: &ItemChangeSummaryPageRequest, expected_code: ErrorCode) {
        for client in [&self.direct, &self.http] {
            assert_eq!(
                client
                    .item_change_summary_page(request.clone())
                    .await
                    .unwrap_err()
                    .code,
                expected_code
            );
        }
        for json_codec in [false, true] {
            let client =
                pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(json_codec));
            assert_eq!(
                client
                    .change_summary_page(wire(request))
                    .await
                    .unwrap_err()
                    .code,
                expected_code
            );
        }
    }

    async fn close(self) {
        for client in [&self.http, &self.direct] {
            tokio::time::timeout(WAIT, client.close()).await.unwrap();
        }
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, self.owner.close())
            .await
            .unwrap()
            .unwrap();
    }
}

fn wire(request: &ItemChangeSummaryPageRequest) -> pb::ItemChangeSummaryPageRequest {
    pb::ItemChangeSummaryPageRequest {
        space: Some(pb::ItemSpaceKey {
            app_id: request.space.app_id.clone(),
            workspace_id: request.space.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        from: Some(pb::ItemReadVersion {
            epoch: request.from.epoch.clone(),
            change_head: request.from.change_head,
            ..Default::default()
        })
        .into(),
        expected: Some(pb::ItemReadVersion {
            epoch: request.expected.epoch.clone(),
            change_head: request.expected.change_head,
            ..Default::default()
        })
        .into(),
        through_change_head: request.through_change_head,
        include_multi: request.include_multi,
        skip_property_only_commits: request.skip_property_only_commits,
        ..Default::default()
    }
}

fn apply(space: &ItemSpaceKey, cmd: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space.clone(),
        command_id: cmd.into(),
        expected_version: None,
        mutations,
    }
}

#[tokio::test]
async fn change_summary_page_round_trips_all_mutation_shapes_and_errors() {
    let node = Node::open().await;
    let space = ItemSpaceKey {
        app_id: "summary-rpc".into(),
        workspace_id: "contract".into(),
    };

    // 1. Seed initial items and verify `from == expected` returns an empty available page.
    let s1 = node
        .direct
        .item_apply(apply(
            &space,
            "seed",
            vec![
                ItemMutation::Create {
                    temp_id: "parent_a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["app:folder".into()],
                    title: "Folder A".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "parent_b".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["app:folder".into()],
                    title: "Folder B".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file_1".into(),
                    kind: ItemContentKind::File,
                    types: vec!["app:file".into()],
                    title: "Clip".into(),
                    properties: serde_json::from_value(json!({"meta": {"rating": 1}})).unwrap(),
                    file: Some(ItemFile {
                        hash: "1".repeat(64),
                        size: 512,
                        media_type: "video/mp4".into(),
                    }),
                },
            ],
        ))
        .await
        .unwrap();
    let v1 = ItemReadVersion::from(&s1.state);
    let parent_a = s1.created_items["parent_a"].clone();
    let parent_b = s1.created_items["parent_b"].clone();
    let file_1 = s1.created_items["file_1"].clone();

    let empty = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v1.clone(),
            expected: v1.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    assert_eq!(
        empty,
        ItemChangeSummaryPageResponse {
            available: true,
            through: Some(v1.clone()),
            summary: Some(ItemChangeSummary::default()),
        }
    );

    // 2. Normal mutations + file change + type change + title change + property change.
    let s2 = node
        .direct
        .item_apply(apply(
            &space,
            "mutate-item",
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(file_1.clone()),
                    title: "Clip Renamed".into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(file_1.clone()),
                    type_id: "app:featured".into(),
                },
                ItemMutation::SetFile {
                    item: ItemRef::Id(file_1.clone()),
                    file: ItemFile {
                        hash: "2".repeat(64),
                        size: 1024,
                        media_type: "video/mp4".into(),
                    },
                },
            ],
        ))
        .await
        .unwrap();
    let v2 = ItemReadVersion::from(&s2.state);
    let r2 = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v1.clone(),
            expected: v2.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    assert!(r2.available);
    assert_eq!(r2.through, Some(v2.clone()));
    let sum2 = r2.summary.unwrap();
    assert!(sum2.files_changed);
    assert!(sum2.file_item_ids.contains(&file_1));
    assert!(sum2.title_item_ids.contains(&file_1));
    assert!(sum2.membership_types.contains("app:featured"));
    assert!(!sum2.definitions_changed);

    // 3. `definitions_changed` via schema definition creation.
    let s3 = node
        .direct
        .item_apply(apply(
            &space,
            "define-prop",
            vec![ItemMutation::Create {
                temp_id: "def".into(),
                kind: ItemContentKind::Metadata,
                types: vec![PROPERTY_SCHEMA_TYPE.into()],
                title: "def".into(),
                properties: serde_json::from_value(json!({
                    "definition": ItemPropertyDefinition {
                        name: "app:tag".into(),
                        value_index: true,
                        value_type: ItemSchemaValueType::String,
                        cardinality: ItemSchemaCardinality::One,
                        ref_types: vec![],
                    }
                }))
                .unwrap(),
                file: None,
            }],
        ))
        .await
        .unwrap();
    let v3 = ItemReadVersion::from(&s3.state);
    let r3 = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v2.clone(),
            expected: v3.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    assert!(r3.summary.unwrap().definitions_changed);

    // 4. Edge add, unlink (hide), restore, and reparent (`MoveEdge`).
    let s4_add = node
        .direct
        .item_apply(apply(
            &space,
            "edge-add",
            vec![ItemMutation::Link {
                temp_id: "e1".into(),
                parent: ItemRef::Id(parent_a.clone()),
                child: ItemRef::Id(file_1.clone()),
                relation: "app:contains".into(),
                types: vec![],
                name: "clip.mp4".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            }],
        ))
        .await
        .unwrap();
    let v4_add = ItemReadVersion::from(&s4_add.state);
    let edge_id = s4_add.created_edges["e1"].clone();
    let r4_add = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v3.clone(),
            expected: v4_add.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    let sum_add = r4_add.summary.unwrap();
    assert!(sum_add.relations.contains("app:contains"));
    assert!(sum_add.added_edges.contains(&AddedItemRelation {
        relation: "app:contains".into(),
        parent: parent_a.clone(),
        child: file_1.clone(),
    }));
    assert!(!sum_add.existing_edges_changed);
    assert!(!sum_add.edge_reparented);

    let s4_hide = node
        .direct
        .item_apply(apply(
            &space,
            "edge-hide",
            vec![ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            }],
        ))
        .await
        .unwrap();
    let v4_hide = ItemReadVersion::from(&s4_hide.state);
    let r4_hide = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v4_add.clone(),
            expected: v4_hide.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    let sum_hide = r4_hide.summary.unwrap();
    assert!(sum_hide.existing_edges_changed);
    assert!(!sum_hide.edge_reparented);

    let s4_restore_move = node
        .direct
        .item_apply(apply(
            &space,
            "edge-restore-move",
            vec![
                ItemMutation::RestoreEdge {
                    edge_id: edge_id.clone(),
                },
                ItemMutation::MoveEdge {
                    edge_id,
                    parent: ItemRef::Id(parent_b.clone()),
                    order: ItemOrderTarget::End,
                },
            ],
        ))
        .await
        .unwrap();
    let v4_move = ItemReadVersion::from(&s4_restore_move.state);
    let r4_move = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v4_hide.clone(),
            expected: v4_move.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    let sum_move = r4_move.summary.unwrap();
    assert!(sum_move.existing_edges_changed);
    assert!(sum_move.edge_reparented);
    assert!(sum_move.edge_endpoint_ids.contains(&parent_a));
    assert!(sum_move.edge_endpoint_ids.contains(&parent_b));
    assert!(sum_move.edge_endpoint_ids.contains(&file_1));

    // 5. `skip_property_only_commits`: property-only commit on an existing item.
    let s5 = node
        .direct
        .item_apply(apply(
            &space,
            "prop-only",
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(file_1.clone()),
                key: "meta".into(),
                value: Some(json!({"rating": 5})),
            }],
        ))
        .await
        .unwrap();
    let v5 = ItemReadVersion::from(&s5.state);
    let included = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v4_move.clone(),
            expected: v5.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    let inc_sum = included.summary.unwrap();
    assert!(inc_sum.properties.contains("meta"));
    assert!(
        inc_sum
            .property_paths
            .contains(&vec!["meta".into(), "rating".into()])
    );
    assert!(inc_sum.touched_item_ids.contains(&file_1));

    let skipped = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v4_move.clone(),
            expected: v5.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: true,
        })
        .await;
    assert_eq!(
        skipped,
        ItemChangeSummaryPageResponse {
            available: true,
            through: Some(v5.clone()),
            summary: Some(ItemChangeSummary::default()),
        }
    );

    // 6. `through_change_head` bounding: stop cleanly at v3 while expected is v5.
    let bounded = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v1.clone(),
            expected: v5.clone(),
            through_change_head: Some(v3.change_head),
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    assert!(bounded.available);
    assert_eq!(bounded.through, Some(v3.clone()));
    assert!(bounded.summary.unwrap().definitions_changed);

    // 7. Multi-page (>256 item) commit: unavailable when `include_multi == false`,
    //    available with all 300 created IDs when `include_multi == true`.
    let bulk_creates: Vec<_> = (0..300)
        .map(|i| ItemMutation::Create {
            temp_id: format!("bulk-{i}"),
            kind: ItemContentKind::Metadata,
            types: vec!["app:bulk".into()],
            title: format!("Bulk {i}"),
            properties: Default::default(),
            file: None,
        })
        .collect();
    let s6 = node
        .direct
        .item_apply(apply(&space, "bulk-300", bulk_creates))
        .await
        .unwrap();
    let v6 = ItemReadVersion::from(&s6.state);
    let expected_bulk_ids: BTreeSet<String> = s6.created_items.into_values().collect();
    assert_eq!(expected_bulk_ids.len(), 300);

    let single_only = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v5.clone(),
            expected: v6.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await;
    assert_eq!(
        single_only,
        ItemChangeSummaryPageResponse {
            available: false,
            through: None,
            summary: None,
        }
    );

    let multi = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v5.clone(),
            expected: v6.clone(),
            through_change_head: None,
            include_multi: true,
            skip_property_only_commits: false,
        })
        .await;
    assert!(multi.available);
    assert_eq!(multi.through, Some(v6.clone()));
    let multi_sum = multi.summary.unwrap();
    assert_eq!(multi_sum.created_item_ids, expected_bulk_ids);
    assert_eq!(multi_sum.touched_item_ids, expected_bulk_ids);

    // 8. Epoch mismatch (`from.epoch != expected.epoch`, with live `expected`) -> `available == false`.
    let mismatched = node
        .summary_page(&ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: ItemReadVersion {
                epoch: uuid::Uuid::now_v7().to_string(),
                change_head: 999,
            },
            expected: v6.clone(),
            through_change_head: None,
            include_multi: true,
            skip_property_only_commits: false,
        })
        .await;
    assert_eq!(
        mismatched,
        ItemChangeSummaryPageResponse {
            available: false,
            through: None,
            summary: None,
        }
    );

    // 9. StaleVersion -> Aborted over Direct, HTTP Protobuf, and HTTP JSON.
    node.expect_err(
        &ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v1.clone(),
            expected: v5.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        },
        ErrorCode::Aborted,
    )
    .await;

    // 10. Strict input validation: empty epoch, invalid UUID epoch, and through_change_head > expected.
    for invalid in [
        ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
            expected: v6.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        },
        ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v5.clone(),
            expected: ItemReadVersion {
                epoch: "not-a-uuid".into(),
                change_head: v6.change_head,
            },
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        },
        ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: v5,
            expected: v6.clone(),
            through_change_head: Some(v6.change_head + 1),
            include_multi: false,
            skip_property_only_commits: false,
        },
    ] {
        node.expect_err(&invalid, ErrorCode::InvalidArgument).await;
    }

    node.close().await;
}
