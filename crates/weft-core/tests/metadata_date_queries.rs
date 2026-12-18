//! Direct and both Connect codecs consume the same typed date query service.
#![cfg(not(target_arch = "wasm32"))]
use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::json;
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

const TOKEN: &str = "metadata-date-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

fn create(name: &str, kind: &str, properties: serde_json::Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

#[tokio::test]
async fn dates_direct_protobuf_json_and_stale_generation() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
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
    let space = ItemSpaceKey {
        app_id: "date-core".into(),
        workspace_id: "contract".into(),
    };
    let made = direct
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "seed".into(),
            expected_version: None,
            mutations: vec![
                create(
                    "index",
                    PROPERTY_SCHEMA_TYPE,
                    json!({"definition": ItemPropertyDefinition {
                        name: "day".into(), value_index: true, value_type: ItemSchemaValueType::Any,
                        cardinality: ItemSchemaCardinality::One, ref_types: vec![],
                    }}),
                ),
                create(
                    "index-instant",
                    PROPERTY_SCHEMA_TYPE,
                    json!({"definition": ItemPropertyDefinition {
                        name: "instant".into(), value_index: true, value_type: ItemSchemaValueType::Any,
                        cardinality: ItemSchemaCardinality::One, ref_types: vec![],
                    }}),
                ),
                create("old", "work", json!({"day": 0})),
                create("new", "work", json!({"instant": 730_i64 * 86_400_000})),
                create("unknown", "work", json!({})),
            ],
        })
        .await
        .unwrap();
    let selection = DateQuery {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["work".into()],
                properties: vec![],
            }
            .into(),
            order: vec![],
        },
        unit: DateUnitSelector::Identity,
        fields: vec![DateField {
            name: "created".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["instant".into()]),
            civil_path: Some(vec!["day".into()]),
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Named {
            name: "Asia/Shanghai".into(),
        },
        generation: "native-v1".into(),
    };
    let wire_space = || {
        Some(pb::ItemSpaceKey {
            app_id: space.app_id.clone(),
            workspace_id: space.workspace_id.clone(),
            ..Default::default()
        })
        .into()
    };
    let mut group_request = DateGroupRequest {
        selection: selection.clone(),
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
    };
    let mut groups = Vec::new();
    loop {
        let request = DateGroups {
            space: space.clone(),
            request: group_request.clone(),
        };
        let page = direct.item_date_groups(request.clone()).await.unwrap();
        assert_eq!(http.item_date_groups(request).await.unwrap(), page);
        let json: DateGroupPage = json_client
            .date_groups(pb::DateGroupsRequest {
                space: wire_space(),
                request_json: serde_json::to_string(&group_request).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, page);
        groups.extend(page.entries);
        if !page.has_more {
            break;
        }
        group_request.after = page.through;
    }
    assert_eq!(
        groups,
        vec![
            DateGroupKey::Year { year: 1970 },
            DateGroupKey::Year { year: 1972 },
            DateGroupKey::Unknown
        ]
    );
    let member_request = DateMemberRequest {
        selection: selection.clone(),
        filter: DateMemberFilter::All,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Desc,
        }],
        after: String::new(),
        limit: 2,
    };
    let request = DateMembers {
        space: space.clone(),
        request: member_request.clone(),
    };
    let page = direct.item_date_members(request.clone()).await.unwrap();
    assert_eq!(http.item_date_members(request).await.unwrap(), page);
    let json: DateMemberPage = json_client
        .date_members(pb::DateMembersRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&member_request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, page);
    assert!(page.has_more);
    for (mode, expected) in [
        (
            DateCountMode::Exact,
            DateCount {
                value: 3,
                exact: true,
            },
        ),
        (
            DateCountMode::Threshold { threshold: 1 },
            DateCount {
                value: 2,
                exact: false,
            },
        ),
    ] {
        let request = DateCountRequest {
            selection: selection.clone(),
            filter: DateMemberFilter::All,
            mode,
        };
        let call = CountDateMembers {
            space: space.clone(),
            request: request.clone(),
        };
        assert_eq!(
            direct.item_date_count(call.clone()).await.unwrap(),
            expected
        );
        assert_eq!(http.item_date_count(call).await.unwrap(), expected);
        let json: DateCount = json_client
            .date_count(pb::DateCountRequest {
                space: wire_space(),
                request_json: serde_json::to_string(&request).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, expected);
    }
    // Strict criteria travel through the same DTO as per-field ownership and
    // are enforced before the display field and each transport's pagination.
    let mut strict = selection.clone();
    strict.constraints.push(DateConstraint {
        field: DateField {
            name: "strict_created".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["instant".into()]),
            civil_path: Some(vec!["day".into()]),
        },
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::CalendarRange {
            start_day: Some(700),
            end_day: Some(800),
        },
    });
    let strict_members = DateMemberRequest {
        selection: strict.clone(),
        after: String::new(),
        ..member_request.clone()
    };
    let strict_call = DateMembers {
        space: space.clone(),
        request: strict_members.clone(),
    };
    let strict_page = direct.item_date_members(strict_call.clone()).await.unwrap();
    assert_eq!(
        strict_page
            .entries
            .iter()
            .map(|v| v.item.title.as_str())
            .collect::<Vec<_>>(),
        vec!["new"]
    );
    assert!(!strict_page.has_more);
    assert_eq!(
        http.item_date_members(strict_call).await.unwrap(),
        strict_page
    );
    let json: DateMemberPage = json_client
        .date_members(pb::DateMembersRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&strict_members).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, strict_page);
    let strict_groups = DateGroupRequest {
        selection: strict.clone(),
        after: String::new(),
        ..group_request.clone()
    };
    let strict_call = DateGroups {
        space: space.clone(),
        request: strict_groups.clone(),
    };
    let strict_page = direct.item_date_groups(strict_call.clone()).await.unwrap();
    assert_eq!(strict_page.entries, vec![DateGroupKey::Year { year: 1972 }]);
    assert_eq!(
        http.item_date_groups(strict_call).await.unwrap(),
        strict_page
    );
    let json: DateGroupPage = json_client
        .date_groups(pb::DateGroupsRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&strict_groups).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, strict_page);
    let strict_count = DateCountRequest {
        selection: strict,
        filter: DateMemberFilter::All,
        mode: DateCountMode::Exact,
    };
    let strict_call = CountDateMembers {
        space: space.clone(),
        request: strict_count.clone(),
    };
    let strict_total = direct.item_date_count(strict_call.clone()).await.unwrap();
    assert_eq!(
        strict_total,
        DateCount {
            value: 1,
            exact: true
        }
    );
    assert_eq!(
        http.item_date_count(strict_call).await.unwrap(),
        strict_total
    );
    let json: DateCount = json_client
        .date_count(pb::DateCountRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&strict_count).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, strict_total);

    let both_families = DateMemberRequest {
        filter: DateMemberFilter::CalendarRange {
            start_day: Some(0),
            end_day: None,
        },
        ..member_request.clone()
    };
    let call = DateMembers {
        space: space.clone(),
        request: both_families.clone(),
    };
    let both_page = direct.item_date_members(call.clone()).await.unwrap();
    assert_eq!(
        both_page
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<Vec<_>>(),
        vec!["old", "new"]
    );
    assert_eq!(
        both_page
            .entries
            .iter()
            .map(|entry| entry.family)
            .collect::<Vec<_>>(),
        vec![Some(DateFamily::Civil), Some(DateFamily::Instant)]
    );
    assert!(!both_page.has_more);
    assert_eq!(http.item_date_members(call).await.unwrap(), both_page);
    let json: DateMemberPage = json_client
        .date_members(pb::DateMembersRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&both_families).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, both_page);

    let explain_request = DateExplainRequest::Members {
        request: member_request.clone(),
    };
    let call = ExplainDateQuery {
        space: space.clone(),
        request: explain_request.clone(),
    };
    let plan = direct.item_date_explain(call.clone()).await.unwrap();
    assert!(!plan.is_empty());
    assert_eq!(http.item_date_explain(call).await.unwrap(), plan);
    let json: Vec<String> = json_client
        .date_explain(pb::DateExplainRequest {
            space: wire_space(),
            request_json: serde_json::to_string(&explain_request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, plan);
    let mut stale = DateMemberRequest {
        after: page.through,
        ..member_request
    };
    stale.selection.generation = "native-v2".into();
    assert_eq!(
        http.item_date_members(DateMembers {
            space: space.clone(),
            request: stale.clone()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );
    stale.selection.generation = "native-v1".into();
    direct
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "update".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetProperty {
                item: ItemRef::Id(made.created_items["old"].clone()),
                key: "day".into(),
                value: Some(json!(1)),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        http.item_date_members(DateMembers {
            space: space.clone(),
            request: stale
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );
    for client in [&http, &direct] {
        tokio::time::timeout(WAIT, client.close()).await.unwrap();
    }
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
