//! Real direct, protobuf and JSON consumers share the same selection service.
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

const TOKEN: &str = "metadata-selection-fixture-0123456789abcdef";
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
fn index(name: &str) -> ItemMutation {
    create(
        &format!("index-{name}"),
        PROPERTY_SCHEMA_TYPE,
        json!({"definition": ItemPropertyDefinition {
            name: name.into(), value_index: true, value_type: ItemSchemaValueType::Any, cardinality: ItemSchemaCardinality::One, ref_types: vec![],
        }}),
    )
}
fn link(
    name: &str,
    parent: &str,
    child: &str,
    relation: &str,
    properties: serde_json::Value,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        order: ItemOrderTarget::End,
    }
}
fn step(relation: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}

#[tokio::test]
async fn selection_direct_protobuf_json_hydration_stale_and_close() {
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
        app_id: "selection-core".into(),
        workspace_id: "contract".into(),
    };
    let made = direct
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "seed".into(),
            expected_version: None,
            mutations: vec![
                index("provider"),
                index("ordinal"),
                index("day"),
                index("role"),
                create("old", "work", json!({"provider": "A", "day": 0})),
                create("new", "work", json!({"provider": "B", "day": 730})),
                create("artifact", "artifact", json!({})),
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec!["file".into()],
                    title: "image".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: "a".repeat(64),
                        size: 1,
                        media_type: "image/jpeg".into(),
                    }),
                },
                link("old-artifact", "old", "artifact", "artifact", json!({})),
                link("new-artifact", "new", "artifact", "artifact", json!({})),
                link(
                    "binding-2",
                    "artifact",
                    "file",
                    "blob",
                    json!({"ordinal": 2, "day":0, "role":"thumbnail"}),
                ),
                link(
                    "binding-10",
                    "artifact",
                    "file",
                    "blob",
                    json!({"ordinal": 10, "day":730, "role":"primary"}),
                ),
            ],
        })
        .await
        .unwrap();
    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec!["work".into()],
                    properties: vec![],
                }
                .into(),
                order: vec![],
            },
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "view-1".into(),
    };
    let wire_space = || {
        Some(pb::ItemSpaceKey {
            app_id: space.app_id.clone(),
            workspace_id: space.workspace_id.clone(),
            ..Default::default()
        })
        .into()
    };
    let group = ItemGroupRequest {
        scope: scope.clone(),
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["provider".into()],
        },
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
    };
    let mut next = group.clone();
    let mut group_values = vec![];
    loop {
        let call = SelectionGroups {
            space: space.clone(),
            request: next.clone(),
        };
        let page = direct.item_selection_groups(call.clone()).await.unwrap();
        assert_eq!(page.version, ItemReadVersion::from(&made.state));
        assert_eq!(http.item_selection_groups(call).await.unwrap(), page);
        let json: ItemGroupPage = json_client
            .selection_groups(pb::SelectionGroupsRequest {
                space: wire_space(),
                request_json: serde_json::to_vec(&next).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, page);
        group_values.extend(page.entries);
        next.after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(
        group_values,
        [
            ItemGroupKey::Scalar {
                value: ItemScalar::String("A".into())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("B".into())
            }
        ]
    );
    let members = ItemSelectionMemberRequest {
        scope: scope.clone(),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit: 1,
    };
    let member_call = SelectionMembers {
        space: space.clone(),
        request: members.clone(),
    };
    let member_page = direct
        .item_selection_members(member_call.clone())
        .await
        .unwrap();
    assert_eq!(member_page.entries[0].title, "new");
    assert_eq!(
        http.item_selection_members(member_call).await.unwrap(),
        member_page
    );
    let json: ItemSelectionMemberPage = json_client
        .selection_members(pb::SelectionMembersRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&members).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, member_page);
    let hydration = ReadItemProperties {
        space: space.clone(),
        request: ItemPropertyReadRequest {
            owners: vec![ItemPropertyOwner::Item {
                id: member_page.entries[0].id.clone(),
            }],
            paths: vec![vec!["provider".into()]],
            expected: member_page.version.clone(),
        },
    };
    let hydrated = http.item_properties(hydration.clone()).await.unwrap();
    assert_eq!(hydrated.version, member_page.version);
    assert_eq!(hydrated.entries[0].values[0].value, Some(json!("B")));
    let assertions = ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: scope.clone(),
            steps: vec![step("artifact"), step("blob")],
            groups: vec![],
            dates: None,
            expected: member_page.version.clone(),
        },
        order: vec![ItemAssertionOrder::EdgeInteger {
            path: vec!["ordinal".into()],
            direction: ItemSortDirection::Asc,
        }],
        identity: None,
        after: String::new(),
        limit: 1,
    };
    let mut next = assertions.clone();
    let mut all = vec![];
    loop {
        let call = SelectionAssertions {
            space: space.clone(),
            request: next.clone(),
        };
        let page = direct
            .item_selection_assertions(call.clone())
            .await
            .unwrap();
        assert_eq!(page.version, member_page.version);
        assert_eq!(http.item_selection_assertions(call).await.unwrap(), page);
        let json: ItemAssertionPage = json_client
            .selection_assertions(pb::SelectionAssertionsRequest {
                space: wire_space(),
                request_json: serde_json::to_vec(&next).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, page);
        all.extend(page.entries);
        next.after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(all.len(), 4);
    assert!(
        all.iter()
            .all(|entry| entry.item.id == made.created_items["file"])
    );
    assert_eq!(
        all.iter()
            .map(|entry| entry.edge.properties["ordinal"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [2, 2, 10, 10]
    );
    // Explicit terminal-edge dates remain distinct for the same File and both
    // anchor units through Direct, protobuf and Connect JSON.
    let mut composite = assertions.selection.clone();
    composite.dates = Some(ItemAssertionDates {
        fields: vec![DateField {
            name: "binding-date".into(),
            source: DateSourceSelector::AssertionOwner {
                owner: AssertionOwner::TerminalEdge,
            },
            instant_path: None,
            civil_path: Some(vec!["day".into()]),
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Year { year: 1972 },
        },
    });
    let pair_request = ItemAssertionRequest {
        selection: composite.clone(),
        limit: 128,
        ..assertions.clone()
    };
    let pair_call = SelectionAssertions {
        space: space.clone(),
        request: pair_request.clone(),
    };
    let pair_page = direct
        .item_selection_assertions(pair_call.clone())
        .await
        .unwrap();
    assert_eq!(pair_page.entries.len(), 2);
    assert!(
        pair_page
            .entries
            .iter()
            .all(|e| e.edge.id == made.created_edges["binding-10"]
                && e.field_used.as_deref() == Some("binding-date")
                && e.family == Some(DateFamily::Civil))
    );
    assert_eq!(
        http.item_selection_assertions(pair_call).await.unwrap(),
        pair_page
    );
    let json: ItemAssertionPage = json_client
        .selection_assertions(pb::SelectionAssertionsRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&pair_request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, pair_page);
    let composite_count = CountSelectionAssertions {
        space: space.clone(),
        request: ItemAssertionCountRequest {
            selection: composite.clone(),
            mode: DateCountMode::Threshold { threshold: 1 },
        },
    };
    let counted = direct
        .item_selection_assertion_count(composite_count.clone())
        .await
        .unwrap();
    assert_eq!(
        counted,
        DateCount {
            value: 2,
            exact: false
        }
    );
    assert_eq!(
        http.item_selection_assertion_count(composite_count.clone())
            .await
            .unwrap(),
        counted
    );
    let json: DateCount = json_client
        .selection_assertion_count(pb::SelectionAssertionCountRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&composite_count.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, counted);
    let role = ItemGroupSelector::Property {
        source: DateSourceSelector::AssertionOwner {
            owner: AssertionOwner::TerminalEdge,
        },
        path: vec!["role".into()],
    };
    let composite_groups = AssertionGroups {
        space: space.clone(),
        request: ItemAssertionGroupRequest {
            selection: composite.clone(),
            selector: role.clone(),
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 1,
        },
    };
    let grouped = direct
        .item_assertion_groups(composite_groups.clone())
        .await
        .unwrap();
    assert_eq!(
        grouped.entries,
        [ItemGroupKey::Scalar {
            value: ItemScalar::String("primary".into())
        }]
    );
    assert_eq!(
        http.item_assertion_groups(composite_groups.clone())
            .await
            .unwrap(),
        grouped
    );
    let json: ItemGroupPage = json_client
        .assertion_groups(pb::AssertionGroupsRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&composite_groups.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, grouped);
    let composite_lookup = LookupAssertionGroup {
        space: space.clone(),
        request: ItemAssertionGroupLookupRequest {
            selection: composite.clone(),
            selector: role,
            value_kind: "string".into(),
            value_hash: blake3::hash(b"primary").to_hex().to_string(),
        },
    };
    let found = direct
        .item_assertion_group_lookup(composite_lookup.clone())
        .await
        .unwrap();
    assert_eq!(found.entries, grouped.entries);
    assert_eq!(
        http.item_assertion_group_lookup(composite_lookup.clone())
            .await
            .unwrap(),
        found
    );
    let json: ItemGroupLookupResult = json_client
        .assertion_group_lookup(pb::AssertionGroupLookupRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&composite_lookup.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, found);
    let composite_calendar = AssertionDateGroups {
        space: space.clone(),
        request: ItemAssertionDateGroupRequest {
            selection: composite,
            granularity: DateGranularity::Year,
            parent: None,
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 1,
        },
    };
    let buckets = direct
        .item_assertion_date_groups(composite_calendar.clone())
        .await
        .unwrap();
    assert_eq!(buckets.entries, [DateGroupKey::Year { year: 1972 }]);
    assert_eq!(
        http.item_assertion_date_groups(composite_calendar.clone())
            .await
            .unwrap(),
        buckets
    );
    let json: ItemSelectionDateGroupPage = json_client
        .assertion_date_groups(pb::AssertionDateGroupsRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&composite_calendar.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, buckets);
    let mut legacy = serde_json::to_value(&pair_request).unwrap();
    legacy.as_object_mut().unwrap().remove("selection");
    legacy["scope"] = serde_json::to_value(&assertions.selection.scope).unwrap();
    legacy["steps"] = serde_json::to_value(&assertions.selection.steps).unwrap();
    assert!(serde_json::from_value::<ItemAssertionRequest>(legacy).is_err());
    for (mode, expected) in [
        (
            DateCountMode::Exact,
            DateCount {
                value: 2,
                exact: true,
            },
        ),
        (
            DateCountMode::Threshold { threshold: 0 },
            DateCount {
                value: 1,
                exact: false,
            },
        ),
    ] {
        let count = ItemSelectionCountRequest {
            scope: scope.clone(),
            mode,
        };
        let call = CountSelectionMembers {
            space: space.clone(),
            request: count.clone(),
        };
        assert_eq!(
            direct.item_selection_count(call.clone()).await.unwrap(),
            expected
        );
        assert_eq!(http.item_selection_count(call).await.unwrap(), expected);
        let json: DateCount = json_client
            .selection_count(pb::SelectionCountRequest {
                space: wire_space(),
                request_json: serde_json::to_vec(&count).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, expected);
    }
    for request in [
        ItemSelectionExplainRequest::Groups { request: group },
        ItemSelectionExplainRequest::Members {
            request: members.clone(),
        },
        ItemSelectionExplainRequest::Assertions {
            request: assertions,
        },
        ItemSelectionExplainRequest::Count {
            request: ItemSelectionCountRequest {
                scope: scope.clone(),
                mode: DateCountMode::Exact,
            },
        },
    ] {
        let call = ExplainSelectionQuery {
            space: space.clone(),
            request: request.clone(),
        };
        let plan = direct.item_selection_explain(call.clone()).await.unwrap();
        assert!(!plan.is_empty());
        assert_eq!(http.item_selection_explain(call).await.unwrap(), plan);
        let json: Vec<String> = json_client
            .selection_explain(pb::SelectionExplainRequest {
                space: wire_space(),
                request_json: serde_json::to_vec(&request).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json, plan);
    }
    let ItemSelection::Query { query } = scope.selection.clone() else {
        unreachable!()
    };
    let mut dated = members.clone();
    dated.scope.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: vec![DateField {
                name: "day".into(),
                source: DateSourceSelector::Unit,
                instant_path: None,
                civil_path: Some(vec!["day".into()]),
            }],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "dates-1".into(),
        },
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Year { year: 1972 },
        },
    };
    let dated_call = SelectionMembers {
        space: space.clone(),
        request: dated.clone(),
    };
    let dated_page = direct
        .item_selection_members(dated_call.clone())
        .await
        .unwrap();
    assert_eq!(dated_page.entries[0].id, made.created_items["new"]);
    assert!(!dated_page.has_more);
    assert_eq!(
        http.item_selection_members(dated_call).await.unwrap(),
        dated_page
    );
    let json: ItemSelectionMemberPage = json_client
        .selection_members(pb::SelectionMembersRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&dated).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, dated_page);
    let related = FirstRelated {
        space: space.clone(),
        request: ItemFirstRelatedRequest {
            unit_ids: vec![
                made.created_items["old"].clone(),
                made.created_items["new"].clone(),
            ],
            steps: vec![step("artifact"), step("blob")],
            expected: member_page.version.clone(),
        },
    };
    let related_page = direct.item_first_related(related.clone()).await.unwrap();
    assert_eq!(related_page.entries.len(), 2);
    assert!(
        related_page
            .entries
            .iter()
            .all(|e| e.target.as_ref().unwrap().id == made.created_items["file"])
    );
    assert_eq!(
        http.item_first_related(related.clone()).await.unwrap(),
        related_page
    );
    let json: ItemFirstRelatedPage = json_client
        .first_related(pb::FirstRelatedRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&related.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, related_page);
    let lookup = LookupSelectionGroup {
        space: space.clone(),
        request: ItemGroupLookupRequest {
            scope: scope.clone(),
            selector: ItemGroupSelector::Property {
                source: DateSourceSelector::Unit,
                path: vec!["provider".into()],
            },
            value_kind: "string".into(),
            value_hash: blake3::hash(b"A").to_hex().to_string(),
            expected: member_page.version.clone(),
        },
    };
    let lookup_result = direct
        .item_selection_group_lookup(lookup.clone())
        .await
        .unwrap();
    assert_eq!(
        lookup_result.entries,
        [ItemGroupKey::Scalar {
            value: ItemScalar::String("A".into())
        }]
    );
    assert_eq!(
        http.item_selection_group_lookup(lookup.clone())
            .await
            .unwrap(),
        lookup_result
    );
    let json: ItemGroupLookupResult = json_client
        .selection_group_lookup(pb::SelectionGroupLookupRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&lookup.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, lookup_result);
    let calendar = SelectionDateGroups {
        space: space.clone(),
        request: ItemSelectionDateGroupRequest {
            scope: dated.scope.clone(),
            granularity: DateGranularity::Year,
            parent: None,
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 128,
            expected: member_page.version.clone(),
        },
    };
    let calendar_page = direct
        .item_selection_date_groups(calendar.clone())
        .await
        .unwrap();
    assert_eq!(calendar_page.entries, [DateGroupKey::Year { year: 1972 }]);
    assert_eq!(
        http.item_selection_date_groups(calendar.clone())
            .await
            .unwrap(),
        calendar_page
    );
    let json: ItemSelectionDateGroupPage = json_client
        .selection_date_groups(pb::SelectionDateGroupsRequest {
            space: wire_space(),
            request_json: serde_json::to_vec(&calendar.request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json, calendar_page);
    let mut stale = members.clone();
    stale.after = member_page.through;
    stale.scope.generation = "view-2".into();
    assert_eq!(
        http.item_selection_members(SelectionMembers {
            space: space.clone(),
            request: stale.clone()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );
    direct
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "rename".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(made.created_items["new"].clone()),
                title: "changed".into(),
            }],
        })
        .await
        .unwrap();
    stale.scope.generation = "view-1".into();
    assert_eq!(
        http.item_first_related(related).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(
        http.item_selection_group_lookup(lookup)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        http.item_selection_date_groups(calendar)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        http.item_selection_members(SelectionMembers {
            space,
            request: stale
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        http.item_properties(hydration).await.unwrap_err().code,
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
