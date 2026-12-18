//! Direct, protobuf Connect and JSON Connect observe the same real metadata projection.
#![cfg(not(target_arch = "wasm32"))]

#[path = "../../weft-storage/tests/item_query_support/mod.rs"]
mod item_query_support;
use connectrpc::client::{ClientConfig, HttpClient};
use item_query_support::*;
use serde_json::json;
use std::{collections::BTreeMap, error::Error, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

const TOKEN: &str = "metadata-graph-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

mod support;

struct Node {
    owner: Arc<Owner>,
    direct: Client,
    http: Client,
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Node {
    async fn open() -> Self {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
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
    async fn page(&self, request: QueryItems) -> ItemList {
        let direct = self.direct.item_query(request.clone()).await.unwrap();
        assert_eq!(self.http.item_query(request.clone()).await.unwrap(), direct);
        let json_client = pb::ItemServiceClient::new(
            HttpClient::plaintext(),
            ClientConfig::new(self.url.parse().unwrap())
                .json()
                .with_default_header("authorization", format!("Bearer {TOKEN}")),
        );
        let json_page: ItemList = json_client
            .query(pb::QueryRequest {
                space: Some(pb::ItemSpaceKey {
                    app_id: request.space.app_id,
                    workspace_id: request.space.workspace_id,
                    ..Default::default()
                })
                .into(),
                query_json: serde_json::to_string(&request.query).unwrap(),
                after: request.after,
                limit: request.limit,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(json_page, direct);
        direct
    }
}
fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata".into(),
        workspace_id: "graph".into(),
    }
}
fn temp(id: &str) -> ItemRef {
    ItemRef::Temp(id.into())
}
fn create(id: &str, types: &[&str], properties: serde_json::Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: id.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}
fn indexed_property(name: &str) -> ItemMutation {
    create(
        &format!("index-{name}"),
        &[PROPERTY_SCHEMA_TYPE],
        json!({"definition": ItemPropertyDefinition {
            name: name.into(),
            value_index: true,
            value_type: ItemSchemaValueType::Any,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        }}),
    )
}
fn link(id: &str, parent: &str, child: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: id.into(),
        parent: temp(parent),
        child: temp(child),
        relation: relation.into(),
        types: vec!["sample:assertion".into(), "sample:confirmed".into()],
        name: id.into(),
        order: ItemOrderTarget::End,
        properties: BTreeMap::from([(
            "source".into(),
            json!({"confidence": 0.9, "provider": "fixture"}),
        )]),
    }
}
fn command(id: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space(),
        command_id: id.into(),
        expected_version: None,
        mutations,
    }
}
fn query(scope: ItemQueryScope, filter: ItemFilter, edge_filter: ItemFilter) -> QueryItems {
    QueryItems {
        space: space(),
        query: ItemQuery {
            scope,
            predicate: {
                let mut predicates = vec![ItemPredicate::Filter { filter }];
                if edge_filter != ItemFilter::default() {
                    predicates.push(ItemPredicate::ScopeEdge {
                        predicate: edge_filter.into(),
                    });
                }
                ItemPredicate::And { predicates }
            },
            order: vec![],
        },
        after: String::new(),
        limit: 128,
    }
}
fn property(
    path: &[&str],
    operator: ItemPropertyOperator,
    value: ItemScalar,
) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|key| (*key).into()).collect(),
        operator,
        value,
    }
}
fn item_filter(types: &[&str]) -> ItemFilter {
    ItemFilter {
        types: types.iter().map(|value| (*value).into()).collect(),
        properties: vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn float_equality_and_cursors_match_sql_readback_and_connect() {
    let node = Node::open().await;
    let value = 51.248178375505404_f64;
    let neighbor = f64::from_bits(value.to_bits() + 1);
    let seeded = node
        .direct
        .item_apply(command(
            "seed-float",
            vec![
                indexed_property("score"),
                create("a", &["sample:measure"], json!({"score": value})),
                create("b", &["sample:measure"], json!({"score": value})),
                create("neighbor", &["sample:measure"], json!({"score": neighbor})),
            ],
        ))
        .await
        .unwrap();

    // Direct creation preserves the original f64 before any JSON wire parsing.
    // item_get reads the SQL projection's JSON properties back into typed values.
    let key = GetItem {
        space: space(),
        item_id: seeded.created_items["a"].clone(),
    };
    let stored = node.direct.item_get(key.clone()).await.unwrap();
    let readback = stored.properties["score"].as_f64().unwrap();
    assert_eq!(readback.to_bits(), value.to_bits());
    assert_eq!(node.http.item_get(key).await.unwrap(), stored);

    let mut request = query(
        ItemQueryScope::All,
        ItemFilter {
            types: vec![],
            properties: vec![property(
                &["score"],
                ItemPropertyOperator::Eq,
                ItemScalar::Float(value),
            )],
        },
        ItemFilter::default(),
    );
    request.limit = 1;
    let first = node.page(request.clone()).await;
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more);
    assert!(!first.through.is_empty());

    let mut readback_request = request.clone();
    query_filter(&mut readback_request.query).properties[0].value = ItemScalar::Float(readback);
    assert_eq!(node.page(readback_request.clone()).await, first);

    request.after = first.through.clone();
    let second = node.page(request).await;
    assert_eq!(second.entries.len(), 1);
    assert!(!second.has_more);
    readback_request.after = first.through.clone();
    assert_eq!(node.page(readback_request).await, second);

    let mut matched: Vec<_> = first
        .entries
        .iter()
        .chain(&second.entries)
        .map(|entry| entry.item.id.clone())
        .collect();
    let mut expected = vec![
        seeded.created_items["a"].clone(),
        seeded.created_items["b"].clone(),
    ];
    matched.sort();
    expected.sort();
    assert_eq!(matched, expected);
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_filter_before_paging_and_local_property_edits_cross_connect() {
    let node = Node::open().await;
    let mut mutations = vec![
        create("person", &["sample:person"], json!({})),
        create(
            "work-type",
            &[TYPE_SCHEMA_TYPE],
            json!({"definition": ItemTypeDefinition { name: "sample:work".into() }}),
        ),
    ];
    mutations.extend(
        ["profile", "tags", "serial", "source"]
            .into_iter()
            .map(indexed_property),
    );
    for (name, score, published) in [
        ("a", 10, true),
        ("b", 0, true),
        ("c", 20, true),
        ("d", 50, false),
    ] {
        let types = if published {
            vec!["sample:work", "sample:published"]
        } else {
            vec!["sample:work"]
        };
        mutations.push(create(
            name,
            &types,
            json!({
                "profile": {"score": score, "retained": true},
                "tags": ["science", "fixture"], "serial": u64::MAX, "aliases": ["seed"]
            }),
        ));
        mutations.push(link(name, "person", name, "sample:authored"));
    }
    mutations.push(link("other/relation", "person", "a", "sample:mentions"));
    let seeded = node
        .http
        .item_apply(command("seed", mutations))
        .await
        .unwrap();
    let mut definitions = item_filter(&[TYPE_SCHEMA_TYPE]);
    definitions.properties.push(property(
        &[SCHEMA_DEFINITION_PROPERTY, "name"],
        ItemPropertyOperator::Eq,
        ItemScalar::String("sample:work".into()),
    ));
    let unindexed = query(ItemQueryScope::All, definitions, ItemFilter::default());
    let error = node.direct.item_query(unindexed.clone()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    assert_eq!(
        error.source().unwrap().downcast_ref::<ItemError>(),
        Some(&ItemError::PropertyNotIndexed {
            property: SCHEMA_DEFINITION_PROPERTY.into(),
        })
    );
    assert_eq!(
        node.http
            .item_query(unindexed.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let json_client = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(node.url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}")),
    );
    let json_error = json_client
        .query(pb::QueryRequest {
            space: Some(pb::ItemSpaceKey {
                app_id: unindexed.space.app_id,
                workspace_id: unindexed.space.workspace_id,
                ..Default::default()
            })
            .into(),
            query_json: serde_json::to_string(&unindexed.query).unwrap(),
            limit: unindexed.limit,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(json_error.code, ErrorCode::FailedPrecondition);
    let definitions = node
        .page(query(
            ItemQueryScope::All,
            item_filter(&[TYPE_SCHEMA_TYPE]),
            ItemFilter::default(),
        ))
        .await;
    assert_eq!(definitions.entries.len(), 1);
    assert_eq!(
        definitions.entries[0].item.id,
        seeded.created_items["work-type"]
    );
    let definition_key = GetItem {
        space: space(),
        item_id: definitions.entries[0].item.id.clone(),
    };
    let definition = node.direct.item_get(definition_key.clone()).await.unwrap();
    assert_eq!(
        node.http.item_get(definition_key).await.unwrap(),
        definition
    );
    assert_eq!(
        definition.properties[SCHEMA_DEFINITION_PROPERTY],
        json!({"name": "sample:work"})
    );
    let mut filter = item_filter(&["sample:work", "sample:published"]);
    filter.properties = vec![
        property(
            &["profile", "score"],
            ItemPropertyOperator::Gte,
            ItemScalar::Integer(10),
        ),
        property(
            &["tags"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("science".into()),
        ),
        property(
            &["serial"],
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(u64::MAX),
        ),
    ];
    let mut edge_filter = item_filter(&["sample:assertion", "sample:confirmed"]);
    edge_filter.properties.push(property(
        &["source", "confidence"],
        ItemPropertyOperator::Gte,
        ItemScalar::Float(0.8),
    ));
    let request = query(
        ItemQueryScope::Children {
            parent: seeded.created_items["person"].clone(),
            relation: "sample:authored".into(),
        },
        filter.clone(),
        edge_filter.clone(),
    );
    let mut first_request = request.clone();
    first_request.limit = 1;
    let first = node.page(first_request.clone()).await;
    assert!(first.has_more);
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].item.id, seeded.created_items["a"]);
    let edge = first.entries[0].edge.as_ref().unwrap();
    assert_eq!(edge.relation, "sample:authored");
    assert_eq!(edge.types, vec!["sample:assertion", "sample:confirmed"]);
    assert_eq!(
        first.entries[0].item.types,
        vec!["sample:published", "sample:work"]
    );
    let mut second_request = first_request.clone();
    second_request.after = first.through.clone();
    let second = node.page(second_request).await;
    assert!(!second.has_more);
    assert_eq!(second.entries[0].item.id, seeded.created_items["c"]);
    let all = node
        .page(query(ItemQueryScope::All, filter, ItemFilter::default()))
        .await;
    assert_eq!(all.entries.len(), 2);
    assert!(all.entries.iter().all(|entry| entry.edge.is_none()));
    let parents = node
        .page(query(
            ItemQueryScope::Parents {
                child: seeded.created_items["a"].clone(),
                relation: "sample:authored".into(),
            },
            item_filter(&["sample:person"]),
            edge_filter,
        ))
        .await;
    assert_eq!(parents.entries.len(), 1);
    assert_eq!(parents.entries[0].item.id, seeded.created_items["person"]);

    first_request.after = first.through;
    query_filter(&mut first_request.query)
        .types
        .push("sample:other".into());
    for client in [&node.direct, &node.http] {
        assert_eq!(
            client
                .item_query(first_request.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
    let b = seeded.created_items["b"].clone();
    let path = |key: &str| vec![ItemPropertyPathSegment::Key(key.into())];
    node.http
        .item_apply(command(
            "edit",
            vec![
                ItemMutation::RemoveType {
                    item: ItemRef::Id(seeded.created_items["a"].clone()),
                    type_id: "sample:published".into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(b.clone()),
                    type_id: "sample:reviewed".into(),
                },
                ItemMutation::AddEdgeType {
                    edge_id: seeded.created_edges["b"].clone(),
                    type_id: "sample:verified".into(),
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: seeded.created_edges["c"].clone(),
                    type_id: "sample:confirmed".into(),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(b.clone()),
                    mutations: vec![
                        ItemPropertyMutation::MapSet {
                            path: path("profile"),
                            key: "score".into(),
                            value: ItemPropertyValue::Json(json!(30)),
                        },
                        ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: "notes".into(),
                            value: ItemPropertyValue::Text("A".into()),
                        },
                        ItemPropertyMutation::TextInsert {
                            path: path("notes"),
                            index: 1,
                            text: "👋".into(),
                        },
                        ItemPropertyMutation::TextDelete {
                            path: path("notes"),
                            index: 0,
                            len: 1,
                        },
                        ItemPropertyMutation::ListInsert {
                            path: path("aliases"),
                            index: 1,
                            values: vec![ItemPropertyValue::Json(json!("added"))],
                        },
                        ItemPropertyMutation::ListDelete {
                            path: path("aliases"),
                            index: 0,
                            len: 1,
                        },
                        ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: "capture".into(),
                            value: ItemPropertyValue::Atomic(
                                json!({"provider":"fixture","version":7}),
                            ),
                        },
                    ],
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: seeded.created_edges["b"].clone(),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: path("source"),
                        key: "confidence".into(),
                        value: ItemPropertyValue::Json(json!(0.95)),
                    }],
                },
            ],
        ))
        .await
        .unwrap();
    let edited = node.page(request).await;
    assert_eq!(edited.entries.len(), 1);
    assert_eq!(edited.entries[0].item.id, b);
    let edge = edited.entries[0].edge.as_ref().unwrap();
    assert!(edge.types.contains(&"sample:verified".into()));
    assert_eq!(
        edge.properties["source"],
        json!({"confidence":0.95,"provider":"fixture"})
    );
    let key = GetItem {
        space: space(),
        item_id: b,
    };
    let item = node.direct.item_get(key.clone()).await.unwrap();
    assert_eq!(node.http.item_get(key).await.unwrap(), item);
    assert_eq!(
        item.properties["profile"],
        json!({"score":30,"retained":true})
    );
    assert_eq!(item.properties["notes"], json!("👋"));
    assert_eq!(item.properties["aliases"], json!(["added"]));
    assert_eq!(
        item.properties["capture"],
        json!({"provider":"fixture","version":7})
    );
    let issues = PageItemSchemaIssues {
        space: space(),
        after: String::new(),
        limit: 1,
    };
    let direct = node
        .direct
        .item_schema_issues(issues.clone())
        .await
        .unwrap();
    assert_eq!(node.http.item_schema_issues(issues).await.unwrap(), direct);
    assert!(direct.entries.is_empty());
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_roots_and_windows_ignore_other_relations_and_plain_metadata() {
    let node = Node::open().await;
    let mut mutations = vec![
        create("root", &[DIRECTORY_TYPE, "sample:folder"], json!({})),
        create("nested", &[DIRECTORY_TYPE], json!({})),
        create("person", &["sample:person"], json!({})),
        create("orphan", &["sample:person"], json!({})),
        ItemMutation::Create {
            temp_id: "text".into(),
            kind: ItemContentKind::Text,
            types: vec!["sample:note".into()],
            title: "note".into(),
            properties: BTreeMap::new(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec!["sample:file".into()],
            title: "file".into(),
            properties: BTreeMap::new(),
            file: Some(ItemFile {
                hash: blake3::hash(b"fixture").to_hex().to_string(),
                size: 7,
                media_type: "text/plain".into(),
            }),
        },
        link("ownership", "person", "root", "sample:owns"),
    ];
    for child in ["nested", "person", "text", "file"] {
        mutations.push(link(child, "root", child, DIRECTORY_RELATION));
    }
    let seeded = node
        .direct
        .item_apply(command("directory", mutations))
        .await
        .unwrap();
    let roots = ListItems {
        space: space(),
        item_id: None,
        after: String::new(),
        limit: 128,
    };
    let direct_roots = node.direct.item_children(roots.clone()).await.unwrap();
    assert_eq!(node.http.item_children(roots).await.unwrap(), direct_roots);
    assert_eq!(direct_roots.entries.len(), 1);
    assert_eq!(
        direct_roots.entries[0].item.id,
        seeded.created_items["root"]
    );
    let children = ListItems {
        space: space(),
        item_id: Some(seeded.created_items["root"].clone()),
        after: String::new(),
        limit: 128,
    };
    let direct_children = node.direct.item_children(children.clone()).await.unwrap();
    assert_eq!(
        node.http.item_children(children).await.unwrap(),
        direct_children
    );
    assert_eq!(
        direct_children
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<Vec<_>>(),
        vec!["nested", "note", "file"]
    );
    assert!(
        direct_children
            .entries
            .iter()
            .all(|entry| entry.edge.as_ref().unwrap().relation == DIRECTORY_RELATION)
    );
    let generic = node
        .page(query(
            ItemQueryScope::Roots {
                relation: DIRECTORY_RELATION.into(),
            },
            item_filter(&["sample:person"]),
            ItemFilter::default(),
        ))
        .await;
    assert_eq!(generic.entries.len(), 1);
    assert_eq!(generic.entries[0].item.id, seeded.created_items["orphan"]);
    let other_roots = node
        .page(query(
            ItemQueryScope::Roots {
                relation: "sample:owns".into(),
            },
            item_filter(&[DIRECTORY_TYPE]),
            ItemFilter::default(),
        ))
        .await;
    assert_eq!(other_roots.entries.len(), 1);
    assert_eq!(
        other_roots.entries[0].item.id,
        seeded.created_items["nested"]
    );
    for client in [&node.direct, &node.http] {
        let root_window = ChildrenWindow {
            space: space(),
            anchor: ItemChildrenAnchor::Root {
                item_id: seeded.created_items["orphan"].clone(),
            },
            limit: 1,
        };
        assert_eq!(
            client
                .item_children_window(root_window)
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotFound
        );
        let hidden_entry = ChildrenWindow {
            space: space(),
            anchor: ItemChildrenAnchor::Entry {
                parent_id: seeded.created_items["root"].clone(),
                entry_id: seeded.created_edges["person"].clone(),
            },
            limit: 1,
        };
        assert_eq!(
            client
                .item_children_window(hidden_entry)
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotFound
        );
        let file = client
            .item_file_state(GetItem {
                space: space(),
                item_id: seeded.created_items["file"].clone(),
            })
            .await
            .unwrap();
        assert_eq!(file.status, LocalFileStatus::Missing);
        assert!(!file.selected);
    }
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_schema_issues_page_over_connect_without_hiding_graph_facts() {
    let node = Node::open().await;
    let replica = Owner::open("sqlite::memory:").await.unwrap();
    let replica_client = Client::direct(replica.clone());
    let definition = ItemRelationDefinition {
        name: "sample:single_author".into(),
        source_types: vec!["sample:person".into()],
        target_types: vec!["sample:work".into()],
        cardinality: ItemSchemaCardinality::One,
    };
    let seeded = node
        .direct
        .item_apply(command(
            "schema",
            vec![
                create("person", &["sample:person"], json!({})),
                create("a", &["sample:work"], json!({})),
                create("b", &["sample:work"], json!({})),
                create(
                    "schema",
                    &[RELATION_SCHEMA_TYPE],
                    json!({"definition": definition}),
                ),
            ],
        ))
        .await
        .unwrap();
    support::copy_organization(&node.direct, &replica_client, &space()).await;
    let author = seeded.created_items["person"].clone();
    let relation = |child: &str| ItemMutation::Link {
        temp_id: "edge".into(),
        parent: ItemRef::Id(author.clone()),
        child: ItemRef::Id(seeded.created_items[child].clone()),
        relation: "sample:single_author".into(),
        types: vec!["sample:assertion".into()],
        name: String::new(),
        properties: BTreeMap::new(),
        order: ItemOrderTarget::End,
    };
    let left = node
        .direct
        .item_apply(command("left", vec![relation("a")]))
        .await
        .unwrap();
    let right = replica_client
        .item_apply(command("right", vec![relation("b")]))
        .await
        .unwrap();
    support::copy_organization(&replica_client, &node.http, &space()).await;
    let request = PageItemSchemaIssues {
        space: space(),
        after: String::new(),
        limit: 1,
    };
    let first = node
        .direct
        .item_schema_issues(request.clone())
        .await
        .unwrap();
    assert_eq!(
        node.http.item_schema_issues(request.clone()).await.unwrap(),
        first
    );
    assert!(first.has_more);
    assert_eq!(first.entries.len(), 1);
    let second_request = PageItemSchemaIssues {
        after: first.through.clone(),
        ..request
    };
    let second = node
        .direct
        .item_schema_issues(second_request.clone())
        .await
        .unwrap();
    assert_eq!(
        node.http.item_schema_issues(second_request).await.unwrap(),
        second
    );
    assert!(!second.has_more);
    assert_eq!(second.entries.len(), 1);
    let mut subjects = Vec::new();
    for issue in first.entries.iter().chain(&second.entries) {
        assert_eq!(issue.schema_id, seeded.created_items["schema"]);
        assert_eq!(issue.code, ItemSchemaIssueCode::Cardinality);
        let ItemGraphRef::Edge(id) = &issue.subject else {
            panic!("cardinality issue must retain the offending edge")
        };
        subjects.push(id.clone());
    }
    subjects.sort();
    let mut expected = vec![
        left.created_edges["edge"].clone(),
        right.created_edges["edge"].clone(),
    ];
    expected.sort();
    assert_eq!(subjects, expected);
    let facts = node
        .page(query(
            ItemQueryScope::Children {
                parent: author,
                relation: "sample:single_author".into(),
            },
            item_filter(&["sample:work"]),
            ItemFilter::default(),
        ))
        .await;
    assert_eq!(facts.entries.len(), 2);
    let json_client = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(node.url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}")),
    );
    let json_issues: ItemSchemaIssueList = json_client
        .schema_issues(pb::SchemaIssuesRequest {
            space: Some(pb::ItemSpaceKey {
                app_id: space().app_id,
                workspace_id: space().workspace_id,
                ..Default::default()
            })
            .into(),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .try_into()
        .unwrap();
    assert_eq!(json_issues, first);
    drop(json_client);
    tokio::time::timeout(WAIT, replica_client.close())
        .await
        .unwrap();
    tokio::time::timeout(WAIT, replica.close())
        .await
        .unwrap()
        .unwrap();
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_composition_and_multikey_cursor_cross_direct_and_both_connect_codecs() {
    let node = Node::open().await;
    let seeded = node
        .direct
        .item_apply(command(
            "composition",
            vec![
                indexed_property("published"),
                indexed_property("source"),
                create("team", &["sample:team"], json!({})),
                create("account", &["sample:account"], json!({})),
                create("first", &["sample:work"], json!({"published": i64::MAX})),
                create("second", &["sample:work"], json!({"published": i64::MIN})),
                create("unknown", &["sample:work"], json!({})),
                link("member", "team", "account", "sample:member"),
                link("author-a", "account", "first", "sample:authored"),
                link("author-b", "account", "second", "sample:authored"),
                link("author-c", "account", "unknown", "sample:authored"),
                link("parallel", "account", "first", "sample:authored"),
            ],
        ))
        .await
        .unwrap();
    let mut request = QueryItems {
        space: space(),
        after: String::new(),
        limit: 1,
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    item_filter(&["sample:work"]).into(),
                    ItemPredicate::Exists {
                        relation: "sample:authored".into(),
                        direction: ItemRelationDirection::Incoming,
                        edge_predicate: ItemFilter {
                            types: vec![],
                            properties: vec![property(
                                &["source", "provider"],
                                ItemPropertyOperator::Eq,
                                ItemScalar::String("fixture".into()),
                            )],
                        }
                        .into(),
                        target_predicate: Box::new(ItemPredicate::Exists {
                            relation: "sample:member".into(),
                            direction: ItemRelationDirection::Incoming,
                            edge_predicate: ItemEdgePredicate::default(),
                            target_predicate: Box::new(ItemPredicate::Ids {
                                ids: vec![seeded.created_items["team"].clone()],
                            }),
                        }),
                    },
                    ItemPredicate::Or {
                        predicates: vec![
                            ItemPredicate::PropertyState {
                                property: "published".into(),
                                state: ItemPropertyState::Missing,
                            },
                            ItemPredicate::Not {
                                predicate: Box::new(
                                    ItemFilter {
                                        types: vec![],
                                        properties: vec![property(
                                            &["published"],
                                            ItemPropertyOperator::Eq,
                                            ItemScalar::Null,
                                        )],
                                    }
                                    .into(),
                                ),
                            },
                        ],
                    },
                ],
            },
            order: vec![
                ItemQueryOrder::Time {
                    path: vec!["published".into()],
                    direction: ItemSortDirection::Desc,
                },
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
            ],
        },
    };
    let first = node.page(request.clone()).await;
    assert_eq!(first.entries[0].item.id, seeded.created_items["first"]);
    assert!(first.has_more);
    assert!(first.entries[0].edge.is_none());
    request.after = first.through.clone();
    request.limit = 2;
    let rest = node.page(request.clone()).await;
    assert_eq!(
        rest.entries.iter().map(|e| &e.item.id).collect::<Vec<_>>(),
        vec![
            &seeded.created_items["second"],
            &seeded.created_items["unknown"]
        ]
    );
    assert!(!rest.has_more);
    request.query.order.swap(0, 1);
    for client in [&node.direct, &node.http] {
        assert_eq!(
            client.item_query(request.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    let mut excessive = request.clone();
    excessive.after.clear();
    excessive.query.predicate = ItemPredicate::default();
    for _ in 0..8 {
        excessive.query.predicate = ItemPredicate::Not {
            predicate: Box::new(excessive.query.predicate),
        };
    }
    for client in [&node.direct, &node.http] {
        assert_eq!(
            client.item_query(excessive.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    // The protobuf request still carries exactly the canonical JSON object;
    // retired top-level fields fail on the real JSON Connect endpoint.
    let json_client = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(node.url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}")),
    );
    let mut invalid = serde_json::to_value(&request.query).unwrap();
    invalid["filter"] = json!({"types":[],"properties":[]});
    let error = json_client
        .query(pb::QueryRequest {
            space: Some(pb::ItemSpaceKey {
                app_id: space().app_id,
                workspace_id: space().workspace_id,
                ..Default::default()
            })
            .into(),
            query_json: invalid.to_string(),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    drop(json_client);
    node.close().await;
}
