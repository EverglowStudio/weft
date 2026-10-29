use serde_json::{Value, json};
use std::collections::BTreeMap;
use weft_storage::{
    Store,
    items::*,
    lock_file_lifecycle,
    sea_orm::{
        DatabaseTransaction, DbBackend, IsolationLevel, SqliteTransactionMode, TransactionOptions,
        TransactionTrait,
    },
};

pub fn space(label: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "retained-input-contract".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::new_v4()),
    }
}

pub fn create(name: &str, types: &[&str], properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

pub fn definition(name: &str, enabled: bool) -> ItemPropertyDefinition {
    ItemPropertyDefinition {
        name: name.into(),
        value_index: enabled,
        value_type: ItemSchemaValueType::Any,
        cardinality: ItemSchemaCardinality::One,
        ref_types: vec![],
    }
}

pub fn index(name: &str, enabled: bool) -> ItemMutation {
    create(
        &format!("index-{name}"),
        &[PROPERTY_SCHEMA_TYPE],
        json!({"definition": definition(name, enabled)}),
    )
}

pub fn set(id: &str, name: &str, value: Value) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(id.into()),
        key: name.into(),
        value: Some(value),
    }
}

pub fn title(id: &str, value: &str) -> ItemMutation {
    ItemMutation::SetTitle {
        item: ItemRef::Id(id.into()),
        title: value.into(),
    }
}

pub fn link(name: &str, parent: &str, child: &str, relation: &str, values: Value) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: serde_json::from_value(values).unwrap(),
        order: ItemOrderTarget::End,
    }
}

pub async fn apply(
    store: &Store,
    key: &ItemSpaceKey,
    command: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    store
        .item_mutate(key, command, None, mutations)
        .await
        .unwrap()
}

pub fn query(kind: &str) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec![kind.into()],
            properties: vec![],
        }
        .into(),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    }
}

pub fn matching(kind: &str, name: &str, value: ItemScalar) -> ItemQuery {
    ItemQuery {
        predicate: ItemFilter {
            types: vec![kind.into()],
            properties: vec![ItemPropertyFilter {
                path: vec![name.into()],
                operator: ItemPropertyOperator::Eq,
                value,
            }],
        }
        .into(),
        ..query(kind)
    }
}

pub fn scope(query: ItemQuery) -> ItemSelectionScope {
    ItemSelectionScope {
        selection: ItemSelection::Query { query },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "retained-view-1".into(),
    }
}

pub fn members(scope: ItemSelectionScope, limit: u32) -> ItemSelectionMemberRequest {
    ItemSelectionMemberRequest {
        scope,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit,
    }
}

pub fn groups(scope: ItemSelectionScope, name: &str, limit: u32) -> ItemGroupRequest {
    ItemGroupRequest {
        scope,
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec![name.into()],
        },
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit,
    }
}

pub fn scalar(value: &str) -> ItemGroupKey {
    ItemGroupKey::Scalar {
        value: ItemScalar::String(value.into()),
    }
}

pub fn dates(query: ItemQuery) -> DateQuery {
    DateQuery {
        query,
        unit: DateUnitSelector::Identity,
        fields: vec![DateField {
            name: "published".into(),
            source: DateSourceSelector::Unit,
            instant_path: None,
            civil_path: Some(vec!["when_day".into()]),
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        generation: "retained-view-1".into(),
    }
}

pub fn date_groups(selection: DateQuery, limit: u32) -> DateGroupRequest {
    DateGroupRequest {
        selection,
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit,
    }
}

pub fn date_members(selection: DateQuery, limit: u32) -> DateMemberRequest {
    DateMemberRequest {
        selection,
        filter: DateMemberFilter::All,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit,
    }
}

pub fn step(relation: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}

pub fn list_titles(list: &ItemList) -> Vec<&str> {
    list.entries
        .iter()
        .map(|entry| entry.item.title.as_str())
        .collect()
}

pub async fn all_query(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
) -> Vec<ItemEntry> {
    let mut result = vec![];
    let mut after = String::new();
    for _ in 0..32 {
        let page = store
            .item_query_at(key, point, query, &after, 1)
            .await
            .unwrap();
        assert!(page.entries.len() <= 1);
        result.extend(page.entries);
        if !page.has_more {
            return result;
        }
        assert_ne!(page.through, after, "a retained page must advance");
        after = page.through;
    }
    panic!("small retained fixture failed to finish");
}

pub async fn fenced(store: &Store) -> DatabaseTransaction {
    let options = match store.connection().get_database_backend() {
        DbBackend::Sqlite => TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        },
        DbBackend::Postgres => TransactionOptions {
            isolation_level: Some(IsolationLevel::ReadCommitted),
            ..Default::default()
        },
        backend => panic!("unsupported fixture backend: {backend:?}"),
    };
    let tx = store
        .connection()
        .begin_with_options(options)
        .await
        .unwrap();
    lock_file_lifecycle(&tx).await.unwrap();
    tx
}

pub async fn prune_all(store: &Store, key: &ItemSpaceKey, limit: u32) -> u64 {
    let mut removed = 0;
    for _ in 0..256 {
        let page = store.item_prune_retained(key, limit).await.unwrap();
        assert!(page.removed_rows <= limit);
        if page.removed_rows > 0 {
            assert!(page.removed_bytes > 0);
        }
        removed += u64::from(page.removed_rows);
        if !page.has_more {
            return removed;
        }
        assert!(page.removed_rows > 0, "pruning must make bounded progress");
    }
    panic!("small retained fixture did not finish pruning");
}

pub struct Graph {
    pub key: ItemSpaceKey,
    pub items: BTreeMap<String, String>,
    pub edges: BTreeMap<String, String>,
    pub version: ItemReadVersion,
}

impl Graph {
    pub fn id(&self, name: &str) -> &str {
        &self.items[name]
    }
    pub fn edge(&self, name: &str) -> &str {
        &self.edges[name]
    }
}

pub async fn graph(store: &Store, label: &str) -> Graph {
    let key = space(label);
    let seed = apply(
        store,
        &key,
        "seed",
        &[
            index("category", true),
            index("when_day", true),
            index("role", true),
            create("root", &[DIRECTORY_TYPE], json!({})),
            create(
                "a",
                &["work", DIRECTORY_TYPE],
                json!({"category": "alpha", "when_day": 0, "raw": {"text": "old-a"}}),
            ),
            create(
                "b",
                &["work", DIRECTORY_TYPE],
                json!({"category": "beta", "when_day": 366, "raw": {"text": "old-b"}}),
            ),
            create(
                "c",
                &["work", DIRECTORY_TYPE],
                json!({"category": "charlie", "when_day": 731}),
            ),
            create("source", &["source"], json!({"raw": "old-source"})),
            link("root-a", "root", "a", DIRECTORY_RELATION, json!({})),
            link("root-b", "root", "b", DIRECTORY_RELATION, json!({})),
            link("root-c", "root", "c", DIRECTORY_RELATION, json!({})),
            link(
                "a-source",
                "a",
                "source",
                "source",
                json!({"role": "author"}),
            ),
            link(
                "b-source",
                "b",
                "source",
                "source",
                json!({"role": "author"}),
            ),
            link(
                "c-source",
                "c",
                "source",
                "source",
                json!({"role": "author"}),
            ),
        ],
    )
    .await;
    Graph {
        key,
        items: seed.created_items,
        edges: seed.created_edges,
        version: (&seed.state).into(),
    }
}

pub async fn change_graph(store: &Store, fixture: &Graph) -> ItemMutationResult {
    apply(
        store,
        &fixture.key,
        "change",
        &[
            title(fixture.id("a"), "z-a"),
            set(fixture.id("a"), "category", json!("gamma")),
            set(fixture.id("a"), "when_day", json!(1096)),
            set(fixture.id("a"), "raw", json!({"text": "new-a"})),
            ItemMutation::Delete {
                item: ItemRef::Id(fixture.id("b").into()),
            },
            ItemMutation::RemoveType {
                item: ItemRef::Id(fixture.id("c").into()),
                type_id: "work".into(),
            },
            ItemMutation::RemoveType {
                item: ItemRef::Id(fixture.id("c").into()),
                type_id: DIRECTORY_TYPE.into(),
            },
            title(fixture.id("source"), "new-source"),
            ItemMutation::EditEdgeProperties {
                edge_id: fixture.edge("a-source").into(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "role".into(),
                    value: ItemPropertyValue::Json(json!("guest")),
                }],
            },
            create(
                "d",
                &["work", DIRECTORY_TYPE],
                json!({"category": "delta", "when_day": 1461}),
            ),
            ItemMutation::Link {
                temp_id: "root-d".into(),
                parent: ItemRef::Id(fixture.id("root").into()),
                child: ItemRef::Temp("d".into()),
                relation: DIRECTORY_RELATION.into(),
                types: vec![],
                name: "root-d".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
        ],
    )
    .await
}
