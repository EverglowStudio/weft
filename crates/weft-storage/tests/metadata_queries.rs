//! The same metadata-query contract runs against real SQLite and PostgreSQL stores.
#![cfg(not(target_arch = "wasm32"))]

mod item_support;

mod item_query_support;
use item_query_support::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Alias, Expr, ExprTrait, Order, Query, Value as SqlValue},
    },
};

fn space(name: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-query-test".into(),
        workspace_id: format!("{name}-{}", uuid::Uuid::now_v7()),
    }
}

fn properties(value: Value) -> ItemProperties {
    serde_json::from_value(value).unwrap()
}

fn create(name: &str, kind: ItemContentKind, types: &[&str], values: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind,
        types: types.iter().map(|v| (*v).into()).collect(),
        title: name.into(),
        properties: properties(values),
        file: (kind == ItemContentKind::File).then(|| ItemFile {
            hash: "a".repeat(64),
            size: 42,
            media_type: "text/plain".into(),
        }),
    }
}

fn link(
    name: &str,
    parent: &str,
    child: &str,
    relation: &str,
    types: &[&str],
    values: Value,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: types.iter().map(|v| (*v).into()).collect(),
        name: name.into(),
        properties: properties(values),
        order: ItemOrderTarget::End,
    }
}

fn query(scope: ItemQueryScope) -> ItemQuery {
    ItemQuery {
        scope,
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    }
}

fn property(
    path: &[&str],
    operator: ItemPropertyOperator,
    value: ItemScalar,
) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|v| (*v).into()).collect(),
        operator,
        value,
    }
}

async fn all_pages(store: &Store, key: &ItemSpaceKey, query: &ItemQuery) -> Vec<ItemEntry> {
    let mut after = String::new();
    let mut result = Vec::new();
    for _ in 0..128 {
        let page = store.item_query(key, query, &after, 1).await.unwrap();
        assert!(page.entries.len() <= 1);
        result.extend(page.entries);
        if !page.has_more {
            let empty = store
                .item_query(key, query, &page.through, 1)
                .await
                .unwrap();
            assert!(empty.entries.is_empty());
            assert!(!empty.has_more);
            assert_eq!(empty.through, page.through);
            return result;
        }
        assert_ne!(after, page.through);
        after = page.through;
    }
    panic!("bounded fixture did not finish pagination");
}

async fn assert_titles(store: &Store, key: &ItemSpaceKey, query: &ItemQuery, expected: &[&str]) {
    let rows = all_pages(store, key, query).await;
    assert_eq!(
        rows.iter()
            .map(|r| r.item.title.as_str())
            .collect::<BTreeSet<_>>(),
        expected.iter().copied().collect::<BTreeSet<_>>()
    );
    assert_eq!(rows.len(), expected.len());
}

async fn checked_query_contract(store: &Store) {
    let key = space("checked-live");
    let make = |name| create(name, ItemContentKind::Metadata, &[], json!({}));
    let first = store
        .item_mutate(&key, "seed", None, &[make("a"), make("b")])
        .await
        .unwrap();
    let expected = ItemReadVersion::from(&first.state);
    let all = query(ItemQueryScope::All);
    let page = store
        .item_query_checked(&key, &expected, &all, "", 1)
        .await
        .unwrap();
    assert!(page.has_more);
    store
        .item_mutate(&key, "advance", None, &[make("c")])
        .await
        .unwrap();
    for (q, cursor) in [
        (all, page.through.as_str()),
        (
            query(ItemQueryScope::Children {
                parent: first.created_items["a"].clone(),
                relation: "contains".into(),
            }),
            "",
        ),
        (
            query(ItemQueryScope::Parents {
                child: first.created_items["b"].clone(),
                relation: "contains".into(),
            }),
            "",
        ),
    ] {
        assert!(matches!(
            store
                .item_query_checked(&key, &expected, &q, cursor, 1)
                .await,
            Err(ItemError::StaleVersion)
        ));
    }
}

#[tokio::test]
async fn sqlite_checked_queries_verify_the_live_version_in_all_scopes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    checked_query_contract(&store).await;
    store.close().await.unwrap();
}

async fn scalar_contract(store: &Store) {
    let key = space("scalar");
    let values = [
        ("minimum", json!(i64::MIN)),
        ("negative", json!(-1)),
        ("zero", json!(0)),
        ("one", json!(1)),
        ("precise", json!(9_007_199_254_740_993_u64)),
        ("maximum", json!(i64::MAX)),
        ("large", json!(i64::MAX as u64 + 1)),
        ("unsigned-before", json!(u64::MAX - 1)),
        ("unsigned", json!(u64::MAX)),
        ("float-negative", json!(-2.5)),
        ("float-zero", json!(0.0)),
        ("float-negative-zero", json!(-0.0)),
        ("float-one", json!(1.0)),
        ("null", Value::Null),
        ("bool", json!(true)),
    ];
    let strings = [
        ("string-empty", ""),
        ("string-nul", "\0"),
        ("string-prefix", "A"),
        ("string", "A\0é"),
        ("string-extension", "A\0éx"),
        ("string-ascii", "Aa"),
        ("string-lower", "a"),
        ("string-decomposed", "e\u{301}"),
        ("string-accent", "é"),
        ("string-chinese", "中文"),
        ("string-emoji", "😀"),
    ];
    let mut mutations: Vec<_> = values
        .into_iter()
        .map(|(name, value)| {
            create(
                name,
                ItemContentKind::Metadata,
                &["test:scalar"],
                json!({"value": value}),
            )
        })
        .collect();
    mutations.extend(strings.iter().map(|(name, value)| {
        create(
            name,
            ItemContentKind::Metadata,
            &["test:scalar"],
            json!({"value": value}),
        )
    }));
    mutations.push(create(
        "missing",
        ItemContentKind::Metadata,
        &["test:scalar"],
        json!({}),
    ));
    mutations.push(create(
        "nested",
        ItemContentKind::Metadata,
        &["test:b", "test:a", "test:a"],
        json!({
            "tags": ["red", "red", "blue"], "nested": [{"rating": [3, 5]}, {"rating": 7}],
            "a.b": 9, "a": {"b": 11}, "empty_object": {}, "empty_array": [],
        }),
    ));
    mutations.extend(
        ["value", "tags", "nested", "a.b", "a", "selected"]
            .into_iter()
            .map(item_support::indexed_property),
    );
    let created = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let base = query(ItemQueryScope::All);
    for (operator, value, expected) in [
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(1),
            vec!["one"],
        ),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(u64::MAX),
            vec!["unsigned"],
        ),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Integer(9_007_199_254_740_993),
            vec!["precise"],
        ),
        (
            ItemPropertyOperator::Lt,
            ItemScalar::Unsigned(0),
            vec!["minimum", "negative"],
        ),
        (
            ItemPropertyOperator::Lte,
            ItemScalar::Integer(-1),
            vec!["minimum", "negative"],
        ),
        (
            ItemPropertyOperator::Gt,
            ItemScalar::Integer(i64::MAX),
            vec!["large", "unsigned-before", "unsigned"],
        ),
        (
            ItemPropertyOperator::Gte,
            ItemScalar::Unsigned(u64::MAX - 1),
            vec!["unsigned-before", "unsigned"],
        ),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Float(1.0),
            vec!["float-one"],
        ),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Float(-0.0),
            vec!["float-zero", "float-negative-zero"],
        ),
        (
            ItemPropertyOperator::Lt,
            ItemScalar::Float(0.0),
            vec!["float-negative"],
        ),
        (ItemPropertyOperator::Eq, ItemScalar::Null, vec!["null"]),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::Bool(true),
            vec!["bool"],
        ),
        (
            ItemPropertyOperator::Eq,
            ItemScalar::String("A\0é".into()),
            vec!["string"],
        ),
    ] {
        let mut query = base.clone();
        query_filter(&mut query)
            .properties
            .push(property(&["value"], operator, value));
        assert_titles(store, &key, &query, &expected).await;
    }
    for (_, value) in strings {
        for operator in [
            ItemPropertyOperator::Eq,
            ItemPropertyOperator::Lt,
            ItemPropertyOperator::Lte,
            ItemPropertyOperator::Gt,
            ItemPropertyOperator::Gte,
        ] {
            let expected: Vec<_> = strings
                .iter()
                .filter(|(_, candidate)| match operator {
                    ItemPropertyOperator::Eq => candidate.as_bytes() == value.as_bytes(),
                    ItemPropertyOperator::Lt => candidate.as_bytes() < value.as_bytes(),
                    ItemPropertyOperator::Lte => candidate.as_bytes() <= value.as_bytes(),
                    ItemPropertyOperator::Gt => candidate.as_bytes() > value.as_bytes(),
                    ItemPropertyOperator::Gte => candidate.as_bytes() >= value.as_bytes(),
                })
                .map(|(name, _)| *name)
                .collect();
            let mut filtered = base.clone();
            query_filter(&mut filtered).properties.push(property(
                &["value"],
                operator,
                ItemScalar::String(value.into()),
            ));
            assert_titles(store, &key, &filtered, &expected).await;
        }
    }
    let mut nested = base.clone();
    query_filter(&mut nested).types = vec!["test:a".into(), "test:b".into()];
    for (path, value) in [
        (vec!["tags"], ItemScalar::String("red".into())),
        (vec!["tags"], ItemScalar::String("blue".into())),
        (vec!["nested", "rating"], ItemScalar::Unsigned(5)),
        (vec!["a.b"], ItemScalar::Integer(9)),
        (vec!["a", "b"], ItemScalar::Integer(11)),
    ] {
        query_filter(&mut nested)
            .properties
            .push(property(&path, ItemPropertyOperator::Eq, value));
    }
    assert_titles(store, &key, &nested, &["nested"]).await;
    let item = store
        .item_get(&key, &created.created_items["nested"])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.summary.types, ["test:a", "test:b"]);
    assert_eq!(
        store
            .item_snapshot(&key, &item.summary.id)
            .await
            .unwrap()
            .item,
        item
    );
    for name in ["empty_object", "empty_array"] {
        let select = Query::select()
            .expr_as(
                item_support::physical::column("weft_item_presence", "property_name"),
                Alias::new("property_name"),
            )
            .from(Alias::new("weft_item_presence"))
            .and_where(item_support::physical::scope(&key))
            .and_where(item_support::physical::owner(
                &key,
                "item",
                &item.summary.id,
            ))
            .and_where(
                item_support::physical::column("weft_item_presence", "property_name").eq(name),
            )
            .to_owned();
        let rows = store.connection().query_all(&select).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].try_get::<String>("", "property_name").unwrap(),
            name
        );
    }
    // Empty containers produce presence only. Null and the empty string
    // occupy distinct native domains, without a sentinel hash.
    for (owner, table, columns) in [
        (
            &created.created_items["null"],
            "weft_item_eav_int",
            ["value_hi", "value_int"],
        ),
        (
            &created.created_items["string-empty"],
            "weft_item_eav_str",
            ["value_key", "value_rest"],
        ),
    ] {
        let select = Query::select()
            .columns(columns.map(Alias::new))
            .from(Alias::new(table))
            .and_where(item_support::physical::scope(&key))
            .and_where(item_support::physical::owner(&key, "item", owner))
            .and_where(item_support::physical::column(table, "path").eq(r#"["value"]"#))
            .to_owned();
        let rows = store.connection().query_all(&select).await.unwrap();
        assert_eq!(rows.len(), 1);
        if table.ends_with("_int") {
            assert_eq!(rows[0].try_get::<i64>("", "value_hi").unwrap(), -2);
            assert_eq!(rows[0].try_get::<i64>("", "value_int").unwrap(), 0);
        } else {
            assert!(
                columns
                    .iter()
                    .all(|c| rows[0].try_get::<Vec<u8>>("", c).unwrap().is_empty())
            );
        }
    }
    // Choose the last two UUIDs so nonmatching rows precede every filtered result.
    let all = all_pages(store, &key, &base).await;
    let selected = &all[all.len() - 2..];
    let mutations: Vec<_> = selected
        .iter()
        .flat_map(|row| {
            [
                ItemMutation::AddType {
                    item: ItemRef::Id(row.item.id.clone()),
                    type_id: "test:selected".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(row.item.id.clone()),
                    key: "selected".into(),
                    value: Some(json!(true)),
                },
            ]
        })
        .collect();
    store
        .item_mutate(&key, "select", None, &mutations)
        .await
        .unwrap();
    let mut filtered = base.clone();
    query_filter(&mut filtered)
        .types
        .push("test:selected".into());
    query_filter(&mut filtered).properties.push(property(
        &["selected"],
        ItemPropertyOperator::Eq,
        ItemScalar::Bool(true),
    ));
    let first = store.item_query(&key, &filtered, "", 1).await.unwrap();
    assert_eq!(first.entries[0].item.id, selected[0].item.id);
    assert!(first.has_more);
    assert_eq!(all_pages(store, &key, &filtered).await.len(), 2);
    invalid_queries(store, &key, &filtered, &first.through).await;
}

async fn assert_float_roundtrip(
    store: &Store,
    key: &ItemSpaceKey,
    created: &ItemMutationResult,
    original: f64,
) {
    let item_id = &created.created_items["item"];
    let edge_id = &created.created_edges["edge"];
    let item = store.item_get(key, item_id).await.unwrap().unwrap();
    let item_float = item.properties["score"].as_f64().unwrap();
    assert_eq!(item_float.to_bits(), original.to_bits());

    let mut children = query(ItemQueryScope::Children {
        parent: created.created_items["parent"].clone(),
        relation: "test:float".into(),
    });
    let rows = all_pages(store, key, &children).await;
    assert_eq!(rows.len(), 1);
    let edge = rows[0].edge.as_ref().unwrap();
    assert_eq!(&edge.id, edge_id);
    let edge_float = edge.properties["score"].as_f64().unwrap();
    assert_eq!(edge_float.to_bits(), original.to_bits());

    // Both the original scalar and the SQL readback must match the exact index keys.
    for (item_value, edge_value) in [(original, original), (item_float, edge_float)] {
        query_filter(&mut children).properties = vec![property(
            &["score"],
            ItemPropertyOperator::Eq,
            ItemScalar::Float(item_value),
        )];
        query_edge_filter(&mut children).properties = vec![property(
            &["score"],
            ItemPropertyOperator::Eq,
            ItemScalar::Float(edge_value),
        )];
        let rows = all_pages(store, key, &children).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(&rows[0].item.id, item_id);
        assert_eq!(&rows[0].edge.as_ref().unwrap().id, edge_id);
    }
}

async fn float_roundtrip_contract(url: &str) {
    let key = space("float-roundtrip");
    // Initialize from f64 directly; parsing JSON here could hide a changed bit pattern.
    let original = 51.248178375505404_f64;
    let store = Store::open(url).await.unwrap();
    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("score"),
                create("parent", ItemContentKind::Metadata, &[], json!({})),
                create(
                    "item",
                    ItemContentKind::Metadata,
                    &[],
                    json!({"score": original}),
                ),
                link(
                    "edge",
                    "parent",
                    "item",
                    "test:float",
                    &[],
                    json!({"score": original}),
                ),
            ],
        )
        .await
        .unwrap();
    assert_float_roundtrip(&store, &key, &created, original).await;
    store.close().await.unwrap();

    let reopened = Store::open(url).await.unwrap();
    assert_float_roundtrip(&reopened, &key, &created, original).await;
    reopened.item_rebuild(&key).await.unwrap();
    assert_float_roundtrip(&reopened, &key, &created, original).await;
    reopened.close().await.unwrap();
}

async fn invalid_queries(store: &Store, key: &ItemSpaceKey, original: &ItemQuery, cursor: &str) {
    let mut changed = original.clone();
    query_filter(&mut changed).types.push("test:other".into());
    assert_eq!(
        store.item_query(key, &changed, cursor, 1).await,
        Err(ItemError::InvalidPage)
    );
    changed = original.clone();
    query_filter(&mut changed).properties[0].value = ItemScalar::Bool(false);
    assert_eq!(
        store.item_query(key, &changed, cursor, 1).await,
        Err(ItemError::InvalidPage)
    );
    changed = original.clone();
    query_filter(&mut changed).properties[0].path = vec!["other".into()];
    assert_eq!(
        store.item_query(key, &changed, cursor, 1).await,
        Err(ItemError::InvalidPage)
    );
    changed = original.clone();
    changed.scope = ItemQueryScope::Roots {
        relation: DIRECTORY_RELATION.into(),
    };
    assert_eq!(
        store.item_query(key, &changed, cursor, 1).await,
        Err(ItemError::InvalidPage)
    );
    let other_space = space("other");
    assert_eq!(
        store.item_query(&other_space, original, cursor, 1).await,
        Err(ItemError::InvalidPage)
    );
    for limit in [0, MAX_ITEM_PAGE + 1] {
        assert_eq!(
            store.item_query(key, original, "", limit).await,
            Err(ItemError::InvalidPage)
        );
    }
    for (operator, value) in [
        (ItemPropertyOperator::Lt, ItemScalar::Null),
        (ItemPropertyOperator::Gte, ItemScalar::Bool(true)),
        (ItemPropertyOperator::Eq, ItemScalar::Float(f64::NAN)),
        (ItemPropertyOperator::Eq, ItemScalar::Float(f64::INFINITY)),
    ] {
        let mut invalid = query(ItemQueryScope::All);
        query_filter(&mut invalid)
            .properties
            .push(property(&["value"], operator, value));
        assert_eq!(
            store.item_query(key, &invalid, "", 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    for scope in [
        ItemQueryScope::All,
        ItemQueryScope::Roots {
            relation: DIRECTORY_RELATION.into(),
        },
    ] {
        let mut invalid = query(scope);
        query_edge_filter(&mut invalid)
            .types
            .push("test:edge".into());
        assert_eq!(
            store.item_query(key, &invalid, "", 1).await,
            Err(ItemError::InvalidPage)
        );
        query_edge_filter(&mut invalid).types.clear();
        query_edge_filter(&mut invalid).properties.push(property(
            &["value"],
            ItemPropertyOperator::Eq,
            ItemScalar::Null,
        ));
        assert_eq!(
            store.item_query(key, &invalid, "", 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    let invalid = query(ItemQueryScope::Roots {
        relation: "e\u{301}".into(),
    });
    assert_eq!(
        store.item_query(key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
}

async fn relation_contract(store: &Store) {
    let key = space("relations");
    let mut mutations = vec![
        item_support::indexed_property("rank"),
        create(
            "parent",
            ItemContentKind::Metadata,
            &[DIRECTORY_TYPE],
            json!({}),
        ),
        create(
            "other-parent",
            ItemContentKind::Metadata,
            &[DIRECTORY_TYPE],
            json!({}),
        ),
        create(
            "person",
            ItemContentKind::Metadata,
            &["test:person"],
            json!({}),
        ),
        create("text", ItemContentKind::Text, &["test:content"], json!({})),
        create("file", ItemContentKind::File, &["test:content"], json!({})),
        create(
            "folder",
            ItemContentKind::Metadata,
            &[DIRECTORY_TYPE, "test:content"],
            json!({}),
        ),
        create(
            "structured",
            ItemContentKind::Structured,
            &["test:content"],
            json!({}),
        ),
    ];
    for child in ["person", "text", "file", "folder", "structured"] {
        mutations.push(link(
            child,
            "parent",
            child,
            DIRECTORY_RELATION,
            &["test:entry"],
            json!({"rank": 1}),
        ));
    }
    mutations.extend([
        link(
            "custom-person",
            "parent",
            "person",
            "test:authored",
            &["test:edge"],
            json!({"rank": 0}),
        ),
        link(
            "custom-text",
            "parent",
            "text",
            "test:authored",
            &["test:selected", "test:edge"],
            json!({"rank": 3}),
        ),
        link(
            "type-miss",
            "parent",
            "text",
            "test:authored",
            &["test:edge"],
            json!({"rank": 8}),
        ),
        link(
            "parallel",
            "parent",
            "text",
            "test:authored",
            &["test:edge", "test:selected"],
            json!({"rank": 4}),
        ),
        link(
            "other-text",
            "other-parent",
            "text",
            "test:authored",
            &["test:edge"],
            json!({"rank": 5}),
        ),
    ]);
    let created = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let parent = &created.created_items["parent"];
    let text = &created.created_items["text"];
    let mut custom = query(ItemQueryScope::Children {
        parent: parent.clone(),
        relation: "test:authored".into(),
    });
    query_filter(&mut custom).types.push("test:content".into());
    query_edge_filter(&mut custom).types = vec!["test:edge".into(), "test:selected".into()];
    query_edge_filter(&mut custom).properties.push(property(
        &["rank"],
        ItemPropertyOperator::Gte,
        ItemScalar::Integer(3),
    ));
    let rows = all_pages(store, &key, &custom).await;
    assert_eq!(
        rows.iter()
            .map(|r| &r.edge.as_ref().unwrap().id)
            .collect::<Vec<_>>(),
        [
            &created.created_edges["custom-text"],
            &created.created_edges["parallel"]
        ]
    );
    assert!(rows.iter().all(|r| r.item.id == *text));
    assert_eq!(
        rows[0].edge.as_ref().unwrap().types,
        ["test:edge", "test:selected"]
    );
    assert_eq!(rows[0].edge.as_ref().unwrap().relation, "test:authored");
    let first = store.item_query(&key, &custom, "", 1).await.unwrap();
    for changed in [
        {
            let mut q = custom.clone();
            query_edge_filter(&mut q).types.pop();
            q
        },
        {
            let mut q = custom.clone();
            query_edge_filter(&mut q).properties[0].operator = ItemPropertyOperator::Gt;
            q
        },
        {
            let mut q = custom.clone();
            q.scope = ItemQueryScope::Children {
                parent: parent.clone(),
                relation: DIRECTORY_RELATION.into(),
            };
            q
        },
        {
            let mut q = custom.clone();
            q.scope = ItemQueryScope::Children {
                parent: created.created_items["other-parent"].clone(),
                relation: "test:authored".into(),
            };
            q
        },
    ] {
        assert_eq!(
            store.item_query(&key, &changed, &first.through, 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    let parents = query(ItemQueryScope::Parents {
        child: text.clone(),
        relation: "test:authored".into(),
    });
    let parents_rows = all_pages(store, &key, &parents).await;
    let ids: Vec<_> = parents_rows
        .iter()
        .map(|r| r.edge.as_ref().unwrap().id.clone())
        .collect();
    let mut expected = vec![
        created.created_edges["custom-text"].clone(),
        created.created_edges["parallel"].clone(),
        created.created_edges["type-miss"].clone(),
        created.created_edges["other-text"].clone(),
    ];
    expected.sort();
    assert_eq!(ids, expected);
    let legacy = store.item_parents(&key, text, "", 128).await.unwrap();
    assert_eq!(legacy.entries.len(), 1);
    assert_eq!(
        legacy.entries[0].edge.as_ref().unwrap().id,
        created.created_edges["text"]
    );
    let directory = store
        .item_children(&key, Some(parent), "", 128)
        .await
        .unwrap();
    assert_eq!(
        directory
            .entries
            .iter()
            .map(|r| r.item.title.as_str())
            .collect::<Vec<_>>(),
        ["text", "file", "folder", "structured"]
    );
    let generic_directory = query(ItemQueryScope::Children {
        parent: parent.clone(),
        relation: DIRECTORY_RELATION.into(),
    });
    assert_eq!(all_pages(store, &key, &generic_directory).await.len(), 5);
    let window = store
        .item_children_window(
            &key,
            &ItemChildrenAnchor::Entry {
                parent_id: parent.clone(),
                entry_id: created.created_edges["file"].clone(),
            },
            2,
        )
        .await
        .unwrap();
    assert_eq!(window.entries, directory.entries[1..3]);
    assert!(window.has_more);
    let tail = store
        .item_children(&key, Some(parent), &window.through, 2)
        .await
        .unwrap();
    assert_eq!(tail.entries, directory.entries[3..]);
    for edge in ["person", "custom-text"] {
        assert_eq!(
            store
                .item_children_window(
                    &key,
                    &ItemChildrenAnchor::Entry {
                        parent_id: parent.clone(),
                        entry_id: created.created_edges[edge].clone(),
                    },
                    2
                )
                .await,
            Err(ItemError::NotFound)
        );
    }
    // A directory-only incoming edge does not exclude a custom-relation root.
    let custom_roots = query(ItemQueryScope::Roots {
        relation: "test:authored".into(),
    });
    assert_titles(
        store,
        &key,
        &custom_roots,
        &[
            "parent",
            "other-parent",
            "file",
            "folder",
            "structured",
            "index-rank",
        ],
    )
    .await;
    store
        .item_mutate(
            &key,
            "delete-parent",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(parent.clone()),
            }],
        )
        .await
        .unwrap();
    assert!(all_pages(store, &key, &custom).await.is_empty());
    assert_eq!(all_pages(store, &key, &parents).await.len(), 1);
    let roots = query(ItemQueryScope::Roots {
        relation: DIRECTORY_RELATION.into(),
    });
    assert_titles(
        store,
        &key,
        &roots,
        &[
            "other-parent",
            "person",
            "text",
            "file",
            "folder",
            "structured",
            "index-rank",
        ],
    )
    .await;
    let directory_roots = store.item_children(&key, None, "", 128).await.unwrap();
    assert_eq!(directory_roots.entries.len(), 5);
    assert!(
        !directory_roots
            .entries
            .iter()
            .any(|r| r.item.title == "person")
    );
    assert_eq!(
        store
            .item_children_window(
                &key,
                &ItemChildrenAnchor::Root {
                    item_id: created.created_items["person"].clone()
                },
                2
            )
            .await,
        Err(ItemError::NotFound)
    );
    let root_anchor = &directory_roots.entries[1].item.id;
    let root_window = store
        .item_children_window(
            &key,
            &ItemChildrenAnchor::Root {
                item_id: root_anchor.clone(),
            },
            2,
        )
        .await
        .unwrap();
    assert_eq!(root_window.entries, directory_roots.entries[1..3]);
    store
        .item_mutate(
            &key,
            "delete-child",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(text.clone()),
            }],
        )
        .await
        .unwrap();
    assert!(all_pages(store, &key, &parents).await.is_empty());
}

async fn index_rows(store: &Store, key: &ItemSpaceKey) -> Vec<Vec<SqlValue>> {
    let mut result = Vec::new();
    for (table, columns) in [
        ("weft_item_type", vec!["owner_kind", "owner_id", "type_id"]),
        (
            "weft_item_presence",
            vec!["owner_kind", "owner_id", "property_name"],
        ),
        (
            "weft_item_eav_int",
            vec![
                "owner_kind",
                "owner_id",
                "path_key",
                "path",
                "value_hi",
                "value_int",
            ],
        ),
        (
            "weft_item_eav_real",
            vec!["owner_kind", "owner_id", "path_key", "path", "value_real"],
        ),
        (
            "weft_item_eav_str",
            vec![
                "owner_kind",
                "owner_id",
                "path_key",
                "path",
                "value_key",
                "value_rest",
                "slot",
            ],
        ),
    ] {
        let mut select = Query::select();
        select
            .from(Alias::new(table))
            .and_where(item_support::physical::scope(key));
        for column in &columns {
            select
                .expr_as(
                    item_support::physical::column(table, column),
                    Alias::new(*column),
                )
                .order_by(Alias::new(*column), Order::Asc);
        }
        for row in store.connection().query_all(&select).await.unwrap() {
            let mut values = vec![SqlValue::from(table)];
            values.extend(columns.iter().map(|column| {
                if matches!(
                    *column,
                    "owner_id" | "target_id" | "path_key" | "value_key" | "value_rest"
                ) {
                    SqlValue::from(row.try_get::<Vec<u8>>("", column).unwrap())
                } else if *column == "value_real" {
                    SqlValue::from(row.try_get::<f64>("", column).unwrap())
                } else if matches!(*column, "value_hi" | "value_int" | "slot" | "owner_kind") {
                    SqlValue::from(row.try_get::<i64>("", column).unwrap())
                } else {
                    SqlValue::from(row.try_get::<String>("", column).unwrap())
                }
            }));
            result.push(values);
        }
    }
    result
}

async fn projection_contract(store: &Store) {
    let key = space("projection");
    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("tags"),
                create(
                    "parent",
                    ItemContentKind::Metadata,
                    &[DIRECTORY_TYPE],
                    json!({}),
                ),
                create(
                    "item",
                    ItemContentKind::Metadata,
                    &["test:old"],
                    json!({"tags": ["old", "old"]}),
                ),
                link(
                    "edge",
                    "parent",
                    "item",
                    "test:link",
                    &["test:old"],
                    json!({"tags": ["old"]}),
                ),
            ],
        )
        .await
        .unwrap();
    let item_id = &created.created_items["item"];
    let edge_id = &created.created_edges["edge"];
    let mut original = query(ItemQueryScope::Children {
        parent: created.created_items["parent"].clone(),
        relation: "test:link".into(),
    });
    let original_filter = ItemFilter {
        types: vec!["test:old".into()],
        properties: vec![property(
            &["tags"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("old".into()),
        )],
    };
    *query_filter(&mut original) = original_filter.clone();
    *query_edge_filter(&mut original) = original_filter;
    let original_page = store.item_query(&key, &original, "", 10).await.unwrap();
    assert_eq!(original_page.entries.len(), 1);
    assert_eq!(original_page.entries[0].item.id, *item_id);
    store
        .item_mutate(
            &key,
            "edit",
            None,
            &[
                ItemMutation::RemoveType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "test:old".into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "test:new".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "tags".into(),
                    // Distinct values share the same owner, path, and scalar family.
                    value: Some(json!(["new", "also-new"])),
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: edge_id.clone(),
                    type_id: "test:old".into(),
                },
                ItemMutation::AddEdgeType {
                    edge_id: edge_id.clone(),
                    type_id: "test:new".into(),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge_id.clone(),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "tags".into(),
                        value: ItemPropertyValue::Json(json!(["new"])),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    let mut old = query(ItemQueryScope::All);
    query_filter(&mut old).types.push("test:old".into());
    assert!(all_pages(store, &key, &old).await.is_empty());
    query_filter(&mut old).types.clear();
    query_filter(&mut old).properties.push(property(
        &["tags"],
        ItemPropertyOperator::Eq,
        ItemScalar::String("old".into()),
    ));
    assert!(all_pages(store, &key, &old).await.is_empty());
    let mut current = query(ItemQueryScope::Children {
        parent: created.created_items["parent"].clone(),
        relation: "test:link".into(),
    });
    let filter = ItemFilter {
        types: vec!["test:new".into()],
        properties: vec![property(
            &["tags"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("new".into()),
        )],
    };
    *query_filter(&mut current) = filter.clone();
    *query_edge_filter(&mut current) = filter;
    assert_titles(store, &key, &current, &["item"]).await;
    let mut item_only = current.clone();
    *query_edge_filter(&mut item_only) = ItemFilter::default();
    query_filter(&mut item_only).properties[0].value = ItemScalar::String("also-new".into());
    let mut edge_only = current.clone();
    *query_filter(&mut edge_only) = ItemFilter::default();
    assert_titles(store, &key, &item_only, &["item"]).await;
    store
        .item_mutate(
            &key,
            "remove-item-property",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: "tags".into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    assert_titles(store, &key, &item_only, &[]).await;
    assert_titles(store, &key, &edge_only, &["item"]).await;
    store
        .item_mutate(
            &key,
            "restore-item-remove-edge-property",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "tags".into(),
                    value: Some(json!(["new", "also-new"])),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge_id.clone(),
                    mutations: vec![ItemPropertyMutation::MapDelete {
                        path: vec![],
                        key: "tags".into(),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    assert_titles(store, &key, &item_only, &["item"]).await;
    assert_titles(store, &key, &edge_only, &[]).await;
    assert_titles(store, &key, &current, &[]).await;
    store
        .item_mutate(
            &key,
            "restore-edge-property",
            None,
            &[ItemMutation::EditEdgeProperties {
                edge_id: edge_id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "tags".into(),
                    value: ItemPropertyValue::Json(json!(["new"])),
                }],
            }],
        )
        .await
        .unwrap();
    assert_titles(store, &key, &current, &["item"]).await;
    let before = index_rows(store, &key).await;
    store.item_rebuild(&key).await.unwrap();
    assert_eq!(index_rows(store, &key).await, before);
    assert_titles(store, &key, &current, &["item"]).await;
    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, &key).await;
    assert_eq!(index_rows(&remote, &key).await, before);
    assert_titles(&remote, &key, &current, &["item"]).await;
    remote.close().await.unwrap();
    store
        .item_mutate(
            &key,
            "unlink",
            None,
            &[ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            }],
        )
        .await
        .unwrap();
    assert!(all_pages(store, &key, &current).await.is_empty());
    store
        .item_mutate(
            &key,
            "restore",
            None,
            &[ItemMutation::RestoreEdge {
                edge_id: edge_id.clone(),
            }],
        )
        .await
        .unwrap();
    assert_titles(store, &key, &current, &["item"]).await;
}

async fn dto_only_contract(store: &Store) {
    let key = space("dto-only");
    store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("find"),
                create(
                    "parent",
                    ItemContentKind::Metadata,
                    &[DIRECTORY_TYPE],
                    json!({}),
                ),
                create(
                    "body-owner",
                    ItemContentKind::Structured,
                    &["test:dto"],
                    json!({"find": true}),
                ),
                link(
                    "entry",
                    "parent",
                    "body-owner",
                    DIRECTORY_RELATION,
                    &[],
                    json!({}),
                ),
            ],
        )
        .await
        .unwrap();
    let mut filter = query(ItemQueryScope::All);
    query_filter(&mut filter).types.push("test:dto".into());
    query_filter(&mut filter).properties.push(property(
        &["find"],
        ItemPropertyOperator::Eq,
        ItemScalar::Bool(true),
    ));
    let before = store.item_query(&key, &filter, "", 1).await.unwrap();
    // Invalid arbitrary properties/checkpoint payloads expose accidental broad reads.
    store.item_checkpoint(&key).await.unwrap();
    for (table, column, value) in [
        ("weft_item", "properties", Expr::val("not-json")),
        (
            "weft_item_shard_checkpoint",
            "snapshot",
            Expr::val(vec![0_u8]),
        ),
    ] {
        let update = Query::update()
            .table(Alias::new(table))
            .value(Alias::new(column), value)
            .and_where(item_support::physical::namespace(table, &key))
            .to_owned();
        store.connection().execute(&update).await.unwrap();
    }
    assert_eq!(
        store.item_query(&key, &filter, "", 1).await.unwrap(),
        before
    );
}

fn varied_text(seed: &str, len: usize) -> String {
    let mut value = String::new();
    let mut counter = 0;
    while value.len() < len {
        value.push_str(
            blake3::hash(format!("{seed}-{counter}").as_bytes())
                .to_hex()
                .as_str(),
        );
        counter += 1;
    }
    value.truncate(len);
    value
}

fn nested_property(key: &str, value: Value) -> Value {
    let object = serde_json::Map::from_iter([(key.to_owned(), value)]);
    json!({"data": Value::Object(object)})
}

async fn long_property_contract(store: &Store) {
    let key = space("long-properties");
    // Both the path and the UTF-8 scalar exceed a PostgreSQL B-tree entry's size budget.
    // The data varies throughout so TOAST/index compression cannot hide the old defect.
    let field = format!("{}\0路径🙂", varied_text("path", 6000));
    let other_field = format!("{field}x");
    // The 64-byte search prefix ends inside é, and the full value also contains NUL.
    let common = format!("{}é🙂\0{}", "u".repeat(63), varied_text("scalar", 8000));
    let smaller = format!("{common}a");
    let middle = format!("{common}m");
    let greater = format!("{common}z");
    let array_prefix = format!("{}é🙂\0{}", "u".repeat(63), varied_text("members", 2000));
    let member_a = format!("{array_prefix}a");
    let member_b = format!("{array_prefix}b");
    let member_c = format!("{array_prefix}c");
    let payload = nested_property(&field, json!(middle));
    assert!(serde_json::to_vec(&payload).unwrap().len() <= MAX_ITEM_PROPERTIES_BYTES);
    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("data"),
                create(
                    "parent",
                    ItemContentKind::Metadata,
                    &[DIRECTORY_TYPE],
                    json!({}),
                ),
                create(
                    "smaller",
                    ItemContentKind::Metadata,
                    &["test:long"],
                    nested_property(&field, json!(smaller)),
                ),
                create(
                    "equal",
                    ItemContentKind::Metadata,
                    &["test:long"],
                    payload.clone(),
                ),
                create(
                    "greater",
                    ItemContentKind::Metadata,
                    &["test:long"],
                    nested_property(&field, json!(greater)),
                ),
                create(
                    "other-path",
                    ItemContentKind::Metadata,
                    &["test:long"],
                    nested_property(&other_field, json!(middle)),
                ),
                create(
                    "array",
                    ItemContentKind::Metadata,
                    &["test:multi"],
                    nested_property(&field, json!([member_a, member_b, member_c])),
                ),
                link("matching", "parent", "equal", "test:long", &[], payload),
                link(
                    "prefix-only",
                    "parent",
                    "equal",
                    "test:long",
                    &[],
                    nested_property(&field, json!(greater)),
                ),
            ],
        )
        .await
        .unwrap();
    let mut all = query(ItemQueryScope::All);
    query_filter(&mut all).types.push("test:long".into());
    for (operator, expected) in [
        (ItemPropertyOperator::Eq, vec!["equal"]),
        (ItemPropertyOperator::Lt, vec!["smaller"]),
        (ItemPropertyOperator::Lte, vec!["smaller", "equal"]),
        (ItemPropertyOperator::Gt, vec!["greater"]),
        (ItemPropertyOperator::Gte, vec!["equal", "greater"]),
    ] {
        let mut filtered = all.clone();
        query_filter(&mut filtered).properties.push(property(
            &["data", &field],
            operator,
            ItemScalar::String(middle.clone()),
        ));
        assert_titles(store, &key, &filtered, &expected).await;
    }
    let mut multi = query(ItemQueryScope::All);
    query_filter(&mut multi).types.push("test:multi".into());
    for value in [&member_a, &member_b, &member_c] {
        query_filter(&mut multi).properties.push(property(
            &["data", &field],
            ItemPropertyOperator::Eq,
            ItemScalar::String(value.clone()),
        ));
    }
    assert_titles(store, &key, &multi, &["array"]).await;
    let mut edges = query(ItemQueryScope::Children {
        parent: created.created_items["parent"].clone(),
        relation: "test:long".into(),
    });
    query_edge_filter(&mut edges).properties.push(property(
        &["data", &field],
        ItemPropertyOperator::Eq,
        ItemScalar::String(middle.clone()),
    ));
    let matches = all_pages(store, &key, &edges).await;
    assert_eq!(matches.len(), 1);
    assert_eq!(
        matches[0].edge.as_ref().unwrap().id,
        created.created_edges["matching"]
    );
    let select = Query::select()
        .columns(["value_key", "value_rest"].map(Alias::new))
        .expr_as(
            item_support::physical::column("weft_item_eav_str", "path"),
            Alias::new("path"),
        )
        .expr_as(
            item_support::physical::column("weft_item_eav_str", "path_key"),
            Alias::new("path_key"),
        )
        .from(Alias::new("weft_item_eav_str"))
        .and_where(item_support::physical::scope(&key))
        .to_owned();
    let rows = store.connection().query_all(&select).await.unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        assert!(row.try_get::<String>("", "path").unwrap().len() > 6000);
        assert_eq!(row.try_get::<Vec<u8>>("", "path_key").unwrap().len(), 32);
        let prefix = row.try_get::<Vec<u8>>("", "value_key").unwrap();
        let mut data = prefix.clone();
        data.extend(row.try_get::<Vec<u8>>("", "value_rest").unwrap());
        assert_eq!(prefix.len(), 64);
        assert!(std::str::from_utf8(&prefix).is_err());
        assert_eq!(prefix.as_slice(), &data[..64]);
        assert!(data.len() > 2000);
        assert!(
            [&smaller, &middle, &greater, &member_a, &member_b, &member_c]
                .iter()
                .any(|value| value.as_bytes() == data.as_slice())
        );
    }
    let before = index_rows(store, &key).await;
    store.item_rebuild(&key).await.unwrap();
    assert_eq!(index_rows(store, &key).await, before);
    assert_titles(store, &key, &multi, &["array"]).await;
    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, &key).await;
    assert_eq!(index_rows(&remote, &key).await, before);
    remote.close().await.unwrap();
    store
        .item_mutate(
            &key,
            "replace-long-property",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(created.created_items["equal"].clone()),
                key: "data".into(),
                value: Some(Value::Object(serde_json::Map::from_iter([(
                    field.clone(),
                    json!(greater),
                )]))),
            }],
        )
        .await
        .unwrap();
    query_filter(&mut all).properties.push(property(
        &["data", &field],
        ItemPropertyOperator::Eq,
        ItemScalar::String(middle),
    ));
    assert!(all_pages(store, &key, &all).await.is_empty());
}

async fn query_input_limits(store: &Store) {
    let key = space("query-limits");
    let null = property(&["value"], ItemPropertyOperator::Eq, ItemScalar::Null);
    let mut max = query(ItemQueryScope::Children {
        parent: uuid::Uuid::now_v7().to_string(),
        relation: "test:bounded".into(),
    });
    query_filter(&mut max).properties = vec![null.clone(); 64];
    query_edge_filter(&mut max).properties = vec![null.clone(); 64];
    assert_eq!(
        store.item_query(&key, &max, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "value".into()
        })
    );
    store
        .item_mutate(
            &key,
            "schema",
            None,
            &[
                item_support::indexed_property("value"),
                item_support::indexed_property("key"),
            ],
        )
        .await
        .unwrap();
    // Parsing/executing the maximum admitted conjunction also checks the SQL parameter budget.
    assert!(
        store
            .item_query(&key, &max, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let mut invalid = max.clone();
    query_filter(&mut invalid)
        .types
        .push("test:overflow".into());
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    invalid = query(ItemQueryScope::All);
    query_filter(&mut invalid).properties = vec![null.clone(); 65];
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    query_filter(&mut invalid).properties = vec![ItemPropertyFilter {
        path: vec!["key".into(); 33],
        ..null.clone()
    }];
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    query_filter(&mut invalid).properties[0].path.truncate(32);
    assert!(
        store
            .item_query(&key, &invalid, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    query_filter(&mut invalid).properties[0].path.clear();
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    query_filter(&mut invalid).properties.clear();
    query_filter(&mut invalid).types = vec!["test:duplicate".into(); 129];
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut large = query(ItemQueryScope::All);
    query_filter(&mut large).properties.push(property(
        &["value"],
        ItemPropertyOperator::Eq,
        ItemScalar::String("v".repeat(MAX_ITEM_PROPERTIES_BYTES)),
    ));
    assert!(
        store
            .item_query(&key, &large, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    query_filter(&mut large).properties[0].value =
        ItemScalar::String("v".repeat(MAX_ITEM_COMMAND_BYTES));
    assert_eq!(
        store.item_query(&key, &large, "", 1).await,
        Err(ItemError::InvalidPage)
    );
}

async fn explain_contract(store: &Store) {
    let key = space("explain");
    let mut mutations = vec![create("source", ItemContentKind::Metadata, &[], json!({}))];
    mutations.extend(
        ["rank", "confirmed"]
            .into_iter()
            .map(item_support::indexed_property),
    );
    for (name, rank) in [("first", 1), ("second", 2)] {
        mutations.push(create(
            name,
            ItemContentKind::Metadata,
            &["test:planned"],
            json!({"rank": rank}),
        ));
        mutations.push(link(
            name,
            "source",
            name,
            "test:planned-relation",
            &["test:assertion"],
            json!({"confirmed": true}),
        ));
    }
    let created = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut planned = query(ItemQueryScope::Children {
        parent: created.created_items["source"].clone(),
        relation: "test:planned-relation".into(),
    });
    query_filter(&mut planned).types.push("test:planned".into());
    query_filter(&mut planned).properties.push(property(
        &["rank"],
        ItemPropertyOperator::Gte,
        ItemScalar::Integer(1),
    ));
    query_edge_filter(&mut planned)
        .types
        .push("test:assertion".into());
    query_edge_filter(&mut planned).properties.push(property(
        &["confirmed"],
        ItemPropertyOperator::Eq,
        ItemScalar::Bool(true),
    ));
    let page = store.item_query(&key, &planned, "", 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert!(page.has_more);
    for after in ["", page.through.as_str()] {
        let plan = store
            .item_query_explain(&key, &planned, after, 1)
            .await
            .unwrap();
        assert!(!plan.is_empty());
        assert!(plan.iter().all(|line| !line.is_empty()));
        if store.connection().get_database_backend() == DbBackend::Sqlite {
            assert!(
                plan.iter()
                    .any(|line| line.contains("SEARCH e ") && line.contains("weft_item_children")),
                "{plan:?}"
            );
            assert!(
                !plan.iter().any(|line| line.contains("candidate")),
                "{plan:?}"
            );
        }
    }
    let mut other = planned.clone();
    query_filter(&mut other).types.push("test:other".into());
    for (query, after, limit) in [
        (&planned, "invalid-cursor", 1),
        (&other, page.through.as_str(), 1),
        (&planned, "", 0),
    ] {
        assert_eq!(
            store.item_query(&key, query, after, limit).await,
            Err(ItemError::InvalidPage)
        );
        assert_eq!(
            store.item_query_explain(&key, query, after, limit).await,
            Err(ItemError::InvalidPage)
        );
    }
}

async fn candidate_query_contract(store: &Store) {
    let key = space("candidate-query");
    let mut mutations = vec![create("parent", ItemContentKind::Metadata, &[], json!({}))];
    mutations.extend(
        ["ordinal", "members", "ranks"]
            .into_iter()
            .map(item_support::indexed_property),
    );
    for ordinal in 0..12 {
        let types = if ordinal % 2 == 0 {
            vec!["test:planned", "test:even"]
        } else {
            vec!["test:planned"]
        };
        mutations.push(create(
            &format!("item-{ordinal}"),
            ItemContentKind::Metadata,
            &types,
            json!({
                "ordinal": ordinal,
                "members": ["common", "common", "other"],
                "ranks": [ordinal, ordinal + 100],
            }),
        ));
    }
    mutations.extend([
        link("hidden", "parent", "item-4", "test:root", &[], json!({})),
        link(
            "unrelated",
            "parent",
            "item-6",
            "test:other",
            &[],
            json!({}),
        ),
    ]);
    let created = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut equality = query(ItemQueryScope::All);
    query_filter(&mut equality).types = vec!["test:planned".into(), "test:even".into()];
    query_filter(&mut equality).properties = vec![
        property(
            &["members"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("common".into()),
        ),
        property(
            &["ordinal"],
            ItemPropertyOperator::Gte,
            ItemScalar::Integer(2),
        ),
        property(
            &["ordinal"],
            ItemPropertyOperator::Lt,
            ItemScalar::Integer(10),
        ),
    ];
    let mut unique = equality.clone();
    query_filter(&mut unique).properties = vec![property(
        &["ordinal"],
        ItemPropertyOperator::Eq,
        ItemScalar::Integer(4),
    )];
    let mut typed = equality.clone();
    query_filter(&mut typed).properties.clear();
    let mut range = typed.clone();
    // A broad range and a multivalue field must keep one result per owner and
    // cannot materialize the entire matching population ahead of each page.
    query_filter(&mut range).properties = vec![
        property(
            &["ranks"],
            ItemPropertyOperator::Gte,
            ItemScalar::Integer(0),
        ),
        property(
            &["ranks"],
            ItemPropertyOperator::Lt,
            ItemScalar::Integer(100),
        ),
    ];
    let mut untyped_range = range.clone();
    query_filter(&mut untyped_range).types.clear();
    let mut roots = equality.clone();
    roots.scope = ItemQueryScope::Roots {
        relation: "test:root".into(),
    };
    let mut typed_roots = typed.clone();
    typed_roots.scope = roots.scope.clone();
    // Default Type pages retain the Item UUID stream. Equality and integer
    // range candidates may sort UUIDs after a local-key JOIN only once the
    // same-snapshot admission has proved at most 4096 raw matches. This fixture's
    // entire population fits that bound; the existing bounded_reach and
    // integer_upper contracts retain the 4096/4097 overflow result proofs.
    assert!(created.created_items.len() <= 4096);
    for (query, expected, driver) in [
        (&equality, vec![2, 4, 6, 8], Some("USING PRIMARY KEY")),
        (&unique, vec![4], Some("USING PRIMARY KEY")),
        (&typed, vec![0, 2, 4, 6, 8, 10], None),
        (
            &range,
            vec![0, 2, 4, 6, 8, 10],
            Some("weft_item_eav_date_order"),
        ),
        (&untyped_range, (0..12).collect(), None),
        (&roots, vec![2, 6, 8], Some("USING PRIMARY KEY")),
        (&typed_roots, vec![0, 2, 6, 8, 10], None),
    ] {
        let mut expected: Vec<_> = expected
            .into_iter()
            .map(|ordinal| created.created_items[&format!("item-{ordinal}")].clone())
            .collect();
        expected.sort();
        let actual: Vec<_> = all_pages(store, &key, query)
            .await
            .into_iter()
            .map(|entry| entry.item.id)
            .collect();
        assert_eq!(actual, expected);
        let first = store.item_query(&key, query, "", 1).await.unwrap();
        assert_eq!(first.entries[0].item.id, expected[0]);
        let cursor: Value = serde_json::from_str(&first.through).unwrap();
        assert_eq!(cursor["version"], 6);
        assert_eq!(cursor["id"], expected[0]);
        assert_eq!(cursor["keys"], json!([{"kind": "id"}]));
        // A local-key point lookup hides the residual UUID bound in SQLite's
        // plan text. Prove the public boundary and complete suffix directly;
        // the one-row all_pages check above still verifies every intervening page.
        let rest = store
            .item_query(&key, query, &first.through, 128)
            .await
            .unwrap();
        assert_eq!(
            rest.entries
                .iter()
                .map(|entry| entry.item.id.clone())
                .collect::<Vec<_>>(),
            expected[1..]
        );
        assert!(!rest.has_more);
        let final_cursor: Value = serde_json::from_str(&rest.through).unwrap();
        assert_eq!(final_cursor["version"], 6);
        assert_eq!(final_cursor["id"], expected.last().unwrap().as_str());
        assert_eq!(final_cursor["keys"], json!([{"kind": "id"}]));
        let mut inspected = query.clone();
        let required_types = query_filter(&mut inspected).types.len();
        let bounded_lower = driver.is_some()
            && query_filter(&mut inspected)
                .properties
                .iter()
                .any(|property| {
                    matches!(
                        property.operator,
                        ItemPropertyOperator::Gt | ItemPropertyOperator::Gte
                    ) && matches!(
                        property.value,
                        ItemScalar::Integer(_) | ItemScalar::Unsigned(_)
                    )
                });
        for after in ["", first.through.as_str()] {
            let plan = store
                .item_query_explain(&key, query, after, 1)
                .await
                .unwrap();
            assert!(!plan.is_empty());
            if store.connection().get_database_backend() != DbBackend::Sqlite {
                continue;
            }
            let bounded_range = driver == Some("weft_item_eav_date_order");
            assert!(
                !plan.iter().any(|line| {
                    (line.contains("MATERIALIZE")
                        && !(bounded_range && line == "MATERIALIZE integer_upper_candidates")
                        && !(bounded_lower && line == "MATERIALIZE integer_lower_candidates"))
                        || line.contains("LIST SUBQUERY")
                        || (line.contains("USE TEMP B-TREE")
                            && !(driver.is_some() && line == "USE TEMP B-TREE FOR ORDER BY")
                            && !(bounded_lower && line == "USE TEMP B-TREE FOR DISTINCT"))
                }),
                "{plan:?}"
            );
            if bounded_lower {
                // Property's path/kind slice contains every integer witness;
                // its raw-row cap precedes SQL owner deduplication. The shared
                // lower-range contract proves 4095/4096/4097 and full overflow.
                assert_eq!(
                    plan.iter()
                        .filter(|line| *line == "MATERIALIZE integer_lower_candidates")
                        .count(),
                    1,
                    "{plan:?}"
                );
                assert!(
                    plan.iter()
                        .any(|line| line == "USE TEMP B-TREE FOR DISTINCT"),
                    "{plan:?}"
                );
            }
            if bounded_range {
                // The bounded Time probe precedes the complete Type overflow branch.
                // Its 4097-owner limit and sentinel are covered by the shared range contract.
                assert_eq!(
                    plan.iter()
                        .filter(|line| *line == "MATERIALIZE integer_upper_candidates")
                        .count(),
                    1,
                    "{plan:?}"
                );
                assert!(
                    plan.iter().any(|line| {
                        line.contains("SEARCH range_type ")
                            && line.contains("weft_item_type_lookup")
                            && line.contains("space_id=?")
                            && line.contains("type_id=?")
                            && line.contains("owner_kind=?")
                    }),
                    "{plan:?}"
                );
            }
            let item_position = if let Some(index) = driver {
                let (alias, index) = if bounded_lower {
                    ("range_property", "USING PRIMARY KEY")
                } else {
                    ("candidate", index)
                };
                let driver_position = plan
                    .iter()
                    .position(|line| {
                        line.contains(&format!("SEARCH {alias} ")) && line.contains(index)
                    })
                    .unwrap_or_else(|| panic!("missing candidate index: {plan:?}"));
                for bound in ["space_id=?", "path_id=?"] {
                    assert!(
                        plan[driver_position].contains(bound),
                        "missing {bound}: {plan:?}"
                    );
                }
                if bounded_lower {
                    assert!(
                        plan[driver_position].contains("(value_hi,value_int)>(?,?)"),
                        "{plan:?}"
                    );
                    if !bounded_range {
                        assert!(
                            plan.iter().any(|line| {
                                line.contains("SEARCH range_fallback ")
                                    && line.contains("USING PRIMARY KEY")
                                    && (line.contains("value_int=?")
                                        || line.contains("value_key=?"))
                            }),
                            "complete equality fallback: {plan:?}"
                        );
                    }
                } else if !bounded_range {
                    assert!(
                        plan[driver_position].contains("value_key=?")
                            || (plan[driver_position].contains("value_hi=?")
                                && plan[driver_position].contains("value_int=?")),
                        "{plan:?}"
                    );
                    for bound in ["owner_kind=?"] {
                        assert!(
                            plan[driver_position].contains(bound),
                            "missing {bound}: {plan:?}"
                        );
                    }
                } else {
                    assert!(plan[driver_position].contains("owner_kind=?"), "{plan:?}");
                    assert!(plan[driver_position].contains("time_key<?"), "{plan:?}");
                }
                let item_position = plan
                    .iter()
                    .position(|line| line.contains("SEARCH i USING INTEGER PRIMARY KEY (rowid=?)"))
                    .unwrap_or_else(|| panic!("missing Item local-key point lookup: {plan:?}"));
                assert!(driver_position < item_position, "{plan:?}");
                let sorts: Vec<_> = plan
                    .iter()
                    .enumerate()
                    .filter(|(_, line)| *line == "USE TEMP B-TREE FOR ORDER BY")
                    .map(|(position, _)| position)
                    .collect();
                if bounded_range || bounded_lower {
                    // Keep the existing compound range's ORDER BY allowance;
                    // do not prescribe how SQLite arranges its UNION branches.
                    assert!(
                        !sorts.is_empty(),
                        "bounded range must order UUIDs: {plan:?}"
                    );
                } else {
                    assert_eq!(
                        sorts.len(),
                        1,
                        "one final bounded equality UUID sort: {plan:?}"
                    );
                }
                assert!(
                    sorts.iter().all(|position| item_position < *position),
                    "UUID sorting must follow Item lookup: {plan:?}"
                );
                item_position
            } else {
                assert!(
                    !plan.iter().any(|line| line.contains(" candidate ")),
                    "{plan:?}"
                );
                let item_position = plan
                    .iter()
                    .position(|line| {
                        line.contains("SEARCH i ") && line.contains("weft_item_visible")
                    })
                    .unwrap_or_else(|| panic!("missing Item UUID stream: {plan:?}"));
                for bound in ["space_id=?", "alive=?"] {
                    assert!(
                        plan[item_position].contains(bound),
                        "missing {bound}: {plan:?}"
                    );
                }
                if !after.is_empty() {
                    assert!(
                        plan[item_position].contains("item_id>?"),
                        "UUID continuation: {plan:?}"
                    );
                }
                item_position
            };
            assert!(
                !plan.iter().any(|line| {
                    ["owner_key>?", "owner_key>=?", "owner_key<?", "owner_key<=?"]
                        .iter()
                        .any(|bound| line.contains(bound))
                }),
                "a local key must never define the UUID cursor: {plan:?}"
            );
            let type_probes: Vec<_> = plan
                .iter()
                .enumerate()
                .filter(|(_, line)| line.contains("SEARCH ft "))
                .collect();
            assert!(
                type_probes.len() >= required_types,
                "all Type leaves need owner probes: {plan:?}"
            );
            for (position, line) in type_probes {
                assert!(
                    item_position < position,
                    "Item identity must precede its Type probe: {plan:?}"
                );
                assert!(
                    line.contains(" USING PRIMARY KEY (")
                        && line.contains("space_id=?")
                        && line.contains("owner_kind=?")
                        && line.contains("owner_key=?")
                        && line.contains("type_id=?"),
                    "type probe must bind the complete owner and type: {plan:?}"
                );
            }
            for line in plan.iter().filter(|line| line.contains("SEARCH fp ")) {
                assert!(
                    line.contains("owner_key=?")
                        && (line.contains("owner_kind=?")
                            || (line.contains("weft_item_property_item_owner_path")
                                && line.contains("space_id=?")
                                && line.contains("path_id=?")
                                && line.contains("value_hi=?"))),
                    "{plan:?}"
                );
                assert!(!line.contains("weft_item_property_reference"), "{plan:?}");
            }
        }
    }
}

#[tokio::test]
async fn sqlite_query_explain_shares_filters_and_cursor_validation() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    explain_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_candidate_indexes_preserve_filtered_keyset_pages_and_roots() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    candidate_query_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_scalar_domains_nested_paths_and_pre_limit_filters() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    scalar_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_float_properties_keep_exact_bits_on_read_reopen_and_raw_rebuild() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("float.sqlite").display()
    );
    float_roundtrip_contract(&url).await;
}

#[tokio::test]
async fn sqlite_relation_scopes_edge_filters_cursors_and_directory_windows() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    relation_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_incremental_projection_rebuild_and_remote_import_match() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    projection_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_queries_read_dto_columns_without_properties_or_checkpoints() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    dto_only_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_long_property_strings_and_paths_use_bounded_indexes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    long_property_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_query_input_limits_bound_sql_without_rejecting_legal_scalars() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    query_input_limits(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_metadata_query_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    float_roundtrip_contract(&url).await;
    let store = Store::open(&url).await.unwrap();
    checked_query_contract(&store).await;
    scalar_contract(&store).await;
    relation_contract(&store).await;
    projection_contract(&store).await;
    query_input_limits(&store).await;
    explain_contract(&store).await;
    candidate_query_contract(&store).await;
    dto_only_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_long_property_strings_and_paths_use_bounded_indexes() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    long_property_contract(&store).await;
    store.close().await.unwrap();
}
