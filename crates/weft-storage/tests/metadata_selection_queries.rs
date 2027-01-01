//! Native backends run the same bounded production-selection fixtures.
#![cfg(not(target_arch = "wasm32"))]

#[path = "item_support/physical.rs"]
mod physical;
mod selection_support;
use weft_storage::{Store, items::*};

#[tokio::test]
async fn sqlite_selected_groups_members_counts_and_assertions() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    selection_support::all(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_selected_groups_members_counts_and_assertions() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    selection_support::all(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_selection_reopen_admission_and_raw_limits() {
    use selection_support::*;
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("selection.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    let key = space("reopen");
    let request = groups(
        scope("work"),
        property(DateSourceSelector::Unit, "category"),
        1,
    );
    assert!(matches!(
        store.item_selection_groups(&key, &request).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("category"),
                create("a", "work", serde_json::json!({"category": "A"})),
                create("b", "work", serde_json::json!({"category": "B"})),
            ],
        )
        .await
        .unwrap();
    let first = store.item_selection_groups(&key, &request).await.unwrap();
    let resume = ItemGroupRequest {
        after: first.through,
        ..request.clone()
    };
    let before = store.item_selection_groups(&key, &resume).await.unwrap();
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(
        store.item_selection_groups(&key, &resume).await.unwrap(),
        before
    );
    for limit in [0, 129] {
        assert!(matches!(
            store
                .item_selection_groups(
                    &key,
                    &ItemGroupRequest {
                        limit,
                        ..request.clone()
                    }
                )
                .await,
            Err(ItemError::InvalidPage)
        ));
    }
    let mut excessive = request.clone();
    excessive.scope.groups = vec![
        ItemGroupConstraint {
            selector: request.selector.clone(),
            key: scalar("A")
        };
        9
    ];
    assert!(matches!(
        store.item_selection_groups(&key, &excessive).await,
        Err(ItemError::InvalidPage)
    ));
    let mut repeated = members(scope("work"), 1);
    repeated.scope.unit_predicate = ItemPredicate::Ids {
        ids: vec![uuid::Uuid::now_v7().to_string(); 129],
    };
    assert!(matches!(
        store.item_selection_members(&key, &repeated).await,
        Err(ItemError::InvalidPage)
    ));
    let mut too_deep = ItemPredicate::default();
    for _ in 0..9 {
        too_deep = ItemPredicate::Not {
            predicate: Box::new(too_deep),
        };
    }
    repeated.scope.unit_predicate = too_deep;
    assert!(matches!(
        store.item_selection_members(&key, &repeated).await,
        Err(ItemError::InvalidPage)
    ));
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_related_string_groups_bound_only_proven_prefixes() {
    use selection_support::*;
    use serde_json::json;
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space("ordered-target");
    let mut data = vec![
        create(
            "index-path",
            PROPERTY_SCHEMA_TYPE,
            json!({"definition": ItemPropertyDefinition {
                name: "path".into(), value_index: true, value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One, ref_types: vec![],
            }}),
        ),
        create("eligible", "work", json!({})),
        create("other", "other", json!({})),
        create("missing", "work", json!({})),
    ];
    // Two values share the first 64 bytes (inside a UTF-8 character).
    let first = format!("{}花", "b".repeat(63));
    let second = format!("{}草", "b".repeat(63));
    for (i, value) in ["", "aa", "ab", "ac", &second, &first, &first, "c", "d", "z"]
        .iter()
        .enumerate()
    {
        let id = format!("t{i}");
        data.push(create(&id, "target", json!({"path": value})));
        let unit = if (1..=3).contains(&i) {
            "other"
        } else {
            "eligible"
        };
        data.push(link(&format!("link{i}"), unit, &id, "located", json!({})));
    }
    store.item_mutate(&key, "seed", None, &data).await.unwrap();
    let mut hop = step("located");
    hop.target_predicate = ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec!["path".into()],
            operator: ItemPropertyOperator::Gt,
            value: ItemScalar::String(String::new()),
        }],
    }
    .into();
    let selector = property(
        DateSourceSelector::Related {
            steps: vec![hop],
            owner: DateSourceOwner::Target,
        },
        "path",
    );
    let mut req = groups(scope("work"), selector, 1);
    let explain = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Groups {
                request: req.clone(),
            },
        )
        .await
        .unwrap();
    // The range walk finds prefixes. The second index seek reads just
    // those prefixes, including every suffix sharing the boundary.
    for access in ["value_key>?", "value_key=?"] {
        assert!(
            explain
                .iter()
                .any(|line| line.contains("SEARCH dt ") && line.contains(access)),
            "{explain:?}"
        );
    }
    assert!(
        explain
            .iter()
            .all(|line| !line.contains("MATERIALIZE selection_units")),
        "{explain:?}"
    );
    let mut expected = vec![
        scalar(&first),
        scalar(&second),
        scalar("c"),
        scalar("d"),
        scalar("z"),
    ];
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        req.direction = direction;
        for limit in [1, 2, 4, 5, 8] {
            req.limit = limit;
            let mut keys = expected.clone();
            keys.push(ItemGroupKey::Missing);
            assert_eq!(group_pages(&store, &key, req.clone()).await, keys);
        }
        expected.reverse();
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_unit_property_groups_and_members_seek_by_owner_and_value() {
    use selection_support::*;
    use serde_json::json;
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space("unit-property");
    store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("category"),
                create("a", "work", json!({"category": ["A", "B", "A"]})),
                create("b", "work", json!({"category": "A"})),
                create("empty", "work", json!({})),
                create("excluded", "work", json!({"category": ["A", "D"]})),
                create("other", "other", json!({"category": ["A", "C"]})),
            ],
        )
        .await
        .unwrap();
    let selector = property(DateSourceSelector::Unit, "category");
    let mut base = scope("work");
    base.unit_predicate = ItemPredicate::Not {
        predicate: Box::new(ItemPredicate::Title {
            value: "excluded".into(),
            prefix: false,
        }),
    };
    let request = groups(base.clone(), selector.clone(), 1);
    let grouped = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Groups {
                request: request.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        group_pages(&store, &key, request).await,
        [scalar("A"), scalar("B"), ItemGroupKey::Missing]
    );

    let mut request = members(base, 1);
    request.scope.groups.push(ItemGroupConstraint {
        selector,
        key: scalar("A"),
    });
    let selected = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Members {
                request: request.clone(),
            },
        )
        .await
        .unwrap();
    for (title, more) in [("a", true), ("b", false)] {
        let page = store.item_selection_members(&key, &request).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].title, title);
        assert_eq!(page.has_more, more);
        request.after = page.through;
    }
    assert!(
        grouped
            .iter()
            .all(|s| !s.contains("MATERIALIZE gp") && !s.contains("w_start")),
        "{grouped:#?}"
    );
    assert_eq!(
        grouped
            .iter()
            .filter(|s| s.contains("SEARCH v ") && s.contains("owner_key=?"))
            .count(),
        3,
        "{grouped:#?}"
    );
    assert!(
        selected
            .iter()
            .any(|s| s.contains("SEARCH group_prop ") && s.contains("value_key=?")),
        "{selected:#?}"
    );
    store.close().await.unwrap();
}
