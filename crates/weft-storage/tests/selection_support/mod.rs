//! Backend-neutral real Store fixtures, reusable by native and OPFS callers.
mod composite;
mod group_correlation;
mod item_calendar;
mod support_queries;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{Store, items::*, sea_orm::DbBackend};

pub fn space(label: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "selection-contract".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::now_v7()),
    }
}
pub fn create(name: &str, kind: &str, properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}
pub fn index(name: &str) -> ItemMutation {
    create(
        &format!("index-{name}"),
        PROPERTY_SCHEMA_TYPE,
        json!({"definition": ItemPropertyDefinition {
            name: name.into(), value_index: true, value_type: ItemSchemaValueType::Any,
            cardinality: ItemSchemaCardinality::One, ref_types: vec![],
        }}),
    )
}
pub fn file(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::File,
        types: vec!["file".into()],
        title: name.into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: "a".repeat(64),
            size: 1,
            media_type: "image/jpeg".into(),
        }),
    }
}
pub fn link(
    name: &str,
    parent: &str,
    child: &str,
    relation: &str,
    properties: Value,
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
pub fn step(relation: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}
pub fn scope(kind: &str) -> ItemSelectionScope {
    ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![kind.into()],
                    properties: vec![],
                }
                .into(),
                order: vec![],
            },
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "view-1".into(),
    }
}
pub fn property(source: DateSourceSelector, path: &str) -> ItemGroupSelector {
    ItemGroupSelector::Property {
        source,
        path: vec![path.into()],
    }
}
pub fn scalar(value: &str) -> ItemGroupKey {
    ItemGroupKey::Scalar {
        value: ItemScalar::String(value.into()),
    }
}
fn source(relation: &str) -> DateSourceSelector {
    DateSourceSelector::Related {
        steps: vec![step(relation)],
        owner: DateSourceOwner::Target,
    }
}
fn field(path: &str, source: DateSourceSelector) -> DateField {
    DateField {
        name: path.into(),
        source,
        instant_path: None,
        civil_path: Some(vec![path.into()]),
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
pub fn groups(
    scope: ItemSelectionScope,
    selector: ItemGroupSelector,
    limit: u32,
) -> ItemGroupRequest {
    ItemGroupRequest {
        scope,
        selector,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit,
    }
}
pub async fn group_pages(
    store: &Store,
    key: &ItemSpaceKey,
    mut request: ItemGroupRequest,
) -> Vec<ItemGroupKey> {
    let mut entries = vec![];
    for _ in 0..300 {
        let page = store.item_selection_groups(key, &request).await.unwrap();
        assert!(page.entries.len() <= request.limit as usize);
        assert!(page.through.len() <= 4096);
        entries.extend(page.entries);
        request.after = page.through;
        if !page.has_more {
            let done = store.item_selection_groups(key, &request).await.unwrap();
            assert!(done.entries.is_empty());
            assert!(!done.has_more);
            assert_eq!(done.through, request.after);
            return entries;
        }
    }
    panic!("bounded group fixture failed to finish");
}

pub async fn correlated_groups(store: &Store) {
    let key = space("groups");
    // Full keys may exceed the cursor budget and share the indexed prefix.
    let prefix = "a".repeat(5000);
    let made = store.item_mutate(&key, "seed", None, &[
        index("provider"), index("key"), index("category"),
        create("split", "work", json!({"category": [format!("{prefix}1"), format!("{prefix}2"), format!("{prefix}1")]})),
        create("good", "work", json!({"category": "good"})),
        create("none", "work", json!({})), create("null", "work", json!({"category": null})),
        create("a", "source", json!({"provider": "A", "key": "x"})),
        create("b", "source", json!({"provider": "B", "key": "y"})),
        create("c", "source", json!({"provider": "A", "key": "y"})),
        link("split-a", "split", "a", "source", json!({"provider": "A"})), link("split-b", "split", "b", "source", json!({"provider": "B"})),
        link("good-c", "good", "c", "source", json!({"provider": "A"})), link("good-c-parallel", "good", "c", "source", json!({"provider": "A"})),
    ]).await.unwrap();
    let base = scope("work");
    let category = property(DateSourceSelector::Unit, "category");
    let values = group_pages(store, &key, groups(base.clone(), category.clone(), 1)).await;
    assert_eq!(
        values,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            scalar(&format!("{prefix}1")),
            scalar(&format!("{prefix}2")),
            scalar("good"),
            ItemGroupKey::Missing
        ]
    );
    let mut desc = groups(base.clone(), category.clone(), 2);
    desc.direction = ItemSortDirection::Desc;
    assert_eq!(
        group_pages(store, &key, desc).await,
        vec![
            scalar("good"),
            scalar(&format!("{prefix}2")),
            scalar(&format!("{prefix}1")),
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            ItemGroupKey::Missing
        ]
    );
    let mut selected = base.clone();
    selected.groups = vec![
        ItemGroupConstraint {
            selector: property(source("source"), "provider"),
            key: scalar("A"),
        },
        ItemGroupConstraint {
            selector: property(source("source"), "key"),
            key: scalar("y"),
        },
    ];
    let page = store
        .item_selection_members(&key, &members(selected.clone(), 1))
        .await
        .unwrap();
    assert_eq!(
        page.entries
            .iter()
            .map(|i| i.title.as_str())
            .collect::<Vec<_>>(),
        ["good"]
    );
    assert!(!page.has_more);
    assert_eq!(page.version, ItemReadVersion::from(&made.state));
    let mut mixed_owner = selected.clone();
    mixed_owner.groups[0].selector = property(
        DateSourceSelector::Related {
            steps: vec![step("source")],
            owner: DateSourceOwner::Edge,
        },
        "provider",
    );
    assert_eq!(
        store
            .item_selection_members(&key, &members(mixed_owner, 1))
            .await
            .unwrap()
            .entries,
        page.entries
    );
    assert_eq!(
        store
            .item_selection_count(
                &key,
                &ItemSelectionCountRequest {
                    scope: selected.clone(),
                    mode: DateCountMode::Exact
                }
            )
            .await
            .unwrap(),
        DateCount {
            value: 1,
            exact: true
        }
    );
    let mut provider_a = base.clone();
    provider_a.groups.push(selected.groups[0].clone());
    assert_eq!(
        group_pages(
            store,
            &key,
            groups(provider_a.clone(), property(source("source"), "key"), 1)
        )
        .await,
        vec![scalar("x"), scalar("y")]
    );
    provider_a.unit_predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["split"].clone()],
    };
    assert_eq!(
        group_pages(
            store,
            &key,
            groups(provider_a, property(source("source"), "key"), 1)
        )
        .await,
        vec![scalar("x")]
    );
    let target = ItemGroupSelector::Target {
        steps: vec![step("source")],
    };
    let targets = group_pages(store, &key, groups(base.clone(), target.clone(), 1)).await;
    assert_eq!(targets.len(), 4);
    assert_eq!(targets.last(), Some(&ItemGroupKey::Missing));
    let mut exact_target = base.clone();
    exact_target.groups.push(ItemGroupConstraint {
        selector: target,
        key: ItemGroupKey::Target {
            id: made.created_items["c"].clone(),
        },
    });
    assert_eq!(
        store
            .item_selection_members(&key, &members(exact_target, 2))
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    for (group, name) in [
        (ItemGroupKey::Missing, "none"),
        (
            ItemGroupKey::Scalar {
                value: ItemScalar::Null,
            },
            "null",
        ),
    ] {
        let mut scoped = base.clone();
        scoped.groups.push(ItemGroupConstraint {
            selector: category.clone(),
            key: group,
        });
        assert_eq!(
            store
                .item_selection_members(&key, &members(scoped, 2))
                .await
                .unwrap()
                .entries[0]
                .title,
            name
        );
    }
    let explain = ItemSelectionExplainRequest::Groups {
        request: groups(selected, category, 1),
    };
    let plan = store.item_selection_explain(&key, &explain).await.unwrap();
    let typed_accesses: Vec<_> = plan
        .iter()
        .filter(|row| index_access(row) && row.contains("weft_item_eav_"))
        .collect();
    eprintln!("typed scalar group accesses: {typed_accesses:#?}");
    assert!(!typed_accesses.is_empty(), "{plan:#?}");
}

fn index_access(line: &str) -> bool {
    line.starts_with("SEARCH ") || line.contains("Index Scan ") || line.contains("Index Only Scan ")
}

pub async fn assertions_and_paging(store: &Store) {
    let key = space("assertions");
    let mut mutations = vec![
        index("ordinal"),
        index("provider"),
        index("role"),
        index("trusted"),
        create("a", "artifact", json!({"provider": "A"})),
        create("b", "artifact", json!({"provider": "B"})),
        file("file"),
        file("dead-file"),
        link(
            "b-null",
            "b",
            "file",
            "blob",
            json!({"role": "primary", "trusted": true}),
        ),
        link(
            "b-two",
            "b",
            "file",
            "blob",
            json!({"ordinal": 2, "role": "primary", "trusted": true}),
        ),
        link(
            "bad-role",
            "a",
            "file",
            "blob",
            json!({"ordinal": 0, "role": "secondary", "trusted": true}),
        ),
        link(
            "bad-trust",
            "a",
            "file",
            "blob",
            json!({"ordinal": 0, "role": "primary", "trusted": false}),
        ),
        link(
            "dead-binding",
            "a",
            "dead-file",
            "blob",
            json!({"ordinal": 0, "role": "primary", "trusted": true}),
        ),
    ];
    for ordinal in [1, 2, 10] {
        mutations.push(link(
            &format!("binding-{ordinal}"),
            "a",
            "file",
            "blob",
            json!({"ordinal": ordinal, "role": "primary", "trusted": true}),
        ));
    }
    for index in 0..130 {
        let name = format!("work-{index:03}");
        mutations.push(create(&name, "work", json!({})));
        mutations.push(link(
            &format!("link-{index}"),
            &name,
            "a",
            "artifact",
            json!({}),
        ));
    }
    mutations.push(link("parallel", "work-000", "a", "artifact", json!({})));
    mutations.push(link("other-source", "work-000", "b", "artifact", json!({})));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "delete",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(made.created_items["dead-file"].clone()),
            }],
        )
        .await
        .unwrap();
    let base = scope("work");
    let stale = ItemReadVersion::from(&made.state);
    let stale_members = members(base.clone(), 128);
    let stale_groups = groups(base.clone(), property(DateSourceSelector::Unit, "tag"), 128);
    let stale_count = ItemSelectionCountRequest {
        scope: base.clone(),
        mode: DateCountMode::Exact,
    };
    assert!(matches!(
        store
            .item_selection_members_checked(&key, &stale, &stale_members)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_selection_groups_checked(&key, &stale, &stale_groups)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_selection_count_checked(&key, &stale, &stale_count)
            .await,
        Err(ItemError::StaleVersion)
    ));
    let first = store
        .item_selection_members(&key, &members(base.clone(), 128))
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    let second = store
        .item_selection_members(
            &key,
            &ItemSelectionMemberRequest {
                after: first.through.clone(),
                ..members(base.clone(), 128)
            },
        )
        .await
        .unwrap();
    assert_eq!(
        second
            .entries
            .iter()
            .map(|i| i.title.as_str())
            .collect::<Vec<_>>(),
        ["work-128", "work-129"]
    );
    assert!(!second.has_more);

    // Default-order continuation must preserve both Item point lookups and
    // complete pages for live reads.
    let mut expected = (0..130)
        .map(|index| made.created_items[&format!("work-{index:03}")].clone())
        .collect::<Vec<_>>();
    expected.sort();
    {
        let mut request = ItemSelectionMemberRequest {
            order: vec![],
            ..members(base.clone(), 128)
        };
        let mut actual = Vec::new();
        for expected_len in [128, 2] {
            if store.connection().get_database_backend() == DbBackend::Sqlite {
                let plan = store
                    .item_selection_explain(
                        &key,
                        &ItemSelectionExplainRequest::Members {
                            request: request.clone(),
                        },
                    )
                    .await
                    .unwrap();
                let item_accesses = plan
                    .iter()
                    .filter(|line| {
                        let mut words = line.split_whitespace();
                        matches!(words.next(), Some("SCAN" | "SEARCH")) && words.next() == Some("i")
                    })
                    .collect::<Vec<_>>();
                assert!(!item_accesses.is_empty(), "{plan:#?}");
                for line in item_accesses {
                    // Item.local_id is SQLite's INTEGER PRIMARY KEY (rowid).
                    assert!(
                        (line.starts_with("SEARCH i ")
                            && line.contains("space_id=?")
                            && line.contains("item_id=?"))
                            || line.as_str() == "SEARCH i USING INTEGER PRIMARY KEY (rowid=?)",
                        "members require exact Item lookups: {plan:#?}"
                    );
                }
            }
            let page = store.item_selection_members(&key, &request).await.unwrap();
            assert_eq!(page.entries.len(), expected_len);
            assert_eq!(page.has_more, expected_len == 128);
            actual.extend(page.entries.into_iter().map(|entry| entry.id));
            request.after = page.through;
        }
        assert_eq!(actual, expected);
    }

    for (threshold, value, exact) in [
        (0, 1, false),
        (129, 130, false),
        (130, 130, true),
        (131, 130, true),
    ] {
        assert_eq!(
            store
                .item_selection_count(
                    &key,
                    &ItemSelectionCountRequest {
                        scope: base.clone(),
                        mode: DateCountMode::Threshold { threshold }
                    }
                )
                .await
                .unwrap(),
            DateCount { value, exact }
        );
    }
    let mut blob = step("blob");
    blob.edge_predicate = ItemFilter {
        types: vec![],
        properties: vec![
            ItemPropertyFilter {
                path: vec!["role".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String("primary".into()),
            },
            ItemPropertyFilter {
                path: vec!["trusted".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::Bool(true),
            },
        ],
    }
    .into();
    let request = ItemAssertionRequest {
        selection: assertion_selection(store, &key, base.clone(), vec![step("artifact"), blob])
            .await,
        order: vec![
            ItemAssertionOrder::EdgeInteger {
                path: vec!["ordinal".into()],
                direction: ItemSortDirection::Asc,
            },
            ItemAssertionOrder::Title {
                direction: ItemSortDirection::Desc,
            },
        ],
        identity: None,
        after: String::new(),
        limit: 37,
    };
    let mut next = request.clone();
    let mut all = vec![];
    loop {
        let page = store.item_selection_assertions(&key, &next).await.unwrap();
        assert_eq!(page.version, first.version);
        all.extend(page.entries);
        next.after = page.through;
        if !page.has_more {
            break;
        }
        assert!(all.len() < 500);
    }
    assert_eq!(all.len(), 392);
    assert_eq!(
        all.iter()
            .map(|e| (&e.unit_id, &e.edge.id))
            .collect::<BTreeSet<_>>()
            .len(),
        392
    );
    assert!(all.iter().all(|e| e.item.id == made.created_items["file"]));
    let ordinals: Vec<_> = all
        .iter()
        .map(|e| {
            e.edge
                .properties
                .get("ordinal")
                .and_then(Value::as_i64)
                .unwrap_or(i64::MAX)
        })
        .collect();
    assert!(ordinals.windows(2).all(|pair| pair[0] <= pair[1]));
    assert_eq!(
        (ordinals[0], ordinals[130], ordinals[261], ordinals[391]),
        (1, 2, 10, i64::MAX)
    );
    let done = store.item_selection_assertions(&key, &next).await.unwrap();
    assert!(done.entries.is_empty());
    assert_eq!(done.through, next.after);
    let exact = ItemAssertionRequest {
        identity: Some(ItemAssertionIdentity {
            unit_id: all[0].unit_id.clone(),
            edge_id: all[0].edge.id.clone(),
        }),
        ..request.clone()
    };
    assert_eq!(
        store
            .item_selection_assertions(&key, &exact)
            .await
            .unwrap()
            .entries,
        all[..1]
    );
    let explain = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: exact.clone(),
            },
        )
        .await
        .unwrap();
    let adjacency: Vec<_> = explain
        .iter()
        .filter(|line| index_access(line))
        .filter(|line| {
            [
                "weft_item_children",
                "weft_item_parents",
                "weft_item_relation_children",
                "weft_item_edge_natural",
            ]
            .iter()
            .any(|index| line.contains(index))
        })
        .collect();
    eprintln!("exact assertion adjacency and identity accesses: {adjacency:#?}");
    assert!(!adjacency.is_empty(), "{explain:#?}");
    if store.connection().get_database_backend() == DbBackend::Sqlite {
        // The final hydration must look up the admitted UUID pair, rather than
        // scanning the space's Item/Edge product before matching that pair.
        for (alias, identity) in [("i", "item_id=?"), ("e", "edge_id=?")] {
            let lookup = explain
                .iter()
                .rfind(|row| row.starts_with(&format!("SEARCH {alias} ")))
                .expect("assertion hydration uses an indexed lookup");
            assert!(lookup.contains(identity), "{lookup}");
        }
    }
    let mut selected = request.clone();
    selected.selection.scope.groups.push(ItemGroupConstraint {
        selector: property(source("artifact"), "provider"),
        key: scalar("A"),
    });
    selected.selection.scope.unit_predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["work-000"].clone()],
    };
    assert_eq!(
        store
            .item_selection_assertions(&key, &selected)
            .await
            .unwrap()
            .entries
            .len(),
        3
    );
    let mut descending = selected.clone();
    descending.selection.scope.groups.clear();
    descending.order[0] = ItemAssertionOrder::EdgeInteger {
        path: vec!["ordinal".into()],
        direction: ItemSortDirection::Desc,
    };
    descending.limit = 128;
    assert_eq!(
        store
            .item_selection_assertions(&key, &descending)
            .await
            .unwrap()
            .entries
            .iter()
            .map(|e| e.edge.properties.get("ordinal").and_then(Value::as_i64))
            .collect::<Vec<_>>(),
        [Some(10), Some(2), Some(2), Some(1), None]
    );
    assert!(
        !store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Assertions {
                    request: request.clone()
                }
            )
            .await
            .unwrap()
            .is_empty()
    );
    let mut wrong_generation = members(base.clone(), 128);
    wrong_generation.after = first.through.clone();
    wrong_generation.scope.generation = "view-2".into();
    assert!(matches!(
        store.item_selection_members(&key, &wrong_generation).await,
        Err(ItemError::StaleVersion)
    ));
    store
        .item_mutate(
            &key,
            "rename",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(made.created_items["work-000"].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        store
            .item_selection_members(
                &key,
                &ItemSelectionMemberRequest {
                    after: first.through,
                    ..members(base, 128)
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    ));
}

pub async fn dated_selection(store: &Store) {
    let key = space("dated");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("import_day"),
                index("provider"),
                create("old", "work", json!({"day": 0, "provider": "A"})),
                create("new", "work", json!({"day": 730, "provider": "B"})),
                create("missing", "work", json!({"provider": "C"})),
                create("old-source", "artifact", json!({"import_day": 1})),
                create("new-source", "artifact", json!({"import_day": 10})),
                file("file"),
                link(
                    "old-source-link",
                    "old",
                    "old-source",
                    "artifact",
                    json!({}),
                ),
                link(
                    "new-source-link",
                    "new",
                    "new-source",
                    "artifact",
                    json!({}),
                ),
                link("new-file", "new-source", "file", "blob", json!({})),
            ],
        )
        .await
        .unwrap();
    let mut scope = scope("work");
    let ItemSelection::Query { query } = scope.selection else {
        unreachable!()
    };
    scope.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: vec![field("day", DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![DateConstraint {
                field: field("import_day", source("artifact")),
                reduce: DateSourceReduce::Earliest,
                filter: DateMemberFilter::CivilRange {
                    start_day: 5,
                    end_day: 100,
                },
            }],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "dates-1".into(),
        },
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Year { year: 1972 },
        },
    };
    let page = store
        .item_selection_members(&key, &members(scope.clone(), 1))
        .await
        .unwrap();
    assert_eq!(
        page.entries
            .iter()
            .map(|i| i.title.as_str())
            .collect::<Vec<_>>(),
        ["new"]
    );
    assert_eq!(page.version, ItemReadVersion::from(&made.state));
    assert_eq!(
        group_pages(
            store,
            &key,
            groups(
                scope.clone(),
                property(DateSourceSelector::Unit, "provider"),
                1
            )
        )
        .await,
        vec![scalar("B")]
    );
    assert_eq!(
        store
            .item_selection_count(
                &key,
                &ItemSelectionCountRequest {
                    scope: scope.clone(),
                    mode: DateCountMode::Exact
                }
            )
            .await
            .unwrap()
            .value,
        1
    );
    assert_eq!(
        store
            .item_selection_assertions(
                &key,
                &ItemAssertionRequest {
                    selection: assertion_selection(
                        store,
                        &key,
                        scope.clone(),
                        vec![step("artifact"), step("blob")]
                    )
                    .await,
                    order: vec![],
                    identity: None,
                    after: String::new(),
                    limit: 1
                }
            )
            .await
            .unwrap()
            .entries[0]
            .unit_id,
        made.created_items["new"]
    );
    let mut changed = members(scope.clone(), 1);
    changed.after = page.through;
    let ItemSelection::Dated { selection, .. } = &mut changed.scope.selection else {
        unreachable!()
    };
    selection.constraints.clear();
    assert!(matches!(
        store.item_selection_members(&key, &changed).await,
        Err(ItemError::StaleVersion)
    ));
    assert!(
        !store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Count {
                    request: ItemSelectionCountRequest {
                        scope,
                        mode: DateCountMode::Threshold { threshold: 0 }
                    }
                }
            )
            .await
            .unwrap()
            .is_empty()
    );
}

pub async fn undriven_or_member_paging_avoids_temp_sort(store: &Store) {
    let key = space("undriven-or-members");
    let mut mutations = Vec::new();
    for i in 0..12 {
        mutations.push(file(&format!("typed-file-{i:02}")));
    }
    for i in 0..8 {
        mutations.push(create(&format!("art-{i:02}"), "artifact", json!({})));
        mutations.push(ItemMutation::Create {
            temp_id: format!("linked-file-{i:02}"),
            kind: ItemContentKind::File,
            types: vec!["legacy-blob".into()],
            title: format!("linked-file-{i:02}"),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{:064x}", i + 1),
                size: 1,
                media_type: "image/jpeg".into(),
            }),
        });
        mutations.push(link(
            &format!("repr-{i:02}"),
            &format!("art-{i:02}"),
            &format!("linked-file-{i:02}"),
            "representation",
            json!({}),
        ));
    }
    for i in 0..10 {
        mutations.push(create(&format!("noise-{i:02}"), "work", json!({})));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut expected: Vec<String> = (0..12)
        .map(|i| made.created_items[&format!("typed-file-{i:02}")].clone())
        .chain((0..8).map(|i| made.created_items[&format!("linked-file-{i:02}")].clone()))
        .collect();
    expected.sort();

    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Or {
                    predicates: vec![
                        ItemFilter {
                            types: vec!["file".into()],
                            properties: vec![],
                        }
                        .into(),
                        ItemPredicate::Exists {
                            relation: "representation".into(),
                            direction: ItemRelationDirection::Incoming,
                            edge_predicate: ItemEdgePredicate::default(),
                            target_predicate: Box::new(ItemPredicate::default()),
                        },
                    ],
                },
                order: vec![],
            },
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "objects-v1".into(),
    };

    let mut request = ItemSelectionMemberRequest {
        order: vec![],
        ..members(scope, 5)
    };
    let mut actual = Vec::new();
    let mut page_index = 0usize;
    loop {
        if store.connection().get_database_backend() == DbBackend::Sqlite {
            let plan = store
                .item_selection_explain(
                    &key,
                    &ItemSelectionExplainRequest::Members {
                        request: request.clone(),
                    },
                )
                .await
                .unwrap();
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains("USE TEMP B-TREE FOR ORDER BY")),
                "undriven OR member paging page {page_index} must not spill to temp B-tree sort: {plan:#?}"
            );
            let visible_seek = plan.iter().any(|line| {
                line.contains("weft_item_visible")
                    && (page_index == 0 || line.contains("item_id>?"))
            });
            assert!(
                visible_seek,
                "undriven OR member paging page {page_index} must seek weft_item_visible: {plan:#?}"
            );
        }
        let page = store.item_selection_members(&key, &request).await.unwrap();
        actual.extend(page.entries.into_iter().map(|entry| entry.id));
        page_index += 1;
        if !page.has_more {
            break;
        }
        request.after = page.through;
    }
    assert_eq!(actual, expected);
    assert_eq!(page_index, 4);

    // Conversely, a selective `Title OR FileHash` disjunction keeps its
    // `COALESCE` fence so SQLite preserves `MULTI-INDEX OR` seeks on continuation
    // instead of scanning `weft_item_visible`.
    let target_hash = format!("{:064x}", 1);
    let selective_scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Or {
                    predicates: vec![
                        ItemPredicate::Title {
                            value: "typed-file-00".into(),
                            prefix: false,
                        },
                        ItemPredicate::FileHash {
                            value: target_hash,
                            prefix: false,
                        },
                    ],
                },
                order: vec![],
            },
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "selective-or-v1".into(),
    };
    let mut selective_req = ItemSelectionMemberRequest {
        order: vec![],
        ..members(selective_scope, 1)
    };
    let first = store
        .item_selection_members(&key, &selective_req)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more);
    selective_req.after = first.through;
    if store.connection().get_database_backend() == DbBackend::Sqlite {
        let plan = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Members {
                    request: selective_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            !plan.iter().any(|line| line.contains("item_id>?")),
            "Title OR FileHash continuation must keep its COALESCE fence instead of pushing item_id>? into weft_item_visible: {plan:#?}"
        );
    }
    let second = store
        .item_selection_members(&key, &selective_req)
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 1);
    assert!(!second.has_more);
    let mut selective_actual = vec![first.entries[0].id.clone(), second.entries[0].id.clone()];
    selective_actual.sort();
    let mut selective_expected = vec![
        made.created_items["typed-file-00"].clone(),
        made.created_items["linked-file-00"].clone(),
    ];
    selective_expected.sort();
    assert_eq!(selective_actual, selective_expected);
}

// Keep concrete scenario-future construction out of `all`'s poll frame.
// The constructor frame returns before the boxed scenario is polled.
#[inline(never)]
fn boxed_fixture<F: std::future::Future>(make_future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make_future())
}

pub async fn all(store: &Store) {
    boxed_fixture(|| composite::representations(store)).await;
    boxed_fixture(|| composite::occurrences_and_same_source(store)).await;
    boxed_fixture(|| composite::threshold_and_collision(store)).await;
    boxed_fixture(|| group_correlation::shared_prefix(store)).await;
    boxed_fixture(|| group_correlation::positive_missing(store)).await;
    boxed_fixture(|| support_queries::first_related_and_digest(store)).await;
    boxed_fixture(|| support_queries::dynamic_source_dates(store)).await;
    boxed_fixture(|| support_queries::projected_calendar(store)).await;
    boxed_fixture(|| item_calendar::projected_fallback(store)).await;
    boxed_fixture(|| correlated_groups(store)).await;
    boxed_fixture(|| assertions_and_paging(store)).await;
    boxed_fixture(|| dated_selection(store)).await;
    boxed_fixture(|| undriven_or_member_paging_avoids_temp_sort(store)).await;
}

pub async fn assertion_selection(
    store: &Store,
    key: &ItemSpaceKey,
    scope: ItemSelectionScope,
    steps: Vec<DateRelationStep>,
) -> ItemAssertionSelection {
    ItemAssertionSelection {
        scope,
        steps,
        groups: vec![],
        dates: None,
        expected: ItemReadVersion::from(&store.item_state(key).await.unwrap()),
    }
}
