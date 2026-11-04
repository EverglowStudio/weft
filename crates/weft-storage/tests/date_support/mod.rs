//! Backend-neutral real-store contracts; also callable by an OPFS Worker host.
mod unit_date;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{Store, items::*};

pub fn key(label: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "date-query-contract".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::new_v4()),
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
pub fn index(name: &str, value_type: ItemSchemaValueType) -> ItemMutation {
    create(
        &format!("index-{name}"),
        PROPERTY_SCHEMA_TYPE,
        json!({
            SCHEMA_DEFINITION_PROPERTY: serde_json::to_value(ItemPropertyDefinition {
                name: name.into(), value_index: true, value_type,
                cardinality: ItemSchemaCardinality::One, ref_types: vec![],
            }).unwrap()
        }),
    )
}
fn link(name: &str, parent: &str, child: &str, relation: &str, properties: Value) -> ItemMutation {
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
pub fn millis(value: &str) -> i64 {
    value.parse::<jiff::Timestamp>().unwrap().as_millisecond()
}
fn day(value: &str) -> i64 {
    value
        .parse::<jiff::civil::Date>()
        .unwrap()
        .since(jiff::civil::Date::constant(1970, 1, 1))
        .unwrap()
        .get_days()
        .into()
}
fn filter_type(name: &str) -> ItemPredicate {
    ItemFilter {
        types: vec![name.into()],
        properties: vec![],
    }
    .into()
}
fn filter_property(name: &str, value: &str) -> ItemFilter {
    ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec![name.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(value.into()),
        }],
    }
}
pub fn query(kind: &str) -> DateQuery {
    DateQuery {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: filter_type(kind),
            order: vec![],
        },
        unit: DateUnitSelector::Identity,
        fields: vec![DateField {
            name: "import".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["when_ms".into()]),
            civil_path: Some(vec!["when_day".into()]),
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Named {
            name: "Asia/Shanghai".into(),
        },
        generation: "view-v1".into(),
    }
}
pub fn root(selection: DateQuery, limit: u32) -> DateGroupRequest {
    DateGroupRequest {
        selection,
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit,
    }
}
async fn group_pages(
    store: &Store,
    space: &ItemSpaceKey,
    mut request: DateGroupRequest,
) -> Vec<DateGroupKey> {
    let mut values = Vec::new();
    for _ in 0..200 {
        let page = store.item_date_groups(space, &request).await.unwrap();
        assert!(page.entries.len() <= request.limit as usize);
        values.extend(page.entries.clone());
        if !page.has_more {
            request.after = page.through;
            let ended = store.item_date_groups(space, &request).await.unwrap();
            assert!(ended.entries.is_empty());
            assert!(!ended.has_more);
            assert_eq!(ended.through, request.after);
            return values;
        }
        assert_ne!(
            request.after, page.through,
            "sparse pages must make progress"
        );
        request.after = page.through;
    }
    panic!("bounded date fixture did not finish");
}
async fn members(
    store: &Store,
    space: &ItemSpaceKey,
    selection: DateQuery,
    filter: DateMemberFilter,
) -> Vec<DateMember> {
    ordered_members(store, space, selection, filter, vec![], 1).await
}

async fn ordered_members(
    store: &Store,
    space: &ItemSpaceKey,
    selection: DateQuery,
    filter: DateMemberFilter,
    order: Vec<ItemQueryOrder>,
    limit: u32,
) -> Vec<DateMember> {
    let mut request = DateMemberRequest {
        selection,
        filter,
        order,
        after: String::new(),
        limit,
    };
    let mut values = Vec::new();
    loop {
        let page = store.item_date_members(space, &request).await.unwrap();
        values.extend(page.entries);
        if !page.has_more {
            return values;
        }
        assert_ne!(request.after, page.through);
        request.after = page.through;
        assert!(values.len() < 100);
    }
}
fn titles(values: &[DateMember]) -> BTreeSet<&str> {
    values.iter().map(|v| v.item.title.as_str()).collect()
}
fn year(year: i16) -> DateGroupKey {
    DateGroupKey::Year { year }
}

pub async fn family_fallback_and_drill(store: &Store) {
    let space = key("fallback");
    store.item_mutate(&space, "seed", None, &[
        index("when_ms", ItemSchemaValueType::Any), index("when_day", ItemSchemaValueType::Any),
        index("published_ms", ItemSchemaValueType::Any),
        create("instant", "work", json!({"when_ms": millis("2026-02-01T16:00:00Z"), "when_day": day("1900-01-01")})),
        create("civil", "work", json!({"when_day": day("2026-02-01")})),
        create("fallback", "work", json!({"published_ms": millis("2025-12-31T15:59:59Z")})),
        create("unknown", "work", json!({"raw_datetime": "2026-02-01T12:00:00"})),
    ]).await.unwrap();
    let mut selection = query("work");
    selection.fields.push(DateField {
        name: "publication".into(),
        source: DateSourceSelector::Unit,
        instant_path: Some(vec!["published_ms".into()]),
        civil_path: None,
    });
    assert_eq!(
        group_pages(store, &space, root(selection.clone(), 1)).await,
        vec![year(2025), year(2026), DateGroupKey::Unknown]
    );
    let mut descending = root(selection.clone(), 1);
    descending.direction = ItemSortDirection::Desc;
    assert_eq!(
        group_pages(store, &space, descending).await,
        vec![year(2026), year(2025), DateGroupKey::Unknown]
    );
    let months = DateGroupRequest {
        granularity: DateGranularity::Month,
        parent: Some(year(2026)),
        ..root(selection.clone(), 1)
    };
    assert_eq!(
        group_pages(store, &space, months).await,
        vec![DateGroupKey::Month {
            year: 2026,
            month: 2
        }]
    );
    let days = DateGroupRequest {
        granularity: DateGranularity::Day,
        parent: Some(DateGroupKey::Month {
            year: 2026,
            month: 2,
        }),
        ..root(selection.clone(), 1)
    };
    assert_eq!(
        group_pages(store, &space, days).await,
        vec![
            DateGroupKey::Day {
                year: 2026,
                month: 2,
                day: 1
            },
            DateGroupKey::Day {
                year: 2026,
                month: 2,
                day: 2
            }
        ]
    );
    let all = members(store, &space, selection.clone(), DateMemberFilter::All).await;
    assert_eq!(all.len(), 4);
    assert!(all.windows(2).all(|v| v[0].item.id < v[1].item.id));
    let fallback = all.iter().find(|v| v.item.title == "fallback").unwrap();
    assert_eq!(fallback.field_used.as_deref(), Some("publication"));
    assert_eq!(fallback.family, Some(DateFamily::Instant));
    assert_eq!(
        all.iter().find(|v| v.item.title == "civil").unwrap().family,
        Some(DateFamily::Civil)
    );
    let unknown = all.iter().find(|v| v.item.title == "unknown").unwrap();
    assert_eq!((unknown.field_used.as_ref(), unknown.family), (None, None));
    let filter = DateMemberFilter::InstantRange {
        start_ms: millis("2025-01-01T00:00:00Z"),
        end_ms: millis("2027-01-01T00:00:00Z"),
    };
    assert_eq!(
        titles(&members(store, &space, selection.clone(), filter.clone()).await),
        BTreeSet::from(["instant", "fallback"])
    );
    selection.fields.truncate(1);
    assert_eq!(
        titles(&members(store, &space, selection.clone(), filter).await),
        BTreeSet::from(["instant"])
    );
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                selection.clone(),
                DateMemberFilter::CivilRange {
                    start_day: day("2026-02-01"),
                    end_day: day("2026-02-02"),
                }
            )
            .await
        ),
        BTreeSet::from(["civil"])
    );
    let explain = store
        .item_date_explain(
            &space,
            &DateExplainRequest::Groups {
                request: root(selection, 1),
            },
        )
        .await
        .unwrap();
    assert!(explain.iter().any(|line| line == "date extent"));
    assert!(explain.iter().any(|line| line == "date calendar window"));
}

pub async fn source_pairing_and_reduction(store: &Store) {
    let space = key("sources");
    let made = store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                index("when_ms", ItemSchemaValueType::Any),
                index("when_day", ItemSchemaValueType::Any),
                index("provider", ItemSchemaValueType::Any),
                index("scope", ItemSchemaValueType::Any),
                create("w", "work", json!({})),
                create("cross", "work", json!({})),
                create(
                    "a",
                    "source",
                    json!({"provider": "a", "when_ms": millis("2010-01-01T00:00:00Z")}),
                ),
                create(
                    "b",
                    "source",
                    json!({"provider": "b", "when_ms": millis("2011-01-01T00:00:00Z")}),
                ),
                link(
                    "wa",
                    "w",
                    "a",
                    "origin",
                    json!({"scope": "male", "when_ms": millis("2000-01-01T00:00:00Z")}),
                ),
                link(
                    "wb",
                    "w",
                    "b",
                    "origin",
                    json!({"scope": "female", "when_ms": millis("2020-01-01T00:00:00Z")}),
                ),
                link(
                    "ca",
                    "cross",
                    "a",
                    "origin",
                    json!({"scope": "female", "when_ms": millis("1900-01-01T00:00:00Z")}),
                ),
                link(
                    "cb",
                    "cross",
                    "b",
                    "origin",
                    json!({"scope": "male", "when_ms": millis("2026-01-01T00:00:00Z")}),
                ),
            ],
        )
        .await
        .unwrap();
    let step = DateRelationStep {
        relation: "origin".into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    };
    let mut selection = query("work");
    selection.query.predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["w"].clone()],
    };
    selection.fields[0].source = DateSourceSelector::Related {
        steps: vec![step.clone()],
        owner: DateSourceOwner::Edge,
    };
    for (reduce, expected) in [
        (DateSourceReduce::Earliest, vec![year(2000)]),
        (DateSourceReduce::Latest, vec![year(2020)]),
        (DateSourceReduce::AnyInRange, vec![year(2000), year(2020)]),
    ] {
        selection.reduce = reduce;
        assert_eq!(
            group_pages(store, &space, root(selection.clone(), 1)).await,
            expected
        );
    }
    selection.reduce = DateSourceReduce::Earliest;
    assert!(
        members(
            store,
            &space,
            selection.clone(),
            DateMemberFilter::Group { key: year(2020) }
        )
        .await
        .is_empty(),
        "bucket filtering must not precede source reduction"
    );
    let mut b = step.clone();
    b.target_predicate = filter_property("provider", "b").into();
    selection.fields[0].source = DateSourceSelector::Related {
        steps: vec![b],
        owner: DateSourceOwner::Edge,
    };
    assert_eq!(
        group_pages(store, &space, root(selection.clone(), 1)).await,
        vec![year(2020)],
        "source selector must precede earliest reduction"
    );
    selection.query.predicate = filter_type("work");
    let mut paired = step.clone();
    paired.edge_predicate = filter_property("scope", "male").into();
    paired.target_predicate = filter_property("provider", "a").into();
    selection.fields[0].source = DateSourceSelector::Related {
        steps: vec![paired],
        owner: DateSourceOwner::Edge,
    };
    assert!(
        members(
            store,
            &space,
            selection.clone(),
            DateMemberFilter::Group { key: year(2026) }
        )
        .await
        .is_empty()
    );
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                selection.clone(),
                DateMemberFilter::Group {
                    key: DateGroupKey::Unknown
                }
            )
            .await
        ),
        BTreeSet::from(["cross"])
    );
    selection.query.predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["w"].clone()],
    };
    selection.fields[0].source = DateSourceSelector::Related {
        steps: vec![step],
        owner: DateSourceOwner::Target,
    };
    assert_eq!(
        group_pages(store, &space, root(selection, 1)).await,
        vec![year(2010)]
    );
}

pub async fn units_counts_and_stale(store: &Store) {
    let space = key("units");
    let mut mutations = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
        index("unit_ref", ItemSchemaValueType::Ref),
        create("work", "work", json!({"when_day": 0})),
        create("other", "work", json!({"when_day": 1})),
    ];
    for n in 0..6 {
        let name = format!("representation-{n}");
        mutations.push(create(&name, "representation", json!({"when_day": n})));
        mutations.push(link(
            &format!("part-{n}"),
            if n == 5 { "other" } else { "work" },
            &name,
            "contains",
            json!({}),
        ));
    }
    mutations.push(link(
        "parallel",
        "work",
        "representation-0",
        "contains",
        json!({}),
    ));
    let made = store
        .item_mutate(&space, "seed", None, &mutations)
        .await
        .unwrap();
    let mut selection = query("representation");
    let step = DateRelationStep {
        relation: "contains".into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: filter_type("work"),
    };
    selection.unit = DateUnitSelector::RelationPath { steps: vec![step] };
    assert_eq!(
        titles(&members(store, &space, selection.clone(), DateMemberFilter::All).await),
        BTreeSet::from(["work", "other"])
    );
    for (threshold, expected, exact) in [(0, 1, false), (1, 2, false), (2, 2, true), (3, 2, true)] {
        let request = DateCountRequest {
            selection: selection.clone(),
            filter: DateMemberFilter::All,
            mode: DateCountMode::Threshold { threshold },
        };
        assert_eq!(
            store.item_date_count(&space, &request).await.unwrap(),
            DateCount {
                value: expected,
                exact
            }
        );
        assert!(
            !store
                .item_date_explain(&space, &DateExplainRequest::Count { request })
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        store
            .item_date_count(
                &space,
                &DateCountRequest {
                    selection: selection.clone(),
                    filter: DateMemberFilter::All,
                    mode: DateCountMode::Exact
                }
            )
            .await
            .unwrap()
            .value,
        2
    );
    let representations = query("representation");
    assert_eq!(
        store
            .item_date_count(
                &space,
                &DateCountRequest {
                    selection: representations,
                    filter: DateMemberFilter::All,
                    mode: DateCountMode::Exact
                }
            )
            .await
            .unwrap()
            .value,
        6
    );
    let ref_writes: Vec<_> = (0..6)
        .map(|n| ItemMutation::SetProperty {
            item: ItemRef::Id(made.created_items[&format!("representation-{n}")].clone()),
            key: "unit_ref".into(),
            value: Some(json!(
                made.created_items[if n == 5 { "other" } else { "work" }]
            )),
        })
        .collect();
    store
        .item_mutate(&space, "refs", None, &ref_writes)
        .await
        .unwrap();
    let via_path = members(store, &space, selection.clone(), DateMemberFilter::All).await;
    selection.unit = DateUnitSelector::Ref {
        path: vec!["unit_ref".into()],
        target_predicate: filter_type("work"),
    };
    assert_eq!(
        members(store, &space, selection.clone(), DateMemberFilter::All).await,
        via_path
    );
    let request = DateMemberRequest {
        selection: selection.clone(),
        filter: DateMemberFilter::All,
        order: vec![],
        after: String::new(),
        limit: 1,
    };
    let first = store.item_date_members(&space, &request).await.unwrap();
    assert!(first.has_more);
    let mut resumed = DateMemberRequest {
        after: first.through.clone(),
        ..request.clone()
    };
    resumed.selection.generation = "view-v2".into();
    assert!(matches!(
        store.item_date_members(&space, &resumed).await,
        Err(ItemError::StaleVersion)
    ));
    resumed.selection = request.selection.clone();
    resumed.selection.group_tz = DateTimeZone::Fixed { seconds: 0 };
    assert!(matches!(
        store.item_date_members(&space, &resumed).await,
        Err(ItemError::StaleVersion)
    ));
    store
        .item_mutate(
            &space,
            "edit",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(made.created_items["work"].clone()),
                key: "when_day".into(),
                value: Some(json!(2)),
            }],
        )
        .await
        .unwrap();
    resumed.selection = request.selection;
    assert!(matches!(
        store.item_date_members(&space, &resumed).await,
        Err(ItemError::StaleVersion)
    ));
}

pub async fn sparse_windows_and_lookahead(store: &Store) {
    let space = key("sparse");
    store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                index("when_ms", ItemSchemaValueType::Any),
                index("when_day", ItemSchemaValueType::Any),
                create("ancient", "work", json!({"when_day": day("1000-01-01")})),
                create("late", "work", json!({"when_day": day("2000-01-01")})),
                create("later", "work", json!({"when_day": day("2001-01-01")})),
                create("unknown", "work", json!({})),
            ],
        )
        .await
        .unwrap();
    let mut request = root(query("work"), 2);
    let first = store.item_date_groups(&space, &request).await.unwrap();
    assert_eq!(first.entries, vec![year(1000)]);
    assert!(first.has_more);
    request.after = first.through;
    let empty = store.item_date_groups(&space, &request).await.unwrap();
    assert!(empty.entries.is_empty());
    assert!(empty.has_more);
    assert_ne!(empty.through, request.after);
    assert_eq!(
        group_pages(store, &space, root(query("work"), 1)).await,
        vec![year(1000), year(2000), year(2001), DateGroupKey::Unknown]
    );
    let dense = key("dense");
    let mut data = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
    ];
    for year in 2000..2035 {
        data.push(create(
            &format!("w-{year}"),
            "work",
            json!({"when_day": day(&format!("{year}-01-01"))}),
        ));
    }
    store
        .item_mutate(&dense, "seed", None, &data)
        .await
        .unwrap();
    assert_eq!(
        group_pages(store, &dense, root(query("work"), 3)).await,
        (2000..2035).map(year).collect::<Vec<_>>()
    );
}

pub async fn timezone_membership(store: &Store) {
    let space = key("tz");
    store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                index("when_ms", ItemSchemaValueType::Any),
                index("when_day", ItemSchemaValueType::Any),
                create(
                    "first-fold",
                    "fold",
                    json!({"when_ms": millis("2026-11-01T05:30:00Z")}),
                ),
                create(
                    "second-fold",
                    "fold",
                    json!({"when_ms": millis("2026-11-01T06:30:00Z")}),
                ),
                create(
                    "before-spring",
                    "spring",
                    json!({"when_ms": millis("2026-03-08T06:59:59Z")}),
                ),
                create(
                    "after-spring",
                    "spring",
                    json!({"when_ms": millis("2026-03-08T07:00:00Z")}),
                ),
                create(
                    "before-apia",
                    "apia",
                    json!({"when_ms": millis("2011-12-30T09:59:59Z")}),
                ),
                create(
                    "after-apia",
                    "apia",
                    json!({"when_ms": millis("2011-12-30T10:00:00Z")}),
                ),
                create("civil-apia", "apia", json!({"when_day": day("2011-12-30")})),
            ],
        )
        .await
        .unwrap();
    for (kind, month, day) in [("fold", 11, 1), ("spring", 3, 8)] {
        let mut selection = query(kind);
        selection.group_tz = DateTimeZone::Named {
            name: "America/New_York".into(),
        };
        assert_eq!(
            members(
                store,
                &space,
                selection,
                DateMemberFilter::Group {
                    key: DateGroupKey::Day {
                        year: 2026,
                        month,
                        day
                    },
                }
            )
            .await
            .len(),
            2
        );
    }
    let mut selection = query("apia");
    selection.group_tz = DateTimeZone::Named {
        name: "Pacific/Apia".into(),
    };
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                selection.clone(),
                DateMemberFilter::Group {
                    key: DateGroupKey::Day {
                        year: 2011,
                        month: 12,
                        day: 30
                    },
                }
            )
            .await
        ),
        BTreeSet::from(["civil-apia"])
    );
    let request = DateGroupRequest {
        granularity: DateGranularity::Day,
        parent: Some(DateGroupKey::Month {
            year: 2011,
            month: 12,
        }),
        ..root(selection, 1)
    };
    assert_eq!(
        group_pages(store, &space, request).await,
        (29..=31)
            .map(|day| DateGroupKey::Day {
                year: 2011,
                month: 12,
                day
            })
            .collect::<Vec<_>>()
    );
}

pub async fn threshold_boundaries_and_reduction_after_changes(store: &Store) {
    let space = key("threshold");
    let mut seed = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
    ];
    for n in 0..801 {
        seed.push(create(&format!("w-{n}"), "work", json!({"when_day": 0})));
    }
    let made = store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    let mut selection = query("work");
    let group = DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 1970,
            month: 1,
            day: 1,
        },
    };
    for n in [499, 500, 501, 799, 800, 801] {
        selection.query.predicate = ItemPredicate::And {
            predicates: vec![
                filter_type("work"),
                // UUID sets are intentionally not used to sidestep the 128-ID budget.
                // The title is metadata; the typed indexed ordinal selects the set.
                ItemFilter {
                    types: vec![],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["ordinal".into()],
                        operator: ItemPropertyOperator::Lt,
                        value: ItemScalar::Integer(n),
                    }],
                }
                .into(),
            ],
        };
        if n == 499 {
            let mut ordinals = vec![index("ordinal", ItemSchemaValueType::Any)];
            for i in 0..801 {
                ordinals.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items[&format!("w-{i}")].clone()),
                    key: "ordinal".into(),
                    value: Some(json!(i)),
                });
            }
            store
                .item_mutate(&space, "ordinals", None, &ordinals)
                .await
                .unwrap();
        }
        let threshold = if n < 600 { 500 } else { 800 };
        let request = DateCountRequest {
            selection: selection.clone(),
            filter: group.clone(),
            mode: DateCountMode::Threshold { threshold },
        };
        assert_eq!(
            store.item_date_count(&space, &request).await.unwrap(),
            DateCount {
                value: n as u64,
                exact: n <= i64::from(threshold)
            }
        );
    }
    selection = query("work");
    let request = DateCountRequest {
        selection,
        filter: group,
        mode: DateCountMode::Threshold { threshold: 800 },
    };
    assert_eq!(
        store.item_date_count(&space, &request).await.unwrap(),
        DateCount {
            value: 801,
            exact: false
        }
    );
    store
        .item_mutate(
            &space,
            "remove",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(made.created_items["w-800"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_date_count(&space, &request).await.unwrap(),
        DateCount {
            value: 800,
            exact: true
        }
    );
    store.item_rebuild(&space).await.unwrap();
    assert_eq!(
        store.item_date_count(&space, &request).await.unwrap(),
        DateCount {
            value: 800,
            exact: true
        }
    );
}

pub async fn invalid_dates_and_cursor_identity(store: &Store) {
    let space = key("invalid");
    let made = store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                index("when_ms", ItemSchemaValueType::Any),
                index("when_day", ItemSchemaValueType::Any),
                create("invalid", "work", json!({"when_ms": i64::MAX})),
            ],
        )
        .await
        .unwrap();
    let request = root(query("work"), 1);
    assert!(matches!(
        store.item_date_groups(&space, &request).await,
        Err(ItemError::InvalidPage)
    ));
    store
        .item_mutate(
            &space,
            "repair",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(made.created_items["invalid"].clone()),
                key: "when_ms".into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        group_pages(store, &space, request.clone()).await,
        vec![DateGroupKey::Unknown]
    );
    let mut malformed = request.clone();
    malformed.granularity = DateGranularity::Day;
    assert!(matches!(
        store.item_date_groups(&space, &malformed).await,
        Err(ItemError::InvalidPage)
    ));
    malformed = request.clone();
    malformed.selection.group_tz = DateTimeZone::Named {
        name: "local".into(),
    };
    assert!(matches!(
        store.item_date_groups(&space, &malformed).await,
        Err(ItemError::InvalidPage)
    ));
    malformed = request.clone();
    malformed.limit = 0;
    assert!(matches!(
        store.item_date_groups(&space, &malformed).await,
        Err(ItemError::InvalidPage)
    ));
    let page = store.item_date_groups(&space, &request).await.unwrap();
    let mut cursor: Value = serde_json::from_str(&page.through).unwrap();
    cursor["version"] = json!(0);
    malformed = request.clone();
    malformed.after = serde_json::to_string(&cursor).unwrap();
    assert!(matches!(
        store.item_date_groups(&space, &malformed).await,
        Err(ItemError::StaleVersion)
    ));
    // The binding includes the bundled TZif digest. A cursor from any different
    // tzdb identity (including a previous build) cannot resume this selection.
    cursor["version"] = json!(1);
    cursor["binding"] = json!("previous-tzdb-binding");
    malformed.after = serde_json::to_string(&cursor).unwrap();
    assert!(matches!(
        store.item_date_groups(&space, &malformed).await,
        Err(ItemError::StaleVersion)
    ));
}

pub async fn final_unit_order_uses_canonical_multikey_and_shuffle(store: &Store) {
    let space = key("unit-order");
    let mut seed = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
        index("rank", ItemSchemaValueType::Any),
        create("zulu", "work", json!({"when_day": 0, "rank": 2})),
        create("alpha", "work", json!({"when_day": 0, "rank": -1})),
        create("missing", "work", json!({"when_day": 0})),
        create("tie", "work", json!({"when_day": 0, "rank": 2})),
    ];
    for n in 0..12 {
        let source = format!("source-{n}");
        seed.push(create(&source, "representation", json!({"rank": 1000 - n})));
        seed.push(link(
            &format!("part-{n}"),
            ["zulu", "alpha", "missing", "tie"][n as usize % 4],
            &source,
            "contains",
            json!({}),
        ));
    }
    let made = store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    store
        .item_mutate(
            &space,
            "tie-title",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(made.created_items["tie"].clone()),
                title: "zulu".into(),
            }],
        )
        .await
        .unwrap();
    let mut selection = query("representation");
    selection.query.order = vec![ItemQueryOrder::Time {
        path: vec!["unindexed-source-order".into()],
        direction: ItemSortDirection::Desc,
    }];
    selection.unit = DateUnitSelector::RelationPath {
        steps: vec![DateRelationStep {
            relation: "contains".into(),
            direction: ItemRelationDirection::Incoming,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: filter_type("work"),
        }],
    };
    let orders = vec![
        vec![],
        vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        vec![ItemQueryOrder::Time {
            path: vec!["rank".into()],
            direction: ItemSortDirection::Desc,
        }],
        vec![
            ItemQueryOrder::Time {
                path: vec!["rank".into()],
                direction: ItemSortDirection::Asc,
            },
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Desc,
            },
        ],
        vec![ItemQueryOrder::Shuffle { seed: u64::MAX }],
        vec![
            ItemQueryOrder::Time {
                path: vec!["rank".into()],
                direction: ItemSortDirection::Desc,
            },
            ItemQueryOrder::Shuffle { seed: 42 },
        ],
    ];
    for order in orders {
        let actual = ordered_members(
            store,
            &space,
            selection.clone(),
            DateMemberFilter::All,
            order.clone(),
            1,
        )
        .await;
        let larger = ordered_members(
            store,
            &space,
            selection.clone(),
            DateMemberFilter::All,
            order.clone(),
            3,
        )
        .await;
        assert_eq!(actual, larger, "page size must not change final-unit order");
        let canonical = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: filter_type("work"),
            order: order.clone(),
        };
        let expected = store.item_query(&space, &canonical, "", 128).await.unwrap();
        assert_eq!(
            actual.iter().map(|v| &v.item.id).collect::<Vec<_>>(),
            expected
                .entries
                .iter()
                .map(|v| &v.item.id)
                .collect::<Vec<_>>()
        );
        if matches!(order.first(), Some(ItemQueryOrder::Time { .. })) {
            assert_eq!(actual.last().unwrap().item.title, "missing");
        }
        let mut request = DateMemberRequest {
            selection: selection.clone(),
            filter: DateMemberFilter::All,
            order,
            after: String::new(),
            limit: 1,
        };
        let first = store.item_date_members(&space, &request).await.unwrap();
        request.after = first.through;
        request.order = vec![ItemQueryOrder::Shuffle { seed: 987654321 }];
        assert!(matches!(
            store.item_date_members(&space, &request).await,
            Err(ItemError::StaleVersion)
        ));
    }
    let request = DateMemberRequest {
        selection,
        filter: DateMemberFilter::All,
        order: vec![ItemQueryOrder::Time {
            path: vec!["not-indexed".into()],
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit: 1,
    };
    assert!(matches!(
        store.item_date_members(&space, &request).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
}

pub async fn field_sources_and_strict_constraints(store: &Store) {
    let space = key("product-dates");
    // The captured view zone is Shanghai: the preset starts at local midnight.
    let minimum = millis("2026-05-31T16:00:00Z");
    let first_import = DateField {
        name: "first_import".into(),
        source: DateSourceSelector::Related {
            steps: vec![DateRelationStep {
                relation: "file-store:artifact".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: filter_property("scope", "selected").into(),
                target_predicate: ItemPredicate::And {
                    predicates: vec![
                        filter_type("artifact"),
                        filter_property("provider", "wanted").into(),
                    ],
                },
            }],
            owner: DateSourceOwner::Target,
        },
        instant_path: Some(vec!["first_import_ms".into()]),
        civil_path: None,
    };
    let published = DateField {
        name: "published".into(),
        source: DateSourceSelector::Unit,
        instant_path: Some(vec!["published_ms".into()]),
        civil_path: None,
    };
    let filesystem = DateField {
        name: "filesystem".into(),
        instant_path: Some(vec!["filesystem_ms".into()]),
        ..first_import.clone()
    };
    let mut seed = vec![
        index("first_import_ms", ItemSchemaValueType::Any),
        index("published_ms", ItemSchemaValueType::Any),
        index("filesystem_ms", ItemSchemaValueType::Any),
        index("scope", ItemSchemaValueType::Any),
        index("provider", ItemSchemaValueType::Any),
        create(
            "a-qualified",
            "work",
            json!({"published_ms": millis("2030-01-02T00:00:00Z")}),
        ),
        create(
            "b-later",
            "work",
            json!({"published_ms": millis("2029-01-02T00:00:00Z")}),
        ),
        create("c-artifact-only", "work", json!({})),
        create(
            "d-earlier",
            "work",
            json!({"published_ms": millis("2028-01-02T00:00:00Z")}),
        ),
        create("e-filesystem-only", "work", json!({})),
        create(
            "f-published-only",
            "work",
            json!({"published_ms": millis("2050-01-02T00:00:00Z")}),
        ),
        create(
            "g-cross-source",
            "work",
            json!({"published_ms": millis("2060-01-02T00:00:00Z")}),
        ),
        create("h-unknown", "work", json!({})),
    ];
    for (artifact, work, properties, scope) in [
        (
            "a-first",
            "a-qualified",
            json!({"provider": "wanted", "first_import_ms": minimum}),
            "selected",
        ),
        (
            "a-second",
            "a-qualified",
            json!({"provider": "wanted", "first_import_ms": minimum + 86_400_000}),
            "selected",
        ),
        // Neither wrong-source date may make the qualified Work too old.
        (
            "a-wrong-edge",
            "a-qualified",
            json!({"provider": "wanted", "first_import_ms": 0}),
            "other",
        ),
        (
            "a-wrong-target",
            "a-qualified",
            json!({"provider": "other", "first_import_ms": 0}),
            "selected",
        ),
        (
            "b-first",
            "b-later",
            json!({"provider": "wanted", "first_import_ms": minimum + 172_800_000}),
            "selected",
        ),
        (
            "c-first",
            "c-artifact-only",
            json!({"provider": "wanted", "first_import_ms": minimum}),
            "selected",
        ),
        (
            "d-before",
            "d-earlier",
            json!({"provider": "wanted", "first_import_ms": minimum - 1}),
            "selected",
        ),
        (
            "d-after",
            "d-earlier",
            json!({"provider": "wanted", "first_import_ms": minimum + 86_400_000}),
            "selected",
        ),
        (
            "e-fs",
            "e-filesystem-only",
            json!({"provider": "wanted", "filesystem_ms": millis("2027-01-02T00:00:00Z")}),
            "selected",
        ),
        (
            "f-missing",
            "f-published-only",
            json!({"provider": "wanted"}),
            "selected",
        ),
        (
            "g-wrong-edge",
            "g-cross-source",
            json!({"provider": "wanted", "first_import_ms": minimum}),
            "other",
        ),
        (
            "g-wrong-target",
            "g-cross-source",
            json!({"provider": "other", "first_import_ms": minimum}),
            "selected",
        ),
        (
            "h-missing",
            "h-unknown",
            json!({"provider": "wanted"}),
            "selected",
        ),
    ] {
        seed.push(create(artifact, "artifact", properties));
        seed.push(link(
            &format!("edge-{artifact}"),
            work,
            artifact,
            "file-store:artifact",
            json!({"scope": scope}),
        ));
    }
    let made = store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    let mut browse = query("work");
    browse.fields = vec![first_import.clone(), filesystem, published.clone()];
    let chosen = members(store, &space, browse.clone(), DateMemberFilter::All).await;
    for (title, field) in [
        ("a-qualified", Some("first_import")),
        ("b-later", Some("first_import")),
        ("c-artifact-only", Some("first_import")),
        ("d-earlier", Some("first_import")),
        ("e-filesystem-only", Some("filesystem")),
        ("f-published-only", Some("published")),
        ("g-cross-source", Some("published")),
        ("h-unknown", None),
    ] {
        assert_eq!(
            chosen
                .iter()
                .find(|v| v.item.title == title)
                .unwrap()
                .field_used
                .as_deref(),
            field
        );
    }
    assert_eq!(
        group_pages(store, &space, root(browse.clone(), 1)).await,
        vec![
            year(2026),
            year(2027),
            year(2050),
            year(2060),
            DateGroupKey::Unknown
        ]
    );

    // Browse published first; strict import remains an independent condition.
    browse.fields.rotate_right(1);
    let strict = DateConstraint {
        field: first_import,
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::CalendarRange {
            start_day: Some(day("2026-06-01")),
            end_day: None,
        },
    };
    browse.constraints.push(strict.clone());
    assert_eq!(
        group_pages(store, &space, root(browse.clone(), 1)).await,
        vec![year(2026), year(2029), year(2030)],
        "strict earliest must remove old, missing and cross-source units before extent and fallback"
    );
    let selected = members(store, &space, browse.clone(), DateMemberFilter::All).await;
    assert_eq!(
        titles(&selected),
        BTreeSet::from(["a-qualified", "b-later", "c-artifact-only"])
    );
    for value in &selected {
        assert_eq!(
            value.field_used.as_deref(),
            Some(if value.item.title == "c-artifact-only" {
                "first_import"
            } else {
                "published"
            })
        );
    }
    for (mode, expected) in [
        (
            DateCountMode::Exact,
            DateCount {
                value: 3,
                exact: true,
            },
        ),
        (
            DateCountMode::Threshold { threshold: 2 },
            DateCount {
                value: 3,
                exact: false,
            },
        ),
    ] {
        assert_eq!(
            store
                .item_date_count(
                    &space,
                    &DateCountRequest {
                        selection: browse.clone(),
                        filter: DateMemberFilter::All,
                        mode,
                    }
                )
                .await
                .unwrap(),
            expected
        );
    }
    // Independent constraints form AND and cannot borrow browse fallback.
    let mut intersection = browse.clone();
    intersection.constraints.push(DateConstraint {
        field: published,
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::InstantRange {
            start_ms: millis("2029-01-01T00:00:00Z"),
            end_ms: millis("2031-01-01T00:00:00Z"),
        },
    });
    assert_eq!(
        titles(&members(store, &space, intersection, DateMemberFilter::All).await),
        BTreeSet::from(["a-qualified", "b-later"])
    );
    for reduce in [DateSourceReduce::Latest, DateSourceReduce::AnyInRange] {
        let mut alternative = browse.clone();
        alternative.constraints[0].reduce = reduce;
        assert_eq!(
            titles(&members(store, &space, alternative, DateMemberFilter::All).await),
            BTreeSet::from(["a-qualified", "b-later", "c-artifact-only", "d-earlier"])
        );
    }

    // Multiple Artifact matches map to one Work before strict filtering/order.
    let mut mapped = browse.clone();
    mapped.query.predicate = filter_type("artifact");
    mapped.query.order = vec![ItemQueryOrder::Time {
        path: vec!["unindexed-source-order".into()],
        direction: ItemSortDirection::Desc,
    }];
    mapped.unit = DateUnitSelector::RelationPath {
        steps: vec![DateRelationStep {
            relation: "file-store:artifact".into(),
            direction: ItemRelationDirection::Incoming,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: filter_type("work"),
        }],
    };
    for order in [
        vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Desc,
        }],
        vec![ItemQueryOrder::Time {
            path: vec!["published_ms".into()],
            direction: ItemSortDirection::Asc,
        }],
        vec![ItemQueryOrder::Shuffle { seed: 723 }],
    ] {
        let expected = store
            .item_query(
                &space,
                &ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids {
                        ids: ["a-qualified", "b-later", "c-artifact-only"]
                            .map(|name| made.created_items[name].clone())
                            .to_vec(),
                    },
                    order: order.clone(),
                },
                "",
                128,
            )
            .await
            .unwrap();
        let one = ordered_members(
            store,
            &space,
            mapped.clone(),
            DateMemberFilter::All,
            order.clone(),
            1,
        )
        .await;
        let two = ordered_members(
            store,
            &space,
            mapped.clone(),
            DateMemberFilter::All,
            order,
            2,
        )
        .await;
        assert_eq!(one, two);
        assert_eq!(
            one.iter().map(|v| &v.item.id).collect::<Vec<_>>(),
            expected
                .entries
                .iter()
                .map(|v| &v.item.id)
                .collect::<Vec<_>>()
        );
    }

    // The same calendar filter is valid for strict constraints and browse.
    let mut local_day = browse.clone();
    local_day.constraints[0].filter = DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 2026,
            month: 6,
            day: 1,
        },
    };
    assert_eq!(
        titles(&members(store, &space, local_day, DateMemberFilter::All).await),
        BTreeSet::from(["a-qualified", "c-artifact-only"])
    );

    let request = DateMemberRequest {
        selection: browse.clone(),
        filter: DateMemberFilter::All,
        order: vec![],
        after: String::new(),
        limit: 1,
    };
    let page = store.item_date_members(&space, &request).await.unwrap();
    let group_request = root(browse.clone(), 1);
    let group_page = store
        .item_date_groups(&space, &group_request)
        .await
        .unwrap();
    let mut changed = vec![];
    let mut value = browse.clone();
    value.constraints[0].reduce = DateSourceReduce::Latest;
    changed.push(value);
    let mut value = browse.clone();
    value.constraints[0].filter = DateMemberFilter::All;
    changed.push(value);
    let mut value = browse.clone();
    value.constraints[0].field.source = DateSourceSelector::Unit;
    changed.push(value);
    let mut value = browse.clone();
    value.fields[0].source = value.fields[1].source.clone();
    changed.push(value);
    let mut value = browse.clone();
    value.fields.swap(0, 1);
    changed.push(value);
    for selection in changed {
        assert!(matches!(
            store
                .item_date_members(
                    &space,
                    &DateMemberRequest {
                        selection: selection.clone(),
                        after: page.through.clone(),
                        ..request.clone()
                    }
                )
                .await,
            Err(ItemError::StaleVersion)
        ));
        assert!(matches!(
            store
                .item_date_groups(
                    &space,
                    &DateGroupRequest {
                        selection,
                        after: group_page.through.clone(),
                        ..group_request.clone()
                    }
                )
                .await,
            Err(ItemError::StaleVersion)
        ));
    }
    let mut unindexed = browse.clone();
    unindexed.constraints[0].field.instant_path = Some(vec!["not-indexed".into()]);
    assert!(matches!(
        store
            .item_date_count(
                &space,
                &DateCountRequest {
                    selection: unindexed,
                    filter: DateMemberFilter::All,
                    mode: DateCountMode::Exact,
                }
            )
            .await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    let mut unindexed_source = browse;
    let DateSourceSelector::Related { steps, .. } =
        &mut unindexed_source.constraints[0].field.source
    else {
        panic!("related field")
    };
    steps[0].edge_predicate = filter_property("unindexed-source", "wanted").into();
    assert!(matches!(
        store
            .item_date_count(
                &space,
                &DateCountRequest {
                    selection: unindexed_source,
                    filter: DateMemberFilter::All,
                    mode: DateCountMode::Exact,
                }
            )
            .await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
}

pub async fn calendar_ranges_across_families_and_context(store: &Store) {
    let space = key("calendar-range");
    let start = day("2026-06-01");
    let midnight = millis("2026-05-31T16:00:00Z");
    let mut seed = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
        index("published_ms", ItemSchemaValueType::Any),
    ];
    for (title, mut properties) in [
        ("civil-before", json!({"when_day": start - 1})),
        ("civil-start", json!({"when_day": start})),
        ("civil-next", json!({"when_day": start + 1})),
        ("instant-before", json!({"when_ms": midnight - 1})),
        ("instant-start", json!({"when_ms": midnight})),
        (
            "instant-utc",
            json!({"when_ms": millis("2026-06-01T00:00:00Z")}),
        ),
        ("instant-next", json!({"when_ms": midnight + 86_400_000})),
        (
            "both-prefer-instant",
            json!({"when_ms": midnight - 1, "when_day": start + 1}),
        ),
        ("old", json!({"when_day": day("1900-01-01")})),
        ("future", json!({"when_ms": millis("2099-01-01T00:00:00Z")})),
        ("unknown", json!({})),
        ("invalid-instant", json!({"when_ms": i64::MAX})),
        ("invalid-civil", json!({"when_day": i64::MAX})),
    ] {
        properties["published_ms"] = json!(millis("2030-01-01T00:00:00Z"));
        seed.push(create(title, "work", properties));
    }
    store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    let selection = query("work");
    let minimum = DateMemberFilter::CalendarRange {
        start_day: Some(start),
        end_day: None,
    };
    let before = DateMemberFilter::CalendarRange {
        start_day: None,
        end_day: Some(start),
    };
    let on_day = DateMemberFilter::CalendarRange {
        start_day: Some(start),
        end_day: Some(start + 1),
    };
    let admitted = [
        "civil-start",
        "civil-next",
        "instant-start",
        "instant-utc",
        "instant-next",
        "future",
    ];
    assert_eq!(
        titles(&members(store, &space, selection.clone(), minimum.clone()).await),
        BTreeSet::from(admitted)
    );
    assert_eq!(
        titles(&members(store, &space, selection.clone(), before).await),
        BTreeSet::from([
            "civil-before",
            "instant-before",
            "both-prefer-instant",
            "old"
        ])
    );
    assert_eq!(
        titles(&members(store, &space, selection.clone(), on_day.clone()).await),
        BTreeSet::from(["civil-start", "instant-start", "instant-utc"])
    );
    let mut utc = selection.clone();
    utc.group_tz = DateTimeZone::Fixed { seconds: 0 };
    assert_eq!(
        titles(&members(store, &space, utc, on_day.clone()).await),
        BTreeSet::from(["civil-start", "instant-utc", "instant-next"])
    );
    let mut ny = selection.clone();
    ny.group_tz = DateTimeZone::Named {
        name: "America/New_York".into(),
    };
    assert_eq!(
        titles(&members(store, &space, ny, on_day).await),
        BTreeSet::from(["civil-start", "instant-next"])
    );
    // The original family-specific filters remain family-specific.
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                selection.clone(),
                DateMemberFilter::CivilRange {
                    start_day: start,
                    end_day: start + 1,
                }
            )
            .await
        ),
        BTreeSet::from(["civil-start"])
    );
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                selection.clone(),
                DateMemberFilter::InstantRange {
                    start_ms: midnight,
                    end_ms: midnight + 86_400_000,
                }
            )
            .await
        ),
        BTreeSet::from(["instant-start", "instant-utc"])
    );
    let long = DateMemberFilter::CalendarRange {
        start_day: Some(start),
        end_day: Some(day("9999-12-30")),
    };
    assert_eq!(
        members(store, &space, selection.clone(), minimum.clone()).await,
        members(store, &space, selection.clone(), long).await
    );

    let strict_field = selection.fields[0].clone();
    let mut strict = selection.clone();
    strict.constraints = vec![DateConstraint {
        field: strict_field,
        reduce: DateSourceReduce::Earliest,
        filter: minimum.clone(),
    }];
    // Display can use another field; it cannot satisfy the strict requirement.
    strict.fields.insert(
        0,
        DateField {
            name: "published".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["published_ms".into()]),
            civil_path: None,
        },
    );
    let values = members(store, &space, strict.clone(), DateMemberFilter::All).await;
    assert_eq!(titles(&values), BTreeSet::from(admitted));
    assert!(
        values
            .iter()
            .all(|entry| entry.field_used.as_deref() == Some("published"))
    );
    assert_eq!(
        group_pages(store, &space, root(strict.clone(), 1)).await,
        vec![year(2030)]
    );
    for (mode, expected) in [
        (
            DateCountMode::Exact,
            DateCount {
                value: 6,
                exact: true,
            },
        ),
        (
            DateCountMode::Threshold { threshold: 5 },
            DateCount {
                value: 6,
                exact: false,
            },
        ),
    ] {
        assert_eq!(
            store
                .item_date_count(
                    &space,
                    &DateCountRequest {
                        selection: strict.clone(),
                        filter: DateMemberFilter::All,
                        mode
                    }
                )
                .await
                .unwrap(),
            expected
        );
    }
    let request = DateMemberRequest {
        selection: selection.clone(),
        filter: minimum.clone(),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit: 1,
    };
    let page = store.item_date_members(&space, &request).await.unwrap();
    for changed in [
        DateMemberRequest {
            after: page.through.clone(),
            filter: DateMemberFilter::CalendarRange {
                start_day: Some(start + 1),
                end_day: None,
            },
            ..request.clone()
        },
        DateMemberRequest {
            after: page.through.clone(),
            selection: DateQuery {
                group_tz: DateTimeZone::Fixed { seconds: 0 },
                ..selection.clone()
            },
            ..request.clone()
        },
    ] {
        assert!(matches!(
            store.item_date_members(&space, &changed).await,
            Err(ItemError::StaleVersion)
        ));
    }
    let mut grouped = root(strict, 1);
    let page = store.item_date_groups(&space, &grouped).await.unwrap();
    grouped.after = page.through;
    grouped.selection.constraints[0].filter = DateMemberFilter::CalendarRange {
        start_day: Some(start + 1),
        end_day: None,
    };
    assert!(matches!(
        store.item_date_groups(&space, &grouped).await,
        Err(ItemError::StaleVersion)
    ));
    for invalid in [
        DateMemberFilter::CalendarRange {
            start_day: None,
            end_day: None,
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(start),
            end_day: Some(start),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(start + 1),
            end_day: Some(start),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(i64::MIN),
            end_day: None,
        },
    ] {
        assert!(matches!(
            store
                .item_date_members(
                    &space,
                    &DateMemberRequest {
                        filter: invalid,
                        ..request.clone()
                    }
                )
                .await,
            Err(ItemError::InvalidPage)
        ));
    }
}

pub async fn calendar_ranges_across_transition_boundaries(store: &Store) {
    let space = key("calendar-transitions");
    let mut seed = vec![
        index("when_ms", ItemSchemaValueType::Any),
        index("when_day", ItemSchemaValueType::Any),
    ];
    for (title, kind, instant) in [
        ("spring-before", "spring", "2026-03-08T04:59:59.999Z"),
        ("spring-start", "spring", "2026-03-08T05:00:00Z"),
        ("spring-gap", "spring", "2026-03-08T07:00:00Z"),
        ("spring-end", "spring", "2026-03-09T04:00:00Z"),
        ("fall-first", "fall", "2026-11-01T05:30:00Z"),
        ("fall-second", "fall", "2026-11-01T06:30:00Z"),
        ("fall-end", "fall", "2026-11-02T05:00:00Z"),
        ("apia-before", "apia", "2011-12-30T09:59:59.999Z"),
        ("apia-after", "apia", "2011-12-30T10:00:00Z"),
        ("rollback-first", "rollback", "1988-10-30T01:30:00Z"),
        ("rollback-previous-day", "rollback", "1988-10-30T01:31:00Z"),
        ("rollback-second", "rollback", "1988-10-30T03:30:00Z"),
    ] {
        seed.push(create(title, kind, json!({"when_ms": millis(instant)})));
    }
    seed.push(create(
        "apia-civil",
        "apia",
        json!({"when_day": day("2011-12-30")}),
    ));
    store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    for (kind, date, expected) in [
        (
            "spring",
            "2026-03-08",
            BTreeSet::from(["spring-start", "spring-gap"]),
        ),
        (
            "fall",
            "2026-11-01",
            BTreeSet::from(["fall-first", "fall-second"]),
        ),
    ] {
        let mut selection = query(kind);
        selection.group_tz = DateTimeZone::Named {
            name: "America/New_York".into(),
        };
        assert_eq!(
            titles(
                &members(
                    store,
                    &space,
                    selection,
                    DateMemberFilter::CalendarRange {
                        start_day: Some(day(date)),
                        end_day: Some(day(date) + 1),
                    }
                )
                .await
            ),
            expected
        );
    }
    let mut apia = query("apia");
    apia.group_tz = DateTimeZone::Named {
        name: "Pacific/Apia".into(),
    };
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                apia.clone(),
                DateMemberFilter::CalendarRange {
                    start_day: Some(day("2011-12-30")),
                    end_day: Some(day("2011-12-31")),
                }
            )
            .await
        ),
        BTreeSet::from(["apia-civil"])
    );
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                apia,
                DateMemberFilter::CalendarRange {
                    start_day: Some(day("2011-12-30")),
                    end_day: None,
                }
            )
            .await
        ),
        BTreeSet::from(["apia-civil", "apia-after"])
    );
    let mut rollback = query("rollback");
    rollback.group_tz = DateTimeZone::Named {
        name: "America/St_Johns".into(),
    };
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                rollback.clone(),
                DateMemberFilter::CalendarRange {
                    start_day: Some(day("1988-10-30")),
                    end_day: None,
                }
            )
            .await
        ),
        BTreeSet::from(["rollback-first", "rollback-second"])
    );
    assert_eq!(
        titles(
            &members(
                store,
                &space,
                rollback,
                DateMemberFilter::CalendarRange {
                    start_day: None,
                    end_day: Some(day("1988-10-30")),
                }
            )
            .await
        ),
        BTreeSet::from(["rollback-previous-day"])
    );
}

pub async fn all(store: &Store) {
    unit_date::all(store).await;
    family_fallback_and_drill(store).await;
    source_pairing_and_reduction(store).await;
    units_counts_and_stale(store).await;
    sparse_windows_and_lookahead(store).await;
    timezone_membership(store).await;
    threshold_boundaries_and_reduction_after_changes(store).await;
    invalid_dates_and_cursor_identity(store).await;
    final_unit_order_uses_canonical_multikey_and_shuffle(store).await;
    field_sources_and_strict_constraints(store).await;
    calendar_ranges_across_families_and_context(store).await;
    calendar_ranges_across_transition_boundaries(store).await;
}
