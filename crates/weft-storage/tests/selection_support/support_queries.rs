//! Product-support contracts exercise production Store queries on both backends.
use super::*;

fn equal(path: &str, value: &str) -> ItemFilter {
    ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec![path.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(value.into()),
        }],
    }
}
fn digest(value: &str) -> String {
    blake3::hash(value.as_bytes()).to_hex().to_string()
}

pub async fn first_related_and_digest(store: &Store) {
    let key = space("support-related-lookup");
    let long = "é".repeat(3000);
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("role"),
                index("category"),
                create(
                    "work",
                    "work",
                    json!({"category":[long.clone(), format!("{long}x"), "", null]}),
                ),
                create("empty", "work", json!({})),
                create("c1", "creator", json!({})),
                create("c2", "creator", json!({})),
                link("c1a", "work", "c1", "authored", json!({"role":"creator"})),
                link("c1b", "work", "c1", "authored", json!({"role":"creator"})),
                link("c2a", "work", "c2", "authored", json!({"role":"creator"})),
                link("c2b", "work", "c2", "authored", json!({"role":"creator"})),
                link(
                    "uploader",
                    "empty",
                    "c1",
                    "authored",
                    json!({"role":"uploader"}),
                ),
            ],
        )
        .await
        .unwrap();
    let expected = ItemReadVersion::from(&made.state);
    let mut authored = step("authored");
    authored.edge_predicate = equal("role", "creator").into();
    let request = ItemFirstRelatedRequest {
        unit_ids: vec![
            made.created_items["work"].clone(),
            made.created_items["empty"].clone(),
            made.created_items["work"].clone(),
        ],
        steps: vec![authored.clone()],
        expected: expected.clone(),
    };
    let page = store.item_first_related(&key, &request).await.unwrap();
    assert_eq!(page.version, expected);
    assert_eq!(page.entries[0], page.entries[2]);
    assert!(page.entries[1].target.is_none() && page.entries[1].edge_id.is_none());
    let first = if made.created_items["c1"] < made.created_items["c2"] {
        "c1"
    } else {
        "c2"
    };
    assert_eq!(
        page.entries[0].target.as_ref().unwrap().id,
        made.created_items[first]
    );
    let edge = [
        &made.created_edges[&format!("{first}a")],
        &made.created_edges[&format!("{first}b")],
    ]
    .into_iter()
    .min()
    .unwrap();
    assert_eq!(page.entries[0].edge_id.as_ref(), Some(edge));
    let mut exact = request.clone();
    exact.steps[0].target_predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["c2"].clone()],
    };
    assert_eq!(
        store
            .item_first_related(&key, &exact)
            .await
            .unwrap()
            .entries[0]
            .target
            .as_ref()
            .unwrap()
            .id,
        made.created_items["c2"]
    );
    exact.unit_ids = vec![made.created_items["work"].clone(); 128];
    assert_eq!(
        store
            .item_first_related(&key, &exact)
            .await
            .unwrap()
            .entries
            .len(),
        128
    );
    exact.unit_ids.push(made.created_items["work"].clone());
    assert!(matches!(
        store.item_first_related(&key, &exact).await,
        Err(ItemError::InvalidPage)
    ));
    exact.unit_ids = vec![uuid::Uuid::new_v4().to_string()];
    assert!(matches!(
        store.item_first_related(&key, &exact).await,
        Err(ItemError::NotFound)
    ));
    exact.unit_ids.clear();
    assert!(
        store
            .item_first_related(&key, &exact)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let mut lookup = ItemGroupLookupRequest {
        scope: scope("work"),
        selector: property(DateSourceSelector::Unit, "category"),
        value_kind: "string".into(),
        value_hash: digest(&long),
        expected: expected.clone(),
    };
    assert_eq!(
        store
            .item_selection_group_lookup(&key, &lookup)
            .await
            .unwrap(),
        ItemGroupLookupResult {
            entries: vec![scalar(&long)],
            version: expected.clone()
        }
    );
    lookup.value_hash = digest("");
    assert_eq!(
        store
            .item_selection_group_lookup(&key, &lookup)
            .await
            .unwrap()
            .entries,
        [scalar("")]
    );
    lookup.value_kind = "null".into();
    assert_eq!(
        store
            .item_selection_group_lookup(&key, &lookup)
            .await
            .unwrap()
            .entries,
        [ItemGroupKey::Scalar {
            value: ItemScalar::Null
        }]
    );
    lookup.scope.unit_predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["empty"].clone()],
    };
    assert!(
        store
            .item_selection_group_lookup(&key, &lookup)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    lookup.value_hash = "a".repeat(63);
    assert!(matches!(
        store.item_selection_group_lookup(&key, &lookup).await,
        Err(ItemError::InvalidPage)
    ));
    lookup.value_hash = digest("");
    let changed = store
        .item_mutate(
            &key,
            "delete",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(made.created_items[first].clone()),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        store.item_first_related(&key, &request).await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store.item_selection_group_lookup(&key, &lookup).await,
        Err(ItemError::StaleVersion)
    ));
    let mut current = request;
    current.expected = ItemReadVersion::from(&changed.state);
    assert_ne!(
        store
            .item_first_related(&key, &current)
            .await
            .unwrap()
            .entries[0]
            .target
            .as_ref()
            .unwrap()
            .id,
        made.created_items[first]
    );
}

fn dated_source(
    base: ItemSelectionScope,
    start: i64,
    reduce: DateSourceReduce,
) -> ItemSelectionScope {
    let ItemSelection::Query { query } = base.selection else {
        unreachable!()
    };
    let mut dates = step("source");
    // Different predicates still have to share the actual path witness.
    dates.target_predicate = ItemFilter {
        types: vec!["source".into()],
        properties: vec![],
    }
    .into();
    ItemSelectionScope {
        selection: ItemSelection::Dated {
            selection: DateQuery {
                query,
                unit: DateUnitSelector::Identity,
                fields: vec![field(
                    "day",
                    DateSourceSelector::Related {
                        steps: vec![dates],
                        owner: DateSourceOwner::Target,
                    },
                )],
                reduce,
                constraints: vec![],
                group_tz: DateTimeZone::Fixed { seconds: 0 },
                generation: "source-dates".into(),
            },
            filter: DateMemberFilter::CivilRange {
                start_day: start,
                end_day: start + 1,
            },
        },
        groups: base.groups,
        unit_predicate: base.unit_predicate,
        generation: base.generation,
    }
}

pub async fn dynamic_source_dates(store: &Store) {
    let key = space("support-dynamic-dates");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("import_day"),
                index("provider"),
                create("work", "work", json!({})),
                create("missing", "work", json!({})),
                create("none", "work", json!({})),
                create("null", "work", json!({})),
                create(
                    "a10",
                    "source",
                    json!({"provider":"A","day":10,"import_day":1}),
                ),
                create(
                    "a20",
                    "source",
                    json!({"provider":"A","day":20,"import_day":1}),
                ),
                create(
                    "b20",
                    "source",
                    json!({"provider":"B","day":20,"import_day":100}),
                ),
                create("absent", "source", json!({"day":20,"import_day":100})),
                create(
                    "null-source",
                    "source",
                    json!({"provider":null,"day":20,"import_day":100}),
                ),
                link("a10", "work", "a10", "source", json!({})),
                link("a20", "work", "a20", "source", json!({})),
                link("b20", "work", "b20", "source", json!({})),
                link("absent", "missing", "absent", "source", json!({})),
                link("null", "null", "null-source", "source", json!({})),
            ],
        )
        .await
        .unwrap();
    let selector = property(source("source"), "provider");
    let mut work = scope("work");
    work.unit_predicate = ItemPredicate::Ids {
        ids: vec![made.created_items["work"].clone()],
    };
    for (day, reduce, expected) in [
        (10, DateSourceReduce::Earliest, vec![scalar("A")]),
        (20, DateSourceReduce::Earliest, vec![scalar("B")]),
        (20, DateSourceReduce::Latest, vec![scalar("A"), scalar("B")]),
        (
            20,
            DateSourceReduce::AnyInRange,
            vec![scalar("A"), scalar("B")],
        ),
    ] {
        let scope = dated_source(work.clone(), day, reduce);
        assert_eq!(
            group_pages(store, &key, groups(scope.clone(), selector.clone(), 1)).await,
            expected
        );
        let lookup = ItemGroupLookupRequest {
            scope,
            selector: selector.clone(),
            value_kind: "string".into(),
            value_hash: digest("A"),
            expected: ItemReadVersion::from(&made.state),
        };
        let result = store
            .item_selection_group_lookup(&key, &lookup)
            .await
            .unwrap();
        assert_eq!(
            result.entries,
            if expected.contains(&scalar("A")) {
                vec![scalar("A")]
            } else {
                vec![]
            }
        );
    }
    let all = dated_source(scope("work"), 20, DateSourceReduce::Earliest);
    assert_eq!(
        group_pages(store, &key, groups(all.clone(), selector.clone(), 1)).await,
        [
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            scalar("B"),
            ItemGroupKey::Missing
        ]
    );
    let target = ItemGroupSelector::Target {
        steps: vec![step("source")],
    };
    let targets = group_pages(
        store,
        &key,
        groups(
            dated_source(work.clone(), 20, DateSourceReduce::Earliest),
            target,
            1,
        ),
    )
    .await;
    assert_eq!(
        targets
            .into_iter()
            .map(|key| match key {
                ItemGroupKey::Target { id } => id,
                _ => panic!("known sources must not become Missing"),
            })
            .collect::<BTreeSet<_>>(),
        [
            made.created_items["a20"].clone(),
            made.created_items["b20"].clone()
        ]
        .into()
    );
    let mut strict = dated_source(work, 20, DateSourceReduce::Latest);
    let ItemSelection::Dated { selection, .. } = &mut strict.selection else {
        unreachable!()
    };
    selection.constraints.push(DateConstraint {
        field: field("import_day", source("source")),
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::CivilRange {
            start_day: 50,
            end_day: 101,
        },
    });
    assert_eq!(
        group_pages(store, &key, groups(strict, selector.clone(), 1)).await,
        [scalar("B")]
    );
    // A known key failing the date filter cannot manufacture a Missing bucket.
    let rejected = dated_source(scope("work"), 30, DateSourceReduce::Earliest);
    assert!(
        group_pages(store, &key, groups(rejected, selector, 1))
            .await
            .is_empty()
    );
    dynamic_prefix(store).await;
}

async fn dynamic_prefix(store: &Store) {
    let key = space("support-date-prefix");
    store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("provider"),
                index("role"),
                create("work", "work", json!({})),
                create("a", "artifact", json!({"day":10,"provider":"A"})),
                create("b", "artifact", json!({"day":20,"provider":"B"})),
                create("ad", "date-source", json!({"day":10})),
                create("bd", "date-source", json!({"day":20})),
                file("file"),
                link("wa", "work", "a", "artifact", json!({})),
                link("wb", "work", "b", "artifact", json!({})),
                link("ad", "a", "ad", "date", json!({})),
                link("bd", "b", "bd", "date", json!({})),
                link("ab", "a", "file", "blob", json!({"role":"cover"})),
                link("bb", "b", "file", "blob", json!({"role":"primary"})),
            ],
        )
        .await
        .unwrap();
    for (date_steps, selector, expected) in [
        (
            vec![step("artifact")],
            property(
                DateSourceSelector::Related {
                    steps: vec![step("artifact"), step("blob")],
                    owner: DateSourceOwner::Edge,
                },
                "role",
            ),
            scalar("primary"),
        ),
        (
            vec![step("artifact"), step("date")],
            property(source("artifact"), "provider"),
            scalar("B"),
        ),
        (
            vec![step("artifact"), step("date")],
            property(
                DateSourceSelector::Related {
                    steps: vec![step("artifact"), step("blob")],
                    owner: DateSourceOwner::Edge,
                },
                "role",
            ),
            scalar("primary"),
        ),
    ] {
        let mut selected = scope("work");
        let ItemSelection::Query { query } = selected.selection else {
            unreachable!()
        };
        selected.selection = ItemSelection::Dated {
            selection: DateQuery {
                query,
                unit: DateUnitSelector::Identity,
                fields: vec![field(
                    "day",
                    DateSourceSelector::Related {
                        steps: date_steps,
                        owner: DateSourceOwner::Target,
                    },
                )],
                reduce: DateSourceReduce::Earliest,
                constraints: vec![],
                group_tz: DateTimeZone::Fixed { seconds: 0 },
                generation: "prefix-dates".into(),
            },
            filter: DateMemberFilter::CivilRange {
                start_day: 20,
                end_day: 21,
            },
        };
        assert_eq!(
            group_pages(store, &key, groups(selected.clone(), selector, 1)).await,
            [expected]
        );
        let ItemSelection::Dated { selection, .. } = &mut selected.selection else {
            unreachable!()
        };
        let DateSourceSelector::Related { steps, .. } = &mut selection.fields[0].source else {
            unreachable!()
        };
        steps[0].target_predicate = equal("provider", "B").into();
        let mut group_step = step("artifact");
        group_step.target_predicate = equal("provider", "A").into();
        let incompatible = property(
            DateSourceSelector::Related {
                steps: vec![group_step],
                owner: DateSourceOwner::Target,
            },
            "provider",
        );
        assert!(
            group_pages(store, &key, groups(selected, incompatible, 1))
                .await
                .is_empty()
        );
    }
}

pub async fn projected_calendar(store: &Store) {
    let key = space("support-projected-calendar");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("category"),
                create("input", "work", json!({})),
                create("old", "artifact", json!({"day":0,"category":"keep"})),
                create("new", "artifact", json!({"day":730,"category":"keep"})),
                create("drop", "artifact", json!({"day":1461,"category":"drop"})),
                create("unknown", "artifact", json!({"category":"keep"})),
                link("old", "input", "old", "artifact", json!({})),
                link("new", "input", "new", "artifact", json!({})),
                link("drop", "input", "drop", "artifact", json!({})),
                link("unknown", "input", "unknown", "artifact", json!({})),
                link("parallel", "input", "old", "artifact", json!({})),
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
            unit: DateUnitSelector::RelationPath {
                steps: vec![step("artifact")],
            },
            fields: vec![field("day", DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "projected-dates".into(),
        },
        filter: DateMemberFilter::All,
    };
    scope.groups.push(ItemGroupConstraint {
        selector: property(DateSourceSelector::Unit, "category"),
        key: scalar("keep"),
    });
    scope.unit_predicate = ItemPredicate::Ids {
        ids: vec![
            made.created_items["old"].clone(),
            made.created_items["drop"].clone(),
            made.created_items["unknown"].clone(),
        ],
    };
    let mut request = ItemSelectionDateGroupRequest {
        scope: scope.clone(),
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
        expected: ItemReadVersion::from(&made.state),
    };
    let first = store
        .item_selection_date_groups(&key, &request)
        .await
        .unwrap();
    assert_eq!(first.entries, [DateGroupKey::Year { year: 1970 }]);
    assert!(first.has_more);
    assert_eq!(first.version, request.expected);
    request.after = first.through;
    let tail = store
        .item_selection_date_groups(&key, &request)
        .await
        .unwrap();
    assert_eq!(tail.entries, [DateGroupKey::Unknown]);
    assert!(!tail.has_more);
    request.after = tail.through.clone();
    let done = store
        .item_selection_date_groups(&key, &request)
        .await
        .unwrap();
    assert!(done.entries.is_empty() && !done.has_more);
    assert_eq!(done.through, tail.through);
    assert_eq!(
        store
            .item_selection_members(&key, &members(scope.clone(), 128))
            .await
            .unwrap()
            .entries
            .iter()
            .map(|i| i.title.as_str())
            .collect::<Vec<_>>(),
        ["old", "unknown"]
    );
    assert_eq!(
        store
            .item_selection_count(
                &key,
                &ItemSelectionCountRequest {
                    scope,
                    mode: DateCountMode::Exact
                }
            )
            .await
            .unwrap()
            .value,
        2
    );
    request.scope.groups.clear();
    assert!(matches!(
        store.item_selection_date_groups(&key, &request).await,
        Err(ItemError::StaleVersion)
    ));
    request.after.clear();
    request.expected.change_head += 1;
    assert!(matches!(
        store.item_selection_date_groups(&key, &request).await,
        Err(ItemError::StaleVersion)
    ));
}
