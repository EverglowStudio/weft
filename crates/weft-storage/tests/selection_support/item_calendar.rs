//! Item calendars retain final membership without nesting the date pipeline.
use super::*;

fn dual_field(name: &str, source: DateSourceSelector) -> DateField {
    DateField {
        name: name.into(),
        source,
        instant_path: Some(vec![format!("{name}_ms")]),
        civil_path: Some(vec![format!("{name}_day")]),
    }
}

fn day(day: u8) -> DateGroupKey {
    DateGroupKey::Day {
        year: 1970,
        month: 1,
        day,
    }
}

async fn calendar(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    mut request: ItemSelectionDateGroupRequest,
) -> Vec<DateGroupKey> {
    let mut entries = Vec::new();
    for _ in 0..32 {
        let page = if matches!(point, ItemReadPoint::Current) {
            store.item_selection_date_groups(key, &request).await
        } else {
            store
                .item_selection_date_groups_at(key, point, &request)
                .await
        }
        .unwrap();
        assert_eq!(page.version, request.expected);
        assert!(page.entries.len() <= request.limit as usize);
        assert!(page.through.len() <= 4096);
        entries.extend(page.entries);
        request.after = page.through;
        if !page.has_more {
            let done = store
                .item_selection_date_groups_at(key, point, &request)
                .await
                .unwrap();
            assert!(done.entries.is_empty() && !done.has_more);
            assert_eq!(done.through, request.after);
            return entries;
        }
    }
    panic!("bounded Item calendar fixture failed to finish");
}

async fn membership(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    scope: &ItemSelectionScope,
    expected: &[&str],
) {
    let mut request = members(scope.clone(), 1);
    let mut titles = Vec::new();
    for _ in 0..16 {
        let page = store
            .item_selection_members_at(key, point, &request)
            .await
            .unwrap();
        assert!(page.entries.len() <= 1);
        titles.extend(page.entries.into_iter().map(|item| item.title));
        request.after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(titles, expected);
    for mode in [
        DateCountMode::Exact,
        DateCountMode::Threshold { threshold: 1 },
    ] {
        let count = store
            .item_selection_count_at(
                key,
                point,
                &ItemSelectionCountRequest {
                    scope: scope.clone(),
                    mode,
                },
            )
            .await
            .unwrap();
        let value = match mode {
            DateCountMode::Exact => expected.len(),
            DateCountMode::Threshold { .. } => std::cmp::min(expected.len(), 2),
        };
        assert_eq!(count.value, value as u64);
        assert_eq!(
            count.exact,
            mode == DateCountMode::Exact || expected.len() <= 1
        );
    }
}

// The admitted years fit in one calendar window. An excluded distant endpoint
// must not start a sparse scan; an excluded year within the window must not fill a page.
async fn assert_year_pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    mut request: ItemSelectionDateGroupRequest,
    mut expected: &[DateGroupKey],
) {
    loop {
        let (groups, rest) = expected.split_at(expected.len().min(request.limit as usize));
        let page = store
            .item_selection_date_groups_at(key, point, &request)
            .await
            .unwrap();
        assert_eq!(page.version, request.expected);
        assert_eq!(page.entries.as_slice(), groups);
        assert_eq!(page.has_more, !rest.is_empty());
        assert_ne!(page.through, request.after);
        request.after = page.through;
        if rest.is_empty() {
            break;
        }
        expected = rest;
    }
    let done = store
        .item_selection_date_groups_at(key, point, &request)
        .await
        .unwrap();
    assert!(done.entries.is_empty() && !done.has_more);
    assert_eq!(done.through, request.after);
}

async fn identity_root_admission_and_paging(store: &Store) {
    let key = space("identity-calendar-root");
    let mut seed = vec![
        index("imported_day"),
        index("published_day"),
        index("shelf"),
        create("library", "library", json!({})),
        create("old", "work", json!({"shelf":"featured"})),
        create("source", "artifact", json!({"imported_day":0})),
        link("old-source", "old", "source", "artifact", json!({})),
        create("new", "work", json!({"published_day":1096})),
        // A Work outside the library has the minimum; a non-Work inside has the maximum.
        create(
            "outside",
            "work",
            json!({"published_day":-100_000,"shelf":"featured"}),
        ),
        create(
            "non-work",
            "note",
            json!({"published_day":100_000,"shelf":"featured"}),
        ),
        // The same two exclusions also fall between the admitted endpoints.
        create("outside-gap", "work", json!({"published_day":365})),
        create("non-work-gap", "note", json!({"published_day":730})),
        create("outside-undated", "work", json!({"shelf":"featured"})),
        create("pending", "note", json!({})),
    ];
    for child in ["old", "new", "non-work", "non-work-gap", "pending"] {
        seed.push(link(
            &format!("member-{child}"),
            "library",
            child,
            "member",
            json!({}),
        ));
    }
    let made = store.item_mutate(&key, "seed", None, &seed).await.unwrap();
    let mut selected = scope("work");
    let ItemSelection::Query { mut query } = selected.selection else {
        unreachable!()
    };
    let library = made.created_items["library"].clone();
    let work = query.predicate.clone();
    // Keep the top-level All scope; library membership and Work type are both
    // input predicates on the selected Work, even when the date belongs to its source.
    query.predicate = ItemPredicate::And {
        predicates: vec![
            query.predicate,
            ItemPredicate::Scope {
                scope: ItemQueryScope::Children {
                    parent: library.clone(),
                    relation: "member".into(),
                },
            },
        ],
    };
    selected.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: vec![
                field("imported_day", source("artifact")),
                field("published_day", DateSourceSelector::Unit),
            ],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "root-years".into(),
        },
        filter: DateMemberFilter::All,
    };
    let mut root = ItemSelectionDateGroupRequest {
        scope: selected,
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
        expected: ItemReadVersion::from(&made.state),
    };
    let old = DateGroupKey::Year { year: 1970 };
    let new = DateGroupKey::Year { year: 1973 };
    let current = ItemReadPoint::Current;
    assert_year_pages(store, &key, &current, root.clone(), &[old, new]).await;
    assert_year_pages(
        store,
        &key,
        &current,
        ItemSelectionDateGroupRequest {
            limit: 2,
            ..root.clone()
        },
        &[old, new],
    )
    .await;

    // One outgoing hop is the same membership, expressed as a non-All Item scope.
    let mut scoped = root.clone();
    let ItemSelection::Dated { selection, .. } = &mut scoped.scope.selection else {
        unreachable!()
    };
    selection.query.scope = ItemQueryScope::Reachable {
        root: library.clone(),
        direction: ItemRelationDirection::Outgoing,
        relation: "member".into(),
        depth: ItemQueryDepth::UpTo { hops: 1 },
        include_self: false,
    };
    selection.query.predicate = work;
    assert_year_pages(store, &key, &current, scoped.clone(), &[old, new]).await;

    // Top-level Children selects assertions, not the unique Items required here.
    let ItemSelection::Dated { selection, .. } = &mut scoped.scope.selection else {
        unreachable!()
    };
    selection.query.scope = ItemQueryScope::Children {
        parent: library,
        relation: "member".into(),
    };
    assert!(matches!(
        store
            .item_selection_date_groups_at(&key, &current, &scoped)
            .await,
        Err(ItemError::InvalidPage)
    ));

    let pending_or_outside = ItemPredicate::Ids {
        ids: vec![
            made.created_items["pending"].clone(),
            made.created_items["outside"].clone(),
        ],
    };
    let mut undated = root.clone();
    let ItemSelection::Dated { selection, .. } = &mut undated.scope.selection else {
        unreachable!()
    };
    selection.query.predicate = ItemPredicate::And {
        predicates: vec![
            selection.query.predicate.clone(),
            pending_or_outside.clone(),
        ],
    };
    assert_year_pages(store, &key, &current, undated.clone(), &[]).await;

    // Admit just the undated library member. No dates or other memberships change.
    let changed = store
        .item_mutate(
            &key,
            "admit-pending",
            None,
            &[ItemMutation::AddType {
                item: ItemRef::Id(made.created_items["pending"].clone()),
                type_id: "work".into(),
            }],
        )
        .await
        .unwrap();
    root.expected = ItemReadVersion::from(&changed.state);
    undated.expected = root.expected.clone();
    assert_year_pages(store, &key, &current, undated, &[DateGroupKey::Unknown]).await;
    root.direction = ItemSortDirection::Desc;
    let retained = store
        .item_retain_current(&key, &uuid::Uuid::new_v4().to_string())
        .await
        .unwrap();
    for point in [current.clone(), ItemReadPoint::Retained(retained.clone())] {
        assert_year_pages(
            store,
            &key,
            &point,
            root.clone(),
            &[new, old, DateGroupKey::Unknown],
        )
        .await;
    }
    store.item_release_retained(&retained).await.unwrap();

    let mut grouped = root.clone();
    grouped.scope.groups.push(ItemGroupConstraint {
        selector: property(DateSourceSelector::Unit, "shelf"),
        key: scalar("featured"),
    });
    assert_year_pages(store, &key, &current, grouped, &[old]).await;
    root.scope.unit_predicate = pending_or_outside;
    assert_year_pages(store, &key, &current, root, &[DateGroupKey::Unknown]).await;
}

#[tokio::test]
async fn sqlite_identity_root_admission_and_paging() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    boxed_fixture(|| identity_root_admission_and_paging(&store)).await;
    store.close().await.unwrap();
}

pub async fn projected_fallback_and_retained(store: &Store) {
    let key = space("item-calendar");
    let mut mutations = vec![index("category"), index("provider")];
    for name in ["first", "birth", "mtime", "published", "created"] {
        mutations.extend([index(&format!("{name}_ms")), index(&format!("{name}_day"))]);
    }
    mutations.push(create("input", "input", json!({})));
    let works = [
        "birth-fallback",
        "civil",
        "instant",
        "old-civil",
        "old-instant",
        "two-sources",
        "unit-fallback",
        "unknown",
        "unprojected",
        "drop-group",
        "drop-predicate",
    ];
    for name in works {
        let properties = match name {
            "drop-group" => json!({"category":"drop"}),
            "unknown" => json!({"category":"keep"}),
            _ => json!({"category":"keep","published_day":2,"created_day":3}),
        };
        mutations.push(create(name, "work", properties));
        if name != "unprojected" {
            mutations.push(link(
                &format!("input-{name}"),
                "input",
                name,
                "member",
                json!({}),
            ));
        }
    }
    mutations.push(link("parallel", "input", "civil", "member", json!({})));
    for (name, properties) in [
        ("civil", json!({"first_day":0,"birth_day":1})),
        // Instant wins over civil within a field. Midnight in Shanghai is
        // still the preceding UTC day; one millisecond earlier fails strict.
        ("instant", json!({"first_ms":-28_800_000,"first_day":40})),
        ("old-civil", json!({"first_day":-1})),
        ("old-instant", json!({"first_ms":-28_800_001,"first_day":0})),
        ("birth-fallback", json!({"birth_day":1})),
        ("unprojected", json!({"first_day":90})),
        ("drop-group", json!({"first_day":31})),
        ("drop-predicate", json!({"first_day":59})),
    ] {
        let artifact = format!("{name}-artifact");
        mutations.push(create(&artifact, "artifact", properties));
        mutations.push(link(&artifact, name, &artifact, "artifact", json!({})));
    }
    mutations.extend([
        create(
            "source-a",
            "artifact",
            json!({"first_day":-1,"provider":"A"}),
        ),
        create(
            "source-b",
            "artifact",
            json!({"first_day":1,"provider":"B"}),
        ),
        link("two-a", "two-sources", "source-a", "artifact", json!({})),
        link("two-b", "two-sources", "source-b", "artifact", json!({})),
    ]);
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let fields = ["first", "birth", "mtime"]
        .into_iter()
        .map(|name| dual_field(name, source("artifact")))
        .chain(
            ["published", "created"]
                .into_iter()
                .map(|name| dual_field(name, DateSourceSelector::Unit)),
        )
        .collect::<Vec<_>>();
    let mut selected = scope("work");
    let ItemSelection::Query { query } = selected.selection else {
        unreachable!()
    };
    selected.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            constraints: vec![DateConstraint {
                field: fields[0].clone(),
                reduce: DateSourceReduce::Earliest,
                filter: DateMemberFilter::CalendarRange {
                    start_day: Some(0),
                    end_day: None,
                },
            }],
            fields,
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named {
                name: "Asia/Shanghai".into(),
            },
            generation: "item-calendar".into(),
        },
        filter: DateMemberFilter::All,
    };
    selected.unit_predicate = ItemPredicate::Ids {
        ids: works
            .into_iter()
            .filter(|name| *name != "drop-predicate")
            .map(|name| made.created_items[name].clone())
            .collect(),
    };
    selected.groups.push(ItemGroupConstraint {
        selector: property(DateSourceSelector::Unit, "category"),
        key: scalar("keep"),
    });
    let current = ItemReadPoint::Current;
    let mut request = ItemSelectionDateGroupRequest {
        scope: selected,
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
        expected: ItemReadVersion::from(&made.state),
    };
    // Identity and projected inputs both exercise five dual-family fields plus
    // strict dates. Unit predicates and property groups exclude separate rows.
    assert_eq!(
        calendar(store, &key, &current, request.clone()).await,
        [DateGroupKey::Year { year: 1970 }]
    );
    membership(
        store,
        &key,
        &current,
        &request.scope,
        &["civil", "instant", "unprojected"],
    )
    .await;
    let ItemSelection::Dated { selection, .. } = &mut request.scope.selection else {
        unreachable!()
    };
    selection.query = match scope("input").selection {
        ItemSelection::Query { query } => query,
        _ => unreachable!(),
    };
    selection.unit = DateUnitSelector::RelationPath {
        steps: vec![step("member")],
    };
    assert_eq!(
        calendar(store, &key, &current, request.clone()).await,
        [DateGroupKey::Year { year: 1970 }]
    );
    membership(store, &key, &current, &request.scope, &["civil", "instant"]).await;
    let mut days = request.clone();
    days.granularity = DateGranularity::Day;
    days.parent = Some(DateGroupKey::Month {
        year: 1970,
        month: 1,
    });
    assert_eq!(
        calendar(store, &key, &current, days.clone()).await,
        [day(1)]
    );

    // Product lowering pins the selected provider on every related date field,
    // including the independent strict field, before source reduction.
    let mut provider = days.clone();
    provider.scope.groups.push(ItemGroupConstraint {
        selector: property(source("artifact"), "provider"),
        key: scalar("B"),
    });
    let ItemSelection::Dated { selection, filter } = &mut provider.scope.selection else {
        unreachable!()
    };
    *filter = DateMemberFilter::Group { key: day(2) };
    for field in selection
        .fields
        .iter_mut()
        .chain(selection.constraints.iter_mut().map(|c| &mut c.field))
    {
        if let DateSourceSelector::Related { steps, .. } = &mut field.source {
            steps[0].target_predicate = ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec!["provider".into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String("B".into()),
                }],
            }
            .into();
        }
    }
    assert_eq!(
        calendar(store, &key, &current, provider.clone()).await,
        [day(2)]
    );
    membership(store, &key, &current, &provider.scope, &["two-sources"]).await;

    let mut browse = request.clone();
    let ItemSelection::Dated { selection, .. } = &mut browse.scope.selection else {
        unreachable!()
    };
    selection.constraints.clear();
    assert_eq!(
        calendar(store, &key, &current, browse.clone()).await,
        [
            DateGroupKey::Year { year: 1969 },
            DateGroupKey::Year { year: 1970 },
            DateGroupKey::Unknown
        ]
    );
    let mut descending = browse.clone();
    descending.direction = ItemSortDirection::Desc;
    assert_eq!(
        calendar(store, &key, &current, descending).await,
        [
            DateGroupKey::Year { year: 1970 },
            DateGroupKey::Year { year: 1969 },
            DateGroupKey::Unknown
        ]
    );
    // Known dates outside a browse range never become Unknown, and a later
    // fallback inside the range cannot replace the already-selected field.
    for (filter, expected_groups, expected_members) in [
        (
            DateMemberFilter::Group { key: day(3) },
            vec![DateGroupKey::Year { year: 1970 }],
            vec!["unit-fallback"],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
            vec![DateGroupKey::Unknown],
            vec!["unknown"],
        ),
        (DateMemberFilter::Group { key: day(10) }, vec![], vec![]),
        (
            DateMemberFilter::CivilRange {
                start_day: 0,
                end_day: 1,
            },
            vec![DateGroupKey::Year { year: 1970 }],
            vec!["civil"],
        ),
        (
            DateMemberFilter::CalendarRange {
                start_day: Some(0),
                end_day: Some(1),
            },
            vec![DateGroupKey::Year { year: 1970 }],
            vec!["civil", "instant"],
        ),
    ] {
        let mut filtered = browse.clone();
        let ItemSelection::Dated {
            filter: selected, ..
        } = &mut filtered.scope.selection
        else {
            unreachable!()
        };
        *selected = filter;
        assert_eq!(
            calendar(store, &key, &current, filtered.clone()).await,
            expected_groups
        );
        membership(store, &key, &current, &filtered.scope, &expected_members).await;
    }

    let retained = store
        .item_retain_current(&key, &uuid::Uuid::new_v4().to_string())
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    let before = store
        .item_selection_date_groups_at(&key, &point, &request)
        .await
        .unwrap();
    let changed = store
        .item_mutate(
            &key,
            "change",
            None,
            &[
                ItemMutation::EditProperties {
                    item: ItemRef::Id(made.created_items["civil-artifact"].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "first_day".into(),
                        value: ItemPropertyValue::Atomic(json!(365)),
                    }],
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(made.created_items["instant"].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "category".into(),
                        value: ItemPropertyValue::Atomic(json!("drop")),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(
        store.item_selection_date_groups(&key, &request).await,
        Err(ItemError::StaleVersion)
    ));
    let mut updated = request.clone();
    updated.expected = ItemReadVersion::from(&changed.state);
    assert_eq!(
        calendar(store, &key, &current, updated.clone()).await,
        [DateGroupKey::Year { year: 1971 }]
    );
    assert_eq!(
        store
            .item_selection_date_groups_at(&key, &point, &request)
            .await
            .unwrap(),
        before
    );
    membership(store, &key, &point, &request.scope, &["civil", "instant"]).await;
    // Admission must use the retained property definitions, not today's index
    // setting, just as all projected membership and date reads use that point.
    let unindexed = store
        .item_mutate(
            &key,
            "unindex",
            None,
            &[ItemMutation::EditProperties {
                item: ItemRef::Id(made.created_items["index-first_ms"].clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "definition".into(),
                    value: ItemPropertyValue::Atomic(json!(ItemPropertyDefinition {
                        name: "first_ms".into(),
                        value_index: false,
                        value_type: ItemSchemaValueType::Any,
                        cardinality: ItemSchemaCardinality::One,
                        ref_types: vec![],
                    })),
                }],
            }],
        )
        .await
        .unwrap();
    updated.expected = ItemReadVersion::from(&unindexed.state);
    assert!(matches!(
        store.item_selection_date_groups(&key, &updated).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    assert_eq!(
        store
            .item_selection_date_groups_at(&key, &point, &request)
            .await
            .unwrap(),
        before
    );
    store.item_release_retained(&retained).await.unwrap();
    assert!(matches!(
        store
            .item_selection_date_groups_at(&key, &point, &request)
            .await,
        Err(ItemError::StaleVersion)
    ));
}
