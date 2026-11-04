//! Single-owner native Time contracts shared by the SQLite and PostgreSQL suites.
use super::*;

fn single(kind: &str, civil: bool) -> DateQuery {
    let mut value = query(kind);
    value.group_tz = DateTimeZone::Fixed { seconds: 0 };
    if civil {
        value.fields[0].instant_path = None;
    } else {
        value.fields[0].civil_path = None;
    }
    value
}

fn range(civil: bool, start: i64, end: i64) -> DateMemberFilter {
    if civil {
        DateMemberFilter::CivilRange {
            start_day: start,
            end_day: end,
        }
    } else {
        DateMemberFilter::InstantRange {
            start_ms: start,
            end_ms: end,
        }
    }
}

async fn pages_at(
    store: &Store,
    space: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: DateQuery,
) -> Vec<DateMemberPage> {
    let path = selection.fields[0]
        .instant_path
        .as_ref()
        .or(selection.fields[0].civil_path.as_ref())
        .unwrap()
        .clone();
    let mut request = DateMemberRequest {
        selection,
        filter: DateMemberFilter::All,
        order: vec![ItemQueryOrder::Time {
            path,
            direction: ItemSortDirection::Asc,
        }],
        after: String::new(),
        limit: 2,
    };
    let mut pages = Vec::new();
    for _ in 0..16 {
        let page = store
            .item_date_members_at(space, point, &request)
            .await
            .unwrap();
        let more = page.has_more;
        if more {
            assert_ne!(page.through, request.after);
        }
        request.after = page.through.clone();
        pages.push(page);
        if !more {
            return pages;
        }
    }
    panic!("single-unit fixture did not finish");
}

async fn values_and_history(store: &Store, civil: bool) {
    let space = key(if civil { "unit-civil" } else { "unit-instant" });
    let path = if civil { "when_day" } else { "when_ms" };
    let mut seed = vec![
        index(path, ItemSchemaValueType::Any),
        index("other", ItemSchemaValueType::Any),
        index("tag", ItemSchemaValueType::Any),
        create("missing", "work", json!({"other": 0, "tag": "keep"})),
        create("excluded-type", "other-type", json!({(path): 0})),
    ];
    for (title, value) in [
        ("array", json!([1, -1, -1, 0, "-2", 0.5, null, true])),
        ("start", json!(0)),
        ("end", json!(1)),
        ("string", json!("0")),
        ("float", json!(0.5)),
        ("bool", json!(true)),
        ("unsigned", json!(u64::MAX)),
    ] {
        seed.push(create(title, "work", json!({(path): value, "tag": "keep"})));
    }
    let made = store
        .item_mutate(&space, "seed", None, &seed)
        .await
        .unwrap();
    for reduce in [
        DateSourceReduce::Earliest,
        DateSourceReduce::Latest,
        DateSourceReduce::AnyInRange,
    ] {
        let mut selection = single("work", civil);
        selection.reduce = reduce;
        let all = members(store, &space, selection.clone(), DateMemberFilter::All).await;
        assert_eq!(all.len(), 8);
        for member in &all {
            let known = matches!(member.item.title.as_str(), "array" | "start" | "end");
            assert_eq!(member.field_used.as_deref(), known.then_some("import"));
            assert_eq!(
                member.family,
                known.then_some(if civil {
                    DateFamily::Civil
                } else {
                    DateFamily::Instant
                })
            );
        }
        assert_eq!(
            titles(&members(store, &space, selection.clone(), range(civil, -1, 0)).await),
            BTreeSet::from(["array"]),
            "all reducers use the existing array-min Time projection"
        );
        assert_eq!(
            titles(&members(store, &space, selection.clone(), range(civil, 0, 1)).await),
            BTreeSet::from(["start"])
        );
        assert!(
            members(store, &space, selection.clone(), range(!civil, -1, 2))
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
                        key: DateGroupKey::Unknown,
                    }
                )
                .await
            ),
            BTreeSet::from(["missing", "string", "float", "bool", "unsigned"])
        );
        assert_eq!(
            group_pages(store, &space, root(selection.clone(), 1)).await,
            vec![year(1969), year(1970), DateGroupKey::Unknown]
        );
        selection.query.predicate = ItemPredicate::And {
            predicates: vec![filter_type("work"), filter_property("tag", "keep").into()],
        };
        selection.constraints.push(DateConstraint {
            field: selection.fields[0].clone(),
            reduce,
            filter: range(civil, 0, 1),
        });
        assert_eq!(
            titles(&members(store, &space, selection.clone(), DateMemberFilter::All).await),
            BTreeSet::from(["start"]),
            "the strict field excludes missing and out-of-range units"
        );
        assert_eq!(
            group_pages(store, &space, root(selection.clone(), 1)).await,
            vec![year(1970)]
        );
        selection.fields[0] = DateField {
            name: "display".into(),
            source: DateSourceSelector::Unit,
            instant_path: (!civil).then(|| vec!["other".into()]),
            civil_path: civil.then(|| vec!["other".into()]),
        };
        let strict = members(store, &space, selection, DateMemberFilter::All).await;
        assert_eq!(titles(&strict), BTreeSet::from(["start"]));
        assert_eq!(
            strict[0].field_used, None,
            "display cannot satisfy the strict field"
        );
    }

    let selection = single("work", civil);
    let old = store.item_retain_current(&space, "unit-old").await.unwrap();
    let old_point = ItemReadPoint::Retained(old.clone());
    let old_pages = pages_at(store, &space, &old_point, selection.clone()).await;
    let groups = root(selection.clone(), 128);
    let old_groups = store
        .item_date_groups_at(&space, &old_point, &groups)
        .await
        .unwrap();
    let count = DateCountRequest {
        selection: selection.clone(),
        filter: range(civil, 0, 1),
        mode: DateCountMode::Exact,
    };
    assert_eq!(
        store
            .item_date_count_at(&space, &old_point, &count)
            .await
            .unwrap(),
        DateCount {
            value: 1,
            exact: true
        }
    );
    let change = |title: &str, value: Option<Value>| ItemMutation::SetProperty {
        item: ItemRef::Id(made.created_items[title].clone()),
        key: path.into(),
        value,
    };
    let changed = store
        .item_mutate(
            &space,
            "change-one",
            None,
            &[
                change("start", Some(json!(2))),
                change("array", None),
                change("missing", Some(json!(0))),
            ],
        )
        .await
        .unwrap();
    assert!(changed.state.change_head > old.version.change_head);
    let middle = store
        .item_retain_current(&space, "unit-middle")
        .await
        .unwrap();
    let middle_point = ItemReadPoint::Retained(middle.clone());
    let middle_pages = pages_at(store, &space, &middle_point, selection.clone()).await;
    assert_ne!(middle_pages, old_pages);
    store
        .item_mutate(
            &space,
            "change-two",
            None,
            &[
                change("start", Some(json!(3))),
                change("missing", Some(json!(4))),
            ],
        )
        .await
        .unwrap();
    // Both tokens now genuinely need history. Unchanged end stays in Current;
    // old start/missing values and removed array Time come from disjoint intervals.
    assert_eq!(
        pages_at(store, &space, &old_point, selection.clone()).await,
        old_pages
    );
    assert_eq!(
        pages_at(store, &space, &middle_point, selection.clone()).await,
        middle_pages
    );
    assert_eq!(
        store
            .item_date_groups_at(&space, &old_point, &groups)
            .await
            .unwrap(),
        old_groups
    );
    assert_eq!(
        store
            .item_date_count_at(&space, &old_point, &count)
            .await
            .unwrap(),
        DateCount {
            value: 1,
            exact: true
        }
    );
    assert_eq!(
        store.item_date_count(&space, &count).await.unwrap(),
        DateCount {
            value: 0,
            exact: true
        }
    );
    assert_ne!(
        pages_at(store, &space, &ItemReadPoint::Current, selection).await,
        middle_pages
    );
    store.item_release_retained(&middle).await.unwrap();
    store.item_release_retained(&old).await.unwrap();
}

async fn projection_and_boundaries(store: &Store) {
    let space = key("unit-boundaries");
    let made = store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                index("when_day", ItemSchemaValueType::Any),
                index("when_ms", ItemSchemaValueType::Any),
                index("other", ItemSchemaValueType::Any),
                index("unit_ref", ItemSchemaValueType::Ref),
                create(
                    "unit",
                    "work",
                    json!({"when_day": 0, "when_ms": -1, "other": 1}),
                ),
                create("a", "representation", json!({})),
                create("b", "representation", json!({})),
                create("early", "source", json!({"when_day": -1})),
                create("late", "source", json!({"when_day": 1})),
                link("a1", "unit", "a", "contains", json!({})),
                link("a2", "unit", "a", "contains", json!({})),
                link("b-link", "unit", "b", "contains", json!({})),
                link("early-link", "unit", "early", "source", json!({})),
                link("late1", "unit", "late", "source", json!({})),
                link("late2", "unit", "late", "source", json!({})),
            ],
        )
        .await
        .unwrap();
    let writes: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|name| ItemMutation::SetProperty {
            item: ItemRef::Id(made.created_items[name].clone()),
            key: "unit_ref".into(),
            value: Some(json!(made.created_items["unit"])),
        })
        .collect();
    let changed = store
        .item_mutate(&space, "refs", None, &writes)
        .await
        .unwrap();
    let step = DateRelationStep {
        relation: "contains".into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: filter_type("work"),
    };
    for unit in [
        DateUnitSelector::RelationPath { steps: vec![step] },
        DateUnitSelector::Ref {
            path: vec!["unit_ref".into()],
            target_predicate: filter_type("work"),
        },
    ] {
        let mut selection = single("representation", true);
        selection.unit = unit;
        let all = members(store, &space, selection.clone(), DateMemberFilter::All).await;
        assert_eq!(
            all.len(),
            1,
            "fan-in and parallel edges must not multiply Unit owners"
        );
        assert_eq!(titles(&all), BTreeSet::from(["unit"]));
        assert_eq!(
            store
                .item_date_count(
                    &space,
                    &DateCountRequest {
                        selection: selection.clone(),
                        filter: DateMemberFilter::All,
                        mode: DateCountMode::Exact,
                    }
                )
                .await
                .unwrap(),
            DateCount {
                value: 1,
                exact: true
            }
        );
        let calendar = ItemSelectionDateGroupRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Dated {
                    selection,
                    filter: range(true, 0, 1),
                },
                groups: vec![],
                unit_predicate: filter_type("work"),
                generation: "unit-calendar".into(),
            },
            granularity: DateGranularity::Year,
            parent: None,
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 128,
            expected: ItemReadVersion::from(&changed.state),
        };
        let page = store
            .item_selection_date_groups(&space, &calendar)
            .await
            .unwrap();
        assert_eq!(page.entries, vec![year(1970)]);
        assert!(!page.has_more);
    }
    // Multi-field fallback keeps field priority even under Latest/AnyInRange.
    let mut multiple = single("work", true);
    multiple.fields.push(DateField {
        name: "fallback".into(),
        source: DateSourceSelector::Unit,
        instant_path: None,
        civil_path: Some(vec!["other".into()]),
    });
    for reduce in [
        DateSourceReduce::Earliest,
        DateSourceReduce::Latest,
        DateSourceReduce::AnyInRange,
    ] {
        multiple.reduce = reduce;
        assert!(
            members(store, &space, multiple.clone(), range(true, 1, 2))
                .await
                .is_empty()
        );
        assert_eq!(
            members(store, &space, multiple.clone(), range(true, 0, 1))
                .await
                .len(),
            1
        );
    }
    // A dual-family field still prefers instant; civil cannot rescue membership.
    let dual = query("work");
    assert!(
        members(store, &space, dual, range(true, 0, 1))
            .await
            .is_empty()
    );
    let mut related = single("work", true);
    related.fields[0].source = DateSourceSelector::Related {
        steps: vec![DateRelationStep {
            relation: "source".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: filter_type("source"),
        }],
        owner: DateSourceOwner::Target,
    };
    for (reduce, years, late) in [
        (DateSourceReduce::Earliest, vec![year(1969)], false),
        (DateSourceReduce::Latest, vec![year(1970)], true),
        (
            DateSourceReduce::AnyInRange,
            vec![year(1969), year(1970)],
            true,
        ),
    ] {
        related.reduce = reduce;
        assert_eq!(
            group_pages(store, &space, root(related.clone(), 1)).await,
            years
        );
        assert_eq!(
            members(store, &space, related.clone(), range(true, 1, 2))
                .await
                .len(),
            usize::from(late)
        );
    }
}

pub(super) async fn all(store: &Store) {
    values_and_history(store, false).await;
    values_and_history(store, true).await;
    projection_and_boundaries(store).await;
}
