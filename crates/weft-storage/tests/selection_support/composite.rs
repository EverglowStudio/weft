//! Pair identity, explicit owners and retained closure on both native backends.
use super::*;

fn owner(owner: AssertionOwner) -> DateSourceSelector {
    DateSourceSelector::AssertionOwner { owner }
}
fn dates(source: DateSourceSelector) -> ItemAssertionDates {
    ItemAssertionDates {
        fields: vec![field("day", source)],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        filter: DateMemberFilter::All,
    }
}
fn request(selection: ItemAssertionSelection, limit: u32) -> ItemAssertionRequest {
    ItemAssertionRequest {
        selection,
        order: vec![ItemAssertionOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        identity: None,
        after: String::new(),
        limit,
    }
}
async fn pairs(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
) -> Vec<ItemAssertion> {
    let mut next = request(selection.clone(), 1);
    let mut result = vec![];
    loop {
        let page = store
            .item_selection_assertions_at(key, point, &next)
            .await
            .unwrap();
        assert_eq!(page.version, selection.expected);
        assert!(page.entries.len() <= 1);
        result.extend(page.entries);
        next.after = page.through;
        if !page.has_more {
            break;
        }
        assert!(result.len() < 1000);
    }
    let identities = result
        .iter()
        .map(|r| (&r.unit_id, &r.edge.id))
        .collect::<BTreeSet<_>>();
    assert_eq!(identities.len(), result.len());
    assert!(
        store
            .item_selection_assertions_at(key, point, &next)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    result
}
async fn count(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
    expected: u64,
) {
    for mode in [
        DateCountMode::Exact,
        DateCountMode::Threshold { threshold: 0 },
        DateCountMode::Threshold { threshold: 800 },
    ] {
        let (value, exact) = match mode {
            DateCountMode::Exact => (expected, true),
            DateCountMode::Threshold { threshold } => (
                expected.min(u64::from(threshold) + 1),
                expected <= u64::from(threshold),
            ),
        };
        assert_eq!(
            store
                .item_selection_assertion_count_at(
                    key,
                    point,
                    &ItemAssertionCountRequest {
                        selection: selection.clone(),
                        mode
                    }
                )
                .await
                .unwrap(),
            DateCount { value, exact }
        );
    }
}
async fn group_keys(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
    selector: ItemGroupSelector,
) -> Vec<ItemGroupKey> {
    let mut request = ItemAssertionGroupRequest {
        selection: selection.clone(),
        selector,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
    };
    let mut result = vec![];
    loop {
        let page = store
            .item_assertion_groups_at(key, point, &request)
            .await
            .unwrap();
        assert_eq!(page.version, selection.expected);
        result.extend(page.entries);
        request.after = page.through;
        if !page.has_more {
            break;
        }
        assert!(result.len() < 1000);
    }
    result
}
async fn calendar(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
) -> Vec<DateGroupKey> {
    let mut request = ItemAssertionDateGroupRequest {
        selection: selection.clone(),
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 1,
    };
    let mut result = vec![];
    loop {
        let page = store
            .item_assertion_date_groups_at(key, point, &request)
            .await
            .unwrap();
        assert_eq!(page.version, selection.expected);
        result.extend(page.entries);
        request.after = page.through;
        if !page.has_more {
            break;
        }
        assert!(result.len() < 100);
    }
    result
}
fn year(year: i16) -> DateMemberFilter {
    DateMemberFilter::Group {
        key: DateGroupKey::Year { year },
    }
}

pub async fn representations_and_retained(store: &Store) {
    let key = space("composite-bindings");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("fallback"),
                index("imported"),
                index("role"),
                create("artifact", "artifact", json!({"day": 365})),
                file("file"),
                link(
                    "early",
                    "artifact",
                    "file",
                    "blob",
                    json!({"day":0,"imported":100,"role":"thumbnail"}),
                ),
                link(
                    "late",
                    "artifact",
                    "file",
                    "blob",
                    json!({"day":730,"imported":200,"role":"primary"}),
                ),
                link(
                    "fallback",
                    "artifact",
                    "file",
                    "blob",
                    json!({"fallback":1461,"imported":100}),
                ),
                link(
                    "unknown",
                    "artifact",
                    "file",
                    "blob",
                    json!({"day":null,"imported":100,"role":null}),
                ),
            ],
        )
        .await
        .unwrap();
    let mut selection =
        assertion_selection(store, &key, scope("artifact"), vec![step("blob")]).await;
    let mut edge_dates = dates(owner(AssertionOwner::TerminalEdge));
    edge_dates
        .fields
        .push(field("fallback", owner(AssertionOwner::TerminalEdge)));
    selection.dates = Some(edge_dates.clone());
    let current = ItemReadPoint::Current;
    let all = pairs(store, &key, &current, &selection).await;
    assert_eq!(all.len(), 4);
    assert!(
        all.iter()
            .all(|row| row.item.id == made.created_items["file"])
    );
    for entry in &all {
        let (field, family) = if entry.edge.id == made.created_edges["unknown"] {
            (None, None)
        } else if entry.edge.id == made.created_edges["fallback"] {
            (Some("fallback"), Some(DateFamily::Civil))
        } else {
            (Some("day"), Some(DateFamily::Civil))
        };
        assert_eq!((entry.field_used.as_deref(), entry.family), (field, family));
    }
    count(store, &key, &current, &selection, 4).await;
    let years = vec![
        DateGroupKey::Year { year: 1970 },
        DateGroupKey::Year { year: 1972 },
        DateGroupKey::Year { year: 1974 },
        DateGroupKey::Unknown,
    ];
    assert_eq!(calendar(store, &key, &current, &selection).await, years);
    let role = property(owner(AssertionOwner::TerminalEdge), "role");
    let roles = vec![
        ItemGroupKey::Scalar {
            value: ItemScalar::Null,
        },
        scalar("primary"),
        scalar("thumbnail"),
        ItemGroupKey::Missing,
    ];
    assert_eq!(
        group_keys(store, &key, &current, &selection, role.clone()).await,
        roles
    );
    for (filter, id) in [
        (year(1970), "early"),
        (year(1972), "late"),
        (year(1974), "fallback"),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
            "unknown",
        ),
    ] {
        let mut filtered = selection.clone();
        filtered.dates.as_mut().unwrap().filter = filter;
        let entries = pairs(store, &key, &current, &filtered).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].edge.id, made.created_edges[id]);
        count(store, &key, &current, &filtered, 1).await;
        let DateMemberFilter::Group { key: date_key } = &filtered.dates.as_ref().unwrap().filter
        else {
            unreachable!()
        };
        assert_eq!(
            calendar(store, &key, &current, &filtered).await,
            [*date_key]
        );
    }
    for key_value in &roles {
        let mut filtered = selection.clone();
        filtered.groups.push(ItemGroupConstraint {
            selector: role.clone(),
            key: key_value.clone(),
        });
        assert_eq!(pairs(store, &key, &current, &filtered).await.len(), 1);
        count(store, &key, &current, &filtered, 1).await;
    }
    let mut point_selection = selection.clone();
    point_selection.dates.as_mut().unwrap().filter = year(1970);
    let mut point_request = request(point_selection, 1);
    point_request.identity = Some(ItemAssertionIdentity {
        unit_id: made.created_items["artifact"].clone(),
        edge_id: made.created_edges["late"].clone(),
    });
    assert!(
        store
            .item_selection_assertions(&key, &point_request)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let first_current = store
        .item_selection_assertions(&key, &request(selection.clone(), 1))
        .await
        .unwrap();
    let mut changed_filter = request(selection.clone(), 1);
    changed_filter.after = first_current.through;
    changed_filter.selection.dates.as_mut().unwrap().filter = year(1972);
    assert!(matches!(
        store.item_selection_assertions(&key, &changed_filter).await,
        Err(ItemError::StaleVersion)
    ));
    let mut invalid = ItemAssertionCountRequest {
        selection: selection.clone(),
        mode: DateCountMode::Exact,
    };
    invalid.selection.steps.clear();
    assert!(matches!(invalid.validate(), Err(ItemError::InvalidPage)));
    // A strict field on this edge cannot be satisfied by another binding.
    let mut strict = selection.clone();
    strict
        .dates
        .as_mut()
        .unwrap()
        .constraints
        .push(DateConstraint {
            field: field("imported", owner(AssertionOwner::TerminalEdge)),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CivilRange {
                start_day: 0,
                end_day: 150,
            },
        });
    count(store, &key, &current, &strict, 3).await;
    assert_eq!(
        calendar(store, &key, &current, &strict).await,
        [years[0], years[2], years[3]]
    );
    strict.dates.as_mut().unwrap().filter = year(1972);
    count(store, &key, &current, &strict, 0).await;
    assert!(calendar(store, &key, &current, &strict).await.is_empty());
    // Unit remains an Item, even while terminal results are assertions.
    let mut unit_dates = selection.clone();
    unit_dates.dates = Some(dates(DateSourceSelector::Unit));
    assert_eq!(
        calendar(store, &key, &current, &unit_dates).await,
        [DateGroupKey::Year { year: 1971 }]
    );
    unit_dates.dates = Some(dates(owner(AssertionOwner::TerminalSourceItem)));
    assert_eq!(
        calendar(store, &key, &current, &unit_dates).await,
        [DateGroupKey::Year { year: 1971 }]
    );
    unit_dates.dates = Some(dates(owner(AssertionOwner::TerminalTargetItem)));
    assert_eq!(
        calendar(store, &key, &current, &unit_dates).await,
        [DateGroupKey::Unknown]
    );
    assert!(matches!(
        store
            .item_selection_groups(&key, &groups(scope("artifact"), role.clone(), 1))
            .await,
        Err(ItemError::InvalidPage)
    ));
    let mut item_dates = scope("artifact");
    let ItemSelection::Query { query } = item_dates.selection else {
        unreachable!()
    };
    item_dates.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: edge_dates.fields.clone(),
            reduce: edge_dates.reduce,
            constraints: vec![],
            group_tz: edge_dates.group_tz.clone(),
            generation: "invalid-item-owner".into(),
        },
        filter: DateMemberFilter::All,
    };
    assert!(matches!(
        store
            .item_selection_count(
                &key,
                &ItemSelectionCountRequest {
                    scope: item_dates,
                    mode: DateCountMode::Exact
                }
            )
            .await,
        Err(ItemError::InvalidPage)
    ));

    let retained = store
        .item_retain_current(&key, "pair-retained")
        .await
        .unwrap();
    let sibling = store
        .item_retain_existing(&retained, "pair-sibling")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    let first = store
        .item_selection_assertions_at(&key, &point, &request(selection.clone(), 1))
        .await
        .unwrap();
    let unvisited = all
        .iter()
        .find(|r| r.edge.id != first.entries[0].edge.id)
        .unwrap();
    let changed = store
        .item_mutate(
            &key,
            "change-unvisited-and-definition",
            None,
            &[
                ItemMutation::Unlink {
                    edge_id: unvisited.edge.id.clone(),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(made.created_items["index-role"].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: SCHEMA_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(json!(ItemPropertyDefinition {
                            name: "role".into(),
                            value_index: false,
                            value_type: ItemSchemaValueType::Any,
                            cardinality: ItemSchemaCardinality::One,
                            ref_types: vec![]
                        })),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    let mut resume = request(selection.clone(), 1);
    resume.after = first.through;
    assert!(matches!(
        store
            .item_selection_assertions_at(&key, &ItemReadPoint::Retained(sibling.clone()), &resume)
            .await,
        Err(ItemError::StaleVersion)
    ));
    let mut remaining = vec![];
    loop {
        let page = store
            .item_selection_assertions_at(&key, &point, &resume)
            .await
            .unwrap();
        remaining.extend(page.entries);
        resume.after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(remaining.len(), 3);
    assert!(remaining.iter().any(|r| r.edge.id == unvisited.edge.id));
    count(store, &key, &point, &selection, 4).await;
    assert_eq!(calendar(store, &key, &point, &selection).await, years);
    assert_eq!(
        group_keys(store, &key, &point, &selection, role.clone()).await,
        roles
    );
    let lookup = ItemAssertionGroupLookupRequest {
        selection: selection.clone(),
        selector: role.clone(),
        value_kind: "string".into(),
        value_hash: blake3::hash(b"primary").to_hex().to_string(),
    };
    assert_eq!(
        store
            .item_assertion_group_lookup_at(&key, &point, &lookup)
            .await
            .unwrap()
            .entries,
        [scalar("primary")]
    );
    let mut latest = selection.clone();
    latest.expected = ItemReadVersion::from(&changed.state);
    count(store, &key, &current, &latest, 3).await;
    assert!(matches!(
        store
            .item_selection_assertions(&key, &request(selection.clone(), 1))
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert_eq!(
        store
            .item_assertion_group_lookup(
                &key,
                &ItemAssertionGroupLookupRequest {
                    selection: latest,
                    ..lookup.clone()
                }
            )
            .await,
        Err(ItemError::PropertyNotIndexed {
            property: "role".into()
        })
    );
    store.item_release_retained(&retained).await.unwrap();
    assert!(matches!(
        store
            .item_selection_assertions_at(&key, &point, &resume)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_selection_assertion_count_at(
                &key,
                &point,
                &ItemAssertionCountRequest {
                    selection: selection.clone(),
                    mode: DateCountMode::Exact
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_assertion_groups_at(
                &key,
                &point,
                &ItemAssertionGroupRequest {
                    selection: selection.clone(),
                    selector: role,
                    direction: ItemSortDirection::Asc,
                    after: String::new(),
                    limit: 1
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_assertion_group_lookup_at(&key, &point, &lookup)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_assertion_date_groups_at(
                &key,
                &point,
                &ItemAssertionDateGroupRequest {
                    selection,
                    granularity: DateGranularity::Year,
                    parent: None,
                    direction: ItemSortDirection::Asc,
                    after: String::new(),
                    limit: 1
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    ));
    store.item_release_retained(&sibling).await.unwrap();
}

pub async fn occurrences_and_same_source(store: &Store) {
    let key = space("composite-occurrences");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("provider"),
                index("role"),
                index("imported"),
                create("a", "source", json!({"day":0,"provider":"A"})),
                create("b", "source", json!({"day":730,"provider":"B"})),
                create("no-path", "source", json!({"day":0,"provider":"C"})),
                create("p", "path", json!({"day":0,"provider":"P","imported":100})),
                create(
                    "q",
                    "path",
                    json!({"day":730,"provider":"Q","imported":200}),
                ),
                file("file"),
                link("ap", "a", "p", "path", json!({})),
                link("ap-duplicate", "a", "p", "path", json!({})),
                link("aq", "a", "q", "path", json!({})),
                link("bp", "b", "p", "path", json!({})),
                link("pf", "p", "file", "file", json!({"role":"primary"})),
                link("qf", "q", "file", "file", json!({"role":"secondary"})),
            ],
        )
        .await
        .unwrap();
    let current = ItemReadPoint::Current;
    let mut selection = assertion_selection(
        store,
        &key,
        scope("source"),
        vec![step("path"), step("file")],
    )
    .await;
    selection.dates = Some(dates(owner(AssertionOwner::AnchorItem)));
    let entries = pairs(store, &key, &current, &selection).await;
    assert_eq!(entries.len(), 3);
    assert!(
        entries
            .iter()
            .all(|r| r.item.id == made.created_items["file"])
    );
    let identities = entries
        .iter()
        .map(|r| (r.unit_id.clone(), r.edge.id.clone()))
        .collect::<BTreeSet<_>>();
    assert_eq!(
        identities,
        BTreeSet::from([
            (
                made.created_items["a"].clone(),
                made.created_edges["pf"].clone()
            ),
            (
                made.created_items["a"].clone(),
                made.created_edges["qf"].clone()
            ),
            (
                made.created_items["b"].clone(),
                made.created_edges["pf"].clone()
            )
        ])
    );
    count(store, &key, &current, &selection, 3).await;
    assert_eq!(
        calendar(store, &key, &current, &selection).await,
        [
            DateGroupKey::Year { year: 1970 },
            DateGroupKey::Year { year: 1972 }
        ]
    );
    selection.dates.as_mut().unwrap().filter = year(1970);
    count(store, &key, &current, &selection, 2).await;
    // Property dates start on the proven Path endpoint, not another Path of A.
    selection.dates = Some(dates(owner(AssertionOwner::TerminalSourceItem)));
    selection
        .dates
        .as_mut()
        .unwrap()
        .constraints
        .push(DateConstraint {
            field: field("imported", owner(AssertionOwner::TerminalSourceItem)),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CivilRange {
                start_day: 0,
                end_day: 150,
            },
        });
    count(store, &key, &current, &selection, 2).await;
    assert!(
        pairs(store, &key, &current, &selection)
            .await
            .iter()
            .all(|r| r.edge.id == made.created_edges["pf"])
    );
    selection.dates.as_mut().unwrap().constraints.clear();
    selection.dates.as_mut().unwrap().filter = year(1972);
    let path_provider = property(owner(AssertionOwner::TerminalSourceItem), "provider");
    assert_eq!(
        group_keys(store, &key, &current, &selection, path_provider.clone()).await,
        [scalar("Q")]
    );
    let path_targets = ItemGroupSelector::Target {
        steps: vec![step("path")],
    };
    assert_eq!(
        group_keys(store, &key, &current, &selection, path_targets).await,
        [ItemGroupKey::Target {
            id: made.created_items["q"].clone()
        }]
    );
    let mut wrong = selection.clone();
    wrong.groups.push(ItemGroupConstraint {
        selector: path_provider.clone(),
        key: scalar("P"),
    });
    count(store, &key, &current, &wrong, 0).await;
    // AssertionRelated starts at the actual terminal source and follows its
    // selected outgoing binding. Shared File targets never replace the pair.
    let mut related = selection.clone();
    related.dates = None;
    let related_role = property(
        DateSourceSelector::AssertionRelated {
            from: AssertionItemAnchor::TerminalSourceItem,
            steps: vec![step("file")],
            owner: DateSourceOwner::Edge,
        },
        "role",
    );
    assert_eq!(
        group_keys(store, &key, &current, &related, related_role).await,
        [scalar("primary"), scalar("secondary")]
    );
    // The anchor can itself be a dated selection; its admission and groups stay
    // in the same snapshot when final result units become pairs.
    let ItemSelection::Query { query } = related.scope.selection.clone() else {
        unreachable!()
    };
    related.scope.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: vec![field("day", DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "source-date".into(),
        },
        filter: year(1970),
    };
    count(store, &key, &current, &related, 2).await;
    related.dates = Some(dates(owner(AssertionOwner::TerminalSourceItem)));
    related.dates.as_mut().unwrap().filter = year(1972);
    assert_eq!(pairs(store, &key, &current, &related).await.len(), 1);
    count(store, &key, &current, &related, 1).await;
}

pub async fn threshold_and_collision(store: &Store) {
    let key = space("composite-threshold");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("role"),
                create("root", "root", json!({})),
                create("artifact", "artifact", json!({})),
                file("file"),
                link("one", "root", "artifact", "artifact", json!({})),
                link("two", "root", "artifact", "artifact", json!({})),
            ],
        )
        .await
        .unwrap();
    for start in (0..799).step_by(64) {
        let mutations = (start..std::cmp::min(start + 64, 799))
            .map(|n| ItemMutation::Link {
                temp_id: format!("binding-{n}"),
                parent: ItemRef::Id(made.created_items["artifact"].clone()),
                child: ItemRef::Id(made.created_items["file"].clone()),
                relation: "blob".into(),
                types: vec![],
                name: "same".into(),
                properties: serde_json::from_value(
                    json!({"role":if n % 2 == 0 { "A" } else { "B" }}),
                )
                .unwrap(),
                order: ItemOrderTarget::End,
            })
            .collect::<Vec<_>>();
        store
            .item_mutate(&key, &format!("batch-{start}"), None, &mutations)
            .await
            .unwrap();
    }
    for total in [799, 800, 801] {
        if total > 799 {
            store
                .item_mutate(
                    &key,
                    &format!("add-{total}"),
                    None,
                    &[ItemMutation::Link {
                        temp_id: format!("binding-{total}"),
                        parent: ItemRef::Id(made.created_items["artifact"].clone()),
                        child: ItemRef::Id(made.created_items["file"].clone()),
                        relation: "blob".into(),
                        types: vec![],
                        name: "same".into(),
                        properties: serde_json::from_value(json!({"role":"A"})).unwrap(),
                        order: ItemOrderTarget::End,
                    }],
                )
                .await
                .unwrap();
        }
        let selection = assertion_selection(
            store,
            &key,
            scope("root"),
            vec![step("artifact"), step("blob")],
        )
        .await;
        count(store, &key, &ItemReadPoint::Current, &selection, total).await;
        let mut next = request(selection.clone(), 128);
        let mut identities = BTreeSet::new();
        loop {
            let page = store.item_selection_assertions(&key, &next).await.unwrap();
            for entry in page.entries {
                assert!(identities.insert((entry.unit_id, entry.edge.id)));
            }
            next.after = page.through;
            if !page.has_more {
                break;
            }
        }
        assert_eq!(identities.len(), total as usize);
    }
    // Force equal indexed digests while preserving distinct full value bytes.
    // This exercises collision handling with the real builder on SQLite/PG.
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let digest = blake3::hash(b"A");
    let update = Query::update()
        .table(Alias::new("weft_item_property"))
        .value(Alias::new("value_hash"), digest.as_bytes().to_vec())
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .and_where(Expr::col(Alias::new("owner_kind")).eq("edge"))
        .and_where(Expr::col(Alias::new("path")).eq(serde_json::to_string(&["role"]).unwrap()))
        .to_owned();
    store.connection().execute(&update).await.unwrap();
    let selection = assertion_selection(
        store,
        &key,
        scope("root"),
        vec![step("artifact"), step("blob")],
    )
    .await;
    let selector = property(owner(AssertionOwner::TerminalEdge), "role");
    let lookup = ItemAssertionGroupLookupRequest {
        selection: selection.clone(),
        selector: selector.clone(),
        value_kind: "string".into(),
        value_hash: digest.to_hex().to_string(),
    };
    assert_eq!(
        store
            .item_assertion_group_lookup(&key, &lookup)
            .await
            .unwrap()
            .entries,
        [scalar("A"), scalar("B")]
    );
    let mut exact = selection;
    exact.groups.push(ItemGroupConstraint {
        selector,
        key: scalar("A"),
    });
    count(store, &key, &ItemReadPoint::Current, &exact, 402).await;
}
