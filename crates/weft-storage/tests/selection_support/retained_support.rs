//! The retained input must cover every support query, not only its outer units.
use super::*;

pub async fn old_input_support_reads(store: &Store) {
    let key = space("support-retained");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("category"),
                index("provider"),
                index("day"),
                index("imported"),
                index("role"),
                create("work", "work", json!({"category":"A"})),
                create(
                    "old-source",
                    "source",
                    json!({"provider":"A","day":0,"imported":0}),
                ),
                link(
                    "old-link",
                    "work",
                    "old-source",
                    "source",
                    json!({"role":"creator"}),
                ),
            ],
        )
        .await
        .unwrap();
    let retained = store
        .item_retain_current(&key, &uuid::Uuid::new_v4().to_string())
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    let expected = ItemReadVersion::from(&made.state);
    let mut source_step = step("source");
    source_step.edge_predicate = ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec!["role".into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String("creator".into()),
        }],
    }
    .into();
    source_step.target_predicate = ItemPredicate::And {
        predicates: vec![
            ItemFilter {
                types: vec!["source".into()],
                properties: vec![],
            }
            .into(),
            ItemPredicate::PropertyState {
                property: "provider".into(),
                state: ItemPropertyState::Present,
            },
        ],
    };
    let source = DateSourceSelector::Related {
        steps: vec![source_step.clone()],
        owner: DateSourceOwner::Target,
    };
    let related = ItemFirstRelatedRequest {
        unit_ids: vec![made.created_items["work"].clone()],
        steps: vec![source_step.clone()],
        expected: expected.clone(),
    };
    let lookup = ItemGroupLookupRequest {
        scope: scope("work"),
        selector: property(DateSourceSelector::Unit, "category"),
        value_kind: "string".into(),
        value_hash: blake3::hash(b"A").to_hex().to_string(),
        expected: expected.clone(),
    };
    let mut dates = scope("work");
    let ItemSelection::Query { query } = dates.selection else {
        unreachable!()
    };
    dates.selection = ItemSelection::Dated {
        selection: DateQuery {
            query,
            unit: DateUnitSelector::Identity,
            fields: vec![field("day", source.clone())],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![DateConstraint {
                field: field("imported", source.clone()),
                reduce: DateSourceReduce::Earliest,
                filter: DateMemberFilter::CalendarRange {
                    start_day: Some(0),
                    end_day: Some(1000),
                },
            }],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "retained-calendar".into(),
        },
        filter: DateMemberFilter::All,
    };
    let source_lookup = ItemGroupLookupRequest {
        scope: dates.clone(),
        selector: property(source.clone(), "provider"),
        ..lookup.clone()
    };
    let calendar = ItemSelectionDateGroupRequest {
        scope: dates.clone(),
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 128,
        expected: expected.clone(),
    };
    let mut projected_calendar = calendar.clone();
    let ItemSelection::Dated { selection, .. } = &mut projected_calendar.scope.selection else {
        unreachable!()
    };
    selection.unit = DateUnitSelector::RelationPath {
        steps: vec![source_step],
    };
    selection.fields = vec![field("day", DateSourceSelector::Unit)];
    selection.constraints[0].field.source = DateSourceSelector::Unit;
    projected_calendar.scope.groups = vec![ItemGroupConstraint {
        selector: property(DateSourceSelector::Unit, "provider"),
        key: scalar("A"),
    }];
    projected_calendar.scope.unit_predicate = ItemFilter {
        types: vec!["source".into()],
        properties: vec![],
    }
    .into();
    let before_related = store
        .item_first_related_at(&key, &point, &related)
        .await
        .unwrap();
    let before_lookup = store
        .item_selection_group_lookup_at(&key, &point, &lookup)
        .await
        .unwrap();
    let before_calendar = store
        .item_selection_date_groups_at(&key, &point, &calendar)
        .await
        .unwrap();
    assert_eq!(before_calendar.entries, [DateGroupKey::Year { year: 1970 }]);
    let before_source_lookup = store
        .item_selection_group_lookup_at(&key, &point, &source_lookup)
        .await
        .unwrap();
    assert_eq!(before_source_lookup.entries, [scalar("A")]);
    let before_projected = store
        .item_selection_date_groups_at(&key, &point, &projected_calendar)
        .await
        .unwrap();
    assert_eq!(
        before_projected.entries,
        [DateGroupKey::Year { year: 1970 }]
    );
    let groups = groups(dates, property(source, "provider"), 128);
    let before_groups = store
        .item_selection_groups_at(&key, &point, &groups)
        .await
        .unwrap();
    assert_eq!(before_groups.entries, [scalar("A")]);
    let changed = store
        .item_mutate(
            &key,
            "replace",
            None,
            &[
                ItemMutation::SetTitle {
                    item: ItemRef::Id(made.created_items["old-source"].clone()),
                    title: "renamed-source".into(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(made.created_items["old-source"].clone()),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(made.created_items["work"].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "category".into(),
                        value: ItemPropertyValue::Atomic(json!("B")),
                    }],
                },
                create(
                    "new-source",
                    "source",
                    json!({"provider":"B","day":730,"imported":730}),
                ),
                ItemMutation::Link {
                    temp_id: "new-link".into(),
                    parent: ItemRef::Id(made.created_items["work"].clone()),
                    child: ItemRef::Temp("new-source".into()),
                    relation: "source".into(),
                    types: vec![],
                    name: "new-link".into(),
                    properties: serde_json::from_value(json!({"role":"creator"})).unwrap(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_first_related_at(&key, &point, &related)
            .await
            .unwrap(),
        before_related
    );
    assert_eq!(
        store
            .item_selection_group_lookup_at(&key, &point, &lookup)
            .await
            .unwrap(),
        before_lookup
    );
    assert_eq!(
        store
            .item_selection_date_groups_at(&key, &point, &calendar)
            .await
            .unwrap(),
        before_calendar
    );
    assert_eq!(
        store
            .item_selection_groups_at(&key, &point, &groups)
            .await
            .unwrap(),
        before_groups
    );
    assert_eq!(
        store
            .item_selection_group_lookup_at(&key, &point, &source_lookup)
            .await
            .unwrap(),
        before_source_lookup
    );
    assert_eq!(
        store
            .item_selection_date_groups_at(&key, &point, &projected_calendar)
            .await
            .unwrap(),
        before_projected
    );
    let mut current_related = related.clone();
    current_related.expected = ItemReadVersion::from(&changed.state);
    assert_eq!(
        store
            .item_first_related(&key, &current_related)
            .await
            .unwrap()
            .entries[0]
            .target
            .as_ref()
            .unwrap()
            .title,
        "new-source"
    );
    let mut current_lookup = lookup.clone();
    current_lookup.expected = current_related.expected.clone();
    assert!(
        store
            .item_selection_group_lookup(&key, &current_lookup)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let mut current_calendar = calendar.clone();
    current_calendar.expected = current_related.expected.clone();
    assert_eq!(
        store
            .item_selection_date_groups(&key, &current_calendar)
            .await
            .unwrap()
            .entries,
        [DateGroupKey::Year { year: 1972 }]
    );
    assert_eq!(
        store
            .item_selection_groups(&key, &groups)
            .await
            .unwrap()
            .entries,
        [scalar("B")]
    );
    // Disable indexing without deleting a definition that still has live users.
    // Definition admission belongs to the retained read closure too.
    let disabled = store
        .item_mutate(
            &key,
            "disable-category-index",
            None,
            &[ItemMutation::EditProperties {
                item: ItemRef::Id(made.created_items["index-category"].clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(json!(ItemPropertyDefinition {
                        name: "category".into(),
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
    assert_eq!(
        store
            .item_selection_group_lookup_at(&key, &point, &lookup)
            .await
            .unwrap(),
        before_lookup
    );
    current_lookup.expected = ItemReadVersion::from(&disabled.state);
    assert_eq!(
        store
            .item_selection_group_lookup(&key, &current_lookup)
            .await,
        Err(ItemError::PropertyNotIndexed {
            property: "category".into()
        })
    );
    assert!(matches!(
        store
            .item_first_related_at(&key, &point, &current_related)
            .await,
        Err(ItemError::StaleVersion)
    ));
    store.item_release_retained(&retained).await.unwrap();
    assert!(matches!(
        store.item_first_related_at(&key, &point, &related).await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_selection_group_lookup_at(&key, &point, &lookup)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store
            .item_selection_date_groups_at(&key, &point, &calendar)
            .await,
        Err(ItemError::StaleVersion)
    ));
    assert!(matches!(
        store.item_selection_groups_at(&key, &point, &groups).await,
        Err(ItemError::StaleVersion)
    ));
}
