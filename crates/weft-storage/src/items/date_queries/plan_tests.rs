//! Builder contracts run without a database; runtime cases use real projections.
use super::*;

fn selection() -> DateQuery {
    DateQuery {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            order: vec![],
        },
        unit: DateUnitSelector::Identity,
        fields: vec![DateField {
            name: "when".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["instant".into()]),
            civil_path: Some(vec!["civil".into()]),
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        generation: "one".into(),
    }
}
fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "date-plan".into(),
        workspace_id: "query".into(),
    }
}

#[test]
fn group_window_shrinks_against_actual_final_backend_bindings() {
    let mut value = selection();
    value.fields = (0..8)
        .map(|n| DateField {
            name: format!("field-{n}"),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec![format!("ms-{n}")]),
            civil_path: Some(vec![format!("day-{n}")]),
        })
        .collect();
    value.query.predicate = ItemPredicate::And {
        predicates: (0..2)
            .map(|part| {
                ItemFilter {
                    types: vec![],
                    properties: (0..64)
                        .map(|n| ItemPropertyFilter {
                            path: vec![format!("predicate-{}", part * 64 + n)],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(format!("value-{n}")),
                        })
                        .collect(),
                }
                .into()
            })
            .collect(),
    };
    let plan = selection::Selection::new(&QuerySource::current(), &space(), &value).unwrap();
    let buckets: Vec<_> = (2000..2032)
        .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
        .collect();
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let full = sql::groups(&plan, &buckets, ItemSortDirection::Asc, 128).unwrap();
        assert!(matches!(
            graph_queries::require_bindings(backend, &full),
            Err(ItemError::InvalidPage)
        ));
        let small = sql::groups(&plan, &buckets[..1], ItemSortDirection::Asc, 128).unwrap();
        graph_queries::require_bindings(backend, &small).unwrap();
    }
}

#[test]
fn ordinary_groups_do_not_count_or_use_host_date_functions() {
    let plan = selection::Selection::new(&QuerySource::current(), &space(), &selection()).unwrap();
    let buckets = vec![
        plan.calendar
            .bucket(DateGroupKey::Year { year: 2026 })
            .unwrap(),
    ];
    let select = sql::groups(&plan, &buckets, ItemSortDirection::Asc, 10).unwrap();
    for sql in [
        select.to_string(SqliteQueryBuilder),
        select.to_string(PostgresQueryBuilder),
    ] {
        assert!(sql.contains("date_ranges"));
        assert!(sql.contains("EXISTS"));
        assert!(sql.contains("GROUP BY"));
        for forbidden in ["COUNT(", "localtime", "AT TIME ZONE", "strftime", "OFFSET"] {
            assert!(!sql.contains(forbidden), "unexpected {forbidden}");
        }
    }
}

#[test]
fn date_selection_and_final_unit_order_admit_their_own_budgets() {
    let mut value = selection();
    value.fields.clear();
    assert!(selection::Selection::new(&QuerySource::current(), &space(), &value).is_err());
    value = selection();
    value.unit = DateUnitSelector::RelationPath { steps: vec![] };
    assert!(selection::Selection::new(&QuerySource::current(), &space(), &value).is_err());
    value = selection();
    value.query.scope = ItemQueryScope::Children {
        parent: "00000000-0000-4000-8000-000000000001".into(),
        relation: "contains".into(),
    };
    assert!(selection::Selection::new(&QuerySource::current(), &space(), &value).is_err());
    let order = vec![
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc
        };
        5
    ];
    assert!(graph_queries::date_order_query(&order).is_err());
}

#[test]
fn strict_constraint_limit_and_ranges_are_validated_before_execution() {
    let mut value = selection();
    let constraint = DateConstraint {
        field: value.fields[0].clone(),
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::CivilRange {
            start_day: 0,
            end_day: 1,
        },
    };
    value.constraints = vec![constraint.clone(); 4];
    let plan = DateUnitPlan::new(
        &QuerySource::current(),
        &space(),
        &value,
        &DateMemberFilter::All,
    )
    .unwrap();
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        graph_queries::require_bindings(backend, &plan.select()).unwrap();
    }
    value.constraints.push(constraint);
    assert!(matches!(
        DateUnitPlan::new(
            &QuerySource::current(),
            &space(),
            &value,
            &DateMemberFilter::All
        ),
        Err(ItemError::InvalidPage)
    ));
    value.constraints.truncate(1);
    for filter in [
        DateMemberFilter::InstantRange {
            start_ms: 1,
            end_ms: 1,
        },
        DateMemberFilter::CivilRange {
            start_day: 2,
            end_day: 1,
        },
        DateMemberFilter::Group {
            key: DateGroupKey::Day {
                year: 2026,
                month: 2,
                day: 30,
            },
        },
    ] {
        value.constraints[0].filter = filter;
        assert!(
            DateUnitPlan::new(
                &QuerySource::current(),
                &space(),
                &value,
                &DateMemberFilter::All
            )
            .is_err()
        );
    }
}

#[test]
fn fields_require_their_own_source_and_legacy_global_source_is_rejected() {
    let value = selection();
    let encoded = serde_json::to_value(&value).unwrap();
    assert_eq!(
        serde_json::from_value::<DateQuery>(encoded.clone()).unwrap(),
        value
    );
    let mut old_source = encoded.clone();
    old_source["source"] = serde_json::json!({"kind": "unit"});
    assert!(serde_json::from_value::<DateQuery>(old_source).is_err());
    let mut missing_source = encoded.clone();
    missing_source["fields"][0]
        .as_object_mut()
        .unwrap()
        .remove("source");
    assert!(serde_json::from_value::<DateQuery>(missing_source).is_err());
    let mut missing_constraints = encoded;
    missing_constraints
        .as_object_mut()
        .unwrap()
        .remove("constraints");
    assert!(serde_json::from_value::<DateQuery>(missing_constraints).is_err());
}

#[test]
fn unit_adapter_identity_ignores_matching_order_but_binds_strict_membership() {
    let mut value = selection();
    value.constraints.push(DateConstraint {
        field: value.fields[0].clone(),
        reduce: DateSourceReduce::Earliest,
        filter: DateMemberFilter::CivilRange {
            start_day: 0,
            end_day: 730,
        },
    });
    let filter = DateMemberFilter::Group {
        key: DateGroupKey::Year { year: 1970 },
    };
    let plan = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter).unwrap();
    value.query.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    }];
    let reordered = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter).unwrap();
    assert_eq!(
        plan.normalized_fingerprint(),
        reordered.normalized_fingerprint()
    );
    value.constraints[0].reduce = DateSourceReduce::Latest;
    let changed = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter).unwrap();
    assert_ne!(
        plan.normalized_fingerprint(),
        changed.normalized_fingerprint()
    );
    let other_filter = DateUnitPlan::new(
        &QuerySource::current(),
        &space(),
        &value,
        &DateMemberFilter::All,
    )
    .unwrap();
    assert_ne!(
        changed.normalized_fingerprint(),
        other_filter.normalized_fingerprint()
    );
}

#[test]
fn calendar_ranges_share_bounded_sql_for_millennia_and_one_sided_filters() {
    let start = calendar::epoch_day(calendar::date(2026, 6, 1).unwrap()).unwrap();
    let mut value = selection();
    value.group_tz = DateTimeZone::Named {
        name: "America/New_York".into(),
    };
    let ranges = [
        DateMemberFilter::CalendarRange {
            start_day: Some(start),
            end_day: Some(start + 10),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(start),
            end_day: Some(calendar::epoch_day(calendar::date(9999, 12, 30).unwrap()).unwrap()),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(start),
            end_day: None,
        },
        DateMemberFilter::CalendarRange {
            start_day: None,
            end_day: Some(start),
        },
    ];
    value.constraints = vec![
        DateConstraint {
            field: value.fields[0].clone(),
            reduce: DateSourceReduce::Earliest,
            filter: ranges[2].clone(),
        };
        4
    ];
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let mut counts = vec![];
        for range in &ranges {
            let plan = DateUnitPlan::new(&QuerySource::current(), &space(), &value, range).unwrap();
            let select = plan.select();
            graph_queries::require_bindings(backend, &select).unwrap();
            let (sql, values) = match backend {
                DbBackend::Sqlite => select.build(SqliteQueryBuilder),
                DbBackend::Postgres => select.build(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            counts.push(values.0.len());
            assert!(sql.contains(" OR "));
            for forbidden in ["strftime", "AT TIME ZONE", "localtime", "OFFSET"] {
                assert!(!sql.contains(forbidden));
            }
        }
        assert!(
            counts.iter().all(|count| *count == counts[0]),
            "SQL size must depend on boundary discontinuities, not years in the range"
        );
    }
    // Fully composed date constraints still share the final 900-bind budget
    // with canonical predicates; a valid raw tree does not waive that limit.
    value.query.predicate = ItemPredicate::And {
        predicates: (0..2)
            .map(|part| {
                ItemFilter {
                    types: vec![],
                    properties: (0..64)
                        .map(|n| ItemPropertyFilter {
                            path: vec![format!("property-{}", part * 64 + n)],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Integer(n),
                        })
                        .collect(),
                }
                .into()
            })
            .collect(),
    };
    value.fields = (0..8)
        .map(|n| DateField {
            name: format!("field-{n}"),
            ..value.fields[0].clone()
        })
        .collect();
    let plan = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &ranges[2]).unwrap();
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        assert!(matches!(
            graph_queries::require_bindings(backend, &plan.select()),
            Err(ItemError::InvalidPage)
        ));
    }
}

#[test]
fn calendar_range_serialization_validation_and_context_are_explicit() {
    let filter = DateMemberFilter::CalendarRange {
        start_day: Some(20605),
        end_day: None,
    };
    let wire = serde_json::json!({"kind": "calendar_range", "start_day": 20605, "end_day": null});
    assert_eq!(serde_json::to_value(&filter).unwrap(), wire);
    assert_eq!(
        serde_json::from_value::<DateMemberFilter>(wire).unwrap(),
        filter
    );
    let mut value = selection();
    let plan = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter).unwrap();
    let changed = DateUnitPlan::new(
        &QuerySource::current(),
        &space(),
        &value,
        &DateMemberFilter::CalendarRange {
            start_day: Some(20606),
            end_day: None,
        },
    )
    .unwrap();
    assert_ne!(
        plan.normalized_fingerprint(),
        changed.normalized_fingerprint()
    );
    value.group_tz = DateTimeZone::Named {
        name: "Asia/Shanghai".into(),
    };
    let changed = DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter).unwrap();
    assert_ne!(
        plan.normalized_fingerprint(),
        changed.normalized_fingerprint()
    );
    for filter in [
        DateMemberFilter::CalendarRange {
            start_day: None,
            end_day: None,
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(1),
            end_day: Some(1),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(2),
            end_day: Some(1),
        },
        DateMemberFilter::CalendarRange {
            start_day: Some(i64::MIN),
            end_day: None,
        },
    ] {
        assert!(matches!(
            DateUnitPlan::new(&QuerySource::current(), &space(), &value, &filter),
            Err(ItemError::InvalidPage)
        ));
        value.constraints = vec![DateConstraint {
            field: value.fields[0].clone(),
            reduce: DateSourceReduce::Earliest,
            filter,
        }];
        assert!(matches!(
            DateUnitPlan::new(
                &QuerySource::current(),
                &space(),
                &value,
                &DateMemberFilter::All
            ),
            Err(ItemError::InvalidPage)
        ));
        value.constraints.clear();
    }
}
