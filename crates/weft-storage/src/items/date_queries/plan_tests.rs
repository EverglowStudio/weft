//! Builder contracts; the parameter budget uses a real resolved space.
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
fn item_helpers_keep_one_uuid_column_with_private_local_keys_inside() {
    let input = QuerySource::current();
    let key = space();
    let plan = DateUnitPlan::new(&input, &key, &selection(), &DateMemberFilter::All).unwrap();
    let selected = plan.select();
    let candidates = plan.candidate_units().unwrap();
    for (selected, candidates) in [
        (
            selected.to_string(SqliteQueryBuilder),
            candidates.to_string(SqliteQueryBuilder),
        ),
        (
            selected.to_string(PostgresQueryBuilder),
            candidates.to_string(PostgresQueryBuilder),
        ),
    ] {
        assert!(
            selected.contains(") SELECT \"u\".\"unit_id\" AS \"unit_id\" FROM \"date_units\""),
            "{selected}"
        );
        assert!(
            candidates.contains(") SELECT \"unit_id\" FROM \"date_candidate_units\""),
            "{candidates}"
        );
        for sql in [&selected, &candidates] {
            assert!(sql.contains("\"i\".\"local_id\" AS \"unit_key\""), "{sql}");
            assert!(!sql.contains("\"owner_id\""), "{sql}");
        }
    }
    assert_eq!(UnitKey::Item.keys(), ["unit_id"]);
    assert_eq!(UnitKey::Item.columns(), ["unit_id"]);
}

#[tokio::test]
async fn group_window_shrinks_against_actual_final_backend_bindings() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    let tx = crate::items::persistence::begin(&store).await.unwrap();
    crate::items::persistence::lock_space(&tx, &key)
        .await
        .unwrap();
    crate::items::physical_keys::ensure_space(&tx, &key)
        .await
        .unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    assert!(input.is_resolved());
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
    let plan = selection::Selection::new(&input, &key, &value).unwrap();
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
        let bindings = match backend {
            DbBackend::Sqlite => small.build(SqliteQueryBuilder).1.0.len(),
            DbBackend::Postgres => small.build(PostgresQueryBuilder).1.0.len(),
            _ => unreachable!(),
        };
        assert!(
            graph_queries::require_bindings(backend, &small).is_ok(),
            "resolved {backend:?} plan has {bindings} bindings"
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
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

#[test]
fn single_unit_path_selects_native_time_without_rank_or_distinct() {
    for civil in [false, true] {
        for reduce in [
            DateSourceReduce::Earliest,
            DateSourceReduce::Latest,
            DateSourceReduce::AnyInRange,
        ] {
            let mut value = selection();
            value.reduce = reduce;
            if civil {
                value.fields[0].instant_path = None;
            } else {
                value.fields[0].civil_path = None;
            }
            value.constraints.push(DateConstraint {
                field: value.fields[0].clone(),
                reduce,
                filter: DateMemberFilter::CalendarRange {
                    start_day: Some(0),
                    end_day: Some(1),
                },
            });
            let plan =
                selection::Selection::new(&QuerySource::current(), &space(), &value).unwrap();
            let select = plan.finish(sql::member_ids(&plan, &DateMemberFilter::All).unwrap());
            for sql in [
                select.to_string(SqliteQueryBuilder),
                select.to_string(PostgresQueryBuilder),
            ] {
                for required in [
                    "date_selected",
                    "date_constraint_0_selected",
                    "weft_item_time",
                ] {
                    assert!(sql.contains(required), "{required}: {sql}");
                }
                for forbidden in ["_raw", "_ranked", "DENSE_RANK", "SELECT DISTINCT"] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
                let family = i32::from(civil);
                assert!(sql.contains(&format!("{family} AS \"priority\"")));
                assert!(sql.contains(&format!("{family} AS \"family\"")));
                assert!(sql.contains("\"dt\".\"time_key\" AS \"time_key\""));
            }
        }
    }
}

#[test]
fn single_unit_path_keeps_completed_page_and_correlated_point_lookups() {
    let input = QuerySource::current();
    let key = space();
    let mut value = selection();
    value.fields[0].civil_path = None;
    let plan = selection::Selection::new(&input, &key, &value).unwrap();
    let ordering = graph_queries::DateOrdering::new(
        graph_queries::date_order_query(&[]).unwrap(),
        "single-unit-page".into(),
        "",
    )
    .unwrap();
    let page = sql::members(
        &input,
        &key,
        &plan,
        &DateMemberFilter::All,
        &ordering,
        DbBackend::Sqlite,
        2,
    )
    .unwrap();
    let date = DateUnitPlan::new(&input, &key, &value, &DateMemberFilter::All).unwrap();
    let correlated = date
        .correlated(
            Expr::val(vec![1_u8; 16]),
            &GroupCorrelation {
                selector: ItemGroupSelector::Property {
                    source: DateSourceSelector::Unit,
                    path: vec!["tag".into()],
                },
                value: GroupValue::Missing,
            },
        )
        .unwrap();
    for sql in [
        page.to_string(SqliteQueryBuilder),
        page.to_string(PostgresQueryBuilder),
    ] {
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(sql.contains("\"date_member_page\" AS MATERIALIZED"));
        assert!(sql.contains("LIMIT 3"));
        assert!(sql.contains("FROM \"date_member_page\" AS \"du\" CROSS JOIN"));
        assert!(sql.contains("FROM \"date_member_owners_0\" AS \"do\" CROSS JOIN"));
        assert!(!sql.contains("date_member_ranked"));
        assert!(!sql.contains("DENSE_RANK"));
    }
    for sql in [
        correlated.to_string(SqliteQueryBuilder),
        correlated.to_string(PostgresQueryBuilder),
    ] {
        assert!(sql.contains("FROM \"date_units\" AS \"du\" CROSS JOIN"));
        assert!(sql.contains("FROM \"date_owners_0\" AS \"do\" CROSS JOIN"));
        assert!(sql.contains("source_group_property"));
        assert!(!sql.contains("DENSE_RANK"));
    }
}

#[test]
fn multiple_fields_families_related_and_assertion_units_keep_ranking() {
    let input = QuerySource::current();
    let key = space();
    let dual = selection();
    let mut single = dual.clone();
    single.fields[0].civil_path = None;
    let mut multiple = single.clone();
    let mut second = single.fields[0].clone();
    second.name = "second".into();
    multiple.fields.push(second);
    let step = DateRelationStep {
        relation: "source".into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    };
    let mut related = single.clone();
    related.fields[0].source = DateSourceSelector::Related {
        steps: vec![step.clone()],
        owner: DateSourceOwner::Target,
    };
    let mut plans: Vec<_> = [dual, multiple, related]
        .iter()
        .map(|value| selection::Selection::new(&input, &key, value).unwrap())
        .collect();
    let mut units = Query::select();
    for name in ["unit_id", "assertion_edge_id", "assertion_target_id"] {
        units.expr_as(Expr::val(vec![1_u8; 16]), Alias::new(name));
    }
    // AnchorItem normalizes to Unit, but its assertion witness must still rank.
    single.fields[0].source = DateSourceSelector::AssertionOwner {
        owner: AssertionOwner::AnchorItem,
    };
    plans.push(
        selection::Selection::assertions(
            &input,
            &key,
            &ItemAssertionDates {
                fields: single.fields,
                reduce: DateSourceReduce::AnyInRange,
                constraints: vec![],
                group_tz: single.group_tz,
                filter: DateMemberFilter::All,
            },
            units,
            UnitKey::Assertion { steps: vec![step] },
            vec![],
        )
        .unwrap(),
    );
    for plan in plans {
        let select = plan.finish(sql::member_ids(&plan, &DateMemberFilter::All).unwrap());
        for sql in [
            select.to_string(SqliteQueryBuilder),
            select.to_string(PostgresQueryBuilder),
        ] {
            for required in ["date_raw", "date_ranked", "DENSE_RANK", "SELECT DISTINCT"] {
                assert!(sql.contains(required), "{required}: {sql}");
            }
        }
    }
}

// Frozen pre-candidate member builder/decoder for full-page Store parity.
// Only the builder receiver and private owner-key payload are adapted here.
#[cfg(not(target_arch = "wasm32"))]
mod unit_unknown {
    use super::sql::member_ids;
    use super::*;
    use serde_json::{Value, json};
    use std::collections::BTreeSet;

    fn old_members(
        input: &QuerySource,
        key: &ItemSpaceKey,
        plan: &selection::Selection,
        filter: &DateMemberFilter,
        ordering: &graph_queries::DateOrdering,
        backend: DbBackend,
        limit: u32,
    ) -> ItemResult<SelectStatement> {
        let mut page = member_ids(plan, filter)?;
        // Keep the admitted units ahead of this summary lookup in SQLite. Flattening
        // must not move a resumed Item range ahead of the selective candidate driver.
        page.clear_selects()
            .cross_join(input.table_as(QueryTable::Item, "i"))
            .cond_where(
                Cond::all()
                    .add(input.scope(key, "i"))
                    .add(col("i", "item_id").eq(col("u", "unit_id")))
                    .add(col("i", "alive").eq(true)),
            );
        if matches!(plan.unit_key, UnitKey::Item) {
            // Mirror the shared summary lookup while retaining global membership.
            page.and_where(col("i", "local_id").eq(col("u", "unit_key")));
        }
        let summary_columns = [
            "item_id",
            "kind",
            "types",
            "title",
            "file_hash",
            "file_size",
            "media_type",
            "alive",
        ];
        for column in summary_columns
            .into_iter()
            .chain(["space_id", "local_id", "title_sort"])
        {
            page.expr_as(col("i", column), Alias::new(column));
        }
        plan.unit_key.project(&mut page, "u", true);
        page.expr_as(col("i", "local_id"), Alias::new("unit_key"));
        page.order_by((Alias::new("u"), Alias::new("unit_id")), Order::Asc)
            .limit(u64::from(limit) + 1);
        ordering.apply(input, &mut page, key, backend)?;
        let mut with = plan.with_member_page(input, key, filter, page, None)?;

        // AnyInRange may select several dates, but all have the same priority for
        // a complete unit key. Collapse them before joining the bounded Item page.
        let mut priorities = Query::select();
        plan.unit_key.project(&mut priorities, "d", false);
        priorities
            .expr(col("d", "priority"))
            .from_as(Alias::new("date_member_selected"), Alias::new("d"))
            .distinct();
        with.cte(
            selection::cte("date_member_priorities", priorities)
                .materialized(true)
                .to_owned(),
        );

        let mut select = Query::select();
        select
            .from_as(Alias::new("date_member_page"), Alias::new("i"))
            .join_as(
                JoinType::LeftJoin,
                Alias::new("date_member_priorities"),
                Alias::new("d"),
                plan.unit_key.equal("d", "i"),
            );
        for column in summary_columns {
            select.expr_as(col("i", column), Alias::new(column));
        }
        select
            .expr_as(col("d", "priority"), Alias::new("date_priority"))
            .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
        // Restore explicit output order after the join using the existing ordering
        // and cursor engine. Its inputs now contain at most limit+1 admitted units.
        ordering.apply(input, &mut select, key, backend)?;
        Ok(select.with_cte(with).to_owned())
    }

    async fn old_page(
        store: &Store,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateMemberRequest,
    ) -> ItemResult<DateMemberPage> {
        page_limit(request.limit)?;
        let order_query = graph_queries::date_order_query(&request.order)?;
        let tx = store.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, &request.selection)?;
            plan.admit(&tx, key, &input).await?;
            graph_schema::require_value_indexes_at(&tx, key, &order_query, &input).await?;
            let binding = fingerprint(
                key,
                &plan,
                &("members", &request.filter, &order_query.order),
            )?;
            let binding = queries::read_point_binding(point, &binding)?;
            let mut cursor = member_cursor(&request.after, binding, stamp(&input)?)?;
            let ordering = graph_queries::DateOrdering::new(
                order_query,
                cursor.binding.clone(),
                &cursor.order_cursor,
            )?;
            let select = old_members(
                &input,
                key,
                &plan,
                &request.filter,
                &ordering,
                tx.get_database_backend(),
                request.limit,
            )?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let mut rows = if cursor.done {
                vec![]
            } else {
                db!(tx.query_all(&select))?
            };
            let has_more = rows.len() > request.limit as usize;
            rows.truncate(request.limit as usize);
            let mut entries = Vec::with_capacity(rows.len());
            for row in rows {
                let item = queries::summary(&row)?;
                cursor.order_cursor = ordering.encode(&row, &item)?;
                let priority: Option<i32> = row.try_get("", "date_priority")?;
                let (field_used, family) = if let Some(priority) = priority {
                    let index = usize::try_from(priority).map_err(|_| ItemError::Schema)?;
                    let field = plan.value.fields.get(index / 2).ok_or(ItemError::Schema)?;
                    (
                        Some(field.name.clone()),
                        Some(if index % 2 == 0 {
                            DateFamily::Instant
                        } else {
                            DateFamily::Civil
                        }),
                    )
                } else {
                    (None, None)
                };
                entries.push(DateMember {
                    item,
                    field_used,
                    family,
                });
            }
            cursor.done = !has_more;
            Ok(DateMemberPage {
                entries,
                through: encode(&cursor)?,
                has_more,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    // Freeze the pre-count-candidate builder and decoder for full DateCount parity.
    fn old_count_sql(
        plan: &selection::Selection,
        request: &DateCountRequest,
    ) -> ItemResult<SelectStatement> {
        let mut units = member_ids(plan, &request.filter)?;
        if let DateCountMode::Threshold { threshold } = request.mode {
            units.limit(u64::from(threshold) + 1);
        }
        Ok(plan.finish(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from_subquery(units, Alias::new("count_units"))
                .to_owned(),
        ))
    }

    async fn old_count(
        store: &Store,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateCountRequest,
    ) -> ItemResult<DateCount> {
        let tx = store.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, &request.selection)?;
            let select = old_count_sql(&plan, request)?;
            plan.admit(&tx, key, &input).await?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let row = db!(tx.query_one(&select))?.ok_or(ItemError::Schema)?;
            let value: i64 = row.try_get("", "n")?;
            let value = u64::try_from(value).map_err(|_| ItemError::Schema)?;
            Ok(DateCount {
                value,
                exact: match request.mode {
                    DateCountMode::Exact => true,
                    DateCountMode::Threshold { threshold } => value <= u64::from(threshold),
                },
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    fn count_request(member: &DateMemberRequest, mode: DateCountMode) -> DateCountRequest {
        DateCountRequest {
            selection: member.selection.clone(),
            filter: member.filter.clone(),
            mode,
        }
    }

    async fn parity_counts(
        store: &Store,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        member: &DateMemberRequest,
        expected: u64,
    ) {
        let n = u32::try_from(expected).unwrap();
        let thresholds = BTreeSet::from([0, 1, n.saturating_sub(1), n, n + 1, u32::MAX]);
        for mode in std::iter::once(DateCountMode::Exact).chain(
            thresholds
                .into_iter()
                .map(|threshold| DateCountMode::Threshold { threshold }),
        ) {
            let request = count_request(member, mode);
            let wanted = match mode {
                DateCountMode::Exact => DateCount {
                    value: expected,
                    exact: true,
                },
                DateCountMode::Threshold { threshold } => DateCount {
                    value: std::cmp::min(expected, u64::from(threshold) + 1),
                    exact: expected <= u64::from(threshold),
                },
            };
            let old = old_count(store, key, point, &request).await.unwrap();
            let actual = store
                .item_date_count_at(key, point, &request)
                .await
                .unwrap();
            assert_eq!(
                old, wanted,
                "source fixture oracle for the frozen Count builder"
            );
            assert_eq!(actual, old, "complete DateCount: value and exact");
            if mode == DateCountMode::Exact {
                assert!(
                    !store
                        .item_date_explain_at(key, point, &DateExplainRequest::Count { request },)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }

    fn unchanged_count_sql(
        input: &QuerySource,
        key: &ItemSpaceKey,
        plan: &selection::Selection,
        filter: &DateMemberFilter,
    ) {
        for mode in [
            DateCountMode::Exact,
            DateCountMode::Threshold { threshold: 2 },
        ] {
            let request = DateCountRequest {
                selection: plan.value.clone(),
                filter: filter.clone(),
                mode,
            };
            let old = old_count_sql(plan, &request).unwrap();
            let actual = sql::count(input, key, plan, &request).unwrap();
            assert_eq!(
                actual.to_string(SqliteQueryBuilder),
                old.to_string(SqliteQueryBuilder)
            );
            assert_eq!(
                actual.to_string(PostgresQueryBuilder),
                old.to_string(PostgresQueryBuilder)
            );
        }
    }

    fn unknown() -> DateMemberFilter {
        DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        }
    }

    fn known_filters() -> [DateMemberFilter; 2] {
        [
            DateMemberFilter::Group {
                key: DateGroupKey::Day {
                    year: 1970,
                    month: 1,
                    day: 1,
                },
            },
            DateMemberFilter::CalendarRange {
                start_day: Some(0),
                end_day: Some(1),
            },
        ]
    }

    fn request(civil: bool) -> DateMemberRequest {
        let mut value = super::selection();
        value.query.predicate = ItemFilter {
            types: vec!["work".into()],
            properties: vec![],
        }
        .into();
        value.fields[0].instant_path = (!civil).then(|| vec!["nested".into(), "when".into()]);
        value.fields[0].civil_path = civil.then(|| vec!["nested".into(), "when".into()]);
        DateMemberRequest {
            selection: value,
            filter: unknown(),
            order: vec![],
            after: String::new(),
            limit: 2,
        }
    }

    fn create(name: &str, kind: &str, properties: Value) -> ItemMutation {
        ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::Metadata,
            types: vec![kind.into()],
            title: name.into(),
            properties: serde_json::from_value(properties).unwrap(),
            file: None,
        }
    }

    fn definition(enabled: bool) -> Value {
        serde_json::to_value(ItemPropertyDefinition {
            name: "nested".into(),
            value_index: enabled,
            value_type: ItemSchemaValueType::Any,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        })
        .unwrap()
    }

    async fn parity_pages(
        store: &Store,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        mut request: DateMemberRequest,
    ) -> Vec<DateMemberPage> {
        let mut pages = Vec::new();
        // Also finish the 4097-owner sentinel fixture at the public 128-row page size.
        for _ in 0..34 {
            let old = old_page(store, key, point, &request).await.unwrap();
            let actual = store
                .item_date_members_at(key, point, &request)
                .await
                .unwrap();
            assert_eq!(
                actual, old,
                "whole page: entries, annotations, through and has_more"
            );
            let more = actual.has_more;
            if more {
                assert_ne!(actual.through, request.after);
            }
            request.after = actual.through.clone();
            pages.push(actual);
            if !more {
                let ended = store
                    .item_date_members_at(key, point, &request)
                    .await
                    .unwrap();
                assert_eq!(ended, old_page(store, key, point, &request).await.unwrap());
                assert!(ended.entries.is_empty());
                assert!(!ended.has_more);
                assert_eq!(ended.through, request.after);
                return pages;
            }
        }
        panic!("bounded date fixture did not finish");
    }

    fn titles(pages: &[DateMemberPage]) -> BTreeSet<&str> {
        pages
            .iter()
            .flat_map(|page| &page.entries)
            .map(|entry| entry.item.title.as_str())
            .collect()
    }

    async fn contract(store: &Store, civil: bool) {
        let key = ItemSpaceKey {
            app_id: "unit-unknown-parity".into(),
            workspace_id: uuid::Uuid::new_v4().to_string(),
        };
        let request = request(civil);
        // Admission remains mandatory even for the specialized Unknown predicate.
        for result in [
            store.item_date_members(&key, &request).await,
            old_page(store, &key, &ItemReadPoint::Current, &request).await,
        ] {
            assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
        }
        let no_index = count_request(&request, DateCountMode::Exact);
        for result in [
            store.item_date_count(&key, &no_index).await,
            old_count(store, &key, &ItemReadPoint::Current, &no_index).await,
        ] {
            assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
        }
        let (lo, hi) = if civil {
            (
                calendar::epoch_day(jiff::civil::Date::MIN).unwrap(),
                calendar::epoch_day(jiff::civil::Date::MAX).unwrap(),
            )
        } else {
            (
                jiff::Timestamp::MIN.as_millisecond(),
                jiff::Timestamp::MAX.as_millisecond(),
            )
        };
        let mut seed = vec![
            create(
                "definition",
                PROPERTY_SCHEMA_TYPE,
                json!({SCHEMA_DEFINITION_PROPERTY: definition(true)}),
            ),
            create(
                "missing",
                "work",
                json!({"other": {"when": 0}, "nested": {"other": 0}}),
            ),
            create("excluded", "other-type", json!({})),
        ];
        for (name, value) in [
            ("known", json!(0)),
            ("known-next", json!(1)),
            ("before-epoch", json!(-1)),
            ("day-end", json!(if civil { 1 } else { 86_400_000 })),
            ("local-start", json!(if civil { 0 } else { -50_400_000 })),
            ("local-before", json!(if civil { -1 } else { -50_400_001 })),
            ("local-end", json!(if civil { 1 } else { 36_000_000 })),
            ("local-last", json!(if civil { 0 } else { 35_999_999 })),
            ("utc-last", json!(if civil { 0 } else { 86_399_999 })),
            ("array", json!([2, 0, 1, "0", null])),
            ("minimum", json!(lo)),
            ("maximum", json!(hi)),
            ("below-minimum", json!(lo - 1)),
            ("above-maximum", json!(hi + 1)),
            ("i64-min", json!(i64::MIN)),
            ("i64-max", json!(i64::MAX)),
            ("null", Value::Null),
            ("text", json!("1970-01-01T00:00:00Z")),
            ("bool", json!(true)),
            ("fraction", json!(0.5)),
            ("unsigned", json!(u64::MAX)),
            ("empty-array", json!([])),
            ("empty-object", json!({})),
        ] {
            seed.push(create(name, "work", json!({"nested": {"when": value}})));
        }
        // The definition and other-type control are the only non-Work creates.
        let expected_all = u64::try_from(seed.len() - 2).unwrap();
        let made = store.item_mutate(&key, "seed", None, &seed).await.unwrap();
        let expected_unknown = BTreeSet::from([
            "missing",
            "null",
            "text",
            "bool",
            "fraction",
            "unsigned",
            "empty-array",
            "empty-object",
        ]);
        for zone in [
            DateTimeZone::Named { name: "UTC".into() },
            DateTimeZone::Fixed { seconds: 14 * 3600 },
        ] {
            for reduce in [
                DateSourceReduce::Earliest,
                DateSourceReduce::Latest,
                DateSourceReduce::AnyInRange,
            ] {
                let mut counted = request.clone();
                counted.selection.group_tz = zone.clone();
                counted.selection.reduce = reduce;
                parity_counts(
                    store,
                    &key,
                    &ItemReadPoint::Current,
                    &counted,
                    expected_unknown.len() as u64,
                )
                .await;
                for order in [
                    vec![],
                    vec![ItemQueryOrder::Title {
                        direction: ItemSortDirection::Desc,
                    }],
                ] {
                    let mut check = request.clone();
                    check.selection.group_tz = zone.clone();
                    check.selection.reduce = reduce;
                    check.order = order;
                    let pages = parity_pages(store, &key, &ItemReadPoint::Current, check).await;
                    assert!(pages.len() > 1, "exercise first and continuation pages");
                    assert_eq!(titles(&pages), expected_unknown);
                    assert!(
                        pages
                            .iter()
                            .flat_map(|page| &page.entries)
                            .all(|entry| entry.field_used.is_none() && entry.family.is_none())
                    );
                }
            }
            // Day and CalendarRange use the same UTC/local civil boundaries.
            // Native i64 values outside these ranges must not become members.
            let local = matches!(&zone, DateTimeZone::Fixed { .. });
            let expected = if civil {
                BTreeSet::from(["known", "array", "local-start", "local-last", "utc-last"])
            } else if local {
                BTreeSet::from([
                    "known",
                    "known-next",
                    "array",
                    "before-epoch",
                    "local-start",
                    "local-last",
                ])
            } else {
                BTreeSet::from([
                    "known",
                    "known-next",
                    "array",
                    "local-end",
                    "local-last",
                    "utc-last",
                ])
            };
            for filter in known_filters() {
                let mut known = request.clone();
                known.selection.group_tz = zone.clone();
                known.filter = filter;
                for reduce in [
                    DateSourceReduce::Earliest,
                    DateSourceReduce::Latest,
                    DateSourceReduce::AnyInRange,
                ] {
                    known.selection.reduce = reduce;
                    for order in [
                        vec![],
                        vec![ItemQueryOrder::Title {
                            direction: ItemSortDirection::Desc,
                        }],
                    ] {
                        known.order = order;
                        let pages =
                            parity_pages(store, &key, &ItemReadPoint::Current, known.clone()).await;
                        assert!(pages.len() > 1, "Known first and continuation pages");
                        assert_eq!(titles(&pages), expected);
                    }
                    parity_counts(
                        store,
                        &key,
                        &ItemReadPoint::Current,
                        &known,
                        expected.len() as u64,
                    )
                    .await;
                }
            }
        }
        // Open UTC ranges include supported extrema, but not adjacent out-of-range
        // or arbitrary native i64 values. The fixture oracle is independent of SQL.
        for (filter, expected) in [
            (
                DateMemberFilter::CalendarRange {
                    start_day: None,
                    end_day: Some(0),
                },
                if civil {
                    BTreeSet::from(["before-epoch", "local-before", "minimum"])
                } else {
                    BTreeSet::from(["before-epoch", "local-before", "local-start", "minimum"])
                },
            ),
            (
                DateMemberFilter::CalendarRange {
                    start_day: Some(1),
                    end_day: None,
                },
                if civil {
                    BTreeSet::from(["known-next", "day-end", "local-end", "maximum"])
                } else {
                    BTreeSet::from(["day-end", "maximum"])
                },
            ),
        ] {
            let mut known = request.clone();
            known.filter = filter;
            let pages = parity_pages(store, &key, &ItemReadPoint::Current, known.clone()).await;
            assert_eq!(titles(&pages), expected);
            parity_counts(
                store,
                &key,
                &ItemReadPoint::Current,
                &known,
                expected.len() as u64,
            )
            .await;
        }
        let mut empty = request.clone();
        empty.selection.query.predicate = ItemFilter {
            types: vec!["no-count-work".into()],
            properties: vec![],
        }
        .into();
        parity_counts(store, &key, &ItemReadPoint::Current, &empty, 0).await;
        for filter in known_filters() {
            empty.filter = filter;
            parity_counts(store, &key, &ItemReadPoint::Current, &empty, 0).await;
            let pages = parity_pages(store, &key, &ItemReadPoint::Current, empty.clone()).await;
            assert!(titles(&pages).is_empty());
        }
        let mut all = request.clone();
        all.filter = DateMemberFilter::All;
        parity_counts(store, &key, &ItemReadPoint::Current, &all, expected_all).await;
        let all_pages = parity_pages(store, &key, &ItemReadPoint::Current, all).await;
        for entry in all_pages.iter().flat_map(|page| &page.entries) {
            let known = !expected_unknown.contains(entry.item.title.as_str());
            assert_eq!(entry.field_used.as_deref(), known.then_some("when"));
            assert_eq!(
                entry.family,
                known.then_some(if civil {
                    DateFamily::Civil
                } else {
                    DateFamily::Instant
                })
            );
        }
        // The existing calendar-group API rejects unsupported extrema. The member
        // specialization must neither turn these values into Unknown nor bypass it.
        let group = DateGroupRequest {
            selection: request.selection.clone(),
            granularity: DateGranularity::Year,
            parent: None,
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 2,
        };
        assert!(matches!(
            store.item_date_groups(&key, &group).await,
            Err(ItemError::InvalidPage)
        ));
        let mut invalid = request.clone();
        invalid.filter = if civil {
            DateMemberFilter::CivilRange {
                start_day: lo - 1,
                end_day: hi,
            }
        } else {
            DateMemberFilter::InstantRange {
                start_ms: lo - 1,
                end_ms: hi,
            }
        };
        for result in [
            store.item_date_members(&key, &invalid).await,
            old_page(store, &key, &ItemReadPoint::Current, &invalid).await,
        ] {
            assert!(matches!(result, Err(ItemError::InvalidPage)));
        }
        let invalid_count = count_request(&invalid, DateCountMode::Exact);
        for result in [
            store.item_date_count(&key, &invalid_count).await,
            old_count(store, &key, &ItemReadPoint::Current, &invalid_count).await,
        ] {
            assert!(matches!(result, Err(ItemError::InvalidPage)));
        }
        for filter in [
            DateMemberFilter::Group {
                key: DateGroupKey::Day {
                    year: 2020,
                    month: 2,
                    day: 30,
                },
            },
            DateMemberFilter::CalendarRange {
                start_day: Some(1),
                end_day: Some(1),
            },
            DateMemberFilter::CalendarRange {
                start_day: None,
                end_day: None,
            },
        ] {
            invalid.filter = filter;
            for result in [
                store.item_date_members(&key, &invalid).await,
                old_page(store, &key, &ItemReadPoint::Current, &invalid).await,
            ] {
                assert!(matches!(result, Err(ItemError::InvalidPage)));
            }
            let count = count_request(&invalid, DateCountMode::Exact);
            for result in [
                store.item_date_count(&key, &count).await,
                old_count(store, &key, &ItemReadPoint::Current, &count).await,
            ] {
                assert!(matches!(result, Err(ItemError::InvalidPage)));
            }
        }
        let retained = store.item_retain_current(&key, "old").await.unwrap();
        let point = ItemReadPoint::Retained(retained.clone());
        let old_pages = parity_pages(store, &key, &point, request.clone()).await;
        parity_counts(store, &key, &point, &request, expected_unknown.len() as u64).await;
        let mut retained_known = Vec::new();
        for filter in known_filters() {
            let mut known = request.clone();
            known.filter = filter;
            let pages = parity_pages(store, &key, &point, known.clone()).await;
            parity_counts(store, &key, &point, &known, titles(&pages).len() as u64).await;
            retained_known.push((known, pages));
        }
        let change = |name: &str, value: Value| ItemMutation::SetProperty {
            item: ItemRef::Id(made.created_items[name].clone()),
            key: "nested".into(),
            value: Some(value),
        };
        store
            .item_mutate(
                &key,
                "change",
                None,
                &[
                    change("known", json!({"when": null})),
                    change("missing", json!({"when": 0})),
                    change("null", json!({"when": 1})),
                ],
            )
            .await
            .unwrap();
        // Changed Time rows now need history; unchanged rows still come from Current.
        assert_eq!(
            parity_pages(store, &key, &point, request.clone()).await,
            old_pages
        );
        for (known, pages) in &retained_known {
            assert_eq!(
                parity_pages(store, &key, &point, known.clone()).await,
                *pages
            );
            parity_counts(store, &key, &point, known, titles(pages).len() as u64).await;
            let current = parity_pages(store, &key, &ItemReadPoint::Current, known.clone()).await;
            let mut expected = titles(pages);
            expected.remove("known");
            expected.insert("missing");
            if !civil {
                expected.insert("null");
            }
            assert_eq!(titles(&current), expected);
            parity_counts(
                store,
                &key,
                &ItemReadPoint::Current,
                known,
                expected.len() as u64,
            )
            .await;
        }
        let current = parity_pages(store, &key, &ItemReadPoint::Current, request.clone()).await;
        let mut changed_unknown = expected_unknown.clone();
        changed_unknown.remove("missing");
        changed_unknown.remove("null");
        changed_unknown.insert("known");
        assert_eq!(titles(&current), changed_unknown);
        parity_counts(store, &key, &point, &request, expected_unknown.len() as u64).await;
        parity_counts(
            store,
            &key,
            &ItemReadPoint::Current,
            &request,
            changed_unknown.len() as u64,
        )
        .await;
        store
            .item_mutate(
                &key,
                "disable-index",
                None,
                &[ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["definition"].clone()),
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: Some(definition(false)),
                }],
            )
            .await
            .unwrap();
        for result in [
            store.item_date_members(&key, &request).await,
            old_page(store, &key, &ItemReadPoint::Current, &request).await,
        ] {
            assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
        }
        assert_eq!(
            parity_pages(store, &key, &point, request.clone()).await,
            old_pages
        );
        let counted = count_request(&request, DateCountMode::Exact);
        for result in [
            store.item_date_count(&key, &counted).await,
            old_count(store, &key, &ItemReadPoint::Current, &counted).await,
        ] {
            assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
        }
        parity_counts(store, &key, &point, &request, expected_unknown.len() as u64).await;
        for (known, pages) in &retained_known {
            for result in [
                store.item_date_members(&key, known).await,
                old_page(store, &key, &ItemReadPoint::Current, known).await,
            ] {
                assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
            }
            let count = count_request(known, DateCountMode::Exact);
            for result in [
                store.item_date_count(&key, &count).await,
                old_count(store, &key, &ItemReadPoint::Current, &count).await,
            ] {
                assert!(matches!(result, Err(ItemError::PropertyNotIndexed { .. })));
            }
            assert_eq!(
                parity_pages(store, &key, &point, known.clone()).await,
                *pages
            );
            parity_counts(store, &key, &point, known, titles(pages).len() as u64).await;
        }
        store.item_release_retained(&retained).await.unwrap();
        for (known, _) in &retained_known {
            for result in [
                store.item_date_members_at(&key, &point, known).await,
                old_page(store, &key, &point, known).await,
            ] {
                assert!(matches!(result, Err(ItemError::StaleVersion)));
            }
            let count = count_request(known, DateCountMode::Exact);
            for result in [
                store.item_date_count_at(&key, &point, &count).await,
                old_count(store, &key, &point, &count).await,
            ] {
                assert!(matches!(result, Err(ItemError::StaleVersion)));
            }
        }
        for result in [
            store.item_date_members_at(&key, &point, &request).await,
            old_page(store, &key, &point, &request).await,
        ] {
            assert!(matches!(result, Err(ItemError::StaleVersion)));
        }
        for result in [
            store.item_date_count_at(&key, &point, &counted).await,
            old_count(store, &key, &point, &counted).await,
        ] {
            assert!(matches!(result, Err(ItemError::StaleVersion)));
        }
    }

    async fn complete_known(
        store: &Store,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateMemberRequest,
        expected: &BTreeSet<String>,
    ) {
        let pages = parity_pages(store, key, point, request.clone()).await;
        let names = titles(&pages);
        assert_eq!(names, expected.iter().map(String::as_str).collect());
        assert_eq!(
            pages.iter().map(|p| p.entries.len()).sum::<usize>(),
            names.len(),
            "one result per owner, even for repeated/multiple Time source values"
        );
        parity_counts(store, key, point, request, expected.len() as u64).await;
    }

    // One shared real-Store fixture exercises both complete arms. Calendar and
    // projection edge cases continue to run in the existing instant/civil contract.
    async fn bounded_known_contract(store: &Store) {
        let key = ItemSpaceKey {
            app_id: "unit-known-bounded".into(),
            workspace_id: uuid::Uuid::new_v4().to_string(),
        };
        store
            .item_mutate(
                &key,
                "schema",
                None,
                &[create(
                    "definition",
                    PROPERTY_SCHEMA_TYPE,
                    json!({SCHEMA_DEFINITION_PROPERTY: definition(true)}),
                )],
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        let mut expected = BTreeSet::new();
        for size in [4095, 4096, 4097] {
            for start in (ids.len()..size).step_by(512) {
                let end = (start + 512).min(size);
                let mutations: Vec<_> = (start..end)
                    .map(|index| {
                        let name = format!("cap-{index:04}");
                        let mut mutation = create(
                            &name,
                            "work",
                            json!({"nested": {"when": [0, 0, 86_400_000, "0", null]}}),
                        );
                        if let ItemMutation::Create { types, .. } = &mut mutation {
                            if index % 1000 == 0 {
                                types.push("sparse".into());
                            }
                        }
                        mutation
                    })
                    .collect();
                let made = store
                    .item_mutate(&key, &format!("seed-{start}"), None, &mutations)
                    .await
                    .unwrap();
                for index in start..end {
                    let name = format!("cap-{index:04}");
                    ids.push(made.created_items[&name].clone());
                    expected.insert(name);
                }
            }
            let mut member = request(size == 4096);
            member.limit = 128;
            member.filter = if size == 4096 {
                known_filters()[1].clone()
            } else {
                known_filters()[0].clone()
            };
            if size == 4096 {
                member.order = vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Desc,
                }];
            }
            complete_known(store, &key, &ItemReadPoint::Current, &member, &expected).await;
            // At 4095 and 4096 this qualifies bounded owners; at 4097 it must
            // preserve the sparse Type driver, including owners past the sentinel.
            member.selection.query.predicate = ItemFilter {
                types: vec!["sparse".into()],
                properties: vec![],
            }
            .into();
            let sparse = (0..size)
                .step_by(1000)
                .map(|i| format!("cap-{i:04}"))
                .collect();
            complete_known(store, &key, &ItemReadPoint::Current, &member, &sparse).await;
        }
        let retained = store
            .item_retain_current(&key, "candidate-boundary")
            .await
            .unwrap();
        // Item, Type and Time must all use the same read point. Current drops
        // below the sentinel, while Retained still has all 4097 original owners.
        store
            .item_mutate(
                &key,
                "remove-first",
                None,
                &[
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(ids[0].clone()),
                        key: "nested".into(),
                        value: None,
                    },
                    ItemMutation::Delete {
                        item: ItemRef::Id(ids[0].clone()),
                    },
                ],
            )
            .await
            .unwrap();
        let point = ItemReadPoint::Retained(retained.clone());
        let mut member = request(false);
        member.limit = 128;
        member.filter = known_filters()[1].clone();
        complete_known(store, &key, &point, &member, &expected).await;
        expected.remove("cap-0000");
        complete_known(store, &key, &ItemReadPoint::Current, &member, &expected).await;
        // An open, wide range remains complete and still qualifies the sparse Type.
        member.filter = DateMemberFilter::CalendarRange {
            start_day: Some(0),
            end_day: None,
        };
        member.selection.query.predicate = ItemFilter {
            types: vec!["sparse".into()],
            properties: vec![],
        }
        .into();
        let mut sparse: BTreeSet<_> = (0..4097)
            .step_by(1000)
            .map(|i| format!("cap-{i:04}"))
            .collect();
        complete_known(store, &key, &point, &member, &sparse).await;
        sparse.remove("cap-0000");
        complete_known(store, &key, &ItemReadPoint::Current, &member, &sparse).await;
        store.item_release_retained(&retained).await.unwrap();
        assert!(matches!(
            store
                .item_date_count_at(&key, &point, &count_request(&member, DateCountMode::Exact))
                .await,
            Err(ItemError::StaleVersion)
        ));

        // A different indexed path keeps this small candidate selective even in
        // the large fixture. A min/max envelope or any source value is not the
        // selected native Time value: straddling/later/unsupported values stay out.
        let values = [
            ("values-inside", json!([0, 0, 86_400_001, "0", null])),
            ("values-straddle", json!([-86_400_001, 86_400_001])),
            ("values-later-inside", json!([-86_400_001, 0])),
            ("values-unsupported", json!([i64::MIN, 0, i64::MAX])),
            ("values-null", json!(null)),
        ];
        let mutations: Vec<_> = values
            .into_iter()
            .map(|(name, value)| create(name, "value-work", json!({"nested": {"values": value}})))
            .collect();
        store
            .item_mutate(&key, "values", None, &mutations)
            .await
            .unwrap();
        member.selection.fields[0].instant_path = Some(vec!["nested".into(), "values".into()]);
        member.selection.query.predicate = ItemFilter {
            types: vec!["value-work".into()],
            properties: vec![],
        }
        .into();
        let expected = BTreeSet::from(["values-inside".to_string()]);
        for reduce in [
            DateSourceReduce::Earliest,
            DateSourceReduce::Latest,
            DateSourceReduce::AnyInRange,
        ] {
            member.selection.reduce = reduce;
            for filter in known_filters() {
                member.filter = filter;
                complete_known(store, &key, &ItemReadPoint::Current, &member, &expected).await;
            }
        }
    }

    #[tokio::test]
    async fn sqlite_unit_known_bounded_candidates_match_old_pages() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        bounded_known_contract(&store).await;
        store.close().await.unwrap();
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn postgres_unit_known_bounded_candidates_match_old_pages() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        Store::migrate(&url).await.unwrap();
        let store = Store::open(&url).await.unwrap();
        bounded_known_contract(&store).await;
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_unit_unknown_matches_old_member_pages() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        contract(&store, false).await;
        contract(&store, true).await;
        store.close().await.unwrap();
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn postgres_unit_unknown_matches_old_member_pages() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        Store::migrate(&url).await.unwrap();
        let store = Store::open(&url).await.unwrap();
        contract(&store, false).await;
        contract(&store, true).await;
        store.close().await.unwrap();
    }

    #[test]
    fn unit_known_bounded_driver_and_parameter_fallback() {
        let input = QuerySource::current();
        let key = super::space();
        for civil in [false, true] {
            let mut member = request(civil);
            for filter in known_filters() {
                member.filter = filter;
                let plan = selection::Selection::new(&input, &key, &member.selection).unwrap();
                let selected = plan
                    .bounded_unit_candidates(&input, &key, &member.filter)
                    .unwrap()
                    .unwrap();
                for sql in [
                    selected.to_string(SqliteQueryBuilder),
                    selected.to_string(PostgresQueryBuilder),
                ] {
                    let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
                    assert!(sql.contains("\"date_time_candidates\" AS MATERIALIZED"));
                    assert!(sql.contains("LIMIT 4097"));
                    assert_eq!(sql.matches("OFFSET 4096").count(), 2);
                    assert!(sql.contains("UNION ALL"));
                    assert!(sql.contains("\"i\".\"local_id\" = \"dc\".\"unit_key\""));
                    assert_eq!(sql.matches("\"i\".\"item_id\" AS \"unit_id\"").count(), 2);
                    assert_eq!(sql.matches("\"i\".\"local_id\" AS \"unit_key\"").count(), 2);
                    for column in ["space_id", "owner_kind", "path_id"] {
                        assert!(sql.contains(&format!("\"date_time\".\"{column}\" =")));
                    }
                    assert!(sql.contains("\"date_time\".\"time_key\" >= 0"));
                    assert!(sql.contains(&format!(
                        "\"date_time\".\"time_key\" < {}",
                        if civil { 1 } else { 86_400_000 }
                    )));
                    assert!(!sql.contains("DISTINCT"));
                }
                for excluded in [DateMemberFilter::All, unknown()] {
                    assert!(
                        plan.bounded_unit_candidates(&input, &key, &excluded)
                            .unwrap()
                            .is_none()
                    );
                }
                let mut strict = plan.clone();
                strict.value.constraints.push(DateConstraint {
                    field: member.selection.fields[0].clone(),
                    reduce: DateSourceReduce::Earliest,
                    filter: member.filter.clone(),
                });
                assert!(
                    strict
                        .bounded_unit_candidates(&input, &key, &member.filter)
                        .unwrap()
                        .is_none()
                );
            }
        }
        // Eligibility is duplicated only in the optional driver. An otherwise
        // legal request must keep the old local plan if the final bind count grows.
        let mut member = request(false);
        member.filter = known_filters()[0].clone();
        member.selection.query.predicate = ItemPredicate::And {
            predicates: (0..2)
                .map(|part| {
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: (0..48)
                            .map(|n| ItemPropertyFilter {
                                path: vec!["nested".into(), format!("predicate-{}", part * 48 + n)],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(format!("value-{n}")),
                            })
                            .collect(),
                    }
                    .into()
                })
                .collect(),
        };
        let plan = selection::Selection::new(&input, &key, &member.selection).unwrap();
        assert!(
            plan.bounded_unit_candidates(&input, &key, &member.filter)
                .unwrap()
                .is_some()
        );
        let ordering = graph_queries::DateOrdering::new(
            graph_queries::date_order_query(&[]).unwrap(),
            "bounded".into(),
            "",
        )
        .unwrap();
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let page =
                sql::members(&input, &key, &plan, &member.filter, &ordering, backend, 2).unwrap();
            let count = sql::count(
                &input,
                &key,
                &plan,
                &count_request(&member, DateCountMode::Exact),
            )
            .unwrap();
            for statement in [page, count] {
                graph_queries::require_bindings(backend, &statement).unwrap();
                let sql = statement.to_string(SqliteQueryBuilder);
                assert!(!sql.contains("date_time_candidates"));
                assert!(sql.contains("date_eligible"));
                assert!(sql.contains("date_local_unit"));
            }
        }
    }

    #[test]
    fn single_unit_filters_keep_outer_admission_and_full_time_key() {
        let input = QuerySource::current();
        let key = super::space();
        let step = DateRelationStep {
            relation: "source".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: ItemPredicate::default(),
        };
        for (civil, filter) in [false, true].into_iter().flat_map(|civil| {
            std::iter::once(unknown())
                .chain(known_filters())
                .map(move |filter| (civil, filter))
        }) {
            let mut request = request(civil);
            request.filter = filter;
            let plan = selection::Selection::new(&input, &key, &request.selection).unwrap();
            let predicate = plan
                .unit_membership(&input, &key, &request.filter)
                .unwrap()
                .unwrap();
            let probe = Query::select().expr(predicate).to_owned();
            for sql in [
                probe.to_string(SqliteQueryBuilder),
                probe.to_string(PostgresQueryBuilder),
            ] {
                assert_eq!(sql.contains("NOT EXISTS"), request.filter == unknown());
                if request.filter != unknown() {
                    assert!(sql.contains("\"d\".\"time_key\" >="));
                    assert!(sql.contains("\"d\".\"time_key\" <"));
                }
                assert!(sql.contains("SELECT \"u\".\"unit_id\" AS \"unit_id\""));
                assert!(sql.contains("\"u\".\"unit_key\" AS \"unit_key\""));
                assert!(sql.contains("\"dt\".\"owner_key\" = \"do\".\"owner_key\""));
                for column in ["space_id", "owner_kind", "owner_key", "path_id"] {
                    assert!(sql.contains(&format!("\"dt\".\"{column}\" =")));
                }
                for forbidden in [
                    "date_eligible",
                    "candidate",
                    "source_start",
                    "weft_item_type",
                    "DENSE_RANK",
                ] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
            }
            let ordering = graph_queries::DateOrdering::new(
                graph_queries::date_order_query(&[]).unwrap(),
                "unknown".into(),
                "",
            )
            .unwrap();
            let page = sql::members(
                &input,
                &key,
                &plan,
                &request.filter,
                &ordering,
                DbBackend::Sqlite,
                2,
            )
            .unwrap();
            for sql in [
                page.to_string(SqliteQueryBuilder),
                page.to_string(PostgresQueryBuilder),
            ] {
                let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
                assert_eq!(
                    sql.contains("date_time_candidates"),
                    request.filter != unknown()
                );
                assert_eq!(sql.contains("date_eligible"), request.filter == unknown());
                assert!(sql.contains("\"date_member_page\" AS MATERIALIZED"));
                assert!(sql.find("date_local_unit").unwrap() < sql.find("LIMIT 3").unwrap());
                assert!(sql.contains("date_member_selected"));
                assert!(!sql.contains("\"date_selected\""));
            }
            assert!(
                plan.unit_membership(&input, &key, &DateMemberFilter::All)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &plan, &DateMemberFilter::All);
            for filter in [
                DateMemberFilter::Group {
                    key: DateGroupKey::Month {
                        year: 1970,
                        month: 1,
                    },
                },
                DateMemberFilter::Group {
                    key: DateGroupKey::Year { year: 1970 },
                },
                DateMemberFilter::InstantRange {
                    start_ms: 0,
                    end_ms: 1,
                },
                DateMemberFilter::CivilRange {
                    start_day: 0,
                    end_day: 1,
                },
            ] {
                assert!(
                    plan.unit_membership(&input, &key, &filter)
                        .unwrap()
                        .is_none()
                );
                unchanged_count_sql(&input, &key, &plan, &filter);
                // Member pages now support these ranges through the complete
                // local proof, while the single-Unit count strategy is unchanged.
                assert!(
                    plan.member_membership(&input, &key, &filter)
                        .unwrap()
                        .is_some()
                );
                for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                    let actual =
                        sql::members(&input, &key, &plan, &filter, &ordering, backend, 2).unwrap();
                    graph_queries::require_bindings(backend, &actual).unwrap();
                    for sql in [
                        actual.to_string(SqliteQueryBuilder),
                        actual.to_string(PostgresQueryBuilder),
                    ] {
                        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
                        assert!(!sql.contains("\"date_selected\""), "{sql}");
                        assert!(sql.contains("date_eligible"), "{sql}");
                        let page = sql.find("\"date_member_page\" AS MATERIALIZED").unwrap();
                        let proof = page + sql[page..].find("date_seek_local_unit").unwrap();
                        let limit = page + sql[page..].find("LIMIT 3").unwrap();
                        let annotation = sql.find("\"date_member_owners_0\" AS").unwrap();
                        assert!(proof < limit && limit < annotation, "{sql}");
                        assert!(sql.contains("\"d\".\"time_key\" >="), "{sql}");
                        assert!(sql.contains("\"d\".\"time_key\" <"), "{sql}");
                    }
                }
            }
            for mode in [
                DateCountMode::Exact,
                DateCountMode::Threshold {
                    threshold: u32::MAX,
                },
            ] {
                let count = count_request(&request, mode);
                let statement = sql::count(&input, &key, &plan, &count).unwrap();
                for sql in [
                    statement.to_string(SqliteQueryBuilder),
                    statement.to_string(PostgresQueryBuilder),
                ] {
                    assert_eq!(
                        sql.contains("date_time_candidates"),
                        request.filter != unknown()
                    );
                    assert_eq!(sql.contains("date_eligible"), request.filter == unknown());
                    assert!(sql.contains("date_local_unit"));
                    assert!(sql.contains("count_units"));
                    assert!(!sql.contains("\"date_selected\""));
                    assert!(!sql.contains("date_member_page"));
                    assert!(!sql.contains("date_member_selected"));
                    if let DateCountMode::Threshold { .. } = mode {
                        let limit = sql.rfind("LIMIT 4294967296").unwrap();
                        let counted = sql.rfind("count_units").unwrap();
                        assert!(
                            sql.find("date_local_unit").unwrap() < limit && limit < counted,
                            "T+1 belongs inside the filtered units subquery"
                        );
                    }
                }
            }
            let mut excluded = plan.clone();
            excluded.value.constraints.push(DateConstraint {
                field: request.selection.fields[0].clone(),
                reduce: request.selection.reduce,
                filter: DateMemberFilter::All,
            });
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded
                .value
                .fields
                .push(request.selection.fields[0].clone());
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded.value.fields[0].instant_path = Some(vec!["instant".into()]);
            excluded.value.fields[0].civil_path = Some(vec!["civil".into()]);
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded.value.fields[0].source = DateSourceSelector::Related {
                steps: vec![step.clone()],
                owner: DateSourceOwner::Target,
            };
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded.value.unit = DateUnitSelector::Ref {
                path: vec!["ref".into()],
                target_predicate: ItemPredicate::default(),
            };
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded.unit_key = UnitKey::Assertion {
                steps: vec![step.clone()],
            };
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan.clone();
            excluded.source_groups.push(ItemGroupConstraint {
                selector: ItemGroupSelector::Property {
                    source: DateSourceSelector::Unit,
                    path: vec!["tag".into()],
                },
                key: ItemGroupKey::Missing,
            });
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
            excluded = plan;
            excluded.calendar_filter = Some(Expr::val(true));
            assert!(
                excluded
                    .unit_membership(&input, &key, &request.filter)
                    .unwrap()
                    .is_none()
            );
            unchanged_count_sql(&input, &key, &excluded, &request.filter);
        }
    }
}
