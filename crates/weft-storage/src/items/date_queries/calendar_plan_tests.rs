//! Calendar regressions using the production schema, admission and SQL builders.
#![cfg(not(target_arch = "wasm32"))]

use super::*;
use sea_orm::sea_query::Func;
use serde_json::{Value, json};

const FIELDS: [&str; 5] = [
    "first_import",
    "filesystembirth",
    "mtime",
    "published",
    "contentcreated",
];
const BOUNDS: [&str; 4] = ["lo_instant", "hi_instant", "lo_civil", "hi_civil"];
// Adjacent integers above f64's exact range must remain native i64 values.
const WIDE: i64 = 9_007_199_254_740_993;

fn query(kind: &str) -> DateQuery {
    DateQuery {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec![kind.into()],
                properties: vec![],
            }
            .into(),
            order: vec![],
        },
        unit: DateUnitSelector::Identity,
        fields: FIELDS
            .map(|name| DateField {
                name: name.into(),
                source: DateSourceSelector::Unit,
                instant_path: Some(vec![name.into(), "ms".into()]),
                civil_path: Some(vec![name.into(), "day".into()]),
            })
            .into(),
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        generation: "calendar-plan".into(),
    }
}

fn create(name: &str, kinds: &[&str], properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: kinds.iter().map(|kind| (*kind).into()).collect(),
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

async fn fixture() -> (Store, ItemSpaceKey) {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "calendar-plan".into(),
        workspace_id: "fixture".into(),
    };
    let mut seed: Vec<_> = FIELDS
        .map(|name| {
            create(
                &format!("index-{name}"),
                &[PROPERTY_SCHEMA_TYPE],
                json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                    name: name.into(), value_index: true,
                    value_type: ItemSchemaValueType::Any,
                    cardinality: ItemSchemaCardinality::One, ref_types: vec![],
                }}),
            )
        })
        .into();
    // Earlier fields win before time ordering; instant wins within one field.
    // The later extremes and non-integer first field must not affect boundaries.
    seed.extend([
        ("low", "instant", json!({"first_import": {"ms": -WIDE, "day": -9, "admit": 0}, "mtime": {"ms": -WIDE - 1}})),
        ("high", "instant", json!({"first_import": {"ms": WIDE, "day": 9, "admit": 0}, "filesystembirth": {"ms": WIDE + 1}})),
        ("civil", "civil", json!({"first_import": {"day": -2, "admit": 0}, "filesystembirth": {"ms": -WIDE - 1}})),
        ("fallback", "instant", json!({"first_import": {"ms": "12", "day": null, "admit": 0}, "filesystembirth": {"ms": 42}, "mtime": {"ms": -WIDE - 1}})),
        ("published", "civil", json!({"first_import": {"admit": 0}, "published": {"day": 0}})),
        ("last", "instant", json!({"first_import": {"admit": 0}, "contentcreated": {"ms": -1}})),
        ("rejected", "instant", json!({"first_import": {"ms": -86_400_000, "admit": 1}})),
        ("undated", "undated", json!({"first_import": {"ms": 1.5, "day": "0", "admit": 0}})),
    ].map(|(name, kind, properties)| create(name, &["work", kind], properties)));
    seed.push(create(
        "ineligible",
        &["other"],
        json!({"first_import": {"ms": -WIDE - 1, "admit": 0}}),
    ));
    store.item_mutate(&key, "seed", None, &seed).await.unwrap();
    (store, key)
}

#[tokio::test]
async fn five_field_calendar_probes_all_ten_time_paths_by_owner_primary_key() {
    let (store, key) = fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let plan = selection::Selection::new(&input, &key, &query("work")).unwrap();
    plan.admit(&tx, &key, &input).await.unwrap();
    let select = sql::extent(&plan);
    let sql = select.to_string(SqliteQueryBuilder);
    assert!(sql.contains("DENSE_RANK"), "must exercise generic ranking");
    assert_eq!(
        sql.matches("FROM \"date_owners_0\" AS \"do\" CROSS JOIN \"weft_item_time\" AS \"dt\"")
            .count(),
        10,
        "{sql}"
    );
    assert_eq!(sql.matches("FROM \"date_selected\" AS \"u\"").count(), 1);
    let details = explain(&tx, &select).await.unwrap();
    let probes: Vec<_> = details
        .iter()
        .filter(|line| line.starts_with("SEARCH dt ") || line.starts_with("SCAN dt "))
        .collect();
    assert_eq!(probes.len(), 10, "{details:#?}");
    for probe in probes {
        assert!(
            probe.starts_with("SEARCH dt USING INDEX sqlite_autoindex_weft_item_time_"),
            "{probe}"
        );
        for key in ["space_id=?", "owner_kind=?", "owner_key=?", "path_id=?"] {
            assert!(probe.contains(key), "missing {key}: {probe}");
        }
    }
    assert!(
        details
            .iter()
            .all(|line| !line.contains("weft_item_time_order")),
        "{details:#?}"
    );
    // Temporary ORDER BY/DISTINCT B-trees remain valid for the original ranking.
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

// Freeze only the previous endpoint SELECTs; both versions use real date CTEs.
fn old_extent(plan: &selection::Selection) -> SelectStatement {
    let mut select = Query::select();
    for (family, label) in [(0, "instant"), (1, "civil")] {
        for (order, bound) in [(Order::Asc, "lo"), (Order::Desc, "hi")] {
            let mut endpoint = Query::select()
                .expr(col("u", "time_key"))
                .from_as(Alias::new("date_selected"), Alias::new("u"))
                .and_where(col("u", "family").eq(family))
                .order_by((Alias::new("u"), Alias::new("time_key")), order)
                .limit(1)
                .to_owned();
            if let Some(filter) = &plan.calendar_filter {
                endpoint.and_where(filter.clone());
            }
            select.expr_as(Expr::from(endpoint), Alias::new(format!("{bound}_{label}")));
        }
    }
    plan.finish(select)
}

// The previous tail probe is retained only as an independent parity oracle.
fn old_unknown(plan: &selection::Selection) -> SelectStatement {
    let mut units = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("date_units"), Alias::new("u"))
        .and_where(Expr::exists(sql::dates_for_unit(&plan.unit_key)).not())
        .limit(1)
        .to_owned();
    if let Some(filter) = &plan.calendar_filter {
        units.and_where(filter.clone());
    }
    plan.finish(units)
}

async fn boundaries(tx: &DatabaseTransaction, extent: SelectStatement) -> [Option<i64>; 4] {
    let mut select = Query::select();
    select.from_subquery(extent, Alias::new("bounds"));
    for name in BOUNDS {
        select.expr(col("bounds", name)).expr_as(
            Func::cust(Alias::new("typeof")).arg(col("bounds", name)),
            Alias::new(format!("type_{name}")),
        );
    }
    let rows = tx.query_all(&select).await.unwrap();
    assert_eq!(rows.len(), 1, "empty extent must still produce one row");
    BOUNDS.map(|name| {
        let value: Option<i64> = rows[0].try_get("", name).unwrap();
        let storage: String = rows[0].try_get("", &format!("type_{name}")).unwrap();
        assert_eq!(storage, if value.is_some() { "integer" } else { "null" });
        value
    })
}

#[tokio::test]
async fn extent_matches_limit_one_with_integer_null_priority_and_membership_semantics() {
    let (store, key) = fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let membership = DateMemberFilter::CalendarRange {
        start_day: Some(-1),
        end_day: Some(1),
    };
    for (kind, filter, strict, expected, expected_unknown) in [
        ("empty", DateMemberFilter::All, false, [None; 4], false),
        ("undated", DateMemberFilter::All, false, [None; 4], true),
        (
            "instant",
            DateMemberFilter::All,
            false,
            [Some(-WIDE), Some(WIDE), None, None],
            false,
        ),
        (
            "civil",
            DateMemberFilter::All,
            false,
            [None, None, Some(-2), Some(0)],
            false,
        ),
        (
            "work",
            DateMemberFilter::All,
            false,
            [Some(-WIDE), Some(WIDE), Some(-2), Some(0)],
            true,
        ),
        (
            "work",
            DateMemberFilter::All,
            true,
            [Some(-WIDE), Some(WIDE), Some(-2), Some(0)],
            true,
        ),
        (
            "work",
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
            true,
            [None; 4],
            true,
        ),
        (
            "work",
            membership.clone(),
            false,
            [Some(-86_400_000), Some(42), Some(0), Some(0)],
            false,
        ),
        (
            "work",
            membership,
            true,
            [Some(-1), Some(42), Some(0), Some(0)],
            false,
        ),
    ] {
        let mut value = query(kind);
        if strict {
            value.constraints.push(DateConstraint {
                field: DateField {
                    name: "admission".into(),
                    source: DateSourceSelector::Unit,
                    instant_path: None,
                    civil_path: Some(vec!["first_import".into(), "admit".into()]),
                },
                reduce: DateSourceReduce::Earliest,
                filter: DateMemberFilter::CivilRange {
                    start_day: 0,
                    end_day: 1,
                },
            });
        }
        let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
        plan.admit(&tx, &key, &input).await.unwrap();
        plan.calendar_filter = Some(
            sql::date_filter(&plan.calendar, &plan.unit_key, &filter, "date_selected").unwrap(),
        );
        let old = boundaries(&tx, old_extent(&plan)).await;
        let actual = boundaries(&tx, sql::extent(&plan)).await;
        assert_eq!(old, expected, "{kind}: {filter:?}, strict={strict}");
        assert_eq!(actual, old, "{kind}: {filter:?}, strict={strict}");
        let old_unknown = !tx.query_all(&old_unknown(&plan)).await.unwrap().is_empty();
        let rows = tx.query_all(&sql::extent(&plan)).await.unwrap();
        let has_unknown: bool = rows[0].try_get("", "has_unknown").unwrap();
        assert_eq!(
            has_unknown, old_unknown,
            "{kind}: {filter:?}, strict={strict}"
        );
        assert_eq!(
            has_unknown, expected_unknown,
            "{kind}: {filter:?}, strict={strict}"
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

// The daily view's first three fields belong to related Artifacts, whereas its
// publication fields belong to the Work. All ten Time paths remain present.
fn related_query() -> DateQuery {
    let mut value = query("calendar-work");
    value.query.predicate = ItemPredicate::And {
        predicates: vec![
            value.query.predicate,
            ItemPredicate::Not {
                predicate: Box::new(
                    ItemFilter {
                        types: vec![],
                        properties: vec![ItemPropertyFilter {
                            path: vec!["snapshot".into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String("excluded".into()),
                        }],
                    }
                    .into(),
                ),
            },
        ],
    };
    for field in value.fields.iter_mut().take(3) {
        field.source = DateSourceSelector::Related {
            steps: vec![DateRelationStep {
                relation: "artifact".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: ItemPredicate::default(),
            }],
            owner: DateSourceOwner::Target,
        };
    }
    value.group_tz = DateTimeZone::Named {
        name: "Asia/Shanghai".into(),
    };
    value
}

fn millis(value: &str) -> i64 {
    value.parse::<jiff::Timestamp>().unwrap().as_millisecond()
}

fn day(value: &str) -> i64 {
    calendar::epoch_day(value.parse().unwrap()).unwrap()
}

fn artifact_link(parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: format!("{parent}-{child}"),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: "artifact".into(),
        types: vec![],
        name: child.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

async fn related_fixture() -> (Store, ItemSpaceKey) {
    let (store, key) = fixture().await;
    let mut seed = vec![create(
        "snapshot-index",
        &[PROPERTY_SCHEMA_TYPE],
        json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
            name: "snapshot".into(), value_index: true,
            value_type: ItemSchemaValueType::Any,
            cardinality: ItemSchemaCardinality::One, ref_types: vec![],
        }}),
    )];
    seed.extend([
        ("first", json!({"published": {"ms": millis("1900-01-01T00:00Z")}})),
        ("civil", json!({})),
        ("birth", json!({})),
        ("modified", json!({})),
        ("publication", json!({"published": {"ms": millis("2026-05-06T00:00Z")}})),
        ("created", json!({"contentcreated": {"day": day("2027-06-07")}})),
        // Artifact-only fields on the Work cannot turn Unknown into Known.
        ("unknown", json!({"first_import": {"ms": millis("1980-01-01T00:00Z")}, "published": {"ms": "12", "day": null}})),
        ("excluded", json!({"snapshot": "excluded", "published": {"day": day("1890-01-01")}})),
    ].map(|(name, properties)| create(name, &["calendar-work"], properties)));
    seed.extend([
        ("first-a", json!({"first_import": {"ms": millis("2024-02-01T16:00Z"), "day": day("1800-01-01")}})),
        ("first-b", json!({"first_import": {"ms": millis("2023-01-01T00:00Z")}})),
        ("civil-a", json!({"first_import": {"day": day("2024-02-03")}, "filesystembirth": {"ms": millis("1800-01-01T00:00Z")}})),
        ("birth-a", json!({"first_import": {"ms": "12"}, "filesystembirth": {"ms": millis("2025-03-04T00:00Z")}, "mtime": {"ms": millis("1800-01-01T00:00Z")}})),
        ("modified-a", json!({"mtime": {"day": day("2024-04-05")}})),
        // Unit publication fields cannot be borrowed from an Artifact.
        ("created-a", json!({"published": {"ms": millis("1800-01-01T00:00Z")}})),
        ("excluded-a", json!({"first_import": {"day": day("1790-01-01")}})),
    ].map(|(name, properties)| create(name, &["artifact"], properties)));
    for (parent, child) in [
        ("first", "first-a"),
        ("first", "first-b"),
        ("civil", "civil-a"),
        ("birth", "birth-a"),
        ("modified", "modified-a"),
        ("created", "created-a"),
        ("excluded", "excluded-a"),
    ] {
        seed.push(artifact_link(parent, child));
    }
    // Enough unrelated targets to expose a space/alive lookup in EXPLAIN,
    // while keeping this fixture independent of production size and timing.
    for index in 0..32 {
        let owner = format!("noise-{index}");
        let target = format!("noise-artifact-{index}");
        seed.push(create(&owner, &["other"], json!({})));
        seed.push(create(
            &target,
            &["artifact"],
            json!({"first_import": {"day": day("1780-01-01")}}),
        ));
        seed.push(artifact_link(&owner, &target));
    }
    store
        .item_mutate(&key, "related", None, &seed)
        .await
        .unwrap();
    (store, key)
}

// Match the selection calendar's candidate_units + final Item admission shape.
// Its uncorrelated owners must be ordered even inside groups/unknown EXISTS.
fn related_calendar_plan(input: &QuerySource, key: &ItemSpaceKey) -> selection::Selection {
    let date = DateUnitPlan::new(input, key, &related_query(), &DateMemberFilter::All).unwrap();
    let mut units = Query::select();
    units
        .from_subquery(date.candidate_units().unwrap(), Alias::new("u"))
        .expr_as(col("u", "unit_id"), Alias::new("unit_id"))
        .join(
            JoinType::InnerJoin,
            input.table_as(QueryTable::Item, "i"),
            Cond::all()
                .add(input.scope(key, "i"))
                .add(col("i", "item_id").eq(col("u", "unit_id")))
                .add(col("i", "alive").eq(true)),
        )
        .expr_as(col("i", "local_id"), Alias::new("unit_key"));
    let mut plan = date.plan;
    plan.use_units(input, key, units, None).unwrap();
    plan.calendar_filter = Some(Expr::val(true));
    plan
}

#[tokio::test]
async fn related_calendar_extent_groups_and_unknown_probe_targets_after_edges() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let plan = related_calendar_plan(&input, &key);
    plan.admit(&tx, &key, &input).await.unwrap();
    let buckets: Vec<_> = (2020..=2028)
        .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
        .collect();
    for (materialized, select) in [
        // Extent now includes the unchanged Unknown membership predicate.
        (true, sql::extent(&plan)),
        (
            false,
            sql::groups(&plan, &buckets, ItemSortDirection::Desc, 32).unwrap(),
        ),
    ] {
        for sql in [
            select.to_string(SqliteQueryBuilder),
            select.to_string(PostgresQueryBuilder),
        ] {
            let selected = sql.split("\"date_selected\" AS ").nth(1).unwrap();
            assert_eq!(
                selected.trim_start().starts_with("MATERIALIZED"),
                materialized,
                "{sql}"
            );
            assert!(sql.contains("CROSS JOIN \"weft_item\" AS \"source_start\" CROSS JOIN \"weft_item_edge\" AS \"source_e0\" CROSS JOIN \"weft_item\" AS \"source_t0\""), "{sql}");
            assert_eq!(
                sql.matches("CROSS JOIN \"weft_item_time\" AS \"dt\"")
                    .count(),
                10
            );
        }
        let details = explain(&tx, &select).await.unwrap();
        let edge = details
            .iter()
            .position(|line| line.starts_with("SEARCH source_e0 "))
            .unwrap();
        let target = details
            .iter()
            .position(|line| line.starts_with("SEARCH source_t0 "))
            .unwrap();
        assert!(edge < target, "{details:#?}");
        assert!(details[edge].contains("parent_id=?"), "{details:#?}");
        for line in details.iter().filter(|line| {
            line.starts_with("SEARCH source_t0 ") || line.starts_with("SCAN source_t0 ")
        }) {
            assert!(
                line.starts_with("SEARCH source_t0 ") && line.contains("item_id=?"),
                "{details:#?}"
            );
        }
        assert_eq!(
            details
                .iter()
                .filter(|line| line.starts_with("SEARCH dt "))
                .count(),
            10,
            "{details:#?}"
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn combined_extent_confirms_unknown_before_paging_without_a_tail_read() {
    let (store, key) = fixture().await;
    store
        .item_mutate(
            &key,
            "small-calendar",
            None,
            &[
                create(
                    "small-known",
                    &["small", "small-known"],
                    json!({"first_import": {"day": 0}}),
                ),
                create(
                    "small-unknown",
                    &["small", "small-undated"],
                    json!({"first_import": {"ms": "invalid", "day": null}}),
                ),
            ],
        )
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let stamp = stamp(&input).unwrap();
    // Exercise both the generic selected-date CTE and its single-path form.
    for single_path in [false, true] {
        for (kind, first_entries, has_more) in [
            ("small", vec![DateGroupKey::Year { year: 1970 }], true),
            (
                "small-known",
                vec![DateGroupKey::Year { year: 1970 }],
                false,
            ),
            ("small-undated", vec![DateGroupKey::Unknown], false),
            ("small-empty", vec![], false),
        ] {
            let mut value = query(kind);
            value.fields.truncate(1);
            if single_path {
                value.fields[0].instant_path = None;
            }
            let plan = selection::Selection::new(&input, &key, &value).unwrap();
            plan.admit(&tx, &key, &input).await.unwrap();
            let mut request = DateGroupRequest {
                selection: value,
                granularity: DateGranularity::Year,
                parent: None,
                direction: ItemSortDirection::Asc,
                after: String::new(),
                limit: 1,
            };
            let mut reads = Reads {
                tx: &tx,
                plans: Some(vec![]),
            };
            let binding = format!("small-{kind}-{single_path}");
            let first =
                groups::page_bound(&mut reads, &plan, &request, stamp.clone(), binding.clone())
                    .await
                    .unwrap();
            assert_eq!(first.entries, first_entries);
            assert_eq!(first.has_more, has_more);
            let cursor: Value = decode(&first.through).unwrap();
            assert_eq!(cursor["version"], 3);
            assert_eq!(cursor["unknown_pending"], has_more);
            assert_eq!(
                reads
                    .plans
                    .as_ref()
                    .unwrap()
                    .iter()
                    .filter(|line| line.as_str() == "date extent")
                    .count(),
                1
            );
            let read_count = reads.plans.as_ref().unwrap().len();
            request.after = first.through;
            let tail =
                groups::page_bound(&mut reads, &plan, &request, stamp.clone(), binding.clone())
                    .await
                    .unwrap();
            assert_eq!(
                tail.entries,
                if has_more {
                    vec![DateGroupKey::Unknown]
                } else {
                    vec![]
                }
            );
            assert!(!tail.has_more);
            assert_eq!(
                reads.plans.as_ref().unwrap().len(),
                read_count,
                "confirmed Unknown and completed cursors must issue no SQL"
            );
            request.after = tail.through.clone();
            let done =
                groups::page_bound(&mut reads, &plan, &request, stamp.clone(), binding.clone())
                    .await
                    .unwrap();
            assert!(done.entries.is_empty() && !done.has_more);
            assert_eq!(done.through, tail.through);
            assert_eq!(reads.plans.as_ref().unwrap().len(), read_count);

            let mut old_cursor = cursor;
            old_cursor["version"] = json!(2);
            request.after = encode(&old_cursor).unwrap();
            assert!(matches!(
                groups::page_bound(&mut reads, &plan, &request, stamp.clone(), binding.clone())
                    .await,
                Err(ItemError::StaleVersion)
            ));

            // Parent-bounded scans never read root extent or append Unknown.
            request.granularity = DateGranularity::Month;
            request.parent = Some(DateGroupKey::Year { year: 1970 });
            request.after.clear();
            reads.plans = Some(vec![]);
            let child = groups::page_bound(&mut reads, &plan, &request, stamp.clone(), binding)
                .await
                .unwrap();
            let expected = if kind == "small" || kind == "small-known" {
                vec![DateGroupKey::Month {
                    year: 1970,
                    month: 1,
                }]
            } else {
                vec![]
            };
            assert_eq!(child.entries, expected);
            assert!(!child.has_more);
            assert!(
                reads
                    .plans
                    .as_ref()
                    .unwrap()
                    .iter()
                    .all(|line| line != "date extent" && line != "date unknown tail")
            );
        }
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn related_calendar_preserves_fallback_earliest_drill_and_unknown_tail() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let version = input.version().clone();
    tx.rollback().await.unwrap();
    let root = ItemSelectionDateGroupRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Dated {
                selection: related_query(),
                filter: DateMemberFilter::All,
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "related-calendar".into(),
        },
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Desc,
        after: String::new(),
        limit: 1,
        expected: version,
    };
    for (granularity, parent, expected) in [
        (
            DateGranularity::Year,
            None,
            vec![2027, 2026, 2025, 2024, 2023]
                .into_iter()
                .map(|year| DateGroupKey::Year { year })
                .chain([DateGroupKey::Unknown])
                .collect::<Vec<_>>(),
        ),
        (
            DateGranularity::Month,
            Some(DateGroupKey::Year { year: 2024 }),
            vec![
                DateGroupKey::Month {
                    year: 2024,
                    month: 4,
                },
                DateGroupKey::Month {
                    year: 2024,
                    month: 2,
                },
            ],
        ),
        (
            DateGranularity::Day,
            Some(DateGroupKey::Month {
                year: 2024,
                month: 2,
            }),
            vec![DateGroupKey::Day {
                year: 2024,
                month: 2,
                day: 3,
            }],
        ),
    ] {
        for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
            let mut request = ItemSelectionDateGroupRequest {
                granularity,
                parent,
                direction,
                ..root.clone()
            };
            let mut expected = expected.clone();
            if direction == ItemSortDirection::Asc {
                let known = expected
                    .iter()
                    .take_while(|key| **key != DateGroupKey::Unknown)
                    .count();
                expected[..known].reverse();
            }
            let mut actual = Vec::new();
            let mut finished = false;
            for _ in 0..12 {
                let page = store
                    .item_selection_date_groups(&key, &request)
                    .await
                    .unwrap();
                assert!(page.entries.len() <= 1);
                actual.extend(page.entries);
                assert_ne!(page.through, request.after);
                request.after = page.through;
                if !page.has_more {
                    finished = true;
                    let end = store
                        .item_selection_date_groups(&key, &request)
                        .await
                        .unwrap();
                    assert!(end.entries.is_empty() && !end.has_more);
                    assert_eq!(end.through, request.after);
                    break;
                }
            }
            assert!(finished, "bounded calendar fixture did not finish");
            assert_eq!(actual, expected);
        }
    }
    store.close().await.unwrap();
}
