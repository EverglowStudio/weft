//! Calendar regressions using the production schema, admission and SQL builders.
#![cfg(not(target_arch = "wasm32"))]

use super::*;
use crate::items::selection_queries::plan::Plan;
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

// Seek keeps the general builders as its independent semantic oracle. Check
// SQLite storage classes too: decoding alone can hide a floating-point roundtrip.
async fn extent_signature(
    tx: &DatabaseTransaction,
    extent: SelectStatement,
) -> ([Option<i64>; 4], bool) {
    let mut select = Query::select();
    select
        .from_subquery(extent, Alias::new("bounds"))
        .expr(col("bounds", "has_unknown"));
    for name in BOUNDS {
        select.expr(col("bounds", name)).expr_as(
            Func::cust(Alias::new("typeof")).arg(col("bounds", name)),
            Alias::new(format!("type_{name}")),
        );
    }
    let rows = tx.query_all(&select).await.unwrap();
    assert_eq!(rows.len(), 1, "empty extent must still produce one row");
    let bounds = BOUNDS.map(|name| {
        let value: Option<i64> = rows[0].try_get("", name).unwrap();
        let storage: String = rows[0].try_get("", &format!("type_{name}")).unwrap();
        assert_eq!(storage, if value.is_some() { "integer" } else { "null" });
        value
    });
    (bounds, rows[0].try_get("", "has_unknown").unwrap())
}

fn assert_seek_bindings(select: &SelectStatement) {
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        graph_queries::require_bindings(backend, select).unwrap();
    }
}

async fn seek_extent_parity(
    tx: &DatabaseTransaction,
    plan: &selection::Selection,
) -> ([Option<i64>; 4], bool) {
    let seek = seek::extent(plan).unwrap().expect("supported seek extent");
    assert_seek_bindings(&seek);
    let actual = extent_signature(tx, seek).await;
    assert_eq!(actual, extent_signature(tx, sql::extent(plan)).await);
    actual
}

async fn group_days(tx: &DatabaseTransaction, select: SelectStatement) -> Vec<i64> {
    tx.query_all(&select)
        .await
        .unwrap()
        .iter()
        .map(|row| row.try_get("", "bucket_day").unwrap())
        .collect()
}

async fn seek_group_parity(
    tx: &DatabaseTransaction,
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> Vec<i64> {
    let seek = seek::groups(plan, buckets, direction, limit)
        .unwrap()
        .expect("supported seek groups");
    assert_seek_bindings(&seek);
    let actual = group_days(tx, seek).await;
    assert_eq!(
        actual,
        group_days(tx, sql::groups(plan, buckets, direction, limit).unwrap()).await
    );
    actual
}

#[tokio::test]
async fn seek_five_fields_preserve_priority_family_nulls_and_exact_i64_extents() {
    let (store, key) = fixture().await;
    store
        .item_mutate(
            &key,
            "seek-integers",
            None,
            &[
                create("absent", &["seek-undated"], json!({})),
                create(
                    "null",
                    &["seek-undated"],
                    json!({"first_import": {"ms": null, "day": null}}),
                ),
                create(
                    "min",
                    &["seek-i64"],
                    json!({"first_import": {"ms": i64::MIN, "day": 0}}),
                ),
                create(
                    "max",
                    &["seek-i64"],
                    json!({"first_import": {"ms": i64::MAX, "day": 1}}),
                ),
                create(
                    "adjacent-low",
                    &["seek-adjacent"],
                    json!({"first_import": {"ms": -WIDE - 1}}),
                ),
                create(
                    "adjacent-high",
                    &["seek-adjacent"],
                    json!({"first_import": {"ms": WIDE + 1}}),
                ),
            ],
        )
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    for reduce in [
        DateSourceReduce::Earliest,
        DateSourceReduce::Latest,
        DateSourceReduce::AnyInRange,
    ] {
        for (kind, expected, unknown) in [
            ("empty", [None; 4], false),
            ("undated", [None; 4], true),
            ("seek-undated", [None; 4], true),
            ("instant", [Some(-WIDE), Some(WIDE), None, None], false),
            ("civil", [None, None, Some(-2), Some(0)], false),
            ("work", [Some(-WIDE), Some(WIDE), Some(-2), Some(0)], true),
            (
                "seek-i64",
                [Some(i64::MIN), Some(i64::MAX), None, None],
                false,
            ),
            (
                "seek-adjacent",
                [Some(-WIDE - 1), Some(WIDE + 1), None, None],
                false,
            ),
        ] {
            let mut value = query(kind);
            value.reduce = reduce;
            let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
            plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
            plan.admit(&tx).await.unwrap();
            assert_eq!(
                seek_extent_parity(&tx, &plan).await,
                (expected, unknown),
                "{kind}: {reduce:?}"
            );
        }
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_mixed_three_related_two_unit_fields_match_general_and_use_time_order() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    // Retain the real supplied-unit shape, opting in via the normalized setter.
    let mut plan = related_calendar_plan(&input, &key).clone();
    plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
    plan.admit(&tx).await.unwrap();
    assert_eq!(
        seek_extent_parity(&tx, &plan).await,
        (
            [
                Some(millis("2023-01-01T00:00Z")),
                Some(millis("2026-05-06T00:00Z")),
                Some(day("2024-02-03")),
                Some(day("2027-06-07"))
            ],
            true
        )
    );
    let buckets: Vec<_> = (2023..=2027)
        .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
        .collect();
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        for limit in [1, 8] {
            let mut expected: Vec<_> = buckets
                .iter()
                .map(|bucket| bucket.range.start_day)
                .collect();
            if direction == ItemSortDirection::Desc {
                expected.reverse();
            }
            expected.truncate(limit + 1);
            assert_eq!(
                seek_group_parity(&tx, &plan, &buckets, direction, limit).await,
                expected
            );
        }
    }
    for select in [
        seek::extent(&plan).unwrap().unwrap(),
        seek::groups(&plan, &buckets[..1], ItemSortDirection::Asc, 1)
            .unwrap()
            .unwrap(),
    ] {
        let details = explain(&tx, select).await.unwrap();
        let candidates: Vec<_> = details
            .iter()
            .filter(|line| {
                line.starts_with("SEARCH seek_time ") || line.starts_with("SCAN seek_time ")
            })
            .collect();
        assert!(!candidates.is_empty(), "{details:#?}");
        for candidate in candidates {
            assert!(
                candidate.contains("weft_item_eav_date_order"),
                "{candidate}"
            );
            for key in ["space_id=?", "owner_kind=?", "path_id=?"] {
                assert!(candidate.contains(key), "missing {key}: {candidate}");
            }
        }
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

fn seek_related_source(owner: DateSourceOwner) -> DateSourceSelector {
    DateSourceSelector::Related {
        steps: vec![DateRelationStep {
            relation: "artifact".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: ItemPredicate::default(),
        }],
        owner,
    }
}

#[tokio::test]
async fn seek_related_target_and_edge_ties_reduce_before_calendar_membership() {
    let (store, key) = fixture().await;
    let january = millis("2024-01-02T00:00Z");
    let february = millis("2024-02-03T00:00Z");
    let mut seed = vec![create(
        "seek-related",
        &["seek-related"],
        json!({"first_import": {"ms": -WIDE}}),
    )];
    for (name, time) in [("tie-a", january), ("tie-b", january), ("later", february)] {
        seed.push(create(name, &["artifact"], json!({"first_import": {"ms": time, "day": day("1800-01-01")}, "published": {"ms": -WIDE}})));
        let mut link = artifact_link("seek-related", name);
        if let ItemMutation::Link { properties, .. } = &mut link {
            *properties = serde_json::from_value(json!({"first_import": {"ms": time + 86_400_000, "day": day("1800-01-01")}, "published": {"ms": -WIDE}})).unwrap();
        }
        seed.push(link);
    }
    store
        .item_mutate(&key, "seek-related", None, &seed)
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    for owner in [DateSourceOwner::Target, DateSourceOwner::Edge] {
        let offset = if owner == DateSourceOwner::Edge {
            86_400_000
        } else {
            0
        };
        for reduce in [
            DateSourceReduce::Earliest,
            DateSourceReduce::Latest,
            DateSourceReduce::AnyInRange,
        ] {
            let mut value = query("seek-related");
            value.reduce = reduce;
            for field in &mut value.fields {
                field.source = seek_related_source(owner);
            }
            let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
            plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
            plan.admit(&tx).await.unwrap();
            let lo = if reduce == DateSourceReduce::Latest {
                february
            } else {
                january
            } + offset;
            let hi = if reduce == DateSourceReduce::Earliest {
                january
            } else {
                february
            } + offset;
            assert_eq!(
                seek_extent_parity(&tx, &plan).await,
                ([Some(lo), Some(hi), None, None], false),
                "{owner:?}: {reduce:?}"
            );
            let buckets: Vec<_> = [1, 2]
                .map(|month| {
                    plan.calendar
                        .bucket(DateGroupKey::Month { year: 2024, month })
                        .unwrap()
                })
                .into();
            let expected: Vec<_> = buckets
                .iter()
                .enumerate()
                .filter(|(n, _)| {
                    reduce == DateSourceReduce::AnyInRange
                        || *n == usize::from(reduce == DateSourceReduce::Latest)
                })
                .map(|(_, bucket)| bucket.range.start_day)
                .collect();
            assert_eq!(
                seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 4).await,
                expected
            );
            // Membership admits units, not individual dates. AnyInRange keeps
            // February too once a January date has admitted this unit.
            plan.set_calendar_filter(&DateMemberFilter::Group {
                key: DateGroupKey::Month {
                    year: 2024,
                    month: 1,
                },
            })
            .unwrap();
            let admitted = reduce != DateSourceReduce::Latest;
            assert_eq!(
                seek_extent_parity(&tx, &plan).await,
                if admitted {
                    ([Some(lo), Some(hi), None, None], false)
                } else {
                    ([None; 4], false)
                }
            );
            assert_eq!(
                seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 4).await,
                if admitted { expected } else { vec![] }
            );
        }
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_mixed_direction_two_hop_sources_match_general_target_and_terminal_edge() {
    let (store, key) = fixture().await;
    let target_time = millis("2024-01-02T00:00Z");
    let edge_time = millis("2025-02-03T00:00Z");
    let mut forward = artifact_link("chain-work", "chain-middle");
    let mut incoming = artifact_link("chain-target", "chain-middle");
    for (link, time) in [
        (&mut forward, millis("1900-01-01T00:00Z")),
        (&mut incoming, edge_time),
    ] {
        if let ItemMutation::Link { properties, .. } = link {
            *properties = serde_json::from_value(json!({"first_import": {"ms": time}})).unwrap();
        }
    }
    store
        .item_mutate(
            &key,
            "seek-chain",
            None,
            &[
                create("chain-work", &["seek-chain"], json!({})),
                create(
                    "chain-middle",
                    &["artifact"],
                    json!({"first_import": {"ms": millis("1850-01-01T00:00Z")}}),
                ),
                create(
                    "chain-target",
                    &["terminal"],
                    json!({"first_import": {"ms": target_time}}),
                ),
                forward,
                incoming,
            ],
        )
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    for (owner, expected, year) in [
        (DateSourceOwner::Target, target_time, 2024),
        (DateSourceOwner::Edge, edge_time, 2025),
    ] {
        let mut value = query("seek-chain");
        value.fields.truncate(1);
        value.fields[0].source = DateSourceSelector::Related {
            steps: [
                (ItemRelationDirection::Outgoing, "artifact"),
                (ItemRelationDirection::Incoming, "terminal"),
            ]
            .map(|(direction, kind)| DateRelationStep {
                relation: "artifact".into(),
                direction,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: ItemFilter {
                    types: vec![kind.into()],
                    properties: vec![],
                }
                .into(),
            })
            .into(),
            owner,
        };
        let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
        plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
        plan.admit(&tx).await.unwrap();
        assert_eq!(
            seek_extent_parity(&tx, &plan).await,
            ([Some(expected), Some(expected), None, None], false),
            "{owner:?}"
        );
        let buckets: Vec<_> = [2024, 2025]
            .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
            .into();
        assert_eq!(
            seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 2).await,
            vec![day(&format!("{year}-01-01"))],
            "{owner:?}"
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_higher_path_pruning_requires_the_same_owner_and_normalized_source() {
    let (store, key) = fixture().await;
    let selected = millis("2024-01-02T00:00Z");
    store
        .item_mutate(
            &key,
            "seek-pruning",
            None,
            &[
                create("source-work", &["seek-source"], json!({})),
                create(
                    "source-target",
                    &["artifact"],
                    json!({"first_import": {"ms": -WIDE}, "published": {"ms": selected}}),
                ),
                artifact_link("source-work", "source-target"),
                create("owner-work", &["seek-owner"], json!({})),
                create(
                    "priority-owner",
                    &["artifact"],
                    json!({"first_import": {"ms": selected}}),
                ),
                create(
                    "fallback-owner",
                    &["artifact"],
                    json!({"published": {"ms": millis("2025-01-01T00:00Z")}}),
                ),
                artifact_link("owner-work", "priority-owner"),
                artifact_link("owner-work", "fallback-owner"),
            ],
        )
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let mut restricted = seek_related_source(DateSourceOwner::Target);
    if let DateSourceSelector::Related { steps, .. } = &mut restricted {
        steps[0].target_predicate = ItemFilter {
            types: vec!["chosen".into()],
            properties: vec![],
        }
        .into();
    }
    for source in [
        DateSourceSelector::Unit,
        seek_related_source(DateSourceOwner::Edge),
        restricted,
    ] {
        let mut value = query("seek-source");
        value.fields = vec![value.fields[0].clone(), value.fields[3].clone()];
        value.fields[0].source = source;
        value.fields[1].source = seek_related_source(DateSourceOwner::Target);
        let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
        plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
        plan.admit(&tx).await.unwrap();
        assert_eq!(
            seek_extent_parity(&tx, &plan).await,
            ([Some(selected), Some(selected), None, None], false)
        );
        let buckets = [plan
            .calendar
            .bucket(DateGroupKey::Year { year: 2024 })
            .unwrap()];
        assert_eq!(
            seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 1).await,
            vec![buckets[0].range.start_day]
        );
    }
    // A higher priority on another owner defeats the lower candidate only
    // after proving the complete unit's dates, not by inspecting that raw owner.
    let mut value = query("seek-owner");
    for field in &mut value.fields {
        field.source = seek_related_source(DateSourceOwner::Target);
    }
    for reduce in [
        DateSourceReduce::Earliest,
        DateSourceReduce::Latest,
        DateSourceReduce::AnyInRange,
    ] {
        value.reduce = reduce;
        let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
        plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
        plan.admit(&tx).await.unwrap();
        assert_eq!(
            seek_extent_parity(&tx, &plan).await,
            ([Some(selected), Some(selected), None, None], false)
        );
        let buckets: Vec<_> = [2024, 2025]
            .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
            .into();
        assert_eq!(
            seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 2).await,
            vec![buckets[0].range.start_day]
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_constraints_and_calendar_year_month_filters_match_general() {
    let (store, key) = fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let mut value = query("work");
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
    for (filter, bounds, unknown, expected_days) in [
        (
            DateMemberFilter::CalendarRange {
                start_day: Some(-1),
                end_day: Some(1),
            },
            [Some(-1), Some(42), Some(0), Some(0)],
            false,
            vec![-1, 0],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Year { year: 1969 },
            },
            [Some(-1), Some(-1), Some(-2), Some(-2)],
            false,
            vec![-2, -1],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Year { year: 1970 },
            },
            [Some(42), Some(42), Some(0), Some(0)],
            false,
            vec![0],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Month {
                    year: 1970,
                    month: 1,
                },
            },
            [Some(42), Some(42), Some(0), Some(0)],
            false,
            vec![0],
        ),
        (
            DateMemberFilter::CivilRange {
                start_day: -2,
                end_day: 1,
            },
            [None, None, Some(-2), Some(0)],
            false,
            vec![-2, 0],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Day {
                    year: 1969,
                    month: 12,
                    day: 31,
                },
            },
            [Some(-1), Some(-1), None, None],
            false,
            vec![-1],
        ),
        (
            DateMemberFilter::InstantRange {
                start_ms: -1,
                end_ms: 43,
            },
            [Some(-1), Some(42), None, None],
            false,
            vec![-1, 0],
        ),
        (
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
            [None; 4],
            true,
            vec![],
        ),
    ] {
        let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
        plan.set_calendar_filter(&filter).unwrap();
        plan.admit(&tx).await.unwrap();
        assert_eq!(
            seek_extent_parity(&tx, &plan).await,
            (bounds, unknown),
            "{filter:?}"
        );
        let buckets: Vec<_> = [-2, -1, 0, 31]
            .into_iter()
            .map(|day| {
                plan.calendar
                    .bucket(calendar::key_at(day, DateGranularity::Day).unwrap())
                    .unwrap()
            })
            .collect();
        for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
            let mut expected = expected_days.clone();
            if direction == ItemSortDirection::Desc {
                expected.reverse();
            }
            expected.truncate(2); // limit + the lookahead row
            assert_eq!(
                seek_group_parity(&tx, &plan, &buckets, direction, 1).await,
                expected,
                "{filter:?}"
            );
        }
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_supplied_units_remain_the_membership_authority() {
    let (store, key) = fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let mut plan = selection::Selection::new(&input, &key, &query("work")).unwrap();
    let units = Query::select()
        .expr_as(col("i", "item_id"), Alias::new("unit_id"))
        .expr_as(col("i", "local_id"), Alias::new("unit_key"))
        .from(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(&key, "i"))
        .and_where(col("i", "alive").eq(true))
        .and_where(col("i", "title").eq("published"))
        .to_owned();
    plan.use_units(units, None).unwrap();
    plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
    plan.admit(&tx).await.unwrap();
    let sql = seek::extent(&plan)
        .unwrap()
        .unwrap()
        .to_string(SqliteQueryBuilder);
    assert!(sql.contains("\"date_seek_units\""));
    assert_eq!(
        seek_extent_parity(&tx, &plan).await,
        ([None, None, Some(0), Some(0)], false)
    );
    let buckets: Vec<_> = [1969, 1970]
        .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
        .into();
    assert_eq!(
        seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 1).await,
        vec![buckets[1].range.start_day]
    );
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn seek_retained_extents_and_groups_survive_date_changes_and_owner_deletion() {
    let (store, key) = fixture().await;
    let made = store
        .item_mutate(
            &key,
            "seek-retained-seed",
            None,
            &[
                create(
                    "deleted",
                    &["seek-retained"],
                    json!({"first_import": {"day": -1}}),
                ),
                create(
                    "changed",
                    &["seek-retained"],
                    json!({"first_import": {"day": 0}}),
                ),
                create(
                    "unchanged",
                    &["seek-retained"],
                    json!({"first_import": {"day": 10}}),
                ),
                create("unknown", &["seek-retained"], json!({})),
            ],
        )
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "seek-retained-change",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(made.created_items["deleted"].clone()),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["changed"].clone()),
                    key: "first_import".into(),
                    value: Some(json!({"day": 32})),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["unknown"].clone()),
                    key: "first_import".into(),
                    value: Some(json!({"day": 1})),
                },
            ],
        )
        .await
        .unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    {
        let expected = [None, None, Some(1), Some(32)];
        let unknown = false;
        let days = vec![1, 10, 32];
        let input = QuerySource::resolve(&tx, &key).await.unwrap();
        let mut plan = selection::Selection::new(&input, &key, &query("seek-retained")).unwrap();
        plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
        plan.admit(&tx).await.unwrap();
        let sql = seek::extent(&plan)
            .unwrap()
            .unwrap()
            .to_string(SqliteQueryBuilder);
        assert!(!sql.contains("\"date_seek_units\""));
        assert_eq!(seek_extent_parity(&tx, &plan).await, (expected, unknown));
        let buckets: Vec<_> = [-1, 0, 1, 10, 32]
            .into_iter()
            .map(|day| {
                plan.calendar
                    .bucket(calendar::key_at(day, DateGranularity::Day).unwrap())
                    .unwrap()
            })
            .collect();
        assert_eq!(
            seek_group_parity(&tx, &plan, &buckets, ItemSortDirection::Asc, 8).await,
            days
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[test]
fn seek_budget_overflow_returns_none_while_general_builders_remain_valid() {
    let input = QuerySource::current();
    let key = ItemSpaceKey {
        app_id: "seek-budget".into(),
        workspace_id: "pure-builder".into(),
    };
    let mut value = query("work");
    value.fields = (0..8)
        .map(|index| {
            let mut field = value.fields[0].clone();
            field.name = format!("field-{index}");
            let mut source = seek_related_source(DateSourceOwner::Target);
            if let DateSourceSelector::Related { steps, .. } = &mut source {
                steps[0].relation = format!("source-{index}");
            }
            field.source = source;
            field
        })
        .collect();
    let mut plan = selection::Selection::new(&input, &key, &value).unwrap();
    plan.set_calendar_filter(&DateMemberFilter::All).unwrap();
    let buckets = [plan
        .calendar
        .bucket(DateGroupKey::Year { year: 2024 })
        .unwrap()];
    for select in [
        sql::extent(&plan),
        sql::groups(&plan, &buckets, ItemSortDirection::Asc, 1).unwrap(),
    ] {
        assert_seek_bindings(&select);
    }
    assert!(seek::extent(&plan).unwrap().is_none());
    assert!(
        seek::groups(&plan, &buckets, ItemSortDirection::Asc, 1)
            .unwrap()
            .is_none()
    );
}

#[test]
fn seek_assertion_units_return_none_for_general_calendar_fallback() {
    let input = QuerySource::current();
    let key = ItemSpaceKey {
        app_id: "seek-unsupported".into(),
        workspace_id: "pure-builder".into(),
    };
    let mut value = query("work");
    value.fields.truncate(1);
    value.fields[0].source = DateSourceSelector::AssertionOwner {
        owner: AssertionOwner::TerminalTargetItem,
    };
    let request = ItemAssertionDates {
        fields: value.fields,
        reduce: value.reduce,
        constraints: vec![],
        group_tz: value.group_tz,
        filter: DateMemberFilter::All,
    };
    let DateSourceSelector::Related { steps, .. } = seek_related_source(DateSourceOwner::Target)
    else {
        unreachable!()
    };
    let units = Query::select()
        .columns(["unit_id", "assertion_edge_id", "assertion_target_id"].map(Alias::new))
        .from(Alias::new("supplied_assertions"))
        .to_owned();
    let mut plan = selection::Selection::assertions(
        &input,
        &key,
        &request,
        units,
        UnitKey::Assertion { steps },
        vec![],
    )
    .unwrap();
    plan.set_calendar_filter(&request.filter).unwrap();
    let buckets = [plan
        .calendar
        .bucket(DateGroupKey::Year { year: 2024 })
        .unwrap()];
    assert!(seek::extent(&plan).unwrap().is_none());
    assert!(
        seek::groups(&plan, &buckets, ItemSortDirection::Asc, 1)
            .unwrap()
            .is_none()
    );
    assert_seek_bindings(&sql::extent(&plan));
    assert_seek_bindings(&sql::groups(&plan, &buckets, ItemSortDirection::Asc, 1).unwrap());
}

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
    fixture_at("sqlite::memory:").await
}

async fn fixture_at(url: &str) -> (Store, ItemSpaceKey) {
    let store = Store::open(url).await.unwrap();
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
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let plan = selection::Selection::new(&input, &key, &query("work")).unwrap();
    plan.admit(&tx).await.unwrap();
    let select = sql::extent(&plan);
    let sql = select.to_string(SqliteQueryBuilder);
    assert!(sql.contains("DENSE_RANK"), "must exercise generic ranking");
    assert_eq!(
        sql.matches("FROM \"date_owners_0\" AS \"do\" CROSS JOIN \"weft_item_eav_date\" AS \"dt\"")
            .count(),
        10,
        "{sql}"
    );
    assert_eq!(sql.matches("FROM \"date_selected\" AS \"u\"").count(), 1);
    let details = explain(&tx, select).await.unwrap();
    let probes: Vec<_> = details
        .iter()
        .filter(|line| line.starts_with("SEARCH dt ") || line.starts_with("SCAN dt "))
        .collect();
    assert_eq!(probes.len(), 10, "{details:#?}");
    for probe in probes {
        assert!(
            probe.starts_with("SEARCH dt USING PRIMARY KEY ("),
            "{probe}"
        );
        for key in ["space_id=?", "owner_kind=?", "owner_key=?", "path_id=?"] {
            assert!(probe.contains(key), "missing {key}: {probe}");
        }
    }
    assert!(
        details
            .iter()
            .all(|line| !line.contains("weft_item_eav_date_order")),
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
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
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
        plan.admit(&tx).await.unwrap();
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
    related_fixture_at("sqlite::memory:").await
}

#[tokio::test]
async fn scoped_date_assertions_keep_priority_and_page_order() {
    scoped_date_assertions("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_scoped_date_assertions_keep_priority_and_page_order() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    scoped_date_assertions(&url).await;
}

async fn scoped_date_assertions(url: &str) {
    let (store, key) = fixture_at(url).await;
    let group = format!("{}first", "a".repeat(64));
    let other_group = format!("{}second", "a".repeat(64));
    let start = millis("2024-08-08T16:00Z");
    let end = millis("2024-08-09T16:00Z");
    let mut seed = vec![create(
        "index-folder",
        &[PROPERTY_SCHEMA_TYPE],
        json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
            name: "folder".into(),
            value_index: true,
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        }}),
    )];
    for (name, kind, owner_group, primary, fallback) in [
        ("third", "allowed", &group, Some(end - 1), None),
        ("second", "allowed", &group, None, Some(start + 1)),
        ("first", "allowed", &group, Some(start), None),
        (
            "early-primary",
            "allowed",
            &group,
            Some(start - 1),
            Some(start),
        ),
        ("next-day", "allowed", &group, Some(end), None),
        ("excluded-unit", "excluded", &group, Some(start), None),
        (
            "different-group",
            "allowed",
            &other_group,
            Some(start),
            None,
        ),
    ] {
        let mut dates = json!({"folder": owner_group});
        if let Some(at) = primary {
            dates["first_import"] = json!({"ms": at, "day": day("2024-08-07")});
        }
        if let Some(at) = fallback {
            dates["filesystembirth"] = json!({"ms": at});
        }
        let child = format!("{name}-item");
        seed.extend([
            create(name, &["dated-folder", kind], dates),
            create(&child, &["artifact"], json!({})),
            artifact_link(name, &child),
        ]);
    }
    store
        .item_mutate(&key, "scoped-date-assertions", None, &seed)
        .await
        .unwrap();
    let mut selection = query("dated-folder");
    selection.group_tz = DateTimeZone::Named {
        name: "Asia/Shanghai".into(),
    };
    let direct_group = ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["folder".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String(group),
        },
    };
    let mut request = ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: ItemSelectionScope {
                selection: ItemSelection::Dated {
                    selection,
                    filter: DateMemberFilter::Group {
                        key: DateGroupKey::Day {
                            year: 2024,
                            month: 8,
                            day: 9,
                        },
                    },
                },
                groups: vec![],
                unit_predicate: ItemFilter {
                    types: vec!["allowed".into()],
                    properties: vec![],
                }
                .into(),
                generation: "scoped-date-assertions".into(),
            },
            steps: vec![DateRelationStep {
                relation: "artifact".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: ItemPredicate::default(),
            }],
            groups: vec![],
            dates: None,
            expected: ItemReadVersion::from(&store.item_state(&key).await.unwrap()),
        },
        order: vec![ItemAssertionOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        identity: None,
        after: String::new(),
        limit: 2,
    };
    for (groups, expected) in [
        (
            vec![],
            vec![
                "different-group-item",
                "first-item",
                "second-item",
                "third-item",
            ],
        ),
        (
            vec![direct_group],
            vec!["first-item", "second-item", "third-item"],
        ),
    ] {
        request.selection.scope.groups = groups;
        request.after.clear();
        let explained = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Assertions {
                    request: request.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            explained.iter().any(|step| step.contains("group_prop")),
            !request.selection.scope.groups.is_empty(),
            "{explained:#?}"
        );
        let mut actual = Vec::new();
        for cursor in 0..2 {
            let page = store
                .item_selection_assertions(&key, &request)
                .await
                .unwrap();
            assert_eq!(page.has_more, cursor == 0);
            actual.extend(page.entries.into_iter().map(|entry| entry.item.title));
            request.after = page.through;
        }
        assert_eq!(actual, expected);
        let end = store
            .item_selection_assertions(&key, &request)
            .await
            .unwrap();
        assert!(end.entries.is_empty() && !end.has_more);
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn target_relation_group_drives_date_seek_and_avoids_witness_subqueries() {
    let rel_link = |parent: &str, relation: &str, child: &str| ItemMutation::Link {
        temp_id: format!("{parent}-{relation}-{child}"),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec![],
        name: child.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    };
    let (store, key) = fixture_at("sqlite::memory:").await;
    let start = millis("2024-08-08T16:00Z");
    let end = millis("2024-08-09T16:00Z");
    let mut seed = vec![
        create(
            "index-provider",
            &[PROPERTY_SCHEMA_TYPE],
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: "provider".into(),
                value_index: true,
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }}),
        ),
        create("creator-a", &["author"], json!({})),
        create("creator-b", &["author"], json!({})),
        create("work-a1", &["work"], json!({})),
        create("work-a2", &["work"], json!({})),
        create("work-b1", &["work"], json!({})),
        rel_link("creator-a", "authored", "work-a1"),
        rel_link("creator-a", "authored", "work-a2"),
        rel_link("creator-b", "authored", "work-b1"),
    ];
    for (name, work, ts) in [
        ("art-a1-1", Some("work-a1"), start),
        ("art-a1-2", Some("work-a1"), start + 10),
        ("art-a1-next-day", Some("work-a1"), end),
        ("art-a2-1", Some("work-a2"), start + 20),
        ("art-b1-1", Some("work-b1"), start + 30),
        ("art-orphan", None, start + 40),
    ] {
        let file = format!("{name}-file");
        seed.extend([
            create(
                name,
                &["dated-artifact"],
                json!({"provider": "p1", "first_import": {"ms": ts}}),
            ),
            create(&file, &["file"], json!({})),
            rel_link(name, "file", &file),
        ]);
        if let Some(work) = work {
            seed.push(rel_link(work, "artifact", name));
        }
    }
    let made = store
        .item_mutate(&key, "target-group-seek", None, &seed)
        .await
        .unwrap();
    let mut selection = query("dated-artifact");
    selection.fields.truncate(2);
    selection.group_tz = DateTimeZone::Named {
        name: "Asia/Shanghai".into(),
    };
    let day_filter = DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 2024,
            month: 8,
            day: 9,
        },
    };
    let work_step = DateRelationStep {
        relation: "artifact".into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemFilter {
            types: vec!["work".into()],
            properties: vec![],
        }
        .into(),
    };
    let creator_step = DateRelationStep {
        relation: "authored".into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    };
    let work_a1_group = ItemGroupConstraint {
        selector: ItemGroupSelector::Target {
            steps: vec![work_step.clone()],
        },
        key: ItemGroupKey::Target {
            id: made.created_items["work-a1"].clone(),
        },
    };
    let creator_a_group = ItemGroupConstraint {
        selector: ItemGroupSelector::Target {
            steps: vec![work_step.clone(), creator_step],
        },
        key: ItemGroupKey::Target {
            id: made.created_items["creator-a"].clone(),
        },
    };
    let provider_group = ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("p1".into()),
        },
    };
    let missing_target_group = ItemGroupConstraint {
        selector: ItemGroupSelector::Target {
            steps: vec![work_step.clone()],
        },
        key: ItemGroupKey::Target {
            id: "00000000-0000-4000-8000-000000000099".into(),
        },
    };

    let make_assertions = |groups: Vec<ItemGroupConstraint>| ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: ItemSelectionScope {
                selection: ItemSelection::Dated {
                    selection: selection.clone(),
                    filter: day_filter.clone(),
                },
                groups,
                unit_predicate: ItemPredicate::default(),
                generation: "target-group-seek".into(),
            },
            steps: vec![DateRelationStep {
                relation: "file".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: ItemPredicate::default(),
            }],
            groups: vec![],
            dates: None,
            expected: ItemReadVersion::from(&made.state),
        },
        order: vec![ItemAssertionOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        identity: None,
        after: String::new(),
        limit: 16,
    };

    // 1-hop Target group drives via group_target + weft_item_children.
    let one_hop = make_assertions(vec![work_a1_group.clone()]);
    let explained = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: one_hop.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        explained.iter().any(|step| step.contains("group_target")),
        "{explained:#?}"
    );
    assert!(
        explained.iter().any(|step| {
            step.contains("group_rel_e0")
                && (step.contains("weft_item_children")
                    || step.contains("weft_item_relation_children"))
                && step.contains("parent_key=?")
        }),
        "{explained:#?}"
    );
    assert!(
        !explained.iter().any(|step| {
            step.contains("w_e0")
                && step.contains("weft_item_relation_children")
                && !step.contains("parent_key=?")
        }),
        "correlated group constraint must seek unit adjacency, not scan all relation edges: {explained:#?}"
    );
    assert!(
        !explained.iter().any(|step| step.contains("group_prop")),
        "{explained:#?}"
    );
    let page = store
        .item_selection_assertions(&key, &one_hop)
        .await
        .unwrap();
    let titles: Vec<_> = page.entries.into_iter().map(|e| e.item.title).collect();
    assert_eq!(titles, vec!["art-a1-1-file", "art-a1-2-file"]);

    // 2-hop Target group drives via group_rel_e1 -> group_rel_t0 -> group_rel_e0.
    let two_hop = make_assertions(vec![creator_a_group.clone()]);
    let explained = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: two_hop.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        explained.iter().any(|step| step.contains("group_rel_e1")),
        "{explained:#?}"
    );
    let page = store
        .item_selection_assertions(&key, &two_hop)
        .await
        .unwrap();
    let titles: Vec<_> = page.entries.into_iter().map(|e| e.item.title).collect();
    assert_eq!(
        titles,
        vec!["art-a1-1-file", "art-a1-2-file", "art-a2-1-file"]
    );

    // Combined [2-hop, 1-hop, unit property] prefers shortest 1-hop Target.
    let combined = make_assertions(vec![creator_a_group.clone(), work_a1_group, provider_group]);
    let explained = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: combined.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        explained.iter().any(|step| step.contains("group_rel_e0")),
        "{explained:#?}"
    );
    assert!(
        !explained
            .iter()
            .any(|step| step.contains("group_rel_e1") || step.contains("group_prop")),
        "{explained:#?}"
    );
    let page = store
        .item_selection_assertions(&key, &combined)
        .await
        .unwrap();
    let titles: Vec<_> = page.entries.into_iter().map(|e| e.item.title).collect();
    assert_eq!(titles, vec!["art-a1-1-file", "art-a1-2-file"]);

    // Non-existent target UUID returns empty cleanly.
    let absent = make_assertions(vec![missing_target_group]);
    let page = store
        .item_selection_assertions(&key, &absent)
        .await
        .unwrap();
    assert!(page.entries.is_empty());

    // Target group listing paginates works + trailing Missing without witness subqueries.
    let mut group_req = ItemGroupRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Dated {
                selection: selection.clone(),
                filter: day_filter,
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "target-group-list".into(),
        },
        selector: ItemGroupSelector::Target {
            steps: vec![work_step],
        },
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 2,
    };
    let explained = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Groups {
                request: group_req.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        !explained.iter().any(|step| step.contains("witness")),
        "{explained:#?}"
    );
    let mut collected = Vec::new();
    loop {
        let page = store.item_selection_groups(&key, &group_req).await.unwrap();
        collected.extend(page.entries);
        if !page.has_more {
            break;
        }
        group_req.after = page.through;
    }
    let mut expected_targets = vec![
        made.created_items["work-a1"].clone(),
        made.created_items["work-a2"].clone(),
        made.created_items["work-b1"].clone(),
    ];
    expected_targets.sort();
    let mut expected: Vec<_> = expected_targets
        .into_iter()
        .map(|id| ItemGroupKey::Target { id })
        .collect();
    expected.push(ItemGroupKey::Missing);
    assert_eq!(collected, expected);

    // Narrow Target-group ItemSelectionDateGroupRequest uses forward materialized
    // date_selected instead of reverse-scanning global time paths.
    let calendar_req = ItemSelectionDateGroupRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Dated {
                selection: selection.clone(),
                filter: DateMemberFilter::All,
            },
            groups: vec![creator_a_group.clone()],
            unit_predicate: ItemPredicate::default(),
            generation: "target-calendar-forward".into(),
        },
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Desc,
        after: String::new(),
        limit: 1,
        expected: ItemReadVersion::from(&made.state),
    };
    let cal_page = store
        .item_selection_date_groups(&key, &calendar_req)
        .await
        .unwrap();
    assert_eq!(cal_page.entries, vec![DateGroupKey::Year { year: 2024 }]);
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let mut forward_plan = selection::Selection::new(&input, &key, &selection).unwrap();
    let narrow_units = seek::target_group_owners(&input, &key, &[creator_a_group])
        .unwrap()
        .unwrap();
    let narrow_units = Query::select()
        .expr_as(col("i", "item_id"), "unit_id")
        .expr_as(col("i", "local_id"), "unit_key")
        .from_subquery(narrow_units, "t")
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(&key, "i"))
        .and_where(col("i", "alive").eq(true))
        .and_where(col("i", "local_id").eq(col("t", "unit_key")))
        .to_owned();
    forward_plan.use_units(narrow_units, None).unwrap();
    forward_plan.admit(&tx).await.unwrap();
    let mut reads = Reads {
        tx: &tx,
        plans: Some(vec![]),
    };
    let direct_page = groups::page(
        &mut reads,
        &key,
        &forward_plan,
        &DateGroupRequest {
            selection: selection.clone(),
            granularity: DateGranularity::Year,
            parent: None,
            direction: ItemSortDirection::Desc,
            after: String::new(),
            limit: 1,
        },
        ItemReadVersion::from(&made.state),
    )
    .await
    .unwrap();
    let cal_explain = reads.plans.unwrap();
    assert_eq!(direct_page.entries, cal_page.entries);
    assert!(
        cal_explain
            .iter()
            .any(|step| step.contains("MATERIALIZE date_selected")),
        "{cal_explain:#?}"
    );
    assert!(
        !cal_explain
            .iter()
            .any(|step| step.contains("date_seek_paths")),
        "{cal_explain:#?}"
    );
    tx.rollback().await.unwrap();

    store.close().await.unwrap();
}

#[tokio::test]
async fn selective_step_targets_reverse_drive_groups_and_assertions() {
    let rel_link = |parent: &str, relation: &str, child: &str| ItemMutation::Link {
        temp_id: format!("{parent}-{relation}-{child}"),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec![],
        name: child.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    };
    let (store, key) = fixture().await;
    let mut seed = vec![
        create(
            "provider-idx",
            &[PROPERTY_SCHEMA_TYPE],
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: "provider".into(),
                value_index: true,
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }}),
        ),
        create(
            "parent-dir-idx",
            &[PROPERTY_SCHEMA_TYPE],
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: "parent_dir".into(),
                value_index: true,
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }}),
        ),
        create(
            "tags-idx",
            &[PROPERTY_SCHEMA_TYPE],
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: "tags".into(),
                value_index: true,
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::Many,
                ref_types: vec![],
            }}),
        ),
    ];
    for (idx, (prov, dir, tags)) in [
        ("local", "a/b", json!(["a/a", "a/z"])),
        ("local", "a/b/c", json!(["a/b/c"])),
        ("local", "a/b/d", json!(["a/b/d"])),
        ("local", "x/y", json!(["x/y"])),
        ("other", "a/b/c", json!(["a/b/c"])),
    ]
    .into_iter()
    .enumerate()
    {
        let work = format!("w-{idx}");
        let loc = format!("loc-{idx}");
        seed.extend([
            create(&work, &["work"], json!({"provider": prov})),
            create(
                &loc,
                &["location"],
                json!({"parent_dir": dir, "tags": tags}),
            ),
            rel_link(&work, "located", &loc),
        ]);
    }
    let made = store
        .item_mutate(&key, "reverse-step-driver", None, &seed)
        .await
        .unwrap();
    let local_scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery::matching(
                ItemFilter {
                    types: vec!["work".into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["provider".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String("local".into()),
                    }],
                }
                .into(),
            ),
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "rev-step".into(),
    };

    // 1. Clean single-scalar bounded range reverse-drives Property groups (subdirs)
    // and preserves exact Missing semantics without materializing selection_units.
    let subdirs_req = ItemGroupRequest {
        scope: local_scope.clone(),
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![DateRelationStep {
                    relation: "located".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: ItemFilter {
                        types: vec!["location".into()],
                        properties: vec![
                            ItemPropertyFilter {
                                path: vec!["parent_dir".into()],
                                operator: ItemPropertyOperator::Gte,
                                value: ItemScalar::String("a/b/".into()),
                            },
                            ItemPropertyFilter {
                                path: vec!["parent_dir".into()],
                                operator: ItemPropertyOperator::Lt,
                                value: ItemScalar::String("a/b0".into()),
                            },
                        ],
                    }
                    .into(),
                }],
                owner: DateSourceOwner::Target,
            },
            path: vec!["parent_dir".into()],
        },
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 16,
    };
    let explained = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Groups {
                request: subdirs_req.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        explained
            .iter()
            .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
        "{explained:#?}"
    );
    assert!(
        !explained.iter().any(|s| s.contains("MATERIALIZE gp")),
        "{explained:#?}"
    );
    assert!(
        explained
            .iter()
            .any(|s| s.contains("weft_item_eav_str_owner")),
        "{explained:#?}"
    );
    assert!(
        !explained
            .iter()
            .any(|s| s.contains("MATERIALIZE selection_units")),
        "{explained:#?}"
    );
    let page = store
        .item_selection_groups(&key, &subdirs_req)
        .await
        .unwrap();
    assert_eq!(
        page.entries,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/b/c".into()),
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/b/d".into()),
            },
            ItemGroupKey::Missing,
        ]
    );

    // 2. Multi-value (Cardinality::Many) range must NOT collapse lower/upper bounds
    // onto one EAV row, so `["a/a", "a/z"]` still matches EXISTS(>= "a/b/") AND EXISTS(< "a/b0").
    let many_req = ItemGroupRequest {
        scope: local_scope.clone(),
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![DateRelationStep {
                    relation: "located".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: ItemFilter {
                        types: vec!["location".into()],
                        properties: vec![
                            ItemPropertyFilter {
                                path: vec!["tags".into()],
                                operator: ItemPropertyOperator::Gte,
                                value: ItemScalar::String("a/b/".into()),
                            },
                            ItemPropertyFilter {
                                path: vec!["tags".into()],
                                operator: ItemPropertyOperator::Lt,
                                value: ItemScalar::String("a/b0".into()),
                            },
                        ],
                    }
                    .into(),
                }],
                owner: DateSourceOwner::Target,
            },
            path: vec!["tags".into()],
        },
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 16,
    };
    let many_page = store.item_selection_groups(&key, &many_req).await.unwrap();
    assert!(
        many_page.entries.contains(&ItemGroupKey::Scalar {
            value: ItemScalar::String("a/a".into()),
        }),
        "{:?}",
        many_page.entries
    );

    // 3. Exact Eq on target_predicate reverse-drives ItemAssertionRequest (direct files).
    let files_req = ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: local_scope,
            steps: vec![DateRelationStep {
                relation: "located".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: ItemFilter {
                    types: vec!["location".into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["parent_dir".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String("a/b".into()),
                    }],
                }
                .into(),
            }],
            groups: vec![],
            dates: None,
            expected: ItemReadVersion::from(&made.state),
        },
        order: vec![],
        identity: None,
        after: String::new(),
        limit: 16,
    };
    let file_explain = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: files_req.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        file_explain
            .iter()
            .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
        "{file_explain:#?}"
    );
    let file_page = store
        .item_selection_assertions(&key, &files_req)
        .await
        .unwrap();
    assert_eq!(file_page.entries.len(), 1);
    assert_eq!(file_page.entries[0].item.id, made.created_items["loc-0"]);

    store.close().await.unwrap();
}

mod perf_parity_tests;

async fn related_fixture_at(url: &str) -> (Store, ItemSpaceKey) {
    let (store, key) = fixture_at(url).await;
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
    plan.use_units(units, None).unwrap();
    plan.calendar_filter = Some(Expr::val(true));
    plan
}

#[tokio::test]
async fn related_calendar_extent_groups_and_unknown_probe_targets_after_edges() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let plan = related_calendar_plan(&input, &key);
    plan.admit(&tx).await.unwrap();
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
                sql.matches("CROSS JOIN \"weft_item_eav_date\" AS \"dt\"")
                    .count(),
                10
            );
        }
        let details = explain(&tx, select).await.unwrap();
        let edge = details
            .iter()
            .position(|line| line.starts_with("SEARCH source_e0 "))
            .unwrap();
        let target = details
            .iter()
            .position(|line| line.starts_with("SEARCH source_t0 "))
            .unwrap();
        assert!(edge < target, "{details:#?}");
        assert!(details[edge].contains("parent_key=?"), "{details:#?}");
        for line in details.iter().filter(|line| {
            line.starts_with("SEARCH source_t0 ") || line.starts_with("SCAN source_t0 ")
        }) {
            assert!(
                line.starts_with("SEARCH source_t0 ") && line.contains("rowid=?"),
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
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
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
            plan.admit(&tx).await.unwrap();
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

fn year_root_request(
    selection: DateQuery,
    expected: ItemReadVersion,
) -> ItemSelectionDateGroupRequest {
    ItemSelectionDateGroupRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Dated {
                selection,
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
        expected,
    }
}

#[tokio::test]
async fn year_root_live_seek_only_matching_items() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    {
        let input = QuerySource::resolve(&tx, &key).await.unwrap();
        let request = year_root_request(related_query(), input.version().clone());
        let outer = Plan::new(&input, &key, &request.scope).unwrap();
        outer.admit(&tx).await.unwrap();
        assert!(outer.calendar_units(&request).unwrap().is_none());
        let date = outer.date.unwrap();
        let mut plan = date.plan;
        plan.set_calendar_filter(&date.filter).unwrap();
        // Include unrelated Works' extrema and losing dates from the right Work.
        let buckets: Vec<_> = [1780, 1790, 1800, 1890, 1900, 2023, 2024, 2025, 2026, 2027]
            .map(|year| plan.calendar.bucket(DateGroupKey::Year { year }).unwrap())
            .into();
        let extent = seek::extent(&plan).unwrap().unwrap();
        let window = seek::groups(&plan, &buckets, ItemSortDirection::Desc, 8)
            .unwrap()
            .unwrap();
        for (has_unknown_probe, select) in [(true, &extent), (false, &window)] {
            assert_seek_bindings(select);
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                let sql = backend.build(select).sql;
                assert!(!sql.contains("\"date_seek_units\""));
                assert_eq!(sql.contains("\"date_units\""), has_unknown_probe);
                assert!(sql.contains("\"ft\".\"owner_key\" = \"seek_unit\".\"local_id\""));
            }
            let details = explain(&tx, select.clone()).await.unwrap();
            assert!(
                details
                    .iter()
                    .any(|line| line.starts_with("SEARCH seek_time ")
                        && line.contains("weft_item_eav_date_order")),
                "{details:#?}"
            );
            assert!(
                details.iter().all(|line| !line.contains("date_seek_units")
                    && !line.starts_with("SEARCH admitted ")
                    && !matches!(
                        line.as_str(),
                        "MATERIALIZE date_units"
                            | "MATERIALIZE date_candidate_units"
                            | "MATERIALIZE date_eligible"
                    )),
                "{details:#?}"
            );
        }
        let actual = extent_signature(&tx, extent).await;
        assert_eq!(actual, extent_signature(&tx, sql::extent(&plan)).await);
        assert_eq!(
            actual,
            (
                [
                    Some(millis("2023-01-01T00:00Z")),
                    Some(millis("2026-05-06T00:00Z")),
                    Some(day("2024-02-03")),
                    Some(day("2027-06-07")),
                ],
                true
            )
        );
        let actual = group_days(&tx, window).await;
        assert_eq!(
            actual,
            group_days(
                &tx,
                sql::groups(&plan, &buckets, ItemSortDirection::Desc, 8).unwrap()
            )
            .await
        );
        assert_eq!(
            actual,
            buckets[5..]
                .iter()
                .rev()
                .map(|bucket| bucket.range.start_day)
                .collect::<Vec<_>>()
        );
    }
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[test]
fn year_root_keeps_outer_units_for_constrained_or_projected_selections() {
    let input = QuerySource::current();
    let key = ItemSpaceKey {
        app_id: "year-root".into(),
        workspace_id: "outer-units".into(),
    };
    let mut value = query("work");
    value.fields.truncate(1);
    let request = |selection| year_root_request(selection, input.version().clone());
    let supplied = |req: ItemSelectionDateGroupRequest| {
        let outer = Plan::new(&input, &key, &req.scope).unwrap();
        assert!(outer.calendar_units(&req).unwrap().is_some(), "{req:?}");
    };
    let mut grouped = request(value.clone());
    grouped.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["group".into()],
        },
        key: ItemGroupKey::Missing,
    });
    supplied(grouped);
    let mut sparse = request(value.clone());
    sparse.scope.unit_predicate = ItemPredicate::Ids { ids: vec![] };
    supplied(sparse);
    let mut month = request(value.clone());
    month.granularity = DateGranularity::Month;
    month.parent = Some(DateGroupKey::Year { year: 2024 });
    supplied(month);
    let mut filtered = request(value.clone());
    let ItemSelection::Dated { filter, .. } = &mut filtered.scope.selection else {
        unreachable!()
    };
    *filter = DateMemberFilter::CivilRange {
        start_day: 0,
        end_day: 1,
    };
    supplied(filtered);
    let DateSourceSelector::Related { steps, .. } = seek_related_source(DateSourceOwner::Target)
    else {
        unreachable!()
    };
    for unit in [
        DateUnitSelector::RelationPath { steps },
        DateUnitSelector::Ref {
            path: vec!["ref".into()],
            target_predicate: ItemPredicate::default(),
        },
    ] {
        supplied(request(DateQuery {
            unit,
            ..value.clone()
        }));
    }
    let mut scoped = value.clone();
    scoped.query.scope = ItemQueryScope::Roots {
        relation: "parent".into(),
    };
    supplied(request(scoped));
    value.constraints.push(DateConstraint {
        field: value.fields[0].clone(),
        reduce: value.reduce,
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        },
    });
    supplied(request(value));
}

#[test]
fn year_root_wide_predicate_keeps_shared_seek_within_budget() {
    let input = QuerySource::current();
    let key = ItemSpaceKey {
        app_id: "year-root".into(),
        workspace_id: "bind-budget".into(),
    };
    let mut value = related_query();
    // Two selectors produce four endpoint probes. These prefix alternatives
    // fit admission once but repeated per endpoint would exceed 900 binds.
    value.fields = vec![value.fields[0].clone(), value.fields[3].clone()];
    for field in &mut value.fields {
        field.civil_path = None;
    }
    value.query.predicate = ItemPredicate::Or {
        predicates: (0..128)
            .map(|n| ItemPredicate::Title {
                value: format!("prefix-{n}"),
                prefix: true,
            })
            .collect(),
    };
    let plan = selection::Selection::new(&input, &key, &value).unwrap();
    let select = seek::extent(&plan)
        .unwrap()
        .expect("shared seek must still fit");
    assert_seek_bindings(&select);
    assert!(
        select
            .to_string(SqliteQueryBuilder)
            .contains("\"date_seek_units\"")
    );
}

#[tokio::test]
async fn related_calendar_preserves_fallback_earliest_drill_and_unknown_tail() {
    let (store, key) = related_fixture().await;
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let root = year_root_request(related_query(), input.version().clone());
    tx.rollback().await.unwrap();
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

mod incremental_members {
    use super::*;

    fn day_filter() -> DateMemberFilter {
        DateMemberFilter::Group {
            key: DateGroupKey::Day {
                year: 2024,
                month: 8,
                day: 9,
            },
        }
    }

    fn selection() -> DateQuery {
        let mut value = related_query();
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
        value
    }

    fn request() -> DateMemberRequest {
        DateMemberRequest {
            selection: selection(),
            filter: day_filter(),
            order: vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            after: String::new(),
            limit: 32,
        }
    }

    fn item_request(request: &DateMemberRequest) -> ItemSelectionMemberRequest {
        ItemSelectionMemberRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Dated {
                    selection: request.selection.clone(),
                    filter: request.filter.clone(),
                },
                groups: vec![],
                unit_predicate: ItemPredicate::default(),
                generation: "incremental-members".into(),
            },
            order: request.order.clone(),
            after: String::new(),
            limit: request.limit,
        }
    }

    async fn fixture() -> (Store, ItemSpaceKey) {
        fixture_at("sqlite::memory:").await
    }

    async fn fixture_at(url: &str) -> (Store, ItemSpaceKey) {
        let (store, key) = super::related_fixture_at(url).await;
        let mut seed = Vec::new();
        for index in 0..40 {
            let name = format!("page-{index:02}");
            let target = format!("page-artifact-{index:02}");
            let field = index % FIELDS.len();
            let date = if index % 2 == 0 {
                // Instant wins over the competing civil family in the same field.
                json!({"ms": millis("2024-08-08T16:00Z"), "day": day("1800-01-01")})
            } else {
                json!({"ms": "invalid", "day": day("2024-08-09")})
            };
            let mut unit = json!({"first_import": {"admit": 0}});
            let mut artifact = json!({});
            if field < 3 {
                artifact[FIELDS[field]] = date;
                // A lower-priority Unit date must not change the chosen field.
                unit["published"] = json!({"day": day("1800-01-01")});
            } else {
                unit[FIELDS[field]] = date;
            }
            seed.push(create(&name, &["calendar-work"], unit));
            seed.push(create(&target, &["artifact"], artifact));
            seed.push(artifact_link(&name, &target));
        }
        seed.extend([
            create("00-priority", &["calendar-work"], json!({"first_import": {"admit": 0}, "published": {"day": day("2024-08-09")}})),
            create("01-reduction", &["calendar-work"], json!({"first_import": {"admit": 0}})),
            create("02-constraint", &["calendar-work"], json!({"first_import": {"admit": 1}, "published": {"day": day("2024-08-09")}})),
            create("03-unknown", &["calendar-work"], json!({"first_import": {"admit": 0, "ms": 0}, "published": {"ms": "12", "day": null}})),
            create("priority-date", &["artifact"], json!({"first_import": {"day": day("2024-08-08")}})),
            create("reduction-early", &["artifact"], json!({"first_import": {"day": day("2024-08-08")}})),
            create("reduction-late", &["artifact"], json!({"first_import": {"day": day("2024-08-09")}})),
            artifact_link("00-priority", "priority-date"),
            artifact_link("01-reduction", "reduction-early"),
            artifact_link("01-reduction", "reduction-late"),
        ]);
        store
            .item_mutate(&key, "member-pages", None, &seed)
            .await
            .unwrap();
        (store, key)
    }

    async fn ids(tx: &DatabaseTransaction, select: SelectStatement) -> Vec<String> {
        let mut ids: Vec<String> = tx
            .query_all(&select)
            .await
            .unwrap()
            .iter()
            .map(|row| physical_keys::uuid_result(row, "", "unit_id").unwrap())
            .collect();
        ids.sort();
        ids
    }

    async fn plan_parity(
        store: &Store,
        key: &ItemSpaceKey,
        request: &DateMemberRequest,
    ) -> Vec<String> {
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, key).await.unwrap();
        let date = DateUnitPlan::new(&input, key, &request.selection, &request.filter).unwrap();
        date.admit(&tx).await.unwrap();
        let selected = date.select();
        assert_seek_bindings(&selected);
        for sql in [
            selected.to_string(SqliteQueryBuilder),
            selected.to_string(PostgresQueryBuilder),
        ] {
            assert!(
                !sql.contains("\"date_selected\""),
                "global date rank: {sql}"
            );
            if matches!(
                &request.filter,
                DateMemberFilter::Group {
                    key: DateGroupKey::Day { .. }
                } | DateMemberFilter::CalendarRange { .. }
            ) {
                assert!(
                    sql.contains("\"date_seek_paths\""),
                    "binding budget must retain the mixed-source range driver: {sql}"
                );
            }
        }
        let expected = ids(
            &tx,
            date.plan
                .finish(sql::member_ids(&date.plan, &request.filter).unwrap()),
        )
        .await;
        assert_eq!(ids(&tx, selected).await, expected);
        tx.rollback().await.unwrap();
        expected
    }

    #[tokio::test]
    async fn mixed_five_field_members_page_after_admission_and_match_general_ids() {
        verify_mixed_date_pages("sqlite::memory:").await;
    }

    #[tokio::test]
    async fn conjunctive_ids_bound_day_members_before_and_after_analyze() {
        verify_id_day_members("sqlite::memory:").await;
    }

    #[test]
    fn ids_only_drive_the_date_query_when_required_on_its_owner() {
        let input = QuerySource::current();
        let key = ItemSpaceKey {
            app_id: "date-plan".into(),
            workspace_id: "predicate".into(),
        };
        let ids = ItemPredicate::Ids { ids: Vec::new() };
        let mut value = selection();
        let DateSourceSelector::Related { steps, .. } = &value.fields[0].source else {
            unreachable!()
        };
        for (predicate, owner_drives) in [
            (ids.clone(), true),
            (
                ItemPredicate::And {
                    predicates: vec![ids.clone()],
                },
                true,
            ),
            (
                ItemPredicate::Or {
                    predicates: vec![ids.clone()],
                },
                false,
            ),
            (
                ItemPredicate::Not {
                    predicate: Box::new(ids.clone()),
                },
                false,
            ),
            (steps[0].exists(ids), false),
        ] {
            value.query.predicate = predicate;
            let plan = selection::Selection::new(&input, &key, &value).unwrap();
            assert_eq!(
                plan.member_candidates(&day_filter(), &[])
                    .unwrap()
                    .is_none(),
                owner_drives
            );
        }
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
    async fn postgres_conjunctive_ids_bound_day_members() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        Store::migrate(&url).await.unwrap();
        verify_id_day_members(&url).await;
    }

    async fn verify_id_day_members(url: &str) {
        let (store, key) = related_fixture_at(url).await;
        let mut commands = Vec::new();
        for (work, first_import) in [
            ("on-day", Some("2026-06-06")),
            ("also-on-day", Some("2026-06-06")),
            ("wrong-day", Some("2026-06-07")),
            ("too-early", Some("2026-05-31")),
            ("missing-strict-date", None),
            ("unknown-date", None),
        ] {
            let properties = if work == "missing-strict-date" {
                json!({"published": {"day": day("2026-06-06")}})
            } else {
                json!({})
            };
            commands.push(create(work, &["calendar-work"], properties));
            if let Some(date) = first_import {
                let target = format!("{work}-file");
                commands.push(create(
                    &target,
                    &["artifact"],
                    json!({"first_import": {"day": day(date)}}),
                ));
                commands.push(artifact_link(work, &target));
            }
        }
        let created = store
            .item_mutate(&key, "id-bounded-works", None, &commands)
            .await
            .unwrap()
            .created_items;
        let mut member = request();
        member.selection = related_query();
        member.selection.constraints = vec![DateConstraint {
            field: member.selection.fields[0].clone(),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CalendarRange {
                start_day: Some(day("2026-06-01")),
                end_day: None,
            },
        }];
        member.filter = DateMemberFilter::Group {
            key: DateGroupKey::Day {
                year: 2026,
                month: 6,
                day: 6,
            },
        };
        let original = member.selection.query.predicate.clone();
        let predicate = |ids| ItemPredicate::And {
            predicates: vec![
                original.clone(),
                ItemPredicate::And {
                    predicates: vec![ItemPredicate::Ids { ids }],
                },
            ],
        };
        for (names, expected) in [
            (vec!["on-day"], vec!["on-day"]),
            (vec!["wrong-day"], vec![]),
            (vec!["too-early"], vec![]),
            (vec!["missing-strict-date"], vec![]),
            (vec!["unknown-date"], vec![]),
            (vec![], vec![]),
            (
                vec!["wrong-day", "also-on-day", "on-day"],
                vec!["also-on-day", "on-day"],
            ),
        ] {
            member.selection.query.predicate =
                predicate(names.iter().map(|name| created[*name].clone()).collect());
            let direct = store.item_date_members(&key, &member).await.unwrap();
            let embedded = store
                .item_selection_members(&key, &item_request(&member))
                .await
                .unwrap();
            let counted = store
                .item_date_count(
                    &key,
                    &DateCountRequest {
                        selection: member.selection.clone(),
                        filter: member.filter.clone(),
                        mode: DateCountMode::Exact,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                direct
                    .entries
                    .iter()
                    .map(|entry| entry.item.title.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                embedded
                    .entries
                    .iter()
                    .map(|item| item.title.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(counted.value, expected.len() as u64);
        }
        member.selection.query.predicate = predicate(vec![created["on-day"].clone()]);
        seed_unrelated_dates(&store, &key).await;
        for analyzed in [false, true] {
            if analyzed {
                store
                    .connection()
                    .execute_unprepared("ANALYZE")
                    .await
                    .unwrap();
            }
            let tx = store.item_query_snapshot().await.unwrap();
            let input = QuerySource::resolve(&tx, &key).await.unwrap();
            let plan = selection::Selection::new(&input, &key, &member.selection).unwrap();
            check_id_day_plans(&tx, &plan, &member, analyzed).await;

            let mut listing = member.selection.clone();
            listing.query.predicate = original.clone();
            let listing = selection::Selection::new(&input, &key, &listing).unwrap();
            let chosen = sql::selection_members(&listing, &member.filter, &[]).unwrap();
            assert!(
                tx.get_database_backend()
                    .build(&chosen)
                    .sql
                    .contains("date_seek_paths")
            );
            if tx.get_database_backend() == DbBackend::Sqlite {
                let details = explain(&tx, chosen.clone()).await.unwrap();
                assert!(
                    details
                        .iter()
                        .any(|line| line.contains("weft_item_eav_date_order")
                            && line.contains("time_key>?")
                            && line.contains("time_key<?")),
                    "{details:#?}"
                );
            }
            tx.rollback().await.unwrap();
        }
        store.close().await.unwrap();
    }

    async fn check_id_day_plans(
        tx: &DatabaseTransaction,
        plan: &selection::Selection,
        member: &DateMemberRequest,
        analyzed: bool,
    ) {
        let filter = &member.filter;
        let backend = tx.get_database_backend();
        if backend == DbBackend::Sqlite {
            let stats = Query::select()
                .column("name")
                .from("sqlite_schema")
                .and_where(Expr::col(Alias::new("name")).eq("sqlite_stat1"))
                .to_owned();
            assert_eq!(tx.query_one(&stats).await.unwrap().is_some(), analyzed);
        }
        let mut general = plan.clone();
        general.correlated = true; // Force the general builder over the very same relations.
        let ordering = graph_queries::DateOrdering::new(
            graph_queries::date_order_query(&member.order).unwrap(),
            "id-day".into(),
            "",
        )
        .unwrap();
        let request = DateCountRequest {
            selection: member.selection.clone(),
            filter: filter.clone(),
            mode: DateCountMode::Exact,
        };
        let statements = |plan, dialect| {
            [
                sql::selection_members(plan, filter, &[]).unwrap(),
                sql::members(plan, filter, &ordering, dialect, 32).unwrap(),
                sql::count(plan, &request).unwrap(),
            ]
        };
        let mut local = sql::member_ids(plan, &DateMemberFilter::All).unwrap();
        local
            .and_where(plan.member_membership(filter).unwrap().unwrap())
            .with_cte(plan.admitted.clone());
        for dialect in [DbBackend::Sqlite, DbBackend::Postgres] {
            let chosen = statements(plan, dialect);
            assert_eq!(
                dialect.build(&chosen[0]),
                dialect.build(&local),
                "embedded membership"
            );
            for ((name, chosen), broad) in ["embedded", "direct", "count"]
                .into_iter()
                .zip(chosen)
                .zip(statements(&general, dialect))
            {
                let binds = |query| graph_queries::binding_count(dialect, query).unwrap();
                let text = dialect.build(&chosen).sql;
                assert!(
                    text.contains("date_seek_local_unit")
                        && !text.contains("date_seek_paths")
                        && !text.contains("date_time_candidates"),
                    "{name}"
                );
                assert!(binds(&chosen) <= binds(&broad));
                eprintln!(
                    "{name} {dialect:?} chosen/general bindings {}/{}",
                    binds(&chosen),
                    binds(&broad)
                );
                if dialect != backend {
                    continue;
                }
                let details = explain(tx, chosen.clone()).await.unwrap();
                if backend == DbBackend::Sqlite {
                    let index = details
                        .iter()
                        .position(|line| {
                            line.contains("SEARCH i USING")
                                && line.contains("weft_item_natural")
                                && line.contains("item_id=?")
                        })
                        .unwrap_or_else(|| panic!("{details:#?}"));
                    let dates: Vec<_> = details
                        .iter()
                        .enumerate()
                        .filter(|(_, line)| line.contains("SEARCH dt "))
                        .collect();
                    let owner_key = "space_id=? AND owner_kind=? AND owner_key=? AND path_id=?";
                    assert!(
                        !dates.is_empty()
                            && dates
                                .iter()
                                .all(|(at, line)| *at > index && line.contains(owner_key)),
                        "{details:#?}"
                    );
                    assert!(
                        !details
                            .iter()
                            .any(|line| line.contains("SCAN dt") || line.contains("time_key>?"))
                    );
                    eprintln!(
                        "{name} SQLite analyzed={analyzed}: {} then {} owner/path point probes",
                        details[index],
                        dates.len()
                    );
                } else {
                    assert!(
                        details
                            .iter()
                            .any(|line| line.contains("using weft_item_natural on weft_item i")),
                        "{details:#?}"
                    );
                    assert!(!details.iter().any(|line| line.contains("seek_time")));
                    let date_indexes: std::collections::BTreeSet<_> = details
                        .iter()
                        .filter(|line| line.contains(" on weft_item_eav_date dt"))
                        .map(|line| {
                            line.trim()
                                .trim_start_matches("->")
                                .trim()
                                .split(" on ")
                                .next()
                                .unwrap()
                        })
                        .collect();
                    eprintln!(
                        "{name} PostgreSQL analyzed={analyzed} date accesses: {date_indexes:?}"
                    );
                }
            }
        }
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
    async fn postgres_mixed_five_field_members_match_general_ids_and_seek_dates() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        Store::migrate(&url).await.unwrap();
        verify_mixed_date_pages(&url).await;
    }

    async fn seed_unrelated_dates(store: &Store, key: &ItemSpaceKey) {
        // Make the day selective across all five physical paths. The planner
        // can legitimately read the entire date table in a forty-member space.
        for batch in 0..8 {
            let commands: Vec<_> = (0..128)
                .map(|index| {
                    let ordinal = batch * 128 + index;
                    let mut props = json!({});
                    props[FIELDS[ordinal % FIELDS.len()]] =
                        json!({"day": day("2020-01-01") + ordinal as i64,
                               "ms": millis("2020-01-01T00:00Z") + ordinal as i64});
                    create(&format!("other-date-{ordinal}"), &["artifact"], props)
                })
                .collect();
            store
                .item_mutate(key, &format!("other-dates-{batch}"), None, &commands)
                .await
                .unwrap();
        }
    }

    async fn verify_mixed_date_pages(url: &str) {
        let (store, key) = fixture_at(url).await;
        seed_unrelated_dates(&store, &key).await;
        store
            .connection()
            .execute_unprepared("ANALYZE")
            .await
            .unwrap();
        let mut direct = request();
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, &key).await.unwrap();
        let date = DateUnitPlan::new(&input, &key, &direct.selection, &direct.filter).unwrap();
        date.admit(&tx).await.unwrap();
        let candidates = date
            .plan
            .member_candidates(&direct.filter, &[])
            .unwrap()
            .unwrap();
        let backend = tx.get_database_backend();
        let sql = backend.build(&candidates).sql;
        assert!(
            !sql.contains("AS \"seek_unit\""),
            "each branch should emit only its local key"
        );
        let details = explain(&tx, candidates).await.unwrap();
        let date_seeks: Vec<_> = details
            .iter()
            .enumerate()
            .filter(|(_, line)| line.contains("weft_item_eav_date_order"))
            .map(|(i, line)| match backend {
                DbBackend::Postgres => format!("{line}\n{}", details[i + 1]),
                _ => line.clone(),
            })
            .collect();
        eprintln!("mixed date member range indexes on {backend:?}: {date_seeks:#?}");
        assert!(
            date_seeks.iter().any(|line| {
                let compact = line.replace(' ', "");
                compact.contains("time_key>") && compact.contains("time_key<")
            }),
            "{details:#?}"
        );
        tx.rollback().await.unwrap();
        let expected = plan_parity(&store, &key, &direct).await;
        assert_eq!(expected.len(), 40);
        let mut generic = item_request(&direct);
        let mut actual = Vec::new();
        for (start, count, more) in [(0, 32, true), (32, 8, false)] {
            let page = store.item_date_members(&key, &direct).await.unwrap();
            let items = store.item_selection_members(&key, &generic).await.unwrap();
            assert_eq!(page.entries.len(), count);
            assert_eq!(page.has_more, more);
            assert_eq!(items.has_more, more);
            assert_eq!(
                items.entries,
                page.entries
                    .iter()
                    .map(|entry| entry.item.clone())
                    .collect::<Vec<_>>()
            );
            assert_ne!(page.through, direct.after);
            assert_ne!(items.through, generic.after);
            for (offset, entry) in page.entries.iter().enumerate() {
                let index = start + offset;
                assert_eq!(entry.item.title, format!("page-{index:02}"));
                assert_eq!(
                    entry.field_used.as_deref(),
                    Some(FIELDS[index % FIELDS.len()])
                );
                assert_eq!(
                    entry.family,
                    Some(if index % 2 == 0 {
                        DateFamily::Instant
                    } else {
                        DateFamily::Civil
                    })
                );
                actual.push(entry.item.id.clone());
            }
            direct.after = page.through;
            generic.after = items.through;
        }
        actual.sort();
        assert_eq!(actual, expected);
        let ended = store.item_date_members(&key, &direct).await.unwrap();
        assert!(ended.entries.is_empty() && !ended.has_more);
        assert_eq!(ended.through, direct.after);
        let ended = store.item_selection_members(&key, &generic).await.unwrap();
        assert!(ended.entries.is_empty() && !ended.has_more);
        assert_eq!(ended.through, generic.after);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn empty_day_type_selection_is_valid() {
        let (store, key) = related_fixture().await;
        let mut direct = request();
        direct.selection.query.predicate = ItemFilter {
            types: vec!["video".into()],
            properties: vec![],
        }
        .into();
        assert!(plan_parity(&store, &key, &direct).await.is_empty());
        let page = store.item_date_members(&key, &direct).await.unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
        let page = store
            .item_selection_members(&key, &item_request(&direct))
            .await
            .unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn title_equality_cold_lookup_keeps_mixed_date_membership() {
        let (store, key) = fixture().await;
        // No preceding page read: exact lookup still has to prove the date.
        for (title, count) in [
            ("page-37", 1),
            ("00-priority", 0),
            ("01-reduction", 0),
            ("02-constraint", 0),
            ("03-unknown", 0),
            ("absent", 0),
        ] {
            let mut lookup = item_request(&request());
            lookup.scope.unit_predicate = ItemPredicate::Title {
                value: title.into(),
                prefix: false,
            };
            lookup.limit = 1;
            let page = store.item_selection_members(&key, &lookup).await.unwrap();
            assert_eq!(page.entries.len(), count, "{title}");
            assert!(!page.has_more);
            if count == 1 {
                assert_eq!(page.entries[0].title, title);
            }
        }
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn unknown_membership_precedes_limit_and_preserves_raw_known_dates() {
        let (store, key) = fixture().await;
        store
            .item_mutate(
                &key,
                "member-unknown",
                None,
                &[
                    create(
                        "00-wide-known",
                        &["calendar-work"],
                        json!({"first_import": {"admit": 0}, "published": {"ms": i64::MAX}}),
                    ),
                    create(
                        "zz-unknown",
                        &["calendar-work"],
                        json!({"first_import": {"admit": 0}, "published": {"ms": 1.5, "day": "0"}}),
                    ),
                ],
            )
            .await
            .unwrap();
        let mut direct = request();
        direct.filter = DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        };
        direct.limit = 1;
        let expected = plan_parity(&store, &key, &direct).await;
        assert_eq!(expected.len(), 2);
        let mut generic = item_request(&direct);
        let mut actual = Vec::new();
        for (title, more) in [("03-unknown", true), ("zz-unknown", false)] {
            let page = store.item_date_members(&key, &direct).await.unwrap();
            let items = store.item_selection_members(&key, &generic).await.unwrap();
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].item.title, title);
            assert_eq!(page.entries[0].field_used, None);
            assert_eq!(page.entries[0].family, None);
            assert_eq!(page.has_more, more);
            assert_eq!(items.entries, vec![page.entries[0].item.clone()]);
            assert_eq!(items.has_more, more);
            actual.push(page.entries[0].item.id.clone());
            direct.after = page.through;
            generic.after = items.through;
        }
        actual.sort();
        assert_eq!(actual, expected);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn mixed_date_unit_plan_preserves_reduction_before_range_membership() {
        let (store, key) = fixture().await;
        for reduce in [
            DateSourceReduce::Earliest,
            DateSourceReduce::Latest,
            DateSourceReduce::AnyInRange,
        ] {
            let mut direct = request();
            direct.selection.reduce = reduce;
            for filter in [
                day_filter(),
                DateMemberFilter::CalendarRange {
                    start_day: Some(day("2024-08-09")),
                    end_day: Some(day("2024-08-10")),
                },
            ] {
                direct.filter = filter;
                let expected = plan_parity(&store, &key, &direct).await;
                assert_eq!(
                    expected.len(),
                    if reduce == DateSourceReduce::Earliest {
                        40
                    } else {
                        41
                    }
                );
            }
        }
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn supplied_units_remain_authoritative_for_member_pages() {
        let (store, key) = fixture().await;
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, &key).await.unwrap();
        let mut plan = selection::Selection::new(&input, &key, &selection()).unwrap();
        assert!(
            plan.member_candidates(&day_filter(), &[])
                .unwrap()
                .is_some()
        );
        let units = Query::select()
            .expr_as(col("i", "item_id"), Alias::new("unit_id"))
            .expr_as(col("i", "local_id"), Alias::new("unit_key"))
            .from(input.table_as(QueryTable::Item, "i"))
            .cond_where(input.scope(&key, "i"))
            .and_where(col("i", "alive").eq(true))
            .and_where(col("i", "title").eq("page-37"))
            .to_owned();
        plan.use_units(units, None).unwrap();
        plan.admit(&tx).await.unwrap();
        let ordering = graph_queries::DateOrdering::new(
            graph_queries::date_order_query(&request().order).unwrap(),
            "supplied-members".into(),
            "",
        )
        .unwrap();
        // Both local membership and All must reuse the supplied admitted units.
        for filter in [day_filter(), DateMemberFilter::All] {
            assert!(plan.member_candidates(&filter, &[]).unwrap().is_none());
            let page = sql::members(&plan, &filter, &ordering, DbBackend::Sqlite, 1).unwrap();
            assert_seek_bindings(&page);
            let rows = tx.query_all(&page).await.unwrap();
            assert_eq!(
                rows.len(),
                1,
                "supplied units must also bound the lookahead"
            );
            assert_eq!(queries::summary(&rows[0]).unwrap().title, "page-37");
            assert_eq!(
                rows[0].try_get::<Option<i32>>("", "date_priority").unwrap(),
                Some(5)
            );
        }
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }

    #[test]
    fn mixed_member_sql_proves_membership_before_limit_and_annotates_after_it() {
        let input = QuerySource::current();
        let key = ItemSpaceKey {
            app_id: "member-shape".into(),
            workspace_id: "pure-builder".into(),
        };
        let plan = selection::Selection::new(&input, &key, &selection()).unwrap();
        let ordering = graph_queries::DateOrdering::new(
            graph_queries::date_order_query(&request().order).unwrap(),
            "member-shape".into(),
            "",
        )
        .unwrap();
        for filter in [
            day_filter(),
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
        ] {
            assert!(plan.unit_membership(&filter).unwrap().is_none());
            assert!(plan.member_membership(&filter).unwrap().is_some());
            let page = sql::members(&plan, &filter, &ordering, DbBackend::Sqlite, 32).unwrap();
            assert_seek_bindings(&page);
            for sql in [
                page.to_string(SqliteQueryBuilder),
                page.to_string(PostgresQueryBuilder),
            ] {
                let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
                assert!(!sql.contains("\"date_selected\""), "{sql}");
                let page_start = sql.find("\"date_member_page\" AS MATERIALIZED").unwrap();
                let limit = page_start + sql[page_start..].find("LIMIT 33").unwrap();
                let witness = if filter == day_filter() {
                    "date_seek_local_unit"
                } else {
                    "unknown_time"
                };
                let proof = page_start + sql[page_start..].find(witness).unwrap();
                assert!(proof < limit, "membership must precede page LIMIT: {sql}");
                assert!(
                    limit < sql.find("\"date_member_owners_0\" AS").unwrap(),
                    "annotations must use completed page: {sql}"
                );
                assert!(sql.contains("FROM \"date_member_page\""));
                if filter == day_filter() {
                    assert!(
                        sql.contains("\"date_seek_paths\""),
                        "mixed-source range driver: {sql}"
                    );
                    assert!(sql.contains("\"seek_time\".\"time_key\" >= \"r\".\"lo\""));
                    assert!(sql.contains("\"seek_time\".\"time_key\" < \"r\".\"hi\""));
                    assert!(!sql.contains("\"date_seek_units\""));
                    assert!(!sql.contains("\"date_units\" AS MATERIALIZED"));
                } else {
                    let membership = &sql[page_start..limit];
                    assert_eq!(
                        membership
                            .matches("\"weft_item_eav_date\" AS \"unknown_time\"")
                            .count(),
                        2
                    );
                    assert_eq!(
                        membership
                            .matches("\"weft_item_edge\" AS \"unknown_source_e0\"")
                            .count(),
                        1
                    );
                    assert!(
                        membership.contains("NOT EXISTS") && !membership.contains("DENSE_RANK"),
                        "{sql}"
                    );
                }
            }
        }
    }
}

mod ordered_unknown_members {
    use super::*;

    fn provider(value: &str) -> ItemPredicate {
        ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["snapshot".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String(value.into()),
            }],
        }
        .into()
    }

    fn request(cold: bool) -> ItemSelectionMemberRequest {
        let mut selection = related_query();
        let mut predicates = vec![
            selection.query.predicate,
            ItemPredicate::Or {
                predicates: ["alpha", "beta", "gamma"].map(provider).into(),
            },
        ];
        if cold {
            predicates.push(ItemPredicate::Or {
                predicates: ["row-31", "row-38", "00-related", "00-provider"]
                    .map(|title| ItemPredicate::Title {
                        value: title.into(),
                        prefix: false,
                    })
                    .into(),
            });
        }
        selection.query.predicate = ItemPredicate::And { predicates };
        ItemSelectionMemberRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Dated {
                    selection,
                    filter: DateMemberFilter::Group {
                        key: DateGroupKey::Unknown,
                    },
                },
                groups: vec![],
                unit_predicate: ItemFilter {
                    types: vec!["leaf-visible".into()],
                    properties: vec![],
                }
                .into(),
                generation: "ordered-unknown".into(),
            },
            order: if cold {
                vec![]
            } else {
                vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }]
            },
            after: String::new(),
            limit: if cold { 128 } else { 32 },
        }
    }

    async fn fixture() -> (Store, ItemSpaceKey, ItemMutationResult) {
        let (store, key) = related_fixture().await;
        let visible = ["calendar-work", "leaf-visible"];
        let mut seed = vec![
            create("00-related", &visible, json!({"snapshot":"alpha"})),
            create("dated-source", &["artifact"], json!({"mtime":{"ms":0}})),
            artifact_link("00-related", "dated-source"),
            create(
                "00-unit",
                &visible,
                json!({"snapshot":"beta","published":{"day":0}}),
            ),
            create("00-provider", &visible, json!({"snapshot":"other"})),
            create("00-hidden", &["calendar-work"], json!({"snapshot":"alpha"})),
        ];
        for index in 0..40 {
            let source = ["alpha", "beta", "gamma"][index % 3];
            let mut row = create(
                &format!("row-{index:02}"),
                &visible,
                json!({
                    "snapshot":source,
                    "published":{"ms":"invalid","day":null}
                }),
            );
            if index == 32 {
                let ItemMutation::Create { title, .. } = &mut row else {
                    unreachable!()
                };
                *title = "row-31".into(); // Entries 32 and 33 share a title, not an ID.
            }
            seed.push(row);
        }
        let made = store
            .item_mutate(&key, "ordered-unknown", None, &seed)
            .await
            .unwrap();
        (store, key, made)
    }

    fn date_plan(
        input: &QuerySource,
        key: &ItemSpaceKey,
        request: &ItemSelectionMemberRequest,
    ) -> DateUnitPlan {
        let ItemSelection::Dated { selection, filter } = &request.scope.selection else {
            unreachable!()
        };
        DateUnitPlan::new(input, key, selection, filter).unwrap()
    }

    fn ordering(request: &ItemSelectionMemberRequest) -> graph_queries::DateOrdering {
        graph_queries::DateOrdering::new(
            graph_queries::date_order_query(&request.order).unwrap(),
            "ordered-unknown".into(),
            "",
        )
        .unwrap()
    }

    // The existing global date selection supplies the oracle independently of the
    // new ordered route. Join the final unit predicate and order the complete set.
    async fn general_ids(
        tx: &DatabaseTransaction,
        input: &QuerySource,
        key: &ItemSpaceKey,
        date: &DateUnitPlan,
        request: &ItemSelectionMemberRequest,
    ) -> Vec<String> {
        let global = date
            .plan
            .finish(sql::member_ids(&date.plan, &date.filter).unwrap());
        let mut query = Query::select();
        query
            .from_subquery(global, Alias::new("u"))
            .cross_join(input.table_as(QueryTable::Item, "i"))
            .cond_where(input.scope(key, "i"))
            .and_where(col("i", "item_id").eq(col("u", "unit_id")))
            .cond_where(
                graph_queries::date_item_predicate(input, &request.scope.unit_predicate, key, "i")
                    .unwrap(),
            )
            .expr_as(col("u", "unit_id"), Alias::new("unit_id"));
        if !request.order.is_empty() {
            query.order_by((Alias::new("i"), Alias::new("title_sort")), Order::Asc);
        }
        query.order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
        tx.query_all(&query)
            .await
            .unwrap()
            .iter()
            .map(|row| physical_keys::uuid_result(row, "", "unit_id").unwrap())
            .collect()
    }

    async fn check_first_page(
        store: &Store,
        key: &ItemSpaceKey,
        request: &ItemSelectionMemberRequest,
        cold: bool,
    ) -> Vec<String> {
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, key).await.unwrap();
        let date = date_plan(&input, key, request);
        date.admit(&tx).await.unwrap();
        let expected = general_ids(&tx, &input, key, &date, request).await;
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let page = date
                .ordered_unknown_page(request, &ordering(request), backend)
                .unwrap()
                .expect("current ordered Unknown route");
            let sql = match backend {
                DbBackend::Sqlite => page.to_string(SqliteQueryBuilder),
                DbBackend::Postgres => page.to_string(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
            let (before_limit, _) = sql
                .rsplit_once(&format!("LIMIT {}", request.limit + 1))
                .unwrap();
            assert_eq!(
                sql.contains("\"member_title_keys\" AS MATERIALIZED"),
                cold,
                "{sql}"
            );
            if cold {
                assert!(
                    before_limit.contains("FROM \"member_title_keys\" CROSS JOIN"),
                    "{sql}"
                );
                assert!(
                    !sql.contains("\"filename_value\""),
                    "provider does not drive the cold lookup: {sql}"
                );
            } else {
                assert!(
                    before_limit.contains("\"i\".\"local_id\" IN (")
                        && before_limit.contains("\"filename_value\""),
                    "{sql}"
                );
            }
            assert!(before_limit.contains("NOT EXISTS"));
            assert_eq!(
                before_limit
                    .matches("\"weft_item_edge\" AS \"unknown_source_e0\"")
                    .count(),
                1
            );
            assert_eq!(
                before_limit
                    .matches("\"weft_item_eav_date\" AS \"unknown_time\"")
                    .count(),
                2
            );
            for forbidden in ["\"date_selected\"", "\"filename_rows\"", "DENSE_RANK"] {
                assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
            }
            if backend == DbBackend::Sqlite {
                let eqp = explain(&tx, page.clone()).await.unwrap();
                if cold {
                    assert!(
                        eqp.iter()
                            .any(|row| row.contains("weft_item_title")
                                && row.contains("title_sort=?")),
                        "{eqp:#?}"
                    );
                } else {
                    assert!(
                        eqp.iter().any(|row| row.contains("weft_item_title")),
                        "{eqp:#?}"
                    );
                    assert!(
                        !eqp.iter().any(|row| row.contains("FOR ORDER BY")),
                        "{eqp:#?}"
                    );
                }
                let ids: Vec<_> = tx
                    .query_all(&page)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| physical_keys::uuid_result(row, "", "item_id").unwrap())
                    .collect();
                assert_eq!(
                    ids.as_slice(),
                    &expected[..expected.len().min(request.limit as usize + 1)]
                );
            }
        }
        tx.rollback().await.unwrap();
        expected
    }

    #[tokio::test]
    async fn unknown_four_title_lookup_materializes_title_keys_before_wide_provider_or() {
        let (store, key, made) = fixture().await;
        let request = request(true);
        // This is a cold lookup, with no prior listing or cursor.
        let page = store.item_selection_members(&key, &request).await.unwrap();
        let actual: Vec<_> = page.entries.into_iter().map(|item| item.id).collect();
        let mut expected =
            ["row-31", "row-32", "row-38"].map(|name| made.created_items[name].clone());
        expected.sort();
        assert!(!page.has_more);
        assert_eq!(actual.as_slice(), expected.as_slice());
        assert_eq!(actual, check_first_page(&store, &key, &request, true).await);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn unknown_provider_listing_filters_before_limit_and_resumes_inside_title_tie() {
        let (store, key, _) = fixture().await;
        let mut request = request(false);
        let expected = check_first_page(&store, &key, &request, false).await;
        assert_eq!(expected.len(), 40);
        for (start, end) in [(0, 32), (32, 40)] {
            let page = store.item_selection_members(&key, &request).await.unwrap();
            assert_eq!(page.has_more, end < expected.len());
            assert_eq!(page.entries.len(), end - start);
            let tie = if start == 0 {
                page.entries.last()
            } else {
                page.entries.first()
            };
            assert_eq!(tie.unwrap().title, "row-31");
            let ids: Vec<_> = page.entries.into_iter().map(|item| item.id).collect();
            assert_eq!(ids.as_slice(), &expected[start..end]);
            assert_ne!(page.through, request.after);
            request.after = page.through;
        }
        store.close().await.unwrap();
    }
}
