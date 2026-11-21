//! View probes over the existing scale fixture and public Store APIs.
use super::{
    Options, Result,
    fixture::{Fixture, space},
    millis,
    model::WORK,
    require,
    view_input::{self, Edits},
    view_oracle::{self as oracle, Oracle, State, Zone},
};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait},
};

pub(super) use view_input::{
    SettledViews, close, guard, input, settled, summary, verify_settled_duplicates,
};

const GENERATION: &str = "views-input-v1/calendar-v1";

fn property(path: &[&str], operator: ItemPropertyOperator, value: ItemScalar) -> ItemPredicate {
    ItemPredicate::Filter {
        filter: ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: path.iter().map(|s| (*s).into()).collect(),
                operator,
                value,
            }],
        },
    }
}

fn query(threshold: bool) -> ItemQuery {
    let mut predicates = vec![ItemPredicate::Filter {
        filter: ItemFilter {
            types: vec![WORK.into()],
            properties: vec![],
        },
    }];
    if threshold {
        predicates.extend([
            property(
                &["ordinal"],
                ItemPropertyOperator::Gte,
                ItemScalar::Unsigned(super::model::WORK_START),
            ),
            property(
                &["ordinal"],
                ItemPropertyOperator::Lte,
                ItemScalar::Unsigned(oracle::SECOND_TAIL),
            ),
            ItemPredicate::Or {
                predicates: vec![
                    property(
                        &["ordinal"],
                        ItemPropertyOperator::Lt,
                        ItemScalar::Unsigned(oracle::FIRST_TAIL),
                    ),
                    property(
                        &["nested", "vq_visible"],
                        ItemPropertyOperator::Eq,
                        ItemScalar::Bool(true),
                    ),
                ],
            },
        ]);
    }
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And { predicates },
        order: vec![],
    }
}

fn field(name: &str, key: &str) -> DateField {
    DateField {
        name: name.into(),
        source: DateSourceSelector::Unit,
        instant_path: Some(vec!["nested".into(), key.into()]),
        civil_path: None,
    }
}

fn dates(zone: Zone, threshold: bool, five: bool) -> DateQuery {
    let fields = if five {
        [
            "vq_absent_first",
            "vq_absent_birth",
            "vq_absent_mtime",
            "vq_absent_published",
        ]
        .into_iter()
        .map(|key| field(key, key))
        .chain([field("vq_date", "vq_date")])
        .collect()
    } else {
        vec![field("vq_date", "vq_date")]
    };
    DateQuery {
        query: query(threshold),
        unit: DateUnitSelector::Identity,
        fields,
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Named {
            name: zone.name().into(),
        },
        generation: GENERATION.into(),
    }
}

fn scope(selection: DateQuery, filter: DateMemberFilter) -> ItemSelectionScope {
    ItemSelectionScope {
        selection: ItemSelection::Dated { selection, filter },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: GENERATION.into(),
    }
}

fn ordinal_order() -> Vec<ItemQueryOrder> {
    vec![ItemQueryOrder::Time {
        path: vec!["ordinal".into()],
        direction: ItemSortDirection::Asc,
    }]
}

fn group_request(
    selection: DateQuery,
    parent: Option<DateGroupKey>,
    limit: u32,
) -> DateGroupRequest {
    let granularity = match parent {
        None => DateGranularity::Year,
        Some(DateGroupKey::Year { .. }) => DateGranularity::Month,
        _ => DateGranularity::Day,
    };
    DateGroupRequest {
        selection,
        granularity,
        parent,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit,
    }
}

#[derive(Clone)]
enum Call {
    DateGroups(DateGroupRequest),
    DateMembers(DateMemberRequest),
    DateCount(DateCountRequest),
    Members(ItemSelectionMemberRequest),
    Count(ItemSelectionCountRequest),
    Groups(ItemGroupRequest),
    Calendar(ItemSelectionDateGroupRequest),
    Lookup(ItemGroupLookupRequest),
}

struct Page {
    value: Value,
    through: String,
    more: bool,
    duration_ms: f64,
}

impl Call {
    fn after(&mut self, cursor: String) {
        match self {
            Self::DateGroups(r) => r.after = cursor,
            Self::DateMembers(r) => r.after = cursor,
            Self::Members(r) => r.after = cursor,
            Self::Groups(r) => r.after = cursor,
            Self::Calendar(r) => r.after = cursor,
            _ => {}
        }
    }

    async fn execute(&self, store: &Store, point: &ItemReadPoint) -> Result<Page> {
        let duration_ms;
        macro_rules! timed {
            ($future:expr) => {{
                let start = Instant::now();
                let value = $future.await?;
                duration_ms = millis(start);
                value
            }};
        }
        let (value, through, more) = match self {
            Self::DateGroups(r) => {
                let p = timed!(store.item_date_groups_at(&space(), point, r));
                (json!(p.entries), p.through, p.has_more)
            }
            Self::DateMembers(r) => {
                let p = timed!(store.item_date_members_at(&space(), point, r));
                (json!(p.entries.iter().map(|r| json!({"id": r.item.id, "field_used": r.field_used, "family": r.family})).collect::<Vec<_>>()), p.through, p.has_more)
            }
            Self::DateCount(r) => {
                let p = timed!(store.item_date_count_at(&space(), point, r));
                (json!(p), String::new(), false)
            }
            Self::Members(r) => {
                let p = timed!(store.item_selection_members_at(&space(), point, r));
                (
                    json!(p.entries.iter().map(|r| &r.id).collect::<Vec<_>>()),
                    p.through,
                    p.has_more,
                )
            }
            Self::Count(r) => {
                let p = timed!(store.item_selection_count_at(&space(), point, r));
                (json!(p), String::new(), false)
            }
            Self::Groups(r) => {
                let p = timed!(store.item_selection_groups_at(&space(), point, r));
                (json!(p.entries), p.through, p.has_more)
            }
            Self::Calendar(r) => {
                let p = timed!(store.item_selection_date_groups_at(&space(), point, r));
                require(
                    p.version == r.expected,
                    "calendar returned a different input version",
                )?;
                (json!(p.entries), p.through, p.has_more)
            }
            Self::Lookup(r) => {
                let p = timed!(store.item_selection_group_lookup_at(&space(), point, r));
                require(
                    p.version == r.expected,
                    "group lookup returned a different input version",
                )?;
                (json!(p.entries), String::new(), false)
            }
        };
        Ok(Page {
            value,
            through,
            more,
            duration_ms,
        })
    }

    async fn plan(&self, store: &Store, point: &ItemReadPoint) -> Result<Value> {
        let rows = match self {
            Self::DateGroups(r) => {
                store
                    .item_date_explain_at(
                        &space(),
                        point,
                        &DateExplainRequest::Groups { request: r.clone() },
                    )
                    .await?
            }
            Self::DateMembers(r) => {
                store
                    .item_date_explain_at(
                        &space(),
                        point,
                        &DateExplainRequest::Members { request: r.clone() },
                    )
                    .await?
            }
            Self::DateCount(r) => {
                store
                    .item_date_explain_at(
                        &space(),
                        point,
                        &DateExplainRequest::Count { request: r.clone() },
                    )
                    .await?
            }
            Self::Members(r) => {
                store
                    .item_selection_explain_at(
                        &space(),
                        point,
                        &ItemSelectionExplainRequest::Members { request: r.clone() },
                    )
                    .await?
            }
            Self::Count(r) => {
                store
                    .item_selection_explain_at(
                        &space(),
                        point,
                        &ItemSelectionExplainRequest::Count { request: r.clone() },
                    )
                    .await?
            }
            Self::Groups(r) => {
                store
                    .item_selection_explain_at(
                        &space(),
                        point,
                        &ItemSelectionExplainRequest::Groups { request: r.clone() },
                    )
                    .await?
            }
            Self::Calendar(_) | Self::Lookup(_) => {
                return Ok(
                    json!({"status": "unknown", "reason": "this public request has no corresponding public explain variant; no substitute query used"}),
                );
            }
        };
        require(!rows.is_empty(), "public EXPLAIN returned no plan rows")?;
        Ok(json!({"status": "production_builder", "rows": rows}))
    }
}

enum Expected<'a> {
    Rows(Vec<Value>),
    Members {
        rows: Vec<&'a oracle::Row>,
        dated: bool,
    },
    Exact(Value),
}

impl Expected<'_> {
    fn verify(&self, page: &Page, offset: usize) -> Result<usize> {
        match self {
            Self::Members { rows, dated } => {
                let actual = page
                    .value
                    .as_array()
                    .ok_or("view response is not member rows")?;
                let end = offset
                    .checked_add(actual.len())
                    .ok_or("view member position overflow")?;
                require(
                    end <= rows.len() && (page.more || end == rows.len()),
                    "view member terminal position differs",
                )?;
                for (actual, row) in actual.iter().zip(&rows[offset..end]) {
                    let expected = if *dated {
                        let known =
                            oracle::instant(row.ordinal - super::model::WORK_START).is_some();
                        json!({"id": row.id, "field_used": known.then_some("vq_date"), "family": known.then_some(DateFamily::Instant)})
                    } else {
                        json!(row.id)
                    };
                    require(
                        actual == &expected,
                        "view member identity/order/field_used differs from source map",
                    )?;
                }
                require(
                    !page.more || !page.through.is_empty(),
                    "view member cursor did not advance",
                )?;
                Ok(end)
            }
            Self::Exact(value) => {
                require(
                    page.value == *value && !page.more,
                    "view exact result differs from source formula",
                )?;
                Ok(0)
            }
            Self::Rows(rows) => {
                let actual = page.value.as_array().ok_or("view response is not rows")?;
                let end = offset
                    .checked_add(actual.len())
                    .ok_or("view page position overflow")?;
                require(
                    end <= rows.len()
                        && actual.as_slice() == &rows[offset..end]
                        && (page.more || end == rows.len()),
                    "view rows/order/terminal page differs from source map formula",
                )?;
                require(
                    !page.more || !page.through.is_empty(),
                    "view page did not return an advancing cursor",
                )?;
                Ok(end)
            }
        }
    }
}

fn expected_members<'a>(
    oracle: &'a Oracle,
    zone: Zone,
    state: State,
    filter: &DateMemberFilter,
    dated: bool,
    ordered: bool,
) -> Expected<'a> {
    Expected::Members {
        rows: oracle.members(zone, state, filter, ordered),
        dated,
    }
}

fn stats(
    name: &str,
    phase: &str,
    position: &str,
    times: &[f64],
    warmup: usize,
    plan: Value,
) -> Value {
    let mut sorted = times.to_vec();
    sorted.sort_by(f64::total_cmp);
    let percentile = |p: usize| sorted[(sorted.len() * p).div_ceil(100).saturating_sub(1)];
    json!({"case": name, "phase": phase, "position": position, "n": times.len(), "warmup": warmup,
        "failures": 0, "truncated": false, "raw_ms": times,
        "p50_ms": (times.len() > 1).then(|| percentile(50)),
        "p95_ms": (times.len() > 1).then(|| percentile(95)),
        "p99_ms": (times.len() >= 100).then(|| percentile(99)),
        "plan": plan, "plan_scope": if phase == "first-access-diagnostic" {
            "see repeated record of this exact case/position; EXPLAIN is collected after first access"
        } else { "this exact request" }, "scanned_candidates": "unknown"})
}

async fn measure(
    store: &Store,
    point: &ItemReadPoint,
    call: &Call,
    expected: &Expected<'_>,
    offset: usize,
    name: &str,
    position: &str,
    options: &Options,
    reports: &mut Vec<Value>,
) -> Result<Page> {
    eprintln!("view_probe case={name} position={position} phase=measure_begin");
    // First access is an N1 boundary, not an OS-cache claim. Plans and oracle
    // preparation are excluded, and exact counts are never hidden in group reads.
    let first = call.execute(store, point).await?;
    let initial_ms = first.duration_ms;
    expected.verify(&first, offset)?;
    reports.push(stats(
        name,
        "first-access-diagnostic",
        position,
        &[initial_ms],
        0,
        Value::Null,
    ));
    for _ in 0..options.warmup {
        expected.verify(&call.execute(store, point).await?, offset)?;
    }
    let mut times = Vec::with_capacity(options.samples);
    for _ in 0..options.samples {
        let page = call.execute(store, point).await?;
        times.push(page.duration_ms);
        expected.verify(&page, offset)?;
        require(
            page.through == first.through && page.more == first.more,
            "read-only view cursor changed",
        )?;
    }
    reports.push(stats(
        name,
        if options.samples == 100 && options.warmup == 5 {
            "warm-formal"
        } else {
            "diagnostic"
        },
        position,
        &times,
        options.warmup,
        call.plan(store, point).await?,
    ));
    eprintln!("view_probe case={name} position={position} phase=measure_end");
    Ok(first)
}

async fn pages(
    store: &Store,
    point: &ItemReadPoint,
    mut call: Call,
    expected: &Expected<'_>,
    name: &str,
    options: &Options,
    all: bool,
    reports: &mut Vec<Value>,
) -> Result<()> {
    eprintln!("view_probe case={name} phase=pages_begin");
    let first = call.execute(store, point).await?;
    let first_end = expected.verify(&first, 0)?;
    let mut calls = vec![call.clone()];
    let mut initial = vec![first];
    let mut offsets = vec![0];
    if initial[0].more {
        call.after(initial[0].through.clone());
        let second = call.execute(store, point).await?;
        expected.verify(&second, first_end)?;
        require(
            second.through != initial[0].through,
            "view continuation cursor stalled",
        )?;
        calls.push(call.clone());
        initial.push(second);
        offsets.push(first_end);
    }
    let positions = ["first", "continuation"];
    let mut times = vec![Vec::with_capacity(options.samples); calls.len()];
    for (index, page) in initial.iter().enumerate() {
        reports.push(stats(
            name,
            "first-access-diagnostic",
            positions[index],
            &[page.duration_ms],
            0,
            Value::Null,
        ));
    }
    // Rotate first/continuation execution each round; retain separate samples.
    for round in 0..options.warmup + options.samples {
        for slot in 0..calls.len() {
            let index = (round + slot) % calls.len();
            let page = calls[index].execute(store, point).await?;
            expected.verify(&page, offsets[index])?;
            require(
                page.through == initial[index].through && page.more == initial[index].more,
                "read-only view cursor changed",
            )?;
            if round >= options.warmup {
                times[index].push(page.duration_ms);
            }
        }
    }
    for index in 0..calls.len() {
        let mut report = stats(
            name,
            if options.samples == 100 && options.warmup == 5 {
                "warm-formal"
            } else {
                "diagnostic"
            },
            positions[index],
            &times[index],
            options.warmup,
            calls[index].plan(store, point).await?,
        );
        report["repeat_order"] =
            json!("first/continuation rotate each round; each position is a separate population");
        reports.push(report);
    }
    let last = initial.last().ok_or("view initial pages missing")?;
    let mut offset = expected.verify(last, *offsets.last().ok_or("view page offset missing")?)?;
    let mut previous = last.through.clone();
    let mut more = last.more;
    let mut remaining_pages = 0;
    if all {
        while more {
            require(
                remaining_pages < 1_000_000,
                "view traversal exceeded source bound",
            )?;
            call.after(previous.clone());
            let page = call.execute(store, point).await?;
            require(page.through != previous, "view traversal cursor stalled")?;
            offset = expected.verify(&page, offset)?;
            previous = page.through;
            more = page.more;
            remaining_pages += 1;
        }
    }
    reports.push(json!({"case": name, "phase": "verification", "checked_rows": offset,
        "full_traversal": all && !more, "remaining_pages": remaining_pages, "truncated": !all && more}));
    eprintln!("view_probe case={name} phase=pages_end");
    Ok(())
}

async fn hierarchy(
    store: &Store,
    oracle: &Oracle,
    zone: Zone,
    state: &ItemSpaceState,
    options: &Options,
    reports: &mut Vec<Value>,
) -> Result<()> {
    let point = &ItemReadPoint::Current;
    let years = oracle.groups(zone, State::default(), None);
    reports.push(
        json!({"case": format!("date/{}/year-siblings", zone.name()),
        "phase": "source-distribution", "actual_siblings": years.len(),
        "keys": years, "includes_unknown": years.contains(&DateGroupKey::Unknown)}),
    );
    for limit in [128, 4] {
        let call = Call::DateGroups(group_request(dates(zone, false, false), None, limit));
        pages(
            store,
            point,
            call,
            &Expected::Rows(years.iter().map(|k| json!(k)).collect()),
            &format!("date/{}/year/limit{limit}", zone.name()),
            options,
            true,
            reports,
        )
        .await?;
    }
    let chosen_year = DateGroupKey::Year { year: 2020 };
    let chosen_month = DateGroupKey::Month {
        year: 2020,
        month: 2,
    };
    for parent in [chosen_year, chosen_month] {
        let keys = oracle.groups(zone, State::default(), Some(parent));
        reports.push(
            json!({"case": format!("date/{}/{parent:?}/siblings", zone.name()),
            "phase": "source-distribution", "actual_siblings": keys.len(), "keys": keys}),
        );
        let request = group_request(dates(zone, false, false), Some(parent), 4);
        let name = format!("date/{}/{parent:?}/limit4", zone.name());
        pages(
            store,
            point,
            Call::DateGroups(request.clone()),
            &Expected::Rows(keys.iter().map(|k| json!(k)).collect()),
            &name,
            options,
            true,
            reports,
        )
        .await?;
        let selected = ItemSelectionDateGroupRequest {
            scope: scope(request.selection.clone(), DateMemberFilter::All),
            granularity: request.granularity,
            parent: request.parent,
            direction: request.direction,
            after: String::new(),
            limit: 4,
            expected: ItemReadVersion::from(state),
        };
        pages(
            store,
            point,
            Call::Calendar(selected),
            &Expected::Rows(keys.iter().map(|k| json!(k)).collect()),
            &format!("selection/{}/{parent:?}/limit4", zone.name()),
            options,
            true,
            reports,
        )
        .await?;
    }
    if oracle.rows.len() < 10_000 {
        // The 10k gate traverses every real calendar parent, without timing the
        // entire traversal as a page latency or inventing >128 sibling months.
        let mut groups = 0;
        for year in years
            .iter()
            .copied()
            .filter(|k| *k != DateGroupKey::Unknown)
        {
            let months = oracle.groups(zone, State::default(), Some(year));
            for parent in std::iter::once(year).chain(months.iter().copied()) {
                let expected = Expected::Rows(
                    oracle
                        .groups(zone, State::default(), Some(parent))
                        .iter()
                        .map(|k| json!(k))
                        .collect(),
                );
                let call =
                    Call::DateGroups(group_request(dates(zone, false, false), Some(parent), 128));
                let page = call.execute(store, point).await?;
                groups += expected.verify(&page, 0)?;
                require(
                    !page.more,
                    "bounded month/day page unexpectedly exceeded page128",
                )?;
            }
        }
        reports.push(json!({"case": format!("date/{}/all-parents", zone.name()), "phase": "verification", "groups": groups,
            "year_siblings": years.len(), "month_siblings_max": 12, "day_siblings_max": 31, "full_traversal": true}));
    }
    Ok(())
}

async fn readonly(
    store: &Store,
    fixture: &Fixture,
    oracle: &Oracle,
    options: &Options,
    expected_state: &ItemSpaceState,
) -> Result<Vec<Value>> {
    require(
        fixture.state(store).await? == *expected_state,
        "read-only view input differs from the known source state",
    )?;
    let mut reports = vec![];
    let all = fixture.manifest.count == 10_000;
    for zone in Zone::ALL {
        hierarchy(store, oracle, zone, expected_state, options, &mut reports).await?;
        let filters = [
            DateMemberFilter::All,
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown,
            },
            DateMemberFilter::Group {
                key: DateGroupKey::Day {
                    year: 2020,
                    month: 2,
                    day: 29,
                },
            },
            DateMemberFilter::CalendarRange {
                start_day: Some(oracle::epoch_day(2020, 3, 8)),
                end_day: Some(oracle::epoch_day(2020, 3, 10)),
            },
        ];
        for (index, filter) in filters.into_iter().enumerate() {
            let selection = dates(zone, false, index == 0);
            let expected = expected_members(oracle, zone, State::default(), &filter, true, false);
            let name = format!("date/{}/members-{index}/page128", zone.name());
            pages(
                store,
                &ItemReadPoint::Current,
                Call::DateMembers(DateMemberRequest {
                    selection: selection.clone(),
                    filter: filter.clone(),
                    order: vec![],
                    after: String::new(),
                    limit: 128,
                }),
                &expected,
                &name,
                options,
                all,
                &mut reports,
            )
            .await?;
            let count = oracle.members(zone, State::default(), &filter, false).len();
            measure(
                store,
                &ItemReadPoint::Current,
                &Call::DateCount(DateCountRequest {
                    selection: selection.clone(),
                    filter: filter.clone(),
                    mode: DateCountMode::Exact,
                }),
                &Expected::Exact(json!({"value": count, "exact": true})),
                0,
                &format!("date/{}/exactcount-{index}", zone.name()),
                "count",
                options,
                &mut reports,
            )
            .await?;
            if index == 0 {
                pages(
                    store,
                    &ItemReadPoint::Current,
                    Call::Members(ItemSelectionMemberRequest {
                        scope: scope(selection, filter.clone()),
                        order: vec![],
                        after: String::new(),
                        limit: 128,
                    }),
                    &expected_members(oracle, zone, State::default(), &filter, false, false),
                    &format!("selection/{}/five-fields/page128", zone.name()),
                    options,
                    all,
                    &mut reports,
                )
                .await?;
            }
        }
        let mut strict = dates(zone, false, true);
        strict.constraints.push(DateConstraint {
            field: field("first-only", "vq_absent_first"),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CalendarRange {
                start_day: Some(oracle::epoch_day(2019, 1, 1)),
                end_day: None,
            },
        });
        measure(
            store,
            &ItemReadPoint::Current,
            &Call::DateCount(DateCountRequest {
                selection: strict.clone(),
                filter: DateMemberFilter::All,
                mode: DateCountMode::Exact,
            }),
            &Expected::Exact(json!({"value": 0, "exact": true})),
            0,
            &format!("date/{}/strict-first-no-fallback", zone.name()),
            "count",
            options,
            &mut reports,
        )
        .await?;
        measure(
            store,
            &ItemReadPoint::Current,
            &Call::DateMembers(DateMemberRequest {
                selection: strict,
                filter: DateMemberFilter::All,
                order: vec![],
                after: String::new(),
                limit: 128,
            }),
            &Expected::Rows(vec![]),
            0,
            &format!("date/{}/strict-first-no-fallback", zone.name()),
            "members",
            options,
            &mut reports,
        )
        .await?;
    }
    // Scalar grouping has >128 independent real keys without widening calendar
    // siblings. It exercises the selected-unit group engine and exact lookup.
    let group_scope = scope(dates(Zone::Utc, true, false), DateMemberFilter::All);
    let selector = ItemGroupSelector::Property {
        source: DateSourceSelector::Unit,
        path: vec!["ordinal".into()],
    };
    let groups = Expected::Rows(
        (super::model::WORK_START..oracle::FIRST_TAIL)
            .map(|v| {
                json!(ItemGroupKey::Scalar {
                    value: ItemScalar::Integer(v as i64)
                })
            })
            .collect(),
    );
    pages(
        store,
        &ItemReadPoint::Current,
        Call::Groups(ItemGroupRequest {
            scope: group_scope.clone(),
            selector: selector.clone(),
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 128,
        }),
        &groups,
        "selection/ordinal-groups/page128",
        options,
        all,
        &mut reports,
    )
    .await?;
    for (value, present) in [
        (super::model::WORK_START, true),
        (oracle::SECOND_TAIL, false),
    ] {
        // ItemScalar integer storage uses an exact offset hexadecimal value;
        // lookup input is independently encoded, never learned from query output.
        let encoded = format!("{:017x}", i128::from(value) + (1i128 << 63));
        let request = ItemGroupLookupRequest {
            scope: group_scope.clone(),
            selector: selector.clone(),
            value_kind: "integer".into(),
            value_hash: blake3::hash(encoded.as_bytes()).to_hex().to_string(),
            expected: ItemReadVersion::from(expected_state),
        };
        let expected = Expected::Rows(if present {
            vec![json!(ItemGroupKey::Scalar {
                value: ItemScalar::Integer(value as i64)
            })]
        } else {
            vec![]
        });
        measure(
            store,
            &ItemReadPoint::Current,
            &Call::Lookup(request),
            &expected,
            0,
            if present {
                "selection/lookup-hit"
            } else {
                "selection/lookup-miss"
            },
            "lookup",
            options,
            &mut reports,
        )
        .await?;
    }
    require(
        fixture.state(store).await? == *expected_state,
        "read-only view probes changed source state",
    )?;
    Ok(reports)
}

fn threshold_scope() -> ItemSelectionScope {
    scope(dates(Zone::Utc, true, false), DateMemberFilter::All)
}

async fn threshold(
    store: &Store,
    point: &ItemReadPoint,
    count: u64,
    name: &str,
    options: &Options,
    reports: &mut Vec<Value>,
) -> Result<()> {
    for (suffix, mode, exact) in [
        (
            "bounded-800",
            DateCountMode::Threshold { threshold: 800 },
            count <= 800,
        ),
        ("exact-count", DateCountMode::Exact, true),
    ] {
        measure(
            store,
            point,
            &Call::Count(ItemSelectionCountRequest {
                scope: threshold_scope(),
                mode,
            }),
            &Expected::Exact(json!({"value": count, "exact": exact})),
            0,
            &format!("threshold/{name}/{suffix}"),
            "count",
            options,
            reports,
        )
        .await?;
    }
    Ok(())
}

fn file_bytes(fixture: &Fixture) -> Result<Value> {
    let mut files = serde_json::Map::new();
    let database = fixture.database_path();
    let base = database
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("database filename is not UTF-8")?;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let name = format!("{base}{suffix}");
        let path = database.with_file_name(&name);
        let value = match std::fs::metadata(path) {
            Ok(metadata) => {
                #[cfg(unix)]
                let allocated = {
                    use std::os::unix::fs::MetadataExt;
                    Some(metadata.blocks() * 512)
                };
                #[cfg(not(unix))]
                let allocated: Option<u64> = None;
                json!({"exists": true, "logical_bytes": metadata.len(), "allocated_bytes": allocated})
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                json!({"exists": false, "logical_bytes": null, "allocated_bytes": null})
            }
            Err(error) => return Err(error.into()),
        };
        files.insert(name.into(), value);
    }
    Ok(
        json!({"files": files, "retained_table_bytes": "unknown", "temporary_peak_bytes": "unknown",
        "boundary": "live file stat outside query timers; no attribution of total DB/WAL bytes to retained rows"}),
    )
}

fn empty_members() -> ItemSelectionMemberRequest {
    let mut scope = threshold_scope();
    scope.unit_predicate = ItemPredicate::Ids { ids: vec![] };
    ItemSelectionMemberRequest {
        scope,
        order: vec![],
        after: String::new(),
        limit: 1,
    }
}

async fn acquire(store: &Store, fixture: &Fixture, edits: &mut Edits) -> Result<f64> {
    let started = Instant::now();
    // The existing borrowed Store API lets the token be fsynced before commit.
    // This avoids an unidentifiable owner if the process dies after acquisition.
    // It uses the normal lifecycle fence and no application SQL writes.
    require(
        store.connection().get_database_backend() == weft_storage::sea_orm::DbBackend::Sqlite,
        "view scale is the native SQLite fixture",
    )?;
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await?;
    let intent: Result<()> = async {
        weft_storage::lock_file_lifecycle(&tx).await?;
        let token = Store::item_retain_current_in_transaction(
            &tx,
            &space(),
            &format!("vq4-{}", edits.attempt_id),
        )
        .await?;
        require(
            token.version == ItemReadVersion::from(&edits.state),
            "retained acquisition changed its source version",
        )?;
        super::successor::check_token(fixture, &token)?;
        edits.token = Some(token);
        edits.acquisition_committed = false;
        edits.save(fixture)?;
        Ok(())
    }
    .await;
    if let Err(error) = intent {
        let rollback = tx.rollback().await;
        return Err(format!("retained intent: {error}; rollback: {:?}", rollback.err()).into());
    }
    tx.commit().await?;
    edits.acquisition_committed = true;
    edits.save(fixture)?;
    Ok(millis(started))
}

async fn release(store: &Store, fixture: &Fixture, edits: &mut Edits) -> Result<Value> {
    let Some(token) = edits.token.clone() else {
        return Ok(json!({"owned": false}));
    };
    let was_releasing = edits.releasing;
    edits.releasing = true;
    let intent = edits.save(fixture);
    let start = Instant::now();
    let result = store.item_release_retained(&token).await;
    let elapsed = millis(start);
    let already_absent = matches!(result, Err(ItemError::StaleVersion))
        && (was_releasing || !edits.acquisition_committed);
    if !already_absent {
        result.map_err(|error| {
            format!(
                "retained release: {error}; intent: {:?}",
                intent.as_ref().err().map(ToString::to_string)
            )
        })?;
    }
    // Keep the independently observed release result even if an intent fsync
    // failed; ordinary failures still attempt release rather than leak an owner.
    edits.token = None;
    edits.releasing = false;
    let invalid = store
        .item_selection_members_at(&space(), &ItemReadPoint::Retained(token), &empty_members())
        .await;
    require(
        matches!(invalid, Err(ItemError::StaleVersion)),
        "released retained token remained readable",
    )?;
    let saved = edits.save(fixture);
    if intent.is_err() || saved.is_err() {
        return Err(format!(
            "retained owner released, but witness save failed: intent={:?}; final={:?}",
            intent.err().map(|e| e.to_string()),
            saved.err().map(|e| e.to_string())
        )
        .into());
    }
    Ok(
        json!({"owned": true, "released": true, "already_absent_after_interrupted_release": already_absent,
        "released_token_rejected": true, "duration_ms": elapsed}),
    )
}

async fn recover_token(store: &Store, fixture: &Fixture, edits: &mut Edits) -> Result<()> {
    let Some(token) = edits.token.clone() else {
        return Ok(());
    };
    match store
        .item_selection_members_at(&space(), &ItemReadPoint::Retained(token), &empty_members())
        .await
    {
        Ok(_) => {
            edits.acquisition_committed = true;
            edits.save(fixture)?;
        }
        Err(ItemError::StaleVersion) if !edits.acquisition_committed || edits.releasing => {
            edits.token = None;
            edits.releasing = false;
            edits.save(fixture)?;
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

async fn cold_members(
    store: &Store,
    fixture: &mut Fixture,
    edits: &Edits,
    oracle: &Oracle,
) -> Result<Value> {
    let point = ItemReadPoint::Retained(edits.token.clone().ok_or("retained token missing")?);
    let ids = vec![
        fixture.id(oracle::FIRST_TAIL)?,
        fixture.id(oracle::SECOND_TAIL)?,
    ];
    let mut scope = threshold_scope();
    scope.unit_predicate = ItemPredicate::Ids { ids: ids.clone() };
    let request = Call::Members(ItemSelectionMemberRequest {
        scope: scope.clone(),
        order: ordinal_order(),
        after: String::new(),
        limit: 128,
    });
    let old = request.execute(store, &point).await?;
    Expected::Rows(vec![]).verify(&old, 0)?;
    let new = request.execute(store, &ItemReadPoint::Current).await?;
    Expected::Rows(ids.iter().map(|id| json!(id)).collect()).verify(&new, 0)?;
    let group = ItemSelectionDateGroupRequest {
        scope,
        granularity: DateGranularity::Year,
        parent: None,
        direction: ItemSortDirection::Asc,
        after: String::new(),
        limit: 4,
        expected: ItemReadVersion::from(&edits.initial_state),
    };
    let old_calendar = Call::Calendar(group.clone());
    let old_group = old_calendar.execute(store, &point).await?;
    Expected::Rows(vec![]).verify(&old_group, 0)?;
    let mut current_group = group;
    current_group.expected = ItemReadVersion::from(&edits.state);
    let new_calendar = Call::Calendar(current_group);
    let new_group = new_calendar.execute(store, &ItemReadPoint::Current).await?;
    // Both tails are kind0/1, hence their only calendar group is Unknown.
    Expected::Rows(vec![json!(DateGroupKey::Unknown)]).verify(&new_group, 0)?;
    let count = Call::Count(ItemSelectionCountRequest {
        scope: threshold_scope(),
        mode: DateCountMode::Exact,
    });
    let old_count = count.execute(store, &point).await?;
    Expected::Exact(json!({"value": 799, "exact": true})).verify(&old_count, 0)?;
    let now_count = count.execute(store, &ItemReadPoint::Current).await?;
    Expected::Exact(json!({"value": 801, "exact": true})).verify(&now_count, 0)?;
    require(
        oracle
            .members(
                Zone::Utc,
                State {
                    visible: Some(799),
                    date_edited: false,
                },
                &DateMemberFilter::All,
                true,
            )
            .len()
            == 799,
        "threshold source oracle differs",
    )?;
    Ok(
        json!({"old_count": 799, "current_count": 801, "cold_member_ids": ids,
        "old_members": old.value, "current_members": new.value, "old_groups": old_group.value, "current_groups": new_group.value,
        "old_member_ms": old.duration_ms, "current_member_ms": new.duration_ms,
        "old_group_ms": old_group.duration_ms, "current_group_ms": new_group.duration_ms,
        "old_exact_count_ms": old_count.duration_ms, "current_exact_count_ms": now_count.duration_ms,
        "plans": {"retained/cold-members": request.plan(store, &point).await?,
            "current/cold-members": request.plan(store, &ItemReadPoint::Current).await?,
            "retained/cold-exact-count": count.plan(store, &point).await?,
            "current/cold-exact-count": count.plan(store, &ItemReadPoint::Current).await?,
            "retained/cold-selection-calendar": old_calendar.plan(store, &point).await?,
            "current/cold-selection-calendar": new_calendar.plan(store, &ItemReadPoint::Current).await?},
        "initial_retained_reads": "one ordinal-ordered page of two members; no count/group prefetch"}),
    )
}

async fn date_refresh(store: &Store, fixture: &mut Fixture, edits: &Edits) -> Result<Value> {
    let id = fixture.id(super::model::WORK_START + oracle::DATE_EDIT_WORK)?;
    let point = ItemReadPoint::Retained(edits.token.clone().ok_or("retained date token missing")?);
    let mut rows = vec![];
    for (key, old_present) in [
        (
            DateGroupKey::Month {
                year: 2020,
                month: 1,
            },
            true,
        ),
        (
            DateGroupKey::Month {
                year: 2020,
                month: 2,
            },
            false,
        ),
    ] {
        let mut selection = dates(Zone::Utc, true, false);
        selection.query.predicate = ItemPredicate::And {
            predicates: vec![
                selection.query.predicate,
                ItemPredicate::Ids {
                    ids: vec![id.clone()],
                },
            ],
        };
        let request = Call::DateMembers(DateMemberRequest {
            selection,
            filter: DateMemberFilter::Group { key },
            order: vec![],
            after: String::new(),
            limit: 128,
        });
        let expected_row =
            json!({"id": id, "field_used": "vq_date", "family": DateFamily::Instant});
        let old = request.execute(store, &point).await?;
        Expected::Rows(if old_present {
            vec![expected_row.clone()]
        } else {
            vec![]
        })
        .verify(&old, 0)?;
        let new = request.execute(store, &ItemReadPoint::Current).await?;
        Expected::Rows(if old_present {
            vec![]
        } else {
            vec![expected_row]
        })
        .verify(&new, 0)?;
        rows.push(
            json!({"group": key, "retained_ms": old.duration_ms, "current_ms": new.duration_ms,
            "retained_members": old.value, "current_members": new.value,
            "retained_plan": request.plan(store, &point).await?,
            "current_plan": request.plan(store, &ItemReadPoint::Current).await?}),
        );
    }
    Ok(
        json!({"item_id": id, "old_ms": oracle::instant(oracle::DATE_EDIT_WORK),
        "new_ms": oracle::instant(oracle::DATE_EDIT_WORK).map(|v| v + 32 * oracle::DAY_MS), "checks": rows}),
    )
}

async fn restored(store: &Store, fixture: &mut Fixture) -> Result<()> {
    for ordinal in [
        oracle::FIRST_TAIL,
        oracle::SECOND_TAIL,
        super::model::WORK_START + oracle::DATE_EDIT_WORK,
    ] {
        let id = fixture.id(ordinal)?;
        let item = store
            .item_get(&space(), &id)
            .await?
            .ok_or("restored view item missing")?;
        let nested = item
            .properties
            .get("nested")
            .ok_or("restored nested property missing")?;
        require(
            nested.get("vq_date")
                == oracle::input_date(ordinal - super::model::WORK_START).as_ref(),
            "restored date differs from original source formula",
        )?;
        if ordinal >= oracle::FIRST_TAIL {
            require(
                nested.get("vq_visible") == Some(&json!(false)),
                "restored visibility differs",
            )?;
        }
        require(
            item.summary.title == super::model::title(ordinal, fixture.salt())
                && item.properties.get("published")
                    == super::model::published(ordinal - super::model::WORK_START, fixture.salt())
                        .as_ref(),
            "view edits changed original title/published witness",
        )?;
    }
    Ok(())
}

async fn cleanup(store: &Store, fixture: &mut Fixture, edits: &mut Edits) -> Result<Value> {
    let restore_result: Result<Vec<Value>> = async {
        let mut steps = vec![];
        while edits.completed < 6 {
            steps.push(edits.step(store, fixture).await?);
        }
        restored(store, fixture).await?;
        Ok(steps)
    }
    .await;
    // Release is attempted independently even when restoration fails.
    let released = release(store, fixture, edits).await;
    match (restore_result, released) {
        (Ok(steps), Ok(release)) => {
            edits.done(fixture)?;
            Ok(json!({"restore_steps": steps, "release": release}))
        }
        (restore, release) => Err(format!(
            "view cleanup: restore={:?}; release={:?}",
            restore.err().map(|e| e.to_string()),
            release.err().map(|e| e.to_string())
        )
        .into()),
    }
}

async fn cycle(
    store: &Store,
    fixture: &mut Fixture,
    oracle: &Oracle,
    options: &Options,
    edits: &mut Edits,
    reports: &mut Vec<Value>,
    resumed: bool,
) -> Result<Value> {
    let initial_bytes = file_bytes(fixture)?;
    if resumed {
        recover_token(store, fixture, edits).await?;
    }
    // Resuming a previously restored failed attempt proves its settlement; it
    // does not manufacture a new cold-retained observation from an old token.
    if edits.completed > 0 && edits.token.is_none() {
        let cleanup = cleanup(store, fixture, edits).await?;
        let mut result = json!({"status": "resumed_cleanup_only", "cold_boundary": "unknown_after_resume", "cleanup": cleanup});
        if fixture.successor.is_some() {
            let mut proofs = vec![];
            for applied in &edits.applied {
                proofs.push(view_input::duplicate(store, applied).await?);
            }
            result["duplicate_proofs"] = json!(proofs);
        }
        return Ok(result);
    }
    let acquire_ms = if edits.token.is_none() {
        Some(acquire(store, fixture, edits).await?)
    } else {
        None
    };
    let point = ItemReadPoint::Retained(edits.token.clone().ok_or("retained owner missing")?);
    let mut evidence = edits.evidence.clone().unwrap_or_else(|| json!({}));
    evidence["resumed"] = json!(resumed);
    if fixture.successor.is_some() && evidence.get("input").is_none() {
        evidence["input"] = json!(edits.token);
        evidence["owner"] = json!(format!("vq4-{}", edits.attempt_id));
    }
    if edits.completed == 0 {
        let request = Call::Members(ItemSelectionMemberRequest {
            scope: threshold_scope(),
            order: ordinal_order(),
            after: String::new(),
            limit: 2,
        });
        eprintln!("view_probe case=retained_initial phase=begin");
        let small = request.execute(store, &point).await?;
        eprintln!("view_probe case=retained_initial phase=end");
        expected_members(
            oracle,
            Zone::Utc,
            State {
                visible: Some(799),
                date_edited: false,
            },
            &DateMemberFilter::All,
            false,
            true,
        )
        .verify(&small, 0)?;
        require(
            small.value.as_array().is_some_and(|v| v.len() == 2) && small.more,
            "retained initial page is not exactly two members",
        )?;
        evidence["initial_page"] =
            json!({"rows": small.value, "duration_ms": small.duration_ms, "limit": 2});
        threshold(
            store,
            &ItemReadPoint::Current,
            799,
            "initial-799",
            options,
            reports,
        )
        .await?;
    }
    let mut writes = vec![];
    while edits.completed < 2 {
        writes.push(edits.step(store, fixture).await?);
        let count = 799 + u64::from(edits.completed);
        threshold(
            store,
            &ItemReadPoint::Current,
            count,
            &format!("rise-{count}"),
            options,
            reports,
        )
        .await?;
    }
    if edits.completed == 2 {
        evidence["cold"] = cold_members(store, fixture, edits, oracle).await?;
        evidence["initial_page_plan_after_cold_reads"] =
            Call::Members(ItemSelectionMemberRequest {
                scope: threshold_scope(),
                order: ordinal_order(),
                after: String::new(),
                limit: 2,
            })
            .plan(store, &point)
            .await?;
        evidence["held_bytes"] = file_bytes(fixture)?;
        edits.evidence = Some(evidence.clone());
        edits.save(fixture)?;
        writes.push(edits.step(store, fixture).await?);
    }
    if edits.completed == 3 {
        evidence["date_refresh"] = date_refresh(store, fixture, edits).await?;
        edits.evidence = Some(evidence.clone());
        edits.save(fixture)?;
        writes.push(edits.step(store, fixture).await?);
    }
    while edits.completed < 6 {
        writes.push(edits.step(store, fixture).await?);
        let count = if edits.completed == 5 { 800 } else { 799 };
        threshold(
            store,
            &ItemReadPoint::Current,
            count,
            &format!("fall-{count}"),
            options,
            reports,
        )
        .await?;
    }
    restored(store, fixture).await?;
    let mut duplicate_proofs = vec![];
    for applied in &edits.applied {
        duplicate_proofs.push(view_input::duplicate(store, applied).await?);
    }
    let released = release(store, fixture, edits).await?;
    evidence["status"] = json!("passed");
    evidence["cold_boundary"] = json!(if resumed {
        "unknown_after_resume"
    } else {
        "first access to these members/groups through this retained input after mutation; OS caches retained"
    });
    evidence["acquire_ms"] = json!(acquire_ms);
    evidence["writes"] = json!(writes);
    evidence["initial_bytes"] = initial_bytes;
    evidence["released_bytes"] = file_bytes(fixture)?;
    evidence["release"] = released;
    evidence["duplicate_proofs"] = json!(duplicate_proofs);
    edits.evidence = Some(evidence.clone());
    edits.done(fixture)?;
    Ok(evidence)
}

async fn settle_only(store: &Store, fixture: &mut Fixture, mut edits: Edits) -> Result<Value> {
    require(
        edits.completed == 6
            && edits.finished
            && edits.token.is_none()
            && !view_input::edit_next(fixture).try_exists()?,
        "settle-only only supports the fully restored stopped cycle",
    )?;
    let initial = fixture.state(store).await?;
    let expected = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?
        .expected_after
        .clone();
    require(
        initial == expected && edits.state == expected,
        "settlement state differs from durable parent chain",
    )?;
    let evidence = edits
        .evidence
        .as_ref()
        .ok_or("stopped retained evidence missing")?;
    let token: RetainedItemInput = serde_json::from_value(evidence["input"].clone())?;
    let prior_release = evidence["release"].clone();
    require(
        prior_release["released"] == true && prior_release["released_token_rejected"] == true,
        "stopped parent did not durably record release",
    )?;
    edits.begin_recovery(fixture)?;
    // Three fixed Items only; no readonly oracle or Unknown members scan.
    restored(store, fixture).await?;
    let mut proofs = vec![];
    for applied in &edits.applied {
        proofs.push(view_input::duplicate(store, applied).await?);
    }
    let start = Instant::now();
    let released = store.item_release_retained(&token).await;
    let duration_ms = millis(start);
    require(
        matches!(released, Err(ItemError::StaleVersion)),
        "settlement parent token was not already released as its durable evidence states",
    )?;
    let rejected = store
        .item_selection_members_at(
            &space(),
            &ItemReadPoint::Retained(token.clone()),
            &empty_members(),
        )
        .await;
    require(
        matches!(rejected, Err(ItemError::StaleVersion)),
        "settled parent token remains readable",
    )?;
    edits.done(fixture)?;
    let state = fixture.state(store).await?;
    require(
        state == initial,
        "settlement duplicates/release changed logical state",
    )?;
    Ok(
        json!({"settlement": super::successor::settlement_provenance(fixture)?,
        "initial_state": initial, "state": state, "new_batches": 0, "duplicate_batches": proofs.len(),
        "duplicate_proofs": proofs, "cases": [], "views": summary(fixture)?,
        "retained": {"prior_input": token, "prior_release": prior_release,
            "current_token_rejected": true, "release": {"attempted": true, "released": false,
                "already_absent": true, "released_token_rejected": true, "duration_ms": duration_ms}}}),
    )
}

pub(super) async fn run(
    store: &Store,
    fixture: &mut Fixture,
    options: &Options,
    resume_from: Option<&Path>,
) -> Result<Value> {
    require(
        [10_000, 1_000_000].contains(&fixture.manifest.count) && options.page_size == 128,
        "views probe requires fixed 10k/1m input and member page128",
    )?;
    guard(fixture, "view-probe")?;
    let prior = Edits::load(fixture, false)?;
    let needs_resume = prior.as_ref().is_some_and(Edits::needs_resume)
        || view_input::edit_next(fixture).try_exists()?;
    super::successor::check_view_action(fixture, prior.as_ref(), needs_resume)?;
    if super::successor::is_settlement(fixture) {
        require(
            resume_from.is_none(),
            "settle-only has an explicit stopped parent, not an implicit resume",
        )?;
        return settle_only(store, fixture, prior.ok_or("settlement copy missing")?).await;
    }
    let resume = view_input::resume(fixture, "view-probe", resume_from, needs_resume)?;
    let initial_state = fixture.state(store).await?;
    let oracle = Oracle::new(fixture)?;
    let mut prior = Edits::load(fixture, resume.is_some())?;
    view_input::admit_transfer_probe(fixture, &initial_state, prior.as_ref())?;
    if prior.as_ref().is_some_and(|v| !v.needs_resume()) && !super::successor::is_recovery(fixture)
    {
        let edits = prior.take().ok_or("settled edits missing")?;
        let views = view_input::settled_for_repeat(fixture)?;
        let expected = super::grow::expected_after_views(fixture, &views)?;
        require(
            initial_state == expected,
            "repeat probe is not at the known views/growth state",
        )?;
        let proofs = verify_settled_duplicates(store, fixture, &views).await?;
        let cases = readonly(store, fixture, &oracle, options, &expected).await?;
        return Ok(
            json!({"views": summary(fixture)?, "initial_state": initial_state, "state": expected,
            "cases": cases, "new_batches": 0, "duplicate_batches": proofs["duplicate_batches"], "duplicate_proofs": proofs,
            "threshold_transitions": {"execution": "prior_evidence", "witness": view_input::edit_name(fixture)},
            "retained": {"execution": "prior_evidence_not_repeated", "evidence": edits.evidence},
            "date_refresh": {"execution": "prior_evidence_not_repeated"}, "source_distribution": oracle.distribution(),
            "measurement": measurement()}),
        );
    }
    let mut reports = vec![];
    let mut edits = if let Some(mut edits) = prior {
        edits.begin_recovery(fixture)?;
        edits
    } else {
        Edits::create(fixture, initial_state.clone())?
    };
    let completed_before = edits.completed;
    let outcome: Result<Value> = async {
        let evidence = cycle(
            store,
            fixture,
            &oracle,
            options,
            &mut edits,
            &mut reports,
            resume.is_some(),
        )
        .await?;
        reports.extend(readonly(store, fixture, &oracle, options, &edits.state).await?);
        Ok(evidence)
    }
    .await;
    let evidence = match outcome {
        Ok(value) => value,
        Err(error) => {
            let cleanup = cleanup(store, fixture, &mut edits).await;
            return Err(format!(
                "view probe: {error}; cleanup: {}",
                match cleanup {
                    Ok(value) => value.to_string(),
                    Err(e) => e.to_string(),
                }
            )
            .into());
        }
    };
    let new_batches = edits
        .applied
        .iter()
        .skip(usize::from(completed_before))
        .filter(|v| !v.result.receipt.duplicate)
        .count();
    let duplicate_batches = edits
        .applied
        .iter()
        .skip(usize::from(completed_before))
        .filter(|v| v.result.receipt.duplicate)
        .count()
        + evidence["duplicate_proofs"]
            .as_array()
            .map(Vec::len)
            .unwrap_or(0);
    Ok(
        json!({"views": summary(fixture)?, "initial_state": initial_state, "state": fixture.state(store).await?,
        "cases": reports, "new_batches": new_batches, "duplicate_batches": duplicate_batches,
        "threshold_transitions": {"expected": [799, 800, 801, 800, 799], "writes": evidence["writes"], "resumed": resume.is_some()},
        "date_refresh": evidence["date_refresh"], "retained": evidence, "resume_from": resume,
        "source_distribution": oracle.distribution(), "projection_delta": view_input::projection_delta(fixture.work_count()),
        "measurement": measurement()}),
    )
}

fn measurement() -> Value {
    json!({"timing": "only awaited public Store calls; source oracle/request construction/validation/EXPLAIN/file stat excluded; process CPU/RSS includes them",
        "formal": "100 samples +5 warmup; first/continuation rotate each round and remain separate; N1 has no quantiles; existing 37 cases untouched",
        "calendar": "page128 first screen, separately named limit4 first/continuation; Month requires Year, Day requires Month; no implicit counts",
        "cold": "first access within a retained input, not OS-cold; resumed attempts mark this boundary unknown",
        "scope": "synthetic Metadata Items only; no Trove source mapping, native mount/FD, NAS, PG or OPFS claim"})
}
