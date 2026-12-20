use super::*;

mod same_day;

const FIELDS: [&str; 5] = ["recorded", "modified", "created", "published", "imported"];
const DAY_MS: i64 = 86_400_000;

fn day(day: u8) -> DateMemberFilter {
    DateMemberFilter::Group {
        key: DateGroupKey::Day {
            year: 1970,
            month: 1,
            day,
        },
    }
}

fn relation(name: &str, direction: ItemRelationDirection) -> DateRelationStep {
    DateRelationStep {
        relation: name.into(),
        direction,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}

fn dated(req: &mut ItemAssertionRequest) -> (&mut DateQuery, &mut DateMemberFilter) {
    let ItemSelection::Dated { selection, filter } = &mut req.selection.scope.selection else {
        unreachable!()
    };
    (selection, filter)
}

fn member(parent: &str, child: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: format!("{relation}-{child}"),
        parent: ItemRef::Id(parent.to_owned()),
        child: ItemRef::Temp(child.to_owned()),
        relation: relation.to_owned(),
        types: vec![],
        name: child.to_owned(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

fn group(req: &ItemAssertionRequest) -> &str {
    let ItemGroupKey::Target { id } = &req.selection.scope.groups[0].key else {
        unreachable!()
    };
    id
}

async fn channel(
    count: usize,
    days: usize,
) -> (tempfile::TempDir, Store, ItemSpaceKey, ItemAssertionRequest) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("items.db").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "assertion-days".into(),
        workspace_id: "pinned".into(),
    };
    let mut seed = FIELDS.map(index).to_vec();
    seed.push(create("channel", "channel", json!({})));
    let items = store
        .item_mutate(&key, "seed", None, &seed)
        .await
        .unwrap()
        .created_items;
    let group = &items["channel"];
    for start in (0..count).step_by(128) {
        let mut commands = Vec::new();
        for n in start..(start + 128).min(count) {
            let work = format!("work-{n}");
            let asset = format!("asset-{n}");
            let d = (n % days) as i64;
            let (unit, target) = match n % 3 {
                0 => (
                    json!({"published":{"day": d + 1}}),
                    json!({"recorded":{"ms":d * DAY_MS, "day":d + 1}}),
                ),
                1 => (
                    json!({"published":{"ms": d * DAY_MS + DAY_MS - 1}}),
                    json!({}),
                ),
                _ => (json!({}), json!({"created":{"day": d}})),
            };
            commands.extend([
                create(&work, "work", unit),
                create(&asset, "asset", target),
                member(group, &work, "contains"),
                link(&format!("link-{n}"), &work, &asset, "asset", "primary"),
            ]);
        }
        store
            .item_mutate(&key, &format!("works-{start}"), None, &commands)
            .await
            .unwrap();
    }
    let asset = relation("asset", ItemRelationDirection::Outgoing);
    let mut req = request(
        vec![],
        ItemReadVersion::from(&store.item_state(&key).await.unwrap()),
        vec![asset.clone()],
    );
    req.selection.scope.selection = ItemSelection::Dated {
        selection: DateQuery {
            query: ItemQuery::matching(
                ItemFilter {
                    types: vec!["work".into()],
                    properties: vec![],
                }
                .into(),
            ),
            unit: DateUnitSelector::Identity,
            fields: FIELDS
                .iter()
                .enumerate()
                .map(|(i, &name)| DateField {
                    name: name.into(),
                    source: if i < 3 {
                        DateSourceSelector::Related {
                            steps: vec![asset.clone()],
                            owner: DateSourceOwner::Target,
                        }
                    } else {
                        DateSourceSelector::Unit
                    },
                    instant_path: Some(vec![name.into(), "ms".into()]),
                    civil_path: Some(vec![name.into(), "day".into()]),
                })
                .collect(),
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "work-dates".into(),
        },
        filter: day(1),
    };
    req.selection.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Target {
            steps: vec![relation("contains", ItemRelationDirection::Incoming)],
        },
        key: ItemGroupKey::Target { id: group.clone() },
    });
    req.limit = MAX_ITEM_PAGE;
    (dir, store, key, req)
}

async fn check_day(
    store: &Store,
    pin: &ItemReadSnapshot,
    key: &ItemSpaceKey,
    req: &mut ItemAssertionRequest,
    d: u8,
) -> ItemAssertionPage {
    *dated(req).1 = day(d);
    let expected = store.item_selection_assertions(key, req).await.unwrap();
    let result = page(pin, key, req).await.unwrap();
    assert_eq!(result, expected);
    result
}

async fn check_index(pin: &ItemReadSnapshot, check: impl FnOnce(Option<&PinnedDays>)) {
    pin.read(async |store| {
        let state = store
            .item_read_snapshot
            .as_ref()
            .unwrap()
            .assertions
            .lock()
            .unwrap();
        check(state.days.as_ref().map(|(_, days)| days));
    })
    .await
}

async fn report(pin: &ItemReadSnapshot, label: &str, elapsed: Duration) -> usize {
    use std::sync::atomic::Ordering::Relaxed;
    pin.read(async |store| {
        let snapshot = store.item_read_snapshot.as_ref().unwrap();
        let scans = snapshot.assertion_scans.load(Relaxed);
        let scan_time = Duration::from_nanos(snapshot.assertion_scan_ns.load(Relaxed));
        let steps = snapshot.vm_blocks.load(Relaxed);
        eprintln!("{label}: {scans} ordered scans in {scan_time:?}, {elapsed:?} total, ~{steps}k SQLite VM instructions");
        steps
    }).await
}

#[tokio::test]
async fn pinned_sibling_days() {
    const DAYS: usize = 16;
    const COUNT: usize = 512;
    let (_dir, store, key, mut req) = channel(COUNT, DAYS).await;
    let details = store
        .item_selection_explain(
            &key,
            &ItemSelectionExplainRequest::Assertions {
                request: req.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        details
            .iter()
            .any(|line| line.contains("MATERIALIZE date_seek_group_keys"))
    );
    assert!(
        details
            .iter()
            .any(|line| line.contains("date_seek_local_selected"))
    );
    store
        .read_item_query(&key, None, async |read| {
            let owners =
                date_queries::target_group_owners(read.input, &key, &req.selection.scope.groups)?
                    .unwrap();
            assert_eq!(read.all(&owners).await?.len(), COUNT);
            Ok(())
        })
        .await
        .unwrap();

    let pin = store.pin_item_reads(&key).await.unwrap();
    let reference = store.pin_item_reads(&key).await.unwrap();
    let mut elapsed = Duration::ZERO;
    let mut original = Duration::ZERO;
    let mut seen = BTreeSet::new();
    for d in 1..=DAYS {
        *dated(&mut req).1 = day(d as u8);
        let expected = store.item_selection_assertions(&key, &req).await.unwrap();
        // Keep the ordinary pinned ordered scan, discarding only sibling state.
        reference
            .read(async |store| {
                store
                    .item_read_snapshot
                    .as_ref()
                    .unwrap()
                    .assertions
                    .lock()
                    .unwrap()
                    .days = None;
            })
            .await;
        let start = Instant::now();
        let baseline = page(&reference, &key, &req).await.unwrap();
        original += start.elapsed();
        let start = Instant::now();
        let got = page(&pin, &key, &req).await.unwrap();
        elapsed += start.elapsed();
        assert_eq!(baseline, expected);
        assert_eq!(got, expected);
        assert!(!got.has_more);
        assert_eq!(got.entries.len(), COUNT / DAYS);
        for entry in &got.entries {
            assert!(seen.insert(entry.unit_id.clone()));
        }
    }
    assert_eq!(seen.len(), COUNT);
    check_index(&pin, |index| {
        assert!(matches!(index, Some(PinnedDays::Complete(dates)) if dates.len() == COUNT))
    })
    .await;
    eprintln!("{DAYS} sibling days, {COUNT} works with group and asset edges");
    let before = report(&reference, "without reuse", original).await;
    let after = report(&pin, "with reuse", elapsed).await;
    assert!(after < before);
    drop((pin, reference));
    store.close().await.unwrap();
}

#[tokio::test]
async fn sibling_days_preserve_priority_reduction_missing_dates_and_group_boundaries() {
    let (_dir, store, key, mut req) = channel(6, 3).await;
    let extra = store
        .item_mutate(
            &key,
            "extra",
            None,
            &[
                create("multi", "work", json!({"published":{"day":0}})),
                create("early", "asset", json!({"recorded":{"ms":DAY_MS}})),
                create("late", "asset", json!({"recorded":{"ms":2 * DAY_MS}})),
                member(group(&req), "multi", "contains"),
                link("early-edge", "multi", "early", "asset", "primary"),
                link("late-edge", "multi", "late", "asset", "primary"),
                create("undated", "work", json!({})),
                create("unknown", "asset", json!({})),
                member(group(&req), "undated", "contains"),
                link("missing-edge", "undated", "unknown", "asset", "primary"),
                create("other", "channel", json!({})),
                create("outside", "work", json!({"published":{"day":1}})),
                create("outside-item", "asset", json!({})),
                link("other-group", "other", "outside", "contains", "primary"),
                link(
                    "outside-edge",
                    "outside",
                    "outside-item",
                    "asset",
                    "primary",
                ),
            ],
        )
        .await
        .unwrap();
    req.selection.expected = ItemReadVersion::from(&extra.state);
    let pin = store.pin_item_reads(&key).await.unwrap();
    for (reduce, counts) in [
        (DateSourceReduce::Earliest, [2, 4, 2, 0]),
        (DateSourceReduce::Latest, [2, 2, 4, 0]),
        (DateSourceReduce::AnyInRange, [2, 4, 4, 0]),
    ] {
        dated(&mut req).0.reduce = reduce;
        for (d, count) in (1..).zip(counts) {
            let got = check_day(&store, &pin, &key, &mut req, d).await;
            assert_eq!(got.entries.len(), count);
            if d == 1 {
                assert_eq!(page(&pin, &key, &req).await.unwrap(), got);
                check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::First(_))))).await;
            }
        }
        check_index(&pin, |i| {
            assert!(matches!(i, Some(PinnedDays::Complete(_))))
        })
        .await;
    }
    *dated(&mut req).1 = DateMemberFilter::Group {
        key: DateGroupKey::Unknown,
    };
    let missing = page(&pin, &key, &req).await.unwrap();
    assert_eq!(
        missing,
        store.item_selection_assertions(&key, &req).await.unwrap()
    );
    assert_eq!(missing.entries.len(), 1);
    assert_eq!(missing.entries[0].item.title, "unknown");

    let mut strict = req.clone();
    let dates = dated(&mut strict).0;
    dates.constraints.push(DateConstraint {
        field: dates.fields[3].clone(),
        reduce: DateSourceReduce::Earliest,
        filter: day(2),
    });
    for (d, count) in [(1, 2), (2, 2), (3, 0)] {
        let got = check_day(&store, &pin, &key, &mut strict, d).await;
        assert_eq!(got.entries.len(), count);
    }

    // Move the last instant of day two across midnight. Civil facts stay put.
    dated(&mut req).0.group_tz = DateTimeZone::Fixed { seconds: 3600 };
    check_day(&store, &pin, &key, &mut req, 1).await;
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::First(_))))).await;
    for (d, count) in [(2, 2), (3, 6)] {
        let got = check_day(&store, &pin, &key, &mut req, d).await;
        assert_eq!(got.entries.len(), count);
    }
    req.selection.scope.groups[0].key = ItemGroupKey::Target {
        id: extra.created_items["other"].clone(),
    };
    check_day(&store, &pin, &key, &mut req, 3).await;
    let other = check_day(&store, &pin, &key, &mut req, 2).await;
    assert_eq!(other.entries.len(), 1);
    assert_eq!(other.entries[0].unit_id, extra.created_items["outside"]);
    req.selection.scope.generation.push('2');
    check_day(&store, &pin, &key, &mut req, 2).await;
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::First(_))))).await;
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn changed_dates_stay_in_their_own_wal_snapshot() {
    let (_dir, store, key, mut req) = channel(6, 3).await;
    let old = store.pin_item_reads(&key).await.unwrap();
    let before = check_day(&store, &old, &key, &mut req, 1).await;
    let other = check_day(&store, &old, &key, &mut req, 2).await;
    let changed = store
        .item_mutate(
            &key,
            "move-date",
            None,
            &[ItemMutation::EditProperties {
                item: ItemRef::Id(before.entries[0].item.id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "recorded".into(),
                    value: ItemPropertyValue::Atomic(json!({"ms":DAY_MS})),
                }],
            }],
        )
        .await
        .unwrap();
    let new = store.pin_item_reads(&key).await.unwrap();
    assert_eq!(page(&old, &key, &req).await.unwrap(), other);
    *dated(&mut req).1 = day(1);
    assert_eq!(page(&old, &key, &req).await.unwrap(), before);
    assert_eq!(page(&new, &key, &req).await, Err(ItemError::StaleVersion));
    req.selection.expected = ItemReadVersion::from(&changed.state);
    assert_eq!(page(&old, &key, &req).await, Err(ItemError::StaleVersion));
    for (d, count) in [(1, 1), (2, 3)] {
        let got = check_day(&store, &new, &key, &mut req, d).await;
        assert_eq!(got.entries.len(), count);
    }
    drop((old, new));
    store.close().await.unwrap();
}

#[tokio::test]
async fn sibling_scan_keeps_byte_splits_cursor_binding_and_point_filters() {
    let (_dir, store, key, mut req) = channel(6, 3).await;
    *dated(&mut req).1 = day(2);
    let rows = store.item_selection_assertions(&key, &req).await.unwrap();
    let big = json!({"data":"x".repeat(MAX_ITEM_PAGE_BYTES/2)}).to_string();
    for entry in &rows.entries {
        let changed = store
            .connection()
            .execute(
                Query::update()
                    .table(edge::Entity)
                    .value(edge::Column::Properties, big.as_str())
                    .and_where(
                        Expr::col(edge::Column::EdgeId)
                            .eq(validate_uuid_bytes(&entry.edge.id).unwrap()),
                    ),
            )
            .await
            .unwrap();
        assert_eq!(changed.rows_affected(), 1);
    }
    let pin = store.pin_item_reads(&key).await.unwrap();
    let other = check_day(&store, &pin, &key, &mut req, 1).await;
    let first = check_day(&store, &pin, &key, &mut req, 2).await;
    assert!(first.has_more);
    assert_eq!(first.entries.len(), 1);
    let mut point = req.clone();
    point.identity = Some(ItemAssertionIdentity {
        unit_id: other.entries[0].unit_id.clone(),
        edge_id: other.entries[0].edge.id.clone(),
    });
    assert!(page(&pin, &key, &point).await.unwrap().entries.is_empty());
    req.after = first.through;
    *dated(&mut req).1 = day(3);
    assert_eq!(page(&pin, &key, &req).await, Err(ItemError::StaleVersion));
    let last = check_day(&store, &pin, &key, &mut req, 2).await;
    assert_eq!(last.entries.len(), 1);
    assert!(!last.has_more);
    assert_eq!(stats(&pin).await, (2, 0));
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn incomplete_dates_and_oversized_targets_never_exclude_the_last_work() {
    let (_dir, store, key, mut req) = channel(3, 3).await;
    let page_one = store.item_selection_assertions(&key, &req).await.unwrap();
    let owner = &page_one.entries[0].unit_id;
    let mut last = String::new();
    for start in (0..=PinnedDays::LIMIT).step_by(256) {
        let mut seed = Vec::new();
        for n in start..(start + 256).min(PinnedDays::LIMIT + 1) {
            let name = format!("stamp-{n}");
            let time = if n == PinnedDays::LIMIT {
                DAY_MS
            } else {
                n as i64
            };
            seed.extend([
                create(&name, "work", json!({"recorded":{"ms":time}})),
                member(owner, &name, "stamp"),
            ]);
        }
        let result = store
            .item_mutate(&key, &format!("seed-{start}"), None, &seed)
            .await
            .unwrap();
        req.selection.expected = ItemReadVersion::from(&result.state);
        if let Some(id) = result
            .created_items
            .get(&format!("stamp-{}", PinnedDays::LIMIT))
        {
            last = id.clone();
        }
    }
    // One unit has more distinct selected instants than the complete index can hold.
    let dates = dated(&mut req).0;
    dates.reduce = DateSourceReduce::AnyInRange;
    dates.fields.truncate(1);
    dates.fields[0].source = DateSourceSelector::Related {
        steps: vec![relation("stamp", ItemRelationDirection::Outgoing)],
        owner: DateSourceOwner::Target,
    };
    req.selection.steps = vec![relation("contains", ItemRelationDirection::Incoming)];
    let pin = store.pin_item_reads(&key).await.unwrap();
    check_day(&store, &pin, &key, &mut req, 1).await;
    let result = check_day(&store, &pin, &key, &mut req, 2).await;
    assert_eq!(result.entries.len(), 1);
    assert_eq!(&result.entries[0].unit_id, owner);
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::Skipped)))).await;

    // Earliest reduces all witnesses to one date. A full continuation window
    // must evict the date facts and still resume at the exact emitted key.
    let mut many = req.clone();
    dated(&mut many).0.reduce = DateSourceReduce::Earliest;
    many.selection.steps = vec![relation("stamp", ItemRelationDirection::Outgoing)];
    check_day(&store, &pin, &key, &mut many, 3).await;
    check_day(&store, &pin, &key, &mut many, 2).await;
    check_index(&pin, |i| {
        assert!(matches!(i, Some(PinnedDays::Complete(dates)) if dates.len() == 1))
    })
    .await;
    let first = check_day(&store, &pin, &key, &mut many, 1).await;
    assert!(first.has_more);
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::Skipped)))).await;
    let (scans, remaining) = stats(&pin).await;
    assert_eq!(remaining, WINDOW_ROWS - first.entries.len());
    many.after = first.through;
    check_day(&store, &pin, &key, &mut many, 1).await;
    assert_eq!(stats(&pin).await.0, scans);

    // A single selected date can also require too many source witnesses.
    let mut broad = req.clone();
    let dates = dated(&mut broad).0;
    dates.reduce = DateSourceReduce::Earliest;
    for (index, owner) in [
        DateSourceOwner::Edge,
        DateSourceOwner::Target,
        DateSourceOwner::Edge,
    ]
    .into_iter()
    .enumerate()
    {
        let mut field = dates.fields[0].clone();
        field.name = format!("source-{index}");
        let mut step = relation("stamp", ItemRelationDirection::Outgoing);
        if index != 0 {
            step.target_predicate = dates.query.predicate.clone();
        }
        field.source = DateSourceSelector::Related {
            steps: vec![step],
            owner,
        };
        dates.fields.push(field);
    }
    check_day(&store, &pin, &key, &mut broad, 3).await;
    let result = check_day(&store, &pin, &key, &mut broad, 1).await;
    assert_eq!(result.entries.len(), 1);
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::Skipped)))).await;

    // Reverse the same relation. The target now admits too many distinct units.
    dated(&mut req).0.fields[0].source = DateSourceSelector::Unit;
    let stamp = relation("stamp", ItemRelationDirection::Incoming);
    req.selection.steps = vec![stamp.clone()];
    req.selection.scope.groups[0] = ItemGroupConstraint {
        selector: ItemGroupSelector::Target { steps: vec![stamp] },
        key: ItemGroupKey::Target { id: owner.clone() },
    };
    check_day(&store, &pin, &key, &mut req, 3).await;
    let result = check_day(&store, &pin, &key, &mut req, 2).await;
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].unit_id, last);
    check_index(&pin, |i| assert!(matches!(i, Some(PinnedDays::Skipped)))).await;
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn candidates_still_require_sql_proof_and_a_complete_binding_budget() {
    let (_dir, store, key, mut req) = channel(6, 3).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    check_day(&store, &pin, &key, &mut req, 1).await;
    check_day(&store, &pin, &key, &mut req, 2).await;
    let expected = store.item_selection_assertions(&key, &req).await.unwrap();
    // Deliberately add false positives. First reprove every date, then overflow
    // only after adding the enclosing assertion's bindings.
    for count in [6, graph_queries::MAX_BINDINGS] {
        pin.read(async |store| {
            let mut state = store
                .item_read_snapshot
                .as_ref()
                .unwrap()
                .assertions
                .lock()
                .unwrap();
            let (_, PinnedDays::Complete(dates)) = state.days.as_mut().unwrap() else {
                panic!("missing complete dates")
            };
            let mut facts: Vec<_> = dates
                .iter()
                .map(|d| UnitDate {
                    family: 1,
                    time: 1,
                    unit: d.unit,
                })
                .collect();
            facts.extend((facts.len()..count).map(|n| UnitDate {
                family: 1,
                time: 1,
                unit: 10000 + n as i64,
            }));
            *dates = facts.into_boxed_slice();
        })
        .await;
        assert_eq!(page(&pin, &key, &req).await.unwrap(), expected);
    }
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn unsupported_scopes_never_seed_a_day_index() {
    let (_dir, store, key, req) = channel(6, 3).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    let first = store.item_selection_assertions(&key, &req).await.unwrap();
    let mut small = req.clone();
    small.limit = 1;
    let mut point = req.clone();
    point.identity = Some(ItemAssertionIdentity {
        unit_id: first.entries[0].unit_id.clone(),
        edge_id: first.entries[0].edge.id.clone(),
    });
    let mut all = req.clone();
    all.selection.scope.groups.clear();
    let mut missing = req.clone();
    missing.selection.scope.groups[0].key = ItemGroupKey::Missing;
    let mut ids = req.clone();
    dated(&mut ids).0.query.predicate = ItemPredicate::Ids {
        ids: vec![first.entries[0].unit_id.clone()],
    };
    let mut projected = req.clone();
    dated(&mut projected).0.unit = DateUnitSelector::RelationPath {
        steps: vec![relation("contains", ItemRelationDirection::Incoming)],
    };
    let mut composite = req;
    composite.selection.dates = Some(ItemAssertionDates {
        fields: vec![DateField {
            name: "recorded".into(),
            source: DateSourceSelector::AssertionOwner {
                owner: AssertionOwner::TerminalTargetItem,
            },
            instant_path: Some(vec!["recorded".into(), "ms".into()]),
            civil_path: None,
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        filter: day(1),
    });
    for mut req in [small, point, all, missing, ids, projected, composite] {
        for d in [1, 2] {
            check_day(&store, &pin, &key, &mut req, d).await;
            check_index(&pin, |index| assert!(index.is_none())).await;
        }
    }
    drop(pin);
    store.close().await.unwrap();
}
