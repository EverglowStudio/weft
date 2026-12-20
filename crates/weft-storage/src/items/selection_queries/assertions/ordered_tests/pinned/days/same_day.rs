//! Many distinct dated members, each bound directly to one File.
use super::*;

mod projected;

const PER_PARENT: usize = 32;
type Expected = (usize, String, String, String);

fn property(path: &str, value: &str) -> ItemFilter {
    ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec![path.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(value.into()),
        }],
    }
}

fn file_step(roles: &[&str]) -> DateRelationStep {
    DateRelationStep {
        edge_predicate: ItemEdgePredicate::Or {
            predicates: roles
                .iter()
                .map(|role| property("role", role).into())
                .collect(),
        },
        ..relation("file", ItemRelationDirection::Outgoing)
    }
}

fn select_files(req: &mut ItemAssertionRequest) {
    // Eligibility requires a parent and a binding. The flat branch excludes covers.
    let parent = ItemFilter {
        types: vec!["channel".into()],
        properties: vec![],
    };
    let eligible = file_step(&["primary", "cover", "attachment", "alternate"]);
    req.selection.scope.groups.clear();
    req.selection.steps = vec![file_step(&["primary", "attachment", "alternate"])];
    let dates = dated(req).0;
    dates.query = ItemQuery::matching(ItemPredicate::And {
        predicates: vec![
            relation("contains", ItemRelationDirection::Incoming).exists(parent.into()),
            eligible.exists(ItemPredicate::default()),
            property("media_kind", "video").into(),
        ],
    });
    dates.fields = ["latest_import", "first_import"]
        .into_iter()
        .map(|name| DateField {
            name: name.into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec![format!("{name}_ms")]),
            civil_path: Some(vec![format!("{name}_day")]),
        })
        .collect();
    dates.group_tz = DateTimeZone::Named {
        name: "Asia/Shanghai".into(),
    };
    req.order = vec![ItemAssertionOrder::EdgeInteger {
        path: vec!["ordinal".into()],
        direction: ItemSortDirection::Asc,
    }];
    req.limit = 127;
}

fn file_member(parent: &str, n: usize) -> [ItemMutation; 4] {
    let unit = format!("member-{n}");
    let file = format!("file-{n}");
    // The first two members moved from day one to day two. The rest either
    // moved onto day one or have only a first import on that day.
    let mut facts = match (n, n % 4) {
        (0, _) => json!({"latest_import_ms": DAY_MS, "first_import_ms": 0}),
        (1, _) => json!({"latest_import_day": 1, "first_import_day": 0}),
        (_, 0) => json!({"latest_import_ms": n, "first_import_ms": -DAY_MS}),
        (_, 1) => json!({"latest_import_day": 0, "first_import_ms": -DAY_MS}),
        (_, 2) => json!({"first_import_ms": n}),
        _ => json!({"first_import_day": 0}),
    };
    facts["media_kind"] = json!("video");
    let mut binding = link(&format!("binding-{n}"), &unit, &file, "file", "primary");
    let ItemMutation::Link { properties, .. } = &mut binding else {
        unreachable!()
    };
    properties.insert("ordinal".into(), json!(n % 2));
    [
        create(&unit, "member", facts),
        ItemMutation::Create {
            temp_id: file.clone(),
            kind: ItemContentKind::File,
            types: vec![],
            title: file,
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{n:064x}"),
                size: 1,
                media_type: "video/mp4".into(),
            }),
        },
        member(parent, &unit, "contains"),
        binding,
    ]
}

async fn measure(count: usize, projection_only: bool) {
    let seed_start = Instant::now();
    let (_dir, store, key, mut req) = channel(0, 1).await;
    let total = count + 2;
    let mut seed = [
        "latest_import_ms",
        "latest_import_day",
        "first_import_ms",
        "first_import_day",
        "media_kind",
        "role",
        "ordinal",
    ]
    .map(index)
    .to_vec();
    // Bound sibling lists during setup without constraining the date query.
    seed.extend(
        (0..total.div_ceil(PER_PARENT))
            .map(|i| create(&format!("parent-{i}"), "channel", json!({}))),
    );
    let mut parents = std::collections::BTreeMap::new();
    for (i, chunk) in seed.chunks(MAX_ITEM_MUTATIONS).enumerate() {
        let made = store
            .item_mutate(&key, &format!("indexes-and-parents-{i}"), None, chunk)
            .await
            .unwrap();
        parents.extend(made.created_items);
    }
    let mut expected = Vec::with_capacity(count);
    let mut next_day = Vec::new();
    let full = if projection_only { 128 } else { total };
    for start in (0..full).step_by(128) {
        let range = start..(start + 128).min(full);
        let commands: Vec<_> = range
            .clone()
            .flat_map(|n| file_member(&parents[&format!("parent-{}", n / PER_PARENT)], n))
            .collect();
        let made = store
            .item_mutate(&key, &format!("members-{start}"), None, &commands)
            .await
            .unwrap();
        req.selection.expected = ItemReadVersion::from(&made.state);
        for n in range {
            let unit = made.created_items[&format!("member-{n}")].clone();
            if n < 2 {
                next_day.push(unit);
                continue;
            }
            expected.push((
                n % 2,
                unit,
                made.created_edges[&format!("binding-{n}")].clone(),
                made.created_items[&format!("file-{n}")].clone(),
            ));
        }
    }
    if projection_only {
        projected::extend(&store, &key, full..total, &mut expected)
            .await
            .unwrap();
    }
    eprintln!(
        "seeded {total} file bindings ({full} via mutations) in {:?}",
        seed_start.elapsed()
    );
    // The integer ties span window boundaries. Check every identity and target
    // against the mutation receipts and the generated projection inputs.
    expected.sort_unstable();
    select_files(&mut req);
    let pin = store.pin_item_reads(&key).await.unwrap();
    let mut pinned_time = Duration::ZERO;
    let mut offset = 0;
    let mut pages = 0;
    while offset < count {
        let start = Instant::now();
        let got = page(&pin, &key, &req).await.unwrap();
        pinned_time += start.elapsed();
        if pages == 0 {
            eprintln!("{count} same-day file bindings, first page {pinned_time:?}");
            assert_eq!(stored_keys(&pin).await, count.min(day_scan::SCAN_ROWS));
        }
        // Sample both ends for the larger projection-only measurements.
        if !projection_only || pages == 0 || !got.has_more {
            assert_eq!(
                got,
                store.item_selection_assertions(&key, &req).await.unwrap()
            );
        }
        assert_eq!(got.version, req.selection.expected);
        assert_ne!(got.through, req.after);
        assert_eq!(got.entries.len(), (count - offset).min(req.limit as usize));
        for row in &got.entries {
            let (ordinal, unit, edge, file) = &expected[offset];
            assert_eq!(
                (&row.unit_id, &row.edge.id, &row.item.id),
                (unit, edge, file)
            );
            assert_eq!(row.edge.properties["ordinal"], json!(ordinal));
            // Dates filter the anchor only. The assertion has no date policy.
            assert_eq!(row.field_used, None);
            assert_eq!(row.family, None);
            offset += 1;
        }
        assert_eq!(got.has_more, offset < count);
        req.after = got.through;
        req.limit = 128;
        pages += 1;
    }
    let (scans, remaining) = stats(&pin).await;
    eprintln!("{count} same-day file bindings, {pages} pages");
    report(&pin, "pinned", pinned_time).await;
    assert_eq!(remaining, 0);
    assert_eq!(scans, count.div_ceil(day_scan::SCAN_ROWS));
    assert_eq!(stored_keys(&pin).await, 0);
    let done = page(&pin, &key, &req).await.unwrap();
    assert_eq!(
        done,
        store.item_selection_assertions(&key, &req).await.unwrap()
    );
    assert!(done.entries.is_empty());
    assert!(!done.has_more);
    assert_eq!(done.through, req.after);

    // Both excluded members must be visible on their latest import day.
    req.after.clear();
    req.limit = 127;
    let other = check_day(&store, &pin, &key, &mut req, 2).await;
    assert!(!other.has_more);
    assert_eq!(
        other
            .entries
            .into_iter()
            .map(|row| row.unit_id)
            .collect::<Vec<_>>(),
        next_day
    );
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn same_day_files_cross_three_windows() {
    measure(2_200, false).await;
}

#[tokio::test]
#[ignore = "large SQLite same-day pagination measurement"]
async fn same_day_files_ten_thousand() {
    measure(10_000, false).await;
}

#[tokio::test]
#[ignore = "large SQLite projection-only pagination measurement"]
async fn projected_day_files_ten_thousand() {
    measure(10_000, true).await;
}

#[tokio::test]
#[ignore = "large SQLite projection-only pagination measurement"]
async fn projected_day_files_over_forty_thousand() {
    measure(40_961, true).await;
}

#[tokio::test]
#[ignore = "large SQLite projection crossing the per-pin TEMP budget"]
async fn projected_day_exhausts_scan_budget_and_seeks_from_last_emitted_key() {
    measure(day_scan::SCAN_ROWS + 1, true).await;
}
