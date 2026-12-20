use super::super::pinned::{WINDOW_ROWS, day_scan};
use super::*;
use crate::ItemReadSnapshot;
use crate::items::entities::edge;
use sea_orm::{
    ConnectionTrait,
    sea_query::{Expr, ExprTrait, Query},
};
use std::time::{Duration, Instant};

mod days;

async fn fixture(count: usize) -> (tempfile::TempDir, Store, ItemSpaceKey, ItemAssertionRequest) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("items.db").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "ordered-assertions".into(),
        workspace_id: "pinned".into(),
    };
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("rating"),
                index("role"),
                index("published"),
                index("rank"),
                create("left", "work", json!({"rating": 60})),
                create("right", "work", json!({"rating": 70})),
                create("shared", "image", json!({})),
                create("copy", "image", json!({})),
                ItemMutation::SetTitle {
                    item: ItemRef::Temp("copy".into()),
                    title: "shared".into(),
                },
            ],
        )
        .await
        .unwrap();
    let items = seed.created_items;
    let edges: Vec<_> = (0..count)
        .map(|n| {
            let mut properties = json!({"role": "primary", "published": n});
            if !n.is_multiple_of(3) {
                properties["rank"] = json!(n % 2);
            }
            ItemMutation::Link {
                temp_id: format!("edge-{n}"),
                parent: ItemRef::Id(
                    items[if n.is_multiple_of(2) { "left" } else { "right" }].clone(),
                ),
                child: ItemRef::Id(items[if n % 4 < 2 { "shared" } else { "copy" }].clone()),
                relation: "asset".into(),
                types: vec![],
                name: format!("link-{n}"),
                properties: serde_json::from_value(properties).unwrap(),
                order: ItemOrderTarget::End,
            }
        })
        .collect();
    for (n, chunk) in edges.chunks(512).enumerate() {
        store
            .item_mutate(&key, &format!("links-{n}"), None, chunk)
            .await
            .unwrap();
    }
    let mut req = request(
        vec![items["left"].clone(), items["right"].clone()],
        ItemReadVersion::from(&store.item_state(&key).await.unwrap()),
        vec![step("asset", ItemRelationDirection::Outgoing, "image")],
    );
    req.selection.dates = Some(ItemAssertionDates {
        fields: vec![DateField {
            name: "published".into(),
            source: DateSourceSelector::AssertionOwner {
                owner: AssertionOwner::TerminalEdge,
            },
            instant_path: Some(vec!["published".into()]),
            civil_path: None,
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Day {
                year: 1970,
                month: 1,
                day: 1,
            },
        },
    });
    req.order.push(ItemAssertionOrder::EdgeInteger {
        path: vec!["rank".into()],
        direction: ItemSortDirection::Desc,
    });
    req.limit = 127;
    (dir, store, key, req)
}

async fn page(
    pin: &ItemReadSnapshot,
    key: &ItemSpaceKey,
    req: &ItemAssertionRequest,
) -> ItemResult<ItemAssertionPage> {
    pin.read(async |store| store.item_selection_assertions(key, req).await)
        .await
}

async fn stats(pin: &ItemReadSnapshot) -> (usize, usize) {
    pin.read(async |store| {
        let state = store.item_read_snapshot.as_ref().unwrap();
        let pending = state.assertions.lock().unwrap();
        (
            state
                .assertion_scans
                .load(std::sync::atomic::Ordering::Relaxed),
            pending.window.as_ref().map_or(0, |w| {
                assert!(w.rows.capacity() <= WINDOW_ROWS);
                w.rows.len()
            }),
        )
    })
    .await
}

async fn stored_keys(pin: &ItemReadSnapshot) -> usize {
    pin.read(async |store| {
        let state = store.item_read_snapshot.as_ref().unwrap();
        let query = Query::select()
            .expr_as(Expr::col("seq").count(), "n")
            .from(("temp", day_scan::TABLE))
            .take();
        let row = state.tx.query_one(&query).await.unwrap().unwrap();
        row.try_get::<i64>("", "n").unwrap() as usize
    })
    .await
}

#[tokio::test]
async fn tied_same_day_pages_match_live_cursors_across_a_writer_commit() {
    let (_dir, store, key, mut req) = fixture(513).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    let mut live = req.clone();
    let mut expected = Vec::new();
    let start = Instant::now();
    for size in [127, 128, 128, 128, 2] {
        let result = store.item_selection_assertions(&key, &live).await.unwrap();
        assert_eq!(result.entries.len(), size);
        assert!(result.entries.iter().all(|a| a.item.title == "shared"
            && a.field_used.as_deref() == Some("published")
            && a.family == Some(DateFamily::Instant)));
        live.after.clone_from(&result.through);
        live.limit = 128;
        expected.push(result);
    }
    let live_time = start.elapsed();
    let targets: BTreeSet<_> = expected
        .iter()
        .flat_map(|page| &page.entries)
        .map(|row| &row.item.id)
        .collect();
    assert_eq!(targets.len(), 2);
    assert!(!expected.last().unwrap().has_more);
    let done = store.item_selection_assertions(&key, &live).await.unwrap();
    let mut pinned_time = Duration::ZERO;
    for (i, want) in expected.iter().enumerate() {
        let start = Instant::now();
        let got = page(&pin, &key, &req).await.unwrap();
        pinned_time += start.elapsed();
        assert_eq!(&got, want);
        req.after = got.through;
        req.limit = 128;
        if i == 0 {
            assert_eq!(stats(&pin).await, (1, 386));
            let row = &expected[1].entries[0];
            store
                .item_mutate(
                    &key,
                    "edit",
                    None,
                    &[
                        ItemMutation::SetTitle {
                            item: ItemRef::Id(row.item.id.clone()),
                            title: "changed".into(),
                        },
                        ItemMutation::Unlink {
                            edge_id: row.edge.id.clone(),
                        },
                    ],
                )
                .await
                .unwrap();
            assert_eq!(
                store.item_selection_assertions(&key, &req).await,
                Err(ItemError::StaleVersion)
            );
            let point = ItemAssertionRequest {
                identity: Some(ItemAssertionIdentity {
                    unit_id: row.unit_id.clone(),
                    edge_id: row.edge.id.clone(),
                }),
                after: String::new(),
                ..req.clone()
            };
            assert_eq!(
                page(&pin, &key, &point).await.unwrap().entries,
                std::slice::from_ref(row)
            );
            let small = ItemAssertionRequest {
                limit: 1,
                ..req.clone()
            };
            assert_eq!(
                page(&pin, &key, &small).await.unwrap().entries,
                std::slice::from_ref(row)
            );
            assert_eq!(stats(&pin).await, (1, 386));
        }
    }
    assert_eq!(stats(&pin).await, (1, 0));
    assert_eq!(page(&pin, &key, &req).await.unwrap(), done);
    eprintln!(
        "513 same-day assertions, 5 pages, 1 ordered pin scan, live {live_time:?}, pin {pinned_time:?}"
    );
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn day_scan_resumes_after_cancellation_and_rechecks_membership_on_reopen() {
    const COUNT: usize = WINDOW_ROWS + 256;
    let (dir, store, key, mut req) = fixture(COUNT).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    let first = page(&pin, &key, &req).await.unwrap();
    assert_eq!(stored_keys(&pin).await, COUNT);
    let mut expected = first.entries;
    req.after = first.through;
    req.limit = MAX_ITEM_PAGE;

    // Cancel a replacement scan after its SQL and hydration but before the
    // savepoint can commit. The next request must restart at the public key.
    let mut unordered = req.clone();
    unordered.order.clear();
    unordered.after.clear();
    pin.read(async |store| {
        let snapshot = store.item_read_snapshot.as_ref().unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let replacement = store.read_item_query(&key, None, async |read| {
            let prepared = unordered.query().prepare(read).await?;
            let (page, _state) = snapshot.assertion_page(read, &unordered, prepared).await?;
            started.send(page).unwrap();
            std::future::pending::<ItemResult<()>>().await
        });
        tokio::select! {
            page = ready => assert!(page.unwrap().has_more),
            result = replacement => panic!("unexpected completion: {result:?}"),
        }
    })
    .await;
    assert_eq!(stats(&pin).await, (2, 0));
    assert_eq!(stored_keys(&pin).await, COUNT);
    let mut live = req.clone();
    let mut pages = Vec::new();
    loop {
        let page = store.item_selection_assertions(&key, &live).await.unwrap();
        expected.extend_from_slice(&page.entries);
        live.after.clone_from(&page.through);
        let done = !page.has_more;
        pages.push(page);
        if done {
            break;
        }
    }
    assert_eq!(expected.len(), COUNT);
    let revoked = expected.last().unwrap().unit_id.clone();
    let mut retained = expected.iter().filter(|row| row.unit_id != revoked);
    let moved = retained.next().unwrap().edge.id.clone();
    let unlinked = retained.next().unwrap().edge.id.clone();
    let changed = store
        .item_mutate(
            &key,
            "change-membership",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(revoked.clone()),
                    key: "rating".into(),
                    value: Some(json!(0)),
                },
                create("outside", "work", json!({"rating": 70})),
                ItemMutation::MoveEdge {
                    edge_id: moved.clone(),
                    parent: ItemRef::Temp("outside".into()),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Unlink {
                    edge_id: unlinked.clone(),
                },
            ],
        )
        .await
        .unwrap();
    let mut old = req.clone();
    for want in pages {
        let got = page(&pin, &key, &old).await.unwrap();
        assert_eq!(got, want);
        old.after = got.through;
    }
    assert_eq!(stats(&pin).await, (3, 0));
    assert_eq!(stored_keys(&pin).await, 0);
    drop(pin);
    store.close().await.unwrap();

    let url = format!("sqlite://{}", dir.path().join("items.db").display());
    let store = Store::open_existing(&url).await.unwrap();
    let pin = store.pin_item_reads(&key).await.unwrap();
    assert_eq!(page(&pin, &key, &req).await, Err(ItemError::StaleVersion));
    req.selection.expected = ItemReadVersion::from(&changed.state);
    assert_eq!(page(&pin, &key, &req).await, Err(ItemError::StaleVersion));
    req.after.clear();
    expected
        .retain(|row| row.unit_id != revoked && row.edge.id != moved && row.edge.id != unlinked);
    let mut visible = Vec::new();
    loop {
        let got = page(&pin, &key, &req).await.unwrap();
        assert_eq!(
            got,
            store.item_selection_assertions(&key, &req).await.unwrap()
        );
        visible.extend(got.entries);
        if !got.has_more {
            break;
        }
        req.after = got.through;
    }
    assert_eq!(visible, expected);
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn continuation_requires_the_bound_request_and_exact_previous_cursor() {
    let (_dir, store, key, mut req) = fixture(300).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    let first = page(&pin, &key, &req).await.unwrap();
    req.after = first.through;
    req.limit = 128;
    let mut changed = req.clone();
    changed.selection.scope.generation.push('2');
    assert_eq!(
        page(&pin, &key, &changed).await,
        Err(ItemError::StaleVersion)
    );
    changed = req.clone();
    changed.selection.expected.change_head += 1;
    assert_eq!(
        page(&pin, &key, &changed).await,
        Err(ItemError::StaleVersion)
    );
    changed = req.clone();
    changed.order.clear();
    assert_eq!(
        page(&pin, &key, &changed).await,
        Err(ItemError::StaleVersion)
    );
    let other = ItemSpaceKey {
        workspace_id: "other".into(),
        ..key.clone()
    };
    assert_eq!(page(&pin, &other, &req).await, Err(ItemError::StaleVersion));
    changed = req.clone();
    changed.after = "{".into();
    assert_eq!(
        page(&pin, &key, &changed).await,
        Err(ItemError::InvalidPage)
    );
    for limit in [0, MAX_ITEM_PAGE + 1] {
        let invalid = ItemAssertionRequest {
            limit,
            ..req.clone()
        };
        assert_eq!(
            page(&pin, &key, &invalid).await,
            Err(ItemError::InvalidPage)
        );
    }
    assert_eq!(stats(&pin).await, (1, 173));
    // The anchor order is cleared by normalization. A raw request change must
    // still start a new sequence even with the same valid cursor binding.
    let ItemSelection::Query { query } = &mut req.selection.scope.selection else {
        unreachable!()
    };
    query.order.push(ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    });
    let expected = store.item_selection_assertions(&key, &req).await.unwrap();
    assert_eq!(page(&pin, &key, &req).await.unwrap(), expected);
    assert_eq!(stats(&pin).await, (2, 45));
    // Replaying a prior boundary is a legal read, but not a cache hit.
    assert_eq!(page(&pin, &key, &req).await.unwrap(), expected);
    assert_eq!(stats(&pin).await, (3, 45));
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn bounded_window_refills_from_the_last_emitted_key() {
    let count = WINDOW_ROWS + 63;
    let (_dir, store, key, mut req) = fixture(count).await;
    let pin = store.pin_item_reads(&key).await.unwrap();
    req.selection.dates = None;
    req.order.clear();
    let mut seen = BTreeSet::new();
    loop {
        let expected = store.item_selection_assertions(&key, &req).await.unwrap();
        let got = page(&pin, &key, &req).await.unwrap();
        assert_eq!(got, expected);
        let (scans, remaining) = stats(&pin).await;
        assert!(remaining + got.entries.len() <= WINDOW_ROWS);
        if seen.is_empty() {
            assert_eq!((scans, remaining), (1, WINDOW_ROWS - 127));
        }
        for row in got.entries {
            assert!(seen.insert(row.edge.id));
        }
        if !got.has_more {
            break;
        }
        req.limit = 128;
        req.after = got.through;
    }
    assert_eq!(seen.len(), count);
    assert_eq!(stats(&pin).await, (2, 0));
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn byte_split_preserves_the_unconsumed_row_and_defers_a_later_error() {
    let (_dir, store, key, mut req) = fixture(255).await;
    let first = store.item_selection_assertions(&key, &req).await.unwrap();
    let next = ItemAssertionRequest {
        after: first.through.clone(),
        limit: 128,
        ..req.clone()
    };
    let second = store.item_selection_assertions(&key, &next).await.unwrap();
    // Model two large projected edges and one unreadable last edge. The first
    // page breaks just before its 127th row. The next page has a bad lookahead.
    let big = json!({"data": "x".repeat(MAX_ITEM_PAGE_BYTES / 2)}).to_string();
    for (entry, data) in [
        (&first.entries[0], big.as_str()),
        (&first.entries[126], big.as_str()),
        (&second.entries[127], "{"),
    ] {
        let changed = store
            .connection()
            .execute(
                Query::update()
                    .table(edge::Entity)
                    .value(edge::Column::Properties, data)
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
    for size in [126, 128] {
        let got = page(&pin, &key, &req).await.unwrap();
        assert_eq!(
            got,
            store.item_selection_assertions(&key, &req).await.unwrap()
        );
        assert_eq!(got.entries.len(), size);
        assert!(got.has_more);
        assert!(serde_json::to_vec(&got).unwrap().len() <= MAX_ITEM_PAGE_BYTES);
        req.limit = 128;
        req.after = got.through;
    }
    assert_eq!(stats(&pin).await, (1, 1));
    assert_eq!(page(&pin, &key, &req).await, Err(ItemError::Schema));
    assert_eq!(
        store.item_selection_assertions(&key, &req).await,
        Err(ItemError::Schema)
    );
    drop(pin);
    store.close().await.unwrap();
}

#[tokio::test]
async fn exact_cached_boundary_still_validates_the_saved_sort_key() {
    use crate::items::entities::item;
    let (_dir, store, key, mut req) = fixture(129).await;
    // SQLite can order these bytes, but a title cursor requires valid UTF-8.
    let changed = store
        .connection()
        .execute(
            Query::update()
                .table(item::Entity)
                .value(item::Column::TitleSort, vec![u8::MAX])
                .and_where(Expr::col(item::Column::Title).eq("shared")),
        )
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 2);
    let pin = store.pin_item_reads(&key).await.unwrap();
    let first = store.item_selection_assertions(&key, &req).await.unwrap();
    assert_eq!(page(&pin, &key, &req).await.unwrap(), first);
    assert_eq!(stats(&pin).await, (1, 2));
    req.after = first.through;
    assert_eq!(page(&pin, &key, &req).await, Err(ItemError::InvalidPage));
    assert_eq!(
        store.item_selection_assertions(&key, &req).await,
        Err(ItemError::InvalidPage)
    );
    drop(pin);
    store.close().await.unwrap();
}
