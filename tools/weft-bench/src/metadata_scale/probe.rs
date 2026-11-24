use super::{
    Options, Result,
    fixture::*,
    millis,
    oracle::{Oracle, Scope, Selection},
    require,
};
pub(super) use super::{
    edit::{local_edit, verify_indexed_edits},
    oracle::Case,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs::File, time::Instant};
use weft_storage::{Store, items::*};

fn property(
    path: &[&str],
    operator: ItemPropertyOperator,
    value: ItemScalar,
) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|s| (*s).into()).collect(),
        operator,
        value,
    }
}

fn evidence(author: bool) -> ItemFilter {
    let mut properties = vec![
        property(
            &["source"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("primary".into()),
        ),
        property(
            &["confirmed"],
            ItemPropertyOperator::Eq,
            ItemScalar::Bool(true),
        ),
    ];
    if author {
        properties.push(property(
            &["role"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("creator".into()),
        ));
    }
    ItemFilter {
        types: vec![ASSERTION.into()],
        properties,
    }
}

fn relation(
    fixture: &mut Fixture,
    authored: bool,
    targets: &[u64],
    mode: ItemRelationMatch,
) -> Result<ItemRelationFilter> {
    Ok(ItemRelationFilter {
        relation: if authored { AUTHORED } else { TAGGED }.into(),
        direction: if authored {
            ItemRelationDirection::Incoming
        } else {
            ItemRelationDirection::Outgoing
        },
        targets: targets
            .iter()
            .map(|index| {
                fixture.id(if authored {
                    AUTHOR_START + index
                } else {
                    TAG_START + index
                })
            })
            .collect::<Result<_>>()?,
        mode,
        edge_predicate: evidence(authored).into(),
    })
}

fn case(
    fixture: &mut Fixture,
    name: &'static str,
    scope: Scope,
    selection: Selection,
    order: Vec<ItemQueryOrder>,
    full: bool,
) -> Result<Case> {
    let node_scope = match scope {
        Scope::All => ItemQueryScope::All,
        Scope::DeletedRoot => ItemQueryScope::Reachable {
            root: fixture
                .manifest
                .scope_items
                .get(DELETED_BRIDGE)
                .ok_or("deleted scope root missing")?
                .clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: true,
        },
        Scope::Descendants {
            root,
            hops,
            include_self,
        } => ItemQueryScope::Reachable {
            root: fixture.id(root)?,
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: hops.map_or(ItemQueryDepth::All, |hops| ItemQueryDepth::UpTo { hops }),
            include_self,
        },
    };
    let mut filter = ItemFilter {
        types: vec![
            if matches!(selection, Selection::Business | Selection::Exact(_)) {
                ENTITY
            } else {
                WORK
            }
            .into(),
        ],
        properties: vec![],
    };
    let mut relations = vec![];
    match selection {
        Selection::Unique(ordinal) | Selection::Exact(ordinal) => filter.properties.push(property(
            &["ordinal"],
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(ordinal),
        )),
        Selection::Range => filter.properties.extend([
            property(
                &["rating"],
                ItemPropertyOperator::Gte,
                ItemScalar::Unsigned(50),
            ),
            property(
                &["rating"],
                ItemPropertyOperator::Lt,
                ItemScalar::Unsigned(60),
            ),
        ]),
        Selection::Nested => filter.properties.push(property(
            &["nested", "rank"],
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(3),
        )),
        Selection::AuthorTags => {
            filter.types.push("fixture:media-2".into());
            filter.properties.extend([
                property(
                    &["rating"],
                    ItemPropertyOperator::Gte,
                    ItemScalar::Unsigned(20),
                ),
                property(
                    &["rating"],
                    ItemPropertyOperator::Lt,
                    ItemScalar::Unsigned(90),
                ),
            ]);
            relations.push(relation(fixture, true, &[0, 0], ItemRelationMatch::Any)?);
            relations.push(relation(
                fixture,
                false,
                &[0, 1, 1],
                ItemRelationMatch::All,
            )?);
            relations.push(relation(fixture, false, &[2], ItemRelationMatch::None)?);
        }
        Selection::HotTag => {
            relations.push(relation(fixture, false, &[0], ItemRelationMatch::Any)?)
        }
        Selection::SparseAuthor => {
            relations.push(relation(fixture, true, &[255], ItemRelationMatch::Any)?)
        }
        Selection::SparseTag => {
            relations.push(relation(fixture, false, &[255], ItemRelationMatch::All)?)
        }
        _ => {}
    }
    Ok(Case {
        name,
        scope,
        selection,
        full,
        query: ItemQuery {
            scope: node_scope,
            predicate: {
                let mut predicates = vec![ItemPredicate::Filter { filter }];
                predicates.extend(
                    relations
                        .into_iter()
                        .map(|filter| ItemPredicate::Relation { filter }),
                );
                ItemPredicate::And { predicates }
            },
            order,
        },
    })
}

pub(super) fn cases(fixture: &mut Fixture) -> Result<Vec<Case>> {
    let midpoint = WORK_START + fixture.work_count() / 2;
    let descendants = |root| Scope::Descendants {
        root,
        hops: None,
        include_self: false,
    };
    let title = |direction| vec![ItemQueryOrder::Title { direction }];
    let time = |direction| {
        vec![ItemQueryOrder::Time {
            path: vec!["published".into()],
            direction,
        }]
    };
    let mut cases = vec![
        case(
            fixture,
            "all",
            Scope::All,
            Selection::Business,
            vec![],
            true,
        )?,
        case(
            fixture,
            "unique_property",
            Scope::All,
            Selection::Unique(midpoint),
            vec![],
            true,
        )?,
        case(
            fixture,
            "range",
            Scope::All,
            Selection::Range,
            title(ItemSortDirection::Asc),
            false,
        )?,
        case(
            fixture,
            "nested",
            Scope::All,
            Selection::Nested,
            time(ItemSortDirection::Asc),
            false,
        )?,
        case(
            fixture,
            "deep_all_beyond_64",
            descendants(0),
            Selection::Unique(WORK_START + 8),
            title(ItemSortDirection::Asc),
            true,
        )?,
        case(
            fixture,
            "deep_up_to_64",
            Scope::Descendants {
                root: 0,
                hops: Some(64),
                include_self: false,
            },
            Selection::Unique(WORK_START + 8),
            title(ItemSortDirection::Asc),
            true,
        )?,
        case(
            fixture,
            "cycle_subtree",
            descendants(48),
            Selection::Unique(WORK_START + 8),
            vec![],
            true,
        )?,
        case(
            fixture,
            "hot_tag_title",
            Scope::All,
            Selection::HotTag,
            title(ItemSortDirection::Asc),
            false,
        )?,
        case(
            fixture,
            "sparse_author_time",
            Scope::All,
            Selection::SparseAuthor,
            time(ItemSortDirection::Asc),
            true,
        )?,
        case(
            fixture,
            "sparse_tag_shuffle",
            Scope::All,
            Selection::SparseTag,
            vec![ItemQueryOrder::Shuffle { seed: 42 }],
            false,
        )?,
        case(
            fixture,
            "author_tags_title",
            descendants(LARGE),
            Selection::AuthorTags,
            title(ItemSortDirection::Asc),
            false,
        )?,
        case(
            fixture,
            "author_tags_time",
            descendants(LARGE),
            Selection::AuthorTags,
            time(ItemSortDirection::Desc),
            false,
        )?,
        case(
            fixture,
            "author_tags_shuffle",
            descendants(LARGE),
            Selection::AuthorTags,
            vec![ItemQueryOrder::Shuffle { seed: 42 }],
            false,
        )?,
        case(
            fixture,
            "small_author_tags",
            descendants(SMALL),
            Selection::AuthorTags,
            title(ItemSortDirection::Asc),
            true,
        )?,
    ];
    for (name, scope, selection) in [
        (
            "finite_depth_one_hit",
            Scope::Descendants {
                root: WIDE_START,
                hops: Some(1),
                include_self: false,
            },
            Selection::Unique(WORK_START + 1),
        ),
        (
            "finite_depth_two_hit",
            Scope::Descendants {
                root: LARGE,
                hops: Some(2),
                include_self: false,
            },
            Selection::Unique(WORK_START + 1),
        ),
        (
            "finite_depth_one_miss",
            Scope::Descendants {
                root: LARGE,
                hops: Some(1),
                include_self: false,
            },
            Selection::Unique(WORK_START + 1),
        ),
        (
            "depth_zero_include_root",
            Scope::Descendants {
                root: 0,
                hops: Some(0),
                include_self: true,
            },
            Selection::Exact(0),
        ),
        (
            "depth_zero_exclude_root",
            Scope::Descendants {
                root: 0,
                hops: Some(0),
                include_self: false,
            },
            Selection::Exact(0),
        ),
        (
            "cycle_include_root",
            Scope::Descendants {
                root: 48,
                hops: None,
                include_self: true,
            },
            Selection::Exact(48),
        ),
        (
            "cycle_exclude_root",
            Scope::Descendants {
                root: 48,
                hops: None,
                include_self: false,
            },
            Selection::Exact(48),
        ),
        (
            "other_relation_bridge_excluded",
            descendants(SCOPE_ROOT),
            Selection::Unique(WORK_START + 1),
        ),
        (
            "deleted_node_bridge_excluded",
            descendants(SCOPE_ROOT),
            Selection::Unique(WORK_START + 2),
        ),
        (
            "deleted_edge_bridge_excluded",
            descendants(SCOPE_ROOT),
            Selection::Unique(WORK_START + 3),
        ),
        (
            "deleted_root_empty",
            Scope::DeletedRoot,
            Selection::Business,
        ),
    ] {
        cases.push(case(fixture, name, scope, selection, vec![], true)?);
    }
    for (name, root, order, full) in [
        (
            "small_title_asc",
            SMALL,
            title(ItemSortDirection::Asc),
            true,
        ),
        (
            "small_title_desc",
            SMALL,
            title(ItemSortDirection::Desc),
            true,
        ),
        ("small_time_asc", SMALL, time(ItemSortDirection::Asc), true),
        (
            "small_time_desc",
            SMALL,
            time(ItemSortDirection::Desc),
            true,
        ),
        (
            "small_shuffle_zero",
            SMALL,
            vec![ItemQueryOrder::Shuffle { seed: 0 }],
            true,
        ),
        (
            "small_shuffle_max",
            SMALL,
            vec![ItemQueryOrder::Shuffle { seed: u64::MAX }],
            true,
        ),
        (
            "large_title_asc",
            LARGE,
            title(ItemSortDirection::Asc),
            false,
        ),
        (
            "large_title_desc",
            LARGE,
            title(ItemSortDirection::Desc),
            false,
        ),
        ("large_time_asc", LARGE, time(ItemSortDirection::Asc), false),
        (
            "large_time_desc",
            LARGE,
            time(ItemSortDirection::Desc),
            false,
        ),
        (
            "large_shuffle_zero",
            LARGE,
            vec![ItemQueryOrder::Shuffle { seed: 0 }],
            false,
        ),
        (
            "large_shuffle_max",
            LARGE,
            vec![ItemQueryOrder::Shuffle { seed: u64::MAX }],
            false,
        ),
    ] {
        cases.push(case(
            fixture,
            name,
            descendants(root),
            Selection::Work,
            order,
            full,
        )?);
    }
    Ok(cases)
}

pub(super) async fn validate_first(
    store: &Store,
    fixture: &mut Fixture,
    case: &Case,
    page_size: u32,
) -> Result<ItemList> {
    let oracle = Oracle::prepare(case, fixture)?;
    let page = store
        .item_query(&space(), &case.query, "", page_size)
        .await?;
    oracle.validate(&page, 0, page_size)?;
    Ok(page)
}

async fn complete(store: &Store, case: &Case, oracle: &Oracle, page_size: u32) -> Result<Value> {
    eprintln!("metadata_scale traversal {}", case.name);
    let mut after = String::new();
    let mut rows = 0;
    let mut pages = 0;
    let mut query_ms = 0.0;
    let started = Instant::now();
    let mut observed = blake3::Hasher::new();
    loop {
        // Varying limits exercise that page size is not part of cursor identity.
        let limit = if pages % 3 == 1 {
            page_size.div_ceil(2)
        } else {
            page_size
        };
        let before = Instant::now();
        let page = store
            .item_query(&space(), &case.query, &after, limit)
            .await?;
        query_ms += millis(before);
        oracle.validate(&page, rows, limit)?;
        for entry in &page.entries {
            observed.update(uuid::Uuid::parse_str(&entry.item.id)?.as_bytes());
        }
        rows += page.entries.len();
        pages += 1;
        if !page.has_more {
            if page.entries.is_empty() {
                require(
                    page.through == after,
                    "empty page fabricated a cursor anchor",
                )?;
            } else {
                let before = Instant::now();
                let tail = store
                    .item_query(&space(), &case.query, &page.through, page_size)
                    .await?;
                query_ms += millis(before);
                pages += 1;
                oracle.validate(&tail, rows, page_size)?;
                require(
                    tail.through == page.through,
                    "terminal empty page changed cursor",
                )?;
            }
            break;
        }
        require(page.through != after, "continuation did not advance")?;
        after = page.through;
    }
    require(rows == oracle.len(), "incomplete oracle traversal")?;
    Ok(
        json!({"query": case.name, "rows": rows, "pages": pages, "query_ms": query_ms,
        "duration_ms": millis(started), "observed_ordered_ids_blake3": observed.finalize().to_hex().to_string(),
        "oracle": oracle.report(), "complete_strict_order": true, "unique_ids": true,
        "timing_scope": "Query-call sum excludes oracle and page validation. Duration includes traversal validation, excludes oracle preparation.",
        "query_cost": "SQL repeats the candidate/recursive/sort work on each requested page; keyset is not a cached permutation"}),
    )
}

fn witness(fixture: &Fixture, entries: BTreeMap<String, Value>) -> Value {
    json!({"format": 1, "input_fingerprint": fixture.manifest.input_fingerprint,
        "identity_blake3": fixture.manifest.identity_blake3,
        "recorded_process_id": std::process::id(), "queries": entries})
}

fn save_witness(fixture: &Fixture, entries: BTreeMap<String, Value>) -> Result<()> {
    let path = fixture.root().join("query-witness-v2.json");
    let current = witness(fixture, entries);
    if path.exists() {
        let existing: Value = serde_json::from_reader(File::open(&path)?)?;
        require(
            existing["format"] == current["format"]
                && existing["input_fingerprint"] == current["input_fingerprint"]
                && existing["identity_blake3"] == current["identity_blake3"],
            "query witness belongs to another input",
        )?;
        // Later audits may explicitly cover more cases, but never replace a different
        // result for a case already verified in an earlier process.
        for (name, old) in existing["queries"]
            .as_object()
            .ok_or("invalid witness queries")?
        {
            if let Some(next) = current["queries"].get(name) {
                require(old == next, "persisted query witness changed")?;
            }
        }
        return Ok(());
    }
    let temporary = path.with_extension("next.json");
    let file = File::create(&temporary)?;
    serde_json::to_writer(&file, &current)?;
    file.sync_all()?;
    std::fs::rename(&temporary, &path)?;
    File::open(fixture.root())?.sync_all()?;
    Ok(())
}

pub(super) async fn traversal(
    store: &Store,
    fixture: &mut Fixture,
    page_size: u32,
    all_cases: bool,
) -> Result<Value> {
    let mut results = Vec::new();
    let mut witnesses = BTreeMap::new();
    for case in cases(fixture)? {
        if !all_cases && !case.full {
            continue;
        }
        eprintln!("metadata_scale traversal_prepare {}", case.name);
        let oracle = Oracle::prepare(&case, fixture)?;
        let result = complete(store, &case, &oracle, page_size).await?;
        witnesses.insert(case.name.into(), json!({"query": case.query, "oracle": oracle.witness(), "observed_ordered_ids_blake3": result["observed_ordered_ids_blake3"]}));
        results.push(result);
    }
    save_witness(fixture, witnesses)?;
    Ok(
        json!({"selection": if all_cases { "all" } else { "representative" }, "queries": results,
        "scope": "Full identity/strict order compared row by row with formula/map oracle. Default fully traverses all business IDs, small subtrees for both title/time directions and seeds 0/u64::MAX, sparse author, true author+All/None tags, deep-chain boundary and cycle. Large low-selectivity sorts get first/continuation sampling; --full-traversal opts into their repeated candidate cost."}),
    )
}

async fn reject_changed_cursors(store: &Store, fixture: &mut Fixture) -> Result<Value> {
    let original = case(
        fixture,
        "cursor",
        Scope::All,
        Selection::Work,
        vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        false,
    )?;
    let first = store.item_query(&space(), &original.query, "", 1).await?;
    Oracle::prepare(&original, fixture)?.validate(&first, 0, 1)?;
    require(first.has_more, "fixture too small for cursor checks")?;
    let mut changed = Vec::new();
    let mut q = original.query.clone();
    q.scope = ItemQueryScope::Reachable {
        root: fixture.id(SMALL)?,
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: false,
    };
    changed.push(("scope", q));
    let mut q = original.query.clone();
    let ItemPredicate::And { predicates } = &mut q.predicate else {
        unreachable!()
    };
    predicates.push(
        ItemFilter {
            types: vec!["fixture:media-2".into()],
            properties: vec![],
        }
        .into(),
    );
    changed.push(("filter", q));
    let mut q = original.query.clone();
    let ItemPredicate::And { predicates } = &mut q.predicate else {
        unreachable!()
    };
    predicates.push(relation(fixture, false, &[1], ItemRelationMatch::Any)?.into());
    changed.push(("relations", q));
    let mut q = original.query.clone();
    q.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    }];
    changed.push(("order", q));
    let mut q = original.query.clone();
    q.order = vec![ItemQueryOrder::Time {
        path: vec!["published".into()],
        direction: ItemSortDirection::Asc,
    }];
    changed.push(("time_path", q));
    for (_, query) in &changed {
        require(
            matches!(
                store.item_query(&space(), query, &first.through, 1).await,
                Err(ItemError::InvalidPage)
            ),
            "changed query did not reject old cursor as InvalidPage",
        )?;
    }
    let shuffle = case(
        fixture,
        "seed_cursor",
        Scope::All,
        Selection::Work,
        vec![ItemQueryOrder::Shuffle { seed: 0 }],
        false,
    )?;
    let page = store.item_query(&space(), &shuffle.query, "", 1).await?;
    let mut other_seed = shuffle.query.clone();
    other_seed.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX }];
    require(
        matches!(
            store
                .item_query(&space(), &other_seed, &page.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        ),
        "shuffle seed change accepted old cursor",
    )?;
    let mut time_query = original.query.clone();
    time_query.order = vec![ItemQueryOrder::Time {
        path: vec!["published".into()],
        direction: ItemSortDirection::Asc,
    }];
    let time_page = store.item_query(&space(), &time_query, "", 1).await?;
    time_query.order = vec![ItemQueryOrder::Time {
        path: vec!["rating".into()],
        direction: ItemSortDirection::Asc,
    }];
    require(
        matches!(
            store
                .item_query(&space(), &time_query, &time_page.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        ),
        "time path change accepted old cursor",
    )?;
    let wrong_space = ItemSpaceKey {
        app_id: space().app_id,
        workspace_id: "another-library".into(),
    };
    require(
        matches!(
            store
                .item_query(&wrong_space, &original.query, &first.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        ),
        "another space accepted old cursor",
    )?;
    require(
        matches!(
            store
                .item_query(
                    &space(),
                    &original.query,
                    "{\"fingerprint\":\"old\",\"id\":\"old\",\"position\":\"\"}",
                    1
                )
                .await,
            Err(ItemError::InvalidPage)
        ),
        "legacy cursor accepted",
    )?;
    let mut too_deep = original.query.clone();
    too_deep.scope = ItemQueryScope::Reachable {
        root: fixture.id(0)?,
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::UpTo { hops: 65 },
        include_self: false,
    };
    require(
        store.item_query(&space(), &too_deep, "", 1).await.is_err(),
        "depth 65 accepted",
    )?;
    let mut unindexed = original.query.clone();
    let ItemPredicate::And { predicates } = &mut unindexed.predicate else {
        unreachable!()
    };
    predicates.push(
        ItemFilter {
            types: vec![],
            properties: vec![property(
                &["fixture_seed"],
                ItemPropertyOperator::Eq,
                ItemScalar::String(fixture.manifest.seed.clone()),
            )],
        }
        .into(),
    );
    require(
        matches!(
            store.item_query(&space(), &unindexed, "", 1).await,
            Err(ItemError::PropertyNotIndexed { .. })
        ),
        "disabled value index did not fail with PropertyNotIndexed",
    )?;
    Ok(
        json!({"scope": true, "filter": true, "relations": true, "order": true, "time": true, "seed": true, "space": true, "legacy_cursor": true, "depth_65": true, "disabled_value_index": true}),
    )
}

/// Read production plans, including the shared bounded planner admission probe.
pub(super) async fn plans(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let before = fixture.state(store).await?;
    let mut plans = Vec::new();
    for case in cases(fixture)? {
        let plan = store
            .item_query_explain(&space(), &case.query, "", page_size)
            .await?;
        plans.push(json!({"query": case.name, "filter": case.query, "first_page": plan}));
    }
    let after = fixture.state(store).await?;
    require(before == after, "explain changed Store state")?;
    Ok(
        json!({"state": after, "plans": plans, "query_result_scans": false,
        "scope": "Production EXPLAIN with bounded planner probe; no result-page execution, ANALYZE, benchmark, oracle or continuation inference"}),
    )
}

/// A fresh SQLite pool per measured query resets the Store and pager caches.
/// Opening/validating the schema and closing the pool are outside query time.
/// The OS file cache is shared; this requires no privileged cache eviction.
async fn sample_query<T>(
    store: &Store,
    fixture: &Fixture,
    cold: bool,
    run: impl AsyncFnOnce(&Store) -> Result<T>,
) -> Result<(T, f64)> {
    let reopened = if cold {
        Some(Store::open_existing(&fixture.database_url()).await?)
    } else {
        None
    };
    let sample = reopened.as_ref().unwrap_or(store);
    let started = Instant::now();
    let result = run(sample).await;
    let elapsed = millis(started);
    if let Some(reopened) = reopened {
        reopened.close().await?;
    }
    Ok((result?, elapsed))
}

fn cache_condition(cold: bool) -> &'static str {
    if cold {
        "Fresh Store/SQLite connection for each timed call; OS caches retained"
    } else {
        "Reused Store/SQLite connection and OS caches after an untimed production request"
    }
}

async fn parent_samples(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    // The frozen fixture includes both a parallel edge and a second parent.
    let index = (WORK_START..fixture.manifest.count)
        .find(|n| {
            directory_parents(*n)
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                > 1
        })
        .ok_or("fixture has no multiply-parented work")?;
    let child = fixture.id(index)?;
    let mut expected = directory_parents(index)
        .into_iter()
        .map(|n| fixture.id(n))
        .collect::<Result<Vec<_>>>()?;
    expected.sort();
    expected.dedup();
    let cold = options.phase == "sample-cold";
    let mut samples = Vec::new();
    for n in 0..options.warmup + options.samples {
        let (parents, elapsed) = sample_query(store, fixture, cold, async |sample| {
            Ok(sample
                .item_parent_ids(&space(), &child, Some(DIRECTORY_RELATION), None, 128)
                .await?)
        })
        .await?;
        require(
            parents == expected,
            "reverse adjacency differed from fixture membership",
        )?;
        if n >= options.warmup {
            samples.push(elapsed);
        }
    }
    Ok(
        json!({"queries": [{"query":"multi_parent_reverse", "samples_ms":samples,
        "cache_condition":cache_condition(cold), "parent_count":expected.len(), "child_id":child}]}),
    )
}

/// Measure one declared production query without editing or traversing the library.
pub(super) async fn sample_case(
    store: &Store,
    fixture: &mut Fixture,
    options: &Options,
) -> Result<Value> {
    let state = fixture.state(store).await?;
    let name = options.case.as_deref().ok_or("sample case missing")?;
    if name == "multi_parent_reverse" {
        return parent_samples(store, fixture, options).await;
    }
    let cold = options.phase == "sample-cold";
    // This diagnostic adds no new fixture data or full-suite case. Its broad
    // equality exercises the bounded planning probe with a Title driver.
    let case = if name == "nested_title" {
        case(
            fixture,
            "nested_title",
            Scope::All,
            Selection::Nested,
            vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            false,
        )?
    } else {
        cases(fixture)?
            .into_iter()
            .find(|case| case.name == name)
            .ok_or("unknown sample case")?
    };
    eprintln!("metadata_scale sample {} oracle", case.name);
    let oracle = Oracle::prepare(&case, fixture)?;
    eprintln!("metadata_scale sample {} first_plan", case.name);
    let first_plan = store
        .item_query_explain(&space(), &case.query, "", options.page_size)
        .await?;
    eprintln!("metadata_scale sample {} preflight_page", case.name);
    let first = store
        .item_query(&space(), &case.query, "", options.page_size)
        .await?;
    oracle.validate(&first, 0, options.page_size)?;
    let mut requests = vec![("first", String::new(), 0usize)];
    if first.has_more {
        requests.push(("continuation", first.through.clone(), first.entries.len()));
    }
    let mut results = Vec::new();
    for (position, after, offset) in requests {
        eprintln!("metadata_scale sample {} {position}", case.name);
        let plan = store
            .item_query_explain(&space(), &case.query, &after, options.page_size)
            .await?;
        let mut samples = Vec::new();
        for index in 0..options.warmup + options.samples {
            let (actual, elapsed) = sample_query(store, fixture, cold, async |sample| {
                Ok(sample
                    .item_query(&space(), &case.query, &after, options.page_size)
                    .await?)
            })
            .await?;
            oracle.validate(&actual, offset, options.page_size)?;
            if index >= options.warmup {
                samples.push(elapsed);
            }
        }
        results.push(json!({"query": case.name, "position": position, "samples_ms": samples,
            "warmup": options.warmup, "returned": (oracle.len()-offset).min(options.page_size as usize),
            "has_more": oracle.len() > offset+options.page_size as usize, "filter": case.query,
            "oracle": oracle.report(), "plan": plan,
            "cache_condition": cache_condition(cold)}));
    }
    require(
        fixture.state(store).await? == state,
        "sample changed Store state",
    )?;
    Ok(
        json!({"state": state, "queries": results, "first_page_plan": first_plan,
        "read_only_sample": true, "scope": "One named query first/continuation plus independent oracle, no fixture mutation, no full-suite acceptance"}),
    )
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    let state = fixture.state(store).await?;
    let mut results = Vec::new();
    let mut traversals = Vec::new();
    let mut witnesses = BTreeMap::new();
    let mut seed_first_ids = BTreeMap::new();
    for case in cases(fixture)? {
        eprintln!("metadata_scale probe {}", case.name);
        let oracle = Oracle::prepare(&case, fixture)?;
        let first = store
            .item_query(&space(), &case.query, "", options.page_size)
            .await?;
        oracle.validate(&first, 0, options.page_size)?;
        let mut requests = vec![("first", String::new(), 0usize)];
        if first.has_more {
            requests.push(("continuation", first.through.clone(), first.entries.len()));
        }
        for (position, after, offset) in requests {
            let mut samples = Vec::with_capacity(options.samples);
            for sample in 0..options.warmup + options.samples {
                let before = Instant::now();
                let actual = store
                    .item_query(&space(), &case.query, &after, options.page_size)
                    .await?;
                let elapsed = millis(before);
                oracle.validate(&actual, offset, options.page_size)?;
                if sample >= options.warmup {
                    samples.push(elapsed);
                }
            }
            results.push(json!({"query": case.name, "position": position, "samples_ms": samples,
                "returned": (oracle.len() - offset).min(options.page_size as usize),
                "has_more": oracle.len() > offset + options.page_size as usize,
                "warmup": options.warmup, "filter": case.query, "oracle": oracle.report(),
                "cache_condition": "Warm Store/OS caches after oracle and one untimed production page; not independent startup measurements"}));
        }
        if case.name.starts_with("large_shuffle_") {
            seed_first_ids.insert(case.name, oracle.first_ids(16));
        }
        if case.full || options.full_traversal {
            let result = complete(store, &case, &oracle, options.page_size).await?;
            witnesses.insert(case.name.into(), json!({"query": case.query, "oracle": oracle.witness(), "observed_ordered_ids_blake3": result["observed_ordered_ids_blake3"]}));
            traversals.push(result);
        }
    }
    require(
        seed_first_ids.get("large_shuffle_zero") != seed_first_ids.get("large_shuffle_max"),
        "different full-width shuffle seeds produced the same first IDs",
    )?;
    save_witness(fixture, witnesses)?;
    require(
        fixture.state(store).await? == state,
        "queries modified logical library",
    )?;
    let rejected = reject_changed_cursors(store, fixture).await?;
    let edit = local_edit(store, fixture, false).await?;
    Ok(
        json!({"queries": results, "query_samples_per_position": options.samples, "traversals": traversals,
        "local_update": edit, "cursor_scope_rejected": true, "rejections": rejected,
        "seed_first_ids": seed_first_ids, "expected": fixture.expected(), "state": fixture.state(store).await?,
        "percentiles": "External runner emits p50 only at n>=20 and p95 only at n>=100; default n=3 deliberately makes no percentile claim. Large Shuffle repeats all-candidate work; no latency SLA."}),
    )
}

pub(super) async fn reopen(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let started = Instant::now();
    let state = fixture.state(store).await?;
    let indexed_edits = verify_indexed_edits(store, fixture).await?;
    let saved: Value =
        serde_json::from_reader(File::open(fixture.root().join("query-witness-v2.json"))?)?;
    require(
        saved["format"] == 1
            && saved["input_fingerprint"] == fixture.manifest.input_fingerprint
            && saved["identity_blake3"] == json!(fixture.manifest.identity_blake3),
        "reopen query witness input differs",
    )?;
    let mut checked = 0;
    let mut indices = vec![
        0,
        CHAIN_END,
        SMALL,
        AUTHOR_START + 17,
        TAG_START + 255,
        WORK_START,
        fixture.manifest.count / 2,
        fixture.manifest.count - 1,
    ];
    // Read every time category as exact JSON as well as checking SQL order.
    indices.extend((0..12).map(|kind| WORK_START + (kind + 12 - fixture.salt() % 12) % 12));
    indices.sort_unstable();
    indices.dedup();
    for index in indices {
        let id = fixture.id(index)?;
        let item = store
            .item_get(&space(), &id)
            .await?
            .ok_or("reopened source item missing")?;
        require(
            item.summary.id == id
                && item.summary.title == title(index, fixture.salt())
                && item.summary.types == types(index)
                && item.properties.get("ordinal").and_then(Value::as_u64) == Some(index),
            "reopened identity/title/type/ordinal differs",
        )?;
        if index >= WORK_START {
            require(
                item.properties.get("published")
                    == published(index - WORK_START, fixture.salt()).as_ref(),
                "exact time property changed during persistence",
            )?;
        }
        checked += 1;
    }
    let mut verified = Vec::new();
    for case in cases(fixture)? {
        eprintln!("metadata_scale reopen {}", case.name);
        let oracle = Oracle::prepare(&case, fixture)?;
        if case.full {
            let observed = complete(store, &case, &oracle, page_size).await?;
            let expected = json!({"query": case.query, "oracle": oracle.witness(), "observed_ordered_ids_blake3": observed["observed_ordered_ids_blake3"]});
            require(
                saved["queries"].get(case.name) == Some(&expected),
                "reopen full traversal differs from prior process witness",
            )?;
            verified.push(observed);
        } else {
            let first = store
                .item_query(&space(), &case.query, "", page_size)
                .await?;
            oracle.validate(&first, 0, page_size)?;
            if first.has_more {
                let next = store
                    .item_query(&space(), &case.query, &first.through, page_size)
                    .await?;
                oracle.validate(&next, first.entries.len(), page_size)?;
            }
        }
    }
    let roots = store.item_children(&space(), None, "", page_size).await?;
    require(
        roots.entries.len() == 1 && roots.entries[0].item.id == fixture.id(0)? && !roots.has_more,
        "catalog metadata polluted directory roots",
    )?;
    let issues = store.item_schema_issues(&space(), "", 1).await?;
    require(
        issues.entries.is_empty() && !issues.has_more,
        "fixture schema issues remain",
    )?;
    Ok(
        json!({"state": state, "sampled_items": checked, "reads_ms": millis(started), "traversals": verified,
        "directory_isolation": true, "schema_issues": 0, "indexed_edits": indexed_edits,
        "witness_process_id": saved["recorded_process_id"], "current_process_id": std::process::id(),
        "independent_process": saved["recorded_process_id"].as_u64() != Some(u64::from(std::process::id())),
        "cache_condition": "New Store; phase reopen is intended as a separate binary invocation. OS caches retained. Same-process replica reopen is separately identified."}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn scope_witnesses_reject_empty_depth_and_leaked_bridges() {
        // Only a formula source and ordinal map: no Store, database or production SQL.
        let directory = tempfile::tempdir().unwrap();
        let options = Options {
            phase: "seed".into(),
            root: directory.path().join("source"),
            count: 1000,
            seed: "metadata-graph-v2".into(),
            batch: 512,
            samples: 1,
            warmup: 0,
            page_size: 2,
            rebuild: false,
            from_genesis: false,
            sync_target: None,
            apply_timing: false,
            full_traversal: false,
            case: None,
            target_edges: None,
            max_batches: None,
            resume_from: None,
            seed_report: None,
            build_report: None,
            transfer_report: None,
            transfer_report_sha256: None,
            baseline_report: None,
        };
        let mut fixture = Fixture::open(&options).unwrap();
        let mut map = File::create(options.root.join("identities.bin")).unwrap();
        for index in 0..options.count {
            write!(map, "{}", uuid::Uuid::from_u128(u128::from(index + 1))).unwrap();
        }
        drop(map);
        fixture.manifest.items_through = options.count;
        fixture.manifest.scope_items.insert(
            DELETED_BRIDGE.into(),
            uuid::Uuid::from_u128(10_000).to_string(),
        );
        for case in cases(&mut fixture).unwrap() {
            let expected = match case.name {
                "finite_depth_one_hit" | "finite_depth_two_hit" => Some(Some(WORK_START + 1)),
                "depth_zero_include_root" => Some(Some(0)),
                "cycle_include_root" => Some(Some(48)),
                "finite_depth_one_miss"
                | "depth_zero_exclude_root"
                | "cycle_exclude_root"
                | "other_relation_bridge_excluded"
                | "deleted_node_bridge_excluded"
                | "deleted_edge_bridge_excluded"
                | "deleted_root_empty" => Some(None),
                _ => None,
            };
            let Some(expected) = expected else {
                continue;
            };
            let oracle = Oracle::prepare(&case, &fixture).unwrap();
            let ids: Vec<_> = expected
                .into_iter()
                .map(|i| uuid::Uuid::from_u128(u128::from(i + 1)).to_string())
                .collect();
            assert_eq!(
                oracle.first_ids(128),
                ids,
                "{} source expectation",
                case.name
            );
            let empty = ItemList {
                entries: vec![],
                through: String::new(),
                has_more: false,
            };
            if expected.is_some() {
                assert!(
                    oracle.validate(&empty, 0, 2).is_err(),
                    "{} must reject all-empty depth/root bugs",
                    case.name
                );
            } else {
                let ordinal = WORK_START + 1;
                let leaked = ItemList {
                    entries: vec![ItemEntry {
                        item: ItemSummary {
                            id: uuid::Uuid::from_u128(u128::from(ordinal + 1)).to_string(),
                            kind: ItemContentKind::Metadata,
                            types: types(ordinal),
                            title: title(ordinal, fixture.salt()),
                            file: None,
                            alive: true,
                        },
                        edge: None,
                    }],
                    through: "injected".into(),
                    has_more: false,
                };
                assert!(
                    oracle.validate(&leaked, 0, 2).is_err(),
                    "{} must reject relation/liveness/root leaks",
                    case.name
                );
            }
        }
        fixture.close().unwrap();
    }
}
