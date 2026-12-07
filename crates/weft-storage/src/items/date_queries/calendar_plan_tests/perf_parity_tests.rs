//! Boundary and parity tests for forward calendar extent (16,384/16,385), reverse step drivers, and scalar group seeks.
use super::*;

async fn sync_peer_into(source: &Store, target: &Store, key: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(key, epoch.as_deref(), after, 128)
            .await
            .unwrap();
        for batch in &page.entries {
            target
                .item_receive_manifest(key, &batch.manifest)
                .await
                .unwrap();
            for part in &batch.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(key, &batch.manifest.batch_id, &part.doc_id, offset)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(
                        target
                            .item_receive_fragment(key, &chunk)
                            .await
                            .unwrap()
                            .durable
                    );
                }
            }
            let imported = target
                .item_receive_manifest(key, &batch.manifest)
                .await
                .unwrap();
            assert!(imported.receipts[0].durable);
        }
        after = page.through;
        epoch = Some(page.state.epoch);
        if !page.has_more {
            break;
        }
    }
    target.item_recover(key, 128).await.unwrap();
}

/// Build a supplied-units SELECT containing all live non-excluded `calendar-work`
/// items plus synthetic distinct unit rows so the total count equals `total`.
fn supplied_calendar_units(
    input: &QuerySource,
    key: &ItemSpaceKey,
    real_count: u64,
    total: u64,
) -> SelectStatement {
    assert!(total >= real_count);
    let pad = total - real_count;
    let real = Query::select()
        .expr_as(col("i", "item_id"), Alias::new("unit_id"))
        .expr_as(col("i", "local_id"), Alias::new("unit_key"))
        .from(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(key, "i"))
        .and_where(col("i", "alive").eq(true))
        .and_where(col("i", "title").ne("excluded"))
        .cond_where(
            graph_queries::date_item_predicate(
                input,
                &ItemFilter {
                    types: vec!["calendar-work".into()],
                    properties: vec![],
                }
                .into(),
                key,
                "i",
            )
            .unwrap(),
        )
        .to_owned();
    if pad == 0 {
        return real;
    }
    let digits = |alias: &str| {
        use sea_orm::sea_query::IntoIden;
        sea_orm::sea_query::TableRef::ValuesList(
            (0_i64..8)
                .map(|n| sea_orm::sea_query::ValueTuple::One(n.into()))
                .collect(),
            Alias::new(alias).into_iden(),
        )
    };
    let n_expr = col("d0", "column1")
        .add(col("d1", "column1").mul(Expr::Constant(8_i64.into())))
        .add(col("d2", "column1").mul(Expr::Constant(64_i64.into())))
        .add(col("d3", "column1").mul(Expr::Constant(512_i64.into())))
        .add(col("d4", "column1").mul(Expr::Constant(4096_i64.into())));
    let unit_id_expr = if input.backend() == DbBackend::Sqlite {
        Func::cust(Alias::new("printf"))
            .args([Expr::Constant("00000000%08x".into()), n_expr.clone()])
            .cast_as("BLOB")
    } else {
        Func::cust(Alias::new("convert_to"))
            .args([
                Func::cust(Alias::new("lpad"))
                    .args([
                        Func::cust(Alias::new("to_hex")).arg(n_expr.clone()).into(),
                        Expr::Constant(16_i32.into()),
                        Expr::Constant("0".into()),
                    ])
                    .into(),
                Expr::Constant("UTF8".into()),
            ])
            .into()
    };
    let synthetic = Query::select()
        .expr_as(unit_id_expr, Alias::new("unit_id"))
        .expr_as(
            n_expr.add(Expr::Constant(1_000_000_i64.into())),
            Alias::new("unit_key"),
        )
        .from(digits("d0"))
        .cross_join(digits("d1"))
        .cross_join(digits("d2"))
        .cross_join(digits("d3"))
        .cross_join(digits("d4"))
        .limit(pad)
        .to_owned();
    let padded = Query::select()
        .columns(["unit_id", "unit_key"])
        .from_subquery(synthetic, Alias::new("pad_units"))
        .to_owned();
    let mut combined = real;
    combined.union(sea_orm::sea_query::UnionType::All, padded);
    combined
}

async fn verify_calendar_forward_unit_limit_boundary(url: &str) {
    let (store, key) = related_fixture_at(url).await;
    let state = store.item_state(&key).await.unwrap();
    let stamp = ItemReadVersion::from(&state);
    let selection = related_query();
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, &key).await.unwrap();
    let is_sqlite = tx.get_database_backend() == DbBackend::Sqlite;

    let real_only = supplied_calendar_units(&input, &key, 7, 7);
    let real_rows = tx.query_all(&real_only).await.unwrap();
    assert_eq!(real_rows.len(), 7);

    let mut results_by_total = std::collections::BTreeMap::new();
    for total in [16_384_u64, 16_385_u64] {
        let mut plan = selection::Selection::new(&input, &key, &selection).unwrap();
        plan.use_units(supplied_calendar_units(&input, &key, 7, total), None)
            .unwrap();
        plan.admit(&tx).await.unwrap();

        let probe = sql::has_more_units(&plan, 16_384);
        let more_rows = tx.query_all(&probe).await.unwrap();
        assert_eq!(
            more_rows.is_empty(),
            total == 16_384,
            "has_more_units(16_384) boundary check for total={total}"
        );

        // Verify direct extent SQL parity between forward sql::extent and seek::extent.
        if is_sqlite {
            let forward_ext = extent_signature(&tx, sql::extent(&plan)).await;
            let seek_ext = extent_signature(&tx, seek::extent(&plan).unwrap().unwrap()).await;
            assert_eq!(forward_ext, seek_ext, "extent parity at total={total}");
        }

        let mut total_outcomes = Vec::new();
        for (granularity, parent) in [
            (DateGranularity::Year, None),
            (
                DateGranularity::Month,
                Some(DateGroupKey::Year { year: 2024 }),
            ),
        ] {
            for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
                let mut after = String::new();
                let mut keys = Vec::new();
                let mut all_plans = Vec::new();
                loop {
                    let mut reads = Reads {
                        tx: &tx,
                        plans: is_sqlite.then(Vec::new),
                    };
                    let page = groups::page(
                        &mut reads,
                        &key,
                        &plan,
                        &DateGroupRequest {
                            selection: selection.clone(),
                            granularity,
                            parent,
                            direction,
                            after: after.clone(),
                            limit: 1,
                        },
                        stamp.clone(),
                    )
                    .await
                    .unwrap();
                    if let Some(p) = reads.plans {
                        all_plans.extend(p);
                    }
                    keys.extend(page.entries);
                    if !page.has_more {
                        break;
                    }
                    assert_ne!(after, page.through);
                    after = page.through;
                }
                if is_sqlite {
                    if total == 16_384 {
                        assert!(
                            all_plans
                                .iter()
                                .any(|s| s.contains("MATERIALIZE date_selected")),
                            "16,384 units must use forward materialized path: {all_plans:#?}"
                        );
                        assert!(
                            !all_plans.iter().any(|s| s.contains("date_seek_paths")),
                            "16,384 units must not use seek path: {all_plans:#?}"
                        );
                    } else {
                        assert!(
                            all_plans.iter().any(|s| s.contains("date_seek_paths")),
                            "16,385 units must switch to seek path: {all_plans:#?}"
                        );
                        assert!(
                            !all_plans
                                .iter()
                                .any(|s| s.contains("MATERIALIZE date_selected")),
                            "16,385 units must not use forward materialized path: {all_plans:#?}"
                        );
                    }
                }
                total_outcomes.push((granularity, parent, direction, keys));
            }
        }
        results_by_total.insert(total, total_outcomes);
    }

    let at_limit = &results_by_total[&16_384];
    let over_limit = &results_by_total[&16_385];
    assert_eq!(
        at_limit, over_limit,
        "16,384 forward path and 16,385 seek path must yield identical calendar groups"
    );
    assert_eq!(
        at_limit[0].3,
        vec![
            DateGroupKey::Year { year: 2023 },
            DateGroupKey::Year { year: 2024 },
            DateGroupKey::Year { year: 2025 },
            DateGroupKey::Year { year: 2026 },
            DateGroupKey::Year { year: 2027 },
            DateGroupKey::Unknown,
        ]
    );
    assert_eq!(
        at_limit[1].3,
        vec![
            DateGroupKey::Year { year: 2027 },
            DateGroupKey::Year { year: 2026 },
            DateGroupKey::Year { year: 2025 },
            DateGroupKey::Year { year: 2024 },
            DateGroupKey::Year { year: 2023 },
            DateGroupKey::Unknown,
        ]
    );
    assert_eq!(
        at_limit[2].3,
        vec![
            DateGroupKey::Month {
                year: 2024,
                month: 2
            },
            DateGroupKey::Month {
                year: 2024,
                month: 4
            },
        ]
    );
    assert_eq!(
        at_limit[3].3,
        vec![
            DateGroupKey::Month {
                year: 2024,
                month: 4
            },
            DateGroupKey::Month {
                year: 2024,
                month: 2
            },
        ]
    );

    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn calendar_forward_unit_limit_switches_at_16384_and_16385_with_full_parity() {
    verify_calendar_forward_unit_limit_boundary("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_calendar_forward_unit_limit_switches_at_16384_and_16385_with_full_parity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    verify_calendar_forward_unit_limit_boundary(&url).await;
}

fn wrap_or_oracle(predicate: &ItemPredicate) -> ItemPredicate {
    ItemPredicate::Or {
        predicates: vec![
            predicate.clone(),
            ItemFilter {
                types: vec!["__oracle_never_matches__".into()],
                properties: vec![],
            }
            .into(),
        ],
    }
}

fn oracle_group_request(req: &ItemGroupRequest) -> ItemGroupRequest {
    let mut out = req.clone();
    if let ItemGroupSelector::Property {
        source: DateSourceSelector::Related { steps, .. },
        ..
    } = &mut out.selector
        && let Some(last) = steps.last_mut()
    {
        last.target_predicate = wrap_or_oracle(&last.target_predicate);
    }
    out
}

fn oracle_assertion_request(req: &ItemAssertionRequest) -> ItemAssertionRequest {
    let mut out = req.clone();
    if let Some(last) = out.selection.steps.last_mut() {
        last.target_predicate = wrap_or_oracle(&last.target_predicate);
    }
    out
}

async fn collect_all_groups_paged(
    store: &Store,
    key: &ItemSpaceKey,
    req: &ItemGroupRequest,
    page_limit: u32,
) -> Vec<ItemGroupKey> {
    let mut current = req.clone();
    current.after.clear();
    current.limit = page_limit;
    let mut out = Vec::new();
    loop {
        let page = store.item_selection_groups(key, &current).await.unwrap();
        out.extend(page.entries);
        if !page.has_more {
            break;
        }
        assert_ne!(current.after, page.through);
        current.after = page.through;
    }
    out
}

async fn collect_all_assertion_ids(
    store: &Store,
    key: &ItemSpaceKey,
    req: &ItemAssertionRequest,
) -> Vec<String> {
    let mut current = req.clone();
    current.after.clear();
    let mut out = Vec::new();
    loop {
        let page = store
            .item_selection_assertions(key, &current)
            .await
            .unwrap();
        out.extend(page.entries.into_iter().map(|entry| entry.item.id));
        if !page.has_more {
            break;
        }
        assert_ne!(current.after, page.through);
        current.after = page.through;
    }
    out.sort();
    out
}

async fn assert_group_parity(
    store: &Store,
    key: &ItemSpaceKey,
    req: &ItemGroupRequest,
) -> Vec<ItemGroupKey> {
    let oracle_req = oracle_group_request(req);
    let mut asc_actual = Vec::new();
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        let mut opt = req.clone();
        opt.direction = direction;
        let mut orc = oracle_req.clone();
        orc.direction = direction;
        let actual = collect_all_groups_paged(store, key, &opt, 1).await;
        let expected = collect_all_groups_paged(store, key, &orc, 1).await;
        assert_eq!(actual, expected, "group parity failed for {direction:?}");
        if direction == ItemSortDirection::Asc {
            asc_actual = actual;
        }
    }
    asc_actual
}

async fn verify_reverse_step_and_scalar_group_parity(url: &str) {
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
    let prop_schema = |temp: &str,
                       name: &str,
                       value_type: ItemSchemaValueType,
                       cardinality: ItemSchemaCardinality| {
        create(
            temp,
            &[PROPERTY_SCHEMA_TYPE],
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: name.into(),
                value_index: true,
                value_type,
                cardinality,
                ref_types: vec![],
            }}),
        )
    };

    let (store, key) = fixture_at(url).await;
    let is_sqlite = store.connection().get_database_backend() == DbBackend::Sqlite;
    let long_prefix = "p".repeat(64);
    let long_1 = format!("{long_prefix}1");
    let long_2 = format!("{long_prefix}2");

    let mut seed = vec![
        prop_schema(
            "provider-idx",
            "provider",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
        ),
        prop_schema(
            "parent-dir-idx",
            "parent_dir",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
        ),
        prop_schema(
            "nullable-key-idx",
            "nullable_key",
            ItemSchemaValueType::Any,
            ItemSchemaCardinality::One,
        ),
        prop_schema(
            "group-val-idx",
            "group_val",
            ItemSchemaValueType::Any,
            ItemSchemaCardinality::One,
        ),
        prop_schema(
            "tags-idx",
            "tags",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::Many,
        ),
        prop_schema(
            "rating-idx",
            "rating",
            ItemSchemaValueType::Integer,
            ItemSchemaCardinality::One,
        ),
    ];

    for (name, prov, props) in [
        (
            "base-0",
            "local",
            json!({"parent_dir": "a/b/c", "group_val": "c", "rating": -5}),
        ),
        (
            "base-1",
            "local",
            json!({"parent_dir": "a/b/d", "group_val": "d", "rating": 7}),
        ),
        (
            "base-other",
            "other",
            json!({"parent_dir": "a/b/other", "group_val": "other", "rating": 3}),
        ),
        (
            "null-0",
            "local",
            json!({"parent_dir": "n/1", "nullable_key": null, "group_val": null, "rating": 100}),
        ),
        ("null-absent", "local", json!({"parent_dir": "n/2"})),
        (
            "null-empty",
            "local",
            json!({"parent_dir": "n/3", "nullable_key": [], "group_val": []}),
        ),
        (
            "null-bool",
            "local",
            json!({"parent_dir": "n/4", "nullable_key": "present", "group_val": false}),
        ),
        (
            "multi-0",
            "local",
            json!({
                "parent_dir": "m/1",
                "group_val": [null, false, true, -7, 42, 1.5, "alpha", long_1, long_2],
                "tags": ["a/a", "a/z"]
            }),
        ),
        (
            "multi-1",
            "local",
            json!({
                "parent_dir": "m/2",
                "group_val": ["beta", "alpha"],
                "tags": ["a/b/x"]
            }),
        ),
        (
            "any-range",
            "local",
            json!({
                "parent_dir": "z/any",
                "group_val": ["a/a", "a/z"]
            }),
        ),
    ] {
        let work = format!("w-{name}");
        let loc = format!("loc-{name}");
        seed.extend([
            create(&work, &["work"], json!({"provider": prov})),
            create(&loc, &["location"], props),
            rel_link(&work, "located", &loc),
        ]);
    }
    let made = store
        .item_mutate(&key, "parity-seed", None, &seed)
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
        generation: "parity-043a983".into(),
    };
    let step_with = |target_predicate: ItemPredicate| DateRelationStep {
        relation: "located".into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate,
    };
    let dir_range_pred = |lo: &str, hi: &str| -> ItemPredicate {
        ItemFilter {
            types: vec!["location".into()],
            properties: vec![
                ItemPropertyFilter {
                    path: vec!["parent_dir".into()],
                    operator: ItemPropertyOperator::Gte,
                    value: ItemScalar::String(lo.into()),
                },
                ItemPropertyFilter {
                    path: vec!["parent_dir".into()],
                    operator: ItemPropertyOperator::Lt,
                    value: ItemScalar::String(hi.into()),
                },
            ],
        }
        .into()
    };
    let group_req_for =
        |scope: ItemSelectionScope, pred: ItemPredicate, path: &str| ItemGroupRequest {
            scope,
            selector: ItemGroupSelector::Property {
                source: DateSourceSelector::Related {
                    steps: vec![step_with(pred)],
                    owner: DateSourceOwner::Target,
                },
                path: vec![path.into()],
            },
            direction: ItemSortDirection::Asc,
            after: String::new(),
            limit: 16,
        };
    let assertion_req_for =
        |scope: ItemSelectionScope, pred: ItemPredicate, expected: ItemReadVersion| {
            ItemAssertionRequest {
                selection: ItemAssertionSelection {
                    scope,
                    steps: vec![step_with(pred)],
                    groups: vec![],
                    dates: None,
                    expected,
                },
                order: vec![],
                identity: None,
                after: String::new(),
                limit: 16,
            }
        };

    // --- 1. Explicit JSON Null under TargetDriver::Eq(Null) and scalar group index seek ---
    let eq_null_pred: ItemPredicate = ItemFilter {
        types: vec!["location".into()],
        properties: vec![ItemPropertyFilter {
            path: vec!["nullable_key".into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::Null,
        }],
    }
    .into();
    let eq_null_assertions = assertion_req_for(
        local_scope.clone(),
        eq_null_pred.clone(),
        ItemReadVersion::from(&made.state),
    );
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Assertions {
                    request: eq_null_assertions.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
            "Eq(Null) should reverse-drive via weft_item_eav_int PK: {eqp:#?}"
        );
    }
    let eq_null_ids = collect_all_assertion_ids(&store, &key, &eq_null_assertions).await;
    assert_eq!(eq_null_ids, vec![made.created_items["loc-null-0"].clone()]);
    assert_eq!(
        eq_null_ids,
        collect_all_assertion_ids(&store, &key, &oracle_assertion_request(&eq_null_assertions))
            .await
    );

    // Grouping by `group_val` under `nullable_key == null`:
    let eq_null_groups = group_req_for(local_scope.clone(), eq_null_pred.clone(), "group_val");
    assert_eq!(
        assert_group_parity(&store, &key, &eq_null_groups).await,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            ItemGroupKey::Missing,
        ]
    );
    // Scoped to ONLY `w-null-0` (using Title so reverse driver still activates):
    // explicit JSON `null` must emit Scalar(Null) and MUST NOT emit Missing.
    let mut only_null_scope = local_scope.clone();
    only_null_scope.unit_predicate = ItemPredicate::Title {
        value: "w-null-0".into(),
        prefix: false,
    };
    let only_null_groups = group_req_for(only_null_scope, eq_null_pred, "group_val");
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: only_null_groups.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY"))
                && !eqp.iter().any(|s| s.contains("MATERIALIZE gp")),
            "{eqp:#?}"
        );
    }
    assert_eq!(
        assert_group_parity(&store, &key, &only_null_groups).await,
        vec![ItemGroupKey::Scalar {
            value: ItemScalar::Null
        }]
    );

    // Range `parent_dir` in ["n/", "n0") groups `group_val` containing explicit Null, Bool(false),
    // absent, and empty array `[]` (both absent and `[]` produce Missing).
    let n_range_groups =
        group_req_for(local_scope.clone(), dir_range_pred("n/", "n0"), "group_val");
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: n_range_groups.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY"))
                && eqp.iter().any(|s| s.contains("weft_item_eav_int_owner"))
                && !eqp.iter().any(|s| s.contains("MATERIALIZE gp")),
            "{eqp:#?}"
        );
    }
    assert_eq!(
        assert_group_parity(&store, &key, &n_range_groups).await,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::Bool(false)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            ItemGroupKey::Missing,
        ]
    );

    // --- 2. Multi-value heterogeneous array + prefix-colliding >64B strings + live mutation diffs ---
    let m_range_groups =
        group_req_for(local_scope.clone(), dir_range_pred("m/", "m0"), "group_val");
    let m_groups = assert_group_parity(&store, &key, &m_range_groups).await;
    assert_eq!(
        m_groups,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::Bool(false)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Bool(true)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Float(1.5)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Integer(-7)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Integer(42)
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Null
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("alpha".into())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("beta".into())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String(long_1.clone())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String(long_2.clone())
            },
            ItemGroupKey::Missing,
        ]
    );

    // Live array/list diffs on `loc-multi-0`: shrink/edit -> empty `[]` -> explicit `null`.
    let loc_multi_0 = made.created_items["loc-multi-0"].clone();
    let mut only_multi_0_scope = local_scope.clone();
    only_multi_0_scope.unit_predicate = ItemPredicate::Title {
        value: "w-multi-0".into(),
        prefix: false,
    };
    let only_multi_0_groups =
        group_req_for(only_multi_0_scope, dir_range_pred("m/", "m0"), "group_val");
    for (cmd, next_val, expected_keys) in [
        (
            "diff-edit",
            json!([false, 99, long_2]),
            vec![
                ItemGroupKey::Scalar {
                    value: ItemScalar::Bool(false),
                },
                ItemGroupKey::Scalar {
                    value: ItemScalar::Integer(99),
                },
                ItemGroupKey::Scalar {
                    value: ItemScalar::String(long_2.clone()),
                },
            ],
        ),
        ("diff-empty", json!([]), vec![ItemGroupKey::Missing]),
        (
            "diff-null",
            json!(null),
            vec![ItemGroupKey::Scalar {
                value: ItemScalar::Null,
            }],
        ),
    ] {
        store
            .item_mutate(
                &key,
                cmd,
                None,
                &[ItemMutation::SetProperty {
                    item: ItemRef::Id(loc_multi_0.clone()),
                    key: "group_val".into(),
                    value: Some(next_val),
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            assert_group_parity(&store, &key, &only_multi_0_groups).await,
            expected_keys,
            "{cmd}"
        );
    }

    // ValueType::Any + Cardinality::One must NOT collapse range bounds onto one EAV row.
    let any_range_pred: ItemPredicate = ItemFilter {
        types: vec!["location".into()],
        properties: vec![
            ItemPropertyFilter {
                path: vec!["group_val".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::String("a/b/".into()),
            },
            ItemPropertyFilter {
                path: vec!["group_val".into()],
                operator: ItemPropertyOperator::Lt,
                value: ItemScalar::String("a/b0".into()),
            },
        ],
    }
    .into();
    let any_range_groups = group_req_for(local_scope.clone(), any_range_pred.clone(), "group_val");
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: any_range_groups.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            !eqp.iter().any(|s| s.contains("SEARCH dt ")),
            "Any property must not collapse range bounds: {eqp:#?}"
        );
    }
    let any_groups = assert_group_parity(&store, &key, &any_range_groups).await;
    assert!(any_groups.contains(&ItemGroupKey::Scalar {
        value: ItemScalar::String("a/a".into())
    }));
    let state_now = store.item_state(&key).await.unwrap();
    let any_assertions = assertion_req_for(
        local_scope.clone(),
        any_range_pred,
        ItemReadVersion::from(&state_now),
    );
    let any_ids = collect_all_assertion_ids(&store, &key, &any_assertions).await;
    assert_eq!(any_ids, vec![made.created_items["loc-any-range"].clone()]);
    assert_eq!(
        any_ids,
        collect_all_assertion_ids(&store, &key, &oracle_assertion_request(&any_assertions)).await
    );

    // Clean single-scalar Integer range (`rating >= -10 AND rating <= 10`) reverse-drives via eav_int
    // AND TargetDriver::Eq on multi-value `tags == "a/a"` returns all values on the matched target.
    let rating_range_pred: ItemPredicate = ItemFilter {
        types: vec!["location".into()],
        properties: vec![
            ItemPropertyFilter {
                path: vec!["rating".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(-10),
            },
            ItemPropertyFilter {
                path: vec!["rating".into()],
                operator: ItemPropertyOperator::Lte,
                value: ItemScalar::Integer(10),
            },
        ],
    }
    .into();
    let rating_groups_req = group_req_for(local_scope.clone(), rating_range_pred, "rating");
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: rating_groups_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
            "clean Integer range must use reverse step driver: {eqp:#?}"
        );
    }
    assert_eq!(
        assert_group_parity(&store, &key, &rating_groups_req).await,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::Integer(-5),
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::Integer(7),
            },
            ItemGroupKey::Missing,
        ]
    );
    let eq_many_pred: ItemPredicate = ItemFilter {
        types: vec!["location".into()],
        properties: vec![ItemPropertyFilter {
            path: vec!["tags".into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String("a/a".into()),
        }],
    }
    .into();
    let eq_many_groups_req = group_req_for(local_scope.clone(), eq_many_pred, "tags");
    assert_eq!(
        assert_group_parity(&store, &key, &eq_many_groups_req).await,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/a".into()),
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/z".into()),
            },
            ItemGroupKey::Missing,
        ]
    );

    // --- 3. Active SchemaIssue (`ValueType`) disables single-scalar range collapse until repaired ---
    let ab_range_pred = dir_range_pred("a/b/", "a/b0");
    let ab_groups_req = group_req_for(local_scope.clone(), ab_range_pred.clone(), "parent_dir");
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: ab_groups_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
            "clean parent_dir must use reverse step driver before issue: {eqp:#?}"
        );
    }

    // Replicate an out-of-schema array `parent_dir: ["a/a", "a/z"]` from an independent peer
    // so `weft_item_schema_issue` records an active ValueType issue on `parent_dir`.
    let peer = Store::open("sqlite::memory:").await.unwrap();
    let peer_made = peer
        .item_mutate(
            &key,
            "peer-value-type-issue",
            None,
            &[
                create("w-issue", &["work"], json!({"provider": "local"})),
                create(
                    "loc-issue",
                    &["location"],
                    json!({"parent_dir": ["a/a", "a/z"], "group_val": "from-issue"}),
                ),
                rel_link("w-issue", "located", "loc-issue"),
            ],
        )
        .await
        .unwrap();
    sync_peer_into(&peer, &store, &key).await;
    peer.close().await.unwrap();

    let active_issues = store
        .item_schema_issues(&key, "", 32)
        .await
        .unwrap()
        .entries;
    assert!(
        active_issues.iter().any(|iss| {
            iss.subject == ItemGraphRef::Item(peer_made.created_items["loc-issue"].clone())
                && iss.code == ItemSchemaIssueCode::ValueType
        }),
        "expected active ValueType schema issue: {active_issues:#?}"
    );
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: ab_groups_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            !eqp.iter().any(|s| s.contains("SEARCH dt ")),
            "active ValueType SchemaIssue must disable single-scalar range collapse: {eqp:#?}"
        );
    }
    let issue_groups = assert_group_parity(&store, &key, &ab_groups_req).await;
    assert!(
        issue_groups.contains(&ItemGroupKey::Scalar {
            value: ItemScalar::String("a/a".into())
        }) && issue_groups.contains(&ItemGroupKey::Scalar {
            value: ItemScalar::String("a/z".into())
        }),
        "multi-value violating item must still match range when SchemaIssue is active: {issue_groups:?}"
    );
    let state_issue = store.item_state(&key).await.unwrap();
    let ab_assertions_req = assertion_req_for(
        local_scope.clone(),
        ab_range_pred.clone(),
        ItemReadVersion::from(&state_issue),
    );
    let issue_assertion_ids = collect_all_assertion_ids(&store, &key, &ab_assertions_req).await;
    assert!(issue_assertion_ids.contains(&peer_made.created_items["loc-issue"]));
    assert_eq!(
        issue_assertion_ids,
        collect_all_assertion_ids(&store, &key, &oracle_assertion_request(&ab_assertions_req))
            .await
    );

    // Repair the violating item so the SchemaIssue clears; reverse step driver must re-engage.
    store
        .item_mutate(
            &key,
            "repair-issue",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(peer_made.created_items["loc-issue"].clone()),
                key: "parent_dir".into(),
                value: Some(json!("a/b/repaired")),
            }],
        )
        .await
        .unwrap();
    assert!(
        store
            .item_schema_issues(&key, "", 32)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: ab_groups_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            eqp.iter()
                .any(|s| s.contains("SEARCH dt USING PRIMARY KEY")),
            "repairing active SchemaIssue must re-enable reverse step driver: {eqp:#?}"
        );
    }
    assert_eq!(
        assert_group_parity(&store, &key, &ab_groups_req).await,
        vec![
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/b/c".into())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/b/d".into())
            },
            ItemGroupKey::Scalar {
                value: ItemScalar::String("a/b/repaired".into())
            },
            ItemGroupKey::Missing,
        ]
    );

    // --- 4. Active `DuplicateDefinition` SchemaIssue also disables range collapse ---
    let peer2 = Store::open("sqlite::memory:").await.unwrap();
    let peer2_made = peer2
        .item_mutate(
            &key,
            "peer-duplicate-def",
            None,
            &[
                prop_schema(
                    "dup-parent-dir",
                    "parent_dir",
                    ItemSchemaValueType::Any,
                    ItemSchemaCardinality::One,
                ),
                create("w-dup", &["work"], json!({"provider": "local"})),
                create(
                    "loc-dup",
                    &["location"],
                    json!({"parent_dir": ["a/a", "a/z"]}),
                ),
                rel_link("w-dup", "located", "loc-dup"),
            ],
        )
        .await
        .unwrap();
    sync_peer_into(&peer2, &store, &key).await;
    peer2.close().await.unwrap();

    let dup_issues = store
        .item_schema_issues(&key, "", 32)
        .await
        .unwrap()
        .entries;
    assert!(
        dup_issues
            .iter()
            .any(|iss| iss.code == ItemSchemaIssueCode::DuplicateDefinition),
        "expected DuplicateDefinition issue: {dup_issues:#?}"
    );
    if is_sqlite {
        let eqp = store
            .item_selection_explain(
                &key,
                &ItemSelectionExplainRequest::Groups {
                    request: ab_groups_req.clone(),
                },
            )
            .await
            .unwrap();
        assert!(
            !eqp.iter().any(|s| s.contains("SEARCH dt ")),
            "DuplicateDefinition must disable single-scalar range collapse: {eqp:#?}"
        );
    }
    let dup_groups = assert_group_parity(&store, &key, &ab_groups_req).await;
    assert!(dup_groups.contains(&ItemGroupKey::Scalar {
        value: ItemScalar::String("a/a".into())
    }));
    let state_dup = store.item_state(&key).await.unwrap();
    let dup_assertions_req = assertion_req_for(
        local_scope,
        ab_range_pred,
        ItemReadVersion::from(&state_dup),
    );
    let dup_ids = collect_all_assertion_ids(&store, &key, &dup_assertions_req).await;
    assert!(dup_ids.contains(&peer2_made.created_items["loc-dup"]));
    assert_eq!(
        dup_ids,
        collect_all_assertion_ids(&store, &key, &oracle_assertion_request(&dup_assertions_req))
            .await
    );

    store.close().await.unwrap();
}

#[tokio::test]
async fn reverse_step_driver_and_scalar_group_parity_sqlite() {
    verify_reverse_step_and_scalar_group_parity("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_reverse_step_driver_and_scalar_group_parity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    verify_reverse_step_and_scalar_group_parity(&url).await;
}
