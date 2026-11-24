//! Prevent global unit enumeration from returning ahead of exact candidates.
use super::*;

const ID: &str = "00000000-0000-4000-8000-000000000001";

pub(super) fn request() -> ItemSourceChildrenRequest {
    ItemSourceChildrenRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Query {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![],
                    }
                    .into(),
                    order: vec![],
                },
            },
            groups: vec![],
            unit_predicate: ItemPredicate::Ids {
                ids: vec![ID.into()],
            },
            generation: "source-plan".into(),
        },
        source_steps: vec![validate::step("source")],
        namespace_relation: "namespace".into(),
        path_relation: "owned-path".into(),
        file_relation: "bytes".into(),
        path: vec!["relative_path".into()],
        position: Some(ItemSourcePathPosition {
            namespace_id: ID.into(),
            components: vec![],
        }),
        identity: None,
        after: String::new(),
        limit: 128,
        expected: ItemReadVersion {
            epoch: ID.into(),
            change_head: 1,
        },
    }
}

fn statement(request: &ItemSourceChildrenRequest, backend: DbBackend) -> SelectStatement {
    let key = ItemSpaceKey {
        app_id: "source-plan".into(),
        workspace_id: "candidates".into(),
    };
    let input = QuerySource::current_for_backend(backend);
    let request = validate::request(request).unwrap();
    let plan = selection::plan(&input, &key, &request).unwrap();
    let cursor = cursor::Cursor::new("", "plan-test".into(), request.expected.clone()).unwrap();
    sql::select(&input, &key, &plan, &request, &cursor, Some(1), backend).unwrap()
}

fn sql(request: &ItemSourceChildrenRequest, backend: DbBackend) -> String {
    let query = statement(request, backend);
    graph_queries::require_bindings(backend, &query).unwrap();
    match backend {
        DbBackend::Sqlite => query.to_string(SqliteQueryBuilder),
        DbBackend::Postgres => query.to_string(PostgresQueryBuilder),
        _ => unreachable!(),
    }
    .split_whitespace()
    .collect::<Vec<_>>()
    .join(" ")
}

fn local_units(sql: &str) {
    for global in ["selection_base", "selection_units", "date_eligible"] {
        assert!(!sql.contains(global), "global {global}: {sql}");
    }
    assert!(
        sql.contains("\"source_path_e0\".\"child_key\" = \"source_path_t0\".\"local_id\""),
        "{sql}"
    );
    assert!(
        sql.contains("\"path_unit\".\"local_id\" = \"source_path_e0\".\"parent_key\""),
        "{sql}"
    );
}

#[test]
fn hash_candidates_precede_source_and_correlated_unit_qualification() {
    let mut request = request();
    request.identity = Some(ItemSourceChildIdentity::DirectoryHash {
        value_hash: blake3::hash(b"absent").to_hex().to_string(),
        component_path: vec!["directory_components".into()],
    });
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let sql = sql(&request, backend);
        local_units(&sql);
        let driver = "FROM \"weft_item_property\" AS \"component_value\"";
        assert!(sql.contains(driver), "{sql}");
        if backend == DbBackend::Sqlite {
            assert!(
                sql.contains(&format!(
                    "{driver} CROSS JOIN \"weft_item\" AS \"source_path_t0\""
                )),
                "{sql}"
            );
        }
        for column in [
            "space_id",
            "path_id",
            "value_kind",
            "value_hash",
            "owner_kind",
        ] {
            assert!(
                sql.contains(&format!("\"component_value\".\"{column}\" =")),
                "{sql}"
            );
        }
        assert!(
            sql.contains("\"source_path_t0\".\"local_id\" = \"component_value\".\"owner_key\""),
            "{sql}"
        );
        // The overflow probe follows complete component/occurrence reduction.
        assert!(
            sql.find("GROUP BY").unwrap() < sql.find("LIMIT 129").unwrap(),
            "{sql}"
        );
    }
}

#[test]
fn namespace_and_prefix_candidates_start_at_reverse_namespace_edges() {
    let base = request();
    let mut prefix = base.clone();
    prefix.identity = Some(ItemSourceChildIdentity::DirectoryPrefix {
        value_prefix: "long literal prefix".into(),
        component_path: vec!["directory_components".into()],
    });
    for request in [&base, &prefix] {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let sql = sql(request, backend);
            local_units(&sql);
            let driver = "FROM \"weft_item_edge\" AS \"namespace_e0\"";
            assert!(sql.contains(driver), "{sql}");
            if backend == DbBackend::Sqlite {
                assert!(
                    sql.contains(&format!(
                        "{driver} CROSS JOIN \"weft_item\" AS \"source_path_t0\""
                    )),
                    "{sql}"
                );
            }
            assert!(sql.contains("\"namespace_e0\".\"child_key\" ="), "{sql}");
            assert!(sql.contains("\"namespace_e0\".\"relation_id\" ="), "{sql}");
            assert!(!sql.contains("\"component_value\".\"value_key\""), "{sql}");
            assert!(!sql.contains("\"component_value\".\"value_hash\""), "{sql}");
        }
    }
}

#[test]
fn directory_pages_reduce_complete_components_before_qualifying_sources() {
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let sql = sql(&request(), backend);
        let qualified = sql
            .find("\"source_qualified\" AS NOT MATERIALIZED")
            .unwrap();
        let raw = &sql[..qualified];
        for expensive in ["path_unit", "source_path_e0", "path_e0", "file_e0"] {
            assert!(!raw.contains(expensive), "early {expensive}: {sql}");
        }
        assert!(
            sql.contains("\"source_child_candidates\" AS MATERIALIZED"),
            "{sql}"
        );
        assert!(sql.contains("\"source_live\" AS NOT MATERIALIZED"), "{sql}");
        assert!(
            sql.contains("GROUP BY \"c\".\"namespace_id\", \"c\".\"component\""),
            "{sql}"
        );
        assert!(sql.contains("COALESCE("), "{sql}");
        assert!(
            sql.contains("\"source_live\".\"item_id\" = \"d\".\"first_source\""),
            "{sql}"
        );
        assert!(
            sql.contains("\"source_live\".\"item_id\" = \"c\".\"witness_source\""),
            "{sql}"
        );
        assert!(
            sql.contains("ORDER BY \"c\".\"witness_source\" ASC LIMIT 1"),
            "{sql}"
        );
        assert!(!sql.contains("ROW_NUMBER"), "{sql}");
        assert!(sql.contains("UNION ALL"), "{sql}");
        assert!(
            sql.contains(
                "SELECT DISTINCT \"c\".\"component\", \"c\".\"child_kind\", \"c\".\"namespace_id\""
            ),
            "{sql}"
        );
        if backend == DbBackend::Postgres {
            assert!(sql.contains("COLLATE \"C\""), "{sql}");
            assert!(sql.contains("decode(MIN(encode("), "{sql}");
        } else {
            assert!(sql.contains("MIN(\"c\".\"witness_source\")"), "{sql}");
        }
        local_units(&sql);
    }
}

#[test]
fn exact_file_identity_starts_at_its_source_and_pins_path_and_edge() {
    let request = ItemSourceChildrenRequest {
        identity: Some(ItemSourceChildIdentity::File {
            identity: ItemSourceFileIdentity {
                namespace_id: ID.into(),
                source_id: ID.into(),
                path_id: ID.into(),
                edge_id: ID.into(),
            },
        }),
        ..request()
    };
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let sql = sql(&request, backend);
        local_units(&sql);
        assert!(
            sql.contains("FROM \"weft_item\" AS \"source_path_t0\""),
            "{sql}"
        );
        if backend == DbBackend::Sqlite {
            assert!(sql.contains("FROM \"weft_item\" AS \"source_path_t0\" CROSS JOIN \"weft_item_edge\" AS \"namespace_e0\""), "{sql}");
        }
        assert!(sql.contains("\"path_t0\".\"item_id\" ="), "{sql}");
        assert!(sql.contains("\"file_e0\".\"edge_id\" ="), "{sql}");
        assert!(!sql.contains("source_directory_candidates"), "{sql}");
        assert!(!sql.contains("ROW_NUMBER"), "{sql}");
    }
}

#[test]
fn files_drive_sources_before_namespace_and_bind_the_actual_file() {
    let mut request = request();
    request.identity = Some(ItemSourceChildIdentity::Files {
        source_predicate: ItemPredicate::PathLeaf {
            path: request.path.clone(),
            value: "literal_猫%".into(),
            prefix: true,
        },
        file_predicate: ItemPredicate::FileHash {
            value: "a".repeat(64),
            prefix: false,
        },
    });
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let sql = sql(&request, backend);
        local_units(&sql);
        assert!(sql.contains("AS \"source_matches\""), "{sql}");
        assert!(sql.contains("\"file_t0\".\"file_hash\""), "{sql}");
        assert!(!sql.contains("source_directory_candidates"), "{sql}");
        assert!(!sql.contains("source_live"), "{sql}");
        assert_eq!(sql.matches("LIMIT 129").count(), 1, "{sql}");
        let qualified = sql
            .find("\"source_qualified\" AS NOT MATERIALIZED")
            .unwrap();
        assert!(
            sql.find("AS \"source_matches\"").unwrap() < qualified,
            "{sql}"
        );
        assert!(sql.find("\"namespace_e0\"").unwrap() < qualified, "{sql}");
        assert!(!sql[..qualified].contains("path_unit"), "{sql}");
        if backend == DbBackend::Sqlite {
            assert!(sql.contains("AS \"source_matches\" CROSS JOIN \"weft_item\" AS \"source_path_t0\" CROSS JOIN \"weft_item_edge\" AS \"namespace_e0\""), "{sql}");
        }
    }
}

/// Mirror string_predicate(full path) followed by name_filter's owner OR.
/// Keep And wrappers: normalization canonicalizes but does not flatten them.
pub(super) fn full_path_candidates() -> Vec<(bool, ItemPredicate)> {
    let mut cases = Vec::new();
    for prefix in [false, true] {
        for wrappers in 0..3 {
            for alternatives in 1..=2 {
                let predicates = ["parent/le", "absent/le"]
                    .into_iter()
                    .take(alternatives)
                    .map(|value| {
                        let properties = if prefix {
                            vec![
                                ItemPropertyFilter {
                                    path: vec!["relative_path".into()],
                                    operator: ItemPropertyOperator::Gte,
                                    value: ItemScalar::String(value.into()),
                                },
                                ItemPropertyFilter {
                                    path: vec!["relative_path".into()],
                                    operator: ItemPropertyOperator::Lt,
                                    value: ItemScalar::String(format!(
                                        "{}f",
                                        &value[..value.len() - 1]
                                    )),
                                },
                            ]
                        } else {
                            vec![ItemPropertyFilter {
                                path: vec!["relative_path".into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(format!("{value}af")),
                            }]
                        };
                        let filter = ItemFilter {
                            types: vec![],
                            properties,
                        }
                        .into();
                        match wrappers {
                            0 => filter,
                            1 => ItemPredicate::And {
                                predicates: vec![filter],
                            },
                            _ => ItemPredicate::And {
                                predicates: vec![ItemPredicate::default(), filter],
                            },
                        }
                    })
                    .collect();
                cases.push((prefix, ItemPredicate::Or { predicates }));
            }
        }
    }
    cases
}

#[test]
fn files_full_path_filter_alternatives_drive_native_property_candidates() {
    for (prefix, source_predicate) in full_path_candidates() {
        let mut request = request();
        request.position.as_mut().unwrap().components = vec!["parent".into()];
        request.identity = Some(ItemSourceChildIdentity::Files {
            source_predicate,
            file_predicate: ItemPredicate::Or {
                predicates: vec![ItemPredicate::default()],
            },
        });
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let sql = sql(&request, backend);
            local_units(&sql);
            let candidates = sql.split("AS \"source_matches\"").next().unwrap();
            assert!(
                candidates.contains("FROM \"weft_item_property\" AS \"filename_value\""),
                "{sql}"
            );
            assert!(
                candidates.contains("\"filename_rows\" AS MATERIALIZED"),
                "{sql}"
            );
            for column in [
                "space_id",
                "path_id",
                "value_kind",
                "owner_kind",
                "value_data",
            ] {
                assert!(
                    candidates.contains(&format!("\"filename_value\".\"{column}\"")),
                    "{sql}"
                );
            }
            let key = if prefix { "value_key" } else { "value_hash" };
            assert!(
                candidates.contains(&format!("\"filename_value\".\"{key}\"")),
                "{sql}"
            );
            assert!(!candidates.contains("path_unit"), "{sql}");
            assert!(!candidates.contains("LIMIT"), "{sql}");
            assert_eq!(sql.matches("LIMIT 129").count(), 1, "{sql}");
            assert!(
                sql.contains("\"source_qualified\".\"item_id\" = \"c\".\"witness_source\""),
                "{sql}"
            );
        }
    }
}

#[test]
fn files_require_a_complete_bucket_and_share_the_request_budget() {
    let mut request = request();
    request.identity = Some(ItemSourceChildIdentity::Files {
        source_predicate: ItemPredicate::default(),
        file_predicate: ItemPredicate::default(),
    });
    request.validate().unwrap();
    for invalid in [
        ItemSourceChildrenRequest {
            position: None,
            ..request.clone()
        },
        ItemSourceChildrenRequest {
            after: "resume".into(),
            ..request.clone()
        },
        ItemSourceChildrenRequest {
            limit: 127,
            ..request.clone()
        },
    ] {
        assert!(matches!(invalid.validate(), Err(ItemError::InvalidPage)));
    }
    // Duplicates still consume raw admission budget before normalization.
    // 64 + 63 + the one scope ID is valid; 64 + 64 + one is not.
    for (file_ids, valid) in [(63, true), (64, false)] {
        request.identity = Some(ItemSourceChildIdentity::Files {
            source_predicate: ItemPredicate::Ids {
                ids: vec![ID.into(); 64],
            },
            file_predicate: ItemPredicate::Ids {
                ids: vec![ID.into(); file_ids],
            },
        });
        assert_eq!(request.validate().is_ok(), valid);
    }
    request.identity = Some(ItemSourceChildIdentity::Files {
        source_predicate: ItemPredicate::default(),
        file_predicate: ItemPredicate::ScopeEdge {
            predicate: ItemEdgePredicate::default(),
        },
    });
    assert!(matches!(request.validate(), Err(ItemError::InvalidPage)));
}

#[test]
fn namespace_page_reduces_endpoints_and_probes_files_without_global_ranking() {
    let request = ItemSourceChildrenRequest {
        position: None,
        limit: 16,
        ..request()
    };
    for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
        let sql = sql(&request, backend);
        local_units(&sql);
        assert!(sql.contains("source_namespace_ids"), "{sql}");
        assert!(
            sql.contains("SELECT DISTINCT \"namespace_key\" FROM \"namespace_matches\""),
            "{sql}"
        );
        assert!(
            sql.contains("FROM \"weft_item\" AS \"namespace_source\""),
            "{sql}"
        );
        assert!(
            sql.contains("ORDER BY \"source_path_t0\".\"item_id\" ASC LIMIT 1"),
            "{sql}"
        );
        assert!(!sql.contains("ROW_NUMBER"), "{sql}");
        assert!(sql.contains("LIMIT 17"), "{sql}");
    }
}

#[test]
fn projected_date_candidates_qualify_the_known_unit_origin() {
    for unit in [
        DateUnitSelector::Identity,
        DateUnitSelector::RelationPath {
            steps: vec![validate::step("unit")],
        },
        DateUnitSelector::Ref {
            path: vec!["unit_ref".into()],
            target_predicate: ItemPredicate::default(),
        },
    ] {
        let mut request = request();
        let ItemSelection::Query { query } = request.scope.selection.clone() else {
            unreachable!()
        };
        request.scope.selection = ItemSelection::Dated {
            selection: DateQuery {
                query,
                unit: unit.clone(),
                fields: vec![DateField {
                    name: "day".into(),
                    source: DateSourceSelector::Related {
                        steps: request.source_steps.clone(),
                        owner: DateSourceOwner::Target,
                    },
                    instant_path: None,
                    civil_path: Some(vec!["day".into()]),
                }],
                reduce: DateSourceReduce::Earliest,
                constraints: vec![],
                group_tz: DateTimeZone::Fixed { seconds: 0 },
                generation: "date-plan".into(),
            },
            filter: DateMemberFilter::CivilRange {
                start_day: 0,
                end_day: 1,
            },
        };
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let sql = sql(&request, backend);
            local_units(&sql);
            assert_eq!(
                sql.contains("source_unit_origin"),
                !matches!(unit, DateUnitSelector::Identity),
                "{sql}"
            );
            assert_eq!(
                sql.contains("source_unit_ref"),
                matches!(unit, DateUnitSelector::Ref { .. }),
                "{sql}"
            );
        }
    }
}
