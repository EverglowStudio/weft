//! Prevent global unit enumeration from returning ahead of exact candidates.
use super::*;

const ID: &str = "00000000-0000-4000-8000-000000000001";

fn request() -> ItemSourceChildrenRequest {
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
    let input = QuerySource::current();
    let request = validate::request(request).unwrap();
    let plan = selection::plan(&input, &key, &request).unwrap();
    let cursor = cursor::Cursor::new("", "plan-test".into(), request.expected.clone()).unwrap();
    sql::select(&input, &key, &plan, &request, &cursor, backend).unwrap()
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
        sql.contains("\"source_path_e0\".\"child_id\" = \"source_path_t0\".\"item_id\""),
        "{sql}"
    );
    assert!(
        sql.contains("\"path_unit\".\"item_id\" = \"source_path_e0\".\"parent_id\""),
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
            assert!(sql.contains("\"namespace_e0\".\"child_id\" ="), "{sql}");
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
            sql.contains("SELECT DISTINCT \"namespace_endpoint\".\"child_id\""),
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
