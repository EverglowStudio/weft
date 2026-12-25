//! PostgreSQL 18 real-plan verification for A1 (sparse paging custom/generic
//! plans) and A3 (media-analyzer SubLink pullup & keyset cursor pushdown).
use super::*;
use sea_orm::{
    ConnectionTrait, Database, DbBackend, Statement, TransactionTrait,
    sea_query::PostgresQueryBuilder,
};
use serde_json::json;
use std::collections::BTreeSet;

fn prop_index(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: format!("idx-{name}"),
        kind: ItemContentKind::Metadata,
        types: vec![PROPERTY_SCHEMA_TYPE.into()],
        title: format!("idx-{name}"),
        properties: serde_json::from_value(json!({
            "definition": ItemPropertyDefinition {
                name: name.into(),
                value_index: true,
                value_type: ItemSchemaValueType::Any,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }
        }))
        .unwrap(),
        file: None,
    }
}

fn pg_type_name(value: &sea_orm::sea_query::Value) -> &'static str {
    use sea_orm::sea_query::Value;
    match value {
        Value::Bool(_) => "boolean",
        Value::TinyInt(_) | Value::SmallInt(_) | Value::TinyUnsigned(_) => "smallint",
        Value::Int(_) | Value::SmallUnsigned(_) => "integer",
        Value::BigInt(_) | Value::Unsigned(_) | Value::BigUnsigned(_) => "bigint",
        Value::Float(_) => "real",
        Value::Double(_) => "double precision",
        Value::String(_) => "text",
        Value::Bytes(_) => "bytea",
        other => panic!("unexpected PG bind type in plan test: {other:?}"),
    }
}

fn pg_literal(value: &sea_orm::sea_query::Value) -> String {
    use sea_orm::sea_query::Value;
    match value {
        Value::Bool(Some(v)) => if *v { "TRUE" } else { "FALSE" }.into(),
        Value::Bool(None) => "NULL::boolean".into(),
        Value::SmallInt(Some(v)) => v.to_string(),
        Value::Int(Some(v)) => v.to_string(),
        Value::BigInt(Some(v)) => v.to_string(),
        Value::BigInt(None) => "NULL::bigint".into(),
        Value::Unsigned(Some(v)) => v.to_string(),
        Value::BigUnsigned(Some(v)) => v.to_string(),
        Value::Double(Some(v)) => v.to_string(),
        Value::String(Some(s)) => format!("'{}'", s.replace('\'', "''")),
        Value::String(None) => "NULL::text".into(),
        Value::Bytes(Some(bytes)) => {
            let mut hex = String::with_capacity(bytes.len() * 2 + 5);
            hex.push_str("'\\x");
            for byte in bytes {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{byte:02x}");
            }
            hex.push_str("'::bytea");
            hex
        }
        other => panic!("unexpected PG bind value in plan test: {other:?}"),
    }
}

async fn explain_execute(
    conn: &impl sea_orm::ConnectionTrait,
    stmt_name: &str,
    values: &sea_orm::sea_query::Values,
) -> (Vec<String>, f64, u64) {
    let args = values
        .0
        .iter()
        .map(pg_literal)
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("EXPLAIN (ANALYZE, BUFFERS) EXECUTE {stmt_name}({args})");
    let rows = conn
        .query_all_raw(Statement::from_string(DbBackend::Postgres, sql))
        .await
        .unwrap();
    let lines: Vec<String> = rows
        .into_iter()
        .map(|row| row.try_get::<String>("", "QUERY PLAN").unwrap())
        .collect();
    let mut exec_ms = 0.0;
    let mut shared_buffers = 0u64;
    for line in &lines {
        if let Some(rest) = line.strip_prefix("Execution Time: ")
            && let Some(ms) = rest.strip_suffix(" ms")
        {
            exec_ms = ms.trim().parse().unwrap_or(0.0);
        }
    }
    // Root node's Buffers line (first `Buffers: shared ...` after plan root) sums all child buffers.
    for line in &lines {
        if line.starts_with("  Buffers: shared ") {
            for token in line.split_whitespace() {
                if let Some(n) = token.strip_prefix("hit=") {
                    shared_buffers += n.trim_end_matches(',').parse::<u64>().unwrap_or(0);
                } else if let Some(n) = token.strip_prefix("read=") {
                    shared_buffers += n.trim_end_matches(',').parse::<u64>().unwrap_or(0);
                }
            }
            break;
        }
    }
    (lines, exec_ms, shared_buffers)
}

async fn show_plan_cache_mode(conn: &impl sea_orm::ConnectionTrait) -> String {
    conn.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        "SHOW plan_cache_mode",
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get("", "plan_cache_mode")
    .unwrap()
}

async fn explain_execute_in_item_tx(
    conn: &sea_orm::DatabaseConnection,
    stmt_name: &str,
    values: &sea_orm::sea_query::Values,
) -> (Vec<String>, f64, u64) {
    let tx = begin_item_read_snapshot(conn).await.unwrap();
    enable_postgres_custom_plan(&tx).await.unwrap();
    assert_eq!(show_plan_cache_mode(&tx).await, "force_custom_plan");
    let result = explain_execute(&tx, stmt_name, values).await;
    tx.rollback().await.unwrap();
    result
}

async fn analyze_all(conn: &sea_orm::DatabaseConnection) {
    conn.execute_raw(Statement::from_string(
        DbBackend::Postgres,
        "VACUUM ANALYZE",
    ))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL 18 fixture"]
async fn postgres_a1_sparse_definition_paging_custom_and_generic_plans() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("WEFT_TEST_DATABASE_URL");
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "pg-plan-a1".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };

    // Seed 1 dense item + 18/14/104 sparse definition items via Store::item_mutate
    // so space, dictionary, and CRDT state are created through production code.
    store
        .item_mutate(
            &key,
            "seed-dense-1",
            None,
            &[ItemMutation::Create {
                temp_id: "f-0".into(),
                kind: ItemContentKind::Metadata,
                types: vec!["app:file".into()],
                title: "file-00000".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap();
    for (type_name, count) in [
        ("app:def_a", 18usize),
        ("app:def_b", 14),
        ("app:def_c", 104),
    ] {
        let mutations: Vec<_> = (0..count)
            .map(|i| ItemMutation::Create {
                temp_id: format!("s-{i}"),
                kind: ItemContentKind::Metadata,
                types: vec![type_name.into()],
                title: format!("{type_name}-{i:03}"),
                properties: ItemProperties::new(),
                file: None,
            })
            .collect();
        store
            .item_mutate(&key, &format!("sparse-{type_name}"), None, &mutations)
            .await
            .unwrap();
    }

    // Bulk-insert remaining 14,999 dense `app:file` projected rows using PG generate_series
    // so the skewed distribution (>=15,000 dense vs 18/14/104 sparse) seeds in <200ms.
    const DENSE_COUNT: usize = 15_000;
    {
        let tx = store.connection().begin().await.unwrap();
        let space_id = physical_keys::find_space(&tx, &key).await.unwrap().unwrap();
        let file_type_id = physical_keys::find_name(&tx, space_id, "app:file")
            .await
            .unwrap()
            .unwrap();
        tx.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"
            WITH inserted AS (
                INSERT INTO weft_item (
                    space_id, item_id, shuffle_key, doc_id, created_by, kind, types,
                    alive, projected_bytes, title, title_sort, properties, valid_from
                )
                SELECT
                    $1,
                    decode(lpad(to_hex(g), 32, '0'), 'hex'),
                    g,
                    'seed-doc',
                    'seed',
                    'metadata',
                    '["app:file"]',
                    TRUE,
                    64,
                    'file-' || lpad(g::text, 5, '0'),
                    convert_to('file-' || lpad(g::text, 5, '0'), 'UTF8'),
                    '{}',
                    1
                FROM generate_series(1, 14999) AS g
                RETURNING space_id, local_id
            )
            INSERT INTO weft_item_type (space_id, owner_kind, owner_key, type_id)
            SELECT space_id, 0, local_id, $2 FROM inserted
            "#,
            [space_id.into(), file_type_id.into()],
        ))
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // Verify Store::open keeps PostgreSQL session plan_cache_mode at default `auto`
    // (custom-plan enforcement is strictly transaction-local via SET LOCAL).
    assert_eq!(show_plan_cache_mode(store.connection()).await, "auto");

    // Single dedicated connection with default session settings (`plan_cache_mode = auto`)
    // so PREPARE/EXECUTE exercises PG's exact server plan cache across transactions.
    let mut opts = sea_orm::ConnectOptions::new(url.clone());
    opts.max_connections(1)
        .min_connections(1)
        .sqlx_logging(false);
    let single = Database::connect(opts).await.unwrap();
    assert_eq!(show_plan_cache_mode(&single).await, "auto");
    analyze_all(&single).await;

    let make_req = |type_name: &str| ItemQueryPageRequest {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec![type_name.into()],
                properties: vec![],
            }
            .into(),
            order: vec![],
        },
        after: String::new(),
        limit: 128,
        paths: vec![],
    };

    // Functional verification for sparse, dense, and absent types.
    for (type_name, expected_total) in [
        ("app:def_a", 18u64),
        ("app:def_b", 14u64),
        ("app:def_c", 104u64),
        ("app:file", DENSE_COUNT as u64),
        ("app:absent_type", 0u64),
    ] {
        let page = store
            .item_query_page(&key, &make_req(type_name))
            .await
            .unwrap();
        assert_eq!(page.total, expected_total, "type={type_name}");
        assert_eq!(
            page.page.entries.len(),
            std::cmp::min(expected_total, 128) as usize,
            "type={type_name}"
        );
    }

    // NOT Filter(absent_type) returns all 15,136 items (typed NULL -> EXISTS false -> NOT false = true).
    let not_absent = store
        .item_query_page(
            &key,
            &ItemQueryPageRequest {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Not {
                        predicate: Box::new(
                            ItemFilter {
                                types: vec!["app:absent_type".into()],
                                properties: vec![],
                            }
                            .into(),
                        ),
                    },
                    order: vec![],
                },
                after: String::new(),
                limit: 10,
                paths: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(not_absent.total, (DENSE_COUNT + 18 + 14 + 104) as u64);
    assert_eq!(not_absent.page.entries.len(), 10);

    // Verify running item_query_page and item_query did NOT leak plan_cache_mode session-wide.
    let _ = store
        .item_query(&key, &make_req("app:def_a").query, "", 16)
        .await
        .unwrap();
    assert_eq!(show_plan_cache_mode(store.connection()).await, "auto");

    // Build exact SQL + bound values via QuerySource::resolve_for_query + page::selection.
    let build_stmt = |type_name: String| {
        let store_ref = &store;
        let key_ref = &key;
        async move {
            let req = make_req(&type_name);
            let query = req.query.normalized().unwrap();
            let tx = store_ref.item_query_snapshot().await.unwrap();
            let input = QuerySource::resolve_for_query(&tx, key_ref, &query)
                .await
                .unwrap();
            let (select, _) =
                page::selection(&input, key_ref, &req, &query, DbBackend::Postgres).unwrap();
            tx.rollback().await.unwrap();
            select.build(PostgresQueryBuilder)
        }
    };

    let (sparse_sql, sparse_vals) = build_stmt("app:def_a".into()).await;
    let (dense_sql, dense_vals) = build_stmt("app:file".into()).await;
    assert_eq!(
        sparse_sql, dense_sql,
        "resolved bound IDs must produce identical prepared SQL text"
    );
    assert!(
        !sparse_sql.contains("weft_item_name"),
        "resolved SQL must not contain scalar weft_item_name subquery: {sparse_sql}"
    );

    let param_types = sparse_vals
        .0
        .iter()
        .map(pg_type_name)
        .collect::<Vec<_>>()
        .join(", ");

    // (a) Repeated sparse executions (10x on same prepared statement in item-query transactions)
    single
        .execute_raw(Statement::from_string(
            DbBackend::Postgres,
            format!("PREPARE a1_sparse({param_types}) AS {sparse_sql}"),
        ))
        .await
        .unwrap();
    eprintln!("=== A1(a): 10x repeated sparse (app:def_a, 18 rows) ===");
    for i in 1..=10 {
        let (plan, ms, bufs) = explain_execute_in_item_tx(&single, "a1_sparse", &sparse_vals).await;
        if i == 1 || i == 6 || i == 10 {
            eprintln!("--- sparse run #{i}: {ms:.3} ms, shared_bufs={bufs} ---");
            for line in &plan {
                eprintln!("  {line}");
            }
        }
        let joined = plan.join("\n");
        assert!(
            !joined.contains("weft_item_natural"),
            "sparse run #{i} must not scan weft_item_natural:\n{joined}"
        );
    }
    assert_eq!(
        show_plan_cache_mode(&single).await,
        "auto",
        "SET LOCAL plan_cache_mode must reset to auto after transaction end"
    );

    // (b) Dense-first (6x) then sparse (5x) on the SAME prepared statement (PG generic-plan trap!)
    single
        .execute_raw(Statement::from_string(
            DbBackend::Postgres,
            format!("PREPARE a1_mixed({param_types}) AS {sparse_sql}"),
        ))
        .await
        .unwrap();
    eprintln!("=== A1(b): dense 6x (15,000 rows) -> sparse 5x (18 rows) on SAME statement ===");
    for i in 1..=6 {
        let (plan, ms, bufs) = explain_execute_in_item_tx(&single, "a1_mixed", &dense_vals).await;
        if i == 1 || i == 6 {
            eprintln!("--- dense run #{i}: {ms:.3} ms, shared_bufs={bufs} ---");
            for line in &plan {
                eprintln!("  {line}");
            }
        }
    }
    for i in 1..=5 {
        let (plan, ms, bufs) = explain_execute_in_item_tx(&single, "a1_mixed", &sparse_vals).await;
        eprintln!("--- post-dense sparse run #{i}: {ms:.3} ms, shared_bufs={bufs} ---");
        if i == 1 || i == 5 {
            for line in &plan {
                eprintln!("  {line}");
            }
        }
        let joined = plan.join("\n");
        assert!(
            !joined.contains("weft_item_natural"),
            "post-dense sparse run #{i} scanned weft_item_natural:\n{joined}"
        );
        assert!(
            bufs < 500,
            "post-dense sparse run #{i} touched too many buffers ({bufs}):\n{joined}"
        );
    }
    assert_eq!(
        show_plan_cache_mode(&single).await,
        "auto",
        "SET LOCAL plan_cache_mode must stay scoped to read transactions"
    );

    // (c) force_generic_plan
    single
        .execute_raw(Statement::from_string(
            DbBackend::Postgres,
            "SET plan_cache_mode = force_generic_plan",
        ))
        .await
        .unwrap();
    single
        .execute_raw(Statement::from_string(
            DbBackend::Postgres,
            format!("PREPARE a1_generic({param_types}) AS {sparse_sql}"),
        ))
        .await
        .unwrap();
    let (plan, ms, bufs) = explain_execute(&single, "a1_generic", &sparse_vals).await;
    eprintln!(
        "=== A1(c): force_generic_plan on sparse (18 rows): {ms:.3} ms, shared_bufs={bufs} ==="
    );
    for line in &plan {
        eprintln!("  {line}");
    }
    let joined = plan.join("\n");
    assert!(
        !joined.contains("weft_item_natural"),
        "force_generic_plan scanned weft_item_natural:\n{joined}"
    );
    assert!(
        !joined.contains("Merge Join"),
        "force_generic_plan used Merge Join:\n{joined}"
    );

    single.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL 18 fixture"]
async fn postgres_a3_media_analyzer_query_plans_and_sqlite_parity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("WEFT_TEST_DATABASE_URL");
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "pg-plan-a3".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };

    // Register index + 1 sample video pair via Store::item_mutate to intern all dictionary IDs.
    store
        .item_mutate(
            &key,
            "seed-0",
            None,
            &[
                prop_index("app:media_kind"),
                ItemMutation::Create {
                    temp_id: "f0".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["app:file".into()],
                    title: "file-00000".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a0".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["app:artifact".into()],
                    title: "art-00000".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "e0".into(),
                    parent: ItemRef::Temp("a0".into()),
                    child: ItemRef::Temp("f0".into()),
                    relation: "app:representation".into(),
                    types: vec![],
                    name: "repr-0".into(),
                    properties: serde_json::from_value(json!({"app:media_kind": "video"})).unwrap(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    // Bulk-insert 9,999 more `app:file` items + artifacts + incoming `app:representation` edges
    // (60% video, 20% image, 20% unanalyzed).
    {
        let tx = store.connection().begin().await.unwrap();
        let space_id = physical_keys::find_space(&tx, &key).await.unwrap().unwrap();
        let file_type = physical_keys::find_name(&tx, space_id, "app:file")
            .await
            .unwrap()
            .unwrap();
        let art_type = physical_keys::find_name(&tx, space_id, "app:artifact")
            .await
            .unwrap()
            .unwrap();
        let repr_rel = physical_keys::find_name(&tx, space_id, "app:representation")
            .await
            .unwrap()
            .unwrap();
        let kind_path = physical_keys::find_path(&tx, space_id, &["app:media_kind".into()])
            .await
            .unwrap()
            .unwrap();
        tx.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"
            WITH files AS (
                INSERT INTO weft_item (
                    space_id, item_id, shuffle_key, doc_id, created_by, kind, types,
                    alive, projected_bytes, title, title_sort, properties, valid_from
                )
                SELECT
                    $1,
                    decode('10' || lpad(to_hex(g), 30, '0'), 'hex'),
                    g, 'seed-doc', 'seed', 'metadata', '["app:file"]',
                    TRUE, 64, 'file-' || lpad(g::text, 5, '0'),
                    convert_to('file-' || lpad(g::text, 5, '0'), 'UTF8'), '{}', 1
                FROM generate_series(1, 9999) AS g
                RETURNING local_id, item_id, shuffle_key AS g
            ),
            file_types AS (
                INSERT INTO weft_item_type (space_id, owner_kind, owner_key, type_id)
                SELECT $1, 0, local_id, $2 FROM files
            ),
            arts AS (
                INSERT INTO weft_item (
                    space_id, item_id, shuffle_key, doc_id, created_by, kind, types,
                    alive, projected_bytes, title, title_sort, properties, valid_from
                )
                SELECT
                    $1,
                    decode('20' || lpad(to_hex(f.g), 30, '0'), 'hex'),
                    f.g, 'seed-doc', 'seed', 'metadata', '["app:artifact"]',
                    TRUE, 64, 'art-' || lpad(f.g::text, 5, '0'),
                    convert_to('art-' || lpad(f.g::text, 5, '0'), 'UTF8'), '{}', 1
                FROM files f
                WHERE (f.g % 5) < 4
                RETURNING local_id, item_id, shuffle_key AS g
            ),
            art_types AS (
                INSERT INTO weft_item_type (space_id, owner_kind, owner_key, type_id)
                SELECT $1, 0, local_id, $3 FROM arts
            ),
            edges AS (
                INSERT INTO weft_item_edge (
                    space_id, edge_id, doc_id, created_by, parent_id, child_id,
                    parent_key, child_key, relation_id, types, position, alive,
                    projected_bytes, name, properties, valid_from
                )
                SELECT
                    $1,
                    decode('30' || lpad(to_hex(f.g), 30, '0'), 'hex'),
                    'seed-doc', 'seed', a.item_id, f.item_id,
                    a.local_id, f.local_id, $4, '[]', decode('80', 'hex'), TRUE,
                    64, 'repr-' || f.g::text,
                    CASE WHEN (f.g % 5) < 3 THEN '{"app:media_kind":"video"}' ELSE '{"app:media_kind":"image"}' END,
                    1
                FROM files f
                JOIN arts a ON a.g = f.g
                RETURNING local_id, properties
            )
            INSERT INTO weft_item_eav_str (
                space_id, path_id, value_key, owner_kind, owner_key, slot, value_rest
            )
            SELECT
                $1,
                $5,
                CASE WHEN properties LIKE '%"video"%' THEN convert_to('video', 'UTF8') ELSE convert_to('image', 'UTF8') END,
                1,
                local_id,
                0,
                ''::bytea
            FROM edges
            "#,
            [
                space_id.into(),
                file_type.into(),
                art_type.into(),
                repr_rel.into(),
                kind_path.into(),
            ],
        ))
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    let mut opts = sea_orm::ConnectOptions::new(url.clone());
    opts.max_connections(1)
        .min_connections(1)
        .sqlx_logging(false);
    let single = Database::connect(opts).await.unwrap();
    analyze_all(&single).await;

    let exists_pred = ItemPredicate::Exists {
        relation: "app:representation".into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["app:media_kind".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String("video".into()),
            }],
        }
        .into(),
        target_predicate: Box::new(
            ItemFilter {
                types: vec!["app:artifact".into()],
                properties: vec![],
            }
            .into(),
        ),
    };

    for (label, pred) in [
        (
            "media_analyzer_exists_video",
            ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["app:file".into()],
                        properties: vec![],
                    }
                    .into(),
                    exists_pred.clone(),
                ],
            },
        ),
        (
            "media_analyzer_not_exists_video",
            ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["app:file".into()],
                        properties: vec![],
                    }
                    .into(),
                    ItemPredicate::Not {
                        predicate: Box::new(exists_pred),
                    },
                ],
            },
        ),
    ] {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: pred,
            order: vec![],
        };
        let mut after = String::new();
        let mut seen = BTreeSet::new();
        for page_no in 1..=10 {
            let (tx, prepared) = store
                .item_query_prepared(&key, None, &query, &after, 128, QueryMode::Explain)
                .await
                .unwrap();
            let (sql, vals) = prepared.select.build(PostgresQueryBuilder);
            tx.rollback().await.unwrap();
            if page_no == 1 || page_no == 2 || page_no == 10 {
                let stmt_name = format!("{label}_p{page_no}");
                let param_types = vals
                    .0
                    .iter()
                    .map(pg_type_name)
                    .collect::<Vec<_>>()
                    .join(", ");
                single
                    .execute_raw(Statement::from_string(
                        DbBackend::Postgres,
                        format!("PREPARE {stmt_name}({param_types}) AS {sql}"),
                    ))
                    .await
                    .unwrap();
                let (plan, ms, bufs) = explain_execute(&single, &stmt_name, &vals).await;
                eprintln!("=== A3 {label} page #{page_no}: {ms:.3} ms, shared_bufs={bufs} ===");
                for line in &plan {
                    eprintln!("  {line}");
                }
                let joined = plan.join("\n");
                assert!(
                    !joined.contains("hashed SubPlan"),
                    "{label} page #{page_no} used full-table hashed SubPlan:\n{joined}"
                );
                assert!(
                    !joined.contains("CASE WHEN"),
                    "{label} page #{page_no} kept CASE WHEN barrier:\n{joined}"
                );
                assert!(
                    !sql.contains("weft_item_name") && !sql.contains("weft_item_path"),
                    "{label} page #{page_no} still had unresolved dictionary subquery:\n{sql}"
                );
                assert!(
                    joined.contains("Nested Loop Semi Join")
                        || joined.contains("Nested Loop Anti Join"),
                    "{label} page #{page_no} did not pull up EXISTS/NOT EXISTS into Semi/Anti Join:\n{joined}"
                );
                assert!(
                    bufs < 6000,
                    "{label} page #{page_no} read too many buffers ({bufs}) for an O(page) plan:\n{joined}"
                );
                if page_no >= 2 {
                    assert!(
                        joined.contains("item_id >"),
                        "{label} page #{page_no} did not push keyset cursor into weft_item_natural:\n{joined}"
                    );
                }
            }
            let page = store.item_query(&key, &query, &after, 128).await.unwrap();
            assert_eq!(page.entries.len(), 128, "{label} page #{page_no}");
            for entry in &page.entries {
                assert!(seen.insert(entry.item.id.clone()), "duplicate in {label}");
            }
            after = page.through;
        }
        assert_eq!(seen.len(), 1280);
    }

    // Semantic parity check against SQLite on a compact mixed dataset.
    let sqlite = Store::open("sqlite::memory:").await.unwrap();
    let parity_key = ItemSpaceKey {
        app_id: "a3-parity".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut parity_muts = vec![prop_index("app:media_kind")];
    for i in 0..40 {
        let f = format!("f-{i}");
        parity_muts.push(ItemMutation::Create {
            temp_id: f.clone(),
            kind: ItemContentKind::Metadata,
            types: vec!["app:file".into()],
            title: format!("file-{i:02}"),
            properties: ItemProperties::new(),
            file: None,
        });
        if i % 3 != 0 {
            let a = format!("a-{i}");
            let kind = if i % 3 == 1 { "video" } else { "image" };
            parity_muts.push(ItemMutation::Create {
                temp_id: a.clone(),
                kind: ItemContentKind::Metadata,
                types: vec!["app:artifact".into()],
                title: format!("art-{i:02}"),
                properties: ItemProperties::new(),
                file: None,
            });
            parity_muts.push(ItemMutation::Link {
                temp_id: format!("e-{i}"),
                parent: ItemRef::Temp(a),
                child: ItemRef::Temp(f),
                relation: "app:representation".into(),
                types: vec![],
                name: format!("r-{i}"),
                properties: serde_json::from_value(json!({"app:media_kind": kind})).unwrap(),
                order: ItemOrderTarget::End,
            });
        }
    }
    sqlite
        .item_mutate(&parity_key, "seed", None, &parity_muts)
        .await
        .unwrap();
    store
        .item_mutate(&parity_key, "seed", None, &parity_muts)
        .await
        .unwrap();

    for negate in [false, true] {
        let exists = ItemPredicate::Exists {
            relation: "app:representation".into(),
            direction: ItemRelationDirection::Incoming,
            edge_predicate: ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec!["app:media_kind".into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String("video".into()),
                }],
            }
            .into(),
            target_predicate: Box::new(
                ItemFilter {
                    types: vec!["app:artifact".into()],
                    properties: vec![],
                }
                .into(),
            ),
        };
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["app:file".into()],
                        properties: vec![],
                    }
                    .into(),
                    if negate {
                        ItemPredicate::Not {
                            predicate: Box::new(exists),
                        }
                    } else {
                        exists
                    },
                ],
            },
            order: vec![],
        };
        let mut pg_titles = Vec::new();
        let mut sq_titles = Vec::new();
        for (target, out) in [(&store, &mut pg_titles), (&sqlite, &mut sq_titles)] {
            let mut after = String::new();
            loop {
                let page = target
                    .item_query(&parity_key, &query, &after, 7)
                    .await
                    .unwrap();
                for entry in &page.entries {
                    out.push(entry.item.title.clone());
                }
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
            out.sort();
        }
        assert_eq!(pg_titles, sq_titles, "SQLite/PG parity negate={negate}");
    }

    sqlite.close().await.unwrap();
    single.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL 18 fixture"]
async fn postgres_p1_6_high_fanout_simple_owner_shuffle_and_pg_catalog_auth() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("WEFT_TEST_DATABASE_URL");
    Store::migrate(&url).await.unwrap();
    let pg = Store::open(&url).await.unwrap();
    let sqlite = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "pg-p1-6".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };

    let mut mutations = vec![prop_index("rank"), prop_index("kind")];
    let file_hash = "e".repeat(64);
    for i in 0..30 {
        let types = if i % 2 == 0 {
            vec!["work".into(), "featured".into()]
        } else {
            vec!["work".into()]
        };
        let kind = if i % 3 == 0 { "video" } else { "image" };
        mutations.push(ItemMutation::Create {
            temp_id: format!("item-{i}"),
            kind: if i == 0 {
                ItemContentKind::File
            } else {
                ItemContentKind::Metadata
            },
            types,
            title: format!("item-{i:02}"),
            properties: serde_json::from_value(json!({
                "rank": [i as i64, (i + 20) as i64],
                "kind": kind,
            }))
            .unwrap(),
            file: (i == 0).then(|| ItemFile {
                hash: file_hash.clone(),
                size: 64,
                media_type: "video/mp4".into(),
            }),
        });
    }
    let pg_mut = pg
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    sqlite
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();

    // Verify P1-4 pg_catalog.pg_class check works on PG 18 both before and after
    // weft_publication_object creation.
    let file_id = pg_mut.created_items["item-0"].clone();
    pg.item_set_local_file(
        &key,
        &LocalFileState {
            item_id: file_id,
            hash: file_hash.clone(),
            source_pairing_id: None,
            selected: true,
            status: LocalFileStatus::Ready,
            verified_bytes: 64,
        },
    )
    .await
    .unwrap();
    let auth_before = pg
        .read_handle()
        .authorize_ready_file_hash(&key, &file_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(
        pg.read_handle()
            .verify_file_hash_authorization(&key, &file_hash, &auth_before)
            .await
            .unwrap()
    );
    pg.connection()
        .execute_unprepared(
            "CREATE TABLE IF NOT EXISTS weft_publication_object (
                namespace TEXT NOT NULL,
                publication_scope TEXT NOT NULL,
                canonical_id TEXT NOT NULL,
                item_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS weft_publication_scope (
                namespace TEXT NOT NULL,
                publication_scope TEXT NOT NULL,
                plugin_id TEXT NOT NULL,
                app_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL
            );",
        )
        .await
        .unwrap();
    assert!(
        pg.read_handle()
            .verify_file_hash_authorization(&key, &file_hash, &auth_before)
            .await
            .unwrap()
    );

    // P1-6: High-fanout (>8 witnesses) simple-owner shuffle query.
    let mut properties = vec![
        ItemPropertyFilter {
            path: vec!["rank".into()],
            operator: ItemPropertyOperator::Gte,
            value: ItemScalar::Integer(1),
        },
        ItemPropertyFilter {
            path: vec!["kind".into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String("video".into()),
        },
    ];
    for bound in 12..24 {
        properties.push(ItemPropertyFilter {
            path: vec!["rank".into()],
            operator: ItemPropertyOperator::Lte,
            value: ItemScalar::Integer(bound),
        });
    }
    let req = ItemQueryPageRequest {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["work".into(), "featured".into()],
                properties,
            }
            .into(),
            order: vec![ItemQueryOrder::Shuffle { seed: 42 }],
        },
        after: String::new(),
        limit: 128,
        paths: vec![],
    };

    // Confirm resolved PG SQL fences every extra EXISTS witness in simple_owners.
    let normalized = req.query.normalized().unwrap();
    let tx = pg.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve_for_query(&tx, &key, &normalized)
        .await
        .unwrap();
    let (select, _) =
        page::selection(&input, &key, &req, &normalized, DbBackend::Postgres).unwrap();
    tx.rollback().await.unwrap();
    let (sql, _) = select.build(PostgresQueryBuilder);
    let exists_count = sql.matches("EXISTS(").count();
    assert!(exists_count >= 13, "expected high-fanout EXISTS: {sql}");
    assert_eq!(
        sql.matches(") = TRUE").count(),
        exists_count,
        "all high-fanout simple-owner EXISTS must be fenced on PG: {sql}"
    );

    // Execute on both PG 18 and SQLite and assert identical totals & matched titles.
    let pg_page = pg.item_query_page(&key, &req).await.unwrap();
    let sq_page = sqlite.item_query_page(&key, &req).await.unwrap();
    assert_eq!(pg_page.total, sq_page.total);
    assert!(pg_page.total > 0);
    let mut pg_titles: Vec<_> = pg_page
        .page
        .entries
        .iter()
        .map(|e| e.item.title.clone())
        .collect();
    let mut sq_titles: Vec<_> = sq_page
        .page
        .entries
        .iter()
        .map(|e| e.item.title.clone())
        .collect();
    pg_titles.sort();
    sq_titles.sort();
    assert_eq!(pg_titles, sq_titles);
    assert_eq!(show_plan_cache_mode(pg.connection()).await, "auto");

    sqlite.close().await.unwrap();
    pg.close().await.unwrap();
}
