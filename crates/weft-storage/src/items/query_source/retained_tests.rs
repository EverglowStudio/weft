//! Real-store coverage of snapshot-local physical routing on both backends.
use super::{QuerySource, QueryTable};
use crate::{
    Store,
    items::{graph_queries::DateOrdering, *},
};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, Query, TableRef},
};
use serde_json::json;

async fn assert_source(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    uses_history: bool,
) {
    let tx = store.item_query_snapshot().await.unwrap();
    let source = QuerySource::resolve(&tx, key, point).await.unwrap();
    assert_eq!(source.uses_history(), uses_history);
    match point {
        ItemReadPoint::Retained(input) => {
            assert_eq!(source.input.as_ref(), Some(input));
            assert_eq!(source.version(), &input.version);
        }
        ItemReadPoint::Current => assert!(source.input.is_none()),
    }
    let current = QuerySource::resolve(&tx, key, &ItemReadPoint::Current)
        .await
        .unwrap();
    for table in QueryTable::ALL {
        for (actual, expected) in [
            (source.table(table), current.table(table)),
            (source.table_as(table, "r"), current.table_as(table, "r")),
        ] {
            if uses_history && table == QueryTable::Item {
                let select = Query::select()
                    .expr(Expr::val(1))
                    .from(actual.clone())
                    .to_owned();
                let sql = tx.get_database_backend().build(&select).sql;
                // Stable owner keys must remain directly searchable. Nullable
                // payloads must still select the historical row, including NULL.
                assert!(sql.contains("\"retained_current\".\"local_id\" AS \"local_id\""));
                assert!(!sql.contains("\"retained_history\".\"local_id\""));
                for column in ["title", "file_hash", "file_size", "media_type", "body_ref"] {
                    assert!(sql.contains(&format!("ELSE \"retained_history\".\"{column}\"")));
                }
            }
            if uses_history {
                assert!(matches!(actual, TableRef::SubQuery(..)), "{table:?}");
            } else {
                assert_eq!(actual, expected, "{table:?}");
            }
        }
    }

    // A direct Item FROM isolates Time's separate scalar/join choice.
    let mut ordered = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(QueryTable::Item.name()), Alias::new("i"))
        .to_owned();
    let mut current_ordered = ordered.clone();
    let ordering = DateOrdering::new(query.clone(), "route".into(), "").unwrap();
    let backend = tx.get_database_backend();
    ordering.apply(&source, &mut ordered, key, backend).unwrap();
    ordering
        .apply(&current, &mut current_ordered, key, backend)
        .unwrap();
    assert_eq!(ordered == current_ordered, !uses_history);
    assert_eq!(
        backend
            .build(&ordered)
            .sql
            .contains("weft_item_eav_date_history"),
        uses_history
    );
    tx.commit().await.unwrap();
}

async fn contract(store: &Store) {
    let key = ItemSpaceKey {
        app_id: "retained-equal-version".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let create = |name: &str, kind: &str, properties| ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    };
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create(
                    "rank-index",
                    PROPERTY_SCHEMA_TYPE,
                    json!({"definition": ItemPropertyDefinition {
                        name: "rank".into(),
                        value_index: true,
                        value_type: ItemSchemaValueType::Any,
                        cardinality: ItemSchemaCardinality::One,
                        ref_types: vec![],
                    }}),
                ),
                create("a", "work", json!({"rank": 1})),
                create("b", "work", json!({"rank": 2, "raw": "old-b"})),
                create("c", "work", json!({})),
            ],
        )
        .await
        .unwrap();
    let input = store.item_retain_current(&key, "published").await.unwrap();
    let sibling = store.item_retain_existing(&input, "reader").await.unwrap();
    assert_eq!(input.version, ItemReadVersion::from(&seed.state));
    assert_eq!(sibling.version, input.version);
    assert_ne!(sibling.retention_id, input.retention_id);
    let point = ItemReadPoint::Retained(input.clone());
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["work".into()],
            properties: vec![],
        }
        .into(),
        order: vec![
            ItemQueryOrder::Time {
                path: vec!["rank".into()],
                direction: ItemSortDirection::Asc,
            },
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            },
        ],
    };
    assert_source(store, &key, &point, &query, false).await;
    let first = store
        .item_query_at(&key, &point, &query, "", 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].item.title, "a");
    assert!(first.has_more);
    for other in [
        ItemReadPoint::Retained(sibling.clone()),
        ItemReadPoint::Current,
    ] {
        assert_source(store, &key, &other, &query, false).await;
        let other_first = store
            .item_query_at(&key, &other, &query, "", 1)
            .await
            .unwrap();
        assert_eq!(other_first.entries, first.entries);
        assert_eq!(other_first.has_more, first.has_more);
        assert_ne!(other_first.through, first.through);
        for (target, cursor) in [(&other, &first.through), (&point, &other_first.through)] {
            assert_eq!(
                store.item_query_at(&key, target, &query, cursor, 1).await,
                Err(ItemError::InvalidPage)
            );
        }
    }

    // Equal heads must never bypass owner, database or epoch validation.
    let released = store
        .item_retain_existing(&input, "released")
        .await
        .unwrap();
    store.item_release_retained(&released).await.unwrap();
    let mut wrong_database = input.clone();
    wrong_database.database_id = format!("owner-{}", uuid::Uuid::now_v7());
    let mut wrong_epoch = input.clone();
    wrong_epoch.version.epoch = uuid::Uuid::now_v7().to_string();
    let mut absent_owner = input.clone();
    absent_owner.retention_id = uuid::Uuid::now_v7().to_string();
    let tx = store.item_query_snapshot().await.unwrap();
    assert_eq!(
        super::retained_inputs::current_version(&tx, &key)
            .await
            .unwrap(),
        input.version
    );
    for (invalid, expected) in [
        (released, ItemError::StaleVersion),
        (wrong_database, ItemError::InvalidVersion),
        (wrong_epoch, ItemError::StaleVersion),
        (absent_owner, ItemError::StaleVersion),
    ] {
        assert_eq!(invalid.version.change_head, input.version.change_head);
        assert_eq!(
            QuerySource::resolve(&tx, &key, &ItemReadPoint::Retained(invalid))
                .await
                .unwrap_err(),
            expected
        );
    }
    tx.rollback().await.unwrap();

    let second = store
        .item_query_at(&key, &point, &query, &first.through, 1)
        .await
        .unwrap();
    assert_eq!(second.entries[0].item.title, "b");
    let all = store
        .item_query_at(&key, &point, &query, "", 128)
        .await
        .unwrap();
    assert_eq!(all.entries.len(), 3);
    assert!(!all.has_more);
    let id = &seed.created_items["b"];
    let old = store.item_get_at(&key, &point, id).await.unwrap().unwrap();
    let changed = store
        .item_mutate(
            &key,
            "title-only",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: "z-b".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(changed.state.epoch, input.version.epoch);
    assert!(changed.state.change_head > input.version.change_head);
    assert_eq!(changed.state.item_count, seed.state.item_count);
    assert_eq!(changed.state.edge_count, seed.state.edge_count);

    assert_source(store, &key, &point, &query, true).await;
    assert_source(store, &key, &ItemReadPoint::Current, &query, false).await;
    for (after, limit, expected) in [
        ("", 1, &first),
        (&first.through, 1, &second),
        ("", 128, &all),
    ] {
        assert_eq!(
            &store
                .item_query_at(&key, &point, &query, after, limit)
                .await
                .unwrap(),
            expected
        );
    }
    assert_eq!(
        store.item_summary_at(&key, &point, id).await.unwrap(),
        Some(old.summary.clone())
    );
    assert_eq!(
        store.item_get_at(&key, &point, id).await.unwrap(),
        Some(old)
    );
    assert_eq!(
        store
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "z-b"
    );
    assert_ne!(
        store
            .item_query(&key, &query, "", 128)
            .await
            .unwrap()
            .entries,
        all.entries
    );
    store.item_release_retained(&input).await.unwrap();
    store.item_release_retained(&sibling).await.unwrap();
}

#[tokio::test]
async fn sqlite_equal_version_retained_source_preserves_identity_and_history() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_equal_version_retained_source_preserves_identity_and_history() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}
