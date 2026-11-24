use super::*;
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};

// Read actual projection intervals only from this fixture's space. Dictionary
// paths are canonical JSON text; Time keys and the row-count marker are bigint.
async fn values(store: &Store, key: &ItemSpaceKey, table: &str, path: &str) -> Vec<(i64, i64)> {
    let col = |alias: &str, name: &str| Expr::col((Alias::new(alias), Alias::new(name)));
    let value = match table {
        "weft_item_eav_date" => col("p", "time_key"),
        "weft_item_eav_int" => Expr::val(1_i64).cast_as("bigint"),
        _ => unreachable!("unexpected projection table"),
    };
    let query = Query::select()
        .expr(col("p", "owner_kind"))
        .expr_as(value, Alias::new("v"))
        .from_as(Alias::new(table), Alias::new("p"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_path"),
            Alias::new("d"),
            Cond::all()
                .add(col("d", "space_id").eq(col("p", "space_id")))
                .add(col("d", "path_id").eq(col("p", "path_id"))),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_space_key"),
            Alias::new("s"),
            col("s", "space_id").eq(col("p", "space_id")),
        )
        .and_where(col("s", "app_id").eq(&key.app_id))
        .and_where(col("s", "workspace_id").eq(&key.workspace_id))
        .and_where(col("d", "path").eq(path))
        .order_by_expr(col("p", "owner_kind"), Order::Asc)
        .order_by(Alias::new("v"), Order::Asc)
        .to_owned();
    store
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "owner_kind").unwrap(),
                row.try_get("", "v").unwrap(),
            )
        })
        .collect()
}

fn matching(path: &[&str], value: ItemScalar, edge_from: Option<&str>) -> ItemQuery {
    let filter = ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: path.iter().map(|s| (*s).into()).collect(),
            operator: ItemPropertyOperator::Eq,
            value,
        }],
    };
    match edge_from {
        None => ItemQuery {
            scope: ItemQueryScope::All,
            predicate: filter.into(),
            order: vec![],
        },
        Some(id) => ItemQuery {
            scope: ItemQueryScope::Children {
                parent: id.into(),
                relation: "binds".into(),
            },
            predicate: ItemPredicate::ScopeEdge {
                predicate: filter.into(),
            },
            order: vec![],
        },
    }
}

#[tokio::test]
async fn pure_enable_preserves_existing_values_and_updates_overlapping_owners() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    additive_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_pure_enable_preserves_existing_values_and_updates_overlapping_owners() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    additive_contract(&store).await;
    store.close().await.unwrap();
}

async fn additive_contract(store: &Store) {
    let key = space();
    let facts = json!({"nested":{"names":["shared","shared"],"ticks":[4,-7,4]}});
    let made = mutate(
        store,
        &key,
        "seed",
        &[
            schema(
                "facts",
                PROPERTY_SCHEMA_TYPE,
                property("facts", "object", false),
            ),
            schema(
                "stable",
                PROPERTY_SCHEMA_TYPE,
                property("stable", "integer", true),
            ),
            create("one", &[], json!({"facts":facts,"stable":31})),
            create(
                "overlap",
                &[],
                json!({"facts":{"nested":{"names":["before"]}}}),
            ),
        ],
    )
    .await;
    let one = &made.created_items["one"];
    let overlap = &made.created_items["overlap"];
    let mut edge = link("edge", one, overlap, "binds");
    if let ItemMutation::Link { properties, .. } = &mut edge {
        *properties = serde_json::from_value(json!({"facts":facts,"stable":42})).unwrap();
    }
    mutate(store, &key, "edge", &[edge]).await;
    let stable = r#"["stable"]"#;
    let prop = values(store, &key, "weft_item_eav_int", stable).await;
    let time = values(store, &key, "weft_item_eav_date", stable).await;
    assert_eq!(prop.iter().map(|r| r.0).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(time.iter().map(|r| r.1).collect::<Vec<_>>(), [31, 42]);
    let edits = [
        set(
            &made.created_items["facts"],
            SCHEMA_DEFINITION_PROPERTY,
            property("facts", "object", true),
        ),
        set(overlap, "facts", json!({"nested":{"names":["after"]}})),
    ];
    mutate(store, &key, "enable", &edits).await;
    assert!(
        mutate(store, &key, "enable", &edits)
            .await
            .receipt
            .duplicate
    );
    assert_eq!(values(store, &key, "weft_item_eav_int", stable).await, prop);
    assert_eq!(
        values(store, &key, "weft_item_eav_date", stable).await,
        time
    );
    for (parent, id, kept) in [(None, one, 31), (Some(one.as_str()), overlap, 42)] {
        let q = matching(
            &["facts", "nested", "names"],
            ItemScalar::String("shared".into()),
            parent,
        );
        let rows = store.item_query(&key, &q, "", 8).await.unwrap().entries;
        assert_eq!(rows.len(), 1);
        assert_eq!(&rows[0].item.id, id);
        let q = matching(&["stable"], ItemScalar::Integer(kept), parent);
        let prior = store.item_query(&key, &q, "", 8).await.unwrap().entries;
        assert_eq!(prior.len(), 1);
        assert_eq!(&prior[0].item.id, id);
    }
    for (word, count) in [("before", 0), ("after", 1)] {
        let q = matching(
            &["facts", "nested", "names"],
            ItemScalar::String(word.into()),
            None,
        );
        let rows = store.item_query(&key, &q, "", 8).await.unwrap().entries;
        assert_eq!(rows.len(), count);
        if count == 1 {
            assert_eq!(&rows[0].item.id, overlap);
        }
    }
    let ticks = r#"["facts","nested","ticks"]"#;
    assert_eq!(
        values(store, &key, "weft_item_eav_date", ticks).await,
        [(0, -7), (1, -7)]
    );
    assert_eq!(
        values(store, &key, "weft_item_eav_int", ticks).await,
        [(0, 1), (0, 1), (1, 1), (1, 1)]
    );
}
