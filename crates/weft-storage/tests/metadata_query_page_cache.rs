//! Real-store boundaries for reusable matching identities and oversized sets.
#![cfg(not(target_arch = "wasm32"))]
use md5::{Digest, Md5};
use serde_json::json;
use weft_storage::{Store, items::*};

fn create(name: &str, types: &[&str], properties: serde_json::Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn request(lower: i64, seed: u64) -> ItemQueryPageRequest {
    ItemQueryPageRequest {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["work".into()],
                properties: vec![ItemPropertyFilter {
                    path: vec!["rank".into()],
                    operator: ItemPropertyOperator::Gte,
                    value: ItemScalar::Integer(lower),
                }],
            }
            .into(),
            order: vec![ItemQueryOrder::Shuffle { seed }],
        },
        after: String::new(),
        limit: 128,
        paths: vec![vec!["rank".into()]],
    }
}

fn shuffled(ids: &[String], seed: u64) -> Vec<String> {
    let mut ids = ids.to_vec();
    ids.sort_by_cached_key(|id| {
        (
            Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}")),
            id.clone(),
        )
    });
    ids
}

async fn contract(url: &str) {
    let store = Store::open(url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "page-cache-boundary".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    store
        .item_mutate(
            &key,
            "definition",
            None,
            &[create(
                "rank",
                &[PROPERTY_SCHEMA_TYPE],
                json!({"definition":ItemPropertyDefinition {
                    name:"rank".into(), value_index:true,
                    value_type:ItemSchemaValueType::Integer,
                    cardinality:ItemSchemaCardinality::One,ref_types:vec![],
                }}),
            )],
        )
        .await
        .unwrap();
    let mut ids = Vec::new();
    for start in (0..4097).step_by(128) {
        let end = (start + 128).min(4097);
        let mutations = (start..end)
            .map(|index| create(&format!("work-{index}"), &["work"], json!({"rank":index})))
            .collect::<Vec<_>>();
        let applied = store
            .item_mutate(&key, &format!("batch-{start}"), None, &mutations)
            .await
            .unwrap();
        ids.extend(
            (start..end).map(|index| applied.created_items[&format!("work-{index}")].clone()),
        );
    }
    // The bound counts complete unique owners, not raw multi-value witnesses.
    // Cross it by one and walk every page twice, including a terminal empty page.
    for members in [4095, 4096, 4097] {
        let lower = 4097 - members;
        let expected = shuffled(&ids[lower..], 7);
        for _ in 0..2 {
            let mut request = request(lower as i64, 7);
            let mut seen = Vec::new();
            loop {
                let result = store.item_query_page(&key, &request).await.unwrap();
                assert_eq!(result.total, members as u64);
                for properties in &result.properties {
                    assert!(
                        properties.values[0]
                            .value
                            .as_ref()
                            .unwrap()
                            .as_i64()
                            .unwrap()
                            >= lower as i64
                    );
                }
                if result.page.entries.is_empty() {
                    assert_eq!(request.after, result.page.through);
                    assert!(!result.page.has_more);
                    break;
                }
                seen.extend(
                    result
                        .page
                        .entries
                        .iter()
                        .map(|entry| entry.item.id.clone()),
                );
                assert_eq!(result.page.has_more, seen.len() < members);
                request.after = result.page.through;
            }
            assert_eq!(seen, expected);
        }
    }
    // More query identities than the resident bound must only cause recomputation.
    for lower in (1..=12).chain([1, 7]) {
        let result = store
            .item_query_page(&key, &request(lower as i64, 7))
            .await
            .unwrap();
        assert_eq!(result.total, (4097 - lower) as u64);
        assert_eq!(
            result
                .page
                .entries
                .iter()
                .map(|entry| entry.item.id.clone())
                .collect::<Vec<_>>(),
            shuffled(&ids[lower..], 7)[..128]
        );
    }
    // A second Store has an independent cache and connection pool. Its committed
    // mutation must invalidate a formerly cached Current result in the first.
    let writer = Store::open_existing(url).await.unwrap();
    writer
        .item_mutate(
            &key,
            "external-write",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(ids[1].clone()),
                key: "rank".into(),
                value: Some(json!(-1)),
            }],
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let changed = store.item_query_page(&key, &request(1, 7)).await.unwrap();
    assert_eq!(changed.total, 4095);
    assert_eq!(
        changed
            .page
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>(),
        shuffled(&ids[2..], 7)[..128]
    );
    store.close().await.unwrap();
    let reopened = Store::open_existing(url).await.unwrap();
    assert_eq!(
        reopened
            .item_query_page(&key, &request(1, 7))
            .await
            .unwrap(),
        changed
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_complete_sets_cache_boundaries_and_external_commits() {
    let directory = tempfile::tempdir().unwrap();
    contract(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("cache.sqlite").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_complete_sets_cache_boundaries_and_external_commits() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    contract(&url).await;
}
