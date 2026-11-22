//! Native backends run the same bounded production-selection fixtures.
#![cfg(not(target_arch = "wasm32"))]

#[path = "item_support/physical.rs"]
mod physical;
mod selection_support;
use weft_storage::{Store, items::*};

#[tokio::test]
async fn sqlite_selected_groups_members_counts_and_assertions() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    selection_support::all(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_selected_groups_members_counts_and_assertions() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    selection_support::all(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_selection_reopen_admission_and_raw_limits() {
    use selection_support::*;
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("selection.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    let key = space("reopen");
    let request = groups(
        scope("work"),
        property(DateSourceSelector::Unit, "category"),
        1,
    );
    assert!(matches!(
        store.item_selection_groups(&key, &request).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("category"),
                create("a", "work", serde_json::json!({"category": "A"})),
                create("b", "work", serde_json::json!({"category": "B"})),
            ],
        )
        .await
        .unwrap();
    let first = store.item_selection_groups(&key, &request).await.unwrap();
    let resume = ItemGroupRequest {
        after: first.through,
        ..request.clone()
    };
    let before = store.item_selection_groups(&key, &resume).await.unwrap();
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(
        store.item_selection_groups(&key, &resume).await.unwrap(),
        before
    );
    for limit in [0, 129] {
        assert!(matches!(
            store
                .item_selection_groups(
                    &key,
                    &ItemGroupRequest {
                        limit,
                        ..request.clone()
                    }
                )
                .await,
            Err(ItemError::InvalidPage)
        ));
    }
    let mut excessive = request.clone();
    excessive.scope.groups = vec![
        ItemGroupConstraint {
            selector: request.selector.clone(),
            key: scalar("A")
        };
        9
    ];
    assert!(matches!(
        store.item_selection_groups(&key, &excessive).await,
        Err(ItemError::InvalidPage)
    ));
    let mut repeated = members(scope("work"), 1);
    repeated.scope.unit_predicate = ItemPredicate::Ids {
        ids: vec![uuid::Uuid::now_v7().to_string(); 129],
    };
    assert!(matches!(
        store.item_selection_members(&key, &repeated).await,
        Err(ItemError::InvalidPage)
    ));
    let mut too_deep = ItemPredicate::default();
    for _ in 0..9 {
        too_deep = ItemPredicate::Not {
            predicate: Box::new(too_deep),
        };
    }
    repeated.scope.unit_predicate = too_deep;
    assert!(matches!(
        store.item_selection_members(&key, &repeated).await,
        Err(ItemError::InvalidPage)
    ));
    store.close().await.unwrap();
}
