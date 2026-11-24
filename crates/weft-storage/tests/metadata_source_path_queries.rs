//! Both native backends run the identical source namespace/occurrence contract.
#![cfg(not(target_arch = "wasm32"))]

#[path = "item_support/physical.rs"]
mod physical;
pub mod source_path_support;
use weft_storage::{Store, items::*};

#[tokio::test]
async fn sqlite_source_path_children_lookup_and_retained_closure() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    source_path_support::all(&store).await;
    source_path_support::retained_closure(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_source_directory_hash_lookup_retained_and_capacity() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    source_path_support::hash_lookup(&store).await;
    source_path_support::hash_retained(&store).await;
    source_path_support::hash_capacity(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_source_candidates_probe_hash_or_namespace_before_unit_selection() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let f = source_path_support::seed(&store, "candidate-plan").await;
    let hash = source_path_support::directory_hash(&f, "namespace-a", &[], "abc");
    let namespace = f.request(Some(f.position("namespace-a", &[])));
    let prefix = ItemSourceChildrenRequest {
        identity: Some(ItemSourceChildIdentity::DirectoryPrefix {
            value_prefix: "absent".into(),
            component_path: vec!["directory_components".into()],
        }),
        limit: 128,
        ..namespace.clone()
    };
    let absent = source_path_support::directory_hash(&f, "namespace-a", &[], "absent");
    let miss = store
        .item_source_children_explain(&f.key, &absent)
        .await
        .unwrap();
    assert!(
        miss.iter()
            .any(|line| line.contains("SEARCH hash_route USING PRIMARY KEY")
                && line.contains("address=?")),
        "{miss:#?}"
    );
    for (request, alias, index, keys) in [
        (
            &hash,
            "component_value",
            "USING PRIMARY KEY",
            &["space_id=?", "path_id=?", "value_key=?", "owner_kind=?"][..],
        ),
        (
            &namespace,
            "namespace_e0",
            "weft_item_parents",
            &["space_id=?", "child_key=?", "relation_id=?", "alive=?"][..],
        ),
        (
            &prefix,
            "namespace_e0",
            "weft_item_parents",
            &["space_id=?", "child_key=?", "relation_id=?", "alive=?"][..],
        ),
    ] {
        let plan = store
            .item_source_children_explain(&f.key, request)
            .await
            .unwrap();
        let probe = plan
            .iter()
            .find(|line| line.contains(&format!("SEARCH {alias} ")))
            .expect("candidate index probe");
        assert!(probe.contains(index), "{plan:#?}");
        for key in keys {
            assert!(probe.contains(key), "missing {key}: {plan:#?}");
        }
        for alias in ["path_unit", "source_path_t0"] {
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains(&format!("SCAN {alias}"))),
                "{plan:#?}"
            );
            for probe in plan
                .iter()
                .filter(|line| line.contains(&format!("SEARCH {alias} ")))
            {
                assert!(
                    probe.contains("item_id=?") || probe.contains("rowid=?"),
                    "known candidates must use exact Item probes: {plan:#?}"
                );
            }
        }
        for relation in ["source_qualified", "source_live"] {
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains(&format!("MATERIALIZE {relation}"))),
                "qualification must follow a known Source UUID: {plan:#?}"
            );
        }
    }
    assert!(
        store
            .item_source_children(
                &f.key,
                &source_path_support::directory_hash(&f, "namespace-a", &[], "absent")
            )
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        store
            .item_source_children(&f.key, &prefix)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_source_path_children_lookup_and_retained_closure() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    source_path_support::all(&store).await;
    source_path_support::retained_closure(&store).await;
    source_path_support::hash_lookup(&store).await;
    source_path_support::hash_retained(&store).await;
    source_path_support::hash_capacity(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_source_path_reopen_preserves_retained_cursor_and_identity() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("source-path.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    let f = source_path_support::seed(&store, "reopen").await;
    let input = store
        .item_retain_current(&f.key, "reopen-generation")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let request = f.request(Some(f.position("namespace-a", &["abc"])));
    let first = store
        .item_source_children_at(&f.key, &point, &request)
        .await
        .unwrap();
    let resume = ItemSourceChildrenRequest {
        after: first.through,
        ..request
    };
    let before = store
        .item_source_children_at(&f.key, &point, &resume)
        .await
        .unwrap();
    let hash = source_path_support::directory_hash(&f, "namespace-a", &[], "abc");
    let hash_before = store
        .item_source_children_at(&f.key, &point, &hash)
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(
        store
            .item_source_children_at(&f.key, &point, &resume)
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        store
            .item_source_children_at(&f.key, &point, &hash)
            .await
            .unwrap(),
        hash_before
    );
    store.item_release_retained(&input).await.unwrap();
    store.close().await.unwrap();
}
