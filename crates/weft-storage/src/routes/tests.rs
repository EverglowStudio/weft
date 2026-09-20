use super::*;
use crate::{Store, StoreError};

fn catalog() -> RouteCatalog {
    RouteCatalog {
        direct_enabled: false,
        subscriptions: vec![RouteSubscription {
            id: "subscription".into(),
            url: "https://fixture.invalid/subscription".into(),
            revision: "subscription-r1".into(),
        }],
        nodes: vec![RouteNode {
            id: "node-1".into(),
            subscription_id: "subscription".into(),
            name: "Fixture node".into(),
            revision: "node-r1".into(),
            mixed_port: 19001,
            enabled: true,
            trojan: TrojanNode {
                server: "proxy.invalid".into(),
                port: 443,
                password: "synthetic-password".into(),
                sni: Some("proxy.invalid".into()),
                skip_cert_verify: true,
                udp: false,
                alpn: vec![],
            },
        }],
        pools: vec![RoutePool {
            id: "fixture-pool".into(),
            node_ids: vec!["node-1".into()],
            selected_node: "node-1".into(),
        }],
    }
}

#[tokio::test]
async fn candidate_nodes_pool_selection_and_generation_survive_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("routes.sqlite").display()
    );
    durable_candidate_contract(&url).await;
}

// SQLite and the opt-in PG test execute the same durable state transitions.
async fn durable_candidate_contract(url: &str) {
    let store = Store::open(url).await.unwrap();
    let initial = store.route_catalog().await.unwrap();
    assert!(initial.active == RouteCatalog::default());
    assert!(initial.candidate.is_none());
    assert_eq!(initial.generation, 0, "requires a fresh isolated database");
    store.route_stage_catalog(catalog()).await.unwrap();
    let state = store.route_catalog().await.unwrap();
    assert!(state.active.nodes.is_empty());
    assert!(state.candidate.as_ref() == Some(&catalog()));
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    let expected = store.route_reserve_generation().await.unwrap();
    let state = store.route_activate_catalog(&expected).await.unwrap();
    assert!(state.active == catalog());
    assert_eq!(state.generation, 1);
    assert!(state.candidate.is_none());
    store
        .route_claim_attempt("provider", "durable-request", 2)
        .await
        .unwrap();
    let mut candidate = catalog();
    candidate.nodes[0].revision = "unready-node-r2".into();
    store.route_stage_catalog(candidate.clone()).await.unwrap();
    // A failed readiness attempt reserves a generation, but never promotes it.
    let unready = store.route_reserve_generation().await.unwrap();
    assert!(unready.active == catalog());
    assert!(unready.candidate == Some(candidate.clone()));
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    let observer = Store::open(url).await.unwrap();
    let reopened = observer.route_catalog().await.unwrap();
    assert!(reopened == unready);
    assert_eq!(
        store
            .route_claim_attempt("provider", "durable-request", 2)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    let mut replacement = candidate.clone();
    replacement.nodes[0].revision = "unready-node-r3".into();
    store
        .route_stage_catalog(replacement.clone())
        .await
        .unwrap();
    assert!(matches!(
        store.route_activate_catalog(&unready).await,
        Err(RouteStoreError::Invalid)
    ));
    let unchanged = observer.route_catalog().await.unwrap();
    assert!(unchanged.active == catalog());
    assert!(unchanged.candidate == Some(replacement));
    store.route_set_enabled("node-1", false).await.unwrap();
    let disabled = observer.route_catalog().await.unwrap();
    assert!(!disabled.active.nodes[0].enabled);
    assert!(!disabled.candidate.as_ref().unwrap().nodes[0].enabled);
    // An explicit restore of last-good is a new candidate, never a business replay.
    store
        .route_stage_catalog(disabled.active.clone())
        .await
        .unwrap();
    let restored = store.route_reserve_generation().await.unwrap();
    store.route_activate_catalog(&restored).await.unwrap();
    observer.close().await.unwrap();
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    let state = store.route_catalog().await.unwrap();
    assert!(!state.active.nodes[0].enabled);
    assert_eq!(state.active.pools[0].selected_node, "node-1");
    assert!(state.active.nodes[0].trojan.skip_cert_verify);
    let state = store.route_reserve_generation().await.unwrap();
    assert_eq!(
        store
            .route_activate_catalog(&state)
            .await
            .unwrap()
            .generation,
        restored.generation + 1
    );
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL database named weft_p06_*; run alone"]
async fn postgres_durable_candidate_last_good_and_attempt_fencing() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PG URL required");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    assert!(
        !url.contains('#'),
        "isolated PG URL must not contain a fragment"
    );
    let (base, query) = url.split_once('?').unwrap_or((&url, ""));
    assert!(
        query.is_empty()
            || [
                "sslmode=disable",
                "sslmode=require",
                "sslmode=verify-ca",
                "sslmode=verify-full"
            ]
            .contains(&query),
        "isolated URL may only set sslmode"
    );
    let database = base.rsplit('/').next().unwrap_or("");
    assert!(
        database.starts_with("weft_p06_")
            && database.len() > "weft_p06_".len()
            && database
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'),
        "dedicated weft_p06_* database required"
    );
    Store::migrate(&url).await.unwrap();
    durable_candidate_contract(&url).await;
}

#[tokio::test]
async fn attempt_fence_is_persistent_and_does_not_roll_back_on_release() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("routes.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    store
        .route_claim_attempt("provider", "request", 2)
        .await
        .unwrap();
    assert_eq!(
        store.route_claim_attempt("provider", "request", 1).await,
        Err(RouteStoreError::StaleAttempt)
    );
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    assert_eq!(
        store.route_claim_attempt("provider", "request", 2).await,
        Err(RouteStoreError::StaleAttempt)
    );
    store
        .route_claim_attempt("provider", "request", 3)
        .await
        .unwrap();
    store
        .route_claim_attempt("another-provider", "request", 1)
        .await
        .unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn disable_updates_active_and_candidate_and_invalid_candidate_is_atomic() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let state = store.route_reserve_generation().await.unwrap();
    store.route_activate_catalog(&state).await.unwrap();
    let mut next = catalog();
    next.nodes[0].revision = "node-r2".into();
    store.route_stage_catalog(next).await.unwrap();
    let state = store.route_set_enabled("node-1", false).await.unwrap();
    assert!(!state.active.nodes[0].enabled);
    assert!(!state.candidate.as_ref().unwrap().nodes[0].enabled);
    let mut invalid = catalog();
    invalid.pools[0].selected_node = "missing".into();
    assert_eq!(
        store.route_stage_catalog(invalid).await,
        Err(RouteStoreError::Invalid)
    );
    assert_eq!(
        store
            .route_catalog()
            .await
            .unwrap()
            .candidate
            .unwrap()
            .nodes[0]
            .revision,
        "node-r2"
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn process_generations_are_durable_without_promoting_a_candidate() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("generations.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let first = store.route_reserve_generation().await.unwrap();
    let second = store.route_reserve_generation().await.unwrap();
    assert!(first.active == RouteCatalog::default());
    assert!(second.active == first.active);
    assert!(second.candidate == first.candidate);
    assert_eq!(second.generation, first.generation + 1);
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let third = store.route_reserve_generation().await.unwrap();
    assert_eq!(third.generation, second.generation + 1);
    assert!(third.active == first.active);
    assert!(third.candidate == first.candidate);
    store.close().await.unwrap();
}

#[tokio::test]
async fn readiness_commit_rejects_a_replaced_candidate_without_losing_last_good() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let first = store.route_reserve_generation().await.unwrap();
    let good = store.route_activate_catalog(&first).await.unwrap();
    let mut candidate = catalog();
    candidate.nodes[0].revision = "node-r2".into();
    store.route_stage_catalog(candidate.clone()).await.unwrap();
    let validated = store.route_catalog().await.unwrap();
    candidate.nodes[0].revision = "node-r3".into();
    store.route_stage_catalog(candidate.clone()).await.unwrap();
    assert!(matches!(
        store.route_activate_catalog(&validated).await,
        Err(RouteStoreError::Invalid)
    ));
    let persisted = store.route_catalog().await.unwrap();
    assert!(persisted.active == good.active);
    assert!(persisted.candidate == Some(candidate));
    assert_eq!(persisted.generation, good.generation);
    store.close().await.unwrap();
}

#[tokio::test]
async fn root_three_is_rejected_without_migration() {
    use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("old.sqlite").display());
    let store = Store::open(&url).await.unwrap();
    let row = crate::entities::metadata::Entity::find_by_id(1)
        .one(store.connection())
        .await
        .unwrap()
        .unwrap();
    let mut row = row.into_active_model();
    row.schema_version = Set(3);
    row.update(store.connection()).await.unwrap();
    store.close().await.unwrap();
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
}
