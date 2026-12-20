use super::*;
use crate::fixture_store;
use weft_storage::{Store, StoreError};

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
    let store = fixture_store::open(url).await.unwrap();
    let initial = store.route_catalog().await.unwrap();
    assert!(initial.active == RouteCatalog::default());
    assert!(initial.candidate.is_none());
    assert_eq!(initial.generation, 0, "requires a fresh isolated database");
    store.route_stage_catalog(catalog()).await.unwrap();
    let state = store.route_catalog().await.unwrap();
    assert!(state.active.nodes.is_empty());
    assert!(state.candidate.as_ref() == Some(&catalog()));
    store.close().await.unwrap();
    let store = fixture_store::open(url).await.unwrap();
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
    let store = fixture_store::open(url).await.unwrap();
    let observer = fixture_store::open(url).await.unwrap();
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
    let store = fixture_store::open(url).await.unwrap();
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
    let store = fixture_store::open(&url).await.unwrap();
    store
        .route_claim_attempt("provider", "request", 2)
        .await
        .unwrap();
    assert_eq!(
        store.route_claim_attempt("provider", "request", 1).await,
        Err(RouteStoreError::StaleAttempt)
    );
    store.close().await.unwrap();
    let store = fixture_store::open(&url).await.unwrap();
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
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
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
    let store = fixture_store::open(&url).await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let first = store.route_reserve_generation().await.unwrap();
    let second = store.route_reserve_generation().await.unwrap();
    assert!(first.active == RouteCatalog::default());
    assert!(second.active == first.active);
    assert!(second.candidate == first.candidate);
    assert_eq!(second.generation, first.generation + 1);
    store.close().await.unwrap();
    let store = fixture_store::open(&url).await.unwrap();
    let third = store.route_reserve_generation().await.unwrap();
    assert_eq!(third.generation, second.generation + 1);
    assert!(third.active == first.active);
    assert!(third.candidate == first.candidate);
    store.close().await.unwrap();
}

#[tokio::test]
async fn readiness_commit_rejects_a_replaced_candidate_without_losing_last_good() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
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
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query},
    };
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("old.sqlite").display());
    let store = fixture_store::open(&url).await.unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 3),
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(matches!(
        fixture_store::open(&url).await,
        Err(StoreError::Schema)
    ));
}

use sea_orm::{
    ActiveModelTrait as _, DatabaseTransaction, DbErr, EntityTrait as _, IntoActiveModel as _,
    RuntimeErr, Set, SqliteTransactionMode, SqlxError, SqlxSqliteError, TransactionOptions,
    TransactionTrait as _,
};
use std::{cell::RefCell, future::Future, task::Poll};
use tokio::sync::oneshot;

struct CatalogReadGate {
    reached: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

tokio::task_local! {
    // Scoped to one real operation future, never shared between parallel tests.
    static CATALOG_READ_GATE: RefCell<Option<CatalogReadGate>>;
}

// The production module calls this only in native unit-test builds, after the
// real SELECT and before decode/update. No row, error, transaction or SQL is replaced.
pub(super) async fn catalog_read_checkpoint() {
    if let Some(gate) = CATALOG_READ_GATE.try_with(RefCell::take).ok().flatten() {
        gate.reached.send(()).expect("catalog read receiver");
        gate.resume.await.expect("catalog read release");
    }
}

async fn sqlite_writer(store: &Store) -> Result<DatabaseTransaction, DbErr> {
    store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
}

fn sqlite_writer_busy(error: &DbErr) -> bool {
    match error {
        DbErr::Query(RuntimeErr::SqlxError(error)) => match error.as_ref() {
            SqlxError::Database(database)
                if database.try_downcast_ref::<SqlxSqliteError>().is_some() =>
            {
                database
                    .code()
                    .and_then(|code| code.parse::<u32>().ok())
                    .is_some_and(|code| code & 0xff == 5)
            }
            _ => false,
        },
        _ => false,
    }
}

async fn after_competing_writer(
    other: &Store,
    writer: DatabaseTransaction,
    operation: impl Future<Output = Result<RouteCatalogState, RouteStoreError>>,
) -> Result<RouteCatalogState, RouteStoreError> {
    let (reached, observed) = oneshot::channel();
    let (resume, released) = oneshot::channel();
    let mut operation = std::pin::pin!(CATALOG_READ_GATE.scope(
        RefCell::new(Some(CatalogReadGate {
            reached,
            resume: released,
        })),
        operation,
    ));

    // The other pool has actually begun and updated a row. Start polling the
    // route operation before that writer commits; Pending alone is not proof
    // of a SQLite lock, so the separate probe below tests the actual reservation.
    std::future::poll_fn(|cx| {
        assert!(operation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    writer.commit().await.unwrap();
    tokio::select! {
        result = observed => result.expect("real catalog read was not reached"),
        _ = &mut operation => panic!("operation completed before its catalog read checkpoint"),
    }

    // Use the library's unchanged busy timeout. With the old deferred begin,
    // this independent pool can acquire a writer while the route is still a
    // reader. With immediate admission it must report a real SQLite busy error.
    let reserved = match sqlite_writer(other).await {
        Ok(unexpected) => {
            unexpected.rollback().await.unwrap();
            false
        }
        Err(error) => sqlite_writer_busy(&error),
    };
    resume.send(()).expect("catalog operation retained");
    let result = operation.await;

    // Prove admission is released after either commit or a rejected snapshot.
    // This is a new transaction on the independent pool, not a clone checkout.
    sqlite_writer(other).await.unwrap().commit().await.unwrap();
    assert!(
        reserved,
        "route did not own SQLite's writer at its catalog read"
    );
    result
}

#[tokio::test]
async fn sqlite_generation_writer_admission_preserves_successor_and_reopen() {
    use super::entities::catalog as rows;

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("generation-writers.sqlite").display()
    );
    let store = fixture_store::open(&url).await.unwrap();
    let other = fixture_store::open(&url).await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let before = store.route_reserve_generation().await.unwrap();
    assert_eq!(before.generation, 1);

    let writer = sqlite_writer(&other).await.unwrap();
    let mut row = rows::Entity::find_by_id(1)
        .one(&writer)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.generation = Set((before.generation + 1) as i64);
    row.update(&writer).await.unwrap();
    let reserved = after_competing_writer(&other, writer, store.route_reserve_generation())
        .await
        .unwrap();
    assert_eq!(reserved.generation, before.generation + 2);
    assert!(reserved.active == before.active);
    assert!(reserved.candidate == before.candidate);
    assert!(other.route_catalog().await.unwrap() == reserved);

    let next = other.route_reserve_generation().await.unwrap();
    assert_eq!(next.generation, reserved.generation + 1);
    assert!(next.active == before.active);
    assert!(next.candidate == before.candidate);
    store.close().await.unwrap();
    other.close().await.unwrap();
    let reopened = fixture_store::open(&url).await.unwrap();
    assert!(reopened.route_catalog().await.unwrap() == next);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_activation_writer_admission_rejects_replacement_and_releases() {
    use super::entities::catalog as rows;

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("activation-writers.sqlite").display()
    );
    let store = fixture_store::open(&url).await.unwrap();
    let other = fixture_store::open(&url).await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let first = store.route_reserve_generation().await.unwrap();
    let good = store.route_activate_catalog(&first).await.unwrap();
    let mut candidate = catalog();
    candidate.nodes[0].revision = "candidate-before-writer".into();
    store.route_stage_catalog(candidate.clone()).await.unwrap();
    let ready = store.route_reserve_generation().await.unwrap();
    assert_eq!(ready.generation, good.generation + 1);

    let writer = sqlite_writer(&other).await.unwrap();
    candidate.nodes[0].revision = "candidate-from-writer".into();
    let mut row = rows::Entity::find_by_id(1)
        .one(&writer)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.candidate_json = Set(Some(serde_json::to_string(&candidate).unwrap()));
    row.update(&writer).await.unwrap();
    assert!(matches!(
        after_competing_writer(&other, writer, store.route_activate_catalog(&ready)).await,
        Err(RouteStoreError::Invalid)
    ));
    let unchanged = other.route_catalog().await.unwrap();
    assert!(unchanged.active == good.active);
    assert!(unchanged.candidate == Some(candidate.clone()));
    assert_eq!(unchanged.generation, ready.generation);

    // The rejected transaction must release its writer so a real subsequent
    // reserve and readiness commit on the other pool can make progress.
    let fresh = other.route_reserve_generation().await.unwrap();
    assert_eq!(fresh.generation, ready.generation + 1);
    let promoted = other.route_activate_catalog(&fresh).await.unwrap();
    assert!(promoted.active == candidate);
    assert!(promoted.candidate.is_none());
    assert_eq!(promoted.generation, fresh.generation);
    store.close().await.unwrap();
    other.close().await.unwrap();
    let reopened = fixture_store::open(&url).await.unwrap();
    assert!(reopened.route_catalog().await.unwrap() == promoted);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_generation_capacity_failure_releases_writer_without_partial_changes() {
    use super::entities::catalog as rows;

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory
            .path()
            .join("generation-capacity.sqlite")
            .display()
    );
    let store = fixture_store::open(&url).await.unwrap();
    let other = fixture_store::open(&url).await.unwrap();
    store.route_stage_catalog(catalog()).await.unwrap();
    let writer = sqlite_writer(&other).await.unwrap();
    let mut row = rows::Entity::find_by_id(1)
        .one(&writer)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.generation = Set(i64::MAX);
    row.update(&writer).await.unwrap();
    writer.commit().await.unwrap();
    let before = other.route_catalog().await.unwrap();
    assert!(matches!(
        store.route_reserve_generation().await,
        Err(RouteStoreError::Capacity)
    ));
    assert!(other.route_catalog().await.unwrap() == before);
    let released = other.route_set_enabled("direct", false).await.unwrap();
    assert_eq!(released.generation, i64::MAX as u64);
    assert!(!released.active.direct_enabled);
    assert!(!released.candidate.as_ref().unwrap().direct_enabled);
    store.close().await.unwrap();
    other.close().await.unwrap();
    let reopened = fixture_store::open(&url).await.unwrap();
    assert!(reopened.route_catalog().await.unwrap() == released);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn attempt_reclaim_retire_and_prune_respect_fences_and_capacity() {
    use super::entities::attempt;
    use sea_orm::PaginatorTrait as _;

    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    store
        .route_claim_attempt("provider", "active-fence", 2)
        .await
        .unwrap();
    assert_eq!(
        store
            .route_retire_attempt("provider", "active-fence", 0)
            .await,
        Err(RouteStoreError::Invalid)
    );
    assert!(
        !store
            .route_retire_attempt("provider", "active-fence", 1)
            .await
            .unwrap(),
        "retire must not delete a newer attempt"
    );
    assert_eq!(
        store
            .route_claim_attempt("provider", "active-fence", 2)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );

    // Fill the table to MAX_ROUTE_REQUESTS (1 already inserted above).
    let remaining = (MAX_ROUTE_REQUESTS - 1) as usize;
    let mut batch = Vec::with_capacity(256);
    for i in 0..remaining {
        batch.push(attempt::ActiveModel {
            plugin_id: Set("legacy".into()),
            request_id: Set(format!("req-{i:06}")),
            attempt: Set(1),
        });
        if batch.len() == 256 || i + 1 == remaining {
            attempt::Entity::insert_many(std::mem::take(&mut batch))
                .exec(store.connection())
                .await
                .unwrap();
        }
    }
    assert_eq!(
        attempt::Entity::find()
            .count(store.connection())
            .await
            .unwrap(),
        MAX_ROUTE_REQUESTS
    );
    assert_eq!(
        store.route_claim_attempt("provider", "brand-new", 1).await,
        Err(RouteStoreError::Capacity)
    );
    // Updating an existing attempt at full capacity must still succeed without pruning.
    store
        .route_claim_attempt("provider", "active-fence", 3)
        .await
        .unwrap();

    // Reclaiming claim protects the specified active/recent keys and brings the table down.
    let protected = vec![
        ("provider".to_owned(), "active-fence".to_owned()),
        ("legacy".to_owned(), "req-000000".to_owned()),
    ];
    store
        .route_claim_attempt_reclaiming(
            "provider",
            "brand-new",
            1,
            &protected,
            MAX_ROUTE_REQUESTS / 2,
        )
        .await
        .unwrap();
    assert_eq!(
        attempt::Entity::find()
            .count(store.connection())
            .await
            .unwrap(),
        MAX_ROUTE_REQUESTS / 2 + 1
    );
    assert_eq!(
        store
            .route_claim_attempt("provider", "active-fence", 3)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        store.route_claim_attempt("legacy", "req-000000", 1).await,
        Err(RouteStoreError::StaleAttempt)
    );

    // Retire removes matching attempt <= max_attempt.
    assert!(
        store
            .route_retire_attempt("provider", "brand-new", 1)
            .await
            .unwrap()
    );
    assert!(
        !store
            .route_retire_attempt("provider", "brand-new", 1)
            .await
            .unwrap()
    );

    // Prune except keeps only protected keys.
    let deleted = store.route_prune_attempts_except(&protected).await.unwrap();
    assert_eq!(deleted, MAX_ROUTE_REQUESTS / 2 - 2);
    assert_eq!(
        attempt::Entity::find()
            .count(store.connection())
            .await
            .unwrap(),
        2
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn route_persistence_enforces_writer_fence_for_read_only_and_superseded_epoch() {
    use super::entities::attempt;
    use sea_orm::PaginatorTrait as _;
    use weft_storage::WriterFence;

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("fenced-routes.sqlite").display()
    );
    let primary = fixture_store::open(&url).await.unwrap();
    let successor = fixture_store::open(&url).await.unwrap();

    // Seed an active catalog and one attempt while unfenced.
    primary.route_stage_catalog(catalog()).await.unwrap();
    let ready = primary.route_reserve_generation().await.unwrap();
    let seeded = primary.route_activate_catalog(&ready).await.unwrap();
    primary
        .route_claim_attempt("provider", "seeded-req", 1)
        .await
        .unwrap();

    // ReadOnly store can still read catalog, but EVERY write method fails with StaleAttempt
    // without mutating catalog or attempts.
    primary.set_writer_fence(WriterFence::ReadOnly);
    assert!(primary.route_catalog().await.unwrap() == seeded);
    assert_eq!(
        primary.route_stage_catalog(catalog()).await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert!(matches!(
        primary.route_reserve_generation().await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert!(matches!(
        primary.route_activate_catalog(&seeded).await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert!(matches!(
        primary.route_set_enabled("direct", true).await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert_eq!(
        primary.route_claim_attempt("provider", "ro-req", 1).await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary
            .route_claim_attempt_reclaiming("provider", "ro-req", 1, &[], 1)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary
            .route_retire_attempt("provider", "seeded-req", 1)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary.route_prune_attempts_except(&[]).await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert!(successor.route_catalog().await.unwrap() == seeded);
    assert_eq!(
        attempt::Entity::find()
            .count(successor.connection())
            .await
            .unwrap(),
        1
    );

    // Promote primary to an active writer epoch; all writes succeed under the active fence.
    let epoch = primary
        .promote_writer_epoch(None, "host-blue")
        .await
        .unwrap();
    let mut staged = catalog();
    staged.nodes[0].revision = "node-r2".into();
    primary.route_stage_catalog(staged.clone()).await.unwrap();
    let reserved = primary.route_reserve_generation().await.unwrap();
    let activated = primary.route_activate_catalog(&reserved).await.unwrap();
    assert!(activated.active == staged);
    primary
        .route_claim_attempt("provider", "active-req", 1)
        .await
        .unwrap();

    // Successor promotes the DB writer epoch, superseding primary's cached Active fence.
    let next_epoch = successor
        .promote_writer_epoch(Some(epoch), "host-green")
        .await
        .unwrap();
    assert!(next_epoch > epoch);

    let before_stale = successor.route_catalog().await.unwrap();
    let before_attempts = attempt::Entity::find()
        .count(successor.connection())
        .await
        .unwrap();
    assert_eq!(before_attempts, 2);

    // Every route write on the stale-epoch primary MUST fail with StaleAttempt
    // without mutating the database.
    let mut stale_cat = staged.clone();
    stale_cat.nodes[0].revision = "stale-r3".into();
    assert_eq!(
        primary.route_stage_catalog(stale_cat).await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert!(matches!(
        primary.route_reserve_generation().await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert!(matches!(
        primary.route_activate_catalog(&before_stale).await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert!(matches!(
        primary.route_set_enabled("node-1", false).await,
        Err(RouteStoreError::StaleAttempt)
    ));
    assert_eq!(
        primary
            .route_claim_attempt("provider", "stale-req", 1)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary
            .route_claim_attempt_reclaiming("provider", "stale-req", 1, &[], 1)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary
            .route_retire_attempt("provider", "active-req", 1)
            .await,
        Err(RouteStoreError::StaleAttempt)
    );
    assert_eq!(
        primary.route_prune_attempts_except(&[]).await,
        Err(RouteStoreError::StaleAttempt)
    );

    assert!(successor.route_catalog().await.unwrap() == before_stale);
    assert_eq!(
        attempt::Entity::find()
            .count(successor.connection())
            .await
            .unwrap(),
        before_attempts
    );

    primary.close().await.unwrap();
    successor.close().await.unwrap();
}
