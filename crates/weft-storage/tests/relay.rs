#![cfg(not(target_arch = "wasm32"))]

use std::{collections::BTreeSet, time::Duration};
use weft_storage::{Store, StoreError, relay::*};

fn target(namespace: &str) -> RelayTarget {
    RelayTarget {
        app_id: "relay-test".into(),
        workspace_id: namespace.into(),
        node_id: "executor".into(),
    }
}
fn envelope(target: &RelayTarget, id: &str, payload: &[u8]) -> RelayEnvelope {
    RelayEnvelope::new(
        target.clone(),
        id.into(),
        b"opaque-constraints".to_vec(),
        payload.to_vec(),
    )
    .unwrap()
}
fn pull(target: &RelayTarget, after: u64, limit: u32) -> PullRelay {
    PullRelay {
        target: target.clone(),
        after,
        limit,
    }
}
fn ack(receipt: &RelayReceipt) -> AcknowledgeRelay {
    AcknowledgeRelay {
        command: receipt.command.clone(),
        revision: receipt.revision,
    }
}
fn sqlite(directory: &tempfile::TempDir) -> String {
    format!("sqlite:{}", directory.path().join("relay.db").display())
}

async fn persistence_contract(url: &str) {
    let namespace = uuid::Uuid::now_v7().to_string();
    let target = target(&namespace);
    let value = envelope(&target, "accepted", &[0, 255, 0, 3]);
    let store = Store::open(url).await.unwrap();
    let accepted = store.relay_submit(&value).await.unwrap();
    assert_eq!(store.relay_submit(&value).await.unwrap(), accepted);
    let changed = envelope(&target, "accepted", b"different");
    assert_eq!(
        store.relay_submit(&changed).await.unwrap_err(),
        RelayError::Conflict
    );
    let changed = RelayEnvelope::new(
        target.clone(),
        "accepted".into(),
        b"other-constraint".to_vec(),
        value.payload.clone(),
    )
    .unwrap();
    assert_eq!(
        store.relay_submit(&changed).await.unwrap_err(),
        RelayError::Conflict
    );

    let other_target = RelayTarget {
        node_id: "other-node".into(),
        ..target.clone()
    };
    let rebound = envelope(&other_target, "accepted", &value.payload);
    assert_eq!(
        store.relay_submit(&rebound).await.unwrap_err(),
        RelayError::Conflict
    );
    assert_eq!(
        store.relay_withdraw(&rebound.command).await.unwrap_err(),
        RelayError::Conflict
    );
    assert_eq!(
        store.relay_query(&rebound.command).await.unwrap_err(),
        RelayError::NotFound
    );
    assert_eq!(
        store
            .relay_acknowledge(&AcknowledgeRelay {
                command: rebound.command,
                revision: accepted.revision
            })
            .await
            .unwrap_err(),
        RelayError::NotFound
    );
    assert!(
        store
            .relay_pull(&pull(&other_target, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    for isolated in [
        RelayTarget {
            app_id: "other-app".into(),
            ..target.clone()
        },
        RelayTarget {
            workspace_id: format!("other-{namespace}"),
            ..target.clone()
        },
    ] {
        store
            .relay_submit(&envelope(&isolated, "accepted", b"separate-domain"))
            .await
            .unwrap();
    }
    let late = envelope(&target, "withdraw-first", b"must-never-forward");
    let tombstone = store.relay_withdraw(&late.command).await.unwrap();
    assert!(tombstone.withdrawn);
    store.close().await.unwrap();

    let store = Store::open(url).await.unwrap();
    assert_eq!(store.relay_query(&value.command).await.unwrap(), accepted);
    assert_eq!(store.relay_submit(&late).await.unwrap(), tombstone);
    let page = store.relay_pull(&pull(&target, 0, 64)).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].payload, Some(value.payload.clone()));
    assert_eq!(page.entries[0].context, Some(value.context.clone()));
    assert_eq!(page.entries[1].receipt, tombstone);
    assert!(page.entries[1].payload.is_none() && page.entries[1].context.is_none());
    assert_eq!(
        store.relay_pull(&pull(&target, 0, 64)).await.unwrap(),
        page,
        "pulling is not ACK"
    );
    let acknowledged = store.relay_acknowledge(&ack(&accepted)).await.unwrap();
    assert_eq!(acknowledged.acknowledged_revision, accepted.revision);
    assert_eq!(
        store.relay_submit(&value).await.unwrap(),
        acknowledged,
        "ACK keeps identity"
    );
    assert_eq!(
        store.relay_acknowledge(&ack(&accepted)).await.unwrap(),
        acknowledged
    );
    store.relay_acknowledge(&ack(&tombstone)).await.unwrap();
    assert!(
        store
            .relay_pull(&pull(&target, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.close().await.unwrap();

    let store = Store::open(url).await.unwrap();
    let saved = store.relay_submit(&late).await.unwrap();
    assert!(saved.withdrawn && saved.acknowledged_revision == saved.revision);
    assert!(
        store
            .relay_pull(&pull(&target, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        store
            .relay_submit(&envelope(&target, "withdraw-first", b"changed"))
            .await
            .unwrap_err(),
        RelayError::Conflict
    );
    store.close().await.unwrap();
}

async fn paging_contract(url: &str) {
    let target = target(&uuid::Uuid::now_v7().to_string());
    let store = Store::open(url).await.unwrap();
    let mut receipts = Vec::new();
    for index in 0..5 {
        let value = RelayEnvelope::new(
            target.clone(),
            format!("large-{index}"),
            vec![index; MAX_RELAY_CONTEXT_BYTES],
            vec![index; MAX_RELAY_PAYLOAD_BYTES],
        )
        .unwrap();
        receipts.push(store.relay_submit(&value).await.unwrap());
    }
    let first = store.relay_pull(&pull(&target, 0, 64)).await.unwrap();
    assert_eq!(
        first.entries.len(),
        3,
        "byte budget must cut a page before its entry limit"
    );
    assert!(first.has_more);
    assert_eq!(
        first.through, receipts[2].revision,
        "through must not skip the first excluded row"
    );
    assert!(
        first
            .entries
            .iter()
            .map(RelayDelivery::bounded_bytes)
            .sum::<usize>()
            <= MAX_RELAY_PAGE_BYTES
    );
    let second = store
        .relay_pull(&pull(&target, first.through, 64))
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 2);
    assert!(!second.has_more);
    assert_eq!(second.through, receipts[4].revision);
    for receipt in &receipts {
        store.relay_acknowledge(&ack(receipt)).await.unwrap();
    }
    let withdrawn = store.relay_withdraw(&receipts[0].command).await.unwrap();
    assert!(withdrawn.revision > second.through);
    assert_eq!(withdrawn.sequence, receipts[0].sequence);
    assert_eq!(
        store.relay_acknowledge(&ack(&receipts[0])).await.unwrap(),
        withdrawn,
        "old ACK cannot consume the new withdrawal"
    );
    let updates = store
        .relay_pull(&pull(&target, second.through, 1))
        .await
        .unwrap();
    assert_eq!(updates.entries.len(), 1);
    assert_eq!(updates.entries[0].receipt, withdrawn);
    assert!(updates.entries[0].payload.is_none());
    assert_eq!(
        store.relay_withdraw(&receipts[0].command).await.unwrap(),
        withdrawn
    );
    assert_eq!(
        store
            .relay_acknowledge(&AcknowledgeRelay {
                command: withdrawn.command.clone(),
                revision: withdrawn.revision + 1
            })
            .await
            .unwrap_err(),
        RelayError::InvalidRequest
    );
    store.relay_acknowledge(&ack(&withdrawn)).await.unwrap();
    let empty = store
        .relay_pull(&pull(&target, updates.through, 64))
        .await
        .unwrap();
    assert!(empty.entries.is_empty() && !empty.has_more);
    assert_eq!(empty.through, updates.through);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_relay_receipts_tombstones_and_target_isolation_survive_restart() {
    let directory = tempfile::tempdir().unwrap();
    persistence_contract(&sqlite(&directory)).await;
}
#[tokio::test]
async fn sqlite_relay_byte_pagination_new_withdrawal_revision_and_stale_ack() {
    let directory = tempfile::tempdir().unwrap();
    paging_contract(&sqlite(&directory)).await;
}
#[tokio::test]
async fn relay_rejects_invalid_digest_and_bounds_without_acceptance() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let target = target("invalid");
    let mut value = envelope(&target, "bad", b"data");
    value.payload.push(0);
    assert_eq!(
        store.relay_submit(&value).await.unwrap_err(),
        RelayError::InvalidRequest
    );
    assert_eq!(
        store.relay_query(&value.command).await.unwrap_err(),
        RelayError::NotFound
    );
    let mut value = envelope(&target, "big", b"");
    value.payload = vec![0; MAX_RELAY_PAYLOAD_BYTES + 1];
    assert_eq!(
        store.relay_submit(&value).await.unwrap_err(),
        RelayError::Capacity
    );
    value.payload.clear();
    value.context = vec![0; MAX_RELAY_CONTEXT_BYTES + 1];
    assert_eq!(
        store.relay_submit(&value).await.unwrap_err(),
        RelayError::Capacity
    );
    for request in [
        pull(&target, 0, 0),
        pull(&target, 0, 65),
        pull(&target, u64::MAX, 1),
    ] {
        assert_eq!(
            store.relay_pull(&request).await.unwrap_err(),
            RelayError::InvalidRequest
        );
    }
    let mut command = envelope(&target, "bad-digest", b"").command;
    command.digest.clear();
    assert_eq!(
        store.relay_withdraw(&command).await.unwrap_err(),
        RelayError::InvalidRequest
    );
    assert!(
        store
            .relay_pull(&pull(&target, 0, 64))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.close().await.unwrap();
}

// These workers are separate OS processes with independent SeaORM pools and no shared Owner actor.
// They rendezvous before taking the relay guard, so correctness cannot depend on an in-process lock.
#[tokio::test]
#[ignore = "helper invoked only by the relay cross-process contracts"]
async fn relay_subprocess_worker() {
    let url = std::env::var("WEFT_RELAY_PROCESS_DATABASE").expect("parent fixture database");
    let namespace = std::env::var("WEFT_RELAY_PROCESS_NAMESPACE").unwrap();
    let directory = std::path::PathBuf::from(std::env::var("WEFT_RELAY_PROCESS_GATE").unwrap());
    let index: u8 = std::env::var("WEFT_RELAY_PROCESS_INDEX")
        .unwrap()
        .parse()
        .unwrap();
    let store = Store::open(&url).await.unwrap();
    std::fs::write(directory.join(format!("ready-{index}")), []).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !directory.join("start").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let target = target(&namespace);
    let same = envelope(&target, "same", b"identical");
    let conflict = envelope(&target, "conflict", &[index % 2]);
    let race = envelope(&target, "withdraw-race", b"late");
    for _ in 0..8 {
        let receipt = store.relay_submit(&same).await.unwrap();
        assert_eq!(store.relay_query(&same.command).await.unwrap(), receipt);
        match store.relay_submit(&conflict).await {
            Ok(receipt) => assert_eq!(receipt.command, conflict.command),
            Err(error) => assert_eq!(error, RelayError::Conflict),
        }
        if index.is_multiple_of(2) {
            store.relay_submit(&race).await.unwrap();
        } else {
            assert!(store.relay_withdraw(&race.command).await.unwrap().withdrawn);
        }
    }
    store.close().await.unwrap();
}

async fn process_contract(url: &str) {
    let store = Store::open(url).await.unwrap();
    let namespace = uuid::Uuid::now_v7().to_string();
    let directory = tempfile::tempdir().unwrap();
    let mut workers = Vec::new();
    for index in 0..4 {
        workers.push(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "relay_subprocess_worker",
                    "--nocapture",
                ])
                .env("WEFT_RELAY_PROCESS_DATABASE", url)
                .env("WEFT_RELAY_PROCESS_NAMESPACE", &namespace)
                .env("WEFT_RELAY_PROCESS_GATE", directory.path())
                .env("WEFT_RELAY_PROCESS_INDEX", index.to_string())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        );
    }
    let ready = tokio::time::timeout(Duration::from_secs(20), async {
        while !(0..4).all(|index| directory.path().join(format!("ready-{index}")).exists()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if ready.is_err() {
        for child in &mut workers {
            let _ = child.kill();
        }
    }
    std::fs::write(directory.path().join("start"), []).unwrap();
    for child in workers {
        let result = tokio::task::spawn_blocking(move || child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert!(
            result.status.success(),
            "relay subprocess failed: {} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    ready.unwrap();
    let target = target(&namespace);
    let page = store.relay_pull(&pull(&target, 0, 64)).await.unwrap();
    assert_eq!(
        page.entries.len(),
        3,
        "concurrent retries retain one row per command"
    );
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.receipt.sequence)
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    let race = envelope(&target, "withdraw-race", b"late");
    let tombstone = store.relay_query(&race.command).await.unwrap();
    assert!(tombstone.withdrawn);
    assert_eq!(store.relay_submit(&race).await.unwrap(), tombstone);
    assert!(
        page.entries
            .iter()
            .find(|entry| entry.receipt.command.command_id == "withdraw-race")
            .unwrap()
            .payload
            .is_none()
    );
    for payload in [0, 1] {
        let value = envelope(&target, "conflict", &[payload]);
        let current = page
            .entries
            .iter()
            .find(|entry| entry.receipt.command.command_id == "conflict")
            .unwrap();
        if current.receipt.command.digest == value.command.digest {
            assert_eq!(store.relay_submit(&value).await.unwrap(), current.receipt);
        } else {
            assert_eq!(
                store.relay_submit(&value).await.unwrap_err(),
                RelayError::Conflict
            );
        }
    }
    store.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_relay_cross_process_idempotency_and_withdrawal_race() {
    let directory = tempfile::tempdir().unwrap();
    process_contract(&sqlite(&directory)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated WEFT_TEST_DATABASE_URL; initializes schema explicitly"]
async fn postgres_relay_persistence_pagination_and_cross_process_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL database");
    Store::migrate(&url).await.unwrap();
    persistence_contract(&url).await;
    paging_contract(&url).await;
    process_contract(&url).await;
}

#[tokio::test]
async fn sqlite_relay_rejects_old_platform_layout_without_adding_tables() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    };
    let directory = tempfile::tempdir().unwrap();
    let url = sqlite(&directory);
    let store = Store::open(&url).await.unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 2),
        )
        .await
        .unwrap();
    store
        .connection()
        .execute(Table::drop().table(Alias::new("weft_relay_command")))
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    let connection = weft_storage::sea_orm::Database::connect(&url)
        .await
        .unwrap();
    let table = connection
        .query_one(
            Query::select()
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("name")).eq("weft_relay_command")),
        )
        .await
        .unwrap();
    assert!(table.is_none(), "reject before DDL");
    connection.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_ack_and_withdraw_release_bytes_but_never_erase_identity() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query},
    };
    let store = Store::open("sqlite::memory:").await.unwrap();
    let target = target("accounting");
    let first = envelope(&target, "acked", &[7; 4096]);
    let second = envelope(&target, "withdrawn", &[9; 8192]);
    let a = store.relay_submit(&first).await.unwrap();
    store.relay_submit(&second).await.unwrap();
    let totals = || async {
        let row = store
            .connection()
            .query_one(
                Query::select()
                    .columns([
                        Alias::new("commands"),
                        Alias::new("retained_bytes"),
                        Alias::new("head"),
                    ])
                    .from(Alias::new("weft_relay_metadata")),
            )
            .await
            .unwrap()
            .unwrap();
        (
            row.try_get::<i64>("", "commands").unwrap(),
            row.try_get::<i64>("", "retained_bytes").unwrap(),
            row.try_get::<i64>("", "head").unwrap(),
        )
    };
    let allocated = totals().await;
    assert_eq!(allocated.0, 2);
    assert_eq!(
        allocated.1,
        (first.context.len() + first.payload.len() + second.context.len() + second.payload.len())
            as i64
    );
    let acknowledged = store.relay_acknowledge(&ack(&a)).await.unwrap();
    let partial = totals().await;
    assert_eq!(partial.0, 2);
    assert_eq!(
        partial.1,
        (second.context.len() + second.payload.len()) as i64
    );
    assert_eq!(
        partial.2, allocated.2,
        "ACK does not create another delivery revision"
    );
    let withdrawn = store.relay_withdraw(&second.command).await.unwrap();
    let released = totals().await;
    assert_eq!((released.0, released.1), (2, 0));
    assert!(released.2 > allocated.2);
    assert_eq!(store.relay_submit(&first).await.unwrap(), acknowledged);
    assert_eq!(store.relay_submit(&second).await.unwrap(), withdrawn);
    assert_eq!(
        store
            .relay_submit(&envelope(&target, "acked", b"changed"))
            .await
            .unwrap_err(),
        RelayError::Conflict
    );
    assert_eq!(
        totals().await,
        released,
        "duplicates and failed conflicts leave accounting unchanged"
    );
    let rows = store
        .connection()
        .query_all(
            Query::select()
                .columns([Alias::new("payload"), Alias::new("context")])
                .from(Alias::new("weft_relay_command")),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert!(
            row.try_get::<Option<Vec<u8>>>("", "payload")
                .unwrap()
                .is_none()
        );
        assert!(
            row.try_get::<Option<Vec<u8>>>("", "context")
                .unwrap()
                .is_none()
        );
    }
    store.close().await.unwrap();
}
