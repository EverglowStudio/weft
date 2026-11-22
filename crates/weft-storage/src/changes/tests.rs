use super::*;
use crate::{Store, items::*};
use sea_orm::{
    ConnectionTrait, Database, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn committed_notify_rollback_and_listener_gap_resync() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let space = ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let made = store
        .item_mutate(
            &space,
            "create",
            None,
            &[ItemMutation::Create {
                temp_id: "doc".into(),
                kind: ItemContentKind::Text,
                types: vec![],
                title: "notifications".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let key = ItemBodyKey {
        space,
        item_id: made.created_items["doc"].clone(),
    };
    let initial = store.item_body_get(&key).await.unwrap();
    let mut changes = store.changes().await.unwrap();
    let timeout = Duration::from_secs(3);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), changes.changed())
            .await
            .is_err()
    );

    let connection = Database::connect(&url).await.unwrap();
    let transaction = connection.begin().await.unwrap();
    notify_changed(&transaction).await.unwrap();
    // Notifications are invisible before commit and remain invisible after rollback.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );
    transaction.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );

    let id = uuid::Uuid::now_v7().to_string();
    let receipt = store
        .item_body_edit(&key, &id, Some(&initial.state.applied_version), "one")
        .await
        .unwrap();
    tokio::time::timeout(timeout, changes.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), receipt.snapshot);
    assert_eq!(receipt.snapshot.state.head, initial.state.head + 1);
    store
        .item_body_edit(&key, &id, Some(&initial.state.applied_version), "one")
        .await
        .unwrap();
    assert!(
        store
            .item_body_edit(&key, &id, Some(&initial.state.applied_version), "conflict")
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );

    // Terminate only this notification connection in the isolated test database; build queries and administrative functions with SeaQuery too.
    let rows = connection
        .query_all(
            Query::select()
                .column(Alias::new("pid"))
                .from(Alias::new("pg_stat_activity"))
                .and_where(
                    Expr::col(Alias::new("datname")).eq(Func::cust(Alias::new("current_database"))),
                )
                .and_where(Expr::col(Alias::new("query")).eq(format!("LISTEN \"{CHANNEL}\""))),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "test owns exactly one notification listener");
    let pid: i32 = rows[0].try_get("", "pid").unwrap();
    connection
        .query_one(
            Query::select().expr(
                Func::cust(Alias::new("pg_terminate_backend"))
                    .args([Expr::val(pid), Expr::val(1_000_i64)]),
            ),
        )
        .await
        .unwrap();
    // Commit after terminating the connection, then drive the receive loop to restore LISTEN; this commit has no notification to replay.
    let missed = store
        .item_body_edit(
            &key,
            &uuid::Uuid::now_v7().to_string(),
            Some(&receipt.snapshot.state.applied_version),
            "missed",
        )
        .await
        .unwrap();
    if tokio::time::timeout(timeout, changes.changed())
        .await
        .unwrap()
        .is_err()
    {
        tokio::time::timeout(timeout, changes.changed())
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(store.item_body_get(&key).await.unwrap(), missed.snapshot);
    let next = store
        .item_body_edit(
            &key,
            &uuid::Uuid::now_v7().to_string(),
            Some(&missed.snapshot.state.applied_version),
            "next",
        )
        .await
        .unwrap();
    tokio::time::timeout(timeout, changes.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.item_body_get(&key).await.unwrap(), next.snapshot);
    drop(changes);
    connection.close().await.unwrap();
    tokio::time::timeout(timeout, store.close())
        .await
        .unwrap()
        .unwrap();
}
