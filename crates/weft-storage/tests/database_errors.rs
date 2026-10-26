#![cfg(not(target_arch = "wasm32"))]

use sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, ColumnDef, Query, Table},
};
use std::error::Error;
use weft_storage::{
    DatabaseBackend, DatabaseCategory, StoreError, items::ItemError, jobs::JobError,
};

#[tokio::test]
async fn real_sqlite_failure_retains_original_cause_and_safe_driver_code() {
    const PRIVATE_TABLE: &str = "private_sql_and_body_marker";
    let mut options = ConnectOptions::new("sqlite::memory:");
    options.max_connections(1).sqlx_logging(false);
    let connection = Database::connect(options).await.unwrap();
    connection
        .execute(
            Table::create()
                .table(Alias::new(PRIVATE_TABLE))
                .col(ColumnDef::new(Alias::new("id")).integer().primary_key()),
        )
        .await
        .unwrap();
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new(PRIVATE_TABLE))
        .columns([Alias::new("id")])
        .values_panic([7.into()]);
    connection.execute(&insert).await.unwrap();
    let cause = connection.execute(&insert).await.unwrap_err();
    assert!(cause.to_string().contains(PRIVATE_TABLE));

    for error in [
        Box::new(StoreError::from(cause.clone())) as Box<dyn Error>,
        Box::new(ItemError::from(cause.clone())),
        Box::new(JobError::from(cause)),
    ] {
        let safe = error
            .source()
            .unwrap()
            .downcast_ref::<weft_storage::DatabaseError>()
            .unwrap();
        assert_eq!(safe.category(), DatabaseCategory::Execution);
        let code = safe.code().unwrap();
        assert_eq!(code.backend(), DatabaseBackend::Sqlite);
        assert_eq!(code.value(), "1555");
        assert!(safe.private_cause().unwrap().sql_err().is_some());
        assert!(
            safe.private_cause()
                .unwrap()
                .to_string()
                .contains(PRIVATE_TABLE)
        );
        assert!(safe.source().is_none());
        assert!(!error.to_string().contains(PRIVATE_TABLE));
        assert!(!format!("{error:?}").contains(PRIVATE_TABLE));
        assert!(!safe.to_string().contains(PRIVATE_TABLE));
        let wire = serde_json::to_string(&ItemError::from(safe.clone())).unwrap();
        assert!(!wire.contains(PRIVATE_TABLE));
        let ItemError::Database(received) = serde_json::from_str(&wire).unwrap() else {
            panic!("database classification must survive serialization")
        };
        assert_eq!(&received, safe);
        assert!(received.private_cause().is_none());
    }
    connection.close().await.unwrap();
}
