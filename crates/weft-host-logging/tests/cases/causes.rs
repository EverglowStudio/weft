use sea_orm::{ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, Schema, Set};
use std::error::Error;
#[cfg(unix)]
use std::{fs, sync::Arc};
use weft_host_logging::{Counts, ErrorId, Logging};
#[cfg(unix)]
use weft_ingest::jobs::JobError;
use weft_storage::{DatabaseBackend, DatabaseError, StoreError, items::ItemError};

mod row {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "logging_contract_row")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

#[cfg(unix)]
#[tokio::test]
async fn a_plugin_host_error_retains_real_io_causes_and_correlation_fields() {
    let directory = tempfile::tempdir().expect("log directory");
    let missing = directory.path().join("missing-真实.bin");
    let io_error = fs::File::open(&missing).expect_err("real missing input");
    let errno = io_error.raw_os_error().expect("real OS errno");
    let root_message = io_error.to_string();
    let host_error = weft_plugin_host::Error::Io(Arc::new(io_error));
    let error = weft_plugin_host::Error::Cleanup(Arc::new(host_error));
    let error_id = ErrorId::new();
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(target: "weft_plugin_host::supervisor",
            error_id = %error_id, operation_id = "operation-17", job_id = "job-42",
            call_id = "call-13", attempt_id = "attempt-3", item_id = "item-23",
            path = %missing.display(), url = "https://media.invalid/真实.bin?part=2",
            range = "bytes=17-32", route_id = "route-actual", node_id = "node-actual",
            error = &error as &(dyn Error + 'static), "import failed at final disposition");
    });
    assert_eq!(super::close(&logging).await, Counts::default());
    let records = super::records(directory.path());
    assert_eq!(records.len(), 1, "one final-disposition event");
    let fields = &records[0]["fields"];
    for (name, expected) in [
        ("operation_id", "operation-17"),
        ("job_id", "job-42"),
        ("call_id", "call-13"),
        ("attempt_id", "attempt-3"),
        ("item_id", "item-23"),
        ("url", "https://media.invalid/真实.bin?part=2"),
        ("range", "bytes=17-32"),
        ("route_id", "route-actual"),
        ("node_id", "node-actual"),
    ] {
        assert_eq!(fields[name], expected);
    }
    assert_eq!(fields["path"].as_str(), missing.to_str());
    assert_eq!(fields["error_id"], error_id.to_string());
    let causes = fields["error"].as_array().expect("structured cause chain");
    assert_eq!(causes.len(), 3);
    assert_eq!(causes[0]["message"], error.to_string());
    assert_eq!(causes[2]["message"], root_message);
    assert_eq!(causes[2]["errno"], errno);
}

#[tokio::test]
async fn a_real_sqlite_constraint_error_retains_driver_code_and_the_db_chain() {
    let directory = tempfile::tempdir().expect("fixture directory");
    let database_path = directory.path().join("contract.sqlite");
    let mut options = ConnectOptions::new(format!("sqlite://{}?mode=rwc", database_path.display()));
    options.max_connections(1).sqlx_logging(false);
    let connection = Database::connect(options)
        .await
        .expect("real SQLite database");
    let schema = Schema::new(connection.get_database_backend());
    connection
        .execute(&schema.create_table_from_entity(row::Entity))
        .await
        .expect("create real table");
    row::ActiveModel {
        id: Set(7),
        name: Set("first".to_owned()),
    }
    .insert(&connection)
    .await
    .expect("insert first row");
    let error = row::ActiveModel {
        id: Set(7),
        name: Set("duplicate".to_owned()),
    }
    .insert(&connection)
    .await
    .expect_err("real primary-key violation");
    let original = error;
    assert!(original.to_string().contains("logging_contract_row.id"));
    let error_id = ErrorId::new();
    let logging =
        Logging::open(directory.path().join("logs"), "weft_storage=debug").expect("open logging");
    for error in [
        Box::new(StoreError::from(original.clone())) as Box<dyn Error>,
        Box::new(ItemError::from(original.clone())),
        #[cfg(unix)]
        Box::new(JobError::from(original)),
    ] {
        let safe = error
            .source()
            .unwrap()
            .downcast_ref::<DatabaseError>()
            .unwrap();
        assert!(safe.private_cause().unwrap().sql_err().is_some());
        let code = safe.code().expect("real SQLite extended error code");
        assert_eq!(code.backend(), DatabaseBackend::Sqlite);
        assert_eq!(code.value(), "1555");
        tracing::dispatcher::with_default(&logging.dispatch(), || {
            tracing::error!(target: "weft_storage::repository",
                error_id = %error_id, operation_id = "projection-insert-7",
                backend = code.backend().as_str(), database_code = code.value(),
                database_category = safe.category().as_str(),
                error = error.as_ref(), "database operation failed");
        });
    }
    assert_eq!(super::close(&logging).await, Counts::default());
    let records = super::records(&directory.path().join("logs"));
    assert_eq!(records.len(), 3);
    for record in records {
        let fields = &record["fields"];
        assert_eq!(fields["error_id"], error_id.to_string());
        assert_eq!(fields["operation_id"], "projection-insert-7");
        assert_eq!(fields["database_code"], "1555");
        assert_eq!(fields["backend"], "sqlite");
        assert_eq!(fields["database_category"], "query");
        let causes = fields["error"]
            .as_array()
            .expect("structured safe DB chain");
        assert_eq!(causes.len(), 2);
        assert!(
            causes[1]["message"]
                .as_str()
                .unwrap()
                .contains("sqlite 1555")
        );
        let serialized = record.to_string();
        assert!(!serialized.contains("logging_contract_row"));
        assert!(!serialized.contains(database_path.to_str().unwrap()));
        assert!(!serialized.contains("duplicate"));
    }
    connection.close().await.expect("close real database");
    // This real SQLite contract does not claim PostgreSQL runtime coverage.
}
