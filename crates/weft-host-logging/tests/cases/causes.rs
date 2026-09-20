use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DbErr, RuntimeErr, Schema, Set,
};
use std::error::Error;
#[cfg(unix)]
use std::{fs, sync::Arc};
use weft_host_logging::{Counts, ErrorId, Logging};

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
async fn an_existing_p05_error_retains_real_io_causes_and_correlation_fields() {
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
    // SeaORM 2.0.2 exposes RuntimeErr as a source, but its SqlxError variant
    // does not expose the inner driver through source(). Extract at this boundary.
    let sqlx = match &error {
        DbErr::Conn(RuntimeErr::SqlxError(error))
        | DbErr::Exec(RuntimeErr::SqlxError(error))
        | DbErr::Query(RuntimeErr::SqlxError(error)) => error,
        _ => panic!("expected a real SQLx error"),
    };
    let driver = sqlx.as_database_error().expect("database driver cause");
    assert!(driver.is_unique_violation());
    let code = driver
        .code()
        .expect("SQLite extended error code")
        .into_owned();
    let source_message = error.source().expect("SeaORM runtime cause").to_string();
    let error_id = ErrorId::new();
    let logging =
        Logging::open(directory.path().join("logs"), "sea_orm=debug").expect("open logging");
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(target: "sea_orm::storage_boundary",
            error_id = %error_id, operation_id = "projection-insert-7", backend = "sqlite",
            db_path = %database_path.display(), database_code = code.as_str(),
            error = &error as &(dyn Error + 'static), "database operation failed");
    });
    assert_eq!(super::close(&logging).await, Counts::default());
    let records = super::records(&directory.path().join("logs"));
    assert_eq!(records.len(), 1);
    let fields = &records[0]["fields"];
    assert_eq!(fields["error_id"], error_id.to_string());
    assert_eq!(fields["operation_id"], "projection-insert-7");
    assert_eq!(fields["db_path"].as_str(), database_path.to_str());
    assert_eq!(fields["database_code"], code);
    assert_eq!(fields["backend"], "sqlite");
    let causes = fields["error"].as_array().expect("structured DB chain");
    assert_eq!(causes.len(), 2);
    assert_eq!(causes[0]["message"], error.to_string());
    assert_eq!(causes[1]["message"], source_message);
    assert!(
        causes[1]["message"]
            .as_str()
            .expect("cause text")
            .contains("logging_contract_row.id")
    );
    connection.close().await.expect("close real database");
    // This contract is SQLite. It is not evidence for a PostgreSQL SQLSTATE,
    // or for StoreError/ItemError conversions that still discard DbErr upstream.
}
