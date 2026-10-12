use crate::{
    Error, ObligationRole, OpenWrite, Phase, SchemaState, Snapshot, create_schema,
    entities::{operation, root, session},
    file_obligation, schema_state, session_obligations,
    types::{FORMAT, encode},
    validate_schema,
};
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
    DatabaseTransaction, EntityTrait, IntoActiveModel, Schema, Set, SqliteTransactionMode,
    TransactionOptions, TransactionTrait,
    sea_query::{Alias, ColumnDef, Index, Order, Query, Table},
};
use weft_core::files::Manifest;
use weft_storage::items::{ItemFile, ItemSpaceKey};

const ROOT: &str = "00000000-0000-4000-8000-000000000001";
const SESSION: &str = "00000000-0000-4000-8000-000000000002";
const ITEM: &str = "00000000-0000-4000-8000-000000000003";
const EPOCH: &str = "00000000-0000-4000-8000-000000000004";
const NAMES: [&str; 3] = [
    "weft_writeback_root",
    "weft_writeback_session",
    "weft_writeback_operation",
];

// Each contract uses an actual SQLite connection, never a mock or a CAS owner.
// One connection makes uncommitted schema/data observation depend on the exact
// transaction borrowed by the reader. Only this test caller begins/ends it.
async fn database() -> DatabaseConnection {
    assert_eq!(FORMAT, 2);
    let mut options = ConnectOptions::new("sqlite::memory:");
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false);
    Database::connect(options).await.unwrap()
}

async fn immediate(db: &DatabaseConnection) -> DatabaseTransaction {
    db.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    })
    .await
    .unwrap()
}

async fn catalog(connection: &impl ConnectionTrait) -> Vec<(String, String, Option<String>)> {
    connection
        .query_all(
            Query::select()
                .columns([Alias::new("name"), Alias::new("type"), Alias::new("sql")])
                .from(Alias::new("sqlite_schema"))
                .order_by(Alias::new("name"), Order::Asc),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "name").unwrap(),
                row.try_get("", "type").unwrap(),
                row.try_get("", "sql").unwrap(),
            )
        })
        .collect()
}

async fn insert_root(connection: &impl ConnectionTrait, format: i32, charged: i64, sessions: i32) {
    root::ActiveModel {
        id: Set(ROOT.to_owned()),
        format: Set(format),
        node: Set(ITEM.to_owned()),
        epoch: Set(EPOCH.to_owned()),
        charged_bytes: Set(charged),
        sessions: Set(sessions),
    }
    .insert(connection)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "central queue: real SQLite optional layout, no source-worker execution"]
async fn all_absent_is_structural_and_does_not_create_tables() {
    let db = database().await;
    for name in ["weft_writeback_root_backup", "unrelated_module"] {
        db.execute(
            Table::create()
                .table(Alias::new(name))
                .col(ColumnDef::new(Alias::new("id")).integer()),
        )
        .await
        .unwrap();
    }
    let before = catalog(&db).await;
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    // Optional observation does not weaken the existing mandatory validator.
    assert!(matches!(validate_schema(&db).await, Err(Error::Sql(_))));
    assert_eq!(catalog(&db).await, before);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: real SQLite borrowed Immediate transaction and DDL rollback"]
async fn borrowed_transaction_sees_uncommitted_layout_and_caller_rolls_back() {
    let db = database().await;
    let original = catalog(&db).await;
    let tx = immediate(&db).await;
    assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Absent);
    create_schema(&tx).await.unwrap();
    insert_root(&tx, FORMAT as i32, 0, 0).await;
    let before = catalog(&tx).await;
    let row = root::Entity::find_by_id(ROOT).one(&tx).await.unwrap();
    assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Present);
    assert_eq!(catalog(&tx).await, before);
    assert_eq!(root::Entity::find_by_id(ROOT).one(&tx).await.unwrap(), row);
    // The reader must neither finish the transaction nor bootstrap outside it.
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    assert_eq!(catalog(&db).await, original);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: all six real SQLite partial layouts stay typed refusals"]
async fn every_partial_table_set_is_rejected_without_repair() {
    let db = database().await;
    let schema = Schema::new(db.get_database_backend());
    for mask in 1..7 {
        let tx = immediate(&db).await;
        for (bit, statement) in [
            schema.create_table_from_entity(root::Entity),
            schema.create_table_from_entity(session::Entity),
            schema.create_table_from_entity(operation::Entity),
        ]
        .into_iter()
        .enumerate()
        {
            if mask & (1 << bit) != 0 {
                tx.execute(&statement).await.unwrap();
            }
        }
        let before = catalog(&tx).await;
        assert!(
            matches!(schema_state(&tx).await, Err(Error::Schema)),
            "mask {mask}"
        );
        assert_eq!(catalog(&tx).await, before);
        tx.rollback().await.unwrap();
        assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    }
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: real SQLite occupied names cannot be mistaken for absence"]
async fn non_tables_and_case_aliases_are_not_absent_or_present() {
    let db = database().await;
    let tx = immediate(&db).await;
    tx.execute(
        Table::create()
            .table(Alias::new("unrelated_module"))
            .col(ColumnDef::new(Alias::new("id")).integer()),
    )
    .await
    .unwrap();
    for name in NAMES {
        tx.execute(
            Index::create()
                .name(name)
                .table(Alias::new("unrelated_module"))
                .col(Alias::new("id")),
        )
        .await
        .unwrap();
    }
    let before = catalog(&tx).await;
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    assert_eq!(catalog(&tx).await, before);
    tx.rollback().await.unwrap();
    let tx = immediate(&db).await;
    for name in NAMES {
        tx.execute(
            Table::create()
                .table(Alias::new(name.to_ascii_uppercase()))
                .col(ColumnDef::new(Alias::new("id")).integer()),
        )
        .await
        .unwrap();
    }
    let before = catalog(&tx).await;
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    assert_eq!(catalog(&tx).await, before);
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: original FORMAT2 and negative-accounting refusal in borrowed tx"]
async fn original_root_validation_and_data_rollback_are_preserved() {
    let db = database().await;
    create_schema(&db).await.unwrap();
    for (format, charged, sessions) in [(1, 0, 0), (3, 0, 0), (2, -1, 0), (2, 0, -1)] {
        let tx = immediate(&db).await;
        insert_root(&tx, format, charged, sessions).await;
        assert!(matches!(validate_schema(&tx).await, Err(Error::Schema)));
        assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
        tx.rollback().await.unwrap();
        assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Present);
        assert!(
            root::Entity::find_by_id(ROOT)
                .one(&db)
                .await
                .unwrap()
                .is_none()
        );
    }
    db.close().await.unwrap();
}

// Exact pre-projection FORMAT1 session columns, for an empty real old layout.
// Test-only entity: no compatibility reader or migration is added to production.
mod format_one_session {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_writeback_session")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub root_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub session_id: String,
        pub app_id: String,
        pub workspace_id: String,
        pub canonical_item_id: String,
        pub snapshot: Vec<u8>,
        pub active_operation: Option<String>,
        pub close_operation: Option<String>,
        pub charged_bytes: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

#[tokio::test]
#[ignore = "central queue: empty old SQLite layout retains original typed SQL failure"]
async fn empty_format_one_layout_does_not_become_absent_or_present() {
    let db = database().await;
    let tx = immediate(&db).await;
    let schema = Schema::new(tx.get_database_backend());
    for statement in [
        schema.create_table_from_entity(root::Entity),
        schema.create_table_from_entity(format_one_session::Entity),
        schema.create_table_from_entity(operation::Entity),
    ] {
        tx.execute(&statement).await.unwrap();
    }
    let before = catalog(&tx).await;
    match (validate_schema(&tx).await, schema_state(&tx).await) {
        (Err(Error::Sql(original)), Err(Error::Sql(optional))) => {
            assert_eq!(original.to_string(), optional.to_string());
        }
        other => panic!("old required columns must preserve SQL errors: {other:?}"),
    }
    assert_eq!(catalog(&tx).await, before);
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: real SQLite unknown payload still refused by original borrowed readers"]
async fn present_layout_does_not_bypass_unknown_payload_rejection() {
    let db = database().await;
    create_schema(&db).await.unwrap();
    let bytes = b"optional-layout";
    let file = Manifest {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
    };
    insert_root(&db, FORMAT as i32, file.size as i64, 1).await;
    let snapshot = Snapshot {
        request: OpenWrite {
            session_id: SESSION.to_owned(),
            space: ItemSpaceKey {
                app_id: "trove".to_owned(),
                workspace_id: "optional-layout".to_owned(),
            },
            canonical_item_id: ITEM.to_owned(),
            initial_file: ItemFile {
                hash: file.hash.clone(),
                size: file.size,
                media_type: "application/octet-stream".to_owned(),
            },
        },
        phase: Phase::Initializing,
        durable_revision: 0,
        size: file.size,
        operations: 0,
        retained_payload_bytes: 0,
        pending: None,
    };
    let good = session::ActiveModel {
        root_id: Set(ROOT.to_owned()),
        session_id: Set(SESSION.to_owned()),
        app_id: Set(snapshot.request.space.app_id.clone()),
        workspace_id: Set(snapshot.request.space.workspace_id.clone()),
        canonical_item_id: Set(ITEM.to_owned()),
        snapshot: Set(encode(&snapshot).unwrap()),
        recovery_source_hash: Set(Some(file.hash.clone())),
        recovery_source_size: Set(Some(file.size as i64)),
        pending_file_hash: Set(None),
        pending_file_size: Set(None),
        active_operation: Set(None),
        close_operation: Set(None),
        charged_bytes: Set(file.size as i64),
    }
    .insert(&db)
    .await
    .unwrap();
    let mut unknown_phase = serde_json::to_value(&snapshot).unwrap();
    unknown_phase["phase"] = "unknown-phase".into();
    let mut unknown_field = serde_json::to_value(&snapshot).unwrap();
    unknown_field["unknown_field"] = true.into();
    for payload in [
        serde_json::to_vec(&unknown_phase).unwrap(),
        serde_json::to_vec(&unknown_field).unwrap(),
        b"{".to_vec(),
    ] {
        let tx = immediate(&db).await;
        assert_eq!(
            session_obligations(&tx, ROOT, SESSION)
                .await
                .unwrap()
                .unwrap()
                .snapshot,
            snapshot
        );
        assert_eq!(
            file_obligation(&tx, &file).await.unwrap().unwrap().role,
            ObligationRole::RecoverySource
        );
        let mut corrupt = good.clone().into_active_model();
        corrupt.snapshot = Set(payload);
        corrupt.update(&tx).await.unwrap();
        // Structural validation has never promised to scan opaque payloads.
        assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Present);
        assert!(matches!(
            session_obligations(&tx, ROOT, SESSION).await,
            Err(Error::Schema)
        ));
        assert!(matches!(
            file_obligation(&tx, &file).await,
            Err(Error::Schema)
        ));
        tx.rollback().await.unwrap();
        assert_eq!(
            session::Entity::find_by_id((ROOT.to_owned(), SESSION.to_owned()))
                .one(&db)
                .await
                .unwrap()
                .unwrap(),
            good
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central queue: closed real SQLite connection must never be classified as empty"]
async fn sql_failure_remains_typed_with_its_original_source() {
    let db = database().await;
    db.close_by_ref().await.unwrap();
    let error = schema_state(&db).await.unwrap_err();
    assert!(matches!(&error, Error::Sql(_)));
    assert!(std::error::Error::source(&error).is_some());
}
