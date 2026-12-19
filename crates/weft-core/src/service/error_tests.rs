use super::storage_error;
use crate::{ErrorCode, items};
use std::error::Error;
use weft_storage::{
    DatabaseCategory, DatabaseError, StoreError,
    items::ItemError,
    sea_orm::{DbErr, RuntimeErr},
};

const SECRET: &str = "postgres://private:credential@localhost/body?parameter=private-text";

#[test]
fn storage_rpc_mapping_keeps_local_safe_causes_out_of_serialization() {
    let mapped = storage_error(DbErr::Exec(RuntimeErr::Internal(SECRET.into())).into());
    assert_eq!(mapped.code, ErrorCode::Unavailable);
    assert_eq!(mapped.message.as_deref(), Some("database operation failed"));
    assert!(!format!("{mapped:#?}").contains(SECRET));
    let storage = mapped
        .source()
        .unwrap()
        .downcast_ref::<StoreError>()
        .unwrap();
    let safe = storage
        .source()
        .unwrap()
        .downcast_ref::<DatabaseError>()
        .unwrap();
    assert_eq!(safe.category(), DatabaseCategory::Execution);
    assert!(safe.private_cause().is_some());
    assert!(safe.source().is_none());
    let wire = serde_json::to_value(&mapped).unwrap();
    assert_eq!(
        wire,
        serde_json::json!({
            "code": "unavailable", "message": "database operation failed"
        })
    );
}

#[test]
fn item_rpc_mapping_preserves_classification_and_local_database_causes() {
    for (error, expected) in [
        (ItemError::InvalidKey, ErrorCode::InvalidArgument),
        (ItemError::SchemaViolation, ErrorCode::InvalidArgument),
        (ItemError::NotFound, ErrorCode::NotFound),
        (ItemError::Conflict, ErrorCode::Aborted),
        (ItemError::Capacity, ErrorCode::ResourceExhausted),
        (ItemError::Schema, ErrorCode::FailedPrecondition),
        (ItemError::Fenced, ErrorCode::FailedPrecondition),
        (
            ItemError::PropertyNotIndexed {
                property: "rating".into(),
            },
            ErrorCode::FailedPrecondition,
        ),
        (ItemError::RebuildRequired, ErrorCode::FailedPrecondition),
        (
            ItemError::from(DbErr::Query(RuntimeErr::Internal(SECRET.into()))),
            ErrorCode::Unavailable,
        ),
    ] {
        let mapped = items::error(error);
        assert_eq!(mapped.code, expected);
        assert!(!format!("{mapped:#?}").contains(SECRET));
        let wire = serde_json::to_string(&mapped).unwrap();
        assert!(!wire.contains(SECRET));
        assert!(
            serde_json::to_value(&mapped)
                .unwrap()
                .get("source")
                .is_none()
        );
        if let ItemError::Database(error) = mapped
            .source()
            .unwrap()
            .downcast_ref::<ItemError>()
            .unwrap()
        {
            assert_eq!(error.category(), DatabaseCategory::Query);
            assert!(error.private_cause().is_some());
        }
    }
}

#[test]
fn storage_rpc_mapping_keeps_cleanup_branches_and_existing_codes() {
    for (error, expected) in [
        (StoreError::InvalidDatabase, ErrorCode::InvalidArgument),
        (StoreError::Schema, ErrorCode::FailedPrecondition),
        (StoreError::Fenced, ErrorCode::FailedPrecondition),
        (StoreError::BrowserStorage, ErrorCode::Unavailable),
    ] {
        assert_eq!(storage_error(error).code, expected);
    }
    let mapped = storage_error(StoreError::Cleanup {
        primary: Box::new(StoreError::Schema),
        cleanup: Box::new(DbErr::Custom(SECRET.into()).into()),
    });
    assert_eq!(mapped.code, ErrorCode::Unavailable);
    let StoreError::Cleanup { primary, cleanup } = mapped
        .source()
        .unwrap()
        .downcast_ref::<StoreError>()
        .unwrap()
    else {
        panic!("the local Connect error must retain both cleanup branches")
    };
    assert!(matches!(primary.as_ref(), StoreError::Schema));
    let StoreError::Database(error) = cleanup.as_ref() else {
        panic!("cleanup database cause was discarded")
    };
    assert!(error.private_cause().is_some());
    assert!(!serde_json::to_string(&mapped).unwrap().contains(SECRET));
}
