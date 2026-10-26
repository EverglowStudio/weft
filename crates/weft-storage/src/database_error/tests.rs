use super::*;
use crate::{StoreError, items::ItemError, jobs::JobError};
use std::error::Error;

const SECRET: &str = "postgres://private:credential@localhost/library?body=private-text";

#[derive(Clone, Copy)]
struct MustNotFormat;

impl fmt::Display for MustNotFormat {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("the sensitive driver cause must not be formatted")
    }
}

impl fmt::Debug for MustNotFormat {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("the sensitive driver cause must not be debugged")
    }
}

impl Error for MustNotFormat {}

fn assert_safe_chain(error: &(dyn Error + 'static)) {
    let mut current = Some(error);
    let mut depth = 0;
    while let Some(error) = current {
        assert!(!error.to_string().contains(SECRET));
        assert!(!format!("{error:?}").contains(SECRET));
        assert!(!format!("{error:#?}").contains(SECRET));
        assert!(error.downcast_ref::<DbErr>().is_none());
        current = error.source();
        depth += 1;
        assert!(depth <= 4);
    }
}

#[test]
fn public_formats_chains_and_item_serialization_never_visit_private_causes() {
    for cause in [
        DbErr::Custom(SECRET.into()),
        DbErr::Exec(RuntimeErr::Internal(SECRET.into())),
        DbErr::TryIntoErr {
            from: SECRET,
            into: SECRET,
            source: Arc::new(MustNotFormat),
        },
    ] {
        let error = DatabaseError::from(cause);
        let clone = error.clone();
        assert!(std::ptr::eq(
            error.private_cause().unwrap(),
            clone.private_cause().unwrap()
        ));
        assert!(error.source().is_none());
        for public in [
            Box::new(StoreError::from(error.clone())) as Box<dyn Error>,
            Box::new(ItemError::from(error.clone())),
            Box::new(JobError::from(error.clone())),
        ] {
            assert_safe_chain(public.as_ref());
        }
        let item = ItemError::from(error.clone());
        let wire = serde_json::to_string(&item).unwrap();
        assert!(!wire.contains(SECRET));
        assert!(!wire.contains("cause"));
        let received: ItemError = serde_json::from_str(&wire).unwrap();
        assert_eq!(received, item);
        let ItemError::Database(received) = received else {
            panic!("database classification must survive serialization")
        };
        assert_eq!(received.category(), error.category());
        assert!(received.private_cause().is_none());
        assert_safe_chain(&received);
    }
}

#[test]
fn cleanup_keeps_separate_private_causes_behind_safe_boundaries() {
    let error = StoreError::Cleanup {
        primary: Box::new(DbErr::Exec(RuntimeErr::Internal(SECRET.into())).into()),
        cleanup: Box::new(DbErr::ConnectionAcquire(ConnAcquireErr::ConnectionClosed).into()),
    };
    assert_safe_chain(&error);
    let StoreError::Cleanup { primary, cleanup } = &error else {
        unreachable!()
    };
    for (error, expected) in [
        (primary.as_ref(), DatabaseCategory::Execution),
        (cleanup.as_ref(), DatabaseCategory::PoolClosed),
    ] {
        let StoreError::Database(error) = error else {
            panic!("both errors retain their database classification")
        };
        assert_eq!(error.category(), expected);
        assert!(error.private_cause().is_some());
    }
    let job = JobError::Cleanup {
        primary: Arc::new(DbErr::Exec(RuntimeErr::Internal(SECRET.into())).into()),
        cleanup: Arc::new(DbErr::Custom(SECRET.into()).into()),
    };
    assert_safe_chain(&job);
    let JobError::Cleanup { primary, cleanup } = job else {
        unreachable!()
    };
    assert_safe_chain(primary.as_ref());
    assert_safe_chain(cleanup.as_ref());
}

#[test]
fn database_categories_do_not_parse_or_format_driver_messages() {
    for (cause, expected) in [
        (
            DbErr::ConnectionAcquire(ConnAcquireErr::Timeout),
            DatabaseCategory::PoolTimeout,
        ),
        (
            DbErr::ConnectionAcquire(ConnAcquireErr::ConnectionClosed),
            DatabaseCategory::PoolClosed,
        ),
        (
            DbErr::Conn(RuntimeErr::Internal(SECRET.into())),
            DatabaseCategory::Connection,
        ),
        (
            DbErr::Exec(RuntimeErr::Internal("23505".into())),
            DatabaseCategory::Execution,
        ),
        (
            DbErr::Query(RuntimeErr::Internal("1555".into())),
            DatabaseCategory::Query,
        ),
        (DbErr::Type(SECRET.into()), DatabaseCategory::Conversion),
        (
            DbErr::RecordNotFound(SECRET.into()),
            DatabaseCategory::RecordNotFound,
        ),
        (
            DbErr::RecordNotInserted,
            DatabaseCategory::RecordNotInserted,
        ),
        (DbErr::RecordNotUpdated, DatabaseCategory::RecordNotUpdated),
        (DbErr::Migration(SECRET.into()), DatabaseCategory::Migration),
        (DbErr::Custom(SECRET.into()), DatabaseCategory::Internal),
    ] {
        let error = DatabaseError::from(cause);
        assert_eq!(error.category(), expected);
        assert_eq!(error.code(), None, "text is never treated as a driver code");
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn sqlx_pool_failure_categories_survive_listener_wrapping() {
    for (cause, expected) in [
        (sea_orm::SqlxError::PoolClosed, DatabaseCategory::PoolClosed),
        (
            sea_orm::SqlxError::PoolTimedOut,
            DatabaseCategory::PoolTimeout,
        ),
    ] {
        let error = DatabaseError::from(DbErr::Conn(RuntimeErr::SqlxError(Arc::new(cause))));
        assert_eq!(error.category(), expected);
        assert_eq!(error.code(), None);
    }
}

#[test]
fn remote_diagnostics_accept_only_bounded_backend_codes() {
    for (backend, valid) in [("sqlite", "1555"), ("postgres", "23505")] {
        let wire = serde_json::json!({
            "category": "execution", "code": {"backend": backend, "value": valid}
        });
        let error: DatabaseError = serde_json::from_value(wire).unwrap();
        assert!(error.private_cause().is_none());
        assert_eq!(error.code().unwrap().value(), valid);
        assert_eq!(error.code().unwrap().backend().as_str(), backend);
        for invalid in [
            SECRET,
            "",
            "0",
            "-1",
            "00001",
            "2147483648",
            "23p01",
            "23505\n",
        ] {
            // Numeric five-character SQLSTATEs (including 00001) are valid.
            if backend == "postgres"
                && invalid.len() == 5
                && invalid.bytes().all(|byte| byte.is_ascii_digit())
            {
                continue;
            }
            let wire = serde_json::json!({
                "category": "execution", "code": {"backend": backend, "value": invalid}
            });
            let error = serde_json::from_value::<DatabaseError>(wire).unwrap_err();
            assert!(!error.to_string().contains(SECRET));
        }
    }
}
