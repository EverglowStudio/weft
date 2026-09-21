use super::*;
use weft_mount_catalog::{FileId, OccurrenceId};

#[tokio::test]
async fn rejection_is_sticky_for_every_attempt_and_requires_every_acknowledgement() {
    let gate = Gate::new();
    gate.session(Some("rejection-session".into())).unwrap();
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let leases: Vec<_> = (0..MAX_CALLBACK_ATTEMPTS)
        .map(|_| gate.admit(&ticket, &expected).unwrap())
        .collect();
    let reason = CallbackObsoleteReason::DesiredFileChanged;
    assert_eq!(
        obsolete(
            &leases[0]
                .record(Err::<(), _>(rejected(reason)))
                .unwrap_err()
        ),
        Some(reason)
    );
    gate.seal(&ticket).unwrap();
    let mut drain = Box::pin(gate.drain(&ticket));
    for lease in leases {
        assert!(futures::poll!(&mut drain).is_pending());
        assert_eq!(lease.rejection().unwrap(), Some(reason));
        lease.finish_rejected(reason).unwrap();
    }
    assert_eq!(drain.await.unwrap(), Disposition::Rejected(reason));
    let next = gate.arm("operation", expected.clone()).unwrap();
    assert!(matches!(
        gate.admit(&ticket, &expected),
        Err(Error::CallbackMismatch)
    ));
    let fresh = gate.admit(&next, &expected).unwrap();
    assert_eq!(fresh.rejection().unwrap(), None);
    fresh.finish(Ok(())).unwrap();
    gate.seal(&next).unwrap();
    assert_eq!(gate.drain(&next).await.unwrap(), Disposition::Applied);
}

#[tokio::test]
async fn mixed_or_dropped_attempts_reach_both_task_result_and_step_failure() {
    for mixed in [true, false] {
        let gate = Gate::new();
        gate.session(Some("session".into())).unwrap();
        let expected = rename();
        let ticket = gate.arm("operation", expected.clone()).unwrap();
        let first = gate.admit(&ticket, &expected).unwrap();
        let second = gate.admit(&ticket, &expected).unwrap();
        let reason = CallbackObsoleteReason::DesiredFileChanged;
        first.record(Err::<(), _>(rejected(reason))).unwrap_err();
        if mixed {
            assert!(matches!(
                second.finish(Ok(())),
                Err(Error::CallbackMismatch)
            ));
        } else {
            drop(second);
        }
        let error = first.finish_rejected(reason).unwrap_err();
        assert!(
            obsolete(&error).is_none(),
            "B must not acknowledge a naked marker"
        );
        gate.seal(&ticket).unwrap();
        assert!(gate.drain(&ticket).await.is_err());
    }
}

#[tokio::test]
async fn nested_rejection_and_reply_failure_never_become_control_results() {
    let gate = Gate::new();
    gate.session(Some("session".into())).unwrap();
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let lease = gate.admit(&ticket, &expected).unwrap();
    let wrapped = Error::combine(
        Err::<(), _>(rejected(CallbackObsoleteReason::DesiredFileChanged)),
        Err(Error::ReplyLost),
    );
    let error = lease.finish(wrapped).unwrap_err();
    assert!(matches!(error, Error::Cleanup { .. }));
    assert_eq!(obsolete(&error), None);
    gate.seal(&ticket).unwrap();
    assert!(matches!(
        gate.drain(&ticket).await,
        Err(Error::Cleanup { .. })
    ));
    let ticket = gate.arm("rollback-operation", expected.clone()).unwrap();
    let lease = gate.admit(&ticket, &expected).unwrap();
    let rollback = Error::Catalog(CatalogError::Rollback {
        primary: Box::new(CatalogError::ObsoleteRejected {
            reason: CallbackObsoleteReason::DesiredFileChanged,
        }),
        rollback: Arc::new(weft_storage::sea_orm::DbErr::Custom(
            "rollback failed".into(),
        )),
    });
    assert_eq!(obsolete(&rollback), None);
    assert!(matches!(
        lease.finish(Err::<(), _>(rollback)),
        Err(Error::Catalog(CatalogError::Rollback { .. }))
    ));
    gate.seal(&ticket).unwrap();
    assert!(matches!(
        gate.drain(&ticket).await,
        Err(Error::Catalog(CatalogError::Rollback { .. }))
    ));
}

fn rename() -> PublicationCallback {
    PublicationCallback::Rename {
        file_id: FileId(3),
        native_incarnation: 3,
        source_parent: OccurrenceId::ROOT,
        source_name: ".weft-publish-00000000-0000-4000-8000-000000000001".into(),
        destination_parent: OccurrenceId::ROOT,
        destination_name: "final".into(),
        over_file_id: None,
        over_native_incarnation: None,
    }
}

#[tokio::test]
async fn a_sealed_step_joins_every_admitted_callback_and_rejects_late_tickets() {
    let gate = Gate::new();
    gate.session(Some("session".into())).unwrap();
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let first = gate.admit(&ticket, &expected).unwrap();
    let duplicate = gate.admit(&ticket, &expected).unwrap();
    gate.seal(&ticket).unwrap();
    assert!(matches!(
        gate.admit(&ticket, &expected),
        Err(Error::CallbackMismatch)
    ));
    let mut drained = Box::pin(gate.drain(&ticket));
    assert!(futures::poll!(&mut drained).is_pending());
    first.finish(Ok(())).unwrap();
    assert!(futures::poll!(&mut drained).is_pending());
    duplicate.finish(Ok(())).unwrap();
    drained.await.unwrap();
    let next = gate.arm("operation", expected.clone()).unwrap();
    assert!(next.step > ticket.step);
    assert!(matches!(
        gate.admit(&ticket, &expected),
        Err(Error::CallbackMismatch)
    ));
    gate.admit(&next, &expected)
        .unwrap()
        .finish(Ok(()))
        .unwrap();
    gate.seal(&next).unwrap();
    gate.drain(&next).await.unwrap();
}

#[tokio::test]
async fn ordinary_operands_with_the_same_inode_are_not_publisher_callbacks() {
    let gate = Gate::new();
    gate.session(Some("session".into())).unwrap();
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let mut ordinary = expected.clone();
    if let PublicationCallback::Rename { source_name, .. } = &mut ordinary {
        *source_name = "ordinary".into();
    }
    assert!(matches!(
        gate.admit(&ticket, &ordinary),
        Err(Error::CallbackMismatch)
    ));
    let mut other_session = ticket.clone();
    other_session.session_id = "retired-session".into();
    assert!(matches!(
        gate.admit(&other_session, &expected),
        Err(Error::CallbackMismatch)
    ));
    gate.admit(&ticket, &expected)
        .unwrap()
        .finish(Ok(()))
        .unwrap();
    gate.seal(&ticket).unwrap();
    gate.drain(&ticket).await.unwrap();
}

#[tokio::test]
async fn a_dropped_internal_callback_lease_cannot_manufacture_successful_drain() {
    let gate = Gate::new();
    gate.session(Some("session".into())).unwrap();
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let lease = gate.admit(&ticket, &expected).unwrap();
    gate.seal(&ticket).unwrap();
    drop(lease);
    assert!(matches!(gate.drain(&ticket).await, Err(Error::ReplyLost)));
}

#[tokio::test]
async fn callback_attempt_budget_and_quiescent_proof_require_full_drain() {
    let gate = Gate::new();
    gate.session(Some("bounded-session".into())).unwrap();
    assert_eq!(gate.quiescent().unwrap(), ("bounded-session".into(), 0));
    let expected = rename();
    let ticket = gate.arm("operation", expected.clone()).unwrap();
    let mut leases = Vec::new();
    for _ in 0..MAX_CALLBACK_ATTEMPTS {
        leases.push(gate.admit(&ticket, &expected).unwrap());
    }
    assert!(matches!(
        gate.admit(&ticket, &expected),
        Err(Error::Capacity)
    ));
    gate.seal(&ticket).unwrap();
    assert!(matches!(
        gate.quiescent(),
        Err(Error::ReconciliationRequired)
    ));
    let mut drain = Box::pin(gate.drain(&ticket));
    for lease in leases {
        assert!(futures::poll!(&mut drain).is_pending());
        lease.finish(Ok(())).unwrap();
    }
    drain.await.unwrap();
    assert_eq!(gate.quiescent().unwrap(), (ticket.session_id, ticket.step));
}

#[tokio::test]
async fn replacement_ticket_fences_source_and_over_incarnations_with_the_same_file_id() {
    let gate = Gate::new();
    gate.session(Some("replacement-session".into())).unwrap();
    let mut expected = rename();
    if let PublicationCallback::Rename {
        native_incarnation,
        over_file_id,
        over_native_incarnation,
        ..
    } = &mut expected
    {
        *native_incarnation = 41;
        *over_file_id = Some(FileId(3));
        *over_native_incarnation = Some(17);
    }
    let ticket = gate.arm("content-operation", expected.clone()).unwrap();
    for (source, over_file, over_incarnation) in [
        (17, Some(FileId(3)), Some(17)),
        (41, Some(FileId(3)), Some(41)),
        (0, Some(FileId(3)), Some(17)),
        (41, Some(FileId(3)), None),
        (41, None, Some(17)),
        (41, None, None),
    ] {
        let mut stale = expected.clone();
        if let PublicationCallback::Rename {
            native_incarnation,
            over_file_id,
            over_native_incarnation,
            ..
        } = &mut stale
        {
            *native_incarnation = source;
            *over_file_id = over_file;
            *over_native_incarnation = over_incarnation;
        }
        assert!(matches!(
            gate.admit(&ticket, &stale),
            Err(Error::CallbackMismatch)
        ));
    }
    let accepted = gate.admit(&ticket, &expected).unwrap();
    gate.seal(&ticket).unwrap();
    let mut drain = Box::pin(gate.drain(&ticket));
    assert!(futures::poll!(&mut drain).is_pending());
    accepted.finish(Err::<(), _>(Error::ReplyLost)).unwrap_err();
    assert!(matches!(drain.await, Err(Error::ReplyLost)));
    let next = gate.arm("content-operation", expected.clone()).unwrap();
    assert!(matches!(
        gate.admit(&ticket, &expected),
        Err(Error::CallbackMismatch)
    ));
    gate.admit(&next, &expected)
        .unwrap()
        .finish(Ok(()))
        .unwrap();
    gate.seal(&next).unwrap();
    gate.drain(&next).await.unwrap();
}
