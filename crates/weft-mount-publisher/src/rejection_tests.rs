//! Real callback SQL and owned lane contracts. A controlled admission ticket is
//! not a mounted syscall, SDK reply, or evidence of kernel EAGAIN delivery.
use super::*;
use crate::{content_tests::Files, gate::Disposition};
use tokio::sync::oneshot;
use weft_mount_catalog::{CallbackObsoleteReason, PublicationChange};
use weft_storage::items::{ItemMutation, ItemRef};

const WAIT: std::time::Duration = std::time::Duration::from_secs(15);

fn create(stage: &StagedPublication) -> PublicationCallback {
    PublicationCallback::Create {
        parent: stage.temporary.parent,
        name: stage.temporary.name.clone(),
        kind: stage.temporary.kind,
        link_target: None,
    }
}

#[tokio::test]
async fn obsolete_reservation_yields_before_arm_without_allocating_a_blind_successor() {
    let files = Files::new().await;
    let stage = files.alias("pending").await;
    files.change(vec![]).await;
    let repository = files.sql.repository().await;
    let pending = repository.pending(String::new()).await.unwrap();
    let gate = Gate::new();
    gate.session(Some("preflight".into())).unwrap();
    let executor = Executor {
        repository: repository.clone(),
        native: files.native(),
        gate: gate.clone(),
        inspector: None,
    };
    assert!(matches!(
        executor.publish(stage.clone()).await.unwrap(),
        crate::executor::Forward::Obsolete
    ));
    assert_eq!(gate.quiescent().unwrap().1, 0);
    assert!(!files.disk.path().join(&stage.temporary.name).exists());
    assert_eq!(
        repository
            .staging(stage.publication.intent.operation_id.clone())
            .await
            .unwrap(),
        stage
    );
    assert_eq!(repository.pending(String::new()).await.unwrap(), pending);
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn actual_sql_rejection_survives_observer_drop_and_aba_until_all_replies_drain() {
    tokio::time::timeout(WAIT, async {
        let mut files = Files::new().await;
        let stage = files.alias("pending").await;
        let repository = files.sql.repository().await;
        let cursor = repository.cursor().await.unwrap();
        let publisher = Publisher::open(files.sql.owner.clone(), files.sql.config.clone())
            .await
            .unwrap();
        publisher
            .0
            .gate
            .session(Some("test-session".into()))
            .unwrap();
        let actual = create(&stage);
        let ticket = publisher
            .0
            .gate
            .arm(&stage.publication.intent.operation_id, actual.clone())
            .unwrap();
        files.change(vec![]).await;
        let reason = CallbackObsoleteReason::DesiredFileChanged;
        let (entered, entry) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let first = publisher
            .callback(ticket.clone(), actual.clone(), move |result| async move {
                assert_eq!(obsolete(&result.unwrap_err()), Some(reason));
                entered.send(()).unwrap();
                released.await.unwrap();
                Ok(())
            })
            .unwrap();
        entry.await.unwrap();
        drop(first);
        // Restore the original graph file while the first real callback SQL
        // result awaits its reply. A second SQL Create would now be admissible.
        files
            .sql
            .mutate(vec![ItemMutation::SetFile {
                item: ItemRef::Id(files.old[0].canonical_item_id.clone()),
                file: files.old[0].file.clone().unwrap(),
            }])
            .await;
        let second = publisher
            .callback(ticket.clone(), actual.clone(), move |result| async move {
                assert_eq!(obsolete(&result.unwrap_err()), Some(reason));
                Ok(())
            })
            .unwrap();
        publisher.0.gate.seal(&ticket).unwrap();
        let mut drain = Box::pin(publisher.0.gate.drain(&ticket));
        assert!(futures::poll!(&mut drain).is_pending());
        let mut result = Box::pin(second.wait());
        assert!(futures::poll!(&mut result).is_pending());
        release.send(()).unwrap();
        assert_eq!(obsolete(&result.await.unwrap_err()), Some(reason));
        assert_eq!(drain.await.unwrap(), Disposition::Rejected(reason));
        assert_eq!(
            repository
                .staging(stage.publication.intent.operation_id.clone())
                .await
                .unwrap(),
            stage
        );
        assert_eq!(repository.cursor().await.unwrap(), cursor);
        assert!(matches!(
            publisher.callback(ticket, actual, |_| async { Ok(()) }),
            Err(Error::CallbackMismatch)
        ));
        for _ in 0..2 {
            publisher.close().await.unwrap();
        }
        drop(publisher);
        drop(repository);
        files.sql.reopen().await;
        assert_eq!(
            files
                .sql
                .repository()
                .await
                .staging(stage.publication.intent.operation_id.clone())
                .await
                .unwrap(),
            stage
        );
        files.sql.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn negative_reply_cleanup_failures_remain_in_task_gate_and_repeated_close() {
    tokio::time::timeout(WAIT, async {
        for failure in [
            Error::ReplyLost,
            rustix::io::Errno::IO.into(),
            Error::Cleanup {
                cause: Arc::new(Error::ReplyLost),
                cleanup: Arc::new(Error::CallbackMismatch),
            },
        ] {
            let files = Files::new().await;
            let stage = files.alias("pending").await;
            files.change(vec![]).await;
            let publisher = Publisher::open(files.sql.owner.clone(), files.sql.config.clone())
                .await
                .unwrap();
            publisher
                .0
                .gate
                .session(Some("test-session".into()))
                .unwrap();
            let actual = create(&stage);
            let ticket = publisher
                .0
                .gate
                .arm(&stage.publication.intent.operation_id, actual.clone())
                .unwrap();
            let task = publisher
                .callback(ticket.clone(), actual, move |result| async move {
                    assert_eq!(
                        obsolete(&result.unwrap_err()),
                        Some(CallbackObsoleteReason::DesiredFileChanged)
                    );
                    Err(failure)
                })
                .unwrap();
            publisher.0.gate.seal(&ticket).unwrap();
            let error = task.wait().await.unwrap_err();
            assert!(matches!(error, Error::Cleanup { .. }));
            assert_eq!(obsolete(&error), None);
            assert!(matches!(
                publisher.0.gate.drain(&ticket).await,
                Err(Error::Cleanup { .. })
            ));
            let first = format!("{:?}", publisher.close().await.unwrap_err());
            assert_eq!(format!("{:?}", publisher.close().await.unwrap_err()), first);
            assert_eq!(
                files
                    .sql
                    .repository()
                    .await
                    .staging(stage.publication.intent.operation_id.clone())
                    .await
                    .unwrap(),
                stage
            );
            files.sql.owner.close().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn generic_sql_conflict_is_fatal_even_when_negative_reply_returns_ok() {
    let files = Files::new().await;
    let stage = files.alias("pending").await;
    let publisher = Publisher::open(files.sql.owner.clone(), files.sql.config.clone())
        .await
        .unwrap();
    publisher
        .0
        .gate
        .session(Some("test-session".into()))
        .unwrap();
    let mut actual = create(&stage);
    if let PublicationCallback::Create { kind, .. } = &mut actual {
        *kind = EntryKind::Directory;
    }
    let ticket = publisher
        .0
        .gate
        .arm(&stage.publication.intent.operation_id, actual.clone())
        .unwrap();
    let task = publisher
        .callback(ticket.clone(), actual, |result| async move {
            assert!(matches!(
                result,
                Err(Error::Catalog(CatalogError::Conflict))
            ));
            Ok(())
        })
        .unwrap();
    publisher.0.gate.seal(&ticket).unwrap();
    assert!(matches!(
        task.wait().await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    assert!(matches!(
        publisher.0.gate.drain(&ticket).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    for _ in 0..2 {
        assert!(matches!(
            publisher.close().await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
    }
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn rejection_requires_durable_reserved_phase_and_real_temporary_absence() {
    let files = Files::new().await;
    let stage = files.alias("pending").await;
    let repository = files.sql.repository().await;
    let gate = Gate::new();
    gate.session(Some("namespace-proof".into())).unwrap();
    let executor = Executor {
        repository: repository.clone(),
        native: files.native(),
        gate,
        inspector: None,
    };
    let rejected = Disposition::Rejected(CallbackObsoleteReason::DesiredFileChanged);
    assert!(executor.not_installed(&stage, rejected).await.unwrap());
    let directory = files.native().directory(&[]).unwrap();
    directory
        .create(&stage.temporary.name, EntryKind::File, None)
        .unwrap();
    assert!(matches!(
        executor.not_installed(&stage, rejected).await,
        Err(Error::Cleanup { .. })
    ));
    directory
        .remove(&stage.temporary.name, EntryKind::File)
        .unwrap();
    let applied = repository
        .callback(
            stage.publication.intent.operation_id.clone(),
            create(&stage),
        )
        .await
        .unwrap();
    assert_eq!(applied.staging.phase, PublicationStagePhase::Materialized);
    assert!(matches!(
        executor.not_installed(&stage, rejected).await,
        Err(Error::Cleanup { .. })
    ));
    assert!(matches!(
        stage.publication.intent.change,
        PublicationChange::Put { expected: None, .. }
    ));
    files.sql.owner.close().await.unwrap();
}
