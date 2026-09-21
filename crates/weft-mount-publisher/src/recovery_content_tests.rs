//! Real SQL/CAS and ordinary-disk recovery. Disk operations are independently
//! asserted before fixture callbacks; this does not emulate an FSKit mount.
use super::*;
use crate::content_tests::{Files, install};
use std::{fs, os::unix::fs::MetadataExt};
use weft_mount_catalog::{CallbackObsoleteReason, PublicationCallback, PublicationSettlement};

fn create(stage: &StagedPublication) -> PublicationCallback {
    PublicationCallback::Create {
        parent: stage.temporary.parent,
        name: stage.temporary.name.clone(),
        kind: EntryKind::File,
        link_target: None,
    }
}

fn terminal(stage: &StagedPublication) -> PublicationCallback {
    let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
        unreachable!()
    };
    PublicationCallback::Rename {
        file_id: stage.temporary.file_id,
        native_incarnation: stage.temporary.native_incarnation,
        source_parent: stage.temporary.parent,
        source_name: stage.temporary.name.clone(),
        destination_parent: desired.parent,
        destination_name: desired.name.clone(),
        over_file_id: None,
        over_native_incarnation: None,
    }
}

async fn recovery_contract(remote_after_seal: bool) {
    let mut files = Files::new().await;
    let reserved = files.alias("pending").await;
    let repository = files.sql.repository().await;
    let cursor = repository.cursor().await.unwrap();
    let directory = files.native().directory(&[]).unwrap();
    // A same-incarnation alias is a hardlink in this ordinary-disk fixture.
    // Production uses Create returning the retained FSItem, tested centrally.
    fs::hard_link(
        files.disk.path().join("alpha"),
        files.disk.path().join(&reserved.temporary.name),
    )
    .unwrap();
    assert_eq!(
        fs::metadata(files.disk.path().join("alpha")).unwrap().ino(),
        fs::metadata(files.disk.path().join(&reserved.temporary.name))
            .unwrap()
            .ino()
    );
    let materialized = repository
        .callback(
            reserved.publication.intent.operation_id.clone(),
            create(&reserved),
        )
        .await
        .unwrap()
        .staging;
    assert_eq!(materialized.phase, PublicationStagePhase::Materialized);
    let sealed = files.seal().await;
    assert_eq!(sealed.size, 84);
    assert_eq!(
        directory
            .observe(&materialized.temporary.name)
            .unwrap()
            .unwrap()
            .size,
        84
    );
    assert_eq!(materialized.temporary.file.as_ref().unwrap().size, 78);
    let current = repository
        .entry(materialized.temporary.occurrence_id)
        .await
        .unwrap();
    assert_eq!(current.file.as_ref(), Some(&sealed));
    assert_eq!(
        current.native_incarnation,
        materialized.temporary.native_incarnation
    );
    if remote_after_seal {
        files.change(vec![]).await;
    }
    let rejected = repository
        .callback(
            materialized.publication.intent.operation_id.clone(),
            terminal(&materialized),
        )
        .await
        .unwrap_err();
    assert_eq!(
        crate::gate::obsolete(&rejected),
        Some(CallbackObsoleteReason::SameIncarnationContentChanged)
    );
    assert_eq!(
        repository
            .staging(materialized.publication.intent.operation_id.clone())
            .await
            .unwrap(),
        materialized
    );
    assert!(!files.disk.path().join("pending").exists());
    // The failed forward is not installation. Reverse the exact temporary name
    // on disk, then preserve that fact through the real RevertRemove SQL path.
    directory
        .remove(&materialized.temporary.name, EntryKind::File)
        .unwrap();
    let reversed = repository
        .callback(
            materialized.publication.intent.operation_id.clone(),
            PublicationCallback::RevertRemove {
                file_id: materialized.temporary.file_id,
                native_incarnation: materialized.temporary.native_incarnation,
                parent: materialized.temporary.parent,
                name: materialized.temporary.name.clone(),
            },
        )
        .await
        .unwrap()
        .staging;
    assert_eq!(reversed.phase, PublicationStagePhase::Reverted);
    assert!(reversed.publication.receipt.is_none());
    assert_eq!(repository.file(current.file_id).await.unwrap().file, sealed);
    assert_eq!(repository.cursor().await.unwrap(), cursor);
    drop(repository);
    files.sql.reopen().await;
    let repository = files.sql.repository().await;
    assert_eq!(
        repository
            .staging(reversed.publication.intent.operation_id.clone())
            .await
            .unwrap(),
        reversed
    );
    let first = successor_after_reconcile(&repository, reversed.clone(), OccurrenceId(0), false)
        .await
        .unwrap();
    let (successor, content_path) = if remote_after_seal {
        let Recovery::Dependency {
            stage,
            recover: false,
        } = first
        else {
            panic!("present current alias must publish content first")
        };
        assert!(crate::executor::content_replacement(&stage));
        assert!(stage.source.as_ref().unwrap().present);
        assert_eq!(stage.source.as_ref().unwrap().file.as_ref(), Some(&sealed));
        assert_eq!(stage.temporary.file.as_ref(), Some(&files.new_file));
        assert_ne!(
            stage.temporary.native_incarnation,
            current.native_incarnation
        );
        // Discovery/reopen reuses the same pending dependency, not another ID.
        match successor_after_reconcile(&repository, reversed.clone(), OccurrenceId(0), false)
            .await
            .unwrap()
        {
            Recovery::Dependency {
                stage: repeated,
                recover: true,
            } => assert_eq!(repeated, stage),
            _ => panic!("must reuse the pending present-alias publication"),
        }
        assert_eq!(repository.file(current.file_id).await.unwrap().file, sealed);
        let materialized = files.create(&repository, &stage).await;
        let name = materialized.source.as_ref().unwrap().name.clone();
        directory
            .rename(&materialized.temporary.name, &directory, &name, true)
            .unwrap();
        let installed = repository
            .callback(
                materialized.publication.intent.operation_id.clone(),
                install(&materialized),
            )
            .await
            .unwrap();
        assert_eq!(installed.staging.phase, PublicationStagePhase::Applied);
        assert_eq!(
            repository.file(current.file_id).await.unwrap().file,
            files.new_file
        );
        assert!(
            repository
                .staging(reversed.publication.intent.operation_id.clone())
                .await
                .unwrap()
                .publication
                .receipt
                .is_none()
        );
        let Recovery::Ready(successor) =
            successor_after_reconcile(&repository, reversed.clone(), OccurrenceId(0), false)
                .await
                .unwrap()
        else {
            panic!("canonical current now permits source-less successor")
        };
        assert_eq!(
            successor.temporary.native_incarnation,
            installed.receipt.unwrap().native_incarnation
        );
        (successor, name)
    } else {
        let Recovery::Ready(successor) = first else {
            panic!("same-incarnation seal needs no content dependency")
        };
        assert_eq!(
            successor.temporary.native_incarnation,
            current.native_incarnation
        );
        assert_eq!(successor.temporary.file.as_ref(), Some(&sealed));
        (successor, "alpha".into())
    };
    assert!(successor.source.is_none());
    assert_ne!(
        successor.temporary.occurrence_id,
        reversed.temporary.occurrence_id
    );
    let predecessor = repository
        .staging(reversed.publication.intent.operation_id.clone())
        .await
        .unwrap();
    assert!(
        predecessor
            .publication
            .superseded
            .as_ref()
            .unwrap()
            .settled_by
            .is_none()
    );
    assert!(matches!(
        repository
            .callback(
                reversed.publication.intent.operation_id.clone(),
                create(&reversed)
            )
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    let wanted = if remote_after_seal {
        &files.new_file
    } else {
        &sealed
    };
    assert_eq!(successor.temporary.file.as_ref(), Some(wanted));
    fs::hard_link(
        files.disk.path().join(content_path),
        files.disk.path().join(&successor.temporary.name),
    )
    .unwrap();
    let materialized = repository
        .callback(
            successor.publication.intent.operation_id.clone(),
            create(&successor),
        )
        .await
        .unwrap()
        .staging;
    directory
        .rename(&materialized.temporary.name, &directory, "pending", false)
        .unwrap();
    let applied = repository
        .callback(
            materialized.publication.intent.operation_id.clone(),
            terminal(&materialized),
        )
        .await
        .unwrap();
    assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(
        fs::metadata(files.disk.path().join("pending"))
            .unwrap()
            .len(),
        wanted.size
    );
    let original = repository
        .staging(reversed.publication.intent.operation_id.clone())
        .await
        .unwrap();
    assert!(matches!(
        original.publication.superseded.unwrap().settled_by,
        Some(PublicationSettlement::Applied(_))
    ));
    assert_eq!(
        repository.cursor().await.unwrap(),
        cursor,
        "only the complete round may advance the cursor"
    );
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn sealed_alias_reverses_and_reopens_without_changing_incarnation() {
    tokio::time::timeout(std::time::Duration::from_secs(15), recovery_contract(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn remote_content_dependency_precedes_reopened_source_less_successor() {
    tokio::time::timeout(std::time::Duration::from_secs(15), recovery_contract(true))
        .await
        .unwrap();
}
