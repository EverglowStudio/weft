//! Real Owner/SQLite scheduling contracts with separate local-disk renames.
//! The callback operands use catalog identities, not the local disk's inodes;
//! this exercises recovery dependencies, not an FSKit bridge or mounted session.
use super::*;
use crate::contracts::{Fixture, folder, link, temp};
use std::{fs, os::unix::fs::MetadataExt, path::Path};
use weft_mount_catalog::{Entry, PublicationCallback, PublicationSettlement};
use weft_storage::items::ItemMutation;

const WAIT: std::time::Duration = std::time::Duration::from_secs(15);
const PARENT_OPERATION: &str = "f0000000-0000-4000-8000-000000000001";
const CHILD_OPERATION: &str = "00000000-0000-4000-8000-000000000001";

async fn remove_plan(repository: &Repository, entry: &Entry, operation: &str) -> PublicationIntent {
    let state = repository.state().await.unwrap();
    PublicationIntent {
        operation_id: operation.into(),
        mount_id: repository.config.mount_id.clone(),
        cursor: CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change: PublicationChange::Remove {
            expected: entry.stamp(),
        },
    }
}

fn rename_operand(source: &Entry, destination: &Entry, reverse: bool) -> PublicationCallback {
    assert_eq!(source.parent, destination.parent);
    assert_eq!(source.file_id, destination.file_id);
    if reverse {
        PublicationCallback::RevertRename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    } else {
        PublicationCallback::Rename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    }
}

fn disk_rename(parent: &Path, source: &str, destination: &str) {
    let before = fs::symlink_metadata(parent.join(source)).unwrap();
    assert!(!parent.join(destination).exists());
    fs::rename(parent.join(source), parent.join(destination)).unwrap();
    let after = fs::symlink_metadata(parent.join(destination)).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.dev(), before.dev());
    assert_eq!(after.mode(), before.mode());
    assert!(!parent.join(source).exists());
}

async fn materialize(
    repository: &Repository,
    stage: &StagedPublication,
    disk: &Path,
) -> StagedPublication {
    let source = stage.source.as_ref().unwrap();
    assert!(source.present);
    disk_rename(disk, &source.name, &stage.temporary.name);
    let result = repository
        .callback(
            stage.publication.intent.operation_id.clone(),
            rename_operand(source, &stage.temporary, false),
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Materialized);
    assert!(result.receipt.is_none());
    result.staging
}

async fn reverse(
    repository: &Repository,
    stage: &StagedPublication,
    disk: &Path,
) -> StagedPublication {
    let source = stage.source.as_ref().unwrap();
    disk_rename(disk, &stage.temporary.name, &source.name);
    let result = repository
        .callback(
            stage.publication.intent.operation_id.clone(),
            rename_operand(&stage.temporary, source, true),
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Reverted);
    assert!(result.receipt.is_none() && result.staging.publication.abandonment.is_none());
    result.staging
}

async fn install_successor(
    repository: &Repository,
    stage: StagedPublication,
    disk: &Path,
) -> StagedPublication {
    assert!(matches!(
        stage.publication.intent.change,
        PublicationChange::Put {
            expected: Some(_),
            ..
        }
    ));
    let stage = materialize(repository, &stage, disk).await;
    let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
        unreachable!()
    };
    let mut final_entry = stage.temporary.clone();
    final_entry.parent = desired.parent;
    final_entry.name = desired.name.clone();
    disk_rename(disk, &stage.temporary.name, &final_entry.name);
    let result = repository
        .callback(
            stage.publication.intent.operation_id.clone(),
            rename_operand(&stage.temporary, &final_entry, false),
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(
        result.receipt.as_ref().unwrap().occurrence_id,
        final_entry.occurrence_id
    );
    assert_eq!(
        result.receipt.as_ref().unwrap().file_id,
        final_entry.file_id
    );
    result.staging
}

async fn restored_parent_contract(reopen_reverted_parent: bool) {
    let mut fixture = Fixture::new(vec![
        folder("root"),
        folder("parent"),
        folder("child"),
        link("parent", temp("root"), temp("parent")),
        link("child", temp("parent"), temp("child")),
    ])
    .await;
    let parent = fixture.lookup(OccurrenceId::ROOT, "parent".into()).await;
    let child = fixture.lookup(parent.occurrence_id, "child".into()).await;
    let disk = tempfile::tempdir().unwrap();
    let parent_path = disk.path().join("parent");
    fs::create_dir_all(parent_path.join("child")).unwrap();
    let original_parent = fs::File::open(&parent_path).unwrap();
    let original_child = fs::File::open(parent_path.join("child")).unwrap();
    fixture
        .mutate(vec![ItemMutation::Unlink {
            edge_id: fixture.edges["parent"].clone(),
        }])
        .await;
    let repository = fixture.repository().await;
    let before = repository.cursor().await.unwrap();
    let parent_plan = remove_plan(&repository, &parent, PARENT_OPERATION).await;
    let parent_stage = repository.prepare(parent_plan.clone()).await.unwrap();
    let child_plan = remove_plan(&repository, &child, CHILD_OPERATION).await;
    let child_stage = repository.prepare(child_plan.clone()).await.unwrap();
    let materialized = materialize(&repository, &child_stage, &parent_path).await;
    fixture
        .mutate(vec![ItemMutation::RestoreEdge {
            edge_id: fixture.edges["parent"].clone(),
        }])
        .await;
    let remove = PublicationCallback::Remove {
        file_id: materialized.temporary.file_id,
        native_incarnation: materialized.temporary.native_incarnation,
        parent: materialized.temporary.parent,
        name: materialized.temporary.name.clone(),
    };
    // The actual callback SQL rejects the now-invalid ancestor proof. The
    // namespace is retained and really renamed back before selecting recovery.
    assert!(matches!(
        repository
            .callback(CHILD_OPERATION.into(), remove.clone())
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    assert_eq!(
        repository.staging(CHILD_OPERATION.into()).await.unwrap(),
        materialized
    );
    let child_stage = reverse(&repository, &materialized, &parent_path).await;
    let mut parent_stage = parent_stage;
    if reopen_reverted_parent {
        // Materialize/reverse the parent while its removal proof is valid,
        // then restore the edge again and close the real Owner/SQLite pool.
        fixture
            .mutate(vec![ItemMutation::Unlink {
                edge_id: fixture.edges["parent"].clone(),
            }])
            .await;
        let moved = materialize(&repository, &parent_stage, disk.path()).await;
        parent_stage = reverse(&repository, &moved, disk.path()).await;
        fixture
            .mutate(vec![ItemMutation::RestoreEdge {
                edge_id: fixture.edges["parent"].clone(),
            }])
            .await;
        drop(repository);
        fixture.reopen().await;
    }
    let repository = fixture.repository().await;
    assert_eq!(
        repository.staging(PARENT_OPERATION.into()).await.unwrap(),
        parent_stage
    );
    assert_eq!(
        repository.staging(CHILD_OPERATION.into()).await.unwrap(),
        child_stage
    );
    assert_eq!(repository.cursor().await.unwrap(), before);
    let graph = repository.state().await.unwrap();
    let target = CatalogCursor {
        epoch: graph.epoch.clone(),
        through: graph.change_head,
    };
    let pending = repository.pending(String::new()).await.unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].intent, child_plan);
    assert_eq!(pending[1].intent, parent_plan);
    assert!(matches!(
        repository.advance(before.clone(), target.clone()).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    // A direct child Put really is blocked by the still-active parent Remove;
    // the scheduler must resolve that dependency, not relax this SQL guard.
    let premature = replacement(&repository, &child_stage).await.unwrap();
    assert!(matches!(premature.change, PublicationChange::Put { .. }));
    assert!(matches!(
        repository.supersede(child_plan.clone(), premature).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));

    let mut publication = if reopen_reverted_parent {
        let first = repository.prepare(pending[0].intent.clone()).await.unwrap();
        Publication::resume(first)
    } else {
        let mut publication = Publication::new(parent_stage.clone());
        publication.schedule(child_stage.clone(), true).unwrap();
        publication
    };
    let recovery =
        successor_after_reconcile(&repository, child_stage.clone(), OccurrenceId(0), true)
            .await
            .unwrap();
    assert!(
        matches!(&recovery, Recovery::Ancestor(stage) if stage.publication.intent == parent_plan)
    );
    publication.recovered(recovery).unwrap();
    assert_eq!(publication.frames.len(), 2);
    assert_eq!(publication.frames[0].stage.publication.intent, child_plan);
    assert!(publication.frames[0].recover);
    assert_eq!(publication.frames[1].stage.publication.intent, parent_plan);
    assert!(publication.frames[1].recover);
    assert!(parent_path.is_dir() && parent_path.join("child").is_dir());
    assert!(!disk.path().join(&parent_stage.temporary.name).exists());
    assert!(!parent_path.join(&child_stage.temporary.name).exists());
    let recovery = successor_after_reconcile(&repository, parent_stage, OccurrenceId(0), true)
        .await
        .unwrap();
    assert!(
        matches!(&recovery, Recovery::Ready(stage) if matches!(stage.publication.intent.change, PublicationChange::Put { .. }))
    );
    publication.recovered(recovery).unwrap();
    let next_parent = publication.frames.last().unwrap().stage.clone();
    assert_eq!(publication.frames.len(), 2);
    assert!(publication.frames[0].recover && !publication.frames[1].recover);
    assert_eq!(repository.cursor().await.unwrap(), before);
    assert!(matches!(
        repository.advance(before.clone(), target.clone()).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));

    // Only the real parent forward rename sequence produces its receipt.
    // A recreated scheduler then resumes the still-durable child operation.
    let applied_parent = install_successor(&repository, next_parent, disk.path()).await;
    let original = repository.staging(PARENT_OPERATION.into()).await.unwrap();
    assert!(original.publication.receipt.is_none() && original.publication.abandonment.is_none());
    assert_eq!(
        original.publication.superseded.unwrap().settled_by,
        Some(PublicationSettlement::Applied(
            applied_parent.publication.receipt.clone().unwrap()
        ))
    );
    assert!(matches!(
        repository.advance(before.clone(), target.clone()).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    let mut resumed =
        Publication::resume(repository.staging(CHILD_OPERATION.into()).await.unwrap());
    let recovery = successor_after_reconcile(&repository, child_stage, OccurrenceId(0), true)
        .await
        .unwrap();
    assert!(
        matches!(&recovery, Recovery::Ready(stage) if matches!(stage.publication.intent.change, PublicationChange::Put { .. }))
    );
    resumed.recovered(recovery).unwrap();
    assert_eq!(resumed.frames.len(), 1);
    let applied_child =
        install_successor(&repository, resumed.frames[0].stage.clone(), &parent_path).await;
    let original = repository.staging(CHILD_OPERATION.into()).await.unwrap();
    assert!(original.publication.receipt.is_none() && original.publication.abandonment.is_none());
    assert_eq!(
        original.publication.superseded.unwrap().settled_by,
        Some(PublicationSettlement::Applied(
            applied_child.publication.receipt.unwrap()
        ))
    );
    assert!(matches!(
        repository.callback(CHILD_OPERATION.into(), remove).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    assert!(repository.pending(String::new()).await.unwrap().is_empty());
    repository.advance(before, target.clone()).await.unwrap();
    assert_eq!(repository.cursor().await.unwrap(), target);
    assert_eq!(
        fs::metadata(&parent_path).unwrap().ino(),
        original_parent.metadata().unwrap().ino()
    );
    assert_eq!(
        fs::metadata(parent_path.join("child")).unwrap().ino(),
        original_child.metadata().unwrap().ino()
    );
    assert_eq!(fs::read_dir(disk.path()).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&parent_path).unwrap().count(), 1);
    let after = repository.state().await.unwrap();
    assert_eq!(after.head, graph.head);
    assert_eq!(after.change_head, graph.change_head);
    assert_eq!(after.applied_version, graph.applied_version);
    assert!(
        repository
            .desired(parent.occurrence_id, fixture.edges["child"].clone())
            .await
            .unwrap()
            .is_some()
    );
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn reverted_child_schedules_the_reserved_ancestor_before_its_own_successor() {
    tokio::time::timeout(WAIT, restored_parent_contract(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn reopen_child_uuid_first_recovers_reverted_ancestor_before_child_successor() {
    tokio::time::timeout(WAIT, restored_parent_contract(true))
        .await
        .unwrap();
}
