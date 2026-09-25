//! Real descriptor operations precede real SQL callbacks. Catalog identities
//! are not ordinary-disk inode numbers; this is not mounted callback evidence.
use super::*;

fn rename(from: &Entry, to: &Entry, over: Option<&Entry>) -> PublicationCallback {
    PublicationCallback::Rename {
        file_id: from.file_id,
        native_incarnation: from.native_incarnation,
        source_parent: from.parent,
        source_name: from.name.clone(),
        destination_parent: to.parent,
        destination_name: to.name.clone(),
        over_file_id: over.map(|entry| entry.file_id),
        over_native_incarnation: over.map(|entry| entry.native_incarnation),
    }
}

fn remove(entry: &Entry) -> PublicationCallback {
    PublicationCallback::Remove {
        file_id: entry.file_id,
        native_incarnation: entry.native_incarnation,
        parent: entry.parent,
        name: entry.name.clone(),
    }
}

async fn callback(
    repository: &Repository,
    stage: &StagedPublication,
    value: PublicationCallback,
) -> PublicationCallbackResult {
    repository
        .callback(stage.publication.intent.operation_id.clone(), value)
        .await
        .unwrap()
}

#[tokio::test]
async fn planner_mixed_put_drains_both_slots_and_remaining_alias_across_reopen() {
    for moved in [false, true] {
        let mut files = Files::new().await;
        let destination = files
            .sql
            .lookup(OccurrenceId::ROOT, "destination".into())
            .await;
        fs::create_dir(files.disk.path().join("destination")).unwrap();
        let old = files.old[0].clone();
        let mut held = fs::File::open(files.disk.path().join("alpha")).unwrap();
        files
            .change(vec![if moved {
                ItemMutation::MoveEdge {
                    edge_id: old.entry_id.clone().unwrap(),
                    parent: ItemRef::Id(destination.canonical_item_id.clone()),
                    order: ItemOrderTarget::End,
                }
            } else {
                ItemMutation::SetEdgeName {
                    edge_id: old.entry_id.clone().unwrap(),
                    name: "renamed".into(),
                }
            }])
            .await;
        let repository = files.sql.repository().await;
        let cursor = repository.cursor().await.unwrap();
        let intent = plan_for(&repository, old.occurrence_id).await;
        let target = intent.cursor.clone();
        let stage = repository.prepare(intent).await.unwrap();
        assert!(stage.old_temporary.is_some());
        assert_ne!(stage.temporary.native_incarnation, old.native_incarnation);
        assert_eq!(stage.temporary.file_id, old.file_id);
        let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
            unreachable!()
        };
        assert_eq!(
            desired.parent,
            if moved {
                destination.occurrence_id
            } else {
                OccurrenceId::ROOT
            }
        );
        let name = desired.name.clone();
        let parent = if moved {
            files.disk.path().join("destination")
        } else {
            files.disk.path().to_owned()
        };
        let native = Native::open(&parent, FileId(fs::metadata(&parent).unwrap().ino())).unwrap();
        let directory = native.directory(&[]).unwrap();
        directory
            .create(&stage.temporary.name, EntryKind::File, None)
            .unwrap();
        fs::copy(
            files.disk.path().join("new-content"),
            parent.join(&stage.temporary.name),
        )
        .unwrap();
        let created = callback(
            &repository,
            &stage,
            PublicationCallback::Create {
                parent: stage.temporary.parent,
                name: stage.temporary.name.clone(),
                kind: EntryKind::File,
                link_target: None,
            },
        )
        .await;
        assert_eq!(created.staging.phase, PublicationStagePhase::Materialized);
        assert!(created.receipt.is_none());
        drop(repository);
        files.sql.reopen().await;
        let repository = files.sql.repository().await;
        assert_eq!(
            repository
                .staging(stage.publication.intent.operation_id.clone())
                .await
                .unwrap(),
            created.staging
        );
        let root = files.native().directory(&[]).unwrap();
        let parked = created.staging.old_temporary.as_ref().unwrap();
        root.rename("alpha", &root, &parked.name, false).unwrap();
        let parked = callback(&repository, &stage, rename(&old, parked, None)).await;
        assert_eq!(parked.staging.phase, PublicationStagePhase::Parked);
        assert!(parked.receipt.is_none());
        let mut final_entry = parked.staging.temporary.clone();
        final_entry.name = name.clone();
        directory
            .rename(&stage.temporary.name, &directory, &name, false)
            .unwrap();
        let installed = callback(
            &repository,
            &stage,
            rename(&parked.staging.temporary, &final_entry, None),
        )
        .await;
        assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
        assert!(installed.receipt.is_none());
        assert_eq!(
            repository.entry(files.old[1].occurrence_id).await.unwrap(),
            files.old[1]
        );
        assert!(matches!(
            repository.advance(cursor.clone(), target.clone()).await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
        drop(repository);
        files.sql.reopen().await;
        let repository = files.sql.repository().await;
        let resumed = repository
            .staging(stage.publication.intent.operation_id.clone())
            .await
            .unwrap();
        assert_eq!(resumed, installed.staging);
        let retired = resumed.old_temporary.as_ref().unwrap();
        root.remove(&retired.name, EntryKind::File).unwrap();
        let done = callback(&repository, &stage, remove(retired)).await;
        assert_eq!(done.staging.phase, PublicationStagePhase::Applied);
        assert_eq!(
            done.receipt.as_ref().unwrap().occurrence_id,
            stage.temporary.occurrence_id
        );
        assert_eq!(
            done.receipt.as_ref().unwrap().native_incarnation,
            stage.temporary.native_incarnation
        );
        assert_eq!(fs::read(parent.join(&name)).unwrap(), [b'n'; 90]);
        let mut bytes = Vec::new();
        held.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, [b'o'; 78]);
        assert!(root.observe("alpha").unwrap().is_none());
        assert!(root.observe(&retired.name).unwrap().is_none());
        assert!(!files.attributes(&old).await.entry.present);
        assert_eq!(callback(&repository, &stage, remove(retired)).await, done);

        // The untouched old alias still needs its independent actual cutover.
        let beta = repository
            .prepare(plan_for(&repository, files.old[1].occurrence_id).await)
            .await
            .unwrap();
        assert!(beta.old_temporary.is_none());
        assert_eq!(
            beta.temporary.native_incarnation,
            stage.temporary.native_incarnation
        );
        let beta = files.create(&repository, &beta).await;
        root.rename(&beta.temporary.name, &root, "beta", true)
            .unwrap();
        callback(&repository, &beta, install(&beta)).await;
        repository.advance(cursor, target.clone()).await.unwrap();
        assert_eq!(repository.cursor().await.unwrap(), target);
        drop(held);
        files.sql.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn mixed_put_over_current_alias_consumes_temporary_with_remove_not_same_inode_rename() {
    let files = Files::new().await;
    let old = files.old[0].clone();
    files.change(vec![]).await;
    let repository = files.sql.repository().await;
    let beta = repository
        .prepare(plan_for(&repository, files.old[1].occurrence_id).await)
        .await
        .unwrap();
    let beta = files.create(&repository, &beta).await;
    let root = files.native().directory(&[]).unwrap();
    root.rename(&beta.temporary.name, &root, "beta", true)
        .unwrap();
    let installed_beta = callback(&repository, &beta, install(&beta))
        .await
        .entry
        .unwrap();
    files
        .sql
        .mutate(vec![
            ItemMutation::Unlink {
                edge_id: files.old[1].entry_id.clone().unwrap(),
            },
            ItemMutation::SetEdgeName {
                edge_id: old.entry_id.clone().unwrap(),
                name: "beta".into(),
            },
        ])
        .await;
    let stage = repository
        .prepare(plan_for(&repository, old.occurrence_id).await)
        .await
        .unwrap();
    assert_eq!(stage.destination.as_ref(), Some(&installed_beta));
    assert_eq!(
        stage.temporary.native_incarnation,
        installed_beta.native_incarnation
    );
    assert!(stage.old_temporary.is_some());
    fs::hard_link(
        files.disk.path().join("beta"),
        files.disk.path().join(&stage.temporary.name),
    )
    .unwrap();
    let created = callback(
        &repository,
        &stage,
        PublicationCallback::Create {
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
            kind: EntryKind::File,
            link_target: None,
        },
    )
    .await;
    let parked = created.staging.old_temporary.as_ref().unwrap();
    root.rename("alpha", &root, &parked.name, false).unwrap();
    let parked = callback(&repository, &stage, rename(&old, parked, None)).await;
    let mut target = parked.staging.temporary.clone();
    target.name = "beta".into();
    assert!(matches!(
        repository
            .callback(
                stage.publication.intent.operation_id.clone(),
                rename(&parked.staging.temporary, &target, Some(&installed_beta))
            )
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    assert_eq!(
        root.observe(&stage.temporary.name)
            .unwrap()
            .unwrap()
            .file_id,
        root.observe("beta").unwrap().unwrap().file_id
    );
    root.remove(&stage.temporary.name, EntryKind::File).unwrap();
    let installed = callback(&repository, &stage, remove(&parked.staging.temporary)).await;
    assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
    assert!(installed.receipt.is_none());
    assert_eq!(
        installed.entry.as_ref().unwrap().native_incarnation,
        installed_beta.native_incarnation
    );
    assert!(
        !repository
            .entry(installed_beta.occurrence_id)
            .await
            .unwrap()
            .present
    );
    let retired = installed.staging.old_temporary.as_ref().unwrap();
    root.remove(&retired.name, EntryKind::File).unwrap();
    let done = callback(&repository, &stage, remove(retired)).await;
    assert_eq!(done.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(
        fs::read(files.disk.path().join("beta")).unwrap(),
        [b'n'; 90]
    );
    assert!(root.observe(&stage.temporary.name).unwrap().is_none());
    files.sql.owner.close().await.unwrap();
}
