use super::*;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt, symlink};

async fn move_directory(
    f: &Fixture,
    source: &Entry,
    parent: &Entry,
    from: &std::path::Path,
    to: &std::path::Path,
) -> Entry {
    f.mutate(&[ItemMutation::MoveEdge {
        edge_id: source.entry_id.clone().unwrap(),
        parent: reference(&parent.canonical_item_id),
        order: ItemOrderTarget::End,
    }])
    .await;
    let plan = put_plan(
        f,
        parent.occurrence_id,
        source.entry_id.as_deref().unwrap(),
        Some(source.stamp()),
        None,
    )
    .await;
    let stage = f.catalog.prepare_staged(&plan).await.unwrap();
    let temp = from.parent().unwrap().join(&stage.temporary.name);
    std::fs::rename(from, &temp).unwrap();
    let first = callback(
        f,
        &plan,
        &rename_operand(source, source.parent, &stage.temporary.name, None),
    )
    .await;
    std::fs::rename(&temp, to).unwrap();
    callback(
        f,
        &plan,
        &rename_operand(
            &first.staging.temporary,
            parent.occurrence_id,
            to.file_name().unwrap().to_str().unwrap(),
            None,
        ),
    )
    .await
    .entry
    .unwrap()
}

async fn project_plan(f: &Fixture, source: &Entry) -> PublicationIntent {
    let desired = f
        .catalog
        .desired(
            &f.config.mount_id,
            source.parent,
            source.entry_id.as_deref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    f.plan(PublicationChange::Reproject {
        expected: source.stamp(),
        desired,
        replace: None,
    })
    .await
}

fn create_disk(path: &std::path::Path, entry: &Entry) {
    match entry.kind {
        EntryKind::Directory => std::fs::create_dir(path).unwrap(),
        EntryKind::CycleLink | EntryKind::GenerationLink => {
            symlink(entry.link_target.as_ref().unwrap(), path).unwrap()
        }
        EntryKind::File => panic!("Reproject cannot replace ordinary files"),
    }
}

async fn install(
    f: Fixture,
    plan: &PublicationIntent,
    directory: &std::path::Path,
) -> (Fixture, PublicationCallbackResult) {
    let stage = f.catalog.prepare_staged(plan).await.unwrap();
    let intent =
        entities::intent::Entity::find_by_id((plan.mount_id.clone(), plan.operation_id.clone()))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(intent.pending_slots, 2);
    let source = stage.source.clone().unwrap();
    assert_ne!(source.occurrence_id, stage.temporary.occurrence_id);
    assert_ne!(source.file_id, stage.temporary.file_id);
    let new_path = directory.join(&stage.temporary.name);
    create_disk(&new_path, &stage.temporary);
    if let Some(target) = &stage.temporary.link_target {
        assert_eq!(
            std::fs::read_link(&new_path).unwrap(),
            PathBuf::from(target)
        );
    }
    let new_inode = std::fs::symlink_metadata(&new_path).unwrap().ino();
    let first = callback(&f, plan, &create_operand(&stage.temporary)).await;
    let f = reopen(f).await;
    assert_eq!(
        f.catalog
            .staging(&plan.mount_id, &plan.operation_id)
            .await
            .unwrap()
            .unwrap(),
        first.staging
    );
    let old = stage.old_temporary.clone().unwrap();
    if source.present {
        std::fs::rename(directory.join(&source.name), directory.join(&old.name)).unwrap();
        let park = rename_operand(&source, old.parent, &old.name, None);
        let parked = callback(&f, plan, &park).await;
        assert_eq!(parked.staging.phase, PublicationStagePhase::Parked);
        assert_eq!(parked.entry.as_ref().unwrap().file_id, source.file_id);
        assert_eq!(callback(&f, plan, &park).await, parked);
        // Both physical slots can share one immutable edge UUID. A one-entry
        // page must not skip the second incarnation at that UUID boundary.
        let page = f
            .catalog
            .page(&plan.mount_id, source.parent, "", 1)
            .await
            .unwrap();
        let mut cursor = page.through;
        let mut seen: Vec<_> = page
            .entries
            .into_iter()
            .map(|entry| entry.occurrence_id)
            .collect();
        let mut more = page.has_more;
        while more {
            let page = f
                .catalog
                .page(&plan.mount_id, source.parent, &cursor, 1)
                .await
                .unwrap();
            cursor = page.through;
            more = page.has_more;
            seen.extend(page.entries.into_iter().map(|entry| entry.occurrence_id));
        }
        assert_eq!(
            seen.iter()
                .filter(|id| **id == source.occurrence_id)
                .count(),
            1
        );
        assert_eq!(
            seen.iter()
                .filter(|id| **id == stage.temporary.occurrence_id)
                .count(),
            1
        );
        let f = reopen(f).await;
        let PublicationChange::Reproject { desired, .. } = &plan.change else {
            unreachable!()
        };
        std::fs::rename(&new_path, directory.join(&desired.name)).unwrap();
        let terminal = rename_operand(
            &first.staging.temporary,
            desired.parent,
            &desired.name,
            None,
        );
        let installed = callback(&f, plan, &terminal).await;
        assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
        assert!(installed.receipt.is_none());
        assert_eq!(
            std::fs::symlink_metadata(directory.join(&desired.name))
                .unwrap()
                .ino(),
            new_inode
        );
        assert_eq!(callback(&f, plan, &terminal).await, installed);
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &plan.mount_id,
                    &plan.operation_id,
                    &create_operand(&stage.temporary)
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        return (reopen(f).await, installed);
    }
    let PublicationChange::Reproject { desired, .. } = &plan.change else {
        unreachable!()
    };
    std::fs::rename(&new_path, directory.join(&desired.name)).unwrap();
    let applied = callback(
        &f,
        plan,
        &rename_operand(
            &first.staging.temporary,
            desired.parent,
            &desired.name,
            None,
        ),
    )
    .await;
    assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
    (f, applied)
}

async fn remove_physical(f: &Fixture, source: &Entry, directory: &std::path::Path) {
    let plan = f
        .plan(PublicationChange::Remove {
            expected: source.stamp(),
        })
        .await;
    let stage = f.catalog.prepare_staged(&plan).await.unwrap();
    let path = directory.join(&stage.temporary.name);
    std::fs::rename(directory.join(&source.name), &path).unwrap();
    let moved = callback(
        f,
        &plan,
        &rename_operand(source, source.parent, &stage.temporary.name, None),
    )
    .await;
    if source.kind == EntryKind::Directory {
        std::fs::remove_dir(&path).unwrap();
    } else {
        std::fs::remove_file(&path).unwrap();
    }
    assert!(
        callback(f, &plan, &remove_operand(&moved.staging.temporary))
            .await
            .receipt
            .is_some()
    );
}

#[tokio::test]
async fn actual_directory_cycle_reprojection_keeps_old_ids_fds_and_retires_postorder() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(200).await;
        let graph = f
            .mutate(&[
                create("a", ItemContentKind::Metadata, None),
                create("b", ItemContentKind::Metadata, None),
                create("c", ItemContentKind::Metadata, None),
                link("a", reference(&f.items["root"]), temp("a"), "A"),
                link("b", temp("a"), temp("b"), "B"),
                link("back", temp("b"), temp("a"), "back"),
                link("c", temp("a"), temp("c"), "c"),
                link("leaf", temp("c"), reference(&f.items["old"]), "file"),
            ])
            .await;
        let root = f.path(&[]).await;
        let a = f.path(&["A"]).await;
        let b = f.path(&["A", "B"]).await;
        let back = f.path(&["A", "B", "back"]).await;
        let other = f.path(&["P1", "alias.bin"]).await;
        assert_eq!(back.kind, EntryKind::CycleLink);
        let disk = f.dir.path().join("projection");
        std::fs::create_dir_all(disk.join("A/B")).unwrap();
        symlink(back.link_target.as_ref().unwrap(), disk.join("A/B/back")).unwrap();
        let first_inode = std::fs::symlink_metadata(disk.join("A/B/back"))
            .unwrap()
            .ino();
        let b = move_directory(&f, &b, &root, &disk.join("A/B"), &disk.join("B")).await;
        let plan = project_plan(&f, &back).await;
        let active = ActiveEntries::new(8).unwrap();
        let old_link = active.retain(back.clone()).unwrap();
        let before = f.catalog.cursor(&plan.mount_id).await.unwrap();
        let (f, installed) = install(f, &plan, &disk.join("B")).await;
        let directory = installed.entry.clone().unwrap();
        assert_eq!(directory.kind, EntryKind::Directory);
        assert_ne!(
            std::fs::symlink_metadata(disk.join("B/back"))
                .unwrap()
                .ino(),
            first_inode
        );
        assert_eq!(old_link.entry().kind, EntryKind::CycleLink);
        assert!(matches!(
            f.catalog
                .advance_cursor(&plan.mount_id, &before, &plan.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        let old = installed.staging.old_temporary.as_ref().unwrap();
        std::fs::remove_file(disk.join("B").join(&old.name)).unwrap();
        assert!(
            callback(&f, &plan, &remove_operand(old))
                .await
                .receipt
                .is_some()
        );
        let child_dir = f.path(&["B", "back", "c"]).await;
        let leaf = f.path(&["B", "back", "c", "file"]).await;
        std::fs::create_dir(disk.join("B/back/c")).unwrap();
        std::fs::write(disk.join("B/back/c/file"), OLD).unwrap();
        let old_dir_fd = std::fs::File::open(disk.join("B/back")).unwrap();
        let mut old_file_fd = std::fs::File::open(disk.join("B/back/c/file")).unwrap();
        let old_dir_inode = old_dir_fd.metadata().unwrap().ino();
        let directory_lease = active.retain(directory.clone()).unwrap();
        let opened = active.retain(leaf.clone()).unwrap().open_file().unwrap();
        let mut reader = f.cas.open_reader(&opened.file().hash).unwrap();
        let b = move_directory(&f, &b, &a, &disk.join("B"), &disk.join("A/B")).await;
        let reverse_plan = project_plan(&f, &directory).await;
        let stage = f.catalog.prepare_staged(&reverse_plan).await.unwrap();
        // Children may not be irreversibly retired before the new root installs.
        let too_early = f
            .plan(PublicationChange::Remove {
                expected: leaf.stamp(),
            })
            .await;
        assert!(matches!(
            f.catalog.prepare_staged(&too_early).await,
            Err(CatalogError::Conflict)
        ));
        let (f, installed) = install(f, &reverse_plan, &disk.join("A/B")).await;
        let new_link = installed.entry.clone().unwrap();
        assert_eq!(new_link.kind, EntryKind::CycleLink);
        assert_eq!(
            std::fs::read_link(disk.join("A/B/back")).unwrap(),
            PathBuf::from("..")
        );
        let old = installed.staging.old_temporary.clone().unwrap();
        let old_path = disk.join("A/B").join(&old.name);
        assert!(std::fs::remove_dir(&old_path).is_err());
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &reverse_plan.mount_id,
                    &reverse_plan.operation_id,
                    &remove_operand(&old)
                )
                .await,
            Err(CatalogError::NotEmpty)
        ));
        let reverse = PublicationCallback::RevertRename {
            file_id: old.file_id,
            native_incarnation: old.native_incarnation,
            source_parent: old.parent,
            source_name: old.name.clone(),
            destination_parent: directory.parent,
            destination_name: directory.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        assert!(matches!(
            f.catalog
                .publication_callback(&reverse_plan.mount_id, &reverse_plan.operation_id, &reverse)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog.supersede(&reverse_plan, &plan).await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .lookup(&reverse_plan.mount_id, old.occurrence_id, "B")
                .await,
            Err(CatalogError::NotFound)
        ));
        assert_eq!(
            f.catalog
                .realized_children(
                    &reverse_plan.mount_id,
                    old.occurrence_id,
                    OccurrenceId(0),
                    128
                )
                .await
                .unwrap(),
            vec![child_dir.clone()]
        );
        remove_physical(&f, &leaf, &old_path.join("c")).await;
        remove_physical(&f, &child_dir, &old_path).await;
        std::fs::remove_dir(&old_path).unwrap();
        let terminal = remove_operand(&old);
        let applied = callback(&f, &reverse_plan, &terminal).await;
        assert_eq!(applied.entry, Some(new_link.clone()));
        assert_eq!(applied.receipt.as_ref().unwrap().file_id, new_link.file_id);
        assert_eq!(callback(&f, &reverse_plan, &terminal).await, applied);
        assert_eq!(
            f.catalog
                .occurrence(
                    &reverse_plan.mount_id,
                    b.occurrence_id,
                    &graph.created_edges["back"]
                )
                .await
                .unwrap(),
            Some(new_link.clone())
        );
        assert_eq!(
            f.catalog
                .realized(
                    &reverse_plan.mount_id,
                    None,
                    Some(&graph.created_edges["back"]),
                    OccurrenceId(0),
                    128
                )
                .await
                .unwrap(),
            vec![new_link]
        );
        assert_eq!(old_dir_fd.metadata().unwrap().ino(), old_dir_inode);
        assert!(old_dir_fd.metadata().unwrap().is_dir());
        assert_eq!(directory_lease.entry().kind, EntryKind::Directory);
        assert!(
            !f.catalog
                .get(&reverse_plan.mount_id, directory.occurrence_id)
                .await
                .unwrap()
                .present
        );
        let mut bytes = Vec::new();
        old_file_fd.seek(SeekFrom::Start(0)).unwrap();
        old_file_fd.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, OLD);
        assert_eq!(&reader.read_at(0, opened.file().size).unwrap()[..], OLD);
        assert_eq!(
            f.catalog
                .get(&reverse_plan.mount_id, other.occurrence_id)
                .await
                .unwrap(),
            other
        );
        let canonical_children = f
            .store
            .item_children(&f.config.space, Some(&graph.created_items["c"]), "", 128)
            .await
            .unwrap();
        assert_eq!(
            canonical_children.entries[0].edge.as_ref().unwrap().id,
            graph.created_edges["leaf"]
        );
        assert_eq!(f.cursor().await, reverse_plan.cursor);
        assert_ne!(stage.temporary.occurrence_id, back.occurrence_id);
        drop(reader);
        drop(old_file_fd);
        drop(old_dir_fd);
        opened.finish(Ok(())).unwrap();
        directory_lease.finish(Ok(())).unwrap();
        old_link.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn parked_reversal_reopens_cleanup_only_and_keeps_old_binding_without_receipt() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let old = f.path(&["P1", "Shared", "loop"]).await;
        let shared = f.path(&["P1", "Shared"]).await;
        let root = f.path(&[]).await;
        let disk = f.dir.path().join("rollback");
        std::fs::create_dir_all(disk.join("P1/Shared")).unwrap();
        symlink(
            old.link_target.as_ref().unwrap(),
            disk.join("P1/Shared/loop"),
        )
        .unwrap();
        // Moving Shared one level shallower changes loop's target ../.. -> .. .
        move_directory(
            &f,
            &shared,
            &root,
            &disk.join("P1/Shared"),
            &disk.join("Shared"),
        )
        .await;
        let plan = project_plan(&f, &old).await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let path = disk.join("Shared");
        create_disk(&path.join(&stage.temporary.name), &stage.temporary);
        callback(&f, &plan, &create_operand(&stage.temporary)).await;
        let old_temp = stage.old_temporary.as_ref().unwrap();
        std::fs::rename(path.join("loop"), path.join(&old_temp.name)).unwrap();
        let parked = callback(
            &f,
            &plan,
            &rename_operand(&old, old_temp.parent, &old_temp.name, None),
        )
        .await;
        let f = reopen(f).await;
        std::fs::rename(path.join(&old_temp.name), path.join("loop")).unwrap();
        let undo = PublicationCallback::RevertRename {
            file_id: old.file_id,
            native_incarnation: old.native_incarnation,
            source_parent: old.parent,
            source_name: old_temp.name.clone(),
            destination_parent: old.parent,
            destination_name: old.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        let restored = callback(&f, &plan, &undo).await.entry.unwrap();
        let f = reopen(f).await;
        let PublicationChange::Reproject { desired, .. } = &plan.change else {
            unreachable!()
        };
        let forward = rename_operand(
            &parked.staging.temporary,
            desired.parent,
            &desired.name,
            None,
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &forward)
                .await,
            Err(CatalogError::Conflict)
        ));
        std::fs::remove_file(path.join(&stage.temporary.name)).unwrap();
        let remove = PublicationCallback::RevertRemove {
            file_id: stage.temporary.file_id,
            native_incarnation: stage.temporary.native_incarnation,
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
        };
        let reverted = callback(&f, &plan, &remove).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert_eq!(reverted.entry, Some(restored.clone()));
        assert!(reverted.receipt.is_none());
        assert_eq!(
            std::fs::read_link(path.join("loop")).unwrap(),
            PathBuf::from(old.link_target.as_ref().unwrap())
        );
        assert_eq!(
            f.catalog
                .occurrence(&plan.mount_id, old.parent, old.entry_id.as_deref().unwrap())
                .await
                .unwrap(),
            Some(restored.clone())
        );
        assert!(
            std::fs::symlink_metadata(path.join("loop"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        let successor = project_plan(&f, &restored).await;
        f.catalog.supersede(&plan, &successor).await.unwrap();
        let (f, installed) = install(f, &successor, &path).await;
        let final_link = installed.entry.clone().unwrap();
        assert_eq!(final_link.kind, EntryKind::CycleLink);
        assert_ne!(final_link.file_id, old.file_id);
        assert_eq!(
            std::fs::read_link(path.join("loop")).unwrap(),
            PathBuf::from("..")
        );
        let old = installed.staging.old_temporary.as_ref().unwrap();
        std::fs::remove_file(path.join(&old.name)).unwrap();
        assert!(
            callback(&f, &successor, &remove_operand(old))
                .await
                .receipt
                .is_some()
        );
        assert!(
            f.catalog
                .publication(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tombstone_reprojection_creates_new_identity_without_parking_or_removing_missing_old_object()
 {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["P1", "Shared", "self"]).await;
        let disk = f.dir.path().join("hidden");
        std::fs::create_dir_all(disk.join("Shared")).unwrap();
        symlink(".", disk.join("Shared/self")).unwrap();
        f.mutate(&[ItemMutation::Unlink {
            edge_id: source.entry_id.clone().unwrap(),
        }])
        .await;
        remove_physical(&f, &source, &disk.join("Shared")).await;
        let hidden = f
            .catalog
            .get(&f.config.mount_id, source.occurrence_id)
            .await
            .unwrap();
        assert!(!hidden.present);
        f.mutate(&[
            ItemMutation::RestoreEdge {
                edge_id: source.entry_id.clone().unwrap(),
            },
            ItemMutation::MoveEdge {
                edge_id: source.entry_id.clone().unwrap(),
                parent: reference(&f.items["root"]),
                order: ItemOrderTarget::End,
            },
        ])
        .await;
        let desired = f
            .catalog
            .desired(
                &f.config.mount_id,
                OccurrenceId::ROOT,
                source.entry_id.as_deref().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.kind, EntryKind::Directory);
        let plan = f
            .plan(PublicationChange::Reproject {
                expected: hidden.stamp(),
                desired,
                replace: None,
            })
            .await;
        let reserved = f.catalog.prepare_staged(&plan).await.unwrap();
        assert!(!reserved.source.as_ref().unwrap().present);
        assert!(!reserved.old_temporary.as_ref().unwrap().present);
        let (f, applied) = install(f, &plan, &disk).await;
        assert!(applied.receipt.is_some());
        assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
        assert!(
            std::fs::symlink_metadata(disk.join("self"))
                .unwrap()
                .is_dir()
        );
        assert_eq!(
            f.catalog
                .get(&plan.mount_id, source.occurrence_id)
                .await
                .unwrap(),
            hidden
        );
        let new = applied.entry.unwrap();
        assert_eq!(new.kind, EntryKind::Directory);
        assert_ne!(new.occurrence_id, hidden.occurrence_id);
        assert_ne!(new.file_id, hidden.file_id);
        assert_eq!(
            f.catalog
                .occurrence(
                    &plan.mount_id,
                    OccurrenceId::ROOT,
                    source.entry_id.as_deref().unwrap()
                )
                .await
                .unwrap(),
            Some(new)
        );
        let f = reopen(f).await;
        assert!(
            f.catalog
                .pending(&plan.mount_id, "", 128)
                .await
                .unwrap()
                .is_empty()
        );
        f.close().await;
    })
    .await
    .unwrap();
}
