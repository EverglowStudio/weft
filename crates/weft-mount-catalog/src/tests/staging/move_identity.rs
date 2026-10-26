use super::*;
use std::{
    io::Read,
    os::unix::fs::{MetadataExt, symlink},
};

async fn all_entries(f: &Fixture, parent: OccurrenceId) -> Vec<Entry> {
    let mut after = String::new();
    let mut entries = Vec::new();
    // One candidate per page exercises progress even when a fresh moved edge
    // is omitted. The fixture is small; a stuck cursor cannot loop forever.
    for _ in 0..128 {
        let page = f
            .catalog
            .page(&f.config.mount_id, parent, &after, 1)
            .await
            .unwrap();
        entries.extend(page.entries);
        if !page.has_more {
            return entries;
        }
        assert_ne!(page.through, after);
        after = page.through;
    }
    panic!("bounded fixture pagination did not finish");
}

async fn assert_move_hidden(f: &Fixture, source: &Entry, parent: OccurrenceId) {
    let mount = &f.config.mount_id;
    let edge = source.entry_id.as_deref().unwrap();
    assert!(matches!(
        f.catalog.lookup(mount, parent, &source.name).await,
        Err(CatalogError::NotFound)
    ));
    assert!(
        !all_entries(f, parent)
            .await
            .iter()
            .any(|entry| entry.entry_id.as_deref() == Some(edge))
    );
    assert!(
        f.catalog
            .occurrence(mount, parent, edge)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.catalog.get(mount, source.occurrence_id).await.unwrap(),
        *source
    );
    assert!(
        f.catalog
            .desired(mount, source.parent, edge)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        f.catalog
            .desired(mount, parent, edge)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn prepublication_move_lookup_page_and_reopen_keep_identity_then_reproject_old_back() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let graph = f
            .mutate(&[
                create("a", ItemContentKind::Metadata, None),
                create("b", ItemContentKind::Metadata, None),
                link("a", reference(&f.items["root"]), temp("a"), "A"),
                link("b", temp("a"), temp("b"), "B"),
                link("back", temp("b"), temp("a"), "back"),
                link("leaf", temp("b"), reference(&f.items["old"]), "file"),
            ])
            .await;
        let b = f.path(&["A", "B"]).await;
        let back = f.path(&["A", "B", "back"]).await;
        let leaf = f.path(&["A", "B", "file"]).await;
        assert_eq!(back.kind, EntryKind::CycleLink);
        // Warm the unrelated root entries so the blocked candidate alone could
        // consume an ID during the following lookup/page/reopen window.
        all_entries(&f, OccurrenceId::ROOT).await;
        let mount = f.config.mount_id.clone();
        let before = sql::mount(f.store.connection(), &mount).await.unwrap();
        let disk = f.dir.path().join("move-identity");
        std::fs::create_dir_all(disk.join("A/B")).unwrap();
        symlink(back.link_target.as_ref().unwrap(), disk.join("A/B/back")).unwrap();
        std::fs::write(disk.join("A/B/file"), OLD).unwrap();
        let directory_fd = std::fs::File::open(disk.join("A/B")).unwrap();
        let mut file_fd = std::fs::File::open(disk.join("A/B/file")).unwrap();
        let directory_inode = directory_fd.metadata().unwrap().ino();
        let back_inode = std::fs::symlink_metadata(disk.join("A/B/back"))
            .unwrap()
            .ino();
        let active = ActiveEntries::new(2).unwrap();
        let held_b = active.retain(b.clone()).unwrap();
        let held_back = active.retain(back.clone()).unwrap();

        f.mutate(&[ItemMutation::MoveEdge {
            edge_id: graph.created_edges["b"].clone(),
            parent: reference(&f.items["root"]),
            order: ItemOrderTarget::End,
        }])
        .await;
        assert_move_hidden(&f, &b, OccurrenceId::ROOT).await;
        let f = reopen(f).await;
        assert_move_hidden(&f, &b, OccurrenceId::ROOT).await;
        assert_eq!(
            sql::mount(f.store.connection(), &mount).await.unwrap(),
            before
        );
        assert!(f.catalog.pending(&mount, "", 128).await.unwrap().is_empty());
        assert_eq!(
            f.catalog.get(&mount, back.occurrence_id).await.unwrap(),
            back
        );
        assert_eq!(
            f.catalog
                .realized(
                    &mount,
                    None,
                    Some(&graph.created_edges["b"]),
                    OccurrenceId(0),
                    128
                )
                .await
                .unwrap(),
            vec![b.clone()]
        );

        // This is the existing publisher Source plan: the original B is moved,
        // with actual disk operations before each corresponding catalog callback.
        let plan = put_plan(
            &f,
            OccurrenceId::ROOT,
            &graph.created_edges["b"],
            Some(b.stamp()),
            None,
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        assert_eq!(stage.source.as_ref(), Some(&b));
        assert_eq!(stage.temporary.occurrence_id, b.occurrence_id);
        let temp = disk.join("A").join(&stage.temporary.name);
        std::fs::rename(disk.join("A/B"), &temp).unwrap();
        let materialized = callback(
            &f,
            &plan,
            &rename_operand(&b, b.parent, &stage.temporary.name, None),
        )
        .await;
        assert_eq!(
            materialized.staging.phase,
            PublicationStagePhase::Materialized
        );
        assert!(materialized.receipt.is_none());
        assert!(matches!(
            f.catalog.lookup(&mount, OccurrenceId::ROOT, "B").await,
            Err(CatalogError::NotFound)
        ));
        assert!(
            f.catalog
                .occurrence(&mount, OccurrenceId::ROOT, &graph.created_edges["b"])
                .await
                .unwrap()
                .is_none()
        );
        std::fs::rename(&temp, disk.join("B")).unwrap();
        let terminal = rename_operand(
            &materialized.staging.temporary,
            OccurrenceId::ROOT,
            "B",
            None,
        );
        let applied = callback(&f, &plan, &terminal).await;
        assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
        let moved = applied.entry.clone().unwrap();
        assert_eq!(moved.occurrence_id, b.occurrence_id);
        assert_eq!(moved.file_id, b.file_id);
        assert_eq!(moved.native_incarnation, b.native_incarnation);
        assert_eq!(applied.receipt.as_ref().unwrap().file_id, b.file_id);
        assert_eq!(callback(&f, &plan, &terminal).await, applied);
        assert_eq!(f.path(&["B"]).await, moved);
        assert!(all_entries(&f, OccurrenceId::ROOT).await.contains(&moved));
        assert!(matches!(
            f.catalog.lookup(&mount, b.parent, "B").await,
            Err(CatalogError::NotFound)
        ));
        assert_eq!(
            std::fs::metadata(disk.join("B")).unwrap().ino(),
            directory_inode
        );
        assert_eq!(directory_fd.metadata().unwrap().ino(), directory_inode);
        assert!(directory_fd.metadata().unwrap().is_dir());
        assert_eq!(held_b.entry(), &b);
        assert_eq!(
            f.catalog.get(&mount, leaf.occurrence_id).await.unwrap(),
            leaf
        );
        let mut bytes = Vec::new();
        file_fd.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, OLD);

        // The old back identity still exists. Its desired kind changes only
        // after B's real move changes the applied ancestor chain.
        assert_eq!(f.path(&["B", "back"]).await, back);
        let desired = f
            .catalog
            .desired(&mount, b.occurrence_id, &graph.created_edges["back"])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.kind, EntryKind::Directory);
        let projection = f
            .plan(PublicationChange::Reproject {
                expected: back.stamp(),
                desired,
                replace: None,
            })
            .await;
        let projected = f.catalog.prepare_staged(&projection).await.unwrap();
        assert_eq!(projected.source.as_ref(), Some(&back));
        assert_ne!(projected.temporary.occurrence_id, back.occurrence_id);
        assert_ne!(projected.temporary.file_id, back.file_id);
        let new_path = disk.join("B").join(&projected.temporary.name);
        std::fs::create_dir(&new_path).unwrap();
        let new_inode = std::fs::metadata(&new_path).unwrap().ino();
        let created = callback(&f, &projection, &create_operand(&projected.temporary)).await;
        assert!(created.receipt.is_none());
        let old = projected.old_temporary.as_ref().unwrap();
        let old_path = disk.join("B").join(&old.name);
        std::fs::rename(disk.join("B/back"), &old_path).unwrap();
        let parked = callback(
            &f,
            &projection,
            &rename_operand(&back, old.parent, &old.name, None),
        )
        .await;
        assert_eq!(parked.staging.phase, PublicationStagePhase::Parked);
        assert!(parked.receipt.is_none());
        std::fs::rename(&new_path, disk.join("B/back")).unwrap();
        let installed = callback(
            &f,
            &projection,
            &rename_operand(&created.staging.temporary, b.occurrence_id, "back", None),
        )
        .await;
        assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
        assert!(installed.receipt.is_none());
        let before_cursor = f.catalog.cursor(&mount).await.unwrap();
        assert!(matches!(
            f.catalog
                .advance_cursor(&mount, &before_cursor, &projection.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        std::fs::remove_file(&old_path).unwrap();
        let retired = callback(
            &f,
            &projection,
            &remove_operand(installed.staging.old_temporary.as_ref().unwrap()),
        )
        .await;
        assert_eq!(retired.staging.phase, PublicationStagePhase::Applied);
        assert!(retired.receipt.is_some());
        let directory = retired.entry.unwrap();
        assert_eq!(directory.kind, EntryKind::Directory);
        assert_eq!(directory.parent, b.occurrence_id);
        assert_eq!(f.path(&["B", "back"]).await, directory);
        assert_eq!(
            std::fs::symlink_metadata(disk.join("B/back"))
                .unwrap()
                .ino(),
            new_inode
        );
        assert_ne!(new_inode, back_inode);
        assert!(
            std::fs::symlink_metadata(disk.join("B/back"))
                .unwrap()
                .is_dir()
        );
        let old_back = f.catalog.get(&mount, back.occurrence_id).await.unwrap();
        assert!(!old_back.present);
        assert_eq!(old_back.kind, EntryKind::CycleLink);
        assert_eq!(old_back.file_id, back.file_id);
        assert_eq!(held_back.entry(), &back);
        assert_eq!(f.catalog.get(&mount, b.occurrence_id).await.unwrap(), moved);
        assert!(f.catalog.pending(&mount, "", 128).await.unwrap().is_empty());
        f.catalog
            .advance_cursor(&mount, &before_cursor, &projection.cursor)
            .await
            .unwrap();
        assert_eq!(f.cursor().await, projection.cursor);
        assert!(
            f.catalog
                .desired(&mount, b.occurrence_id, &graph.created_edges["back"])
                .await
                .unwrap()
                .is_some()
        );
        drop(file_fd);
        drop(directory_fd);
        held_b.finish(Ok(())).unwrap();
        held_back.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn move_guard_allows_same_canonical_parent_occurrences_and_distinct_alias_edges() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let graph = f
            .mutate(&[
                create("child", ItemContentKind::Metadata, None),
                link(
                    "child",
                    reference(&f.items["shared"]),
                    temp("child"),
                    "child",
                ),
            ])
            .await;
        let parent1 = f.path(&["P1", "Shared"]).await;
        let parent2 = f.path(&["P2", "Shared"]).await;
        assert_ne!(parent1.occurrence_id, parent2.occurrence_id);
        assert_eq!(parent1.canonical_item_id, parent2.canonical_item_id);
        let directory1 = f.path(&["P1", "Shared", "child"]).await;
        let file1 = f.path(&["P1", "Shared", "media.bin"]).await;
        // Same edge under a second occurrence of the same canonical parent is
        // a legal projection. Exercise fresh lookup and fresh page separately.
        let directory2 = f.path(&["P2", "Shared", "child"]).await;
        let entries = all_entries(&f, parent2.occurrence_id).await;
        let file2 = entries
            .iter()
            .find(|entry| entry.entry_id == file1.entry_id)
            .unwrap()
            .clone();
        assert_eq!(directory1.entry_id, directory2.entry_id);
        assert_ne!(directory1.occurrence_id, directory2.occurrence_id);
        assert_ne!(directory1.file_id, directory2.file_id);
        assert_eq!(file1.entry_id, file2.entry_id);
        assert_ne!(file1.occurrence_id, file2.occurrence_id);
        assert_eq!(file1.file_id, file2.file_id);
        assert_eq!(file1.native_incarnation, file2.native_incarnation);

        let changes = f
            .mutate(&[
                ItemMutation::MoveEdge {
                    edge_id: graph.created_edges["child"].clone(),
                    parent: reference(&f.items["root"]),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::MoveEdge {
                    edge_id: f.edges["media"].clone(),
                    parent: reference(&f.items["root"]),
                    order: ItemOrderTarget::End,
                },
                link(
                    "directory-alias",
                    reference(&f.items["root"]),
                    reference(&graph.created_items["child"]),
                    "another-directory",
                ),
                link(
                    "file-alias",
                    reference(&f.items["root"]),
                    reference(&f.items["old"]),
                    "another-file",
                ),
            ])
            .await;
        assert_move_hidden(&f, &directory1, OccurrenceId::ROOT).await;
        assert_move_hidden(&f, &file1, OccurrenceId::ROOT).await;
        let fresh_directory = f.path(&["another-directory"]).await;
        let fresh_file = f.path(&["another-file"]).await;
        assert_eq!(
            fresh_directory.entry_id.as_ref(),
            Some(&changes.created_edges["directory-alias"])
        );
        assert_eq!(
            fresh_directory.canonical_item_id,
            directory1.canonical_item_id
        );
        assert_ne!(fresh_directory.file_id, directory1.file_id);
        assert_ne!(fresh_directory.file_id, directory2.file_id);
        assert_eq!(
            fresh_file.entry_id.as_ref(),
            Some(&changes.created_edges["file-alias"])
        );
        assert_eq!(fresh_file.file_id, file1.file_id);
        assert_eq!(fresh_file.native_incarnation, file1.native_incarnation);
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, directory2.occurrence_id)
                .await
                .unwrap(),
            directory2
        );
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, file2.occurrence_id)
                .await
                .unwrap(),
            file2
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn move_guard_uses_current_graph_after_reopen_without_sticky_negative_state() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["P1", "Shared"]).await;
        f.mutate(&[ItemMutation::MoveEdge {
            edge_id: f.edges["shared1"].clone(),
            parent: reference(&f.items["root"]),
            order: ItemOrderTarget::End,
        }])
        .await;
        assert_move_hidden(&f, &source, OccurrenceId::ROOT).await;
        let f = reopen(f).await;
        assert_move_hidden(&f, &source, OccurrenceId::ROOT).await;
        f.mutate(&[
            ItemMutation::MoveEdge {
                edge_id: f.edges["shared1"].clone(),
                parent: reference(&f.items["p1"]),
                order: ItemOrderTarget::End,
            },
            link(
                "p1-alias",
                reference(&f.items["root"]),
                reference(&f.items["p1"]),
                "Other-P1",
            ),
        ])
        .await;
        let f = reopen(f).await;
        assert_eq!(f.path(&["P1", "Shared"]).await, source);
        let parent_alias = f.path(&["Other-P1"]).await;
        assert_ne!(parent_alias.occurrence_id, source.parent);
        let alias = f.path(&["Other-P1", "Shared"]).await;
        assert_eq!(alias.entry_id, source.entry_id);
        assert_eq!(alias.canonical_item_id, source.canonical_item_id);
        assert_ne!(alias.occurrence_id, source.occurrence_id);
        assert_ne!(alias.file_id, source.file_id);
        assert!(
            all_entries(&f, parent_alias.occurrence_id)
                .await
                .contains(&alias)
        );
        assert!(
            f.catalog
                .pending(&f.config.mount_id, "", 128)
                .await
                .unwrap()
                .is_empty()
        );
        f.close().await;
    })
    .await
    .unwrap();
}
