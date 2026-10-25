use super::*;
use sea_orm::{ColumnTrait, QueryFilter};

#[tokio::test]
async fn superseded_intent_waits_for_real_successor_receipt_after_writeback_and_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let old = f.path(&["P1", "alias.bin"]).await;
        let active = ActiveEntries::new(4).unwrap();
        let opened = active.retain(old.clone()).unwrap().open_file().unwrap();
        let mut reader = f.cas.open_reader(&opened.file().hash).unwrap();
        let observed = f.dir.path().join("observed-directory");
        std::fs::create_dir(&observed).unwrap();
        let old_path = observed.join(&old.name);
        let next_path = observed.join("published.bin");
        std::fs::write(&old_path, OLD).unwrap();

        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: old.entry_id.clone().unwrap(),
            name: "published.bin".into(),
        }])
        .await;
        let original = f
            .plan(PublicationChange::Put {
                expected: Some(old.stamp()),
                desired: f
                    .catalog
                    .desired(
                        &f.config.mount_id,
                        old.parent,
                        old.entry_id.as_deref().unwrap(),
                    )
                    .await
                    .unwrap()
                    .unwrap(),
                replace: None,
            })
            .await;
        f.catalog.prepare(&original).await.unwrap();
        let cursor = f.catalog.cursor(&f.config.mount_id).await.unwrap();

        // Actual `weft-writeback` composition: hook, `weft-storage` SetFile/Ready, then one commit.
        let request = f.commit();
        let tx = f.catalog.begin().await.unwrap();
        f.catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        f.set_file(&tx, &request).await;
        tx.commit().await.unwrap();
        std::fs::write(&old_path, NEW).unwrap();

        // The old namespace syscall really completed, but its stale callback
        // must not publish V1 over the V2 catalog attributes.
        std::fs::rename(&old_path, &next_path).unwrap();
        assert!(matches!(
            f.catalog
                .apply(&original.mount_id, &original.operation_id)
                .await,
            Err(CatalogError::Conflict)
        ));
        let current = f
            .catalog
            .get(&f.config.mount_id, old.occurrence_id)
            .await
            .unwrap();
        assert_eq!(current.file, Some(f.new.clone()));
        let replacement = f
            .plan(PublicationChange::Put {
                expected: Some(current.stamp()),
                desired: f
                    .catalog
                    .desired(
                        &f.config.mount_id,
                        old.parent,
                        old.entry_id.as_deref().unwrap(),
                    )
                    .await
                    .unwrap()
                    .unwrap(),
                replace: None,
            })
            .await;
        assert!(matches!(
            f.catalog.prepare(&replacement).await,
            Err(CatalogError::Conflict)
        ));

        // Reconcile the real directory back to the replacement's applied
        // preconditions after the synchronous old syscall has drained. This
        // tests the catalog boundary, not a mounted `weft-mount-publisher` callback adapter.
        assert!(!old_path.exists());
        assert_eq!(std::fs::read(&next_path).unwrap(), NEW);
        std::fs::rename(&next_path, &old_path).unwrap();
        assert_eq!(std::fs::read(&old_path).unwrap(), NEW);
        assert!(!next_path.exists());
        assert!(matches!(
            f.catalog.supersede(&original, &original).await,
            Err(CatalogError::Conflict)
        ));
        let mut foreign = replacement.clone();
        foreign.mount_id = id();
        assert!(matches!(
            f.catalog.supersede(&original, &foreign).await,
            Err(CatalogError::Conflict)
        ));
        let mut changed_original = original.clone();
        changed_original.cursor.through = 0;
        assert!(matches!(
            f.catalog.supersede(&changed_original, &replacement).await,
            Err(CatalogError::Conflict)
        ));

        let admitted = f.catalog.supersede(&original, &replacement).await.unwrap();
        assert_eq!(admitted.intent, replacement);
        assert!(admitted.receipt.is_none());
        assert!(admitted.superseded.is_none());
        assert_eq!(
            f.catalog.supersede(&original, &replacement).await.unwrap(),
            admitted
        );
        assert!(matches!(
            f.catalog.supersede(&replacement, &original).await,
            Err(CatalogError::Conflict)
        ));
        let mut cycle = replacement.clone();
        cycle.operation_id = original.operation_id.clone();
        assert!(matches!(
            f.catalog.supersede(&replacement, &cycle).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            f.catalog
                .pending(&f.config.mount_id, "", 8)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            entities::intent::Entity::find()
                .filter(entities::intent::Column::Settled.eq(false))
                .count(f.store.connection())
                .await
                .unwrap(),
            2
        );
        let recorded = f
            .catalog
            .publication(&original.mount_id, &original.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recorded.intent, original);
        assert!(recorded.receipt.is_none());
        let superseded = recorded.superseded.unwrap();
        assert_eq!(
            superseded.replacement_operation_id,
            replacement.operation_id
        );
        assert!(superseded.settled_by.is_none());
        assert!(matches!(
            f.catalog
                .advance_cursor(&original.mount_id, &cursor, &replacement.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .apply(&original.mount_id, &original.operation_id)
                .await,
            Err(CatalogError::Conflict)
        ));

        let url = f.url.clone();
        drop(f.catalog);
        f.store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        let before = catalog
            .publication(&original.mount_id, &original.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.intent, original);
        assert!(before.receipt.is_none());
        assert!(before.superseded.unwrap().settled_by.is_none());
        assert!(matches!(
            catalog
                .advance_cursor(&original.mount_id, &cursor, &replacement.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        std::fs::rename(&old_path, &next_path).unwrap();
        let receipt = catalog
            .apply(&replacement.mount_id, &replacement.operation_id)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&next_path).unwrap(), NEW);
        let after = catalog
            .lookup(&replacement.mount_id, old.parent, "published.bin")
            .await
            .unwrap();
        assert_eq!(after.file, Some(f.new.clone()));
        assert_eq!(after.file_id, old.file_id);
        assert!(matches!(
            catalog
                .apply(&original.mount_id, &original.operation_id)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            catalog
                .get(&replacement.mount_id, old.occurrence_id)
                .await
                .unwrap(),
            after
        );
        let settled = catalog
            .publication(&original.mount_id, &original.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.intent, original);
        assert!(settled.receipt.is_none());
        assert_eq!(
            settled.superseded.unwrap().settled_by,
            Some(PublicationSettlement::Applied(receipt.clone()))
        );
        assert_eq!(
            catalog
                .apply(&replacement.mount_id, &replacement.operation_id)
                .await
                .unwrap(),
            receipt
        );
        catalog
            .advance_cursor(&original.mount_id, &cursor, &replacement.cursor)
            .await
            .unwrap();
        assert_eq!(
            catalog.cursor(&original.mount_id).await.unwrap(),
            replacement.cursor
        );
        assert_eq!(
            store.item_state(&f.config.space).await.unwrap().change_head,
            replacement.cursor.through
        );
        assert_eq!(
            entities::intent::Entity::find()
                .filter(entities::intent::Column::Settled.eq(false))
                .count(store.connection())
                .await
                .unwrap(),
            0
        );
        assert_eq!(opened.file(), &f.old);
        assert_eq!(&reader.read_at(0, opened.file().size).unwrap()[..], OLD);
        active.begin_close();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), active.close())
                .await
                .is_err()
        );
        drop(reader);
        opened.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        assert_eq!(f.cas.pin_count(&f.old.hash).unwrap(), 0);
        drop(catalog);
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_new_entry_receipt_publishes_v2_while_old_open_file_keeps_v1() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let old = f.path(&["P1", "alias.bin"]).await;
        let active = ActiveEntries::new(4).unwrap();
        let old_fd = active.retain(old.clone()).unwrap().open_file().unwrap();
        let mut old_reader = f.cas.open_reader(&old_fd.file().hash).unwrap();
        let dirty = f.dirty();
        let cursor = f.catalog.cursor(&f.config.mount_id).await.unwrap();
        let mutation = f
            .mutate(&[
                ItemMutation::Unlink {
                    edge_id: old.entry_id.clone().unwrap(),
                },
                ItemMutation::SetFile {
                    item: reference(&old.canonical_item_id),
                    file: f.new.clone(),
                },
                link(
                    "replacement",
                    reference(&f.items["p1"]),
                    reference(&old.canonical_item_id),
                    "new.bin",
                ),
            ])
            .await;
        let remove = f
            .plan(PublicationChange::Remove {
                expected: old.stamp(),
            })
            .await;
        f.catalog.prepare(&remove).await.unwrap();
        f.catalog
            .apply(&remove.mount_id, &remove.operation_id)
            .await
            .unwrap();
        assert!(
            !f.catalog
                .get(&f.config.mount_id, old.occurrence_id)
                .await
                .unwrap()
                .present
        );
        assert_eq!(
            f.catalog
                .file(&f.config.mount_id, old.file_id)
                .await
                .unwrap()
                .file,
            f.old
        );
        let desired = f
            .catalog
            .desired(
                &f.config.mount_id,
                old.parent,
                &mutation.created_edges["replacement"],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.file, Some(f.new.clone()));
        let put = f
            .plan(PublicationChange::Put {
                expected: None,
                desired,
                replace: None,
            })
            .await;
        f.catalog.prepare(&put).await.unwrap();
        let receipt = f
            .catalog
            .apply(&put.mount_id, &put.operation_id)
            .await
            .unwrap();
        let current = f
            .catalog
            .lookup(&f.config.mount_id, old.parent, "new.bin")
            .await
            .unwrap();
        assert_eq!(current.file, Some(f.new.clone()));
        assert_eq!(current.file_id, old.file_id);
        assert_ne!(current.occurrence_id, old.occurrence_id);
        assert_eq!(
            current.entry_id.as_ref(),
            Some(&mutation.created_edges["replacement"])
        );
        assert_eq!(receipt.occurrence_id, current.occurrence_id);
        assert_eq!(current.content_revision, Some(receipt.catalog_revision));
        let new_fd = active.retain(current.clone()).unwrap().open_file().unwrap();
        let mut new_reader = f.cas.open_reader(&new_fd.file().hash).unwrap();
        assert_eq!(&new_reader.read_at(0, new_fd.file().size).unwrap()[..], NEW);
        assert_eq!(old_fd.file(), &f.old);
        assert_eq!(&old_reader.read_at(0, old_fd.file().size).unwrap()[..], OLD);
        let other = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(other.file_id, current.file_id);
        assert_eq!(other.file, current.file);
        let stale = f.commit();
        let tx = f.catalog.begin().await.unwrap();
        assert!(matches!(
            f.catalog.commit_file_in_transaction(&tx, &stale).await,
            Err(CatalogError::Conflict)
        ));
        tx.rollback().await.unwrap();
        assert!(dirty.exists());
        assert!(f.catalog.file_receipt(&stale).await.unwrap().is_none());
        f.catalog
            .advance_cursor(&f.config.mount_id, &cursor, &put.cursor)
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .apply(&put.mount_id, &put.operation_id)
                .await
                .unwrap(),
            receipt
        );
        drop(new_reader);
        new_fd.finish(Ok(())).unwrap();
        drop(old_reader);
        old_fd.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().entries, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn nfc_exact_temp_replace_keeps_selected_path_other_edge_and_old_fd_after_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let links = f
            .mutate(&[
                link(
                    "a",
                    reference(&f.items["p2"]),
                    reference(&f.items["old"]),
                    "é",
                ),
                link(
                    "b",
                    reference(&f.items["p2"]),
                    reference(&f.items["old"]),
                    "e\u{301}",
                ),
            ])
            .await;
        let parent = f.path(&["P2"]).await;
        let page = f
            .catalog
            .page(&f.config.mount_id, parent.occurrence_id, "", 8)
            .await
            .unwrap();
        let destination = page
            .entries
            .iter()
            .find(|e| e.entry_id.as_ref() == Some(&links.created_edges["a"]))
            .unwrap()
            .clone();
        let other = page
            .entries
            .iter()
            .find(|e| e.entry_id.as_ref() == Some(&links.created_edges["b"]))
            .unwrap()
            .clone();
        let alias = f.path(&["P1", "alias.bin"]).await;
        let temporary = f.path(&["save.tmp"]).await;
        assert!(destination.name.starts_with("é~"));
        assert_ne!(destination.name, other.name);
        assert_eq!(destination.file_id, other.file_id);
        assert_eq!(destination.file_id, alias.file_id);
        let active = ActiveEntries::new(4).unwrap();
        let old_fd = active
            .retain(destination.clone())
            .unwrap()
            .open_file()
            .unwrap();
        let mut reader = f.cas.open_reader(&old_fd.file().hash).unwrap();
        let observed = f.dir.path().join("observed-nfc-directory");
        std::fs::create_dir(&observed).unwrap();
        let selected_path = observed.join(&destination.name);
        let other_path = observed.join(&other.name);
        let temporary_path = observed.join("save.tmp");
        std::fs::write(&selected_path, OLD).unwrap();
        std::fs::hard_link(&selected_path, &other_path).unwrap();
        let mut os_old_fd = std::fs::File::open(&selected_path).unwrap();
        std::fs::write(&temporary_path, NEW).unwrap();
        std::fs::rename(&temporary_path, &selected_path).unwrap();
        let request = RenameEntry {
            operation_id: id(),
            mount_id: f.config.mount_id.clone(),
            source: temporary.stamp(),
            destination_parent: parent.occurrence_id,
            name: destination.name.clone(),
            replace: Some(destination.stamp()),
        };
        let receipt = f.catalog.rename(&f.store, &request).await.unwrap();
        let replaced = f
            .catalog
            .lookup(&f.config.mount_id, parent.occurrence_id, &destination.name)
            .await
            .unwrap();
        assert_eq!(receipt.entry, replaced);
        assert_eq!(replaced.name, destination.name);
        assert_eq!(replaced.occurrence_id, temporary.occurrence_id);
        assert_eq!(replaced.file_id, temporary.file_id);
        assert_eq!(replaced.entry_id, temporary.entry_id);
        assert_eq!(replaced.canonical_item_id, temporary.canonical_item_id);
        assert_eq!(replaced.file, Some(f.new.clone()));
        assert_ne!(replaced.file_id, old_fd.entry().file_id);
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, other.occurrence_id)
                .await
                .unwrap(),
            other
        );
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, alias.occurrence_id)
                .await
                .unwrap(),
            alias
        );
        let parents = f
            .store
            .item_parents(&f.config.space, &f.items["old"], "", 128)
            .await
            .unwrap();
        let edge_ids: Vec<_> = parents
            .entries
            .iter()
            .filter_map(|entry| entry.edge.as_ref().map(|edge| edge.id.as_str()))
            .collect();
        assert!(!edge_ids.contains(&links.created_edges["a"].as_str()));
        assert!(edge_ids.contains(&links.created_edges["b"].as_str()));
        assert!(edge_ids.contains(&f.edges["alias"].as_str()));
        assert!(edge_ids.contains(&f.edges["media"].as_str()));
        assert_eq!(
            f.store
                .item_get(&f.config.space, &f.items["old"])
                .await
                .unwrap()
                .unwrap()
                .summary
                .file,
            Some(f.old.clone())
        );
        assert_eq!(
            entities::name_binding::Entity::find()
                .count(f.store.connection())
                .await
                .unwrap(),
            1
        );
        assert!(
            !f.catalog
                .get(&f.config.mount_id, destination.occurrence_id)
                .await
                .unwrap()
                .present
        );
        assert_eq!(std::fs::read(&selected_path).unwrap(), NEW);
        assert_eq!(std::fs::read(&other_path).unwrap(), OLD);
        let mut old_bytes = Vec::new();
        std::io::Read::read_to_end(&mut os_old_fd, &mut old_bytes).unwrap();
        assert_eq!(old_bytes, OLD);
        assert_eq!(&reader.read_at(0, old_fd.file().size).unwrap()[..], OLD);
        assert_eq!(
            &f.cas
                .open_reader(&replaced.file.as_ref().unwrap().hash)
                .unwrap()
                .read_at(0, f.new.size)
                .unwrap()[..],
            NEW
        );
        assert_eq!(f.catalog.rename(&f.store, &request).await.unwrap(), receipt);
        // Raw NFC absence is still not permission to overwrite another edge.
        assert!(matches!(
            f.catalog
                .rename(
                    &f.store,
                    &RenameEntry {
                        operation_id: id(),
                        mount_id: f.config.mount_id.clone(),
                        source: replaced.stamp(),
                        destination_parent: parent.occurrence_id,
                        name: "é".into(),
                        replace: None,
                    }
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            f.catalog
                .desired(
                    &f.config.mount_id,
                    parent.occurrence_id,
                    replaced.entry_id.as_deref().unwrap()
                )
                .await
                .unwrap()
                .unwrap()
                .name,
            destination.name
        );

        let url = f.url.clone();
        drop(f.catalog);
        f.store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        assert_eq!(
            catalog
                .lookup(&request.mount_id, parent.occurrence_id, &destination.name)
                .await
                .unwrap(),
            replaced
        );
        assert_eq!(
            catalog
                .lookup(&request.mount_id, parent.occurrence_id, &other.name)
                .await
                .unwrap(),
            other
        );
        assert_eq!(
            catalog
                .desired(
                    &request.mount_id,
                    parent.occurrence_id,
                    replaced.entry_id.as_deref().unwrap()
                )
                .await
                .unwrap()
                .unwrap()
                .name,
            destination.name
        );
        let again = catalog
            .page(&request.mount_id, parent.occurrence_id, "", 8)
            .await
            .unwrap();
        assert!(
            again
                .entries
                .iter()
                .any(|e| e.name == destination.name && e.file_id == temporary.file_id)
        );
        assert!(
            again
                .entries
                .iter()
                .any(|e| e.name == other.name && e.file_id == other.file_id)
        );
        assert_eq!(f.cas.pin_count(&f.old.hash).unwrap(), 1);
        drop(os_old_fd);
        drop(reader);
        old_fd.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        assert_eq!(f.cas.pin_count(&f.old.hash).unwrap(), 0);
        drop(catalog);
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}
