use super::*;

#[tokio::test]
async fn canonical_write_updates_alias_attributes_while_old_reader_stays_pinned() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        let b = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(a.file_id, b.file_id);
        let active = ActiveEntries::new(8).unwrap();
        let opened = active.retain(a.clone()).unwrap().open_file().unwrap();
        let mut reader = f.cas.open_reader(&opened.file().hash).unwrap();
        assert_eq!(f.cas.pin_count(&f.old.hash).unwrap(), 1);
        let request = f.commit();
        let tx = f.catalog.begin().await.unwrap();
        let receipt = f
            .catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        f.set_file(&tx, &request).await;
        tx.commit().await.unwrap();
        let next_a = f
            .catalog
            .get(&f.config.mount_id, a.occurrence_id)
            .await
            .unwrap();
        let next_b = f
            .catalog
            .get(&f.config.mount_id, b.occurrence_id)
            .await
            .unwrap();
        assert_eq!(next_a.file_id, a.file_id);
        assert_eq!(next_b.file_id, a.file_id);
        assert_eq!(next_a.file, Some(f.new.clone()));
        assert_eq!(next_b.file, next_a.file);
        assert_eq!(next_b.content_revision, next_a.content_revision);
        assert_eq!(next_a.content_revision, Some(receipt.catalog_revision));
        assert_eq!(
            f.catalog
                .file(&f.config.mount_id, a.file_id)
                .await
                .unwrap()
                .file,
            f.new
        );
        assert_eq!(opened.file(), &f.old);
        assert_eq!(&reader.read_at(0, opened.file().size).unwrap()[..], OLD);
        let tx = f.catalog.begin().await.unwrap();
        assert_eq!(
            f.catalog
                .commit_file_in_transaction(&tx, &request)
                .await
                .unwrap(),
            receipt
        );
        f.set_file(&tx, &request).await;
        tx.commit().await.unwrap();
        let mut conflict = request.clone();
        conflict.durable_revision += 1;
        let tx = f.catalog.begin().await.unwrap();
        assert!(matches!(
            f.catalog.commit_file_in_transaction(&tx, &conflict).await,
            Err(CatalogError::Conflict)
        ));
        tx.rollback().await.unwrap();
        assert_eq!(
            f.catalog.file_receipt(&request).await.unwrap(),
            Some(receipt)
        );
        active.begin_close();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), active.close())
                .await
                .is_err()
        );
        assert_eq!(active.stats().leases, 1);
        assert_eq!(f.cas.pin_count(&f.old.hash).unwrap(), 1);
        drop(reader);
        opened.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().entries, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn temp_replace_preserves_other_alias_old_fd_and_source_identity() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let destination = f.path(&["P1", "alias.bin"]).await;
        let other = f.path(&["P2", "Shared", "media.bin"]).await;
        let temporary = f.path(&["save.tmp"]).await;
        let parent = f.path(&["P1"]).await;
        let active = ActiveEntries::new(8).unwrap();
        let old_fd = active
            .retain(destination.clone())
            .unwrap()
            .open_file()
            .unwrap();
        let mut old_reader = f.cas.open_reader(&old_fd.file().hash).unwrap();
        let request = RenameEntry {
            operation_id: id(),
            mount_id: f.config.mount_id.clone(),
            source: temporary.stamp(),
            destination_parent: parent.occurrence_id,
            name: destination.name.clone(),
            replace: Some(destination.stamp()),
        };
        let receipt = f.catalog.rename(&f.store, &request).await.unwrap();
        let replaced = f.path(&["P1", "alias.bin"]).await;
        assert_eq!(receipt.entry, replaced);
        assert_eq!(replaced.occurrence_id, temporary.occurrence_id);
        assert_eq!(replaced.entry_id, temporary.entry_id);
        assert_eq!(replaced.file_id, temporary.file_id);
        assert_ne!(replaced.file_id, destination.file_id);
        assert_eq!(replaced.file, Some(f.new.clone()));
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, other.occurrence_id)
                .await
                .unwrap(),
            other
        );
        assert_eq!(
            old_fd.entry().canonical_item_id,
            destination.canonical_item_id
        );
        assert_eq!(old_fd.file(), &f.old);
        assert_eq!(&old_reader.read_at(0, old_fd.file().size).unwrap()[..], OLD);
        assert_eq!(
            &f.cas
                .open_reader(&replaced.file.unwrap().hash)
                .unwrap()
                .read_at(0, f.new.size)
                .unwrap()[..],
            NEW
        );
        assert!(
            !f.catalog
                .get(&f.config.mount_id, destination.occurrence_id)
                .await
                .unwrap()
                .present
        );
        let parents = f
            .store
            .item_parents(&f.config.space, &f.items["old"], "", 128)
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        assert_eq!(
            parents.entries[0].edge.as_ref().unwrap().id,
            f.edges["media"]
        );
        drop(old_reader);
        old_fd.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn real_constraint_failure_rolls_back_graph_catalog_receipt_and_retains_close_cause() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let active = ActiveEntries::new(2).unwrap();
        let lease = active.retain(entry.clone()).unwrap();
        let dirty = f.dirty();
        let command = id();
        // Real SQLite insert failure at the FINAL catalog receipt, after `weft-storage` and
        // applied-row candidates have executed in the same transaction.
        f.store
            .connection()
            .execute(Table::drop().table(entities::receipt::Entity))
            .await
            .unwrap();
        let mut table = Schema::new(sea_orm::DbBackend::Sqlite)
            .create_table_from_entity(entities::receipt::Entity);
        table.check(Expr::col(entities::receipt::Column::OperationId).ne(&command));
        f.store.connection().execute(&table).await.unwrap();
        let request = RenameEntry {
            operation_id: command.clone(),
            mount_id: f.config.mount_id.clone(),
            source: entry.stamp(),
            destination_parent: entry.parent,
            name: "after.bin".into(),
            replace: None,
        };
        let state = f.cursor().await;
        let error = f.catalog.rename(&f.store, &request).await.unwrap_err();
        assert!(matches!(error, CatalogError::Database(_)));
        assert!(std::error::Error::source(&error).is_some());
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap(),
            entry
        );
        assert_eq!(f.cursor().await, state);
        assert_eq!(f.path(&["P1", "alias.bin"]).await, entry);
        assert!(
            f.catalog
                .lookup(&f.config.mount_id, entry.parent, "after.bin")
                .await
                .is_err()
        );
        assert_eq!(
            std::fs::read(&dirty).unwrap(),
            b"accepted local write, not a download cache"
        );
        let reason = error.to_string();
        assert!(lease.finish(Err(error)).is_err());
        assert_eq!(active.close().await.unwrap_err().to_string(), reason);
        assert_eq!(active.close().await.unwrap_err().to_string(), reason);
        assert_eq!(active.stats().leases, 0);
        assert_eq!(active.stats().entries, 0);
        f.store
            .connection()
            .execute(Table::drop().table(entities::receipt::Entity))
            .await
            .unwrap();
        f.store
            .connection()
            .execute(
                &Schema::new(sea_orm::DbBackend::Sqlite)
                    .create_table_from_entity(entities::receipt::Entity),
            )
            .await
            .unwrap();
        // The same command can now commit: rollback never published `weft-storage` candidates.
        f.catalog.rename(&f.store, &request).await.unwrap();
        assert_eq!(f.path(&["P1", "after.bin"]).await.file_id, entry.file_id);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn file_hook_setfile_ready_and_receipt_rollback_together() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let request = f.commit();
        let dirty = f.dirty();
        let before = f.cursor().await;
        let tx = f.catalog.begin().await.unwrap();
        f.catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        f.set_file(&tx, &request).await;
        // The outer `weft-writeback` transaction owns the decision; nothing leaks on rollback.
        tx.rollback().await.unwrap();
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap(),
            entry
        );
        assert_eq!(
            f.store
                .item_get(&f.config.space, &request.canonical_item_id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .file,
            Some(f.old.clone())
        );
        assert_eq!(f.cursor().await, before);
        assert!(f.catalog.file_receipt(&request).await.unwrap().is_none());
        assert!(
            f.store
                .item_local_file(&f.config.space, &request.canonical_item_id)
                .await
                .unwrap()
                .is_none_or(|file| file.status != LocalFileStatus::Ready)
        );
        assert!(dirty.exists());
        let tx = f.catalog.begin().await.unwrap();
        let receipt = f
            .catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        f.set_file(&tx, &request).await;
        tx.commit().await.unwrap();
        let mount = f.config.mount_id.clone();
        let url = f.url.clone();
        drop(f.catalog);
        f.store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        let reopened = CatalogStore::open(&store).await.unwrap();
        assert_eq!(
            reopened.file_receipt(&request).await.unwrap(),
            Some(receipt)
        );
        assert_eq!(
            reopened
                .get(&mount, entry.occurrence_id)
                .await
                .unwrap()
                .file,
            Some(f.new)
        );
        drop(reopened);
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn independent_sqlite_writer_waits_for_immediate_and_stale_expected_conflicts() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let original = f.path(&["P1", "alias.bin"]).await;
        let other = Store::open(&f.url).await.unwrap();
        let request = f.commit();
        let dirty = f.dirty();
        let tx = f.catalog.begin().await.unwrap();
        f.catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        let remote = [ItemMutation::SetFile {
            item: reference(&f.items["old"]),
            file: f.old.clone(),
        }];
        let remote_command = id();
        {
            let competing = other.item_mutate(&f.config.space, &remote_command, None, &remote);
            tokio::pin!(competing);
            // This is a different SQLite pool: there is no shared Rust mutex to wait on.
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut competing)
                    .await
                    .is_err()
            );
            f.set_file(&tx, &request).await;
            tx.commit().await.unwrap();
            tokio::time::timeout(WAIT, competing)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(
            other
                .item_get(&f.config.space, &f.items["old"])
                .await
                .unwrap()
                .unwrap()
                .summary
                .file,
            Some(f.old.clone())
        );
        // A later local close must compare the expected new version with that
        // newly committed remote replacement instead of overwriting it.
        let mut stale = request.clone();
        stale.operation_id = id();
        stale.expected_file = f.new.clone();
        let tx = f.catalog.begin().await.unwrap();
        assert!(matches!(
            f.catalog.commit_file_in_transaction(&tx, &stale).await,
            Err(CatalogError::Conflict)
        ));
        tx.rollback().await.unwrap();
        assert!(f.catalog.file_receipt(&stale).await.unwrap().is_none());
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, original.occurrence_id)
                .await
                .unwrap()
                .file,
            Some(f.new.clone())
        );
        assert!(dirty.exists());
        other.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}
