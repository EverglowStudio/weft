use super::*;

#[tokio::test]
async fn prepared_publication_survives_reopen_and_callback_receipt_is_idempotent_without_echo() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let old = f.path(&["P1", "alias.bin"]).await;
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: old.entry_id.clone().unwrap(),
            name: "published.bin".into(),
        }])
        .await;
        let desired = f
            .catalog
            .desired(
                &f.config.mount_id,
                old.parent,
                old.entry_id.as_deref().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.name, "published.bin");
        assert_eq!(f.path(&["P1", "alias.bin"]).await, old);
        assert!(matches!(
            f.catalog
                .lookup(&f.config.mount_id, old.parent, "published.bin")
                .await,
            Err(CatalogError::NotFound)
        ));
        let intent = f
            .plan(PublicationChange::Put {
                expected: Some(old.stamp()),
                desired,
                replace: None,
            })
            .await;
        let cursor = f.catalog.cursor(&f.config.mount_id).await.unwrap();
        f.catalog.prepare(&intent).await.unwrap();
        assert_eq!(
            f.catalog
                .pending(&f.config.mount_id, "", 8)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(matches!(
            f.catalog
                .advance_cursor(&f.config.mount_id, &cursor, &intent.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, old.occurrence_id)
                .await
                .unwrap(),
            old
        );
        let graph_cursor = f.cursor().await;
        let url = f.url.clone();
        drop(f.catalog);
        f.store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        let pending = catalog
            .publication(&intent.mount_id, &intent.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.intent, intent);
        assert!(pending.receipt.is_none());
        let receipt = catalog
            .apply(&intent.mount_id, &intent.operation_id)
            .await
            .unwrap();
        assert_eq!(receipt.occurrence_id, old.occurrence_id);
        assert_eq!(receipt.file_id, old.file_id);
        assert_eq!(
            catalog
                .apply(&intent.mount_id, &intent.operation_id)
                .await
                .unwrap(),
            receipt
        );
        assert_eq!(
            catalog
                .lookup(&intent.mount_id, old.parent, "published.bin")
                .await
                .unwrap()
                .occurrence_id,
            old.occurrence_id
        );
        let state = store.item_state(&f.config.space).await.unwrap();
        assert_eq!(state.epoch, graph_cursor.epoch);
        assert_eq!(state.change_head, graph_cursor.through);
        catalog
            .advance_cursor(&intent.mount_id, &cursor, &intent.cursor)
            .await
            .unwrap();
        assert!(
            catalog
                .pending(&intent.mount_id, "", 8)
                .await
                .unwrap()
                .is_empty()
        );
        let mut changed = intent.clone();
        changed.cursor.through += 1;
        assert!(matches!(
            catalog.prepare(&changed).await,
            Err(CatalogError::Conflict)
        ));
        let mut impossible = intent.cursor.clone();
        impossible.through += 1;
        assert!(matches!(
            catalog
                .advance_cursor(&intent.mount_id, &intent.cursor, &impossible)
                .await,
            Err(CatalogError::Conflict)
        ));
        // Equal-cursor advance_cursor takes the read-only fast path without WAL growth
        // while preserving Conflict checks on mismatched cursors.
        let wal = f.dir.path().join("catalog.sqlite-wal");
        catalog
            .advance_cursor(&intent.mount_id, &intent.cursor, &intent.cursor)
            .await
            .unwrap();
        let wal_before = std::fs::metadata(&wal).expect("wal file exists").len();
        assert!(wal_before > 0);
        for _ in 0..16 {
            catalog
                .advance_cursor(&intent.mount_id, &intent.cursor, &intent.cursor)
                .await
                .unwrap();
        }
        let wal_after = std::fs::metadata(&wal).expect("wal file exists").len();
        assert_eq!(
            wal_after, wal_before,
            "noop equal advance_cursor must not emit SQLite WAL writes"
        );
        assert!(matches!(
            catalog
                .advance_cursor(&intent.mount_id, &impossible, &impossible)
                .await,
            Err(CatalogError::Conflict)
        ));
        drop(catalog);
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn canonical_hide_restore_preserves_identity_but_never_restores_unlinked_edge() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let alias = f.path(&["P1", "alias.bin"]).await;
        f.mutate(&[ItemMutation::Delete {
            item: reference(&alias.canonical_item_id),
        }])
        .await;
        assert!(
            f.catalog
                .desired(
                    &f.config.mount_id,
                    alias.parent,
                    alias.entry_id.as_deref().unwrap()
                )
                .await
                .unwrap()
                .is_none()
        );
        let remove = f
            .plan(PublicationChange::Remove {
                expected: alias.stamp(),
            })
            .await;
        f.catalog.prepare(&remove).await.unwrap();
        f.catalog
            .apply(&remove.mount_id, &remove.operation_id)
            .await
            .unwrap();
        let hidden = f
            .catalog
            .get(&f.config.mount_id, alias.occurrence_id)
            .await
            .unwrap();
        assert!(!hidden.present);
        f.mutate(&[ItemMutation::Restore {
            item: reference(&alias.canonical_item_id),
        }])
        .await;
        assert!(matches!(
            f.catalog
                .lookup(&f.config.mount_id, alias.parent, "alias.bin")
                .await,
            Err(CatalogError::NotFound)
        ));
        let desired = f
            .catalog
            .desired(
                &f.config.mount_id,
                alias.parent,
                alias.entry_id.as_deref().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        let restore = f
            .plan(PublicationChange::Put {
                expected: Some(hidden.stamp()),
                desired,
                replace: None,
            })
            .await;
        f.catalog.prepare(&restore).await.unwrap();
        f.catalog
            .apply(&restore.mount_id, &restore.operation_id)
            .await
            .unwrap();
        let restored = f.path(&["P1", "alias.bin"]).await;
        assert_eq!(restored.occurrence_id, alias.occurrence_id);
        assert_eq!(restored.file_id, alias.file_id);
        assert_eq!(restored.entry_id, alias.entry_id);
        f.catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: f.config.mount_id.clone(),
                    expected: restored.stamp(),
                },
            )
            .await
            .unwrap();
        f.mutate(&[ItemMutation::Delete {
            item: reference(&alias.canonical_item_id),
        }])
        .await;
        f.mutate(&[ItemMutation::Restore {
            item: reference(&alias.canonical_item_id),
        }])
        .await;
        assert!(
            f.catalog
                .desired(
                    &f.config.mount_id,
                    alias.parent,
                    alias.entry_id.as_deref().unwrap()
                )
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.path(&["P2", "Shared", "media.bin"]).await.file_id,
            alias.file_id
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_absent_destination_is_rechecked_after_real_competing_rename() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["save.tmp"]).await;
        let competitor = f.path(&["P1", "alias.bin"]).await;
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: source.entry_id.clone().unwrap(),
            name: "destination.bin".into(),
        }])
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
        let plan = f
            .plan(PublicationChange::Put {
                expected: Some(source.stamp()),
                desired,
                replace: None,
            })
            .await;
        f.catalog.prepare(&plan).await.unwrap();
        // The graph can progress while the OS syscall is outside the transaction.
        f.mutate(&[ItemMutation::Delete {
            item: reference(&source.canonical_item_id),
        }])
        .await;
        let competing = RenameEntry {
            operation_id: id(),
            mount_id: f.config.mount_id.clone(),
            source: competitor.stamp(),
            destination_parent: OccurrenceId::ROOT,
            name: "destination.bin".into(),
            replace: None,
        };
        let moved = f.catalog.rename(&f.store, &competing).await.unwrap();
        assert!(matches!(
            f.catalog.apply(&plan.mount_id, &plan.operation_id).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(f.path(&["destination.bin"]).await, moved.entry);
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, source.occurrence_id)
                .await
                .unwrap(),
            source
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
async fn unpublished_replacement_cannot_steal_applied_name_during_lazy_enumeration() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let old = f.path(&["P1", "alias.bin"]).await;
        let result = f
            .mutate(&[
                ItemMutation::Unlink {
                    edge_id: old.entry_id.clone().unwrap(),
                },
                link(
                    "replacement",
                    reference(&f.items["p1"]),
                    reference(&f.items["new"]),
                    "alias.bin",
                ),
            ])
            .await;
        let page = f
            .catalog
            .page(&f.config.mount_id, old.parent, "", 128)
            .await
            .unwrap();
        let named: Vec<_> = page
            .entries
            .iter()
            .filter(|row| row.name == "alias.bin")
            .collect();
        assert_eq!(named, vec![&old]);
        let desired = f
            .catalog
            .desired(
                &f.config.mount_id,
                old.parent,
                &result.created_edges["replacement"],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.name, "alias.bin");
        let plan = f
            .plan(PublicationChange::Put {
                expected: None,
                desired,
                replace: Some(old.stamp()),
            })
            .await;
        f.catalog.prepare(&plan).await.unwrap();
        f.catalog
            .apply(&plan.mount_id, &plan.operation_id)
            .await
            .unwrap();
        let replacement = f.path(&["P1", "alias.bin"]).await;
        assert_ne!(replacement.file_id, old.file_id);
        assert_eq!(replacement.file, Some(f.new.clone()));
        f.close().await;
    })
    .await
    .unwrap();
}
