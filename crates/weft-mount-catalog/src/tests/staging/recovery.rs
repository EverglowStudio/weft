use super::*;

#[tokio::test]
async fn new_directory_reopens_unexpanded_and_reverts_before_real_successor_installation() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = f.config.mount_id.clone();
        // P1 already has alive Shared/alias.bin graph edges, but neither the
        // new directory nor its children have ever been realized.
        let plan = put_plan(&f, OccurrenceId::ROOT, &f.edges["p1"], None, None).await;
        let before = f.catalog.cursor(&mount).await.unwrap();
        let graph_before = f.cursor().await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        assert!(stage.source.is_none());
        assert_eq!(stage.temporary.kind, EntryKind::Directory);
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir(&disk).unwrap();
        let temporary = disk.join(&stage.temporary.name);
        std::fs::create_dir(&temporary).unwrap();
        let first = create_operand(&stage.temporary);
        let materialized = callback(&f, &plan, &first).await;
        assert_eq!(
            materialized.staging.phase,
            PublicationStagePhase::Materialized
        );
        assert!(materialized.receipt.is_none());

        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .staging(&mount, &plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            materialized.staging
        );
        let count = entities::entry::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap();
        assert!(matches!(
            f.catalog
                .lookup(&mount, stage.temporary.occurrence_id, "alias.bin")
                .await,
            Err(CatalogError::NotFound)
        ));
        let page = f
            .catalog
            .page(&mount, stage.temporary.occurrence_id, "", 128)
            .await
            .unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
        assert!(
            f.catalog
                .realized_children(&mount, stage.temporary.occurrence_id, OccurrenceId(0), 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            entities::entry::Entity::find()
                .count(f.store.connection())
                .await
                .unwrap(),
            count
        );
        assert_eq!(std::fs::read_dir(&temporary).unwrap().count(), 0);
        // The same barrier also rejects ordinary namespace writes into the
        // uninstalled slot; it is not merely a filter on directory listings.
        let other = f.path(&["save.tmp"]).await;
        assert!(matches!(
            f.catalog
                .rename(
                    &f.store,
                    &RenameEntry {
                        operation_id: id(),
                        mount_id: mount.clone(),
                        source: other.stamp(),
                        destination_parent: stage.temporary.occurrence_id,
                        name: "moved.bin".into(),
                        replace: None,
                    }
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(
            f.catalog.get(&mount, other.occurrence_id).await.unwrap(),
            other
        );
        assert!(matches!(
            f.catalog.lookup(&mount, OccurrenceId::ROOT, "P1").await,
            Err(CatalogError::NotFound)
        ));

        std::fs::remove_dir(&temporary).unwrap();
        assert!(!temporary.exists());
        let reverse = PublicationCallback::RevertRemove {
            file_id: stage.temporary.file_id,
            native_incarnation: stage.temporary.native_incarnation,
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
        };
        let reverted = callback(&f, &plan, &reverse).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.entry.is_none() && reverted.receipt.is_none());
        assert!(
            !f.catalog
                .get(&mount, stage.temporary.occurrence_id)
                .await
                .unwrap()
                .present
        );
        assert_eq!(f.cursor().await, graph_before);
        assert!(
            graph::edge(
                f.store.connection(),
                &f.config.space,
                &f.items["p1"],
                &f.edges["alias"]
            )
            .await
            .unwrap()
            .is_some()
        );
        assert!(
            graph::edge(
                f.store.connection(),
                &f.config.space,
                &f.items["p1"],
                &f.edges["shared1"]
            )
            .await
            .unwrap()
            .is_some()
        );

        let f = reopen(f).await;
        assert_eq!(callback(&f, &plan, &reverse).await, reverted);
        assert!(matches!(
            f.catalog
                .publication_callback(&mount, &plan.operation_id, &first)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(f.catalog.pending(&mount, "", 128).await.unwrap().len(), 1);
        assert_eq!(f.catalog.cursor(&mount).await.unwrap(), before);
        assert!(matches!(
            f.catalog
                .advance_cursor(&mount, &before, &plan.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));

        let successor = put_plan(&f, OccurrenceId::ROOT, &f.edges["p1"], None, None).await;
        f.catalog.supersede(&plan, &successor).await.unwrap();
        let next = f
            .catalog
            .staging(&mount, &successor.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.temporary.occurrence_id, stage.temporary.occurrence_id);
        assert_ne!(next.temporary.file_id, stage.temporary.file_id);
        let next_path = disk.join(&next.temporary.name);
        std::fs::create_dir(&next_path).unwrap();
        let next = callback(&f, &successor, &create_operand(&next.temporary)).await;
        std::fs::rename(&next_path, disk.join("P1")).unwrap();
        let applied = callback(
            &f,
            &successor,
            &rename_operand(&next.staging.temporary, OccurrenceId::ROOT, "P1", None),
        )
        .await;
        assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
        let installed = applied.entry.unwrap();
        let receipt = applied.receipt.unwrap();
        let original = f
            .catalog
            .publication(&mount, &plan.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert!(original.receipt.is_none() && original.abandonment.is_none());
        assert_eq!(
            original.superseded.unwrap().settled_by,
            Some(PublicationSettlement::Applied(receipt))
        );
        assert!(f.catalog.pending(&mount, "", 128).await.unwrap().is_empty());
        f.catalog
            .advance_cursor(&mount, &before, &successor.cursor)
            .await
            .unwrap();

        // Installed directories retain the ordinary lazy-child rmdir check.
        assert!(
            f.catalog
                .realized_children(&mount, installed.occurrence_id, OccurrenceId(0), 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            f.catalog
                .unlink(
                    &f.store,
                    &UnlinkEntry {
                        operation_id: id(),
                        mount_id: mount.clone(),
                        expected: installed.stamp(),
                    }
                )
                .await,
            Err(CatalogError::NotEmpty)
        ));
        assert_eq!(
            f.catalog
                .lookup(&mount, installed.occurrence_id, "alias.bin")
                .await
                .unwrap()
                .file,
            Some(f.old.clone())
        );
        assert_eq!(f.cursor().await, graph_before);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn new_directory_revert_keeps_realized_children_and_pending_after_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let plan = put_plan(&f, OccurrenceId::ROOT, &f.edges["p1"], None, None).await;
        let mount = plan.mount_id.clone();
        let before = f.catalog.cursor(&mount).await.unwrap();
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let disk = f.dir.path().join(&stage.temporary.name);
        std::fs::create_dir(&disk).unwrap();
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        // Seed an already-realized child independently of the fresh-admission
        // barrier. Recovery must retain such durable state, never erase it to
        // make an uninstalled directory appear empty.
        let desired = f
            .catalog
            .desired(&mount, stage.temporary.occurrence_id, &f.edges["alias"])
            .await
            .unwrap()
            .unwrap();
        std::fs::write(disk.join(&desired.name), OLD).unwrap();
        let tx = f.catalog.begin().await.unwrap();
        let child = crate::catalog::put(&tx, &mount, None, &desired, false)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let f = reopen(f).await;
        assert_eq!(
            std::fs::remove_dir(&disk).unwrap_err().kind(),
            std::io::ErrorKind::DirectoryNotEmpty
        );
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &mount,
                    &plan.operation_id,
                    &PublicationCallback::RevertRemove {
                        file_id: stage.temporary.file_id,
                        native_incarnation: stage.temporary.native_incarnation,
                        parent: stage.temporary.parent,
                        name: stage.temporary.name.clone(),
                    }
                )
                .await,
            Err(CatalogError::NotEmpty)
        ));
        assert_eq!(
            f.catalog
                .staging(&mount, &plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            materialized.staging
        );
        assert_eq!(
            f.catalog
                .realized_children(&mount, stage.temporary.occurrence_id, OccurrenceId(0), 128)
                .await
                .unwrap(),
            vec![child.clone()]
        );
        assert_eq!(
            f.catalog
                .lookup(&mount, stage.temporary.occurrence_id, &child.name)
                .await
                .unwrap(),
            child
        );
        let page = f
            .catalog
            .page(&mount, stage.temporary.occurrence_id, "", 128)
            .await
            .unwrap();
        assert_eq!(page.entries, vec![child.clone()]);
        assert!(!page.has_more);
        assert_eq!(std::fs::read(disk.join(&child.name)).unwrap(), OLD);
        assert_eq!(f.cursor().await, plan.cursor);
        assert!(
            f.catalog
                .publication(&mount, &plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        assert_eq!(f.catalog.pending(&mount, "", 128).await.unwrap().len(), 1);
        assert!(matches!(
            f.catalog
                .advance_cursor(&mount, &before, &plan.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn final_callback_rechecks_ancestor_and_reverted_barrier_waits_for_atomic_successor() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let parent = f.path(&["P1"]).await;
        let child = f.path(&["P1", "alias.bin"]).await;
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir_all(disk.join("P1")).unwrap();
        std::fs::write(disk.join("P1/alias.bin"), OLD).unwrap();
        f.mutate(&[ItemMutation::Unlink {
            edge_id: f.edges["p1"].clone(),
        }])
        .await;
        let parent_plan = f
            .plan(PublicationChange::Remove {
                expected: parent.stamp(),
            })
            .await;
        let parent_stage = f.catalog.prepare_staged(&parent_plan).await.unwrap();
        let child_plan = f
            .plan(PublicationChange::Remove {
                expected: child.stamp(),
            })
            .await;
        let child_stage = f.catalog.prepare_staged(&child_plan).await.unwrap();
        std::fs::rename(
            disk.join("P1/alias.bin"),
            disk.join("P1").join(&child_stage.temporary.name),
        )
        .unwrap();
        let moved = callback(
            &f,
            &child_plan,
            &rename_operand(&child, child.parent, &child_stage.temporary.name, None),
        )
        .await;
        f.mutate(&[ItemMutation::RestoreEdge {
            edge_id: f.edges["p1"].clone(),
        }])
        .await;
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &child_plan.mount_id,
                    &child_plan.operation_id,
                    &remove_operand(&moved.staging.temporary)
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(
            f.catalog
                .publication(&child_plan.mount_id, &child_plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        std::fs::rename(
            disk.join("P1").join(&child_stage.temporary.name),
            disk.join("P1/alias.bin"),
        )
        .unwrap();
        let reverse = PublicationCallback::RevertRename {
            file_id: child.file_id,
            native_incarnation: child.native_incarnation,
            source_parent: child.parent,
            source_name: child_stage.temporary.name,
            destination_parent: child.parent,
            destination_name: child.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        callback(&f, &child_plan, &reverse).await;
        // Parent never materialized because the proof disappeared. Restore the
        // proof, perform its real first step and then its real reverse step.
        f.mutate(&[ItemMutation::Unlink {
            edge_id: f.edges["p1"].clone(),
        }])
        .await;
        std::fs::rename(disk.join("P1"), disk.join(&parent_stage.temporary.name)).unwrap();
        callback(
            &f,
            &parent_plan,
            &rename_operand(&parent, parent.parent, &parent_stage.temporary.name, None),
        )
        .await;
        std::fs::rename(disk.join(&parent_stage.temporary.name), disk.join("P1")).unwrap();
        let reverse = PublicationCallback::RevertRename {
            file_id: parent.file_id,
            native_incarnation: parent.native_incarnation,
            source_parent: parent.parent,
            source_name: parent_stage.temporary.name,
            destination_parent: parent.parent,
            destination_name: parent.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        let restored = callback(&f, &parent_plan, &reverse).await.entry.unwrap();
        f.mutate(&[
            ItemMutation::RestoreEdge {
                edge_id: f.edges["p1"].clone(),
            },
            link(
                "later",
                reference(&f.items["p1"]),
                reference(&f.items["new"]),
                "later.bin",
            ),
        ])
        .await;
        let f = reopen(f).await;
        assert!(matches!(
            f.catalog
                .lookup(&parent_plan.mount_id, parent.occurrence_id, "later.bin")
                .await,
            Err(CatalogError::NotFound)
        ));
        let successor = put_plan(
            &f,
            restored.parent,
            restored.entry_id.as_deref().unwrap(),
            Some(restored.stamp()),
            None,
        )
        .await;
        f.catalog.supersede(&parent_plan, &successor).await.unwrap();
        assert_eq!(
            f.catalog
                .staging(&successor.mount_id, &successor.operation_id)
                .await
                .unwrap()
                .unwrap()
                .phase,
            PublicationStagePhase::Reserved
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&parent_plan.mount_id, &parent_plan.operation_id, &reverse)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(
            f.catalog
                .lookup(&parent_plan.mount_id, parent.occurrence_id, "later.bin")
                .await
                .is_ok()
        );
        assert!(
            f.catalog
                .publication(&parent_plan.mount_id, &parent_plan.operation_id)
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
async fn late_real_sql_failure_rolls_back_stage_binding_receipt_and_preserves_close_cause() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let plan = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let temp = f.dir.path().join(&stage.temporary.name);
        std::fs::File::create(&temp).unwrap();
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        let saved = entities::intent::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();
        f.store
            .connection()
            .execute(Table::drop().table(entities::intent::Entity))
            .await
            .unwrap();
        let mut table = Schema::new(sea_orm::DbBackend::Sqlite)
            .create_table_from_entity(entities::intent::Entity);
        table.check(Expr::col(entities::intent::Column::Receipt).is_null());
        f.store.connection().execute(&table).await.unwrap();
        for row in saved {
            entities::intent::Entity::insert(row.into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        let active = ActiveEntries::new(1).unwrap();
        let lease = active.retain(materialized.entry.clone().unwrap()).unwrap();
        let terminal = rename_operand(
            &materialized.staging.temporary,
            OccurrenceId::ROOT,
            "save.tmp",
            None,
        );
        // A local disk syscall precedes the injected callback SQL failure. The
        // discrepancy requires reconciliation; it cannot manufacture a receipt.
        std::fs::rename(&temp, f.dir.path().join("save.tmp")).unwrap();
        let failure = f
            .catalog
            .publication_callback(&plan.mount_id, &plan.operation_id, &terminal)
            .await
            .unwrap_err();
        assert!(matches!(failure, CatalogError::Database(_)));
        assert!(std::error::Error::source(&failure).is_some());
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            materialized.staging
        );
        assert_eq!(
            f.catalog
                .get(&plan.mount_id, stage.temporary.occurrence_id)
                .await
                .unwrap(),
            materialized.entry.unwrap()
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
        assert!(
            f.catalog
                .occurrence(&plan.mount_id, OccurrenceId::ROOT, &f.edges["temporary"])
                .await
                .unwrap()
                .is_none()
        );
        let cause = failure.to_string();
        assert!(lease.finish(Err(failure)).is_err());
        assert_eq!(active.close().await.unwrap_err().to_string(), cause);
        assert_eq!(active.close().await.unwrap_err().to_string(), cause);
        assert_eq!(active.stats().leases, 0);
        assert_eq!(f.cursor().await, plan.cursor);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn schema_three_rejects_two_and_its_required_overlay_indexes_without_repair() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        entities::metadata::Entity::update_many()
            .col_expr(entities::metadata::Column::SchemaVersion, Expr::val(2))
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(f.store.connection())
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert_eq!(
            entities::metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap()
                .unwrap()
                .schema_version,
            2
        );
        entities::metadata::Entity::update_many()
            .col_expr(
                entities::metadata::Column::SchemaVersion,
                Expr::val(crate::schema::VERSION),
            )
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(f.store.connection())
            .await
            .unwrap();
        for name in [
            "weft_mount_observed",
            "weft_mount_stage_old",
            "weft_mount_occurrence",
        ] {
            f.store
                .connection()
                .execute(sea_orm::sea_query::Index::drop().name(name))
                .await
                .unwrap();
            assert!(matches!(
                CatalogStore::open(&f.store).await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                CatalogStore::initialize(&f.store).await,
                Err(CatalogError::Schema)
            ));
        }
        f.close().await;
    })
    .await
    .unwrap();
}
