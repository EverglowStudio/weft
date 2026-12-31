use super::*;
use sea_orm::{ActiveModelTrait, Set, TransactionTrait};

async fn alias(f: &Fixture) -> (PublicationIntent, StagedPublication) {
    // A real existing alias owns the canonical file before a second, still
    // source-less alias is reserved. This is the graph04/05 catalog shape.
    f.path(&["P1", "alias.bin"]).await;
    let added = f
        .mutate(&[link(
            "pending",
            reference(&f.items["root"]),
            reference(&f.items["old"]),
            "pending.bin",
        )])
        .await;
    let plan = put_plan(
        f,
        OccurrenceId::ROOT,
        &added.created_edges["pending"],
        None,
        None,
    )
    .await;
    let stage = f.catalog.prepare_staged(&plan).await.unwrap();
    assert!(stage.source.is_none());
    assert_eq!(stage.temporary.file, Some(f.old.clone()));
    (plan, stage)
}

fn terminal(stage: &StagedPublication, plan: &PublicationIntent) -> PublicationCallback {
    let PublicationChange::Put { desired, .. } = &plan.change else {
        unreachable!()
    };
    rename_operand(&stage.temporary, desired.parent, &desired.name, None)
}

async fn seal(f: &Fixture, file: ItemFile) {
    let mut request = f.commit();
    request.new_file = file;
    let tx = f.catalog.begin().await.unwrap();
    f.catalog
        .commit_file_in_transaction(&tx, &request)
        .await
        .unwrap();
    f.set_file(&tx, &request).await;
    tx.commit().await.unwrap();
    assert!(f.catalog.file_receipt(&request).await.unwrap().is_some());
}

async fn remote(f: &Fixture, file: ItemFile) {
    f.mutate(&[ItemMutation::SetFile {
        item: reference(&f.items["old"]),
        file,
    }])
    .await;
}

/// Compare persisted rows as well as public DTOs: no new revision, namespace,
/// reservation, receipt, stage rewrite or budget change may precede rejection.
async fn rejected(
    f: &Fixture,
    plan: &PublicationIntent,
    operand: &PublicationCallback,
) -> CatalogError {
    let db = f.store.connection();
    let metadata = entities::metadata::Entity::find().all(db).await.unwrap();
    let mounts = entities::mount::Entity::find().all(db).await.unwrap();
    let entries = entities::entry::Entity::find().all(db).await.unwrap();
    let objects = entities::object::Entity::find().all(db).await.unwrap();
    let stages = entities::stage::Entity::find().all(db).await.unwrap();
    let intents = entities::intent::Entity::find().all(db).await.unwrap();
    let receipts = entities::receipt::Entity::find().all(db).await.unwrap();
    let error = f
        .catalog
        .publication_callback(&plan.mount_id, &plan.operation_id, operand)
        .await
        .unwrap_err();
    assert_eq!(
        entities::metadata::Entity::find().all(db).await.unwrap(),
        metadata
    );
    assert_eq!(
        entities::mount::Entity::find().all(db).await.unwrap(),
        mounts
    );
    assert_eq!(
        entities::entry::Entity::find().all(db).await.unwrap(),
        entries
    );
    assert_eq!(
        entities::object::Entity::find().all(db).await.unwrap(),
        objects
    );
    assert_eq!(
        entities::stage::Entity::find().all(db).await.unwrap(),
        stages
    );
    assert_eq!(
        entities::intent::Entity::find().all(db).await.unwrap(),
        intents
    );
    assert_eq!(
        entities::receipt::Entity::find().all(db).await.unwrap(),
        receipts
    );
    let pending = f
        .catalog
        .publication(&plan.mount_id, &plan.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.intent, *plan);
    assert!(pending.receipt.is_none());
    assert!(pending.superseded.is_none());
    assert!(pending.abandonment.is_none());
    let cursor = f.catalog.cursor(&plan.mount_id).await.unwrap();
    assert!(matches!(
        f.catalog
            .advance_cursor(&plan.mount_id, &cursor, &plan.cursor)
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(f.catalog.cursor(&plan.mount_id).await.unwrap(), cursor);
    error
}

fn reason(error: CatalogError, expected: CallbackObsoleteReason) {
    assert!(matches!(error, CatalogError::ObsoleteRejected { reason } if reason == expected));
}

#[tokio::test]
async fn reserved_create_rejects_full_desired_file_change_without_materializing_and_reopens() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, stage) = alias(&f).await;
        // Hash and size equality must not hide a changed media type.
        let mut changed = f.old.clone();
        changed.media_type = "application/changed".into();
        remote(&f, changed).await;
        let operand = create_operand(&stage.temporary);
        for _ in 0..2 {
            reason(
                rejected(&f, &plan, &operand).await,
                CallbackObsoleteReason::DesiredFileChanged,
            );
        }
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap(),
            Some(stage.clone())
        );
        assert!(!f.dir.path().join(&stage.temporary.name).exists());
        let f = reopen(f).await;
        reason(
            rejected(&f, &plan, &operand).await,
            CallbackObsoleteReason::DesiredFileChanged,
        );
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap(),
            Some(stage)
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn materialized_alias_rejects_same_incarnation_seal_then_real_reverse_preserves_bytes() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, reserved) = alias(&f).await;
        let disk = f.dir.path().join(&reserved.temporary.name);
        std::fs::write(&disk, OLD).unwrap();
        let first = create_operand(&reserved.temporary);
        let materialized = callback(&f, &plan, &first).await;
        std::fs::write(&disk, NEW).unwrap();
        std::fs::File::open(&disk).unwrap().sync_all().unwrap();
        seal(&f, f.new.clone()).await;
        let current = f
            .catalog
            .get(&plan.mount_id, reserved.temporary.occurrence_id)
            .await
            .unwrap();
        assert_eq!(
            current.native_incarnation,
            reserved.temporary.native_incarnation
        );
        assert_eq!(current.file, Some(f.new.clone()));
        let operand = terminal(&materialized.staging, &plan);
        reason(
            rejected(&f, &plan, &operand).await,
            CallbackObsoleteReason::SameIncarnationContentChanged,
        );
        assert_eq!(std::fs::read(&disk).unwrap(), NEW);
        assert!(!f.dir.path().join("pending.bin").exists());
        // A duplicate first callback remains the original exact replay, not a
        // new stale disposition. It cannot rewrite its recorded DTO or phase.
        assert_eq!(callback(&f, &plan, &first).await, materialized);
        let f = reopen(f).await;
        reason(
            rejected(&f, &plan, &operand).await,
            CallbackObsoleteReason::SameIncarnationContentChanged,
        );
        std::fs::remove_file(&disk).unwrap();
        let reverse = PublicationCallback::RevertRemove {
            file_id: current.file_id,
            native_incarnation: current.native_incarnation,
            parent: current.parent,
            name: current.name.clone(),
        };
        let reverted = callback(&f, &plan, &reverse).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.entry.is_none());
        assert!(reverted.receipt.is_none());
        assert_eq!(callback(&f, &plan, &reverse).await, reverted);
        let hidden = f
            .catalog
            .get(&plan.mount_id, current.occurrence_id)
            .await
            .unwrap();
        assert!(!hidden.present);
        assert_eq!(hidden.file, Some(f.new.clone()));
        for late in [&first, &operand] {
            assert!(matches!(
                rejected(&f, &plan, late).await,
                CatalogError::Conflict
            ));
        }
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reserved_source_rename_rejects_same_file_new_content_revision() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["P1", "alias.bin"]).await;
        let plan = put_plan(
            &f,
            source.parent,
            source.entry_id.as_deref().unwrap(),
            Some(source.stamp()),
            None,
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        // A real same-byte seal still advances the durable content revision.
        seal(&f, f.old.clone()).await;
        let operand = rename_operand(&source, stage.temporary.parent, &stage.temporary.name, None);
        reason(
            rejected(&f, &plan, &operand).await,
            CallbackObsoleteReason::SameIncarnationContentChanged,
        );
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap(),
            Some(stage)
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn obsolete_content_never_masks_exact_operands_namespace_incarnation_or_revision_conflicts() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, reserved) = alias(&f).await;
        let materialized = callback(&f, &plan, &create_operand(&reserved.temporary)).await;
        seal(&f, f.new.clone()).await;
        let correct = terminal(&materialized.staging, &plan);
        let PublicationCallback::Rename {
            file_id,
            native_incarnation,
            source_parent,
            source_name,
            destination_parent,
            destination_name,
            over_file_id,
            over_native_incarnation,
        } = correct.clone()
        else {
            unreachable!()
        };
        let mut wrong = correct.clone();
        if let PublicationCallback::Rename {
            native_incarnation, ..
        } = &mut wrong
        {
            *native_incarnation += 1;
        }
        assert!(matches!(
            rejected(&f, &plan, &wrong).await,
            CatalogError::Conflict
        ));
        wrong = PublicationCallback::Rename {
            file_id,
            native_incarnation,
            source_parent,
            source_name,
            destination_parent,
            destination_name,
            over_file_id: Some(file_id),
            over_native_incarnation,
        };
        assert!(over_file_id.is_none());
        assert!(matches!(
            rejected(&f, &plan, &wrong).await,
            CatalogError::Conflict
        ));

        let db = f.store.connection();
        let original = sql::entry(db, &plan.mount_id, reserved.temporary.occurrence_id)
            .await
            .unwrap();
        for fault in 0..9 {
            let mut changed = original.clone();
            match fault {
                0 => {
                    changed.name = "wrong-namespace".into();
                    changed.live_name = Some(changed.name.clone());
                }
                1 => changed.entry_id = Some(id()),
                2 => changed.native_incarnation += 1,
                3 => changed.file_id += 1000,
                4 => changed.revision += 1,
                5 => changed.canonical_item_id = f.items["new"].clone(),
                6 => changed.live_name = None,
                7 => {
                    changed.kind = "cycle".into();
                    changed.file_hash = None;
                    changed.file_size = None;
                    changed.media_type = None;
                    changed.content_revision = None;
                    changed.link_target = Some(".".into());
                }
                8 => changed.parent += 1000,
                _ => unreachable!(),
            }
            changed
                .into_active_model()
                .reset_all()
                .update(db)
                .await
                .unwrap();
            assert!(matches!(
                rejected(&f, &plan, &correct).await,
                CatalogError::Conflict
            ));
            original
                .clone()
                .into_active_model()
                .reset_all()
                .update(db)
                .await
                .unwrap();
        }
        reason(
            rejected(&f, &plan, &correct).await,
            CallbackObsoleteReason::SameIncarnationContentChanged,
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn obsolete_rejection_precedes_writes_but_a_real_terminal_sql_failure_stays_fatal() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, stage) = alias(&f).await;
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        let operand = terminal(&materialized.staging, &plan);
        // A real final receipt UPDATE will violate this CHECK, after namespace
        // writes. The obsolete path must reach none of those writes.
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
        remote(&f, f.new.clone()).await;
        reason(
            rejected(&f, &plan, &operand).await,
            CallbackObsoleteReason::DesiredFileChanged,
        );
        remote(&f, f.old.clone()).await;
        let error = rejected(&f, &plan, &operand).await;
        assert!(matches!(error, CatalogError::Database(_)));
        assert!(std::error::Error::source(&error).is_some());
        let active = ActiveEntries::new(1).unwrap();
        let lease = active.retain(materialized.entry.unwrap()).unwrap();
        let first = error.to_string();
        lease.finish(Err(error)).unwrap_err();
        assert_eq!(active.close().await.unwrap_err().to_string(), first);
        assert_eq!(active.close().await.unwrap_err().to_string(), first);
        assert_eq!(active.stats().leases, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn real_rollback_failure_wraps_original_obsolete_cause_and_is_never_top_level_rejection() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, stage) = alias(&f).await;
        remote(&f, f.new.clone()).await;
        let primary = rejected(&f, &plan, &create_operand(&stage.temporary)).await;
        reason(primary.clone(), CallbackObsoleteReason::DesiredFileChanged);
        let primary_text = primary.to_string();
        // SQLx treats a rollback after the transaction ended as success.
        // Remove only its nested savepoint so SQLite rejects the rollback.
        let outer = f.catalog.begin().await.unwrap();
        outer
            .execute_unprepared("SAVEPOINT before_nested")
            .await
            .unwrap();
        let tx = outer.begin().await.unwrap();
        tx.execute_unprepared("ROLLBACK TO before_nested")
            .await
            .unwrap();
        let error = sql::finish::<()>(tx, Err(primary)).await.unwrap_err();
        outer.execute_unprepared("ROLLBACK").await.unwrap();
        outer.rollback().await.unwrap();
        match &error {
            CatalogError::Rollback { primary, rollback } => {
                assert!(matches!(
                    **primary,
                    CatalogError::ObsoleteRejected {
                        reason: CallbackObsoleteReason::DesiredFileChanged
                    }
                ));
                assert_eq!(primary.to_string(), primary_text);
                assert!(!rollback.to_string().is_empty());
            }
            other => panic!("rollback failure lost its primary: {other:?}"),
        }
        assert!(!matches!(error, CatalogError::ObsoleteRejected { .. }));
        let active = ActiveEntries::new(1).unwrap();
        let lease = active.retain(stage.temporary.clone()).unwrap();
        let first = error.to_string();
        lease.finish(Err(error)).unwrap_err();
        assert_eq!(active.close().await.unwrap_err().to_string(), first);
        assert_eq!(active.close().await.unwrap_err().to_string(), first);
        assert_eq!(active.stats().leases, 0);
        // Close the fault-injected pool before checking the durable file again.
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .staging(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap(),
            Some(stage)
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
async fn obsolete_desired_file_never_masks_moved_renamed_epoch_or_occupied_destination() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let (plan, stage) = alias(&f).await;
        remote(&f, f.new.clone()).await;
        let operand = create_operand(&stage.temporary);
        // An already-applied, unexpected occupant is a fatal destination
        // conflict even though the graph content is also obsolete.
        let db = f.store.connection();
        let occupant = f.path(&["save.tmp"]).await;
        let row = sql::entry(db, &plan.mount_id, occupant.occurrence_id)
            .await
            .unwrap();
        let mut changed = row.clone();
        changed.name = "pending.bin".into();
        changed.live_name = Some(changed.name.clone());
        changed
            .into_active_model()
            .reset_all()
            .update(db)
            .await
            .unwrap();
        assert!(matches!(
            rejected(&f, &plan, &operand).await,
            CatalogError::Conflict
        ));
        row.into_active_model()
            .reset_all()
            .update(db)
            .await
            .unwrap();
        let mount = sql::mount(db, &plan.mount_id).await.unwrap();
        let mut changed = mount.clone().into_active_model();
        changed.epoch = Set(id());
        changed.update(db).await.unwrap();
        assert!(matches!(
            rejected(&f, &plan, &operand).await,
            CatalogError::Conflict
        ));
        mount
            .into_active_model()
            .reset_all()
            .update(db)
            .await
            .unwrap();
        let PublicationChange::Put { desired, .. } = &plan.change else {
            unreachable!()
        };
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: desired.entry_id.clone(),
            name: "changed.bin".into(),
        }])
        .await;
        assert!(matches!(
            rejected(&f, &plan, &operand).await,
            CatalogError::Conflict
        ));
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: desired.entry_id.clone(),
            name: desired.name.clone(),
        }])
        .await;
        f.mutate(&[ItemMutation::MoveEdge {
            edge_id: desired.entry_id.clone(),
            parent: reference(&f.items["p2"]),
            order: ItemOrderTarget::End,
        }])
        .await;
        assert!(matches!(
            rejected(&f, &plan, &operand).await,
            CatalogError::Conflict
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_metadata_does_not_become_a_content_predicate_and_terminal_replay_stays_exact() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        f.catalog
            .configure_attributes(&f.config.mount_id, 501, 20)
            .await
            .unwrap();
        let (plan, stage) = alias(&f).await;
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        let request = SetAttributes {
            operation_id: id(),
            mount_id: plan.mount_id.clone(),
            occurrence_id: stage.temporary.occurrence_id,
            native_incarnation: stage.temporary.native_incarnation,
            update: AttributeUpdate {
                mode: Some(0o600),
                flags: Some(1),
                ..Default::default()
            },
        };
        let attrs = f.catalog.set_attributes(&request).await.unwrap();
        assert_eq!(attrs.entry, materialized.entry.clone().unwrap());
        let operand = terminal(&materialized.staging, &plan);
        let applied = callback(&f, &plan, &operand).await;
        assert!(applied.receipt.is_some());
        let live = f
            .catalog
            .attributes_native(
                &plan.mount_id,
                stage.temporary.occurrence_id,
                stage.temporary.native_incarnation,
            )
            .await
            .unwrap();
        assert_eq!(live.attributes.mode, 0o600);
        assert_eq!(live.attributes.flags, 1);
        remote(&f, f.new.clone()).await;
        assert_eq!(callback(&f, &plan, &operand).await, applied);
        let mut wrong = operand.clone();
        if let PublicationCallback::Rename {
            destination_name, ..
        } = &mut wrong
        {
            *destination_name = "wrong".into();
        }
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &wrong)
                .await,
            Err(CatalogError::Conflict)
        ));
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
        f.close().await;
    })
    .await
    .unwrap();
}
