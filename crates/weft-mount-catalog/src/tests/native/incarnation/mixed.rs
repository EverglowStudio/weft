use super::*;

#[tokio::test]
async fn persisted_unstaged_mixed_intent_charges_its_second_slot_atomically() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let source = f.path(&["P1", "alias.bin"]).await;
        remote(&f, &f.new).await;
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: source.entry_id.clone().unwrap(),
            name: "renamed.bin".into(),
        }])
        .await;
        let p = plan(&f, &source, source.parent).await;
        f.catalog.prepare(&p).await.unwrap();
        // This is the existing schema-5 representation of a never-staged Put
        // persisted by the previous mixed-content rejection path. Only the
        // admission count differs; its immutable intent and receipt stay real.
        entities::intent::Entity::update_many()
            .col_expr(entities::intent::Column::PendingSlots, Expr::val(1))
            .filter(entities::intent::Column::MountId.eq(&p.mount_id))
            .filter(entities::intent::Column::OperationId.eq(&p.operation_id))
            .exec(f.store.connection())
            .await
            .unwrap();
        let f = reopen(f).await;
        let key = (p.mount_id.clone(), p.operation_id.clone());
        let before = entities::intent::Entity::find_by_id(key.clone())
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.pending_slots, 1);
        assert!(before.receipt.is_none());
        assert!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .is_none()
        );
        let entries = entities::entry::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();
        let incarnations = entities::incarnation::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();
        let revision = entities::metadata::Entity::find_by_id(1)
            .one(f.store.connection())
            .await
            .unwrap();
        let stages = entities::stage::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();

        // A real final INSERT failure must roll back the second admission slot
        // together with the temporary occurrence and native generation.
        f.store
            .connection()
            .execute(Table::drop().table(entities::stage::Entity))
            .await
            .unwrap();
        let mut table = Schema::new(sea_orm::DbBackend::Sqlite)
            .create_table_from_entity(entities::stage::Entity);
        table.check(Expr::col(entities::stage::Column::Phase).ne("reserved"));
        f.store.connection().execute(&table).await.unwrap();
        for row in &stages {
            entities::stage::Entity::insert(row.clone().into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        assert!(matches!(
            f.catalog.prepare_staged(&p).await,
            Err(CatalogError::Database(_))
        ));
        assert_eq!(
            entities::intent::Entity::find_by_id(key.clone())
                .one(f.store.connection())
                .await
                .unwrap(),
            Some(before.clone())
        );
        assert_eq!(
            entities::entry::Entity::find()
                .all(f.store.connection())
                .await
                .unwrap(),
            entries
        );
        assert_eq!(
            entities::incarnation::Entity::find()
                .all(f.store.connection())
                .await
                .unwrap(),
            incarnations
        );
        assert_eq!(
            entities::metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap(),
            revision
        );
        assert!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .is_none()
        );

        f.store
            .connection()
            .execute(Table::drop().table(entities::stage::Entity))
            .await
            .unwrap();
        let table = Schema::new(sea_orm::DbBackend::Sqlite)
            .create_table_from_entity(entities::stage::Entity);
        f.store.connection().execute(&table).await.unwrap();
        for row in stages {
            entities::stage::Entity::insert(row.into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        let prepared = f.catalog.prepare_staged(&p).await.unwrap();
        assert_eq!(prepared.phase, PublicationStagePhase::Reserved);
        assert!(prepared.old_temporary.is_some());
        assert!(prepared.publication.receipt.is_none());
        assert_eq!(f.catalog.prepare_staged(&p).await.unwrap(), prepared);
        let after = entities::intent::Entity::find_by_id(key)
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.pending_slots, 2);
        assert_eq!(after.payload, before.payload);
        assert!(after.receipt.is_none());
        assert_eq!(
            f.catalog
                .get(&p.mount_id, source.occurrence_id)
                .await
                .unwrap(),
            source
        );
        f.close().await;
    })
    .await
    .unwrap();
}

fn rename(from: &Entry, to: &Entry, reverse: bool) -> PublicationCallback {
    if reverse {
        PublicationCallback::RevertRename {
            file_id: from.file_id,
            native_incarnation: from.native_incarnation,
            source_parent: from.parent,
            source_name: from.name.clone(),
            destination_parent: to.parent,
            destination_name: to.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    } else {
        PublicationCallback::Rename {
            file_id: from.file_id,
            native_incarnation: from.native_incarnation,
            source_parent: from.parent,
            source_name: from.name.clone(),
            destination_parent: to.parent,
            destination_name: to.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        }
    }
}

fn remove(entry: &Entry, reverse: bool) -> PublicationCallback {
    if reverse {
        PublicationCallback::RevertRemove {
            file_id: entry.file_id,
            native_incarnation: entry.native_incarnation,
            parent: entry.parent,
            name: entry.name.clone(),
        }
    } else {
        PublicationCallback::Remove {
            file_id: entry.file_id,
            native_incarnation: entry.native_incarnation,
            parent: entry.parent,
            name: entry.name.clone(),
        }
    }
}

async fn prepare(f: &Fixture, moved: bool) -> (Entry, PublicationIntent, StagedPublication) {
    let source = f.path(&["P1", "alias.bin"]).await;
    let destination = f.path(&["P2"]).await;
    remote(f, &f.new).await;
    f.mutate(&[if moved {
        ItemMutation::MoveEdge {
            edge_id: source.entry_id.clone().unwrap(),
            parent: reference(&destination.canonical_item_id),
            order: ItemOrderTarget::End,
        }
    } else {
        ItemMutation::SetEdgeName {
            edge_id: source.entry_id.clone().unwrap(),
            name: "renamed.bin".into(),
        }
    }])
    .await;
    let p = plan(
        f,
        &source,
        if moved {
            destination.occurrence_id
        } else {
            source.parent
        },
    )
    .await;
    let stage = f.catalog.prepare_staged(&p).await.unwrap();
    assert!(matches!(
        f.catalog.apply(&p.mount_id, &p.operation_id).await,
        Err(CatalogError::Conflict)
    ));
    let row = entities::intent::Entity::find_by_id((p.mount_id.clone(), p.operation_id.clone()))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.pending_slots, 2);
    assert_eq!(stage.temporary.file_id, source.file_id);
    assert_ne!(
        stage.temporary.native_incarnation,
        source.native_incarnation
    );
    assert_ne!(stage.temporary.occurrence_id, source.occurrence_id);
    assert_eq!(
        stage.old_temporary.as_ref().unwrap().occurrence_id,
        source.occurrence_id
    );
    assert!(stage.destination.is_none());
    (source, p, stage)
}

#[tokio::test]
async fn mixed_content_name_or_parent_changes_install_new_incarnation_and_retire_after_restart() {
    tokio::time::timeout(WAIT, async {
        for moved in [false, true] {
            let f = configured(100).await;
            let alias = f.path(&["P2", "Shared", "media.bin"]).await;
            let (source, p, stage) = prepare(&f, moved).await;
            let disk = f.dir.path().join("mixed-native");
            let old_dir = disk.join("old-parent");
            let new_dir = if moved {
                disk.join("new-parent")
            } else {
                old_dir.clone()
            };
            std::fs::create_dir_all(&old_dir).unwrap();
            std::fs::create_dir_all(&new_dir).unwrap();
            let old_path = old_dir.join(&source.name);
            std::fs::write(&old_path, OLD).unwrap();
            let mut old_fd = std::fs::File::open(&old_path).unwrap();
            let temp_path = new_dir.join(&stage.temporary.name);
            std::fs::write(&temp_path, NEW).unwrap();
            let materialized = deliver(&f, &p, &first(&stage)).await;
            assert_eq!(
                materialized.staging.phase,
                PublicationStagePhase::Materialized
            );
            assert!(materialized.receipt.is_none());
            let f = reopen(f).await;
            assert_eq!(
                f.catalog.prepare_staged(&p).await.unwrap(),
                materialized.staging
            );
            let old = materialized.staging.old_temporary.as_ref().unwrap();
            let parked_path = old_dir.join(&old.name);
            std::fs::rename(&old_path, &parked_path).unwrap();
            let parked = deliver(&f, &p, &rename(&source, old, false)).await;
            assert_eq!(parked.staging.phase, PublicationStagePhase::Parked);
            assert!(parked.receipt.is_none());
            let f = reopen(f).await;
            let PublicationChange::Put { desired, .. } = &p.change else {
                unreachable!()
            };
            let mut final_entry = parked.staging.temporary.clone();
            final_entry.name = desired.name.clone();
            final_entry.parent = desired.parent;
            let final_path = new_dir.join(&desired.name);
            std::fs::rename(&temp_path, &final_path).unwrap();
            let install = rename(&parked.staging.temporary, &final_entry, false);
            let installed = deliver(&f, &p, &install).await;
            assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
            assert!(installed.receipt.is_none());
            let actual = installed.entry.clone().unwrap();
            assert_eq!(actual.occurrence_id, stage.temporary.occurrence_id);
            assert_eq!(actual.file_id, source.file_id);
            assert_eq!(
                actual.native_incarnation,
                stage.temporary.native_incarnation
            );
            assert_eq!(actual.file, Some(f.new.clone()));
            assert_eq!(actual.parent, desired.parent);
            assert_eq!(actual.name, desired.name);
            assert_eq!(
                f.catalog
                    .get(&p.mount_id, alias.occurrence_id)
                    .await
                    .unwrap(),
                alias
            );
            assert_eq!(native(&f, &source).await.entry.file, Some(f.old.clone()));
            assert_eq!(deliver(&f, &p, &install).await, installed);
            let f = reopen(f).await;
            let old = installed.staging.old_temporary.as_ref().unwrap();
            assert!(matches!(
                f.catalog
                    .publication_callback(&p.mount_id, &p.operation_id, &rename(old, &source, true))
                    .await,
                Err(CatalogError::Conflict)
            ));
            assert!(
                f.catalog
                    .publication(&p.mount_id, &p.operation_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .receipt
                    .is_none()
            );
            std::fs::remove_file(&parked_path).unwrap();
            let terminal = remove(old, false);
            let applied = deliver(&f, &p, &terminal).await;
            assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
            let receipt = applied.receipt.as_ref().unwrap();
            assert_eq!(receipt.occurrence_id, actual.occurrence_id);
            assert_eq!(receipt.native_incarnation, actual.native_incarnation);
            assert_eq!(applied.entry, Some(actual.clone()));
            assert_eq!(std::fs::read(&final_path).unwrap(), NEW);
            let mut old_bytes = Vec::new();
            old_fd.read_to_end(&mut old_bytes).unwrap();
            assert_eq!(old_bytes, OLD);
            assert!(!native(&f, &source).await.entry.present);
            assert_eq!(deliver(&f, &p, &terminal).await, applied);
            drop(old_fd);
            let f = reopen(f).await;
            assert_eq!(f.catalog.prepare_staged(&p).await.unwrap(), applied.staging);
            assert_eq!(
                f.catalog
                    .occurrence(&p.mount_id, desired.parent, &desired.entry_id)
                    .await
                    .unwrap(),
                Some(actual)
            );
            f.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mixed_parked_reverse_restores_namespace_and_retains_discarded_native_history() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let (source, p, stage) = prepare(&f, true).await;
        let disk = f.dir.path().join("mixed-reverse");
        std::fs::create_dir(&disk).unwrap();
        let old_path = disk.join("old");
        let parked_path = disk.join("parked");
        let new_path = disk.join("new");
        std::fs::write(&old_path, OLD).unwrap();
        std::fs::write(&new_path, NEW).unwrap();
        let mut old_fd = std::fs::File::open(&old_path).unwrap();
        let mut new_fd = std::fs::File::open(&new_path).unwrap();
        let materialized = deliver(&f, &p, &first(&stage)).await;
        std::fs::rename(&old_path, &parked_path).unwrap();
        let parked = deliver(
            &f,
            &p,
            &rename(
                &source,
                materialized.staging.old_temporary.as_ref().unwrap(),
                false,
            ),
        )
        .await;
        let f = reopen(f).await;
        std::fs::rename(&parked_path, &old_path).unwrap();
        let reversed = deliver(
            &f,
            &p,
            &rename(
                parked.staging.old_temporary.as_ref().unwrap(),
                &source,
                true,
            ),
        )
        .await;
        assert_eq!(reversed.staging.phase, PublicationStagePhase::Materialized);
        assert!(reversed.receipt.is_none());
        std::fs::remove_file(&new_path).unwrap();
        let remove = remove(&reversed.staging.temporary, true);
        let done = deliver(&f, &p, &remove).await;
        assert_eq!(done.staging.phase, PublicationStagePhase::Reverted);
        assert!(done.receipt.is_none());
        let actual = f
            .catalog
            .get(&p.mount_id, source.occurrence_id)
            .await
            .unwrap();
        assert_eq!(
            (
                actual.parent,
                actual.name,
                actual.file,
                actual.native_incarnation
            ),
            (
                source.parent,
                source.name.clone(),
                source.file.clone(),
                source.native_incarnation
            )
        );
        assert!(matches!(
            f.catalog
                .get(&p.mount_id, stage.temporary.occurrence_id)
                .await,
            Err(CatalogError::NotFound)
        ));
        let retired = native(&f, &stage.temporary).await;
        assert!(!retired.entry.present);
        assert_eq!(retired.entry.file, Some(f.new.clone()));
        let mut bytes = Vec::new();
        old_fd.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, OLD);
        bytes.clear();
        new_fd.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, NEW);
        assert_eq!(deliver(&f, &p, &remove).await, done);
        drop((old_fd, new_fd));
        let f = reopen(f).await;
        assert_eq!(f.catalog.prepare_staged(&p).await.unwrap(), done.staging);
        assert_eq!(
            f.catalog.pending(&p.mount_id, "", 128).await.unwrap().len(),
            1
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mixed_install_sql_failure_rolls_back_generation_binding_and_namespace() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let (source, p, stage) = prepare(&f, true).await;
        let created = deliver(&f, &p, &first(&stage)).await;
        let parked = deliver(
            &f,
            &p,
            &rename(
                &source,
                created.staging.old_temporary.as_ref().unwrap(),
                false,
            ),
        )
        .await;
        let old = parked.staging.old_temporary.as_ref().unwrap();
        let original = entities::object::Entity::find_by_id((
            p.mount_id.clone(),
            source.canonical_item_id.clone(),
        ))
        .one(f.store.connection())
        .await
        .unwrap();
        let bound = entities::entry::Entity::find_by_id((
            p.mount_id.clone(),
            sql::number(source.occurrence_id.0).unwrap(),
        ))
        .one(f.store.connection())
        .await
        .unwrap();
        let generations = entities::incarnation::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();
        let revision = entities::metadata::Entity::find_by_id(1)
            .one(f.store.connection())
            .await
            .unwrap();

        // The last stage UPDATE fails after generation and namespace writes.
        // Preserve the real persisted payload; do not fabricate a callback error.
        let stages = entities::stage::Entity::find()
            .all(f.store.connection())
            .await
            .unwrap();
        f.store
            .connection()
            .execute(Table::drop().table(entities::stage::Entity))
            .await
            .unwrap();
        let mut table = Schema::new(sea_orm::DbBackend::Sqlite)
            .create_table_from_entity(entities::stage::Entity);
        table.check(Expr::col(entities::stage::Column::Phase).ne("installed"));
        f.store.connection().execute(&table).await.unwrap();
        for row in stages {
            entities::stage::Entity::insert(row.into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        let PublicationChange::Put { desired, .. } = &p.change else {
            unreachable!()
        };
        let mut target = parked.staging.temporary.clone();
        target.parent = desired.parent;
        target.name = desired.name.clone();
        assert!(matches!(
            f.catalog
                .publication_callback(
                    &p.mount_id,
                    &p.operation_id,
                    &rename(&parked.staging.temporary, &target, false),
                )
                .await,
            Err(CatalogError::Database(_))
        ));
        assert_eq!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap(),
            Some(parked.staging.clone())
        );
        assert_eq!(
            f.catalog.get(&p.mount_id, old.occurrence_id).await.unwrap(),
            *old
        );
        assert_eq!(
            f.catalog
                .get(&p.mount_id, stage.temporary.occurrence_id)
                .await
                .unwrap(),
            parked.staging.temporary
        );
        assert_eq!(
            entities::object::Entity::find_by_id((
                p.mount_id.clone(),
                source.canonical_item_id.clone()
            ))
            .one(f.store.connection())
            .await
            .unwrap(),
            original
        );
        assert_eq!(
            entities::entry::Entity::find_by_id((
                p.mount_id.clone(),
                sql::number(source.occurrence_id.0).unwrap()
            ))
            .one(f.store.connection())
            .await
            .unwrap(),
            bound
        );
        assert_eq!(
            entities::incarnation::Entity::find()
                .all(f.store.connection())
                .await
                .unwrap(),
            generations
        );
        assert_eq!(
            entities::metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap(),
            revision
        );
        assert_eq!(native(&f, old).await.entry.file, Some(f.old.clone()));
        assert!(
            f.catalog
                .publication(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        let restored = deliver(&f, &p, &rename(old, &source, true)).await;
        let reverted = deliver(&f, &p, &remove(&restored.staging.temporary, true)).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.receipt.is_none());
        f.close().await;
    })
    .await
    .unwrap();
}
