use super::*;
use sea_orm::{ColumnTrait, IntoActiveModel, QueryFilter};

mod abandon;
mod move_identity;
mod namespace;
mod obsolete;
mod recovery;
mod reproject;

async fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        dir,
        url,
        store,
        catalog,
        cas,
        config,
        items,
        edges,
        old,
        new,
    } = f;
    drop(catalog);
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let catalog = CatalogStore::open(&store).await.unwrap();
    Fixture {
        dir,
        url,
        store,
        catalog,
        cas,
        config,
        items,
        edges,
        old,
        new,
    }
}

fn create_operand(entry: &Entry) -> PublicationCallback {
    PublicationCallback::Create {
        parent: entry.parent,
        name: entry.name.clone(),
        kind: entry.kind,
        link_target: entry.link_target.clone(),
    }
}

fn rename_operand(
    from: &Entry,
    parent: OccurrenceId,
    name: &str,
    over: Option<FileId>,
) -> PublicationCallback {
    PublicationCallback::Rename {
        file_id: from.file_id,
        native_incarnation: from.native_incarnation,
        source_parent: from.parent,
        source_name: from.name.clone(),
        destination_parent: parent,
        destination_name: name.into(),
        over_file_id: over,
        over_native_incarnation: over.map(|id| id.0),
    }
}

fn remove_operand(entry: &Entry) -> PublicationCallback {
    PublicationCallback::Remove {
        file_id: entry.file_id,
        native_incarnation: entry.native_incarnation,
        parent: entry.parent,
        name: entry.name.clone(),
    }
}

async fn put_plan(
    f: &Fixture,
    parent: OccurrenceId,
    edge: &str,
    expected: Option<EntryStamp>,
    replace: Option<EntryStamp>,
) -> PublicationIntent {
    let desired = f
        .catalog
        .desired(&f.config.mount_id, parent, edge)
        .await
        .unwrap()
        .unwrap();
    f.plan(PublicationChange::Put {
        expected,
        desired,
        replace,
    })
    .await
}

async fn callback(
    f: &Fixture,
    plan: &PublicationIntent,
    value: &PublicationCallback,
) -> PublicationCallbackResult {
    f.catalog
        .publication_callback(&plan.mount_id, &plan.operation_id, value)
        .await
        .unwrap()
}

#[tokio::test]
async fn reserved_identity_is_hidden_until_real_create_and_terminal_replay_is_exact() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = f.config.mount_id.clone();
        let plan = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        let before = f.catalog.cursor(&mount).await.unwrap();
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        assert_eq!(stage.phase, PublicationStagePhase::Reserved);
        assert!(!stage.temporary.present);
        assert!(stage.source.is_none());
        assert_eq!(f.catalog.prepare_staged(&plan).await.unwrap(), stage);
        assert_eq!(f.catalog.pending(&mount, "", 128).await.unwrap().len(), 1);
        assert!(matches!(
            f.catalog.get(&mount, stage.temporary.occurrence_id).await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog.file(&mount, stage.temporary.file_id).await,
            Err(CatalogError::NotFound)
        ));
        assert!(
            f.catalog
                .occurrence(&mount, OccurrenceId::ROOT, &f.edges["temporary"])
                .await
                .unwrap()
                .is_none()
        );
        for name in [&stage.temporary.name, "save.tmp"] {
            assert!(
                f.catalog
                    .applied_lookup(&mount, OccurrenceId::ROOT, name)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(matches!(
                f.catalog.lookup(&mount, OccurrenceId::ROOT, name).await,
                Err(CatalogError::NotFound)
            ));
        }
        assert!(
            !f.catalog
                .page(&mount, OccurrenceId::ROOT, "", 128)
                .await
                .unwrap()
                .entries
                .iter()
                .any(|e| e.occurrence_id == stage.temporary.occurrence_id)
        );
        assert!(matches!(
            f.catalog.apply(&mount, &plan.operation_id).await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .advance_cursor(&mount, &before, &plan.cursor)
                .await,
            Err(CatalogError::Conflict)
        ));
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .staging(&mount, &plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            stage
        );
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir(&disk).unwrap();
        let temporary = disk.join(&stage.temporary.name);
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .unwrap()
            .sync_all()
            .unwrap();
        let first = create_operand(&stage.temporary);
        let materialized = callback(&f, &plan, &first).await;
        assert_eq!(
            materialized.staging.phase,
            PublicationStagePhase::Materialized
        );
        assert!(materialized.receipt.is_none());
        assert_eq!(
            materialized.entry.as_ref(),
            Some(&materialized.staging.temporary)
        );
        assert_eq!(
            f.catalog
                .lookup(&mount, OccurrenceId::ROOT, &stage.temporary.name)
                .await
                .unwrap(),
            materialized.entry.clone().unwrap()
        );
        assert!(matches!(
            f.catalog
                .lookup(&mount, OccurrenceId::ROOT, "save.tmp")
                .await,
            Err(CatalogError::NotFound)
        ));
        assert_eq!(callback(&f, &plan, &first).await, materialized);
        let terminal = rename_operand(
            &materialized.staging.temporary,
            OccurrenceId::ROOT,
            "save.tmp",
            None,
        );
        std::fs::rename(&temporary, disk.join("save.tmp")).unwrap();
        let applied = callback(&f, &plan, &terminal).await;
        assert_eq!(applied.staging.phase, PublicationStagePhase::Applied);
        assert!(!applied.staging.temporary.present);
        assert_eq!(applied.entry.as_ref().unwrap().name, "save.tmp");
        assert_eq!(
            applied.entry.as_ref().unwrap().occurrence_id,
            stage.temporary.occurrence_id
        );
        assert_eq!(callback(&f, &plan, &terminal).await, applied);
        assert!(matches!(
            f.catalog
                .publication_callback(&mount, &plan.operation_id, &first)
                .await,
            Err(CatalogError::Conflict)
        ));
        let wrong = rename_operand(
            &materialized.staging.temporary,
            OccurrenceId::ROOT,
            "wrong",
            None,
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&mount, &plan.operation_id, &wrong)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .publication_callback(&id(), &plan.operation_id, &terminal)
                .await,
            Err(CatalogError::NotFound)
        ));
        assert_eq!(f.cursor().await, plan.cursor);
        f.catalog
            .advance_cursor(&mount, &before, &plan.cursor)
            .await
            .unwrap();
        let f = reopen(f).await;
        assert_eq!(callback(&f, &plan, &terminal).await, applied);
        assert!(
            f.catalog
                .applied_lookup(&mount, OccurrenceId::ROOT, &stage.temporary.name)
                .await
                .unwrap()
                .is_none()
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn writeback_content_revision_survives_real_reverse_rename_and_atomic_successor_reservation()
{
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["P1", "alias.bin"]).await;
        let other = f.path(&["P2", "Shared", "media.bin"]).await;
        let mut old_reader = f.cas.open_reader(&f.old.hash).unwrap();
        let active = ActiveEntries::new(2).unwrap();
        let old_fd = active.retain(source.clone()).unwrap().open_file().unwrap();
        f.mutate(&[ItemMutation::SetEdgeName {
            edge_id: source.entry_id.clone().unwrap(),
            name: "published.bin".into(),
        }])
        .await;
        let plan = put_plan(
            &f,
            source.parent,
            source.entry_id.as_deref().unwrap(),
            Some(source.stamp()),
            None,
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir(&disk).unwrap();
        std::fs::write(disk.join(&source.name), OLD).unwrap();
        std::fs::rename(disk.join(&source.name), disk.join(&stage.temporary.name)).unwrap();
        let first = rename_operand(&source, source.parent, &stage.temporary.name, None);
        let materialized = callback(&f, &plan, &first).await;
        let mut premature = plan.clone();
        premature.operation_id = id();
        assert!(matches!(
            f.catalog.supersede(&plan, &premature).await,
            Err(CatalogError::Conflict)
        ));
        let request = f.commit();
        let tx = f.catalog.begin().await.unwrap();
        let file_receipt = f
            .catalog
            .commit_file_in_transaction(&tx, &request)
            .await
            .unwrap();
        f.set_file(&tx, &request).await;
        tx.commit().await.unwrap();
        assert_eq!(
            f.catalog.file_receipt(&request).await.unwrap(),
            Some(file_receipt)
        );
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, other.occurrence_id)
                .await
                .unwrap()
                .file,
            Some(f.new.clone())
        );
        let forward = rename_operand(
            &materialized.staging.temporary,
            source.parent,
            "published.bin",
            None,
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &forward)
                .await,
            Err(CatalogError::ObsoleteRejected {
                reason: CallbackObsoleteReason::SameIncarnationContentChanged
            })
        ));
        let reverse = PublicationCallback::RevertRename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: stage.temporary.name.clone(),
            destination_parent: source.parent,
            destination_name: source.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        std::fs::rename(disk.join(&stage.temporary.name), disk.join(&source.name)).unwrap();
        let reverted = callback(&f, &plan, &reverse).await;
        let restored = reverted.entry.clone().unwrap();
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.receipt.is_none());
        assert_eq!(restored.name, source.name);
        assert_eq!(restored.file_id, source.file_id);
        assert_eq!(restored.file, Some(f.new.clone()));
        assert_eq!(callback(&f, &plan, &reverse).await, reverted);
        assert_eq!(old_fd.file(), &f.old);
        assert_eq!(&old_reader.read_at(0, f.old.size).unwrap()[..], OLD);
        let f = reopen(f).await;
        let successor = put_plan(
            &f,
            restored.parent,
            restored.entry_id.as_deref().unwrap(),
            Some(restored.stamp()),
            None,
        )
        .await;
        f.catalog.supersede(&plan, &successor).await.unwrap();
        let next = f
            .catalog
            .staging(&plan.mount_id, &successor.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.phase, PublicationStagePhase::Reserved);
        assert!(matches!(
            f.catalog
                .lookup(&plan.mount_id, restored.parent, "published.bin")
                .await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &reverse)
                .await,
            Err(CatalogError::Conflict)
        ));
        std::fs::rename(disk.join(&restored.name), disk.join(&next.temporary.name)).unwrap();
        let next_first = rename_operand(&restored, restored.parent, &next.temporary.name, None);
        let next = callback(&f, &successor, &next_first).await;
        std::fs::rename(
            disk.join(&next.staging.temporary.name),
            disk.join("published.bin"),
        )
        .unwrap();
        let receipt = callback(
            &f,
            &successor,
            &rename_operand(
                &next.staging.temporary,
                restored.parent,
                "published.bin",
                None,
            ),
        )
        .await
        .receipt
        .unwrap();
        let old = f
            .catalog
            .publication(&plan.mount_id, &plan.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert!(old.receipt.is_none());
        assert_eq!(
            old.superseded.unwrap().settled_by,
            Some(PublicationSettlement::Applied(receipt))
        );
        drop(old_reader);
        old_fd.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_inode_alias_merge_requires_actual_unlink_of_the_temporary_link() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let source = f.path(&["P1", "alias.bin"]).await;
        let target = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(source.file_id, target.file_id);
        let mut old_fd = f.cas.open_reader(&f.old.hash).unwrap();
        f.mutate(&[
            ItemMutation::Unlink {
                edge_id: target.entry_id.clone().unwrap(),
            },
            ItemMutation::MoveEdge {
                edge_id: source.entry_id.clone().unwrap(),
                parent: reference(&f.items["shared"]),
                order: ItemOrderTarget::End,
            },
            ItemMutation::SetEdgeName {
                edge_id: source.entry_id.clone().unwrap(),
                name: target.name.clone(),
            },
        ])
        .await;
        let plan = put_plan(
            &f,
            target.parent,
            source.entry_id.as_deref().unwrap(),
            Some(source.stamp()),
            Some(target.stamp()),
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let disk = f.dir.path().join("aliases");
        std::fs::create_dir(&disk).unwrap();
        std::fs::write(disk.join("source"), OLD).unwrap();
        std::fs::hard_link(disk.join("source"), disk.join("destination")).unwrap();
        std::fs::rename(disk.join("source"), disk.join(&stage.temporary.name)).unwrap();
        let materialized = callback(
            &f,
            &plan,
            &rename_operand(&source, source.parent, &stage.temporary.name, None),
        )
        .await;
        let wrong = rename_operand(
            &materialized.staging.temporary,
            target.parent,
            &target.name,
            Some(target.file_id),
        );
        assert!(matches!(
            f.catalog
                .publication_callback(&plan.mount_id, &plan.operation_id, &wrong)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(
            f.catalog
                .publication(&plan.mount_id, &plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        std::fs::remove_file(disk.join(&stage.temporary.name)).unwrap();
        let terminal = remove_operand(&materialized.staging.temporary);
        let applied = callback(&f, &plan, &terminal).await;
        let final_entry = applied.entry.as_ref().unwrap();
        assert_eq!(final_entry.name, target.name);
        assert_eq!(final_entry.parent, target.parent);
        assert_eq!(final_entry.occurrence_id, source.occurrence_id);
        assert_eq!(final_entry.file_id, source.file_id);
        assert!(
            !f.catalog
                .get(&plan.mount_id, target.occurrence_id)
                .await
                .unwrap()
                .present
        );
        assert_eq!(std::fs::read(disk.join("destination")).unwrap(), OLD);
        assert_eq!(&old_fd.read_at(0, f.old.size).unwrap()[..], OLD);
        assert_eq!(callback(&f, &plan, &terminal).await, applied);
        assert_eq!(f.cursor().await, plan.cursor);
        drop(old_fd);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_sqlite_reservations_and_callback_replays_keep_ids_and_capacity() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(3).await;
        let edge = f
            .mutate(&[link(
                "race",
                reference(&f.items["root"]),
                reference(&f.items["old"]),
                "race.bin",
            )])
            .await
            .created_edges["race"]
            .clone();
        let first = put_plan(&f, OccurrenceId::ROOT, &f.edges["temporary"], None, None).await;
        let second = put_plan(&f, OccurrenceId::ROOT, &edge, None, None).await;
        let store = Store::open(&f.url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        let (a, b) = tokio::join!(
            f.catalog.prepare_staged(&first),
            catalog.prepare_staged(&second)
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a.temporary.occurrence_id, b.temporary.occurrence_id);
        assert_eq!(
            f.catalog
                .pending(&f.config.mount_id, "", 128)
                .await
                .unwrap()
                .len(),
            2
        );
        let third = put_plan(&f, OccurrenceId::ROOT, &f.edges["p1"], None, None).await;
        assert!(matches!(
            f.catalog.prepare_staged(&third).await,
            Err(CatalogError::Capacity)
        ));
        assert!(
            f.catalog
                .publication(&third.mount_id, &third.operation_id)
                .await
                .unwrap()
                .is_none()
        );
        let path = f.dir.path().join(&a.temporary.name);
        std::fs::File::create(&path).unwrap();
        let operand = create_operand(&a.temporary);
        let (one, two) = tokio::join!(
            f.catalog
                .publication_callback(&first.mount_id, &first.operation_id, &operand),
            catalog.publication_callback(&first.mount_id, &first.operation_id, &operand),
        );
        let materialized = one.unwrap();
        assert_eq!(two.unwrap(), materialized);
        std::fs::remove_file(&path).unwrap();
        let reverse = PublicationCallback::RevertRemove {
            file_id: a.temporary.file_id,
            native_incarnation: a.temporary.native_incarnation,
            parent: a.temporary.parent,
            name: a.temporary.name.clone(),
        };
        let reverted = callback(&f, &first, &reverse).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert!(reverted.entry.is_none() && reverted.receipt.is_none());
        assert!(matches!(
            f.catalog.prepare_staged(&third).await,
            Err(CatalogError::Capacity)
        ));
        let row = entities::mount::Entity::find_by_id(f.config.mount_id.clone())
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.realized_entries, 3);
        assert_eq!(row.next_occurrence_id, 5);
        assert_eq!(
            entities::stage::Entity::find()
                .count(f.store.connection())
                .await
                .unwrap(),
            2
        );
        drop(catalog);
        store.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}
