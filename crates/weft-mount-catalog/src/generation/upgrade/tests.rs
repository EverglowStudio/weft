//! Included by `tests::generation` to share its SQLite mount and switch fixtures.
use super::{Fixture, id, input, install};
use crate::{
    CatalogError, CatalogStore, Entry, EntryKind, GenerationPublicationPhase, GenerationStep,
    GenerationSwitch, OccurrenceId, PublicationCallback, PublicationChange, PublicationStagePhase,
    entities::{attributes, entry, generation_publication, intent, metadata, stage},
    sql,
    staging::State,
};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, Set,
};

fn target(id: &str) -> String {
    format!(".weft-publish-generation-{id}")
}

async fn inode(
    db: &impl ConnectionTrait,
    mount: &str,
    occurrence: OccurrenceId,
) -> (entry::Model, Option<attributes::Model>) {
    let row = sql::entry(db, mount, occurrence).await.unwrap();
    let attrs = attributes::Entity::find_by_id((mount.to_owned(), row.file_id))
        .one(db)
        .await
        .unwrap();
    (row, attrs)
}

async fn store_v8_inode(
    tx: &DatabaseTransaction,
    current: &(entry::Model, Option<attributes::Model>),
) {
    let (row, attrs) = current;
    assert_eq!(row.kind, "generation_directory");
    assert_eq!(row.generation_id.as_ref(), Some(&row.canonical_item_id));
    assert_eq!(row.link_target, None);
    let mut old = row.clone().into_active_model();
    old.kind = Set("generation_link".into());
    old.link_target = Set(Some(target(&row.canonical_item_id)));
    old.generation_id = Set(None);
    old.update(tx).await.unwrap();
    if let Some(attrs) = attrs {
        assert_eq!(attrs.mode, 0o755);
        let mut old = attrs.clone().into_active_model();
        old.mode = Set(0o777);
        old.update(tx).await.unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Journal {
    group: generation_publication::Model,
    stage: stage::Model,
    intent: intent::Model,
}

async fn journal(db: &impl ConnectionTrait, mount: &str, operation: &str) -> Journal {
    let key = (mount.to_owned(), operation.to_owned());
    Journal {
        group: generation_publication::Entity::find_by_id(key.clone())
            .one(db)
            .await
            .unwrap()
            .unwrap(),
        stage: stage::Entity::find_by_id(key.clone())
            .one(db)
            .await
            .unwrap()
            .unwrap(),
        intent: intent::Entity::find_by_id(key)
            .one(db)
            .await
            .unwrap()
            .unwrap(),
    }
}

fn v8_entry(value: &Entry) -> Entry {
    assert_eq!(
        (value.kind, &value.link_target),
        (EntryKind::Directory, &None)
    );
    Entry {
        kind: EntryKind::GenerationLink,
        link_target: Some(target(&value.canonical_item_id)),
        ..value.clone()
    }
}

// Exact v8 generation State: neither the reproject slots nor the later
// parked-activation protocol recorded anything for its single rename-over.
fn v8_stage(
    temporary: &Entry,
    destination: Option<&Entry>,
    created: bool,
    applied: Option<(&PublicationCallback, &Entry)>,
) -> String {
    let temporary = v8_entry(temporary);
    let first = created.then(|| PublicationCallback::Create {
        parent: temporary.parent,
        name: temporary.name.clone(),
        kind: temporary.kind,
        link_target: temporary.link_target.clone(),
    });
    let (terminal, entry) = applied.unzip();
    sql::encode(&serde_json::json!({
        "temporary": temporary, "old_temporary": null, "parked": null,
        "installed": null, "installation": null, "restored": null, "reversal": null,
        "source": null, "destination": destination.map(v8_entry), "first": first,
        "terminal": terminal, "terminal_entry": entry.map(v8_entry),
    }))
    .unwrap()
}

async fn store_initial_v8_stage(tx: &DatabaseTransaction, current: &Journal) {
    let state: State = sql::decode(&current.stage.state).unwrap();
    let group: crate::GenerationPublication = sql::decode(&current.group.state).unwrap();
    assert!(group.previous.is_none());
    let mut old = current.stage.clone().into_active_model();
    old.state = Set(v8_stage(
        &state.temporary,
        state.destination.as_ref(),
        state.first.is_some(),
        group
            .issued
            .as_ref()
            .map(|step| &step.callback)
            .zip(state.terminal_entry.as_ref()),
    ));
    old.update(tx).await.unwrap();
}

#[tokio::test]
async fn six_current_v8_boundaries_reopen_in_place_without_rewriting_settled_history() {
    let f = Fixture::open(512).await;
    let mount = &f.config.mount_id;
    f.catalog
        .configure_attributes(mount, 501, 20)
        .await
        .unwrap();
    let controls = [
        f.path(&["P1"]).await,
        f.path(&["P1", "alias.bin"]).await,
        f.path(&["P1", "Shared", "self"]).await,
    ];
    assert_eq!(controls[2].kind, EntryKind::CycleLink);
    let mut operations = Vec::new();
    for i in 0..6 {
        let mut frozen = input(&f, &id(), 1);
        frozen.name = format!("view-{i}");
        let next = f.catalog.prepare_generation(&frozen).await.unwrap();
        operations.push(install(&f, next, None).await);
    }
    let tx = f.catalog.begin().await.unwrap();
    let metadata = metadata::Entity::find_by_id(1)
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.schema_version, 8);
    let mut unchanged = Vec::new();
    for control in controls {
        unchanged.push(inode(&tx, mount, control.occurrence_id).await);
    }
    let mut expected = Vec::new();
    for operation in operations {
        let occurrence = operation.receipt.as_ref().unwrap().occurrence_id;
        let current = inode(&tx, mount, occurrence).await;
        assert!(current.1.is_some());
        store_v8_inode(&tx, &current).await;
        let op = operation.intent.operation_id;
        store_initial_v8_stage(&tx, &journal(&tx, mount, &op).await).await;
        let root = operation.request.next.root.occurrence_id;
        let member = sql::named(&tx, mount, root, "unit-0000")
            .await
            .unwrap()
            .unwrap();
        expected.push((
            current,
            journal(&tx, mount, &op).await,
            sql::snapshot(&member).unwrap(),
        ));
        unchanged.push(inode(&tx, mount, root).await);
    }
    tx.commit().await.unwrap();

    let mut issued = std::collections::BTreeMap::new();
    let reopened = CatalogStore::open(&f.store).await.unwrap();
    for _ in 0..2 {
        reopened.create_mount(&f.config).await.unwrap();
        for (current, history, member) in &expected {
            let row = &current.0;
            let occurrence = OccurrenceId(row.occurrence_id as u64);
            assert_eq!(
                &inode(&reopened.connection, mount, occurrence).await,
                current
            );
            assert_eq!(
                &journal(&reopened.connection, mount, &history.group.operation_id).await,
                history
            );
            let native = reopened.attributes(mount, occurrence).await.unwrap();
            assert_eq!(native.entry.kind, EntryKind::Directory);
            assert_eq!(native.entry.link_target, None);
            assert_eq!(native.attributes.mode, 0o755);
            assert_eq!(row.live_name.as_deref(), Some(row.name.as_str()));
            assert_eq!(
                reopened
                    .applied_lookup(mount, native.entry.parent, &row.name)
                    .await
                    .unwrap(),
                Some(native.entry)
            );
            let delivered = reopened
                .lookup(mount, occurrence, &member.name)
                .await
                .unwrap();
            let mut visible = member.clone();
            // Original frozen objects and logical file IDs survive v8 open.
            // The issued path occurrence belongs to this exact public root.
            assert_ne!(member.occurrence_id, delivered.occurrence_id);
            assert_eq!(delivered.native_incarnation, delivered.occurrence_id.0);
            visible.parent = occurrence;
            visible.occurrence_id = delivered.occurrence_id;
            visible.native_incarnation = delivered.native_incarnation;
            assert_eq!(delivered, visible);
            assert_eq!(
                issued.entry(occurrence).or_insert(delivered.clone()),
                &delivered
            );
            assert_eq!(
                reopened.get(mount, member.occurrence_id).await.unwrap(),
                *member
            );
        }
        for control in &unchanged {
            assert_eq!(
                &inode(
                    &reopened.connection,
                    mount,
                    OccurrenceId(control.0.occurrence_id as u64)
                )
                .await,
                control
            );
        }
        assert_eq!(
            metadata::Entity::find_by_id(1)
                .one(&reopened.connection)
                .await
                .unwrap()
                .unwrap(),
            metadata
        );
    }
    drop(reopened);
    f.close().await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pause {
    Prepared,
    Materialized,
    Issued,
    Installed,
}

fn rename(from: &Entry, to: &Entry, over: Option<&Entry>) -> PublicationCallback {
    PublicationCallback::Rename {
        file_id: from.file_id,
        native_incarnation: from.native_incarnation,
        source_parent: from.parent,
        source_name: from.name.clone(),
        destination_parent: to.parent,
        destination_name: to.name.clone(),
        over_file_id: over.map(|e| e.file_id),
        over_native_incarnation: over.map(|e| e.native_incarnation),
    }
}

// Record the old rename-over effect, before directory refreshes acquired a
// separate cleanup callback. There is no parked object or Remove ticket in v8.
async fn install_v8_fixture(
    tx: &DatabaseTransaction,
    group: &mut crate::GenerationPublication,
    previous: &Entry,
    temporary: &Entry,
) -> Entry {
    let mount = &group.intent.mount_id;
    let mut old = sql::entry(tx, mount, previous.occurrence_id)
        .await
        .unwrap()
        .into_active_model();
    old.live_name = Set(None);
    old.bound_entry_id = Set(None);
    old.revision = Set(sql::revision(tx).await.unwrap() as i64);
    old.update(tx).await.unwrap();
    let PublicationChange::Put { desired, .. } = &group.intent.change else {
        panic!("generation Put")
    };
    let result = crate::catalog::put(tx, mount, Some(temporary.occurrence_id), desired, true)
        .await
        .unwrap();
    group.phase = GenerationPublicationPhase::Installed;
    group.receipt = Some(
        crate::publication::record_receipt(
            tx,
            mount,
            &group.intent.operation_id,
            result.occurrence_id,
            result.file_id,
            result.revision,
        )
        .await
        .unwrap(),
    );
    group.callback_transaction_ns = Some(123);
    result
}

async fn resume_v8_switch(pause: Pause) {
    let f = Fixture::open(128).await;
    let mount = &f.config.mount_id;
    f.catalog
        .configure_attributes(mount, 501, 20)
        .await
        .unwrap();
    let boundary = id();
    let old = f
        .catalog
        .prepare_generation(&input(&f, &boundary, 1))
        .await
        .unwrap();
    let previous = install(&f, old, None).await.receipt.unwrap();
    let previous = f.catalog.get(mount, previous.occurrence_id).await.unwrap();
    let next = f
        .catalog
        .prepare_generation(&input(&f, &boundary, 1))
        .await
        .unwrap();
    let request = GenerationSwitch {
        operation_id: id(),
        next,
        expected: Some(previous.stamp()),
    };
    let op = &request.operation_id;
    let mut group = f.catalog.prepare_generation_switch(&request).await.unwrap();
    let mut temporary = f
        .catalog
        .staging(mount, op)
        .await
        .unwrap()
        .unwrap()
        .temporary;
    let tx = f.catalog.begin().await.unwrap();
    if pause != Pause::Prepared {
        // Persist the old Create effect directly. A modern Reserved refresh
        // must never admit that callback, even for constructing a fixture.
        let mut material = sql::entry(&tx, mount, temporary.occurrence_id)
            .await
            .unwrap()
            .into_active_model();
        material.reserved = Set(false);
        material.live_name = Set(Some(temporary.name.clone()));
        material.revision = Set(sql::revision(&tx).await.unwrap() as i64);
        temporary = sql::snapshot(&material.update(&tx).await.unwrap()).unwrap();
    }
    let legacy_step = GenerationStep {
        session_id: id(),
        step: 2,
        callback: rename(&temporary, &previous, Some(&previous)),
    };
    if matches!(pause, Pause::Issued | Pause::Installed) {
        group.phase = GenerationPublicationPhase::Issued;
        group.issued = Some(legacy_step.clone());
    }

    let applied = if pause == Pause::Installed {
        Some(install_v8_fixture(&tx, &mut group, &previous, &temporary).await)
    } else {
        None
    };
    let stored = journal(&tx, mount, op).await;
    let mut old_group = group.clone();
    old_group.previous = Some(v8_entry(&previous));
    let mut header = stored.group.into_active_model();
    header.phase = Set(match pause {
        Pause::Prepared | Pause::Materialized => "prepared",
        Pause::Issued => "issued",
        Pause::Installed => "installed",
    }
    .into());
    header.state = Set(sql::encode(&old_group).unwrap());
    header.update(&tx).await.unwrap();

    let mut stage = stored.stage.into_active_model();
    stage.state = Set(v8_stage(
        &temporary,
        Some(&previous),
        pause != Pause::Prepared,
        applied.as_ref().map(|entry| (&legacy_step.callback, entry)),
    ));
    if pause == Pause::Installed {
        stage.phase = Set("applied".into());
        stage.active = Set(false);
    } else if pause != Pause::Prepared {
        stage.phase = Set("materialized".into());
    }
    stage.update(&tx).await.unwrap();
    let rows = [
        inode(&tx, mount, previous.occurrence_id).await,
        inode(&tx, mount, temporary.occurrence_id).await,
    ];
    for current in &rows {
        store_v8_inode(&tx, current).await;
    }
    let original = journal(&tx, mount, op).await;
    tx.commit().await.unwrap();

    let mut reopened = CatalogStore::open(&f.store).await.unwrap();
    reopened.create_mount(&f.config).await.unwrap();
    for current in &rows {
        assert_eq!(
            &inode(
                &reopened.connection,
                mount,
                OccurrenceId(current.0.occurrence_id as u64)
            )
            .await,
            current
        );
    }
    assert_eq!(
        reopened.generation_publication(mount, op).await.unwrap(),
        group
    );
    assert_eq!(
        journal(&reopened.connection, mount, op).await.intent,
        original.intent
    );
    let stage = reopened.staging(mount, op).await.unwrap().unwrap();
    assert_eq!(stage.temporary.kind, EntryKind::Directory);
    assert_eq!(stage.temporary.link_target, None);
    assert_eq!(stage.destination.as_ref(), Some(&previous));
    let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
        panic!("generation Put")
    };
    assert_eq!(desired.kind, EntryKind::GenerationLink);
    assert_eq!(desired.link_target.as_ref(), Some(&request.next.root.name));

    let receipt = if pause == Pause::Installed {
        assert_eq!(stage.phase, PublicationStagePhase::Applied);
        let replay = reopened
            .publication_callback(mount, op, &legacy_step.callback)
            .await
            .unwrap();
        assert_eq!(replay.entry, applied);
        assert_eq!(replay.receipt, group.receipt);
        assert_eq!(
            replay.receipt.as_ref().unwrap().occurrence_id,
            temporary.occurrence_id
        );
        let over = reopened
            .attributes_native(mount, previous.occurrence_id, previous.native_incarnation)
            .await
            .unwrap();
        assert!(!over.entry.present);
        assert_eq!(over.attributes.link_count, 0);
        replay.receipt.unwrap()
    } else {
        assert_eq!(
            stage.phase,
            if pause == Pause::Prepared {
                PublicationStagePhase::Reserved
            } else {
                PublicationStagePhase::Materialized
            }
        );
        let reserve = if pause == Pause::Prepared {
            assert!(
                reopened
                    .applied_lookup(mount, temporary.parent, &temporary.name)
                    .await
                    .unwrap()
                    .is_none()
            );
            temporary.clone()
        } else {
            assert_eq!(
                reopened
                    .applied_lookup(mount, temporary.parent, &temporary.name)
                    .await
                    .unwrap(),
                Some(temporary.clone())
            );
            for invalid in [
                legacy_step.callback.clone(),
                rename(&previous, &temporary, Some(&temporary)),
                PublicationCallback::Remove {
                    file_id: previous.file_id,
                    native_incarnation: previous.native_incarnation,
                    parent: temporary.parent,
                    name: temporary.name.clone(),
                },
            ] {
                assert!(matches!(
                    reopened.publication_callback(mount, op, &invalid).await,
                    Err(CatalogError::Conflict)
                ));
            }
            assert_eq!(
                reopened.staging(mount, op).await.unwrap(),
                Some(stage.clone())
            );
            let discard = PublicationCallback::Remove {
                file_id: temporary.file_id,
                native_incarnation: temporary.native_incarnation,
                parent: temporary.parent,
                name: temporary.name.clone(),
            };
            let retired = reopened
                .publication_callback(mount, op, &discard)
                .await
                .unwrap();
            assert_eq!(retired.staging.phase, PublicationStagePhase::Reserved);
            assert!(retired.receipt.is_none());
            let tombstone = reopened
                .attributes_native(mount, temporary.occurrence_id, temporary.native_incarnation)
                .await
                .unwrap();
            assert!(!tombstone.entry.present);
            assert_eq!(tombstone.attributes.link_count, 0);
            assert_eq!(retired.entry.as_ref(), Some(&tombstone.entry));
            let reserve = &retired.staging.temporary;
            assert!(!reserve.present);
            assert_ne!(reserve.occurrence_id, temporary.occurrence_id);
            assert_ne!(reserve.file_id, temporary.file_id);
            assert_ne!(reserve.native_incarnation, temporary.native_incarnation);
            assert!(matches!(
                reopened
                    .attributes_native(mount, reserve.occurrence_id, reserve.native_incarnation)
                    .await,
                Err(CatalogError::NotFound)
            ));
            assert_eq!(
                reopened.generation_publication(mount, op).await.unwrap(),
                group
            );
            drop(reopened);
            reopened = CatalogStore::open(&f.store).await.unwrap();
            reopened.create_mount(&f.config).await.unwrap();
            assert_eq!(
                reopened
                    .publication_callback(mount, op, &discard)
                    .await
                    .unwrap(),
                retired
            );
            reserve.clone()
        };
        assert!(
            reopened
                .applied_lookup(mount, reserve.parent, &reserve.name)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reopened
                .applied_lookup(mount, previous.parent, &previous.name)
                .await
                .unwrap(),
            Some(previous.clone())
        );
        let step = GenerationStep {
            session_id: id(),
            step: 4,
            callback: rename(&previous, &reserve, None),
        };
        // Even a durably issued rename cannot supply a fabricated overItem.
        let occupied = GenerationStep {
            callback: rename(&previous, &reserve, Some(&reserve)),
            ..step.clone()
        };
        reopened
            .generation_issued(mount, op, &occupied)
            .await
            .unwrap();
        for callback in [&legacy_step.callback, &occupied.callback, &step.callback] {
            assert!(matches!(
                reopened.publication_callback(mount, op, callback).await,
                Err(CatalogError::Conflict)
            ));
        }
        assert!(
            reopened
                .staging(mount, op)
                .await
                .unwrap()
                .unwrap()
                .publication
                .receipt
                .is_none()
        );
        reopened.generation_issued(mount, op, &step).await.unwrap();
        let installed = reopened
            .publication_callback(mount, op, &step.callback)
            .await
            .unwrap();
        assert_eq!(installed.staging.phase, PublicationStagePhase::Installed);
        let new = installed.entry.as_ref().unwrap();
        assert_eq!(new.occurrence_id, reserve.occurrence_id);
        assert_eq!(new.file_id, reserve.file_id);
        assert_ne!(new.file_id, previous.file_id);
        assert_eq!(new.native_incarnation, reserve.native_incarnation);
        assert_eq!(
            installed.receipt.as_ref().unwrap().occurrence_id,
            new.occurrence_id
        );
        let parked = reopened
            .attributes_native(mount, previous.occurrence_id, previous.native_incarnation)
            .await
            .unwrap();
        assert!(parked.entry.present);
        assert_eq!(parked.entry.name, reserve.name);
        assert_eq!(parked.attributes.link_count, 1);
        assert_eq!(
            reopened
                .applied_lookup(mount, previous.parent, &previous.name)
                .await
                .unwrap()
                .as_ref(),
            Some(new)
        );
        drop(reopened);
        reopened = CatalogStore::open(&f.store).await.unwrap();
        reopened.create_mount(&f.config).await.unwrap();
        assert_eq!(
            reopened
                .publication_callback(mount, op, &step.callback)
                .await
                .unwrap(),
            installed
        );
        let cleanup = PublicationCallback::Remove {
            file_id: previous.file_id,
            native_incarnation: previous.native_incarnation,
            parent: reserve.parent,
            name: reserve.name.clone(),
        };
        let cleaned = reopened
            .publication_callback(mount, op, &cleanup)
            .await
            .unwrap();
        assert_eq!(cleaned.staging.phase, PublicationStagePhase::Applied);
        assert_eq!(cleaned.receipt, installed.receipt);
        assert!(
            reopened
                .applied_lookup(mount, reserve.parent, &reserve.name)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reopened
                .attributes_native(mount, previous.occurrence_id, previous.native_incarnation)
                .await
                .unwrap()
                .attributes
                .link_count,
            0
        );
        if pause != Pause::Prepared {
            let state: serde_json::Value =
                sql::decode(&journal(&reopened.connection, mount, op).await.stage.state).unwrap();
            let original_state: serde_json::Value = sql::decode(&original.stage.state).unwrap();
            assert_eq!(state["first"], original_state["first"]);
            assert_eq!(
                state["retired_generation_temp"]["issued"],
                serde_json::to_value(&group.issued).unwrap()
            );
            assert_eq!(
                reopened
                    .attributes_native(mount, temporary.occurrence_id, temporary.native_incarnation)
                    .await
                    .unwrap()
                    .attributes
                    .link_count,
                0
            );
        }
        cleaned.receipt.unwrap()
    };
    let settled = reopened
        .settle_generation(mount, op, &id(), 0)
        .await
        .unwrap();
    assert!(settled.recovered);
    assert_eq!(settled.receipt, Some(receipt));
    drop(reopened);
    f.close().await;
}

#[tokio::test]
async fn v8_prepared_materialized_issued_and_installed_resume_forward() {
    for pause in [
        Pause::Prepared,
        Pause::Materialized,
        Pause::Issued,
        Pause::Installed,
    ] {
        resume_v8_switch(pause).await;
    }
}

#[tokio::test]
async fn bad_v8_stage_rolls_back_entry_and_attrs_only_on_its_mount() {
    let f = Fixture::open(128).await;
    let mount = &f.config.mount_id;
    f.catalog
        .configure_attributes(mount, 501, 20)
        .await
        .unwrap();
    let mut other = f.config.clone();
    other.mount_id = id();
    f.catalog.create_mount(&other).await.unwrap();
    let next = f
        .catalog
        .prepare_generation(&input(&f, &id(), 0))
        .await
        .unwrap();
    let request = GenerationSwitch {
        operation_id: id(),
        next,
        expected: None,
    };
    f.catalog.prepare_generation_switch(&request).await.unwrap();
    let op = &request.operation_id;
    let occurrence = f
        .catalog
        .staging(mount, op)
        .await
        .unwrap()
        .unwrap()
        .temporary
        .occurrence_id;
    let tx = f.catalog.begin().await.unwrap();
    store_v8_inode(&tx, &inode(&tx, mount, occurrence).await).await;
    store_initial_v8_stage(&tx, &journal(&tx, mount, op).await).await;
    let raw = inode(&tx, mount, occurrence).await;
    let stage = journal(&tx, mount, op).await.stage;
    let mut state: State = sql::decode(&stage.state).unwrap();
    state.temporary.link_target = Some(target(&id())); // valid stamp, wrong generation
    let mut bad = stage.into_active_model();
    bad.state = Set(sql::encode(&state).unwrap());
    bad.update(&tx).await.unwrap();
    let history = journal(&tx, mount, op).await;
    tx.commit().await.unwrap();

    let reopened = CatalogStore::open(&f.store).await.unwrap();
    reopened.create_mount(&other).await.unwrap();
    assert_eq!(inode(&reopened.connection, mount, occurrence).await, raw);
    assert!(matches!(
        reopened.create_mount(&f.config).await,
        Err(CatalogError::Schema)
    ));
    assert_eq!(inode(&reopened.connection, mount, occurrence).await, raw);
    assert_eq!(journal(&reopened.connection, mount, op).await, history);
    drop(reopened);
    f.close().await;
}
