use super::*;
use sea_orm::IntoActiveModel;
use std::io::Read;

async fn remote(f: &Fixture, file: &ItemFile) {
    f.mutate(&[ItemMutation::SetFile {
        item: reference(&f.items["old"]),
        file: file.clone(),
    }])
    .await;
}

async fn plan(f: &Fixture, source: &Entry, parent: OccurrenceId) -> PublicationIntent {
    let desired = f
        .catalog
        .desired(
            &f.config.mount_id,
            parent,
            source.entry_id.as_deref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    f.plan(PublicationChange::Put {
        expected: Some(source.stamp()),
        desired,
        replace: None,
    })
    .await
}

fn first(stage: &StagedPublication) -> PublicationCallback {
    let entry = &stage.temporary;
    PublicationCallback::Create {
        parent: entry.parent,
        name: entry.name.clone(),
        kind: entry.kind,
        link_target: None,
    }
}

fn terminal(stage: &StagedPublication) -> PublicationCallback {
    let temp = &stage.temporary;
    let over = stage.destination.as_ref().unwrap();
    PublicationCallback::Rename {
        file_id: temp.file_id,
        native_incarnation: temp.native_incarnation,
        source_parent: temp.parent,
        source_name: temp.name.clone(),
        destination_parent: over.parent,
        destination_name: over.name.clone(),
        over_file_id: Some(over.file_id),
        over_native_incarnation: Some(over.native_incarnation),
    }
}

async fn native(f: &Fixture, entry: &Entry) -> AttributeSnapshot {
    f.catalog
        .attributes_native(
            &f.config.mount_id,
            entry.occurrence_id,
            entry.native_incarnation,
        )
        .await
        .unwrap()
}

async fn deliver(
    f: &Fixture,
    plan: &PublicationIntent,
    callback: &PublicationCallback,
) -> PublicationCallbackResult {
    let result = f
        .catalog
        .publication_callback(&plan.mount_id, &plan.operation_id, callback)
        .await
        .unwrap();
    if let Some(entry) = &result.entry {
        // Matches B's unweakened callback delivery contract, including content
        // revision. Namespace SQL and exact native snapshots cannot disagree.
        assert_eq!(native(f, entry).await.entry, *entry);
    }
    result
}

async fn replace(f: &Fixture, source: &Entry) -> (StagedPublication, Entry) {
    let p = plan(f, source, source.parent).await;
    let stage = f.catalog.prepare_staged(&p).await.unwrap();
    deliver(f, &p, &first(&stage)).await;
    let applied = deliver(f, &p, &terminal(&stage)).await;
    assert_eq!(
        applied.receipt.as_ref().unwrap().native_incarnation,
        stage.temporary.native_incarnation
    );
    (stage, applied.entry.unwrap())
}

#[tokio::test]
async fn remote_aliases_share_new_native_object_but_each_waits_for_actual_replace() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        let b = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(
            (a.file_id, a.native_incarnation),
            (b.file_id, b.native_incarnation)
        );
        let disk = f.dir.path().join("native-names");
        std::fs::create_dir(&disk).unwrap();
        let pa = disk.join("a");
        let pb = disk.join("b");
        std::fs::write(&pa, OLD).unwrap();
        std::fs::hard_link(&pa, &pb).unwrap();
        let mut fd = std::fs::File::open(&pa).unwrap();
        let active = ActiveEntries::new(8).unwrap();
        let old_open = active.retain(a.clone()).unwrap().open_file().unwrap();
        let mut reader = f.cas.open_reader(&old_open.file().hash).unwrap();
        remote(&f, &f.new).await;
        let ap = plan(&f, &a, a.parent).await;
        let bp = plan(&f, &b, b.parent).await;
        let aa = f.catalog.prepare_staged(&ap).await.unwrap();
        let bb = f.catalog.prepare_staged(&bp).await.unwrap();
        assert_ne!(aa.temporary.occurrence_id, bb.temporary.occurrence_id);
        assert_eq!(
            aa.temporary.native_incarnation,
            bb.temporary.native_incarnation
        );
        assert_ne!(aa.temporary.native_incarnation, a.native_incarnation);
        assert_eq!(aa.destination.as_ref(), Some(&a));
        let ta = disk.join(&aa.temporary.name);
        let tb = disk.join(&bb.temporary.name);
        std::fs::write(&ta, NEW).unwrap();
        std::fs::hard_link(&ta, &tb).unwrap();
        deliver(&f, &ap, &first(&aa)).await;
        deliver(&f, &bp, &first(&bb)).await;
        std::fs::rename(&ta, &pa).unwrap();
        let done_a = deliver(&f, &ap, &terminal(&aa)).await;
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, b.occurrence_id)
                .await
                .unwrap(),
            b
        );
        assert_eq!(std::fs::read(&pb).unwrap(), OLD);
        let old_a = native(&f, &a).await;
        assert!(!old_a.entry.present);
        assert_eq!(old_a.attributes.link_count, 1);
        assert_eq!(old_a.entry.file, Some(f.old.clone()));
        assert!(matches!(
            f.catalog
                .validate_native(&f.config.mount_id, b.occurrence_id, b.native_incarnation)
                .await,
            Err(CatalogError::Conflict)
        ));
        let late_temp = native(&f, &bb.temporary).await;
        assert_eq!(
            late_temp.entry,
            f.catalog
                .get(&f.config.mount_id, bb.temporary.occurrence_id)
                .await
                .unwrap()
        );
        std::fs::rename(&tb, &pb).unwrap();
        let done_b = deliver(&f, &bp, &terminal(&bb)).await;
        assert_eq!(
            done_a.receipt.as_ref().unwrap().native_incarnation,
            done_b.receipt.as_ref().unwrap().native_incarnation
        );
        assert_eq!(
            done_a.entry.as_ref().unwrap().occurrence_id,
            a.occurrence_id
        );
        assert_eq!(
            done_b.entry.as_ref().unwrap().occurrence_id,
            b.occurrence_id
        );
        assert_eq!(native(&f, &a).await.attributes.link_count, 0);
        let temporary = native(&f, &aa.temporary).await;
        assert!(!temporary.entry.present);
        assert_eq!(temporary.entry.file, Some(f.new.clone()));
        assert_eq!(temporary.attributes.link_count, 2);
        assert!(matches!(
            active.retain(temporary.entry.clone()).unwrap().open_file(),
            Err(CatalogError::NotFound)
        ));
        let retained = active
            .retain(temporary.entry)
            .unwrap()
            .open_retained_file()
            .unwrap();
        assert_eq!(retained.file(), &f.new);
        assert_eq!(&reader.read_at(0, f.old.size).unwrap()[..], OLD);
        let mut bytes = Vec::new();
        fd.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, OLD);
        assert_eq!(std::fs::read(&pa).unwrap(), NEW);
        assert_eq!(std::fs::read(&pb).unwrap(), NEW);
        assert_eq!(deliver(&f, &ap, &terminal(&aa)).await, done_a);
        drop(reader);
        drop(fd);
        old_open.finish(Ok(())).unwrap();
        retained.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .publication(&ap.mount_id, &ap.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt,
            done_a.receipt
        );
        assert_eq!(native(&f, &a).await.entry.file, Some(f.old.clone()));
        assert_eq!(
            native(&f, &aa.temporary).await.entry.file,
            Some(f.new.clone())
        );
        assert_eq!(deliver(&f, &ap, &terminal(&aa)).await, done_a);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn retained_temp_stays_live_through_p15_then_freezes_at_the_next_remote_cutover() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        let old_attrs = attrs(&f, &a).await.attributes;
        remote(&f, &f.new).await;
        let (g1, applied) = replace(&f, &a).await;
        let mut commit = f.commit();
        commit.expected_file = f.new.clone();
        commit.new_file = f.old.clone();
        let tx = f.catalog.begin().await.unwrap();
        f.catalog
            .commit_file_in_transaction(&tx, &commit)
            .await
            .unwrap();
        f.set_file(&tx, &commit).await;
        tx.commit().await.unwrap();
        let touch = f
            .catalog
            .touch_file_native(
                &f.config.mount_id,
                g1.temporary.occurrence_id,
                g1.temporary.native_incarnation,
                &commit.operation_id,
            )
            .await
            .unwrap();
        assert!(!touch.entry.present);
        assert_eq!(touch.entry.file, Some(f.old.clone()));
        assert_eq!(touch.entry.native_incarnation, applied.native_incarnation);
        let patch = set_attrs(
            &f,
            &g1.temporary,
            AttributeUpdate {
                mode: Some(0o600),
                modify_time_ns: Some(17),
                ..Default::default()
            },
        );
        f.catalog.set_attributes(&patch).await.unwrap();
        let key = xattr(
            &f,
            &g1.temporary,
            "com.apple.FinderInfo",
            vec![7; 32],
            XattrPolicy::Upsert,
        );
        f.catalog.set_xattr(&key).await.unwrap();
        assert_eq!(
            f.catalog
                .get_xattr_native(
                    &f.config.mount_id,
                    applied.occurrence_id,
                    applied.native_incarnation,
                    &key.name
                )
                .await
                .unwrap(),
            vec![7; 32]
        );
        let live = native(&f, &g1.temporary).await;
        assert_eq!(live.attributes.mode, 0o600);
        assert_eq!(live.attributes.modify_time_ns, 17);
        assert_eq!(native(&f, &a).await.attributes.mode, old_attrs.mode);
        let current = f
            .catalog
            .get(&f.config.mount_id, a.occurrence_id)
            .await
            .unwrap();
        remote(&f, &f.new).await;
        let (g2, _) = replace(&f, &current).await;
        assert_ne!(
            g2.temporary.native_incarnation,
            g1.temporary.native_incarnation
        );
        assert_ne!(g2.temporary.native_incarnation, a.native_incarnation);
        let historical = native(&f, &g1.temporary).await;
        assert!(!historical.entry.present);
        assert_eq!(historical.entry.file, Some(f.old.clone()));
        assert_eq!(
            historical.entry.content_revision,
            live.entry.content_revision
        );
        assert_eq!(historical.attributes.mode, 0o600);
        assert_eq!(historical.attributes.modify_time_ns, 17);
        assert_eq!(historical.attributes.link_count, 0);
        assert!(matches!(
            f.catalog.set_attributes(&patch).await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog.set_xattr(&key).await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .touch_file_native(
                    &f.config.mount_id,
                    g1.temporary.occurrence_id,
                    g1.temporary.native_incarnation,
                    &commit.operation_id
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .get_xattr_native(
                    &f.config.mount_id,
                    g1.temporary.occurrence_id,
                    g1.temporary.native_incarnation,
                    &key.name
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .list_xattrs_native(
                    &f.config.mount_id,
                    g1.temporary.occurrence_id,
                    g1.temporary.native_incarnation
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        let f = reopen(f).await;
        assert_eq!(native(&f, &g1.temporary).await.entry, historical.entry);
        let current = f
            .catalog
            .validate_native(
                &f.config.mount_id,
                g2.temporary.occurrence_id,
                g2.temporary.native_incarnation,
            )
            .await
            .unwrap();
        assert_eq!(current.entry.file, Some(f.new.clone()));
        assert!(matches!(
            f.catalog
                .attributes_native(&f.config.mount_id, a.occurrence_id, u64::MAX - 1)
                .await,
            Err(CatalogError::Capacity)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_metadata_fence_rechecks_across_real_connections_after_a_stale_precheck() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        let second = Store::open(&f.url).await.unwrap();
        let other = CatalogStore::open(&second).await.unwrap();
        let checked = other
            .validate_native(&f.config.mount_id, a.occurrence_id, a.native_incarnation)
            .await
            .unwrap();
        let patch = set_attrs(
            &f,
            &checked.entry,
            AttributeUpdate {
                mode: Some(0o700),
                ..Default::default()
            },
        );
        remote(&f, &f.new).await;
        let (stage, current) = replace(&f, &a).await;
        assert!(matches!(
            other.set_attributes(&patch).await,
            Err(CatalogError::Conflict)
        ));
        let bad_key = xattr(&f, &a, "remote-race", vec![1], XattrPolicy::Create);
        assert!(matches!(
            other.set_xattr(&bad_key).await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            other
                .touch_file_native(
                    &f.config.mount_id,
                    a.occurrence_id,
                    a.native_incarnation,
                    &id()
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        let current = native(&f, &current).await;
        assert_eq!(current.attributes.mode, checked.attributes.mode);
        assert!(
            other
                .list_xattrs_native(
                    &f.config.mount_id,
                    stage.temporary.occurrence_id,
                    stage.temporary.native_incarnation
                )
                .await
                .unwrap()
                .is_empty()
        );
        let active = ActiveEntries::new(4).unwrap();
        let old = native(&f, &a).await.entry;
        assert!(!old.present);
        let open = active.retain(old).unwrap().open_retained_file().unwrap();
        assert_eq!(open.file(), &f.old);
        open.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        drop(other);
        second.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn materialized_content_reopen_reverts_only_the_actual_new_temp_and_keeps_ids_spent() {
    tokio::time::timeout(WAIT, async {
        let f = configured(4).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        remote(&f, &f.new).await;
        let p = plan(&f, &a, a.parent).await;
        let stage = f.catalog.prepare_staged(&p).await.unwrap();
        let disk = f.dir.path().join(&stage.temporary.name);
        std::fs::write(&disk, NEW).unwrap();
        deliver(&f, &p, &first(&stage)).await;
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .unwrap()
                .phase,
            PublicationStagePhase::Materialized
        );
        std::fs::remove_file(&disk).unwrap();
        let reverse = PublicationCallback::RevertRemove {
            file_id: stage.temporary.file_id,
            native_incarnation: stage.temporary.native_incarnation,
            parent: stage.temporary.parent,
            name: stage.temporary.name.clone(),
        };
        let reverted = deliver(&f, &p, &reverse).await;
        assert_eq!(reverted.staging.phase, PublicationStagePhase::Reverted);
        assert_eq!(reverted.entry, Some(a.clone()));
        assert!(reverted.receipt.is_none());
        assert!(!native(&f, &stage.temporary).await.entry.present);
        assert!(matches!(
            f.catalog
                .publication_callback(&p.mount_id, &p.operation_id, &terminal(&stage))
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .publication_callback(&p.mount_id, &p.operation_id, &first(&stage))
                .await,
            Err(CatalogError::Conflict)
        ));
        let successor = plan(&f, &a, a.parent).await;
        assert!(matches!(
            f.catalog.supersede(&p, &successor).await,
            Err(CatalogError::Capacity)
        ));
        assert_eq!(
            f.catalog.get(&p.mount_id, a.occurrence_id).await.unwrap(),
            a
        );
        assert_eq!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .unwrap(),
            reverted.staging
        );
        assert!(matches!(
            f.catalog
                .advance_cursor(
                    &p.mount_id,
                    &f.catalog.cursor(&p.mount_id).await.unwrap(),
                    &p.cursor
                )
                .await,
            Err(CatalogError::Conflict)
        ));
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
async fn mixed_content_name_or_parent_changes_are_explicit_conflicts_with_durable_pending() {
    tokio::time::timeout(WAIT, async {
        for moved in [false, true] {
            let f = configured(100).await;
            let source = f.path(&["P1", "alias.bin"]).await;
            let dest = f.path(&["P2"]).await;
            remote(&f, &f.new).await;
            let mutation = if moved {
                ItemMutation::MoveEdge {
                    edge_id: source.entry_id.clone().unwrap(),
                    parent: reference(&dest.canonical_item_id),
                    order: ItemOrderTarget::End,
                }
            } else {
                ItemMutation::SetEdgeName {
                    edge_id: source.entry_id.clone().unwrap(),
                    name: "new-name.bin".into(),
                }
            };
            f.mutate(&[mutation]).await;
            let p = plan(
                &f,
                &source,
                if moved {
                    dest.occurrence_id
                } else {
                    source.parent
                },
            )
            .await;
            assert!(matches!(
                f.catalog.prepare_staged(&p).await,
                Err(CatalogError::Conflict)
            ));
            let pending = f
                .catalog
                .publication(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pending.intent, p);
            assert!(pending.receipt.is_none());
            assert!(
                f.catalog
                    .staging(&p.mount_id, &p.operation_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(matches!(
                f.catalog.apply(&p.mount_id, &p.operation_id).await,
                Err(CatalogError::Conflict)
            ));
            assert_eq!(
                f.catalog
                    .get(&p.mount_id, source.occurrence_id)
                    .await
                    .unwrap(),
                source
            );
            assert!(matches!(
                f.catalog
                    .advance_cursor(
                        &p.mount_id,
                        &f.catalog.cursor(&p.mount_id).await.unwrap(),
                        &p.cursor
                    )
                    .await,
                Err(CatalogError::Conflict)
            ));
            let f = reopen(f).await;
            assert_eq!(
                f.catalog
                    .publication(&p.mount_id, &p.operation_id)
                    .await
                    .unwrap()
                    .unwrap(),
                pending
            );
            assert!(matches!(
                f.catalog.prepare_staged(&p).await,
                Err(CatalogError::Conflict)
            ));
            f.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_terminal_failure_rolls_back_generation_history_alias_and_receipt_together() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        remote(&f, &f.new).await;
        let p = plan(&f, &a, a.parent).await;
        let stage = f.catalog.prepare_staged(&p).await.unwrap();
        let before = deliver(&f, &p, &first(&stage)).await;
        // Preserve every existing intent, but inject a real SQL CHECK failure
        // on the final receipt write, after all cutover/history SQL has run.
        let rows = entities::intent::Entity::find()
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
        for row in rows {
            entities::intent::Entity::insert(row.into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        assert!(matches!(
            f.catalog
                .publication_callback(&p.mount_id, &p.operation_id, &terminal(&stage))
                .await,
            Err(CatalogError::Database(_))
        ));
        assert_eq!(
            f.catalog.get(&p.mount_id, a.occurrence_id).await.unwrap(),
            a
        );
        assert_eq!(
            f.catalog
                .staging(&p.mount_id, &p.operation_id)
                .await
                .unwrap()
                .unwrap(),
            before.staging
        );
        assert_eq!(row_count(&f, entities::native_entry::Entity).await, 0);
        assert!(native(&f, &a).await.entry.present);
        assert_eq!(native(&f, &a).await.entry.file, Some(f.old.clone()));
        assert!(
            f.catalog
                .publication(&p.mount_id, &p.operation_id)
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
async fn incarnation_callback_operands_and_terminal_replays_never_accept_the_other_generation() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let a = f.path(&["P1", "alias.bin"]).await;
        remote(&f, &f.new).await;
        let p = plan(&f, &a, a.parent).await;
        let stage = f.catalog.prepare_staged(&p).await.unwrap();
        deliver(&f, &p, &first(&stage)).await;
        for wrong in [0, 1, 2] {
            let mut cb = terminal(&stage);
            if let PublicationCallback::Rename {
                native_incarnation,
                over_native_incarnation,
                ..
            } = &mut cb
            {
                match wrong {
                    0 => *native_incarnation = a.native_incarnation,
                    1 => *over_native_incarnation = None,
                    _ => *over_native_incarnation = Some(stage.temporary.native_incarnation),
                }
            }
            assert!(matches!(
                f.catalog
                    .publication_callback(&p.mount_id, &p.operation_id, &cb)
                    .await,
                Err(CatalogError::Conflict)
            ));
        }
        let done = deliver(&f, &p, &terminal(&stage)).await;
        let mut wrong = terminal(&stage);
        if let PublicationCallback::Rename {
            over_native_incarnation,
            ..
        } = &mut wrong
        {
            *over_native_incarnation = Some(stage.temporary.native_incarnation);
        }
        assert!(matches!(
            f.catalog
                .publication_callback(&p.mount_id, &p.operation_id, &wrong)
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .publication_callback(&p.mount_id, &p.operation_id, &first(&stage))
                .await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(deliver(&f, &p, &terminal(&stage)).await, done);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn schema_five_rejects_four_and_requires_native_history_and_generation_indexes() {
    use sea_orm::sea_query::{Alias, Index};
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        entities::metadata::Entity::update_many()
            .col_expr(entities::metadata::Column::SchemaVersion, Expr::val(4))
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
            4
        );
        f.close().await;
        for table in ["weft_mount_incarnation", "weft_mount_native_entry"] {
            let f = configured(100).await;
            f.store
                .connection()
                .execute(Table::drop().table(Alias::new(table)))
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
            f.close().await;
        }
        for index in [
            "weft_mount_incarnation_target",
            "weft_mount_native_identity",
        ] {
            let f = configured(100).await;
            f.store
                .connection()
                .execute(Index::drop().name(index))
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
            f.close().await;
        }
    })
    .await
    .unwrap();
}
