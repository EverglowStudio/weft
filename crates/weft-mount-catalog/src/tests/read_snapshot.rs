//! File-backed WAL contracts for the three public attribute readers.
use super::*;
use sea_orm::{
    ColumnTrait, DbBackend, IntoActiveModel, QueryFilter, SqliteTransactionMode, Statement,
    TransactionOptions, TransactionTrait,
};

// A completion guard, not a latency comparison. Keep it below SQLite's existing
// five-second busy wait so an Immediate reader fails while the writer still owns
// its transaction. No connection timeout or production setting is changed.
const READ_WAIT: Duration = Duration::from_secs(1);

fn key(entry: &Entry) -> (OccurrenceId, u64) {
    (entry.occurrence_id, entry.native_incarnation)
}

async fn assert_readers(catalog: &CatalogStore, mount: &str, expected: &[AttributeSnapshot]) {
    for snapshot in expected {
        assert_eq!(
            tokio::time::timeout(
                READ_WAIT,
                catalog.attributes(mount, snapshot.entry.occurrence_id),
            )
            .await
            .expect("attributes must complete before the writer is released")
            .unwrap(),
            *snapshot,
        );
        assert_eq!(
            tokio::time::timeout(
                READ_WAIT,
                catalog.attributes_native(
                    mount,
                    snapshot.entry.occurrence_id,
                    snapshot.entry.native_incarnation,
                ),
            )
            .await
            .expect("attributes_native must complete before the writer is released")
            .unwrap(),
            *snapshot,
        );
    }
    let requested: Vec<_> = expected
        .iter()
        .map(|snapshot| key(&snapshot.entry))
        .collect();
    assert_eq!(
        tokio::time::timeout(READ_WAIT, catalog.attributes_native_page(mount, &requested),)
            .await
            .expect("attributes_native_page must complete before the writer is released")
            .unwrap(),
        expected,
    );
}

async fn assert_wal(store: &Store) {
    let mode: String = store
        .connection()
        .query_one_raw(Statement::from_string(
            DbBackend::Sqlite,
            "PRAGMA journal_mode",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "journal_mode")
        .unwrap();
    assert_eq!(mode, "wal");
}

#[tokio::test]
async fn wal_attribute_readers_complete_under_writer_lock_and_observe_only_commits() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = &f.config.mount_id;
        f.catalog
            .configure_attributes(mount, 501, 20)
            .await
            .unwrap();
        let root = f.path(&[]).await;
        let parent = f.path(&["P1"]).await;
        let alias_parent = f.path(&["P2", "Shared"]).await;
        let original = f.path(&["P1", "alias.bin"]).await;
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        let retired = f
            .catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: mount.clone(),
                    expected: original.stamp(),
                },
            )
            .await
            .unwrap()
            .entry;
        let saved = f
            .catalog
            .set_attributes(&SetAttributes {
                operation_id: id(),
                mount_id: mount.clone(),
                occurrence_id: alias.occurrence_id,
                native_incarnation: alias.native_incarnation,
                update: AttributeUpdate {
                    mode: Some(0o640),
                    flags: Some(SUPPORTED_ATTRIBUTE_FLAGS),
                    access_time_ns: Some(-17),
                    modify_time_ns: Some(19),
                    birth_time_ns: Some(23),
                    added_time_ns: Some(29),
                    backup_time_ns: Some(31),
                    ..Default::default()
                },
            })
            .await
            .unwrap();

        // Use a strict-opened reader and a distinct Store/pool on the same real
        // file. All setup, including unlink and ownership, precedes the lock.
        let catalog = CatalogStore::open(&f.store).await.unwrap();
        let writer = Store::open_existing(&f.url).await.unwrap();
        assert!(f.dir.path().join("catalog.sqlite").is_file());
        assert_wal(&f.store).await;
        assert_wal(&writer).await;
        let mut before = Vec::new();
        for entry in [&alias, &retired, &root, &alias] {
            let snapshot = catalog
                .attributes(mount, entry.occurrence_id)
                .await
                .unwrap();
            assert_eq!(snapshot.entry, *entry);
            before.push(snapshot);
        }
        assert_eq!(before[0], saved);
        assert_eq!(before[0].entry.file.as_ref(), Some(&f.old));
        assert_eq!(before[0].entry.content_revision, original.content_revision);
        assert!(before[0].entry.content_revision.is_some());
        assert_eq!(before[0].parent_file_id, alias_parent.file_id);
        assert_eq!(before[1].parent_file_id, parent.file_id);
        assert_eq!(before[1].entry.parent, original.parent);
        assert_eq!(key(&before[1].entry), key(&original));
        assert!(!before[1].entry.present);
        assert_eq!(before[0].attributes, before[1].attributes);
        assert_eq!(
            before[0].attributes,
            Attributes {
                mode: 0o640,
                uid: 501,
                gid: 20,
                flags: SUPPORTED_ATTRIBUTE_FLAGS,
                link_count: 1,
                access_time_ns: -17,
                modify_time_ns: 19,
                change_time_ns: saved.attributes.change_time_ns,
                birth_time_ns: 23,
                added_time_ns: 29,
                backup_time_ns: 31,
            },
        );
        assert!(saved.attributes.change_time_ns > 0);
        assert_eq!(before[2].parent_file_id, root.file_id);
        assert_eq!(before[2].attributes.mode, 0o755);

        // Awaited BEGIN IMMEDIATE is the synchronization point. Nothing can
        // release this transaction until all three public readers have returned.
        let tx = writer
            .connection()
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_readers(&catalog, mount, &before).await;
        let changed = entities::attributes::Entity::update_many()
            .col_expr(entities::attributes::Column::Mode, Expr::val(0o600))
            .col_expr(
                entities::attributes::Column::ModifyTimeNs,
                Expr::val(97_i64),
            )
            .filter(entities::attributes::Column::MountId.eq(mount))
            .filter(entities::attributes::Column::FileId.eq(alias.file_id.0 as i64))
            .exec(&tx)
            .await
            .unwrap();
        assert_eq!(changed.rows_affected, 1);
        assert_eq!(
            entities::metadata::Entity::update_many()
                .col_expr(
                    entities::metadata::Column::Revision,
                    Expr::col(entities::metadata::Column::Revision).add(1),
                )
                .filter(entities::metadata::Column::Id.eq(1))
                .exec(&tx)
                .await
                .unwrap()
                .rows_affected,
            1,
        );
        assert_readers(&catalog, mount, &before).await;
        // A real occurrence paired with another inode's native identity cannot
        // redirect to that inode, even while the writer owns the database lock.
        assert!(matches!(
            tokio::time::timeout(
                READ_WAIT,
                catalog.attributes_native(mount, retired.occurrence_id, root.native_incarnation),
            )
            .await
            .unwrap(),
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            tokio::time::timeout(
                READ_WAIT,
                catalog.attributes_native_page(
                    mount,
                    &[
                        key(&alias),
                        (retired.occurrence_id, root.native_incarnation)
                    ],
                ),
            )
            .await
            .unwrap(),
            Err(CatalogError::NotFound)
        ));
        tx.commit().await.unwrap();

        let mut after = before;
        for snapshot in &mut after {
            snapshot.revision += 1;
            if snapshot.entry.file_id == alias.file_id {
                snapshot.attributes.mode = 0o600;
                snapshot.attributes.modify_time_ns = 97;
            }
        }
        assert_readers(&catalog, mount, &after).await;
        // Default attributes remain synthesized: reads never materialize rows.
        assert!(
            entities::attributes::Entity::find_by_id((mount.clone(), root.file_id.0 as i64))
                .one(f.store.connection())
                .await
                .unwrap()
                .is_none()
        );
        drop(catalog);
        writer.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn attribute_readers_reject_catalog_metadata_corruption_after_strict_open() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = &f.config.mount_id;
        f.catalog
            .configure_attributes(mount, 501, 20)
            .await
            .unwrap();
        let root = f.path(&[]).await;
        let catalog = CatalogStore::open(&f.store).await.unwrap();
        let saved = entities::metadata::Entity::find_by_id(1)
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        // Faults are catalog-domain metadata only. Platform lifecycle metadata
        // remains valid; strict open succeeded before any corruption was added.
        let mut old_schema = saved.clone();
        old_schema.schema_version -= 1;
        let mut negative_revision = saved.clone();
        negative_revision.revision = -1;
        for broken in [Some(old_schema), Some(negative_revision), None] {
            entities::metadata::Entity::delete_by_id(1)
                .exec(f.store.connection())
                .await
                .unwrap();
            if let Some(row) = &broken {
                entities::metadata::Entity::insert(row.clone().into_active_model())
                    .exec(f.store.connection())
                    .await
                    .unwrap();
            }
            assert!(matches!(
                CatalogStore::open(&f.store).await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                catalog.attributes(mount, root.occurrence_id).await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                catalog
                    .attributes_native(mount, root.occurrence_id, root.native_incarnation)
                    .await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                catalog.attributes_native_page(mount, &[key(&root)]).await,
                Err(CatalogError::Schema)
            ));
            assert_eq!(
                entities::metadata::Entity::find_by_id(1)
                    .one(f.store.connection())
                    .await
                    .unwrap(),
                broken,
                "strict open and attribute reads must not repair metadata",
            );
        }
        entities::metadata::Entity::insert(saved.into_active_model())
            .exec(f.store.connection())
            .await
            .unwrap();
        CatalogStore::open(&f.store).await.unwrap();
        drop(catalog);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn attribute_readers_reuse_occurrences_within_their_snapshot() {
    use std::sync::{Arc, Mutex};

    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = &f.config.mount_id;
        f.catalog
            .configure_attributes(mount, 501, 20)
            .await
            .unwrap();
        let root = f.path(&[]).await;
        let original = f.path(&["P1", "alias.bin"]).await;
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        let unlinked = f
            .catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: mount.clone(),
                    expected: original.stamp(),
                },
            )
            .await
            .unwrap()
            .entry;
        assert!(!unlinked.present);

        // The callback sees SQL on this handle and its transactions; BEGIN and
        // COMMIT are driver operations. Record all non-SELECT statements too.
        let counts = Arc::new(Mutex::new((0_usize, 0_usize)));
        let observed = counts.clone();
        let mut catalog = f.catalog.clone();
        catalog.set_metric_callback(move |info| {
            let mut counts = observed.lock().unwrap();
            match info.statement.sql.split_ascii_whitespace().next() {
                Some("SELECT" | "WITH") => counts.0 += 1,
                _ => counts.1 += 1,
            }
        });
        let take_counts = || std::mem::take(&mut *counts.lock().unwrap());
        let mut expected = Vec::new();
        let mut single_selects = 0;
        for entry in [&alias, &root, &unlinked, &alias] {
            let exact = catalog
                .attributes_native(mount, entry.occurrence_id, entry.native_incarnation)
                .await
                .unwrap();
            assert_eq!(exact.entry, *entry);
            // Owner, optional attrs, exact links and revision share one SELECT;
            // occurrence, public parent and file version remain separate reads.
            // Check materialized members and public anchors once per single read
            // or once per entire page before taking the ordinary graph path.
            let reads = if entry.kind == EntryKind::File { 6 } else { 5 };
            assert_eq!(take_counts(), (reads, 0));
            assert_eq!(
                catalog
                    .attributes(mount, entry.occurrence_id)
                    .await
                    .unwrap(),
                exact,
            );
            // Namespace-current reads reuse their occurrence and have the same
            // fused metadata read as the exact native API.
            assert_eq!(take_counts(), (reads, 0));
            single_selects += reads;
            expected.push(exact);
        }
        let requested: Vec<_> = expected.iter().map(|row| key(&row.entry)).collect();
        assert_eq!(
            catalog
                .attributes_native_page(mount, &requested)
                .await
                .unwrap(),
            expected,
        );
        // One batch occurrence query replaces each single occurrence lookup,
        // including the repeated identity and retained unlinked namespace row.
        assert_eq!(take_counts(), (3 + single_selects - 3 * requested.len(), 0));

        // A missing batch row is still an exact native-history lookup, not a
        // reason to return a different incarnation or change first-error order.
        let missing = (OccurrenceId(i64::MAX as u64), root.native_incarnation);
        let invalid = (root.occurrence_id, 1);
        let too_large = (root.occurrence_id, u64::MAX);
        for (first, later) in [(missing, invalid), (invalid, missing), (too_large, invalid)] {
            let expected = catalog
                .attributes_native(mount, first.0, first.1)
                .await
                .unwrap_err();
            let actual = catalog
                .attributes_native_page(mount, &[first, later])
                .await
                .unwrap_err();
            assert_eq!(
                std::mem::discriminant(&actual),
                std::mem::discriminant(&expected),
                "{first:?}: {actual}",
            );
        }
        drop(catalog);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_store_catalog_reads_do_not_block_while_primary_sqlite_connection_holds_write_tx() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let mount = &f.config.mount_id;
        f.catalog
            .configure_attributes(mount, 501, 20)
            .await
            .unwrap();
        let parent = f.path(&["P1"]).await;
        let file = f.path(&["P1", "alias.bin"]).await;
        let expected_attrs = f
            .catalog
            .attributes_native(mount, file.occurrence_id, file.native_incarnation)
            .await
            .unwrap();
        let expected_access_key = b"root-access-rule".to_vec();
        let derived_root_inode = 9_999_i64;
        entities::derived::Entity::insert(
            entities::derived::Model {
                mount_id: mount.clone(),
                generation_id: id(),
                boundary_id: id(),
                parent: OccurrenceId::ROOT.0 as i64,
                name: "Derived".into(),
                phase: "current".into(),
                gen_seq: 1,
                gen_ordinal: 1,
                root_inode: derived_root_inode,
                public_inode: Some(derived_root_inode),
                public_snapshot: None,
                root_access_key: Some(expected_access_key.clone()),
                app_id: f.config.space.app_id.clone(),
                workspace_id: f.config.space.workspace_id.clone(),
                input_epoch: "epoch".into(),
                input_head: 0,
                plan: "{}".into(),
                dirty_epoch: "epoch".into(),
                dirty_head: 0,
            }
            .into_active_model(),
        )
        .exec(f.store.connection())
        .await
        .unwrap();

        // Hold the SAME Store's single primary connection inside an active write transaction.
        let writer_tx = f
            .store
            .connection()
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        entities::metadata::Entity::update_many()
            .col_expr(
                entities::metadata::Column::Revision,
                Expr::col(entities::metadata::Column::Revision).add(1),
            )
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(&writer_tx)
            .await
            .unwrap();

        // Read-only catalog queries (including namespace authorization) on the SAME Store
        // must complete immediately via the WAL read pool.
        let requested = [key(&parent), key(&file)];
        let (root_key, file_key, looked_up, attrs, page_attrs, xattrs_native, xattrs, cursor) =
            tokio::time::timeout(READ_WAIT, async {
                tokio::try_join!(
                    f.catalog
                        .derived_root_access_key(mount, OccurrenceId(derived_root_inode as u64)),
                    f.catalog.derived_access_key(mount, file.file_id),
                    f.catalog.lookup_native(
                        mount,
                        parent.occurrence_id,
                        parent.native_incarnation,
                        "alias.bin",
                        |_| Ok(false),
                    ),
                    f.catalog
                        .attributes_native(mount, file.occurrence_id, file.native_incarnation),
                    f.catalog.attributes_native_page(mount, &requested),
                    f.catalog.list_xattrs_native(
                        mount,
                        file.occurrence_id,
                        file.native_incarnation
                    ),
                    f.catalog.list_xattrs(mount, file.occurrence_id),
                    f.catalog.cursor(mount),
                )
            })
            .await
            .expect("same-Store catalog reads must not block behind primary writer transaction")
            .unwrap();

        assert_eq!(root_key.as_deref(), Some(expected_access_key.as_slice()));
        assert_eq!(file_key, None);
        assert_eq!(looked_up, expected_attrs);
        assert_eq!(attrs, expected_attrs);
        assert_eq!(page_attrs.len(), 2);
        assert_eq!(page_attrs[1], expected_attrs);
        assert!(xattrs_native.is_empty());
        assert!(xattrs.is_empty());
        assert!(!cursor.epoch.is_empty());

        writer_tx.commit().await.unwrap();
        let after = f
            .catalog
            .attributes_native(mount, file.occurrence_id, file.native_incarnation)
            .await
            .unwrap();
        assert_eq!(after.revision, expected_attrs.revision + 1);
        f.close().await;
    })
    .await
    .unwrap();
}
