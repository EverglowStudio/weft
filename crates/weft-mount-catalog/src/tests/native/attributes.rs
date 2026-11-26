use super::*;

#[tokio::test]
async fn touch_file_replays_after_reopen_without_overwriting_later_metadata() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        let publication = f.commit();
        let tx = f.catalog.begin().await.unwrap();
        f.catalog
            .commit_file_in_transaction(&tx, &publication)
            .await
            .unwrap();
        f.set_file(&tx, &publication).await;
        tx.commit().await.unwrap();
        let touched = f
            .catalog
            .touch_file(
                &f.config.mount_id,
                entry.occurrence_id,
                &publication.operation_id,
            )
            .await
            .unwrap();
        assert_eq!(touched.entry.file, Some(f.new.clone()));
        assert_eq!(
            touched.attributes.modify_time_ns,
            touched.attributes.change_time_ns
        );
        assert!(touched.attributes.modify_time_ns > 0);
        assert_eq!(attrs(&f, &alias).await.attributes, touched.attributes);
        // Ordinary setattr can carry the same host operation identity in its
        // own scope, without conflating a caller's patch with the byte touch.
        let mut patch = set_attrs(
            &f,
            &entry,
            AttributeUpdate {
                modify_time_ns: Some(17),
                ..Default::default()
            },
        );
        patch.operation_id = publication.operation_id.clone();
        let later = f.catalog.set_attributes(&patch).await.unwrap();
        assert!(later.revision > touched.revision);
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .touch_file(
                    &f.config.mount_id,
                    entry.occurrence_id,
                    &publication.operation_id
                )
                .await
                .unwrap(),
            touched
        );
        assert_eq!(attrs(&f, &entry).await, later);
        assert_eq!(
            f.catalog
                .file_receipt(&publication)
                .await
                .unwrap()
                .unwrap()
                .operation_id,
            publication.operation_id
        );
        assert!(matches!(
            f.catalog
                .touch_file(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    &publication.operation_id
                )
                .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            f.catalog
                .touch_file(&f.config.mount_id, OccurrenceId::ROOT, &id())
                .await,
            Err(CatalogError::NotFile)
        ));
        assert_eq!(attrs(&f, &entry).await, later);
        f.catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: f.config.mount_id.clone(),
                    expected: later.entry.stamp(),
                },
            )
            .await
            .unwrap();
        let retained = f
            .catalog
            .touch_file(&f.config.mount_id, entry.occurrence_id, &id())
            .await
            .unwrap();
        assert!(!retained.entry.present);
        assert_eq!(retained.entry.file_id, entry.file_id);
        assert_eq!(attrs(&f, &alias).await.attributes, retained.attributes);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ownership_is_explicit_and_attribute_updates_are_typed_atomic_and_persistent() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let root = f.path(&[]).await;
        assert!(matches!(
            f.catalog
                .attributes(&f.config.mount_id, root.occurrence_id)
                .await,
            Err(CatalogError::Invalid)
        ));
        assert_eq!(row_count(&f, entities::native_mount::Entity).await, 0);
        f.catalog
            .configure_attributes(&f.config.mount_id, UID, GID)
            .await
            .unwrap();
        let initial = attrs(&f, &root).await;
        assert_eq!(row_count(&f, entities::attributes::Entity).await, 0);
        assert_eq!(initial.parent_file_id, root.file_id);
        assert_eq!(initial.attributes.mode, 0o755);
        assert_eq!(initial.attributes.backup_time_ns, 0);
        f.catalog
            .configure_attributes(&f.config.mount_id, UID, GID)
            .await
            .unwrap();
        assert_eq!(attrs(&f, &root).await, initial);
        assert!(matches!(
            f.catalog
                .configure_attributes(&f.config.mount_id, UID + 1, GID)
                .await,
            Err(CatalogError::Conflict)
        ));
        let request = set_attrs(
            &f,
            &root,
            AttributeUpdate {
                mode: Some(0o1700),
                uid: Some(UID),
                gid: Some(GID),
                flags: Some(SUPPORTED_ATTRIBUTE_FLAGS),
                access_time_ns: Some(-1),
                modify_time_ns: Some(123_456_789),
                birth_time_ns: Some(-987_654_321),
                added_time_ns: Some(17),
                backup_time_ns: Some(19),
            },
        );
        let saved = f.catalog.set_attributes(&request).await.unwrap();
        assert_eq!(saved.entry, initial.entry);
        assert!(saved.revision > initial.revision);
        assert_eq!(saved.attributes.mode, 0o1700);
        assert_eq!(saved.attributes.flags, SUPPORTED_ATTRIBUTE_FLAGS);
        assert_eq!(saved.attributes.access_time_ns, -1);
        assert_eq!(saved.attributes.modify_time_ns, 123_456_789);
        assert_eq!(saved.attributes.birth_time_ns, -987_654_321);
        assert_eq!(saved.attributes.added_time_ns, 17);
        assert_eq!(saved.attributes.backup_time_ns, 19);
        assert!(saved.attributes.change_time_ns > 19);
        for update in [
            AttributeUpdate {
                uid: Some(UID + 1),
                mode: Some(0),
                ..Default::default()
            },
            AttributeUpdate {
                gid: Some(GID + 1),
                flags: Some(0),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                f.catalog
                    .set_attributes(&set_attrs(&f, &root, update))
                    .await,
                Err(CatalogError::PermissionDenied)
            ));
        }
        assert!(matches!(
            f.catalog
                .set_attributes(&set_attrs(
                    &f,
                    &root,
                    AttributeUpdate {
                        mode: Some(0o100644),
                        ..Default::default()
                    }
                ))
                .await,
            Err(CatalogError::Invalid)
        ));
        assert!(matches!(
            f.catalog
                .set_attributes(&set_attrs(
                    &f,
                    &root,
                    AttributeUpdate {
                        flags: Some(0x2),
                        ..Default::default()
                    }
                ))
                .await,
            Err(CatalogError::Unsupported)
        ));
        assert_eq!(attrs(&f, &root).await, saved);
        let f = reopen(f).await;
        assert_eq!(attrs(&f, &root).await, saved);
        assert_eq!(f.catalog.set_attributes(&request).await.unwrap(), saved);
        let mut changed = request.clone();
        changed.update.backup_time_ns = Some(20);
        assert!(matches!(
            f.catalog.set_attributes(&changed).await,
            Err(CatalogError::Conflict)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn aliases_share_metadata_and_replace_retains_old_tombstone_fd_and_parent_identity() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let old = f.path(&["P1", "alias.bin"]).await;
        f.catalog
            .set_attributes(&set_attrs(
                &f,
                &old,
                AttributeUpdate {
                    mode: Some(0o640),
                    birth_time_ns: Some(5),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        f.catalog
            .set_xattr(&xattr(
                &f,
                &old,
                "com.apple.FinderInfo",
                vec![0xa5; 32],
                XattrPolicy::Create,
            ))
            .await
            .unwrap();
        // Realizing a later alias must not initialize over an existing inode's metadata.
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(alias.file_id, old.file_id);
        assert_eq!(
            attrs(&f, &old).await.attributes,
            attrs(&f, &alias).await.attributes
        );
        assert_eq!(attrs(&f, &alias).await.attributes.link_count, 2);
        assert_eq!(
            f.catalog
                .get_xattr(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    "com.apple.FinderInfo"
                )
                .await
                .unwrap(),
            vec![0xa5; 32]
        );
        let temporary = f.path(&["save.tmp"]).await;
        f.catalog
            .set_attributes(&set_attrs(
                &f,
                &temporary,
                AttributeUpdate {
                    mode: Some(0o600),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let parent = f.path(&["P1"]).await;
        f.catalog
            .set_attributes(&set_attrs(
                &f,
                &parent,
                AttributeUpdate {
                    modify_time_ns: Some(1),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let active = ActiveEntries::new(8).unwrap();
        let fd = active.retain(old.clone()).unwrap().open_file().unwrap();
        let mut reader = f.cas.open_reader(&fd.file().hash).unwrap();
        let renamed = f
            .catalog
            .rename(
                &f.store,
                &RenameEntry {
                    operation_id: id(),
                    mount_id: f.config.mount_id.clone(),
                    source: temporary.stamp(),
                    destination_parent: old.parent,
                    name: old.name.clone(),
                    replace: Some(old.stamp()),
                },
            )
            .await
            .unwrap();
        let deleted = attrs(&f, &old).await;
        assert!(!deleted.entry.present);
        assert_eq!(deleted.entry.file_id, old.file_id);
        assert_eq!(deleted.parent_file_id, parent.file_id);
        assert_eq!(deleted.attributes.mode, 0o640);
        assert_eq!(deleted.attributes.birth_time_ns, 5);
        assert_eq!(deleted.attributes.link_count, 1);
        assert_eq!(attrs(&f, &alias).await.attributes, deleted.attributes);
        assert_eq!(attrs(&f, &renamed.entry).await.attributes.mode, 0o600);
        assert!(attrs(&f, &parent).await.attributes.modify_time_ns > 1);
        assert!(matches!(
            f.catalog
                .get_xattr(
                    &f.config.mount_id,
                    renamed.entry.occurrence_id,
                    "com.apple.FinderInfo"
                )
                .await,
            Err(CatalogError::NoAttribute)
        ));
        assert_eq!(&reader.read_at(0, fd.file().size).unwrap()[..], OLD);
        assert_eq!(fd.entry().file_id, old.file_id);
        f.catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: f.config.mount_id.clone(),
                    expected: alias.stamp(),
                },
            )
            .await
            .unwrap();
        assert_eq!(attrs(&f, &old).await.attributes.link_count, 0);
        assert_eq!(
            f.catalog
                .get_xattr(
                    &f.config.mount_id,
                    old.occurrence_id,
                    "com.apple.FinderInfo"
                )
                .await
                .unwrap(),
            vec![0xa5; 32]
        );
        assert_eq!(&reader.read_at(0, fd.file().size).unwrap()[..], OLD);
        active.begin_close();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), active.close())
                .await
                .is_err()
        );
        drop(reader);
        fd.finish(Ok(())).unwrap();
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        let f = reopen(f).await;
        assert!(!attrs(&f, &old).await.entry.present);
        assert_eq!(attrs(&f, &old).await.attributes.mode, 0o640);
        assert_eq!(
            f.path(&["P1", "alias.bin"]).await.file_id,
            temporary.file_id
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn attribute_failure_rolls_back_and_cross_connection_patches_preserve_other_fields() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let value = f.path(&["P1", "alias.bin"]).await;
        let request = set_attrs(
            &f,
            &value,
            AttributeUpdate {
                mode: Some(0o600),
                flags: Some(0x8000),
                ..Default::default()
            },
        );
        let before = attrs(&f, &value).await;
        reject_receipt(&f, Some(&request.operation_id)).await;
        assert!(matches!(
            f.catalog.set_attributes(&request).await,
            Err(CatalogError::Database(_))
        ));
        assert_eq!(attrs(&f, &value).await, before);
        assert_eq!(row_count(&f, entities::receipt::Entity).await, 0);
        reject_receipt(&f, None).await;
        let saved = f.catalog.set_attributes(&request).await.unwrap();
        let other = Store::open(&f.url).await.unwrap();
        let other_catalog = CatalogStore::open(&other).await.unwrap();
        let patch = set_attrs(
            &f,
            &value,
            AttributeUpdate {
                access_time_ns: Some(37),
                ..Default::default()
            },
        );
        let patch2 = set_attrs(
            &f,
            &value,
            AttributeUpdate {
                backup_time_ns: Some(41),
                ..Default::default()
            },
        );
        let (a, b) = tokio::join!(
            f.catalog.set_attributes(&patch),
            other_catalog.set_attributes(&patch2)
        );
        assert!(a.unwrap().revision > saved.revision);
        assert!(b.unwrap().revision > saved.revision);
        let after = attrs(&f, &value).await;
        assert_eq!(after.attributes.mode, 0o600);
        assert_eq!(after.attributes.flags, 0x8000);
        assert_eq!(after.attributes.access_time_ns, 37);
        assert_eq!(after.attributes.backup_time_ns, 41);
        assert_eq!(after.entry, value);
        // A replay is its recorded older snapshot, never old values carrying a
        // newly sampled revision. The native host must preserve this ordering.
        assert_eq!(f.catalog.set_attributes(&request).await.unwrap(), saved);
        assert_eq!(attrs(&f, &value).await, after);
        drop(other_catalog);
        other.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_lookup_observes_parent_child_and_attributes_in_one_snapshot() {
    let fixture = configured(100).await;
    let mount = &fixture.config.mount_id;
    let root = fixture.path(&[]).await;
    let parent = fixture.path(&["P1"]).await;
    let file = fixture.path(&["P1", "alias.bin"]).await;
    let expected = attrs(&fixture, &file).await;
    let lookup = |directory: &Entry, name: &'static str| {
        fixture.catalog.lookup_native(
            mount,
            directory.occurrence_id,
            directory.native_incarnation,
            name,
            |_| Ok(false),
        )
    };
    assert_eq!(
        lookup(&parent, ".").await.unwrap(),
        attrs(&fixture, &parent).await
    );
    assert_eq!(
        lookup(&parent, "..").await.unwrap(),
        attrs(&fixture, &root).await
    );
    assert_eq!(
        lookup(&root, "..").await.unwrap(),
        attrs(&fixture, &root).await
    );
    for missing in ["missing", ".weft-publish-missing"] {
        assert!(matches!(
            lookup(&parent, missing).await,
            Err(CatalogError::NotFound)
        ));
    }
    assert!(matches!(
        lookup(&parent, "bad/name").await,
        Err(CatalogError::Invalid)
    ));
    assert!(matches!(
        lookup(&file, ".").await,
        Err(CatalogError::NotDirectory)
    ));
    assert!(matches!(
        fixture
            .catalog
            .lookup_native(mount, parent.occurrence_id, 0, ".", |_| Ok(false))
            .await,
        Err(CatalogError::StaleNative)
    ));
    assert!(matches!(
        fixture
            .catalog
            .lookup_native(
                mount,
                parent.occurrence_id,
                file.native_incarnation,
                ".",
                |_| Ok(false)
            )
            .await,
        Err(CatalogError::NotFound)
    ));

    let writer = Store::open_existing(&fixture.url).await.unwrap();
    let writer_catalog = CatalogStore::open(&writer).await.unwrap();
    let remove = UnlinkEntry {
        operation_id: id(),
        mount_id: mount.clone(),
        expected: file.stamp(),
    };
    let found = fixture
        .catalog
        .lookup_native(
            mount,
            parent.occurrence_id,
            parent.native_incarnation,
            "alias.bin",
            |directory| {
                assert_eq!(*directory, parent);
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current()
                        .block_on(writer_catalog.unlink(&writer, &remove))
                })
                .unwrap();
                Ok(false)
            },
        )
        .await
        .unwrap();
    assert_eq!(found, expected);
    assert!(matches!(
        lookup(&parent, "alias.bin").await,
        Err(CatalogError::NotFound)
    ));
    drop(writer_catalog);
    writer.close().await.unwrap();
    fixture.close().await;
}
