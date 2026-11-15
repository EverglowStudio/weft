use super::*;
use sea_orm::{
    DbBackend, IntoActiveModel, SqliteTransactionMode, Statement, TransactionOptions,
    TransactionTrait,
};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn native_xattr_reads_complete_under_wal_writer_with_bounded_read_only_sql() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let mount = &f.config.mount_id;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        let directory = f.path(&["P1"]).await;
        assert_eq!(entry.file_id, alias.file_id);
        assert_eq!(entry.native_incarnation, alias.native_incarnation);
        let old_value = vec![0, 255, 42];
        let new_value = vec![42, 0, 128];
        for value in [&entry, &directory] {
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    value,
                    "old",
                    old_value.clone(),
                    XattrPolicy::Create,
                ))
                .await
                .unwrap();
        }
        let mut reader = CatalogStore::open(&f.store).await.unwrap();
        let writer = Store::open_existing(&f.url).await.unwrap();
        assert!(f.dir.path().join("catalog.sqlite").is_file());
        for store in [&f.store, &writer] {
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
        // Observe only this reader and its transactions, never fixture/writer SQL.
        // BEGIN/COMMIT are driver operations; the old writer fence is an UPDATE.
        let counts = Arc::new(Mutex::new((0_usize, 0_usize)));
        let observed = counts.clone();
        reader.connection.set_metric_callback(move |info| {
            let mut counts = observed.lock().unwrap();
            match info.statement.sql.split_ascii_whitespace().next() {
                Some("SELECT" | "WITH") => counts.0 += 1,
                _ => counts.1 += 1,
            }
        });
        let check_sql = |limit| {
            let (selects, other) = std::mem::take(&mut *counts.lock().unwrap());
            assert!(
                (1..=limit).contains(&selects),
                "{selects} SELECTs, limit {limit}"
            );
            assert_eq!(other, 0, "native xattr reads must execute no writes");
        };
        let tx = writer
            .connection()
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        // Equal-sized names/values keep the stored byte/count metadata valid.
        assert_eq!(
            entities::xattr::Entity::update_many()
                .col_expr(entities::xattr::Column::Name, Expr::val("new"))
                .col_expr(entities::xattr::Column::Value, Expr::val(new_value.clone()))
                .filter(entities::xattr::Column::MountId.eq(mount))
                .filter(entities::xattr::Column::Name.eq("old"))
                .exec(&tx)
                .await
                .unwrap()
                .rows_affected,
            2,
        );
        // This is a completion guard below the existing five-second busy wait,
        // not a latency threshold. The independent writer stays locked until
        // all pre-commit reads have returned; no sleeps or background release.
        let read_wait = Duration::from_secs(1);
        let mut held = Some(tx);
        for committed in [false, true] {
            if committed {
                held.take().unwrap().commit().await.unwrap();
            }
            let (key, missing, expected) = if committed {
                ("new", "old", &new_value)
            } else {
                ("old", "new", &old_value)
            };
            for (value, limit) in [(&entry, 10), (&alias, 10), (&directory, 8)] {
                assert_eq!(
                    tokio::time::timeout(
                        read_wait,
                        reader.get_xattr_native(
                            mount,
                            value.occurrence_id,
                            value.native_incarnation,
                            key
                        ),
                    )
                    .await
                    .expect("get must complete before the writer is released")
                    .unwrap(),
                    *expected,
                );
                check_sql(limit);
                assert_eq!(
                    tokio::time::timeout(
                        read_wait,
                        reader.list_xattrs_native(
                            mount,
                            value.occurrence_id,
                            value.native_incarnation
                        ),
                    )
                    .await
                    .expect("list must complete before the writer is released")
                    .unwrap(),
                    [key],
                );
                check_sql(limit);
                assert!(matches!(
                    tokio::time::timeout(
                        read_wait,
                        reader.get_xattr_native(
                            mount,
                            value.occurrence_id,
                            value.native_incarnation,
                            missing
                        ),
                    )
                    .await
                    .unwrap(),
                    Err(CatalogError::NoAttribute)
                ));
                check_sql(limit);
            }
            // A real occurrence paired with another inode's identity cannot
            // redirect to that inode's otherwise-present xattr.
            for error in [
                tokio::time::timeout(
                    read_wait,
                    reader.get_xattr_native(
                        mount,
                        entry.occurrence_id,
                        directory.native_incarnation,
                        key,
                    ),
                )
                .await
                .unwrap()
                .unwrap_err(),
                tokio::time::timeout(
                    read_wait,
                    reader.list_xattrs_native(
                        mount,
                        entry.occurrence_id,
                        directory.native_incarnation,
                    ),
                )
                .await
                .unwrap()
                .unwrap_err(),
            ] {
                assert!(matches!(error, CatalogError::NotFound));
            }
            check_sql(20);
        }
        drop(reader);
        writer.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_xattr_reads_validate_config_and_metadata_before_missing_attributes() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let mount = &f.config.mount_id;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let reader = CatalogStore::open(&f.store).await.unwrap();
        let owner = entities::native_mount::Entity::find_by_id(mount.clone())
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        let mut bad_uid = owner.clone();
        bad_uid.uid = -1;
        let mut bad_gid = owner.clone();
        bad_gid.gid = i64::from(u32::MAX);
        for broken in [None, Some(bad_uid), Some(bad_gid)] {
            entities::native_mount::Entity::delete_by_id(mount.clone())
                .exec(f.store.connection())
                .await
                .unwrap();
            if let Some(row) = &broken {
                entities::native_mount::Entity::insert(row.clone().into_active_model())
                    .exec(f.store.connection())
                    .await
                    .unwrap();
            }
            for error in [
                reader
                    .get_xattr_native(
                        mount,
                        entry.occurrence_id,
                        entry.native_incarnation,
                        "missing",
                    )
                    .await
                    .unwrap_err(),
                reader
                    .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                    .await
                    .unwrap_err(),
            ] {
                if broken.is_none() {
                    assert!(matches!(error, CatalogError::Invalid));
                } else {
                    assert!(matches!(error, CatalogError::Schema));
                }
            }
            assert_eq!(
                entities::native_mount::Entity::find_by_id(mount.clone())
                    .one(f.store.connection())
                    .await
                    .unwrap(),
                broken,
                "native reads must not repair config",
            );
        }
        entities::native_mount::Entity::delete_by_id(mount.clone())
            .exec(f.store.connection())
            .await
            .unwrap();
        entities::native_mount::Entity::insert(owner.into_active_model())
            .exec(f.store.connection())
            .await
            .unwrap();

        let metadata = entities::metadata::Entity::find_by_id(1)
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        let mut old_schema = metadata.clone();
        old_schema.schema_version -= 1;
        let mut negative_revision = metadata.clone();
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
            for error in [
                reader
                    .get_xattr_native(
                        mount,
                        entry.occurrence_id,
                        entry.native_incarnation,
                        "missing",
                    )
                    .await
                    .unwrap_err(),
                reader
                    .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                    .await
                    .unwrap_err(),
            ] {
                assert!(matches!(error, CatalogError::Schema));
            }
            assert_eq!(
                entities::metadata::Entity::find_by_id(1)
                    .one(f.store.connection())
                    .await
                    .unwrap(),
                broken,
                "native reads must not repair metadata",
            );
        }
        entities::metadata::Entity::insert(metadata.into_active_model())
            .exec(f.store.connection())
            .await
            .unwrap();
        assert!(matches!(
            reader
                .get_xattr_native(
                    mount,
                    entry.occurrence_id,
                    entry.native_incarnation,
                    "missing"
                )
                .await,
            Err(CatalogError::NoAttribute)
        ));
        assert!(
            reader
                .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                .await
                .unwrap()
                .is_empty()
        );
        drop(reader);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_xattr_reads_reject_oversized_stored_values_and_invalid_stored_names() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let mount = &f.config.mount_id;
        let entry = f.path(&["P1", "alias.bin"]).await;
        f.catalog
            .set_xattr(&xattr(&f, &entry, "key", vec![1], XattrPolicy::Create))
            .await
            .unwrap();
        let key = (mount.clone(), entry.file_id.0 as i64, "key".to_owned());
        let saved = entities::xattr::Entity::find_by_id(key.clone())
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        let mut oversized = saved.clone();
        oversized.value = vec![0; MAX_XATTR_BYTES + 1];
        for row in [oversized, saved.clone()] {
            entities::xattr::Entity::delete_by_id(key.clone())
                .exec(f.store.connection())
                .await
                .unwrap();
            entities::xattr::Entity::insert(row.clone().into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
            let result = f
                .catalog
                .get_xattr_native(mount, entry.occurrence_id, entry.native_incarnation, "key")
                .await;
            if row.value.len() > MAX_XATTR_BYTES {
                assert!(matches!(result, Err(CatalogError::Schema)));
            } else {
                assert_eq!(result.unwrap(), saved.value);
            }
            assert_eq!(
                entities::xattr::Entity::find_by_id(key.clone())
                    .one(f.store.connection())
                    .await
                    .unwrap(),
                Some(row),
            );
        }
        for name in [
            "".to_owned(),
            "a\0b".to_owned(),
            "a".repeat(MAX_XATTR_NAME_BYTES + 1),
        ] {
            let mut broken = saved.clone();
            broken.name = name;
            // Keep the valid key as well, so a successful partial list cannot
            // hide the malformed row or silently normalize its exact bytes.
            entities::xattr::Entity::insert(broken.clone().into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
            assert!(matches!(
                f.catalog
                    .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                    .await,
                Err(CatalogError::Schema)
            ));
            let bad_key = (mount.clone(), entry.file_id.0 as i64, broken.name.clone());
            assert_eq!(
                entities::xattr::Entity::find_by_id(bad_key.clone())
                    .one(f.store.connection())
                    .await
                    .unwrap(),
                Some(broken),
            );
            entities::xattr::Entity::delete_by_id(bad_key)
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        assert_eq!(
            f.catalog
                .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                .await
                .unwrap(),
            ["key"],
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xattrs_preserve_binary_empty_and_exact_unicode_keys_with_native_policies() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let mount = &f.config.mount_id;
        assert!(matches!(
            f.catalog
                .get_xattr(mount, entry.occurrence_id, "missing")
                .await,
            Err(CatalogError::NoAttribute)
        ));
        assert!(matches!(
            f.catalog
                .get_xattr_native(
                    mount,
                    entry.occurrence_id,
                    entry.native_incarnation,
                    "missing"
                )
                .await,
            Err(CatalogError::NoAttribute)
        ));
        for policy in [XattrPolicy::Replace, XattrPolicy::Delete] {
            assert!(matches!(
                f.catalog
                    .set_xattr(&xattr(&f, &entry, "missing", Vec::new(), policy))
                    .await,
                Err(CatalogError::NoAttribute)
            ));
        }
        let empty = xattr(
            &f,
            &entry,
            "com.apple.metadata:empty",
            Vec::new(),
            XattrPolicy::Create,
        );
        f.catalog.set_xattr(&empty).await.unwrap();
        assert_eq!(
            f.catalog
                .get_xattr(mount, entry.occurrence_id, &empty.name)
                .await
                .unwrap(),
            Vec::<u8>::new()
        );
        assert_eq!(
            f.catalog
                .get_xattr_native(
                    mount,
                    entry.occurrence_id,
                    entry.native_incarnation,
                    &empty.name
                )
                .await
                .unwrap(),
            Vec::<u8>::new()
        );
        let mut duplicate = empty.clone();
        duplicate.operation_id = id();
        assert!(matches!(
            f.catalog.set_xattr(&duplicate).await,
            Err(CatalogError::AlreadyExists)
        ));
        let binary = vec![0, 255, 128, 0, 42];
        for name in [
            "com.apple.FinderInfo",
            "com.apple.ResourceFork",
            "é",
            "e\u{301}",
        ] {
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    name,
                    binary.clone(),
                    XattrPolicy::Upsert,
                ))
                .await
                .unwrap();
        }
        let mut expected = vec![
            empty.name.clone(),
            "com.apple.FinderInfo".into(),
            "com.apple.ResourceFork".into(),
            "é".into(),
            "e\u{301}".into(),
        ];
        expected.sort();
        assert_eq!(
            f.catalog
                .list_xattrs(mount, entry.occurrence_id)
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            f.catalog
                .list_xattrs_native(mount, entry.occurrence_id, entry.native_incarnation)
                .await
                .unwrap(),
            expected
        );
        f.catalog
            .set_xattr(&xattr(&f, &entry, "é", vec![7], XattrPolicy::Replace))
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .get_xattr(mount, entry.occurrence_id, "e\u{301}")
                .await
                .unwrap(),
            binary
        );
        assert_eq!(
            f.catalog
                .get_xattr(mount, entry.occurrence_id, "é")
                .await
                .unwrap(),
            vec![7]
        );
        for (name, expected) in [("e\u{301}", binary), ("é", vec![7])] {
            assert_eq!(
                f.catalog
                    .get_xattr_native(mount, entry.occurrence_id, entry.native_incarnation, name)
                    .await
                    .unwrap(),
                expected
            );
        }
        let delete = xattr(&f, &entry, &empty.name, Vec::new(), XattrPolicy::Delete);
        f.catalog.set_xattr(&delete).await.unwrap();
        assert!(
            !f.catalog
                .list_xattrs(mount, entry.occurrence_id)
                .await
                .unwrap()
                .contains(&empty.name)
        );
        assert!(matches!(
            f.catalog
                .get_xattr(mount, entry.occurrence_id, &empty.name)
                .await,
            Err(CatalogError::NoAttribute)
        ));
        assert!(matches!(
            f.catalog
                .get_xattr_native(
                    mount,
                    entry.occurrence_id,
                    entry.native_incarnation,
                    &empty.name
                )
                .await,
            Err(CatalogError::NoAttribute)
        ));
        let before = attrs(&f, &entry).await;
        for name in ["", "a\0b"] {
            assert!(matches!(
                f.catalog
                    .get_xattr_native(mount, entry.occurrence_id, entry.native_incarnation, name)
                    .await,
                Err(CatalogError::Invalid)
            ));
            assert!(matches!(
                f.catalog
                    .set_xattr(&xattr(&f, &entry, name, vec![], XattrPolicy::Upsert))
                    .await,
                Err(CatalogError::Invalid)
            ));
        }
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(&f, &entry, "é", vec![1], XattrPolicy::Delete))
                .await,
            Err(CatalogError::Invalid)
        ));
        assert_eq!(attrs(&f, &entry).await, before);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xattr_name_value_and_key_count_limits_are_exact_and_shared_by_aliases() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        let alias = f.path(&["P2", "Shared", "media.bin"]).await;
        let key = format!("{}a", "é".repeat(127));
        assert_eq!(key.len(), MAX_XATTR_NAME_BYTES);
        f.catalog
            .set_xattr(&xattr(
                &f,
                &entry,
                &key,
                vec![0xff; MAX_XATTR_BYTES],
                XattrPolicy::Create,
            ))
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .get_xattr(&f.config.mount_id, alias.occurrence_id, &key)
                .await
                .unwrap(),
            vec![0xff; MAX_XATTR_BYTES]
        );
        assert_eq!(
            f.catalog
                .get_xattr_native(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    alias.native_incarnation,
                    &key
                )
                .await
                .unwrap(),
            vec![0xff; MAX_XATTR_BYTES]
        );
        assert!(matches!(
            f.catalog
                .get_xattr_native(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    alias.native_incarnation,
                    &format!("{key}b")
                )
                .await,
            Err(CatalogError::NameTooLong)
        ));
        let before = attrs(&f, &entry).await;
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    &format!("{key}b"),
                    vec![],
                    XattrPolicy::Create
                ))
                .await,
            Err(CatalogError::NameTooLong)
        ));
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    &key,
                    vec![0; MAX_XATTR_BYTES + 1],
                    XattrPolicy::Replace
                ))
                .await,
            Err(CatalogError::AttributeTooLarge)
        ));
        assert_eq!(attrs(&f, &entry).await, before);
        for n in 1..MAX_XATTR_NAMES {
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    &format!("name-{n:03}"),
                    vec![],
                    XattrPolicy::Create,
                ))
                .await
                .unwrap();
        }
        let names = f
            .catalog
            .list_xattrs(&f.config.mount_id, alias.occurrence_id)
            .await
            .unwrap();
        assert_eq!(names.len(), MAX_XATTR_NAMES);
        assert!(names.iter().map(|n| n.len() + 1).sum::<usize>() <= 32 * 1024);
        assert_eq!(
            f.catalog
                .list_xattrs_native(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    alias.native_incarnation
                )
                .await
                .unwrap(),
            names
        );
        let overflow_key = (
            f.config.mount_id.clone(),
            entry.file_id.0 as i64,
            "stored-overflow".to_owned(),
        );
        entities::xattr::Entity::insert(
            entities::xattr::Model {
                mount_id: overflow_key.0.clone(),
                file_id: overflow_key.1,
                name: overflow_key.2.clone(),
                value: vec![],
            }
            .into_active_model(),
        )
        .exec(f.store.connection())
        .await
        .unwrap();
        assert!(matches!(
            f.catalog
                .list_xattrs_native(
                    &f.config.mount_id,
                    alias.occurrence_id,
                    alias.native_incarnation
                )
                .await,
            Err(CatalogError::Schema)
        ));
        entities::xattr::Entity::delete_by_id(overflow_key)
            .exec(f.store.connection())
            .await
            .unwrap();
        let before = attrs(&f, &entry).await;
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(&f, &alias, "overflow", vec![], XattrPolicy::Upsert))
                .await,
            Err(CatalogError::Capacity)
        ));
        assert_eq!(attrs(&f, &entry).await, before);
        f.catalog
            .set_xattr(&xattr(
                &f,
                &alias,
                "name-001",
                vec![3],
                XattrPolicy::Replace,
            ))
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .list_xattrs(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap()
                .len(),
            MAX_XATTR_NAMES
        );
        f.catalog
            .set_xattr(&xattr(&f, &entry, "name-002", vec![], XattrPolicy::Delete))
            .await
            .unwrap();
        f.catalog
            .set_xattr(&xattr(
                &f,
                &alias,
                "freed-slot",
                vec![],
                XattrPolicy::Create,
            ))
            .await
            .unwrap();
        assert_eq!(
            f.catalog
                .list_xattrs(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap()
                .len(),
            MAX_XATTR_NAMES
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xattr_aggregate_includes_names_and_replacement_delete_release_exact_budget() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let entry = f.path(&["save.tmp"]).await;
        for name in ["a", "b", "c"] {
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    name,
                    vec![1; MAX_XATTR_BYTES],
                    XattrPolicy::Create,
                ))
                .await
                .unwrap();
        }
        let last = MAX_XATTR_BYTES - 8; // Four one-byte names plus four NULs.
        f.catalog
            .set_xattr(&xattr(&f, &entry, "d", vec![2; last], XattrPolicy::Create))
            .await
            .unwrap();
        let stored = entities::attributes::Entity::find_by_id((
            f.config.mount_id.clone(),
            entry.file_id.0 as i64,
        ))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
        assert_eq!(stored.xattr_bytes, MAX_XATTR_TOTAL_BYTES as i64);
        assert_eq!(stored.xattr_count, 4);
        let before = attrs(&f, &entry).await;
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(
                    &f,
                    &entry,
                    "d",
                    vec![3; last + 1],
                    XattrPolicy::Replace
                ))
                .await,
            Err(CatalogError::Capacity)
        ));
        assert!(matches!(
            f.catalog
                .set_xattr(&xattr(&f, &entry, "e", vec![], XattrPolicy::Create))
                .await,
            Err(CatalogError::Capacity)
        ));
        assert_eq!(attrs(&f, &entry).await, before);
        assert_eq!(
            f.catalog
                .get_xattr(&f.config.mount_id, entry.occurrence_id, "d")
                .await
                .unwrap(),
            vec![2; last]
        );
        f.catalog
            .set_xattr(&xattr(
                &f,
                &entry,
                "a",
                vec![4; MAX_XATTR_BYTES],
                XattrPolicy::Replace,
            ))
            .await
            .unwrap();
        f.catalog
            .set_xattr(&xattr(&f, &entry, "c", vec![], XattrPolicy::Delete))
            .await
            .unwrap();
        f.catalog
            .set_xattr(&xattr(
                &f,
                &entry,
                "e",
                vec![5; MAX_XATTR_BYTES],
                XattrPolicy::Create,
            ))
            .await
            .unwrap();
        let f = reopen(f).await;
        let stored = entities::attributes::Entity::find_by_id((
            f.config.mount_id.clone(),
            entry.file_id.0 as i64,
        ))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
        assert_eq!(stored.xattr_bytes, MAX_XATTR_TOTAL_BYTES as i64);
        assert_eq!(stored.xattr_count, 4);
        assert_eq!(
            f.catalog
                .list_xattrs(&f.config.mount_id, entry.occurrence_id)
                .await
                .unwrap(),
            ["a", "b", "d", "e"]
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xattr_late_failure_reverts_bytes_counters_time_and_receipt_then_replays_after_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let entry = f.path(&["P1", "alias.bin"]).await;
        f.catalog
            .set_xattr(&xattr(
                &f,
                &entry,
                "com.apple.ResourceFork",
                vec![9],
                XattrPolicy::Create,
            ))
            .await
            .unwrap();
        let request = xattr(
            &f,
            &entry,
            "com.apple.ResourceFork",
            vec![0xff; MAX_XATTR_BYTES],
            XattrPolicy::Replace,
        );
        let before = attrs(&f, &entry).await;
        let row = entities::attributes::Entity::find_by_id((
            f.config.mount_id.clone(),
            entry.file_id.0 as i64,
        ))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
        reject_receipt(&f, Some(&request.operation_id)).await;
        assert!(matches!(
            f.catalog.set_xattr(&request).await,
            Err(CatalogError::Database(_))
        ));
        assert_eq!(attrs(&f, &entry).await, before);
        assert_eq!(
            entities::attributes::Entity::find_by_id((
                f.config.mount_id.clone(),
                entry.file_id.0 as i64
            ))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap(),
            row
        );
        assert_eq!(
            f.catalog
                .get_xattr(&f.config.mount_id, entry.occurrence_id, &request.name)
                .await
                .unwrap(),
            vec![9]
        );
        assert_eq!(row_count(&f, entities::receipt::Entity).await, 0);
        reject_receipt(&f, None).await;
        let saved = f.catalog.set_xattr(&request).await.unwrap();
        let receipt = entities::receipt::Entity::find()
            .filter(entities::receipt::Column::OperationId.eq(&request.operation_id))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert!(receipt.payload.len() < 1024);
        let f = reopen(f).await;
        assert_eq!(f.catalog.set_xattr(&request).await.unwrap(), saved);
        assert_eq!(attrs(&f, &entry).await, saved);
        assert_eq!(
            f.catalog
                .get_xattr(&f.config.mount_id, entry.occurrence_id, &request.name)
                .await
                .unwrap(),
            request.value
        );
        let mut changed = request.clone();
        changed.value[0] = 0;
        assert!(matches!(
            f.catalog.set_xattr(&changed).await,
            Err(CatalogError::Conflict)
        ));
        let mut different_operation = set_attrs(&f, &entry, AttributeUpdate::default());
        different_operation.operation_id = request.operation_id.clone();
        assert!(matches!(
            f.catalog.set_attributes(&different_operation).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(attrs(&f, &entry).await, saved);
        f.close().await;
    })
    .await
    .unwrap();
}
