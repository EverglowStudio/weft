use super::*;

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
        let before = attrs(&f, &entry).await;
        for name in ["", "a\0b"] {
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
