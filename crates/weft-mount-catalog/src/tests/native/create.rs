use super::*;
use sea_orm::sea_query::{Alias, Query};

async fn graph_rows(f: &Fixture) -> Vec<i64> {
    let mut counts = Vec::new();
    for table in ["weft_item", "weft_item_edge", "weft_item_local_file"] {
        let query = Query::select()
            .expr_as(Expr::val(1).count(), Alias::new("count"))
            .from(Alias::new(table))
            .to_owned();
        counts.push(
            f.store
                .connection()
                .query_one(&query)
                .await
                .unwrap()
                .unwrap()
                .try_get("", "count")
                .unwrap(),
        );
    }
    counts
}

#[tokio::test]
async fn durable_empty_create_and_mkdir_replay_lost_ack_after_reopen() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let empty = empty_file(&f);
        let mut directory = create_request(&f, OccurrenceId::ROOT, "New Folder", None);
        directory.attributes = AttributeUpdate {
            mode: Some(0o750),
            flags: Some(0x8000),
            birth_time_ns: Some(42),
            ..Default::default()
        };
        let parent = f.catalog.create(&f.store, &directory).await.unwrap();
        assert_eq!(parent.entry.kind, EntryKind::Directory);
        assert!(parent.entry.file.is_none());
        let canonical = f
            .store
            .item_get(&f.config.space, &parent.entry.canonical_item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(canonical.summary.kind, ItemContentKind::Metadata);
        assert_eq!(canonical.summary.types, [DIRECTORY_TYPE]);
        let mut request = create_request(
            &f,
            parent.entry.occurrence_id,
            "Untitled.txt",
            Some(empty.clone()),
        );
        request.attributes.mode = Some(0o600);
        let receipt = f.catalog.create(&f.store, &request).await.unwrap();
        assert_eq!(receipt.entry.file, Some(empty.clone()));
        let canonical = f
            .store
            .item_get(&f.config.space, &receipt.entry.canonical_item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(canonical.summary.kind, ItemContentKind::File);
        assert_eq!(canonical.summary.types, ["weft:file"]);
        assert_ne!(receipt.entry.file_id, parent.entry.file_id);
        assert_eq!(f.path(&["New Folder", "Untitled.txt"]).await, receipt.entry);
        let fact = f
            .store
            .item_local_file(&f.config.space, &receipt.entry.canonical_item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fact.hash, empty.hash);
        assert_eq!(fact.status, LocalFileStatus::Ready);
        assert_eq!(fact.verified_bytes, 0);
        assert_eq!(f.cas.open_reader(&empty.hash).unwrap().manifest().size, 0);
        let value = attrs(&f, &receipt.entry).await;
        assert_eq!(value.parent_file_id, parent.entry.file_id);
        assert_eq!(value.attributes.mode, 0o600);
        assert_eq!((value.attributes.uid, value.attributes.gid), (UID, GID));
        assert_eq!(value.attributes.link_count, 1);
        let directory_attrs = attrs(&f, &parent.entry).await;
        assert_eq!(directory_attrs.attributes.flags, 0x8000);
        assert_eq!(directory_attrs.attributes.birth_time_ns, 42);
        let head = f.cursor().await;
        let count = graph_rows(&f).await;
        let f = reopen(f).await;
        // The caller lost both replies, but neither retry creates another graph
        // node, inode, Ready fact or version of its metadata.
        assert_eq!(
            f.catalog.create(&f.store, &directory).await.unwrap(),
            parent
        );
        assert_eq!(f.catalog.create(&f.store, &request).await.unwrap(), receipt);
        assert_eq!(attrs(&f, &receipt.entry).await, value);
        assert_eq!(f.cursor().await, head);
        assert_eq!(graph_rows(&f).await, count);
        let mut different = request.clone();
        different.attributes.mode = Some(0o644);
        assert!(matches!(
            f.catalog.create(&f.store, &different).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(f.cas.pin_count(&empty.hash).unwrap(), 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn create_late_sql_failure_and_capacity_roll_back_graph_ready_ids_and_metadata() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let request = create_request(&f, OccurrenceId::ROOT, "atomic.bin", Some(empty_file(&f)));
        let root = f.path(&[]).await;
        let before_attrs = attrs(&f, &root).await;
        let before_head = f.cursor().await;
        let before_rows = graph_rows(&f).await;
        let before_mount = entities::mount::Entity::find_by_id(f.config.mount_id.clone())
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        let native_rows = row_count(&f, entities::attributes::Entity).await;
        reject_receipt(&f, Some(&request.operation_id)).await;
        let error = f.catalog.create(&f.store, &request).await.unwrap_err();
        assert!(matches!(error, CatalogError::Database(_)));
        assert!(std::error::Error::source(&error).is_some());
        assert_eq!(attrs(&f, &root).await, before_attrs);
        assert_eq!(f.cursor().await, before_head);
        assert_eq!(graph_rows(&f).await, before_rows);
        assert_eq!(
            row_count(&f, entities::attributes::Entity).await,
            native_rows
        );
        assert_eq!(
            entities::mount::Entity::find_by_id(f.config.mount_id.clone())
                .one(f.store.connection())
                .await
                .unwrap()
                .unwrap(),
            before_mount
        );
        assert!(
            f.catalog
                .applied_lookup(&f.config.mount_id, OccurrenceId::ROOT, "atomic.bin")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(row_count(&f, entities::receipt::Entity).await, 0);
        reject_receipt(&f, None).await;
        let committed = f.catalog.create(&f.store, &request).await.unwrap();
        assert_eq!(
            committed.entry.occurrence_id.0,
            before_mount.next_occurrence_id as u64
        );
        f.close().await;

        let f = configured(1).await; // Root already consumes the only slot.
        let request = create_request(&f, OccurrenceId::ROOT, "full.bin", Some(empty_file(&f)));
        let head = f.cursor().await;
        let rows = graph_rows(&f).await;
        assert!(matches!(
            f.catalog.create(&f.store, &request).await,
            Err(CatalogError::Capacity)
        ));
        assert_eq!(f.cursor().await, head);
        assert_eq!(graph_rows(&f).await, rows);
        assert_eq!(row_count(&f, entities::receipt::Entity).await, 0);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn create_exact_names_reject_unseen_occupants_and_preserve_nfc_tilde_binding() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let head = f.cursor().await;
        let occupied = create_request(&f, OccurrenceId::ROOT, "P1", None);
        assert!(matches!(
            f.catalog.create(&f.store, &occupied).await,
            Err(CatalogError::AlreadyExists)
        ));
        assert_eq!(row_count(&f, entities::entry::Entity).await, 1);
        assert_eq!(f.cursor().await, head);
        let request = create_request(&f, OccurrenceId::ROOT, "not-empty.bin", Some(f.old.clone()));
        assert!(matches!(
            f.catalog.create(&f.store, &request).await,
            Err(CatalogError::Invalid)
        ));
        let mut request = create_request(&f, OccurrenceId::ROOT, "no-symlink-create", None);
        request.kind = EntryKind::CycleLink;
        assert!(matches!(
            f.catalog.create(&f.store, &request).await,
            Err(CatalogError::Unsupported)
        ));
        for name in [".weft-publish-user", ".", "..", "bad/name", "bad\0name"] {
            let request = create_request(&f, OccurrenceId::ROOT, name, None);
            assert!(matches!(
                f.catalog.create(&f.store, &request).await,
                Err(CatalogError::Invalid)
            ));
        }
        for (input, expected) in [
            ("Cafe\u{301}", "Café"),
            ("draft~literal", "draft~literal"),
            (".weft-publish~-user", ".weft-publish~-user"),
        ] {
            let request = create_request(&f, OccurrenceId::ROOT, input, None);
            let receipt = f.catalog.create(&f.store, &request).await.unwrap();
            assert_eq!(receipt.entry.name, expected);
            assert_eq!(f.path(&[input]).await, receipt.entry);
            let other = create_request(&f, OccurrenceId::ROOT, expected, None);
            assert!(matches!(
                f.catalog.create(&f.store, &other).await,
                Err(CatalogError::AlreadyExists)
            ));
        }
        // A graph name using the reserved prefix is already displayed at this
        // escaped path even before catalog realization; create cannot shadow it.
        f.mutate(&[
            create("remote", ItemContentKind::Metadata, None),
            link(
                "remote-edge",
                reference(&f.items["root"]),
                temp("remote"),
                ".weft-publish-remote",
            ),
        ])
        .await;
        let request = create_request(&f, OccurrenceId::ROOT, ".weft-publish~-remote", None);
        assert!(matches!(
            f.catalog.create(&f.store, &request).await,
            Err(CatalogError::AlreadyExists)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn independent_store_creates_serialize_duplicate_operations_and_path_competition() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let other = Store::open(&f.url).await.unwrap();
        let catalog = CatalogStore::open(&other).await.unwrap();
        let request = create_request(&f, OccurrenceId::ROOT, "same-command", None);
        let (a, b) = tokio::join!(
            f.catalog.create(&f.store, &request),
            catalog.create(&other, &request)
        );
        let a = a.unwrap();
        assert_eq!(a, b.unwrap());
        assert_eq!(row_count(&f, entities::entry::Entity).await, 2);
        let a = create_request(&f, OccurrenceId::ROOT, "one-path", None);
        let b = create_request(&f, OccurrenceId::ROOT, "one-path", None);
        let (a, b) = tokio::join!(f.catalog.create(&f.store, &a), catalog.create(&other, &b));
        match (a, b) {
            (Ok(_), Err(CatalogError::AlreadyExists))
            | (Err(CatalogError::AlreadyExists), Ok(_)) => {}
            other => panic!("one path must have exactly one successful creator: {other:?}"),
        }
        assert_eq!(row_count(&f, entities::entry::Entity).await, 3);
        assert_eq!(row_count(&f, entities::receipt::Entity).await, 2);
        drop(catalog);
        other.close().await.unwrap();
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ordinary_create_cannot_enter_materialized_publication_directory() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        let desired = f
            .catalog
            .desired(&f.config.mount_id, OccurrenceId::ROOT, &f.edges["p1"])
            .await
            .unwrap()
            .unwrap();
        let plan = f
            .plan(PublicationChange::Put {
                expected: None,
                desired,
                replace: None,
            })
            .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let disk = f.dir.path().join(&stage.temporary.name);
        std::fs::create_dir(&disk).unwrap();
        let stage = f
            .catalog
            .publication_callback(
                &f.config.mount_id,
                &plan.operation_id,
                &PublicationCallback::Create {
                    parent: stage.temporary.parent,
                    name: stage.temporary.name.clone(),
                    kind: stage.temporary.kind,
                    link_target: None,
                },
            )
            .await
            .unwrap()
            .staging;
        let f = reopen(f).await;
        let request = create_request(&f, stage.temporary.occurrence_id, "must-not-exist", None);
        let before = graph_rows(&f).await;
        let head = f.cursor().await;
        assert!(matches!(
            f.catalog.create(&f.store, &request).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(graph_rows(&f).await, before);
        assert_eq!(f.cursor().await, head);
        assert_eq!(std::fs::read_dir(&disk).unwrap().count(), 0);
        std::fs::remove_dir(&disk).unwrap();
        let reversed = f
            .catalog
            .publication_callback(
                &f.config.mount_id,
                &plan.operation_id,
                &PublicationCallback::RevertRemove {
                    file_id: stage.temporary.file_id,
                    native_incarnation: stage.temporary.native_incarnation,
                    parent: stage.temporary.parent,
                    name: stage.temporary.name,
                },
            )
            .await
            .unwrap();
        assert_eq!(reversed.staging.phase, PublicationStagePhase::Reverted);
        assert!(reversed.receipt.is_none());
        assert!(
            !f.catalog
                .attributes(&f.config.mount_id, reversed.staging.temporary.occurrence_id)
                .await
                .unwrap()
                .entry
                .present
        );
        assert_eq!(
            f.catalog
                .pending(&f.config.mount_id, "", 128)
                .await
                .unwrap()
                .len(),
            1
        );
        f.close().await;
    })
    .await
    .unwrap();
}
