use super::*;

#[tokio::test]
async fn reserved_prefix_uses_the_same_reversible_nfc_tilde_and_suffix_namespace() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let parent = f.path(&["P1"]).await;
        let operation = id();
        let internal = temporary_name(&operation, TemporarySlot::Single).unwrap();
        let raw_names = [
            internal.clone(),
            format!(".weft-publish~-{operation}"),
            format!("{internal}~literal"),
            ".weft-publish-é".into(),
            ".weft-publish-e\u{301}".into(),
            format!(".weft-publish-{}~end", "界".repeat(100)),
        ];
        let mutations: Vec<_> = raw_names
            .iter()
            .enumerate()
            .map(|(n, name)| {
                link(
                    &format!("reserved-{n}"),
                    reference(&parent.canonical_item_id),
                    reference(&f.items["old"]),
                    name,
                )
            })
            .collect();
        let created = f.mutate(&mutations).await;
        let mut displayed = std::collections::BTreeSet::new();
        for (n, _) in raw_names.iter().enumerate() {
            let edge = &created.created_edges[&format!("reserved-{n}")];
            let desired = f
                .catalog
                .desired(&f.config.mount_id, parent.occurrence_id, edge)
                .await
                .unwrap()
                .unwrap();
            assert!(desired.name.len() <= MAX_NAME_BYTES);
            assert!(!desired.name.starts_with(".weft-publish-"));
            assert!(displayed.insert(desired.name.clone()));
            let actual = f
                .catalog
                .lookup(&f.config.mount_id, parent.occurrence_id, &desired.name)
                .await
                .unwrap();
            assert_eq!(actual.entry_id.as_deref(), Some(edge.as_str()));
            if n == 0 {
                assert_eq!(desired.name, format!(".weft-publish~-{operation}"));
            }
            if n == 1 {
                assert_eq!(desired.name, format!(".weft-publish~~-{operation}"));
            }
        }
        assert_eq!(
            temporary_operation(&internal),
            Some((operation.clone(), TemporarySlot::Single))
        );
        assert!(temporary_operation(&format!("{internal}/child")).is_none());
        assert!(temporary_operation(".weft-publish-not-a-uuid").is_none());
        for slot in [TemporarySlot::New, TemporarySlot::Old] {
            let name = temporary_name(&operation, slot).unwrap();
            assert_eq!(temporary_operation(&name), Some((operation.clone(), slot)));
            assert!(temporary_operation(&format!("{name}-old")).is_none());
            let raw = f
                .mutate(&[link(
                    "slot",
                    reference(&parent.canonical_item_id),
                    reference(&f.items["old"]),
                    &name,
                )])
                .await;
            let desired = f
                .catalog
                .desired(
                    &f.config.mount_id,
                    parent.occurrence_id,
                    &raw.created_edges["slot"],
                )
                .await
                .unwrap()
                .unwrap();
            assert!(!desired.name.starts_with(".weft-publish-"));
            assert_eq!(
                f.catalog
                    .lookup(&f.config.mount_id, parent.occurrence_id, &desired.name)
                    .await
                    .unwrap()
                    .entry_id
                    .as_deref(),
                Some(raw.created_edges["slot"].as_str())
            );
        }
        assert!(temporary_operation(&format!(".weft-publish~-{operation}")).is_none());
        assert!(normalize_name(&internal).is_err());
        let extra = f
            .mutate(&[link(
                "planned",
                reference(&parent.canonical_item_id),
                reference(&f.items["new"]),
                "new.bin",
            )])
            .await;
        let mut plan = put_plan(
            &f,
            parent.occurrence_id,
            &extra.created_edges["planned"],
            None,
            None,
        )
        .await;
        plan.operation_id = operation;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        assert_eq!(stage.temporary.name, internal);
        assert!(matches!(
            f.catalog
                .lookup(&plan.mount_id, parent.occurrence_id, &internal)
                .await,
            Err(CatalogError::NotFound)
        ));
        let literal = f
            .catalog
            .lookup(
                &plan.mount_id,
                parent.occurrence_id,
                &format!(".weft-publish~-{}", plan.operation_id),
            )
            .await
            .unwrap();
        let rename = RenameEntry {
            operation_id: id(),
            mount_id: plan.mount_id.clone(),
            source: literal.stamp(),
            destination_parent: parent.occurrence_id,
            name: internal.clone(),
            replace: None,
        };
        assert!(matches!(
            f.catalog.rename(&f.store, &rename).await,
            Err(CatalogError::Invalid)
        ));
        let disk = f.dir.path().join(&internal);
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&disk)
            .unwrap();
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        assert_ne!(
            literal.occurrence_id,
            materialized.entry.unwrap().occurrence_id
        );
        assert_eq!(
            f.catalog
                .lookup(&plan.mount_id, parent.occurrence_id, &literal.name)
                .await
                .unwrap(),
            literal
        );
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .lookup(&plan.mount_id, parent.occurrence_id, &literal.name)
                .await
                .unwrap(),
            literal
        );
        std::fs::remove_file(&disk).unwrap();
        callback(
            &f,
            &plan,
            &PublicationCallback::RevertRemove {
                file_id: stage.temporary.file_id,
                native_incarnation: stage.temporary.native_incarnation,
                parent: stage.temporary.parent,
                name: internal,
            },
        )
        .await;
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn only_real_page_marks_empty_directories_observed_and_published_children_stay_lazy() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let made = f
            .mutate(&[
                create("empty", ItemContentKind::Metadata, None),
                create("unvisited", ItemContentKind::Metadata, None),
                create("nested", ItemContentKind::Metadata, None),
                link("empty", reference(&f.items["root"]), temp("empty"), "Empty"),
                link(
                    "unvisited",
                    reference(&f.items["root"]),
                    temp("unvisited"),
                    "Unvisited",
                ),
                link("nested", temp("unvisited"), temp("nested"), "Nested"),
            ])
            .await;
        let empty = f.path(&["Empty"]).await;
        let mount = &f.config.mount_id;
        assert_eq!(
            f.catalog
                .observed_directories(mount, OccurrenceId(0), 128)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            f.catalog
                .realized_children(mount, empty.occurrence_id, OccurrenceId(0), 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            f.catalog
                .observed_directories(mount, OccurrenceId(0), 128)
                .await
                .unwrap()
                .len(),
            1
        );
        let page = f
            .catalog
            .page(mount, empty.occurrence_id, "", 1)
            .await
            .unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
        let observed = f
            .catalog
            .observed_directories(mount, OccurrenceId(0), 128)
            .await
            .unwrap();
        assert_eq!(
            observed.iter().map(|e| e.occurrence_id).collect::<Vec<_>>(),
            vec![OccurrenceId::ROOT, empty.occurrence_id]
        );
        let plan = put_plan(
            &f,
            OccurrenceId::ROOT,
            &made.created_edges["unvisited"],
            None,
            None,
        )
        .await;
        let stage = f.catalog.prepare_staged(&plan).await.unwrap();
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir(&disk).unwrap();
        std::fs::create_dir(disk.join(&stage.temporary.name)).unwrap();
        let materialized = callback(&f, &plan, &create_operand(&stage.temporary)).await;
        std::fs::rename(disk.join(&stage.temporary.name), disk.join("Unvisited")).unwrap();
        let applied = callback(
            &f,
            &plan,
            &rename_operand(
                &materialized.staging.temporary,
                OccurrenceId::ROOT,
                "Unvisited",
                None,
            ),
        )
        .await
        .entry
        .unwrap();
        assert!(
            f.catalog
                .realized_children(mount, applied.occurrence_id, OccurrenceId(0), 128)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            f.catalog
                .applied_lookup(mount, applied.occurrence_id, "Nested")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            f.catalog
                .occurrence(mount, applied.occurrence_id, &made.created_edges["nested"])
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.catalog
                .observed_directories(mount, OccurrenceId(0), 128)
                .await
                .unwrap(),
            observed
        );
        let f = reopen(f).await;
        let new_edge = f
            .mutate(&[link(
                "late",
                reference(&empty.canonical_item_id),
                reference(&f.items["old"]),
                "late.bin",
            )])
            .await
            .created_edges["late"]
            .clone();
        assert!(
            f.catalog
                .desired(&f.config.mount_id, empty.occurrence_id, &new_edge)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            f.catalog
                .applied_lookup(&f.config.mount_id, empty.occurrence_id, "late.bin")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.catalog
                .observed_directories(&f.config.mount_id, OccurrenceId(0), 128)
                .await
                .unwrap(),
            observed
        );
        assert_eq!(
            f.catalog
                .page(&f.config.mount_id, empty.occurrence_id, "", 128)
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
        assert!(matches!(
            f.catalog
                .observed_directories(&f.config.mount_id, OccurrenceId(0), 129)
                .await,
            Err(CatalogError::Invalid)
        ));
        assert!(matches!(
            f.catalog
                .realized_children(&f.config.mount_id, empty.occurrence_id, OccurrenceId(0), 0)
                .await,
            Err(CatalogError::Invalid)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ancestor_hidden_barrier_survives_reopen_and_removes_only_realized_postorder_paths() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let parent = f.path(&["P1"]).await;
        let shared = f.path(&["P1", "Shared"]).await;
        let media = f.path(&["P1", "Shared", "media.bin"]).await;
        let alias = f.path(&["P1", "alias.bin"]).await;
        let other = f.path(&["P2", "Shared", "media.bin"]).await;
        let mut reader = f.cas.open_reader(&f.old.hash).unwrap();
        let disk = f.dir.path().join("namespace");
        std::fs::create_dir(&disk).unwrap();
        std::fs::create_dir(disk.join("P1")).unwrap();
        std::fs::create_dir(disk.join("P1/Shared")).unwrap();
        std::fs::write(disk.join("P1/Shared/media.bin"), OLD).unwrap();
        std::fs::hard_link(disk.join("P1/Shared/media.bin"), disk.join("P1/alias.bin")).unwrap();
        f.mutate(&[
            ItemMutation::Unlink {
                edge_id: parent.entry_id.clone().unwrap(),
            },
            link(
                "late",
                reference(&shared.canonical_item_id),
                reference(&f.items["new"]),
                "late.bin",
            ),
        ])
        .await;
        let child_plan = f
            .plan(PublicationChange::Remove {
                expected: media.stamp(),
            })
            .await;
        assert!(matches!(
            f.catalog.prepare_staged(&child_plan).await,
            Err(CatalogError::Conflict)
        ));
        let parent_plan = f
            .plan(PublicationChange::Remove {
                expected: parent.stamp(),
            })
            .await;
        let parent_stage = f.catalog.prepare_staged(&parent_plan).await.unwrap();
        let store = Store::open(&f.url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        let (lookup, page) = tokio::join!(
            catalog.lookup(&f.config.mount_id, shared.occurrence_id, "late.bin"),
            f.catalog
                .page(&f.config.mount_id, shared.occurrence_id, "", 128),
        );
        assert!(matches!(lookup, Err(CatalogError::NotFound)));
        assert_eq!(page.unwrap().entries, vec![media.clone()]);
        assert!(
            f.catalog
                .applied_lookup(&f.config.mount_id, shared.occurrence_id, "late.bin")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.catalog
                .realized_children(&f.config.mount_id, parent.occurrence_id, OccurrenceId(0), 1)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            f.path(&["P2", "Shared", "late.bin"]).await.file,
            Some(f.new.clone())
        );
        drop(catalog);
        store.close().await.unwrap();
        let f = reopen(f).await;
        assert_eq!(
            f.catalog
                .staging(&parent_plan.mount_id, &parent_plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            parent_stage
        );
        assert!(matches!(
            f.catalog
                .lookup(&f.config.mount_id, shared.occurrence_id, "self")
                .await,
            Err(CatalogError::NotFound)
        ));
        let shared_plan = f
            .plan(PublicationChange::Remove {
                expected: shared.stamp(),
            })
            .await;
        let shared_stage = f.catalog.prepare_staged(&shared_plan).await.unwrap();
        assert!(std::fs::remove_dir(disk.join("P1/Shared")).is_err());
        assert!(
            f.catalog
                .publication(&shared_plan.mount_id, &shared_plan.operation_id)
                .await
                .unwrap()
                .unwrap()
                .receipt
                .is_none()
        );
        for (entry, folder) in [(&media, disk.join("P1/Shared")), (&alias, disk.join("P1"))] {
            let plan = f
                .plan(PublicationChange::Remove {
                    expected: entry.stamp(),
                })
                .await;
            let stage = f.catalog.prepare_staged(&plan).await.unwrap();
            std::fs::rename(folder.join(&entry.name), folder.join(&stage.temporary.name)).unwrap();
            let moved = callback(
                &f,
                &plan,
                &rename_operand(entry, entry.parent, &stage.temporary.name, None),
            )
            .await;
            std::fs::remove_file(folder.join(&stage.temporary.name)).unwrap();
            let removed = callback(&f, &plan, &remove_operand(&moved.staging.temporary)).await;
            assert!(!removed.entry.unwrap().present);
            assert!(removed.receipt.is_some());
        }
        assert!(
            f.catalog
                .realized_children(
                    &f.config.mount_id,
                    shared.occurrence_id,
                    OccurrenceId(0),
                    128
                )
                .await
                .unwrap()
                .is_empty()
        );
        std::fs::rename(
            disk.join("P1/Shared"),
            disk.join("P1").join(&shared_stage.temporary.name),
        )
        .unwrap();
        let moved = callback(
            &f,
            &shared_plan,
            &rename_operand(&shared, shared.parent, &shared_stage.temporary.name, None),
        )
        .await;
        std::fs::remove_dir(disk.join("P1").join(&shared_stage.temporary.name)).unwrap();
        callback(&f, &shared_plan, &remove_operand(&moved.staging.temporary)).await;
        std::fs::rename(disk.join("P1"), disk.join(&parent_stage.temporary.name)).unwrap();
        let moved = callback(
            &f,
            &parent_plan,
            &rename_operand(&parent, parent.parent, &parent_stage.temporary.name, None),
        )
        .await;
        std::fs::remove_dir(disk.join(&parent_stage.temporary.name)).unwrap();
        callback(&f, &parent_plan, &remove_operand(&moved.staging.temporary)).await;
        assert_eq!(
            f.catalog
                .get(&f.config.mount_id, other.occurrence_id)
                .await
                .unwrap(),
            other
        );
        assert_eq!(&reader.read_at(0, f.old.size).unwrap()[..], OLD);
        assert!(
            f.catalog
                .desired(&f.config.mount_id, other.parent, &f.edges["media"])
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(f.cursor().await, parent_plan.cursor);
        assert!(
            !f.catalog
                .get(&f.config.mount_id, parent.occurrence_id)
                .await
                .unwrap()
                .present
        );
        drop(reader);
        f.close().await;
    })
    .await
    .unwrap();
}
