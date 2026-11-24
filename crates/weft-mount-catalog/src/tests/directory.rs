use super::*;
use sea_orm::{
    Statement,
    sea_query::{ExplainStatement, SqliteQueryBuilder},
};
use std::collections::BTreeSet;

async fn assert_unseen_parent_index(f: &Fixture) {
    let db = f.store.connection();
    let mount = sql::mount(db, &f.config.mount_id).await.unwrap();
    let parent = sql::entry(db, &f.config.mount_id, OccurrenceId::ROOT)
        .await
        .unwrap();
    // Explain the actual lazy-directory SQL, including anti-joins and ordering,
    // for both the first page and a UUID keyset continuation. No timing oracle.
    for after in ["", f.edges["p1"].as_str()] {
        let query =
            graph::unseen_query(db.get_database_backend(), &mount, &parent, after, 8).unwrap();
        let (query, values) = ExplainStatement::new()
            .statement(query)
            .query_plan()
            .build(SqliteQueryBuilder);
        let plan = db
            .query_all_raw(Statement::from_sql_and_values(
                db.get_database_backend(),
                query,
                values.0,
            ))
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.try_get::<String>("", "detail").unwrap())
            .collect::<Vec<_>>();
        assert!(
            plan.iter().any(|detail| {
                detail.starts_with("SEARCH e ")
                    && detail.contains("weft_mount_graph_id")
                    && ["space_id=?", "parent_key=?", "relation_id=?", "alive=?"]
                        .iter()
                        .all(|constraint| detail.contains(constraint))
            }),
            "directory traversal must constrain the parent endpoint: {plan:?}"
        );
    }
}

#[tokio::test]
async fn metadata_roles_and_relations_bound_the_filesystem_namespace() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let made = f
            .mutate(&[
                ItemMutation::Create {
                    temp_id: "person".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["sample:person".into()],
                    title: "Person".into(),
                    properties: BTreeMap::new(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "authored".into(),
                    parent: reference(&f.items["root"]),
                    child: reference(&f.items["old"]),
                    relation: "sample:authored".into(),
                    types: vec!["sample:assertion".into()],
                    name: "P1".into(),
                    properties: BTreeMap::new(),
                    order: ItemOrderTarget::End,
                },
                link(
                    "person-entry",
                    reference(&f.items["root"]),
                    temp("person"),
                    "Person",
                ),
            ])
            .await;
        assert_unseen_parent_index(&f).await;
        // A semantic edge with the same display name cannot cause a directory-name suffix.
        assert_eq!(f.path(&["P1"]).await.canonical_item_id, f.items["p1"]);
        let page = f
            .catalog
            .page(&f.config.mount_id, OccurrenceId::ROOT, "", 8)
            .await
            .unwrap();
        let names: BTreeSet<_> = page
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        assert_eq!(names, BTreeSet::from(["P1", "P2", "save.tmp"]));
        assert!(matches!(
            f.catalog
                .lookup(&f.config.mount_id, OccurrenceId::ROOT, "Person")
                .await,
            Err(CatalogError::NotFound)
        ));
        let config = MountConfig {
            mount_id: id(),
            root_item_id: made.created_items["person"].clone(),
            ..f.config.clone()
        };
        assert!(matches!(
            f.catalog.create_mount(&config).await,
            Err(CatalogError::NotDirectory)
        ));
        f.mutate(&[ItemMutation::AddType {
            item: reference(&made.created_items["person"]),
            type_id: DIRECTORY_TYPE.into(),
        }])
        .await;
        assert_eq!(
            f.catalog.create_mount(&config).await.unwrap().kind,
            EntryKind::Directory
        );
        assert_eq!(f.path(&["Person"]).await.kind, EntryKind::Directory);
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn multi_parent_directories_have_distinct_occurrences_and_cycles_are_links() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let a = f.path(&["P1", "Shared"]).await;
        let b = f.path(&["P2", "Shared"]).await;
        assert_eq!(a.canonical_item_id, b.canonical_item_id);
        assert_ne!(a.occurrence_id, b.occurrence_id);
        assert_ne!(a.file_id, b.file_id);
        for directory in [&a, &b] {
            let up = f
                .catalog
                .lookup(&f.config.mount_id, directory.occurrence_id, "..")
                .await
                .unwrap();
            assert_eq!(up.occurrence_id, directory.parent);
            let cycle = f
                .catalog
                .lookup(&f.config.mount_id, directory.occurrence_id, "loop")
                .await
                .unwrap();
            assert_eq!(cycle.kind, EntryKind::CycleLink);
            assert_eq!(cycle.link_target.as_deref(), Some("../.."));
            assert!(matches!(
                f.catalog
                    .page(&f.config.mount_id, cycle.occurrence_id, "", 8)
                    .await,
                Err(CatalogError::NotDirectory)
            ));
            let own = f
                .catalog
                .lookup(&f.config.mount_id, directory.occurrence_id, "self")
                .await
                .unwrap();
            assert_eq!(own.link_target.as_deref(), Some("."));
        }
        let first = f.path(&["P1", "Shared", "media.bin"]).await;
        let second = f.path(&["P2", "Shared", "media.bin"]).await;
        let alias = f.path(&["P1", "alias.bin"]).await;
        assert_ne!(first.occurrence_id, second.occurrence_id);
        assert_eq!(first.file_id, second.file_id);
        assert_eq!(first.file_id, alias.file_id);
        assert_eq!(first.file, second.file);
        let cycle = f.path(&["P1", "Shared", "loop"]).await;
        f.catalog
            .unlink(
                &f.store,
                &UnlinkEntry {
                    operation_id: id(),
                    mount_id: f.config.mount_id.clone(),
                    expected: cycle.stamp(),
                },
            )
            .await
            .unwrap();
        assert!(
            f.store
                .item_get(&f.config.space, &f.items["root"])
                .await
                .unwrap()
                .unwrap()
                .summary
                .alive
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn nfc_conflicts_suffix_literal_names_and_long_utf8_roundtrip() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let parent = f.items["p2"].clone();
        let long = "字".repeat(200);
        f.mutate(&[
            link(
                "composed",
                reference(&parent),
                reference(&f.items["old"]),
                "é",
            ),
            link(
                "decomposed",
                reference(&parent),
                reference(&f.items["old"]),
                "e\u{301}",
            ),
            link(
                "literal",
                reference(&parent),
                reference(&f.items["old"]),
                "é~01234567",
            ),
            link(
                "long",
                reference(&parent),
                reference(&f.items["old"]),
                &long,
            ),
        ])
        .await;
        let directory = f.path(&["P2"]).await;
        let page = f
            .catalog
            .page(&f.config.mount_id, directory.occurrence_id, "", 8)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 5);
        let names: BTreeSet<_> = page.entries.iter().map(|row| row.name.clone()).collect();
        assert_eq!(names.len(), page.entries.len());
        assert!(names.contains("é~~01234567"));
        assert_eq!(
            names
                .iter()
                .filter(|name| name.starts_with("é~") && !name.starts_with("é~~"))
                .count(),
            2
        );
        for entry in &page.entries {
            assert!(entry.name.len() <= MAX_NAME_BYTES);
            assert_eq!(
                f.catalog
                    .lookup(&f.config.mount_id, directory.occurrence_id, &entry.name)
                    .await
                    .unwrap(),
                *entry
            );
        }
        assert_eq!(
            f.catalog
                .page(&f.config.mount_id, directory.occurrence_id, "", 8)
                .await
                .unwrap(),
            page
        );
        // Resolve the same graph names before enumeration in a second mount,
        // reversing materialization order. Suffixes cannot depend on visit order.
        let second = MountConfig {
            mount_id: id(),
            ..f.config.clone()
        };
        f.catalog.create_mount(&second).await.unwrap();
        let second_parent = f
            .catalog
            .lookup(&second.mount_id, OccurrenceId::ROOT, "P2")
            .await
            .unwrap();
        for entry in page.entries.iter().rev() {
            let resolved = f
                .catalog
                .lookup(&second.mount_id, second_parent.occurrence_id, &entry.name)
                .await
                .unwrap();
            assert_eq!(resolved.entry_id, entry.entry_id);
            assert_eq!(resolved.name, entry.name);
            assert_eq!(resolved.canonical_item_id, entry.canonical_item_id);
        }
        for bad in ["", ".", "..", "a/b", "a\0b"] {
            assert!(normalize_name(bad).is_err());
        }
        let config = f.config.clone();
        let remembered = page.entries;
        let url = f.url.clone();
        drop(f.catalog);
        f.store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        let catalog = CatalogStore::open(&store).await.unwrap();
        assert_eq!(
            catalog
                .page(&config.mount_id, directory.occurrence_id, "", 8)
                .await
                .unwrap()
                .entries,
            remembered
        );
        drop(catalog);
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rename_move_preserve_identity_and_unlink_only_the_requested_edge() {
    tokio::time::timeout(WAIT, async {
        let f = Fixture::open(100).await;
        let shared = f.path(&["P1", "Shared"]).await;
        let child = f.path(&["P1", "Shared", "media.bin"]).await;
        let request = RenameEntry {
            operation_id: id(),
            mount_id: f.config.mount_id.clone(),
            source: shared.stamp(),
            destination_parent: OccurrenceId::ROOT,
            name: "Moved".into(),
            replace: None,
        };
        let receipt = f.catalog.rename(&f.store, &request).await.unwrap();
        assert_eq!(receipt.entry.occurrence_id, shared.occurrence_id);
        assert_eq!(receipt.entry.file_id, shared.file_id);
        assert_eq!(receipt.entry.entry_id, shared.entry_id);
        assert_eq!(
            f.path(&["Moved", "media.bin"]).await.occurrence_id,
            child.occurrence_id
        );
        assert_eq!(
            f.catalog
                .lookup(&f.config.mount_id, shared.occurrence_id, "..")
                .await
                .unwrap()
                .occurrence_id,
            OccurrenceId::ROOT
        );
        assert_eq!(
            f.path(&["P2", "Shared"]).await.canonical_item_id,
            shared.canonical_item_id
        );
        let before_retry = f.cursor().await;
        assert_eq!(f.catalog.rename(&f.store, &request).await.unwrap(), receipt);
        assert_eq!(f.cursor().await, before_retry);
        assert!(matches!(
            f.catalog
                .unlink(
                    &f.store,
                    &UnlinkEntry {
                        operation_id: id(),
                        mount_id: f.config.mount_id.clone(),
                        expected: receipt.entry.stamp()
                    }
                )
                .await,
            Err(CatalogError::NotEmpty)
        ));
        let alias = f.path(&["P1", "alias.bin"]).await;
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
        let other = f.path(&["P2", "Shared", "media.bin"]).await;
        assert_eq!(other.file_id, alias.file_id);
        assert!(
            f.store
                .item_get(&f.config.space, &alias.canonical_item_id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .alive
        );
        assert!(
            !f.catalog
                .get(&f.config.mount_id, alias.occurrence_id)
                .await
                .unwrap()
                .present
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn large_directory_uses_keysets_with_bounded_realized_and_active_entries() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let f = Fixture::open(5000).await;
        let mut expected = BTreeSet::new();
        // More than one real `weft-storage` Entry shard. Each mutation remains a bounded batch.
        for start in (0..4097).step_by(128) {
            let end = Ord::min(start + 128, 4097);
            let ops: Vec<_> = (start..end)
                .map(|n| {
                    link(
                        &format!("edge-{n}"),
                        reference(&f.items["root"]),
                        reference(&f.items["old"]),
                        &format!("file-{n:05}"),
                    )
                })
                .collect();
            expected.extend(f.mutate(&ops).await.created_edges.into_values());
        }
        expected.extend([
            f.edges["p1"].clone(),
            f.edges["p2"].clone(),
            f.edges["temporary"].clone(),
        ]);
        assert_eq!(
            entities::entry::Entity::find()
                .count(f.store.connection())
                .await
                .unwrap(),
            1
        );
        let active = ActiveEntries::new(2).unwrap();
        let mut seen = BTreeSet::new();
        let mut after = String::new();
        let mut pages = 0;
        loop {
            let page = f
                .catalog
                .page(&f.config.mount_id, OccurrenceId::ROOT, &after, 31)
                .await
                .unwrap();
            assert!(page.entries.len() <= 31);
            assert_eq!(active.stats().entries, 0);
            let one = active.retain(page.entries[0].clone()).unwrap();
            let two = active.retain(page.entries[1].clone()).unwrap();
            if page.entries.len() > 2 {
                assert!(matches!(
                    active.retain(page.entries[2].clone()),
                    Err(CatalogError::Capacity)
                ));
            }
            drop(one);
            drop(two);
            assert_eq!(active.stats().entries, 0);
            for row in page.entries {
                assert!(seen.insert(row.entry_id.unwrap()));
            }
            pages += 1;
            assert_eq!(
                entities::entry::Entity::find()
                    .count(f.store.connection())
                    .await
                    .unwrap(),
                seen.len() as u64 + 1
            );
            if !page.has_more {
                break;
            }
            assert_ne!(after, page.through);
            after = page.through;
        }
        assert_eq!(seen, expected);
        assert!(pages > 128);
        assert_eq!(active.stats().peak_entries, 2);
        active.close().await.unwrap();
        assert_eq!(active.stats().leases, 0);
        let config = MountConfig {
            mount_id: id(),
            max_realized_entries: 3,
            ..f.config.clone()
        };
        f.catalog.create_mount(&config).await.unwrap();
        assert!(matches!(
            f.catalog
                .page(&config.mount_id, OccurrenceId::ROOT, "", 4)
                .await,
            Err(CatalogError::Capacity)
        ));
        assert_eq!(
            f.catalog
                .realized(&config.mount_id, None, None, OccurrenceId(0), 8)
                .await
                .unwrap()
                .len(),
            1
        );
        let smaller = f
            .catalog
            .page(&config.mount_id, OccurrenceId::ROOT, "", 2)
            .await
            .unwrap();
        assert_eq!(smaller.entries.len(), 2);
        assert!(
            f.catalog
                .page(&config.mount_id, OccurrenceId::ROOT, &smaller.through, 1)
                .await
                .is_err()
        );
        let p1 = f.path(&["P1"]).await;
        assert!(matches!(
            f.catalog
                .page(&f.config.mount_id, p1.occurrence_id, &after, 31)
                .await,
            Err(CatalogError::Invalid)
        ));
        f.close().await;
    })
    .await
    .unwrap();
}
