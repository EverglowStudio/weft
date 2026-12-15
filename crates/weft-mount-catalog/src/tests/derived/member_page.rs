use super::*;
use crate::entities::vfs_entry;
use sea_orm::{
    ConnectionTrait, DbBackend, QueryOrder, QuerySelect, QueryTrait, Statement,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::collections::BTreeSet;
use std::sync::Mutex;

struct Aliases {
    file: ItemFile,
    canonical: String,
    conflicting: bool,
}

#[tokio::test]
async fn materialized_page_preserves_sparse_keys_text_and_admission_error_order() {
    use vfs_entry::Column as V;
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let (_, root) = f.prepare(&f.request(&id(), false)).await;
    f.install(root.clone()).await;
    let anchor = f
        .catalog
        .applied_lookup(mount, root.parent, &root.name)
        .await
        .unwrap()
        .unwrap();
    let parent = anchor.occurrence_id;
    let entries = f
        .catalog
        .page(mount, parent, "", MAX_PAGE)
        .await
        .unwrap()
        .entries;
    assert_eq!(entries.len(), 2);
    let update = |entry: &Entry| {
        vfs_entry::Entity::update_many()
            .filter(V::MountId.eq(mount))
            .filter(V::ChildInode.eq(entry.occurrence_id.0 as i64))
    };
    let name = "first\nsecond\t\"quoted\"";
    update(&entries[0])
        .col_expr(V::SortOrder, Expr::val(17_i64))
        .col_expr(V::Name, Expr::val(name))
        .exec(f.store.connection())
        .await
        .unwrap();
    update(&entries[1])
        .col_expr(V::SortOrder, Expr::val(i64::MAX))
        .exec(f.store.connection())
        .await
        .unwrap();
    let first = f.catalog.page(mount, parent, "", 1).await.unwrap();
    assert!(first.has_more);
    assert_eq!(first.entries[0].name, name);
    let last = f
        .catalog
        .page(mount, parent, &first.through, 1)
        .await
        .unwrap();
    assert!(!last.has_more);
    assert_eq!(last.entries, entries[1..]);

    update(&entries[1])
        .col_expr(V::MediaType, Expr::val(vec![0xff_u8]))
        .exec(f.store.connection())
        .await
        .unwrap();
    // The lookahead key is inspected without decoding its payload.
    assert_eq!(f.catalog.page(mount, parent, "", 1).await.unwrap(), first);
    assert!(matches!(
        f.catalog.page(mount, parent, &first.through, 1).await,
        Err(CatalogError::Database(_))
    ));
    assert!(matches!(
        f.catalog
            .page_with_generation(mount, parent, "", 2, Some("stale"))
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    update(&entries[0])
        .col_expr(V::LinkCount, Expr::val(0_i64))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert!(matches!(
        f.catalog.page(mount, parent, "", 2).await,
        Err(CatalogError::Schema)
    ));
    f.close().await;
}

impl DerivedNamespace for Aliases {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }
    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        _: &'a str,
        _: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let entries = if directory == &binding.plan.root {
                ["first", "second"]
                    .map(|name| DerivedEntry {
                        name: name.into(),
                        identity: name.as_bytes().into(),
                        target: DerivedTarget::Directory(DerivedDirectory {
                            key: name.as_bytes().into(),
                        }),
                        mtime_ns: None,
                    })
                    .to_vec()
            } else {
                let mut file = self.file.clone();
                if self.conflicting && directory.key == b"second" {
                    file.size += 1;
                }
                let name = if directory.key == b"first" {
                    "one.bin"
                } else {
                    "two.bin"
                };
                vec![DerivedEntry {
                    name: name.into(),
                    identity: name.as_bytes().into(),
                    target: DerivedTarget::File {
                        canonical_item_id: self.canonical.clone(),
                        file,
                    },
                    mtime_ns: None,
                }]
            };
            Ok(DerivedPage {
                entries,
                through: String::new(),
                has_more: false,
            })
        })
    }
}

async fn explain(
    catalog: &CatalogStore,
    select: &sea_orm::Select<vfs_entry::Entity>,
) -> Vec<String> {
    let sql = select.build(DbBackend::Sqlite);
    let plan = Statement::from_sql_and_values(
        DbBackend::Sqlite,
        format!("EXPLAIN QUERY PLAN {}", sql.sql),
        sql.values.unwrap().0,
    );
    catalog
        .connection
        .query_all_raw(plan)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get("", "detail").unwrap())
        .collect()
}

#[tokio::test]
async fn sealed_aliases_share_exact_bytes_and_identity_with_distinct_parents_and_names() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(Aliases {
            file: f.old.clone(),
            canonical: f.items["old"].clone(),
            conflicting: false,
        })));
    let (g, root) = f.prepare(&request).await;
    f.install(root.clone()).await;
    let public = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dirs = f
        .catalog
        .page(&mount, public.occurrence_id, "", MAX_PAGE)
        .await
        .unwrap()
        .entries;
    let mut files = Vec::new();
    let mut shared_metadata = Vec::new();
    for (dir, name) in dirs.iter().zip(["one.bin", "two.bin"]) {
        assert_eq!(
            f.catalog
                .lookup(&mount, dir.occurrence_id, "..")
                .await
                .unwrap()
                .occurrence_id,
            public.occurrence_id
        );
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let attrs = f
            .catalog
            .attributes_native(&mount, entry.occurrence_id, entry.native_incarnation)
            .await
            .unwrap();
        assert_eq!(attrs.parent_file_id, dir.file_id);
        assert_eq!(attrs.attributes.link_count, 2);
        shared_metadata.push((attrs.attributes, attrs.revision));
        assert_eq!(entry.file.as_ref(), Some(&f.old));
        let row = vfs_entry::Entity::find_by_id((mount.clone(), entry.occurrence_id.0 as i64))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert!(row.item_key.is_some());
        files.push(entry);
    }
    assert_eq!(shared_metadata[0], shared_metadata[1]);
    assert_ne!(files[0].occurrence_id, files[1].occurrence_id);
    assert_eq!(
        (files[0].file_id, files[0].native_incarnation),
        (files[1].file_id, files[1].native_incarnation)
    );
    assert_eq!(
        f.catalog
            .held_derived_inputs(&mount, &[files[1].occurrence_id])
            .await
            .unwrap(),
        [g.binding.generation_id].into()
    );

    // Exercise the public root as well as a directory and a file. All are
    // served from the materialization, including bulk Finder attributes.
    let mut reader = f.catalog.clone();
    reader.set_metric_callback(|metric| {
        let statement = &metric.statement.sql;
        for table in [
            "weft_mount_attributes",
            "weft_mount_incarnation",
            "weft_mount_entry",
            "weft_item",
        ] {
            assert!(
                !statement.contains(&format!("\"{table}\"")),
                "materialized read touched {table}"
            );
        }
    });
    for entry in [&public, &dirs[0], &files[0]] {
        reader
            .attributes_native(&mount, entry.occurrence_id, entry.native_incarnation)
            .await
            .unwrap();
    }
    let keys =
        [&public, &dirs[0], &files[0]].map(|entry| (entry.occurrence_id, entry.native_incarnation));
    reader.attributes_native_page(&mount, &keys).await.unwrap();
    reader
        .lookup(&mount, public.occurrence_id, &dirs[0].name)
        .await
        .unwrap();
    reader
        .page(&mount, public.occurrence_id, "", 128)
        .await
        .unwrap();
    drop(reader);

    let sequence = root.root.occurrence_id.0 as i64;
    let lookup =
        crate::derived::read::scoped_children(&mount, sequence, dirs[0].occurrence_id.0 as i64)
            .filter(vfs_entry::Column::Name.eq("one.bin"));
    let page =
        crate::derived::read::scoped_children(&mount, sequence, dirs[0].occurrence_id.0 as i64)
            .filter(vfs_entry::Column::SortOrder.gt(-1))
            .order_by_asc(vfs_entry::Column::SortOrder)
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(129);
    let attr = vfs_entry::Entity::find_by_id((mount.clone(), files[0].occurrence_id.0 as i64));
    for (label, query, index) in [
        ("lookup", lookup, "weft_mount_vfs_lookup"),
        ("readdir", page, "weft_mount_vfs_readdir"),
        ("getattr", attr, "sqlite_autoindex_weft_mount_vfs_entry_1"),
    ] {
        let plan = explain(&f.catalog, &query).await;
        eprintln!("vfs {label} {plan:?}");
        // This is a warmed single-table probe in one read transaction. The
        // normal host and product latencies include their own additional work.
        let tx = f.catalog.attribute_read_snapshot().await.unwrap();
        let statement = query.build(DbBackend::Sqlite);
        let mut micros = Vec::with_capacity(101);
        for _ in 0..101 {
            let begin = std::time::Instant::now();
            let rows = tx.query_all_raw(statement.clone()).await.unwrap();
            let elapsed = begin.elapsed();
            assert_eq!(rows.len(), 1);
            micros.push(elapsed.as_nanos() as f64 / 1000.0);
        }
        tx.commit().await.unwrap();
        micros.remove(0);
        micros.sort_by(f64::total_cmp);
        eprintln!(
            "vfs {label} 100 single-row SQL samples in microseconds p50={:.3} p95={:.3}",
            micros[49], micros[94]
        );
        assert_eq!(plan.len(), 1);
        assert!(
            plan[0].starts_with("SEARCH ") && plan[0].contains(index),
            "{plan:?}"
        );
    }

    let before = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();
    let candidate = f.catalog.begin_derived(&mount, &request).await.unwrap();
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(Aliases {
            file: f.old.clone(),
            canonical: f.items["old"].clone(),
            conflicting: true,
        })));
    assert!(matches!(
        f.catalog
            .complete_derived(&mount, &candidate.binding, &request.plan)
            .await,
        Err(CatalogError::Conflict)
    ));
    let rejected = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.gt(root.root.occurrence_id.0 as i64))
        .all(f.store.connection())
        .await
        .unwrap();
    assert_eq!(rejected.len(), 2);
    assert!(
        rejected.iter().all(|row| row.kind == 1),
        "both conflicting sibling pages roll back"
    );
    f.retire(&candidate.binding.generation_id).await;
    let after = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();
    assert_eq!(after.realized_entries, before.realized_entries);
    assert!(after.next_occurrence_id > before.next_occurrence_id);
    assert_eq!(
        f.catalog
            .lookup(&mount, dirs[0].occurrence_id, "one.bin")
            .await
            .unwrap(),
        files[0]
    );
    f.close().await;
}

#[tokio::test]
async fn changed_source_head_fails_before_publication_and_discards_partial_candidate() {
    let f = Materialized::open().await;
    let request = f.request(&id(), false);
    let candidate = f
        .catalog
        .begin_derived(&f.config.mount_id, &request)
        .await
        .unwrap();
    f.mutate(&[create("change", ItemContentKind::File, Some(f.new.clone()))])
        .await;
    let error = f
        .catalog
        .complete_derived(&f.config.mount_id, &candidate.binding, &request.plan)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CatalogError::StaleDirectory | CatalogError::Item(ItemError::StaleVersion)
    ));
    f.retire(&candidate.binding.generation_id).await;
    assert!(
        f.catalog
            .derived_generations(&f.config.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    f.close().await;
}

struct ManyAliases {
    canonical: String,
    file: ItemFile,
    count: u32,
}
impl DerivedNamespace for ManyAliases {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }
    fn page<'a>(
        &'a self,
        _: &'a DerivedBinding,
        _: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let first: u32 = if after.is_empty() {
                0
            } else {
                after.parse().unwrap()
            };
            let end = std::cmp::min(first + limit, self.count);
            Ok(DerivedPage {
                entries: (first..end)
                    .map(|n| DerivedEntry {
                        identity: n.to_le_bytes().into(),
                        name: format!("alias-{n}"),
                        target: DerivedTarget::File {
                            canonical_item_id: self.canonical.clone(),
                            file: self.file.clone(),
                        },
                        mtime_ns: None,
                    })
                    .collect(),
                through: end.to_string(),
                has_more: end < self.count,
            })
        })
    }
}

#[tokio::test]
async fn released_files_protect_gc_until_the_last_bounded_prune() {
    let mut f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let request = f.request(&id(), false);
    let batch = crate::derived::PRUNE_BATCH;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ManyAliases {
            canonical: f.items["old"].clone(),
            file: f.old.clone(),
            count: batch as u32 + 1,
        })));
    let before = crate::sql::mount(f.store.connection(), mount)
        .await
        .unwrap();
    let (candidate, _) = f.prepare(&request).await;
    f.mutate(&[ItemMutation::Delete {
        item: reference(&f.items["old"]),
    }])
    .await;
    f.catalog
        .release_derived(mount, &candidate.binding.generation_id)
        .await
        .unwrap();
    let prep = crate::sql::mount(f.store.connection(), mount)
        .await
        .unwrap();
    assert_eq!(
        prep.realized_entries - before.realized_entries,
        (batch + 2) as i64
    );
    for expected_left in [2, 0] {
        let tx = f.catalog.begin().await.unwrap();
        assert!(
            CatalogStore::derived_file_in_use(&tx, &f.old.hash)
                .await
                .unwrap()
        );
        assert!(
            !CatalogStore::derived_file_in_use(&tx, &f.new.hash)
                .await
                .unwrap()
        );
        tx.commit().await.unwrap();
        assert!(f.catalog.prune_derived(mount).await.unwrap());
        let current = crate::sql::mount(f.store.connection(), mount)
            .await
            .unwrap();
        assert_eq!(
            current.realized_entries - before.realized_entries,
            expected_left
        );
        assert_eq!(current.next_occurrence_id, prep.next_occurrence_id);
    }
    let tx = f.catalog.begin().await.unwrap();
    assert!(
        !CatalogStore::derived_file_in_use(&tx, &f.old.hash)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn unchanged_head_and_reused_sibling_survive_reopen_with_exact_alias_links() {
    struct PartialAliases(Aliases);
    impl DerivedNamespace for PartialAliases {
        fn prepare<'a>(
            &'a self,
            p: &'a DerivedPlan,
            i: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            self.0.prepare(p, i)
        }
        fn page<'a>(
            &'a self,
            b: &'a DerivedBinding,
            d: &'a DerivedDirectory,
            a: &'a str,
            l: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            assert_ne!(
                d.key, b"second",
                "the clean subtree must be copied from the old generation"
            );
            self.0.page(b, d, a, l)
        }
    }
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let aliases = || Aliases {
        file: f.old.clone(),
        canonical: f.items["old"].clone(),
        conflicting: false,
    };
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(aliases())));
    let (first, root) = f.prepare(&request).await;
    f.install(root.clone()).await;
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(f.items["old"].clone()),
        title: "first edit".into(),
    }])
    .await;
    let target = f.catalog.derived_input(&f.config.space).await.unwrap();
    assert!(
        f.catalog
            .advance_derived_unchanged(&mount, &first.binding, &target, &first.binding.plan)
            .await
            .unwrap()
    );
    assert!(
        !f.catalog
            .advance_derived_unchanged(&mount, &first.binding, &target, &first.binding.plan)
            .await
            .unwrap()
    );
    let mut f = f.reopen().await;
    let current = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(current.binding.input, target);
    assert_eq!(current.binding.generation_id, first.binding.generation_id);
    assert_eq!(
        f.catalog
            .generation_root(&mount, &current.binding.generation_id)
            .await
            .unwrap(),
        root
    );
    let partial = PartialAliases(Aliases {
        file: f.old.clone(),
        canonical: f.items["old"].clone(),
        conflicting: false,
    });
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(partial)));
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(f.items["old"].clone()),
        title: "second edit".into(),
    }])
    .await;
    let next = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirt = [request.plan.root.key.clone(), b"first".to_vec()].into();
    let root = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &next.binding,
            &next.binding.plan,
            Some((&current.binding, &dirt)),
        )
        .await
        .unwrap();
    assert_eq!(root.nodes, 4);
    f.install(root.clone()).await;
    let f = f.reopen().await;
    let root = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let mut versions = Vec::new();
    for (directory, name) in [("first", "one.bin"), ("second", "two.bin")] {
        let dir = f
            .catalog
            .lookup(&mount, root.occurrence_id, directory)
            .await
            .unwrap();
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let attr = f
            .catalog
            .attributes_native(&mount, entry.occurrence_id, entry.native_incarnation)
            .await
            .unwrap();
        assert_eq!(attr.attributes.link_count, 2);
        assert_eq!(attr.parent_file_id, dir.file_id);
        versions.push((
            entry.file_id,
            entry.native_incarnation,
            attr.attributes.modify_time_ns,
        ));
    }
    assert_eq!(versions[0], versions[1]);
    f.close().await;
}

#[tokio::test]
async fn partial_refresh_updates_single_file_bytes_with_new_incarnation() {
    struct SingleFile {
        canonical: String,
        file: ItemFile,
    }
    impl DerivedNamespace for SingleFile {
        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            _: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            Box::pin(async move { Ok(plan.clone()) })
        }
        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            directory: &'a DerivedDirectory,
            _: &'a str,
            _: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async move {
                assert_eq!(directory, &binding.plan.root);
                Ok(DerivedPage {
                    entries: vec![DerivedEntry {
                        name: "single.bin".into(),
                        identity: b"single.bin".to_vec(),
                        target: DerivedTarget::File {
                            canonical_item_id: self.canonical.clone(),
                            file: self.file.clone(),
                        },
                        mtime_ns: None,
                    }],
                    through: String::new(),
                    has_more: false,
                })
            })
        }
    }
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let canonical = f.items["old"].clone();
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(SingleFile {
            canonical: canonical.clone(),
            file: f.old.clone(),
        })));
    let (first, root0) = f.prepare(&request).await;
    f.install(root0).await;
    let public0 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let before = f
        .catalog
        .lookup(&mount, public0.occurrence_id, "single.bin")
        .await
        .unwrap();
    assert_eq!(before.file.as_ref(), Some(&f.old));

    f.mutate(&[ItemMutation::SetFile {
        item: ItemRef::Id(canonical.clone()),
        file: f.new.clone(),
    }])
    .await;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(SingleFile {
            canonical: canonical.clone(),
            file: f.new.clone(),
        })));
    let next = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    let root1 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &next.binding,
            &next.binding.plan,
            Some((&first.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root1).await;
    let public1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let after = f
        .catalog
        .lookup(&mount, public1.occurrence_id, "single.bin")
        .await
        .unwrap();
    assert_eq!(after.file_id, before.file_id);
    assert_ne!(after.native_incarnation, before.native_incarnation);
    assert_eq!(after.file.as_ref(), Some(&f.new));
    let mut reader = f.cas.open_reader(&after.file.unwrap().hash).unwrap();
    assert_eq!(reader.read_at(0, f.new.size).unwrap().as_ref(), NEW);
    f.close().await;
}

#[tokio::test]
async fn partial_refresh_updates_shared_file_when_all_containing_dirs_are_dirty() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let canonical = f.items["old"].clone();
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(Aliases {
            file: f.old.clone(),
            canonical: canonical.clone(),
            conflicting: false,
        })));
    let (first, root0) = f.prepare(&request).await;
    f.install(root0).await;
    let public0 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dir0 = f
        .catalog
        .lookup(&mount, public0.occurrence_id, "first")
        .await
        .unwrap();
    let before = f
        .catalog
        .lookup(&mount, dir0.occurrence_id, "one.bin")
        .await
        .unwrap();

    f.mutate(&[ItemMutation::SetFile {
        item: ItemRef::Id(canonical.clone()),
        file: f.new.clone(),
    }])
    .await;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(Aliases {
            file: f.new.clone(),
            canonical: canonical.clone(),
            conflicting: false,
        })));
    let next = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([
        request.plan.root.key.clone(),
        b"first".to_vec(),
        b"second".to_vec(),
    ]);
    let root1 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &next.binding,
            &next.binding.plan,
            Some((&first.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root1).await;
    let public1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let mut after = Vec::new();
    for (directory, name) in [("first", "one.bin"), ("second", "two.bin")] {
        let dir = f
            .catalog
            .lookup(&mount, public1.occurrence_id, directory)
            .await
            .unwrap();
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let attrs = f
            .catalog
            .attributes_native(&mount, entry.occurrence_id, entry.native_incarnation)
            .await
            .unwrap();
        assert_eq!(entry.file.as_ref(), Some(&f.new));
        assert_eq!(entry.file_id, before.file_id);
        assert_ne!(entry.native_incarnation, before.native_incarnation);
        assert_eq!(attrs.attributes.link_count, 2);
        after.push((
            entry.native_incarnation,
            attrs.attributes.modify_time_ns,
            attrs.revision,
        ));
    }
    assert_eq!(after[0], after[1]);
    f.close().await;
}

#[tokio::test]
async fn partial_refresh_rejects_shared_file_byte_update_with_clean_sibling_in_both_orders() {
    struct NestedShared {
        file: ItemFile,
        canonical: String,
        dirty_before_clean: bool,
        visited: Arc<Mutex<Vec<Vec<u8>>>>,
    }
    impl DerivedNamespace for NestedShared {
        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            _: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            Box::pin(async move { Ok(plan.clone()) })
        }
        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            directory: &'a DerivedDirectory,
            _: &'a str,
            _: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async move {
                self.visited.lock().unwrap().push(directory.key.clone());
                let entries = if directory == &binding.plan.root {
                    if self.dirty_before_clean {
                        // Root compiles `dirty_a` (containing updated bytes) before `dirty_b`
                        // clones `clean_sub` (containing stale bytes), exercising finalize_links.
                        ["dirty_a", "dirty_b"]
                    } else {
                        // `second` is cloned eagerly during root processing before `first` is popped.
                        ["first", "second"]
                    }
                    .map(|name| DerivedEntry {
                        name: name.into(),
                        identity: name.as_bytes().into(),
                        target: DerivedTarget::Directory(DerivedDirectory {
                            key: name.as_bytes().into(),
                        }),
                        mtime_ns: None,
                    })
                    .to_vec()
                } else if directory.key == b"dirty_b" {
                    vec![DerivedEntry {
                        name: "clean_sub".into(),
                        identity: b"clean_sub".to_vec(),
                        target: DerivedTarget::Directory(DerivedDirectory {
                            key: b"clean_sub".to_vec(),
                        }),
                        mtime_ns: None,
                    }]
                } else {
                    let name = match directory.key.as_slice() {
                        b"first" | b"dirty_a" => "one.bin",
                        _ => "two.bin",
                    };
                    vec![DerivedEntry {
                        name: name.into(),
                        identity: name.as_bytes().into(),
                        target: DerivedTarget::File {
                            canonical_item_id: self.canonical.clone(),
                            file: self.file.clone(),
                        },
                        mtime_ns: None,
                    }]
                };
                Ok(DerivedPage {
                    entries,
                    through: String::new(),
                    has_more: false,
                })
            })
        }
    }

    for dirty_before_clean in [false, true] {
        let mut f = Materialized::open().await;
        let mount = f.config.mount_id.clone();
        let request = f.request(&id(), false);
        let canonical = f.items["old"].clone();
        let initial_visited = Arc::new(Mutex::new(Vec::new()));
        f.catalog = f
            .catalog
            .clone()
            .with_derived_namespace(Some(Arc::new(NestedShared {
                file: f.old.clone(),
                canonical: canonical.clone(),
                dirty_before_clean,
                visited: initial_visited,
            })));
        let (first, root0) = f.prepare(&request).await;
        f.install(root0).await;

        f.mutate(&[ItemMutation::SetFile {
            item: ItemRef::Id(canonical.clone()),
            file: f.new.clone(),
        }])
        .await;
        let visited = Arc::new(Mutex::new(Vec::new()));
        f.catalog = f
            .catalog
            .clone()
            .with_derived_namespace(Some(Arc::new(NestedShared {
                file: f.new.clone(),
                canonical: canonical.clone(),
                dirty_before_clean,
                visited: visited.clone(),
            })));
        let next = f.catalog.begin_derived(&mount, &request).await.unwrap();
        let dirty: BTreeSet<Vec<u8>> = if dirty_before_clean {
            [
                request.plan.root.key.clone(),
                b"dirty_a".to_vec(),
                b"dirty_b".to_vec(),
            ]
            .into()
        } else {
            [request.plan.root.key.clone(), b"first".to_vec()].into()
        };
        let result = f
            .catalog
            .complete_derived_with_reuse(
                &mount,
                &next.binding,
                &next.binding.plan,
                Some((&first.binding, &dirty)),
            )
            .await;
        assert!(
            matches!(result, Err(CatalogError::Conflict)),
            "dirty_before_clean={dirty_before_clean} got {result:?}"
        );
        let seen = visited.lock().unwrap().clone();
        if dirty_before_clean {
            assert!(seen.contains(&b"dirty_a".to_vec()));
            assert!(seen.contains(&b"dirty_b".to_vec()));
            assert!(!seen.contains(&b"clean_sub".to_vec()));
        } else {
            assert!(seen.contains(&b"first".to_vec()));
            assert!(!seen.contains(&b"second".to_vec()));
        }
        f.retire(&next.binding.generation_id).await;
        assert_eq!(f.headers().await, 1);

        let public = f
            .catalog
            .lookup(&mount, request.parent, &request.name)
            .await
            .unwrap();
        let (dir_one, dir_two) = if dirty_before_clean {
            let dirty_a = f
                .catalog
                .lookup(&mount, public.occurrence_id, "dirty_a")
                .await
                .unwrap();
            let dirty_b = f
                .catalog
                .lookup(&mount, public.occurrence_id, "dirty_b")
                .await
                .unwrap();
            let clean_sub = f
                .catalog
                .lookup(&mount, dirty_b.occurrence_id, "clean_sub")
                .await
                .unwrap();
            (dirty_a, clean_sub)
        } else {
            let one = f
                .catalog
                .lookup(&mount, public.occurrence_id, "first")
                .await
                .unwrap();
            let two = f
                .catalog
                .lookup(&mount, public.occurrence_id, "second")
                .await
                .unwrap();
            (one, two)
        };
        for (dir, name) in [(dir_one, "one.bin"), (dir_two, "two.bin")] {
            let entry = f
                .catalog
                .lookup(&mount, dir.occurrence_id, name)
                .await
                .unwrap();
            assert_eq!(entry.file.as_ref(), Some(&f.old));
            let attrs = f
                .catalog
                .attributes_native(&mount, entry.occurrence_id, entry.native_incarnation)
                .await
                .unwrap();
            assert_eq!(attrs.attributes.link_count, 2);
        }
        f.close().await;
    }
}

async fn item_local_id(store: &Store, space: &ItemSpaceKey, item_id: &str) -> i64 {
    let query = Query::select()
        .column(Alias::new("local_id"))
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("space_id")).eq(crate::sql::item_space(space)))
        .and_where(Expr::col(Alias::new("item_id")).eq(crate::sql::uuid_bytes(item_id).unwrap()))
        .to_owned();
    store
        .connection()
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "local_id")
        .unwrap()
}

#[tokio::test]
async fn sqlite_item_rebuild_reconciles_persisted_vfs_entry_item_keys_and_partial_clones() {
    struct PartialAliases(Aliases);
    impl DerivedNamespace for PartialAliases {
        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            input: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            self.0.prepare(plan, input)
        }
        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            directory: &'a DerivedDirectory,
            after: &'a str,
            limit: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            assert_ne!(
                directory.key, b"second",
                "clean sibling must be cloned from the reconciled generation"
            );
            self.0.page(binding, directory, after, limit)
        }
    }

    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let space_a = f.config.space.clone();
    let canonical = f.items["old"].clone();
    let request = f.request(&id(), false);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(Aliases {
            file: f.old.clone(),
            canonical: canonical.clone(),
            conflicting: false,
        })));
    let (first, root0) = f.prepare(&request).await;
    f.install(root0).await;

    let local_id_before = item_local_id(&f.store, &space_a, &canonical).await;
    let public0 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let mut initial_inodes = Vec::new();
    for (directory, name) in [("first", "one.bin"), ("second", "two.bin")] {
        let dir = f
            .catalog
            .lookup(&mount, public0.occurrence_id, directory)
            .await
            .unwrap();
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let row = vfs_entry::Entity::find_by_id((mount.clone(), entry.occurrence_id.0 as i64))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.item_key, Some(local_id_before));
        initial_inodes.push(entry.occurrence_id.0 as i64);
    }

    let state_before = f.store.item_state(&space_a).await.unwrap();
    let space_b = ItemSpaceKey {
        app_id: "rebuild-other-space".into(),
        workspace_id: id(),
    };
    let other = f
        .store
        .item_mutate(
            &space_b,
            &id(),
            None,
            &[create(
                "other-file",
                ItemContentKind::File,
                Some(f.new.clone()),
            )],
        )
        .await
        .unwrap();
    let other_local_id =
        item_local_id(&f.store, &space_b, &other.created_items["other-file"]).await;
    assert!(other_local_id > local_id_before);

    let state_after = f.store.item_rebuild(&space_a).await.unwrap();
    assert_eq!(state_after, state_before);
    let local_id_after = item_local_id(&f.store, &space_a, &canonical).await;
    assert_ne!(local_id_after, local_id_before);
    assert!(local_id_after > other_local_id);

    for child_inode in initial_inodes {
        let row = vfs_entry::Entity::find_by_id((mount.clone(), child_inode))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.item_key, Some(local_id_after));
    }

    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(PartialAliases(Aliases {
            file: f.old.clone(),
            canonical: canonical.clone(),
            conflicting: false,
        }))));
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(canonical.clone()),
        title: "post-rebuild edit".into(),
    }])
    .await;
    let next = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone(), b"first".to_vec()]);
    let root1 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &next.binding,
            &next.binding.plan,
            Some((&first.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root1).await;
    let public1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    for (directory, name, shared) in [("first", "one.bin", false), ("second", "two.bin", true)] {
        let dir = f
            .catalog
            .lookup(&mount, public1.occurrence_id, directory)
            .await
            .unwrap();
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let decoded = crate::derived::shared::decode_shared_occurrence(entry.occurrence_id);
        assert_eq!(decoded.is_some(), shared);
        let physical_inode = decoded.map_or(entry.occurrence_id.0 as i64, |(_, inode)| inode);
        let row = vfs_entry::Entity::find_by_id((mount.clone(), physical_inode))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.item_key, Some(local_id_after));
    }
    // Retire and prune the first generation into weft_mount_vfs_slab, then
    // rebuild items again to verify slab-backed shared rows are still reconciled.
    f.retire(&first.binding.generation_id).await;
    let second_other = f
        .store
        .item_mutate(
            &space_b,
            &id(),
            None,
            &[create(
                "other-file-2",
                ItemContentKind::File,
                Some(f.new.clone()),
            )],
        )
        .await
        .unwrap();
    let second_other_local = item_local_id(
        &f.store,
        &space_b,
        &second_other.created_items["other-file-2"],
    )
    .await;
    assert!(second_other_local > local_id_after);
    f.store.item_rebuild(&space_a).await.unwrap();
    let local_id_final = item_local_id(&f.store, &space_a, &canonical).await;
    assert!(local_id_final > second_other_local);
    for (directory, name) in [("first", "one.bin"), ("second", "two.bin")] {
        let dir = f
            .catalog
            .lookup(&mount, public1.occurrence_id, directory)
            .await
            .unwrap();
        let entry = f
            .catalog
            .lookup(&mount, dir.occurrence_id, name)
            .await
            .unwrap();
        let physical_inode = crate::derived::shared::decode_shared_occurrence(entry.occurrence_id)
            .map_or(entry.occurrence_id.0 as i64, |(_, inode)| inode);
        let row = vfs_entry::Entity::find_by_id((mount.clone(), physical_inode))
            .one(f.store.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.item_key, Some(local_id_final));
    }
    f.close().await;
}

#[tokio::test]
async fn only_the_committed_header_deletion_reopens_a_full_mount() {
    let mut f = Materialized::open().await;
    let mount = &f.config.mount_id;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ManyAliases {
            canonical: f.items["old"].clone(),
            file: f.old.clone(),
            count: crate::derived::PRUNE_BATCH as u32,
        })));
    let request = f.request(&id(), false);
    let (candidate, _) = f.prepare(&request).await;
    f.catalog
        .release_derived(mount, &candidate.binding.generation_id)
        .await
        .unwrap();
    for _ in 1..crate::MAX_DERIVED_GENERATIONS {
        let filler = f.catalog.begin_derived(mount, &request).await.unwrap();
        f.catalog
            .release_derived(mount, &filler.binding.generation_id)
            .await
            .unwrap();
    }
    let mut slots = f.catalog.derived_slot_available();
    assert!(f.catalog.prune_derived(mount).await.unwrap());
    assert!(!slots.has_changed().unwrap());
    assert!(matches!(
        f.catalog.begin_derived(mount, &request).await,
        Err(CatalogError::Capacity)
    ));
    assert!(f.catalog.prune_derived(mount).await.unwrap());
    assert!(slots.has_changed().unwrap());
    slots.mark_unchanged();
    assert!(f.catalog.prune_derived(mount).await.unwrap());
    assert!(!slots.has_changed().unwrap());
    f.catalog.begin_derived(mount, &request).await.unwrap();
    f.close().await;
}
