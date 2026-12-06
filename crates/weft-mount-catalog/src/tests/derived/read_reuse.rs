use super::*;
use crate::{entities::entry, graph};
use sea_orm::IntoActiveModel;
use std::sync::Mutex;

// Count real SQLite statements, including the lifecycle fence in each begin.
// BEGIN/COMMIT themselves are driver operations, outside SeaORM's callback.
fn traced(catalog: &CatalogStore) -> (CatalogStore, Arc<Mutex<(usize, usize)>>) {
    let mut catalog = catalog.clone();
    let counts = Arc::new(Mutex::new((0, 0)));
    let observed = counts.clone();
    catalog.connection.set_metric_callback(move |info| {
        let mut counts = observed.lock().unwrap();
        let mut words = info.statement.sql.split_ascii_whitespace();
        match words.next() {
            Some("SELECT" | "WITH") => counts.0 += 1,
            Some("UPDATE") if words.next() == Some("\"weft_metadata\"") => counts.1 += 1,
            _ => {}
        }
    });
    (catalog, counts)
}

#[tokio::test]
async fn compiling_and_copying_a_clean_tree_batch_sibling_pages() {
    use crate::entities::vfs_entry;
    use std::collections::BTreeSet;

    // Keep all 130 existing group fixtures under one reusable directory.
    struct GroupTree(Arc<dyn DerivedNamespace>);
    impl DerivedNamespace for GroupTree {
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
            if directory != &binding.plan.root {
                return self.0.page(binding, directory, after, limit);
            }
            Box::pin(async {
                Ok(DerivedPage {
                    entries: vec![DerivedEntry {
                        identity: b"groups".into(),
                        name: "groups".into(),
                        target: DerivedTarget::Directory(DerivedDirectory {
                            key: b"groups".into(),
                        }),
                        mtime_ns: None,
                    }],
                    has_more: false,
                    through: String::new(),
                })
            })
        }
    }

    let mut fixture = Materialized::open().await;
    // Seventeen files per group crosses the 1,024-row clone limit mid-directory.
    let extra: Vec<_> = (0..15)
        .map(|index| {
            create(
                &format!("batch-{index}"),
                ItemContentKind::File,
                Some(fixture.old.clone()),
            )
        })
        .collect();
    fixture.mutate(&extra).await;
    let mount = fixture.config.mount_id.clone();
    let request = fixture.request(&id(), false);
    let (catalog, counts) = traced(&fixture.catalog);
    let groups = GroupTree(catalog.derived_namespace.clone().unwrap());
    fixture.catalog = catalog.with_derived_namespace(Some(Arc::new(groups)));
    let (first, old_root) = fixture.prepare(&request).await;
    let compile_transactions = counts.lock().unwrap().1;
    let product_pages = fixture.product_pages.load(Ordering::SeqCst);
    assert_eq!(product_pages, 132);
    assert!(
        compile_transactions <= 12,
        "{compile_transactions} transactions for {product_pages} pages"
    );
    assert_eq!(old_root.nodes, 2341);
    fixture.install(old_root.clone()).await;

    let next = fixture
        .catalog
        .begin_derived(&mount, &request)
        .await
        .unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    *counts.lock().unwrap() = (0, 0);
    let new_root = fixture
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &next.binding,
            &first.binding.plan,
            Some((&first.binding, &dirty)),
        )
        .await
        .unwrap();
    let clone_transactions = counts.lock().unwrap().1;
    eprintln!(
        "2341 nodes, {product_pages} product pages: {compile_transactions} preparation transactions, {clone_transactions} transactions rebuilding with a clean subtree"
    );
    assert!(
        clone_transactions <= 10,
        "{clone_transactions} transactions for 130 clean directories"
    );
    assert_eq!(fixture.product_pages.load(Ordering::SeqCst), product_pages);
    assert_eq!(new_root.nodes, old_root.nodes);

    // Clean subtrees are shared via CoW pointers rather than physically copied.
    let copied_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(new_root.root.occurrence_id.0 as i64))
        .all(fixture.store.connection())
        .await
        .unwrap();
    assert_eq!(
        copied_rows.len(),
        1,
        "only the root 'groups' directory pointer row is written"
    );

    let mut trees = Vec::new();
    for root in [&old_root, &new_root] {
        let mut queue = std::collections::VecDeque::from([(
            root.root.occurrence_id.0 as i64,
            root.root.occurrence_id.0 as i64,
            root.root.file_id.0 as i64,
        )]);
        let mut tree = BTreeMap::new();
        while let Some((gen_seq, parent_inode, parent_file_id)) = queue.pop_front() {
            let rows = vfs_entry::Entity::find()
                .filter(vfs_entry::Column::MountId.eq(&mount))
                .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
                .filter(vfs_entry::Column::ParentInode.eq(parent_inode))
                .all(fixture.store.connection())
                .await
                .unwrap();
            for row in rows {
                assert_eq!(parent_file_id, row.parent_file_id);
                if row.kind == 1 {
                    queue.push_back((row.children_gen, row.children_parent_inode, row.file_id));
                }
                let child = (
                    row.sort_order,
                    row.kind,
                    row.file_id,
                    row.cas_hash,
                    row.size,
                    row.item_key,
                    row.link_count,
                    (row.name != "groups").then_some(row.native_incarnation),
                );
                assert!(tree.insert((row.parent_file_id, row.name), child).is_none());
            }
        }
        assert_eq!(tree.len(), 2341);
        trees.push(tree);
    }
    assert_eq!(trees[0], trees[1]);
    fixture.retire(&next.binding.generation_id).await;

    // If the groups directory itself changed, its unchanged children are now
    // 130 separate CoW share roots. Only root -> groups + 130 pointers are written.
    let candidate = fixture
        .catalog
        .begin_derived(&mount, &request)
        .await
        .unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone(), b"groups".to_vec()]);
    *counts.lock().unwrap() = (0, 0);
    let siblings = fixture
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &candidate.binding,
            &first.binding.plan,
            Some((&first.binding, &dirty)),
        )
        .await
        .unwrap();
    let sibling_transactions = counts.lock().unwrap().1;
    let sibling_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(siblings.root.occurrence_id.0 as i64))
        .all(fixture.store.connection())
        .await
        .unwrap();
    assert_eq!(sibling_rows.len(), 131);
    assert_eq!(siblings.nodes, old_root.nodes);
    assert_eq!(
        fixture.product_pages.load(Ordering::SeqCst),
        product_pages + 2
    );
    assert!(
        sibling_transactions <= 4,
        "{sibling_transactions} transactions for 130 clean siblings"
    );
    eprintln!("130 clean CoW roots: {sibling_transactions} transactions");
    fixture.close().await;
}

#[tokio::test]
async fn published_lookup_uses_a_read_snapshot_without_a_product_query() {
    for groups in [false, true] {
        let f = Materialized::open().await;
        let mount = &f.config.mount_id;
        let (_, root) = f.prepare(&f.request(&id(), groups)).await;
        f.install(root.clone()).await;
        let public = f
            .catalog
            .applied_lookup(mount, root.parent, &root.name)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(public.occurrence_id, root.root.occurrence_id);
        let activation = f
            .catalog
            .directory_generation(mount, public.occurrence_id)
            .await
            .unwrap();
        assert_eq!(activation, public.occurrence_id.0.to_string());
        // Materialize before tracing: lookup must return these exact entries
        // without calling the product adapter or including page SQL in its count.
        let mut expected = f
            .catalog
            .page_with_generation(mount, public.occurrence_id, "", 2, Some(&activation))
            .await
            .unwrap()
            .entries;
        assert_eq!(expected.len(), 2);
        expected.reverse();
        for member in &expected {
            assert_eq!(member.parent, public.occurrence_id);
            let backing = f.catalog.get(mount, member.occurrence_id).await.unwrap();
            assert_eq!(backing.parent, root.root.occurrence_id);
        }
        let prepared_pages = f.product_pages.load(Ordering::SeqCst);

        let (catalog, counts) = traced(&f.catalog);
        let mut actual = Vec::new();
        for member in &expected {
            actual.push(
                catalog
                    .lookup_with_generation(
                        mount,
                        public.occurrence_id,
                        &member.name,
                        Some(&activation),
                    )
                    .await
                    .unwrap(),
            );
            let (selects, fences) = std::mem::take(&mut *counts.lock().unwrap());
            assert!(selects <= 5, "{selects}");
            assert_eq!(fences, 0);
        }
        assert_eq!(actual, expected, "complete entries in requested order");
        assert_eq!(f.product_pages.load(Ordering::SeqCst), prepared_pages);
        drop(catalog);
        f.close().await;
    }
}

#[tokio::test]
async fn ancestors_keep_live_kind_and_cycle_validation_order() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let directory = f
        .catalog
        .lookup(mount, OccurrenceId::ROOT, "P1")
        .await
        .unwrap();
    let tx = f.catalog.begin().await.unwrap();
    for (live, kind, expected) in [
        (None, "file", CatalogError::NotFound),
        (Some("P1"), "file", CatalogError::NotDirectory),
        (Some("P1"), "directory", CatalogError::Schema),
    ] {
        entry::Entity::update_many()
            .col_expr(entry::Column::LiveName, Expr::val(live))
            .col_expr(entry::Column::Kind, Expr::val(kind))
            .col_expr(
                entry::Column::Parent,
                Expr::val(directory.occurrence_id.0 as i64),
            )
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.eq(directory.occurrence_id.0 as i64))
            .exec(&tx)
            .await
            .unwrap();
        let error = graph::ancestors(&tx, mount, directory.occurrence_id)
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&expected),
            "{error:?}, expected {expected:?}"
        );
    }
    tx.rollback().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn ancestors_stop_at_max_depth_without_selecting_an_extra_row() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let (catalog, counts) = traced(&f.catalog);
    let tx = catalog.begin().await.unwrap();
    let root = entry::Entity::find_by_id((mount.clone(), OccurrenceId::ROOT.0 as i64))
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    let mut parent = root.occurrence_id;
    let mut ancestors = Vec::new();
    for depth in 1..=MAX_DEPTH {
        let mut row = root.clone();
        row.occurrence_id = 1000 + depth as i64;
        row.file_id = row.occurrence_id;
        row.native_incarnation = row.occurrence_id;
        row.parent = parent;
        row.name = format!("depth-{depth}");
        row.live_name = Some(row.name.clone());
        parent = row.occurrence_id;
        ancestors.push(row.into_active_model());
    }
    entry::Entity::insert_many(ancestors)
        .exec(&tx)
        .await
        .unwrap();
    // The root may be the 256th row, but a walk needing 257 rows must stop
    // without even selecting that last root. This is also the baseline contract.
    for depth in [MAX_DEPTH - 1, MAX_DEPTH] {
        *counts.lock().unwrap() = (0, 0);
        let result = graph::ancestors(&tx, mount, OccurrenceId(1000 + depth as u64)).await;
        assert_eq!(std::mem::take(&mut *counts.lock().unwrap()), (MAX_DEPTH, 0));
        if depth == MAX_DEPTH - 1 {
            let chain = result.unwrap();
            assert_eq!(chain.len(), MAX_DEPTH);
            let expected: Vec<_> = (1..MAX_DEPTH)
                .rev()
                .map(|depth| 1000 + depth as i64)
                .chain(std::iter::once(root.occurrence_id))
                .collect();
            assert_eq!(
                chain
                    .iter()
                    .map(|row| row.occurrence_id)
                    .collect::<Vec<_>>(),
                expected
            );
        } else {
            assert!(matches!(result, Err(CatalogError::Capacity)));
        }
    }
    tx.rollback().await.unwrap();
    drop(catalog);
    f.close().await;
}
