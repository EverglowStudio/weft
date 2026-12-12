use super::*;
use crate::{
    NativeDirectoryAccess, NativePageRequest,
    entities::{vfs_entry, vfs_link_override, vfs_reclaim, vfs_slab, vfs_subtree},
};
use sea_orm::{ConnectionTrait, DbBackend, Statement};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

struct MapNamespace {
    directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>,
    visited: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl MapNamespace {
    fn new(directories: BTreeMap<Vec<u8>, Vec<DerivedEntry>>) -> (Self, Arc<Mutex<Vec<Vec<u8>>>>) {
        let visited = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                directories,
                visited: visited.clone(),
            },
            visited,
        )
    }
}

impl DerivedNamespace for MapNamespace {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        _binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        _after: &'a str,
        _limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            self.visited.lock().unwrap().push(directory.key.clone());
            Ok(DerivedPage {
                entries: self
                    .directories
                    .get(&directory.key)
                    .cloned()
                    .unwrap_or_default(),
                through: String::new(),
                has_more: false,
            })
        })
    }
}

fn dir_entry(name: &str, key: &[u8], mtime_ns: Option<i64>) -> DerivedEntry {
    DerivedEntry {
        identity: key.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::Directory(DerivedDirectory { key: key.to_vec() }),
        mtime_ns,
    }
}

fn file_entry_with(
    name: &str,
    identity: &[u8],
    canonical_item_id: &str,
    file: &ItemFile,
    mtime_ns: Option<i64>,
) -> DerivedEntry {
    DerivedEntry {
        identity: identity.to_vec(),
        name: name.to_owned(),
        target: DerivedTarget::File {
            canonical_item_id: canonical_item_id.to_owned(),
            file: file.clone(),
        },
        mtime_ns,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LogicalNode {
    kind: EntryKind,
    file_id: FileId,
    file: Option<ItemFile>,
    link_count: u64,
    modify_time_ns: i64,
}

async fn walk_logical_tree(
    catalog: &CatalogStore,
    mount: &str,
    root: Entry,
) -> BTreeMap<String, LogicalNode> {
    let mut out = BTreeMap::new();
    let mut stack = vec![(String::new(), root)];
    while let Some((prefix, dir)) = stack.pop() {
        let mut after = String::new();
        loop {
            let page = catalog
                .page_native(
                    mount,
                    NativePageRequest {
                        directory: dir.occurrence_id,
                        native_incarnation: dir.native_incarnation,
                        after: &after,
                        limit: 64,
                        has_lease: false,
                    },
                    |_| Ok(NativeDirectoryAccess::Held(true)),
                )
                .await
                .unwrap()
                .unwrap();
            for item in page.entries {
                assert_eq!(item.entry.parent, dir.occurrence_id);
                assert_eq!(item.parent_file_id, dir.file_id);
                let looked = catalog
                    .lookup_native(
                        mount,
                        dir.occurrence_id,
                        dir.native_incarnation,
                        &item.entry.name,
                        |_| Ok(true),
                    )
                    .await
                    .unwrap();
                assert_eq!(looked, item);
                let attr = catalog
                    .attributes_native(
                        mount,
                        item.entry.occurrence_id,
                        item.entry.native_incarnation,
                    )
                    .await
                    .unwrap();
                assert_eq!(attr, item);
                let path = if prefix.is_empty() {
                    item.entry.name.clone()
                } else {
                    format!("{prefix}/{}", item.entry.name)
                };
                if item.entry.kind == EntryKind::Directory {
                    let parent_via_dotdot = catalog
                        .lookup(mount, item.entry.occurrence_id, "..")
                        .await
                        .unwrap();
                    assert_eq!(
                        parent_via_dotdot.occurrence_id, dir.occurrence_id,
                        ".. on {path}"
                    );
                    stack.push((path.clone(), item.entry.clone()));
                }
                assert!(
                    out.insert(
                        path,
                        LogicalNode {
                            kind: item.entry.kind,
                            file_id: item.entry.file_id,
                            file: item.entry.file,
                            link_count: item.attributes.link_count,
                            modify_time_ns: item.attributes.modify_time_ns,
                        },
                    )
                    .is_none()
                );
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
    }
    out
}

#[tokio::test]
async fn partial_refresh_with_fifty_clean_subtrees_writes_o_dirty_rows() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    // Create distinct items so each bucket file has its own file_id.
    let mut item_ids = Vec::new();
    let batch: Vec<_> = (0..10)
        .map(|i| {
            create(
                &format!("item-{i}"),
                ItemContentKind::File,
                Some(f.old.clone()),
            )
        })
        .collect();
    let created = f.mutate(&batch).await;
    for i in 0..10 {
        item_ids.push(created.created_items[&format!("item-{i}")].clone());
    }

    let build_dirs = |extra_in_dirty_sub_a: bool| {
        let mut dirs = BTreeMap::new();
        let mut root_entries = Vec::new();
        for b in 0..51 {
            let bname = format!("bucket-{b:02}");
            let bkey = bname.as_bytes().to_vec();
            root_entries.push(dir_entry(
                &bname,
                &bkey,
                Some(1_700_000_000_000_000_000 + b as i64 * 1_000),
            ));
            let sub_a_key = format!("{bname}/sub-a").into_bytes();
            let sub_b_key = format!("{bname}/sub-b").into_bytes();
            dirs.insert(
                bkey,
                vec![
                    dir_entry("sub-a", &sub_a_key, Some(1_700_000_000_100_000_000)),
                    dir_entry("sub-b", &sub_b_key, Some(1_700_000_000_200_000_000)),
                ],
            );
            let mut sub_a_files = (0..3)
                .map(|j| {
                    let fname = format!("a-{b:02}-{j}.bin");
                    file_entry_with(
                        &fname,
                        fname.as_bytes(),
                        &item_ids[(b * 3 + j) % item_ids.len()],
                        &f.old,
                        Some(1_700_000_000_300_000_000),
                    )
                })
                .collect::<Vec<_>>();
            if extra_in_dirty_sub_a && b == 0 {
                sub_a_files.push(file_entry_with(
                    "a-00-added.bin",
                    b"a-00-added.bin",
                    &f.items["new"],
                    &f.new,
                    Some(1_700_000_000_400_000_000),
                ));
            }
            dirs.insert(sub_a_key, sub_a_files);
            let sub_b_files = (0..3)
                .map(|j| {
                    let fname = format!("b-{b:02}-{j}.bin");
                    file_entry_with(
                        &fname,
                        fname.as_bytes(),
                        &item_ids[(b * 3 + j + 1) % item_ids.len()],
                        &f.old,
                        Some(1_700_000_000_500_000_000),
                    )
                })
                .collect::<Vec<_>>();
            dirs.insert(sub_b_key, sub_b_files);
        }
        dirs.insert(request.plan.root.key.clone(), root_entries);
        dirs
    };

    let (ns1, _visited1) = MapNamespace::new(build_dirs(false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1.clone()).await;
    assert_eq!(root1.nodes, 51 * 9); // 51 * (1 bucket + 2 subdirs + 6 files) = 459

    let before_mount = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();

    // Partial refresh: only root, bucket-00, and bucket-00/sub-a are dirty.
    // All 50 sibling buckets (bucket-01..bucket-50) and bucket-00/sub-b stay clean!
    let (ns2, visited2) = MapNamespace::new(build_dirs(true));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([
        request.plan.root.key.clone(),
        b"bucket-00".to_vec(),
        b"bucket-00/sub-a".to_vec(),
    ]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty)),
        )
        .await
        .unwrap();
    assert_eq!(root2.nodes, 51 * 9 + 1);

    let visited_keys = visited2.lock().unwrap().clone();
    assert_eq!(
        visited_keys.len(),
        3,
        "only dirty dirs were queried: {visited_keys:?}"
    );

    let gen2_seq = root2.root.occurrence_id.0 as i64;
    let gen2_physical_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(gen2_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    // 51 root bucket pointers + 2 subdirs of bucket-00 + 4 files in bucket-00/sub-a = 57 rows!
    assert_eq!(
        gen2_physical_rows, 57,
        "partial refresh must insert O(dirty) rows (57), not O(total) (460)"
    );
    let after_mount = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();
    assert_eq!(
        after_mount.realized_entries - before_mount.realized_entries,
        58, // 57 vfs_entry rows + 1 private root entry
    );

    f.install(root2).await;

    // Verify reads across clean shared buckets (bucket-01..bucket-50) and bucket-00/sub-b,
    // plus verify EXPLAIN QUERY PLAN on a shared directory has no SCAN and no TEMP B-TREE.
    let public2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let bucket_25 = f
        .catalog
        .lookup(&mount, public2.occurrence_id, "bucket-25")
        .await
        .unwrap();
    let sub_a_25 = f
        .catalog
        .lookup(&mount, bucket_25.occurrence_id, "sub-a")
        .await
        .unwrap();
    assert!(
        crate::shared_occurrence_ordinal(sub_a_25.occurrence_id).is_some(),
        "nested directory inside clean shared bucket must expose a tagged shared OccurrenceId"
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, sub_a_25.occurrence_id, "..")
            .await
            .unwrap()
            .occurrence_id,
        bucket_25.occurrence_id
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, bucket_25.occurrence_id, "..")
            .await
            .unwrap()
            .occurrence_id,
        public2.occurrence_id
    );

    // Trace the single SQL statement executed by page_native on the shared subdir and EXPLAIN it.
    let captured = Arc::new(Mutex::new(Vec::<(String, Vec<sea_orm::Value>)>::new()));
    let observed = captured.clone();
    let mut traced = f.catalog.clone();
    traced.set_metric_callback(move |info| {
        if info.statement.sql.trim_start().starts_with("SELECT") {
            observed.lock().unwrap().push((
                info.statement.sql.clone(),
                info.statement
                    .values
                    .as_ref()
                    .map_or_else(Vec::new, |v| v.0.clone()),
            ));
        }
    });
    let shared_page = traced
        .page_native(
            &mount,
            NativePageRequest {
                directory: sub_a_25.occurrence_id,
                native_incarnation: sub_a_25.native_incarnation,
                after: "",
                limit: 32,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(false)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shared_page.entries.len(), 3);
    let sqls = captured.lock().unwrap().clone();
    assert_eq!(
        sqls.len(),
        1,
        "shared directory page_native must execute 1 SELECT"
    );
    let explain_stmt = Statement::from_sql_and_values(
        DbBackend::Sqlite,
        format!("EXPLAIN QUERY PLAN {}", sqls[0].0),
        sqls[0].1.clone(),
    );
    let plan_lines: Vec<String> = f
        .store
        .connection()
        .query_all_raw(explain_stmt)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get("", "detail").unwrap())
        .collect();
    assert!(
        plan_lines.iter().all(|line| {
            !line.contains("SCAN ")
                || matches!(line.as_str(), "SCAN CONSTANT ROW" | "SCAN r" | "SCAN reach")
        }),
        "shared page_native query plan must not SCAN persisted tables: {plan_lines:?}"
    );
    assert!(
        plan_lines.iter().all(|line| !line.contains("TEMP B-TREE")),
        "shared page_native query plan must not use TEMP B-TREE: {plan_lines:?}"
    );
    assert!(
        plan_lines
            .iter()
            .any(|line| line.contains("weft_mount_vfs_readdir")),
        "shared page_native query plan must use weft_mount_vfs_readdir: {plan_lines:?}"
    );
    drop(traced);

    let full_tree = walk_logical_tree(&f.catalog, &mount, public2).await;
    assert_eq!(full_tree.len(), 51 * 9 + 1);
    assert!(full_tree.contains_key("bucket-00/sub-a/a-00-added.bin"));
    assert!(full_tree.contains_key("bucket-50/sub-b/b-50-2.bin"));
    f.close().await;
}

#[tokio::test]
async fn five_generation_cow_chain_nested_sharing_hard_links_and_zero_leak_reclaim() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let mut extra = Vec::new();
    for i in 0..8 {
        extra.push(create(
            &format!("u-{i}"),
            ItemContentKind::File,
            Some(f.old.clone()),
        ));
    }
    let created = f.mutate(&extra).await;
    let u = |i: usize| created.created_items[&format!("u-{i}")].clone();
    let shared_canonical = f.items["old"].clone();

    let ts = |k: i64| Some(1_700_000_000_000_000_000 + k * 1_000_000);

    // Helper to construct the 3-level tree for each stage of the 5-generation chain.
    let make_tree = |root_key: &[u8],
                     day1_img_extra: bool,
                     day2_has_shared: bool,
                     day3_has_shared: bool,
                     day3_vid_extra: bool| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            root_key.to_vec(),
            vec![
                dir_entry("day-1", b"day-1", ts(1)),
                dir_entry("day-2", b"day-2", ts(2)),
                dir_entry("day-3", b"day-3", ts(3)),
            ],
        );
        dirs.insert(
            b"day-1".to_vec(),
            vec![
                dir_entry("img", b"day-1/img", ts(11)),
                dir_entry("vid", b"day-1/vid", ts(12)),
            ],
        );
        dirs.insert(
            b"day-2".to_vec(),
            vec![
                dir_entry("img", b"day-2/img", ts(21)),
                dir_entry("vid", b"day-2/vid", ts(22)),
            ],
        );
        dirs.insert(
            b"day-3".to_vec(),
            vec![
                dir_entry("img", b"day-3/img", ts(31)),
                dir_entry("vid", b"day-3/vid", ts(32)),
            ],
        );

        let mut d1_img = vec![
            file_entry_with(
                "shared.bin",
                b"d1-shared",
                &shared_canonical,
                &f.old,
                ts(101),
            ),
            file_entry_with("d1-i.bin", b"d1-i", &u(0), &f.old, ts(102)),
        ];
        if day1_img_extra {
            d1_img.push(file_entry_with(
                "d1-added.bin",
                b"d1-added",
                &u(6),
                &f.old,
                ts(103),
            ));
        }
        dirs.insert(b"day-1/img".to_vec(), d1_img);
        dirs.insert(
            b"day-1/vid".to_vec(),
            vec![file_entry_with("d1-v.bin", b"d1-v", &u(1), &f.old, ts(104))],
        );

        let mut d2_img = vec![file_entry_with("d2-i.bin", b"d2-i", &u(2), &f.old, ts(202))];
        if day2_has_shared {
            d2_img.insert(
                0,
                file_entry_with(
                    "shared.bin",
                    b"d2-shared",
                    &shared_canonical,
                    &f.old,
                    ts(201),
                ),
            );
        }
        dirs.insert(b"day-2/img".to_vec(), d2_img);
        dirs.insert(
            b"day-2/vid".to_vec(),
            vec![file_entry_with("d2-v.bin", b"d2-v", &u(3), &f.old, ts(204))],
        );

        let mut d3_img = vec![file_entry_with("d3-i.bin", b"d3-i", &u(4), &f.old, ts(302))];
        if day3_has_shared {
            d3_img.insert(
                0,
                file_entry_with(
                    "shared.bin",
                    b"d3-shared",
                    &shared_canonical,
                    &f.old,
                    ts(301),
                ),
            );
        }
        dirs.insert(b"day-3/img".to_vec(), d3_img);
        let mut d3_vid = vec![file_entry_with("d3-v.bin", b"d3-v", &u(5), &f.old, ts(304))];
        if day3_vid_extra {
            d3_vid.push(file_entry_with(
                "d3-added.bin",
                b"d3-added",
                &u(7),
                &f.old,
                ts(305),
            ));
        }
        dirs.insert(b"day-3/vid".to_vec(), d3_vid);
        dirs
    };

    let baseline_mount = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();

    // Gen 1: full realization (shared.bin link_count == 2 across day-1/img and day-2/img).
    let (ns1, _) = MapNamespace::new(make_tree(&request.plan.root.key, false, true, false, false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;
    let pub1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();

    // Gen 2: partial refresh mutating day-1/img; day-1/vid, day-2, day-3 shared from Gen 1!
    let (ns2, _) = MapNamespace::new(make_tree(&request.plan.root.key, true, true, false, false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty2 = BTreeSet::from([
        request.plan.root.key.clone(),
        b"day-1".to_vec(),
        b"day-1/img".to_vec(),
    ]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty2)),
        )
        .await
        .unwrap();
    f.install(root2).await;
    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    // Both retiring Gen 1 and current Gen 2 are simultaneously readable with distinct `..`!
    let g1_d2 = f
        .catalog
        .lookup_with_generation(
            &mount,
            pub1.occurrence_id,
            "day-2",
            Some(&pub1.occurrence_id.0.to_string()),
        )
        .await
        .unwrap();
    let g2_d2 = f
        .catalog
        .lookup(&mount, pub2.occurrence_id, "day-2")
        .await
        .unwrap();
    assert_eq!(
        f.catalog
            .lookup_with_generation(
                &mount,
                g1_d2.occurrence_id,
                "..",
                Some(&pub1.occurrence_id.0.to_string()),
            )
            .await
            .unwrap()
            .occurrence_id,
        pub1.occurrence_id
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, g2_d2.occurrence_id, "..")
            .await
            .unwrap()
            .occurrence_id,
        pub2.occurrence_id
    );
    // Retire & prune Gen 1: its header moves to weft_mount_vfs_slab while shared slices stay intact!
    f.retire(&gen1.binding.generation_id).await;
    assert_eq!(
        vfs_slab::Entity::find()
            .filter(vfs_slab::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        1,
        "Gen 1 must transition into a slab while Gen 2 references its clean subtrees"
    );

    // Gen 3: partial refresh mutating day-2/img (drops shared.bin -> link_count 2 -> 1!).
    // day-1 is shared from Gen 2, which transitively shares day-1/vid from Gen 1 (nested CoW!).
    let gen2 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let (ns3, _) = MapNamespace::new(make_tree(&request.plan.root.key, true, false, false, false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let cand3 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty3 = BTreeSet::from([
        request.plan.root.key.clone(),
        b"day-2".to_vec(),
        b"day-2/img".to_vec(),
    ]);
    let root3 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            Some((&gen2.binding, &dirty3)),
        )
        .await
        .unwrap();
    f.install(root3).await;
    let pub3 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();

    // Verify retiring Gen 2 STILL reports link_count == 2 while current Gen 3 reports link_count == 1!
    let g2_d1 = f
        .catalog
        .lookup_with_generation(
            &mount,
            pub2.occurrence_id,
            "day-1",
            Some(&pub2.occurrence_id.0.to_string()),
        )
        .await
        .unwrap();
    let g2_d1_img = f
        .catalog
        .lookup_with_generation(
            &mount,
            g2_d1.occurrence_id,
            "img",
            Some(&pub2.occurrence_id.0.to_string()),
        )
        .await
        .unwrap();
    let g2_shared = f
        .catalog
        .lookup_with_generation(
            &mount,
            g2_d1_img.occurrence_id,
            "shared.bin",
            Some(&pub2.occurrence_id.0.to_string()),
        )
        .await
        .unwrap();
    assert_eq!(
        f.catalog
            .attributes_native(
                &mount,
                g2_shared.occurrence_id,
                g2_shared.native_incarnation
            )
            .await
            .unwrap()
            .attributes
            .link_count,
        2
    );

    let g3_d1 = f
        .catalog
        .lookup(&mount, pub3.occurrence_id, "day-1")
        .await
        .unwrap();
    let g3_d1_img = f
        .catalog
        .lookup(&mount, g3_d1.occurrence_id, "img")
        .await
        .unwrap();
    let g3_shared = f
        .catalog
        .lookup(&mount, g3_d1_img.occurrence_id, "shared.bin")
        .await
        .unwrap();
    assert_eq!(
        f.catalog
            .attributes_native(
                &mount,
                g3_shared.occurrence_id,
                g3_shared.native_incarnation
            )
            .await
            .unwrap()
            .attributes
            .link_count,
        1
    );
    // Verify nested 3-hop CoW (G3 -> G2 -> G1): day-1/vid/d1-v.bin and its `..` chain!
    let g3_d1_vid = f
        .catalog
        .lookup(&mount, g3_d1.occurrence_id, "vid")
        .await
        .unwrap();
    let g3_d1_v = f
        .catalog
        .lookup(&mount, g3_d1_vid.occurrence_id, "d1-v.bin")
        .await
        .unwrap();
    assert_eq!(g3_d1_v.parent, g3_d1_vid.occurrence_id);
    assert_eq!(
        f.catalog
            .lookup(&mount, g3_d1_vid.occurrence_id, "..")
            .await
            .unwrap()
            .occurrence_id,
        g3_d1.occurrence_id
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, g3_d1.occurrence_id, "..")
            .await
            .unwrap()
            .occurrence_id,
        pub3.occurrence_id
    );
    assert_eq!(
        f.catalog
            .held_derived_inputs(&mount, &[g3_d1_v.occurrence_id])
            .await
            .unwrap(),
        BTreeSet::from([cand3.binding.generation_id.clone()])
    );
    let selected = f
        .catalog
        .selected_derived_file(&mount, g3_d1_v.stamp())
        .await
        .unwrap()
        .expect("selected_derived_file must resolve nested shared files");
    assert_eq!(selected.binding.generation_id, cand3.binding.generation_id);
    assert_eq!(selected.directory.key, b"day-1/vid");
    assert_eq!(selected.member_key, b"d1-v");
    f.retire(&gen2.binding.generation_id).await;

    // Gen 4: partial refresh mutating day-3/img (adds shared.bin -> link_count 1 -> 2 across clean G2 + dirty G4!).
    let gen3 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let (ns4, _) = MapNamespace::new(make_tree(&request.plan.root.key, true, false, true, false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns4)));
    let cand4 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty4 = BTreeSet::from([
        request.plan.root.key.clone(),
        b"day-3".to_vec(),
        b"day-3/img".to_vec(),
    ]);
    let root4 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand4.binding,
            &cand4.binding.plan,
            Some((&gen3.binding, &dirty4)),
        )
        .await
        .unwrap();
    f.install(root4).await;
    f.retire(&gen3.binding.generation_id).await;

    // Gen 5: partial refresh mutating day-3/vid; day-1 (G2->G1), day-2 (G3), day-3/img (G4) all clean!
    let gen4 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let (ns5, _) = MapNamespace::new(make_tree(&request.plan.root.key, true, false, true, true));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns5)));
    let cand5 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty5 = BTreeSet::from([
        request.plan.root.key.clone(),
        b"day-3".to_vec(),
        b"day-3/vid".to_vec(),
    ]);
    let root5 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand5.binding,
            &cand5.binding.plan,
            Some((&gen4.binding, &dirty5)),
        )
        .await
        .unwrap();
    f.install(root5).await;
    f.retire(&gen4.binding.generation_id).await;

    // Compare Gen 5 (built from 5 chained partial refreshes + prunes) item-for-item against a fresh full rebuild!
    let pub5 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let tree_gen5 = walk_logical_tree(&f.catalog, &mount, pub5).await;
    assert_eq!(tree_gen5["day-1/img/shared.bin"].link_count, 2);
    assert_eq!(tree_gen5["day-3/img/shared.bin"].link_count, 2);

    // Gen 6: fresh full rebuild (no reuse) on the SAME boundary -> replaces Gen 5 completely.
    let gen5 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let (ns6, _) = MapNamespace::new(make_tree(&request.plan.root.key, true, false, true, true));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns6)));
    let (_gen6, root6) = f.prepare(&request).await;
    let gen6_seq = root6.root.occurrence_id.0 as i64;
    let gen6_nodes = root6.nodes;
    f.install(root6).await;
    let pub6 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let tree_gen6 = walk_logical_tree(&f.catalog, &mount, pub6).await;
    assert_eq!(
        tree_gen5, tree_gen6,
        "5-generation chained CoW tree must match fresh full realization item-for-item"
    );

    // Retire & prune Gen 5: every single old generation, slab, subtree edge, reclaim item,
    // and link override must drop to ZERO with zero leaked rows!
    f.retire(&gen5.binding.generation_id).await;

    let remaining_non_gen6 = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .filter(vfs_entry::Column::GenerationSequence.ne(gen6_seq))
        .count(f.store.connection())
        .await
        .unwrap();
    assert_eq!(remaining_non_gen6, 0, "zero orphan vfs_entry rows may leak");
    assert_eq!(
        vfs_subtree::Entity::find()
            .filter(vfs_subtree::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0,
        "zero vfs_subtree rows may remain"
    );
    assert_eq!(
        vfs_slab::Entity::find()
            .filter(vfs_slab::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0,
        "zero vfs_slab rows may remain"
    );
    assert_eq!(
        vfs_reclaim::Entity::find()
            .filter(vfs_reclaim::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0,
        "zero vfs_reclaim rows may remain"
    );
    assert_eq!(
        vfs_link_override::Entity::find()
            .filter(vfs_link_override::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0,
        "zero vfs_link_override rows may remain"
    );
    let total_entry_rows = crate::entities::entry::Entity::find()
        .filter(crate::entities::entry::Column::MountId.eq(&mount))
        .count(f.store.connection())
        .await
        .unwrap();
    let total_vfs_rows = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&mount))
        .count(f.store.connection())
        .await
        .unwrap();
    assert_eq!(total_vfs_rows, u64::from(gen6_nodes));
    let final_mount = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();
    assert_eq!(
        final_mount.realized_entries as u64,
        total_entry_rows + total_vfs_rows,
        "mount.realized_entries must match exact total persisted rows with zero drift"
    );
    let _ = baseline_mount;
    f.close().await;
}

#[tokio::test]
async fn chained_partial_refreshes_exceeding_max_derived_generations_do_not_exhaust_capacity() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let canonical = f.items["old"].clone();

    let make_tree = |step: usize| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            request.plan.root.key.clone(),
            vec![
                dir_entry("clean", b"clean", Some(1_700_000_000_000_000_000)),
                dir_entry(
                    "dirty",
                    b"dirty",
                    Some(1_700_000_000_000_000_000 + step as i64),
                ),
            ],
        );
        dirs.insert(
            b"clean".to_vec(),
            vec![file_entry_with(
                "pinned.bin",
                b"pinned",
                &canonical,
                &f.old,
                Some(1_700_000_000_000_000_000),
            )],
        );
        dirs.insert(
            b"dirty".to_vec(),
            vec![file_entry_with(
                &format!("step-{step}.bin"),
                format!("step-{step}").as_bytes(),
                &f.items["new"],
                &f.new,
                Some(1_700_000_000_000_000_000 + step as i64),
            )],
        );
        dirs
    };

    let (ns0, _) = MapNamespace::new(make_tree(0));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns0)));
    let (mut current, root0) = f.prepare(&request).await;
    f.install(root0).await;

    let dirty = BTreeSet::from([request.plan.root.key.clone(), b"dirty".to_vec()]);
    // Exceed MAX_DERIVED_GENERATIONS (64) while keeping `clean` pinned to Gen 1's slab!
    let total_steps = crate::MAX_DERIVED_GENERATIONS as usize + 4;
    for step in 1..=total_steps {
        let (ns, _) = MapNamespace::new(make_tree(step));
        f.catalog = f.catalog.clone().with_derived_namespace(Some(Arc::new(ns)));
        let cand = f.catalog.begin_derived(&mount, &request).await.unwrap();
        let root = f
            .catalog
            .complete_derived_with_reuse(
                &mount,
                &cand.binding,
                &cand.binding.plan,
                Some((&current.binding, &dirty)),
            )
            .await
            .unwrap();
        f.install(root).await;
        f.retire(&current.binding.generation_id).await;
        current = f
            .catalog
            .derived_generations(&mount)
            .await
            .unwrap()
            .into_iter()
            .find(|g| g.phase == DerivedPhase::Current)
            .unwrap();
    }

    // Gen 1's clean subtree is still readable after 68 partial refreshes!
    let public = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let clean = f
        .catalog
        .lookup(&mount, public.occurrence_id, "clean")
        .await
        .unwrap();
    let pinned = f
        .catalog
        .lookup(&mount, clean.occurrence_id, "pinned.bin")
        .await
        .unwrap();
    assert_eq!(pinned.file.as_ref(), Some(&f.old));
    assert_eq!(f.headers().await, 1);
    assert_eq!(
        vfs_slab::Entity::find()
            .filter(vfs_slab::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        1
    );

    // Full rebuild + retire releases the Gen 1 slab cleanly with zero leaks.
    let (_full, full_root) = f.prepare(&request).await;
    let full_seq = full_root.root.occurrence_id.0 as i64;
    f.install(full_root).await;
    f.retire(&current.binding.generation_id).await;
    assert_eq!(
        vfs_entry::Entity::find()
            .filter(vfs_entry::Column::MountId.eq(&mount))
            .filter(vfs_entry::Column::GenerationSequence.ne(full_seq))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        vfs_slab::Entity::find()
            .filter(vfs_slab::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        vfs_subtree::Entity::find()
            .filter(vfs_subtree::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        vfs_reclaim::Entity::find()
            .filter(vfs_reclaim::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    f.close().await;
}

#[tokio::test]
async fn live_directories_preserve_shared_subtrees_and_changes_across_cow_partial_refreshes() {
    struct LiveMapNamespace(MapNamespace);
    impl DerivedNamespace for LiveMapNamespace {
        fn live_directories(&self, _plan: &DerivedPlan) -> bool {
            true
        }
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
            self.0.page(binding, directory, after, limit)
        }
    }

    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let make_dirs = |include_extra: bool| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            request.plan.root.key.clone(),
            vec![
                dir_entry("2026-12-01", b"2026-12-01", Some(1_700_000_001_000_000_000)),
                dir_entry("2026-12-02", b"2026-12-02", Some(1_700_000_002_000_000_000)),
            ],
        );
        dirs.insert(
            b"2026-12-01".to_vec(),
            vec![dir_entry(
                "video",
                b"2026-12-01/video",
                Some(1_700_000_001_500_000_000),
            )],
        );
        dirs.insert(
            b"2026-12-01/video".to_vec(),
            vec![file_entry_with(
                "clip-1.bin",
                b"clip-1",
                &f.items["old"],
                &f.old,
                Some(1_700_000_001_500_000_000),
            )],
        );
        dirs.insert(
            b"2026-12-02".to_vec(),
            vec![dir_entry(
                "video",
                b"2026-12-02/video",
                Some(1_700_000_002_500_000_000),
            )],
        );
        let mut day2_files = vec![file_entry_with(
            "clip-2.bin",
            b"clip-2",
            &f.items["old"],
            &f.old,
            Some(1_700_000_002_500_000_000),
        )];
        if include_extra {
            day2_files.push(file_entry_with(
                "clip-3.bin",
                b"clip-3",
                &f.items["new"],
                &f.new,
                Some(1_700_000_002_600_000_000),
            ));
        }
        dirs.insert(b"2026-12-02/video".to_vec(), day2_files);
        dirs
    };

    let (ns1, _) = MapNamespace::new(make_dirs(false));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(LiveMapNamespace(ns1))));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;
    f.catalog.register_live_derived(&mount).await.unwrap();

    let public = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let day1 = f
        .catalog
        .lookup_native(
            &mount,
            public.occurrence_id,
            public.native_incarnation,
            "2026-12-01",
            |_| Ok(true),
        )
        .await
        .unwrap()
        .entry;
    let day1_vid = f
        .catalog
        .lookup_native(
            &mount,
            day1.occurrence_id,
            day1.native_incarnation,
            "video",
            |_| Ok(true),
        )
        .await
        .unwrap()
        .entry;
    let day2 = f
        .catalog
        .lookup_native(
            &mount,
            public.occurrence_id,
            public.native_incarnation,
            "2026-12-02",
            |_| Ok(true),
        )
        .await
        .unwrap()
        .entry;
    let day2_vid = f
        .catalog
        .lookup_native(
            &mount,
            day2.occurrence_id,
            day2.native_incarnation,
            "video",
            |_| Ok(true),
        )
        .await
        .unwrap()
        .entry;

    // Partial CoW refresh: only 2026-12-02/video is dirty; 2026-12-01 is CoW-shared!
    let (ns2, _) = MapNamespace::new(make_dirs(true));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(LiveMapNamespace(ns2))));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([
        request.plan.root.key.clone(),
        b"2026-12-02".to_vec(),
        b"2026-12-02/video".to_vec(),
    ]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty)),
        )
        .await
        .unwrap();
    let switch = GenerationSwitch {
        operation_id: id(),
        next: root2,
        expected: Some(public.stamp()),
    };
    let held = vec![
        public.occurrence_id,
        day1.occurrence_id,
        day1_vid.occurrence_id,
        day2.occurrence_id,
        day2_vid.occurrence_id,
    ];
    let changes = f.catalog.live_changes(&switch, &held).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].kind, crate::LiveChangeKind::Addition);
    assert_eq!(changes[0].member.entry.name, "clip-3.bin");
    assert_eq!(changes[0].member.entry.parent, day2_vid.occurrence_id);

    f.catalog.publish_live_derived(&switch).await.unwrap();
    f.retire(&gen1.binding.generation_id).await;

    // Shared 2026-12-01/video remains readable through live directory alias after Gen 1 is pruned!
    let shared_clip = f
        .catalog
        .lookup_native(
            &mount,
            day1_vid.occurrence_id,
            day1_vid.native_incarnation,
            "clip-1.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(shared_clip.entry.file.as_ref(), Some(&f.old));
    assert_eq!(shared_clip.attributes.link_count, 2);
    assert_eq!(
        shared_clip.attributes.modify_time_ns,
        1_700_000_001_500_000_000
    );
    let (page, _dots) = f
        .catalog
        .live_directory_page(
            &mount,
            NativePageRequest {
                directory: day1_vid.occurrence_id,
                native_incarnation: day1_vid.native_incarnation,
                after: "",
                limit: 32,
                has_lease: false,
            },
            None,
            false,
            day1_vid.file_id,
        )
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].entry.name, "clip-1.bin");
    assert_eq!(page.entries[0].attributes.link_count, 2);

    let added_clip = f
        .catalog
        .lookup_native(
            &mount,
            day2_vid.occurrence_id,
            day2_vid.native_incarnation,
            "clip-3.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(added_clip.entry.file.as_ref(), Some(&f.new));
    f.close().await;
}

#[tokio::test]
async fn discarding_child_share_candidate_does_not_reclaim_descendants_of_referenced_ancestor() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    // G1: root -> A -> B -> file.bin (with old item later deleted from graph so catalog holds the only CAS pin).
    let mut dirs = BTreeMap::new();
    dirs.insert(
        request.plan.root.key.clone(),
        vec![dir_entry("A", b"A", Some(1_700_000_000_000_000_000))],
    );
    dirs.insert(
        b"A".to_vec(),
        vec![dir_entry("B", b"A/B", Some(1_700_000_000_000_000_001))],
    );
    dirs.insert(
        b"A/B".to_vec(),
        vec![file_entry_with(
            "file.bin",
            b"file.bin",
            &f.items["old"],
            &f.old,
            Some(1_700_000_000_000_000_002),
        )],
    );
    let (ns1, _) = MapNamespace::new(dirs.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;

    // Delete canonical item from graph so G1's vfs_entry row is the sole CAS pin for f.old.hash.
    f.mutate(&[ItemMutation::Delete {
        item: reference(&f.items["old"]),
    }])
    .await;

    // G2 shares G1's A (dirty root only); retire & prune G1 into a slab.
    let (ns2, _) = MapNamespace::new(dirs.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty2 = BTreeSet::from([request.plan.root.key.clone()]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty2)),
        )
        .await
        .unwrap();
    f.install(root2).await;
    f.retire(&gen1.binding.generation_id).await;

    // G3 candidate dirties root + A so it creates a direct CoW edge to (G1, B), then is discarded!
    let gen2 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let (ns3, _) = MapNamespace::new(dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns3)));
    let cand3 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty3 = BTreeSet::from([request.plan.root.key.clone(), b"A".to_vec()]);
    let root3 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            Some((&gen2.binding, &dirty3)),
        )
        .await
        .unwrap();
    assert!(f.catalog.discard_derived_candidate(&root3).await.unwrap());
    while f.catalog.prune_derived(&mount).await.unwrap() {}

    // G2's A/B/file.bin and its CAS pin MUST remain completely intact!
    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dir_a = f
        .catalog
        .lookup(&mount, pub2.occurrence_id, "A")
        .await
        .unwrap();
    let dir_b = f
        .catalog
        .lookup(&mount, dir_a.occurrence_id, "B")
        .await
        .unwrap();
    let file = f
        .catalog
        .lookup(&mount, dir_b.occurrence_id, "file.bin")
        .await
        .unwrap();
    assert_eq!(file.file.as_ref(), Some(&f.old));
    let tx = f.catalog.begin().await.unwrap();
    assert!(
        CatalogStore::derived_file_in_use(&tx, &f.old.hash)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();

    // Full empty rebuild replaces G2; retiring & pruning G2 reclaims G1's A/B/file.bin and releases CAS pin.
    let mut empty = BTreeMap::new();
    empty.insert(request.plan.root.key.clone(), Vec::new());
    let (ns4, _) = MapNamespace::new(empty);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns4)));
    let (_gen4, root4) = f.prepare(&request).await;
    f.install(root4).await;
    f.retire(&gen2.binding.generation_id).await;

    assert_eq!(
        vfs_entry::Entity::find()
            .filter(vfs_entry::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        vfs_slab::Entity::find()
            .filter(vfs_slab::Column::MountId.eq(&mount))
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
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
async fn shared_fast_reads_reject_cross_boundary_dropped_and_preparing_physical_rows() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();

    let mut req_b1 = f.request(&id(), false);
    req_b1.name = "view-1".into();
    req_b1.plan.root.key = b"root-b1".to_vec();
    let mut req_b2 = f.request(&id(), false);
    req_b2.name = "view-2".into();
    req_b2.plan.root.key = b"root-b2".to_vec();

    // B1 Gen 1 has kept/keep.bin and dropped/drop.bin.
    let mut b1_g1_dirs = BTreeMap::new();
    b1_g1_dirs.insert(
        b"root-b1".to_vec(),
        vec![
            dir_entry("kept", b"kept", Some(1_700_000_000_000_000_000)),
            dir_entry("dropped", b"dropped", Some(1_700_000_000_000_000_000)),
        ],
    );
    b1_g1_dirs.insert(
        b"kept".to_vec(),
        vec![file_entry_with(
            "keep.bin",
            b"keep",
            &f.items["old"],
            &f.old,
            None,
        )],
    );
    b1_g1_dirs.insert(
        b"dropped".to_vec(),
        vec![file_entry_with(
            "drop.bin",
            b"drop",
            &f.items["new"],
            &f.new,
            None,
        )],
    );
    let (ns_b1_1, _) = MapNamespace::new(b1_g1_dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_b1_1)));
    let (b1_gen1, b1_root1) = f.prepare(&req_b1).await;
    super::generation::install_catalog(&f.catalog, &mount, b1_root1, None).await;
    let pub_b1_1 = f
        .catalog
        .lookup(&mount, req_b1.parent, "view-1")
        .await
        .unwrap();
    let b1_dropped_dir = f
        .catalog
        .lookup(&mount, pub_b1_1.occurrence_id, "dropped")
        .await
        .unwrap();
    let b1_dropped_file = f
        .catalog
        .lookup(&mount, b1_dropped_dir.occurrence_id, "drop.bin")
        .await
        .unwrap();

    // B1 Gen 2 shares `kept` and DROPS `dropped` (leaving B1 Gen 1 retiring so its physical rows still exist).
    let mut b1_g2_dirs = BTreeMap::new();
    b1_g2_dirs.insert(
        b"root-b1".to_vec(),
        vec![dir_entry("kept", b"kept", Some(1_700_000_000_000_000_000))],
    );
    let (ns_b1_2, _) = MapNamespace::new(b1_g2_dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_b1_2)));
    let cand_b1_2 = f.catalog.begin_derived(&mount, &req_b1).await.unwrap();
    let dirty_b1_2 = BTreeSet::from([b"root-b1".to_vec()]);
    let b1_root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand_b1_2.binding,
            &cand_b1_2.binding.plan,
            Some((&b1_gen1.binding, &dirty_b1_2)),
        )
        .await
        .unwrap();
    super::generation::install_catalog(&f.catalog, &mount, b1_root2, Some(pub_b1_1.stamp())).await;

    // B2 Gen 1 has its own independent tree on a separate boundary (higher gen_seq than B1 Gen 1!).
    let mut b2_dirs = BTreeMap::new();
    b2_dirs.insert(
        b"root-b2".to_vec(),
        vec![dir_entry(
            "other",
            b"b2-other",
            Some(1_700_000_000_000_000_000),
        )],
    );
    b2_dirs.insert(
        b"b2-other".to_vec(),
        vec![file_entry_with(
            "other.bin",
            b"b2-other-file",
            &f.items["old"],
            &f.old,
            None,
        )],
    );
    let (ns_b2, _) = MapNamespace::new(b2_dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns_b2)));
    let (b2_gen1, b2_root1) = f.prepare(&req_b2).await;
    super::generation::install_catalog(&f.catalog, &mount, b2_root1, None).await;

    let b1_g2_ordinal = crate::entities::derived::Entity::find_by_id((
        mount.clone(),
        cand_b1_2.binding.generation_id.clone(),
    ))
    .one(f.store.connection())
    .await
    .unwrap()
    .unwrap()
    .gen_ordinal;
    let b2_g1_ordinal = crate::entities::derived::Entity::find_by_id((
        mount.clone(),
        b2_gen1.binding.generation_id.clone(),
    ))
    .one(f.store.connection())
    .await
    .unwrap()
    .unwrap()
    .gen_ordinal;

    // Forged shared OccurrenceIds:
    // (a) B2 ordinal paired with B1 Gen 1's physical dropped dir & file (cross-boundary!)
    // (b) B1 Gen 2 ordinal paired with B1 Gen 1's dropped dir & file (dropped slice!)
    let forged_cases = [
        (
            crate::derived::shared::encode_shared_occurrence(
                b2_g1_ordinal,
                b1_dropped_dir.occurrence_id.0 as i64,
            )
            .unwrap(),
            b1_dropped_dir.native_incarnation,
        ),
        (
            crate::derived::shared::encode_shared_occurrence(
                b2_g1_ordinal,
                b1_dropped_file.occurrence_id.0 as i64,
            )
            .unwrap(),
            b1_dropped_file.native_incarnation,
        ),
        (
            crate::derived::shared::encode_shared_occurrence(
                b1_g2_ordinal,
                b1_dropped_dir.occurrence_id.0 as i64,
            )
            .unwrap(),
            b1_dropped_dir.native_incarnation,
        ),
        (
            crate::derived::shared::encode_shared_occurrence(
                b1_g2_ordinal,
                b1_dropped_file.occurrence_id.0 as i64,
            )
            .unwrap(),
            b1_dropped_file.native_incarnation,
        ),
    ];

    for (forged_id, native) in forged_cases {
        assert!(matches!(
            f.catalog.get(&mount, forged_id).await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog.attributes(&mount, forged_id).await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog.attributes_native(&mount, forged_id, native).await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog.lookup(&mount, forged_id, "drop.bin").await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog
                .lookup_native(&mount, forged_id, native, "drop.bin", |_| Ok(true))
                .await,
            Err(CatalogError::NotFound)
        ));
        assert!(matches!(
            f.catalog.page(&mount, forged_id, "", 32).await,
            Err(CatalogError::NotFound)
        ));
        assert!(
            f.catalog
                .page_native(
                    &mount,
                    NativePageRequest {
                        directory: forged_id,
                        native_incarnation: native,
                        after: "",
                        limit: 32,
                        has_lease: false,
                    },
                    |_| Ok(NativeDirectoryAccess::Held(true)),
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            f.catalog
                .begin_directory_native(&mount, forged_id, native, |_| Ok(true))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            f.catalog
                .get_xattr_native_admitted(&mount, forged_id, native, "user.any", |_| Ok(()))
                .await,
            Err(CatalogError::NotFound)
        ));
    }
    f.close().await;
}

#[tokio::test]
async fn overlapping_ancestor_and_descendant_slices_materialize_separately_with_exact_links() {
    for ancestor_first in [true, false] {
        let mut f = Materialized::open().await;
        let mount = f.config.mount_id.clone();
        let request = f.request(&id(), false);

        // G1: root -> A -> B -> f.bin (link_count == 1).
        let mut dirs1 = BTreeMap::new();
        dirs1.insert(
            request.plan.root.key.clone(),
            vec![dir_entry("A", b"A", Some(1_700_000_000_000_000_000))],
        );
        dirs1.insert(
            b"A".to_vec(),
            vec![dir_entry("B", b"B", Some(1_700_000_000_000_000_001))],
        );
        dirs1.insert(
            b"B".to_vec(),
            vec![file_entry_with(
                "f.bin",
                b"f.bin",
                &f.items["old"],
                &f.old,
                Some(1_700_000_000_000_000_002),
            )],
        );
        let (ns1, _) = MapNamespace::new(dirs1.clone());
        f.catalog = f
            .catalog
            .clone()
            .with_derived_namespace(Some(Arc::new(ns1)));
        let (gen1, root1) = f.prepare(&request).await;
        f.install(root1).await;

        // G2: partial refresh (only root dirty) exposes BOTH clean A (containing B/f.bin) AND clean B at root!
        let mut dirs2 = dirs1;
        let root_children = if ancestor_first {
            vec![
                dir_entry("A", b"A", Some(1_700_000_000_000_000_000)),
                dir_entry("B", b"B", Some(1_700_000_000_000_000_001)),
            ]
        } else {
            vec![
                dir_entry("B", b"B", Some(1_700_000_000_000_000_001)),
                dir_entry("A", b"A", Some(1_700_000_000_000_000_000)),
            ]
        };
        dirs2.insert(request.plan.root.key.clone(), root_children);
        let (ns2, _) = MapNamespace::new(dirs2);
        f.catalog = f
            .catalog
            .clone()
            .with_derived_namespace(Some(Arc::new(ns2)));
        let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
        let dirty = BTreeSet::from([request.plan.root.key.clone()]);
        let root2 = f
            .catalog
            .complete_derived_with_reuse(
                &mount,
                &cand2.binding,
                &cand2.binding.plan,
                Some((&gen1.binding, &dirty)),
            )
            .await
            .unwrap();
        f.install(root2).await;

        let pub2 = f
            .catalog
            .lookup(&mount, request.parent, &request.name)
            .await
            .unwrap();
        let a_dir = f
            .catalog
            .lookup(&mount, pub2.occurrence_id, "A")
            .await
            .unwrap();
        let ab_dir = f
            .catalog
            .lookup(&mount, a_dir.occurrence_id, "B")
            .await
            .unwrap();
        let ab_f = f
            .catalog
            .lookup_native(
                &mount,
                ab_dir.occurrence_id,
                ab_dir.native_incarnation,
                "f.bin",
                |_| Ok(false),
            )
            .await
            .unwrap();
        let root_b_dir = f
            .catalog
            .lookup(&mount, pub2.occurrence_id, "B")
            .await
            .unwrap();
        let b_f = f
            .catalog
            .lookup_native(
                &mount,
                root_b_dir.occurrence_id,
                root_b_dir.native_incarnation,
                "f.bin",
                |_| Ok(false),
            )
            .await
            .unwrap();

        assert_ne!(
            ab_f.entry.occurrence_id, b_f.entry.occurrence_id,
            "ancestor_first={ancestor_first}: overlapping slices must expose distinct OccurrenceIds"
        );
        assert_eq!(ab_f.entry.file_id, b_f.entry.file_id);
        assert_eq!(
            ab_f.attributes.link_count, 2,
            "ancestor_first={ancestor_first}: A/B/f.bin must report link_count == 2"
        );
        assert_eq!(
            b_f.attributes.link_count, 2,
            "ancestor_first={ancestor_first}: B/f.bin must report link_count == 2"
        );
        assert_eq!(
            f.catalog
                .attributes_native(
                    &mount,
                    ab_f.entry.occurrence_id,
                    ab_f.entry.native_incarnation
                )
                .await
                .unwrap()
                .attributes
                .link_count,
            2
        );
        assert_eq!(
            f.catalog
                .attributes_native(
                    &mount,
                    b_f.entry.occurrence_id,
                    b_f.entry.native_incarnation
                )
                .await
                .unwrap()
                .attributes
                .link_count,
            2
        );

        f.retire(&gen1.binding.generation_id).await;
        // Both occurrences remain readable after G1 is archived into a slab.
        assert_eq!(
            f.catalog
                .attributes_native(
                    &mount,
                    ab_f.entry.occurrence_id,
                    ab_f.entry.native_incarnation
                )
                .await
                .unwrap()
                .attributes
                .link_count,
            2
        );
        assert_eq!(
            f.catalog
                .attributes_native(
                    &mount,
                    b_f.entry.occurrence_id,
                    b_f.entry.native_incarnation
                )
                .await
                .unwrap()
                .attributes
                .link_count,
            2
        );
        f.close().await;
    }
}

#[tokio::test]
async fn directory_generation_uses_viewing_generation_for_nested_shared_directory() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let mut dirs = BTreeMap::new();
    dirs.insert(
        request.plan.root.key.clone(),
        vec![dir_entry("A", b"A", None)],
    );
    dirs.insert(b"A".to_vec(), vec![dir_entry("B", b"A/B", None)]);
    dirs.insert(
        b"A/B".to_vec(),
        vec![file_entry_with(
            "leaf.bin",
            b"leaf",
            &f.items["old"],
            &f.old,
            None,
        )],
    );
    let (ns1, _) = MapNamespace::new(dirs.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;

    let (ns2, _) = MapNamespace::new(dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root2).await;

    // Retire & prune G1 completely so G1's derived header is deleted into a slab!
    f.retire(&gen1.binding.generation_id).await;

    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dir_a = f
        .catalog
        .lookup(&mount, pub2.occurrence_id, "A")
        .await
        .unwrap();
    let dir_b = f
        .catalog
        .lookup(&mount, dir_a.occurrence_id, "B")
        .await
        .unwrap();
    assert!(crate::shared_occurrence_ordinal(dir_b.occurrence_id).is_some());
    let activation = f
        .catalog
        .directory_generation(&mount, dir_b.occurrence_id)
        .await
        .unwrap();
    assert_eq!(activation, pub2.occurrence_id.0.to_string());
    f.close().await;
}

#[tokio::test]
async fn retirement_queries_stay_within_sqlite_bind_limit_above_33k_unshared_directories() {
    use sea_orm::IntoActiveModel;

    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let mut dirs = BTreeMap::new();
    dirs.insert(
        request.plan.root.key.clone(),
        vec![
            dir_entry("keep", b"keep", None),
            dir_entry("drop", b"drop", None),
        ],
    );
    dirs.insert(
        b"keep".to_vec(),
        vec![file_entry_with(
            "pinned.bin",
            b"pinned",
            &f.items["old"],
            &f.old,
            None,
        )],
    );
    dirs.insert(b"drop".to_vec(), Vec::new());

    let (ns1, _) = MapNamespace::new(dirs.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    let gen1_seq = root1.root.occurrence_id.0 as i64;
    let gen1_root = root1.root.occurrence_id.0 as i64;
    f.install(root1).await;

    // G2 shares `keep` (giving G1 an incoming vfs_subtree edge) and drops `drop`.
    let mut dirs2 = BTreeMap::new();
    dirs2.insert(
        request.plan.root.key.clone(),
        vec![dir_entry("keep", b"keep", None)],
    );
    let (ns2, _) = MapNamespace::new(dirs2);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root2).await;

    // Bulk-insert 33,000 unshared directory rows into retiring G1 (exceeding SQLite's 32,766 limit).
    let tx = f.catalog.begin().await.unwrap();
    let base_inode = 1_000_000_i64;
    let extra_dirs = 33_000_i64;
    for start in (0..extra_dirs).step_by(500) {
        let end = std::cmp::min(start + 500, extra_dirs);
        let batch: Vec<_> = (start..end)
            .map(|i| {
                let inode = base_inode + i;
                vfs_entry::Model {
                    mount_id: mount.clone(),
                    child_inode: inode,
                    generation_sequence: gen1_seq,
                    product_key: format!("unshared-{i}").into_bytes(),
                    parent_inode: gen1_root,
                    parent_file_id: 2,
                    sort_order: 100 + i,
                    name: format!("u-{i}"),
                    kind: 1,
                    file_id: inode,
                    native_incarnation: inode,
                    entry_id: format!("e-{i}"),
                    canonical_item_id: gen1.binding.generation_id.clone(),
                    item_key: None,
                    cas_hash: None,
                    size: None,
                    media_type: None,
                    revision: 1,
                    link_count: 1,
                    mtime_ns: 1,
                    semantic_mtime: false,
                    children_gen: gen1_seq,
                    children_parent_inode: inode,
                    subtree_nodes: 0,
                }
                .into_active_model()
            })
            .collect();
        vfs_entry::Entity::insert_many(batch)
            .exec_without_returning(&tx)
            .await
            .unwrap();
    }
    crate::entities::mount::Entity::update_many()
        .col_expr(
            crate::entities::mount::Column::RealizedEntries,
            sea_orm::sea_query::Expr::col(crate::entities::mount::Column::RealizedEntries)
                .add(extra_dirs),
        )
        .filter(crate::entities::mount::Column::MountId.eq(&mount))
        .exec(&tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // Enumerate & trim batches of retiring G1 without hitting SQLite's variable limit!
    let mut cursor = OccurrenceId(0);
    let mut total_seen = 0usize;
    loop {
        let batch = f
            .catalog
            .retiring_batch(&mount, &gen1.binding.generation_id, cursor)
            .await
            .unwrap();
        if batch.is_empty() {
            break;
        }
        cursor = *batch.last().unwrap();
        total_seen += batch.len();
        f.catalog
            .trim_retiring_batch(&mount, &gen1.binding.generation_id, &batch)
            .await
            .unwrap();
    }
    assert!(total_seen >= 33_000);

    // G2's shared `keep/pinned.bin` MUST remain untouched and readable!
    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let keep = f
        .catalog
        .lookup(&mount, pub2.occurrence_id, "keep")
        .await
        .unwrap();
    let pinned = f
        .catalog
        .lookup(&mount, keep.occurrence_id, "pinned.bin")
        .await
        .unwrap();
    assert_eq!(pinned.file.as_ref(), Some(&f.old));
    f.close().await;
}

#[tokio::test]
async fn schema_indexes_reference_real_columns_including_slab_gen_seq() {
    let f = Materialized::open().await;
    let index_rows = f
        .store
        .connection()
        .query_all_raw(Statement::from_string(
            DbBackend::Sqlite,
            "SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'weft_mount_%' ORDER BY name",
        ))
        .await
        .unwrap();
    assert!(!index_rows.is_empty());
    let mut slab_cols = Vec::new();
    for idx in index_rows {
        let name: String = idx.try_get("", "name").unwrap();
        let info = f
            .store
            .connection()
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                format!("PRAGMA index_info('{name}')"),
            ))
            .await
            .unwrap();
        assert!(!info.is_empty(), "index {name} has no columns");
        for col in info {
            let cid: i64 = col.try_get("", "cid").unwrap();
            let col_name: Option<String> = col.try_get("", "name").unwrap();
            assert!(
                cid >= 0 && col_name.is_some(),
                "index {name} contains expression/literal instead of a real table column (cid={cid}, name={col_name:?})"
            );
            if name == "weft_mount_vfs_slab_space" {
                slab_cols.push(col_name.unwrap());
            }
        }
    }
    assert_eq!(
        slab_cols,
        vec!["app_id", "workspace_id", "mount_id", "gen_seq"]
    );
    f.close().await;
}

#[tokio::test]
async fn full_refresh_preserves_unchanged_file_versions_and_advances_changed_bytes() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let keep_item = f.items["old"].clone();
    let change_item = f.items["new"].clone();

    let ts_keep = 1_700_010_000_000_000_000_i64;
    let ts_change_1 = 1_700_020_000_000_000_000_i64;
    let ts_change_2 = 1_700_030_000_000_000_000_i64;

    let build = |keep_mtime: i64, change_file: &ItemFile, change_mtime: i64| {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            request.plan.root.key.clone(),
            vec![
                file_entry_with("keep.bin", b"keep", &keep_item, &f.old, Some(keep_mtime)),
                file_entry_with(
                    "change.bin",
                    b"change",
                    &change_item,
                    change_file,
                    Some(change_mtime),
                ),
            ],
        );
        dirs
    };

    let (ns1, _) = MapNamespace::new(build(ts_keep, &f.old, ts_change_1));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (_gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;
    let pub1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let keep1 = f
        .catalog
        .lookup_native(
            &mount,
            pub1.occurrence_id,
            pub1.native_incarnation,
            "keep.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let change1 = f
        .catalog
        .lookup_native(
            &mount,
            pub1.occurrence_id,
            pub1.native_incarnation,
            "change.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();

    // Perform a FULL refresh (no reuse!) where keep.bin keeps the same bytes (with a different mtime supplied)
    // and change.bin changes bytes (old -> new).
    f.mutate(&[ItemMutation::SetFile {
        item: ItemRef::Id(change_item.clone()),
        file: f.new.clone(),
    }])
    .await;
    let (ns2, _) = MapNamespace::new(build(ts_keep + 999, &f.new, ts_change_2));
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let (_gen2, root2) = f.prepare(&request).await;
    f.install(root2).await;
    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let keep2 = f
        .catalog
        .lookup_native(
            &mount,
            pub2.occurrence_id,
            pub2.native_incarnation,
            "keep.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let change2 = f
        .catalog
        .lookup_native(
            &mount,
            pub2.occurrence_id,
            pub2.native_incarnation,
            "change.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();

    assert_eq!(keep2.entry.file_id, keep1.entry.file_id);
    assert_eq!(
        keep2.entry.native_incarnation,
        keep1.entry.native_incarnation
    );
    assert_eq!(keep2.revision, keep1.revision);
    assert_eq!(keep2.attributes.modify_time_ns, ts_keep);

    assert_eq!(change2.entry.file_id, change1.entry.file_id);
    assert_ne!(
        change2.entry.native_incarnation,
        change1.entry.native_incarnation
    );
    assert!(change2.revision > change1.revision);
    assert_eq!(change2.attributes.modify_time_ns, ts_change_2);
    f.close().await;
}

#[tokio::test]
async fn raw_inode_allocation_stops_before_shared_occurrence_reserved_band() {
    let f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let limit = crate::derived::shared::FIRST_RESERVED_OCCURRENCE;

    let tx = f.catalog.begin().await.unwrap();
    crate::entities::mount::Entity::update_many()
        .col_expr(
            crate::entities::mount::Column::NextOccurrenceId,
            sea_orm::sea_query::Expr::val(limit - 1),
        )
        .filter(crate::entities::mount::Column::MountId.eq(&mount))
        .exec(&tx)
        .await
        .unwrap();
    // Asking for 2 inodes would cross into the reserved band -> Capacity error.
    assert!(matches!(
        crate::catalog::allocate_many(&tx, &mount, 2).await,
        Err(CatalogError::Capacity)
    ));
    // Asking for 1 inode allocates the highest valid 37-bit physical inode (SHARED_INODE_MASK).
    let last_valid = crate::catalog::allocate_many(&tx, &mount, 1).await.unwrap();
    assert_eq!(last_valid as u64, crate::derived::shared::SHARED_INODE_MASK);
    let encoded = crate::derived::shared::encode_shared_occurrence(1, last_valid).unwrap();
    assert_eq!(
        crate::derived::shared::decode_shared_occurrence(encoded),
        Some((1, last_valid))
    );
    // One more allocation hits FIRST_RESERVED_OCCURRENCE -> Capacity error.
    assert!(matches!(
        crate::catalog::allocate_many(&tx, &mount, 1).await,
        Err(CatalogError::Capacity)
    ));
    tx.rollback().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn sqlite_item_rebuild_rejects_missing_vfs_slab_table_and_keeps_rebuild_required() {
    let f = Materialized::open().await;
    let space = f.config.space.clone();

    // Corrupt mount catalog schema by dropping weft_mount_vfs_slab.
    f.store
        .connection()
        .execute_unprepared("DROP TABLE weft_mount_vfs_slab")
        .await
        .unwrap();
    let err = f.store.item_rebuild(&space).await.unwrap_err();
    assert!(
        matches!(err, weft_storage::items::ItemError::Schema),
        "missing weft_mount_vfs_slab must fail closed with ItemError::Schema, got {err:?}"
    );
    f.close().await;
}

#[tokio::test]
async fn cow_shared_directory_exposes_generation_scoped_native_incarnation() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let mut dirs = BTreeMap::new();
    dirs.insert(
        request.plan.root.key.clone(),
        vec![dir_entry("tier", b"tier", None)],
    );
    dirs.insert(
        b"tier".to_vec(),
        vec![dir_entry("band", b"tier/band", None)],
    );
    dirs.insert(
        b"tier/band".to_vec(),
        vec![file_entry_with(
            "leaf.bin",
            b"leaf",
            &f.items["old"],
            &f.old,
            None,
        )],
    );

    let (ns1, _) = MapNamespace::new(dirs.clone());
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns1)));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;

    let pub1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let g1_tier = f
        .catalog
        .lookup_native(
            &mount,
            pub1.occurrence_id,
            pub1.native_incarnation,
            "tier",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let g1_band = f
        .catalog
        .lookup_native(
            &mount,
            g1_tier.entry.occurrence_id,
            g1_tier.entry.native_incarnation,
            "band",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let g1_leaf = f
        .catalog
        .lookup_native(
            &mount,
            g1_band.entry.occurrence_id,
            g1_band.entry.native_incarnation,
            "leaf.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();

    // Build G2 reusing `tier` (clean) so `band` and `leaf.bin` are CoW-shared from G1.
    let (ns2, _) = MapNamespace::new(dirs);
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ns2)));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    let root2 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand2.binding,
            &cand2.binding.plan,
            Some((&gen1.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root2).await;

    let pub2 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let g2_tier = f
        .catalog
        .lookup_native(
            &mount,
            pub2.occurrence_id,
            pub2.native_incarnation,
            "tier",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let g2_band_lookup = f
        .catalog
        .lookup(&mount, g2_tier.entry.occurrence_id, "band")
        .await
        .unwrap();
    let g2_band_native = f
        .catalog
        .lookup_native(
            &mount,
            g2_tier.entry.occurrence_id,
            g2_tier.entry.native_incarnation,
            "band",
            |_| Ok(false),
        )
        .await
        .unwrap();

    // Shared directory MUST have generation-scoped occurrence_id AND native_incarnation,
    // distinct from G1's raw incarnation even though file_id is preserved.
    assert!(crate::shared_occurrence_ordinal(g2_band_lookup.occurrence_id).is_some());
    assert_eq!(g2_band_lookup.file_id, g1_band.entry.file_id);
    assert_eq!(
        g2_band_lookup.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );
    assert_ne!(
        g2_band_lookup.native_incarnation,
        g1_band.entry.native_incarnation
    );
    assert_eq!(
        g2_band_native.entry.occurrence_id,
        g2_band_lookup.occurrence_id
    );
    assert_eq!(
        g2_band_native.entry.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    // page, page_native, get, attributes, attributes_native, attributes_native_page,
    // and begin_directory_native must all expose and validate the generation-scoped incarnation.
    let page = f
        .catalog
        .page(&mount, g2_tier.entry.occurrence_id, "", 16)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    let native_page = f
        .catalog
        .page_native(
            &mount,
            NativePageRequest {
                directory: g2_tier.entry.occurrence_id,
                native_incarnation: g2_tier.entry.native_incarnation,
                after: "",
                limit: 16,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(false)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(native_page.entries.len(), 1);
    assert_eq!(
        native_page.entries[0].entry.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    let got = f
        .catalog
        .get(&mount, g2_band_lookup.occurrence_id)
        .await
        .unwrap();
    assert_eq!(got.native_incarnation, g2_band_lookup.occurrence_id.0);

    let attrs = f
        .catalog
        .attributes(&mount, g2_band_lookup.occurrence_id)
        .await
        .unwrap();
    assert_eq!(
        attrs.entry.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    let attrs_native = f
        .catalog
        .attributes_native(
            &mount,
            g2_band_lookup.occurrence_id,
            g2_band_lookup.native_incarnation,
        )
        .await
        .unwrap();
    assert_eq!(
        attrs_native.entry.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    let attrs_batch = f
        .catalog
        .attributes_native_page(
            &mount,
            &[(
                g2_band_lookup.occurrence_id,
                g2_band_lookup.native_incarnation,
            )],
        )
        .await
        .unwrap();
    assert_eq!(attrs_batch.len(), 1);
    assert_eq!(
        attrs_batch[0].entry.native_incarnation,
        g2_band_lookup.occurrence_id.0
    );

    // Passing G1's raw incarnation against G2's shared directory must be rejected.
    assert!(matches!(
        f.catalog
            .attributes_native(
                &mount,
                g2_band_lookup.occurrence_id,
                g1_band.entry.native_incarnation
            )
            .await,
        Err(CatalogError::NotFound)
    ));
    assert!(matches!(
        f.catalog
            .lookup_native(
                &mount,
                g2_band_lookup.occurrence_id,
                g1_band.entry.native_incarnation,
                "leaf.bin",
                |_| Ok(false),
            )
            .await,
        Err(CatalogError::NotFound)
    ));
    assert!(matches!(
        f.catalog
            .page_native(
                &mount,
                NativePageRequest {
                    directory: g2_band_lookup.occurrence_id,
                    native_incarnation: g1_band.entry.native_incarnation,
                    after: "",
                    limit: 16,
                    has_lease: false,
                },
                |_| Ok(NativeDirectoryAccess::Held(false)),
            )
            .await,
        Err(CatalogError::NotFound)
    ));

    // Navigating through G2's shared directory with its generation-scoped incarnation works,
    // and its shared file keeps its content-scoped native_incarnation across generations.
    let (begun, _, _) = f
        .catalog
        .begin_directory_native(
            &mount,
            g2_band_lookup.occurrence_id,
            g2_band_lookup.native_incarnation,
            |_| Ok(false),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(begun.native_incarnation, g2_band_lookup.occurrence_id.0);

    let g2_band_children = f
        .catalog
        .page_native(
            &mount,
            NativePageRequest {
                directory: g2_band_lookup.occurrence_id,
                native_incarnation: g2_band_lookup.native_incarnation,
                after: "",
                limit: 16,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(false)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g2_band_children.entries.len(), 1);
    let g2_leaf = &g2_band_children.entries[0];
    assert!(crate::shared_occurrence_ordinal(g2_leaf.entry.occurrence_id).is_some());
    assert_eq!(g2_leaf.entry.file_id, g1_leaf.entry.file_id);
    assert_eq!(
        g2_leaf.entry.native_incarnation,
        g1_leaf.entry.native_incarnation
    );

    let g2_leaf_lookup = f
        .catalog
        .lookup_native(
            &mount,
            g2_band_lookup.occurrence_id,
            g2_band_lookup.native_incarnation,
            "leaf.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(
        g2_leaf_lookup.entry.native_incarnation,
        g1_leaf.entry.native_incarnation
    );

    // G1's retiring directory incarnation also remains independently readable while held.
    let g1_band_held = f
        .catalog
        .lookup_native(
            &mount,
            g1_band.entry.occurrence_id,
            g1_band.entry.native_incarnation,
            "leaf.bin",
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(
        g1_band_held.entry.occurrence_id,
        g1_leaf.entry.occurrence_id
    );

    f.close().await;
}
