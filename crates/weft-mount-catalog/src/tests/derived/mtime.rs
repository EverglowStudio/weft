use super::*;
use crate::{DerivedRootAppend, NativeDirectoryAccess, NativePageRequest};
use std::collections::BTreeSet;
use weft_storage::items::ItemSortDirection;

async fn read_page_native(
    catalog: &CatalogStore,
    mount: &str,
    dir: &Entry,
) -> crate::NativeDirectoryPage {
    catalog
        .page_native(
            mount,
            NativePageRequest {
                directory: dir.occurrence_id,
                native_incarnation: dir.native_incarnation,
                after: "",
                limit: 32,
                has_lease: false,
            },
            |_| Ok(NativeDirectoryAccess::Held(false)),
        )
        .await
        .unwrap()
        .unwrap()
}

struct SemanticTree {
    dirs: Vec<(String, Vec<u8>, Option<i64>)>,
    files: BTreeMap<Vec<u8>, Vec<DerivedEntry>>,
}

impl DerivedNamespace for SemanticTree {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        _after: &'a str,
        _limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let entries = if directory == &binding.plan.root {
                self.dirs
                    .iter()
                    .map(|(name, key, mtime_ns)| {
                        DerivedEntry {
                            identity: key.clone(),
                            name: name.clone(),
                            target: DerivedTarget::Directory(DerivedDirectory { key: key.clone() }),
                            mtime_ns: None,
                        }
                        .with_mtime_ns(*mtime_ns)
                    })
                    .collect()
            } else {
                self.files.get(&directory.key).cloned().unwrap_or_default()
            };
            Ok(DerivedPage {
                entries,
                through: String::new(),
                has_more: false,
            })
        })
    }
}

#[tokio::test]
async fn semantic_directory_mtime_persists_falls_back_rejects_negative_and_survives_cold_rebuild() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);

    let newer_ts = 1_700_000_000_123_456_789_i64;
    let older_ts = 1_600_000_000_000_000_000_i64;
    let appended_ts = 1_750_000_000_987_654_321_i64;
    let before_ns = crate::native::now_ns().unwrap();

    let make_tree = |newer: i64, older: i64| SemanticTree {
        dirs: vec![
            ("2025-01-01".into(), b"2025-01-01".to_vec(), Some(newer)),
            ("2024-06-15".into(), b"2024-06-15".to_vec(), Some(older)),
            ("fallback".into(), b"fallback".to_vec(), None),
        ],
        files: BTreeMap::new(),
    };

    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(make_tree(newer_ts, older_ts))));
    let (first, root1) = f.prepare(&request).await;
    f.install(root1.clone()).await;

    let public1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let page1 = read_page_native(&f.catalog, &mount, &public1).await;
    assert_eq!(page1.entries.len(), 3);
    assert_eq!(page1.entries[0].entry.name, "2025-01-01");
    assert_eq!(page1.entries[0].attributes.modify_time_ns, newer_ts);
    assert_eq!(page1.entries[1].entry.name, "2024-06-15");
    assert_eq!(page1.entries[1].attributes.modify_time_ns, older_ts);
    assert_eq!(page1.entries[2].entry.name, "fallback");
    let fallback_ts = page1.entries[2].attributes.modify_time_ns;
    assert!(fallback_ts >= before_ns, "fallback must default to now_ns");

    // Verify lookup_native, attributes_native, attributes, and attributes_native_page agree.
    for item in &page1.entries {
        let looked = f
            .catalog
            .lookup_native(
                &mount,
                public1.occurrence_id,
                public1.native_incarnation,
                &item.entry.name,
                |_| Ok(false),
            )
            .await
            .unwrap();
        assert_eq!(
            looked.attributes.modify_time_ns,
            item.attributes.modify_time_ns
        );
        let attrs = f
            .catalog
            .attributes_native(
                &mount,
                item.entry.occurrence_id,
                item.entry.native_incarnation,
            )
            .await
            .unwrap();
        assert_eq!(
            attrs.attributes.modify_time_ns,
            item.attributes.modify_time_ns
        );
        let plain = f
            .catalog
            .attributes(&mount, item.entry.occurrence_id)
            .await
            .unwrap();
        assert_eq!(
            plain.attributes.modify_time_ns,
            item.attributes.modify_time_ns
        );
    }
    let bulk_keys: Vec<_> = page1
        .entries
        .iter()
        .map(|item| (item.entry.occurrence_id, item.entry.native_incarnation))
        .collect();
    let bulk = f
        .catalog
        .attributes_native_page(&mount, &bulk_keys)
        .await
        .unwrap();
    assert_eq!(bulk.len(), 3);
    for (got, expected) in bulk.iter().zip(&page1.entries) {
        assert_eq!(
            got.attributes.modify_time_ns,
            expected.attributes.modify_time_ns
        );
    }

    // Equivalent refresh after advancing change_head: same semantic timestamps -> discarded as equivalent.
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(f.items["old"].clone()),
        title: "advance-head-1".into(),
    }])
    .await;
    let same_cand = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let same_root = f
        .catalog
        .complete_derived(&mount, &same_cand.binding, &same_cand.binding.plan)
        .await
        .unwrap();
    assert!(
        f.catalog
            .discard_equivalent_derived(&first.binding, &same_root, &|| Ok(()))
            .await
            .unwrap(),
        "identical semantic mtimes and None fallbacks must be treated as equivalent"
    );

    // Changing an explicit semantic mtime must NOT be discarded as equivalent.
    let updated_first = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(f.items["old"].clone()),
        title: "advance-head-2".into(),
    }])
    .await;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(make_tree(newer_ts + 1, older_ts))));
    let changed_cand = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let changed_root = f
        .catalog
        .complete_derived(&mount, &changed_cand.binding, &changed_cand.binding.plan)
        .await
        .unwrap();
    assert!(
        !f.catalog
            .discard_equivalent_derived(&updated_first.binding, &changed_root, &|| Ok(()))
            .await
            .unwrap(),
        "changed explicit semantic directory mtime must force publication"
    );
    f.retire(&changed_cand.binding.generation_id).await;

    // Cold full rebuild (no reuse) on the same boundary preserves exact semantic
    // directory timestamps and ordering regardless of wall-clock time.
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(make_tree(newer_ts, older_ts))));
    let cold_req = request.clone();
    let (_cold_gen, cold_root) = f.prepare(&cold_req).await;
    f.install(cold_root).await;
    let public_cold = f
        .catalog
        .lookup(&mount, cold_req.parent, &cold_req.name)
        .await
        .unwrap();
    let cold_page = read_page_native(&f.catalog, &mount, &public_cold).await;
    assert_eq!(cold_page.entries[0].attributes.modify_time_ns, newer_ts);
    assert_eq!(cold_page.entries[1].attributes.modify_time_ns, older_ts);
    assert!(
        cold_page.entries[0].attributes.modify_time_ns
            > cold_page.entries[1].attributes.modify_time_ns
    );

    // DerivedRootAppend preserves prior root mtimes and applies explicit mtime on appended dirs.
    let current = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let cold_fallback_ts = cold_page.entries[2].attributes.modify_time_ns;
    let append_cand = f.catalog.begin_derived(&mount, &cold_req).await.unwrap();
    let append_dirty = BTreeSet::from([cold_req.plan.root.key.clone(), b"2026-01-01".to_vec()]);
    let append_root = f
        .catalog
        .complete_derived_using(
            &mount,
            &append_cand.binding,
            &append_cand.binding.plan,
            Some(DerivedReuse {
                previous: &current.binding,
                dirty_directories: &append_dirty,
                dirty_subtrees: &BTreeSet::new(),
                root_append: Some(&DerivedRootAppend {
                    entries: vec![
                        DerivedEntry {
                            identity: b"2026-01-01".to_vec(),
                            name: "2026-01-01".into(),
                            target: DerivedTarget::Directory(DerivedDirectory {
                                key: b"2026-01-01".to_vec(),
                            }),
                            mtime_ns: None,
                        }
                        .with_mtime_ns(Some(appended_ts)),
                    ],
                    direction: ItemSortDirection::Desc,
                }),
            }),
            None,
        )
        .await
        .unwrap();
    f.install(append_root).await;
    let public_appended = f
        .catalog
        .lookup(&mount, cold_req.parent, &cold_req.name)
        .await
        .unwrap();
    let appended_page = read_page_native(&f.catalog, &mount, &public_appended).await;
    let by_name: BTreeMap<_, _> = appended_page
        .entries
        .iter()
        .map(|item| (item.entry.name.as_str(), item.attributes.modify_time_ns))
        .collect();
    assert_eq!(by_name["2026-01-01"], appended_ts);
    assert_eq!(by_name["2025-01-01"], newer_ts);
    assert_eq!(by_name["2024-06-15"], older_ts);
    assert_eq!(by_name["fallback"], cold_fallback_ts);

    // Negative timestamps are rejected for directories, files, and DerivedRootAppend.
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(SemanticTree {
            dirs: vec![("bad-dir".into(), b"bad-dir".to_vec(), Some(-1))],
            files: BTreeMap::new(),
        })));
    let bad_dir = f.catalog.begin_derived(&mount, &cold_req).await.unwrap();
    assert!(matches!(
        f.catalog
            .complete_derived(&mount, &bad_dir.binding, &bad_dir.binding.plan)
            .await,
        Err(CatalogError::Invalid)
    ));
    f.retire(&bad_dir.binding.generation_id).await;

    let canonical = f.items["old"].clone();
    let mut bad_files = BTreeMap::new();
    bad_files.insert(
        b"d".to_vec(),
        vec![DerivedEntry {
            identity: b"bad-file".to_vec(),
            name: "bad-file.bin".into(),
            target: DerivedTarget::File {
                canonical_item_id: canonical,
                file: f.old.clone(),
            },
            mtime_ns: Some(-42),
        }],
    );
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(SemanticTree {
            dirs: vec![("d".into(), b"d".to_vec(), None)],
            files: bad_files,
        })));
    let bad_file = f.catalog.begin_derived(&mount, &cold_req).await.unwrap();
    assert!(matches!(
        f.catalog
            .complete_derived(&mount, &bad_file.binding, &bad_file.binding.plan)
            .await,
        Err(CatalogError::Invalid)
    ));
    f.retire(&bad_file.binding.generation_id).await;

    let current2 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    let bad_append = f.catalog.begin_derived(&mount, &cold_req).await.unwrap();
    let bad_dirty = BTreeSet::from([cold_req.plan.root.key.clone(), b"neg-append".to_vec()]);
    assert!(matches!(
        f.catalog
            .complete_derived_using(
                &mount,
                &bad_append.binding,
                &bad_append.binding.plan,
                Some(DerivedReuse {
                    previous: &current2.binding,
                    dirty_directories: &bad_dirty,
                    dirty_subtrees: &BTreeSet::new(),
                    root_append: Some(&DerivedRootAppend {
                        entries: vec![DerivedEntry {
                            identity: b"neg-append".to_vec(),
                            name: "neg-append".into(),
                            target: DerivedTarget::Directory(DerivedDirectory {
                                key: b"neg-append".to_vec(),
                            }),
                            mtime_ns: Some(-5),
                        }],
                        direction: ItemSortDirection::Asc,
                    }),
                }),
                None,
            )
            .await,
        Err(CatalogError::Invalid)
    ));
    f.retire(&bad_append.binding.generation_id).await;
    f.close().await;
}

#[tokio::test]
async fn file_mtime_preserves_version_on_unchanged_bytes_and_advances_incarnation_on_change() {
    let mut f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let canonical = f.items["old"].clone();

    let ts_initial = 1_700_100_000_000_000_000_i64;
    let ts_ignored_same_bytes = 1_700_200_000_000_000_000_i64;
    let ts_changed_bytes = 1_700_300_000_000_000_000_i64;
    let ts_member = 1_700_400_000_000_000_000_i64;
    let ts_guarded = 1_700_500_000_000_000_000_i64;

    let member_uuid = id();
    let guarded_uuid = id();
    let build_ns =
        |file: ItemFile, mtime_ns: Option<i64>, member_mtime: i64, guarded_mtime: i64| {
            let mut files = BTreeMap::new();
            files.insert(
                b"bucket".to_vec(),
                vec![
                    DerivedEntry {
                        identity: b"plain.bin".to_vec(),
                        name: "plain.bin".into(),
                        target: DerivedTarget::File {
                            canonical_item_id: canonical.clone(),
                            file: file.clone(),
                        },
                        mtime_ns,
                    },
                    DerivedEntry {
                        identity: b"member.bin".to_vec(),
                        name: "member.bin".into(),
                        target: DerivedTarget::MemberFile {
                            canonical_item_id: canonical.clone(),
                            member_id: member_uuid.clone(),
                            file: file.clone(),
                        },
                        mtime_ns: Some(member_mtime),
                    },
                    DerivedEntry {
                        identity: b"guarded.bin".to_vec(),
                        name: "guarded.bin".into(),
                        target: DerivedTarget::GuardedFile {
                            object_id: guarded_uuid.clone(),
                            access_key: b"k1".to_vec(),
                            file,
                        },
                        mtime_ns: Some(guarded_mtime),
                    },
                ],
            );
            SemanticTree {
                dirs: vec![("bucket".into(), b"bucket".to_vec(), Some(ts_initial))],
                files,
            }
        };

    // Gen 1: brand-new FileVersion uses explicit semantic mtime_ns.
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(build_ns(
            f.old.clone(),
            Some(ts_initial),
            ts_member,
            ts_guarded,
        ))));
    let (gen1, root1) = f.prepare(&request).await;
    f.install(root1).await;
    let pub1 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dir1 = f
        .catalog
        .lookup(&mount, pub1.occurrence_id, "bucket")
        .await
        .unwrap();
    let plain1 = f
        .catalog
        .lookup_native(
            &mount,
            dir1.occurrence_id,
            dir1.native_incarnation,
            "plain.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let member1 = f
        .catalog
        .lookup_native(
            &mount,
            dir1.occurrence_id,
            dir1.native_incarnation,
            "member.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    let guarded1 = f
        .catalog
        .lookup_native(
            &mount,
            dir1.occurrence_id,
            dir1.native_incarnation,
            "guarded.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(plain1.attributes.modify_time_ns, ts_initial);
    assert_eq!(member1.attributes.modify_time_ns, ts_member);
    assert_eq!(guarded1.attributes.modify_time_ns, ts_guarded);

    // Gen 2: partial refresh with unchanged bytes MUST keep prior incarnation, revision, and mtime.
    f.mutate(&[ItemMutation::SetTitle {
        item: ItemRef::Id(canonical.clone()),
        title: "metadata-only".into(),
    }])
    .await;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(build_ns(
            f.old.clone(),
            Some(ts_ignored_same_bytes),
            ts_member + 99,
            ts_guarded + 99,
        ))));
    let cand2 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone(), b"bucket".to_vec()]);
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
    let dir2 = f
        .catalog
        .lookup(&mount, pub2.occurrence_id, "bucket")
        .await
        .unwrap();
    let plain2 = f
        .catalog
        .lookup_native(
            &mount,
            dir2.occurrence_id,
            dir2.native_incarnation,
            "plain.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(plain2.entry.file_id, plain1.entry.file_id);
    assert_eq!(
        plain2.entry.native_incarnation,
        plain1.entry.native_incarnation
    );
    assert_eq!(plain2.revision, plain1.revision);
    assert_eq!(plain2.attributes.modify_time_ns, ts_initial);

    let member2 = f
        .catalog
        .lookup_native(
            &mount,
            dir2.occurrence_id,
            dir2.native_incarnation,
            "member.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(member2.entry.file_id, member1.entry.file_id);
    assert_eq!(
        member2.entry.native_incarnation,
        member1.entry.native_incarnation
    );
    assert_eq!(member2.revision, member1.revision);
    assert_eq!(member2.attributes.modify_time_ns, ts_member);

    // Gen 3: byte change MUST advance native_incarnation + revision and apply new mtime_ns.
    let gen2 = f
        .catalog
        .derived_generations(&mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Current)
        .unwrap();
    f.mutate(&[ItemMutation::SetFile {
        item: ItemRef::Id(canonical.clone()),
        file: f.new.clone(),
    }])
    .await;
    f.catalog = f
        .catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(build_ns(
            f.new.clone(),
            Some(ts_changed_bytes),
            ts_changed_bytes + 1,
            ts_changed_bytes + 2,
        ))));
    let cand3 = f.catalog.begin_derived(&mount, &request).await.unwrap();
    let root3 = f
        .catalog
        .complete_derived_with_reuse(
            &mount,
            &cand3.binding,
            &cand3.binding.plan,
            Some((&gen2.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root3).await;
    let pub3 = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let dir3 = f
        .catalog
        .lookup(&mount, pub3.occurrence_id, "bucket")
        .await
        .unwrap();
    let plain3 = f
        .catalog
        .lookup_native(
            &mount,
            dir3.occurrence_id,
            dir3.native_incarnation,
            "plain.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(plain3.entry.file_id, plain1.entry.file_id);
    assert_ne!(
        plain3.entry.native_incarnation,
        plain1.entry.native_incarnation
    );
    assert!(plain3.revision > plain1.revision);
    assert_eq!(plain3.attributes.modify_time_ns, ts_changed_bytes);
    assert_eq!(plain3.entry.file.as_ref(), Some(&f.new));

    let member3 = f
        .catalog
        .lookup_native(
            &mount,
            dir3.occurrence_id,
            dir3.native_incarnation,
            "member.bin",
            |_| Ok(false),
        )
        .await
        .unwrap();
    assert_eq!(member3.entry.file_id, member1.entry.file_id);
    assert_ne!(
        member3.entry.native_incarnation,
        member1.entry.native_incarnation
    );
    assert!(member3.revision > member1.revision);
    assert_eq!(member3.attributes.modify_time_ns, ts_changed_bytes + 1);
    f.close().await;
}
