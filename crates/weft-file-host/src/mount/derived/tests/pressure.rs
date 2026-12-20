//! Logical seconds drive writes and maintenance turns. All heads, rows,
//! publications and retirement are from the file-backed host.
use super::*;
use std::sync::{Mutex, Weak};
use weft_mount_catalog::{DerivedBuildDecision, DerivedBuildObservation, DerivedBuildOutcome};

#[derive(Default)]
struct Titles {
    inner: OnceLock<Weak<Inner>>,
    builds: Mutex<Vec<DerivedBuildObservation>>,
}

impl DerivedNamespace for Titles {
    fn live_directories(&self, _: &DerivedPlan) -> bool {
        true
    }

    fn observe_build(&self, event: DerivedBuildObservation) {
        self.builds.lock().unwrap().push(event);
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            let inner = self.inner.get().unwrap().upgrade().unwrap();
            let id = std::str::from_utf8(&plan.root.key).unwrap();
            let source = inner.store.item_get(&input.space, id).await?.unwrap();
            assert_eq!(inner.catalog.derived_input(&input.space).await?, *input);
            Ok(DerivedPlan {
                bytes: source.summary.title.into_bytes(),
                ..plan.clone()
            })
        })
    }

    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedRefresh> {
        Box::pin(async move {
            let plan = self.prepare(&current.plan, target).await?;
            if plan.bytes == current.plan.bytes {
                return Ok(DerivedRefresh::Unchanged(plan));
            }
            Ok(DerivedRefresh::Partial {
                dirty_directories: BTreeSet::from([plan.root.key.clone()]),
                dirty_subtrees: BTreeSet::new(),
                root_append: None,
                plan,
            })
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        _: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let mut entries = Vec::new();
            if directory == &binding.plan.root {
                let name = String::from_utf8(binding.plan.bytes.clone()).unwrap();
                let key = [directory.key.as_slice(), b"/child"].concat();
                entries.push(DerivedEntry {
                    name,
                    identity: key.clone(),
                    target: DerivedTarget::Directory(DerivedDirectory { key }),
                    mtime_ns: None,
                });
            }
            Ok(DerivedPage {
                entries,
                through: after.into(),
                has_more: false,
            })
        })
    }
}

async fn child(inner: &Inner, req: &DerivedMount) -> (String, weft_mount_catalog::FileId) {
    let mount = &inner.options.catalog.mount_id;
    let root = inner
        .catalog
        .applied_lookup(mount, req.parent, &req.name)
        .await
        .unwrap()
        .unwrap();
    let page = inner
        .catalog
        .page(mount, root.occurrence_id, "", 128)
        .await
        .unwrap();
    assert!(!page.has_more);
    let [entry] = page.entries.as_slice() else {
        panic!("missing or duplicate child")
    };
    assert_eq!(entry.kind, EntryKind::Directory);
    let empty = inner
        .catalog
        .page(mount, entry.occurrence_id, "", 128)
        .await
        .unwrap();
    assert!(empty.entries.is_empty() && !empty.has_more);
    (entry.name.clone(), entry.file_id)
}

#[tokio::test]
async fn duplicate_dirt_drains_after_ten_minutes_of_hot_and_cold_writes() {
    let titles = Arc::new(Titles::default());
    let (_temp, host, mount) = open_derived_mount(titles.clone()).await;
    let inner = &mount.inner;
    titles.inner.set(Arc::downgrade(inner)).unwrap();
    let config = &inner.options.catalog;
    let catalog = &inner.catalog;
    let m = &config.mount_id;
    let seed = inner
        .store
        .item_mutate(
            &config.space,
            &id(),
            None,
            &[ItemMutation::Create {
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                temp_id: "cold".into(),
                kind: ItemContentKind::Metadata,
                title: "Cold".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let sources = [&config.root_item_id, &seed.created_items["cold"]];
    let requests = [0, 1].map(|i| DerivedMount {
        boundary_id: format!("00000000-0000-7000-8000-{:012}", i + 1),
        parent: OccurrenceId::ROOT,
        name: ["hot", "cold"][i].into(),
        plan: DerivedPlan {
            format: 1,
            bytes: b"title".to_vec(),
            digest: "a".repeat(64),
            root: DerivedDirectory {
                key: sources[i].as_bytes().to_vec(),
            },
        },
    });
    for req in &requests {
        let next = mount.prepare_derived(req.clone()).await.unwrap();
        settle_switch(
            catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next,
                expected: None,
            },
        )
        .await
        .unwrap();
    }
    catalog.register_live_derived(m).await.unwrap();
    let mut roots = Vec::new();
    for req in &requests {
        let entry = catalog
            .applied_lookup(m, req.parent, &req.name)
            .await
            .unwrap()
            .unwrap();
        roots.push(entry.occurrence_id.0);
    }
    titles.builds.lock().unwrap().clear();
    let mut lane = RefreshLane::Background.round();
    let mut pending = [None, None];
    let mut max_wait = [0, 0];
    let mut progress = [0, 0];
    let mut peak_lag = 0;
    let mut peak_dirty = 0;
    let mut stable = None;
    let mut head = seed.state.change_head;
    let mut applied = [head; 2];
    let mut published = 0;
    let mut after = 0;
    for second in 1..=720 {
        if second <= 600 {
            let mut edits = Vec::new();
            for i in 0..2 {
                if i == 0 || second % 30 == 0 {
                    pending[i].get_or_insert(second);
                    edits.push(ItemMutation::SetTitle {
                        item: ItemRef::Id(sources[i].clone()),
                        title: format!("{}-{second}", requests[i].name),
                    });
                }
            }
            head = inner
                .store
                .item_mutate(&config.space, &id(), None, &edits)
                .await
                .unwrap()
                .state
                .change_head;
        }
        // Two deliveries for each head, including the quiet observation window.
        catalog.dirty_derived(m).await.unwrap();
        catalog.dirty_derived(m).await.unwrap();
        // Sample before maintenance so the next commit cannot hide the peak.
        peak_dirty = peak_dirty.max(applied.iter().filter(|&&input| input != head).count());
        peak_lag = peak_lag.max(head - applied[0].min(applied[1]));
        if second % 3 != 0 {
            continue;
        }
        let step = inner.refresh_derived(&mut lane).await.unwrap();
        if let DerivedRefreshStep::BoundaryFailed { error, .. } = &step {
            panic!("refresh failed: {error:?}");
        }
        let rows = catalog.derived_generations(m).await.unwrap();
        let mut dirty = 0;
        let mut changed = Vec::new();
        for (i, req) in requests.iter().enumerate() {
            let row = rows
                .iter()
                .find(|r| r.phase == DerivedPhase::Current && r.boundary_id == req.boundary_id)
                .unwrap();
            assert!(row.binding.input.version.change_head >= applied[i]);
            applied[i] = row.binding.input.version.change_head;
            let lag = head - applied[i];
            dirty += usize::from(lag != 0);
            if lag == 0
                && let Some(since) = pending[i].take()
            {
                let tick = if i == 0 {
                    second.min(600)
                } else {
                    second.min(600) / 30 * 30
                };
                let expected = format!("{}-{tick}", req.name);
                assert_eq!(row.binding.plan.bytes, expected.as_bytes());
                assert_eq!(child(inner, req).await.0, expected);
                max_wait[i] = max_wait[i].max(second - since);
                progress[i] += usize::from(second <= 600);
                published += 1;
                changed.push(roots[i]);
            }
        }
        let notice = inner.directory_changes.borrow().clone().since(after, inner);
        assert_eq!(notice.roots, changed);
        assert_eq!(notice.revision, after + changed.len() as u64);
        after = notice.revision;
        if stable.is_some() {
            assert!(matches!(step, DerivedRefreshStep::Idle));
        }
        if second >= 600
            && dirty == 0
            && rows.len() == 2
            && !catalog.derived_retirement(m).await.unwrap().0
        {
            let drained = *stable.get_or_insert(second);
            if second - drained == 60 {
                break;
            }
        }
    }
    let drain = stable.expect("backlog did not clear") - 600;
    eprintln!(
        "logical seconds: progress={progress:?} max_wait={max_wait:?} peak_dirty={peak_dirty} peak_lag={peak_lag} drain={drain}"
    );
    assert!(drain <= 60 && progress[0] > 0 && progress[1] >= 19);
    assert_eq!(peak_dirty, 2);
    assert!(max_wait.into_iter().all(|seconds| seconds < 30));
    assert_eq!(pending, [None, None]);
    assert!(!catalog.has_derived_refresh_work(m).await.unwrap());
    assert!(catalog.pending_generations(m).await.unwrap().is_empty());
    let notices = inner.directory_changes.borrow().clone();
    assert_eq!(notices.since(0, inner).roots, roots);
    let session = wire::MountSession {
        mount_id: m.clone(),
        session_id: id(),
    };
    let mut aliases = Vec::new();
    for req in &requests {
        let root = catalog
            .applied_lookup(m, req.parent, &req.name)
            .await
            .unwrap()
            .unwrap();
        let (name, _) = child(inner, req).await;
        let alias = catalog
            .lookup_native(
                m,
                root.occurrence_id,
                root.native_incarnation,
                &name,
                |_| Ok(true),
            )
            .await
            .unwrap()
            .entry;
        assert!(alias.occurrence_id.0 >= weft_mount_catalog::FIRST_DIRECTORY_ALIAS as u64);
        inner
            .items
            .lock()
            .unwrap()
            .retain(&session, &alias)
            .unwrap();
        aliases.push(alias.occurrence_id.0);
    }
    // A slow watcher needs both roots and both aliases, while a current
    // watcher must leave the other view's cached names alone.
    let both = notices.since(0, inner);
    assert_eq!(both.roots, roots);
    assert!(aliases.iter().all(|&alias| both.affects_directory(alias)));
    let last = notices.since(after - 1, inner);
    let index = roots
        .iter()
        .position(|root| *root == last.roots[0])
        .unwrap();
    assert_eq!(last.roots, [roots[index]]);
    assert!(last.affects_directory(aliases[index]));
    assert!(!last.affects_directory(aliases[1 - index]));
    inner.items.lock().unwrap().clear();
    {
        let builds = titles.builds.lock().unwrap();
        let ready = builds
            .iter()
            .filter(|b| b.outcome == DerivedBuildOutcome::Ready)
            .count();
        let rows: u64 = builds.iter().map(|b| b.metrics.written_rows).sum();
        eprintln!(
            "publications={published} retained={} written_rows={rows}",
            builds.len() - ready
        );
        assert_eq!(ready, published);
        assert_eq!(rows, ready as u64);
        assert!(builds.iter().all(|b| matches!(
            (b.decision, b.outcome),
            (DerivedBuildDecision::Partial, DerivedBuildOutcome::Ready)
                | (
                    DerivedBuildDecision::Unchanged,
                    DerivedBuildOutcome::Retained
                )
        )));
    }
    // Compare every public child and stable file ID to a fresh full generation.
    for req in &requests {
        let before = child(inner, req).await;
        let root = catalog
            .applied_lookup(m, req.parent, &req.name)
            .await
            .unwrap()
            .unwrap();
        let next = mount.prepare_derived(req.clone()).await.unwrap();
        catalog
            .publish_live_derived(&GenerationSwitch {
                operation_id: id(),
                next,
                expected: Some(root.stamp()),
            })
            .await
            .unwrap();
        assert_eq!(child(inner, req).await, before);
    }
    host.close().await.unwrap();
}
