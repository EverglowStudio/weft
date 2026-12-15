//! Host ownership contracts only; no mounted syscall is emulated here.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;
use weft_mount_catalog::{
    CatalogError, DerivedBinding, DerivedDirectory, DerivedFuture, DerivedInputVersion,
    DerivedMount, DerivedNamespace, DerivedPage, DerivedPhase, DerivedPlan, OccurrenceId,
};

#[derive(Default)]
struct Namespace {
    block_once: AtomicBool,
    unchanged: AtomicBool,
    stale: AtomicUsize,
    fail: AtomicBool,
    entered: Notify,
    release: Notify,
}
impl DerivedNamespace for Namespace {
    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, weft_mount_catalog::DerivedRefresh> {
        Box::pin(async move {
            if self.unchanged.load(Ordering::SeqCst) {
                Ok(weft_mount_catalog::DerivedRefresh::Unchanged(
                    current.plan.clone(),
                ))
            } else {
                Ok(weft_mount_catalog::DerivedRefresh::Full(
                    self.prepare(&current.plan, target).await?,
                ))
            }
        })
    }
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            if self.block_once.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            if self
                .stale
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
            {
                return Err(CatalogError::StaleDirectory);
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(CatalogError::Unsupported);
            }
            Ok(plan.clone())
        })
    }
    fn page<'a>(
        &'a self,
        _binding: &'a DerivedBinding,
        _directory: &'a DerivedDirectory,
        after: &'a str,
        _limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            Ok(DerivedPage {
                entries: vec![],
                through: after.into(),
                has_more: false,
            })
        })
    }
}

fn request(name: &str) -> DerivedMount {
    DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: name.into(),
        plan: DerivedPlan {
            format: 1,
            bytes: b"one saved group".to_vec(),
            digest: "a".repeat(64),
            root: DerivedDirectory {
                key: name.as_bytes().to_vec(),
            },
        },
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_owned_prepare_drains_before_close_and_reopens_materialized_generation() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let namespace = Arc::new(Namespace::default());
        namespace.block_once.store(true, Ordering::SeqCst);
        let f = Fixture::with_namespace(Some(namespace.clone())).await;
        let task = tokio::spawn({
            let mount = f.mount.clone();
            async move { mount.prepare_derived(request("group")).await }
        });
        namespace.entered.notified().await;
        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let before = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].phase, DerivedPhase::Preparing);
        assert_eq!(before[0].binding.input.space, f.options.catalog.space);
        let mut close = tokio::spawn({
            let host = f.host.clone();
            async move { host.close().await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut close)
                .await
                .is_err()
        );
        namespace.release.notify_one();
        let root = task.await.unwrap().unwrap();
        assert_eq!(root.nodes, 0);
        close.await.unwrap().unwrap();
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        reopened.open_mount(f.options.clone()).await.unwrap();
        let catalog = CatalogStore::open(&reopened.platform()).await.unwrap();
        let saved = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(saved[0].binding.input, before[0].binding.input);
        assert_eq!(saved[0].phase, DerivedPhase::Ready);
        assert_eq!(
            catalog
                .generation_root(&f.options.catalog.mount_id, &saved[0].binding.generation_id)
                .await
                .unwrap(),
            root
        );
        // A crashed preparation has no root or native intent. Reopen releases
        // that precise owner, while keeping the unrelated ready candidate.
        let orphan = catalog
            .begin_derived(&f.options.catalog.mount_id, &request("unfinished"))
            .await
            .unwrap();
        reopened.close().await.unwrap();
        let again = FileHost::open(config(f.host.root())).await.unwrap();
        again.open_mount(f.options.clone()).await.unwrap();
        let catalog = CatalogStore::open(&again.platform()).await.unwrap();
        let generations = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(generations.len(), 1);
        assert_eq!(generations[0].binding, saved[0].binding);
        assert_ne!(
            generations[0].binding.generation_id,
            orphan.binding.generation_id
        );
        again.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_publish_observer_loss_and_close_release_unadmitted_ready_candidate() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let namespace = Arc::new(Namespace::default());
        namespace.block_once.store(true, Ordering::SeqCst);
        let f = Fixture::with_namespace(Some(namespace.clone())).await;
        let request = request("owned-first-publish");
        let task = tokio::spawn({
            let mount = f.mount.clone();
            let request = request.clone();
            async move { mount.publish_derived(id(), request, None).await }
        });
        namespace.entered.notified().await;
        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let candidate = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(candidate.len(), 1);
        assert_eq!(candidate[0].phase, DerivedPhase::Preparing);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // Close stops publisher admission, but must still join preparation and
        // the exact no-intent cleanup after its observer has disappeared.
        f.mount.prepare_unmount().await.unwrap();
        let mut close = tokio::spawn({
            let host = f.host.clone();
            async move { host.close().await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut close)
                .await
                .is_err()
        );
        namespace.release.notify_one();
        close.await.unwrap().unwrap();
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        let mount = reopened.open_mount(f.options.clone()).await.unwrap();
        let catalog = CatalogStore::open(&reopened.platform()).await.unwrap();
        assert!(
            catalog
                .derived_generations(&f.options.catalog.mount_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            catalog
                .pending_generations(&f.options.catalog.mount_id)
                .await
                .unwrap()
                .is_empty()
        );
        // This unmounted contract proves retry admission, not native publication.
        let retry = mount.prepare_derived(request.clone()).await.unwrap();
        assert_eq!(retry.boundary_id, request.boundary_id);
        reopened.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_prepare_failure_releases_only_its_owner_and_keeps_host_open() {
    let namespace = Arc::new(Namespace::default());
    let f = Fixture::with_namespace(Some(namespace.clone())).await;
    let good = f.mount.prepare_derived(request("good")).await.unwrap();
    let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
    let good_input = catalog
        .derived_generations(&f.options.catalog.mount_id)
        .await
        .unwrap()[0]
        .binding
        .input
        .clone();
    namespace.fail.store(true, Ordering::SeqCst);
    assert!(matches!(
        f.mount.prepare_derived(request("unsupported")).await,
        Err(weft_file_host::Error::Catalog(CatalogError::Unsupported))
    ));
    while f.mount.refresh_derived().await.unwrap() {}
    let saved = catalog
        .derived_generations(&f.options.catalog.mount_id)
        .await
        .unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].binding.generation_id, good.generation_id);
    assert_eq!(saved[0].binding.input, good_input);
    namespace.fail.store(false, Ordering::SeqCst);
    f.mount.prepare_derived(request("next")).await.unwrap();
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn large_candidate_cleanup_yields_unless_an_immediate_retry_needs_capacity() {
    struct Interrupted {
        stale_once: AtomicBool,
    }
    impl DerivedNamespace for Interrupted {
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
            directory: &'a DerivedDirectory,
            after: &'a str,
            limit: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async move {
                let empty = || DerivedPage {
                    entries: vec![],
                    through: after.into(),
                    has_more: false,
                };
                let cutoff = match directory.key.as_slice() {
                    b"interrupted" => 4096,
                    b"retry" => 6144,
                    _ => return Ok(empty()),
                };
                let first = if after.is_empty() {
                    0
                } else {
                    after.parse::<u32>().unwrap()
                };
                if first >= cutoff {
                    if directory.key == b"interrupted" {
                        return Err(CatalogError::Unsupported);
                    }
                    if self.stale_once.swap(false, Ordering::SeqCst) {
                        return Err(CatalogError::StaleDirectory);
                    }
                    return Ok(empty());
                }
                let end = first + limit;
                Ok(DerivedPage {
                    entries: (first..end)
                        .map(|i| {
                            let name = format!("directory-{i}");
                            weft_mount_catalog::DerivedEntry {
                                identity: name.as_bytes().to_vec(),
                                target: weft_mount_catalog::DerivedTarget::Directory(
                                    DerivedDirectory {
                                        key: name.as_bytes().to_vec(),
                                    },
                                ),
                                name,
                                mtime_ns: None,
                            }
                        })
                        .collect(),
                    through: end.to_string(),
                    has_more: true,
                })
            })
        }
    }
    let f = Fixture::with_namespace(Some(Arc::new(Interrupted {
        stale_once: AtomicBool::new(true),
    })))
    .await;
    let mount = &f.options.catalog.mount_id;
    let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
    let ready = f.mount.prepare_derived(request("ready")).await.unwrap();
    let other = f.mount.prepare_derived(request("other")).await.unwrap();
    catalog
        .release_derived(mount, &other.generation_id)
        .await
        .unwrap();
    let failed = request("interrupted");
    assert!(matches!(
        f.mount.prepare_derived(failed.clone()).await,
        Err(weft_file_host::Error::Catalog(CatalogError::Unsupported))
    ));
    // This host is unmounted. No scheduler can drain the queues between calls.
    let rows = catalog.derived_generations(mount).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().any(|row| row.boundary_id == failed.boundary_id
        && row.phase == DerivedPhase::Released));
    assert!(
        rows.iter()
            .any(|row| row.binding.generation_id == other.generation_id
                && row.phase == DerivedPhase::Released)
    );
    f.host.close().await.unwrap();

    let reopened = FileHost::open(config(f.host.root())).await.unwrap();
    let host = reopened.open_mount(f.options.clone()).await.unwrap();
    let catalog = CatalogStore::open(&reopened.platform()).await.unwrap();
    assert!(catalog.derived_retirement(mount).await.unwrap().0);
    for _ in 0..8 {
        if !host.refresh_derived().await.unwrap() {
            break;
        }
    }
    let rows = catalog.derived_generations(mount).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].phase, DerivedPhase::Ready);
    assert_eq!(
        catalog
            .generation_root(mount, &ready.generation_id)
            .await
            .unwrap(),
        ready
    );
    // With 10,000 slots, a second 6,144-entry attempt cannot finish if only
    // the first 1,024 rows of the stale candidate have been reclaimed.
    let retried = host.prepare_derived(request("retry")).await.unwrap();
    assert_eq!(retried.nodes, 6144);
    let rows = catalog.derived_generations(mount).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.phase == DerivedPhase::Ready));
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_requires_explicit_namespace_before_creating_a_generation() {
    let f = Fixture::new().await;
    assert!(matches!(
        f.mount.prepare_derived(request("group")).await,
        Err(weft_file_host::Error::Catalog(CatalogError::Unsupported))
    ));
    assert!(
        CatalogStore::open(&f.host.platform())
            .await
            .unwrap()
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn stale_compilation_retries_four_times_and_discards_its_private_generations() {
    let namespace = Arc::new(Namespace::default());
    let f = Fixture::with_namespace(Some(namespace.clone())).await;
    namespace.stale.store(3, Ordering::SeqCst);
    let ready = f.mount.prepare_derived(request("changes")).await.unwrap();
    namespace.stale.store(5, Ordering::SeqCst);
    assert!(matches!(
        f.mount.prepare_derived(request("unstable")).await,
        Err(weft_file_host::Error::Catalog(CatalogError::StaleDirectory))
    ));
    assert_eq!(namespace.stale.load(Ordering::SeqCst), 1);
    let rows = CatalogStore::open(&f.host.platform())
        .await
        .unwrap()
        .derived_generations(&f.options.catalog.mount_id)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].binding.generation_id, ready.generation_id);
    assert_eq!(rows[0].phase, DerivedPhase::Ready);
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn refresh_advances_both_current_inputs_without_a_new_native_publication() {
    use weft_mount_catalog::{
        GenerationExecution, GenerationStep, GenerationSwitch, PublicationCallback,
    };
    let ns = Arc::new(Namespace::default());
    let f = Fixture::with_namespace(Some(ns.clone())).await;
    let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
    let mount = &f.options.catalog.mount_id;
    let mut ids = Vec::new();
    for name in ["one", "two"] {
        let next = f.mount.prepare_derived(request(name)).await.unwrap();
        ids.push(next.generation_id.clone());
        let operation = id();
        let session = id();
        catalog
            .prepare_generation_switch(&GenerationSwitch {
                next: next.clone(),
                operation_id: operation.clone(),
                expected: None,
            })
            .await
            .unwrap();
        let temp = catalog
            .staging(mount, &operation)
            .await
            .unwrap()
            .unwrap()
            .temporary;
        catalog
            .publication_callback(
                mount,
                &operation,
                &PublicationCallback::Create {
                    parent: temp.parent,
                    name: temp.name.clone(),
                    kind: weft_mount_catalog::EntryKind::Directory,
                    link_target: None,
                },
            )
            .await
            .unwrap();
        let rename = PublicationCallback::Rename {
            file_id: temp.file_id,
            native_incarnation: temp.native_incarnation,
            source_parent: temp.parent,
            source_name: temp.name,
            destination_parent: next.parent,
            destination_name: next.name,
            over_file_id: None,
            over_native_incarnation: None,
        };
        catalog
            .generation_issued(
                mount,
                &operation,
                &GenerationStep {
                    session_id: session.clone(),
                    step: 2,
                    callback: rename.clone(),
                },
            )
            .await
            .unwrap();
        catalog
            .publication_callback(mount, &operation, &rename)
            .await
            .unwrap();
        catalog
            .generation_executed(
                mount,
                &operation,
                &GenerationExecution {
                    session_id: session.clone(),
                    step: 2,
                    syscall_started_ns: 1,
                    syscall_returned_ns: 3,
                    callbacks_drained_ns: 4,
                },
            )
            .await
            .unwrap();
        catalog
            .settle_generation(mount, &operation, &session, 2)
            .await
            .unwrap();
    }
    ns.unchanged.store(true, Ordering::SeqCst);
    f.host
        .platform()
        .item_mutate(
            &f.options.catalog.space,
            &id(),
            None,
            &[ItemMutation::SetTitle {
                item: weft_storage::items::ItemRef::Id(f.options.catalog.root_item_id.clone()),
                title: "updated".into(),
            }],
        )
        .await
        .unwrap();
    for _ in 0..4 {
        if !f.mount.refresh_derived().await.unwrap() {
            break;
        }
    }
    assert!(!f.mount.refresh_derived().await.unwrap());
    let latest = catalog
        .derived_input(&f.options.catalog.space)
        .await
        .unwrap();
    let current = catalog.derived_generations(mount).await.unwrap();
    assert_eq!(current.len(), 2);
    for row in current {
        assert_eq!(row.phase, DerivedPhase::Current);
        assert!(ids.contains(&row.binding.generation_id));
        assert_eq!(row.binding.input, latest);
    }
    f.host.close().await.unwrap();
}
