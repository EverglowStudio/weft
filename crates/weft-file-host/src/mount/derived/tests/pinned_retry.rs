use super::*;
use futures::StreamExt;
use std::sync::{Mutex, Weak};
use tokio::sync::{mpsc, oneshot};
use weft_core::{
    items::{ApplyItems, ItemSpaceState},
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};
use weft_mount_catalog::{
    DerivedBuildDecision, DerivedBuildObservation, DerivedBuildOutcome, DerivedRefreshPins,
    DerivedSnapshot,
};
use weft_storage::ItemReadSnapshot;

struct Pin {
    paused: bool,
    head: u64,
    resume: oneshot::Sender<()>,
}

type PageBarrier = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct View {
    inner: OnceLock<Weak<Inner>>,
    scoped: bool,
    pins: mpsc::UnboundedSender<Pin>,
    builds: Mutex<Vec<(DerivedBuildObservation, bool)>>,
    page_barrier: Mutex<Option<PageBarrier>>,
    over_budget: AtomicBool,
    force_full: AtomicBool,
    guarded_root: AtomicBool,
    readers_dropped: AtomicUsize,
}

struct Reader<'a> {
    view: &'a View,
    reads: ItemReadSnapshot,
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        self.view.readers_dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl DerivedRefreshPins for &View {
    fn pin(&mut self) -> DerivedFuture<'_, Option<DerivedSnapshot<'_>>> {
        self.snapshot()
    }
}

impl View {
    fn inner(&self) -> Arc<Inner> {
        self.inner.get().unwrap().upgrade().unwrap()
    }

    fn snapshot(&self) -> DerivedFuture<'_, Option<DerivedSnapshot<'_>>> {
        Box::pin(async move {
            let inner = self.inner();
            let space = &inner.options.catalog.space;
            let paused = inner.owner.is_remote_item_pull_paused(space);
            let reads = inner.store.pin_item_reads(space).await?;
            let (resume, ready) = oneshot::channel();
            self.pins
                .send(Pin {
                    paused,
                    head: reads.version().change_head,
                    resume,
                })
                .unwrap();
            ready.await.unwrap();
            Ok(Some(DerivedSnapshot {
                input: DerivedInputVersion {
                    space: space.clone(),
                    version: reads.version().clone(),
                },
                reader: Box::new(Reader { view: self, reads }),
            }))
        })
    }
}

impl DerivedNamespace for View {
    fn root_access_key(
        &self,
        _: &DerivedPlan,
    ) -> weft_mount_catalog::CatalogResult<Option<Vec<u8>>> {
        Ok(self.guarded_root.load(Ordering::SeqCst).then(|| vec![1]))
    }

    fn foreground_refresh(&self, _: &DerivedPlan) -> bool {
        true
    }

    fn live_directories(&self, _: &DerivedPlan) -> bool {
        if self.force_full.load(Ordering::SeqCst) {
            // First consulted by the comparison of two sealed generations.
            let inner = self.inner();
            assert!(
                !inner
                    .owner
                    .is_remote_item_pull_paused(&inner.options.catalog.space)
            );
        }
        true
    }

    fn observe_build(&self, event: DerivedBuildObservation) {
        if matches!(
            event.decision,
            DerivedBuildDecision::Partial | DerivedBuildDecision::Full
        ) {
            let inner = self.inner();
            let paused = inner
                .owner
                .is_remote_item_pull_paused(&inner.options.catalog.space);
            self.builds.lock().unwrap().push((event, paused));
        }
    }

    fn refresh_pins<'a>(
        &'a self,
        _: &'a DerivedPlan,
        _: &'a ItemSpaceKey,
    ) -> Option<Box<dyn DerivedRefreshPins + 'a>> {
        self.scoped
            .then(|| Box::new(self) as Box<dyn DerivedRefreshPins>)
    }

    fn pin<'a>(
        &'a self,
        _: &'a DerivedPlan,
        _: &'a ItemSpaceKey,
    ) -> DerivedFuture<'a, Option<DerivedSnapshot<'a>>> {
        assert!(!self.scoped);
        self.snapshot()
    }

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
        dir: &'a DerivedDirectory,
        after: &'a str,
        _: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let mut entries = Vec::new();
            if dir == &binding.plan.root && after.is_empty() {
                if self.over_budget.load(Ordering::SeqCst) {
                    return Err(CatalogError::Capacity);
                }
                let barrier = self.page_barrier.lock().unwrap().take();
                if let Some((entered, resume)) = barrier {
                    entered.send(()).unwrap();
                    resume.await.unwrap();
                }
                let key = binding.plan.bytes.clone();
                entries.push(DerivedEntry {
                    name: String::from_utf8(key.clone()).unwrap(),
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

impl DerivedNamespace for Reader<'_> {
    fn plan_refresh<'a>(
        &'a self,
        current: &'a DerivedBinding,
        target: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedRefresh> {
        Box::pin(async move {
            let plan = self.prepare(&current.plan, target).await?;
            if self.view.force_full.load(Ordering::SeqCst) {
                return Ok(DerivedRefresh::Full(plan));
            }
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

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            assert_eq!(&input.version, self.reads.version());
            let inner = self.view.inner();
            let root = &inner.options.catalog.root_item_id;
            let item = self
                .reads
                .read(async |store| store.item_get(&input.space, root).await)
                .await?
                .unwrap();
            Ok(DerivedPlan {
                bytes: item.summary.title.into_bytes(),
                ..plan.clone()
            })
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        dir: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        self.view.page(binding, dir, after, limit)
    }
}

struct Fixture {
    _temp: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    view: Arc<View>,
    boundary: String,
    pins: mpsc::UnboundedReceiver<Pin>,
}

impl Fixture {
    async fn open(scoped: bool) -> Self {
        let (pins, rx) = mpsc::unbounded_channel();
        let view = Arc::new(View {
            inner: OnceLock::new(),
            scoped,
            pins,
            builds: Mutex::default(),
            page_barrier: Mutex::default(),
            over_budget: AtomicBool::default(),
            force_full: AtomicBool::default(),
            guarded_root: AtomicBool::default(),
            readers_dropped: AtomicUsize::default(),
        });
        let (_temp, host, mount) = open_derived_mount(view.clone()).await;
        view.inner.set(Arc::downgrade(&mount.inner)).unwrap();
        let boundary = id();
        let next = mount
            .prepare_derived(DerivedMount {
                boundary_id: boundary.clone(),
                parent: OccurrenceId::ROOT,
                name: "titles".into(),
                plan: DerivedPlan {
                    format: 1,
                    bytes: b"Root".to_vec(),
                    digest: "1".repeat(64),
                    root: DerivedDirectory {
                        key: b"titles".to_vec(),
                    },
                },
            })
            .await
            .unwrap();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next,
                expected: None,
            },
        )
        .await
        .unwrap();
        Self {
            _temp,
            host,
            mount,
            view,
            boundary,
            pins: rx,
        }
    }

    async fn next_pin(
        &mut self,
        refresh: impl Future,
        paused: bool,
        head: u64,
    ) -> oneshot::Sender<()> {
        let pin = tokio::select! {
            p = self.pins.recv() => p.unwrap(),
            _ = refresh => panic!("refresh ended before pin at {head}"),
        };
        assert_eq!((pin.paused, pin.head), (paused, head));
        pin.resume
    }

    async fn edit(&self, owner: &Owner, title: &str) -> ItemSpaceState {
        let config = &self.mount.inner.options.catalog;
        owner
            .item_apply(ApplyItems {
                space: config.space.clone(),
                command_id: id(),
                expected_version: None,
                mutations: vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(config.root_item_id.clone()),
                    title: title.into(),
                }],
            })
            .await
            .unwrap()
            .state
    }

    async fn add_sibling(&self) -> weft_storage::items::ItemMutationResult {
        let inner = &self.mount.inner;
        inner
            .owner
            .item_apply(ApplyItems {
                space: inner.options.catalog.space.clone(),
                command_id: id(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: "sibling".into(),
                    kind: ItemContentKind::Metadata,
                    title: "sibling".into(),
                    properties: Default::default(),
                    file: None,
                }],
            })
            .await
            .unwrap()
    }

    async fn current(&self) -> DerivedGeneration {
        let inner = &self.mount.inner;
        inner
            .catalog
            .current_derived_generation(&inner.options.catalog.mount_id, &self.boundary)
            .await
            .unwrap()
            .unwrap()
    }
}

async fn synced(owner: &Owner, expected: &ItemSpaceState) -> u64 {
    let mut changes = owner.item_watch(expected.key.clone());
    loop {
        let state = changes.next().await.unwrap().unwrap();
        if state.pending == 0 && state.applied_version == expected.applied_version {
            return state.change_head;
        }
    }
}

#[tokio::test]
async fn remote_edits_stale_a_pin_then_resume_after_the_protected_retry() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let local = &inner.owner;
    let space = &inner.options.catalog.space;
    let remote = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = weft_core::CancellationToken::new();
    let token = id();
    let server = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        remote.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        stop.clone(),
        AccessConfig::new(&token).unwrap(),
    ));
    let pair = |key: &ItemSpaceKey| pb::PairRequest {
        pairing_id: "sync".into(),
        scope: Some(pb::ItemSpaceKey {
            app_id: key.app_id.clone(),
            workspace_id: key.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        base_url: url.clone(),
        bearer_token: token.clone(),
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        local.item_pair(pair(space)).await.unwrap();
        synced(&remote, &local.item_state(space.clone()).await.unwrap()).await;
        let first = synced(local, &f.edit(&remote, "first").await).await;
        let mut lane = RefreshLane::Foreground.round();
        let mut refresh = Box::pin(inner.refresh_derived(&mut lane));
        let resume = f.next_pin(&mut refresh, false, first).await;
        let second = synced(local, &f.edit(&remote, "second").await).await;
        assert!(second > first);
        resume.send(()).unwrap();
        let retry = f.next_pin(&mut refresh, true, second).await;
        let third = f.edit(&remote, "third").await;

        // Drive a real pull in a different space while this one is paused.
        let sibling = ItemSpaceKey {
            workspace_id: id(),
            ..space.clone()
        };
        let added = remote
            .item_apply(ApplyItems {
                space: sibling.clone(),
                command_id: id(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: "child".into(),
                    kind: ItemContentKind::Metadata,
                    title: "child".into(),
                    properties: Default::default(),
                    file: None,
                }],
            })
            .await
            .unwrap();
        local.item_pair(pair(&sibling)).await.unwrap();
        synced(local, &added.state).await;
        assert_eq!(
            local.item_state(space.clone()).await.unwrap().change_head,
            second
        );
        retry.send(()).unwrap();
        assert!(matches!(refresh.await.unwrap(), DerivedRefreshStep::More));
        assert!(!local.is_remote_item_pull_paused(space));
        let current = f.current().await;
        assert_eq!(current.binding.input.version.change_head, second);
        assert_eq!(current.binding.plan.bytes, b"second");
        {
            let builds = f.view.builds.lock().unwrap();
            let [(stale, false), (ready, true)] = builds.as_slice() else {
                panic!("unexpected pause sequence: {builds:?}");
            };
            assert_eq!(stale.outcome, DerivedBuildOutcome::Stale);
            assert_eq!(
                stale.metrics.product_pages, 0,
                "already stale at reservation"
            );
            assert_eq!(ready.outcome, DerivedBuildOutcome::Ready);
        }

        let head = synced(local, &third).await;
        let mut refresh = Box::pin(inner.refresh_derived(&mut lane));
        f.next_pin(&mut refresh, false, head)
            .await
            .send(())
            .unwrap();
        assert!(matches!(refresh.await.unwrap(), DerivedRefreshStep::More));
        let current = f.current().await;
        assert_eq!(current.binding.input.version.change_head, head);
        assert_eq!(current.binding.plan.bytes, b"third");
        assert!(!boundary_is_dirty(&current));
    })
    .await
    .unwrap();
    f.host.close().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    remote.close().await.unwrap();
}

#[tokio::test]
async fn full_refresh_drops_the_pin_before_live_pages_and_resumes_pulls_at_seal() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    f.view.force_full.store(true, Ordering::SeqCst);
    let input = f.edit(&inner.owner, "whole").await.change_head;
    let (entered, page) = oneshot::channel();
    let (resume, blocked) = oneshot::channel();
    *f.view.page_barrier.lock().unwrap() = Some((entered, blocked));
    let mut lane = RefreshLane::Foreground.round();
    let mut step = Box::pin(inner.refresh_derived(&mut lane));
    f.next_pin(&mut step, false, input).await.send(()).unwrap();
    tokio::select! {
        result = page => result.unwrap(),
        _ = &mut step => panic!("full refresh skipped the root"),
    }
    let space = &inner.options.catalog.space;
    assert_eq!(f.view.readers_dropped.load(Ordering::SeqCst), 1);
    assert!(inner.owner.is_remote_item_pull_paused(space));
    resume.send(()).unwrap();
    tokio::select! {
        _ = f.pins.recv() => panic!("full refresh repeated the same input"),
        result = step => assert!(matches!(result.unwrap(), DerivedRefreshStep::More)),
    }
    assert!(!inner.owner.is_remote_item_pull_paused(space));
    assert_eq!(f.current().await.binding.plan.bytes, b"whole");
    {
        let builds = f.view.builds.lock().unwrap();
        let [(event, true)] = builds.as_slice() else {
            panic!("expected one paused rebuild: {builds:?}")
        };
        assert_eq!(event.decision, DerivedBuildDecision::Full);
        assert_eq!(event.outcome, DerivedBuildOutcome::Ready);
    }
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn unchanged_pin_advances_over_additions_without_a_protected_retry() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let initial = f.current().await;
    let mut lane = RefreshLane::Foreground.round();
    let first = f.add_sibling().await.state.change_head;
    let mut step = Box::pin(inner.refresh_derived(&mut lane));
    let resume = f.next_pin(&mut step, false, first).await;
    let second = f.add_sibling().await.state.change_head;
    resume.send(()).unwrap();
    tokio::select! {
        _ = f.pins.recv() => panic!("additive change forced a retry"),
        result = step => assert!(matches!(result.unwrap(), DerivedRefreshStep::More)),
    }
    let partial = f.current().await;
    assert_eq!(partial.binding.input.version.change_head, first);
    assert_eq!(partial.dirty.through, second);
    let mut next = Box::pin(inner.refresh_derived(&mut lane));
    f.next_pin(&mut next, false, second).await.send(()).unwrap();
    assert!(matches!(next.await.unwrap(), DerivedRefreshStep::More));
    let current = f.current().await;
    assert_eq!(current.binding.generation_id, initial.binding.generation_id);
    assert_eq!(current.binding.input.version.change_head, second);
    assert!(!boundary_is_dirty(&current));
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn unchanged_pin_must_replan_after_a_deletion() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let initial = f.current().await;
    let added = f.add_sibling().await;
    let mut lane = RefreshLane::Foreground.round();
    let mut step = Box::pin(inner.refresh_derived(&mut lane));
    let resume = f.next_pin(&mut step, false, added.state.change_head).await;
    let deleted = inner
        .owner
        .item_apply(ApplyItems {
            space: inner.options.catalog.space.clone(),
            command_id: id(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(added.created_items["sibling"].clone()),
            }],
        })
        .await
        .unwrap()
        .state
        .change_head;
    resume.send(()).unwrap();
    let retry = f.next_pin(&mut step, true, deleted).await;
    assert_eq!(initial.binding, f.current().await.binding);
    retry.send(()).unwrap();
    assert!(matches!(step.await.unwrap(), DerivedRefreshStep::More));
    assert_eq!(f.current().await.binding.input.version.change_head, deleted);
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn unchanged_pin_rejects_advancing_a_root_with_changed_authority() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let initial = f.current().await;
    let first = f.add_sibling().await.state.change_head;
    let mut lane = RefreshLane::Foreground.round();
    let mut step = Box::pin(inner.refresh_derived(&mut lane));
    let resume = f.next_pin(&mut step, false, first).await;
    f.view.guarded_root.store(true, Ordering::SeqCst);
    f.add_sibling().await;
    resume.send(()).unwrap();
    tokio::select! {
        _ = f.pins.recv() => panic!("unexpected retry after a change in root authority"),
        result = step => assert!(matches!(
            result.unwrap(),
            DerivedRefreshStep::BoundaryFailed { error: Error::Catalog(CatalogError::Conflict), .. }
        )),
    }
    assert_eq!(f.current().await.binding, initial.binding);
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn pinned_refresh_rechecks_a_changed_head_before_writing_a_batch() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let owner = &inner.owner;
    let config = &inner.options.catalog;
    let mut lane = RefreshLane::Foreground.round();
    for additive in [true, false] {
        let title = if additive { "first" } else { "second" };
        let input = f.edit(owner, title).await.change_head;
        let (entered, mut page) = oneshot::channel();
        let (resume, blocked) = oneshot::channel();
        *f.view.page_barrier.lock().unwrap() = Some((entered, blocked));
        let mut step = Box::pin(inner.refresh_derived(&mut lane));
        f.next_pin(&mut step, false, input).await.send(()).unwrap();
        tokio::select! {
            result = &mut page => result.unwrap(),
            _ = &mut step => panic!("refresh skipped the root"),
        }
        let pending = if additive {
            f.add_sibling().await.state.change_head
        } else {
            f.edit(owner, "renamed").await.change_head
        };
        resume.send(()).unwrap();
        if additive {
            tokio::select! {
                _ = f.pins.recv() => panic!("additive change forced a retry during compilation"),
                result = step => assert!(matches!(result.unwrap(), DerivedRefreshStep::More)),
            }
            let current = f.current().await;
            assert_eq!(current.binding.input.version.change_head, input);
            assert_eq!(current.dirty.through, pending);
            assert_eq!(current.binding.plan.bytes, b"first");
            let mut next = Box::pin(inner.refresh_derived(&mut lane));
            f.next_pin(&mut next, false, pending)
                .await
                .send(())
                .unwrap();
            assert!(matches!(next.await.unwrap(), DerivedRefreshStep::More));
        } else {
            let retry = f.next_pin(&mut step, true, pending).await;
            {
                let builds = f.view.builds.lock().unwrap();
                let (event, paused) = builds.last().unwrap();
                assert!(!paused);
                assert_eq!(event.outcome, DerivedBuildOutcome::Stale);
                assert_eq!(event.metrics.product_pages, 1);
                assert_eq!(event.metrics.written_rows, 0);
            }
            retry.send(()).unwrap();
            assert!(matches!(step.await.unwrap(), DerivedRefreshStep::More));
        }
        let current = f.current().await;
        assert_eq!(current.binding.input.version.change_head, pending);
        assert!(!boundary_is_dirty(&current));
        assert!(!owner.is_remote_item_pull_paused(&config.space));
    }
    assert_eq!(f.current().await.binding.plan.bytes, b"renamed");
    assert!(matches!(
        inner.refresh_derived(&mut lane).await.unwrap(),
        DerivedRefreshStep::Idle
    ));
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn retry_failure_blocks_the_actual_input_until_a_new_change_arrives() {
    let mut f = Fixture::open(true).await;
    let inner = f.mount.inner.clone();
    let mut lane = RefreshLane::Foreground.round();
    let first = f.edit(&inner.owner, "first").await.change_head;
    let mut step = Box::pin(inner.refresh_derived(&mut lane));
    let release = f.next_pin(&mut step, false, first).await;
    let second = f.edit(&inner.owner, "second").await.change_head;
    release.send(()).unwrap();
    let retry = f.next_pin(&mut step, true, second).await;
    f.view.over_budget.store(true, Ordering::SeqCst);
    retry.send(()).unwrap();
    assert!(matches!(
        step.await.unwrap(),
        DerivedRefreshStep::BoundaryFailed {
            error: Error::Catalog(CatalogError::Capacity),
            ..
        }
    ));
    assert!(
        !inner
            .owner
            .is_remote_item_pull_paused(&inner.options.catalog.space)
    );
    f.view.over_budget.store(false, Ordering::SeqCst);
    tokio::select! {
        _ = f.pins.recv() => panic!("duplicate delivery retried the failed input"),
        step = inner.refresh_derived(&mut lane) => assert!(matches!(step.unwrap(), DerivedRefreshStep::Idle)),
    }
    let current = f.current().await;
    assert_eq!(current.dirty.through, second);
    assert_eq!(current.binding.plan.bytes, b"Root");
    let last = f.edit(&inner.owner, "third").await.change_head;
    let mut next = Box::pin(inner.refresh_derived(&mut lane));
    f.next_pin(&mut next, false, last).await.send(()).unwrap();
    assert!(matches!(next.await.unwrap(), DerivedRefreshStep::More));
    assert_eq!(f.current().await.binding.plan.bytes, b"third");
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn local_edits_can_stale_all_four_pins_and_scheduler_stop_releases_the_pause() {
    let mut f = Fixture::open(false).await;
    let inner = f.mount.inner.clone();
    let local = &inner.owner;
    let space = &inner.options.catalog.space;
    let initial = f.current().await;
    let mut head = f.edit(local, "first").await.change_head;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut lane = RefreshLane::Foreground.round();
        let mut refresh = Box::pin(inner.refresh_derived(&mut lane));
        for (title, guarded) in [("a", false), ("b", true), ("c", false), ("d", false)] {
            let resume = f.next_pin(&mut refresh, guarded, head).await;
            head = f.edit(local, title).await.change_head;
            resume.send(()).unwrap();
        }
        assert!(matches!(
            refresh.await.unwrap(),
            DerivedRefreshStep::BoundaryFailed {
                error: Error::Catalog(CatalogError::StaleDirectory),
                ..
            }
        ));
        assert!(!local.is_remote_item_pull_paused(space));
        assert_eq!(f.current().await.binding, initial.binding);

        let head = f.edit(local, "restart").await.change_head;
        let mut refresh = Box::pin(inner.refresh_derived(&mut lane));
        let resume = f.next_pin(&mut refresh, false, head).await;
        let head = f.edit(local, "interrupt").await.change_head;
        resume.send(()).unwrap();
        let blocked = f.next_pin(&mut refresh, true, head).await;
        inner.scheduler_stop.cancel();
        assert!(matches!(refresh.await.unwrap(), DerivedRefreshStep::Idle));
        assert!(blocked.is_closed());
        assert!(!local.is_remote_item_pull_paused(space));
        assert_eq!(f.current().await.binding, initial.binding);
    })
    .await
    .unwrap();
    f.host.close().await.unwrap();
}
