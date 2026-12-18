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

struct View {
    inner: OnceLock<Weak<Inner>>,
    scoped: bool,
    pins: mpsc::UnboundedSender<Pin>,
    builds: Mutex<Vec<(DerivedBuildOutcome, bool)>>,
}

struct Reader<'a> {
    view: &'a View,
    reads: ItemReadSnapshot,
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
    fn foreground_refresh(&self, _: &DerivedPlan) -> bool {
        true
    }

    fn live_directories(&self, _: &DerivedPlan) -> bool {
        true
    }

    fn observe_build(&self, event: DerivedBuildObservation) {
        if event.decision == DerivedBuildDecision::Partial {
            let inner = self.inner();
            let paused = inner
                .owner
                .is_remote_item_pull_paused(&inner.options.catalog.space);
            self.builds.lock().unwrap().push((event.outcome, paused));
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
        assert_eq!(
            *f.view.builds.lock().unwrap(),
            [
                (DerivedBuildOutcome::Stale, false),
                (DerivedBuildOutcome::Ready, true)
            ]
        );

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
