use super::*;
use std::{future::Future, pin::Pin};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(10);

struct Fixture {
    _temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    view: Arc<PausedPreparation>,
    request: DerivedMount,
    initial: GenerationRootRef,
}

impl Fixture {
    async fn open() -> Self {
        let view = Arc::new(PausedPreparation {
            refresh: AtomicBool::new(true),
            stale: false,
            root_pages: AtomicUsize::new(2),
            second_page: Notify::new(),
            resume: Notify::new(),
        });
        let (_temporary, host, mount) = open_derived_mount(view.clone()).await;
        let request = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"date-type".to_vec(),
                digest: "a".repeat(64),
                root: DerivedDirectory {
                    key: b"date-type".to_vec(),
                },
            },
        };
        let initial = mount.prepare_derived(request.clone()).await.unwrap();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: initial.clone(),
                expected: None,
            },
        )
        .await
        .unwrap();
        Self {
            _temporary,
            host,
            mount,
            view,
            request,
            initial,
        }
    }

    fn catalog(&self) -> &CatalogStore {
        &self.mount.inner.catalog
    }

    fn mount_id(&self) -> &str {
        &self.initial.mount_id
    }

    async fn advance(&self, title: &str) -> u64 {
        let mount = &self.mount.inner.options.catalog;
        self.host
            .platform()
            .item_mutate(
                &mount.space,
                &id(),
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(mount.root_item_id.clone()),
                    title: title.into(),
                }],
            )
            .await
            .unwrap()
            .state
            .change_head
    }

    async fn current(&self) -> DerivedGeneration {
        self.catalog()
            .derived_generations(self.mount_id())
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.phase == DerivedPhase::Current)
            .unwrap()
    }

    async fn pause_at_second_page<F: Future>(&self, preparation: Pin<&mut F>) {
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                _ = self.view.second_page.notified() => {},
                _ = preparation => panic!("preparation stopped before the first page committed"),
            }
        })
        .await
        .expect("preparation should pause after its committed first page");
    }

    #[cfg(target_os = "macos")]
    async fn hold_original_directory(
        &self,
    ) -> (wire::MountSession, wire::Snapshot, wire::PageRequest) {
        let info = self
            .mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: self.mount_id().into(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();
        let view = self
            .mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &info.root),
                name: self.request.name.clone(),
            })
            .await
            .unwrap();
        let target = item_target(&info.session, &view);
        let lease = self
            .mount
            .begin_directory(wire::BeginDirectoryRequest {
                target: target.clone(),
                lease_id: id(),
            })
            .await
            .unwrap();
        assert_eq!(lease.generation, view.entry.occurrence_id.to_string());
        assert_eq!(
            self.mount
                .inner
                .directory_leases
                .lock()
                .unwrap()
                .get(&lease.lease_id)
                .and_then(|held| held.input_generation.as_deref()),
            Some(self.initial.generation_id.as_str())
        );
        let request = wire::PageRequest {
            target,
            through: String::new(),
            limit: 16,
            lease_id: Some(lease.lease_id),
            include_dots: false,
        };
        (info.session, view, request)
    }
}

#[tokio::test]
async fn refresh_replaces_an_unowned_preparing_generation_in_the_same_mount() {
    let f = Fixture::open().await;
    #[cfg(target_os = "macos")]
    let (session, held, page) = f.hold_original_directory().await;
    #[cfg(target_os = "macos")]
    let before = f.mount.page(page.clone()).await.unwrap();

    let stale_head = f.advance("Unfinished input").await;
    let orphan = f
        .catalog()
        .begin_derived(f.mount_id(), &f.request)
        .await
        .unwrap();
    assert_eq!(orphan.binding.input.version.change_head, stale_head);
    f.view.root_pages.store(0, Ordering::SeqCst);
    let mut preparation = Box::pin(f.catalog().complete_derived_using(
        f.mount_id(),
        &orphan.binding,
        &f.request.plan,
        None,
        None,
    ));
    f.pause_at_second_page(preparation.as_mut()).await;
    // A failed owner can leave committed rows in an unissued candidate.
    // Dropping the catalog compiler here leaves the saved rows without an owner.
    drop(preparation);
    assert!(
        f.catalog()
            .pending_generations(f.mount_id())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        f.current().await.binding.generation_id,
        f.initial.generation_id
    );
    let latest = f.advance("Latest input").await;

    let scheduler = f.mount.inner.derived_refresh.write().await;
    *f.mount.inner.test_derived_switch.lock().unwrap() = Some(Arc::new(|catalog, switch| {
        settle_switch(catalog, switch).boxed()
    }));
    // Drive the same refresh entry point as explicit refresh, without racing
    // the automatic lane for the test publisher's mount.
    for _ in 0..4 {
        let step = f
            .mount
            .inner
            .refresh_derived(&mut RefreshLane::Manual.round())
            .await
            .unwrap();
        if !matches!(step, DerivedRefreshStep::More) {
            break;
        }
        if f.current().await.binding.input.version.change_head == latest {
            break;
        }
    }
    let current = f.current().await;
    assert_eq!(
        current.binding.input.version.change_head, latest,
        "an orphan must not block same-mount refresh"
    );
    assert_ne!(current.binding.generation_id, orphan.binding.generation_id);
    assert!(
        f.catalog()
            .derived_generations(f.mount_id())
            .await
            .unwrap()
            .iter()
            .all(
                |row| row.binding.generation_id != orphan.binding.generation_id
                    || row.phase == DerivedPhase::Released
            )
    );
    let published = f
        .catalog()
        .applied_lookup(f.mount_id(), f.request.parent, &f.request.name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.canonical_item_id, current.binding.generation_id);

    #[cfg(target_os = "macos")]
    {
        let after = f.mount.page(page.clone()).await.unwrap();
        let identities = |p: wire::DirectoryPage| {
            p.entries
                .into_iter()
                .map(|s| (s.entry.name, s.entry.file_id, s.native_incarnation))
                .collect::<Vec<_>>()
        };
        assert_eq!(before.entries.len(), 2);
        assert_eq!(identities(before), identities(after));
        f.mount
            .end_directory(wire::EndDirectoryRequest {
                session: session.clone(),
                lease_id: page.lease_id.unwrap(),
            })
            .await
            .unwrap();
        f.mount
            .reclaim(wire::ReclaimRequest {
                target: page.target,
                retain_id: held.retain_id.unwrap(),
            })
            .await
            .unwrap();
        drop(scheduler);
        f.mount.detach(session).await.unwrap();
    }
    #[cfg(not(target_os = "macos"))]
    drop(scheduler);
    f.host.close().await.unwrap();
}

#[tokio::test]
async fn refresh_keeps_the_preparing_generation_owned_by_explicit_preparation() {
    let f = Fixture::open().await;
    let head = f.advance("Explicit input").await;
    f.view.root_pages.store(0, Ordering::SeqCst);
    let mut explicit = Box::pin(f.mount.prepare_derived(f.request.clone()));
    f.pause_at_second_page(explicit.as_mut()).await;
    let owned = f
        .catalog()
        .derived_generations(f.mount_id())
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.phase == DerivedPhase::Preparing)
        .unwrap();
    assert_eq!(owned.binding.input.version.change_head, head);
    assert!(
        f.catalog()
            .pending_generations(f.mount_id())
            .await
            .unwrap()
            .is_empty()
    );

    assert!(
        !tokio::time::timeout(WAIT, f.mount.refresh_derived())
            .await
            .expect("refresh must defer to the active preparation")
            .unwrap()
    );
    assert!(
        f.catalog()
            .derived_generations(f.mount_id())
            .await
            .unwrap()
            .iter()
            .any(
                |row| row.binding.generation_id == owned.binding.generation_id
                    && row.phase == DerivedPhase::Preparing
            )
    );
    assert_eq!(
        f.current().await.binding.generation_id,
        f.initial.generation_id
    );

    f.view.resume.notify_one();
    let prepared = explicit.await.unwrap();
    assert_eq!(prepared.generation_id, owned.binding.generation_id);
    assert_eq!(prepared.nodes, 2);
    let previous = f
        .catalog()
        .applied_lookup(f.mount_id(), f.request.parent, &f.request.name)
        .await
        .unwrap()
        .unwrap();
    settle_switch(
        f.catalog().clone(),
        GenerationSwitch {
            operation_id: id(),
            next: prepared.clone(),
            expected: Some(previous.stamp()),
        },
    )
    .await
    .unwrap();
    let current = f.current().await;
    assert_eq!(current.binding.generation_id, prepared.generation_id);
    assert_eq!(current.binding.input.version.change_head, head);
    f.host.close().await.unwrap();
}
