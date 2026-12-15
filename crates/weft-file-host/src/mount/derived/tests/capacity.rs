use super::*;
use tokio::sync::{Notify, watch};

const SWITCH_ROWS: u32 = 2_048;

#[derive(Default)]
struct Views {
    pause: AtomicBool,
    entered: Notify,
    resume: Notify,
    fail_page: AtomicBool,
    duplicate: AtomicBool,
}

impl DerivedNamespace for Views {
    fn foreground_refresh(&self, plan: &DerivedPlan) -> bool {
        plan.root.key == b"front"
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            if self.foreground_refresh(plan) && self.pause.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Ok(plan.clone())
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            if self.fail_page.load(Ordering::SeqCst) {
                return Err(CatalogError::Capacity);
            }
            if binding.plan.bytes == b"large" && *directory == binding.plan.root {
                let start = after.parse::<u32>().unwrap_or_default();
                let end = (start + limit).min(SWITCH_ROWS);
                let child = |i: u32| {
                    let name = format!("child-{i}");
                    let key = name.as_bytes().to_vec();
                    DerivedEntry {
                        identity: key.clone(),
                        name,
                        target: DerivedTarget::Directory(DerivedDirectory { key }),
                        mtime_ns: None,
                    }
                };
                if start < SWITCH_ROWS {
                    return Ok(DerivedPage {
                        entries: (start..end).map(child).collect(),
                        through: end.to_string(),
                        has_more: true,
                    });
                }
                // The previous batch is committed before this final page.
                if self.pause.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.resume.notified().await;
                }
                if self.duplicate.swap(false, Ordering::SeqCst) {
                    return Ok(DerivedPage {
                        entries: vec![child(0)],
                        through: after.into(),
                        has_more: false,
                    });
                }
            }
            Ok(DerivedPage {
                entries: vec![],
                through: String::new(),
                has_more: false,
            })
        })
    }
}

// Keep each outgoing directory alive through the same native reference table
// used by retirement. The empty views advance by equivalent-tree comparison.
async fn install(inner: &Inner, name: &str, count: u64) -> Vec<wire::ReclaimRequest> {
    let mount_id = &inner.options.catalog.mount_id;
    let session = wire::MountSession {
        mount_id: mount_id.clone(),
        session_id: id(),
    };
    let request = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: name.into(),
        plan: DerivedPlan {
            format: 1,
            bytes: name.as_bytes().to_vec(),
            digest: "a".repeat(64),
            root: DerivedDirectory {
                key: name.as_bytes().to_vec(),
            },
        },
    };
    let mut held = Vec::new();
    for _ in 0..count {
        let old = inner
            .catalog
            .applied_lookup(mount_id, request.parent, name)
            .await
            .unwrap();
        if let Some(entry) = &old {
            held.push(wire::ReclaimRequest {
                target: wire::ItemRequest {
                    session: session.clone(),
                    item: wire::ItemIdentity {
                        file_id: entry.file_id.0,
                        occurrence_id: entry.occurrence_id.0,
                    },
                    native_incarnation: entry.native_incarnation,
                },
                retain_id: inner.items.lock().unwrap().retain(&session, entry).unwrap(),
            });
        }
        let next = inner.prepare_derived(request.clone()).await.unwrap();
        settle_switch(
            inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next,
                expected: old.map(|entry| entry.stamp()),
            },
        )
        .await
        .unwrap();
    }
    held
}

async fn dirty(host: &FileHost, inner: &Inner) -> u64 {
    let config = &inner.options.catalog;
    host.platform()
        .item_mutate(
            &config.space,
            &id(),
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(config.root_item_id.clone()),
                title: "updated".into(),
            }],
        )
        .await
        .unwrap()
        .state
        .change_head
}

async fn rows(inner: &Inner) -> Vec<DerivedGeneration> {
    inner
        .catalog
        .derived_generations(&inner.options.catalog.mount_id)
        .await
        .unwrap()
}

#[tokio::test]
async fn rule_switch_retries_reuse_the_last_slot_without_maintenance() {
    let views = Arc::new(Views::default());
    let (_temp, host, mount) = open_derived_mount(views.clone()).await;
    let inner = &mount.inner;
    let scheduler = inner.derived_refresh.write().await;
    install(inner, "back", MAX_DERIVED_GENERATIONS - 1).await;
    let before = rows(inner).await;
    assert_eq!(before.len() as u64, MAX_DERIVED_GENERATIONS - 1);
    let current = before
        .iter()
        .find(|r| r.phase == DerivedPhase::Current)
        .unwrap();
    let desired = DerivedMount {
        boundary_id: current.boundary_id.clone(),
        parent: current.parent,
        name: current.name.clone(),
        plan: DerivedPlan {
            bytes: b"large".to_vec(),
            digest: "b".repeat(64),
            ..current.binding.plan.clone()
        },
    };
    let attempt =
        || mount.prepare_derived_rule_switch(desired.clone(), None, CancellationToken::new());
    views.pause.store(true, Ordering::SeqCst);
    let mut first = Box::pin(attempt());
    tokio::select! {
        result = &mut first => panic!("switch stopped before its last page: {result:?}"),
        _ = views.entered.notified() => {}
    }
    assert_eq!(rows(inner).await.len() as u64, MAX_DERIVED_GENERATIONS);
    let head = dirty(&host, inner).await;
    views.resume.notify_one();
    assert!(matches!(
        first.await,
        Err(Error::Catalog(CatalogError::StaleDirectory))
    ));

    // A duplicate name in the next candidate's final page conflicts with its
    // first committed batch. Both failures must return the slot to the caller.
    views.duplicate.store(true, Ordering::SeqCst);
    let conflict = attempt().await.unwrap_err();
    assert!(
        matches!(conflict, Error::Catalog(CatalogError::Conflict)),
        "{conflict:?}"
    );
    let ready = attempt().await.unwrap().unwrap();
    assert_eq!(ready.nodes, SWITCH_ROWS);
    let after = rows(inner).await;
    assert_eq!(after.len() as u64, MAX_DERIVED_GENERATIONS);
    let candidate = after
        .iter()
        .find(|r| r.phase == DerivedPhase::Ready)
        .unwrap();
    assert_eq!(candidate.binding.generation_id, ready.generation_id);
    assert_eq!(candidate.binding.input.version.change_head, head);
    drop(scheduler);
    host.close().await.unwrap();
}

#[tokio::test]
async fn foreground_resumes_after_last_holder_drains_without_an_owner_change() {
    let (_temp, host, mount) = open_derived_mount(Arc::new(Views::default())).await;
    let inner = &mount.inner;
    let held = install(inner, "front", MAX_DERIVED_GENERATIONS).await;
    assert!(!inner.retire_derived().await.unwrap());
    let head = dirty(&host, inner).await;
    crate::mount::refresh(&inner.owner).await.unwrap();
    let mut changes = inner.owner.changes();
    changes.mark_unchanged();
    let (_state, mounted) = watch::channel(true);
    let mut foreground = Box::pin(tokio::task::unconstrained(
        inner.run_foreground_refresh(mounted),
    ));
    // Poll the real foreground loop first, then wait for its read guard to
    // drain. The same barrier below requires the slot wake to start a step.
    let step = async |foreground: &mut std::pin::Pin<Box<_>>| {
        tokio::select! {
            biased;
            _ = foreground => panic!("foreground stopped"),
            _ = inner.derived_refresh.write() => {}
        }
    };
    step(&mut foreground).await;
    let before = rows(inner).await;
    assert_eq!(before.len() as u64, MAX_DERIVED_GENERATIONS);
    let current = before
        .iter()
        .find(|r| r.phase == DerivedPhase::Current)
        .unwrap();
    assert_eq!(current.dirty.through, head);
    assert!(boundary_is_dirty(current));
    let last = &held[0];
    assert!(
        inner
            .items
            .lock()
            .unwrap()
            .reclaim(&last.target, last.retain_id.parse().unwrap())
            .unwrap()
    );
    assert!(
        inner
            .refresh_step(&mut RefreshLane::Background.round())
            .await
    );
    assert_eq!(rows(inner).await.len() as u64, MAX_DERIVED_GENERATIONS - 1);
    assert!(!changes.has_changed().unwrap());
    step(&mut foreground).await;
    let after = rows(inner).await;
    let updated = after
        .iter()
        .find(|r| r.phase == DerivedPhase::Current)
        .unwrap();
    assert_eq!(updated.binding.input.version.change_head, head);
    assert_eq!(
        after
            .iter()
            .filter(|r| r.phase == DerivedPhase::Retiring)
            .count(),
        held.len() - 1
    );
    assert!(mount.derived_failure().borrow().is_none());
    drop(foreground);
    host.close().await.unwrap();
}

#[tokio::test]
async fn losing_the_last_slot_to_the_other_lane_does_not_block_the_head() {
    let views = Arc::new(Views::default());
    let (_temp, host, mount) = open_derived_mount(views.clone()).await;
    let inner = &mount.inner;
    install(inner, "front", MAX_DERIVED_GENERATIONS - 2).await;
    install(inner, "back", 1).await;
    let head = dirty(&host, inner).await;
    views.pause.store(true, Ordering::SeqCst);
    let mut round = RefreshLane::Foreground.round();
    let mut front = Box::pin(inner.refresh_derived(&mut round));
    tokio::select! {
        _ = &mut front => panic!("foreground did not reach planning"),
        _ = views.entered.notified() => {}
    }
    assert!(
        inner
            .refresh_step(&mut RefreshLane::Background.round())
            .await
    );
    assert_eq!(rows(inner).await.len() as u64, MAX_DERIVED_GENERATIONS);
    views.resume.notify_one();
    match front.await.unwrap() {
        DerivedRefreshStep::Idle => {}
        DerivedRefreshStep::More => panic!("full mount requested another scan"),
        DerivedRefreshStep::BoundaryFailed { error, .. } => panic!("blocked the head: {error:?}"),
    }
    assert!(inner.derived_blocked.lock().unwrap().is_empty());
    assert!(
        inner
            .refresh_step(&mut RefreshLane::Background.round())
            .await
    );
    assert!(inner.refresh_step(&mut round).await);
    let generations = rows(inner).await;
    assert!(
        generations
            .iter()
            .filter(|r| r.phase == DerivedPhase::Current)
            .all(|r| r.binding.input.version.change_head == head)
    );
    assert!(mount.derived_failure().borrow().is_none());
    host.close().await.unwrap();
}

#[tokio::test]
async fn page_capacity_stays_blocked_after_candidate_cleanup() {
    let views = Arc::new(Views::default());
    let (_temp, host, mount) = open_derived_mount(views.clone()).await;
    let inner = &mount.inner;
    install(inner, "front", 1).await;
    let head = dirty(&host, inner).await;
    views.fail_page.store(true, Ordering::SeqCst);
    let mut round = RefreshLane::Foreground.round();
    assert!(!inner.refresh_step(&mut round).await);
    assert!(matches!(
        mount.derived_failure().borrow().as_ref(),
        Some(Error::Catalog(CatalogError::Capacity))
    ));
    views.fail_page.store(false, Ordering::SeqCst);
    assert!(!inner.refresh_step(&mut round).await);
    let current = &rows(inner).await[0];
    assert_eq!(current.dirty.through, head);
    assert!(boundary_is_dirty(current));
    assert!(mount.refresh_derived().await.unwrap());
    assert_eq!(rows(inner).await[0].binding.input.version.change_head, head);
    host.close().await.unwrap();
}
