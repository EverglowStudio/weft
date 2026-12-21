use super::*;
use serde_json::Value;
use tracing::instrument::WithSubscriber;
use weft_host_logging::{ACTIVE_FILE, Logging};

struct View {
    live: bool,
    foreground: bool,
}

impl DerivedNamespace for View {
    fn foreground_refresh(&self, _: &DerivedPlan) -> bool {
        self.foreground
    }

    fn live_directories(&self, _: &DerivedPlan) -> bool {
        self.live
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
        directory: &'a DerivedDirectory,
        after: &'a str,
        _: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let mut entries = Vec::new();
            if directory == &binding.plan.root && binding.plan.bytes == b"new" && after.is_empty() {
                for name in ["private-child-a", "private-child-b"] {
                    let key = name.as_bytes().to_vec();
                    entries.push(DerivedEntry {
                        name: name.into(),
                        identity: key.clone(),
                        target: DerivedTarget::Directory(DerivedDirectory { key }),
                        mtime_ns: None,
                    });
                }
            }
            Ok(DerivedPage {
                entries,
                through: after.into(),
                has_more: false,
            })
        })
    }
}

fn expected_key(value: &str) -> u64 {
    let hash = blake3::hash(value.as_bytes());
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

#[tokio::test]
async fn full_refresh_reports_overlapping_pull_pauses_without_exposing_identifiers() {
    let (_temp, host, mount, next) = candidate(false, RefreshLane::Background).await;
    let inner = &mount.inner;
    let config = &inner.options.catalog;
    let previous = inner
        .catalog
        .applied_lookup(&next.mount_id, next.parent, &next.name)
        .await
        .unwrap()
        .unwrap();
    settle_switch(
        inner.catalog.clone(),
        GenerationSwitch {
            operation_id: id(),
            next: next.clone(),
            expected: Some(previous.stamp()),
        },
    )
    .await
    .unwrap();
    while inner.retire_derived().await.unwrap() {}
    let temp = tempfile::tempdir().unwrap();
    let logging = Logging::open(temp.path(), "weft::mount_derived=info").unwrap();
    let mut heads = Vec::new();
    for overlap in [true, false] {
        let external = if overlap {
            Some(inner.owner.pause_remote_item_pull(&config.space).await)
        } else {
            None
        };
        let edit = inner
            .store
            .item_mutate(
                &config.space,
                &id(),
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(config.root_item_id.clone()),
                    title: format!("private-edit-{overlap}"),
                }],
            )
            .await
            .unwrap();
        heads.push(edit.state.change_head);
        let step = inner
            .refresh_derived(&mut RefreshLane::Background.round())
            .with_subscriber(logging.dispatch())
            .await
            .unwrap();
        assert!(matches!(step, DerivedRefreshStep::More));
        assert_eq!(
            inner.owner.is_remote_item_pull_paused(&config.space),
            overlap
        );
        drop(external);
        let current = inner
            .catalog
            .current_derived_generation(&next.mount_id, &next.boundary_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.binding.generation_id, next.generation_id);
        assert_eq!(
            current.binding.input.version.change_head,
            edit.state.change_head
        );
        while inner.retire_derived().await.unwrap() {}
    }
    let counts = logging.close().await.unwrap();
    assert_eq!((counts.oversized, counts.dropped), (0, 0));
    let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
    for private in [
        &next.mount_id,
        &next.boundary_id,
        &next.generation_id,
        &config.space.workspace_id,
    ] {
        assert!(!output.contains(private));
    }
    assert!(!output.contains("private-"));
    let events: Vec<_> = output
        .lines()
        .map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["redacted_fields"], 0);
            let fields = &event["fields"];
            assert_eq!(fields["view_key"], expected_key(&next.boundary_id));
            assert_eq!(fields["reason"], "full");
            fields.clone()
        })
        .collect();
    let mut events = events.iter().peekable();
    for (head, overlap) in heads.into_iter().zip([true, false]) {
        let request = events.next().unwrap();
        assert_eq!(request["operation"], "derived_pull_pause");
        let first = events.next().unwrap();
        assert_eq!(first["operation"], "derived_page");
        assert_eq!(first["page"], 1);
        assert_eq!(first["input_head"], head);
        assert_eq!(first["root"], true);
        assert_eq!(first["continuation"], false);
        assert_eq!(first["entries"], 2);
        assert_eq!(first["outcome"], "ok");
        assert!(first["generation_key"].is_u64());
        assert!(first["start_after_drain_us"].is_u64());
        while let Some(child) = events.next_if(|e| e["operation"] == "derived_page") {
            assert_eq!(child["generation_key"], first["generation_key"]);
            assert_eq!(child["slow"], true);
            assert_eq!(child["root"], false);
        }
        let summary = events.next().unwrap();
        assert_eq!(summary["operation"], "derived_page_summary");
        assert_eq!(summary["generation_key"], first["generation_key"]);
        assert!(summary["generation_ordinal"].is_i64());
        assert_eq!(summary["outcome"], "Ready");
        assert_eq!(summary["pages"], 3);
        let release = events.next().unwrap();
        assert_eq!(release["operation"], "derived_pull_pause");
        assert_eq!(request["stage"], "requested");
        assert_eq!(request["already_paused"], overlap);
        assert_eq!(release["stage"], "released");
        assert_eq!(release["still_paused"], overlap);
        assert_eq!(release["drained"], true);
        assert!(release["held_ms"].is_u64() && release["drain_ms"].is_u64());
    }
    assert!(events.next().is_none());
    host.close().await.unwrap();
}

async fn candidate(
    live: bool,
    lane: RefreshLane,
) -> (
    tempfile::TempDir,
    Arc<FileHost>,
    Arc<MountHost>,
    GenerationRootRef,
) {
    let (temp, host, mount) = open_derived_mount(Arc::new(View {
        live,
        foreground: lane == RefreshLane::Foreground,
    }))
    .await;
    let mut request = DerivedMount {
        boundary_id: id(),
        name: "private-view".into(),
        parent: OccurrenceId::ROOT,
        plan: DerivedPlan {
            format: 1,
            bytes: b"old".to_vec(),
            digest: "1".repeat(64),
            root: DerivedDirectory {
                key: b"private-root".to_vec(),
            },
        },
    };
    let initial = mount.prepare_derived(request.clone()).await.unwrap();
    settle_switch(
        mount.inner.catalog.clone(),
        GenerationSwitch {
            operation_id: id(),
            next: initial,
            expected: None,
        },
    )
    .await
    .unwrap();
    request.plan.bytes = b"new".to_vec();
    request.plan.digest = "2".repeat(64);
    let next = mount.prepare_derived(request).await.unwrap();
    (temp, host, mount, next)
}

async fn observed_refresh(
    mount: &MountHost,
    next: &GenerationRootRef,
    lane: RefreshLane,
) -> (Result<DerivedRefreshStep>, Vec<Value>) {
    let temp = tempfile::tempdir().unwrap();
    let logging = Logging::open(temp.path(), "weft::mount_derived=info").unwrap();
    let result = mount
        .inner
        .refresh_derived(&mut lane.round())
        .with_subscriber(logging.dispatch())
        .await;
    let counts = logging.close().await.unwrap();
    assert_eq!(counts.oversized, 0);
    assert_eq!(counts.dropped, 0);
    let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
    (result, publication_events(&output, next))
}

fn publication_events(output: &str, next: &GenerationRootRef) -> Vec<Value> {
    for private in [
        &next.mount_id,
        &next.boundary_id,
        &next.generation_id,
        &next.name,
    ] {
        assert!(!output.contains(private));
    }
    assert!(!output.contains("private-"));
    let records: Vec<_> = output
        .lines()
        .map(|line| {
            let record: Value = serde_json::from_str(line).unwrap();
            assert_eq!(record["redacted_fields"], 0);
            let fields = &record["fields"];
            assert_eq!(fields["operation"], "derived_publish");
            assert_eq!(fields["view_key"], expected_key(&next.boundary_id));
            assert_eq!(fields["generation_key"], expected_key(&next.generation_id));
            fields.clone()
        })
        .collect();
    assert!(!records.is_empty(), "missing derived publication events");
    assert_eq!(records[0]["stage"], "submitted");
    assert!(records[0]["operation_key"].is_u64());
    for event in &records[1..] {
        assert_eq!(event["operation_key"], records[0]["operation_key"]);
        assert!(event["elapsed_ms"].is_u64());
    }
    records
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_logs_both_refresh_lanes_to_the_host_without_a_global_subscriber() {
    for (lane, label) in [
        (RefreshLane::Background, "background"),
        (RefreshLane::Foreground, "foreground"),
    ] {
        let (temp, host, mount, next) = candidate(true, lane).await;
        host.logging()
            .set_filter("weft::mount_derived=info")
            .unwrap();
        let mut changes = mount.inner.directory_changes.subscribe();
        // The existing test publisher enables mounted scheduling. The live
        // switch itself goes through the real catalog and notification path.
        *mount.inner.test_derived_switch.lock().unwrap() = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        mount.inner.wake.notify_one();
        tokio::time::timeout(Duration::from_secs(10), changes.changed())
            .await
            .expect("automatic refresh did not publish")
            .unwrap();
        // Close joins the scheduler before draining this host's log writer.
        host.close().await.unwrap();
        assert!(tracing::Dispatch::default().is::<tracing::subscriber::NoSubscriber>());
        let output =
            std::fs::read_to_string(temp.path().join("library/logs").join(ACTIVE_FILE)).unwrap();
        let records = publication_events(&output, &next);
        assert_eq!(records.len(), 3);
        assert!(records.iter().all(|event| event["lane"] == label));
        assert_eq!(records[1]["stage"], "catalog_committed");
        assert_eq!(records[2]["stage"], "completed");
    }
}

#[tokio::test]
async fn live_refresh_distinguishes_no_native_work_from_failure_after_catalog_commit() {
    for (held, retire_error) in [(false, false), (true, false), (false, true)] {
        let (_temp, host, mount, next) = candidate(true, RefreshLane::Background).await;
        let inner = &mount.inner;
        let anchor = inner
            .catalog
            .applied_lookup(&next.mount_id, next.parent, &next.name)
            .await
            .unwrap()
            .unwrap();
        let mut receiver = inner.directory_changes.subscribe();
        let before = receiver.borrow_and_update().revision;
        inner
            .test_fail_retire_unlinks
            .store(retire_error, Ordering::SeqCst);
        if held {
            // A real held directory requires native changes. The detached publisher
            // rejects them after the catalog has already committed the new root.
            let session = wire::MountSession {
                mount_id: next.mount_id.clone(),
                session_id: id(),
            };
            inner
                .items
                .lock()
                .unwrap()
                .retain(&session, &anchor)
                .unwrap();
        }
        let (result, records) = observed_refresh(&mount, &next, RefreshLane::Background).await;
        assert!(receiver.has_changed().unwrap());
        let observed = receiver.borrow_and_update().clone();
        assert_eq!(observed.revision, before + 1);
        assert_eq!(
            observed.since(before, inner).roots,
            [anchor.occurrence_id.0]
        );
        assert!(
            inner
                .catalog
                .deferred_live_generations(&next.mount_id)
                .is_empty()
        );
        assert!(!receiver.has_changed().unwrap());
        inner.items.lock().unwrap().clear();
        assert_eq!(records.len(), 3);
        assert_eq!(records[1]["stage"], "catalog_committed");
        assert_eq!(records[1]["native_changes"], if held { 2 } else { 0 });
        let end = &records[2];
        assert_eq!(end["lane"], "background");
        assert_eq!(end["live"], true);
        assert_eq!(end["catalog_committed"], true);
        assert_eq!(end["native_applied"], 0);
        assert!(end["catalog_ms"].is_u64());
        assert!(end["native_ms"].is_u64());
        assert_eq!(end["callback_time_known"], false);
        assert!(end.get("callback_transaction_ns").is_none());
        if held {
            assert!(matches!(
                result,
                Err(Error::Publisher(weft_mount_publisher::Error::Unmounted))
            ));
            assert_eq!(end["stage"], "failed");
            assert_eq!(end["failed_at"], "native_changes");
        } else if retire_error {
            assert!(matches!(
                result,
                Err(Error::Catalog(CatalogError::Conflict))
            ));
            assert_eq!(end["stage"], "failed");
            assert_eq!(end["failed_at"], "retire_unlinks");
        } else {
            assert!(matches!(result, Ok(DerivedRefreshStep::More)));
            assert_eq!(end["stage"], "completed");
        }
        let current = inner
            .catalog
            .current_derived_generation(&next.mount_id, &next.boundary_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.binding.generation_id, next.generation_id);
        // The publisher retains the original queue failure through close.
        let close = host.close().await;
        if held {
            assert!(matches!(
                close,
                Err(Error::Publisher(weft_mount_publisher::Error::Unmounted))
            ));
        } else {
            close.unwrap();
        }
    }
}

#[tokio::test]
async fn switch_refresh_uses_only_receipt_timestamps_and_redacts_failure_details() {
    let (_temp, host, mount, next) = candidate(false, RefreshLane::Manual).await;
    let inner = &mount.inner;
    let scheduler = inner.derived_refresh.write().await;
    *inner.test_derived_switch.lock().unwrap() = Some(Arc::new(|_, _| {
        async { Err(Error::Invalid("private-/path/error")) }.boxed()
    }));
    let (failed, events) = observed_refresh(&mount, &next, RefreshLane::Manual).await;
    assert!(matches!(failed, Err(Error::Invalid("private-/path/error"))));
    assert_eq!(events[1]["stage"], "failed");
    assert_eq!(events[1]["error"], "InvalidArgument");
    assert!(events[1].get("catalog_committed").is_none());
    assert_eq!(events[1]["callback_time_known"], false);

    let receipt = Arc::new(OnceLock::new());
    let captured = receipt.clone();
    *inner.test_derived_switch.lock().unwrap() = Some(Arc::new(move |catalog, switch| {
        let captured = captured.clone();
        async move {
            let publication = settle_switch(catalog, switch).await?;
            captured.set(publication.clone()).unwrap();
            Ok(publication)
        }
        .boxed()
    }));
    let (result, events) = observed_refresh(&mount, &next, RefreshLane::Manual).await;
    assert!(matches!(result, Ok(DerivedRefreshStep::More)));
    let publication = receipt.get().unwrap();
    let end = &events[1];
    assert_eq!(events.len(), 2);
    assert_eq!(end["stage"], "receipt");
    assert_eq!(end["live"], false);
    assert_eq!(end["catalog_committed"], true);
    assert_eq!(
        end["operation_key"],
        expected_key(&publication.request.operation_id)
    );
    assert_eq!(end["syscall_started_ns"], 1);
    assert_eq!(end["syscall_returned_ns"], 3);
    assert_eq!(end["callbacks_drained_ns"], 4);
    assert_eq!(
        end["callback_transaction_ns"],
        publication.callback_transaction_ns.unwrap()
    );
    assert_eq!(end["settled_ns"], publication.settled_ns.unwrap());
    assert_eq!(end["callback_time_known"], true);
    drop(scheduler);
    host.close().await.unwrap();
}
