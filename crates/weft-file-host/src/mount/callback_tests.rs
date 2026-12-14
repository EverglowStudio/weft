//! Registry contracts against real catalog SQL. These do not emulate FSKit or
//! claim an attached `weft-mount-publisher` syscall: mounted callbacks require the native harness.
use super::*;
use crate::{Config, FileHost, mount::MountOptions};
use std::time::Duration;
use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};

#[cfg(target_os = "macos")]
fn check_diagnostic_frame(record: &mut serde_json::Value, sequence: u64) {
    let object = record.as_object_mut().unwrap();
    let run_id = object.remove("run_id").unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(run_id.as_str().unwrap())
            .unwrap()
            .get_version_num(),
        7
    );
    assert_eq!(object.remove("sequence").unwrap(), sequence);
    assert!(object.remove("monotonic_us").unwrap().is_u64());
    for key in [
        "dropped",
        "oversized",
        "io_errors",
        "overwritten_files",
        "redacted_fields",
    ] {
        assert_eq!(object.remove(key).unwrap(), 0, "{key}");
    }
}

#[cfg(target_os = "macos")]
#[path = "materialized_tests.rs"]
mod materialized_tests;

#[cfg(target_os = "macos")]
#[path = "close_tests.rs"]
mod close_tests;

#[cfg(target_os = "macos")]
#[path = "incarnation_tests.rs"]
mod incarnation_tests;

#[cfg(target_os = "macos")]
#[path = "inspection_tests.rs"]
mod inspection_tests;

#[cfg(target_os = "macos")]
#[path = "rejection_tests.rs"]
mod rejection_tests;

#[cfg(target_os = "macos")]
#[path = "unmount_tests.rs"]
mod unmount_tests;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn host() -> (
    tempfile::TempDir,
    Arc<FileHost>,
    Arc<super::super::MountHost>,
) {
    host_with_namespace(None).await
}

async fn host_with_namespace(
    namespace: Option<Arc<dyn catalog::DerivedNamespace>>,
) -> (
    tempfile::TempDir,
    Arc<FileHost>,
    Arc<super::super::MountHost>,
) {
    let temporary = tempfile::tempdir().unwrap();
    let host = FileHost::initialize(Config {
        data_root: temporary.path().join("library"),
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 1024 * 1024,
        },
    })
    .await
    .unwrap();
    let space = ItemSpaceKey {
        app_id: "reply-registry-contract".into(),
        workspace_id: id(),
    };
    let root = host
        .platform()
        .item_mutate(
            &space,
            &id(),
            None,
            &[ItemMutation::Create {
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                title: "Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let mount = host
        .initialize_mount(MountOptions {
            filesystem_type: weft_mount_bridge::FileSystemType::parse("weftfs".into()).unwrap(),
            derived_namespace: namespace,
            catalog: catalog::MountConfig {
                mount_id: id(),
                space,
                root_item_id: root.created_items["root"].clone(),
                max_realized_entries: 1000,
            },
            cache: Default::default(),
            writeback: weft_writeback::Limits {
                max_dirty_bytes: 4 * 1024 * 1024,
                max_sessions: 16,
                max_operations_per_session: 128,
            },
            uid: 501,
            gid: 20,
            volume_name: "Registry contract".into(),
            remote: None,
        })
        .await
        .unwrap();
    (temporary, host, mount)
}

fn request(mount: &str, step: u64) -> wire::BeginCallbackRequest {
    wire::BeginCallbackRequest {
        session: wire::MountSession {
            mount_id: mount.into(),
            session_id: id(),
        },
        reply_id: id(),
        ticket: wire::CallbackTicket {
            session_id: id(),
            operation_id: id(),
            step,
            direction: wire::CallbackDirection::Forward,
        },
        actual: wire::ActualCallback::Remove {
            file_id: 11,
            native_incarnation: 11,
            parent: 2,
            name: "actual".into(),
        },
    }
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_publisher_pool_timeout_is_owner_once() {
    use futures::FutureExt;
    use serde_json::{Value, json};
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging, MAX_RECORD_BYTES};
    use weft_storage::{
        DatabaseCategory, DatabaseError,
        items::ItemError,
        sea_orm::{ConnAcquireErr, DbErr},
    };

    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let logging = Logging::open(directory.path(), "off,weft::db_failure=warn").unwrap();
        // Keep the thread-local dispatcher across awaits so the current-thread
        // runtime's owned publisher and Owner tasks use the same capture.
        let guard = tracing::dispatcher::set_default(&logging.dispatch());
        let (_temporary, host, mount) = host().await;
        let inner = &mount.inner;
        let pool = inner
            .owner
            .storage(|store| {
                Box::pin(async move {
                    Ok(store
                        .read_connection()
                        .get_sqlite_connection_pool()
                        .clone())
                })
            })
            .await
            .unwrap();
        let max_connections = pool.options().get_max_connections() as usize;
        assert!(max_connections >= 1);
        assert_eq!(pool.options().get_acquire_timeout(), Duration::from_secs(5));
        let progress = inner.publisher.reconcile().unwrap().wait().await.unwrap();
        assert!(
            !progress.mounted,
            "the real fixture has no attached filesystem"
        );
        // The test closes the publisher directly. Stop the scheduler first so
        // a later reconcile cannot add a separate Publisher::Closed failure.
        inner.scheduler_stop.cancel();
        inner.background.close();
        inner.background.wait().await;
        assert_eq!(logging.close().await.unwrap(), Counts::default());
        let output = directory.path().join(ACTIVE_FILE);
        assert!(
            std::fs::read(&output).unwrap().is_empty(),
            "successful setup and reconcile emit no database failure"
        );
        drop(guard);
        drop(logging);

        let logging = Logging::open(directory.path(), "off,weft::db_failure=warn").unwrap();
        let _guard = tracing::dispatcher::set_default(&logging.dispatch());
        // Acquire outside Owner.storage: the actor must reach Catalog work,
        // where the unchanged five-second pool acquire timeout actually fails.
        let mut checkout = Vec::with_capacity(max_connections);
        for _ in 0..max_connections {
            checkout.push(pool.acquire().await.unwrap());
        }
        let error = inner
            .publisher
            .reconcile()
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        let publisher::Error::Catalog(catalog::CatalogError::Database(cause)) = &error else {
            panic!("reconcile must retain the typed Catalog database error");
        };
        assert!(matches!(
            cause.as_ref(),
            DbErr::ConnectionAcquire(ConnAcquireErr::Timeout)
        ));
        let diagnostic = DatabaseError::from(cause.as_ref().clone());
        assert_eq!(diagnostic.category(), DatabaseCategory::PoolTimeout);
        assert!(diagnostic.code().is_none());
        let cause = cause.clone();
        let propagated = Error::from(error);
        assert!(matches!(
            snapshot::error(propagated.clone()),
            wire::MountError::Failure {
                code: wire::FailureCode::Io,
                ..
            }
        ));
        for (entry, op, scope) in [
            ("native", "get", "native_work"),
            ("native_callback", "callback_delivery", "delivery_work"),
            ("maintenance", "refresh_derived", "maintenance_work"),
        ] {
            super::super::database_failure(entry, op, scope, Duration::ZERO, &propagated);
        }
        drop(checkout);
        // Releasing the connection does not erase the worker's sticky fatal.
        // Repeated publisher/host close must propagate the same cause, not log it again.
        for _ in 0..2 {
            assert!(matches!(
                inner.publisher.close().await,
                Err(publisher::Error::Catalog(catalog::CatalogError::Database(retained)))
                    if Arc::ptr_eq(&cause, &retained)
            ));
            let closed = host.close().await.unwrap_err();
            // The Item file worker also uses this one-connection pool. If it
            // failed during the checkout, the host must preserve both causes.
            let item_failure = inner.owner.item_file_worker_failure().now_or_never();
            let primary = match (&closed, item_failure) {
                (Error::Cleanup { cause, cleanup }, Some(item)) => {
                    let Error::Core(core) = cleanup.as_ref() else {
                        panic!("unexpected cleanup error: {cleanup:?}");
                    };
                    let source = core.source_arc().expect("Item error source");
                    assert!(Arc::ptr_eq(&source, &item.source_arc().unwrap()));
                    assert_eq!(core.code, weft_core::ErrorCode::Unavailable);
                    assert!(matches!(source.downcast_ref::<ItemError>(),
                        Some(ItemError::Database(db)) if db.category() == DatabaseCategory::PoolTimeout));
                    cause.as_ref()
                }
                (Error::Publisher(_), None) => &closed,
                other => panic!("host close and Item worker disagree: {other:?}"),
            };
            assert!(
                matches!(
                    primary,
                    Error::Publisher(publisher::Error::Catalog(
                        catalog::CatalogError::Database(retained)
                    )) if Arc::ptr_eq(&cause, retained)
                ),
                "host close returned {closed:?}"
            );
        }
        assert_eq!(logging.close().await.unwrap(), Counts::default());
        let bytes = std::fs::read(&output).unwrap();
        assert!(bytes.ends_with(b"\n"), "complete final JSON line");
        let lines: Vec<_> = bytes.split_inclusive(|byte| *byte == b'\n').collect();
        assert_eq!(lines.len(), 1, "only the Owner Catalog execution emits");
        assert!(lines[0].len() <= MAX_RECORD_BYTES);
        let mut record: Value = serde_json::from_slice(lines[0]).unwrap();
        check_diagnostic_frame(&mut record, 1);
        let timestamp_ms = record["timestamp_ms"].as_u64().unwrap();
        let elapsed_us = record["fields"]["elapsed_us"].as_u64().unwrap();
        // Exact schema excludes sqlite_code and private cause, SQL, path/name,
        // identity, request and queue-attribution fields.
        assert_eq!(
            record,
            json!({
                "timestamp_ms": timestamp_ms,
                "level": "WARN",
                "target": "weft::db_failure",
                "fields": {
                    "entry": "publisher",
                    "op": "catalog",
                    "pool": "owner",
                    "scope": "catalog_work",
                    "elapsed_us": elapsed_us,
                    "db_category": "pool_timeout",
                },
            })
        );
    })
    .await
    .expect("publisher database failure contract deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_failure_is_replayable_until_independent_native_completion() {
    let (_temporary, host, mount) = host().await;
    let inner = &mount.inner;
    let registry = &inner.callbacks;
    let begin = request(&inner.options.catalog.mount_id, 1);
    let (slot, receive) = registry.register(begin.clone(), &inner.publisher).unwrap();
    let complete = wire::CompleteCallbackRequest {
        begin: begin.clone(),
        outcome: wire::NativeReplyOutcome::Replied,
    };
    assert!(
        inner.signal_callback(complete.clone()).is_err(),
        "no completion before delivery"
    );
    let observer = slot.delivery.subscribe();
    drop(observer);
    let error = inner
        .catalog
        .attributes(
            &inner.options.catalog.mount_id,
            catalog::OccurrenceId(u64::MAX / 4),
        )
        .await
        .unwrap_err();
    let dto = wire::CallbackDelivery::Failed {
        error: snapshot::error(error.into()),
    };
    slot.delivery.send_replace(Some(dto.clone()));
    let (again, duplicate_receive) = registry.register(begin.clone(), &inner.publisher).unwrap();
    assert!(Arc::ptr_eq(&slot, &again));
    assert!(
        duplicate_receive.is_none(),
        "replay cannot enter the SQL lane again"
    );
    assert_eq!(*again.delivery.borrow(), Some(dto));
    let mut changed = begin.clone();
    changed.actual = wire::ActualCallback::Remove {
        file_id: 12,
        native_incarnation: 12,
        parent: 2,
        name: "actual".into(),
    };
    assert!(registry.register(changed, &inner.publisher).is_err());

    let CallbackWork {
        receive,
        completion,
    } = receive.unwrap();
    let finished = slot.clone();
    registry.tasks.spawn(async move {
        let result = receive.await.unwrap().map_err(Error::from);
        finished.drained.store(true, Ordering::Release);
        completion.finish(result);
    });
    assert!(
        registry.pending(),
        "dropping Begin's observer is not a reply"
    );
    // The ordinary snapshot lane is deliberately held. Complete only signals
    // the registry and joins its already-owned waiter, including SQL Err replies.
    let ordinary = inner.snapshots.write().await;
    tokio::time::timeout(
        Duration::from_secs(2),
        inner.complete_callback(complete.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    inner.complete_callback(complete.clone()).await.unwrap();
    let mut conflicting = complete;
    conflicting.outcome = wire::NativeReplyOutcome::Failed {
        error: wire::MountError::new(wire::FailureCode::Io, "contradictory completion"),
    };
    assert!(matches!(
        inner.complete_callback(conflicting).await,
        Err(Error::Conflict)
    ));
    assert!(inner.failure.borrow().is_none());
    drop(ordinary);
    assert!(!registry.pending());
    registry.drain().await;
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_failure_and_exact_process_exit_retain_the_reply_slots() {
    let (_temporary, host, mount) = host().await;
    let inner = &mount.inner;
    let begin = request(&inner.options.catalog.mount_id, 1);
    let (slot, receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    slot.delivery
        .send_replace(Some(wire::CallbackDelivery::Failed {
            error: wire::MountError::new(wire::FailureCode::NotFound, "SQL item missing"),
        }));
    let completion = wire::CompleteCallbackRequest {
        begin: begin.clone(),
        outcome: wire::NativeReplyOutcome::Failed {
            error: wire::MountError::new(wire::FailureCode::Io, "native reply failed"),
        },
    };
    let CallbackWork {
        receive,
        completion: publish,
    } = receive.unwrap();
    let finished = slot.clone();
    inner.callbacks.tasks.spawn(async move {
        let result = receive.await.unwrap().map_err(Error::from);
        finished.drained.store(true, Ordering::Release);
        publish.finish(result);
    });
    assert!(inner.complete_callback(completion.clone()).await.is_err());
    assert!(inner.complete_callback(completion).await.is_err());
    assert!(matches!(mount.wait_failure().await, Error::Native(_)));
    assert!(
        inner
            .callbacks
            .register(begin, &inner.publisher)
            .unwrap()
            .1
            .is_none()
    );
    assert!(host.close().await.is_err());
    assert!(host.close().await.is_err());

    // ProcessWatch supplies the evidence in production; this component checks
    // that a different public session can never settle somebody else's sender.
    let registry = Registry::new();
    let request = request(&inner.options.catalog.mount_id, 2);
    let (slot, receive) = registry
        .register(request.clone(), &inner.publisher)
        .unwrap();
    let mut receive = receive.unwrap().receive;
    registry.process_exited(&wire::MountSession {
        session_id: id(),
        ..request.session.clone()
    });
    assert!(matches!(
        receive.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    registry.process_exited(&request.session);
    assert!(matches!(
        receive.await.unwrap(),
        Err(publisher::Error::ReplyLost)
    ));
    assert!(matches!(
        slot.reply.lock().unwrap().outcome,
        Some(wire::NativeReplyOutcome::Failed { .. })
    ));
    assert!(
        !slot.drained.load(Ordering::Acquire),
        "exit does not pretend Task.wait has returned"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_failure_is_retained_before_reply_wakeup() {
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Wake, Waker},
    };

    struct FailureAtWake {
        mount: watch::Receiver<Option<Error>>,
        host: watch::Receiver<Option<Error>>,
        observed: OnceLock<(Option<Error>, Option<Error>)>,
    }

    impl Wake for FailureAtWake {
        fn wake(self: Arc<Self>) {
            self.observed
                .get_or_init(|| (self.mount.borrow().clone(), self.host.borrow().clone()));
        }
    }

    for earlier in [
        None,
        Some(wire::MountError::new(
            wire::FailureCode::Io,
            "earlier owned failure",
        )),
    ] {
        let (_temporary, host, mount) = host().await;
        let inner = &mount.inner;
        let begin = request(&inner.options.catalog.mount_id, 1);
        let (slot, receive) = inner
            .callbacks
            .register(begin.clone(), &inner.publisher)
            .unwrap();
        let error = wire::MountError::new(wire::FailureCode::Io, "native reply failed");
        let complete = wire::CompleteCallbackRequest {
            begin,
            outcome: wire::NativeReplyOutcome::Failed {
                error: error.clone(),
            },
        };
        assert!(matches!(
            inner.complete_callback(complete.clone()).await,
            Err(Error::Conflict)
        ));
        slot.delivery
            .send_replace(Some(wire::CallbackDelivery::Failed {
                error: error.clone(),
            }));
        let mut wrong = complete.clone();
        wrong.begin.ticket.step += 1;
        assert!(matches!(
            inner.complete_callback(wrong).await,
            Err(Error::Conflict)
        ));
        assert!(inner.failure.borrow().is_none());
        assert!(inner.host_failure.borrow().is_none());
        assert!(!inner.admission.lock().unwrap().closing);
        assert!(slot.reply.lock().unwrap().outcome.is_none());

        if let Some(error) = &earlier {
            inner.fail(Error::Native(error.clone()));
        }
        let expected = earlier.as_ref().unwrap_or(&error);
        let at_wake = Arc::new(FailureAtWake {
            mount: inner.failure.subscribe(),
            host: inner.host_failure.subscribe(),
            observed: OnceLock::new(),
        });
        let waker = Waker::from(at_wake.clone());
        let CallbackWork {
            mut receive,
            completion,
        } = receive.unwrap();
        // Install the waker even if initialization exhausted the poll budget.
        assert!(
            Pin::new(&mut tokio::task::unconstrained(&mut receive))
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let mut finishing = Box::pin(inner.complete_callback(complete));
        assert!(futures::poll!(&mut finishing).is_pending());
        // Observe the actual oneshot wake synchronously, before Complete can
        // continue. Scheduler timing cannot hide a send-before-fail regression.
        let (mount_failure, host_failure) = at_wake.observed.get().unwrap();
        for failure in [mount_failure, host_failure] {
            assert!(matches!(failure, Some(Error::Native(first)) if first == expected));
        }
        assert!(!slot.drained.load(Ordering::Acquire));
        let result = receive.await.unwrap().map_err(Error::from);
        assert!(matches!(
            result,
            Err(Error::Publisher(publisher::Error::ReplyLost))
        ));
        slot.drained.store(true, Ordering::Release);
        completion.finish(result);
        assert!(matches!(
            finishing.await,
            Err(Error::Publisher(publisher::Error::ReplyLost))
        ));
        assert!(matches!(mount.wait_failure().await, Error::Native(first) if &first == expected));
        assert!(host.close().await.is_err());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn acquisition_failure_delivers_typed_rejection_but_still_needs_native_complete() {
    let (temporary, host, mount) = host().await;
    let input = temporary.path().join("callback-use.input");
    std::fs::write(&input, b"real callback use probe").unwrap();
    let manifest = host.files().import_file(&input).await.unwrap();
    let inner = &mount.inner;
    let exclusive = std::thread::scope(|scope| {
        scope
            .spawn(|| inner.files.try_release_exact(&manifest))
            .join()
            .unwrap()
    })
    .unwrap();
    let begin = request(&inner.options.catalog.mount_id, 1);
    let (slot, receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    let mut delivered = slot.delivery.subscribe();
    inner.start_callback(slot.clone(), receive.unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        while delivered.borrow_and_update().is_none() {
            delivered.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        slot.done.completed().as_ref(),
        Some(Err(Error::Writeback(weft_writeback::Error::Busy)))
    ));
    assert!(matches!(
        slot.delivery.borrow().as_ref(),
        Some(wire::CallbackDelivery::Failed {
            error: wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        })
    ));
    assert!(inner.failure.borrow().is_none());
    assert!(inner.callbacks.pending());
    let mut drain = Box::pin(inner.callbacks.drain());
    assert!(futures::poll!(&mut drain).is_pending());
    assert!(matches!(
        inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin,
                outcome: wire::NativeReplyOutcome::Replied,
            })
            .await,
        Err(Error::Writeback(weft_writeback::Error::Busy))
    ));
    drain.await;
    assert!(!inner.callbacks.pending());
    drop(exclusive);
    // An unrelated `weft-writeback` page remains usable; acquisition Busy was not poison.
    host.writeback_page(String::new(), 1).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outstanding_replies_keep_the_bounded_slot_even_without_observers() {
    let (_temporary, host, mount) = host().await;
    let registry = Registry::new();
    let mut receivers = Vec::new();
    for step in 1..=MAX_ACTIVE {
        let (_, receive) = registry
            .register(
                request(&mount.inner.options.catalog.mount_id, step as u64),
                &mount.inner.publisher,
            )
            .unwrap();
        receivers.push(receive.unwrap());
    }
    assert!(matches!(
        registry.register(
            request(&mount.inner.options.catalog.mount_id, 100),
            &mount.inner.publisher
        ),
        Err(Error::Capacity)
    ));
    assert_eq!(registry.state.lock().unwrap().slots.len(), MAX_ACTIVE);
    drop(receivers);
    assert!(
        registry.pending(),
        "receiver loss cannot discharge native ownership"
    );
    assert!(matches!(
        registry.register(
            request(&mount.inner.options.catalog.mount_id, 101),
            &mount.inner.publisher
        ),
        Err(Error::Capacity)
    ));
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_error_still_waits_for_the_native_error_block() {
    let (_temporary, host, mount) = host().await;
    let inner = &mount.inner;
    let begin = request(&inner.options.catalog.mount_id, 1);
    let (slot, receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    // This is the real unmounted publisher's typed admission rejection, not a
    // fake mounted callback or manually successful catalog transaction.
    inner.start_callback(slot.clone(), receive.unwrap());
    assert!(slot.done.wait().await.is_err());
    assert!(matches!(
        *slot.delivery.borrow(),
        Some(wire::CallbackDelivery::Failed { .. })
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), inner.callbacks.drain())
            .await
            .is_err(),
        "Task.wait error is not evidence that the native error block returned"
    );
    assert!(
        inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin,
                outcome: wire::NativeReplyOutcome::Replied,
            })
            .await
            .is_err()
    );
    inner.callbacks.drain().await;
    host.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_native_token_survives_old_reclaim_and_closing_ordinary_lane() {
    use wire::MountService;
    let (_temporary, host, mount) = host().await;
    let mount_id = mount.inner.options.catalog.mount_id.clone();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: super::super::extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    assert!(info.root.retain_id.is_none());
    assert_eq!(mount.inner.active.stats().leases, 1, "one session root pin");
    let old = mount.get_root(mount_id.clone()).await.unwrap();
    let new = mount.get_root(mount_id).await.unwrap();
    let old_token = old.retain_id.unwrap();
    let new_token = new.retain_id.unwrap();
    assert_ne!(old_token, new_token);
    assert_eq!(mount.inner.active.stats().leases, 1);
    assert_eq!(mount.inner.items.lock().unwrap().len(), 2);
    let request = wire::ReclaimRequest {
        target: wire::ItemRequest {
            session: info.session.clone(),
            item: old.entry.identity(),
            native_incarnation: old.native_incarnation,
        },
        retain_id: old_token,
    };
    let ordinary = mount.inner.snapshots.write().await;
    let closing = mount.inner.begin_close();
    tokio::time::timeout(Duration::from_secs(2), mount.reclaim(request.clone()))
        .await
        .unwrap()
        .unwrap();
    mount.reclaim(request).await.unwrap();
    assert!(mount.inner.items.lock().unwrap().contains_key(&new_token));
    assert_eq!(mount.inner.active.stats().leases, 1);
    assert_eq!(mount.inner.items.lock().unwrap().len(), 1);
    let mut wrong = wire::ReclaimRequest {
        target: wire::ItemRequest {
            session: info.session.clone(),
            item: new.entry.identity(),
            native_incarnation: new.native_incarnation,
        },
        retain_id: new_token.clone(),
    };
    wrong.target.item.file_id += 1;
    assert!(mount.reclaim(wrong).await.is_err());
    assert!(mount.inner.items.lock().unwrap().contains_key(&new_token));
    drop(ordinary);
    mount.detach(info.session).await.unwrap();
    closing.await.unwrap();
    assert_eq!(mount.inner.active.stats().leases, 0);
    host.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reproject_retirement_delivers_the_actual_tombstone_not_the_receipt_inode() {
    use weft_storage::items::{ItemOrderTarget, ItemRef};
    use wire::MountService;
    let (temporary, host, mount) = host().await;
    let inner = &mount.inner;
    let mount_id = &inner.options.catalog.mount_id;
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: super::super::extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let a = inner
        .catalog
        .create(
            &inner.store,
            &catalog::CreateEntry {
                operation_id: id(),
                mount_id: mount_id.clone(),
                parent: catalog::OccurrenceId::ROOT,
                name: "A".into(),
                kind: catalog::EntryKind::Directory,
                file: None,
                attributes: Default::default(),
            },
        )
        .await
        .unwrap()
        .entry;
    let b = inner
        .catalog
        .create(
            &inner.store,
            &catalog::CreateEntry {
                operation_id: id(),
                mount_id: mount_id.clone(),
                parent: a.occurrence_id,
                name: "B".into(),
                kind: catalog::EntryKind::Directory,
                file: None,
                attributes: Default::default(),
            },
        )
        .await
        .unwrap()
        .entry;
    inner
        .store
        .item_mutate(
            &inner.options.catalog.space,
            &id(),
            None,
            &[ItemMutation::Link {
                relation: weft_storage::items::DIRECTORY_RELATION.into(),
                types: vec![],
                temp_id: "back".into(),
                parent: ItemRef::Id(b.canonical_item_id.clone()),
                child: ItemRef::Id(a.canonical_item_id.clone()),
                name: "back".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    let back = inner
        .catalog
        .lookup(mount_id, b.occurrence_id, "back")
        .await
        .unwrap();
    assert_eq!(back.kind, catalog::EntryKind::CycleLink);
    let disk = temporary.path().join("projection");
    std::fs::create_dir_all(disk.join("A/B")).unwrap();
    std::os::unix::fs::symlink(back.link_target.as_ref().unwrap(), disk.join("A/B/back")).unwrap();
    inner
        .catalog
        .rename(
            &inner.store,
            &catalog::RenameEntry {
                operation_id: id(),
                mount_id: mount_id.clone(),
                source: b.stamp(),
                destination_parent: catalog::OccurrenceId::ROOT,
                name: "B".into(),
                replace: None,
            },
        )
        .await
        .unwrap();
    std::fs::rename(disk.join("A/B"), disk.join("B")).unwrap();
    let desired = inner
        .catalog
        .desired(mount_id, b.occurrence_id, back.entry_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(desired.kind, catalog::EntryKind::Directory);
    let state = inner
        .store
        .item_state(&inner.options.catalog.space)
        .await
        .unwrap();
    let plan = catalog::PublicationIntent {
        mount_id: mount_id.clone(),
        operation_id: id(),
        cursor: catalog::CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change: catalog::PublicationChange::Reproject {
            expected: back.stamp(),
            desired,
            replace: None,
        },
    };
    let stage = inner.catalog.prepare_staged(&plan).await.unwrap();
    let new = &stage.temporary;
    let old = stage.old_temporary.as_ref().unwrap();
    // Actual local namespace operations plus catalog transactions exercise the
    // DTO composition. No FSKit handler, `weft-mount-publisher` Gate or OS attach is synthesized.
    std::fs::create_dir(disk.join("B").join(&new.name)).unwrap();
    inner
        .catalog
        .publication_callback(
            mount_id,
            &plan.operation_id,
            &catalog::PublicationCallback::Create {
                parent: new.parent,
                name: new.name.clone(),
                kind: new.kind,
                link_target: new.link_target.clone(),
            },
        )
        .await
        .unwrap();
    std::fs::rename(disk.join("B/back"), disk.join("B").join(&old.name)).unwrap();
    inner
        .catalog
        .publication_callback(
            mount_id,
            &plan.operation_id,
            &catalog::PublicationCallback::Rename {
                file_id: back.file_id,
                native_incarnation: back.native_incarnation,
                source_parent: back.parent,
                source_name: back.name.clone(),
                destination_parent: old.parent,
                destination_name: old.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
        )
        .await
        .unwrap();
    std::fs::rename(disk.join("B").join(&new.name), disk.join("B/back")).unwrap();
    inner
        .catalog
        .publication_callback(
            mount_id,
            &plan.operation_id,
            &catalog::PublicationCallback::Rename {
                file_id: new.file_id,
                native_incarnation: new.native_incarnation,
                source_parent: new.parent,
                source_name: new.name.clone(),
                destination_parent: back.parent,
                destination_name: back.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
        )
        .await
        .unwrap();
    std::fs::remove_file(disk.join("B").join(&old.name)).unwrap();
    let actual = wire::ActualCallback::Remove {
        file_id: old.file_id.0,
        native_incarnation: old.native_incarnation,
        parent: old.parent.0,
        name: old.name.clone(),
    };
    let sql = inner
        .catalog
        .publication_callback(mount_id, &plan.operation_id, &actual_in(&actual))
        .await
        .unwrap();
    assert_eq!(sql.entry.as_ref().unwrap().file_id, new.file_id);
    let dto = {
        let file_use = inner.acquire_writeback_use().await.unwrap();
        let order = inner.snapshots.write().await;
        inner
            .callback_delivery(&actual, sql, &order, &file_use)
            .await
            .unwrap()
    };
    let wire::CallbackDelivery::Applied {
        entry,
        mutation,
        receipt,
    } = dto
    else {
        panic!("actual SQL succeeded")
    };
    let published = entry.unwrap();
    assert_eq!(published.entry.file_id, new.file_id.0);
    assert!(published.retain_id.is_none());
    assert_eq!(mutation.item.entry.file_id, old.file_id.0);
    assert!(!mutation.item.entry.present);
    assert!(mutation.item.retain_id.is_some());
    assert_eq!(receipt.unwrap().file_id, new.file_id.0);
    mount.detach(info.session).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_callback_keeps_ordinary_gate_free_and_survives_observer_drop() {
    let (_temporary, host, mount) = host().await;
    let inner = &mount.inner;
    // Model an already-owned callback's wait for native completion, without
    // claiming a mounted syscall. The next real Publisher admission must wait
    // outside the ordinary mutation gate.
    let turn = inner.callbacks.turn.lock().await;
    let begin = request(&inner.options.catalog.mount_id, 1);
    let (slot, receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    drop(slot.delivery.subscribe());
    inner.start_callback(slot.clone(), receive.unwrap());
    let done = &slot.done;
    let ordinary = tokio::time::timeout(Duration::from_secs(2), inner.snapshots.write())
        .await
        .unwrap();
    assert!(slot.delivery.borrow().is_none());
    drop(turn);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), done.wait())
            .await
            .is_err()
    );
    assert!(
        slot.delivery.borrow().is_none(),
        "accepted data owns the mutation gate first"
    );
    drop(ordinary);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), done.wait())
            .await
            .unwrap()
            .is_err()
    );
    assert!(matches!(
        *slot.delivery.borrow(),
        Some(wire::CallbackDelivery::Failed { .. })
    ));
    let ordinary = inner.snapshots.write().await;
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            inner.complete_callback(wire::CompleteCallbackRequest {
                begin,
                outcome: wire::NativeReplyOutcome::Replied,
            })
        )
        .await
        .unwrap()
        .is_err()
    );
    drop(ordinary);
    inner.callbacks.drain().await;
    host.close().await.unwrap();
}

#[cfg(target_os = "macos")]
fn hold_native_files(mount: &crate::mount::MountHost, prototype: &catalog::Entry) {
    // Hold distinct physical file tokens without creating thousands of SQL
    // rows. Their only input here is the native grant from a resolved entry.
    for i in 0..5_077 {
        let mut file = prototype.clone();
        file.kind = catalog::EntryKind::File;
        file.occurrence_id = catalog::OccurrenceId(1_000_000 + i);
        file.file_id = catalog::FileId(1_000_000 + i);
        file.native_incarnation = 1_000_000 + i;
        mount.inner.retain_item(file).unwrap();
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resource_pressure_parent_lookup_vs_unretained_directory_metadata() {
    use wire::MountService;
    let (_temporary, host, mount) = host().await;
    let mount_id = mount.inner.options.catalog.mount_id.clone();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: super::super::extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let target = wire::ItemRequest {
        session: info.session.clone(),
        item: info.root.entry.identity(),
        native_incarnation: info.root.native_incarnation,
    };
    let lease = mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: target.clone(),
            lease_id: id(),
        })
        .await
        .unwrap();
    let root = mount
        .inner
        .catalog
        .get(&mount_id, catalog::OccurrenceId::ROOT)
        .await
        .unwrap();
    hold_native_files(&mount, &root);
    assert_eq!(
        mount.inner.active.stats().leases,
        2,
        "root and active directory callback"
    );
    assert_eq!(mount.inner.items.lock().unwrap().len(), 5_077);
    assert!(mount.inner.held_directory_occurrences().is_empty());
    assert!(mount.get(target.clone()).await.unwrap().retain_id.is_none());
    let parent = mount
        .lookup(wire::LookupRequest {
            target: target.clone(),
            name: "..".into(),
        })
        .await
        .unwrap();
    assert_eq!(parent.entry.identity(), info.root.entry.identity());
    let pin = parent.retain_id.unwrap();
    assert_eq!(
        mount.inner.held_directory_occurrences(),
        vec![catalog::OccurrenceId::ROOT]
    );
    mount
        .reclaim(wire::ReclaimRequest {
            target: target.clone(),
            retain_id: pin,
        })
        .await
        .unwrap();
    assert!(mount.inner.held_directory_occurrences().is_empty());
    let page = mount
        .page(wire::PageRequest {
            target: target.clone(),
            lease_id: Some(lease.lease_id.clone()),
            through: String::new(),
            limit: 128,
            include_dots: true,
        })
        .await
        .unwrap();
    assert!(page.entries.iter().all(|row| row.retain_id.is_none()));
    let dots = page.dots.unwrap();
    assert!(dots.current.retain_id.is_none() && dots.parent.retain_id.is_none());
    assert_eq!(dots.current.entry.identity(), info.root.entry.identity());
    assert_eq!(dots.parent.entry.identity(), info.root.entry.identity());
    assert_eq!(mount.inner.active.stats().leases, 2);
    assert_eq!(mount.inner.items.lock().unwrap().len(), 5_077);

    // A mounted walk can visit any number of directories in succession. Only
    // simultaneously outstanding directory callbacks consume this independent lane.
    let mut others = Vec::new();
    for _ in 1..wire::MAX_DIRECTORY_LEASES {
        let acquired = mount
            .begin_directory(wire::BeginDirectoryRequest {
                target: target.clone(),
                lease_id: id(),
            })
            .await
            .unwrap();
        others.push(acquired.lease_id);
    }
    let extra = wire::BeginDirectoryRequest {
        target: target.clone(),
        lease_id: id(),
    };
    assert!(matches!(
        mount.begin_directory(extra.clone()).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Capacity,
            ..
        })
    ));
    let ended = others.pop().unwrap();
    mount
        .end_directory(wire::EndDirectoryRequest {
            session: info.session.clone(),
            lease_id: ended.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        mount
            .page(wire::PageRequest {
                target,
                lease_id: Some(ended),
                through: String::new(),
                limit: 1,
                include_dots: false
            })
            .await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Stale,
            ..
        })
    ));
    others.push(mount.begin_directory(extra).await.unwrap().lease_id);
    for lease_id in others {
        mount
            .end_directory(wire::EndDirectoryRequest {
                session: info.session.clone(),
                lease_id,
            })
            .await
            .unwrap();
    }
    mount
        .end_directory(wire::EndDirectoryRequest {
            session: info.session.clone(),
            lease_id: lease.lease_id,
        })
        .await
        .unwrap();
    mount.detach(info.session).await.unwrap();
    host.close().await.unwrap();
}
