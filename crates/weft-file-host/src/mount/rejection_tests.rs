//! Real SQL plus the private reply/turn/Complete composition. There is no armed
//! `weft-mount-publisher` Gate or mounted syscall here. `weft-mount-publisher` separately tests its Task envelope,
//! sticky attempts, EAGAIN and descriptor namespace proof before recovery.

use super::{host, id, request};
use crate::{
    Error, FileHost,
    mount::{MountHost, extension_process_identity},
};
use std::{sync::Arc, sync::atomic::Ordering, time::Duration};
use tokio::sync::oneshot;
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{self as catalog, CallbackObsoleteReason as Reason, CatalogError};
use weft_mount_publisher as publisher;
use weft_storage::items::{ItemFile, ItemMutation, ItemRef};

use super::super::{CallbackWork, Slot, actual_in};

const WAIT: Duration = Duration::from_secs(2);
const DATA: &[u8] = b"real content invalidates the immutable publication intent";

struct Fixture {
    temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    session: wire::MountSession,
    target: wire::ItemRequest,
    canonical: String,
    plan: catalog::PublicationIntent,
    stage: catalog::StagedPublication,
    begin: wire::BeginCallbackRequest,
}

impl Fixture {
    async fn new() -> Self {
        let (temporary, host, mount) = host().await;
        let session = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount.inner.options.catalog.mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap()
            .session;
        let made = mount
            .create(wire::CreateRequest {
                session: session.clone(),
                operation_id: id(),
                parent: 2,
                name: "pending.bin".into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        let inner = &mount.inner;
        let source = inner
            .catalog
            .get(
                &session.mount_id,
                catalog::OccurrenceId(made.item.entry.occurrence_id),
            )
            .await
            .unwrap();
        let desired = inner
            .catalog
            .desired(
                &session.mount_id,
                source.parent,
                source.entry_id.as_ref().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        let state = inner
            .store
            .item_state(&inner.options.catalog.space)
            .await
            .unwrap();
        let plan = catalog::PublicationIntent {
            mount_id: session.mount_id.clone(),
            operation_id: id(),
            cursor: catalog::CatalogCursor {
                epoch: state.epoch,
                through: state.change_head,
            },
            change: catalog::PublicationChange::Put {
                expected: Some(source.stamp()),
                desired,
                replace: None,
            },
        };
        let stage = inner.catalog.prepare_staged(&plan).await.unwrap();
        assert_eq!(stage.source.as_ref(), Some(&source));
        assert_eq!(
            stage.temporary.native_incarnation,
            source.native_incarnation
        );
        let mut begin = request(&session.mount_id, 1);
        begin.session = session.clone();
        begin.ticket.operation_id = plan.operation_id.clone();
        begin.actual = wire::ActualCallback::Rename {
            file_id: source.file_id.0,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent.0,
            source_name: source.name,
            destination_parent: stage.temporary.parent.0,
            destination_name: stage.temporary.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        Self {
            temporary,
            host,
            mount,
            target: wire::ItemRequest {
                session: session.clone(),
                item: made.item.entry.identity(),
                native_incarnation: made.item.native_incarnation,
            },
            canonical: made.item.entry.canonical_item_id,
            session,
            plan,
            stage,
            begin,
        }
    }

    async fn change_desired(&self) {
        let path = self.temporary.path().join("new-content");
        std::fs::write(&path, DATA).unwrap();
        let manifest = self.mount.inner.files.import_file(&path).unwrap();
        self.mount
            .inner
            .store
            .item_mutate(
                &self.mount.inner.options.catalog.space,
                &id(),
                None,
                &[ItemMutation::SetFile {
                    item: ItemRef::Id(self.canonical.clone()),
                    file: ItemFile {
                        hash: manifest.hash,
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    },
                }],
            )
            .await
            .unwrap();
    }

    async fn materialize_and_seal(&mut self) {
        let inner = &self.mount.inner;
        let result = inner
            .catalog
            .publication_callback(
                &self.session.mount_id,
                &self.plan.operation_id,
                &actual_in(&self.begin.actual),
            )
            .await
            .unwrap();
        self.stage = result.staging;
        assert_eq!(
            self.stage.phase,
            catalog::PublicationStagePhase::Materialized
        );
        let opened = self
            .mount
            .open(wire::OpenRequest {
                target: self.target.clone(),
                handle_id: id(),
                mode: wire::OpenMode::Write,
            })
            .await
            .unwrap();
        let handle = wire::HandleRequest {
            session: self.session.clone(),
            handle_id: opened.handle_id,
        };
        self.mount
            .write(wire::WriteRequest {
                handle: handle.clone(),
                operation_id: id(),
                offset: 0,
                data: DATA.to_vec(),
            })
            .await
            .unwrap();
        MountService::close(self.mount.as_ref(), handle)
            .await
            .unwrap();
        let temp = &self.stage.temporary;
        self.begin.reply_id = id();
        self.begin.ticket.step = 2;
        self.begin.actual = wire::ActualCallback::Rename {
            file_id: temp.file_id.0,
            native_incarnation: temp.native_incarnation,
            source_parent: temp.parent.0,
            source_name: temp.name.clone(),
            destination_parent: 2,
            destination_name: "pending.bin".into(),
            over_file_id: None,
            over_native_incarnation: None,
        };
        assert_eq!(temp.file.as_ref().unwrap().size, 0);
        assert_eq!(
            self.mount
                .get(self.target.clone())
                .await
                .unwrap()
                .attributes
                .size,
            DATA.len() as u64
        );
    }

    fn register(&self, begin: wire::BeginCallbackRequest) -> (Arc<Slot>, CallbackWork) {
        let (slot, receiver) = self
            .mount
            .inner
            .callbacks
            .register(begin, &self.mount.inner.publisher)
            .unwrap();
        (slot, receiver.unwrap())
    }

    fn queue(&self, slot: Arc<Slot>, work: CallbackWork, returned: Option<oneshot::Receiver<()>>) {
        let inner = self.mount.inner.clone();
        let tasks = inner.callbacks.tasks.clone();
        tasks.spawn(async move {
            let file_use = inner.acquire_writeback_use().await.unwrap();
            let _turn = inner.callbacks.turn.lock().await;
            let order = inner.snapshots.clone().write_owned().await;
            let sql = inner
                .catalog
                .publication_callback(
                    &slot.begin.session.mount_id,
                    &slot.begin.ticket.operation_id,
                    &actual_in(&slot.begin.actual),
                )
                .await
                .map_err(publisher::Error::from);
            let replied = inner
                .reply_callback(
                    slot.clone(),
                    work.receive,
                    order,
                    sql.clone(),
                    file_use.clone(),
                )
                .await;
            // The same logical/operational error structure supplied by `weft-mount-publisher`.
            // This fixture owns SQL/reply work, not a fabricated Publisher Task.
            let result = match (sql, replied) {
                (Ok(_), Ok(())) => Ok(()),
                (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
                (Err(cause), Err(cleanup)) => Err(publisher::Error::Cleanup {
                    cause: Arc::new(cause),
                    cleanup: Arc::new(cleanup),
                }),
            };
            if let Some(returned) = returned {
                returned.await.unwrap();
            }
            let result = slot.completion_result(result);
            if let Err(error) = &result {
                inner.retain_if_fatal(error);
            }
            slot.drained.store(true, Ordering::Release);
            work.completion.finish(result);
        });
    }

    async fn unchanged(&self) {
        assert_eq!(
            self.mount
                .inner
                .catalog
                .staging(&self.session.mount_id, &self.plan.operation_id)
                .await
                .unwrap()
                .unwrap(),
            self.stage
        );
        assert!(self.stage.publication.receipt.is_none());
    }

    async fn finish(self) {
        self.mount.detach(self.session).await.unwrap();
        self.host.close().await.unwrap();
    }
}

async fn delivery(slot: &Slot) -> wire::CallbackDelivery {
    let mut ready = slot.delivery.subscribe();
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(dto) = ready.borrow_and_update().clone() {
                return dto;
            }
            ready.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

fn negative(dto: wire::CallbackDelivery) -> wire::MountError {
    let wire::CallbackDelivery::Failed { error } = dto else {
        panic!("expected a real SQL rejection")
    };
    assert!(matches!(
        &error,
        wire::MountError::Failure {
            code: wire::FailureCode::Conflict,
            ..
        }
    ));
    error
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn obsolete_negative_reply_keeps_turn_and_owned_drain_after_observer_drop() {
    let f = Fixture::new().await;
    f.change_desired().await;
    let inner = &f.mount.inner;
    let (one, receiver) = f.register(f.begin.clone());
    let (returned, returning) = oneshot::channel();
    let observer = one.delivery.subscribe();
    f.queue(one.clone(), receiver, Some(returning));
    let first = delivery(&one).await;
    negative(first.clone());
    drop(observer);
    assert_eq!(one.obsolete.get(), Some(&Reason::DesiredFileChanged));
    let (same, duplicate) = inner
        .callbacks
        .register(f.begin.clone(), &inner.publisher)
        .unwrap();
    assert!(Arc::ptr_eq(&one, &same));
    assert!(duplicate.is_none());
    assert_eq!(same.delivery.borrow().clone(), Some(first));
    let mut wrong = f.begin.clone();
    wrong.ticket.step += 1;
    assert!(
        inner
            .callbacks
            .register(wrong.clone(), &inner.publisher)
            .is_err()
    );
    assert!(
        inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin: wrong,
                outcome: wire::NativeReplyOutcome::Replied,
            })
            .await
            .is_err()
    );
    assert!(one.reply.lock().unwrap().outcome.is_none());

    let mut second = f.begin.clone();
    second.reply_id = id();
    let (two, receiver) = f.register(second.clone());
    f.queue(two.clone(), receiver, None);
    // A waiting second attempt owns no snapshot gate. Ordinary query and exact
    // token release can run while the first negative native reply is pending.
    let root = tokio::time::timeout(WAIT, f.mount.get_root(f.session.mount_id.clone()))
        .await
        .unwrap()
        .unwrap();
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: wire::ItemRequest {
                session: f.session.clone(),
                item: root.entry.identity(),
                native_incarnation: root.native_incarnation,
            },
            retain_id: root.retain_id.unwrap(),
        })
        .await
        .unwrap();
    assert!(two.delivery.borrow().is_none());
    let complete = wire::CompleteCallbackRequest {
        begin: f.begin.clone(),
        outcome: wire::NativeReplyOutcome::Replied,
    };
    let mut observer = Box::pin(inner.complete_callback(complete.clone()));
    assert!(futures::poll!(&mut observer).is_pending());
    assert!(one.done.completed().is_none());
    assert!(!one.drained.load(Ordering::Acquire));
    drop(observer);
    assert!(two.delivery.borrow().is_none());
    returned.send(()).unwrap();
    negative(delivery(&two).await);
    assert!(one.drained.load(Ordering::Acquire));
    assert!(!two.drained.load(Ordering::Acquire));
    assert_eq!(two.obsolete.get(), Some(&Reason::DesiredFileChanged));
    let gate = inner.snapshots.write().await;
    tokio::time::timeout(WAIT, inner.complete_callback(complete.clone()))
        .await
        .unwrap()
        .unwrap();
    inner.complete_callback(complete).await.unwrap();
    tokio::time::timeout(
        WAIT,
        inner.complete_callback(wire::CompleteCallbackRequest {
            begin: second,
            outcome: wire::NativeReplyOutcome::Replied,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    drop(gate);
    inner.callbacks.drain().await;
    assert!(!inner.callbacks.pending());
    assert!(inner.failure.borrow().is_none());
    f.unchanged().await;
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_incarnation_seal_rejection_acknowledges_only_completed_negative_reply() {
    let mut f = Fixture::new().await;
    f.materialize_and_seal().await;
    let (slot, receiver) = f.register(f.begin.clone());
    f.queue(slot.clone(), receiver, None);
    negative(delivery(&slot).await);
    assert_eq!(
        slot.obsolete.get(),
        Some(&Reason::SameIncarnationContentChanged)
    );
    tokio::time::timeout(
        WAIT,
        f.mount
            .inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin: f.begin.clone(),
                outcome: wire::NativeReplyOutcome::Replied,
            }),
    )
    .await
    .unwrap()
    .unwrap();
    f.unchanged().await;
    assert!(f.mount.inner.failure.borrow().is_none());
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negative_reply_reclaim_failure_preserves_typed_cleanup_and_first_close_error() {
    let f = Fixture::new().await;
    f.change_desired().await;
    let (slot, receiver) = f.register(f.begin.clone());
    f.queue(slot.clone(), receiver, None);
    negative(delivery(&slot).await);
    let root = f.mount.get_root(f.session.mount_id.clone()).await.unwrap();
    let mut target = wire::ItemRequest {
        session: f.session.clone(),
        item: root.entry.identity(),
        native_incarnation: root.native_incarnation,
    };
    target.item.file_id += 1;
    let error = f
        .mount
        .reclaim(wire::ReclaimRequest {
            target,
            retain_id: root.retain_id.unwrap(),
        })
        .await
        .unwrap_err();
    let complete = wire::CompleteCallbackRequest {
        begin: f.begin.clone(),
        outcome: wire::NativeReplyOutcome::Failed {
            error: error.clone(),
        },
    };
    for _ in 0..2 {
        let result = tokio::time::timeout(WAIT, f.mount.inner.complete_callback(complete.clone()))
            .await
            .unwrap()
            .unwrap_err();
        let Error::Publisher(publisher::Error::Cleanup { cause, cleanup }) = result else {
            panic!("logical rejection and real cleanup failure must both survive")
        };
        assert!(matches!(
            *cause,
            publisher::Error::Catalog(CatalogError::ObsoleteRejected {
                reason: Reason::DesiredFileChanged
            })
        ));
        assert!(matches!(*cleanup, publisher::Error::ReplyLost));
    }
    assert!(matches!(f.mount.wait_failure().await, Error::Native(first) if first == error));
    f.unchanged().await;
    assert!(f.mount.detach(f.session).await.is_err());
    let first_close = f.host.close().await.unwrap_err();
    let repeated = f.host.close().await.unwrap_err();
    assert_eq!(format!("{first_close:?}"), format!("{repeated:?}"));
    assert!(format!("{first_close:?}").contains("Native("));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_sql_conflict_remains_fatal_after_a_delivered_negative_reply() {
    let f = Fixture::new().await;
    f.change_desired().await;
    let mut begin = f.begin.clone();
    let wire::ActualCallback::Rename { source_name, .. } = &mut begin.actual else {
        unreachable!()
    };
    source_name.push_str("-wrong-operand");
    let (slot, receiver) = f.register(begin.clone());
    f.queue(slot.clone(), receiver, None);
    negative(delivery(&slot).await);
    assert!(slot.obsolete.get().is_none());
    let result = tokio::time::timeout(
        WAIT,
        f.mount
            .inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin,
                outcome: wire::NativeReplyOutcome::Replied,
            }),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(Error::Publisher(publisher::Error::Catalog(
            CatalogError::Conflict
        )))
    ));
    assert!(
        slot.completion_result(Err(publisher::Error::Catalog(
            CatalogError::ObsoleteRejected {
                reason: Reason::DesiredFileChanged,
            },
        )))
        .is_err(),
        "a Task error cannot invent the slot's original SQL rollback proof"
    );
    assert!(matches!(
        f.mount.wait_failure().await,
        Error::Publisher(publisher::Error::Catalog(CatalogError::Conflict))
    ));
    f.unchanged().await;
    assert!(f.mount.detach(f.session).await.is_err());
    assert!(f.host.close().await.is_err());
    assert!(f.host.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn equal_negative_reply_error_is_still_a_failed_completion() {
    let f = Fixture::new().await;
    f.change_desired().await;
    let (slot, receiver) = f.register(f.begin.clone());
    f.queue(slot.clone(), receiver, None);
    let error = negative(delivery(&slot).await);
    let complete = wire::CompleteCallbackRequest {
        begin: f.begin.clone(),
        outcome: wire::NativeReplyOutcome::Failed {
            error: error.clone(),
        },
    };
    for _ in 0..2 {
        let result = tokio::time::timeout(WAIT, f.mount.inner.complete_callback(complete.clone()))
            .await
            .unwrap()
            .unwrap_err();
        let Error::Publisher(publisher::Error::Cleanup { cause, cleanup }) = result else {
            panic!("equal wire errors cannot erase failed native completion")
        };
        assert!(matches!(
            *cause,
            publisher::Error::Catalog(CatalogError::ObsoleteRejected {
                reason: Reason::DesiredFileChanged
            })
        ));
        assert!(matches!(*cleanup, publisher::Error::ReplyLost));
    }
    assert!(matches!(f.mount.wait_failure().await, Error::Native(first) if first == error));
    assert!(f.mount.detach(f.session).await.is_err());
    assert!(f.host.close().await.is_err());
    assert!(f.host.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn obsolete_completion_never_unwraps_errors_or_clears_an_existing_failure() {
    let f = Fixture::new().await;
    f.change_desired().await;
    let (slot, receiver) = f.register(f.begin.clone());
    f.queue(slot.clone(), receiver, None);
    negative(delivery(&slot).await);
    let first_error = wire::MountError::new(wire::FailureCode::Io, "earlier owned failure");
    f.mount.inner.fail(Error::Native(first_error.clone()));
    tokio::time::timeout(
        WAIT,
        f.mount
            .inner
            .complete_callback(wire::CompleteCallbackRequest {
                begin: f.begin.clone(),
                outcome: wire::NativeReplyOutcome::Replied,
            }),
    )
    .await
    .unwrap()
    .unwrap();
    f.mount.inner.callbacks.drain().await;
    assert!(slot.drained.load(Ordering::Acquire));

    // The original real SQL proof is specific to one reason in one slot. These
    // typed carriers test classification only, not injected database behavior.
    let logical = || CatalogError::ObsoleteRejected {
        reason: Reason::DesiredFileChanged,
    };
    let wrapped = CatalogError::Rollback {
        primary: Box::new(logical()),
        rollback: Arc::new(weft_storage::sea_orm::DbErr::Custom(
            "rollback failed".into(),
        )),
    };
    for error in [
        publisher::Error::Catalog(CatalogError::ObsoleteRejected {
            reason: Reason::SameIncarnationContentChanged,
        }),
        publisher::Error::Catalog(wrapped),
        publisher::Error::Cleanup {
            cause: Arc::new(logical().into()),
            cleanup: Arc::new(publisher::Error::ReplyLost),
        },
        publisher::Error::ReplyLost,
        publisher::Error::CallbackMismatch,
    ] {
        let expected = format!("{error:?}");
        let Error::Publisher(retained) = slot.completion_result(Err(error)).unwrap_err() else {
            panic!("publisher cause was replaced")
        };
        assert_eq!(format!("{retained:?}"), expected);
    }
    assert!(matches!(f.mount.wait_failure().await, Error::Native(error) if error == first_error));
    assert!(f.mount.inner.admission.lock().unwrap().closing);
    assert!(f.mount.detach(f.session).await.is_err());
    let first = f.host.close().await.unwrap_err();
    let again = f.host.close().await.unwrap_err();
    assert_eq!(format!("{first:?}"), format!("{again:?}"));
}
