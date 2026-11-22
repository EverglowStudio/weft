//! Test the SQL delivery and reply-completion boundary with real SQLite/Owner.
//! A controlled gate models admission only; this is not a fake mounted volume
//! and supplies no evidence that FSKit executed or displayed an operation.
use super::*;
use crate::contracts::{Fixture, folder, link, plans, temp};
use std::os::unix::fs::MetadataExt;
use tokio::sync::oneshot;
use weft_mount_catalog::{FileId, PublicationChange};
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Table},
};

const WAIT: std::time::Duration = std::time::Duration::from_secs(15);

#[tokio::test]
async fn guarded_move_unmounted_round_survives_observer_drop_close_and_reopen() {
    use weft_storage::items::{ItemMutation, ItemOrderTarget, ItemRef};

    tokio::time::timeout(WAIT, async {
        let mut fixture = Fixture::new(vec![
            folder("root"),
            folder("a"),
            folder("b"),
            link("a", temp("root"), temp("a")),
            link("b", temp("a"), temp("b")),
            link("back", temp("b"), temp("a")),
        ])
        .await;
        let a = fixture.lookup(OccurrenceId::ROOT, "a".into()).await;
        let b = fixture.lookup(a.occurrence_id, "b".into()).await;
        let back = fixture.lookup(b.occurrence_id, "back".into()).await;
        fixture
            .mutate(vec![ItemMutation::MoveEdge {
                edge_id: fixture.edges["b"].clone(),
                parent: ItemRef::Id(fixture.config.root_item_id.clone()),
                order: ItemOrderTarget::End,
            }])
            .await;
        fixture
            .guarded_move_target(OccurrenceId::ROOT, fixture.edges["b"].clone(), "b".into())
            .await;
        let repository = fixture.repository().await;
        let cursor = repository.cursor().await.unwrap();
        let graph = repository.state().await.unwrap();
        let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
            .await
            .unwrap();

        // Block the real Owner lane before an accepted, unmounted round reads
        // SQL. Dropping its observer cannot let close skip that queued work.
        let (entered, entry) = oneshot::channel();
        let (released, release) = oneshot::channel();
        let owner = fixture.owner.clone();
        let blocked = tokio::spawn(async move {
            owner
                .storage(move |_| {
                    async move {
                        entered.send(()).unwrap();
                        release.await.unwrap();
                        Ok(())
                    }
                    .boxed()
                })
                .await
                .unwrap();
        });
        entry.await.unwrap();
        // Run the production round in its existing submit lane and observe
        // completion independently of the Task that this contract drops.
        let (started, start) = oneshot::channel();
        let (finished, finish) = oneshot::channel();
        let task = publisher
            .submit(move |state, repository, gate| {
                async move {
                    started.send(()).unwrap();
                    let progress = round(state, repository, gate).await?;
                    finished.send(progress.clone()).unwrap();
                    Ok(progress)
                }
                .boxed()
            })
            .unwrap();
        start.await.unwrap();
        let mut observer = Box::pin(task.wait());
        assert!(futures::poll!(&mut observer).is_pending());
        drop(observer);
        publisher.begin_close();
        let mut close = Box::pin(publisher.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(close);
        released.send(()).unwrap();
        blocked.await.unwrap();
        let drained = finish.await.unwrap();
        assert!(!drained.mounted);
        assert!(drained.more);
        assert_eq!(drained.published, 0);
        assert_eq!(drained.cursor, cursor);
        assert_eq!(drained.target.through, graph.change_head);
        for _ in 0..2 {
            publisher.close().await.unwrap();
        }
        assert_eq!(repository.cursor().await.unwrap(), cursor);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        assert_eq!(repository.entry(b.occurrence_id).await.unwrap(), b);
        assert_eq!(repository.entry(back.occurrence_id).await.unwrap(), back);
        drop(publisher);
        drop(repository);

        // The pre-reservation guard is reconstructed from persisted facts.
        // No mount, callback, receipt or physical publication is simulated.
        fixture.reopen().await;
        fixture
            .guarded_move_target(OccurrenceId::ROOT, fixture.edges["b"].clone(), "b".into())
            .await;
        let repository = fixture.repository().await;
        let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
            .await
            .unwrap();
        let progress = publisher.reconcile().unwrap().wait().await.unwrap();
        assert!(!progress.mounted);
        assert!(progress.more);
        assert_eq!(progress.published, 0);
        assert_eq!(progress.cursor, cursor);
        assert_eq!(progress.target.through, graph.change_head);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        assert_eq!(repository.entry(b.occurrence_id).await.unwrap(), b);
        assert_eq!(repository.entry(back.occurrence_id).await.unwrap(), back);
        let next = plans(&repository).await;
        assert!(next.iter().any(|intent| matches!(&intent.change,
            PublicationChange::Put { expected: Some(expected), desired, .. }
            if expected.occurrence_id == b.occurrence_id && desired.parent == OccurrenceId::ROOT)));
        assert!(!next.iter().any(|intent| matches!(&intent.change,
            PublicationChange::Put { expected: None, desired, .. }
            if desired.entry_id == fixture.edges["b"])));
        assert!(!next.iter().any(|intent| matches!(&intent.change,
            PublicationChange::Remove { expected }
            if expected.occurrence_id == b.occurrence_id || expected.occurrence_id == back.occurrence_id)));
        let after = repository.state().await.unwrap();
        assert_eq!(after.head, graph.head);
        assert_eq!(after.change_head, graph.change_head);
        assert_eq!(after.applied_version, graph.applied_version);
        publisher.close().await.unwrap();
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn reverse_classification_preserves_both_exact_native_incarnations() {
    let ticket = CallbackTicket {
        session_id: Uuid::now_v7().to_string(),
        operation_id: Uuid::now_v7().to_string(),
        step: 1,
        direction: Direction::Revert,
    };
    let actual = PublicationCallback::Rename {
        file_id: FileId(50),
        native_incarnation: 8,
        source_parent: OccurrenceId::ROOT,
        source_name: "temporary".into(),
        destination_parent: OccurrenceId::ROOT,
        destination_name: "final".into(),
        over_file_id: Some(FileId(50)),
        over_native_incarnation: Some(5),
    };
    assert!(matches!(
        classify(&ticket, actual).unwrap(),
        PublicationCallback::RevertRename {
            file_id: FileId(50),
            native_incarnation: 8,
            over_file_id: Some(FileId(50)),
            over_native_incarnation: Some(5),
            ..
        }
    ));
    assert!(matches!(
        classify(
            &ticket,
            PublicationCallback::Remove {
                file_id: FileId(50),
                native_incarnation: 8,
                parent: OccurrenceId::ROOT,
                name: "temporary".into(),
            }
        )
        .unwrap(),
        PublicationCallback::RevertRemove {
            file_id: FileId(50),
            native_incarnation: 8,
            ..
        }
    ));
}

async fn setup() -> (
    Fixture,
    Publisher,
    StagedPublication,
    PublicationCallback,
    CallbackTicket,
) {
    let fixture = Fixture::new(vec![
        folder("root"),
        folder("child"),
        link("child", temp("root"), temp("child")),
    ])
    .await;
    let repository = fixture.repository().await;
    let intent = plans(&repository).await.remove(0);
    assert!(matches!(
        intent.change,
        PublicationChange::Put { expected: None, .. }
    ));
    let stage = repository.prepare(intent).await.unwrap();
    let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
        .await
        .unwrap();
    publisher
        .0
        .gate
        .session(Some(Uuid::now_v7().to_string()))
        .unwrap();
    let actual = PublicationCallback::Create {
        parent: stage.temporary.parent,
        name: stage.temporary.name.clone(),
        kind: stage.temporary.kind,
        link_target: stage.temporary.link_target.clone(),
    };
    let ticket = publisher
        .0
        .gate
        .arm(&stage.publication.intent.operation_id, actual.clone())
        .unwrap();
    (fixture, publisher, stage, actual, ticket)
}

#[tokio::test]
async fn sql_delivery_precedes_reply_drain_and_dropped_observers_do_not_skip_either() {
    tokio::time::timeout(WAIT, async {
        let (fixture, publisher, stage, actual, ticket) = setup().await;
        let repository = fixture.repository().await;
        let before = repository.state().await.unwrap();
        let (delivered, delivery) = oneshot::channel();
        let (completed, completion) = oneshot::channel();
        let task = publisher
            .callback(ticket.clone(), actual.clone(), move |result| async move {
                delivered.send(result).unwrap();
                completion.await.map_err(|_| Error::ReplyLost)?;
                Ok(())
            })
            .unwrap();
        let result = delivery.await.unwrap().unwrap();
        assert_eq!(result.staging.phase, PublicationStagePhase::Materialized);
        assert!(result.receipt.is_none());
        assert_eq!(
            result.entry.as_ref().unwrap().file_id,
            stage.temporary.file_id
        );
        let mut final_result = Box::pin(task.wait());
        assert!(futures::poll!(&mut final_result).is_pending());
        drop(final_result);
        assert!(matches!(
            publisher.0.gate.arm(&ticket.operation_id, actual.clone()),
            Err(Error::ReconciliationRequired)
        ));
        // Model the issued-call join boundary separately from callback SQL.
        // Its owned gate drain stays pending until the host completion arrives.
        publisher.0.gate.seal(&ticket).unwrap();
        let gate = publisher.0.gate.clone();
        let active_ticket = ticket.clone();
        drop(
            publisher
                .0
                .worker
                .submit(move || async move { gate.drain(&active_ticket).await }.boxed())
                .unwrap(),
        );
        publisher.begin_close();
        let mut close = Box::pin(publisher.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(close);
        assert!(matches!(
            publisher.0.gate.quiescent(),
            Err(Error::ReconciliationRequired)
        ));
        // Complete does not enter either queue, so waiting on it is not circular.
        completed.send(()).unwrap();
        publisher.close().await.unwrap();
        assert!(matches!(
            publisher.callback(ticket, actual, |_| async { Ok(()) }),
            Err(Error::CallbackMismatch)
        ));
        let saved = repository
            .staging(stage.publication.intent.operation_id)
            .await
            .unwrap();
        assert_eq!(saved, result.staging);
        let after = repository.state().await.unwrap();
        assert_eq!(after.head, before.head);
        assert_eq!(after.change_head, before.change_head);
        assert_eq!(after.applied_version, before.applied_version);
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sql_failure_is_delivered_and_reply_failure_survives_close_without_business_retry() {
    tokio::time::timeout(WAIT, async {
        let (fixture, publisher, stage, _, ticket) = setup().await;
        // Drain the initial unissued test ticket, then arm exact bad operands.
        // Gate accepts only that payload; the real catalog rejects its wrong ID.
        publisher.0.gate.seal(&ticket).unwrap();
        assert!(matches!(
            publisher.0.gate.drain(&ticket).await,
            Err(Error::ReplyLost)
        ));
        let actual = PublicationCallback::Create {
            parent: OccurrenceId(999),
            name: stage.temporary.name.clone(),
            kind: stage.temporary.kind,
            link_target: stage.temporary.link_target.clone(),
        };
        let ticket = publisher
            .0
            .gate
            .arm(&stage.publication.intent.operation_id, actual.clone())
            .unwrap();
        let (delivered, delivery) = oneshot::channel();
        let (completed, completion) = oneshot::channel();
        drop(
            publisher
                .callback(ticket.clone(), actual, move |result| async move {
                    delivered.send(result).unwrap();
                    completion.await.map_err(|_| Error::ReplyLost)?;
                    Err(Error::ReplyLost)
                })
                .unwrap(),
        );
        assert!(matches!(delivery.await.unwrap(), Err(Error::Catalog(_))));
        publisher.0.gate.seal(&ticket).unwrap();
        let gate = publisher.0.gate.clone();
        drop(
            publisher
                .0
                .worker
                .submit(move || async move { gate.drain(&ticket).await }.boxed())
                .unwrap(),
        );
        publisher.begin_close();
        completed.send(()).unwrap();
        for _ in 0..2 {
            assert!(matches!(
                publisher.close().await,
                Err(Error::Cleanup { .. })
            ));
        }
        let repository = fixture.repository().await;
        assert_eq!(
            repository
                .staging(stage.publication.intent.operation_id)
                .await
                .unwrap()
                .phase,
            PublicationStagePhase::Reserved
        );
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

// Ordinary disk directories exercise negative Inspect/no-callback paths only.
// They cannot establish an FSKit session or a successful publication receipt.
fn ordinary_disk_state(path: &std::path::Path) -> State {
    State {
        binding: Some(Binding {
            native: Native::open(path, FileId(std::fs::metadata(path).unwrap().ino())).unwrap(),
        }),
        ..State::default()
    }
}

async fn generation_request(
    repository: &Repository,
    name: &'static str,
) -> weft_mount_catalog::GenerationSwitch {
    let next = repository
        .catalog(move |catalog, mount| {
            async move {
                catalog
                    .prepare_generation(&weft_mount_catalog::FrozenGeneration {
                        mount_id: mount,
                        boundary_id: Uuid::now_v7().to_string(),
                        generation_id: Uuid::now_v7().to_string(),
                        parent: OccurrenceId::ROOT,
                        name: name.into(),
                        nodes: Vec::new(),
                    })
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
    weft_mount_catalog::GenerationSwitch {
        operation_id: Uuid::now_v7().to_string(),
        next,
        expected: None,
    }
}

#[tokio::test]
async fn generation_prepare_conflict_is_logical_and_does_not_poison_close() {
    let fixture = Fixture::new(vec![
        folder("root"),
        folder("occupied"),
        link("occupied", temp("root"), temp("occupied")),
    ])
    .await;
    let repository = fixture.repository().await;
    let request = generation_request(&repository, "occupied").await;
    let disk = tempfile::tempdir().unwrap();
    let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
        .await
        .unwrap();
    *publisher.0.state.lock().unwrap() = Some(ordinary_disk_state(disk.path()));
    // Real SQL and an ordinary native root exercise only rejection before any
    // syscall. No callback or successful mount is simulated.
    assert!(matches!(
        publisher
            .publish_generation(request.clone())
            .unwrap()
            .wait()
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    drop(publisher.publish_generation(request).unwrap());
    publisher.close().await.unwrap();
    publisher.close().await.unwrap();
    assert!(repository.pending(String::new()).await.unwrap().is_empty());
    assert!(std::fs::read_dir(disk.path()).unwrap().next().is_none());
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn real_generation_mkdir_without_a_callback_cannot_install_or_settle() {
    let fixture = Fixture::new(vec![folder("root")]).await;
    let repository = fixture.repository().await;
    let request = generation_request(&repository, "current").await;
    let operation = request.operation_id.clone();
    let disk = tempfile::tempdir().unwrap();
    let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
        .await
        .unwrap();
    *publisher.0.state.lock().unwrap() = Some(ordinary_disk_state(disk.path()));
    publisher
        .0
        .gate
        .session(Some(Uuid::now_v7().to_string()))
        .unwrap();

    // The ordinary filesystem executes the mkdir, but supplies no callback.
    assert!(matches!(
        publisher.publish_generation(request).unwrap().wait().await,
        Err(Error::ReplyLost)
    ));
    let stage = repository.staging(operation.clone()).await.unwrap();
    assert_eq!(stage.phase, PublicationStagePhase::Reserved);
    assert!(stage.publication.receipt.is_none());
    assert_eq!(stage.temporary.kind, EntryKind::Directory);
    assert!(stage.temporary.link_target.is_none());
    let slot = disk.path().join(&stage.temporary.name);
    assert!(std::fs::symlink_metadata(&slot).unwrap().is_dir());
    assert!(std::fs::read_dir(slot).unwrap().next().is_none());
    assert_eq!(
        std::fs::symlink_metadata(disk.path().join("current"))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    let header = repository
        .catalog(move |catalog, mount| {
            async move { catalog.generation_publication(&mount, &operation).await }.boxed()
        })
        .await
        .unwrap();
    assert_eq!(
        header.phase,
        weft_mount_catalog::GenerationPublicationPhase::Prepared
    );
    assert!(header.issued.is_none() && header.receipt.is_none());
    assert!(matches!(publisher.close().await, Err(Error::ReplyLost)));
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn directory_discovery_resamples_local_unlink_without_hiding_mismatch_or_sql_failure() {
    tokio::time::timeout(WAIT, async {
        let fixture = Fixture::new(vec![
            folder("root"),
            folder("occupied"),
            link("occupied", temp("root"), temp("occupied")),
        ])
        .await;
        let entry = fixture.lookup(OccurrenceId::ROOT, "occupied".into()).await;
        let repository = fixture.repository().await;
        let cursor = repository.cursor().await.unwrap();
        let disk = tempfile::tempdir().unwrap();
        let state = ordinary_disk_state(disk.path());
        let gate = Gate::new();
        let executor = state.executor(&repository, &gate).unwrap();
        // An unchanged catalog still requires the exact native directory. This
        // ordinary disk intentionally has no such entry and is not a mount shim.
        assert!(matches!(
            executor.inspect_namespace(entry.clone()).await,
            Err(Error::ReconciliationRequired)
        ));
        let expected = entry.stamp();
        let mount = fixture.config.mount_id.clone();
        let retired = fixture
            .owner
            .storage_write(move |store| {
                async move {
                    let catalog = weft_mount_catalog::CatalogStore::new(store);
                    Ok(async {
                        catalog.configure_attributes(&mount, 501, 20).await?;
                        catalog
                            .unlink(
                                store,
                                &weft_mount_catalog::UnlinkEntry {
                                    operation_id: Uuid::now_v7().to_string(),
                                    mount_id: mount,
                                    expected,
                                },
                            )
                            .await
                    }
                    .await)
                }
                .boxed()
            })
            .await
            .unwrap()
            .unwrap();
        assert!(!retired.entry.present);
        assert_ne!(retired.entry, entry);
        // The actual native Unlink catalog path has retired this planner sample.
        // Only unissued discovery resamples; issued verification stays strict.
        assert!(!executor.inspect_namespace(entry.clone()).await.unwrap());
        assert!(matches!(
            executor.verify_entry(entry.clone()).await,
            Err(Error::ReconciliationRequired)
        ));
        assert_eq!(repository.cursor().await.unwrap(), cursor);
        rename_entry_table(&fixture, "weft_mount_entry", "held_mount_entry").await;
        assert!(matches!(
            executor.inspect_namespace(entry.clone()).await,
            Err(Error::Catalog(CatalogError::Database(_)))
        ));
        rename_entry_table(&fixture, "held_mount_entry", "weft_mount_entry").await;

        let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
            .await
            .unwrap();
        *publisher.0.state.lock().unwrap() = Some(state);
        assert!(
            !publisher
                .submit(move |state, repository, gate| {
                    async move {
                        state
                            .executor(repository, gate)?
                            .inspect_namespace(entry)
                            .await
                    }
                    .boxed()
                })
                .unwrap()
                .wait()
                .await
                .unwrap()
        );
        let progress = publisher.reconcile().unwrap().wait().await.unwrap();
        assert_eq!(progress.published, 0);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        publisher.close().await.unwrap();
        publisher.close().await.unwrap();
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn rename_entry_table(fixture: &Fixture, from: &'static str, to: &'static str) {
    fixture
        .owner
        .storage(move |store| {
            async move {
                Ok(store
                    .connection()
                    .execute(Table::rename().table(Alias::new(from), Alias::new(to)))
                    .await)
            }
            .boxed()
        })
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn discovery_sql_failure_replays_the_unrealized_candidate_before_cursor_advance() {
    tokio::time::timeout(WAIT, async {
        let fixture = Fixture::new(vec![
            folder("root"), folder("child"), link("child", temp("root"), temp("child")),
        ]).await;
        let repository = fixture.repository().await;
        let graph = repository.state().await.unwrap();
        let before = repository.cursor().await.unwrap();
        let disk = tempfile::tempdir().unwrap();
        let mut state = ordinary_disk_state(disk.path());
        let mut planner = Planner::new(CatalogCursor { epoch: graph.epoch.clone(), through: graph.change_head });
        // Stop at the real late SQL lookup, after the source page was exhausted
        // but before an intent exists. No production fault-injection hook.
        for _ in 0..MAX_WORK_PER_ROUND {
            if planner.awaiting_source_lookup() { break; }
            assert!(matches!(planner.tick(&repository).await.unwrap(), Tick::Continue));
        }
        assert!(planner.awaiting_source_lookup());
        state.planner = Some(planner);
        state.pending.done = true;
        let gate = Gate::new();
        gate.session(Some(Uuid::now_v7().to_string())).unwrap();
        rename_entry_table(&fixture, "weft_mount_entry", "held_mount_entry").await;
        let error = round(&mut state, &repository, &gate).await.unwrap_err();
        assert!(matches!(error, Error::Catalog(CatalogError::Database(_))));
        assert!(std::error::Error::source(&error).is_some());
        assert!(state.planner.is_none());
        rename_entry_table(&fixture, "held_mount_entry", "weft_mount_entry").await;
        assert_eq!(repository.cursor().await.unwrap(), before);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        assert!(repository.occurrence(OccurrenceId::ROOT, fixture.edges["child"].clone()).await.unwrap().is_none());

        // Retry reaches prepare/create for that same candidate. A local disk
        // has no catalog callback, so the error and durable reservation remain;
        // skipping it and reporting a completed cursor would be incorrect.
        let error = round(&mut state, &repository, &gate).await.unwrap_err();
        assert!(matches!(error, Error::Cleanup { cause, cleanup }
            if matches!(*cause, Error::ReplyLost) && matches!(*cleanup, Error::ReconciliationRequired)));
        let pending = repository.pending(String::new()).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].receipt.is_none() && pending[0].abandonment.is_none());
        assert!(matches!(&pending[0].intent.change, PublicationChange::Put { expected: None, desired, .. }
            if desired.entry_id == fixture.edges["child"]));
        assert_eq!(repository.cursor().await.unwrap(), before);
        let after = repository.state().await.unwrap();
        assert_eq!(after.head, graph.head);
        assert_eq!(after.change_head, graph.change_head);
        assert_eq!(after.applied_version, graph.applied_version);
        fixture.owner.close().await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn failed_inspect_is_rechecked_on_every_round_without_advancing_cursor() {
    tokio::time::timeout(WAIT, async {
        let fixture = Fixture::new(vec![
            folder("root"),
            folder("child"),
            link("child", temp("root"), temp("child")),
        ])
        .await;
        let child = fixture.lookup(OccurrenceId::ROOT, "child".into()).await;
        let repository = fixture.repository().await;
        let before = repository.cursor().await.unwrap();
        let graph = repository.state().await.unwrap();
        let disk = tempfile::tempdir().unwrap();
        let mut state = ordinary_disk_state(disk.path());
        let gate = Gate::new();
        // Without replay, the first two failures consume observed and realized
        // candidates respectively; the third retry could falsely complete.
        for _ in 0..3 {
            assert!(matches!(
                round(&mut state, &repository, &gate).await,
                Err(Error::ReconciliationRequired)
            ));
            assert!(state.planner.is_none());
            assert_eq!(repository.cursor().await.unwrap(), before);
            assert_eq!(repository.entry(child.occurrence_id).await.unwrap(), child);
            assert!(repository.pending(String::new()).await.unwrap().is_empty());
        }
        let after = repository.state().await.unwrap();
        assert_eq!(after.head, graph.head);
        assert_eq!(after.change_head, graph.change_head);
        assert_eq!(after.applied_version, graph.applied_version);
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}
