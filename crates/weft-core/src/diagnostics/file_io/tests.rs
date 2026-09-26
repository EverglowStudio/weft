use super::*;
use crate::diagnostics::Outcome;
use std::{
    io::{Read, Write},
    sync::{Arc, Mutex},
};
use tracing_subscriber::{Layer, layer::SubscriberExt};

// These cases deliberately exhaust the process-local diagnostic pool. They do
// not share its capacity with one another or reset production counters.
static SERIAL: Mutex<()> = Mutex::new(());

fn completed(run: u64) -> TaskSnapshot {
    snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == run)
        .unwrap()
}

#[test]
fn active_scopes_keep_numeric_parentage_actual_attempt_and_progress() {
    let _serial = SERIAL.lock().unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let context = task.context();
    let queue = context.phase(Phase::Queue, WaitReason::IngestSlot);
    let queued = snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == run)
        .unwrap();
    assert_eq!(queued.attempt, 0);
    assert_eq!(queued.active[0].wait, WaitReason::IngestSlot);
    queue.finish(Outcome::Succeeded);
    context.claimed(3);
    let execute = context.phase(Phase::Execute, WaitReason::None);
    execute.context().scope_sync(|| {
        let download = phase(Phase::Download, WaitReason::Provider);
        download
            .context()
            .scope_sync(|| record(Counter::ReceivedBytes, 19));
        let active = snapshot()
            .active
            .into_iter()
            .find(|value| value.run_id == run)
            .unwrap();
        assert_eq!(active.attempt, 3);
        assert_eq!(active.count(Counter::RetryAttempts), 1);
        assert_eq!(active.count(Counter::ReceivedBytes), 19);
        let outer = active
            .active
            .iter()
            .find(|p| p.phase == Phase::Execute)
            .unwrap();
        let inner = active
            .active
            .iter()
            .find(|p| p.phase == Phase::Download)
            .unwrap();
        assert_eq!(inner.parent_id, outer.operation_id);
        assert!(inner.last_progress_us >= inner.started_us);
        assert!(active.last_progress_us >= inner.last_progress_us);
        download.finish(Outcome::Succeeded);
    });
    execute.finish(Outcome::Succeeded);
    task.finish(Outcome::Succeeded, true);
    let done = completed(run);
    assert!(done.active.is_empty());
    assert!(done.drained);
    assert_eq!(done.phases[Phase::Queue as usize].succeeded, 1);
    assert_eq!(done.phases[Phase::Execute as usize].succeeded, 1);
}

#[test]
fn dropping_diagnostics_is_unknown_and_never_claims_drain() {
    let _serial = SERIAL.lock().unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let context = task.context();
    let expected = std::io::Error::from_raw_os_error(5);
    let returned: Result<(), _> = context
        .phase(Phase::Cleanup, WaitReason::BlockingIo)
        .observe_sync(|| Err(&expected));
    assert!(std::ptr::eq(returned.unwrap_err(), &expected));
    drop(context.phase(Phase::RpcDrain, WaitReason::OwnedDrain));
    drop(task);
    let done = completed(run);
    assert_eq!(done.outcome, Some(Outcome::Interrupted));
    assert!(!done.drained);
    assert_eq!(done.phases[Phase::Cleanup as usize].failed, 1);
    assert_eq!(done.phases[Phase::RpcDrain as usize].interrupted, 1);
}

#[test]
fn async_observation_bounds_future_size_and_preserves_poll_drop_and_errors() {
    use std::{cell::Cell, mem::size_of_val, rc::Rc, task::Poll};

    let _serial = SERIAL.lock().unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let context = task.context();
    struct Dropped(Rc<Cell<usize>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }
    let drops = Rc::new(Cell::new(0));
    let owned = Dropped(drops.clone());
    let (release, pending) = futures::channel::oneshot::channel::<()>();
    let expected = std::io::Error::from_raw_os_error(5);
    let error = &expected;
    let payload = [7_u8; 32 * 1024];
    let work = async move {
        let _owned = owned;
        record(Counter::ReadBytes, 1);
        pending.await.unwrap();
        assert_eq!(std::hint::black_box(payload)[0], 7);
        Err::<(), _>(error)
    };
    assert!(size_of_val(&work) >= 32 * 1024);
    let observed = context
        .phase(Phase::Execute, WaitReason::None)
        .observe(work);
    assert!(size_of_val(&observed) < 1024);
    let scoped = context.scope(observed);
    assert!(size_of_val(&scoped) < 1024);
    assert_eq!(drops.get(), 0);
    assert_eq!(
        snapshot()
            .active
            .into_iter()
            .find(|value| value.run_id == run)
            .unwrap()
            .count(Counter::ReadBytes),
        0
    );
    let waker = futures::task::noop_waker();
    let mut poll_context = std::task::Context::from_waker(&waker);
    let mut scoped = Box::pin(scoped);
    assert!(scoped.as_mut().poll(&mut poll_context).is_pending());
    let active = snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == run)
        .unwrap();
    assert_eq!(active.count(Counter::ReadBytes), 1);
    assert_eq!(active.phases[Phase::Execute as usize].succeeded, 0);
    assert!(!active.drained);
    release.send(()).unwrap();
    let Poll::Ready(Err(returned)) = scoped.as_mut().poll(&mut poll_context) else {
        panic!("observation must return the original error after the child completes");
    };
    assert!(std::ptr::eq(returned, &expected));
    drop(scoped);
    assert_eq!(drops.get(), 1);

    let owned = Dropped(drops.clone());
    let pending = context
        .phase(Phase::RpcDrain, WaitReason::OwnedDrain)
        .observe(async move {
            let _owned = owned;
            std::future::pending::<Result<(), std::io::Error>>().await
        });
    let mut pending = Box::pin(pending);
    assert!(pending.as_mut().poll(&mut poll_context).is_pending());
    drop(pending);
    assert_eq!(drops.get(), 2);
    // Dropping observation cannot certify that its pending child drained.
    drop(task);
    let done = completed(run);
    assert_eq!(done.phases[Phase::Execute as usize].failed, 1);
    assert_eq!(done.phases[Phase::RpcDrain as usize].interrupted, 1);
    assert_eq!(done.outcome, Some(Outcome::Interrupted));
    assert!(!done.drained);
}

#[test]
fn exhausted_task_phase_and_history_budgets_only_omit_diagnostics() {
    let _serial = SERIAL.lock().unwrap();
    let before = snapshot();
    assert!(before.active.is_empty());
    let mut tasks = Vec::new();
    for _ in 0..MAX_ACTIVE_TASKS {
        tasks.push(Task::begin(TaskKind::Ingest, None));
    }
    let omitted = Task::begin(TaskKind::Ingest, None);
    let io = tempfile::tempfile().unwrap();
    // A real IO error is unchanged even when no observation slot is available.
    let error = omitted.context().scope_sync(|| {
        Io::new(&mut &io, IoKind::Content)
            .read_exact(&mut [0; 1])
            .unwrap_err()
    });
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    omitted.finish(Outcome::Failed, true);
    assert_eq!(snapshot().omitted_tasks, before.omitted_tasks + 1);
    let observed = tasks.last().unwrap().context();
    let mut phases = Vec::new();
    for _ in 0..MAX_ACTIVE_PHASES + 1 {
        phases.push(observed.phase(Phase::Verify, WaitReason::BlockingIo));
    }
    observed.record(Counter::ReadBytes, u64::MAX);
    observed.record(Counter::ReadBytes, 1);
    let active = snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == tasks.last().unwrap().run_id())
        .unwrap();
    assert_eq!(active.active.len(), MAX_ACTIVE_PHASES);
    assert_eq!(active.omitted_active_phases, 1);
    assert_eq!(active.count(Counter::ReadBytes), u64::MAX);
    for phase in phases {
        phase.finish(Outcome::Succeeded);
    }
    for _ in 0..MAX_PHASE_EVENTS {
        observed
            .phase(Phase::Sql, WaitReason::Database)
            .finish(Outcome::Succeeded);
    }
    let last = tasks.pop().unwrap();
    let run = last.run_id();
    last.finish(Outcome::Succeeded, true);
    let done = completed(run);
    assert_eq!(done.omitted_phase_events, MAX_ACTIVE_PHASES as u64 + 1);
    assert_eq!(
        done.phases[Phase::Verify as usize].succeeded,
        MAX_ACTIVE_PHASES as u64 + 1
    );
    for task in tasks {
        task.finish(Outcome::Succeeded, true);
    }
    for _ in 0..MAX_COMPLETED_TASKS + 1 {
        Task::begin(TaskKind::Ingest, None).finish(Outcome::Succeeded, true);
    }
    let bounded = snapshot();
    assert!(bounded.active.is_empty());
    assert_eq!(bounded.completed.len(), MAX_COMPLETED_TASKS);
    assert!(bounded.evicted_completions > before.evicted_completions);
}

#[test]
fn partial_io_is_counted_without_counting_unwritten_or_unhashed_bytes() {
    let _serial = SERIAL.lock().unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    struct PartialWriter(bool);
    impl Write for PartialWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            if std::mem::take(&mut self.0) {
                Ok(2)
            } else {
                Err(std::io::Error::from_raw_os_error(5))
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    task.context().scope_sync(|| {
        let mut input = &b"abc"[..];
        assert_eq!(
            Io::new(&mut input, IoKind::Content)
                .read_exact(&mut [0; 4])
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            Io::new(&mut PartialWriter(true), IoKind::Content)
                .write_all(b"abcd")
                .unwrap_err()
                .raw_os_error(),
            Some(5)
        );
    });
    task.finish(Outcome::Failed, true);
    let done = completed(run);
    assert_eq!(done.count(Counter::ReadBytes), 3);
    assert_eq!(done.count(Counter::WriteBytes), 2);
    assert_eq!(done.count(Counter::WholeHashBytes), 0);
}

type RecordedFields = Vec<(String, String)>;
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<RecordedFields>>>);

impl<S: tracing::Subscriber> Layer<S> for Events {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "weft.file_io" {
            return;
        }
        assert!(event.metadata().fields().len() <= 32);
        struct Fields(Vec<(String, String)>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push((field.name().to_owned(), format!("{value:?}")));
            }
        }
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn captured_host_dispatch_crosses_async_and_blocking_owners_without_a_global_logger() {
    let _serial = SERIAL.lock().unwrap();
    let capture = Events::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let task =
        tracing::subscriber::with_default(subscriber, || Task::begin(TaskKind::Ingest, None));
    let context = task.context();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::spawn(async move {
                context
                    .scope(async {
                        let blocking = phase(Phase::Copy, WaitReason::BlockingIo);
                        tokio::task::spawn_blocking(move || {
                            blocking.observe_sync(|| {
                                record(Counter::ReadBytes, 1);
                                Ok::<_, std::io::Error>(())
                            })
                        })
                        .await
                        .unwrap()
                        .unwrap();
                    })
                    .await;
            })
            .await
            .unwrap();
        });
    task.finish(Outcome::Succeeded, true);
    let events = capture.0.lock().unwrap();
    for expected in ["file_io.phase", "file_io.finished"] {
        assert!(events.iter().any(|fields| {
            fields
                .iter()
                .any(|(key, value)| key == "event" && value.contains(expected))
        }));
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn real_import_events_and_host_summary_have_no_paths_hashes_or_error_text() {
    use crate::files::{FileError, FileStore};
    let _serial = SERIAL.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("secret-token-user-path");
    let content = b"private-body-never-a-label";
    std::fs::write(&source, content).unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let capture = Events::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let (hash, done) = tracing::subscriber::with_default(subscriber, || {
        let task = Task::begin(TaskKind::Ingest, None);
        let run = task.run_id();
        task.context().claimed(1);
        let operation = task
            .context()
            .phase(Phase::CasImport, WaitReason::BlockingIo);
        // The host's existing entry point exports live phase fields without any span.
        crate::diagnostics::emit_snapshot();
        let manifest = operation
            .observe_sync(|| store.import_file(&source))
            .unwrap();
        task.finish(Outcome::Succeeded, true);
        (manifest.hash, completed(run))
    });
    assert_eq!(done.count(Counter::ReadBytes), content.len() as u64 * 3);
    assert_eq!(done.count(Counter::WriteBytes), content.len() as u64);
    assert_eq!(done.count(Counter::WholeHashPasses), 3);
    assert_eq!(done.count(Counter::WholeHashCompleted), 3);
    assert_eq!(done.count(Counter::ChunkHashPasses), 3);
    assert_eq!(
        done.count(Counter::ChunkHashBytes),
        content.len() as u64 * 3
    );
    assert_eq!(done.count(Counter::RemoteAcks), 0);
    let events = capture.0.lock().unwrap();
    assert!(events.iter().any(|fields| {
        fields
            .iter()
            .any(|(key, value)| key == "event" && value.contains("file_io.active_phase"))
    }));
    for fields in events.iter() {
        if fields.iter().any(|(key, _)| key == "task_id") {
            for key in ["run_id", "attempt"] {
                assert!(fields.iter().any(|(name, _)| name == key));
            }
        }
    }
    let text = format!("{events:?}{}", serde_json::to_string(&done).unwrap());
    for secret in [
        source.to_str().unwrap(),
        "secret-token-user-path",
        "private-body-never-a-label",
        &hash,
    ] {
        assert!(!text.contains(secret));
    }
    drop(events);

    // Existing corruption still rejects import and is never overwritten.
    let object = store.ready_path(&hash).unwrap();
    std::fs::write(&object, vec![0; content.len()]).unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let failure = task.context().scope_sync(|| store.import_file(&source));
    assert!(matches!(failure, Err(FileError::Integrity(_))));
    task.finish(Outcome::Failed, true);
    assert_eq!(std::fs::read(object).unwrap(), vec![0; content.len()]);
}
