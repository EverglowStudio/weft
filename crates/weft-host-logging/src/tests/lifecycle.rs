use crate::{
    ACTIVE_FILE, Counts, Failure, InitError, Logging, MAX_FILE_BYTES, QUEUE_CAPACITY, Status,
    control::parse_filter,
    file::{FileSink, OutputError, Sink},
    record::Record,
};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::mpsc,
    time::Duration,
};
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(10);

// The gate only schedules real FileSink I/O; it never fabricates a successful write.
struct GatedFile {
    file: FileSink,
    gate: Option<mpsc::Receiver<()>>,
    entered: Option<oneshot::Sender<()>>,
}

struct Release(Option<mpsc::Sender<()>>);

impl Release {
    fn release(mut self) {
        let _ = self.0.take().expect("gate sender").send(());
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        // An assertion failure must not leave a blocking runtime worker stuck.
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

impl Sink for GatedFile {
    fn append(&mut self, record: Record) -> Result<(), OutputError> {
        if let Some(gate) = self.gate.take() {
            let _ = self.entered.take().expect("gate entered sender").send(());
            gate.recv().expect("release blocked I/O");
        }
        self.file.append(record)
    }
    fn finish(&mut self) -> Result<(), OutputError> {
        self.file.finish()
    }
}

fn gated(directory: &Path) -> (GatedFile, oneshot::Receiver<()>, Release) {
    let (sender, receiver) = mpsc::channel();
    let (entered, started) = oneshot::channel();
    (
        GatedFile {
            file: FileSink::open(directory).expect("open real writer"),
            gate: Some(receiver),
            entered: Some(entered),
        },
        started,
        Release(Some(sender)),
    )
}

fn emit(logging: &Logging, sequence: usize) {
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(target: "weft::logging_contract", sequence, "operation failed");
    });
}

#[tokio::test]
async fn a_full_queue_drains_after_cancelled_close_and_observation_futures() {
    let directory = tempfile::tempdir().expect("log directory");
    let (sink, started, release) = gated(directory.path());
    let logging = Logging::start(sink, parse_filter("info").expect("filter"));
    emit(&logging, 0);
    tokio::time::timeout(TIMEOUT, started)
        .await
        .expect("writer entered gate")
        .expect("entered signal");
    for sequence in 1..=QUEUE_CAPACITY {
        emit(&logging, sequence);
    }
    const STORM: usize = 10_000;
    for sequence in 0..STORM {
        emit(&logging, QUEUE_CAPACITY + 1 + sequence);
    }
    assert_eq!(
        logging.counts(),
        Counts {
            dropped: STORM as u64,
            oversized: 0,
            io_errors: 0
        }
    );
    assert_eq!(
        fs::metadata(directory.path().join(ACTIVE_FILE))
            .expect("stat blocked file")
            .len(),
        0
    );
    let observer = logging.observer();
    let mut observation = Box::pin(observer.wait_stopped());
    assert!(futures::poll!(observation.as_mut()).is_pending());
    drop(observation);
    let mut close = Box::pin(logging.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    assert!(matches!(observer.status(), Status::Closing));
    emit(&logging, usize::MAX);
    assert_eq!(logging.counts().dropped, (STORM + 1) as u64);
    drop(close);
    release.release();
    let (first, second) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(logging.close(), logging.close())
    })
    .await
    .expect("both closes finish");
    let counts = first.expect("drained close");
    assert_eq!(second.expect("same close result"), counts);
    assert_eq!(
        counts,
        Counts {
            dropped: (STORM + 1) as u64,
            oversized: 0,
            io_errors: 0
        }
    );
    assert_eq!(
        observer.wait_stopped().await.expect("terminal observation"),
        counts
    );
    assert!(matches!(
        logging.set_filter("debug"),
        Err(InitError::Closed)
    ));
    let records = super::records(&directory.path().join(ACTIVE_FILE));
    assert_eq!(records.len(), QUEUE_CAPACITY + 1);
    for (sequence, record) in records.iter().enumerate() {
        assert_eq!(record["fields"]["sequence"].as_u64(), Some(sequence as u64));
        assert_eq!(record["sequence"], (sequence + 1) as u64);
        // Queue saturation occurred after these admissions, before disk I/O.
        assert_eq!(record["dropped"], 0);
    }
    // Terminal state releases the descriptor and lock even while handles remain.
    drop(FileSink::open(directory.path()).expect("writer lock released"));
}

#[tokio::test]
async fn dropping_an_observer_does_not_stop_the_writer() {
    let directory = tempfile::tempdir().expect("log directory");
    let (sink, started, release) = gated(directory.path());
    let logging = Logging::start(sink, parse_filter("info").expect("filter"));
    emit(&logging, 0);
    tokio::time::timeout(TIMEOUT, started)
        .await
        .expect("writer entered gate")
        .expect("entered signal");
    let observer = logging.observer();
    let mut pending = Box::pin(observer.wait_stopped());
    assert!(futures::poll!(pending.as_mut()).is_pending());
    drop(pending);
    drop(observer);
    emit(&logging, 1);
    assert_eq!(logging.counts(), Counts::default());
    release.release();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, logging.close())
            .await
            .expect("close deadline")
            .expect("close"),
        Counts::default()
    );
    assert_eq!(super::records(&directory.path().join(ACTIVE_FILE)).len(), 2);
}

#[tokio::test]
async fn an_observer_retains_the_worker_when_the_owner_is_dropped() {
    let directory = tempfile::tempdir().expect("log directory");
    let (sink, started, release) = gated(directory.path());
    let logging = Logging::start(sink, parse_filter("info").expect("filter"));
    emit(&logging, 0);
    tokio::time::timeout(TIMEOUT, started)
        .await
        .expect("writer entered gate")
        .expect("entered signal");
    let observer = logging.observer();
    drop(logging);
    assert!(matches!(observer.status(), Status::Closing));
    let mut pending = Box::pin(observer.wait_stopped());
    assert!(futures::poll!(pending.as_mut()).is_pending());
    drop(pending);
    release.release();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, observer.wait_stopped())
            .await
            .expect("observer deadline")
            .expect("writer drained"),
        Counts::default()
    );
    assert_eq!(super::records(&directory.path().join(ACTIVE_FILE)).len(), 1);
    drop(FileSink::open(directory.path()).expect("no orphaned file lock"));
}

#[tokio::test]
async fn a_real_rotation_error_reports_the_os_cause_and_all_unwritten_records() {
    let directory = tempfile::tempdir().expect("log directory");
    let path = directory.path().join(ACTIVE_FILE);
    let mut file = File::create(&path).expect("seed full active file");
    // A small complete JSON record divides the frozen file limit exactly.
    let line = b"{\"v\":0}\n";
    assert_eq!(MAX_FILE_BYTES % line.len() as u64, 0);
    let page = line.repeat(1024);
    for _ in 0..MAX_FILE_BYTES as usize / page.len() {
        file.write_all(&page).expect("seed page");
    }
    file.sync_all().expect("sync full active file");
    drop(file);
    let (sink, started, release) = gated(directory.path());
    let logging = Logging::start(sink, parse_filter("info").expect("filter"));
    emit(&logging, 0);
    tokio::time::timeout(TIMEOUT, started)
        .await
        .expect("writer entered gate")
        .expect("entered signal");
    for sequence in 1..=20 {
        emit(&logging, sequence);
    }
    // Startup succeeded; now make the oldest output path unwritable as a file.
    // The production remove_file syscall supplies the error, not a mock sink.
    let obstruction = directory.path().join("host.4.jsonl");
    fs::create_dir(&obstruction).expect("install real rotation obstruction");
    let observer = logging.observer();
    release.release();
    let error = tokio::time::timeout(TIMEOUT, observer.wait_stopped())
        .await
        .expect("failure deadline")
        .expect_err("rotation fails");
    let Failure::Output(error) = error else {
        panic!("expected original I/O failure");
    };
    assert_eq!(error.operation, "remove oldest");
    assert_eq!(
        error.path,
        fs::canonicalize(&obstruction).expect("canonical obstruction")
    );
    assert!(error.source.raw_os_error().is_some());
    assert!(error.rollback.is_none());
    assert_eq!(
        observer.counts(),
        Counts {
            dropped: 21,
            oversized: 0,
            io_errors: 1
        }
    );
    for _ in 0..2 {
        let Failure::Output(closed) = logging.close().await.expect_err("close keeps failure")
        else {
            panic!("I/O cause retained");
        };
        assert!(std::sync::Arc::ptr_eq(&closed.source, &error.source));
        assert_eq!(closed.path, error.path);
    }
    assert!(matches!(observer.status(), Status::Failed(_)));
    assert_eq!(
        fs::metadata(&path).expect("full active remains").len(),
        MAX_FILE_BYTES
    );
    assert!(
        !directory.path().join("host.1.jsonl").exists(),
        "failure precedes rotation renames"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_real_directory_sync_failure_remains_a_close_failure() {
    let parent = tempfile::tempdir().expect("parent directory");
    let original = parent.path().join("logs");
    let moved = parent.path().join("moved");
    let sink = FileSink::open(&original).expect("open writer");
    fs::rename(&original, &moved).expect("move directory while descriptor is open");
    let logging = Logging::start(sink, parse_filter("info").expect("filter"));
    let observer = logging.observer();
    let Failure::Output(error) = tokio::time::timeout(TIMEOUT, logging.close())
        .await
        .expect("close deadline")
        .expect_err("directory sync fails")
    else {
        panic!("original I/O error");
    };
    assert_eq!(error.operation, "sync directory");
    assert_eq!(error.source.kind(), io::ErrorKind::NotFound);
    assert!(error.source.raw_os_error().is_some());
    assert_eq!(
        logging.counts(),
        Counts {
            dropped: 0,
            oversized: 0,
            io_errors: 1
        }
    );
    assert!(observer.wait_stopped().await.is_err());
    assert!(logging.close().await.is_err());
    drop(FileSink::open(&moved).expect("failed worker released its lock"));
}

#[tokio::test]
async fn named_slots_coexist_in_one_directory_while_duplicate_locks_fail() {
    let directory = tempfile::tempdir().expect("log directory");
    let blue = Logging::open_named(directory.path(), "info", "host-blue.lock", "host-blue")
        .expect("open blue slot");
    let green = Logging::open_named(directory.path(), "info", "host-green.lock", "host-green")
        .expect("open green slot concurrently");

    assert!(matches!(
        Logging::open_named(directory.path(), "info", "host-blue.lock", "host-blue"),
        Err(InitError::AlreadyOwned)
    ));
    assert!(matches!(
        Logging::open_named(directory.path(), "info", "host-green.lock", "host-green"),
        Err(InitError::AlreadyOwned)
    ));
    // A distinct lock name targeting an existing prefix is rejected before lock open.
    let Err(InitError::Output(mismatch)) =
        Logging::open_named(directory.path(), "info", "other.lock", "host-blue")
    else {
        panic!("expected InvalidInput for mismatched lock name");
    };
    assert_eq!(mismatch.source.kind(), io::ErrorKind::InvalidInput);

    emit(&blue, 10);
    emit(&green, 20);
    emit(&blue, 11);

    assert_eq!(blue.close().await.expect("close blue"), Counts::default());
    assert_eq!(green.close().await.expect("close green"), Counts::default());

    let blue_records = super::records(&directory.path().join("host-blue.jsonl"));
    let green_records = super::records(&directory.path().join("host-green.jsonl"));
    assert_eq!(blue_records.len(), 2);
    assert_eq!(blue_records[0]["fields"]["sequence"].as_u64(), Some(10));
    assert_eq!(blue_records[1]["fields"]["sequence"].as_u64(), Some(11));
    assert_eq!(green_records.len(), 1);
    assert_eq!(green_records[0]["fields"]["sequence"].as_u64(), Some(20));

    // Reopening the released blue lock succeeds immediately.
    let reopened = Logging::open_named(directory.path(), "info", "host-blue.lock", "host-blue")
        .expect("reopen released blue slot");
    reopened.close().await.expect("close reopened blue");
}

#[tokio::test]
async fn open_named_rejects_invalid_names_before_creating_directory() {
    let parent = tempfile::tempdir().expect("parent directory");
    let missing = parent.path().join("never-created");
    let too_long_prefix = "a".repeat(65);
    let too_long_lock = format!("{too_long_prefix}.lock");
    for (lock_name, file_prefix) in [
        ("", "host"),
        ("host.lock", ""),
        ("../escape.lock", "host"),
        ("sub/host.lock", "host"),
        ("sub\\host.lock", "host"),
        ("host..lock", "host"),
        (".", "host"),
        ("..", "host"),
        ("host.lock", "../escape"),
        ("host.lock", "a/b"),
        ("host.lock", "bad name"),
        ("host.lock", "host..blue"),
        // Dotted prefixes collide with rotation history files like `host.1.jsonl`.
        ("host.1.lock", "host.1"),
        ("host.blue.lock", "host.blue"),
        ("host.lock", "host.1"),
        // Mismatched lock names cannot serialize writers sharing a prefix.
        ("other.lock", "host"),
        ("host-blue.lock", "host-green"),
        ("host-blue.lock", "host-blue-other"),
        ("host-blue.jsonl", "host-blue"),
        ("host-blue.1.jsonl", "host-blue"),
        ("host-blue.4.jsonl", "host-blue"),
        (too_long_lock.as_str(), too_long_prefix.as_str()),
    ] {
        let Err(InitError::Output(error)) =
            Logging::open_named(&missing, "info", lock_name, file_prefix)
        else {
            panic!("expected InvalidInput for ({lock_name:?}, {file_prefix:?})");
        };
        assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
    }
    assert!(!missing.exists());
}
