#![cfg(not(target_arch = "wasm32"))]

#[path = "cases/bounds.rs"]
mod bounds;
#[path = "cases/causes.rs"]
mod causes;
#[path = "cases/frames.rs"]
mod frames;

use serde_json::Value;
use std::{fs, path::Path, time::Duration};
use weft_host_logging::{
    ACTIVE_FILE, Counts, InitError, Logging, MAX_FILTER_BYTES, MAX_RECORD_BYTES,
};

const TIMEOUT: Duration = Duration::from_secs(10);

fn records(directory: &Path) -> Vec<Value> {
    let bytes = fs::read(directory.join(ACTIVE_FILE)).expect("read persisted output");
    if bytes.is_empty() {
        return Vec::new();
    }
    assert!(bytes.ends_with(b"\n"), "complete final line");
    bytes
        .split_inclusive(|byte| *byte == b'\n')
        .map(|line| {
            assert!(
                line.len() <= MAX_RECORD_BYTES,
                "complete escaped record is bounded"
            );
            serde_json::from_slice(line).expect("valid JSON line")
        })
        .collect()
}

async fn close(logging: &Logging) -> Counts {
    tokio::time::timeout(TIMEOUT, logging.close())
        .await
        .expect("close deadline")
        .expect("drain and sync")
}

fn db_debug(sequence: u64) {
    // Reuse this callsite across reloads so interest-cache invalidation is exercised.
    tracing::debug!(target: "sqlx::connection", sequence, "driver detail");
}

#[tokio::test]
async fn runtime_filters_enable_db_and_network_targets_without_a_fixed_allowlist() {
    let directory = tempfile::tempdir().expect("log directory");
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    let dispatch = logging.dispatch();
    tracing::dispatcher::with_default(&dispatch, || {
        db_debug(0);
        tracing::info!(target: "weft::operations", sequence = 1_u64, "operation complete");
    });
    logging
        .set_filter("off, sqlx=debug, sea_orm=trace, network::transport=debug")
        .expect("runtime target filter");
    tracing::dispatcher::with_default(&dispatch, || {
        db_debug(2);
        tracing::trace!(target: "sea_orm::driver", sequence = 3_u64, "database root");
        tracing::debug!(target: "network::transport::tcp", sequence = 4_u64, "transport root");
        tracing::error!(target: "weft::operations", sequence = 99_u64, "explicitly disabled");
    });
    for invalid in [
        "sqlx",
        "sqlx=verbose",
        "sqlx=",
        "info,",
        "weft[span]=debug",
        "=debug",
        "info,,debug",
    ] {
        assert!(matches!(
            logging.set_filter(invalid),
            Err(InitError::InvalidFilter)
        ));
    }
    assert!(matches!(
        logging.set_filter(&"x".repeat(MAX_FILTER_BYTES + 1)),
        Err(InitError::InvalidFilter)
    ));
    assert!(matches!(
        logging.set_filter(
            &std::iter::repeat_n("info", 65)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Err(InitError::InvalidFilter)
    ));
    tracing::dispatcher::with_default(&dispatch, || db_debug(5));
    logging.set_filter("error").expect("lower global filter");
    tracing::dispatcher::with_default(&dispatch, || {
        db_debug(99);
        tracing::error!(target: "new_dependency::transport", sequence = 6_u64, "new dependency root");
    });
    logging.set_filter("debug").expect("raise global filter");
    tracing::dispatcher::with_default(&dispatch, || db_debug(7));
    assert_eq!(close(&logging).await, Counts::default());
    let records = records(directory.path());
    assert_eq!(
        records
            .iter()
            .map(|record| record["fields"]["sequence"].as_u64().expect("sequence"))
            .collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    assert_eq!(records[1]["target"], "sqlx::connection");
    assert_eq!(records[2]["target"], "sea_orm::driver");
    assert_eq!(records[3]["target"], "network::transport::tcp");
    assert_eq!(records[5]["target"], "new_dependency::transport");
}

#[tokio::test]
async fn one_writer_owns_the_directory_and_reopening_appends_after_close() {
    let directory = tempfile::tempdir().expect("log directory");
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    let dispatch = logging.dispatch();
    assert!(matches!(
        Logging::open(directory.path(), "trace"),
        Err(InitError::AlreadyOwned)
    ));
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(sequence = 1_u64, "first owner")
    });
    assert_eq!(close(&logging).await, Counts::default());
    // Closing releases the output even if old dispatch/observer handles survive.
    let observer = logging.observer();
    let reopened = Logging::open(directory.path(), "info").expect("next owner");
    assert_eq!(observer.run_id(), logging.run_id());
    assert_eq!(observer.run_id().get_version_num(), 7);
    assert!(observer.run_id() < reopened.run_id());
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::error!(sequence = 99_u64, "late old producer")
    });
    assert_eq!(observer.counts().dropped, 1);
    tracing::dispatcher::with_default(&reopened.dispatch(), || {
        tracing::info!(sequence = 2_u64, "second owner")
    });
    assert_eq!(close(&reopened).await, Counts::default());
    let records = records(directory.path());
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["fields"]["sequence"], 1);
    assert_eq!(records[1]["fields"]["sequence"], 2);
    assert_eq!(records[0]["run_id"], observer.run_id().to_string());
    assert_eq!(records[1]["run_id"], reopened.run_id().to_string());
    for frame in &records {
        assert_eq!(frame["sequence"], 1);
        assert_eq!(frame["dropped"], 0);
    }
    let mut files: Vec<_> = fs::read_dir(directory.path())
        .expect("list output")
        .map(|entry| entry.expect("directory entry").file_name())
        .collect();
    files.sort();
    assert_eq!(
        files,
        ["host.jsonl", "host.lock"].map(std::ffi::OsString::from)
    );
}

#[test]
fn startup_failure_keeps_the_actual_path_and_os_error_without_creating_output() {
    let parent = tempfile::tempdir().expect("parent directory");
    let path = parent.path().join("not-a-directory");
    fs::write(&path, b"keep me").expect("regular file fixture");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let _entered = runtime.enter();
    let Err(InitError::Output(error)) = Logging::open(&path, "info") else {
        panic!("filesystem failure remains typed");
    };
    assert_eq!(error.path, path);
    assert!(error.source.raw_os_error().is_some());
    assert_eq!(fs::read(&path).expect("existing data remains"), b"keep me");
}

#[test]
fn missing_runtime_and_invalid_filters_fail_before_creating_a_directory() {
    let parent = tempfile::tempdir().expect("parent directory");
    let path = parent.path().join("logs");
    assert!(matches!(
        Logging::open(&path, "info"),
        Err(InitError::RuntimeRequired)
    ));
    assert!(matches!(
        Logging::open(&path, "target=invalid"),
        Err(InitError::InvalidFilter)
    ));
    assert!(!path.exists());
}
