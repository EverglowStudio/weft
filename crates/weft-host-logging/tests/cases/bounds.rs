use std::{
    error::Error,
    fmt,
    sync::atomic::{AtomicUsize, Ordering},
};
use weft_host_logging::{Counts, Logging, MAX_ERROR_DEPTH, MAX_FIELD_BYTES};

struct Repeated<'a>(&'a AtomicUsize);

impl fmt::Debug for Repeated<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for _ in 0..MAX_FIELD_BYTES * 8 {
            self.0.fetch_add(1, Ordering::Relaxed);
            formatter.write_str("x")?;
        }
        Ok(())
    }
}

struct MustNotFormat;

impl fmt::Debug for MustNotFormat {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("restricted or already-rejected value must not be formatted");
    }
}

struct FormatFailure;

impl fmt::Debug for FormatFailure {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        Err(fmt::Error)
    }
}

#[derive(Debug)]
struct CyclicCause<'a>(&'a AtomicUsize);

impl fmt::Display for CyclicCause<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fetch_add(1, Ordering::Relaxed);
        formatter.write_str("cyclic test cause")
    }
}

impl Error for CyclicCause<'static> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self)
    }
}

#[tokio::test]
async fn construction_and_json_escaping_are_bounded_without_partial_records() {
    let directory = tempfile::tempdir().expect("log directory");
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    let formatted = AtomicUsize::new(0);
    // Allocations of application inputs happen before logging and are not part of
    // the logger's construction guarantee; formatting into the record is bounded.
    let too_long = "x".repeat(MAX_FIELD_BYTES + 1);
    let escaped = "\0".repeat(MAX_FIELD_BYTES);
    let bytes = vec![255_u8; MAX_FIELD_BYTES];
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(value = too_long.as_str(), later = ?MustNotFormat, "oversized borrowed field");
        tracing::error!(value = ?Repeated(&formatted), later = ?MustNotFormat, "bounded formatter");
        tracing::error!(
            value = escaped.as_str(),
            "escaping exceeds the complete record budget"
        );
        tracing::error!(
            value = bytes.as_slice(),
            "byte representation exceeds the record budget"
        );
        tracing::error!(value = ?FormatFailure, "formatting failed");
        tracing::info!(
            path = "/真实/allowed/\"name\"",
            url = "https://media.invalid/a?part=2&name=真实",
            "following record remains valid"
        );
    });
    assert_eq!(formatted.load(Ordering::Relaxed), MAX_FIELD_BYTES + 1);
    assert_eq!(
        super::close(&logging).await,
        Counts {
            dropped: 1,
            oversized: 4,
            io_errors: 0
        }
    );
    let records = super::records(directory.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["fields"]["path"], "/真实/allowed/\"name\"");
    assert_eq!(
        records[0]["fields"]["url"],
        "https://media.invalid/a?part=2&name=真实"
    );
}

#[tokio::test]
async fn opaque_context_and_credential_fields_are_rejected_before_formatting() {
    let directory = tempfile::tempdir().expect("log directory");
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(context = ?MustNotFormat, "never serialize provider context");
        tracing::error!(opaque_context = ?MustNotFormat, "never serialize opaque context");
        tracing::error!(credentials = ?MustNotFormat, "never serialize credentials");
        tracing::error!(authorization = ?MustNotFormat, "never serialize authorization");
        tracing::error!(request = ?MustNotFormat, "never serialize a whole request");
        // Span values are not collected, formatted, or implicitly attached to events.
        let span = tracing::info_span!("plugin_call", context = ?MustNotFormat);
        let _entered = span.enter();
        tracing::info!(
            operation_id = "operation-17",
            item_id = "item-23",
            "explicit permitted fields"
        );
    });
    assert_eq!(
        super::close(&logging).await,
        Counts {
            dropped: 5,
            oversized: 0,
            io_errors: 0
        }
    );
    let records = super::records(directory.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["fields"]["operation_id"], "operation-17");
    assert_eq!(records[0]["fields"]["item_id"], "item-23");
    assert!(records[0].get("spans").is_none());
    assert!(records[0]["fields"].get("context").is_none());
}

#[tokio::test]
async fn a_cyclic_error_chain_stops_at_the_depth_budget() {
    static VISITS: AtomicUsize = AtomicUsize::new(0);
    VISITS.store(0, Ordering::Relaxed);
    let directory = tempfile::tempdir().expect("log directory");
    let logging = Logging::open(directory.path(), "info").expect("open logging");
    let error = CyclicCause(&VISITS);
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::error!(error = &error as &(dyn Error + 'static), "cycle");
        tracing::info!("healthy after bounded cycle");
    });
    assert_eq!(VISITS.load(Ordering::Relaxed), MAX_ERROR_DEPTH);
    assert_eq!(
        super::close(&logging).await,
        Counts {
            dropped: 0,
            oversized: 1,
            io_errors: 0
        }
    );
    assert_eq!(super::records(directory.path()).len(), 1);
}
