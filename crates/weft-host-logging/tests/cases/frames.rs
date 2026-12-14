use serde::Deserialize;
use serde_json::{Value, json};
use std::{fmt, sync::Barrier};
use weft_host_logging::{Counts, ErrorId, Logging, MAX_FIELD_BYTES};

#[tokio::test]
async fn concurrent_producers_share_one_order_and_loss_snapshot_at_admission() {
    let directory = tempfile::tempdir().unwrap();
    let logging = Logging::open(directory.path(), "info").unwrap();
    let dispatch = logging.dispatch();
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        for producer in 0..4 {
            let dispatch = &dispatch;
            let barrier = &barrier;
            scope.spawn(move || {
                tracing::dispatcher::with_default(dispatch, || {
                    barrier.wait();
                    for index in 0..64 {
                        tracing::info!(producer, index, "sample");
                    }
                });
            });
        }
    });
    let before = logging.counts();
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(credentials = "omitted");
        let oversized = "x".repeat(MAX_FIELD_BYTES + 1);
        tracing::info!(detail = oversized.as_str());
        tracing::info!(sequence = 987_u64, run_id = 456_u64);
    });
    let counts = super::close(&logging).await;
    assert_eq!(counts.dropped, before.dropped + 1);
    assert_eq!(counts.oversized, 1);
    let frames = super::records(directory.path());
    assert_eq!(frames.len() as u64 + before.dropped, 4 * 64 + 1);
    let mut previous_us = 0;
    let mut previous_dropped = 0;
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(frame["run_id"], logging.run_id().to_string());
        assert_eq!(frame["sequence"], (index + 1) as u64);
        let elapsed = frame["monotonic_us"].as_u64().unwrap();
        let dropped = frame["dropped"].as_u64().unwrap();
        assert!(elapsed >= previous_us);
        assert!(dropped >= previous_dropped);
        previous_us = elapsed;
        previous_dropped = dropped;
        assert_eq!(frame["io_errors"], 0);
        assert_eq!(frame["overwritten_files"], 0);
    }
    let last = frames.last().unwrap();
    assert_eq!(last["dropped"], counts.dropped);
    assert_eq!(last["oversized"], counts.oversized);
    assert_eq!(last["fields"]["sequence"], 987);
    assert_eq!(last["fields"]["run_id"], 456);
}

struct NeverFormat;

impl fmt::Debug for NeverFormat {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("a diagnostic must not render unrelated fields")
    }
}

#[tokio::test]
async fn observation_targets_retain_only_typed_metrics_and_canonical_correlations() {
    let directory = tempfile::tempdir().unwrap();
    let logging = Logging::open(directory.path(), "info").unwrap();
    let job = "a".repeat(64);
    let key = "b".repeat(64);
    let id = ErrorId::new();
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::info!(target: "weft.ingest", event = "ingest.stage",
            job_id = %job, attempt = Some(2_u64), target_key = Some(key.as_str()),
            phase = 3_i32, stage_state = 1_i32, duration_ms = 15_u64, received_bytes = 512_u64);
        tracing::info!(target: "weft.mount", event = "mount.read",
            error_id = %id, error_code = 4_i32, cleanup_error_code = 8_i32,
            diagnostic_truncated = true, requested_bytes = 256_u64,
            arbitrary = ?NeverFormat, path = "omitted", operation = "omitted",
            detail = 42_u64, "omitted");
        tracing::info!(target: "weft.cache", event = "cache.block",
            block_index = 1_u64, cache_hit = false, first_byte_us = 14_u128, shared = true,
            job_id = "omitted", stage_id = "omitted", target_key = "omitted",
            bytes = b"omitted".as_slice(), duration_ms = ?NeverFormat, elapsed_us = u128::MAX);
    });
    logging.set_filter("off,weft.cache=debug").unwrap();
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::info!(target: "weft.mount", event = "mount.close");
        tracing::debug!(target: "weft.cache", event = "omitted", remote_bytes = 32_u64);
    });
    assert_eq!(super::close(&logging).await, Counts::default());
    let frames = super::records(directory.path());
    assert_eq!(frames.len(), 4);
    assert!(!serde_json::to_string(&frames).unwrap().contains("omitted"));
    assert_eq!(frames[0]["redacted_fields"], 0);
    assert_eq!(frames[1]["redacted_fields"], 5);
    assert_eq!(frames[2]["redacted_fields"], 6);
    assert_eq!(frames[3]["redacted_fields"], 1);

    // The management reader's existing projection ignores the new envelope.
    #[derive(Deserialize)]
    struct Header {
        timestamp_ms: i64,
        level: String,
        target: String,
        fields: serde_json::Map<String, Value>,
    }
    let header: Header = serde_json::from_value(frames[0].clone()).unwrap();
    assert!(header.timestamp_ms > 0);
    assert_eq!(header.level, "INFO");
    assert_eq!(header.target, "weft.ingest");
    assert_eq!(
        Value::Object(header.fields),
        json!({
            "event":"ingest.stage", "job_id":job, "target_key":key, "attempt":2,
            "phase":3, "stage_state":1, "duration_ms":15, "received_bytes":512
        })
    );
    assert_eq!(
        frames[1]["fields"],
        json!({
            "event":"mount.read", "error_id":id.to_string(), "error_code":4, "cleanup_error_code":8,
            "diagnostic_truncated":true, "requested_bytes":256
        })
    );
    assert_eq!(
        frames[2]["fields"],
        json!({
            "event":"cache.block", "block_index":1, "cache_hit":false,
            "first_byte_us":14, "shared":true
        })
    );
    assert_eq!(frames[3]["fields"], json!({"remote_bytes":32}));
}
