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

#[cfg(unix)]
#[tokio::test]
async fn ingest_frames_keep_command_and_stage_correlations_separate_from_the_host() {
    use uuid::Uuid;
    use weft_ingest::jobs::FailureKind;

    let directory = tempfile::tempdir().unwrap();
    let logging = Logging::open(directory.path(), "off,weft.ingest=info").unwrap();
    let job = Uuid::now_v7().to_string();
    let run = Uuid::now_v7();
    let stage = Uuid::now_v7();
    let key = "c".repeat(64);
    let failure = Some(FailureKind::SourceChanged);
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        // Match the producer's display, optional debug, scalar and flag types.
        tracing::info!(target: "weft.ingest", event = "ingest.stage",
            job_id = %job, run_id = %run, sequence = 17_u64, stage_id = %stage,
            attempt = Some(2_u64), target_key = Some(key.as_str()), phase = 4_i32,
            operation = "provider", stage_state = 0_i32, duration_ms = 6_u64,
            received_bytes = 17_u64, source_download_bytes = Some(23_u64),
            failed = true, interrupted = false, skipped = false, unobserved = false,
            failure_kind = failure.as_ref().map(tracing::field::debug));
        tracing::info!(target: "weft.ingest", event = "ingest.stage",
            job_id = %job, run_id = %run, sequence = 18_u64, stage_id = %Uuid::now_v7(),
            operation = "publish", publication_effect = Some("replaced"), ready = Some(true));
        tracing::info!(target: "weft.ingest", event = "ingest.stage",
            job_id = %Uuid::nil(), run_id = %Uuid::nil(), stage_id = "omitted",
            operation = "omitted", publication_effect = "omitted", failure_kind = %"omitted",
            ready = "omitted", failed = "omitted", detail = ?NeverFormat);
        tracing::info!(target: "weft.ingest", event = "ingest.stage",
            job_id = %run.simple(), run_id = %run.simple(), operation = 99_u64,
            handle_id = 4_u64, skipped = true);
    });
    assert_eq!(super::close(&logging).await, Counts::default());
    let frames = super::records(directory.path());
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[0]["sequence"], 1);
    assert_eq!(frames[0]["run_id"], logging.run_id().to_string());
    assert_eq!(frames[0]["redacted_fields"], 0);
    assert_eq!(
        frames[0]["fields"],
        json!({
            "event":"ingest.stage", "job_id":job, "run_id":run.to_string(), "sequence":17,
            "stage_id":stage.to_string(), "attempt":2, "target_key":key, "phase":4,
            "operation":"provider", "stage_state":0, "duration_ms":6, "received_bytes":17,
            "source_download_bytes":23, "failed":true, "interrupted":false, "skipped":false,
            "unobserved":false, "failure_kind":"SourceChanged"
        })
    );
    assert_eq!(frames[1]["redacted_fields"], 0);
    assert_eq!(frames[1]["fields"]["operation"], "publish");
    assert_eq!(frames[1]["fields"]["publication_effect"], "replaced");
    assert_eq!(frames[1]["fields"]["ready"], true);
    assert_eq!(frames[2]["fields"], json!({"event":"ingest.stage"}));
    assert_eq!(frames[2]["redacted_fields"], 9);
    assert_eq!(
        frames[3]["fields"],
        json!({"event":"ingest.stage", "skipped":true})
    );
    assert_eq!(frames[3]["redacted_fields"], 4);
}

#[tokio::test]
async fn mount_read_retains_block_and_reader_measurements_without_file_or_job_identity() {
    #[derive(Debug)]
    enum Code {
        DeadlineExceeded,
        Stale,
    }

    let directory = tempfile::tempdir().unwrap();
    let logging = Logging::open(directory.path(), "off,weft::mount_read=debug").unwrap();
    let reader = 7_u64;
    let read = 1_u64;
    let digest = "d".repeat(64);
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::debug!(target: "weft::mount_read", event = "mount.read.open",
            reader = Some(reader), elapsed_us = 9_u64, outcome = "ok", code = ?None::<Code>);
        tracing::info!(target: "weft::mount_read", event = "mount.read.block",
            reader, read, offset = 4_u64, request_id = 16_u64, block_id = Some(19_u64),
            observers = 2_usize, queue_us = 0_u64, source = Some("remote"),
            phase = Some("cache_write"), outcome = "ok", elapsed_us = 500_u64,
            disk_us = Some(2_u64), identity_us = Some(15_u64), manifest_us = Some(23_u64),
            manifest_rpc = true, page_rpc = false, ticket_rpcs = 2_u8,
            expiry_status = Some(403_u16), page_us = Some(3_u64), ticket_us = Some(17_u64),
            renewal_us = Some(25_u64), headers_us = Some(38_u64), status = Some(206_u16),
            first_byte_us = Some(40_u64), body_us = Some(80_u64), received_bytes = 512_u64,
            verify_us = Some(6_u64), write_us = Some(8_u64));
        tracing::info!(target: "weft::mount_read", event = "mount.read.reply",
            reader, read, offset = 4_u64, writer_backed = false, requested = 20_u32,
            bytes = 0_usize, first = false, age_us = 650_u64, elapsed_us = 600_u64,
            dispatch_us = 11_u64, outcome = "timeout", code = ?Some(Code::DeadlineExceeded));
        tracing::info!(target: "weft::mount_read", event = "mount.read.cancel", reader, read, active = 1_usize);
        tracing::info!(target: "weft::mount_read", event = "mount.read.drain", reader, active = 1_usize);
        tracing::info!(target: "weft::mount_read", event = "mount.read.release",
            reader, reads = 2_u64, active_at_close = 1_usize, lifetime_us = 711_u64,
            drain_us = 8_u64, last_read_to_close_us = Some(11_u64),
            first_reply_us = Some(14_u64), bytes = 28_u64, outcome = "ok");
        tracing::info!(target: "weft::mount_read", event = "mount.read.rejected",
            elapsed_us = 5_u64, outcome = "stale", code = ?Code::Stale);
        tracing::info!(target: "weft::mount_read", event = "omitted", reader,
            source = "omitted", phase = "omitted", outcome = "omitted", code = "Some(omitted)",
            handle_id = 11_u64, job_id = ?NeverFormat, target_key = digest.as_str(),
            run_id = %uuid::Uuid::now_v7(), path = "omitted", bytes = "omitted", "omitted");
    });
    assert_eq!(super::close(&logging).await, Counts::default());
    let frames = super::records(directory.path());
    assert_eq!(frames.len(), 8);
    for frame in &frames[..7] {
        assert_eq!(frame["redacted_fields"], 0);
        assert_eq!(frame["target"], "weft::mount_read");
    }
    assert_eq!(frames[0]["fields"]["code"], "None");
    let block = &frames[1]["fields"];
    assert_eq!(block["reader"], reader);
    assert_eq!(block["source"], "remote");
    assert_eq!(block["phase"], "cache_write");
    assert_eq!(block["block_id"], 19);
    assert_eq!(block["manifest_rpc"], true);
    assert_eq!(block["page_rpc"], false);
    assert_eq!(block["ticket_rpcs"], 2);
    assert_eq!(block["received_bytes"], 512);
    assert_eq!(frames[2]["fields"]["code"], "Some(DeadlineExceeded)");
    assert_eq!(frames[5]["fields"]["active_at_close"], 1);
    assert_eq!(frames[6]["fields"]["code"], "Stale");
    assert_eq!(frames[7]["fields"], json!({"reader":reader}));
    assert_eq!(frames[7]["redacted_fields"], 12);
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
