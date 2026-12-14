//! A closed field set for shared observations. In particular a numeric key
//! must never accept a formatted string, byte slice or error source chain.
use super::Visitor;
use std::fmt;
use tracing::{
    Event,
    field::{Field, Visit},
};

pub(super) fn record(event: &Event<'_>, output: &mut Visitor) -> u64 {
    let target = event.metadata().target();
    if !matches!(target, "weft.ingest" | "weft.mount" | "weft.cache") {
        event.record(output);
        return 0;
    }
    let mut fields = Observation {
        target,
        output,
        redacted: 0,
    };
    event.record(&mut fields);
    fields.redacted
}

struct Observation<'a> {
    target: &'a str,
    output: &'a mut Visitor,
    redacted: u64,
}

fn metric(key: &str) -> bool {
    matches!(
        key,
        "attempt"
            | "phase"
            | "stage_state"
            | "sequence"
            | "stage_sequence"
            | "duration_ms"
            | "duration_us"
            | "elapsed_ms"
            | "elapsed_us"
            | "received_bytes"
            | "source_download_bytes"
            | "expected_bytes"
            | "total_bytes"
            | "operation"
            | "operation_id"
            | "operation_code"
            | "outcome"
            | "result"
            | "error_code"
            | "cleanup_error_code"
            | "errno"
            | "raw_os_error"
            | "http_status"
            | "status"
            | "code"
            | "reason"
            | "retry_attempt"
            | "retry_wait_ms"
            | "count"
            | "active"
            | "pending"
            | "limit"
            | "used"
            | "available"
            | "generation"
            | "session_id"
            | "request_id"
            | "reader_id"
            | "handle_id"
            | "offset"
            | "length"
            | "bytes"
            | "requested_bytes"
            | "returned_bytes"
            | "read_bytes"
            | "remote_bytes"
            | "cache_bytes"
            | "block_index"
            | "block_bytes"
            | "block_count"
            | "cache_hits"
            | "cache_misses"
            | "source"
            | "kind"
            | "wait_us"
            | "queue_us"
            | "slot_wait_us"
            | "open_us"
            | "read_us"
            | "first_byte_us"
            | "verify_us"
            | "write_us"
            | "callback_us"
            | "drain_us"
            | "active_readers"
            | "open_handles"
            | "active_reads"
            | "in_flight"
    )
}

fn identifier(key: &str, value: &str) -> bool {
    match key {
        "job_id" | "target_key" => {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        }
        "error_id" | "stage_id" => uuid::Uuid::try_parse(value).is_ok_and(|id| {
            id.get_variant() == uuid::Variant::RFC4122
                && id.get_version_num() == 7
                && id.to_string() == value
        }),
        _ => false,
    }
}

impl Visit for Observation<'_> {
    // Duration::as_micros and as_millis return u128. Preserve the same
    // integer range as the management projection without wrapping.
    fn record_u128(&mut self, field: &Field, value: u128) {
        if let Ok(value) = u64::try_from(value) {
            self.record_u64(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if metric(field.name()) {
            self.output.record_i64(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if metric(field.name()) {
            self.output.record_u64(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if matches!(
            field.name(),
            "diagnostic_truncated"
                | "retryable"
                | "cache_hit"
                | "shared"
                | "cancelled"
                | "drained"
                | "reused"
                | "success"
        ) {
            self.output.record_bool(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let event = field.name() == "event"
            && matches!(
                (self.target, value),
                ("weft.ingest", "ingest.stage")
                    | (
                        "weft.mount",
                        "mount.open"
                            | "mount.read"
                            | "mount.close"
                            | "mount.drain"
                            | "mount.unmount"
                    )
                    | (
                        "weft.cache",
                        "cache.read" | "cache.block" | "cache.fetch" | "cache.verify"
                    )
            );
        if event || identifier(field.name(), value) {
            self.output.record_str(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_error(&mut self, _: &Field, _: &(dyn std::error::Error + 'static)) {
        self.redacted += 1;
    }

    fn record_bytes(&mut self, _: &Field, _: &[u8]) {
        self.redacted += 1;
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // The ingest producer uses % for its hashed job identity. Avoid
        // formatting messages, errors and any other arbitrary Debug values.
        if matches!(
            field.name(),
            "job_id" | "target_key" | "error_id" | "stage_id"
        ) {
            if let Some(text) = self.output.formatted(format_args!("{value:?}")) {
                self.record_str(field, &text);
            }
        } else {
            self.redacted += 1;
        }
    }
}
