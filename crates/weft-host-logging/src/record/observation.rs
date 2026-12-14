//! A closed field set for shared observations. In particular a numeric key
//! must never accept a formatted string, byte slice or error source chain.
use super::Visitor;
use std::fmt;
use tracing::{
    Event,
    field::{Field, Visit},
};

const INGEST: &str = "weft.ingest";
const MOUNT_READ: &str = "weft::mount_read";

pub(super) fn record(event: &Event<'_>, output: &mut Visitor) -> u64 {
    let target = event.metadata().target();
    if !matches!(target, INGEST | MOUNT_READ | "weft.mount" | "weft.cache") {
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

fn metric(target: &str, key: &str) -> bool {
    if target == INGEST {
        return matches!(
            key,
            "attempt"
                | "phase"
                | "stage_state"
                | "sequence"
                | "duration_ms"
                | "received_bytes"
                | "source_download_bytes"
                | "error_code"
                | "cleanup_error_code"
                | "errno"
                | "http_status"
        );
    }
    if target == MOUNT_READ {
        return matches!(
            key,
            "reader"
                | "read"
                | "reads"
                | "active"
                | "active_at_close"
                | "request_id"
                | "block_id"
                | "observers"
                | "offset"
                | "requested"
                | "bytes"
                | "received_bytes"
                | "status"
                | "expiry_status"
                | "ticket_rpcs"
                | "elapsed_us"
                | "queue_us"
                | "disk_us"
                | "identity_us"
                | "manifest_us"
                | "page_us"
                | "ticket_us"
                | "renewal_us"
                | "headers_us"
                | "first_byte_us"
                | "body_us"
                | "verify_us"
                | "write_us"
                | "age_us"
                | "dispatch_us"
                | "lifetime_us"
                | "drain_us"
                | "last_read_to_close_us"
                | "first_reply_us"
        );
    }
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

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn identifier(target: &str, key: &str, value: &str) -> bool {
    match key {
        // RunTrace retains canonical command UUIDs and hashes other job keys.
        "job_id" if target == INGEST => {
            digest(value)
                || uuid::Uuid::try_parse(value)
                    .is_ok_and(|id| !id.is_nil() && id.to_string() == value)
        }
        "job_id" | "target_key" => digest(value),
        "run_id" if target != INGEST => false,
        "run_id" | "error_id" | "stage_id" => uuid::Uuid::try_parse(value).is_ok_and(|id| {
            id.get_variant() == uuid::Variant::RFC4122
                && id.get_version_num() == 7
                && id.to_string() == value
        }),
        _ => false,
    }
}

fn ingest_label(key: &str, value: &str) -> bool {
    match key {
        "event" => value == "ingest.stage",
        "operation" => matches!(
            value,
            "queue"
                | "admission"
                | "claim"
                | "context"
                | "replay"
                | "withdraw"
                | "placement"
                | "discover"
                | "file_retry"
                | "exclude"
                | "publish"
                | "cleanup"
                | "resolve"
                | "release"
                | "ready_lookup"
                | "ready_open"
                | "ready_reuse"
                | "recover"
                | "stage_write"
                | "read_admission"
                | "prefetch"
                | "transfer"
                | "rpc_drain"
                | "verify"
                | "discard"
                | "flush"
                | "prepare"
                | "seal"
                | "finalize_sync"
                | "provider"
        ),
        "failure_kind" => matches!(
            value,
            "Authentication"
                | "Route"
                | "Provider"
                | "Protocol"
                | "SourceChanged"
                | "Disk"
                | "Database"
                | "Item"
                | "Capacity"
                | "Worker"
        ),
        "publication_effect" => matches!(value, "created" | "updated" | "replaced" | "unchanged"),
        _ => false,
    }
}

fn mount_label(key: &str, value: &str) -> bool {
    match key {
        "event" => matches!(
            value,
            "mount.read.open"
                | "mount.read.rejected"
                | "mount.read.block"
                | "mount.read.reply"
                | "mount.read.release"
                | "mount.read.cancel"
                | "mount.read.drain"
        ),
        "source" => matches!(value, "local" | "cache" | "remote"),
        "phase" => matches!(
            value,
            "local_read"
                | "cache_lookup"
                | "cache_write"
                | "identity"
                | "manifest"
                | "page_ticket"
                | "page"
                | "ticket"
                | "range_headers"
                | "ticket_renewal"
                | "range_body"
                | "verify"
        ),
        "outcome" => matches!(
            value,
            "ok" | "cancelled"
                | "integrity"
                | "timeout"
                | "identity"
                | "missing"
                | "unavailable"
                | "closed"
                | "busy"
                | "stale"
                | "failed"
        ),
        // Rejections carry FailureCode. Open/reply carry Option<FailureCode>.
        "code" => {
            let code = value
                .strip_prefix("Some(")
                .and_then(|s| s.strip_suffix(')'))
                .unwrap_or(value);
            value == "None"
                || matches!(
                    code,
                    "InvalidArgument"
                        | "NotFound"
                        | "AlreadyExists"
                        | "NotDirectory"
                        | "IsDirectory"
                        | "NotEmpty"
                        | "PermissionDenied"
                        | "NoAttribute"
                        | "TooLarge"
                        | "NoSpace"
                        | "Capacity"
                        | "Conflict"
                        | "Stale"
                        | "Closed"
                        | "Unavailable"
                        | "DeadlineExceeded"
                        | "ReplyLost"
                        | "Io"
                        | "Internal"
                        | "Unsupported"
                        | "NameTooLong"
                        | "InvalidDirectoryCookie"
                )
        }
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
        if metric(self.target, field.name()) {
            self.output.record_i64(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if metric(self.target, field.name()) {
            self.output.record_u64(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        let allowed = match self.target {
            MOUNT_READ => matches!(
                field.name(),
                "manifest_rpc" | "page_rpc" | "writer_backed" | "first"
            ),
            INGEST => matches!(
                field.name(),
                "failed"
                    | "interrupted"
                    | "skipped"
                    | "unobserved"
                    | "ready"
                    | "diagnostic_truncated"
            ),
            _ => matches!(
                field.name(),
                "diagnostic_truncated"
                    | "retryable"
                    | "cache_hit"
                    | "shared"
                    | "cancelled"
                    | "drained"
                    | "reused"
                    | "success"
            ),
        };
        if allowed {
            self.output.record_bool(field, value);
        } else {
            self.redacted += 1;
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let key = field.name();
        let allowed = match self.target {
            // No job, target, native handle, or file identity crosses this boundary.
            MOUNT_READ => mount_label(key, value),
            INGEST => ingest_label(key, value) || identifier(INGEST, key, value),
            "weft.mount" if key == "event" => matches!(
                value,
                "mount.open" | "mount.read" | "mount.close" | "mount.drain" | "mount.unmount"
            ),
            "weft.cache" if key == "event" => matches!(
                value,
                "cache.read" | "cache.block" | "cache.fetch" | "cache.verify"
            ),
            _ => identifier(self.target, key, value),
        };
        if allowed {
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
        // Validate the bounded display of IDs and enum variants against
        // the same closed sets as borrowed text. Never format other fields.
        let allowed = match self.target {
            MOUNT_READ => field.name() == "code",
            INGEST if matches!(field.name(), "run_id" | "failure_kind") => true,
            _ => matches!(
                field.name(),
                "job_id" | "target_key" | "error_id" | "stage_id"
            ),
        };
        if allowed {
            if let Some(text) = self.output.formatted(format_args!("{value:?}")) {
                self.record_str(field, &text);
            }
        } else {
            self.redacted += 1;
        }
    }
}
