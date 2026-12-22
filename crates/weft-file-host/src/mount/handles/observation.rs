//! The only correlation keys here are process-local counters. Never log native
//! identities, paths, content hashes, or the text of a returned error.
use super::{Error, Result, snapshot, wire};
use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};
use weft_file_cache::{CacheError, ReadObservation};

static NEXT_READER: AtomicU64 = AtomicU64::new(1);

pub(super) fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn failure_code(error: &Error) -> wire::FailureCode {
    let wire::MountError::Failure { code, .. } = snapshot::error(error.clone());
    code
}

fn outcome(error: Option<&Error>) -> &'static str {
    match error {
        None => "ok",
        Some(Error::Cancelled | Error::Cache(CacheError::Cancelled)) => "cancelled",
        Some(Error::Cache(CacheError::Integrity(_))) => "integrity",
        Some(Error::Cache(cache)) if cache.remote_timed_out() => "timeout",
        Some(Error::Cache(cache)) if cache.peer_identity_failure().is_some() => "identity",
        Some(Error::Cache(cache)) if cache.remote_file_denied() => "denied",
        Some(Error::Cache(cache)) if cache.remote_file_missing() => "missing",
        Some(Error::Cache(cache)) if cache.remote_unavailable() => "unavailable",
        Some(Error::Closed | Error::Cache(CacheError::Closed)) => "closed",
        Some(Error::Capacity | Error::Cache(CacheError::Busy)) => "busy",
        Some(Error::Stale) => "stale",
        Some(_) => "failed",
    }
}

// Keep ordinary sequential block traffic out of the default host queue.
macro_rules! sample {
    ($important:expr, $($fields:tt)*) => {
        if $important {
            tracing::info!(target: "weft::mount_read", $($fields)*);
        } else {
            tracing::debug!(target: "weft::mount_read", $($fields)*);
        }
    };
}

pub(super) fn opened(reader: Option<u64>, started: Instant, error: Option<&Error>) {
    let elapsed_us = micros(started.elapsed());
    sample!(error.is_some() || elapsed_us >= 100_000,
        event = "mount.read.open", reader, elapsed_us, outcome = outcome(error), code = ?error.map(failure_code),
    );
}

pub(super) fn rejected(submitted: Instant, error: &Error) {
    tracing::info!(target: "weft::mount_read", event = "mount.read.rejected",
        elapsed_us = micros(submitted.elapsed()), outcome = outcome(Some(error)), code = ?failure_code(error));
}

pub(super) struct Reader {
    pub id: u64,
    writer_backed: bool,
    opened: Instant,
    calls: AtomicU64,
    first_byte_us: AtomicU64,
    last_read_us: AtomicU64,
    delivered: AtomicU64,
}

impl Reader {
    pub fn new(writer_backed: bool) -> Self {
        Self {
            id: NEXT_READER.fetch_add(1, Relaxed),
            writer_backed,
            opened: Instant::now(),
            calls: AtomicU64::new(0),
            first_byte_us: AtomicU64::new(u64::MAX),
            last_read_us: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
        }
    }

    pub fn begin(&self) -> u64 {
        self.calls.fetch_add(1, Relaxed) + 1
    }

    pub fn block(&self, read: u64, offset: u64, report: ReadObservation, error: Option<&Error>) {
        let block = report.block;
        sample!(
            read == 1
                || error.is_some()
                || report.queue_us.saturating_add(block.elapsed_us) >= 100_000,
            event = "mount.read.block",
            reader = self.id,
            read,
            offset,
            request_id = report.request_id,
            block_id = report.block_id,
            observers = report.observers,
            queue_us = report.queue_us,
            source = block.source,
            phase = block.phase,
            outcome = outcome(error),
            elapsed_us = block.elapsed_us,
            disk_us = block.disk_us,
            identity_us = block.identity_us,
            manifest_us = block.manifest_us,
            manifest_rpc = block.manifest_rpc,
            page_rpc = block.page_rpc,
            ticket_rpcs = block.ticket_rpcs,
            expiry_status = block.expiry_status,
            page_us = block.page_us,
            ticket_us = block.ticket_us,
            renewal_us = block.renewal_us,
            headers_us = block.headers_us,
            status = block.status,
            first_byte_us = block.first_byte_us,
            body_us = block.body_us,
            received_bytes = block.received_bytes,
            verify_us = block.verify_us,
            write_us = block.write_us,
        );
    }

    pub fn delivered(
        &self,
        read: u64,
        request: &wire::ReadRequest,
        submitted: Instant,
        started: Instant,
        result: &Result<wire::ReadResult>,
    ) {
        let elapsed_us = micros(submitted.elapsed());
        let dispatch_us = micros(started.saturating_duration_since(submitted));
        let age = micros(self.opened.elapsed());
        let bytes = result.as_ref().map_or(0, |value| value.data.len());
        self.last_read_us.fetch_max(age, Relaxed);
        let first = bytes > 0 && self.first_byte_us.fetch_min(age, Relaxed) == u64::MAX;
        self.delivered.fetch_add(bytes as u64, Relaxed);
        let error = result.as_ref().err();
        sample!(first || error.is_some() || elapsed_us >= 100_000,
            event = "mount.read.reply", reader = self.id, read, offset = request.offset,
            writer_backed = self.writer_backed,
            requested = request.length, bytes, first, age_us = age, elapsed_us, dispatch_us,
            outcome = outcome(error),
            code = ?error.map(failure_code),
        );
    }

    pub fn has_reads(&self) -> bool {
        self.calls.load(Relaxed) != 0
    }

    pub fn released(&self, started: Instant, active: Option<usize>, result: &Result<()>) {
        let age = micros(started.saturating_duration_since(self.opened));
        let last = self.last_read_us.load(Relaxed);
        let first = self.first_byte_us.load(Relaxed);
        let reads = self.calls.load(Relaxed);
        let elapsed_us = micros(started.elapsed());
        sample!(
            reads > 0 || active.is_some_and(|n| n > 0) || result.is_err() || elapsed_us >= 100_000,
            event = "mount.read.release",
            reader = self.id,
            reads,
            writer_backed = self.writer_backed,
            active_at_close = active,
            lifetime_us = micros(self.opened.elapsed()),
            drain_us = elapsed_us,
            last_read_to_close_us = (last > 0 && last <= age).then(|| age - last),
            first_reply_us = (first != u64::MAX).then_some(first),
            bytes = self.delivered.load(Relaxed),
            outcome = outcome(result.as_ref().err()),
            code = ?result.as_ref().err().map(failure_code),
        );
    }
}
