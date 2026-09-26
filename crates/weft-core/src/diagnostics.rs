//! Bounded, process-local operation counters. Hosts decide when and where to export them.
//! Counts describe attempts, not durable business state. Dropped futures have an unknown outcome.

use std::sync::atomic::{AtomicU64, Ordering};
use tracing::Instrument;

pub mod file_io;

/// Non-cumulative elapsed-time buckets; the final bucket includes all larger durations.
pub const LATENCY_BOUNDS_MS: [u64; 8] = [1, 5, 20, 100, 500, 2_000, 10_000, u64::MAX];

#[derive(Clone, Copy)]
pub enum Operation {
    ItemBodyEdit,
    ItemBodyImport,
    ItemBodySync,
    FileTransfer,
    JobAttempt,
}

impl Operation {
    const ALL: [Self; 5] = [
        Self::ItemBodyEdit,
        Self::ItemBodyImport,
        Self::ItemBodySync,
        Self::FileTransfer,
        Self::JobAttempt,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::ItemBodyEdit => "item.body.edit",
            Self::ItemBodyImport => "item.body.import",
            Self::ItemBodySync => "item.body.sync",
            Self::FileTransfer => "file.transfer",
            Self::JobAttempt => "job.attempt",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Succeeded,
    Failed,
    Interrupted,
}

struct Meter {
    started: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    interrupted: AtomicU64,
    in_flight: AtomicU64,
    latency: [AtomicU64; 8],
}

impl Meter {
    const fn new() -> Self {
        Self {
            started: AtomicU64::new(0),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            interrupted: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            latency: [const { AtomicU64::new(0) }; 8],
        }
    }
}

static METERS: [Meter; 5] = [const { Meter::new() }; 5];
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// A best-effort concurrent snapshot, aggregated across all owners in this process/realm.
/// No user identifiers become metric labels, and no samples are retained in memory.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OperationSnapshot {
    pub operation: &'static str,
    pub started: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub interrupted: u64,
    pub in_flight: u64,
    pub latency_buckets: [u64; 8],
}

pub fn snapshot() -> Vec<OperationSnapshot> {
    Operation::ALL
        .into_iter()
        .map(|operation| {
            let meter = &METERS[operation as usize];
            OperationSnapshot {
                operation: operation.name(),
                started: meter.started.load(Ordering::Relaxed),
                succeeded: meter.succeeded.load(Ordering::Relaxed),
                failed: meter.failed.load(Ordering::Relaxed),
                interrupted: meter.interrupted.load(Ordering::Relaxed),
                in_flight: meter.in_flight.load(Ordering::Relaxed),
                latency_buckets: std::array::from_fn(|i| meter.latency[i].load(Ordering::Relaxed)),
            }
        })
        .collect()
}

/// Emit a bounded aggregate when requested by a host; this installs no subscriber or timer.
pub fn emit_snapshot() {
    file_io::emit_snapshot();
    for value in snapshot().into_iter().filter(|value| value.started != 0) {
        tracing::info!(
            event = "metrics.operation",
            operation = value.operation,
            started = value.started,
            succeeded = value.succeeded,
            failed = value.failed,
            interrupted = value.interrupted,
            in_flight = value.in_flight,
            bucket_0_1_ms = value.latency_buckets[0],
            bucket_1_5_ms = value.latency_buckets[1],
            bucket_5_20_ms = value.latency_buckets[2],
            bucket_20_100_ms = value.latency_buckets[3],
            bucket_100_500_ms = value.latency_buckets[4],
            bucket_500_2000_ms = value.latency_buckets[5],
            bucket_2000_10000_ms = value.latency_buckets[6],
            bucket_over_10000_ms = value.latency_buckets[7]
        );
    }
}

pub struct Observation {
    meter: &'static Meter,
    operation: Operation,
    id: u64,
    started: web_time::Instant,
    finished: bool,
}

impl Observation {
    pub fn begin(operation: Operation) -> Self {
        Self::start(operation, &METERS[operation as usize])
    }

    fn start(operation: Operation, meter: &'static Meter) -> Self {
        meter.started.fetch_add(1, Ordering::Relaxed);
        meter.in_flight.fetch_add(1, Ordering::Relaxed);
        Self {
            meter,
            operation,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            started: web_time::Instant::now(),
            finished: false,
        }
    }

    pub(crate) fn span(&self) -> tracing::Span {
        tracing::debug_span!(
            "weft.operation",
            operation = self.operation.name(),
            operation_id = self.id
        )
    }

    pub fn finish(mut self, outcome: Outcome) {
        self.record(outcome);
    }

    fn record(&mut self, outcome: Outcome) {
        let elapsed = self.started.elapsed();
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let bucket = LATENCY_BOUNDS_MS
            .iter()
            .position(|limit| elapsed_ms <= *limit)
            .unwrap_or(7);
        let (counter, outcome) = match outcome {
            Outcome::Succeeded => (&self.meter.succeeded, "succeeded"),
            Outcome::Failed => (&self.meter.failed, "failed"),
            Outcome::Interrupted => (&self.meter.interrupted, "interrupted"),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        self.meter.latency[bucket].fetch_add(1, Ordering::Relaxed);
        self.meter.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.finished = true;
        tracing::debug!(
            event = "operation.finished",
            operation = self.operation.name(),
            operation_id = self.id,
            outcome,
            elapsed_ms = elapsed.as_secs_f64() * 1000.0
        );
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.record(Outcome::Interrupted);
        }
    }
}

pub(crate) async fn observe<T, E>(
    operation: Operation,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let observation = Observation::begin(operation);
    let result = future.instrument(observation.span()).await;
    observation.finish(if result.is_ok() {
        Outcome::Succeeded
    } else {
        Outcome::Failed
    });
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_and_completed_attempts_release_resources_once() {
        static METER: Meter = Meter::new();
        let pending = Observation::start(Operation::ItemBodyEdit, &METER);
        assert_eq!(METER.in_flight.load(Ordering::Relaxed), 1);
        drop(pending);
        Observation::start(Operation::ItemBodyEdit, &METER).finish(Outcome::Succeeded);
        Observation::start(Operation::ItemBodyEdit, &METER).finish(Outcome::Failed);
        assert_eq!(METER.started.load(Ordering::Relaxed), 3);
        assert_eq!(METER.in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(METER.succeeded.load(Ordering::Relaxed), 1);
        assert_eq!(METER.failed.load(Ordering::Relaxed), 1);
        assert_eq!(METER.interrupted.load(Ordering::Relaxed), 1);
        assert_eq!(
            METER
                .latency
                .iter()
                .map(|n| n.load(Ordering::Relaxed))
                .sum::<u64>(),
            3
        );
    }
}
