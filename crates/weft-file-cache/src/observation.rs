//! One bounded snapshot per admitted request. Block fields describe the shared
//! job, so count network bytes only once per block_id within a cache instance.
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default)]
pub struct ReadObservation {
    pub request_id: u64,
    /// None for empty requests or work that never acquired a scheduler slot.
    pub block_id: Option<u64>,
    pub observers: usize,
    /// Includes admission and slot wait. Joining an already running job waits zero.
    pub queue_us: u64,
    pub block: BlockObservation,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BlockObservation {
    pub source: Option<&'static str>,
    /// Last phase reached, including when the request failed or was cancelled.
    pub phase: Option<&'static str>,
    pub disk_us: Option<u64>,
    pub identity_us: Option<u64>,
    pub manifest_us: Option<u64>,
    /// Only the owner that actually starts the RPC sets these. Concurrent
    /// waiters can have a nonzero duration without another network request.
    pub manifest_rpc: bool,
    pub page_rpc: bool,
    pub ticket_rpcs: u8,
    pub expiry_status: Option<u16>,
    /// Page and ticket waits overlap. These include coalesced waits and reuse.
    pub page_us: Option<u64>,
    pub ticket_us: Option<u64>,
    pub renewal_us: Option<u64>,
    pub headers_us: Option<u64>,
    pub status: Option<u16>,
    /// Time from sending the successful range request to its first nonempty frame.
    pub first_byte_us: Option<u64>,
    pub body_us: Option<u64>,
    pub received_bytes: u64,
    pub verify_us: Option<u64>,
    pub write_us: Option<u64>,
    pub elapsed_us: u64,
}

pub(crate) fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

pub(crate) async fn timed<T>(elapsed: &mut Option<u64>, work: impl Future<Output = T>) -> T {
    let started = Instant::now();
    let result = work.await;
    *elapsed = Some(micros(started.elapsed()));
    result
}
