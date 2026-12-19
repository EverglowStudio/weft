use crate::{
    Error, protocol,
    slots::{FileSlotCoordinator, FileSlotStatus},
};
use connectrpc::client::CallOptions;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{fs::PermissionsExt, process::ExitStatusExt},
    },
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::{Semaphore, oneshot, watch},
};
use tokio_util::task::TaskTracker;
use weft_plugin_sdk::{
    CacheStats, CancellationToken, Empty, Hello, MAX_QUEUED, Manifest, PLUGIN_SLOTS_ENV,
    PROTOCOL_VERSION, ProviderCapacity, UnixClient,
};

mod capacity;
mod shared_capacity;
pub use capacity::{ProcessCapacity, ProcessReservation};
pub use shared_capacity::{CapacityHolder, ExternalSlotGuard, HolderCounts, SharedCapacityLedger};

pub const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_REGISTERED: usize = 64;

/// Bounded, site-agnostic runtime cache statistics observed from a plugin process
/// instance. Absent (`None` on `PluginHandle::cache_stats`) when the plugin never
/// reported cache statistics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedCacheStats {
    pub instance_id: String,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub cold_rebuilds: u64,
    pub cache_entries: u64,
    pub cache_bytes: u64,
    pub sample_revision: u64,
}

/// Environment inheritance is deliberately explicit. The host always sets
/// WEFT_PLUGIN_SOCKET, WEFT_PLUGIN_PROTOCOL_VERSION, WEFT_PLUGIN_SLOTS and its descriptor locator
/// after these entries. Registration owns the optional native descriptor.
pub struct Executable {
    pub path: PathBuf,
    pub args: Vec<OsString>,
    pub env: BTreeMap<OsString, OsString>,
    pub cwd: Option<PathBuf>,
    /// A CLOEXEC descriptor above stdio, consumed by the original spawn. The child
    /// receives the same open file description; stdin/stdout/stderr stay unchanged.
    pub inherited_fd: Option<OwnedFd>,
}
impl Executable {
    pub const INHERITED_FD_ENV: &'static str = "WEFT_PLUGIN_INHERITED_FD";

    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            inherited_fd: None,
        }
    }

    /// Consume the descriptor actually inherited from `weft-plugin-host`, then make later exec
    /// inheritance explicit again. A locator without a live inherited fd is rejected.
    ///
    /// # Safety
    /// Call exactly once in the freshly exec'd worker, before creating other fd
    /// owners. The locator must come from `weft-plugin-host` and no Rust owner may already own
    /// that descriptor. This transfers its unique ownership into the returned fd.
    pub unsafe fn take_inherited_fd() -> std::io::Result<OwnedFd> {
        let raw: i32 = std::env::var(Self::INHERITED_FD_ENV)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|raw| *raw > 2)
            .ok_or_else(|| std::io::Error::other("missing inherited plugin descriptor"))?;
        // SAFETY: scalar fcntl checks liveness; ownership is established by the
        // entry-point contract above, not inferred from an arbitrary integer.
        let flags = unsafe { nix::libc::fcntl(raw, nix::libc::F_GETFD) };
        if flags < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if flags & nix::libc::FD_CLOEXEC != 0 {
            return Err(std::io::Error::other(
                "descriptor was not inherited by the plugin worker",
            ));
        }
        // SAFETY: the fresh entry point transfers this descriptor exactly once.
        let descriptor = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: the local OwnedFd keeps raw valid. This changes only this child's
        // descriptor flag, never the shared OFD lock or a descriptor in the parent.
        if unsafe { nix::libc::fcntl(raw, nix::libc::F_SETFD, flags | nix::libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(descriptor)
    }
}
pub enum Endpoint {
    Executable(Executable),
    /// An explicitly managed development server. The host closes its own calls
    /// and connection, but neither kills nor sends Shutdown to this process.
    DevelopmentSocket(PathBuf),
}
pub struct Registration {
    pub plugin_id: String,
    pub artifact: String,
    pub endpoint: Endpoint,
    pub startup_timeout: Duration,
    pub shutdown_timeout: Duration,
}
impl Registration {
    pub fn executable(
        plugin_id: impl Into<String>,
        artifact: impl Into<String>,
        path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            artifact: artifact.into(),
            endpoint: Endpoint::Executable(Executable::new(path)),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct ExitReport {
    /// None for a development endpoint, whose process is not owned by the host.
    pub status: Option<ExitStatus>,
    pub forced: bool,
}

pub(crate) struct Scheduler {
    capacity: ProviderCapacity,
    pub file_slots: Arc<FileSlotCoordinator>,
    pub listings: Arc<Semaphore>,
    pub queue: Arc<Semaphore>,
    pub listing_queue: Arc<Semaphore>,
}
struct Registered {
    plugin_id: String,
    artifact: String,
    executor: Option<String>,
    shutdown_timeout: Duration,
    runtime: Arc<Runtime>,
    retiring: bool,
}
impl Registered {
    fn matches_version(&self, artifact: &str, executor: Option<&str>) -> bool {
        self.artifact == artifact && self.executor.as_deref() == executor
    }
}
// The supervisor is the sole publisher of this reservation's exit result.
// Holding a strong Arc to Registry (never Host) ensures Host::drop stops plugins
// while keeping the shared holder lock and reconciliation active until the final
// plugin is reaped.
struct Supervisor {
    runtime: Arc<Runtime>,
    done: watch::Sender<Option<Result<ExitReport, Error>>>,
    registry: Arc<Mutex<Registry>>,
}
struct SharedBudget {
    ledger: SharedCapacityLedger,
    holder_id: String,
    incarnation_id: String,
    holder: Option<CapacityHolder>,
}
impl SharedBudget {
    fn new(ledger: SharedCapacityLedger, holder_id: String) -> Self {
        Self {
            ledger,
            holder_id,
            incarnation_id: shared_capacity::generate_incarnation_id(),
            holder: None,
        }
    }

    fn sync(&mut self, counts: HolderCounts) -> Result<(), Error> {
        if let Some(holder) = &self.holder {
            return holder.sync(counts);
        }
        if counts.total() == 0 {
            return Ok(());
        }
        let holder = self
            .ledger
            .register_holder_with_incarnation(&self.holder_id, &self.incarnation_id)?;
        if let Err(error) = holder.sync(counts) {
            let _ = holder.remove();
            return Err(error);
        }
        self.holder = Some(holder);
        Ok(())
    }

    fn remove(&mut self) -> std::io::Result<()> {
        if let Some(holder) = self.holder.take() {
            holder.remove()?;
        }
        Ok(())
    }
}
struct Registry {
    closing: bool,
    next_plugin_key: u64,
    reserved: usize,
    // Reaped failures remain addressable by remove and close until retired.
    plugins: Vec<Registered>,
    shared: Option<SharedBudget>,
}
impl Registry {
    // Cancelled starts and removals remain joinable by close and count against
    // the process bound until the supervisor publishes its one terminal result.
    fn discard_reaped(&mut self) {
        self.plugins
            .retain(|p| !p.retiring || p.runtime.occupies_slot());
    }

    fn forget(&mut self, runtime: &Arc<Runtime>) {
        self.plugins.retain(|p| !Arc::ptr_eq(&p.runtime, runtime));
    }

    fn reserve(
        &mut self,
        registration: &Registration,
        executor: Option<&str>,
        scheduler: &Arc<Scheduler>,
        reservation: Option<&mut usize>,
        registry_ref: &Arc<Mutex<Registry>>,
    ) -> Result<Supervisor, Error> {
        let from_reservation = reservation.is_some();
        self.claim_process(reservation)?;
        // All versions and executors of a provider share both admission lanes.
        let (plugin_key, listings) = match self
            .plugins
            .iter()
            .find(|p| p.plugin_id == registration.plugin_id)
        {
            Some(p) => (p.runtime.plugin_key, p.runtime.listings.clone()),
            None => {
                let key = self.next_plugin_key;
                self.next_plugin_key += 1;
                (
                    key,
                    Arc::new(Semaphore::new(scheduler.capacity.per_provider())),
                )
            }
        };
        let (done_tx, done) = watch::channel(None);
        let runtime = Arc::new(Runtime {
            gate: Mutex::new(false),
            stop: CancellationToken::new(),
            force_after_grace: CancellationToken::new(),
            tracker: TaskTracker::new(),
            client: Mutex::new(None),
            manifest: OnceLock::new(),
            listings,
            scheduler: scheduler.clone(),
            plugin_key,
            failure: Mutex::new(None),
            cache_stats: Mutex::new(None),
            slot_occupied: AtomicBool::new(true),
            done,
        });
        self.plugins.push(Registered {
            plugin_id: registration.plugin_id.clone(),
            artifact: registration.artifact.clone(),
            executor: executor.map(str::to_owned),
            shutdown_timeout: registration.shutdown_timeout,
            runtime: runtime.clone(),
            retiring: false,
        });
        if from_reservation {
            let _ = self.sync_shared();
        }
        Ok(Supervisor {
            runtime,
            done: done_tx,
            registry: registry_ref.clone(),
        })
    }
}
pub struct Host {
    registry: Arc<Mutex<Registry>>,
    scheduler: Arc<Scheduler>,
}
#[derive(Clone)]
pub struct PluginHandle {
    pub(crate) runtime: Arc<Runtime>,
    // The registry and supervisor own the runtime but never borrow the plugin.
    pub(crate) holders: Arc<()>,
}
pub(crate) struct Runtime {
    pub gate: Mutex<bool>,
    pub stop: CancellationToken,
    force_after_grace: CancellationToken,
    pub tracker: TaskTracker,
    client: Mutex<Option<Arc<UnixClient>>>,
    pub manifest: OnceLock<Manifest>,
    pub listings: Arc<Semaphore>,
    pub scheduler: Arc<Scheduler>,
    pub plugin_key: u64,
    failure: Mutex<Option<Error>>,
    cache_stats: Mutex<Option<ObservedCacheStats>>,
    slot_occupied: AtomicBool,
    done: watch::Receiver<Option<Result<ExitReport, Error>>>,
}

#[derive(Clone, Copy)]
enum Stop {
    Unload,
    Remove,
    Abort,
}

impl Runtime {
    // Cleared by the supervisor after reaping the child and closing the socket
    // directory, right before reconciling shared capacity and publishing `done`.
    fn occupies_slot(&self) -> bool {
        self.slot_occupied.load(Ordering::Acquire)
    }

    fn stop(&self, reason: Stop) {
        let was_closing =
            std::mem::replace(&mut *self.gate.lock().expect("plugin admission lock"), true);
        // An explicit removal or close can drain a stalled unload. A failure
        // during graceful cleanup must not implicitly grant permission to kill.
        if matches!(reason, Stop::Remove) || (!was_closing && matches!(reason, Stop::Abort)) {
            self.force_after_grace.cancel();
        }
        self.stop.cancel();
        self.tracker.close();
    }
    pub fn fail(&self, error: Error) {
        retain_failure(
            &mut self.failure.lock().expect("plugin failure lock"),
            error,
        );
        self.stop(Stop::Abort);
    }
    pub fn stopped_error(&self) -> Error {
        self.failure
            .lock()
            .expect("plugin failure lock")
            .clone()
            .unwrap_or(Error::Closed)
    }
    pub fn failure(&self) -> Option<Error> {
        self.failure.lock().expect("plugin failure lock").clone()
    }
    pub fn cache_stats(&self) -> Option<ObservedCacheStats> {
        self.cache_stats
            .lock()
            .expect("plugin cache stats lock")
            .clone()
    }
    pub(crate) fn observe_cache_stats(&self, instance_id: &str, stats: &CacheStats) -> bool {
        let Some(manifest) = self.manifest.get() else {
            return false;
        };
        if manifest.instance_id != instance_id {
            return false;
        }
        let (accepted, log) = {
            let mut saved = self.cache_stats.lock().expect("plugin cache stats lock");
            observe_cache_stats_into(&mut saved, instance_id, stats)
        };
        // Emit tracing events strictly after releasing the cache_stats mutex so
        // synchronous subscribers calling `PluginHandle::cache_stats()` cannot deadlock.
        if let Some(log) = log {
            emit_cache_stats_log(&manifest.plugin_id, log);
        }
        accepted
    }
    pub fn client(&self) -> Result<Arc<UnixClient>, Error> {
        self.client
            .lock()
            .expect("plugin transport lock")
            .clone()
            .ok_or_else(|| self.stopped_error())
    }
    pub(crate) async fn wait(&self) -> Result<ExitReport, Error> {
        let mut done = self.done.clone();
        loop {
            if let Some(value) = done.borrow_and_update().clone() {
                return value;
            }
            done.changed().await.map_err(|_| Error::WorkerStopped)?;
        }
    }
}
// Calls and the process waiter can finish in either order. A protocol violation
// outranks an unexpected exit, which outranks errors from the broken connection.
fn retain_failure(saved: &mut Option<Error>, error: Error) {
    let replace = match (saved.as_ref(), &error) {
        (None, _) => true,
        (Some(previous), Error::Crashed(status)) => !status.success() && !previous.is_protocol(),
        (Some(Error::Crashed(_)), _) => error.is_protocol(),
        _ => false,
    };
    if replace {
        *saved = Some(error);
    }
}

enum CacheStatsLog {
    Updated(ObservedCacheStats),
    Regressed { instance_id: String },
}

fn is_canonical_nonnil_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    let mut nonzero = false;
    for (idx, &b) in bytes.iter().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if b != b'-' {
                return false;
            }
        } else if matches!(b, b'0'..=b'9' | b'a'..=b'f') {
            if b != b'0' {
                nonzero = true;
            }
        } else {
            return false;
        }
    }
    nonzero
}

fn sha256_hex(input: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((input.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(input);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(delta);
        }
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for word in h {
        for byte in word.to_be_bytes() {
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

fn sanitize_instance_id_for_log(instance_id: &str) -> std::borrow::Cow<'_, str> {
    if is_canonical_nonnil_uuid(instance_id) {
        std::borrow::Cow::Borrowed(instance_id)
    } else {
        std::borrow::Cow::Owned(format!("sha256:{}", sha256_hex(instance_id.as_bytes())))
    }
}

fn emit_cache_stats_log(plugin_id: &str, log: CacheStatsLog) {
    match log {
        CacheStatsLog::Updated(observed) => {
            let instance_id = sanitize_instance_id_for_log(&observed.instance_id);
            tracing::debug!(
                target: "weft.plugin_host",
                event = "plugin.cache_stats",
                plugin_id = %plugin_id,
                instance_id = %instance_id,
                sample_revision = observed.sample_revision,
                cache_hits = observed.cache_hits,
                cache_misses = observed.cache_misses,
                cache_evictions = observed.cache_evictions,
                cold_rebuilds = observed.cold_rebuilds,
                cache_entries = observed.cache_entries,
                cache_bytes = observed.cache_bytes,
            );
        }
        CacheStatsLog::Regressed { instance_id } => {
            let instance_id = sanitize_instance_id_for_log(&instance_id);
            tracing::warn!(
                target: "weft.plugin_host",
                event = "plugin.cache_stats.regressed",
                plugin_id = %plugin_id,
                instance_id = %instance_id,
            );
        }
    }
}

// Cumulative counters must never regress within a single process instance, and
// sample_revision orders concurrent gauge snapshots so delayed frames cannot
// overwrite newer cache_entries/cache_bytes values. A fresh Runtime/instance_id
// naturally starts unobserved (`None`) and resets.
fn observe_cache_stats_into(
    saved: &mut Option<ObservedCacheStats>,
    instance_id: &str,
    stats: &CacheStats,
) -> (bool, Option<CacheStatsLog>) {
    if let Some(previous) = saved.as_ref()
        && previous.instance_id == instance_id
    {
        if previous.sample_revision != 0 && stats.sample_revision <= previous.sample_revision {
            return (false, None);
        }
        if stats.cache_hits < previous.cache_hits
            || stats.cache_misses < previous.cache_misses
            || stats.cache_evictions < previous.cache_evictions
            || stats.cold_rebuilds < previous.cold_rebuilds
        {
            return (
                false,
                Some(CacheStatsLog::Regressed {
                    instance_id: instance_id.to_owned(),
                }),
            );
        }
    }
    let observed = ObservedCacheStats {
        instance_id: instance_id.to_owned(),
        cache_hits: stats.cache_hits,
        cache_misses: stats.cache_misses,
        cache_evictions: stats.cache_evictions,
        cold_rebuilds: stats.cold_rebuilds,
        cache_entries: stats.cache_entries,
        cache_bytes: stats.cache_bytes,
        sample_revision: stats.sample_revision,
    };
    let counters_changed = saved.as_ref().is_none_or(|prev| {
        prev.instance_id != observed.instance_id
            || prev.cache_hits != observed.cache_hits
            || prev.cache_misses != observed.cache_misses
            || prev.cache_evictions != observed.cache_evictions
            || prev.cold_rebuilds != observed.cold_rebuilds
            || prev.cache_entries != observed.cache_entries
            || prev.cache_bytes != observed.cache_bytes
    });
    *saved = Some(observed.clone());
    (
        true,
        counters_changed.then_some(CacheStatsLog::Updated(observed)),
    )
}

impl Default for Host {
    fn default() -> Self {
        Self::new()
    }
}
impl Host {
    pub fn new() -> Self {
        Self::with_capacity(ProviderCapacity::default())
    }
    pub fn with_capacity(capacity: ProviderCapacity) -> Self {
        Self::build(capacity, None)
    }

    /// Create a host backed by a cross-process [`SharedCapacityLedger`] under
    /// `holder_id`. All reservations, registrations and exits are coordinated
    /// atomically against the ledger's global slot limit.
    pub fn with_shared_capacity(
        capacity: ProviderCapacity,
        ledger: SharedCapacityLedger,
        holder_id: String,
    ) -> Self {
        Self::build(capacity, Some(SharedBudget::new(ledger, holder_id)))
    }

    fn build(capacity: ProviderCapacity, shared: Option<SharedBudget>) -> Self {
        Self {
            registry: Arc::new(Mutex::new(Registry {
                closing: false,
                next_plugin_key: 1,
                reserved: 0,
                plugins: Vec::new(),
                shared,
            })),
            scheduler: Arc::new(Scheduler {
                capacity,
                file_slots: Arc::new(FileSlotCoordinator::new(
                    capacity.global(),
                    capacity.per_provider(),
                )),
                listings: Arc::new(Semaphore::new(capacity.global())),
                queue: Arc::new(Semaphore::new(MAX_QUEUED)),
                listing_queue: Arc::new(Semaphore::new(MAX_QUEUED)),
            }),
        }
    }

    /// The admission limits shared by this host and its owned plugin processes.
    pub fn capacity(&self) -> ProviderCapacity {
        self.scheduler.capacity
    }

    /// Live active and queued counts for this host's shared file slot coordinator.
    pub fn file_slot_status(&self) -> watch::Receiver<FileSlotStatus> {
        self.scheduler.file_slots.subscribe()
    }

    /// Register the only process for this plugin ID, rejecting any existing version.
    pub async fn register(&self, registration: Registration) -> Result<PluginHandle, Error> {
        self.register_inner(registration, false, None, None).await
    }

    /// Register an artifact in the non-executor namespace.
    /// The handle is bound to this process and is returned only after handshake.
    pub async fn register_version(
        &self,
        registration: Registration,
    ) -> Result<PluginHandle, Error> {
        self.register_inner(registration, true, None, None).await
    }

    /// Register one process per (executor, plugin ID, artifact). The executor
    /// identifies a local registration and never changes the handshake identity.
    pub async fn register_executor(
        &self,
        executor: &str,
        registration: Registration,
    ) -> Result<PluginHandle, Error> {
        self.register_inner(registration, true, Some(executor), None)
            .await
    }

    async fn register_inner(
        &self,
        registration: Registration,
        allow_versions: bool,
        executor: Option<&str>,
        reservation: Option<&mut usize>,
    ) -> Result<PluginHandle, Error> {
        if executor.is_some_and(|id| id.is_empty() || id.len() > 256) {
            return Err(Error::Invalid("invalid executor identity"));
        }
        if registration.plugin_id.is_empty()
            || registration.plugin_id.len() > 256
            || registration.artifact.is_empty()
            || registration.artifact.len() > 256
            || registration.startup_timeout.is_zero()
            || registration.shutdown_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(registration.startup_timeout)
                .is_none()
            || tokio::time::Instant::now()
                .checked_add(registration.shutdown_timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid registration identity or timeout"));
        }
        let supervisor = loop {
            let retiring = {
                let mut registry = self.registry.lock().expect("plugin registry lock");
                if registry.closing {
                    return Err(Error::Closed);
                }
                registry.discard_reaped();
                let mut conflicts = registry.plugins.iter().filter(|p| {
                    p.plugin_id == registration.plugin_id
                        && (!allow_versions || p.matches_version(&registration.artifact, executor))
                });
                if conflicts.clone().any(|p| !p.retiring) {
                    return Err(Error::Invalid(
                        "plugin is already registered; remove it before replacement",
                    ));
                }
                match conflicts.next() {
                    None => {
                        break registry.reserve(
                            &registration,
                            executor,
                            &self.scheduler,
                            reservation,
                            &self.registry,
                        )?;
                    }
                    Some(p) => p.runtime.clone(),
                }
            };
            // Join a cancelled startup or an in-flight removal before reusing its slot.
            let _ = self.wait_for_removal(&retiring).await;
        };
        let runtime = supervisor.runtime.clone();
        let (ready_tx, ready) = oneshot::channel();
        tokio::spawn(supervise(supervisor, registration, ready_tx));
        // Cancelling registration still terminates and reaps its spawned child.
        let mut guard = RegisterGuard {
            host: self,
            pending: Some(runtime.clone()),
        };
        let startup = ready.await.unwrap_or(Err(Error::WorkerStopped));
        match startup {
            Ok(()) if !runtime.stop.is_cancelled() => {
                guard.pending.take();
                Ok(PluginHandle {
                    runtime,
                    holders: Arc::new(()),
                })
            }
            other => {
                let error = other.err().unwrap_or_else(|| runtime.stopped_error());
                runtime.stop(Stop::Abort);
                let _ = self.wait_for_removal(&runtime).await;
                guard.pending.take();
                Err(error)
            }
        }
    }

    /// Remove the only registered process. Ambiguous IDs leave all processes running.
    pub async fn remove(&self, plugin_id: &str) -> Result<ExitReport, Error> {
        self.remove_inner(plugin_id, None, None, Stop::Remove).await
    }

    /// Stop and reap the non-executor registration of the selected artifact.
    pub async fn remove_version(
        &self,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<ExitReport, Error> {
        self.remove_inner(plugin_id, Some(artifact), None, Stop::Remove)
            .await
    }

    /// Stop and reap only this executor's process for the selected artifact.
    pub async fn remove_executor(
        &self,
        executor: &str,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<ExitReport, Error> {
        self.remove_inner(plugin_id, Some(artifact), Some(executor), Stop::Remove)
            .await
    }

    /// Request graceful shutdown of an idle version. A timeout only ends this
    /// wait. The supervisor retains the slot until the process is reaped.
    pub async fn unload_version(
        &self,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<ExitReport, Error> {
        self.remove_inner(plugin_id, Some(artifact), None, Stop::Unload)
            .await
    }

    /// Gracefully unload only the named executor's instance of this version.
    pub async fn unload_executor(
        &self,
        executor: &str,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<ExitReport, Error> {
        self.remove_inner(plugin_id, Some(artifact), Some(executor), Stop::Unload)
            .await
    }

    async fn remove_inner(
        &self,
        plugin_id: &str,
        artifact: Option<&str>,
        executor: Option<&str>,
        reason: Stop,
    ) -> Result<ExitReport, Error> {
        let (runtime, timeout) = {
            let mut registry = self.registry.lock().expect("plugin registry lock");
            registry.discard_reaped();
            let mut matches = registry.plugins.iter_mut().filter(|p| {
                p.plugin_id == plugin_id && artifact.is_none_or(|a| p.matches_version(a, executor))
            });
            let plugin = matches
                .next()
                .ok_or(Error::Invalid("plugin is not registered"))?;
            if matches.next().is_some() {
                return Err(Error::Invalid(
                    "multiple plugin processes; specify the version or executor",
                ));
            }
            // Removal is committed even if the caller drops the wait for reaping.
            plugin.retiring = true;
            let runtime = plugin.runtime.clone();
            let timeout = plugin.shutdown_timeout;
            let _ = registry.sync_shared();
            (runtime, timeout)
        };
        runtime.stop(reason);
        let wait = self.wait_for_removal(&runtime);
        if matches!(reason, Stop::Unload) {
            tokio::time::timeout(timeout, wait)
                .await
                .map_err(|_| Error::Timeout)?
        } else {
            wait.await
        }
    }

    async fn wait_for_removal(&self, runtime: &Arc<Runtime>) -> Result<ExitReport, Error> {
        let result = runtime.wait().await;
        let mut registry = self.registry.lock().expect("plugin registry lock");
        registry.forget(runtime);
        let _ = registry.sync_shared();
        result
    }
    /// Idempotent and cancellation-safe: every caller waits for process reaping,
    /// operation cleanup and socket-directory removal. Failures remain sticky.
    pub async fn close(&self) -> Result<(), Error> {
        let plugins = {
            let mut registry = self.registry.lock().expect("plugin registry lock");
            registry.closing = true;
            let plugins: Vec<_> = registry.plugins.iter().map(|p| p.runtime.clone()).collect();
            for plugin in &plugins {
                plugin.stop(Stop::Remove);
            }
            let _ = registry.sync_shared();
            plugins
        };
        let mut failure = None;
        for plugin in plugins {
            if let Err(error) = plugin.wait().await {
                failure.get_or_insert(error);
            }
        }
        let shared_result = {
            let mut registry = self.registry.lock().expect("plugin registry lock");
            registry.sync_shared()
        };
        if let Err(error) = shared_result {
            failure.get_or_insert(error);
        }
        failure.map_or(Ok(()), Err)
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        let mut registry = self.registry.lock().expect("plugin registry lock");
        registry.closing = true;
        for plugin in &registry.plugins {
            plugin.runtime.stop(Stop::Remove);
        }
        let _ = registry.sync_shared();
    }
}
struct RegisterGuard<'a> {
    host: &'a Host,
    pending: Option<Arc<Runtime>>,
}
impl Drop for RegisterGuard<'_> {
    fn drop(&mut self) {
        if let Some(runtime) = &self.pending {
            runtime.stop(Stop::Abort);
            let mut registry = self.host.registry.lock().expect("plugin registry lock");
            if let Some(p) = registry
                .plugins
                .iter_mut()
                .find(|p| Arc::ptr_eq(&p.runtime, runtime))
            {
                p.retiring = true;
            }
            let _ = registry.sync_shared();
        }
    }
}
impl PluginHandle {
    /// Link a newly handshaken replacement to the same version's borrowers.
    /// A client can outlive the old process while committing a database receipt.
    pub fn inherit_borrows(&mut self, previous: &Self) -> Result<(), Error> {
        if self.manifest().plugin_id != previous.manifest().plugin_id
            || self.manifest().artifact != previous.manifest().artifact
            || !self.is_exclusively_held()
            || !previous.is_stopped()
        {
            return Err(Error::Identity);
        }
        self.holders = previous.holders.clone();
        Ok(())
    }

    /// True when this is the only handle and no calls or stream deliveries remain.
    /// Callers must prevent new borrows from this check through removal.
    pub fn is_exclusively_held(&self) -> bool {
        Arc::strong_count(&self.holders) == 1 && self.runtime.tracker.is_empty()
    }

    pub fn manifest(&self) -> &Manifest {
        self.runtime
            .manifest
            .get()
            .expect("registered plugin manifest")
    }
    /// Whether this plugin instance has been stopped (closed, crashed, or quarantined).
    pub fn is_stopped(&self) -> bool {
        self.runtime.stop.is_cancelled()
    }
    /// Cloned sticky terminal failure for this plugin instance, if any.
    pub fn failure(&self) -> Option<Error> {
        self.runtime.failure()
    }
    /// Latest validated runtime cache statistics observed from this plugin instance,
    /// or `None` when the plugin has never reported cache statistics.
    pub fn cache_stats(&self) -> Option<ObservedCacheStats> {
        self.runtime.cache_stats()
    }
    pub async fn close(&self) -> Result<ExitReport, Error> {
        self.runtime.stop(Stop::Remove);
        self.runtime.wait().await
    }
    pub async fn wait_exit(&self) -> Result<ExitReport, Error> {
        self.runtime.wait().await
    }
}

async fn handshake(
    runtime: &Runtime,
    path: &std::path::Path,
    registration: &Registration,
) -> Result<(), Error> {
    let client = loop {
        match weft_plugin_sdk::connect(path).await {
            Ok(client) => break client,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let manifest = client
        .handshake_with_options(
            Hello {
                protocol_version: PROTOCOL_VERSION,
                ..Default::default()
            },
            CallOptions::default().with_timeout(registration.startup_timeout),
        )
        .await?
        .into_owned();
    weft_plugin_sdk::check_manifest(&manifest).map_err(protocol)?;
    if manifest.plugin_id != registration.plugin_id || manifest.artifact != registration.artifact {
        return Err(Error::Identity);
    }
    let _ = runtime.manifest.set(manifest);
    *runtime.client.lock().expect("plugin transport lock") = Some(Arc::new(client));
    Ok(())
}

fn sync_registry_shared(registry: &Arc<Mutex<Registry>>) {
    let mut registry = registry.lock().expect("plugin registry lock");
    let _ = registry.sync_shared();
}

async fn supervise(
    Supervisor {
        runtime,
        done,
        registry,
    }: Supervisor,
    mut registration: Registration,
    ready: oneshot::Sender<Result<(), Error>>,
) {
    let mut child = None;
    let mut directory = None;
    let prepared = prepare(
        &mut registration,
        runtime.scheduler.capacity,
        &mut child,
        &mut directory,
    );
    let startup = match prepared {
        Err(error) => Err(error),
        Ok(path) => tokio::select! {
            biased;
            _ = runtime.stop.cancelled() => Err(Error::Closed),
            status = wait_child(&mut child) => Err(status.map(Error::Crashed).unwrap_or_else(|error| error)),
            result = tokio::time::timeout(registration.startup_timeout, handshake(&runtime, &path, &registration)) => result.unwrap_or(Err(Error::Timeout)),
        },
    };
    let started = startup.is_ok();
    if let Err(error) = &startup {
        runtime.fail(error.clone());
    }
    sync_registry_shared(&registry);
    let _ = ready.send(startup);
    let mut status = None;
    if started {
        tokio::select! {
            biased;
            _ = runtime.stop.cancelled() => {},
            result = wait_child(&mut child) => match result {
                Ok(value) => { status = Some(value); runtime.fail(Error::Crashed(value)); }
                Err(error) => runtime.fail(error),
            }
        }
        sync_registry_shared(&registry);
    }
    // Calls cancel their exact leases before transport and process cleanup.
    runtime.tracker.wait().await;
    let result = reap(
        &mut child,
        status,
        request_shutdown(runtime.client().ok()),
        registration.shutdown_timeout,
        &runtime.force_after_grace,
    )
    .await;
    // Failed preparation may still own an unconsumed descriptor. Close it before
    // publishing the terminal result, including while Host/PluginHandle stay alive.
    drop(registration);
    // Releasing the final transport handle closes Connect's bounded worker.
    runtime.client.lock().expect("plugin transport lock").take();
    if let Err(error) = &result {
        runtime.fail(error.clone());
    }
    if let Ok(report) = &result
        && !report.forced
        && let Some(status) = report.status
        && !status.success()
    {
        // Shutdown may make the SDK exit with its retained cleanup failure.
        // That later exit must not replace the cause already saved by a call.
        runtime
            .failure
            .lock()
            .expect("plugin failure lock")
            .get_or_insert(Error::Crashed(status));
    }
    if let Some(directory) = directory
        && let Err(error) = directory.close()
    {
        runtime.fail(error.into());
    }
    let failure = runtime.failure.lock().expect("plugin failure lock").clone();
    runtime.slot_occupied.store(false, Ordering::Release);
    sync_registry_shared(&registry);
    done.send_replace(Some(match failure {
        Some(error) => Err(error),
        None => result,
    }));
}

fn prepare(
    registration: &mut Registration,
    capacity: ProviderCapacity,
    child: &mut Option<Child>,
    directory: &mut Option<tempfile::TempDir>,
) -> Result<PathBuf, Error> {
    match &mut registration.endpoint {
        Endpoint::DevelopmentSocket(path) => Ok(path.clone()),
        Endpoint::Executable(executable) => {
            let dir = tempfile::Builder::new()
                .prefix("wp-")
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()?;
            let path = dir.path().join("rpc.sock");
            let mut command = Command::new(&executable.path);
            command
                .args(&executable.args)
                .env_clear()
                .envs(&executable.env)
                .env_remove(Executable::INHERITED_FD_ENV)
                .env("WEFT_PLUGIN_SOCKET", &path)
                .env("WEFT_PLUGIN_PROTOCOL_VERSION", PROTOCOL_VERSION.to_string())
                .env(PLUGIN_SLOTS_ENV, capacity.per_provider().to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            if let Some(cwd) = &executable.cwd {
                command.current_dir(cwd);
            }
            if let Some(inherited) = executable.inherited_fd.take() {
                let raw = inherited.as_raw_fd();
                // SAFETY: OwnedFd owns raw. Require CLOEXEC at the parent boundary
                // so unrelated concurrent execs cannot inherit this capability.
                let flags = unsafe { nix::libc::fcntl(raw, nix::libc::F_GETFD) };
                if raw <= 2 || flags < 0 || flags & nix::libc::FD_CLOEXEC == 0 {
                    return Err(Error::Invalid(
                        "inherited descriptor must be CLOEXEC and above stdio",
                    ));
                }
                command.env(Executable::INHERITED_FD_ENV, raw.to_string());
                // SAFETY: the closure owns the descriptor before fork and only
                // calls fcntl/errno after fork. No allocation, mutex or lock-mode
                // change occurs. Only this child's CLOEXEC flag is cleared.
                unsafe {
                    command.pre_exec(move || {
                        let raw = inherited.as_raw_fd();
                        let flags = nix::libc::fcntl(raw, nix::libc::F_GETFD);
                        if flags < 0
                            || nix::libc::fcntl(
                                raw,
                                nix::libc::F_SETFD,
                                flags & !nix::libc::FD_CLOEXEC,
                            ) < 0
                        {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
            *child = Some(command.spawn()?);
            // The exec'd child now holds the descriptor; do not retain a parent
            // duplicate in the supervisor or in a completed registration.
            drop(command);
            *directory = Some(dir);
            Ok(path)
        }
    }
}
async fn wait_child(child: &mut Option<Child>) -> Result<ExitStatus, Error> {
    match child {
        Some(child) => child.wait().await.map_err(Into::into),
        None => std::future::pending().await,
    }
}
async fn request_shutdown(client: Option<Arc<UnixClient>>) -> bool {
    let Some(client) = client else {
        return false;
    };
    match tokio::time::timeout(
        CONTROL_TIMEOUT,
        client.shutdown_with_options(
            Empty::default(),
            CallOptions::default().with_timeout(CONTROL_TIMEOUT),
        ),
    )
    .await
    {
        Ok(Ok(_)) => true,
        // Connect attaches response headers to the SDK's retained cleanup
        // error. A disconnected socket and a local deadline have no response.
        Ok(Err(error)) => !error.response_headers().is_empty(),
        Err(_) => false,
    }
}

async fn reap(
    child: &mut Option<Child>,
    status: Option<ExitStatus>,
    shutdown: impl Future<Output = bool>,
    grace: Duration,
    force_after_grace: &CancellationToken,
) -> Result<ExitReport, Error> {
    let Some(child) = child.as_mut() else {
        return Ok(ExitReport {
            status: None,
            forced: false,
        });
    };
    let (status, shutdown_replied) = if let Some(status) = status.or(child.try_wait()?) {
        (status, false)
    } else {
        // The socket can close before waitpid can observe the child's exit.
        // A reply, including an SDK error, identifies a handled Shutdown.
        let replied = shutdown.await;
        tokio::select! {
            biased;
            result = child.wait() => (result?, replied),
            _ = async {
                tokio::time::sleep(grace).await;
                force_after_grace.cancelled().await;
            } => {
                // Always wait, including when signalling the child fails.
                let kill = child.start_kill();
                let status = child.wait().await;
                kill?;
                let status = status?;
                if status.signal() == Some(nix::libc::SIGKILL) {
                    return Ok(ExitReport {
                        status: Some(status),
                        forced: true,
                    });
                }
                // A natural exit can win the race with the grace-period kill.
                (status, replied)
            }
        }
    };
    if !status.success() && !shutdown_replied {
        return Err(Error::Crashed(status));
    }
    Ok(ExitReport {
        status: Some(status),
        forced: false,
    })
}

#[cfg(test)]
mod versions;

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::{ConnectError, Invocation};

    #[tokio::test]
    async fn transport_cleanup_before_waitpid_preserves_the_real_crash_status() {
        let socket_dir = tempfile::tempdir().unwrap();
        let path = socket_dir.path().join("rpc.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (client, peer) = tokio::join!(weft_plugin_sdk::connect(path), listener.accept());
        let client = Arc::new(client.unwrap());
        drop(peer.unwrap());
        drop(listener);

        let mut child = Command::new("/bin/sh")
            .args(["-c", "read gate; exit 73"])
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        // Holding the pipe open keeps the process alive through try_wait and
        // the failed Shutdown, independently of the OS's socket/reap ordering.
        let exit_gate = child.stdin.take().unwrap();
        let cause = client.open(Default::default()).await.unwrap_err();
        let cleanup = client.cancel(Invocation::default()).await.unwrap_err();
        let mut failure = Some(Error::CallCleanup {
            cause: Arc::new(cause.into()),
            cleanup: Arc::new(cleanup.into()),
        });
        let shutdown = async {
            let replied = request_shutdown(Some(client)).await;
            drop(exit_gate);
            replied
        };
        let crash = reap(
            &mut Some(child),
            None,
            shutdown,
            Duration::from_secs(5),
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
        retain_failure(&mut failure, crash);
        assert!(matches!(failure, Some(Error::Crashed(status)) if status.code() == Some(73)));
    }

    #[test]
    fn protocol_failure_survives_either_order_of_call_completion_and_process_exit() {
        let protocol = Error::CallCleanup {
            cause: Arc::new(protocol(ConnectError::data_loss("invalid response"))),
            cleanup: Arc::new(Error::Closed),
        };
        let crash = Error::Crashed(ExitStatus::from_raw(73 << 8));
        for (first, second) in [(protocol.clone(), crash.clone()), (crash, protocol)] {
            let mut failure = Some(first);
            retain_failure(&mut failure, second);
            assert!(matches!(failure, Some(Error::CallCleanup { .. })));
        }
    }

    #[test]
    fn control_timeout_is_five_seconds() {
        assert_eq!(CONTROL_TIMEOUT, Duration::from_secs(5));
    }

    #[test]
    fn cache_stats_validation_enforces_revision_order_monotonic_counters_and_instance_reset() {
        let mut saved: Option<ObservedCacheStats> = None;
        assert!(saved.is_none());

        let first = CacheStats {
            cache_hits: 4,
            cache_misses: 2,
            cache_evictions: 1,
            cold_rebuilds: 0,
            cache_entries: 3,
            cache_bytes: 300,
            sample_revision: 2,
            ..Default::default()
        };
        let (ok, log) = observe_cache_stats_into(&mut saved, "inst-1", &first);
        assert!(ok && matches!(log, Some(CacheStatsLog::Updated(_))));
        assert_eq!(
            saved,
            Some(ObservedCacheStats {
                instance_id: "inst-1".into(),
                cache_hits: 4,
                cache_misses: 2,
                cache_evictions: 1,
                cold_rebuilds: 0,
                cache_entries: 3,
                cache_bytes: 300,
                sample_revision: 2,
            })
        );

        // Newer revision with equal cumulative counters and lower gauges (entries/bytes shrank) succeeds.
        let newer_gauge = CacheStats {
            cache_entries: 1,
            cache_bytes: 100,
            sample_revision: 3,
            ..first.clone()
        };
        let (ok, log) = observe_cache_stats_into(&mut saved, "inst-1", &newer_gauge);
        assert!(ok && matches!(log, Some(CacheStatsLog::Updated(_))));
        assert_eq!(saved.as_ref().unwrap().cache_entries, 1);
        assert_eq!(saved.as_ref().unwrap().cache_bytes, 100);
        assert_eq!(saved.as_ref().unwrap().sample_revision, 3);

        // Delayed concurrent frame with older sample_revision (equal cumulative counters, older
        // larger gauges) MUST NOT overwrite the newer gauges!
        let delayed = CacheStats {
            cache_entries: 4,
            cache_bytes: 400,
            sample_revision: 2,
            ..first.clone()
        };
        let (ok, log) = observe_cache_stats_into(&mut saved, "inst-1", &delayed);
        assert!(!ok && log.is_none());
        assert_eq!(saved.as_ref().unwrap().cache_entries, 1);
        assert_eq!(saved.as_ref().unwrap().cache_bytes, 100);
        assert_eq!(saved.as_ref().unwrap().sample_revision, 3);

        // Monotonic cumulative counters with newer sample_revision succeed.
        let monotonic = CacheStats {
            cache_hits: 5,
            cache_misses: 2,
            cache_evictions: 2,
            cold_rebuilds: 1,
            cache_entries: 2,
            cache_bytes: 200,
            sample_revision: 4,
            ..Default::default()
        };
        let (ok, _) = observe_cache_stats_into(&mut saved, "inst-1", &monotonic);
        assert!(ok);

        // Regressing any cumulative counter at a newer sample_revision is rejected and warns.
        for (idx, regressed) in [
            CacheStats {
                cache_hits: 4,
                sample_revision: 5,
                ..monotonic.clone()
            },
            CacheStats {
                cache_misses: 1,
                sample_revision: 6,
                ..monotonic.clone()
            },
            CacheStats {
                cache_evictions: 1,
                sample_revision: 7,
                ..monotonic.clone()
            },
            CacheStats {
                cold_rebuilds: 0,
                sample_revision: 8,
                ..monotonic.clone()
            },
        ]
        .into_iter()
        .enumerate()
        {
            let (ok, log) = observe_cache_stats_into(&mut saved, "inst-1", &regressed);
            assert!(
                !ok && matches!(log, Some(CacheStatsLog::Regressed { .. })),
                "case {idx}"
            );
            assert_eq!(saved.as_ref().unwrap().cache_hits, 5);
            assert_eq!(saved.as_ref().unwrap().cache_misses, 2);
            assert_eq!(saved.as_ref().unwrap().cache_evictions, 2);
            assert_eq!(saved.as_ref().unwrap().cold_rebuilds, 1);
        }

        // A new instance_id naturally resets cumulative counters and sample_revision.
        let restarted = CacheStats {
            cache_hits: 0,
            cache_misses: 1,
            cache_evictions: 0,
            cold_rebuilds: 0,
            cache_entries: 1,
            cache_bytes: 100,
            sample_revision: 1,
            ..Default::default()
        };
        let (ok, _) = observe_cache_stats_into(&mut saved, "inst-2", &restarted);
        assert!(ok);
        assert_eq!(saved.as_ref().unwrap().instance_id, "inst-2");
        assert_eq!(saved.as_ref().unwrap().sample_revision, 1);
    }

    #[test]
    fn cache_stats_tracing_sanitizes_non_uuid_instance_id_and_releases_mutex_before_emit() {
        use std::collections::BTreeMap as StdBTreeMap;
        use tracing::field::{Field, Visit};
        use tracing::subscriber::Interest;
        use tracing::{Event, Metadata, Subscriber};

        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let uuid = "0195823d-1b12-7c90-a555-000000000001";
        assert_eq!(sanitize_instance_id_for_log(uuid).as_ref(), uuid);
        let secret_instance = "https://private.invalid/token=secret-instance-value";
        let sanitized = sanitize_instance_id_for_log(secret_instance);
        assert!(sanitized.starts_with("sha256:"));
        assert!(!sanitized.contains("private.invalid"));
        assert!(!sanitized.contains("secret"));

        let host = Host::new();
        let (_, done) = watch::channel(None);
        let runtime = Arc::new(Runtime {
            gate: Mutex::new(false),
            stop: CancellationToken::new(),
            force_after_grace: CancellationToken::new(),
            tracker: TaskTracker::new(),
            client: Mutex::new(None),
            manifest: OnceLock::new(),
            listings: Arc::new(Semaphore::new(1)),
            scheduler: host.scheduler.clone(),
            plugin_key: 1,
            failure: Mutex::new(None),
            cache_stats: Mutex::new(None),
            slot_occupied: AtomicBool::new(true),
            done,
        });
        runtime
            .manifest
            .set(Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: "fixture".into(),
                artifact: "v1".into(),
                capabilities: vec!["read".into()],
                instance_id: secret_instance.into(),
                ..Default::default()
            })
            .unwrap();
        let handle = PluginHandle {
            runtime: runtime.clone(),
            holders: Arc::new(()),
        };

        #[derive(Default)]
        struct Fields(StdBTreeMap<String, String>);
        impl Visit for Fields {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().to_owned(), format!("{value:?}"));
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                self.0.insert(field.name().to_owned(), value.to_owned());
            }
            fn record_u64(&mut self, field: &Field, value: u64) {
                self.0.insert(field.name().to_owned(), value.to_string());
            }
        }
        struct ReentrantSubscriber {
            handle: PluginHandle,
            events: Arc<Mutex<Vec<StdBTreeMap<String, String>>>>,
        }
        impl Subscriber for ReentrantSubscriber {
            fn enabled(&self, meta: &Metadata<'_>) -> bool {
                meta.target() == "weft.plugin_host"
            }
            fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
                if meta.target() == "weft.plugin_host" {
                    Interest::always()
                } else {
                    Interest::never()
                }
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &Event<'_>) {
                // Re-entering PluginHandle::cache_stats() synchronously inside the
                // tracing subscriber must never deadlock.
                let observed = self.handle.cache_stats();
                assert!(observed.is_some());
                let mut fields = Fields::default();
                event.record(&mut fields);
                self.events.lock().unwrap().push(fields.0);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = ReentrantSubscriber {
            handle: handle.clone(),
            events: events.clone(),
        };
        tracing::subscriber::with_default(subscriber, || {
            assert!(runtime.observe_cache_stats(
                secret_instance,
                &CacheStats {
                    cache_hits: 5,
                    sample_revision: 1,
                    ..Default::default()
                }
            ));
            assert!(!runtime.observe_cache_stats(
                secret_instance,
                &CacheStats {
                    cache_hits: 2,
                    sample_revision: 2,
                    ..Default::default()
                }
            ));
        });

        let recorded = events.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        for fields in recorded.iter() {
            let logged_id = fields.get("instance_id").expect("instance_id logged");
            assert_eq!(logged_id, sanitized.as_ref());
            assert!(!logged_id.contains("private.invalid"));
        }
    }
}
