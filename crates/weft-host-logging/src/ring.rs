//! Bounded, WASM-safe client diagnostic ring buffer and `tracing_subscriber::Layer`.
//!
//! Designed to capture `rust_state::breadcrumb` and allowlisted product targets
//! in memory on both native and `wasm32-unknown-unknown` without filesystem I/O,
//! `std::time::Instant`, or secret payload retention. Producers and export handles
//! are bound to an explicit authorization generation so `revoke()` invalidates
//! in-flight writes and pre-revoke exports fail closed (R13).

use crate::MAX_FIELD_BYTES;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{Arc, Mutex},
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context};

/// Default maximum number of buffered client log entries.
pub const DEFAULT_RING_MAX_ENTRIES: usize = 4096;
/// Default UTF-8 byte budget on native hosts (4 MiB).
pub const DEFAULT_NATIVE_RING_BYTES: usize = 4 * 1024 * 1024;
/// Default UTF-8 byte budget on `wasm32-unknown-unknown` hosts (1 MiB).
pub const DEFAULT_WASM_RING_BYTES: usize = 1024 * 1024;
/// Maximum number of fields admitted in one ring entry (matches `record::MAX_FIELDS`).
pub const MAX_FIELDS: usize = 32;
/// Maximum UTF-8 byte length of a target name.
const MAX_TARGET_BYTES: usize = 256;
/// Maximum UTF-8 byte length of a field key.
const MAX_KEY_BYTES: usize = 128;

/// Explicit restricted field names rejected before formatting across both
/// `EventLayer` and `ClientLogRingLayer`.
pub(crate) const RESTRICTED_FIELDS: &[&str] = &[
    "context",
    "opaque_context",
    "provider_context",
    "credentials",
    "password",
    "authorization",
    "cookie",
    "set_cookie",
    "token",
    "access_token",
    "refresh_token",
    "secret",
    "private_key",
    "database_url",
    "request",
    "response",
];

fn is_restricted_field(name: &str) -> bool {
    RESTRICTED_FIELDS
        .iter()
        .any(|restricted| name.eq_ignore_ascii_case(restricted))
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

fn default_clock_ms() -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }
    #[cfg(target_arch = "wasm32")]
    {
        0
    }
}

/// Structured, payload-free log entry suitable for conversion to `BundleLogEntry`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientLogEntry {
    pub timestamp_ms: u64,
    pub level: String,
    pub target: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
}

impl ClientLogEntry {
    fn utf8_bytes(&self) -> usize {
        self.level
            .len()
            .saturating_add(self.target.len())
            .saturating_add(self.message.len())
            .saturating_add(self.fields.iter().fold(0usize, |acc, (k, v)| {
                acc.saturating_add(k.len()).saturating_add(v.len())
            }))
    }
}

/// Point-in-time inspection snapshot of [`ClientLogRing`].
/// Intentionally omits `Serialize` so pre-revoke snapshots cannot bypass
/// [`ClientLogExport`] authorization-generation validation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientLogSnapshot {
    pub entries: Vec<ClientLogEntry>,
    pub bytes: usize,
    pub dropped: u64,
    pub rejected: u64,
    pub revoked_generation: u64,
    pub auth_generation: u64,
    pub authorized: bool,
}

/// Authorization-bound export handle captured from [`ClientLogRing::export`].
/// Every extraction validates that the ring is still authorized on the exact
/// same `auth_generation` captured when this handle was created (R13).
#[derive(Clone, Debug)]
pub struct ClientLogExport {
    ring: ClientLogRing,
    auth_generation: u64,
    snapshot: ClientLogSnapshot,
}

impl ClientLogExport {
    pub fn auth_generation(&self) -> u64 {
        self.auth_generation
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        self.ring.validate_generation(self.auth_generation)
    }

    pub fn with_validated_snapshot<T>(
        &self,
        f: impl FnOnce(&ClientLogSnapshot) -> T,
    ) -> Result<T, &'static str> {
        let guard = self.ring.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.authorized || guard.auth_generation != self.auth_generation {
            return Err("client_log_ring.revoked");
        }
        Ok(f(&self.snapshot))
    }

    pub fn into_snapshot(self) -> Result<ClientLogSnapshot, &'static str> {
        self.validate()?;
        Ok(self.snapshot)
    }
}

struct RingInner {
    max_entries: usize,
    max_bytes: usize,
    bytes: usize,
    dropped: u64,
    rejected: u64,
    revoked_generation: u64,
    auth_generation: u64,
    authorized: bool,
    entries: VecDeque<ClientLogEntry>,
}

/// Bounded, thread-safe, WASM-safe in-memory client diagnostic ring buffer.
#[derive(Clone)]
pub struct ClientLogRing {
    inner: Arc<Mutex<RingInner>>,
    clock_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl fmt::Debug for ClientLogRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("ClientLogRing")
            .field("entries", &guard.entries.len())
            .field("bytes", &guard.bytes)
            .field("max_entries", &guard.max_entries)
            .field("max_bytes", &guard.max_bytes)
            .field("dropped", &guard.dropped)
            .field("rejected", &guard.rejected)
            .field("revoked_generation", &guard.revoked_generation)
            .field("auth_generation", &guard.auth_generation)
            .field("authorized", &guard.authorized)
            .finish()
    }
}

impl Default for ClientLogRing {
    fn default() -> Self {
        Self::default_for_platform()
    }
}

impl ClientLogRing {
    /// Construct an authorized ring buffer bounded by both entry count and UTF-8 byte budget.
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self::with_clock(max_entries, max_bytes, default_clock_ms)
    }

    /// Construct a ring buffer with the platform default byte budget (4 MiB native / 1 MiB WASM).
    pub fn default_for_platform() -> Self {
        #[cfg(target_arch = "wasm32")]
        let max_bytes = DEFAULT_WASM_RING_BYTES;
        #[cfg(not(target_arch = "wasm32"))]
        let max_bytes = DEFAULT_NATIVE_RING_BYTES;
        Self::new(DEFAULT_RING_MAX_ENTRIES, max_bytes)
    }

    /// Construct a ring buffer using an explicit timestamp provider (useful on WASM & in tests).
    pub fn with_clock(
        max_entries: usize,
        max_bytes: usize,
        clock_ms: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RingInner {
                max_entries,
                max_bytes,
                bytes: 0,
                dropped: 0,
                rejected: 0,
                revoked_generation: 0,
                auth_generation: 1,
                authorized: true,
                entries: VecDeque::new(),
            })),
            clock_ms: Arc::new(clock_ms),
        }
    }

    pub fn now_ms(&self) -> u64 {
        (self.clock_ms)()
    }

    pub fn is_authorized(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .authorized
    }

    pub fn auth_generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .auth_generation
    }

    /// Capture the current active authorization generation before formatting or sampling clocks.
    pub fn capture_authorization(&self) -> Option<u64> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.authorized.then_some(guard.auth_generation)
    }

    pub fn validate_generation(&self, expected_generation: u64) -> Result<(), &'static str> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.authorized && guard.auth_generation == expected_generation {
            Ok(())
        } else {
            Err("client_log_ring.revoked")
        }
    }

    pub fn record_rejected(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.authorized {
            guard.rejected = guard.rejected.saturating_add(1);
        }
    }

    fn record_rejected_authorized(&self, expected_generation: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.authorized && guard.auth_generation == expected_generation {
            guard.rejected = guard.rejected.saturating_add(1);
        }
    }

    /// Push a structured entry under the ring's current authorization generation.
    /// Returns `false` if revoked or rejected.
    pub fn push(&self, entry: ClientLogEntry) -> bool {
        let Some(auth_generation) = self.capture_authorization() else {
            return false;
        };
        self.push_authorized(auth_generation, entry)
    }

    /// Push a structured entry only if the ring is still authorized on `expected_generation`.
    /// Stale writes from pre-revoke producers are silently dropped without mutating counters.
    pub fn push_authorized(&self, expected_generation: u64, mut entry: ClientLogEntry) -> bool {
        if entry.fields.len() > MAX_FIELDS
            || entry.target.len() > MAX_TARGET_BYTES
            || entry
                .fields
                .keys()
                .any(|key| key.len() > MAX_KEY_BYTES || is_restricted_field(key))
        {
            self.record_rejected_authorized(expected_generation);
            return false;
        }
        entry.level = truncate_utf8(&entry.level, 16);
        entry.target = truncate_utf8(&entry.target, MAX_TARGET_BYTES);
        entry.message = truncate_utf8(&entry.message, MAX_FIELD_BYTES);
        for value in entry.fields.values_mut() {
            if value.len() > MAX_FIELD_BYTES {
                *value = truncate_utf8(value, MAX_FIELD_BYTES);
            }
        }
        let entry_bytes = entry.utf8_bytes();

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.authorized || guard.auth_generation != expected_generation {
            return false;
        }
        if guard.max_entries == 0 || entry_bytes > guard.max_bytes {
            guard.dropped = guard.dropped.saturating_add(1);
            return false;
        }
        while guard.entries.len() >= guard.max_entries
            || guard.bytes.saturating_add(entry_bytes) > guard.max_bytes
        {
            let Some(evicted) = guard.entries.pop_front() else {
                break;
            };
            guard.bytes = guard.bytes.saturating_sub(evicted.utf8_bytes());
            guard.dropped = guard.dropped.saturating_add(1);
        }
        guard.bytes = guard.bytes.saturating_add(entry_bytes);
        guard.entries.push_back(entry);
        true
    }

    /// Convenience helper capturing authorization before sampling the clock.
    pub fn push_event(
        &self,
        level: &str,
        target: &str,
        message: impl Into<String>,
        fields: BTreeMap<String, String>,
    ) {
        let Some(auth_generation) = self.capture_authorization() else {
            return;
        };
        let timestamp_ms = self.now_ms();
        let _ = self.push_authorized(
            auth_generation,
            ClientLogEntry {
                timestamp_ms,
                level: level.to_owned(),
                target: target.to_owned(),
                message: message.into(),
                fields,
            },
        );
    }

    /// Capture an immutable point-in-time inspection snapshot.
    pub fn snapshot(&self) -> ClientLogSnapshot {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        ClientLogSnapshot {
            entries: guard.entries.iter().cloned().collect(),
            bytes: guard.bytes,
            dropped: guard.dropped,
            rejected: guard.rejected,
            revoked_generation: guard.revoked_generation,
            auth_generation: guard.auth_generation,
            authorized: guard.authorized,
        }
    }

    /// Capture an authorization-bound export handle; returns `None` while revoked.
    pub fn export(&self) -> Option<ClientLogExport> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.authorized {
            return None;
        }
        let auth_generation = guard.auth_generation;
        let snapshot = ClientLogSnapshot {
            entries: guard.entries.iter().cloned().collect(),
            bytes: guard.bytes,
            dropped: guard.dropped,
            rejected: guard.rejected,
            revoked_generation: guard.revoked_generation,
            auth_generation,
            authorized: true,
        };
        Some(ClientLogExport {
            ring: self.clone(),
            auth_generation,
            snapshot,
        })
    }

    /// Create a layer permanently pinned to the current authorization generation.
    /// After `revoke()`, that layer remains disabled even if the ring is later reauthorized.
    pub fn bind_layer(&self) -> Option<ClientLogRingLayer> {
        let auth_generation = self.capture_authorization()?;
        Some(ClientLogRingLayer::new(self.clone()).with_bound_generation(auth_generation))
    }

    /// Remove all buffered entries without advancing the revocation generation.
    pub fn clear(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.entries.clear();
        guard.bytes = 0;
    }

    /// Immediately wipe all buffered entries and counters, disable collection, and
    /// advance both `revoked_generation` and `auth_generation` (R13). Producers remain
    /// disabled until [`Self::reauthorize`] is called explicitly.
    pub fn revoke(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.entries.clear();
        guard.bytes = 0;
        guard.dropped = 0;
        guard.rejected = 0;
        guard.authorized = false;
        guard.revoked_generation = guard.revoked_generation.saturating_add(1);
        guard.auth_generation = guard.auth_generation.saturating_add(1);
    }

    /// Explicitly re-enable collection under a brand-new authorization generation.
    /// Pre-revoke export handles and generation-bound layers stay permanently invalid.
    pub fn reauthorize(&self) -> u64 {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.authorized {
            guard.authorized = true;
            guard.auth_generation = guard.auth_generation.saturating_add(1);
        }
        guard.auth_generation
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).bytes
    }

    pub fn dropped(&self) -> u64 {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).dropped
    }

    pub fn rejected(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .rejected
    }

    pub fn revoked_generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .revoked_generation
    }
}

/// `tracing_subscriber::Layer` forwarding `rust_state::breadcrumb` and allowlisted
/// target events into a bounded [`ClientLogRing`].
#[derive(Clone)]
pub struct ClientLogRingLayer {
    ring: ClientLogRing,
    bound_generation: Option<u64>,
    allow_all_targets: bool,
    allowed_prefixes: Vec<String>,
}

impl ClientLogRingLayer {
    /// Construct a layer capturing `rust_state::breadcrumb`, `weft`, `trove`, and `aster`.
    pub fn new(ring: ClientLogRing) -> Self {
        Self {
            ring,
            bound_generation: None,
            allow_all_targets: false,
            allowed_prefixes: vec![
                "rust_state::breadcrumb".to_owned(),
                "weft".to_owned(),
                "trove".to_owned(),
                "aster".to_owned(),
            ],
        }
    }

    /// Pin this layer permanently to a single authorization generation.
    pub fn with_bound_generation(mut self, generation: u64) -> Self {
        self.bound_generation = Some(generation);
        self
    }

    pub fn allow_target_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.allowed_prefixes.push(prefix.into());
        self
    }

    pub fn allow_all_targets(mut self) -> Self {
        self.allow_all_targets = true;
        self
    }

    pub fn ring(&self) -> &ClientLogRing {
        &self.ring
    }

    fn target_allowed(&self, target: &str) -> bool {
        self.allow_all_targets
            || self
                .allowed_prefixes
                .iter()
                .any(|prefix| target.starts_with(prefix.as_str()))
    }
}

struct BoundedText {
    text: String,
}

impl BoundedText {
    fn new() -> Self {
        Self {
            text: String::new(),
        }
    }

    fn push_capped(&mut self, value: &str) {
        let remaining = MAX_FIELD_BYTES.saturating_sub(self.text.len());
        if remaining == 0 {
            return;
        }
        if value.len() <= remaining {
            self.text.push_str(value);
        } else {
            let mut end = remaining;
            while end > 0 && !value.is_char_boundary(end) {
                end -= 1;
            }
            self.text.push_str(&value[..end]);
        }
    }
}

impl fmt::Write for BoundedText {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.push_capped(s);
        if self.text.len() >= MAX_FIELD_BYTES {
            Err(fmt::Error)
        } else {
            Ok(())
        }
    }
}

struct RingVisitor {
    message: String,
    fields: BTreeMap<String, String>,
}

impl RingVisitor {
    fn insert(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = value;
        } else {
            self.fields.insert(field.name().to_owned(), value);
        }
    }
}

impl Visit for RingVisitor {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, value.to_string());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        self.insert(field, value.to_string());
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.insert(field, value.to_string());
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value.to_string());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, truncate_utf8(value, MAX_FIELD_BYTES));
    }

    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        self.insert(field, format!("<bytes:{}>", value.len()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let mut out = BoundedText::new();
        let _ = fmt::write(&mut out, format_args!("{value:?}"));
        self.insert(field, out.text);
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        let mut out = BoundedText::new();
        let _ = fmt::write(&mut out, format_args!("{value}"));
        self.insert(field, out.text);
    }
}

impl<S: Subscriber> Layer<S> for ClientLogRingLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        // Capture and verify authorization generation BEFORE target filtering,
        // field formatting, or clock reads so pre-revoke producers never leak
        // into a post-revoke generation (R13).
        let Some(auth_generation) = self.ring.capture_authorization() else {
            return;
        };
        if let Some(bound) = self.bound_generation
            && bound != auth_generation
        {
            return;
        }
        let meta = event.metadata();
        let target = meta.target();
        if !self.target_allowed(target) {
            return;
        }
        if target.len() > MAX_TARGET_BYTES {
            self.ring.record_rejected_authorized(auth_generation);
            return;
        }
        for (index, field) in meta.fields().iter().enumerate() {
            if index >= MAX_FIELDS
                || field.name().len() > MAX_KEY_BYTES
                || is_restricted_field(field.name())
            {
                self.ring.record_rejected_authorized(auth_generation);
                return;
            }
        }
        let mut visitor = RingVisitor {
            message: String::new(),
            fields: BTreeMap::new(),
        };
        event.record(&mut visitor);
        let timestamp_ms = self.ring.now_ms();
        let _ = self.ring.push_authorized(
            auth_generation,
            ClientLogEntry {
                timestamp_ms,
                level: meta.level().as_str().to_owned(),
                target: target.to_owned(),
                message: visitor.message,
                fields: visitor.fields,
            },
        );
    }
}
