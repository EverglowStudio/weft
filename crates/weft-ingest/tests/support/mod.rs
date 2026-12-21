#[path = "store.rs"]
pub(super) mod fixture_store;
mod redescribe;
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, IngestRuntime, JobKey, SubmitJob};
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;
use weft_storage::{Store, items::ItemSpaceKey};

pub const SIZE: u64 = MAX_CHUNK_BYTES as u64 * 10 + 17;
pub const PREFIX_BYTES: u64 = 4 * MAX_CHUNK_BYTES as u64;
pub const SQL_LAG_BYTES: u64 = 64 * 1024 * 1024;
pub const LARGE_FILE_BYTES: u64 = 256 * 1024 * 1024 + 17;
pub const TAIL: u64 = 17;
pub const WAIT: Duration = Duration::from_secs(15);
pub const FIXTURE_ACCOUNT: &str = "ba680d2a-4141-4aec-baac-000000000001";
pub const OTHER_ACCOUNT: &str = "ba680d2a-4141-4aec-baac-000000000002";
pub const FANOUT_BYTES: u64 = 32;
static EVENTS: Mutex<()> = Mutex::new(());

#[derive(Default)]
struct FixtureLru {
    order: std::collections::VecDeque<(String, u64)>,
    stats: CacheStats,
}

impl FixtureLru {
    const SLOTS: usize = 4;

    fn touch(&mut self, id: &str, size: u64, offset: u64) {
        if let Some(pos) = self.order.iter().position(|(key, _)| key == id) {
            let entry = self.order.remove(pos).unwrap();
            self.order.push_back(entry);
            self.stats.cache_hits += 1;
            return;
        }
        if offset > 0 {
            self.stats.cold_rebuilds += 1;
        }
        self.stats.cache_misses += 1;
        if self.order.len() == Self::SLOTS
            && let Some((_, evicted_size)) = self.order.pop_front()
        {
            self.stats.cache_evictions += 1;
            self.stats.cache_bytes = self.stats.cache_bytes.saturating_sub(evicted_size);
        }
        self.order.push_back((id.to_owned(), size));
        self.stats.cache_entries = self.order.len() as u64;
        self.stats.cache_bytes += size;
    }
}

static LRU_CACHE: std::sync::OnceLock<Mutex<FixtureLru>> = std::sync::OnceLock::new();

fn lru_cache() -> &'static Mutex<FixtureLru> {
    LRU_CACHE.get_or_init(|| Mutex::new(FixtureLru::default()))
}

fn mark(path: &Path, value: &str) {
    let _writer = EVENTS.lock().unwrap();
    let mut output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(output, "{value}").unwrap();
}

async fn wait_for_checkpoint(gate: &Path) {
    use tokio::io::AsyncReadExt;
    let mut socket = tokio::net::UnixStream::connect(gate).await.unwrap();
    socket.read_u8().await.unwrap();
}

pub fn bytes(offset: u64, length: usize) -> Vec<u8> {
    (0..length)
        .map(|i| ((offset + i as u64) % 251) as u8)
        .collect()
}

pub struct Fixture {
    pub mode: String,
    pub marker: PathBuf,
    pub resolutions: AtomicUsize,
}

impl Fixture {
    fn mark(&self, value: &str) {
        mark(&self.marker, value);
    }

    fn check_context(&self, call: &Call, context: &[u8]) -> Result<(), ConnectError> {
        if self.mode == "bound-account" && call.account_ref() != Some(FIXTURE_ACCOUNT) {
            return Err(ConnectError::permission_denied("fixture account mismatch"));
        }
        if (matches!(self.mode.as_str(), "bound-context" | "bound-account")
            || self.mode.starts_with("capacity-provider-")
            || self.mode.starts_with("redescribe"))
            && context
                != format!("{}:{}", call.invocation.request_id, call.invocation.attempt).as_bytes()
        {
            return Err(ConnectError::permission_denied(
                "fixture invocation mismatch",
            ));
        }
        Ok(())
    }

    async fn read_continuous(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> Result<PluginStream, ConnectError> {
        // Exercise the real wire contract with a complete resolved Target.
        assert_eq!(
            request.target.as_option(),
            Some(&target(&request.target.id))
        );
        assert_eq!(request.context, b"continuous-context");
        let length = request.length.expect("explicit bounded range");
        assert_eq!(Some(request.offset + length), request.target.size);
        self.mark(&format!(
            "continuous-read {} {} {}",
            call.invocation.lease_id, request.offset, length
        ));
        if self.mode == "continuous-priority" {
            self.mark(&format!(
                "priority-read {} {} {}",
                request.target.id, request.offset, length
            ));
        }
        let frame_progress = self.mode == "continuous-frame-gated";
        if !frame_progress {
            call.progress.begin(
                ProgressPhase::SourceDownload,
                ProgressUnit::Bytes,
                Some(length),
                ProgressTotalKind::Exact,
            )?;
        }
        let mode = self.mode.clone();
        let marker = self.marker.clone();
        let checkpoint_gate = marker.with_extension("checkpoint");
        let lag_past_cap = marker.with_extension("lag-past-cap");
        let split = request.offset == 0
            && matches!(
                mode.as_str(),
                "continuous-split-gated" | "continuous-frame-gated"
            );
        let corrupt = mode == "continuous-corrupt-complete";
        Ok(Box::pin(async_stream::try_stream! {
            let _reading = Reading(marker.clone());
            let end = request.offset + length;
            let mut offset = request.offset;
            let mut sequence = 1;
            while offset < end {
                let count = (end - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                let completed = offset + count as u64 - request.offset;
                if !frame_progress {
                    call.progress.report(Progress { completed, ..call.progress.latest().unwrap() })?;
                }
                let frame_offset = if mode == "continuous-wrong-offset" { offset + 1 } else { offset };
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset: frame_offset,
                    data: if corrupt { vec![0xff; count] } else { bytes(offset, count) }, ..Default::default() };
                offset += count as u64;
                sequence += 1;
                if split && offset == PREFIX_BYTES {
                    wait_for_checkpoint(&checkpoint_gate).await;
                }
                if mode == "continuous-lag"
                    && request.offset == 0
                    && offset == SQL_LAG_BYTES + 4 * 1024 * 1024
                {
                    wait_for_checkpoint(&lag_past_cap).await;
                }
                // One frame per invocation respects the SDK's 4 Hz ceiling.
                if frame_progress && offset == end {
                    yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                        progress: Some(Progress {
                            stage_instance: 1, phase: ProgressPhase::SourceDownload.into(), unit: ProgressUnit::Bytes.into(),
                            completed, total: Some(length), total_kind: ProgressTotalKind::Exact.into(),
                            stage_state: ProgressStageState::Running.into(), ..Default::default()
                        }).into(), ..Default::default() };
                    sequence += 1;
                }
                if offset == PREFIX_BYTES + MAX_CHUNK_BYTES as u64 {
                    if matches!(mode.as_str(), "continuous-partial-failure" | "continuous-dual-failure") {
                        Err(ConnectError::permission_denied("controlled partial Read failure"))?;
                    }
                    if mode == "continuous-cancel" {
                        mark(&marker, "continuous-stalled");
                        call.cancelled.cancelled().await;
                        Err(ConnectError::canceled("controlled stream cancellation"))?;
                    }
                }
                if mode == "continuous-short" { return; }
            }
            yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                complete: true, ..Default::default() };
            if split && frame_progress {
                wait_for_checkpoint(&checkpoint_gate).await;
            }
            if mode == "continuous-late-error" || corrupt {
                Err(ConnectError::data_loss("controlled failure after complete"))?;
            }
        }))
    }
}

struct Reading(PathBuf);
impl Drop for Reading {
    fn drop(&mut self) {
        mark(&self.0, "read-closed");
    }
}

fn target(id: &str) -> Target {
    let directory = matches!(
        id,
        "root" | "sub" | "interleaved-root" | "priority-long-root"
    ) || id.starts_with("lru-root-");
    Target {
        id: id.into(),
        display_name: id.into(),
        version: "v1".into(),
        directory,
        size: (!directory && id != "unannounced").then_some(match id {
            small if small.starts_with("tiny-") => FANOUT_BYTES,
            lru if lru.starts_with("lru-file-") => PREFIX_BYTES + TAIL,
            long if long.starts_with("continuous-long-") => 2 * PREFIX_BYTES + TAIL,
            "continuous-empty" => 0,
            "continuous-exact" => SQL_LAG_BYTES + MAX_CHUNK_BYTES as u64,
            "continuous-tail" => PREFIX_BYTES + TAIL,
            "continuous-multi" => 2 * PREFIX_BYTES + TAIL,
            "continuous-large" => LARGE_FILE_BYTES,
            _ => SIZE,
        }),
        metadata: if id.starts_with("continuous-") {
            b"pinned-continuous-metadata".to_vec()
        } else {
            Vec::new()
        },
        ..Default::default()
    }
}

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: fixture_plugin_id(&self.mode).into(),
            artifact: "v1".into(),
            incremental_discovery: matches!(
                self.mode.as_str(),
                "resolve-owner" | "publication-claim"
            ) || self.mode.starts_with("redescribe"),
            max_concurrent_jobs: matches!(self.mode.as_str(), "single-job" | "single-job-lru")
                .then_some(1),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    fn cache_stats(&self) -> Option<CacheStats> {
        (self.mode == "single-job-lru").then(|| lru_cache().lock().unwrap().stats.clone())
    }

    async fn discover_stream(
        &self,
        call: Call,
        mut request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        self.check_context(&call, &request.context)?;
        if self.mode.starts_with("redescribe") {
            return self.redescribe_discover(call, request);
        }
        let mut entry = target(&request.target);
        if request.describe_only {
            self.mark("resolve");
            if self.mode == "resolve-owner" && !entry.directory {
                entry.release_lease_id = call.invocation.lease_id;
                entry.public_metadata = match request.context.as_slice() {
                    b"other" | b"pinned-other" => b"other".to_vec(),
                    b"missing" => Vec::new(),
                    b"invalid" => vec![0xff],
                    _ => b"owner".to_vec(),
                };
                if matches!(
                    request.context.as_slice(),
                    b"missing" | b"updated" | b"pinned-updated"
                ) {
                    entry.version = "v2".into();
                }
            }
            if self.mode == "progress-resolve" {
                call.progress.begin(
                    ProgressPhase::Resolve,
                    ProgressUnit::Items,
                    Some(2),
                    ProgressTotalKind::Exact,
                )?;
                call.progress.report(Progress {
                    completed: 1,
                    ..call.progress.latest().unwrap()
                })?;
                call.cancelled.cancelled().await;
                return Err(ConnectError::canceled("controlled resolve cancelled"));
            }
            if self.mode == "changed-root"
                || (self.mode == "changed" && self.resolutions.fetch_add(1, Ordering::SeqCst) > 0)
            {
                entry.version = "v2".into();
            }
            if self.mode == "auth" {
                return Err(ConnectError::unauthenticated(
                    "secret-context-must-not-persist",
                ));
            }
        }
        let mode = self.mode.clone();
        let marker = self.marker.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut sequence = 0;
            loop {
                let (targets, cursor) = if request.describe_only || !entry.directory {
                    (Vec::new(), Vec::new())
                } else if mode == "resolve-owner" {
                    let mut file = target("a");
                    if !matches!(request.context.as_slice(), b"pinned" | b"pinned-other" | b"pinned-updated") {
                        file.version.clear();
                    }
                    if request.context == b"public" {
                        file.public_metadata = b"owner".to_vec();
                    }
                    (vec![file], Vec::new())
                } else if mode.starts_with("listing-wait") {
                    if request.cursor.is_empty() {
                        (vec![target("a"), target("b"), target("c")], vec![1])
                    } else {
                        wait_for_checkpoint(&marker.with_extension("listing")).await;
                        let mut error = ConnectError::resource_exhausted("listing limit");
                        error.trailers_mut().insert("retry-after", "97".parse().unwrap());
                        Err(error)?;
                        unreachable!();
                    }
                } else if mode == "target-fanout" {
                    wait_for_checkpoint(&marker.with_extension("listing")).await;
                    ((0..16).map(|i| target(&format!("tiny-{i}"))).collect(), Vec::new())
                } else if mode.starts_with("capacity-provider-") {
                    if request.cursor.is_empty() {
                        let targets = if mode == "capacity-provider-targets" {
                            (0..7).map(|i| target(&format!("file-{i}"))).collect()
                        } else {
                            vec![target("a")]
                        };
                        (targets, vec![1])
                    } else {
                        wait_for_checkpoint(&marker.with_extension("listing")).await;
                        (Vec::new(), Vec::new())
                    }
                } else {
        if mode == "crash-frontier" && request.target == "root" && !request.cursor.is_empty() {
            call.cancelled.cancelled().await;
            Err(ConnectError::canceled(
                "discovery stopped at the persisted frontier",
            ))?;
        }
        let (ids, next) = match (request.target.as_str(), request.cursor.as_slice()) {
            ("root", []) if mode == "publication-claim" => (vec!["a"], Vec::new()),
            ("root", []) if mode == "sibling-wait" => (vec!["a", "b"], Vec::new()),
            ("root", []) if mode == "mixed-sizes" => {
                (vec!["a", "unannounced", "b", "c", "d"], Vec::new())
            }
            ("interleaved-root", []) => (vec!["interleaved-a", "interleaved-b"], Vec::new()),
            ("priority-long-root", []) => {
                (vec!["continuous-long-0", "continuous-long-1"], Vec::new())
            }
            (lru_root, []) if lru_root.starts_with("lru-root-") => {
                let suffix = lru_root.trim_start_matches("lru-root-");
                let targets: Vec<Target> = (0..4)
                    .map(|idx| target(&format!("lru-file-{suffix}-{idx}")))
                    .collect();
                mark(&marker, "page");
                sequence += 1;
                yield DiscoveryFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    entry: Some(entry.clone()).into(),
                    targets,
                    cursor: Vec::new(),
                    r#final: true,
                    sequence,
                    ..Default::default()
                };
                break;
            }
            ("root", []) => (vec!["a", "sub"], vec![1]),
            ("root", [1]) if mode == "partial-failure" => (vec!["a", "b", "c"], Vec::new()),
            ("root", [1]) => (vec!["a", "b"], Vec::new()),
            ("sub", []) => (vec!["a"], Vec::new()),
            _ => Err(ConnectError::invalid_argument("fixture cursor"))?,
        };
        mark(&marker, "page");
                    (ids.into_iter().map(target).collect(), next)
                };
                sequence += 1;
                let done = cursor.is_empty();
                request.cursor.clone_from(&cursor);
                yield DiscoveryFrame { invocation: Some(call.invocation.clone()).into(),
                    entry: Some(entry.clone()).into(), targets, cursor, r#final: done, sequence,
                    ..Default::default() };
                if done { break; }
            }
        }))
    }

    async fn release(&self, _: Call, request: ReleaseRequest) -> Result<(), ConnectError> {
        assert_eq!(self.mode, "resolve-owner");
        assert_eq!(request.target.id, "a");
        assert_ne!(request.target.release_lease_id, 0);
        self.mark("release");
        Ok(())
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        if self.mode == "listing-wait-cleanup" && call.invocation.discovery_listing {
            self.mark("failed-listing-cleanup");
            return Err(ConnectError::unavailable("listing cleanup failed"));
        }
        // Only the continuous Read contracts gate provider cleanup.
        if !self.mode.starts_with("continuous-") {
            return Ok(());
        }
        let prefix = format!("continuous-read {} ", call.invocation.lease_id);
        let events = std::fs::read_to_string(&self.marker).unwrap_or_default();
        let Some(range) = events.lines().find_map(|line| line.strip_prefix(&prefix)) else {
            return Ok(());
        };
        let offset: u64 = range.split_whitespace().next().unwrap().parse().unwrap();
        assert!(call.cancelled.is_cancelled());
        self.mark(&format!("continuous-cleanup-start {offset}"));
        if matches!(
            self.mode.as_str(),
            "continuous-gated"
                | "continuous-split-gated"
                | "continuous-frame-gated"
                | "continuous-cancel"
        ) {
            let release = self.marker.with_extension(format!("release-{offset}"));
            while !release.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        if matches!(
            self.mode.as_str(),
            "continuous-cleanup-failure" | "continuous-dual-failure"
        ) {
            self.mark(&format!("continuous-cleanup-error {offset}"));
            return Err(ConnectError::unavailable("controlled Read cleanup failure"));
        }
        self.mark(&format!("continuous-cleanup-done {offset}"));
        Ok(())
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.mark("read");
        self.check_context(&call, &request.context)?;
        if self.mode.starts_with("redescribe") {
            return self.redescribe_read(call, request);
        }
        if request.target.id.starts_with("continuous-") {
            return self.read_continuous(call, request).await;
        }
        if self.mode == "single-job-lru" && request.target.id.starts_with("lru-file-") {
            let size = request.target.size.expect("lru target size");
            let length = request.length.unwrap_or(size - request.offset);
            self.mark(&format!(
                "job-read {} {} {}",
                call.invocation.request_id, request.target.id, request.offset
            ));
            lru_cache()
                .lock()
                .unwrap()
                .touch(&request.target.id, size, request.offset);
            let end = request.offset + length;
            let mut offset = request.offset;
            return Ok(Box::pin(async_stream::try_stream! {
                let mut sequence = 1;
                while offset < end {
                    let count = (end - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence,
                        offset,
                        data: bytes(offset, count),
                        ..Default::default()
                    };
                    offset += count as u64;
                    sequence += 1;
                }
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence,
                    offset,
                    complete: true,
                    ..Default::default()
                };
            }));
        }
        if self.mode == "progress-interleaved" {
            let marker = self.marker.clone();
            let target_id = request.target.id.clone();
            if target_id == "interleaved-a" {
                call.progress.begin(
                    ProgressPhase::SourceDownload,
                    ProgressUnit::Bytes,
                    Some(SIZE),
                    ProgressTotalKind::Exact,
                )?;
                for step in 1..=20u64 {
                    call.progress.report(Progress {
                        completed: step,
                        ..call.progress.latest().unwrap()
                    })?;
                }
            }
            return Ok(Box::pin(async_stream::try_stream! {
                if target_id == "interleaved-a" {
                    // Hold A at seq >= 20 until test confirms A and signals B, then release A first.
                    wait_for_checkpoint(&marker.with_extension("interleaved-a")).await;
                } else if target_id == "interleaved-b" {
                    // Wait until test confirms A has reached seq >= 20 before B emits seq 1.
                    wait_for_checkpoint(&marker.with_extension("interleaved-b-start")).await;
                    call.progress.begin(
                        ProgressPhase::Remux,
                        ProgressUnit::Bytes,
                        Some(SIZE),
                        ProgressTotalKind::Exact,
                    )?;
                    call.progress.report(Progress {
                        completed: 1,
                        ..call.progress.latest().unwrap()
                    })?;
                    wait_for_checkpoint(&marker.with_extension("interleaved-b-done")).await;
                }
                let mut offset = request.offset;
                let mut sequence = 1;
                while offset < SIZE {
                    let count = (SIZE - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                    yield ReadFrame {
                        invocation: Some(call.invocation.clone()).into(),
                        sequence,
                        offset,
                        data: bytes(offset, count),
                        ..Default::default()
                    };
                    offset += count as u64;
                    sequence += 1;
                }
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence,
                    offset,
                    complete: true,
                    ..Default::default()
                };
            }));
        }
        if self.mode == "account-quota" {
            if call.account_ref() == Some(FIXTURE_ACCOUNT) && request.target.id == "limited" {
                return Err(ConnectError::resource_exhausted("account request limit"));
            }
            if request.target.id == "healthy" && call.account_ref() == Some(OTHER_ACCOUNT) {
                wait_for_checkpoint(&self.marker.with_extension("healthy")).await;
            }
        }
        if self.mode == "partial-failure" && request.target.id == "b" {
            use tokio::io::AsyncReadExt;
            let mut socket = tokio::net::UnixStream::connect(self.marker.with_extension("failure"))
                .await
                .unwrap();
            socket.read_u8().await.unwrap();
            return Err(ConnectError::data_loss("second file failed"));
        }
        if self.mode == "partial-failure" && request.target.id == "c" {
            wait_for_checkpoint(&self.marker.with_extension("last")).await;
        }
        if self.mode == "crash" {
            std::process::exit(73);
        }
        if self.mode == "progress-transfer" {
            call.progress.begin(
                ProgressPhase::SourceDownload,
                ProgressUnit::Bytes,
                Some(SIZE),
                ProgressTotalKind::Exact,
            )?;
        }
        let mode = self.mode.clone();
        let marker = self.marker.clone();
        if mode == "mixed-sizes" {
            assert_eq!(
                request.length,
                request.target.size.map(|size| size - request.offset)
            );
            self.mark(&format!(
                "file-read {} {} {}",
                request.target.id, call.invocation.attempt, request.offset
            ));
        }
        Ok(Box::pin(async_stream::try_stream! {
            let _reading = Reading(marker.clone());
            let mut offset = request.offset;
            let mut sequence = 1;
            if mode == "account-quota" && call.account_ref() == Some(FIXTURE_ACCOUNT) && request.target.id == "stream-limit" {
                Err(ConnectError::resource_exhausted("account stream limit"))?;
            }
            if mode == "target-fanout" && !marker.with_extension("released").exists() {
                wait_for_checkpoint(&marker.with_extension("read")).await;
            }
            let size = if mode == "target-fanout" { FANOUT_BYTES } else { SIZE };
            while offset < size {
                let length = (size - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                if mode == "progress-transfer" {
                    call.progress.report(Progress { completed: offset + length as u64, ..call.progress.latest().unwrap() })?;
                }
                if mode == "mixed-sizes" {
                    mark(&marker, &format!("file-data {} {length}", call.invocation.attempt));
                }
                let mut data = bytes(offset, length);
                if mode == "conflicting-files" && request.target.id == "b" {
                    data[0] ^= 1;
                }
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                    data, ..Default::default() };
                offset += length as u64;
                sequence += 1;
                if sequence == 2 && ((mode == "publication-claim" && !request.context.is_empty())
                    || (mode == "resolve-owner" && request.context == b"hold")) {
                    wait_for_checkpoint(&marker.with_extension("leader")).await;
                    if request.context == b"reject" {
                        Err(ConnectError::permission_denied("leader failure"))?;
                    }
                }
                if mode.starts_with("listing-wait") && sequence == 2 && request.target.id=="a" {
                    wait_for_checkpoint(&marker.with_extension("reading")).await;
                }
                if mode == "sibling-wait" && sequence == 2 {
                    wait_for_checkpoint(&marker.with_extension(request.target.id.as_str())).await;
                    if request.target.id == "b" || request.context == b"both" {
                        let seconds = if request.target.id == "b" { "97" } else { "900" };
                        let mut error = ConnectError::resource_exhausted("provider limit");
                        error.trailers_mut().insert("retry-after", seconds.parse().unwrap());
                        Err(error)?;
                    }
                }
                if mode == "account-quota" && call.account_ref() == Some(FIXTURE_ACCOUNT)
                    && request.target.id == "limited-after-data" && sequence == 2
                {
                    let mut error = ConnectError::resource_exhausted("account stream limit");
                    error.trailers_mut().insert("retry-after", "97".parse().unwrap());
                    Err(error)?;
                }
                if mode.starts_with("capacity-provider-") && sequence == 2 {
                    wait_for_checkpoint(&marker.with_extension("read")).await;
                }
                if mode == "progress-read-frame" {
                    yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                        progress: Some(Progress {
                            stage_instance: 1, phase: ProgressPhase::SourceDownload.into(), unit: ProgressUnit::Bytes.into(),
                            completed: offset, total: Some(SIZE), total_kind: ProgressTotalKind::Exact.into(),
                            stage_state: ProgressStageState::Running.into(), ..Default::default()
                        }).into(), ..Default::default() };
                    sequence += 1;
                }
                if mode.starts_with("stall-provider-") || matches!(mode.as_str(), "stall" | "crash-frontier" | "progress-transfer" | "progress-read-frame") {
                    mark(&marker, "stalled");
                    call.cancelled.cancelled().await;
                    Err(ConnectError::canceled("fixture cancelled"))?;
                }
                if mode == "mixed-sizes" && request.target.id == "unannounced"
                    && request.offset == 0 && call.invocation.attempt == 1
                {
                    wait_for_checkpoint(&marker.with_extension("first-attempt")).await;
                    Err(ConnectError::unavailable("controlled read interruption"))?;
                }
                if mode == "mixed-sizes" && request.target.id == "b" && call.invocation.attempt == 1 && offset == size {
                    Err(ConnectError::unavailable("source closed before EOF"))?;
                }
                if mode == "truncated" { return; }
            }
            yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                complete: true, ..Default::default() };
            if mode == "late-error" { Err(ConnectError::data_loss("failure after completion frame"))?; }
        }))
    }
}

pub struct Harness {
    pub root: tempfile::TempDir,
    pub store: Arc<Store>,
    pub files: Arc<ManagedFiles>,
    pub host: Host,
    pub plugin: PluginHandle,
    pub runtime: IngestRuntime,
    pub marker: PathBuf,
}

impl Harness {
    pub async fn open(mode: &str, timeout: Duration, budget: u64) -> Self {
        Self::database(mode, timeout, budget, None).await
    }

    pub async fn database(mode: &str, timeout: Duration, budget: u64, url: Option<&str>) -> Self {
        Self::database_config(
            mode,
            Config {
                lease_ms: 3_000,
                call_timeout: timeout,
                provider_capacity: Default::default(),
                max_staging_bytes: budget,
            },
            url,
        )
        .await
    }

    pub async fn database_config(mode: &str, config: Config, url: Option<&str>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let local = format!("sqlite:{}", root.path().join("jobs.db").display());
        let store = Arc::new(fixture_store::open(url.unwrap_or(&local)).await.unwrap());
        let cas = FileStore::open(root.path().join("cas")).unwrap();
        let files = Arc::new(ManagedFiles::new(cas));
        let host = Host::with_capacity(config.provider_capacity);
        let marker = root.path().join("provider.events");
        let plugin = register(&host, mode, &marker).await;
        let runtime = IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("staging"),
            config,
        )
        .await
        .unwrap();
        Self {
            root,
            store,
            files,
            host,
            plugin,
            runtime,
            marker,
        }
    }

    pub async fn request(&self, source: &str) -> SubmitJob {
        let identity = uuid::Uuid::now_v7().to_string();
        SubmitJob {
            key: JobKey {
                namespace: "aster-import-contract".into(),
                command_id: identity.clone(),
            },
            publication_scope: identity.clone(),
            incremental: None,
            expected_root: None,
            target_node: self.store.identity().await.unwrap(),
            plugin_id: "ingest-fixture".into(),
            artifact: "v1".into(),
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: identity,
            },
            parent_item_id: None,
            source: source.into(),
            name: source.into(),
            max_file_bytes: SIZE * 2,
        }
    }

    pub async fn close(self, failed: bool) {
        let result = self.runtime.close().await;
        assert_eq!(result.is_err(), failed);
        // A failing provider may already have been reaped by the host. Await
        // every close result; business failure is checked above and in SQL.
        let _ = self.host.close().await;
        self.files.close().await.unwrap();
        drop(self.runtime);
        drop(self.files);
        drop(self.plugin);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("store users drained")
            .close()
            .await
            .unwrap();
    }
}

fn fixture_plugin_id(mode: &str) -> &str {
    if mode == "second-provider"
        || mode.starts_with("stall-provider-")
        || mode.starts_with("capacity-provider-")
    {
        mode
    } else {
        "ingest-fixture"
    }
}

pub async fn register(host: &Host, mode: &str, marker: &Path) -> PluginHandle {
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = ["--exact", "plugin_child", "--ignored", "--nocapture"]
        .into_iter()
        .map(Into::into)
        .collect();
    executable
        .env
        .insert("INGEST_FIXTURE_MODE".into(), mode.into());
    executable.env.insert(
        "INGEST_FIXTURE_MARKER".into(),
        marker.as_os_str().to_owned(),
    );
    executable.env.insert(
        "INGEST_FIXTURE_PID".into(),
        marker.with_extension("pid").into_os_string(),
    );
    host.register(Registration {
        plugin_id: fixture_plugin_id(mode).into(),
        artifact: "v1".into(),
        endpoint: Endpoint::Executable(executable),
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_secs(2),
    })
    .await
    .unwrap()
}
