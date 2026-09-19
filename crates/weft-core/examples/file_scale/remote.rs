use super::{CONCURRENCY, Result, require};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
use uniffi_core::async_runtime::CancellationToken;
use weft_core::files::{
    FileClient, FileError, FileRemote, FileResult, MAX_MANIFEST_PAGE_CHUNKS, Manifest, ManifestPage,
};

// Retain only out-of-order observations inside the bounded transfer window,
// rather than a per-file set of every chunk index.
struct Sequence {
    through: u64,
    pending: BTreeSet<u64>,
    count: u64,
    duplicates: u64,
}

impl Sequence {
    fn new(first: u64) -> Self {
        Self {
            through: first,
            pending: BTreeSet::new(),
            count: 0,
            duplicates: 0,
        }
    }

    fn observe(&mut self, index: u64) -> FileResult<()> {
        self.count += 1;
        if index < self.through || !self.pending.insert(index) {
            self.duplicates += 1;
            return Ok(());
        }
        while self.pending.remove(&self.through) {
            self.through += 1;
        }
        if self.pending.len() > CONCURRENCY as usize {
            return Err(FileError::Invalid(
                "measurement observation window exceeded",
            ));
        }
        Ok(())
    }
}

struct State {
    requested: Sequence,
    received: Sequence,
    delivered: u64,
    received_bytes: u64,
    delivered_bytes: u64,
    active_calls: u64,
    active_chunks: u64,
    max_in_flight: u64,
    manifest_requests: u64,
    manifest_page_requests: u64,
    max_manifest_page_chunks: usize,
    verified_prefix_requests: u64,
    repeated_received_chunks: u64,
    retried_requests: u64,
    // Only the interrupted attempt retains indices: at most one initial
    // chunk plus the eight outstanding requests behind its blocked successor.
    interrupted_requested: BTreeSet<u64>,
    interrupted_received: BTreeSet<u64>,
}

pub(super) struct Counters {
    state: Mutex<State>,
}

impl Counters {
    pub fn snapshot(&self) -> Value {
        let state = self.state.lock().unwrap();
        json!({
            "requested_chunks": state.requested.count,
            "received_chunks": state.received.count,
            "delivered_chunks": state.delivered,
            "received_bytes": state.received_bytes,
            "delivered_bytes": state.delivered_bytes,
            "duplicate_requests": state.requested.duplicates,
            "duplicate_responses": state.received.duplicates,
            "repeated_received_chunks": state.repeated_received_chunks,
            "retried_requests": state.retried_requests,
            "verified_prefix_requests": state.verified_prefix_requests,
            "max_in_flight": state.max_in_flight,
            "active_calls": state.active_calls,
            "active_chunks": state.active_chunks,
            "manifest_requests": state.manifest_requests,
            "manifest_page_requests": state.manifest_page_requests,
            "max_manifest_page_chunks": state.max_manifest_page_chunks
        })
    }

    pub fn active(&self) -> (u64, u64) {
        let state = self.state.lock().unwrap();
        (state.active_calls, state.active_chunks)
    }

    pub fn verify_closed(&self) -> Result<()> {
        let state = self.state.lock().unwrap();
        require(
            state.active_calls == 0 && state.active_chunks == 0,
            "file calls survived transfer completion",
        )?;
        require(
            state.max_in_flight > 0 && state.max_in_flight <= CONCURRENCY,
            "chunk concurrency exceeded the frozen measurement contract",
        )?;
        require(
            state.requested.duplicates == 0
                && state.received.duplicates == 0
                && state.verified_prefix_requests == 0,
            "transfer repeated a request or fetched the verified prefix",
        )?;
        require(
            state.max_manifest_page_chunks <= MAX_MANIFEST_PAGE_CHUNKS,
            "manifest page exceeded the bounded RPC contract",
        )
    }

    pub fn verify_complete(&self, first: u64, manifest: &Manifest) -> Result<()> {
        self.verify_closed()?;
        let count = manifest.chunk_count() - first;
        let bytes = manifest.size - first * weft_core::files::CHUNK_SIZE as u64;
        let state = self.state.lock().unwrap();
        require(
            first != 0
                || (state.manifest_requests > 0
                    && state.manifest_page_requests > 0
                    && state.max_manifest_page_chunks > 0),
            "fresh download did not fetch its manifest through real HTTP",
        )?;
        require(
            state.requested.count == count
                && state.received.count == count
                && state.delivered == count
                && state.received_bytes == bytes
                && state.delivered_bytes == bytes
                && state.requested.through == manifest.chunk_count()
                && state.received.through == manifest.chunk_count(),
            "HTTP transfer omitted or repeated chunks",
        )
    }

    pub fn interrupted_indices(&self) -> (BTreeSet<u64>, BTreeSet<u64>) {
        let state = self.state.lock().unwrap();
        (
            state.interrupted_requested.clone(),
            state.interrupted_received.clone(),
        )
    }
}

struct Active<'a> {
    counters: &'a Counters,
    chunk: bool,
}

impl<'a> Active<'a> {
    fn new(counters: &'a Counters, chunk: bool) -> Self {
        let mut state = counters.state.lock().unwrap();
        state.active_calls += 1;
        if chunk {
            state.active_chunks += 1;
            state.max_in_flight = state.max_in_flight.max(state.active_chunks);
        }
        Self { counters, chunk }
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut state = self.counters.state.lock().unwrap();
        state.active_calls -= 1;
        if self.chunk {
            state.active_chunks -= 1;
        }
    }
}

pub(super) struct ObservedRemote {
    inner: FileClient,
    pub counters: Arc<Counters>,
    pub gate_entered: CancellationToken,
    pause: bool,
    first: u64,
    previous_requested: BTreeSet<u64>,
    previous_received: BTreeSet<u64>,
}

impl ObservedRemote {
    pub fn new(
        inner: FileClient,
        first: u64,
        pause: bool,
        previous: (BTreeSet<u64>, BTreeSet<u64>),
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            first,
            pause,
            previous_requested: previous.0,
            previous_received: previous.1,
            gate_entered: CancellationToken::new(),
            counters: Arc::new(Counters {
                state: Mutex::new(State {
                    requested: Sequence::new(first),
                    received: Sequence::new(first),
                    delivered: 0,
                    received_bytes: 0,
                    delivered_bytes: 0,
                    active_calls: 0,
                    active_chunks: 0,
                    max_in_flight: 0,
                    manifest_requests: 0,
                    manifest_page_requests: 0,
                    max_manifest_page_chunks: 0,
                    verified_prefix_requests: 0,
                    repeated_received_chunks: 0,
                    retried_requests: 0,
                    interrupted_requested: BTreeSet::new(),
                    interrupted_received: BTreeSet::new(),
                }),
            }),
        })
    }
}

impl FileRemote for ObservedRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            let _active = Active::new(&self.counters, false);
            self.counters.state.lock().unwrap().manifest_requests += 1;
            self.inner.manifest(hash).await
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            let _active = Active::new(&self.counters, false);
            self.counters.state.lock().unwrap().manifest_page_requests += 1;
            let page = self.inner.manifest_page(hash, start).await?;
            let mut state = self.counters.state.lock().unwrap();
            state.max_manifest_page_chunks =
                state.max_manifest_page_chunks.max(page.chunk_hashes.len());
            Ok(page)
        })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            let _active = Active::new(&self.counters, true);
            {
                let mut state = self.counters.state.lock().unwrap();
                state.requested.observe(index)?;
                state.verified_prefix_requests += u64::from(index < self.first);
                state.retried_requests += u64::from(self.previous_requested.contains(&index));
                if self.pause {
                    state.interrupted_requested.insert(index);
                    if state.interrupted_requested.len() > CONCURRENCY as usize + 1 {
                        return Err(FileError::Invalid(
                            "cancellation gate failed to bound requests",
                        ));
                    }
                }
            }
            let bytes = self.inner.chunk(hash, index).await?;
            {
                let mut state = self.counters.state.lock().unwrap();
                state.received.observe(index)?;
                state.received_bytes += bytes.len() as u64;
                state.repeated_received_chunks +=
                    u64::from(self.previous_received.contains(&index));
                if self.pause {
                    state.interrupted_received.insert(index);
                }
            }
            // This has already traversed authenticated localhost HTTP. Hold
            // the second result outside the server, so cancellation drains
            // the server normally and cannot strand a handler on a test gate.
            if self.pause && index == 1 {
                self.gate_entered.cancel();
                return futures::future::pending().await;
            }
            {
                let mut state = self.counters.state.lock().unwrap();
                state.delivered += 1;
                state.delivered_bytes += bytes.len() as u64;
            }
            Ok(bytes)
        })
    }
}
