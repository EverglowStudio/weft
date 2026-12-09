use crate::{
    CacheError, CacheResult, CancellationToken, MAX_BACKGROUND_IN_FLIGHT, MAX_IN_FLIGHT,
    MAX_PREFETCH_IN_FLIGHT, Manifest, Priority,
    disk::Key,
    lifetime::{Memory, Operation, ReserveOutcome, Shared, lock},
    reader::{Chunk, ReadBuffer, Source},
};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::{mpsc, oneshot};
use weft_core::files::CHUNK_SIZE;

pub(crate) struct Request {
    pub id: u64,
    pub source: Arc<Source>,
    pub manifest: Manifest,
    pub index: u64,
    pub from: usize,
    pub len: usize,
    pub priority: Priority,
    pub cancel: CancellationToken,
    pub external: CancellationToken,
    pub prefetch: Option<CancellationToken>,
    pub finished: CancellationToken,
    pub reply: oneshot::Sender<CacheResult<ReadBuffer>>,
    pub operation: Operation,
}

impl Request {
    fn cancelled(&self) -> bool {
        self.cancel.is_cancelled()
            || self.external.is_cancelled()
            || self.operation.reader.stop.is_cancelled()
            || self
                .prefetch
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    fn monitor(&self) -> BoxFuture<'static, ()> {
        let (cancel, external, prefetch, reader, finished) = (
            self.cancel.clone(),
            self.external.clone(),
            self.prefetch.clone(),
            self.operation.reader.stop.clone(),
            self.finished.clone(),
        );
        async move {
            tokio::select! {
                _ = cancel.cancelled() => {},
                _ = external.cancelled() => {},
                _ = reader.cancelled() => {},
                _ = finished.cancelled() => {},
                _ = async { match prefetch { Some(token) => token.cancelled().await, None => futures::future::pending().await } } => {},
            }
        }.boxed()
    }
}

struct Job {
    requests: Vec<Request>,
    successors: Vec<Request>,
    priority: Priority,
    running: bool,
    stop: CancellationToken,
}
type Completion = (Key, CacheResult<Arc<Chunk>>);

pub(crate) async fn run(shared: Arc<Shared>, mut rx: mpsc::Receiver<Request>) -> CacheResult<()> {
    let mut jobs = BTreeMap::<Key, Job>::new();
    let mut running = FuturesUnordered::<BoxFuture<'static, Completion>>::new();
    let mut monitors = FuturesUnordered::<BoxFuture<'static, ()>>::new();
    let mut active = [0; 3];
    let mut turn = 0;
    let mut closing = false;
    loop {
        // Reap finished/cancelled monitors before accepting replacement operations. Even
        // continuously ready completions must not accumulate stale cancellation futures.
        while let Some(Some(())) = monitors.next().now_or_never() {}
        if shared.stop.is_cancelled() && !closing {
            closing = true;
            rx.close();
        }
        // At most MAX_REQUESTS owned requests exist, including running/returned buffers.
        while let Ok(request) = rx.try_recv() {
            admit(request, &mut jobs, &mut monitors);
        }
        let mut empty_queued = Vec::new();
        let mut cancelled_requests = Vec::new();
        for (key, job) in &mut jobs {
            if job.running {
                if job.requests.iter().all(Request::cancelled) {
                    job.stop.cancel();
                }
                let mut live_successors = Vec::with_capacity(job.successors.len());
                for request in job.successors.drain(..) {
                    if request.cancelled() {
                        cancelled_requests.push(request);
                    } else {
                        live_successors.push(request);
                    }
                }
                job.successors = live_successors;
            } else {
                let mut live = Vec::with_capacity(job.requests.len());
                for request in job.requests.drain(..) {
                    if request.cancelled() {
                        cancelled_requests.push(request);
                    } else {
                        live.push(request);
                    }
                }
                if live.is_empty() {
                    job.stop.cancel();
                    empty_queued.push(key.clone());
                } else {
                    job.priority = live
                        .iter()
                        .map(|request| request.priority)
                        .min()
                        .unwrap_or(job.priority);
                    job.requests = live;
                }
            }
        }
        for key in empty_queued {
            jobs.remove(&key);
        }
        if !cancelled_requests.is_empty() {
            complete_requests(cancelled_requests, Err(CacheError::Cancelled));
        }
        let mut allow_low = true;
        while running.len() < MAX_IN_FLIGHT {
            let Some(key) = choose(&jobs, &active, &mut turn, allow_low) else {
                break;
            };
            let priority = jobs[&key].priority;
            let memory = match shared.try_reserve(priority, running.len(), active[1] + active[2]) {
                ReserveOutcome::Reserved(memory) => memory,
                ReserveOutcome::Wait => {
                    if priority == Priority::Foreground {
                        break;
                    }
                    allow_low = false;
                    continue;
                }
                ReserveOutcome::Busy => {
                    if let Some(job) = jobs.remove(&key) {
                        complete(job, Err(CacheError::Busy));
                    }
                    continue;
                }
            };
            let job = jobs.get_mut(&key).ok_or(CacheError::Worker)?;
            job.running = true;
            let request = job.requests.first().ok_or(CacheError::Worker)?;
            let (source, manifest, index, stop) = (
                request.source.clone(),
                request.manifest.clone(),
                request.index,
                job.stop.clone(),
            );
            let state = shared.clone();
            active[priority.index()] += 1;
            shared.in_flight.fetch_add(1, Ordering::AcqRel);
            running.push(
                async move {
                    let result =
                        AssertUnwindSafe(work(state, source, manifest, index, stop, memory))
                            .catch_unwind()
                            .await
                            .unwrap_or(Err(CacheError::Worker));
                    (key, result)
                }
                .boxed(),
            );
        }
        let snapshot = shared.snapshot();
        if closing
            && jobs.is_empty()
            && running.is_empty()
            && rx.is_empty()
            && snapshot.requests == 0
            && snapshot.resident_bytes == 0
            && snapshot.pins == 0
            && shared.maintenance.load(Ordering::Acquire) == 0
        {
            let disk = shared.disk.clone();
            let result = tokio::task::spawn_blocking(move || disk.lock().close())
                .await
                .map_err(|_| CacheError::Worker)?;
            if let Err(error) = result {
                shared.record_error(&error);
            }
            return lock(&shared.gate).error.clone().map_or(Ok(()), Err);
        }
        tokio::select! {
            // Complete owned I/O before handling another admission burst.
            biased;
            Some((key, result)) = running.next(), if !running.is_empty() => {
                let mut job = jobs.remove(&key).ok_or(CacheError::Worker)?;
                active[job.priority.index()] -= 1;
                shared.in_flight.fetch_sub(1, Ordering::AcqRel);
                let successors = std::mem::take(&mut job.successors);
                complete(job, result);
                if let Some(priority) = successors.iter().map(|request| request.priority).min() {
                    jobs.insert(key, Job { requests: successors, successors: Vec::new(), priority,
                        running: false, stop: CancellationToken::new() });
                }
            },
            Some(()) = monitors.next(), if !monitors.is_empty() => {},
            _ = shared.stop.cancelled(), if !closing => {},
            _ = shared.wake.notified() => {},
            request = rx.recv(), if !closing => {
                match request {
                    Some(request) => admit(request, &mut jobs, &mut monitors),
                    None => shared.begin_close(),
                }
            },
        }
    }
}

fn admit(
    request: Request,
    jobs: &mut BTreeMap<Key, Job>,
    monitors: &mut FuturesUnordered<BoxFuture<'static, ()>>,
) {
    monitors.push(request.monitor());
    let key = (request.manifest.hash.clone(), request.index);
    let job = jobs.entry(key).or_insert_with(|| Job {
        requests: Vec::new(),
        successors: Vec::new(),
        priority: request.priority,
        running: false,
        stop: CancellationToken::new(),
    });
    // A new reader cannot inherit cancellation from the previous in-flight owner. It waits
    // behind actual drain, then starts a new cache-hit/fetch attempt for this same key.
    if job.running && job.stop.is_cancelled() {
        job.successors.push(request);
        return;
    }
    // A foreground waiter promotes queued shared work; running work retains its charged lane.
    if !job.running {
        job.priority = job.priority.min(request.priority);
    }
    job.requests.push(request);
}

fn choose(
    jobs: &BTreeMap<Key, Job>,
    active: &[usize; 3],
    turn: &mut usize,
    allow_low: bool,
) -> Option<Key> {
    const ORDER: [Priority; 4] = [
        Priority::Foreground,
        Priority::Foreground,
        Priority::Prefetch,
        Priority::Background,
    ];
    for _ in 0..ORDER.len() {
        let priority = ORDER[*turn];
        *turn = (*turn + 1) % ORDER.len();
        if priority != Priority::Foreground
            && (!allow_low || active[1] + active[2] >= MAX_BACKGROUND_IN_FLIGHT)
        {
            continue;
        }
        if priority == Priority::Prefetch && active[1] >= MAX_PREFETCH_IN_FLIGHT {
            continue;
        }
        if let Some((key, _)) = jobs
            .iter()
            .filter(|(_, job)| !job.running && job.priority == priority)
            .min_by_key(|(_, job)| job.requests.first().map(|request| request.id))
        {
            return Some(key.clone());
        }
    }
    None
}

fn complete(job: Job, result: CacheResult<Arc<Chunk>>) {
    complete_requests(job.requests, result);
}

fn complete_requests(requests: Vec<Request>, result: CacheResult<Arc<Chunk>>) {
    // Release all redundant source references before the last operation can release its pin.
    let requests: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let Request {
                source,
                id: _,
                manifest: _,
                index: _,
                priority: _,
                from,
                len,
                cancel,
                external,
                prefetch,
                finished,
                reply,
                operation,
            } = request;
            let cancelled = cancel.is_cancelled()
                || external.is_cancelled()
                || operation.reader.stop.is_cancelled()
                || prefetch
                    .as_ref()
                    .is_some_and(CancellationToken::is_cancelled);
            drop(source);
            (from, len, cancelled, finished, reply, operation)
        })
        .collect();
    for (from, len, cancelled, finished, reply, operation) in requests {
        finished.cancel();
        let value = match &result {
            Err(error) => {
                operation.error(error);
                Err(error.clone())
            }
            Ok(_) if cancelled => Err(CacheError::Cancelled),
            Ok(chunk)
                if from
                    .checked_add(len)
                    .is_none_or(|end| end > chunk.bytes.len()) =>
            {
                let error = CacheError::Integrity("returned chunk bounds");
                operation.error(&error);
                Err(error)
            }
            Ok(chunk) => {
                let pending_delivery = chunk._memory.as_ref().map(|memory| memory.priority);
                if let Some(priority) = pending_delivery {
                    operation.shared.mark_undelivered(priority);
                }
                let _ = reply.send(Ok(ReadBuffer {
                    chunk: chunk.clone(),
                    from,
                    len,
                    pending_delivery,
                    _operation: operation,
                }));
                continue;
            }
        };
        let _ = reply.send(value);
        drop(operation);
    }
}

async fn work(
    shared: Arc<Shared>,
    source: Arc<Source>,
    manifest: Manifest,
    index: u64,
    stop: CancellationToken,
    memory: Memory,
) -> CacheResult<Arc<Chunk>> {
    let memory = Arc::new(memory);
    check(&stop)?;
    let bytes = match source.as_ref() {
        Source::Local(_) => {
            let source = source.clone();
            let stop = stop.clone();
            let allocation = memory.clone();
            tokio::task::spawn_blocking(move || {
                let _allocation = allocation;
                check(&stop)?;
                let Source::Local(reader) = source.as_ref() else {
                    return Err(CacheError::Worker);
                };
                let start = index
                    .checked_mul(CHUNK_SIZE as u64)
                    .ok_or(CacheError::Invalid("chunk offset"))?;
                let length = manifest.chunk_len(index)?;
                let bytes = lock(reader).read_at(start, start + length as u64)?;
                if bytes.len() != length {
                    return Err(CacheError::Integrity("short pinned read"));
                }
                check(&stop)?;
                Ok(bytes.to_vec())
            })
            .await
            .map_err(|_| CacheError::Worker)??
        }
        Source::Remote(remote) => {
            let state = shared.clone();
            let expected = manifest.clone();
            let cancelled = stop.clone();
            let allocation = memory.clone();
            let hit = tokio::task::spawn_blocking(move || {
                let _allocation = allocation;
                check(&cancelled)?;
                let result = state.disk.read(&expected, index)?;
                check(&cancelled)?;
                Ok::<_, CacheError>(result)
            })
            .await
            .map_err(|_| CacheError::Worker)??;
            if let Some(bytes) = hit {
                bytes
            } else {
                let (bytes, digest) = remote.read(index, &stop).await?;
                let cancelled = stop.clone();
                let state = shared.clone();
                let allocation = memory.clone();
                tokio::task::spawn_blocking(move || {
                    let _allocation = allocation;
                    check(&cancelled)?;
                    state.disk.insert(
                        &manifest,
                        index,
                        digest,
                        &bytes,
                        &cancelled,
                        |bytes, blocks| {
                            state.update_disk_stats(bytes, blocks);
                        },
                    )?;
                    check(&cancelled)?;
                    Ok::<_, CacheError>(bytes)
                })
                .await
                .map_err(|_| CacheError::Worker)??
            }
        }
    };
    check(&stop)?;
    Ok(Arc::new(Chunk {
        bytes,
        _memory: Some(memory),
    }))
}

fn check(stop: &CancellationToken) -> CacheResult<()> {
    if stop.is_cancelled() {
        Err(CacheError::Cancelled)
    } else {
        Ok(())
    }
}
