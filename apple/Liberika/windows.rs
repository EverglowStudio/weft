//! A short decoder read often follows a probe of the same bytes. Keep up to
//! four MiB per pinned decoder generation, or eight for fragmented input
//! where probing visits both the index and the initial samples twice.
//! Every block stays charged. Prefetch uses at most two adjacent reads.
use futures_util::StreamExt;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use weft_media::*;

const BLOCKS: usize = 16;
const INDEXED_BLOCKS: usize = 32;
#[derive(Default)]
struct Blocks {
    ready: VecDeque<(u64, ReadBuffer)>,
    pending: VecDeque<(u64, ReadTask)>,
}

impl Blocks {
    fn demand(
        &mut self,
        reader: &Reader,
        base: u64,
        len: usize,
    ) -> MediaResult<(ReadTask, [u64; 2])> {
        let mut demand = None;
        if let Some(i) = self.pending.iter().position(|(at, _)| *at == base) {
            demand = self.pending.remove(i);
        }
        let task = match demand {
            Some((_, task)) => task,
            None => reader
                .session
                .read_at(reader.generation, base, len, WorkPriority::Visible)?,
        };
        let step = READ_BLOCK_BYTES as u64;
        let sequential = base == 0 || self.ready.back().is_some_and(|(at, _)| *at + step == base);
        let next_blocks = match reader.probe_order.binary_search_by_key(&base, |v| v.0) {
            Ok(i) if !sequential || base == 0 => reader.probe_order[i].1,
            _ if sequential => [base + step, base + 2 * step],
            _ => [reader.size; 2],
        };
        // A short fragment header can straddle the end of a block. Preserve
        // the next probe while the demuxer reads the rest of this header.
        self.pending.retain(|(at, _)| {
            next_blocks.contains(at)
                || (sequential && reader.probe_order.binary_search_by_key(at, |v| v.0).is_ok())
        });
        self.prefetch(reader, base, next_blocks);
        Ok((task, next_blocks))
    }

    fn prefetch(&mut self, reader: &Reader, base: u64, next_blocks: [u64; 2]) {
        let step = READ_BLOCK_BYTES as u64;
        // These are ordinary session reads. Dropping an obsolete prediction
        // cancels the request and the session owns its actual drain.
        for next in next_blocks {
            if next >= reader.size || self.pending.len() >= MAX_PREFETCH_IN_FLIGHT {
                break;
            }
            if next == base
                || self.ready.iter().any(|(at, _)| *at == next)
                || self.pending.iter().any(|(at, _)| *at == next)
            {
                continue;
            }
            let size = (reader.size - next).min(step) as usize;
            if let Ok(read) = reader.session.read_at(
                reader.generation,
                next,
                size,
                WorkPriority::AdjacentPrefetch,
            ) {
                self.pending.push_back((next, read));
            }
        }
    }
}

pub(super) struct Reader {
    session: Arc<MediaSession>,
    generation: Generation,
    size: u64,
    probe_order: Vec<(u64, [u64; 2])>,
    blocks: Option<Arc<Mutex<Option<Blocks>>>>,
    done: CancellationToken,
}

// Fragmented inputs probe the first and last blocks, then walk fragment
// headers. Predict those sparse reads only during non-sequential access.
fn header_windows(starts: Vec<u64>, size: u64) -> Vec<(u64, [u64; 2])> {
    if starts.is_empty() || size == 0 {
        return Vec::new();
    }
    let step = READ_BLOCK_BYTES as u64;
    let last = (size - 1) / step * step;
    if last == 0 {
        return Vec::new();
    }
    let mut order = vec![0, last];
    order.extend(
        starts
            .into_iter()
            .map(|v| v / step * step)
            .filter(|v| *v > 0 && *v < last),
    );
    order.dedup();
    // After indexing the final fragment the MOV demuxer returns to the
    // first sample. The initial block is usually still resident. Overlap
    // its two successors with the final probes under the same two slots.
    order.extend([step.min(size), (2 * step).min(size)]);
    let mut blocks: Vec<_> = order.windows(3).map(|v| (v[0], [v[1], v[2]])).collect();
    blocks.sort_unstable_by_key(|v| v.0);
    blocks
}

impl Reader {
    pub(super) fn new(session: Arc<MediaSession>, generation: Generation) -> Self {
        let source = session.snapshot().source;
        let done = CancellationToken::new();
        let blocks = session.reuse_decoder_blocks().then(|| {
            let blocks = Arc::new(Mutex::new(Some(Blocks::default())));
            let retire = Arc::downgrade(&blocks);
            let mut states = session.states();
            let stop = done.clone();
            // A registration may outlive its session. Release even if FFmpeg
            // is idle and never calls us again. Never race a refill after close.
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => return,
                        state = states.next() => {
                            if state.is_none_or(|s| s.generation != generation || matches!(
                                s.phase, MediaPhase::Closing | MediaPhase::Closed | MediaPhase::Failed | MediaPhase::Unsupported)) {
                                break;
                            }
                        }
                    }
                }
                if let Some(blocks) = retire.upgrade() {
                    let released = blocks.lock().unwrap().take();
                    drop(released);
                }
            });
            blocks
        });
        Self {
            probe_order: header_windows(session.fragment_starts(), source.size),
            session,
            generation,
            size: source.size,
            blocks,
            done,
        }
    }

    async fn fetch(
        &self,
        offset: u64,
        length: usize,
        cancel: &CancellationToken,
    ) -> MediaResult<ReadBuffer> {
        if cancel.is_cancelled() {
            return Err(MediaError::Cancelled);
        }
        self.session
            .read_at(self.generation, offset, length, WorkPriority::Visible)?
            .wait_drained(cancel)
            .await
    }

    pub(super) async fn read(
        &self,
        offset: u64,
        length: usize,
        cancel: &CancellationToken,
    ) -> MediaResult<Vec<u8>> {
        let end = offset
            .checked_add(length as u64)
            .ok_or(MediaError::InvalidInput)?;
        if length > READ_BLOCK_BYTES || end > self.size {
            return Err(MediaError::InvalidInput);
        }
        let Some(blocks) = &self.blocks else {
            return Ok(self.fetch(offset, length, cancel).await?.bytes()?.to_vec());
        };
        let mut output = Vec::with_capacity(length);
        while output.len() < length {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let start = offset + output.len() as u64;
            let base = start / READ_BLOCK_BYTES as u64 * READ_BLOCK_BYTES as u64;
            let len = (self.size - base).min(READ_BLOCK_BYTES as u64) as usize;
            let lo = (start - base) as usize;
            let hi = len.min(lo + length - output.len());
            let (task, next_blocks) = {
                let mut lock = blocks.lock().unwrap();
                let queue = lock.as_mut().ok_or(MediaError::Cancelled)?;
                if let Some(i) = queue.ready.iter().position(|(at, _)| *at == base) {
                    let block = queue.ready.remove(i).unwrap();
                    output.extend_from_slice(&block.1.bytes()?[lo..hi]);
                    queue.ready.push_back(block);
                    continue;
                }
                queue.demand(self, base, len)?
            };
            let buffer = task.wait_drained(cancel).await?;
            let mut lock = blocks.lock().unwrap();
            let queue = lock.as_mut().ok_or(MediaError::Cancelled)?;
            output.extend_from_slice(&buffer.bytes()?[lo..hi]);
            let limit = if self.probe_order.is_empty() {
                BLOCKS
            } else {
                INDEXED_BLOCKS
            };
            if queue.ready.len() == limit {
                queue.ready.pop_front();
            }
            queue.ready.push_back((base, buffer));
            // A prefetch promoted to demand holds its original slot until
            // completion. Refill only after the underlying read has drained.
            queue.prefetch(self, base, next_blocks);
        }
        Ok(output)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.done.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn fragment_headers_are_sparse_and_bounded_by_eof() {
        let b = READ_BLOCK_BYTES as u64;
        let end = b * 9 + 137;
        assert!(header_windows(vec![], end).is_empty());
        assert_eq!(
            header_windows(vec![84, 2 * b, 2 * b + 10, 6 * b + 3, end - 1], end),
            vec![
                (0, [9 * b, 2 * b]),
                (2 * b, [6 * b, b]),
                (6 * b, [b, 2 * b]),
                (9 * b, [2 * b, 6 * b])
            ]
        );
    }

    #[derive(Default)]
    struct Source {
        reads: AtomicUsize,
        closes: AtomicUsize,
        indexed: bool,
    }

    impl MediaSource for Source {
        fn reuse_decoder_blocks(&self) -> bool {
            true
        }

        fn fragment_starts(&self) -> Vec<u64> {
            if self.indexed {
                vec![1024, 8 * READ_BLOCK_BYTES as u64]
            } else {
                vec![]
            }
        }

        fn descriptor(&self) -> SourceDescriptor {
            SourceDescriptor {
                identity: SourceIdentity::Versioned {
                    source_id: "fixture".into(),
                    version: "1".into(),
                },
                representation: Representation::Original,
                size: READ_BLOCK_BYTES as u64 * 19 + 3,
                channel: ReadChannel::Pinned,
            }
        }
        fn read_at(
            &self,
            offset: u64,
            len: usize,
            _: CancellationToken,
        ) -> BoxFuture<'_, MediaResult<SourceRead>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            assert!(len <= READ_BLOCK_BYTES);
            Box::pin(async move {
                Ok(SourceRead {
                    source: self.descriptor(),
                    bytes: vec![(offset / READ_BLOCK_BYTES as u64) as u8; len].into(),
                })
            })
        }
        fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn indexed_probe_and_first_decode_share_the_header_walk() -> MediaResult<()> {
        let source = Arc::new(Source {
            indexed: true,
            ..Default::default()
        });
        let session = MediaSession::open(source.clone())?;
        let generation = session.command(MediaCommand::Play)?.generation;
        let reader = Reader::new(session.clone(), generation);
        let stop = CancellationToken::new();
        let step = READ_BLOCK_BYTES as u64;
        for i in 0..=19 {
            assert_eq!(reader.read(i * step, 1, &stop).await?, [i as u8]);
        }
        let before = source.reads.load(Ordering::SeqCst);
        for i in [0, 19, 8, 1, 2] {
            assert_eq!(reader.read(i * step, 1, &stop).await?, [i as u8]);
        }
        assert_eq!(source.reads.load(Ordering::SeqCst), before);
        assert_eq!(session.snapshot().budget.compressed_bytes, 19 * step + 3);
        assert_eq!(session.close().await?, Default::default());
        assert_eq!(session.snapshot().budget, Default::default());
        Ok(())
    }

    #[tokio::test]
    async fn charged_blocks_are_current_bounded_and_retired_even_while_idle() -> MediaResult<()> {
        let source = Arc::new(Source::default());
        let session = MediaSession::open(source.clone())?;
        let generation = session.command(MediaCommand::Play)?.generation;
        let reader = Reader::new(session.clone(), generation);
        let cancel = CancellationToken::new();
        let step = READ_BLOCK_BYTES as u64;
        assert_eq!(reader.read(step - 1, 3, &cancel).await?, [0, 1, 1]);
        assert_eq!(reader.read(step, 2, &cancel).await?, [1, 1]);
        assert!((2..=4).contains(&source.reads.load(Ordering::SeqCst)));
        for i in 2..19 {
            assert_eq!(reader.read(i * step, 1, &cancel).await?, [i as u8]);
        }
        assert_eq!(reader.read(19 * step, 3, &cancel).await?, [19; 3]);
        assert_eq!(
            session.snapshot().budget.compressed_bytes,
            (BLOCKS as u64 - 1) * step + 3
        );
        let next = session.command(MediaCommand::Seek { position_us: 200 })?;
        assert!(reader.read(19 * step, 1, &cancel).await.is_err());
        let second = Reader::new(session.clone(), next.generation);
        assert_eq!(second.read(19 * step, 1, &cancel).await?, [19]);
        assert_eq!(source.reads.load(Ordering::SeqCst), 21);
        cancel.cancel();
        assert_eq!(
            second.read(19 * step, 1, &cancel).await,
            Err(MediaError::Cancelled)
        );
        let close = tokio::time::timeout(std::time::Duration::from_secs(2), session.close())
            .await
            .unwrap()?;
        assert_eq!(close, MediaCloseResult::default());
        assert_eq!(session.snapshot().budget, Default::default());
        assert_eq!(source.closes.load(Ordering::SeqCst), 1);
        Ok(())
    }
}
