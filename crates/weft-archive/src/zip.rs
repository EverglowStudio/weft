use crate::{
    index::{Index, IndexedPage, Locator, image_name},
    session::Shared,
    types::IO_SLICE,
    *,
};
use rc_zip::{
    error::{Error, FormatError},
    fsm::{ArchiveFsm, EntryFsm, FsmResult},
    parse::{Archive, Entry, Method},
};
use std::sync::Arc;
use weft_media::{CancellationToken, ResourceLease, WorkPriority};

fn zip_error(error: Error) -> ArchiveError {
    match error {
        Error::Unsupported(_) => ArchiveError::Unsupported,
        Error::Format(FormatError::WrongChecksum { .. } | FormatError::WrongSize { .. }) => {
            ArchiveError::Integrity
        }
        _ => ArchiveError::Format,
    }
}

pub(crate) async fn open(
    shared: Arc<Shared>,
    cancel: CancellationToken,
    lease: ResourceLease,
) -> ArchiveResult<Index> {
    let mut fsm = ArchiveFsm::new(shared.source.size);
    let mut read_bytes = 0u64;
    let mut steps = 0u32;
    let archive = loop {
        shared.check(1, &cancel)?;
        steps += 1;
        if steps > 1024 {
            return Err(ArchiveError::Limit(Limit::IndexBytes));
        }
        if let Some(offset) = fsm.wants_read() {
            let available = shared
                .source
                .size
                .checked_sub(offset)
                .ok_or(ArchiveError::Format)?;
            let count = fsm
                .space()
                .len()
                .min(IO_SLICE)
                .min(available.min(usize::MAX as u64) as usize);
            if count == 0 {
                return Err(ArchiveError::Format);
            }
            read_bytes += count as u64;
            if read_bytes > MAX_INDEX_READ_BYTES {
                return Err(ArchiveError::Limit(Limit::IndexBytes));
            }
            let bytes = shared
                .read(offset, count, 1, &cancel, WorkPriority::Visible)
                .await?;
            fsm.space()[..count].copy_from_slice(bytes.bytes()?);
            fsm.fill(count);
        }
        match archive_step(fsm).await? {
            FsmResult::Continue(next) => fsm = next,
            FsmResult::Done(archive) => break archive,
        }
    };
    shared.check(1, &cancel)?;
    let mut info = shared.base_info(
        ArchiveFormat::Zip,
        ArchiveAccess::IndexedEntry,
        "rc-zip 5.4.1 (Store/Deflate)".into(),
    );
    info.index_source_bytes = read_bytes;
    let mut pages = Vec::new();
    let mut name_bytes = 0usize;
    // The parser is bounded by cumulative input before allocating metadata from
    // it. Its directory vector grows from parsed headers, not the declared count.
    // Admission additionally caps records and names before publishing the index.
    for (ordinal, entry) in archive.entries().enumerate() {
        if ordinal >= MAX_ENTRIES {
            return Err(ArchiveError::Limit(Limit::Entries));
        }
        shared.check(1, &cancel)?;
        info.entry_count += 1;
        name_bytes += entry.name.len();
        if entry.name.len() > MAX_NAME_BYTES || name_bytes > MAX_INDEX_NAME_BYTES {
            return Err(ArchiveError::Limit(Limit::Names));
        }
        if !entry.kind().is_file() || !image_name(&entry.name) {
            continue;
        }
        let availability = if entry.flags & 1 != 0 {
            PageAvailability::Encrypted
        } else if !matches!(entry.method, Method::Store | Method::Deflate) {
            PageAvailability::UnsupportedCompression
        } else if entry.uncompressed_size > MAX_PAGE_BYTES || entry.compressed_size > MAX_PAGE_BYTES
        {
            PageAvailability::TooLarge
        } else {
            PageAvailability::Readable
        };
        pages.push(IndexedPage {
            info: PageInfo {
                id: PageId {
                    archive_key: info.archive_key.clone(),
                    entry: ordinal as u32,
                },
                name: entry.name.clone(),
                encoded_size: entry.uncompressed_size,
                archive_compressed_size: Some(entry.compressed_size),
                crc32: Some(entry.crc32),
                availability,
            },
            locator: Locator::Zip(entry.clone()),
        });
    }
    drop(archive);
    Index {
        pages,
        info,
        _lease: lease,
    }
    .finish()
}

async fn archive_step(fsm: ArchiveFsm) -> ArchiveResult<FsmResult<ArchiveFsm, Archive>> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::task::spawn_blocking(move || {
            without_input_tracing(|| fsm.process().map_err(zip_error))
        })
        .await
        .map_err(|_| ArchiveError::Worker)?
    }
    #[cfg(target_arch = "wasm32")]
    {
        yield_realm().await;
        without_input_tracing(|| fsm.process().map_err(zip_error))
    }
}

pub(crate) async fn read_page(
    shared: Arc<Shared>,
    generation: u64,
    cancel: CancellationToken,
    priority: WorkPriority,
    entry: Entry,
) -> ArchiveResult<(Vec<u8>, ReadCost)> {
    if entry.uncompressed_size > MAX_PAGE_BYTES || entry.compressed_size > MAX_PAGE_BYTES {
        return Err(ArchiveError::Limit(Limit::PageBytes));
    }
    let expected = entry.uncompressed_size as usize;
    let expected_crc = entry.crc32;
    let mut offset = entry.header_offset;
    // Local header/extra fields/data descriptor and one block of lookahead.
    let read_limit = entry.compressed_size + 256 * 1024;
    let mut fsm = EntryFsm::new(Some(entry), None);
    let mut output = vec![0; expected + 1];
    let mut filled = 0usize;
    let mut input_bytes = 0u64;
    let mut steps = 0u32;
    let mut idle_steps = 0u8;
    loop {
        shared.check(generation, &cancel)?;
        steps += 1;
        if steps > 8192 {
            return Err(ArchiveError::Format);
        }
        let mut supplied = 0;
        if fsm.wants_read() {
            let available = shared
                .source
                .size
                .checked_sub(offset)
                .ok_or(ArchiveError::Format)?;
            let count = fsm
                .space()
                .len()
                .min(IO_SLICE)
                .min(available.min(usize::MAX as u64) as usize)
                // EntryFsm::wants_read only reports input-buffer space. It can
                // remain true while process drains buffered Deflate output.
                // Exhausting the input allowance must stop reads, not decoding.
                .min((read_limit - input_bytes) as usize);
            if count > 0 {
                input_bytes += count as u64;
                let bytes = shared
                    .read(offset, count, generation, &cancel, priority)
                    .await?;
                fsm.space()[..count].copy_from_slice(bytes.bytes()?);
                fsm.fill(count);
                offset += count as u64;
                supplied = count;
            }
        }
        let (next, returned, written, consumed) = entry_step(fsm, output, filled).await?;
        output = returned;
        filled += written;
        if filled > expected {
            return Err(ArchiveError::Integrity);
        }
        match next {
            Some(next) => {
                idle_steps = if supplied == 0 && written == 0 && consumed == 0 {
                    idle_steps + 1
                } else {
                    0
                };
                // Allow metadata/validation transitions, but reject a truncated
                // entry that indefinitely asks for input after source EOF or
                // the bounded header/compressed-data allowance is exhausted.
                if idle_steps > 8 {
                    return Err(if input_bytes == read_limit {
                        ArchiveError::Limit(Limit::PageBytes)
                    } else {
                        ArchiveError::Format
                    });
                }
                fsm = next;
            }
            None => break,
        }
    }
    shared.check(generation, &cancel)?;
    output.truncate(filled);
    // rc-zip treats a zero CRC as absent. CBZ requires the central directory CRC,
    // including a real zero, so validate it unconditionally with a mature hash.
    if filled != expected || crc32fast::hash(&output) != expected_crc {
        return Err(ArchiveError::Integrity);
    }
    Ok((
        output,
        ReadCost {
            access: ArchiveAccess::IndexedEntry,
            cache_hit: false,
            source_bytes: input_bytes,
            discarded_bytes: 0,
            entries_visited: 1,
        },
    ))
}

type EntryStep = (Option<EntryFsm>, Vec<u8>, usize, usize);

async fn entry_step(fsm: EntryFsm, output: Vec<u8>, filled: usize) -> ArchiveResult<EntryStep> {
    fn process(fsm: EntryFsm, mut output: Vec<u8>, filled: usize) -> ArchiveResult<EntryStep> {
        let end = (filled + IO_SLICE).min(output.len());
        match without_input_tracing(|| fsm.process(&mut output[filled..end]).map_err(zip_error))? {
            FsmResult::Continue((next, outcome)) => Ok((
                Some(next),
                output,
                outcome.bytes_written,
                outcome.bytes_read,
            )),
            FsmResult::Done(_) => Ok((None, output, 0, 0)),
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::task::spawn_blocking(move || process(fsm, output, filled))
            .await
            .map_err(|_| ArchiveError::Worker)?
    }
    #[cfg(target_arch = "wasm32")]
    {
        yield_realm().await;
        process(fsm, output, filled)
    }
}

fn without_input_tracing<T>(work: impl FnOnce() -> T) -> T {
    // rc-zip has dependency TRACE events containing header names and raw bytes.
    // Suppress only these synchronous parser calls, without changing the host's
    // subscriber or silencing unrelated asynchronous work.
    tracing::dispatcher::with_default(&tracing::Dispatch::none(), work)
}

#[cfg(target_arch = "wasm32")]
async fn yield_realm() {
    // One bounded FSM/output step per executor turn. Hosts should locate this
    // library in their media Worker, not run a whole archive on the UI thread.
    let mut yielded = false;
    futures::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}
