//! Narrow libarchive read-only ABI adapter. Handles/callbacks stay on one blocking
//! worker. No arbitrary pathname extraction, subprocess, archive writer or fork.
use crate::{
    index::{Index, IndexedPage, Locator, image_name},
    session::Shared,
    types::IO_SLICE,
    *,
};
use libc::{c_char, c_int, c_void, mode_t};
use std::{
    cell::UnsafeCell,
    ffi::CStr,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::NonNull,
    sync::Arc,
};
use weft_media::{CancellationToken, READ_BLOCK_BYTES, ReadBuffer, ResourceLease, WorkPriority};

const OK: c_int = 0;
const EOF: c_int = 1;
const FATAL: i64 = -30;

// Signatures follow libarchive/archive.h and archive_entry.h. libc supplies the
// target-specific mode_t (notably different on Darwin and Linux).
#[link(name = "archive")]
unsafe extern "C" {
    fn archive_version_string() -> *const c_char;
    fn archive_read_new() -> *mut c_void;
    fn archive_read_support_filter_none(a: *mut c_void) -> c_int;
    fn archive_read_support_format_rar(a: *mut c_void) -> c_int;
    fn archive_read_support_format_rar5(a: *mut c_void) -> c_int;
    fn archive_read_support_format_7zip(a: *mut c_void) -> c_int;
    fn archive_read_set_callback_data(a: *mut c_void, data: *mut c_void) -> c_int;
    fn archive_read_set_read_callback(
        a: *mut c_void,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, *mut c_void, *mut *const c_void) -> isize,
        >,
    ) -> c_int;
    fn archive_read_set_seek_callback(
        a: *mut c_void,
        callback: Option<unsafe extern "C" fn(*mut c_void, *mut c_void, i64, c_int) -> i64>,
    ) -> c_int;
    fn archive_read_set_skip_callback(
        a: *mut c_void,
        callback: Option<unsafe extern "C" fn(*mut c_void, *mut c_void, i64) -> i64>,
    ) -> c_int;
    fn archive_read_open1(a: *mut c_void) -> c_int;
    fn archive_read_next_header(a: *mut c_void, entry: *mut *mut c_void) -> c_int;
    fn archive_read_data(a: *mut c_void, buffer: *mut c_void, size: usize) -> isize;
    fn archive_read_data_skip(a: *mut c_void) -> c_int;
    fn archive_read_close(a: *mut c_void) -> c_int;
    fn archive_read_free(a: *mut c_void) -> c_int;
    fn archive_error_string(a: *mut c_void) -> *const c_char;
    fn archive_format(a: *mut c_void) -> c_int;
    fn archive_entry_pathname_utf8(entry: *mut c_void) -> *const c_char;
    fn archive_entry_size(entry: *mut c_void) -> i64;
    fn archive_entry_size_is_set(entry: *mut c_void) -> c_int;
    fn archive_entry_filetype(entry: *mut c_void) -> mode_t;
    fn archive_entry_is_encrypted(entry: *mut c_void) -> c_int;
    fn archive_entry_hardlink(entry: *mut c_void) -> *const c_char;
}

pub fn libarchive_version() -> String {
    // SAFETY: The library returns a process-lifetime, NUL-terminated static string.
    let pointer = unsafe { archive_version_string() };
    if pointer.is_null() {
        return "libarchive (version unavailable)".into();
    }
    unsafe { CStr::from_ptr(pointer) }
        .to_string_lossy()
        .into_owned()
}

struct Bridge {
    shared: Arc<Shared>,
    generation: u64,
    cancel: CancellationToken,
    priority: WorkPriority,
    runtime: tokio::runtime::Handle,
    offset: u64,
    bytes_read: u64,
    buffer: Option<ReadBuffer>,
    error: Option<ArchiveError>,
}

impl Bridge {
    fn read(&mut self) -> ArchiveResult<usize> {
        self.shared.check(self.generation, &self.cancel)?;
        // The previous callback's block is retained until this read callback.
        self.buffer.take();
        let count = (READ_BLOCK_BYTES - (self.offset % READ_BLOCK_BYTES as u64) as usize).min(
            self.shared
                .source
                .size
                .saturating_sub(self.offset)
                .min(usize::MAX as u64) as usize,
        );
        if count == 0 {
            return Ok(0);
        }
        if self.bytes_read + count as u64 > MAX_NATIVE_INPUT_BYTES {
            return Err(ArchiveError::Limit(Limit::NativeInputBytes));
        }
        let bytes = self.runtime.block_on(self.shared.read(
            self.offset,
            count,
            self.generation,
            &self.cancel,
            self.priority,
        ))?;
        self.offset += count as u64;
        self.bytes_read += count as u64;
        self.buffer = Some(bytes);
        Ok(count)
    }

    fn seek(&mut self, offset: i64, whence: c_int) -> ArchiveResult<i64> {
        self.shared.check(self.generation, &self.cancel)?;
        let base = match whence {
            libc::SEEK_SET => 0,
            libc::SEEK_CUR => self.offset,
            libc::SEEK_END => self.shared.source.size,
            _ => return Err(ArchiveError::Format),
        };
        let next = base as i128 + offset as i128;
        if next < 0 || next > self.shared.source.size as i128 {
            return Err(ArchiveError::Format);
        }
        self.offset = next as u64;
        Ok(self.offset as i64)
    }
}

unsafe extern "C" fn read_callback(
    _: *mut c_void,
    client: *mut c_void,
    out: *mut *const c_void,
) -> isize {
    if client.is_null() || out.is_null() {
        return -1;
    }
    // SAFETY: Reader owns a stable Box<Bridge> until archive_read_free finishes.
    // libarchive invokes callbacks synchronously on this sole blocking thread.
    let bridge = unsafe { &mut *client.cast::<Bridge>() };
    // SAFETY: out is libarchive's valid callback output slot.
    unsafe {
        *out = std::ptr::null();
    }
    match catch_unwind(AssertUnwindSafe(|| -> ArchiveResult<usize> {
        let count = bridge.read()?;
        if let Some(buffer) = &bridge.buffer {
            // SAFETY: Bytes owns stable backing storage retained until the next
            // read callback or archive teardown; no mutable alias is exposed.
            unsafe {
                *out = buffer.bytes()?.as_ptr().cast();
            }
        }
        Ok(count)
    })) {
        Ok(Ok(count)) => count as isize,
        Ok(Err(error)) => {
            bridge.error = Some(error);
            -1
        }
        Err(_) => {
            bridge.error = Some(ArchiveError::Worker);
            -1
        }
    }
}

unsafe extern "C" fn seek_callback(
    _: *mut c_void,
    client: *mut c_void,
    offset: i64,
    whence: c_int,
) -> i64 {
    if client.is_null() {
        return FATAL;
    }
    // SAFETY: Same stable, exclusively accessed callback owner as read_callback.
    let bridge = unsafe { &mut *client.cast::<Bridge>() };
    match catch_unwind(AssertUnwindSafe(|| bridge.seek(offset, whence))) {
        Ok(Ok(position)) => position,
        Ok(Err(error)) => {
            bridge.error = Some(error);
            FATAL
        }
        Err(_) => {
            bridge.error = Some(ArchiveError::Worker);
            FATAL
        }
    }
}

unsafe extern "C" fn skip_callback(_: *mut c_void, client: *mut c_void, request: i64) -> i64 {
    if client.is_null() {
        return FATAL;
    }
    // SAFETY: Same callback owner, with no callbacks retained after free.
    let bridge = unsafe { &mut *client.cast::<Bridge>() };
    match catch_unwind(AssertUnwindSafe(|| -> ArchiveResult<i64> {
        bridge.shared.check(bridge.generation, &bridge.cancel)?;
        if request < 0 {
            return Err(ArchiveError::Format);
        }
        let count = (request as u64).min(bridge.shared.source.size.saturating_sub(bridge.offset));
        bridge.offset += count;
        Ok(count as i64)
    })) {
        Ok(Ok(count)) => count,
        Ok(Err(error)) => {
            bridge.error = Some(error);
            FATAL
        }
        Err(_) => {
            bridge.error = Some(ArchiveError::Worker);
            FATAL
        }
    }
}

struct Reader {
    raw: Option<NonNull<c_void>>,
    // Foreign callbacks mutate the context while a Reader method is active.
    // UnsafeCell keeps that interior mutation legal; it is never shared across
    // threads and no Rust reference to Bridge survives a foreign call.
    bridge: Box<UnsafeCell<Bridge>>,
    format: ArchiveFormat,
}

struct Header {
    name: String,
    size: u64,
    regular: bool,
    encrypted: bool,
}

impl Reader {
    fn new(bridge: Bridge, format: ArchiveFormat) -> ArchiveResult<Self> {
        // SAFETY: Creates a uniquely owned opaque read handle.
        let raw = NonNull::new(unsafe { archive_read_new() }).ok_or(ArchiveError::Worker)?;
        let reader = Self {
            raw: Some(raw),
            bridge: Box::new(UnsafeCell::new(bridge)),
            format,
        };
        let data = reader.bridge.get().cast();
        // SAFETY: The handle is live and exclusively owned. Box address does not
        // move with Reader, and Drop frees the handle before dropping that Box.
        unsafe {
            let a = raw.as_ptr();
            reader.status(archive_read_support_filter_none(a))?;
            match format {
                ArchiveFormat::Rar => {
                    reader.status(archive_read_support_format_rar(a))?;
                    reader.status(archive_read_support_format_rar5(a))?;
                }
                ArchiveFormat::SevenZip => reader.status(archive_read_support_format_7zip(a))?,
                ArchiveFormat::Zip => return Err(ArchiveError::Unsupported),
            }
            reader.status(archive_read_set_callback_data(a, data))?;
            reader.status(archive_read_set_read_callback(a, Some(read_callback)))?;
            reader.status(archive_read_set_seek_callback(a, Some(seek_callback)))?;
            reader.status(archive_read_set_skip_callback(a, Some(skip_callback)))?;
            reader.status(archive_read_open1(a))?;
        }
        Ok(reader)
    }

    fn raw(&self) -> *mut c_void {
        self.raw.expect("live Reader").as_ptr()
    }

    fn context(&self) -> &Bridge {
        // SAFETY: Called only outside a libarchive call. This reader and all its
        // callbacks run synchronously on one worker; references never cross a
        // foreign call that could mutate the context.
        unsafe { &*self.bridge.get() }
    }

    fn error(&self) -> ArchiveError {
        if let Some(error) = &self.context().error {
            return error.clone();
        }
        // SAFETY: The error string belongs to this live handle and is inspected
        // before any other libarchive call. It is never logged with input names.
        let pointer = unsafe { archive_error_string(self.raw()) };
        if pointer.is_null() {
            return ArchiveError::Format;
        }
        let text = unsafe { CStr::from_ptr(pointer) }
            .to_string_lossy()
            .to_ascii_lowercase();
        if text.contains("encrypt") || text.contains("passphrase") || text.contains("password") {
            ArchiveError::Encrypted
        } else if text.contains("crc") || text.contains("checksum") {
            ArchiveError::Integrity
        } else if text.contains("unsupported")
            || text.contains("not support")
            || text.contains("support unavailable")
        {
            ArchiveError::Unsupported
        } else {
            ArchiveError::Format
        }
    }
    fn status(&self, code: c_int) -> ArchiveResult<()> {
        if code == OK {
            Ok(())
        } else {
            Err(self.error())
        }
    }

    fn next(&mut self) -> ArchiveResult<Option<Header>> {
        self.context()
            .shared
            .check(self.context().generation, &self.context().cancel)?;
        let mut entry = std::ptr::null_mut();
        // SAFETY: entry is an initialized output slot; returned entry is owned
        // by the live reader until the next header/free and never leaves this call.
        let code = unsafe { archive_read_next_header(self.raw(), &mut entry) };
        if code == EOF {
            return Ok(None);
        }
        self.status(code)?;
        if entry.is_null() {
            return Err(ArchiveError::Format);
        }
        unsafe {
            let actual = archive_format(self.raw()) & 0xff0000;
            let matches = match self.format {
                ArchiveFormat::Rar => actual == 0xd0000 || actual == 0x100000,
                ArchiveFormat::SevenZip => actual == 0xe0000,
                ArchiveFormat::Zip => false,
            };
            if !matches {
                return Err(ArchiveError::Format);
            }
            if archive_entry_size_is_set(entry) == 0 {
                return Err(ArchiveError::Unsupported);
            }
            let size =
                u64::try_from(archive_entry_size(entry)).map_err(|_| ArchiveError::Format)?;
            let name = archive_entry_pathname_utf8(entry);
            if name.is_null() {
                return Err(ArchiveError::Unsupported);
            }
            let name = CStr::from_ptr(name)
                .to_str()
                .map_err(|_| ArchiveError::Format)?;
            if name.len() > MAX_NAME_BYTES {
                return Err(ArchiveError::Limit(Limit::Names));
            }
            Ok(Some(Header {
                name: name.to_owned(),
                size,
                regular: archive_entry_filetype(entry) == libc::S_IFREG
                    && archive_entry_hardlink(entry).is_null(),
                encrypted: archive_entry_is_encrypted(entry) > 0,
            }))
        }
    }

    fn skip(&mut self) -> ArchiveResult<()> {
        // SAFETY: Only skips data in the live reader, without filesystem writes.
        self.status(unsafe { archive_read_data_skip(self.raw()) })
    }

    fn read(&mut self, output: &mut [u8]) -> ArchiveResult<usize> {
        self.context()
            .shared
            .check(self.context().generation, &self.context().cancel)?;
        // SAFETY: output is initialized, writable and exclusively borrowed for
        // exactly the supplied length; libarchive does not retain this pointer.
        let count =
            unsafe { archive_read_data(self.raw(), output.as_mut_ptr().cast(), output.len()) };
        if count < 0 {
            return Err(self.error());
        }
        if count as usize > output.len() {
            return Err(ArchiveError::Worker);
        }
        self.context()
            .shared
            .check(self.context().generation, &self.context().cancel)?;
        Ok(count as usize)
    }

    fn finish(mut self) -> ArchiveResult<u64> {
        let bytes = self.context().bytes_read;
        // SAFETY: Close runs before free; both are synchronous and the callback
        // owner stays live. Take prevents Drop from freeing the handle twice.
        let code = unsafe { archive_read_close(self.raw()) };
        let error = (code != OK).then(|| self.error());
        let raw = self.raw.take().ok_or(ArchiveError::Worker)?;
        let freed = unsafe { archive_read_free(raw.as_ptr()) };
        if error.is_some() || freed != OK {
            self.context().shared.record_cleanup();
            return Err(error.unwrap_or(ArchiveError::Worker));
        }
        Ok(bytes)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(raw) = self.raw.take() {
            // SAFETY: All uses and callbacks finished on this thread. The Box
            // remains alive during free, including library-driven close callbacks.
            if unsafe { archive_read_free(raw.as_ptr()) } != OK {
                self.context().shared.record_cleanup();
            }
        }
    }
}

fn bridge(
    shared: Arc<Shared>,
    generation: u64,
    cancel: CancellationToken,
    priority: WorkPriority,
) -> Bridge {
    Bridge {
        shared,
        generation,
        cancel,
        priority,
        runtime: tokio::runtime::Handle::current(),
        offset: 0,
        bytes_read: 0,
        buffer: None,
        error: None,
    }
}

async fn decode_thread<T: Send + 'static>(
    work: impl FnOnce() -> ArchiveResult<T> + Send + 'static,
) -> ArchiveResult<T> {
    let (send, receive) = tokio::sync::oneshot::channel();
    // Callbacks await `weft-media` sources, which may themselves use spawn_blocking.
    // A dedicated, admitted decoder thread avoids starving a host's small
    // blocking pool with two readers waiting for that very same pool's I/O.
    std::thread::Builder::new()
        .name("weft-archive".into())
        .spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(work)).unwrap_or(Err(ArchiveError::Worker));
            let _ = send.send(result);
        })
        .map_err(|_| ArchiveError::Worker)?;
    receive.await.map_err(|_| ArchiveError::Worker)?
}

pub(crate) async fn open(
    shared: Arc<Shared>,
    cancel: CancellationToken,
    lease: ResourceLease,
    format: ArchiveFormat,
) -> ArchiveResult<Index> {
    if shared.source.size > i64::MAX as u64 {
        return Err(ArchiveError::Unsupported);
    }
    let io = bridge(shared.clone(), 1, cancel.clone(), WorkPriority::Visible);
    decode_thread(move || {
        let mut reader = Reader::new(io, format)?;
        let mut info = shared.base_info(
            format,
            ArchiveAccess::SequentialReplay,
            libarchive_version(),
        );
        let mut pages = Vec::new();
        let mut names = 0usize;
        let mut declared = 0u64;
        while let Some(header) = reader.next()? {
            if info.entry_count as usize >= MAX_ENTRIES {
                return Err(ArchiveError::Limit(Limit::Entries));
            }
            let ordinal = info.entry_count;
            info.entry_count += 1;
            names += header.name.len();
            if names > MAX_INDEX_NAME_BYTES {
                return Err(ArchiveError::Limit(Limit::Names));
            }
            declared = declared
                .checked_add(header.size)
                .ok_or(ArchiveError::Limit(Limit::SequentialBytes))?;
            if declared > MAX_SEQUENTIAL_BYTES {
                return Err(ArchiveError::Limit(Limit::SequentialBytes));
            }
            if header.regular && image_name(&header.name) {
                pages.push(IndexedPage {
                    info: PageInfo {
                        id: PageId {
                            archive_key: info.archive_key.clone(),
                            entry: ordinal,
                        },
                        name: header.name,
                        encoded_size: header.size,
                        archive_compressed_size: None,
                        crc32: None,
                        availability: if header.encrypted {
                            PageAvailability::Encrypted
                        } else if header.size > MAX_PAGE_BYTES {
                            PageAvailability::TooLarge
                        } else {
                            PageAvailability::Readable
                        },
                    },
                    locator: Locator::Native,
                });
            }
            reader.skip()?;
        }
        info.index_source_bytes = reader.finish()?;
        shared.check(1, &cancel)?;
        Index {
            pages,
            info,
            _lease: lease,
        }
        .finish()
    })
    .await
}

pub(crate) async fn read_page(
    shared: Arc<Shared>,
    generation: u64,
    cancel: CancellationToken,
    priority: WorkPriority,
    format: ArchiveFormat,
    page: PageInfo,
) -> ArchiveResult<(Vec<u8>, ReadCost)> {
    let io = bridge(shared.clone(), generation, cancel.clone(), priority);
    decode_thread(move || {
        let mut reader = Reader::new(io, format)?;
        let mut discarded = 0u64;
        let mut declared = 0u64;
        let mut scratch = [0u8; IO_SLICE];
        for ordinal in 0..=page.id.entry {
            let header = reader.next()?.ok_or(ArchiveError::Integrity)?;
            if header.encrypted {
                return Err(ArchiveError::Encrypted);
            }
            declared = declared
                .checked_add(header.size)
                .ok_or(ArchiveError::Limit(Limit::SequentialBytes))?;
            if declared > MAX_SEQUENTIAL_BYTES {
                return Err(ArchiveError::Limit(Limit::SequentialBytes));
            }
            let target = ordinal == page.id.entry;
            if target
                && (!header.regular || header.name != page.name || header.size != page.encoded_size)
            {
                return Err(ArchiveError::Integrity);
            }
            if !header.regular {
                // RAR5 rejects data reads on directories. Keep their original
                // ordinals, but let the library skip non-payload entries. All
                // regular files still decode below to retain solid history.
                reader.skip()?;
                continue;
            }
            let mut output = if target {
                Vec::with_capacity(page.encoded_size as usize)
            } else {
                Vec::new()
            };
            let mut count = 0u64;
            loop {
                let n = reader.read(&mut scratch)?;
                if n == 0 {
                    break;
                }
                count += n as u64;
                if count > header.size {
                    return Err(ArchiveError::Integrity);
                }
                if discarded + count > MAX_SEQUENTIAL_BYTES {
                    return Err(ArchiveError::Limit(Limit::SequentialBytes));
                }
                if target {
                    output.extend_from_slice(&scratch[..n]);
                }
            }
            if count != header.size {
                return Err(ArchiveError::Integrity);
            }
            if target {
                let source_bytes = reader.finish()?;
                shared.check(generation, &cancel)?;
                return Ok((
                    output,
                    ReadCost {
                        access: ArchiveAccess::SequentialReplay,
                        cache_hit: false,
                        source_bytes,
                        discarded_bytes: discarded,
                        entries_visited: ordinal + 1,
                    },
                ));
            }
            discarded += count;
        }
        Err(ArchiveError::Integrity)
    })
    .await
}
