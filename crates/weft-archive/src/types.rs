use weft_media::{MediaError, SourceDescriptor};

pub const MAX_ENTRIES: usize = 4096;
pub const MAX_INDEX_READ_BYTES: u64 = 512 * 1024;
pub const MAX_INDEX_NAME_BYTES: usize = 256 * 1024;
pub const MAX_NAME_BYTES: usize = 1024;
pub const MAX_INDEX_PAGE: usize = 128;
pub const MAX_PAGE_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_CACHE_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_CACHE_PAGES: usize = 4;
pub const MAX_PAGE_JOBS: usize = 2;
pub const MAX_STRIP_VISIBLE: usize = 8;
pub const MAX_SEQUENTIAL_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_NATIVE_INPUT_BYTES: u64 = 64 * 1024 * 1024;
/// Conservative reservation for bounded parser metadata and its transient copies.
/// This is logical `weft-media` accounting, not allocator/RSS instrumentation.
pub(crate) const INDEX_RESERVATION: u64 = 8 * 1024 * 1024;
pub(crate) const PAGE_SCRATCH: u64 = 512 * 1024;
pub(crate) const IO_SLICE: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveFormat {
    Zip,
    Rar,
    SevenZip,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveAccess {
    IndexedEntry,
    /// No random-entry guarantee, including non-solid inputs. Backward misses
    /// reopen and replay. The host libarchive API does not expose a solid flag.
    SequentialReplay,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveInfo {
    pub source: SourceDescriptor,
    pub archive_key: String,
    pub format: ArchiveFormat,
    pub access: ArchiveAccess,
    pub backend: String,
    pub page_count: u32,
    pub entry_count: u32,
    pub skipped_entries: u32,
    pub index_source_bytes: u64,
    /// None means unmeasured, never zero. Native decoder dictionaries are not
    /// controllable through the public libarchive API used by this adapter.
    pub decoder_scratch_bytes: Option<u64>,
}

/// Original archive order identifies entries, including duplicate names.
/// The key binds source identity/version, size and representation.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct PageId {
    pub archive_key: String,
    pub entry: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageAvailability {
    Readable,
    Encrypted,
    UnsupportedCompression,
    TooLarge,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageInfo {
    pub id: PageId,
    pub name: String,
    /// Size after archive decompression, before image decoding.
    pub encoded_size: u64,
    pub archive_compressed_size: Option<u64>,
    pub crc32: Option<u32>,
    pub availability: PageAvailability,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageCursor {
    pub archive_key: String,
    pub next: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexPage {
    pub pages: Vec<PageInfo>,
    pub next: Option<PageCursor>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadCost {
    pub access: ArchiveAccess,
    pub cache_hit: bool,
    pub source_bytes: u64,
    pub discarded_bytes: u64,
    pub entries_visited: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadingMode {
    #[default]
    Paged,
    DoublePage,
    VerticalStrip,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadingDirection {
    #[default]
    LeftToRight,
    RightToLeft,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Turn {
    #[default]
    Forward,
    Backward,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReaderState {
    pub generation: u64,
    pub mode: ReadingMode,
    pub direction: ReadingDirection,
    pub page_count: u32,
    pub first: u32,
    /// Bounded natural-order ranks; DoublePage applies reading direction.
    pub visible: Vec<u32>,
    /// At most two ranks. Admission remains explicit, bounded and cancellable.
    pub prefetch: Vec<u32>,
    pub closed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Limit {
    IndexBytes,
    Entries,
    Names,
    PageBytes,
    SequentialBytes,
    NativeInputBytes,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ArchiveError {
    #[error(transparent)]
    Media(#[from] MediaError),
    #[error("archive exceeds its declared {0:?} limit")]
    Limit(Limit),
    #[error("archive or entry structure is invalid")]
    Format,
    #[error("archive entry size or checksum does not match")]
    Integrity,
    #[error("archive encryption is unsupported")]
    Encrypted,
    #[error("archive format or compression is unsupported by this backend/target")]
    Unsupported,
    #[error("archive cursor, page identity or reading command is invalid")]
    InvalidInput,
    #[error("archive source has no supported image-name entries")]
    NoPages,
    #[error("archive decoder worker failed")]
    Worker,
}

pub type ArchiveResult<T> = Result<T, ArchiveError>;
