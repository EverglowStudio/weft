//! Transport DTOs. These contain no catalog, cache, writeback, or publisher state.
use futures::future::BoxFuture;

pub const MAX_BLOCK_BYTES: usize = 256 * 1024;
pub const MAX_PAGE_ENTRIES: u32 = 128;
/// A bounded product cursor (64 KiB), JSON escaping and catalog identity envelope.
pub const MAX_DIRECTORY_CURSOR_BYTES: usize = 6 * 64 * 1024 + 4096;
pub const MAX_XATTR_BYTES: usize = 64 * 1024;
pub const MAX_XATTR_NAMES: usize = 128;
pub const MAX_DIRECTORY_LEASES: usize = 64;
pub const MAX_PENDING_OPERATIONS: usize = 64;
pub const MAX_METADATA_OPERATIONS: usize = 128;
pub const MAX_READ_OPERATIONS: usize = 64;
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum FailureCode {
    InvalidArgument,
    NotFound,
    AlreadyExists,
    NotDirectory,
    IsDirectory,
    NotEmpty,
    PermissionDenied,
    NoAttribute,
    TooLarge,
    NoSpace,
    Capacity,
    Conflict,
    Stale,
    Closed,
    Unavailable,
    DeadlineExceeded,
    ReplyLost,
    Io,
    Internal,
    Unsupported,
    NameTooLong,
    InvalidDirectoryCookie,
}

/// Local diagnostic origins. No host text, paths, identifiers or cursors are labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ResourceSite {
    BridgePending,
    BridgeReadPending,
    BridgeRetainTrack,
    BridgeRetainReserve,
    BridgeDirectoryCallbacks,
    DirectoryReclaimed,
    DirectoryPage,
    DirectoryEmptyPages,
    BridgePageParent,
    BridgePageTarget,
    BridgePageWire,
    BridgeCookie,
    HostCookie,
    BridgeOther,
    HostOther,
}

/// `used` includes outstanding reservations. Sites without a budget report zeros.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ResourceDiagnostic {
    pub site: ResourceSite,
    pub used: u64,
    pub limit: u64,
    pub reserved: u64,
}

impl ResourceDiagnostic {
    pub(crate) fn at(site: ResourceSite) -> Self {
        Self {
            site,
            used: 0,
            limit: 0,
            reserved: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum MountError {
    #[error("{code:?}: {message}")]
    Failure {
        code: FailureCode,
        message: String,
        resource: Option<ResourceDiagnostic>,
    },
}

impl MountError {
    pub fn new(code: FailureCode, message: impl Into<String>) -> Self {
        Self::Failure {
            code,
            message: message.into(),
            resource: None,
        }
    }

    pub(crate) fn with_resource(mut self, diagnostic: ResourceDiagnostic) -> Self {
        let Self::Failure { resource, .. } = &mut self;
        *resource = Some(diagnostic);
        self
    }

    pub(crate) fn with_host_origin(self) -> Self {
        let Self::Failure { ref code, .. } = self;
        let site = match code {
            FailureCode::InvalidDirectoryCookie => ResourceSite::HostCookie,
            FailureCode::Capacity | FailureCode::Stale => ResourceSite::HostOther,
            _ => return self,
        };
        self.with_resource(ResourceDiagnostic::at(site))
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(FailureCode::InvalidArgument, message)
    }
}

pub type Result<T> = std::result::Result<T, MountError>;
pub type MountFuture<'a, T> = BoxFuture<'a, Result<T>>;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ExtensionProcess {
    pub pid: u32,
    /// Kernel process start time, represented as seconds:microseconds.
    pub start_identity: String,
    pub launch_nonce: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct MountSession {
    pub mount_id: String,
    pub session_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct BootstrapRequest {
    pub mount_id: String,
    pub process: ExtensionProcess,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct AttachRequest {
    pub mount_id: String,
    pub path: String,
    pub process: ExtensionProcess,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct VolumeStatistics {
    pub block_size: u32,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub available_bytes: u64,
    pub total_files: u64,
    pub free_files: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum EntryKind {
    File,
    Directory,
    CycleLink,
    GenerationLink,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ItemFile {
    pub hash: String,
    pub size: u64,
    pub media_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ItemIdentity {
    pub occurrence_id: u64,
    pub file_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct Entry {
    pub occurrence_id: u64,
    pub file_id: u64,
    pub parent: u64,
    pub entry_id: Option<String>,
    pub canonical_item_id: String,
    pub name: String,
    pub kind: EntryKind,
    pub file: Option<ItemFile>,
    pub link_target: Option<String>,
    pub revision: u64,
    pub content_revision: Option<u64>,
    pub present: bool,
}

impl Entry {
    pub fn identity(&self) -> ItemIdentity {
        ItemIdentity {
            occurrence_id: self.occurrence_id,
            file_id: self.file_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct Attributes {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub flags: u32,
    pub size: u64,
    pub allocated_size: u64,
    pub link_count: u64,
    pub access_time_ns: i64,
    pub modify_time_ns: i64,
    pub change_time_ns: i64,
    pub birth_time_ns: i64,
    pub added_time_ns: i64,
    pub backup_time_ns: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct Snapshot {
    pub entry: Entry,
    pub attributes: Attributes,
    pub parent_file_id: u64,
    /// Native content identity, distinct from the stable public FileId. The host
    /// advances file incarnations only at remote publication boundaries, never
    /// for ordinary `weft-writeback` writes. Directories and links use their physical FileId.
    pub native_incarnation: u64,
    /// Assigned at the host's real query/mutation linearization point.
    pub sequence: u64,
    /// Exact host native lease. Only GetRoot, Lookup and mutation.item issue it.
    /// Bootstrap's independent session root pin and attribute-only DTOs do not.
    pub retain_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct AttributeUpdate {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub flags: Option<u32>,
    pub size: Option<u64>,
    pub access_time_ns: Option<i64>,
    pub modify_time_ns: Option<i64>,
    pub birth_time_ns: Option<i64>,
    pub added_time_ns: Option<i64>,
    pub backup_time_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct MountInfo {
    pub session: MountSession,
    pub root: Snapshot,
    pub volume_uuid: String,
    pub volume_name: String,
    pub statistics: VolumeStatistics,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ItemRequest {
    pub session: MountSession,
    pub item: ItemIdentity,
    /// Exact retained native incarnation; a newer catalog entry is not a fallback.
    pub native_incarnation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ReclaimRequest {
    pub target: ItemRequest,
    pub retain_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LookupRequest {
    pub target: ItemRequest,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct PageRequest {
    pub target: ItemRequest,
    pub through: String,
    pub limit: u32,
    /// None is a single independent page; FSKit callbacks always own a lease.
    pub lease_id: Option<String>,
    /// Include both directory snapshots independently of the child cursor.
    pub include_dots: bool,
}

impl PageRequest {
    /// The limit bounds child rows; the two optional snapshots also have to fit
    /// in the wire page. Oversized or zero requests are invalid.
    pub fn child_limit(&self) -> Option<u32> {
        (1..=MAX_PAGE_ENTRIES).contains(&self.limit).then(|| {
            if self.include_dots {
                self.limit.min(MAX_PAGE_ENTRIES - 2)
            } else {
                self.limit
            }
        })
    }

    /// The catalog has admitted this direct child under the requested directory.
    /// Its attribute snapshot may name a newer activation as its SQL parent.
    pub fn child_snapshot(&self, mut snapshot: Snapshot) -> Snapshot {
        snapshot.entry.parent = self.target.item.occurrence_id;
        snapshot.parent_file_id = self.target.item.file_id;
        snapshot
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct BeginDirectoryRequest {
    pub target: ItemRequest,
    pub lease_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DirectoryLease {
    pub lease_id: String,
    pub generation: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchLiveDirectoriesRequest {
    pub session: MountSession,
    pub after: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveDirectoryChanges {
    pub revision: u64,
    /// Physical anchors changed since the requested revision.
    pub roots: Vec<u64>,
    /// Beginning of the session-local directory alias range.
    pub first_alias: u64,
}

impl LiveDirectoryChanges {
    // The host checks this against the catalog's physical inode encoding.
    pub const ALIAS_ROOT_MASK: u64 = (1 << 37) - 1;

    pub fn affects_directory(&self, occurrence: u64) -> bool {
        if self.first_alias == 0 {
            return false;
        }
        let anchor = if occurrence >= self.first_alias {
            occurrence & Self::ALIAS_ROOT_MASK
        } else {
            occurrence
        };
        self.roots.contains(&anchor)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct NativeDirectoryChanges {
    pub revision: u64,
    pub native_ids: Vec<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct EndDirectoryRequest {
    pub session: MountSession,
    pub lease_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DirectoryDots {
    pub current: Snapshot,
    pub parent: Snapshot,
}

impl DirectoryDots {
    /// A public FileId may span physical directories in different generations.
    pub fn has_exact_parent(&self) -> bool {
        self.current.entry.kind == EntryKind::Directory
            && self.parent.entry.kind == EntryKind::Directory
            && self.parent.entry.occurrence_id == self.current.entry.parent
            && self.parent.entry.file_id == self.current.parent_file_id
            && self.parent.native_incarnation != 0
            && (self.current.entry.occurrence_id != self.parent.entry.occurrence_id
                || (self.current.entry.file_id == self.parent.entry.file_id
                    && self.current.native_incarnation == self.parent.native_incarnation))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DirectoryPage {
    pub entries: Vec<Snapshot>,
    pub through: String,
    pub has_more: bool,
    pub dots: Option<DirectoryDots>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct NativeDirectoryEntry {
    pub snapshot: Snapshot,
    pub next_cookie: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct NativeDirectoryPage {
    pub entries: Vec<NativeDirectoryEntry>,
    pub verifier: u64,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SetAttributesRequest {
    pub target: ItemRequest,
    pub operation_id: String,
    pub update: AttributeUpdate,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct XattrRequest {
    pub target: ItemRequest,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum XattrPolicy {
    Upsert,
    Create,
    Replace,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SetXattrRequest {
    pub target: ItemRequest,
    pub operation_id: String,
    pub name: String,
    pub value: Vec<u8>,
    pub policy: XattrPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum OpenMode {
    Read,
    Write,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct OpenRequest {
    pub target: ItemRequest,
    /// Client-assigned UUID. Same ID and payload returns the same owned handle.
    pub handle_id: String,
    pub mode: OpenMode,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct HandleRequest {
    pub session: MountSession,
    pub handle_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct OpenedHandle {
    pub handle_id: String,
    /// True only for an actual fixed reader. Read mode can also share a writer.
    pub immutable_reader: bool,
    pub snapshot: Snapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ReadRequest {
    pub handle: HandleRequest,
    pub offset: u64,
    pub length: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ReadResult {
    pub data: Vec<u8>,
    pub snapshot: Snapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct WriteRequest {
    pub handle: HandleRequest,
    pub operation_id: String,
    pub offset: u64,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct WriteResult {
    pub written: u32,
    pub snapshot: Snapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct TruncateRequest {
    pub handle: HandleRequest,
    pub operation_id: String,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CreateRequest {
    pub session: MountSession,
    pub operation_id: String,
    pub parent: u64,
    pub name: String,
    pub kind: EntryKind,
    pub attributes: AttributeUpdate,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct EntryStamp {
    pub occurrence_id: u64,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RenameRequest {
    pub session: MountSession,
    pub operation_id: String,
    pub source: EntryStamp,
    pub destination_parent: u64,
    pub name: String,
    pub replace: Option<EntryStamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RemoveRequest {
    pub session: MountSession,
    pub operation_id: String,
    pub expected: EntryStamp,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CallbackDirection {
    Forward,
    Revert,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CallbackTicket {
    pub session_id: String,
    pub operation_id: String,
    pub step: u64,
    pub direction: CallbackDirection,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ActualCallback {
    Create {
        parent: u64,
        name: String,
        kind: EntryKind,
        link_target: Option<String>,
    },
    Rename {
        file_id: u64,
        native_incarnation: u64,
        source_parent: u64,
        source_name: String,
        destination_parent: u64,
        destination_name: String,
        over_file_id: Option<u64>,
        over_native_incarnation: Option<u64>,
    },
    Remove {
        file_id: u64,
        native_incarnation: u64,
        parent: u64,
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureCallbackRequest {
    pub session: MountSession,
    pub actual: ActualCallback,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CallbackTicketRequest {
    pub session: MountSession,
    pub operation_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct BeginCallbackRequest {
    pub session: MountSession,
    pub reply_id: String,
    pub ticket: CallbackTicket,
    pub actual: ActualCallback,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct PublicationReceipt {
    pub operation_id: String,
    pub occurrence_id: u64,
    pub file_id: u64,
    pub catalog_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct MutationResult {
    pub item: Snapshot,
    pub source_directory: Snapshot,
    pub destination_directory: Option<Snapshot>,
    pub over_item: Option<Snapshot>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CallbackDelivery {
    Applied {
        /// Exact `weft-mount-publisher` SQL result, which can differ from the actual native item.
        /// A different identity has no native retain token.
        entry: Option<Box<Snapshot>>,
        receipt: Option<PublicationReceipt>,
        // UniFFI's Box converter preserves the foreign value type and bytes.
        mutation: Box<MutationResult>,
    },
    Failed {
        error: MountError,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum NativeReplyOutcome {
    Replied,
    Failed { error: MountError },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CompleteCallbackRequest {
    /// Echo the complete immutable Begin payload; no rebinding of reply IDs.
    pub begin: BeginCallbackRequest,
    pub outcome: NativeReplyOutcome,
}

/// Implemented by the host. The bridge is a typed Connect adapter, not an owner
/// of SQL, publication, read pins, dirty data, or durable idempotency records.
pub trait MountService: Send + Sync + 'static {
    fn get_root(&self, mount_id: String) -> MountFuture<'_, Snapshot>;
    fn bootstrap(&self, request: BootstrapRequest) -> MountFuture<'_, MountInfo>;
    fn native_ready(&self, session: MountSession) -> MountFuture<'_, ()>;
    fn attach(&self, request: AttachRequest) -> MountFuture<'_, MountInfo>;
    fn detach(&self, session: MountSession) -> MountFuture<'_, ()>;
    fn disconnect(&self, session: MountSession) -> MountFuture<'_, ()>;
    fn synchronize(&self, session: MountSession) -> MountFuture<'_, ()>;
    fn statistics(&self, session: MountSession) -> MountFuture<'_, VolumeStatistics>;
    fn watch_live_directories(
        &self,
        _: WatchLiveDirectoriesRequest,
    ) -> MountFuture<'_, LiveDirectoryChanges>;
    fn lookup(&self, request: LookupRequest) -> MountFuture<'_, Snapshot>;
    fn get(&self, request: ItemRequest) -> MountFuture<'_, Snapshot>;
    fn begin_directory(&self, request: BeginDirectoryRequest) -> MountFuture<'_, DirectoryLease>;
    fn end_directory(&self, request: EndDirectoryRequest) -> MountFuture<'_, ()>;
    fn page(&self, request: PageRequest) -> MountFuture<'_, DirectoryPage>;
    fn readlink(&self, request: ItemRequest) -> MountFuture<'_, String>;
    fn set_attributes(&self, request: SetAttributesRequest) -> MountFuture<'_, Snapshot>;
    fn get_xattr(&self, request: XattrRequest) -> MountFuture<'_, Vec<u8>>;
    fn list_xattrs(&self, request: ItemRequest) -> MountFuture<'_, Vec<String>>;
    fn set_xattr(&self, request: SetXattrRequest) -> MountFuture<'_, Snapshot>;
    fn open(&self, request: OpenRequest) -> MountFuture<'_, OpenedHandle>;
    fn read(&self, request: ReadRequest) -> MountFuture<'_, ReadResult>;
    fn write(&self, request: WriteRequest) -> MountFuture<'_, WriteResult>;
    fn truncate(&self, request: TruncateRequest) -> MountFuture<'_, Snapshot>;
    fn flush(&self, request: HandleRequest) -> MountFuture<'_, Snapshot>;
    fn close(&self, request: HandleRequest) -> MountFuture<'_, ()>;
    /// Independent native cleanup lane, available throughout publisher drain.
    /// Unknown tokens are idempotent only within the validated public session.
    fn reclaim(&self, request: ReclaimRequest) -> MountFuture<'_, ()>;
    fn create(&self, request: CreateRequest) -> MountFuture<'_, MutationResult>;
    fn rename(&self, request: RenameRequest) -> MountFuture<'_, MutationResult>;
    fn remove(&self, request: RemoveRequest) -> MountFuture<'_, MutationResult>;
    /// Capture once at actual native handler entry, including reserved operands.
    /// Ordinary callbacks return None; a stale reserved name must return error.
    fn capture_callback(
        &self,
        request: CaptureCallbackRequest,
    ) -> MountFuture<'_, Option<CallbackTicket>>;
    fn callback_ticket(&self, request: CallbackTicketRequest) -> MountFuture<'_, CallbackTicket>;
    /// Returns the SQL delivery (including SQL Err), never the final `weft-mount-publisher` Task.
    fn begin_callback(&self, request: BeginCallbackRequest) -> MountFuture<'_, CallbackDelivery>;
    /// Independent completion path. MUST NOT enqueue onto the callback lane.
    fn complete_callback(&self, request: CompleteCallbackRequest) -> MountFuture<'_, ()>;
}
