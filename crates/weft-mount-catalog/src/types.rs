use serde::{Deserialize, Serialize};
use weft_storage::items::{ItemFile, ItemSpaceKey};

pub const MAX_PAGE: u32 = 128;
pub const MAX_DEPTH: usize = 256;
pub const MAX_NAME_BYTES: usize = 255;

/// A durable, mount-local path occurrence. Never a graph UUID or a cookie.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OccurrenceId(pub u64);

impl OccurrenceId {
    pub const ROOT: Self = Self(2);
}

/// Ordinary file aliases of one canonical UUID share this inode identity.
/// Directories and cycle links have one identity per path occurrence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FileId(pub u64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSnapshot {
    pub file_id: FileId,
    pub canonical_item_id: String,
    pub file: ItemFile,
    pub content_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountConfig {
    pub mount_id: String,
    pub space: ItemSpaceKey,
    /// A Metadata Item carrying DIRECTORY_TYPE is the root.
    /// Only DIRECTORY_RELATION edges enter the native filesystem projection.
    pub root_item_id: String,
    /// Bounds visited occurrences, not the authoritative graph's Item count.
    /// Durable IDs are never evicted or reused to make room.
    pub max_realized_entries: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    Directory,
    File,
    CycleLink,
    /// Durable publication intent selector for a prepared immutable generation.
    /// Materialized entries and native callbacks use Directory, without a link target.
    GenerationLink,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub occurrence_id: OccurrenceId,
    pub file_id: FileId,
    /// Physical native object generation. Only remote content publication changes it.
    pub native_incarnation: u64,
    pub parent: OccurrenceId,
    pub entry_id: Option<String>,
    pub canonical_item_id: String,
    pub name: String,
    pub kind: EntryKind,
    pub file: Option<ItemFile>,
    /// Relative to this occurrence's parent. A cycle link never expands.
    pub link_target: Option<String>,
    pub revision: u64,
    /// Shared immutable content revision, independent of path rename/unlink.
    pub content_revision: Option<u64>,
    pub present: bool,
}

impl Entry {
    pub fn stamp(&self) -> EntryStamp {
        EntryStamp {
            occurrence_id: self.occurrence_id,
            revision: self.revision,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryStamp {
    pub occurrence_id: OccurrenceId,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryPage {
    pub entries: Vec<Entry>,
    /// Opaque keyset cursor bound to the mount and parent occurrence.
    pub through: String,
    pub has_more: bool,
}

/// A bounded current graph DTO. It is not an applied OS receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredEntry {
    pub parent: OccurrenceId,
    pub entry_id: String,
    pub canonical_item_id: String,
    pub name: String,
    pub kind: EntryKind,
    pub file: Option<ItemFile>,
    pub link_target: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogCursor {
    pub epoch: String,
    pub through: u64,
}

/// One realized occurrence per syscall/receipt. `weft-mount-publisher` plans all affected
/// occurrences by bounded queries, including aliases of the same graph edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationChange {
    Put {
        /// None creates an occurrence; Some preserves that OccurrenceId (also on move).
        expected: Option<EntryStamp>,
        desired: DesiredEntry,
        /// Exact destination precondition, including expected absence.
        replace: Option<EntryStamp>,
    },
    /// A new physical directory/symlink incarnation for this graph edge.
    /// Old identities and open handles never change their item type or target.
    Reproject {
        expected: EntryStamp,
        desired: DesiredEntry,
        replace: Option<EntryStamp>,
    },
    Remove {
        expected: EntryStamp,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationIntent {
    pub operation_id: String,
    pub mount_id: String,
    pub cursor: CatalogCursor,
    pub change: PublicationChange,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationReceipt {
    pub operation_id: String,
    pub occurrence_id: OccurrenceId,
    pub file_id: FileId,
    pub native_incarnation: u64,
    pub catalog_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPublication {
    pub intent: PublicationIntent,
    /// Receipt for this operation only; a superseded operation never has one.
    pub receipt: Option<PublicationReceipt>,
    /// A reconciled never-installed creation, deliberately not an applied receipt.
    pub abandonment: Option<AbandonmentReceipt>,
    pub superseded: Option<SupersededPublication>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupersededPublication {
    pub replacement_operation_id: String,
    /// The actual terminal successor's callback receipt, never an invented
    /// receipt for the obsolete operation. None still blocks cursor advance.
    pub settled_by: Option<PublicationSettlement>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationSettlement {
    Applied(PublicationReceipt),
    Abandoned(AbandonmentReceipt),
}

/// Actual fd-relative no-follow observations made after owned syscall/callback
/// drain. Catalog validates its own facts, not the kernel observation itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NamespaceObservation {
    Missing {
        parent: OccurrenceId,
        name: String,
    },
    Present {
        parent: OccurrenceId,
        name: String,
        file_id: FileId,
        kind: EntryKind,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbandonStaged {
    pub intent: PublicationIntent,
    pub session_id: String,
    /// Last sealed step; zero means no syscall was issued in this session.
    pub step: u64,
    pub temporary: NamespaceObservation,
    pub destination: NamespaceObservation,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbandonmentReceipt {
    pub operation_id: String,
    pub session_id: String,
    pub step: u64,
    pub catalog_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationStagePhase {
    Reserved,
    Materialized,
    /// Reproject's old object has actually moved into the old slot.
    Parked,
    /// The new object is installed. Only forward retirement is now allowed.
    Installed,
    Applied,
    Reverted,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TemporarySlot {
    Single,
    New,
    Old,
}

/// A durable reservation is not an OS-visible entry. Only real callbacks may
/// materialize it or settle the original publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedPublication {
    pub publication: PendingPublication,
    pub phase: PublicationStagePhase,
    pub temporary: Entry,
    /// Reproject only. This retains the old identity; present is true only
    /// while an actual old-slot object still awaits restoration or retirement.
    pub old_temporary: Option<Entry>,
    pub source: Option<Entry>,
    pub destination: Option<Entry>,
}

/// Actual callback operands, classified by the publisher's syscall-owned
/// session ticket before entering SQL. Reversal is explicit because a content
/// refresh can have the same forward and reverse rename operands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationCallback {
    Create {
        parent: OccurrenceId,
        name: String,
        kind: EntryKind,
        link_target: Option<String>,
    },
    Rename {
        file_id: FileId,
        native_incarnation: u64,
        source_parent: OccurrenceId,
        source_name: String,
        destination_parent: OccurrenceId,
        destination_name: String,
        over_file_id: Option<FileId>,
        over_native_incarnation: Option<u64>,
    },
    Remove {
        file_id: FileId,
        native_incarnation: u64,
        parent: OccurrenceId,
        name: String,
    },
    RevertRename {
        file_id: FileId,
        native_incarnation: u64,
        source_parent: OccurrenceId,
        source_name: String,
        destination_parent: OccurrenceId,
        destination_name: String,
        over_file_id: Option<FileId>,
        over_native_incarnation: Option<u64>,
    },
    RevertRemove {
        file_id: FileId,
        native_incarnation: u64,
        parent: OccurrenceId,
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationCallbackResult {
    pub staging: StagedPublication,
    /// Snapshot returned by this callback transaction, including a tombstone
    /// for removal. Never reconstructed from a later, mutable catalog read.
    pub entry: Option<Entry>,
    pub receipt: Option<PublicationReceipt>,
}

/// `weft-writeback` calls the catalog hook BEFORE SetFile in the same transaction, after
/// durable bytes exist. `weft-writeback` owns SetFile, Ready, dirty and pending publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileCommit {
    pub space: ItemSpaceKey,
    pub operation_id: String,
    pub canonical_item_id: String,
    pub expected_file: ItemFile,
    pub new_file: ItemFile,
    pub dirty_session_id: String,
    pub durable_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileReceipt {
    pub operation_id: String,
    pub canonical_item_id: String,
    pub file: ItemFile,
    pub catalog_revision: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActiveStats {
    pub entries: usize,
    pub leases: usize,
    pub peak_entries: usize,
    pub closed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameEntry {
    pub operation_id: String,
    pub mount_id: String,
    pub source: EntryStamp,
    pub destination_parent: OccurrenceId,
    pub name: String,
    /// None means absent, never an unchecked overwrite.
    pub replace: Option<EntryStamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnlinkEntry {
    pub operation_id: String,
    pub mount_id: String,
    pub expected: EntryStamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationReceipt {
    pub operation_id: String,
    pub entry: Entry,
    pub graph_receipt: weft_storage::items::ItemBatchReceipt,
}
