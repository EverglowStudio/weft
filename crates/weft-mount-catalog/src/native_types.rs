//! Node-local attributes for the ordinary native filesystem API.
use crate::{Entry, EntryKind, FileId, OccurrenceId};
use serde::{Deserialize, Serialize};
use weft_storage::items::ItemFile;

pub const MAX_XATTR_BYTES: usize = 64 * 1024;
pub const MAX_XATTR_NAMES: usize = 128;
pub const MAX_XATTR_NAME_BYTES: usize = 255;
/// Includes each exact UTF-8 name, its terminating NUL and its value.
pub const MAX_XATTR_TOTAL_BYTES: usize = 256 * 1024;
/// UF_NODUMP and UF_HIDDEN are metadata-only flags. Immutable, append-only,
/// compressed and other flags are unsupported rather than silently unenforced.
pub const SUPPORTED_ATTRIBUTE_FLAGS: u32 = 0x0000_8001;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attributes {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub flags: u32,
    pub link_count: u64,
    pub access_time_ns: i64,
    pub modify_time_ns: i64,
    pub change_time_ns: i64,
    pub birth_time_ns: i64,
    pub added_time_ns: i64,
    pub backup_time_ns: i64,
}

/// Entry, parent identity, attributes and sequence source from one transaction.
/// The host combines dirty `weft-writeback` size under its own snapshot serialization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributeSnapshot {
    pub entry: Entry,
    pub parent_file_id: FileId,
    pub attributes: Attributes,
    pub revision: u64,
}

/// Size belongs to `weft-writeback`. Change time and link count are computed, never set by
/// a caller. Ownership requests must equal the configured mount owner.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributeUpdate {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub flags: Option<u32>,
    pub access_time_ns: Option<i64>,
    pub modify_time_ns: Option<i64>,
    pub birth_time_ns: Option<i64>,
    pub added_time_ns: Option<i64>,
    pub backup_time_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateEntry {
    pub operation_id: String,
    pub mount_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    /// Ordinary creation supports File and Directory only.
    pub kind: EntryKind,
    /// File requires the host's already-durable empty CAS object. Directory
    /// requires None. Catalog never fabricates a hash or performs byte I/O.
    pub file: Option<ItemFile>,
    pub attributes: AttributeUpdate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetAttributes {
    pub operation_id: String,
    pub mount_id: String,
    pub occurrence_id: OccurrenceId,
    /// Checked in the mutation transaction, including for retained temp identities.
    pub native_incarnation: u64,
    pub update: AttributeUpdate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum XattrPolicy {
    Upsert,
    Create,
    Replace,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetXattr {
    pub operation_id: String,
    pub mount_id: String,
    pub occurrence_id: OccurrenceId,
    /// Checked in the mutation transaction, including for retained temp identities.
    pub native_incarnation: u64,
    /// Exact UTF-8 key; directory-name normalization does not apply.
    pub name: String,
    /// Empty is a present value for Upsert/Create/Replace. Delete requires an
    /// empty vector and removes the name itself.
    pub value: Vec<u8>,
    pub policy: XattrPolicy,
}

/// Native page admission while the host holds its publication barrier.
pub enum NativeDirectoryAccess {
    Lease(String),
    Held(bool),
}

/// A keyset page of exact native snapshots from one materialized generation.
pub struct NativeDirectoryPage {
    pub entries: Vec<AttributeSnapshot>,
    pub through: String,
    pub has_more: bool,
}

/// Select a native directory page, optionally covered by a host-owned lease.
pub struct NativePageRequest<'a> {
    pub directory: OccurrenceId,
    pub native_incarnation: u64,
    pub after: &'a str,
    pub limit: u32,
    pub has_lease: bool,
}
