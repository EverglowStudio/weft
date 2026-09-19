use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

pub const SHARD_RECORDS: usize = 4096;
pub const CACHE_DOCS: usize = 8;
pub const CACHE_BYTES: usize = 64 * 1024 * 1024;
pub const CANDIDATE_DOCS: usize = 8;
pub const CANDIDATE_BYTES: usize = 64 * 1024 * 1024;
pub const ASSEMBLY_BYTES: usize = 64 * 1024 * 1024;
pub const FRAGMENT_BYTES: usize = 8 * 1024 * 1024;
pub const COMMAND_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_DEPS: usize = 512;
pub const MAX_HEADS: usize = 64;
pub const PAGE_SIZE: usize = 128;
pub const MAX_POSITION_BYTES: usize = 256;
pub const MAX_TIE_REPAIR: usize = 128;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardKind {
    Items,
    Entries,
}
impl ShardKind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Items => "items",
            Self::Entries => "entries",
        }
    }
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "items" => Ok(Self::Items),
            "entries" => Ok(Self::Entries),
            _ => Err(Error::Invalid("shard kind".into())),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ItemInput {
    pub input_key: String,
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub properties: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EntryInput {
    pub input_key: String,
    pub parent_id: String,
    pub child_id: String,
    pub name: String,
    pub order: OrderTarget,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OrderTarget {
    Start,
    End,
    Before(String),
    After(String),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Placement {
    pub parent_id: String,
    pub position: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    CreateItems(Vec<ItemInput>),
    CreateEntries(Vec<EntryInput>),
    Move {
        entry_id: String,
        parent_id: String,
        order: OrderTarget,
    },
    DeleteItem(String),
    RestoreItem(String),
    DeleteEntry(String),
    RestoreEntry(String),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub operation_id: String,
    pub durable: bool,
    pub applied: bool,
    pub result_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub id: String,
    pub doc_id: String,
    pub native_id: String,
    pub parent_id: String,
    pub child_id: String,
    pub name: String,
    pub position: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Cursor {
    pub parent_id: String,
    pub position: Vec<u8>,
    pub entry_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub next: Option<Cursor>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CacheStats {
    pub resident_docs: usize,
    pub encoded_bytes: usize,
    pub peak_docs: usize,
    pub peak_encoded_bytes: usize,
    pub hits: u64,
    pub imports: u64,
    pub evictions: u64,
    pub candidate_peak_docs: usize,
    pub candidate_peak_encoded_bytes: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Footprint {
    pub items: u64,
    pub entries: u64,
    pub canonical_nodes: u64,
    pub reference_nodes: u64,
    pub anchor_nodes: u64,
    pub native_edges: u64,
    pub shards: u64,
    pub max_shard_records: u64,
    pub snapshot_bytes: u64,
    pub history_update_bytes: u64,
    pub projection_payload_bytes: u64,
    pub reference_payload_bytes: u64,
    pub operations: u64,
    pub pending_operations: u64,
}

pub(crate) fn public_id(value: &str) -> Result<()> {
    if Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(Error::Invalid("noncanonical UUID".into()))
    }
}

pub(crate) fn key(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 256 || value.contains('\0') {
        Err(Error::Invalid("input key".into()))
    } else {
        Ok(())
    }
}

pub(crate) fn name(value: &str) -> Result<String> {
    let normalized: String = value.nfc().collect();
    if normalized.is_empty()
        || normalized == "."
        || normalized == ".."
        || normalized.contains(['/', '\0'])
    {
        return Err(Error::Invalid("entry name".into()));
    }
    if normalized.len() > 1024 {
        return Err(Error::Budget("name bytes"));
    }
    Ok(normalized)
}

pub(crate) fn position(value: &[u8]) -> Result<()> {
    if value.is_empty() || value.last() != Some(&128) {
        return Err(Error::Invalid("fractional position".into()));
    }
    if value.len() > MAX_POSITION_BYTES {
        return Err(Error::Budget("fractional position bytes"));
    }
    Ok(())
}
