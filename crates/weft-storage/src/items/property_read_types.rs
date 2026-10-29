//! Bounded, version-bound reads of projected Item and Edge properties.
use super::{ItemError, ItemResult, ItemSpaceState, MAX_ITEM_COMMAND_BYTES, crdt, transport};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub const MAX_ITEM_PROPERTY_OWNERS: usize = 128;
pub const MAX_ITEM_PROPERTY_PATHS: usize = 32;
pub const MAX_ITEM_PROPERTY_PATH_SEGMENTS: usize = 32;
pub const MAX_ITEM_PROPERTY_READ_BYTES: usize = 4 * 1024 * 1024;

/// The local publication generation that produced the selected member page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemReadVersion {
    pub epoch: String,
    pub change_head: u64,
}

impl From<&ItemSpaceState> for ItemReadVersion {
    fn from(value: &ItemSpaceState) -> Self {
        Self {
            epoch: value.epoch.clone(),
            change_head: value.change_head,
        }
    }
}

impl ItemReadVersion {
    pub fn validate(&self) -> ItemResult<()> {
        // An uninitialized space has an empty read generation.
        if self.change_head > i64::MAX as u64
            || (self.epoch.is_empty() && self.change_head != 0)
            || (!self.epoch.is_empty() && crdt::node_id(&self.epoch).is_err())
        {
            return Err(ItemError::InvalidVersion);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemPropertyOwner {
    Item { id: String },
    Edge { id: String },
}

impl ItemPropertyOwner {
    pub fn validate(&self) -> ItemResult<()> {
        match self {
            Self::Item { id } => crdt::node_id(id),
            Self::Edge { id } => crdt::edge_id(id),
        }?;
        Ok(())
    }
}

/// Raw order and repetitions are preserved, and count towards every limit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertyReadRequest {
    pub owners: Vec<ItemPropertyOwner>,
    /// Literal map keys, never array indexes. An empty path is invalid.
    pub paths: Vec<Vec<String>>,
    pub expected: ItemReadVersion,
}

fn validate_path(path: &[String]) -> ItemResult<()> {
    if path.is_empty() || path.len() > MAX_ITEM_PROPERTY_PATH_SEGMENTS {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

impl ItemPropertyReadRequest {
    pub fn validate(&self) -> ItemResult<()> {
        if self.owners.len() > MAX_ITEM_PROPERTY_OWNERS
            || self.paths.len() > MAX_ITEM_PROPERTY_PATHS
        {
            return Err(ItemError::InvalidPage);
        }
        self.expected.validate()?;
        for owner in &self.owners {
            owner.validate()?;
        }
        for path in &self.paths {
            validate_path(path)?;
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertyReadValue {
    pub path: Vec<String>,
    /// Missing omits this JSON member; explicit null is serialized as value:null.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    pub value: Option<Value>,
}

fn present_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertyEntry {
    pub owner: ItemPropertyOwner,
    pub values: Vec<ItemPropertyReadValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertiesPage {
    pub version: ItemReadVersion,
    pub entries: Vec<ItemPropertyEntry>,
}

impl ItemPropertiesPage {
    /// Shared wire admission; the storage reader also charges incrementally.
    pub fn validate(&self) -> ItemResult<()> {
        self.version.validate()?;
        if self.entries.len() > MAX_ITEM_PROPERTY_OWNERS {
            return Err(ItemError::InvalidPage);
        }
        for entry in &self.entries {
            entry.owner.validate()?;
            if entry.values.len() > MAX_ITEM_PROPERTY_PATHS {
                return Err(ItemError::InvalidPage);
            }
            for value in &entry.values {
                validate_path(&value.path)?;
            }
        }
        transport::bounded_json(self, MAX_ITEM_PROPERTY_READ_BYTES)?;
        Ok(())
    }
}
