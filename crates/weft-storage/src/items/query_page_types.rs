//! One bounded node page, selected properties and an exact pre-cursor count.
use super::*;
use serde::{Deserialize, Serialize};

pub const MAX_ITEM_QUERY_PAGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemQueryPageRequest {
    pub query: ItemQuery,
    pub after: String,
    pub limit: u32,
    /// Literal object paths, preserving repetitions and request order.
    pub paths: Vec<Vec<String>>,
}

impl ItemQueryPageRequest {
    pub fn validate(&self) -> ItemResult<()> {
        if !(1..=MAX_ITEM_PAGE).contains(&self.limit)
            || self.after.len() > 4096
            || !matches!(
                self.query.scope,
                ItemQueryScope::All | ItemQueryScope::Reachable { .. }
            )
        {
            return Err(ItemError::InvalidPage);
        }
        ItemPropertyReadRequest {
            owners: Vec::new(),
            paths: self.paths.clone(),
            expected: ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
        }
        .validate()?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemQueryPage {
    pub page: ItemList,
    /// Exactly one entry per page Item, in the same order.
    pub properties: Vec<ItemPropertyEntry>,
    /// Exact matching Item count before the continuation boundary and limit.
    pub total: u64,
    pub version: ItemReadVersion,
}

impl ItemQueryPage {
    pub fn validate(&self) -> ItemResult<()> {
        self.version.validate()?;
        if self.page.entries.len() > MAX_ITEM_PAGE as usize
            || self.page.through.len() > 4096
            || self.properties.len() != self.page.entries.len()
            || self.total < self.page.entries.len() as u64
        {
            return Err(ItemError::InvalidPage);
        }
        for (entry, properties) in self.page.entries.iter().zip(&self.properties) {
            if entry.edge.is_some()
                || properties.owner
                    != (ItemPropertyOwner::Item {
                        id: entry.item.id.clone(),
                    })
            {
                return Err(ItemError::InvalidPage);
            }
        }
        ItemPropertiesPage {
            version: self.version.clone(),
            entries: self.properties.clone(),
        }
        .validate()?;
        transport::bounded_json(self, MAX_ITEM_QUERY_PAGE_BYTES)?;
        Ok(())
    }
}
