//! Bounded node-local priority leases. They never select or retain a body document.
use super::*;
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Default)]
pub(crate) struct BodyActivities {
    entries: Mutex<BTreeMap<ItemBodyKey, usize>>,
}
impl BodyActivities {
    pub(crate) fn keys(&self, space: &ItemSpaceKey) -> Vec<ItemBodyKey> {
        self.entries
            .lock()
            .unwrap()
            .keys()
            .filter(|key| &key.space == space)
            .cloned()
            .collect()
    }
    pub(crate) fn acquire(
        self: &Arc<Self>,
        mut keys: Vec<ItemBodyKey>,
    ) -> Result<ItemBodyActivity, ConnectError> {
        if keys.len() > MAX_ITEM_BODY_HEADS as usize {
            return Err(ConnectError::resource_exhausted(
                "active body window is full",
            ));
        }
        for key in &keys {
            key.validate().map_err(error)?;
        }
        keys.sort();
        keys.dedup();
        let mut entries = self.entries.lock().unwrap();
        let additional = keys
            .iter()
            .filter(|key| !entries.contains_key(*key))
            .count();
        if keys.len() > MAX_ITEM_BODY_HEADS as usize
            || entries.len() + additional > MAX_ITEM_BODY_HEADS as usize
        {
            return Err(ConnectError::resource_exhausted(
                "active body window is full",
            ));
        }
        for key in &keys {
            *entries.entry(key.clone()).or_default() += 1;
        }
        Ok(ItemBodyActivity {
            activities: self.clone(),
            keys,
        })
    }
}
/// Keep a current reading/editing window ahead of background selected history.
/// Dropping the lease releases priority. Selection and persisted bytes are unchanged.
pub struct ItemBodyActivity {
    activities: Arc<BodyActivities>,
    keys: Vec<ItemBodyKey>,
}
impl Drop for ItemBodyActivity {
    fn drop(&mut self) {
        let mut entries = self.activities.entries.lock().unwrap();
        for key in &self.keys {
            if let Some(count) = entries.get_mut(key) {
                *count -= 1;
                if *count == 0 {
                    entries.remove(key);
                }
            }
        }
    }
}
impl Owner {
    /// Node-local priority for already selected bodies. At most 128 distinct active
    /// bodies across all leases; BodyWatch automatically holds a one-body lease.
    pub fn item_body_activity(
        &self,
        keys: Vec<ItemBodyKey>,
    ) -> Result<ItemBodyActivity, ConnectError> {
        self.ensure_open()?;
        self.body_activities.acquire(keys)
    }
}
