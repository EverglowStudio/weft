use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default)]
pub(crate) struct Pins(Arc<Mutex<BTreeMap<String, usize>>>);

/// Prevents explicit retirement while the owning runtime is open. Runtime
/// close invalidates its handles; it drains I/O before releasing the root lock.
pub struct DirtyPin {
    id: String,
    pins: Pins,
}

impl Pins {
    pub fn acquire(&self, id: &str) -> Result<Arc<DirtyPin>> {
        let mut pins = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let count = pins.entry(id.to_owned()).or_default();
        *count = count.checked_add(1).ok_or(Error::Capacity)?;
        Ok(Arc::new(DirtyPin {
            id: id.to_owned(),
            pins: self.clone(),
        }))
    }
    pub fn has(&self, id: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(id)
            .copied()
            .unwrap_or(0)
            != 0
    }
}

impl Drop for DirtyPin {
    fn drop(&mut self) {
        let mut pins = self
            .pins
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(count) = pins.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                pins.remove(&self.id);
            }
        }
    }
}
