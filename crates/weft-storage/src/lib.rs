//! Shared persistence independent of Connect, UniFFI, and the UI.
//! Native targets use async SeaORM and browsers use the official sync variant; entities, transactions, and queries share one implementation.
pub extern crate sea_orm;

#[cfg(all(test, not(target_arch = "wasm32")))]
extern crate self as weft_storage;

#[cfg(target_arch = "wasm32")]
mod browser;
mod changes;
mod database_error;
mod entities;
pub mod file_lifecycle;
pub mod items;
pub mod ledger;
mod offline;
pub mod pairings;
pub mod relay;
mod repository;
pub mod schema;

pub use changes::{Changes, notify_changed};
pub use database_error::{DatabaseBackend, DatabaseCategory, DatabaseCode, DatabaseError};
pub use file_lifecycle::lock_file_lifecycle;
pub use offline::{OfflineCheck, OfflineFileCursor, OfflineReadyFile, OfflineReadyPage};
#[cfg(not(target_arch = "wasm32"))]
pub use repository::ItemReadSnapshot;
pub use repository::{ItemReadHandle, Store, StoreError, WriterFence};

pub fn random_secret_hex() -> Result<String, getrandom::Error> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = [0_u8; 32];
    getrandom::getrandom(&mut bytes)?;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    Ok(out)
}
