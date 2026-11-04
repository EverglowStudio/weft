//! Deterministic Item ordering shared by native and browser SQLite connections.

use md5::{Digest, Md5};

// Only this module crosses the SQLite C ABI; callers never receive a raw handle.
#[allow(unsafe_code)]
mod sqlite;

#[cfg(not(target_arch = "wasm32"))]
pub(super) use sqlite::configure;
#[cfg(target_arch = "wasm32")]
pub(super) use sqlite::register_auto_extension;

/// Hash the exact ASCII contract from a canonical seed and a 16-byte UUID.
/// MD5 is only an ordering key, never a security or integrity primitive.
pub(crate) fn key(seed_hex: &[u8], item_id: &[u8]) -> Option<[u8; 16]> {
    if seed_hex.len() != 16
        || !seed_hex
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return None;
    }
    let id = uuid::Uuid::from_slice(item_id).ok()?;
    let mut canonical = [0; uuid::fmt::Hyphenated::LENGTH];
    let canonical_item_id = id.hyphenated().encode_lower(&mut canonical);
    let mut digest = Md5::new();
    digest.update(b"weft-item-shuffle-v1:");
    digest.update(seed_hex);
    digest.update(b":");
    digest.update(canonical_item_id.as_bytes());
    Some(digest.finalize().into())
}

#[cfg(test)]
mod tests;
