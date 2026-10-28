//! Deterministic Item ordering shared by native and browser SQLite connections.

use md5::{Digest, Md5};

// Only this module crosses the SQLite C ABI; callers never receive a raw handle.
#[allow(unsafe_code)]
mod sqlite;

#[cfg(not(target_arch = "wasm32"))]
pub(super) use sqlite::configure;
#[cfg(target_arch = "wasm32")]
pub(super) use sqlite::register_auto_extension;

/// Hash the exact ASCII contract, rejecting alternate seed or UUID spellings.
/// MD5 is only an ordering key, never a security or integrity primitive.
pub(crate) fn key(seed_hex: &[u8], canonical_item_id: &[u8]) -> Option<[u8; 16]> {
    if seed_hex.len() != 16
        || !seed_hex
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return None;
    }
    let id = uuid::Uuid::try_parse_ascii(canonical_item_id).ok()?;
    let mut canonical = [0; uuid::fmt::Hyphenated::LENGTH];
    if id.hyphenated().encode_lower(&mut canonical).as_bytes() != canonical_item_id {
        return None;
    }
    let mut digest = Md5::new();
    digest.update(b"weft-item-shuffle-v1:");
    digest.update(seed_hex);
    digest.update(b":");
    digest.update(canonical_item_id);
    Some(digest.finalize().into())
}

#[cfg(test)]
mod tests;
