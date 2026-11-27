use super::{Result, require};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};
use weft_core::files::Manifest;

pub(super) const BUFFER_BYTES: usize = 256 * 1024;
pub(super) const SEED: u64 = 0x5745_4654_4649_4c45;

// SplitMix64 at an absolute word offset permits the same deterministic input
// to be checked at arbitrary HTTP offsets without retaining the whole file.
fn word(index: u64) -> [u8; 8] {
    let mut value = SEED.wrapping_add(index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (value ^ (value >> 31)).to_le_bytes()
}

pub(super) fn fill(bytes: &mut [u8], offset: u64) {
    let mut position = 0;
    while position < bytes.len() {
        let absolute = offset + position as u64;
        let value = word(absolute / 8);
        let from = (absolute % 8) as usize;
        let length = (8 - from).min(bytes.len() - position);
        bytes[position..position + length].copy_from_slice(&value[from..from + length]);
        position += length;
    }
}

pub(super) fn matches(bytes: &[u8], offset: u64) -> bool {
    let mut position = 0;
    while position < bytes.len() {
        let absolute = offset + position as u64;
        let value = word(absolute / 8);
        let from = (absolute % 8) as usize;
        let length = (8 - from).min(bytes.len() - position);
        if bytes[position..position + length] != value[from..from + length] {
            return false;
        }
        position += length;
    }
    true
}

pub(super) fn write(path: &Path, size: u64) -> Result<Manifest> {
    let mut output = OpenOptions::new().create_new(true).write(true).open(path)?;
    let mut buffer = vec![0; BUFFER_BYTES];
    let mut digest = blake3::Hasher::new();
    let mut offset = 0;
    while offset < size {
        let length = (size - offset).min(BUFFER_BYTES as u64) as usize;
        fill(&mut buffer[..length], offset);
        output.write_all(&buffer[..length])?;
        digest.update(&buffer[..length]);
        offset += length as u64;
    }
    output.sync_all()?;
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    require(
        output.metadata()?.len() == size,
        "fixture length differs from requested size",
    )?;
    Ok(Manifest {
        hash: digest.finalize().to_hex().to_string(),
        size,
    })
}

pub(super) fn verify(path: &Path, expected: &Manifest) -> Result<()> {
    let mut input = File::open(path)?;
    require(
        input.metadata()?.len() == expected.size,
        "verified file has the wrong length",
    )?;
    let mut buffer = vec![0; BUFFER_BYTES];
    let mut digest = blake3::Hasher::new();
    let mut bytes = 0;
    loop {
        let count = input.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        bytes += count as u64;
        require(
            bytes <= expected.size,
            "file grew during independent verification",
        )?;
        digest.update(&buffer[..count]);
    }
    require(
        bytes == expected.size && digest.finalize().to_hex().as_str() == expected.hash,
        "independent file BLAKE3 verification failed",
    )
}

pub(super) fn verify_prefix(path: &Path, length: u64) -> Result<()> {
    let mut input = File::open(path)?;
    require(
        input.metadata()?.len() == length,
        "cancelled CAS retained the wrong prefix length",
    )?;
    let mut buffer = vec![0; BUFFER_BYTES];
    let mut offset = 0;
    while offset < length {
        let count = (length - offset).min(BUFFER_BYTES as u64) as usize;
        input.read_exact(&mut buffer[..count])?;
        require(
            matches(&buffer[..count], offset),
            "cancelled prefix bytes differ from input",
        )?;
        offset += count as u64;
    }
    Ok(())
}
