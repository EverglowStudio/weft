use super::{Result, millis, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::{BufWriter, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Instant,
};
use weft_core::items::ItemSpaceState;

pub(super) fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name: OsString = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

pub(super) fn create_private(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| "private_file_create_failed")
}

pub(super) fn existing(path: &Path, private: bool, writable: bool) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| "existing_file_open_failed")?;
    let meta = file.metadata().map_err(|_| "file_metadata_failed")?;
    require(meta.is_file(), "not_a_regular_file")?;
    if private {
        require(
            meta.permissions().mode() & 0o077 == 0 && meta.nlink() == 1,
            "file_must_be_private_with_one_link",
        )?;
    }
    Ok(file)
}

pub(super) fn stop_requested(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err("stop_file_inspection_failed"),
    }
}

pub(super) fn check_stop(path: &Path) -> Result<()> {
    require(!stop_requested(path)?, "cancelled")
}

pub(super) fn token(path: &Path) -> Result<String> {
    let file = existing(path, true, false)?;
    require(
        file.metadata().map_err(|_| "token_metadata_failed")?.len() <= 514,
        "token_too_large",
    )?;
    let mut value = String::new();
    file.take(515)
        .read_to_string(&mut value)
        .map_err(|_| "token_read_failed")?;
    let value = value.trim_end_matches(['\r', '\n']);
    require(
        (32..=512).contains(&value.len())
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte)),
        "invalid_token",
    )?;
    Ok(value.to_owned())
}

pub(super) fn write_json(file: &mut File, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *file, value).map_err(|_| "json_write_failed")?;
    file.write_all(b"\n").map_err(|_| "json_write_failed")?;
    file.sync_all().map_err(|_| "json_sync_failed")
}

pub(super) fn publish_ready(path: &Path, value: &Value) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(path.parent().ok_or("invalid_ready_path")?)
        .map_err(|_| "ready_create_failed")?;
    write_json(file.as_file_mut(), value)?;
    file.persist_noclobber(path)
        .map_err(|_| "ready_publish_failed")?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub schema_version: u32,
    pub source: ItemSpaceState,
    pub target_node: String,
    pub target_epoch: String,
}

pub(super) fn read_binding(file: &File) -> Result<Binding> {
    require(
        file.metadata()
            .map_err(|_| "binding_metadata_failed")?
            .len()
            <= 262_144,
        "binding_too_large",
    )?;
    serde_json::from_reader(file).map_err(|_| "invalid_binding")
}

pub(super) struct Output {
    report: File,
    events: BufWriter<File>,
    started: Instant,
    records: u64,
}

impl Output {
    pub fn open(path: &Path, started: Instant) -> Result<Self> {
        Ok(Self {
            report: create_private(path)?,
            events: BufWriter::with_capacity(
                64 * 1024,
                create_private(&sibling(path, ".events.jsonl"))?,
            ),
            started,
            records: 0,
        })
    }

    pub fn event(&mut self, kind: &str, value: Value) -> Result<()> {
        self.records += 1;
        serde_json::to_writer(
            &mut self.events,
            &json!({
                "record": self.records, "elapsed_ms": millis(self.started),
                "event": kind, "data": value,
            }),
        )
        .map_err(|_| "evidence_write_failed")?;
        self.events
            .write_all(b"\n")
            .map_err(|_| "evidence_write_failed")
    }

    pub fn flush(&mut self) -> Result<()> {
        self.events.flush().map_err(|_| "evidence_flush_failed")
    }

    pub fn finish_events(&mut self) -> Result<()> {
        self.flush()?;
        self.events
            .get_ref()
            .sync_all()
            .map_err(|_| "evidence_sync_failed")
    }

    pub fn finish_report(&mut self, report: &Value) -> Result<()> {
        write_json(&mut self.report, report)
    }
}
