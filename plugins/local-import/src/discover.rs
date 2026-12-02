use crate::{
    metadata,
    source::{Root, changed, child, fingerprint, hex, io_error, unhex},
    work::{Result, Stop},
};
use rustix::fs::Dir;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use weft_plugin_sdk::{ConnectError, DiscoverRequest, DiscoveryFrame, MAX_PAGE_RECORDS};

pub const MAX_CURSOR_BYTES: usize = 8 * 1024;
pub const MAX_PAGE_BYTES: usize = 512 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    schema: u32,
    scope: String,
    relative: String,
    revision: String,
    after: String,
}

pub(crate) fn discover(
    root: &Root,
    request: &DiscoverRequest,
    stop: &Stop,
) -> Result<DiscoveryFrame> {
    if request.page_size == 0 || request.page_size as usize > MAX_PAGE_RECORDS {
        return Err(ConnectError::invalid_argument(
            "page size must be between one and 128",
        ));
    }
    let relative = root.relative(&request.target)?;
    if std::str::from_utf8(&relative).is_err() {
        return Err(ConnectError::failed_precondition(
            "non-UTF-8 paths cannot be imported",
        ));
    }
    let entry = metadata::target(root, &relative, stop)?;
    if entry.version.is_empty() {
        return Err(ConnectError::failed_precondition(
            "entry is not a readable regular file or directory",
        ));
    }
    if request.describe_only || !entry.directory {
        if !request.cursor.is_empty() {
            return Err(ConnectError::invalid_argument(
                "single entries have no continuation cursor",
            ));
        }
        return Ok(DiscoveryFrame {
            entry: Some(entry).into(),
            r#final: true,
            ..Default::default()
        });
    }
    let file = root.open_relative(&relative, stop)?;
    let before = file.metadata().map_err(io_error)?;
    if !before.is_dir() {
        return Err(ConnectError::failed_precondition(
            "discovery requires a regular file or directory",
        ));
    }
    let revision = fingerprint(&before);
    let after = if request.cursor.is_empty() {
        Vec::new()
    } else {
        if request.cursor.len() > MAX_CURSOR_BYTES {
            return Err(ConnectError::invalid_argument("cursor exceeds 8 KiB"));
        }
        let cursor: Cursor = serde_json::from_slice(&request.cursor)
            .map_err(|_| ConnectError::invalid_argument("invalid local directory cursor"))?;
        if cursor.schema != 1
            || cursor.scope != root.scope
            || cursor.relative != hex(&relative)
            || cursor.revision != revision
        {
            return Err(ConnectError::failed_precondition(
                "directory cursor invalidated; restart discovery",
            ));
        }
        let after = unhex(&cursor.after, 255)?;
        if after.is_empty() || after.contains(&b'/') || after.contains(&0) {
            return Err(ConnectError::invalid_argument(
                "invalid directory cursor name",
            ));
        }
        after
    };
    // Scan on disk each time, keeping only the smallest page_size + 1 names after the key.
    // This trades O(directory entries) work per page for bounded memory and no cursor registry.
    let mut names = BTreeSet::new();
    let entries = Dir::read_from(&file).map_err(|error| io_error(error.into()))?;
    for entry in entries {
        stop.check()?;
        let entry = entry.map_err(|error| io_error(error.into()))?;
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." || name <= after.as_slice() {
            continue;
        }
        if name.len() > 255 {
            return Err(ConnectError::resource_exhausted(
                "directory entry name exceeds 255 bytes",
            ));
        }
        names.insert(name.to_vec());
        if names.len() > request.page_size as usize + 1 {
            names.pop_last();
        }
    }
    let available = names.len();
    let mut targets = Vec::new();
    let mut total = 0;
    let mut last = Vec::new();
    for name in names.into_iter().take(request.page_size as usize) {
        stop.check()?;
        let target = metadata::target(root, &child(&relative, &name)?, stop)?;
        // Conservative protobuf bound, with headroom for JSON transport and cursor/envelope.
        let bound = target.id.len()
            + target.display_name.len()
            + target.version.len()
            + target.metadata.len()
            + target.public_metadata.len()
            + 128;
        if total + bound > MAX_PAGE_BYTES {
            break;
        }
        total += bound;
        targets.push(target);
        last = name;
    }
    root.check(stop)?;
    let current = root.open_relative(&relative, stop)?;
    if fingerprint(&file.metadata().map_err(io_error)?) != revision
        || fingerprint(&current.metadata().map_err(io_error)?) != revision
    {
        return Err(changed());
    }
    let next_cursor = if available > targets.len() {
        if last.is_empty() {
            return Err(ConnectError::resource_exhausted(
                "one local record exceeds the page budget",
            ));
        }
        serde_json::to_vec(&Cursor {
            schema: 1,
            scope: root.scope.clone(),
            relative: hex(&relative),
            revision,
            after: hex(&last),
        })
        .map_err(|_| ConnectError::internal("cursor encoding failed"))?
    } else {
        Vec::new()
    };
    Ok(DiscoveryFrame {
        entry: Some(entry).into(),
        targets,
        r#final: next_cursor.is_empty(),
        cursor: next_cursor,
        ..Default::default()
    })
}
