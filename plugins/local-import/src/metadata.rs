//! Bounded local observations, not website identity or instructions to consume/delete sidecars.
use crate::{
    source::{Root, fingerprint, io_error, relative_path},
    work::{Result, Stop},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{io::Read, os::unix::ffi::OsStrExt, path::Path};
use weft_plugin_sdk::{ConnectError, ErrorCode, Target};

pub const MAX_SIDECAR_BYTES: usize = 64 * 1024;
pub const MAX_METADATA_BYTES: usize = 12 * 1024;
const MAX_FIELDS_BYTES: usize = 8 * 1024;
const MEDIA_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mkv", "webm", "mov", "avi", "mpeg", "mpg", "ts", "wmv", "flv", "mp3", "m4a",
    "wav", "flac", "ogg", "opus", "aac",
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SourceIssue {
    NonUtf8Name,
    UnsupportedEntry,
    Unreadable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalMetadata {
    pub schema: u32,
    pub relative_path: Option<String>,
    pub issue: Option<SourceIssue>,
    pub sidecar: Option<Sidecar>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SidecarStatus {
    Parsed,
    Unsupported,
    Invalid,
    TooLarge,
    Ambiguous,
    Unreadable,
    Changed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sidecar {
    pub source: Option<String>,
    pub status: SidecarStatus,
    pub format: Option<String>,
    pub version: Option<String>,
    pub fields: Option<Fields>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Fields {
    pub title: Option<String>,
    pub description: Option<String>,
    pub source_url: Option<String>,
    pub authors: Vec<String>,
    pub tags: Vec<String>,
    pub published_at: Option<String>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum CompanionRole {
    Subtitle,
    Metadata,
}

#[derive(Serialize)]
struct PublicCompanion {
    companion: CompanionRole,
}

pub(crate) fn target(root: &Root, relative: &[u8], stop: &Stop) -> Result<Target> {
    stop.check()?;
    let mut metadata = LocalMetadata {
        schema: 1,
        relative_path: std::str::from_utf8(relative).ok().map(str::to_owned),
        issue: None,
        sidecar: None,
    };
    let mut result = Target {
        id: root.id(relative)?,
        display_name: root.name(relative),
        ..Default::default()
    };
    if metadata.relative_path.is_none() {
        metadata.issue = Some(SourceIssue::NonUtf8Name);
    } else {
        match root.open_relative(relative, stop) {
            Ok(file) => {
                let before = file.metadata().map_err(io_error)?;
                if before.is_file() || before.is_dir() {
                    result.directory = before.is_dir();
                    result.size = before.is_file().then_some(before.len());
                    result.version = fingerprint(&before);
                    if before.is_file() {
                        metadata.sidecar = sidecar(root, relative, stop)?;
                        if let Some(companion) =
                            companion_role(root, relative, metadata.sidecar.as_ref(), stop)?
                        {
                            result.public_metadata =
                                serde_json::to_vec(&PublicCompanion { companion }).map_err(
                                    |_| ConnectError::internal("local companion encoding failed"),
                                )?;
                        }
                    }
                    let current = root.open_relative(relative, stop)?;
                    if fingerprint(&file.metadata().map_err(io_error)?) != result.version
                        || fingerprint(&current.metadata().map_err(io_error)?) != result.version
                    {
                        return Err(crate::source::changed());
                    }
                } else {
                    metadata.issue = Some(SourceIssue::UnsupportedEntry);
                }
            }
            Err(error) if error.code == ErrorCode::Canceled => return Err(error),
            Err(_) => metadata.issue = Some(SourceIssue::Unreadable),
        }
    }
    root.check(stop)?;
    result.metadata = serde_json::to_vec(&metadata)
        .map_err(|_| ConnectError::internal("local metadata encoding failed"))?;
    if result.metadata.len() > MAX_METADATA_BYTES {
        return Err(ConnectError::resource_exhausted(
            "local metadata exceeds 12 KiB",
        ));
    }
    Ok(result)
}

fn companion_role(
    root: &Root,
    relative: &[u8],
    observation: Option<&Sidecar>,
    stop: &Stop,
) -> Result<Option<CompanionRole>> {
    // A single-file selection grants no access to its siblings.
    if relative.is_empty() {
        return Ok(None);
    }
    let path = relative_path(relative);
    let (Some(stem), Some(extension)) = (
        path.file_stem().and_then(|stem| stem.to_str()),
        path.extension().and_then(|extension| extension.to_str()),
    ) else {
        return Ok(None);
    };
    let extension = extension.to_ascii_lowercase();
    let role = match extension.as_str() {
        "srt" | "ass" | "ssa" | "vtt" | "sub" => CompanionRole::Subtitle,
        "json" => CompanionRole::Metadata,
        _ => return Ok(None),
    };
    let exact_stem = match role {
        CompanionRole::Subtitle => Some(stem),
        CompanionRole::Metadata => observation
            .filter(|sidecar| sidecar.status == SidecarStatus::Parsed)
            .map(|_| stem),
    };
    let qualified_stem = stem
        .rsplit_once('.')
        .filter(|(base, _)| !base.is_empty())
        .filter(|(_, qualifier)| match role {
            CompanionRole::Subtitle => is_language_suffix(qualifier),
            CompanionRole::Metadata => qualifier.eq_ignore_ascii_case("info"),
        })
        .map(|(base, _)| base);
    for candidate in exact_stem.into_iter().chain(qualified_stem) {
        if !has_media_sibling(root, &path, candidate, stop)? {
            continue;
        }
        return Ok(Some(role));
    }
    Ok(None)
}

fn has_media_sibling(root: &Root, path: &Path, stem: &str, stop: &Stop) -> Result<bool> {
    for extension in MEDIA_EXTENSIONS {
        for extension in [(*extension).into(), extension.to_ascii_uppercase()] {
            let sibling = path.with_file_name(format!("{stem}.{extension}"));
            match root.open_relative(sibling.as_os_str().as_bytes(), stop) {
                Ok(file) if file.metadata().is_ok_and(|stat| stat.is_file()) => return Ok(true),
                Err(error) if error.code == ErrorCode::Canceled => return Err(error),
                _ => {}
            }
        }
    }
    Ok(false)
}

fn is_language_suffix(suffix: &str) -> bool {
    let mut parts = suffix.split('-');
    parts.next().is_some_and(|part| {
        matches!(part.len(), 2 | 3) && part.bytes().all(|byte| byte.is_ascii_alphabetic())
    }) && parts.all(|part| {
        (2..=8).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

fn observation(source: Option<String>, status: SidecarStatus) -> Sidecar {
    Sidecar {
        source,
        status,
        format: None,
        version: None,
        fields: None,
    }
}

fn sidecar(root: &Root, relative: &[u8], stop: &Stop) -> Result<Option<Sidecar>> {
    let path = relative_path(relative);
    let own_json = if relative.is_empty() {
        root.path.extension()
    } else {
        path.extension()
    }
    .is_some_and(|extension| extension == "json");
    let candidates = if own_json {
        vec![relative.to_vec()]
    } else if root.directory {
        vec![
            path.with_extension("json").as_os_str().as_bytes().to_vec(),
            path.with_extension("info.json")
                .as_os_str()
                .as_bytes()
                .to_vec(),
        ]
    } else {
        // A selected file grants no access to siblings outside that root.
        return Ok(None);
    };
    let mut found = None;
    for candidate in candidates {
        stop.check()?;
        let file = match root.open_relative(&candidate, stop) {
            Ok(file) => file,
            Err(error) if error.code == ErrorCode::NotFound => continue,
            Err(error) if error.code == ErrorCode::Canceled => return Err(error),
            Err(_) => {
                return Ok(Some(observation(
                    std::str::from_utf8(&candidate).ok().map(str::to_owned),
                    SidecarStatus::Unreadable,
                )));
            }
        };
        if found.is_some() {
            return Ok(Some(observation(None, SidecarStatus::Ambiguous)));
        }
        found = Some((candidate, file));
    }
    let Some((candidate, file)) = found else {
        return Ok(None);
    };
    let mut result = observation(
        std::str::from_utf8(&candidate).ok().map(str::to_owned),
        SidecarStatus::Invalid,
    );
    let before = match file.metadata() {
        Ok(before) if before.is_file() => before,
        _ => {
            result.status = SidecarStatus::Unreadable;
            return Ok(Some(result));
        }
    };
    result.version = Some(fingerprint(&before));
    if before.len() > MAX_SIDECAR_BYTES as u64 {
        result.status = SidecarStatus::TooLarge;
        return Ok(Some(result));
    }
    let mut bytes = Vec::with_capacity(before.len() as usize);
    let mut buffer = [0; 8192];
    while bytes.len() <= MAX_SIDECAR_BYTES {
        stop.check()?;
        let remaining = (MAX_SIDECAR_BYTES + 1 - bytes.len()).min(buffer.len());
        match (&file).read(&mut buffer[..remaining]) {
            Ok(0) => break,
            Ok(count) => bytes.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => {
                result.status = SidecarStatus::Unreadable;
                return Ok(Some(result));
            }
        }
    }
    stop.check()?;
    let current = match root.open_relative(&candidate, stop) {
        Ok(current) => current,
        Err(error) if error.code == ErrorCode::Canceled => return Err(error),
        Err(_) => {
            result.status = SidecarStatus::Changed;
            return Ok(Some(result));
        }
    };
    let after = match file.metadata() {
        Ok(after) => after,
        Err(_) => {
            result.status = SidecarStatus::Unreadable;
            return Ok(Some(result));
        }
    };
    if fingerprint(&before) != fingerprint(&after)
        || !current
            .metadata()
            .is_ok_and(|after| fingerprint(&after) == fingerprint(&before))
    {
        result.status = SidecarStatus::Changed;
        return Ok(Some(result));
    }
    if bytes.len() > MAX_SIDECAR_BYTES {
        result.status = SidecarStatus::TooLarge;
        return Ok(Some(result));
    }
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    let value: Value = match serde_json::from_slice(bytes) {
        Ok(value) => value,
        Err(_) => return Ok(Some(result)),
    };
    let format = if value.get("__type").and_then(Value::as_str)
        == Some("com.charliemonroe.Downie.4.metadata")
    {
        "downie4"
    } else if value.get("extractor").and_then(Value::as_str).is_some()
        || value.get("extractor_key").and_then(Value::as_str).is_some()
    {
        "yt_dlp"
    } else {
        result.status = SidecarStatus::Unsupported;
        return Ok(Some(result));
    };
    result.format = Some(format.to_owned());
    match fields(&value, format) {
        Ok(fields) => {
            result.status = SidecarStatus::Parsed;
            result.fields = Some(fields);
        }
        Err(status) => result.status = status,
    }
    Ok(Some(result))
}

fn text(
    value: &Value,
    keys: &[&str],
    limit: usize,
) -> std::result::Result<Option<String>, SidecarStatus> {
    for key in keys {
        let Some(value) = value.get(*key).filter(|value| !value.is_null()) else {
            continue;
        };
        let value = value.as_str().ok_or(SidecarStatus::Invalid)?;
        if value.len() > limit {
            return Err(SidecarStatus::TooLarge);
        }
        return Ok(Some(value.to_owned()));
    }
    Ok(None)
}

fn strings(
    value: Option<&Value>,
    limit: usize,
    length: usize,
    scalar: bool,
) -> std::result::Result<Vec<String>, SidecarStatus> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    if scalar && value.is_string() {
        let value = value.as_str().unwrap();
        return if value.len() <= length {
            Ok(vec![value.to_owned()])
        } else {
            Err(SidecarStatus::TooLarge)
        };
    }
    let values = value.as_array().ok_or(SidecarStatus::Invalid)?;
    if values.len() > limit {
        return Err(SidecarStatus::TooLarge);
    }
    values
        .iter()
        .map(|value| {
            let value = value.as_str().ok_or(SidecarStatus::Invalid)?;
            if value.len() > length {
                Err(SidecarStatus::TooLarge)
            } else {
                Ok(value.to_owned())
            }
        })
        .collect()
}

fn fields(value: &Value, format: &str) -> std::result::Result<Fields, SidecarStatus> {
    let result = Fields {
        title: text(value, &["title"], 1024)?,
        description: text(value, &["description"], 2048)?,
        source_url: text(
            value,
            if format == "downie4" {
                &["url", "referer", "referrer"]
            } else {
                &["webpage_url", "original_url"]
            },
            2048,
        )?,
        authors: if format == "downie4" {
            strings(
                value.get("authors").or_else(|| value.get("author")),
                16,
                256,
                true,
            )?
        } else {
            text(value, &["uploader", "creator"], 256)?
                .into_iter()
                .collect()
        },
        tags: strings(value.get("tags"), 32, 128, false)?,
        published_at: text(
            value,
            if format == "downie4" {
                &["uploadDate", "upload_date"]
            } else {
                &["upload_date"]
            },
            128,
        )?,
    };
    if serde_json::to_vec(&result)
        .map_err(|_| SidecarStatus::Invalid)?
        .len()
        > MAX_FIELDS_BYTES
    {
        return Err(SidecarStatus::TooLarge);
    }
    Ok(result)
}
