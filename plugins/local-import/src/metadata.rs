//! Bounded local observations, not website identity or instructions to consume/delete sidecars.
use crate::{
    source::{Root, child, fingerprint, identity, io_error, relative_path},
    work::{Result, Stop},
    xattr::{
        self, MAX_OBSERVATION_AUTHOR_BYTES, MAX_OBSERVATION_AUTHORS,
        MAX_OBSERVATION_DESCRIPTION_BYTES, MAX_OBSERVATION_TITLE_BYTES, MAX_OBSERVATION_URLS,
        XattrObservation, sanitize_public_text, sanitize_public_url, truncate_utf8,
    },
};
use rustix::fs::Dir;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{File, Metadata},
    io::Read,
    os::unix::ffi::OsStrExt,
    path::Path,
};
use weft_plugin_sdk::{ConnectError, ErrorCode, Target};

pub const MAX_SIDECAR_BYTES: usize = 64 * 1024;
pub const MAX_METADATA_BYTES: usize = 12 * 1024;
pub const MAX_PUBLIC_OBSERVATION_BYTES: usize = 4 * 1024;
pub const LOCAL_OBSERVATION_SCHEMA_VERSION: u32 = 1;
const MAX_FIELDS_BYTES: usize = 8 * 1024;

const MEDIA_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mkv", "webm", "mov", "avi", "mpeg", "mpg", "ts", "wmv", "flv", "mp3", "m4a",
    "wav", "flac", "ogg", "opus", "aac",
];
const COMPANION_MEDIA_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mkv", "webm", "mov", "avi", "mpeg", "mpg", "ts", "wmv", "flv", "mp3", "m4a",
    "wav", "flac", "ogg", "opus", "aac", "jpg", "jpeg", "png", "webp", "gif", "avif", "heic",
    "heif", "bmp", "tif", "tiff", "jxl", "cbz", "cbr", "cb7", "zip", "pdf", "epub",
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

/// Strictly bounded, allowlisted public local observation handed off via
/// `Target.public_metadata["local_observation"]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LocalObservation {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_blake3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_client: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downloaded_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

impl Default for LocalObservation {
    fn default() -> Self {
        Self {
            schema_version: LOCAL_OBSERVATION_SCHEMA_VERSION,
            sidecar_format: None,
            sidecar_blake3: None,
            media_revision: None,
            source_urls: Vec::new(),
            download_client: None,
            downloaded_ms: None,
            title: None,
            description: None,
            authors: Vec::new(),
            width: None,
            height: None,
        }
    }
}

impl LocalObservation {
    /// True when at least one substantive observation field (other than `schema_version` and
    /// `media_revision`) is populated.
    pub fn has_observations(&self) -> bool {
        self.sidecar_format.is_some()
            || self.sidecar_blake3.is_some()
            || !self.source_urls.is_empty()
            || self.download_client.is_some()
            || self.downloaded_ms.is_some()
            || self.title.is_some()
            || self.description.is_some()
            || !self.authors.is_empty()
            || self.width.is_some()
            || self.height.is_some()
    }

    /// Bound this observation so its serialized JSON fits strictly within `max_bytes`.
    /// High-value provenance fields (`sidecar_format`, `sidecar_blake3`, `media_revision`,
    /// `download_client`, `downloaded_ms`, `width`, `height`) are preserved first; `source_urls`
    /// are dropped whole from the tail rather than truncated mid-URL.
    pub fn into_bounded(mut self, max_bytes: usize) -> Option<Self> {
        self.schema_version = LOCAL_OBSERVATION_SCHEMA_VERSION;
        if !self.has_observations() {
            return None;
        }
        let encoded_len = |obs: &Self| serde_json::to_vec(obs).map(|bytes| bytes.len()).ok();
        let mut current_len = encoded_len(&self)?;
        while current_len > max_bytes {
            if let Some(description) = &mut self.description {
                if description.len() <= 32 {
                    self.description = None;
                } else {
                    let next_len = description.len() / 2;
                    let shrunk = truncate_utf8(description, next_len).trim().to_owned();
                    if shrunk.is_empty() || shrunk.len() == description.len() {
                        self.description = None;
                    } else {
                        *description = shrunk;
                    }
                }
            } else if !self.authors.is_empty() {
                if self.authors.len() > 1 {
                    self.authors.pop();
                } else {
                    self.authors.clear();
                }
            } else if let Some(title) = &mut self.title {
                if title.len() <= 32 {
                    self.title = None;
                } else {
                    let next_len = title.len() / 2;
                    let shrunk = truncate_utf8(title, next_len).trim().to_owned();
                    if shrunk.is_empty() || shrunk.len() == title.len() {
                        self.title = None;
                    } else {
                        *title = shrunk;
                    }
                }
            } else if !self.source_urls.is_empty() {
                self.source_urls.pop();
            } else {
                return None;
            }
            if !self.has_observations() {
                return None;
            }
            current_len = encoded_len(&self)?;
        }
        Some(self)
    }

    fn apply_sidecar_fields(&mut self, fields: &Fields) {
        if let Some(raw_url) = &fields.source_url
            && self.source_urls.len() < MAX_OBSERVATION_URLS
            && let Some(sanitized) = sanitize_public_url(raw_url)
            && !self.source_urls.contains(&sanitized)
        {
            self.source_urls.push(sanitized);
        }
        if self.title.is_none()
            && let Some(raw_title) = &fields.title
        {
            self.title = sanitize_public_text(raw_title, MAX_OBSERVATION_TITLE_BYTES, false);
        }
        if self.description.is_none()
            && let Some(raw_desc) = &fields.description
        {
            self.description =
                sanitize_public_text(raw_desc, MAX_OBSERVATION_DESCRIPTION_BYTES, true);
        }
        if self.authors.is_empty() {
            for raw_author in &fields.authors {
                if self.authors.len() >= MAX_OBSERVATION_AUTHORS {
                    break;
                }
                if let Some(author) =
                    sanitize_public_text(raw_author, MAX_OBSERVATION_AUTHOR_BYTES, false)
                    && !self.authors.contains(&author)
                {
                    self.authors.push(author);
                }
            }
        }
    }

    fn apply_xattr(&mut self, xattr: XattrObservation) {
        for url in xattr.source_urls {
            if self.source_urls.len() >= MAX_OBSERVATION_URLS {
                break;
            }
            if !self.source_urls.contains(&url) {
                self.source_urls.push(url);
            }
        }
        if self.download_client.is_none() {
            self.download_client = xattr.download_client;
        }
        if self.downloaded_ms.is_none() {
            self.downloaded_ms = xattr.downloaded_ms;
        }
        if self.title.is_none() {
            self.title = xattr.title;
        }
        if self.description.is_none() {
            self.description = xattr.description;
        }
        if self.authors.is_empty() {
            self.authors = xattr.authors;
        }
        if self.width.is_none() {
            self.width = xattr.width;
        }
        if self.height.is_none() {
            self.height = xattr.height;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CompanionRole {
    Subtitle,
    Metadata,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MetadataSidecarFormat {
    Nfo,
    ComicInfo,
    GalleryInfoTxt,
    InfoJson,
    JsonSidecar,
}

impl MetadataSidecarFormat {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Nfo => "nfo",
            Self::ComicInfo => "comic_info",
            Self::GalleryInfoTxt => "gallery_info_txt",
            Self::InfoJson => "info_json",
            Self::JsonSidecar => "json_sidecar",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompanionMatch {
    Subtitle,
    Metadata(MetadataSidecarFormat),
}

#[derive(Serialize)]
struct PublicMetadataEnvelope {
    #[serde(skip_serializing_if = "Option::is_none")]
    companion: Option<CompanionRole>,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_observation: Option<LocalObservation>,
}

struct SidecarProbe {
    sidecar: Sidecar,
    blake3: Option<String>,
    candidate: Option<Vec<u8>>,
    identity: Option<(u64, u64)>,
}

struct PairedSidecarObservation {
    format: MetadataSidecarFormat,
    blake3: Option<String>,
    fields: Option<Fields>,
}

enum BoundedRead {
    Bytes { bytes: Vec<u8>, blake3: String },
    TooLarge,
    Unreadable,
    Changed,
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
                        let probe = sidecar(root, relative, stop)?;
                        metadata.sidecar = probe.as_ref().map(|item| item.sidecar.clone());
                        let companion =
                            classify_companion(root, relative, metadata.sidecar.as_ref(), stop)?;
                        let (companion_role, local_observation) = match companion {
                            Some(CompanionMatch::Subtitle) => (Some(CompanionRole::Subtitle), None),
                            Some(CompanionMatch::Metadata(format)) => {
                                let obs = build_companion_observation(
                                    root,
                                    relative,
                                    &file,
                                    &before,
                                    format,
                                    probe.as_ref(),
                                    stop,
                                )?;
                                (Some(CompanionRole::Metadata), Some(obs))
                            }
                            None => {
                                let obs = build_media_observation(
                                    root,
                                    relative,
                                    &file,
                                    &result.version,
                                    probe.as_ref(),
                                    stop,
                                )?;
                                (None, obs)
                            }
                        };
                        result.public_metadata =
                            encode_public_metadata(companion_role, local_observation)?;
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

fn encode_public_metadata(
    companion: Option<CompanionRole>,
    local_observation: Option<LocalObservation>,
) -> Result<Vec<u8>> {
    // Reserve headroom for the outer envelope (`{"companion":"metadata","local_observation":}`)
    // so both `local_observation` and the entire `Target.public_metadata` fit within 4 KiB.
    const ENVELOPE_OVERHEAD: usize = 64;
    let budget = MAX_PUBLIC_OBSERVATION_BYTES - ENVELOPE_OVERHEAD;
    let mut bounded = local_observation.and_then(|obs| obs.into_bounded(budget));
    if companion.is_none() && bounded.is_none() {
        return Ok(Vec::new());
    }
    let mut encoded = serde_json::to_vec(&PublicMetadataEnvelope {
        companion,
        local_observation: bounded.clone(),
    })
    .map_err(|_| ConnectError::internal("local public metadata encoding failed"))?;
    if encoded.len() > MAX_PUBLIC_OBSERVATION_BYTES
        && let Some(obs) = bounded.take()
    {
        let tighter = MAX_PUBLIC_OBSERVATION_BYTES.saturating_sub(encoded.len() - budget + 16);
        let bounded = obs.into_bounded(tighter);
        if companion.is_none() && bounded.is_none() {
            return Ok(Vec::new());
        }
        encoded = serde_json::to_vec(&PublicMetadataEnvelope {
            companion,
            local_observation: bounded,
        })
        .map_err(|_| ConnectError::internal("local public metadata encoding failed"))?;
    }
    if encoded.len() > MAX_PUBLIC_OBSERVATION_BYTES {
        return Err(ConnectError::resource_exhausted(
            "local public metadata exceeds 4 KiB",
        ));
    }
    Ok(encoded)
}

fn build_companion_observation(
    root: &Root,
    relative: &[u8],
    file: &File,
    before: &Metadata,
    format: MetadataSidecarFormat,
    own_json_probe: Option<&SidecarProbe>,
    stop: &Stop,
) -> Result<LocalObservation> {
    let mut obs = LocalObservation {
        schema_version: LOCAL_OBSERVATION_SCHEMA_VERSION,
        sidecar_format: Some(format.as_str().to_owned()),
        ..Default::default()
    };
    let is_own_json = matches!(
        format,
        MetadataSidecarFormat::InfoJson | MetadataSidecarFormat::JsonSidecar
    );
    if is_own_json
        && let Some(probe) = own_json_probe
        && probe.candidate.as_deref() == Some(relative)
    {
        if probe.sidecar.status == SidecarStatus::Changed {
            return Err(crate::source::changed());
        }
        obs.sidecar_blake3 = probe.blake3.clone();
        if probe.sidecar.status == SidecarStatus::Parsed
            && let Some(fields) = &probe.sidecar.fields
        {
            obs.apply_sidecar_fields(fields);
        }
        return Ok(obs);
    }

    match read_bounded_file_bytes(root, relative, file, before, stop)? {
        BoundedRead::Bytes { blake3, .. } => {
            obs.sidecar_blake3 = Some(blake3);
        }
        BoundedRead::Changed => return Err(crate::source::changed()),
        BoundedRead::TooLarge | BoundedRead::Unreadable => {}
    }
    Ok(obs)
}

fn build_media_observation(
    root: &Root,
    relative: &[u8],
    file: &File,
    version: &str,
    json_probe: Option<&SidecarProbe>,
    stop: &Stop,
) -> Result<Option<LocalObservation>> {
    let mut obs = LocalObservation::default();

    if root.directory
        && !relative.is_empty()
        && !is_sidecar_or_subtitle_filename(relative)
        && let Some(paired) = probe_paired_sidecar(root, relative, json_probe, stop)?
    {
        obs.sidecar_format = Some(paired.format.as_str().to_owned());
        obs.sidecar_blake3 = paired.blake3;
        if let Some(fields) = &paired.fields {
            obs.apply_sidecar_fields(fields);
        }
    }

    let xattr_obs = xattr::inspect_file(file, stop)?;
    obs.apply_xattr(xattr_obs);

    if !obs.has_observations() {
        return Ok(None);
    }
    obs.media_revision = Some(version.to_owned());
    Ok(Some(obs))
}

fn is_sidecar_or_subtitle_filename(relative: &[u8]) -> bool {
    let path = relative_path(relative);
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    if name.eq_ignore_ascii_case("ComicInfo.xml")
        || name.eq_ignore_ascii_case("info.txt")
        || name.eq_ignore_ascii_case("info.json")
    {
        return true;
    }
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "json" | "nfo" | "srt" | "ass" | "ssa" | "vtt" | "sub"
            )
        })
}

fn has_companion_media_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            COMPANION_MEDIA_EXTENSIONS
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
        })
}

fn classify_companion(
    root: &Root,
    relative: &[u8],
    observation: Option<&Sidecar>,
    stop: &Stop,
) -> Result<Option<CompanionMatch>> {
    // A single-file selection grants no access to its siblings.
    if relative.is_empty() {
        return Ok(None);
    }
    let path = relative_path(relative);
    let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
        return Ok(None);
    };

    if file_name.eq_ignore_ascii_case("ComicInfo.xml") {
        return Ok(has_any_media_sibling(root, &path, stop)?
            .then_some(CompanionMatch::Metadata(MetadataSidecarFormat::ComicInfo)));
    }
    if file_name.eq_ignore_ascii_case("info.txt") {
        return Ok(
            has_any_media_sibling(root, &path, stop)?.then_some(CompanionMatch::Metadata(
                MetadataSidecarFormat::GalleryInfoTxt,
            )),
        );
    }
    if file_name.eq_ignore_ascii_case("info.json") {
        let has_sibling = has_media_sibling(root, &path, "info", COMPANION_MEDIA_EXTENSIONS, stop)?
            || has_any_media_sibling(root, &path, stop)?;
        return Ok(has_sibling.then_some(CompanionMatch::Metadata(MetadataSidecarFormat::InfoJson)));
    }

    let (Some(stem), Some(extension)) = (
        path.file_stem().and_then(|stem| stem.to_str()),
        path.extension().and_then(|extension| extension.to_str()),
    ) else {
        return Ok(None);
    };
    let extension = extension.to_ascii_lowercase();
    match extension.as_str() {
        "srt" | "ass" | "ssa" | "vtt" | "sub" => {
            let qualified_stem = stem
                .rsplit_once('.')
                .filter(|(base, _)| !base.is_empty())
                .filter(|(_, qualifier)| is_language_suffix(qualifier))
                .map(|(base, _)| base);
            for candidate in std::iter::once(stem).chain(qualified_stem) {
                if has_media_sibling(root, &path, candidate, MEDIA_EXTENSIONS, stop)? {
                    return Ok(Some(CompanionMatch::Subtitle));
                }
            }
            Ok(None)
        }
        "nfo" => {
            if has_media_sibling(root, &path, stem, COMPANION_MEDIA_EXTENSIONS, stop)? {
                return Ok(Some(CompanionMatch::Metadata(MetadataSidecarFormat::Nfo)));
            }
            if (file_name.eq_ignore_ascii_case("movie.nfo")
                || file_name.eq_ignore_ascii_case("tvshow.nfo"))
                && has_any_media_sibling(root, &path, stop)?
            {
                return Ok(Some(CompanionMatch::Metadata(MetadataSidecarFormat::Nfo)));
            }
            Ok(None)
        }
        "json" => {
            let parsed = observation.is_some_and(|sidecar| sidecar.status == SidecarStatus::Parsed);
            let qualified = stem.rsplit_once('.').filter(|(base, _)| !base.is_empty());
            if let Some((base, qualifier)) = qualified
                && qualifier.eq_ignore_ascii_case("info")
            {
                let exact = parsed.then_some(stem);
                for candidate in exact.into_iter().chain(std::iter::once(base)) {
                    if has_media_sibling(root, &path, candidate, COMPANION_MEDIA_EXTENSIONS, stop)?
                    {
                        return Ok(Some(CompanionMatch::Metadata(
                            MetadataSidecarFormat::InfoJson,
                        )));
                    }
                }
                return Ok(None);
            }
            if let Some((base, qualifier)) = qualified
                && qualifier.eq_ignore_ascii_case("meta")
            {
                let exact = parsed.then_some(stem);
                for candidate in exact.into_iter().chain(std::iter::once(base)) {
                    if has_media_sibling(root, &path, candidate, COMPANION_MEDIA_EXTENSIONS, stop)?
                    {
                        return Ok(Some(CompanionMatch::Metadata(
                            MetadataSidecarFormat::JsonSidecar,
                        )));
                    }
                }
                return Ok(None);
            }
            if parsed && has_media_sibling(root, &path, stem, COMPANION_MEDIA_EXTENSIONS, stop)? {
                return Ok(Some(CompanionMatch::Metadata(
                    MetadataSidecarFormat::JsonSidecar,
                )));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn has_media_sibling(
    root: &Root,
    path: &Path,
    stem: &str,
    extensions: &[&str],
    stop: &Stop,
) -> Result<bool> {
    // Support `<media_filename>.<sidecar_ext>` (e.g. `photo.jpg.info.json` -> `photo.jpg`).
    let stem_path = Path::new(stem);
    if stem_path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            extensions
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
        })
    {
        let direct = path.with_file_name(stem);
        match root.open_relative(direct.as_os_str().as_bytes(), stop) {
            Ok(file) if file.metadata().is_ok_and(|stat| stat.is_file()) => return Ok(true),
            Err(error) if error.code == ErrorCode::Canceled => return Err(error),
            _ => {}
        }
    }

    for extension in extensions {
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

fn has_any_media_sibling(root: &Root, path: &Path, stop: &Stop) -> Result<bool> {
    let parent_bytes = path
        .parent()
        .map(|parent| parent.as_os_str().as_bytes())
        .unwrap_or(&[]);
    let parent_dir = match root.open_relative(parent_bytes, stop) {
        Ok(dir) => dir,
        Err(error) if error.code == ErrorCode::Canceled => return Err(error),
        Err(_) => return Ok(false),
    };
    let entries = match Dir::read_from(&parent_dir) {
        Ok(entries) => entries,
        Err(_) => return Ok(false),
    };
    for entry in entries {
        stop.check()?;
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." {
            continue;
        }
        let Ok(name_str) = std::str::from_utf8(name) else {
            continue;
        };
        if !has_companion_media_extension(Path::new(name_str)) {
            continue;
        }
        let Ok(candidate) = child(parent_bytes, name) else {
            continue;
        };
        match root.open_relative(&candidate, stop) {
            Ok(file) if file.metadata().is_ok_and(|stat| stat.is_file()) => return Ok(true),
            Err(error) if error.code == ErrorCode::Canceled => return Err(error),
            _ => {}
        }
    }
    Ok(false)
}

fn probe_paired_sidecar(
    root: &Root,
    relative: &[u8],
    json_probe: Option<&SidecarProbe>,
    stop: &Stop,
) -> Result<Option<PairedSidecarObservation>> {
    let path = relative_path(relative);
    let mut matches: Vec<((u64, u64), PairedSidecarObservation)> = Vec::new();
    let mut stem_conflict = false;

    if let Some(probe) = json_probe {
        match probe.sidecar.status {
            SidecarStatus::Ambiguous | SidecarStatus::Unreadable | SidecarStatus::Changed => {
                stem_conflict = true;
            }
            SidecarStatus::Parsed => {
                if let (Some(cand), Some(id)) = (&probe.candidate, probe.identity) {
                    let format = if ends_with_ignore_ascii_case(cand, b".info.json") {
                        MetadataSidecarFormat::InfoJson
                    } else {
                        MetadataSidecarFormat::JsonSidecar
                    };
                    matches.push((
                        id,
                        PairedSidecarObservation {
                            format,
                            blake3: probe.blake3.clone(),
                            fields: probe.sidecar.fields.clone(),
                        },
                    ));
                }
            }
            SidecarStatus::Unsupported | SidecarStatus::Invalid | SidecarStatus::TooLarge => {
                // Dedicated `.info.json` companions still pair for blake3/format handoff even when
                // they are not `downie4`/`yt_dlp` JSON.
                if let (Some(cand), Some(id)) = (&probe.candidate, probe.identity)
                    && ends_with_ignore_ascii_case(cand, b".info.json")
                {
                    matches.push((
                        id,
                        PairedSidecarObservation {
                            format: MetadataSidecarFormat::InfoJson,
                            blake3: probe.blake3.clone(),
                            fields: None,
                        },
                    ));
                }
            }
        }
    }

    if stem_conflict {
        return Ok(None);
    }

    // Probe additional stem-paired sidecars (`<name>.info.json`, `<stem>.meta.json`,
    // `<name>.meta.json`, `<stem>.nfo`, `<name>.nfo`, `<name>.json`).
    let mut extra_candidates: Vec<(Vec<u8>, MetadataSidecarFormat, bool)> = Vec::new();
    let base_name = path.file_name().and_then(|name| name.to_str());
    if let Some(name) = base_name {
        let push_named = |list: &mut Vec<(Vec<u8>, MetadataSidecarFormat, bool)>,
                          file_name: String,
                          format: MetadataSidecarFormat,
                          require_parsed_json: bool| {
            let candidate = path
                .with_file_name(file_name)
                .as_os_str()
                .as_bytes()
                .to_vec();
            if candidate != relative && !list.iter().any(|(existing, _, _)| existing == &candidate)
            {
                list.push((candidate, format, require_parsed_json));
            }
        };
        push_named(
            &mut extra_candidates,
            format!("{name}.info.json"),
            MetadataSidecarFormat::InfoJson,
            false,
        );
        push_named(
            &mut extra_candidates,
            format!("{name}.meta.json"),
            MetadataSidecarFormat::JsonSidecar,
            false,
        );
        push_named(
            &mut extra_candidates,
            format!("{name}.nfo"),
            MetadataSidecarFormat::Nfo,
            false,
        );
        push_named(
            &mut extra_candidates,
            format!("{name}.json"),
            MetadataSidecarFormat::JsonSidecar,
            true,
        );
    }
    let stem_meta = path
        .with_extension("meta.json")
        .as_os_str()
        .as_bytes()
        .to_vec();
    if stem_meta != relative && !extra_candidates.iter().any(|(c, _, _)| c == &stem_meta) {
        extra_candidates.push((stem_meta, MetadataSidecarFormat::JsonSidecar, false));
    }
    let stem_nfo = path.with_extension("nfo").as_os_str().as_bytes().to_vec();
    if stem_nfo != relative && !extra_candidates.iter().any(|(c, _, _)| c == &stem_nfo) {
        extra_candidates.push((stem_nfo, MetadataSidecarFormat::Nfo, false));
    }

    for (candidate, format, require_parsed_json) in extra_candidates {
        stop.check()?;
        match open_and_probe_paired_candidate(root, &candidate, format, require_parsed_json, stop)?
        {
            PairedCandidateProbe::Matched(id, paired) => {
                if !matches.iter().any(|(existing_id, _)| *existing_id == id) {
                    matches.push((id, paired));
                    if matches.len() > 1 {
                        return Ok(None);
                    }
                }
            }
            PairedCandidateProbe::Absent => {}
            PairedCandidateProbe::Refused => return Ok(None),
        }
    }

    if matches.len() == 1 {
        return Ok(Some(matches.remove(0).1));
    }

    // If no stem-paired sidecar matched and this is a recognized media file, check directory-level
    // metadata sidecars (`ComicInfo.xml`, `info.txt`, `movie.nfo`, `tvshow.nfo`, `info.json`).
    if !has_companion_media_extension(&path) {
        return Ok(None);
    }

    let dir_candidates: &[(&[&str], MetadataSidecarFormat)] = &[
        (
            &["ComicInfo.xml", "comicinfo.xml"],
            MetadataSidecarFormat::ComicInfo,
        ),
        (
            &["info.txt", "Info.txt"],
            MetadataSidecarFormat::GalleryInfoTxt,
        ),
        (&["movie.nfo"], MetadataSidecarFormat::Nfo),
        (&["tvshow.nfo"], MetadataSidecarFormat::Nfo),
        (&["info.json"], MetadataSidecarFormat::InfoJson),
    ];

    for (names, format) in dir_candidates {
        for name in *names {
            stop.check()?;
            let candidate = path.with_file_name(name).as_os_str().as_bytes().to_vec();
            if candidate == relative {
                continue;
            }
            match open_and_probe_paired_candidate(root, &candidate, *format, false, stop)? {
                PairedCandidateProbe::Matched(id, paired) => {
                    if !matches.iter().any(|(existing_id, _)| *existing_id == id) {
                        matches.push((id, paired));
                        if matches.len() > 1 {
                            return Ok(None);
                        }
                    }
                    break;
                }
                PairedCandidateProbe::Absent => continue,
                PairedCandidateProbe::Refused => return Ok(None),
            }
        }
    }

    if matches.len() == 1 {
        Ok(Some(matches.remove(0).1))
    } else {
        Ok(None)
    }
}

enum PairedCandidateProbe {
    Matched((u64, u64), PairedSidecarObservation),
    Absent,
    Refused,
}

fn open_and_probe_paired_candidate(
    root: &Root,
    candidate: &[u8],
    format: MetadataSidecarFormat,
    require_parsed_json: bool,
    stop: &Stop,
) -> Result<PairedCandidateProbe> {
    let file = match root.open_relative(candidate, stop) {
        Ok(file) => file,
        Err(error) if error.code == ErrorCode::NotFound => return Ok(PairedCandidateProbe::Absent),
        Err(error) if error.code == ErrorCode::Canceled => return Err(error),
        Err(_) => return Ok(PairedCandidateProbe::Refused),
    };
    let Ok(before) = file.metadata() else {
        return Ok(PairedCandidateProbe::Refused);
    };
    if !before.is_file() {
        return Ok(PairedCandidateProbe::Refused);
    }
    let id = identity(&before);
    match read_bounded_file_bytes(root, candidate, &file, &before, stop)? {
        BoundedRead::Bytes { bytes, blake3 } => {
            let parsed_fields = if matches!(
                format,
                MetadataSidecarFormat::InfoJson | MetadataSidecarFormat::JsonSidecar
            ) {
                parse_recognized_json_fields(&bytes)
            } else {
                None
            };
            if require_parsed_json && parsed_fields.is_none() {
                return Ok(PairedCandidateProbe::Absent);
            }
            Ok(PairedCandidateProbe::Matched(
                id,
                PairedSidecarObservation {
                    format,
                    blake3: Some(blake3),
                    fields: parsed_fields,
                },
            ))
        }
        BoundedRead::TooLarge => {
            if require_parsed_json {
                return Ok(PairedCandidateProbe::Absent);
            }
            Ok(PairedCandidateProbe::Matched(
                id,
                PairedSidecarObservation {
                    format,
                    blake3: None,
                    fields: None,
                },
            ))
        }
        BoundedRead::Unreadable | BoundedRead::Changed => Ok(PairedCandidateProbe::Refused),
    }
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

fn read_bounded_file_bytes(
    root: &Root,
    candidate: &[u8],
    file: &File,
    before: &Metadata,
    stop: &Stop,
) -> Result<BoundedRead> {
    if before.len() > MAX_SIDECAR_BYTES as u64 {
        return Ok(BoundedRead::TooLarge);
    }
    let mut bytes = Vec::with_capacity(before.len() as usize);
    let mut buffer = [0; 8192];
    while bytes.len() <= MAX_SIDECAR_BYTES {
        stop.check()?;
        let remaining = (MAX_SIDECAR_BYTES + 1 - bytes.len()).min(buffer.len());
        match (&*file).read(&mut buffer[..remaining]) {
            Ok(0) => break,
            Ok(count) => bytes.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Ok(BoundedRead::Unreadable),
        }
    }
    stop.check()?;
    let current = match root.open_relative(candidate, stop) {
        Ok(current) => current,
        Err(error) if error.code == ErrorCode::Canceled => return Err(error),
        Err(_) => return Ok(BoundedRead::Changed),
    };
    let Ok(after) = file.metadata() else {
        return Ok(BoundedRead::Unreadable);
    };
    if fingerprint(before) != fingerprint(&after)
        || !current
            .metadata()
            .is_ok_and(|after| fingerprint(&after) == fingerprint(before))
    {
        return Ok(BoundedRead::Changed);
    }
    if bytes.len() > MAX_SIDECAR_BYTES {
        return Ok(BoundedRead::TooLarge);
    }
    let blake3 = blake3::hash(&bytes).to_hex().to_string();
    Ok(BoundedRead::Bytes { bytes, blake3 })
}

fn ends_with_ignore_ascii_case(haystack: &[u8], suffix: &[u8]) -> bool {
    haystack
        .len()
        .checked_sub(suffix.len())
        .is_some_and(|start| haystack[start..].eq_ignore_ascii_case(suffix))
}

fn sidecar(root: &Root, relative: &[u8], stop: &Stop) -> Result<Option<SidecarProbe>> {
    let path = relative_path(relative);
    let own_json = if relative.is_empty() {
        root.path.extension()
    } else {
        path.extension()
    }
    .and_then(|extension| extension.to_str())
    .is_some_and(|extension| extension.eq_ignore_ascii_case("json"));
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
                return Ok(Some(SidecarProbe {
                    sidecar: observation(
                        std::str::from_utf8(&candidate).ok().map(str::to_owned),
                        SidecarStatus::Unreadable,
                    ),
                    blake3: None,
                    candidate: Some(candidate),
                    identity: None,
                }));
            }
        };
        if found.is_some() {
            return Ok(Some(SidecarProbe {
                sidecar: observation(None, SidecarStatus::Ambiguous),
                blake3: None,
                candidate: None,
                identity: None,
            }));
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
            return Ok(Some(SidecarProbe {
                sidecar: result,
                blake3: None,
                candidate: Some(candidate),
                identity: None,
            }));
        }
    };
    let file_identity = identity(&before);
    result.version = Some(fingerprint(&before));
    let (bytes, blake3) = match read_bounded_file_bytes(root, &candidate, &file, &before, stop)? {
        BoundedRead::Bytes { bytes, blake3 } => (bytes, blake3),
        BoundedRead::TooLarge => {
            result.status = SidecarStatus::TooLarge;
            return Ok(Some(SidecarProbe {
                sidecar: result,
                blake3: None,
                candidate: Some(candidate),
                identity: Some(file_identity),
            }));
        }
        BoundedRead::Unreadable => {
            result.status = SidecarStatus::Unreadable;
            return Ok(Some(SidecarProbe {
                sidecar: result,
                blake3: None,
                candidate: Some(candidate),
                identity: Some(file_identity),
            }));
        }
        BoundedRead::Changed => {
            result.status = SidecarStatus::Changed;
            return Ok(Some(SidecarProbe {
                sidecar: result,
                blake3: None,
                candidate: Some(candidate),
                identity: Some(file_identity),
            }));
        }
    };
    let stripped = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    let value: Value = match serde_json::from_slice(stripped) {
        Ok(value) => value,
        Err(_) => {
            return Ok(Some(SidecarProbe {
                sidecar: result,
                blake3: Some(blake3),
                candidate: Some(candidate),
                identity: Some(file_identity),
            }));
        }
    };
    let Some(format) = detect_json_sidecar_format(&value) else {
        result.status = SidecarStatus::Unsupported;
        return Ok(Some(SidecarProbe {
            sidecar: result,
            blake3: Some(blake3),
            candidate: Some(candidate),
            identity: Some(file_identity),
        }));
    };
    result.format = Some(format.to_owned());
    match fields(&value, format) {
        Ok(fields) => {
            result.status = SidecarStatus::Parsed;
            result.fields = Some(fields);
        }
        Err(status) => result.status = status,
    }
    Ok(Some(SidecarProbe {
        sidecar: result,
        blake3: Some(blake3),
        candidate: Some(candidate),
        identity: Some(file_identity),
    }))
}

fn detect_json_sidecar_format(value: &Value) -> Option<&'static str> {
    if value.get("__type").and_then(Value::as_str) == Some("com.charliemonroe.Downie.4.metadata") {
        Some("downie4")
    } else if value.get("extractor").and_then(Value::as_str).is_some()
        || value.get("extractor_key").and_then(Value::as_str).is_some()
    {
        Some("yt_dlp")
    } else {
        None
    }
}

fn parse_recognized_json_fields(bytes: &[u8]) -> Option<Fields> {
    let stripped = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let value: Value = serde_json::from_slice(stripped).ok()?;
    let format = detect_json_sidecar_format(&value)?;
    fields(&value, format).ok()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_observation_bounding_preserves_provenance_and_never_truncates_urls() {
        let obs = LocalObservation {
            schema_version: LOCAL_OBSERVATION_SCHEMA_VERSION,
            sidecar_format: Some("info_json".into()),
            sidecar_blake3: Some("a".repeat(64)),
            media_revision: Some("b".repeat(64)),
            source_urls: (0..8)
                .map(|i| format!("https://example.test/watch/{i}/{}", "x".repeat(400)))
                .collect(),
            download_client: Some("Browser".into()),
            downloaded_ms: Some(1_700_000_000_000),
            title: Some("\"".repeat(900)),
            description: Some("\"".repeat(2000)),
            authors: (0..16)
                .map(|i| format!("author-{i}-{}", "y".repeat(200)))
                .collect(),
            width: Some(1920),
            height: Some(1080),
        };
        let encoded = encode_public_metadata(Some(CompanionRole::Metadata), Some(obs)).unwrap();
        assert!(encoded.len() <= MAX_PUBLIC_OBSERVATION_BYTES);
        let value: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(value["companion"], "metadata");
        let parsed: LocalObservation =
            serde_json::from_value(value["local_observation"].clone()).unwrap();
        assert_eq!(parsed.schema_version, 1);
        assert_eq!(parsed.sidecar_format.as_deref(), Some("info_json"));
        assert_eq!(
            parsed.sidecar_blake3.as_deref(),
            Some("a".repeat(64).as_str())
        );
        assert_eq!(
            parsed.media_revision.as_deref(),
            Some("b".repeat(64).as_str())
        );
        assert_eq!(parsed.download_client.as_deref(), Some("Browser"));
        assert_eq!(parsed.downloaded_ms, Some(1_700_000_000_000));
        assert_eq!(parsed.width, Some(1920));
        assert_eq!(parsed.height, Some(1080));
        // Every surviving URL must remain intact (never cut mid-URL).
        for (idx, url) in parsed.source_urls.iter().enumerate() {
            assert_eq!(
                url,
                &format!("https://example.test/watch/{idx}/{}", "x".repeat(400))
            );
        }
    }

    #[test]
    fn empty_local_observation_is_not_emitted() {
        let obs = LocalObservation {
            media_revision: Some("rev-only".into()),
            ..Default::default()
        };
        assert!(!obs.has_observations());
        assert!(encode_public_metadata(None, Some(obs)).unwrap().is_empty());
    }
}
