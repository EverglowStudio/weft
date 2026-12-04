use crate::{ARTIFACT, Error, PLUGIN_ID, Result, VideoHwAccelBackend};
use serde::{Deserialize, Serialize};
use weft_ingest::{JobKey, SubmitJob};
use weft_storage::items::ItemSpaceKey;

pub const RECIPE_VERSION: u32 = 1;
pub const MAX_SOURCE_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_OUTPUT_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_IMAGE_OUTPUT_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_INPUT_PIXELS: u64 = 67_108_864;
pub const MAX_IMAGE_EDGE: u32 = 2048;
pub const MAX_CANDIDATES: usize = 8;
pub const MAX_CACHE_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_WORK_BYTES: u64 = 1792 * 1024 * 1024;
pub const MAX_REQUEST_BYTES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CasSource {
    /// The actual BLAKE3 content hash, not a synthetic media corpus SHA-256 or a versioned page ID.
    pub hash: String,
    pub size: u64,
    pub version: String,
}

/// Complete stream facts from one verified CAS source and pinned video tools.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoSourceInfo {
    /// Content identity; version must equal the actual CAS hash.
    pub source: CasSource,
    pub tools: ToolIdentity,
    pub streams: Vec<VideoStreamInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoStreamInfo {
    /// The actual container stream index, never the position in this list.
    pub index: u32,
    pub kind: VideoStreamKind,
    pub codec: String,
    pub time_base: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoStreamKind {
    Video,
    Audio,
    Subtitle,
    Other,
}

/// Facts from the verified CAS bytes and the real frame-zero image header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageSourceInfo {
    /// Content identity; version is the actual CAS hash, not a caller label.
    pub source: CasSource,
    pub stored_width: u32,
    pub stored_height: u32,
    pub exif_orientation: u32,
    pub oriented_width: u32,
    pub oriented_height: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImagePixelSize {
    pub width: u32,
    pub height: u32,
}

/// Per-run observations, independent of transient generation telemetry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageFacts {
    pub original: ImageSourceInfo,
    /// Inspected from the actual published PNG, also on Completed reuse.
    pub output: ImagePixelSize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolFingerprint {
    pub version: String,
    pub executable_blake3: String,
    /// Includes the complete bounded version/configuration output.
    pub version_output_blake3: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "family", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolIdentity {
    Ffmpeg {
        ffmpeg: ToolFingerprint,
        ffprobe: ToolFingerprint,
    },
    Vips {
        vips: ToolFingerprint,
        vipsheader: ToolFingerprint,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolIdentities {
    pub video: Option<ToolIdentity>,
    pub image: Option<ToolIdentity>,
}

/// Half-open, EXIF-oriented full-resolution coordinates, before scaling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Region {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Container {
    Mp4,
    Matroska,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Preset {
    Veryfast,
    Medium,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AudioProxy {
    pub stream: u32,
    pub bitrate_kbps: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    /// Frame zero only; oriented once, RGBA8 sRGB PNG, fit without enlargement.
    Thumbnail { max_edge: u32 },
    /// Crop the oriented original, then fit this rectangle without enlargement.
    Tile { region: Region, max_edge: u32 },
    /// Explicit stream indices, in ascending order. All are copied unchanged.
    Remux {
        container: Container,
        streams: Vec<u32>,
    },
    /// Explicitly lossy SDR H.264/yuv420p MP4 and optional AAC audio.
    ///
    /// `hwaccel` defaults to explicit software (`VideoHwAccelBackend::None`) and
    /// is bound into the canonical request and content key so software and
    /// hardware-encoded proxies never alias in scratch or durable ingest caches.
    H264Proxy {
        video_stream: u32,
        audio: Option<AudioProxy>,
        max_edge: u32,
        crf: u8,
        preset: Preset,
        #[serde(default, skip_serializing_if = "VideoHwAccelBackend::is_none")]
        hwaccel: VideoHwAccelBackend,
    },
}

impl Operation {
    pub fn media_type(&self) -> &'static str {
        match self {
            Self::Thumbnail { .. } | Self::Tile { .. } => "image/png",
            Self::Remux {
                container: Container::Matroska,
                ..
            } => "video/x-matroska",
            _ => "video/mp4",
        }
    }

    pub fn extension(&self) -> &'static str {
        match self {
            Self::Thumbnail { .. } | Self::Tile { .. } => "png",
            Self::Remux {
                container: Container::Matroska,
                ..
            } => "mkv",
            _ => "mp4",
        }
    }

    pub fn output_limit(&self) -> u64 {
        if self.is_image() {
            MAX_IMAGE_OUTPUT_BYTES
        } else {
            MAX_OUTPUT_BYTES
        }
    }

    pub fn is_image(&self) -> bool {
        matches!(self, Self::Thumbnail { .. } | Self::Tile { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivationRequest {
    pub recipe_version: u32,
    pub source: CasSource,
    pub operation: Operation,
    pub tools: ToolIdentity,
}

impl DerivationRequest {
    pub fn validate(&self) -> Result<()> {
        hash(&self.source.hash)?;
        if self.recipe_version != RECIPE_VERSION
            || self.source.size == 0
            || self.source.size > MAX_SOURCE_BYTES
            || self.source.version.is_empty()
            || self.source.version.len() > 256
            || self.source.version.contains('\0')
        {
            return Err(Error::Invalid("source, size or recipe version"));
        }
        let fingerprints = match &self.tools {
            ToolIdentity::Ffmpeg { ffmpeg, ffprobe } if !self.operation.is_image() => {
                [ffmpeg, ffprobe]
            }
            ToolIdentity::Vips { vips, vipsheader } if self.operation.is_image() => {
                [vips, vipsheader]
            }
            _ => return Err(Error::Invalid("operation/tool family mismatch")),
        };
        for item in fingerprints {
            hash(&item.executable_blake3)?;
            hash(&item.version_output_blake3)?;
            if item.version.is_empty() || item.version.len() > 256 || item.version.contains('\0') {
                return Err(Error::Invalid("tool version"));
            }
        }
        match &self.operation {
            Operation::Thumbnail { max_edge } => image_edge(*max_edge)?,
            Operation::Tile { region, max_edge } => {
                image_edge(*max_edge)?;
                if region.width == 0
                    || region.height == 0
                    || region.x.checked_add(region.width).is_none()
                    || region.y.checked_add(region.height).is_none()
                {
                    return Err(Error::Invalid("empty or overflowing oriented region"));
                }
            }
            Operation::Remux { streams, .. } => {
                if streams.is_empty()
                    || streams.len() > 8
                    || streams.iter().any(|index| *index > 127)
                    || streams.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(Error::Invalid(
                        "select one to eight sorted distinct stream indices",
                    ));
                }
            }
            Operation::H264Proxy {
                video_stream,
                audio,
                max_edge,
                crf,
                ..
            } => {
                if *video_stream > 127
                    || !(64..=1920).contains(max_edge)
                    || !max_edge.is_multiple_of(2)
                    || !(18..=35).contains(crf)
                    || audio.as_ref().is_some_and(|value| {
                        value.stream > 127
                            || value.stream == *video_stream
                            || !(64..=320).contains(&value.bitrate_kbps)
                    })
                {
                    return Err(Error::Invalid(
                        "explicit proxy stream/SDR quality parameters",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Canonical JSON is the durable `weft-ingest` source, so no additional SQL schema is needed.
    pub fn canonical(&self) -> Result<String> {
        self.validate()?;
        let text = serde_json::to_string(self).map_err(|_| Error::Invalid("request encoding"))?;
        if text.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        Ok(text)
    }

    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        let value: Self = serde_json::from_str(text).map_err(|_| Error::Invalid("request JSON"))?;
        if value.canonical()? != text {
            return Err(Error::Invalid("request must use canonical encoding"));
        }
        Ok(value)
    }

    pub fn key(&self) -> Result<String> {
        let mut digest = blake3::Hasher::new_derive_key("weft.media.derivation.v1");
        digest.update(self.canonical()?.as_bytes());
        // The recipe implementation is as immutable as the external tools.
        digest.update(ARTIFACT.as_bytes());
        Ok(digest.finalize().to_hex().to_string())
    }

    pub fn submit(
        &self,
        node: String,
        space: ItemSpaceKey,
        parent: Option<String>,
    ) -> Result<SubmitJob> {
        let key = self.key()?;
        let scope = serde_json::to_vec(&(&node, &space, &parent, &key))
            .map_err(|_| Error::Invalid("publication scope"))?;
        let mut digest = blake3::Hasher::new_derive_key("weft.media.derivation.publication.v1");
        digest.update(&scope);
        // A recipe has one publication object in this node/space. The command
        // identity above still distinguishes its placements under each parent.
        let publication = serde_json::to_vec(&(PLUGIN_ID, &node, &space))
            .map_err(|_| Error::Invalid("publication scope"))?;
        let mut publication_scope =
            blake3::Hasher::new_derive_key("weft.media.derivation.scope.v1");
        publication_scope.update(&publication);
        let job = SubmitJob {
            key: JobKey {
                namespace: PLUGIN_ID.into(),
                command_id: digest.finalize().to_hex().to_string(),
            },
            publication_scope: publication_scope.finalize().to_hex().to_string(),
            target_node: node,
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            space,
            parent_item_id: parent,
            source: self.canonical()?,
            // The output has not been generated yet; Resolve pins its real version/size.
            incremental: None,
            expected_root: None,
            name: format!("{key}.{}", self.operation.extension()),
            max_file_bytes: self.operation.output_limit(),
        };
        job.validate()?;
        Ok(job)
    }
}

/// Transient provider metadata; `weft-ingest` persists parameters in request.source, not this report.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivationReport {
    pub request: DerivationRequest,
    pub key: String,
    pub output_hash: String,
    pub output_size: u64,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub first_generation_ms: u64,
    pub source_copy_ms: u64,
    pub validation_ms: u64,
}

pub(crate) fn hash(value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::Invalid(
            "BLAKE3 must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

fn image_edge(edge: u32) -> Result<()> {
    if edge == 0 || edge > MAX_IMAGE_EDGE {
        Err(Error::Invalid("PNG edge outside pixel budget"))
    } else {
        Ok(())
    }
}
