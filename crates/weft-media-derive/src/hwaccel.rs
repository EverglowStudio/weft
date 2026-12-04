use crate::{Error, Result, ToolPaths, process, work::Stop};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::OpenOptions,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    time::Duration,
};

/// Default Linux DRI render node used by VA-API and Intel QSV (oneVPL).
pub const DEFAULT_DRI_RENDER_DEVICE: &str = "/dev/dri/renderD128";

fn default_dri_render_device() -> PathBuf {
    PathBuf::from(DEFAULT_DRI_RENDER_DEVICE)
}

/// Video codec family for lossy transcode / playback proxy recipes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoCodec {
    H264,
    Hevc,
}

impl VideoCodec {
    pub fn codec_name(self) -> &'static str {
        match self {
            Self::H264 => "h264",
            Self::Hevc => "hevc",
        }
    }
}

/// Canonical, host-path-free identifier for the video hardware acceleration backend
/// bound into lossy `DerivationRequest` recipes and content keys.
///
/// Lossless `Operation::Remux` never includes this field so remux identity stays
/// independent of host hardware acceleration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoHwAccelBackend {
    /// Explicit software decode/encode (`libx264` / `libx265`).
    #[default]
    None,
    /// macOS Apple VideoToolbox (`videotoolbox`).
    #[serde(rename = "videotoolbox")]
    VideoToolbox,
    /// Linux VA-API (`vaapi`).
    Vaapi,
    /// Linux Intel QSV / oneVPL (`qsv`).
    Qsv,
}

impl VideoHwAccelBackend {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::VideoToolbox => "videotoolbox",
            Self::Vaapi => "vaapi",
            Self::Qsv => "qsv",
        }
    }
}

/// Explicit host hardware media engine selection for lossy video transcode,
/// playback proxy, and video frame derivation.
///
/// Defaults to explicit software (`VideoHwAccel::None`). Lossless remux
/// (`Operation::Remux`) and final software decode verification never use
/// hardware acceleration.
///
/// Selecting any non-`None` backend is fail-closed: missing DRI render devices,
/// insufficient permissions, unsupported host platforms, unsupported input
/// codecs/pixel formats, or missing FFmpeg hwaccels/encoders return a structured
/// `Error::HardwareAccel` instead of silently falling back to software.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "backend",
    rename_all = "snake_case",
    try_from = "RawVideoHwAccel"
)]
pub enum VideoHwAccel {
    /// Explicit software decode/encode (`libx264` / `libx265`).
    #[default]
    None,
    /// macOS Apple VideoToolbox (`-hwaccel videotoolbox`, `h264_videotoolbox` / `hevc_videotoolbox`).
    #[serde(rename = "videotoolbox")]
    VideoToolbox,
    /// Linux VA-API over an explicit DRI render node (e.g. `/dev/dri/renderD128`).
    Vaapi {
        #[serde(default = "default_dri_render_device")]
        device: PathBuf,
    },
    /// Linux Intel QSV (oneVPL) over an explicit DRI render node (e.g. `/dev/dri/renderD128`).
    Qsv {
        #[serde(default = "default_dri_render_device")]
        device: PathBuf,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawVideoHwAccel {
    backend: String,
    device: Option<PathBuf>,
}

impl TryFrom<RawVideoHwAccel> for VideoHwAccel {
    type Error = &'static str;

    fn try_from(raw: RawVideoHwAccel) -> std::result::Result<Self, Self::Error> {
        match raw.backend.as_str() {
            "none" => {
                if raw.device.is_some() {
                    return Err("device is not valid for software backend");
                }
                Ok(Self::None)
            }
            "videotoolbox" => {
                if raw.device.is_some() {
                    return Err("device is not valid for videotoolbox backend");
                }
                Ok(Self::VideoToolbox)
            }
            "vaapi" => Ok(Self::Vaapi {
                device: raw.device.unwrap_or_else(default_dri_render_device),
            }),
            "qsv" => Ok(Self::Qsv {
                device: raw.device.unwrap_or_else(default_dri_render_device),
            }),
            _ => Err("unsupported video hardware acceleration backend"),
        }
    }
}

impl VideoHwAccel {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    pub fn backend(&self) -> VideoHwAccelBackend {
        match self {
            Self::None => VideoHwAccelBackend::None,
            Self::VideoToolbox => VideoHwAccelBackend::VideoToolbox,
            Self::Vaapi { .. } => VideoHwAccelBackend::Vaapi,
            Self::Qsv { .. } => VideoHwAccelBackend::Qsv,
        }
    }

    pub fn backend_name(&self) -> &'static str {
        self.backend().as_str()
    }

    pub fn ffmpeg_hwaccel_name(&self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::VideoToolbox => Some("videotoolbox"),
            Self::Vaapi { .. } => Some("vaapi"),
            Self::Qsv { .. } => Some("qsv"),
        }
    }

    /// Hardware pixel format enforced via `-hwaccel_output_format` so FFmpeg cannot
    /// silently fall back to CPU software decode for unsupported input codecs.
    pub fn hwaccel_output_format(&self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::VideoToolbox => Some("videotoolbox_vld"),
            Self::Vaapi { .. } => Some("vaapi"),
            Self::Qsv { .. } => Some("qsv"),
        }
    }

    pub fn device(&self) -> Option<&Path> {
        match self {
            Self::None | Self::VideoToolbox => None,
            Self::Vaapi { device } | Self::Qsv { device } => Some(device.as_path()),
        }
    }

    pub fn encoder_for(&self, codec: VideoCodec) -> &'static str {
        match (self, codec) {
            (Self::None, VideoCodec::H264) => "libx264",
            (Self::None, VideoCodec::Hevc) => "libx265",
            (Self::VideoToolbox, VideoCodec::H264) => "h264_videotoolbox",
            (Self::VideoToolbox, VideoCodec::Hevc) => "hevc_videotoolbox",
            (Self::Vaapi { .. }, VideoCodec::H264) => "h264_vaapi",
            (Self::Vaapi { .. }, VideoCodec::Hevc) => "hevc_vaapi",
            (Self::Qsv { .. }, VideoCodec::H264) => "h264_qsv",
            (Self::Qsv { .. }, VideoCodec::Hevc) => "hevc_qsv",
        }
    }

    /// Pure configuration syntax validation (absolute non-empty UTF-8 device path).
    pub fn validate_config(&self) -> Result<()> {
        if let Some(device) = self.device() {
            validate_device_path(self.backend_name(), device)?;
        }
        Ok(())
    }

    /// FFmpeg input-side hardware initialization flags placed immediately before `-i`.
    ///
    /// Includes `-hwaccel_output_format` for every hardware backend so downstream
    /// `hwdownload` rejects silent CPU decode fallback at runtime.
    pub fn pre_input_args(&self) -> Result<Vec<String>> {
        self.validate_config()?;
        Ok(match self {
            Self::None => Vec::new(),
            Self::VideoToolbox => vec![
                "-hwaccel".into(),
                "videotoolbox".into(),
                "-hwaccel_output_format".into(),
                "videotoolbox_vld".into(),
            ],
            Self::Vaapi { device } => vec![
                "-hwaccel".into(),
                "vaapi".into(),
                "-hwaccel_output_format".into(),
                "vaapi".into(),
                "-vaapi_device".into(),
                device_str(self.backend_name(), device)?.to_owned(),
            ],
            Self::Qsv { device } => vec![
                "-hwaccel".into(),
                "qsv".into(),
                "-hwaccel_output_format".into(),
                "qsv".into(),
                "-qsv_device".into(),
                device_str(self.backend_name(), device)?.to_owned(),
            ],
        })
    }
}

/// Blocking validation of the configured `ToolPaths::video_hwaccel` against the
/// host OS, DRI render device node (when applicable), and the configured FFmpeg
/// binary's compiled hwaccel and hardware encoder tables.
///
/// Returns `Ok(())` immediately when `paths.video_hwaccel` is `VideoHwAccel::None`.
pub fn validate_video_hwaccel(paths: &ToolPaths, codec: VideoCodec) -> Result<()> {
    validate_runtime(paths, codec, &Stop::standalone(Duration::from_secs(60)))
}

/// Verify that a probed input stream's codec and pixel format are supported for
/// hardware decoding on `hwaccel`, returning the corresponding `hwdownload`
/// pixel format (`"nv12"` or `"p010le"`).
///
/// Returns `Err(Error::HardwareAccel)` for unsupported codecs (e.g. FFV1, Theora,
/// VP8 on VideoToolbox/QSV) or unsupported pixel formats (e.g. 4:2:2/4:4:4/10-bit H.264)
/// so hardware decode fails closed instead of silently decoding on CPU.
pub(crate) fn validate_hw_decode_stream(
    hwaccel: &VideoHwAccel,
    codec_name: &str,
    pix_fmt: Option<&str>,
) -> Result<&'static str> {
    let backend = hwaccel.backend_name();
    let is_8bit_420 = matches!(pix_fmt, Some("yuv420p" | "yuvj420p" | "nv12"));
    let is_10bit_420 = matches!(pix_fmt, Some("yuv420p10le" | "p010le"));
    match hwaccel {
        VideoHwAccel::None => Ok("nv12"),
        VideoHwAccel::VideoToolbox => match codec_name {
            "h264" if is_8bit_420 => Ok("nv12"),
            "hevc" | "av1" | "prores" if is_8bit_420 => Ok("nv12"),
            "hevc" | "av1" | "prores" if is_10bit_420 => Ok("p010le"),
            _ => Err(Error::HardwareAccel {
                backend,
                reason: "input video codec or pixel format unsupported by hardware decoder",
                code: None,
            }),
        },
        VideoHwAccel::Vaapi { .. } => match codec_name {
            "h264" | "hevc" | "vp9" | "av1" | "vp8" | "mpeg2video" | "vc1" if is_8bit_420 => {
                Ok("nv12")
            }
            "hevc" | "vp9" | "av1" if is_10bit_420 => Ok("p010le"),
            _ => Err(Error::HardwareAccel {
                backend,
                reason: "input video codec or pixel format unsupported by hardware decoder",
                code: None,
            }),
        },
        VideoHwAccel::Qsv { .. } => match codec_name {
            "h264" | "hevc" | "vp9" | "av1" | "mpeg2video" | "vc1" if is_8bit_420 => Ok("nv12"),
            "hevc" | "vp9" | "av1" if is_10bit_420 => Ok("p010le"),
            _ => Err(Error::HardwareAccel {
                backend,
                reason: "input video codec or pixel format unsupported by hardware decoder",
                code: None,
            }),
        },
    }
}

pub(crate) fn validate_runtime(paths: &ToolPaths, codec: VideoCodec, stop: &Stop) -> Result<()> {
    if paths.video_hwaccel.is_none() {
        return Ok(());
    }
    stop.check()?;
    paths.path("ffmpeg")?;
    paths.path("ffprobe")?;
    validate_host_and_device(&paths.video_hwaccel)?;
    validate_ffmpeg_capabilities(paths, codec, stop)
}

pub(crate) fn validate_host_and_device(hwaccel: &VideoHwAccel) -> Result<()> {
    if hwaccel.is_none() {
        return Ok(());
    }
    hwaccel.validate_config()?;
    if let Some(device) = hwaccel.device() {
        validate_device_node(hwaccel.backend_name(), device)?;
    }
    validate_host_platform(hwaccel)
}

fn validate_device_path(backend: &'static str, device: &Path) -> Result<()> {
    let text = device_str(backend, device)?;
    if text.is_empty() || !device.is_absolute() || text.contains('\0') {
        return Err(Error::HardwareAccel {
            backend,
            reason: "device path must be absolute",
            code: None,
        });
    }
    Ok(())
}

fn device_str<'a>(backend: &'static str, device: &'a Path) -> Result<&'a str> {
    device.to_str().ok_or(Error::HardwareAccel {
        backend,
        reason: "device path must be valid UTF-8",
        code: None,
    })
}

pub(crate) fn validate_device_node(backend: &'static str, device: &Path) -> Result<()> {
    validate_device_path(backend, device)?;
    let meta = std::fs::metadata(device).map_err(|error| Error::HardwareAccel {
        backend,
        reason: match error.kind() {
            std::io::ErrorKind::NotFound => "hardware device node not found",
            std::io::ErrorKind::PermissionDenied => "hardware device node permission denied",
            _ => "hardware device node inaccessible",
        },
        code: None,
    })?;
    if !meta.file_type().is_char_device() {
        return Err(Error::HardwareAccel {
            backend,
            reason: "hardware device path is not a character device",
            code: None,
        });
    }
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(device)
        .map_err(|error| Error::HardwareAccel {
            backend,
            reason: match error.kind() {
                std::io::ErrorKind::PermissionDenied => "hardware device node permission denied",
                std::io::ErrorKind::NotFound => "hardware device node not found",
                _ => "hardware device node cannot be opened read-write",
            },
            code: None,
        })?;
    Ok(())
}

pub(crate) fn validate_host_platform(hwaccel: &VideoHwAccel) -> Result<()> {
    match hwaccel {
        VideoHwAccel::None => Ok(()),
        VideoHwAccel::VideoToolbox => {
            if cfg!(target_os = "macos") {
                Ok(())
            } else {
                Err(Error::HardwareAccel {
                    backend: "videotoolbox",
                    reason: "videotoolbox requires macOS",
                    code: None,
                })
            }
        }
        VideoHwAccel::Vaapi { .. } => {
            if cfg!(target_os = "linux") {
                Ok(())
            } else {
                Err(Error::HardwareAccel {
                    backend: "vaapi",
                    reason: "vaapi requires Linux",
                    code: None,
                })
            }
        }
        VideoHwAccel::Qsv { .. } => {
            if cfg!(target_os = "linux") {
                Ok(())
            } else {
                Err(Error::HardwareAccel {
                    backend: "qsv",
                    reason: "qsv requires Linux",
                    code: None,
                })
            }
        }
    }
}

fn validate_ffmpeg_capabilities(paths: &ToolPaths, codec: VideoCodec, stop: &Stop) -> Result<()> {
    let hwaccel = &paths.video_hwaccel;
    let backend = hwaccel.backend_name();
    let expected_hwaccel = hwaccel.ffmpeg_hwaccel_name().ok_or(Error::HardwareAccel {
        backend,
        reason: "hardware backend not configured",
        code: None,
    })?;
    let expected_encoder = hwaccel.encoder_for(codec);
    let probe_args = |flag: &str| vec!["-hide_banner".to_owned(), flag.to_owned()];
    let (hwaccels_raw, encoders_raw) = stop.parallel(
        |stop| {
            map_probe_error(
                backend,
                process::run(
                    paths,
                    "ffmpeg",
                    &probe_args("-hwaccels"),
                    None,
                    stop,
                    process::CAPTURE_BYTES,
                ),
            )
        },
        |stop| {
            map_probe_error(
                backend,
                process::run(
                    paths,
                    "ffmpeg",
                    &probe_args("-encoders"),
                    None,
                    stop,
                    process::CAPTURE_BYTES,
                ),
            )
        },
    )?;
    let hwaccels = parse_ffmpeg_hwaccels(&hwaccels_raw).map_err(|_| Error::HardwareAccel {
        backend,
        reason: "unrecognized ffmpeg hwaccels output",
        code: None,
    })?;
    if !hwaccels.contains(expected_hwaccel) {
        return Err(Error::HardwareAccel {
            backend,
            reason: "ffmpeg does not support configured hwaccel",
            code: None,
        });
    }
    let encoders =
        parse_ffmpeg_video_encoders(&encoders_raw).map_err(|_| Error::HardwareAccel {
            backend,
            reason: "unrecognized ffmpeg encoders output",
            code: None,
        })?;
    if !encoders.contains(expected_encoder) {
        return Err(Error::HardwareAccel {
            backend,
            reason: "ffmpeg does not provide configured hardware encoder",
            code: None,
        });
    }
    Ok(())
}

fn map_probe_error(backend: &'static str, result: Result<Vec<u8>>) -> Result<Vec<u8>> {
    match result {
        Ok(bytes) => Ok(bytes),
        Err(Error::Tool {
            tool: "ffmpeg",
            code,
        }) => Err(Error::HardwareAccel {
            backend,
            reason: "ffmpeg hardware capability probe failed",
            code,
        }),
        Err(other) => Err(other),
    }
}

pub(crate) fn parse_ffmpeg_hwaccels(output: &[u8]) -> Result<BTreeSet<String>> {
    let text =
        std::str::from_utf8(output).map_err(|_| Error::Media("ffmpeg hwaccels not UTF-8"))?;
    let mut seen_header = false;
    let mut methods = BTreeSet::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if !seen_header {
            if trimmed == "Hardware acceleration methods:" {
                seen_header = true;
            }
            continue;
        }
        if trimmed.is_empty() {
            continue;
        }
        if !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        {
            return Err(Error::Media("unexpected ffmpeg hwaccels token"));
        }
        methods.insert(trimmed.to_owned());
    }
    if !seen_header {
        return Err(Error::Media("missing ffmpeg hwaccels header"));
    }
    Ok(methods)
}

pub(crate) fn parse_ffmpeg_video_encoders(output: &[u8]) -> Result<BTreeSet<String>> {
    let text =
        std::str::from_utf8(output).map_err(|_| Error::Media("ffmpeg encoders not UTF-8"))?;
    let mut seen_separator = false;
    let mut encoders = BTreeSet::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if !seen_separator {
            if trimmed == "------" {
                seen_separator = true;
            }
            continue;
        }
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(flags) = parts.next() else {
            continue;
        };
        let Some(name) = parts.next() else {
            continue;
        };
        if flags.len() == 6 && flags.starts_with('V') {
            encoders.insert(name.to_owned());
        }
    }
    if !seen_separator {
        return Err(Error::Media("missing ffmpeg encoders table separator"));
    }
    Ok(encoders)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerConfig;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn json_config_defaults_to_software_and_round_trips_all_backends() {
        let legacy: ToolPaths = serde_json::from_str(
            r#"{"ffmpeg":"/usr/bin/ffmpeg","ffprobe":"/usr/bin/ffprobe","vips":null,"vipsheader":null}"#,
        )
        .unwrap();
        assert_eq!(legacy.video_hwaccel, VideoHwAccel::None);
        let reserialized = serde_json::to_string(&legacy).unwrap();
        assert!(
            !reserialized.contains("video_hwaccel"),
            "default software backend should be omitted from canonical ToolPaths JSON: {reserialized}"
        );

        let explicit_none: ToolPaths = serde_json::from_str(
            r#"{"ffmpeg":"/usr/bin/ffmpeg","ffprobe":"/usr/bin/ffprobe","vips":null,"vipsheader":null,"video_hwaccel":{"backend":"none"}}"#,
        )
        .unwrap();
        assert_eq!(explicit_none.video_hwaccel, VideoHwAccel::None);

        let vt: ToolPaths = serde_json::from_str(
            r#"{"ffmpeg":"/opt/homebrew/bin/ffmpeg","ffprobe":"/opt/homebrew/bin/ffprobe","vips":null,"vipsheader":null,"video_hwaccel":{"backend":"videotoolbox"}}"#,
        )
        .unwrap();
        assert_eq!(vt.video_hwaccel, VideoHwAccel::VideoToolbox);
        assert_eq!(
            serde_json::from_str::<ToolPaths>(&serde_json::to_string(&vt).unwrap()).unwrap(),
            vt
        );

        let vaapi_default: VideoHwAccel = serde_json::from_str(r#"{"backend":"vaapi"}"#).unwrap();
        assert_eq!(
            vaapi_default,
            VideoHwAccel::Vaapi {
                device: PathBuf::from(DEFAULT_DRI_RENDER_DEVICE)
            }
        );
        let vaapi_custom: VideoHwAccel =
            serde_json::from_str(r#"{"backend":"vaapi","device":"/dev/dri/renderD129"}"#).unwrap();
        assert_eq!(
            vaapi_custom,
            VideoHwAccel::Vaapi {
                device: PathBuf::from("/dev/dri/renderD129")
            }
        );

        let qsv_default: VideoHwAccel = serde_json::from_str(r#"{"backend":"qsv"}"#).unwrap();
        assert_eq!(
            qsv_default,
            VideoHwAccel::Qsv {
                device: PathBuf::from(DEFAULT_DRI_RENDER_DEVICE)
            }
        );
        let qsv_custom: WorkerConfig = serde_json::from_str(
            r#"{"cas_root":"/var/lib/weft/cas","scratch_root":"/tmp/scratch","tools":{"ffmpeg":"/usr/bin/ffmpeg","ffprobe":"/usr/bin/ffprobe","vips":null,"vipsheader":null,"video_hwaccel":{"backend":"qsv","device":"/dev/dri/renderD128"}}}"#,
        )
        .unwrap();
        assert_eq!(
            qsv_custom.tools.video_hwaccel,
            VideoHwAccel::Qsv {
                device: PathBuf::from("/dev/dri/renderD128")
            }
        );

        for bad in [
            r#"{"backend":"videotoolbox","device":"/dev/dri/renderD128"}"#,
            r#"{"backend":"vaapi","auto_fallback":true}"#,
            r#"{"backend":"cuda"}"#,
            r#"{"backend":"none","extra":1}"#,
        ] {
            assert!(
                serde_json::from_str::<VideoHwAccel>(bad).is_err(),
                "must reject invalid JSON: {bad}"
            );
        }
    }

    #[test]
    fn hw_decode_stream_validation_fails_closed_for_unsupported_codecs_and_formats() {
        let vaapi = VideoHwAccel::Vaapi {
            device: PathBuf::from(DEFAULT_DRI_RENDER_DEVICE),
        };
        let qsv = VideoHwAccel::Qsv {
            device: PathBuf::from(DEFAULT_DRI_RENDER_DEVICE),
        };

        for hw in [&VideoHwAccel::VideoToolbox, &vaapi, &qsv] {
            assert_eq!(
                validate_hw_decode_stream(hw, "h264", Some("yuv420p")).unwrap(),
                "nv12"
            );
            assert_eq!(
                validate_hw_decode_stream(hw, "hevc", Some("yuv420p10le")).unwrap(),
                "p010le"
            );
            for (codec, pix_fmt) in [
                ("ffv1", Some("yuv420p")),
                ("theora", Some("yuv420p")),
                ("rawvideo", Some("yuv420p")),
                ("h264", Some("yuv420p10le")),
                ("h264", Some("yuv444p")),
                ("h264", None),
            ] {
                assert!(
                    matches!(
                        validate_hw_decode_stream(hw, codec, pix_fmt),
                        Err(Error::HardwareAccel {
                            reason: "input video codec or pixel format unsupported by hardware decoder",
                            code: None,
                            ..
                        })
                    ),
                    "{hw:?} must reject {codec}/{pix_fmt:?}"
                );
            }
        }
        assert!(
            validate_hw_decode_stream(&VideoHwAccel::VideoToolbox, "vp8", Some("yuv420p")).is_err()
        );
        assert!(validate_hw_decode_stream(&qsv, "vp8", Some("yuv420p")).is_err());
        assert_eq!(
            validate_hw_decode_stream(&vaapi, "vp8", Some("yuv420p")).unwrap(),
            "nv12"
        );
    }

    #[test]
    fn device_path_and_node_validation_fail_closed() {
        for invalid in ["", "renderD128", "dev/dri/renderD128"] {
            let vaapi = VideoHwAccel::Vaapi {
                device: PathBuf::from(invalid),
            };
            assert!(matches!(
                vaapi.validate_config(),
                Err(Error::HardwareAccel {
                    backend: "vaapi",
                    reason: "device path must be absolute",
                    code: None
                })
            ));
            let qsv = VideoHwAccel::Qsv {
                device: PathBuf::from(invalid),
            };
            assert!(matches!(
                qsv.validate_config(),
                Err(Error::HardwareAccel {
                    backend: "qsv",
                    reason: "device path must be absolute",
                    code: None
                })
            ));
        }

        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("renderD128");
        assert!(matches!(
            validate_device_node("vaapi", &missing),
            Err(Error::HardwareAccel {
                backend: "vaapi",
                reason: "hardware device node not found",
                code: None
            })
        ));
        assert!(matches!(
            validate_device_node("qsv", Path::new("/dev/dri/nonexistent-renderD999")),
            Err(Error::HardwareAccel {
                backend: "qsv",
                reason: "hardware device node not found",
                code: None
            })
        ));

        let regular = dir.path().join("not-a-char-device");
        std::fs::write(&regular, b"regular").unwrap();
        assert!(matches!(
            validate_device_node("vaapi", &regular),
            Err(Error::HardwareAccel {
                backend: "vaapi",
                reason: "hardware device path is not a character device",
                code: None
            })
        ));
        assert!(matches!(
            validate_device_node("qsv", dir.path()),
            Err(Error::HardwareAccel {
                backend: "qsv",
                reason: "hardware device path is not a character device",
                code: None
            })
        ));

        let vaapi_null = VideoHwAccel::Vaapi {
            device: PathBuf::from("/dev/null"),
        };
        let qsv_null = VideoHwAccel::Qsv {
            device: PathBuf::from("/dev/null"),
        };
        #[cfg(target_os = "macos")]
        {
            assert!(matches!(
                validate_host_and_device(&vaapi_null),
                Err(Error::HardwareAccel {
                    backend: "vaapi",
                    reason: "vaapi requires Linux",
                    code: None
                })
            ));
            assert!(matches!(
                validate_host_and_device(&qsv_null),
                Err(Error::HardwareAccel {
                    backend: "qsv",
                    reason: "qsv requires Linux",
                    code: None
                })
            ));
            assert!(validate_host_and_device(&VideoHwAccel::VideoToolbox).is_ok());
        }
        #[cfg(target_os = "linux")]
        {
            assert!(validate_host_and_device(&vaapi_null).is_ok());
            assert!(validate_host_and_device(&qsv_null).is_ok());
            assert!(matches!(
                validate_host_and_device(&VideoHwAccel::VideoToolbox),
                Err(Error::HardwareAccel {
                    backend: "videotoolbox",
                    reason: "videotoolbox requires macOS",
                    code: None
                })
            ));
        }
    }

    #[test]
    fn parser_extracts_exact_hwaccels_and_video_encoders() {
        let hwaccels = parse_ffmpeg_hwaccels(
            b"Hardware acceleration methods:\nvideotoolbox\nvaapi\nqsv\nopencl\n",
        )
        .unwrap();
        assert!(hwaccels.contains("videotoolbox"));
        assert!(hwaccels.contains("vaapi"));
        assert!(hwaccels.contains("qsv"));
        assert!(!hwaccels.contains("vaapi2"));
        assert!(parse_ffmpeg_hwaccels(b"no header here\nvideotoolbox\n").is_err());

        let encoders = parse_ffmpeg_video_encoders(
            b"Encoders:\n V..... = Video\n ------\n V....D h264_videotoolbox    VideoToolbox H.264\n V....D hevc_videotoolbox    VideoToolbox HEVC\n V....D h264_vaapi           H.264/AVC (VAAPI)\n V....D hevc_vaapi           H.265/HEVC (VAAPI)\n V....D h264_qsv             H.264 / AVC / MPEG-4 AVC (Intel Quick Sync Video)\n V....D hevc_qsv             HEVC (Intel Quick Sync Video)\n A....D aac                  AAC\n",
        )
        .unwrap();
        for name in [
            "h264_videotoolbox",
            "hevc_videotoolbox",
            "h264_vaapi",
            "hevc_vaapi",
            "h264_qsv",
            "hevc_qsv",
        ] {
            assert!(encoders.contains(name), "missing encoder {name}");
        }
        assert!(!encoders.contains("aac"), "audio encoders must be ignored");
        assert!(!encoders.contains("h264_vaapi_extra"));
        assert!(parse_ffmpeg_video_encoders(b"Encoders without separator\n").is_err());
    }

    fn write_script(path: &Path, body: &str) {
        std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn validate_video_hwaccel_fails_closed_while_inspect_tools_stays_decoupled_for_remux() {
        let dir = tempfile::tempdir().unwrap();
        let ffprobe = dir.path().join("ffprobe");
        write_script(&ffprobe, "echo 'ffprobe version 8.0'");

        // Image-only ToolPaths with video_hwaccel fails closed.
        let vips = dir.path().join("vips");
        let vipsheader = dir.path().join("vipsheader");
        write_script(&vips, "echo 'vips-8.18'");
        write_script(&vipsheader, "echo 'vips-8.18'");
        let image_only_with_hw = ToolPaths {
            vips: Some(vips),
            vipsheader: Some(vipsheader),
            video_hwaccel: VideoHwAccel::VideoToolbox,
            ..Default::default()
        };
        assert!(matches!(
            crate::inspect_tools(&image_only_with_hw),
            Err(Error::Invalid(
                "video hardware acceleration requires ffmpeg and ffprobe"
            ))
        ));

        #[cfg(target_os = "macos")]
        let active_backend = VideoHwAccel::VideoToolbox;
        #[cfg(target_os = "linux")]
        let active_backend = VideoHwAccel::Vaapi {
            device: PathBuf::from("/dev/null"),
        };

        // 1. FFmpeg missing hwaccel method in `-hwaccels`:
        //    inspect_tools still fingerprints binaries (so lossless remux works),
        //    while validate_video_hwaccel fails closed.
        let missing_hwaccel = dir.path().join("ffmpeg-no-hwaccel");
        write_script(
            &missing_hwaccel,
            r#"case "$*" in
              *-version*) echo 'ffmpeg version 8.0' ;;
              *-hwaccels*) printf 'Hardware acceleration methods:\nopencl\n' ;;
              *-encoders*) printf 'Encoders:\n ------\n V....D libx264 H.264\n' ;;
              *) exit 2 ;;
            esac"#,
        );
        let paths = ToolPaths {
            ffmpeg: Some(missing_hwaccel),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: active_backend.clone(),
            ..Default::default()
        };
        assert!(crate::inspect_tools(&paths).is_ok());
        assert!(matches!(
            validate_video_hwaccel(&paths, VideoCodec::H264),
            Err(Error::HardwareAccel {
                reason: "ffmpeg does not support configured hwaccel",
                code: None,
                ..
            })
        ));

        // 2. FFmpeg has hwaccel method, but lacks the required hardware encoder
        let missing_encoder = dir.path().join("ffmpeg-no-encoder");
        let hw_name = active_backend.ffmpeg_hwaccel_name().unwrap();
        write_script(
            &missing_encoder,
            &format!(
                r#"case "$*" in
                  *-version*) echo 'ffmpeg version 8.0' ;;
                  *-hwaccels*) printf 'Hardware acceleration methods:\n{hw_name}\n' ;;
                  *-encoders*) printf 'Encoders:\n ------\n V....D libx264 H.264\n' ;;
                  *) exit 2 ;;
                esac"#
            ),
        );
        let paths = ToolPaths {
            ffmpeg: Some(missing_encoder),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: active_backend.clone(),
            ..Default::default()
        };
        assert!(crate::inspect_tools(&paths).is_ok());
        assert!(matches!(
            validate_video_hwaccel(&paths, VideoCodec::H264),
            Err(Error::HardwareAccel {
                reason: "ffmpeg does not provide configured hardware encoder",
                code: None,
                ..
            })
        ));

        // 3. FFmpeg probe command exits non-zero
        let broken_probe = dir.path().join("ffmpeg-broken-probe");
        write_script(
            &broken_probe,
            r#"case "$*" in
              *-version*) echo 'ffmpeg version 8.0' ;;
              *) exit 13 ;;
            esac"#,
        );
        let paths = ToolPaths {
            ffmpeg: Some(broken_probe),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: active_backend.clone(),
            ..Default::default()
        };
        assert!(matches!(
            validate_video_hwaccel(&paths, VideoCodec::H264),
            Err(Error::HardwareAccel {
                reason: "ffmpeg hardware capability probe failed",
                code: Some(13),
                ..
            })
        ));

        // 4. FFmpeg supports both H264 and HEVC hardware encoders -> passes
        let complete = dir.path().join("ffmpeg-complete");
        let h264_enc = active_backend.encoder_for(VideoCodec::H264);
        let hevc_enc = active_backend.encoder_for(VideoCodec::Hevc);
        write_script(
            &complete,
            &format!(
                r#"case "$*" in
                  *-version*) echo 'ffmpeg version 8.0' ;;
                  *-hwaccels*) printf 'Hardware acceleration methods:\n{hw_name}\n' ;;
                  *-encoders*) printf 'Encoders:\n ------\n V....D {h264_enc} H.264\n V....D {hevc_enc} HEVC\n' ;;
                  *) exit 2 ;;
                esac"#
            ),
        );
        let paths = ToolPaths {
            ffmpeg: Some(complete),
            ffprobe: Some(ffprobe),
            video_hwaccel: active_backend,
            ..Default::default()
        };
        assert!(crate::inspect_tools(&paths).is_ok());
        assert!(validate_video_hwaccel(&paths, VideoCodec::H264).is_ok());
        assert!(validate_video_hwaccel(&paths, VideoCodec::Hevc).is_ok());
    }
}
