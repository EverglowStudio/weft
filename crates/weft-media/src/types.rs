/// A source is immutable for one session. A versioned host source must use a
/// reliable snapshot/version token, not a display name or an unchecked timestamp.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceIdentity {
    Cas { hash: String },
    Versioned { source_id: String, version: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Representation {
    Original,
    Remux { original: SourceIdentity },
    Proxy { original: SourceIdentity },
    Preview { original: SourceIdentity },
}

/// A stable channel is owned by the byte adapter. No expiring URL or credential
/// belongs in a state stream. Renewing it must not change source identity or size.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadChannel {
    Pinned,
    Renewable { channel_id: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceDescriptor {
    pub identity: SourceIdentity,
    pub size: u64,
    pub representation: Representation,
    pub channel: ReadChannel,
}

impl SourceDescriptor {
    pub(crate) fn validate(&self) -> MediaResult<()> {
        self.identity.validate()?;
        if self.size > i64::MAX as u64 {
            return Err(MediaError::InvalidInput);
        }
        match &self.representation {
            Representation::Original => {}
            Representation::Proxy { original } => {
                original.validate()?;
                if original == &self.identity {
                    return Err(MediaError::InvalidInput);
                }
            }
            // Idempotent remux and preview operations can preserve the original bytes.
            // Their explicit presentation role and validated lineage still remain distinct.
            Representation::Remux { original } | Representation::Preview { original } => {
                original.validate()?;
            }
        }
        if let ReadChannel::Renewable { channel_id } = &self.channel {
            validate_label(channel_id)?;
        }
        Ok(())
    }
}

impl SourceIdentity {
    fn validate(&self) -> MediaResult<()> {
        match self {
            Self::Cas { hash } => {
                if hash.len() != 64
                    || !hash
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(MediaError::InvalidInput);
                }
            }
            Self::Versioned { source_id, version } => {
                validate_label(source_id)?;
                validate_label(version)?;
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_label(value: &str) -> MediaResult<()> {
    if value.is_empty() || value.len() > 512 || value.chars().any(char::is_control) {
        Err(MediaError::InvalidInput)
    } else {
        Ok(())
    }
}

pub type Generation = u64;
pub const READ_BLOCK_BYTES: usize = 256 * 1024;
pub const MAX_READ_BYTES: usize = 1024 * 1024;
/// A sequential transfer may retain one completed window while fetching the next.
pub const DOWNLOAD_WINDOW_BYTES: usize = 4 * 1024 * 1024;
pub const COMPRESSED_BUDGET_BYTES: u64 = 32 * 1024 * 1024;
pub const DECODED_BUDGET_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_IN_FLIGHT: usize = 8;
pub const MAX_PREFETCH_IN_FLIGHT: usize = 2;
pub const MAX_RESOURCES: usize = 512;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkPriority {
    Visible,
    AdjacentPrefetch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResourceKind {
    Compressed,
    Decoded,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BudgetUsage {
    /// Includes outstanding reservations, retained read buffers and decoder input.
    pub compressed_bytes: u64,
    /// Includes candidates until actual disposal, even after generation invalidation.
    pub decoded_bytes: u64,
    pub in_flight: u32,
    pub prefetch_in_flight: u32,
    pub resources: u32,
    /// Reported separately by the backend; these are not process RSS bounds.
    pub decoder_scratch_bytes: Option<u64>,
    pub gpu_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaPhase {
    Opening,
    Ready,
    Playing,
    Paused,
    Seeking,
    Buffering,
    Ended,
    Unsupported,
    Failed,
    Closing,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlaybackIntent {
    Paused,
    Playing,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TrackKind {
    Audio,
    Subtitle,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PlaybackTarget {
    pub intent: PlaybackIntent,
    /// The latest seek target, in microseconds. Apply once per generation.
    pub seek_us: Option<u64>,
    pub rate: f64,
    pub audio_track: Option<String>,
    pub subtitle_track: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum MediaCommand {
    Play,
    Pause,
    Seek { position_us: u64 },
    SetRate { rate: f64 },
    SelectTrack { kind: TrackKind, id: Option<String> },
    Close,
}

/// Coalescing full desired state. A backend applies the latest request; it must
/// not queue every seek. A report echoes both sequence and generation.
#[derive(Clone, Debug, PartialEq)]
pub struct BackendRequest {
    pub sequence: u64,
    pub generation: Generation,
    pub source: SourceDescriptor,
    pub target: PlaybackTarget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Evidence {
    Pending,
    Supported,
    Unsupported,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaKind {
    Image,
    Video,
    Comic,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackInfo {
    pub id: String,
    pub kind: TrackKind,
    pub label: String,
}

/// Source/sample and output specific facts, not extension-based guarantees.
/// `Supported` means a backend report; `weft-media` itself verifies no decoder/platform.
#[derive(Clone, Debug, PartialEq)]
pub struct BackendCapabilities {
    pub backend: String,
    pub platform: String,
    pub kind: MediaKind,
    pub container: String,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub profile: Option<String>,
    pub output: String,
    pub hardware_decode: Evidence,
    pub seamless_renewal: Evidence,
    pub duration_us: Option<u64>,
    pub tracks: Vec<TrackInfo>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BackendEvent {
    Opened {
        capabilities: BackendCapabilities,
    },
    Playback {
        phase: MediaPhase,
        position_us: u64,
        rate: f64,
    },
    Seeked {
        position_us: u64,
    },
    Presented {
        position_us: u64,
    },
    TracksSelected {
        audio: Option<String>,
        subtitle: Option<String>,
    },
    Resources {
        decoder_scratch_bytes: Option<u64>,
        gpu_bytes: Option<u64>,
    },
    Unsupported,
    Failed {
        error: MediaError,
    },
    /// Report only after decoder, audio, surfaces and callbacks have drained.
    /// Include only failures not already reported to this session.
    Closed {
        result: MediaCloseResult,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct BackendReport {
    pub sequence: u64,
    pub generation: Generation,
    pub event: BackendEvent,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MediaState {
    pub sequence: u64,
    pub generation: Generation,
    pub source: SourceDescriptor,
    pub phase: MediaPhase,
    pub desired: PlaybackTarget,
    pub observed_position_us: Option<u64>,
    pub observed_rate: Option<f64>,
    pub observed_audio_track: Option<String>,
    pub observed_subtitle_track: Option<String>,
    /// Aggregated report count, not a measured FPS or a playback assertion.
    pub presented_reports: u64,
    pub capabilities: Option<BackendCapabilities>,
    pub source_renewals: u64,
    pub budget: BudgetUsage,
    pub error: Option<MediaError>,
    pub close_result: Option<MediaCloseResult>,
}

pub const MAX_MEDIA_CLEANUP_ERRORS: usize = 16;

/// Retained failures in this owner's collection order. Equal error values from
/// distinct operations are preserved. Omission never stops actual cleanup.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MediaCloseResult {
    pub first_error: Option<MediaError>,
    /// At most MAX_MEDIA_CLEANUP_ERRORS subsequent failures, in collection order.
    pub cleanup_errors: Vec<MediaError>,
    /// Saturating count of omitted subsequent failures; u32::MAX is a lower bound.
    pub omitted_cleanup_errors: u32,
}

impl MediaCloseResult {
    pub(crate) fn validate(&self) -> MediaResult<()> {
        if self.cleanup_errors.len() > MAX_MEDIA_CLEANUP_ERRORS
            || (self.first_error.is_none()
                && (!self.cleanup_errors.is_empty() || self.omitted_cleanup_errors != 0))
        {
            return Err(MediaError::InvalidInput);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MediaError {
    #[error("media session is closing or closed")]
    Closed,
    #[error("media request is cancelled")]
    Cancelled,
    #[error("media generation or backend request is stale")]
    Stale,
    #[error("media source identity, version or size changed")]
    SourceChanged,
    #[error("media capacity is exhausted")]
    Busy,
    #[error("media input or backend report is invalid")]
    InvalidInput,
    #[error("media operation is unsupported")]
    Unsupported,
    #[error("media source integrity verification failed")]
    Integrity,
    #[error("media source I/O failed")]
    Io,
    #[error("media worker failed")]
    Worker,
    #[error("media backend failed")]
    Backend,
}

pub type MediaResult<T> = Result<T, MediaError>;

#[cfg(test)]
mod tests {
    use super::*;

    fn preview(identity: SourceIdentity) -> SourceDescriptor {
        SourceDescriptor {
            representation: Representation::Preview {
                original: identity.clone(),
            },
            identity,
            size: 1,
            channel: ReadChannel::Pinned,
        }
    }

    #[test]
    fn equal_preview_and_remux_lineage_is_valid_but_proxy_requires_distinct_identity() {
        for identity in [
            SourceIdentity::Cas {
                hash: "a".repeat(64),
            },
            SourceIdentity::Versioned {
                source_id: "immutable-snapshot".into(),
                version: "v1".into(),
            },
        ] {
            let mut descriptor = preview(identity.clone());
            assert_eq!(descriptor.validate(), Ok(()));
            descriptor.channel = ReadChannel::Renewable {
                channel_id: "stable-channel".into(),
            };
            assert_eq!(descriptor.validate(), Ok(()));
            descriptor.representation = Representation::Remux {
                original: identity.clone(),
            };
            assert_eq!(descriptor.validate(), Ok(()));
            descriptor.representation = Representation::Proxy { original: identity };
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        }
    }

    #[test]
    fn equal_preview_lineage_preserves_identity_size_and_channel_validation() {
        let valid = preview(SourceIdentity::Cas {
            hash: "a".repeat(64),
        });
        for invalid in [
            SourceIdentity::Cas {
                hash: "a".repeat(63),
            },
            SourceIdentity::Cas {
                hash: "g".repeat(64),
            },
            SourceIdentity::Versioned {
                source_id: String::new(),
                version: "v1".into(),
            },
            SourceIdentity::Versioned {
                source_id: "snapshot".into(),
                version: String::new(),
            },
            SourceIdentity::Versioned {
                source_id: "snapshot".into(),
                version: "invalid\nversion".into(),
            },
        ] {
            // Equality must not bypass either source identity validation.
            assert_eq!(
                preview(invalid.clone()).validate(),
                Err(MediaError::InvalidInput)
            );
            let mut descriptor = valid.clone();
            descriptor.representation = Representation::Preview { original: invalid };
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        }
        let mut descriptor = valid.clone();
        descriptor.size = i64::MAX as u64 + 1;
        assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        for channel_id in [String::new(), "invalid\nchannel".into(), "x".repeat(513)] {
            let mut descriptor = valid.clone();
            descriptor.channel = ReadChannel::Renewable { channel_id };
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        }
    }

    #[test]
    fn equal_remux_lineage_preserves_identity_size_and_channel_validation() {
        let identity = SourceIdentity::Cas {
            hash: "a".repeat(64),
        };
        let valid = SourceDescriptor {
            representation: Representation::Remux {
                original: identity.clone(),
            },
            identity,
            size: 1,
            channel: ReadChannel::Pinned,
        };
        for invalid in [
            SourceIdentity::Cas {
                hash: "a".repeat(63),
            },
            SourceIdentity::Cas {
                hash: "g".repeat(64),
            },
            SourceIdentity::Versioned {
                source_id: String::new(),
                version: "v1".into(),
            },
            SourceIdentity::Versioned {
                source_id: "snapshot".into(),
                version: String::new(),
            },
            SourceIdentity::Versioned {
                source_id: "snapshot".into(),
                version: "invalid\nversion".into(),
            },
        ] {
            let mut descriptor = valid.clone();
            descriptor.identity = invalid.clone();
            descriptor.representation = Representation::Remux {
                original: invalid.clone(),
            };
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
            descriptor.identity = valid.identity.clone();
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        }
        let mut descriptor = valid.clone();
        descriptor.size = i64::MAX as u64 + 1;
        assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        for channel_id in [String::new(), "invalid\nchannel".into(), "x".repeat(513)] {
            let mut descriptor = valid.clone();
            descriptor.channel = ReadChannel::Renewable { channel_id };
            assert_eq!(descriptor.validate(), Err(MediaError::InvalidInput));
        }
    }
}
