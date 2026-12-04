//! Explicit media generation over immutable CAS and the existing `weft-ingest` pipeline.
#![cfg(unix)]

mod error;
pub mod ffmpeg_progress;
mod hwaccel;
mod image;
mod image_request;
mod process;
mod progress;
mod provider;
mod remote_candidate;
mod run;
mod scratch;
mod types;
mod video;
mod video_probe;
mod work;

pub use error::{Error, Result};
pub use hwaccel::{
    DEFAULT_DRI_RENDER_DEVICE, VideoCodec, VideoHwAccel, VideoHwAccelBackend,
    validate_video_hwaccel,
};
pub use image_request::image_request;
pub use process::{ToolPaths, inspect_tools};
pub use progress::{DerivationProgress, DerivationProgressOutcome, DerivationProgressStream};
pub use provider::{MediaDerive, WorkerConfig};
pub use remote_candidate::render_remux;
pub use run::{
    DerivationOutcome, DerivationRun, ReadyDerivation, publish_prepared, start, start_image,
    start_image_attempt,
};
pub use types::*;
pub use video::{build_frame_derivation_args, build_transcode_args};
pub use video_probe::{VideoProbeRun, start_video_probe};

pub const PLUGIN_ID: &str = "weft.media-derive";
pub const ARTIFACT: &str = env!("WEFT_MEDIA_DERIVE_ARTIFACT");
