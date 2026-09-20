//! Explicit media generation over immutable CAS and the existing P12 pipeline.
#![cfg(unix)]

mod error;
mod image;
mod process;
mod provider;
mod run;
mod scratch;
mod types;
mod video;
mod work;

pub use error::{Error, Result};
pub use process::{ToolPaths, inspect_tools};
pub use provider::{MediaDerive, WorkerConfig};
pub use run::{DerivationRun, ReadyDerivation, start};
pub use types::*;

pub const PLUGIN_ID: &str = "weft.media-derive";
pub const ARTIFACT: &str = env!("WEFT_MEDIA_DERIVE_ARTIFACT");
