//! Typed native mount transport and retained UniFFI replies.
#![cfg(any(target_os = "macos", target_os = "linux"))]

uniffi::setup_scaffolding!();

#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub use proto::weft::mount::v1 as api;
mod types;
pub use types::*;
mod filesystem_type;
pub use filesystem_type::FileSystemType;
mod client;
pub mod rpc;
mod wire;
pub use client::MountClient;
mod ffi;
pub use ffi::{MountBridge, NativeReply, ReplyTask};

#[cfg(test)]
mod contracts;
