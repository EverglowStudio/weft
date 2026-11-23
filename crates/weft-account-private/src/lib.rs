//! Capability-scoped account replication on the host database and peer connection.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
mod service;
mod storage;
pub use service::*;
pub use storage::*;

#[cfg(test)]
extern crate self as weft_account_private;
