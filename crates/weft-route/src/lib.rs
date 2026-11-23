//! Native host route storage, supervision and local Connect service.
#![cfg(not(target_arch = "wasm32"))]
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub mod offline;
mod routes;
mod storage;
pub use routes::*;
pub use storage::*;

#[cfg(test)]
#[path = "../tests/support/store.rs"]
mod fixture_store;

#[cfg(test)]
extern crate self as weft_route;
