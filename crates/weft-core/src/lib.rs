#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub mod client;
pub mod diagnostics;
#[cfg(target_arch = "wasm32")]
mod fetch;
#[cfg(not(target_arch = "wasm32"))]
pub mod file_http;
pub mod file_reads;
#[cfg(not(target_arch = "wasm32"))]
pub mod files;
mod item_body_sync;
pub mod item_files;
pub mod item_sync;
pub mod items;
#[cfg(not(target_arch = "wasm32"))]
pub mod lan;
#[cfg(not(target_arch = "wasm32"))]
pub mod managed_files;
mod pairing;
pub mod port;
pub mod relay;
pub mod rpc;
#[cfg(not(target_arch = "wasm32"))]
pub mod server;
pub mod service;
pub mod stats;
pub mod task;
pub mod transport;
#[cfg(all(target_arch = "wasm32", target_feature = "atomics"))]
compile_error!("weft requires non-atomics single-realm WASM");

pub use weft_storage::pairings::{PairingRecord, PairingRoute};
#[cfg(not(target_arch = "wasm32"))]
use weft_storage::random_secret_hex;

pub fn sleep(duration: std::time::Duration) -> futures::future::BoxFuture<'static, ()> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Box::pin(rust_runtime::sleep(duration))
    }
    #[cfg(target_arch = "wasm32")]
    {
        Box::pin(send_wrapper::SendWrapper::new(rust_runtime::sleep(
            duration,
        )))
    }
}
pub async fn timeout<F: std::future::Future>(
    duration: std::time::Duration,
    future: F,
) -> Result<F::Output, connectrpc::ConnectError> {
    match futures::future::select(Box::pin(future), sleep(duration)).await {
        futures::future::Either::Left((v, _)) => Ok(v),
        futures::future::Either::Right(_) => Err(connectrpc::ConnectError::deadline_exceeded(
            "deadline exceeded",
        )),
    }
}
pub use connectrpc::{ConnectError, ErrorCode};
pub use item_body_sync::observation::{
    BodySyncQueueLifecycle, BodySyncQueueObserver, BodySyncQueueSnapshot, BodySyncQueueWindow,
    BodySyncResident, BodySyncWindowSnapshot, BodySyncWindowState,
};
pub use rust_runtime::{CancellationToken, spawn};

pub mod peer;
