#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub mod account_private;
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
#[cfg(not(target_arch = "wasm32"))]
pub mod routes;
pub mod rpc;
#[cfg(not(target_arch = "wasm32"))]
pub mod server;
pub mod service;
pub mod stats;
pub mod task;
pub mod transport;
#[cfg(all(target_arch = "wasm32", target_feature = "atomics"))]
compile_error!("weft requires non-atomics single-realm WASM");

#[cfg(not(target_arch = "wasm32"))]
fn random_secret_hex() -> Result<String, getrandom::Error> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = [0_u8; 32];
    getrandom::getrandom(&mut bytes)?;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    Ok(out)
}

pub fn sleep(duration: std::time::Duration) -> futures::future::BoxFuture<'static, ()> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Box::pin(uniffi_core::async_runtime::sleep(duration))
    }
    #[cfg(target_arch = "wasm32")]
    {
        Box::pin(send_wrapper::SendWrapper::new(
            uniffi_core::async_runtime::sleep(duration),
        ))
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
/// Submit system event tasks through the same runtime as generated UniFFI calls.
/// Synchronous port callbacks only submit tasks; they do not block waiting for execution.
pub fn spawn<F>(future: F) -> uniffi_core::async_runtime::TaskHandle<F::Output>
where
    F: std::future::Future + uniffi_core::async_runtime::SendOutsideWasm + 'static,
    F::Output: uniffi_core::async_runtime::SendOutsideWasm + 'static,
{
    #[cfg(not(target_arch = "wasm32"))]
    {
        use futures::FutureExt;
        let future = Box::pin(future);
        uniffi_core::deps::async_compat::Compat::new(async move {
            uniffi_core::async_runtime::spawn(future)
        })
        .now_or_never()
        .expect("task submission is synchronous")
    }
    #[cfg(target_arch = "wasm32")]
    {
        uniffi_core::async_runtime::spawn(future)
    }
}
pub use connectrpc::{ConnectError, ErrorCode};
pub use item_body_sync::observation::{
    BodySyncQueueLifecycle, BodySyncQueueObserver, BodySyncQueueSnapshot, BodySyncQueueWindow,
    BodySyncResident, BodySyncWindowSnapshot, BodySyncWindowState,
};
pub use uniffi_core::async_runtime::CancellationToken;

pub mod peer;
