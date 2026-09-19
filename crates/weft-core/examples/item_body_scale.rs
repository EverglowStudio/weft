//! One native Item/body comparison sample per process. See item_body_scale/protocol.rs.

#[cfg(not(target_arch = "wasm32"))]
#[path = "item_body_scale/mod.rs"]
mod native;

#[cfg(not(target_arch = "wasm32"))]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let origin = native::Report::new()?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(native::run(origin))
}

#[cfg(target_arch = "wasm32")]
fn main() {
    panic!("item_body_scale requires native SQLite and loopback HTTP");
}
