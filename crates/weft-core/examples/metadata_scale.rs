//! Persistent metadata-graph measurements. Use the workspace validation runner.
#[cfg(not(target_arch = "wasm32"))]
#[path = "metadata_scale/mod.rs"]
mod native;

#[cfg(not(target_arch = "wasm32"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(native::run())
}

#[cfg(target_arch = "wasm32")]
fn main() {
    panic!("metadata_scale requires native SQLite");
}
