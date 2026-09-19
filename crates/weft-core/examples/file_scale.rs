#![recursion_limit = "256"]
//! One native large-file measurement per process; see file_scale/README.md.

#[cfg(not(target_arch = "wasm32"))]
#[path = "file_scale/mod.rs"]
mod native;

#[cfg(not(target_arch = "wasm32"))]
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(native::run())
}

#[cfg(target_arch = "wasm32")]
fn main() {
    panic!("file_scale requires native CAS, SQLite and HTTP");
}
