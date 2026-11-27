//! Optional bounded E2E measurements; see quality_baseline/README.md.

#[cfg(not(target_arch = "wasm32"))]
#[path = "quality_baseline/mod.rs"]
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
    panic!("quality_baseline requires native SQLite and HTTP");
}
