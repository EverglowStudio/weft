#![recursion_limit = "256"]
//! Native Item measurements with fresh SQLite files per sample.
//!
//! Run the compiled example with `--size 100|1000|10000`, optionally
//! `--samples 1..100 --warmup 0..10` (defaults: 100, 1, 0).
//! Stdout contains one JSON object; help/errors go to stderr. The report embeds
//! workload definitions and phase boundaries, and retains individual samples.
//! It does not calculate percentiles or measure CPU/RSS. Reopen means a new
//! Owner/cache, not an OS page-cache flush. HTTP uses authenticated loopback;
//! no file contents, background pairing, TLS, or WAN transport are measured.

#[cfg(not(target_arch = "wasm32"))]
#[path = "item_scale/mod.rs"]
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
    panic!("item_scale requires native SQLite and HTTP");
}
