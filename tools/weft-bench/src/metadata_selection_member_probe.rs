//! Two-page selection-member measurements against a saved, closed-store input.
//! Native Unix only: explicit close results are part of the terminal receipt.
#[cfg(all(unix, not(target_arch = "wasm32")))]
#[path = "metadata_selection_member_probe/probe.rs"]
mod native;

#[cfg(all(unix, not(target_arch = "wasm32")))]
fn main() -> std::process::ExitCode {
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("metadata_selection_member_probe: runtime_start_failed");
            return std::process::ExitCode::FAILURE;
        }
    };
    let passed = runtime.block_on(native::run());
    drop(runtime);
    if passed {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}

#[cfg(not(all(unix, not(target_arch = "wasm32"))))]
fn main() -> std::process::ExitCode {
    eprintln!("metadata_selection_member_probe requires native Unix SQLite");
    std::process::ExitCode::FAILURE
}
