//! Local, two-process organization transfer verification across SQL projections.
//! Build this same source against each library revision; never open the other
//! revision's database. See `--help` for the supervisor/file protocol.
#[cfg(all(unix, not(target_arch = "wasm32")))]
#[path = "metadata_transfer/mod.rs"]
mod native;

#[cfg(all(unix, not(target_arch = "wasm32")))]
fn main() -> std::process::ExitCode {
    // Includes SQLite sidecars created by this process. Existing files are not chmod'd.
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("metadata_transfer: runtime_start_failed");
            return std::process::ExitCode::FAILURE;
        }
    };
    match runtime.block_on(native::run()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("metadata_transfer: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(all(unix, not(target_arch = "wasm32"))))]
fn main() -> std::process::ExitCode {
    eprintln!("metadata_transfer requires native Unix SQLite");
    std::process::ExitCode::FAILURE
}
