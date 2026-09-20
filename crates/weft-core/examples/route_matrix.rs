//! Explicit, bounded P06 acceptance driver. No downloads or deployment are performed.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "route_matrix/mod.rs"]
mod matrix;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    matrix::main().await
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn main() -> std::process::ExitCode {
    eprintln!("P06 route matrix requires Linux amd64 and a preprovisioned pinned archive");
    std::process::ExitCode::FAILURE
}
