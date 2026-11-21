//! Native process contracts shared by platform and product hosts.
#![cfg(not(target_arch = "wasm32"))]

use std::{
    fmt,
    io::{self, Write},
    path::Path,
    process::ExitCode,
    time::Duration,
};
use weft_host_logging::{InitError, Logging};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::*;

#[cfg(target_os = "macos")]
pub mod bonjour;

/// Install handlers synchronously so termination during startup remains queued.
pub fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    {
        let mut signals = Signals::install()?;
        Ok(async move { signals.wait().await })
    }
    #[cfg(not(unix))]
    {
        Ok(async {
            let _ = tokio::signal::ctrl_c().await;
        })
    }
}

/// Write one startup protocol line atomically with respect to other stdout
/// users and flush it before the caller starts waiting for shutdown.
pub fn announce(line: impl fmt::Display) -> io::Result<()> {
    let mut output = io::stdout().lock();
    writeln!(output, "{line}")?;
    output.flush()
}

pub fn exit_code<E>(result: Result<(), E>, failed: impl FnOnce(E)) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            failed(error);
            ExitCode::FAILURE
        }
    }
}

pub async fn install_logging(
    directory: impl AsRef<Path>,
    filter: &str,
) -> Result<Logging, InitError> {
    let logging = Logging::open(directory, filter)?;
    if let Err(error) = logging.install_global() {
        let _ = logging.close().await;
        return Err(error);
    }
    Ok(logging)
}

pub async fn with_diagnostics<T>(work: impl Future<Output = T>, mut report: impl FnMut()) -> T {
    let mut tick = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(60),
        Duration::from_secs(60),
    );
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(work);
    loop {
        tokio::select! {
            result = &mut work => { weft_core::diagnostics::emit_snapshot(); return result; }
            _ = tick.tick() => { report(); weft_core::diagnostics::emit_snapshot(); }
        }
    }
}
