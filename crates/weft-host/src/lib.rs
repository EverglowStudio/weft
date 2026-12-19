//! Native process contracts shared by platform and product hosts.
#![cfg(not(target_arch = "wasm32"))]

use std::{
    fmt,
    io::{self, Write},
    path::Path,
    process::ExitCode,
    time::Duration,
};
use weft_host_logging::{InitError, InstallCleanup, Logging};

#[cfg(unix)]
pub mod unix;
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
    announce_to(io::stdout().lock(), line)
}

fn single_line(bytes: &[u8]) -> io::Result<()> {
    if bytes.iter().any(|byte| matches!(byte, b'\n' | b'\r')) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "startup endpoint contains a line break",
        ));
    }
    Ok(())
}

fn announce_to(mut output: impl Write, line: impl fmt::Display) -> io::Result<()> {
    let line = line.to_string();
    single_line(line.as_bytes())?;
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

/// Join a rejected writer before returning. If its shutdown also fails,
/// `InitError::InstallCleanup` retains both causes for the host.
pub async fn install_logging(
    directory: impl AsRef<Path>,
    filter: &str,
) -> Result<Logging, InitError> {
    install_opened_logging(Logging::open(directory, filter)?).await
}

/// Slot-scoped variant of [`install_logging`] using explicit lock and file names.
pub async fn install_logging_named(
    directory: impl AsRef<Path>,
    filter: &str,
    lock_name: &str,
    file_prefix: &str,
) -> Result<Logging, InitError> {
    install_opened_logging(Logging::open_named(
        directory,
        filter,
        lock_name,
        file_prefix,
    )?)
    .await
}

async fn install_opened_logging(logging: Logging) -> Result<Logging, InitError> {
    if let Err(install) = logging.install_global() {
        return Err(match logging.close().await {
            Ok(_) => install,
            Err(cleanup) => {
                InitError::InstallCleanup(Box::new(InstallCleanup { install, cleanup }))
            }
        });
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_records_reject_line_breaks_before_writing_or_binding() {
        let mut output = Vec::new();
        for line in ["first\nsecond", "first\rsecond"] {
            assert_eq!(
                announce_to(&mut output, line).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            #[cfg(unix)]
            {
                let path = std::env::temp_dir().join(format!("weft-{}-{line}", std::process::id()));
                assert_eq!(
                    BoundSocket::bind(&path).err().unwrap().kind(),
                    io::ErrorKind::InvalidInput
                );
                assert!(!path.exists());
            }
        }
        assert!(output.is_empty());
        announce_to(&mut output, "ready").unwrap();
        assert_eq!(output, b"ready\n");
    }
}
