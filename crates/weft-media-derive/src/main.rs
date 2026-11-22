#[cfg(unix)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::os::fd::AsFd;
    use weft_core::files::FileUse;
    use weft_media_derive::{MediaDerive, WorkerConfig, inspect_tools};
    use weft_plugin_host::Executable;
    use weft_plugin_sdk::{CancellationToken, PROTOCOL_VERSION, Server};
    let encoded = std::env::var("WEFT_MEDIA_DERIVE_CONFIG")?;
    if encoded.len() > 16 * 1024 {
        return Err("worker configuration too large".into());
    }
    let config: WorkerConfig = serde_json::from_str(&encoded)?;
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() == 1 && args[0] == "--describe" {
        println!("{}", serde_json::to_string(&inspect_tools(&config.tools)?)?);
        return Ok(());
    }
    if !args.is_empty() {
        return Err("only --describe or the plugin worker entry point is supported".into());
    }
    // SAFETY: this is the fresh `weft-plugin-host` executable entry point. No fd owner/runtime
    // has been created here, and `weft-plugin-host` supplied this unique inherited descriptor.
    let inherited_use = std::mem::ManuallyDrop::new(unsafe { Executable::take_inherited_fd()? });
    // This one exec-inherited descriptor belongs to the process lifetime. Main
    // returning (including startup errors) must not release it before process
    // exit. The kernel closes it; no explicit unlock or permanent host owner.
    // Synchronous main is the original blocking startup path. Reject a wrong CAS
    // before opening Scratch, starting tools or accepting any SDK operation.
    FileUse::validate_descriptor(&config.cas_root, inherited_use.as_fd())?;
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")?.parse::<u32>()? != PROTOCOL_VERSION {
        return Err("unsupported plugin protocol version".into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("WEFT_PLUGIN_SOCKET missing")?;
    let provider = if std::env::var_os("WEFT_MEDIA_DERIVE_PREPARED").is_some() {
        MediaDerive::open_prepared(config)?
    } else {
        MediaDerive::open(config)?
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let listener = tokio::net::UnixListener::bind(std::path::PathBuf::from(socket))?;
            let result = Server::new(provider.clone())?
                .serve(listener, CancellationToken::new())
                .await;
            let closed = provider.close().await;
            result?;
            closed?;
            Ok::<(), Box<dyn std::error::Error>>(())
        })
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("media derivation requires a native Unix host");
    std::process::ExitCode::FAILURE
}
