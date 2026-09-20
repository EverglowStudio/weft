#[cfg(unix)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use weft_media_derive::{MediaDerive, WorkerConfig, inspect_tools};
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
        return Err("only --describe or the P05 worker entry point is supported".into());
    }
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")?.parse::<u32>()? != PROTOCOL_VERSION {
        return Err("unsupported plugin protocol version".into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("WEFT_PLUGIN_SOCKET missing")?;
    let provider = MediaDerive::open(config)?;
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
