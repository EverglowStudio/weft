#[cfg(not(unix))]
compile_error!("The local-import plugin process requires a native Unix host.");

use weft_local_import::LocalImport;
use weft_plugin_sdk::{CancellationToken, PROTOCOL_VERSION, Server};

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let version = std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")?.parse::<u32>()?;
    if version != PROTOCOL_VERSION {
        return Err("unsupported plugin protocol version".into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("WEFT_PLUGIN_SOCKET missing")?;
    let listener = tokio::net::UnixListener::bind(std::path::PathBuf::from(socket))?;
    let provider = LocalImport::new()?;
    let result = Server::new(provider.clone())?
        .serve(listener, CancellationToken::new())
        .await;
    let closed = provider.close().await;
    result?;
    closed?;
    Ok(())
}
