use crate::{rpc::Handler, service::Owner};
use bytes::Bytes;
use connectrpc::ConnectRpcBody;
use http_body_util::Full;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{io, sync::Arc, time::Duration};
use tokio::task::JoinSet;
use tower::Service;
use uniffi_core::async_runtime::CancellationToken;

pub async fn serve_tcp(
    listener: tokio::net::TcpListener,
    owner: Arc<Owner>,
    stop: CancellationToken,
) -> io::Result<()> {
    serve_tcp_service(
        listener,
        crate::rpc::service(Handler::Owner {
            owner,
            allow_proxy: false,
        }),
        stop,
    )
    .await
}
pub async fn serve_tcp_service(
    listener: tokio::net::TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                let service = cors(service.clone());
                let cancelled = stop.clone();
                connections.spawn(async move {
                    let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                    let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => {},
                        _ = cancelled.cancelled() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    drain_connections(&mut connections).await;
    result
}
#[cfg(unix)]
pub async fn serve_unix(
    listener: tokio::net::UnixListener,
    owner: Arc<Owner>,
    stop: CancellationToken,
) -> io::Result<()> {
    serve_unix_service(
        listener,
        crate::rpc::service(Handler::Owner {
            owner,
            allow_proxy: true,
        }),
        stop,
    )
    .await
}
#[cfg(unix)]
pub async fn serve_unix_service(
    listener: tokio::net::UnixListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                // Only the local daemon's UDS allows further forwarding to remote HTTP.
                let service = service.clone();
                let cancelled = stop.clone();
                connections.spawn(async move {
                    let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => {},
                        _ = cancelled.cancelled() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    drain_connections(&mut connections).await;
    result
}
async fn drain_connections(connections: &mut JoinSet<()>) {
    // Stop accepting new requests and let in-flight calls finish; allow long-lived watches up to two seconds, then cancel and join tasks.
    if tokio::time::timeout(Duration::from_secs(2), async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
}
fn cors(
    service: crate::rpc::Service,
) -> tower::util::BoxCloneService<
    http::Request<hyper::body::Incoming>,
    http::Response<ConnectRpcBody>,
    std::convert::Infallible,
> {
    tower::util::BoxCloneService::new(tower::service_fn(
        move |request: http::Request<hyper::body::Incoming>| {
            let mut service = service.clone();
            async move {
                let mut response = if request.method() == http::Method::OPTIONS {
                    http::Response::builder()
                        .status(204)
                        .body(ConnectRpcBody::Full(Full::new(Bytes::new())))
                        .unwrap()
                } else {
                    service.call(request).await.unwrap()
                };
                let headers = response.headers_mut();
                headers.insert("access-control-allow-origin", "*".parse().unwrap());
                headers.insert(
                    "access-control-allow-methods",
                    "POST, OPTIONS".parse().unwrap(),
                );
                headers.insert("access-control-allow-headers", "content-type, connect-protocol-version, connect-timeout-ms, connect-accept-encoding, x-weft-remote".parse().unwrap());
                headers.insert(
                    "access-control-expose-headers",
                    "x-weft-owner, connect-content-encoding, connect-accept-encoding"
                        .parse()
                        .unwrap(),
                );
                Ok::<_, std::convert::Infallible>(response)
            }
        },
    ))
}
