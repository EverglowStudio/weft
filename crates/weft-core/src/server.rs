#[cfg(unix)]
use crate::file_http::{self, FILE_HTTP_PREFIX, FileHttp, FileHttpBody};
use crate::{rpc::Handler, service::Owner};
use bytes::Bytes;
use connectrpc::ConnectRpcBody;
#[cfg(unix)]
use http::{HeaderValue, StatusCode, header};
use http_body_util::Full;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use rust_runtime::CancellationToken;
use std::{convert::Infallible, io, sync::Arc, time::Duration};
use tokio::task::JoinSet;
use tower::Service;

pub async fn serve_tcp(
    listener: tokio::net::TcpListener,
    owner: Arc<Owner>,
    authorize: crate::rpc::ItemSpaceAuthorizer,
    stop: CancellationToken,
) -> io::Result<()> {
    serve_tcp_service(
        listener,
        crate::rpc::service(Handler::scoped_owner(owner, false, authorize)),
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
    drain_connections(&mut connections, Duration::from_secs(2)).await;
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
    serve_unix_service_with_grace(listener, service, stop, Duration::from_secs(2)).await
}

#[cfg(unix)]
pub async fn serve_unix_service_with_grace(
    listener: tokio::net::UnixListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    grace: Duration,
) -> io::Result<()> {
    serve_unix_http2(listener, service, stop, grace, || {}).await
}

/// Authorized local CAS access mounted on a UDS listener alongside Connect RPC.
/// Every `FileService` RPC invokes `authorize` before reading CAS or issuing a `FileHttp` ticket.
#[cfg(unix)]
#[derive(Clone)]
pub struct UnixFileAccess {
    pub http: FileHttp,
    pub authorize: crate::files::FileScopeAuthorizer,
}

#[cfg(unix)]
impl UnixFileAccess {
    pub fn new(http: FileHttp, authorize: crate::files::FileAuthorizer) -> Self {
        let scoped: crate::files::FileScopeAuthorizer = Arc::new(move |ctx, hash| {
            let fut = (authorize)(ctx, hash);
            Box::pin(async move {
                fut.await?;
                Ok(None)
            })
        });
        Self {
            http,
            authorize: scoped,
        }
    }

    pub fn scoped(http: FileHttp, authorize: crate::files::FileScopeAuthorizer) -> Self {
        Self { http, authorize }
    }
}

/// Serve local Connect RPC alongside the local daemon's authorized CAS FileService and FileHttp.
/// File endpoints strictly reject `x-weft-remote` and `x-weft-pair` headers so UDS never proxies
/// remote file reads, enforce per-blob authorization on every `FileService` RPC, and drain all
/// in-flight blocking CAS readers before shutdown returns.
#[cfg(unix)]
pub async fn serve_unix_service_with_files(
    listener: tokio::net::UnixListener,
    service: crate::rpc::Service,
    files: Option<UnixFileAccess>,
    stop: CancellationToken,
) -> io::Result<()> {
    serve_unix_service_with_files_with_grace(
        listener,
        service,
        files,
        stop,
        Duration::from_secs(2),
    )
    .await
}

/// Serve local Connect RPC alongside authorized CAS FileService and FileHttp with an explicit
/// graceful drain budget after `stop` is cancelled.
#[cfg(unix)]
pub async fn serve_unix_service_with_files_with_grace(
    listener: tokio::net::UnixListener,
    service: crate::rpc::Service,
    files: Option<UnixFileAccess>,
    stop: CancellationToken,
    grace: Duration,
) -> io::Result<()> {
    let file_http = files.as_ref().map(|access| access.http.clone());
    let file_handler = files.map(|access| {
        crate::files::handler_with_http_scoped_authorized(
            access.http.store(),
            access.http,
            access.authorize,
        )
    });
    let service = unix_with_files(service, file_http.clone(), file_handler.clone());
    let result = serve_unix_http2(listener, service, stop, grace, || {
        if let Some(handler) = &file_handler {
            handler.begin_close();
        }
        if let Some(http) = &file_http {
            http.begin_close();
        }
    })
    .await;
    if let Some(handler) = &file_handler {
        handler.drain().await;
    }
    if let Some(http) = &file_http {
        http.drain().await;
    }
    result
}

#[cfg(unix)]
async fn serve_unix_http2<S, B>(
    listener: tokio::net::UnixListener,
    service: S,
    stop: CancellationToken,
    grace: Duration,
    on_force_close: impl FnOnce(),
) -> io::Result<()>
where
    S: Service<
            http::Request<hyper::body::Incoming>,
            Response = http::Response<B>,
            Error = Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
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
    drain_connections_with_force_close(&mut connections, grace, on_force_close).await;
    result
}

#[cfg(unix)]
fn unix_with_files(
    service: crate::rpc::Service,
    files: Option<FileHttp>,
    file_handler: Option<crate::files::FileHandler>,
) -> tower::util::BoxCloneService<
    http::Request<hyper::body::Incoming>,
    http::Response<FileHttpBody>,
    Infallible,
> {
    let file_service = file_handler.map(crate::files::service_from_handler);
    tower::util::BoxCloneService::new(tower::service_fn(
        move |request: http::Request<hyper::body::Incoming>| {
            let mut service = service.clone();
            let files = files.clone();
            let file_service = file_service.clone();
            async move {
                let path = request.uri().path();
                let response = if path.starts_with(FILE_HTTP_PREFIX) {
                    if has_proxy_header(request.headers()) {
                        error_response(
                            StatusCode::FORBIDDEN,
                            br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#,
                        )
                        .map(file_http::connect_body)
                    } else {
                        match files {
                            Some(file_http) => file_http.handle(request).await,
                            None => error_response(
                                StatusCode::NOT_FOUND,
                                br#"{"code":"unimplemented","message":"file service is not enabled"}"#,
                            )
                            .map(file_http::connect_body),
                        }
                    }
                } else if path.starts_with("/weft.files.v1.FileService/") {
                    if has_proxy_header(request.headers()) {
                        error_response(
                            StatusCode::FORBIDDEN,
                            br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#,
                        )
                        .map(file_http::connect_body)
                    } else {
                        match file_service {
                            // OpenRead ticket issuance and FILE_HTTP_PREFIX share the same authorized FileHttp.
                            Some(mut file_service) => file_service
                                .call(request)
                                .await?
                                .map(file_http::connect_body),
                            None => service.call(request).await?.map(file_http::connect_body),
                        }
                    }
                } else {
                    service.call(request).await?.map(file_http::connect_body)
                };
                Ok::<_, Infallible>(response)
            }
        },
    ))
}

#[cfg(unix)]
fn has_proxy_header(headers: &http::HeaderMap) -> bool {
    headers.contains_key("x-weft-remote") || headers.contains_key("x-weft-pair")
}

#[cfg(unix)]
fn error_response(status: StatusCode, body: &'static [u8]) -> http::Response<ConnectRpcBody> {
    let mut response =
        http::Response::new(ConnectRpcBody::Full(Full::new(Bytes::from_static(body))));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

async fn drain_connections(connections: &mut JoinSet<()>, grace: Duration) {
    drain_connections_with_force_close(connections, grace, || {}).await;
}

async fn drain_connections_with_force_close(
    connections: &mut JoinSet<()>,
    grace: Duration,
    on_force_close: impl FnOnce(),
) {
    // Stop accepting new requests and let in-flight calls finish within `grace`, then force-close, abort, and join tasks.
    if tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        on_force_close();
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
